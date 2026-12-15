package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.NonBlockingOngoingWindow
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.net.http.HttpTimeoutException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.RejectedExecutionHandler
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport

class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    private val expectedProcessingTimeMs: Long = 0L,
    private val maxAttempts: Int = 2,
    private val retryBackoffMs: Long = 50L,
) : PaymentExternalSystemAdapter {

    companion object {
        private val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)
        private val mapper = ObjectMapper().registerKotlinModule()

        /** Резерв бюджета на запись результата в event store и доставку ответа клиенту. */
        private const val SUBMISSION_RESERVE_MS = 400L

        /** Минимальный бюджет, при котором вызов ПС ещё имеет смысл. */
        private const val MIN_ATTEMPT_BUDGET_MS = 100L

        /**
         * Потолок времени одного HTTP-вызова. При среднем времени ответа ПС 10 с и клиентском
         * дедлайне 50 с значение 35 с не обрывает живые платежи по SocketTimeoutException.
         */
        private const val MAX_REQUEST_TIMEOUT_MS = 35_000L

        private const val CONNECT_TIMEOUT_MS = 5_000L

        private const val RATE_HEADROOM_PERCENT = 93L

        /** Целевой входящий поток: эффективный лимит не должен опускаться ниже него. */
        private const val TARGET_INCOMING_RATE = 1000L


        /** Вес предыдущей оценки в экспоненциальном сглаживании наблюдаемого времени ответа ПС. */
        private const val EWMA_PREVIOUS_WEIGHT = 4L

        /** Верхняя граница паузы между попытками. */
        private const val RETRY_BACKOFF_MAX_MS = 400L

        /** Пауза перед повтором, если ПС ответил 429 без `Retry-After`. */
        private const val DEFAULT_RETRY_AFTER_MS = 250L

        /**
         * Ограничение догоняющего залпа пейсера
         */
        private const val PACER_MAX_CATCH_UP_MS = 15L

        /** Очередь пейсинга: ~20 с трафика при 1000 rps. Переполнение — отказ без оплаты ПС. */
        private const val SEND_QUEUE_CAPACITY = 20_000

        /** Потоки, ставящие `sendAsync`: проверка дедлайна, слот и вызов — всё микросекунды. */
        private const val SEND_THREADS = 16

        /** Потоки NIO-клиента: обслуживают completion-ы 10 000+ in-flight запросов. */
        private const val HTTP_IO_THREADS = 32

        /** Потоки записи в event store: create/logSubmission/logProcessing не должны блокировать NIO. */
        private const val DB_CALLBACK_THREADS = 64
        private const val DB_QUEUE_CAPACITY = 200_000

        /** Потоки планировщика паузы перед повтором (429/5xx): только `schedule`, без работы. */
        private const val RETRY_SCHEDULER_THREADS = 2

        /** Не чаще одного WARN в этот интервал: на 1000 rps каждый отказ иначе забьёт stdout. */
        private const val WARN_INTERVAL_MS = 5_000L
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName

    /** Наблюдаемое время ответа ПС: платежи, которым его не хватит по бюджету, не отправляются. */
    private val averageProcessingMs: Long =
        if (expectedProcessingTimeMs > 0) {
            expectedProcessingTimeMs
        } else {
            properties.averageProcessingTime.toMillis().coerceAtLeast(1L)
        }

    private val observedProcessingMs = AtomicLong(averageProcessingMs)

    private val effectiveRate = effectiveRatePerSec()
    private val rateGaugeValue = AtomicLong(effectiveRate)
    private val inFlight = AtomicInteger()
    private val lastWarnAt = AtomicLong(0L)

    /** Неблокирующее окно параллельных вызовов вместо fair-Semaphore. */
    private val parallelWindow = NonBlockingOngoingWindow(properties.parallelRequests)

    private val rateWaitTimer = Timer.builder("payment_wait_seconds")
        .tag("account", accountName)
        .tag("stage", "rate")
        .register(meterRegistry)
    private val slotWaitTimer = Timer.builder("payment_wait_seconds")
        .tag("account", accountName)
        .tag("stage", "slot")
        .register(meterRegistry)
    private val processingTimer = Timer.builder("payment_processing_seconds")
        .tag("account", accountName)
        .publishPercentileHistogram()
        .register(meterRegistry)
    private val e2eTimer = Timer.builder("payment_e2e_seconds")
        .tag("account", accountName)
        .register(meterRegistry)

    private val recoveredPayments = meterRegistry.counter("payment_recovered", "account", accountName)
    private val dispatchRejected = meterRegistry.counter("payment_dispatch_rejected", "account", accountName)
    private val dbRejected = meterRegistry.counter("payment_db_rejected", "account", accountName)

    private val processingLogTimer = Timer.builder("payment_stage_seconds")
        .tag("component", "provider")
        .tag("account", accountName)
        .tag("stage", "log_processing")
        .register(meterRegistry)

    private val httpClient: HttpClient = HttpClient.newBuilder()
        .version(HttpClient.Version.HTTP_2)
        .connectTimeout(Duration.ofMillis(CONNECT_TIMEOUT_MS))
        .followRedirects(HttpClient.Redirect.NEVER)
        .executor(Executors.newFixedThreadPool(HTTP_IO_THREADS, NamedThreadFactory("http-client-io")))
        .build()

    private val dbExecutor: ThreadPoolExecutor = ThreadPoolExecutor(
        DB_CALLBACK_THREADS,
        DB_CALLBACK_THREADS,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(DB_QUEUE_CAPACITY),
        NamedThreadFactory("payment-db-callback"),
        RejectedExecutionHandler { _, _ -> dbRejected.increment() },
    )

    /** Планировщик паузы перед повтором: выдержка после 429/5xx. */
    private val retryScheduler = ScheduledThreadPoolExecutor(
        RETRY_SCHEDULER_THREADS,
        NamedThreadFactory("payment-retry-scheduler"),
    ).apply { removeOnCancelPolicy = true }

    /**
     * Очередь пейсинга. Сюда попадают все готовые к отправке платежи, включая повторы:
     * единственный пейсер забирает их ровно с шагом `1 / effectiveRate`, поэтому ни одна
     * ветка (в том числе ретрай) не может обойти лимит и уйти в ПС поверх квоты.
     */
    private val sendQueue = LinkedBlockingQueue<PaymentContext>(SEND_QUEUE_CAPACITY)

    /**
     * Ставит `sendAsync` параллельно пейсеру: сама отправка не задерживает выдачу слота.
     * Политика отказа — стандартная AbortPolicy: исключение ловит пейсер и возвращает платёж
     * в очередь пейсинга, поэтому ни один платёж не теряется молча.
     */
    private val sendExecutor: ThreadPoolExecutor = ThreadPoolExecutor(
        SEND_THREADS,
        SEND_THREADS,
        0L,
        TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(SEND_QUEUE_CAPACITY),
        NamedThreadFactory("payment-http-sender"),
    )

    /**
     * Равномерный выпуск в ПС одним потоком.
    */
    private val pacerThread: Thread = Thread({ runPacer() }, "payment-pacer-$accountName").apply {
        isDaemon = true
        start()
    }

    init {
        require(maxAttempts >= 1)
        require(retryBackoffMs >= 0)
        require(properties.parallelRequests > 0)

        Gauge.builder("payment_provider_rate", rateGaugeValue) { it.get().toDouble() }
            .tag("account", accountName)
            .register(meterRegistry)
        Gauge.builder("payment_provider_in_flight", inFlight) { it.get().toDouble() }
            .tag("account", accountName)
            .register(meterRegistry)
        Gauge.builder("payment_pacer_queue", sendQueue) { it.size.toDouble() }
            .tag("account", accountName)
            .register(meterRegistry)

        logger.info(
            "[{}] Pacer adapter: rate={} rps (account limit {}), stepNs={}, maxCatchUp={} ms, " +
                "slots={}, connectTimeout={} ms, requestTimeout<={} ms, maxAttempts={}, retryBackoff={} ms",
            accountName,
            effectiveRate,
            properties.rateLimitPerSec,
            1_000_000_000L / effectiveRate,
            PACER_MAX_CATCH_UP_MS,
            properties.parallelRequests,
            CONNECT_TIMEOUT_MS,
            MAX_REQUEST_TIMEOUT_MS,
            maxAttempts,
            retryBackoffMs,
        )
    }

    /**
     * Эффективный лимит
     */
    private fun effectiveRatePerSec(): Long {
        val limit = properties.rateLimitPerSec.toLong()
        if (limit <= 1L) return limit.coerceAtLeast(1L)
        val scaled = (limit * RATE_HEADROOM_PERCENT) / 100L
        val floor = minOf(limit - 1L, TARGET_INCOMING_RATE)
        return maxOf(scaled, floor).coerceIn(1L, limit - 1L)
    }

    /**
     * Остаток бюджета клиента за вычетом резерва на доставку результата.
     * Значение <= 0 означает, что отправлять (или повторять) уже поздно.
     */
    private fun remainingBudgetMs(deadline: Long): Long = deadline - now() - SUBMISSION_RESERVE_MS

    /**
     * Оценка времени ответа ПС для проверки бюджета. Ограничена потолком запроса:
     * если ПС сообщит завышенное `averageProcessingTime`, платежи не должны отбрасываться все подряд.
     */
    private fun processingEstimateMs(): Long =
        observedProcessingMs.get().coerceIn(1L, MAX_REQUEST_TIMEOUT_MS)

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        // Возвращаемся сразу: поток-обработчик только ставит платёж в очередь пейсинга.
        if (remainingBudgetMs(deadline) <= processingEstimateMs()) {
            // Деньги за заведомо просроченный платёж не тратим.
            logTerminalFailure(
                paymentId,
                null,
                "Deadline exceeded before submission, request not sent",
                "deadline",
            )
            return
        }
        enqueue(
            PaymentContext(
                paymentId = paymentId,
                amount = amount,
                paymentStartedAt = paymentStartedAt,
                deadline = deadline,
                acceptedAt = now(),
            )
        )
    }

    /**
     * Единственный поток-пейсер: забирает платежи из [sendQueue] с шагом `1 / effectiveRate`
     * и передаёт в [sendExecutor].
     */
    private fun runPacer() {
        val intervalNanos = 1_000_000_000L / effectiveRate
        val maxCatchUpNanos = PACER_MAX_CATCH_UP_MS * 1_000_000L
        var nextSlotNanos = System.nanoTime()

        while (!Thread.currentThread().isInterrupted) {
            val ctx = try {
                sendQueue.take()
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                break
            }

            val nowNanos = System.nanoTime()
            if (nowNanos < nextSlotNanos) {
                LockSupport.parkNanos(nextSlotNanos - nowNanos)
            }
            val releasedAt = System.nanoTime()
            nextSlotNanos = maxOf(nextSlotNanos, releasedAt - maxCatchUpNanos) + intervalNanos

            try {
                sendExecutor.execute { dispatchAfterPacing(ctx) }
            } catch (e: RejectedExecutionException) {
                dispatchRejected.increment()
                enqueue(ctx)
            }
        }
    }

    /** Отправка сразу после пейсера: дедлайн, слот параллелизма, вызов ПС. */
    private fun dispatchAfterPacing(ctx: PaymentContext) {
        rateWaitTimer.record(now() - ctx.enqueuedAt, TimeUnit.MILLISECONDS)

        if (remainingBudgetMs(ctx.deadline) <= processingEstimateMs()) {
            // Платёж, которому не хватит бюджета на обработку, не отправляем:
            // иначе деньги за вызов спишутся, а клиент всё равно увидит таймаут.
            logTerminalFailure(
                ctx.paymentId,
                null,
                "Deadline exceeded after pacing, request not sent",
                "deadline",
            )
            return
        }

        val slotWaitStart = now()
        val slot = parallelWindow.putIntoWindow()
        if (slot is NonBlockingOngoingWindow.WindowResponse.Fail) {
            slotWaitTimer.record(now() - slotWaitStart, TimeUnit.MILLISECONDS)
            // Окно полно: снова в пейсер, а не сразу в сокет.
            enqueue(ctx)
            return
        }
        inFlight.incrementAndGet()
        slotWaitTimer.record(now() - slotWaitStart, TimeUnit.MILLISECONDS)

        // Дедлайн проверяется уже после лимитеров, непосредственно перед отправкой:
        // за заведомо просроченный запрос платить 30 у.е. не нужно.
        val budgetAfterLimiters = remainingBudgetMs(ctx.deadline)
        if (budgetAfterLimiters <= processingEstimateMs()) {
            releaseSlot()
            logTerminalFailure(
                ctx.paymentId,
                null,
                "Deadline exceeded after passing limiters, request not sent",
                "deadline",
            )
            return
        }

        val requestTimeoutMs = minOf(budgetAfterLimiters, MAX_REQUEST_TIMEOUT_MS)
            .coerceAtLeast(MIN_ATTEMPT_BUDGET_MS)
        sendRequest(ctx, requestTimeoutMs)
    }

    /** Кладёт платёж в очередь пейсинга. Переполнение — отказ без оплаты ПС. */
    private fun enqueue(ctx: PaymentContext) {
        if (!sendQueue.offer(ctx.copy(enqueuedAt = now()))) {
            dispatchRejected.increment()
            logTerminalFailure(ctx.paymentId, null, "Pacing queue is full, request not sent", "queue_full")
        }
    }

    /** Повтор после 429/5xx: пауза, затем снова в очередь пейсинга — лимит не обходится. */
    private fun scheduleEnqueue(ctx: PaymentContext, delayMs: Long) {
        if (delayMs <= 0L) {
            enqueue(ctx)
            return
        }
        try {
            retryScheduler.schedule({ enqueue(ctx) }, delayMs, TimeUnit.MILLISECONDS)
        } catch (e: RejectedExecutionException) {
            dispatchRejected.increment()
            logTerminalFailure(ctx.paymentId, null, "Payment retry rejected", "dispatch")
        }
    }

    private fun sendRequest(ctx: PaymentContext, requestTimeoutMs: Long) {
        val transactionId = UUID.randomUUID()
        val request = HttpRequest.newBuilder()
            .uri(URI.create(buildUrl(ctx, transactionId)))
            .timeout(Duration.ofMillis(requestTimeoutMs))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()

        val sentAt = now()
        val future = try {
            httpClient.sendAsync(request, HttpResponse.BodyHandlers.ofString())
        } catch (e: Exception) {
            releaseSlot()
            attemptCounter(ctx.attempt, "failed").increment()
            failureCounter("unsent", e.javaClass.simpleName).increment()
            finish(ctx.paymentId, transactionId, false, e.message ?: e.javaClass.simpleName, "unexpected")
            return
        }

        future.whenComplete { response, failure ->
            try {
                onResponse(ctx, transactionId, sentAt, response, failure)
            } catch (e: Exception) {
                logger.error(
                    "[{}] Unexpected provider callback failure for payment {}, txId: {}",
                    accountName, ctx.paymentId, transactionId, e,
                )
                finish(ctx.paymentId, transactionId, false, e.message ?: e.javaClass.simpleName, "unexpected")
            } finally {
                releaseSlot()
            }
        }
    }

    private fun onResponse(
        ctx: PaymentContext,
        transactionId: UUID,
        sentAt: Long,
        response: HttpResponse<String>?,
        failure: Throwable?,
    ) {
        val elapsed = now() - sentAt
        processingTimer.record(elapsed, TimeUnit.MILLISECONDS)
        e2eTimer.record(now() - ctx.acceptedAt, TimeUnit.MILLISECONDS)

        if (failure != null) {
            val cause = failure.cause ?: failure
            val kind = if (cause is HttpTimeoutException) "timeout" else "io"
            attemptCounter(ctx.attempt, "failed").increment()
            failureCounter(kind, cause.javaClass.simpleName).increment()
            // Таймаут/обрыв после отправки: ПС с высокой вероятностью уже списала price,
            // поэтому такой вызов НЕ повторяем — иначе платим дважды за один платёж.
            warnRateLimited(
                "[$accountName] Provider call failed ($kind after ${elapsed} ms): " +
                    "${cause.javaClass.simpleName}: ${cause.message}"
            )
            finish(ctx.paymentId, transactionId, false, cause.message ?: cause.javaClass.simpleName, kind)
            return
        }

        val status = response!!.statusCode()
        val body = response.body()
        val parsed = body?.takeIf { it.isNotBlank() }?.let { raw ->
            runCatching { mapper.readValue(raw, ExternalSysResponse::class.java) }.getOrNull()
        }

        if (status in 200..299) {
            if (parsed != null && parsed.result) {
                observeSuccessfulCall(elapsed)
                attemptCounter(ctx.attempt, "success").increment()
                if (ctx.attempt > 1) recoveredPayments.increment()
                finish(ctx.paymentId, transactionId, true, parsed.message ?: "success", "success")
                return
            }

            attemptCounter(ctx.attempt, "failed").increment()
            finish(ctx.paymentId, transactionId, false, parsed?.message ?: "Declined", "declined")
            return
        }

        val kind = kindOfStatus(status)
        val retryAfterMs = if (status == 429) parseRetryAfterMs(response) else null
        val reason = parsed?.message ?: "HTTP $status: ${body?.take(200)}"
        attemptCounter(ctx.attempt, "failed").increment()
        failureCounter(kind, "status").increment()

        if (isRetriableStatus(status) && ctx.attempt < maxAttempts) {
            val delayMs = retryAfterMs ?: minOf(retryBackoffMs * ctx.attempt, RETRY_BACKOFF_MAX_MS)
            if (remainingBudgetMs(ctx.deadline) > processingEstimateMs() + delayMs) {
                // 429/5xx означают, что вызов не обработан и не оплачен — повтор безопасен.
                retryCounter(kind).increment()
                warnRateLimited(
                    "[$accountName] Provider answered $status, retry #${ctx.attempt}/${maxAttempts} in $delayMs ms"
                )
                // Повтор идёт в ту же очередь пейсинга: обойти лимитер он не может.
                scheduleEnqueue(ctx.copy(attempt = ctx.attempt + 1), delayMs)
                return
            }
        }

        finish(ctx.paymentId, transactionId, false, reason, kind)
    }

    private fun buildUrl(ctx: PaymentContext, transactionId: UUID): String =
        "http://$paymentProviderHostPort/external/process" +
            "?serviceName=$serviceName&token=$token&accountName=$accountName" +
            "&transactionId=$transactionId&paymentId=${ctx.paymentId}&amount=${ctx.amount}"

    private fun finish(paymentId: UUID, transactionId: UUID?, success: Boolean, reason: String?, label: String) {
        outcomeCounter(success, label).increment()
        submitDbWrite(processingLogTimer) {
            paymentESService.update(paymentId) {
                it.logProcessing(success, now(), transactionId, reason = reason)
            }
        }
    }

    /** Терминальный исход без отправки запроса (бюджет исчерпан ещё до вызова ПС). */
    private fun logTerminalFailure(paymentId: UUID, transactionId: UUID?, reason: String, label: String) {
        outcomeCounter(false, label).increment()
        warnRateLimited("[$accountName] Payment $paymentId dropped: $reason")
        submitDbWrite(processingLogTimer) {
            paymentESService.update(paymentId) {
                it.logProcessing(false, now(), transactionId, reason = reason)
            }
        }
    }

    private fun submitDbWrite(timer: Timer, action: () -> Unit) {
        try {
            dbExecutor.execute {
                val start = now()
                try {
                    action()
                } catch (e: Exception) {
                    logger.debug("[$accountName] Event store write failed: ${e.javaClass.simpleName}: ${e.message}")
                } finally {
                    timer.record(now() - start, TimeUnit.MILLISECONDS)
                }
            }
        } catch (e: RejectedExecutionException) {
            dbRejected.increment()
        }
    }

    private fun releaseSlot() {
        parallelWindow.releaseWindow()
        inFlight.decrementAndGet()
    }

    private fun observeSuccessfulCall(durationMs: Long) {
        if (durationMs <= 0) return

        while (true) {
            val previous = observedProcessingMs.get()
            val next = if (previous <= 0) {
                durationMs
            } else {
                (previous * EWMA_PREVIOUS_WEIGHT + durationMs) / (EWMA_PREVIOUS_WEIGHT + 1)
            }
            if (observedProcessingMs.compareAndSet(previous, next)) break
        }
    }

    /** WARN не чаще раза в 5 с: иначе диагностика сама становится узким местом. */
    private fun warnRateLimited(message: String) {
        val nowMs = now()
        val previous = lastWarnAt.get()
        if (nowMs - previous < WARN_INTERVAL_MS) return
        if (lastWarnAt.compareAndSet(previous, nowMs)) logger.warn(message)
    }

    private fun isRetriableStatus(status: Int): Boolean =
        status == 429 || status == 502 || status == 503 || status == 504

    private fun kindOfStatus(status: Int): String = when {
        status == 429 -> "http_429"
        status in 500..599 -> "http_5xx"
        else -> "http_$status"
    }

    /** `Retry-After` отдаётся в секундах; ограничиваем паузу разумным диапазоном. */
    private fun parseRetryAfterMs(response: HttpResponse<String>): Long {
        val header = response.headers().firstValue("Retry-After").orElse(null)
        val seconds = header?.trim()?.toLongOrNull()
        val result = if (seconds != null) {
            seconds * 1000L
        } else {
            DEFAULT_RETRY_AFTER_MS
        }
        return result.coerceIn(0L, RETRY_BACKOFF_MAX_MS * 10)
    }

    private fun attemptCounter(attempt: Int, outcome: String): Counter =
        meterRegistry.counter(
            "payment_attempts",
            "account", accountName,
            "attempt", attempt.toString(),
            "outcome", outcome,
        )

    private fun retryCounter(reason: String): Counter =
        meterRegistry.counter("payment_retry", "account", accountName, "reason", reason)

    private fun failureCounter(kind: String, cause: String): Counter =
        meterRegistry.counter("payment_failure_causes", "account", accountName, "kind", kind, "cause", cause)

    private fun outcomeCounter(success: Boolean, label: String): Counter =
        meterRegistry.counter(
            "shop_payment_finished",
            "account", accountName,
            "outcome", if (success) "SUCCESS" else "FAIL",
            "failReason", label,
        )

    override fun price() = properties.price

    override fun rateLimitPerSec() = properties.rateLimitPerSec

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

    private data class PaymentContext(
        val paymentId: UUID,
        val amount: Int,
        val paymentStartedAt: Long,
        val deadline: Long,
        val acceptedAt: Long,
        val attempt: Int = 1,
        val enqueuedAt: Long = 0L,
    )
}

fun now() = System.currentTimeMillis()
