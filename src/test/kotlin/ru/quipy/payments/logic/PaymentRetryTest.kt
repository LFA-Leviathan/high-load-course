package ru.quipy.payments.logic

import com.sun.net.httpserver.HttpServer
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.mockito.Mockito.mock
import org.mockito.Mockito.withSettings
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.InetSocketAddress
import java.time.Duration
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class PaymentRetryTest {
    private val server = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
    private val registry = SimpleMeterRegistry()
    private val calls = AtomicInteger()
    private val workers = Executors.newCachedThreadPool()
    private val store = mock<EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>>(
        withSettings().defaultAnswer { null },
    )
    private val adapter = PaymentExternalSystemAdapterImpl(
        properties = PaymentAccountProperties("shop", "acc-7", 4, 20, 1, Duration.ofMillis(50), true),
        paymentESService = store,
        paymentProviderHostPort = "127.0.0.1:${server.address.port}",
        token = "test",
        meterRegistry = registry,
        expectedProcessingTimeMs = 0,
        maxAttempts = 3,
        retryBackoffMs = 0,
    )

    @AfterEach
    fun close() {
        server.stop(0)
        workers.shutdownNow()
        registry.close()
    }

    private fun runPayment(vararg statuses: Int, budgetMs: Long = 6000, slowFirst: Boolean = false) {
        server.executor = workers
        server.createContext("/external/process") { request ->
            val index = calls.getAndIncrement()
            if (slowFirst && index == 0) {
                Thread.sleep(SLOW_RESPONSE_MS)
                request.close()
                return@createContext
            }
            val status = statuses[index]
            val body = """{"transactionId":"tx","paymentId":"id","result":true}""".toByteArray()
            request.sendResponseHeaders(status, body.size.toLong())
            request.responseBody.use { it.write(body) }
        }
        server.start()
        val start = System.currentTimeMillis()
        adapter.performPaymentAsync(UUID.randomUUID(), 100, start, start + budgetMs)
        awaitFinalOutcome()
    }

    private fun awaitFinalOutcome() {
        val deadline = System.currentTimeMillis() + OUTCOME_TIMEOUT_MS
        while (System.currentTimeMillis() < deadline) {
            if (registry.find("shop_payment_finished").counters().isNotEmpty()) {
                Thread.sleep(SETTLE_MS)
                return
            }
            Thread.sleep(10)
        }
        throw AssertionError("Финальный исход платежа не зафиксирован за $OUTCOME_TIMEOUT_MS мс")
    }

    private fun checkCounts(sent: Int, repeats: Int, recovered: Int) {
        assertEquals(sent, calls.get())
        assertEquals(repeats.toDouble(), counterSum("payment_retry"))
        assertEquals(recovered.toDouble(), counterSum("payment_recovered"))
    }

    private fun counterSum(name: String): Double =
        registry.find(name).counters().sumOf { it.count() }

    @Test
    fun countsOnlyExtraCallsAndOneRecovery() {
        runPayment(503, 502, 200)
        checkCounts(sent = 3, repeats = 2, recovered = 1)
    }

    @Test
    fun stopsAtAttemptLimit() {
        runPayment(503, 503, 503)
        checkCounts(sent = 3, repeats = 2, recovered = 0)
    }

    @Test
    fun skipsPermanentFailures() {
        runPayment(400)
        checkCounts(sent = 1, repeats = 0, recovered = 0)
    }

    @Test
    fun skipsExpiredPayments() {
        runPayment(budgetMs = 0)
        checkCounts(sent = 0, repeats = 0, recovered = 0)
    }

    @Test
    fun doesNotRetryAfterProviderTimeout() {
        runPayment(200, 200, slowFirst = true)
        checkCounts(sent = 1, repeats = 0, recovered = 0)
        assertEquals(1.0, registry.find("shop_payment_finished").tag("outcome", "FAIL").counter()?.count())
    }

    companion object {
        private const val SLOW_RESPONSE_MS = 300L
        private const val OUTCOME_TIMEOUT_MS = 10_000L
        private const val SETTLE_MS = 50L
    }
}
