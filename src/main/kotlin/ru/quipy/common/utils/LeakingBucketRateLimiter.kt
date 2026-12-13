package ru.quipy.common.utils

import org.slf4j.Logger
import org.slf4j.LoggerFactory
import java.time.Duration

class LeakingBucketRateLimiter(
    private val rate: Long,
    private val window: Duration,
    private val bucketSize: Int,
) : RateLimiter {

    init {
        require(rate > 0) { "rate must be positive" }
        require(!window.isZero && !window.isNegative) { "window must be positive" }
        require(bucketSize > 0) { "bucketSize must be positive" }
    }

    /** Интервал между допусками: window / rate. */
    private val intervalNanos: Long = (window.toNanos() / rate).coerceAtLeast(1L)

    /** Запас на залп: bucketSize запросов проходят в пределах bucketSize-1 интервалов. */
    private val burstToleranceNanos: Long = intervalNanos * (bucketSize - 1)

    private val lock = Any()

    /** Теоретическое время следующего допуска (TAT в GCRA). */
    private var theoreticalArrivalNanos: Long = System.nanoTime()

    override fun tick(): Boolean = tryAcquireOrWaitMs() == 0L

    fun tryAcquireOrWaitMs(): Long = synchronized(lock) {
        val now = System.nanoTime()
        val waitNanos = (theoreticalArrivalNanos - burstToleranceNanos) - now
        if (waitNanos > 0L) {
            // Бакет пуст: сообщаем точное время до следующего слота вместо фиксированной пробы.
            ((waitNanos + NANOS_PER_MILLI - 1L) / NANOS_PER_MILLI).coerceAtLeast(1L)
        } else {
            theoreticalArrivalNanos = maxOf(theoreticalArrivalNanos, now) + intervalNanos
            0L
        }
    }

    /**
     * Бронирует ближайший слот и возвращает задержку в мс до отправки (`0` — можно сразу)
     */
    fun reserveDelayMs(): Long = synchronized(lock) {
        val now = System.nanoTime()
        val slotNanos = maxOf(theoreticalArrivalNanos, now - burstToleranceNanos)
        theoreticalArrivalNanos = slotNanos + intervalNanos
        val waitNanos = slotNanos - now
        if (waitNanos <= 0L) 0L else (waitNanos + NANOS_PER_MILLI - 1L) / NANOS_PER_MILLI
    }

    companion object {
        private val logger: Logger = LoggerFactory.getLogger(LeakingBucketRateLimiter::class.java)

        private const val NANOS_PER_MILLI = 1_000_000L

        /**
         * Человекочитаемое описание конфигурации для лога старта.
         */
        fun describe(rate: Long, window: Duration, bucketSize: Int): String {
            val intervalMs = (window.toMillis() / rate).coerceAtLeast(1L)
            val effectiveRps = 1000.0 / intervalMs
            return "rate=$rate per $window, interval=$intervalMs ms (~%.2f rps), burst=$bucketSize"
                .format(effectiveRps)
        }
    }
}
