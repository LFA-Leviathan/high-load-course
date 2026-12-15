package ru.quipy.apigateway

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ru.quipy.common.utils.*
import ru.quipy.payments.logic.PaymentExternalSystemAdapter
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

@Configuration
class IngressRateLimiterConfig {

    companion object {
        private val logger = LoggerFactory.getLogger(IngressRateLimiterConfig::class.java)

        private const val LIMITER_WINDOW_SECONDS = 1L
    }

    private val rateGauge = AtomicLong(0L)
    private val capacityGauge = AtomicLong(0L)

    @Value("\${ingress.rate-limiter.enabled}")
    var ingressRateLimiterEnabled: Boolean = false

    @Value("\${ingress.rate-limiter.type}")
    lateinit var rateLimiterType: String

    @Value("\${ingress.rate-limiter.rate}")
    var rate: Int = 0

    @Value("\${ingress.rate-limiter.window-seconds:1}")
    var configuredWindowSeconds: Long = 1L
    private val windowSeconds: Long = LIMITER_WINDOW_SECONDS

    @Value("\${ingress.rate-limiter.bucket-size}")
    var bucketSize: Int = 0

    @Value("\${ingress.rate-limiter.long-bucket-size:1024}")
    var longBucketSize: Int = 1024

    @Value("\${ingress.rate-limiter.burst-capacity}")
    var burstCapacity: Int = 0

    @Bean
    fun ingressRateLimiter(
        meterRegistry: MeterRegistry,
        accounts: List<PaymentExternalSystemAdapter>,
    ): IngressRateLimiter {
        if (!ingressRateLimiterEnabled) {
            logger.warn("Ingress rate limiter is disabled: all incoming payment requests are admitted")
            return IngressRateLimiter(shortDeadlineDelegate = null, meterRegistry = meterRegistry)
        }

        val account = accounts.filter { it.isEnabled() }.singleOrNull()
        if (account != null) {
            rate = account.rateLimitPerSec()
        } else if (accounts.isNotEmpty()) {
            logger.warn(
                "Ingress rate left at {} rps: {} enabled accounts, expected one",
                rate, accounts.count { it.isEnabled() }
            )
        }

        if (configuredWindowSeconds != LIMITER_WINDOW_SECONDS) {
            logger.warn(
                "ingress.rate-limiter.window-seconds={} ignored: window is fixed to {} s, " +
                    "otherwise the effective rate is divided by {}",
                configuredWindowSeconds, LIMITER_WINDOW_SECONDS, configuredWindowSeconds,
            )
        }

        val configuredBucket = longBucketSize
        val limiter = createLimiter(configuredBucket)

        rateGauge.set(rate.toLong())
        capacityGauge.set(configuredBucket.toLong())
        Gauge.builder("ingress_rate_limiter_rate", rateGauge) { it.get().toDouble() }
            .register(meterRegistry)
        Gauge.builder("ingress_rate_limiter_capacity", capacityGauge) { it.get().toDouble() }
            .register(meterRegistry)

        logger.warn(
            "Ingress rate limiter enabled: type={}, rate={} rps, window={}s, bucket={}, account={}",
            rateLimiterType, rate, windowSeconds, configuredBucket, account?.name() ?: "property"
        )
        return IngressRateLimiter(
            shortDeadlineDelegate = limiter,
            longDeadlineDelegate = limiter,
            meterRegistry = meterRegistry,
        )
    }

    private fun createLimiter(configuredBucketSize: Int): RateLimiter = when (rateLimiterType) {
        "sliding" -> SlidingWindowRateLimiter(rate.toLong(), Duration.ofSeconds(windowSeconds))

        "fixed" -> FixedWindowRateLimiter(rate, windowSeconds, TimeUnit.SECONDS)

        "token-bucket" ->
            TokenBucketRateLimiter(rate, maxOf(burstCapacity, configuredBucketSize), windowSeconds, TimeUnit.SECONDS)

        "leaking-bucket" ->
            LeakingBucketRateLimiter(rate.toLong(), Duration.ofSeconds(windowSeconds), configuredBucketSize)

        "counting" -> CountingRateLimiter(rate, windowSeconds, TimeUnit.SECONDS)

        "composite-burst" -> CompositeRateLimiter(
            SlidingWindowRateLimiter(rate.toLong(), Duration.ofSeconds(windowSeconds)),
            TokenBucketRateLimiter(rate, burstCapacity, windowSeconds, TimeUnit.SECONDS),
        )

        "paced" -> {
            val intervalMs = ((windowSeconds * 1000 + rate - 1) / rate) + 1
            logger.warn(
                "Ingress rate limiter paced: rate={} per {}s -> interval={} ms (~{} rps)",
                rate, windowSeconds, intervalMs,
                if (intervalMs > 0) 1000 / intervalMs else 0
            )
            PacedRateLimiter(intervalMs)
        }

        else -> {
            logger.warn("Unknown ingress rate limiter type '{}', falling back to sliding window", rateLimiterType)
            SlidingWindowRateLimiter(rate.toLong(), Duration.ofSeconds(windowSeconds))
        }
    }
}
