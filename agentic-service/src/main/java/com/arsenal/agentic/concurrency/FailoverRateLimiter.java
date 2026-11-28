package com.arsenal.agentic.concurrency;

import java.time.Duration;
import java.util.function.LongSupplier;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Prefers a shared limiter (Redis) and degrades to a per-replica limiter when the shared one
 * fails.
 *
 * <p><b>The policy, and why:</b>
 * <ul>
 *   <li><b>Fail open to a bounded local bucket.</b> Failing closed is wrong: a Redis failover
 *       takes seconds, and rejecting every LLM call meanwhile turns a cache-tier blip into a full
 *       outage. Failing open to "unlimited" is wrong too: every replica would hit the provider at
 *       full speed at once.</li>
 *   <li><b>The fallback is a share.</b> It is sized at {@code globalRate / expectedReplicas}
 *       by the caller. If HPA has scaled past the expected count, the aggregate exceeds the
 *       global rate for the duration of the outage. That excess is bounded and temporary, and
 *       the provider's own 429s (mapped to 503 + {@code Retry-After}) are the backstop.</li>
 *   <li><b>Circuit breaker.</b> After a failure the primary is skipped for
 *       {@code openDuration}. Without this, every call would first wait out a Redis timeout,
 *       adding that latency to every request during the outage and holding a thread each
 *       time.</li>
 *   <li><b>Half-open by time.</b> The first call after {@code openDuration} tries the primary
 *       again. Success closes the circuit; failure re-opens it.</li>
 *   <li><b>Any {@code RuntimeException} trips it.</b> Spring translates most Redis failures to
 *       {@code DataAccessException}, but a client-library exception that escapes translation
 *       must not escape to the request either, so the catch is deliberately broad.</li>
 * </ul>
 */
public final class FailoverRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(FailoverRateLimiter.class);

    private final RateLimiter primary;
    private final RateLimiter fallback;
    private final long openNanos;
    private final LongSupplier nanoClock;
    private final Counter primaryFailures;
    private final Counter fallbackDecisions;

    // Benign races: two threads tripping at once both write "open until roughly now + openNanos".
    private volatile boolean open;
    private volatile long openUntilNanos;

    public FailoverRateLimiter(RateLimiter primary, RateLimiter fallback, Duration openDuration,
            MeterRegistry meterRegistry) {
        this(primary, fallback, openDuration, meterRegistry, System::nanoTime);
    }

    FailoverRateLimiter(RateLimiter primary, RateLimiter fallback, Duration openDuration, MeterRegistry meterRegistry,
            LongSupplier nanoClock) {
        if (openDuration.isNegative() || openDuration.isZero()) {
            throw new IllegalArgumentException("openDuration must be positive");
        }
        this.primary = primary;
        this.fallback = fallback;
        this.openNanos = openDuration.toNanos();
        this.nanoClock = nanoClock;
        this.primaryFailures = Counter.builder("arsenal.ratelimit.primary.failures")
                .description("Shared rate limiter calls that failed and fell back to the local limiter")
                .register(meterRegistry);
        this.fallbackDecisions = Counter.builder("arsenal.ratelimit.fallback.decisions")
                .description("Admission decisions made by the per-replica fallback limiter")
                .register(meterRegistry);
        Gauge.builder("arsenal.ratelimit.circuit.open", this, l -> l.isOpen() ? 1 : 0)
                .description("1 while the shared rate limiter is bypassed")
                .register(meterRegistry);
    }

    @Override
    public boolean tryAcquire(Duration timeout) throws InterruptedException {
        long started = nanoClock.getAsLong();
        if (open && started - openUntilNanos < 0) {
            return useFallback(timeout);
        }
        boolean granted;
        try {
            granted = primary.tryAcquire(timeout);
        } catch (InterruptedException e) {
            throw e;
        } catch (RuntimeException e) {
            long now = nanoClock.getAsLong();
            openUntilNanos = now + openNanos;
            boolean wasOpen = open;
            open = true;
            primaryFailures.increment();
            if (!wasOpen) {
                log.warn("Shared rate limiter unavailable; using the per-replica fallback for {} ms: {}",
                        openNanos / 1_000_000, e.toString());
            }
            Duration remaining = timeout.minusNanos(now - started);
            return useFallback(remaining.isNegative() ? Duration.ZERO : remaining);
        }
        if (open) {
            open = false;
            log.info("Shared rate limiter recovered");
        }
        return granted;
    }

    /** True while the primary is being bypassed. */
    public boolean isOpen() {
        return open && nanoClock.getAsLong() - openUntilNanos < 0;
    }

    private boolean useFallback(Duration timeout) throws InterruptedException {
        fallbackDecisions.increment();
        return fallback.tryAcquire(timeout);
    }
}
