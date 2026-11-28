package com.arsenal.agentic.concurrency;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.dao.QueryTimeoutException;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The degradation contract the chaos experiments rely on: a Redis outage costs one failed call
 * per circuit window, not one Redis timeout per request, and admission stays bounded throughout.
 */
class FailoverRateLimiterTest {

    private final AtomicLong clock = new AtomicLong();
    private final AtomicBoolean redisUp = new AtomicBoolean(true);
    private final AtomicInteger primaryCalls = new AtomicInteger();
    private final AtomicInteger fallbackCalls = new AtomicInteger();
    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();

    private final RateLimiter primary = timeout -> {
        primaryCalls.incrementAndGet();
        if (!redisUp.get()) {
            throw new QueryTimeoutException("Redis command timed out");
        }
        return true;
    };
    private final RateLimiter fallback = timeout -> {
        fallbackCalls.incrementAndGet();
        return true;
    };
    private final FailoverRateLimiter limiter =
            new FailoverRateLimiter(primary, fallback, Duration.ofSeconds(10), meters, clock::get);

    @Test
    void usesTheSharedLimiterWhileItIsHealthy() throws InterruptedException {
        assertThat(limiter.tryAcquire(Duration.ZERO)).isTrue();
        assertThat(limiter.tryAcquire(Duration.ZERO)).isTrue();

        assertThat(primaryCalls).hasValue(2);
        assertThat(fallbackCalls).hasValue(0);
        assertThat(limiter.isOpen()).isFalse();
    }

    @Test
    void aRedisFailureFallsBackAndSkipsRedisForTheWholeOpenWindow() throws InterruptedException {
        redisUp.set(false);

        assertThat(limiter.tryAcquire(Duration.ZERO)).as("the failing call is still admitted").isTrue();
        assertThat(limiter.isOpen()).isTrue();

        clock.addAndGet(Duration.ofSeconds(9).toNanos());
        for (int i = 0; i < 100; i++) {
            limiter.tryAcquire(Duration.ZERO);
        }

        assertThat(primaryCalls).as("Redis is tried once per window, not per request").hasValue(1);
        assertThat(fallbackCalls).hasValue(101);
        assertThat(meters.counter("arsenal.ratelimit.primary.failures").count()).isEqualTo(1.0);
        assertThat(meters.get("arsenal.ratelimit.circuit.open").gauge().value()).isEqualTo(1.0);
    }

    @Test
    void afterTheWindowItRetriesRedisAndClosesOnSuccess() throws InterruptedException {
        redisUp.set(false);
        limiter.tryAcquire(Duration.ZERO);

        clock.addAndGet(Duration.ofSeconds(11).toNanos());
        redisUp.set(true);
        assertThat(limiter.tryAcquire(Duration.ZERO)).isTrue();

        assertThat(primaryCalls).hasValue(2);
        assertThat(limiter.isOpen()).isFalse();
        limiter.tryAcquire(Duration.ZERO);
        assertThat(primaryCalls).hasValue(3);
    }

    @Test
    void aStillFailingRedisReopensTheCircuit() throws InterruptedException {
        redisUp.set(false);
        limiter.tryAcquire(Duration.ZERO);
        clock.addAndGet(Duration.ofSeconds(11).toNanos());

        limiter.tryAcquire(Duration.ZERO);
        limiter.tryAcquire(Duration.ZERO);

        assertThat(primaryCalls).as("one half-open probe, then open again").hasValue(2);
        assertThat(limiter.isOpen()).isTrue();
    }

    @Test
    void theFallbackDecisionIsHonouredIncludingRejection() throws InterruptedException {
        FailoverRateLimiter strict = new FailoverRateLimiter(
                timeout -> {
                    throw new QueryTimeoutException("down");
                },
                timeout -> false, Duration.ofSeconds(10), meters, clock::get);

        assertThat(strict.tryAcquire(Duration.ofMillis(5))).as("degraded, but still bounded").isFalse();
    }
}
