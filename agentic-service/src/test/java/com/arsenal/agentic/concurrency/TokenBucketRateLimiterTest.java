package com.arsenal.agentic.concurrency;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TokenBucketRateLimiterTest {

    @Test
    void allowsABurstThenRefillsAtTheConfiguredRate() throws InterruptedException {
        AtomicLong clock = new AtomicLong();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10, 5, clock::get, clock::addAndGet);

        for (int i = 0; i < 5; i++) {
            assertThat(limiter.tryAcquire(Duration.ZERO)).as("burst token %d", i).isTrue();
        }
        assertThat(limiter.tryAcquire(Duration.ZERO)).isFalse();

        // At 10/s the next token is 100 ms away: a 50 ms deadline fails fast without sleeping...
        long before = clock.get();
        assertThat(limiter.tryAcquire(Duration.ofMillis(50))).isFalse();
        assertThat(clock.get()).isEqualTo(before);
        // ...and a 150 ms deadline sleeps exactly until the refill.
        assertThat(limiter.tryAcquire(Duration.ofMillis(150))).isTrue();
        // Allow a few nanoseconds of floating-point slack in the refill arithmetic.
        assertThat(clock.get() - before).isBetween(Duration.ofMillis(100).toNanos(), Duration.ofMillis(100).toNanos() + 1_000);
    }

    @Test
    void idleTimeRefillsOnlyUpToTheBurstCapacity() throws InterruptedException {
        AtomicLong clock = new AtomicLong();
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(10, 3, clock::get, clock::addAndGet);
        for (int i = 0; i < 3; i++) {
            limiter.tryAcquire(Duration.ZERO);
        }

        clock.addAndGet(Duration.ofHours(1).toNanos());

        assertThat(limiter.availableTokens()).isEqualTo(3.0);
    }

    @Test
    void concurrentCallersNeverExceedBurstPlusRate() throws Exception {
        double rate = 200;
        int burst = 20;
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(rate, burst);
        AtomicLong granted = new AtomicLong();
        CountDownLatch start = new CountDownLatch(1);
        long durationNanos = Duration.ofMillis(300).toNanos();

        long began;
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> workers = new ArrayList<>();
            for (int t = 0; t < 64; t++) {
                workers.add(pool.submit(() -> {
                    start.await();
                    long end = System.nanoTime() + durationNanos;
                    while (System.nanoTime() < end) {
                        if (limiter.tryAcquire(Duration.ZERO)) {
                            granted.incrementAndGet();
                        }
                    }
                    return null;
                }));
            }
            began = System.nanoTime();
            start.countDown();
            for (Future<?> worker : workers) {
                worker.get();
            }
        }
        double elapsedSeconds = (System.nanoTime() - began) / 1e9;
        assertThat(granted.get()).isLessThanOrEqualTo((long) Math.ceil(burst + rate * elapsedSeconds) + 1);
        assertThat(granted.get()).isGreaterThanOrEqualTo(burst);
    }
}
