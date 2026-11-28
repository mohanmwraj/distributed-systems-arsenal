package com.arsenal.agentic.concurrency;

import java.time.Duration;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Thread-safe token bucket: sustained rate {@code permitsPerSecond}, bursts up to {@code burst}.
 *
 * <p>Two Java 21 details that matter in an interview:
 * <ul>
 *   <li><b>ReentrantLock, not {@code synchronized}.</b> On JDK 21 a virtual thread that blocks
 *       inside a {@code synchronized} block pins its carrier thread (fixed in JDK 24 by JEP 491).
 *       The critical section here is tiny, but the habit matters when this runs on virtual
 *       threads.</li>
 *   <li><b>Never sleep while holding the lock.</b> The lock only guards the refill/take
 *       arithmetic; waiting happens outside it so other threads can keep taking tokens.</li>
 * </ul>
 * Refill is lazy (computed from elapsed nanos on each call), so there is no background thread.
 */
public final class TokenBucketRateLimiter implements RateLimiter {

    /** Abstraction over sleeping so tests can drive the limiter with a fake clock. */
    @FunctionalInterface
    public interface Sleeper {
        void sleepNanos(long nanos) throws InterruptedException;
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final double capacity;
    private final double permitsPerNano;
    private final LongSupplier nanoClock;
    private final Sleeper sleeper;

    // Guarded by lock.
    private double tokens;
    private long lastRefillNanos;

    public TokenBucketRateLimiter(double permitsPerSecond, int burst) {
        this(permitsPerSecond, burst, System::nanoTime, nanos -> Thread.sleep(Duration.ofNanos(nanos)));
    }

    TokenBucketRateLimiter(double permitsPerSecond, int burst, LongSupplier nanoClock, Sleeper sleeper) {
        if (permitsPerSecond <= 0 || burst < 1) {
            throw new IllegalArgumentException("permitsPerSecond must be > 0 and burst >= 1");
        }
        this.capacity = burst;
        this.permitsPerNano = permitsPerSecond / 1_000_000_000d;
        this.nanoClock = nanoClock;
        this.sleeper = sleeper;
        this.tokens = burst;
        this.lastRefillNanos = nanoClock.getAsLong();
    }

    /**
     * Takes one token, waiting up to {@code timeout} for the bucket to refill.
     *
     * @return {@code true} if a token was taken, {@code false} if it would take longer than
     *         {@code timeout} (caller should shed load rather than queue indefinitely)
     */
    @Override
    public boolean tryAcquire(Duration timeout) throws InterruptedException {
        long deadline = nanoClock.getAsLong() + timeout.toNanos();
        while (true) {
            long waitNanos;
            lock.lock();
            try {
                long now = nanoClock.getAsLong();
                refill(now);
                if (tokens >= 1d) {
                    tokens -= 1d;
                    return true;
                }
                waitNanos = (long) Math.ceil((1d - tokens) / permitsPerNano);
                if (now + waitNanos > deadline) {
                    return false;
                }
            } finally {
                lock.unlock();
            }
            // Sleep outside the lock. Another thread may take the token first; then we loop.
            sleeper.sleepNanos(waitNanos);
        }
    }

    /** Current token count, for metrics and tests. */
    public double availableTokens() {
        lock.lock();
        try {
            refill(nanoClock.getAsLong());
            return tokens;
        } finally {
            lock.unlock();
        }
    }

    private void refill(long now) {
        long elapsed = now - lastRefillNanos;
        if (elapsed > 0) {
            tokens = Math.min(capacity, tokens + elapsed * permitsPerNano);
            lastRefillNanos = now;
        }
    }
}
