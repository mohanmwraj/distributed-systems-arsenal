package com.arsenal.agentic.concurrency;

import java.time.Duration;

/**
 * Rate-based admission control.
 *
 * <ul>
 *   <li>{@link TokenBucketRateLimiter}: one bucket per JVM.</li>
 *   <li>{@link RedisTokenBucketRateLimiter}: one bucket shared by every replica.</li>
 *   <li>{@link FailoverRateLimiter}: the shared bucket, degrading to a per-replica share when
 *       Redis is unavailable.</li>
 * </ul>
 */
@FunctionalInterface
public interface RateLimiter {

    /**
     * Takes one permit, waiting at most {@code timeout} for it.
     *
     * @return {@code false} if no permit is available in time; the caller sheds load (HTTP 429)
     *         instead of queueing indefinitely
     */
    boolean tryAcquire(Duration timeout) throws InterruptedException;

    /** Always grants. Used when admission control is disabled. */
    static RateLimiter unlimited() {
        return timeout -> true;
    }
}
