package com.arsenal.migration.sql;

import java.io.Serializable;
import java.util.function.LongUnaryOperator;

/**
 * Bounded exponential backoff with full jitter.
 *
 * <p>Full jitter (a uniform delay in {@code [0, min(cap, base * 2^(attempt-1))]}) matters at
 * this scale. When a Cloud SQL failover drops every connection, hundreds of workers fail in the
 * same second; deterministic backoff would have them all retry in the same second too, which is
 * a thundering herd against a database that is just coming back.
 *
 * @param maxAttempts total attempts including the first; after the last, the error is thrown
 *                    and Dataflow's own bundle retry takes over
 */
public record RetryPolicy(int maxAttempts, long baseDelayMillis, long maxDelayMillis) implements Serializable {

    public RetryPolicy {
        if (maxAttempts < 1 || baseDelayMillis < 0 || maxDelayMillis < baseDelayMillis) {
            throw new IllegalArgumentException("Invalid retry policy");
        }
    }

    public static RetryPolicy withMaxAttempts(int maxAttempts) {
        return new RetryPolicy(maxAttempts, 200, 10_000);
    }

    /**
     * @param attempt 1-based number of the attempt that just failed
     * @param random returns a uniform value in {@code [0, bound]} for a given bound
     */
    public long delayMillis(int attempt, LongUnaryOperator random) {
        long ceiling = Math.min(maxDelayMillis, baseDelayMillis << Math.min(attempt - 1, 20));
        return random.applyAsLong(ceiling);
    }
}
