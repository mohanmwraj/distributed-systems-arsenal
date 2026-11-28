package com.arsenal.agentic.concurrency;

import java.time.Duration;
import java.util.Objects;

/**
 * Thrown when a bulkhead, rate limiter or admission gate refuses work. Mapped to
 * {@code 429 Too Many Requests} with a {@code Retry-After} header, which turns overload into
 * explicit backpressure instead of unbounded queueing and timeouts.
 */
public class CapacityExceededException extends RuntimeException {

    private final transient Duration retryAfter;

    public CapacityExceededException(String message, Duration retryAfter) {
        super(message);
        this.retryAfter = Objects.requireNonNull(retryAfter, "retryAfter");
    }

    public Duration retryAfter() {
        return retryAfter;
    }
}
