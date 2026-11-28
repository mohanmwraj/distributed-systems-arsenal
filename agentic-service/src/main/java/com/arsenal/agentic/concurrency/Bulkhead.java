package com.arsenal.agentic.concurrency;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Semaphore bulkhead: caps how many callers may be inside a protected section at once.
 *
 * <p>With platform threads the thread pool was an implicit bulkhead. With virtual threads it is
 * not: 50,000 requests can all reach the LLM client at once. This class restores the limit
 * explicitly. The semaphore is <em>fair</em> (FIFO) so a steady stream of new arrivals cannot
 * starve a caller that has been waiting; fairness costs some throughput, which is the right
 * trade for user-facing latency.
 */
public final class Bulkhead {

    private final String name;
    private final int capacity;
    private final Duration maxWait;
    private final Semaphore permits;

    public Bulkhead(String name, int capacity, Duration maxWait) {
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be >= 1");
        }
        this.name = Objects.requireNonNull(name, "name");
        this.capacity = capacity;
        this.maxWait = Objects.requireNonNull(maxWait, "maxWait");
        this.permits = new Semaphore(capacity, true);
    }

    /**
     * Runs {@code work} while holding a permit.
     *
     * @throws CapacityExceededException if no permit frees up within {@code maxWait}
     */
    public <T> T execute(Callable<T> work) throws Exception {
        return execute(work, maxWait);
    }

    /**
     * Same as {@link #execute(Callable)} with a caller-chosen wait. Interactive callers pass a
     * short wait and shed load quickly; background jobs pass a long one and queue patiently.
     */
    public <T> T execute(Callable<T> work, Duration wait) throws Exception {
        if (!permits.tryAcquire(wait.toNanos(), TimeUnit.NANOSECONDS)) {
            throw new CapacityExceededException(
                    "Bulkhead '" + name + "' is saturated (" + capacity + " concurrent calls)", wait);
        }
        try {
            return work.call();
        } finally {
            permits.release();
        }
    }

    public int availablePermits() {
        return permits.availablePermits();
    }

    public int capacity() {
        return capacity;
    }
}
