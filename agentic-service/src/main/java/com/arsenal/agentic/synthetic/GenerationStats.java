package com.arsenal.agentic.synthetic;

import java.util.concurrent.atomic.LongAdder;

/**
 * Hot counters updated by many threads. {@link LongAdder} stripes the count across cells, so
 * heavy concurrent increments do not contend on one cache line the way {@code AtomicLong} does.
 * Reads ({@code sum()}) are not atomic snapshots across counters, which is fine for progress
 * reporting.
 */
public final class GenerationStats {

    public record Snapshot(long accepted, long rejected, long duplicates, long completedBatches, long failedBatches) {
    }

    private final LongAdder accepted = new LongAdder();
    private final LongAdder rejected = new LongAdder();
    private final LongAdder duplicates = new LongAdder();
    private final LongAdder completedBatches = new LongAdder();
    private final LongAdder failedBatches = new LongAdder();

    void accepted() {
        accepted.increment();
    }

    void rejected() {
        rejected.increment();
    }

    void duplicate() {
        duplicates.increment();
    }

    void batchCompleted() {
        completedBatches.increment();
    }

    void batchFailed() {
        failedBatches.increment();
    }

    long acceptedCount() {
        return accepted.sum();
    }

    long failedBatchCount() {
        return failedBatches.sum();
    }

    public Snapshot snapshot() {
        return new Snapshot(accepted.sum(), rejected.sum(), duplicates.sum(), completedBatches.sum(),
                failedBatches.sum());
    }
}
