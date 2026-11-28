package com.arsenal.agentic.synthetic;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Lifecycle and progress of one asynchronous generation job.
 *
 * <p>State machine: QUEUED -> RUNNING -> {SUCCEEDED | PARTIALLY_SUCCEEDED | FAILED | CANCELLED},
 * plus QUEUED -> CANCELLED. Transitions use CAS; the terminal transition is guarded by an
 * {@link AtomicBoolean} so exactly one thread "wins" finishing the job. {@code error} and
 * {@code finishedAt} are written <em>before</em> the volatile {@code status} write, so any
 * reader that observes a terminal status also observes them (happens-before via the volatile).
 */
public final class GenerationJob {

    public enum Status {
        QUEUED, RUNNING, SUCCEEDED, PARTIALLY_SUCCEEDED, FAILED, CANCELLED;

        boolean terminal() {
            return this != QUEUED && this != RUNNING;
        }
    }

    public record Snapshot(
            UUID id,
            Status status,
            GenerationSpec spec,
            String outputObject,
            GenerationStats.Snapshot stats,
            Instant createdAt,
            Instant finishedAt,
            String error) {
    }

    private final UUID id;
    private final GenerationSpec spec;
    private final String outputObject;
    private final Instant createdAt;
    private final GenerationStats stats = new GenerationStats();
    private final AtomicReference<Status> status = new AtomicReference<>(Status.QUEUED);
    private final AtomicBoolean finished = new AtomicBoolean();
    private volatile boolean cancelRequested;
    private volatile ExecutorService batchExecutor;
    private volatile Instant finishedAt;
    private volatile String error;

    GenerationJob(UUID id, GenerationSpec spec, String outputObject, Instant createdAt) {
        this.id = id;
        this.spec = spec;
        this.outputObject = outputObject;
        this.createdAt = createdAt;
    }

    public UUID id() {
        return id;
    }

    GenerationSpec spec() {
        return spec;
    }

    String outputObject() {
        return outputObject;
    }

    GenerationStats stats() {
        return stats;
    }

    boolean cancelRequested() {
        return cancelRequested;
    }

    boolean markRunning() {
        return !cancelRequested && status.compareAndSet(Status.QUEUED, Status.RUNNING);
    }

    void attachBatchExecutor(ExecutorService executor) {
        this.batchExecutor = executor;
        if (cancelRequested) {
            executor.shutdownNow(); // cancel raced with attach
        }
    }

    /**
     * Requests cancellation. Interrupts in-flight batches; virtual threads blocked in socket I/O
     * are woken by the interrupt. The job's own thread observes the flag and finishes as
     * CANCELLED, which also guarantees its admission slot is released.
     */
    void requestCancel() {
        cancelRequested = true;
        ExecutorService executor = batchExecutor;
        if (executor != null) {
            executor.shutdownNow();
        }
    }

    void complete() {
        Status terminal;
        long accepted = stats.acceptedCount();
        if (cancelRequested) {
            terminal = Status.CANCELLED;
        } else if (accepted >= spec.totalRecords()) {
            terminal = Status.SUCCEEDED;
        } else {
            // Short of target: failed batches, or the stratum ran out of unique rows (heavy dedupe).
            terminal = accepted > 0 ? Status.PARTIALLY_SUCCEEDED : Status.FAILED;
        }
        finish(terminal, null);
    }

    void fail(Throwable cause) {
        finish(cancelRequested ? Status.CANCELLED : Status.FAILED, cause.getClass().getSimpleName() + ": "
                + cause.getMessage());
    }

    private void finish(Status terminal, String errorMessage) {
        if (!finished.compareAndSet(false, true)) {
            return;
        }
        this.error = errorMessage;
        this.finishedAt = Instant.now();
        status.set(terminal);
    }

    boolean isTerminal() {
        return status.get().terminal();
    }

    Instant finishedAt() {
        return finishedAt;
    }

    public Snapshot snapshot() {
        Status current = status.get();
        return new Snapshot(id, current, spec, outputObject, stats.snapshot(), createdAt, finishedAt, error);
    }
}
