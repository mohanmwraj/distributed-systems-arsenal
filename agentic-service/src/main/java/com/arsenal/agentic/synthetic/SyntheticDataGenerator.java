package com.arsenal.agentic.synthetic;

import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import com.arsenal.agentic.concurrency.Bulkhead;
import com.arsenal.agentic.concurrency.CapacityExceededException;
import com.arsenal.agentic.concurrency.TokenBucketRateLimiter;
import com.arsenal.agentic.config.ArsenalProperties;
import com.arsenal.agentic.config.ConcurrencyConfiguration;
import com.arsenal.agentic.data.DocumentStore;
import com.arsenal.agentic.synthetic.GenerationSpec.SourceMode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.validation.Validator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

/**
 * Generates large, complex JSON datasets under heavy concurrent load.
 *
 * <h2>Two entry points, one engine</h2>
 * <ul>
 *   <li>{@link #generate(GenerationSpec)}: synchronous, small. Built for many concurrent HTTP
 *       callers. Batches fan out on virtual threads and rows come back in the response.</li>
 *   <li>{@link #submit(GenerationSpec)}: asynchronous, large (up to
 *       {@code max-records-per-job}). Rows stream through a single-writer sink straight into a
 *       GCS object, so memory stays flat regardless of dataset size.</li>
 * </ul>
 *
 * <h2>Concurrency controls, outermost first</h2>
 * <ol>
 *   <li><b>Job admission</b> ({@link Semaphore}, {@code tryAcquire}): rejects with 429 instead
 *       of queueing unbounded background work.</li>
 *   <li><b>Per-job in-flight cap</b>: a job cannot flood the shared LLM bulkhead and starve
 *       interactive callers.</li>
 *   <li><b>LLM bulkhead</b> (fair semaphore): global cap on concurrent model calls across all
 *       jobs and requests. Interactive callers wait briefly, background batches wait longer.</li>
 *   <li><b>Token bucket</b>: keeps request rate under the provider quota, smoothing bursts
 *       that would otherwise come back as 429s.</li>
 *   <li><b>Bounded sink queue</b>: backpressure from storage I/O to producers.</li>
 * </ol>
 * Retries: transport errors (429/5xx) are retried by the Anthropic SDK only. This class
 * retries content failures (unparseable output) once, which is a different failure class.
 * Two retry layers on the same error would multiply load during an outage.
 *
 * <h2>Correctness under concurrency</h2>
 * Exact row count via an atomic reservation counter; cross-batch de-duplication via a
 * concurrent set of 64-bit content fingerprints; deterministic row IDs derived from
 * {@code (seed, batch, position)}; stratified sampling ({@link Taxonomy}) so parallel batches
 * cover the space instead of colliding on its mode.
 */
@Service
public class SyntheticDataGenerator {

    private static final Logger log = LoggerFactory.getLogger(SyntheticDataGenerator.class);
    private static final int MAX_CONTENT_ATTEMPTS = 2;
    /** Background batches tolerate a much longer wait for an LLM permit than interactive calls. */
    private static final int BACKGROUND_WAIT_MULTIPLIER = 10;

    @FunctionalInterface
    interface RowSink {
        void accept(SyntheticRecord row) throws InterruptedException;
    }

    private final Map<SourceMode, RecordSource> sources;
    private final DocumentStore documentStore;
    private final ObjectMapper objectMapper;
    private final Validator validator;
    private final ExecutorService ioExecutor;
    private final ArsenalProperties.Synthetic config;
    private final Bulkhead llmBulkhead;
    private final TokenBucketRateLimiter llmRateLimiter;
    private final Semaphore jobSlots;
    private final ConcurrentMap<UUID, GenerationJob> jobs = new ConcurrentHashMap<>();
    private final MeterRegistry meterRegistry;
    private final Counter acceptedRows;
    private final Counter rejectedRows;
    private final Counter duplicateRows;
    private final Counter failedBatches;

    public SyntheticDataGenerator(
            List<RecordSource> recordSources,
            DocumentStore documentStore,
            ObjectMapper objectMapper,
            Validator validator,
            @Qualifier(ConcurrencyConfiguration.IO_EXECUTOR) ExecutorService ioExecutor,
            ArsenalProperties properties,
            MeterRegistry meterRegistry) {
        Map<SourceMode, RecordSource> bySource = new EnumMap<>(SourceMode.class);
        for (RecordSource source : recordSources) {
            if (bySource.put(source.mode(), source) != null) {
                throw new IllegalStateException("Two RecordSources registered for mode " + source.mode());
            }
        }
        this.sources = Collections.unmodifiableMap(bySource);
        this.documentStore = documentStore;
        this.objectMapper = objectMapper;
        this.validator = validator;
        this.ioExecutor = ioExecutor;
        this.config = properties.synthetic();
        this.llmBulkhead = new Bulkhead("synthetic-llm", config.maxConcurrentLlmCalls(), config.permitTimeout());
        this.llmRateLimiter = new TokenBucketRateLimiter(config.llmRequestsPerSecond(), config.llmBurst());
        this.jobSlots = new Semaphore(config.maxConcurrentJobs());
        this.meterRegistry = meterRegistry;
        this.acceptedRows = meterRegistry.counter("arsenal.synthetic.rows", "outcome", "accepted");
        this.rejectedRows = meterRegistry.counter("arsenal.synthetic.rows", "outcome", "rejected");
        this.duplicateRows = meterRegistry.counter("arsenal.synthetic.rows", "outcome", "duplicate");
        this.failedBatches = meterRegistry.counter("arsenal.synthetic.batches.failed");
        Gauge.builder("arsenal.synthetic.llm_permits_available", llmBulkhead, Bulkhead::availablePermits)
                .register(meterRegistry);
        Gauge.builder("arsenal.synthetic.job_slots_available", jobSlots, Semaphore::availablePermits)
                .register(meterRegistry);
    }

    // =========================================================================================
    // Synchronous API
    // =========================================================================================

    public BatchResult generate(GenerationSpec spec) {
        requireSource(spec);
        if (spec.totalRecords() > config.maxRecordsPerSyncRequest()) {
            throw new IllegalArgumentException("Synchronous requests are limited to " + config.maxRecordsPerSyncRequest()
                    + " rows; submit a job for larger datasets");
        }
        long started = System.nanoTime();
        Queue<SyntheticRecord> rows = new ConcurrentLinkedQueue<>();
        Run run = new Run(spec, new GenerationStats(), rows::add, false, config.permitTimeout());

        List<Callable<Void>> tasks = IntStream.range(0, run.batchCount)
                .<Callable<Void>>mapToObj(index -> () -> {
                    runBatchTracked(run, index);
                    return null;
                })
                .toList();

        Throwable failure = null;
        try {
            for (Future<Void> future : ioExecutor.invokeAll(tasks)) {
                try {
                    future.get();
                } catch (ExecutionException e) {
                    // Prefer surfacing capacity errors: they map to 429 + Retry-After.
                    if (failure == null || e.getCause() instanceof CapacityExceededException) {
                        failure = e.getCause();
                    }
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while generating", e);
        }
        if (rows.isEmpty() && failure != null) {
            throw failure instanceof RuntimeException re ? re : new IllegalStateException("Generation failed", failure);
        }
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;
        return new BatchResult(spec.kind(), List.copyOf(rows), run.stats.snapshot(), elapsedMs);
    }

    // =========================================================================================
    // Asynchronous API
    // =========================================================================================

    public GenerationJob.Snapshot submit(GenerationSpec spec) {
        requireSource(spec);
        if (spec.totalRecords() > config.maxRecordsPerJob()) {
            throw new IllegalArgumentException("Jobs are limited to " + config.maxRecordsPerJob() + " rows");
        }
        evictExpiredJobs();
        if (!jobSlots.tryAcquire()) {
            throw new CapacityExceededException(
                    "All " + config.maxConcurrentJobs() + " generation job slots are busy", Duration.ofSeconds(30));
        }
        UUID id = UUID.randomUUID();
        GenerationJob job = new GenerationJob(id, spec, config.outputPrefix() + "/" + id + "/dataset.jsonl", Instant.now());
        jobs.put(id, job);
        try {
            ioExecutor.execute(() -> runJob(job));
        } catch (RejectedExecutionException e) {
            jobs.remove(id);
            jobSlots.release();
            throw new CapacityExceededException("Service is shutting down", Duration.ofSeconds(30));
        }
        return job.snapshot();
    }

    public GenerationJob.Snapshot get(UUID id) {
        return find(id).snapshot();
    }

    public GenerationJob.Snapshot cancel(UUID id) {
        GenerationJob job = find(id);
        job.requestCancel();
        return job.snapshot();
    }

    private void runJob(GenerationJob job) {
        try {
            if (!job.markRunning()) {
                job.complete(); // cancelled while queued
                return;
            }
            Semaphore inFlight = new Semaphore(config.maxInFlightBatchesPerJob());
            try (OutputStream out = documentStore.openWriter(job.outputObject(), "application/x-ndjson");
                    JsonlDatasetSink sink = new JsonlDatasetSink(out, objectMapper, config.sinkQueueCapacity(),
                            job.id().toString(), Clock.systemUTC());
                    ExecutorService batches = Executors.newVirtualThreadPerTaskExecutor()) {
                Run run = new Run(job.spec(), job.stats(), sink::submit, true,
                        config.permitTimeout().multipliedBy(BACKGROUND_WAIT_MULTIPLIER));
                job.attachBatchExecutor(batches);
                // Batches are submitted lazily, so extra batches cost nothing once the target is met.
                for (int i = 0; i < run.batchCount && run.remaining.get() > 0 && !job.cancelRequested(); i++) {
                    inFlight.acquire();
                    int index = i;
                    try {
                        batches.execute(() -> {
                            try {
                                runBatchTracked(run, index);
                            } catch (Exception e) {
                                log.debug("Batch {} of job {} failed: {}", index, job.id(), e.toString());
                            } finally {
                                inFlight.release();
                            }
                        });
                    } catch (RejectedExecutionException e) {
                        inFlight.release(); // executor shut down by cancel()
                        break;
                    }
                }
            } // close order: wait for batches -> drain + flush sink -> close stream (finalizes the GCS object)
            job.complete();
        } catch (Exception e) {
            log.warn("Generation job {} failed", job.id(), e);
            job.fail(e);
        } finally {
            jobSlots.release();
        }
    }

    // =========================================================================================
    // Engine
    // =========================================================================================

    /** State shared by all batches of one generation run. Every field is thread-safe. */
    private final class Run {
        final GenerationSpec spec;
        final GenerationStats stats;
        final RowSink sink;
        final Duration permitWait;
        final int batchSize;
        final int batchCount;
        final AtomicInteger remaining;
        final DedupFilter dedup = new DedupFilter();

        Run(GenerationSpec spec, GenerationStats stats, RowSink sink, boolean lazySubmission, Duration permitWait) {
            this.spec = spec;
            this.stats = stats;
            this.sink = sink;
            this.permitWait = permitWait;
            this.batchSize = Math.min(spec.batchSizeOr(config.recordsPerBatch()), spec.totalRecords());
            int exact = (spec.totalRecords() + batchSize - 1) / batchSize;
            // Spare batches absorb duplicates and rejects. Eager LLM runs get none: every eagerly
            // submitted batch would spend tokens even after the target is met.
            boolean spare = lazySubmission || spec.mode() == SourceMode.ALGORITHMIC;
            this.batchCount = spare ? exact + Math.max(1, exact / 2) : exact;
            this.remaining = new AtomicInteger(spec.totalRecords());
        }
    }

    private void runBatchTracked(Run run, int batchIndex) throws Exception {
        if (run.remaining.get() <= 0) {
            return; // target already met by other batches
        }
        Timer.Sample sample = Timer.start(meterRegistry);
        try {
            runBatch(run, batchIndex);
            run.stats.batchCompleted();
        } catch (Exception e) {
            run.stats.batchFailed();
            failedBatches.increment();
            throw e;
        } finally {
            sample.stop(meterRegistry.timer("arsenal.synthetic.batch", "mode", run.spec.mode().name()));
        }
    }

    private void runBatch(Run run, int batchIndex) throws Exception {
        GenerationSpec spec = run.spec;
        long seed = spec.seedOrDefault();
        RecordSource source = sources.get(spec.mode());
        RecordSource.BatchPlan plan = new RecordSource.BatchPlan(spec.kind(), batchIndex, run.batchSize,
                Taxonomy.stratum(spec.kind(), seed, batchIndex), seed, spec.topicHint());

        List<SyntheticRecord> rows = spec.mode() == SourceMode.LLM
                ? llmBulkhead.execute(() -> rateLimitedGenerate(source, plan, run.permitWait), run.permitWait)
                : source.generate(plan);

        int position = 0;
        for (SyntheticRecord row : rows) {
            position++;
            if (!validator.validate(row).isEmpty()) {
                run.stats.rejected();
                rejectedRows.increment();
                continue;
            }
            if (!run.dedup.firstSeen(row.dedupKey())) {
                run.stats.duplicate();
                duplicateRows.increment();
                continue;
            }
            if (run.remaining.getAndDecrement() <= 0) {
                return; // another batch filled the last slot
            }
            String id = UUID.nameUUIDFromBytes((seed + ":" + spec.kind() + ":" + batchIndex + ":" + position)
                    .getBytes(StandardCharsets.UTF_8)).toString();
            run.sink.accept(row.withId(id));
            run.stats.accepted();
            acceptedRows.increment();
        }
    }

    /** Called while holding a bulkhead permit. Holding it while waiting for a token is deliberate:
     * it keeps "in flight or about to fire" bounded, so a refill cannot release a herd larger than
     * the bulkhead. */
    private List<SyntheticRecord> rateLimitedGenerate(RecordSource source, RecordSource.BatchPlan plan, Duration wait)
            throws InterruptedException {
        for (int attempt = 1; ; attempt++) {
            if (!llmRateLimiter.tryAcquire(wait)) {
                throw new CapacityExceededException("LLM request budget exhausted ("
                        + config.llmRequestsPerSecond() + " requests/s)", wait);
            }
            try {
                return source.generate(plan);
            } catch (BatchGenerationException e) {
                if (!e.retryable() || attempt >= MAX_CONTENT_ATTEMPTS) {
                    throw e;
                }
                log.debug("Retrying batch {} after content failure: {}", plan.batchIndex(), e.getMessage());
            }
        }
    }

    private void requireSource(GenerationSpec spec) {
        if (!sources.containsKey(spec.mode())) {
            throw new IllegalArgumentException("No record source for mode " + spec.mode());
        }
    }

    private GenerationJob find(UUID id) {
        GenerationJob job = jobs.get(id);
        if (job == null) {
            throw new NoSuchElementException("No generation job " + id);
        }
        return job;
    }

    private void evictExpiredJobs() {
        Instant cutoff = Instant.now().minus(config.jobRetention());
        jobs.values().removeIf(j -> j.isTerminal() && j.finishedAt() != null && j.finishedAt().isBefore(cutoff));
    }

    /**
     * Cross-batch de-duplication on normalized content.
     *
     * <p>Stores 8-byte SHA-256 prefixes, not strings: about 1M rows costs tens of MB, and a 64-bit
     * collision is negligible at this scale. Past ~10M rows per job, swap in a Bloom filter
     * (about 1.2 MB per million at 1% false positives) and accept dropping a few unique rows.
     *
     * <p>{@link MessageDigest} is not thread-safe, so each call gets a fresh instance. A
     * {@code ThreadLocal} cache would be an anti-pattern here: with one virtual thread per task
     * it allocates one digest per task anyway, and the cached values never get reused.
     */
    static final class DedupFilter {

        private static final Pattern WHITESPACE = Pattern.compile("\\s+");

        private final Set<Long> seen = ConcurrentHashMap.newKeySet();

        boolean firstSeen(String key) {
            return seen.add(fingerprint(key));
        }

        int size() {
            return seen.size();
        }

        static long fingerprint(String key) {
            String normalized = WHITESPACE.matcher(key.strip().toLowerCase(Locale.ROOT)).replaceAll(" ");
            try {
                byte[] digest = MessageDigest.getInstance("SHA-256").digest(normalized.getBytes(StandardCharsets.UTF_8));
                return ByteBuffer.wrap(digest).getLong();
            } catch (NoSuchAlgorithmException e) {
                throw new IllegalStateException("Every Java platform must support SHA-256", e);
            }
        }
    }
}
