package com.arsenal.agentic.synthetic;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.arsenal.agentic.TestFixtures;
import com.arsenal.agentic.concurrency.CapacityExceededException;
import com.arsenal.agentic.config.ArsenalProperties;
import com.arsenal.agentic.data.DocumentStore;
import com.arsenal.agentic.synthetic.GenerationSpec.DatasetKind;
import com.arsenal.agentic.synthetic.GenerationSpec.SourceMode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Hammers the generator with concurrent callers and checks the invariants that matter: no lost
 * or duplicated rows, exact counts, bulkhead limits respected, load shed with 429 semantics,
 * and job slots released on cancel.
 */
class SyntheticDataGeneratorConcurrencyTest {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Validator VALIDATOR = Validation.buildDefaultValidatorFactory().getValidator();

    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final InMemoryDocumentStore store = new InMemoryDocumentStore();

    @AfterEach
    void shutdown() {
        executor.shutdownNow();
    }

    @Test
    void manyConcurrentCallersSucceedWithoutExceedingTheLlmBulkhead() throws Exception {
        FakeLlmSource llm = new FakeLlmSource(Duration.ofMillis(15), null);
        SyntheticDataGenerator generator = generator(TestFixtures.synthetic(4, 2, Duration.ofSeconds(30)), llm);
        GenerationSpec spec = new GenerationSpec(DatasetKind.SYSTEM_DESIGN_CRITIQUES, SourceMode.LLM, 40, 20, null, 7L);

        List<Future<BatchResult>> results = new ArrayList<>();
        try (ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 64; i++) {
                results.add(callers.submit(() -> generator.generate(spec)));
            }
        }

        for (Future<BatchResult> result : results) {
            BatchResult batch = result.get();
            assertThat(batch.records()).hasSize(40);
            assertThat(batch.records()).extracting(SyntheticRecord::id).doesNotHaveDuplicates();
        }
        assertThat(llm.maxConcurrent.get()).isBetween(1, 4);
        assertThat(llm.calls.get()).isEqualTo(64 * 2);
    }

    @Test
    void asyncJobStreamsExactlyTheRequestedRowsWithNoDuplicates() throws Exception {
        SyntheticDataGenerator generator = generator(TestFixtures.synthetic(4, 2, Duration.ofSeconds(5)), null);
        GenerationSpec spec = new GenerationSpec(DatasetKind.SYSTEM_DESIGN_CRITIQUES, SourceMode.ALGORITHMIC, 5_000, 20,
                null, 11L);

        GenerationJob.Snapshot submitted = generator.submit(spec);
        GenerationJob.Snapshot done = awaitTerminal(generator, submitted.id());

        assertThat(done.status()).isEqualTo(GenerationJob.Status.SUCCEEDED);
        assertThat(done.stats().accepted()).isEqualTo(5_000);
        List<JsonNode> lines = store.readJsonLines(done.outputObject());
        assertThat(lines).hasSize(5_000);
        assertThat(lines).extracting(l -> l.get("id").asText()).doesNotHaveDuplicates();
        assertThat(lines).extracting(l -> l.get("system").asText() + '|' + l.get("lens").asText() + '|'
                + l.get("proposedDesign").asText()).doesNotHaveDuplicates();
        assertThat(lines).allSatisfy(l -> assertThat(l.get("kind").asText()).isEqualTo("system_design_critique"));
        // Line contract consumed by the Phase 2 migration engine (RecordParser): every line carries
        // the envelope, the dataset id is the job id, and generatedAt is an ISO-8601 instant.
        assertThat(lines).allSatisfy(l -> {
            assertThat(l.get("schemaVersion").asInt()).isEqualTo(JsonlDatasetSink.SCHEMA_VERSION);
            assertThat(l.get("datasetId").asText()).isEqualTo(submitted.id().toString());
            assertThat(java.time.Instant.parse(l.get("generatedAt").asText())).isNotNull();
        });
    }

    @Test
    void deduplicationHoldsAcrossConcurrentBatches() {
        SyntheticDataGenerator generator = generator(TestFixtures.synthetic(4, 2, Duration.ofSeconds(5)), null);
        GenerationSpec spec = new GenerationSpec(DatasetKind.ALGORITHM_EDGE_CASES, SourceMode.ALGORITHMIC, 200, 25,
                null, 3L);

        BatchResult result = generator.generate(spec);

        assertThat(result.records()).hasSizeLessThanOrEqualTo(200);
        assertThat(result.stats().accepted()).isEqualTo(result.records().size());
        assertThat(result.records()).extracting(SyntheticRecord::dedupKey).doesNotHaveDuplicates();
    }

    @Test
    void interactiveCallsShedLoadWhenTheBulkheadIsSaturated() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        FakeLlmSource llm = new FakeLlmSource(Duration.ZERO, release);
        SyntheticDataGenerator generator = generator(TestFixtures.synthetic(1, 2, Duration.ofMillis(100)), llm);
        GenerationSpec spec = new GenerationSpec(DatasetKind.SYSTEM_DESIGN_CRITIQUES, SourceMode.LLM, 10, 10, null, 1L);

        Future<BatchResult> holder = executor.submit(() -> generator.generate(spec));
        llm.started.await(5, TimeUnit.SECONDS);

        assertThatThrownBy(() -> generator.generate(spec))
                .isInstanceOf(CapacityExceededException.class)
                .hasMessageContaining("saturated");

        release.countDown();
        assertThat(holder.get(5, TimeUnit.SECONDS).records()).hasSize(10);
    }

    @Test
    void jobAdmissionIsBoundedAndCancellationReleasesTheSlot() throws Exception {
        CountDownLatch never = new CountDownLatch(1);
        FakeLlmSource llm = new FakeLlmSource(Duration.ZERO, never);
        SyntheticDataGenerator generator = generator(TestFixtures.synthetic(2, 1, Duration.ofSeconds(5)), llm);
        GenerationSpec spec = new GenerationSpec(DatasetKind.SYSTEM_DESIGN_CRITIQUES, SourceMode.LLM, 1_000, 10, null, 1L);

        GenerationJob.Snapshot first = generator.submit(spec);
        llm.started.await(5, TimeUnit.SECONDS);
        assertThatThrownBy(() -> generator.submit(spec)).isInstanceOf(CapacityExceededException.class);

        generator.cancel(first.id());
        assertThat(awaitTerminal(generator, first.id()).status()).isEqualTo(GenerationJob.Status.CANCELLED);

        GenerationJob.Snapshot second = generator.submit(
                new GenerationSpec(DatasetKind.SYSTEM_DESIGN_CRITIQUES, SourceMode.ALGORITHMIC, 50, 10, null, 2L));
        assertThat(awaitTerminal(generator, second.id()).status()).isEqualTo(GenerationJob.Status.SUCCEEDED);
    }

    @Test
    void stratifiedPlanCoversEveryCellBeforeRepeating() {
        long cells = Taxonomy.cellCount(DatasetKind.SYSTEM_DESIGN_CRITIQUES);
        Set<Taxonomy.Stratum> seen = new HashSet<>();
        for (int i = 0; i < cells; i++) {
            seen.add(Taxonomy.stratum(DatasetKind.SYSTEM_DESIGN_CRITIQUES, 99L, i));
        }
        assertThat(seen).hasSize((int) cells);
    }

    // ------------------------------------------------------------------ helpers

    private SyntheticDataGenerator generator(ArsenalProperties.Synthetic synthetic, RecordSource llm) {
        List<RecordSource> sources = new ArrayList<>();
        sources.add(new AlgorithmicRecordSource());
        if (llm != null) {
            sources.add(llm);
        }
        return new SyntheticDataGenerator(sources, store, JSON, VALIDATOR, executor, TestFixtures.properties(synthetic),
                new SimpleMeterRegistry());
    }

    private static GenerationJob.Snapshot awaitTerminal(SyntheticDataGenerator generator, UUID id)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            GenerationJob.Snapshot snapshot = generator.get(id);
            if (snapshot.status() != GenerationJob.Status.QUEUED && snapshot.status() != GenerationJob.Status.RUNNING) {
                return snapshot;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("Job " + id + " did not finish in time: " + generator.get(id));
    }

    /** LLM stand-in: optional latency or a gate, records peak concurrency, returns unique rows. */
    private static final class FakeLlmSource implements RecordSource {
        final AtomicInteger current = new AtomicInteger();
        final AtomicInteger maxConcurrent = new AtomicInteger();
        final AtomicInteger calls = new AtomicInteger();
        final CountDownLatch started = new CountDownLatch(1);
        private final Duration latency;
        private final CountDownLatch gate;

        FakeLlmSource(Duration latency, CountDownLatch gate) {
            this.latency = latency;
            this.gate = gate;
        }

        @Override
        public SourceMode mode() {
            return SourceMode.LLM;
        }

        @Override
        public List<SyntheticRecord> generate(BatchPlan plan) {
            int now = current.incrementAndGet();
            maxConcurrent.accumulateAndGet(now, Math::max);
            calls.incrementAndGet();
            started.countDown();
            try {
                if (gate != null) {
                    gate.await();
                }
                if (!latency.isZero()) {
                    Thread.sleep(latency);
                }
                List<SyntheticRecord> rows = new ArrayList<>();
                for (int i = 0; i < plan.size(); i++) {
                    rows.add(new SyntheticRecord.DesignCritique(null, plan.stratum().topic(), plan.stratum().facet(),
                            "design " + UUID.randomUUID(), List.of("flaw"), List.of("fix"), "high", "hard"));
                }
                return rows;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted", e);
            } finally {
                current.decrementAndGet();
            }
        }
    }

    /** Object store stand-in: a write becomes visible when its stream is closed, like GCS. */
    private static final class InMemoryDocumentStore implements DocumentStore {
        private final Map<String, byte[]> objects = new ConcurrentHashMap<>();

        @Override
        public List<DocumentRef> list(String prefix, int maxResults) {
            return objects.keySet().stream().filter(k -> k.startsWith(prefix)).limit(maxResults)
                    .map(k -> new DocumentRef(k, objects.get(k).length, "application/x-ndjson", null, 1L)).toList();
        }

        @Override
        public Optional<String> readText(String name, int maxBytes) {
            byte[] bytes = objects.get(name);
            return bytes == null ? Optional.empty()
                    : Optional.of(new String(bytes, 0, Math.min(bytes.length, maxBytes), StandardCharsets.UTF_8));
        }

        @Override
        public OutputStream openWriter(String name, String contentType) {
            return new ByteArrayOutputStream() {
                @Override
                public void close() {
                    objects.put(name, toByteArray());
                }
            };
        }

        List<JsonNode> readJsonLines(String name) throws Exception {
            List<JsonNode> lines = new ArrayList<>();
            for (String line : new String(objects.get(name), StandardCharsets.UTF_8).split("\n")) {
                if (!line.isBlank()) {
                    lines.add(JSON.readTree(line));
                }
            }
            return lines;
        }
    }
}
