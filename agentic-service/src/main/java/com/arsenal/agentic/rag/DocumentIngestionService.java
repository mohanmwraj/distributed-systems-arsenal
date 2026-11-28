package com.arsenal.agentic.rag;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.Semaphore;

import com.arsenal.agentic.config.ArsenalProperties;
import com.arsenal.agentic.config.ConcurrencyConfiguration;
import com.arsenal.agentic.data.DocumentStore;
import com.arsenal.agentic.data.DocumentStore.DocumentRef;
import com.arsenal.agentic.data.ObjectNamePolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.ai.document.Document;
import org.springframework.ai.transformer.splitter.TokenTextSplitter;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.ai.vectorstore.filter.FilterExpressionBuilder;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

/**
 * GCS -> chunks -> embeddings -> pgvector.
 *
 * <p><b>Idempotent by construction.</b> Chunk IDs are deterministic
 * ({@code UUIDv3(object name, GCS generation, chunk index)}) and pgvector writes upsert by ID, so
 * a retried or duplicated ingestion converges to the same state instead of duplicating chunks.
 *
 * <p><b>No empty window on re-ingest.</b> New chunks are written first, then chunks from older
 * generations of the same object are deleted. Readers see the old version or the new one,
 * never neither.
 *
 * <p><b>Bounded fan-out.</b> Documents are processed on virtual threads, but a semaphore caps
 * concurrent embedding/upsert calls to protect the embedding API quota and the DB pool.
 */
@Service
public class DocumentIngestionService {

    private static final Logger log = LoggerFactory.getLogger(DocumentIngestionService.class);
    private static final int MAX_DOCUMENTS_PER_REQUEST = 1000;

    public record IngestionReport(String prefix, int documents, int chunks, int failed, List<String> failures,
            long elapsedMs) {
    }

    private final DocumentStore documentStore;
    private final VectorStore vectorStore;
    private final ObjectNamePolicy namePolicy;
    private final ExecutorService ioExecutor;
    private final TokenTextSplitter splitter;
    private final Semaphore writeConcurrency;
    private final int maxDocumentBytes;

    public DocumentIngestionService(DocumentStore documentStore, VectorStore vectorStore, ObjectNamePolicy namePolicy,
            @Qualifier(ConcurrencyConfiguration.IO_EXECUTOR) ExecutorService ioExecutor,
            ArsenalProperties properties) {
        this.documentStore = documentStore;
        this.vectorStore = vectorStore;
        this.namePolicy = namePolicy;
        this.ioExecutor = ioExecutor;
        this.maxDocumentBytes = properties.rag().maxDocumentBytes();
        this.writeConcurrency = new Semaphore(properties.rag().ingestionConcurrency());
        this.splitter = TokenTextSplitter.builder()
                .withChunkSize(properties.rag().chunkSizeTokens())
                .withMinChunkSizeChars(200)
                .withMinChunkLengthToEmbed(10)
                .withMaxNumChunks(10_000)
                .withKeepSeparator(true)
                .build();
    }

    public IngestionReport ingest(String prefix) {
        long started = System.nanoTime();
        namePolicy.requireAllowed(prefix);
        List<DocumentRef> refs = documentStore.list(prefix, MAX_DOCUMENTS_PER_REQUEST);

        ConcurrentLinkedQueue<String> failures = new ConcurrentLinkedQueue<>();
        List<Callable<Integer>> tasks = refs.stream()
                .<Callable<Integer>>map(ref -> () -> {
                    try {
                        return ingestOne(ref);
                    } catch (Exception e) {
                        log.warn("Ingestion failed for {}: {}", ref.name(), e.toString());
                        failures.add(ref.name() + ": " + e.getClass().getSimpleName());
                        return 0;
                    }
                })
                .toList();

        int chunks = 0;
        try {
            for (Future<Integer> future : ioExecutor.invokeAll(tasks)) {
                chunks += future.get();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Ingestion interrupted", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Unexpected ingestion failure", e.getCause());
        }
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;
        return new IngestionReport(prefix, refs.size(), chunks, failures.size(), List.copyOf(failures), elapsedMs);
    }

    private int ingestOne(DocumentRef ref) throws InterruptedException {
        String text = documentStore.readText(ref.name(), maxDocumentBytes).orElse("");
        if (text.isBlank()) {
            return 0;
        }
        long generation = ref.generation() == null ? 0L : ref.generation();
        Map<String, Object> baseMetadata = new HashMap<>();
        baseMetadata.put("source", ref.name());
        baseMetadata.put("generation", generation);
        baseMetadata.put("content_type", ref.contentType() == null ? "text/plain" : ref.contentType());
        baseMetadata.put("ingested_at", Instant.now().toString());

        List<Document> pieces = splitter.apply(List.of(new Document(text, baseMetadata)));
        List<Document> chunks = new ArrayList<>(pieces.size());
        for (int i = 0; i < pieces.size(); i++) {
            Map<String, Object> metadata = new HashMap<>(baseMetadata);
            metadata.put("chunk_index", i);
            String id = UUID.nameUUIDFromBytes((ref.name() + "#" + generation + "#" + i)
                    .getBytes(StandardCharsets.UTF_8)).toString();
            chunks.add(new Document(id, pieces.get(i).getText(), metadata));
        }

        writeConcurrency.acquire();
        try {
            vectorStore.add(chunks); // embeds in token-aware batches, then upserts by id
            FilterExpressionBuilder b = new FilterExpressionBuilder();
            vectorStore.delete(b.and(b.eq("source", ref.name()), b.ne("generation", generation)).build());
        } finally {
            writeConcurrency.release();
        }
        return chunks.size();
    }
}
