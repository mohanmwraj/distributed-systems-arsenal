package com.arsenal.agentic.data;

import java.io.OutputStream;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;

/**
 * Port for object storage. {@link GcsDocumentStore} is the production adapter; tests use an
 * in-memory fake. Keeping the port this small (list, bounded read, streaming write) is what
 * lets the RAG pipeline, the MCP tools and the synthetic-data sink share one abstraction.
 */
public interface DocumentStore {

    record DocumentRef(String name, long sizeBytes, String contentType, OffsetDateTime updated, Long generation) {
    }

    /** Lists at most {@code maxResults} objects under {@code prefix}, skipping folder placeholders. */
    List<DocumentRef> list(String prefix, int maxResults);

    /**
     * Reads at most {@code maxBytes} of an object as UTF-8. Bounded reads are mandatory: an
     * agent tool must never be able to pull a 5 GB object into memory or into a prompt.
     */
    Optional<String> readText(String name, int maxBytes);

    /**
     * Opens a streaming writer. The object becomes visible when the stream is closed. The
     * returned stream is NOT thread-safe; use exactly one writer thread per stream.
     */
    OutputStream openWriter(String name, String contentType);
}
