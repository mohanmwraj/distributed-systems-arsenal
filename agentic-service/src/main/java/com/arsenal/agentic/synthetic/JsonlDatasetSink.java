package com.arsenal.agentic.synthetic;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Multi-producer, single-consumer JSONL writer.
 *
 * <p><b>Why a single writer?</b> The destination (a GCS resumable-upload channel, or any
 * {@code OutputStream}) is not thread-safe, and locking it from N producers serializes them on
 * I/O anyway. Instead, producers hand immutable records to a bounded queue and exactly one
 * thread does all serialization and I/O (the single-writer principle). Two properties fall out:
 * <ul>
 *   <li><b>Backpressure:</b> {@link #submit} blocks when the queue is full, so fast producers
 *       slow down to the sink's speed instead of buffering a dataset in heap.</li>
 *   <li><b>No deadlock on failure:</b> if a write fails, the writer records the error and keeps
 *       <em>draining</em> (discarding) until the poison pill arrives. Producers blocked on a
 *       full queue are released, and the next {@link #submit} reports the failure.</li>
 * </ul>
 *
 * <p><b>Line contract (schema version 1).</b> Every line carries an envelope ahead of the record
 * fields: {@code schemaVersion}, {@code datasetId} (the job id) and {@code generatedAt}
 * (ISO-8601 UTC). Downstream consumers such as the Phase 2 migration pipeline use
 * {@code generatedAt} as event time for windowing and {@code schemaVersion} to upcast older
 * lines. Bump the version when a field changes meaning; adding fields is backward compatible.
 */
public final class JsonlDatasetSink implements AutoCloseable {

    public static final int SCHEMA_VERSION = 1;

    private static final Object POISON_PILL = new Object();

    private final BlockingQueue<Object> queue;
    private final Writer writer;
    private final ObjectMapper mapper;
    private final String datasetId;
    private final Clock clock;
    private final Thread writerThread;
    private final AtomicLong written = new AtomicLong();
    private volatile Throwable failure;
    private volatile boolean closed;

    public JsonlDatasetSink(OutputStream out, ObjectMapper mapper, int capacity, String datasetId, Clock clock) {
        this.writer = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8), 1 << 16);
        this.mapper = mapper;
        this.datasetId = datasetId;
        this.clock = clock;
        this.queue = new ArrayBlockingQueue<>(capacity);
        this.writerThread = Thread.ofVirtual().name("jsonl-writer").start(this::drain);
    }

    /** Enqueues one row, blocking while the queue is full. */
    public void submit(SyntheticRecord row) throws InterruptedException {
        if (closed) {
            throw new IllegalStateException("Sink is closed");
        }
        Throwable error = failure;
        if (error != null) {
            throw new IllegalStateException("Dataset writer failed", error);
        }
        queue.put(row);
    }

    public long written() {
        return written.get();
    }

    private void drain() {
        try {
            while (true) {
                Object item = queue.take();
                if (item == POISON_PILL) {
                    break;
                }
                if (failure != null) {
                    continue; // keep draining so producers never block forever
                }
                try {
                    SyntheticRecord row = (SyntheticRecord) item;
                    ObjectNode line = mapper.createObjectNode();
                    line.put("schemaVersion", SCHEMA_VERSION);
                    line.put("datasetId", datasetId);
                    line.put("generatedAt", clock.instant().toString());
                    line.put("kind", row.kind());
                    line.setAll((ObjectNode) mapper.valueToTree(row));
                    writer.write(mapper.writeValueAsString(line));
                    writer.write('\n');
                    written.incrementAndGet();
                } catch (IOException | RuntimeException e) {
                    failure = e;
                }
            }
            if (failure == null) {
                writer.flush();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failure = e;
        } catch (IOException e) {
            failure = e;
        }
    }

    /**
     * Drains remaining rows, flushes, and closes the underlying stream (for GCS this finalizes
     * the upload and makes the object visible).
     */
    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        try {
            queue.put(POISON_PILL);
            writerThread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            writerThread.interrupt();
            throw new InterruptedIOException("Interrupted while closing the dataset sink");
        } finally {
            writer.close();
        }
        if (failure != null) {
            throw new IOException("Dataset writer failed", failure);
        }
    }
}
