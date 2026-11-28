package com.arsenal.migration.io;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessageWithAttributesCoder;
import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;

import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.tracing.SpanScope;
import com.arsenal.migration.tracing.Telemetry;
import com.arsenal.migration.tracing.TraceContext;
import com.arsenal.migration.tracing.TracingConfig;

import io.opentelemetry.api.trace.Tracer;

/**
 * Publishes every migrated record to a Pub/Sub topic.
 *
 * <p><b>Delivery semantics.</b> Publishing is at-least-once: a bundle retried after a worker
 * failure publishes its messages again. Exactly-once is achieved at the consumer, using a key
 * this pipeline guarantees is deterministic:
 * <ul>
 *   <li>{@value #ATTR_RECORD_ID}: the record's UUID, identical across retries <em>and</em> across
 *       pipeline re-runs. Durable dedupe is an idempotent write keyed on it (an upsert, or a
 *       seen-set with a retention longer than any replay). A Beam consumer may also read with
 *       {@code PubsubIO.read().withIdAttribute("record_id")}, but that only drops duplicates
 *       arriving within the runner's short dedupe window, not a backfill replayed hours later.</li>
 *   <li>{@value #ATTR_CONTENT_HASH}: lets consumers skip re-processing identical content.</li>
 * </ul>
 * {@code PubsubIO.Write.withIdAttribute} is deliberately not used: it attaches an opaque
 * per-message id that is stable across retries within one job but differs on a re-run, so it
 * cannot dedupe a backfill replay.
 *
 * <p>{@value #ATTR_EVENT_TS} carries the element's event time, so a downstream Beam pipeline
 * reading with {@code withTimestampAttribute} computes watermarks from event time, not publish time.
 */
public final class PubsubSink extends PTransform<PCollection<MigrationRecord>, PDone> {

    public static final String ATTR_RECORD_ID = "record_id";
    public static final String ATTR_CONTENT_HASH = "content_hash";
    public static final String ATTR_KIND = "kind";
    public static final String ATTR_SCHEMA_VERSION = "schema_version";
    public static final String ATTR_TRACEPARENT = "traceparent";
    public static final String ATTR_EVENT_TS = "event_ts";

    private final String topic;
    private final TracingConfig tracing;

    private PubsubSink(String topic, TracingConfig tracing) {
        this.topic = topic;
        this.tracing = tracing;
    }

    public static PubsubSink to(String topic, TracingConfig tracing) {
        return new PubsubSink(topic, tracing);
    }

    @Override
    public PDone expand(PCollection<MigrationRecord> records) {
        return records
                .apply("ToPubsubMessage", ParDo.of(new ToPubsubMessageFn(tracing)))
                .setCoder(PubsubMessageWithAttributesCoder.of())
                .apply("Publish", PubsubIO.writeMessages().to(topic).withTimestampAttribute(ATTR_EVENT_TS));
    }

    /** Builds the message and propagates trace context as the W3C {@code traceparent} attribute. */
    public static final class ToPubsubMessageFn extends DoFn<MigrationRecord, PubsubMessage> {

        private final TracingConfig tracing;
        private final Counter prepared = Metrics.counter(ToPubsubMessageFn.class, "messages_prepared");
        private transient Tracer tracer;

        public ToPubsubMessageFn(TracingConfig tracing) {
            this.tracing = tracing;
        }

        @Setup
        public void setup() {
            tracer = Telemetry.tracer(tracing);
        }

        @ProcessElement
        public void process(@Element MigrationRecord record, OutputReceiver<PubsubMessage> out) {
            TraceContext parent = TraceContext.parseOrRoot(record.traceparent(), record.recordId());
            try (SpanScope span = Telemetry.startSpan(tracer, "migration.pubsub.prepare", parent)) {
                // Mutable on purpose: the writer adds the timestamp attribute to this map.
                Map<String, String> attributes = new HashMap<>();
                attributes.put(ATTR_RECORD_ID, record.recordId());
                attributes.put(ATTR_CONTENT_HASH, record.contentHash());
                attributes.put(ATTR_KIND, record.kind());
                attributes.put(ATTR_SCHEMA_VERSION, Integer.toString(MigrationRecord.TARGET_SCHEMA_VERSION));
                attributes.put(ATTR_TRACEPARENT, span.context().toTraceparent());
                prepared.inc();
                out.output(new PubsubMessage(record.toJson().getBytes(StandardCharsets.UTF_8), attributes));
            }
        }
    }
}
