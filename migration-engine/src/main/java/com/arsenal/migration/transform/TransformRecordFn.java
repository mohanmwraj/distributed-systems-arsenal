package com.arsenal.migration.transform;

import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.TupleTag;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.model.InvalidRecordException;
import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.model.SourceRecord;
import com.arsenal.migration.tracing.SpanScope;
import com.arsenal.migration.tracing.Telemetry;
import com.arsenal.migration.tracing.TraceContext;
import com.arsenal.migration.tracing.TracingConfig;

import io.opentelemetry.api.trace.Tracer;

/**
 * {@link SourceRecord} to {@link MigrationRecord}. Failures go to {@link DeadLetter#TAG}.
 *
 * <p><b>Why unexpected exceptions are dead-lettered here, not thrown:</b> this step does no I/O,
 * so any exception (validation failure or a bug triggered by odd input) is deterministic. A
 * retry would fail identically; in streaming it would retry forever. The record is
 * dead-lettered with the exception type so the bug is visible and the record replayable. Steps
 * that do I/O (the Cloud SQL writer) must classify instead, because their failures can be
 * transient.
 *
 * <p><b>Threading:</b> Beam never invokes one DoFn instance from two threads at once, so the
 * non-thread-safe {@link RecordTransformer} (it owns a MessageDigest) is a per-instance field.
 */
public final class TransformRecordFn extends DoFn<SourceRecord, MigrationRecord> {

    public static final TupleTag<MigrationRecord> TRANSFORMED = new TupleTag<MigrationRecord>("transformed") {
    };

    private final int tablePartitions;
    private final TracingConfig tracing;

    private final Counter transformed = Metrics.counter(TransformRecordFn.class, "records_transformed");
    private final Counter rejected = Metrics.counter(TransformRecordFn.class, "records_rejected");
    private final Counter crashed = Metrics.counter(TransformRecordFn.class, "records_crashed");

    private transient RecordTransformer transformer;
    private transient Tracer tracer;

    public TransformRecordFn(int tablePartitions, TracingConfig tracing) {
        this.tablePartitions = tablePartitions;
        this.tracing = tracing;
    }

    @Setup
    public void setup() {
        transformer = new RecordTransformer(tablePartitions);
        tracer = Telemetry.tracer(tracing);
    }

    @ProcessElement
    public void process(@Element SourceRecord in, MultiOutputReceiver out) {
        TraceContext parent = TraceContext.parseOrRoot(in.traceparent(), in.recordId());
        try (SpanScope span = Telemetry.startSpan(tracer, "migration.transform", parent)) {
            try {
                MigrationRecord record = transformer.transform(in.withTraceparent(span.context().toTraceparent()));
                span.attribute("record.shard_id", record.shardId());
                transformed.inc();
                out.get(TRANSFORMED).output(record);
            } catch (InvalidRecordException e) {
                rejected.inc();
                span.recordFailure(e);
                out.get(DeadLetter.TAG).output(DeadLetter.of(DeadLetter.STAGE_TRANSFORM, e.errorType(),
                        e.getMessage(), in.toSourceLine(), in.recordId(), in.traceparent()));
            } catch (RuntimeException e) {
                crashed.inc();
                span.recordFailure(e);
                out.get(DeadLetter.TAG).output(DeadLetter.of(DeadLetter.STAGE_TRANSFORM, "TRANSFORM_CRASHED",
                        DeadLetter.describe(e), in.toSourceLine(), in.recordId(), in.traceparent()));
            }
        }
    }
}
