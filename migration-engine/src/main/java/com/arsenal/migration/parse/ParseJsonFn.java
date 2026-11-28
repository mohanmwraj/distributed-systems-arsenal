package com.arsenal.migration.parse;

import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.TupleTag;
import org.joda.time.Duration;
import org.joda.time.Instant;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.model.InvalidRecordException;
import com.arsenal.migration.model.SourceRecord;
import com.arsenal.migration.tracing.SpanScope;
import com.arsenal.migration.tracing.Telemetry;
import com.arsenal.migration.tracing.TraceContext;
import com.arsenal.migration.tracing.TracingConfig;

import io.opentelemetry.api.trace.Tracer;

/**
 * Line to {@link SourceRecord}, stamped with its event time. Failures go to {@link DeadLetter#TAG}.
 *
 * <p><b>Nothing here throws for bad data.</b> A thrown exception makes Dataflow retry the bundle
 * (forever, in streaming), so one malformed line among a billion would stall the pipeline. Only
 * genuine infrastructure failures should ever escape a DoFn.
 *
 * <p><b>Event time.</b> Each record is re-stamped with {@code generatedAt}. That moves the
 * timestamp <em>backwards</em> relative to the file-discovery time the streaming source assigns,
 * which Beam forbids by default; see {@link #getAllowedTimestampSkew()}.
 */
public final class ParseJsonFn extends DoFn<String, SourceRecord> {

    public static final TupleTag<SourceRecord> PARSED = new TupleTag<SourceRecord>("parsed") {
    };

    private final int maxLineChars;
    private final TracingConfig tracing;

    private final Counter parsed = Metrics.counter(ParseJsonFn.class, "records_parsed");
    private final Counter blankLines = Metrics.counter(ParseJsonFn.class, "blank_lines");
    private final Counter deadLettered = Metrics.counter(ParseJsonFn.class, "records_dead_lettered");
    private final Counter inferredEventTime = Metrics.counter(ParseJsonFn.class, "event_time_inferred");

    private transient RecordParser parser;
    private transient Tracer tracer;

    public ParseJsonFn(int maxLineChars, TracingConfig tracing) {
        this.maxLineChars = maxLineChars;
        this.tracing = tracing;
    }

    @Setup
    public void setup() {
        parser = new RecordParser(tracing.sampleRate());
        tracer = Telemetry.tracer(tracing);
    }

    @ProcessElement
    public void process(@Element String line, MultiOutputReceiver out) {
        if (line.isBlank()) {
            blankLines.inc();
            return;
        }
        // Checked before parsing: a multi-megabyte line becomes a far larger JSON tree.
        if (line.length() > maxLineChars) {
            deadLetter(out, "OVERSIZED_LINE",
                    "Line has " + line.length() + " chars; the limit is " + maxLineChars, line, null);
            return;
        }

        SourceRecord record;
        try {
            record = parser.parse(line, java.time.Instant.now());
        } catch (InvalidRecordException e) {
            deadLetter(out, e.errorType(), e.getMessage(), line, e.recordId());
            return;
        }

        TraceContext root = TraceContext.parseOrRoot(record.traceparent(), record.recordId());
        try (SpanScope span = Telemetry.startSpan(tracer, "migration.parse", root)) {
            span.attribute("record.id", record.recordId()).attribute("record.kind", record.kind());
            record = record.withTraceparent(span.context().toTraceparent());
        }
        if (record.eventTimeInferred()) {
            inferredEventTime.inc();
        }
        parsed.inc();
        out.get(PARSED).outputWithTimestamp(record, new Instant(record.eventTimeMillis()));
    }

    /**
     * Permits output timestamps earlier than the input's.
     *
     * <p>In streaming, the file source stamps each line with the time its file was discovered;
     * the record's {@code generatedAt} is earlier. Records stamped behind the watermark are
     * <em>late</em>:
     * <ul>
     *   <li>The record path (Cloud SQL, Pub/Sub) runs in the global window, which never drops
     *       late data, so every record is migrated.</li>
     *   <li>The windowed statistics accept late data up to {@code --allowedLatenessMinutes} and
     *       drop anything later (Dataflow counts these). Size the lateness to the producer's
     *       worst-case delay: a Phase 1 job runs at most an hour before its file is finalized.</li>
     * </ul>
     * In batch the source stamps everything at the minimum timestamp, so this is a no-op.
     */
    @SuppressWarnings("deprecation")
    @Override
    public Duration getAllowedTimestampSkew() {
        return Duration.millis(Long.MAX_VALUE);
    }

    private void deadLetter(MultiOutputReceiver out, String errorType, String message, String line, String recordId) {
        deadLettered.inc();
        out.get(DeadLetter.TAG).output(DeadLetter.of(DeadLetter.STAGE_PARSE, errorType, message, line, recordId, null));
    }
}
