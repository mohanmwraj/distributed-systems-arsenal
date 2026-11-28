package com.arsenal.migration.model;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.ByteArrayCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderException;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;

import com.arsenal.migration.common.Json;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * A Phase 1 dataset line after parsing and envelope validation, before transformation.
 *
 * <p>{@code body} holds the record's own fields (envelope fields removed) as a parsed JSON tree,
 * so the transform step reads fields without parsing the line a second time. Downstream DoFns
 * must treat it as read-only: Beam may hand the same element to more than one consumer, and the
 * DirectRunner's immutability check fails tests that mutate inputs.
 *
 * <p><b>Why carrying a JSON tree is cheap:</b> coders only run where a PCollection is
 * materialized (a shuffle, or a fusion break). Parse and transform are fused into one stage on
 * Dataflow, so this element passes between them by reference and {@link #CODER} never runs in
 * production. It exists for correctness when the runner does materialize.
 *
 * @param datasetId Phase 1 job id; {@code null} for legacy (schema version 0) lines
 * @param eventTimeInferred true when the line had no {@code generatedAt} and processing time was used
 * @param traceparent W3C trace context, always present (a deterministic root is created if absent)
 */
public record SourceRecord(
        String recordId,
        String kind,
        int schemaVersion,
        String datasetId,
        long eventTimeMillis,
        boolean eventTimeInferred,
        ObjectNode body,
        String traceparent) {

    public static final String KIND_EDGE_CASE = "algorithm_edge_case";
    public static final String KIND_CRITIQUE = "system_design_critique";

    public static final Coder<SourceRecord> CODER = new SourceRecordCoder();

    public SourceRecord withTraceparent(String newTraceparent) {
        return new SourceRecord(recordId, kind, schemaVersion, datasetId, eventTimeMillis, eventTimeInferred, body,
                newTraceparent);
    }

    /**
     * Rebuilds a source line equivalent to the one this record was parsed from, so a record
     * dead-lettered after parsing can be replayed through the same pipeline unchanged. An
     * inferred event time is deliberately not written back: replaying must not turn a guess
     * into a fact.
     */
    public String toSourceLine() {
        ObjectNode line = Json.MAPPER.createObjectNode();
        if (schemaVersion > 0) {
            line.put("schemaVersion", schemaVersion);
        }
        if (datasetId != null) {
            line.put("datasetId", datasetId);
        }
        if (!eventTimeInferred) {
            line.put("generatedAt", java.time.Instant.ofEpochMilli(eventTimeMillis).toString());
        }
        line.put("kind", kind);
        line.put("id", recordId);
        line.put("traceparent", traceparent);
        line.setAll(body);
        try {
            return Json.MAPPER.writeValueAsString(line);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new IllegalStateException("Serializing an in-memory JSON tree cannot fail", e);
        }
    }

    static final class SourceRecordCoder extends CustomCoder<SourceRecord> {

        private static final Coder<String> STRING = StringUtf8Coder.of();
        private static final Coder<String> NULLABLE_STRING = NullableCoder.of(StringUtf8Coder.of());
        private static final Coder<Integer> INT = VarIntCoder.of();
        private static final Coder<Long> LONG = VarLongCoder.of();
        private static final Coder<Boolean> BOOLEAN = BooleanCoder.of();
        private static final Coder<byte[]> BYTES = ByteArrayCoder.of();

        @Override
        public void encode(SourceRecord value, OutputStream out) throws IOException {
            STRING.encode(value.recordId(), out);
            STRING.encode(value.kind(), out);
            INT.encode(value.schemaVersion(), out);
            NULLABLE_STRING.encode(value.datasetId(), out);
            LONG.encode(value.eventTimeMillis(), out);
            BOOLEAN.encode(value.eventTimeInferred(), out);
            BYTES.encode(Json.MAPPER.writeValueAsBytes(value.body()), out);
            STRING.encode(value.traceparent(), out);
        }

        @Override
        public SourceRecord decode(InputStream in) throws IOException {
            String recordId = STRING.decode(in);
            String kind = STRING.decode(in);
            int schemaVersion = INT.decode(in);
            String datasetId = NULLABLE_STRING.decode(in);
            long eventTime = LONG.decode(in);
            boolean inferred = BOOLEAN.decode(in);
            JsonNode body = Json.MAPPER.readTree(BYTES.decode(in));
            if (!(body instanceof ObjectNode objectBody)) {
                throw new CoderException("Encoded SourceRecord body is not a JSON object");
            }
            String traceparent = STRING.decode(in);
            return new SourceRecord(recordId, kind, schemaVersion, datasetId, eventTime, inferred, objectBody,
                    traceparent);
        }
    }
}
