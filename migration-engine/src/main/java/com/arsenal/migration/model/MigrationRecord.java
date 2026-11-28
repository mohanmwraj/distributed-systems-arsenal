package com.arsenal.migration.model;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Instant;

import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.coders.VarLongCoder;

import com.arsenal.migration.common.Json;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.util.RawValue;

/**
 * The canonical target record (target schema version 2) written to Cloud SQL and Pub/Sub.
 *
 * <p>Identity and idempotency fields:
 * <ul>
 *   <li>{@code recordId}: the producer's deterministic UUID. It is the idempotency key for every
 *       sink: the SQL primary key and the {@code record_id} Pub/Sub attribute.</li>
 *   <li>{@code contentHash}: SHA-256 of {@code contentJson}, a canonical (sorted-key,
 *       Unicode-normalized) JSON document of the business fields. Lineage fields (event time,
 *       dataset id, trace) are excluded, so re-migrating identical content is detected as a
 *       no-op even when it arrives in a different dataset.</li>
 *   <li>{@code shardId}: the Cloud SQL partition, a pure function of {@code recordId}.</li>
 * </ul>
 *
 * @param severity {@code null} for algorithm edge cases, which have no severity
 * @param datasetId {@code null} for legacy source lines
 */
public record MigrationRecord(
        String recordId,
        int shardId,
        String kind,
        String category,
        String title,
        String difficulty,
        String severity,
        double complexity,
        String contentJson,
        String contentHash,
        long eventTimeMillis,
        boolean eventTimeInferred,
        String datasetId,
        int sourceSchemaVersion,
        String traceparent) {

    public static final int TARGET_SCHEMA_VERSION = 2;

    public static final Coder<MigrationRecord> CODER = new MigrationRecordCoder();

    /**
     * The published document: lineage plus the canonical content, keys in alphabetical order so
     * the same record always serializes to the same bytes.
     */
    public String toJson() {
        ObjectNode node = Json.MAPPER.createObjectNode();
        node.put("category", category);
        node.put("complexity", complexity);
        node.putRawValue("content", new RawValue(contentJson));
        node.put("contentHash", contentHash);
        node.put("datasetId", datasetId);
        node.put("difficulty", difficulty);
        node.put("eventTime", Instant.ofEpochMilli(eventTimeMillis).toString());
        node.put("eventTimeInferred", eventTimeInferred);
        node.put("kind", kind);
        node.put("recordId", recordId);
        node.put("schemaVersion", TARGET_SCHEMA_VERSION);
        node.put("severity", severity);
        node.put("sourceSchemaVersion", sourceSchemaVersion);
        node.put("title", title);
        try {
            return Json.MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Serializing an in-memory JSON tree cannot fail", e);
        }
    }

    static final class MigrationRecordCoder extends CustomCoder<MigrationRecord> {

        private static final Coder<String> STRING = StringUtf8Coder.of();
        private static final Coder<String> NULLABLE_STRING = NullableCoder.of(StringUtf8Coder.of());
        private static final Coder<Integer> INT = VarIntCoder.of();
        private static final Coder<Long> LONG = VarLongCoder.of();
        private static final Coder<Double> DOUBLE = DoubleCoder.of();
        private static final Coder<Boolean> BOOLEAN = BooleanCoder.of();

        @Override
        public void encode(MigrationRecord value, OutputStream out) throws IOException {
            STRING.encode(value.recordId(), out);
            INT.encode(value.shardId(), out);
            STRING.encode(value.kind(), out);
            STRING.encode(value.category(), out);
            STRING.encode(value.title(), out);
            STRING.encode(value.difficulty(), out);
            NULLABLE_STRING.encode(value.severity(), out);
            DOUBLE.encode(value.complexity(), out);
            STRING.encode(value.contentJson(), out);
            STRING.encode(value.contentHash(), out);
            LONG.encode(value.eventTimeMillis(), out);
            BOOLEAN.encode(value.eventTimeInferred(), out);
            NULLABLE_STRING.encode(value.datasetId(), out);
            INT.encode(value.sourceSchemaVersion(), out);
            STRING.encode(value.traceparent(), out);
        }

        @Override
        public MigrationRecord decode(InputStream in) throws IOException {
            return new MigrationRecord(
                    STRING.decode(in), INT.decode(in), STRING.decode(in), STRING.decode(in), STRING.decode(in),
                    STRING.decode(in), NULLABLE_STRING.decode(in), DOUBLE.decode(in), STRING.decode(in),
                    STRING.decode(in), LONG.decode(in), BOOLEAN.decode(in), NULLABLE_STRING.decode(in),
                    INT.decode(in), STRING.decode(in));
        }
    }
}
