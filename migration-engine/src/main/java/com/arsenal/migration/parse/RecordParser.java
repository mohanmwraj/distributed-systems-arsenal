package com.arsenal.migration.parse;

import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

import org.apache.beam.sdk.transforms.windowing.BoundedWindow;

import com.arsenal.migration.common.Json;
import com.arsenal.migration.model.InvalidRecordException;
import com.arsenal.migration.model.SourceRecord;
import com.arsenal.migration.tracing.TraceContext;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Parses one Phase 1 JSONL line and validates its envelope. Pure logic, no Beam types in the
 * signature, so every rule is unit-testable without a pipeline.
 *
 * <p><b>Schema versions:</b>
 * <ul>
 *   <li><b>v0 (legacy):</b> no envelope, written before Phase 1 stamped lines. Event time is
 *       inferred from processing time and flagged ({@code eventTimeInferred}), so these records
 *       are migrated, but their window statistics are known to be approximate.</li>
 *   <li><b>v1:</b> {@code schemaVersion}, {@code datasetId} and {@code generatedAt} are present;
 *       {@code generatedAt} is the event time.</li>
 *   <li><b>v2 and later:</b> rejected with {@code UNSUPPORTED_SCHEMA_VERSION}. Guessing at the
 *       meaning of a future schema is how silent corruption happens; dead-lettered lines are
 *       replayed once the pipeline learns the new version.</li>
 * </ul>
 */
public final class RecordParser {

    public static final int MAX_SUPPORTED_SCHEMA_VERSION = 1;

    public static final String MALFORMED_JSON = "MALFORMED_JSON";
    public static final String NOT_A_JSON_OBJECT = "NOT_A_JSON_OBJECT";
    public static final String INVALID_SCHEMA_VERSION = "INVALID_SCHEMA_VERSION";
    public static final String UNSUPPORTED_SCHEMA_VERSION = "UNSUPPORTED_SCHEMA_VERSION";
    public static final String INVALID_RECORD_ID = "INVALID_RECORD_ID";
    public static final String UNKNOWN_KIND = "UNKNOWN_KIND";
    public static final String MISSING_EVENT_TIME = "MISSING_EVENT_TIME";
    public static final String INVALID_EVENT_TIME = "INVALID_EVENT_TIME";
    public static final String INVALID_DATASET_ID = "INVALID_DATASET_ID";

    static final Set<String> ENVELOPE_FIELDS =
            Set.of("schemaVersion", "datasetId", "generatedAt", "kind", "id", "traceparent");
    static final Set<String> KINDS = Set.of(SourceRecord.KIND_EDGE_CASE, SourceRecord.KIND_CRITIQUE);

    /**
     * A record stamped far in the future would open a window that never closes, holding state
     * (and the watermark) indefinitely. One day of skew tolerates any sane producer clock.
     */
    static final Duration MAX_FUTURE_SKEW = Duration.ofDays(1);

    private static final int MAX_DATASET_ID_CHARS = 128;

    /** {@link java.util.UUID#fromString} accepts non-canonical forms such as "1-1-1-1-1"; this does not. */
    private static final Pattern CANONICAL_UUID =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    private final double traceSampleRate;

    public RecordParser(double traceSampleRate) {
        this.traceSampleRate = traceSampleRate;
    }

    /**
     * @param now processing time, used for v0 event-time inference and the future-skew guard
     * @throws InvalidRecordException for any line that can never parse, however often it is retried
     */
    public SourceRecord parse(String line, Instant now) throws InvalidRecordException {
        JsonNode node;
        try {
            node = Json.MAPPER.readTree(line);
        } catch (JsonProcessingException e) {
            throw new InvalidRecordException(MALFORMED_JSON, e.getOriginalMessage());
        }
        if (!(node instanceof ObjectNode obj)) {
            throw new InvalidRecordException(NOT_A_JSON_OBJECT, "Line is valid JSON but not an object");
        }

        String recordId = recordId(obj);
        int version = schemaVersion(obj, recordId);
        String kind = text(obj, "kind");
        if (kind == null || !KINDS.contains(kind)) {
            throw new InvalidRecordException(UNKNOWN_KIND, "Unsupported kind: " + kind, recordId);
        }

        long eventTime;
        boolean inferred;
        if (obj.hasNonNull("generatedAt")) {
            eventTime = eventTime(obj, now, recordId);
            inferred = false;
        } else if (version == 0) {
            eventTime = now.toEpochMilli();
            inferred = true;
        } else {
            throw new InvalidRecordException(MISSING_EVENT_TIME,
                    "Schema version " + version + " requires generatedAt", recordId);
        }

        String datasetId = datasetId(obj, recordId);
        TraceContext trace = TraceContext.parse(text(obj, "traceparent"))
                .orElseGet(() -> TraceContext.rootFor(recordId, traceSampleRate));

        // The tree was freshly parsed from an immutable String, so it is ours to trim in place.
        obj.remove(ENVELOPE_FIELDS);
        return new SourceRecord(recordId, kind, version, datasetId, eventTime, inferred, obj, trace.toTraceparent());
    }

    private static String recordId(ObjectNode obj) throws InvalidRecordException {
        String id = text(obj, "id");
        if (id == null || !CANONICAL_UUID.matcher(id).matches()) {
            throw new InvalidRecordException(INVALID_RECORD_ID, "id must be a canonical UUID, got: " + id);
        }
        return id.toLowerCase(Locale.ROOT);
    }

    private static int schemaVersion(ObjectNode obj, String recordId) throws InvalidRecordException {
        JsonNode node = obj.get("schemaVersion");
        if (node == null || node.isNull()) {
            return 0;
        }
        if (!node.isInt() || node.intValue() < 0) {
            throw new InvalidRecordException(INVALID_SCHEMA_VERSION, "schemaVersion must be a non-negative integer",
                    recordId);
        }
        if (node.intValue() > MAX_SUPPORTED_SCHEMA_VERSION) {
            throw new InvalidRecordException(UNSUPPORTED_SCHEMA_VERSION, "schemaVersion " + node.intValue()
                    + " is newer than the supported version " + MAX_SUPPORTED_SCHEMA_VERSION, recordId);
        }
        return node.intValue();
    }

    private static long eventTime(ObjectNode obj, Instant now, String recordId) throws InvalidRecordException {
        String raw = text(obj, "generatedAt");
        try {
            Instant t = Instant.parse(raw == null ? "" : raw);
            if (t.isAfter(now.plus(MAX_FUTURE_SKEW))) {
                throw new InvalidRecordException(INVALID_EVENT_TIME,
                        "generatedAt " + raw + " is more than " + MAX_FUTURE_SKEW.toHours() + "h in the future", recordId);
            }
            long millis = t.toEpochMilli();
            if (millis <= BoundedWindow.TIMESTAMP_MIN_VALUE.getMillis()) {
                throw new InvalidRecordException(INVALID_EVENT_TIME, "generatedAt " + raw + " is out of range", recordId);
            }
            return millis;
        } catch (DateTimeException | ArithmeticException e) {
            throw new InvalidRecordException(INVALID_EVENT_TIME, "generatedAt is not an ISO-8601 instant: " + raw,
                    recordId);
        }
    }

    private static String datasetId(ObjectNode obj, String recordId) throws InvalidRecordException {
        JsonNode node = obj.get("datasetId");
        if (node == null || node.isNull()) {
            return null;
        }
        if (!node.isTextual() || node.textValue().isBlank() || node.textValue().length() > MAX_DATASET_ID_CHARS) {
            throw new InvalidRecordException(INVALID_DATASET_ID,
                    "datasetId must be a non-blank string of at most " + MAX_DATASET_ID_CHARS + " chars", recordId);
        }
        return node.textValue();
    }

    private static String text(ObjectNode obj, String field) {
        JsonNode node = obj.get(field);
        return node != null && node.isTextual() ? node.textValue() : null;
    }
}
