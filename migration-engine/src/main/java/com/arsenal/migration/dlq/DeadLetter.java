package com.arsenal.migration.dlq;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.time.Instant;

import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;
import org.apache.beam.sdk.values.TupleTag;

import com.arsenal.migration.common.Hashing;
import com.arsenal.migration.common.Json;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * A failed element plus everything needed to triage and replay it.
 *
 * <p>Design points:
 * <ul>
 *   <li>{@code payload} is the original input (the raw line, or the record JSON for sink
 *       failures), so a fixed pipeline can re-ingest DLQ files directly:
 *       {@code jq -r .payload} reconstructs the input file.</li>
 *   <li>{@code payloadSha256} is computed over the <em>full</em> payload before truncation, so
 *       duplicates and replays can be joined even when the stored payload was cut.</li>
 *   <li>{@code stage} plus {@code errorType} form a low-cardinality key for dashboards and
 *       alerting ("PARSE/MALFORMED_JSON spiked after dataset X landed").</li>
 * </ul>
 *
 * @param recordId {@code null} when the failure happened before the id was known
 * @param traceparent {@code null} when the failure happened before a trace context existed
 */
public record DeadLetter(
        String stage,
        String errorType,
        String errorMessage,
        String payload,
        boolean payloadTruncated,
        String payloadSha256,
        String recordId,
        String traceparent,
        long failedAtMillis) {

    public static final String STAGE_PARSE = "PARSE";
    public static final String STAGE_TRANSFORM = "TRANSFORM";
    public static final String STAGE_CLOUD_SQL = "CLOUD_SQL_WRITE";

    /** Shared output tag: every DoFn that can fail routes to an output with this tag. */
    public static final TupleTag<DeadLetter> TAG = new TupleTag<DeadLetter>("dead-letters") {
    };

    public static final Coder<DeadLetter> CODER = new DeadLetterCoder();

    public static final int MAX_PAYLOAD_CHARS = 1 << 18;
    static final int MAX_MESSAGE_CHARS = 2_000;

    public static DeadLetter of(String stage, String errorType, String message, String payload, String recordId,
            String traceparent) {
        String fullPayload = payload == null ? "" : payload;
        boolean truncated = fullPayload.length() > MAX_PAYLOAD_CHARS;
        return new DeadLetter(stage, errorType, truncate(message == null ? "" : message, MAX_MESSAGE_CHARS),
                truncated ? truncate(fullPayload, MAX_PAYLOAD_CHARS) : fullPayload, truncated,
                Hashing.sha256Hex(fullPayload), recordId, traceparent, System.currentTimeMillis());
    }

    /** Exception type and message, without a stack trace (stack traces belong in worker logs). */
    public static String describe(Throwable error) {
        String message = error.getMessage();
        return error.getClass().getSimpleName() + (message == null ? "" : ": " + message);
    }

    public String toJson(String pipelineJob) {
        ObjectNode node = Json.MAPPER.createObjectNode();
        node.put("errorMessage", errorMessage);
        node.put("errorType", errorType);
        node.put("failedAt", Instant.ofEpochMilli(failedAtMillis).toString());
        node.put("payload", payload);
        node.put("payloadSha256", payloadSha256);
        node.put("payloadTruncated", payloadTruncated);
        node.put("pipelineJob", pipelineJob);
        node.put("recordId", recordId);
        node.put("stage", stage);
        node.put("traceparent", traceparent);
        try {
            return Json.MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Serializing an in-memory JSON tree cannot fail", e);
        }
    }

    /** Cuts at {@code max} chars without splitting a UTF-16 surrogate pair. */
    static String truncate(String text, int max) {
        if (text.length() <= max) {
            return text;
        }
        int end = Character.isHighSurrogate(text.charAt(max - 1)) ? max - 1 : max;
        return text.substring(0, end);
    }

    static final class DeadLetterCoder extends CustomCoder<DeadLetter> {

        private static final Coder<String> STRING = StringUtf8Coder.of();
        private static final Coder<String> NULLABLE_STRING = NullableCoder.of(StringUtf8Coder.of());
        private static final Coder<Boolean> BOOLEAN = BooleanCoder.of();
        private static final Coder<Long> LONG = VarLongCoder.of();

        @Override
        public void encode(DeadLetter value, OutputStream out) throws IOException {
            STRING.encode(value.stage(), out);
            STRING.encode(value.errorType(), out);
            STRING.encode(value.errorMessage(), out);
            STRING.encode(value.payload(), out);
            BOOLEAN.encode(value.payloadTruncated(), out);
            STRING.encode(value.payloadSha256(), out);
            NULLABLE_STRING.encode(value.recordId(), out);
            NULLABLE_STRING.encode(value.traceparent(), out);
            LONG.encode(value.failedAtMillis(), out);
        }

        @Override
        public DeadLetter decode(InputStream in) throws IOException {
            return new DeadLetter(STRING.decode(in), STRING.decode(in), STRING.decode(in), STRING.decode(in),
                    BOOLEAN.decode(in), STRING.decode(in), NULLABLE_STRING.decode(in), NULLABLE_STRING.decode(in),
                    LONG.decode(in));
        }
    }
}
