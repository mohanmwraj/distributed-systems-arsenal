package com.arsenal.migration.tracing;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.arsenal.migration.common.Hashing;

/**
 * W3C Trace Context ({@code traceparent}) carried <em>inside</em> each element.
 *
 * <p><b>Why in the element:</b> Beam has no request scope. An element crosses thread pools,
 * fused stages, shuffles and machines, so thread-local context (the default in OpenTelemetry)
 * is lost at the first shuffle. The context therefore travels as data, like any other field. It
 * leaves the pipeline as the {@code traceparent} Pub/Sub attribute and the {@code trace_id}
 * column in Cloud SQL, so downstream consumers continue the same trace.
 */
public record TraceContext(String traceId, String spanId, boolean sampled) implements Serializable {

    private static final Pattern TRACEPARENT = Pattern.compile("00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})");
    private static final String INVALID_TRACE_ID = "0".repeat(32);
    private static final String INVALID_SPAN_ID = "0".repeat(16);

    /**
     * Parses a version-00 {@code traceparent}. Anything else (absent, malformed, all-zero ids,
     * unknown versions) yields empty, and the caller starts a fresh trace, as the spec requires.
     */
    public static Optional<TraceContext> parse(String traceparent) {
        if (traceparent == null) {
            return Optional.empty();
        }
        Matcher m = TRACEPARENT.matcher(traceparent.strip());
        if (!m.matches() || m.group(1).equals(INVALID_TRACE_ID) || m.group(2).equals(INVALID_SPAN_ID)) {
            return Optional.empty();
        }
        boolean sampled = (Integer.parseInt(m.group(3), 16) & 0x01) == 1;
        return Optional.of(new TraceContext(m.group(1), m.group(2), sampled));
    }

    /**
     * Deterministic root context for a record that arrived without one.
     *
     * <p>The ids derive from the record id, so every retry and every re-run of the same record
     * lands in the same trace instead of scattering across thousands of one-span traces. The
     * sampling decision uses the same rule as OpenTelemetry's {@code TraceIdRatioBased} sampler
     * (lower 64 bits of the trace id against {@code ratio * Long.MAX_VALUE}), so a downstream
     * service sampling at the same ratio makes the same decision.
     */
    public static TraceContext rootFor(String recordId, double sampleRate) {
        byte[] digest = Hashing.newSha256().digest(("arsenal-trace:" + recordId).getBytes(StandardCharsets.UTF_8));
        String traceId = Hashing.hex(Arrays.copyOfRange(digest, 0, 16));
        String spanId = Hashing.hex(Arrays.copyOfRange(digest, 16, 24));
        return new TraceContext(traceId, spanId, isSampled(traceId, sampleRate));
    }

    /**
     * Never throws. A DoFn must not fail on a malformed trace header: an exception would make the
     * element a poison pill retried forever in streaming. Falls back to an unsampled root.
     */
    public static TraceContext parseOrRoot(String traceparent, String recordId) {
        return parse(traceparent).orElseGet(() -> rootFor(recordId, 0.0));
    }

    static boolean isSampled(String traceId, double ratio) {
        if (ratio <= 0.0) {
            return false;
        }
        if (ratio >= 1.0) {
            return true;
        }
        long idUpperBound = (long) (ratio * Long.MAX_VALUE);
        long randomPart = Long.parseUnsignedLong(traceId.substring(16), 16);
        return Math.abs(randomPart) < idUpperBound;
    }

    public TraceContext withSpanId(String newSpanId) {
        return new TraceContext(traceId, newSpanId, sampled);
    }

    public String toTraceparent() {
        return "00-" + traceId + "-" + spanId + (sampled ? "-01" : "-00");
    }
}
