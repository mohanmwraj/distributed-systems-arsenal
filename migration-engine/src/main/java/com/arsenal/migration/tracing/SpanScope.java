package com.arsenal.migration.tracing;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;

/**
 * A started span (or a no-op stand-in for unsampled records) plus the context to propagate.
 *
 * <p>Unsampled records, which are the vast majority at terabyte scale, never allocate a span.
 * They still carry their {@code traceparent}, so logs and sinks can be correlated and
 * downstream services honour the same sampling decision.
 */
public final class SpanScope implements AutoCloseable {

    private static final SpanScope NONE = new SpanScope(null, null);

    private final Span span;
    private final TraceContext context;

    SpanScope(Span span, TraceContext context) {
        this.span = span;
        this.context = context;
    }

    static SpanScope unsampled(TraceContext context) {
        return new SpanScope(null, context);
    }

    static SpanScope none() {
        return NONE;
    }

    /** The context children should use: this span's id when recording, else the parent's. */
    public TraceContext context() {
        return context;
    }

    public SpanScope attribute(String key, String value) {
        if (span != null && value != null) {
            span.setAttribute(key, value);
        }
        return this;
    }

    public SpanScope attribute(String key, long value) {
        if (span != null) {
            span.setAttribute(key, value);
        }
        return this;
    }

    public void recordFailure(Throwable error) {
        if (span != null) {
            span.recordException(error);
            span.setStatus(StatusCode.ERROR, error.getClass().getSimpleName());
        }
    }

    @Override
    public void close() {
        if (span != null) {
            span.end();
        }
    }
}
