package com.arsenal.migration.tracing;

/** Where sampled spans go. */
public enum TraceExporterType {
    /** No spans are recorded; trace context is still propagated to sinks for log correlation. */
    NONE,
    /** Spans are written to worker logs. For debugging a handful of records, never at scale. */
    LOGGING,
    /** Spans are exported to Cloud Trace over OTLP (Telemetry API) with the worker service account. */
    CLOUD_TRACE
}
