package com.arsenal.migration.tracing;

import java.io.Serializable;

/**
 * Serializable tracing settings captured at graph-construction time and shipped inside DoFns.
 *
 * <p>DoFns receive this value rather than reading PipelineOptions on the worker, which keeps
 * every DoFn constructible (and testable) without a pipeline.
 *
 * @param sampleRate fraction of records whose spans are recorded, in [0, 1]
 * @param projectId Cloud Trace project; only read when {@code exporter} is {@code CLOUD_TRACE}
 */
public record TracingConfig(TraceExporterType exporter, double sampleRate, String projectId) implements Serializable {

    public static TracingConfig disabled() {
        return new TracingConfig(TraceExporterType.NONE, 0.0, null);
    }
}
