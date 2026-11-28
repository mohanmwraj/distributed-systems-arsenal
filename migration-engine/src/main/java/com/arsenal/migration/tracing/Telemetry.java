package com.arsenal.migration.tracing;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.auth.oauth2.GoogleCredentials;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.exporter.logging.LoggingSpanExporter;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import io.opentelemetry.sdk.trace.samplers.Sampler;

/**
 * One OpenTelemetry SDK per worker JVM, created lazily from the first DoFn's {@code @Setup}.
 *
 * <p>Design constraints for tracing inside a data pipeline:
 * <ul>
 *   <li><b>Per JVM, not per DoFn.</b> A streaming worker runs hundreds of DoFn threads. One
 *       exporter (one gRPC channel, one batch queue) per thread would exhaust memory and Cloud
 *       Trace quota.</li>
 *   <li><b>Telemetry never backpressures data.</b> The batch processor's queue is bounded and
 *       drops spans when full, rather than blocking a pipeline thread.</li>
 *   <li><b>Sampling is decided once, at parse time,</b> and travels in the {@code traceparent}
 *       flags. The SDK uses a parent-based sampler, so every stage honours that decision.</li>
 *   <li><b>Transient workers lose buffered spans</b> when the autoscaler kills them; a shutdown
 *       hook flushes on graceful exit. Losing some telemetry is acceptable; losing data is not.</li>
 * </ul>
 */
public final class Telemetry {

    private static final Logger LOG = LoggerFactory.getLogger(Telemetry.class);
    private static final String INSTRUMENTATION = "com.arsenal.migration";
    private static final String SERVICE = "arsenal-migration-engine";
    private static final AttributeKey<String> SERVICE_NAME = AttributeKey.stringKey("service.name");
    private static final AttributeKey<String> GCP_PROJECT_ID = AttributeKey.stringKey("gcp.project_id");
    private static final String TELEMETRY_API_TRACES = "https://telemetry.googleapis.com/v1/traces";
    private static final String CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform";
    /** OpenTelemetry's default per-span link limit. */
    private static final int MAX_LINKS = 128;
    private static final Object LOCK = new Object();

    private static volatile Tracer tracer;
    private static volatile TracingConfig activeConfig;

    private Telemetry() {
    }

    /** Returns the JVM-wide tracer, creating it on first use (double-checked locking). */
    public static Tracer tracer(TracingConfig config) {
        Tracer current = tracer;
        if (current == null) {
            synchronized (LOCK) {
                current = tracer;
                if (current == null) {
                    current = create(config);
                    activeConfig = config;
                    tracer = current;
                }
            }
        }
        if (!config.equals(activeConfig)) {
            LOG.debug("Tracing already initialised with {}; ignoring {}", activeConfig, config);
        }
        return current;
    }

    /** Starts a child span of {@code parent}, or returns a no-op scope if the record is unsampled. */
    public static SpanScope startSpan(Tracer tracer, String name, TraceContext parent) {
        if (!parent.sampled()) {
            return SpanScope.unsampled(parent);
        }
        Context parentContext = Context.root().with(Span.wrap(toSpanContext(parent)));
        Span span = tracer.spanBuilder(name).setParent(parentContext).startSpan();
        SpanContext started = span.getSpanContext();
        TraceContext child = started.isValid() ? parent.withSpanId(started.getSpanId()) : parent;
        return new SpanScope(span, child);
    }

    /**
     * Starts a span for work that serves many records at once (a SQL batch). A batch has many
     * parents, so it is modelled the way OpenTelemetry intends: a new root span with a
     * <em>link</em> to each sampled record's context. Returns a no-op scope if none is sampled.
     */
    public static SpanScope startBatchSpan(Tracer tracer, String name, List<TraceContext> records) {
        List<TraceContext> sampled = records.stream().filter(TraceContext::sampled).limit(MAX_LINKS).toList();
        if (sampled.isEmpty()) {
            return SpanScope.none();
        }
        SpanBuilder builder = tracer.spanBuilder(name).setNoParent();
        sampled.forEach(record -> builder.addLink(toSpanContext(record)));
        Span span = builder.startSpan();
        return new SpanScope(span, null).attribute("batch.sampled_records", sampled.size());
    }

    static SpanContext toSpanContext(TraceContext context) {
        return SpanContext.createFromRemoteParent(context.traceId(), context.spanId(),
                context.sampled() ? TraceFlags.getSampled() : TraceFlags.getDefault(), TraceState.getDefault());
    }

    private static Tracer create(TracingConfig config) {
        if (config.exporter() == TraceExporterType.NONE || config.sampleRate() <= 0.0) {
            return OpenTelemetry.noop().getTracer(INSTRUMENTATION);
        }
        SpanExporter exporter = switch (config.exporter()) {
            case LOGGING -> LoggingSpanExporter.create();
            case CLOUD_TRACE -> cloudTraceExporter(config.projectId());
            case NONE -> throw new AssertionError("handled above");
        };
        // The Telemetry API routes spans to a project by the gcp.project_id resource attribute.
        Attributes resource = config.projectId() == null
                ? Attributes.of(SERVICE_NAME, SERVICE)
                : Attributes.of(SERVICE_NAME, SERVICE, GCP_PROJECT_ID, config.projectId());
        SdkTracerProvider provider = SdkTracerProvider.builder()
                .setResource(Resource.getDefault().merge(Resource.create(resource)))
                // Roots are only created deliberately (batch spans with sampled links); every
                // other span has a remote parent whose sampled flag is honoured.
                .setSampler(Sampler.parentBased(Sampler.alwaysOn()))
                .addSpanProcessor(BatchSpanProcessor.builder(exporter)
                        .setMaxQueueSize(8_192)
                        .setMaxExportBatchSize(512)
                        .build())
                .build();
        OpenTelemetrySdk sdk = OpenTelemetrySdk.builder().setTracerProvider(provider).build();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> sdk.shutdown().join(5, TimeUnit.SECONDS), "otel-flush"));
        LOG.info("Tracing enabled: exporter={}, sampleRate={}", config.exporter(), config.sampleRate());
        return sdk.getTracer(INSTRUMENTATION);
    }

    /**
     * OTLP/HTTP to Google's Telemetry API, which writes to Cloud Trace. Authenticates with the
     * worker service account (Application Default Credentials) via a header supplier, so token
     * refresh happens on the exporter thread, never on a pipeline thread.
     */
    private static SpanExporter cloudTraceExporter(String projectId) {
        GoogleCredentials credentials;
        try {
            credentials = GoogleCredentials.getApplicationDefault().createScoped(CLOUD_PLATFORM_SCOPE);
        } catch (IOException e) {
            throw new IllegalStateException("Cloud Trace export needs Application Default Credentials", e);
        }
        return OtlpHttpSpanExporter.builder()
                .setEndpoint(TELEMETRY_API_TRACES)
                .setHeaders(() -> authHeaders(credentials, projectId))
                .build();
    }

    /** Never throws: a failed token refresh drops one export batch, not a pipeline thread. */
    static Map<String, String> authHeaders(GoogleCredentials credentials, String projectId) {
        Map<String, String> headers = new HashMap<>();
        try {
            credentials.getRequestMetadata().forEach((name, values) -> headers.put(name, String.join(",", values)));
        } catch (IOException e) {
            LOG.warn("Could not refresh credentials for trace export: {}", e.toString());
        }
        if (projectId != null) {
            headers.put("x-goog-user-project", projectId);
        }
        return headers;
    }
}
