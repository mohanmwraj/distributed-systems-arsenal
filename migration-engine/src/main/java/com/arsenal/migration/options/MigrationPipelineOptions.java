package com.arsenal.migration.options;

import org.apache.beam.sdk.extensions.gcp.options.GcpOptions;
import org.apache.beam.sdk.options.Default;
import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.StreamingOptions;
import org.apache.beam.sdk.options.Validation;

import com.arsenal.migration.stats.WindowType;
import com.arsenal.migration.tracing.TraceExporterType;

/**
 * Custom pipeline arguments. Beam generates the implementation and parses {@code --name=value}.
 *
 * <p>Runner settings (workers, machine type, autoscaling, region) are deliberately <em>not</em>
 * here; they belong to the runner's own options (see {@code scripts/deploy-dataflow.sh}), so the
 * pipeline stays runner-agnostic. Pass {@code --streaming=true} (from {@link StreamingOptions})
 * to watch for new files instead of reading a fixed set.
 *
 * <p><b>No secrets.</b> Pipeline options are shown in the Dataflow console to anyone who can view
 * the job. Cloud SQL uses IAM authentication, so no password option exists.
 */
public interface MigrationPipelineOptions extends GcpOptions, StreamingOptions {

    // ---------------------------------------------------------------- input

    @Description("Glob of Phase 1 JSONL datasets, e.g. gs://arsenal-documents/synthetic/*/dataset.jsonl")
    @Validation.Required
    String getInputPattern();

    void setInputPattern(String value);

    @Description("Streaming only: seconds between polls of --inputPattern for newly finalized files.")
    @Default.Integer(60)
    Integer getWatchIntervalSeconds();

    void setWatchIntervalSeconds(Integer value);

    @Description("Lines longer than this many characters are dead-lettered without parsing.")
    @Default.Integer(1_048_576)
    Integer getMaxLineChars();

    void setMaxLineChars(Integer value);

    // ---------------------------------------------------------------- windowed statistics

    @Description("Event-time window type for the statistics branch: FIXED or SLIDING.")
    @Default.Enum("FIXED")
    WindowType getWindowType();

    void setWindowType(WindowType value);

    @Description("Window size in minutes.")
    @Default.Integer(5)
    Integer getWindowSizeMinutes();

    void setWindowSizeMinutes(Integer value);

    @Description("SLIDING only: minutes between window starts. Each record lands in size/period windows.")
    @Default.Integer(1)
    Integer getWindowPeriodMinutes();

    void setWindowPeriodMinutes(Integer value);

    @Description("How late (event time behind the watermark) data may arrive and still update statistics.")
    @Default.Integer(120)
    Integer getAllowedLatenessMinutes();

    void setAllowedLatenessMinutes(Integer value);

    @Description("Streaming: emit provisional (early) statistics this many seconds after the first element of a pane.")
    @Default.Integer(30)
    Integer getEarlyFiringSeconds();

    void setEarlyFiringSeconds(Integer value);

    @Description("Streaming: coalesce late data for this many seconds before re-emitting a corrected pane.")
    @Default.Integer(60)
    Integer getLateFiringSeconds();

    void setLateFiringSeconds(Integer value);

    @Description("Hot-key fan-out for the per-category combine. 0 or 1 disables it.")
    @Default.Integer(16)
    Integer getHotKeyFanout();

    void setHotKeyFanout(Integer value);

    // ---------------------------------------------------------------- Cloud SQL sink

    @Description("Cloud SQL instance connection name, project:region:instance. Uses IAM database authentication.")
    String getCloudSqlInstance();

    void setCloudSqlInstance(String value);

    @Description("Cloud SQL database name.")
    @Default.String("arsenal")
    String getCloudSqlDatabase();

    void setCloudSqlDatabase(String value);

    @Description("IAM database user: the worker service account email without '.gserviceaccount.com'.")
    String getCloudSqlUser();

    void setCloudSqlUser(String value);

    @Description("Cloud SQL IP types the connector may use, in order of preference.")
    @Default.String("PRIVATE")
    String getCloudSqlIpTypes();

    void setCloudSqlIpTypes(String value);

    @Description("Plain PostgreSQL JDBC URL; replaces the Cloud SQL options for local runs and tests.")
    String getJdbcUrl();

    void setJdbcUrl(String value);

    @Description("Maximum concurrent SQL writers across the whole job (keys of the batching step).")
    @Default.Integer(64)
    Integer getSqlWriterShards();

    void setSqlWriterShards(Integer value);

    @Description("Rows per SQL batch.")
    @Default.Integer(500)
    Integer getSqlBatchSize();

    void setSqlBatchSize(Integer value);

    @Description("Approximate maximum bytes per SQL batch.")
    @Default.Long(4_194_304L)
    Long getSqlBatchBytes();

    void setSqlBatchBytes(Long value);

    @Description("Streaming: flush a partial SQL batch after this many seconds.")
    @Default.Integer(5)
    Integer getSqlMaxBufferingSeconds();

    void setSqlMaxBufferingSeconds(Integer value);

    @Description("JDBC connections per worker JVM, shared by all threads on the worker.")
    @Default.Integer(4)
    Integer getSqlMaxPoolSizePerWorker();

    void setSqlMaxPoolSizePerWorker(Integer value);

    @Description("Attempts per SQL batch for transient errors before failing the bundle.")
    @Default.Integer(5)
    Integer getSqlMaxAttempts();

    void setSqlMaxAttempts(Integer value);

    @Description("Partitions of migrated_records. Must equal the DDL; verified at worker startup.")
    @Default.Integer(64)
    Integer getTablePartitions();

    void setTablePartitions(Integer value);

    // ---------------------------------------------------------------- Pub/Sub sink

    @Description("Topic for migrated records, projects/<project>/topics/<topic>.")
    String getOutputTopic();

    void setOutputTopic(String value);

    // ---------------------------------------------------------------- dead-letter queue

    @Description("GCS prefix for dead-letter JSONL files, e.g. gs://bucket/migration/dlq")
    @Validation.Required
    String getDeadLetterPath();

    void setDeadLetterPath(String value);

    @Description("Optional topic receiving a copy of every dead letter, for alerting.")
    String getDeadLetterTopic();

    void setDeadLetterTopic(String value);

    @Description("Streaming: dead-letter file window in minutes.")
    @Default.Integer(10)
    Integer getDeadLetterWindowMinutes();

    void setDeadLetterWindowMinutes(Integer value);

    @Description("Streaming: dead-letter files per window.")
    @Default.Integer(4)
    Integer getDeadLetterShards();

    void setDeadLetterShards(Integer value);

    // ---------------------------------------------------------------- tracing and safety

    @Description("Span exporter: NONE, LOGGING or CLOUD_TRACE. Trace context is propagated regardless.")
    @Default.Enum("NONE")
    TraceExporterType getTraceExporter();

    void setTraceExporter(TraceExporterType value);

    @Description("Fraction of records whose spans are recorded, in [0, 1].")
    @Default.Double(0.001)
    Double getTraceSampleRate();

    void setTraceSampleRate(Double value);

    @Description("Parse, transform and dead-letter only; write nothing to Cloud SQL or Pub/Sub. A data-quality pre-flight.")
    @Default.Boolean(false)
    Boolean getDryRun();

    void setDryRun(Boolean value);
}
