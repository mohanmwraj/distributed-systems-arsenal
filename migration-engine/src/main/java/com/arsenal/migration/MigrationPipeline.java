package com.arsenal.migration;

import java.util.ArrayList;
import java.util.List;

import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.joda.time.Duration;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.dlq.DeadLetterSink;
import com.arsenal.migration.io.PubsubSink;
import com.arsenal.migration.io.ReadDatasets;
import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.options.MigrationPipelineOptions;
import com.arsenal.migration.options.OptionsValidation;
import com.arsenal.migration.sql.CloudSqlSink;
import com.arsenal.migration.sql.MigratedRecordsTable;
import com.arsenal.migration.sql.RetryPolicy;
import com.arsenal.migration.sql.SqlConnectionConfig;
import com.arsenal.migration.sql.WindowStatsTable;
import com.arsenal.migration.stats.WindowStats;
import com.arsenal.migration.stats.WindowedStats;
import com.arsenal.migration.tracing.TracingConfig;

/**
 * Entry point and topology.
 *
 * <pre>
 *                     ┌──────────────────────── MigrateRecords (pure core) ────────────────────────┐
 *  GCS JSONL ─▶ Read ─┤ ParseJson ─▶ TransformPayloads ─▶ records ─┬──────────────────────────────┐ │
 *  (batch or watch)   │      │               │                    └─▶ WindowedStats (event time) │ │
 *                     └──────┼───────────────┼───────────────────────────────┼───────────────────┼─┘
 *                            │               │                               │                   │
 *                            │               │      Cloud SQL record_window_stats ◀──────────────┘ │
 *                            │               │                     Cloud SQL migrated_records ◀────┤
 *                            │               │                     Pub/Sub output topic ◀──────────┘
 *                            ▼               ▼                               │ (failed rows)
 *                       dead letters ◀──────────────────────────────────────┘
 *                            └─▶ GCS dead-letter JSONL (+ optional alert topic)
 * </pre>
 *
 * <p>Every transform has an explicit, stable name. A streaming job is updated in place with
 * {@code --update}, and Dataflow matches the old graph to the new one by transform name. Renaming
 * a step is a breaking change unless a {@code --transformNameMapping} is supplied.
 */
public final class MigrationPipeline {

    private static final String APPLICATION_NAME = "arsenal-migration-engine";

    private MigrationPipeline() {
    }

    public static void main(String[] args) {
        PipelineOptionsFactory.register(MigrationPipelineOptions.class);
        MigrationPipelineOptions options = PipelineOptionsFactory.fromArgs(args)
                .withValidation()
                .as(MigrationPipelineOptions.class);
        OptionsValidation.validate(options);

        Pipeline pipeline = Pipeline.create(options);
        build(pipeline, options);
        // Do not block: under a Flex Template, main runs on a launcher VM that should exit once
        // the job is submitted. The DirectRunner blocks on run() by itself for local runs.
        pipeline.run();
    }

    /** Builds the full graph. Public so tests can assert topology without running against GCP. */
    public static void build(Pipeline pipeline, MigrationPipelineOptions o) {
        TracingConfig tracing = new TracingConfig(o.getTraceExporter(), o.getTraceSampleRate(), o.getProject());
        String jobName = o.getJobName();
        boolean streaming = Boolean.TRUE.equals(o.isStreaming());

        PCollection<String> lines = pipeline.apply("ReadDatasets", streaming
                ? ReadDatasets.continuously(o.getInputPattern(), Duration.standardSeconds(o.getWatchIntervalSeconds()))
                : ReadDatasets.once(o.getInputPattern()));

        PCollectionTuple migrated = lines.apply("Migrate",
                new MigrateRecords(o.getMaxLineChars(), o.getTablePartitions(), windowConfig(o), tracing));
        PCollection<MigrationRecord> records = migrated.get(MigrateRecords.RECORDS);
        PCollection<WindowStats> stats = migrated.get(MigrateRecords.WINDOW_STATS);

        List<PCollection<DeadLetter>> deadLetters = new ArrayList<>();
        deadLetters.add(migrated.get(MigrateRecords.DEAD_LETTERS));

        boolean dryRun = Boolean.TRUE.equals(o.getDryRun());
        if (!dryRun && OptionsValidation.cloudSqlEnabled(o)) {
            SqlConnectionConfig connection = connection(o);
            RetryPolicy retry = RetryPolicy.withMaxAttempts(o.getSqlMaxAttempts());
            Duration buffering = Duration.standardSeconds(o.getSqlMaxBufferingSeconds());

            deadLetters.add(records.apply("WriteRecordsToCloudSql", CloudSqlSink.of(
                    new MigratedRecordsTable(jobName, o.getTablePartitions()), connection,
                    new CloudSqlSink.Settings(o.getSqlWriterShards(), o.getSqlBatchSize(), o.getSqlBatchBytes(),
                            buffering, retry),
                    tracing)));
            // Statistics are tiny (keys x windows x panes): a few writers suffice.
            deadLetters.add(stats.apply("WriteWindowStatsToCloudSql", CloudSqlSink.of(
                    new WindowStatsTable(jobName), connection,
                    new CloudSqlSink.Settings(Math.min(4, o.getSqlWriterShards()), 200, 1L << 20, buffering, retry),
                    tracing)));
        }
        if (!dryRun && OptionsValidation.pubsubEnabled(o)) {
            records.apply("PublishRecordsToPubsub", PubsubSink.to(o.getOutputTopic(), tracing));
        }

        PCollectionList.of(deadLetters)
                .apply("FlattenAllDeadLetters", Flatten.pCollections())
                .apply("WriteDeadLetters", DeadLetterSink.to(o.getDeadLetterPath(), o.getDeadLetterTopic(),
                        Duration.standardMinutes(o.getDeadLetterWindowMinutes()), o.getDeadLetterShards(), jobName));
    }

    static WindowedStats.Config windowConfig(MigrationPipelineOptions o) {
        return new WindowedStats.Config(
                o.getWindowType(),
                Duration.standardMinutes(o.getWindowSizeMinutes()),
                Duration.standardMinutes(o.getWindowPeriodMinutes()),
                Duration.standardMinutes(o.getAllowedLatenessMinutes()),
                Duration.standardSeconds(o.getEarlyFiringSeconds()),
                Duration.standardSeconds(o.getLateFiringSeconds()),
                o.getHotKeyFanout());
    }

    static SqlConnectionConfig connection(MigrationPipelineOptions o) {
        if (o.getJdbcUrl() != null && !o.getJdbcUrl().isBlank()) {
            return SqlConnectionConfig.jdbc(o.getJdbcUrl(), o.getSqlMaxPoolSizePerWorker(), APPLICATION_NAME);
        }
        return SqlConnectionConfig.cloudSql(o.getCloudSqlInstance(), o.getCloudSqlDatabase(), o.getCloudSqlUser(),
                o.getCloudSqlIpTypes(), o.getSqlMaxPoolSizePerWorker(), APPLICATION_NAME);
    }
}
