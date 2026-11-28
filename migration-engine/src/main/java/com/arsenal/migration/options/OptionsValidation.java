package com.arsenal.migration.options;

import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

import com.arsenal.migration.stats.WindowType;

/**
 * Cross-field validation that Beam's per-field {@code @Validation.Required} cannot express.
 *
 * <p>Runs in {@code main} before the job is submitted. A bad flag found here costs nothing;
 * found on Dataflow it costs a launch, a worker pool spin-up and a failed job, or worse, a job
 * that "succeeds" with every row dead-lettered.
 */
public final class OptionsValidation {

    private static final Pattern INSTANCE = Pattern.compile("[a-z][-a-z0-9:.]*:[a-z0-9-]+:[a-z][-a-z0-9]*");
    private static final Pattern TOPIC = Pattern.compile("projects/[^/]+/topics/[^/]+");

    private OptionsValidation() {
    }

    public static void validate(MigrationPipelineOptions o) {
        List<String> errors = new ArrayList<>();

        positive(errors, "watchIntervalSeconds", o.getWatchIntervalSeconds());
        positive(errors, "maxLineChars", o.getMaxLineChars());
        positive(errors, "windowSizeMinutes", o.getWindowSizeMinutes());
        if (o.getWindowType() == WindowType.SLIDING
                && (o.getWindowPeriodMinutes() <= 0 || o.getWindowPeriodMinutes() > o.getWindowSizeMinutes())) {
            errors.add("windowPeriodMinutes must be in [1, windowSizeMinutes] for SLIDING windows");
        }
        nonNegative(errors, "allowedLatenessMinutes", o.getAllowedLatenessMinutes());
        positive(errors, "earlyFiringSeconds", o.getEarlyFiringSeconds());
        positive(errors, "lateFiringSeconds", o.getLateFiringSeconds());
        nonNegative(errors, "hotKeyFanout", o.getHotKeyFanout());
        positive(errors, "sqlWriterShards", o.getSqlWriterShards());
        positive(errors, "sqlBatchSize", o.getSqlBatchSize());
        positive(errors, "sqlMaxBufferingSeconds", o.getSqlMaxBufferingSeconds());
        positive(errors, "sqlMaxPoolSizePerWorker", o.getSqlMaxPoolSizePerWorker());
        positive(errors, "sqlMaxAttempts", o.getSqlMaxAttempts());
        positive(errors, "tablePartitions", o.getTablePartitions());
        positive(errors, "deadLetterWindowMinutes", o.getDeadLetterWindowMinutes());
        positive(errors, "deadLetterShards", o.getDeadLetterShards());
        if (o.getSqlBatchBytes() == null || o.getSqlBatchBytes() <= 0) {
            errors.add("sqlBatchBytes must be positive");
        }
        if (o.getTraceSampleRate() == null || o.getTraceSampleRate() < 0.0 || o.getTraceSampleRate() > 1.0) {
            errors.add("traceSampleRate must be in [0, 1]");
        }

        boolean hasInstance = notBlank(o.getCloudSqlInstance());
        boolean hasJdbcUrl = notBlank(o.getJdbcUrl());
        if (hasInstance && hasJdbcUrl) {
            errors.add("set either cloudSqlInstance or jdbcUrl, not both");
        }
        if (hasInstance && !INSTANCE.matcher(o.getCloudSqlInstance()).matches()) {
            errors.add("cloudSqlInstance must look like project:region:instance");
        }
        if (hasInstance && !notBlank(o.getCloudSqlUser())) {
            errors.add("cloudSqlUser (the IAM database user) is required with cloudSqlInstance");
        }
        topic(errors, "outputTopic", o.getOutputTopic());
        topic(errors, "deadLetterTopic", o.getDeadLetterTopic());

        if (!Boolean.TRUE.equals(o.getDryRun()) && !cloudSqlEnabled(o) && !pubsubEnabled(o)) {
            errors.add("no sink configured: set outputTopic and/or cloudSqlInstance (or jdbcUrl), "
                    + "or pass --dryRun=true for a data-quality pass");
        }

        if (!errors.isEmpty()) {
            throw new IllegalArgumentException("Invalid pipeline options:\n  - " + String.join("\n  - ", errors));
        }
    }

    public static boolean cloudSqlEnabled(MigrationPipelineOptions o) {
        return notBlank(o.getCloudSqlInstance()) || notBlank(o.getJdbcUrl());
    }

    public static boolean pubsubEnabled(MigrationPipelineOptions o) {
        return notBlank(o.getOutputTopic());
    }

    private static void topic(List<String> errors, String name, String value) {
        if (notBlank(value) && !TOPIC.matcher(value).matches()) {
            errors.add(name + " must look like projects/<project>/topics/<topic>");
        }
    }

    private static void positive(List<String> errors, String name, Integer value) {
        if (value == null || value <= 0) {
            errors.add(name + " must be positive");
        }
    }

    private static void nonNegative(List<String> errors, String name, Integer value) {
        if (value == null || value < 0) {
            errors.add(name + " must not be negative");
        }
    }

    private static boolean notBlank(String value) {
        return value != null && !value.isBlank();
    }
}
