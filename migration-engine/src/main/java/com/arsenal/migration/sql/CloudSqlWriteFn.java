package com.arsenal.migration.sql;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import javax.sql.DataSource;

import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Distribution;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.values.KV;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.tracing.SpanScope;
import com.arsenal.migration.tracing.Telemetry;
import com.arsenal.migration.tracing.TraceContext;
import com.arsenal.migration.tracing.TracingConfig;

import io.opentelemetry.api.trace.Tracer;

/**
 * Upserts one batch per element and emits the rows that can never be written as dead letters.
 *
 * <p>What escapes as an exception: transient failures after bounded retries, and systemic
 * failures. Both are infrastructure problems that a bundle retry may fix, or that should fail
 * the job loudly. Bad rows never escape; they are returned as dead letters.
 *
 * <p><b>Throttling signal.</b> Backoff time is reported on Beam's standard throttling counter
 * ({@link Metrics#THROTTLE_TIME_NAMESPACE}/{@link Metrics#THROTTLE_TIME_COUNTER_NAME}).
 * Dataflow's autoscaler reads it as "this stage is limited by an external service" and stops
 * adding workers. Without it, a saturated database looks like a slow stage, the autoscaler adds
 * workers, the workers add connections, and the database saturates further.
 */
public final class CloudSqlWriteFn<T> extends DoFn<KV<Integer, Iterable<T>>, DeadLetter> {

    private final SqlConnectionConfig connection;
    private final SqlBinding<T> binding;
    private final RetryPolicy retry;
    private final TracingConfig tracing;
    private final String spanName;

    private final Counter rowsAttempted = Metrics.counter(CloudSqlWriteFn.class, "rows_attempted");
    private final Counter rowsAffected = Metrics.counter(CloudSqlWriteFn.class, "rows_affected");
    private final Counter rowsDeadLettered = Metrics.counter(CloudSqlWriteFn.class, "rows_dead_lettered");
    private final Counter duplicatesCollapsed = Metrics.counter(CloudSqlWriteFn.class, "in_batch_duplicates");
    private final Counter retries = Metrics.counter(CloudSqlWriteFn.class, "transient_retries");
    private final Distribution batchSize = Metrics.distribution(CloudSqlWriteFn.class, "batch_size");
    private final Counter throttlingMillis =
            Metrics.counter(Metrics.THROTTLE_TIME_NAMESPACE, Metrics.THROTTLE_TIME_COUNTER_NAME);

    private transient JdbcBatchWriter<T> writer;
    private transient Tracer tracer;

    public CloudSqlWriteFn(SqlConnectionConfig connection, SqlBinding<T> binding, RetryPolicy retry,
            TracingConfig tracing, String spanName) {
        this.connection = connection;
        this.binding = binding;
        this.retry = retry;
        this.tracing = tracing;
        this.spanName = spanName;
    }

    @Setup
    public void setup() throws SQLException {
        DataSource dataSource = DataSources.get(connection);
        binding.verifySchema(dataSource);
        writer = new JdbcBatchWriter<>(dataSource, binding, retry, Thread::sleep, throttlingMillis::inc);
        tracer = Telemetry.tracer(tracing);
    }

    @ProcessElement
    public void process(@Element KV<Integer, Iterable<T>> batch, OutputReceiver<DeadLetter> out)
            throws SQLException, InterruptedException {
        // Materializing is safe here: GroupIntoBatches bounds the batch by count and bytes. Never
        // do this with the Iterable from a plain GroupByKey: a hot key's values may not fit in memory.
        List<T> rows = new ArrayList<>();
        batch.getValue().forEach(rows::add);
        batchSize.update(rows.size());

        List<TraceContext> traces = rows.stream()
                .map(binding::traceContext)
                .flatMap(Optional::stream)
                .toList();
        try (SpanScope span = Telemetry.startBatchSpan(tracer, spanName, traces)) {
            span.attribute("sql.writer_shard", batch.getKey()).attribute("sql.batch_rows", rows.size());
            JdbcBatchWriter.Outcome<T> outcome;
            try {
                outcome = writer.write(rows);
            } catch (SQLException | RuntimeException e) {
                span.recordFailure(e);
                throw e;
            }
            rowsAttempted.inc(outcome.attempted());
            rowsAffected.inc(outcome.rowsAffected());
            duplicatesCollapsed.inc(outcome.duplicatesCollapsed());
            retries.inc(outcome.retries());
            for (JdbcBatchWriter.Failure<T> failure : outcome.failures()) {
                rowsDeadLettered.inc();
                out.output(binding.toDeadLetter(failure.row(), failure.error()));
            }
        }
    }
}
