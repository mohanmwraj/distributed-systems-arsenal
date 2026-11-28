package com.arsenal.migration.sql;

import java.io.Serializable;

import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.VarIntCoder;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.GroupIntoBatches;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.DefaultTrigger;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.tracing.TracingConfig;

/**
 * Bounded-concurrency, batched, idempotent Cloud SQL sink. Output: rows that could not be written.
 *
 * <pre>
 *   T ──▶ global window ──▶ key = writer shard ──▶ GroupIntoBatches(size, bytes, max delay) ──▶ upsert ──▶ dead letters
 * </pre>
 *
 * <p><b>Why key by writer shard?</b> Database concurrency must not scale with worker count.
 * After {@code GroupIntoBatches}, each key is processed by one thread at a time, so the number
 * of concurrent writers in the whole job is bounded by {@code writerShards}, whether Dataflow
 * runs 5 workers or 500. Combined with the per-JVM pool cap, the connection count stays
 * predictable:
 * {@code connections <= min(writerShards, workers * maxPoolSizePerWorker)}.
 *
 * <p><b>Why the global window?</b> {@code GroupIntoBatches} is stateful, and stateful DoFns
 * drop elements whose window has expired. In the global window nothing ever expires, so late
 * records, and the final pane of the windowed statistics, are always written. The trigger is
 * also reset, so every dead-letter output is Flatten-compatible.
 */
public final class CloudSqlSink<T> extends PTransform<PCollection<T>, PCollection<DeadLetter>> {

    /**
     * @param writerShards maximum concurrent writers across the whole job
     * @param maxBuffering flush a partial batch after this long (bounds streaming latency)
     */
    public record Settings(int writerShards, int batchSize, long batchBytes, Duration maxBuffering, RetryPolicy retry)
            implements Serializable {
    }

    private final SqlBinding<T> binding;
    private final SqlConnectionConfig connection;
    private final Settings settings;
    private final TracingConfig tracing;

    private CloudSqlSink(SqlBinding<T> binding, SqlConnectionConfig connection, Settings settings,
            TracingConfig tracing) {
        this.binding = binding;
        this.connection = connection;
        this.settings = settings;
        this.tracing = tracing;
    }

    public static <T> CloudSqlSink<T> of(SqlBinding<T> binding, SqlConnectionConfig connection, Settings settings,
            TracingConfig tracing) {
        return new CloudSqlSink<>(binding, connection, settings, tracing);
    }

    @Override
    public PCollection<DeadLetter> expand(PCollection<T> input) {
        Coder<T> coder = input.getCoder();
        SqlBinding<T> weigher = binding;
        return input
                .apply("IntoGlobalWindow", Window.<T>into(new GlobalWindows())
                        .triggering(DefaultTrigger.of())
                        .withAllowedLateness(Duration.ZERO)
                        .discardingFiredPanes())
                .apply("KeyByWriterShard", ParDo.of(new KeyByWriterShardFn<>(binding, settings.writerShards())))
                .setCoder(KvCoder.of(VarIntCoder.of(), coder))
                .apply("BatchPerShard", GroupIntoBatches.<Integer, T>ofSize(settings.batchSize())
                        .withByteSize(settings.batchBytes(), weigher::weightBytes)
                        .withMaxBufferingDuration(settings.maxBuffering()))
                .apply("Upsert", ParDo.of(new CloudSqlWriteFn<>(connection, binding, settings.retry(), tracing,
                        "migration.sql.upsert_batch")))
                .setCoder(DeadLetter.CODER);
    }

    static final class KeyByWriterShardFn<T> extends DoFn<T, KV<Integer, T>> {

        private final SqlBinding<T> binding;
        private final int writerShards;

        KeyByWriterShardFn(SqlBinding<T> binding, int writerShards) {
            this.binding = binding;
            this.writerShards = writerShards;
        }

        @ProcessElement
        public void process(@Element T row, OutputReceiver<KV<Integer, T>> out) {
            out.output(KV.of(binding.writerShard(row, writerShards), row));
        }
    }
}
