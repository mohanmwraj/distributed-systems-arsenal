package com.arsenal.migration;

import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.model.SourceRecord;
import com.arsenal.migration.parse.ParseJsonFn;
import com.arsenal.migration.stats.WindowStats;
import com.arsenal.migration.stats.WindowedStats;
import com.arsenal.migration.tracing.TracingConfig;
import com.arsenal.migration.transform.TransformRecordFn;

/**
 * The pipeline's pure core: lines in; records, window statistics and dead letters out. No I/O,
 * so the whole business logic runs under {@code TestPipeline} with in-memory input.
 *
 * <pre>
 *   lines ─▶ ParseJson ─┬─▶ TransformPayloads ─┬─▶ records (global window) ─┬─▶ RECORDS
 *                       │                      │                          └─▶ WindowedStats ─▶ WINDOW_STATS
 *                       └─▶ dead letters       └─▶ dead letters ──────────────────────────────▶ DEAD_LETTERS
 * </pre>
 *
 * <p>Record path versus analytics path: records stay in the global window and are never
 * dropped for lateness, because a migration must move every record. Only the statistics branch
 * is event-time windowed.
 */
public final class MigrateRecords extends PTransform<PCollection<String>, PCollectionTuple> {

    public static final TupleTag<MigrationRecord> RECORDS = new TupleTag<MigrationRecord>("records") {
    };
    public static final TupleTag<WindowStats> WINDOW_STATS = new TupleTag<WindowStats>("window-stats") {
    };
    public static final TupleTag<DeadLetter> DEAD_LETTERS = new TupleTag<DeadLetter>("all-dead-letters") {
    };

    private final int maxLineChars;
    private final int tablePartitions;
    private final WindowedStats.Config windowConfig;
    private final TracingConfig tracing;

    public MigrateRecords(int maxLineChars, int tablePartitions, WindowedStats.Config windowConfig,
            TracingConfig tracing) {
        this.maxLineChars = maxLineChars;
        this.tablePartitions = tablePartitions;
        this.windowConfig = windowConfig;
        this.tracing = tracing;
    }

    @Override
    public PCollectionTuple expand(PCollection<String> lines) {
        PCollectionTuple parsed = lines.apply("ParseJson", ParDo.of(new ParseJsonFn(maxLineChars, tracing))
                .withOutputTags(ParseJsonFn.PARSED, TupleTagList.of(DeadLetter.TAG)));
        parsed.get(ParseJsonFn.PARSED).setCoder(SourceRecord.CODER);
        parsed.get(DeadLetter.TAG).setCoder(DeadLetter.CODER);

        PCollectionTuple transformed = parsed.get(ParseJsonFn.PARSED)
                .apply("TransformPayloads", ParDo.of(new TransformRecordFn(tablePartitions, tracing))
                        .withOutputTags(TransformRecordFn.TRANSFORMED, TupleTagList.of(DeadLetter.TAG)));
        transformed.get(TransformRecordFn.TRANSFORMED).setCoder(MigrationRecord.CODER);
        transformed.get(DeadLetter.TAG).setCoder(DeadLetter.CODER);

        PCollection<MigrationRecord> records = transformed.get(TransformRecordFn.TRANSFORMED)
                .apply("RecordsInGlobalWindow", Window.<MigrationRecord>into(new GlobalWindows()));

        PCollection<WindowStats> stats = records.apply("WindowedStats", new WindowedStats(windowConfig));

        PCollection<DeadLetter> deadLetters = PCollectionList.of(parsed.get(DeadLetter.TAG))
                .and(transformed.get(DeadLetter.TAG))
                .apply("FlattenDeadLetters", Flatten.pCollections());

        return PCollectionTuple.of(RECORDS, records).and(WINDOW_STATS, stats).and(DEAD_LETTERS, deadLetters);
    }
}
