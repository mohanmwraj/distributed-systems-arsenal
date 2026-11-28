package com.arsenal.migration.stats;

import static org.junit.Assert.assertEquals;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;

import com.arsenal.migration.model.MigrationRecord;

public class WindowedStatsTest {

    private static final String KIND = "algorithm_edge_case";
    private static final Instant T0 = Instant.parse("2024-03-01T10:00:00Z");
    private static final Duration FIVE_MINUTES = Duration.standardMinutes(5);

    @Rule
    public final transient TestPipeline pipeline = TestPipeline.create();

    @Test
    public void lateDataCorrectsTheWindowAndTooLateDataIsDroppedFromStatisticsOnly() {
        TestStream<MigrationRecord> events = TestStream.create(MigrationRecord.CODER)
                .advanceWatermarkTo(T0)
                .addElements(at(record("a", "binary search", 2.0), 1), at(record("b", "binary search", 4.0), 2))
                // Watermark passes the window end: the on-time pane fires with 2 records.
                .advanceWatermarkTo(T0.plus(Duration.standardMinutes(6)))
                // Late (behind the watermark) but within the 10-minute allowed lateness.
                .addElements(at(record("c", "binary search", 1.0), 3))
                // The late trigger coalesces for 60s of processing time, then fires.
                .advanceProcessingTime(Duration.standardMinutes(2))
                // Past window end + allowed lateness: the window closes with a final pane.
                .advanceWatermarkTo(T0.plus(Duration.standardMinutes(20)))
                // Too late: dropped from statistics (the record path would still migrate it).
                .addElements(at(record("d", "binary search", 3.0), 4))
                .advanceWatermarkToInfinity();

        PCollection<WindowStats> stats = pipeline.apply(events).apply(new WindowedStats(fixedConfig(0)));

        long start = T0.getMillis();
        long end = T0.plus(FIVE_MINUTES).getMillis();
        PAssert.that(stats).containsInAnyOrder(
                new WindowStats(start, end, KIND, "binary search", 2, 6.0, 2.0, 4.0, 0, "ON_TIME", false),
                new WindowStats(start, end, KIND, "binary search", 3, 7.0, 1.0, 4.0, 1, "LATE", false),
                new WindowStats(start, end, KIND, "binary search", 3, 7.0, 1.0, 4.0, 2, "LATE", true));
        pipeline.run();
    }

    @Test
    public void hotKeyFanOutKeepsTotalsExactUnderHeavySkew() {
        List<TimestampedValue<MigrationRecord>> input = new ArrayList<>();
        for (int i = 0; i < 5_000; i++) {
            input.add(at(record("hot-" + i, "hot", i % 2 == 0 ? 1.0 : 3.5), 1));
        }
        for (int i = 0; i < 7; i++) {
            input.add(at(record("cold-" + i, "cold", 2.0), 2));
        }

        PCollection<WindowStats> stats = pipeline
                .apply(Create.timestamped(input).withCoder(MigrationRecord.CODER))
                .apply(new WindowedStats(fixedConfig(16)));

        PAssert.that(stats).satisfies(rows -> {
            Map<String, WindowStats> stored = whatTheDatabaseWouldHold(rows);
            WindowStats hot = stored.get("hot@" + T0.getMillis());
            assertEquals(5_000, hot.count());
            assertEquals(2_500 * 1.0 + 2_500 * 3.5, hot.complexitySum(), 0.0);
            assertEquals(1.0, hot.complexityMin(), 0.0);
            assertEquals(3.5, hot.complexityMax(), 0.0);
            assertEquals(7, stored.get("cold@" + T0.getMillis()).count());
            return null;
        });
        pipeline.run();
    }

    @Test
    public void slidingWindowsCountARecordInEveryWindowThatCoversIt() {
        WindowedStats.Config sliding = new WindowedStats.Config(WindowType.SLIDING, Duration.standardMinutes(10),
                FIVE_MINUTES, Duration.standardMinutes(10), Duration.standardSeconds(30), Duration.standardSeconds(60), 0);

        PCollection<WindowStats> stats = pipeline
                .apply(Create.timestamped(List.of(at(record("x", "trie prefix search", 3.0), 7)))
                        .withCoder(MigrationRecord.CODER))
                .apply(new WindowedStats(sliding));

        PAssert.that(stats).satisfies(rows -> {
            Map<String, WindowStats> stored = whatTheDatabaseWouldHold(rows);
            // A record at 10:07 belongs to [10:00, 10:10) and [10:05, 10:15).
            assertEquals(2, stored.size());
            stored.values().forEach(row -> assertEquals(1, row.count()));
            return null;
        });
        pipeline.run();
    }

    /** Mirrors the sink's guard: per (category, window) only the highest pane index survives. */
    private static Map<String, WindowStats> whatTheDatabaseWouldHold(Iterable<WindowStats> rows) {
        Map<String, WindowStats> stored = new HashMap<>();
        for (WindowStats row : rows) {
            stored.merge(row.category() + "@" + row.windowStartMillis(), row,
                    (a, b) -> a.paneIndex() >= b.paneIndex() ? a : b);
        }
        return stored;
    }

    private static WindowedStats.Config fixedConfig(int fanout) {
        return new WindowedStats.Config(WindowType.FIXED, FIVE_MINUTES, Duration.standardMinutes(1),
                Duration.standardMinutes(10), Duration.standardSeconds(30), Duration.standardSeconds(60), fanout);
    }

    private static TimestampedValue<MigrationRecord> at(MigrationRecord record, int minutesAfterT0) {
        return TimestampedValue.of(record, T0.plus(Duration.standardMinutes(minutesAfterT0)));
    }

    private static MigrationRecord record(String id, String category, double complexity) {
        return new MigrationRecord(id, 0, KIND, category, category + ": case", "medium", null, complexity, "{}",
                "hash-" + id, 0L, false, null, 1, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00");
    }
}
