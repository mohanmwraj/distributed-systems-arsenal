package com.arsenal.migration;

import static com.arsenal.migration.Fixtures.critiqueLine;
import static com.arsenal.migration.Fixtures.edgeCaseLine;
import static com.arsenal.migration.Fixtures.edit;
import static com.arsenal.migration.Fixtures.legacyEdgeCaseLine;
import static com.arsenal.migration.Fixtures.uuid;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.util.List;

import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestPipeline;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.Rule;
import org.junit.Test;

import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.model.SourceRecord;
import com.arsenal.migration.parse.RecordParser;
import com.arsenal.migration.stats.WindowStats;
import com.arsenal.migration.stats.WindowType;
import com.arsenal.migration.stats.WindowedStats;
import com.arsenal.migration.tracing.TracingConfig;

/** The whole pure core, end to end, on a mixed bag of good and bad Phase 1 lines. */
public class MigrateRecordsTest {

    private static final String T1 = "2024-03-01T10:01:00Z";
    private static final String T2 = "2024-03-01T10:02:00Z";

    @Rule
    public final transient TestPipeline pipeline = TestPipeline.create();

    @Test
    public void routesEveryLineToExactlyOneOutcome() {
        List<String> lines = List.of(
                edgeCaseLine(uuid(1), T1),
                critiqueLine(uuid(2), T2),
                legacyEdgeCaseLine(uuid(3)),
                "",
                "{not json",
                edit(edgeCaseLine(uuid(4), T1), n -> n.put("schemaVersion", 7)),
                edit(edgeCaseLine(uuid(5), T1), n -> n.put("difficulty", "impossible")));

        PCollectionTuple out = pipeline
                .apply(Create.of(lines).withCoder(StringUtf8Coder.of()))
                .apply(new MigrateRecords(1_000_000, 64, config(), TracingConfig.disabled()));

        PCollection<MigrationRecord> records = out.get(MigrateRecords.RECORDS);
        PAssert.that(records.apply("Ids", MapElements.into(TypeDescriptors.strings()).via(MigrationRecord::recordId)))
                .containsInAnyOrder(uuid(1), uuid(2), uuid(3));

        PAssert.that(records.apply("EventTimes", ParDo.of(new EventTimeFn())))
                .containsInAnyOrder(List.of(
                        KV.of(uuid(1), Instant.parse(T1).getMillis()), KV.of(uuid(2), Instant.parse(T2).getMillis())));

        PCollection<DeadLetter> deadLetters = out.get(MigrateRecords.DEAD_LETTERS);
        PAssert.that(deadLetters.apply("Triage", MapElements.into(TypeDescriptors.strings())
                        .via((DeadLetter d) -> d.stage() + "/" + d.errorType())))
                .containsInAnyOrder("PARSE/MALFORMED_JSON", "PARSE/UNSUPPORTED_SCHEMA_VERSION",
                        "TRANSFORM/VALIDATION_FAILED");
        PAssert.that(deadLetters).satisfies(MigrateRecordsTest::transformDeadLettersAreReplayable);

        PAssert.that(out.get(MigrateRecords.WINDOW_STATS)).satisfies(MigrateRecordsTest::statsCoverTheV1Records);
        pipeline.run();
    }

    private static Void transformDeadLettersAreReplayable(Iterable<DeadLetter> deadLetters) {
        for (DeadLetter dl : deadLetters) {
            if (DeadLetter.STAGE_TRANSFORM.equals(dl.stage())) {
                try {
                    SourceRecord replayed = new RecordParser(0.0).parse(dl.payload(), java.time.Instant.now());
                    assertEquals(uuid(5), replayed.recordId());
                    assertEquals(Instant.parse(T1).getMillis(), replayed.eventTimeMillis());
                } catch (Exception e) {
                    throw new AssertionError("transform dead letter payload must re-parse", e);
                }
            }
        }
        return null;
    }

    private static Void statsCoverTheV1Records(Iterable<WindowStats> rows) {
        long windowStart = Instant.parse("2024-03-01T10:00:00Z").getMillis();
        boolean edgeCaseSeen = false;
        boolean critiqueSeen = false;
        for (WindowStats row : rows) {
            if (row.windowStartMillis() == windowStart) {
                edgeCaseSeen |= row.category().equals("binary search") && row.count() == 1;
                critiqueSeen |= row.category().equals("URL shortener") && row.count() == 1;
            }
        }
        assertTrue("edge case counted in its event-time window", edgeCaseSeen);
        assertTrue("critique counted in its event-time window", critiqueSeen);
        return null;
    }

    private static WindowedStats.Config config() {
        return new WindowedStats.Config(WindowType.FIXED, Duration.standardMinutes(5), Duration.standardMinutes(1),
                Duration.standardMinutes(10), Duration.standardSeconds(30), Duration.standardSeconds(60), 4);
    }

    /** Emits (id, element timestamp) for records with a real event time. */
    static final class EventTimeFn extends DoFn<MigrationRecord, KV<String, Long>> {
        @ProcessElement
        public void process(@Element MigrationRecord record, @Timestamp Instant timestamp,
                OutputReceiver<KV<String, Long>> out) {
            if (!record.eventTimeInferred()) {
                out.output(KV.of(record.recordId(), timestamp.getMillis()));
            }
        }
    }
}
