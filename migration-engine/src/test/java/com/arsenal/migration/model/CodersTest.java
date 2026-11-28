package com.arsenal.migration.model;

import static com.arsenal.migration.Fixtures.critiqueLine;
import static com.arsenal.migration.Fixtures.legacyEdgeCaseLine;
import static com.arsenal.migration.Fixtures.uuid;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.time.Instant;

import org.apache.beam.sdk.testing.CoderProperties;
import org.junit.Test;

import com.arsenal.migration.common.Hashing;
import com.arsenal.migration.dlq.DeadLetter;
import com.arsenal.migration.parse.RecordParser;
import com.arsenal.migration.stats.StatsKey;
import com.arsenal.migration.stats.StatsSummary;
import com.arsenal.migration.stats.WindowStats;
import com.arsenal.migration.transform.RecordTransformer;

/** Every hand-written coder must round-trip, including null fields. */
public class CodersTest {

    private static final Instant NOW = Instant.parse("2026-11-28T12:00:00Z");

    @Test
    public void everyCoderRoundTrips() throws Exception {
        RecordParser parser = new RecordParser(0.0);
        SourceRecord critique = parser.parse(critiqueLine(uuid(1), "2026-11-28T10:00:00Z"), NOW);
        SourceRecord legacy = parser.parse(legacyEdgeCaseLine(uuid(2)), NOW); // null datasetId
        RecordTransformer transformer = new RecordTransformer(64);

        CoderProperties.coderDecodeEncodeEqual(SourceRecord.CODER, critique);
        CoderProperties.coderDecodeEncodeEqual(SourceRecord.CODER, legacy);
        CoderProperties.coderDecodeEncodeEqual(MigrationRecord.CODER, transformer.transform(critique));
        CoderProperties.coderDecodeEncodeEqual(MigrationRecord.CODER, transformer.transform(legacy)); // null severity
        CoderProperties.coderDecodeEncodeEqual(DeadLetter.CODER,
                DeadLetter.of(DeadLetter.STAGE_PARSE, "MALFORMED_JSON", "bad", "{x", null, null));
        CoderProperties.coderDecodeEncodeEqual(StatsKey.CODER, new StatsKey("algorithm_edge_case", "union-find"));
        CoderProperties.coderDecodeEncodeEqual(StatsSummary.CODER, new StatsSummary(3, 7.5, 1.0, 4.0));
        CoderProperties.coderDecodeEncodeEqual(WindowStats.CODER,
                new WindowStats(0L, 300_000L, "k", "c", 3, 7.5, 1.0, 4.0, 2, "LATE", true));
    }

    @Test
    public void groupingKeyCoderIsDeterministic() throws Exception {
        StatsKey.CODER.verifyDeterministic();
        CoderProperties.coderDeterministic(StatsKey.CODER, new StatsKey("k", "c"), new StatsKey("k", "c"));
    }

    @Test
    public void deadLettersTruncateHugePayloadsWithoutSplittingCharacters() {
        // Place an emoji (a surrogate pair) exactly across the truncation boundary.
        String payload = "a".repeat(DeadLetter.MAX_PAYLOAD_CHARS - 1) + "😀" + "tail";
        DeadLetter dl = DeadLetter.of(DeadLetter.STAGE_PARSE, "OVERSIZED_LINE", "too big", payload, null, null);

        assertTrue(dl.payloadTruncated());
        assertFalse(Character.isHighSurrogate(dl.payload().charAt(dl.payload().length() - 1)));
        assertEquals("hash covers the full payload, not the stored prefix", Hashing.sha256Hex(payload), dl.payloadSha256());
    }
}
