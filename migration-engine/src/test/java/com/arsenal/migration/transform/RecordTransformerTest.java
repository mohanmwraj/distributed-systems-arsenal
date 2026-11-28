package com.arsenal.migration.transform;

import static com.arsenal.migration.Fixtures.critiqueLine;
import static com.arsenal.migration.Fixtures.edgeCaseLine;
import static com.arsenal.migration.Fixtures.edit;
import static com.arsenal.migration.Fixtures.uuid;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.util.List;

import org.junit.Test;

import com.arsenal.migration.model.InvalidRecordException;
import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.parse.RecordParser;

public class RecordTransformerTest {

    private static final Instant NOW = Instant.parse("2026-11-28T12:00:00Z");
    private final RecordParser parser = new RecordParser(0.0);
    private final RecordTransformer transformer = new RecordTransformer(64);

    private MigrationRecord transform(String line) throws InvalidRecordException {
        return transformer.transform(parser.parse(line, NOW));
    }

    @Test
    public void mapsAnEdgeCaseOntoTheUnifiedModel() throws Exception {
        MigrationRecord r = transform(edgeCaseLine(uuid(1), "2026-11-28T10:00:00Z"));

        assertEquals("binary search", r.category());
        assertEquals("binary search: empty input", r.title());
        assertEquals("medium", r.difficulty());
        assertNull(r.severity());
        assertEquals(2.0, r.complexity(), 0.0);
        assertEquals(Sharding.partitionFor(java.util.UUID.fromString(uuid(1)), 64), r.shardId());
        assertEquals(64, r.contentHash().length());
    }

    @Test
    public void mapsACritiqueAndAveragesDifficultyWithSeverity() throws Exception {
        MigrationRecord r = transform(critiqueLine(uuid(2), "2026-11-28T10:00:00Z"));

        assertEquals("URL shortener", r.category());
        assertEquals("critical", r.severity());
        assertEquals("(staff=4 + critical=4) / 2", 4.0, r.complexity(), 0.0);
    }

    @Test
    public void contentHashDependsOnMeaningNotOnEncodingOrLineage() throws Exception {
        String base = edgeCaseLine(uuid(3), "2026-11-28T10:00:00Z");
        String nfc = edit(base, n -> n.put("problem", "Café search over a sorted array."));
        // Same text with a decomposed accent (NFD), extra whitespace, a different dataset and event
        // time, and keys in a different order.
        String nfd = edit(base, n -> {
            n.put("problem", "  Café   search over\ta sorted array. ");
            n.put("datasetId", "another-job");
            n.put("generatedAt", "2026-11-28T11:00:00Z");
            String topic = n.remove("topic").textValue();
            n.put("topic", topic);
        });
        assertEquals(transform(nfc).contentHash(), transform(nfd).contentHash());
    }

    @Test
    public void verbatimFieldsKeepTheirWhitespace() throws Exception {
        String base = edgeCaseLine(uuid(4), "2026-11-28T10:00:00Z");
        MigrationRecord padded = transform(edit(base, n -> n.put("input", "\"  a  b \"")));
        MigrationRecord collapsed = transform(edit(base, n -> n.put("input", "\"a b\"")));
        assertNotEquals("whitespace inside a test input may be the edge case itself",
                padded.contentHash(), collapsed.contentHash());
        assertTrue(padded.contentJson().contains("\\\"  a  b \\\""));
    }

    @Test
    public void labelsAreNormalizedBeforeValidation() throws Exception {
        MigrationRecord r = transform(edit(edgeCaseLine(uuid(5), "2026-11-28T10:00:00Z"),
                n -> n.put("difficulty", " Hard ")));
        assertEquals("hard", r.difficulty());
    }

    @Test
    public void violationsOfTheProducerContractAreRejected() {
        String edge = edgeCaseLine(uuid(6), "2026-11-28T10:00:00Z");
        String critique = critiqueLine(uuid(7), "2026-11-28T10:00:00Z");
        List<String> invalid = List.of(
                edit(edge, n -> n.put("difficulty", "impossible")),
                edit(edge, n -> n.remove("commonBug")),
                edit(edge, n -> n.put("topic", "   ")),
                edit(edge, n -> n.put("problem", "x".repeat(1_001))),
                edit(critique, n -> n.putArray("flaws")),
                edit(critique, n -> n.put("severity", "apocalyptic")));
        for (String line : invalid) {
            InvalidRecordException e = assertThrows(line, InvalidRecordException.class, () -> transform(line));
            assertEquals(RecordTransformer.VALIDATION_FAILED, e.errorType());
        }
    }

    @Test
    public void transformationIsDeterministic() throws Exception {
        String line = critiqueLine(uuid(8), "2026-11-28T10:00:00Z");
        assertEquals("a retried bundle must produce identical output", transform(line), transform(line));
    }
}
