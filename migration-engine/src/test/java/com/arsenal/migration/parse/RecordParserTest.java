package com.arsenal.migration.parse;

import static com.arsenal.migration.Fixtures.edgeCaseLine;
import static com.arsenal.migration.Fixtures.edit;
import static com.arsenal.migration.Fixtures.legacyEdgeCaseLine;
import static com.arsenal.migration.Fixtures.uuid;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.time.Instant;
import java.util.Map;

import org.junit.Test;

import com.arsenal.migration.Fixtures;
import com.arsenal.migration.model.InvalidRecordException;
import com.arsenal.migration.model.SourceRecord;

public class RecordParserTest {

    private static final Instant NOW = Instant.parse("2026-11-28T12:00:00Z");
    private final RecordParser parser = new RecordParser(0.0);

    @Test
    public void parsesSchemaV1LineAndStripsTheEnvelopeFromTheBody() throws Exception {
        SourceRecord record = parser.parse(edgeCaseLine(uuid(1), "2026-11-28T10:01:00Z"), NOW);

        assertEquals(uuid(1), record.recordId());
        assertEquals(SourceRecord.KIND_EDGE_CASE, record.kind());
        assertEquals(1, record.schemaVersion());
        assertEquals(Fixtures.DATASET_ID, record.datasetId());
        assertEquals(Instant.parse("2026-11-28T10:01:00Z").toEpochMilli(), record.eventTimeMillis());
        assertFalse(record.eventTimeInferred());
        for (String envelopeField : RecordParser.ENVELOPE_FIELDS) {
            assertFalse("body must not contain " + envelopeField, record.body().has(envelopeField));
        }
        assertEquals("binary search", record.body().get("topic").textValue());
    }

    @Test
    public void legacyV0LineIsAcceptedWithAnInferredEventTime() throws Exception {
        SourceRecord record = parser.parse(legacyEdgeCaseLine(uuid(2)), NOW);

        assertEquals(0, record.schemaVersion());
        assertNull(record.datasetId());
        assertTrue(record.eventTimeInferred());
        assertEquals(NOW.toEpochMilli(), record.eventTimeMillis());
    }

    @Test
    public void everyKindOfBadLineIsRejectedWithAStableErrorType() {
        String good = edgeCaseLine(uuid(3), "2026-11-28T10:00:00Z");
        Map<String, String> cases = Map.ofEntries(
                Map.entry("{not json", RecordParser.MALFORMED_JSON),
                Map.entry("[1,2,3]", RecordParser.NOT_A_JSON_OBJECT),
                Map.entry("{\"id\":\"" + uuid(3) + "\",\"id\":\"" + uuid(4) + "\"}", RecordParser.MALFORMED_JSON),
                Map.entry(good + " trailing", RecordParser.MALFORMED_JSON),
                Map.entry(edit(good, n -> n.put("id", "1-1-1-1-1")), RecordParser.INVALID_RECORD_ID),
                Map.entry(edit(good, n -> n.put("kind", "poem")), RecordParser.UNKNOWN_KIND),
                Map.entry(edit(good, n -> n.put("schemaVersion", 9)), RecordParser.UNSUPPORTED_SCHEMA_VERSION),
                Map.entry(edit(good, n -> n.put("schemaVersion", "one")), RecordParser.INVALID_SCHEMA_VERSION),
                Map.entry(edit(good, n -> n.remove("generatedAt")), RecordParser.MISSING_EVENT_TIME),
                Map.entry(edit(good, n -> n.put("generatedAt", "yesterday")), RecordParser.INVALID_EVENT_TIME),
                Map.entry(edit(good, n -> n.put("generatedAt", "2031-01-01T00:00:00Z")), RecordParser.INVALID_EVENT_TIME),
                Map.entry(edit(good, n -> n.put("datasetId", "")), RecordParser.INVALID_DATASET_ID));

        cases.forEach((line, expectedType) -> {
            InvalidRecordException e = assertThrows(line, InvalidRecordException.class, () -> parser.parse(line, NOW));
            assertEquals("for line " + line, expectedType, e.errorType());
        });
    }

    @Test
    public void errorsAfterTheIdIsKnownCarryTheRecordId() {
        String line = edit(edgeCaseLine(uuid(5), "2026-11-28T10:00:00Z"), n -> n.put("schemaVersion", 9));
        InvalidRecordException e = assertThrows(InvalidRecordException.class, () -> parser.parse(line, NOW));
        assertEquals(uuid(5), e.recordId());
    }

    @Test
    public void incomingTraceparentIsHonouredAndMissingOnesAreDeterministic() throws Exception {
        String traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        String withTrace = edit(edgeCaseLine(uuid(6), "2026-11-28T10:00:00Z"), n -> n.put("traceparent", traceparent));
        assertEquals(traceparent, parser.parse(withTrace, NOW).traceparent());

        String withoutTrace = edgeCaseLine(uuid(7), "2026-11-28T10:00:00Z");
        assertEquals("a retry must land in the same trace",
                parser.parse(withoutTrace, NOW).traceparent(), parser.parse(withoutTrace, NOW).traceparent());
    }

    @Test
    public void toSourceLineRebuildsAReplayableLine() throws Exception {
        SourceRecord original = parser.parse(edgeCaseLine(uuid(8), "2026-11-28T10:00:00Z"), NOW);
        SourceRecord replayed = parser.parse(original.toSourceLine(), NOW);
        assertEquals(original, replayed);

        SourceRecord legacy = parser.parse(legacyEdgeCaseLine(uuid(9)), NOW);
        SourceRecord legacyReplayed = parser.parse(legacy.toSourceLine(), NOW.plusSeconds(60));
        assertTrue("an inferred event time must stay inferred on replay", legacyReplayed.eventTimeInferred());
    }
}
