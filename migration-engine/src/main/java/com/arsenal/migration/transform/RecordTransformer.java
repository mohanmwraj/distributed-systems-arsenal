package com.arsenal.migration.transform;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.UUID;

import com.arsenal.migration.common.Hashing;
import com.arsenal.migration.common.Json;
import com.arsenal.migration.model.InvalidRecordException;
import com.arsenal.migration.model.MigrationRecord;
import com.arsenal.migration.model.SourceRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Maps a {@link SourceRecord} (either Phase 1 kind) to the unified target model.
 *
 * <p>Steps, in order:
 * <ol>
 *   <li><b>Validate</b> against the producer's own contract (Phase 1's field limits). The
 *       pipeline does not trust producers, even internal ones.</li>
 *   <li><b>Normalize</b> text (NFC, whitespace) and labels (case).</li>
 *   <li><b>Map</b> kind-specific fields onto the shared columns: {@code category} is the topic
 *       or system, {@code title} is derived, {@code complexity} is a 1-4 score.</li>
 *   <li><b>Canonicalize</b> the content document (sorted keys) and hash it.</li>
 *   <li><b>Assign</b> the storage partition.</li>
 * </ol>
 *
 * <p>Deterministic by construction: no clocks, no randomness, no I/O. A retried bundle therefore
 * produces byte-identical output, which is what makes the idempotent sinks idempotent.
 *
 * <p>Not thread-safe (it holds a {@link MessageDigest}); create one per DoFn instance.
 */
public final class RecordTransformer {

    public static final String VALIDATION_FAILED = "VALIDATION_FAILED";

    static final List<String> DIFFICULTIES = List.of("easy", "medium", "hard", "staff");
    static final List<String> SEVERITIES = List.of("low", "medium", "high", "critical");
    static final int MAX_LIST_ITEMS = 10;
    static final int MAX_LIST_ITEM_CHARS = 1_000;

    private final int tablePartitions;
    private final MessageDigest sha256 = Hashing.newSha256();

    public RecordTransformer(int tablePartitions) {
        this.tablePartitions = tablePartitions;
    }

    public MigrationRecord transform(SourceRecord in) throws InvalidRecordException {
        Content content = switch (in.kind()) {
            case SourceRecord.KIND_EDGE_CASE -> edgeCase(in.body(), in.recordId());
            case SourceRecord.KIND_CRITIQUE -> critique(in.body(), in.recordId());
            default -> throw new InvalidRecordException(VALIDATION_FAILED, "Unsupported kind: " + in.kind(),
                    in.recordId());
        };
        String contentJson = canonicalJson(content.document());
        String contentHash = Hashing.hex(sha256.digest(contentJson.getBytes(StandardCharsets.UTF_8)));
        int shardId = Sharding.partitionFor(UUID.fromString(in.recordId()), tablePartitions);
        return new MigrationRecord(in.recordId(), shardId, in.kind(), content.category(), content.title(),
                content.difficulty(), content.severity(), content.complexity(), contentJson, contentHash,
                in.eventTimeMillis(), in.eventTimeInferred(), in.datasetId(), in.schemaVersion(), in.traceparent());
    }

    private static Content edgeCase(ObjectNode body, String id) throws InvalidRecordException {
        String topic = TextNormalizer.prose(requiredText(body, "topic", 200, id));
        String problem = TextNormalizer.prose(requiredText(body, "problem", 1_000, id));
        String edgeCase = TextNormalizer.prose(requiredText(body, "edgeCase", 500, id));
        String input = TextNormalizer.exact(requiredText(body, "input", 2_000, id));
        String expected = TextNormalizer.prose(requiredText(body, "expectedBehavior", 1_000, id));
        String commonBug = TextNormalizer.prose(requiredText(body, "commonBug", 1_000, id));
        String difficulty = label(body, "difficulty", DIFFICULTIES, id);
        String title = topic + ": " + edgeCase;

        SortedMap<String, Object> doc = new TreeMap<>();
        doc.put("category", topic);
        doc.put("commonBug", commonBug);
        doc.put("difficulty", difficulty);
        doc.put("edgeCase", edgeCase);
        doc.put("expectedBehavior", expected);
        doc.put("input", input);
        doc.put("kind", SourceRecord.KIND_EDGE_CASE);
        doc.put("problem", problem);
        doc.put("title", title);
        return new Content(topic, title, difficulty, null, rank(DIFFICULTIES, difficulty), doc);
    }

    private static Content critique(ObjectNode body, String id) throws InvalidRecordException {
        String system = TextNormalizer.prose(requiredText(body, "system", 200, id));
        String lens = TextNormalizer.prose(requiredText(body, "lens", 200, id));
        String design = TextNormalizer.prose(requiredText(body, "proposedDesign", 2_000, id));
        List<String> flaws = textList(body, "flaws", id);
        List<String> mitigations = textList(body, "mitigations", id);
        String severity = label(body, "severity", SEVERITIES, id);
        String difficulty = label(body, "difficulty", DIFFICULTIES, id);
        String title = system + ": " + lens;

        SortedMap<String, Object> doc = new TreeMap<>();
        doc.put("category", system);
        doc.put("difficulty", difficulty);
        doc.put("flaws", flaws);
        doc.put("kind", SourceRecord.KIND_CRITIQUE);
        doc.put("lens", lens);
        doc.put("mitigations", mitigations);
        doc.put("proposedDesign", design);
        doc.put("severity", severity);
        doc.put("title", title);
        double complexity = (rank(DIFFICULTIES, difficulty) + rank(SEVERITIES, severity)) / 2.0;
        return new Content(system, title, difficulty, severity, complexity, doc);
    }

    private static String requiredText(ObjectNode body, String field, int maxChars, String id)
            throws InvalidRecordException {
        JsonNode node = body.get(field);
        if (node == null || !node.isTextual() || node.textValue().isBlank()) {
            throw new InvalidRecordException(VALIDATION_FAILED, "'" + field + "' must be a non-blank string", id);
        }
        if (node.textValue().length() > maxChars) {
            throw new InvalidRecordException(VALIDATION_FAILED,
                    "'" + field + "' exceeds " + maxChars + " chars", id);
        }
        return node.textValue();
    }

    private static List<String> textList(ObjectNode body, String field, String id) throws InvalidRecordException {
        JsonNode node = body.get(field);
        if (node == null || !node.isArray() || node.isEmpty() || node.size() > MAX_LIST_ITEMS) {
            throw new InvalidRecordException(VALIDATION_FAILED,
                    "'" + field + "' must be an array of 1-" + MAX_LIST_ITEMS + " strings", id);
        }
        List<String> items = new ArrayList<>(node.size());
        for (JsonNode item : node) {
            if (!item.isTextual() || item.textValue().isBlank() || item.textValue().length() > MAX_LIST_ITEM_CHARS) {
                throw new InvalidRecordException(VALIDATION_FAILED,
                        "'" + field + "' items must be non-blank strings of at most " + MAX_LIST_ITEM_CHARS + " chars",
                        id);
            }
            items.add(TextNormalizer.prose(item.textValue()));
        }
        return items;
    }

    private static String label(ObjectNode body, String field, List<String> allowed, String id)
            throws InvalidRecordException {
        String value = TextNormalizer.label(requiredText(body, field, 50, id));
        if (!allowed.contains(value)) {
            throw new InvalidRecordException(VALIDATION_FAILED, "'" + field + "' must be one of " + allowed, id);
        }
        return value;
    }

    private static int rank(List<String> scale, String value) {
        return scale.indexOf(value) + 1;
    }

    private static String canonicalJson(SortedMap<String, Object> document) {
        try {
            return Json.MAPPER.writeValueAsString(document);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Serializing a map of strings cannot fail", e);
        }
    }

    private record Content(String category, String title, String difficulty, String severity, double complexity,
            SortedMap<String, Object> document) {
    }
}
