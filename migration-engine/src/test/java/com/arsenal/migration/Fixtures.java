package com.arsenal.migration;

import java.util.function.Consumer;

import com.arsenal.migration.common.Json;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Dataset lines in exactly the shape Phase 1's JsonlDatasetSink writes. */
public final class Fixtures {

    public static final String DATASET_ID = "5f1d7c9e-2b2a-4c1e-9d8e-1a2b3c4d5e6f";

    private Fixtures() {
    }

    public static String uuid(int n) {
        return String.format("00000000-0000-4000-8000-%012d", n);
    }

    /** Schema v1 algorithm edge case. */
    public static String edgeCaseLine(String id, String generatedAt) {
        ObjectNode line = envelope(id, generatedAt, "algorithm_edge_case");
        line.put("topic", "binary search");
        line.put("problem", "Find the first index of a target in a sorted array.");
        line.put("edgeCase", "empty input");
        line.put("input", "[]");
        line.put("expectedBehavior", "Return -1 without reading any element.");
        line.put("commonBug", "Reading arr[0] before checking the length.");
        line.put("difficulty", "medium");
        return write(line);
    }

    /** Schema v1 system design critique. */
    public static String critiqueLine(String id, String generatedAt) {
        ObjectNode line = envelope(id, generatedAt, "system_design_critique");
        line.put("system", "URL shortener");
        line.put("lens", "hot partitions");
        line.put("proposedDesign", "Shard the mapping table by the first character of the short code.");
        line.putArray("flaws").add("Popular prefixes concentrate traffic on one shard.");
        line.putArray("mitigations").add("Shard by a hash of the full code.");
        line.put("severity", "critical");
        line.put("difficulty", "staff");
        return write(line);
    }

    /** Schema v0: written before Phase 1 added the envelope (no schemaVersion, no generatedAt). */
    public static String legacyEdgeCaseLine(String id) {
        return edit(edgeCaseLine(id, "2026-01-01T00:00:00Z"), line -> {
            line.remove("schemaVersion");
            line.remove("datasetId");
            line.remove("generatedAt");
        });
    }

    public static String edit(String line, Consumer<ObjectNode> change) {
        try {
            ObjectNode node = (ObjectNode) Json.MAPPER.readTree(line);
            change.accept(node);
            return write(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static ObjectNode envelope(String id, String generatedAt, String kind) {
        ObjectNode line = Json.MAPPER.createObjectNode();
        line.put("schemaVersion", 1);
        line.put("datasetId", DATASET_ID);
        line.put("generatedAt", generatedAt);
        line.put("kind", kind);
        line.put("id", id);
        return line;
    }

    private static String write(ObjectNode node) {
        try {
            return Json.MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }
}
