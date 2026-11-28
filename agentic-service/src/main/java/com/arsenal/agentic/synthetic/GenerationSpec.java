package com.arsenal.agentic.synthetic;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

/**
 * What to generate. {@code seed} makes the stratified sampling plan (and, in ALGORITHMIC mode,
 * the full content) reproducible, which matters when a dataset backs an eval.
 */
public record GenerationSpec(
        @NotNull DatasetKind kind,
        @NotNull SourceMode mode,
        @Min(1) @Max(1_000_000) int totalRecords,
        @Min(1) @Max(100) Integer recordsPerBatch,
        @Size(max = 200) String topicHint,
        Long seed) {

    public enum DatasetKind {
        ALGORITHM_EDGE_CASES,
        SYSTEM_DESIGN_CRITIQUES
    }

    public enum SourceMode {
        /** Claude writes each batch (structured output). Rate limited and bulkheaded. */
        LLM,
        /** Deterministic combinatorial generator: no network, ideal for load tests and CI. */
        ALGORITHMIC
    }

    public int batchSizeOr(int defaultSize) {
        return recordsPerBatch == null ? defaultSize : recordsPerBatch;
    }

    public long seedOrDefault() {
        return seed == null ? 42L : seed;
    }
}
