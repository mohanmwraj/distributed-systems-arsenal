package com.arsenal.agentic.rag;

/** A source the model actually cited (by marker, e.g. {@code S2}) in its answer. */
public record Citation(String marker, String source, int chunkIndex, double score) {
}
