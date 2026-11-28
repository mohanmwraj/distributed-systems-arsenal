package com.arsenal.agentic.rag;

import java.util.Map;

import org.springframework.ai.document.Document;

/**
 * One retrieved passage. {@code similarity} is the raw vector score from the store;
 * {@code score} is whatever the current pipeline stage ranks by (RRF after fusion).
 */
public record RetrievedChunk(String id, String text, String source, int chunkIndex, double similarity, double score) {

    public static RetrievedChunk fromDocument(Document document) {
        Map<String, Object> metadata = document.getMetadata();
        double similarity = document.getScore() == null ? 0d : document.getScore();
        return new RetrievedChunk(
                document.getId(),
                document.getText() == null ? "" : document.getText(),
                String.valueOf(metadata.getOrDefault("source", "unknown")),
                metadata.get("chunk_index") instanceof Number n ? n.intValue() : 0,
                similarity,
                similarity);
    }

    public RetrievedChunk withScore(double newScore) {
        return new RetrievedChunk(id, text, source, chunkIndex, similarity, newScore);
    }

    public RetrievedChunk withText(String newText) {
        return new RetrievedChunk(id, newText, source, chunkIndex, similarity, score);
    }
}
