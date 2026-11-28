package com.arsenal.agentic.rag;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.springframework.ai.document.Document;
import org.springframework.ai.embedding.Embedding;
import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.ai.embedding.EmbeddingRequest;
import org.springframework.ai.embedding.EmbeddingResponse;

/**
 * Deterministic, offline embedding model (feature hashing over unigrams and bigrams).
 *
 * <p>For local development and CI only: it lets the full ingest/retrieve/pack pipeline run with
 * no cloud credentials. Retrieval quality is lexical, not semantic. Production uses Vertex AI
 * {@code text-embedding-005} with the same 768 dimensions, so the pgvector schema does not
 * change between environments.
 */
public final class HashingEmbeddingModel implements EmbeddingModel {

    private static final Pattern TOKEN = Pattern.compile("[\\p{L}\\p{N}]+");

    private final int dimensions;

    public HashingEmbeddingModel(int dimensions) {
        if (dimensions < 8) {
            throw new IllegalArgumentException("dimensions must be >= 8");
        }
        this.dimensions = dimensions;
    }

    @Override
    public EmbeddingResponse call(EmbeddingRequest request) {
        List<String> inputs = request.getInstructions();
        List<Embedding> embeddings = new ArrayList<>(inputs.size());
        for (int i = 0; i < inputs.size(); i++) {
            embeddings.add(new Embedding(embed(inputs.get(i)), i));
        }
        return new EmbeddingResponse(embeddings);
    }

    @Override
    public float[] embed(Document document) {
        return embed(document.getText() == null ? "" : document.getText());
    }

    @Override
    public float[] embed(String text) {
        float[] vector = new float[dimensions];
        Matcher matcher = TOKEN.matcher(text.toLowerCase(Locale.ROOT));
        String previous = null;
        while (matcher.find()) {
            String token = matcher.group();
            accumulate(vector, token, 1.0f);
            if (previous != null) {
                accumulate(vector, previous + ' ' + token, 0.5f);
            }
            previous = token;
        }
        return normalize(vector);
    }

    @Override
    public int dimensions() {
        return dimensions;
    }

    private void accumulate(float[] vector, String feature, float weight) {
        int hash = mix(feature.hashCode());
        int index = Math.floorMod(hash, dimensions);
        // A second hash bit picks the sign, so collisions cancel out instead of piling up.
        vector[index] += ((hash >>> 16) & 1) == 0 ? weight : -weight;
    }

    private static int mix(int h) {
        h ^= h >>> 16;
        h *= 0x85ebca6b;
        h ^= h >>> 13;
        h *= 0xc2b2ae35;
        return h ^ (h >>> 16);
    }

    private static float[] normalize(float[] vector) {
        double sum = 0;
        for (float v : vector) {
            sum += v * v;
        }
        if (sum == 0) {
            vector[0] = 1f; // cosine distance is undefined for the zero vector
            return vector;
        }
        float norm = (float) Math.sqrt(sum);
        for (int i = 0; i < vector.length; i++) {
            vector[i] /= norm;
        }
        return vector;
    }
}
