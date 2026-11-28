package com.arsenal.agentic.rag;

import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

class RankFusionTest {

    @Test
    void reciprocalRankFusionRewardsConsensusAndBreaksTiesDeterministically() {
        List<RetrievedChunk> first = List.of(chunk("a", 0.9), chunk("b", 0.8), chunk("c", 0.7));
        List<RetrievedChunk> second = List.of(chunk("b", 0.95), chunk("a", 0.85), chunk("d", 0.6));

        List<RetrievedChunk> fused = RankFusion.reciprocalRankFusion(List.of(first, second), 60);

        assertThat(fused).extracting(RetrievedChunk::id).containsExactly("a", "b", "c", "d");
        assertThat(fused.get(0).score()).isCloseTo(1.0 / 61 + 1.0 / 62, within(1e-12));
        assertThat(fused.get(2).score()).isCloseTo(1.0 / 63, within(1e-12));
        // The representative chunk keeps the best raw similarity seen for that id.
        assertThat(fused.get(1).similarity()).isEqualTo(0.95);
    }

    @Test
    void aListCannotVoteTwiceForTheSameDocument() {
        List<RetrievedChunk> withDuplicate = List.of(chunk("a", 0.9), chunk("a", 0.9), chunk("b", 0.8));

        List<RetrievedChunk> fused = RankFusion.reciprocalRankFusion(List.of(withDuplicate), 60);

        assertThat(fused).extracting(RetrievedChunk::id).containsExactly("a", "b");
        assertThat(fused.get(1).score()).isCloseTo(1.0 / 62, within(1e-12));
    }

    @Test
    void maximalMarginalRelevanceSkipsNearDuplicates() {
        RetrievedChunk original = new RetrievedChunk("a", "connection pool exhaustion caused elevated latency", "x", 0, 1.0, 1.0);
        RetrievedChunk copy = new RetrievedChunk("a2", "connection pool exhaustion caused elevated latency", "x", 1, 0.95, 0.95);
        RetrievedChunk different = new RetrievedChunk("b", "retry storms without jitter amplified the outage", "y", 0, 0.6, 0.6);

        List<RetrievedChunk> picked = RankFusion.maximalMarginalRelevance(List.of(original, copy, different), 2, 0.5);

        assertThat(picked).extracting(RetrievedChunk::id).containsExactly("a", "b");
    }

    @Test
    void maximalMarginalRelevanceWithLambdaOneIsPureRelevance() {
        RetrievedChunk original = new RetrievedChunk("a", "same words here", "x", 0, 1.0, 1.0);
        RetrievedChunk copy = new RetrievedChunk("a2", "same words here", "x", 1, 0.95, 0.95);
        RetrievedChunk different = new RetrievedChunk("b", "other text entirely", "y", 0, 0.6, 0.6);

        List<RetrievedChunk> picked = RankFusion.maximalMarginalRelevance(List.of(original, copy, different), 2, 1.0);

        assertThat(picked).extracting(RetrievedChunk::id).containsExactly("a", "a2");
    }

    private static RetrievedChunk chunk(String id, double similarity) {
        return new RetrievedChunk(id, "text for " + id, "docs/" + id + ".md", 0, similarity, similarity);
    }
}
