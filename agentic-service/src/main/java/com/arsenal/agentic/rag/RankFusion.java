package com.arsenal.agentic.rag;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Pure, stateless ranking functions (trivially thread-safe and unit-testable).
 */
public final class RankFusion {

    private static final Pattern WORD = Pattern.compile("[\\p{L}\\p{N}]{3,}");

    private RankFusion() {
    }

    /**
     * Reciprocal Rank Fusion: {@code score(d) = sum over lists of 1 / (k + rank(d))}.
     *
     * <p>RRF uses ranks, not raw scores, so it fuses lists whose scores are not comparable (for
     * example different query phrasings, or vector plus keyword search) without calibration.
     * {@code k} (commonly 60) damps the dominance of the very top ranks. Ties break by id so the
     * output is deterministic, which keeps prompts byte-stable and cacheable.
     */
    public static List<RetrievedChunk> reciprocalRankFusion(List<List<RetrievedChunk>> rankings, int k) {
        Map<String, Double> fused = new HashMap<>();
        Map<String, RetrievedChunk> representative = new HashMap<>();
        for (List<RetrievedChunk> ranking : rankings) {
            Set<String> seenInThisList = new HashSet<>();
            int rank = 0;
            for (RetrievedChunk chunk : ranking) {
                if (!seenInThisList.add(chunk.id())) {
                    continue; // one list gets one vote per document
                }
                rank++;
                fused.merge(chunk.id(), 1.0d / (k + rank), Double::sum);
                representative.merge(chunk.id(), chunk, (a, b) -> a.similarity() >= b.similarity() ? a : b);
            }
        }
        return fused.entrySet().stream()
                .sorted(Map.Entry.<String, Double>comparingByValue(Comparator.reverseOrder())
                        .thenComparing(Map.Entry.comparingByKey()))
                .map(e -> representative.get(e.getKey()).withScore(e.getValue()))
                .toList();
    }

    /**
     * Maximal Marginal Relevance: greedily pick the candidate maximizing
     * {@code lambda * relevance - (1 - lambda) * maxSimilarityToAlreadyPicked}.
     *
     * <p>Without it, the top-k is often five near-identical chunks from one document, which
     * wastes context budget on redundancy. Similarity here is Jaccard over word sets, a cheap
     * lexical proxy that avoids re-fetching embeddings from the store. O(limit^2 * n), fine for
     * the n under 100 candidates we fuse.
     */
    public static List<RetrievedChunk> maximalMarginalRelevance(List<RetrievedChunk> candidates, int limit,
            double lambda) {
        if (limit <= 0 || candidates.isEmpty()) {
            return List.of();
        }
        if (candidates.size() == 1) {
            return List.copyOf(candidates);
        }
        double max = candidates.stream().mapToDouble(RetrievedChunk::score).max().orElse(1d);
        double min = candidates.stream().mapToDouble(RetrievedChunk::score).min().orElse(0d);
        double range = max - min;

        List<Set<String>> words = candidates.stream().map(c -> words(c.text())).toList();
        List<Integer> remaining = new ArrayList<>();
        for (int i = 0; i < candidates.size(); i++) {
            remaining.add(i);
        }
        List<Integer> selected = new ArrayList<>();
        while (selected.size() < limit && !remaining.isEmpty()) {
            int best = -1;
            double bestScore = Double.NEGATIVE_INFINITY;
            for (int i : remaining) {
                double relevance = range == 0 ? 1d : (candidates.get(i).score() - min) / range;
                double redundancy = 0d;
                for (int s : selected) {
                    redundancy = Math.max(redundancy, jaccard(words.get(i), words.get(s)));
                }
                double mmr = lambda * relevance - (1 - lambda) * redundancy;
                if (mmr > bestScore) {
                    bestScore = mmr;
                    best = i;
                }
            }
            selected.add(best);
            remaining.remove(Integer.valueOf(best));
        }
        return selected.stream().map(candidates::get).toList();
    }

    static double jaccard(Set<String> a, Set<String> b) {
        if (a.isEmpty() && b.isEmpty()) {
            return 1d;
        }
        int intersection = 0;
        Set<String> smaller = a.size() <= b.size() ? a : b;
        Set<String> larger = smaller == a ? b : a;
        for (String w : smaller) {
            if (larger.contains(w)) {
                intersection++;
            }
        }
        return intersection / (double) (a.size() + b.size() - intersection);
    }

    private static Set<String> words(String text) {
        Set<String> out = new HashSet<>();
        Matcher m = WORD.matcher(text.toLowerCase(Locale.ROOT));
        while (m.find()) {
            out.add(m.group());
        }
        return out;
    }
}
