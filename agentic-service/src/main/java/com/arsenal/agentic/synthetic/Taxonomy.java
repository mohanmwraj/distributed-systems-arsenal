package com.arsenal.agentic.synthetic;

import java.math.BigInteger;
import java.util.List;

import com.arsenal.agentic.synthetic.GenerationSpec.DatasetKind;

/**
 * Stratified sampling plan.
 *
 * <p><b>The concurrency problem this solves.</b> Ask a model for "an algorithm edge case" from
 * 200 parallel workers and you get 200 variations of the same three famous bugs: every worker
 * samples the mode of the distribution. Instead, the space is a grid
 * (topic x facet x difficulty), and batch {@code i} is assigned cell
 * {@code (seed + i * stride) mod cells}, with {@code stride} coprime to the cell count. Such a
 * walk visits every cell exactly once per cycle, consecutive batches land far apart, and the
 * assignment is a pure function of {@code (seed, i)}, so it needs no coordination between
 * threads.
 */
public final class Taxonomy {

    public record Stratum(String topic, String facet, String difficulty) {
    }

    static final List<String> ALGORITHM_TOPICS = List.of(
            "binary search", "two pointers", "sliding window", "BFS on a grid", "Dijkstra shortest path",
            "union-find", "0/1 knapsack DP", "interval merging", "topological sort", "LRU cache",
            "trie prefix search", "top-k with a heap", "string to integer parsing", "bit manipulation",
            "matrix rotation", "reservoir sampling");

    static final List<String> EDGE_FACETS = List.of(
            "empty input", "single element", "all elements equal", "already sorted", "reverse sorted",
            "integer overflow boundary", "negative numbers", "duplicates at the boundaries", "cycle in graph",
            "disconnected components", "maximum input size", "unicode and multi-byte characters",
            "off-by-one at range end", "zero or negative capacity");

    static final List<String> DESIGN_SYSTEMS = List.of(
            "URL shortener", "distributed rate limiter", "news feed fan-out", "chat messaging", "payments ledger",
            "distributed cache", "job scheduler", "search autocomplete", "metrics ingestion pipeline",
            "inventory reservation", "ride matching", "notification service");

    static final List<String> DESIGN_LENSES = List.of(
            "consistency model", "hot partitions", "idempotency and retries", "backpressure",
            "multi-region failover", "cache invalidation", "observability gaps", "security boundaries",
            "cost at scale", "data retention and privacy", "schema evolution", "thundering herd");

    static final List<String> DIFFICULTIES = List.of("easy", "medium", "hard", "staff");

    private static final long ALGORITHM_CELLS = (long) ALGORITHM_TOPICS.size() * EDGE_FACETS.size() * DIFFICULTIES.size();
    private static final long DESIGN_CELLS = (long) DESIGN_SYSTEMS.size() * DESIGN_LENSES.size() * DIFFICULTIES.size();
    private static final long ALGORITHM_STRIDE = coprimeStride(ALGORITHM_CELLS);
    private static final long DESIGN_STRIDE = coprimeStride(DESIGN_CELLS);

    private Taxonomy() {
    }

    public static Stratum stratum(DatasetKind kind, long seed, int batchIndex) {
        boolean algorithms = kind == DatasetKind.ALGORITHM_EDGE_CASES;
        List<String> topics = algorithms ? ALGORITHM_TOPICS : DESIGN_SYSTEMS;
        List<String> facets = algorithms ? EDGE_FACETS : DESIGN_LENSES;
        long cells = algorithms ? ALGORITHM_CELLS : DESIGN_CELLS;
        long stride = algorithms ? ALGORITHM_STRIDE : DESIGN_STRIDE;

        long cell = Math.floorMod(seed + (long) batchIndex * stride, cells);
        int topic = (int) (cell % topics.size());
        long rest = cell / topics.size();
        int facet = (int) (rest % facets.size());
        int difficulty = (int) ((rest / facets.size()) % DIFFICULTIES.size());
        return new Stratum(topics.get(topic), facets.get(facet), DIFFICULTIES.get(difficulty));
    }

    static long cellCount(DatasetKind kind) {
        return kind == DatasetKind.ALGORITHM_EDGE_CASES ? ALGORITHM_CELLS : DESIGN_CELLS;
    }

    /** Smallest stride >= cells * 0.618 (golden ratio) that is coprime to cells. */
    static long coprimeStride(long cells) {
        long stride = Math.max(1, (long) (cells * 0.6180339887));
        while (BigInteger.valueOf(stride).gcd(BigInteger.valueOf(cells)).longValue() != 1) {
            stride++;
        }
        return stride;
    }
}
