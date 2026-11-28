package com.arsenal.agentic.synthetic;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.arsenal.agentic.synthetic.GenerationSpec.DatasetKind;
import com.arsenal.agentic.synthetic.GenerationSpec.SourceMode;

import org.springframework.stereotype.Component;

/**
 * Deterministic, combinatorial generator: no network, no tokens, reproducible for a seed.
 *
 * <p>Two jobs: (1) load-test the pipeline (bulkheads, single-writer sink, dedupe, GCS streaming)
 * at full speed without paying for tokens, and (2) produce skeleton rows that an LLM pass can
 * enrich later. {@link SplittableRandom} is seeded per batch, so batches are independent and
 * need no shared random state across threads ({@code java.util.Random} is thread-safe only
 * through contention on a single atomic seed).
 */
@Component
class AlgorithmicRecordSource implements RecordSource {

    private static final Map<String, String> EXPECTED = Map.ofEntries(
            Map.entry("empty input", "Return the documented empty result (for example -1, 0 or an empty list) without throwing."),
            Map.entry("single element", "Treat the lone element as both the first and the last position."),
            Map.entry("all elements equal", "Terminate and return a valid answer although no element is strictly larger or smaller."),
            Map.entry("already sorted", "Return the correct result without degrading to worst-case time."),
            Map.entry("reverse sorted", "Return the correct result; pivot and pointer choices must not go quadratic."),
            Map.entry("integer overflow boundary", "Compute every intermediate value without overflowing 32-bit integers."),
            Map.entry("negative numbers", "Handle negative values correctly in comparisons, sums and modulo arithmetic."),
            Map.entry("duplicates at the boundaries", "Return the first or last occurrence exactly as the contract specifies."),
            Map.entry("cycle in graph", "Detect the cycle and terminate instead of looping forever."),
            Map.entry("disconnected components", "Visit or report every component, not only the one containing the start node."),
            Map.entry("maximum input size", "Finish within limits using the intended complexity and bounded memory."),
            Map.entry("unicode and multi-byte characters", "Operate on code points or grapheme clusters, not UTF-16 units or bytes."),
            Map.entry("off-by-one at range end", "Treat the range end exactly as specified (inclusive versus exclusive)."),
            Map.entry("zero or negative capacity", "Reject or handle the degenerate capacity explicitly."));

    private static final Map<String, String> BUGS = Map.ofEntries(
            Map.entry("empty input", "Reads element 0 before checking the length and throws an index exception."),
            Map.entry("single element", "Loop condition lo < hi skips the only candidate."),
            Map.entry("all elements equal", "A strict comparison never advances a pointer, causing an infinite loop."),
            Map.entry("already sorted", "A first-element pivot degrades to O(n^2) on sorted input."),
            Map.entry("reverse sorted", "Assumes ascending order when updating the search boundary."),
            Map.entry("integer overflow boundary", "Computes (lo + hi) / 2 or a running sum in int and overflows."),
            Map.entry("negative numbers", "Uses % for wrap-around and produces negative indices in Java."),
            Map.entry("duplicates at the boundaries", "Returns any matching index instead of the first or last one."),
            Map.entry("cycle in graph", "Recursion without a visited set never terminates."),
            Map.entry("disconnected components", "Starts traversal from node 0 only and misses other components."),
            Map.entry("maximum input size", "Recursive DFS overflows the stack, or the solution allocates O(n^2) memory."),
            Map.entry("unicode and multi-byte characters", "Uses String.length() and charAt(), splitting surrogate pairs."),
            Map.entry("off-by-one at range end", "Uses <= where < was required and reads one past the end."),
            Map.entry("zero or negative capacity", "Divides by the capacity or allocates an array of negative size."));

    private static final List<String> ARCHITECTURES = List.of(
            "uses a single primary PostgreSQL instance with a cache-aside Redis layer",
            "shards data by user ID across 16 nodes and replicates asynchronously to a second region",
            "funnels every write through one Kafka topic consumed by stateless workers",
            "keeps hot state in an in-memory map on each node behind a round-robin load balancer",
            "stores everything in one wide-column table keyed by date");

    private static final Map<String, List<String[]>> LENS_FINDINGS = Map.ofEntries(
            Map.entry("consistency model", List.of(
                    new String[] {"Reads from async replicas can return stale balances after a write.", "Route read-your-writes traffic to the primary or use session consistency tokens."},
                    new String[] {"No conflict resolution for concurrent cross-region writes.", "Pick single-writer-per-key ownership or CRDT/last-writer-wins with explicit semantics."})),
            Map.entry("hot partitions", List.of(
                    new String[] {"A celebrity key concentrates writes on one shard.", "Add key salting or a write-combining layer for hot keys."},
                    new String[] {"Date-based keys send all of today's traffic to one partition.", "Prefix keys with a hash bucket before the timestamp."})),
            Map.entry("idempotency and retries", List.of(
                    new String[] {"Client retries create duplicate side effects.", "Require idempotency keys and store request fingerprints with results."},
                    new String[] {"Retries without jitter synchronize into retry storms.", "Use capped exponential backoff with full jitter and retry budgets."})),
            Map.entry("backpressure", List.of(
                    new String[] {"Unbounded in-memory queues grow until the process OOMs.", "Bound queues and shed load with 429 plus Retry-After."},
                    new String[] {"Producers outpace consumers with no feedback signal.", "Propagate backpressure via bounded buffers or consumer-driven pull."})),
            Map.entry("multi-region failover", List.of(
                    new String[] {"Failover is manual and untested.", "Automate failover and rehearse it with regular game days."},
                    new String[] {"Asynchronous replication loses acknowledged writes on failover.", "State the RPO explicitly or use synchronous quorum writes for critical data."})),
            Map.entry("cache invalidation", List.of(
                    new String[] {"Writes update the DB then the cache, racing with concurrent reads.", "Delete-on-write with versioned keys, or write through a change stream."},
                    new String[] {"Identical TTLs expire together and stampede the origin.", "Add TTL jitter and request coalescing (single-flight)."})),
            Map.entry("observability gaps", List.of(
                    new String[] {"No per-dependency latency metrics, so the slow hop cannot be found.", "Emit RED metrics per dependency and propagate trace context."},
                    new String[] {"Logs lack request IDs, so incidents cannot be reconstructed.", "Attach a correlation ID at the edge and log it everywhere."})),
            Map.entry("security boundaries", List.of(
                    new String[] {"Internal services trust any caller on the VPC.", "Use mTLS or workload identity with per-service authorization."},
                    new String[] {"Secrets are baked into container images.", "Load secrets at runtime from a secret manager with rotation."})),
            Map.entry("cost at scale", List.of(
                    new String[] {"Every read hits the primary database at peak.", "Serve reads from cache or replicas and set cache-hit SLOs."},
                    new String[] {"Cross-region replication of cold data dominates egress cost.", "Tier cold data and replicate only what the RPO requires."})),
            Map.entry("data retention and privacy", List.of(
                    new String[] {"Personal data is kept forever with no deletion path.", "Define retention per field and implement verifiable deletion."},
                    new String[] {"PII is copied into logs and analytics.", "Tokenize or redact PII before it leaves the service boundary."})),
            Map.entry("schema evolution", List.of(
                    new String[] {"A column rename breaks old consumers mid-deploy.", "Use expand-and-contract migrations across multiple releases."},
                    new String[] {"Events have no schema version.", "Version event schemas and enforce compatibility in a registry."})),
            Map.entry("thundering herd", List.of(
                    new String[] {"All clients reconnect at once after an outage.", "Randomize reconnect delays and admit clients gradually."},
                    new String[] {"Cache warm-up after deploy floods the database.", "Pre-warm caches and coalesce concurrent misses for the same key."})));

    private static final Map<String, String> SEVERITY_BY_DIFFICULTY =
            Map.of("easy", "low", "medium", "medium", "hard", "high", "staff", "critical");

    @Override
    public SourceMode mode() {
        return SourceMode.ALGORITHMIC;
    }

    @Override
    public List<SyntheticRecord> generate(BatchPlan plan) {
        SplittableRandom random = new SplittableRandom(plan.seed() * 1_000_003L + plan.batchIndex());
        List<SyntheticRecord> rows = new ArrayList<>(plan.size());
        for (int i = 0; i < plan.size(); i++) {
            rows.add(plan.kind() == DatasetKind.ALGORITHM_EDGE_CASES ? edgeCase(plan, random) : critique(plan, random));
        }
        return rows;
    }

    private static SyntheticRecord edgeCase(BatchPlan plan, SplittableRandom random) {
        Taxonomy.Stratum s = plan.stratum();
        return new SyntheticRecord.AlgorithmEdgeCase(
                null,
                s.topic(),
                "Apply " + s.topic() + " to the input and return the result the problem contract specifies.",
                s.facet(),
                input(s.facet(), random),
                EXPECTED.get(s.facet()),
                BUGS.get(s.facet()),
                s.difficulty());
    }

    private static SyntheticRecord critique(BatchPlan plan, SplittableRandom random) {
        Taxonomy.Stratum s = plan.stratum();
        List<String[]> findings = LENS_FINDINGS.get(s.facet());
        int rps = (1 + random.nextInt(50)) * 10;
        String design = "A " + s.topic() + " that " + ARCHITECTURES.get(random.nextInt(ARCHITECTURES.size()))
                + ", sized for " + rps + "k requests per second.";
        return new SyntheticRecord.DesignCritique(
                null,
                s.topic(),
                s.facet(),
                design,
                findings.stream().map(f -> f[0]).toList(),
                findings.stream().map(f -> f[1]).toList(),
                SEVERITY_BY_DIFFICULTY.get(s.difficulty()),
                s.difficulty());
    }

    private static String input(String facet, SplittableRandom r) {
        int n = 2 + r.nextInt(10);
        return switch (facet) {
            case "empty input" -> "[]";
            case "single element" -> "[" + r.nextInt(-1000, 1000) + "]";
            case "all elements equal" -> array(IntStream.generate(constant(r.nextInt(-50, 50))).limit(n).toArray());
            case "already sorted" -> array(r.ints(n, -100, 100).sorted().toArray());
            case "reverse sorted" -> array(reverse(r.ints(n, -100, 100).sorted().toArray()));
            case "integer overflow boundary" -> "[" + Integer.MAX_VALUE + ", " + (1 + r.nextInt(100)) + ", " + Integer.MIN_VALUE + "]";
            case "negative numbers" -> array(r.ints(n, -1000, 0).toArray());
            case "duplicates at the boundaries" -> {
                int a = r.nextInt(-10, 0);
                int b = r.nextInt(1, 10);
                yield "[" + a + ", " + a + ", " + r.nextInt(-5, 5) + ", " + b + ", " + b + "]";
            }
            case "cycle in graph" -> "n=" + n + ", edges=[(0,1), (1,2), (2," + r.nextInt(0, 2) + ")]";
            case "disconnected components" -> "n=" + (n + 2) + ", edges=[(0,1), (" + (n - 1) + "," + n + ")]";
            case "maximum input size" -> "n=" + (100_000 + r.nextInt(900_000)) + ", values up to 1e9";
            case "unicode and multi-byte characters" ->
                    "\"" + List.of("naïve café", "日本語テキスト", "emoji 👍🏽 test", "family 👨‍👩‍👧 emoji").get(r.nextInt(4)) + "\"";
            case "off-by-one at range end" -> "range=[0, " + n + "), query index " + n;
            case "zero or negative capacity" -> "capacity=" + (r.nextBoolean() ? 0 : -r.nextInt(1, 10));
            default -> array(r.ints(n, -100, 100).toArray());
        };
    }

    private static java.util.function.IntSupplier constant(int value) {
        return () -> value;
    }

    private static int[] reverse(int[] values) {
        for (int i = 0, j = values.length - 1; i < j; i++, j--) {
            int t = values[i];
            values[i] = values[j];
            values[j] = t;
        }
        return values;
    }

    private static String array(int[] values) {
        return Arrays.stream(values).mapToObj(Integer::toString).collect(Collectors.joining(", ", "[", "]"));
    }
}
