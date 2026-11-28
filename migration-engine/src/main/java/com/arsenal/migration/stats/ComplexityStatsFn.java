package com.arsenal.migration.stats;

import java.util.Iterator;

import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CoderRegistry;
import org.apache.beam.sdk.transforms.Combine;

/**
 * Count, sum, min and max of record complexity.
 *
 * <p>Associative and commutative, so Beam can apply <em>combiner lifting</em>: each worker
 * pre-aggregates its own elements before the shuffle, and only one small accumulator per key
 * per bundle crosses the network. This is the main defence against hot keys. A
 * {@code GroupByKey} followed by a manual sum would ship every element of the hottest key to
 * one worker.
 *
 * <p>Exactness: complexity scores are multiples of 0.5, which are exact in binary floating point,
 * so sums are exact (below 2^53) and the order in which partial accumulators merge, which
 * varies between runs and retries, cannot change the result.
 */
public final class ComplexityStatsFn extends Combine.CombineFn<Double, StatsAccumulator, StatsSummary> {

    @Override
    public StatsAccumulator createAccumulator() {
        return new StatsAccumulator();
    }

    @Override
    public StatsAccumulator addInput(StatsAccumulator accumulator, Double input) {
        accumulator.add(input);
        return accumulator;
    }

    /** Merges into the first accumulator, which the CombineFn contract explicitly permits. */
    @Override
    public StatsAccumulator mergeAccumulators(Iterable<StatsAccumulator> accumulators) {
        Iterator<StatsAccumulator> it = accumulators.iterator();
        if (!it.hasNext()) {
            return createAccumulator();
        }
        StatsAccumulator merged = it.next();
        while (it.hasNext()) {
            merged.merge(it.next());
        }
        return merged;
    }

    @Override
    public StatsSummary extractOutput(StatsAccumulator accumulator) {
        return accumulator.toSummary();
    }

    @Override
    public Coder<StatsAccumulator> getAccumulatorCoder(CoderRegistry registry, Coder<Double> inputCoder) {
        return StatsAccumulator.CODER;
    }

    @Override
    public Coder<StatsSummary> getDefaultOutputCoder(CoderRegistry registry, Coder<Double> inputCoder) {
        return StatsSummary.CODER;
    }
}
