package com.arsenal.migration.stats;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.VarLongCoder;

/**
 * Mutable combine accumulator.
 *
 * <p>Mutable on purpose: Beam's CombineFn contract lets {@code addInput} mutate and return the
 * accumulator, and combiner lifting calls it once per element before the shuffle. An immutable
 * accumulator would allocate one object per element: billions of short-lived objects and
 * avoidable GC pressure on every worker. It never escapes the CombineFn; the output type
 * ({@link StatsSummary}) is immutable.
 */
public final class StatsAccumulator {

    public static final Coder<StatsAccumulator> CODER = new StatsAccumulatorCoder();

    long count;
    double sum;
    double min = Double.POSITIVE_INFINITY;
    double max = Double.NEGATIVE_INFINITY;

    void add(double value) {
        count++;
        sum += value;
        min = Math.min(min, value);
        max = Math.max(max, value);
    }

    void merge(StatsAccumulator other) {
        count += other.count;
        sum += other.sum;
        min = Math.min(min, other.min);
        max = Math.max(max, other.max);
    }

    StatsSummary toSummary() {
        return count == 0 ? new StatsSummary(0, 0.0, 0.0, 0.0) : new StatsSummary(count, sum, min, max);
    }

    static final class StatsAccumulatorCoder extends CustomCoder<StatsAccumulator> {

        private static final Coder<Long> LONG = VarLongCoder.of();
        private static final Coder<Double> DOUBLE = DoubleCoder.of();

        @Override
        public void encode(StatsAccumulator value, OutputStream out) throws IOException {
            LONG.encode(value.count, out);
            DOUBLE.encode(value.sum, out);
            DOUBLE.encode(value.min, out);
            DOUBLE.encode(value.max, out);
        }

        @Override
        public StatsAccumulator decode(InputStream in) throws IOException {
            StatsAccumulator acc = new StatsAccumulator();
            acc.count = LONG.decode(in);
            acc.sum = DOUBLE.decode(in);
            acc.min = DOUBLE.decode(in);
            acc.max = DOUBLE.decode(in);
            return acc;
        }
    }
}
