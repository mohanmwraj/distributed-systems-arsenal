package com.arsenal.migration.stats;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.VarLongCoder;

/** Immutable combine output: count and complexity statistics for one key in one window pane. */
public record StatsSummary(long count, double complexitySum, double complexityMin, double complexityMax) {

    public static final Coder<StatsSummary> CODER = new StatsSummaryCoder();

    static final class StatsSummaryCoder extends CustomCoder<StatsSummary> {

        private static final Coder<Long> LONG = VarLongCoder.of();
        private static final Coder<Double> DOUBLE = DoubleCoder.of();

        @Override
        public void encode(StatsSummary value, OutputStream out) throws IOException {
            LONG.encode(value.count(), out);
            DOUBLE.encode(value.complexitySum(), out);
            DOUBLE.encode(value.complexityMin(), out);
            DOUBLE.encode(value.complexityMax(), out);
        }

        @Override
        public StatsSummary decode(InputStream in) throws IOException {
            return new StatsSummary(LONG.decode(in), DOUBLE.decode(in), DOUBLE.decode(in), DOUBLE.decode(in));
        }
    }
}
