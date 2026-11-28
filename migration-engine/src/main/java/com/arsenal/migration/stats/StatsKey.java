package com.arsenal.migration.stats;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;

/**
 * Aggregation key for the statistics branch.
 *
 * <p>This key space is tiny (about 28 kind/category pairs) while the data is terabytes: the
 * textbook hot-key setup. See {@link WindowedStats} for how the combine copes.
 */
public record StatsKey(String kind, String category) {

    public static final Coder<StatsKey> CODER = new StatsKeyCoder();

    /**
     * Grouping keys must have a <em>deterministic</em> coder: the shuffle groups by encoded bytes,
     * so two equal keys that encoded differently would be split into separate groups. Two
     * UTF-8 strings in fixed order are deterministic, and this coder says so.
     */
    static final class StatsKeyCoder extends CustomCoder<StatsKey> {

        private static final Coder<String> STRING = StringUtf8Coder.of();

        @Override
        public void encode(StatsKey value, OutputStream out) throws IOException {
            STRING.encode(value.kind(), out);
            STRING.encode(value.category(), out);
        }

        @Override
        public StatsKey decode(InputStream in) throws IOException {
            return new StatsKey(STRING.decode(in), STRING.decode(in));
        }

        @Override
        public void verifyDeterministic() {
            // Deterministic: fixed field order, each field encoded with deterministic StringUtf8Coder.
        }
    }
}
