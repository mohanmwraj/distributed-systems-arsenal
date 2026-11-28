package com.arsenal.migration.stats;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import org.apache.beam.sdk.coders.BooleanCoder;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.CustomCoder;
import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.coders.VarLongCoder;

/**
 * One fired pane of one window for one key: the row upserted into {@code record_window_stats}.
 *
 * <p>The pane metadata is the point. With accumulating panes, every firing carries the full
 * total so far, and {@code paneIndex} increases with every firing. The sink only applies a row
 * whose pane index is higher than the stored one, so:
 * <ul>
 *   <li>a retried write of the same pane is a no-op (idempotent);</li>
 *   <li>an older pane delivered after a newer one is rejected (ordering-safe);</li>
 *   <li>a late pane overwrites the on-time value with the corrected total (late-data-correct).</li>
 * </ul>
 *
 * @param paneTiming EARLY, ON_TIME or LATE
 * @param finalPane true for the window's last firing; the value will not change again
 */
public record WindowStats(
        long windowStartMillis,
        long windowEndMillis,
        String kind,
        String category,
        long count,
        double complexitySum,
        double complexityMin,
        double complexityMax,
        long paneIndex,
        String paneTiming,
        boolean finalPane) {

    public static final Coder<WindowStats> CODER = new WindowStatsCoder();

    static final class WindowStatsCoder extends CustomCoder<WindowStats> {

        private static final Coder<Long> LONG = VarLongCoder.of();
        private static final Coder<Double> DOUBLE = DoubleCoder.of();
        private static final Coder<String> STRING = StringUtf8Coder.of();
        private static final Coder<Boolean> BOOLEAN = BooleanCoder.of();

        @Override
        public void encode(WindowStats v, OutputStream out) throws IOException {
            LONG.encode(v.windowStartMillis(), out);
            LONG.encode(v.windowEndMillis(), out);
            STRING.encode(v.kind(), out);
            STRING.encode(v.category(), out);
            LONG.encode(v.count(), out);
            DOUBLE.encode(v.complexitySum(), out);
            DOUBLE.encode(v.complexityMin(), out);
            DOUBLE.encode(v.complexityMax(), out);
            LONG.encode(v.paneIndex(), out);
            STRING.encode(v.paneTiming(), out);
            BOOLEAN.encode(v.finalPane(), out);
        }

        @Override
        public WindowStats decode(InputStream in) throws IOException {
            return new WindowStats(LONG.decode(in), LONG.decode(in), STRING.decode(in), STRING.decode(in),
                    LONG.decode(in), DOUBLE.decode(in), DOUBLE.decode(in), DOUBLE.decode(in), LONG.decode(in),
                    STRING.decode(in), BOOLEAN.decode(in));
        }
    }
}
