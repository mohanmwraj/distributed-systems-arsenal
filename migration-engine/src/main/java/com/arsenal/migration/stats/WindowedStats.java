package com.arsenal.migration.stats;

import java.io.Serializable;

import org.apache.beam.sdk.coders.DoubleCoder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.AfterProcessingTime;
import org.apache.beam.sdk.transforms.windowing.AfterWatermark;
import org.apache.beam.sdk.transforms.windowing.BoundedWindow;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.IntervalWindow;
import org.apache.beam.sdk.transforms.windowing.PaneInfo;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.transforms.windowing.WindowFn;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.joda.time.Duration;

import com.arsenal.migration.model.MigrationRecord;

/**
 * Event-time windowed statistics per (kind, category), with explicit late-data semantics.
 *
 * <p><b>Trigger design</b> (for streaming; in batch every window fires once, complete):
 * <ul>
 *   <li><b>Early panes</b> every {@code earlyFiringDelay} while data arrives: dashboards see
 *       provisional numbers within seconds instead of waiting for the window to close.</li>
 *   <li><b>On-time pane</b> when the watermark passes the window end (always emitted, even with
 *       no new data, so consumers get a definite "watermark-complete" row).</li>
 *   <li><b>Late panes</b> for data arriving up to {@code allowedLateness} after the window end,
 *       coalesced over {@code lateFiringDelay} so a burst of late records costs one upsert, not
 *       one per record.</li>
 *   <li><b>Final pane</b> when the window expires, flagged {@code finalPane=true}.</li>
 *   <li><b>Accumulating mode:</b> every pane carries the complete total. Combined with the
 *       pane-index guard in the sink, the stored row converges on the correct total whatever
 *       the order, duplication or lateness of writes. Discarding mode would require additive
 *       upserts ({@code count = count + ?}), which double-count on every retry.</li>
 * </ul>
 *
 * <p><b>Hot keys:</b> with about 28 keys over terabytes, each key is hot. Combiner lifting
 * already pre-aggregates per worker; {@code withHotKeyFanout(n)} adds an intermediate stage that
 * spreads each key's merge work over n sub-keys, so no single worker merges every partial
 * accumulator for the hottest key. The fan-out runs its first stage in discarding mode
 * internally, which composes correctly with the accumulating trigger here.
 *
 * <p>Data later than {@code allowedLateness} is dropped <em>from the statistics only</em>
 * (Dataflow reports it as dropped due to lateness). The record path never windows, so that
 * record is still migrated.
 */
public final class WindowedStats extends PTransform<PCollection<MigrationRecord>, PCollection<WindowStats>> {

    /**
     * @param period sliding windows only: how often a new window starts
     * @param hotKeyFanout intermediate sub-keys per key; values below 2 disable fan-out
     */
    public record Config(
            WindowType type,
            Duration size,
            Duration period,
            Duration allowedLateness,
            Duration earlyFiringDelay,
            Duration lateFiringDelay,
            int hotKeyFanout) implements Serializable {
    }

    private final Config config;

    public WindowedStats(Config config) {
        this.config = config;
    }

    @Override
    public PCollection<WindowStats> expand(PCollection<MigrationRecord> records) {
        PCollection<KV<StatsKey, Double>> windowed = records
                .apply("KeyByKindAndCategory", ParDo.of(new KeyByStatsKeyFn()))
                .setCoder(KvCoder.of(StatsKey.CODER, DoubleCoder.of()))
                .apply("WindowByEventTime", window());

        Combine.PerKey<StatsKey, Double, StatsSummary> perKey = Combine.perKey(new ComplexityStatsFn());
        PCollection<KV<StatsKey, StatsSummary>> combined = config.hotKeyFanout() > 1
                ? windowed.apply("CombinePerKey", perKey.withHotKeyFanout(config.hotKeyFanout()))
                : windowed.apply("CombinePerKey", perKey);

        return combined
                .setCoder(KvCoder.of(StatsKey.CODER, StatsSummary.CODER))
                .apply("AttachWindowAndPane", ParDo.of(new ToWindowStatsFn()))
                .setCoder(WindowStats.CODER);
    }

    Window<KV<StatsKey, Double>> window() {
        WindowFn<Object, IntervalWindow> windowFn = config.type() == WindowType.SLIDING
                ? SlidingWindows.of(config.size()).every(config.period())
                : FixedWindows.of(config.size());
        return Window.<KV<StatsKey, Double>>into(windowFn)
                .triggering(AfterWatermark.pastEndOfWindow()
                        .withEarlyFirings(AfterProcessingTime.pastFirstElementInPane()
                                .plusDelayOf(config.earlyFiringDelay()))
                        .withLateFirings(AfterProcessingTime.pastFirstElementInPane()
                                .plusDelayOf(config.lateFiringDelay())))
                .withAllowedLateness(config.allowedLateness(), Window.ClosingBehavior.FIRE_ALWAYS)
                .withOnTimeBehavior(Window.OnTimeBehavior.FIRE_ALWAYS)
                .accumulatingFiredPanes();
    }

    static final class KeyByStatsKeyFn extends DoFn<MigrationRecord, KV<StatsKey, Double>> {
        @ProcessElement
        public void process(@Element MigrationRecord record, OutputReceiver<KV<StatsKey, Double>> out) {
            out.output(KV.of(new StatsKey(record.kind(), record.category()), record.complexity()));
        }
    }

    /** Turns window and pane metadata, which exist only in the runner, into row data. */
    static final class ToWindowStatsFn extends DoFn<KV<StatsKey, StatsSummary>, WindowStats> {
        @ProcessElement
        public void process(@Element KV<StatsKey, StatsSummary> element, BoundedWindow window, PaneInfo pane,
                OutputReceiver<WindowStats> out) {
            IntervalWindow w = (IntervalWindow) window;
            StatsSummary s = element.getValue();
            out.output(new WindowStats(w.start().getMillis(), w.end().getMillis(), element.getKey().kind(),
                    element.getKey().category(), s.count(), s.complexitySum(), s.complexityMin(),
                    s.complexityMax(), pane.getIndex(), pane.getTiming().name(), pane.isLast()));
        }
    }
}
