package com.arsenal.migration.dlq;

import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.transforms.DoFn;
import org.joda.time.Instant;

/**
 * Serializes a dead letter to one JSON line and counts it per stage.
 *
 * <p><b>Re-stamping in streaming.</b> Dead letters arrive with whatever timestamp their source
 * element had, often an old event time behind the watermark. The windowed file write groups by
 * window, and a group-by drops elements whose window has already expired, which would drop the
 * very failures the DLQ exists to keep. Re-stamping with processing time (never moving
 * backwards) puts every dead letter in a currently open window. Dataflow streaming checkpoints
 * each step's output, so the non-deterministic clock read is safe across retries.
 */
public final class FormatDeadLetterFn extends DoFn<DeadLetter, String> {

    private final String pipelineJob;
    private final boolean stampWithProcessingTime;

    public FormatDeadLetterFn(String pipelineJob, boolean stampWithProcessingTime) {
        this.pipelineJob = pipelineJob;
        this.stampWithProcessingTime = stampWithProcessingTime;
    }

    @ProcessElement
    public void process(@Element DeadLetter deadLetter, @Timestamp Instant timestamp, OutputReceiver<String> out) {
        Metrics.counter(FormatDeadLetterFn.class, "dead_letters_" + deadLetter.stage()).inc();
        String json = deadLetter.toJson(pipelineJob);
        if (stampWithProcessingTime) {
            Instant now = Instant.now();
            out.outputWithTimestamp(json, now.isBefore(timestamp) ? timestamp : now);
        } else {
            out.output(json);
        }
    }
}
