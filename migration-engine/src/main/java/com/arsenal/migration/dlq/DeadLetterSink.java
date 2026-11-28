package com.arsenal.migration.dlq;

import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubIO;
import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessageWithAttributesCoder;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PDone;
import org.joda.time.Duration;

/**
 * Durable dead-letter queue: JSONL files on GCS, plus an optional Pub/Sub topic for alerting.
 *
 * <p>GCS is the system of record for failures: cheap, durable, and directly replayable (each
 * line's {@code payload} is the original input). The topic is for humans and alerting
 * pipelines, not for storage.
 *
 * <ul>
 *   <li><b>Batch:</b> one write at the end; a single empty file when nothing failed.</li>
 *   <li><b>Streaming:</b> fixed processing-time windows, one set of files per window, so
 *       failures are queryable within minutes instead of at job end (a streaming job never ends).</li>
 * </ul>
 */
public final class DeadLetterSink extends PTransform<PCollection<DeadLetter>, PDone> {

    private final String path;
    private final String topic;
    private final Duration window;
    private final int shards;
    private final String pipelineJob;

    private DeadLetterSink(String path, String topic, Duration window, int shards, String pipelineJob) {
        this.path = path;
        this.topic = topic;
        this.window = window;
        this.shards = shards;
        this.pipelineJob = pipelineJob;
    }

    /** @param topic optional; {@code null} or blank disables the Pub/Sub copy */
    public static DeadLetterSink to(String path, String topic, Duration window, int shards, String pipelineJob) {
        return new DeadLetterSink(path, topic, window, shards, pipelineJob);
    }

    @Override
    public PDone expand(PCollection<DeadLetter> deadLetters) {
        boolean unbounded = deadLetters.isBounded() == PCollection.IsBounded.UNBOUNDED;
        String prefix = path.endsWith("/") ? path + "dead-letters" : path + "/dead-letters";

        PCollection<String> lines = deadLetters
                .apply("ToJson", ParDo.of(new FormatDeadLetterFn(pipelineJob, unbounded)))
                .setCoder(StringUtf8Coder.of());
        TextIO.Write write = TextIO.write().to(prefix).withSuffix(".jsonl");
        if (unbounded) {
            lines.apply("WindowForFiles", Window.<String>into(FixedWindows.of(window)))
                    .apply("WriteFiles", write.withWindowedWrites().withNumShards(shards));
        } else {
            // A clean batch run leaves a single empty file: "zero failures" is visible, not ambiguous.
            lines.apply("WriteFiles", write);
        }

        if (topic != null && !topic.isBlank()) {
            deadLetters
                    .apply("ToPubsubMessage", ParDo.of(new DeadLetterToPubsubFn(pipelineJob)))
                    .setCoder(PubsubMessageWithAttributesCoder.of())
                    .apply("PublishAlerts", PubsubIO.writeMessages().to(topic));
        }
        return PDone.in(deadLetters.getPipeline());
    }
}
