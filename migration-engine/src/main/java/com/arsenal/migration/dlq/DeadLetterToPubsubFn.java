package com.arsenal.migration.dlq;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import org.apache.beam.sdk.io.gcp.pubsub.PubsubMessage;
import org.apache.beam.sdk.transforms.DoFn;

/**
 * Dead letter to Pub/Sub message, for real-time alerting. Attributes carry the triage key
 * (stage, error type) so subscribers can filter server-side without parsing payloads.
 */
public final class DeadLetterToPubsubFn extends DoFn<DeadLetter, PubsubMessage> {

    private final String pipelineJob;

    public DeadLetterToPubsubFn(String pipelineJob) {
        this.pipelineJob = pipelineJob;
    }

    @ProcessElement
    public void process(@Element DeadLetter deadLetter, OutputReceiver<PubsubMessage> out) {
        Map<String, String> attributes = new HashMap<>();
        attributes.put("stage", deadLetter.stage());
        attributes.put("error_type", deadLetter.errorType());
        attributes.put("pipeline_job", pipelineJob);
        if (deadLetter.recordId() != null) {
            attributes.put("record_id", deadLetter.recordId());
        }
        if (deadLetter.traceparent() != null) {
            attributes.put("traceparent", deadLetter.traceparent());
        }
        out.output(new PubsubMessage(deadLetter.toJson(pipelineJob).getBytes(StandardCharsets.UTF_8), attributes));
    }
}
