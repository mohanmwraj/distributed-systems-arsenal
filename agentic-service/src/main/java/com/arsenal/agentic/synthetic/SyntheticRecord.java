package com.arsenal.agentic.synthetic;

import java.util.List;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;

/**
 * Dataset rows. A sealed hierarchy gives exhaustive {@code switch} over record kinds, and records
 * give immutability, so rows can be passed between producer threads and the single writer
 * thread without copying or locking.
 *
 * <p>{@code id} is assigned by the service, never trusted from the model.
 */
public sealed interface SyntheticRecord {

    String id();

    /** Stable label written as the {@code kind} field of each JSONL line. */
    String kind();

    /** Identity for de-duplication: two rows with the same key are the same example. */
    String dedupKey();

    SyntheticRecord withId(String id);

    record AlgorithmEdgeCase(
            String id,
            @NotBlank @Size(max = 200) String topic,
            @NotBlank @Size(max = 1000) String problem,
            @NotBlank @Size(max = 500) String edgeCase,
            @NotBlank @Size(max = 2000) String input,
            @NotBlank @Size(max = 1000) String expectedBehavior,
            @NotBlank @Size(max = 1000) String commonBug,
            @NotBlank String difficulty) implements SyntheticRecord {

        @Override
        public String kind() {
            return "algorithm_edge_case";
        }

        @Override
        public String dedupKey() {
            return topic + '|' + edgeCase + '|' + input;
        }

        @Override
        public AlgorithmEdgeCase withId(String newId) {
            return new AlgorithmEdgeCase(newId, topic, problem, edgeCase, input, expectedBehavior, commonBug, difficulty);
        }
    }

    record DesignCritique(
            String id,
            @NotBlank @Size(max = 200) String system,
            @NotBlank @Size(max = 200) String lens,
            @NotBlank @Size(max = 2000) String proposedDesign,
            @NotEmpty @Size(max = 10) List<@NotBlank String> flaws,
            @NotEmpty @Size(max = 10) List<@NotBlank String> mitigations,
            @NotBlank String severity,
            @NotBlank String difficulty) implements SyntheticRecord {

        @Override
        public String kind() {
            return "system_design_critique";
        }

        @Override
        public String dedupKey() {
            return system + '|' + lens + '|' + proposedDesign;
        }

        @Override
        public DesignCritique withId(String newId) {
            return new DesignCritique(newId, system, lens, proposedDesign, flaws, mitigations, severity, difficulty);
        }
    }
}
