package com.arsenal.agentic;

import java.time.Duration;
import java.util.List;

import com.arsenal.agentic.config.ArsenalProperties;

/** Builds a complete, valid configuration tree for plain unit tests (no Spring context). */
public final class TestFixtures {

    private TestFixtures() {
    }

    public static ArsenalProperties properties() {
        return properties(synthetic(4, 2, Duration.ofSeconds(10)));
    }

    public static ArsenalProperties properties(ArsenalProperties.Synthetic synthetic) {
        return new ArsenalProperties(
                new ArsenalProperties.Llm(null, null, "claude-opus-5-5", 16000, Duration.ofSeconds(30), 0, 8,
                        Duration.ofSeconds(5), 40_000, true, "high"),
                new ArsenalProperties.Router("claude-opus-5-5", 4096, "low", 0.55),
                new ArsenalProperties.Rag(12, 0.35, 3, 60, 0.7, 12, 1_000_000, 8000, 24_000, 1.35,
                        Duration.ofSeconds(3), 512, 2_097_152, 4, "medium"),
                synthetic,
                new ArsenalProperties.Tools(50, 20_000, List.of("docs/", "synthetic/"), Duration.ofSeconds(5)),
                new ArsenalProperties.Storage("test-bucket", null));
    }

    public static ArsenalProperties.Synthetic synthetic(int maxConcurrentLlmCalls, int maxConcurrentJobs,
            Duration permitTimeout) {
        return new ArsenalProperties.Synthetic(maxConcurrentLlmCalls, maxConcurrentJobs, 8, 10_000, 10_000, 20,
                1_000_000, 200, permitTimeout, 256, "synthetic", Duration.ofHours(1), "medium");
    }
}
