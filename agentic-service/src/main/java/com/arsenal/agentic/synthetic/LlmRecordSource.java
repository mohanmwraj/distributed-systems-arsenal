package com.arsenal.agentic.synthetic;

import java.util.List;

import com.arsenal.agentic.config.ChatClients;
import com.arsenal.agentic.llm.AnthropicSdkChatModel;
import com.arsenal.agentic.synthetic.GenerationSpec.DatasetKind;
import com.arsenal.agentic.synthetic.GenerationSpec.SourceMode;

import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.converter.BeanOutputConverter;
import org.springframework.stereotype.Component;

/**
 * Claude-backed batch generation with structured output. Concurrency control is NOT done here:
 * the {@link SyntheticDataGenerator} wraps every call in the shared bulkhead and rate limiter,
 * so this class stays a pure, thread-safe strategy.
 */
@Component
class LlmRecordSource implements RecordSource {

    record EdgeCaseBatch(List<SyntheticRecord.AlgorithmEdgeCase> items) {
    }

    record CritiqueBatch(List<SyntheticRecord.DesignCritique> items) {
    }

    static final String SYSTEM_PROMPT = """
            You generate evaluation data for senior software engineers.
            - Every item must be technically correct, specific and self-contained.
            - Items in one batch must differ meaningfully from each other, not just in wording.
            - Respond with only the JSON object requested.
            """;

    private final ChatClient client;
    private final BeanOutputConverter<EdgeCaseBatch> edgeCaseConverter = new BeanOutputConverter<>(EdgeCaseBatch.class);
    private final BeanOutputConverter<CritiqueBatch> critiqueConverter = new BeanOutputConverter<>(CritiqueBatch.class);

    LlmRecordSource(@ChatClients.Synthetic ChatClient client) {
        this.client = client;
    }

    @Override
    public SourceMode mode() {
        return SourceMode.LLM;
    }

    @Override
    public List<SyntheticRecord> generate(BatchPlan plan) {
        boolean algorithms = plan.kind() == DatasetKind.ALGORITHM_EDGE_CASES;
        String prompt = (algorithms ? edgeCasePrompt(plan) : critiquePrompt(plan)) + "\n\n"
                + (algorithms ? edgeCaseConverter.getFormat() : critiqueConverter.getFormat());

        ChatResponse response = client.prompt().system(SYSTEM_PROMPT).user(prompt).call().chatResponse();
        String finishReason = AnthropicSdkChatModel.finishReasonOf(response);
        if (AnthropicSdkChatModel.FINISH_REASON_REFUSAL.equals(finishReason)) {
            throw new BatchGenerationException("Model declined batch " + plan.batchIndex(), false);
        }
        if ("max_tokens".equals(finishReason)) {
            throw new BatchGenerationException("Batch " + plan.batchIndex()
                    + " was cut off at max_tokens; lower recordsPerBatch", true);
        }
        String text = response.getResult().getOutput().getText();
        try {
            List<? extends SyntheticRecord> items = algorithms
                    ? edgeCaseConverter.convert(text).items()
                    : critiqueConverter.convert(text).items();
            return items == null ? List.of() : List.copyOf(items);
        } catch (RuntimeException e) {
            throw new BatchGenerationException("Batch " + plan.batchIndex() + " output was not valid JSON", true);
        }
    }

    private static String edgeCasePrompt(BatchPlan plan) {
        return "Generate exactly " + plan.size() + " distinct algorithm edge cases.\n"
                + "Topic: " + plan.stratum().topic() + "\n"
                + "Edge-case facet: " + plan.stratum().facet() + "\n"
                + "Difficulty: " + plan.stratum().difficulty() + "\n"
                + focus(plan)
                + "For each item: topic; problem (one-sentence task); edgeCase (what makes the input tricky); "
                + "input (a concrete input literal); expectedBehavior (the correct result); commonBug (the mistake "
                + "a typical implementation makes, and why); difficulty. Set id to null.";
    }

    private static String critiquePrompt(BatchPlan plan) {
        return "Generate exactly " + plan.size() + " distinct system design critiques.\n"
                + "System: " + plan.stratum().topic() + "\n"
                + "Critique lens: " + plan.stratum().facet() + "\n"
                + "Difficulty: " + plan.stratum().difficulty() + "\n"
                + focus(plan)
                + "For each item: system; lens; proposedDesign (a plausible but flawed design in 2-4 sentences); "
                + "flaws (2-5 specific flaws under this lens); mitigations (one per flaw); severity (low, medium, "
                + "high or critical); difficulty. Set id to null.";
    }

    private static String focus(BatchPlan plan) {
        return plan.topicHint() == null || plan.topicHint().isBlank() ? ""
                : "<focus>\n" + plan.topicHint() + "\n</focus>\n";
    }
}
