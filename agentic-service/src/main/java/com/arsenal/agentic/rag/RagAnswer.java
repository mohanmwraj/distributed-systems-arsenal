package com.arsenal.agentic.rag;

import java.util.List;

import com.arsenal.agentic.llm.TokenUsage;

/**
 * Answer plus the evidence trail: which sources were cited, and how the context budget was
 * spent. {@code grounded} is false when the model cited none of the provided sources, which is
 * a cheap hallucination signal worth alerting on.
 */
public record RagAnswer(
        String answer,
        List<Citation> citations,
        boolean grounded,
        boolean refused,
        ContextReport context,
        TokenUsage usage) {

    public record ContextReport(
            List<String> queries,
            int candidates,
            int packedChunks,
            int droppedChunks,
            int truncatedChunks,
            int usedTokens,
            int budgetTokens) {
    }

    static RagAnswer noEvidence(ContextReport report) {
        return new RagAnswer(
                "I could not find documents relevant to this question in the knowledge base.",
                List.of(), false, false, report, TokenUsage.ZERO);
    }

    static RagAnswer refused(ContextReport report, TokenUsage usage) {
        return new RagAnswer("The model declined to answer this request.", List.of(), false, true, report, usage);
    }
}
