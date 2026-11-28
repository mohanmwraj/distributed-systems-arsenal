package com.arsenal.agentic.llm;

import org.springframework.ai.chat.metadata.Usage;
import org.springframework.ai.chat.model.ChatResponse;

/** Token accounting surfaced to API callers so cost is visible per request. */
public record TokenUsage(long inputTokens, long outputTokens) {

    public static final TokenUsage ZERO = new TokenUsage(0, 0);

    public static TokenUsage of(ChatResponse response) {
        if (response == null || response.getMetadata() == null) {
            return ZERO;
        }
        Usage usage = response.getMetadata().getUsage();
        if (usage == null) {
            return ZERO;
        }
        long in = usage.getPromptTokens() == null ? 0 : usage.getPromptTokens();
        long out = usage.getCompletionTokens() == null ? 0 : usage.getCompletionTokens();
        return new TokenUsage(in, out);
    }

    public TokenUsage plus(TokenUsage other) {
        return new TokenUsage(inputTokens + other.inputTokens, outputTokens + other.outputTokens);
    }
}
