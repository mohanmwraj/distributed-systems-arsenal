package com.arsenal.agentic.llm;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;

import org.springframework.ai.chat.prompt.ChatOptions;
import org.springframework.ai.model.tool.DefaultToolCallingChatOptions;

/**
 * Portable tool-calling options plus Claude's {@code effort} setting.
 *
 * <p><b>Thread-safety contract.</b> ChatOptions are mutable. ChatClient calls {@link #copy()}
 * for every request and then merges per-request tool callbacks into the copy. If {@code copy()}
 * shared the tool list, two concurrent requests would race on one {@code ArrayList}. Every
 * collection is therefore copied defensively here.
 *
 * <p>Sampling parameters ({@code temperature}, {@code topP}, {@code topK}) are deliberately not
 * forwarded by {@link AnthropicSdkChatModel}: current Claude models reject them.
 */
public class ClaudeChatOptions extends DefaultToolCallingChatOptions {

    private String effort;

    public String getEffort() {
        return effort;
    }

    public void setEffort(String effort) {
        this.effort = effort;
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T extends ChatOptions> T copy() {
        ClaudeChatOptions copy = new ClaudeChatOptions();
        copy.setModel(getModel());
        copy.setMaxTokens(getMaxTokens());
        if (getStopSequences() != null) {
            copy.setStopSequences(new ArrayList<>(getStopSequences()));
        }
        copy.setToolCallbacks(new ArrayList<>(getToolCallbacks()));
        copy.setToolNames(new HashSet<>(getToolNames()));
        copy.setToolContext(new HashMap<>(getToolContext()));
        copy.setInternalToolExecutionEnabled(getInternalToolExecutionEnabled());
        copy.setEffort(effort);
        return (T) copy;
    }

    /** Named newBuilder() because DefaultToolCallingChatOptions already declares a static builder(). */
    public static Builder newBuilder() {
        return new Builder();
    }

    public static final class Builder {

        private final ClaudeChatOptions options = new ClaudeChatOptions();

        private Builder() {
        }

        public Builder model(String model) {
            options.setModel(model);
            return this;
        }

        public Builder maxTokens(int maxTokens) {
            options.setMaxTokens(maxTokens);
            return this;
        }

        public Builder effort(String effort) {
            options.setEffort(effort);
            return this;
        }

        public ClaudeChatOptions build() {
            return options.copy();
        }
    }
}
