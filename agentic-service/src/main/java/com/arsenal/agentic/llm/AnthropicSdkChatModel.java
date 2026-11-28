package com.arsenal.agentic.llm;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import com.anthropic.client.AnthropicClient;
import com.anthropic.core.JsonValue;
import com.anthropic.core.ObjectMappers;
import com.anthropic.models.beta.AnthropicBeta;
import com.anthropic.models.beta.messages.BetaCacheControlEphemeral;
import com.anthropic.models.beta.messages.BetaContentBlockParam;
import com.anthropic.models.beta.messages.BetaFallbacksParam;
import com.anthropic.models.beta.messages.BetaMessage;
import com.anthropic.models.beta.messages.BetaMessageParam;
import com.anthropic.models.beta.messages.BetaOutputConfig;
import com.anthropic.models.beta.messages.BetaStopReason;
import com.anthropic.models.beta.messages.BetaTextBlock;
import com.anthropic.models.beta.messages.BetaTool;
import com.anthropic.models.beta.messages.BetaToolResultBlockParam;
import com.anthropic.models.beta.messages.BetaToolUseBlock;
import com.anthropic.models.beta.messages.BetaUsage;
import com.anthropic.models.beta.messages.MessageCreateParams;
import com.arsenal.agentic.concurrency.CapacityExceededException;
import com.arsenal.agentic.concurrency.RateLimiter;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.ai.chat.messages.AssistantMessage;
import org.springframework.ai.chat.messages.Message;
import org.springframework.ai.chat.messages.MessageType;
import org.springframework.ai.chat.metadata.ChatGenerationMetadata;
import org.springframework.ai.chat.metadata.ChatResponseMetadata;
import org.springframework.ai.chat.metadata.DefaultUsage;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.model.Generation;
import org.springframework.ai.chat.model.ToolContext;
import org.springframework.ai.chat.prompt.ChatOptions;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.model.tool.ToolCallingChatOptions;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.definition.ToolDefinition;

/**
 * Spring AI {@link ChatModel} implemented on the official Anthropic Java SDK.
 *
 * <p><b>Why this exists.</b> {@code ChatModel} is the port; this class is the adapter. Callers
 * keep using {@code ChatClient}, {@code @Tool}, advisors and structured output. The adapter is
 * ours because the framework's bundled Anthropic adapter (Spring AI 1.1.x, the newest line for
 * Spring Boot 3) lags the provider API in ways that break current models:
 * <ol>
 *   <li>It sends {@code temperature=0.8} by default; Claude Opus 5.5 rejects sampling
 *       parameters with HTTP 400.</li>
 *   <li>When it replays an assistant turn inside the tool loop it keeps only text and
 *       {@code tool_use}, dropping {@code thinking} blocks. Current models think by default
 *       (Opus 5.5 cannot disable it), and the API requires those blocks to be passed back
 *       unchanged during tool use.</li>
 * </ol>
 *
 * <p><b>How the tool loop works.</b> The adapter owns the loop and keeps the conversation in
 * SDK types. Each assistant response is appended verbatim via {@link BetaMessage#toParam()}, so
 * thinking blocks and their signatures round-trip byte-for-byte. Tool calls in one response run
 * in parallel on virtual threads, and every result (including errors, flagged
 * {@code is_error}) goes back in a single user message.
 *
 * <p><b>Thread-safety.</b> Stateless apart from immutable configuration and thread-safe
 * collaborators ({@link AnthropicClient}, the executor, Micrometer). One instance serves every
 * request.
 */
public class AnthropicSdkChatModel implements ChatModel {

    public static final String METADATA_TOOLS_INVOKED = "arsenal.toolsInvoked";
    public static final String METADATA_TOOL_ITERATIONS = "arsenal.toolIterations";
    public static final String METADATA_CACHE_READ_TOKENS = "arsenal.cacheReadTokens";
    public static final String FINISH_REASON_REFUSAL = "refusal";
    public static final String FINISH_REASON_TOOL_LIMIT = "tool_iteration_limit";

    private static final Logger log = LoggerFactory.getLogger(AnthropicSdkChatModel.class);

    /** The SDK's own mapper serializes {@link JsonValue} tool inputs exactly as received. */
    private static final ObjectMapper SDK_JSON = ObjectMappers.jsonMapper();
    private static final TypeReference<Map<String, Object>> JSON_OBJECT = new TypeReference<>() {
    };
    private static final Set<String> SCHEMA_KEYS_HANDLED = Set.of("type", "properties", "required", "$schema");

    /** Immutable adapter settings, derived from {@code arsenal.llm.*}. */
    public record Settings(
            String defaultModel,
            int defaultMaxTokens,
            String defaultEffort,
            int maxToolIterations,
            Duration toolTimeout,
            int maxToolResultChars,
            boolean serverSideFallbacks) {

        public Settings {
            Objects.requireNonNull(defaultModel, "defaultModel");
            Objects.requireNonNull(toolTimeout, "toolTimeout");
        }
    }

    private final AnthropicClient client;
    private final Settings settings;
    private final ExecutorService toolExecutor;
    private final MeterRegistry meterRegistry;
    private final RateLimiter admission;
    private final Duration admissionTimeout;

    public AnthropicSdkChatModel(AnthropicClient client, Settings settings, ExecutorService toolExecutor,
            MeterRegistry meterRegistry) {
        this(client, settings, toolExecutor, meterRegistry, RateLimiter.unlimited(), Duration.ZERO);
    }

    /**
     * @param admission        consulted before every Messages API call (each tool-loop iteration
     *                         included); see {@code LlmAdmissionProperties}
     * @param admissionTimeout how long a call may wait for a permit before it is shed as HTTP 429
     */
    public AnthropicSdkChatModel(AnthropicClient client, Settings settings, ExecutorService toolExecutor,
            MeterRegistry meterRegistry, RateLimiter admission, Duration admissionTimeout) {
        this.client = Objects.requireNonNull(client, "client");
        this.settings = Objects.requireNonNull(settings, "settings");
        this.toolExecutor = Objects.requireNonNull(toolExecutor, "toolExecutor");
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry");
        this.admission = Objects.requireNonNull(admission, "admission");
        this.admissionTimeout = Objects.requireNonNull(admissionTimeout, "admissionTimeout");
    }

    @Override
    public ChatOptions getDefaultOptions() {
        return ClaudeChatOptions.newBuilder()
                .model(settings.defaultModel())
                .maxTokens(settings.defaultMaxTokens())
                .effort(settings.defaultEffort())
                .build();
    }

    @Override
    public ChatResponse call(Prompt prompt) {
        ChatOptions options = prompt.getOptions();
        ToolCallingChatOptions toolOptions = options instanceof ToolCallingChatOptions t ? t : null;

        String model = options != null && options.getModel() != null ? options.getModel() : settings.defaultModel();
        long maxTokens = options != null && options.getMaxTokens() != null
                ? options.getMaxTokens() : settings.defaultMaxTokens();
        String effort = options instanceof ClaudeChatOptions c && c.getEffort() != null
                ? c.getEffort() : settings.defaultEffort();
        List<String> stopSequences = options != null && options.getStopSequences() != null
                ? options.getStopSequences() : List.of();

        Map<String, ToolCallback> tools = resolveTools(toolOptions);
        boolean executeTools = toolOptions == null || !Boolean.FALSE.equals(toolOptions.getInternalToolExecutionEnabled());
        ToolContext toolContext = toolOptions != null && !toolOptions.getToolContext().isEmpty()
                ? new ToolContext(toolOptions.getToolContext()) : null;

        String system = systemText(prompt);
        List<BetaMessageParam> conversation = toConversation(prompt);
        List<BetaTool> betaTools = tools.values().stream().map(t -> toBetaTool(t.getToolDefinition())).toList();

        List<String> toolsInvoked = new ArrayList<>();
        long inputTokens = 0;
        long outputTokens = 0;
        long cacheReadTokens = 0;
        int iterations = 0;

        while (true) {
            MessageCreateParams params = buildParams(model, maxTokens, effort, stopSequences, system, conversation, betaTools);
            BetaMessage response = send(params, model);

            BetaUsage usage = response.usage();
            long cacheRead = usage.cacheReadInputTokens().orElse(0L);
            long cacheWrite = usage.cacheCreationInputTokens().orElse(0L);
            // input_tokens excludes cached tokens; the prompt size is the sum of all three.
            inputTokens += usage.inputTokens() + cacheRead + cacheWrite;
            outputTokens += usage.outputTokens();
            cacheReadTokens += cacheRead;

            boolean wantsTools = response.stopReason().map(BetaStopReason.TOOL_USE::equals).orElse(false);
            if (!wantsTools || !executeTools) {
                return toChatResponse(response, finishReason(response), inputTokens, outputTokens, cacheReadTokens,
                        toolsInvoked, iterations);
            }
            if (iterations >= settings.maxToolIterations()) {
                log.warn("Tool loop hit the {}-iteration limit for model {}", settings.maxToolIterations(), model);
                return toChatResponse(response, FINISH_REASON_TOOL_LIMIT, inputTokens, outputTokens, cacheReadTokens,
                        toolsInvoked, iterations);
            }
            iterations++;

            List<BetaToolUseBlock> calls = response.content().stream().flatMap(b -> b.toolUse().stream()).toList();
            calls.forEach(call -> toolsInvoked.add(call.name()));

            // Append the assistant turn verbatim (thinking blocks + signatures + tool_use), then all
            // tool results in ONE user message. Splitting results across messages teaches the model
            // to stop making parallel calls.
            conversation.add(response.toParam());
            conversation.add(BetaMessageParam.ofUserOfContentBlockParams(executeToolCalls(calls, tools, toolContext)));
        }
    }

    // ------------------------------------------------------------------------------------------
    // Request construction
    // ------------------------------------------------------------------------------------------

    private MessageCreateParams buildParams(String model, long maxTokens, String effort, List<String> stopSequences,
            String system, List<BetaMessageParam> conversation, List<BetaTool> tools) {
        MessageCreateParams.Builder builder = MessageCreateParams.builder()
                .model(model)
                .maxTokens(maxTokens)
                .messages(conversation)
                // Top-level automatic prompt caching: inside a tool loop every iteration re-sends the
                // growing prefix (tools -> system -> messages), so caching it is close to free money.
                .cacheControl(BetaCacheControlEphemeral.builder().build());
        if (system != null && !system.isBlank()) {
            builder.system(system);
        }
        if (effort != null && !effort.isBlank()) {
            builder.outputConfig(BetaOutputConfig.builder().effort(BetaOutputConfig.Effort.of(effort)).build());
        }
        if (!stopSequences.isEmpty()) {
            builder.stopSequences(stopSequences);
        }
        if (settings.serverSideFallbacks() && supportsServerSideFallbacks(model)) {
            // On a safety-classifier refusal the API re-routes to a suitable model server-side.
            builder.addBeta(AnthropicBeta.SERVER_SIDE_FALLBACK_2026_07_01).fallbacks(BetaFallbacksParam.ofDefault());
        }
        tools.forEach(builder::addTool);
        // Deliberately absent: temperature/top_p/top_k (rejected by current models) and thinking
        // (adaptive by default on current models; depth is controlled by effort).
        return builder.build();
    }

    /** Server-side fallbacks are offered on these model families; sending the beta elsewhere can 400. */
    static boolean supportsServerSideFallbacks(String model) {
        return model.startsWith("claude-opus-5")
                || model.equals("claude-sonnet-5-5")
                || model.startsWith("claude-fable-5")
                || model.startsWith("claude-mythos-5");
    }

    private BetaMessage send(MessageCreateParams params, String model) {
        admit(model);
        Timer.Sample sample = Timer.start(meterRegistry);
        String outcome = "error";
        try {
            BetaMessage message = client.beta().messages().create(params);
            outcome = message.stopReason().map(Object::toString).orElse("unknown");
            BetaUsage usage = message.usage();
            tokenCounter(model, "input").increment(usage.inputTokens());
            tokenCounter(model, "output").increment(usage.outputTokens());
            tokenCounter(model, "cache_read").increment(usage.cacheReadInputTokens().orElse(0L));
            return message;
        } finally {
            sample.stop(Timer.builder("arsenal.llm.request")
                    .description("Latency of one Claude Messages API call")
                    .tag("model", model)
                    .tag("stop_reason", outcome)
                    .register(meterRegistry));
        }
    }

    /**
     * Global admission control, before the latency timer starts so {@code arsenal.llm.request}
     * keeps measuring the provider, not our queue. A rejection surfaces as HTTP 429 with
     * {@code Retry-After} through {@code ApiExceptionHandler}: fast, cheap and retryable, instead
     * of a request that waits for capacity the fleet doesn't have.
     */
    private void admit(String model) {
        boolean granted;
        try {
            granted = admission.tryAcquire(admissionTimeout);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CapacityExceededException("Interrupted while waiting for LLM admission", Duration.ofSeconds(1));
        }
        Counter.builder("arsenal.llm.admission")
                .description("Admission decisions before Claude calls")
                .tag("model", model)
                .tag("outcome", granted ? "granted" : "rejected")
                .register(meterRegistry)
                .increment();
        if (!granted) {
            throw new CapacityExceededException("LLM request rate limit reached; retry shortly", Duration.ofSeconds(1));
        }
    }

    private Counter tokenCounter(String model, String type) {
        return Counter.builder("arsenal.llm.tokens").tag("model", model).tag("type", type).register(meterRegistry);
    }

    private static String systemText(Prompt prompt) {
        return prompt.getInstructions().stream()
                .filter(m -> m.getMessageType() == MessageType.SYSTEM)
                .map(Message::getText)
                .filter(Objects::nonNull)
                .collect(Collectors.joining("\n\n"));
    }

    private static List<BetaMessageParam> toConversation(Prompt prompt) {
        List<BetaMessageParam> conversation = new ArrayList<>();
        Message last = null;
        for (Message message : prompt.getInstructions()) {
            String text = message.getText();
            switch (message.getMessageType()) {
                case SYSTEM -> {
                    continue;
                }
                case USER -> conversation.add(BetaMessageParam.ofUser(text == null ? "" : text));
                case ASSISTANT -> {
                    if (text != null && !text.isBlank()) {
                        conversation.add(BetaMessageParam.ofAssistant(text));
                    }
                }
                case TOOL -> throw new IllegalArgumentException(
                        "Tool messages are produced inside this adapter's tool loop and cannot be supplied by callers");
            }
            last = message;
        }
        if (last == null || last.getMessageType() != MessageType.USER) {
            // Current models reject assistant prefill; the final turn must come from the user.
            throw new IllegalArgumentException("The prompt must end with a user message");
        }
        return conversation;
    }

    /** Tools sorted by name: a byte-stable tool list keeps the prompt-cache prefix stable. */
    private static Map<String, ToolCallback> resolveTools(ToolCallingChatOptions toolOptions) {
        Map<String, ToolCallback> tools = new TreeMap<>();
        if (toolOptions == null) {
            return tools;
        }
        if (!toolOptions.getToolNames().isEmpty()) {
            throw new IllegalArgumentException(
                    "Resolve tools to ToolCallbacks before calling the model; tool names are not supported: "
                            + toolOptions.getToolNames());
        }
        for (ToolCallback callback : toolOptions.getToolCallbacks()) {
            String name = callback.getToolDefinition().name();
            if (tools.putIfAbsent(name, callback) != null) {
                throw new IllegalArgumentException("Duplicate tool name: " + name);
            }
        }
        return tools;
    }

    /** Converts Spring AI's generated JSON Schema into the SDK's tool definition. */
    static BetaTool toBetaTool(ToolDefinition definition) {
        Map<String, Object> schema = parseJsonObject(definition.inputSchema());
        BetaTool.InputSchema.Builder input = BetaTool.InputSchema.builder();
        if (schema.get("properties") instanceof Map<?, ?> properties) {
            BetaTool.InputSchema.Properties.Builder props = BetaTool.InputSchema.Properties.builder();
            properties.forEach((key, value) -> props.putAdditionalProperty(String.valueOf(key), JsonValue.from(value)));
            input.properties(props.build());
        }
        if (schema.get("required") instanceof List<?> required) {
            input.required(required.stream().map(String::valueOf).toList());
        }
        schema.forEach((key, value) -> {
            if (!SCHEMA_KEYS_HANDLED.contains(key)) {
                input.putAdditionalProperty(key, JsonValue.from(value));
            }
        });
        return BetaTool.builder()
                .name(definition.name())
                .description(definition.description())
                .inputSchema(input.build())
                .build();
    }

    private static Map<String, Object> parseJsonObject(String json) {
        try {
            return SDK_JSON.readValue(json, JSON_OBJECT);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid tool input schema: " + json, e);
        }
    }

    // ------------------------------------------------------------------------------------------
    // Tool execution
    // ------------------------------------------------------------------------------------------

    private List<BetaContentBlockParam> executeToolCalls(List<BetaToolUseBlock> calls, Map<String, ToolCallback> tools,
            ToolContext toolContext) {
        List<Callable<ToolOutcome>> tasks = calls.stream()
                .<Callable<ToolOutcome>>map(call -> () -> executeOne(call, tools, toolContext))
                .toList();
        List<Future<ToolOutcome>> futures;
        try {
            // invokeAll with a deadline cancels stragglers, so one hung tool cannot hang the request.
            futures = toolExecutor.invokeAll(tasks, settings.toolTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while executing tool calls", e);
        }
        List<BetaContentBlockParam> results = new ArrayList<>(calls.size());
        for (int i = 0; i < calls.size(); i++) {
            BetaToolUseBlock call = calls.get(i);
            // The name comes from model output: only registered names may become a tag value.
            String toolTag = tools.containsKey(call.name()) ? call.name() : "unknown";
            ToolOutcome outcome;
            try {
                outcome = futures.get(i).get();
            } catch (CancellationException e) {
                outcome = new ToolOutcome(errorResult(call,
                        "Tool timed out after " + settings.toolTimeout().toMillis() + " ms"), toolTag, "timeout");
            } catch (ExecutionException e) {
                outcome = new ToolOutcome(errorResult(call, describe(e.getCause())), toolTag, "error");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while collecting tool results", e);
            }
            // Counted here, once per call, so a cancelled straggler that finishes later is not
            // counted twice.
            meterRegistry.counter("arsenal.llm.tool.calls", "tool", outcome.tool(), "outcome", outcome.outcome())
                    .increment();
            results.add(outcome.block());
        }
        return results;
    }

    /**
     * A tool result plus its outcome for metrics. A failed tool still produces a result the model
     * answers from, so the HTTP response is a 200; this counter is the only signal that answers
     * were built on failed lookups.
     */
    private record ToolOutcome(BetaContentBlockParam block, String tool, String outcome) {
    }

    private ToolOutcome executeOne(BetaToolUseBlock call, Map<String, ToolCallback> tools,
            ToolContext toolContext) throws JsonProcessingException {
        ToolCallback callback = tools.get(call.name());
        if (callback == null) {
            return new ToolOutcome(errorResult(call,
                    "Unknown tool '" + call.name() + "'. Available tools: " + tools.keySet()), "unknown", "unknown_tool");
        }
        String input = SDK_JSON.writeValueAsString(call._input());
        try {
            String output = toolContext == null ? callback.call(input) : callback.call(input, toolContext);
            return new ToolOutcome(BetaContentBlockParam.ofToolResult(BetaToolResultBlockParam.builder()
                    .toolUseId(call.id())
                    .content(capToolResult(output))
                    .build()), call.name(), "success");
        } catch (RuntimeException e) {
            log.warn("Tool {} failed: {}", call.name(), e.toString());
            return new ToolOutcome(errorResult(call, describe(e)), call.name(), "error");
        }
    }

    /** Backstop for the context window: no single tool result may exceed the configured size. */
    private String capToolResult(String output) {
        if (output == null) {
            return "";
        }
        int max = settings.maxToolResultChars();
        return output.length() <= max ? output
                : output.substring(0, max) + "\n[truncated: tool result exceeded " + max + " characters]";
    }

    private static BetaContentBlockParam errorResult(BetaToolUseBlock call, String message) {
        return BetaContentBlockParam.ofToolResult(BetaToolResultBlockParam.builder()
                .toolUseId(call.id())
                .content(message)
                .isError(true)
                .build());
    }

    /**
     * Validation failures carry a message the model can act on ("customerId must look like
     * CUST-1001"). Anything else may contain internals (SQL, hostnames), so the model only sees
     * the exception type; details go to the log.
     */
    private static String describe(Throwable error) {
        Throwable root = error;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        if (root instanceof IllegalArgumentException && root.getMessage() != null) {
            return "Invalid tool call: " + root.getMessage();
        }
        return "Tool failed with " + root.getClass().getSimpleName() + ". Do not retry with the same arguments.";
    }

    // ------------------------------------------------------------------------------------------
    // Response mapping
    // ------------------------------------------------------------------------------------------

    private static String finishReason(BetaMessage message) {
        return message.stopReason().map(Object::toString).orElse("unknown");
    }

    private static ChatResponse toChatResponse(BetaMessage message, String finishReason, long inputTokens,
            long outputTokens, long cacheReadTokens, List<String> toolsInvoked, int iterations) {
        String text = message.content().stream()
                .flatMap(block -> block.text().stream())
                .map(BetaTextBlock::text)
                .collect(Collectors.joining());
        List<AssistantMessage.ToolCall> toolCalls = message.content().stream()
                .flatMap(block -> block.toolUse().stream())
                .map(call -> new AssistantMessage.ToolCall(call.id(), "function", call.name(), toJson(call._input())))
                .toList();

        Map<String, Object> properties = new HashMap<>();
        properties.put("messageId", message.id());
        properties.put("stopReason", finishReason);
        message.stopDetails().ifPresent(details -> {
            details.category().ifPresent(category -> properties.put("refusalCategory", category.toString()));
            details.explanation().ifPresent(explanation -> properties.put("refusalExplanation", explanation));
        });

        AssistantMessage output = AssistantMessage.builder()
                .content(text)
                .properties(properties)
                .toolCalls(toolCalls)
                .build();
        Generation generation = new Generation(output, ChatGenerationMetadata.builder().finishReason(finishReason).build());
        ChatResponseMetadata metadata = ChatResponseMetadata.builder()
                .id(message.id())
                .model(message.model().toString())
                .usage(new DefaultUsage(Math.toIntExact(inputTokens), Math.toIntExact(outputTokens)))
                .keyValue(METADATA_TOOLS_INVOKED, List.copyOf(toolsInvoked))
                .keyValue(METADATA_TOOL_ITERATIONS, iterations)
                .keyValue(METADATA_CACHE_READ_TOKENS, cacheReadTokens)
                .build();
        return new ChatResponse(List.of(generation), metadata);
    }

    private static String toJson(JsonValue value) {
        try {
            return SDK_JSON.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize tool input", e);
        }
    }

    /** Convenience for callers that only need the finish reason of a response. */
    public static String finishReasonOf(ChatResponse response) {
        if (response == null || response.getResult() == null || response.getResult().getMetadata() == null) {
            return "unknown";
        }
        String reason = response.getResult().getMetadata().getFinishReason();
        return reason == null ? "unknown" : reason;
    }

    /** Tool names invoked during the loop that produced {@code response}. */
    @SuppressWarnings("unchecked")
    public static List<String> toolsInvokedOf(ChatResponse response) {
        if (response == null || response.getMetadata() == null) {
            return List.of();
        }
        Object value = response.getMetadata().get(METADATA_TOOLS_INVOKED);
        return value instanceof Collection<?> c ? List.copyOf((Collection<String>) c) : List.of();
    }
}
