package com.arsenal.agentic.llm;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.anthropic.client.AnthropicClient;
import com.anthropic.client.okhttp.AnthropicOkHttpClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.ai.chat.messages.SystemMessage;
import org.springframework.ai.chat.messages.UserMessage;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.ai.chat.prompt.Prompt;
import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.definition.ToolDefinition;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Drives the adapter against a local HTTP server that impersonates the Messages API, so the
 * exact JSON the SDK puts on the wire can be asserted. No network, no API key.
 */
class AnthropicSdkChatModelTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private static final String TOOL_USE_RESPONSE = """
            {"id":"msg_1","type":"message","role":"assistant","model":"claude-opus-5-5",
             "content":[
               {"type":"thinking","thinking":"","signature":"sig-abc-123"},
               {"type":"tool_use","id":"toolu_1","name":"get_weather","input":{"city":"Paris"}}],
             "stop_reason":"tool_use","stop_sequence":null,
             "usage":{"input_tokens":100,"output_tokens":20,"cache_read_input_tokens":40}}
            """;

    private static final String FINAL_RESPONSE = """
            {"id":"msg_2","type":"message","role":"assistant","model":"claude-opus-5-5",
             "content":[{"type":"text","text":"It is sunny in Paris."}],
             "stop_reason":"end_turn","stop_sequence":null,
             "usage":{"input_tokens":150,"output_tokens":10}}
            """;

    private static final String REFUSAL_RESPONSE = """
            {"id":"msg_3","type":"message","role":"assistant","model":"claude-opus-5-5",
             "content":[],
             "stop_reason":"refusal","stop_sequence":null,
             "usage":{"input_tokens":10,"output_tokens":1}}
            """;

    private HttpServer server;
    private final Deque<String> responses = new ArrayDeque<>();
    private final List<JsonNode> requestBodies = new CopyOnWriteArrayList<>();
    private final List<String> betaHeaders = new CopyOnWriteArrayList<>();
    private final List<String> toolInputs = new CopyOnWriteArrayList<>();
    private ExecutorService executor;
    private AnthropicClient client;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestBodies.add(JSON.readTree(exchange.getRequestBody().readAllBytes()));
            String beta = exchange.getRequestHeaders().getFirst("anthropic-beta");
            betaHeaders.add(beta == null ? "" : beta);
            byte[] body;
            synchronized (responses) {
                body = responses.removeFirst().getBytes(StandardCharsets.UTF_8);
            }
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
        executor = Executors.newVirtualThreadPerTaskExecutor();
        client = AnthropicOkHttpClient.builder()
                .apiKey("test-key")
                .baseUrl("http://127.0.0.1:" + server.getAddress().getPort())
                .maxRetries(0)
                .build();
    }

    @AfterEach
    void stopServer() {
        client.close();
        executor.shutdownNow();
        server.stop(0);
    }

    @Test
    void toolLoopReplaysThinkingBlocksVerbatimAndReturnsAllToolResultsInOneMessage() {
        responses.add(TOOL_USE_RESPONSE);
        responses.add(FINAL_RESPONSE);

        ChatResponse response = model().call(promptWithTool(weatherTool()));

        assertThat(response.getResult().getOutput().getText()).isEqualTo("It is sunny in Paris.");
        assertThat(AnthropicSdkChatModel.finishReasonOf(response)).isEqualTo("end_turn");
        assertThat(AnthropicSdkChatModel.toolsInvokedOf(response)).containsExactly("get_weather");
        assertThat(toolInputs).singleElement().satisfies(input -> assertThat(input).contains("\"city\":\"Paris\""));
        // Prompt size = input + cache reads, summed across both iterations.
        assertThat(response.getMetadata().getUsage().getPromptTokens()).isEqualTo(100 + 40 + 150);
        assertThat(response.getMetadata().getUsage().getCompletionTokens()).isEqualTo(30);

        assertThat(requestBodies).hasSize(2);
        JsonNode followUp = requestBodies.get(1);
        JsonNode messages = followUp.get("messages");
        assertThat(messages).hasSize(3);

        JsonNode assistantTurn = messages.get(1);
        assertThat(assistantTurn.get("role").asText()).isEqualTo("assistant");
        assertThat(assistantTurn.get("content").get(0).get("type").asText()).isEqualTo("thinking");
        assertThat(assistantTurn.get("content").get(0).get("signature").asText()).isEqualTo("sig-abc-123");
        assertThat(assistantTurn.get("content").get(1).get("type").asText()).isEqualTo("tool_use");

        JsonNode toolResults = messages.get(2);
        assertThat(toolResults.get("role").asText()).isEqualTo("user");
        assertThat(toolResults.get("content")).hasSize(1);
        assertThat(toolResults.get("content").get(0).get("type").asText()).isEqualTo("tool_result");
        assertThat(toolResults.get("content").get(0).get("tool_use_id").asText()).isEqualTo("toolu_1");
        assertThat(toolResults.get("content").get(0).toString()).contains("sunny");
    }

    @Test
    void requestNeverSendsSamplingParametersAndOptsIntoCurrentModelFeatures() {
        responses.add(FINAL_RESPONSE);

        model().call(promptWithTool(weatherTool()));

        JsonNode body = requestBodies.get(0);
        assertThat(body.has("temperature")).isFalse();
        assertThat(body.has("top_p")).isFalse();
        assertThat(body.has("top_k")).isFalse();
        assertThat(body.has("thinking")).isFalse();
        assertThat(body.get("model").asText()).isEqualTo("claude-opus-5-5");
        assertThat(body.get("output_config").get("effort").asText()).isEqualTo("high");
        assertThat(body.get("fallbacks").asText()).isEqualTo("default");
        assertThat(body.has("cache_control")).isTrue();
        assertThat(body.get("system").toString()).contains("You are a test assistant.");
        assertThat(body.get("tools").get(0).get("name").asText()).isEqualTo("get_weather");
        assertThat(betaHeaders.get(0)).contains("server-side-fallback-2026-07-01");
    }

    @Test
    void failingToolIsReportedToTheModelAsAnErrorResult() {
        responses.add(TOOL_USE_RESPONSE);
        responses.add(FINAL_RESPONSE);

        model().call(promptWithTool(failingTool(new IllegalArgumentException("city must be a capital"))));

        JsonNode toolResult = requestBodies.get(1).get("messages").get(2).get("content").get(0);
        assertThat(toolResult.get("is_error").asBoolean()).isTrue();
        assertThat(toolResult.toString()).contains("city must be a capital");
    }

    @Test
    void toolOutcomesAreCountedBecauseAFailedToolStillYieldsA200() {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        AnthropicSdkChatModel.Settings settings = new AnthropicSdkChatModel.Settings(
                "claude-opus-5-5", 16000, "high", 8, Duration.ofSeconds(5), 40_000, true);

        responses.add(TOOL_USE_RESPONSE);
        responses.add(FINAL_RESPONSE);
        new AnthropicSdkChatModel(client, settings, executor, meters)
                .call(promptWithTool(failingTool(new IllegalStateException("connection pool exhausted"))));
        responses.add(TOOL_USE_RESPONSE);
        responses.add(FINAL_RESPONSE);
        ChatResponse answered = new AnthropicSdkChatModel(client, settings, executor, meters)
                .call(promptWithTool(weatherTool()));

        assertThat(answered.getResult().getOutput().getText()).isEqualTo("It is sunny in Paris.");
        assertThat(meters.counter("arsenal.llm.tool.calls", "tool", "get_weather", "outcome", "error").count())
                .isEqualTo(1.0);
        assertThat(meters.counter("arsenal.llm.tool.calls", "tool", "get_weather", "outcome", "success").count())
                .isEqualTo(1.0);
    }

    @Test
    void internalToolErrorsDoNotLeakDetailsToTheModel() {
        responses.add(TOOL_USE_RESPONSE);
        responses.add(FINAL_RESPONSE);

        model().call(promptWithTool(failingTool(new IllegalStateException("password=hunter2 host=10.0.0.5"))));

        JsonNode toolResult = requestBodies.get(1).get("messages").get(2).get("content").get(0);
        assertThat(toolResult.get("is_error").asBoolean()).isTrue();
        assertThat(toolResult.toString()).contains("IllegalStateException").doesNotContain("hunter2");
    }

    @Test
    void refusalIsSurfacedAsAFinishReason() {
        responses.add(REFUSAL_RESPONSE);

        ChatResponse response = model().call(new Prompt(List.of(new UserMessage("something disallowed"))));

        assertThat(AnthropicSdkChatModel.finishReasonOf(response)).isEqualTo("refusal");
        assertThat(response.getResult().getOutput().getText()).isEmpty();
    }

    @Test
    void fallbacksAreOnlySentForModelsThatSupportThem() {
        assertThat(AnthropicSdkChatModel.supportsServerSideFallbacks("claude-opus-5-5")).isTrue();
        assertThat(AnthropicSdkChatModel.supportsServerSideFallbacks("claude-sonnet-5-5")).isTrue();
        assertThat(AnthropicSdkChatModel.supportsServerSideFallbacks("claude-haiku-5-5")).isFalse();

        responses.add(FINAL_RESPONSE);
        ClaudeChatOptions haiku = ClaudeChatOptions.newBuilder().model("claude-haiku-5-5").build();
        model().call(new Prompt(List.of(new UserMessage("hi")), haiku));

        assertThat(requestBodies.get(0).has("fallbacks")).isFalse();
        assertThat(betaHeaders.get(0)).doesNotContain("server-side-fallback");
    }

    @Test
    void everyCallIncludingEachToolIterationTakesAnAdmissionPermit() {
        responses.add(TOOL_USE_RESPONSE);
        responses.add(FINAL_RESPONSE);
        java.util.concurrent.atomic.AtomicInteger permits = new java.util.concurrent.atomic.AtomicInteger();

        model(timeout -> {
            permits.incrementAndGet();
            return true;
        }).call(promptWithTool(weatherTool()));

        assertThat(permits).hasValue(2);
        assertThat(requestBodies).hasSize(2);
    }

    @Test
    void aRejectedAdmissionIsShedAs429WithoutCallingTheProvider() {
        SimpleMeterRegistry meters = new SimpleMeterRegistry();
        AnthropicSdkChatModel.Settings settings = new AnthropicSdkChatModel.Settings(
                "claude-opus-5-5", 16000, "high", 8, Duration.ofSeconds(5), 40_000, true);
        AnthropicSdkChatModel model = new AnthropicSdkChatModel(client, settings, executor, meters,
                timeout -> false, Duration.ofMillis(10));

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> model.call(new Prompt(List.of(new UserMessage("hi")))))
                .isInstanceOf(com.arsenal.agentic.concurrency.CapacityExceededException.class);

        assertThat(requestBodies).isEmpty();
        assertThat(meters.counter("arsenal.llm.admission", "model", "claude-opus-5-5", "outcome", "rejected").count())
                .isEqualTo(1.0);
    }

    // ------------------------------------------------------------------ helpers

    private AnthropicSdkChatModel model(com.arsenal.agentic.concurrency.RateLimiter admission) {
        AnthropicSdkChatModel.Settings settings = new AnthropicSdkChatModel.Settings(
                "claude-opus-5-5", 16000, "high", 8, Duration.ofSeconds(5), 40_000, true);
        return new AnthropicSdkChatModel(client, settings, executor, new SimpleMeterRegistry(), admission,
                Duration.ofSeconds(1));
    }

    private AnthropicSdkChatModel model() {
        AnthropicSdkChatModel.Settings settings = new AnthropicSdkChatModel.Settings(
                "claude-opus-5-5", 16000, "high", 8, Duration.ofSeconds(5), 40_000, true);
        return new AnthropicSdkChatModel(client, settings, executor, new SimpleMeterRegistry());
    }

    private static Prompt promptWithTool(ToolCallback tool) {
        ClaudeChatOptions options = ClaudeChatOptions.newBuilder().build();
        options.setToolCallbacks(List.of(tool));
        return new Prompt(List.of(new SystemMessage("You are a test assistant."), new UserMessage("Weather in Paris?")),
                options);
    }

    private static final ToolDefinition WEATHER_DEFINITION = ToolDefinition.builder()
            .name("get_weather")
            .description("Current weather for a city")
            .inputSchema("""
                    {"type":"object","properties":{"city":{"type":"string"}},"required":["city"],
                     "additionalProperties":false}""")
            .build();

    private ToolCallback weatherTool() {
        return new ToolCallback() {
            @Override
            public ToolDefinition getToolDefinition() {
                return WEATHER_DEFINITION;
            }

            @Override
            public String call(String toolInput) {
                toolInputs.add(toolInput);
                return "{\"forecast\":\"sunny\"}";
            }
        };
    }

    private static ToolCallback failingTool(RuntimeException error) {
        return new ToolCallback() {
            @Override
            public ToolDefinition getToolDefinition() {
                return WEATHER_DEFINITION;
            }

            @Override
            public String call(String toolInput) {
                throw error;
            }
        };
    }
}
