package com.arsenal.agentic.config;

import java.util.concurrent.ExecutorService;

import com.anthropic.client.AnthropicClient;
import com.anthropic.client.okhttp.AnthropicOkHttpClient;
import com.arsenal.agentic.concurrency.RateLimiter;
import com.arsenal.agentic.llm.AnthropicSdkChatModel;
import com.arsenal.agentic.llm.ClaudeChatOptions;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;

import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

/**
 * LLM wiring: one SDK client, one {@link ChatModel}, four purpose-built {@link ChatClient}s.
 *
 * <p>Dependency-injection notes worth saying out loud in a design review:
 * <ul>
 *   <li>{@code AnthropicClient} is a singleton because it owns an OkHttp connection pool and
 *       dispatcher. Creating one per request leaks sockets and defeats keep-alive.</li>
 *   <li>{@code ChatClient} instances are immutable once built, so they are shared singletons.
 *       Per-request state (messages, tools) lives in the request spec, never in the client.</li>
 *   <li>Each client is injected by a type-safe qualifier ({@link ChatClients}), so a consumer
 *       declares <em>which</em> behaviour it needs, not which bean name it happens to have.</li>
 * </ul>
 *
 * <p>Model choice: every client defaults to {@code claude-opus-5-5}. Depth and cost are tuned per
 * use-case through {@code effort} instead of switching models. A cheaper router model is a
 * one-line config change once measurement shows routing accuracy holds.
 */
@Configuration(proxyBeanMethods = false)
public class AiConfiguration {

    /**
     * Credentials resolve in SDK order: {@code ANTHROPIC_API_KEY}, {@code ANTHROPIC_AUTH_TOKEN},
     * then the active {@code ant auth login} profile. An explicit {@code arsenal.llm.api-key}
     * (e.g. mounted from Secret Manager) overrides them.
     */
    @Bean
    AnthropicClient anthropicClient(ArsenalProperties properties) {
        ArsenalProperties.Llm llm = properties.llm();
        AnthropicOkHttpClient.Builder builder = AnthropicOkHttpClient.builder()
                .fromEnv()
                .timeout(llm.timeout())
                .maxRetries(llm.maxRetries());
        if (StringUtils.hasText(llm.apiKey())) {
            builder.apiKey(llm.apiKey());
        }
        if (StringUtils.hasText(llm.baseUrl())) {
            builder.baseUrl(llm.baseUrl());
        }
        return builder.build();
    }

    @Bean
    AnthropicSdkChatModel claudeChatModel(AnthropicClient anthropicClient, ArsenalProperties properties,
            @Qualifier(ConcurrencyConfiguration.IO_EXECUTOR) ExecutorService ioExecutor,
            ObjectProvider<MeterRegistry> meterRegistry, RateLimiter llmAdmission,
            LlmAdmissionProperties admission) {
        ArsenalProperties.Llm llm = properties.llm();
        AnthropicSdkChatModel.Settings settings = new AnthropicSdkChatModel.Settings(
                llm.model(), llm.maxTokens(), llm.effort(), llm.maxToolIterations(), llm.toolTimeout(),
                llm.maxToolResultChars(), llm.serverSideFallbacks());
        return new AnthropicSdkChatModel(anthropicClient, settings, ioExecutor,
                meterRegistry.getIfAvailable(SimpleMeterRegistry::new), llmAdmission, admission.acquireTimeout());
    }

    @Bean
    @ChatClients.Router
    ChatClient routerChatClient(ChatModel chatModel, ArsenalProperties properties,
            ObjectProvider<ObservationRegistry> observations) {
        ArsenalProperties.Router router = properties.router();
        return build(chatModel, observations, ClaudeChatOptions.newBuilder()
                .model(router.model())
                .maxTokens(router.maxTokens())
                .effort(router.effort())
                .build());
    }

    @Bean
    @ChatClients.Agent
    ChatClient agentChatClient(ChatModel chatModel, ArsenalProperties properties,
            ObjectProvider<ObservationRegistry> observations) {
        ArsenalProperties.Llm llm = properties.llm();
        return build(chatModel, observations, ClaudeChatOptions.newBuilder()
                .model(llm.model())
                .maxTokens(llm.maxTokens())
                .effort(llm.effort())
                .build());
    }

    @Bean
    @ChatClients.Utility
    ChatClient utilityChatClient(ChatModel chatModel, ArsenalProperties properties,
            ObjectProvider<ObservationRegistry> observations) {
        return build(chatModel, observations, ClaudeChatOptions.newBuilder()
                .model(properties.router().model())
                .maxTokens(4096)
                .effort("low")
                .build());
    }

    @Bean
    @ChatClients.Synthetic
    ChatClient syntheticChatClient(ChatModel chatModel, ArsenalProperties properties,
            ObjectProvider<ObservationRegistry> observations) {
        return build(chatModel, observations, ClaudeChatOptions.newBuilder()
                .model(properties.llm().model())
                .maxTokens(properties.llm().maxTokens())
                .effort(properties.synthetic().effort())
                .build());
    }

    private static ChatClient build(ChatModel chatModel, ObjectProvider<ObservationRegistry> observations,
            ClaudeChatOptions defaults) {
        ObservationRegistry registry = observations.getIfUnique(() -> ObservationRegistry.NOOP);
        return ChatClient.builder(chatModel, registry, null, null).defaultOptions(defaults).build();
    }
}
