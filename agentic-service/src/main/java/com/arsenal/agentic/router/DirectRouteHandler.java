package com.arsenal.agentic.router;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import com.arsenal.agentic.config.ChatClients;

import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.chat.model.ChatResponse;
import org.springframework.stereotype.Component;

/** DIRECT: pure reasoning with no tools and no retrieval (cheapest path, no data exposure). */
@Component
class DirectRouteHandler implements RouteHandler {

    static final String SYSTEM_PROMPT = """
            You are a principal software engineer. Answer software engineering and system design questions \
            with concrete trade-offs, failure modes and numbers where they matter. Be direct and concise.
            """;

    private final ChatClient agentClient;

    DirectRouteHandler(@ChatClients.Agent ChatClient agentClient) {
        this.agentClient = agentClient;
    }

    @Override
    public Set<Route> supportedRoutes() {
        return EnumSet.of(Route.DIRECT);
    }

    @Override
    public AgentResponse handle(RoutedRequest routed) {
        ChatResponse response = agentClient.prompt()
                .system(SYSTEM_PROMPT)
                .user(routed.request().query())
                .call()
                .chatResponse();
        return AgentResponse.fromChat(response, routed.decision(), List.of());
    }
}
