package com.arsenal.agentic.router;

import java.util.List;

import com.arsenal.agentic.llm.AnthropicSdkChatModel;
import com.arsenal.agentic.llm.TokenUsage;
import com.arsenal.agentic.rag.Citation;

import org.springframework.ai.chat.model.ChatResponse;

/**
 * Outbound response. Route, tools invoked, citations and token usage are always included:
 * an agent whose decisions cannot be inspected cannot be debugged or trusted.
 */
public record AgentResponse(
        String answer,
        Route route,
        double routeConfidence,
        String routeRationale,
        boolean refused,
        String finishReason,
        List<Citation> citations,
        List<String> toolsInvoked,
        TokenUsage usage,
        long latencyMs) {

    public static AgentResponse fromChat(ChatResponse response, RouteDecision decision, List<Citation> citations) {
        String finishReason = AnthropicSdkChatModel.finishReasonOf(response);
        boolean refused = AnthropicSdkChatModel.FINISH_REASON_REFUSAL.equals(finishReason);
        String text = refused ? "The model declined to answer this request." : response.getResult().getOutput().getText();
        return new AgentResponse(text, decision.route(), decision.confidence(), decision.rationale(), refused,
                finishReason, citations, AnthropicSdkChatModel.toolsInvokedOf(response), TokenUsage.of(response), 0L);
    }

    public static AgentResponse refused(RouteDecision decision, String message, TokenUsage usage) {
        return new AgentResponse(message, decision.route(), decision.confidence(), decision.rationale(), true,
                "refused", List.of(), List.of(), usage, 0L);
    }

    AgentResponse withRoutingCost(TokenUsage routerUsage, long latencyMs) {
        return new AgentResponse(answer, route, routeConfidence, routeRationale, refused, finishReason, citations,
                toolsInvoked, usage.plus(routerUsage), latencyMs);
    }
}
