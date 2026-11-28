package com.arsenal.agentic.router;

import java.util.EnumSet;
import java.util.List;
import java.util.Set;

import com.arsenal.agentic.rag.RagAnswer;
import com.arsenal.agentic.rag.RagOrchestrator;

import org.springframework.stereotype.Component;

/** KNOWLEDGE_BASE: the full RAG pipeline, no tools. */
@Component
class KnowledgeRouteHandler implements RouteHandler {

    private final RagOrchestrator rag;

    KnowledgeRouteHandler(RagOrchestrator rag) {
        this.rag = rag;
    }

    @Override
    public Set<Route> supportedRoutes() {
        return EnumSet.of(Route.KNOWLEDGE_BASE);
    }

    @Override
    public AgentResponse handle(RoutedRequest routed) {
        RagAnswer answer = rag.answer(routed.request().query(), routed.retrievalQuery());
        RouteDecision d = routed.decision();
        return new AgentResponse(answer.answer(), d.route(), d.confidence(), d.rationale(), answer.refused(),
                answer.refused() ? "refusal" : (answer.grounded() ? "grounded" : "ungrounded"),
                answer.citations(), List.of(), answer.usage(), 0L);
    }
}
