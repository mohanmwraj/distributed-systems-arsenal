package com.arsenal.agentic.router;

import java.util.Set;

/**
 * Strategy for executing one or more routes.
 *
 * <p>Spring injects every implementation as a {@code List<RouteHandler>}, and the router
 * indexes them into an {@code EnumMap}. New capabilities are added by adding a bean
 * (open/closed principle) without touching the router.
 */
public interface RouteHandler {

    Set<Route> supportedRoutes();

    AgentResponse handle(RoutedRequest request);

    /** The original request plus the router's decision. */
    record RoutedRequest(AgentRequest request, RouteDecision decision) {

        /** Retrieval-friendly rewrite when available; identifiers are preserved by the router prompt. */
        public String retrievalQuery() {
            return decision.effectiveQuery(request.query());
        }
    }
}
