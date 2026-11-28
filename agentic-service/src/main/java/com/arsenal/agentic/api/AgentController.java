package com.arsenal.agentic.api;

import com.arsenal.agentic.router.AgentRequest;
import com.arsenal.agentic.router.AgentResponse;
import com.arsenal.agentic.router.AgenticRouter;
import jakarta.validation.Valid;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Blocking controller on purpose: with virtual threads, straightforward imperative code scales
 * like reactive code for I/O-bound work, without the reactive debugging and stack-trace cost.
 */
@RestController
@RequestMapping("/api/v1/agent")
public class AgentController {

    private final AgenticRouter router;

    public AgentController(AgenticRouter router) {
        this.router = router;
    }

    @PostMapping("/query")
    public AgentResponse query(@Valid @RequestBody AgentRequest request) {
        return router.handle(request);
    }
}
