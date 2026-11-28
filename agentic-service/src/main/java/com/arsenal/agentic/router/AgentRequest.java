package com.arsenal.agentic.router;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

/** Inbound request. The size cap is the first line of context-window defense. */
public record AgentRequest(@NotBlank @Size(max = 8000) String query) {
}
