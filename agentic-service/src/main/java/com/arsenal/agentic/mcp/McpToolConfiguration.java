package com.arsenal.agentic.mcp;

import org.springframework.ai.tool.ToolCallbackProvider;
import org.springframework.ai.tool.method.MethodToolCallbackProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Bridges {@code @Tool} methods to both consumers.
 *
 * <p>Spring AI's MCP server auto-configuration publishes every {@link ToolCallbackProvider} bean
 * as MCP tools, so this single bean is the entire external MCP surface. The
 * {@link ToolRegistry} is built from the same provider, so internal and external tool
 * definitions can never drift apart.
 *
 * <p>The callbacks are built here, outside {@link McpFunctionCallbacks}, on purpose. Building
 * them inside that class from {@code this} would bypass any Spring proxy wrapping it
 * (transactions, security, metrics): the classic self-invocation trap.
 */
@Configuration(proxyBeanMethods = false)
public class McpToolConfiguration {

    @Bean
    ToolCallbackProvider arsenalToolCallbackProvider(McpFunctionCallbacks tools) {
        return MethodToolCallbackProvider.builder().toolObjects(tools).build();
    }

    @Bean
    ToolRegistry toolRegistry(ToolCallbackProvider arsenalToolCallbackProvider) {
        return new ToolRegistry(arsenalToolCallbackProvider.getToolCallbacks());
    }
}
