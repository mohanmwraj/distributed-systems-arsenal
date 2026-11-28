package com.arsenal.agentic;

import java.util.List;

import javax.sql.DataSource;

import com.arsenal.agentic.config.ArsenalProperties;
import com.arsenal.agentic.config.ChatClients;
import com.arsenal.agentic.mcp.ToolRegistry;
import com.arsenal.agentic.router.AgenticRouter;
import io.modelcontextprotocol.server.McpServerFeatures;
import org.junit.jupiter.api.Test;

import org.springframework.ai.chat.client.ChatClient;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Boots the real application context with the production application.yml, replacing only the
 * database and the vector store. It catches wiring regressions that unit tests cannot: an
 * ambiguous bean, a qualifier typo, a route without a handler, an unscoped tool, a config value
 * failing validation, or the MCP server not publishing the tools.
 */
@SpringBootTest(properties = {
        "spring.autoconfigure.exclude="
                + "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,"
                + "org.springframework.boot.autoconfigure.flyway.FlywayAutoConfiguration,"
                + "org.springframework.ai.vectorstore.pgvector.autoconfigure.PgVectorStoreAutoConfiguration,"
                + "org.springframework.ai.model.vertexai.autoconfigure.embedding.VertexAiEmbeddingConnectionAutoConfiguration,"
                + "org.springframework.ai.model.vertexai.autoconfigure.embedding.VertexAiTextEmbeddingAutoConfiguration,"
                + "org.springframework.ai.model.vertexai.autoconfigure.embedding.VertexAiMultiModalEmbeddingAutoConfiguration",
        "spring.cloud.gcp.sql.enabled=false",
        "spring.cloud.gcp.project-id=test-project",
        "arsenal.llm.api-key=test-key",
        "arsenal.storage.emulator-host=http://localhost:4443",
        "arsenal.embedding.provider=local-hashing"
})
class ApplicationContextSmokeTest {

    @MockitoBean
    DataSource dataSource;

    @MockitoBean
    VectorStore vectorStore;

    @Autowired
    ArsenalProperties properties;

    @Autowired
    ToolRegistry toolRegistry;

    @Autowired
    AgenticRouter router;

    @Autowired
    @ChatClients.Router
    ChatClient routerClient;

    @Autowired
    @ChatClients.Agent
    ChatClient agentClient;

    @Autowired
    @ChatClients.Utility
    ChatClient utilityClient;

    @Autowired
    @ChatClients.Synthetic
    ChatClient syntheticClient;

    /** Spring AI registers several tool-spec lists; the MCP server merges all of them, as we do here. */
    @Autowired
    ObjectProvider<List<McpServerFeatures.SyncToolSpecification>> mcpToolLists;

    @Test
    void contextWiresEveryComponentFromProductionConfiguration() {
        assertThat(properties.llm().model()).isEqualTo("claude-opus-5-5");
        assertThat(properties.router().minConfidence()).isEqualTo(0.55);
        assertThat(router).isNotNull();
        assertThat(List.of(routerClient, agentClient, utilityClient, syntheticClient)).doesNotHaveDuplicates();
        assertThat(toolRegistry.toolNames()).hasSize(6);
    }

    @Test
    void mcpServerPublishesExactlyTheRegisteredTools() {
        List<String> published = mcpToolLists.stream()
                .flatMap(List::stream)
                .map(spec -> spec.tool().name())
                .toList();
        // Exactly once each: a duplicate would mean two beans are publishing the same tools.
        assertThat(published).containsExactlyInAnyOrderElementsOf(toolRegistry.toolNames());
    }
}
