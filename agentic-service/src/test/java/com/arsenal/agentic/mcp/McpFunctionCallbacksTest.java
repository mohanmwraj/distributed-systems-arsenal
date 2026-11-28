package com.arsenal.agentic.mcp;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import com.arsenal.agentic.TestFixtures;
import com.arsenal.agentic.data.DocumentStore;
import com.arsenal.agentic.data.EnterpriseRepository;
import com.arsenal.agentic.data.ObjectNamePolicy;
import com.arsenal.agentic.mcp.McpFunctionCallbacks.ToolGroup;
import com.arsenal.agentic.rag.RagOrchestrator;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.ai.tool.ToolCallback;
import org.springframework.ai.tool.method.MethodToolCallbackProvider;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Exercises the tools through the same ToolCallbacks the model and MCP clients use. */
class McpFunctionCallbacksTest {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final EnterpriseRepository repository = mock(EnterpriseRepository.class);
    private final DocumentStore documentStore = mock(DocumentStore.class);
    private final RagOrchestrator rag = mock(RagOrchestrator.class);
    private ToolRegistry registry;
    private Map<String, ToolCallback> byName;

    @BeforeEach
    void setUp() {
        McpFunctionCallbacks tools = new McpFunctionCallbacks(repository, documentStore,
                new ObjectNamePolicy(List.of("docs/")), rag, TestFixtures.properties());
        ToolCallback[] callbacks = MethodToolCallbackProvider.builder().toolObjects(tools).build().getToolCallbacks();
        registry = new ToolRegistry(callbacks);
        byName = Arrays.stream(callbacks).collect(java.util.stream.Collectors.toMap(c -> c.getToolDefinition().name(), c -> c));
    }

    @Test
    void publishesStableToolNamesAndScopesThemByGroup() {
        assertThat(registry.toolNames()).containsExactly("get_customer_profile", "get_service_incidents",
                "list_documents", "read_document", "search_knowledge_base", "search_orders");
        assertThat(registry.forGroups(ToolGroup.ENTERPRISE_DATA)).extracting(c -> c.getToolDefinition().name())
                .containsExactly("get_customer_profile", "get_service_incidents", "search_orders");
        assertThat(registry.forGroups(ToolGroup.DOCUMENT_STORAGE)).extracting(c -> c.getToolDefinition().name())
                .containsExactly("list_documents", "read_document");
    }

    @Test
    void optionalParametersAreNotRequiredInTheSchema() throws Exception {
        JsonNode schema = JSON.readTree(byName.get("search_orders").getToolDefinition().inputSchema());
        assertThat(schema.get("required")).extracting(JsonNode::asText).containsExactly("customerId");
        assertThat(schema.get("properties").fieldNames()).toIterable()
                .containsExactlyInAnyOrder("customerId", "status", "limit");
    }

    @Test
    void validCallReturnsJsonTheModelCanRead() {
        when(repository.findCustomer("CUST-1001")).thenReturn(Optional.of(new EnterpriseRepository.CustomerProfile(
                "CUST-1001", "Avery Patel", "ENTERPRISE", "us-central1", new BigDecimal("1234.50"),
                OffsetDateTime.parse("2024-01-10T00:00:00Z"))));

        String result = byName.get("get_customer_profile").call("{\"customerId\":\"cust-1001\"}");

        assertThat(result).contains("\"customerId\":\"CUST-1001\"").contains("ENTERPRISE");
    }

    @Test
    void malformedArgumentsAreRejectedBeforeTouchingTheDatabase() {
        assertThatThrownBy(() -> byName.get("get_customer_profile").call("{\"customerId\":\"1 OR 1=1\"}"))
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("customerId must look like CUST-1001");
        verify(repository, never()).findCustomer(anyString());
    }

    @Test
    void orderStatusIsAllowListed() {
        assertThatThrownBy(() -> byName.get("search_orders")
                .call("{\"customerId\":\"CUST-1001\",\"status\":\"PAID'; DROP TABLE orders;--\"}"))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        verify(repository, never()).findOrders(anyString(), anyString(), anyInt());
    }

    @Test
    void pathTraversalAndOutOfScopePrefixesAreRejected() {
        assertThatThrownBy(() -> byName.get("read_document").call("{\"objectName\":\"docs/../secrets/key.json\"}"))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> byName.get("list_documents").call("{\"prefix\":\"secrets/\"}"))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        verify(documentStore, never()).readText(anyString(), anyInt());
        verify(documentStore, never()).list(anyString(), anyInt());
    }

    @Test
    void readDocumentCapsContentAndReportsTruncation() throws Exception {
        when(documentStore.readText("docs/big.md", 20_000 * 4 + 4)).thenReturn(Optional.of("x".repeat(25_000)));

        JsonNode excerpt = JSON.readTree(byName.get("read_document").call("{\"objectName\":\"docs/big.md\"}"));

        assertThat(excerpt.get("returnedChars").asInt()).isEqualTo(20_000);
        assertThat(excerpt.get("truncated").asBoolean()).isTrue();
    }
}
