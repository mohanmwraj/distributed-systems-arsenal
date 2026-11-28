package com.arsenal.agentic.mcp;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import com.arsenal.agentic.config.ArsenalProperties;
import com.arsenal.agentic.data.DocumentStore;
import com.arsenal.agentic.data.EnterpriseRepository;
import com.arsenal.agentic.data.EnterpriseRepository.CustomerProfile;
import com.arsenal.agentic.data.EnterpriseRepository.OrderSummary;
import com.arsenal.agentic.data.EnterpriseRepository.ServiceIncident;
import com.arsenal.agentic.data.ObjectNamePolicy;
import com.arsenal.agentic.rag.RagOrchestrator;
import com.arsenal.agentic.rag.RetrievedChunk;

import org.springframework.ai.tool.annotation.Tool;
import org.springframework.ai.tool.annotation.ToolParam;
import org.springframework.stereotype.Component;

/**
 * The tool surface: one source of truth, exposed two ways.
 * <ul>
 *   <li><b>Internally</b>, scoped subsets go to Claude in the agent's tool loop (see
 *       {@link ToolRegistry}), and Claude acts as the router by choosing which tool to call.</li>
 *   <li><b>Externally</b>, the same callbacks are published over the Model Context Protocol
 *       (streamable HTTP at {@code /mcp}) by Spring AI's MCP server, so Claude Code, Claude
 *       Desktop or another agent can use them directly.</li>
 * </ul>
 *
 * <p><b>Tool names are a public contract.</b> They are pinned as constants rather than derived
 * from Java method names, so a refactor cannot silently break external MCP clients.
 *
 * <p><b>Every argument is untrusted.</b> Arguments are produced by the model, which may have
 * read a hostile document. Each tool validates format (allow-list regexes and enums), clamps
 * numeric limits, and throws {@link IllegalArgumentException} with a message the model can
 * act on. The adapter returns that message to the model as an {@code is_error} tool result,
 * so it can fix its arguments and retry.
 *
 * <p>Stateless and thread-safe. Tools run concurrently on virtual threads.
 */
@Component
public class McpFunctionCallbacks {

    public static final String GET_CUSTOMER_PROFILE = "get_customer_profile";
    public static final String SEARCH_ORDERS = "search_orders";
    public static final String GET_SERVICE_INCIDENTS = "get_service_incidents";
    public static final String LIST_DOCUMENTS = "list_documents";
    public static final String READ_DOCUMENT = "read_document";
    public static final String SEARCH_KNOWLEDGE_BASE = "search_knowledge_base";

    /** Least privilege: each route gets only the tool groups it needs. */
    public enum ToolGroup {
        ENTERPRISE_DATA(GET_CUSTOMER_PROFILE, SEARCH_ORDERS, GET_SERVICE_INCIDENTS),
        DOCUMENT_STORAGE(LIST_DOCUMENTS, READ_DOCUMENT),
        KNOWLEDGE_BASE(SEARCH_KNOWLEDGE_BASE);

        private final Set<String> toolNames;

        ToolGroup(String... toolNames) {
            this.toolNames = Set.of(toolNames);
        }

        public Set<String> toolNames() {
            return toolNames;
        }
    }

    public record DocumentExcerpt(String objectName, String content, int returnedChars, boolean truncated) {
    }

    public record KnowledgeHit(String source, int chunkIndex, double similarity, String excerpt) {
    }

    private static final Pattern CUSTOMER_ID = Pattern.compile("CUST-\\d{4,10}");
    private static final Pattern SERVICE_NAME = Pattern.compile("[a-z][a-z0-9-]{1,63}");
    private static final Set<String> ORDER_STATUSES =
            Set.of("PENDING", "PAID", "SHIPPED", "DELIVERED", "CANCELLED", "REFUNDED");
    private static final Map<String, Integer> SEVERITY_LEVELS = Map.of("SEV1", 1, "SEV2", 2, "SEV3", 3, "SEV4", 4);
    private static final int MAX_LOOKBACK_HOURS = 24 * 365;
    private static final int KNOWLEDGE_EXCERPT_CHARS = 1200;

    private final EnterpriseRepository repository;
    private final DocumentStore documentStore;
    private final ObjectNamePolicy namePolicy;
    private final RagOrchestrator rag;
    private final ArsenalProperties.Tools limits;

    public McpFunctionCallbacks(EnterpriseRepository repository, DocumentStore documentStore,
            ObjectNamePolicy namePolicy, RagOrchestrator rag, ArsenalProperties properties) {
        this.repository = repository;
        this.documentStore = documentStore;
        this.namePolicy = namePolicy;
        this.rag = rag;
        this.limits = properties.tools();
    }

    // ------------------------------------------------------------------ Cloud SQL tools

    @Tool(name = GET_CUSTOMER_PROFILE, description = """
            Look up one customer's profile (tier, region, lifetime value, created date) by customer ID. \
            Use when the user refers to a specific customer.""")
    public CustomerProfile getCustomerProfile(
            @ToolParam(description = "Customer ID, for example CUST-1001") String customerId) {
        String id = requireCustomerId(customerId);
        return repository.findCustomer(id)
                .orElseThrow(() -> new IllegalArgumentException("No customer exists with ID " + id));
    }

    @Tool(name = SEARCH_ORDERS, description = """
            List a customer's most recent orders, newest first, optionally filtered by status. \
            Returns order ID, status, amount, currency and timestamp.""")
    public List<OrderSummary> searchOrders(
            @ToolParam(description = "Customer ID, for example CUST-1001") String customerId,
            @ToolParam(description = "Optional status filter: PENDING, PAID, SHIPPED, DELIVERED, CANCELLED or REFUNDED",
                    required = false) String status,
            @ToolParam(description = "Maximum orders to return (default 20)", required = false) Integer limit) {
        String id = requireCustomerId(customerId);
        String normalizedStatus = null;
        if (status != null && !status.isBlank()) {
            normalizedStatus = status.strip().toUpperCase(Locale.ROOT);
            if (!ORDER_STATUSES.contains(normalizedStatus)) {
                throw new IllegalArgumentException("status must be one of " + ORDER_STATUSES);
            }
        }
        return repository.findOrders(id, normalizedStatus, clamp(limit, 20, limits.maxRows()));
    }

    @Tool(name = GET_SERVICE_INCIDENTS, description = """
            List recent production incidents for one service, newest first. Use for questions about \
            outages, reliability, or what went wrong with a service.""")
    public List<ServiceIncident> getServiceIncidents(
            @ToolParam(description = "Service name in kebab-case, for example checkout-api") String serviceName,
            @ToolParam(description = "Lowest severity to include, SEV1 (worst) to SEV4 (default SEV4, i.e. all)",
                    required = false) String minSeverity,
            @ToolParam(description = "Look-back window in hours (default 720)", required = false) Integer sinceHours) {
        if (serviceName == null || !SERVICE_NAME.matcher(serviceName.strip()).matches()) {
            throw new IllegalArgumentException("serviceName must be kebab-case, for example checkout-api");
        }
        int maxLevel = 4;
        if (minSeverity != null && !minSeverity.isBlank()) {
            Integer level = SEVERITY_LEVELS.get(minSeverity.strip().toUpperCase(Locale.ROOT));
            if (level == null) {
                throw new IllegalArgumentException("minSeverity must be one of SEV1, SEV2, SEV3, SEV4");
            }
            maxLevel = level;
        }
        int hours = clamp(sinceHours, 720, MAX_LOOKBACK_HOURS);
        OffsetDateTime since = OffsetDateTime.now(ZoneOffset.UTC).minusHours(hours);
        return repository.findIncidents(serviceName.strip(), maxLevel, since, limits.maxRows());
    }

    // ------------------------------------------------------------------ Cloud Storage tools

    @Tool(name = LIST_DOCUMENTS, description = """
            List documents in company object storage under a path prefix, for example docs/ or docs/runbooks/. \
            Returns names, sizes and update times.""")
    public List<DocumentStore.DocumentRef> listDocuments(
            @ToolParam(description = "Path prefix to list, for example docs/") String prefix) {
        return documentStore.list(namePolicy.requireAllowed(prefix.strip()), limits.maxRows());
    }

    @Tool(name = READ_DOCUMENT, description = """
            Read the text of one document from company object storage. Long documents are truncated; \
            the result says whether truncation happened.""")
    public DocumentExcerpt readDocument(
            @ToolParam(description = "Full object name as returned by list_documents") String objectName,
            @ToolParam(description = "Maximum characters to return", required = false) Integer maxChars) {
        String name = namePolicy.requireAllowed(objectName.strip());
        int cap = clamp(maxChars, limits.maxDocumentChars(), limits.maxDocumentChars());
        // Read a little more than cap bytes so we can tell whether the text was cut.
        String text = documentStore.readText(name, cap * 4 + 4)
                .orElseThrow(() -> new IllegalArgumentException("No document named " + name));
        boolean truncated = text.length() > cap;
        String content = truncated ? text.substring(0, cap) : text;
        return new DocumentExcerpt(name, content, content.length(), truncated);
    }

    // ------------------------------------------------------------------ Knowledge base tool

    @Tool(name = SEARCH_KNOWLEDGE_BASE, description = """
            Semantic search over ingested engineering documents (runbooks, ADRs, postmortems). Returns \
            the most relevant passages with their source paths.""")
    public List<KnowledgeHit> searchKnowledgeBase(
            @ToolParam(description = "Natural-language search query") String query,
            @ToolParam(description = "Number of passages to return (default 5)", required = false) Integer topK) {
        if (query == null || query.isBlank() || query.length() > 2000) {
            throw new IllegalArgumentException("query must be between 1 and 2000 characters");
        }
        List<RetrievedChunk> chunks = rag.searchChunks(query.strip(), clamp(topK, 5, 10));
        return chunks.stream()
                .map(c -> new KnowledgeHit(c.source(), c.chunkIndex(), c.similarity(),
                        c.text().length() <= KNOWLEDGE_EXCERPT_CHARS ? c.text()
                                : c.text().substring(0, KNOWLEDGE_EXCERPT_CHARS)))
                .toList();
    }

    // ------------------------------------------------------------------ validation helpers

    private static String requireCustomerId(String customerId) {
        String id = customerId == null ? "" : customerId.strip().toUpperCase(Locale.ROOT);
        if (!CUSTOMER_ID.matcher(id).matches()) {
            throw new IllegalArgumentException("customerId must look like CUST-1001");
        }
        return id;
    }

    private static int clamp(Integer requested, int defaultValue, int max) {
        int value = requested == null ? defaultValue : requested;
        return Math.max(1, Math.min(value, max));
    }
}
