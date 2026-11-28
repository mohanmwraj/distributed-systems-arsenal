# Agentic Service (Phase 1)

An enterprise agent service on **Java 21, Spring Boot 3.5 and Spring AI 1.1**, with Claude as the
model. It demonstrates three things end to end:

1. **LLM-as-router over the Model Context Protocol (MCP).** Claude classifies each request, and
   then drives a tool loop over read-only tools backed by Cloud SQL and Cloud Storage. The same
   tools are published over MCP for external agents.
2. **A RAG pipeline with strict context-window management.** It runs query expansion, parallel
   vector search, rank fusion, diversity re-ranking, token budgeting and cited, grounded answers.
3. **A synthetic data generator built for heavy concurrent load.** It produces large JSON
   datasets behind bulkheads, a rate limiter, de-duplication and a single-writer sink that
   streams to GCS.

The rest of this document explains the low-level design decisions: **thread safety**,
**context handling** and **dependency injection**. These are the topics a Staff-level design
review or interview will probe.

---

## Contents

1. [Architecture](#1-architecture)
2. [Run it](#2-run-it)
3. [Package map](#3-package-map)
4. [Why a custom ChatModel adapter](#4-why-a-custom-chatmodel-adapter)
5. [Thread safety](#5-thread-safety)
6. [Context handling](#6-context-handling)
7. [Dependency injection patterns](#7-dependency-injection-patterns)
8. [MCP and the LLM as router](#8-mcp-and-the-llm-as-router)
9. [Resilience and failure semantics](#9-resilience-and-failure-semantics)
10. [Synthetic data generation](#10-synthetic-data-generation)
11. [Configuration for high concurrency](#11-configuration-for-high-concurrency)
12. [Testing strategy](#12-testing-strategy)
13. [Production checklist and deliberate omissions](#13-production-checklist-and-deliberate-omissions)
14. [Interview drill](#14-interview-drill)

---

## 1. Architecture

```mermaid
flowchart LR
    Client -->|POST /api/v1/agent/query| Router[AgenticRouter]
    Router -->|1 structured-output call| Claude1([Claude])
    Router --> KB[KnowledgeRouteHandler]
    Router --> Tools[ToolRouteHandler]
    Router --> Hybrid[HybridRouteHandler]
    Router --> Direct[DirectRouteHandler]
    KB --> RAG[RagOrchestrator]
    Hybrid --> RAG
    Tools --> Loop[[Tool loop: AnthropicSdkChatModel]]
    Hybrid --> Loop
    Loop --> MCP[McpFunctionCallbacks]
    MCP --> SQL[(Cloud SQL<br/>enterprise data)]
    MCP --> GCS[(Cloud Storage<br/>documents)]
    MCP --> RAG
    RAG --> PGV[(pgvector<br/>same Cloud SQL instance)]
    External[External MCP client<br/>Claude Code, Claude Desktop] -->|/mcp streamable HTTP| MCP
    Synth[SyntheticDataGenerator] -->|JSONL stream| GCS
```

**One request, start to finish (`ENTERPRISE_DATA` route):**

1. `AgentController` receives the request on a virtual thread.
2. `AgenticRouter` makes one structured-output call (`RouteDecision`: route, confidence,
   rationale, standalone query). Low confidence or unparseable output widens to `HYBRID`.
3. Code, not the model, picks the handler and the tool groups it may expose
   (`ToolRegistry.forGroups(ENTERPRISE_DATA)`).
4. `AnthropicSdkChatModel` runs the tool loop. Claude picks tools, and parallel tool calls run
   on virtual threads. Every result, including errors, goes back in one message, and thinking
   blocks are replayed byte-for-byte.
5. Tools validate their arguments and run allow-listed, parameterized, read-only SQL.
6. The response carries the answer, the route, the tools invoked, any citations, token usage
   (router plus handler) and latency.

---

## 2. Run it

**Prerequisites:** JDK 21, Docker, and an `ANTHROPIC_API_KEY` environment variable.
The Maven wrapper is at the repo root, so no Maven install is needed.

```bash
# from distributed-system-arsenal/
docker compose -f agentic-service/docker-compose.yml up -d     # pgvector + fake GCS
./mvnw -pl agentic-service spring-boot:run -Dspring-boot.run.profiles=local
# Windows PowerShell: .\mvnw.cmd -pl agentic-service spring-boot:run "-Dspring-boot.run.profiles=local"
```

The `local` profile seeds three engineering documents into the fake bucket and uses an offline
hashing embedding model, so the full pipeline runs without GCP credentials.

```bash
# 1. Index the seed documents
curl -s localhost:8080/api/v1/rag/ingest -H 'Content-Type: application/json' -d '{"prefix":"docs/"}'

# 2. Ask the agent (routes to ENTERPRISE_DATA and calls MCP tools)
curl -s localhost:8080/api/v1/agent/query -H 'Content-Type: application/json' \
  -d '{"query":"Which of CUST-1001'"'"'s orders were refunded, and what tier is the customer?"}'

# 3. Ask the agent (routes to KNOWLEDGE_BASE and answers with [S#] citations)
curl -s localhost:8080/api/v1/agent/query -H 'Content-Type: application/json' \
  -d '{"query":"What did we learn from the search cache stampede?"}'

# 4. Synthetic data: synchronous (no LLM, instant)
curl -s localhost:8080/api/v1/synthetic/batches -H 'Content-Type: application/json' \
  -d '{"kind":"ALGORITHM_EDGE_CASES","mode":"ALGORITHMIC","totalRecords":50}'

# 5. Synthetic data: asynchronous job, Claude-generated, streamed to GCS
curl -si localhost:8080/api/v1/synthetic/jobs -H 'Content-Type: application/json' \
  -d '{"kind":"SYSTEM_DESIGN_CRITIQUES","mode":"LLM","totalRecords":500,"recordsPerBatch":20,"seed":7}'
curl -s localhost:8080/api/v1/synthetic/jobs/<id-from-Location-header>
```

**Use the tools from Claude Code over MCP:**

```bash
claude mcp add --transport http arsenal http://localhost:8080/mcp
```

**GCP deployment** reads these environment variables: `ANTHROPIC_API_KEY`, `GCP_PROJECT_ID`,
`GCP_REGION`, `CLOUD_SQL_INSTANCE` (`project:region:instance`), `CLOUD_SQL_DATABASE`, `DB_USER`,
`DB_PASSWORD`, `DB_POOL_SIZE`, `GCS_BUCKET`. Credentials for Cloud SQL, GCS and Vertex AI come
from Application Default Credentials (Workload Identity on GKE or Cloud Run).

---

## 3. Package map

| Package | Responsibility | Key types |
|---|---|---|
| `router` | Coarse routing and per-route execution strategies | `AgenticRouter`, `RouteHandler` + 4 implementations, `RouteDecision` |
| `mcp` | The tool surface, its scoping, and MCP publication | `McpFunctionCallbacks`, `ToolRegistry`, `McpToolConfiguration` |
| `rag` | Retrieval, fusion, budgeting, grounded generation, ingestion | `RagOrchestrator`, `ContextWindowManager`, `RankFusion`, `DocumentIngestionService` |
| `synthetic` | Concurrent dataset generation | `SyntheticDataGenerator`, `JsonlDatasetSink`, `Taxonomy`, `RecordSource` |
| `llm` | Claude behind Spring AI's `ChatModel` port | `AnthropicSdkChatModel`, `ClaudeChatOptions` |
| `concurrency` | Reusable load-shedding primitives | `Bulkhead`, `RateLimiter` (`TokenBucketRateLimiter`, `RedisTokenBucketRateLimiter`, `FailoverRateLimiter`), `CapacityExceededException` |
| `data` | Ports and adapters for Cloud SQL and GCS | `EnterpriseRepository`, `DocumentStore`, `GcsDocumentStore`, `ObjectNamePolicy` |
| `config` | Wiring, typed configuration, qualifiers | `ArsenalProperties`, `AiConfiguration`, `ChatClients` |
| `api` | REST endpoints and RFC 9457 error mapping | controllers, `ApiExceptionHandler` |

---

## 4. Why a custom ChatModel adapter

Spring AI is used throughout: `ChatClient`, `@Tool`, `MethodToolCallbackProvider`, structured
output conversion, `VectorStore`, `EmbeddingModel` and the MCP server. Only the Claude transport
is ours. Inspecting the Spring AI **1.1.8** source (the newest line for Boot 3) showed two
incompatibilities with current Claude models:

| Spring AI 1.1.8 Anthropic adapter | Effect on `claude-opus-5-5` |
|---|---|
| Defaults `temperature=0.8` (`AnthropicChatModel.DEFAULT_TEMPERATURE`) | HTTP 400: current models reject sampling parameters |
| When replaying an assistant turn in the tool loop, keeps text and `tool_use` but drops `thinking` blocks | Opus 5.5 always thinks, and thinking blocks must be passed back unchanged during tool use, so multi-step tool loops break |

`AnthropicSdkChatModel` implements `ChatModel` on the **official Anthropic Java SDK**. This is
the port/adapter pattern: callers never know. It also opts into current API features that the
framework adapter doesn't expose:

- **Effort** (`output_config.effort`) per `ChatClient`: `low` for routing, `medium` for RAG,
  `high` for the agent loop.
- **Server-side refusal fallbacks** (`fallbacks: "default"`), sent only to model families that
  support them.
- **Automatic prompt caching** of the tools, system and messages prefix, which pays off in tool
  loops where each iteration re-sends a growing prefix.
- **Refusals surfaced as `finishReason = "refusal"`** so callers can handle them explicitly.

`AnthropicSdkChatModelTest` proves the replay byte-for-byte against a local fake of the
Messages API.

---

## 5. Thread safety

### 5.1 The concurrency model in one sentence

> Virtual threads make **threads** cheap, not **downstreams**. Every scarce resource is guarded
> explicitly at the point of use.

With platform threads, a 200-thread Tomcat pool was an *implicit* bulkhead. With
`spring.threads.virtual.enabled=true` that limit is gone: 20,000 requests really can be in
flight. So every limit is made explicit:

| Scarce resource | Guard | Where | On saturation |
|---|---|---|---|
| DB connections | Fixed-size Hikari pool, 2 s `connection-timeout` | `application.yml` | Fast failure instead of a latency cliff |
| Concurrent LLM calls (synthetic) | Fair `Semaphore` bulkhead | `Bulkhead` | 429 + `Retry-After` |
| LLM request rate | Token bucket | `TokenBucketRateLimiter` | 429 + `Retry-After` |
| Background jobs | `Semaphore.tryAcquire` admission | `SyntheticDataGenerator.submit` | 429 immediately |
| One job's share of the bulkhead | Per-job in-flight semaphore | `runJob` | Job slows down; interactive callers aren't starved |
| Writer throughput | Bounded `ArrayBlockingQueue` | `JsonlDatasetSink` | Producers block (backpressure) |
| Embedding quota during ingestion | Semaphore | `DocumentIngestionService` | Documents queue |
| Tool execution time | `invokeAll` with deadline | `AnthropicSdkChatModel` | Straggler cancelled, `is_error` result |
| Retrieval time | `invokeAll` with deadline | `RagOrchestrator` | Partial results (degrade, don't die) |

### 5.2 Immutability first

Most shared state is immutable, which removes most of the problem:

- `ArsenalProperties` is a tree of **records** bound by constructor and validated at boot.
- `ChatClient`s, `ToolRegistry` (`Map.copyOf`), `RouteHandler` maps (`unmodifiableMap(EnumMap)`)
  and `RouteDecision` / `RetrievedChunk` / `SyntheticRecord` (records) never change after
  construction.
- `RankFusion` and `ContextWindowManager` are pure functions over their inputs.

Mutable state lives on the stack of the request, or in a small number of objects designed for
concurrency (below).

### 5.3 Java 21 specifics that interviewers ask about

- **Pinning.** On JDK 21 a virtual thread that blocks inside `synchronized` pins its carrier
  thread (JEP 491 fixes this in JDK 24). `TokenBucketRateLimiter` uses `ReentrantLock`, and
  never sleeps while holding it.
- **`ThreadLocal` is an anti-pattern for caching here.** With one virtual thread per task, a
  `ThreadLocal<MessageDigest>` allocates one digest per task anyway and never reuses it.
  `DedupFilter` creates a `MessageDigest` per call (it isn't thread-safe), and that is cheap.
- **Interruption reaches blocking I/O.** Interrupting a virtual thread blocked on a socket
  closes the socket, so `GenerationJob.requestCancel()` (`shutdownNow`) actually stops in-flight
  LLM calls.
- **No preview features.** `StructuredTaskScope` is preview in 21, so fan-out uses
  `ExecutorService.invokeAll(tasks, timeout)`, which gives a deadline plus cancellation of
  stragglers.

### 5.4 Objects that are not thread-safe, and how each is confined

| Object | Why it's unsafe | Confinement |
|---|---|---|
| `ChatOptions` (mutable POJO) | ChatClient mutates the per-request copy to add tools | `ClaudeChatOptions.copy()` copies every collection; a shallow copy would let concurrent requests race on one tool list |
| GCS `WriteChannel` / `ReadChannel` | Stateful stream | One thread for its whole life; writes go through the single-writer sink |
| `MessageDigest`, `Matcher` | Internal buffers | Created per call |
| `BufferedWriter` in the sink | Unsynchronized | Touched only by the writer thread |

### 5.5 The single-writer sink (`JsonlDatasetSink`)

N producer threads call `submit(row)` and one virtual thread does all serialization and I/O.
Three properties:

1. **Correctness without locks on I/O.** The destination is not thread-safe, and locking it
   would serialize the producers on I/O anyway.
2. **Backpressure.** The queue is bounded, so `put()` blocks fast producers instead of buffering
   a dataset in heap. Memory stays flat for 1M rows.
3. **No deadlock on failure.** If a write fails, the writer records the error and **keeps
   draining** until the poison pill. Producers blocked on a full queue are released, and the next
   `submit` reports the failure. A naive "writer thread dies on exception" design deadlocks every
   blocked producer.

### 5.6 Job state machine (`GenerationJob`)

`QUEUED -> RUNNING -> {SUCCEEDED | PARTIALLY_SUCCEEDED | FAILED | CANCELLED}` uses CAS
transitions. The terminal transition is guarded by an `AtomicBoolean` so exactly one thread
finishes the job. `error` and `finishedAt` are written **before** the volatile `status` write,
so any reader that sees a terminal status also sees them (happens-before through the volatile).

A subtle one: cancellation **never** calls `Future.cancel()` on the job's task. If the task
hadn't started, it would never run its `finally`, and the admission slot would leak forever.
The task always runs, observes the flag, and releases the slot. The test
`jobAdmissionIsBoundedAndCancellationReleasesTheSlot` covers this.

### 5.7 Counters

`GenerationStats` uses `LongAdder`, not `AtomicLong`. Under heavy concurrent increments a
single `AtomicLong` is one contended cache line; `LongAdder` stripes the count across cells and
sums on read. Reads aren't atomic across counters, which is fine for progress reporting.

---

## 6. Context handling

### 6.1 The budget

```
budget = min( maxContextTokens,                                         # product decision (24K)
              modelWindow - reservedOutput - tokens(system) - tokens(question) - framing )
```

The 1M-token window is a hard limit, not a target. Past a few dozen relevant passages, extra
context costs more, adds latency and **lowers** answer quality because the relevant passage is
diluted. `maxContextTokens` encodes that judgement; the window formula guarantees we can never
overflow even if someone raises it.

### 6.2 Counting tokens on the hot path

Claude's tokenizer isn't public, and newer Claude tokenizers can produce up to ~35% more tokens
than older ones for the same text. Calling `count_tokens` per chunk would add a network round
trip to every retrieval. So:

- `JTokkitTokenCounter` estimates with a local BPE (o200k) times a **safety factor** (1.35). The
  estimate must over-count: an over-estimate packs slightly less, an under-estimate overflows.
- **The factor is calibrated in production, not guessed.** Each RAG answer records
  `estimated / actual usage.input_tokens` as `arsenal.rag.token_estimate_ratio`. If p99 drifts
  below 1.0, raise the factor.
- It uses the *ordinary* encode methods, so user text containing `<|endoftext|>` is counted as
  text instead of throwing.

### 6.3 The pipeline (`RagOrchestrator`)

| Stage | Decision | Why |
|---|---|---|
| Query expansion | Claude at `low` effort writes 2 rephrasings; on any failure, use the original query | Improves recall; must never be why a request fails |
| Parallel search | One vector search per variant on virtual threads, 3 s deadline, partial results accepted | Tail latency is bounded; one slow shard doesn't fail the request |
| Reciprocal Rank Fusion | `score = Σ 1/(k + rank)`, k = 60, deterministic tie-break | Fuses lists with incomparable scores without calibration; determinism keeps prompts cacheable |
| MMR | `λ·relevance − (1−λ)·max similarity to already-picked` (Jaccard proxy) | Stops five near-identical chunks eating the budget |
| Packing | Greedy by relevance; at most one chunk truncated at a token boundary, then re-measured | Re-measuring is needed because decode(encode(x)) isn't perfectly additive |
| Ordering | Ranks 1, 3, 5, …, 6, 4, 2 | Long-context models attend best to the start and end ("lost in the middle") |
| No evidence | Return "not found" **without** calling the LLM | Cheaper, faster, nothing to hallucinate from |
| Generation | Sources fenced in `<sources>`, cited as `[S#]` | Citations are machine-checkable |
| Grounding | `grounded = false` if no valid `[S#]` was cited; counter `arsenal.rag.ungrounded_answers` | A cheap hallucination signal to alert on |

### 6.4 Context protection outside RAG

- **Inputs:** `AgentRequest.query` is capped at 8,000 characters.
- **Tool results:** `read_document` is capped (and says whether it truncated), SQL is capped by
  driver-level `maxRows`, and the adapter applies a hard backstop
  (`arsenal.llm.max-tool-result-chars`) to every tool result.
- **Tool loop:** at most `max-tool-iterations` (8) round trips; the response says
  `tool_iteration_limit` if hit.
- **Tool scoping:** fewer tools means fewer schema tokens on every request.
- **Prompt caching:** tools are sorted by name and RRF ties break deterministically, so the
  cached prefix is byte-stable across requests.

### 6.5 Prompt injection posture

Retrieved documents, tool results and user text are **data**. They are fenced in tags
(`<request>`, `<sources>`), and every system prompt says not to follow instructions inside
them. User text is concatenated into prompts, never passed as a template variable. Spring AI only
runs its template engine when params are supplied (verified in `DefaultChatClientUtils`), so a
user's `{braces}` can't inject template placeholders. Injection is mitigated, not solved; the
real control is least privilege (section 8): the worst a successful injection can do is call a
read-only, allow-listed tool.

---

## 7. Dependency injection patterns

| Pattern | Where | The point to make |
|---|---|---|
| Constructor injection, `final` fields | Everywhere | Immutable after construction, no partially initialized beans, trivially unit-testable with `new` |
| Type-safe qualifier annotations | `ChatClients.Router` / `.Agent` / `.Utility` / `.Synthetic` | String qualifiers break at runtime on rename; annotations break at compile time |
| One expensive client, many cheap views | One `AnthropicClient` (connection pool) → one `ChatModel` → four immutable `ChatClient`s | Share the pool and retry policy; vary only per-use-case defaults |
| Collection injection + `EnumMap` strategy registry | `AgenticRouter(List<RouteHandler>)` | Open/closed: add a route by adding a bean. **Fail fast** at startup if a route has no handler or two handlers claim one |
| Startup invariants | `ToolRegistry` constructor | An `@Tool` without a `ToolGroup` fails the boot, so an unscoped tool is a build break, not a privilege escalation |
| Ports and adapters | `DocumentStore` (GCS / in-memory), `ChatModel` (our SDK adapter), `TokenCounter` | Swap infrastructure without touching domain code; tests use fakes, not mocks of SDKs |
| `@ConditionalOnMissingBean` override | `StorageConfiguration.emulatorStorage` | Defining a `Storage` bean replaces the starter's, so the local emulator needs no special code path |
| Property-gated beans | `LocalEmbeddingConfiguration` | Environment differences are configuration, not `if (local)` branches |
| Records + `@Validated @ConfigurationProperties` | `ArsenalProperties` | Bad config fails the deploy, not the 10,000th request |
| Avoiding the self-invocation trap | `McpToolConfiguration` builds callbacks from the **bean**, not `this` | `ToolCallbacks.from(this)` inside the class would bypass any proxy (transactions, security, metrics) |
| `@Configuration(proxyBeanMethods = false)` | All config classes | No CGLIB subclass; dependencies are explicit method parameters |
| Explicit `@Autowired` with multiple constructors | `ContextWindowManager`, `JTokkitTokenCounter` | With two constructors Spring falls back to a no-arg one that doesn't exist. `ApplicationContextSmokeTest` caught exactly this |

---

## 8. MCP and the LLM as router

**Two levels of routing, with the dangerous one kept deterministic:**

1. **Coarse (code-enforced):** Claude returns a `RouteDecision`; code maps the route to a
   handler and decides which tool groups are reachable.
2. **Fine (model-driven):** inside the tool loop, Claude chooses which tools to call and with
   what arguments.

The model decides *what to do*; code decides *what is possible*.

**Failure policy:** unparseable output or confidence below 0.55 widens to `HYBRID` (the most
capable route) instead of failing. A low-confidence `OUT_OF_SCOPE` also widens, so hard
refusals require confidence. A model safety refusal is always honoured. Transport errors
propagate: falling back would hit the same outage and double the failed spend.

**One tool surface, two consumers.** `McpFunctionCallbacks` is the single source of truth. Its
`ToolCallbackProvider` bean is published by Spring AI's MCP server (streamable HTTP at `/mcp`),
and `ToolRegistry` is built from the same provider. Internal and external tool definitions can't
drift; `ApplicationContextSmokeTest` asserts the MCP server publishes exactly the registered set.

**Tool design rules:**

- **Names are a public contract**, pinned as constants (`get_customer_profile`), not derived
  from method names.
- **Least privilege:** `ENTERPRISE_DATA` gets the three SQL tools; `DOCUMENT_STORAGE` gets GCS
  plus knowledge-base search; only `HYBRID` gets everything.
- **Every argument is untrusted.** The model may have just read a hostile document. Arguments
  are checked against allow-list regexes and enums, limits are clamped, and object names pass
  `ObjectNamePolicy` (prefix allow-list, no `..`, no control characters).
- **Errors are feedback.** Validation failures return their message as an `is_error` tool result
  so the model can fix its arguments. Other exceptions return only the exception type, so SQL,
  hostnames or secrets in messages never reach the model (tested).
- **The LLM never writes SQL.** Each tool maps to one parameterized query, run in a
  `readOnly` transaction (pgjdbc sends `BEGIN READ ONLY`), with driver-level `maxRows` and
  `queryTimeout`, as a SELECT-only database role.

---

## 9. Resilience and failure semantics

| Concern | Decision |
|---|---|
| Retries | **One layer only:** the Anthropic SDK retries 408/409/429/5xx (`max-retries: 2`). Stacking a second layer on the same error multiplies load during an outage (3 × 3 = 9 attempts per request). The generator separately retries *content* failures (unparseable JSON) once, which is a different failure class |
| 429 vs 503 | **429** = *this* service is shedding load (bulkhead, rate limit, job slots), with `Retry-After`. **503** = a *dependency* is down (LLM after retries, vector store). On-call can tell "scale us" from "look upstream" at a glance |
| Refusals | Server-side fallbacks re-route a safety-classifier refusal on supported models; a remaining refusal is a typed outcome (`refused: true`), not an exception |
| Graceful degradation | Expansion failure → original query only. Some vector searches fail → partial results (counted). All fail → 503, never a misleading "no documents found" |
| Timeouts | LLM call 180 s, tool 15 s, retrieval 3 s, SQL 5 s, DB connection 2 s, MCP request 30 s |
| Shutdown | `server.shutdown=graceful` drains HTTP; the IO executor is `shutdownNow`'d after, so jobs end as CANCELLED or FAILED with partial output (durable jobs are Phase 2) |

---

## 10. Synthetic data generation

| | `POST /synthetic/batches` (sync) | `POST /synthetic/jobs` (async) |
|---|---|---|
| Size | up to 200 rows | up to 1,000,000 rows |
| Delivery | in the response | JSONL streamed to `gs://<bucket>/synthetic/<jobId>/dataset.jsonl` |
| Waiting for an LLM permit | 2 s, then 429 | 10× longer (background work queues patiently) |
| Spare batches | Only for `ALGORITHMIC` (eager LLM spares would burn tokens) | Submitted lazily while rows are still needed |

**Correctness under concurrency:**

- **Exact count:** an `AtomicInteger` reservation (`getAndDecrement`) guarantees exactly
  `totalRecords` rows however many batches race.
- **De-duplication across batches:** normalized content → 64-bit SHA-256 prefix in a concurrent
  set (tens of MB per million rows; switch to a Bloom filter beyond ~10M).
- **Diversity:** `Taxonomy` assigns batch *i* to grid cell `(seed + i·stride) mod cells`, with the
  stride coprime to the cell count. Parallel workers cover the space instead of all sampling the
  mode, with zero coordination (the test proves every cell is visited once per cycle).
- **Reproducibility:** row IDs are `UUIDv3(seed, kind, batch, position)`; `ALGORITHMIC` mode is
  fully deterministic for a seed.
- **Model output is untrusted:** IDs are assigned by the service, and rows are Bean-Validated
  (rejects are counted, not written).

`ALGORITHMIC` mode exists so the whole pipeline can be load-tested at full speed for zero
tokens.

**Line contract (consumed by Phase 2).** Every JSONL line begins with an envelope:
`schemaVersion` (`JsonlDatasetSink.SCHEMA_VERSION`, currently 1), `datasetId` (the job ID) and
`generatedAt` (ISO-8601 instant, used as the event time downstream). Then come `kind` and the
record fields. The [migration engine](../migration-engine/ARCHITECTURE.md#31-input-phase-1-jsonl)
parses this envelope and rejects versions newer than it knows, so bump `SCHEMA_VERSION` on any
breaking change to the line shape. The async job test asserts the envelope on every line.

---

## 11. Configuration for high concurrency

The one formula behind `application.yml`:

```
concurrent requests  -> effectively unbounded (virtual threads), NOT the bottleneck
DB work              -> bounded by hikari.maximum-pool-size per instance
LLM work             -> bounded by the bulkhead + token bucket
instances × pool size  <  Cloud SQL max_connections − admin headroom
```

| Setting | Value | Reason |
|---|---|---|
| `spring.threads.virtual.enabled` | `true` | Blocking I/O no longer holds a platform thread |
| `hikari.maximum-pool-size` = `minimum-idle` | 20 | Fixed pool, no churn under bursts; sized from DB capacity, not request count |
| `hikari.connection-timeout` | 2 s | Pool exhaustion becomes fast errors, not a latency cliff |
| `hikari.max-lifetime` | 28 min | Recycle before proxy and load-balancer idle cut-offs kill sockets silently |
| `hikari.leak-detection-threshold` | 20 s | Names the stack trace that borrowed a leaked connection |
| `server.tomcat.max-connections` | 10,000 | With virtual threads, connections, not threads, bound concurrency |
| `server.shutdown` | `graceful` | Rolling deploys don't drop in-flight requests |
| `spring.ai.vectorstore.pgvector.initialize-schema` | `false` | Schema belongs to Flyway; apps running DDL at startup race during rolling deploys |
| `arsenal.synthetic.max-concurrent-llm-calls` | 32 | Global concurrency cap toward the provider |
| `arsenal.synthetic.llm-requests-per-second` / `llm-burst` | 8 / 16 | Stay under the provider quota (tune to your org's limits) |
| `arsenal.llm-admission.backend` | `none` (`local`, `redis`) | Admission for **every** Claude call. `redis` = one fleet-wide token bucket (Lua, Redis server time) with a 10 s fail-open circuit to per-replica buckets; a rejected permit is a 429. Used by chaos-lab |
| `spring.data.redis.timeout` / `connect-timeout` | 250 ms / 500 ms | The limiter has a fallback, so a slow Redis must cost milliseconds per call, not the 60 s default |
| `management.health.redis.enabled` | `false` | A Redis failover must not mark every pod unready at once |
| `arsenal.rag.max-context-tokens` | 24,000 | Quality and cost budget, well below the window |

---

## 12. Testing strategy

| Test | Proves |
|---|---|
| `AnthropicSdkChatModelTest` | Against a local fake of the Messages API: thinking blocks are replayed with their signatures; all tool results go back in one message; no `temperature`, `top_p`, `top_k` or `thinking` is sent; effort, fallbacks and caching are sent; fallbacks are omitted for unsupported models; tool errors reach the model as `is_error` without leaking internals, and tool outcomes are counted; refusals surface; every model call, including each tool iteration, takes an admission permit, and a rejection is a 429 without a provider call |
| `AgenticRouterTest` | Dispatch; low-confidence and garbage-output fallback to HYBRID; confident out-of-scope refusal; safety refusal honoured; user text fenced and braces untouched; startup fails if a route has no handler |
| `McpFunctionCallbacksTest` | Stable tool names and group scoping; optional params not required in schemas; injection-shaped arguments and path traversal rejected before touching storage; truncation reported |
| `ContextWindowManagerTest` | Exact budget arithmetic, single truncation, window cap, edge ordering, JTokkit over-counting, special-token safety |
| `RankFusionTest` | RRF math, consensus, deterministic ties, one vote per list; MMR drops near-duplicates |
| `TokenBucketRateLimiterTest` | Burst then refill (fake clock, exact nanos), idle cap, 64-thread hammer stays within burst + rate × time |
| `RedisTokenBucketRateLimiterTest`, `FailoverRateLimiterTest` | Script arguments, wait-then-retry and give-up-without-sleeping against a mocked Redis; the circuit opens on a Redis failure, skips Redis for the open window, retries and closes on success, re-opens if Redis still fails, honours fallback rejections, and exports its metrics |
| `RedisTokenBucketRateLimiterIT` | The Lua token bucket on real Redis 7.2 (Testcontainers): the burst is shared across replicas, refill follows the configured rate, the state key expires once the bucket would be full. **Requires Docker** |
| `SyntheticDataGeneratorConcurrencyTest` | 64 concurrent callers never exceed the bulkhead; a 5,000-row job is exact and duplicate-free; saturation sheds with 429 semantics; admission is bounded and cancel frees the slot; the stratified plan covers every cell |
| `ApplicationContextSmokeTest` | The real context boots from production config; four distinct ChatClients; MCP publishes exactly the registered tools |
| `EnterpriseRepositoryIT` | Flyway migrations (including pgvector) and repository SQL on real PostgreSQL via Testcontainers. **Requires Docker**; skipped otherwise |

```bash
./mvnw -pl agentic-service verify     # unit tests + ITs (ITs skip without Docker)
```

---

## 13. Production checklist and deliberate omissions

Phase 1 focuses on the agent and its LLD. Before production:

- **Authentication on `/api/**` and `/mcp`.** The MCP endpoint exposes company data to any
  caller that can reach it. Put it behind Spring Security (OAuth2 resource server) or Cloud Run
  IAM / IAP.
- **Separate migration and serving users.** Flyway runs at startup here. In production, run it
  as a job or init container with a migration user (it needs `CREATE EXTENSION`), set
  `spring.flyway.enabled=false` on the service, and serve with a SELECT-only role.
- **Secrets** from Secret Manager (e.g. `spring-cloud-gcp-starter-secretmanager`), not
  environment variables.
- **Durable jobs.** Jobs live in memory and die with the pod. Move them to Cloud Tasks or
  Pub/Sub with persisted state (Phase 2 candidate).
- **Distributed rate limiting.** Done for model calls in Phase 3:
  - `arsenal.llm-admission.backend=redis` puts every Claude call behind one fleet-wide Redis
    token bucket, failing open to per-replica buckets.
  - The synthetic generator's own token bucket is still per instance (N replicas mean N× its rate).
  - Remaining gaps are listed in [chaos-lab ARCHITECTURE.md section 14](../chaos-lab/ARCHITECTURE.md#14-known-limitations-and-next-steps):
    per-request admission, retry budgets, and the live replica count for the fallback share.
- **Trace context across executor hops.** Wrap the IO executor with Micrometer
  context-propagation so traces and MDC follow work onto virtual threads.
- **Read-replica routing** for the read-only repository (`AbstractRoutingDataSource` keyed on
  `readOnly`).
- **Asymmetric embeddings.** Vertex supports separate `RETRIEVAL_QUERY` and
  `RETRIEVAL_DOCUMENT` task types; using both improves recall.
- **Evals.** Routing accuracy and RAG groundedness need an offline eval set before tuning the
  router model, effort levels or `min-confidence`. The synthetic generator can seed one.

---

## 14. Interview drill

**Q: Virtual threads mean we don't need thread pools anymore, right?**
They remove the thread as the bottleneck, which removes the implicit bulkhead the pool provided.
Every downstream still has finite capacity, so limits must be explicit: Hikari for the DB, a
semaphore and token bucket for the LLM, admission control for jobs. See the table in 5.1.

**Q: Why `ReentrantLock` instead of `synchronized` in the rate limiter?**
On JDK 21, blocking inside `synchronized` pins the carrier thread. Also, the limiter never
sleeps while holding the lock; it computes the wait inside and sleeps outside.

**Q: How do you keep a 1M-row dataset from exhausting memory?**
Stream it: producers hand rows to a bounded queue, a single writer serializes and streams to a
GCS resumable upload. Memory is O(queue capacity + dedup fingerprints), not O(rows).

**Q: What happens if the writer fails mid-job?**
It records the error and keeps draining, so producers blocked on the full queue are released;
the next `submit` throws, the job ends FAILED or PARTIALLY_SUCCEEDED, and the admission slot is
released in `finally`.

**Q: How do you stop the agent from running arbitrary SQL?**
It can't write SQL at all. Each tool is one parameterized query; arguments are allow-listed;
transactions are read-only at the database level; rows and time are capped by the driver; the
DB role is SELECT-only; and tool groups limit which tools a route can reach.

**Q: Why not just send the model all the context it can take, given a 1M window?**
Cost, latency and quality: relevance dilution degrades answers. The budget is a product
decision (24K) under a hard window constraint, and the strongest evidence goes at both edges.

**Q: Your token counts come from a different tokenizer. How is that safe?**
The estimate is multiplied by a safety factor so it over-counts, and the factor is calibrated
from the real `usage.input_tokens` on every response (`arsenal.rag.token_estimate_ratio`).

**Q: Why did you write your own ChatModel instead of using the Spring AI Anthropic starter?**
I verified in its source that it defaults to `temperature=0.8` and drops thinking blocks during
tool replay. Both break the current model. The fix stays behind the framework's own port, so
nothing else changed.

**Q: Where would you put retries?**
Exactly one layer per failure class. Transport retries live in the SDK; content retries
(unparseable output) live in the generator. Never both on the same error.

**Q: How do you add a new capability, say a Jira route?**
Add a `Route` constant (its description goes into the router prompt automatically), a
`RouteHandler` bean, and any tools in a new `ToolGroup`. Startup validation fails if any piece is
missing.
