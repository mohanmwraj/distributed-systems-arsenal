<h1 align="center">Distributed Systems Arsenal</h1>

<p align="center">
  <img alt="Java 21" src="https://img.shields.io/badge/Java-21-blue">
  <a href="https://github.com/mohanmwraj/distributed-systems-arsenal/actions/workflows/ci.yml"><img alt="ci" src="https://img.shields.io/github/actions/workflow/status/mohanmwraj/distributed-systems-arsenal/ci.yml?branch=main&label=ci&logo=github"></a>
  <a href="agentic-service/README.md"><img alt="Spring Boot 3.5" src="https://img.shields.io/badge/Spring%20Boot-3.5-6DB33F"></a>
  <a href="migration-engine/README.md"><img alt="Apache Beam 2.78" src="https://img.shields.io/badge/Apache%20Beam-2.78-orange"></a>
  <a href="chaos-lab/README.md"><img alt="Terraform GKE" src="https://img.shields.io/badge/Terraform-GKE-7B42BC"></a>
  <img alt="Contributions welcome" src="https://img.shields.io/badge/Contributions-Welcome-blue">
  <a href="#phases"><img alt="Docs available" src="https://img.shields.io/badge/Docs-Available-brightgreen"></a>
</p>

A reference repository of working, tested implementations for high-level design (HLD),
low-level design (LLD) and AI engineering patterns. Each phase is a self-contained module
with its own README explaining the design decisions behind the code.

**Topics:** `system-design` · `distributed-systems` · `spring-ai` · `rag` · `mcp` ·
`apache-beam` · `dataflow` · `gke` · `terraform` · `k6` · `chaos-engineering` · `kubernetes` ·
`java`

## Phases

| Phase | Module | Status | Topics |
|---|---|---|---|
| 1 | [`agentic-service`](agentic-service/README.md) | Done | LLM-as-router over MCP, RAG with strict context budgeting, concurrent synthetic data generation, virtual-thread concurrency, bulkheads and rate limiting |
| 2 | [`migration-engine`](migration-engine/README.md) | Done | Apache Beam on Dataflow at terabyte scale: event-time windowing with late data, idempotent partitioned Cloud SQL sink, Pub/Sub fan-out, dead-letter queues, W3C trace propagation, OOM, hot-key and exactly-once tuning ([ARCHITECTURE.md](migration-engine/ARCHITECTURE.md)) |
| 3 | [`chaos-lab`](chaos-lab/README.md) | Done | Terraform for GKE, Memorystore Redis (HA, read replicas) and Cloud SQL, with one-shot teardown; distributed open-model k6 with spiky traffic in the millions; fault injection; strict limits to observe CPU throttling, OOMKill and eviction; an incident playbook with L6 interview framing ([ARCHITECTURE.md](chaos-lab/ARCHITECTURE.md), [INCIDENT-PLAYBOOK.md](chaos-lab/INCIDENT-PLAYBOOK.md)) |

How the phases connect:

- Phase 2 consumes Phase 1's output. The JSONL datasets that `agentic-service` streams to GCS
  are the migration engine's input, and the line contract between them is tested on both sides.
- Phase 3 stress-tests Phase 1 on GKE. It added fleet-wide admission control for model calls
  (Redis token bucket) and a tool-outcome metric to `agentic-service`.

Candidates still open from Phase 1 (see section 13 of its README):

- Durable job orchestration on Pub/Sub or Cloud Tasks.
- Read-replica routing.
- An evaluation harness for routing accuracy and RAG groundedness.

New candidates surfaced by Phase 3, not yet built: per-request admission, retry budgets and
adaptive concurrency limits (section 14 of its ARCHITECTURE.md).

## Stack

**Phase 1:** Java 21 · Spring Boot 3.5.16 · Spring AI 1.1.8 · Anthropic Java SDK 3.14.0 (Claude
Opus 5.5) · Spring Cloud GCP 7.5.2 (Cloud SQL, Cloud Storage) · Vertex AI embeddings ·
PostgreSQL + pgvector · Flyway · Micrometer · Testcontainers

**Phase 2:** Java 21 · Apache Beam 2.78.0 (Dataflow runner, Flex Templates) · Cloud SQL for
PostgreSQL via the Cloud SQL Java connector (IAM auth) + HikariCP · Pub/Sub · OpenTelemetry
1.68 (OTLP to Cloud Trace) · JUnit 4 + TestStream · Testcontainers

**Phase 3:** Terraform (google provider 8.x) · GKE Standard with Workload Identity and Managed
Prometheus · Cloud SQL for PostgreSQL 17 (regional HA) · Memorystore for Redis 7.2
(STANDARD_HA) · k6 2.3 (Indexed Job, execution segments) · WireMock 3.13 (mock Messages API) ·
Jib · bash

## Layout

```
distributed-systems-arsenal/
├── pom.xml                      # reactor: builds every phase (not a shared parent)
├── mvnw, mvnw.cmd, .mvn/        # Maven wrapper (no local Maven needed)
├── chaos-lab/                   # Phase 3 (not a Maven module; layout in its README)
│   ├── README.md, ARCHITECTURE.md, INCIDENT-PLAYBOOK.md
│   ├── terraform/               # main.tf, variables.tf, outputs.tf: GKE, Cloud SQL, Memorystore
│   ├── k8s/                     # app (deployment, hpa, service, ...), mock-llm, loadgen k6 Job
│   ├── load/load-test.js        # k6 spiky open-model profile
│   └── scripts/                 # deploy, run-load-test, chaos, teardown
├── migration-engine/            # Phase 2 (layout in its README)
│   ├── pom.xml                  # Beam GCP BOM; -Pbundle builds the Dataflow fat jar
│   ├── README.md, ARCHITECTURE.md
│   ├── sql/                     # partitioned Cloud SQL target schema
│   ├── scripts/                 # provision-gcp.sh, deploy-dataflow.sh (Flex Template)
│   └── src/                     # pipeline, DoFns, sinks, tracing; unit, TestStream and Testcontainers tests
└── agentic-service/             # Phase 1
    ├── pom.xml
    ├── docker-compose.yml       # pgvector + fake GCS for local runs
    ├── README.md                # LLD deep-dive: thread safety, context handling, DI
    └── src/
        ├── main/java/com/arsenal/agentic/
        │   ├── AgenticServiceApplication.java
        │   ├── api/             # REST controllers, RFC 9457 error mapping
        │   ├── concurrency/     # Bulkhead, token-bucket limiters (local, Redis, failover)
        │   ├── config/          # typed properties, ChatClient wiring, qualifiers, storage
        │   ├── data/            # Cloud SQL repository, GCS document store, name policy
        │   ├── llm/             # Spring AI ChatModel on the official Anthropic SDK
        │   ├── mcp/             # McpFunctionCallbacks (tools), ToolRegistry, MCP publication
        │   ├── rag/             # RagOrchestrator, ContextWindowManager, RankFusion, ingestion
        │   ├── router/          # AgenticRouter + route handlers
        │   └── synthetic/       # SyntheticDataGenerator, single-writer JSONL sink, taxonomy
        ├── main/resources/
        │   ├── application.yml, application-local.yml
        │   ├── db/migration/    # V1 schema, V2 mock data, V3 pgvector store
        │   └── seed-docs/       # runbook, ADR, postmortem for local RAG
        └── test/java/...        # unit, concurrency, wire-level, context smoke, Testcontainers IT
```

## Build

```bash
./mvnw verify          # all modules; Testcontainers ITs are skipped when Docker is absent
```

Phase-specific run instructions are in each module's README. Phase 3 has no Maven build: it is
Terraform, Kubernetes manifests and scripts ([chaos-lab/README.md](chaos-lab/README.md)).

## Repository conventions

- **Each module owns its parent POM.** The root `pom.xml` only aggregates, so phases can move to
  new framework versions independently.
- **Decisions live next to code.** Class-level Javadoc explains *why*; module READMEs collect the
  decisions for review.
- **Tests prove the claims.** If a README says "thread-safe", "exact" or "never sends X", a test
  asserts it.
