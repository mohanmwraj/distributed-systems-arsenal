# chaos-lab architecture

chaos-lab is Phase 3 of distributed-system-arsenal: a disposable GCP environment for driving the
Phase 1 `agentic-service` into overload and failure on purpose. It is built so each degradation
mode leaves a distinct, measurable signal, and so the whole environment disappears in one
command.

- How to run it: [README.md](README.md).
- What to watch and how to explain it: [INCIDENT-PLAYBOOK.md](INCIDENT-PLAYBOOK.md).

## Contents

1. [Goals and non-goals](#1-goals-and-non-goals)
2. [System overview](#2-system-overview)
3. [Request path](#3-request-path)
4. [Load generation](#4-load-generation)
5. [Fault injection](#5-fault-injection)
6. [How degradation propagates](#6-how-degradation-propagates)
7. [Capacity model](#7-capacity-model)
8. [Design decisions](#8-design-decisions)
9. [Cost model](#9-cost-model)
10. [Teardown design](#10-teardown-design)
11. [Security posture](#11-security-posture)
12. [Observability](#12-observability)
13. [Changes made to Phase 1](#13-changes-made-to-phase-1)
14. [Known limitations and next steps](#14-known-limitations-and-next-steps)
15. [Verification status](#15-verification-status)

---

## 1. Goals and non-goals

### Goals

- Reproduce the classic failure modes of a JVM service on Kubernetes, each with its own
  signal: CPU throttling, OOMKill, heap OOM, eviction, probe-induced restarts, connection-pool
  exhaustion, shedding, retry amplification and grey failure.
- Run the **real** Phase 1 code paths at millions of requests: router, tool loop, Cloud SQL
  queries, Redis admission control. Do it without paying for millions of model calls.
- Spiky traffic in an **open** load model, with spikes faster than the autoscaler.
- Stay well inside $500 of credits:
  - Bounded node pools.
  - An optional budget alert.
  - A load-test abort when the system is down.
  - One-command teardown with verification.

### Non-goals

- Production hardening of the edge: no external load balancer, TLS, Cloud Armor or authentication.
- Benchmarking Claude. Model calls go to an in-cluster mock, and real calls are opt-in and
  guarded (`REAL_LLM=1` plus `I_ACCEPT_LLM_COSTS=yes`).
- A long-lived environment. Terraform state is local, there is no CI, and it is torn down
  after every session.
- Zone or region failure. The cluster is zonal.

---

## 2. System overview

```mermaid
flowchart LR
  op["Operator workstation<br/>terraform, gcloud, kubectl, JDK 21"]

  subgraph gcp["Dedicated GCP project"]
    subgraph vpc["VPC: private nodes, Cloud NAT, Private Google Access"]
      subgraph gke["GKE Standard, zonal"]
        subgraph app["app pool: c2-standard-8, 3 to 6 nodes"]
          svc["Service agentic-service<br/>ClusterIP :8080"]
          pods["agentic-service<br/>HPA 3 to 20 pods"]
        end
        subgraph lg["loadgen pool: n2-standard-8, 0 to 5 nodes, tainted"]
          k6["k6 Indexed Job<br/>one generator per node"]
          mock["mock-llm<br/>WireMock x3"]
        end
      end
      nat["Cloud NAT"]
    end
    sql[("Cloud SQL PostgreSQL 17<br/>regional HA, private IP")]
    redis[("Memorystore Redis 7.2<br/>STANDARD_HA + 2 read replicas")]
    ar["Artifact Registry"]
    gcs["Cloud Storage<br/>documents bucket"]
    obs["Managed Prometheus<br/>Cloud Logging"]
  end

  op -- "terraform apply / destroy" --> gcp
  op -- "kubectl via authorized CIDR" --> gke
  k6 --> svc --> pods
  pods -- "Messages API" --> mock
  pods -- "token bucket, Lua" --> redis
  pods -- "Java connector, private IP" --> sql
  pods --> gcs
  pods -.-> obs
  ar -.-> pods
  lg -. "Docker Hub images" .-> nat
```

| Component | Shape | Why it is here |
|---|---|---|
| GKE `app` pool | c2-standard-8, autoscaling 3-6, label `pool=app` | The system under test. Compute-optimized for steady per-core performance |
| GKE `loadgen` pool | n2-standard-8, autoscaling 0-5, taint `dedicated=loadgen:NoSchedule` | k6 and the mock LLM, isolated from the system under test so they cannot steal its CPU |
| Cloud SQL | PostgreSQL 17, Enterprise, `db-custom-4-16384`, regional HA, private IP, `max_connections=500` | The enterprise route's tools query it. HA enables the failover experiment |
| Memorystore | Redis 7.2, STANDARD_HA, 5 GB, 2 read replicas, AUTH | Fleet-wide admission control for model calls. Multi-node, with automatic failover |
| Cloud NAT | One gateway | Private nodes pull public images (k6, WireMock, curl, busybox) |
| Artifact Registry | Docker repository | The `agentic-service` image built by Jib |
| Cloud Storage | `force_destroy`, 7-day lifecycle | The service's document store |
| Managed Prometheus | Managed collection plus kubelet/cAdvisor scraping | App metrics, CPU throttling, container memory |

---

## 3. Request path

```mermaid
sequenceDiagram
  autonumber
  participant K as k6 generator
  participant S as agentic-service pod
  participant R as Memorystore
  participant M as mock LLM
  participant D as Cloud SQL

  K->>S: POST /api/v1/agent/query
  S->>R: admit one model call (Lua token bucket)
  alt no token within 500 ms
    S-->>K: 429 + Retry-After
  else admitted
    S->>M: router call, median 250 ms
    M-->>S: route = DIRECT or ENTERPRISE_DATA
    alt DIRECT
      S->>R: admit
      S->>M: answer call, median 800 ms
      M-->>S: text
    else ENTERPRISE_DATA
      S->>R: admit
      S->>M: call with tools, median 400 ms
      M-->>S: two tool_use blocks
      par tools run on virtual threads
        S->>D: get_service_incidents
      and
        S->>D: get_customer_profile
      end
      S->>R: admit
      S->>M: tool results, median 700 ms
      M-->>S: final text
    end
    S-->>K: 200 JSON
  end
```

**Every model call takes an admission permit**, so a 429 can happen at any step:

- A direct request costs 2 permits; an enterprise request costs 3.
- With `ENTERPRISE_SHARE=0.3`, an agent request averages 2.3 model calls.

**The mock routes by content**, so the real router and tool loop run:

- The router prompt gets a route decision.
- The `[[route:ENTERPRISE_DATA]]` marker in k6's enterprise queries produces tool calls.
- A request carrying `tool_use_id` gets the final answer.
- Latencies are log-normal, matching the heavy tail of real model latency. The mappings are in `k8s/mock-llm/mappings/`.

**The synthetic endpoint** (`POST /api/v1/synthetic/batches`, `ALGORITHMIC` mode) makes no
model or database calls. It is pure CPU, the request that drives throttling and the HPA. It has
no admission control, so under overload it queues instead of shedding.

---

## 4. Load generation

### 4.1 Open model

`load/load-test.js` uses `ramping-arrival-rate`. Requests arrive on schedule whether or not
the service keeps up, as real users do.

- A closed model (N looping VUs) slows down with the system and hides the latency it causes (coordinated omission).
- When k6 lacks VUs to keep the schedule, it reports `dropped_iterations`. That reading means in-flight requests exceeded `MAX_VUS`, which is a latency signal in its own right.

| Stage | Duration | Target (× `PEAK_RPS`) | Purpose |
|---|---|---|---|
| Warm-up | 2 min | 0.1 | JIT, pools, HPA baseline |
| Ramp | 3 min | 1 | |
| Hold | 6 min | 1 | Steady-state baseline; fault-injection window |
| Spike 1 | 20 s up, 60 s hold, 20 s down | 2 | Long enough for the HPA to react |
| Recovery | 3 min | 1 | Does it return to baseline? |
| Flash crowd | 10 s up, 30 s hold, 10 s down | 3 | Faster than any autoscaler |
| Recovery | 2 min | 1 | Metastability check |
| Ramp down | 3 min | 0 | Scale-in, connection draining |

The profile totals 1,165 peak-seconds over 21.5 minutes: about **2.33 million requests** at
`PEAK_RPS=2000`. `TIME_SCALE` stretches or compresses every stage.

**Accounting:**

- 429 is an expected status (`setResponseCallback`), counted as `shed`.
- 503 is counted as `upstream_503`.
- Other 5xx, timeouts and resets are counted as `hard_failures`.
- **Money guard:** `hard_failures rate<0.5` with `abortOnFail` and a 2-minute delay. If half of all requests fail for 2 minutes, the system is down and more load only burns credits.

### 4.2 Distributed without an operator

```mermaid
sequenceDiagram
  participant O as run-load-test.sh
  participant A as Kubernetes API
  participant C as Cluster autoscaler
  participant G as k6 pods

  O->>A: ConfigMap k6-script, Indexed Job with N completions
  A->>C: N pods Pending, 5 vCPU each
  C->>A: add loadgen nodes, one per generator
  A->>G: pods Running, each waits at the start barrier
  O->>A: poll until all N are Running, give up after 15 min
  O->>G: exec date +%s on generator 0, the node clock
  O->>G: exec write start time = now + 20 s into every pod
  G->>G: sleep until start, then run execution segment i of N
  G-->>O: per-segment summary line in each pod log
  O->>O: sum requests, save HPA, events, evictions
```

- **Indexed Job plus execution segments.** Each pod derives its slice from `JOB_COMPLETION_INDEX`. k6 splits arrival rates and VU limits across segments, so `PEAK_RPS` stays the fleet-wide total. This avoids installing the k6 operator and its CRDs.
- **One generator per node** (`topologySpreadConstraints`, `DoNotSchedule`). Two generators sharing a NIC and CPUs measure each other.
- **Start barrier.** The autoscaler brings generator nodes up minutes apart. Unsynchronized, each segment would start the profile at a different time and smear a 10-second spike into several smaller ones. The script writes a single start time, taken from the node clock rather than the operator's, into every pod. Pods give up after 30 minutes without a signal, so an abandoned Job does not hold nodes forever.
- **No CPU limit on k6.** A throttled generator under-delivers load and blames the target.
- **In-cluster target (ClusterIP).** No load balancer cost and no edge in the measurement. The trade-off is that the edge is untested.

---

## 5. Fault injection

`scripts/chaos.sh` injects one fault at a time. Each fault is reversible, and all of them
disappear with teardown.

| Experiment | Mechanism | Layer | Expected degradation |
|---|---|---|---|
| `kill-pods` | `kubectl delete --force --grace-period=0` on a third of the pods | Kubernetes | Ungraceful: in-flight requests fail, warm-up gap |
| `drain-node` | Eviction API, respects the PDB | Kubernetes | Graceful: zero failures expected |
| `memory-pressure` | busybox pod pinned to an app node, growing 1 GiB / 5 s | Node | Eviction or kernel OOM |
| `redis-failover` | `gcloud redis instances failover` | Managed service | Limiter fails open to local buckets |
| `sql-failover` | `gcloud sql instances failover` | Managed service | Enterprise tool errors inside 200s |
| `llm-brownout [ms]` | WireMock global `fixedDelay` on every replica | Dependency | Little's law: in-flight × 4-5 |
| `llm-outage` | Priority-0 WireMock stub returning 529 | Dependency | SDK retries, then 503 |
| `db-pool-exhaustion [n]` | `kubectl set env DB_POOL_SIZE=n` | Configuration | Connection budget exceeded; scale-out worsens it |

The mock's admin API is per replica, so faults are applied to every pod IP through a one-off
curl pod, not through the Service.

---

## 6. How degradation propagates

Solid arrows are causal. Three loops feed back into CPU demand: GC pressure, restarts, and
work on abandoned requests. Those loops turn a spike into a lasting incident.

```mermaid
flowchart TD
  spike["Arrival rate step: 2x or 3x"] --> cpu["CPU demand per pod"]
  cpu --> thr["CFS throttling at the 2-core quota"]
  cpu --> hpa["HPA scale-out, 60-90 s lag"]
  thr --> lat["Service time up"]
  lat --> inflight["In-flight requests up, Little's law"]
  inflight --> heap["Heap and GC pressure"]
  heap --> cpu
  heap --> oom["Heap OOM exit 3, or OOMKill 137"]
  lat --> probe["Liveness probe timeouts"]
  probe --> restart["Restarts: capacity drops"]
  restart --> cpu
  lat --> timeout["Client gives up at 10 s"]
  timeout --> waste["Server still works on abandoned requests"]
  waste --> cpu
  spike --> calls["Model calls/s above the admission limit"]
  calls --> shed["429: fast and bounded"]
  shed -. "caps" .-> inflight
  hpa --> conns["Pods x pool size"]
  conns --> db["Cloud SQL connections exhausted"]
  db --> grey["Tool errors inside HTTP 200"]

  classDef loop fill:#fde2e2,stroke:#c0392b,color:#000
  classDef guard fill:#e2f4e2,stroke:#27ae60,color:#000
  class heap,restart,waste loop
  class shed guard
```

The manifests break the loops where they can:

- Tolerant liveness probes prevent restart storms.
- `ExitOnOutOfMemoryError` gives a clean restart instead of a zombie JVM.
- Admission shedding caps in-flight model work.
- `maxReplicas` is tied to the connection budget.

The playbook's [section 3](INCIDENT-PLAYBOOK.md#3-telling-failure-modes-apart) shows how to
tell the outcomes apart.

---

## 7. Capacity model

The design arithmetic. Measured numbers belong in a run's report.

### Traffic at 1x (`PEAK_RPS=2000`)

| Quantity | Value |
|---|---|
| Agent requests/s | 1,600 (80%) |
| Synthetic requests/s | 400 (20%) |
| Model calls per agent request | 2.3 (direct 2, enterprise 3, 30% enterprise) |
| Model calls/s | 3,680 at 1x, 7,360 at 2x, 11,040 at 3x |
| Admission limit | 6,000 calls/s fleet-wide, burst 2,000 (`LLM_ADMISSION_RPS`) |
| Mean agent latency (mock) | about 1.25 s |
| In-flight agent requests (Little's law) | about 2,000 fleet-wide |
| SQL tool calls/s | about 960 at 1x (480 enterprise req/s × 2 tools) |

### Kubernetes packing

| Pool | Allocatable per node (approx.) | Pods per node | Consequence |
|---|---|---|---|
| app (c2-standard-8) | ~7.9 vCPU, ~28 GiB | ~7 app pods (1 vCPU request each) | 3 minimum nodes already fit ~20 pods: scale-up waits for JVMs, rarely for nodes |
| loadgen (n2-standard-8) | ~7.9 vCPU, ~28 GiB | 1 k6 pod (5 vCPU) + at most 1 mock pod (1.5 vCPU) | The 3 mock pods usually share the first node, so N generators need N + 1 nodes |

### Budgets that must hold

| Budget | Arithmetic | Margin |
|---|---|---|
| Database connections | HPA max 20 pods × `DB_POOL_SIZE` 10 = 200 | 500 `max_connections` |
| Heap | 70% of the 2 Gi limit ≈ 1.4 Gi | ~600 Mi for metaspace, code cache, GC, stacks, buffers |
| Redis | 1 EVALSHA per model call, up to ~11,000/s at 3x | One Redis thread handles roughly an order of magnitude more |
| k6 VUs | `MAX_VUS` 12,000, agent share 85% = 10,200 | ~5× the 1x in-flight count; the 2 s brownout uses ~90% of it |

---

## 8. Design decisions

### Infrastructure

| # | Decision | Alternatives considered | Why | Trade-off accepted |
|---|---|---|---|---|
| I1 | **GKE Standard**, not Autopilot | Autopilot | Autopilot fixes limits to requests and hides nodes, which removes the throttling, overcommit and eviction behaviour the lab exists to show | We manage node pools |
| I2 | **Zonal** cluster | Regional | A regional cluster runs node counts per zone (3× nodes), and zone failure is out of scope | No control-plane HA; a zone outage ends the session |
| I3 | **Two node pools; load generator tainted** | One pool | The generator and mock must not steal CPU from the system under test, or the measurement includes the measurer | Extra nodes during runs |
| I4 | **c2-standard-8** for the app | n2, e2 | Compute-optimized: stable per-core clock, no burstable-CPU effects | ~8% more per vCPU than n2 |
| I5 | **Private nodes, Cloud NAT, authorized networks** | Public nodes | No public IPs on nodes; the control plane accepts only the operator's CIDR | Cloud Shell's changing IP needs a re-apply |
| I6 | **Cloud SQL Enterprise, regional HA, private IP, `ENCRYPTED_ONLY`** | Zonal; public IP | HA enables the failover experiment; private IP plus the Java connector means no allow-lists | HA doubles SQL cost (`sql_high_availability=false` halves it) |
| I7 | **Edition pinned to ENTERPRISE** | Default | PostgreSQL 16+ defaults to Enterprise Plus, which rejects `db-custom` tiers | |
| I8 | **Memorystore STANDARD_HA with 2 read replicas** | Basic tier; Redis Cluster | Multi-node with automatic failover is what `redis-failover` needs. A single-key token bucket gains nothing from sharding | The read replicas serve no reads today (see 14) |
| I9 | **Private services access peering, `deletion_policy = ABANDON`** | Default delete | Peering deletion races Cloud SQL deletion and blocks destroy; abandoning it costs nothing and goes with the VPC | |
| I10 | **Managed Prometheus**, not self-hosted | kube-prometheus-stack | Zero install. kubelet/cAdvisor scraping gives throttling and container memory | Metric samples are billed (small at a 30 s interval) |

### Workload under test

| # | Decision | Alternatives considered | Why | Trade-off accepted |
|---|---|---|---|---|
| W1 | **CPU request 1, limit 2** | No limit; request = limit | Makes CFS throttling observable and lets the HPA see utilization above 100% | Production teams often drop CPU limits |
| W2 | **Memory request 1.5 Gi < limit 2 Gi** (Burstable) | Guaranteed | Makes the pod an eviction candidate, so node pressure is observable | Production would usually choose Guaranteed |
| W3 | **Heap 70% of limit, `ExitOnOutOfMemoryError`** | 90% heap; default OOM behaviour | Leaves room for non-heap memory; a heap OOM becomes a clean exit 3 instead of a zombie that passes probes | Less heap per pod |
| W4 | **HPA on CPU at 60%, fast up, slow down** | RPS or in-flight custom metrics | No custom-metrics adapter to install. 60% leaves headroom for the scale-up time. The 300 s scale-down window keeps spike-1 pods for spike 2 | CPU lags load; the playbook explains why it is not the best signal |
| W5 | **`maxReplicas` 20 tied to the DB budget** | Higher | 20 × 10 connections stays under 500 | A capacity ceiling |
| W6 | **Liveness checks only the process; tolerant thresholds** | Liveness on dependencies | Prevents throttling or a slow dependency from becoming a restart storm | A truly hung JVM takes ~60 s to restart |
| W7 | **Readiness excludes Cloud SQL and Redis** | Include them | A database failover affects only the enterprise route; failing readiness would pull every pod and turn a partial outage into a total one | Pods stay in the Service while one route degrades |
| W8 | **preStop `sleep 10`, graceful shutdown, PDB maxUnavailable 1** | | Endpoint removal and SIGTERM are concurrent; the sleep keeps serving until kube-proxy everywhere has removed the pod | Slower rollouts and drains |
| W9 | **Tomcat `max-keep-alive-requests: 1000`** | Unlimited keep-alive | ClusterIP balances connections, not requests; recycling connections lets new pods receive traffic | A reconnect every 1,000 requests |
| W10 | **Jib build pushed to Artifact Registry** | Dockerfile | No Docker daemon needed; reproducible layers; access-token auth with no stored credentials | Base image pinned on the command line |

### Load and chaos

| # | Decision | Alternatives considered | Why | Trade-off accepted |
|---|---|---|---|---|
| L1 | **Mock LLM (WireMock) by default** | The real Claude API | Several million model calls are far beyond the budget and any rate limit. The mock keeps the real routing, tool and SQL paths. Faults are injectable | Real provider behaviour (its own rate limits, latency under load) is not modelled except by injection |
| L2 | **Admission control in Redis (Lua token bucket, server time)** | Per-pod buckets; GCRA module; sliding-window log | Fleet-wide and atomic; Redis `TIME` avoids pod clock skew; Memorystore cannot load modules; a sliding log costs memory per call | One hot key; a round trip per model call |
| L3 | **Fail open to per-pod buckets, 10 s circuit** | Fail closed | Availability over strict quota during a Redis failover; the provider's own 429s are the backstop | Fallback share uses a static replica count (see 14) |
| L4 | **k6 open model, Indexed Job, start barrier** | k6 operator; closed model; Locust | No operator or CRDs; open model avoids coordinated omission; the barrier keeps spikes sharp | Live aggregation across generators is not available; server histograms are the source of truth |
| L5 | **429 counted as shed, plus a money guard** | 429 as failure | Keeps "protecting itself" distinct from "breaking"; aborts a run that only burns credits | |
| L6 | **In-cluster target** | External load balancer | No LB cost or confounder | The edge is untested |
| L7 | **Faults as a script, not a chaos framework** | Chaos Mesh, Litmus | Every fault is one readable command, reversible, and gone with the namespaces | No scheduling or blast-radius controls; one operator at a time |

### Operations

| # | Decision | Alternatives considered | Why | Trade-off accepted |
|---|---|---|---|---|
| O1 | **Local Terraform state, git-ignored** | GCS backend | One operator, short-lived environment. State holds the DB password and Redis AUTH, so it never leaves the machine | Losing state means deleting the project (documented) |
| O2 | **Everything destroyable** | Protection on | No deletion protection, `force_destroy` bucket, APIs left enabled on destroy | Nothing guards against an accidental destroy (the script asks for the project id) |
| O3 | **Budget alerts optional** | Required | Needs billing-account permissions not every credit holder has | Alerts notify, they never stop spend; teardown is the real control |
| O4 | **Secrets never in files** | Secret Manager | Generated by Terraform, read from state, delivered as a Kubernetes Secret through 0600 temp files | Production would use Secret Manager or IAM database auth |
| O5 | **Logs at WARN** | INFO | Per-request logging at millions of requests is a Cloud Logging bill, not insight | Less detail in logs; metrics carry the signal |
| O6 | **`expires_on` label on everything** | | Lets anyone spot a forgotten resource and its intended end date | |

---

## 9. Cost model

List prices assumed in `var.hourly_prices_usd` (us-central1). The `estimated_hourly_cost_usd`
Terraform output recomputes them for your variables. Verify against the Google Cloud pricing
calculator before relying on them.

| Component | Basis | $/hour |
|---|---|---|
| GKE cluster fee | per cluster | 0.10 |
| App nodes | c2-standard-8 × 3 (min) to 6 (max) at 0.42 | 1.26 to 2.52 |
| Load-generator nodes | n2-standard-8 × 0 to 5 at 0.39 | 0.00 to 1.95 |
| Cloud SQL | 4 vCPU + 16 GB, ×2 for HA | 0.55 |
| Memorystore | 5 GB × 3 nodes (counted conservatively) | 0.81 |
| Cloud NAT | gateway | 0.05 |

| Scenario | $/hour | Notes |
|---|---|---|
| Idle, pools at minimum | **2.77** | Right after `terraform apply` |
| Idle after `deploy.sh` | **3.16** | The mock LLM keeps one load-generator node up |
| Everything at maximum | **5.98** | 6 app + 5 load-generator nodes: ~84 hours of $500 |
| A 3-hour session | ~12-15 | Mostly idle-after-deploy, plus ~1 hour near maximum |
| Forgotten over a weekend | ~152 | 48 h idle after deploy: the reason teardown is one command |

**Not included:**

- Logging and Managed Prometheus ingestion.
- NAT data processing.
- Storage.
- Egress. Traffic stays in-zone, so egress is small.

The GKE free tier credit may offset the cluster fee for one zonal cluster per billing account.

---

## 10. Teardown design

```mermaid
flowchart TD
  a["Read Terraform outputs before they disappear"] --> b{"Type the project id to confirm"}
  b -- "mismatch" --> x["Abort: nothing changed"]
  b -- "match" --> c["Delete the k6 Job"]
  c --> d["Delete namespaces arsenal and loadgen<br/>removes any LB or disk created outside Terraform"]
  d --> e["terraform destroy -auto-approve"]
  e -- "fails" --> f["Wait 60 s, retry once<br/>peering-in-use race"]
  f -- "fails again" --> p["gcloud projects delete"]
  e -- "ok" --> g["List billable resources:<br/>clusters, VMs, disks, LBs, IPs, routers, SQL, Redis, AR"]
  f -- "ok" --> g
  g -- "none" --> h["All clear"]
  g -- "leftovers" --> p
```

Principles:

1. **Destroy what Terraform doesn't know about first.** A Service of type LoadBalancer or a
   PVC created by an edited manifest leaves a forwarding rule or disk that bills and blocks
   VPC deletion. Deleting the namespaces removes them while the cluster still exists.
2. **Nothing may block destroy.** That means no deletion protection, a `force_destroy` bucket,
   abandoned peering, and APIs left enabled.
3. **Verify, don't trust.** After destroy, the script lists every billable resource type and
   exits non-zero if anything remains.
4. **A last resort that always works.** Deleting the project stops all billing immediately,
   even with lost state.

---

## 11. Security posture

| Area | Measure |
|---|---|
| Network | Private nodes (no public IPs); control plane restricted to `master_authorized_cidrs`; Cloud SQL and Redis on private IPs only; Cloud SQL rejects unencrypted connections |
| Identity | Workload Identity for the app: Cloud SQL client, Vertex AI user, and object admin on its own bucket. Node service account limited to logging, monitoring and Artifact Registry read. No service-account keys anywhere |
| Secrets | DB password and Redis AUTH generated by Terraform, kept only in local state (git-ignored), and delivered as a Kubernetes Secret through 0600 temp files, never on a command line. The mock API key is a placeholder |
| Containers | Non-root (uid 10001), read-only root filesystem, all capabilities dropped, `RuntimeDefault` seccomp, no privilege escalation |
| Cost safety | Real model calls need two explicit opt-ins; the money guard aborts dead runs; node pools are capped; budget alerts are optional |
| Out of scope | No authentication on the service API (not exposed outside the cluster), no TLS inside the cluster, no network policies |

---

## 12. Observability

| Signal | Source | Collected by |
|---|---|---|
| HTTP RED, JVM heap and GC, Hikari, admission, tool outcomes, limiter circuit | Micrometer at `/actuator/prometheus` | Managed Prometheus (`PodMonitoring`, 30 s) |
| CPU throttling, container memory | kubelet/cAdvisor | Managed Prometheus kubelet scraping (enabled by `deploy.sh`) |
| Pods, deployments, HPA state | kube-state-metrics (GKE package) | Managed Prometheus |
| Cloud SQL and Memorystore health | Cloud Monitoring system metrics, Query Insights | Built in |
| Evictions, OOMs, probe failures, scheduling | Kubernetes events | `kubectl`; snapshot per run in `results/` |
| Client view: shed, 503, hard failures, dropped iterations | k6 summaries | `run-load-test.sh` into `results/<timestamp>/` |

The playbook's [section 2](INCIDENT-PLAYBOOK.md#2-metrics-and-queries) has the PromQL.

---

## 13. Changes made to Phase 1

Phase 3 needed two capabilities `agentic-service` did not have.

1. **Fleet-wide admission for model calls** (`arsenal.llm-admission.*`):
   - `RateLimiter` is an interface now. `TokenBucketRateLimiter` implements it.
   - New `RedisTokenBucketRateLimiter`: Lua, Redis server time at millisecond resolution.
   - New `FailoverRateLimiter`: circuit breaker, fail-open to a per-replica share.
   - `AnthropicSdkChatModel` takes a permit before every model call and sheds with 429 when none is available.
   - The default backend is `none`, so local runs and tests are unchanged.
   - The Redis health indicator is disabled, so a Redis failover cannot mark pods unready.
2. **Tool outcome metric** (`arsenal.llm.tool.calls{tool, outcome}`): a failed tool still
   produces an HTTP 200, and this counter is the only signal of answers built on failed lookups.

```mermaid
stateDiagram-v2
  [*] --> Closed
  Closed --> Open: Redis call throws
  Open --> Open: within 10 s, local bucket decides
  Open --> HalfOpen: 10 s elapsed
  HalfOpen --> Closed: Redis call succeeds
  HalfOpen --> Open: Redis call throws
```

Tests:

- Unit tests for both limiters and the admission and tool metrics.
- A Testcontainers IT against Redis 7.2. It is skipped without Docker.

---

## 14. Known limitations and next steps

| Limitation | Effect | Next step |
|---|---|---|
| Admission is per model call, not per request | A request shed at its 3rd call wasted 2 admitted calls | Admit at the edge, per request, weighted by expected calls |
| Admission counts calls, not attempts | During a provider outage the SDK's retries triple attempts | Retry budget: retries capped at a share of calls |
| Fallback share uses a static `expectedReplicas` (3) | During a Redis failover with 10 pods, the fleet admits ~3.3× the limit | Size the share from the live replica count, or fail closed to a smaller fixed share |
| Rate limits but no concurrency limit on the agent path | A dependency brownout multiplies in-flight work unchecked | Adaptive concurrency limit (latency-based) per pod |
| No deadline propagation | The server keeps working after the client's 10 s timeout | Pass the client deadline down; bound the model-call timeout by it |
| HPA on CPU | CPU lags load, especially for I/O-bound agent requests | Scale on in-flight requests via a Managed Prometheus custom-metrics adapter |
| Redis read replicas unused | Paying for capacity the limiter cannot use (it writes) | Use the read endpoint for a read-heavy cache, or drop to 1 replica |
| Mock LLM | No provider-side rate limiting or load-dependent latency | Inject them (brownout, outage), or a small, separately budgeted real-API run |
| Single zone, in-cluster target | No zone-failure or edge (LB, TLS) behaviour | Regional cluster and an external load balancer, at roughly 3× node cost |

---

## 15. Verification status

What has been verified without a GCP project, and what has not.

| Area | Verified locally | Not verified |
|---|---|---|
| Terraform | `init`, `validate` (one deprecation warning, explained in `main.tf`), `fmt`; cost arithmetic via `terraform console` | No `plan` or `apply` against a real project |
| Phase 1 changes | `./mvnw verify`: 52 unit tests pass. The Lua script was also exercised against an in-process Redis mock | The Redis Testcontainers IT (no Docker here) |
| Mock LLM | Real WireMock 3.13.2 with these mappings drove the real `AgenticRouter` for direct and enterprise routes (tools invoked with correct arguments); 200 concurrent requests served; fault-injection admin calls behave as the script expects | Throughput at thousands of calls/s on GKE |
| k6 script | Run with k6 2.3.0 against WireMock and a stub app: two-segment split, shed accounting, setup abort | The full profile at scale |
| k6 Job | Entry script and start barrier executed locally for every index; image confirmed Alpine with `sh` | Scheduling and the barrier on GKE |
| Manifests | All parse; structural checks pass (namespaces, probes, resources, selectors, tolerations); render fails on any leftover placeholder | Schema validation (kubeconform) and a live apply |
| Scripts | `bash -n`; rendering | gcloud flags, the GMP `OperatorConfig` patch, Jib push, the kube-state-metrics series GKE actually exports |
