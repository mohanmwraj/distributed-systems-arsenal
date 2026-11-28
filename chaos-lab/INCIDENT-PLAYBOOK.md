# Incident response playbook: chaos-lab

What to watch while `agentic-service` is under load or fault injection, how to tell one failure
mode from another, and how to explain the degradation in a senior (L6) system design interview.

All numbers assume the default profile (`PEAK_RPS=2000`), the default manifests and the
default Terraform variables. The scripts point here by section number, so the numbering is
stable.

## Contents

1. [Triage: the first five minutes](#1-triage-the-first-five-minutes)
2. [Metrics and queries](#2-metrics-and-queries)
3. [Telling failure modes apart](#3-telling-failure-modes-apart)
4. [Experiments and expected signals](#4-experiments-and-expected-signals)
5. [Stop, abort, clean up](#5-stop-abort-clean-up)
6. [Explaining degradation in an L6 interview](#6-explaining-degradation-in-an-l6-interview)
7. [Post-run incident report template](#7-post-run-incident-report-template)

---

## 1. Triage: the first five minutes

Keep these six panels open for the whole run (queries in [section 2](#2-metrics-and-queries)):

| # | Panel | Healthy at 1x | Investigate when |
|---|---|---|---|
| 1 | p99 latency by endpoint (server side) | agent p99 under ~2.5 s | over 5 s, or still high after load drops |
| 2 | Status mix: 2xx / 429 / 503 / other 5xx | almost all 2xx | any "other 5xx"; 429 at 1x |
| 3 | CPU throttling ratio per pod | under ~10% | over 25% while CPU use looks moderate |
| 4 | Heap after GC and GC overhead | flat sawtooth, overhead under 5% | after-GC floor climbing; overhead over 10% |
| 5 | HPA desired vs current replicas | equal | a gap lasting more than ~2 min |
| 6 | Hikari pending threads and tool outcomes | pending 0, tool errors ~0 | pending > 0 sustained; tool errors rising |

Then classify the symptom before acting:

| Symptom | Most likely cause | Confirm with | Section |
|---|---|---|---|
| Many fast 429s | Admission control or a bulkhead shedding: the system protecting itself | `arsenal_llm_admission_total{outcome="rejected"}` | 4.2 |
| 503 + `Retry-After` | A dependency is down: model provider (after SDK retries) or the vector store | `arsenal_llm_request_seconds` p99, mock-LLM state | 4.8 |
| p99 up, CPU use "only" 60-120% of request | CFS throttling or node CPU contention | throttling ratio; `kubectl top nodes` | 3.1 |
| Pods restarting, exit code 137 | Container OOMKill (or a node-level OOM) | `lastState.terminated` | 3.2 |
| Pods restarting, exit code 3 | JVM heap exhausted (`ExitOnOutOfMemoryError`) | container logs before the restart | 3.3 |
| Restarts with exit code 143, liveness events | Liveness probe killing slow but healthy pods | `Unhealthy` events | 3.4 |
| Pods replaced, `Evicted` events | Node memory or ephemeral-storage pressure | events, node conditions | 3.5 |
| Enterprise latency +2 s, HTTP still 200 | DB connection pool exhausted | Hikari pending and timeouts | 3.6 |
| Error rate flat but answers wrong | Grey failure: tools failing inside 200s | `arsenal_llm_tool_calls_total{outcome!="success"}` | 3.7 |
| k6 `dropped_iterations` > 0 | Load generator out of VUs: in-flight requests exceed `MAX_VUS` | k6 summary, `http_server_requests_active_seconds_count` | 6.2 |
| Everything fine, but k6 reports less load than planned | Generators started apart, or a generator pod Pending | `kubectl -n loadgen get pods` | 5 |

**Rule:** distinguish *shedding* (fast 429s, the system is protecting itself) from *breaking*
(timeouts, resets, 5xx). k6 tracks them as separate metrics (`shed` vs `hard_failures`) for
that reason.

---

## 2. Metrics and queries

**Where to run them:**

- Cloud Console, then Monitoring, Metrics Explorer, PromQL tab.
- Managed Prometheus scrapes the app every 30 s (`k8s/app/podmonitoring.yaml`). It also scrapes kubelet/cAdvisor, which `deploy.sh` enables.
- GKE ships kube-state-metrics for pods, deployments and HPAs.

All app series carry `namespace`, `pod` and `container` labels. Filter on `uri=~"/api/.*"` to
keep probe traffic out of the request metrics.

> Percentiles do not add up across k6 pods. Each generator reports only its own segment.
> Fleet-wide p99 comes from the server-side histograms below. Use k6 for counts, shed rate and
> `dropped_iterations`.

### 2.1 Traffic, errors, latency (RED)

```promql
# Requests per second by endpoint and status
sum by (uri, status) (rate(http_server_requests_seconds_count{namespace="arsenal", uri=~"/api/.*"}[1m]))

# p99 latency by endpoint, fleet-wide
histogram_quantile(0.99,
  sum by (le, uri) (rate(http_server_requests_seconds_bucket{namespace="arsenal", uri=~"/api/.*"}[1m])))

# p99 of successful requests only (fast 429s would otherwise flatter the tail)
histogram_quantile(0.99,
  sum by (le, uri) (rate(http_server_requests_seconds_bucket{namespace="arsenal", uri=~"/api/.*", status="200"}[1m])))

# Shed share (429) and dependency-failure share (503)
sum(rate(http_server_requests_seconds_count{namespace="arsenal", uri=~"/api/.*", status="429"}[1m]))
  / sum(rate(http_server_requests_seconds_count{namespace="arsenal", uri=~"/api/.*"}[1m]))
sum(rate(http_server_requests_seconds_count{namespace="arsenal", uri=~"/api/.*", status="503"}[1m]))
  / sum(rate(http_server_requests_seconds_count{namespace="arsenal", uri=~"/api/.*"}[1m]))

# Per-pod request rate: skew here means L4 connection pinning (section 6.2, item 13)
sum by (pod) (rate(http_server_requests_seconds_count{namespace="arsenal", uri=~"/api/.*"}[1m]))
```

### 2.2 CPU: usage, throttling, contention

```promql
# Cores used per pod. Request is 1 core, limit 2. HPA utilization = this / request
sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="arsenal", container="app"}[1m]))

# Throttling ratio: share of 100 ms CFS periods in which the pod hit its 2-core quota
sum by (pod) (rate(container_cpu_cfs_throttled_periods_total{namespace="arsenal", container="app"}[1m]))
  / sum by (pod) (rate(container_cpu_cfs_periods_total{namespace="arsenal", container="app"}[1m]))

# Seconds of throttling per second (how much work was delayed)
sum by (pod) (rate(container_cpu_cfs_throttled_seconds_total{namespace="arsenal", container="app"}[1m]))
```

**Ground truth when a series is missing** (cgroup v2 on GKE nodes): run
`kubectl -n arsenal exec deploy/agentic-service -- cat /sys/fs/cgroup/cpu.stat`. Then:

- `nr_throttled / nr_periods` is the throttling ratio.
- `throttled_usec` is the total time throttled.

Node contention is visible with `kubectl top nodes`. A node near 100% means pods compete for
cores even when none is throttled (section 3.1).

### 2.3 Memory and GC

```promql
# Heap used / heap max. Max comes from the G1 Old Gen pool: Eden and Survivor report -1,
# so summing jvm_memory_max_bytes across pools gives a wrong denominator.
sum by (pod) (jvm_memory_used_bytes{namespace="arsenal", area="heap"})
  / max by (pod) (jvm_memory_max_bytes{namespace="arsenal", area="heap", id="G1 Old Gen"})

# Live set: old-generation occupancy right after GC (0-1).
# A floor that climbs across GCs is a leak or growing in-flight state.
max by (pod) (jvm_memory_usage_after_gc{namespace="arsenal", area="heap", pool="long-lived"})

# GC overhead: share of recent time spent in GC (0-1). Sustained > 0.1 is GC pressure.
max by (pod) (jvm_gc_overhead{namespace="arsenal"})

# GC pause seconds per second, by collector
sum by (pod, gc) (rate(jvm_gc_pause_seconds_sum{namespace="arsenal"}[1m]))

# Container memory vs the 2 GiB limit: the OOMKill line (heap is only ~70% of it)
max by (pod) (container_memory_working_set_bytes{namespace="arsenal", container="app"}) / (2 * 1024 * 1024 * 1024)
```

### 2.4 Concurrency and pools

```promql
# In-flight HTTP requests per pod (Little's law: arrival rate x latency)
sum by (pod) (http_server_requests_active_seconds_count{namespace="arsenal"})

# Hikari: threads waiting for a connection, connections in use, acquisition timeouts
sum by (pod) (hikaricp_connections_pending{namespace="arsenal"})
sum by (pod) (hikaricp_connections_active{namespace="arsenal"})
sum(rate(hikaricp_connections_timeout_total{namespace="arsenal"}[1m]))

# Mean connection acquisition time (a summary, so no percentiles)
sum(rate(hikaricp_connections_acquire_seconds_sum{namespace="arsenal"}[1m]))
  / sum(rate(hikaricp_connections_acquire_seconds_count{namespace="arsenal"}[1m]))
```

### 2.5 Dependencies: model, tools, limiter, router

```promql
# Model-call p99. Time inside the provider (here the mock); admission wait is excluded.
histogram_quantile(0.99, sum by (le) (rate(arsenal_llm_request_seconds_bucket{namespace="arsenal"}[1m])))

# Admission decisions per second: granted vs rejected (fleet-wide limit LLM_ADMISSION_RPS)
sum by (outcome) (rate(arsenal_llm_admission_total{namespace="arsenal"}[1m]))

# Tool outcomes: success | error | timeout | unknown_tool.
# A failed tool still yields an HTTP 200, so this is the only signal of degraded answers.
sum by (tool, outcome) (rate(arsenal_llm_tool_calls_total{namespace="arsenal"}[1m]))

# Redis limiter: 1 = circuit open, pods are using their local fallback buckets
max(arsenal_ratelimit_circuit_open{namespace="arsenal"})
sum(rate(arsenal_ratelimit_fallback_decisions_total{namespace="arsenal"}[1m]))
sum(rate(arsenal_ratelimit_primary_failures_total{namespace="arsenal"}[1m]))

# Router decisions by route, and how often it fell back to HYBRID
sum by (route, fallback) (rate(arsenal_router_decisions_total{namespace="arsenal"}[1m]))
```

### 2.6 Kubernetes

GKE's managed kube-state-metrics exports a subset of the upstream metrics. If a series is
missing, the `kubectl` column always works.

| Signal | PromQL | kubectl |
|---|---|---|
| HPA desired vs current | `kube_horizontalpodautoscaler_status_desired_replicas{namespace="arsenal"}` and `..._current_replicas` | `kubectl -n arsenal get hpa -w` |
| Restarts | `sum by (pod) (increase(kube_pod_container_status_restarts_total{namespace="arsenal"}[10m]))` | `kubectl -n arsenal get pods` |
| Why the last restart | (reason labels may not be exported) | `kubectl -n arsenal get pods -o custom-columns='POD:.metadata.name,RESTARTS:.status.containerStatuses[0].restartCount,REASON:.status.containerStatuses[0].lastState.terminated.reason,EXIT:.status.containerStatuses[0].lastState.terminated.exitCode'` |
| Evictions | n/a | `kubectl get events -A --field-selector reason=Evicted` |
| Node-level OOM | n/a | `kubectl get events -A --field-selector reason=SystemOOM` |
| Probe failures | n/a | `kubectl -n arsenal get events --field-selector reason=Unhealthy` |
| Pending pods | n/a | `kubectl get events -A --field-selector reason=FailedScheduling` |
| Node pressure | n/a | `kubectl describe node <node>` (Conditions: MemoryPressure, DiskPressure) |

### 2.7 Cloud SQL and Memorystore

These come from Cloud Monitoring metric types. In Metrics Explorer's PromQL tab they can be
queried as, for example, `cloudsql_googleapis_com:database_postgresql_num_backends`.

| Metric type | Watch for |
|---|---|
| `cloudsql.googleapis.com/database/postgresql/num_backends` | approaching `max_connections` (500) |
| `cloudsql.googleapis.com/database/cpu/utilization` | above 0.8 sustained |
| `cloudsql.googleapis.com/database/memory/utilization` | above 0.9 |
| `cloudsql.googleapis.com/database/up` | 0 during a failover |
| Cloud SQL Query Insights (console) | top queries by time, lock waits |
| `redis.googleapis.com/stats/cpu_utilization` | Redis runs commands on one thread, and the token bucket is one hot key |
| `redis.googleapis.com/clients/connected` | about one connection per pod; jumps on failover reconnects |
| `redis.googleapis.com/replication/role` | flips during `redis-failover` |

### 2.8 Load generator

- Live: `kubectl -n loadgen logs -f -l job-name=k6-load-test --max-log-requests=4`.
- After the run: `chaos-lab/results/<timestamp>/` holds each generator's summary plus the HPA and event snapshots.
- Key k6 metrics:
  - `shed` (429 rate).
  - `upstream_503`.
  - `hard_failures` (other 5xx, timeouts, resets).
  - `latency_when_served` (200s only).
  - `dropped_iterations`: the generator could not keep the schedule. The cause is in-flight requests exceeding `MAX_VUS`, which is itself a latency signal.

---

## 3. Telling failure modes apart

The deployment's resource settings (`k8s/app/deployment.yaml`) are chosen so each of these
shows up distinctly:

- CPU: request 1, limit 2.
- Memory: request 1.5 Gi, limit 2 Gi. The pod is Burstable QoS.
- Heap: 70% of the limit.

| | CPU throttling | Container OOMKill | JVM heap OOM | Liveness restart | Node-pressure eviction |
|---|---|---|---|---|---|
| **Who acts** | Kernel CFS scheduler | Kernel OOM killer (cgroup) | The JVM itself | Kubelet | Kubelet |
| **Trigger** | 200 ms of CPU used within a 100 ms period (2-core quota) | Container memory over its 2 Gi limit | Heap over ~1.4 Gi | 6 failed probes in a row (~60 s) | Node `memory.available` under the eviction threshold |
| **Process killed?** | No. Paused until the next period | Yes, SIGKILL | Yes, exits on purpose | Yes, SIGTERM then SIGKILL | Yes. Hard eviction gives no grace period |
| **Evidence** | Throttling ratio up, p99 up, average CPU looks fine | `reason: OOMKilled`, exit 137 | Exit code 3, OOM message in previous logs | `Unhealthy` events, exit 143 | `Evicted` event, pod `Failed` |
| **What happens next** | Same pod keeps running, slower | Same pod; container restarts in place | Same pod; container restarts | Same pod; container restarts | Pod deleted; ReplicaSet schedules a replacement, maybe elsewhere |

### 3.1 CPU throttling (and its look-alike, contention)

**Mechanism.** A 2-core limit becomes a CFS quota of 200 ms of CPU time per 100 ms period.
When a pod's threads use the quota early in a period, all of them wait for the next one.

- G1 runs parallel GC threads.
- The JIT compiles in bursts.
- Virtual threads run on carrier threads.

Together these can use 200 ms in 40 ms of wall time, then stall for 60 ms. Requests that arrive
during the stall wait, so p99 rises **while average CPU looks moderate**. The JVM sizes its
carrier pool and GC threads from the limit (`availableProcessors()` = 2).

**Look-alike: contention.** The app nodes are overcommitted on CPU:

- About 7 pods fit per c2-standard-8 by request (1 core each).
- Their combined limits are about 14 cores on an 8-core node.

When the node is busy, pods only get their share by request (~1 core each), even though no
quota is hit. So throttling stays low, the node sits near 100%, and latency still rises.

**Tell them apart:**

- High throttling ratio: quota. Either raise or remove the limit, or reduce bursts.
- Low throttling with the node near 100%: contention. Add nodes or raise requests.

**Mitigations and trade-offs:**

- Many teams remove CPU limits and keep requests. That trades throttling for noisy-neighbour risk.
- Others set the limit equal to the request (Guaranteed QoS) and scale horizontally earlier.
- Here the limit stays on purpose, so throttling is visible.

### 3.2 Container OOMKill (exit 137)

**Mechanism.** The kernel kills the container when its cgroup memory exceeds 2 Gi. Heap is
capped at 70% (~1.4 Gi). The other ~600 Mi holds:

- Metaspace and the code cache.
- GC data structures.
- Thread stacks and direct buffers.
- Malloc arenas.

If non-heap use grows past what is left, the container is killed **without any Java
OutOfMemoryError**.

**Evidence:**

- `lastState.terminated.reason: OOMKilled`, `exitCode: 137`.
- `container_memory_working_set_bytes` touches the limit just before the kill.
- No OOM message in the logs.

**Subtle case.** `OOMKilled` while the pod's usage was **below** its limit means a node-level
OOM: the kubelet didn't evict fast enough, so the kernel's global OOM killer chose a victim.
Look for a `SystemOOM` node event. The `memory-pressure` experiment can produce this
(section 4.9).

### 3.3 JVM heap OOM (exit 3)

**Mechanism.** The heap fills up (live set plus allocation rate beat the GC). `-XX:+ExitOnOutOfMemoryError`
makes the JVM exit at once with code 3. A half-dead JVM that still answers probes would be worse.

**Evidence:**

- Exit code 3, reason `Error`.
- `kubectl logs --previous` shows `Terminating due to java.lang.OutOfMemoryError`.
- Before it: `jvm_memory_usage_after_gc` climbs toward 1 and `jvm_gc_overhead` rises.

**Typical cause here.** In-flight requests multiplied by per-request memory. Virtual-thread
stacks live on the heap, so a latency increase (more in-flight requests, by Little's law) is
also a heap increase (section 4.7).

### 3.4 Liveness restart storm

**Mechanism.** A tight liveness probe on a throttled or GC-bound pod times out. The kubelet
restarts the container, and capacity drops. The surviving pods take its load and slow down,
then fail their probes too. This is a cascading failure triggered by a health check.

**Prevented here by:**

- Liveness checks only that the JVM serves HTTP (`livenessState`), never downstreams.
- Tolerance: 10 s period, 5 s timeout, 6 failures, so about 60 s of consecutive failure before a restart.
- A startup probe allows 3 minutes for a cold start.
- Readiness may fail fast. It only removes the pod from the Service; it never restarts it.

**Evidence of a storm:**

- `Unhealthy` events followed by `Killing` events.
- Exit code 143 (SIGTERM), or 137 if the 45 s grace period runs out.
- Restarts correlated across pods.

**Experiment idea.** Set `timeoutSeconds: 1` and `failureThreshold: 1` on the liveness probe,
then run the 3x spike. Restarts cascade.

### 3.5 Node-pressure eviction

**Mechanism.** The kubelet watches node `memory.available`. Below the hard threshold (GKE
default 100 Mi), it evicts pods in this order:

1. Pods using more than their request, largest excess first.
2. Then by priority.
3. Then by usage.

QoS order follows from that: BestEffort first, Burstable over-request next, Guaranteed last.
`agentic-service` is Burstable (request 1.5 Gi, limit 2 Gi), so above 1.5 Gi it is a candidate.
Hard eviction kills **without a grace period**: no preStop and no graceful shutdown, so
in-flight requests fail.

**Ephemeral storage** evicts the same way. The container has a 1 Gi limit; logs plus `/tmp`
(512 Mi `emptyDir`) count toward it.

**Evidence:**

- `Evicted` events, and the pod in `Failed` with an eviction message.
- The node shows `MemoryPressure=True`.
- The ReplicaSet replacement may land on another node.

**Not the same as preemption.** Preemption is the scheduler removing lower-priority pods to
fit a higher-priority one. **Not the same as API eviction** either: `kubectl drain` uses the
Eviction API, which respects PodDisruptionBudgets and grace periods (section 4.4).

### 3.6 Connection-pool exhaustion

**Mechanism.** Every pod keeps a fixed Hikari pool (`DB_POOL_SIZE`). Pods × pool must stay
below Cloud SQL `max_connections` (500).

- Defaults: HPA max 20 × 10 = 200.
- When the budget is exceeded:
  - New connections are refused (`too many clients` or `remaining connection slots are reserved`).
  - Threads queue for a connection for up to `connection-timeout` (2 s), then fail.

**Evidence:**

- `hikaricp_connections_pending` stays above 0.
- `hikaricp_connections_timeout_total` climbs.
- Mean acquire time approaches 2 s.
- `num_backends` is flat at its maximum.
- Enterprise-route latency rises by about 2 s.
- New pods fail at startup (Flyway needs a connection), giving CrashLoopBackOff.

**The trap.** The HPA reacts to CPU and adds pods. Each new pod asks for more connections, so
**scaling out makes it worse**: the bottleneck has moved from the stateless tier to the
database (section 6.2, item 8).

### 3.7 Grey failure: failures inside HTTP 200s

**Mechanism.** On the enterprise route, the model calls SQL tools. When a tool fails (pool
timeout, failover, statement timeout), the adapter returns the failure to the model as an
`is_error` tool result. The model writes an answer anyway, and the HTTP status is 200.

Error-rate dashboards stay green while answers degrade.

**Evidence:**

- `arsenal_llm_tool_calls_total{outcome=~"error|timeout"}` rises.
- `Tool ... failed` WARN lines in the logs.
- The HTTP error rate stays flat.

This counter was added for the lab because, without it, the failure was invisible in metrics.

**Lesson.** Measure correctness signals (tool success, grounding), not only transport status.
An SLO on "200 OK" can be met by a system that is answering wrongly.

---

## 4. Experiments and expected signals

Run fault experiments during the 6-minute hold at peak, from 5:00 to 11:00 into the run.
`TIME_SCALE=2` doubles every stage, giving a 12-minute hold, 43 minutes and ~4.7M requests.
Run one experiment per window, and always undo it (`llm-restore`, `uncordon`, `memory-restore`,
`db-pool-restore`) before the next.

### 4.1 Load profile timeline (built in, no fault injection)

Stage targets are `PEAK_RPS` multiples. 80% of traffic is agent queries; 20% goes to the
CPU-only synthetic endpoint.

| Time (mm:ss) | Stage | Expect | Pass if |
|---|---|---|---|
| 0:00-2:00 | Warm-up to 0.1x | High p99 from JIT compilation and cold pools | (don't judge this stage) |
| 2:00-5:00 | Ramp to 1x | HPA starts adding pods as CPU passes 60% of request | No 5xx; p99 settles |
| 5:00-11:00 | **Hold 1x** | Steady state. Record the baseline: p50/p99, cores per pod, throttling, replicas | Agent p95 < 2.5 s, p99 < 5 s |
| 11:00-12:40 | 2x spike: 20 s up, 60 s hold, 20 s down | LLM calls 7,360/s against a 6,000/s admission limit, so some 429s; HPA scales; p99 bump | Only 429s, no hard failures |
| 12:40-15:40 | Recovery at 1x | Latency returns to baseline; pods from the spike stay (300 s scale-down window) | p99 back to baseline within ~2 min |
| 15:40-16:30 | **3x flash crowd**: 10 s up, 30 s hold, 10 s down | Faster than any autoscaler. Shedding jumps; synthetic endpoint throttles | Hard failures < 1% |
| 16:30-18:30 | Recovery at 1x | As above; this is where metastable failures show | Back to baseline |
| 18:30-21:30 | Ramp down to 0 | Scale-in after 300 s, 20%/min. preStop plus graceful shutdown | No errors during scale-in |

### 4.2 Admission arithmetic (why the spikes are shed)

| Load | Agent req/s | Model calls/s (×2.3) | Admission (6,000/s + burst 2,000) | Rejected calls |
|---|---|---|---|---|
| 1x | 1,600 | 3,680 | passes | ~0% |
| 2x | 3,200 | 7,360 | burst covers ~1.5 s | ~18% |
| 3x | 4,800 | 11,040 | burst covers ~0.4 s | ~46% |

Where 2.3 calls per request comes from:

- A direct request makes 2 model calls: router, then answer.
- An enterprise request makes 3: router, `tool_use`, then the final answer.
- With 30% enterprise traffic, that averages 2.3 calls per agent request.

A request that loses its third call has already spent two admitted calls, so goodput falls
faster than the rejection rate suggests (section 6.2, item 5).

### 4.3 `kill-pods`: ungraceful loss of a third of the fleet

- **Hypothesis:** in-flight requests on the killed pods fail. Everything else continues, and capacity returns within about a minute.
- **Expect:**
  - A short `hard_failures` blip (connection resets).
  - The ReplicaSet recreates the pods.
  - The survivors' CPU, throttling and p99 rise until the new pods pass startup and JIT warm-up (~30-90 s).
  - The HPA may add pods.
- **Pass if:** hard failures stop within seconds, and p99 returns to baseline within ~2 min.
- **Teaches:** the cost of ungraceful termination, compared with `drain-node`. Warm-up is part of capacity.

### 4.4 `drain-node`: planned disruption

- **Hypothesis:** zero failed requests, because the drain respects the PDB (maxUnavailable 1) and every pod shuts down gracefully.
- **Expect:**
  - Pods leave one at a time.
  - Each runs `preStop: sleep 10` while kube-proxy removes its endpoint, then Spring drains in-flight requests (up to 30 s).
- **Pass if:** `hard_failures` stays at 0. Undo with `chaos.sh uncordon`.
- **Teaches:**
  - Endpoint removal and SIGTERM happen concurrently. Without the preStop sleep, a terminating pod still receives new connections for a moment.
  - PDBs bound voluntary disruption only, not crashes.

### 4.5 `redis-failover`: limiter backend fails over

- **Hypothesis:** agent traffic is unaffected. The limiter fails open to per-pod buckets.
- **Expect:**
  - Redis commands time out (250 ms) during the failover.
  - `arsenal_ratelimit_circuit_open` goes to 1 for at least 10 s, and `arsenal_ratelimit_fallback_decisions_total` climbs.
  - The circuit closes after the first successful call. Memorystore keeps the primary endpoint IP, so clients reconnect without configuration changes.
- **Pass if:** no increase in 5xx; agent success rate unchanged.
- **Teaches the trade-off:**
  - The fallback share is `6000 / LLM_ADMISSION_EXPECTED_REPLICAS` = 2,000 calls/s per pod.
  - With the HPA at 10 pods, the fleet admits up to 20,000 calls/s during the failover, more than three times the intended limit.
  - Fail-open protects availability and sacrifices the quota; fail-closed would do the opposite (section 6.2, item 12).

### 4.6 `sql-failover`: database HA failover

- **Hypothesis:** only the enterprise route degrades, and the pool recovers without restarts.
- **Expect:**
  - `database/up` drops while the standby is promoted (typically about a minute).
  - Connections reset, then Hikari pending and timeouts spike.
  - Enterprise tool calls fail, but responses stay **200** (grey failure, section 3.7).
  - Direct requests are untouched.
  - Readiness does not include the database, so pods stay in the Service.
- **Pass if:** no 5xx on the direct route, and tool errors return to ~0 after promotion.
- **Teaches:**
  - Blast radius by route.
  - If readiness included the database, a 30%-of-traffic problem would become a 100% outage.

### 4.7 `llm-brownout [ms]`: dependency slows down (default +2,000 ms per call)

- **Hypothesis:** at the same arrival rate, in-flight requests grow in proportion to latency (Little's law). The rate limiter does not stop it.
- **Expect:**
  - Direct requests take ~4 s longer and enterprise requests ~6 s.
  - Fleet-wide in-flight agent requests go from ~2,000 to ~9,400 (1,600/s × ~5.9 s).
  - Heap after GC and GC overhead rise.
  - k6 approaches its agent VU cap (10,200) and reports `dropped_iterations`.
  - The 429 rate does **not** increase: admission limits rate, not concurrency.
- **Pass if:** no OOMKills and no exit-3 restarts. If they happen, the service is missing a concurrency limit.
- **Caution:**
  - Every agent request makes 2-3 sequential model calls, so the delay counts 2-3 times.
  - From ~3,000 ms, enterprise requests pass the 10 s client timeout. From ~4,000 ms, direct ones do too, hard failures pass 50%, and the money guard aborts the run.
- **Teaches:** latency is load. Rate limits don't bound concurrency; bulkheads and adaptive concurrency limits do.

### 4.8 `llm-outage`: dependency fails

- **Hypothesis:** agent requests fail fast with 503 + `Retry-After`. Synthetic traffic stays healthy.
- **Expect:**
  - Each model call is retried by the SDK (`max-retries: 2`, with backoff), so a failing call takes seconds, not milliseconds.
  - The router does not fall back on transport errors, which would only double failed spend.
  - The `upstream_503` share approaches the agent share of traffic (80%).
  - The synthetic endpoint's p99 is unchanged.
- **Pass if:** agent failures are 503s, not timeouts or 500s; synthetic p99 unchanged. `llm-restore` recovers within seconds.
- **Teaches:**
  - Retry amplification: the provider sees up to 3 attempts per admitted call, because admission counts calls, not attempts.
  - Why slow failures are worse than fast ones (Little's law again).
  - Why 503 and 429 mean different things.

### 4.9 `memory-pressure`: node runs out of memory

- **Hypothesis:** the kubelet evicts the memory hog before anything else. It is Burstable, with a 64 Mi request, using gigabytes.
- **Expect:** the hog grows 1 GiB every 5 s. The race between the kubelet (it checks about every 10 s) and the kernel decides the outcome:
  - Either `Evicted` (kubelet won), or `SystemOOM` plus an `OOMKilled` container that was below its own limit (kernel won).
  - App pods above their 1.5 Gi request may also be evicted if pressure persists.
- **Pass if:** you can explain which mechanism acted, from events alone. Undo with `memory-restore`.
- **Teaches:**
  - QoS classes and eviction ranking.
  - Kubelet versus kernel.
  - Why production services often run Guaranteed QoS (memory request = limit).

### 4.10 `db-pool-exhaustion [n]`: connection budget exceeded (default 100 per pod)

- **Hypothesis:** from 5 pods (5 × 100 = 500), connections run out. The HPA makes it worse.
- **Expect:**
  - A rolling update with the new pool size.
  - `num_backends` pinned at the maximum; Hikari pending and timeouts.
  - Enterprise tool errors at HTTP 200.
  - New pods fail at startup with CrashLoopBackOff.
  - Direct requests unaffected unless pods crash.
- **Pass if:** (designed to fail) you can show scale-out increasing database saturation. Undo with `db-pool-restore`.
- **Teaches:**
  - Capacity budgets span tiers.
  - Fixes: a connection proxy (PgBouncer, or Cloud SQL's managed connection pooling where the edition offers it), smaller pools, or tying `maxReplicas` to the database budget.

---

## 5. Stop, abort, clean up

| Situation | Action |
|---|---|
| Stop the load now | Ctrl-C in `run-load-test.sh` deletes the Job. Or `kubectl -n loadgen delete job k6-load-test` |
| The system is down and burning credits | Nothing to do: the k6 money guard aborts after 2 minutes of > 50% hard failures |
| A generator stays Pending | `loadgen_max_nodes` must be at least `K6_PARALLELISM + 1`. The script gives up after 15 min and deletes the Job |
| Undo a fault | `chaos.sh llm-restore`, `uncordon`, `memory-restore` or `db-pool-restore` |
| Done for the day | `./chaos-lab/scripts/teardown.sh`. Never leave the lab up idle: ~$3.16/h after deploy, ~$152 over a weekend |
| State lost or teardown failed | `gcloud projects delete <PROJECT_ID> --quiet` |

The README's [Teardown](README.md#teardown) section has the exact commands and a verification
checklist.

---

## 6. Explaining degradation in an L6 interview

An L5 answer explains what broke. An L6 answer explains:

- why the system degraded the way it did, with numbers;
- which signals proved it;
- which trade-off was accepted, and what to change next and at what cost.

The lab gives you real numbers to use.

> The quoted figures in 6.1 and 6.3 show the expected *shape* from the design arithmetic. They
> are not measurements. Replace them with the numbers from your own run (section 7).

### 6.1 Structure: shape, mechanism, evidence, mitigation, trade-off

1. **Shape.** State the user-visible impact against the SLO.
   *"During the 3x flash crowd, agent p99 went from 2.1 s to 6 s for 50 seconds, and 40% of agent requests were shed with 429."*
2. **Mechanism.** Give the causal chain, not a list of symptoms.
   *"Arrivals tripled in 10 s. Autoscaling needs about 60-90 s, so the existing pods ran at their CPU quota. Admission rejected calls above 6,000/s, and the CPU-only endpoint queued behind throttled cores."*
3. **Evidence.** Name the signals that prove the chain and rule out alternatives.
   *"Throttling ratio went from 5% to 45%, HPA desired was 14 against 8 current, no restarts, and the rejected admission counter matched the 429 count."*
4. **Mitigation.** Split it into what worked automatically and what you would change.
   *"Shedding kept the served p99 bounded. I'd move admission to the request edge and add headroom for spikes shorter than the scale-up time."*
5. **Trade-off.** Say what each fix costs.
   *"Edge admission rejects some requests that would have succeeded; headroom costs about 30% more idle capacity; removing CPU limits risks noisy neighbours."*

### 6.2 The concepts, with this lab's numbers

1. **Little's law: L = λW.** Concurrency equals arrival rate times latency. At 1x: 1,600 agent
   req/s × ~1.25 s ≈ 2,000 in flight. Add 2 s per model call and it becomes ~9,400 at the same
   arrival rate. Every per-request resource scales with it: heap, sockets, VUs, connections.
   *Latency is load.*

2. **Utilization and the queueing knee.** For a simple queue, waiting time grows like
   `S / (1 - ρ)`: 2.5× the service time at 60% utilization, 10× at 90%. This is why the HPA
   targets 60% of request and not 90%. Headroom is what absorbs variance while new capacity
   starts.

3. **Open vs closed load models; coordinated omission.** A closed model (N users in a loop)
   slows down with the system and under-reports latency. The lab uses `ramping-arrival-rate`:
   requests arrive on schedule regardless. When k6 cannot keep the schedule it reports
   `dropped_iterations` instead of hiding the stall.

4. **Autoscaling lag vs spike duration.**
   - Time to new capacity:
     - Metrics resolution plus the HPA sync (~15-30 s).
     - Scheduling.
     - JVM start, Flyway and readiness (~30-60 s).
     - Total about 60-90 s, longer if new nodes are needed.
   - The 3x crowd lasts 50 s. Autoscaling handles trends; spikes are handled by headroom,
     shedding and queues.
   - Also note the 300 s scale-down window. Pods added for the 2x spike are still there when
     the 3x spike arrives 3 minutes later.

5. **Load shedding and goodput.**
   - A 429 is cheap, fast and retryable; a timeout costs full work and then fails. Shedding
     early keeps served latency bounded.
   - Per-call admission wastes work: a request rejected at its third model call has spent two.
   - Better: admit at the edge, per request, weighted by expected cost. The 429 vs 503 split
     tells on-call "scale us" from "look upstream".

6. **Rate limits don't bound concurrency.** In the brownout the call rate is unchanged, so the
   rate limiter admits everything. Meanwhile in-flight work grows 4-5×. Concurrency limits
   (bulkheads, or adaptive limits that track latency, like TCP Vegas) bound memory and threads;
   rate limits protect downstream quotas. You usually need both.

7. **Retries, amplification, metastable failure.**
   - The SDK retries twice, so a dependency outage triples provider attempts.
   - A client that also retries 3 times makes it 9×.
   - A metastable failure stays degraded after the trigger is gone, because retries, timeouts
     and abandoned work keep the load high. Watch the recovery stages for it.
   - Example here: k6 gives up at 10 s, but the server's model timeout is 180 s, so the server
     keeps working on abandoned requests.
   - Fixes:
     - Retry budgets (cap retries at about 10% of requests).
     - Jittered backoff.
     - Circuit breakers.
     - Propagating the client's deadline so work stops when nobody is waiting.

8. **Bottleneck migration.**
   - Scaling the stateless tier moves the bottleneck to the shared one: Cloud SQL connections
     here, or the single Redis key.
   - The Universal Scalability Law describes it. Throughput is
     `N / (1 + α(N-1) + βN(N-1))`, where α is contention on shared resources and β is
     coordination cost. Past the peak, adding nodes *reduces* throughput.
   - `db-pool-exhaustion` demonstrates it: the HPA adds pods and the database gets worse.
   - Capacity is a budget across tiers, which is why `maxReplicas` is chosen with
     `max_connections` in mind.

9. **Throttling vs contention, and the CPU-limits debate.**
   - Throttling: the pod hit its own quota.
   - Contention: the node is full, and the pod gets its share by request.
   - Both raise p99 while average CPU looks fine.
   - Removing limits fixes throttling, but trades isolation for efficiency.

10. **Kubernetes failure semantics.**
    - OOMKill (kernel, exit 137, restart in place).
    - Heap OOM (JVM, exit 3).
    - Eviction (kubelet, no grace period, rescheduled).
    - Liveness restart (exit 143).
    - Drain (Eviction API, PDB, graceful).
    - Liveness probes must check only the process, or a slow dependency becomes a restart storm.

11. **Grey failure.** Transport success is not correctness: tool failures inside HTTP 200s.
    Instrument the semantics (tool outcomes, grounding) and put SLOs on what users experience.

12. **Fail-open vs fail-closed.**
    - When Redis fails over, the limiter fails open to per-pod buckets sized for 3 replicas.
    - With 10 pods that admits 3× the intended rate.
    - Fail-open fits when the downstream has its own protection: the provider's 429s are the
      backstop.
    - Fail-closed fits when over-admission costs real money or safety.
    - Size the fallback from the live replica count, not a constant.

13. **L4 load balancing and connection pinning.** A ClusterIP Service balances *connections*,
    not requests. Long-lived keep-alive connections stay on the pods that existed when they
    were opened, so new pods from the HPA receive little traffic. Tomcat's
    `max-keep-alive-requests: 1000` closes connections periodically so clients reconnect and
    traffic rebalances. Per-pod request rate shows the skew.

### 6.3 Worked answer: "p99 tripled during a spike. Walk me through it."

> "The SLO is p99 under 5 s for agent queries. At the 3x flash crowd, served p99 reached about
> 6 s for roughly 50 seconds, and around 40% of agent requests got 429s. There were no 5xx and
> no restarts.
>
> The mechanism is a step change faster than our scale-up time. Arrivals tripled in 10
> seconds; new pods take 60 to 90 seconds to become useful. For those seconds the existing
> pods ran at their 2-core quota: throttling went from about 5% to 45% of CFS periods while
> average CPU looked moderate, which is why CPU dashboards didn't explain the latency.
> Admission control in Redis rejected model calls above 6,000 per second, about 46% of
> calls. That kept the requests we did serve within a bound. The CPU-only synthetic endpoint
> has no admission, so it simply queued behind throttled cores, which is where its p99 came
> from.
>
> Evidence: the HPA's desired replicas jumped to 14 while current stayed at 8, the rejected
> admission counter matched the 429 count, there were zero OOMKills or probe failures, and p99
> returned to baseline within two minutes. So this was not metastable.
>
> What I'd change: admission per request at the edge, weighted by cost, because rejecting a
> request at its third model call wastes the first two. Second, either keep about 30% more
> headroom or remove CPU limits, depending on whether we value spike tolerance or isolation
> more. Third, scale on in-flight requests rather than CPU, since that is the leading
> indicator. Each costs something: idle spend, noisy-neighbour risk, or an extra metrics
> adapter."

### 6.4 Follow-ups and crisp answers

| Question | Answer |
|---|---|
| Why not just autoscale faster? | Startup time is the floor: scheduling, image, JVM, warm-up. Use pre-warmed headroom, scheduled scaling for known peaks, and shedding for everything else |
| Why 429 instead of queueing? | Queues add latency to every request and hide overload until timeouts. Shedding fails a few requests fast and keeps the rest within SLO. Bounded queues with a deadline are the middle ground |
| How do you pick the HPA target? | From the queueing knee and the scale-up time: enough headroom to absorb the growth rate × scale-up time. Validate with a spike test like this one |
| Why not scale on memory? | JVM heap is sized at start and rarely shrinks. Memory tracks the heap setting, not load. It scales up and never down |
| What would you alert on? | SLO burn rate (multi-window), not CPU. Page on fast burn; ticket on slow burn. Use causes (throttling, pool pending) for diagnosis, not paging |
| How do you know the load test is valid? | Open model, generator separate from the system under test, `dropped_iterations` = 0, synchronized start, and server-side histograms as the source of truth |
| Single Redis key is a hot spot? | Yes. One EVALSHA per model call, at 6,000-11,000 calls/s, is well within one Redis thread. Beyond that: shard the bucket (N keys at rate/N), or lease tokens in batches to each pod |
| What about the DB at 10× traffic? | The connection budget breaks first. Add a pooling proxy, read replicas for the read-only tools, cache hot lookups, and reject at the edge before the database sees the load |

### 6.5 What makes it an L6 answer

- **Quantify.** Use rates, latencies, ratios and time constants, not "it got slow".
- **Causal chain over symptom list.** Each step should cause the next, with a metric for each link.
- **Name the trade-off you accepted.** Every mitigation costs money, complexity or correctness.
- **Blast radius.** Which routes, tenants or features were affected, and how isolation (bulkheads, routes, readiness design) contained it.
- **What you would measure next.** Admit what the lab does not show: a real provider's rate limiting, multi-zone failure, the edge load balancer.
- **Operational close.** SLOs and error budgets, runbook updates, a game day to re-test the fix.

---

## 7. Post-run incident report template

Copy into the results folder of a run (`chaos-lab/results/<timestamp>/REPORT.md`).

```markdown
# <Experiment> under <load> — <date>

## Summary
One paragraph: what was injected, what users would have seen, whether SLOs held.

## Impact
- Window: <start>–<end> (UTC), duration
- Agent p99 / served p99 / shed % / hard failures % (k6 + server histograms)
- Routes affected: direct | enterprise | synthetic

## Timeline (UTC)
| Time | Event | Signal |
|---|---|---|
| | Fault injected / spike starts | |
| | First symptom | |
| | Automatic mitigation (HPA, shedding, failover) | |
| | Recovery to baseline | |

## Causal chain
Trigger → mechanism → symptom, one metric per link.

## What worked
## What didn't
## Hypotheses confirmed / refuted
## Action items (owner, cost/trade-off)
```
