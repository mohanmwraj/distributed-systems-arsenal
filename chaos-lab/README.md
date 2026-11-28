# chaos-lab (Phase 3)

Infrastructure as code plus a load and chaos suite that drives the Phase 1
[`agentic-service`](../agentic-service/README.md) past its limits on Google Cloud.

- **Terraform** provisions a high-compute GKE cluster, a multi-node Memorystore for Redis
  instance and a Cloud SQL for PostgreSQL instance.
- **k6** fires millions of requests at the service in spiky waves.
- **Fault injection** kills pods, fails over databases and slows down dependencies.
- **One command** destroys everything and proves nothing is left billing.

> [!WARNING]
> **This lab bills from the moment `terraform apply` finishes.**
>
> - About **$3.16/hour** idle after deploy, and up to **$5.98/hour** at full scale.
> - A forgotten weekend costs about **$152**.
>
> Tear down the same day: `./chaos-lab/scripts/teardown.sh` ([details](#teardown)).

**Further reading:**

- [ARCHITECTURE.md](ARCHITECTURE.md): diagrams, design decisions, capacity and cost model, limitations.
- [INCIDENT-PLAYBOOK.md](INCIDENT-PLAYBOOK.md): what to watch (p99, heap, CPU throttling, and more), how to tell failure modes apart, and how to explain degradation in an L6 interview.

## Contents

- [What's in the box](#whats-in-the-box)
- [Architecture at a glance](#architecture-at-a-glance)
- [Cost](#cost)
- [Prerequisites](#prerequisites)
- [Quickstart](#quickstart)
- [Teardown](#teardown)
- [Configuration](#configuration)
- [Experiments](#experiments)
- [Results](#results)
- [Layout](#layout)
- [Troubleshooting](#troubleshooting)
- [Changes to Phase 1](#changes-to-phase-1)
- [Verification status](#verification-status)

---

## What's in the box

| Deliverable | Where |
|---|---|
| Terraform for GKE, Redis and Cloud SQL | [`terraform/main.tf`](terraform/main.tf), [`variables.tf`](terraform/variables.tf), [`outputs.tf`](terraform/outputs.tf) |
| One-shot teardown, with the exact commands | [Teardown](#teardown), [`scripts/teardown.sh`](scripts/teardown.sh) |
| k6 load test: ramp up, hold maximum throughput, spikes, ramp down | [`load/load-test.js`](load/load-test.js) |
| Deployment with strict requests and limits, HPA, Service | [`k8s/app/deployment.yaml`](k8s/app/deployment.yaml), [`hpa.yaml`](k8s/app/hpa.yaml), [`service.yaml`](k8s/app/service.yaml) |
| Supporting manifests | [`k8s/app/`](k8s/app/): ConfigMap, ServiceAccount (Workload Identity), PodDisruptionBudget, PodMonitoring |
| Incident response playbook | [`INCIDENT-PLAYBOOK.md`](INCIDENT-PLAYBOOK.md) |
| Architecture, diagrams, design decisions | [`ARCHITECTURE.md`](ARCHITECTURE.md) |
| Mock LLM (WireMock): Messages API responses with realistic latency | [`k8s/mock-llm/`](k8s/mock-llm/) |
| Distributed k6 as an Indexed Job, with a synchronized start | [`k8s/loadgen/k6-job.yaml`](k8s/loadgen/k6-job.yaml) |
| Operator scripts | [`scripts/`](scripts/): `deploy.sh`, `run-load-test.sh`, `chaos.sh`, `teardown.sh` |

---

## Architecture at a glance

```mermaid
flowchart LR
  k6["k6 generators<br/>loadgen pool"] --> svc["agentic-service<br/>app pool, HPA 3-20"]
  svc -- "model calls" --> mock["mock LLM<br/>WireMock"]
  svc -- "admission token bucket" --> redis[("Memorystore Redis<br/>STANDARD_HA")]
  svc -- "SQL tools" --> sql[("Cloud SQL Postgres<br/>regional HA")]
  svc -.-> gmp["Managed Prometheus"]
```

- **Two node pools:** `app` (c2-standard-8, 3-6 nodes) runs only the service under test.
  `loadgen` (n2-standard-8, 0-5 nodes, tainted) runs k6 and the mock LLM.
- **No real model calls by default.** `agentic-service` sends Claude API calls to an in-cluster
  mock. Millions of requests cost zero tokens while the real router, tool loop, Cloud SQL
  queries and Redis admission control all run.

See [ARCHITECTURE.md](ARCHITECTURE.md) for the full topology, request sequence and degradation
graph.

---

## Cost

Approximate list prices (us-central1). The `estimated_hourly_cost_usd` Terraform output
recomputes them for your variables.

| State | $/hour | When |
|---|---|---|
| Idle, pools at minimum | 2.77 | Right after `terraform apply` |
| Idle after `deploy.sh` | **3.16** | The mock LLM keeps one load-generator node up |
| Full scale | 5.98 | 6 app + 5 load-generator nodes during a run |
| A 3-hour session | ~$12-15 total | |
| Forgotten for 48 hours | ~$152 total | |

$500 covers about 84 hours at full scale. The real risk is forgetting to tear down, not the
load test itself. Breakdown: [ARCHITECTURE.md section 9](ARCHITECTURE.md#9-cost-model).

---

## Prerequisites

| Requirement | Notes |
|---|---|
| A **dedicated** GCP project with billing | Teardown's last resort deletes the whole project, so don't share it. **Free-trial accounts are capped at 8 vCPUs** and cannot run the lab; credits on a paid billing account work |
| Project Owner (or equivalent) | Terraform enables APIs and creates IAM bindings. Budget alerts additionally need `billing.budgets.create` on the billing account |
| Quota in the region | `CPUS` ≥ 88, `C2_CPUS` ≥ 48, `N2_CPUS` ≥ 40, `SSD_TOTAL_GB` ≥ 850 at full scale. New projects often start lower; request increases a day ahead |
| `gcloud` + `gke-gcloud-auth-plugin` | `gcloud components install gke-gcloud-auth-plugin` |
| `terraform` ≥ 1.9 | Validated with 1.17 and google provider 8.12 |
| `kubectl` | Any version within one minor version of the cluster |
| JDK 21 | Only to build the image (Jib, no Docker needed). Skip it with `IMAGE=<existing image>` |
| bash ≥ 4, `curl`, `git` | Linux, macOS with Homebrew bash, WSL2, or Git Bash on Windows |

Check quota:

```bash
gcloud compute regions describe us-central1 --project <PROJECT_ID> \
  --flatten=quotas --format="table(quotas.metric,quotas.limit,quotas.usage)" \
  | grep -E "^(CPUS|C2_CPUS|N2_CPUS|SSD_TOTAL_GB) "
```

---

## Quickstart

All commands run from the repository root.

### 1. Point at your project

```bash
gcloud auth login
gcloud auth application-default login          # Terraform uses these credentials
gcloud config set project <PROJECT_ID>

cp chaos-lab/terraform/terraform.tfvars.example chaos-lab/terraform/terraform.tfvars
```

Edit `terraform.tfvars`:

- `project_id`.
- `master_authorized_cidrs`: your public IP as a /32 (`curl -s ifconfig.me`).
- `expires_on`.
- Optionally the budget alert settings.

### 2. Provision (about 15-25 minutes; billing starts here)

```bash
terraform -chdir=chaos-lab/terraform init
terraform -chdir=chaos-lab/terraform apply
terraform -chdir=chaos-lab/terraform output estimated_hourly_cost_usd
```

Cloud SQL (regional HA) and Memorystore take the longest.

### 3. Build and deploy (about 10 minutes)

```bash
./chaos-lab/scripts/deploy.sh
```

The script runs these steps in order:

1. Builds `agentic-service` with Jib and pushes it to the lab's Artifact Registry.
2. Creates Secrets from Terraform state.
3. Deploys the mock LLM and the service.
4. Enables kubelet/cAdvisor scraping.
5. Ends with a smoke request through a port-forward.

### 4. Smoke-test the load path (about 1 minute of load, ~12k requests)

```bash
SMOKE=1 ./chaos-lab/scripts/run-load-test.sh
```

The first run waits 2-4 minutes while the load-generator pool scales up from zero.

### 5. Full run (about 22 minutes, ~2.3 million requests)

```bash
./chaos-lab/scripts/run-load-test.sh
# PEAK_RPS=5000 ./chaos-lab/scripts/run-load-test.sh    ~5.8M requests
# TIME_SCALE=2  ./chaos-lab/scripts/run-load-test.sh    43 min, 12-minute hold at peak
```

Watch it live from another terminal:

```bash
kubectl -n arsenal get hpa,pods -w
kubectl -n loadgen logs -f -l job-name=k6-load-test --max-log-requests=4
```

Ctrl-C deletes the k6 Job. The k6 money guard aborts by itself if more than half of requests
hard-fail for 2 minutes.

### 6. Inject faults during the hold at peak (5:00-11:00 into the run)

```bash
./chaos-lab/scripts/chaos.sh llm-brownout 2000   # then: chaos.sh llm-restore
./chaos-lab/scripts/chaos.sh redis-failover
./chaos-lab/scripts/chaos.sh status
```

What to watch for each one: [playbook section 4](INCIDENT-PLAYBOOK.md#4-experiments-and-expected-signals).

### 7. Read the results

```bash
ls chaos-lab/results/            # one folder per run: k6 logs, summaries.jsonl, HPA, events, evictions
```

Fleet-wide percentiles come from Managed Prometheus
([playbook section 2](INCIDENT-PLAYBOOK.md#2-metrics-and-queries)), not from k6. Each k6 pod
sees only its own segment.

### 8. Tear down, the same day

```bash
./chaos-lab/scripts/teardown.sh
```

---

## Teardown

> [!IMPORTANT]
> Run this the moment you're done. Budget alerts **notify**; they never stop spending.

### One shot (recommended)

```bash
./chaos-lab/scripts/teardown.sh           # asks you to type the project id
YES=1 ./chaos-lab/scripts/teardown.sh     # no prompt
```

The script runs these steps in order:

1. Reads the Terraform outputs it needs before they disappear.
2. Stops the k6 Job and deletes the `arsenal` and `loadgen` namespaces. This removes anything
   created outside Terraform, such as a LoadBalancer Service or a PVC, which would otherwise
   keep billing and block VPC deletion.
3. Runs `terraform destroy -auto-approve`, retrying once after 60 s. The private services
   access peering sometimes reports "in use" right after Cloud SQL deletion.
4. Lists every billable resource type left in the project and exits non-zero if anything remains.

Everything is built to be destroyable:

- No deletion protection on the cluster or Cloud SQL.
- The bucket is `force_destroy`.
- APIs stay enabled.
- The peering is abandoned with the VPC instead of blocking destroy.

### Raw commands (if the script cannot run)

```bash
# 1. Remove in-cluster resources that could leave load balancers or disks behind
TF="terraform -chdir=chaos-lab/terraform"
gcloud container clusters get-credentials "$($TF output -raw cluster_name)" \
  --zone "$($TF output -raw cluster_location)" --project "$($TF output -raw project_id)"
kubectl delete namespace arsenal loadgen --wait=true --timeout=5m

# 2. Destroy everything Terraform created
terraform -chdir=chaos-lab/terraform destroy -auto-approve
```

If destroy fails with `Producer services ... are still using this connection`, wait a minute
and run it again.

### Verify nothing is billing

Every command should print `Listed 0 items` or nothing:

```bash
P=<PROJECT_ID>
gcloud container clusters list --project "$P"
gcloud compute instances list --project "$P"
gcloud compute disks list --project "$P"
gcloud compute forwarding-rules list --project "$P"
gcloud compute addresses list --project "$P"
gcloud sql instances list --project "$P"
gcloud redis instances list --region us-central1 --project "$P"
```

### Last resort: delete the project

```bash
gcloud projects delete <PROJECT_ID> --quiet
```

This stops all billing in the project immediately. The project can be restored for 30 days
(`gcloud projects undelete`), then it is purged.

Use it when:

- The Terraform state is lost.
- Destroy keeps failing.
- You simply want certainty.

Don't hand-delete resources one by one.

---

## Configuration

### Script environment variables

| Variable | Default | Used by | Effect |
|---|---|---|---|
| `PEAK_RPS` | 2000 (smoke: 200) | `run-load-test.sh` | Fleet-wide requests/s at 1x; total requests ≈ 1,165 × `PEAK_RPS` × `TIME_SCALE` |
| `TIME_SCALE` | 1 (smoke: 0.05) | `run-load-test.sh` | Stretches or compresses every stage |
| `K6_PARALLELISM` | 4 (smoke: 1) | `run-load-test.sh` | Generator pods, one per node. Needs `loadgen_max_nodes` ≥ this + 1 |
| `MAX_VUS` | 12000 (smoke: 1000) | `run-load-test.sh` | In-flight request ceiling across generators |
| `SMOKE` | 0 | `run-load-test.sh` | 1 = small, fast wiring check |
| `LLM_ADMISSION_RPS` | 6000 | `deploy.sh` | Fleet-wide model calls/s before 429. The 1x peak passes; the 2x and 3x spikes are shed |
| `IMAGE` | (build) | `deploy.sh` | Deploy an existing image instead of building |
| `REAL_LLM` | 0 | `deploy.sh` | 1 = real Claude API. Needs `ANTHROPIC_API_KEY` **and** `I_ACCEPT_LLM_COSTS=yes`. Never combine with `run-load-test.sh` |
| `DRY_RUN` | 0 | all | 1 = print mutating commands instead of running them |
| `YES` | 0 | `teardown.sh` | 1 = skip the confirmation prompt |

### Terraform variables (`terraform.tfvars`)

| Variable | Default | Notes |
|---|---|---|
| `project_id`, `master_authorized_cidrs` | (required) | Dedicated project; your IP as /32 |
| `region`, `zone`, `redis_alternative_zone` | us-central1, -a, -b | Redis replicas go to the alternative zone |
| `app_machine_type`, `app_min_nodes`, `app_max_nodes` | c2-standard-8, 3, 6 | The maximum caps the hourly burn |
| `app_spot`, `loadgen_spot` | false | Spot VMs: ~65% cheaper, but preemption adds noise to results |
| `loadgen_machine_type`, `loadgen_max_nodes` | n2-standard-8, 5 | Keep `loadgen_max_nodes` ≥ `K6_PARALLELISM` + 1 |
| `sql_tier`, `sql_high_availability`, `sql_max_connections` | db-custom-4-16384, true, 500 | HA off halves SQL cost and disables `sql-failover` |
| `redis_memory_gb`, `redis_replica_count` | 5, 2 | 5 GB is the minimum for read replicas |
| `billing_account_id`, `budget_alert_email`, `budget_amount_usd` | "", "", 500 | Optional alerts at 25/50/75/90/100% plus forecast |
| `expires_on` | "unset" | Label on every resource: when it must be gone |

### Load profile

The profile ramps up, holds maximum throughput, spikes, then ramps down. Timeline at
`TIME_SCALE=1`:

| Stage | Window (mm:ss) | Target |
|---|---|---|
| Warm-up | 0:00-2:00 | 0.1x |
| Ramp up | 2:00-5:00 | to 1x |
| **Hold maximum throughput** | 5:00-11:00 | 1x |
| Spike 1 | 11:00-12:40 | 2x (20 s up, 60 s hold) |
| Recovery | 12:40-15:40 | 1x |
| Flash crowd | 15:40-16:30 | 3x (10 s up, 30 s hold) |
| Recovery | 16:30-18:30 | 1x |
| Ramp down | 18:30-21:30 | to 0 |

Traffic mix:

- 80% `POST /api/v1/agent/query`, of which 30% take the enterprise (SQL tools) route.
- 20% `POST /api/v1/synthetic/batches`, which is CPU-only.

---

## Experiments

`./chaos-lab/scripts/chaos.sh <experiment>`. Run one at a time and undo it before the next.

| Experiment | What it does | Undo |
|---|---|---|
| `kill-pods` | SIGKILL a third of the app pods | (self-healing) |
| `drain-node` | Drain the busiest app node (respects the PDB) | `uncordon` |
| `redis-failover` | Memorystore manual failover | (automatic) |
| `sql-failover` | Cloud SQL HA failover | (automatic) |
| `llm-brownout [ms]` | Add latency to every model call (default 2000) | `llm-restore` |
| `llm-outage` | Every model call returns 529 | `llm-restore` |
| `memory-pressure` | Fill one app node's memory until eviction or OOM | `memory-restore` |
| `db-pool-exhaustion [n]` | Hikari pool of n per pod (default 100) | `db-pool-restore` |
| `status` | Nodes, pods, HPA, recent warnings | |

Hypotheses, expected signals and pass criteria for each:
[playbook section 4](INCIDENT-PLAYBOOK.md#4-experiments-and-expected-signals).

---

## Results

Each run writes `chaos-lab/results/<UTC timestamp>/` (git-ignored):

| File | Content |
|---|---|
| `k6-load-test-<i>-*.log` | Each generator's output and compact summary |
| `summaries.jsonl` | One JSON summary per generator: requests, latency, shed, 503, hard failures, dropped iterations, failed thresholds |
| `k6-job.yaml` | The exact rendered Job that ran |
| `hpa-before.txt`, `hpa-after.txt` | Replica counts around the run |
| `events-arsenal.txt`, `evictions.txt` | Kubernetes events, including OOMKills and evictions |

Write up a run with the template in
[playbook section 7](INCIDENT-PLAYBOOK.md#7-post-run-incident-report-template).

---

## Layout

```
chaos-lab/
├── README.md                     # this file
├── ARCHITECTURE.md               # diagrams, design decisions, capacity and cost model
├── INCIDENT-PLAYBOOK.md          # metrics, failure modes, experiments, L6 interview framing
├── terraform/
│   ├── main.tf                   # VPC, NAT, GKE (2 pools), Cloud SQL, Memorystore, AR, GCS, IAM, budget
│   ├── variables.tf              # sizing knobs, price table for the cost estimate
│   ├── outputs.tf                # connection details, secrets (sensitive), cost estimate
│   └── terraform.tfvars.example
├── k8s/
│   ├── namespaces.yaml           # arsenal (system under test), loadgen
│   ├── app/                      # deployment, hpa, service, pdb, configmap, serviceaccount, podmonitoring
│   ├── mock-llm/                 # WireMock deployment, service, mappings/ (Messages API responses)
│   └── loadgen/k6-job.yaml       # Indexed Job: execution segments + start barrier
├── load/load-test.js             # k6: open model, spiky profile, shed accounting, money guard
└── scripts/
    ├── common.sh                 # helpers: rendering, DRY_RUN, Terraform outputs
    ├── deploy.sh                 # build (Jib), push, secrets, mock, app, smoke test
    ├── run-load-test.sh          # distributed k6 run + results collection
    ├── chaos.sh                  # fault injection and undo
    └── teardown.sh               # destroy everything + verify nothing bills
```

---

## Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `apply` fails with a quota error | Request the quota from [Prerequisites](#prerequisites), or lower `app_max_nodes` / `loadgen_max_nodes` |
| `kubectl` times out | Your public IP changed (common with Cloud Shell and VPNs). Update `master_authorized_cidrs` and re-run `terraform apply` |
| `gke-gcloud-auth-plugin` not found | `gcloud components install gke-gcloud-auth-plugin` |
| Generators stay Pending; `run-load-test.sh` gives up after 15 min | The load-generator pool is at its maximum: `loadgen_max_nodes` must be at least `K6_PARALLELISM + 1` |
| `ImagePullBackOff` with `429 Too Many Requests` | Docker Hub's anonymous pull limit, shared through the single NAT IP. Copy the images (k6, WireMock, curl, busybox) into the lab's Artifact Registry, for example with `crane copy`, and point the manifests at the copies |
| `deploy.sh` smoke request fails | `kubectl -n arsenal logs deploy/agentic-service`: Flyway and Cloud SQL connectivity on first start, or the mock LLM not ready (`kubectl -n loadgen get pods`) |
| Jib push returns 401/403 | `gcloud auth login` as a user with Artifact Registry write access; the push uses `gcloud auth print-access-token` |
| A script fails on macOS with `mapfile: command not found` | macOS ships bash 3.2. `brew install bash` and make sure it comes first on `PATH` |
| `destroy` reports the service networking connection in use | Wait a minute and retry; `teardown.sh` does this once automatically |

---

## Changes to Phase 1

Phase 3 added two capabilities to `agentic-service`:

1. **Fleet-wide admission control for model calls.**
   - Implementation: a Redis Lua token bucket (`arsenal.llm-admission.*`). It fails open to per-pod buckets behind a 10-second circuit breaker.
   - Every model call takes a permit; a rejected one becomes a 429 with `Retry-After`.
   - The default backend is `none`, so local runs and tests are unchanged.
2. **A tool-outcome metric** (`arsenal.llm.tool.calls`). A failed tool still yields an HTTP 200,
   and this counter is the only signal of answers built on failed lookups.

Details: [ARCHITECTURE.md section 13](ARCHITECTURE.md#13-changes-made-to-phase-1).

---

## Verification status

**Verified locally:**

- Terraform `validate` and `fmt`.
- Phase 1: `./mvnw verify` passes.
- The mock LLM drove the real router and tool loop end to end.
- The k6 script ran against a local stack.
- Manifests pass structural checks.
- Scripts pass `bash -n`.

**Not verified:** there has been no `terraform apply` on a real project. That means no live
check of:

- the cluster, the gcloud flags or the Jib push;
- the managed Prometheus series GKE actually exports;
- k6 scheduling at scale.

The full matrix is in [ARCHITECTURE.md section 15](ARCHITECTURE.md#15-verification-status).
Run the smoke test (step 4) before relying on the full profile.
