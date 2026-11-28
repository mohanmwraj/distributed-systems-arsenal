#!/usr/bin/env bash
# =============================================================================================
# Launch the migration engine on Google Cloud Dataflow as a Flex Template.
#
#   ./migration-engine/scripts/deploy-dataflow.sh batch       # terabyte backfill, up to 500 workers
#   ./migration-engine/scripts/deploy-dataflow.sh streaming   # watch for new datasets, up to 300 workers
#
# Required environment:
#   PROJECT              GCP project id
#   BUCKET               bucket for templates, staging, temp, heap dumps and dead letters
#   CLOUD_SQL_INSTANCE   project:region:instance (private IP, IAM database auth enabled)
# Optional environment (defaults shown in the code below):
#   REGION, DATA_BUCKET, INPUT_PATTERN, SERVICE_ACCOUNT, SUBNETWORK, AR_REPO, IMAGE_TAG,
#   MACHINE_TYPE, NUM_WORKERS, MAX_WORKERS, HARNESS_THREADS, SQL_WRITER_SHARDS, SQL_POOL_PER_WORKER,
#   FLEXRS=1 (batch: cheaper, delayed-start capacity), UPDATE=1 (streaming: in-place update),
#   AT_LEAST_ONCE=1 (streaming: cheaper; window statistics may over-count, see ARCHITECTURE.md),
#   SKIP_TESTS=1, SKIP_BUILD=1 (reuse an existing template), DRY_RUN=1 (print, don't execute)
#
# One-time infrastructure (service account, roles, topics, subnet, registry): provision-gcp.sh.
# Flag names follow the gcloud reference for `dataflow flex-template build|run`. Confirm against
# `gcloud dataflow flex-template run --help` for your installed gcloud version before first use.
# =============================================================================================
set -euo pipefail

MODE="${1:-batch}"
if [[ "${MODE}" != "batch" && "${MODE}" != "streaming" ]]; then
  echo "usage: $0 batch|streaming" >&2
  exit 2
fi

: "${PROJECT:?set PROJECT to the GCP project id}"
: "${BUCKET:?set BUCKET (templates, staging, temp, dead letters)}"
: "${CLOUD_SQL_INSTANCE:?set CLOUD_SQL_INSTANCE as project:region:instance}"

REGION="${REGION:-us-central1}"
DATA_BUCKET="${DATA_BUCKET:-arsenal-documents}"                       # Phase 1 output bucket
INPUT_PATTERN="${INPUT_PATTERN:-gs://${DATA_BUCKET}/synthetic/*/dataset.jsonl}"
SERVICE_ACCOUNT="${SERVICE_ACCOUNT:-migration-worker@${PROJECT}.iam.gserviceaccount.com}"
SUBNETWORK="${SUBNETWORK:-regions/${REGION}/subnetworks/dataflow}"
AR_REPO="${AR_REPO:-dataflow}"
IMAGE_TAG="${IMAGE_TAG:-$(git rev-parse --short HEAD 2>/dev/null || date -u +%Y%m%d%H%M%S)}"
OUTPUT_TOPIC="projects/${PROJECT}/topics/${OUTPUT_TOPIC_NAME:-migrated-records}"
DLQ_TOPIC="projects/${PROJECT}/topics/${DLQ_TOPIC_NAME:-migration-dlq}"
# IAM database user for a service account = its email without ".gserviceaccount.com".
CLOUD_SQL_USER="${SERVICE_ACCOUNT%.gserviceaccount.com}"

IMAGE="${REGION}-docker.pkg.dev/${PROJECT}/${AR_REPO}/migration-engine:${IMAGE_TAG}"
TEMPLATE="gs://${BUCKET}/templates/migration-engine-${IMAGE_TAG}.json"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
JAR="${REPO_ROOT}/migration-engine/target/migration-engine-1.0.0-SNAPSHOT-bundled.jar"

# --- Sizing ---------------------------------------------------------------------------------
# Batch: CPU-bound JSON parsing over splittable files. n2-standard-8 gives 8 harness threads
# (one per vCPU) and 32 GB, ample for the bounded per-thread state this pipeline keeps.
# Streaming: fewer, memory-heavier workers. Streaming Engine moves shuffle and state off the
# workers, and the harness thread count is capped so threads waiting on a pooled SQL connection
# don't pile up into memory pressure.
if [[ "${MODE}" == "batch" ]]; then
  MACHINE_TYPE="${MACHINE_TYPE:-n2-standard-8}"
  NUM_WORKERS="${NUM_WORKERS:-50}"
  MAX_WORKERS="${MAX_WORKERS:-500}"
  JOB_NAME="${JOB_NAME:-migration-batch-$(date -u +%Y%m%d-%H%M%S)}"
else
  MACHINE_TYPE="${MACHINE_TYPE:-n2-highmem-4}"
  NUM_WORKERS="${NUM_WORKERS:-10}"
  MAX_WORKERS="${MAX_WORKERS:-300}"
  JOB_NAME="${JOB_NAME:-migration-streaming}"   # stable, so UPDATE=1 can replace it in place
  HARNESS_THREADS="${HARNESS_THREADS:-64}"
fi
# Database concurrency is bounded by writer shards, NOT by worker count:
#   connections <= min(SQL_WRITER_SHARDS, workers * SQL_POOL_PER_WORKER)
SQL_WRITER_SHARDS="${SQL_WRITER_SHARDS:-64}"
SQL_POOL_PER_WORKER="${SQL_POOL_PER_WORKER:-4}"

run() {
  if [[ "${DRY_RUN:-0}" == "1" ]]; then
    printf '+'; printf ' %q' "$@"; printf '\n'
  else
    "$@"
  fi
}

# --- 1. Build the fat jar (tests run unless SKIP_TESTS=1) -----------------------------------
if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  MVN_ARGS=(-B -pl migration-engine -Pbundle package)
  [[ "${SKIP_TESTS:-0}" == "1" ]] && MVN_ARGS+=(-DskipTests)
  run "${REPO_ROOT}/mvnw" "${MVN_ARGS[@]}"

  # --- 2. Package it as a Flex Template: container image + template spec on GCS ------------
  run gcloud dataflow flex-template build "${TEMPLATE}" \
    --project="${PROJECT}" \
    --image-gcr-path="${IMAGE}" \
    --sdk-language=JAVA \
    --flex-template-base-image=JAVA21 \
    --jar="${JAR}" \
    --env=FLEX_TEMPLATE_JAVA_MAIN_CLASS=com.arsenal.migration.MigrationPipeline
fi

# --- 3. Pipeline parameters ------------------------------------------------------------------
# Passed through to MigrationPipeline.main as --key=value, so both the custom options and
# standard Beam/Dataflow runner options can be set here. Joined with '~' via gcloud's
# alternate-delimiter syntax (^~^), so values may contain commas.
PARAMS=(
  "inputPattern=${INPUT_PATTERN}"
  "deadLetterPath=gs://${BUCKET}/migration/dlq/${JOB_NAME}"
  "deadLetterTopic=${DLQ_TOPIC}"
  "outputTopic=${OUTPUT_TOPIC}"
  "cloudSqlInstance=${CLOUD_SQL_INSTANCE}"
  "cloudSqlDatabase=${CLOUD_SQL_DATABASE:-arsenal}"
  "cloudSqlUser=${CLOUD_SQL_USER}"
  "cloudSqlIpTypes=PRIVATE"
  "tablePartitions=64"
  "sqlWriterShards=${SQL_WRITER_SHARDS}"
  "sqlMaxPoolSizePerWorker=${SQL_POOL_PER_WORKER}"
  "windowType=FIXED"
  "windowSizeMinutes=5"
  "allowedLatenessMinutes=120"
  "hotKeyFanout=16"
  "traceExporter=${TRACE_EXPORTER:-CLOUD_TRACE}"
  "traceSampleRate=${TRACE_SAMPLE_RATE:-0.001}"
  # Runner options:
  "autoscalingAlgorithm=THROUGHPUT_BASED"
  "hotKeyLoggingEnabled=true"                          # log the actual hot key, not just "hot key detected"
  "dumpHeapOnOOM=true"                                 # an OOM leaves evidence instead of a restart loop
  "saveHeapDumpsToGcsPath=gs://${BUCKET}/migration/heapdumps/${JOB_NAME}"
)
if [[ "${MODE}" == "streaming" ]]; then
  PARAMS+=("streaming=true" "watchIntervalSeconds=60" "numberOfWorkerHarnessThreads=${HARNESS_THREADS}")
  if [[ "${AT_LEAST_ONCE:-0}" == "1" ]]; then
    PARAMS+=("dataflowServiceOptions=streaming_mode_at_least_once")
  fi
fi
PARAMETERS="^~^$(IFS='~'; echo "${PARAMS[*]}")"

# --- 4. Launch -------------------------------------------------------------------------------
RUN_ARGS=(
  --project="${PROJECT}"
  --region="${REGION}"
  --template-file-gcs-location="${TEMPLATE}"
  --service-account-email="${SERVICE_ACCOUNT}"
  # Private workers: no external IPs (hundreds of workers would exhaust the external IP quota,
  # and data never touches the internet). Needs Private Google Access on the subnet.
  --subnetwork="${SUBNETWORK}"
  --disable-public-ips
  --staging-location="gs://${BUCKET}/dataflow/staging"
  --temp-location="gs://${BUCKET}/dataflow/temp"
  --worker-machine-type="${MACHINE_TYPE}"
  --num-workers="${NUM_WORKERS}"
  --max-workers="${MAX_WORKERS}"
  --additional-user-labels="system=distributed-system-arsenal,component=migration-engine,mode=${MODE}"
  --parameters="${PARAMETERS}"
)
if [[ "${MODE}" == "batch" ]]; then
  # FlexRS: preemptible capacity with a delayed start (up to hours) at a lower price. Fine for
  # backfills because every sink is idempotent and Dataflow retries preempted work.
  [[ "${FLEXRS:-0}" == "1" ]] && RUN_ARGS+=(--flexrs-goal=COST_OPTIMIZED)
else
  RUN_ARGS+=(--enable-streaming-engine)
  # In-place update keeps window state and in-flight data. Transform names must be unchanged,
  # or mapped with --transform-name-mappings.
  [[ "${UPDATE:-0}" == "1" ]] && RUN_ARGS+=(--update)
fi

run gcloud dataflow flex-template run "${JOB_NAME}" "${RUN_ARGS[@]}"

cat <<EOF

Launched ${MODE} job '${JOB_NAME}' in ${REGION}.
  Console:      https://console.cloud.google.com/dataflow/jobs?project=${PROJECT}
  Dead letters: gs://${BUCKET}/migration/dlq/${JOB_NAME}/
  Watch:        gcloud dataflow jobs list --project=${PROJECT} --region=${REGION} --filter="name=${JOB_NAME}"
EOF
