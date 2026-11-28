#!/usr/bin/env bash
# =============================================================================================
# One-time infrastructure for the migration engine. Safe to re-run: existing resources are
# left alone. Steps that can break other workloads are printed for review, never executed.
#
#   PROJECT=my-project BUCKET=my-bucket CLOUD_SQL_INSTANCE_NAME=arsenal-pg \
#     ./migration-engine/scripts/provision-gcp.sh
#
# DRY_RUN=1 prints every command instead of running it.
# =============================================================================================
set -euo pipefail

: "${PROJECT:?set PROJECT}"
: "${BUCKET:?set BUCKET}"
: "${CLOUD_SQL_INSTANCE_NAME:?set CLOUD_SQL_INSTANCE_NAME (instance name only, not project:region:name)}"
REGION="${REGION:-us-central1}"
DATA_BUCKET="${DATA_BUCKET:-arsenal-documents}"
NETWORK="${NETWORK:-default}"
SUBNET="${SUBNET:-dataflow}"
AR_REPO="${AR_REPO:-dataflow}"
SA_NAME="${SA_NAME:-migration-worker}"
SA="${SA_NAME}@${PROJECT}.iam.gserviceaccount.com"

run() {
  if [[ "${DRY_RUN:-0}" == "1" ]]; then
    printf '+'; printf ' %q' "$@"; printf '\n'
  else
    "$@"
  fi
}
exists() { [[ "${DRY_RUN:-0}" != "1" ]] && "$@" >/dev/null 2>&1; }

echo "== APIs"
run gcloud services enable --project="${PROJECT}" \
  dataflow.googleapis.com compute.googleapis.com storage.googleapis.com pubsub.googleapis.com \
  sqladmin.googleapis.com artifactregistry.googleapis.com cloudtrace.googleapis.com telemetry.googleapis.com

echo "== Worker service account (least privilege; never the Compute Engine default account)"
exists gcloud iam service-accounts describe "${SA}" --project="${PROJECT}" ||
  run gcloud iam service-accounts create "${SA_NAME}" --project="${PROJECT}" \
    --display-name="Migration engine Dataflow workers"
for role in roles/dataflow.worker roles/cloudsql.client roles/cloudsql.instanceUser roles/cloudtrace.agent; do
  run gcloud projects add-iam-policy-binding "${PROJECT}" --condition=None --quiet \
    --member="serviceAccount:${SA}" --role="${role}" >/dev/null
done
# If OTLP span export returns PERMISSION_DENIED in your organization, also grant the
# Telemetry API's traces writer role to the service account.

echo "== Buckets: read Phase 1 datasets; read/write staging, temp and dead letters"
run gcloud storage buckets add-iam-policy-binding "gs://${DATA_BUCKET}" \
  --member="serviceAccount:${SA}" --role=roles/storage.objectViewer >/dev/null
run gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${SA}" --role=roles/storage.objectAdmin >/dev/null

echo "== Pub/Sub topics (publisher only)"
for topic in migrated-records migration-dlq; do
  exists gcloud pubsub topics describe "${topic}" --project="${PROJECT}" ||
    run gcloud pubsub topics create "${topic}" --project="${PROJECT}"
  run gcloud pubsub topics add-iam-policy-binding "${topic}" --project="${PROJECT}" \
    --member="serviceAccount:${SA}" --role=roles/pubsub.publisher >/dev/null
done

echo "== Artifact Registry repository for the Flex Template image"
exists gcloud artifacts repositories describe "${AR_REPO}" --location="${REGION}" --project="${PROJECT}" ||
  run gcloud artifacts repositories create "${AR_REPO}" --project="${PROJECT}" \
    --repository-format=docker --location="${REGION}"

echo "== Private networking: workers without external IPs reach Google APIs via Private Google Access"
exists gcloud compute networks subnets describe "${SUBNET}" --region="${REGION}" --project="${PROJECT}" ||
  run gcloud compute networks subnets create "${SUBNET}" --project="${PROJECT}" \
    --network="${NETWORK}" --region="${REGION}" --range=10.128.64.0/18
run gcloud compute networks subnets update "${SUBNET}" --project="${PROJECT}" \
  --region="${REGION}" --enable-private-ip-google-access
# Workers talk to each other (shuffle, Streaming Engine control) on TCP 12345-12346.
exists gcloud compute firewall-rules describe dataflow-internal --project="${PROJECT}" ||
  run gcloud compute firewall-rules create dataflow-internal --project="${PROJECT}" \
    --network="${NETWORK}" --direction=INGRESS --action=allow --rules=tcp:12345-12346 \
    --source-tags=dataflow --target-tags=dataflow

echo "== Cloud SQL IAM database user for the worker service account"
exists gcloud sql users list --instance="${CLOUD_SQL_INSTANCE_NAME}" --project="${PROJECT}" \
  --filter="name=${SA%.gserviceaccount.com}" --format="value(name)" --limit=1 |
  grep -q . 2>/dev/null ||
  run gcloud sql users create "${SA%.gserviceaccount.com}" --project="${PROJECT}" \
    --instance="${CLOUD_SQL_INSTANCE_NAME}" --type=CLOUD_IAM_SERVICE_ACCOUNT

cat <<EOF

== Manual steps (review before running; not executed by this script)

1. Enable IAM database authentication on the instance. CAUTION: --database-flags REPLACES the
   instance's entire flag set, so include every flag the instance already has:
     gcloud sql instances describe ${CLOUD_SQL_INSTANCE_NAME} --format="value(settings.databaseFlags)"
     gcloud sql instances patch ${CLOUD_SQL_INSTANCE_NAME} --database-flags=<existing>,cloudsql.iam_authentication=on

2. Size max_connections for the job: connections <= min(sqlWriterShards, workers x sqlMaxPoolSizePerWorker),
   plus headroom for Phase 1 and admin sessions.

3. Apply the schema as the instance owner (Cloud SQL Auth Proxy + psql), then grant the worker:
     psql "host=127.0.0.1 dbname=arsenal user=postgres" -f migration-engine/sql/V1__migration_target.sql
     GRANT SELECT, INSERT, UPDATE ON migrated_records, record_window_stats TO "${SA%.gserviceaccount.com}";

4. Check regional quota for the worker fleet (500 x n2-standard-8 = 4,000 N2 vCPUs, plus disks):
     gcloud compute regions describe ${REGION} --project=${PROJECT} --format="table(quotas.metric,quotas.limit,quotas.usage)"
EOF
