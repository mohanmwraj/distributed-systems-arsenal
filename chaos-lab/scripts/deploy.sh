#!/usr/bin/env bash
# =============================================================================================
# Builds agentic-service, pushes it to the lab's Artifact Registry, and deploys it with the
# mock LLM onto the GKE cluster created by chaos-lab/terraform.
#
#   ./chaos-lab/scripts/deploy.sh
#
# Environment (optional):
#   IMAGE=<uri>          deploy an existing image instead of building one
#   LLM_ADMISSION_RPS    fleet-wide Claude calls/s before 429s (default 6000: the 1x peak passes,
#                        the 2x and 3x spikes are shed)
#   REAL_LLM=1           send Claude calls to the real Anthropic API instead of the mock. Requires
#                        ANTHROPIC_API_KEY and I_ACCEPT_LLM_COSTS=yes; see the warning below.
#   DRY_RUN=1            print the mutating commands instead of running them
# =============================================================================================
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require terraform gcloud kubectl git curl

log "Reading Terraform outputs"
PROJECT_ID="$(tf_out project_id)"
REGION="$(tf_out region)"
APP_GSA_EMAIL="$(tf_out app_service_account_email)"
CLOUD_SQL_CONNECTION_NAME="$(tf_out cloud_sql_connection_name)"
GCS_BUCKET="$(tf_out documents_bucket)"
REDIS_HOST="$(tf_out redis_host)"
REDIS_PORT="$(tf_out redis_port)"
LLM_ADMISSION_RPS="${LLM_ADMISSION_RPS:-6000}"

if [[ "${REAL_LLM:-0}" == "1" ]]; then
  cat >&2 <<'EOF'
WARNING: REAL_LLM=1 sends every agent request to the real Claude API: 2-3 model calls per
request. The default load test makes ~2 million requests. That is several million real API
calls, orders of magnitude beyond a $500 budget, and far above any organization's rate limit.
Use it only for a handful of manual requests, never with run-load-test.sh.
EOF
  [[ "${I_ACCEPT_LLM_COSTS:-}" == "yes" ]] || die "set I_ACCEPT_LLM_COSTS=yes to continue with REAL_LLM=1"
  [[ -n "${ANTHROPIC_API_KEY:-}" ]] || die "REAL_LLM=1 needs ANTHROPIC_API_KEY"
  # The application treats an empty base URL as "use the SDK default", i.e. the real API.
  ANTHROPIC_BASE_URL=" "
  API_KEY_VALUE="${ANTHROPIC_API_KEY}"
else
  ANTHROPIC_BASE_URL="http://mock-llm.${LOADGEN_NS}.svc.cluster.local:8080"
  API_KEY_VALUE="mock-key-not-a-real-credential"
fi

log "Connecting kubectl to the cluster"
run gcloud container clusters get-credentials "$(tf_out cluster_name)" \
  --zone "$(tf_out cluster_location)" --project "${PROJECT_ID}"

if [[ -z "${IMAGE:-}" ]]; then
  IMAGE="$(tf_out image_repository)/agentic-service:$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || date -u +%Y%m%d%H%M%S)"
  log "Building and pushing ${IMAGE} with Jib (no Docker daemon needed)"
  # A short-lived access token authenticates the push; no credential helper, no JSON keys.
  run "${REPO_ROOT}/mvnw" -B -q -pl agentic-service -DskipTests compile \
    com.google.cloud.tools:jib-maven-plugin:3.5.2:build \
    -Djib.from.image=eclipse-temurin:21.0.13.1_2-jre-noble \
    -Djib.to.image="${IMAGE}" \
    -Djib.to.auth.username=oauth2accesstoken \
    -Djib.to.auth.password="$(gcloud auth print-access-token)" \
    -Djib.container.user=10001
fi

log "Namespaces"
run kubectl apply -f "${LAB_DIR}/k8s/namespaces.yaml"

log "Secrets (from Terraform state, through 0600 temp files, never via the command line)"
SECRET_DIR="$(mktemp -d)"
trap 'rm -rf "${SECRET_DIR}"' EXIT
chmod 700 "${SECRET_DIR}"
(umask 077
  tf_out db_password >"${SECRET_DIR}/db-password"
  tf_out redis_auth_string >"${SECRET_DIR}/redis-auth"
  printf '%s' "${API_KEY_VALUE}" >"${SECRET_DIR}/anthropic-api-key")
kubectl -n "${APP_NS}" create secret generic agentic-service-secrets \
  --from-file="${SECRET_DIR}/db-password" \
  --from-file="${SECRET_DIR}/redis-auth" \
  --from-file="${SECRET_DIR}/anthropic-api-key" \
  --dry-run=client -o yaml | run kubectl apply -f -

log "Mock LLM (WireMock) on the load-generator pool"
kubectl -n "${LOADGEN_NS}" create configmap mock-llm-mappings \
  --from-file="${LAB_DIR}/k8s/mock-llm/mappings" --dry-run=client -o yaml | run kubectl apply -f -
run kubectl apply -f "${LAB_DIR}/k8s/mock-llm/deployment.yaml" -f "${LAB_DIR}/k8s/mock-llm/service.yaml"
# WireMock reads mappings at startup; restart so a changed ConfigMap takes effect.
run kubectl -n "${LOADGEN_NS}" rollout restart deployment/mock-llm
run kubectl -n "${LOADGEN_NS}" rollout status deployment/mock-llm --timeout=10m

log "Managed Prometheus: scrape kubelet/cAdvisor (CPU throttling, OOM and eviction metrics)"
run kubectl -n gmp-public patch operatorconfig config --type=merge \
  -p '{"collection":{"kubeletScraping":{"interval":"30s"}}}'

log "agentic-service"
OUT="${RENDER_DIR}/app"
render "${LAB_DIR}/k8s/app/serviceaccount.yaml" "${OUT}/serviceaccount.yaml" APP_GSA_EMAIL
render "${LAB_DIR}/k8s/app/configmap.yaml" "${OUT}/configmap.yaml" \
  PROJECT_ID REGION CLOUD_SQL_CONNECTION_NAME GCS_BUCKET ANTHROPIC_BASE_URL REDIS_HOST REDIS_PORT LLM_ADMISSION_RPS
render "${LAB_DIR}/k8s/app/deployment.yaml" "${OUT}/deployment.yaml" IMAGE
for f in service hpa pdb podmonitoring; do
  cp "${LAB_DIR}/k8s/app/${f}.yaml" "${OUT}/${f}.yaml"
done
run kubectl apply -f "${OUT}"
# A changed ConfigMap or Secret alone does not roll the pods.
run kubectl -n "${APP_NS}" rollout restart deployment/agentic-service
run kubectl -n "${APP_NS}" rollout status deployment/agentic-service --timeout=15m

log "Smoke test through a port-forward"
if [[ "${DRY_RUN:-0}" != "1" ]]; then
  kubectl -n "${APP_NS}" port-forward svc/agentic-service 18080:8080 >/dev/null 2>&1 &
  PF_PID=$!
  trap 'kill ${PF_PID} 2>/dev/null; rm -rf "${SECRET_DIR}"' EXIT
  for _ in $(seq 1 30); do curl -sf localhost:18080/actuator/health/readiness >/dev/null && break; sleep 1; done
  curl -sf localhost:18080/api/v1/agent/query -H 'Content-Type: application/json' \
    -d '{"query":"[[route:ENTERPRISE_DATA]] What incidents has checkout-api had in the last 30 days?"}' \
    | head -c 400 || die "smoke request failed; see: kubectl -n ${APP_NS} logs deploy/agentic-service"
  echo
fi

cat <<EOF

Deployed ${IMAGE}
  Pods:       kubectl -n ${APP_NS} get pods -o wide
  HPA:        kubectl -n ${APP_NS} get hpa -w
  Load test:  ./chaos-lab/scripts/run-load-test.sh      (SMOKE=1 for a cheap wiring check)
  Teardown:   ./chaos-lab/scripts/teardown.sh
EOF
