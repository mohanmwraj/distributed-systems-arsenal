#!/usr/bin/env bash
# =============================================================================================
# Runs load/load-test.js as a distributed k6 Job and collects every pod's summary.
#
#   ./chaos-lab/scripts/run-load-test.sh            # full profile: ~22 min, ~2.3M requests
#   SMOKE=1 ./chaos-lab/scripts/run-load-test.sh    # ~1 min at 10% load: checks the wiring
#   PEAK_RPS=5000 ./chaos-lab/scripts/run-load-test.sh   # ~5.8M requests
#
# Environment (optional): PEAK_RPS (2000), K6_PARALLELISM (4, one per load-generator node; needs
# loadgen_max_nodes >= K6_PARALLELISM + 1),
# MAX_VUS (12000), TIME_SCALE (1). Ctrl-C deletes the Job, so an abandoned run stops billing
# load-generator time.
#
# Requests in the default profile = 1165 x PEAK_RPS (the integral of the stage targets).
# =============================================================================================
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require kubectl

if [[ "${SMOKE:-0}" == "1" ]]; then
  PEAK_RPS="${PEAK_RPS:-200}"
  TIME_SCALE="${TIME_SCALE:-0.05}"
  K6_PARALLELISM="${K6_PARALLELISM:-1}"
  MAX_VUS="${MAX_VUS:-1000}"
else
  PEAK_RPS="${PEAK_RPS:-2000}"
  TIME_SCALE="${TIME_SCALE:-1}"
  K6_PARALLELISM="${K6_PARALLELISM:-4}"
  MAX_VUS="${MAX_VUS:-12000}"
fi

EXPECTED_REQUESTS=$(awk -v p="${PEAK_RPS}" -v t="${TIME_SCALE}" 'BEGIN { printf "%d", 1165 * p * t }')
EXPECTED_MINUTES=$(awk -v t="${TIME_SCALE}" 'BEGIN { printf "%.1f", 1290 * t / 60 }')
RESULTS="${LAB_DIR}/results/$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "${RESULTS}"

log "k6: PEAK_RPS=${PEAK_RPS} x${K6_PARALLELISM} pods, ~${EXPECTED_MINUTES} min, ~${EXPECTED_REQUESTS} requests"
kubectl -n "${APP_NS}" get deployment agentic-service >/dev/null || die "agentic-service is not deployed; run scripts/deploy.sh"
kubectl -n "${APP_NS}" get hpa agentic-service --no-headers | tee "${RESULTS}/hpa-before.txt"

run kubectl -n "${LOADGEN_NS}" delete job k6-load-test --ignore-not-found --wait=true
kubectl -n "${LOADGEN_NS}" create configmap k6-script \
  --from-file=load-test.js="${LAB_DIR}/load/load-test.js" --dry-run=client -o yaml | run kubectl apply -f -
render "${LAB_DIR}/k8s/loadgen/k6-job.yaml" "${RENDER_DIR}/loadgen/k6-job.yaml" K6_PARALLELISM PEAK_RPS TIME_SCALE MAX_VUS
cp "${RENDER_DIR}/loadgen/k6-job.yaml" "${RESULTS}/k6-job.yaml"
run kubectl apply -f "${RENDER_DIR}/loadgen/k6-job.yaml"
[[ "${DRY_RUN:-0}" == "1" ]] && exit 0

# An interrupted script must not leave generators hammering the cluster.
stop_job() { kubectl -n "${LOADGEN_NS}" delete job k6-load-test --wait=false || true; }
trap 'echo; warn "interrupted: deleting the k6 Job"; stop_job; exit 130' INT TERM

# Start barrier (see the Job's entry script): wait until every generator runs, then hand them
# all the same start time, so the spikes arrive as one fleet-wide step.
log "Waiting for ${K6_PARALLELISM} generator pod(s); the load-generator pool scales up first (2-4 min)"
waited=0
while true; do
  running="$( { kubectl -n "${LOADGEN_NS}" get pods -l job-name=k6-load-test --field-selector=status.phase=Running -o name || true; } | wc -l | tr -d ' ')"
  (( running >= K6_PARALLELISM )) && break
  if (( waited >= 900 )); then
    echo
    stop_job
    die "only ${running}/${K6_PARALLELISM} generators running after 15 min, Job deleted. Pending pods usually mean the
load-generator pool is at its maximum: loadgen_max_nodes must be >= K6_PARALLELISM + 1 (one node per
generator plus one for the mock LLM). Check: kubectl -n ${LOADGEN_NS} get events --field-selector reason=FailedScheduling"
  fi
  printf '\r  %d/%d generators running (%ds)' "${running}" "${K6_PARALLELISM}" "${waited}"
  sleep 10
  waited=$(( waited + 10 ))
done
echo
mapfile -t generators < <(kubectl -n "${LOADGEN_NS}" get pods -l job-name=k6-load-test -o name)
# The node clock, not this machine's, so a skewed laptop clock cannot shift the start.
start_at=$(( $(kubectl -n "${LOADGEN_NS}" exec "${generators[0]}" -- date +%s | tr -dc '0-9') + 20 ))
for pod in "${generators[@]}"; do
  ( for attempt in 1 2 3; do
      kubectl -n "${LOADGEN_NS}" exec "${pod}" -- sh -c "echo ${start_at} > /tmp/start-at" && exit 0
      sleep 2
    done
    warn "could not signal ${pod}: it will give up after 30 min and the run will be short one segment" ) &
done
wait
log "All ${#generators[@]} generators start in ~20 s (epoch ${start_at})"

log "Running. Watch it live in another terminal:"
cat <<EOF
  kubectl -n ${APP_NS} get hpa,pods -w
  kubectl -n ${LOADGEN_NS} logs -f -l job-name=k6-load-test --max-log-requests=${K6_PARALLELISM}
  INCIDENT-PLAYBOOK.md section 2 has the PromQL for p99, throttling, heap and the connection pool.
EOF

started=$(date +%s)
while true; do
  status="$(kubectl -n "${LOADGEN_NS}" get job k6-load-test -o jsonpath='{.status.succeeded} {.status.failed}' || true)"
  read -r succeeded failed <<<"${status}"
  succeeded="${succeeded:-0}"; failed="${failed:-0}"
  if (( succeeded + failed >= K6_PARALLELISM )); then break; fi
  printf '\r  %4ds elapsed, %d/%d generators done' $(( $(date +%s) - started )) $(( succeeded + failed )) "${K6_PARALLELISM}"
  sleep 15
done
echo

log "Collecting results into ${RESULTS#"${REPO_ROOT}"/}"
for pod in $(kubectl -n "${LOADGEN_NS}" get pods -l job-name=k6-load-test -o name); do
  kubectl -n "${LOADGEN_NS}" logs "${pod}" >"${RESULTS}/${pod#pod/}.log" || true
done
kubectl -n "${APP_NS}" get hpa agentic-service --no-headers >"${RESULTS}/hpa-after.txt" || true
kubectl -n "${APP_NS}" get events --sort-by=.lastTimestamp >"${RESULTS}/events-${APP_NS}.txt" || true
kubectl get events -A --field-selector reason=Evicted >"${RESULTS}/evictions.txt" 2>/dev/null || true

grep -h '^K6_SUMMARY_JSON ' "${RESULTS}"/*.log | sed 's/^K6_SUMMARY_JSON //' >"${RESULTS}/summaries.jsonl" || true
total=$(grep -o '"requests":[0-9]*' "${RESULTS}/summaries.jsonl" | awk -F: '{ s += $2 } END { print s + 0 }')
echo "  generators: ${failed} failed, ${succeeded} succeeded (a failed generator usually means the money-guard threshold aborted the run)"
echo "  total requests across generators: ${total}"
echo "  per-generator summaries: ${RESULTS}/summaries.jsonl"
echo "  Percentiles do not add up across generators; take fleet-wide p99 from Managed Prometheus (playbook section 2)."
