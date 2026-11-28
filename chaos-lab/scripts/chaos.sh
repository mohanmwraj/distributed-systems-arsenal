#!/usr/bin/env bash
# =============================================================================================
# Fault injection. Run one experiment while run-load-test.sh is holding peak load, then watch
# the signals listed for it in INCIDENT-PLAYBOOK.md section 4.
#
#   ./chaos-lab/scripts/chaos.sh <experiment> [arg]
#
#   kill-pods          SIGKILL a third of the app pods (no graceful shutdown, no preStop)
#   drain-node         cordon and drain the app node running the most pods (respects the PDB)
#   uncordon           make every app node schedulable again
#   redis-failover     Memorystore manual failover: primary -> replica in another zone
#   sql-failover       Cloud SQL HA failover (needs sql_high_availability = true)
#   llm-brownout [ms]  add latency to every mock-LLM response (default 2000 ms; see the note below)
#   llm-outage         every mock-LLM call returns 529 overloaded
#   llm-restore        remove injected LLM latency and errors
#   memory-pressure    grow memory on one app node until the kubelet evicts (or the kernel OOM-kills)
#   memory-restore     remove the memory hog
#   db-pool-exhaustion [n]  Hikari pool n per pod (default 100): from 5 pods, more than max_connections (500)
#   db-pool-restore    back to the ConfigMap pool size (10)
#   status             pods, nodes, HPA and recent warning events
#
# Every experiment is reversible with its *-restore / uncordon counterpart, and all of them
# disappear with scripts/teardown.sh.
#
# llm-brownout: an agent request makes 2 (direct) or 3 (enterprise) sequential model calls, so
# the added delay counts 2-3 times. From ~3000 ms, enterprise requests pass the 10 s k6 timeout;
# from ~4000 ms direct ones do too, hard failures pass 50%, and the money guard aborts the run.
# =============================================================================================
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require kubectl

EXPERIMENT="${1:-}"
stamp() { date -u +%Y-%m-%dT%H:%M:%SZ; }
announce() { printf '\n[%s] chaos: %s\n' "$(stamp)" "$*"; }

app_pods() { kubectl -n "${APP_NS}" get pods -l "${APP_SELECTOR}" -o name; }
mock_ips() { kubectl -n "${LOADGEN_NS}" get pods -l app.kubernetes.io/name=mock-llm -o jsonpath='{.items[*].status.podIP}'; }

# The mock's admin API is per-replica, so faults are applied to every pod IP, not via the Service.
mock_admin() {
  local requests="$1" ips
  ips="$(mock_ips)"
  [[ -n "${ips}" ]] || die "no mock-llm pods found in ${LOADGEN_NS}"
  curl_pod "for ip in ${ips}; do ${requests}; done"
}

case "${EXPERIMENT}" in
  kill-pods)
    mapfile -t pods < <(app_pods)
    (( ${#pods[@]} > 0 )) || die "no agentic-service pods"
    count=$(( (${#pods[@]} + 2) / 3 ))
    announce "SIGKILL ${count} of ${#pods[@]} pods"
    for pod in "${pods[@]:0:${count}}"; do
      run kubectl -n "${APP_NS}" delete "${pod}" --grace-period=0 --force --wait=false
    done
    echo "Watch: in-flight requests on those pods fail (hard_failures), the Deployment recreates them,"
    echo "and new pods take startupProbe + JIT warm-up time before they absorb load."
    ;;

  drain-node)
    node="$(kubectl -n "${APP_NS}" get pods -l "${APP_SELECTOR}" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' \
      | sort | uniq -c | sort -rn | awk 'NR==1 { print $2 }')"
    [[ -n "${node}" ]] || die "no node is running agentic-service"
    announce "draining ${node}"
    run kubectl drain "${node}" --ignore-daemonsets --delete-emptydir-data --timeout=10m
    echo "Watch: pods leave one at a time (PDB maxUnavailable=1) and each goes through preStop + graceful"
    echo "shutdown. Requests should NOT fail. Undo with: $0 uncordon"
    ;;

  uncordon)
    for node in $(kubectl get nodes -l pool=app -o name); do
      run kubectl uncordon "${node}"
    done
    ;;

  redis-failover)
    require terraform gcloud
    announce "Memorystore failover of $(tf_out redis_instance_name)"
    run gcloud redis instances failover "$(tf_out redis_instance_name)" \
      --region "$(tf_out region)" --project "$(tf_out project_id)" \
      --data-protection-mode=limited-data-loss --quiet
    echo "Watch: arsenal_ratelimit_circuit_open goes to 1, arsenal_ratelimit_fallback_decisions_total climbs,"
    echo "and agent requests keep succeeding. The admission limit becomes per-pod for the duration."
    ;;

  sql-failover)
    require terraform gcloud
    announce "Cloud SQL failover of $(tf_out cloud_sql_instance_name)"
    run gcloud sql instances failover "$(tf_out cloud_sql_instance_name)" --project "$(tf_out project_id)" --quiet
    echo "Watch: ENTERPRISE_DATA requests fail while the standby is promoted (tens of seconds), Hikari"
    echo "connection timeouts and pending threads spike, then the pool reconnects. DIRECT requests are unaffected."
    ;;

  llm-brownout)
    delay="${2:-2000}"
    [[ "${delay}" =~ ^[0-9]+$ ]] || die "delay must be milliseconds"
    announce "mock LLM +${delay} ms on every call"
    mock_admin "curl -sf -X POST http://\$ip:8080/__admin/settings -H 'Content-Type: application/json' -d '{\"fixedDelay\":${delay}}' && echo \"\$ip delayed\""
    echo "Watch: Little's law at work. Latency rises, so in-flight requests (and heap) rise at the same"
    echo "arrival rate. Look for GC pressure, k6 dropped_iterations, and whether 10 s client timeouts fire."
    ;;

  llm-outage)
    announce "mock LLM returns 529 overloaded on every call"
    mock_admin "curl -sf -X POST http://\$ip:8080/__admin/mappings -H 'Content-Type: application/json' -d '{\"priority\":0,\"request\":{\"method\":\"POST\",\"urlPath\":\"/v1/messages\"},\"response\":{\"status\":529,\"jsonBody\":{\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded (chaos-lab)\"}}}}' >/dev/null && echo \"\$ip failing\""
    echo "Watch: the SDK retries (max-retries 2, with backoff), then the service answers 503 + Retry-After."
    echo "Synthetic (no-LLM) traffic must stay healthy: that is the bulkhead working."
    ;;

  llm-restore)
    announce "removing injected LLM faults"
    mock_admin "curl -sf -X POST http://\$ip:8080/__admin/settings -H 'Content-Type: application/json' -d '{\"fixedDelay\":0}' >/dev/null && curl -sf -X POST http://\$ip:8080/__admin/mappings/reset >/dev/null && echo \"\$ip restored\""
    ;;

  memory-pressure)
    node="$(kubectl -n "${APP_NS}" get pods -l "${APP_SELECTOR}" -o jsonpath='{.items[0].spec.nodeName}')"
    [[ -n "${node}" ]] || die "no node is running agentic-service"
    announce "memory hog on ${node}"
    # Grows by 1 GiB every 5 s. Requests 64Mi and has no limit, so it is Burstable and far above
    # its request: normally the first eviction victim. App pods above their 1.5Gi request are next.
    cat <<EOF | run kubectl apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: memory-hog
  namespace: ${APP_NS}
  labels:
    chaos-lab/experiment: memory-pressure
spec:
  nodeName: ${node}
  restartPolicy: Never
  terminationGracePeriodSeconds: 0
  containers:
    - name: hog
      image: busybox:1.37.0
      command: ["sh", "-c", "i=0; while [ \$i -lt 40 ]; do head -c 1073741824 /dev/zero | tail & i=\$((i+1)); sleep 5; done; wait"]
      resources:
        requests:
          cpu: 10m
          memory: 64Mi
EOF
    echo "Watch: kubectl get events -A --field-selector reason=Evicted -w"
    echo "Eviction (kubelet: node memory.available below threshold) and OOMKill (kernel: no memory left,"
    echo "exit 137) are different events; playbook section 3 explains how to tell them apart."
    ;;

  memory-restore)
    run kubectl -n "${APP_NS}" delete pod memory-hog --ignore-not-found --grace-period=0 --force
    ;;

  db-pool-exhaustion)
    size="${2:-100}"
    [[ "${size}" =~ ^[0-9]+$ ]] || die "pool size must be a number"
    announce "Hikari pool ${size} per pod: Cloud SQL max_connections (default 500) is exhausted from $(( (500 + size - 1) / size )) pods"
    # An explicit env entry overrides the ConfigMap's envFrom value; this rolls the Deployment.
    run kubectl -n "${APP_NS}" set env deployment/agentic-service DB_POOL_SIZE="${size}"
    echo "Watch: Cloud SQL num_backends pins at max_connections, hikaricp_connections_pending and"
    echo "hikaricp_connections_timeout_total climb, arsenal_llm_tool_calls_total{outcome=\"error\"} rises while"
    echo "HTTP stays 200, and pods the HPA adds can fail to start. Scaling out makes it worse."
    echo "Undo with: $0 db-pool-restore"
    ;;

  db-pool-restore)
    run kubectl -n "${APP_NS}" set env deployment/agentic-service DB_POOL_SIZE-
    ;;

  status)
    kubectl get nodes -L pool -o wide
    kubectl -n "${APP_NS}" get hpa,pdb,pods -o wide
    kubectl -n "${LOADGEN_NS}" get pods -o wide
    kubectl get events -A --field-selector type=Warning --sort-by=.lastTimestamp | tail -20
    ;;

  *)
    sed -n '3,27p' "$0"
    exit 2
    ;;
esac
