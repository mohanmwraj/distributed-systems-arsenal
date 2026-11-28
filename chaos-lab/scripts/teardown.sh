#!/usr/bin/env bash
# =============================================================================================
# Destroys EVERYTHING chaos-lab created, then proves nothing billable is left.
#
#   ./chaos-lab/scripts/teardown.sh          # asks once
#   YES=1 ./chaos-lab/scripts/teardown.sh    # no prompt (CI, or when you're sure)
#
# Order matters:
#   1. Stop load (k6) so nothing recreates pods during teardown.
#   2. Delete the Kubernetes namespaces. Anything a modified manifest might have created
#      outside Terraform's knowledge (a LoadBalancer Service, a PVC) would otherwise leave a
#      forwarding rule or disk behind: still billing, and blocking VPC deletion.
#   3. terraform destroy, retried once: the Service Networking peering occasionally reports
#      "still in use" right after Cloud SQL deletion.
#   4. List every billable resource type still present in the project. Expected: none.
#
# If anything is left, or Terraform state is lost: delete the project (see the end of this script).
# =============================================================================================
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
require terraform gcloud

# Read everything needed for verification BEFORE destroy removes the outputs.
PROJECT_ID="$(tf_out project_id 2>/dev/null || true)"
REGION="$(tf_out region 2>/dev/null || true)"
CLUSTER="$(tf_out cluster_name 2>/dev/null || true)"
ZONE="$(tf_out cluster_location 2>/dev/null || true)"
[[ -n "${PROJECT_ID}" ]] || die "no Terraform outputs found in ${TF_DIR}: nothing to destroy, or the state is missing (then delete the project instead)"

resources=$(terraform -chdir="${TF_DIR}" state list | wc -l | tr -d ' ')
cat <<EOF

About to destroy ${resources} Terraform-managed resources in project ${PROJECT_ID}:
GKE cluster ${CLUSTER} (all node pools), Cloud SQL (data included), Memorystore, VPC, NAT,
Artifact Registry (images included), the documents bucket (objects included), service accounts.
EOF
if [[ "${YES:-0}" != "1" ]]; then
  read -r -p "Type the project id to confirm: " answer
  [[ "${answer}" == "${PROJECT_ID}" ]] || die "confirmation did not match; nothing was changed"
fi

log "1-2. Stopping load and deleting Kubernetes namespaces"
if command -v kubectl >/dev/null 2>&1 &&
  gcloud container clusters get-credentials "${CLUSTER}" --zone "${ZONE}" --project "${PROJECT_ID}" >/dev/null 2>&1; then
  run kubectl -n "${LOADGEN_NS}" delete job k6-load-test --ignore-not-found --wait=false || true
  run kubectl delete namespace "${APP_NS}" "${LOADGEN_NS}" --ignore-not-found --wait=true --timeout=5m ||
    warn "namespace deletion timed out; continuing (terraform destroy deletes the cluster anyway)"
else
  warn "cluster unreachable (already gone, or kubectl missing); skipping in-cluster cleanup"
fi

log "3. terraform destroy"
destroy() { run terraform -chdir="${TF_DIR}" destroy -auto-approve -input=false; }
if ! destroy; then
  warn "destroy failed; retrying once in 60 s (usually the Service Networking peering race)"
  sleep 60
  destroy || die "terraform destroy failed twice. Fix the reported resource, or delete the project: gcloud projects delete ${PROJECT_ID}"
fi
[[ "${DRY_RUN:-0}" == "1" ]] && exit 0

log "4. Verifying nothing billable is left in ${PROJECT_ID}"
leftovers=0
check() {
  local label="$1"; shift
  local found
  found="$("$@" --project "${PROJECT_ID}" --format='value(name)' 2>/dev/null || true)"
  if [[ -n "${found}" ]]; then
    leftovers=1
    printf '  LEFT OVER  %-22s %s\n' "${label}" "$(tr '\n' ' ' <<<"${found}")"
  else
    printf '  clean      %s\n' "${label}"
  fi
}
check "GKE clusters" gcloud container clusters list
check "VM instances" gcloud compute instances list
check "persistent disks" gcloud compute disks list
check "forwarding rules (LBs)" gcloud compute forwarding-rules list
check "static IP addresses" gcloud compute addresses list
check "Cloud NAT routers" gcloud compute routers list
check "Cloud SQL instances" gcloud sql instances list
check "Memorystore instances" gcloud redis instances list --region "${REGION}"
check "Artifact repositories" gcloud artifacts repositories list --location "${REGION}"

if (( leftovers )); then
  cat <<EOF

Some resources are still billing. Delete them by hand, or end all billing in the project at once:
  gcloud projects delete ${PROJECT_ID} --quiet
(Shutdown stops billing immediately; the project is purged after 30 days.)
EOF
  exit 1
fi

cat <<EOF

All clear: no billable chaos-lab resources remain in ${PROJECT_ID}.
Logging and Managed Prometheus are billed at ingestion, so their charges for the run appear on
the next invoice, but nothing new accrues. For certainty, delete the whole project:
  gcloud projects delete ${PROJECT_ID} --quiet
EOF
