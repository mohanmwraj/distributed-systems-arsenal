#!/usr/bin/env bash
# Shared helpers for the chaos-lab scripts. Sourced, not executed.
set -euo pipefail
shopt -u patsub_replacement 2>/dev/null || true # bash 5.2: keep '&' literal in ${var//x/y}

LAB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "${LAB_DIR}/.." && pwd)"
TF_DIR="${LAB_DIR}/terraform"
RENDER_DIR="${LAB_DIR}/.rendered"
APP_NS="arsenal"
LOADGEN_NS="loadgen"
APP_SELECTOR="app.kubernetes.io/name=agentic-service"

log() { printf '\n== %s\n' "$*"; }
warn() { printf 'WARNING: %s\n' "$*" >&2; }
die() { printf 'ERROR: %s\n' "$*" >&2; exit 1; }

require() {
  local tool
  for tool in "$@"; do
    command -v "${tool}" >/dev/null 2>&1 || die "missing required tool: ${tool}"
  done
}

# Prints a command instead of running it when DRY_RUN=1.
run() {
  if [[ "${DRY_RUN:-0}" == "1" ]]; then
    printf '+'; printf ' %q' "$@"; printf '\n'
  else
    "$@"
  fi
}

tf_out() { terraform -chdir="${TF_DIR}" output -raw "$1"; }

# render <template> <output> VAR...
# Replaces ${VAR} for each listed variable, then refuses to continue if any ${UPPER_CASE}
# placeholder is left, so a manifest is never applied half-rendered.
render() {
  local src="$1" dst="$2" content var value leftover
  shift 2
  content="$(<"${src}")"
  for var in "$@"; do
    value="${!var-}"
    [[ -n "${value}" ]] || die "render ${src}: ${var} is empty"
    content="${content//\$\{${var}\}/${value}}"
  done
  leftover="$(grep -oE '\$\{[A-Z0-9_]+\}' <<<"${content}" | sort -u | tr '\n' ' ' || true)"
  [[ -z "${leftover}" ]] || die "render ${src}: unrendered placeholders: ${leftover}"
  mkdir -p "$(dirname "${dst}")"
  printf '%s\n' "${content}" >"${dst}"
}

# Runs a one-off curl pod on the load-generator pool (used to drive the mock LLM admin API on
# every replica, since a Service call reaches only one pod).
curl_pod() {
  local script="$1"
  run kubectl -n "${LOADGEN_NS}" run "chaos-curl-$(date +%s)" --rm -i --quiet --restart=Never \
    --image=curlimages/curl:8.23.0 \
    --overrides='{"spec":{"nodeSelector":{"pool":"loadgen"},"tolerations":[{"key":"dedicated","operator":"Equal","value":"loadgen","effect":"NoSchedule"}]}}' \
    --command -- sh -c "${script}"
}
