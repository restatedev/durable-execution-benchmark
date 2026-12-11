#!/usr/bin/env bash
# lgcheck.sh: applies the load generator check of WORKLOAD.md §3.1 again to stored runs, with the orchestrator's own
# code (client_load in orchestrate.sh and client-check.jq, unchanged), and writes the verdict to loadgen-check.json
# beside the run's evaluation.json, which stays as the harness wrote it.
#
# Usage: setup/orchestrator/lgcheck.sh [--dry-run] <dir> ...
#   <dir>  a stored max-search step or a run's main phase: the directory that holds evaluation.json and merged/
#          (report.json, intervals.csv), in the orchestrator's layout <stack>/<profile>/<mode>/<batch>/<workload>/
#          <point>/<name>, where <name> is the step (b1-413) or main. The stack and the load generator Job's name
#          (lg-<stack>-<workload>-<point>-<name>) come from that path.
#   --dry-run  prints the verdict without writing it.
# PROM_URL: a Prometheus that holds the run's container CPU metrics (namespace bench). Without it the CPU values are
# null: the time the system fell behind and the send lag still come from the stored files, and the send lag alone
# decides (before_behind.cpu_measured false). The load generator nodes' core count is the one the run recorded.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DRY=0; [ "${1:-}" = --dry-run ] && { DRY=1; shift; }
[ $# -gt 0 ] || { sed -n '2,14p' "$0"; exit 2; }
PROM_URL="${PROM_URL:-http://localhost:0}"
# The orchestrator's check, as it is: its settings, lg_cpu_max and client_load.
eval "$(sed -n '/^LG_CPU_SHARE=/,/^}$/p' "$HERE/orchestrate.sh")"
eval "$(sed -n '/^client_load() {/,/^}$/p' "$HERE/orchestrate.sh")"
kubectl() { echo "${CORES:-}"; } # client_load asks for the load generator nodes' cores; the run recorded them

for d in "$@"; do
  d="${d%/}"
  for f in evaluation.json merged/report.json merged/intervals.csv; do
    [ -s "$d/$f" ] || { echo "$d: no $f" >&2; continue 2; }
  done
  IFS=/ read -r name point w batch mode profile STACK _ <<<"$(echo "$d" | awk -F/ '{for (i = NF; i > 0; i--) printf "%s/", $i}')"
  job="lg-$w-$point-$name" # client_load adds the stack, as the orchestrator named the Job
  t0="$(date -d "$(jq -r .started "$d/evaluation.json")" +%s)"
  t1="$(date -d "$(jq -r .ended "$d/evaluation.json")" +%s)"
  CORES="$(jq -r '.loadgen.node_cores // empty' "$d/evaluation.json")"
  v="$(client_load "$job" "$t0" "$t1" "$d/merged/report.json" |
    jq --arg job "lg-$STACK-${job#lg-}" --arg at "$(date -u +%FT%TZ)" \
      '. + {checked_by: "setup/orchestrator/lgcheck.sh", checked_utc: $at, loadgen_job: $job}')"
  echo "$d: was $(jq -c '.loadgen.saturated' "$d/evaluation.json"), now $(echo "$v" | jq -c '{saturated, behind_at, cpu_measured: .before_behind.cpu_measured, saturated_anytime}')"
  [ "$DRY" = 1 ] || echo "$v" >"$d/loadgen-check.json"
done
