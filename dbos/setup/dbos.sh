#!/usr/bin/env bash
# DBOS lifecycle for the benchmark: PostgreSQL + Patroni, app pods, fresh databases per run, checks.
# Works from a workstation (kubectl context of the benchmark cluster) and inside the cluster (the
# orchestrator Job).
#
#   dbos.sh install                  PostgreSQL + Patroni (postgres.yaml); waits for a leader and 2 streaming standbys
#   dbos.sh databases                drop and recreate the databases bench and bench_dbos_sys, then migrate them
#                                    (migrate-job.yaml: `dbos schema` and knex)
#   dbos.sh apps <layout>            deploy fresh app pods: layout `default` (18 pods that dequeue nothing)
#                                    or `w4` (W2a, W2b, W4: 6 parents that dequeue nothing + 12 branch pods on queue `branch`)
#   dbos.sh reset <layout> [w]       a fresh system for one run: apps down, fresh databases, fresh apps
#   dbos.sh render                   the configuration in use (for the run manifest)
#   dbos.sh leaders                  the Patroni members and their roles, as JSON
#   dbos.sh idle                     wait until no workflow is pending or enqueued (after an overloaded step)
#   dbos.sh verify                   the "Verify after deploy" checks of DBOS.md §1
#   dbos.sh uninstall                remove PostgreSQL, the apps and their volumes: before the nodes go, or a storage
#                                    profile switch (a StatefulSet's storage class can't change)
#
# A reset keeps the PostgreSQL cluster and replaces the databases: "the system database starts fresh for
# each run" (DBOS.md §1, retention). Every app pod is new.
#
# Environment (all required except where a default is shown):
#   POSTGRES_IMAGE   dbos/setup/postgres image (PostgreSQL 18 + Patroni), pinned by digest
#   APP_IMAGE        dbos/ image, pinned by digest
#   STORAGE_CLASS    default local-nvme
#   DATA_VOLUME_SIZE default 500Gi (the ebs profile: 1000Gi)
#   STACK            dbos (default; the app pods run on pool apps-<stack>)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STORAGE_CLASS="${STORAGE_CLASS:-local-nvme}"
DATA_VOLUME_SIZE="${DATA_VOLUME_SIZE:-500Gi}"
STACK="${STACK:-dbos}"
NS=dbos
APP_NS=dbos-app

log() { echo "[dbos $(date -u +%H:%M:%S)] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# The Patroni leader from its leader lock (the annotation `leader` on Endpoints postgres), not from the pod label
# role=primary: a primary lost with its node keeps that label until the node returns (WORKLOAD.md §12, F2).
leader() { kubectl -n "$NS" get endpoints postgres -o jsonpath='{.metadata.annotations.leader}' 2>/dev/null; }
psql_leader() { kubectl -n "$NS" exec "$(leader)" -c postgres -- psql -U postgres -h localhost -v ON_ERROR_STOP=1 -qAt "$@"; }
# patronictl runs in the leader's pod, which is never on a cut node once Patroni has failed over
patronictl() { kubectl -n "$NS" exec "$(leader)" -c postgres -- patronictl -c /home/postgres/patroni.yml "$@"; }

cpu_request() {
  # The PostgreSQL pod requests all CPU the node has left after the daemonsets (it has no CPU limit).
  local node alloc ds alloc_m
  node="$(kubectl get nodes -l bench/pool=postgres -o jsonpath='{.items[0].metadata.name}')"
  [ -n "$node" ] || die "no postgres server nodes"
  alloc="$(kubectl get node "$node" -o jsonpath='{.status.allocatable.cpu}')"
  ds="$(kubectl get pods -A --field-selector "spec.nodeName=$node" -o json |
    jq '[.items[] | select(.metadata.ownerReferences[0].kind == "DaemonSet") | .spec.containers[].resources.requests.cpu // "0"
         | if endswith("m") then (.[:-1] | tonumber) else (tonumber * 1000) end] | add // 0')"
  if [[ "$alloc" == *m ]]; then alloc_m="${alloc%m}"; else alloc_m=$((alloc * 1000)); fi
  echo "$(( (alloc_m - ds) / 100 * 100 ))m"
}

# wait_cluster [repair]: a leader and 2 streaming standbys. With `repair` (resets): after a node outage (F2) the
# former primary can't always catch up, because the leader has already removed the WAL it needs ("requested WAL
# segment ... has already been removed"), and it would never stream again. So 3 min into the wait, every member
# that isn't streaming is rebuilt from the leader (patronictl reinit), once, and logged; the reset recreates the
# databases anyway.
wait_cluster() {
  log "waiting for a Patroni leader and 2 streaming standbys"
  local i members m
  for i in $(seq 1 240); do
    members="$(patronictl list -f json 2>/dev/null || echo '[]')"
    jq -e '([.[] | select(.Role == "Leader" and .State == "running")] | length) == 1 and
           ([.[] | select((.Role | test("Replica|Standby")) and .State == "streaming")] | length) == 2' <<<"$members" >/dev/null && break
    if [ "${1:-}" = repair ] && [ "$i" = 36 ]; then
      for m in $(jq -r '.[] | select(.Role != "Leader" and .State != "streaming") | .Member' <<<"$members"); do
        log "reinit $m: not streaming 3 min into the reset (a member that can't catch up after an outage)"
        patronictl reinit postgres "$m" --force >&2 || true
      done
    fi
    sleep 5
  done
  [ "$i" -lt 240 ] || { echo "$members" >&2; die "no leader with 2 streaming standbys"; }
  kubectl -n "$NS" rollout status statefulset/postgres --timeout=15m >/dev/null
  log "cluster: $(jq -c '[.[] | {(.Member): .Role}] | add' <<<"$members")"
}

cmd_install() {
  : "${POSTGRES_IMAGE:?}"
  CPU_REQUEST="${CPU_REQUEST:-$(cpu_request)}"
  export POSTGRES_IMAGE STORAGE_CLASS CPU_REQUEST DATA_VOLUME_SIZE
  envsubst '${POSTGRES_IMAGE} ${STORAGE_CLASS} ${CPU_REQUEST} ${DATA_VOLUME_SIZE}' <"$HERE/postgres.yaml" | kubectl apply -f -
  wait_cluster
}

apps_down() {
  if kubectl get ns "$APP_NS" >/dev/null 2>&1; then
    kubectl -n "$APP_NS" scale statefulset/dbos-app statefulset/dbos-branch --replicas=0 >/dev/null 2>&1 || true
    kubectl -n "$APP_NS" wait --for=delete pod -l bench/app=dbos --timeout=5m >/dev/null 2>&1 || true
  fi
}

cmd_databases() {
  : "${APP_IMAGE:?}"
  wait_cluster repair
  log "recreating databases bench and bench_dbos_sys"
  psql_leader -c "DROP DATABASE IF EXISTS bench_dbos_sys WITH (FORCE)" -c "DROP DATABASE IF EXISTS bench WITH (FORCE)" \
    -c "CREATE DATABASE bench" -c "CREATE DATABASE bench_dbos_sys" -c "CHECKPOINT"
  kubectl get ns "$APP_NS" >/dev/null 2>&1 || kubectl create ns "$APP_NS" >/dev/null
  kubectl -n "$APP_NS" delete job dbos-migrate --ignore-not-found --wait=true >/dev/null
  export APP_IMAGE STACK
  envsubst '${APP_IMAGE} ${STACK}' <"$HERE/migrate-job.yaml" | kubectl apply -f - >/dev/null
  kubectl -n "$APP_NS" wait --for=condition=complete job/dbos-migrate --timeout=10m >/dev/null ||
    { kubectl -n "$APP_NS" logs job/dbos-migrate --tail=30 >&2 || true; die "migration failed"; }
  log "databases ready: $(psql_leader -d bench_dbos_sys -c "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'dbos'") tables in bench_dbos_sys.dbos"
}

cmd_apps() {
  local layout="${1:?layout: default or w4}"
  : "${APP_IMAGE:?}"
  case "$layout" in
    default) APP_REPLICAS=18 BRANCH_REPLICAS=0 ;;
    w4) APP_REPLICAS=6 BRANCH_REPLICAS=12 ;;
    *) die "unknown layout $layout" ;;
  esac
  export APP_IMAGE APP_REPLICAS BRANCH_REPLICAS STACK
  apps_down
  envsubst '${APP_IMAGE} ${APP_REPLICAS} ${BRANCH_REPLICAS} ${STACK} ${STEP_COUNTER_DIR}' <"$HERE/app.yaml" | kubectl apply -f - >/dev/null
  kubectl -n "$APP_NS" rollout status statefulset/dbos-app --timeout=10m >/dev/null
  kubectl -n "$APP_NS" rollout status statefulset/dbos-branch --timeout=10m >/dev/null
  local i n
  for i in $(seq 1 60); do
    n="$(kubectl -n "$APP_NS" get pods -l bench/app=dbos -o json | jq '[.items[] | select(.status.conditions[]? | .type == "Ready" and .status == "True")] | length')"
    [ "$n" = 18 ] && break
    sleep 5
  done
  [ "$n" = 18 ] || die "expected 18 ready app pods, found $n"
  # the second process of a pod may still be launching when the first one makes the pod ready
  sleep 10
  log "apps: $APP_REPLICAS dbos-app, $BRANCH_REPLICAS dbos-branch"
}

cmd_reset() {
  local layout="${1:?layout}"
  apps_down
  cmd_databases
  cmd_apps "$layout"
}

cmd_uninstall() {
  log "deleting namespaces $APP_NS and $NS (their volumes go with them)"
  kubectl delete ns "$APP_NS" "$NS" --ignore-not-found --wait=true --timeout=15m
  # local-path volumes are deleted by the provisioner on their node, EBS volumes by the CSI driver
  local i
  for i in $(seq 1 120); do
    [ "$(kubectl get pv -o json | jq --arg ns "$NS" '[.items[] | select(.spec.claimRef.namespace == $ns)] | length')" = 0 ] && break
    sleep 5
  done
  [ "$i" -lt 120 ] || log "WARNING: volumes of namespace $NS still exist after 10 min: kubectl get pv"
  log "uninstalled"
}

cmd_render() {
  echo "# Patroni dynamic configuration (patronictl show-config)"
  patronictl show-config
  echo "# PostgreSQL settings changed from their defaults (pg_settings, leader)"
  psql_leader -c "SELECT name || ' = ' || setting || coalesce(' ' || unit, '') || ' (' || source || ')' FROM pg_settings WHERE source NOT IN ('default', 'override') ORDER BY name"
  echo "# server pods"
  kubectl -n "$NS" get pods -o json | jq -r '.items[] | "\(.metadata.name) \(.spec.nodeName) \(.metadata.labels.role // "-") \([.spec.containers[] | "\(.image) req=\(.resources.requests // {} | tostring) lim=\(.resources.limits // {} | tostring)"] | join(" "))"'
}

cmd_idle() {
  local i n start=$SECONDS
  for i in $(seq 1 180); do
    n="$(psql_leader -d bench_dbos_sys -c "SELECT count(*) FROM dbos.workflow_status WHERE status IN ('PENDING', 'ENQUEUED')" 2>/dev/null || echo unknown)"
    [ "$n" = 0 ] && { log "idle: no pending or enqueued workflow after $((SECONDS - start)) s"; return 0; }
    [ $((i % 6)) = 1 ] && log "idle: pending or enqueued workflows $n"
    sleep 10
  done
  log "idle: pending or enqueued workflows still $n after 30 min"
}

cmd_leaders() { patronictl list -f json 2>/dev/null | jq -c '[.[] | {(.Member): .Role}] | add' || echo null; }


cmd_verify() {
  local fail=0
  check() { if eval "$2"; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }
  patronictl list
  local cfg ssn
  cfg="$(patronictl show-config)"
  check "Patroni: synchronous_mode quorum, strict" 'grep -q "^synchronous_mode: quorum" <<<"$cfg" && grep -q "^synchronous_mode_strict: true" <<<"$cfg"'
  ssn="$(psql_leader -c "SHOW synchronous_standby_names")"
  echo "synchronous_standby_names = $ssn"
  check "synchronous_standby_names is ANY 1 of 2 standbys" 'grep -qE "^ANY 1 \(.+,.+\)$" <<<"$ssn"'
  local i v mc=""
  for i in 0 1 2; do
    v="$(kubectl -n "$NS" exec "postgres-$i" -c postgres -- psql -U postgres -h localhost -qAt -c "SHOW synchronous_commit" -c "SHOW max_connections" | paste -sd' ')"
    echo "postgres-$i: synchronous_commit max_connections = $v"
    check "postgres-$i: synchronous_commit remote_write" '[ "${v%% *}" = remote_write ]'
    mc="$mc ${v##* }"
  done
  check "max_connections equal on all members" '[ "$(tr " " "\n" <<<"$mc" | sed "/^$/d" | sort -u | wc -l)" = 1 ]'
  check "data checksums on" '[ "$(psql_leader -c "SHOW data_checksums")" = on ]'
  local zones
  zones="$(kubectl -n "$NS" get pods -l cluster-name=postgres -o json | jq '[.items[].metadata.labels["topology.kubernetes.io/zone"]] | unique | length')"
  check "3 PostgreSQL pods in 3 zones" '[ "$zones" = 3 ]'
  local ex
  ex="$(psql_leader -d bench_dbos_sys -c "SELECT DISTINCT executor_id FROM dbos.workflow_status" 2>/dev/null | sort | paste -sd' ')"
  echo "executor IDs seen in workflow_status: ${ex:-none yet}"
  check "every executor ID is <app pod name>-<process>" \
    '[ -z "$ex" ] || ! tr " " "\n" <<<"$ex" | grep -vqE "^dbos-(app|branch)-[0-9]+-[0-9]+$"'
  # every process logs at launch which queues it dequeues ("dequeues: <queues|none>", from DBOS_LISTEN_QUEUES):
  # an app process none, a branch process only `branch` (DBOS.md §1)
  local p lq bad="" np=0
  for p in $(kubectl -n "$APP_NS" get pods -l bench/app=dbos -o jsonpath='{.items[*].metadata.name}'); do
    np=$((np + 1))
    lq="$(kubectl -n "$APP_NS" logs "$p" 2>/dev/null | grep -oE 'dequeues: [^ "]+' | sort | uniq -c | awk '{$1=$1; print}' | paste -sd,)"
    case "$p" in
      dbos-app-*) [ "$lq" = "2 dequeues: none" ] || bad="$bad $p($lq)" ;;
      dbos-branch-*) [ "$lq" = "2 dequeues: branch" ] || bad="$bad $p($lq)" ;;
    esac
  done
  check "queues: every app process dequeues none, every branch process only branch ($np pods)${bad:+; found:$bad}" '[ "$np" -gt 0 ] && [ -z "$bad" ]'
  [ "$fail" = 0 ] && echo "all checks passed" || { echo "some checks FAILED"; return 1; }
}

case "${1:-}" in
  install) cmd_install ;;
  databases) cmd_databases ;;
  apps) shift; cmd_apps "$@" ;;
  reset) shift; cmd_reset "$@" ;;
  render) cmd_render ;;
  leaders) cmd_leaders ;;
  preloaded) ;; # the preload calls return after the system has processed them
  idle) cmd_idle ;;
  verify) cmd_verify ;;
  uninstall) cmd_uninstall ;;
  *) sed -n '2,27p' "$0"; exit 2 ;;
esac
