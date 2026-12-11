#!/usr/bin/env bash
# Restate lifecycle for the benchmark: operator, cluster, service pods, registration, checks.
# Works from a workstation (kubectl context of the benchmark cluster; admin API through a port-forward)
# and inside the cluster (the orchestrator Job; admin API through the Service).
#
#   restate.sh operator             install or upgrade the Restate operator
#   restate.sh up                   create the RestateCluster and wait until it serves requests
#   restate.sh down                 delete the cluster, its volumes and its snapshots (state reset)
#   restate.sh services <layout>    deploy fresh service pods: layout `default` (18 svc) or `w4` (6 svc + 12 branch)
#   restate.sh register <layout>    register the service deployments with Restate
#   restate.sh reset <layout>       down + up + services + register: a fresh system for one run
#   restate.sh leaders              partition leaders per node, as JSON (for operators; runs don't record it)
#   restate.sh idle                 wait until no invocation holds an invoker slot (after an overloaded step)
#   restate.sh verify               the "Verify after deploy" checks of RESTATE.md §1
#   restate.sh admin <method> <path> [json]   call the admin API
#
# Environment (all required except where a default is shown):
#   RESTATE_IMAGE    server image, pinned by digest
#   APP_IMAGE        restate/ image, pinned by digest
#   SNAPSHOT_BUCKET  S3 bucket for partition snapshots
#   AWS_REGION       default us-east-1
#   STORAGE_CLASS    default local-nvme
#   DATA_VOLUME_SIZE size of each server's volume, in Gi; default 800Gi (the ebs profile: 1000Gi)
#   STACK            restate (default; the app pods run on pool apps-<stack>)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AWS_REGION="${AWS_REGION:-us-east-1}"
STORAGE_CLASS="${STORAGE_CLASS:-local-nvme}"
DATA_VOLUME_SIZE="${DATA_VOLUME_SIZE:-800Gi}"
STACK="${STACK:-restate}"
# RESTATE_CONFIG_EXTRA: TOML appended to the server configuration, on one line with \n between lines, e.g.
# '[worker.self-proposer-congestion-control]\nlimit = 16'. Only tables that restate-cluster.yaml doesn't have (it has
# [metadata-client], [log-server], [worker] and [worker.snapshots]). Empty in every standard run; for investigation
# runs. The run manifest records it (render).
RESTATE_CONFIG_EXTRA="${RESTATE_CONFIG_EXTRA:-}"
RESTATE_EXTRA_TOML=""
if [ -n "$RESTATE_CONFIG_EXTRA" ]; then
  RESTATE_EXTRA_TOML="$(printf '%b\n' "$RESTATE_CONFIG_EXTRA" | sed '2,$s/^/    /')" # the template indents line 1
fi
export RESTATE_EXTRA_TOML
OPERATOR_VERSION=3.2.0
NS=restate
APP_NS=restate-app

log() { echo "[restate $(date -u +%H:%M:%S)] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }

# --- admin API -------------------------------------------------------------------------------

PF_PID=""
cleanup() { [ -n "$PF_PID" ] && kill "$PF_PID" 2>/dev/null || true; }
trap cleanup EXIT

admin_url() {
  if [ -n "${KUBERNETES_SERVICE_HOST:-}" ]; then
    echo "http://restate.${NS}.svc.cluster.local:9070"
    return
  fi
  if [ -z "$PF_PID" ]; then
    local port=$((20000 + RANDOM % 20000))
    kubectl -n "$NS" port-forward svc/restate "${port}:9070" >/dev/null 2>&1 &
    PF_PID=$!
    for _ in $(seq 1 50); do curl -fs "http://127.0.0.1:${port}/health" >/dev/null 2>&1 && break; sleep 0.2; done
    ADMIN_PORT=$port
  fi
  echo "http://127.0.0.1:${ADMIN_PORT}"
}

admin() { # admin <method> <path> [json body]
  local url
  url="$(admin_url)"
  if [ $# -ge 3 ]; then
    curl -fsS -X "$1" "${url}$2" -H 'content-type: application/json' -H 'accept: application/json' --data "$3"
  else
    curl -fsS -X "$1" "${url}$2" -H 'accept: application/json'
  fi
}

restatectl() { kubectl -n "$NS" exec restate-0 -c restate -- restatectl "$@"; }

# --- operator --------------------------------------------------------------------------------

cmd_operator() {
  helm upgrade --install restate-operator oci://ghcr.io/restatedev/restate-operator-helm \
    --version "$OPERATOR_VERSION" --namespace restate-operator --create-namespace \
    -f "$HERE/operator-values.yaml" --wait
  kubectl apply -f "$HERE/server-monitor.yaml"
}

# --- cluster ---------------------------------------------------------------------------------

cpu_request() {
  # The server pod requests all CPU the node has left after the daemonsets (it has no CPU limit).
  local node alloc ds
  node="$(kubectl get nodes -l bench/pool=restate -o jsonpath='{.items[0].metadata.name}')"
  [ -n "$node" ] || die "no restate server nodes"
  alloc="$(kubectl get node "$node" -o jsonpath='{.status.allocatable.cpu}')"
  ds="$(kubectl get pods -A --field-selector "spec.nodeName=$node" -o json |
    jq '[.items[] | select(.metadata.ownerReferences[0].kind == "DaemonSet") | .spec.containers[].resources.requests.cpu // "0"
         | if endswith("m") then (.[:-1] | tonumber) else (tonumber * 1000) end] | add // 0')"
  local alloc_m
  if [[ "$alloc" == *m ]]; then alloc_m="${alloc%m}"; else alloc_m=$((alloc * 1000)); fi
  echo "$(( (alloc_m - ds) / 100 * 100 ))m"
}

render_cluster() {
  : "${RESTATE_IMAGE:?}" "${SNAPSHOT_BUCKET:?}"
  CPU_REQUEST="${CPU_REQUEST:-$(cpu_request)}"
  [[ "$DATA_VOLUME_SIZE" =~ ^[0-9]+Gi$ ]] || die "DATA_VOLUME_SIZE must be <n>Gi"
  DATA_VOLUME_BYTES=$((${DATA_VOLUME_SIZE%Gi} * 1024 * 1024 * 1024))
  export RESTATE_IMAGE SNAPSHOT_BUCKET AWS_REGION STORAGE_CLASS CPU_REQUEST DATA_VOLUME_BYTES
  envsubst '${RESTATE_IMAGE} ${SNAPSHOT_BUCKET} ${AWS_REGION} ${STORAGE_CLASS} ${CPU_REQUEST} ${DATA_VOLUME_BYTES} ${RESTATE_EXTRA_TOML}' <"$HERE/restate-cluster.yaml"
}

wait_ready() {
  log "waiting for 3 server pods"
  for _ in $(seq 1 120); do
    kubectl get ns "$NS" >/dev/null 2>&1 && kubectl -n "$NS" get pod restate-2 >/dev/null 2>&1 && break
    sleep 5
  done
  kubectl -n "$NS" rollout status statefulset/restate --timeout=15m
  log "waiting for provisioning"
  for _ in $(seq 1 120); do
    [ "$(kubectl get restatecluster restate -o jsonpath='{.status.provisioned}')" = "true" ] && break
    sleep 5
  done
  [ "$(kubectl get restatecluster restate -o jsonpath='{.status.provisioned}')" = "true" ] || die "cluster not provisioned"
  log "waiting until every partition has an active leader"
  for _ in $(seq 1 120); do
    local active
    active="$(partitions_with_leader)"
    [ "$active" = "48" ] && break
    sleep 5
  done
  [ "$(partitions_with_leader)" = "48" ] || die "not all 48 partitions have a leader: $(partitions_with_leader)"
  log "cluster ready"
}

partitions_with_leader() {
  # `restatectl partitions list` has one row per partition processor: ID NODE MODE STATUS ...
  { restatectl partitions list 2>/dev/null || true; } | awk '$3 == "Leader" && $4 == "Active" {print $1}' | sort -u | wc -l | tr -d ' '
}

cmd_up() {
  render_cluster | kubectl apply -f -
  wait_ready
}

cmd_down() {
  : "${SNAPSHOT_BUCKET:?}"
  if kubectl get restatecluster restate >/dev/null 2>&1; then
    log "deleting RestateCluster (namespace $NS and its volumes go with it)"
    kubectl delete restatecluster restate --wait=true --timeout=10m
  fi
  for _ in $(seq 1 120); do kubectl get ns "$NS" >/dev/null 2>&1 || break; sleep 5; done
  kubectl get ns "$NS" >/dev/null 2>&1 && die "namespace $NS still exists"
  # local-path volumes are deleted by the provisioner once their claims are gone
  for _ in $(seq 1 60); do
    [ "$(kubectl get pv -o json | jq '[.items[] | select(.spec.claimRef.namespace == "'"$NS"'")] | length')" = 0 ] && break
    sleep 5
  done
  log "deleting snapshots in s3://$SNAPSHOT_BUCKET/restate"
  aws s3 rm "s3://$SNAPSHOT_BUCKET/restate" --recursive --quiet --region "$AWS_REGION"
}

# --- service pods ----------------------------------------------------------------------------

cmd_services() {
  local layout="${1:?layout: default or w4}"
  : "${APP_IMAGE:?}"
  case "$layout" in
    default) SVC_REPLICAS=18 BRANCH_REPLICAS=0 ;;
    w4) SVC_REPLICAS=6 BRANCH_REPLICAS=12 ;;
    *) die "unknown layout $layout" ;;
  esac
  export APP_IMAGE SVC_REPLICAS BRANCH_REPLICAS STACK
  # Fresh processes for every run (step counters from zero): scale to zero
  # first. A rolling restart would be slow, because the app nodes have no room for surge pods.
  if kubectl get ns "$APP_NS" >/dev/null 2>&1; then
    kubectl -n "$APP_NS" scale deployment/restate-svc deployment/restate-branch --replicas=0 >/dev/null 2>&1 || true
    kubectl -n "$APP_NS" wait --for=delete pod -l bench/app=restate --timeout=5m >/dev/null 2>&1 || true
  fi
  envsubst '${APP_IMAGE} ${SVC_REPLICAS} ${BRANCH_REPLICAS} ${STACK} ${STEP_COUNTER_DIR}' <"$HERE/services.yaml" | kubectl apply -f -
  kubectl -n "$APP_NS" rollout status deployment/restate-svc --timeout=10m
  kubectl -n "$APP_NS" rollout status deployment/restate-branch --timeout=10m
  # wait until no old pods are left terminating
  for _ in $(seq 1 60); do
    [ "$(kubectl -n "$APP_NS" get pods -l bench/app=restate --no-headers | grep -vc Running)" = 0 ] && break
    sleep 5
  done
  local n
  n="$(kubectl -n "$APP_NS" get pods -l bench/app=restate --field-selector=status.phase=Running --no-headers | wc -l)"
  [ "$n" = 18 ] || die "expected 18 service pods, found $n"
}

cmd_register() {
  local layout="${1:?layout}"
  admin POST /deployments '{"uri":"http://restate-svc.'"$APP_NS"'.svc.cluster.local:9080","force":true}' | jq -c '{id, services: [.services[].name]}'
  if [ "$layout" = w4 ]; then
    admin POST /deployments '{"uri":"http://restate-branch.'"$APP_NS"'.svc.cluster.local:9080","force":true}' | jq -c '{id, services: [.services[].name]}'
  fi
}

cmd_reset() {
  local layout="${1:?layout}"
  cmd_down
  cmd_up
  cmd_services "$layout"
  cmd_register "$layout"
}

# --- partition leaders -----------------------------------------------------------------------

# Active leaders per node from `restatectl partitions list` (rows: ID NODE MODE STATUS ...; NODE is N<id>:<gen>)
leaders_json() {
  awk '$3 == "Leader" && $4 == "Active" {split($2, a, ":"); c[a[1]]++}
       END {s = ""; for (n in c) s = s sprintf("%s\"%s\":%d", (s == "" ? "" : ","), n, c[n]); print "{" s "}"}'
}

inflight() { # invocations holding an invoker slot, summed over the server pods ("unknown" if a pod is unreachable)
  local ip sum=0 n
  for ip in $(kubectl -n "$NS" get pods -l app.kubernetes.io/name=restate -o jsonpath='{.items[*].status.podIP}'); do
    n="$(curl -fsS --max-time 10 "http://$ip:5122/metrics" 2>/dev/null |
      awk '/^restate_invoker_concurrency_slots_acquired/ {a += $NF} /^restate_invoker_concurrency_slots_released/ {r += $NF} END {if (NR) printf "%d", a - r}' || true)"
    [[ "$n" =~ ^-?[0-9]+$ ]] || { echo unknown; return; }
    sum=$((sum + n))
  done
  echo "$sum"
}

cmd_idle() {
  local i n start=$SECONDS
  for i in $(seq 1 180); do
    n="$(inflight)"
    [ "$n" != unknown ] && [ "$n" -le 0 ] && { log "idle: no invocation in flight after $((SECONDS - start)) s"; return 0; }
    [ $((i % 6)) = 1 ] && log "idle: invocations in flight $n"
    sleep 10
  done
  log "idle: invocations in flight still $n after 30 min"
}

cmd_leaders() { { restatectl partitions list 2>/dev/null || true; } | leaders_json; }

# --- checks ----------------------------------------------------------------------------------

# --- S4 (WORKLOAD.md §10): scale-out onto 3 standby server nodes and 3 standby app nodes ---------------------------
# The standby nodes carry pool restate's (or apps-<stack>'s) label and taint, plus the taint bench/standby, which no pod
# tolerates; the orchestrator lifts it at the join. The reset after the run deletes the cluster and recreates the
# service pods, so both come back at their sizes (3 server pods; 18, or 6 + 12, service pods).

# join: the operator scales the cluster from 3 to 6 server pods, one per new node; nothing else is needed
# (WORKLOAD_RESTATE.md §8). The app tier doubles: in the default layout (S4's timed W1b), which has no branch pool, the
# service pool, 18 → 36 pods; in W4's layout (outside standard mode) the branch pool, 12 → 24 pods.
# The new pods go to the standby app nodes, the only nodes the spread rule leaves them. Returns as soon as the
# scale-out is requested.
cmd_join() {
  kubectl patch restatecluster restate --type merge -p '{"spec":{"compute":{"replicas":6}}}' >/dev/null
  local d n
  n="$(kubectl -n "$APP_NS" get deployment restate-branch -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)"
  if [ "${n:-0}" -gt 0 ]; then d=restate-branch; else
    d=restate-svc
    n="$(kubectl -n "$APP_NS" get deployment restate-svc -o jsonpath='{.spec.replicas}')"
  fi
  kubectl -n "$APP_NS" scale "deployment/$d" --replicas=$((2 * n)) >/dev/null
  log "join: RestateCluster scaled to 6, $d $n → $((2 * n))"
}
# s4check: the replication after the join (WORKLOAD.md §10): config, partitions and logs
cmd_s4check() {
  restatectl config get 2>&1 | grep -iE 'replication|partitions' || true
  restatectl partitions list 2>&1 || true
  restatectl logs list 2>&1 || true
  restatectl nodes list 2>&1 || true
}

cmd_verify() {
  local fail=0
  check() { if eval "$2"; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }

  echo "== nodes (restatectl nodes list --extra)"
  restatectl nodes list --extra
  echo "== cluster config (restatectl config get)"
  restatectl config get || true
  echo "== partitions with an active leader: $(partitions_with_leader)"

  local zones
  zones="$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=restate -o json | jq -r '[.items[].metadata.labels["topology.kubernetes.io/zone"]] | unique | length')"
  check "3 server pods in 3 zones (pod topology labels)" '[ "$zones" = 3 ]'
  check "every node has a location <region>.<zone>" \
    '[ "$(restatectl nodes list --extra 2>/dev/null | grep -cE "'"$AWS_REGION"'\.[a-z0-9-]+")" -ge 3 ]'
  local cfg
  cfg="$(restatectl config get 2>/dev/null)"
  check "partition replication {zone: 2}" 'echo "$cfg" | grep -q "Partition replication: {zone: 2}"'
  check "log replication {zone: 2}" 'echo "$cfg" | grep -q "Log replication: {zone: 2}"'
  check "48 partitions" 'echo "$cfg" | grep -q "Number of partitions: 48"'
  check "48 partitions with an active leader" '[ "$(partitions_with_leader)" = 48 ]'
  for i in 0 1 2; do
    local size
    size="$(kubectl -n "$NS" exec "restate-$i" -c restate -- df -Pk /restate-data | awk 'NR==2 {print $2}')"
    check "restate-$i data dir on the profile's disk ($((size / 1024 / 1024)) GiB)" '[ "$size" -gt 200000000 ]'
    local dbs
    dbs="$(kubectl -n "$NS" exec "restate-$i" -c restate -- find /restate-data -maxdepth 3 -type d -name 'db-*' | wc -l)"
    check "restate-$i partition store: one database per partition ($dbs db-<id> directories)" '[ "$dbs" -gt 0 ]'
  done
  # Read each file once and grep the copy: with pipefail, `kubectl exec … | grep -q` fails at random when grep
  # exits before kubectl has written everything (SIGPIPE).
  local conf dump
  conf="$(kubectl -n "$NS" exec restate-0 -c restate -- cat /config/config.toml)"
  dump="$(kubectl -n "$NS" exec restate-0 -c restate -- restate-server --config-file /config/config.toml --dump-config)"
  check "config: log-server fsync off" 'grep -q "rocksdb-disable-wal-fsync = true" <<<"$conf"'
  check "config: multi-db layout (one RocksDB database per partition, RESTATE.md §2.1)" \
    'grep -qx "use-multi-db-layout = true" <<<"$dump"'
  check "config: invoker HTTP/2 streams per connection 8 (the release default)" \
    'grep -qx "http2-streams-per-connection-limit = 8" <<<"$dump"'

  echo "== snapshot to S3 (one partition, on request)"
  restatectl snapshots create 0 || true
  sleep 5
  check "snapshot bucket received a snapshot" \
    '[ "$(aws s3 ls "s3://$SNAPSHOT_BUCKET/restate/" --recursive --region "$AWS_REGION" | wc -l)" -gt 0 ]'
  return $fail
}

case "${1:-}" in
  operator) cmd_operator ;;
  up) cmd_up ;;
  down) cmd_down ;;
  services) shift; cmd_services "$@" ;;
  register) shift; cmd_register "$@" ;;
  reset) shift; cmd_reset "$@" ;;
  verify) cmd_verify ;;
  join) cmd_join ;;
  s4check) cmd_s4check ;;
  leaders) cmd_leaders ;;
  preloaded) ;; # the preload calls return after the system has processed them
  idle) cmd_idle ;;
  admin) shift; admin "$@" ;;
  render) render_cluster ;;
  *) sed -n '2,25p' "$0"; exit 2 ;;
esac
