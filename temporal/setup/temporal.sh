#!/usr/bin/env bash
# Temporal lifecycle for the benchmark: Cassandra, OpenSearch, the Temporal server (Helm chart), worker
# pods, fresh stores per run, checks. Works from a workstation (kubectl context of the benchmark
# cluster) and inside the cluster (the orchestrator Job; no Helm there).
#
#   temporal.sh install                   (workstation) Cassandra, OpenSearch and the Helm release; waits until ready
#   temporal.sh stores                    drop and recreate the keyspace and the visibility index (store-job.yaml),
#                                         clear Cassandra's drop snapshots, set the index translog to async
#   temporal.sh workers <layout> [queue]  deploy fresh worker pods: layout `default` (18 pods on <queue>, default w)
#                                         or `w4` (6 on w + 12 on branch; W2a, W2b, W4)
#   temporal.sh reset <layout> [workload] a fresh system for one run: server pods down, fresh stores, server pods
#                                         up, namespace `default` (retention 1 d), fresh workers on the workload's queue
#   temporal.sh preloaded                 after the A1 preload: wait until the `entities` task queue has no
#                                         workflow-task backlog, so every entity workflow has run its first task.
#                                         The CLI doesn't show the workers' sticky queues; the orchestrator's
#                                         quiet check (server CPU, the same for every system) follows
#   temporal.sh idle                      wait until no task queue has a backlog (after an overloaded step)
#   temporal.sh render                    the configuration in use (for the run manifest)
#   temporal.sh verify                    the "Verify after deploy" checks of TEMPORAL.md §1
#   temporal.sh join | s4check            S4 (WORKLOAD.md §10): scale out onto the standby nodes; the replication check
#   temporal.sh uninstall                 (workstation) remove the stack and its volumes: before its nodes go, or a
#                                         storage profile switch (a StatefulSet's storage class can't change)
#
# A reset keeps the Cassandra and OpenSearch processes and replaces their data: the keyspace and the
# index are dropped and created again, and every Temporal server and worker pod is new.
#
# Stacks (SETUP.md §4): STACK=temporal is the 3-node layout, in namespaces temporal and temporal-app;
# STACK=temporal-6n the 6-node layout, in temporal-6n and temporal-6n-app, on its own nodes. Both can run
# at the same time.
#
# Environment (all required except where a default is shown):
#   CASSANDRA_IMAGE, OPENSEARCH_IMAGE  pinned by digest
#   SERVER_TAG, ADMINTOOLS_TAG          temporalio/server and temporalio/admin-tools tags, <version>@<digest>
#   APP_IMAGE                           temporal/ image, pinned by digest
#   AWS_REGION                          default us-east-1 (also the Cassandra datacenter name)
#   STACK                               temporal (default) or temporal-6n: the namespaces and the layout
#   TEMPORAL_LAYOUT                     3n or 6n; default 6n for a stack named *-6n, else 3n
#   STORAGE_CLASS                       Cassandra's volumes; default local-nvme
#   DATA_VOLUME_SIZE                    Cassandra's volume size; default 500Gi (the ebs profile: 1000Gi)
#   OPENSEARCH_STORAGE_CLASS            OpenSearch's volumes (100Gi); default local-nvme with local-nvme, else gp3
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
AWS_REGION="${AWS_REGION:-us-east-1}"
STORAGE_CLASS="${STORAGE_CLASS:-local-nvme}"
DATA_VOLUME_SIZE="${DATA_VOLUME_SIZE:-500Gi}"
if [ -z "${OPENSEARCH_STORAGE_CLASS:-}" ]; then
  if [ "$STORAGE_CLASS" = local-nvme ]; then OPENSEARCH_STORAGE_CLASS=local-nvme; else OPENSEARCH_STORAGE_CLASS=gp3; fi
fi
CHART_VERSION=1.8.0
STACK="${STACK:-temporal}"
NS="$STACK"
APP_NS="$STACK-app"
SERVICES="frontend history matching worker"
case "$STACK" in *-6n) TEMPORAL_LAYOUT="${TEMPORAL_LAYOUT:-6n}" ;; *) TEMPORAL_LAYOUT="${TEMPORAL_LAYOUT:-3n}" ;; esac

# Values sized from the layout's resources (SETUP.md §4; TEMPORAL.md §1, §2.1). Everything
# else is the same on both layouts. Cassandra's heap is half of its pod; concurrent_writes 8 × its cores.
case "$TEMPORAL_LAYOUT" in
  3n) CASSANDRA_POOL=temporal SERVICES_POOL=temporal
    CASSANDRA_CPU=6 CASSANDRA_MEMORY=12Gi CASSANDRA_HEAP=6G CASSANDRA_CONCURRENT_WRITES=48
    FRONTEND_CPU=2 FRONTEND_MEMORY=2Gi HISTORY_CPU=4 HISTORY_MEMORY=6Gi MATCHING_CPU=2 MATCHING_MEMORY=2Gi ;;
  6n) CASSANDRA_POOL=temporal-cassandra SERVICES_POOL=temporal-services
    CASSANDRA_CPU=15 CASSANDRA_MEMORY=27Gi CASSANDRA_HEAP=13824M CASSANDRA_CONCURRENT_WRITES=128
    FRONTEND_CPU=3 FRONTEND_MEMORY=4Gi HISTORY_CPU=8 HISTORY_MEMORY=14Gi MATCHING_CPU=3 MATCHING_MEMORY=4Gi ;;
  *) echo "TEMPORAL_LAYOUT must be 3n or 6n" >&2; exit 2 ;;
esac

log() { echo "[temporal $(date -u +%H:%M:%S)] $*" >&2; }
die() { log "ERROR: $*"; exit 1; }

RENDER_VARS='${CASSANDRA_IMAGE} ${OPENSEARCH_IMAGE} ${SERVER_TAG} ${ADMINTOOLS_TAG} ${ADMINTOOLS_IMAGE} ${AWS_REGION} ${STORAGE_CLASS}
  ${DATA_VOLUME_SIZE} ${OPENSEARCH_STORAGE_CLASS} ${NS} ${CASSANDRA_POOL} ${SERVICES_POOL} ${CASSANDRA_CPU} ${CASSANDRA_MEMORY}
  ${CASSANDRA_HEAP} ${CASSANDRA_CONCURRENT_WRITES} ${FRONTEND_CPU} ${FRONTEND_MEMORY} ${HISTORY_CPU} ${HISTORY_MEMORY}
  ${MATCHING_CPU} ${MATCHING_MEMORY}'
render_file() { # render_file <file>: envsubst with this script's variables
  export CASSANDRA_IMAGE="${CASSANDRA_IMAGE:-}" OPENSEARCH_IMAGE="${OPENSEARCH_IMAGE:-}" SERVER_TAG="${SERVER_TAG:-}" \
    ADMINTOOLS_TAG="${ADMINTOOLS_TAG:-}" ADMINTOOLS_IMAGE="temporalio/admin-tools:${ADMINTOOLS_TAG:-}" AWS_REGION STORAGE_CLASS \
    DATA_VOLUME_SIZE OPENSEARCH_STORAGE_CLASS NS CASSANDRA_POOL SERVICES_POOL CASSANDRA_CPU CASSANDRA_MEMORY CASSANDRA_HEAP \
    CASSANDRA_CONCURRENT_WRITES FRONTEND_CPU FRONTEND_MEMORY HISTORY_CPU HISTORY_MEMORY MATCHING_CPU MATCHING_MEMORY
  envsubst "$RENDER_VARS" <"$1"
}

cqlsh_exec() { kubectl -n "$NS" exec cassandra-0 -c cassandra -- cqlsh -e "$1"; }
os_curl() { kubectl -n "$NS" exec opensearch-0 -c opensearch -- curl -fsS "$@"; }

# --- stores ----------------------------------------------------------------------------------

wait_stores() {
  log "waiting for Cassandra (3 nodes up and normal) and OpenSearch (green, 3 nodes)"
  kubectl -n "$NS" rollout status statefulset/cassandra --timeout=20m
  kubectl -n "$NS" rollout status statefulset/opensearch --timeout=10m
  local i
  for i in $(seq 1 120); do
    [ "$(kubectl -n "$NS" exec cassandra-0 -c cassandra -- nodetool status 2>/dev/null | grep -c '^UN')" = 3 ] && break
    sleep 5
  done
  [ "$i" -lt 120 ] || die "Cassandra: not 3 nodes UN"
  for i in $(seq 1 120); do
    os_curl 'localhost:9200/_cluster/health?wait_for_status=green&timeout=5s' 2>/dev/null | jq -e '.status == "green" and .number_of_nodes == 3' >/dev/null && break
    sleep 5
  done
  [ "$i" -lt 120 ] || die "OpenSearch: not green with 3 nodes"
}

# schema_agreement: every Cassandra node has the same schema version. A node that was down while the keyspace
# was dropped and recreated (F2, WORKLOAD.md §12) can fail to merge the schema afterwards ("Unknown CF"), and
# then every later DROP KEYSPACE fails. A restart makes it pull the schema afresh, so after 60 s without
# agreement this restarts the nodes outside the majority version, one at a time (logged; the reset wipes the
# keyspace anyway).
schema_versions() { # one line per schema version: <nodes holding it> <their IPs, comma-separated>
  kubectl -n "$NS" exec cassandra-0 -c cassandra -- nodetool describecluster 2>/dev/null |
    sed -n '/Schema versions/,/Stats/p' | grep '\[' | sed 's/.*\[\(.*\)\].*/\1/; s/ //g' | awk -F, '{print NF, $0}'
}
schema_agreement() {
  local i ip pod
  for ((i = 0; i < 12; i++)); do [ "$(schema_versions | wc -l)" = 1 ] && return 0; sleep 5; done
  for ip in $(schema_versions | sort -rn | tail -n +2 | cut -d' ' -f2 | tr ',' ' '); do
    pod="$(kubectl -n "$NS" get pods -l app=cassandra -o json | jq -r --arg ip "$ip" '.items[] | select(.status.podIP == $ip) | .metadata.name')"
    log "Cassandra schema disagreement: restarting $pod ($ip)"
    restart_pod "$pod"
  done
  wait_stores
  for ((i = 0; i < 24; i++)); do [ "$(schema_versions | wc -l)" = 1 ] && return 0; sleep 5; done
  die "Cassandra schema versions still differ: $(schema_versions | tr '\n' ';')"
}

# store_job: drop and recreate the keyspace and the visibility index (store-job.yaml); fails as soon as the Job does
store_job() {
  local st i
  kubectl -n "$NS" delete job temporal-store-reset --ignore-not-found --wait=true >/dev/null
  render_file "$HERE/store-job.yaml" | kubectl apply -f - >/dev/null
  for ((i = 0; i < 180; i++)); do
    st="$(kubectl -n "$NS" get job temporal-store-reset -o jsonpath='{.status.conditions[?(@.status=="True")].type}' 2>/dev/null)"
    case " $st " in
      *" Complete "*) return 0 ;;
      *" Failed "*) break ;;
    esac
    sleep 5
  done
  log "store job failed or timed out ($st)"
  kubectl -n "$NS" logs job/temporal-store-reset --all-containers --tail=30 >&2 || true
  return 1
}

# keyspace_fresh: the main data tables are readable on every replica and empty (CONSISTENCY ALL), so the
# store job really dropped and recreated the keyspace. The server is down while this runs.
keyspace_fresh() {
  local out
  out="$(cqlsh_exec "CONSISTENCY ALL; SELECT shard_id FROM temporal.executions LIMIT 1; SELECT tree_id FROM temporal.history_node LIMIT 1;" 2>&1)"
  if [ "$(grep -c '(0 rows)' <<<"$out")" = 2 ]; then return 0; fi
  log "keyspace check failed: $(grep -E 'rows\)|rror' <<<"$out" | head -2 | tr '\n' ' ' | cut -c1-300)"
  return 1
}
cassandra_rolling_restart() {
  local i
  for i in 0 1 2; do
    log "Cassandra rolling restart: cassandra-$i"
    restart_pod "cassandra-$i"
    wait_stores
  done
}

# restart_pod <pod>: delete a Cassandra pod and wait until the StatefulSet's replacement is Ready. (kubectl wait on
# a pod that doesn't exist yet fails at once, so first wait for the new pod to appear.)
restart_pod() {
  local uid i
  uid="$(kubectl -n "$NS" get pod "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null || true)"
  kubectl -n "$NS" delete pod "$1" --wait=true >/dev/null
  for ((i = 0; i < 120; i++)); do
    [ -n "$(kubectl -n "$NS" get pod "$1" -o jsonpath='{.metadata.uid}' 2>/dev/null | grep -v "^$uid\$")" ] && break
    sleep 5
  done
  kubectl -n "$NS" wait --for=condition=Ready "pod/$1" --timeout=15m >/dev/null
}

cmd_stores() {
  : "${ADMINTOOLS_TAG:?}"
  wait_stores
  schema_agreement
  log "recreating keyspace and visibility index"
  if ! { store_job && keyspace_fresh; }; then
    # After a node outage (F2) a Cassandra node can come back with a broken view of tables recreated around it:
    # the drop fails ("Unknown CF"), temporal-cassandra-tool exits 0 anyway, and reads on that replica fail.
    # A restart of every node rebuilds their schema; then one more attempt.
    log "keyspace not recreated cleanly: rolling restart of Cassandra, then one more attempt"
    cassandra_rolling_restart
    schema_agreement
    { store_job && keyspace_fresh; } || die "keyspace still not recreated after a rolling restart"
  fi
  # DROP KEYSPACE leaves a snapshot (auto_snapshot); remove it so old data doesn't stay on the disk
  local i
  for i in 0 1 2; do kubectl -n "$NS" exec "cassandra-$i" -c cassandra -- nodetool clearsnapshot --all >/dev/null; done
  # Durability (TEMPORAL.md §2.2): the visibility index syncs its translog every 5 s instead of per request
  os_curl -XPUT 'localhost:9200/temporal_visibility_v1/_settings' -H 'content-type: application/json' \
    -d '{"index": {"translog": {"durability": "async"}}}' >/dev/null
  log "stores ready: $(cqlsh_exec "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = 'temporal'" | sed -n 4p | tr -s ' ')"
}

# --- server ----------------------------------------------------------------------------------

scale_server() { # scale_server <replicas>
  local s
  for s in $SERVICES; do kubectl -n "$NS" scale "deployment/temporal-$s" --replicas="$1" >/dev/null; done
  if [ "$1" = 0 ]; then
    kubectl -n "$NS" wait --for=delete pod -l 'app.kubernetes.io/name=temporal,app.kubernetes.io/component in (frontend,history,matching,worker)' --timeout=5m >/dev/null 2>&1 || true
  else
    for s in $SERVICES; do kubectl -n "$NS" rollout status "deployment/temporal-$s" --timeout=10m >/dev/null; done
  fi
}

create_namespace() {
  local i
  for i in $(seq 1 60); do
    kubectl -n "$NS" exec deploy/temporal-admintools -- temporal operator namespace create -n default --retention 1d >/dev/null 2>&1 && break
    kubectl -n "$NS" exec deploy/temporal-admintools -- temporal operator namespace describe -n default >/dev/null 2>&1 && break
    sleep 5
  done
  [ "$i" -lt 60 ] || die "could not create namespace default"
  # A new namespace reaches every frontend and history host through the namespace registry refresh
  # (10 s by default); wait until a workflow list works through the Service.
  for i in $(seq 1 60); do
    kubectl -n "$NS" exec deploy/temporal-admintools -- temporal workflow list -n default --limit 1 >/dev/null 2>&1 && break
    sleep 2
  done
  sleep 15
  log "namespace default: retention $(kubectl -n "$NS" exec deploy/temporal-admintools -- temporal operator namespace describe -n default -o json | jq -r '.config.workflowExecutionRetentionTtl')"
}

cmd_install() {
  : "${CASSANDRA_IMAGE:?}" "${OPENSEARCH_IMAGE:?}" "${SERVER_TAG:?}" "${ADMINTOOLS_TAG:?}"
  render_file "$HERE/cassandra.yaml" | kubectl apply -f -
  render_file "$HERE/opensearch.yaml" | kubectl apply -f -
  wait_stores
  local values
  values="$(mktemp)"
  render_file "$HERE/temporal-values.yaml" >"$values"
  helm upgrade --install temporal temporal --repo https://go.temporal.io/helm-charts --version "$CHART_VERSION" \
    --namespace "$NS" -f "$values" --wait --timeout 20m
  rm -f "$values"
  os_curl -XPUT 'localhost:9200/temporal_visibility_v1/_settings' -H 'content-type: application/json' \
    -d '{"index": {"translog": {"durability": "async"}}}' >/dev/null
  log "installed ($STACK, $TEMPORAL_LAYOUT layout, namespace $NS)"
}

cmd_uninstall() {
  helm uninstall temporal --namespace "$NS" --wait --timeout 10m >/dev/null 2>&1 || true
  log "deleting namespaces $APP_NS and $NS (their volumes go with them)"
  kubectl delete ns "$APP_NS" "$NS" --ignore-not-found --wait=true --timeout=15m
  # local-path volumes are deleted by the provisioner on their node, EBS volumes by the CSI driver
  local i
  for i in $(seq 1 120); do
    [ "$(kubectl get pv -o json | jq --arg ns "$NS" '[.items[] | select(.spec.claimRef.namespace == $ns)] | length')" = 0 ] && break
    sleep 5
  done
  [ "$i" -lt 120 ] || log "WARNING: volumes of namespace $NS still exist after 10 min: kubectl get pv"
  log "uninstalled $STACK"
}

# --- workers ---------------------------------------------------------------------------------

cmd_workers() {
  local layout="${1:?layout: default or w4}" queue="${2:-w}"
  : "${APP_IMAGE:?}"
  case "$layout" in
    default) WORKER_REPLICAS=18 BRANCH_REPLICAS=0 TASK_QUEUE="$queue" ;;
    w4) WORKER_REPLICAS=6 BRANCH_REPLICAS=12 TASK_QUEUE=w ;;
    *) die "unknown layout $layout" ;;
  esac
  export APP_IMAGE WORKER_REPLICAS BRANCH_REPLICAS TASK_QUEUE STACK NS APP_NS
  if kubectl get ns "$APP_NS" >/dev/null 2>&1; then
    kubectl -n "$APP_NS" scale deployment/temporal-worker deployment/temporal-branch --replicas=0 >/dev/null 2>&1 || true
    kubectl -n "$APP_NS" wait --for=delete pod -l bench/app=temporal --timeout=5m >/dev/null 2>&1 || true
  fi
  envsubst '${APP_IMAGE} ${WORKER_REPLICAS} ${BRANCH_REPLICAS} ${TASK_QUEUE} ${STACK} ${NS} ${APP_NS} ${STEP_COUNTER_DIR}' <"$HERE/workers.yaml" | kubectl apply -f - >/dev/null
  kubectl -n "$APP_NS" rollout status deployment/temporal-worker --timeout=10m >/dev/null
  kubectl -n "$APP_NS" rollout status deployment/temporal-branch --timeout=10m >/dev/null
  local n
  n="$(kubectl -n "$APP_NS" get pods -l bench/app=temporal --field-selector=status.phase=Running --no-headers | wc -l)"
  [ "$n" = 18 ] || die "expected 18 worker pods, found $n"
  # every worker process polls its queue before the run starts
  sleep 10
  log "workers: $WORKER_REPLICAS on $TASK_QUEUE, $BRANCH_REPLICAS on branch"
}

queue_of() { case "${1:-}" in a1) echo entities ;; *) echo w ;; esac; }

# --- S4 (WORKLOAD.md §10): scale-out onto 3 standby server nodes and 3 standby app nodes, and back ------------------
# The standby nodes carry the server pool's (or apps-<stack>'s) label and taint, plus the taint bench/standby, which
# no pod tolerates; the orchestrator lifts it at the join and puts it back afterwards. The reset recreates the worker
# pods, so both pools come back at their sizes.

# join: Cassandra 3 → 6 pods (each new node bootstraps; the StatefulSet starts them one at a time, Cassandra's
# default), and frontend, history and matching 3 → 6, all at once. The worker tier doubles: in the default layout
# (S4's timed W1b), which has no branch pool, the worker pool, 18 → 36 pods; in W4's layout (outside
# standard mode) the branch pool, 12 → 24 pods. The new pods go to the standby app nodes, the only nodes the spread
# rule leaves them. Returns as soon as the scale-out is requested.
cmd_join() {
  kubectl -n "$NS" scale statefulset/cassandra --replicas=6 >/dev/null
  local s d n
  for s in frontend history matching; do kubectl -n "$NS" scale "deployment/temporal-$s" --replicas=6 >/dev/null; done
  n="$(kubectl -n "$APP_NS" get deployment temporal-branch -o jsonpath='{.spec.replicas}' 2>/dev/null || echo 0)"
  if [ "${n:-0}" -gt 0 ]; then d=temporal-branch; else
    d=temporal-worker
    n="$(kubectl -n "$APP_NS" get deployment temporal-worker -o jsonpath='{.spec.replicas}')"
  fi
  kubectl -n "$APP_NS" scale "deployment/$d" --replicas=$((2 * n)) >/dev/null
  log "join: cassandra, frontend, history and matching scaled to 6, $d $n → $((2 * n))"
}
# s4check: the replication after the join (WORKLOAD.md §10): nodetool status (6 nodes UN, 2 per rack) and
# the keyspace's replication
cmd_s4check() {
  kubectl -n "$NS" exec cassandra-0 -c cassandra -- nodetool status
  cqlsh_exec "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = 'temporal'"
}
# unjoin: after an S4 run, back to 3 Cassandra nodes before the reset: the extra pods go, their nodes are
# removed from the ring without streaming (the keyspace is about to be recreated) and their volumes deleted
unjoin() {
  [ "$(kubectl -n "$NS" get statefulset cassandra -o jsonpath='{.spec.replicas}')" -gt 3 ] || return 0
  log "unjoin: Cassandra back to 3 nodes"
  kubectl -n "$NS" scale statefulset/cassandra --replicas=3 >/dev/null
  local i ip
  for i in 3 4 5; do kubectl -n "$NS" wait --for=delete "pod/cassandra-$i" --timeout=10m >/dev/null 2>&1 || true; done
  for ip in $(kubectl -n "$NS" exec cassandra-0 -c cassandra -- nodetool status 2>/dev/null | awk '/^D[NJLM] / {print $2}'); do
    log "unjoin: removing $ip from the ring"
    kubectl -n "$NS" exec cassandra-0 -c cassandra -- nodetool assassinate "$ip" >/dev/null
  done
  for i in 3 4 5; do kubectl -n "$NS" delete pvc "data-cassandra-$i" --ignore-not-found --wait=false >/dev/null; done
}

cmd_reset() {
  local layout="${1:?layout}" workload="${2:-}"
  log "reset: server down"
  scale_server 0
  unjoin
  cmd_stores
  log "reset: server up"
  scale_server 3
  create_namespace
  cmd_workers "$layout" "$(queue_of "$workload")"
}

cmd_preloaded() {
  # The preload starts the entity workflows; it returns once Temporal has accepted them, before their
  # first workflow tasks have run. Wait until the workflow-task backlog of `entities` is gone (at most 45 min).
  local i n start=$SECONDS
  for i in $(seq 1 270); do
    n="$(kubectl -n "$NS" exec deploy/temporal-admintools -- temporal task-queue describe --task-queue entities \
      --task-queue-type workflow --output json 2>/dev/null | jq -r '[.stats[]?.approximateBacklogCount] | add // "unknown"' || true)"
    n="${n:-unknown}"
    [ "$n" = 0 ] && { log "preload processed: no workflow-task backlog on entities after $((SECONDS - start)) s"; return 0; }
    [ $((i % 6)) = 1 ] && log "preload: workflow-task backlog on entities: $n"
    sleep 10
  done
  die "workflow-task backlog on entities still $n after 45 min"
}

# the summed workflow and activity backlog of the benchmark's task queues ("unknown" if unreachable).
# Normal queues only: sticky queues are named per worker and aren't listed (see `preloaded`).
backlog_total() {
  local q t n sum=0
  for q in w branch entities; do
    for t in workflow activity; do
      n="$(kubectl -n "$NS" exec deploy/temporal-admintools -- temporal task-queue describe --task-queue "$q" \
        --task-queue-type "$t" --output json 2>/dev/null | jq -r '[.stats[]?.approximateBacklogCount] | add // 0' || true)"
      [[ "$n" =~ ^[0-9]+$ ]] || { echo unknown; return; }
      sum=$((sum + n))
    done
  done
  echo "$sum"
}

cmd_idle() {
  local i n start=$SECONDS
  for i in $(seq 1 180); do
    n="$(backlog_total)"
    [ "$n" = 0 ] && { log "idle: no task-queue backlog after $((SECONDS - start)) s"; return 0; }
    [ $((i % 6)) = 1 ] && log "idle: task-queue backlog $n"
    sleep 10
  done
  log "idle: task-queue backlog still $n after 30 min"
}

# --- run manifest and checks -----------------------------------------------------------------

cmd_render() {
  echo "# temporal server config (ConfigMap temporal-config)"
  kubectl -n "$NS" get configmap temporal-config -o jsonpath='{.data.config_template\.yaml}'
  echo
  echo "# dynamic config (ConfigMap temporal-dynamic-config)"
  kubectl -n "$NS" get configmap temporal-dynamic-config -o jsonpath='{.data.dynamic_config\.yaml}'
  echo
  echo "# cassandra.yaml settings changed from the image's defaults"
  kubectl -n "$NS" get configmap cassandra-config -o jsonpath='{.data.configure\.sh}'
  echo "# server pods"
  kubectl -n "$NS" get pods -o json | jq -r '.items[] | "\(.metadata.name) \(.spec.nodeName) \([.spec.containers[] | "\(.image) req=\(.resources.requests // {} | tostring) lim=\(.resources.limits // {} | tostring)"] | join(" "))"'
}

cmd_verify() {
  local fail=0
  check() { if eval "$2"; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }
  local dc ks
  dc="$(kubectl -n "$NS" exec cassandra-0 -c cassandra -- nodetool status)"
  echo "$dc"
  check "Cassandra: 3 nodes UN" '[ "$(grep -c "^UN" <<<"$dc")" = 3 ]'
  check "Cassandra: racks = 3 AZs" '[ "$(awk "/^UN/ {print \$NF}" <<<"$dc" | sort -u | wc -l)" = 3 ]'
  ks="$(cqlsh_exec "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = 'temporal'")"
  echo "$ks"
  check "keyspace: NetworkTopologyStrategy, RF 3" 'grep -q "NetworkTopologyStrategy" <<<"$ks" && grep -q "'"'$AWS_REGION'"': '"'3'"'" <<<"$ks"'
  check "Cassandra: concurrent_writes $CASSANDRA_CONCURRENT_WRITES, paxos v2" \
    'kubectl -n "$NS" exec cassandra-0 -c cassandra -- grep -E "^(concurrent_writes: $CASSANDRA_CONCURRENT_WRITES|paxos_variant: v2)" /etc/cassandra/cassandra.yaml | wc -l | grep -q 2'
  local mmc
  mmc="$(for p in $(kubectl -n "$NS" get pods -l app=cassandra -o name); do kubectl -n "$NS" exec "$p" -c cassandra -- cat /proc/sys/vm/max_map_count; done | sort -u)"
  check "vm.max_map_count 1048575 on every Cassandra node" '[ "$mmc" = 1048575 ]'
  check "server config: Cassandra maxConns 20" \
    'kubectl -n "$NS" get configmap temporal-config -o jsonpath="{.data.config_template\.yaml}" | grep -q "maxConns: 20"'
  local idx
  idx="$(os_curl 'localhost:9200/temporal_visibility_v1/_settings?flat_settings=true')"
  check "visibility index: 2 replicas" 'jq -e ".[].settings[\"index.number_of_replicas\"] == \"2\"" <<<"$idx" >/dev/null'
  check "visibility index: translog async" 'jq -e ".[].settings[\"index.translog.durability\"] == \"async\"" <<<"$idx" >/dev/null'
  local dyn
  dyn="$(kubectl -n "$NS" get configmap temporal-dynamic-config -o jsonpath='{.data.dynamic_config\.yaml}')"
  check "dynamic config: 10 limiter keys at 1000000" '[ "$(grep -c "value: 1000000" <<<"$dyn")" = 10 ]'
  check "dynamic config: frontend.namespaceCount 4000" 'grep -A3 "frontend.namespaceCount" <<<"$dyn" | grep -q "value: 4000"'
  check "dynamic config loaded by history (log)" '! kubectl -n "$NS" logs deploy/temporal-history --tail=2000 | grep -qi "dynamic config.*error"'
  local zones
  zones="$(kubectl -n "$NS" get pods -l app.kubernetes.io/name=temporal,app.kubernetes.io/component=history -o json | jq '[.items[].metadata.labels["topology.kubernetes.io/zone"]] | unique | length')"
  check "history pods in 3 zones" '[ "$zones" = 3 ]'
  # Placement ($TEMPORAL_LAYOUT layout): on 6 nodes, Cassandra only on the Cassandra nodes, and the Temporal and
  # OpenSearch pods only on the services nodes; on both layouts, nothing but this stack's pods (and daemonsets)
  # on its server nodes
  local pools others
  pools="$(kubectl get nodes -o json | jq -c '[.items[] | {(.metadata.name): (.metadata.labels["bench/pool"] // "none")}] | add')"
  pods_pools() { kubectl -n "$NS" get pods -l "$1" -o json | jq -r --argjson m "$pools" '[.items[] | $m[.spec.nodeName] // "none"] | unique | join(",")'; }
  check "Cassandra pods only on pool $CASSANDRA_POOL" '[ "$(pods_pools app=cassandra)" = "$CASSANDRA_POOL" ]'
  check "OpenSearch pods only on pool $SERVICES_POOL" '[ "$(pods_pools app=opensearch)" = "$SERVICES_POOL" ]'
  check "Temporal service pods only on pool $SERVICES_POOL" \
    '[ "$(pods_pools "app.kubernetes.io/name=temporal,app.kubernetes.io/component in (frontend,history,matching,worker)")" = "$SERVICES_POOL" ]'
  others="$(kubectl get pods -A -o json | jq -r --argjson m "$pools" --arg ns "$NS" --arg a "$CASSANDRA_POOL" --arg b "$SERVICES_POOL" \
    '[.items[] | select(.status.phase == "Running" or .status.phase == "Pending") | select(($m[.spec.nodeName // ""] // "") as $p | $p == $a or $p == $b)
      | select(.metadata.namespace != $ns and (.metadata.ownerReferences[0].kind // "") != "DaemonSet") | "\(.metadata.namespace)/\(.metadata.name)"] | join(" ")')"
  check "only this stack's pods and daemonsets on its server nodes${others:+ (found: $others)}" '[ -z "$others" ]'
  check "namespace default: retention 1 d" \
    '[ "$(kubectl -n "$NS" exec deploy/temporal-admintools -- temporal operator namespace describe -n default -o json | jq -r .config.workflowExecutionRetentionTtl)" = 86400s ]'
  [ "$fail" = 0 ] && echo "all checks passed" || { echo "some checks FAILED"; return 1; }
}

case "${1:-}" in
  install) cmd_install ;;
  stores) cmd_stores ;;
  workers) shift; cmd_workers "$@" ;;
  reset) shift; cmd_reset "$@" ;;
  preloaded) cmd_preloaded ;;
  idle) cmd_idle ;;
  render) cmd_render ;;
  verify) cmd_verify ;;
  join) cmd_join ;;
  s4check) cmd_s4check ;;
  uninstall) cmd_uninstall ;;
  *) sed -n '2,40p' "$0"; exit 2 ;;
esac
