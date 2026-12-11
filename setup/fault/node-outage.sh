#!/usr/bin/env bash
# F2 fault (WORKLOAD.md §12): one server node goes silent, as in an AZ outage, and comes back later.
#
# Usage, in the fault agent pod on the node (fault-agent.yaml: privileged, host PID and network):
#   node-outage.sh check [<target>...]                    preflight only: the tools the cut needs
#   node-outage.sh cut <restore-after-seconds> <target>...   schedule the cut (at once, or at $AT)
#   node-outage.sh restore                                lift the cut now (idempotent)
#   node-outage.sh status                                 rules, kubelet, timers, the last log lines
# A <target> is a Kubernetes namespace, whose running containers on this node are killed, or a
# container ID (containerd://<id> or the bare id). Namespaces need crictl on the node; container IDs
# need nothing more, so the orchestrator can pass the IDs from the pod status instead.
# AT (environment, epoch seconds, fractions allowed) delays the cut to that time; default: now.
#
# The cut runs entirely on the host, as a transient systemd service, because the API server can't
# reach the node once it is cut (kubectl exec, logs and this pod go silent with it). `cut` returns as
# soon as that service is scheduled, after the preflight. In order, the service:
#   1. waits until AT;
#   2. schedules the restore first, as transient systemd timers on the host (at restore-after seconds,
#      and a second one 120 s later in case the first fails), so the node heals even if nothing else
#      runs. A trap restores at once if anything fails before the cut is complete;
#   3. drops all traffic to and from the node except loopback, IPv4 and IPv6, in the raw table (before
#      conntrack and kube-proxy, for local and forwarded pod traffic alike), so peers see silence,
#      not resets;
#   4. stops the kubelet, so Kubernetes marks the node NotReady after its usual grace period;
#   5. SIGKILLs the targets' containers through cgroup.kill. Their pod sandboxes stay, so a restarted
#      container keeps its pod and IP.
# The restore deletes the rules and starts the kubelet, which restarts the killed containers in the
# same pods, on the same data, as after a reboot.
#
# Every step is logged as a JSON line to /var/log/bench-fault.log on the node; `status` prints the end
# of it. Exit codes: 2 usage, 3 preflight failed (nothing was changed).
set -euo pipefail

TAG=bench-fault
HOST_DIR=/run/$TAG # tmpfs on the host: the copy of this script the systemd units run
LOG=/var/log/$TAG.log
SELF="$HOST_DIR/node-outage.sh"
BACKUP_DELAY=120

now() { date -u +%Y-%m-%dT%H:%M:%S.%NZ; }
die() { echo "node-outage: $*" >&2; exit "${2:-1}"; }
usage() { sed -n '4,13p' "$0" >&2; exit 2; }

# ------------------------------------------------------------------------------------------------
# In the pod: copy this script to the host and run the host part there.

if [ "${BENCH_FAULT_HOST:-}" != 1 ]; then
  cmd="${1:-}"
  [ -n "$cmd" ] || usage
  shift
  command -v nsenter >/dev/null || die "nsenter is missing in this image" 3
  [ -r /proc/1/ns/mnt ] || die "no access to the host's namespaces (needs hostPID and privileged)" 3
  nsenter -t 1 -m -- sh -c "mkdir -p '$HOST_DIR' && cat >'$SELF.tmp' && mv '$SELF.tmp' '$SELF' && chmod 0755 '$SELF'" <"$0"
  onhost() { nsenter -t 1 -m -u -i -n -p -- env BENCH_FAULT_HOST=1 AT="${AT:-}" /bin/bash "$SELF" "$@"; }
  case "$cmd" in
    check) onhost host-check "$@" ;;
    cut)
      [ "$#" -ge 2 ] || usage
      [[ "$1" =~ ^[0-9]+$ ]] && [ "$1" -gt 0 ] || die "restore-after must be a positive number of seconds" 2
      onhost host-schedule "$@"
      ;;
    restore) onhost host-restore manual ;;
    status) onhost host-status ;;
    *) usage ;;
  esac
  exit
fi

# ------------------------------------------------------------------------------------------------
# On the host

log() { # log <event> [json fields without braces]
  local line
  line="{\"t\":\"$(now)\",\"node\":\"$(uname -n)\",\"event\":\"$1\"${2:+,$2}}"
  echo "$line" >>"$LOG"
  echo "$line"
}

have() { command -v "$1" >/dev/null 2>&1; }
is_cid() { local c="${1#*://}"; [[ "$c" =~ ^[0-9a-f]{12,64}$ ]]; }
crictl_() { crictl --runtime-endpoint unix:///run/containerd/containerd.sock "$@"; }

# rule <iptables|ip6tables> <-I|-C|-D> <chain>: the DROP rule of the cut in the raw table
rule() {
  local ipt="$1" op="$2" chain="$3" dir=-i
  [ "$chain" = OUTPUT ] && dir=-o
  if [ "$op" = -I ]; then
    "$ipt" -w -t raw -I "$chain" 1 ! "$dir" lo -m comment --comment "$TAG" -j DROP
  else
    "$ipt" -w -t raw "$op" "$chain" ! "$dir" lo -m comment --comment "$TAG" -j DROP
  fi
}
ip_tools() { # the iptables flavours that work on this node
  local t
  for t in iptables ip6tables; do
    if have "$t" && "$t" -w -t raw -S PREROUTING >/dev/null 2>&1; then echo "$t"; fi
  done
}

# targets_cgroups <target>...: the cgroup directories of the targets' running containers
targets_cgroups() {
  local t c
  for t in "$@"; do
    if is_cid "$t"; then
      c="${t#*://}"
      find /sys/fs/cgroup -mindepth 2 -maxdepth 7 -type d -name "*${c}*" -print -quit 2>/dev/null || true
    else
      for c in $(crictl_ ps -q --state running --label "io.kubernetes.pod.namespace=$t"); do
        find /sys/fs/cgroup -mindepth 2 -maxdepth 7 -type d -name "*${c}*" -print -quit 2>/dev/null || true
      done
    fi
  done | sort -u
}

host_check() { # host_check <target>...: exit 3 with a reason if the cut can't work here
  local missing=() t needs_crictl=0
  for t in iptables systemctl systemd-run find; do have "$t" || missing+=("$t"); done
  for t in "$@"; do is_cid "$t" || needs_crictl=1; done
  [ "$needs_crictl" = 0 ] || have crictl || missing+=("crictl (or pass container IDs instead of namespaces)")
  [ "${#missing[@]}" -eq 0 ] || die "missing on the node: ${missing[*]}" 3
  [ "$(stat -fc %T /sys/fs/cgroup)" = cgroup2fs ] || die "/sys/fs/cgroup is not cgroup v2" 3
  [ -n "$(find /sys/fs/cgroup -mindepth 2 -maxdepth 2 -name cgroup.kill -print -quit)" ] ||
    die "the kernel has no cgroup.kill (needs >= 5.14)" 3
  systemctl cat kubelet >/dev/null 2>&1 || die "no kubelet unit" 3
  [[ " $(ip_tools | tr '\n' ' ') " == *" iptables "* ]] || die "iptables can't use the raw table" 3
  if [ "$#" -gt 0 ]; then
    local cgs
    cgs="$(targets_cgroups "$@")"
    [ -n "$cgs" ] || die "no running container found for: $*" 3
    echo "{\"check\":\"ok\",\"node\":\"$(uname -n)\",\"ip_tools\":\"$(ip_tools | paste -sd, -)\",\"crictl\":$(have crictl && echo true || echo false),\"containers\":$(echo "$cgs" | wc -l)}"
  else
    echo "{\"check\":\"ok\",\"node\":\"$(uname -n)\",\"ip_tools\":\"$(ip_tools | paste -sd, -)\",\"crictl\":$(have crictl && echo true || echo false)}"
  fi
}

host_restore() { # host_restore <why>: lift the cut (idempotent)
  local why="${1:-manual}" ipt chain
  for ipt in $(ip_tools); do
    for chain in PREROUTING OUTPUT; do
      while rule "$ipt" -C "$chain" 2>/dev/null; do rule "$ipt" -D "$chain"; done
    done
  done
  systemctl start kubelet
  # The timers that haven't fired yet are no longer needed. A unit doesn't stop its own timer here: it
  # has fired already, and stopping the service would stop this script.
  case "$why" in
    timer) systemctl stop "$TAG-restore2.timer" 2>/dev/null || true ;;
    backup-timer) ;;
    *) systemctl stop "$TAG-restore.timer" "$TAG-restore2.timer" 2>/dev/null || true ;;
  esac
  log restored "\"why\":\"$why\",\"kubelet\":\"$(systemctl is-active kubelet || true)\""
}

host_status() {
  local ipt chain n=0
  for ipt in $(ip_tools); do
    for chain in PREROUTING OUTPUT; do
      if rule "$ipt" -C "$chain" 2>/dev/null; then n=$((n + 1)); fi
    done
  done
  echo "{\"node\":\"$(uname -n)\",\"cut_rules\":$n,\"kubelet\":\"$(systemctl is-active kubelet || true)\",\"cut_unit\":\"$(systemctl is-active "$TAG-cut" 2>/dev/null || true)\"}"
  systemctl list-timers "$TAG-*" --all --no-legend 2>/dev/null || true
  tail -n 20 "$LOG" 2>/dev/null || true
}

host_schedule() { # host_schedule <restore-after> <target>...: preflight, then start the cut service
  host_check "${@:2}" >/dev/null
  if [ "$(systemctl is-active "$TAG-cut" 2>/dev/null || true)" = active ]; then die "a cut is already scheduled or running" 3; fi
  systemctl reset-failed "$TAG-cut" "$TAG-restore" "$TAG-restore2" 2>/dev/null || true
  systemd-run --unit="$TAG-cut" --collect --quiet --setenv=BENCH_FAULT_HOST=1 --setenv=AT="${AT:-}" \
    /bin/bash "$SELF" host-cut "$@"
  log scheduled "\"at\":\"${AT:-now}\",\"restore_after_s\":$1,\"targets\":\"${*:2}\""
}

CUT_COMPLETE=0 # global: the EXIT trap of host_cut reads it after the function has returned

host_cut() { # host_cut <restore-after> <target>...: the cut itself, in systemd unit bench-fault-cut
  local after="$1" ipt chain cg killed=0
  shift
  if [ -n "${AT:-}" ]; then
    local wait
    wait="$(awk -v t="$AT" -v n="$(date +%s.%N)" 'BEGIN { d = t - n; printf "%.3f", (d > 0 ? d : 0) }')"
    [ "$wait" = 0.000 ] && log late "\"at\":\"$AT\""
    sleep "$wait"
  fi

  # 2. the return first, so the node heals even if this script dies
  systemctl stop "$TAG-restore.timer" "$TAG-restore2.timer" 2>/dev/null || true
  systemctl reset-failed "$TAG-restore" "$TAG-restore2" "$TAG-restore.timer" "$TAG-restore2.timer" 2>/dev/null || true
  systemd-run --unit="$TAG-restore" --collect --quiet --on-active="${after}s" --timer-property=AccuracySec=100ms \
    --setenv=BENCH_FAULT_HOST=1 /bin/bash "$SELF" host-restore timer
  systemd-run --unit="$TAG-restore2" --collect --quiet --on-active="$((after + BACKUP_DELAY))s" --timer-property=AccuracySec=1s \
    --setenv=BENCH_FAULT_HOST=1 /bin/bash "$SELF" host-restore backup-timer
  trap '[ "$CUT_COMPLETE" = 1 ] || { log failed "\"step\":\"cut\""; host_restore cut-failed; }' EXIT

  # 3. silence
  local t_cut
  for ipt in $(ip_tools); do
    for chain in PREROUTING OUTPUT; do rule "$ipt" -I "$chain"; done
  done
  t_cut="$(now)"

  # 4. the kubelet (stopping it leaves the pods running)
  systemctl stop kubelet

  # 5. the system's containers, all of each at once
  local cgs
  cgs="$(targets_cgroups "$@")"
  for cg in $cgs; do
    if [ -e "$cg/cgroup.kill" ]; then echo 1 >"$cg/cgroup.kill" && killed=$((killed + 1)); fi
  done
  CUT_COMPLETE=1
  log cut "\"t_cut\":\"$t_cut\",\"at\":\"${AT:-now}\",\"restore_after_s\":$after,\"targets\":\"$*\",\"containers_killed\":$killed,\"kubelet\":\"$(systemctl is-active kubelet || true)\""
}

cmd="${1:-}"
shift || true
case "$cmd" in
  host-check) host_check "$@" ;;
  host-schedule) host_schedule "$@" ;;
  host-cut) host_cut "$@" ;;
  host-restore) host_restore "${1:-manual}" ;;
  host-status) host_status ;;
  *) die "unknown host command $cmd" 2 ;;
esac
