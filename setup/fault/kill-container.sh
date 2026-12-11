#!/usr/bin/env bash
# F1 fault (WORKLOAD.md §11): SIGKILL every process of one container at once, with no graceful
# shutdown, so both Node.js processes of an app pod die together. Kubernetes then restarts the
# container in the same pod, as its restart policy says; the pod keeps its name.
#
# Runs in the fault agent pod (fault-agent.yaml: privileged, host PID namespace) on the container's
# node. It finds the container's cgroup in the host's cgroup tree and kills it through cgroup.kill
# (kernel >= 5.14), which SIGKILLs every process in it in one step; without cgroup.kill it SIGKILLs
# each process listed in cgroup.procs.
#
# Usage: kill-container.sh <container id>   (as in the pod status: containerd://<id>, or the bare id)
# Prints one JSON record: node, container, cgroup, the PIDs killed (host PID namespace), the method,
# the time of the kill (UTC) and how many processes were left after 5 s (0 when it worked).
set -euo pipefail

cid="${1:?usage: kill-container.sh <container id>}"
cid="${cid#*://}"
[[ "$cid" =~ ^[0-9a-f]{12,64}$ ]] || { echo "kill-container: not a container id: $cid" >&2; exit 2; }

host() { nsenter -t 1 -m -- "$@"; } # the host's mount namespace: its /sys/fs/cgroup
now() { date -u +%Y-%m-%dT%H:%M:%S.%NZ; }

# systemd cgroup driver: .../cri-containerd-<id>.scope; cgroupfs driver: .../<id>
cg="$(host find /sys/fs/cgroup -mindepth 2 -maxdepth 7 -type d -name "*${cid}*" -print -quit 2>/dev/null || true)"
[ -n "$cg" ] || { echo "kill-container: no cgroup for container $cid on $(uname -n)" >&2; exit 3; }
mapfile -t pids < <(host cat "$cg/cgroup.procs" 2>/dev/null || true)
[ "${#pids[@]}" -gt 0 ] || { echo "kill-container: container $cid has no processes (exited?)" >&2; exit 4; }

t="$(now)"
if host test -e "$cg/cgroup.kill"; then
  host sh -c "echo 1 >'$cg/cgroup.kill'"
  method=cgroup.kill
else
  kill -KILL "${pids[@]}" 2>/dev/null || true
  method=sigkill
fi

left=0
for _ in $(seq 50); do
  left="$({ host cat "$cg/cgroup.procs" 2>/dev/null || true; } | wc -l)" # 0 once the cgroup is gone
  [ "$left" -eq 0 ] && break
  sleep 0.1
done

printf '{"action":"kill-container","node":"%s","container_id":"%s","cgroup":"%s","pids":[%s],"method":"%s","t":"%s","left":%d}\n' \
  "$(uname -n)" "$cid" "$cg" "$(IFS=,; echo "${pids[*]}")" "$method" "$t" "$left"
[ "$left" -eq 0 ]
