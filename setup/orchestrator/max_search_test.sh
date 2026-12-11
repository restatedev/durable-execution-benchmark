#!/usr/bin/env bash
# max_search_test.sh: checks orchestrate.sh's max search (WORKLOAD.md §3.3) without a cluster.
# The search's functions are taken from orchestrate.sh as they are; step() is replaced by a simulated system that
# passes a step at or below one capacity for 60 s steps and another for held (10 min) steps, and the max.json the
# search writes is checked. Needs bash, jq and awk. Run: bash setup/orchestrator/max_search_test.sh
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
O="$HERE/orchestrate.sh"
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT

# orchestrate.sh's search settings and functions, unchanged
eval "$(sed -n '/^# Load points/,/^JOB_TIMEOUT=/p' "$O")"
eval "$(grep '^WORKLOAD_NAMING=' "$O")"
for f in max_start search_step within_ceiling batch_naming batch_dir search_limit rejudge max_run; do
  eval "$(sed -n "/^$f() {/,/^}/p" "$O")"
done

# the cluster, replaced
WORK="$T/work"
STACK=s PROFILE=p MODE=m PREFIX=s/p/m/b RESULTS_BUCKET=b
log() { :; }
prepare() { :; }
settle() { :; }
settle_info() { cat; }
a1_verify() { :; }
run_manifest() { echo "$3"; }
put_json() { mkdir -p "$T/out/$(dirname "$1")"; cat >"$T/out/$1"; }
aws() { return 1; } # no low point in this batch: rejudge does nothing

# step <w> <run> <name> <rate> <warmup> <duration> <drain> <entities>: passes at or below CAP_60 (60 s steps) or
# CAP_HELD (longer steps); a failing step's p99 is 5 s up to 1.5 × that capacity (inside the extension's
# ceiling), 20 s above it. The reference step (10/s) has p50 5 ms, so the search's limit is the 1 s floor.
step() {
  local rate="$4" d="${6%s}" cap p50=5 p99=200 pass=true
  cap="$([ "$d" -gt "$RAMP_S" ] && echo "$CAP_HELD" || echo "$CAP_60")"
  if [ "$rate" -gt "$cap" ]; then
    pass=false
    p99="$(awk -v r="$rate" -v c="$cap" 'BEGIN { print (r <= 1.5 * c) ? 5000 : 20000 }')"
  fi
  jq -n --argjson r "$rate" --argjson d "$d" --argjson p "$pass" --argjson p50 "$p50" --argjson p99 "$p99" \
    '{offered_rate: $r, throughput: $r, scheduled: ($r * $d), ok: ($r * $d), failed: 0, dropped: 0, unfinished: 0,
      p50_ms_max: $p50, p99_ms_max: $p99, latency: {p50_ms: $p50, p99_ms: $p99}, pass: $p}'
}

fails=0
check() { # check <case> <jq expression that must be true on max.json>
  if jq -e "$2" "$T/out/w1a/max/max.json" >/dev/null; then echo "ok   $1: $2"; else echo "FAIL $1: $2"; fails=$((fails + 1)); fi
}
search() { # search <case> <start> <60 s capacity> <held capacity>
  rm -rf "$T/out" "$WORK"
  mkdir -p "$WORK"
  MAX_START="$2" CAP_60="$3" CAP_HELD="$4"
  max_run w1a >/dev/null
}

# 1. The 60 s max doesn't hold: the confirmation steps down, then held bisection
search "60 s max doesn't hold" 500 4000 3500
check 1 '.step_up_max_rate == 3798 and .max_rate == 3482 and .hold_s == 600'
check 1 '.held_failed_rates == [3798, 3640] and .held_passed_rates == [2532, 3165, 3482]'
check 1 '[.steps[] | select(.phase == "up") | .measured_s] | all(. == 60)'
check 1 '[.steps[] | select(.phase == "confirm" or .phase == "bisect") | .measured_s] | all(. == 600)'
check 1 '[.steps[] | select(.phase == "extend")] | length > 0 and all(.measured_s == 60)'
check 1 '.max_rate_by_p99_limit_ms["1000"] == 3482'
check 1 '.passed_rates | index(3798) != null' # the 60 s pass at 3798 stays recorded next to its held failure

# 2. The 60 s max holds: held bisection above it, up to the ramp's first failing rate
search "60 s max holds" 500 4000 5000
check 2 '.step_up_max_rate == 3798 and .max_rate == 4986 and .first_failing_rate == 5223'
check 2 '.held_passed_rates == [3798, 4748, 4986] and .held_failed_rates == [5223]'

# 3. The first step fails: 60 s steps down, then the confirmation and bisection
search "first step fails" 500 300 200
check 3 '.step_up_max_rate == 222 and .max_rate == 195'
check 3 '[.steps[] | select(.phase == "down") | .rate] == [333, 222]'

# 4. Nothing holds for 10 min: no max
search "nothing holds" 500 300 5
check 4 '.max_rate == 0 and (.held_passed_rates | length) == 0'

# 5. The limit for low and high points: the search's limit, not the 1 s floor
aws() { echo '{"max_rate": 176, "p99_limit_ms": 5200}'; }
[ "$(search_limit w1b)" = 5200 ] && echo "ok   5: search_limit reads the search's limit" || { echo "FAIL 5: search_limit"; fails=$((fails + 1)); }
aws() { return 1; }
[ "$(search_limit w1b)" = 1000 ] && echo "ok   5: search_limit falls back to the floor without a search" || { echo "FAIL 5: floor"; fails=$((fails + 1)); }
# a low point judged before its search (p99 1.5 s against the 1 s floor) is judged again with the search's 5.2 s
aws() { echo '{"ok": 30000, "scheduled": 30000, "failed": 0, "dropped": 0, "unfinished": 0, "p99_ms_max": 1500, "pass": false}'; }
rm -rf "$T/out"
P99_LIMIT_MS=5200 rejudge w1b/low/main
if jq -e '.pass == true and .p99_limit_ms == 5200' "$T/out/w1b/low/main/evaluation.json" >/dev/null; then echo "ok   5: rejudge with the search's limit"; else echo "FAIL 5: rejudge"; fails=$((fails + 1)); fi
P99_LIMIT_MS=1000 rejudge w1b/low/main
if jq -e '.pass == false and .p99_limit_ms == 1000' "$T/out/w1b/low/main/evaluation.json" >/dev/null; then echo "ok   5: a point over the limit stays failed"; else echo "FAIL 5: rejudge fail"; fails=$((fails + 1)); fi

# 6. batch_dir: a batch with naming 1 (no workload_naming in batch.json) keeps its directory names; this batch, the current IDs
aws() { [ "$4" = "s3://b/s/p/m/old/batch.json" ] && echo '{"system": "s"}' || echo '{"workload_naming": 2}'; }
got="$(for w in w1a w1b w2a w2b w3a w3b w4 a1; do batch_dir s/p/m/old "$w"; done | paste -sd' ')"
[ "$got" = "w1 w2 w1b w2b w3a w3c w3b w4" ] && echo "ok   6: a naming-1 batch maps to its directory names" || { echo "FAIL 6: naming-1 batch: $got"; fails=$((fails + 1)); }
[ "$(batch_dir s/p/m/new w4)" = w4 ] && [ "$(batch_dir "$PREFIX" w3b)" = w3b ] && echo "ok   6: current batches keep the IDs" || { echo "FAIL 6: current"; fails=$((fails + 1)); }

[ "$fails" = 0 ] && echo "all passed" || { echo "$fails failed"; exit 1; }
