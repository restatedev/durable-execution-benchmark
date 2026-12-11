#!/usr/bin/env bash
# client_check_test.sh: checks client-check.jq (the load generator check, WORKLOAD.md §3.1) on synthetic runs.
# Needs bash and jq. Run: bash setup/orchestrator/client_check_test.sh
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
fails=0
T0=1796000000

# run <seconds> <offered/s> <ok at second i (jq, from $i)> <send lag at second i (jq)> <cpu_all> <cpu_before>:
# the verdict for a synthetic 1-phase run of 8-core load generators.
run() {
  jq -n -L "$HERE" --argjson t0 "$T0" --argjson len "$1" --argjson rate "$2" --arg cpu "$5" --arg cpub "$6" "
    include \"client-check\";
    {header: [\"unix_s\",\"phase\",\"ok\",\"failed\",\"dropped\",\"p50_ms\",\"p99_ms\",\"max_ms\",\"send_lag_max_ms\"],
     rows: [range(0; \$len) as \$i | [(\$t0 + \$i | tostring), \"measure\", (($3) | tostring), \"0\", \"0\", \"1\", \"1\", \"1\", (($4) | tostring)]],
     phases: [{start: (\$t0 | todate | sub(\"Z\$\"; \".5Z\")), end: (\$t0 + \$len | todate | sub(\"Z\$\"; \".5Z\")), offered_rate: \$rate,
               send_lag: {p99_ms: ([range(0; \$len) as \$i | ($4)] | sort | .[(length * 0.99 | floor)]), max_ms: 1}}]}
    | series as \$s
    | {cpu_all: \$cpu, cpu_before: \$cpub, cores: \"8\", send_lag: [{p99_ms: ([\$s[].lag] | sort | .[(length * 0.99 | floor)]), max_ms: ([\$s[].lag] | max)}],
       behind_at: (\$s | behind_at(0.8; 5; 10)), lag_onset: (\$s | lag_onset(100; 5))}
    | verdict(0.8; 100) | .behind_at |= (if . then (fromdateiso8601 - \$t0) else . end)
      | .before_behind.lag_onset |= (if . then (fromdateiso8601 - \$t0) else . end)"
}
check() { # check <name> <jq condition on the verdict> <verdict json>
  if echo "$3" | jq -e "$2" >/dev/null; then echo "ok   $1"; else echo "FAIL $1: $3"; fails=$((fails + 1)); fi
}

v="$(run 300 1000 '1000' '1' 0.5 '')"
check "keeps up, client fine: not saturated" '.saturated == false and .behind_at == null' "$v"
v="$(run 300 1000 '1000' 'if $i >= 100 then 500 else 1 end' 0.5 '')"
check "keeps up, client late: saturated (whole-run rule)" '.saturated == true and .behind_at == null' "$v"
v="$(run 300 1000 '1000' '1' 7.5 '')"
check "keeps up, client CPU high: saturated" '.saturated == true' "$v"
v="$(run 300 1000 'if $i >= 100 then 10 else 1000 end' 'if $i >= 200 then 5000 else 1 end' 7.9 0.4)"
check "falls behind at 100 s, client late from 200 s: not saturated" '.saturated == false and .saturated_anytime == true and .behind_at == 100 and .before_behind.lag_onset == 200' "$v"
v="$(run 300 1000 'if $i >= 100 then 10 else 1000 end' 'if $i >= 60 then 5000 else 1 end' 7.9 0.4)"
check "client late from 60 s, falls behind at 100 s: saturated" '.saturated == true and .behind_at == 100' "$v"
v="$(run 300 1000 'if $i >= 100 then 10 else 1000 end' 'if $i >= 100 then 5000 else 1 end' 7.9 0.4)"
check "client late in the same second it falls behind: saturated" '.saturated == true' "$v"
v="$(run 300 1000 'if $i >= 100 then 10 else 1000 end' '1' 7.9 7.0)"
check "client CPU high before it falls behind: saturated" '.saturated == true and .before_behind.cpu_share == 0.88 and .before_behind.cpu_measured == true' "$v"
v="$(run 300 1000 'if $i < 8 then 0 else 1000 end' '1' 0.5 '')"
check "slow first seconds are not falling behind" '.behind_at == null' "$v"
v="$(run 300 1000 'if $i == 50 or $i == 52 or $i == 54 then 10 else 1000 end' 'if $i == 70 then 300 else 1 end' 0.5 '')"
check "short dips and one lag spike: neither behind nor saturated" '.behind_at == null and .saturated == false' "$v"
v="$(run 300 1000 'if $i >= 100 then 10 else 1000 end' 'if $i >= 200 then 5000 else 1 end' 7.9 '')"
check "falls behind before CPU data exists: the send lag decides" '.saturated == false and .before_behind.cpu_share == null and .before_behind.cpu_measured == false' "$v"
v="$(run 300 1000 'if $i >= 12 then 10 else 1000 end' 'if $i >= 12 then 5000 else 1 end' 7.9 '')"
check "falls behind before CPU data exists, client late at once: saturated" '.saturated == true and .before_behind.cpu_measured == false' "$v"

[ "$fails" -eq 0 ] && echo "all passed" || { echo "$fails failed"; exit 1; }
