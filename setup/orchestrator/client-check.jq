# client-check.jq: the load generator check of WORKLOAD.md §3.1, used by orchestrate.sh (client_load). A tool that
# re-checks stored runs can include this file too, so a run is judged the same way by both.
#
# A load generator short of CPU measures itself, not the system. But once a system falls behind, the synchronous
# client holds every unanswered request open and retries it on a new connection, so it can saturate as a consequence.
# Only the time before the system fell behind therefore counts.

# series: from {header: [column names], rows: [[values]], phases: <report.json .phases>} (a merged intervals.csv and
# the merged report's phases), one entry per second of the run's phases: {s, ok, lag, offered}. A second without a row
# completed nothing (ok 0). offered is the phase's total offered rate (null outside the phases).
def iso_s: sub("\\.[0-9]+Z$"; "Z") | fromdateiso8601;
def series:
  (.header | index("unix_s")) as $is | (.header | index("ok")) as $io | (.header | index("send_lag_max_ms")) as $il
  | (.phases | map({a: (.start | iso_s), b: (.end | iso_s), r: .offered_rate})) as $ph
  | (.rows | map({key: (.[$is] | tostring), value: {ok: (.[$io] | tonumber), lag: ((.[$il] // "0") | tonumber? // 0)}})
     | from_entries) as $m
  | if ($ph | length) == 0 then []
    else [range($ph | map(.a) | min; $ph | map(.b) | max) as $s
          | {s: $s, ok: ($m[$s | tostring].ok // 0), lag: ($m[$s | tostring].lag // 0),
             offered: (first($ph[] | select(.a <= $s and $s < .b) | .r) // null)}]
    end;

# first_run(f; $n): the first second of the first $n seconds in a row for which f holds; null if none.
def first_run(f; $n):
  . as $x | first(range(0; ($x | length) - $n + 1) as $i | select([$x[$i:$i + $n][] | f] | all) | $x[$i].s) // null;

# behind_at($share; $n; $skip): the second the system fell behind, the first of $n seconds in a row in which it
# completed fewer than $share of the offered rate, not counting the run's first $skip seconds (completions trail the
# first sends by the latency). Input: series.
def behind_at($share; $n; $skip):
  (.[0].s // 0) as $t0
  | first_run(.s >= $t0 + $skip and .offered != null and .offered > 0 and .ok < $share * .offered; $n);

# lag_onset($lag; $n): the first of $n seconds in a row whose largest send lag exceeded $lag ms. Input: series.
def lag_onset($lag; $n): first_run(.lag > $lag; $n);

# verdict: from {cpu_all, cpu_before, cores, send_lag: [<report.json phases' send_lag>], behind_at, lag_onset} and
# the limits $share (of the node's cores) and $lag (ms):
#   saturated_anytime  the rule over the whole run: CPU above $share of the node or a p99 send lag above $lag;
#   saturated          if the system never fell behind, the same; if it did, only the time before counts: CPU above
#                      $share of the node in a 1-min average up to that second, or a send lag above $lag in each of
#                      5 seconds in a row starting at or before it. If no CPU reading exists before that second (the
#                      system fell behind in the run's first seconds), before_behind.cpu_measured is false and the
#                      send lag alone decides.
def r2: . * 100 | round / 100;
def iso(s): if s == null then null else (s | todate) end;
def verdict($share; $lag):
  . as $in
  | (.cpu_all | tonumber? // null) as $c | (.cpu_before | tonumber? // null) as $cb | (.cores | tonumber? // null) as $n
  | [.send_lag[]? // empty] as $l
  | {cpu_max_cores: (if $c then ($c | r2) else null end), node_cores: $n,
     cpu_share: (if $c and $n then ($c / $n | r2) else null end),
     send_lag_p99_ms: (if ($l | length) > 0 then ([$l[].p99_ms] | max) else null end),
     send_lag_max_ms: (if ($l | length) > 0 then ([$l[].max_ms] | max) else null end)}
  | .saturated_anytime = (if .cpu_share == null and .send_lag_p99_ms == null then null
                          else ((.cpu_share // 0) > $share or (.send_lag_p99_ms // 0) > $lag) end)
  | .behind_at = iso($in.behind_at)
  | if $in.behind_at == null then .before_behind = null | .saturated = .saturated_anytime
    else .before_behind = {cpu_max_cores: (if $cb then ($cb | r2) else null end),
                           cpu_share: (if $cb and $n then ($cb / $n | r2) else null end),
                           cpu_measured: ($cb != null),
                           lag_onset: iso($in.lag_onset)}
         | .saturated = ((.before_behind.cpu_share // 0) > $share
                         or ($in.lag_onset != null and $in.lag_onset <= $in.behind_at))
    end
  | .rule = "before the system fell behind";
