# Result files of 2026-12-10

`RESULTS.md` (as of 2026-12-10, plus the A1 row "Temporal-avoiding-overload" of 2026-12-11) and the results page were generated from the files in this folder. Every run that either of them shows or cites is here, with the files the generators read.

## Layout

The layout is the one the orchestrator writes (`setup/orchestrator/orchestrate.sh`):

```
<stack>/<profile>/<mode>/<batch>/<workload>/<run>/
```

- **Stack:** `restate`, `dbos`, `temporal` (Temporal on 3 nodes) or `temporal-6n` (on 6 nodes).
- **Profile and mode:** always `ebs`; mode `standard`, except one `investigation` batch (below).
- **Batch:** `<YYYYMMDD>-<name>`.
- **Run:**
  - `max`: the max search.
  - `low`, `high`: the low and high points.
  - `s2`, `s3`, `s4`, `f1a`, `f1b`, `f2a`, `f2b`: the stability and failover tests.

There are 21 batches with 123 runs in all.

## Workload IDs

Directory names and the runs' `workload` fields use the IDs of `WORKLOAD.md` §1: `w1a/` … `w4/` and `a1/`. Every `batch.json` and `run.json` says so with `"workload_naming": 2`. So `w4/` holds W4, on which S2, F1 and F2 run, and `w1b/s3` holds S3 on timed W1b.

## Batches

| Batch | Stacks | What it holds |
|---|---|---|
| `20261209-full` | restate, temporal, temporal-6n | max search, low and high point of W1a–W4 (Restate's W2b is in `20261209-w2b`); A1's max search and high point |
| `20261208-w1w4` | dbos | the same for DBOS, W2b included (DBOS Transact 5.7.0) |
| `20261209-w2b` | restate | Restate's W2b: max search, low and high point |
| `20261209-w4low` | all four | A1's low point (`a1/low`) |
| `20261209-sf` | all four | F1a, F1b, F2a, F2b on W4 (`w4/`); S2 for DBOS and both Temporal layouts |
| `20261209-s2` | restate | Restate's S2 on W4 |
| `20261209-s3a` | restate, temporal, temporal-6n | S3 on timed W1b (`w1b/s3`) |
| `20261209-s3a-r1` | dbos | DBOS's S3 on timed W1b (`w1b/s3`) |
| `20261210-s4` | restate, temporal | S4 at 130% on timed W1b (`w1b/s4`) |
| `20261211-a1up` (mode `investigation`) | temporal | A1's max search with 10-minute steps upward from a freshly reset system (`a1/max`): the row "A1: Temporal-avoiding-overload" in `RESULTS.md` |

## Files

| File | What it holds |
|---|---|
| `<batch>/batch.json` | the batch's stack, profile, workloads, points and harness image |
| `<batch>/failed-runs.txt` | runs the orchestrator couldn't finish (empty here) |
| `run.json` | the run's manifest: images by digest, app environment, nodes, the system's configuration as deployed, load-generator arguments, rates, durations and shares of the max |
| `max/max.json` | the max search: the p99 limit, every step in the order it ran (rate, length, latency, pass or fail) and the max |
| `max/<step>/evaluation.json` | each search step's evaluation |
| `max/<step>/merged/report.json`, `intervals.csv`, `attempts.csv` | for the 15 DBOS steps whose load generator saturated at some point, and for every step of `20261211-a1up`: the step's per-phase summary, its throughput, latency and send lag per second, and its failed attempts per second by cause (only where an attempt failed), merged over the load generators. They show when the system fell behind and when the load generator first had trouble |
| `<low\|high>/main/evaluation.json` | the point's throughput, latency percentiles, errors, and pass or fail |
| `<low\|high>/verify/i<n>/verify.json` | A1 only: the check of the actors' counters against the acknowledged updates (in `20261211-a1up`, after the search: `max/verify/`) |
| `<test>/main/merged/report.json`, `merged/intervals.csv` | the test's latency and throughput, overall and per interval, merged over the load generators |
| `<test>/main/merged/attempts.csv` or `main/i<n>/attempts.csv` | failed attempts per second, by cause |
| `<test>/main/completion.csv`, `completion.json` | accepted, completed and backlog per second, and the recovery times (t_clear, t_drain, t_keepup, t_accept) |
| `<test>/main/outcomes.csv`, `outcomes.json` | per scheduled second and per phase: failed, not accepted, not completed, slower than 5 and 10 min, completion and execution time percentiles |
| `<test>/main/steps-after-backlog.json` | steps executed against steps expected, which gives the re-executed steps |
| `<test>/main/evaluation.json` | the test's evaluation, including the load-generator check (`WORKLOAD.md` §3.1) |
| `loadgen-check.json`, next to an `evaluation.json` | the load-generator check computed after the run by `setup/orchestrator/lgcheck.sh`, with the orchestrator's own rule (`WORKLOAD.md` §3.1, which counts only the time before the system fell behind) and the load generator pods' CPU from Prometheus; where present, it replaces the check in `evaluation.json`. `before_behind.cpu_measured` is false where the system fell behind before the first 1-min CPU reading, so the send lag alone decided |
| `<test>/faults.json` | the faults of F1 and F2 and the join of S4, with times and nodes |
| `steps/<stack>-ebs-<test>.json` | the steps the app pods executed per second during each S3, S4, F1 and F2 run, read from Prometheus (`report-generator/scripts/stepseries.py`; the query is in each file). Summed over a run, each series is within 1% of the run's own step counter. |

## The investigation batch `20261211-a1up`

Temporal on 3 nodes, A1 only, the same setup as `20261209-full` (images, configuration, load generator) except the order of the max search:
- one reset and preload, then the reference step at 10 actor updates/s, which sets the p99 limit as in every search (1 s here);
- then steps of 30 s warmup and 10 minutes measured, from 2,025 actor updates/s upward by ×1.1, with the same settle between steps as the standard search, until the first step that failed; nothing ran after it. 2,025, 2,228 and 2,451 held; 2,696 failed;
- no 60-second ramp, confirmation, bisection or extension, so no step ran after an overloaded one. The standard search (`WORKLOAD.md` §3.3) holds its 10-minute steps after a 60-second step that overloaded the system.

`run.json` records the search under `search` (`"order": "up"`), and `max.json` has `"search_order": "up"`. The orchestrator in `setup/orchestrator/` runs only the standard search; this run's harness image (`harness_image` in `run.json`) is the standard one with that search order added.

## Rebuilding the page from these files

From the repository's root:

```sh
python3 -I report-generator/scripts/extract.py results/2026-12-10 data.json --steps results/2026-12-10/steps \
  --profiles ebs --systems restate,dbos,temporal,temporal-6n
python3 -I report-generator/scripts/build.py data.json report.html
```

This gives the page's data set: every chart and table. The page's written notes aren't part of this folder. `extract.py` reads only standard-mode batches, so `20261211-a1up` isn't on the page.

## Checking the load generator again

`setup/orchestrator/lgcheck.sh --dry-run <step dir>` applies the check of `WORKLOAD.md` §3.1 to a step that has `merged/` files, for example `results/2026-12-10/dbos/ebs/standard/20261208-w1w4/w2b/max/b3-434`. Without the run's Prometheus it can't read the CPU, but it gives the second the system fell behind and the first second of send lag over 100 ms, as in that step's `loadgen-check.json`. `attempts.csv` adds when the first attempts timed out (after 60 s) and when local ports ran out.

## What is left out

- **Per-request logs and HDR histogram logs** (`requests.csv.gz`, `*.hlog`). They are large, and neither generator reads them. The orchestrator derived `outcomes.*` and `completion.*` from them.
- **Per-instance load-generator files** that the generators don't read: intervals, summaries, logs and A1's ack files. `merged/` combines the instances.
- **Server, app and fault-agent logs.**

## Edited values

Two account-specific values in `run.json` and `batch.json` are replaced with placeholders:
- the container registry of the harness and app images, now `<registry>/` (the digests are unchanged);
- the Restate snapshot bucket in Restate's configuration, now `<snapshot-bucket>`.

The batches of 2026-12-08 and 2026-12-09 were written with earlier workload IDs. Their directory names, their `workload`, `workloads` and `async_workload` fields, run IDs (`run_id`) and load generator Job names (`loadgen_job`) are renamed to the IDs of `WORKLOAD.md` §1, and their `batch.json` and `run.json` files gained `"workload_naming": 2`. Batch names are unchanged.

Nothing else in the files was changed.
