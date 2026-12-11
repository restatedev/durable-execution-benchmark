# Durable execution benchmark: results

Report of 2026-12-10. Results of Restate, Temporal and DBOS on the benchmark defined in `WORKLOAD.md` (workloads, load points, tests) and `SETUP.md` (infrastructure, storage profiles, parity rules). All times are UTC.

**Storage profile: `ebs` only.** Every number in this report comes from runs on the `ebs` profile: c8g.4xlarge server nodes with one gp3 volume per stateful pod (`SETUP.md` §3). The `local` profile (the NVMe instance store of c8gd.4xlarge) isn't part of this report.

This report is not a ranking. The results come from these runs:
- **Restate:** the run matrix, W1a–W4 and A1 (2026-12-09); S2, S3, F1 and F2 (2026-12-09); S4 (2026-12-10).
- **Temporal:** the run matrix, W1a–W4 and A1 on 3 and 6 nodes (2026-12-09); S2, S3, F1 and F2 on 3 and 6 nodes (2026-12-09); S4 on 3 nodes (2026-12-10).
- **DBOS:** the run matrix, W1a–W4 and A1 (2026-12-08 – 2026-12-09); S2, S3, F1 and F2 (2026-12-09).

The load-shape and failover tests are reported on the workloads `WORKLOAD.md` §3.4 defines them on: S2, F1 and F2 on W4, S3 and S4 on W1b. Where a system has no result, this report declares the gap and its reason (§1, "Which results exist"; §8).

## 1. What was run

### Systems

| System | Version | Server tier | Runs in this report |
|---|---|---|---|
| Restate | Restate 1.8.2-rc.1, the release image, with one RocksDB database per partition (the multi-DB layout); Restate operator 3.2.0; TypeScript SDK 1.19.0 | 3 server pods, one per AZ; `{zone: 2}` replication, 48 partitions | Run matrix, S2, S3, S4, F1a, F1b, F2a, F2b; `ebs`; 2026-12-09 – 2026-12-10 |
| Temporal, 3 nodes | Temporal server 1.32.2, Cassandra 5.0.9 (RF 3), OpenSearch 2.19.7; TypeScript SDK 1.25.0 | 3 nodes, each running Cassandra, OpenSearch and the Temporal services | Run matrix, S2, S3, S4, F1a, F1b, F2a, F2b; `ebs`; 2026-12-09 – 2026-12-10 |
| Temporal, 6 nodes | as Temporal, 3 nodes | 3 Cassandra nodes and 3 nodes with OpenSearch and the Temporal services (a resource variant with twice the server nodes) | Run matrix, S2, S3, F1a, F1b, F2a, F2b; `ebs`; 2026-12-09 |
| DBOS | DBOS Transact TypeScript 5.7.0; PostgreSQL 18.6 with Patroni 4.1.5 | 1 primary and 2 standbys, one per AZ; quorum synchronous replication (`ANY 1`) | Run matrix, S2, S3, F1a, F1b, F2a, F2b; `ebs`; 2026-12-08 – 2026-12-09 |

Restate's configuration is the release's defaults plus the changes in `restate/RESTATE.md` §2.1: replication, partitions, memory, log-server fsync and snapshots, and one RocksDB database per partition (`restate/RESTATE.md` §2.3). Each server opens at most 8 HTTP/2 streams per connection to the service pods, the release's default. The harness doesn't pin or move partition leaders.

### Infrastructure (the same for every system; `SETUP.md` §3–4)

- AWS us-east-1, 3 availability zones, one EKS cluster. Each system has its own nodes; systems ran concurrently on separate node groups.
- **Server tier:** 3 nodes with 16 Graviton4 vCPUs and 32 GiB each (Temporal's 6-node variant: 6). c8g.4xlarge with one gp3 volume per stateful pod (1,000 GiB, 20,000 IOPS, 600 MiB/s).
- **App tier:** 18 pods × 2 vCPU / 4 GiB on 3 c8g.4xlarge nodes, 2 Node.js processes per pod. W2a, W2b and W4 split them into 6 parent and 12 branch pods.
- **Load generators:** 3 instances on 3 c8g.2xlarge nodes, open loop with Poisson arrivals.
- **Durability:** every acknowledged write exists in 2 AZs in every system (`SETUP.md` §5).

### Workloads and tests (`WORKLOAD.md`)

- **W1a, W1b:** 3 and 10 sequential durable steps. **W2a, W2b:** the same with each step a durable call to a separate pool of app pods. **W3a:** 8 parallel steps. **W4:** 8 sub-workflows of 3 steps each on a separate pool of app pods. **W3b:** 8 three-step branches in one execution. **A1:** 1M durable actors, each with 10 counters that take exactly-once increments; 20% of requests go to 100 hot actors.
- **Timed W1b, timed W4:** W1b and W4 whose workflow also returns when it started and ended, for the asynchronous tests: timed W1b for S3 and S4, timed W4 for F1 and F2 (`WORKLOAD.md` §3.5).
- **Load points** (`WORKLOAD.md` §3.2, §3.3): per workload a max search, a low point (100 workflows/s, 300 to 2,400 steps/s by workload; A1 100 actor updates/s) and a high point (75% of the max).
- **Throughput units** (`WORKLOAD.md` §3.1): one request starts one top-level workflow, so throughput is given in workflows/s together with the durable steps those workflows run, in steps/s (activities/s for Temporal): 3 steps per workflow in W1a and W2a, 10 in W1b and W2b, 8 in W3a, 24 in W4 and W3b. W4's 8 sub-workflows per request aren't counted as workflows. A1 counts actor updates/s (one update: a Virtual Object call in Restate, an Update to an entity workflow in Temporal, a workflow with one transaction step in DBOS).
- **S2:** 2-hour soak at 70% of max, at the standard 24-hour retention. **S3:** overload (30% of max for 5 min, 150% for 10 min, 30% for 15 min). **S4:** scale-out under load (50% for 2 min, 130% for 12 min; 2 min into the overload 3 server nodes join and the app pool doubles, from 18 to 36 pods). S3 and S4 run timed W1b at shares of the W1b max. **F1a:** one app container killed every 30 s for 9 min; **F1b:** every app container on one node killed at once. **F2a / F2b:** one AZ's server tier cut for 3 min / for the rest of the run.
- **Max search** (`WORKLOAD.md` §3.3): a reference step at 10 workflows/s (30 to 240 steps/s; A1: 10 actor updates/s) sets the search's p99 limit, max(1 s, 10 × its p50). Steps of 60 s ramp up ×1.5 until one fails; the highest passing rate is then held for 10 minutes to confirm it (stepping down if it fails), and 3 bisection steps of 10 minutes follow. A step passes if at least 99% of the requests succeed, none fails or is dropped, and the p99 latency is at most the limit. The max is the highest rate that held for 10 minutes. Every max is reported with its limit, because the limits differ.
- **S and F tests:** S2 runs W4 with a synchronous client and reports latency. S3, S4, F1 and F2 submit asynchronously and report, per second, what a client sees: requests offered, accepted, not accepted and completed, and the backlog (accepted minus completed; `WORKLOAD.md` §3.5). No system-internal state (partition leaders, shards, replicas, primaries) is collected.
- **The load generator must keep up** (`WORKLOAD.md` §3.1): a run is flagged `saturated` if a load generator's CPU exceeded 80% of its node or its p99 send lag exceeded 100 ms. Only the time before the system fell behind counts: once a system falls behind, the synchronous client holds every unanswered request open and retries on new connections, so it can saturate as a consequence. Flagged runs are reported as such and aren't used as results.

### Which results exist

| Test | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| Run matrix | W1a–W4 and A1, 2026-12-09 | W1a–W4 and A1, 2026-12-09 | W1a–W4 and A1, 2026-12-09 | W1a–W4 and A1, 2026-12-08 – 2026-12-09 |
| S2 | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 |
| S3 | W1b, 2026-12-09 | W1b, 2026-12-09 | W1b, 2026-12-09 | W1b, 2026-12-09 |
| S4 | W1b, 2026-12-10 | W1b, 2026-12-10 | not part of the test | not part of the test |
| F1a, F1b | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 |
| F2a | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 |
| F2b | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 | W4, 2026-12-09 |

Each cell names the workload and date of the result in this report, or why there is none:
- **not part of the test:** S4 runs on Restate and on Temporal's 3-node layout only (`WORKLOAD.md` §10, `dbos/WORKLOAD_DBOS.md` §8, `temporal/WORKLOAD_TEMPORAL.md` §1).

## 2. Max throughput (run matrix)

The max in workflows/s, with the steps/s it runs (activities/s for Temporal; A1 in actor updates/s), at the highest passing step; in parentheses the search's p99 limit.

| Workload | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| W1a | 20,198 workflows/s = 60,594 steps/s (1.0 s) | 522 workflows/s = 1,566 activities/s (4.8 s) | 977 workflows/s = 2,931 activities/s (5.0 s) | 2,849 workflows/s = 8,547 steps/s (1.0 s) |
| W1b | 11,751 workflows/s = 117,510 steps/s (1.0 s) | 207 workflows/s = 2,070 activities/s (7.3 s) | 407 workflows/s = 4,070 activities/s (7.8 s) | 1,419 workflows/s = 14,190 steps/s (1.0 s) |
| W2a | 8,082 workflows/s = 24,246 steps/s (1.0 s) | 414 workflows/s = 1,242 activities/s (5.6 s) | 771 workflows/s = 2,313 activities/s (5.7 s) | 780 workflows/s = 2,340 steps/s (3.4 s) |
| W2b | 2,612 workflows/s = 26,120 steps/s (1.0 s) | 158 workflows/s = 1,580 activities/s (8.0 s) | 312 workflows/s = 3,120 activities/s (8.9 s) | 413 workflows/s = 4,130 steps/s (11.0 s) |
| W3a | 13,409 workflows/s = 107,272 steps/s (1.0 s) | 348 workflows/s = 2,784 activities/s (4.0 s) | 653 workflows/s = 5,224 activities/s (4.0 s) | 1,645 workflows/s = 13,160 steps/s (1.0 s) |
| W3b | 5,922 workflows/s = 142,128 steps/s (1.0 s) | 148 workflows/s = 3,552 activities/s (5.1 s) | 309 workflows/s = 7,416 activities/s (5.4 s) | 288 workflows/s = 6,912 steps/s (1.0 s) |
| W4 | 2,775 workflows/s = 66,600 steps/s (1.0 s) | 48 workflows/s = 1,152 activities/s (3.8 s) | 90 workflows/s = 2,160 activities/s (3.5 s) | 234 workflows/s = 5,616 steps/s (1.6 s) |
| A1 | 25,540 actor updates/s (1.0 s) | 384 actor updates/s (1.0 s) | 599 actor updates/s (1.0 s) | 2,663 actor updates/s (1.0 s) |
| A1: Temporal-avoiding-overload¹ | – | 2,451 actor updates/s (1.0 s), 2026-12-11 | – | – |
| Dates | 2026-12-09 | 2026-12-09 | 2026-12-09 | 2026-12-08 |

¹ Temporal's entity workflows can get into a stuck state when they get temporarily a flood of
requests. Temporal allows at most 10 in-flight Updates per workflow (`history.maxInFlightUpdates`), and when an overloaded hot entity workflow receives an 11th, the server rejects it and clears the workflow's cached state, which aborts all 10 in-flight Updates.
Clients retry requests that have not been acknowledged after some time,
so the entity keeps more than 10 pending and completes none for as long as the retries continue; after a brief overload such entities stayed stuck for the whole next step, and some still were after 3 minutes without load. This limits stability of entity workflows for actor use cases.
We produced this additional run that avoids temporarily overloading entity workflows to measure
the throughput in the absence of that regression.

This run's search order favours Temporal, and no other max in this report was searched this way. Every other max comes from the standard search (§1): 60 s steps ramp up until one fails, then 10-minute steps confirm and bisect on the same system, without a reset in between, so the 10-minute steps run after the ramp's overload. For Temporal's A1 that overload leaves hot entity workflows stuck, so its standard max (384 actor updates/s on 3 nodes, 599 on 6) is the rate at which no entity workflow was left stuck, not what the cluster can process. This run (batch `temporal/ebs/investigation/20261211-a1up` in the results folder) instead starts from a freshly reset system and only steps upward, 10 minutes per step, from 2,025 actor updates/s by ×1.1, and stops at the first step that fails, so no step runs after an overload: 2,025, 2,228 and 2,451 actor updates/s held; 2,696 failed, on the app workers' CPU, with no entity workflow stuck. In the standard search, 2,025 actor updates/s passed for 60 s but failed when held for 10 minutes after the overload. So this row isn't comparable with the other systems' maxes: it shows what Temporal's entity workflows sustain when they are never overloaded.

**Latency at the max** (merged over the 3 load generators; p50 / p99 / p99.9, ms):

| Workload | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| W1a | 62.6 / 166 / 239 | 429 / 1,876 / 3,172 | 236 / 845 / 1,616 | 27.0 / 321 / 539 |
| W1b | 239 / 767 / 1,115 | 1,143 / 3,869 / 6,980 | 590 / 1,767 / 2,777 | 74.9 / 204 / 376 |
| W2a | 397 / 982 / 1,540 | 492 / 1,529 / 2,302 | 248 / 679 / 1,027 | 345 / 385 / 409 |
| W2b | 588 / 826 / 913 | 1,115 / 2,630 / 3,391 | 906 / 2,029 / 2,675 | 1,488 / 3,361 / 4,465 |
| W3a | 45.2 / 118 / 174 | 269 / 1,033 / 1,565 | 234 / 1,009 / 1,784 | 154 / 764 / 971 |
| W3b | 127 / 378 / 607 | 492 / 1,427 / 2,037 | 416 / 1,287 / 1,878 | 123 / 434 / 846 |
| W4 | 252 / 519 / 675 | 721 / 1,993 / 2,640 | 652 / 2,094 / 3,543 | 224 / 542 / 929 |
| A1 | 22.6 / 178 / 481 | 60.5 / 179 / 281 | 47.1 / 213 / 921 | 24.5 / 50.7 / 221 |

**Max under fixed p99 limits** of 1 / 2 / 5 / 10 s, from the same search steps, in workflows/s and steps/s (activities/s for Temporal; A1 in actor updates/s). Only the search's own limit got bisection steps, so these are coarser; 0 means no measured step passed.

| Workload | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| W1a | 20,198 / 20,198 / 20,198 / 20,198 workflows/s = 60,594 / 60,594 / 60,594 / 60,594 steps/s | 417 / 522 / 522 / 522 workflows/s = 1,251 / 1,566 / 1,566 / 1,566 activities/s | 977 / 977 / 977 / 977 workflows/s = 2,931 / 2,931 / 2,931 / 2,931 activities/s | 2,849 / 2,849 / 2,849 / 2,849 workflows/s = 8,547 / 8,547 / 8,547 / 8,547 steps/s |
| W1b | 11,751 / 11,751 / 11,751 / 11,751 workflows/s = 117,510 / 117,510 / 117,510 / 117,510 steps/s | 0 / 157 / 207 / 217 workflows/s = 0 / 1,570 / 2,070 / 2,170 activities/s | 325 / 407 / 407 / 407 workflows/s = 3,250 / 4,070 / 4,070 / 4,070 activities/s | 1,419 / 1,419 / 1,419 / 1,419 workflows/s = 14,190 / 14,190 / 14,190 / 14,190 steps/s |
| W2a | 8,082 / 8,082 / 8,082 / 8,082 workflows/s = 24,246 / 24,246 / 24,246 / 24,246 steps/s | 348 / 414 / 414 / 414 workflows/s = 1,044 / 1,242 / 1,242 / 1,242 activities/s | 771 / 771 / 771 / 771 workflows/s = 2,313 / 2,313 / 2,313 / 2,313 activities/s | 780 / 780 / 780 / 780 workflows/s = 2,340 / 2,340 / 2,340 / 2,340 steps/s |
| W2b | 2,612 / 2,849 / 2,849 / 2,849 workflows/s = 26,120 / 28,490 / 28,490 / 28,490 steps/s | 0 / 126 / 158 / 158 workflows/s = 0 / 1,260 / 1,580 / 1,580 activities/s | 0 / 249 / 312 / 312 workflows/s = 0 / 2,490 / 3,120 / 3,120 activities/s | 0 / 330 / 413 / 413 workflows/s = 0 / 3,300 / 4,130 / 4,130 steps/s |
| W3a | 13,409 / 13,409 / 13,409 / 13,409 workflows/s = 107,272 / 107,272 / 107,272 / 107,272 steps/s | 278 / 348 / 348 / 348 workflows/s = 2,224 / 2,784 / 2,784 / 2,784 activities/s | 522 / 653 / 653 / 653 workflows/s = 4,176 / 5,224 / 5,224 / 5,224 activities/s | 1,645 / 1,645 / 1,720 / 1,720 workflows/s = 13,160 / 13,160 / 13,760 / 13,760 steps/s |
| W3b | 5,922 / 5,922 / 5,922 / 5,922 workflows/s = 142,128 / 142,128 / 142,128 / 142,128 steps/s | 0 / 148 / 148 / 148 workflows/s = 0 / 3,552 / 3,552 / 3,552 activities/s | 247 / 309 / 309 / 309 workflows/s = 5,928 / 7,416 / 7,416 / 7,416 activities/s | 288 / 288 / 288 / 288 workflows/s = 6,912 / 6,912 / 6,912 / 6,912 steps/s |
| W4 | 2,775 / 2,775 / 2,775 / 2,775 workflows/s = 66,600 / 66,600 / 66,600 / 66,600 steps/s | 0 / 38 / 48 / 48 workflows/s = 0 / 912 / 1,152 / 1,152 activities/s | 72 / 72 / 90 / 90 workflows/s = 1,728 / 1,728 / 2,160 / 2,160 activities/s | 234 / 234 / 234 / 234 workflows/s = 5,616 / 5,616 / 5,616 / 5,616 steps/s |
| A1 | 25,540 / 25,540 / 25,540 / 26,817 actor updates/s | 384 / 384 / 384 / 384 actor updates/s | 599 / 599 / 659 / 659 actor updates/s | 2,663 / 2,663 / 2,663 / 2,663 actor updates/s |

**Reference step** (10 workflows/s at the start of each search, 30 to 240 steps/s by workload; A1: 10 actor updates/s; p50 ms, which sets the limit):

| Workload | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| W1a | 11.3 | 484 | 500 | 17.7 |
| W1b | 21.4 | 733 | 777 | 42.4 |
| W2a | 24.4 | 556 | 570 | 335 |
| W2b | 66.4 | 804 | 887 | 1,102 |
| W3a | 8.4 | 396 | 399 | 25.1 |
| W3b | 13.6 | 514 | 545 | 60.7 |
| W4 | 22.8 | 382 | 351 | 158 |
| A1 | 6.4 | 30.0 | 30.1 | 17.8 |

## 3. Latency at fixed load (run matrix)

End-to-end latency at the load generator, from the scheduled send time, merged over the 3 instances: p50 / p99 / p99.9 in ms, 5 min measured after 60 s warmup. A cell with failed or dropped requests shows what completed instead.

A low or high point is marked **FAILED** when it misses the max search's pass criteria (§1) with the p99 limit of the same system's search for that workload (`WORKLOAD.md` §3.2). The high point holds 75% of the max for 5 minutes on a reset system, so it can fail where the search passed. A failed point is kept and reported as failed.

### Low: 100 workflows/s for every system (300 to 2,400 steps/s by workload; A1: 100 actor updates/s)

| Workload | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| W1a | 10.7 / 13.2 / 14.5 | 140 / 220 / 286 | 131 / 221 / 263 | 17.6 / 22.9 / 39.3 |
| W1b | 21.7 / 27.1 / 28.9 | 405 / 1,574 / 1,931 | 329 / 1,380 / 1,833 | 48.1 / 61.2 / 71.9 |
| W2a | 23.7 / 28.8 / 31.4 | 169 / 354 / 656 | 153 / 333 / 547 | 337 / 347 / 356 |
| W2b | 68.4 / 90.8 / 101 | 527 / 2,222 / 2,400 | 422 / 1,918 / 2,191 | 1,116 / 1,147 / 1,174 |
| W3a | 7.4 / 9.6 / 11.3 | 144 / 240 / 317 | 124 / 211 / 265 | 27.3 / 35.3 / 47.6 |
| W3b | 12.7 / 15.8 / 18.0 | 312 / 566 / 757 | 254 / 458 / 627 | 78.1 / 107 / 144 |
| W4 | 22.3 / 27.5 / 29.9 | **FAILED** · overloaded: 1.7 workflows/s (41 activities/s) completed of 100 workflows/s (2,400 activities/s), 29,632 failed, 0 dropped; p50 232.3 s | 566 / 1,566 / 2,177 | 168 / 206 / 270 |
| A1 | 5.8 / 7.7 / 9.7 | 32.8 / 107 / 139 | 26.0 / 34.2 / 55.6 | 17.8 / 26.8 / 44.7 |

The low point is above the system's own max for Temporal 3 nodes on W4 (max 48 workflows/s = 1,152 activities/s); Temporal 6 nodes on W4 (max 90 workflows/s = 2,160 activities/s).

### High: 75% of each system's own max (the rates differ)

| Workload | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| W1a | 15,149 workflows/s = 45,447 steps/s: 28.2 / 53.8 / 81.6 | 392 workflows/s = 1,176 activities/s: 169 / 385 / 575 | 733 workflows/s = 2,199 activities/s: 136 / 302 / 769 | 2,137 workflows/s = 6,411 steps/s: 23.8 / 40.5 / 67.8 |
| W1b | 8,813 workflows/s = 88,130 steps/s: 63.0 / 122 / 170 | 155 workflows/s = 1,550 activities/s: 476 / 998 / 1,531 | 305 workflows/s = 3,050 activities/s: 370 / 728 / 976 | 1,064 workflows/s = 10,640 steps/s: 61.9 / 97.5 / 225 |
| W2a | 6,062 workflows/s = 18,186 steps/s: 97.4 / 183 / 248 | 311 workflows/s = 933 activities/s: 201 / 386 / 492 | 578 workflows/s = 1,734 activities/s: 160 / 434 / 674 | 585 workflows/s = 1,755 steps/s: 344 / 368 / 387 |
| W2b | 1,959 workflows/s = 19,590 steps/s: 256 / 374 / 445 | 119 workflows/s = 1,190 activities/s: 564 / 2,101 / 2,619 | 234 workflows/s = 2,340 activities/s: 610 / 1,321 / 1,555 | 310 workflows/s = 3,100 steps/s: 1,144 / 1,288 / 1,457 |
| W3a | 10,057 workflows/s = 80,456 steps/s: 19.3 / 38.8 / 52.9 | 261 workflows/s = 2,088 activities/s: 163 / 324 / 430 | 490 workflows/s = 3,920 activities/s: 136 / 319 / 559 | 1,234 workflows/s = 9,872 steps/s: 43.6 / 148 / 238 |
| W3b | 4,442 workflows/s = 106,608 steps/s: 34.1 / 74.2 / 93.0 | 111 workflows/s = 2,664 activities/s: 330 / 627 / 803 | 232 workflows/s = 5,568 activities/s: 288 / 612 / 818 | 216 workflows/s = 5,184 steps/s: 88.0 / 156 / 231 |
| W4 | 2,081 workflows/s = 49,944 steps/s: 57.4 / 116 / 156 | 36 workflows/s = 864 activities/s: 389 / 625 / 721 | 68 workflows/s = 1,632 activities/s: 343 / 731 / 918 | 176 workflows/s = 4,224 steps/s: 180 / 293 / 393 |
| A1 | 19,155 actor updates/s: 13.7 / 31.8 / 47.4 | 288 actor updates/s: 48.9 / 126 / 157 | 449 actor updates/s: 34.8 / 95.0 / 123 | 1,997 actor updates/s: 23.4 / 40.1 / 61.3 |

**A1 by key class at the high point** (p50 / p99 ms) and the counter check after the run:

|  | Rate (actor updates/s) | Hot keys | Uniform keys | Counters after the high run | Counters after the low run |
|---|---|---|---|---|---|
| Restate | 19,155 | 15.1 / 42.0 | 13.4 / 26.7 | 9,959,670 checked, 0 mismatches | 285,860 checked, 0 mismatches |
| Temporal 3 nodes | 288 | 37.2 / 110 | 51.7 / 128 | 796,860 checked, 0 mismatches | 285,860 checked, 0 mismatches |
| Temporal 6 nodes | 449 | 25.4 / 82.0 | 37.0 / 96.8 | 1,210,580 checked, 0 mismatches | 285,860 checked, 0 mismatches |
| DBOS | 1,997 | 23.4 / 40.2 | 23.4 / 40.1 | 4,370,440 checked, 0 mismatches | 285,860 checked, 0 mismatches |

**Step executions:** in every low and high run without failed requests, the app pods executed exactly steps × completed requests.

## 4. S2: 2-hour soak (W4, 70% of max)

p99 latency per 15-minute window, in ms (s above 10 s); failed requests (5 min deadline) in parentheses.

|  | Rate | Window 1 | Window 2 | Window 3 | Window 4 | Window 5 | Window 6 | Window 7 | Window 8 | Retention | Date |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Restate | 1,943 workflows/s = 46,632 steps/s | 112 | 141 | 143 | 132 | 138 | 150 | 149 | 153 | standard (24 h) | 2026-12-09 |
| Temporal 3 nodes | 34 workflows/s = 816 activities/s | 733 | 867 | 909 | 858 | 893 | 889 | 958 | 918 | standard (24 h) | 2026-12-09 |
| Temporal 6 nodes | 63 workflows/s = 1,512 activities/s | 754 | 726 | 726 | 775 | 807 | 800 | 773 | 941 | standard (24 h) | 2026-12-09 |
| DBOS | 164 workflows/s = 3,936 steps/s | 287 | 291 | 296 | 294 | 298 | 313 | 316 | 305 | standard (24 h) | 2026-12-09 |

|  | p50 window 1 (ms) | p50 window 8 (ms; s above 10 s) | Completed | Failed | Every window passes |
|---|---|---|---|---|---|
| Restate | 56.0 | 82.8 | 13,985,941 | 0 | yes |
| Temporal 3 nodes | 396 | 445 | 244,268 | 0 | yes |
| Temporal 6 nodes | 345 | 406 | 453,269 | 0 | yes |
| DBOS | 180 | 184 | 1,178,790 | 0 | yes |

A window passes under the max-search criteria (§1) with that system's W4 limit.

## 5. S3: overload

Timed W1b at 30% of each system's W1b max for 5 min, 150% for 10 min, then 30% for 15 min (`WORKLOAD.md` §9). The table gives the max the shares refer to. Submitted asynchronously: the load generator submits at the test's rate without waiting for the result, and collects every request's result separately (`WORKLOAD.md` §3.5). Completion time runs from the scheduled send time to the workflow's end. The per-second rows are means over each measured phase: requests offered (scheduled), accepted, not accepted and completed, in workflows/s and, for offered, accepted and completed, in the steps/s they run (10 per workflow in W1b, 24 in W4; activities/s for Temporal); the backlog is accepted minus completed so far. Times t_clear, t_drain, t_accept and t_keepup count from the end of the overload (`WORKLOAD.md` §9, §3.5): t_clear until everything accepted by then has completed, t_drain until the backlog is back to its largest baseline level, t_accept until the first 30 s without a failed submission, t_keepup until completions keep up with accepted submissions for 60 s.

| W1b, async | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| Overload length | 10 min | 10 min | 10 min | 10 min |
| Rates, share of max | 3,525, 17,627, 3,525 workflows/s = 35,250, 176,270, 35,250 steps/s (30%, 150%, 30% of 11,751 workflows/s = 117,510 steps/s) | 62, 311, 62 workflows/s = 620, 3,110, 620 activities/s (30%, 150%, 30% of 207 workflows/s = 2,070 activities/s) | 122, 611, 122 workflows/s = 1,220, 6,110, 1,220 activities/s (30%, 150%, 30% of 407 workflows/s = 4,070 activities/s) | 426, 2,129, 426 workflows/s = 4,260, 21,290, 4,260 steps/s (30%, 150%, 30% of 1,419 workflows/s = 14,190 steps/s) |
| Requests scheduled (measured phases) | 14,803,420 | 260,676 | 512,513 | 1,785,175 |
| Completed | 14,803,420 | 260,676 | 512,513 | 1,783,019 |
| Failed | 0 | 0 | 0 | 2,156 |
| … not accepted within 60 s | 0 | 0 | 0 | 2,156 |
| … of those, what the collectors found later | 0 | 0 | 0 | ok 2,156 |
| … accepted, not completed | 0 | 0 | 0 | 0 |
| Completed in more than 5 min | 237,321 (1.60%) | 70 (0.03%) | 12,018 (2.34%) | 665,390 (37.27%) |
| Completed in more than 10 min | 0 (0%) | 0 (0%) | 0 (0%) | 0 (0%) |
| Completion time p50 / p99 / max, all measured | 85.5 s / 351.2 s / 581.1 s | 68.1 s / 255.5 s / 408.5 s | 95.6 s / 310.5 s / 346.9 s | 214.7 s / 421.8 s / 561.1 s |
| Baseline, workflows/s: offered / accepted / not accepted / completed | 3,518 / 3,519 / 0 / 3,519 | 62.2 / 62.2 / 0 / 62.3 | 123 / 123 / 0 / 123 | 424 / 424 / 0 / 424 |
| Baseline, steps/s (activities/s for Temporal): offered / accepted / completed | 35,182 / 35,186 / 35,186 | 622 / 622 / 623 | 1,225 / 1,226 / 1,226 | 4,242 / 4,241 / 4,241 |
| Overload, workflows/s: offered / accepted / not accepted / completed | 17,623 / 17,606 / 0 / 12,415 | 310 / 310 / 0 / 226 | 610 / 609 / 0 / 412 | 2,126 / 2,051 / 3.2 / 1,046 |
| Overload, steps/s (activities/s for Temporal): offered / accepted / completed | 176,234 / 176,062 / 124,153 | 3,099 / 3,096 / 2,257 | 6,102 / 6,093 / 4,115 | 21,255 / 20,512 / 10,457 |
| Recovery, workflows/s: offered / accepted / not accepted / completed | 3,527 / 3,538 / 0 / 6,998 | 62.3 / 62.5 / 0 / 118 | 122 / 122 / 0 / 254 | 425 / 472 / 0.2 / 1,143 |
| Recovery, steps/s (activities/s for Temporal): offered / accepted / completed | 35,266 / 35,379 / 69,985 | 623 / 625 / 1,184 | 1,218 / 1,224 / 2,543 | 4,251 / 4,723 / 11,426 |
| Backlog max in the baseline, overload and recovery | 143 / 3,114,631 / 3,116,701 | 32 / 50,345 / 50,333 | 70 / 118,706 / 118,935 | 66 / 603,341 / 620,502 |
| Overload phase: completion p50 / p99 / max | 118.7 s / 360.3 s / 581.1 s | 98.6 s / 257.7 s / 408.5 s | 129.9 s / 311.8 s / 346.9 s | 307.2 s / 427.0 s / 561.1 s |
| Recovery phase: completion p50 / p99 / max | 63 ms / 337.7 s / 580.9 s | 347 ms / 239.1 s / 301.5 s | 382 ms / 306.7 s / 345.4 s | 96 ms / 318.7 s / 359.1 s |
| Backlog max, whole run | 3,116,701 | 50,345 | 118,935 | 620,502 |
| t_clear | 237 s | 228 s | 290 s | 319 s |
| t_drain | 740 s | 315 s | 423 s | 393 s |
| t_accept | 0 s | 0 s | 0 s | 298 s |
| t_keepup | 0 s | 0 s | 0 s | 0 s |
| Re-executed steps | 0 | 0 | 0 | 0 |
| Load generator (`WORKLOAD.md` §3.1) | kept up | kept up | kept up | kept up |
| Date | 2026-12-09 | 2026-12-09 | 2026-12-09 | 2026-12-09 |

**Method, Restate, Temporal 3 nodes, Temporal 6 nodes, DBOS:** timed W1b; a submission not accepted within 60 s of its scheduled time fails; every submitted request's result is fetched by collectors, for up to 30 min after its scheduled time (`WORKLOAD.md` §3.5).

## 6. S4: scale-out under load

Timed W1b at 50% of each system's W1b max for 2 min, then 130% for 12 min. 2 min into the overload 3 standby server nodes (one per AZ) join, and the app pool doubles onto 3 standby app nodes, from 18 to 36 pods (`WORKLOAD.md` §10). Submitted asynchronously: the load generator submits at the test's rate without waiting for the result, and collects every request's result separately (`WORKLOAD.md` §3.5). Completion time runs from the scheduled send time to the workflow's end. The per-second rows are means over each measured phase: requests offered (scheduled), accepted, not accepted and completed, in workflows/s and, for offered, accepted and completed, in the steps/s they run (10 per workflow in W1b, 24 in W4; activities/s for Temporal); the backlog is accepted minus completed so far. Times count from the join; t_keepup: until completions keep up with accepted submissions for 60 s; t_drain: until the backlog is back to its largest baseline level. The cluster counts as recovered if t_keepup and t_drain both fall within the 10 min after the join, which is also when the load ends (`WORKLOAD.md` §10). DBOS and Temporal's 6-node variant don't run S4.

S4's t_drain can't be reached while the overload still runs: a run that has recovered shows t_drain at the end of the load (600 s).

| W1b, async | Restate | Temporal 3 nodes |
|---|---|---|
| Rates, share of max | 5,876, 15,276, 15,276 workflows/s = 58,760, 152,760, 152,760 steps/s (50%, 130%, 130% of 11,751 workflows/s = 117,510 steps/s) | 104, 269, 269 workflows/s = 1,040, 2,690, 2,690 activities/s (50%, 130%, 130% of 207 workflows/s = 2,070 activities/s) |
| Requests scheduled (measured phases) | 11,699,369 | 205,539 |
| Completed | 11,699,369 | 205,539 |
| Failed | 0 | 0 |
| … not accepted within 60 s | 0 | 0 |
| … accepted, not completed | 0 | 0 |
| Completed in more than 5 min | 0 (0%) | 0 (0%) |
| Completed in more than 10 min | 0 (0%) | 0 (0%) |
| Completion time p50 / p99 / max, all measured | 139 ms / 138.9 s / 179.6 s | 514 ms / 16.8 s / 76.8 s |
| Baseline, workflows/s: offered / accepted / not accepted / completed | 5,873 / 5,872 / 0 / 5,871 | 105 / 105 / 0 / 105 |
| Baseline, steps/s (activities/s for Temporal): offered / accepted / completed | 58,726 / 58,718 / 58,713 | 1,045 / 1,047 / 1,048 |
| 130% before the join, workflows/s: offered / accepted / not accepted / completed | 15,254 / 15,217 / 0 / 14,910 | 269 / 267 / 0 / 249 |
| 130% before the join, steps/s (activities/s for Temporal): offered / accepted / completed | 152,540 / 152,171 / 149,101 | 2,686 / 2,671 / 2,487 |
| 130% after the join, workflows/s: offered / accepted / not accepted / completed | 15,274 / 15,275 / 0 / 15,166 | 268 / 268 / 0 / 272 |
| 130% after the join, steps/s (activities/s for Temporal): offered / accepted / completed | 152,736 / 152,752 / 151,659 | 2,679 / 2,681 / 2,716 |
| Backlog max in the baseline, 130% before the join and 130% after the join | 287 / 37,047 / 242,423 | 74 / 2,239 / 2,752 |
| 130% before the join: completion p50 / p99 / max | 453 ms / 3.6 s / 4.7 s | 3.8 s / 24.5 s / 76.8 s |
| 130% after the join: completion p50 / p99 / max | 105 ms / 141.4 s / 179.6 s | 463 ms / 14.1 s / 66.5 s |
| Backlog max, whole run | 242,423 | 2,752 |
| … at (s after the join) | 137 | 9 |
| t_clear | 2 s | 10 s |
| t_keepup | 106 s | 0 s |
| t_drain | 729 s | 599 s |
| t_accept | 0 s | 13 s |
| Recovered within 10 min | no | yes |
| Re-executed steps | 51,652 | 40 |
| Load generator (`WORKLOAD.md` §3.1) | kept up | kept up |
| Date | 2026-12-10 | 2026-12-10 |

**Method, Restate, Temporal 3 nodes:** timed W1b; a submission not accepted within 60 s of its scheduled time fails; every submitted request's result is fetched by collectors, for up to 30 min after its scheduled time (`WORKLOAD.md` §3.5).

**Restate (2026-12-10): two overloaded partitions.** No request failed, but not all partitions recovered within 10 min (2 of its 48 partitions stayed behind). Partitions 2 and 5 didn't catch up, because they held a disproportionally large fraction of the invoker concurrency budget and consequently managed more concurrent workflows than a single partition (bound by single CPU core) can handle. This points to a suboptimal configuration of invoker concurrency plus a fairness issue between partitions. No configuration was adjusted to fix this, following the rules of this benchmark.

Temporal: after the join, `nodetool status` showed 6 Cassandra nodes up and normal, 2 per rack (the replication check of `temporal/WORKLOAD_TEMPORAL.md` §8).

## 7. Failover tests (F1, F2)

W4 at 50% of each system's own max, submitted asynchronously like S3 (`WORKLOAD.md` §11, §12). Times t_clear, t_drain, t_accept and t_keepup count from the fault, at the end of the 5-min baseline.

### F1a: one app container killed every 30 s for 9 min (each pod once)

| W4, async | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| Rates, share of max | 1,388, 1,388, 1,388 workflows/s = 33,312, 33,312, 33,312 steps/s (50%, 50%, 50% of 2,775 workflows/s = 66,600 steps/s) | 24, 24, 24 workflows/s = 576, 576, 576 activities/s (50%, 50%, 50% of 48 workflows/s = 1,152 activities/s) | 45, 45, 45 workflows/s = 1,080, 1,080, 1,080 activities/s (50%, 50%, 50% of 90 workflows/s = 2,160 activities/s) | 117, 117, 117 workflows/s = 2,808, 2,808, 2,808 steps/s (50%, 50%, 50% of 234 workflows/s = 5,616 steps/s) |
| Requests scheduled (measured phases) | 1,413,238 | 24,538 | 45,957 | 119,238 |
| Completed | 1,413,238 | 24,538 | 45,957 | 119,238 |
| Failed | 0 | 0 | 0 | 0 |
| … not accepted within 60 s | 0 | 0 | 0 | 0 |
| … accepted, not completed | 0 | 0 | 0 | 0 |
| Completed in more than 5 min | 0 (0%) | 0 (0%) | 0 (0%) | 0 (0%) |
| Completed in more than 10 min | 0 (0%) | 0 (0%) | 0 (0%) | 0 (0%) |
| Completion time p50 / p99 / max, all measured | 22 ms / 41 ms / 699 ms | 330 ms / 574 ms / 11.4 s | 285 ms / 617 ms / 11.3 s | 172 ms / 283 ms / 1.7 s |
| Baseline, workflows/s: offered / accepted / not accepted / completed | 1,387 / 1,387 / 0 / 1,387 | 23.8 / 23.8 / 0 / 23.8 | 44.8 / 44.9 / 0 / 44.8 | 117 / 117 / 0 / 117 |
| Baseline, steps/s (activities/s for Temporal): offered / accepted / completed | 33,279 / 33,282 / 33,282 | 572 / 571 / 572 | 1,076 / 1,076 / 1,076 | 2,818 / 2,817 / 2,818 |
| Kills, workflows/s: offered / accepted / not accepted / completed | 1,384 / 1,384 / 0 / 1,384 | 24.2 / 24.2 / 0 / 24.2 | 45.2 / 45.2 / 0 / 45.2 | 117 / 117 / 0 / 117 |
| Kills, steps/s (activities/s for Temporal): offered / accepted / completed | 33,227 / 33,228 / 33,227 | 581 / 581 / 581 | 1,085 / 1,084 / 1,084 | 2,799 / 2,800 / 2,799 |
| After the kills, workflows/s: offered / accepted / not accepted / completed | 1,387 / 1,387 / 0 / 1,387 | 23.9 / 23.9 / 0 / 23.9 | 45.0 / 45.0 / 0 / 45.1 | 117 / 117 / 0 / 117 |
| After the kills, steps/s (activities/s for Temporal): offered / accepted / completed | 33,286 / 33,284 / 33,284 | 575 / 575 / 574 | 1,080 / 1,081 / 1,082 | 2,803 / 2,803 / 2,804 |
| Backlog max in the baseline, kills and after the kills | 46 / 54 / 53 | 24 / 21 / 18 | 48 / 48 / 29 | 34 / 63 / 56 |
| Kills phase: completion p50 / p99 / max | 22 ms / 42 ms / 699 ms | 328 ms / 547 ms / 11.4 s | 285 ms / 620 ms / 11.3 s | 171 ms / 291 ms / 1.7 s |
| After the kills: completion p50 / p99 / max | 24 ms / 44 ms / 225 ms | 329 ms / 498 ms / 740 ms | 287 ms / 677 ms / 1.3 s | 173 ms / 342 ms / 799 ms |
| Backlog max, whole run | 126 | 24 | 48 | 63 |
| t_clear | 0 s | 0 s | 0 s | 0 s |
| t_drain | 0 s | 0 s | 0 s | 0 s |
| t_accept | 0 s | 0 s | 0 s | 0 s |
| t_keepup | 1 s | 2 s | 0 s | 1 s |
| Container kills | 18 | 18 | 18 | 18 |
| Re-executed steps | 9 | 0 | 0 | 2 |
| Load generator (`WORKLOAD.md` §3.1) | kept up | kept up | kept up | kept up |
| Date | 2026-12-09 | 2026-12-09 | 2026-12-09 | 2026-12-09 |

**Method, Restate, Temporal 3 nodes, Temporal 6 nodes, DBOS:** timed W4; a submission not accepted within 60 s of its scheduled time fails; every submitted request's result is fetched by collectors, for up to 30 min after its scheduled time (`WORKLOAD.md` §3.5).

### F1b: every app container on one app node killed at once

| W4, async | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| Rates, share of max | 1,388, 1,388 workflows/s = 33,312, 33,312 steps/s (50%, 50% of 2,775 workflows/s = 66,600 steps/s) | 24, 24 workflows/s = 576, 576 activities/s (50%, 50% of 48 workflows/s = 1,152 activities/s) | 45, 45 workflows/s = 1,080, 1,080 activities/s (50%, 50% of 90 workflows/s = 2,160 activities/s) | 117, 117 workflows/s = 2,808, 2,808 steps/s (50%, 50% of 234 workflows/s = 5,616 steps/s) |
| Requests scheduled (measured phases) | 831,750 | 14,369 | 26,993 | 70,078 |
| Completed | 831,750 | 14,369 | 26,993 | 70,078 |
| Failed | 0 | 0 | 0 | 0 |
| … not accepted within 60 s | 0 | 0 | 0 | 0 |
| … accepted, not completed | 0 | 0 | 0 | 0 |
| Completed in more than 5 min | 0 (0%) | 0 (0%) | 0 (0%) | 0 (0%) |
| Completed in more than 10 min | 0 (0%) | 0 (0%) | 0 (0%) | 0 (0%) |
| Completion time p50 / p99 / max, all measured | 21 ms / 40 ms / 695 ms | 335 ms / 571 ms / 11.3 s | 285 ms / 535 ms / 11.3 s | 171 ms / 296 ms / 1.4 s |
| Baseline, workflows/s: offered / accepted / not accepted / completed | 1,382 / 1,387 / 0 / 1,387 | 23.8 / 23.8 / 0 / 23.8 | 44.8 / 44.9 / 0 / 44.9 | 117 / 117 / 0 / 117 |
| Baseline, steps/s (activities/s for Temporal): offered / accepted / completed | 33,169 / 33,280 / 33,278 | 572 / 571 / 572 | 1,076 / 1,077 / 1,076 | 2,818 / 2,818 / 2,818 |
| After the kill, workflows/s: offered / accepted / not accepted / completed | 1,381 / 1,386 / 0 / 1,386 | 24.1 / 24.1 / 0 / 24.1 | 45.1 / 45.1 / 0 / 45.1 | 116 / 116 / 0 / 116 |
| After the kill, steps/s (activities/s for Temporal): offered / accepted / completed | 33,150 / 33,255 / 33,255 | 577 / 578 / 578 | 1,083 / 1,082 / 1,082 | 2,788 / 2,787 / 2,786 |
| Backlog max in the baseline and after the kill | 47 / 54 | 23 / 20 | 35 / 32 | 47 / 38 |
| After the kill: completion p50 / p99 / max | 22 ms / 42 ms / 695 ms | 332 ms / 531 ms / 10.4 s | 283 ms / 539 ms / 11.3 s | 170 ms / 336 ms / 1.4 s |
| Backlog max, whole run | 54 | 23 | 36 | 47 |
| t_clear | 0 s | 0 s | 0 s | 0 s |
| t_drain | 0 s | 0 s | 0 s | 0 s |
| t_accept | 0 s | 0 s | 0 s | 2 s |
| t_keepup | 0 s | 1 s | 1 s | 1 s |
| Container kills | 6 | 6 | 6 | 6 |
| Re-executed steps | 0 | 0 | 0 | 2 |
| Load generator (`WORKLOAD.md` §3.1) | kept up | kept up | kept up | kept up |
| Date | 2026-12-09 | 2026-12-09 | 2026-12-09 | 2026-12-09 |

**Method, Restate, Temporal 3 nodes, Temporal 6 nodes, DBOS:** timed W4; a submission not accepted within 60 s of its scheduled time fails; every submitted request's result is fetched by collectors, for up to 30 min after its scheduled time (`WORKLOAD.md` §3.5).

### F2a: one AZ's server tier cut for 3 min

| W4, async | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| Rates, share of max | 1,388, 1,388, 1,388 workflows/s = 33,312, 33,312, 33,312 steps/s (50%, 50%, 50% of 2,775 workflows/s = 66,600 steps/s) | 24, 24, 24 workflows/s = 576, 576, 576 activities/s (50%, 50%, 50% of 48 workflows/s = 1,152 activities/s) | 45, 45, 45 workflows/s = 1,080, 1,080, 1,080 activities/s (50%, 50%, 50% of 90 workflows/s = 2,160 activities/s) | 117, 117, 117 workflows/s = 2,808, 2,808, 2,808 steps/s (50%, 50%, 50% of 234 workflows/s = 5,616 steps/s) |
| Requests scheduled (measured phases) | 1,496,137 | 25,949 | 48,590 | 126,067 |
| Completed | 1,496,137 | 25,831 | 48,094 | 118,192 |
| Failed | 0 | 118 | 496 | 7,875 |
| … not accepted within 60 s | 0 | 118 | 496 | 7,870 |
| … of those, what the collectors found later | 0 | not_completed 118 | not_completed 495, ok 1 | ok 7,870 |
| … accepted, not completed | 0 | 0 | 0 | 5 |
| Completed in more than 5 min | 0 (0%) | 0 (0%) | 0 (0%) | 17,947 (14.24%) |
| Completed in more than 10 min | 0 (0%) | 0 (0%) | 0 (0%) | 7 (<0.01%) |
| Completion time p50 / p99 / max, all measured | 25 ms / 203 ms / 19.1 s | 329 ms / 100.6 s / 127.7 s | 292 ms / 124.0 s / 168.1 s | 228 ms / 486.8 s / 699.9 s |
| Baseline, workflows/s: offered / accepted / not accepted / completed | 1,387 / 1,387 / 0 / 1,387 | 23.8 / 23.8 / 0 / 23.8 | 44.7 / 44.8 / 0 / 44.8 | 117 / 117 / 0.0 / 117 |
| Baseline, steps/s (activities/s for Temporal): offered / accepted / completed | 33,279 / 33,282 / 33,283 | 572 / 572 / 572 | 1,073 / 1,076 / 1,075 | 2,818 / 2,818 / 2,818 |
| Outage, workflows/s: offered / accepted / not accepted / completed | 1,386 / 1,386 / 0 / 1,386 | 24.1 / 23.4 / 0.7 / 23.4 | 45.4 / 42.8 / 2.7 / 42.8 | 116 / 61.4 / 43.7 / 0.5 |
| Outage, steps/s (activities/s for Temporal): offered / accepted / completed | 33,271 / 33,274 / 33,273 | 579 / 562 / 562 | 1,088 / 1,028 / 1,028 | 2,778 / 1,473 / 12.9 |
| After the return, workflows/s: offered / accepted / not accepted / completed | 1,384 / 1,384 / 0 / 1,384 | 24.1 / 24.1 / 0 / 24.1 | 44.8 / 44.9 / 0 / 44.9 | 117 / 120 / 0.0 / 135 |
| After the return, steps/s (activities/s for Temporal): offered / accepted / completed | 33,224 / 33,224 / 33,225 | 578 / 579 / 578 | 1,075 / 1,077 / 1,077 | 2,800 / 2,877 / 3,245 |
| Backlog max in the baseline, outage and after the return | 54 / 4,375 / 226 | 22 / 2,109 / 30 | 34 / 4,988 / 54 | 42 / 10,972 / 24,375 |
| Outage phase: completion p50 / p99 / max | 34 ms / 10.9 s / 18.8 s | 24.7 s / 116.6 s / 127.7 s | 50.5 s / 141.8 s / 168.1 s | 424.6 s / 523.1 s / 699.9 s |
| After the return: completion p50 / p99 / max | 25 ms / 64 ms / 3.7 s | 313 ms / 701 ms / 10.5 s | 284 ms / 502 ms / 11.3 s | 363 ms / 375.9 s / 421.1 s |
| Backlog max, whole run | 4,375 | 2,109 | 4,988 | 24,375 |
| t_clear | 0 s | 0 s | 112 s | 0 s |
| t_drain | 0 s | 0 s | 0 s | 0 s |
| t_accept | 16 s | 99 s | 100 s | 277 s |
| t_keepup | 0 s | 61 s | 87 s | 248 s |
| Re-executed steps | 48 | 1 | 12 | 105 |
| Load generator (`WORKLOAD.md` §3.1) | kept up | kept up | kept up | kept up |
| Date | 2026-12-09 | 2026-12-09 | 2026-12-09 | 2026-12-09 |

**Method, Restate, Temporal 3 nodes, Temporal 6 nodes, DBOS:** timed W4; a submission not accepted within 60 s of its scheduled time fails; every submitted request's result is fetched by collectors, for up to 30 min after its scheduled time (`WORKLOAD.md` §3.5).

### F2b: one AZ's server tier cut for the rest of the run (20 min)

| W4, async | Restate | Temporal 3 nodes | Temporal 6 nodes | DBOS |
|---|---|---|---|---|
| Rates, share of max | 1,388, 1,388 workflows/s = 33,312, 33,312 steps/s (50%, 50% of 2,775 workflows/s = 66,600 steps/s) | 24, 24 workflows/s = 576, 576 activities/s (50%, 50% of 48 workflows/s = 1,152 activities/s) | 45, 45 workflows/s = 1,080, 1,080 activities/s (50%, 50% of 90 workflows/s = 2,160 activities/s) | 117, 117 workflows/s = 2,808, 2,808 steps/s (50%, 50% of 234 workflows/s = 5,616 steps/s) |
| Requests scheduled (measured phases) | 2,078,720 | 36,083 | 67,206 | 175,291 |
| Completed | 2,078,720 | 35,944 | 66,712 | 69,633 |
| Failed | 0 | 139 | 494 | 105,658 |
| … not accepted within 60 s | 0 | 139 | 494 | 105,658 |
| … of those, what the collectors found later | 0 | not_completed 139 | not_completed 494 | ok 105,658 |
| … accepted, not completed | 0 | 0 | 0 | 0 |
| Completed in more than 5 min | 0 (0%) | 0 (0%) | 0 (0%) | 30,885 (17.62%) |
| Completed in more than 10 min | 0 (0%) | 0 (0%) | 0 (0%) | 18 (0.01%) |
| Completion time p50 / p99 / max, all measured | 50 ms / 615 ms / 14.0 s | 314 ms / 113.3 s / 168.0 s | 284 ms / 113.2 s / 154.3 s | 1.3 s / 520.2 s / 1,378.3 s |
| Baseline, workflows/s: offered / accepted / not accepted / completed | 1,382 / 1,387 / 0 / 1,387 | 23.8 / 23.8 / 0 / 23.8 | 44.7 / 44.8 / 0 / 44.8 | 117 / 117 / 0 / 117 |
| Baseline, steps/s (activities/s for Temporal): offered / accepted / completed | 33,169 / 33,279 / 33,279 | 572 / 572 / 572 | 1,073 / 1,076 / 1,075 | 2,818 / 2,819 / 2,818 |
| Outage, workflows/s: offered / accepted / not accepted / completed | 1,384 / 1,386 / 0 / 1,386 | 24.1 / 24.0 / 0.1 / 24.0 | 44.8 / 44.4 / 0.4 / 44.4 | 117 / 26.7 / 88.0 / 0.0 |
| Outage, steps/s (activities/s for Temporal): offered / accepted / completed | 33,227 / 33,255 / 33,254 | 579 / 576 / 576 | 1,074 / 1,065 / 1,065 | 2,801 / 641 / 0.5 |
| Backlog max in the baseline and outage | 51 / 4,267 | 19 / 2,550 | 30 / 4,805 | 116 / 32,028 |
| Outage phase: completion p50 / p99 / max | 59 ms / 641 ms / 13.8 s | 322 ms / 116.6 s / 168.0 s | 283 ms / 117.3 s / 154.3 s | 392.2 s / 540.4 s / 1,378.3 s |
| Backlog max, whole run | 4,267 | 2,550 | 4,805 | 34,418 |
| t_clear | 0 s | 0 s | 108 s | 1,045 s |
| t_drain | 0 s | 0 s | 160 s | 0 s |
| t_accept | 13 s | 97 s | 100 s | 1,237 s |
| t_keepup | 8 s | 83 s | 85 s | 0 s |
| Re-executed steps | 23 | 2 | 20 | 0 |
| Load generator (`WORKLOAD.md` §3.1) | kept up | kept up | kept up | kept up |
| Date | 2026-12-09 | 2026-12-09 | 2026-12-09 | 2026-12-09 |

**Method, Restate, Temporal 3 nodes, Temporal 6 nodes, DBOS:** timed W4; a submission not accepted within 60 s of its scheduled time fails; every submitted request's result is fetched by collectors, for up to 30 min after its scheduled time (`WORKLOAD.md` §3.5).


## 8. Gaps

- **The `local` profile** (NVMe) isn't part of this report.

## 9. Notes and caveats

- **Completion times are not latencies.** In S3, S4, F1 and F2 they compare the load generator's clock (the scheduled time) with the end time the workflow returns (the app's clock; for Temporal the workflow task's time). Clocks are synchronized (Amazon Time Sync); the systems take the end time at slightly different points (`WORKLOAD.md` §3.5).
- **Measured at the client.** The S and F results come from what the load generator sent and got back. System-internal state (partition leaders, history shards, replica catch-up, database primaries) isn't collected (`WORKLOAD.md` §3.4).
- **Max-search limits differ** by system and workload (§2), from max(1 s, 10 × the system's own p50 at 10 workflows/s).
- **High points** run at 75% of each system's own max, so the rates differ.
- **Re-executed steps** are step executions counted on the app pods minus steps × completed requests, read after all requests completed. In runs with failed requests they also count the steps of requests that failed at the client but ran in the system.
- **Load generator:** all 90 low, high, S and F runs in this report recorded the load-generator check (`WORKLOAD.md` §3.1); none was flagged saturated. Of the 32 max searches' 297 steps, none was flagged saturated. In 15 failing steps (DBOS) the load generator saturated only after the system had fallen behind; in 8 of them the system fell behind in its first seconds, before any CPU reading, and the send lag decided. Their checks (`loadgen-check.json`) and per-second files are in the results folder.
- Every run's per-request log and latency histograms are kept with the raw results; they are too large for this repository.
