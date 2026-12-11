# Temporal: benchmark application

The Temporal implementation of the workloads in `../WORKLOAD.md`. It was created from Temporal's `hello-world` sample (`npx @temporalio/create@1.25.0 --sample hello-world --sdk-version 1.25.0`) and uses TS SDK 1.25.0, against Temporal Server 1.32.2.

| Workflow / activity | Workload | Task queue |
|---|---|---|
| `seq(n)` | W1a, W1b (`n` = 3 or 10) | `w` |
| `seqTimed(n)` | Timed W1b (S3, S4; `../WORKLOAD.md` §3.5): W1b's activities; the first (`stepTimed`) also returns when it began, so the time is durable in that activity's result | `w` |
| `seqRemote(n)` | W2a, W2b (`n` = 3 or 10): the workflow runs on `w`, its activities on `branch`, so they are never eager | `w`, `branch` |
| `fanout()` | W3a | `w` |
| `fanoutRemote()` → 8 × `branchWf(i)` | W4: the parent runs on `w`, the children on `branch` | `w`, `branch` |
| `fanoutRemoteTimed()` → 8 × `branchTimedWf(i)` | Timed W4 (F1, F2; `../WORKLOAD.md` §3.5): W4 whose children's first activity (`stepTimed`) also returns when it began, so the time is durable in that activity's result | `w`, `branch` |
| `fanoutBranches()` | W3b: 8 async branches in one workflow | `w` |
| `entity(state)` with update `incr(idx, delta)` and query `vals` | A1, via Update-with-Start, workflow ID = actor ID (`e-<n>`), update ID = request ID; `vals` serves the post-run check | `entities` |

**Timed workflows' result:** `{start, end, result}` (Unix ms): `start` is when the first activity began (timed W4: the earliest child's), on the worker's clock; `end` is workflow time when the workflow had its last result (the time of that workflow task, read from the history, so a replay gives the same value); `result` is the plain workload's. The load generator's collectors read it in S3, S4, F1 and F2.

The load generator talks to the Temporal frontend directly.

## Run

```sh
npm ci && npm run build                 # compiles and prebuilds the workflow bundle (lib/workflow-bundle.js)
TASK_QUEUE=w node lib/worker.js         # one worker process polls one task queue
npm run smoke                           # runs every workload once; needs workers on w, branch and entities
```

| Variable | Default | Meaning |
|---|---|---|
| `TEMPORAL_ADDRESS` | `localhost:7233` | Frontend address |
| `TEMPORAL_NAMESPACE` | `default` | Namespace |
| `TASK_QUEUE` | `w` | The task queue this process polls: `w`, `branch` (branch pods: W4's children, W2a/W2b's activities) or `entities` (A1) |
| `METRICS_PORT` | `9464` | Prometheus `/metrics`, with `bench_step_executions_total` |
| `NODE_PROCESSES` | `1` | Worker processes per pod (`node:cluster`), each with one Worker; the primary process serves the merged metrics |
| `POD_NAME` | host name | Pod label on metrics |
| `STEP_COUNTER_DIR` | unset: off | F1 (../WORKLOAD.md §11): each process also writes its step count to `<dir>/<hostname>-<pid>-<start ms>` on every step, so the count survives a SIGKILL and a container restart; the harness sums the files |

**Worker options:** autoscaling pollers and a prebuilt bundle; everything else is at SDK defaults (`TEMPORAL.md` §2). Each process runs one worker, so the per-worker defaults (slots, workflow cache sized from the heap) apply as shipped.

`src/bench.ts` is shared with `../restate` and `../dbos` and is identical in all three.
