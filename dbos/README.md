# DBOS: benchmark application

The DBOS implementation of the workloads in `../WORKLOAD.md`. It was created from the DBOS Knex template (`npx @dbos-inc/create -t dbos-knex`) and uses DBOS Transact TS 5.7.0 with `@dbos-inc/knex-datasource` 5.7.0, against PostgreSQL 18.

| HTTP endpoint | Workload | Workflow |
|---|---|---|
| `POST /w/seq/:n` | W1a, W1b (`n` = 3 or 10) | `seq` |
| `POST /w/seqRemote/:n` | W2a, W2b (`n` = 3 or 10): each step is a child on queue `branch`, dequeued by the branch pods; each result polled every 100 ms before the next child starts | `seqRemote` → `remoteStep` |
| `POST /w/fanout` | W3a | `fanout` |
| `POST /w/fanoutRemote` | W4: 8 children on queue `branch`, dequeued by the branch pods; results polled every 100 ms | `fanoutRemote` → `branch` |
| `POST /w/seqTimed/<n>/start` | Timed W1b (S3, S4; `../WORKLOAD.md` §3.5), start only: W1b's steps, the first (`stepTimed`) also returning when it began, so the time is durable in that step. The workflow returns `{start, end, result}`: that time, the time it had the last result (Unix ms, the app's clock) and the last step's result | `seqTimed` |
| `POST /w/fanoutRemoteTimed/start` | Timed W4 (F1, F2; `../WORKLOAD.md` §3.5), start only: W4 with children `branchTimed`, whose first step (`stepTimed`) also returns when it began, so the time is durable in that step. The workflow returns `{start, end, result}`: the earliest child start, the time it had all 8 results (Unix ms, the app's clock) and the 8 results | `fanoutRemoteTimed` → `branchTimed` |
| `POST /w/fanoutLocal` | W3b: 8 children started without a queue, in this process | `fanoutLocal` → `branch` |
| `POST /counter/:entity/add` with `{ "idx", "delta" }` | A1: one datasource transaction on table `entity` | `increment` |

The `idempotency-key` header becomes the workflow ID, which deduplicates retries. The HTTP handler waits for the result in-process.

**Start only** (S3, S4, F1, F2: `loadgen --async`): `POST /w/seqTimed/<n>/start` and `POST /w/fanoutRemoteTimed/start` answer 202 with `{"workflowID": …}` once the workflow is durably started (`DBOS.startWorkflow` resolves after the workflow's status row is written), without waiting for the result; a repeated start with the same ID finds the existing workflow.

**Results of started workflows** (S3, S4, F1, F2: the load generator's collectors): `GET /w/result/<workflow ID>?timeoutMs=<ms>` reads the workflow's status and, if it hasn't finished, waits up to `timeoutMs` (default 30 s, at most 120 s; 0: no waiting) with `DBOS.getResult`, polling at DBOS's default interval of 1 s. It answers 200 with the result, 204 if the workflow hasn't finished, 404 if DBOS doesn't know it (its start never arrived, or not yet), 422 if it failed (`ERROR`, `CANCELLED`, `MAX_RECOVERY_ATTEMPTS_EXCEEDED`), and 503 on any other error. The result's times, not the moment of collection, give the completion time, so the slower poll only delays collection.

## Run

```sh
npm ci && npm run build
npm run migrate                                  # DBOS system database (dbos schema) and app tables (knex)
node dist/main.js                                # HTTP on :3000; dequeues nothing (W1, W3 and A1, and the W2a, W2b and W4 parents)
DBOS_LISTEN_QUEUES=branch PORT=3001 DBOS_EXECUTOR_ID=branch-0 node dist/main.js   # W2a, W2b, W4: dequeues `branch`
```

| Variable | Default | Meaning |
|---|---|---|
| `DBOS_SYSTEM_DATABASE_URL` | `postgresql://postgres:dbos@localhost:5432/bench_dbos_sys` | DBOS system database |
| `DBOS_DATABASE_URL` | `postgresql://postgres:dbos@localhost:5432/bench` | App database (table `entity`, datasource transactions) |
| `DBOS_LISTEN_QUEUES` | unset: none | Comma-separated queues this process dequeues; unset or empty means none, so a process polls only the queues it names (the branch pods: `branch`) |
| `NODE_PROCESSES` | `1` | Processes per pod (`node:cluster`); process k uses executor ID `<POD_NAME>-<k>`; the primary process serves the merged metrics |
| `POD_NAME` | host name | Executor ID (stable in a StatefulSet; with `NODE_PROCESSES`, plus `-<k>`), pod label on metrics |
| `DBOS_EXECUTOR_ID` | `POD_NAME` | Overrides the executor ID |
| `DBOS_APP_VERSION` | `bench-1` | Application version, the same on all pods |
| `PORT` | `3000` | HTTP port |
| `METRICS_PORT` | `9464` | Prometheus `/metrics`, with `bench_step_executions_total` |
| `STEP_COUNTER_DIR` | unset: off | F1 (../WORKLOAD.md §11): each process also writes its step count to `<dir>/<hostname>-<pid>-<start ms>` on every step, so the count survives a SIGKILL and a container restart; the harness sums the files |

**Settings:** the standard-mode settings of `DBOS.md` §2 are in `src/main.ts`:
- a fixed `applicationVersion`;
- the executor ID from the pod name;
- `runMigrations: false`;
- 100 ms queue and `getResult` polling.

**A1 preload:** 1M rows in `entity`, inserted before the run and not timed. For example: `INSERT INTO entity SELECT 'e-' || g, array_fill(0::bigint, ARRAY[10]) FROM generate_series(1, 1000000) g`.

`src/bench.ts` is shared with `../restate` and `../temporal` and is identical in all three.
