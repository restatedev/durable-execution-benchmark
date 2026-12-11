# DBOS: workloads

How DBOS implements the benchmark definition in `../WORKLOAD.md`. The sections follow `../WORKLOAD.md` §2.4.
- **Setup and configuration:** `DBOS.md`.
- **Implementation:** `src/` (app), `setup/` (deployment), `../loadgen/target_dbos.go` (client).

## 1. Execution model

| | |
|---|---|
| Primitive | DBOS workflows (`DBOS.registerWorkflow`) with steps (`DBOS.registerStep`). Sub-workflows are child workflows, on a queue where they must run on other pods. A1 uses a datasource transaction on an app table |
| Durable step | A step writes its checkpoint to the system database before returning |
| Request ID | The workflow ID |
| Client | The load generator talks to the app pods over HTTP/1.1. For W1–W4 and A1, the app's HTTP handler starts the workflow and waits for its result in-process (`getResult`) |
| App pods | StatefulSets, so each pod keeps its name and its executor IDs, `<pod name>-<process>` (`DBOS.md` §1). A killed container restarts in the same pod and recovers its own executor's pending workflows at launch (F1) |
| Queue `branch` | The children of W2a, W2b and W4. Branch pods set `listenQueues: ['branch']` and every other app pod (the parents, and every pod in the other workloads' layout) `listenQueues: []`, so only branch pods dequeue them and no other process polls a queue. Queue polling and `getResult` polling every 100 ms (`DBOS.md` §2.1) |

## 2. W1: inline steps (W1a, W1b)

Workflow `seq` with N steps, started by the app's HTTP handler, which waits for the result in-process.

## 3. W2: activities (W2a, W2b)

Workflow `seqRemote` enqueues child workflow `remoteStep(i)` on queue `branch` and awaits its result (`getResult`, polled every 100 ms) before it enqueues the next. The child's recorded output is the durable result.

## 4. W3, W4: parallel steps and sub-workflows (W3a, W3b, W4)

| | Implementation |
|---|---|
| W3a | Workflow `fanout`: 8 steps and `Promise.allSettled` |
| W3b | Workflow `fanoutLocal`: 8 × `DBOS.startWorkflow(branch)(i)` with no queue, so the children run in the parent's process. Each child is a separate workflow record; Restate and Temporal run W3b's branches inside one execution |
| W4 | Workflow `fanoutRemote`: 8 children (`branch`, 3 steps each) enqueued on queue `branch`. The parent awaits the 8 handles with `getResult()` |

## 5. A1: actor writes with hot actor subset

- **Implementation:** app table `entity(id, vals bigint[10])`. Per request, a workflow with `workflowID` = request ID runs one datasource transaction: `UPDATE … SET vals[i] = vals[i] + d … RETURNING`.
  - The transaction commits together with DBOS's completion marker, which makes it exactly-once.
  - Postgres row locks serialize updates per actor.
- **Preload:** the preload calls return after the write, so the preload is processed when they return.
- **Extra metric:** Postgres lock waits.

## 6. Asynchronous submission (S3, S4, F1, F2)

- **Timed W4:** workflow `fanoutRemoteTimed` enqueues 8 children `branchTimed` on queue `branch`. Each child's first step, `stepTimed`, returns the time it began with its value. Timed W1b is `seqTimed`.
- **`end`:** the app's clock when the workflow returns.
- **Submission:** the start endpoint `POST /w/fanoutRemoteTimed/start` (timed W1b: `POST /w/seqTimed/<n>/start`) calls `DBOS.startWorkflow` with workflow ID = request ID and answers once the workflow is recorded. A repeated start with the same ID finds the existing workflow.
- **Collection:** the app endpoint `GET /w/result/<id>`.
  - It reads the workflow's status first. If the workflow hasn't finished, it waits up to the collector's timeout with `DBOS.getResult`, which polls the status once a second (DBOS's default).
  - Answers: 200 with the result; 204 if the workflow hasn't finished; 404 if DBOS doesn't know it (its start never arrived, or not yet); 422 if it failed (`ERROR`, `CANCELLED`, `MAX_RECOVERY_ATTEMPTS_EXCEEDED`); 503 on any other error, such as the database during a failover, which the collector retries.
  - **Looking once without waiting:** the same endpoint with timeout 0.

## 7. S2: retention

S2 runs like every other run (`../WORKLOAD.md` §8): without Conductor nothing deletes workflows (`DBOS.md` §1), so nothing is deleted during the 2 h run, and request IDs (workflow IDs) stay deduplicated for the whole run.

## 8. S4

DBOS doesn't run S4 (`../SETUP.md` §4). All its writes go to one Postgres primary, and the open-source stack has no way to add write capacity on new nodes (`DBOS.md` §2.3).

## 9. F2: the fault

- **Node taken down:** the node of the Postgres primary at t0, in whichever AZ it is. Losing a standby would barely matter: commits still reach the other standby, which satisfies the quorum.
- **A repeated submission** after a cut finds the existing workflow by its ID.
- **Connections:** the load generator talks to the app pods, which the fault doesn't touch, so no load generator connection goes silent and no pings are needed (`../WORKLOAD.md` §12).
- **The app's connections to the database** decide how DBOS gets through the outage:
  - Each app process reaches the primary through its system-database pool (10 connections, DBOS's default `systemDatabasePoolSize`, DS `system_database.ts` `DEFAULT_POOL_SIZE`) and the `postgres` Service. Everything DBOS does goes through it: the status row that accepts a submission, the workflows' steps, the queue polling and the collection.
  - At t0 the primary goes silent without closing anything. A connection with a query in flight retransmits it and waits. node-postgres and DBOS set no TCP keepalive and no query timeout (node-postgres 8.23 `lib/defaults.js`, `lib/client.js`; DBOS passes neither), so only the kernel ends the wait: after about 15.5 min (its retransmission timeout, `tcp_retries2` = 15), within F2b's 20 minutes, or in F2a when the node returns and answers the next retransmission with a reset, because the killed process's connections no longer exist. DBOS then retries on a new connection (backoff from 1 s up to 60 s), which reaches the new primary.
  - Patroni promotes a standby after about 24–36 s (`DBOS.md` §2.3), so the database takes commits again long before that. A process whose connections are all stuck can't reach it: the pool opens no new connection while all 10 are in use, and a request waiting for one times out after 10 s and is retried.
  - TCP keepalive alone wouldn't end the wait: Linux sends no keepalive probes on a connection with unacknowledged data, and a connection with a query in flight usually has some, because the server acknowledges a quick query together with its answer.
- **What F2 measures for DBOS:** how long the app processes' database connections stay stuck, not how long Patroni takes to promote a standby.
  - A cut can't move a submission off a stuck connection. The app's handler doesn't stop when the load generator's connection closes, and keeps waiting on its database connection. The resend reaches an app process that is stuck the same way. A stalled submission reaches the app at most four times: the first attempt and three cuts.
  - A submission that waits longer than 60 s is not accepted (`../WORKLOAD.md` §3.5), although the app still completes the start once its connection fails and DBOS retries it, so the workflow usually runs (what the collectors found shows it).
  - Collection goes through the same pools and waits too. Completion times don't depend on it: they are measured from the workflow's `end`.
- **Left at the defaults:** the pings are a setting of the benchmark's client. The system's own connections keep their defaults, including failover detection (`../SETUP.md` §2), as Restate's and Temporal's internal connections do. DBOS's docs give no keepalive or timeout guidance for its connections (`DBOS.md` §2.3).

## Appendix: code sketch

The implementation in `src` is the reference; the timed variants are in `main.ts`. `step(i)` returns 128 bytes.

```ts
import { DBOS } from "@dbos-inc/dbos-sdk";

// Standard mode (DBOS.md §1–2): StatefulSet pods, so the pod name is a stable executor ID
DBOS.setConfig({ name: "bench", applicationVersion: "bench-1", executorID: process.env.POD_NAME,
  systemDatabaseUrl: process.env.DBOS_SYSTEM_DATABASE_URL, runMigrations: false });

const s = DBOS.registerStep(async (i: number) => step(i), { name: "step" });

// W1a/W1b
export const seq = DBOS.registerWorkflow(async (n: number) => {
  let r = ""; for (let i = 0; i < n; i++) r = await s(i); return r;
}, { name: "seq" });

// W3a
export const fanout = DBOS.registerWorkflow(async () =>
  Promise.allSettled([...Array(8).keys()].map((i) => s(i))), { name: "fanout" });

// W4 / W3b child
export const branch = DBOS.registerWorkflow(async (i: number) => {
  await s(i); await s(i); return s(i);
}, { name: "branch" });

// W4: branch pods: DBOS.setConfig({ ..., listenQueues: ["branch"] }); parent pods: listenQueues: []
await DBOS.registerQueue("branch", { minPollingIntervalMs: 100 });   // DBOS.md §2.1
export const fanoutRemote = DBOS.registerWorkflow(async () => {
  const hs = [];
  for (let i = 0; i < 8; i++) hs.push(await DBOS.startWorkflow(branch, { queueName: "branch" })(i));
  return Promise.allSettled(hs.map((h) => h.getResult({ pollingIntervalMs: 100 })));   // DBOS.md §2.1
}, { name: "fanoutRemote" });

// W2a/W2b: each step a child on queue "branch"; its result is polled before the next starts
export const remoteStep = DBOS.registerWorkflow(async (i: number) => step(i), { name: "remoteStep" });
export const seqRemote = DBOS.registerWorkflow(async (n: number) => {
  let r = "";
  for (let i = 0; i < n; i++)
    r = await (await DBOS.startWorkflow(remoteStep, { queueName: "branch" })(i)).getResult({ pollingIntervalMs: 100 });
  return r;
}, { name: "seqRemote" });

// W3b: same children, no queue: they run in this process and resolve in memory
export const fanoutLocal = DBOS.registerWorkflow(async () => {
  const hs = [];
  for (let i = 0; i < 8; i++) hs.push(await DBOS.startWorkflow(branch)(i));
  return Promise.allSettled(hs.map((h) => h.getResult()));
}, { name: "fanoutLocal" });

// A1: app table + exactly-once datasource transaction
const bump = ds.registerTransaction(async (id: string, idx: number, d: number) => {
  const { rows } = await ds.client.query(
    "UPDATE entity SET vals[$2] = vals[$2] + $3 WHERE id = $1 RETURNING vals[$2] AS v", [id, idx + 1, d]);
  return rows[0].v;
}, { name: "bump" });
export const increment = DBOS.registerWorkflow(
  async (id: string, idx: number, d: number) => bump(id, idx, d), { name: "increment" });
// HTTP handler: DBOS.startWorkflow(increment, { workflowID: requestId })(id, idx, d), then getResult()
```
