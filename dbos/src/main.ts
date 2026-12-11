// DBOS implementation of the benchmark workloads (WORKLOAD.md), with the standard-mode settings of DBOS.md §2.
import cluster from 'node:cluster';
import express, { type Request, type Response } from 'express';
import { DBOS, type WorkflowHandle } from '@dbos-inc/dbos-sdk';
import { KnexDataSource } from '@dbos-inc/knex-datasource';
import { type Started, type Timed, forkWorkers, serveMetrics, startedStep, step } from './bench';

const appDatabaseUrl = process.env.DBOS_DATABASE_URL ?? 'postgresql://postgres:dbos@localhost:5432/bench';
const systemDatabaseUrl =
  process.env.DBOS_SYSTEM_DATABASE_URL ?? 'postgresql://postgres:dbos@localhost:5432/bench_dbos_sys';

/** W2a, W2b, W4: the only queue. Only the branch pods dequeue it (DBOS_LISTEN_QUEUES=branch); every other process
 * dequeues nothing. */
export const BRANCH_QUEUE = 'branch';
/** Queue polling and getResult polling at 100 ms (default 1,000 ms; DBOS.md §2.1). */
const POLLING_INTERVAL_MS = 100;

const appDb = new KnexDataSource('app-db', { client: 'pg', connection: appDatabaseUrl });

const range = (n: number) => Array.from({ length: n }, (_, i) => i);

/** Awaits all promises; returns their values or throws the first failure. DBOS advises allSettled over all. */
async function settled<T>(promises: Promise<T>[]): Promise<T[]> {
  const results = await Promise.allSettled(promises);
  const failed = results.find((r) => r.status === 'rejected');
  if (failed) throw (failed as PromiseRejectedResult).reason;
  return results.map((r) => (r as PromiseFulfilledResult<T>).value);
}

/** A step (WORKLOAD.md §2.2): in-process, no I/O, returns 128 bytes. */
const stepFn = DBOS.registerStep(async (i: number) => step(i), { name: 'step' });

/** Timed W4's first step (S3, S4, F1, F2): step(i), with the time it began. */
const stepTimedFn = DBOS.registerStep(async (i: number) => startedStep(i), { name: 'stepTimed' });

/** W1a, W1b: n sequential steps. */
export const seq = DBOS.registerWorkflow(
  async (n: number) => {
    let r = '';
    for (const i of range(n)) r = await stepFn(i);
    return r;
  },
  { name: 'seq' },
);

/**
 * Timed W1b (S3, S4, F1, F2: WORKLOAD.md §3.5): W1a/W1b's n sequential steps; the first (stepTimed) also returns when it
 * began, so the time is durable in that step. Returns {start, end, result}: that time, the time it had the last
 * step's result (the app's clock; a recovery after the last step recomputes it) and the last step's result.
 */
export const seqTimed = DBOS.registerWorkflow(
  async (n: number): Promise<Timed<string>> => {
    const first = await stepTimedFn(0);
    let r = first.value;
    for (const i of range(n).slice(1)) r = await stepFn(i);
    return { start: first.start, end: Date.now(), result: r };
  },
  { name: 'seqTimed' },
);

/**
 * W2a, W2b child: one step as a durable function, run by the branch pods. The step runs in the workflow
 * itself: its result is durable as the child's recorded output, as an activity result is in Temporal's history.
 */
export const remoteStep = DBOS.registerWorkflow(async (i: number) => step(i), { name: 'remoteStep' });

/** W2a, W2b: n sequential steps, each a child on the branch queue; each result is polled before the next. */
export const seqRemote = DBOS.registerWorkflow(
  async (n: number) => {
    let r = '';
    for (const i of range(n)) {
      const handle = await DBOS.startWorkflow(remoteStep, { queueName: BRANCH_QUEUE })(i);
      r = await handle.getResult({ pollingIntervalMs: POLLING_INTERVAL_MS });
    }
    return r;
  },
  { name: 'seqRemote' },
);

/** W3a: 8 steps in parallel, then join. */
export const fanout = DBOS.registerWorkflow(async () => settled(range(8).map((i) => stepFn(i))), { name: 'fanout' });

/** W4 and W3b child: 3 sequential steps. */
export const branch = DBOS.registerWorkflow(
  async (i: number) => {
    await stepFn(i);
    await stepFn(i);
    return stepFn(i);
  },
  { name: 'branch' },
);

/** W4: 8 children on the branch queue, run by the branch pods; results polled. */
export const fanoutRemote = DBOS.registerWorkflow(
  async () => {
    const handles: WorkflowHandle<string>[] = [];
    for (const i of range(8)) handles.push(await DBOS.startWorkflow(branch, { queueName: BRANCH_QUEUE })(i));
    return settled(handles.map((h) => h.getResult({ pollingIntervalMs: POLLING_INTERVAL_MS })));
  },
  { name: 'fanoutRemote' },
);

/** Timed W4's child (S3, S4, F1, F2): the same 3 steps; the first also returns when it began. */
export const branchTimed = DBOS.registerWorkflow(
  async (i: number): Promise<Started<string>> => {
    const first = await stepTimedFn(i);
    await stepFn(i);
    return { start: first.start, value: await stepFn(i) };
  },
  { name: 'branchTimed' },
);

/**
 * Timed W4 (S3, S4, F1, F2: WORKLOAD.md §3.5): W4 with branchTimed. Returns the earliest child start, the time it
 * had all 8 results (the app's clock; a recovery after the results recomputes it) and the 8 results.
 */
export const fanoutRemoteTimed = DBOS.registerWorkflow(
  async (): Promise<Timed<string[]>> => {
    const handles: WorkflowHandle<Started<string>>[] = [];
    for (const i of range(8)) handles.push(await DBOS.startWorkflow(branchTimed, { queueName: BRANCH_QUEUE })(i));
    const rs = await settled(handles.map((h) => h.getResult({ pollingIntervalMs: POLLING_INTERVAL_MS })));
    return { start: Math.min(...rs.map((r) => r.start)), end: Date.now(), result: rs.map((r) => r.value) };
  },
  { name: 'fanoutRemoteTimed' },
);

/** W3b: 8 children without a queue: they run in this process and their results resolve in memory. */
export const fanoutLocal = DBOS.registerWorkflow(
  async () => {
    const handles: WorkflowHandle<string>[] = [];
    for (const i of range(8)) handles.push(await DBOS.startWorkflow(branch)(i));
    return settled(handles.map((h) => h.getResult()));
  },
  { name: 'fanoutLocal' },
);

/** A1: one datasource transaction; it commits together with DBOS's completion marker, so it applies once. */
const bump = appDb.registerTransaction(
  async (id: string, idx: number, delta: number) => {
    const col = idx + 1; // Postgres arrays are 1-based
    const { rows } = (await KnexDataSource.client.raw(
      'UPDATE entity SET vals[?] = vals[?] + ? WHERE id = ? RETURNING vals[?] AS v',
      [col, col, delta, id, col],
    )) as { rows: { v: string }[] };
    if (rows.length === 0) throw new Error(`unknown entity ${id}`);
    return Number(rows[0].v);
  },
  { name: 'bump' },
);

/** A1: increment counter idx of an entity; the workflow ID is the request ID. */
export const increment = DBOS.registerWorkflow(
  async (id: string, idx: number, delta: number) => bump(id, idx, delta),
  { name: 'increment' },
);

// ---------------------------------------------------------------------------------------------
// HTTP: the load generator calls these for W1–W4 and A1, with header idempotency-key = request ID (= workflow ID), and
// timed W4's start and result endpoints for the asynchronous tests (loadgen --async).

const app = express();
app.use(express.json());

/** Starts the workflow, waits for its result in-process and returns it as JSON. */
function respond<R>(res: Response, start: () => Promise<WorkflowHandle<R>>): void {
  start()
    .then((handle) => handle.getResult())
    .then(
      (result) => res.json(result),
      (err) => res.status(500).json({ error: String(err) }),
    );
}

const workflowID = (req: Request) => req.header('idempotency-key') || undefined;

/**
 * S3, S4, F1, F2 (asynchronous submission, loadgen --async): starts the workflow and answers 202 as soon as it is
 * durably started (DBOS.startWorkflow resolves after its status row is written), without waiting for its result. A
 * repeated start with the same workflow ID finds the existing workflow, so it is idempotent.
 */
function respondStarted<R>(res: Response, start: () => Promise<WorkflowHandle<R>>): void {
  start().then(
    (handle) => res.status(202).json({ workflowID: handle.workflowID }),
    (err) => res.status(500).json({ error: String(err) }),
  );
}

app.post('/w/seq/:n', (req, res) => {
  const n = Number(req.params.n);
  if (!Number.isInteger(n) || n < 1) return void res.status(400).json({ error: 'n must be a positive integer' });
  respond(res, () => DBOS.startWorkflow(seq, { workflowID: workflowID(req) })(n));
});
app.post('/w/seqRemote/:n', (req, res) => {
  const n = Number(req.params.n);
  if (!Number.isInteger(n) || n < 1) return void res.status(400).json({ error: 'n must be a positive integer' });
  respond(res, () => DBOS.startWorkflow(seqRemote, { workflowID: workflowID(req) })(n));
});
app.post('/w/fanout', (req, res) => respond(res, () => DBOS.startWorkflow(fanout, { workflowID: workflowID(req) })()));
app.post('/w/fanoutRemote', (req, res) =>
  respond(res, () => DBOS.startWorkflow(fanoutRemote, { workflowID: workflowID(req) })()),
);
app.post('/w/fanoutLocal', (req, res) =>
  respond(res, () => DBOS.startWorkflow(fanoutLocal, { workflowID: workflowID(req) })()),
);
// Timed W1b and timed W4, start only (S3, S4, F1, F2; WORKLOAD.md §3.5).
app.post('/w/seqTimed/:n/start', (req, res) => {
  const n = Number(req.params.n);
  if (!Number.isInteger(n) || n < 1) return void res.status(400).json({ error: 'n must be a positive integer' });
  respondStarted(res, () => DBOS.startWorkflow(seqTimed, { workflowID: workflowID(req) })(n));
});
app.post('/w/fanoutRemoteTimed/start', (req, res) =>
  respondStarted(res, () => DBOS.startWorkflow(fanoutRemoteTimed, { workflowID: workflowID(req) })()),
);

/** Final statuses of a workflow that failed. */
const FAILED = new Set(['ERROR', 'CANCELLED', 'MAX_RECOVERY_ATTEMPTS_EXCEEDED']);

/**
 * S3, S4, F1, F2: the result of a workflow started through a /start endpoint, for the load generator's collectors
 * (WORKLOAD.md §3.5). Reads the workflow's status; if it hasn't finished, waits up to timeoutMs (default 30 s, at most
 * 120 s; 0: no waiting) with DBOS.getResult, polling at DBOS's default interval of 1 s: the times in the result, not
 * the moment of collection, give the completion time, so a slower poll only delays collection. 200 with the result;
 * 204 if the workflow hasn't finished; 404 if DBOS doesn't know it (its start never arrived, or not yet); 422 if it
 * failed; 503 on any other error (the database during a failover, say), which the collector retries.
 */
app.get('/w/result/:id', async (req, res) => {
  const id = req.params.id;
  const t = Number(req.query.timeoutMs ?? 30000);
  const timeoutMs = Number.isFinite(t) ? Math.min(Math.max(t, 0), 120000) : 30000;
  const failed = (status: { status: string; error?: unknown }) =>
    res.status(422).json({ status: status.status, error: String(status.error ?? '') });
  try {
    const status = await DBOS.getWorkflowStatus(id);
    if (!status) return void res.status(404).json({ error: 'unknown workflow' });
    if (FAILED.has(status.status)) return void failed(status);
    if (status.status !== 'SUCCESS' && timeoutMs === 0) return void res.status(204).end();
    const result = await DBOS.getResult(id, { timeoutSeconds: timeoutMs / 1000, pollingIntervalMs: 1000 });
    if (result === null) return void res.status(204).end();
    res.json(result);
  } catch (err) {
    // getResult throws the workflow's own error if it failed while we waited
    const status = await DBOS.getWorkflowStatus(id).catch(() => null);
    if (status && FAILED.has(status.status)) return void failed(status);
    res.status(503).json({ error: String(err) });
  }
});

app.post('/counter/:entity/add', (req, res) => {
  const { idx, delta } = (req.body ?? {}) as { idx?: unknown; delta?: unknown };
  if (!Number.isInteger(idx) || (idx as number) < 0 || (idx as number) > 9 || !Number.isInteger(delta)) {
    return void res.status(400).json({ error: 'expected { idx: 0–9, delta: integer }' });
  }
  respond(res, () =>
    DBOS.startWorkflow(increment, { workflowID: workflowID(req) })(req.params.entity, idx as number, delta as number),
  );
});

// ---------------------------------------------------------------------------------------------

/**
 * The queues this process dequeues (DBOS `listenQueues`): DBOS_LISTEN_QUEUES, a comma-separated list; unset or empty =
 * none. DBOS polls only these (plus its own internal queue), so a process never polls a queue its workflows don't use:
 * the branch pods (W2a, W2b, W4) set `branch`, every other process runs no queued workflows and dequeues nothing.
 */
function listenQueues(): string[] {
  const v = process.env.DBOS_LISTEN_QUEUES ?? '';
  return v
    .split(',')
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

/**
 * Executor ID: DBOS_EXECUTOR_ID, else the pod name, which is stable in a StatefulSet (DBOS.md §1). With
 * NODE_PROCESSES=n (node:cluster), process k of the pod uses `<pod name>-<k>`: every process is its
 * own executor, and a restarted pod's processes recover their own workflows under the same IDs.
 */
function executorID(): string | undefined {
  const base = process.env.DBOS_EXECUTOR_ID ?? process.env.POD_NAME;
  return base && cluster.isWorker ? `${base}-${cluster.worker?.id}` : base;
}

async function main() {
  DBOS.setConfig({
    name: 'bench',
    // One fixed version on all pods: recovery and dequeueing only pick up workflows of the same version.
    applicationVersion: process.env.DBOS_APP_VERSION ?? 'bench-1',
    // StatefulSet pod name: a stable executor ID, so a restarted pod recovers its own workflows (DBOS.md §1).
    executorID: executorID(),
    systemDatabaseUrl,
    // The system database is migrated by a separate job (npm run migrate).
    runMigrations: false,
    listenQueues: listenQueues(),
  });
  await DBOS.launch();
  // DBOS logs "Listening to N queues" at launch, before the queue below is registered, so it reads the same on every
  // pod; this line states what the process dequeues (dbos.sh verify checks it).
  DBOS.logger.info(`dequeues: ${listenQueues().join(',') || 'none'}`);
  // Queues persist their configuration in the system database, so they are registered after launch.
  await DBOS.registerQueue(BRANCH_QUEUE, { minPollingIntervalMs: POLLING_INTERVAL_MS });

  const port = Number(process.env.PORT ?? 3000);
  app.listen(port, () => DBOS.logger.info(`listening on ${port}`));
}

if (forkWorkers()) {
  main().catch((err) => {
    console.error(err);
    process.exit(1);
  });
}
serveMetrics();
