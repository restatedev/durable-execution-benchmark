// Temporal implementation of the benchmark workloads (WORKLOAD.md).
// Workflow code runs in Temporal's deterministic sandbox: it imports only types from the activities.
import {
  allHandlersFinished,
  condition,
  continueAsNew,
  currentUpdateInfo,
  defineQuery,
  defineUpdate,
  executeChild,
  proxyActivities,
  setHandler,
  workflowInfo,
} from '@temporalio/workflow';
import type * as activities from './activities';
import type { Started, Timed } from './bench';

/** Task queue of the branch pods (W2a and W2b activities, W4 children). */
export const BRANCH_TASK_QUEUE = 'branch';

const { step, stepTimed } = proxyActivities<typeof activities>({ startToCloseTimeout: '10s' });

/**
 * W2a, W2b: the same activity on the branch pods' task queue. The SDK dispatches an activity eagerly only on the
 * workflow's own task queue, so every one of these goes through matching to a branch pod.
 */
const remote = proxyActivities<typeof activities>({ startToCloseTimeout: '10s', taskQueue: BRANCH_TASK_QUEUE });

const range = (n: number) => Array.from({ length: n }, (_, i) => i);

/** W1a, W1b: n sequential activities. */
export async function seq(n: number): Promise<string> {
  let r = '';
  for (const i of range(n)) r = await step(i);
  return r;
}

/**
 * Timed W1b (S3, S4, F1, F2: WORKLOAD.md §3.5): W1a/W1b's n sequential activities; the first (stepTimed) also returns
 * when it began, so the time is durable in that activity's result. Returns {start, end, result}: that time (the
 * worker's clock), workflow time when it had the last result (the time of that workflow task, from the history) and
 * the last activity's result.
 */
export async function seqTimed(n: number): Promise<Timed<string>> {
  const first = await stepTimed(0);
  let r = first.value;
  for (const i of range(n).slice(1)) r = await step(i);
  return { start: first.start, end: Date.now(), result: r };
}

/** W2a, W2b: n sequential activities, run by the branch pods. */
export async function seqRemote(n: number): Promise<string> {
  let r = '';
  for (const i of range(n)) r = await remote.step(i);
  return r;
}

/** W3a: 8 activities in parallel, then join. */
export async function fanout(): Promise<string[]> {
  return Promise.all(range(8).map((i) => step(i)));
}

/** W4 child: 3 sequential activities, run by the branch pods. */
export async function branchWf(i: number): Promise<string> {
  await step(i);
  await step(i);
  return step(i);
}

/** W4: 8 child workflows on the branch task queue, then join. */
export async function fanoutRemote(): Promise<string[]> {
  const parentId = workflowInfo().workflowId;
  return Promise.all(
    range(8).map((i) =>
      executeChild(branchWf, { args: [i], taskQueue: BRANCH_TASK_QUEUE, workflowId: `${parentId}-b${i}` }),
    ),
  );
}

/** Timed W4's child (S3, S4, F1, F2): the same 3 activities; the first also returns when it began. */
export async function branchTimedWf(i: number): Promise<Started<string>> {
  const first = await stepTimed(i);
  await step(i);
  return { start: first.start, value: await step(i) };
}

/**
 * Timed W4 (S3, S4, F1, F2: WORKLOAD.md §3.5): W4 with branchTimedWf. Returns the earliest child start (when its
 * first activity began, the worker's clock), the time it had all 8 results (workflow time: the time of the workflow
 * task that saw the last child complete, from the history), and the 8 results.
 */
export async function fanoutRemoteTimed(): Promise<Timed<string[]>> {
  const parentId = workflowInfo().workflowId;
  const rs = await Promise.all(
    range(8).map((i) =>
      executeChild(branchTimedWf, { args: [i], taskQueue: BRANCH_TASK_QUEUE, workflowId: `${parentId}-b${i}` }),
    ),
  );
  return { start: Math.min(...rs.map((r) => r.start)), end: Date.now(), result: rs.map((r) => r.value) };
}

/** W3b: 8 async branches of 3 sequential activities in this workflow, then join. */
export async function fanoutBranches(): Promise<string[]> {
  return Promise.all(
    range(8).map(async (i) => {
      await step(i);
      await step(i);
      return step(i);
    }),
  );
}

// ---------------------------------------------------------------------------------------------
// A1: one entity workflow per entity, ID `e-{id}`, holding 10 counters.

/** Update `incr(idx, delta)`: add delta to counter idx (0–9) and return the new value. */
export const incr = defineUpdate<number, [number, number]>('incr');

/** Query `vals`: the 10 counters, for the post-run check (not timed). */
export const valsQuery = defineQuery<number[]>('vals');

export interface EntityState {
  vals: number[];
  /** Recent update IDs and their results, carried across continue-as-new for deduplication. */
  seen: [string, number][];
}

/** How many recent update IDs are carried across continue-as-new. */
const SEEN_CARRIED = 1000;

export async function entity(state: EntityState): Promise<void> {
  const vals = state.vals;
  const seen = new Map(state.seen);

  setHandler(
    incr,
    (idx, delta) => {
      // The server deduplicates update IDs only within a run; this covers earlier runs.
      const id = currentUpdateInfo()!.id;
      const previous = seen.get(id);
      if (previous !== undefined) return previous;
      vals[idx] += delta;
      seen.set(id, vals[idx]);
      return vals[idx];
    },
    {
      validator: (idx: number, _delta: number) => {
        if (!Number.isInteger(idx) || idx < 0 || idx > 9) throw new Error('idx must be 0–9');
      },
    },
  );

  setHandler(valsQuery, () => vals);

  await condition(() => workflowInfo().continueAsNewSuggested);
  await condition(allHandlersFinished);
  await continueAsNew<typeof entity>({ vals, seen: [...seen].slice(-SEEN_CARRIED) });
}
