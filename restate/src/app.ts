// Restate implementation of the benchmark workloads (WORKLOAD.md).
// Plain services for every workload except A1, which uses a Virtual Object (WORKLOAD_RESTATE.md §1).
import * as http2 from "node:http2";
import * as restate from "@restatedev/restate-sdk";
import * as co from "@restatedev/restate-sdk-gen";
import { type Started, type Timed, forkWorkers, serveMetrics, startedStep, step } from "./bench";

const range = (n: number) => Array.from({ length: n }, (_, i) => i);

/** A timed workflow's last step: step(i), with the time it ended (Unix ms), durable as the step's result. */
interface Finished<T> {
  end: number;
  value: T;
}
function finishedStep(i: number): Finished<string> {
  const value = step(i);
  return { end: Date.now(), value };
}

/** A timed branch's result: its value, when its first step began and when its last step ended. */
type StartedFinished<T> = Started<T> & { end: number };

/** Service Branch, served by its own deployment (the branch pods). */
export const branch = restate.service({
  name: "Branch",
  handlers: {
    /** W4's sub-workflow: 3 sequential steps. */
    run: async (ctx: restate.Context, i: number): Promise<string> => {
      await ctx.run("1", () => step(i));
      await ctx.run("2", () => step(i));
      return ctx.run("3", () => step(i));
    },

    /**
     * Timed W4's branch (S3, S4, F1, F2): the same 3 steps; the first also returns when it began, the last when it
     * ended, so both times are durable in steps (see seqTimed).
     */
    runTimed: async (ctx: restate.Context, i: number): Promise<StartedFinished<string>> => {
      const first = await ctx.run("1", () => startedStep(i));
      await ctx.run("2", () => step(i));
      const last = await ctx.run("3", () => finishedStep(i));
      return { start: first.start, end: last.end, value: last.value };
    },

    /**
     * W2a, W2b: one step as a durable function. The step runs in the handler itself: its result is
     * durable as the call's result in the caller's journal, as an activity result is in Temporal's history.
     */
    step: async (_ctx: restate.Context, i: number): Promise<string> => step(i),
  },
});

/**
 * W2a, W2b, W4: the client for Branch calls. A scoped request calls Branch in its own scope, so parent and children
 * share a partition (RESTATE.md §1); an unscoped request (load generator without `--restate-scope request`) calls
 * Branch unscoped.
 */
const branchClient = (ctx: restate.Context) => {
  const scope = ctx.request().scope;
  return scope ? ctx.scope(scope).serviceClient(branch) : ctx.serviceClient(branch);
};

/** W3b branch: 3 sequential steps as a durable coroutine. */
const branchOp = (i: number) =>
  co.gen(function* () {
    yield* co.run(async () => step(i), { name: `b${i}-1` });
    yield* co.run(async () => step(i), { name: `b${i}-2` });
    return yield* co.run(async () => step(i), { name: `b${i}-3` });
  });

export const w = restate.service({
  name: "W",
  handlers: {
    /** W1a, W1b: n sequential steps. */
    seq: async (ctx: restate.Context, n: number): Promise<string> => {
      let r = "";
      for (const i of range(n)) r = await ctx.run(`s${i}`, () => step(i));
      return r;
    },

    /**
     * Timed W1b (S3, S4, F1, F2: WORKLOAD.md §3.5): W1a/W1b's n sequential steps (n ≥ 2); the first also returns when
     * it began, the last when it ended, so both times are durable in those steps. Returns {start, end, result}.
     * Restate checks a replayed handler's result against the journaled one, so `end` must not be read outside a
     * step: an invocation replayed after its result was written (e.g. after a leader change) would then fail with a
     * journal mismatch (RT0016) on every retry.
     */
    seqTimed: async (ctx: restate.Context, n: number): Promise<Timed<string>> => {
      if (n < 2) throw new restate.TerminalError("seqTimed needs at least 2 steps");
      const first = await ctx.run("s0", () => startedStep(0));
      for (const i of range(n - 1).slice(1)) await ctx.run(`s${i}`, () => step(i));
      const last = await ctx.run(`s${n - 1}`, () => finishedStep(n - 1));
      return { start: first.start, end: last.end, result: last.value };
    },

    /** W2a, W2b: n sequential steps, each a call to service Branch, which runs on the branch pods. */
    seqRemote: async (ctx: restate.Context, n: number): Promise<string> => {
      let r = "";
      for (const i of range(n)) r = await branchClient(ctx).step(i);
      return r;
    },

    /** W3a: 8 single steps in parallel, then join. */
    fanout: async (ctx: restate.Context): Promise<string[]> =>
      restate.RestatePromise.all(range(8).map((i) => ctx.run(`s${i}`, () => step(i)))),

    /** W4: 8 calls to service Branch, which runs on the branch pods, then join. */
    fanoutRemote: async (ctx: restate.Context): Promise<string[]> =>
      restate.RestatePromise.all(range(8).map((i) => branchClient(ctx).run(i))),

    /**
     * Timed W4 (S3, S4, F1, F2: WORKLOAD.md §3.5): W4 with Branch.runTimed. Returns the earliest branch start, the
     * latest branch end (both durable in the branches' steps, see seqTimed) and the 8 results.
     */
    fanoutRemoteTimed: async (ctx: restate.Context): Promise<Timed<string[]>> => {
      const rs = await restate.RestatePromise.all(range(8).map((i) => branchClient(ctx).runTimed(i)));
      return {
        start: Math.min(...rs.map((r) => r.start)),
        end: Math.max(...rs.map((r) => r.end)),
        result: rs.map((r) => r.value),
      };
    },

    /** W3b: 8 three-step branches as durable coroutines in this invocation, then join. */
    fanoutCo: async (ctx: restate.Context): Promise<string[]> =>
      co.execute(
        ctx,
        co.gen(function* () {
          return yield* co.all(range(8).map((i) => co.spawn(branchOp(i))));
        }),
      ),
  },
});

/** A1: one Virtual Object per entity, keyed by entity ID, holding counters c0–c9. */
export const counter = restate.object({
  name: "Counter",
  handlers: {
    /** Preload (not timed): set all 10 counters. */
    init: async (ctx: restate.ObjectContext, vals: number[]): Promise<void> => {
      if (!Array.isArray(vals) || vals.length !== 10) throw new restate.TerminalError("expected 10 values");
      vals.forEach((v, i) => ctx.set(`c${i}`, v));
    },

    /** Increment counter idx (0–9) by delta and return the new value. */
    add: async (ctx: restate.ObjectContext, req: { idx: number; delta: number }): Promise<number> => {
      if (!Number.isInteger(req.idx) || req.idx < 0 || req.idx > 9) throw new restate.TerminalError("idx must be 0–9");
      const key = `c${req.idx}`;
      const value = ((await ctx.get<number>(key)) ?? 0) + req.delta;
      ctx.set(key, value);
      return value;
    },

    /** Post-run check (not timed): read all 10 counters. A shared handler, so it doesn't queue behind add. */
    get: restate.handlers.object.shared(async (ctx: restate.ObjectSharedContext): Promise<number[]> => {
      const vals: number[] = [];
      for (let i = 0; i < 10; i++) vals.push((await ctx.get<number>(`c${i}`)) ?? 0);
      return vals;
    }),
  },
});

// Which services this process serves: the branch pods serve only Branch (W2a, W2b, W4), the other pods the rest.
const SERVICES: Record<string, restate.ServiceDefinition<string, unknown> | restate.VirtualObjectDefinition<string, unknown>> = {
  W: w,
  Branch: branch,
  Counter: counter,
};
const names = (process.env.RESTATE_SERVICES ?? "W,Counter").split(",").map((s) => s.trim());
const unknown = names.filter((n) => !(n in SERVICES));
if (unknown.length > 0) throw new Error(`unknown service(s) in RESTATE_SERVICES: ${unknown.join(", ")}`);

// NODE_PROCESSES > 1: one event loop per process, the primary only forks and serves /metrics (bench.ts).
// The HTTP/2 server keeps Node's defaults; the Restate server caps the streams per connection at 8, its default (`worker.invoker.http2-streams-per-connection-limit`).
if (forkWorkers()) {
  const server = http2.createServer(restate.createEndpointHandler({ services: names.map((n) => SERVICES[n]) }));
  server.listen(Number(process.env.PORT ?? 9080));
}
serveMetrics();
