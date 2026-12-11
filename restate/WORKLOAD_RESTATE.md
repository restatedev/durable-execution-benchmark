# Restate: workloads

How Restate implements the benchmark definition in `../WORKLOAD.md`. The sections follow `../WORKLOAD.md` §2.4.
- **Setup and configuration:** `RESTATE.md`.
- **Implementation:** `src/` (app), `setup/` (deployment), `../loadgen/target_restate.go` (client).

## 1. Execution model

| | |
|---|---|
| Primitive | Plain services (`restate.service`) for every workload except A1. They aren't Restate workflows (`restate.workflow`). A1 uses a Virtual Object (`restate.object`), keyed by actor |
| Durable step | `ctx.run`. It resolves only after the server acknowledges the entry, so the step's result is durable before the next step starts |
| Request ID | The idempotency key (`idempotency-key` header). A repeated call or send with the same key finds the first invocation |
| Scopes | W1–W4 requests are scoped calls (`/restate/scope/{scope}/call/W/…`), one scope per request, so requests spread evenly over the partitions. W4's `Branch` calls, and W2a's and W2b's, run in the request's scope (`RESTATE.md` §1) |
| Client | The ingress, over HTTP/2 without TLS (h2c, the protocol the operator declares for the ingress port). 32 connections per load generator instance, each opened through the Kubernetes Service, which picks a pod per connection, used round-robin. Pings after 30 s without a frame from the server, and a connection closes after 15 s without an answer (gRPC's defaults); F2 uses 10 s and 2 s (§9) |
| App pods | `restate.serve` endpoints behind ClusterIP Services, registered by URL. `Branch` is a separate service with its own Deployment on the branch pods, registered as its own Restate deployment |

## 2. W1: inline steps (W1a, W1b)

Handler `W/seq`: N `ctx.run` calls in sequence.

## 3. W2: activities (W2a, W2b)

Handler `W/seqRemote` calls `Branch.step(i)` N times in sequence, in the request's scope. `Branch.step` returns the step's result, which is durable as the call's result in the caller's journal. `Branch` runs on the branch pods.

## 4. W3, W4: parallel steps and sub-workflows (W3a, W3b, W4)

| | Implementation |
|---|---|
| W3a | Handler `W/fanout` runs `RestatePromise.all` over 8 `ctx.run` calls. This uses the standard SDK, which Restate recommends for parallel single steps |
| W3b | Handler `W/fanoutCo` runs durable coroutines (`@restatedev/restate-sdk-gen`): `execute(ctx, gen(...))`, 8 × `spawn(branch(i))`, then `all`. Each branch runs 3 `run` steps in sequence, inside the one invocation |
| W4 | Handler `W/fanoutRemote` calls `Branch.run` 8 times, in the request's scope, and joins with `RestatePromise.all`. Each `Branch.run` runs 3 `ctx.run` steps |

## 5. A1: actor writes with hot actor subset

- **Implementation:** Virtual Object `Counter`, with exclusive handler `add` and state keys `c0`–`c9`, called through the ingress (`/Counter/{entity}/add`) with `idempotency-key` = request ID. The object's exclusive handler serializes updates per actor.
- **Preload:** the preload calls return after the write, so the preload is processed when they return.

## 6. Asynchronous submission (S3, S4, F1, F2)

- **Timed W4:** handler `W/fanoutRemoteTimed` calls `Branch.runTimed` 8 times in the request's scope. Timed W1b is `W/seqTimed`.
- **`start`:** each branch's first `ctx.run` returns the time it began with its value.
- **`end`:** taken inside the last step. Each branch's last `ctx.run` returns the time it ended with its value, and the parent returns the latest of the 8.
  - **Why inside a step:** Restate checks a replayed handler's result against the recorded one. A time read outside a step would make an invocation that is replayed after its result was recorded, for example after a leader change, fail on every retry.
  - **Effect:** Restate's `end` comes slightly earlier than the other systems': before the last step's result is recorded, and before the parent receives the last branch result.
- **Submission:** a scoped send, `/restate/scope/{scope}/send/W/fanoutRemoteTimed`, with the idempotency key. The ingress answers 202 with the invocation ID once the invocation is accepted. A repeated send finds the same invocation (status `PreviouslyAccepted`).
- **Collection:**
  - **Waiting:** an accepted request by its invocation ID (`GET /restate/attach/<id>`). A request whose send got no answer by its idempotency key and scope (`POST /restate/attach` with the invocation target), since the send may still have reached Restate.
  - **Looking once without waiting:** `/restate/output`, which answers 470 while the invocation runs.
  - **A failed invocation:** its error is marked as the invocation's own (`x-restate-error-source: invocation`). Other errors come from the ingress and are retried.

## 7. S2: retention

S2 runs at the defaults, like every other run (`../WORKLOAD.md` §8): `default-journal-retention` and `default-idempotency-retention` are 1 d. No completed invocation reaches them during the 2 h run, so nothing is deleted, and request IDs stay deduplicated for the whole run.

Source: Restate v1.8.2-rc.1 `crates/types/src/config/invocation.rs`:130, 132.

## 8. S4: joining nodes

- **What joins:** one server pod per new node, with the same configuration and roles, and `location` set to its zone.
- **How:** the operator scales the cluster from 3 to 6 pods; nothing else is needed. Replication stays `{zone: 2}` with 48 partitions, and leaders aren't pinned (`../SETUP.md` §4).
- **What follows on its own:** partition replicas move to the new nodes once they have caught up, and some leaders move with them. Each moved leader's node then reseals its log with itself in the new node set, so the new nodes take the log writes of the partitions they lead.
- **App tier** (`../SETUP.md` §4): S4 runs timed W1b, whose layout has one pool, so the `restate-svc` Deployment goes from 18 to 36 pods at the join, and the 18 new pods start on the 3 standby app nodes. They get invocations over the connections Restate opens after they are ready: the ClusterIP Service pins each HTTP/2 connection to one pod. Restate opens new connections as its pools grow and on the new nodes' leaders, and retires every connection after 5 min (`worker.invoker.http2-max-connection-age`, plus up to 10% jitter, in the release's configuration dump), so the new pods take their share within about 5.5 min of the join.
- **Sources:** Restate docs `server/clusters.mdx`, "Growing clusters", and the code.
- **Replication check after the run:** `restatectl config get` shows `default-replication` still `{zone: 2}`, and every partition's replicas and every log's node set span at least 2 zones (`restatectl partitions list`, `restatectl logs list`).

## 9. F2: the fault

- **Node taken down:** the server node in the F2 zone.
- **A repeated submission** after a cut finds the accepted invocation by its idempotency key (`PreviouslyAccepted`).
- **Connections:** the client's 32 HTTP/2 connections ping after 10 s without a frame from the server and close after 2 s without an answer (`--restate-keepalive 10s --restate-keepalive-timeout 2s`).
  - A connection opened again goes through the Service to a pod still in it. Once the node is NotReady, its pod is out of the Service.

## Appendix: code sketch

The implementation in `src` is the reference; the timed variants are in `app.ts`. `step(i)` returns 128 bytes.

```ts
import * as restate from "@restatedev/restate-sdk";
import * as co from "@restatedev/restate-sdk-gen";

const range = (n: number) => [...Array(n).keys()];

// Plain services (restate.service) everywhere; only A1 uses a Virtual Object (restate.object)
export const w = restate.service({
  name: "W",
  handlers: {
    // W1a/W1b
    seq: async (ctx: restate.Context, n: number) => {
      let r = "";
      for (const i of range(n)) r = await ctx.run(`s${i}`, () => step(i));
      return r;
    },
    // W2a/W2b: each step a Branch.step call, in the request's scope (Branch runs on the branch pods)
    seqRemote: async (ctx: restate.Context, n: number) => {
      let r = "";
      for (const i of range(n)) r = await ctx.scope(ctx.request().scope!).serviceClient(branch).step(i);
      return r;
    },
    // W3a
    fanout: async (ctx: restate.Context) =>
      restate.RestatePromise.all(range(8).map((i) => ctx.run(`s${i}`, () => step(i)))),
    // W4 (Branch is served by a separate Deployment)
    fanoutRemote: async (ctx: restate.Context) =>
      restate.RestatePromise.all(
        range(8).map((i) => ctx.serviceClient<typeof branch>({ name: "Branch" }).run(i))),
    // W3b
    fanoutCo: async (ctx: restate.Context) =>
      co.execute(ctx, co.gen(function* () {
        const tasks = range(8).map((i) => co.spawn(branchOp(i)));
        return yield* co.all(tasks);
      })),
  },
});

const branchOp = (i: number) => co.gen(function* () {
  yield* co.run(() => step(i), { name: `b${i}-1` });
  yield* co.run(() => step(i), { name: `b${i}-2` });
  return yield* co.run(() => step(i), { name: `b${i}-3` });
});

export const branch = restate.service({
  name: "Branch",
  handlers: {
    run: async (ctx: restate.Context, i: number) => {
      await ctx.run("1", () => step(i));
      await ctx.run("2", () => step(i));
      return ctx.run("3", () => step(i));
    },
    // W2a/W2b: one step; its result is durable as the call's result in the caller's journal
    step: async (_ctx: restate.Context, i: number) => step(i),
  },
});

// A1: POST /Counter/{entityId}/add  with header idempotency-key: {requestId}
export const counter = restate.object({
  name: "Counter",
  handlers: {
    add: async (ctx: restate.ObjectContext, req: { idx: number; delta: number }) => {
      const k = `c${req.idx}`;
      const v = ((await ctx.get<number>(k)) ?? 0) + req.delta;
      ctx.set(k, v);
      return v;
    },
  },
});
```
