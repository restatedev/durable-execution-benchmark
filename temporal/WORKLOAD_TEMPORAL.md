# Temporal: workloads

How Temporal implements the benchmark definition in `../WORKLOAD.md`. The sections follow `../WORKLOAD.md` §2.4.
- **Setup and configuration:** `TEMPORAL.md`.
- **Implementation:** `src/` (workflows, activities, workers), `setup/` (deployment), `../loadgen/target_temporal.go` (client).

## 1. Execution model

| | |
|---|---|
| Primitive | Workflows, with activities as steps. W4's sub-workflows are child workflows; A1's actors are long-running entity workflows |
| Durable step | An activity. Its result is in the workflow's history before the next workflow task |
| Excluded | **Local activities.** They are persisted only when the workflow task completes, so a crash re-runs every local activity since the last completed workflow task (`../WORKLOAD.md` §2.2) |
| Request ID | The workflow ID (W1–W4), the update ID (A1) |
| Client | The Go SDK to the frontends over gRPC (`dns:///` on the frontends' headless Service, clients used round-robin). Pings after 30 s without traffic, and a connection closes after 15 s without an answer (the SDK defaults); F2 uses 10 s and 2 s (§9) |
| Workers | Worker Deployments on the app pods: parent pods poll task queue `w`, branch pods poll `branch`, A1 workers `entities`. Autoscaling pollers and a prebuilt workflow bundle; everything else at SDK defaults (`TEMPORAL.md` §2) |
| Eager dispatch | The SDK dispatches an activity eagerly, to the worker that runs the workflow, only when it is scheduled on the workflow's own task queue |
| Layouts | 3 nodes, and the 6-node resource variant `temporal-6n` (`../SETUP.md` §4), which runs every workload and test except S4 |

## 2. W1: inline steps (W1a, W1b)

Workflow `seq` with N activities in sequence, on task queue `w`. The activities usually run eagerly on the workflow's own worker.

## 3. W2: activities (W2a, W2b)

- Workflow `seqRemote` runs on task queue `w` (the parent pods) and schedules each activity on task queue `branch`, which only the branch pods poll.
- So every step goes through matching to a branch pod; none runs eagerly. The activity result is in history before the next workflow task, as in W1a.
- **Metric:** W2a − W1a and W2b − W1b are the cost of dispatching activities through matching instead of eagerly.

## 4. W3, W4: parallel steps and sub-workflows (W3a, W3b, W4)

| | Implementation |
|---|---|
| W3a | Workflow `fanout`: 8 activities and `Promise.all` |
| W3b | Workflow `fanoutBranches`: 8 async branches in the workflow function, each running 3 activities in sequence, joined with `Promise.all`. No child workflows |
| W4 | Workflow `fanoutRemote`: 8 child workflows (`executeChild`, `taskQueue: 'branch'`). A separate worker Deployment on the branch pods polls `branch`, and each child (`branchWf`) runs its 3 activities there |

**Extra metric:** the eager-dispatch hit rate.

## 5. A1: actor writes with hot actor subset

- **Implementation:** one entity workflow per actor, with ID `e-{id}`, on task queue `entities`.
  - Update `incr` is sent with Update-with-Start, with `USE_EXISTING` and update ID = request ID.
  - Continue-as-new runs when the server suggests it, after `allHandlersFinished`. Recent update IDs are carried across continue-as-new for deduplication.
  - The workflow handles one update at a time, which serializes updates per actor.
- **Preload:** the preload starts the entity workflows, so the harness waits until the `entities` task queue has no workflow-task backlog (`setup/temporal.sh preloaded`). The quiet check (`../WORKLOAD.md` §3.2) then also covers the per-worker sticky queues, which the CLI doesn't list.
- **Extra metrics:** the workflow cache hit rate and replay time.

## 6. Asynchronous submission (S3, S4, F1, F2)

- **Timed W4:** workflow `fanoutRemoteTimed` starts 8 child workflows `branchTimedWf` on `branch`. Each child's first activity, `stepTimed`, returns the time it began with its value. Timed W1b is `seqTimed`.
- **`end`:** workflow time, the time of the workflow task that saw the last child result, as recorded in the history (the server's clock). Reading it adds no durable write.
- **Submission:** a workflow start without waiting for the result, with workflow ID = request ID, `WorkflowIDConflictPolicy` `USE_EXISTING` and `WorkflowIDReusePolicy` `REJECT_DUPLICATE`. The start returns once the server has recorded the workflow. A repeated start finds the existing workflow.
- **Collection:**
  - **Waiting:** `Get` on the workflow, the SDK's long poll on its history.
  - **Looking once without waiting:** `DescribeWorkflowExecution`. NotFound means not ready.
  - **A failed workflow:** recognized by its status.

## 7. S2: retention

S2 runs at the namespace retention of every other run, 1 d (`../WORKLOAD.md` §8), and `system.namespaceMinRetentionLocal` stays at its default. No closed execution reaches the retention during the 2 h run, so nothing is deleted, and request IDs (workflow IDs) stay deduplicated for the whole run.

## 8. S4: joining nodes

- **What joins:** a Cassandra pod, and a history, a matching and a frontend pod, on each new node, sized as on the existing nodes (`../SETUP.md` §4). OpenSearch and the internal worker stay on the original 3 nodes.
- **Cassandra:** the StatefulSet goes from 3 to 6 pods, with each new pod's rack set to its AZ. Each new node bootstraps: it takes over token ranges and streams their data from the current replicas. The nodes join one at a time, which is Cassandra's default (consistent range movement) and what the StatefulSet's `OrderedReady` policy does.
- **Services:** the three Deployments go from 3 to 6 replicas at the join time. History shards and task-queue partitions move to the new pods through membership on their own.
- **Workers** (`../SETUP.md` §4): S4 runs timed W1b, whose layout has one pool, so the `temporal-worker` Deployment goes from 18 to 36 pods at the join, and the 18 new pods start on the 3 standby app nodes. They poll task queue `w` as soon as they are up, so they take workflow and activity tasks at once.
- **Sources:** Cassandra docs, "Adding, replacing, moving and removing nodes"; Temporal docs, encyclopedia `temporal-server.mdx`.
- **Replication check after the run:** the keyspace keeps NetworkTopologyStrategy with RF 3 and racks = AZs. With at least as many racks as replicas, Cassandra places each replica in a different rack, so every row keeps one replica per AZ, and LOCAL_QUORUM acknowledges after 2 AZs: the equivalent of `{zone: 2}` (Cassandra docs, "Dynamo", NetworkTopologyStrategy). `nodetool status` must show 6 nodes up and normal, 2 per rack.
- **6-node layout:** doesn't run S4.

## 9. F2: the fault

- **Nodes taken down:** the node in the F2 zone, with Cassandra, OpenSearch and all four services. On the 6-node layout, both the Cassandra node and the services node in that zone.
- **A repeated submission** after a cut finds the existing workflow (`USE_EXISTING`).
- **Connections:** the client pings a frontend connection after 10 s without traffic, and closes it if the ping gets no answer within 2 s (`--temporal-keepalive 10s --temporal-keepalive-timeout 2s`).
  - 10 s is the shortest interval that gRPC and the frontend (`frontend.keepAliveMinTime`) allow.
  - Without the pings, gRPC's round-robin would keep sending a third of the attempts to the lost frontend until the default keepalive closes the connection, about 45 s after t0.

## Appendix: code sketch

The implementation in `src` is the reference; the timed variants are in `workflows.ts`. `step(i)` returns 128 bytes.

```ts
// workflows.ts
import { proxyActivities, executeChild, workflowInfo, defineUpdate, setHandler,
  condition, continueAsNew, allHandlersFinished, currentUpdateInfo } from "@temporalio/workflow";
const { step } = proxyActivities<typeof acts>({ startToCloseTimeout: "10s" });
const remote = proxyActivities<typeof acts>({ startToCloseTimeout: "10s", taskQueue: "branch" }); // W2a: never eager
const range = (n: number) => [...Array(n).keys()];

export async function seq(n: number) { let r = ""; for (const i of range(n)) r = await step(i); return r; } // W1a/W1b
export async function seqRemote(n: number) { let r = ""; for (const i of range(n)) r = await remote.step(i); return r; } // W2a/W2b
export async function fanout() { return Promise.all(range(8).map((i) => step(i))); }                       // W3a
export async function branchWf(i: number) { await step(i); await step(i); return step(i); }                // W4 child
export async function fanoutRemote() {                                                                     // W4
  return Promise.all(range(8).map((i) => executeChild(branchWf, {
    args: [i], taskQueue: "branch", workflowId: `${workflowInfo().workflowId}-b${i}` })));
}
export async function fanoutBranches() {                                                                   // W3b
  return Promise.all(range(8).map(async (i) => { await step(i); await step(i); return step(i); }));
}

// A1 entity workflow
export const incr = defineUpdate<number, [number, number]>("incr");
export async function entity(s: { vals: number[]; seen: [string, number][] }) {
  const vals = s.vals; const seen = new Map(s.seen);
  setHandler(incr, (idx, d) => {
    const id = currentUpdateInfo()!.id;
    if (seen.has(id)) return seen.get(id)!;      // dedupe across continue-as-new
    vals[idx] += d; seen.set(id, vals[idx]); return vals[idx];
  });
  await condition(() => workflowInfo().continueAsNewSuggested);
  await condition(allHandlersFinished);
  await continueAsNew<typeof entity>({ vals, seen: [...seen].slice(-1000) });
}
```

```ts
// workers: parent pool polls "w"; branch pool polls "branch" (W4 children, W2a/W2b activities).
// Standard mode (TEMPORAL.md §2): autoscaling pollers and a prebuilt bundle; everything else at SDK defaults
Worker.create({ taskQueue: "w", workflowBundle: { codePath: "./workflow-bundle.js" }, activities,
  workflowTaskPollerBehavior: { type: "autoscaling" }, activityTaskPollerBehavior: { type: "autoscaling" } });

// A1 client
client.workflow.executeUpdateWithStart(incr, {
  args: [idx, delta], updateId: requestId,
  startWorkflowOperation: new WithStartWorkflowOperation(entity, {
    workflowId: `e-${id}`, taskQueue: "entities", workflowIdConflictPolicy: "USE_EXISTING", args: [init(id)] }),
});
```
