# Temporal

Temporal server 1.32.2 on Cassandra 5.0.9, with OpenSearch 2.x for visibility. Workers use the TS SDK 1.25. All of it is co-located on 3 nodes; a resource variant splits it over 6 (§1). The common setup and the parity rules are in `../SETUP.md`.

**Sources** (short codes in the tables):

| Code | File |
|---|---|
| DYN | Temporal docs `references/dynamic-configuration.mdx` |
| TC | Temporal v1.32.2 `common/dynamicconfig/constants.go` |
| CY | Cassandra 5.0.9 `cassandra.yaml` |
| CP | Cassandra 5.0.9 `getting-started/production.adoc` |
| OSI | OpenSearch docs, "Index settings" |

The Temporal docs are a clone of 2026-11. Other files are cited by path.

## 1. Setup

**Deployment:** Temporal's Helm chart 1.8.0 (server 1.32.2) with external Cassandra and OpenSearch (`setup/`).

**Services:**
- frontend, history, matching and worker run as separate Deployments, 3 replicas each, one per AZ. The docs say "we recommend that each service runs independently" (encyclopedia `temporal-server.mdx`:35).
- They share the 3 temporal nodes with Cassandra and OpenSearch, split as in "Pods per node" below.

**Persistence:**
- **Cassandra 5.0.9** (Temporal's docs: "versions earlier than 5.0.4 are not supported", `persistence.mdx`:50). It uses a keyspace with NetworkTopologyStrategy and RF 3, and racks equal to AZs (§2.1).
- **Visibility:** OpenSearch 2.x as `es-visibility`, with Temporal's index template.
  - Temporal's docs: "For production environments, we recommend using Elasticsearch" (`persistence.mdx`:39).
  - OpenSearch 2 and later is supported since 1.30.1 (`visibility/index.mdx`:32).

**Storage:**
- **`local` profile:** Cassandra and OpenSearch keep their data on the node's NVMe.
- **`ebs` profile:** Cassandra gets the profile's gp3 volume, and OpenSearch a baseline gp3 volume (`../SETUP.md` §3).

**Workers:**
- At least 2 pods per task queue, on different nodes; the app layout gives 6 or more. The docs say "run at least two Worker Processes, each on a separate host" (`best-practices/worker.mdx`:122).
- Workers run as Deployments, using the app-tier layout in `../SETUP.md` §4.

**6-node layout** (resource variant, `temporal-6n`; `../SETUP.md` §4):
- 3 Cassandra nodes, one per AZ, run only Cassandra. Racks stay equal to AZs, with RF 3.
- 3 services nodes, one per AZ, run OpenSearch and one frontend, history, matching and worker pod each.
- The configuration is the same as on 3 nodes. Only the values sized from the pod change: the Cassandra heap and `concurrent_writes` (§2.1), and the per-pod resources (below).
- It runs every workload and test except S4, with its own max searches, and is reported as a resource variant (`../SETUP.md` §2).

**Pods per node:** every server node gives the system 27 GiB (`../SETUP.md` §4). Temporal's docs don't size the pods, so the split is ours.

3-node layout: six pods on each node.

| Pod (per node) | CPU request | Memory limit | Notes |
|---|---|---|---|
| Cassandra | 6 | 12 GiB | heap 6 GiB; `concurrent_writes` 48 |
| OpenSearch | 1 | 4 GiB | heap 2 GiB |
| history | 4 | 6 GiB | |
| matching | 2 | 2 GiB | |
| frontend | 2 | 2 GiB | |
| worker (internal) | 0.5 | 1 GiB | |

6-node layout: Cassandra gets its node's whole budget and follows the 3-node sizing rules (heap ½ of the pod, `concurrent_writes` 8 × cores). On the services nodes, the CPU and memory that Cassandra frees go mostly to history, which does the persistence work.

| Node | Pod | CPU request | Memory limit | Notes |
|---|---|---|---|---|
| Cassandra | Cassandra | 15 | 27 GiB | heap 13.5 GiB; `concurrent_writes` 128 |
| Services | OpenSearch | 1 | 4 GiB | heap 2 GiB, as on 3 nodes |
| Services | history | 8 | 14 GiB | |
| Services | matching | 3 | 4 GiB | |
| Services | frontend | 3 | 4 GiB | |
| Services | worker (internal) | 0.5 | 1 GiB | |

S4's standby server nodes (3-node layout only): Cassandra, history, matching and frontend per node, sized as in the 3-node table. OpenSearch and the internal worker stay on the original 3 nodes. S4's standby app nodes take the 18 extra worker pods (`WORKLOAD_TEMPORAL.md` §8).

**Verify after deploy:**
- The dynamic config values in §2.1 are loaded.
- The keyspace uses NetworkTopologyStrategy with RF 3, and racks match AZs.
- The visibility index has 2 replicas and an `async` translog.
- On 6 nodes: Cassandra pods run only on the Cassandra nodes, and the Temporal and OpenSearch pods only on the services nodes.

## 2. Configuration baseline (standard mode)

### 2.1 Changed from defaults

**Temporal server, static config and namespace:**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `persistence.numHistoryShards` (fixed at setup) | 4 (config template); Helm 512 | 512 | Docs: "Temporal recommends that small production clusters use 512 shards" | Temporal blog "Scaling Temporal: the basics", linked from the self-hosted checklist |
| `persistence.datastores.default.cassandra.maxConns` | unset in the Helm chart: gocql's 2 connections per Cassandra node, per Temporal process; Temporal's own config template sets 20 | 20 | Sizing: Temporal's own value. With 2, all of a history pod's traffic to one Cassandra node shares two connections | `common/config/config_template_embedded.yaml` |
| Archival | enabled at cluster level (filestore) | disabled | No workload uses it | `archival.mdx`:38 |
| Namespace retention | 3 d (Helm job) | 1 d, in every run (`../WORKLOAD.md` §8) | Parity (retention). The page gives 1 d as the minimum; for a local namespace like ours, the code's minimum is 1 h (§2.3) | `temporal-server.mdx`:209; TC:218-222 |

**Temporal server, dynamic config:**
- The parity rule on admission limiters (`../SETUP.md` §5) lifts the limiters on the measured path. The docs' only advice on them is "Tune these limits while you load test your workload" (DYN:142).
- 1,000,000 is a value these limiters can't reach on this hardware; it isn't a target.
- One exception, `frontend.namespaceCount`: it also protects the frontend's own memory, so it gets a finite value, explained below the table.

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `frontend.rps` | 2,400 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:720-721 |
| `frontend.namespaceRPS` | 2,400 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:737-738 |
| `frontend.namespaceCount` | 1,200 concurrent long-running requests per host and API | 4,000 | Parity (limiters), with a finite value: above the most polls our workers can hold, below the point where waiting requests exhaust frontend memory. It can't be set to 0: "setting this to zero will cause all long-running requests to fail" | TC:758-764 |
| `history.rps` | 3,000 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:1759-1760 |
| `matching.rps` | 1,200 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:1226-1227 |
| `frontend.persistenceMaxQPS` | 2,000 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:683-684 |
| `history.persistenceMaxQPS` | 9,000 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:1770-1771 |
| `matching.persistenceMaxQPS` | 3,000 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:1237-1238 |
| `system.visibilityPersistenceMaxWriteQPS` | 9,000 per host | 1,000,000 | Parity (limiters, `../SETUP.md` §5). Every workflow writes visibility records | TC:51-52 |
| `admin.matchingNamespaceTaskqueueToPartitionDispatchRate` | 1,000 per task-queue partition | 1,000,000 | Parity (limiters, `../SETUP.md` §5) | TC:38-39 |
| `admin.matchingNamespaceToPartitionDispatchRate` | 10,000 per partition | 1,000,000 | Parity (limiters, `../SETUP.md` §5). A partition's dispatch rate is the minimum of this and the key above (`service/matching/ratelimit_manager.go`:146-148), so both must be lifted | TC:33-34 |

**Why `frontend.namespaceCount` is 4,000:**
- **What it counts:** each frontend counts the long-running requests in flight, per namespace and per API, and rejects one above the limit with ResourceExhausted (`CONCURRENT_LIMIT`). That covers:
  - the workers' polls;
  - the client calls that wait for a result: `GetWorkflowExecutionHistory` with `WaitNewEvent` (W1–W4) and `ExecuteMultiOperation` (A1's Update-with-Start);
  - (`service/frontend/configs/quotas.go`:37-59, `common/rpc/interceptor/concurrent_request_limit.go`:100-114).
- **Why not the default:** a TS worker process holds at most 40 workflow-task polls and 100 activity polls, because each poll takes a task slot first (SDK defaults `maxConcurrentWorkflowTaskExecutions` 40, `maxConcurrentActivityTaskExecutions` 100). Our 36 worker processes can hold up to 3,600 activity polls. Each process keeps one connection to one frontend, so one frontend can get more than 1,200.
- **Why not lifted:**
  - Lifted (1,000,000), the limit no longer bounds the client calls waiting on a frontend.
  - In the first A1 overload, all three frontends exceeded their 2 GiB memory limit and crash-looped. One history pod also hit its limit.
  - At passing load, a frontend has about 100–200 such calls in flight, far below either value.
- **4,000** is above the 3,600 polls even if every worker process connected to the same frontend, so no poll is ever refused. In an overload, it rejects the excess calls at once instead of holding them.

Limiters we leave alone:
- **Off the measured path:**
  - `worker.persistenceMaxQPS` (500; internal system workflows);
  - `frontend.namespaceRPS.visibility` (10/s per host; the harness doesn't use List or Count while measuring);
  - `system.visibilityPersistenceMaxReadQPS`.
- **Off by default:**
  - the cluster-wide variants `*.persistenceGlobalMaxQPS`, `frontend.globalRPS` and `frontend.globalNamespaceRPS` (all 0);
  - `*.persistenceDynamicRateLimitingParams` (`Enabled: false`);
  - `history.taskSchedulerEnableRateLimiter` (false).

**Cassandra 5.0.9:**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| Keyspace replication | SimpleStrategy, RF 1 | NetworkTopologyStrategy, RF 3 (`temporal-cassandra-tool create --rf 3`) | Parity (replication). Temporal's README specifies it; Cassandra says one "should never use SimpleStrategy" | `tools/cassandra/README.md`:23; CP:141 |
| `endpoint_snitch` | SimpleSnitch | GossipingPropertyFileSnitch, rack = AZ, set before first boot | Docs: changing racks later is "an unsupported process" | CP:158-163 |
| `paxos_variant` | v1 (4 round trips per LWT write) | v2 (2 round trips) | Docs: marked "(recommended)". Temporal uses lightweight transactions for workflow updates | CY:1576-1602 |
| Heap (`MAX_HEAP_SIZE`) | min(½ host RAM, 31 GB), computed from host RAM even inside a pod | 6 GiB (½ of the pod); 13.5 GiB on 6 nodes | Sizing. "For production use you may wish to adjust this" | `cassandra-env.sh`:107-108 |
| `concurrent_writes` | 32 | 48 (8 × 6 cores); 128 (8 × 16) on 6 nodes | Docs: "(8 * number_of_cores) is a good rule of thumb" | CY:721 |
| Read-ahead on the data device (OS) | kernel default | 4 KB | Docs | CP:72-79 |
| `vm.max_map_count` (OS, node-wide) | node default | 1048575, set at boot on every server node (`../SETUP.md` §4) | Cassandra maps its SSTables into memory, and its startup check warns below this value | `StartupChecks.java` |

**OpenSearch 2.x:**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| JVM heap | 1 GB | 2 GiB (½ of the pod) | Sizing. Docs: "we recommend half of system RAM" | OpenSearch docs, "Important settings" |
| `vm.max_map_count`, `bootstrap.memory_lock`, open-file limit | OS defaults; false | ≥ 262144 (the node's 1048575, set for Cassandra, covers it; an init container checks it); true; 65536 | Docs | OpenSearch docs, "Important settings" |
| `index.translog.durability` on the visibility index | request | async (synced every 5 s) | Parity (durability, `../SETUP.md` §5.1; §2.2) | OSI |

**TS SDK 1.25 workers:**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `workflowTaskPollerBehavior`, `activityTaskPollerBehavior` | `simple-maximum`: at most 10 workflow-task and 10 activity-task pollers | `{ type: 'autoscaling' }` for both | Docs: "Temporal recommends using Poller Autoscaling for the majority of use cases" | `develop/worker-performance/index.mdx`:98 |
| Worker processes per pod (`NODE_PROCESSES`, `node:cluster`) | 1 | 2, each with one Worker on the pod's task queue | Sizing: a single event loop uses at most about one core of the pod's 2 vCPU, as in the other systems' app pods (`../SETUP.md` §4) | `src/worker.ts` |
| Workflow code | bundled at worker start (`workflowsPath`) | prebuilt `workflowBundle` | Docs: "In production … bundling in advance". This only affects startup | `develop/typescript/workers/run-process.mdx`:103 |

Both storage profiles use the same values.

### 2.2 Durability details

**Cassandra: no change.** The default already acknowledges before fsync.
- In the default periodic mode, "writes may be acked immediately and the CommitLog is simply synced every commitlog_sync_period milliseconds" (10 s, CY:631-636).
- Setting `durable_writes = false` would go further than the durability rule (`../SETUP.md` §5.1). It skips the commit log entirely, so even a process crash loses data. We don't use it.

**OpenSearch (visibility):** the durability rule changes the visibility index translog from `request` to `async`.
- `request` is the default. OpenSearch "fsyncs and commits the translog on the primary and every allocated replica before it acknowledges" a write.
- `async` syncs every `index.translog.sync_interval`, which defaults to 5 s (OSI).
- **Replicas:** Temporal's index template sets `auto_expand_replicas: "0-2"`, which gives 2 replicas on 3 nodes (`schema/elasticsearch/visibility/versioned/v14/index_template_v7.json`).
- **Effect:** visibility writes are asynchronous to workflow progress, so this mostly saves I/O on the shared nodes.

### 2.3 Notes on the docs

- **What the docs don't cover:**
  - CPU and memory per service. Helm sets `resources: {}`; a blog gives 1 CPU / 1 GB as a starting point, and 2 CPU / 8 GB for history.
  - Co-locating Temporal with Cassandra and OpenSearch.
  - The per-partition dispatch caps (there are two, combined as a minimum).
- **Sticky timeout:** the docs say 5 s, which is the Go value. TS uses 10 s.
- **Cassandra `connectTimeout`:** the config comment says 600 ms; the code uses 10 s.
- **`frontend.pollerAutoscalingAutoEnroll`:** has no effect on TS 1.25, which always sends explicit poller settings.
- **Security:** Temporal's docs call running without an authorizer "not secure for production". We apply the parity rule, which is off everywhere.
- **OpenSearch:** its docs advise dedicated cluster-manager nodes, which 3 shared nodes can't provide.
- **Minimum retention:** the encyclopedia page gives 1 day. In the code, 1 day is the minimum for global namespaces (`system.namespaceMinRetentionGlobal`) and 1 h for local ones (`system.namespaceMinRetentionLocal`); both "should only be lowered for testing purposes" (TC:213-222). Our namespace is local: it is created without `--global`, the CLI's flag for a namespace with multi-region replication (`cli/command-reference/operator.mdx`).
