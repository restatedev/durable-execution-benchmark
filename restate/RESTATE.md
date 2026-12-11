# Restate

Restate 1.8.2-rc.1 on 3 nodes, from the release image `ghcr.io/restatedev/restate:1.8.2-rc.1` (the same image as `docker.restate.dev/restatedev/restate:1.8.2-rc.1`), pinned by digest and deployed with the Restate operator 3.2.x. The configuration is the release's defaults plus the changes in §2.1; nothing is built from source, and the only setting outside the configuration reference is `worker.use-multi-db-layout` (§2.3). App code uses the TS SDK 1.19.0 and `@restatedev/restate-sdk-gen`. The common setup and the parity rules are in `../SETUP.md`.

**Sources** (short codes in the tables):

| Code | File |
|---|---|
| CL | Restate docs `server/clusters.mdx` |
| MEM | Restate docs `server/memory.mdx` |
| SNAP | Restate docs `server/snapshots.mdx` |
| REF | Restate docs `references/server-config.mdx` |
| RS | Restate source at tag `v1.8.2-rc.1`, `crates/` (line numbers). Every default cited here was also checked in the release image's configuration dump (`restate-server --dump-config`) |
| RN | Restate release notes for 1.8.2, `release-notes/v1.8.2.md` at tag `v1.8.2-rc.1`, cited by line |

The Restate docs are cited at commit 4ccbac4. Operator citations refer to the README of the Restate operator 3.2.x.

## 1. Setup

**Topology:** one server pod per node, so 3 pods in 3 AZs, with zone topology spread. Requests = limits = 27 GiB (`../SETUP.md` §4). The docs say the other memory pools are "sized for production workloads" and show requests = limits (MEM:24, 213-217).

**Provisioning:**
- The operator runs with `spec.cluster.autoProvision: true` (default false), and the servers with `auto-provision = false` (default true). So the operator provisions the cluster exactly once.
- The operator README marks this "(recommended)" (operator README:280).

**Metadata:** `metadata-client` stays `replicated`, the docs' choice for "standard production deployments". Its addresses point at the cluster Service (`server/metadata.mdx`:42).

**Location:** each pod sets `location` = `<region>.<zone>`. Zone replication "requires setting the `location` configuration option" (CL:104).

**Storage:**
- **`local` profile:** the data directory is on a local PersistentVolume on the node's NVMe, as in the operator's topology example.
- **`ebs` profile:** one gp3 PVC per server pod (`../SETUP.md` §3).
- **Snapshots:** in both profiles they go to an S3 bucket, which the pods reach through EKS Pod Identity.

**Services:**
- The TS `restate.serve` endpoint sits behind a ClusterIP Service and is registered by URL (`services/deploy/kubernetes.mdx`).
- The workloads use plain services, plus one Virtual Object for A1's durable actors. No workload uses Restate workflows (`WORKLOAD_RESTATE.md` §1).
- **Scoped calls:** the load generator calls W1–W4 as scoped calls, `/restate/scope/{scope}/call/W/…`, with one scope per request, so requests spread evenly over the partitions. The scope is the first 32 hex digits of the SHA-256 of the idempotency key: a scope is at most 36 characters of `[a-zA-Z0-9_.-]`. W4's 8 `Branch` calls run in the parent's scope (`ctx.scope(ctx.request().scope)`), so a request's 9 invocations share one partition. W2a and W2b's `Branch.step` calls do the same.
  - **Why:** with the cluster feature `controlled-idempotent-sharding` (on by default and marked "(recommended)", CL:373), an unscoped idempotent call to a service gets one of only 512 partition keys of that service (RS `types/src/identifiers.rs`:247, `UNSCOPED_SERVICE_PARTITION_KEY_FANOUT`), which spread unevenly over 48 partitions. One scope per request spreads the requests evenly.
  - A1 is keyed by actor; it is unchanged.
- Service pods run as Deployments, using the app-tier layout in `../SETUP.md` §4.
- They carry the operator's network-policy label. The operator denies traffic by default, so the label is required (operator README:73-79).

**Verify after deploy:**
- `restatectl nodes list --extra` shows one zone per node.
- The cluster reports replication `{zone: 2}` and 48 partitions.
- The partition snapshot bucket receives snapshots.
- Each server's partition store has one RocksDB database per partition (`db-<id>` directories, §2.1).

**No SQL queries during measured runs:**
- This covers the admin API's `/query` endpoint and every tool built on it: `restatectl sql`, the UI, and the `restate` CLI's `invocations`, `services status`, `deployments`, `state`, `vqueues` and `rules list` commands.
- The query engine reads the partition stores on the server nodes, so queries compete with the workload.
- The harness issues none:
  - `restate.sh` uses `restatectl nodes list`, `partitions list` and `config get`, which don't use SQL;
  - deployment registration goes through the admin REST API before the measured phase;
  - A1's verify reads counters through the ingress after the run.

## 2. Configuration baseline (standard mode)

### 2.1 Changed from defaults

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `default-replication` | 1 | `"{zone: 2}"` | Parity (replication). The docs recommend at most 2 copies and leaving the nodeset size at 0, which we keep | CL:88,109; RS `types/src/config/common.rs`:1617 |
| `log-server.rocksdb-disable-wal-fsync` | false | true | Parity (durability, `../SETUP.md` §5.1). The docs recommend it with log replication of 2 or more | CL:156-178; §2.2; RS `log_server.rs`:62-63, 478 |
| `default-num-partitions` | 24 | 48 | Docs: 2 partition processors per core in the starting cluster and at least 1 per core in the largest; with partition replication 2, 3 nodes of 16 cores give 48 partitions, the docs' own example, which still has 1 per core at 6 nodes (S4). It can't change after provisioning | CL:302-304, 310-322; RS `common.rs`:658-669, 1616 |
| `rocksdb-total-memory-size` | 2 GiB | 13.5 GiB (50% of 27 GiB) | Sizing: the top of the docs' range: "Consider allocating 40-50% of available process memory to RocksDB" | MEM:169; RS `common.rs`:1637 |
| `worker.use-multi-db-layout` | false: one RocksDB database for all partitions on a node, each partition a column family | true: one RocksDB database per partition | Choice: with one database, RocksDB runs one compaction at a time until some partition has 4 L0 files, then up to 8 at once, and these bursts slow every partition's writes on the node (§2.3). Takes effect only on a fresh, empty node, which every reset gives (`../SETUP.md` §5). Hidden from the configuration reference, not on a docs page (§2.3) | RS `types/src/config/worker.rs`:214-225, `node/src/lib.rs`:194, `types/src/partition_table.rs`:306-312; RocksDB 11.8 `db/db_impl/db_impl_compaction_flush.cc`:3461-3482 |
| `worker.snapshots.destination` | none | `s3://…` | Docs: snapshots are "required for multi-node clusters" | SNAP:58 |
| `worker.snapshots.snapshot-interval`, `worker.snapshots.snapshot-interval-num-records` | unset: a destination alone turns automatic snapshots on at 1 h and 100,000 records (RN:506) | `"2h"`, `1000000` | Choice: the docs' examples range from 1,000 to 100,000 records (SNAP:76-77, 130, 146). With both set, a snapshot needs both: the record count is "an additional requirement" | SNAP:76-77; REF:3308, 3317, 3334; RS `worker.rs`:1450-1490, 1605-1610 |
| `log-format` | pretty | json (set by the operator) | Docs: pretty is "Not recommended in production" | REF:348 |

**TS SDK 1.19.0 (service pods):**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `RESTATE_LOGGING` (env var) | `INFO`: two lines per invocation, "Starting invocation" and "Invocation completed successfully" | `WARN` | Parity (observability, `../SETUP.md` §5). Temporal and DBOS write no per-request log lines at their defaults | `restate-sdk` `dist/logging/console_logger_transport.cjs`:17-23 |
| Node.js processes per pod (`NODE_PROCESSES`, `node:cluster`) | 1: one event loop per pod | 2: two event loops per 2-vCPU pod, sharing the service port | Sizing: a single event loop uses at most about one core of the pod's 2 vCPU (`../SETUP.md` §4) | `src/bench.ts`, `app.ts` |

Both storage profiles use the same values, including the RocksDB write-rate limiter's default (`rocksdb-max-write-rate-per-second`, auto-tuned).

### 2.2 Durability details

The log server's per-batch fsync is off: replication across 2 zones makes a record durable (`../SETUP.md` §5.1).
- **The setting:** `log-server.rocksdb-disable-wal-fsync = true`. The key reads "Disable fsync of WAL on every batch" and defaults to false (RS `types/src/config/log_server.rs`:62-63, 478).
- **Scope:** it applies only to batches of log records.
  - Seals are still synced (`log-server/src/rocksdb_logstore/writer.rs`:476-478).
  - The metadata server always syncs ("always sync to not lose data", `metadata-server/src/raft/storage/rocksdb.rs`:142-146).
  - The partition store writes without a WAL, because it is rebuilt from the log and snapshots (`partition-store/src/partition_store.rs`:905-919).
- **Copies:** a record is acknowledged once log servers in 2 zones have stored it. The sequencer sends it to every log server in the log's node set, 3 here, one per zone, so the third usually stores it too; a send still pending at the acknowledgement is dropped (RS `bifrost/src/providers/replicated_loglet/sequencer/appender.rs`:478-488).
- **When an acknowledged record can be lost:** only if every log server that stored it crashes at OS level (power, kernel) before the data reaches disk (`../SETUP.md` §5.1).

### 2.3 A setting not in the docs

One setting is in the release image but neither on a docs page nor in the configuration reference: `worker.use-multi-db-layout = true`, one RocksDB database per partition. With the default, all partitions of a node are column families of one database.
