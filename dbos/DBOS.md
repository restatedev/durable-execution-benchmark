# DBOS

DBOS Transact TS 5.7 on PostgreSQL 18, made highly available with Patroni 4.1 across 3 nodes. The common setup and the parity rules are in `../SETUP.md`.

**Sources** (short codes in the tables):

| Code | File |
|---|---|
| CK | DBOS docs `production/checklist.md` |
| K8 | DBOS docs `production/hosting-with-kubernetes.md` |
| DS | DBOS Transact TS v5.7 source, `src/` |
| DBB | DBOS's benchmark repo `dbos-inc/dbos-postgres-benchmark`, commit 7027f7b (2026-09-04) |
| RM | Patroni 4.1.5 `docs/replication_modes.rst` |
| PGW | PostgreSQL 18 docs §19.5.1, Write Ahead Log settings |
| PGS | PostgreSQL 18 docs §26.2.8, Synchronous Replication |
| PGA | PostgreSQL 18 docs §28.4, Asynchronous Commit |

The DBOS docs are a clone of 2026-10-30.

## 1. Setup

**PostgreSQL and Patroni:**
- One PostgreSQL pod per node, so 3 pods in 3 AZs, with a 27 GiB memory limit.
- Patroni runs on Kubernetes with endpoints (§2.1). One primary and 2 standbys, quorum-synchronous with `ANY 1`.

**Storage:**
- The data directory and WAL share one volume.
- **`local` profile:** a local PersistentVolume on the node's NVMe.
- **`ebs` profile:** one gp3 PVC per PostgreSQL pod (`../SETUP.md` §3).

**Connection path:** apps connect directly to the Patroni leader Service, with no pooler. A pooler would only work in session mode, because DBOS uses LISTEN/NOTIFY (CK:16).

**App pods:**
- **`name`:** identical on all pods (configuration reference:70).
- **Processes:** 2 Node.js processes per pod (`node:cluster`, `../SETUP.md` §4). Each process is its own DBOS executor, with executor ID `<pod name>-<k>`.
- **StatefulSets,** so each pod keeps its name and therefore its executor IDs. W2a, W2b and W4 use two of them, with 6 parent and 12 branch pods (`../SETUP.md` §4).
  - The docs advise a Deployment, because "Pods are stateless and interchangeable" (K8:16). That assumes Conductor.
  - Without Conductor (`../SETUP.md` §5, licences), a restarted pod recovers its own executor's workflows at launch (DS `dbos-executor.ts`:493).
- **Readiness probe:** ready only after `DBOS.launch` (K8:44).
- **CPU:** 2 vCPU per pod. The docs say "setting more than 1000m CPU can significantly improve the performance" (K8:46).

**Queues** (part of the workload definitions):
- The `branch` queue (W2a, W2b and W4's children) is the only queue. Only the branch pods dequeue it (`listenQueues: ['branch']`); every other app process sets `listenQueues: []`. So no process polls a queue its workflows don't use.
- What every process polls regardless: DBOS's own process-private queue (`_dbos_internal_queue`, for recovery; it bypasses `listenQueues`), and the list of registered queues once a second (DS `wfqueue.ts`: `registerInternalQueue`, `reconcileIntervalMs`).

**Migrations:** `runMigrations: false` on the apps. A migration Job runs before the apps start (§2.1):
- `dbos schema` creates the system database and its tables. The docs name `dbosctl sysdb migrate`; `dbos schema` is the TS SDK's own CLI command for the same step (DS `cli/cli.ts`:82).
- `knex migrate:latest` creates the datasource schema and the A1 table `entity`.
- `npm run migrate` in this directory runs both.

**Retention:**
- Automatic retention runs inside the Conductor connection (DS `enterprise.ts`:26-30).
- Without Conductor, nothing is deleted during a run, the S2 soak included (`../WORKLOAD.md` §8), and the system database starts fresh for each run (`../SETUP.md` §5).

**Verify after deploy:**
- Patroni reports quorum mode `ANY 1` with strict mode on.
- `synchronous_commit` is `remote_write` on all members.
- `max_connections` is the same on the primary and the standbys.
- Every app process's executor ID is its pod name plus the process number.
- Every app process dequeues no queue, and every branch process only `branch` (each process logs `dequeues: none` or `dequeues: branch` at launch).

## 2. Configuration baseline (standard mode)

### 2.1 Changed from defaults

**DBOS (configuration and API options):**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `applicationVersion` | MD5 of the workflow source | one fixed string on all pods | Docs: recovery and dequeueing only pick up workflows of the same version | upgrading-workflows:173 |
| `executorID` | `DBOS__VMID`, else `local` | `<pod name>-<k>` for process k of the pod; the pod name is stable in a StatefulSet | Docs: "Each replica should have a unique executor ID". Without Conductor, a stable ID lets a restarted pod recover its own workflows | K8:48; DS `dbos.ts`:821-831 |
| `runMigrations` | true: migrate on launch | false, with a migration Job (`dbos schema`; the docs' `dbosctl sysdb migrate` does the same) | Docs | CK:21-26; DS `cli/cli.ts`:82 |
| Queue `minPollingIntervalMs` (queue `branch`) | 1,000 ms | 100 ms | Choice: the default of DBOS's own benchmark (§2.3) | DS `wfqueue.ts`:592; DBB `benchmarks/dbos_partition_queue.py`:557-561 |
| `getResult({ pollingIntervalMs })` on queued children (the W2a, W2b and W4 parents) | 1,000 ms | 100 ms | Choice: as the queue polling | DS `system_database.ts`:1102 |

**PostgreSQL 18:**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `max_connections` | 100 | 900 = 36 processes (18 pods × 2) × (10 system + 10 datasource) = 720, plus clients and admin | Sizing. Docs: "make sure you have enough connections to support all your DBOS application servers". Standbys need the same value | CK:37-41 |
| `shared_buffers` | 128 MB | 6.75 GiB (25% of 27 GiB) | Docs: "a reasonable starting value for shared_buffers is 25% of the memory" | PostgreSQL docs, resource configuration |
| `effective_cache_size` | 4 GB | 13.5 GiB (50%) | Docs: "1/2 of total memory would be a normal conservative setting" | PostgreSQL wiki, "Tuning Your PostgreSQL Server" |
| `synchronous_commit` | on | remote_write | Parity (durability, `../SETUP.md` §5.1; §2.2) | PGW; PGS |

Patroni sets `synchronous_standby_names` from the settings below.

**Patroni 4.1:**

| Setting | Default | Standard mode | Reason | Source |
|---|---|---|---|---|
| `synchronous_mode` | off | quorum, with `synchronous_node_count: 1` (default), giving `ANY 1 (s1, s2)` | Parity (replication). Patroni's mode for when "losing committed transactions is not permissible" | RM:44, 133-143 |
| `synchronous_mode_strict` | false | true | Parity (replication). Strict mode is needed "to guarantee that each write is stored durably on at least two nodes" | RM:50-52 |
| `postgresql.use_pg_rewind` | false | true | Docs: lets a failed primary rejoin automatically. It needs data checksums (on by default in PostgreSQL 18) or `wal_log_hints` | RM:179 |
| `kubernetes.use_endpoints` | false | true | Docs: "this is the recommended mode" | Patroni `docs/kubernetes.rst`:15 |

Both storage profiles use the same values.

### 2.2 Durability details

No PostgreSQL setting replaces the primary's fsync with replication.

**The primary only sends WAL it has flushed:**
- "it's unsafe to send WAL that is not securely down to disk on the primary: if the primary subsequently crashes and restarts, standbys must not have applied any WAL that got lost on the primary" (`src/backend/replication/walsender.c`:3244-3254).
- Every `synchronous_commit` level except `off` waits for that local flush: "The local behavior of all non-off modes is to wait for local flush of WAL to disk" (PGW; `xact.c`:1502-1506).

**`fsync = off` risks corruption, not just lost writes:**
- It "can result in unrecoverable data corruption in the event of a power failure or system crash". The docs advise it only "if you can easily recreate your entire database from external data" (PGW).
- The docs' example of a safe case is a clone that "is not used for failover", which is the opposite of a standby.
- The docs contrast it with asynchronous commit: fsync off risks "arbitrarily bad corruption of the database state", while asynchronous commit only loses the last few transactions (PGA).

**`synchronous_commit = off` also stops waiting for the standby,** so a failover can lose acknowledged commits: "Transactions with `synchronous_commit` values of `off` and `local` may be lost on fail over" (RM:181).

**`remote_write` is the closest match:**
- The standby confirms once it has "written it to their file systems".
- That "ensures data preservation if a standby instance of PostgreSQL crashes, but not if the standby suffers an operating-system-level crash" (PGW, Table 19.1).
- The docs call it "a useful setting in practice because it can decrease the response time for the transaction" (PGS).

**What a commit's acknowledgement waits for, in order:**
1. The primary's WAL flush: an `fdatasync` on the profile's data disk, shared by concurrent commits through group commit.
2. The round trip to another AZ, including the standby's `write()`.

With `on`, the standby's flush would be added after the write.

**Net effect:**
- It pays one flush per group of commits for that, and PostgreSQL offers no safe way to avoid it.
- On the `ebs` profile, that flush is a network round trip to the volume.

### 2.3 Notes on the docs

- **Recovery:**
  - The FAQ says Conductor is "required for correct workflow recovery" in multi-process apps. The recovery page describes restart-based recovery without it, which is what we use.
  - A development licence key covers only one executor.
  - Conductor needs `@dbos-inc/dbos-enterprise`, which "is proprietary, not MIT-licensed like this project" (DS `enterprise.ts`:4-6). That's why it is left out (`../SETUP.md` §5, licences).
  - The Kubernetes page's advice to use a Deployment assumes Conductor.
- **Env vars:** `DBOS__VMID` and `DBOS__APPVERSION` are documented only for DBOS Cloud, although the code reads them everywhere.
- **Polling:** no TS doc gives values for latency-sensitive use or states the 1 s defaults. We take 100 ms from DBOS's own benchmark.
- **Database failover:** Patroni fails over on its own, so no failover script is needed. Commits resume about 24–36 s after the primary is lost: the primary renews its leader lock every 10 s, a standby treats the lock as expired 30 s (`ttl`) after it last saw it change and notices on its next 10 s loop, then takes the lock, points the `postgres` Endpoints at itself and promotes (Patroni 4.1.5, `patroni/dcs/kubernetes.py`, `patroni/ha.py`). Managed Postgres documents:
  - RDS Multi-AZ DB instance: "typically 60–120 seconds" (AWS RDS User Guide, "Failing over a Multi-AZ DB instance");
  - RDS Multi-AZ DB cluster: "typically under 35 seconds" (AWS RDS User Guide, Multi-AZ DB cluster failover);
  - Aurora PostgreSQL: "less than 60 seconds, and often less than 30" (Aurora User Guide, high availability). Its fast-failover guide adds TCP keepalive of 1 s idle, 1 s interval and 5 probes, and a DNS TTL under 30 s;
  - Cloud SQL HA: "about sixty seconds" (Cloud SQL docs, high availability);
  - Azure Database for PostgreSQL Flexible Server, zone-redundant HA: "within 60-120 seconds" (Azure docs, high availability).
  - The DBOS production checklist recommends HA Postgres with automatic failover, and says apps "will pause workflow execution until they reconnect". It gives no keepalive or timeout guidance.
- **Scale-out** (why DBOS doesn't run S4):
  - All durable state goes through one Postgres primary. The apps connect only to the Patroni leader (§1), so every write and every poll goes there.
  - A node that joins Patroni becomes a standby: a full copy that takes no writes and that DBOS doesn't read from. It adds a replication target, not capacity. It must also copy the whole database before it can stream.
  - The open-source stack's only way to more write capacity is a bigger primary: a switchover to a larger node. That is a scale-up through a failover, a different operation from S4.
  - DBOS's own answer is a sharded system database. The option reads "Use Transact Enterprise's sharded system database" (DS `dbos-executor.ts`, option `sharding`; `enterprise.ts`, feature `SHARDING`). It needs the proprietary `@dbos-inc/dbos-enterprise` package (see "Recovery" above) and an entitlement checked through Conductor (`enterprise.ts`, `ENTITLEMENTS_PATH`), so the licence rule (`../SETUP.md` §5) excludes it.
- **PostgreSQL server settings:**
  - The DBOS docs cover only connections.
