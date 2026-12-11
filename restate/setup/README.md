# Restate: setup

Deploys Restate (1.8.2-rc.1, the release image) for the benchmark, as described in `../RESTATE.md` §1–2, on the cluster built by `../../setup/`.

| File | Contents |
|---|---|
| `operator-values.yaml` | Restate operator 3.2.0 Helm values: runs on the infra nodes |
| `restate-cluster.yaml` | The `RestateCluster`: 3 server pods, one per server node and zone, 27 GiB, the standard-mode configuration |
| `services.yaml` | The service pods (Deployments `restate-svc` and `restate-branch`), their Services and a PodMonitor |
| `server-monitor.yaml` | PodMonitor for the server pods' metrics (port 5122) |
| `restate.sh` | Lifecycle: operator, cluster up and down, service layout, registration, checks |

## Configuration

Every key in the `config` block of `restate-cluster.yaml` differs from its default; `../RESTATE.md` §2.1 gives the reason and source for each. Not in that block:
- **Provisioning:** the operator provisions the cluster once (`spec.cluster.autoProvision`); the servers have `auto-provision = false`.
- **Location:** `RESTATE_LOCATION` is `<region>.<zone>`, from the pod's topology labels, which Kubernetes copies from the node (EKS 1.37).
- **Snapshot region:** `AWS_REGION` sets the region of the snapshot bucket. Credentials come from EKS Pod Identity, for service account `restate` in namespace `restate`.
- **Resources:** memory requests = limits = 27 GiB. The CPU request is the node's allocatable CPU minus the daemonsets' requests, and there is no CPU limit.
- **Log format:** JSON, set by the operator.
- **Extra configuration (investigation runs only):** `RESTATE_CONFIG_EXTRA` appends TOML tables to the `config` block, on one line with `\n` between lines, for example `RESTATE_CONFIG_EXTRA='[worker.self-proposer-congestion-control]\nlimit = 16'`. Only tables the block doesn't have already. It is empty in every standard run (`../../SETUP.md` §2); `start.sh` passes it to the orchestrator Job, and the run manifest records the rendered config.

## Service pods

There are 18 pods of the app image (`../Dockerfile`), each with 2 vCPU and 4 GiB, 6 per app node. Each pod runs 2 Node.js processes (`NODE_PROCESSES=2`, `node:cluster`), so it has 2 event loops; the pod's `/metrics` sums both. The endpoint keeps Node's HTTP/2 defaults; the server caps each connection at 8 concurrent streams (`worker.invoker.http2-streams-per-connection-limit`), so Restate opens more connections and they spread over more pods (`../RESTATE.md` §2.1). They sit behind ClusterIP Services and are registered with Restate by URL.

| Layout | `restate-svc` (W, Counter) | `restate-branch` (Branch) | Used by |
|---|---|---|---|
| `default` | 18 | 0 | W1a, W1b, W3a, W3b, A1 |
| `w4` | 6 (parents) | 12 (branches) | W2a, W2b, W4 |

## Use

```sh
export RESTATE_IMAGE=ghcr.io/restatedev/restate:1.8.2-rc.1@sha256:22a69e8ffc97d0a2ee5266e2a7af8b17823cbc029a8060c0b5eb1bdda143f2ba
export APP_IMAGE=<ecr>/bench/restate-app@sha256:...
export SNAPSHOT_BUCKET=<bucket> STORAGE_CLASS=local-nvme              # ebs profile: STORAGE_CLASS=gp3-data DATA_VOLUME_SIZE=1000Gi (default 800Gi)

bash restate.sh operator           # once per cluster
bash restate.sh reset default      # down + up + services + register: a fresh system
bash restate.sh verify             # the "Verify after deploy" checks of ../RESTATE.md §1
bash restate.sh leaders            # partition leaders per node
```

**`reset`** deletes the `RestateCluster`; its namespace, volumes and pods go with it. It also deletes the snapshots in S3, then recreates everything, so every run starts from empty state (`../../SETUP.md` §5, retention).

**`verify` checks:**
- 3 server pods in 3 zones, each node with a location;
- replication `{zone: 2}` for partitions and logs;
- 48 partitions, each with an active leader;
- the data directory on the profile's disk;
- one partition-store database per partition (`db-<id>` directories) and `use-multi-db-layout = true` in the server's config dump (`../RESTATE.md` §2.1);
- the log server's fsync is off;
- the invoker's HTTP/2 stream cap is 8 (the release default, read from the server's config dump);
- a snapshot reaches S3.
