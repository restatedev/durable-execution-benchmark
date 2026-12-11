# Temporal setup

Deploys the Temporal side of the benchmark (`../TEMPORAL.md`, `../../SETUP.md` §4) as one of two stacks:

| Stack (`STACK`) | Layout | Namespaces | Node pools |
|---|---|---|---|
| `temporal` (default) | 3 nodes: Cassandra, OpenSearch and the services co-located | `temporal`, `temporal-app` | `temporal`, `apps-temporal` |
| `temporal-6n` | 6 nodes (resource variant): Cassandra alone on 3, OpenSearch and the services on 3 | `temporal-6n`, `temporal-6n-app` | `temporal-cassandra`, `temporal-services`, `apps-temporal-6n` |

Both stacks can run at the same time. The configuration is the same; only the values sized from the resources change with the layout (`../TEMPORAL.md` §1, `../../SETUP.md` §4): Cassandra 6 CPU / 12 GiB, heap 6 GiB, `concurrent_writes` 48 on 3 nodes, and 15 CPU / 27 GiB, heap 13.5 GiB, `concurrent_writes` 128 on 6; history 4 / 6 GiB → 8 / 14 GiB, matching and frontend 2 / 2 GiB → 3 / 4 GiB each. `temporal.sh` sets them from `TEMPORAL_LAYOUT` (default: `6n` for a stack named `*-6n`).

| File | Contents |
|---|---|
| `cassandra.yaml` | Cassandra 5.0.9: 3 pods, one per AZ; datacenter = region, rack = AZ; `concurrent_writes` and heap by layout, `paxos_variant` v2, 4 KB read-ahead on the data device; the init container fails if the node's `vm.max_map_count` is below 1048575 |
| `opensearch.yaml` | OpenSearch 2.x for visibility: 3 pods, heap 2 GiB, memory lock, security plugin off; the init container checks `vm.max_map_count` ≥ 262144 (set by the node, `../../setup/README.md`) |
| `temporal-values.yaml` | Values for Temporal's Helm chart 1.8.0 (server 1.32.2): 512 shards, Cassandra `maxConns` 20, the dynamic config of `../TEMPORAL.md` §2.1, namespace `default` with 1 d retention, the per-node resource split |
| `store-job.yaml` | Drops and recreates the keyspace (NetworkTopologyStrategy, RF 3) and the visibility index, as the chart's schema job does |
| `workers.yaml` | Worker Deployments: 18 pods × 2 worker processes; `temporal-branch` for W4's children and W2a/W2b's activities |
| `temporal.sh` | Install, reset per run, render, verify, uninstall |

```sh
bash temporal.sh install          # from a workstation: Cassandra, OpenSearch, the Helm release (needs helm)
bash temporal.sh reset default w1a # what the orchestrator does before every run
bash temporal.sh verify           # ../TEMPORAL.md §1 "Verify after deploy", including the placement on 6 nodes
STACK=temporal-6n bash temporal.sh install   # the 6-node layout, next to the 3-node one
bash temporal.sh uninstall        # from a workstation: the release, both namespaces and their volumes
```

**A reset** scales the Temporal server Deployments to 0, drops and recreates the keyspace and the visibility index (the Cassandra and OpenSearch processes keep running), clears Cassandra's drop snapshots, sets the visibility index translog to `async`, starts the server again, creates namespace `default` and deploys fresh worker pods on the workload's task queue (`w`; A1 `entities`).

**Uninstall** before the stack's nodes go or its storage profile changes: a StatefulSet's storage class can't change, and local volumes are tied to their node. A reset keeps the volumes.

**Environment:** `CASSANDRA_IMAGE`, `OPENSEARCH_IMAGE` (pinned by digest), `SERVER_TAG` and `ADMINTOOLS_TAG` (`<version>@<digest>`), `APP_IMAGE` (`../`, pinned by digest), `AWS_REGION`, `STACK`, `STORAGE_CLASS` and `DATA_VOLUME_SIZE` (Cassandra's volumes: `local-nvme` and 500Gi; on `ebs`, `gp3-data` and 1000Gi), `OPENSEARCH_STORAGE_CLASS` (`local-nvme`; on `ebs`, `gp3`).
