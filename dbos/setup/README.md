# DBOS setup

Deploys the DBOS side of the benchmark (`../DBOS.md`, `../../SETUP.md` §4) on the `postgres` node pool, with the app pods on `apps-dbos` (stack `dbos`, `../../setup/README.md`).

| File | Contents |
|---|---|
| `postgres/` | Image: the official PostgreSQL 18 image plus Patroni 4.1.5 (`patroni[kubernetes,psycopg3]`), after Patroni's Kubernetes example. `entrypoint.sh` writes the Patroni configuration of `../DBOS.md` §2.1 |
| `postgres.yaml` | 3 PostgreSQL pods, one per AZ, 27 GiB each; Patroni on Kubernetes Endpoints; Service `postgres` points at the leader |
| `migrate-job.yaml` | `npm run migrate` from the app image: `dbos schema` for the system database, knex for the app tables |
| `app.yaml` | App StatefulSets: 18 pods × 2 processes (`dbos-app`), or 6 parents + 12 branch pods in W2a, W2b and W4 (`dbos-branch`) |
| `dbos.sh` | Install, reset per run, render, verify, uninstall |

```sh
bash dbos.sh install           # PostgreSQL + Patroni; waits for a leader and 2 streaming standbys
bash dbos.sh reset default     # what the orchestrator does before every run
bash dbos.sh verify            # ../DBOS.md §1 "Verify after deploy"
bash dbos.sh uninstall         # PostgreSQL, the apps and their volumes: before the nodes go or the storage profile changes
```

**A reset** stops the app pods, drops and recreates the databases `bench` and `bench_dbos_sys` on the leader, runs the migration job, and starts fresh app pods. The PostgreSQL cluster keeps running.

**Authentication** is off (`trust` in `pg_hba`), the parity rule for the private network (`../../SETUP.md` §5); the connection strings still carry the user `postgres`.

**Environment:** `POSTGRES_IMAGE` (built from `postgres/`, pinned by digest), `APP_IMAGE` (`../`, pinned by digest), `STORAGE_CLASS` and `DATA_VOLUME_SIZE` (`local-nvme` and 500Gi; on `ebs`, `gp3-data` and 1000Gi).
