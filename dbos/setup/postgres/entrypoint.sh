#!/bin/bash
# Patroni configuration for the benchmark (DBOS.md §2.1). The bootstrap section only applies when the
# cluster is created; Patroni then keeps it in the DCS (Kubernetes Endpoints) for all members.
set -euo pipefail
cat >/home/postgres/patroni.yml <<__EOF__
bootstrap:
  dcs:
    ttl: 30
    loop_wait: 10
    retry_timeout: 10
    # quorum commit ANY 1 of the 2 standbys; strict: never fall back to asynchronous commit
    synchronous_mode: quorum
    synchronous_node_count: 1
    synchronous_mode_strict: true
    postgresql:
      use_pg_rewind: true
      parameters:
        max_connections: ${PG_MAX_CONNECTIONS}
        shared_buffers: ${PG_SHARED_BUFFERS}
        effective_cache_size: ${PG_EFFECTIVE_CACHE_SIZE}
        synchronous_commit: remote_write
      # TLS and auth off on the private network (SETUP.md §5, parity rule)
      pg_hba:
        - local all all trust
        - host all all 0.0.0.0/0 trust
        - host replication all 0.0.0.0/0 trust
  initdb:
    - encoding: UTF8
    - locale: en_US.UTF-8
    - data-checksums
restapi:
  listen: 0.0.0.0:8008
  connect_address: '${PATRONI_KUBERNETES_POD_IP}:8008'
postgresql:
  listen: 0.0.0.0:5432
  connect_address: '${PATRONI_KUBERNETES_POD_IP}:5432'
  data_dir: /home/postgres/pgdata/data
  pgpass: /tmp/pgpass
  authentication:
    superuser:
      username: postgres
      password: dbos
    replication:
      username: standby
      password: standby
kubernetes:
  use_endpoints: true
  bypass_api_service: true
  labels:
    application: patroni
    cluster-name: ${PATRONI_SCOPE}
__EOF__
exec patroni /home/postgres/patroni.yml
