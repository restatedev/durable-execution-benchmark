# PostgreSQL 18 with Patroni 4.1.5 (DBOS.md §1), following Patroni's own Kubernetes example
# (patroni/patroni v4.1.5, kubernetes/Dockerfile): the official postgres image plus Patroni in a venv.
FROM docker.io/library/postgres:18.6-bookworm@sha256:f1ea2a1a4fb7b68d4836be1fdcb8a6466a89b072158bf9d97663600538c294c5

ARG PATRONI_VERSION=4.1.5
RUN export DEBIAN_FRONTEND=noninteractive \
 && apt-get update -y \
 && apt-get install -y --no-install-recommends python3 python3-venv curl jq locales \
 && localedef -i en_US -c -f UTF-8 -A /usr/share/locale/locale.alias en_US.UTF-8 \
 && python3 -m venv /opt/patroni \
 && /opt/patroni/bin/pip install --no-cache-dir "patroni[kubernetes,psycopg3]==${PATRONI_VERSION}" \
 && apt-get clean -y && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /home/postgres && chown postgres:postgres /home/postgres \
 && sed -i "s|^postgres:\(.*\):/var/lib/postgresql:|postgres:\1:/home/postgres:|" /etc/passwd

COPY entrypoint.sh /entrypoint.sh
ENV PATH=/opt/patroni/bin:$PATH LC_ALL=en_US.UTF-8 LANG=en_US.UTF-8
EXPOSE 5432 8008
USER postgres
WORKDIR /home/postgres
CMD ["/bin/bash", "/entrypoint.sh"]
