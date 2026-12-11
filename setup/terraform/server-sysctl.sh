#!/bin/bash
# Node user data for every server pool, on both storage profiles (SETUP.md, section 4): kernel
# settings that are node-wide, so no pod can scope them to itself. It runs before kubelet starts.
#   vm.max_map_count = 1048575: the value Cassandra's startup check expects (StartupChecks.java);
#   it also covers OpenSearch's minimum of 262144. The limit changes nothing for a process that
#   stays below it.
set -euxo pipefail

echo "vm.max_map_count = 1048575" >/etc/sysctl.d/90-bench.conf
sysctl -p /etc/sysctl.d/90-bench.conf
