#!/usr/bin/env bash
# CrateDB 6.5.1 as in the paper's run: one single-node server, heap 8 GB, data on a 2 GB tmpfs.
#
#   servers/cratedb.sh up | down        HTTP on 127.0.0.1:4200 (the adapter's endpoint), PostgreSQL on 5433
set -euo pipefail
IMAGE=crate@sha256:97a256cf4d5963442fae861249c4c4fb97d759ae2500272dbefe17859088651c   # 6.5.1

case "${1:-}" in
  up)
    if [ "$(cat /proc/sys/vm/max_map_count)" -lt 262144 ]; then sudo sysctl -w vm.max_map_count=262144; fi
    docker run -d --name collider-cratedb --restart always --ulimit core=0 --tmpfs /data:rw,size=2g \
      -p 127.0.0.1:4200:4200 -p 127.0.0.1:5433:5432 -e CRATE_HEAP_SIZE=8g \
      "$IMAGE" -Cdiscovery.type=single-node -Cstatement_timeout=10s -Cmemory.operation_limit=2147483647 \
      -Ccluster.max_shards_per_node=20000
    ;;
  down)
    docker rm -f collider-cratedb
    ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
