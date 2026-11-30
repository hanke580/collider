#!/usr/bin/env bash
# Neo4j 2026.10.2 as in the paper's run: two servers, Bolt on 127.0.0.1 only.
#
#   servers/neo4j.sh up | down
#
#   server a   every probe (port 7687), heap up to 8 GB, container limit 12 GB
#   server b   the committed vector fixture (port 7688), heap up to 2 GB, container limit 4 GB
# Data and logs under $COLLIDER_NEO4J_HOME (default: ./neo4j-home).
set -euo pipefail
IMAGE=neo4j@sha256:88458a76de0704f543bab66b7df1984b36ac3f24de3c2e2d74c8fa1972ebb8cf   # 2026.10.2-community
HOME_DIR=$(realpath -m "${COLLIDER_NEO4J_HOME:-neo4j-home}")

run() {      # name, port, directory, heap, page cache, transaction memory, container memory
  mkdir -p "$3/data" "$3/logs"
  docker run -d --name "$1" --restart always --user "$(id -u):$(id -g)" --memory "$7" --ulimit core=0 \
    -p "127.0.0.1:$2:7687" \
    -v "$3/data":/data -v "$3/logs":/logs \
    -e NEO4J_AUTH=none \
    -e NEO4J_server_memory_heap_initial__size=1g -e NEO4J_server_memory_heap_max__size="$4" \
    -e NEO4J_server_memory_pagecache_size="$5" \
    -e NEO4J_db_memory_transaction_max=384m -e NEO4J_dbms_memory_transaction_total_max="$6" \
    -e NEO4J_db_transaction_timeout=20s \
    -e NEO4J_dbms_usage__report_enabled=false \
    -e NEO4J_server_fleet__discovery_enabled=false -e NEO4J_dbms_fleet__manager_enabled=false \
    "$IMAGE"
}

case "${1:-}" in
  up)
    run collider-neo4j 7687 "$HOME_DIR/a" 8g 512m 6g 12g
    run collider-neo4j-b 7688 "$HOME_DIR/b" 2g 256m 1g 4g
    ;;
  down)
    docker rm -f collider-neo4j collider-neo4j-b
    ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
