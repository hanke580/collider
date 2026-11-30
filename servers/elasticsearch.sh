#!/usr/bin/env bash
# Elasticsearch 9.5.6 (ES|QL) as in the paper's run: two single-node servers, security off, data on tmpfs.
#
#   servers/elasticsearch.sh up | down
#
#   node a   every probe (127.0.0.1:9200), heap 8 GB, 12 CPUs, 16 GB tmpfs
#   node b   the setting slots (127.0.0.1:9201), heap 1 GB, 4 CPUs, 4 GB tmpfs
# The adapter restarts a node that hangs (docker restart), so the container names are those the run is given
# (--container, --container-b; these are the defaults). Elasticsearch needs vm.max_map_count >= 262144.
set -euo pipefail
IMAGE=docker.elastic.co/elasticsearch/elasticsearch@sha256:79b4f1de4c15e6eca824723086a51e5934406d614d410cc11be77748cafac537

run() {      # name, port, heap, cpus, tmpfs size
  docker run -d --name "$1" --restart always --cpus "$4" --ulimit core=0 \
    --tmpfs "/usr/share/elasticsearch/data:rw,size=$5,uid=1000,gid=0" -p "127.0.0.1:$2:9200" \
    -e discovery.type=single-node -e xpack.security.enabled=false -e ES_JAVA_OPTS="-Xms$3 -Xmx$3" \
    "$IMAGE"
}

case "${1:-}" in
  up)
    if [ "$(cat /proc/sys/vm/max_map_count)" -lt 262144 ]; then sudo sysctl -w vm.max_map_count=262144; fi
    run collider-elasticsearch 9200 8g 12 16g
    run collider-elasticsearch-b 9201 1g 4 4g
    ;;
  down)
    docker rm -f collider-elasticsearch collider-elasticsearch-b
    ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
