#!/usr/bin/env bash
# TDengine 3.4.3.9 as in the paper's run: two containers, one for the probes and one for the setting slots.
#
#   servers/tdengine.sh up | down
#
# The image's entrypoint runs taosd only. The REST gateways (taosadapter, in the image) are started by Collider's
# adapter inside each container, one per worker, each in a loop that starts it again when it dies, and are reached
# at the container's bridge address (no port is published). The adapter writes that loop into the directory each
# container mounts at /var/log/taos: $COLLIDER_TDENGINE_HOME/log and $COLLIDER_TDENGINE_HOME/log-cfg, so the run
# must see the same COLLIDER_TDENGINE_HOME (default: ./tdengine-home).
set -euo pipefail
IMAGE=tdengine/tsdb@sha256:7adea6c93115e98b5097f919fab542c9f924eb76527fdc7dc89524c6a54c8f30   # 3.4.3.9
HOME_DIR=$(realpath -m "${COLLIDER_TDENGINE_HOME:-tdengine-home}")

run() {      # name, log directory, memory limit, size of the data tmpfs
  mkdir -p "$2"
  docker run -d --name "$1" --hostname "$1" --restart always --memory "$3" --ulimit core=0 \
    --log-opt max-size=50m --log-opt max-file=2 \
    -e TAOS_DISABLE_ADAPTER=1 -e TAOS_DISABLE_KEEPER=1 -e TAOS_DISABLE_EXPLORER=1 -e TAOS_DISABLE_TAOSX=1 \
    -e TAOS_MONITOR=0 -e TAOS_TELEMETRY_REPORTING=0 -e TAOS_CRASH_REPORTING=0 \
    --tmpfs "/var/lib/taos:size=$4" \
    -v "$2:/var/log/taos" \
    "$IMAGE"
}

case "${1:-}" in
  up)
    # the data is on tmpfs and counts against the memory limit (taosd wants 2 GB free in its data directory)
    run collider-tdengine "$HOME_DIR/log" 10g 4g
    run collider-tdengine-cfg "$HOME_DIR/log-cfg" 2g 3g
    echo "export COLLIDER_TDENGINE_HOME=$HOME_DIR"
    ;;
  down)
    docker rm -f collider-tdengine collider-tdengine-cfg
    ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
