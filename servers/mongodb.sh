#!/usr/bin/env bash
# MongoDB 8.0.4 as in the paper's run: the release binary, two servers on 127.0.0.1, data on tmpfs.
#
#   servers/mongodb.sh up | down
#
#   server a   every probe (port 27100), WiredTiger cache 8 GB
#   server b   the slots that change the server (port 27101), WiredTiger cache 2 GB
# The adapter starts a server again after a crash, with the same flags, so the run must see the same binary,
# data and log directories (python3 -m collider mongodb --mongod ... --data ... --logs ...; these are the defaults
# under $COLLIDER_MONGO_HOME, default ./mongo-home).
set -euo pipefail
URL=https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2204-8.0.4.tgz
SHA256=379af0b4faeb8d5263ed4024ff0781021578fbbc0744b368c245fa8045824155
HOME_DIR=$(realpath -m "${COLLIDER_MONGO_HOME:-mongo-home}")
MONGOD=$HOME_DIR/mongodb-8.0.4/bin/mongod
DATA=${COLLIDER_MONGO_DATA:-/dev/shm/collider-mongo}
LOGS=$HOME_DIR/log

case "${1:-}" in
  up)
    if [ ! -x "$MONGOD" ]; then
      mkdir -p "$HOME_DIR/mongodb-8.0.4"
      curl -sSfL -o "$HOME_DIR/mongodb-8.0.4.tgz" "$URL"
      echo "$SHA256  $HOME_DIR/mongodb-8.0.4.tgz" | sha256sum -c --quiet
      tar -xzf "$HOME_DIR/mongodb-8.0.4.tgz" -C "$HOME_DIR/mongodb-8.0.4" --strip-components=1
    fi
    mkdir -p "$DATA/data-a" "$DATA/data-b" "$LOGS"
    "$MONGOD" --dbpath "$DATA/data-a" --port 27100 --bind_ip 127.0.0.1 --logpath "$LOGS/mongod-a.log" --logappend \
      --fork --wiredTigerCacheSizeGB 8
    "$MONGOD" --dbpath "$DATA/data-b" --port 27101 --bind_ip 127.0.0.1 --logpath "$LOGS/mongod-b.log" --logappend \
      --fork --wiredTigerCacheSizeGB 2
    echo "python3 -m collider mongodb --mongod $MONGOD --data $DATA --logs $LOGS ..."
    ;;
  down)
    "$MONGOD" --shutdown --dbpath "$DATA/data-a" || true
    "$MONGOD" --shutdown --dbpath "$DATA/data-b" || true
    ;;
  *) echo "usage: $0 up|down" >&2; exit 2 ;;
esac
