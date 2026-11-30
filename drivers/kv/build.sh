#!/usr/bin/env bash
# Build the LevelDB driver (kv_leveldb) against LevelDB at the commit of the paper's run.
#
#   drivers/kv/build.sh            # writes drivers/kv/bin/kv_leveldb
#
# Needs git, cmake, g++ and the snappy library (Ubuntu: build-essential cmake git libsnappy-dev).
# LevelDB is built as in the paper's run: release mode, with snappy, and without zstd, crc32c and tcmalloc
# (their detection is preset, so a machine that has them builds the same library).
# Settings: OUT (where the driver goes), WORK (LevelDB's source and build), LEVELDB_COMMIT.
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
OUT=${OUT:-$HERE/bin}
WORK=${WORK:-$HERE/build}
LEVELDB_COMMIT=${LEVELDB_COMMIT:-7ee830d02b623e8ffe0b95d59a74db1e58da04c5}
SRC=$WORK/leveldb-${LEVELDB_COMMIT:0:8}
BLD=$WORK/leveldb-${LEVELDB_COMMIT:0:8}-build
mkdir -p "$OUT" "$WORK"
if [ ! -f "$SRC/include/leveldb/db.h" ]; then
  rm -rf "$SRC" && mkdir -p "$SRC"
  (cd "$SRC" && git init -q && git remote add origin https://github.com/google/leveldb.git &&
   git fetch -q --depth 1 origin "$LEVELDB_COMMIT" && git checkout -q FETCH_HEAD)
fi
cmake -S "$SRC" -B "$BLD" -DCMAKE_BUILD_TYPE=Release -DLEVELDB_BUILD_TESTS=OFF -DLEVELDB_BUILD_BENCHMARKS=OFF \
  -DHAVE_ZSTD=OFF -DHAVE_CRC32C=OFF -DHAVE_TCMALLOC=OFF > "$WORK/cmake.log"
grep -q '^HAVE_SNAPPY:INTERNAL=1' "$BLD/CMakeCache.txt" || { echo "snappy not found (install libsnappy-dev)" >&2; exit 1; }
cmake --build "$BLD" --target leveldb -j "$(nproc)" > "$WORK/make.log"
g++ -O2 -std=c++17 -msse4.2 -DKV_COMMIT="\"${LEVELDB_COMMIT:0:8}\"" -I"$SRC/include" "$HERE/kvdrv.cc" \
    "$BLD/libleveldb.a" -lsnappy -lpthread -o "$OUT/kv_leveldb"
echo "$OUT/kv_leveldb: $(echo version | "$OUT/kv_leveldb" "$WORK/version-check" 2>/dev/null | head -1)"
rm -rf "$WORK/version-check"
