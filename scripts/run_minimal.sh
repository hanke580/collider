#!/usr/bin/env bash
# Collider: the push-button minimal run (README.md, "Quick start").
#
#   ./scripts/run_minimal.sh                                    # SQLite, PostgreSQL, MariaDB and ClickHouse
#   ENGINES="sqlite mariadb" ./scripts/run_minimal.sh           # a subset
#   KEEP=1 ./scripts/run_minimal.sh                             # leave the engine containers running afterwards
#
# On a fresh CloudLab node (Ubuntu 22.04 or 24.04, x86_64) it installs what it needs (system packages, Docker, a
# Python environment), builds or starts each engine at the version of the paper's runs, runs Collider on it, groups
# the findings into alarms, and lists which of the paper's bugs the alarms point to. Every file goes under
# $COLLIDER_HOME (default: ./work in the repository): engines/ and suites/ (downloads), scratch/, results/.
#
# Settings (environment variables):
#   ENGINES        engines to test, from: sqlite postgres mariadb clickhouse    (default: all four)
#   WORKERS        slots tested in parallel per engine                          (default: 16)
#   CH_SOURCES     ClickHouse's slot sources; its test suite is left out by default, since a run with it takes
#                  over an hour; with harvest or stmt the suite is fetched     (default: catalog,context)
#   MARIADB_WITH_MYSQL_SUITE=1       MariaDB also reads MySQL's test suite, as the paper's runs did (1.2 GB more,
#                  a few minutes more, and the bugs that only MySQL's tests reach)
#   PG_PORT, MARIADB_PORT, CH_PORT   host ports of the engine containers        (default: 55432, 53306, 58123)
#   KEEP=1         do not remove the containers at the end
set -euo pipefail
trap 'echo "run_minimal.sh: failed at line $LINENO: $BASH_COMMAND" >&2' ERR

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
WORK=${COLLIDER_HOME:-$REPO/work}
ENGINES=${ENGINES:-"sqlite postgres mariadb clickhouse"}
WORKERS=${WORKERS:-16}
CH_SOURCES=${CH_SOURCES:-catalog,context}
PG_PORT=${PG_PORT:-55432}
MARIADB_PORT=${MARIADB_PORT:-53306}
MARIADB_WITH_MYSQL_SUITE=${MARIADB_WITH_MYSQL_SUITE:-0}
CH_PORT=${CH_PORT:-58123}
KEEP=${KEEP:-0}

# The versions of the paper's runs (README.md, "Engine versions").
SQLITE_URL=https://www.sqlite.org/2026/sqlite-src-3530400.zip              # SQLite 3.53.4, source id bf7c7f3003
SQLITE_SHA256=d18fa15aec74d8c17e1463f861095adc01b5ad190256acb4f91d22f0368d232b
PG_IMAGE=postgres@sha256:bd5dfa494a5a259704365813dbfa5fa6b3e69be7348d43b547f540c730478583           # 18.6
PG_SRC_URL=https://ftp.postgresql.org/pub/source/v18.6/postgresql-18.6.tar.bz2
MARIADB_IMAGE=mariadb@sha256:f4054da26e3a9dd6c8b5cc97363e544408b15c0fb369d7359c25dc04826eb6e1       # 13.0.2
MARIADB_SUITE_COMMIT=bdf154a3638d54a4d210e2a28962927581c02ef2                                      # mysql-test/main
MYSQL_SUITE_COMMIT=561753af986c3c006c4b6c7caa8359748fb55b22         # mysql-test of MySQL, the tag mysql-26.10.0
CH_IMAGE=clickhouse/clickhouse-server@sha256:5d6b622bbb109f40d12333187e44ae80864cf72aa71ae9a4704a53496615e941  # 26.9.12.8
CH_SUITE_COMMIT=4f7d574f7fc554549579a8a86b9b61453126eaa8                                           # tests/queries/0_stateless

RESULTS=$WORK/results
mkdir -p "$WORK/engines" "$WORK/suites" "$WORK/scratch" "$RESULTS"
T0=$(date +%s)
step() { printf '\n[%s +%ds] %s\n' "$(date +%H:%M:%S)" $(( $(date +%s) - T0 )) "$*"; }
want() { [[ " $ENGINES " == *" $1 "* ]]; }
SUDO=""; [ "$(id -u)" -ne 0 ] && SUDO="sudo"

# ------------------------------------------------------------------------------------------- the machine ----
step "System packages"
if command -v apt-get >/dev/null; then
  pkgs="build-essential zlib1g-dev libreadline-dev unzip bzip2 curl git python3-venv python3-pip"
  command -v docker >/dev/null || pkgs="$pkgs docker.io"
  $SUDO apt-get update -qq
  DEBIAN_FRONTEND=noninteractive $SUDO apt-get install -y -qq $pkgs >/dev/null
else
  echo "no apt-get: install a C compiler, make, unzip, bzip2, curl, git, Python 3 with venv, and Docker by hand"
fi
if [ "$ENGINES" != "sqlite" ]; then
  $SUDO systemctl start docker 2>/dev/null || true
  if docker info >/dev/null 2>&1; then DOCKER="docker"; else DOCKER="$SUDO docker"; fi
  $DOCKER info >/dev/null
fi

step "Python environment ($WORK/venv)"
[ -x "$WORK/venv/bin/python" ] || python3 -m venv "$WORK/venv"
"$WORK/venv/bin/pip" install -q --upgrade pip >/dev/null
"$WORK/venv/bin/pip" install -q -r "$REPO/requirements.txt"
PY="$WORK/venv/bin/python"
export PYTHONPATH="$REPO${PYTHONPATH:+:$PYTHONPATH}"

container() {       # name image [docker run options ...] -- [command arguments ...]
  local name=$1 image=$2; shift 2
  local opts=() args=()
  while [ $# -gt 0 ] && [ "$1" != "--" ]; do opts+=("$1"); shift; done
  [ $# -gt 0 ] && shift
  args=("$@")
  $DOCKER rm -f "$name" >/dev/null 2>&1 || true
  $DOCKER pull -q "$image" >/dev/null
  $DOCKER run -d --name "$name" "${opts[@]}" "$image" "${args[@]}" >/dev/null
}
fetch_suite() {     # dir repository commit path: the files under path at commit, nothing else (sparse, blobless)
  local dir=$1 repo=$2 commit=$3 path=$4
  [ -d "$dir/$path" ] && return 0
  rm -rf "$dir" && mkdir -p "$dir"
  (cd "$dir" && git init -q && git remote add origin "$repo" &&
   git sparse-checkout set --no-cone "/$path/" >/dev/null &&
   git fetch -q --depth 1 --filter=blob:none origin "$commit" && git checkout -q FETCH_HEAD)
}
wait_for() {        # what command...: retry for up to five minutes
  local what=$1; shift
  for _ in $(seq 1 150); do
    if "$@" >/dev/null 2>&1; then echo "  $what is up"; return 0; fi
    sleep 2
  done
  echo "  $what did not come up"; return 1
}
RECORDS=(); FAILED=()
run_collider() {    # engine label arguments...
  local engine=$1 label=$2; shift 2
  local t=$(date +%s)
  echo "  python3 -m collider $engine ... (log: $RESULTS/$label.log)"
  rm -f "$RESULTS/$label.json"
  if "$PY" -m collider "$engine" "$@" --workers "$WORKERS" --workdir "$WORK/scratch" --label "$label" \
       --out "$RESULTS/$label.json" > "$RESULTS/$label.log" 2>&1; then
    RECORDS+=("$RESULTS/$label.json")
    grep -E "slots; running|^done:" "$RESULTS/$label.log" | sed 's/^/  /'
  else
    FAILED+=("$label"); echo "  failed: see $RESULTS/$label.log"; tail -5 "$RESULTS/$label.log" | sed 's/^/  | /'
  fi
  echo "  $(( $(date +%s) - t )) s"
}

# ------------------------------------------------------------------------------------------- the engines ----
if want sqlite; then
  step "SQLite 3.53.4: build the shell from the release's source archive (with its test suite)"
  d=$WORK/engines/sqlite-src-3530400
  if [ ! -x "$d/sqlite3" ]; then
    curl -sSfL -o "$WORK/engines/sqlite-src-3530400.zip" "$SQLITE_URL"
    echo "$SQLITE_SHA256  $WORK/engines/sqlite-src-3530400.zip" | sha256sum -c --quiet
    (cd "$WORK/engines" && rm -rf sqlite-src-3530400 && unzip -q sqlite-src-3530400.zip)
    (cd "$d" && ./configure --all > configure.log 2>&1 && make -j"$(nproc)" sqlite3 > make.log 2>&1)
  fi
  "$d/sqlite3" -version
  step "SQLite: Collider, all slot sources"
  run_collider sqlite sqlite --bin "$d/sqlite3" --testdir "$d/test"
fi

if want postgres; then
  step "PostgreSQL 18.6: the official image, and the source release for its regression tests"
  if [ ! -d "$WORK/suites/postgresql-18.6/contrib" ]; then
    curl -sSfL "$PG_SRC_URL" | tar -xj -C "$WORK/suites"
  fi
  container collider-postgres "$PG_IMAGE" --memory=20g --shm-size=4g -p "127.0.0.1:$PG_PORT:5432" \
    -e POSTGRES_HOST_AUTH_METHOD=trust --tmpfs /var/lib/postgresql:rw,size=16g -- \
    -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c max_connections=300 -c shared_buffers=1GB
  wait_for "PostgreSQL" $DOCKER exec collider-postgres psql -h 127.0.0.1 -U postgres -tAc "SELECT 1"
  step "PostgreSQL: Collider, all slot sources"
  run_collider postgres postgres --dsn "host=127.0.0.1 port=$PG_PORT user=postgres dbname=postgres" \
    --srcdir "$WORK/suites/postgresql-18.6"
fi

if want mariadb; then
  step "MariaDB 13.0.2: the official image, and its test suite (mysql-test/main) at the paper's commit"
  s=$WORK/suites/mariadb
  fetch_suite "$s" https://github.com/MariaDB/server.git "$MARIADB_SUITE_COMMIT" mysql-test/main
  suites=("$s/mysql-test/main")
  if [ "$MARIADB_WITH_MYSQL_SUITE" = "1" ]; then
    fetch_suite "$WORK/suites/mysql" https://github.com/mysql/mysql-server.git "$MYSQL_SUITE_COMMIT" mysql-test
    suites=("$WORK/suites/mysql/mysql-test" "$s/mysql-test/main")
  fi
  container collider-mariadb "$MARIADB_IMAGE" --memory=16g --restart always -p "127.0.0.1:$MARIADB_PORT:3306" \
    --tmpfs /var/lib/mysql:rw,size=24g -e MARIADB_ALLOW_EMPTY_ROOT_PASSWORD=1 -e MARIADB_ROOT_HOST=% -- \
    --innodb-flush-log-at-trx-commit=0 --sync-binlog=0 --max-connections=600
  wait_for "MariaDB" $DOCKER exec collider-mariadb mariadb -h 127.0.0.1 -uroot -e "SELECT 1"
  step "MariaDB: Collider, all slot sources"
  run_collider mysql mariadb --mariadb "$MARIADB_PORT" --harvest "${suites[@]}"
  step "MariaDB: the session transcripts of the paper's bug table (examples/transcripts)"
  mkdir -p "$RESULTS/transcripts"
  for c in mariadb-column-delete mariadb-strict-date; do
    "$PY" "$REPO/examples/transcripts/transcript.py" --port "$MARIADB_PORT" \
      "$REPO/examples/transcripts/$c.sql" > "$RESULTS/transcripts/$c.txt"
    echo "  $RESULTS/transcripts/$c.txt"
  done
fi

if want clickhouse; then
  step "ClickHouse 26.9.12.8: the official image"
  container collider-clickhouse "$CH_IMAGE" --memory=24g --memory-swap=24g --ulimit nofile=262144:262144 \
    -p "127.0.0.1:$CH_PORT:8123" -e CLICKHOUSE_SKIP_USER_SETUP=1 --
  wait_for "ClickHouse" curl -sf "http://127.0.0.1:$CH_PORT/ping"
  suite=()
  if [[ ",$CH_SOURCES," == *",harvest,"* || ",$CH_SOURCES," == *",stmt,"* ]]; then
    fetch_suite "$WORK/suites/clickhouse" https://github.com/ClickHouse/ClickHouse.git "$CH_SUITE_COMMIT" \
      tests/queries/0_stateless
    suite=(--testdir "$WORK/suites/clickhouse/tests/queries/0_stateless")
  fi
  step "ClickHouse: Collider, slot sources $CH_SOURCES"
  run_collider clickhouse clickhouse --port "$CH_PORT" --sources "$CH_SOURCES" "${suite[@]}"
fi

# ------------------------------------------------------------------------------------------- the results ----
step "Results"
if [ ${#RECORDS[@]} -eq 0 ]; then echo "no record was written"; exit 1; fi
"$PY" -m collider report "${RECORDS[@]}" --out "$RESULTS/alarms.md"
"$PY" "$REPO/scripts/summary.py" "${RECORDS[@]}" | tee "$RESULTS/summary.txt"
echo
"$PY" "$REPO/scripts/known_bugs.py" "${RECORDS[@]}" | tee "$RESULTS/known_bugs.txt"

if [ "$KEEP" != "1" ] && [ -n "${DOCKER:-}" ]; then
  for c in collider-postgres collider-mariadb collider-clickhouse; do $DOCKER rm -f "$c" >/dev/null 2>&1 || true; done
fi
step "Done. Records, logs and alarms: $RESULTS"
if [ ${#FAILED[@]} -gt 0 ]; then echo "failed runs: ${FAILED[*]}"; exit 1; fi
