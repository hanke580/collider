# Collider

Collider is a testing tool that finds **narrowing bugs** in database engines: an engine holds an integer from its
interface in a narrower internal type and handles a value that does not fit differently from what its documentation
specifies, usually silently.

Collider asks each place where an integer enters the engine, a **slot**, about a base value `N` and its **partner**
`N + 2^w` for each type width `w` (8, 16, 32 and 64 bits). A correct engine tells the two apart, so a slot that gives
both the same answer for all three of its base values, a **collision**, likely narrows the value to `w` bits. Four
complementary checkers catch the narrowing bugs that do not collide, and three guards set aside the slots that
collide by design. No checker needs a specification or a reference implementation.

* [Contents](#contents)
* [Quick start: the push-button minimal run](#quick-start-the-push-button-minimal-run)
* [Running Collider on an engine](#running-collider-on-an-engine)
* [Reading the output](#reading-the-output)
* [Where each part of the paper is in the code](#where-each-part-of-the-paper-is-in-the-code)

## Contents

| path | what |
|---|---|
| [`collider/`](collider/) | the tool, a Python 3 package (`python3 -m collider`) |
| [`scripts/run_minimal.sh`](scripts/run_minimal.sh) | the push-button minimal run on a CloudLab node |
| [`scripts/summary.py`](scripts/summary.py) | one line per run record: slots, queries, findings by checker, alarms, time |
| [`scripts/known_bugs.py`](scripts/known_bugs.py), [`scripts/known_bugs.json`](scripts/known_bugs.json) | which of the paper's bugs the alarms of a run point to |
| [`examples/transcripts/`](examples/transcripts/) | the session transcripts of the paper's bug table (marked †): MDEV-41572 and MDEV-41549 on MariaDB 13.0.2, with the scripts that produce them |
| [`servers/`](servers/) | the servers of the paper's runs: start scripts for TDengine, CrateDB, Neo4j, Elasticsearch and MongoDB, and the Databend image |
| [`drivers/kv/`](drivers/kv/) | the LevelDB driver (`kvdrv.cc`) and its build script |
| [`requirements.txt`](requirements.txt) | the Python database drivers (`requirements-optional.txt`: MonetDB, Neo4j, MongoDB, DataFusion) |

## Quick start: the push-button minimal run

The minimal run tests four engines of the paper, **SQLite, PostgreSQL, MariaDB and ClickHouse**, at the versions of
the paper's runs, and shows which of the paper's bugs Collider flags on them.

**Machine.** A CloudLab node with Ubuntu 22.04 or 24.04 (x86_64), sudo and Internet access, about 10 GB of free
disk, and 32 GB of memory or more. The paper's machine is a CloudLab `c220g5` node (two 10-core Intel Xeon Silver
4114 CPUs at 2.2 GHz, 187 GB of memory, Ubuntu 22.04); any node type works. If the root file system is small, put
the work directory on a larger disk: `export COLLIDER_HOME=/mydata/collider-work`.

**Run.**

```bash
git clone https://github.com/hanke580/collider.git
cd collider
./scripts/run_minimal.sh
```

The script does everything, and it can be run again (downloads and builds are kept):

1. installs the system packages it needs (a C compiler, `git`, `curl`, `unzip`, Python's `venv`, and `docker.io` if
   Docker is missing) and creates a Python environment with the drivers of `requirements.txt` in `work/venv`;
2. **SQLite 3.53.4**: downloads the release's source archive (checksum checked), builds the shell with
   `./configure --all`, and runs Collider with all four slot sources (the catalog, the test suite's calls and
   statements, the context patterns), reading the archive's `test/` suite;
3. **PostgreSQL 18.6**: starts the official image (pinned by digest) and runs Collider with all four sources,
   reading the regression tests of the 18.6 source release;
4. **MariaDB 13.0.2**: starts the official image, fetches only `mysql-test/main` of the MariaDB repository at the
   commit of the paper's run, runs Collider with all four sources, and replays the two session transcripts of
   [`examples/transcripts/`](examples/transcripts/) on the server (`MARIADB_WITH_MYSQL_SUITE=1` also reads MySQL's
   test suite, as the paper's runs did: 1.2 GB more);
5. **ClickHouse 26.9.12.8**: starts the official image and runs Collider with the catalog and the context patterns
   (`CH_SOURCES=catalog,context,harvest,stmt` adds its test suite, which makes the run over an hour);
6. groups the findings into alarms, prints a summary, lists which of the paper's bugs the alarms point to, and
   removes the containers (`KEEP=1` keeps them).

On a `c220g5` node the whole run takes about 40 minutes: two to install packages, two to build SQLite, then about
9 minutes for SQLite, 4 for PostgreSQL, 8 for MariaDB and 12 for ClickHouse.
`ENGINES="sqlite mariadb" ./scripts/run_minimal.sh` tests a subset; `WORKERS=8` tests fewer slots in parallel
(default 16). The ports and the other settings are listed at the top of the script.

**Results** (in `work/results/`):

| file | what |
|---|---|
| `<engine>.json` | the run record: slot counts, number of queries, every finding with its witness (below) |
| `<engine>.log` | the run's log: one line per slot source, then progress |
| `alarms.md`, `alarms.json` | the findings of all runs grouped into alarms, one row per alarm |
| `summary.txt` | one line per run (`scripts/summary.py`) |
| `known_bugs.txt` | per engine, the paper's bugs that the alarms point to, and those they do not, with the slot sources the paper's run flagged them from (`scripts/known_bugs.py`) |
| `transcripts/` | the two MariaDB transcripts, as produced on this run |

The end of the output, on a `c220g5` node (`summary.txt`, then the first line per engine of `known_bugs.txt`):

```
run         version                         slots  queries  findings  alarms  seconds  findings by checker
sqlite      3.53.4                           3207   102705       117      42      536  collision 55, equivalence 18, monotonic 15, read-back 29
postgres    18.6 (Debian 18.6-1.pgdg13+2)    2832    83718        16      11      260  collision 3, equivalence 13
mariadb     mariadb 13.0.2-MariaDB-ubu2604   3869   140468       597      73      464  collision 365, equivalence 214, monotonic 18
clickhouse  26.9.12.8                        1452    85304       126      82      710  arithmetic 14, collision 67, equivalence 9, monotonic 36

ClickHouse: 7 of the paper's 10 bugs on ClickHouse flagged (sources run: catalog,context)
MariaDB: 12 of the paper's 15 bugs on MariaDB flagged (sources run: catalog,context,harvest,stmt)
PostgreSQL: 1 of the paper's 1 bugs on PostgreSQL flagged (sources run: catalog,context,harvest,stmt)
SQLite: 10 of the paper's 10 bugs on SQLite flagged (sources run: catalog,context,harvest,stmt)
total: 30 of the paper's bugs flagged
```

`known_bugs.txt` lists each bug with the checkers and alarms that flag it, among them the paper's running example
(MD41572, MariaDB's `COLUMN_DELETE`) and its case studies (PG19743, PostgreSQL's `crypt()`; MD41549, MariaDB's
date parser). The bugs it does not flag need what the minimal run leaves out: ClickHouse's test suite for three
ClickHouse bugs; MySQL's test suite for two MariaDB bugs (with `MARIADB_WITH_MYSQL_SUITE=1`, 14 of the 15, in ten
minutes instead of eight); and, for the last MariaDB bug, MySQL, MariaDB and TiDB run together, as in the paper
(the family's function catalog then comes from MySQL).

The numbers can differ slightly from run to run: a few statement slots whose answer depends on the clock (SQLite's
`zipfile.test` stores the current time) are kept in one run and not in another, and a query that exceeds the engine's
time limit counts as an answer, so a heavily loaded machine can change a few findings.

## Running Collider on an engine

Collider talks to a running engine (or runs an embedded engine's shell) and needs nothing else. Install the drivers
(`pip install -r requirements.txt`) and run, from the repository's root:

```bash
python3 -m collider ENGINE [engine options] --out RECORD.json [--sources SOURCES] [--workers N]
python3 -m collider report RECORD.json [RECORD.json ...] --out ALARMS.md
```

A run first finds the engine's slots, then runs every checker on every slot, and writes one record. `report` groups
the findings of one or more records into alarms (`ALARMS.md`, and `ALARMS.json` beside it).

| option | |
|---|---|
| `--sources` | the slot sources, a subset of `catalog,context,harvest,stmt` (default: all four). `catalog`: the built-in functions and settings that the engine lists; `harvest`: integer literals that are a whole function argument in the engine's regression tests (and digit runs inside string arguments); `stmt`: every integer literal of every statement in those tests, with the earlier statements replayed as setup; `context`: the context patterns. `harvest` and `stmt` need the engine's test suite (`--testdir`, `--srcdir` or `--harvest`) |
| `--workers` | slots tested in parallel (default 32; the paper's runs used 8 to 16) |
| `--workdir` | where the embedded engines (SQLite, DuckDB, DataFusion) keep their probe files (default `$COLLIDER_WORKDIR` or `/tmp/collider`) |
| `--label` | a label stored in the record |
| `--limit` | test only the first N slots, for a quick look |

Every query runs in isolation, after its slot's setup: in a fresh process, a rolled-back transaction, or a fresh
session and database, depending on the engine. The MySQL-protocol engines are reached as `root` without a password
on `127.0.0.1`, and a database named `wbt` is created for the probes. (`wbt` is the tool's working name: the objects
that Collider creates in an engine, such as its database, prepared statements and probe schemas, keep it, so that the
queries are those of the paper's runs.)

### The engines of the paper

The commands and the versions of the paper's runs. The images are pinned by digest; each test suite is the
directory of the engine's source repository named in the table, at the commit or tag given.

| engine | version | how to start it | `python3 -m collider ...` | test suite |
|---|---|---|---|---|
| SQLite | 3.53.4 | `sqlite-src-3530400.zip` from sqlite.org, `./configure --all && make sqlite3` | `sqlite --bin sqlite3 --testdir test` | `test/` of the same archive |
| PostgreSQL | 18.6 | `postgres@sha256:bd5dfa494a5a259704365813dbfa5fa6b3e69be7348d43b547f540c730478583` ¹ | `postgres --dsn "host=127.0.0.1 port=5432 user=postgres dbname=postgres" --srcdir postgresql-18.6` | the source release (`src/test/regress/sql`, `contrib/*/sql`) |
| MySQL | 26.10.0 | `mysql@sha256:7b16ec7caa94ca7e92f4c5ec287de69d2e8738db056ceb629022951a6f6d910b` ² | `mysql --mysql 3306 --harvest mysql-server/mysql-test mariadb/mysql-test/main` | `mysql-test/` of mysql/mysql-server at `mysql-26.10.0` |
| MariaDB | 13.0.2 | `mariadb@sha256:f4054da26e3a9dd6c8b5cc97363e544408b15c0fb369d7359c25dc04826eb6e1` ² | `mysql --mariadb 3306 --harvest ...` (as above) | `mysql-test/main` of MariaDB/server at `bdf154a3638d54a4d210e2a28962927581c02ef2` |
| TiDB | v8.5.3 | `pingcap/tidb@sha256:00f015520ce91734c3fbec720f23448e790e691655c7e181544a620872a00c61` | `mysql --tidb 4000 --harvest ...` (as above) | the MySQL and MariaDB suites |
| ClickHouse | 26.9.12.8 | `clickhouse/clickhouse-server@sha256:5d6b622bbb109f40d12333187e44ae80864cf72aa71ae9a4704a53496615e941` ³ | `clickhouse --port 8123 --testdir ClickHouse/tests/queries/0_stateless` | ClickHouse/ClickHouse at `4f7d574f7fc554549579a8a86b9b61453126eaa8` |
| CockroachDB | v26.3.2 | `cockroachdb/cockroach@sha256:bc15746ef2c2493b2cfd46a76898a745587d068b1a259fff3c4447c3f3b36ea2 start-single-node --insecure --store=type=mem,size=8GiB` | `cockroach --dsn "host=127.0.0.1 port=26257 user=root dbname=defaultdb sslmode=disable" --testdir cockroach/pkg/sql/logictest/testdata/logic_test` | cockroachdb/cockroach at `d30c905fff79ef825adc96bcc647f1872a90f2ff` |
| Doris | 4.1.4 | front end `apache/doris@sha256:3cbfc9b6293057a0b7f10c2e597f20f4a6bafed0729dfa9795db21eae2e136bb` (`fe-4.1.4`), back end `apache/doris@sha256:08c139f3d0ec45090a5214fd76f19f84b871d05f1a2db83b5e35a85c193617b2` (`be-4.1.4`) ⁴ | `doris --port 9030 --testdir doris/regression-test/suites` | apache/doris at `4.1.4` |
| MonetDB | 11.55.7 (Dec2025-SP3) | `monetdb/monetdb@sha256:a71e6e8c8402beadc51aebf944b465ee5b185c7ae4a9e6808b5d9133ee921786` ⁶ | `monetdb --port 50000 --testdir MonetDB/sql/test` | MonetDB/MonetDB at `Dec2025_SP3_release` |
| Databend | v1.2.881 | `docker build -t collider-databend servers/databend` ⁵ | `databend --port 3307 --testdir databend/tests/sqllogictests/suites` | databendlabs/databend at `v1.2.881` |
| TDengine | 3.4.3.9 | `servers/tdengine.sh up` ⁷ | `tdengine --srcdir TDengine` | taosdata/TDengine at `ver-3.4.3.9`: `source/libs/function/src/builtins.c` and `docs/en/05-tdengine-sql/04-data-query/03-function.md` (its function catalog), `test/cases` |
| CrateDB | 6.5.1 | `servers/cratedb.sh up` | `cratedb --port 4200 --srcdir crate` | crate/crate at `6.5.1` (the whole tree: its docs, tests and sqllogictests) |
| Neo4j | 2026.10.2 | `servers/neo4j.sh up` (two servers) | `neo4j --port 7687 --port-b 7688 --tck openCypher/tck --srcdir neo4j` | `tck/` of opencypher/openCypher at `1.0.0-M23`; `community/` of neo4j/neo4j at `2026.10.2` |
| Elasticsearch | 9.5.6 | `servers/elasticsearch.sh up` (two nodes) | `elasticsearch --srcdir elasticsearch --isolate-file servers/elasticsearch-isolate.txt` | elastic/elasticsearch at `v9.5.6`: `docs/reference/query-languages/esql/kibana/generated`, `x-pack/plugin/esql/src/main/java/org/elasticsearch/xpack/esql/expression/function`, `x-pack/plugin/esql/qa/testFixtures/src/main` |
| MongoDB | 8.0.4 | `servers/mongodb.sh up` (two servers, the release binary) | `mongodb --mongod mongo-home/mongodb-8.0.4/bin/mongod --jstests mongo/jstests --sources catalog,context,harvest` | mongodb/mongo at `r8.0.4`: `jstests/aggregation`, `jstests/core` |
| LevelDB | `7ee830d0` | `drivers/kv/build.sh` ⁸ | `leveldb --workdir DIR --sources catalog,context --workers 6` | none |

¹ `docker run -d -p 127.0.0.1:5432:5432 -e POSTGRES_HOST_AUTH_METHOD=trust --shm-size=4g --tmpfs /var/lib/postgresql:rw,size=16g IMAGE -c fsync=off -c synchronous_commit=off -c full_page_writes=off -c max_connections=300 -c shared_buffers=1GB`.
The statement slots run DDL in every probe, so the engines run without durability: answers do not depend on it.

² `docker run -d --restart always -p 127.0.0.1:3306:3306 --tmpfs /var/lib/mysql:rw,size=24g -e MYSQL_ALLOW_EMPTY_PASSWORD=yes -e MYSQL_ROOT_HOST=% IMAGE --innodb-flush-log-at-trx-commit=0 --sync-binlog=0 --max-connections=600`
(MySQL also `--skip-log-bin --innodb-doublewrite=0`; MariaDB takes `MARIADB_ALLOW_EMPTY_ROOT_PASSWORD=1 MARIADB_ROOT_HOST=%`).
`--restart always` matters: a statement that crashes the server is recorded as a crash, and the adapter waits for
the restart. Run the three engines together (`--mysql P --mariadb P --tidb P`) for the sibling comparison of the
MySQL family; each also runs alone.

³ `docker run -d --restart always --ulimit nofile=262144:262144 -p 127.0.0.1:8123:8123 -e CLICKHOUSE_SKIP_USER_SETUP=1 IMAGE`.

⁴ One front end and one back end on a Docker network (and `sudo sysctl -w vm.max_map_count=2000000`):
`docker network create --subnet 172.30.80.0/24 doris-net`, then
`docker run -d --name doris-fe --restart always --net doris-net --ip 172.30.80.2 -e FE_SERVERS="fe1:172.30.80.2:9010" -e FE_ID=1 -p 127.0.0.1:9030:9030 FE_IMAGE` and
`docker run -d --name doris-be --restart always --net doris-net --ip 172.30.80.3 -e FE_SERVERS="fe1:172.30.80.2:9010" -e BE_ADDR="172.30.80.3:9050" BE_IMAGE`.
A probe that kills the back end is recorded as a crash, and the other probes wait for the back end to come back.

⁵ `docker run -d --restart always --memory 48g -p 127.0.0.1:3307:3307 collider-databend`: the official image with
user `root` without a password and an entrypoint that exits when the query server does (see the Dockerfile).

⁶ `docker run -d --restart always --ulimit core=0 -p 127.0.0.1:50000:50000 -e MDB_DB_ADMIN_PASS=monetdb -e MDB_DB_PROPERTIES=vmmaxsize=68719476736,memmaxsize=34359738368,nthreads=64,ncopyintothreads=64 IMAGE`
(the adapter connects as `monetdb` with password `monetdb`; `pip install -r requirements-optional.txt` for its driver).

⁷ Two containers: one for the probes and one for the setting slots, which change the whole server. The adapter starts
TDengine's REST gateways inside them, one per worker, and writes the gateways' loop into the directory that both
containers mount (`$COLLIDER_TDENGINE_HOME`, default `./tdengine-home`; the run's `--home` must be the same).

⁸ `drivers/kv/build.sh` fetches LevelDB at commit `7ee830d02b623e8ffe0b95d59a74db1e58da04c5` and builds it as the paper's
run did (release mode, with snappy; needs `cmake` and `libsnappy-dev`); the driver answers `LevelDB 1.23 7ee830d0`.
The storage slots write values of up to 2^32 bytes, one store per probe: put `--workdir` on a disk with about 20 GB
free, and allow about 20 GB of memory per worker among them (`--size-workers`, default 4).

Some slots take the server down with them, and their probes would take the probes beside them down too. The paper's
runs tested these alone, with one worker, after the others (`--isolate` or `--isolate-file`): the MySQL family's
`function:REPEAT:1:4b113b8b3a`, and Elasticsearch's `SPARKLINE` slots (`servers/elasticsearch-isolate.txt`).
The paper's runs used 8 workers for SQLite, PostgreSQL, MonetDB, CrateDB and Elasticsearch; 12 for CockroachDB and
Databend; 16 for the MySQL family, ClickHouse, TDengine, Neo4j and MongoDB; 4 for Doris; and 6 for LevelDB.

A test suite is fetched quickly with a sparse, blobless clone of its directory alone, as `scripts/run_minimal.sh`
does (`fetch_suite`):

```bash
mkdir mariadb && cd mariadb && git init -q && git remote add origin https://github.com/MariaDB/server.git
git sparse-checkout set --no-cone /mysql-test/main/
git fetch --depth 1 --filter=blob:none origin bdf154a3638d54a4d210e2a28962927581c02ef2 && git checkout FETCH_HEAD
```

The engines' adapters are in `collider/engines.py`, `collider/febe.py` and `collider/adapters/`. The package also has
adapters and slot builders for StarRocks (`starrocks`), DuckDB (`duckdb --bin`), Apache
DataFusion (`datafusion`, through its Python package) and Materialize (`materialize`); `python3 -m collider ENGINE
--help` lists the options of each.

### How long a run takes

A run's queries are determined by its slots, values and checkers, and the run ends when the last query has its
answer: the run is deterministic and needs no time budget. A query that exceeds the engine's time limit counts as an
answer, and a slot is abandoned after three such timeouts. On the paper's machine, a full run (all four sources) takes
about five minutes on PostgreSQL, ten on SQLite or MariaDB alone, half an hour on MySQL, MariaDB and TiDB together,
over an hour on ClickHouse or Databend, and at most 3.5 hours (Doris).

## Reading the output

**The record** (`--out`) is one JSON object: the engine and its version, `slots` (total, by surface, by source),
`probes` (the number of queries), `seconds`, `findings`, and `suppressed` (the findings a guard set aside, each with
the guard's reason). Each finding has `oracle` (its checker), `engine`, `slot` (the query, with `{v}` where the
value goes, its setup and source), `detail` (the witness: the values and the answers that break the check), `gate`
(the neighbouring values between which the answer goes wrong, when a bisection found them) and `cluster` (its alarm).

The checkers are named in the records as in the code:

| in the paper | in the records | flags |
|---|---|---|
| collision | `wrap` | `f(N) = f(N + 2^w)` for all three bases `N`, at the narrowest width `w` that collides; negative bases for sign misreads |
| monotonic | `monotonic` | an answer that grows (or shrinks) steadily over small and medium-sized values and turns back at a power of two |
| read-back | `readback-bool`, `readback-collision` | a large request for a setting that reads back like a small one, or a non-zero request that turns a boolean setting off |
| equivalence | `paths` (and `siblings`) | two equivalent queries that disagree on one value (`siblings`: MySQL, MariaDB and TiDB disagree, in a family run) |
| arithmetic | `exact` | an answer other than the exact one, which Collider computes |
| crash | `crash` | a query that crashes the engine |

The reasons in `suppressed`: `saturation` (at 8 and 16 bits and for negative bases, the slot reads the integer as bits
rather than saturating), `explicit narrowing` (the statement itself converts the value to a fixed-width type),
`gate ...` and `erratic` (a monotonic or sibling turn whose gate is not at a binary width, or not a clean
transition), and `unanimous` (in a family run, a collision that all three engines show alike: the dialect's
semantics). A collision that the periodicity guard
sets aside (`N + 2^(w-2)` collides too) is not recorded.

**The alarms** (`report`) group the findings by where they arise: one function argument, one setting, one literal
shape inside a string, one context pattern and type. A person reads alarms, not findings. `ALARMS.md` has one row
per alarm, with its most direct witness.

**Known bugs.** `python3 scripts/known_bugs.py RECORD.json ...` lists, per engine, which of the paper's new bugs
(its bug table) the alarms point to. It looks each alarm up in `scripts/known_bugs.json`, the alarms of the paper's
runs that point to a bug, so it is meant for the versions of the table above.

## Where each part of the paper is in the code

| the paper | the code |
|---|---|
| Overview (the five steps) | `collider/cli.py` (one run), `collider/campaign.py` (every slot through the checkers, the record) |
| Finding Slots: the catalog, the regression tests, the context patterns | `collider/surfaces/<engine>.py` (each engine's catalog, harvest and contexts), `surfaces/harvest.py` (literals of the tests), `surfaces/stmt.py` (statement slots and their setup), `surfaces/wide.py` (the context patterns shared by the engines), `surfaces/common.py` (argument positions and liveness) |
| Generating Values: pairs and the neighbours of the widths | `collider/values.py` |
| Checking Answers: the collision checker and the complementary checkers | `collider/oracles.py`: `wrap_general` and `_wrap_case` (collision), `monotonic`, `readback`, `paths` (equivalence), `exact` and `exact_int` (arithmetic), `siblings` |
| Guarding Against False Positives | `collider/oracles.py`: periodicity (in `_wrap_case`), `_saturated`, `explicit_narrowing`; grouping into alarms: `collider/report.py` |
| the bisection of a gate | `collider/gate.py` |
| engine adapters | `collider/engines.py`, `collider/febe.py` (StarRocks and Doris: a front end with back ends that may crash), `collider/adapters/` (TDengine, CrateDB, Neo4j, Elasticsearch, MongoDB, LevelDB); slot builders of the engines without a SQL catalog: `collider/surfaces/{tdengine,cratedb,neo4j,elasticsearch,mongodb,kv}.py` and their test-suite readers (`*_suite.py`) |

## License

Apache License 2.0 (see [`LICENSE`](LICENSE)).
