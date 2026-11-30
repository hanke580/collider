"""Command line.

  python3 -m collider sqlite     --bin PATH [--testdir DIR]                       --out FILE
  python3 -m collider postgres   [--dsn DSN] [--srcdir DIR]                       --out FILE
  python3 -m collider mysql      [--mysql PORT] [--mariadb PORT] [--tidb PORT] [--harvest DIR ...] --out FILE
  python3 -m collider clickhouse [--port PORT] [--testdir DIR]                    --out FILE
  python3 -m collider cockroach  [--dsn DSN] [--testdir DIR]                      --out FILE
  python3 -m collider doris      [--port PORT] [--testdir DIR]                    --out FILE
  python3 -m collider monetdb    [--port PORT] [--testdir DIR]                    --out FILE
  python3 -m collider databend   [--port PORT] [--testdir DIR]                    --out FILE
  python3 -m collider starrocks  [--port PORT] [--testdir DIR]                    --out FILE
  python3 -m collider duckdb     --bin PATH [--testdir DIR]                       --out FILE
  python3 -m collider datafusion [--testdir DIR]                                  --out FILE
  python3 -m collider materialize [--dsn DSN] [--testdir DIR]                     --out FILE
  python3 -m collider tdengine   --srcdir DIR [--home DIR]                        --out FILE
  python3 -m collider cratedb    [--port PORT] [--srcdir DIR]                     --out FILE
  python3 -m collider neo4j      [--port PORT] [--port-b PORT] [--tck DIR] [--srcdir DIR] --out FILE
  python3 -m collider elasticsearch --srcdir DIR [--port PORT] [--port-b PORT]    --out FILE
  python3 -m collider mongodb    --mongod PATH [--jstests DIR]                    --out FILE
  python3 -m collider leveldb    [--bin PATH]                                     --out FILE
  python3 -m collider report     RESULT.json [RESULT.json ...]                    --out TRIAGE.md

A run first finds the engine's slots (from its catalog, its regression tests and the context patterns),
then runs every checker on every slot, and writes one JSON record: the slot counts, the number of queries
and every finding with its witness. `report` groups the findings of one or more records into alarms.
"""
import argparse
import os
import sys
import tempfile
import time

from . import campaign

SOURCES = ('catalog', 'context', 'harvest', 'stmt')


def _git_head():
    import subprocess
    try:
        here = os.path.dirname(os.path.abspath(__file__))
        r = subprocess.run(['git', '-C', here, 'describe', '--always', '--dirty', '--tags'],
                           capture_output=True, text=True, timeout=10)
        return r.stdout.strip()
    except Exception:
        return ''


def _workdir(a, engine):
    """A fresh directory for the files of an embedded engine's probes."""
    d = os.path.join(os.path.abspath(a.workdir), '%s-%d' % (engine, os.getpid()))
    os.makedirs(d, exist_ok=True)
    return d


def main(argv=None):
    ap = argparse.ArgumentParser(prog='collider')
    sub = ap.add_subparsers(dest='cmd', required=True)
    s = sub.add_parser('sqlite', help='SQLite through its command-line shell')
    s.add_argument('--bin', required=True, help='the sqlite3 shell')
    s.add_argument('--testdir', help='test/ of the SQLite source tree')
    g = sub.add_parser('postgres', help='PostgreSQL')
    g.add_argument('--dsn', default='host=127.0.0.1 port=5440 user=postgres dbname=postgres')
    g.add_argument('--srcdir', help='the root of the PostgreSQL source tree (src/test/regress/sql, contrib/*/sql)')
    m = sub.add_parser('mysql', help='MySQL, MariaDB and TiDB, alone or together')
    m.add_argument('--mysql', type=int, help="the MySQL server's port")
    m.add_argument('--mariadb', type=int, help="the MariaDB server's port")
    m.add_argument('--tidb', type=int, help="the TiDB server's port")
    m.add_argument('--harvest', nargs='*', default=[],
                   help='test suites: mysql-test/ of MySQL, mysql-test/main of MariaDB')
    c = sub.add_parser('clickhouse', help='ClickHouse over HTTP')
    c.add_argument('--port', type=int, default=8123)
    c.add_argument('--testdir', help='tests/queries/0_stateless of the ClickHouse source tree')
    k = sub.add_parser('cockroach', help='CockroachDB')
    k.add_argument('--dsn', default='host=127.0.0.1 port=26257 user=root dbname=defaultdb sslmode=disable')
    k.add_argument('--testdir', help='pkg/sql/logictest/testdata/logic_test of the CockroachDB source tree')
    dr = sub.add_parser('doris', help='Apache Doris (MySQL protocol, front end and back end)')
    dr.add_argument('--port', type=int, default=9030, help="the front end's MySQL port")
    dr.add_argument('--testdir', help='regression-test/suites of the Doris source tree')
    md = sub.add_parser('monetdb', help='MonetDB')
    md.add_argument('--host', default='127.0.0.1')
    md.add_argument('--port', type=int, default=50000)
    md.add_argument('--database', default='monetdb')
    md.add_argument('--testdir', help='sql/test of the MonetDB source tree')
    b = sub.add_parser('databend', help='Databend over its MySQL handler')
    b.add_argument('--port', type=int, default=3307, help="the MySQL handler's port")
    b.add_argument('--host', default='127.0.0.1')
    b.add_argument('--testdir', help='tests/sqllogictests/suites of the Databend source tree')
    r = sub.add_parser('starrocks', help='StarRocks (MySQL protocol, front end and back end)')
    r.add_argument('--port', type=int, default=9030)
    r.add_argument('--testdir', help='test/sql of the StarRocks source tree')
    d = sub.add_parser('duckdb', help='DuckDB through its command-line shell')
    d.add_argument('--bin', required=True)
    d.add_argument('--testdir', help='test/sql of the DuckDB source tree')
    f = sub.add_parser('datafusion', help='Apache DataFusion through its Python package')
    f.add_argument('--testdir', help='datafusion/sqllogictest/test_files')
    z = sub.add_parser('materialize', help='Materialize')
    z.add_argument('--dsn', default='host=127.0.0.1 port=6885 user=materialize dbname=materialize')
    z.add_argument('--testdir', help='test/sqllogictest of the Materialize source tree')
    td = sub.add_parser('tdengine', help='TDengine over its REST gateways (servers/tdengine.sh)')
    td.add_argument('--srcdir', required=True, help='the TDengine source tree: its function catalog and test/')
    td.add_argument('--home', default=os.environ.get('COLLIDER_TDENGINE_HOME') or 'tdengine-home',
                    help="the directory whose log/ and log-cfg/ the containers mount (servers/tdengine.sh)")
    td.add_argument('--container', default='collider-tdengine')
    td.add_argument('--cfg-container', default='collider-tdengine-cfg', help='the server of the setting slots')
    cr = sub.add_parser('cratedb', help='CrateDB over HTTP (servers/cratedb.sh)')
    cr.add_argument('--host', default='127.0.0.1')
    cr.add_argument('--port', type=int, default=4200, help='the HTTP port')
    cr.add_argument('--srcdir', help='the CrateDB source tree (its tests)')
    nj = sub.add_parser('neo4j', help='Neo4j over Bolt (servers/neo4j.sh)')
    nj.add_argument('--port', type=int, default=7687, help='server a: every probe')
    nj.add_argument('--port-b', type=int, default=7688, help='server b: the vector fixture')
    nj.add_argument('--tck', help='tck/ of the openCypher repository (its features)')
    nj.add_argument('--srcdir', help='the Neo4j source tree (its tests)')
    es = sub.add_parser('elasticsearch', help='Elasticsearch through ES|QL (servers/elasticsearch.sh)')
    es.add_argument('--srcdir', required=True,
                    help='the Elasticsearch source tree: the ES|QL function registry, its docs and test fixtures')
    es.add_argument('--port', type=int, default=9200, help='node a: every probe')
    es.add_argument('--port-b', type=int, default=9201, help='node b: the setting slots')
    es.add_argument('--container', default='collider-elasticsearch', help="node a's container (restarted if it hangs)")
    es.add_argument('--container-b', default='collider-elasticsearch-b')
    mg = sub.add_parser('mongodb', help='MongoDB (servers/mongodb.sh)')
    mg.add_argument('--mongod', required=True, help='the mongod binary (its operators are read from it)')
    mg.add_argument('--data', default='/dev/shm/collider-mongo', help='the servers\' data directories')
    mg.add_argument('--logs', default='mongo-home/log', help='the servers\' logs')
    mg.add_argument('--port', type=int, default=27100, help='server a: every probe')
    mg.add_argument('--port-b', type=int, default=27101, help='server b: the slots that change the server')
    mg.add_argument('--jstests', help='jstests/ of the MongoDB source tree')
    lv = sub.add_parser('leveldb', help='LevelDB through its driver (drivers/kv/build.sh)')
    lv.add_argument('--bin', help='the driver (default: drivers/kv/bin/kv_leveldb)')
    lv.add_argument('--size-workers', type=int, default=4,
                    help='slots tested in parallel among the storage slots, whose values reach 2^32 bytes')
    rp = sub.add_parser('report', help='group the findings of one or more records into alarms')
    rp.add_argument('results', nargs='+')
    rp.add_argument('--out', required=True)
    for p in (s, g, m, c, k, dr, md, b, r, d, f, z, td, cr, nj, es, mg, lv):
        p.add_argument('--out', required=True, help='the JSON record to write')
        p.add_argument('--label', default='', help='a free-form label stored in the record')
        p.add_argument('--workers', type=int, default=32, help='slots tested in parallel')
        p.add_argument('--sources', default=','.join(SOURCES),
                       help='slot sources, a comma-separated subset of %s (default: all)' % ','.join(SOURCES))
        p.add_argument('--workdir', default=os.environ.get('COLLIDER_WORKDIR') or
                       os.path.join(tempfile.gettempdir(), 'collider'),
                       help='scratch directory of the embedded engines (default $COLLIDER_WORKDIR or %(default)s)')
        p.add_argument('--limit', type=int, default=0, help='test only the first N slots (for a quick look)')
        p.add_argument('--isolate', default='', help='slot ids (comma-separated) tested alone, one worker, after the '
                       'others: a slot whose probes take the server down would take the probes beside it down too')
        p.add_argument('--isolate-file', help='a file of slot ids to isolate, one per line or comma-separated')
    a = ap.parse_args(argv)
    if a.cmd == 'report':
        from . import report
        cl = report.main(a.results, a.out)
        print('%d findings in %d alarms -> %s' % (sum(len(c['findings']) for c in cl.values()), len(cl), a.out))
        return 0
    sources = tuple(x for x in a.sources.split(',') if x)
    bad = [x for x in sources if x not in SOURCES]
    if bad:
        ap.error('unknown slot source(s): %s' % ', '.join(bad))
    log = lambda *x: print(*x, flush=True)    # noqa: E731
    t0 = time.time()
    if a.cmd == 'sqlite':
        from .engines import SQLiteCLI
        from .surfaces import sqlite as S
        eng = SQLiteCLI(a.bin, workdir=_workdir(a, 'sqlite'))
        ver = eng.version()
        log('SQLite %s (%s)' % (ver, a.bin))
        slots = S.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'sqlite', 'version': ver, 'binary': a.bin}
    elif a.cmd == 'mysql':
        from .engines import MySQLProto
        from .surfaces import mysql as M
        engs = []
        for flavor, port in (('mysql', a.mysql), ('mariadb', a.mariadb), ('tidb', a.tidb)):
            if port:
                engs.append(MySQLProto(flavor, port, flavor))
        if not engs:
            ap.error('mysql: give at least one of --mysql, --mariadb, --tidb')
        vers = {e.name: e.version() for e in engs}
        log('engines: %s' % vers)
        slots = M.build(engs, sources, a.harvest, a.workers, log)
        meta = {'engine': 'mysql-family', 'version': vers}
    elif a.cmd == 'postgres':
        from .engines import Postgres
        from .surfaces import postgres as P
        eng = Postgres(dsn=a.dsn)
        ver = eng.version()
        log('PostgreSQL %s' % ver)
        slots = P.build(eng, a.srcdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'postgres', 'version': ver}
    elif a.cmd == 'duckdb':
        from .engines import DuckDBCLI
        from .surfaces import duckdb as D
        eng = DuckDBCLI(a.bin, workdir=_workdir(a, 'duckdb'))
        ver = eng.version()
        log('DuckDB %s (%s)' % (ver, a.bin))
        slots = D.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'duckdb', 'version': ver, 'binary': a.bin}
    elif a.cmd == 'clickhouse':
        from .engines import ClickHouseHTTP
        from .surfaces import clickhouse as C
        eng = ClickHouseHTTP(port=a.port)
        ver = eng.version()
        log('ClickHouse %s' % ver)
        slots = C.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'clickhouse', 'version': ver}
    elif a.cmd == 'cockroach':
        from .engines import Postgres
        from .surfaces import cockroach as K
        # CockroachDB commits an open transaction before DDL unless told not to,
        # which would let a probe's tables outlive its rollback.
        # lock_timeout: a CREATE SCHEMA blocked on a lease can wait for hours
        # (statement_timeout does not stop it); versions without the setting skip it
        eng = Postgres(name='cockroach', dsn=a.dsn, session_init=('SET autocommit_before_ddl = false',
                                                                 "SET lock_timeout = '10s'"))
        ver = eng.run(['SELECT version()']).scalar()
        log('CockroachDB %s' % ver)
        slots = K.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'cockroach', 'version': ver}
    elif a.cmd == 'datafusion':
        from .engines import DataFusionPy
        from .surfaces import datafusion as F
        # one worker process per harness thread, each program in a fresh SessionContext
        eng = DataFusionPy(procs=a.workers, workdir=_workdir(a, 'datafusion'))
        ver = eng.version()
        log('DataFusion %s (Python package datafusion %s)' % (ver, eng.package_version))
        slots = F.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'datafusion', 'version': ver, 'package': eng.package_version}
    elif a.cmd == 'monetdb':
        from .engines import MonetDB
        from .surfaces import monetdb as MD
        eng = MonetDB(host=a.host, port=a.port, database=a.database)
        ver = eng.version()
        log('MonetDB %s' % ver)
        slots = MD.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'monetdb', 'version': ver}
    elif a.cmd == 'materialize':
        from .engines import Materialize
        from .surfaces import materialize as Z
        # one cluster per worker thread, plus one for the main thread (engines.Materialize)
        eng = Materialize(dsn=a.dsn, clusters=a.workers + 1)
        ver = eng.version()
        log('Materialize %s' % ver)
        slots = Z.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'materialize', 'version': ver}
    elif a.cmd == 'databend':
        from .engines import DatabendProto
        from .surfaces import databend as B
        eng = DatabendProto(port=a.port, host=a.host)
        ver = eng.version()
        log('Databend %s' % ver)
        slots = B.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'databend', 'version': ver}
    elif a.cmd == 'tdengine':
        os.environ['COLLIDER_TDENGINE_SRC'] = os.path.abspath(a.srcdir)
        os.environ['COLLIDER_TDENGINE_HOME'] = os.path.abspath(a.home)
        from .adapters.tdengine import TDengine
        from .surfaces import tdengine as TD
        # one REST gateway per worker thread (adapters/tdengine.py)
        eng = TDengine(container=a.container, cfg_container=a.cfg_container, gateways=a.workers, log=log)
        ver = eng.version()
        log('TDengine %s' % ver)
        info = {}
        slots = TD.build(eng, os.path.join(a.srcdir, 'test'), sources, a.workers, log, info)
        engs, meta = eng, {'engine': 'tdengine', 'version': ver, 'builder': info}
    elif a.cmd == 'cratedb':
        from .adapters.cratedb import CrateDB
        from .surfaces import cratedb as CR
        eng = CrateDB(host=a.host, port=a.port)
        ver = eng.version()
        log('CrateDB %s' % ver)
        info = {}
        slots = CR.build(eng, a.srcdir, sources, a.workers, log, info)
        engs, meta = eng, {'engine': 'cratedb', 'version': ver, 'builder': info}
    elif a.cmd == 'neo4j':
        from .adapters.neo4j_bolt import Neo4jBolt
        from .surfaces import neo4j as NJ
        eng = Neo4jBolt(port=a.port, port_b=a.port_b)
        ver = eng.version()
        log('Neo4j %s' % ver)
        slots, info = NJ.build(eng, a.tck, a.srcdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'neo4j', 'version': ver, 'builder': info}
    elif a.cmd == 'elasticsearch':
        os.environ['COLLIDER_ELASTICSEARCH_SRC'] = os.path.abspath(a.srcdir)
        from .adapters.elasticsearch import EsqlEng
        from .surfaces import elasticsearch as ES
        eng = EsqlEng(port=a.port, port_b=a.port_b, container=a.container, container_b=a.container_b)
        ver = eng.version()
        log('Elasticsearch %s' % ver)
        info = {}
        slots = ES.build(eng, sources, a.workers, log, info)
        engs, meta = eng, {'engine': 'elasticsearch', 'version': ver,
                           'builder': {k: v for k, v in info.items() if k != 'suite'}}
    elif a.cmd == 'mongodb':
        os.environ['COLLIDER_MONGOD'] = os.path.abspath(a.mongod)
        os.environ['COLLIDER_MONGO_DATA'] = os.path.abspath(a.data)
        os.environ['COLLIDER_MONGO_LOGS'] = os.path.abspath(a.logs)
        from .adapters.mongodb import MongoEng
        from .surfaces import mongodb as MG
        eng = MongoEng(port=a.port, port_b=a.port_b)
        ver = eng.version()
        log('MongoDB %s' % ver)
        slots = MG.build(eng, a.jstests, sources, a.workers, log)
        engs, meta = eng, {'engine': 'mongodb', 'version': ver, 'binary': a.mongod}
    elif a.cmd == 'leveldb':
        from .adapters.kv import KV
        from .surfaces import kv as KVS
        eng = KV('leveldb', binary=a.bin, workdir=os.path.abspath(a.workdir), timeout=900)   # makes leveldb-<pid> there
        ver = eng.version()
        log('LevelDB %s (%s)' % (ver, eng.binary))
        slots = KVS.build(eng, sources, log)
        engs, meta = eng, {'engine': 'leveldb', 'version': ver, 'binary': eng.binary}
    elif a.cmd == 'doris':
        from .febe import Doris
        from .surfaces import doris as DS
        eng = Doris(a.port)
        ver = eng.version()
        log('Doris %s' % ver)
        slots = DS.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'doris', 'version': ver}
    else:
        from .febe import FeBeProto
        from .surfaces import starrocks as R
        eng = FeBeProto('starrocks', a.port, 'starrocks')
        ver = eng.version()
        log('StarRocks %s' % ver)
        slots = R.build(eng, a.testdir, sources, a.workers, log)
        engs, meta = eng, {'engine': 'starrocks', 'version': ver}
    if a.limit:
        slots = slots[:a.limit]
    meta['label'] = a.label
    meta['sources'] = list(sources)
    meta['commit'] = _git_head()
    meta['discovery_seconds'] = round(time.time() - t0, 1)
    iso = set(x.strip() for x in a.isolate.split(',') if x.strip())
    if a.isolate_file:
        iso |= set(x.strip() for x in open(a.isolate_file).read().replace('\n', ',').split(',') if x.strip())
    if a.cmd == 'leveldb':
        # the storage slots write values of up to 2^32 bytes: fewer of them at a time
        parts = [([x for x in slots if x.surface != 'storage'], a.workers),
                 ([x for x in slots if x.surface == 'storage'], a.size_workers)]
    else:
        parts = [([x for x in slots if x.sid not in iso], a.workers), ([x for x in slots if x.sid in iso], 1)]
    meta['isolated_slots'] = sorted(iso)
    log('%d slots; running the checkers with %d workers' % (len(slots), a.workers))
    findings, probes, secs = [], 0, 0.0
    for these, workers in parts:
        if these:
            if workers != a.workers:
                log('%d slot%s with %d worker%s' % (len(these), '' if len(these) == 1 else 's', workers,
                                                     '' if workers == 1 else 's'))
            f1, p1, s1 = campaign.run(engs, these, workers, log)
            findings, probes, secs = findings + f1, probes + p1, secs + s1
    rec = campaign.write(a.out, meta, slots, findings, probes, secs)
    by = {}
    for x in rec['findings']:
        by[x['oracle']] = by.get(x['oracle'], 0) + 1
    log('done: %d slots, %d queries, %.0fs, findings by checker: %s, set aside by the guards: %s -> %s' %
        (len(slots), probes, secs, by, dict(rec['suppressed_by_reason']), a.out))
    return 0


if __name__ == '__main__':
    sys.exit(main())
