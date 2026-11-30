"""Databend surfaces. Databend speaks the MySQL protocol, so engines.DatabendProto runs it: raw server
text, a fresh session where a slot asks for one, and the MySQL family's isolation
for statement slots (a database of its own per slot, probes in a transaction that
ends with the session; Databend has all three).

Catalog: system.functions gives the names and whether a function is an aggregate,
but its syntax, example and description columns are empty (v1.2.881), so arities
1-4 and integer argument positions are inferred by probing with typed fillers, as
for ClickHouse (common.infer_int_slots); a slot is kept if it is live and its
answer repeats. Volatile functions and those that read the session, the user or
system state are not slots; table functions with side effects live in
system.table_functions and are not read. Integer settings of system.settings are
read-back slots (SET x = {v}, then read it back in the same fresh session), except
those that set resources, time limits, files, storage or the network.

Harvest: tests/sqllogictests/suites (sqllogictest, read by harvest.slt_records),
every integer literal that is a whole argument of a function call in a query.
A self-contained query runs as it is; any other runs in a database of its own,
built once per slot from the file's earlier statements on the tables it names
(stmt.slice_setup; statements that fail are dropped, as stmt.validate does). The
file's latest session settings are replayed in every probe's session, as the
DuckDB and CockroachDB harvests replay them in the probe's process or transaction.
Statement slots: the same files through stmt.build, with the MySQL family's
isolation entry. Databend's suite also creates tables and stages at fixed external
locations ('fs:///tmp/...', 's3://...') and tenant-wide objects (stages, connections,
file formats, sequences, tasks) that stmt.UNSAFE does not name; the reader here
(stmt_records) marks those statements as expected to fail, so they are neither
replayed nor probed, and no probe shares storage with another.

Contexts: the generic accumulator, decimal literal width, cast, temporal cast and
constant narrowing fixtures of the other engines, in Databend SQL. Constant
narrowing compares a scan; the same rows stored one block each, so that block
range and bloom pruning decide what is read (Databend's Fuse tables have no
secondary index; pruning is their index); a widened column; the constant as a
session variable ($k keeps the constant's type, as MySQL's SET @k does; Databend
has no PREPARE); and the exact reference."""
import os
import re
from decimal import Decimal

from .. import values as V
from ..core import Slot
from .common import infer_int_slots, parallel_map
from .duckdb import literal_of
from .harvest import sites, slt_records, Deduper
from .mysql import _expect_narrow

# The value as the server renders it while its text is short, else NULL; the length,
# digest and type. The text is the value's VARIANT rendering: to_variant takes every
# type, where CAST(x AS STRING) fails on arrays, tuples, maps and binary; a string's
# text is the string itself, a decimal's and a 64-bit integer's are exact. LIMIT 1000
# bounds a set-returning function (generate_series, unnest, flatten, json_each).
WRAP = ("SELECT CASE WHEN length(t) <= 256 THEN x END, length(t), md5(t), typeof(x) FROM "
        "(SELECT x, json_to_string(to_variant(x)) AS t FROM (SELECT %CALL% AS x LIMIT 1000) s) s2")
WRAP_AGG = ("SELECT CASE WHEN length(t) <= 256 THEN x END, length(t), md5(t), typeof(x) FROM "
            "(SELECT x, json_to_string(to_variant(x)) AS t FROM "
            "(SELECT %CALL% AS x FROM (SELECT number + 1 AS i FROM numbers(6)) n) s) s2")
# releases before json_to_string (Databend 0.8, 0.9) render the value with CAST instead, or they would have no
# catalog slot at all
WRAP_OLD = ("SELECT CASE WHEN length(t) <= 256 THEN x END, length(t), md5(t), typeof(x) FROM "
            "(SELECT x, CAST(x AS VARCHAR) AS t FROM (SELECT %CALL% AS x LIMIT 1000) s) s2")
WRAP_AGG_OLD = ("SELECT CASE WHEN length(t) <= 256 THEN x END, length(t), md5(t), typeof(x) FROM "
                "(SELECT x, CAST(x AS VARCHAR) AS t FROM "
                "(SELECT %CALL% AS x FROM (SELECT number + 1 AS i FROM numbers(6)) n) s) s2")
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
ARITIES = [1, 2, 3, 4]            # no syntax column to read them from
# ClickHouse's typed fillers in Databend SQL, then VARIANT, BITMAP and GEOMETRY, the
# types of the json_*, bitmap_* and st_* families (reached by two-argument forms)
FILLERS = ["'abcdefghij'", "3", "'a.b.c.d'", "'.'", "TIMESTAMP '2000-01-01 12:34:56'", "1.5",
           "[10, 20, 30]", "'[10,20,30]'", "DATE '2000-01-01'", "'UTC'",
           "parse_json('[10,20,30]')", "to_bitmap('1,2,3')", "st_geometryfromwkt('LINESTRING(0 0, 2 2, 4 4)')"]
# volatile, or reading the session, the user or system state, or block-dependent
DENY = re.compile(r'^(rand|random|uuid|gen_random_uuid|now|today|tomorrow|yesterday|current_\w*|currentdatabase|'
                  r'currentuser|database|user|version|connection_id|client_session_id|last_query_id|sleep|'
                  r'getvariable|timezone|stream_has_data|running_difference|grouping)$', re.I)


def catalog(eng):
    o = eng.run(['SELECT name, is_aggregate FROM system.functions ORDER BY name'])
    sigs = {}
    for name, agg in o.rows:
        n = name.strip("'")
        if DENY.match(n) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', n):
            continue
        sigs[n] = (agg.strip("'").lower() in ('1', 'true'), ARITIES)
    return sigs, len(o.rows)


def function_slots(eng, sigs, workers=32):
    items = sorted(sigs.items())
    wrap_, wrap_agg_ = WRAP, WRAP_AGG
    if not eng.run([WRAP.replace('%CALL%', 'abs(1)')]).ok:
        wrap_, wrap_agg_ = WRAP_OLD, WRAP_AGG_OLD          # no json_to_string on this release

    def one(item):
        name, (agg, arities) = item
        wrap, fill = (wrap_agg_, ['i'] + FILLERS[:3]) if agg else (wrap_, FILLERS)
        out = infer_int_slots(eng, 'databend', name, arities, fill, lambda c, w=wrap: w.replace('%CALL%', c),
                              max_combos=24,
                              meta={'measures': FN_MEASURES, 'size_like': True, 'kind_col': 3,
                                    'oracles': ['wrap', 'monotonic']})
        # a slot must give the same answer twice
        keep = []
        for s in out:
            q = s.query.replace('{v}', '1')
            a, b = eng.run([q]), eng.run([q])
            if a.ok and b.ok and a.key() == b.key():
                keep.append(s)
        return keep
    return parallel_map(one, items, workers)


# resources, time limits, files and storage, the network, caches, locks, background work
SETTING_DENY = re.compile(r'(timeout|_secs$|seconds|_in_days$|_hours$|_ms$|time_budget|memory|exceeded_limit|'
                          r'threads|worker|concurrency|buffer|spill|vacuum|retention|storage|(^|_)io_|file|parquet|'
                          r'hive|flight|external_server|http_|network|cache|queue|(^|_)lock(_|$)|recluster|compact|'
                          r'copy|(^|_)dio$|sandbox|warehouse|tenant|udf_cloud)')


def setting_slots(eng):
    o = eng.run(["SELECT name FROM system.settings WHERE type = 'UInt64' ORDER BY name"])
    out = []
    for (name,) in o.rows:
        n = name.strip("'")
        if SETTING_DENY.search(n):
            continue
        out.append(Slot('databend', 'setting', n, "SELECT value FROM system.settings WHERE name = '%s'" % n,
                        setup=('SET %s = {v}' % n,), small=(100, 101, 102),
                        meta={'readback': True, 'fresh': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# --------------------------------------------------------------- contexts ---
def accumulator_slots():
    out = []
    for typ, p, s in (('DECIMAL(38,0)', 38, 0), ('DECIMAL(18,0)', 18, 0), ('DECIMAL(38,10)', 38, 10),
                      ('DECIMAL(76,0)', 76, 0), ('BIGINT', 19, 0), ('BIGINT UNSIGNED', 20, 0), ('INT', 10, 0)):
        if typ == 'BIGINT':
            xs = [2**62, 2**63 - 1]
        elif typ == 'BIGINT UNSIGNED':
            xs = [2**63, 2**64 - 1]
        elif typ == 'INT':
            xs = [2**30, 2**31 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, typ=typ):
            x, k = v.split('|')
            return ['CREATE OR REPLACE TABLE {t}(id INT, c %s)' % typ,
                    'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                    'SELECT SUM(c) FROM {t}']

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot('databend', 'accumulator', 'SUM ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact'],
                              'cleanup': ['DROP TABLE IF EXISTS {t}']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('CREATE OR REPLACE TABLE {t}(id INT, a DECIMAL(38,6), b DECIMAL(38,6))',
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30, 31, 32, 33, 40)]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot('databend', 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths'],
                       'cleanup': ['DROP TABLE IF EXISTS {t}']})]


INT_TYPES = ('TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'TINYINT UNSIGNED', 'SMALLINT UNSIGNED', 'INT UNSIGNED',
             'BIGINT UNSIGNED')


def cast_slots():
    """The float pool (with the float-to-integer boundaries 2^31, 2^32, 2^63, 2^64) cast
    to every integer type, FLOAT, DOUBLE and a wide DECIMAL."""
    return [Slot('databend', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in INT_TYPES + ('FLOAT', 'DOUBLE', 'DECIMAL(38,4)')]


def temporal_cast_slots():
    """Databend's TIMESTAMP keeps microseconds and has no precision parameter: the
    direct cast against a cast through TIMESTAMP_TZ, and DATE directly against DATE
    through TIMESTAMP."""
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    out = []
    for t, via in (('TIMESTAMP', 'TIMESTAMP_TZ'), ('DATE', 'TIMESTAMP')):
        out.append(Slot('databend', 'temporal-cast', t, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS %s)' % t),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS %s) AS %s)' % (via, t))},
                              'pool': pool, 'oracles': ['paths']}))
    return out


NARROW_TYPES = [
    # column type, row literals, constants, widened type, the exact reference's type
    ('INT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'INT'),
    ('BIGINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'BIGINT'),
    ('INT UNSIGNED', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5'],
     'DECIMAL(38,15)', 'INT UNSIGNED'),
    ('TINYINT UNSIGNED', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '0.5', '2.5'], 'DECIMAL(38,15)',
     'TINYINT UNSIGNED'),
    ('DECIMAL(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'DECIMAL(38,15)', 'DECIMAL(10,1)'),
    # the wider constant is written typed, as for DuckDB and CockroachDB
    ('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
     ["TIMESTAMP '2020-01-02 12:00:00'", "TIMESTAMP '2020-01-02 00:00:00.5'",
      "TIMESTAMP '2020-01-02 23:59:59.999999'"], 'TIMESTAMP', 'DATE'),
]
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def narrowing_slots():
    out = []
    for typ, rows, cons, wide, ref_typ in NARROW_TYPES:
        # {t}: one block; {t2}: one INSERT, so one block, per row (seven blocks stay
        # below auto-compaction's threshold of 25), pruned by block statistics
        fixture = (('CREATE OR REPLACE TABLE {t}(id INT, c %s)' % typ,
                    'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)),
                    'CREATE OR REPLACE TABLE {t2}(id INT, c %s)' % typ) +
                   tuple('INSERT INTO {t2}(id, c) VALUES (%d, %s)' % (i, r) for i, r in enumerate(rows)))
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                vpred = ('c BETWEEN $wbt_k AND %s' % rows[-1]) if op == 'BETWEEN' else 'c %s $wbt_k' % op
                paths = {
                    'scan': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('c'))),
                    'pruned': ((), 'SELECT %s FROM {t2} WHERE %s' % (o, pred('c'))),
                    'widened': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('CAST(c AS %s)' % wide))),
                    'variable': (('SET VARIABLE wbt_k = {v}',), 'SELECT %s FROM {t} WHERE %s' % (o, vpred)),
                }
                out.append(Slot('databend', 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o, 'fresh': True,
                                      'cleanup': ['DROP TABLE IF EXISTS {t}', 'DROP TABLE IF EXISTS {t2}'],
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(rt, rows, op, o, literal_of(v))),
                                      'oracles': ['paths']}))
    return out


# ----------------------------------------------------------------- harvest ---
def test_files(testdir):
    out = []
    for root, _, fs in os.walk(testdir):
        out += [os.path.join(root, f) for f in fs if f.endswith('.test')]
    return sorted(out)


def _source(path, testdir):
    return os.path.relpath(path, os.path.dirname(testdir.rstrip('/')))


# setup statements replayed for a harvested query: rows of the file's own tables and
# views, their DDL, and session settings; never databases, global settings, stages,
# users, roles, grants, connections, tasks, streams, sequences, functions or other
# objects outside the slot's database, nor tables of the Random or external engines
SETUP_HEAD = re.compile(r'\s*(INSERT|REPLACE|UPDATE|DELETE|MERGE|TRUNCATE|'
                        r'(CREATE|DROP|ALTER)\s+(OR\s+REPLACE\s+)?((TEMPORARY|TEMP|TRANSIENT)\s+)?(TABLE|VIEW)\b|'
                        r'SET\s+(?!GLOBAL\b|ROLE\b|SECONDARY\b|DEFAULT\s+ROLE\b)\w+)', re.I)
SETUP_BAD = re.compile(r'\b(GLOBAL|STAGE|GRANT|REVOKE|COPY|LOCATION|EXTERNAL|ICEBERG|HIVE|VACUUM|UNDROP|ATTACH|'
                       r'CONNECTION|ENGINE\s*=\s*(RANDOM|ICEBERG|DELTA))\b', re.I)
# volatile, session or system state, stages and files
HARVEST_SKIP = re.compile(r'\b(rand|random|uuid|gen_random_uuid|now|today|tomorrow|yesterday|sleep|connection_id|'
                          r'last_query_id|version|getvariable|current_\w+|database|user|stream_status|'
                          r'sync_crash_me|async_crash_me|infer_schema|list_stage|inspect_parquet|result_scan|'
                          r'read_parquet|read_csv|fuse_\w+|clustering_\w+|copy_history|task_history)\s*\(|'
                          r'\bsystem\.|\bsystem_history\.|information_schema', re.I)
SELF_CONTAINED = re.compile(r'\bFROM\s+(\(|(numbers|numbers_mt|generate_series|range|unnest|flatten|json_each|'
                            r'json_array_elements|regexp_split_to_table)\s*\()', re.I)
NOT_SLOTS = {'numbers', 'numbers_mt', 'numbers_local'}


# storage outside the probe's database (a table or stage at 'fs:///tmp/...', 's3://...'),
# and objects of the whole tenant, shared by every concurrent probe
EXTERNAL = re.compile(r"'[a-z][a-z0-9+.-]*://|\b(CONNECTION|LOCATION)\s*=|"
                      r"^\s*(CREATE|DROP|ALTER)\s+(OR\s+REPLACE\s+)?(STAGE|CONNECTION|FILE\s+FORMAT|SEQUENCE|TASK|"
                      r"STREAM|PIPE|NETWORK\s+POLICY|MASKING\s+POLICY|ROW\s+ACCESS\s+POLICY|TAG|WORKLOAD|"
                      r"NOTIFICATION|WAREHOUSE|CATALOG|DICTIONARY)\b", re.I)


def stmt_records(path):
    """stmt.slt_file_records, with every statement that names storage outside the
    probe's database or a tenant-wide object marked as expected to fail, so it is
    neither replayed nor probed: a probe must see only its own database."""
    from .stmt import slt_file_records
    return [(sql, True if err != 'reset' and sql and EXTERNAL.search(sql) else err)
            for sql, err in slt_file_records(path)]


def _outside_strings(sql):
    return re.sub(r"'(?:[^']|'')*'", "''", sql)


def _plain(sql):
    """No session variable ($k), dollar-quoted body or stage (@s) outside string
    literals ('$.a' is a JSON path, '{"a":1}' a JSON object), and no text the prober
    would substitute ({v}, {t})."""
    out = _outside_strings(sql)
    return '$' not in out and '@' not in out and not re.search(r'\{(v|t\d?)\}', sql)


def _setup_ok(sql):
    return bool(SETUP_HEAD.match(sql)) and not SETUP_BAD.search(sql) and not EXTERNAL.search(sql) and _plain(sql)


def _self_contained(sql):
    froms = re.findall(r'\bFROM\b', sql, re.I)
    return not froms or len(SELF_CONTAINED.findall(sql)) >= len(froms)


def _is_set(sql):
    return bool(re.match(r'\s*SET\b', sql, re.I))


def harvest_candidates(testdir, per_key=6, limit=5000):
    """(source, site, setup, self_contained) for every function-argument literal of a
    query. setup: the file's earlier statements on the tables the query names and its
    latest session settings (stmt.slice_setup); for a self-contained query only the
    settings."""
    from .stmt import slice_setup
    dd, out = Deduper(per_key), []
    for path in test_files(testdir):
        src = _source(path, testdir)
        state = []
        for kind, head, sql in slt_records(path):
            if kind == 'reset':
                state = []
                continue
            if kind == 'statement':
                if head.startswith('ok') and _setup_ok(sql):
                    state.append(sql)
                continue
            if not re.match(r'\s*(SELECT|WITH|VALUES)\b', sql, re.I) or HARVEST_SKIP.search(sql) or \
                    EXTERNAL.search(sql) or not _plain(sql):
                continue
            for site in sites(sql):
                if DENY.match(site.fn) or site.fn.lower() in NOT_SLOTS:
                    continue
                if not dd.take(site):
                    continue
                setup = slice_setup(state, [site.template])
                if setup is None:
                    setup = state[-40:]
                selfc = _self_contained(sql)
                if selfc:
                    setup = [x for x in setup if _is_set(x)]
                out.append((src, site, setup, selfc))
                if len(out) >= limit:
                    return out
    return out


def _repair_setup(eng, setup, uid, tries=6):
    """The setup statements that run, in a database of the slot's own: a failing one
    is dropped and the rest replayed (the test may have expected it to fail, or it
    needs a stage, a file or a table this harness does not build). None if the setup
    still fails after `tries` repairs."""
    name = 'wh%s_t' % uid
    prefix = ['DROP DATABASE IF EXISTS %s' % name, 'CREATE DATABASE %s' % name, 'USE %s' % name]
    st = list(setup)
    try:
        for _ in range(tries + 1):
            o = eng.run(prefix + st, fresh=True)
            if o.ok:
                return st
            k = o.failed_at - len(prefix)
            if not 0 <= k < len(st):
                return None
            del st[k]
        return None
    finally:
        eng.run(['DROP DATABASE IF EXISTS %s' % name], fresh=True)


def harvest_slots(eng, testdir, workers=16, per_key=6, limit=5000):
    cands = harvest_candidates(testdir, per_key, limit)

    def one(item):
        n, (src, site, setup, selfc) = item
        k = site.value
        meta = {'kind': site.kind, 'oracles': ['wrap', 'monotonic']}
        plain = Slot('databend', 'function', site.fn, site.template, small=(k, k + 1, k + 2), pos=site.argpos,
                     source='harvest:' + src, meta=meta)
        if selfc and not setup:
            return [plain]
        st = _repair_setup(eng, setup, n)
        if st is None or (selfc and not st):
            return [plain] if selfc else []
        sess = tuple(x for x in st if _is_set(x))       # the test's session settings, per probe
        meta = dict(meta, fresh=True)
        if selfc:
            return [Slot('databend', 'function', site.fn, site.template, setup=sess, small=(k, k + 1, k + 2),
                         pos=site.argpos, source='harvest:' + src, meta=meta)]
        # the tables are built once per slot; every probe reads them from a fresh session
        fixture = ('DROP DATABASE IF EXISTS {t}', 'CREATE DATABASE {t}', 'USE {t}') + tuple(st)
        meta['cleanup'] = ['DROP DATABASE IF EXISTS {t}']
        return [Slot('databend', 'function', site.fn, site.template, setup=('USE {t}',) + sess, fixture=fixture,
                     small=(k, k + 1, k + 2), pos=site.argpos, source='harvest:' + src, meta=meta)]
    return parallel_map(one, list(enumerate(cands)), workers), len(cands)


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    slots = []
    if 'catalog' in sources:
        sigs, nall = catalog(eng)
        fs = function_slots(eng, sigs, workers)
        log('databend catalog: %d functions in system.functions, %d probed; live integer positions: %d' %
            (nall, len(sigs), len(fs)))
        ss = setting_slots(eng)
        log('  setting slots: %d' % len(ss))
        slots += fs + ss
    if 'context' in sources:
        cs = accumulator_slots() + decimal_width_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        cs += _wide('databend')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and testdir:
        hs, nc = harvest_slots(eng, testdir, min(workers, 16))
        log('  harvested slots from %s: %d (of %d literals; the rest had a setup that does not run)' %
            (testdir, len(hs), nc))
        slots += hs
    if 'stmt' in sources and testdir:
        from . import stmt
        files = [(_source(p, testdir), stmt_records(p)) for p in test_files(testdir)]
        # the MySQL family's isolation: Databend has CREATE/DROP DATABASE and USE, and a
        # transaction it discards when the session closes
        slots += stmt.build(eng, 'databend', files, 'mysql', min(workers, 16), log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)
