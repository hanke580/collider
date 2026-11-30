"""CockroachDB surfaces. The engine speaks the PostgreSQL protocol, so the Postgres adapter runs
it (every program in a transaction that is rolled back).

Catalog: crdb_internal.builtin_functions (typed signatures, so integer
positions are known; volatile functions excluded through pg_proc), integer
session variables (SHOW ALL). Harvest: pkg/sql/logictest/testdata/logic_test
(sqllogictest), with the earlier statements of the file replayed as setup.
Contexts: the generic accumulator, decimal literal width, cast, temporal cast
and constant narrowing fixtures (index vs primary scan through index hints)."""
import os
import re
from decimal import Decimal
from itertools import islice, product

from .. import values as V
from ..core import Slot
from .common import parallel_map, live
from .harvest import sites, slt_records, Deduper
from .mysql import _expect_narrow

WRAP = ("SELECT CASE WHEN length(x::text) <= 256 THEN x::text END, length(x::text), "
        "md5(x::text), pg_typeof(x)::text FROM (SELECT %CALL% AS x) s")
WRAP_SRF = ("SELECT count(*), md5(string_agg(x::text, ',')) FROM "
            "(SELECT x FROM %CALL% AS x LIMIT 1000) s")
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
FILL = {
    'string': ["'abcdefghij'", "'a.b.c.d'"], 'bytes': ["'\\x0102030405'::BYTES"], 'float': ['1.5'],
    'decimal': ['1.5'], 'bool': ['true'], 'date': ["'2000-01-01'::DATE"],
    'timestamp': ["'2000-01-01 12:34:56'::TIMESTAMP"], 'timestamptz': ["'2000-01-01 12:34:56+00'::TIMESTAMPTZ"],
    'interval': ["'1 day'::INTERVAL"], 'jsonb': ["'[10,20,30]'::JSONB"], 'int[]': ['ARRAY[10,20,30]'],
    'string[]': ["ARRAY['a','b','c']"], 'float[]': ['ARRAY[1.5,2.5,3.5]'], 'decimal[]': ['ARRAY[1.5,2.5]'],
    'time': ["'12:34:56'::TIME"], 'timetz': ["'12:34:56+00'::TIMETZ"],
    'uuid': ["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID"], 'inet': ["'192.168.1.5/24'::INET"],
    'varbit': ["B'10101'"], 'geometry': ["'LINESTRING(0 0, 2 2, 4 4)'::GEOMETRY", "'POINT(1 2)'::GEOMETRY"],
    'geography': ["'POINT(1 2)'::GEOGRAPHY"], 'int': ['3'], 'oid': ['3'], 'tsvector': ["'a b c'::TSVECTOR"],
    'tsquery': ["'a & b'::TSQUERY"], 'box2d': ["'BOX(0 0, 1 1)'::BOX2D"],
}
DENY = re.compile(r'^(pg_sleep|crdb_internal\.|random|unique_rowid|unordered_unique_rowid|gen_random|uuid_generate|'
                  r'now|statement_timestamp|transaction_timestamp|clock_timestamp|current_|localtime|'
                  r'cluster_logical_timestamp|setval|nextval|currval|lastval|pg_advisory|pg_try_advisory|'
                  r'pg_cancel|pg_terminate|has_|pg_has|pg_get_|pg_table|pg_function|pg_collation|pg_column|'
                  r'pg_sequence|pg_backend|session_user|obj_description|col_description|shobj_description|'
                  r'inet_client|inet_server|version|workload_index|to_regclass|to_regproc|to_regtype|'
                  r'to_regrole|to_regnamespace|to_regprocedure|crdb_|information_schema\.|getdatabaseencoding|'
                  r'pg_client_encoding|row_to_json|jsonb_populate|json_populate|st_estimatedextent|'
                  r'experimental_|fingerprint|workload_)')


def _parse_sig(sig):
    m = re.match(r'^\((.*)\)\s*->\s*(.*)$', sig.strip())
    if not m:
        return None, None
    args = [a.strip() for a in m.group(1).split(',') if a.strip()]
    types = []
    for a in args:
        if '...' in a or ':' not in a:
            return None, None
        types.append(a.split(':', 1)[1].strip())
    return types, m.group(2).strip()


def catalog_functions(eng):
    q = ("SELECT b.function, b.signature, coalesce(p.provolatile, 'v'), coalesce(p.proretset, false) "
         "FROM crdb_internal.builtin_functions b LEFT JOIN pg_proc p ON p.oid = b.oid "
         "WHERE b.category NOT IN ('System info', 'System repair', 'Multi-tenancy', 'Trigrams') "
         "ORDER BY 1, 2")
    o = eng.run(['SET LOCAL allow_unsafe_internals = true', q])
    if not o.ok:
        o = eng.run([q])                 # versions before allow_unsafe_internals (v26)
    out = []
    for name, sig, vol, srf in o.rows:
        name, sig = name.strip("'"), sig.strip("'")
        if vol.strip("'") == 'v' or DENY.match(name):
            continue
        types, ret = _parse_sig(sig)
        if not types or not 1 <= len(types) <= 4 or 'int' not in types:
            continue
        if any(t not in FILL for t in types):
            continue
        out.append((name, srf.strip("'") in ('t', 'true', 'True'), types))
    return out, len(o.rows)


def function_slots(eng, fns, workers=32):
    def one(item):
        name, srf, types = item
        res = []
        for pos, t in enumerate(types):
            if t != 'int':
                continue
            others = [FILL[x] for i, x in enumerate(types) if i != pos]
            for combo in islice(product(*others), 12):
                args = list(combo)
                args.insert(pos, '{v}')
                call = '%s(%s)' % (name, ', '.join(args))
                q = (WRAP_SRF if srf else WRAP).replace('%CALL%', call)
                obs = []
                for b in (1, 2, 3):
                    obs.append(eng.run([q.replace('{v}', str(b))]))
                    if not obs[-1].ok:
                        break
                if len(obs) == 3 and live(obs):
                    res.append(Slot('cockroach', 'function', name, q, small=(1, 2, 3), pos=pos,
                                    meta={'call': call, 'argtype': t, 'size_like': not srf,
                                          'kind_col': None if srf else 3,
                                          'measures': FN_MEASURES if not srf else [('num', 0, 'num')],
                                          'oracles': ['wrap', 'monotonic']}))
                    break
        return res
    return parallel_map(one, fns, workers)


SETTING_DENY = {'statement_timeout', 'lock_timeout', 'idle_in_transaction_session_timeout',
                'idle_in_session_timeout', 'idle_session_timeout', 'transaction_timeout',
                'allow_unsafe_internals'}


def setting_slots(eng):
    o = eng.run(['SHOW ALL'])
    out = []
    for row in o.rows:
        n, v = row[0].strip("'"), (row[1] or '').strip("'")
        if n in SETTING_DENY or not re.fullmatch(r'-?\d+', v):
            continue
        out.append(Slot('cockroach', 'setting', n, 'SHOW %s' % n, setup=('SET LOCAL %s = {v}' % n,),
                        small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# --------------------------------------------------------------- contexts ---
def accumulator_slots():
    out = []
    for typ, p, s in (('DECIMAL(38,0)', 38, 0), ('DECIMAL(18,0)', 18, 0), ('DECIMAL(38,10)', 38, 10),
                      ('INT8', 19, 0), ('INT4', 10, 0), ('FLOAT8', 0, 0)):
        if typ == 'INT8':
            xs = [2**62, 2**63 - 1]
        elif typ == 'INT4':
            xs = [2**30, 2**31 - 1]
        elif typ == 'FLOAT8':
            continue
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, typ=typ):
            x, k = v.split('|')
            return ['CREATE TABLE {t}(id INT PRIMARY KEY, c %s)' % typ,
                    'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                    'SELECT SUM(c) FROM {t}']

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot('cockroach', 'accumulator', 'SUM ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, a DECIMAL(38,6), b DECIMAL(38,6))',
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30, 31, 32, 33, 40)]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot('cockroach', 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths']})]


def cast_slots():
    return [Slot('cockroach', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in ('FLOAT4', 'FLOAT8', 'DECIMAL(38,4)', 'INT8')]


def temporal_cast_slots():
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    tpool = ["'12:00:00%s'" % f for f in V.FRACTIONS] + ["'23:59:59.9999999'"]
    out = []
    for k in (0, 3):
        out.append(Slot('cockroach', 'temporal-cast', 'TIMESTAMP(%d)' % k, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS TIMESTAMP(%d))' % k),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS TIMESTAMP(6)) AS TIMESTAMP(%d))' % k)},
                              'pool': pool, 'oracles': ['paths']}))
        out.append(Slot('cockroach', 'temporal-cast', 'TIME(%d)' % k, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS TIME(%d))' % k),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS TIME(6)) AS TIME(%d))' % k)},
                              'pool': tpool, 'oracles': ['paths']}))
    return out


NARROW_TYPES = [
    ('INT4', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(40,15)', 'INT'),
    ('INT8', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(40,15)', 'BIGINT'),
    ('INT2', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(40,15)', 'INT'),
    ('DECIMAL(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'DECIMAL(40,15)', 'DECIMAL(10,1)'),
    # a string literal takes the column's type (PostgreSQL semantics), so the
    # wider constant is written typed
    ('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
     ["'2020-01-02 12:00:00'::TIMESTAMP(6)", "'2020-01-02 00:00:00.5'::TIMESTAMP(6)",
      "'2020-01-02 23:59:59.999999'::TIMESTAMP(6)"], 'TIMESTAMP(6)', 'DATE'),
]
for n in (0, 3):
    # rows without a zero fraction: CockroachDB prints TIMESTAMP(3) '...03.000' as '...03'
    NARROW_TYPES.append(('TIMESTAMP(%d)' % n, ["'2020-01-01 00:00:0%d'" % k for k in range(4)],
                         ["'2020-01-01 00:00:01.%s'::TIMESTAMP(6)" % f
                          for f in ('4', '5', '49', '51', '45', '55', '4999', '5001', '0004', '0005')],
                         'TIMESTAMP(6)', 'DATETIME(%d)' % n))
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def narrowing_slots():
    out = []
    for typ, rows, cons, wide, ref_typ in NARROW_TYPES:
        ptype = 'TIMESTAMP(6)' if typ.startswith(('DATE', 'TIMESTAMP')) else 'DECIMAL'
        fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s, INDEX ic (c))' % typ,
                   'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)))
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                ppred = ('c BETWEEN $1 AND %s' % rows[-1]) if op == 'BETWEEN' else 'c %s $1' % op
                paths = {
                    'scan': ((), 'SELECT %s FROM {t}@primary WHERE %s' % (o, pred('c'))),
                    'index': ((), 'SELECT %s FROM {t}@ic WHERE %s' % (o, pred('c'))),
                    'widened': ((), 'SELECT %s FROM {t}@primary WHERE %s' % (o, pred('CAST(c AS %s)' % wide))),
                    # the parameter keeps the constant's own type, as MySQL's SET @k = ...
                    # does; an untyped $1 would take the column's type by design
                    'prepared': (('DEALLOCATE ALL',
                                  'PREPARE wbt_s (%s) AS SELECT %s FROM {t} WHERE %s' % (ptype, o, ppred)),
                                 'EXECUTE wbt_s({v})'),
                }
                out.append(Slot('cockroach', 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(rt, rows, op, o, v.split('::')[0])),
                                      'oracles': ['paths']}))
    return out


# ----------------------------------------------------------------- harvest ---
def harvest_slots(testdir, per_key=6, limit=5000):
    dd, out = Deduper(per_key), []
    files = sorted(os.listdir(testdir))
    for name in files:
        path = os.path.join(testdir, name)
        if not os.path.isfile(path):
            continue
        state = []
        for kind, head, sql in slt_records(path):
            if kind == 'reset':
                state = []
                continue
            if kind == 'statement':
                if head.startswith('ok') and re.match(r'\s*(CREATE|INSERT|UPSERT|UPDATE|DELETE|DROP|ALTER|SET)\b',
                                                      sql, re.I) and not re.search(r'\bCLUSTER\b|\bUSER\b|\bROLE\b|'
                                                                                   r'\bDATABASE\b|\bSCHEMA\b|'
                                                                                   r'\bGRANT\b|\bZONE\b|\bCHANGEFEED\b',
                                                                                   sql, re.I):
                    state.append(sql)
                continue
            if not re.match(r'\s*(SELECT|WITH|VALUES)\b', sql, re.I):
                continue
            if re.search(r'random|now\(\)|current_|unique_rowid|gen_random|crdb_internal|system\.|'
                         r'cluster_logical|pg_sleep|\$\d', sql, re.I):
                continue
            for site in sites(sql):
                if DENY.match(site.fn.lower()):
                    continue
                if not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('cockroach', 'function', site.fn, site.template, fixture=tuple(state[-40:]),
                                small=(k, k + 1, k + 2), pos=site.argpos, source='harvest:logic_test/' + name,
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    slots = []
    if 'catalog' in sources:
        fns, nall = catalog_functions(eng)
        fs = function_slots(eng, fns, workers)
        log('cockroach catalog: %d builtin signatures, %d usable with an integer parameter; live slots: %d' %
            (nall, len(fns), len(fs)))
        ss = setting_slots(eng)
        log('  setting slots: %d' % len(ss))
        slots += fs + ss
    if 'context' in sources:
        cs = accumulator_slots() + decimal_width_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        cs += _wide('cockroach')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and testdir:
        hs = harvest_slots(testdir)
        log('  harvested slots from %s: %d' % (testdir, len(hs)))
        slots += hs
    if 'stmt' in sources and testdir:
        from . import stmt
        files = [('logic_test/' + n, stmt.slt_file_records(os.path.join(testdir, n)))
                 for n in sorted(os.listdir(testdir)) if os.path.isfile(os.path.join(testdir, n))]
        slots += stmt.build(eng, 'cockroach', files, 'cockroach', min(workers, 16), log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)
