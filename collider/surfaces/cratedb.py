"""CrateDB slots, modelled on the PostgreSQL and CockroachDB builders and on the DataFusion, Databend and MonetDB
builders.

Catalog   pg_catalog.pg_proc, which CrateDB fills from its function registry: every scalar function,
          aggregate, window function, table function and operator implementation, with typed parameters. As
          in the PostgreSQL and CockroachDB builders, a parameter is probed if its declared type is an integer
          type (int2, int4, int8); the other parameters are filled by type (FILL), and the slot is kept if the
          answers at 1, 2 and 3 are not all alike (the package's liveness test) and the answer repeats. No cast is
          written around the probed value. Functions are called by their quoted name (add, case and if are
          keywords). DENY lists what is never called. Settings: the session settings of SHOW ALL whose value is an
          integer, set and read back.
Fixtures  the five generic kinds of the package's builders, in CrateDB's DDL: exact sum and average of a column,
          the width of a decimal literal, casts, temporal casts, a constant compared with a typed column along
          routes (an indexed column, the same column without an index, the column widened; an exact reference).
Suite     cratedb_suite.py turns the files into statements. Function-argument literals of queries: the package's
          harvest.sites. Every literal of every statement: the package's stmt.build, with the isolation entry of
          the engines whose adapter gives every program a fresh database (stmt.ISO['duckdb'], no statement
          added), since the CrateDB adapter runs every program in a schema of its own.
"""
import json
import re
from decimal import Decimal
from itertools import islice, product

from .. import values as V
from ..core import Slot
from .common import live, parallel_map
from .harvest import Deduper, sites
from .mysql import _expect_narrow

from . import cratedb_suite as reader

ENGINE = 'cratedb'

# ------------------------------------------------------------------ catalog ---
# never called: sleep, random and time-dependent functions, and what differs from session to session
DENY = re.compile(r'^(pg_sleep|random|gen_random_text_uuid|now|current_timestamp|current_time|current_date|'
                  r'curdate|age|pg_postmaster_start_time|pg_backend_pid)$', re.I)
INT_TYPES = {'int2', 'int4', 'int8'}
# fillers by the parameter's type in pg_proc; later entries are alternatives for a call the first leaves dead
FILL = {
    'varchar': ["'abcdefghij'", "'a.b.c.d'", "'.'"], 'text': ["'abcdefghij'", "'a.b.c.d'"],
    'bpchar': ["'abcdefghij'"], 'name': ["'abcdefghij'"], 'char': ["'a'"],
    'int2': ['3'], 'int4': ['3'], 'int8': ['3'], 'oid': ['3'], 'numeric': ['1.5::numeric', '12345.678::numeric'],
    'float8': ['1.5', '12345.678'], 'float4': ['1.5::real', '12345.678::real'], 'bool': ['true'],
    'date': ["'2000-01-01'::date"], 'timestamp': ["'2000-01-01 12:34:56'::timestamp"],
    'timestamptz': ["'2000-01-01 12:34:56+00'::timestamptz"], 'timetz': ["'12:34:56+00'::timetz"],
    'interval': ["'1 day'::interval", "'90 seconds'::interval"], 'json': ['{"a" = 10, "b" = 20, "c" = 30}'],
    'point': ['[1.0, 2.0]::geo_point'], 'bit': ["B'10101'"], 'uuid': ["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid"],
    '_float4': ['[1.5, 2.5, 3.5]::float_vector(3)'], 'record': ['(SELECT 1)'], 'unknown': ['null'],
    'regproc': ["'abs'::regproc"], 'regclass': ["'pg_catalog.pg_class'::regclass"],
    'anyarray': ['[10, 20, 30]', "['a', 'b', 'c']", '[[10, 20], [30, 40]]'],
    'any': ["'abcdefghij'", '3', '1.5', '[10, 20, 30]'],
}
ROWS = 'generate_series(1, 6) AS g (i)'
# the value while its text is short, its length and digest computed by the server (so a long value is never
# sent); the value's own type stays on column 0
WRAP_TEXT = ("SELECT CASE WHEN length(t) <= 256 THEN x END, length(t), md5(t) FROM "
             "(SELECT x, CAST(x AS TEXT) AS t FROM (SELECT %CALL% AS x%FROM%) s) s2")
# a value CrateDB does not cast to text (an array, an interval, a geo point, a bit string)
WRAP_RAW = "SELECT %CALL% AS x%FROM%"
WRAP_WINDOW = "SELECT %CALL% OVER (ORDER BY i) AS x FROM " + ROWS + " ORDER BY i"
# a table function: its first 1,000 rows (it may have several columns), measured by their number
WRAP_SRF = "SELECT * FROM %CALL% LIMIT 1000"
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]


def catalog_functions(eng):
    """[(schema, name, kind, [type names])] for every listed signature that can be called and filled, and the
    counts of the listing."""
    o = eng.run(["SELECT p.proname, p.prokind, p.pronargs, p.proargtypes, n.nspname FROM pg_catalog.pg_proc p "
                 "LEFT JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace ORDER BY 1, 3, 4"])
    t = eng.run(['SELECT oid, typname FROM pg_catalog.pg_type'])
    names = {r[0]: r[1].strip("'") for r in t.rows}
    out, n = [], {'signatures': len(o.rows), 'names': len({r[0] for r in o.rows}), 'with_integer': 0,
                  'denied': 0, 'unfillable': 0}
    seen = set()
    for name, kind, nargs, argtypes, ns in o.rows:
        name, kind, ns = name.strip("'"), kind.strip("'"), ns.strip("'")
        types = [names.get(str(x), str(x)) for x in json.loads(argtypes.strip("'"))]
        if not any(x in INT_TYPES for x in types):
            continue
        n['with_integer'] += 1
        if DENY.match(name):
            n['denied'] += 1
            continue
        if any(x not in FILL for x in types):
            n['unfillable'] += 1
            continue
        # overloads that differ only in an integer type give the same call: no cast is written
        key = (ns, name, kind, tuple('int' if x in INT_TYPES else x for x in types))
        if key not in seen:
            seen.add(key)
            out.append((ns if ns == 'information_schema' else '', name, kind, types))
    n['calls'] = len(out)
    return out, n


def _call_name(schema, name):
    q = '"%s"' % name.replace('"', '""')
    return '%s.%s' % (schema, q) if schema else q


def _three(eng, q):
    obs = []
    for b in (1, 2, 3):
        obs.append(eng.run([q.replace('{v}', str(b))]))
        if not obs[-1].ok:
            break
    return obs


def _answers(obs):
    return len(obs) == 3 and all(o.ok for o in obs)


def _form(eng, call, kind):
    """(query, measures, table function?, answers at 1, 2, 3) under the first wrapper that answers; a call that
    gives other than one row at a base value is a table function."""
    if kind == 'w':
        q = WRAP_WINDOW.replace('%CALL%', call)
        obs = _three(eng, q)
        return (q, [('num', 0, 'num')], False, obs) if _answers(obs) else None
    frm = ' FROM ' + ROWS if kind == 'a' else ''
    raw = WRAP_RAW.replace('%CALL%', call).replace('%FROM%', frm)
    obs = _three(eng, raw)
    if not _answers(obs):
        return None
    if kind == 'f' and any(len(o.rows) != 1 for o in obs):
        q = WRAP_SRF.replace('%CALL%', call)
        obs = _three(eng, q)
        return (q, [('rows', 0, 'rows')], True, obs) if _answers(obs) else None
    text = WRAP_TEXT.replace('%CALL%', call).replace('%FROM%', frm)
    tobs = _three(eng, text)
    if _answers(tobs):
        return text, FN_MEASURES, False, tobs
    return raw, None, False, obs


def function_slots(eng, fns, workers=16):
    def one(item):
        schema, name, kind, types = item
        res = []
        for pos, t in enumerate(types):
            if t not in INT_TYPES:
                continue
            others = []
            for i, x in enumerate(types):
                if i != pos:
                    # an aggregate or a window function may take the rows' column as its first argument
                    others.append((['i'] if kind in ('a', 'w') and i == 0 else []) + FILL[x])
            for combo in islice(product(*others), 12):
                args = list(combo)
                args.insert(pos, '{v}')
                call = '%s(%s)' % (_call_name(schema, name), ', '.join(args))
                form = _form(eng, call, kind)
                if form is None:
                    continue
                q, measures, srf, obs = form
                if live(obs) and eng.run([q.replace('{v}', '1')]).key() == obs[0].key():
                    meta = {'call': call, 'argtype': t, 'size_like': not srf, 'oracles': ['wrap', 'monotonic'],
                            'fn_kind': {'f': 'table' if srf else 'scalar', 'a': 'aggregate', 'w': 'window'}[kind]}
                    if measures:
                        meta['measures'] = measures
                    res.append(Slot(ENGINE, 'function', name, q, small=(1, 2, 3), pos=pos, meta=meta))
                    break
        return res
    slots = parallel_map(one, fns, workers)
    seen, out = set(), []
    for s in slots:
        if s.query not in seen:
            seen.add(s.query)
            out.append(s)
    return out


def setting_slots(eng):
    o = eng.run(['SHOW ALL'])
    out = []
    for row in o.rows:
        n, v = row[0].strip("'"), (row[1] or '').strip("'")
        if not re.fullmatch(r'-?\d+', v):
            continue
        out.append(Slot(ENGINE, 'setting', n, 'SHOW %s' % n, setup=('SET %s = {v}' % n,), small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# ----------------------------------------------------------------- fixtures ---
def accumulator_slots():
    out = []
    for typ, p, s in (('NUMERIC(38,0)', 38, 0), ('NUMERIC(18,0)', 18, 0), ('NUMERIC(38,10)', 38, 10),
                      ('BIGINT', 19, 0), ('INTEGER', 10, 0)):
        if typ == 'BIGINT':
            xs = [2**62, 2**63 - 1]
        elif typ == 'INTEGER':
            xs = [2**30, 2**31 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]
        for agg in ('SUM', 'AVG'):
            def prog(v, typ=typ, agg=agg):
                x, k = v.split('|')
                return ['CREATE TABLE {t}(id INT PRIMARY KEY, c %s)' % typ,
                        'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                        'SELECT %s(c) FROM {t}' % agg]

            def expect(v, agg=agg):
                x, k = v.split('|')
                return str(Decimal(x) * int(k)) if agg == 'SUM' else str(Decimal(x))
            out.append(Slot(ENGINE, 'accumulator', '%s %s' % (agg, typ), '', vtype='raw',
                            source='context:accumulator',
                            meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, a NUMERIC(38,6), b NUMERIC(38,6))',
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30, 31, 32, 33, 40)]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot(ENGINE, 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths']})]


def cast_slots():
    """The float pool cast to every numeric type of CrateDB."""
    return [Slot(ENGINE, 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in ('BYTE', 'SMALLINT', 'INTEGER', 'BIGINT', 'REAL', 'DOUBLE PRECISION', 'NUMERIC(38,4)')]


def temporal_cast_slots():
    """CrateDB's timestamps keep milliseconds and take no precision parameter, and it has one time type, so
    the two-step casts are: TIMESTAMP directly against TIMESTAMP through TIMESTAMP WITH TIME ZONE, and DATE
    directly against DATE through TIMESTAMP (as in the Databend builder)."""
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    out = []
    for t, via in (('TIMESTAMP', 'TIMESTAMP WITH TIME ZONE'), ('DATE', 'TIMESTAMP')):
        out.append(Slot(ENGINE, 'temporal-cast', t, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS %s)' % t),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS %s) AS %s)' % (via, t))},
                              'pool': pool, 'oracles': ['paths']}))
    return out


NARROW_TYPES = [
    # column type, row literals, constants, widened type, the exact reference's type
    ('INTEGER', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'NUMERIC(38,15)', 'INT'),
    ('BIGINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'NUMERIC(38,15)', 'BIGINT'),
    ('SMALLINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'NUMERIC(38,15)', 'INT'),
    ('NUMERIC(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'NUMERIC(38,15)', 'DECIMAL(10,1)'),
    # the wider constant is written typed, as for PostgreSQL's dialect in the CockroachDB builder
    ('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
     ["'2020-01-02 12:00:00'::TIMESTAMP", "'2020-01-02 00:00:00.5'::TIMESTAMP",
      "'2020-01-02 23:59:59.999999'::TIMESTAMP"], 'TIMESTAMP', 'DATE'),
]
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def narrowing_slots():
    """Routes: the column with its default index; the same rows in a column declared INDEX OFF, which CrateDB
    can only scan; the indexed column cast to a wider type. CrateDB has no index hints and no SQL-level
    PREPARE, so there is no prepared route. A DATE is sent as milliseconds; its MIN and MAX are printed with
    date_format, so that the exact reference's text is the row's own literal."""
    out = []
    for typ, rows, cons, wide, ref_typ in NARROW_TYPES:
        values = ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows))
        indexed = ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s)' % typ, 'INSERT INTO {t}(id, c) VALUES ' + values)
        unindexed = ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s INDEX OFF)' % typ,
                     'INSERT INTO {t}(id, c) VALUES ' + values)
        for op in OPS:
            for o in OUTS:
                sel = o if typ != 'DATE' or o == 'count(*)' else "date_format('%%Y-%%m-%%d', %s)" % o
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                paths = {
                    'index': (indexed, 'SELECT %s FROM {t} WHERE %s' % (sel, pred('c'))),
                    'scan': (unindexed, 'SELECT %s FROM {t} WHERE %s' % (sel, pred('c'))),
                    'widened': (indexed, 'SELECT %s FROM {t} WHERE %s' % (sel, pred('CAST(c AS %s)' % wide))),
                }
                out.append(Slot(ENGINE, 'narrowing', typ, '', vtype='raw', source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(rt, rows, op, o, v.split('::')[0])),
                                      'oracles': ['paths']}))
    return out


# -------------------------------------------------------------------- suite ---
# volatile, or reading the session or the system; and statements the prober's own markers would change
HARVEST_SKIP = re.compile(r'\b(random|now|gen_random_text_uuid|pg_sleep|age|pg_backend_pid|'
                          r'pg_postmaster_start_time|curdate)\s*\(|\bcurrent_\w+\b|\bsession_user\b|'
                          r'\b(sys|information_schema|pg_catalog)\s*\.', re.I)
SETUP_HEAD = re.compile(r'\s*(INSERT|UPDATE|DELETE|(CREATE|DROP|ALTER)\s+(OR\s+REPLACE\s+)?(TABLE|VIEW)\b|SET\s+\w)',
                        re.I)
SELF_CONTAINED = re.compile(r'\bFROM\s+(\(|(generate_series|unnest|generate_subscripts|regexp_matches|empty_row|'
                            r'_pg_expandarray|pg_get_keywords)\s*\()', re.I)


def _plain(sql):
    return not re.search(r'\{(v|t\d?)\}', sql) and len(sql) < 2000


def _self_contained(sql):
    froms = re.findall(r'\bFROM\b', re.sub(r"'(?:[^']|'')*'", "''", sql), re.I)
    return not froms or len(SELF_CONTAINED.findall(sql)) >= len(froms)


def harvest_candidates(files, per_key=6, limit=5000):
    """(source, site, setup, self-contained?) for every integer that is a whole argument of a function call, or
    a run of digits in a string argument, in a query of the suite (the package's harvest.sites and Deduper). setup:
    the file's earlier statements on the tables the query names (the package's stmt.slice_setup)."""
    from .stmt import slice_setup
    dd, out = Deduper(per_key), []
    for src, recs in files:
        state = []
        for sql, err in recs:
            if err == 'reset':
                state = []
                continue
            if err or not _plain(sql):
                continue
            if not re.match(r'\s*\(?\s*(SELECT|WITH|VALUES)\b', sql, re.I):
                if SETUP_HEAD.match(sql):
                    state.append(sql)
                continue
            if HARVEST_SKIP.search(sql):
                continue
            for site in sites(sql):
                if DENY.match(site.fn) or not dd.take(site):
                    continue
                selfc = _self_contained(sql)
                setup = [] if selfc else slice_setup(state, [site.template])
                if setup is None:
                    setup = state[-40:]
                out.append((src, site, setup, selfc))
                if len(out) >= limit:
                    return out
    return out


def _repair_setup(eng, setup, tries=6):
    """The setup statements that run: a failing one is dropped and the rest replayed (the test expected it to
    fail, or it needs something a probe may not build). None if it still fails after `tries` repairs."""
    st = list(setup)
    for _ in range(tries + 1):
        o = eng.run(st + ['SELECT 1'])
        if o.ok:
            return st
        if not 0 <= o.failed_at < len(st):
            return None
        del st[o.failed_at]
    return None


def harvest_slots(eng, files, workers=16):
    cands = harvest_candidates(files)

    def one(item):
        src, site, setup, selfc = item
        k = site.value
        fixture = ()
        if not selfc:
            st = _repair_setup(eng, setup)
            if st is None:
                return []
            fixture = tuple(st)
        return [Slot(ENGINE, 'function', site.fn, site.template, fixture=fixture, small=(k, k + 1, k + 2),
                     pos=site.argpos, source='harvest:' + src, meta={'kind': site.kind,
                                                                     'oracles': ['wrap', 'monotonic']})]
    return parallel_map(one, cands, workers), len(cands)


def build(eng, repo=None, sources=('catalog', 'context', 'harvest', 'stmt'), workers=16, log=print, info=None):
    info = info if info is not None else {}
    slots = []
    if 'catalog' in sources:
        fns, n = catalog_functions(eng)
        fs = function_slots(eng, fns, workers)
        n['live_slots'] = len(fs)
        info['catalog'] = n
        log('cratedb catalog: %(signatures)d signatures of %(names)d names in pg_proc; %(with_integer)d with an '
            'integer parameter (%(denied)d denied, %(unfillable)d not fillable), %(calls)d calls; '
            'live integer positions: %(live_slots)d' % n)
        ss = setting_slots(eng)
        info['settings'] = [s.obj for s in ss]
        log('  setting slots: %d (%s)' % (len(ss), ', '.join(s.obj for s in ss)))
        slots += fs + ss
    if 'context' in sources:
        cs = accumulator_slots() + decimal_width_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        log('  fixture slots: %d' % len(cs))
        slots += cs
    files = []
    if repo and ('harvest' in sources or 'stmt' in sources):
        files, n = reader.suite(repo)
        info['suite'] = n
        log('  suite: %(files)d files (%(rst)d documents, %(java)d Java test sources, %(slt)d sqllogictest), '
            '%(statements)d statements, %(expected_to_fail)d of them expected to fail or with parameters' % n)
    if 'harvest' in sources and files:
        hs, nc = harvest_slots(eng, files, workers)
        info['harvest'] = {'literals': nc, 'slots': len(hs)}
        log('  harvested slots: %d (of %d literals; the rest had a setup that does not run)' % (len(hs), nc))
        slots += hs
    if 'stmt' in sources and files:
        from . import stmt
        ss = stmt.build(eng, ENGINE, files, 'duckdb', workers, log=log)
        info['stmt'] = {'slots': len(ss)}
        slots += ss
    return slots
