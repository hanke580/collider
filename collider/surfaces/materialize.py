"""Materialize surfaces. Materialize speaks the PostgreSQL protocol. The adapter runs a read-only program
in a rolled-back transaction and any other program in autocommit, in a schema of
its own that is dropped afterwards, on a cluster held by the worker thread.

Catalog: mz_catalog.mz_functions joined with mz_types (typed parameters). Kept:
the scalar, aggregate (mz_internal.mz_aggregates) and table functions of
pg_catalog and mz_catalog with 1 to 4 parameters, at least one of an integer
type (int2, int4, int8, uint2, uint4, uint8), the others filled from FILL.
Excluded (DENY): volatile and side-effecting functions (now, mz_now, random,
uuid, gen_random_*, sleep, pg_cancel_backend), anything about the catalog,
sessions, users, roles, clusters, sources, sinks, secrets, connections or
privileges, the mz_internal (introspection) and mz_unsafe schemas, type I/O
functions (*_in, *_out, *_recv, *_send) and aggregate internals
(avg_internal_v1), as for PostgreSQL. A parameter is first probed with the bare
literal, as a user writes it (Materialize types 3 as int4, 2^32 as int8 and
2^63 as numeric, and resolves the overload from that). An overload a bare
literal does not reach (int2 and uint* overloads, or one whose bare call is
another overload's slot) is probed through a cast to its own type, `({v})::uint2`.
The call is wrapped to return its value, text length and pg_typeof; a slot is
kept only if 1, 2 and 3 give at least two different answers (common.live).
Settings: the integer session variables of SHOW ALL that a session can set,
except timeouts and cluster, replica and memory settings; read back with SHOW.

Harvest and statement slots: Materialize's sqllogictest suite (test/sqllogictest
at the build commit of the binary under test). Its own files come first: the top
level and the Materialize-specific subdirectories. The suites ported from other
engines (cockroach/, postgres/; sqlite/ when present) are capped at a quarter of
the harvested slots and of the statement candidates, so they cannot dominate.
Statements a probe cannot isolate or repeat are neither replayed nor probed
(NEUTRAL): explicit public. or materialize. names and search_path (they leave
the probe's schema), clusters, roles, databases, schemas, sources, sinks,
secrets, connections, SUBSCRIBE and COPY, OWNED BY / OWNER TO, ALTER SYSTEM,
and reads of the catalog (mz_* and pg_* relations and functions other than
pg_typeof, pg_column_size, pg_size_pretty and pg_encoding_to_char), whose
answers change with the objects other probes create. A harvested call replays
the statements of its file on the tables it names (stmt.slice_setup), not the
whole file, because every DDL statement is a catalog transaction here.

Contexts: the generic fixtures of the other engines, in Materialize SQL:
accumulators (SUM over every integer type near its top, and over NUMERIC near
its maximum precision of 39), decimal literal width (zero-padded literals with
up to 40 written integer digits), casts of width values to every integer type
(uint2, uint4, uint8 included) and to real and double precision, from a NUMERIC
literal and from a double precision value, temporal casts (TIMESTAMP(p) and
TIMESTAMPTZ(p); Materialize has no TIME(p)), and constant narrowing (a table
with an index on the column vs the same rows without one, the widened column,
a prepared statement whose parameter keeps the constant's type, and the exact
reference)."""
import os
import re
from decimal import Decimal
from itertools import islice, product

from .. import values as V
from ..core import Slot
from .common import parallel_map, live
from .harvest import sites, slt_records, Deduper
from .mysql import _expect_narrow

ENGINE = 'materialize'
WRAP = ("SELECT CASE WHEN length(x::text) <= 256 THEN x::text END, length(x::text), "
        "md5(x::text), pg_typeof(x)::text FROM (SELECT %CALL% AS x) s")
# an aggregate over six rows
WRAP_AGG = ("SELECT CASE WHEN length(x::text) <= 256 THEN x::text END, length(x::text), "
            "md5(x::text), pg_typeof(x)::text FROM (SELECT %CALL% AS x FROM generate_series(1, 6) AS g(i)) s")
# a table function's first 1000 rows, in a fixed order: a dataflow returns rows,
# and feeds string_agg, in no particular order
WRAP_SRF = ("SELECT count(*), md5(string_agg(t, ',' ORDER BY t)) FROM "
            "(SELECT x::text AS t FROM %CALL% AS x ORDER BY 1 LIMIT 1000) s")
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
# integer parameter types, in the order a bare literal resolves to them
INT_TYPES = ('int4', 'int8', 'int2', 'uint4', 'uint8', 'uint2')
FILL = {
    'text': ["'abcdefghij'", "'a.b.c.d'", "'SELECT a, b FROM t WHERE c = 1'"], 'varchar': ["'abcdefghij'"],
    'bpchar': ["'abcdefghij'"], 'char': ["'a'"], 'numeric': ['1.5', '1234.5678'], 'float8': ['1.5'],
    'float4': ['1.5'], 'bool': ['true'], 'date': ["'2000-01-01'::date"], 'time': ["'12:34:56'::time"],
    'timestamp': ["'2000-01-01 12:34:56'::timestamp"], 'timestamptz': ["'2000-01-01 12:34:56+00'::timestamptz"],
    'interval': ["'1 day'::interval"], 'bytea': ["'\\x0102030405'::bytea"], 'jsonb': ["'[10,20,30]'::jsonb"],
    'uuid': ["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid"], 'anyarray': ['ARRAY[10,20,30]'],
    'anycompatiblearray': ['ARRAY[10,20,30]'], '_int4': ['ARRAY[1,2,3]'], '_text': ["ARRAY['a','b','c']"],
    'list': ['LIST[10,20,30]'], 'anycompatiblelist': ['LIST[10,20,30]'],
    'anyelement': ['20', "'abcdefghij'", '3'], 'anycompatible': ['20', "'abcdefghij'", '3'],
    'anynonarray': ['20', "'abcdefghij'"], 'any': ['20', "'abcdefghij'", '3'],
}
DENY = re.compile(r'^(now|mz_|random|uuid|gen_random|.*sleep|pg_(?!encoding_to_char$)|current_|session_user|'
                  r'user$|has_|col_description|obj_description|shobj_description|format_type|to_reg|version|'
                  r'.*_(in|out|recv|send)$|.*_internal(_v\d+)?$|.*(cluster|replica|source|sink|secret|'
                  r'connection|role|privilege|aclitem|aclexplode|owner|database|schema|catalog).*)', re.I)


def _true(x):
    return (x or '').strip("'").lower() in ('t', 'true')


# ----------------------------------------------------------------- catalog ---
def catalog_functions(eng):
    q = ("SELECT f.name, f.returns_set, f.oid IN (SELECT oid FROM mz_internal.mz_aggregates), "
         "array_to_string(ARRAY(SELECT t.name FROM unnest(f.argument_type_ids) WITH ORDINALITY a(id, n) "
         "JOIN mz_catalog.mz_types t ON t.id = a.id ORDER BY a.n), ',') "
         "FROM mz_catalog.mz_functions f JOIN mz_catalog.mz_schemas s ON s.id = f.schema_id "
         "WHERE s.name IN ('pg_catalog', 'mz_catalog') AND f.variadic_argument_type_id IS NULL "
         "ORDER BY 1, 4")
    o = eng.run([q])
    out = []
    for name, srf, agg, types in o.rows:
        name, types = name.strip("'"), types.strip("'")
        ts = types.split(',') if types else []
        if not 1 <= len(ts) <= 4 or not any(t in INT_TYPES for t in ts) or DENY.match(name):
            continue
        if any(t not in INT_TYPES and t not in FILL for t in ts):
            continue
        kind = 'table' if _true(srf) else 'aggregate' if _true(agg) else 'scalar'
        out.append((name, kind, ts))
    return out, len(o.rows)


def _fill(t, typed):
    if t in INT_TYPES:
        return ['3::%s' % t] if typed else ['3']
    return FILL[t]


def _rank(types):
    return sum(INT_TYPES.index(t) for t in types if t in INT_TYPES), types


def _first_live(eng, name, kind, types, pos, typed, seen):
    """The first filling of the other parameters under which the call at `pos` is
    live; None if there is none, or if the call is another overload's slot."""
    wrap = {'scalar': WRAP, 'aggregate': WRAP_AGG, 'table': WRAP_SRF}[kind]
    t = types[pos]
    others = [_fill(x, typed) for i, x in enumerate(types) if i != pos]
    for combo in islice(product(*others), 12):
        args = list(combo)
        args.insert(pos, '({v})::%s' % t if typed else '{v}')
        call = '%s(%s)' % (name, ', '.join(args))
        q = wrap.replace('%CALL%', call)
        if q in seen:
            return None
        obs = []
        for b in (1, 2, 3):
            obs.append(eng.run([q.replace('{v}', str(b))]))
            if not obs[-1].ok:
                break
        if len(obs) == 3 and live(obs):
            seen.add(q)
            return Slot(ENGINE, 'function', name, q, small=(1, 2, 3), pos=pos,
                        meta={'call': call, 'argtype': t, 'size_like': kind != 'table',
                              'kind_col': None if kind == 'table' else 3,
                              'measures': FN_MEASURES if kind != 'table' else [('num', 0, 'num')],
                              'oracles': ['wrap', 'monotonic']})
    return None


def function_slots(eng, fns, workers=32):
    groups = {}
    for name, kind, types in fns:
        groups.setdefault((name, kind), []).append(types)

    def one(item):
        (name, kind), overloads = item
        res, seen = [], set()
        for types in sorted(overloads, key=_rank):
            for pos, t in enumerate(types):
                if t not in INT_TYPES:
                    continue
                for typed in (False, True):       # the bare literal first, then a cast to the type
                    s = _first_live(eng, name, kind, types, pos, typed, seen)
                    if s is not None:
                        res.append(s)
                        break
        return res
    return parallel_map(one, sorted(groups.items()), workers)


SETTING_DENY = re.compile(r'timeout|cluster|replica|memory', re.I)


def setting_slots(eng):
    o = eng.run(['SHOW ALL'])
    out = []
    for row in o.rows:
        n, v = row[0].strip("'"), (row[1] or '').strip("'")
        if SETTING_DENY.search(n) or not re.fullmatch(r'-?\d+', v):
            continue
        if not eng.run(['SET LOCAL %s = %s' % (n, v), 'SHOW %s' % n]).ok:
            continue                              # a system parameter, which a session cannot set
        out.append(Slot(ENGINE, 'setting', n, 'SHOW %s' % n, setup=('SET LOCAL %s = {v}' % n,),
                        small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# --------------------------------------------------------------- contexts ---
ACCUMULATORS = [('NUMERIC(39,0)', 39, 0), ('NUMERIC(38,0)', 38, 0), ('NUMERIC(18,0)', 18, 0),
                ('NUMERIC(38,10)', 38, 10),
                ('INT8', [2**62, 2**63 - 1]), ('INT4', [2**30, 2**31 - 1]), ('INT2', [2**14, 2**15 - 1]),
                ('UINT8', [2**63, 2**64 - 1]), ('UINT4', [2**31, 2**32 - 1]), ('UINT2', [2**15, 2**16 - 1])]


def accumulator_slots():
    out = []
    for spec in ACCUMULATORS:
        typ = spec[0]
        if len(spec) == 3:
            p, s = spec[1], spec[2]
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        else:
            xs = spec[1]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, typ=typ):
            x, k = v.split('|')
            return ['CREATE TABLE {t}(id INT, c %s)' % typ,
                    'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                    'SELECT SUM(c) FROM {t}']

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot(ENGINE, 'accumulator', 'SUM ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('CREATE TABLE {t}(id INT, a NUMERIC(38,6), b NUMERIC(38,6))',
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30) + tuple(range(31, 41))]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot(ENGINE, 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths']})]


CAST_TYPES = ('real', 'double precision', 'numeric(38,4)', 'int2', 'int4', 'int8', 'uint2', 'uint4', 'uint8')


def cast_slots():
    out = [Slot(ENGINE, 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
           for t in CAST_TYPES]
    # a decimal literal is NUMERIC in Materialize (at most 39 digits: 1e+308 is
    # rejected), so the float-to-integer and float-to-real routes start from a
    # double precision value
    out += [Slot(ENGINE, 'cast', 'float8->' + t, "SELECT CAST('{v}'::double precision AS %s)" % t,
                 vtype='float', small=(1.0, 1.5, 2.0), source='context:cast',
                 meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in CAST_TYPES if t not in ('double precision', 'numeric(38,4)')]
    return out


def temporal_cast_slots():
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    out = []
    for typ in ('TIMESTAMP', 'TIMESTAMPTZ'):      # Materialize has no TIME(p)
        for k in (0, 3):
            out.append(Slot(ENGINE, 'temporal-cast', '%s(%d)' % (typ, k), '', vtype='raw',
                            source='context:temporal-cast',
                            meta={'paths': {'direct': ((), 'SELECT CAST({v} AS %s(%d))' % (typ, k)),
                                            'twostep': ((), 'SELECT CAST(CAST({v} AS %s(6)) AS %s(%d))'
                                                        % (typ, typ, k))},
                                  'pool': pool, 'oracles': ['paths']}))
    return out


_INTS = [str(x) for x in range(-3, 4)]
_UINTS = [str(x) for x in range(0, 7)]
_UCONS = ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5']
NARROW_TYPES = [
    # column type, row literals, constants, widened type, reference type, parameter type
    ('INT4', _INTS, [str(x) for x in V.ROUNDING], 'NUMERIC(39,15)', 'INT', 'numeric'),
    ('INT8', _INTS, [str(x) for x in V.ROUNDING], 'NUMERIC(39,15)', 'BIGINT', 'numeric'),
    ('INT2', _INTS, [str(x) for x in V.ROUNDING], 'NUMERIC(39,15)', 'INT', 'numeric'),
    ('UINT4', _UINTS, _UCONS, 'NUMERIC(39,15)', 'INT UNSIGNED', 'numeric'),
    ('UINT8', _UINTS, _UCONS, 'NUMERIC(39,15)', 'BIGINT UNSIGNED', 'numeric'),
    ('UINT2', _UINTS, ['-0.5', '-1', '-1.5', '0.5', '2.5'], 'NUMERIC(39,15)', 'SMALLINT UNSIGNED', 'numeric'),
    ('NUMERIC(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'NUMERIC(39,15)', 'DECIMAL(10,1)', 'numeric'),
    # a string literal takes the column's type (PostgreSQL semantics), so the
    # wider constant is written typed
    ('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
     ["'2020-01-02 12:00:00'::TIMESTAMP(6)", "'2020-01-02 00:00:00.5'::TIMESTAMP(6)",
      "'2020-01-02 23:59:59.999999'::TIMESTAMP(6)"], 'TIMESTAMP(6)', 'DATE', 'timestamp(6)'),
]
for _n in (0, 3):
    # rows without a zero fraction: Materialize prints TIMESTAMP(3) '...03.000' as '...03'
    NARROW_TYPES.append(('TIMESTAMP(%d)' % _n, ["'2020-01-01 00:00:0%d'" % k for k in range(4)],
                         ["'2020-01-01 00:00:01.%s'::TIMESTAMP(6)" % f
                          for f in ('4', '5', '49', '51', '45', '55', '4999', '5001', '0004', '0005')],
                         'TIMESTAMP(6)', 'DATETIME(%d)' % _n, 'timestamp(6)'))
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def narrowing_slots():
    """Materialize has no index hints: the index route reads a table with an index
    on the column, the scan and widened routes the same rows in a table without
    one. The prepared route casts its parameter to the constant's own type (an
    untyped $1 would take the column's type by design; PREPARE in Materialize
    takes no parameter type list)."""
    out = []
    for typ, rows, cons, wide, ref_typ, ptype in NARROW_TYPES:
        values = ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows))
        fixture = ('CREATE TABLE {t}(id INT, c %s)' % typ, 'CREATE INDEX {t}_ic ON {t} (c)',
                   'INSERT INTO {t}(id, c) VALUES ' + values,
                   'CREATE TABLE {t2}(id INT, c %s)' % typ, 'INSERT INTO {t2}(id, c) VALUES ' + values)
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                ppred = ('c BETWEEN $1::%s AND %s' % (ptype, rows[-1])) if op == 'BETWEEN' else \
                    'c %s $1::%s' % (op, ptype)
                paths = {
                    'scan': ((), 'SELECT %s FROM {t2} WHERE %s' % (o, pred('c'))),
                    'index': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('c'))),
                    'widened': ((), 'SELECT %s FROM {t2} WHERE %s' % (o, pred('CAST(c AS %s)' % wide))),
                    'prepared': (('PREPARE wbt_s AS SELECT %s FROM {t} WHERE %s' % (o, ppred),),
                                 'EXECUTE wbt_s({v})'),
                }
                out.append(Slot(ENGINE, 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(rt, rows, op, o, v.split('::')[0])),
                                      'oracles': ['paths']}))
    return out


# ------------------------------------------------- harvest and statements ---
VENDORED = ('cockroach', 'postgres', 'sqlite')    # suites ported from other engines
VENDORED_SHARE = 0.25
NEUTRAL = re.compile(
    r"\b(public|materialize)\s*\.|\bsearch_path\b|\bOWNED\b|\bOWNER\b|\bSINK\b|\bCONNECTION\b|\bSECRET\b|"
    r"\bSUBSCRIBE\b|\bCOPY\b|\bWEBHOOK\b|\bNETWORK\s+POLICY\b|\bALTER\s+SYSTEM\b|\bCONTINUAL\b|\bSOURCE\b|"
    r"\bCLUSTER\b|\bREPLICA\b|\bROLE\b|\bUSER\b|\bGRANT\b|\bREVOKE\b|\bDATABASE\b|\bSCHEMA\b|"
    r"\binformation_schema\b|\bmz_(?!timestamp\b)\w+|"
    r"\bpg_(?!(typeof|column_size|size_pretty|encoding_to_char)\b)\w+", re.I)
STATE = re.compile(r'\s*(CREATE|INSERT|UPDATE|DELETE|DROP|ALTER|SET)\b', re.I)
QUERY = re.compile(r'\s*\(*\s*(SELECT|WITH|VALUES)\b', re.I)
VOLATILE = re.compile(r'random|\bnow\s*\(|current_|uuid|gen_random|sleep|\$\d', re.I)


def suite_files(testdir):
    """(own, vendored): [(path relative to testdir, path)], each in walk order
    (the top level first)."""
    own, vend = [], []
    for root, dirs, fs in os.walk(testdir):
        dirs.sort()
        for f in sorted(fs):
            if f.endswith('.slt'):
                p = os.path.join(root, f)
                rel = os.path.relpath(p, testdir)
                (vend if rel.split(os.sep)[0] in VENDORED else own).append((rel, p))
    return own, vend


def mz_records(path):
    """stmt.slt_file_records, with the statements a probe cannot isolate or repeat
    (NEUTRAL) marked as expected errors: neither replayed nor probed."""
    from . import stmt
    return [(sql, True) if err != 'reset' and NEUTRAL.search(sql) else (sql, err)
            for sql, err in stmt.slt_file_records(path)]


def harvest_slots(testdir, per_key=6, limit=5000):
    """Materialize's own files first; then the ported suites, until they have a
    third as many slots as the own files (a quarter of the total)."""
    from .stmt import slice_setup
    dd, out, nv, cap = Deduper(per_key), [], 0, None
    own, vend = suite_files(testdir)
    for rel, path in own + vend:
        vendored = rel.split(os.sep)[0] in VENDORED
        if vendored and cap is None:
            cap = int(len(out) * VENDORED_SHARE / (1 - VENDORED_SHARE))
        if vendored and nv >= cap:
            break
        state = []
        for kind, head, sql in slt_records(path):
            if kind == 'reset':
                state = []
                continue
            if kind == 'statement':
                if head.startswith('ok') and STATE.match(sql) and not NEUTRAL.search(sql) and \
                        not re.search(r'\bMATERIALIZED\b', sql, re.I):
                    state.append(sql)
                continue
            if not QUERY.match(sql) or NEUTRAL.search(sql) or VOLATILE.search(sql):
                continue
            for site in sites(sql):
                if DENY.match(site.fn.lower()):
                    continue
                fixture = slice_setup(state, [site.template])
                if fixture is None or not dd.take(site):
                    continue
                k = site.value
                out.append(Slot(ENGINE, 'function', site.fn, site.template, fixture=tuple(fixture),
                                small=(k, k + 1, k + 2), pos=site.argpos, source='harvest:' + rel,
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                nv += vendored
                if len(out) >= limit or (vendored and nv >= cap):
                    break
            if len(out) >= limit:
                return out
            if vendored and nv >= cap:
                break
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    slots = []
    if 'catalog' in sources:
        fns, nall = catalog_functions(eng)
        fs = function_slots(eng, fns, workers)
        log('materialize catalog: %d function signatures, %d usable with an integer parameter; live slots: %d '
            '(%d through a cast to the parameter type)' %
            (nall, len(fns), len(fs), sum(1 for s in fs if '({v})::' in s.meta['call'])))
        ss = setting_slots(eng)
        log('  setting slots: %d (%s)' % (len(ss), ', '.join(s.obj for s in ss)))
        slots += fs + ss
    if 'context' in sources:
        cs = accumulator_slots() + decimal_width_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        cs += _wide('materialize')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and testdir:
        hs = harvest_slots(testdir)
        log('  harvested slots from %s: %d (%d from the ported suites %s)' %
            (testdir, len(hs), sum(1 for s in hs if s.source.split(':', 1)[1].split(os.sep)[0] in VENDORED),
             '/'.join(VENDORED)))
        slots += hs
    if 'stmt' in sources and testdir:
        # 4000 candidates in all, as for the other engines; the ported suites get at
        # most a third as many as Materialize's own files (a quarter of the total)
        from . import stmt
        own, vend = suite_files(testdir)
        f_own = [(rel, mz_records(p)) for rel, p in own]
        f_vend = [(rel, mz_records(p)) for rel, p in vend]
        n_own = len(stmt.candidates(ENGINE, f_own, limit=3000))
        n_vend = int(n_own * VENDORED_SHARE / (1 - VENDORED_SHARE))
        log('  statement slots: own suite (%d files, %d candidates)' % (len(own), n_own))
        slots += stmt.build(eng, ENGINE, f_own, ENGINE, min(workers, 16), limit=3000, log=log)
        log('  statement slots: ported suites (%d files, at most %d candidates)' % (len(vend), n_vend))
        if n_vend:
            slots += stmt.build(eng, ENGINE, f_vend, ENGINE, min(workers, 16), limit=n_vend, log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)
