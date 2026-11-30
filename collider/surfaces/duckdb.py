"""DuckDB surfaces.

Catalog: duckdb_functions() (typed parameters, so integer positions are
known; volatile and side-effecting functions excluded), duckdb_settings().
Harvest: test/sql/**/*.test (sqllogictest), with the earlier statements of the
file replayed as setup, as for SQLite's TCL suite. Contexts: the generic
accumulator, decimal literal width, cast, temporal cast and constant narrowing
fixtures of the other engines, in DuckDB DDL."""
import os
import re
from decimal import Decimal
from itertools import islice, product

from .. import values as V
from ..core import Slot
from .common import parallel_map, live
from .harvest import sites, slt_records, Deduper
from .mysql import _expect_narrow

WRAP = ("WITH r(x) AS MATERIALIZED (SELECT %CALL%) SELECT CASE WHEN length(CAST(x AS VARCHAR)) <= 256 "
        "THEN CAST(x AS VARCHAR) END, length(CAST(x AS VARCHAR)), typeof(x) FROM r")
WRAP_AGG = "SELECT CAST(%CALL% AS VARCHAR) FROM range(1, 7) t(i)"
WRAP_TABLE = ("SELECT count(*), md5(string_agg(CAST(t AS VARCHAR), ',')) FROM "
              "(SELECT * FROM %CALL% LIMIT 1000) t")
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
INT_TYPES = {'TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', 'UTINYINT', 'USMALLINT',
             'UINTEGER', 'UBIGINT', 'UHUGEINT'}
FILL = {
    'VARCHAR': ["'abcdefghij'", "'a.b.c.d'"], 'DOUBLE': ['1.5'], 'FLOAT': ['1.5'], 'DECIMAL': ['1.5'],
    'DATE': ["DATE '2000-01-01'"], 'TIMESTAMP': ["TIMESTAMP '2000-01-01 12:34:56'"],
    'TIMESTAMP WITH TIME ZONE': ["TIMESTAMPTZ '2000-01-01 12:34:56+00'"], 'TIME': ["TIME '12:34:56'"],
    'INTERVAL': ['INTERVAL 1 DAY'], 'BLOB': ["'\\x01\\x02\\x03\\x04\\x05'::BLOB"], 'BOOLEAN': ['true'],
    'JSON': ["'[10,20,30]'::JSON"], 'BIT': ["'10101'::BIT"], 'UUID': ["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID"],
    'ANY': ["'abcdefghij'", '3', '[10, 20, 30]'], 'T': ['3', "'abcdefghij'"],
    'ANY[]': ['[10, 20, 30]'], 'T[]': ['[10, 20, 30]'], 'INTEGER[]': ['[10, 20, 30]'], 'BIGINT[]': ['[10, 20, 30]'],
    'VARCHAR[]': ["['a', 'b', 'c']"], 'DOUBLE[]': ['[1.5, 2.5, 3.5]'],
}
for t in INT_TYPES:
    FILL[t] = ['3']
DENY = re.compile(r'^(read_|write_|glob$|sniff_csv|parquet_|duckdb_|pragma_|checkpoint|force_checkpoint|'
                  r'icu_|test_|which_secret|load_|install_|enable_|disable_|current_|getvariable|setvariable|'
                  r'nextval|currval|random|uuid|gen_random|setseed|sleep|query$|query_table)')


def _fill_for(t):
    t = t.strip().upper()
    if t.startswith('DECIMAL'):
        return FILL['DECIMAL']
    if t.endswith('[]') and t not in FILL:
        return ['[10, 20, 30]']
    return FILL.get(t)


def catalog_functions(eng):
    # parameter_types is VARCHAR[]; no lambda (DuckDB 2.0 rejects the old '->' syntax).
    # Table functions report NULL for has_side_effects and stability.
    q = ("SELECT function_name, function_type, array_to_string(parameter_types, '|') FROM duckdb_functions() "
         "WHERE function_type IN ('scalar', 'aggregate', 'table') AND NOT coalesce(has_side_effects, false) "
         "AND coalesce(stability, '') NOT IN ('VOLATILE', 'CONSISTENT_WITHIN_QUERY') "
         "AND varargs IS NULL AND len(parameter_types) BETWEEN 1 AND 4 ORDER BY 1, 2, 3")
    o = eng.run([q])
    if not o.ok:                         # DuckDB before 1.2 has no 'stability' column
        o = eng.run([q.replace("AND coalesce(stability, '') NOT IN ('VOLATILE', 'CONSISTENT_WITHIN_QUERY') ", '')])
    out = []
    for row in o.rows:
        name, ftype, types = row[0].strip("'"), row[1].strip("'"), row[2].strip("'")
        if DENY.match(name) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name):
            continue                     # operators ('%', '!__postfix') have no call form
        ts = [t.strip() for t in types.split('|')]
        if not any(t.upper() in INT_TYPES for t in ts):
            continue
        if any(_fill_for(t) is None for t in ts if t.upper() not in INT_TYPES):
            continue
        out.append((name, ftype, ts))
    return out, len(o.rows)


def function_slots(eng, fns, workers=32):
    def one(item):
        name, ftype, types = item
        res = []
        for pos, t in enumerate(types):
            if t.upper() not in INT_TYPES:
                continue
            others = []
            for i, x in enumerate(types):
                if i == pos:
                    continue
                f = list(_fill_for(x) or ['3'])
                if ftype == 'aggregate' and i == 0:
                    f = ['i'] + f
                others.append(f)
            wrap = {'scalar': WRAP, 'aggregate': WRAP_AGG, 'table': WRAP_TABLE}[ftype]
            for combo in islice(product(*others), 12):
                args = list(combo)
                args.insert(pos, '{v}')
                call = '%s(%s)' % (name, ', '.join(args))
                q = wrap.replace('%CALL%', call)
                obs = []
                for b in (1, 2, 3):
                    obs.append(eng.run([q.replace('{v}', str(b))]))
                    if not obs[-1].ok:
                        break
                if len(obs) == 3 and live(obs):
                    meas = FN_MEASURES if ftype == 'scalar' else (
                        [('len', 0, 'len')] if ftype == 'aggregate' else [('num', 0, 'num')])
                    res.append(Slot('duckdb', 'function', name, q, small=(1, 2, 3), pos=pos,
                                    meta={'call': call, 'argtype': t, 'size_like': ftype != 'table',
                                          'kind_col': 2 if ftype == 'scalar' else None,
                                          'measures': meas, 'oracles': ['wrap', 'monotonic']}))
                    break
        return res
    return parallel_map(one, fns, workers)


SETTING_DENY = {'threads', 'worker_threads', 'external_threads', 'memory_limit', 'max_memory',
                'temp_directory', 'max_temp_directory_size', 'secret_directory', 'extension_directory',
                'home_directory', 'custom_extension_repository', 'autoinstall_extension_repository'}


def setting_slots(eng):
    o = eng.run(["SELECT name, input_type FROM duckdb_settings() WHERE input_type IN "
                 "('BIGINT', 'UBIGINT', 'INTEGER', 'UINTEGER', 'SMALLINT', 'USMALLINT', 'TINYINT', 'UTINYINT', "
                 "'HUGEINT', 'DOUBLE', 'FLOAT', 'IDX_T') ORDER BY name"])
    out = []
    for name, typ in o.rows:
        n = name.strip("'")
        if n in SETTING_DENY:
            continue
        out.append(Slot('duckdb', 'setting', n, "SELECT current_setting('%s')" % n,
                        setup=('SET %s = {v}' % n,), small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# --------------------------------------------------------------- contexts ---
def accumulator_slots():
    out = []
    for typ, p, s in (('DECIMAL(38,0)', 38, 0), ('DECIMAL(18,0)', 18, 0), ('DECIMAL(38,10)', 38, 10),
                      ('BIGINT', 19, 0), ('UBIGINT', 20, 0), ('HUGEINT', 39, 0)):
        if typ == 'BIGINT':
            xs = [2**62, 2**63 - 1]
        elif typ == 'UBIGINT':
            xs = [2**63, 2**64 - 1]
        elif typ == 'HUGEINT':
            xs = [2**126, 2**127 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, typ=typ):
            x, k = v.split('|')
            return ['CREATE TABLE {t}(id INTEGER, c %s)' % typ,
                    'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                    'SELECT SUM(c) FROM {t}']

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot('duckdb', 'accumulator', 'SUM ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('CREATE TABLE {t}(id INTEGER, a DECIMAL(38,6), b DECIMAL(38,6))',
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30, 31, 32, 33, 40)]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot('duckdb', 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths']})]


def cast_slots():
    return [Slot('duckdb', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in ('FLOAT', 'DOUBLE', 'DECIMAL(38,4)', 'BIGINT', 'HUGEINT')]


def temporal_cast_slots():
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    out = []
    # the intermediate is the next finer type DuckDB can cast from (TIMESTAMP_NS
    # casts only to TIMESTAMP)
    for t, via in (('TIMESTAMP_S', 'TIMESTAMP'), ('TIMESTAMP_MS', 'TIMESTAMP'), ('TIMESTAMP', 'TIMESTAMP_NS')):
        out.append(Slot('duckdb', 'temporal-cast', t, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS %s)' % t),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS %s) AS %s)' % (via, t))},
                              'pool': pool, 'oracles': ['paths']}))
    return out


NARROW_TYPES = [
    ('INTEGER', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)'),
    ('BIGINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)'),
    ('UINTEGER', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5'], 'DECIMAL(38,15)'),
    ('UTINYINT', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '0.5', '2.5'], 'DECIMAL(38,15)'),
    ('DECIMAL(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'DECIMAL(38,15)'),
    # a string literal takes the column's type in DuckDB (as in PostgreSQL), so the
    # wider constant is written typed
    ('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
     ["TIMESTAMP '2020-01-02 12:00:00'", "TIMESTAMP '2020-01-02 00:00:00.5'",
      "TIMESTAMP '2020-01-02 23:59:59.999999'"], 'TIMESTAMP_NS'),
]
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def literal_of(v):
    """The literal inside a typed constant (TIMESTAMP '...', CAST('...' AS ...))."""
    m = re.search(r"'[^']*'", v)
    return m.group() if m and not v.startswith("'") else v


def narrowing_slots():
    out = []
    no_index = ('SET index_scan_percentage = 0', 'SET index_scan_max_count = 0')
    force_index = ('SET index_scan_percentage = 1.0', 'SET index_scan_max_count = 1000000')
    for typ, rows, cons, wide in NARROW_TYPES:
        fixture = ('CREATE TABLE {t}(id INTEGER PRIMARY KEY, c %s)' % typ, 'CREATE INDEX {t}_ic ON {t}(c)',
                   'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)))
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                ppred = ('c BETWEEN $1 AND %s' % rows[-1]) if op == 'BETWEEN' else 'c %s $1' % op
                paths = {
                    'scan': (no_index, 'SELECT %s FROM {t} WHERE %s' % (o, pred('c'))),
                    'index': (force_index, 'SELECT %s FROM {t} WHERE %s' % (o, pred('c'))),
                    'widened': (no_index, 'SELECT %s FROM {t} WHERE %s' % (o, pred('CAST(c AS %s)' % wide))),
                    'prepared': (('PREPARE wbt_s AS SELECT %s FROM {t} WHERE %s' % (o, ppred),),
                                 'EXECUTE wbt_s({v})'),
                }
                out.append(Slot('duckdb', 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, typ=typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(typ.replace('INTEGER', 'INT').replace('UTINYINT', 'TINYINT'),
                                                                rows, op, o, literal_of(v))),
                                      'oracles': ['paths']}))
    return out


# ----------------------------------------------------------------- harvest ---
def harvest_slots(testdir, per_key=6, limit=5000):
    dd, out = Deduper(per_key), []
    files = []
    for root, _, fs in os.walk(testdir):
        files += [os.path.join(root, f) for f in sorted(fs) if f.endswith('.test')]
    for path in sorted(files):
        state = []
        for kind, head, sql in slt_records(path):
            if kind == 'reset':
                state = []
                continue
            if kind == 'statement':
                if head.startswith('ok') and re.match(r'\s*(CREATE|INSERT|UPDATE|DELETE|DROP|ALTER|SET|PRAGMA|BEGIN|COMMIT)\b',
                                                      sql, re.I) and not re.search(r"'[^']*\.(csv|parquet|json|db)'", sql):
                    state.append(sql)
                continue
            if not re.match(r'\s*(SELECT|WITH|FROM|VALUES)\b', sql, re.I):
                continue
            if re.search(r'random|now\(\)|current_|uuid|setseed|read_|__TEST_DIR__|\.csv|\.parquet', sql, re.I):
                continue
            for site in sites(sql):
                if not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('duckdb', 'function', site.fn, site.template, fixture=tuple(state[-60:]),
                                small=(k, k + 1, k + 2), pos=site.argpos,
                                source='harvest:' + os.path.relpath(path, os.path.dirname(testdir)),
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    slots = []
    if 'catalog' in sources:
        fns, nall = catalog_functions(eng)
        fs = function_slots(eng, fns, workers)
        log('duckdb catalog: %d function signatures, %d with an integer parameter; live slots: %d' %
            (nall, len(fns), len(fs)))
        ss = setting_slots(eng)
        log('  setting slots: %d' % len(ss))
        os_ = operator_slots()
        if os_:
            log('  operator slots (1.2): %d' % len(os_))
        slots += fs + ss + os_
    if 'context' in sources:
        cs = accumulator_slots() + decimal_width_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        cs += _wide('duckdb')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and testdir:
        hs = harvest_slots(testdir)
        log('  harvested slots from %s: %d' % (testdir, len(hs)))
        slots += hs
    if 'stmt' in sources and testdir:
        from . import stmt
        files = []
        for root, _, fs in os.walk(testdir):
            for f in sorted(fs):
                if f.endswith('.test'):
                    path = os.path.join(root, f)
                    files.append((os.path.relpath(path, os.path.dirname(testdir)), stmt.slt_file_records(path)))
        slots += stmt.build(eng, 'duckdb', files, 'duckdb', workers, log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


# operator slots: functions with a call form alone would leave out every integer operator (UBIGINT + 1 is
# computed as a double from 2^53 on). The value is cast to the operator's integer type and the other operand is
# an untyped integer literal, as a client writes it.
OPERATORS = {'+': lambda a, b: a + b, '-': lambda a, b: a - b, '*': lambda a, b: a * b}
INT_RANGE = {'TINYINT': (-2**7, 2**7 - 1), 'SMALLINT': (-2**15, 2**15 - 1), 'INTEGER': (-2**31, 2**31 - 1),
             'BIGINT': (-2**63, 2**63 - 1), 'HUGEINT': (-2**127, 2**127 - 1), 'UTINYINT': (0, 2**8 - 1),
             'USMALLINT': (0, 2**16 - 1), 'UINTEGER': (0, 2**32 - 1), 'UBIGINT': (0, 2**64 - 1),
             'UHUGEINT': (0, 2**128 - 1)}


def operator_slots():
    out = []
    for t, (lo, hi) in INT_RANGE.items():
        pool = sorted({x for x in V.width_neighbours(-2**127, 2**128 - 1) if lo <= x <= hi} |
                      {x for x in (lo, hi, lo + 1, hi - 1)})
        for op, fn in OPERATORS.items():
            for side in ('left', 'right'):
                call = '(CAST({v} AS %s) %s 3)' % (t, op) if side == 'left' else '(3 %s CAST({v} AS %s))' % (op, t)
                q = WRAP.replace('%CALL%', call)
                expect = (lambda v, fn=fn, side=side: fn(v, 3) if side == 'left' else fn(3, v))
                out.append(Slot('duckdb', 'operator', op, q, small=(1, 2, 3), pos=0 if side == 'left' else 1,
                                source='catalog:operator',
                                meta={'call': call, 'argtype': t, 'kind_col': 2, 'measures': FN_MEASURES,
                                      'pool': pool, 'expect': expect,
                                      'oracles': ['wrap', 'monotonic', 'exact_int']}))
    return out


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)
