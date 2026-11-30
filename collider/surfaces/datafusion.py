"""Apache DataFusion surfaces. The DataFusionPy adapter runs every program in a fresh SessionContext of
the Python package, with information_schema on.

Catalog: information_schema.routines and information_schema.parameters. Where
DataFusion declares typed signatures, integer positions are known (as for
DuckDB); the functions it declares only by a call form (the array functions,
gcd, lcm, lag, lead, nth_value, to_timestamp, ...) take their arities from
syntax_example and their integer positions from probing (as for ClickHouse),
the other arguments filled by the names the call form gives them.
Non-deterministic functions and aliases (a routine whose call form and
description are another routine's) are excluded. Settings: integer-valued
options of information_schema.df_settings, set with SET and read back through
df_settings (SHOW returns the name first). Harvest:
datafusion/sqllogictest/test_files/**/*.slt (sqllogictest), with the earlier
statements of the file replayed as setup. Contexts: the generic accumulator
(SUM and AVG), decimal literal width, cast, temporal cast and constant
narrowing fixtures of the other engines, in DataFusion SQL. DataFusion reads a
decimal literal as Float64 unless datafusion.sql_parser.parse_float_as_decimal
is set, so the decimal-width fixture sets it; it has no index, so the
narrowing routes are scan, widened and prepared, against the exact
reference."""
import os
import re
from decimal import Decimal
from itertools import islice, product

from .. import values as V
from ..core import Slot, unquote
from .common import parallel_map, live
from .duckdb import literal_of
from .harvest import sites, slt_records, Deduper
from .mysql import _expect_narrow

# The value whole (the adapter digests values over 1 MB) and its type, so the
# text length is measured from the rendering: CAST(x AS VARCHAR), which
# DuckDB's WRAP uses, fails on lists and structs in DataFusion 55
WRAP = "SELECT x, arrow_typeof(x) FROM (SELECT %CALL% AS x) s"
WRAP_AGG = ("SELECT x, arrow_typeof(x) FROM (SELECT %CALL% AS x FROM "
            "(SELECT value AS i FROM range(1, 7)) t) s")
WRAP_WIN = ("SELECT string_agg(coalesce(CAST(x AS VARCHAR), 'NULL'), ',' ORDER BY i) FROM "
            "(SELECT i, %CALL% OVER (ORDER BY i) AS x FROM (SELECT value AS i FROM range(1, 7)) t) s")
WRAP_TABLE = ("SELECT count(*), md5(string_agg(CAST(value AS VARCHAR), ',')) FROM "
              "(SELECT * FROM %CALL% LIMIT 1000) t")
FN_MEASURES = [('num', 0, 'num'), ('len', 0, 'len')]
INT_TYPES = {'Int8', 'Int16', 'Int32', 'Int64', 'UInt8', 'UInt16', 'UInt32', 'UInt64'}
FILL = {
    'String': ["'abcdefghij'", "'a.b.c.d'"], 'Date': ["DATE '2000-01-01'"], 'Boolean': ['true'],
    'Binary': ["X'0102030405'"], 'Null': ['NULL'],
}
for t in INT_TYPES:
    FILL[t] = ['3']
# functions declared only by a call form: fillers by argument name, then the
# generic ones (ClickHouse's FILLERS, in DataFusion's literals)
FILLERS = ['3', "'abcdefghij'", '[10, 20, 30]', "'a.b.c.d'", '1.5', "DATE '2000-01-01'",
           "TIMESTAMP '2000-01-01 12:34:56'", "'.'", "MAP {'a': 1, 'b': 2}", "['a', 'b', 'c']"]
NAME_FILL = [
    # a repeated element makes a count of occurrences (array_remove_n's max) matter
    (r'^(array\d*|array_n|sub_array|list)$', ['[10, 20, 30]', '[20, 20, 20, 10]', "['a', 'b', 'c']"]),
    (r'^element$', ['20', "'b'"]),
    (r'^(from|to)$', ['20', '30']),
    (r'^map$', ["MAP {'a': 1, 'b': 2}"]),
    (r'^(str\w*|string|separator|delimiter|null_string|key\d*|field_name\d*|expression\d*_name)$',
     ["'abcdefghij'", "'a.b.c.d'", "','"]),
    (r'^(format\d*|format_n)$', ["'%Y-%m-%d'"]),
    (r'^(order|nulls_order)$', ["'ASC'", "'NULLS FIRST'"]),
    (r'^(datatype|reference)$', ["'Int64'", '3']),
]
DENY = re.compile(r'^(now|today|current_\w*|rand|random|uuid|file_row_index|input_file_name|version)$')


def _fill_for(t):
    t = t.strip()
    if t in FILL:
        return FILL[t]
    if t.startswith(('Float', 'Decimal')):
        return ['1.5']
    if t.startswith('Timestamp'):
        if ',' in t:                       # Timestamp(ns, "+TZ")
            return ["arrow_cast(TIMESTAMP '2000-01-01 12:34:56', 'Timestamp(Nanosecond, Some(\"+00:00\"))')"]
        return ["TIMESTAMP '2000-01-01 12:34:56'"]
    if t.startswith('Time'):
        return ["TIME '12:34:56'"]
    if t.startswith('Interval'):
        return ["INTERVAL '1 day'"]
    if t.startswith('Duration'):
        return ["arrow_cast(1, 'Duration(Second)')"]
    return None


def _name_fill(name):
    for pat, f in NAME_FILL:
        if re.match(pat, name.strip(), re.I):
            return f + [x for x in FILLERS if x not in f]
    return list(FILLERS)


def _call_form(syntax, names):
    """(name in the call form, [(arity, argument names)]) from a syntax_example:
    the arguments without and with the optional [...] parts, '...' dropped."""
    first = (syntax or '').strip().split('\n')[0]
    m = re.match(r'\s*([A-Za-z_][A-Za-z0-9_]*)\s*\(', first)
    if not m:
        return '', []
    out = []
    for fn, args in re.findall(r'([A-Za-z_][A-Za-z0-9_]*)\(([^()]*)\)', first):
        if fn not in names:
            continue
        req = [a.split()[0] for a in re.sub(r'\[[^\]]*\]', '', args).split(',') if a.strip()]
        full = [a.split()[0] for a in args.replace('[', '').replace(']', '').split(',')
                if a.strip() and a.strip() != '...']
        for a in (req, full):
            if 1 <= len(a) <= 4 and (len(a), a) not in out:
                out.append((len(a), a))
    return m.group(1), out


def catalog_functions(eng):
    """[(name, function type, 'typed', [types])] for typed signatures with an
    integer parameter, [(name, function type, 'form', [argument names])] for
    functions declared only by a call form; the number of routines read."""
    o = eng.run(["SELECT DISTINCT routine_name, function_type, coalesce(is_deterministic, false), "
                 "coalesce(description, ''), coalesce(syntax_example, '') FROM information_schema.routines "
                 "ORDER BY 1, 2"])
    p = eng.run(["SELECT specific_name, rid, string_agg(data_type, '|' ORDER BY ordinal_position) "
                 "FROM information_schema.parameters WHERE parameter_mode = 'IN' "
                 "GROUP BY specific_name, rid ORDER BY 1, 2"])
    routines = [(unquote(n), unquote(ft), d == 'true', unquote(ds) or '', unquote(sx) or '')
                for n, ft, d, ds, sx in o.rows]
    sigs = {}
    for name, rid, types in p.rows:
        sigs.setdefault(unquote(name), []).append([x.strip() for x in unquote(types).split('|')])
    desc = {(n, ft): ds for n, ft, _, ds, _ in routines}
    out = []
    for name, ftype, det, ds, syntax in routines:
        if DENY.match(name) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', name):
            continue
        # a table function carries no volatility in DataFusion (is_deterministic is
        # false for every one, as DuckDB's stability is NULL for table functions)
        if not det and ftype != 'TABLE':
            continue
        canon, forms = _call_form(syntax, {name})
        if canon and canon != name and desc.get((canon, ftype)) == ds:
            continue                       # an alias: the same function under another name
        if name in sigs:
            for ts in sigs[name]:
                if 1 <= len(ts) <= 4 and any(t in INT_TYPES for t in ts) and \
                        all(_fill_for(t) is not None for t in ts if t not in INT_TYPES):
                    out.append((name, ftype, 'typed', ts))
        else:
            for _, args in forms:
                out.append((name, ftype, 'form', args))
    return out, len(routines)


def _wrap_for(ftype):
    return {'SCALAR': WRAP, 'AGGREGATE': WRAP_AGG, 'WINDOW': WRAP_WIN, 'TABLE': WRAP_TABLE}[ftype]


def _measures_for(ftype):
    if ftype == 'WINDOW':
        return [('len', 0, 'len')], None
    if ftype == 'TABLE':
        return [('num', 0, 'num')], None
    return FN_MEASURES, 1


def function_slots(eng, fns, workers=32):
    """One slot per (function, type, argument position, arity): the first
    filling under which the answer depends on {v} (the liveness filter)."""
    by_fn = {}
    for item in fns:
        by_fn.setdefault((item[0], item[1]), []).append(item)

    def one(key):
        name, ftype = key
        res, done, tried = [], set(), set()
        for _, _, how, spec in by_fn[key]:
            k = len(spec)
            positions = [i for i, t in enumerate(spec) if t in INT_TYPES] if how == 'typed' else range(k)
            for pos in positions:
                if (pos, k) in done:
                    continue
                others = []
                for i, x in enumerate(spec):
                    if i == pos:
                        continue
                    f = list(_fill_for(x) or ['3']) if how == 'typed' else _name_fill(x)
                    if ftype in ('AGGREGATE', 'WINDOW') and i == 0:
                        f = ['i'] + f
                    others.append(f)
                for combo in islice(product(*others), 12 if how == 'typed' else 24):
                    args = list(combo)
                    args.insert(pos, '{v}')
                    call = '%s(%s)' % (name, ', '.join(args))
                    q = _wrap_for(ftype).replace('%CALL%', call)
                    if q in tried:
                        continue
                    tried.add(q)
                    obs = []
                    for b in (1, 2, 3):
                        obs.append(eng.run([q.replace('{v}', str(b))]))
                        if not obs[-1].ok:
                            break
                    if len(obs) == 3 and live(obs):
                        meas, kc = _measures_for(ftype)
                        res.append(Slot('datafusion', 'function', name, q, small=(1, 2, 3), pos=pos,
                                        meta={'call': call, 'argtype': spec[pos] if how == 'typed' else 'form:' + spec[pos],
                                              'size_like': ftype != 'TABLE', 'kind_col': kc,
                                              'measures': meas, 'oracles': ['wrap', 'monotonic']}))
                        done.add((pos, k))
                        break
        return res
    return parallel_map(one, sorted(by_fn), workers)


# options that set resources (partitions, threads, batch and buffer sizes,
# memory and spilling) or paths: not slots
SETTING_DENY = re.compile(r'^datafusion\.runtime\.|target_partitions|batch_size$|concurrency|parallel|'
                          r'buffer|spill|memory|_bytes$|_capacity$|threads|temp|path|location|director')


def setting_slots(eng):
    o = eng.run(["SELECT name, value FROM information_schema.df_settings ORDER BY name"])
    out = []
    for row in o.rows:
        n, v = unquote(row[0]), unquote(row[1]) or ''
        if SETTING_DENY.search(n) or not re.fullmatch(r'-?\d+', v):
            continue
        out.append(Slot('datafusion', 'setting', n, "SELECT value FROM information_schema.df_settings "
                        "WHERE name = '%s'" % n, setup=('SET %s = {v}' % n,), small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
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
        for agg in ('SUM', 'AVG'):
            # the values go in as strings, cast exactly to the column type (a decimal
            # literal would be read as Float64)
            def prog(v, typ=typ, agg=agg):
                x, k = v.split('|')
                return ['CREATE TABLE {t}(id INT, c %s)' % typ,
                        'INSERT INTO {t} VALUES ' + ', '.join("(%d, '%s')" % (i, x) for i in range(int(k))),
                        'SELECT %s(c) FROM {t}' % agg]

            def expect(v, agg=agg):
                x, k = v.split('|')
                return str(Decimal(x) * int(k)) if agg == 'SUM' else str(Decimal(x))
            out.append(Slot('datafusion', 'accumulator', '%s %s' % (agg, typ), '', vtype='raw',
                            source='context:accumulator',
                            meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('SET datafusion.sql_parser.parse_float_as_decimal = true',
               'CREATE TABLE {t}(id INT, a DECIMAL(38,6), b DECIMAL(38,6))',
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30, 31, 32, 33, 40)]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot('datafusion', 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths']})]


CAST_TYPES = ('FLOAT', 'DOUBLE', 'DECIMAL(38,4)', 'TINYINT', 'SMALLINT', 'INT', 'BIGINT',
              'TINYINT UNSIGNED', 'SMALLINT UNSIGNED', 'INT UNSIGNED', 'BIGINT UNSIGNED')


def cast_slots():
    return [Slot('datafusion', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in CAST_TYPES]


def temporal_cast_slots():
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    tpool = ["'12:00:00%s'" % f for f in V.FRACTIONS] + ["'23:59:59.9999999'"]
    out = []
    # TIMESTAMP(p) is Timestamp(s / ms / us / ns); the intermediate is nanoseconds
    for k in (0, 3, 6):
        out.append(Slot('datafusion', 'temporal-cast', 'TIMESTAMP(%d)' % k, '', vtype='raw',
                        source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS TIMESTAMP(%d))' % k),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS TIMESTAMP(9)) AS TIMESTAMP(%d))' % k)},
                              'pool': pool, 'oracles': ['paths']}))
    # DataFusion has no TIME(p): the Arrow time types through arrow_cast
    for t in ('Time32(Second)', 'Time32(Millisecond)', 'Time64(Microsecond)'):
        out.append(Slot('datafusion', 'temporal-cast', t, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), "SELECT arrow_cast({v}, '%s')" % t),
                                        'twostep': ((), "SELECT arrow_cast(arrow_cast({v}, 'Time64(Nanosecond)'), "
                                                        "'%s')" % t)},
                              'pool': tpool, 'oracles': ['paths']}))
    return out


NARROW_TYPES = [
    # type, rows, constants, widened type, exact reference type, prepared parameter type
    ('INT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'INT', 'DOUBLE'),
    ('BIGINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'BIGINT', 'DOUBLE'),
    ('SMALLINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'INT', 'DOUBLE'),
    ('INT UNSIGNED', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5'],
     'DECIMAL(38,15)', 'INT UNSIGNED', 'DOUBLE'),
    ('TINYINT UNSIGNED', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '0.5', '2.5'], 'DECIMAL(38,15)',
     'TINYINT UNSIGNED', 'DOUBLE'),
    ('DECIMAL(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'DECIMAL(38,15)', 'DECIMAL(10,1)', 'DOUBLE'),
    # a string literal takes the column's type, so the wider constant is written typed
    ('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
     ["TIMESTAMP '2020-01-02 12:00:00'", "TIMESTAMP '2020-01-02 00:00:00.5'",
      "TIMESTAMP '2020-01-02 23:59:59.999999'"], 'TIMESTAMP(9)', 'DATE', 'TIMESTAMP'),
]
for n in (0, 3):
    NARROW_TYPES.append(('TIMESTAMP(%d)' % n, ["'2020-01-01 00:00:0%d'" % k for k in range(4)],
                         ["TIMESTAMP '2020-01-01 00:00:01.%s'" % f
                          for f in ('4', '5', '49', '51', '45', '55', '4999', '5001', '0004', '0005')],
                         'TIMESTAMP(9)', 'DATETIME(%d)' % n, 'TIMESTAMP'))
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def narrowing_slots():
    out = []
    for typ, rows, cons, wide, ref_typ, ptype in NARROW_TYPES:
        fixture = ('CREATE TABLE {t}(id INT, c %s)' % typ,
                   'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)))
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                ppred = ('c BETWEEN $1 AND %s' % rows[-1]) if op == 'BETWEEN' else 'c %s $1' % op
                paths = {
                    'scan': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('c'))),
                    'widened': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('CAST(c AS %s)' % wide))),
                    # the parameter keeps the constant's own type (Float64 for a decimal
                    # literal, Timestamp for a typed one), as MySQL's SET @k = ... does
                    'prepared': (('PREPARE wbt_s(%s) AS SELECT %s FROM {t} WHERE %s' % (ptype, o, ppred),),
                                 'EXECUTE wbt_s({v})'),
                }
                out.append(Slot('datafusion', 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(rt, rows, op, o, literal_of(v))),
                                      'oracles': ['paths']}))
    return out


# ----------------------------------------------------------------- harvest ---
FILES = re.compile(r"\bLOCATION\b|\bCOPY\b|\bSTORED\s+AS\b|'[^']*\.(csv|parquet|json|ndjson|avro|arrow|tbl)'", re.I)
SKIP = re.compile(r'random|\brand\(|now\(\)|current_|uuid|today\(|version\(\)|input_file_name|file_row_index|'
                  r'information_schema|\$\d|\.csv|\.parquet|\.json|\.avro|\.arrow', re.I)


def _slt_files(testdir):
    files = []
    for root, _, fs in os.walk(testdir):
        files += [os.path.join(root, f) for f in fs if f.endswith('.slt')]
    return sorted(files)


def _split_top(text):
    parts, depth, cur, q = [], 0, [], None
    for ch in text:
        if q:
            cur.append(ch)
            if ch == q:
                q = None
            continue
        if ch in "'\"":
            q = ch
        elif ch in '([':
            depth += 1
        elif ch in ')]':
            depth -= 1
        elif ch == ',' and depth == 0:
            parts.append(''.join(cur))
            cur = []
            continue
        cur.append(ch)
    parts.append(''.join(cur))
    return parts


def _single_item(template):
    """A harvested SELECT list without FROM is cut to the item that holds the value. The whole list can
    repeat another item's expression for a base value (round(x, 1) next to round(x, 1)), which DataFusion rejects
    ("Projections require unique expression names"), and the slot would be lost."""
    m = re.match(r'(\s*SELECT\s+)(.*?)(\s*;?\s*)$', template, re.I | re.S)
    if not m or re.search(r'\bFROM\b', template, re.I):
        return template
    items = _split_top(m.group(2))
    mine = [x for x in items if '{v}' in x]
    if len(items) < 2 or len(mine) != 1:
        return template
    return m.group(1) + mine[0].strip()


def harvest_slots(testdir, per_key=6, limit=5000):
    dd, out = Deduper(per_key), []
    for path in _slt_files(testdir):
        state = []
        for kind, head, sql in slt_records(path):
            if kind == 'reset':
                state = []
                continue
            if kind == 'statement':
                if head.startswith('ok') and re.match(r'\s*(CREATE|INSERT|UPDATE|DELETE|DROP|ALTER|SET|RESET|'
                                                      r'PREPARE|TRUNCATE)\b', sql, re.I) and not FILES.search(sql):
                    state.append(sql)
                continue
            if head.startswith('error'):
                continue                     # 'query error': the test expects this query to fail
            if not re.match(r'\s*(SELECT|WITH|VALUES)\b', sql, re.I) or SKIP.search(sql):
                continue
            for site in sites(sql):
                if DENY.match(site.fn.lower()):
                    continue
                if not dd.take(site):
                    continue
                k = site.value
                template = _single_item(site.template)
                out.append(Slot('datafusion', 'function', site.fn, template, fixture=tuple(state[-40:]),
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
        fs = function_slots(eng, fns, workers) + operator_slots()
        log('datafusion catalog: %d routines, %d signatures or call forms with an integer position to try; '
            'live slots: %d' % (nall, len(fns), len(fs)))
        ss = setting_slots(eng)
        log('  setting slots: %d' % len(ss))
        slots += fs + ss
    if 'context' in sources:
        cs = accumulator_slots() + decimal_width_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        cs += _wide('datafusion')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and testdir:
        hs = harvest_slots(testdir)
        log('  harvested slots from %s: %d' % (testdir, len(hs)))
        slots += hs
    if 'stmt' in sources and testdir:
        from . import stmt
        files = [(os.path.relpath(p, os.path.dirname(testdir)), stmt.slt_file_records(p)) for p in _slt_files(testdir)]
        slots += stmt.build(eng, 'datafusion', files, 'datafusion', min(workers, 16), log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)


# operator slots, as in DuckDB: +, -, * over every Arrow integer type, the other operand 3 in the type of the
# other signedness and in Int64, checked against the exact integer (the coercion of a mixed pair picks a result type)
ARROW_INT_RANGE = {'Int8': (-2**7, 2**7 - 1), 'Int16': (-2**15, 2**15 - 1), 'Int32': (-2**31, 2**31 - 1),
                   'Int64': (-2**63, 2**63 - 1), 'UInt8': (0, 2**8 - 1), 'UInt16': (0, 2**16 - 1),
                   'UInt32': (0, 2**32 - 1), 'UInt64': (0, 2**64 - 1)}
OPERATORS = {'+': lambda a, b: a + b, '-': lambda a, b: a - b, '*': lambda a, b: a * b}


def operator_slots():
    out = []
    for t, (lo, hi) in ARROW_INT_RANGE.items():
        twin = t[1:] if t.startswith('U') else 'U' + t
        pool = sorted({x for x in V.width_neighbours(-2**63, 2**64 - 1) if lo <= x <= hi} | {lo, hi, lo + 1, hi - 1})
        for u in sorted({twin, 'Int64'}):
            for op, fn in OPERATORS.items():
                for side in ('left', 'right'):
                    a, b = "arrow_cast({v}, '%s')" % t, "arrow_cast(3, '%s')" % u
                    call = '(%s %s %s)' % ((a, op, b) if side == 'left' else (b, op, a))
                    expect = (lambda v, fn=fn, side=side: fn(v, 3) if side == 'left' else fn(3, v))
                    out.append(Slot('datafusion', 'operator', '%s %s %s' % (t, op, u), WRAP.replace('%CALL%', call),
                                    small=(1, 2, 3), pos=0 if side == 'left' else 1, source='catalog:operator',
                                    meta={'call': call, 'argtype': t, 'measures': FN_MEASURES, 'pool': pool,
                                          'expect': expect, 'oracles': ['wrap', 'monotonic', 'exact_int']}))
    return out
