"""MonetDB surfaces. The adapter (engines.MonetDB) runs every program in a
transaction that is rolled back, under a 5 s statement time limit.

Catalog: sys.functions joined with sys.args (typed parameters, so integer
positions are known). Kept: scalar, aggregate, window (analytic) and table
functions implemented in C, MAL or SQL, with 1-4 parameters, at least one of
them tinyint, smallint, int, bigint or hugeint. Excluded: procedures, filter
and loader functions, functions marked with side effects, varargs, the modules
that reach the server or the system (clients, logging, sysmon, mdb, inspect,
bbp, manual, fits, remote, wlc, wlr, querylog, profiler), and by name the
volatile functions (rand, uuid, now ...), the sequence functions and the
catalog readers (getproj4, get_merge_table_partition_expressions). The
storage-model estimators (columnsize, heapsize, ...) only compute from their
arguments and are kept. The other parameters are filled from FILL, typed
constants per MonetDB type. Overloads that differ only in an integer type
collapse into one call, since no cast is written: an integer literal takes the
narrowest integer type that holds it (3 is a tinyint, 2^32 a bigint, 2^63 a
hugeint), so the server picks the overload by the probed value.

Settings: the integer session limits that read back in sys.sessions and have a
sys.set<name>(int) procedure: querytimeout, sessiontimeout, workerlimit and
memorylimit. MonetDB has no other integer session setting (the optimizer pipe
and the time zone are not integers). A probe that sets one ends its session
(the adapter reconnects), so the harness's own time and memory limits are back
for the next probe.

Harvest: sql/test/**/Tests/*.test, sqllogictest with MonetDB's extensions, read
by slt_records below: 'skipif'/'onlyif' conditions are applied for a server
with HUGEINT, and a record after '@connection(...)' runs on another session and
is skipped. The earlier statements of the file are replayed as setup, in a
schema of the slot's own: MonetDB refuses a second uncommitted CREATE TABLE of
a name ('name conflicts'), so concurrent probes must not share one.

Contexts: the generic accumulator (SUM and AVG), decimal literal width, cast,
temporal cast and constant narrowing fixtures of the other engines, in MonetDB
SQL. MonetDB has no index hints; the narrowing routes are a scan of the table
without an index, the same query after CREATE ORDERED INDEX, CREATE IMPRINTS
INDEX and CREATE INDEX (hash), the column widened, and a prepared statement
whose parameter keeps the constant's type."""
import os
import re
from decimal import Decimal
from itertools import islice, product

from .. import values as V
from ..core import Slot
from .common import parallel_map, live
from .harvest import sites, Deduper
from .mysql import _expect_narrow

INT_TYPES = {'tinyint', 'smallint', 'int', 'bigint', 'hugeint'}
# a temporal parameter is a slot too, its value an integer count of seconds (days) from the epoch, so the
# value that the function narrows (sys.epoch(timestamp) returns an int) crosses a width as the integer does
TEMPORAL_FROM_INT = {
    'timestamp': "(TIMESTAMP '1970-01-01 00:00:00' + CAST({v} AS BIGINT) * INTERVAL '1' SECOND)",
    'timestamptz': "(TIMESTAMP WITH TIME ZONE '1970-01-01 00:00:00+00:00' + CAST({v} AS BIGINT) * INTERVAL '1' SECOND)",
    'date': "(DATE '1970-01-01' + CAST({v} AS BIGINT) * INTERVAL '1' DAY)",
}


def _varied(t):
    return t in INT_TYPES or t in TEMPORAL_FROM_INT
FTYPES = {1: 'scalar', 3: 'aggregate', 5: 'table', 6: 'window'}
SERIES = '(SELECT value AS i FROM sys.generate_series(1, 7)) t'          # i = 1 .. 6
VALUE = ("SELECT CASE WHEN length(CAST(x AS VARCHAR)) <= 256 THEN x END, length(CAST(x AS VARCHAR)), "
         "md5(CAST(x AS VARCHAR)) FROM (SELECT %CALL% AS x%FROM%) s")
WRAP = VALUE.replace('%FROM%', '')
WRAP_AGG = VALUE.replace('%FROM%', ' FROM ' + SERIES)
WRAP_WINDOW = ("SELECT group_concat(coalesce(CAST(y AS VARCHAR), '-'), ',' ORDER BY i) FROM "
               "(SELECT i, %CALL% OVER (ORDER BY i) AS y FROM " + SERIES + ") w")
WRAP_TABLE = 'SELECT count(*), min(c), max(c) FROM (SELECT "%COL%" AS c FROM %CALL% LIMIT 1000) s'
# the value's own type comes from the result header (column 0 keeps it), so
# measures are typed without a type column: MonetDB has no typeof()
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
# Later entries are alternatives for a call the earlier ones leave dead: a type
# name for the storage-model estimators, more digits than one for round(),
# a geometry with enough points, members or rings for st_pointn() & co.
FILL = {
    'varchar': ["'abcdefghij'", "'a.b.c.d'", "'varchar'", "'int'"], 'clob': ["'abcdefghij'"],
    'char': ["'abcdefghij'"], 'decimal': ['1.5', '1.23456789'], 'double': ['1.5', '0.5', '1.23456789'],
    'real': ['1.5', '0.5', '1.23456789'], 'boolean': ['true'],
    'date': ["DATE '2000-01-01'"], 'time': ["TIME '12:34:56'"], 'timetz': ["TIME WITH TIME ZONE '12:34:56+00:00'"],
    'timestamp': ["TIMESTAMP '2000-01-01 12:34:56'"],
    'timestamptz': ["TIMESTAMP WITH TIME ZONE '2000-01-01 12:34:56+00:00'"],
    'sec_interval': ["INTERVAL '90' SECOND"], 'day_interval': ["INTERVAL '1' DAY"],
    'month_interval': ["INTERVAL '1' MONTH"], 'blob': ["BLOB '0102030405'"], 'json': ["JSON '[10,20,30]'"],
    'inet': ["INET '192.168.1.5/24'"], 'inet4': ["INET4 '192.168.1.5'"], 'inet6': ["INET6 '::1'"],
    'url': ["URL 'https://www.monetdb.org/a/b?c=1'"], 'uuid': ["UUID 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"],
    'geometry': ["ST_GeomFromText('LINESTRING(0 0, 2 2, 4 4)')", "ST_GeomFromText('POINT(1 2)')",
                 "ST_GeomFromText('POLYGON((0 0, 0 4, 4 4, 4 0, 0 0))')",
                 "ST_GeomFromText('LINESTRING(0 0, 1 1, 2 2, 3 3, 4 4, 5 5, 6 6)')",
                 "ST_GeomFromText('MULTIPOINT((0 0), (1 1), (2 2), (3 3), (4 4), (5 5))')",
                 "ST_GeomFromText('POLYGON((0 0, 0 9, 9 9, 9 0, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1), "
                 "(3 3, 3 4, 4 4, 4 3, 3 3), (5 5, 5 6, 6 6, 6 5, 5 5), (7 7, 7 8, 8 8, 8 7, 7 7))')"],
    'mbr': ["mbr(ST_GeomFromText('LINESTRING(0 0, 2 2, 4 4)'))"],
    'any': ["'abcdefghij'", '3', '1.5'],
}
for _t in INT_TYPES:
    FILL[_t] = ['3']
MODULE_DENY = {'clients', 'logging', 'sysmon', 'mdb', 'inspect', 'bbp', 'manual', 'fits', 'remote', 'wlc', 'wlr',
               'querylog', 'profiler'}
DENY = re.compile(r'^(rand|random|uuid|sleep|now|current_\w*|local\w*time\w*|curdate|curtime|sysdate|'
                  r'next_value_for|get_value_for|restart|getproj4|get_merge_table\w*|debug|querylog\w*|'
                  r'tracelog|storage\w*|vacuum|stop_vacuum|flush_log|hot_snapshot|shutdown|sessions|'
                  r'prepared_statements\w*|env|var|db_users|password_hash|dependencies\w*)$', re.I)


def _name(schema, name):
    """The call name: quoted (truncate, insert, left are keywords), and schema
    qualified outside sys (json.filter)."""
    q = '"%s"' % name.replace('"', '""')
    return q if schema == 'sys' else '%s.%s' % (schema, q)


def catalog_functions(eng):
    fo = eng.run(["SELECT f.id, s.name, f.name, f.type, f.mod FROM sys.functions f "
                  "JOIN sys.schemas s ON s.id = f.schema_id "
                  "WHERE f.type IN (1, 3, 5, 6) AND f.language IN (0, 1, 2) AND NOT f.side_effect AND NOT f.vararg "
                  "ORDER BY f.id"])
    ao = eng.run(['SELECT func_id, number, type, inout, name FROM sys.args ORDER BY func_id, number'])
    params, results = {}, {}
    for fid, num, typ, inout, name in ao.rows:
        (params if inout.strip("'") == '1' else results).setdefault(fid, []).append(
            (int(num), typ.strip("'"), name.strip("'")))
    groups = {}
    for fid, schema, name, ftype, mod in fo.rows:
        schema, name, mod = schema.strip("'"), name.strip("'"), mod.strip("'")
        if mod in MODULE_DENY or DENY.match(name):
            continue
        ps = [t for _, t, _ in sorted(params.get(fid, []))]
        if not 1 <= len(ps) <= 4 or not any(_varied(t) for t in ps):
            continue
        if any(t not in FILL for t in ps):
            continue
        kind = FTYPES[int(ftype)]
        col = None
        if kind == 'table':
            rs = sorted(results.get(fid, []))
            if not rs:
                continue
            col = rs[0][2]
        # overloads that differ only in an integer type give the same call
        shape = tuple('int*' if t in INT_TYPES else t for t in ps)
        shape = tuple(t if t == 'int*' or not _varied(t) else t + '*' for t in shape)
        g = groups.setdefault((schema, name, kind, shape, col), [])
        g.append(ps)
    out = []
    for (schema, name, kind, shape, col), sigs in sorted(groups.items()):
        argtypes = ['|'.join(sorted({s[i] for s in sigs}, key=lambda t: ['tinyint', 'smallint', 'int', 'bigint',
                                                                          'hugeint'].index(t)))
                    if shape[i] == 'int*' else shape[i].rstrip('*') for i in range(len(shape))]
        out.append((schema, name, kind, list(shape), argtypes, col))
    return out, len(fo.rows)


def function_slots(eng, fns, workers=32):
    def first_live(schema, name, kind, form, pos, argtype, col):
        others = []
        for i, x in enumerate(form):
            if i == pos:
                continue
            f = list(FILL['int'] if x == 'int*' else FILL[x.rstrip('*')])
            if kind in ('aggregate', 'window') and i == 0:
                f = ['i'] + f
            others.append(f)
        wrap = {'scalar': WRAP, 'aggregate': WRAP_AGG, 'window': WRAP_WINDOW,
                'table': WRAP_TABLE.replace('%COL%', col or '')}[kind]
        for combo in islice(product(*others), 12):
            args = list(combo)
            args.insert(pos, TEMPORAL_FROM_INT[form[pos][:-1]] if form[pos] != 'int*' else '{v}')
            call = '%s(%s)' % (_name(schema, name), ', '.join(args))
            q = wrap.replace('%CALL%', call)
            obs = []
            for b in (1, 2, 3):
                obs.append(eng.run([q.replace('{v}', str(b))]))
                if not obs[-1].ok:
                    break
            if len(obs) == 3 and live(obs):
                meas = {'scalar': FN_MEASURES, 'aggregate': FN_MEASURES, 'window': [('len', 0, 'len')],
                        'table': [('num', 0, 'num')]}[kind]
                return Slot('monetdb', 'function', name, q, small=(1, 2, 3), pos=pos,
                            meta={'call': call, 'argtype': argtype, 'size_like': kind != 'table',
                                  'measures': meas, 'oracles': ['wrap', 'monotonic']})
        return None

    def one(item):
        schema, name, kind, shape, argtypes, col = item
        # an analytic function's first 'any' parameter is its input column, which
        # some take implicitly in SQL (ntile(n) OVER ...): the call is also tried without it
        forms = [shape] + ([shape[1:]] if kind == 'window' and shape[0] == 'any' and len(shape) > 1 else [])
        res = []
        for pos, t in enumerate(shape):
            if not t.endswith('*'):
                continue
            for form in forms:
                p = pos - (len(shape) - len(form))
                s = first_live(schema, name, kind, form, p, argtypes[pos], col) if p >= 0 else None
                if s is not None:
                    res.append(s)
                    break
        return res
    slots = parallel_map(one, fns, workers)
    seen, out = set(), []
    for s in slots:                      # one slot per call, whatever overloads produced it
        if s.query not in seen:
            seen.add(s.query)
            out.append(s)
    return out


def setting_slots(eng):
    """Integer columns of sys.sessions that a one-argument sys.set<column>(int)
    procedure sets."""
    o = eng.run(["SELECT c.name FROM sys.columns c JOIN sys.tables t ON t.id = c.table_id "
                 "JOIN sys.schemas s ON s.id = t.schema_id "
                 "WHERE s.name = 'sys' AND t.name = 'sessions' AND c.type = 'int' ORDER BY c.number"])
    cols = [r[0].strip("'") for r in o.rows]
    o = eng.run(["SELECT f.name FROM sys.functions f JOIN sys.schemas s ON s.id = f.schema_id "
                 "JOIN sys.args a ON a.func_id = f.id AND a.inout = 1 "
                 "WHERE s.name = 'sys' AND f.type = 2 GROUP BY f.id, f.name "
                 "HAVING count(*) = 1 AND min(a.type) = 'int'"])
    procs = {r[0].strip("'") for r in o.rows}
    out = []
    for col in cols:
        if 'set' + col not in procs:
            continue
        out.append(Slot('monetdb', 'setting', col,
                        'SELECT %s FROM sys.sessions WHERE sessionid = sys.current_sessionid()' % col,
                        setup=('CALL sys.set%s({v})' % col,), small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# --------------------------------------------------------------- contexts ---
def accumulator_slots():
    out = []
    for typ, p, s in (('DECIMAL(38,0)', 38, 0), ('DECIMAL(18,0)', 18, 0), ('DECIMAL(38,10)', 38, 10),
                      ('BIGINT', 19, 0), ('INT', 10, 0), ('HUGEINT', 39, 0)):
        if typ == 'BIGINT':
            xs = [2**62, 2**63 - 1]
        elif typ == 'INT':
            xs = [2**30, 2**31 - 1]
        elif typ == 'HUGEINT':
            xs = [2**126, 2**127 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]
        for agg in ('SUM', 'AVG'):
            def prog(v, typ=typ, agg=agg):
                x, k = v.split('|')
                return ['CREATE TABLE {t}(id INT, c %s)' % typ,
                        'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                        'SELECT %s(c) FROM {t}' % agg]

            def expect(v, agg=agg):
                x, k = v.split('|')
                return str(Decimal(x) * int(k)) if agg == 'SUM' else str(Decimal(x))
            out.append(Slot('monetdb', 'accumulator', '%s %s' % (agg, typ), '', vtype='raw',
                            source='context:accumulator',
                            meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('CREATE TABLE {t}(id INT, a DECIMAL(38,6), b DECIMAL(38,6))',
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    # the generic widths, and every width from 31 to 40 around MonetDB's 38 digits
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30) + tuple(range(31, 41))]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot('monetdb', 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths']})]


def cast_slots():
    return [Slot('monetdb', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in ('TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'HUGEINT', 'REAL', 'DOUBLE', 'DECIMAL(38,4)')]


def temporal_cast_slots():
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    tpool = ["'12:00:00%s'" % f for f in V.FRACTIONS] + ["'23:59:59.9999999'"]
    out = []
    for k in (0, 3):
        out.append(Slot('monetdb', 'temporal-cast', 'TIMESTAMP(%d)' % k, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS TIMESTAMP(%d))' % k),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS TIMESTAMP(6)) AS TIMESTAMP(%d))' % k)},
                              'pool': pool, 'oracles': ['paths']}))
        out.append(Slot('monetdb', 'temporal-cast', 'TIME(%d)' % k, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS TIME(%d))' % k),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS TIME(6)) AS TIME(%d))' % k)},
                              'pool': tpool, 'oracles': ['paths']}))
    return out


NARROW_TYPES = [
    ('INT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'INT'),
    ('BIGINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'BIGINT'),
    ('SMALLINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'INT'),
    ('TINYINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'INT'),
    ('DECIMAL(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'DECIMAL(38,15)', 'DECIMAL(10,1)'),
    # a string literal compared with a DATE column is read as a DATE, so the
    # wider constant is written typed
    ('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
     ["TIMESTAMP '2020-01-02 12:00:00'", "TIMESTAMP '2020-01-02 00:00:00.5'",
      "TIMESTAMP '2020-01-02 23:59:59.999999'"], 'TIMESTAMP(6)', 'DATE'),
]
for _n in (0, 3):
    # rows written as MonetDB prints the type (TIMESTAMP(3) with '.000'), so the
    # exact reference's MIN/MAX text is the server's
    NARROW_TYPES.append(('TIMESTAMP(%d)' % _n,
                         ["'2020-01-01 00:00:0%d%s'" % (k, '.000' if _n else '') for k in range(4)],
                         ["TIMESTAMP '2020-01-01 00:00:01.%s'" % f
                          for f in ('4', '5', '49', '51', '45', '55', '4999', '5001', '0004', '0005')],
                         'TIMESTAMP(6)', 'DATETIME(%d)' % _n))
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']
INDEXES = {'index': 'CREATE ORDERED INDEX {t}_oi ON {t}(c)', 'imprints': 'CREATE IMPRINTS INDEX {t}_ii ON {t}(c)',
           'hash': 'CREATE INDEX {t}_hi ON {t}(c)'}


def _literal_of(v):
    """The literal inside a typed constant (TIMESTAMP '...')."""
    m = re.search(r"'[^']*'", v)
    return m.group() if m and not v.startswith("'") else v


def narrowing_slots():
    out = []
    for typ, rows, cons, wide, ref_typ in NARROW_TYPES:
        ptype = 'TIMESTAMP(6)' if typ.startswith(('DATE', 'TIMESTAMP')) else 'DECIMAL(38,15)'
        fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s)' % typ,
                   'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)))
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                param = 'CAST(? AS %s)' % ptype
                ppred = ('c BETWEEN %s AND %s' % (param, rows[-1])) if op == 'BETWEEN' else 'c %s %s' % (op, param)
                query = 'SELECT %s FROM {t} WHERE %s' % (o, pred('c'))
                paths = {'scan': ((), query)}
                for route, ddl in INDEXES.items():
                    paths[route] = ((ddl,), query)
                paths['widened'] = ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('CAST(c AS %s)' % wide)))
                # the parameter keeps the constant's own type (as MySQL's SET @k = ...
                # does); an untyped ? would take the column's type by design.
                # <LAST_PREPARE_ID> is MonetDB's test-runner placeholder, filled by the adapter
                paths['prepared'] = (('PREPARE SELECT %s FROM {t} WHERE %s' % (o, ppred),),
                                     'EXEC <LAST_PREPARE_ID>({v})')
                out.append(Slot('monetdb', 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(rt, rows, op, o, _literal_of(v))),
                                      'oracles': ['paths']}))
    return out


# ----------------------------------------------------------------- harvest ---
_SLT_HEAD = re.compile(r'^(statement|query)\b(.*)$')


def server_props(eng):
    """What a 'skipif'/'onlyif' condition of the suite tests on this server."""
    return {'has-hugeint'} if eng.run(['SELECT CAST(1 AS HUGEINT)']).ok else set()


def slt_records(path, props=frozenset({'has-hugeint'})):
    """(kind, header, sql) per record of a MonetDB sqllogictest file, as
    harvest.slt_records reads them (the SQL runs from the line after the
    header to '----' or a blank line), plus MonetDB's extensions: a record
    whose 'skipif X' holds or whose 'onlyif X' does not hold on this server is
    skipped, and so is a record after '@connection(...)', which runs on
    another session (what it does to this one depends on when that session
    commits). 'statement ok rowcount N' and 'statement error <state>!<text>'
    are read like their plain forms; 'restart' or 'reset' clears the state."""
    try:
        lines = open(path, errors='replace').read().split('\n')
    except OSError:
        return
    i, conds, other = 0, [], False
    while i < len(lines):
        ln = lines[i].rstrip()
        w = ln.split()
        if not w:
            conds, other = [], False
            i += 1
            continue
        if w[0] in ('skipif', 'onlyif') and len(w) > 1:
            conds.append((w[0], w[1]))
            i += 1
            continue
        if ln.startswith('@connection'):
            other = True
            i += 1
            continue
        if w[0] in ('restart', 'reset', 'reconnect', 'load'):
            yield ('reset', ln, '')
            i += 1
            continue
        m = _SLT_HEAD.match(ln)
        if not m:
            i += 1
            continue
        j = i + 1
        body = []
        while j < len(lines) and lines[j].strip() and lines[j].strip() != '----':
            body.append(lines[j])
            j += 1
        while j < len(lines) and lines[j].strip():          # skip expected output
            j += 1
        sql = '\n'.join(body).strip().rstrip(';').strip()
        skip = other or any((c == 'skipif' and x in props) or (c == 'onlyif' and x not in props) for c, x in conds)
        conds, other = [], False
        if not skip and sql and '${' not in sql:
            yield (m.group(1), m.group(2).strip(), sql)
        i = j + 1


def slt_file_records(path, props):
    """The records flattened for stmt.build: (sql, expected_error), a reset as
    ('', 'reset')."""
    out = []
    for kind, head, sql in slt_records(path, props):
        if kind == 'reset':
            out.append(('', 'reset'))
        elif kind == 'statement':
            out.append((sql, not head.startswith('ok')))
        else:
            out.append((sql, False))
    return out


def test_files(testdir):
    out = []
    for root, _, fs in os.walk(testdir):
        if os.path.basename(root) != 'Tests':
            continue
        out += [os.path.join(root, f) for f in fs if f.endswith('.test')]
    return sorted(out)


ISO = ('CREATE SCHEMA {t}', 'SET SCHEMA {t}')
STATE = re.compile(r'\s*(CREATE|INSERT|UPDATE|DELETE|DROP|ALTER|SET|TRUNCATE)\b', re.I)
STATE_DENY = re.compile(r'\b(USER|ROLE|SCHEMA|GRANT|REVOKE|COPY|REMOTE|REPLICA|LOADER|SERVER|AUTHORIZATION|'
                        r'PYTHON\d?|CALL|sys\.)\b', re.I)
QUERY_DENY = re.compile(r'\b(rand|random|now|uuid|sleep|current_\w+|local\w*time\w*|next\s+value|sys\.|tmp\.|'
                        r'information_schema|querylog\w*|sessions|storage\w*)\b|<LAST_PREPARE_ID>|\?', re.I)


def harvest_slots(testdir, props, per_key=6, limit=5000):
    dd, out = Deduper(per_key), []
    for path in test_files(testdir):
        rel = 'sql/test/' + os.path.relpath(path, testdir)
        state = []
        for kind, head, sql in slt_records(path, props):
            if kind == 'reset':
                state = []
                continue
            if kind == 'statement':
                if head.startswith('ok') and STATE.match(sql) and not STATE_DENY.search(sql):
                    state.append(sql)
                continue
            if not re.match(r'\s*(SELECT|WITH|VALUES)\b', sql, re.I) or QUERY_DENY.search(sql):
                continue
            for site in sites(sql):
                if DENY.match(site.fn.lower()):
                    continue
                if not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('monetdb', 'function', site.fn, site.template, fixture=ISO + tuple(state[-40:]),
                                small=(k, k + 1, k + 2), pos=site.argpos, source='harvest:' + rel,
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    # MonetDB 2015-2018 rejects CAST(x AS VARCHAR) without a length ("CHARACTER VARYING needs a mandatory
    # length specification"), which leaves almost no live catalog slot there; those releases render with CLOB
    global VALUE, WRAP, WRAP_AGG, WRAP_WINDOW
    if not eng.run([WRAP.replace('%CALL%', 'abs(1)')]).ok:
        VALUE, WRAP, WRAP_AGG, WRAP_WINDOW = (x.replace('AS VARCHAR)', 'AS CLOB)')
                                              for x in (VALUE, WRAP, WRAP_AGG, WRAP_WINDOW))
    slots = []
    if 'catalog' in sources:
        fns, nall = catalog_functions(eng)
        fs = function_slots(eng, fns, workers)
        log('monetdb catalog: %d functions (scalar, aggregate, window, table), %d calls with an integer '
            'parameter; live slots: %d' % (nall, len(fns), len(fs)))
        ss = setting_slots(eng)
        log('  setting slots: %d (%s)' % (len(ss), ', '.join(s.obj for s in ss)))
        slots += fs + ss
    if 'context' in sources:
        cs = accumulator_slots() + decimal_width_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        cs += _wide('monetdb')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    props = server_props(eng) if testdir else set()
    if 'harvest' in sources and testdir:
        hs = harvest_slots(testdir, props)
        log('  harvested slots from %s: %d' % (testdir, len(hs)))
        slots += hs
    if 'stmt' in sources and testdir:
        from . import stmt
        files = [('sql/test/' + os.path.relpath(p, testdir), slt_file_records(p, props)) for p in test_files(testdir)]
        slots += stmt.build(eng, 'monetdb', files, 'monetdb', workers, log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)
