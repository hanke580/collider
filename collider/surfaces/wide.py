"""Constant narrowing at binary widths, a context pattern shared by every engine.

The constant-narrowing context of each engine's own builder compares typed columns holding small values with
fractional constants (the rounding of a constant onto a column's type). The patterns here take the same routes with
the values the design is built on: constants at binary widths, written the ways a client writes them (a number, a string, a float, a folded expression), compared through =, <, > and IN, with columns of
32-bit, 64-bit, unsigned 64-bit and float type that hold values next to those widths; and a column cast to a
narrower type inside the predicate (TRY_CAST(c AS INT) > k), which an optimizer may unwrap.

Checker: the equivalence checker ('paths': every route must agree). An exact reference joins the routes only where SQL's semantics are
exact: an integer column against an integer constant (MySQL, PostgreSQL and the others compare an integer column
with an integer or decimal literal exactly). A float constant, a string constant or a float column is compared on
the engine's own routes only, since engines document different conversion rules there (MySQL compares a string with
a number as doubles), and the widened route, which compares exactly, is left out for them.
"""
from decimal import Decimal

from ..core import Slot

# constants at binary widths: both sides of the int32, uint32, double-mantissa, int64 and uint64 boundaries
INT_K = [2**31 - 1, 2**31, 2**32 - 1, 2**32, 2**32 + 1, 2**53 + 1, 2**63 - 1, 2**63, 2**63 + 1, 2**64 - 1, 2**64,
         -2**31, -2**31 - 1, -2**32, -2**32 - 1, -2**63, -2**63 - 1]

# column kinds and the values they hold: small values and the neighbours of the widths that fit the type
ROWS = {
    'i32': [-3, -2, -1, 0, 1, 2, 3, 2**31 - 1, -2**31],
    'i64': [-3, -2, -1, 0, 1, 2, 3, 2**31, 2**32, 2**53, 2**53 + 1, 2**63 - 1, -2**63],
    'u64': [0, 1, 2, 3, 2**31, 2**32, 2**53 + 1, 2**63, 2**64 - 1],
    'f64': [-3.0, -1.0, 0.0, 1.0, 3.0, 2.0**31, 2.0**53, 2.0**63, 1e19, -1e19],
    # timestamps next to the epoch, where a constant read as a tick count of -1 or 0 lands
    'dt': ["'1969-12-31 23:59:59'", "'1970-01-01 00:00:00'", "'1970-01-01 00:00:01'", "'2000-01-01 00:00:00'"],
}
FITS = {'i32': (-2**31, 2**31 - 1), 'i64': (-2**63, 2**63 - 1), 'u64': (0, 2**64 - 1)}
OPS = ['=', '<', '>']           # '=' also runs as IN (k): two spellings of one predicate must agree


def _row_sql(x):
    return repr(x) if isinstance(x, float) else str(x)


def _with_in(paths_fn, pred, exact, op):
    """The routes of a predicate; for '=' also every route spelled with IN (k)."""
    p = dict(paths_fn(pred, exact))
    if op == '=':
        for k, v in paths_fn(lambda col: _pred('IN', col), exact).items():
            p[k + '-in'] = v
    return p


def _ref(rows, op, k):
    k = Decimal(k)
    rs = [Decimal(r) for r in rows if r is not None]
    if op in ('=', 'IN'):
        n = sum(1 for r in rs if r == k)
    elif op == '<':
        n = sum(1 for r in rs if r < k)
    else:
        n = sum(1 for r in rs if r > k)
    return (str(n),)


def _pred(op, col):
    return '%s IN ({v})' % col if op == 'IN' else '%s %s {v}' % (col, op)


def constants(lit, folded=()):
    """(form, spelling, value) for every width constant; lit(form, k) gives the engine's spelling or None."""
    out = []
    for form in ('num', 'str', 'float'):
        for k in INT_K:
            sp = lit(form, k)
            if sp is not None:
                out.append((form, sp, k))
    for sp, k in folded:
        out.append(('folded', sp, k))
    return out


def slots(engine, spell, fixture_fn, paths_fn, lit, folded=(), kinds=('i32', 'i64', 'u64', 'f64', 'dt'),
          narrow_cast=None, source='context:constant-narrowing-wide'):
    """spell: {kind: column type}; fixture_fn(typ, rows_sql) -> fixture; paths_fn(pred, exact) -> {route: (setup,
    query)} where pred(col) is the predicate with {v} and exact says whether the widened route belongs;
    narrow_cast(col) -> the engine's TRY_CAST of col to a 32-bit integer, or None."""
    out = []
    cons = constants(lit, folded)
    for kind in kinds:
        typ = spell.get(kind)
        if not typ:
            continue
        rows = ROWS[kind]
        fixture = fixture_fn(typ, [_row_sql(r) for r in rows])
        for form in sorted({c[0] for c in cons}):
            if kind == 'dt' and form != 'num':
                continue                       # a timestamp column against integer constants only
            pool = [sp for f, sp, _ in cons if f == form] + (['-1', '0', '1'] if kind == 'dt' else [])
            val = {sp: k for f, sp, k in cons if f == form}
            exact = form in ('num', 'folded') and kind not in ('f64', 'dt')
            for op in OPS:
                paths = _with_in(paths_fn, lambda col, op=op: _pred(op, col), exact, op)
                if len(paths) < 2 and not exact:
                    continue                   # one route and no reference: nothing to compare
                meta = {'paths': paths, 'pool': pool, 'op': op, 'out': 'count(*)', 'form': form,
                        'oracles': ['paths']}
                if exact:
                    meta['expect'] = (lambda v, rows=rows, op=op, val=val: _ref(rows, op, val[v]))
                out.append(Slot(engine, 'narrowing-wide', '%s %s %s' % (typ, op, form), '', vtype='raw',
                                fixture=fixture, source=source, meta=meta))
            # an IN list of two: the constant and -1, in both orders; two literals of a list must not collide (an
            # unsigned 2^64 - 1 and -1 share their 64 bits)
            if form in ('num', 'folded') and kind != 'dt':
                p2 = {}
                for order, spell2 in (('', '%s IN (-1, {v})'), ('-rev', '%s IN ({v}, -1)')):
                    for k, v in paths_fn(lambda col, sp=spell2: sp % col, exact).items():
                        p2[k + '-in2' + order] = v
                meta = {'paths': p2, 'pool': pool, 'op': 'IN2', 'out': 'count(*)', 'form': form, 'oracles': ['paths']}
                if exact:
                    meta['expect'] = (lambda v, rows=rows, val=val: (str(sum(1 for r in rows if r is not None and
                                                                             Decimal(r) in (Decimal(val[v]), -1))),))
                out.append(Slot(engine, 'narrowing-wide', '%s IN (-1, k) %s' % (typ, form), '', vtype='raw',
                                fixture=fixture, source=source, meta=meta))
        # a column cast to a 32-bit integer inside the predicate, against the same cast in a projection: a rewrite
        # that unwraps the cast (TRY_CAST(c AS INT) > k as c > k) keeps rows whose value does not fit
        if narrow_cast and kind in ('i64', 'u64'):
            lo, hi = FITS['i32']
            fitted = [r if lo <= r <= hi else None for r in rows]
            cast = narrow_cast('c')
            if cast:
                for op in OPS + ['IN']:
                    pool = [lit('num', k) for k in INT_K if lit('num', k) is not None] + ['0', '2', '-2']
                    paths = {
                        'predicate': ((), 'SELECT count(*) FROM {t} WHERE %s' % _pred(op, cast)),
                        'projected': ((), 'SELECT count(*) FROM (SELECT %s AS x FROM {t}) s WHERE %s'
                                      % (cast, _pred(op, 'x'))),
                    }
                    out.append(Slot(engine, 'narrowing-cast', '%s %s' % (typ, op), '', vtype='raw', fixture=fixture,
                                    source=source,
                                    meta={'paths': paths, 'pool': pool, 'op': op, 'out': 'count(*)',
                                          'expect': (lambda v, fitted=fitted, op=op: _ref(fitted, op, int(v))),
                                          'oracles': ['paths']}))
    return out


# ---------------------------------------------------------------- engines ----
# The routes of each engine's own constant-narrowing context, with the same hints and the same parameter rules.
I64 = (-2**63, 2**63 - 1)
U64 = (0, 2**64 - 1)


def _lit_fn(num_range=None, float_fmt='%dE0', str_ok=True):
    """num_range: the integer constants an engine reads exactly (None: every one; a literal past it may become a
    float, so it is not offered as an exact number); float_fmt: the engine's float spelling of an integer."""
    def lit(form, k):
        if form == 'num':
            if num_range and not (num_range[0] <= k <= num_range[1]):
                return None
            return str(k)
        if form == 'str':
            return "'%d'" % k if str_ok else None
        return float_fmt % k if float_fmt else None
    return lit


def _values(rows):
    return ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows))


def mysql():
    def fixture(typ, rows):
        return ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s, KEY ic(c))' % typ,
                'INSERT INTO {t}(id, c) VALUES ' + _values(rows))

    def paths(pred, exact):
        p = {'scan': ((), 'SELECT count(*) FROM {t} IGNORE INDEX (ic) WHERE %s' % pred('c')),
             'index': ((), 'SELECT count(*) FROM {t} FORCE INDEX (ic) WHERE %s' % pred('c')),
             'prepared': (('SET @k = {v}', "PREPARE wbt_s FROM 'SELECT count(*) FROM {t} WHERE %s'"
                           % pred('c').replace('{v}', '?').replace("'", "''")), 'EXECUTE wbt_s USING @k')}
        if exact:
            p['widened'] = ((), 'SELECT count(*) FROM {t} IGNORE INDEX (ic) WHERE %s' % pred('CAST(c AS DECIMAL(65,0))'))
        return p
    folded = [('(~0)', 2**64 - 1), ('(~0 >> 1)', 2**63 - 1), ('(1 << 63)', 2**63), ('(1 << 32)', 2**32),
              ('CAST(-1 AS UNSIGNED)', 2**64 - 1), ('(-1 | 0)', 2**64 - 1), ('(0 - 2147483648)', -2**31)]
    out = slots('mysql', {'i32': 'INT', 'i64': 'BIGINT', 'u64': 'BIGINT UNSIGNED', 'f64': 'DOUBLE'},
                fixture, paths, _lit_fn(), folded=folded)
    for s in out:
        # MySQL, MariaDB and TiDB answer these alike on small constants: compare them on the large ones
        s.meta['oracles'] = ['paths', 'siblings']
        s.meta['sibling_small'] = ['0', '1', '3']
        s.meta['sibling_paths'] = ['scan']
    out += bool_slots('mysql', ('CREATE TABLE {t}(id INT PRIMARY KEY, c INT)',
                                'INSERT INTO {t} VALUES (1, 0), (2, 1), (3, 2), (4, 3), (5, 4)'),
                      {'table': 'SELECT count(*) FROM {t} WHERE {v} AND c >= 0'})
    out += column_constant_slots('mysql', ('DROP TABLE IF EXISTS {t}',) + ('CREATE TABLE {t}(c BIGINT)', 'INSERT INTO {t} VALUES ({v})'),
                                 lambda c: "DATE_ADD(DATE '1970-01-01', INTERVAL %s DAY)" % c,
                                 const='CAST({v} AS SIGNED)')
    out += float_accumulator_slots('mysql', ('CREATE TABLE {t}(id INT, c DOUBLE)',))
    out += schema_folded_slots()
    out += unification_slots('mysql', [('INT UNSIGNED', 'INT', 2**32 - 1), ('BIGINT UNSIGNED', 'BIGINT', 2**64 - 1)],
                             lambda ut, st: ('DROP TABLE IF EXISTS {t}', 'DROP TABLE IF EXISTS {t2}',
                                             'CREATE TABLE {t}(u %s)' % ut, 'CREATE TABLE {t2}(i %s)' % st,
                                             'INSERT INTO {t} VALUES ({v})', 'INSERT INTO {t2} VALUES (-1)'))
    return out


def cockroach():
    def fixture(typ, rows):
        return ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s, INDEX ic (c))' % typ,
                'INSERT INTO {t}(id, c) VALUES ' + _values(rows))

    def paths(pred, exact):
        p = {'scan': ((), 'SELECT count(*) FROM {t}@primary WHERE %s' % pred('c')),
             'index': ((), 'SELECT count(*) FROM {t}@ic WHERE %s' % pred('c'))}
        if exact:
            p['widened'] = ((), 'SELECT count(*) FROM {t}@primary WHERE %s' % pred('CAST(c AS DECIMAL)'))
            p['prepared'] = (('DEALLOCATE ALL', 'PREPARE wbt_s (DECIMAL) AS SELECT count(*) FROM {t} WHERE %s'
                              % pred('c').replace('{v}', '$1')), 'EXECUTE wbt_s({v})')
        return p
    return slots('cockroach', {'i32': 'INT4', 'i64': 'INT8', 'f64': 'FLOAT8'}, fixture, paths,
                 _lit_fn(float_fmt='%d::FLOAT8')) + \
        column_constant_slots('cockroach', ('DROP TABLE IF EXISTS {t}',) + ('CREATE TABLE {t}(c INT8)', 'INSERT INTO {t} VALUES ({v})'),
                              lambda c: "DATE '1970-01-01' + %s" % c) + \
        float_accumulator_slots('cockroach', ('DROP TABLE IF EXISTS {t}', 'CREATE TABLE {t}(id INT, c FLOAT8)')) + \
        type_param_slots('cockroach', ('DROP TABLE IF EXISTS {t}', 'CREATE TABLE {t}(c VARCHAR({v}))'),
                         "SELECT character_maximum_length FROM information_schema.columns "
                         "WHERE table_name = '{t}' AND column_name = 'c'")


def clickhouse():
    """No index hints: the same rows in a Memory table and in a MergeTree table ordered by the column (whose
    primary key the predicate can use)."""
    def fixture(typ, rows):
        v = _values(rows)
        return ('CREATE TEMPORARY TABLE {t} (id Int32, c %s) ENGINE = Memory' % typ,
                'INSERT INTO {t} (id, c) VALUES ' + v,
                'DROP TABLE IF EXISTS {t2}',
                'CREATE TABLE {t2} (id Int32, c %s) ENGINE = MergeTree ORDER BY c' % typ,
                'INSERT INTO {t2} (id, c) VALUES ' + v)

    def paths(pred, exact):
        p = {'memory': ((), 'SELECT count() FROM {t} WHERE %s' % pred('c')),
             'mergetree': ((), 'SELECT count() FROM {t2} WHERE %s' % pred('c'))}
        if exact:
            p['widened'] = ((), 'SELECT count() FROM {t} WHERE %s' % pred('CAST(c AS Decimal(38,0))'))
        return p
    out = slots('clickhouse', {'i32': 'Int32', 'i64': 'Int64', 'u64': 'UInt64', 'f64': 'Float64',
                               'dt': "DateTime64(0, 'UTC')"}, fixture, paths,
                _lit_fn(num_range=(-2**63, 2**64 - 1), float_fmt='toFloat64(%d)'),
                narrow_cast=lambda col: "accurateCastOrNull(%s, 'Int32')" % col)
    out += bool_slots('clickhouse', ('CREATE TEMPORARY TABLE {t} (id Int32, c Int32) ENGINE = Memory',
                                     'INSERT INTO {t} VALUES (1, 0), (2, 1), (3, 2), (4, 3), (5, 4)',
                                     'DROP TABLE IF EXISTS {t2}',
                                     'CREATE TABLE {t2} (id Int32, c Int32) ENGINE = MergeTree ORDER BY c',
                                     'INSERT INTO {t2} VALUES (1, 0), (2, 1), (3, 2), (4, 3), (5, 4)'),
                      {'memory': 'SELECT count() FROM {t} WHERE {v} AND c >= 0',
                       'mergetree': 'SELECT count() FROM {t2} WHERE {v} AND c >= 0'})
    for s in out:
        s.meta['cleanup'] = ['DROP TABLE IF EXISTS {t2}']
    out += float_accumulator_slots('clickhouse', ('CREATE TEMPORARY TABLE {t} (id Int32, c Float64) ENGINE = Memory',))
    out += unification_slots('clickhouse', [('UInt32', 'Int32', 2**32 - 1), ('UInt64', 'Int64', 2**64 - 1)],
                             lambda ut, st: ('CREATE TEMPORARY TABLE {t} (u %s) ENGINE = Memory' % ut,
                                             'CREATE TEMPORARY TABLE {t2} (i %s) ENGINE = Memory' % st,
                                             'INSERT INTO {t} VALUES ({v})', 'INSERT INTO {t2} VALUES (-1)'))
    for fn in ('toDate', 'toDate32'):
        out += column_constant_slots('clickhouse', ('CREATE TEMPORARY TABLE {t} (c Int64) ENGINE = Memory',
                                                    'INSERT INTO {t} VALUES ({v})'),
                                     lambda c, fn=fn: "addDays(%s('1970-01-01'), %s)" % (fn, c))
    return out


def datafusion():
    def fixture(typ, rows):
        return ('CREATE TABLE {t}(id INT, c %s)' % typ, 'INSERT INTO {t}(id, c) VALUES ' + _values(rows))

    def paths(pred, exact):
        p = {'scan': ((), 'SELECT count(*) FROM {t} WHERE %s' % pred('c'))}
        if exact:
            p['widened'] = ((), 'SELECT count(*) FROM {t} WHERE %s' % pred('CAST(c AS DECIMAL(38,0))'))
            p['prepared'] = (('PREPARE wbt_s(DECIMAL(38,0)) AS SELECT count(*) FROM {t} WHERE %s'
                              % pred('c').replace('{v}', '$1'),), 'EXECUTE wbt_s({v})')
        return p
    return coarse_temporal_slots('datafusion', 'TIMESTAMP', 'TIMESTAMP(3)', "TIMESTAMP '%s'") + \
        coarse_temporal_arrow_slots() + \
        float_accumulator_slots('datafusion', ('CREATE TABLE {t}(id INT, c DOUBLE)',)) + \
        slots('datafusion', {'i32': 'INT', 'i64': 'BIGINT', 'u64': 'BIGINT UNSIGNED', 'f64': 'DOUBLE'},
                 fixture, paths, _lit_fn(num_range=(-2**63, 2**64 - 1), float_fmt='CAST(%d AS DOUBLE)'),
                 narrow_cast=lambda col: 'TRY_CAST(%s AS INT)' % col)


def databend():
    def fixture(typ, rows):
        return (('CREATE OR REPLACE TABLE {t}(id INT, c %s)' % typ, 'INSERT INTO {t}(id, c) VALUES ' + _values(rows),
                 'CREATE OR REPLACE TABLE {t2}(id INT, c %s)' % typ) +
                tuple('INSERT INTO {t2}(id, c) VALUES (%d, %s)' % (i, r) for i, r in enumerate(rows)))

    def paths(pred, exact):
        p = {'scan': ((), 'SELECT count(*) FROM {t} WHERE %s' % pred('c')),
             'pruned': ((), 'SELECT count(*) FROM {t2} WHERE %s' % pred('c'))}
        if exact:
            p['widened'] = ((), 'SELECT count(*) FROM {t} WHERE %s' % pred('CAST(c AS DECIMAL(38,0))'))
        return p
    out = slots('databend', {'i32': 'INT32', 'i64': 'INT64', 'u64': 'UINT64', 'f64': 'DOUBLE'}, fixture, paths,
                _lit_fn(num_range=(-2**63, 2**64 - 1), float_fmt='%d::DOUBLE'),
                narrow_cast=lambda col: 'TRY_CAST(%s AS INT32)' % col)
    for s in out:
        s.meta['fresh'] = True
        s.meta['cleanup'] = ['DROP TABLE IF EXISTS {t}', 'DROP TABLE IF EXISTS {t2}']
    out += unification_slots('databend', [('UINT32', 'INT32', 2**32 - 1), ('UINT64', 'INT64', 2**64 - 1)],
                             lambda ut, st: ('CREATE OR REPLACE TABLE {t}(u %s)' % ut,
                                             'CREATE OR REPLACE TABLE {t2}(i %s)' % st,
                                             'INSERT INTO {t} VALUES ({v})', 'INSERT INTO {t2} VALUES (-1)'))
    out += float_accumulator_slots('databend', ('CREATE OR REPLACE TABLE {t}(id INT, c DOUBLE)',),
                                   cleanup=('DROP TABLE IF EXISTS {t}',))
    out += column_constant_slots('databend', ('CREATE OR REPLACE TABLE {t}(c INT64)', 'INSERT INTO {t} VALUES ({v})'),
                                 lambda c: "add_days(to_date('1970-01-01'), %s)" % c,
                                 cleanup=('DROP TABLE IF EXISTS {t}',))
    # a 32-bit NOT NULL column added to a date with +: the optimizer folds over the column type's whole range
    # (Databend v1.2.927: every row 0001-01-01, #20134)
    out += column_constant_slots('databend', ('CREATE OR REPLACE TABLE {t}(c INT NOT NULL)', 'INSERT INTO {t} VALUES ({v})'),
                                 lambda c: "DATE '1970-01-01' + CAST(%s AS BIGINT)" % c,
                                 cleanup=('DROP TABLE IF EXISTS {t}',), const='{v}', name='date + INT NOT NULL')
    return out


def duckdb():
    no_index = ('SET index_scan_percentage = 0', 'SET index_scan_max_count = 0')
    force_index = ('SET index_scan_percentage = 1.0', 'SET index_scan_max_count = 1000000')

    def fixture(typ, rows):
        return ('CREATE TABLE {t}(id INTEGER PRIMARY KEY, c %s)' % typ, 'CREATE INDEX {t}_ic ON {t}(c)',
                'INSERT INTO {t}(id, c) VALUES ' + _values(rows))

    def paths(pred, exact):
        p = {'scan': (no_index, 'SELECT count(*) FROM {t} WHERE %s' % pred('c')),
             'index': (force_index, 'SELECT count(*) FROM {t} WHERE %s' % pred('c'))}
        if exact:
            p['widened'] = (no_index, 'SELECT count(*) FROM {t} WHERE %s' % pred('CAST(c AS HUGEINT)'))
            p['prepared'] = (('PREPARE wbt_s AS SELECT count(*) FROM {t} WHERE %s' % pred('c').replace('{v}', '$1'),),
                             'EXECUTE wbt_s({v})')
        return p
    return slots('duckdb', {'i32': 'INTEGER', 'i64': 'BIGINT', 'u64': 'UBIGINT', 'f64': 'DOUBLE'}, fixture, paths,
                 _lit_fn(float_fmt='%d::DOUBLE'), narrow_cast=lambda col: 'TRY_CAST(%s AS INTEGER)' % col) + \
        coarse_temporal_slots('duckdb', 'TIMESTAMP_NS', 'TIMESTAMP_MS', "TIMESTAMP_MS '%s'") + \
        unification_slots('duckdb', [('UINTEGER', 'INTEGER', 2**32 - 1), ('UBIGINT', 'BIGINT', 2**64 - 1)],
                          lambda ut, st: ('CREATE TABLE {t}(u %s)' % ut, 'CREATE TABLE {t2}(i %s)' % st,
                                          'INSERT INTO {t} VALUES ({v})', 'INSERT INTO {t2} VALUES (-1)')) + \
        bool_slots('duckdb', ('CREATE TABLE {t}(id INTEGER, c INTEGER)',
                              'INSERT INTO {t} VALUES (1, 0), (2, 1), (3, 2), (4, 3), (5, 4)'),
                   {'table': 'SELECT count(*) FROM {t} WHERE CAST({v} AS BOOLEAN) AND c >= 0'}) + \
        column_constant_slots('duckdb', ('CREATE TABLE {t}(c BIGINT)', 'INSERT INTO {t} VALUES ({v})'),
                              lambda c: "DATE '1970-01-01' + CAST(%s AS INTEGER)" % c) + \
        float_accumulator_slots('duckdb', ('CREATE TABLE {t}(id INTEGER, c DOUBLE)',))


def materialize():
    def fixture(typ, rows):
        v = _values(rows)
        return ('CREATE TABLE {t}(id INT, c %s)' % typ, 'CREATE INDEX {t}_ic ON {t} (c)',
                'INSERT INTO {t}(id, c) VALUES ' + v, 'CREATE TABLE {t2}(id INT, c %s)' % typ,
                'INSERT INTO {t2}(id, c) VALUES ' + v)

    def paths(pred, exact):
        p = {'scan': ((), 'SELECT count(*) FROM {t2} WHERE %s' % pred('c')),
             'index': ((), 'SELECT count(*) FROM {t} WHERE %s' % pred('c'))}
        if exact:
            p['widened'] = ((), 'SELECT count(*) FROM {t2} WHERE %s' % pred('CAST(c AS numeric)'))
            p['prepared'] = (('PREPARE wbt_s AS SELECT count(*) FROM {t} WHERE %s'
                              % pred('c').replace('{v}', '$1::numeric'),), 'EXECUTE wbt_s({v})')
        return p
    return slots('materialize', {'i32': 'int4', 'i64': 'int8', 'u64': 'uint8', 'f64': 'float8'}, fixture, paths,
                 _lit_fn(float_fmt='%d::float8')) + \
        column_constant_slots('materialize', ('DROP TABLE IF EXISTS {t}',) + ('CREATE TABLE {t}(c int8)', 'INSERT INTO {t} VALUES ({v})'),
                              lambda c: "DATE '1970-01-01' + (%s)::int4" % c) + \
        float_accumulator_slots('materialize', ('CREATE TABLE {t}(id INT, c float8)',))


def monetdb():
    from .monetdb import INDEXES

    def fixture(typ, rows):
        return ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s)' % typ, 'INSERT INTO {t}(id, c) VALUES ' + _values(rows))

    def paths(pred, exact):
        q = 'SELECT count(*) FROM {t} WHERE %s' % pred('c')
        p = {'scan': ((), q)}
        for route, ddl in INDEXES.items():
            p[route] = ((ddl,), q)
        if exact:
            p['widened'] = ((), 'SELECT count(*) FROM {t} WHERE %s' % pred('CAST(c AS DECIMAL(38,0))'))
        return p
    return slots('monetdb', {'i32': 'INT', 'i64': 'BIGINT', 'f64': 'DOUBLE'}, fixture, paths,
                 _lit_fn(num_range=I64, float_fmt='CAST(%d AS DOUBLE)')) + \
        type_param_slots('monetdb', ('CREATE TABLE {t}(c VARCHAR({v}))',),
                         "SELECT c.type_digits FROM sys.columns c JOIN sys.tables t ON t.id = c.table_id "
                         "WHERE t.name = '{t}' AND c.name = 'c'")


def postgres():
    """PostgreSQL's builder has no constant-narrowing context of its own (its contexts are the access-method
    neutrality fixtures); the routes are a sequential scan and an index scan, forced by the planner settings."""
    seq = ('SET LOCAL enable_indexscan = off', 'SET LOCAL enable_bitmapscan = off', 'SET LOCAL enable_indexonlyscan = off')
    idx = ('SET LOCAL enable_seqscan = off',)

    def fixture(typ, rows):
        return ('CREATE TABLE {t}(id int PRIMARY KEY, c %s)' % typ, 'CREATE INDEX ON {t}(c)',
                'INSERT INTO {t}(id, c) VALUES ' + _values(rows), 'ANALYZE {t}')

    def paths(pred, exact):
        p = {'scan': (seq, 'SELECT count(*) FROM {t} WHERE %s' % pred('c')),
             'index': (idx, 'SELECT count(*) FROM {t} WHERE %s' % pred('c'))}
        if exact:
            p['widened'] = (seq, 'SELECT count(*) FROM {t} WHERE %s' % pred('c::numeric'))
        return p
    return slots('postgres', {'i32': 'int4', 'i64': 'int8', 'f64': 'float8'}, fixture, paths,
                 _lit_fn(float_fmt='%d::float8')) + \
        column_constant_slots('postgres', ('CREATE TABLE {t}(c int8)', 'INSERT INTO {t} VALUES ({v})'),
                              lambda c: "DATE '1970-01-01' + (%s)::int4" % c) + \
        float_accumulator_slots('postgres', ('CREATE TABLE {t}(id int, c float8)',))


def sqlite():
    """SQLite's builder has no constant-narrowing context of its own; the routes are NOT INDEXED and INDEXED BY."""
    def fixture(typ, rows):
        return ('CREATE TABLE {t}(id INTEGER PRIMARY KEY, c %s)' % typ, 'CREATE INDEX {t}_ic ON {t}(c)',
                'INSERT INTO {t}(id, c) VALUES ' + _values(rows))

    def paths(pred, exact):
        return {'scan': ((), 'SELECT count(*) FROM {t} NOT INDEXED WHERE %s' % pred('c')),
                'index': ((), 'SELECT count(*) FROM {t} INDEXED BY {t}_ic WHERE %s' % pred('c'))}
    return slots('sqlite', {'i64': 'INTEGER', 'f64': 'REAL'}, fixture, paths,
                 _lit_fn(num_range=I64, float_fmt='%d.0')) + \
        bool_slots('sqlite', ('CREATE TABLE {t}(id INTEGER PRIMARY KEY, c INTEGER)',
                              'INSERT INTO {t} VALUES (1, 0), (2, 1), (3, 2), (4, 3), (5, 4)'),
                   {'table': 'SELECT count(*) FROM {t} WHERE {v} AND c >= 0'}) + \
        column_constant_slots('sqlite', ('CREATE TABLE {t}(c INTEGER)', 'INSERT INTO {t} VALUES ({v})'),
                              lambda c: "date('1970-01-01', (%s) || ' days')" % c) + \
        rowid_slots() + page_write_slots()


def schema_folded_slots():
    """MySQL family: a constant that only the schema makes constant: k | (c IS NULL) on a NOT NULL column folds
    to k in the optimizer (range access) but is evaluated per row elsewhere, so the two may give k other types
    (MariaDB MDEV-39445: (-1 | (c IS NULL)) < c answers 5 rows by a scan and 0 by the unique index). Routes: a scan, the
    index, a derived table."""
    consts = [('(-1 | (c IS NULL))', 2**64 - 1), ('((1 << 63) | (c IS NULL))', 2**63),
              ('((1 << 32) | (c IS NULL))', 2**32), ('(2147483648 | (c IS NULL))', 2**31),
              ('(-2147483649 + (c IS NULL))', -2**31 - 1)]
    out = []
    for kind, typ in (('i64', 'BIGINT'), ('u64', 'BIGINT UNSIGNED'), ('f64', 'DOUBLE')):
        rows = sorted({r for r in ROWS[kind] if r is not None})
        fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s NOT NULL, UNIQUE KEY ic(c))' % typ,
                   'INSERT INTO {t}(id, c) VALUES ' + _values([_row_sql(r) for r in rows]))
        for op in OPS:
            pred = _pred(op, 'c')
            paths = {'scan': ((), 'SELECT count(*) FROM {t} IGNORE INDEX (ic) WHERE %s' % pred),
                     'index': ((), 'SELECT count(*) FROM {t} FORCE INDEX (ic) WHERE %s' % pred),
                     'derived': ((), 'SELECT count(*) FROM (SELECT (%s) AS p FROM {t}) s WHERE p' % pred)}
            out.append(Slot('mysql', 'narrowing-wide', '%s %s schema-folded' % (typ, op), '', vtype='raw',
                            fixture=fixture, source='context:constant-narrowing-wide',
                            meta={'paths': paths, 'pool': [sp for sp, _ in consts], 'op': op, 'out': 'count(*)',
                                  'form': 'schema-folded', 'oracles': ['paths', 'siblings'],
                                  'sibling_small': ['0', '1', '3'], 'sibling_paths': ['scan']}))
    return out


def page_write_slots():
    """A write keyed by a page number, through SQLite's page table: page 3 copied to page k, the pages read
    back. A page number past 2^32 - 2 must be refused, not written to page k mod 2^32. (The suite writes page data
    only through TCL variables bound in a loop; its one literal write, VALUES(2, NULL), truncates the file.)"""
    fixture = ('CREATE TABLE {t}(a)',) + tuple("INSERT INTO {t} VALUES (printf('%%.3000c', '%s'))" % c for c in 'abcd')
    q = "SELECT group_concat(pgno || ':' || hex(substr(data, 1, 12)), ',') FROM sqlite_dbpage"
    return [Slot('sqlite', 'vtab-write', 'sqlite_dbpage pgno', q,
                 setup=('INSERT INTO sqlite_dbpage(pgno, data) SELECT {v}, data FROM sqlite_dbpage WHERE pgno = 3',),
                 fixture=fixture, small=(2, 3, 4), vtype='int', source='context:page-write',
                 meta={'oracles': ['wrap', 'monotonic'], 'measures': [('len', 0, 'len')]})]


def rowid_slots():
    """The rowid of SQLite as the key: a seek (id OP k) against a scan (+id OP k), with the width constants
    as integers and as reals (a REAL key of -2^63 must find the row whose rowid is -2^63)."""
    rows = ROWS['i64']
    fixture = ('CREATE TABLE {t}(id INTEGER PRIMARY KEY, c INTEGER)',
               'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %d)' % (r, i) for i, r in enumerate(rows)))
    lit = _lit_fn(num_range=I64, float_fmt='%d.0')
    out = []
    for form in ('num', 'float'):
        pool = [sp for f, sp, _ in constants(lit) if f == form]
        val = {sp: k for f, sp, k in constants(lit) if f == form}
        for op in OPS + ['IN']:
            meta = {'paths': {'seek': ((), 'SELECT count(*) FROM {t} WHERE %s' % _pred(op, 'id')),
                              'scan': ((), 'SELECT count(*) FROM {t} WHERE %s' % _pred(op, '+id'))},
                    'pool': pool, 'op': op, 'out': 'count(*)', 'form': form, 'oracles': ['paths']}
            if form == 'num':
                meta['expect'] = (lambda v, op=op, val=val: _ref(rows, op, val[v]))
            out.append(Slot('sqlite', 'narrowing-wide', 'rowid %s %s' % (op, form), '', vtype='raw', fixture=fixture,
                            source='context:constant-narrowing-wide', meta=meta))
    return out


# ------------------------------------------------- casts to single precision ----
F32_NAMES = {'FLOAT4', 'REAL', 'FLOAT', 'FLOAT32', 'Float32', 'float4', 'real'}


def _f32(x):
    import struct
    try:
        return struct.unpack('<f', struct.pack('<f', x))[0]
    except (OverflowError, struct.error):
        return None


def float32_exact(cs):
    """A cast of a double to a single-precision type must give the double rounded to float32 (the exact
    reference of the accumulators, applied to the cast context): 2^24 + 1 cast to FLOAT4 must read 16777216, not
    16777217. Subnormals are left out (engines may flush them to zero by design)."""
    from .. import values as V
    pool = [x for x in V.FLOAT_POOL if x == 0.0 or V.FLT_MIN_NORMAL <= abs(x) <= V.FLT_MAX]
    for s in cs:
        if s.surface != 'cast':
            continue
        target = s.obj.split('->')[-1].strip()
        if target not in F32_NAMES:
            continue
        ors = list(s.meta.get('oracles') or ['monotonic'])
        if 'exact' not in ors:
            ors.append('exact')
        s.meta['oracles'] = ors
        s.meta['pool'] = pool
        s.meta['expect'] = lambda v: (repr(_f32(v)) if _f32(v) is not None else None)
        s.meta['float_compare'] = 'f32'
    return cs


# ------------------------------------------------- an integer as a boolean ----
def bool_slots(engine, fixture, table_queries):
    """An integer used as a boolean operand (WHERE k AND c >= 0). A narrowing that keeps the low byte reads
    256 as false: with the bases 0, 1 and 2 the collision checker sees f(0) = f(256). table_queries: {route: query} with {v}."""
    out = []
    for route, q in table_queries.items():
        out.append(Slot(engine, 'bool-operand', route, q, fixture=fixture, small=(0, 1, 2), vtype='int',
                        source='context:bool-operand', meta={'oracles': ['wrap'], 'kind': 'int'}))
    return out


# ------------------------------------------- a stored value against a constant ----
DAYS_POOL = [str(x) for x in (2932896, 2932897, 2932895, -719162, -719163, 65535, 65536, 2**15 - 1, 2**15,
                              120529, 120530, 2**31 - 1, 2**31, -2**31, -2**31 - 1, 2**32, 2**53, 2**63 - 1, -2**63)]


def column_constant_slots(engine, make_table, expr, cleanup=(), const='CAST({v} AS BIGINT)', name='date + integer'):
    """An integer added to a date, once from a stored column and once as a constant. Days past the end of
    the date range (9999-12-31 is day 2932896 from 1970-01-01, a 16-bit day count ends at 65535) must give the same
    answer on both routes; an optimizer that folds the expression over the column's statistics may not."""
    paths = {'column': (make_table, 'SELECT %s FROM {t}' % expr('c')),
             'constant': ((), 'SELECT %s' % expr(const))}
    meta = {'paths': paths, 'pool': list(DAYS_POOL), 'oracles': ['paths']}
    if cleanup:
        meta['cleanup'] = list(cleanup)
    out = [Slot(engine, 'column-constant', name, '', vtype='raw', source='context:column-constant',
                meta=meta)]
    # the value stored with two small ones in the same block: an optimizer that folds the expression over the
    # column's range [0, k] gives every row the answer of the range's end (Databend #20134: every row 0001-01-01)
    ins = [x for x in make_table if '{v}' in x]
    if ins:
        table3 = tuple(x.replace('({v})', '(0), (1), ({v})') if '{v}' in x else x for x in make_table)
        rows = ' UNION ALL '.join('SELECT %s AS k, %s AS x' % (k, expr(const.replace('{v}', k))) for k in ('0', '1'))
        paths3 = {'column': (table3, 'SELECT c, %s FROM {t} ORDER BY c' % expr('c')),
                  'constant': ((), 'SELECT k, x FROM (%s UNION ALL SELECT {v} AS k, %s AS x) s ORDER BY k'
                               % (rows, expr(const)))}
        meta3 = dict(meta, paths=paths3, pool=[x for x in DAYS_POOL if not x.startswith('-')])
        out.append(Slot(engine, 'column-constant', name + ', three rows', '', vtype='raw',
                        source='context:column-constant', meta=meta3))
    return out


# ------------------------------------------------------- SUM over doubles ----
FLOAT_SUM_X = [1e15, 2.0**53, 2.0**63, 2.0**64, 1e19, 1e31, 2.0**103, 1e38, 3.4028234663852886e38, 1e100, 1e300]


def float_accumulator_slots(engine, create, cleanup=()):
    """The exact SUM of the accumulators, over a double column: k copies of a large finite double must
    sum to k times it (within the float tolerance), or overflow to an error, NULL or infinity. An accumulator kept
    in a scaled integer saturates instead."""
    pool = ['%r|%d' % (x, k) for x in FLOAT_SUM_X for k in (1, 2, 10)]

    def prog(v):
        x, k = v.split('|')
        return list(create) + ['INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                               'SELECT SUM(c) FROM {t}']

    def expect(v):
        x, k = v.split('|')
        t = 0.0
        for _ in range(int(k)):
            t += float(x)
        return None if t in (float('inf'), float('-inf')) else repr(t)
    meta = {'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact'], 'float_compare': True}
    if cleanup:
        meta['cleanup'] = list(cleanup)
    return [Slot(engine, 'accumulator', 'SUM double', '', vtype='raw', source='context:accumulator', meta=meta)]


# --------------------------------------------- a column cast to a coarser time ----
def coarse_temporal_slots(engine, fine, coarse, lit_fmt):
    """A nanosecond timestamp column cast to milliseconds inside the predicate, against the same cast in a
    projection. A rewrite that moves the cast onto the literal (compares the column in nanoseconds) keeps rows that
    the cast would have merged or dropped."""
    rows = ["'2024-01-01 00:00:00.001234567'", "'2024-01-01 00:00:00.001999999'", "'2024-01-01 00:00:00.002000000'",
            "'2024-01-01 00:00:01.000000001'", "'2024-01-01 00:00:00.000000000'"]
    fixture = ('CREATE TABLE {t}(id INT, c %s)' % fine,
               'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)))
    pool = [lit_fmt % x for x in ('2024-01-01 00:00:00.001', '2024-01-01 00:00:00.002', '2024-01-01 00:00:01.000',
                                  '2024-01-01 00:00:00.000')]
    cast = 'CAST(c AS %s)' % coarse
    out = []
    for op in ('=', '<', '>'):
        paths = {'predicate': ((), 'SELECT count(*) FROM {t} WHERE %s %s {v}' % (cast, op)),
                 'projected': ((), 'SELECT count(*) FROM (SELECT %s AS x FROM {t}) s WHERE x %s {v}' % (cast, op))}
        out.append(Slot(engine, 'narrowing-cast', '%s->%s %s' % (fine, coarse, op), '', vtype='raw', fixture=fixture,
                        source='context:constant-narrowing-wide',
                        meta={'paths': paths, 'pool': pool, 'op': op, 'out': 'count(*)', 'oracles': ['paths']}))
    return out


# ------------------------------------------------------ type parameters ----
def type_param_slots(engine, setup, readback):
    """A type parameter (the length of VARCHAR(n)) read back from the catalog. A declared length kept in 32
    bits stores N + 2^32 as N, and the collision checker sees it (statement slots skip declared widths, and a
    length of 1, 2 or 3 seldom changes a statement's answer)."""
    return [Slot(engine, 'type-parameter', 'VARCHAR(n)', readback, setup=setup, small=(10, 11, 12), vtype='int',
                 source='context:type-parameter', meta={'oracles': ['wrap'], 'kind': 'int',
                                                         'cleanup': ['DROP TABLE IF EXISTS {t}']})]


def coarse_temporal_arrow_slots(engine='datafusion'):
    """DataFusion: the coarse temporal cast with Arrow's own types (a nanosecond column cast to
    Timestamp(Millisecond) against a millisecond literal), with an exact reference: Arrow truncates nanoseconds to
    milliseconds, so the count is the number of rows whose truncated value equals (or is below, above) the literal.
    The projected route alone does not suffice: an optimizer may rewrite it the same way."""
    ns_rows = [1704067200001000000, 1704067200001234567, 1704067200001999999, 1704067200002000000,
               1704067201000000001, 1704067200000000000]
    sql_rows = ["arrow_cast(%d, 'Timestamp(Nanosecond, None)')" % x for x in ns_rows]
    fixture = ('CREATE TABLE {t} AS ' + ' UNION ALL '.join('SELECT %d AS id, %s AS c' % (i, r)
                                                          for i, r in enumerate(sql_rows)),)
    ms_lits = [1704067200001, 1704067200002, 1704067201000, 1704067200000]
    pool = ["arrow_cast(%d, 'Timestamp(Millisecond, None)')" % x for x in ms_lits]
    val = dict(zip(pool, ms_lits))
    cast = "arrow_cast(c, 'Timestamp(Millisecond, None)')"
    out = []
    for op in ('=', '<', '>'):
        trunc = [x // 1000000 for x in ns_rows]
        paths = {'predicate': ((), 'SELECT count(*) FROM {t} WHERE %s %s {v}' % (cast, op)),
                 'projected': ((), 'SELECT count(*) FROM (SELECT %s AS x FROM {t}) s WHERE x %s {v}' % (cast, op))}
        out.append(Slot(engine, 'narrowing-cast', 'Timestamp(ns)->Timestamp(ms) %s' % op, '', vtype='raw',
                        fixture=fixture, source='context:constant-narrowing-wide',
                        meta={'paths': paths, 'pool': pool, 'op': op, 'out': 'count(*)', 'oracles': ['paths'],
                              'expect': (lambda v, op=op, trunc=trunc, val=val: _ref(trunc, op, val[v]))}))
    return out


# ------------------------------------------------ signed and unsigned unified ----
def unification_slots(engine, pairs, make_tables, wrap_max='SELECT max(x) FROM (%s) s'):
    """A stored unsigned value combined with a signed column by UNION ALL, CASE and COALESCE. The result type
    must hold the unsigned value: a unification that picks the signed type reads 2^31 (or 2^63) back as v - 2^32
    (v - 2^64). Exact check on the stored value, and the monotonic check. pairs: [(unsigned type, signed type, max)]."""
    from .. import values as V
    out = []
    for ut, st, hi in pairs:
        pool = [x for x in V.width_neighbours(0, hi) if x >= 0]
        setup = make_tables(ut, st)
        forms = {'union all': 'SELECT u AS x FROM {t} UNION ALL SELECT i AS x FROM {t2}',
                 'case': 'SELECT CASE WHEN i < 0 THEN u ELSE i END AS x FROM {t}, {t2}',
                 'coalesce': 'SELECT COALESCE(u, i) AS x FROM {t}, {t2}'}
        for name, q in forms.items():
            out.append(Slot(engine, 'unification', '%s %s/%s' % (name, ut, st), wrap_max % q, setup=setup,
                            small=(1, 2, 3), vtype='int', source='context:unification',
                            meta={'oracles': ['monotonic', 'exact_int'], 'pool': pool, 'expect': (lambda v: v),
                                  'measures': [('num', 0, 'num')], 'cleanup': ['DROP TABLE IF EXISTS {t}',
                                                                               'DROP TABLE IF EXISTS {t2}']}))
    return out


# ------------------------------------------------------------- StarRocks ----
SR_TABLE = "CREATE TABLE {t}(id INT, c %s) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 " \
           "PROPERTIES('replication_num' = '1')"


def starrocks():
    """StarRocks (and Doris): the constant-narrowing contexts with their own routes (a filter against the same predicate evaluated in a projection) and a JSON number
    context: integers near the widths inside JSON values, stored and compared (StarRocks #78969: comparing JSON numbers
    above INT64_MAX raises 'Number out of range' in a projection and aborts the BE in a scan)."""
    def fixture(typ, rows):
        return ('DROP TABLE IF EXISTS {t}', SR_TABLE % typ, 'INSERT INTO {t}(id, c) VALUES ' + _values(rows))

    def paths(pred, exact):
        return {'filter': ((), 'SELECT count(*) FROM {t} WHERE %s' % pred('c')),
                'projected': ((), 'SELECT sum(CASE WHEN %s THEN 1 ELSE 0 END) FROM {t}' % pred('c'))}
    out = slots('starrocks', {'i32': 'INT', 'i64': 'BIGINT', 'f64': 'DOUBLE'}, fixture, paths, _lit_fn(),
                kinds=('i32', 'i64', 'f64'))
    out += json_number_slots()
    return out


def json_number_slots():
    nums = [0, 1, -1, 2**31, 2**32, 2**53 + 1, 2**63 - 1, 2**63, 2**64 - 1, -2**63]
    rows = ["parse_json('{\"a\": %d}')" % k for k in nums]
    fixture = ('DROP TABLE IF EXISTS {t}', SR_TABLE % 'JSON', 'INSERT INTO {t}(id, c) VALUES ' + _values(rows))
    pool = ["parse_json('{\"a\": %d}')" % k for k in INT_K] + ["parse_json('%d')" % k for k in INT_K]
    out = []
    for op in OPS:
        paths = {'filter': ((), 'SELECT count(*) FROM {t} WHERE c %s {v}' % op),
                 'projected': ((), 'SELECT sum(CASE WHEN c %s {v} THEN 1 ELSE 0 END) FROM {t}' % op)}
        out.append(Slot('starrocks', 'narrowing-wide', 'JSON %s' % op, '', vtype='raw', fixture=fixture,
                        source='context:constant-narrowing-wide',
                        meta={'paths': paths, 'pool': pool, 'op': op, 'out': 'count(*)', 'oracles': ['paths']}))
    return out
