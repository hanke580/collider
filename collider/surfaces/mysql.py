"""MySQL-family surfaces, run on MySQL, MariaDB and TiDB at once.

Catalog: function signatures from mysql.help_topic, session variables from
SHOW VARIABLES. Contexts: constant narrowing onto a typed column (index vs
scan vs widened vs prepared vs exact), temporal two-step casts, temporal range
closure, FK cascade depth, JSON depth, decimal accumulators, decimal literal
width, float casts. Harvest: mysql-test *.test files."""
import os
import re
from datetime import datetime
from decimal import Decimal

from .. import values as V
from ..core import Slot
from .common import infer_int_slots, parallel_map, live
from .harvest import mysqltest_statements, sites, Deduper

# SHA2, not MD5: MySQL 26.10 removed MD5()
WRAP = ("SELECT IF(LENGTH(x) <= 256, x, NULL), LENGTH(x), SHA2(x, 256) FROM (SELECT %CALL% AS x) d")
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
FILLERS = ["'abcdefghij'", "3", "'a.b.c.d'", "'.'", "'2000-01-01 12:34:56'", "1.5",
           "'[10,20,30]'", "'+00:00'", "'+08:00'", "'$[1]'"]
DENY = {'SLEEP', 'BENCHMARK', 'GET_LOCK', 'RELEASE_LOCK', 'IS_FREE_LOCK', 'IS_USED_LOCK',
        'RELEASE_ALL_LOCKS', 'MASTER_POS_WAIT', 'SOURCE_POS_WAIT', 'WAIT_FOR_EXECUTED_GTID_SET',
        'WAIT_UNTIL_SQL_THREAD_AFTER_GTIDS', 'LOAD_FILE', 'RAND', 'UUID', 'UUID_SHORT',
        'RANDOM_BYTES', 'VALIDATE_PASSWORD_STRENGTH', 'LAST_INSERT_ID', 'NAME_CONST',
        'GTID_SUBSET', 'GTID_SUBTRACT', 'MBR', 'ST_SIMPLIFY', 'ST_BUFFER',
        'ST_BUFFER_STRATEGY', 'ST_LINEINTERPOLATEPOINTS', 'ST_GEOHASH', 'ST_POINTFROMGEOHASH',
        'ST_LATFROMGEOHASH', 'ST_LONGFROMGEOHASH', 'ASYMMETRIC_DECRYPT', 'ASYMMETRIC_ENCRYPT',
        'CREATE_ASYMMETRIC_PRIV_KEY', 'CREATE_ASYMMETRIC_PUB_KEY', 'CREATE_DH_PARAMETERS',
        'ASYMMETRIC_DERIVE', 'ASYMMETRIC_SIGN', 'ASYMMETRIC_VERIFY', 'CREATE_DIGEST',
        'SERVICE_GET_WRITE_LOCKS', 'SERVICE_GET_READ_LOCKS', 'SERVICE_RELEASE_LOCKS',
        # volatile: two calls differ because the clock moved, not because of the argument
        'NOW', 'SYSDATE', 'CURRENT_TIME', 'CURRENT_TIMESTAMP', 'CURTIME', 'LOCALTIME',
        'LOCALTIMESTAMP', 'UTC_TIME', 'UTC_TIMESTAMP', 'UTC_DATE', 'CURDATE', 'CURRENT_DATE',
        'UNIX_TIMESTAMP', 'CONNECTION_ID', 'ROW_COUNT', 'FOUND_ROWS',
        'MASTER_GTID_WAIT', 'WSREP_SYNC_WAIT_UPTO_GTID'}


def help_signatures(eng):
    """Function call forms from the server's own help tables: the Syntax block,
    every NAME(args) form in it, with and without its optional arguments."""
    o = eng.run(["SELECT name, description FROM mysql.help_topic"])
    sigs = {}
    for name, desc in o.rows:
        d = (desc or '').strip("'").replace("''", "'").replace('\\n', '\n')
        if 'Syntax:' not in d:
            continue
        block = d.split('Syntax:', 1)[1].strip().split('\n\n')[0].replace('\n', ' ')
        for fn, args in re.findall(r'([A-Z_][A-Z0-9_]*)\(([^()]*)\)', block):
            if fn in DENY or re.search(r'\b(FROM|FOR|USING|AS|INTERVAL|IN|ORDER|SEPARATOR|BY)\b', args):
                continue
            variants = {re.sub(r'\[[^\]]*\]', '', args), args.replace('[', '').replace(']', '')}
            for var in variants:
                parts = [a.strip() for a in var.split(',')]
                parts = [a for a in parts if a and not a.startswith('...')]
                parts = [a[:-3].strip() if a.endswith('...') else a for a in parts]
                if any(not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', a) for a in parts):
                    continue
                if parts:
                    sigs.setdefault(fn, set()).add(tuple(parts))
    return sigs


def function_slots(ref, sigs, workers=32):
    items = [(fn, args) for fn, s in sorted(sigs.items()) for args in sorted(s) if 1 <= len(args) <= 4]

    def one(item):
        fn, args = item
        out = infer_int_slots(ref, 'mysql', fn, [len(args)], FILLERS,
                              lambda c: WRAP.replace('%CALL%', c), max_combos=30,
                              meta={'measures': FN_MEASURES, 'size_like': True,
                                    'params': list(args), 'derived_cols': True,
                                    'oracles': ['wrap', 'monotonic', 'siblings']})
        out += json_path_slots(ref, fn, args)
        return out
    return parallel_map(one, items, workers)


def json_path_slots(ref, fn, args):
    """A JSON path's array index is an integer slot by the path grammar:
    put {v} inside '$[...]' for every parameter named path."""
    out = []
    for i, a in enumerate(args):
        if a.lower() != 'path':
            continue
        fill = {'json_doc': "'[10,20,30]'", 'val': "'x'", 'value': "'x'", 'one_or_all': "'one'"}
        call_args = [("'$[{v}]'" if j == i else fill.get(b.lower(), "'[10,20,30]'")) for j, b in enumerate(args)]
        call = '%s(%s)' % (fn, ', '.join(call_args))
        q = WRAP.replace('%CALL%', call)
        obs = [ref.run([q.replace('{v}', str(b))]) for b in (0, 1, 2)]
        if live(obs):
            out.append(Slot('mysql', 'function', fn, q, small=(0, 1, 2), pos=i, source='catalog',
                            meta={'call': call, 'kind': 'json-path', 'measures': FN_MEASURES,
                                  'derived_cols': True, 'oracles': ['wrap', 'monotonic', 'siblings']}))
    return out


def _unsafe_tidb_vars(e):
    """TiDB applies INSTANCE-scoped variables to the whole server even under
    SET SESSION (SET SESSION max_connections = 1 locks every client out)."""
    o = e.run(["SELECT VARIABLE_NAME FROM information_schema.VARIABLES_INFO "
               "WHERE VARIABLE_SCOPE NOT LIKE '%SESSION%' OR VARIABLE_SCOPE LIKE '%INSTANCE%' OR IS_NOOP = 'YES'"])
    return {r[0].strip("'") for r in o.rows} if o.ok else None


def setting_slots(engs):
    names = {}
    unsafe = set()
    for e in engs:
        if e.flavor == 'tidb':
            u = _unsafe_tidb_vars(e)
            if u is None:
                # TiDB before VARIABLES_INFO (v6.1): the scope of a variable cannot be read,
                # so no setting is probed at all rather than one blindly
                print('TiDB VARIABLES_INFO not readable: no setting slots', flush=True)
                return []
            unsafe |= u
    for e in engs:
        o = e.run(['SHOW SESSION VARIABLES'])
        for name, val in o.rows:
            n, v = name.strip("'"), (val or '').strip("'")
            if re.fullmatch(r'-?\d+', v):
                names.setdefault(n, set()).add(e.name)
    out = []
    for n, where in sorted(names.items()):
        if n in unsafe:
            continue
        if n in ('pseudo_thread_id', 'timestamp', 'insert_id', 'last_insert_id', 'rand_seed1',
                 'rand_seed2', 'identity', 'warning_count', 'error_count', 'gtid_next',
                 'tidb_snapshot', 'sql_select_limit', 'max_execution_time', 'max_statement_time',
                 'wait_timeout', 'interactive_timeout', 'net_read_timeout', 'net_write_timeout',
                 'lock_wait_timeout', 'innodb_lock_wait_timeout', 'tidb_mem_quota_query',
                 'max_connections', 'max_user_connections', 'tidb_server_memory_limit'):
            continue
        out.append(Slot('mysql', 'setting', n, 'SELECT @@SESSION.%s' % n,
                        setup=('SET SESSION %s = {v}' % n,), small=(100, 101, 102),
                        meta={'readback': True, 'fresh': True, 'engines_with': sorted(where),
                              'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
        if len(where) >= 2:
            # the setting's effect on a battery of decimal expressions, across
            # engines; only the columns the engines agree on at their defaults
            # are compared (the battery's own dialect differences drop out)
            bat = ['1/3', '2/7', '10/3', '1/7*7', '1.5/0.7']
            # each expression as returned and as text: a scale can differ in one rendering only
            q = 'SELECT ' + ', '.join('%s, CAST(%s AS CHAR)' % (b, b) for b in bat)
            out.append(Slot('mysql', 'setting-effect', n, '', vtype='raw', source='context:setting-effect',
                            meta={'fresh': True,
                                  'paths': {'value': (('SET SESSION %s = {v}' % n,), q),
                                            'baseline': ((), q)},
                                  'pool': [0, 1, 2, 4, 8, 16, 28, 29, 30, 31, 32, 64, 65, 255, 256,
                                           2**31 - 1, 2**31, 2**32],
                                  'sibling_small': [], 'sibling_paths': ['value'],
                                  'oracles': ['siblings']}))
    return out


# ------------------------------------------------- constant narrowing ------
def _num_rows(vals):
    return [str(v) for v in vals]


NARROW_TYPES = [
    # type, row literals, constants (SQL literals), widened type
    ('INT', _num_rows(range(-3, 4)), [str(x) for x in V.ROUNDING], 'DECIMAL(40,15)'),
    ('BIGINT', _num_rows(range(-3, 4)), [str(x) for x in V.ROUNDING], 'DECIMAL(40,15)'),
    ('INT UNSIGNED', _num_rows(range(0, 7)), ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5'], 'DECIMAL(40,15)'),
    ('TINYINT UNSIGNED', _num_rows(range(0, 7)), ['-0.5', '-1', '-1.5', '0.5', '2.5'], 'DECIMAL(40,15)'),
    ('YEAR', _num_rows(range(2000, 2006)), ['2003.5', '2002.49', '2002.51', '2001.5e0', '0.5', '2003.5e0'],
     'DECIMAL(40,15)'),
    ('DECIMAL(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'DECIMAL(40,15)'),
]
for n in (0, 1, 3):
    base = ['2020-01-01 00:00:0%d' % k + ('.' + '0' * n if n else '') for k in range(4)]
    cons = ["'2020-01-01 00:00:01.%s'" % f for f in ('4', '5', '49', '51', '45', '55', '4999', '5001', '0004', '0005')]
    NARROW_TYPES.append(('DATETIME(%d)' % n, ["'%s'" % b for b in base], cons, 'DATETIME(6)'))
    tb = ["'13:00:0%d%s'" % (k, '.' + '0' * n if n else '') for k in range(4)]
    tc = ["'13:00:01.%s'" % f for f in ('4', '5', '49', '51', '45', '55', '4999', '5001', '0004', '0005')]
    NARROW_TYPES.append(('TIME(%d)' % n, tb, tc, 'TIME(6)'))
NARROW_TYPES.append(('DATE', ["'2020-01-0%d'" % k for k in range(1, 5)],
                     ["'2020-01-02 12:00:00'", "'2020-01-02 00:00:00.5'", "'2020-01-02 23:59:59.999999'"],
                     'DATETIME(6)'))
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def _parse(lit, typ):
    s = lit.strip("'")
    if typ.startswith(('DATETIME', 'DATE')):
        if len(s) == 10:
            s += ' 00:00:00'
        if '.' in s:
            a, b = s.split('.')
            s = a + '.' + (b + '000000')[:6] if len(b) <= 6 else None
            if s is None:
                return None
        return datetime.strptime(s, '%Y-%m-%d %H:%M:%S.%f' if '.' in s else '%Y-%m-%d %H:%M:%S')
    if typ.startswith('TIME'):
        h, m, rest = s.split(':')
        sec = Decimal(rest)
        return Decimal(int(h) * 3600 + int(m) * 60) + sec
    return Decimal(s)


def _expect_narrow(typ, rows, op, out, k):
    try:
        kv = _parse(k, typ)
        rv = [(_parse(r, typ), r) for r in rows]
    except Exception:
        return None
    if kv is None:
        return None
    if op == 'BETWEEN':
        hv = _parse(rows[-1], typ)
        sel = [r for r in rv if kv <= r[0] <= hv]
    else:
        f = {'=': lambda a: a == kv, '<': lambda a: a < kv, '<=': lambda a: a <= kv,
             '>': lambda a: a > kv, '>=': lambda a: a >= kv, '<>': lambda a: a != kv}[op]
        sel = [r for r in rv if f(r[0])]
    if out == 'count(*)':
        return (str(len(sel)),)
    if not sel:
        return ('NULL',)
    pick = min(sel)[1] if out == 'MIN(c)' else max(sel)[1]
    return (pick if pick.startswith("'") else "'" + pick + "'",)


def narrowing_slots():
    out = []
    for typ, rows, cons, wide in NARROW_TYPES:
        fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s, KEY ic(c))' % typ,
                   'INSERT INTO {t}(id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)))
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                ppred = ('c BETWEEN ? AND %s' % rows[-1].replace("'", "''")) if op == 'BETWEEN' else 'c %s ?' % op
                paths = {
                    'scan': ((), 'SELECT %s FROM {t} IGNORE INDEX (ic) WHERE %s' % (o, pred('c'))),
                    'index': ((), 'SELECT %s FROM {t} FORCE INDEX (ic) WHERE %s' % (o, pred('c'))),
                    'widened': ((), 'SELECT %s FROM {t} IGNORE INDEX (ic) WHERE %s' % (o, pred('CAST(c AS %s)' % wide))),
                    'prepared': (('SET @k = {v}', "PREPARE wbt_s FROM 'SELECT %s FROM {t} WHERE %s'" % (o, ppred)),
                                 'EXECUTE wbt_s USING @k'),
                }
                out.append(Slot('mysql', 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, typ=typ, rows=rows, op=op, o=o:
                                                 _expect_narrow(typ, rows, op, o, v)),
                                      'oracles': ['paths']}))
    # a temporal column compared with a string *column* holding the same time
    for typ in ('TIME(%d)', 'DATETIME(%d)'):
        for n in range(0, 7):
            t = typ % n
            val = '13:00:00' if t.startswith('TIME') else '2020-01-01 13:00:00'
            fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, c %s, s VARCHAR(40))' % t,
                       "INSERT INTO {t} VALUES (1, '%s', '%s'), (2, '%s', '%s')" % (val, val, val.replace('13', '14'), val.replace('13', '14')))
            out.append(Slot('mysql', 'narrowing-column', t, '', vtype='raw', fixture=fixture,
                            source='context:constant-narrowing',
                            meta={'paths': {'direct': ((), 'SELECT count(*) FROM {t} WHERE c {v} s'),
                                            'widened': ((), 'SELECT count(*) FROM {t} WHERE CAST(c AS %s) {v} CAST(s AS %s)'
                                                        % (typ % 6, typ % 6))},
                                  'pool': ['=', '<=', '>=', '<', '>'],
                                  'expect': lambda v: ({'=': '2', '<=': '2', '>=': '2', '<': '0', '>': '0'}[v],),
                                  'oracles': ['paths']}))
    return out


def temporal_cast_slots():
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    tpool = ["'12:00:00%s'" % f for f in V.FRACTIONS] + ["'23:59:59.9999999'", "'838:59:59.9999999'"]
    out = []
    for k in (0, 3):
        out.append(Slot('mysql', 'temporal-cast', 'DATETIME(%d)' % k, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS DATETIME(%d))' % k),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS DATETIME(6)) AS DATETIME(%d))' % k)},
                              'pool': pool, 'sibling_small': ["'2024-06-15 12:00:00'"],
                              'sibling_paths': ['direct'], 'oracles': ['paths', 'siblings']}))
        out.append(Slot('mysql', 'temporal-cast', 'TIME(%d)' % k, '', vtype='raw', source='context:temporal-cast',
                        meta={'paths': {'direct': ((), 'SELECT CAST({v} AS TIME(%d))' % k),
                                        'twostep': ((), 'SELECT CAST(CAST({v} AS TIME(6)) AS TIME(%d))' % k)},
                              'pool': tpool, 'sibling_small': ["'12:00:00'"],
                              'sibling_paths': ['direct'], 'oracles': ['paths', 'siblings']}))
    return out


def temporal_function_slots(ref, sigs):
    """Every documented function with a date/time parameter, driven to the edges
    of the DATETIME range. Its result, re-read as a DATETIME, must be itself."""
    out = []
    names = ('dt', 'date', 'datetime', 'expr', 'time', 'expr1', 'datetime_expr', 'timestamp')
    fill = ["'+00:00'", "'+08:00'", "'-08:00'", "'01:00:00'", '1', '-1', "'abcdefghij'", '3']
    base = ["'2020-06-15 12:00:00'", "'2020-06-16 13:30:00'", "'2020-07-01 00:00:00'"]
    for fn, s in sorted(sigs.items()):
        for args in sorted(s):
            if not args or len(args) > 3:
                continue
            tpos = [i for i, a in enumerate(args) if a.lower() in names]
            if not tpos:
                continue
            i0 = tpos[0]
            from itertools import product, islice
            for combo in islice(product(fill, repeat=len(args) - 1), 40):
                a = list(combo)
                a.insert(i0, '{v}')
                call = '%s(%s)' % (fn, ', '.join(a))
                q = 'SELECT CAST(%s AS DATETIME(6))' % call
                obs = [ref.run([q.replace('{v}', b)]) for b in base]
                ident = [ref.run(['SELECT CAST(%s AS DATETIME(6))' % b]) for b in base]
                moves = any(o.ok and i.ok and o.key() != i.key() for o, i in zip(obs, ident))
                # a filling under which the function returns its input (CONVERT_TZ
                # from +00:00 to +00:00) can never leave the range: skip it
                if live(obs) and moves and all(o.scalar() not in (None, 'NULL') for o in obs):
                    pool = ["'%s'" % d for d in V.DATETIME_EDGES]
                    out.append(Slot('mysql', 'temporal-function', fn, '', vtype='raw', pos=i0,
                                    source='catalog',
                                    meta={'call': call,
                                          'paths': {'value': ((), q),
                                                    'reparse': ((), 'SELECT CAST(CAST(CAST(%s AS DATETIME(6)) AS CHAR) AS DATETIME(6))' % call)},
                                          'pool': pool, 'sibling_small': base,
                                          'sibling_paths': ['value'], 'oracles': ['paths', 'siblings']}))
                    break
    return out


def fk_depth_slot():
    maxd = max(V.DEPTHS)

    def prog(d):
        d = int(d)
        st = ['SET FOREIGN_KEY_CHECKS = 0']
        st += ['DROP TABLE IF EXISTS ' + ', '.join('{t}_%d' % i for i in range(maxd, -1, -1))]
        st += ['SET FOREIGN_KEY_CHECKS = 1', 'CREATE TABLE {t}_0(id INT PRIMARY KEY)']
        for i in range(1, d + 1):
            st.append('CREATE TABLE {t}_%d(id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES {t}_%d(id) ON DELETE CASCADE)' % (i, i - 1))
        st.append('INSERT INTO {t}_0 VALUES (1)')
        st += ['INSERT INTO {t}_%d VALUES (1, 1)' % i for i in range(1, d + 1)]
        st.append('DELETE FROM {t}_0 WHERE id = 1')      # observed: refused or cascaded
        return st
    cleanup = ['SET FOREIGN_KEY_CHECKS = 0',
               'DROP TABLE IF EXISTS ' + ', '.join('{t}_%d' % i for i in range(maxd, -1, -1))]
    return Slot('mysql', 'depth', 'fk-cascade', '', vtype='raw', source='context:depth',
                meta={'program_fn': prog, 'pool': V.DEPTHS[3:], 'sibling_small': [3, 4, 5],
                      'cleanup': cleanup, 'oracles': ['siblings']})


def json_depth_slot():
    pool = [7, 8, 9, 15, 16, 17, 31, 32, 33, 63, 64, 65, 99, 100, 101, 127, 128, 129, 255, 256, 257]
    q = "SELECT JSON_VALID(CONCAT(REPEAT('[', {v}), REPEAT(']', {v}))), JSON_DEPTH(CONCAT(REPEAT('[', {v}), '1', REPEAT(']', {v})))"
    return Slot('mysql', 'depth', 'json-nesting', q, vtype='raw', source='context:depth',
                meta={'pool': pool, 'sibling_small': [1, 2, 3], 'oracles': ['siblings']})


def accumulator_slots():
    out = []
    for typ, p, s in (('DECIMAL(38,0)', 38, 0), ('DECIMAL(65,0)', 65, 0), ('DECIMAL(18,0)', 18, 0),
                      ('DECIMAL(38,10)', 38, 10), ('BIGINT', 19, 0), ('BIGINT UNSIGNED', 20, 0)):
        if typ == 'BIGINT':
            xs = [2**62, 2**63 - 1]
        elif typ == 'BIGINT UNSIGNED':
            xs = [2**63, 2**64 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), Decimal(10) ** (p - s) - Decimal(1).scaleb(-s) if s else Decimal(10) ** p - 1]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, typ=typ):
            x, k = v.split('|')
            return ['DROP TABLE IF EXISTS {t}', 'CREATE TABLE {t}(id INT PRIMARY KEY, c %s)' % typ,
                    'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                    'SELECT SUM(c) FROM {t}']

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot('mysql', 'accumulator', 'SUM ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect,
                              'sibling_small': [], 'oracles': ['exact', 'siblings']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = ('CREATE TABLE {t}(id INT PRIMARY KEY, a DECIMAL(38,6), b DECIMAL(38,6))',
               "INSERT INTO {t} VALUES (1, '1.000000', '%s')" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30, 31, 32, 33, 40)]
    out = []
    for opname, op in (('mul', '*'), ('add', '+')):
        exp = (lambda v, op=op: (str(Decimal(v) * Decimal(b)) if op == '*' else str(Decimal(v) + Decimal(b)),))
        out.append(Slot('mysql', 'decimal-width', 'literal %s column' % op, '', vtype='raw', fixture=fixture,
                        source='context:decimal-width',
                        meta={'paths': {'literal': ((), 'SELECT {v} %s b FROM {t}' % op),
                                        'column': ((), 'SELECT CAST({v} AS DECIMAL(65,6)) %s b FROM {t}' % op)},
                              'expect': exp, 'pool': pool, 'sibling_small': ['1.000000'], 'null_or_error_ok': True,
                              'sibling_paths': ['literal'], 'oracles': ['paths', 'siblings']}))
    return out


def float_cast_slots():
    out = []
    for t in ('FLOAT', 'DOUBLE', 'DECIMAL(65,4)', 'SIGNED', 'UNSIGNED'):
        out.append(Slot('mysql', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float',
                        source='context:cast', small=(1.0, 1.5, 2.0),
                        meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic', 'siblings']}))
    return out


def harvest_slots(dirs, per_key=6, limit=4000):
    dd, out = Deduper(per_key), []
    files = []
    for d in dirs:
        for root, _, fs in os.walk(d):
            files += [os.path.join(root, f) for f in sorted(fs) if f.endswith('.test')]
    for path in files:
        for st in mysqltest_statements(path):
            if not re.match(r'\s*SELECT\b', st, re.I) or re.search(r'\bFROM\b(?!\s+DUAL)', st, re.I):
                continue
            if re.search(r'@|\bSLEEP\b|\bBENCHMARK\b|\bGET_LOCK\b|\bRAND\b|\bNOW\b|UUID|\$', st, re.I):
                continue
            for site in sites(st):
                if site.fn.upper() in DENY:
                    continue
                if not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('mysql', 'function', site.fn, site.template, small=(k, k + 1, k + 2),
                                pos=site.argpos, source='harvest:' + os.path.relpath(path, os.path.dirname(dirs[0])),
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic', 'siblings']}))
                if len(out) >= limit:
                    return out
    return out


def build(engs, sources=('catalog', 'context', 'harvest'), harvest_dirs=(), workers=32, log=print):
    ref = engs[0]
    # identical packet limits on every engine (64 MB, the MySQL and TiDB
    # default), or every size-like function differs by configuration
    for e in engs:
        e.run(['SET GLOBAL max_allowed_packet = 67108864'])
        if hasattr(e, 'init_global'):
            e.init_global.append('SET GLOBAL max_allowed_packet = 67108864')   # re-applied after a crash
        e.conn(fresh=True)
    slots = []
    sigs = help_signatures(ref)
    log('mysql help-table signatures: %d functions' % len(sigs))
    if 'catalog' in sources:
        fs = function_slots(ref, sigs, workers)
        log('  catalog function slots: %d' % len(fs))
        ss = setting_slots(engs)
        log('  setting slots: %d' % len(ss))
        ts = temporal_function_slots(ref, sigs)
        log('  temporal function slots: %d' % len(ts))
        slots += fs + ss + ts
    if 'context' in sources:
        cs = (narrowing_slots() + temporal_cast_slots() + [fk_depth_slot(), json_depth_slot()] +
              accumulator_slots() + decimal_width_slots() + float_cast_slots())
        cs += _wide('mysql')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and harvest_dirs:
        hs = harvest_slots(harvest_dirs)
        log('  harvested slots: %d' % len(hs))
        slots += hs
    if 'stmt' in sources and harvest_dirs:
        from . import stmt
        files = []
        for d in harvest_dirs:
            for root, _, fs in os.walk(d):
                for f in sorted(fs):
                    if f.endswith('.test'):
                        path = os.path.join(root, f)
                        files.append((os.path.relpath(path, os.path.dirname(harvest_dirs[0])),
                                      stmt.mysqltest_records(path)))
        slots += stmt.build(ref, 'mysql', files, 'mysql', min(workers, 16), log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)
