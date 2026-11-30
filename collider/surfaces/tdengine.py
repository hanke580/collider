"""TDengine slots.

Catalog   SHOW FUNCTIONS lists only user-defined functions, so the names come from the registration table of
          the source at the release tag (funcMgtBuiltins[] in source/libs/function/src/builtins.c: name,
          smallest and largest number of parameters) and from the headings of the documentation's function
          reference at the same tag (five names that the parser rewrites and the table does not hold: IF,
          IFNULL, NVL, NVL2, NULLIF). Integer positions are found by the package's liveness probe
          (common.infer_int_slots) with one to four arguments, in three call forms tried in this order, the
          first live one per position: SELECT f(...); SELECT f(...) FROM a six-row table; SELECT f(...) OVER
          (ORDER BY ts) FROM that table. A slot found on the table gets a table of its own with the same rows.
          Settings: the integer variables of information_schema.ins_dnode_variables that ALTER ALL DNODES or
          ALTER DNODE 1 accepts, and of SHOW LOCAL VARIABLES that ALTER LOCAL accepts, read back after each
          request; they run on the second server (adapters/tdengine.py).
Harvest   The suite's plain SQL (reader below): every integer that is a whole argument of a function call in a
          SELECT without FROM (harvest.sites), as the package's MySQL builder harvests.
Stmt      The same files through the package's stmt.build; a probe runs in a database of its own.
Contexts  The generic fixtures of the package's builders in TDengine's DDL (every table has a TIMESTAMP key):
          exact SUM and AVG of a column; casts of the float pool; a constant compared with a typed column
          along routes (a scan of a plain column, the same values as the tag of a supertable's child tables
          or as the table's timestamp key, the column widened, the exact reference). Left out: the width of a
          decimal literal (a literal with a decimal point is a DOUBLE here, as in ClickHouse) and the two-step
          temporal cast (TDengine has one temporal type, TIMESTAMP, whose precision belongs to the database,
          so there is no second type to cast through).
"""
import ast
import dataclasses
import os
import re
from decimal import Decimal

from .. import values as V
from ..core import Obs, Slot
from . import stmt
from .common import infer_int_slots, parallel_map
from .harvest import Deduper, sites, tokens
from .mysql import _expect_narrow

TAG = 'tdengine'
SRC = os.environ.get('COLLIDER_TDENGINE_SRC', '')      # the TDengine source tree (its catalog and its tests)
BUILTINS = 'source/libs/function/src/builtins.c'
FUNCTION_DOC = 'docs/en/05-tdengine-sql/04-data-query/03-function.md'
T0 = 1577836800000                    # 2020-01-01 00:00:00 UTC in milliseconds: inside the default KEEP of ten years

# A probe's own database (stmt.ISO has no entry for this engine, so it is added to the table in memory). VGROUPS 1: one vnode per database instead of
# two, which halves the two seconds a CREATE DATABASE takes. KEEP 36500: the suite's own most frequent KEEP;
# with the default ten years every row dated before November 2016 is refused.
stmt.ISO[TAG] = stmt.Iso(prefix=('DROP DATABASE IF EXISTS {t}', 'CREATE DATABASE {t} VGROUPS 1 KEEP 36500',
                                 'USE {t}'),
                         cleanup=('DROP DATABASE IF EXISTS {t}',))

# ------------------------------------------------------------------------------------------- catalog ---
FN_MEASURES = [('num', 0, 'num'), ('len', 0, 'len')]       # the value itself: the gateway reports its type
ARITIES = (1, 2, 3, 4)
# what must not be called: sleep; random; the clock; the session, the server and its storage; the functions
# that send their input to the analysis node (TDgpt), a network service
DENY = re.compile(r'^(sleep|rand|sample|now|today|timezone|database|current_user|user|client_version|'
                  r'server_version|server_status|generate_totp_secret|generate_totp_code|forecast|imputation|'
                  r'anomalycheck|dtw|dtw_path|tlcc|_block_dist|_block_dist_info|_db_usage|_db_usage_info|'
                  r'_table_count|_tbuid|_vgid|_vgver)$', re.I)
# typed fillers: the first seven are the package's MySQL builder's, in its order; 1s is TDengine's duration
# literal; the last two are there because the liveness probe finds ROUND, TRUNCATE and TO_CHAR constant under
# the others (more digits than one, as in the MonetDB builder; a format string)
PLAIN_FILLERS = ["'abcdefghij'", '3', "'a.b.c.d'", "'.'", "'2000-01-01 12:34:56'", '1.5', "'[10,20,30]'", '1s',
                 "'UTC'", 'true', '1.23456789', "'yyyy-mm-dd hh24:mi:ss.ms'"]
# on the table: its columns first (i INT, ts the key, s VARCHAR), 'GT' is a comparison name of STATECOUNT
TABLE_FILLERS = ['i', '3', "'GT'", 'ts', '1.5', 's', '1s', "'abcdefghij'"]
CAT = 'wbt_catalog_rows'               # the discovery table, in the default database
CAT_DDL = '(ts TIMESTAMP, i INT, b BIGINT, d DOUBLE, s VARCHAR(20))'
CAT_ROWS = ' '.join("(%d, %d, %d, %s, '%s')" % (T0 + 1000 * k, k, 10 * k, k + 0.5, s)
                    for k, s in zip(range(1, 7), ('a.b.c.d', 'abcdefghij', 'c', 'd', 'e', 'f')))
FORMS = (('plain', 'SELECT %CALL%', PLAIN_FILLERS),
         ('table', 'SELECT %CALL% FROM ' + CAT, TABLE_FILLERS),
         ('window', 'SELECT %CALL% OVER (ORDER BY ts) FROM ' + CAT, TABLE_FILLERS))


def catalog(srcdir=SRC):
    """{name: arities} from the registration table and the documentation's headings; and the two counts."""
    src = open(os.path.join(srcdir, BUILTINS), errors='replace').read()
    body = src[src.index('const SBuiltinFuncDefinition funcMgtBuiltins[] = {'):src.index('const int32_t funcMgtBuiltinsNum')]
    pos = [m.start() for m in re.finditer(r'\.name\s*=\s*"', body)]
    table = {}
    for i, p in enumerate(pos):
        e = body[p:pos[i + 1] if i + 1 < len(pos) else len(body)]
        name = re.match(r'\.name\s*=\s*"([^"]+)"', e).group(1)
        mn, mx = re.search(r'\.minParamNum\s*=\s*(-?\d+)', e), re.search(r'\.maxParamNum\s*=\s*(-?\d+)', e)
        lo = int(mn.group(1)) if mn else 1
        hi = int(mx.group(1)) if mx else 4
        if hi < 0:
            hi = 4                                   # no upper limit
        ar = {n for n in ARITIES if lo <= n <= hi}
        table[name] = table.get(name, set()) | ar
    doc = open(os.path.join(srcdir, FUNCTION_DOC), errors='replace').read()
    heads = set()
    for m in re.finditer(r'^#{3,4} +([A-Z_0-9/ ]+?)\s*$', doc, re.M):
        for n in m.group(1).split('/'):
            n = n.strip().lower()
            if re.fullmatch(r'[a-z_][a-z0-9_]*', n):
                heads.add(n)
    sigs = {n: sorted(a) for n, a in table.items()}
    for n in sorted(heads - set(table)):
        sigs[n] = list(ARITIES)
    return sigs, len(table), sorted(heads - set(table))


def function_slots(eng, sigs, workers=16):
    o = eng.run(['DROP TABLE IF EXISTS ' + CAT, 'CREATE TABLE %s %s' % (CAT, CAT_DDL),
                 'INSERT INTO %s VALUES %s' % (CAT, CAT_ROWS), 'SELECT count(*) FROM ' + CAT])
    assert o.ok and o.scalar() == '6', (o.status, o.err, o.rows)
    fixture = ('DROP TABLE IF EXISTS {t}', 'CREATE TABLE {t} ' + CAT_DDL, 'INSERT INTO {t} VALUES ' + CAT_ROWS)

    def one(item):
        name, arities = item
        out = []
        for n in arities:
            found = set()
            for form, wrap, fillers in FORMS:
                if len(found) == n:
                    break
                got = infer_int_slots(eng, TAG, name, [n], fillers, lambda c, w=wrap: w.replace('%CALL%', c),
                                      max_combos=24, meta={'measures': FN_MEASURES, 'size_like': True, 'form': form,
                                                           'oracles': ['wrap', 'monotonic']})
                for s in got:
                    if s.pos in found:
                        continue
                    # a slot must give the same answer twice
                    q = s.query.replace('{v}', '1')
                    a, b = eng.run([q]), eng.run([q])
                    if not (a.ok and b.ok and a.key() == b.key()):
                        continue
                    found.add(s.pos)
                    if form != 'plain':                 # a table of the slot's own, with the same rows
                        s = dataclasses.replace(s, query=s.query.replace(CAT, '{t}'), fixture=fixture,
                                                meta=dict(s.meta, cleanup=['DROP TABLE IF EXISTS {t}']))
                    out.append(s)
        return out
    names = sorted(n for n in sigs if not DENY.match(n))
    slots = parallel_map(one, [(n, sigs[n]) for n in names], workers)
    eng.run(['DROP TABLE IF EXISTS ' + CAT])
    return slots, len(names)


# resources, time limits and schedules, files and storage, the network, logging and debugging switches, fault
# injection, the cluster's own protocol: not set, on either server
SETTING_DENY = re.compile(r'(timeout|timer|interval|pullup|retry|wait|thread|worker|conn|queue|memory|buffer|cache|'
                          r'pool|cores|vnode|disk|dir$|file|log|flag|debug|wal|snap|sync|arb|rpc|port|telemetry|'
                          r'monitor|audit|crash|tls|sasl|whitelist|federated|encrypt|randerror|safetycheck|force|'
                          r'simd|udf|^ss[a-z]|s3|compact|retention|trim|flush|ttl|stream|mqtt|shell|status|'
                          r'heartbeat|elect|rsync|grant|bypass|assert|locale|charset|timezone|version|uptime|'
                          r'experimental|keepalive|numof|limit|size$|sizelimit|batch|rate|reserved|minimal|'
                          r'tmp|temp|corefile|enable(whitelist|tls|sasl|strong|advanced)|password|secure|'
                          r'length|security|hb$|url|anode|cpu|metric|xnode|dsn|mem|adapter|delay)', re.I)


def setting_slots(eng):
    """(slots, what was found). The variables are read on the second server and probed there."""
    srv = eng.cfg
    found = {'dnode_variables': 0, 'dnode_integer': 0, 'local_variables': 0, 'local_integer': 0, 'denied': 0,
             'not_settable': 0}
    out = []
    j = srv._raw(0, 'select name, `value` from information_schema.ins_dnode_variables where dnode_id = 1', timeout=30)
    server = [(r[0], r[1]) for r in j.get('data', [])]
    j = srv._raw(0, 'show local variables', timeout=30)
    local = [(r[0], r[1]) for r in j.get('data', [])]
    found['dnode_variables'], found['local_variables'] = len(server), len(local)
    for scope, rows in (('server', server), ('local', local)):
        for name, val in sorted(set(rows)):
            if not re.fullmatch(r'-?\d+', str(val or '')):
                continue
            found['dnode_integer' if scope == 'server' else 'local_integer'] += 1
            if SETTING_DENY.search(name):
                found['denied'] += 1
                continue
            forms = (["ALTER ALL DNODES '%s' '{v}'", "ALTER DNODE 1 '%s' '{v}'"] if scope == 'server'
                     else ["ALTER LOCAL '%s' '{v}'"])
            read = ("SELECT `value` FROM information_schema.ins_dnode_variables WHERE dnode_id = 1 AND name = '%s'"
                    % name) if scope == 'server' else "SHOW LOCAL VARIABLES LIKE '%s'" % name
            for f in forms:
                st = f % name
                # settable: the server takes its own current value
                if srv._raw(0, st.replace('{v}', str(val)), timeout=30).get('code') == 0:
                    out.append(Slot(TAG, 'setting', name if scope == 'server' else 'local:' + name, read,
                                    setup=(st,), small=(100, 101, 102),
                                    meta={'readback': True, 'measures': [('num', 0, 'num')],
                                          'cleanup': [st.replace('{v}', str(val))],
                                          'oracles': ['readback', 'wrap', 'monotonic']}))
                    break
            else:
                found['not_settable'] += 1
    return out, found


# ------------------------------------------------------------------------------------------ contexts ---
def _plain(d):
    """A decimal as digits, never in exponent form (str(Decimal(10) ** 37) is '1E+37', a DOUBLE literal here)."""
    return format(Decimal(d), 'f')


def accumulator_slots():
    out = []
    for typ, p, s in (('DECIMAL(38,0)', 38, 0), ('DECIMAL(18,0)', 18, 0), ('DECIMAL(38,10)', 38, 10),
                      ('BIGINT', 19, 0), ('BIGINT UNSIGNED', 20, 0), ('INT', 10, 0)):
        if typ == 'BIGINT':
            xs = [2**62, 2**63 - 1]
        elif typ == 'BIGINT UNSIGNED':
            xs = [2**63, 2**64 - 1]
        elif typ == 'INT':
            xs = [2**30, 2**31 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (_plain(x), k) for x in xs for k in (1, 2, 10)]
        for agg in ('SUM', 'AVG'):
            def prog(v, typ=typ, agg=agg):
                x, k = v.split('|')
                return ['DROP TABLE IF EXISTS {t}', 'CREATE TABLE {t} (ts TIMESTAMP, c %s)' % typ,
                        'INSERT INTO {t} VALUES ' + ' '.join('(%d, %s)' % (T0 + i, x) for i in range(int(k))),
                        'SELECT %s(c) FROM {t}' % agg]

            def expect(v, agg=agg):
                x, k = v.split('|')
                return _plain(Decimal(x) * int(k)) if agg == 'SUM' else _plain(Decimal(x))
            out.append(Slot(TAG, 'accumulator', '%s %s' % (agg, typ), '', vtype='raw', source='context:accumulator',
                            meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact'],
                                  'cleanup': ['DROP TABLE IF EXISTS {t}']}))
    return out


INT_TYPES = ('TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'TINYINT UNSIGNED', 'SMALLINT UNSIGNED', 'INT UNSIGNED',
             'BIGINT UNSIGNED')


def cast_slots():
    """The float pool (with the float-to-integer boundaries 2^31, 2^32, 2^63, 2^64) cast to every integer
    type, FLOAT, DOUBLE and a wide DECIMAL."""
    return [Slot(TAG, 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in INT_TYPES + ('FLOAT', 'DOUBLE', 'DECIMAL(38,4)')]


NARROW_TYPES = [
    # column type, row literals, constants, widened type, the exact reference's type, the second route
    ('INT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'INT', 'tag'),
    ('BIGINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'DECIMAL(38,15)', 'BIGINT', 'tag'),
    ('INT UNSIGNED', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5'],
     'DECIMAL(38,15)', 'INT UNSIGNED', 'tag'),
    ('TINYINT UNSIGNED', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '0.5', '2.5'], 'DECIMAL(38,15)',
     'TINYINT UNSIGNED', 'tag'),
    # a tag cannot be a DECIMAL: the plain column and the widened column only
    ('DECIMAL(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'DECIMAL(38,15)', 'DECIMAL(10,1)', None),
    # millisecond rows, written as the adapter renders a TIMESTAMP, against constants with more digits; the
    # second route is the table's timestamp key (the engine's time-range index). No wider temporal type
    ('TIMESTAMP', ["'2020-01-01 00:00:0%d.000'" % k for k in range(4)],
     ["'2020-01-01 00:00:01.%s'" % f for f in ('4', '5', '49', '51', '45', '55', '4999', '5001', '0004', '0005')],
     None, 'DATETIME(3)', 'key'),
]
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def _expect(ref_typ, rows, op, o, v):
    """The package's exact reference, with TDengine's answer for MIN or MAX over no row: no row at all (the
    reference says NULL; SELECT MAX(c) FROM t WHERE <nothing matches> returns an empty result here, as the
    ClickHouse builder adapts its reference to that engine's default value)."""
    e = _expect_narrow(ref_typ, rows, op, o, v)
    if e == ('NULL',):
        return Obs('ok', rows=[])
    return e


def narrowing_slots():
    out = []
    for typ, rows, cons, wide, ref_typ, second in NARROW_TYPES:
        fixture = ['DROP TABLE IF EXISTS {t}', 'CREATE TABLE {t} (ts TIMESTAMP, id INT, c %s)' % typ,
                   'INSERT INTO {t} VALUES ' + ' '.join('(%d, %d, %s)' % (T0 + i, i, r) for i, r in enumerate(rows))]
        cleanup = ['DROP TABLE IF EXISTS {t}']
        if second == 'tag':
            # {t2}: a supertable whose tag c has the same values, one child table with one row per value
            fixture += ['DROP STABLE IF EXISTS {t2}', 'CREATE TABLE {t2} (ts TIMESTAMP, id INT) TAGS (c %s)' % typ]
            fixture += ['CREATE TABLE {t2}_%d USING {t2} TAGS (%s)' % (i, r) for i, r in enumerate(rows)]
            fixture += ['INSERT INTO ' + ' '.join('{t2}_%d VALUES (%d, %d)' % (i, T0 + i, i) for i in range(len(rows)))]
            cleanup.append('DROP STABLE IF EXISTS {t2}')
        elif second == 'key':
            # {t2}: the same instants as the table's own timestamp key
            fixture += ['DROP TABLE IF EXISTS {t2}', 'CREATE TABLE {t2} (c TIMESTAMP, id INT)',
                        'INSERT INTO {t2} VALUES ' + ' '.join('(%s, %d)' % (r, i) for i, r in enumerate(rows))]
            cleanup.append('DROP TABLE IF EXISTS {t2}')
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                paths = {'scan': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('c')))}
                if second:
                    paths[second] = ((), 'SELECT %s FROM {t2} WHERE %s' % (o, pred('c')))
                if wide:
                    paths['widened'] = ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('CAST(c AS %s)' % wide)))
                out.append(Slot(TAG, 'narrowing', typ, '', vtype='raw', fixture=tuple(fixture),
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o, 'cleanup': cleanup,
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _expect(rt, rows, op, o, v)),
                                      'oracles': ['paths']}))
    return out


def context_slots():
    return accumulator_slots() + cast_slots() + narrowing_slots()


# ------------------------------------------------------------------------------------ the suite reader ---
# The suite (test/cases at the release tag) is pytest. Its plain SQL is (1) the string literals that the cases
# pass to the framework's execute(), query() and error() (error: the case expects the statement to fail), in
# source order; a string built with a Python expression (an f-string with a placeholder, %, +, a variable) is
# not a statement and is skipped, as the package's SQLite reader skips a TCL block with a $variable; and (2) the
# query files that the cases feed to the shell (*.in, and the *.sql files that are not data dumps of the tools
# tests), one statement per line. Not read: expected results (*.ans, *.csv), dumps and configurations of the
# tools tests, the cases written in C and Go.
SQL_CALLS = {'execute': False, 'query': False, 'error': True}
DUMP_DIRS = ('81-Tools', '43-Backup', os.path.join('18-StreamProcessing', '20-UseCase'))
_DB = re.compile(r'^\s*(?:create|drop)\s+database\s+(?:if\s+(?:not\s+)?exists\s+)?`?(\w+)`?', re.I)
_USE = re.compile(r'^\s*use\s+`?(\w+)`?\s*;?\s*$', re.I)
# Statements that reach outside the probe's own database or leave work running on the server: marked as
# expected to fail, so the package's readers neither replay nor probe them (as the Databend reader marks
# statements on external storage). Streams, topics and TSMAs compute in the background; FILE reads a file.
OUTSIDE = re.compile(r"^\s*((CREATE|DROP|ALTER|PAUSE|RESUME|START|STOP|RECALCULATE)\s+(OR\s+REPLACE\s+)?"
                     r"(STREAM|TOPIC|CONSUMER|TSMA|RSMA|DNODE|MNODE|QNODE|SNODE|BNODE|ANODE|XNODE|USER|ROLE|MOUNT|"
                     r"TOKEN|ENCRYPT_KEY|EXTERNAL|ALL\s+DNODES|LOCAL|CLUSTER|AGENT|JOB|TASK)\b|"
                     r"(KILL|BALANCE|COMPACT|FLUSH|TRIM|RESET|SPLIT|REDISTRIBUTE|S3MIGRATE|SSMIGRATE|RESTORE|GRANT|"
                     r"REVOKE|ROLLUP|SCAN|MERGE\s+VGROUP)\b)|\bFILE\s+['\"]", re.I)


def _literal(a):
    if isinstance(a, ast.Constant) and isinstance(a.value, str):
        return a.value
    if isinstance(a, ast.JoinedStr) and all(isinstance(x, ast.Constant) and isinstance(x.value, str) for x in a.values):
        return ''.join(x.value for x in a.values)
    return None


def _split(sql):
    """Statements of one string: split at ';' outside string literals."""
    if ';' not in sql.strip().rstrip(';'):
        return [sql.strip().rstrip(';').strip()]
    out, cur = [], []
    for t in tokens(sql):
        if t[0] == 'op' and t[1] == ';':
            out.append(''.join(cur).strip())
            cur = []
        else:
            cur.append(t[1])
    out.append(''.join(cur).strip())
    return [s for s in out if s]


def _own_database(sql, dbs):
    """`db.t1` -> `t1` for the databases that the file itself creates or uses: a probe has one database, its
    own. And CREATE STABLE as CREATE TABLE, the engine's other spelling of the same statement (a table with
    TAGS is a supertable): the package's readers find a table's definition by the words CREATE TABLE."""
    if dbs and '.' in sql:
        toks, out, i = tokens(sql), [], 0
        while i < len(toks):
            k, t = toks[i][0], toks[i][1]
            if k in ('ident', 'bt') and t.strip('`').lower() in dbs and i + 2 < len(toks) and \
                    toks[i + 1][1] == '.' and toks[i + 2][0] in ('ident', 'bt'):
                i += 2
                continue
            out.append(t)
            i += 1
        sql = ''.join(out)
    return re.sub(r'^(\s*create\s+)stable\b', r'\1table', sql, flags=re.I)


def _records(raw):
    """raw: [(sql, expected_error)] or ('', 'reset', dbname) in file order -> the records for the package's
    readers. A CREATE or DROP DATABASE, or the framework's prepare(), starts a new database: the state so far
    is gone ('reset')."""
    dbs = set()
    for r in raw:
        if r[1] == 'reset':
            dbs.add(r[2].lower())
            continue
        for m in (_DB.match(r[0]), _USE.match(r[0])):
            if m:
                dbs.add(m.group(1).lower())
    dbs -= {'information_schema', 'performance_schema'}
    out = []
    for r in raw:
        if r[1] == 'reset':
            out.append(('', 'reset'))
            continue
        sql, err = r
        if _DB.match(sql):
            out.append(('', 'reset'))
            continue
        if _USE.match(sql):
            continue
        out.append((_own_database(sql, dbs), True if OUTSIDE.search(sql) else err))
    return out


def py_records(path):
    try:
        tree = ast.parse(open(path, errors='replace').read())
    except (SyntaxError, ValueError, RecursionError, MemoryError):
        return []
    calls = []
    for n in ast.walk(tree):
        if not (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)):
            continue
        m = n.func.attr
        if m == 'prepare':
            # the framework's tdSql.prepare(dbname="db"): drop and create the database, and use it. Other
            # objects have a prepare() too (a statement handle), so the receiver must be the SQL helper
            recv = n.func.value
            if not (isinstance(recv, ast.Name) and 'sql' in recv.id.lower()):
                continue
            db = 'db'
            for kw in n.keywords:
                if kw.arg == 'dbname' and isinstance(kw.value, ast.Constant) and isinstance(kw.value.value, str):
                    db = kw.value.value
            if n.args and isinstance(n.args[0], ast.Constant) and isinstance(n.args[0].value, str):
                db = n.args[0].value
            if re.fullmatch(r'\w+', db):
                calls.append((n.lineno, n.col_offset, [('', 'reset', db)]))
        elif m in SQL_CALLS and n.args:
            s = _literal(n.args[0])
            if s and s.strip():
                calls.append((n.lineno, n.col_offset, [(x, SQL_CALLS[m]) for x in _split(s)]))
    calls.sort(key=lambda c: c[:2])
    return _records([r for c in calls for r in c[2]])


def line_records(path):
    """A query file: one statement per line; a trailing backslash continues the line, # starts a comment
    line, \\G and ; end a statement."""
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    raw, cur = [], ''
    for line in text.split('\n'):
        s = line.rstrip()
        if not cur and (not s.strip() or s.lstrip().startswith(('#', '--'))):
            continue
        if s.endswith('\\') and not s.endswith('\\G'):
            cur += s[:-1] + ' '
            continue
        cur = (cur + s).strip()
        cur = re.sub(r'(\\G)?\s*;?\s*$', '', cur)
        if cur:
            raw.append((cur, False))
        cur = ''
    return _records(raw)


def suite_files(testdir):
    """[(source, records)] of the suite: Python cases, then query files."""
    cases = os.path.join(testdir, 'cases')
    out, counts = [], {'py': 0, 'in': 0, 'sql': 0, 'statements': 0}
    for root, dirs, fs in os.walk(cases):
        dirs.sort()
        rel = os.path.relpath(root, cases)
        for f in sorted(fs):
            path = os.path.join(root, f)
            if f.endswith('.py'):
                recs, kind = py_records(path), 'py'
            elif f.endswith('.in') or (f.endswith('.sql') and not rel.startswith(DUMP_DIRS)):
                recs, kind = line_records(path), f.rsplit('.', 1)[1]
            else:
                continue
            if any(r[0] for r in recs):
                out.append((os.path.join('test/cases', os.path.relpath(path, cases)), recs))
                counts[kind] += 1
                counts['statements'] += sum(1 for r in recs if r[0])
    return out, counts


# -------------------------------------------------------------------------------------------- harvest ---
# volatile, or reading the session and the server; NOW and TODAY are also written without parentheses
HARVEST_SKIP = re.compile(r'\b(now|today|rand|sleep|database|server_version|server_status|client_version|'
                          r'current_user|user|timezone|generate_totp_\w+|forecast|imputation|anomalycheck|dtw|'
                          r'dtw_path|tlcc)\b|\$|@|\{(v|t\d?)\}', re.I)


def harvest_slots(files, per_key=6, limit=5000):
    dd, out = Deduper(per_key), []
    for src, recs in files:
        for st, err in recs:
            if not st or not re.match(r'\s*SELECT\b', st, re.I) or re.search(r'\bFROM\b', st, re.I):
                continue
            if HARVEST_SKIP.search(st) or len(st) > 2000:
                continue
            for site in sites(st):
                if DENY.match(site.fn) or not dd.take(site):
                    continue
                k = site.value
                out.append(Slot(TAG, 'function', site.fn, site.template, small=(k, k + 1, k + 2), pos=site.argpos,
                                source='harvest:' + src, meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest', 'stmt'), workers=16, log=print, info=None):
    info = info if info is not None else {}
    workers = min(workers, eng.gateways)
    slots = []
    if 'catalog' in sources:
        sigs, ntable, doc_only = catalog()
        fs, nprobed = function_slots(eng, sigs, workers)
        log('tdengine catalog: %d names in funcMgtBuiltins[], %d more in the documentation (%s); %d probed after the '
            'deny list; live integer positions: %d' % (ntable, len(doc_only), ', '.join(doc_only), nprobed, len(fs)))
        ss, found = setting_slots(eng)
        log('  setting slots: %d (%s)' % (len(ss), found))
        info.update({'catalog_names_in_table': ntable, 'catalog_names_doc_only': doc_only,
                     'catalog_names_probed': nprobed, 'function_slots': len(fs), 'settings': found,
                     'setting_slots': [s.obj for s in ss]})
        slots += fs + ss
    if 'context' in sources:
        cs = context_slots()
        log('  context slots: %d' % len(cs))
        slots += cs
    files = None
    if testdir and ('harvest' in sources or 'stmt' in sources):
        files, counts = suite_files(testdir)
        log('  suite: %d Python cases, %d .in and %d .sql query files with plain SQL; %d statements'
            % (counts['py'], counts['in'], counts['sql'], counts['statements']))
        info['suite'] = counts
    if 'harvest' in sources and files:
        hs = harvest_slots(files)
        log('  harvested slots: %d' % len(hs))
        slots += hs
    if 'stmt' in sources and files:
        slots += stmt.build(eng, TAG, files, TAG, workers, log=log)
    return slots
