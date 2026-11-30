"""StarRocks surfaces (Doris, its sibling, reuses them: doris.py).

Catalog: SHOW FULL BUILTIN FUNCTIONS and the integer-valued session variables.
Contexts: the decimal and integer accumulators, decimal literal width and
casts, with StarRocks DDL, and the constant-narrowing patterns of wide.py.
Harvest and statement slots: StarRocks' SQL tests (test/sql)."""
from decimal import Decimal

from .. import values as V
from ..core import Slot

DDL = ("CREATE TABLE {t}(id INT, c %s) DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
       "PROPERTIES('replication_num' = '1')")


def accumulator_slots():
    out = []
    for typ, p, s in (('DECIMAL(38,0)', 38, 0), ('DECIMAL(18,0)', 18, 0), ('DECIMAL(38,10)', 38, 10),
                      ('DECIMAL(76,0)', 76, 0), ('BIGINT', 19, 0), ('LARGEINT', 39, 0)):
        if typ == 'BIGINT':
            xs = [2**62, 2**63 - 1]
        elif typ == 'LARGEINT':
            xs = [2**126, 2**127 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, typ=typ):
            x, k = v.split('|')
            return ['DROP TABLE IF EXISTS {t}', DDL % typ,
                    'INSERT INTO {t} VALUES ' + ', '.join('(%d, %s)' % (i, x) for i in range(int(k))),
                    'SELECT SUM(c) FROM {t}']

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot('starrocks', 'accumulator', 'SUM ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def decimal_width_slots():
    b = '12345678912345678912345678912345.567891'
    fixture = (DDL.replace('c %s', 'a DECIMAL(38,6), b DECIMAL(38,6)'),
               "INSERT INTO {t} VALUES (1, 1.000000, %s)" % b)
    pool = [V.zero_padded_literal(w) for w in (1, 9, 10, 18, 19, 20, 30, 31, 32, 33, 40)]
    exp = lambda v: (str(Decimal(v) * Decimal(b)),)      # noqa: E731
    return [Slot('starrocks', 'decimal-width', 'literal * column', '', vtype='raw', fixture=fixture,
                 source='context:decimal-width',
                 meta={'paths': {'literal': ((), 'SELECT {v} * b FROM {t}')}, 'expect': exp,
                       'pool': pool, 'null_or_error_ok': True, 'oracles': ['paths']})]


def cast_slots():
    return [Slot('starrocks', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in ('FLOAT', 'DOUBLE', 'DECIMAL(38,4)', 'BIGINT', 'LARGEINT')]


# ---------------------------------------------------------------------- the test suite ----
# StarRocks' SQL tests (test/sql/<group>/T/<test>) are plain statements under "-- name:" headers, with "shell:" and
# "function:" directives the harness runs; they give the harvest (function arguments of self-contained SELECTs) and
# the statement slots, with the MySQL family's isolation.
import os
import re

_DIRECTIVE = re.compile(r'^\s*(shell|function|--|#)\b|^\s*--', re.I)


def sr_records(path):
    """(statement, expected_error) per statement of a StarRocks T file; a "-- name:" header starts a new test."""
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    out, cur = [], []
    for line in text.split('\n'):
        st = line.strip()
        if st.lower().startswith('-- name:'):
            if cur:
                out.append((' '.join(cur).strip().rstrip(';'), None))
                cur = []
            out.append(('', 'reset'))
            continue
        if not st or (_DIRECTIVE.match(st) and not cur):
            continue
        cur.append(st)
        if st.endswith(';'):
            out.append((' '.join(cur).strip().rstrip(';'), None))
            cur = []
    if cur:
        out.append((' '.join(cur).strip().rstrip(';'), None))
    return [r for r in out if r[1] == 'reset' or r[0]]


def test_files(testdir):
    for root, _, files in sorted(os.walk(testdir)):
        if os.path.basename(root) != 'T':
            continue
        for f in sorted(files):
            yield os.path.join(root, f)


def harvest_slots(testdir, per_key=6, limit=4000):
    from .harvest import sites, Deduper
    dd, out = Deduper(per_key), []
    for path in test_files(testdir):
        for sql, err in sr_records(path):
            if err or not re.match(r'\s*SELECT\b', sql, re.I) or re.search(r'\bFROM\b', sql, re.I):
                continue
            for site in sites(sql):
                if DENY.match(site.fn or '') or not dd.take(site):      # volatile or sleeping, as in the catalog
                    continue
                k = site.value
                out.append(Slot('starrocks', 'function', site.fn, site.template, small=(k, k + 1, k + 2),
                                pos=site.argpos, source='harvest:' + os.path.relpath(path, testdir),
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


# ---------------------------------------------------------- the catalog and the settings ----
# StarRocks lists its built-in functions with their signatures (SHOW FULL BUILTIN FUNCTIONS: signature, return type,
# function type), and so does Doris, its sibling (doris.py); the module's first line predates that use. Every scalar
# or aggregate overload with an integer parameter gives an arity, and the integer positions are inferred by probing,
# as on every engine (common.infer_int_slots). The settings are the integer-valued session variables of SHOW
# VARIABLES, set with SET and read back with SELECT @@name, on a fresh session per probe.
from .common import infer_int_slots, parallel_map      # noqa: E402

INT_TYPES = ('TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'LARGEINT')
WRAP = ("SELECT IF(LENGTH(CAST(x AS STRING)) <= 256, CAST(x AS STRING), NULL), LENGTH(CAST(x AS STRING)) "
        "FROM (SELECT %CALL% AS x) d")
WRAP_RAW = "SELECT %CALL%"                  # a result that does not cast to a string (an array, a map, a bitmap)
AGG_FROM = ("(SELECT 1 AS i UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 "
            "UNION ALL SELECT 6) n")
WRAP_AGG = "SELECT CAST(%CALL% AS STRING) FROM " + AGG_FROM
WRAP_AGG_RAW = "SELECT %CALL% FROM " + AGG_FROM
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
FILLERS = ["'abcdefghij'", "3", "'a.b.c.d'", "'.'", "'2000-01-01 12:34:56'", "1.5", "[10, 20, 30]", "'[10,20,30]'",
           "'+08:00'", "'$[1]'", "parse_json('[10,20,30]')"]
# volatile, sleeping, or reading the session, the user or the system
DENY = re.compile(r'^(__\w*|rand\w*|random\w*|uuid\w*|now|current_\w*|curdate|curtime|localtime\w*|utc_\w*|sleep|'
                  r'connection_id|database|schema|user|session_user|system_user|version|last_query_id|'
                  r'get_query_profile|query_id|catalog|is_role_in_session|host_name|session_id|sequence_\w*|'
                  # calls that kill the 4.1.6 back end while the slots are found (SIGSEGV): the
                  # aggregate-state combinators (CAST(any_value_state(1) AS STRING), MysqlColumnSerializer::serialize),
                  # ds_hll_accumulate(1) (HllSketchAggregateFunction), histogram(1, 3, i) (HistogramAggregationFunction)
                  # and histogram_hll_ndv(1, i) (HistogramHllNdvAggregateFunction), each over a six-row subquery
                  r'\w+_(state|merge|union|combine)|ds_hll_\w+|ds_theta_\w+|histogram\w*)$', re.I)


# a statement that fails because a back end is down (a call that crashed it, or the restart after one)
DOWN = ('backend node not found', 'crash of backends', 'connection reset', 'lost connection', 'backend not alive',
        'no available backend', 'thrift_rpc_error', 'rpc failed')
ALIVE = "SELECT repeat('ab', 2)"            # needs a back end (the front end answers SELECT 1 alone)


def _backend_up(eng, wait=900):
    """wait until a back end answers again (it restarts by itself after a crash)"""
    import time
    t0 = time.time()
    while time.time() - t0 < wait:
        if eng.run([ALIVE]).ok:
            return True
        time.sleep(10)
    return False


class _Watched:
    """the engine, noting in the calling thread whether a statement failed because a back end was down"""

    def __init__(self, eng):
        import threading
        self._e, self._tl = eng, threading.local()

    def __getattr__(self, k):
        return getattr(self._e, k)

    def run(self, prog, **kw):
        o = self._e.run(prog, **kw)
        if not o.ok and any(m in (o.err or '').lower() for m in DOWN):
            self._tl.down = True
        return o

    def mark(self):
        self._tl.down = False

    def was_down(self):
        return getattr(self._tl, 'down', False)


SETTING_DENY = re.compile(r'(timeout|time|_ms$|_s$|second|memory|mem_|_mem|thread|dop|parallel|instance|buffer|'
                          r'spill|cache|load|connection|wait|lock|sql_select_limit|packet|(^|_)io_|net_|profile|'
                          r'runtime_filter|scan_|exec_|pipeline|sink|batch_size|chunk)', re.I)


def catalog(eng, show='SHOW FULL BUILTIN FUNCTIONS'):
    """{name: (is_aggregate, arities)} of the overloads with an integer parameter, and the number of names listed"""
    o = eng.run([show])
    if not o.ok:
        raise RuntimeError('%s: %s' % (show, o.err))
    sigs, names = {}, set()
    for row in o.rows:
        sig, typ = row[0].strip("'"), row[2].strip("'")
        if re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*', sig) and not typ:
            # a name without its signature (Doris 4.1 lists names only): every arity from 1 to 4 is probed, as on
            # Databend, whose catalog has no signatures either; an aggregate answers a one-row call too
            names.add(sig)
            if not DENY.match(sig):
                sigs[sig] = (False, {1, 2, 3, 4})
            continue
        m = re.match(r'^([A-Za-z_][A-Za-z0-9_]*)\((.*)\)$', sig)
        if not m:
            continue
        name, params = m.group(1), [x.strip() for x in m.group(2).split(',') if x.strip()]
        names.add(name)
        if typ not in ('Scalar', 'Aggregate') or DENY.match(name) or not 1 <= len(params) <= 4:
            continue
        if not any(p.upper() in INT_TYPES for p in params):
            continue
        agg, ars = sigs.get(name, (typ == 'Aggregate', set()))
        ars.add(len(params))
        sigs[name] = (agg or typ == 'Aggregate', ars)
    return {n: (agg, sorted(ars)) for n, (agg, ars) in sigs.items()}, len(names)


def function_slots(eng, sigs, engine='starrocks', workers=8, log=print):
    w = _Watched(eng)
    crashed = []

    def one(item):
        name, (agg, arities) = item
        tries = ([(WRAP_AGG, ['i'] + FILLERS[:3], [('len', 0, 'len')]), (WRAP_AGG_RAW, ['i'] + FILLERS[:3], [])]
                 if agg else [(WRAP, FILLERS, FN_MEASURES), (WRAP_RAW, FILLERS, [('num', 0, 'num')])])
        # a back end that goes down (under this call or another worker's) fails what is probed meanwhile: the
        # function is probed again, from the start, once a back end answers (at most three times)
        for attempt in range(3):
            w.mark()
            out = []
            for wrap, fill, meas in tries:
                out = infer_int_slots(w, engine, name, arities, fill, lambda c, wr=wrap: wr.replace('%CALL%', c),
                                      max_combos=24, meta={'measures': meas, 'size_like': True,
                                                           'oracles': ['wrap', 'monotonic']})
                if out:
                    break
            keep = []                                   # a slot must give the same answer twice
            for s in out:
                q = s.query.replace('{v}', '1')
                a, b = w.run([q]), w.run([q])
                if a.ok and b.ok and a.key() == b.key():
                    keep.append(s)
            if not w.was_down():
                return keep
            crashed.append(name)
            _backend_up(eng)
        return keep
    out = parallel_map(one, sorted(sigs.items()), workers)
    if crashed:
        log('  probed again after a back end was down: %s' % ', '.join(sorted(set(crashed))))
    return out


def setting_slots(eng, engine='starrocks'):
    o = eng.run(['SHOW VARIABLES'])
    out = []
    for row in o.rows:                    # StarRocks: name, value; Doris: name, value, default, changed
        name, val = row[0], row[1]
        n, v = name.strip("'"), (val or '').strip("'")
        if not re.fullmatch(r'-?\d+', v) or SETTING_DENY.search(n):
            continue
        out.append(Slot(engine, 'setting', n, 'SELECT @@%s' % n, setup=('SET %s = {v}' % n,), small=(100, 101, 102),
                        meta={'readback': True, 'fresh': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


def build(eng, testdir=None, sources=('context',), workers=8, log=print):
    slots = []
    if 'catalog' in sources:
        sigs, nall = catalog(eng)
        fs = function_slots(eng, sigs, 'starrocks', workers, log=log)
        ss = setting_slots(eng, 'starrocks')
        log('starrocks catalog: %d functions listed, %d with an integer parameter; live integer positions: %d; '
            'setting slots: %d' % (nall, len(sigs), len(fs), len(ss)))
        slots += fs + ss
    slots += accumulator_slots() + decimal_width_slots() + cast_slots()
    from . import wide
    slots += wide.starrocks()
    wide.float32_exact(slots)
    log('starrocks slots so far (catalog and context): %d' % len(slots))
    if testdir:
        if 'harvest' in sources:
            hs = harvest_slots(testdir)
            log('  harvested slots: %d' % len(hs))
            slots += hs
        if 'stmt' in sources:
            from . import stmt
            files = [(os.path.relpath(p, testdir), sr_records(p)) for p in test_files(testdir)]
            slots += stmt.build(eng, 'starrocks', files, 'mysql', min(workers, 8), limit=2000, log=log)
    return slots
