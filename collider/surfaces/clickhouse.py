"""ClickHouse surfaces.

Catalog: system.functions (call forms from the 'syntax' column, argument
positions inferred by probing, as for SQLite), system.settings. Harvest:
tests/queries/0_stateless/*.sql, self-contained SELECTs. Contexts: the generic
accumulator, cast, temporal cast and constant narrowing fixtures, on session
temporary tables. ClickHouse reads a decimal literal as Float64, so the decimal
literal width context does not apply."""
import os
import re
from decimal import Decimal

from .. import values as V
from ..core import Slot
from .common import infer_int_slots, parallel_map
from .harvest import tokens, sites, Deduper
from .mysql import _expect_narrow

WRAP = ("SELECT if(length(toString(x)) <= 256, toString(x), NULL), length(toString(x)), toTypeName(x) "
        "FROM (SELECT %CALL% AS x)")
WRAP_AGG = "SELECT toString(%CALL%) FROM (SELECT number + 1 AS i FROM numbers(6))"
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
FILLERS = ["'abcdefghij'", "3", "'a.b.c.d'", "'.'", "toDateTime('2000-01-01 12:34:56', 'UTC')", "1.5",
           "[10, 20, 30]", "'[10,20,30]'", "toDate('2000-01-01')", "'UTC'"]
DENY = re.compile(r'^(rand|now|today|yesterday|sleep|generateUUID|generateULID|generateSnowflake|randomString|'
                  r'randomFixedString|randomPrintableASCII|randomStringUTF8|fuzzBits|throwIf|currentDatabase|'
                  r'currentUser|currentRoles|currentProfiles|enabledRoles|enabledProfiles|defaultRoles|hostName|'
                  r'fqdn|uptime|version|revision|serverUUID|getSetting|getMacro|getServerPort|displayName|'
                  r'blockNumber|rowNumberInBlock|rowNumberInAllBlocks|runningAccumulate|runningDifference|'
                  r'neighbor|blockSize|blockSerializedSize|materialize|ignore|identity|initializeAggregation|'
                  r'file|url|s3|hdfs|azure|dictGet|dictHas|joinGet|getOSKernelVersion|tcpPort|shardNum|'
                  r'shardCount|transactionID|transactionLatestSnapshot|filesystem|queryID|initialQueryID|'
                  r'zookeeperSessionUptime|catboostEvaluate|addressTo|demangle|trap|connectionId|'
                  r'connection_id|timezone|serverTimezone|timeZone|serverTimeZone|getClientHTTPHeader|'
                  r'globalVariable|buildId|errorCodeToName|lowCardinalityIndices|lowCardinalityKeys|'
                  r'nested|getSubcolumn|__)', re.I)


def catalog(eng):
    o = eng.run(["SELECT name, is_aggregate, syntax FROM system.functions WHERE alias_to = '' ORDER BY name"])
    sigs = {}
    for name, agg, syn in o.rows:
        n = name.strip("'")
        if DENY.match(n):
            continue
        arities = set()
        for fn, args in re.findall(r'([A-Za-z_][A-Za-z0-9_]*)\(([^()]*)\)', (syn or '').strip("'")):
            if fn != n:
                continue
            parts = [a for a in re.sub(r'\[[^\]]*\]', '', args).split(',') if a.strip()]
            full = [a for a in args.replace('[', '').replace(']', '').split(',') if a.strip()]
            for k in (len(parts), len(full)):
                if 1 <= k <= 4:
                    arities.add(k)
        sigs[n] = (agg.strip("'") in ('1', 'true'), sorted(arities) or [1, 2, 3])
    return sigs


def function_slots(eng, sigs, workers=32):
    items = sorted(sigs.items())

    def one(item):
        name, (agg, arities) = item
        if agg:
            wrap, fill, meas = WRAP_AGG, ['i'] + FILLERS[:3], [('len', 0, 'len')]
        else:
            wrap, fill, meas = WRAP, FILLERS, FN_MEASURES
        out = infer_int_slots(eng, 'clickhouse', name, arities, fill, lambda c, w=wrap: w.replace('%CALL%', c),
                              max_combos=24,
                              meta={'measures': meas, 'size_like': True, 'kind_col': None if agg else 2,
                                    'oracles': ['wrap', 'monotonic']})
        # a slot must give the same answer twice: block- or clock-dependent functions drop out
        keep = []
        for s in out:
            q = s.query.replace('{v}', '1')
            a, b = eng.run([q]), eng.run([q])
            if a.ok and b.ok and a.key() == b.key():
                keep.append(s)
        return keep
    return parallel_map(one, items, workers)


SETTING_DENY = re.compile(r'^(max_execution_time|max_memory_usage|max_result_bytes|result_overflow_mode|'
                          r'session_timeout|max_threads|max_insert_threads|max_download_threads|'
                          r'max_parsing_threads|max_final_threads|max_alter_threads|readonly|'
                          r'output_format_tsv_crlf_end_of_line|enable_http_compression|http_\w+)$')


def setting_slots(eng):
    o = eng.run(["SELECT name, type FROM system.settings WHERE type IN ('UInt64', 'Int64', 'UInt32', 'Int32', "
                 "'NonZeroUInt64', 'Seconds', 'Milliseconds', 'UInt64Auto', 'Float', 'Double', 'MaxThreads') "
                 "AND NOT readonly AND is_obsolete = 0 ORDER BY name"])
    out = []
    for name, typ in o.rows:
        n = name.strip("'")
        if SETTING_DENY.match(n):
            continue
        out.append(Slot('clickhouse', 'setting', n, "SELECT value FROM system.settings WHERE name = '%s'" % n,
                        setup=('SET %s = {v}' % n,), small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# --------------------------------------------------------------- contexts ---
def accumulator_slots():
    out = []
    for typ, p, s in (('Decimal(38,0)', 38, 0), ('Decimal(18,0)', 18, 0), ('Decimal(38,10)', 38, 10),
                      ('Decimal(76,0)', 76, 0), ('Int64', 19, 0), ('UInt64', 20, 0), ('Int128', 39, 0)):
        if typ == 'Int64':
            xs = [2**62, 2**63 - 1]
        elif typ == 'UInt64':
            xs = [2**63, 2**64 - 1]
        elif typ == 'Int128':
            xs = [2**126, 2**127 - 1]
        else:
            xs = [Decimal(10) ** (p - s - 1), (Decimal(10) ** p - 1).scaleb(-s)]
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, typ=typ):
            x, k = v.split('|')
            return ['CREATE TEMPORARY TABLE {t} (id Int32, c %s) ENGINE = Memory' % typ,
                    'INSERT INTO {t} VALUES ' + ', '.join("(%d, '%s')" % (i, x) for i in range(int(k))),
                    'SELECT sum(c) FROM {t}']

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot('clickhouse', 'accumulator', 'SUM ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def cast_slots():
    return [Slot('clickhouse', 'cast', t, 'SELECT CAST({v} AS %s)' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': [('num', 0, 'num')], 'oracles': ['monotonic']})
            for t in ('Float32', 'Float64', 'Decimal(38,4)', 'Int64', 'Int128')]


def temporal_cast_slots():
    pool = ["'2024-06-15 12:00:00%s'" % f for f in V.FRACTIONS] + \
           ["'2024-06-15 23:59:59%s'" % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    out = []
    for k in (0, 3, 6):
        out.append(Slot('clickhouse', 'temporal-cast', 'DateTime64(%d)' % k, '', vtype='raw',
                        source='context:temporal-cast',
                        meta={'paths': {'direct': ((), "SELECT toDateTime64({v}, %d, 'UTC')" % k),
                                        'twostep': ((), "SELECT toDateTime64(toDateTime64({v}, 9, 'UTC'), %d, 'UTC')" % k)},
                              'pool': pool, 'oracles': ['paths']}))
    return out


NARROW_TYPES = [
    ('Int32', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'Decimal(40,15)', 'INT'),
    ('Int64', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING], 'Decimal(40,15)', 'BIGINT'),
    ('UInt32', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5'], 'Decimal(40,15)',
     'INT UNSIGNED'),
    ('UInt8', [str(x) for x in range(0, 7)], ['-0.5', '-1', '-1.5', '0.5', '2.5'], 'Decimal(40,15)', 'TINYINT UNSIGNED'),
    ('Decimal(10,1)', ['1.0', '1.5', '2.0', '2.5', '3.0'], ['1.45', '1.55', '2.05', '2.25', '2.45', '2.55'],
     'Decimal(40,15)', 'DECIMAL(10,1)'),
]
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'min(c)', 'max(c)']


def narrowing_slots():
    out = []
    for typ, rows, cons, wide, ref_typ in NARROW_TYPES:
        fixture = ('CREATE TEMPORARY TABLE {t} (id Int32, c %s) ENGINE = Memory' % typ,
                   'INSERT INTO {t} (id, c) VALUES ' + ', '.join('(%d, %s)' % (i, r) for i, r in enumerate(rows)))
        for op in OPS:
            for o in OUTS:
                pred = (lambda col: '%s BETWEEN {v} AND %s' % (col, rows[-1])) if op == 'BETWEEN' else \
                       (lambda col, op=op: '%s %s {v}' % (col, op))
                paths = {
                    'scan': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('c'))),
                    'widened': ((), 'SELECT %s FROM {t} WHERE %s' % (o, pred('CAST(c AS %s)' % wide))),
                }
                out.append(Slot('clickhouse', 'narrowing', typ, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o,
                                      'expect': (lambda v, rt=ref_typ, rows=rows, op=op, o=o:
                                                 _ch_expect(rt, rows, op, o, v)),
                                      'oracles': ['paths']}))
    return out


def _ch_expect(typ, rows, op, out, v):
    e = _expect_narrow(typ, rows, op, {'min(c)': 'MIN(c)', 'max(c)': 'MAX(c)'}.get(out, out), v)
    if e is None or out == 'count(*)':
        return e
    # ClickHouse min/max over no rows is the type's default (0), not NULL
    return ('0',) if e == ('NULL',) else (e[0].strip("'"),)


# ----------------------------------------------------------------- harvest ---
def ch_statements(path):
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    out, cur = [], []
    for t in tokens(text):
        if t[0] in ('lcomment', 'bcomment'):
            continue
        cur.append(t[1])
        if t[0] == 'op' and t[1] == ';':
            st = ''.join(cur).strip().rstrip(';').strip()
            if st:
                out.append(st)
            cur = []
    return out


SELF_CONTAINED = re.compile(r'\bFROM\s+(numbers\s*\(|system\.one\b|zeros\s*\(|\()', re.I)


def harvest_slots(testdir, per_key=6, limit=5000):
    dd, out = Deduper(per_key), []
    files = sorted(f for f in os.listdir(testdir) if f.endswith('.sql'))
    for name in files:
        for st in ch_statements(os.path.join(testdir, name)):
            if not re.match(r'\s*SELECT\b', st, re.I):
                continue
            froms = re.findall(r'\bFROM\b', st, re.I)
            if froms and len(SELF_CONTAINED.findall(st)) < len(froms):
                continue
            if re.search(r'rand|now\(|today\(|sleep|generateUUID|currentDatabase|system\.(?!one\b)|\{|\$|'
                         r'\bfile\(|\burl\(|\bs3\(|\bremote', st, re.I):
                continue
            for site in sites(st):
                if DENY.match(site.fn) or site.fn.lower() in ('numbers', 'zeros', 'settings'):
                    continue
                if not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('clickhouse', 'function', site.fn, site.template, small=(k, k + 1, k + 2),
                                pos=site.argpos, source='harvest:0_stateless/' + name,
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    slots = []
    if 'catalog' in sources:
        sigs = catalog(eng)
        fs = function_slots(eng, sigs, workers)
        log('clickhouse catalog: %d functions; live integer positions: %d' % (len(sigs), len(fs)))
        ss = setting_slots(eng)
        log('  setting slots: %d' % len(ss))
        slots += fs + ss
    if 'context' in sources:
        cs = accumulator_slots() + cast_slots() + temporal_cast_slots() + narrowing_slots()
        cs += _wide('clickhouse')
        _f32(cs)
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and testdir:
        hs = harvest_slots(testdir)
        log('  harvested slots from %s: %d' % (testdir, len(hs)))
        slots += hs
    if 'stmt' in sources and testdir:
        from . import stmt
        files = [('0_stateless/' + n, stmt.ch_records(os.path.join(testdir, n)))
                 for n in sorted(os.listdir(testdir)) if n.endswith('.sql')]
        slots += stmt.build(eng, 'clickhouse', files, 'clickhouse', workers, log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


def _f32(cs):
    """The float32 reference on the single-precision casts (surfaces/wide.py)."""
    from . import wide
    wide.float32_exact(cs)
