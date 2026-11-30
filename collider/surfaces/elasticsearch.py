"""Elasticsearch (ES|QL) slot builder.

Four sources, as for the SQL engines. No slot is written for one function or one bug: each source
enumerates a whole surface, and the package's liveness probe decides which positions are slots.

  catalog   every function and operator that the documentation at the release tag lists (the generated
            definition files with typed signatures: 231 functions, 22 operators), plus the functions of
            the registration table in the source that the documentation leaves out. {v} goes into every
            position of every arity; the other positions are filled by type; the first filling under
            which the answers at 1, 2 and 3 differ is the slot (the package's rule,
            surfaces/common.infer_int_slots, with typed fillers as in its DuckDB builder).
            Settings: the integer query settings (SET ...;) of the documentation, and every `esql.*`
            cluster setting with an integer value that the node lists and accepts at run time: set,
            read back, restored, on a second node; and its effect on four fixed queries there.
  harvest   the ES|QL specification tests at the release tag: every integer literal that is a whole
            argument of a function call, and every run of digits in a string argument, chosen by the
            surfaces/harvest.sites and its Deduper.
  stmt      the same statements, every integer literal anywhere, chosen by the package's
            surfaces/stmt.stmt_sites, capped by the rule of its candidates(), made into slots by its
            make_slot and kept by its validate (live and stable at three base values).
  context   fixtures: the integer arguments of the language's commands; a constant compared with a
            stored integer field along the routes the engine has; a stored integer read back along
            those routes; the exact sum and average of stored integers; casts; temporal casts.
"""
import dataclasses
import hashlib
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from itertools import islice, product

from .. import values as V
from ..core import Obs, Slot
from . import harvest as H
from . import stmt as ST
from .common import live
from .mysql import _expect_narrow

from . import elasticsearch_suite as suite

VV = '@@V@@'
DOCS = suite.SRC + '/docs/reference/query-languages/esql/kibana/generated'
REGISTRY = suite.SRC + '/x-pack/plugin/esql/src/main/java/org/elasticsearch/xpack/esql/expression/function'
SMALL = (1, 2, 3)
MAX_COMBOS = 24

# Must not be called: sleep, random, time-dependent, network or file access.
#   now, trange            the clock
#   delay                  sleeps (snapshot builds only)
#   sample                 a random sample
#   text_embedding, embedding   call an inference endpoint (network)
DENY = re.compile(r'^(now|trange|delay|sample|text_embedding|embedding)$', re.I)
# Statements of the suite that are not replayed: the functions above, the commands that sample at
# random (SAMPLE, SET approximation), call an inference endpoint (COMPLETION, RERANK), or read files or
# the network (EXTERNAL, IP_LOCATION with its downloaded database, the regex_file and database_file
# options that name a file of the node).
STMT_DENY = re.compile(r'\b(now|trange|delay|sample|text_embedding|embedding)\s*\(|'
                       r'\b(sample|completion|rerank|external|ip_location|approximation|regex_file|'
                       r'database_file)\b', re.I)


def J(obj):
    """JSON text of an adapter request; the marker VV becomes the slot's {v}."""
    return json.dumps(obj).replace('"%s"' % VV, '{v}')


def pmap(fn, items, workers):
    out = []
    with ThreadPoolExecutor(workers) as ex:
        for r in ex.map(fn, items):
            out.extend(r)
    return out


DROP = '{"@rest": "DELETE /{t}", "@ok": [404], "@quiet": true}'


def rest(method_path, body=None, **kw):
    d = {'@rest': method_path}
    if body is not None:
        d['body'] = body
    d.update(kw)
    return J(d)


def index_fixture(mapping, docs, name='{t}', settings=None):
    """A read-only index, created once per slot (the adapter's @once)."""
    st = dict({'number_of_replicas': 0}, **(settings or {}))
    nd = []
    for d in docs:
        nd += [{'index': {'_id': str(d['id'])} if 'id' in d else {}}, d]
    return (J({'@rest': 'DELETE /' + name, '@ok': [404], '@once': True}),
            J({'@rest': 'PUT /' + name, 'body': {'settings': st, 'mappings': {'properties': mapping}}}),
            J({'@rest': 'POST /%s/_bulk?refresh=true' % name, 'ndjson': nd}))


# ----------------------------------------------------------------------------- catalog ---
def catalog():
    """(functions, operators, registry-only names) of the documentation and the source at the tag."""
    fns = []
    for d in ('x-pack-esql/definition/functions', 'x-pack-esql-function-math/definition/functions'):
        base = os.path.join(DOCS, d)
        for f in sorted(os.listdir(base)):
            fns.append(json.load(open(os.path.join(base, f), encoding='utf-8')))
    base = os.path.join(DOCS, 'x-pack-esql/definition/operators')
    ops = [json.load(open(os.path.join(base, f), encoding='utf-8')) for f in sorted(os.listdir(base))]
    # names of the registration table that the documentation does not list
    src = open(os.path.join(REGISTRY, 'EsqlFunctionRegistry.java'), encoding='utf-8').read()
    a = src.index('private static FunctionDefinition[][] functions()')
    b = src.index('private static FunctionDefinition[][] snapshotFunctions()')
    classes = set(re.findall(r'(\w+)\.DEFINITION', src[a:b]))
    documented = {f['name'] for f in fns}
    extra = []
    for root, _, files in os.walk(REGISTRY):
        for f in files:
            if f.endswith('.java') and f[:-5] in classes:
                t = open(os.path.join(root, f), encoding='utf-8').read()
                m = re.search(r'FunctionDefinition\s+DEFINITION\s*=\s*(.*?);', t, re.S)
                n = re.search(r'\.name\(\s*"([a-z0-9_]+)"', m.group(1)) if m else None
                if n and n.group(1) not in documented:
                    extra.append(n.group(1))
    return fns, ops, sorted(extra)


# Typed fillers: what stands in the positions that do not hold {v}. The first entry is the plain one;
# the others are alternatives that make more calls live (a multi-value for the mv_ functions, a
# longer string, a number inside a small range).
POINT, POLY = '"POINT(12.5 41.9)"', '"POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))"'
POLY2 = '"POLYGON((0 0, 5 1, 10 0, 9 5, 10 10, 5 8, 0 10, 2 5, 0 0))"'      # with detail to simplify
FILL = {
    'integer': ['3', '[10, 20, 30, 40, 50]', '100', '0'],
    'long': ['3::long', '[10, 20, 30, 40, 50]::long', '100::long', '0::long'],
    'unsigned_long': ['3::unsigned_long', '[10, 20, 30, 40, 50]::unsigned_long'],
    'double': ['1.5', '[1.5, 2.5, 3.5, 4.5, 5.5]', '123.456'],
    'keyword': ['"abcdefghij"', '"a.b.c.d"', '["a", "b", "c", "d", "e"]', '"2020-06-15T12:30:45.678Z"'],
    'text': ['"abcdefghij"', '"a.b.c.d"'],
    'boolean': ['true'],
    'date': ['TO_DATETIME("2020-06-15T12:30:45.678Z")'],
    'date_nanos': ['TO_DATE_NANOS("2020-06-15T12:30:45.678901234Z")'],
    'time_duration': ['1 hour'],
    'date_period': ['1 day'],
    'ip': ['TO_IP("192.168.1.77")', 'TO_IP("2001:db8:85a3::8a2e:370:7334")'],
    'version': ['TO_VERSION("1.2.3")'],
    'geo_point': ['TO_GEOPOINT(%s)' % POINT],
    'cartesian_point': ['TO_CARTESIANPOINT(%s)' % POINT],
    'geo_shape': ['TO_GEOSHAPE(%s)' % POLY, 'TO_GEOSHAPE(%s)' % POLY2],
    'cartesian_shape': ['TO_CARTESIANSHAPE(%s)' % POLY, 'TO_CARTESIANSHAPE(%s)' % POLY2],
    'geohash': ['ST_GEOHASH(TO_GEOPOINT(%s), 4)' % POINT],
    'geotile': ['ST_GEOTILE(TO_GEOPOINT(%s), 4)' % POINT],
    'geohex': ['ST_GEOHEX(TO_GEOPOINT(%s), 4)' % POINT],
    'dense_vector': ['TO_DENSE_VECTOR([1.0, 2.0, 3.0])'],
}
# in an aggregation the column i of six rows comes first
FILL_AGG = dict(FILL, integer=['i', '3', '100', '0'], long=['i::long', '3::long'],
                double=['i::double', '1.5', '50.0'], keyword=['i::keyword', '"abcdefghij"'],
                unsigned_long=['i::unsigned_long', '3::unsigned_long'])
# over the time-series fixture, its fields
FILL_TS = dict(FILL, counter_long=['c'], counter_integer=['ci'], counter_double=['cd'], double=['g', '1.5', '50.0'],
               integer=['gi', '3', '100'], long=['gl', '3::long'], keyword=['host', '"abcdefghij"'],
               time_duration=['10 minute', '1 hour'], date=['@timestamp', 'TO_DATETIME("2024-05-01T10:00:00Z")',
                                                           'TO_DATETIME("2024-05-01T11:00:00Z")'], date_nanos=[])
NUMERIC = ('integer', 'long', 'unsigned_long', 'double')
ROWS6 = 'ROW i = [1, 2, 3, 4, 5, 6] | MV_EXPAND i | '
# kind of function -> the statements a call is tried in: (statement, fillers, measures, needs the
# time-series fixture)
WRAPS = {
    'scalar': [('ROW x = %CALL%', FILL, None, False)],
    'agg': [(ROWS6 + 'STATS x = %CALL%', FILL_AGG, None, False)],
    'grouping': [(ROWS6 + 'STATS c = COUNT(*) BY x = %CALL% | SORT x', FILL_AGG, [('rows', 0, 'rows')], False),
                 ('FROM {t} | STATS c = COUNT(*) BY x = %CALL% | SORT x', FILL_TS, [('rows', 0, 'rows')], True)],
    'time_series_agg': [('TS {t} | STATS x = MAX(%CALL%) BY host, tb = TBUCKET(20 minute) | SORT host, tb',
                         FILL_TS, None, True)],
}
TS_MAPPING = {'@timestamp': {'type': 'date'}, 'host': {'type': 'keyword', 'time_series_dimension': True},
              'g': {'type': 'double', 'time_series_metric': 'gauge'},
              'gi': {'type': 'integer', 'time_series_metric': 'gauge'},
              'gl': {'type': 'long', 'time_series_metric': 'gauge'},
              'c': {'type': 'long', 'time_series_metric': 'counter'},
              'ci': {'type': 'integer', 'time_series_metric': 'counter'},
              'cd': {'type': 'double', 'time_series_metric': 'counter'}}
TS_SETTINGS = {'mode': 'time_series', 'routing_path': ['host'],
               'time_series': {'start_time': '2024-05-01T00:00:00Z', 'end_time': '2024-05-03T00:00:00Z'}}


def ts_docs(minutes=40):
    out = []
    for h in ('a', 'b'):
        for m in range(minutes):
            k = m + (7 if h == 'b' else 0)
            out.append({'@timestamp': '2024-05-01T%02d:%02d:00Z' % (10 + m // 60, m % 60), 'host': h,
                        'g': 1.5 * (k % 11), 'gi': k % 13, 'gl': 1000 + k % 17, 'c': 100 * k + k * k,
                        'ci': 3 * k, 'cd': 0.5 * k * k})
    return out


def ts_fixture(name='{t}', minutes=40):
    return index_fixture(TS_MAPPING, ts_docs(minutes), name, TS_SETTINGS)


def _signatures(fn):
    """{arity: [tuple of declared types]}. An optional parameter may be left out; a variadic signature
    is also tried with its last type repeated."""
    out = {}
    for s in fn.get('signatures') or []:
        ps = s['params']
        types = tuple(p['type'] for p in ps)
        need = len([p for p in ps if not p.get('optional')])
        for n in range(max(need, 1), len(types) + 1):
            out.setdefault(n, []).append(types[:n])
        if s.get('variadic') and types:
            for n in range(len(types) + 1, 5):
                out.setdefault(n, []).append(types + (types[-1],) * (n - len(types)))
    return {n: sorted(set(v)) for n, v in out.items() if 1 <= n <= 5}


def _rank(t):
    return NUMERIC.index(t) if t in NUMERIC else 9


def _order(sigs, pos):
    """Signatures that declare a number at the position first, integer before long before double;
    among them, those with numbers in the other positions first."""
    return sorted(sigs, key=lambda t: (_rank(t[pos]), [_rank(x) for i, x in enumerate(t) if i != pos], t))


def _value(t):
    """How the slot's value is written at a position that declares type t. ES|QL types an integer
    literal by its size (integer, long, unsigned_long, double), and a parameter declared long only
    does not take an integer: there the value is written with a cast."""
    return '{v}::%s' % t if t in ('long', 'unsigned_long') else '{v}'


def function_slots(eng, fns, workers=16, ts_index='wbt_cat_ts'):
    def probe(q):
        obs = []
        for b in SMALL:
            obs.append(eng.run([q.replace('{v}', str(b)).replace('{t}', ts_index)]))
            if not obs[-1].ok:
                break
        return len(obs) == 3 and live(obs)

    def one(fn):
        name, kind = fn['name'], fn.get('type', 'scalar')
        if DENY.match(name) or kind not in WRAPS:
            return []
        out = []
        for n, sigs in sorted(_signatures(fn).items()):
            for pos in range(n):
                order = _order(sigs, pos)
                if order[0][pos] not in NUMERIC:
                    order = order[:1]          # no number is declared here: one filling says so
                tried, hit = set(), None
                for wrap, fill, measures, needs_ts in WRAPS[kind]:
                    for sig in order:
                        others = [fill.get(t) for i, t in enumerate(sig) if i != pos]
                        if any(not o for o in others):
                            continue
                        for combo in islice(product(*others), 12):
                            args = list(combo)
                            args.insert(pos, _value(sig[pos]))
                            call = '%s(%s)' % (name.upper(), ', '.join(args))
                            if (wrap, call) in tried:
                                continue
                            tried.add((wrap, call))
                            q = wrap.replace('%CALL%', call)
                            if probe(q):
                                hit = (call, q, sig[pos], measures, needs_ts)
                                break
                            if len(tried) >= MAX_COMBOS:
                                break
                        if hit or len(tried) >= MAX_COMBOS:
                            break
                    if hit or len(tried) >= MAX_COMBOS:
                        break
                if not hit:
                    continue
                call, q, argtype, measures, needs_ts = hit
                p = [q.replace('{v}', '1').replace('{t}', ts_index)]
                a, b = eng.run(p), eng.run(p)
                if not (a.ok and b.ok and a.key() == b.key()):
                    continue                   # a slot must give the same answer twice
                meta = {'call': call, 'argtype': argtype, 'size_like': True, 'oracles': ['wrap', 'monotonic']}
                if measures:
                    meta['measures'] = measures
                if needs_ts:
                    meta['cleanup'] = [DROP]
                out.append(Slot('elasticsearch', 'function', name, q, fixture=ts_fixture() if needs_ts else (),
                                small=SMALL, pos=pos, source='catalog', meta=meta))
        return out
    return pmap(one, fns, workers)


def extra_function_slots(eng, names, workers=16):
    """Functions of the registration table without a documented signature: arities 1 to 3, string fillers."""
    fake = [{'name': n, 'type': 'scalar',
             'signatures': [{'params': [{'type': t}] * k} for k in (1, 2, 3) for t in ('keyword', 'integer')]}
            for n in names]
    return function_slots(eng, fake, workers)


CAST_TYPES = ('integer', 'long', 'unsigned_long', 'double', 'keyword', 'boolean', 'datetime', 'date_nanos', 'ip',
              'version')
INFIX = {'add': '+', 'sub': '-', 'mul': '*', 'div': '/', 'mod': '%', 'equals': '==', 'not_equals': '!=',
         'less_than': '<', 'less_than_or_equal': '<=', 'greater_than': '>', 'greater_than_or_equal': '>=',
         'like': 'LIKE', 'not_like': 'NOT LIKE', 'rlike': 'RLIKE', 'not_rlike': 'NOT RLIKE', 'match_operator': ':'}


def operator_slots(eng, ops, workers=16):
    def forms(op):
        """[(position, [call text, ...])] for one operator."""
        name = op['name']
        sigs = sorted({tuple(p['type'] for p in s['params']) for s in op.get('signatures') or []})
        if name == 'cast':
            return [(0, ['({v})::%s' % t for t in CAST_TYPES])]
        if name == 'neg':
            return [(0, ['-({v})'])]
        if name in ('is_null', 'is_not_null'):
            return [(0, ['{v} IS %sNULL' % ('NOT ' if 'not' in name else '')])]
        if name in ('in', 'not_in'):
            kw = 'NOT IN' if name == 'not_in' else 'IN'
            return [(0, ['{v} %s (2, 3)' % kw, '{v} %s (2::long, 3::long)' % kw]),
                    (1, ['2 %s ({v}, 5)' % kw, '2::long %s ({v}, 5)' % kw])]
        sym = INFIX.get(name)
        if not sym:
            return []
        out = []
        for pos in (0, 1):
            calls = []
            for sig in _order(sigs, pos):
                for f in FILL.get(sig[1 - pos]) or []:
                    c = ('%s %s %s' % (_value(sig[pos]), sym, f)) if pos == 0 else \
                        ('%s %s %s' % (f, sym, _value(sig[pos])))
                    if c not in calls:
                        calls.append(c)
            out.append((pos, calls[:MAX_COMBOS]))
        return out

    def one(op):
        out = []
        for pos, calls in forms(op):
            kept = 0
            for call in calls:
                q = 'ROW x = ' + call
                obs = []
                for b in SMALL:
                    obs.append(eng.run([q.replace('{v}', str(b))]))
                    if not obs[-1].ok:
                        break
                if len(obs) == 3 and live(obs):
                    out.append(Slot('elasticsearch', 'function', op['name'], q, small=SMALL, pos=pos,
                                    source='catalog', meta={'call': call, 'size_like': True, 'operator': True,
                                                            'oracles': ['wrap', 'monotonic']}))
                    kept += 1
                    if op['name'] != 'cast':
                        break                  # one slot per position; the cast, one per target type
        return out
    return pmap(one, ops, workers)


# ----------------------------------------------------------------------------- settings ---
SET_FIX, SET_TS = 'wbt_set_fix', 'wbt_set_ts'
# what a query on the second node returns under a changed setting: its number of rows (the adapter's
# @count; the queries are not sorted, so which rows come back is not part of the answer)
BATTERY = [('no LIMIT', 'FROM %s | KEEP id' % SET_FIX),
           ('LIMIT 100000', 'FROM %s | KEEP id | LIMIT 100000' % SET_FIX),
           ('TS, no LIMIT', 'TS %s | STATS m = MAX(g) BY b = TBUCKET(1 minute)' % SET_TS),
           ('TS, LIMIT 100000', 'TS %s | STATS m = MAX(g) BY b = TBUCKET(1 minute) | LIMIT 100000' % SET_TS)]


def _b(text):
    return J({'@esql': text, '@server': 'b', '@count': True})


def setting_slots(eng, log=print):
    """Every esql.* cluster setting whose value is an integer and that the node accepts at run time."""
    if not eng.ports.get('b'):
        return []
    st, r = eng.rest('GET', '/_cluster/settings?include_defaults=true&flat_settings=true', which='b')
    if st != 200:
        return []
    allv = {}
    for part in ('defaults', 'persistent', 'transient'):
        allv.update(r.get(part) or {})
    names = sorted(k for k, v in allv.items() if k.startswith('esql.') and isinstance(v, str)
                   and re.fullmatch(r'-?\d+', v))
    # the fixtures of the battery, on node b
    make_index(eng, SET_FIX, {'id': {'type': 'integer'}}, [{'id': i} for i in range(1100)], which='b', log=log)
    make_index(eng, SET_TS, TS_MAPPING, ts_docs(220), TS_SETTINGS, which='b', log=log)
    out, dynamic = [], []
    for name in names:
        val = int(allv[name])
        st, _ = eng.rest('PUT', '/_cluster/settings', {'transient': {name: val}}, which='b')
        eng.rest('PUT', '/_cluster/settings', {'transient': {name: None}}, which='b')
        if st != 200:
            continue                               # not dynamic
        dynamic.append(name)
        set_ = J({'@rest': 'PUT /_cluster/settings', 'body': {'transient': {name: VV}}, '@server': 'b'})
        back = J({'@rest': 'PUT /_cluster/settings', 'body': {'transient': {name: None}}, '@server': 'b',
                  '@quiet': True})
        get_ = J({'@rest': 'GET /_cluster/settings?flat_settings=true', '@pick': ['transient', name], '@server': 'b'})

        def prog(v, set_=set_, get_=get_, back=back):
            return [set_.replace('{v}', str(int(v))), get_, back]
        out.append(Slot('elasticsearch', 'setting', name, '', small=(100, 101, 102), source='catalog',
                        meta={'program_fn': prog, 'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic'], 'default': val,
                              'call': 'PUT _cluster/settings transient %s = {v}; GET _cluster/settings' % name}))
        for label, query in BATTERY:
            def prog2(v, set_=set_, back=back, query=query):
                return [set_.replace('{v}', str(int(v))), _b(query), back]
            obs = [eng.run(prog2(b)) for b in (100, 101, 102)]
            if live(obs):                          # the setting shows in this query
                out.append(Slot('elasticsearch', 'setting', '%s: %s' % (name, label), '', small=(100, 101, 102),
                                source='catalog',
                                meta={'program_fn': prog2, 'measures': [('num', 0, 'num')], 'size_like': True,
                                      'oracles': ['wrap', 'monotonic'], 'default': val,
                                      'call': 'PUT _cluster/settings transient %s = {v}; %s' % (name, query)}))
    log('  cluster settings: %d esql.* settings with an integer value, %d accepted at run time; %d slots' % (
        len(names), len(dynamic), len(out)))
    return out


def query_setting_slots(eng, log=print):
    """The integer query settings of the documentation (SET name = value; query)."""
    base = os.path.join(DOCS, 'x-pack-esql/definition/settings')
    out, seen = [], []
    for f in sorted(os.listdir(base)):
        d = json.load(open(os.path.join(base, f), encoding='utf-8'))
        ints = re.findall(r"\{name='(\w+)'[^}]*type=\[integer\]\}", d.get('mapParams') or '')
        if 'integer' in (d.get('type') or []):
            ints.append('')
        for key in ints:
            seen.append('%s%s' % (d['name'], '.' + key if key else ''))
            value = '{"%s": {v}}' % key if key else '{v}'
            fx = index_fixture({'id': {'type': 'integer'}, 'x': {'type': 'long'}},
                               [{'id': i, 'x': i * i} for i in range(200)])
            q = 'SET %s = %s; FROM {t} | STATS s = SUM(x), n = COUNT(*)' % (d['name'], value)
            for small in ((100, 101, 102), (10000, 10001, 10002)):
                obs = [eng.run([q.replace('{v}', str(b)).replace('{t}', 'wbt_qs_probe')],
                               fixture=[x.replace('{t}', 'wbt_qs_probe') for x in fx]) for b in small]
                if live(obs):
                    out.append(Slot('elasticsearch', 'setting', 'SET ' + seen[-1], q, fixture=fx, small=small,
                                    source='catalog', meta={'call': q, 'oracles': ['wrap', 'monotonic'],
                                                            'cleanup': [DROP]}))
                    break
            eng.run(['{"@rest": "DELETE /wbt_qs_probe", "@ok": [404]}'])
    log('  query settings with an integer value: %s; live: %d' % (', '.join(seen) or 'none', len(out)))
    return out


# -------------------------------------------------------------- test suite: harvest, stmt ---
def suite_files(log=print):
    """[(source, [(statement in the readers' view, False)])] and the count of what was left out."""
    files, left = [], {'external data set': 0, 'denied (random, clock, inference, files)': 0, 'kept': 0}
    for name, tests in suite.tests():
        recs = []
        for t in tests:
            if any(d.lower().startswith('dataset:') for d in t['directives']):
                left['external data set'] += 1
                continue
            if STMT_DENY.search(t['query']):
                left['denied (random, clock, inference, files)'] += 1
                continue
            recs.append((suite.sql_view(t['query']), False))
            left['kept'] += 1
        files.append(('csv-spec/' + name, recs))
    log('  suite: %d files, %s' % (len(files), ', '.join('%s %d' % kv for kv in left.items())))
    return files


def harvest_slots(files, per_key=6, limit=5000):
    """As the package's ClickHouse and DuckDB builders: harvest.sites picks the literals, its Deduper caps them."""
    dd, out = H.Deduper(per_key), []
    for source, recs in files:
        for st, _ in recs:
            for site in H.sites(st):
                if DENY.match(site.fn) or not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('elasticsearch', 'function', site.fn, suite.esql_view(site.template),
                                small=(k, k + 1, k + 2), pos=site.argpos, source='harvest:' + source,
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def stmt_candidates(files, per_key=6, per_file=3, per_context=400, limit=4000):
    """The loop of the package's stmt.candidates() without its SQL verbs: its TARGET, QUERY and SETUP
    patterns name SELECT, INSERT and the like, and no ES|QL query matches them. Here every statement
    of the suite is a query that is observed through itself, and nothing is state. The text filter
    (stmt._ok_text), the literals (stmt.stmt_sites), the keys and the caps are the package's ones."""
    files = sorted(files, key=lambda f: hashlib.sha1(f[0].encode()).hexdigest())
    seen, shapes, out, dropped = {}, set(), [], 0
    for source, recs in files:
        for i, (st, err) in enumerate(recs):
            if not ST._ok_text(st):
                dropped += 1
                continue
            verb = st.split(None, 1)[0].upper().lstrip('(')
            for site in ST.stmt_sites(st):
                if site.fn:
                    keys = [(('fn', site.fn.lower(), site.argpos, site.kind), per_key)]
                else:
                    keys = [((source, verb, site.context, site.kind), per_file),
                            ((verb, site.context, site.kind), per_context)]
                shp = (keys[-1][0], re.sub(r'\d+', '#', site.template)[:160], site.shape)
                if shp in shapes or any(seen.get(k, 0) >= cap for k, cap in keys):
                    continue
                shapes.add(shp)
                for k, _ in keys:
                    seen[k] = seen.get(k, 0) + 1
                site = dataclasses.replace(site, template=suite.esql_view(site.template))
                out.append((source, [], i, recs, site, i, verb))
                if len(out) >= limit:
                    return out, dropped
    return out, dropped


def stmt_slots(eng, files, workers=16, log=print):
    cands, dropped = stmt_candidates(files)
    log('  statement candidates: %d literals in %d statements (%d statements set aside by the text '
        'filter); validating' % (len(cands), len({(c[0], c[2]) for c in cands}), dropped))
    iso = ST.Iso()

    def one(item):
        n, c = item
        try:
            return ST.validate(eng, 'elasticsearch', c, iso, [], {}, uid='%d' % n)
        except Exception:
            return None
    with ThreadPoolExecutor(workers) as ex:
        slots = [s for s in ex.map(one, list(enumerate(cands))) if s is not None]
    log('  statement slots (live, stable): %d' % len(slots))
    return slots


# ------------------------------------------------------------------------------ fixtures ---
NUM = [('num', 0, 'num')]
ROWS = [('rows', 0, 'rows')]
CMD_MAPPING = {'id': {'type': 'integer'}, 'g': {'type': 'integer'}, 'x': {'type': 'long'}, 'txt': {'type': 'text'},
               'ts': {'type': 'date'}, 'vec': {'type': 'dense_vector', 'dims': 2}}


def cmd_docs(n=200):
    words = ('alpha', 'beta', 'gamma', 'delta')
    return [{'id': i, 'g': i % 4, 'x': i * i, 'txt': ' '.join(words[(i + k) % 4] for k in range(1 + i % 3)),
             'ts': '2020-%02d-%02dT00:00:00Z' % (1 + i % 12, 1 + i % 28), 'vec': [1.0 + i % 7, 1.0 + i % 5]}
            for i in range(n)]


def command_slots():
    """The integer arguments of the language's commands, one slot each, over a fixture index of 200
    rows ({t}) and the time-series fixture ({t2})."""
    fx = index_fixture(CMD_MAPPING, cmd_docs())
    fx_ts = fx + ts_fixture('{t2}')
    drop2 = DROP.replace('{t}', '{t2}')
    S = []

    def add(obj, query, measures=NUM, fixture=fx, small=SMALL, **meta):
        S.append(Slot('elasticsearch', 'command', obj, query, fixture=fixture, small=small, source='context:command',
                      meta=dict({'measures': measures, 'size_like': True, 'oracles': ['wrap', 'monotonic'],
                                 'cleanup': [DROP] + ([drop2] if fixture is fx_ts else [])}, **meta)))
    add('LIMIT, then STATS', 'FROM {t} | LIMIT {v} | STATS n = COUNT(*)')
    add('SORT, LIMIT, then STATS', 'FROM {t} | SORT id | LIMIT {v} | STATS n = COUNT(*), s = SUM(id)')
    add('SORT, LIMIT last', 'FROM {t} | SORT id | KEEP id | LIMIT {v}', ROWS)
    add('LIMIT after STATS BY', 'FROM {t} | STATS n = COUNT(*) BY g | SORT g | LIMIT {v}', ROWS)
    add('LIMIT after WHERE', 'FROM {t} | WHERE x >= 0 | LIMIT {v} | STATS n = COUNT(*)')
    add('LIMIT after MV_EXPAND', 'FROM {t} | SORT id | LIMIT 50 | EVAL m = [1, 2, 3] | MV_EXPAND m | LIMIT {v} | '
                                 'STATS n = COUNT(*)')
    add('LIMIT over ROW', 'ROW a = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20] | '
                          'MV_EXPAND a | LIMIT {v} | STATS n = COUNT(*)')
    add('LIMIT BY', 'FROM {t} | SORT id | LIMIT {v} BY g | STATS n = COUNT(*)')
    add('LIMIT in a FORK branch', 'FROM {t} | FORK (SORT id | LIMIT {v}) (WHERE id < 0) | STATS n = COUNT(*)')
    add('LIMIT in a subquery', 'FROM (FROM {t} | SORT id | LIMIT {v}) | STATS n = COUNT(*)')
    add('LIMIT after INLINE STATS', 'FROM {t} | INLINE STATS m = MAX(x) BY g | SORT id | LIMIT {v} | '
                                    'STATS n = COUNT(*)')
    add('SAMPLE', 'FROM {t} | SAMPLE {v} | STATS n = COUNT(*)')
    add('MMR LIMIT', 'FROM {t} | SORT id | LIMIT 50 | MMR ON vec LIMIT {v} | STATS n = COUNT(*)')
    add('FUSE rank_constant',
        'FROM {t} METADATA _id, _index, _score | FORK (WHERE MATCH(txt, "alpha") | SORT _score DESC, _id | LIMIT 5) '
        '(WHERE MATCH(txt, "beta") | SORT _score DESC, _id | LIMIT 5) | FUSE RRF WITH {"rank_constant": {v}} | '
        'SORT _score DESC, _id | LIMIT 3 | KEEP _id, _score', [('num', 1, 'num')])
    add('STATS BY BUCKET(number, buckets, from, to)',
        'FROM {t} | STATS n = COUNT(*) BY b = BUCKET(id, {v}, 0, 200) | STATS buckets = COUNT(*), rows = SUM(n)')
    add('STATS BY BUCKET(date, buckets, from, to)',
        'FROM {t} | STATS n = COUNT(*) BY b = BUCKET(ts, {v}, "2020-01-01T00:00:00Z", "2021-01-01T00:00:00Z") | '
        'STATS buckets = COUNT(*), rows = SUM(n)')
    add('STATS BY BUCKET(number, span)',
        'FROM {t} | STATS n = COUNT(*) BY b = BUCKET(id, {v}) | STATS buckets = COUNT(*), rows = SUM(n)')
    add('PROMQL buckets',
        'PROMQL index={t2} start="2024-05-01T10:00:00Z" end="2024-05-01T10:39:00Z" buckets={v} m=(max(g))',
        ROWS, fixture=fx_ts, unordered=True)
    add('TS STATS BY TBUCKET(n minute)', 'TS {t2} | STATS m = MAX(MAX_OVER_TIME(g)) BY b = TBUCKET({v} minute) | '
                                         'STATS buckets = COUNT(*)', fixture=fx_ts)
    return S


# --- a constant compared with a stored integer field: pushed down, from _source, in memory, as a
# --- parameter, widened, and the exact answer
NARROW_TYPES = [
    # field type, ES|QL type of the in-memory route, the package's reference's type, rows, constants
    ('integer', 'integer', 'INT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING]),
    ('long', 'long', 'BIGINT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING]),
    ('short', 'integer', 'INT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING]),
    ('byte', 'integer', 'INT', [str(x) for x in range(-3, 4)], [str(x) for x in V.ROUNDING]),
    ('unsigned_long', 'unsigned_long', 'INT UNSIGNED', [str(x) for x in range(0, 7)],
     ['-0.5', '-1', '-1.5', '-2.5', '0.49', '0.5', '2.5']),
]
OPS = ['=', '<', '<=', '>', '>=', 'BETWEEN', '<>']
OUTS = ['count(*)', 'MIN(c)', 'MAX(c)']


def narrowing_slots():
    """The package's constant-narrowing fixture (rows, constants, operators and outputs of
    surfaces/duckdb.py), with ES|QL's routes. ES|QL rejects a comparison between types it does not
    relate (an unsigned_long with a double), so a route that rejects the constant is a legal answer
    (the package's flag null_or_error_ok): the routes that answer must agree, and agree with the exact
    answer."""
    out = []
    for ftype, qtype, ref, rows, cons in NARROW_TYPES:
        mapping = {'id': {'type': 'integer'}, 'c': {'type': ftype},
                   'cs': {'type': ftype, 'index': False, 'doc_values': False}}
        fixture = index_fixture(mapping, [{'id': i, 'c': int(r), 'cs': int(r)} for i, r in enumerate(rows)])
        mem = 'ROW c = [%s]::%s | MV_EXPAND c' % (', '.join(rows), qtype)
        for op in OPS:
            for o in OUTS:
                def pred(col, v='{v}', op=op):
                    if op == 'BETWEEN':
                        return '%s >= %s AND %s <= %s' % (col, v, col, rows[-1])
                    return '%s %s %s' % (col, {'=': '==', '<>': '!='}.get(op, op), v)

                def outx(col, o=o):
                    return {'count(*)': 'COUNT(*)', 'MIN(c)': 'MIN(%s)' % col, 'MAX(c)': 'MAX(%s)' % col}[o]
                paths = {
                    'pushdown': ((), 'FROM {t} | WHERE %s | STATS x = %s' % (pred('c'), outx('c'))),
                    'source': ((), 'FROM {t} | WHERE %s | STATS x = %s' % (pred('cs'), outx('cs'))),
                    'memory': ((), '%s | WHERE %s | STATS x = %s' % (mem, pred('c'), outx('c'))),
                    'widened': ((), 'FROM {t} | WHERE %s | STATS x = %s' % (pred('c::double'), outx('c'))),
                    'parameter': ((), J({'@esql': 'FROM {t} | WHERE %s | STATS x = %s' % (pred('c', '?'), outx('c')),
                                         'params': [VV]})),
                }
                out.append(Slot('elasticsearch', 'narrowing', ftype, '', vtype='raw', fixture=fixture,
                                source='context:constant-narrowing',
                                meta={'paths': paths, 'pool': cons, 'op': op, 'out': o, 'cleanup': [DROP],
                                      'expect': (lambda v, ref=ref, rows=rows, op=op, o=o:
                                                 _expect_narrow(ref, rows, op, o, v)),
                                      'null_or_error_ok': True, 'oracles': ['paths']}))
    return out


def _stored(lo, hi):
    vals = {0, 1, -1}
    for w in (24, 31, 32, 53, 63, 64):
        for d in (-1, 0, 1):
            vals |= {2 ** w + d, -(2 ** w + d)}
    return sorted(x for x in vals if lo <= x <= hi)


# field type, its range, how a constant of that type is written (an integer literal below 2^63 is
# not an unsigned_long, and ES|QL compares an unsigned_long only with an unsigned_long)
WIDTH_TYPES = [('long', V.INT64_MIN, V.INT64_MAX, '%s'), ('unsigned_long', 0, V.UINT64_MAX, '%s::unsigned_long')]
WIDTH_OPS = {'==': lambda a, c: a == c, '!=': lambda a, c: a != c, '<': lambda a, c: a < c,
             '<=': lambda a, c: a <= c, '>': lambda a, c: a > c, '>=': lambda a, c: a >= c}


def width_narrowing_slots():
    """Stored integers at the binary widths, compared with integer constants at the widths. The
    answer is the list of stored values that match."""
    out = []
    pool = [str(x) for x in V.width_neighbours(V.INT64_MIN, V.UINT64_MAX)]
    for ftype, lo, hi, const in WIDTH_TYPES:
        stored = _stored(lo, hi)
        k, kp = const % '{v}', const % '?'
        mapping = {'id': {'type': 'integer'}, 'c': {'type': ftype},
                   'cs': {'type': ftype, 'index': False, 'doc_values': False}}
        fixture = index_fixture(mapping, [{'id': i, 'c': x, 'cs': x} for i, x in enumerate(stored)])
        mem = 'ROW c = [%s] | MV_EXPAND c | EVAL c = c::%s' % (', '.join('"%d"' % x for x in stored), ftype)
        for op, fn in WIDTH_OPS.items():
            def expect(v, fn=fn, stored=stored):
                return Obs('ok', rows=[(str(x),) for x in stored if fn(x, int(v))])
            paths = {
                'pushdown': ((), 'FROM {t} | WHERE c %s %s | SORT c | KEEP c' % (op, k)),
                'source': ((), 'FROM {t} | WHERE cs %s %s | SORT cs | KEEP cs' % (op, k)),
                'memory': ((), '%s | WHERE c %s %s | SORT c | KEEP c' % (mem, op, k)),
                'parameter': ((), J({'@esql': 'FROM {t} | WHERE c %s %s | SORT c | KEEP c' % (op, kp),
                                     'params': [VV]})),
            }
            out.append(Slot('elasticsearch', 'narrowing', '%s at the widths' % ftype, '', vtype='raw',
                            fixture=fixture, source='context:constant-narrowing',
                            meta={'paths': paths, 'pool': pool, 'op': op, 'out': 'values', 'expect': expect,
                                  'cleanup': [DROP], 'null_or_error_ok': True, 'baked_width_pool': True,
                                  'oracles': ['paths']}))
    return out


def roundtrip_slots():
    """An integer stored in a field and read back along the routes the engine has."""
    out = []
    pool = [str(x) for x in V.width_neighbours(V.INT64_MIN, V.UINT64_MAX)]
    for ftype in ('integer', 'long', 'unsigned_long'):
        mapping = {'f': {'type': ftype}, 'fs': {'type': ftype, 'index': False, 'doc_values': False}}
        fixture = (J({'@rest': 'DELETE /{t}', '@ok': [404], '@once': True}),
                   J({'@rest': 'PUT /{t}', 'body': {'settings': {'number_of_replicas': 0},
                                                    'mappings': {'properties': mapping}}}))
        store = (J({'@rest': 'PUT /{t}/_doc/1?refresh=true', 'body': {'f': VV, 'fs': VV}}),)
        paths = {
            'doc values': (store, 'FROM {t} | KEEP f'),
            'source': (store, 'FROM {t} | KEEP fs'),
            'filter': (store, 'FROM {t} | WHERE f == {v} | KEEP f'),
            'sort': (store, 'FROM {t} | SORT f DESC | LIMIT 1 | KEEP f'),
            'max': (store, 'FROM {t} | STATS f = MAX(f)'),
            'literal': ((), 'ROW f = {v}'),
        }
        out.append(Slot('elasticsearch', 'roundtrip', ftype, '', vtype='raw', fixture=fixture,
                        source='context:roundtrip',
                        meta={'paths': paths, 'pool': pool, 'cleanup': [DROP], 'oracles': ['paths'],
                              'null_or_error_ok': True, 'baked_width_pool': True,
                              'expect': lambda v: Obs('ok', rows=[(str(v),)])}))
    return out


def accumulator_slots():
    """The exact sum and average of stored integers (the package's accumulator fixture)."""
    out = []
    for ftype, xs in (('integer', [2 ** 30, 2 ** 31 - 1]), ('long', [2 ** 62, 2 ** 63 - 1]),
                      ('unsigned_long', [2 ** 63, 2 ** 64 - 1])):
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]
        for agg in ('SUM', 'AVG'):
            def prog(v, ftype=ftype, agg=agg):
                x, k = v.split('|')
                nd = []
                for i in range(int(k)):
                    nd += [{'index': {}}, {'c': int(x)}]
                return ['{"@rest": "DELETE /{t}", "@ok": [404]}',
                        J({'@rest': 'PUT /{t}', 'body': {'settings': {'number_of_replicas': 0},
                                                         'mappings': {'properties': {'c': {'type': ftype}}}}}),
                        J({'@rest': 'POST /{t}/_bulk?refresh=true', 'ndjson': nd}),
                        'FROM {t} | STATS x = %s(c)' % agg]

            def expect(v, agg=agg):
                x, k = v.split('|')
                return str(Decimal(x) * int(k)) if agg == 'SUM' else str(Decimal(x))
            out.append(Slot('elasticsearch', 'accumulator', '%s %s' % (agg, ftype), '', vtype='raw',
                            source='context:accumulator',
                            meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'cleanup': [DROP],
                                  'oracles': ['exact']}))
    return out


def cast_slots():
    return [Slot('elasticsearch', 'cast', t, 'ROW x = ({v})::%s' % t, vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': NUM, 'oracles': ['monotonic']})
            for t in ('integer', 'long', 'unsigned_long', 'double')]


def temporal_cast_slots():
    pool = ['"2024-06-15T12:00:00%sZ"' % f for f in V.FRACTIONS] + \
           ['"2024-06-15T23:59:59%sZ"' % f for f in ('.4999995', '.4999999', '.9999995', '.9999999')]
    return [Slot('elasticsearch', 'temporal-cast', 'datetime', '', vtype='raw', source='context:temporal-cast',
                 meta={'paths': {'direct': ((), 'ROW x = TO_DATETIME({v})'),
                                 'twostep': ((), 'ROW x = TO_DATETIME(TO_DATE_NANOS({v}))')},
                       'pool': pool, 'oracles': ['paths']})]


def context_slots():
    return (command_slots() + narrowing_slots() + width_narrowing_slots() + roundtrip_slots() +
            accumulator_slots() + cast_slots() + temporal_cast_slots())


def make_index(eng, name, mapping, docs, settings=None, log=print, which='a'):
    """Create a read-only fixture index through the resilient REST path (eng.rest retries a brief outage)."""
    st = dict({'number_of_replicas': 0}, **(settings or {}))
    eng.rest('DELETE', '/' + name, which=which)
    code, r = eng.rest('PUT', '/' + name, {'settings': st, 'mappings': {'properties': mapping}}, which=which,
                       timeout=60)
    if code != 200:
        log('  fixture index %s: PUT -> %s %s' % (name, code, json.dumps(r)[:150]))
        return False
    nd = []
    for d in docs:
        nd += [{'index': {'_id': str(d['id'])} if 'id' in d else {}}, d]
    body = ''.join(json.dumps(x) + '\n' for x in nd)
    code, r = eng.rest('POST', '/%s/_bulk?refresh=true' % name, ndjson=body, which=which, timeout=120)
    if code != 200 or (isinstance(r, dict) and r.get('errors')):
        log('  fixture index %s: bulk -> %s %s' % (name, code, json.dumps(r)[:150]))
        return False
    return True


# ---------------------------------------------------------------------------------- build ---
def build(eng, sources=('catalog', 'context', 'harvest', 'stmt'), workers=16, log=print, info=None):
    info = info if info is not None else {}
    slots = []
    if 'catalog' in sources:
        fns, ops, extra = catalog()
        # the time-series fixture that the discovery probes read; made resilient (eng.rest retries), so a
        # brief outage cannot silently drop the time-series slots and shrink the inventory
        make_index(eng, 'wbt_cat_ts', TS_MAPPING, ts_docs(), TS_SETTINGS, log)
        fs = function_slots(eng, fns, workers)
        xs = extra_function_slots(eng, extra, workers)
        os_ = operator_slots(eng, ops, workers)
        log('elasticsearch catalog: %d documented functions (%d on the deny list), %d operators, %d more in the '
            'registration table (%s); live integer positions: %d at %d functions, %d at operators, %d at the '
            'undocumented' % (len(fns), sum(bool(DENY.match(f['name'])) for f in fns), len(ops), len(extra),
                              ', '.join(extra), len(fs), len({s.obj for s in fs}), len(os_), len(xs)))
        ss = setting_slots(eng, log) + query_setting_slots(eng, log)
        info['catalog'] = {'functions': len(fns), 'operators': len(ops), 'registry_only': extra,
                           'function_slots': len(fs), 'functions_with_a_slot': len({s.obj for s in fs}),
                           'operator_slots': len(os_), 'setting_slots': len(ss)}
        slots += fs + xs + os_ + ss
    if 'context' in sources:
        cs = context_slots()
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources or 'stmt' in sources:
        info['suite'] = suite.load(eng, log)
        files = suite_files(log)
        if 'harvest' in sources:
            hs = harvest_slots(files)
            log('  harvested slots from the csv-spec files: %d' % len(hs))
            slots += hs
        if 'stmt' in sources:
            slots += stmt_slots(eng, files, workers, log)
    return slots
