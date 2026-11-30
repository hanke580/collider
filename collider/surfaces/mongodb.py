"""MongoDB slot builder.

Three sources, as for the SQL engines. No slot is written for one known bug: each source
enumerates a whole surface.

  catalog   every operator the server itself recognizes, of five kinds: aggregation expressions,
            $group accumulators, window functions, query operators and update operators. The
            candidate names are the "$name" strings of the mongod binary; a name is an operator
            of a kind if the server does not answer "unknown" for it there. Names that begin with
            "$_" (internal) and the type wrappers of extended JSON ($numberLong, $date, ...) are
            left out. The call form and the live integer positions are found by probing with typed
            fillers: {v} in one position, the others from a small filler set, the first filling
            under which the answer depends on {v} is kept (the package's rule,
            surfaces/common.infer_int_slots, repeated here for JSON call forms).
            Also every server parameter with an integer value that can be set at run time
            (getParameter '*'): set, read back, restored. These run on a second server.
  harvest   self-contained operator expressions in the server's jstests at the release tag: an
            object literal {$op: ...} whose text is plain data (no variable, no field path, no
            function call), with every integer literal in an operator's argument a slot.
  context   fixtures: the integer arguments of pipeline stages and of the basic commands, the
            documented integer modifiers of updates, collection and index options read back, a
            constant compared with stored numbers through three routes (collection scan, index,
            $expr) against an exact reference, sums against an exact reference, conversions.

Statements are JSON commands for adapters.mongodb.MongoEng (see adapters/mongodb.py).
"""
import json
import os
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from fractions import Fraction
from itertools import islice, product

from .. import values as V
from ..core import Obs, Slot

from ..adapters import mongodb as A

VV = '@@V@@'
EJSON = {'$binary', '$code', '$date', '$dbPointer', '$maxKey', '$minKey', '$numberDecimal', '$numberDouble',
         '$numberInt', '$numberLong', '$oid', '$regularExpression', '$symbol', '$timestamp', '$undefined',
         '$uuid', '$ref', '$id', '$db', '$scope', '$type', '$regex', '$options'}
# $type and $regex/$options are also operators; json_util only reads them as wrappers next to $binary / each other
EJSON_ONLY = EJSON - {'$type', '$regex', '$options'}
FILLERS = ['"abcdef"', '2', '[3, 1, 2, 5, 4]', '{"$date": "2020-06-15T12:30:45.678Z"}', '1.5', '"a"', 'true',
           '{"a": 1}']
MAX_COMBOS = 48
SMALL = (1, 2, 3)


def J(obj):
    """JSON text of a command; the marker VV becomes the slot's {v}."""
    return json.dumps(obj).replace('"%s"' % VV, '{v}')


def live(obs):
    return all(o.ok for o in obs) and len({o.key() for o in obs}) >= 2


def pmap(fn, items, workers):
    out = []
    with ThreadPoolExecutor(workers) as ex:
        for r in ex.map(fn, items):
            out.extend(r)
    return out


# ------------------------------------------------------------------- the fixture collection ---
def docs(n=64):
    out = []
    for i in range(n):
        out.append({'_id': i, 'x': i, 'g': i % 4, 'v': 1, 'a': list(range(i % 5 + 1)),
                    's': 'abcdefghij'[:i % 10 + 1], 'd': {'$date': '2020-01-%02dT00:00:00Z' % (i % 28 + 1)},
                    'nxt': i + 1, 'loc': {'type': 'Point', 'coordinates': [i * 0.01, 0]}})
    return out


FIX = (J({'drop': '{t}', '@once': True}),
       J({'insert': '{t}', 'documents': docs()}),
       J({'createIndexes': '{t}', 'indexes': [{'key': {'x': 1}, 'name': 'x_1'},
                                               {'key': {'loc': '2dsphere'}, 'name': 'loc_2dsphere'}]}))
FIX_RW = (J({'drop': '{t}'}),                       # replayed before every probe: the probe writes
          J({'insert': '{t}', 'documents': [{'_id': 1, 'x': 5, 'a': [1, 2, 3, 4, 5, 6, 7, 8], 's': 'abc'},
                                            {'_id': 2, 'x': 6, 'a': [1], 's': 'b'},
                                            {'_id': 3, 'x': 7, 'a': [], 's': 'c'}]}))


# ----------------------------------------------------------------------------- catalog ---
def candidates():
    out = subprocess.run("strings -n 3 %s | grep -E '^\\$[a-zA-Z_][a-zA-Z0-9_]*$'" % A.MONGOD, shell=True,
                         capture_output=True, text=True).stdout.split()
    return sorted(n for n in set(out) if not n.startswith('$_') and n not in EJSON_ONLY)


DOC1 = '{"$documents": [{"x": 1}]}'
KINDS = {      # kind -> (a statement with NAME, what the server says for a name it does not know)
    'expression': ('{"aggregate": 1, "pipeline": [%s, {"$project": {"r": {"NAME": []}}}], "cursor": {}}' % DOC1,
                   r'Unknown expression|Unrecognized expression'),
    'accumulator': ('{"aggregate": 1, "pipeline": [%s, {"$group": {"_id": null, "r": {"NAME": 1}}}], "cursor": {}}'
                    % DOC1, r'unknown group operator'),
    'window': ('{"aggregate": 1, "pipeline": [%s, {"$setWindowFields": {"sortBy": {"x": 1}, "output": '
               '{"r": {"NAME": 1}}}}], "cursor": {}}' % DOC1, r'Unrecognized window function'),
    'stage': ('{"aggregate": 1, "pipeline": [%s, {"NAME": {}}], "cursor": {}}' % DOC1,
              r'Unrecognized pipeline stage name'),
    'query': ('{"find": "wbt_probe", "filter": {"x": {"NAME": 1}}}', r'unknown operator'),
    'update': ('{"update": "wbt_probe", "updates": [{"q": {"_id": -1}, "u": {"NAME": {"x": 1}}}]}',
               r'Unknown modifier'),
}


def catalog(eng, workers=16):
    """{kind: [names the server recognizes]}"""
    names = candidates()
    eng.run(['{"drop": "wbt_probe"}', '{"insert": "wbt_probe", "documents": [{"_id": 1, "x": 1}]}'])
    out = {}
    for kind, (tmpl, unknown) in KINDS.items():
        def one(n, tmpl=tmpl, unknown=unknown):
            o = eng.run([tmpl.replace('NAME', n)])
            return [] if (not o.ok and re.search(unknown, o.err)) else [n]
        out[kind] = pmap(one, names, workers)
    return out


def _agg1(stages_text, proj_call, arr):
    """An aggregate over given leading stages that projects the call as r (and its size as n
    when the call's value is an array, so that the size is a measure)."""
    if arr:
        proj = ('{"_id": 0, "n": {"$cond": [{"$isArray": [%s]}, {"$size": %s}, null]}, "r": %s}'
                % (proj_call, proj_call, proj_call))
        cols = '["n", "r"]'
    else:
        proj, cols = '{"_id": 0, "r": %s}' % proj_call, '["r"]'
    return '{"aggregate": 1, "pipeline": [%s, {"$project": %s}], "cursor": {}, "@cols": %s}' % (stages_text, proj,
                                                                                               cols)


def expr_query(call, arr=False):
    return _agg1('{"$documents": [{}]}', call, arr)


def _is_array(o):
    return o.ok and o.rows and o.rows[0] and o.rows[0][-1].startswith('[')


def _stable(eng, q, fixture=()):
    p = [q.replace('{v}', '1')]
    a, b = eng.run(p, fixture=fixture), eng.run(p, fixture=fixture)
    return a.ok and b.ok and a.key() == b.key()


def _first_live(eng, forms, make_query, fixture=()):
    """forms: iterable of call texts with {v}. -> (call, query) of the first live one, or None."""
    for call in forms:
        q = make_query(call, False)
        obs = []
        for b in SMALL:
            obs.append(eng.run([q.replace('{v}', str(b))], fixture=fixture))
            if not obs[-1].ok:
                break
        if len(obs) == len(SMALL) and live(obs):
            if _is_array(obs[0]):
                q = make_query(call, True)
            return call, q
    return None


FN_META = {'size_like': True, 'oracles': ['wrap', 'monotonic']}


def expression_slots(eng, names, workers=16):
    def one(name):
        out = []
        for n in (1, 2, 3, 4):
            for pos in range(n):
                forms = []
                for combo in islice(product(FILLERS, repeat=n - 1), MAX_COMBOS):
                    args = list(combo)
                    args.insert(pos, '{v}')
                    forms.append('{"%s": [%s]}' % (name, ', '.join(args)))
                if n == 1:
                    forms.append('{"%s": {v}}' % name)
                hit = _first_live(eng, forms, expr_query)
                if hit and _stable(eng, hit[1]):
                    out.append(Slot('mongodb', 'function', name, hit[1], small=SMALL, pos=pos, source='catalog',
                                    meta=dict(FN_META, call=hit[0], arity=n)))
        return out
    return pmap(one, names, workers)


D3 = '{"$documents": [{"x": 1}, {"x": 2}, {"x": 3}]}'


def accumulator_slots(eng, names, workers=16):
    def mk(name):
        def make_query(call, arr):
            return _agg1('%s, {"$group": {"_id": null, "r": %s}}' % (D3, call), '"$r"', arr)
        return make_query

    def one(name):
        forms = ['{"%s": {v}}' % name, '{"%s": [{v}]}' % name, '{"%s": [{v}, "$x"]}' % name,
                 '{"%s": ["$x", {v}]}' % name]
        hit = _first_live(eng, forms, mk(name))
        if hit and _stable(eng, hit[1]):
            return [Slot('mongodb', 'function', '$group.' + name, hit[1], small=SMALL,
                         pos=forms.index(hit[0]), source='catalog', meta=dict(FN_META, call=hit[0]))]
        return []
    return pmap(one, names, workers)


def window_slots(eng, names, workers=16):
    def mk(name):
        def make_query(call, arr):
            return _agg1('%s, {"$setWindowFields": {"sortBy": {"x": 1}, "output": {"r": %s}}}, '
                         '{"$sort": {"x": -1}}, {"$limit": 1}' % (D3, call), '"$r"', arr)
        return make_query

    def one(name):
        forms = ['{"%s": {v}}' % name, '{"%s": [{v}]}' % name, '{"%s": [{v}, "$x"]}' % name,
                 '{"%s": ["$x", {v}]}' % name]
        hit = _first_live(eng, forms, mk(name))
        if hit and _stable(eng, hit[1]):
            return [Slot('mongodb', 'function', '$setWindowFields.' + name, hit[1], small=SMALL,
                         pos=forms.index(hit[0]), source='catalog', meta=dict(FN_META, call=hit[0]))]
        return []
    return pmap(one, names, workers)


def query_slots(eng, names, workers=16):
    def make_query(call, arr):
        return ('{"aggregate": "{t}", "pipeline": [{"$match": %s}, {"$group": {"_id": null, "n": {"$sum": 1}, '
                '"s": {"$sum": "$x"}}}, {"$project": {"_id": 0}}], "cursor": {}, "@cols": ["n", "s"]}' % call)

    def one(name):
        out = []
        args = ['{v}', '[{v}]', '[{v}, 1]', '[2, {v}]', '[{v}, 0]']
        seen = set()
        for ai, arg in enumerate(args):
            pos = 1 if arg.startswith('[2') else 0
            for field in ('x', 'a', 's'):
                call = '{"%s": {"%s": %s}}' % (field, name, arg)
                # the probe needs the fixture collection under a fixed name while slots are built
                hit = _first_live(eng, [call], lambda c, arr: make_query(c, arr).replace('{t}', 'wbt_fix'))
                if hit and (pos, arg.count(',')) not in seen and \
                        _stable(eng, hit[1]):
                    seen.add((pos, arg.count(',')))
                    out.append(Slot('mongodb', 'function', '$match.' + name, make_query(call, False), fixture=FIX,
                                    small=SMALL, pos=pos, source='catalog',
                                    meta=dict(FN_META, call=call, measures=[('num', 0, 'num')])))
                    break
        return out
    eng.run([x.replace('{t}', 'wbt_fix').replace(', "@once": true', '') for x in FIX])
    return pmap(one, names, workers)


def update_slots(eng, names, workers=8):
    def one(name):
        out = []
        for field in ('x', 'a'):
            call = '{"%s": {"%s": {v}}}' % (name, field)
            setup = '{"update": "{t}", "updates": [{"q": {"_id": 1}, "u": %s}]}' % call

            def make_query(_call, arr, field=field):
                return _agg1('{"$match": {"_id": 1}}', '"$%s"' % field, arr).replace('"aggregate": 1',
                                                                                      '"aggregate": "{t}"')
            tname = 'wbt_upd_%s_%s' % (name[1:], field)
            fx = [x.replace('{t}', tname) for x in FIX_RW]
            q = make_query(call, False)
            obs = [eng.run([setup.replace('{t}', tname).replace('{v}', str(b)), q.replace('{t}', tname)],
                           fixture=fx) for b in SMALL]
            if live(obs):
                if _is_array(obs[0]):
                    q = make_query(call, True)
                out.append(Slot('mongodb', 'function', '$update.' + name, q, setup=(setup,), fixture=FIX_RW,
                                small=SMALL, pos=0 if field == 'x' else 1, source='catalog',
                                meta=dict(FN_META, call=call)))
        return out
    return pmap(one, names, workers)


PARAM_DENY = re.compile(r'^(logLevel|logComponentVerbosity|quiet|traceExceptions|testing\w*|enableTestCommands)$')


def setting_slots(eng):
    """Every server parameter whose value is an integer and that accepts its own value at run time."""
    o = eng._send('{"getParameter": "*", "@db": "admin", "@server": "b"}')
    if o[0] != 'ok':
        return []
    c = eng.clients['b'].admin
    cur = c.command({'getParameter': '*'})
    out = []
    for name in sorted(cur):
        val = cur[name]
        if isinstance(val, bool) or not isinstance(val, int) or PARAM_DENY.match(name):
            continue
        try:
            c.command({'setParameter': 1, name: val})
        except Exception:
            continue                                   # startup-only, or not settable here
        set_ = J({'setParameter': 1, name: VV, '@db': 'admin', '@server': 'b'})
        get_ = J({'getParameter': 1, name: 1, '@db': 'admin', '@server': 'b', '@pick': name})
        back = J({'setParameter': 1, name: int(val), '@db': 'admin', '@server': 'b', '@quiet': True})

        def prog(v, set_=set_, get_=get_, back=back):
            return [set_.replace('{v}', str(int(v))), get_, back]
        out.append(Slot('mongodb', 'setting', name, '', small=(100, 101, 102), source='catalog',
                        meta={'program_fn': prog, 'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic'],
                              'call': 'setParameter %s = {v}; getParameter %s' % (name, name),
                              'default': int(val)}))
    return out


# ------------------------------------------------------------------------------ fixtures ---
def _agg(pipeline, cols, **extra):
    d = {'aggregate': '{t}', 'pipeline': pipeline, 'cursor': {}}
    d.update(extra)
    d['@cols'] = cols
    return J(d)


COUNT = [{'$group': {'_id': None, 'n': {'$sum': 1}, 's': {'$sum': '$x'}}}, {'$project': {'_id': 0}}]
NUM = [('num', 0, 'num')]


def stage_slots():
    """The integer arguments of pipeline stages, one slot each, over the fixture collection.
    The first column of the answer is a count or a sum."""
    S = []

    def add(obj, pipeline, cols=('n', 's'), small=SMALL, **extra):
        S.append(Slot('mongodb', 'stage', obj, _agg(pipeline, list(cols), **extra), fixture=FIX, small=small,
                      source='context:stage', meta={'measures': NUM, 'size_like': True,
                                                    'oracles': ['wrap', 'monotonic']}))
    srt = {'$sort': {'_id': 1}}
    add('$limit', [srt, {'$limit': VV}] + COUNT)
    add('$skip', [srt, {'$skip': VV}] + COUNT)
    add('$sample size', [{'$sample': {'size': VV}}, {'$group': {'_id': None, 'n': {'$sum': 1}}},
                         {'$project': {'_id': 0}}], cols=('n',))
    add('$bucketAuto buckets', [{'$bucketAuto': {'groupBy': '$x', 'buckets': VV}},
                                {'$group': {'_id': None, 'n': {'$sum': 1}, 's': {'$sum': '$count'}}},
                                {'$project': {'_id': 0}}])
    add('$bucket boundary', [{'$bucket': {'groupBy': '$x', 'boundaries': [0, VV], 'default': 'other'}},
                             {'$match': {'_id': 0}}, {'$project': {'_id': 0, 'n': '$count'}}], cols=('n',))
    add('$sort direction', [{'$sort': {'x': VV}}, {'$limit': 1}, {'$project': {'_id': 0, 'n': '$x'}}], cols=('n',))
    add('$unwind + $limit', [{'$unwind': '$a'}, {'$limit': VV}] + COUNT)
    add('$densify step', [{'$match': {'x': {'$in': [0, 60]}}},
                          {'$densify': {'field': 'x', 'range': {'step': VV, 'bounds': 'full'}}}] + COUNT)
    add('$densify bound', [{'$match': {'x': {'$lt': 2}}},
                           {'$densify': {'field': 'x', 'range': {'step': 1, 'bounds': [0, VV]}}}] + COUNT)
    add('$graphLookup maxDepth', [{'$match': {'_id': 0}},
                                  {'$graphLookup': {'from': '{t}', 'startWith': '$nxt', 'connectFromField': 'nxt',
                                                    'connectToField': 'x', 'as': 'r', 'maxDepth': VV}},
                                  {'$project': {'_id': 0, 'n': {'$size': '$r'}}}], cols=('n',))
    near = {'type': 'Point', 'coordinates': [0, 0]}
    add('$geoNear maxDistance', [{'$geoNear': {'near': near, 'distanceField': 'dist', 'key': 'loc',
                                               'maxDistance': VV}}] + COUNT, small=(1200, 2400, 3600))
    add('$geoNear minDistance', [{'$geoNear': {'near': near, 'distanceField': 'dist', 'key': 'loc',
                                               'minDistance': VV}}] + COUNT, small=(1200, 2400, 3600))
    # window bounds: each bound position against each keyword the other bound can take
    total = [{'$group': {'_id': None, 'n': {'$sum': '$w'}}}, {'$project': {'_id': 0}}]

    def win(window, sort='x'):
        return [{'$setWindowFields': {'sortBy': {sort: 1}, 'output': {'w': {'$sum': '$v', 'window': window}}}}] + total
    for kind in ('documents', 'range'):
        for other in ('current', 'unbounded'):
            add('$setWindowFields %s lower (upper %s)' % (kind, other), win({kind: [VV, other]}), cols=('n',))
            add('$setWindowFields %s upper (lower %s)' % (kind, other), win({kind: [other, VV]}), cols=('n',))
    for other in ('current', 'unbounded'):
        add('$setWindowFields range lower, unit day (upper %s)' % other,
            win({'range': [VV, other], 'unit': 'day'}, sort='d'), cols=('n',))
        add('$setWindowFields range upper, unit day (lower %s)' % other,
            win({'range': [other, VV], 'unit': 'day'}, sort='d'), cols=('n',))

    # the integer arguments of window operators and of $group's N accumulators
    def wop(op):
        return [{'$setWindowFields': {'sortBy': {'x': 1}, 'output': {'w': op}}}]
    sumw = [{'$group': {'_id': None, 'n': {'$sum': '$w'}}}, {'$project': {'_id': 0}}]
    sizew = [{'$group': {'_id': None, 'n': {'$sum': {'$size': '$w'}}}}, {'$project': {'_id': 0}}]
    add('$shift by', wop({'$shift': {'output': '$x', 'by': VV, 'default': 0}}) + sumw, cols=('n',))
    add('$expMovingAvg N', wop({'$expMovingAvg': {'input': '$x', 'N': VV}}) +
        [{'$group': {'_id': None, 'n': {'$sum': {'$trunc': [{'$multiply': ['$w', 1000]}]}}}},
         {'$project': {'_id': 0}}], cols=('n',))
    for op in ('$firstN', '$lastN', '$minN', '$maxN'):
        add('$setWindowFields %s n' % op, wop({op: {'input': '$x', 'n': VV}}) + sizew, cols=('n',))
        add('$group %s n' % op, [{'$group': {'_id': None, 'r': {op: {'input': '$x', 'n': VV}}}},
                                 {'$project': {'_id': 0, 'n': {'$size': '$r'}, 's': {'$sum': '$r'}}}])
    for op in ('$topN', '$bottomN'):
        add('$setWindowFields %s n' % op, wop({op: {'output': '$x', 'sortBy': {'x': 1}, 'n': VV}}) + sizew,
            cols=('n',))
        add('$group %s n' % op, [{'$group': {'_id': None, 'r': {op: {'output': '$x', 'sortBy': {'x': 1}, 'n': VV}}}},
                                 {'$project': {'_id': 0, 'n': {'$size': '$r'}, 's': {'$sum': '$r'}}}])
    return S


def command_slots():
    """The integer arguments of find, count, aggregate and delete."""
    S = []
    rows = [('rows', 0, 'rows')]

    def add(obj, cmd, measures=NUM, fixture=FIX, setup=(), **meta):
        S.append(Slot('mongodb', 'command', obj, J(cmd), fixture=fixture, setup=tuple(setup),
                      source='context:command',
                      meta=dict({'measures': measures, 'size_like': True, 'oracles': ['wrap', 'monotonic']}, **meta)))
    base = {'find': '{t}', 'filter': {}, 'sort': {'_id': 1}, 'projection': {'_id': 1}}
    add('find limit', dict(base, limit=VV), rows)
    add('find skip', dict(base, skip=VV), rows)
    add('find batchSize', dict(base, batchSize=VV, **{'@first': True}), rows)
    add('find min', {'find': '{t}', 'filter': {}, 'hint': {'x': 1}, 'min': {'x': VV}, 'projection': {'_id': 1}}, rows)
    add('find max', {'find': '{t}', 'filter': {}, 'hint': {'x': 1}, 'max': {'x': VV}, 'projection': {'_id': 1}}, rows)
    for name, sl in (('$slice n', VV), ('$slice skip', [VV, 2]), ('$slice limit', [1, VV])):
        add('find projection ' + name, {'find': '{t}', 'filter': {'_id': 9},
                                        'projection': {'_id': 0, 'a': {'$slice': sl}}, '@cols': ['a']})
    add('count limit', {'count': '{t}', 'query': {}, 'limit': VV, '@pick': 'n'})
    add('count skip', {'count': '{t}', 'query': {}, 'skip': VV, '@pick': 'n'})
    add('aggregate batchSize', {'aggregate': '{t}', 'pipeline': [{'$project': {'_id': 1}}],
                                'cursor': {'batchSize': VV}, '@first': True}, rows)
    add('delete limit', {'aggregate': '{t}', 'pipeline': [{'$count': 'n'}], 'cursor': {}, '@cols': ['n']},
        fixture=FIX_RW, setup=[J({'delete': '{t}', 'deletes': [{'q': {}, 'limit': VV}]})])
    return S


def update_modifier_slots():
    """The documented integer modifiers of update operators."""
    S = []

    def add(obj, u, field, arr):
        q = _agg1('{"$match": {"_id": 1}}', '"$%s"' % field, arr).replace('"aggregate": 1', '"aggregate": "{t}"')
        S.append(Slot('mongodb', 'update', obj, q, fixture=FIX_RW, source='context:update',
                      setup=(J({'update': '{t}', 'updates': [{'q': {'_id': 1}, 'u': u}]}),),
                      meta={'size_like': True, 'oracles': ['wrap', 'monotonic']}))
    for b in ('and', 'or', 'xor'):
        add('$bit ' + b, {'$bit': {'x': {b: VV}}}, 'x', False)
    add('$push $slice', {'$push': {'a': {'$each': [9, 10], '$slice': VV}}}, 'a', True)
    add('$push $position', {'$push': {'a': {'$each': [99], '$position': VV}}}, 'a', True)
    add('$pop', {'$pop': {'a': VV}}, 'a', True)
    return S


def option_slots():
    """Collection and index options: created with the value, read back from the catalog."""
    S = []

    def add(obj, create, read, small=SMALL):
        S.append(Slot('mongodb', 'option', obj, read, setup=(J({'drop': '{t}'}),) + tuple(J(c) for c in create),
                      small=small, source='context:option',
                      meta={'readback': True, 'measures': NUM, 'oracles': ['readback', 'wrap', 'monotonic']}))

    def coll(path):
        return J({'listCollections': 1, 'filter': {'name': '{t}'}, '@cols': [path]})

    def index(path):
        return _agg([{'$indexStats': {}}, {'$match': {'name': 'i'}}, {'$project': {'_id': 0, 'r': '$' + path}}],
                    ['r'])

    def ci(spec):
        return [{'create': '{t}'}, {'createIndexes': '{t}', 'indexes': [dict(spec, name='i')]}]
    add('capped size', [{'create': '{t}', 'capped': True, 'size': VV}], coll('options.size'), small=(100, 101, 102))
    add('capped max', [{'create': '{t}', 'capped': True, 'size': 4096, 'max': VV}], coll('options.max'))
    add('collation strength', [{'create': '{t}', 'collation': {'locale': 'en', 'strength': VV}}],
        coll('options.collation.strength'))
    add('clustered expireAfterSeconds', [{'create': '{t}', 'clusteredIndex': {'key': {'_id': 1}, 'unique': True},
                                          'expireAfterSeconds': VV}], coll('options.expireAfterSeconds'))
    add('timeseries bucketMaxSpanSeconds',
        [{'create': '{t}', 'timeseries': {'timeField': 'd', 'bucketMaxSpanSeconds': VV, 'bucketRoundingSeconds': VV}}],
        coll('options.timeseries.bucketMaxSpanSeconds'))
    add('timeseries expireAfterSeconds', [{'create': '{t}', 'timeseries': {'timeField': 'd'},
                                           'expireAfterSeconds': VV}], coll('options.expireAfterSeconds'))
    add('index expireAfterSeconds', ci({'key': {'d': 1}, 'expireAfterSeconds': VV}), index('spec.expireAfterSeconds'))
    add('index key direction', ci({'key': {'x': VV}}), index('spec.key.x'))
    add('2d index bits', ci({'key': {'p': '2d'}, 'bits': VV}), index('spec.bits'))
    add('2d index max', ci({'key': {'p': '2d'}, 'max': VV}), index('spec.max'), small=(100, 101, 102))
    add('2d index min', ci({'key': {'p': '2d'}, 'min': VV, 'max': 2 ** 62}), index('spec.min'))
    add('text index weight', ci({'key': {'s': 'text'}, 'weights': {'s': VV}}), index('spec.weights.s'))
    add('text index version', ci({'key': {'s': 'text'}, 'textIndexVersion': VV}), index('spec.textIndexVersion'))
    add('2dsphere index version', ci({'key': {'loc': '2dsphere'}, '2dsphereIndexVersion': VV}),
        index('spec.2dsphereIndexVersion'))
    return S


# --- a constant compared with stored numbers: scan, index, $expr, and the exact answer ---
def _stored():
    """(id, extended JSON text, exact value) of every stored number."""
    out, k = [], 0
    vals = [0, 1, -1]
    for w in (24, 31, 32, 53, 63, 64):
        for d in (-1, 0, 1):
            vals += [2 ** w + d, -(2 ** w + d)]
    for x in vals:
        if V.INT64_MIN <= x <= V.INT64_MAX:
            out.append((k, {'$numberLong': str(x)}, Fraction(x)))
            k += 1
        f = float(x)
        out.append((k, {'$numberDouble': repr(f)}, Fraction(f)))
        k += 1
        out.append((k, {'$numberDecimal': str(x)}, Fraction(x)))
        k += 1
    out.append((k, {'$numberDouble': '1.5'}, Fraction(3, 2)))
    return out


def narrowing_slots():
    stored = _stored()
    fixture = (J({'drop': '{t}', '@once': True}),
               J({'insert': '{t}', 'documents': [{'_id': k, 'a': j} for k, j, _ in stored]}),
               J({'createIndexes': '{t}', 'indexes': [{'key': {'a': 1}, 'name': 'a_1'}]}))
    tail = [{'$sort': {'_id': 1}}, {'$group': {'_id': None, 'ids': {'$push': '$_id'}}}, {'$project': {'_id': 0}}]
    ops = {'$lt': lambda a, c: a < c, '$lte': lambda a, c: a <= c, '$eq': lambda a, c: a == c,
           '$gte': lambda a, c: a >= c, '$gt': lambda a, c: a > c}
    consts = {'int64': [], 'double': [], 'decimal128': []}
    exact = {}
    for x in V.width_neighbours(-2 ** 65, 2 ** 65):
        if V.INT64_MIN <= x <= V.INT64_MAX:
            t = json.dumps({'$numberLong': str(x)})
            consts['int64'].append(t)
            exact[t] = Fraction(x)
        f = float(x)
        t = json.dumps({'$numberDouble': repr(f)})
        if t not in exact:
            consts['double'].append(t)
            exact[t] = Fraction(f)
        t = json.dumps({'$numberDecimal': str(x)})
        consts['decimal128'].append(t)
        exact[t] = Fraction(x)
    out = []
    for typ, pool in consts.items():
        for op, fn in ops.items():
            def expect(v, fn=fn):
                ids = [k for k, _, a in stored if fn(a, exact[v])]
                return Obs('ok', rows=[('[' + ', '.join(str(i) for i in ids) + ']',)] if ids else [])
            paths = {
                'scan': ((), _agg([{'$match': {'a': {op: VV}}}] + tail, ['ids'], hint={'$natural': 1})),
                'index': ((), _agg([{'$match': {'a': {op: VV}}}] + tail, ['ids'], hint={'a': 1})),
                'expr': ((), _agg([{'$match': {'$expr': {op: ['$a', VV]}}}] + tail, ['ids'], hint={'$natural': 1})),
            }
            out.append(Slot('mongodb', 'narrowing', '%s %s' % (typ, op), '', vtype='raw', fixture=fixture,
                            source='context:narrowing',
                            meta={'paths': paths, 'expect': expect, 'pool': list(pool), 'oracles': ['paths']}))
    return out


def accumulator_fixture_slots():
    out = []
    for typ, wrap, xs in (('int32', '$numberInt', [2 ** 30, 2 ** 31 - 1]),
                          ('int64', '$numberLong', [2 ** 62, 2 ** 63 - 1]),
                          ('decimal128', '$numberDecimal', [Decimal(10) ** 33, Decimal(10) ** 34 - 1]),
                          ('decimal128 scale 10', '$numberDecimal',
                           [Decimal(10) ** 23, (Decimal(10) ** 34 - 1).scaleb(-10)])):
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]

        def prog(v, wrap=wrap):
            x, k = v.split('|')
            return [J({'drop': '{t}'}),
                    J({'insert': '{t}', 'documents': [{'_id': i, 'c': {wrap: x}} for i in range(int(k))]}),
                    _agg([{'$group': {'_id': None, 'r': {'$sum': '$c'}}}, {'$project': {'_id': 0}}], ['r'])]

        def expect(v):
            x, k = v.split('|')
            return str(Decimal(x) * int(k))
        out.append(Slot('mongodb', 'accumulator', '$sum ' + typ, '', vtype='raw', source='context:accumulator',
                        meta={'program_fn': prog, 'pool': pool, 'expect': expect, 'oracles': ['exact']}))
    return out


def cast_slots():
    return [Slot('mongodb', 'cast', op, expr_query('{"%s": [{v}]}' % op), vtype='float', small=(1.0, 1.5, 2.0),
                 source='context:cast', meta={'measures': NUM, 'oracles': ['monotonic']})
            for op in ('$toInt', '$toLong', '$toDouble', '$toDecimal', '$trunc', '$round', '$ceil', '$floor')]


def context_slots():
    return (stage_slots() + command_slots() + update_modifier_slots() + option_slots() + narrowing_slots() +
            accumulator_fixture_slots() + cast_slots())


# ---------------------------------------------------------------------------------- build ---
def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=16, log=print):
    slots = []
    cat = None
    if 'catalog' in sources or 'harvest' in sources:
        cat = catalog(eng, workers)
        log('mongodb catalog: %d candidate names in the binary; recognized: %s' % (
            len(candidates()), ', '.join('%s %d' % (k, len(v)) for k, v in cat.items())))
    if 'catalog' in sources:
        parts = [('expressions', expression_slots(eng, cat['expression'], workers)),
                 ('accumulators', accumulator_slots(eng, cat['accumulator'], workers)),
                 ('window functions', window_slots(eng, cat['window'], workers)),
                 ('query operators', query_slots(eng, cat['query'], workers)),
                 ('update operators', update_slots(eng, cat['update'], min(workers, 8))),
                 ('server parameters', setting_slots(eng))]
        for name, ss in parts:
            log('  %s: %d live integer slots' % (name, len(ss)))
            slots += ss
    if 'context' in sources:
        cs = context_slots()
        log('  context slots: %d' % len(cs))
        slots += cs
    if 'harvest' in sources and testdir:
        from . import mongodb_suite as H
        hs = H.harvest_slots(eng, testdir, set(cat['expression']), log=log)
        log('  harvested slots from %s: %d' % (testdir, len(hs)))
        slots += hs
    return slots
