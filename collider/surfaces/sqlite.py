"""SQLite surfaces. Catalog: pragma_function_list and pragma_pragma_list.
Contexts: FTS3/4/5 auxiliary functions, R*Tree storage, the code-point round
trip, two date routes, the shell's CSV export. Harvest: test/*.test."""
import re

from .. import values as V
from ..core import Slot
from .common import infer_int_slots, parallel_map
from .harvest import sites, sqlite_tcl_blocks, Deduper

WRAP = ("WITH r(x) AS MATERIALIZED (SELECT %CALL%) SELECT CASE WHEN "
        "length(CAST(x AS BLOB)) <= 256 THEN quote(x) END, length(CAST(x AS BLOB)), "
        "typeof(x) FROM r")
SERIES = "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<6) "
WRAP_WINDOW = (SERIES + "SELECT group_concat(coalesce(quote(y),'-'), ',') FROM "
               "(SELECT %CALL% OVER (ORDER BY i) AS y FROM c)")
WRAP_AGG = SERIES + "SELECT quote(%CALL%) FROM c"
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]

FILLERS = ["'abcdefghij'", "3", "'2000-01-01 12:34:56'", "'[10,20,30]'", "1.5",
           "x'0102030405'", "'a.b.c.d'"]
DENY = {'usleep', 'sleep', 'load_extension', 'readfile', 'writefile', 'edit', 'fts3_tokenizer',
        'sqlite_drop_column', 'sqlite_rename_column', 'sqlite_rename_table',
        'sqlite_rename_test', 'sqlite_rename_quotefix', 'random', 'shell_add_schema',
        'shell_escape_crnl', 'shell_idquote', 'shell_int32', 'shell_module_schema',
        'shell_putsnl', 'sha3_query', 'sqlite_offset', 'unistr', 'unistr_quote'}


def catalog(eng):
    o = eng.run(["SELECT name, narg, type FROM pragma_function_list ORDER BY name, narg"])
    fns = {}
    for row in o.rows:
        name, narg, typ = row[0].strip("'"), int(row[1]), row[2].strip("'")
        fns.setdefault((name, typ), set()).add(narg)
    o = eng.run(["SELECT name FROM pragma_pragma_list ORDER BY name"])
    pragmas = [r[0].strip("'") for r in o.rows]
    return fns, pragmas


def function_slots(eng, fns, workers=32):
    items = []
    for (name, typ), nargs in sorted(fns.items()):
        if name in DENY or name.startswith('sqlite_') and name not in ('sqlite_compileoption_get',):
            continue
        arities = sorted({n for n in nargs if 1 <= n <= 4} | ({1, 2, 3} if -1 in nargs else set()))
        if not arities:
            continue
        items.append((name, typ, arities))

    def one(item):
        name, typ, arities = item
        if typ == 'w':
            wrap, fill = WRAP_WINDOW, FILLERS[:3] + ['i']
        elif typ == 'a':
            wrap, fill = WRAP_AGG, ['i'] + FILLERS[:3]
        else:
            wrap, fill = WRAP, FILLERS
        return infer_int_slots(
            eng, 'sqlite', name, arities, fill, lambda c, w=wrap: w.replace('%CALL%', c),
            meta={'measures': FN_MEASURES if typ == 's' else [('len', 0, 'len')],
                  'kind_col': 2 if typ == 's' else None,
                  'size_like': True, 'oracles': ['wrap', 'monotonic']})
    return parallel_map(one, items, workers)


def pragma_slots(pragmas):
    out = []
    for p in pragmas:
        out.append(Slot('sqlite', 'pragma', p, 'PRAGMA %s' % p, setup=('PRAGMA %s={v}' % p,),
                        small=(100, 101, 102),
                        meta={'readback': True, 'file_db': True,
                              'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


FTS_FIXTURE = {
    m: ("CREATE VIRTUAL TABLE ft USING %s(a, b, c)" % m,
        "INSERT INTO ft VALUES('AAA x one', 'BBB x two', 'CCC x three')",
        "INSERT INTO ft VALUES('w1 w2 w3 w4 w5 w6 w7 w8 w9 x', 'p q r x', 's t u x')")
    for m in ('fts3', 'fts4', 'fts5')}
FTS_WRAP = ("SELECT group_concat(quote(y), '|') FROM (SELECT %CALL% AS y FROM ft "
            "WHERE ft MATCH 'x' ORDER BY rowid)")


def vtab_function_slots(eng, fns, plain_live, workers=32):
    """Functions that are not live in a plain SELECT are tried with an FTS table
    as their first argument: that is how auxiliary functions are reached."""
    cands = [(name, nargs) for (name, typ), nargs in sorted(fns.items())
             if typ == 's' and name not in plain_live and name not in DENY]
    items = [(m, name, nargs) for m in FTS_FIXTURE for name, nargs in cands]

    def one(item):
        m, name, nargs = item
        arities = sorted({n for n in nargs if 2 <= n <= 6} | ({2, 3, 4, 5, 6} if -1 in nargs else set()))
        return infer_int_slots(
            eng, 'sqlite', name, arities, ["'['", "1"],
            lambda c: FTS_WRAP.replace('%CALL%', c), small=(0, 1, 2), max_combos=32,
            first_args=('ft',), surface='vtab-function', fixture=FTS_FIXTURE[m],
            meta={'context': m, 'measures': [('len', 0, 'len')],
                  'oracles': ['wrap', 'monotonic']}, source='context:' + m)
    return parallel_map(one, items, workers)


def rtree_slots():
    out = [Slot('sqlite', 'vtab-storage', 'rtree_i32', 'SELECT x0 FROM {t}',
                setup=('INSERT INTO {t} VALUES(1, {v}, {v})',),
                fixture=('CREATE VIRTUAL TABLE {t} USING rtree_i32(id, x0, x1)',),
                small=(10, 11, 12), source='context:rtree_i32',
                meta={'readback': True, 'measures': [('num', 0, 'num')],
                      'oracles': ['readback', 'wrap', 'monotonic']})]
    pool = [repr(x) for x in V.FLOAT_POOL] + [str(x) for x in V.width_neighbours() if x]
    for mod in ('rtree', 'rtree_i32'):
        out.append(Slot('sqlite', 'vtab-selffind', mod, '', vtype='raw', source='context:' + mod,
                        fixture=('CREATE VIRTUAL TABLE {t} USING %s(id, x0, x1)' % mod,),
                        meta={'paths': {'index': (('INSERT INTO {t} VALUES(1, {v}, {v})',),
                                                  'SELECT count(*) FROM {t} WHERE x0 <= {v} AND x1 >= {v}')},
                              'expect': lambda v: ('1',), 'pool': pool, 'oracles': ['paths']}))
    return out


def codepoint_slots():
    pool = [c for c in V.CODEPOINTS if c > 0]
    return [Slot('sqlite', 'roundtrip', 'char/unicode', '', vtype='raw', source='context:codepoint',
                 meta={'paths': {'roundtrip': ((), 'SELECT unicode(char({v}))')},
                       'expect': lambda v: (str(v),), 'pool': pool, 'oracles': ['paths']})]


def temporal_route_slots():
    pool = []
    for d in ('2000-01-01', '2000-12-31', '1999-02-28'):
        pool += ['%s %s' % (d, t) for t in V.TIME_FIELD_EDGES]
        pool += ['%s 12:00:00%s' % (d, f) for f in V.FRACTIONS]
    pool += V.DATETIME_EDGES
    return [Slot('sqlite', 'temporal-route', 'date', '', vtype='raw', source='context:temporal',
                 meta={'paths': {'direct': ((), "SELECT date('{v}')"),
                                 'via_julianday': ((), "SELECT date(julianday('{v}'))"),
                                 'via_unixepoch': ((), "SELECT date(unixepoch('{v}'), 'unixepoch')")},
                       'pool': pool, 'oracles': ['paths']})]


def shell_csv_slots():
    q = ('SELECT (SELECT count(*) FROM {t} JOIN {t2} USING(v)), (SELECT count(*) FROM {t2})')
    setup = ("CREATE TABLE {t}(v TEXT)",
             "INSERT INTO {t} VALUES('a' || char({v}) || 'b')",
             ".mode csv", ".output csv_{t}_{v}.csv", "SELECT v FROM {t}", ".output stdout",
             "CREATE TABLE {t2}(v TEXT)", ".import --csv csv_{t}_{v}.csv {t2}", ".mode quote")
    return [Slot('sqlite', 'shell-roundtrip', '.mode csv', '', vtype='raw',
                 source='context:shell-csv',
                 meta={'paths': {'export_import': (setup, q)}, 'expect': lambda v: ('1', '1'),
                       'pool': list(range(1, 0x21)) + [0x7f], 'oracles': ['paths']})]


def harvest_slots(testdir, per_key=6, limit=5000):
    dd, out = Deduper(per_key), []
    for fname, state, stmts in sqlite_tcl_blocks(testdir):
        for i, st in enumerate(stmts):
            if not re.match(r'\s*(SELECT|VALUES|WITH)\b', st, re.I):
                continue
            for site in sites(st):
                if not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('sqlite', 'function', site.fn, site.template,
                                fixture=tuple(state + stmts[:i]), small=(k, k + 1, k + 2),
                                pos=site.argpos, source='harvest:' + fname,
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    slots = []
    fns, pragmas = catalog(eng)
    log('sqlite catalog: %d function signatures, %d pragmas' % (len(fns), len(pragmas)))
    if 'catalog' in sources:
        fslots = function_slots(eng, fns, workers)
        log('  catalog function slots (live integer positions): %d' % len(fslots))
        slots += fslots
        slots += pragma_slots(pragmas)
    if 'context' in sources:
        plain_live = {s.obj for s in slots if s.surface == 'function'}
        vs = vtab_function_slots(eng, fns, plain_live, workers)
        log('  FTS auxiliary-function slots: %d' % len(vs))
        slots += vs + rtree_slots() + codepoint_slots() + temporal_route_slots() + shell_csv_slots()
        slots += _wide('sqlite')
    if 'harvest' in sources and testdir:
        hs = harvest_slots(testdir)
        log('  harvested slots from %s: %d' % (testdir, len(hs)))
        slots += hs
    if 'stmt' in sources and testdir:
        from . import stmt
        slots += stmt.build(eng, 'sqlite', list(stmt.sqlite_tcl_records(testdir)), 'sqlite', workers, log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()
