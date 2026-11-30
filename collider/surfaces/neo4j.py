"""Neo4j slot builder.

Four sources, as for the SQL engines. No slot is written for one function or one bug: each source
enumerates a whole surface.

  catalog   every function that SHOW FUNCTIONS lists (the default language, Cypher 25, whose list
            holds every name of Cypher 5 too), with the call form taken from the catalog's own
            signature text and typed fillers for the other arguments; the operators that the Cypher
            manual documents (the server lists none), each operand position; the read-only
            procedures of SHOW PROCEDURES that take an integer. {v} goes into one position at a
            time and the position is kept if the answers at 1, 2 and 3 differ (the package's liveness
            rule, surfaces.common.live).
            Settings: none. The community edition cannot change a setting at run time (SHOW
            SETTINGS lists them; dbms.setConfigValue is not there), and Cypher has no session
            setting.
  context   fixtures, generic for a graph database with a clause language: the integer arguments
            of clauses and patterns (LIMIT, SKIP, OFFSET, UNWIND of a range, list index and slice,
            the bounds of a variable-length and of a quantified pattern, path selectors, the batch
            size of CALL {...} IN TRANSACTIONS, the LIMIT of a vector SEARCH); a constant compared
            with stored integers and floats along the routes the engine has (label scan, range
            index, each with a literal and with a Bolt parameter; the same for a relationship
            property) against an exact reference; the exact sum and average of stored integers.
  harvest   the test suites' queries: every integer literal that is a whole argument of a call
            (the package's surfaces.harvest.sites), with the block's earlier updates as fixture.
  stmt      the test suites' statements: every integer literal anywhere and every run of digits
            in a string (surfaces.stmt.stmt_sites), validated by the package's
            stmt.validate. The package's stmt.candidates recognizes a statement by SQL's verbs
            (SELECT, INSERT, CREATE TABLE ...), so `candidates` below is a copy of it with
            Cypher's notion of a query (a RETURN clause) and of an update; nothing else differs.

Statements are Cypher text for adapters.neo4j_bolt.Neo4jBolt (see adapters/neo4j_bolt.py for the
three markers).
"""
import hashlib
import json
import re
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from fractions import Fraction
from itertools import islice, product

from .. import values as V
from ..core import Obs, Slot, same_obs
from .common import live
from .harvest import Deduper, sites
from . import stmt as ST

from . import neo4j_suite as suite

SMALL = (1, 2, 3)
MAX_COMBOS = 48

# --------------------------------------------------------------------- committed state ---
# Server a holds two empty indexes (no probe ever commits). Server b holds eight nodes and eight
# relationships with a vector each, and their vector indexes.
VEC = "{indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'euclidean'}}"
INIT_A = ["CREATE INDEX wbt_rng_n IF NOT EXISTS FOR (n:WbtIdx) ON (n.x)",
          "CREATE INDEX wbt_rng_r IF NOT EXISTS FOR ()-[r:WBT_IDX]-() ON (r.x)",
          "CALL db.awaitIndexes(120)"]
INIT_B = ["CREATE VECTOR INDEX wbt_vec_n IF NOT EXISTS FOR (n:WbtVec) ON (n.v) OPTIONS " + VEC,
          "CREATE VECTOR INDEX wbt_vec_r IF NOT EXISTS FOR ()-[r:WBT_VEC]-() ON (r.v) OPTIONS " + VEC,
          "MATCH (n:WbtVec) DETACH DELETE n",
          "UNWIND range(1, 8) AS i CREATE (a:WbtVec {i: i, v: [toFloat(i), toFloat(i * 2), 1.0]})"
          "-[:WBT_VEC {i: i, v: [toFloat(i), toFloat(i * 2), 1.0]}]->(a)",
          "CALL db.awaitIndexes(120)"]


def init(eng):
    eng.commit('a', INIT_A)
    if eng.ports.get('b'):
        eng.commit('b', INIT_B)


def pmap(fn, items, workers):
    out = []
    with ThreadPoolExecutor(workers) as ex:
        for r in ex.map(fn, items):
            out.extend(r)
    return out


# ----------------------------------------------------------------------------- catalog ---
# Typed fillers: constants of each type that a signature names. Later entries are alternatives for
# a call that the earlier ones leave dead or reject (a unit, a temporal text, a rounding mode).
FILL = {
    'INTEGER': ['3', '10'],
    'FLOAT': ['1.5', '0.5', '1.23456789'],
    'STRING': ["'a.b.c.d'", "'.'", "'abcdefghij'", "'42'", "'day'", "'2020-06-15T12:30:45'", "'HALF_UP'",
               "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'", "'yyyy-MM-dd'"],
    'BOOLEAN': ['true'],
    'ANY': ["'abcdefghij'", '3', '[10, 20, 30]', "date('2020-06-15')", '{a: 1, b: 2}', '1.5',
            "'2020-06-15T12:30:45'", "datetime('2020-06-15T12:30:45Z')"],
    'MAP': ['{a: 1, b: 2}', '{x: 1.5, y: 2.5}', '{year: 2020, month: 6, day: 15}'],
    'LIST<ANY>': ['[10, 20, 30, 40, 50]', "['a', 'b', 'c']", '[1.5, 2.5, 3.5]', '[[1, 2], [3, [4, 5]]]'],
    'LIST<STRING>': ["['a', 'b', 'c']"],
    'LIST<INTEGER | FLOAT>': ['[1.5, 2.5, 3.5]', '[10, 20, 30]'],
    'POINT': ['point({x: 1.5, y: 2.5})'],
    'DATE': ["date('2020-06-15')"],
    'LOCAL TIME': ["localtime('12:30:45')"],
    'ZONED TIME': ["time('12:30:45+01:00')"],
    'LOCAL DATETIME': ["localdatetime('2020-06-15T12:30:45')"],
    'ZONED DATETIME': ["datetime('2020-06-15T12:30:45Z')"],
    'DURATION': ["duration('P1DT2H')"],
    'VECTOR': ['vector([1.5, 2.5, 3.5], 3, FLOAT32)'],
    'UUID': ["uuid('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11')"],
}
# types with no constant: an element of the graph. A signature with one is not called.
NO_FILL = ('NODE', 'RELATIONSHIP', 'PATH', 'GRAPH')
# never called: random and time-dependent functions, and the two that read LOAD CSV's state
FN_DENY = re.compile(r'^(rand|randomUUID|timestamp|file|linenumber|\w+\.(realtime|statement|transaction))$')
# never called: what waits or changes server state (the other procedures are filtered by mode)
PROC_DENY = re.compile(r'^(db\.awaitIndex|db\.awaitIndexes|db\.prepareForReplanning)$')


def _split_top(t, sep='|'):
    out, depth, cur = [], 0, ''
    for c in t:
        if c in '<[(':
            depth += 1
        elif c in '>])':
            depth -= 1
        if c == sep and depth == 0:
            out.append(cur.strip())
            cur = ''
        else:
            cur += c
    out.append(cur.strip())
    return [x for x in out if x]


def fillers_for(typ):
    """Constants for a type of the catalog, or None if one of its member types has none."""
    t = typ.strip()
    if t.startswith('[') and t.endswith(']'):           # an enumeration: [NFC, NFD, NFKC, NFKD]
        return [w.strip() for w in t[1:-1].split(',')][:4]
    if t in FILL:
        return list(FILL[t])
    out = []
    for part in _split_top(t):
        if part in NO_FILL:
            continue
        f = FILL.get(part)
        if f is None and part.startswith('LIST<'):
            f = FILL['LIST<ANY>']
        if f is None:
            return None
        out += [x for x in f if x not in out]
    return out or None


_ARG = re.compile(r'([A-Za-z_]\w*)(\s*=\s*[^,:()|]*?)?\s*::\s*')
_ATOM = re.compile(r'[A-Z][A-Z0-9]*(?: (?:TIME|DATETIME))?')


def _atom_at(s, i):
    """The end of the type atom that starts at s[i] (INTEGER, LOCAL TIME, LIST<...>, an enumeration
    in brackets), or -1."""
    if s.startswith('LIST<', i):
        depth, j = 1, i + 5
        while j < len(s) and depth:
            depth += (s[j] == '<') - (s[j] == '>')
            j += 1
        return j if depth == 0 else -1
    if s.startswith('[', i):
        j = s.find(']', i)
        return j + 1 if j >= 0 else -1
    m = _ATOM.match(s, i)
    return m.end() if m else -1


def _type_at(s, i):
    """The end of the type that starts at s[i]: atoms joined by ' | '. A '|' that is not followed
    by a type atom belongs to the call form (reduce's `list | expression`)."""
    j = _atom_at(s, i)
    while j >= 0:
        m = re.compile(r'\s*\|\s*').match(s, j)
        k = _atom_at(s, m.end()) if m else -1
        if k < 0:
            break
        j = k
    return j


def parse_signature(sig, args=None):
    """The call form of a catalog entry, read from the catalog's own signature text.
    -> (name, template, specs) or (name, None, reason). template: the text inside the parentheses
    with §k§ for argument k; specs: [(name, type, optional)]. Every `name [= default] :: TYPE` is an
    argument; the text around the arguments (', ', ' IN ', ' WHERE ', ' | ', ' = ') stays. (The
    catalog's argumentDescription is not used: for nine signatures it names other arguments than
    the signature does.)"""
    m = re.match(r'([\w.]+)\((.*)\)(\s*::.*)?$', sig, re.S)
    if not m:
        return sig, None, 'unparsed'
    name, inner = m.group(1), m.group(2)
    specs, pos, tmpl = [], 0, ''
    while True:
        mm = _ARG.search(inner, pos)
        if not mm:
            break
        end = _type_at(inner, mm.end())
        if end < 0:
            return name, None, 'the type of %s is not read' % mm.group(1)
        tmpl += inner[pos:mm.start()] + '§%d§' % len(specs)
        specs.append((mm.group(1), inner[mm.end():end].strip(), mm.group(2) is not None))
        pos = end
    tmpl += inner[pos:]
    if '[' in tmpl or ']' in tmpl or '::' in tmpl:
        return name, None, 'a syntax form the builder does not expand: ' + inner[:60]
    return name, tmpl, specs


def call_forms(name, tmpl, specs):
    """-> [(template, indexes of the arguments it has)]: every arity from the required arguments
    to all of them, for a plain comma-separated form; the full form otherwise."""
    n = len(specs)
    plain = tmpl == ', '.join('§%d§' % k for k in range(n))
    if not plain:
        return [(tmpl, list(range(n)))]
    req = n
    while req > 0 and specs[req - 1][2]:
        req -= 1
    return [(', '.join('§%d§' % k for k in range(a)), list(range(a))) for a in range(max(req, 0), n + 1)]


def _is_list(o):
    return o.ok and o.rows and o.rows[0] and o.rows[0][0].startswith('[') and (o.types or [''])[0] == 'other'


def _is_str(o):
    return o.ok and o.rows and o.rows[0] and (o.types or [''])[0] == 'str'


PLAIN = '%sRETURN %s AS r'
STRQ = ('%sWITH %s AS r RETURN CASE WHEN size(r) > 4096 THEN left(r, 2048) + right(r, 2048) ELSE r END AS r, '
        'size(r) AS n')
LISTQ = '%sWITH %s AS r RETURN size(r) AS n, CASE WHEN size(r) <= 256 THEN r END AS r'
AGG = 'UNWIND range(1, 6) AS i '
NUM0 = [('num', 0, 'num')]


def probe_call(eng, call, prefix='', fixture=()):
    """The package's liveness rule on one call form. -> (query, measures) or None. The query returns
    the value itself; a string longer than 4096 characters is cut to its two ends and comes with
    its length, a list comes with its size and is dropped above 256 elements."""
    q = PLAIN % (prefix, call)
    obs = []
    for b in SMALL:
        obs.append(eng.run([q.replace('{v}', str(b))], fixture=fixture))
        if not obs[-1].ok:
            return None
    if not live(obs):
        return None
    plain = [('num', 0, 'num'), ('len', 0, 'len')]
    forms = [(q, plain)]
    if _is_list(obs[0]):
        # the second form is for a result that the server types as ANY (size() does not compile)
        forms = [(LISTQ % (prefix, call), NUM0), (LISTQ % (prefix, call + ' + []'), NUM0), (q, plain)]
    elif _is_str(obs[0]):
        forms = [(STRQ % (prefix, call), [('len', 1, 'len')]), (q, plain)]
    for q, meas in forms:
        a, b = (eng.run([q.replace('{v}', '1')], fixture=fixture) for _ in range(2))
        if a.ok and b.ok:
            return (q, meas) if a.key() == b.key() else None     # the answer must repeat
    return None


def catalog_functions(eng):
    o = eng.commit('a', ["SHOW FUNCTIONS YIELD name, category, signature, isBuiltIn, aggregating, "
                         "argumentDescription RETURN name, category, signature, isBuiltIn, aggregating, "
                         "argumentDescription ORDER BY name, signature"])[0]
    return [dict(name=r[0], category=r[1], signature=r[2], builtin=r[3], agg=r[4], args=r[5]) for r in o]


def function_slots(eng, fns, workers=16, info=None):
    skipped = []

    def one(f):
        name, tmpl, specs = parse_signature(f['signature'])
        if not f['builtin']:
            skipped.append((f['signature'], 'not built in'))
            return []
        if FN_DENY.match(name):
            skipped.append((f['signature'], 'deny list'))
            return []
        if tmpl is None:
            skipped.append((f['signature'], specs))
            return []
        varnames = {}
        for k, (an, typ, _) in enumerate(specs):
            if typ == 'VARIABLE':
                varnames[k] = 'w%s' % 'ab'[len(varnames) % 2]
        fill = {}
        for k, (an, typ, _) in enumerate(specs):
            if k in varnames:
                fill[k] = [varnames[k]]
                continue
            fs = fillers_for(typ)
            if fs is None:
                skipped.append((f['signature'], 'no constant of type %s' % typ))
                return []
            if varnames and typ in ('ANY', 'BOOLEAN'):
                fs = list(varnames.values()) + fs      # an expression over the form's own variables
            if f['agg'] and k == 0:
                fs = ['i'] + fs                         # the aggregated column
            fill[k] = fs
        out = []
        prefix = AGG if f['agg'] else ''
        for form, idx in call_forms(name, tmpl, specs):
            for pos in idx:
                if pos in varnames:
                    continue
                others = [fill[k] for k in idx if k != pos]
                keys = [k for k in idx if k != pos]
                for combo in islice(product(*others), MAX_COMBOS):
                    text = form
                    for k, val in zip(keys, combo):
                        text = text.replace('§%d§' % k, val)
                    call = '%s(%s)' % (name, text.replace('§%d§' % pos, '{v}'))
                    hit = probe_call(eng, call, prefix)
                    if hit:
                        out.append(Slot('neo4j', 'function', name, hit[0], small=SMALL, pos=pos, source='catalog',
                                        meta={'call': call, 'argtype': specs[pos][1], 'size_like': True,
                                              'measures': hit[1], 'oracles': ['wrap', 'monotonic'],
                                              'arity': len(idx)}))
                        break
        return out
    slots = pmap(one, fns, workers)
    seen, out = set(), []
    for s in slots:                        # one slot per query, whatever overload produced it
        if s.query not in seen:
            seen.add(s.query)
            out.append(s)
    if info is not None:
        info['functions_skipped'] = sorted(skipped)
        have = {(x.obj, x.meta['arity'], x.pos) for x in out}
        ints = []
        for f in fns:
            name, tmpl, specs = parse_signature(f['signature'])
            if tmpl is None:
                continue
            for form, idx in call_forms(name, tmpl, specs):
                ints += [('%s/%d arg %d (%s)' % (name, len(idx), k, specs[k][0]), (name, len(idx), k) in have)
                         for k in idx if 'INTEGER' in specs[k][1]]
        info['integer_parameters'] = len(ints)
        info['integer_parameters_live'] = sum(1 for _, ok in ints if ok)
        info['integer_parameters_dead'] = sorted(n for n, ok in ints if not ok)
    return out


# The operators of the Cypher manual (Expressions > Operators; the server has no list of them):
# (section, name, forms). A form has {v} for the probed operand and § for the other one, which is
# filled from the typed constants given.
NUMS = ['3', '1.5']
STRS = ["'abcdefghij'", "'a.b.c.d'"]
LISTS = ['[10, 20, 30, 40, 50]', '[1, 2.0, 30]']
TEMPS = ["duration('P1DT2H')", "date('2020-06-15')", "datetime('2020-06-15T12:30:45Z')", "localtime('12:30:45')"]


def _binary(sym, others):
    return [('{v} ' + sym + ' §', others), ('§ ' + sym + ' {v}', others)]


OPERATORS = (
    [('mathematical', s, _binary(s, NUMS)) for s in ('+', '-', '*', '/', '%', '^')] +
    [('mathematical', 'unary -', [('-{v}', None)]), ('mathematical', 'unary +', [('+{v}', None)])] +
    [('comparison', s, _binary(s, NUMS)) for s in ('=', '<>', '<', '>', '<=', '>=')] +
    [('comparison', 'IS NULL', [('{v} IS NULL', None)]), ('comparison', 'IS NOT NULL', [('{v} IS NOT NULL', None)]),
     ('comparison', 'IS ::', [('{v} IS :: §', ['INTEGER', 'FLOAT', 'STRING'])])] +
    [('boolean', s, _binary(s, ['true', 'false'])) for s in ('AND', 'OR', 'XOR')] +
    [('boolean', 'NOT', [('NOT {v}', None)])] +
    [('string', s, _binary(s, STRS)) for s in ('+', '||', 'STARTS WITH', 'ENDS WITH', 'CONTAINS', '=~')] +
    [('list', s, _binary(s, LISTS)) for s in ('+', '||', 'IN')] +
    [('list', 'index []', [('§[{v}]', LISTS)]),
     ('list', 'slice [a..]', [('§[{v}..]', LISTS)]),
     ('list', 'slice [..b]', [('§[..{v}]', LISTS)]),
     ('list', 'slice [a..b]', [('§[{v}..3]', LISTS), ('§[1..{v}]', LISTS)])] +
    [('map', 'index []', [('§[{v}]', ['{a: 1, b: 2}'])])] +
    [('temporal', s, _binary(s, TEMPS)) for s in ('+', '-', '*', '/')]
)


def operator_slots(eng, workers=16):
    items = []
    for section, sym, forms in OPERATORS:
        for pos, (form, others) in enumerate(forms):
            items.append((section, sym, pos, form, others))

    def one(item):
        section, sym, pos, form, others = item
        for other in (others or [None]):
            call = form if other is None else form.replace('§', other)
            hit = probe_call(eng, call)
            if hit:
                return [Slot('neo4j', 'function', 'operator %s (%s)' % (sym, section), hit[0], small=SMALL, pos=pos,
                             source='catalog', meta={'call': call, 'size_like': True, 'measures': hit[1],
                                                     'oracles': ['wrap', 'monotonic']})]
        return []
    return pmap(one, items, workers)


# typed constants for a procedure's arguments: the names of the two vector indexes of server b
# are the STRING constants that make an index procedure callable
PROC_FILL = {'STRING': ["'wbt_vec_n'", "'wbt_vec_r'"] + FILL['STRING'][:2],
             'ANY': ['[1.0, 2.0, 1.0]', 'vector([1.0, 2.0, 1.0], 3, FLOAT32)'] + FILL['ANY'][:3]}


def procedure_slots(eng, info=None):
    o = eng.commit('b', ["SHOW PROCEDURES YIELD name, mode, signature, argumentDescription, returnDescription "
                         "RETURN name, mode, signature, argumentDescription, returnDescription ORDER BY name"])[0]
    out, notes = [], []
    for name, mode, sig, args, rets in o:
        ints = [k for k, a in enumerate(args) if 'INTEGER' in a['type']]
        if not ints:
            continue
        if mode != 'READ':
            notes.append((sig, 'mode %s' % mode))
            continue
        if PROC_DENY.match(name):
            notes.append((sig, 'deny list (it waits)'))
            continue
        cols = [r['name'] for r in rets]
        req = len(args)
        while req > 0 and 'default' in args[req - 1]:
            req -= 1
        found = 0
        for arity in range(req, len(args) + 1):
            for pos in ints:
                if pos >= arity:
                    continue
                others = []
                for k in range(arity):
                    if k != pos:
                        others.append(PROC_FILL.get(args[k]['type']) or fillers_for(args[k]['type']) or ['null'])
                for combo in islice(product(*others), MAX_COMBOS):
                    a = list(combo)
                    a.insert(pos, '{v}')
                    call = '%s(%s)' % (name, ', '.join(a))
                    q = ('/*@b*/ CALL %s YIELD %s RETURN count(*) AS n, collect([%s])[..16] AS r'
                         % (call, ', '.join(cols), ', '.join(cols)))
                    obs = [eng.run([q.replace('{v}', str(b))]) for b in SMALL]
                    if live(obs):
                        out.append(Slot('neo4j', 'function', name, q, small=SMALL, pos=pos, source='catalog',
                                        meta={'call': call, 'argtype': args[pos]['type'], 'size_like': True,
                                              'measures': NUM0, 'oracles': ['wrap', 'monotonic'], 'arity': arity}))
                        found += 1
                        break
        notes.append((sig, '%d live integer position(s)' % found))
    if info is not None:
        info['procedures_with_an_integer'] = notes
    return out


# ------------------------------------------------------------------------------ fixtures ---
# the graph of the clause fixtures, built inside every probe's transaction: a chain of twelve
# nodes, and seven paths from one node to another (six of two steps, one of three)
FIX = ("UNWIND range(0, 11) AS i CREATE (:WbtN {i: i, v: 1})",
       "MATCH (a:WbtN), (b:WbtN) WHERE b.i = a.i + 1 CREATE (a)-[:WBT_NEXT {i: a.i}]->(b)",
       "CREATE (s:WbtS), (t:WbtT), (s)-[:WBT_P]->(:WbtM)-[:WBT_P]->(:WbtM)-[:WBT_P]->(t) "
       "WITH s, t UNWIND range(1, 6) AS k CREATE (s)-[:WBT_P]->(:WbtM {k: k})-[:WBT_P]->(t)")
CNT = 'RETURN count(n) AS n, sum(n.i) AS s'
ROWS = [('rows', 0, 'rows')]


def clause_slots(two_servers=True):
    S = []

    def add(obj, query, measures=NUM0, fixture=FIX, small=SMALL):
        S.append(Slot('neo4j', 'clause', obj, query, fixture=tuple(fixture), small=small, source='context:clause',
                      meta={'measures': measures, 'size_like': True, 'oracles': ['wrap', 'monotonic']}))
    M = 'MATCH (n:WbtN) '
    # LIMIT, SKIP, OFFSET
    add('LIMIT (WITH, ordered)', M + 'WITH n ORDER BY n.i LIMIT {v} ' + CNT)
    add('LIMIT (WITH, unordered)', M + 'WITH n LIMIT {v} RETURN count(n) AS n')
    add('LIMIT (RETURN, ordered)', M + 'RETURN n.i ORDER BY n.i LIMIT {v}', ROWS)
    add('LIMIT (RETURN, unordered)', M + 'RETURN n.v LIMIT {v}', ROWS)
    add('SKIP (WITH, ordered)', M + 'WITH n ORDER BY n.i SKIP {v} ' + CNT)
    add('SKIP (WITH, unordered)', M + 'WITH n SKIP {v} RETURN count(n) AS n')
    add('SKIP (RETURN, ordered)', M + 'RETURN n.i ORDER BY n.i SKIP {v}', ROWS)
    add('SKIP (RETURN, unordered)', M + 'RETURN n.v SKIP {v}', ROWS)
    add('OFFSET (WITH, ordered)', M + 'WITH n ORDER BY n.i OFFSET {v} ' + CNT)
    add('OFFSET (RETURN, ordered)', M + 'RETURN n.i ORDER BY n.i OFFSET {v}', ROWS)
    add('SKIP (LIMIT 3, ordered)', M + 'WITH n ORDER BY n.i SKIP {v} LIMIT 3 ' + CNT)
    add('LIMIT (SKIP 3, ordered)', M + 'WITH n ORDER BY n.i SKIP 3 LIMIT {v} ' + CNT)
    add('SKIP (LIMIT 11, unordered)', M + 'WITH n SKIP {v} LIMIT 11 RETURN count(n) AS n')
    add('LIMIT (SKIP 3, unordered)', M + 'WITH n SKIP 3 LIMIT {v} RETURN count(n) AS n')
    add('LIMIT (parameter)', '/*@params {"p": {v}}*/ ' + M + 'WITH n ORDER BY n.i LIMIT $p ' + CNT)
    add('SKIP (parameter)', '/*@params {"p": {v}}*/ ' + M + 'WITH n ORDER BY n.i SKIP $p ' + CNT)
    add('LIMIT (COUNT subquery)', 'RETURN COUNT { MATCH (n:WbtN) RETURN n LIMIT {v} } AS n')
    add('LIMIT (COLLECT subquery)', 'RETURN size(COLLECT { MATCH (n:WbtN) RETURN n.i ORDER BY n.i LIMIT {v} }) AS n')
    add('LIMIT (CALL subquery)', 'CALL () { MATCH (n:WbtN) RETURN n ORDER BY n.i LIMIT {v} } ' + CNT)
    add('SKIP (CALL subquery)', 'CALL () { MATCH (n:WbtN) RETURN n ORDER BY n.i SKIP {v} } ' + CNT)
    add('LIMIT (after DISTINCT)', M + 'RETURN DISTINCT n.i % 6 AS k ORDER BY k LIMIT {v}', ROWS)
    add('LIMIT (after aggregation)', M + 'WITH n.i % 6 AS k, count(*) AS c ORDER BY k LIMIT {v} RETURN count(k) AS n, '
        'sum(c) AS s')
    # UNWIND of a range and of a list
    XS = 'RETURN count(x) AS n, sum(x) AS s'
    add('UNWIND range end', 'UNWIND range(0, {v}) AS x WITH x LIMIT 7 ' + XS)
    add('UNWIND range start', 'UNWIND range({v}, 9) AS x WITH x LIMIT 7 ' + XS)
    add('UNWIND range step', 'UNWIND range(0, 100, {v}) AS x ' + XS)
    add('UNWIND range end (whole range)', 'UNWIND range(0, {v}) AS x ' + XS)
    add('UNWIND list element', 'UNWIND [{v}, 2, 3] AS x ' + XS)
    # list index and slice, on a list held in a variable
    L = 'WITH range(0, 99) AS l RETURN '
    add('list index', L + 'l[{v}] AS r')
    add('list slice from', L + 'size(l[{v}..]) AS n')
    add('list slice to', L + 'size(l[..{v}]) AS n')
    add('list slice from (to 50)', L + 'size(l[{v}..50]) AS n')
    add('list slice to (from 5)', L + 'size(l[5..{v}]) AS n', small=(6, 7, 8))
    # the bounds of a variable-length relationship and of a quantified pattern
    B = 'RETURN count(b) AS n, sum(b.i) AS s'
    for obj, bound in (('exact', '{v}'), ('minimum', '{v}..'), ('maximum', '..{v}'), ('maximum (minimum 1)', '1..{v}'),
                       ('minimum (maximum 11)', '{v}..11')):
        add('variable length ' + obj, 'MATCH (a:WbtN {i: 0})-[:WBT_NEXT*%s]->(b) %s' % (bound, B))
    for obj, bound in (('exact', '{v}'), ('minimum', '{v},'), ('maximum', ',{v}'), ('maximum (minimum 1)', '1,{v}'),
                       ('minimum (maximum 11)', '{v},11')):
        add('quantified path ' + obj, 'MATCH (a:WbtN {i: 0}) (()-[:WBT_NEXT]->()){%s} (b) %s' % (bound, B))
        add('quantified relationship ' + obj, 'MATCH (a:WbtN {i: 0})-[:WBT_NEXT]->{%s}(b) %s' % (bound, B))
    P = 'RETURN count(p) AS n, sum(length(p)) AS s'
    add('shortestPath maximum', 'MATCH (a:WbtN {i: 0}), (b:WbtN {i: 5}) MATCH p = shortestPath((a)-[:WBT_NEXT*..{v}]->(b)) '
        + P, small=(4, 5, 6))
    add('allShortestPaths maximum', 'MATCH (a:WbtS), (b:WbtT) MATCH p = allShortestPaths((a)-[:WBT_P*..{v}]->(b)) ' + P)
    # path selectors
    for obj, sel in (('SHORTEST k', 'SHORTEST {v}'), ('ANY k', 'ANY {v}'), ('SHORTEST k GROUPS', 'SHORTEST {v} GROUPS')):
        add('path selector ' + obj, 'MATCH p = %s (a:WbtS)-[:WBT_P]->+(b:WbtT) %s' % (sel, P))
    # the batch size of CALL {...} IN TRANSACTIONS (implicit transactions; the inner query only reads)
    add('IN TRANSACTIONS OF n ROWS', '/*@auto*/ UNWIND range(1, 10) AS i CALL (i) { RETURN i * 2 AS j } '
        'IN TRANSACTIONS OF {v} ROWS ON ERROR CONTINUE REPORT STATUS AS st RETURN count(DISTINCT st.transactionId) '
        'AS n, sum(j) AS s',
        fixture=())
    if two_servers:
        add('SEARCH LIMIT (vector index)', '/*@b*/ MATCH (n:WbtVec) SEARCH n IN (VECTOR INDEX wbt_vec_n FOR '
            '[1.0, 2.0, 1.0] LIMIT {v}) ' + CNT, fixture=())
    return S


# --- a constant compared with stored integers and floats: scan, index, parameter, exact answer ---
def _stored():
    """(id, Cypher literal, exact value) of every stored number."""
    out, k = [], 0
    vals = [0, 1, -1]
    for w in (24, 31, 32, 53, 63, 64):
        for d in (-1, 0, 1):
            vals += [2 ** w + d, -(2 ** w + d)]
    for x in vals:
        if V.INT64_MIN <= x <= V.INT64_MAX:
            out.append((k, str(x), Fraction(x)))
            k += 1
        f = float(x)
        out.append((k, _flit(f), Fraction(f)))
        k += 1
    out.append((k, '1.5', Fraction(3, 2)))
    return out


def _flit(f):
    r = repr(f)
    return r if ('e' in r or '.' in r) else r + '.0'


OPS = {'<': lambda a, c: a < c, '<=': lambda a, c: a <= c, '=': lambda a, c: a == c,
       '>=': lambda a, c: a >= c, '>': lambda a, c: a > c}


class NarrowExpect:
    """The exact answer: the ids of the stored numbers that satisfy `stored op constant`."""

    def __init__(self, op):
        self.op = op

    def __call__(self, v):
        c = Fraction(v) if re.fullmatch(r'-?\d+', v) else Fraction(float(v))
        ids = [k for k, _, a in _stored() if OPS[self.op](a, c)]
        return Obs('ok', rows=[('[' + ', '.join(str(i) for i in ids) + ']',)])


def narrowing_slots():
    stored = _stored()
    pairs = ', '.join('[%d, %s]' % (k, lit) for k, lit, _ in stored)
    consts = {'INTEGER': [], 'FLOAT': []}
    for x in V.width_neighbours(-2 ** 65, 2 ** 65):
        if V.INT64_MIN <= x <= V.INT64_MAX:
            consts['INTEGER'].append(str(x))
        t = _flit(float(x))
        if t not in consts['FLOAT']:
            consts['FLOAT'].append(t)
    tail = ' WITH %s.k AS k ORDER BY k RETURN collect(k) AS ks'
    out = []
    for kind, fixture, match, var, scan, index in (
            ('node property', ('UNWIND [%s] AS p CREATE (:WbtIdx {k: p[0], x: p[1]})' % pairs,),
             'MATCH (n:WbtIdx)', 'n', 'USING SCAN n:WbtIdx', 'USING INDEX n:WbtIdx(x)'),
            ('relationship property', ('UNWIND [%s] AS p CREATE (:WbtE)-[:WBT_IDX {k: p[0], x: p[1]}]->(:WbtE)' % pairs,),
             'MATCH ()-[r:WBT_IDX]->()', 'r', 'USING SCAN r:WBT_IDX', 'USING INDEX r:WBT_IDX(x)')):
        for typ, pool in consts.items():
            for op in OPS:
                par = '/*@params {"p": {v}}*/ '
                paths = {
                    'scan': ((), '%s %s WHERE %s.x %s {v}' % (match, scan, var, op) + tail % var),
                    'index': ((), '%s %s WHERE %s.x %s {v}' % (match, index, var, op) + tail % var),
                    'scan-parameter': ((), par + '%s %s WHERE %s.x %s $p' % (match, scan, var, op) + tail % var),
                    'index-parameter': ((), par + '%s %s WHERE %s.x %s $p' % (match, index, var, op) + tail % var),
                }
                out.append(Slot('neo4j', 'narrowing', '%s, %s constant, %s' % (kind, typ, op), '', vtype='raw',
                                fixture=fixture, source='context:narrowing',
                                meta={'paths': paths, 'expect': NarrowExpect(op), 'pool': list(pool), 'op': op,
                                      'oracles': ['paths']}))
    return out


class AccProg:
    def __init__(self, agg):
        self.agg = agg

    def __call__(self, v):
        x, k = v.split('|')
        return ['UNWIND range(1, %s) AS i CREATE (:WbtAcc {c: %s})' % (k, x),
                'MATCH (n:WbtAcc) RETURN %s(n.c) AS r' % self.agg]


class AccExpect:
    def __init__(self, agg):
        self.agg = agg

    def __call__(self, v):
        x, k = v.split('|')
        return str(Decimal(x) * int(k)) if self.agg == 'sum' else str(Decimal(x))


def accumulator_slots():
    out = []
    for name, xs in (('INTEGER near 2^63', [2 ** 62, 2 ** 63 - 1]), ('INTEGER near 2^31', [2 ** 30, 2 ** 31 - 1])):
        pool = ['%s|%d' % (x, k) for x in xs for k in (1, 2, 10)]
        for agg in ('sum', 'avg'):
            out.append(Slot('neo4j', 'accumulator', '%s %s' % (agg, name), '', vtype='raw',
                            source='context:accumulator',
                            meta={'program_fn': AccProg(agg), 'pool': pool, 'expect': AccExpect(agg),
                                  'oracles': ['exact']}))
    return out


def context_slots(two_servers=True):
    return clause_slots(two_servers) + narrowing_slots() + accumulator_slots()


# --------------------------------------------------------------- the test suites: harvest ---
def harvest_slots(files, per_key=6, limit=5000):
    """As the package's DuckDB and MonetDB builders do: every integer literal that is a whole argument
    of a call in a query of the suite (the package's sites and Deduper), the block's earlier updates as
    the fixture."""
    dd, out = Deduper(per_key), []
    for source, recs in sorted(files):
        state = []
        for st, err in recs:
            if err == 'reset':
                state = []
                continue
            if err or not suite.ok_text(st):
                continue
            if suite.is_query(st):
                for site in sites(st):
                    if not dd.take(site):
                        continue
                    k = site.value
                    out.append(Slot('neo4j', 'function', site.fn, site.template, fixture=tuple(state[-60:]),
                                    small=(k, k + 1, k + 2), pos=site.argpos, source='harvest:' + source,
                                    meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                    if len(out) >= limit:
                        return out
            if suite.is_update(st):
                state.append(st)
    return out


# ------------------------------------------------------------ the test suites: statements ---
def candidates(files, per_key=6, per_file=3, per_context=400, limit=4000):
    """A copy of the package's stmt.candidates (same order of files, same diversity keys and caps, same
    rule for what a literal is observed through), with three substitutions: its TARGET and
    _ok_text are suite.ok_text, its QUERY is suite.is_query, its SETUP is suite.is_update."""
    files = sorted(files, key=lambda f: hashlib.sha1(f[0].encode()).hexdigest())
    seen, shapes, out = {}, set(), []
    for source, recs in files:
        state = []
        for i, (st, err) in enumerate(recs):
            if err == 'reset':
                state = []
                continue
            if err:
                continue
            ok = suite.ok_text(st)
            if ok:
                obs = i if suite.is_query(st) else None
                if obs is None:
                    for j in range(i + 1, min(i + 4, len(recs))):
                        sj, ej = recs[j]
                        if ej:
                            break
                        if suite.is_query(sj):
                            obs = j if suite.ok_text(sj) else None
                            break
                        if not suite.is_update(sj) or not suite.ok_text(sj):
                            break
                if obs is not None:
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
                        out.append((source, list(state), i, recs, site, obs, verb))
                        if len(out) >= limit:
                            return out
            if ok and suite.is_update(st):
                state.append(st)
    return out


ISO = ST.Iso()          # no prefix: the adapter's transaction is the isolation


def statement_slots(eng, files, workers=16, per_key=6, limit=4000, max_setup=40, log=print):
    """The package's stmt.build without its table of SQL isolations: candidates, then the package's
    validate (base values live, the answer repeats, a failing set-up statement dropped). The state
    of a block is short, so it is replayed whole (the package's `sliced=False` path)."""
    cands = candidates(files, per_key=per_key, limit=limit)
    items = [(n, c, c[1][-max_setup:]) for n, c in enumerate(cands)]
    log('  statement candidates: %d literals in %d statements; validating on %s' %
        (len(items), len({(c[0], c[2]) for _, c, _ in items}), eng.name))

    def one(item):
        n, c, st = item
        try:
            return ST.validate(eng, 'neo4j', c, ISO, st, {}, uid='%d' % n)
        except Exception:
            return None
    with ThreadPoolExecutor(workers) as ex:
        slots = [s for s in ex.map(one, items) if s is not None]
    log('  statement slots (live, stable): %d' % len(slots))
    return slots, len(items)


# ---------------------------------------------------------------------------------- build ---
def build(eng, tck=None, src=None, sources=('catalog', 'context', 'harvest', 'stmt'), workers=16, log=print):
    info = {}
    slots = []
    two = bool(eng.ports.get('b'))
    init(eng)
    if 'catalog' in sources:
        fns = catalog_functions(eng)
        fs = function_slots(eng, fns, workers, info)
        log('neo4j catalog: %d function signatures (%d names); live integer slots: %d at %d names' % (
            len(fns), len({f['name'] for f in fns}), len(fs), len({s.obj for s in fs})))
        os_ = operator_slots(eng, workers)
        log('  operators of the manual: %d operand positions tried, %d live' % (
            sum(len(f) for _, _, f in OPERATORS), len(os_)))
        ps = procedure_slots(eng, info) if two else []
        log('  procedures: %d live integer slots (%s)' % (len(ps), '; '.join(
            '%s: %s' % (s.split('(')[0], why) for s, why in info.get('procedures_with_an_integer', []))))
        info.update(function_signatures=len(fns), function_names=len({f['name'] for f in fns}),
                    function_slots=len(fs), function_names_with_a_slot=len({s.obj for s in fs}),
                    operator_positions=sum(len(f) for _, _, f in OPERATORS), operator_slots=len(os_),
                    procedure_slots=len(ps), setting_slots=0)
        slots += fs + os_ + ps
    if 'context' in sources:
        cs = context_slots(two)
        log('  context slots: %d' % len(cs))
        info['context_slots'] = len(cs)
        slots += cs
    files = None
    if ('harvest' in sources or 'stmt' in sources) and (tck or src):
        files, counts = suite.all_files(tck, src)
        info['suite'] = counts
        log('  test suites: %s' % json.dumps(counts))
    if 'harvest' in sources and files:
        hs = harvest_slots(files)
        log('  harvested slots: %d' % len(hs))
        info['harvest_slots'] = len(hs)
        slots += hs
    if 'stmt' in sources and files:
        ss, ncand = statement_slots(eng, files, workers, log=log)
        info['stmt_candidates'], info['stmt_slots'] = ncand, len(ss)
        slots += ss
    return slots, info
