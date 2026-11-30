"""Observations, slots, and the per-slot prober."""
import hashlib
import json
import re
from dataclasses import dataclass, field
import decimal
from decimal import Decimal, InvalidOperation

# worker threads start from DefaultContext, not from the main thread's context
for _ctx in (decimal.DefaultContext, decimal.getcontext()):
    _ctx.prec = 400            # 28 digits would round 10^38 - 1 to 1E+38
    _ctx.Emax = decimal.MAX_EMAX
    _ctx.Emin = decimal.MIN_EMIN
    _ctx.traps[decimal.Overflow] = False
    _ctx.traps[decimal.InvalidOperation] = False


@dataclass
class Obs:
    status: str                      # ok | err | setup_err | timeout | crash
    rows: list = field(default_factory=list)
    err: str = ''
    outs: list = field(default_factory=list)
    failed_at: int = -1
    nstmts: int = 0
    types: list = field(default_factory=list)    # per column: num | str | other | '' (unknown)

    @property
    def ok(self):
        return self.status == 'ok'

    def key(self):
        """What two observations are compared by. Errors compare by status
        only: error text embeds the statement, and engines word it differently."""
        if self.status == 'ok':
            return '\n'.join(','.join(r) for r in self.rows)
        return self.status.upper()

    def scalar(self):
        if self.status != 'ok' or not self.rows or not self.rows[0]:
            return None
        return self.rows[0][0]

    def short(self, n=60):
        k = self.key() if self.ok else '%s(%s)' % (self.status.upper(), self.err[:50])
        return k if len(k) <= n else k[:n] + '...'


def unquote(s):
    if s is None or s == 'NULL':
        return None
    if len(s) >= 2 and s[0] == "'" and s[-1] == "'":
        return s[1:-1].replace("''", "'")
    return s


def as_number(s):
    """Linear-time and bounded: a regex here backtracked for minutes on a 16 MB
    digit string while holding the GIL, which froze every worker thread."""
    t = unquote(s)
    if t is None:
        return None
    t = t.strip()
    if not t or len(t) > 400 or t[0] not in '+-.0123456789' or '_' in t:
        return None
    try:
        d = Decimal(t)
    except (InvalidOperation, ValueError):
        return None
    return d if d.is_finite() else None


def same_value(a, b):
    """Engine-neutral equality of two rendered scalars: numbers compare by
    value, the rest exactly. Floats get a tolerance: 1e-6 when either side is
    in exponent form (a display rounding), 2e-15 (a few ULPs) when either has
    a fraction and both have at most 17 significant digits (the last digit of
    a libm result, or of a shortest round-trip print). A float32 narrowing
    (1e-7 relative) and a wide DECIMAL's low digits still differ."""
    if a == b:
        return True
    na, nb = as_number(a), as_number(b)
    if na is not None and nb is not None:
        if na == nb:
            return True
        ta, tb = unquote(a), unquote(b)
        m = max(abs(na), abs(nb))
        if 'e' in (ta + tb).lower():
            return m != 0 and abs(na - nb) / m < Decimal('1e-6')
        if '.' in ta + tb and _sig_digits(ta) <= 17 and _sig_digits(tb) <= 17:
            return m != 0 and abs(na - nb) / m <= Decimal('2e-15')
        return False
    return unquote(a) == unquote(b)


def _sig_digits(t):
    """Significant digits of a rendered number: at most 17 for a double, so a
    38-digit DECIMAL never gets the float tolerance."""
    d = t.lower().split('e')[0].lstrip('+-').replace('.', '').lstrip('0')
    return len(d)


def same_obs(a, b):
    if a.status != 'ok' or b.status != 'ok':
        return a.status == b.status
    if len(a.rows) != len(b.rows):
        return False
    for ra, rb in zip(a.rows, b.rows):
        if len(ra) != len(rb) or not all(same_value(x, y) for x, y in zip(ra, rb)):
            return False
    return True


def render(v, how):
    if how == 'int':
        return str(int(v))
    if how == 'float':
        r = repr(float(v))
        return r if ('e' in r or '.' in r or 'n' in r) else r + '.0'
    return str(v)          # 'raw': the context renders the value itself


@dataclass
class Slot:
    engine: str                       # engine family the slot was built for
    surface: str                      # function | pragma | setting | vtab-function | ...
    obj: str                          # function / pragma / setting / type / context
    query: str                        # observed statement; {v} is the value, {t} a table
    setup: tuple = ()                 # per-value statements (may use {v})
    fixture: tuple = ()               # value-independent statements, run once
    small: tuple = (1, 2, 3)          # base values: liveness and wrap
    vtype: str = 'int'                # int | float | raw
    pos: int = -1                     # argument position, for function slots
    source: str = 'catalog'           # catalog | harvest:<file> | context:<name>
    meta: dict = field(default_factory=dict)

    @property
    def sid(self):
        h = hashlib.sha1(json.dumps([self.engine, self.surface, self.obj, self.pos,
                                     self.query, list(self.setup), list(self.fixture)],
                                    default=str).encode()).hexdigest()[:10]
        return '%s:%s:%s:%s' % (self.surface, self.obj, self.pos, h)

    def describe(self):
        d = {'sid': self.sid, 'surface': self.surface, 'obj': self.obj, 'pos': self.pos,
             'source': self.source, 'query': self.query, 'setup': list(self.setup),
             'fixture': list(self.fixture)[:12]}
        for k in ('op', 'out', 'context', 'call', 'kind', 'argtype'):
            if k in self.meta:
                d[k] = self.meta[k]
        if 'paths' in self.meta and not self.query:
            d['paths'] = {n: list(p[0])[-3:] + [p[1]] for n, p in self.meta['paths'].items()}
        return d


class Prober:
    """Runs one slot on one engine, caching every observation."""

    def __init__(self, eng, slot, uid='0'):
        self.e, self.s, self.uid = eng, slot, uid
        self.cache = {}
        self.nprobes = 0
        self._fixture_done = False
        self.tables = ['w%s_%s' % (uid, n) for n in ('t', 't2', 't3')]

    def _sub(self, text, v, how):
        if v is not None:
            text = text.replace('{v}', render(v, how))
        for i, name in enumerate(('{t}', '{t2}', '{t3}')):
            text = text.replace(name, self.tables[i])
        return text

    def program(self, v, path=None):
        s = self.s
        if 'program_fn' in s.meta and path is None:
            return [self._sub(x, None, 'raw') for x in s.meta['program_fn'](v)]
        setup, query = s.setup, s.query
        if path is not None:
            setup, query = s.meta['paths'][path]
        how = s.meta.get('render', s.vtype if s.vtype in ('int', 'float') else 'raw')
        return [self._sub(x, v, how) for x in list(setup) + [query]]

    def _fixture(self):
        return [self._sub(x, None, 'raw') for x in self.s.fixture]

    def obs(self, v, path=None, nocache=False):
        k = (repr(v), path)
        if k in self.cache and not nocache:
            return self.cache[k]
        if getattr(self, 'ntimeouts', 0) >= 3:
            o = Obs('timeout', err='slot abandoned after 3 timeouts')
            self.cache[k] = o
            return o
        self.nprobes += 1
        prog = self.program(v, path)
        fam = self.e.family
        if fam == 'mysql':
            if self.s.fixture and not self._fixture_done:
                fx = self.e.run(self._fixture(), fresh=self.s.meta.get('fresh', False))
                self._fixture_done = True
                self._fixture_obs = fx
            if self.s.fixture and not self._fixture_obs.ok:
                o = self._fixture_obs
                o = Obs('setup_err', err='fixture: ' + o.err)
            else:
                o = self.e.run(prog, fresh=self.s.meta.get('fresh', False))
        elif fam == 'sqlite':
            o = self.e.run(prog, file_db=self.s.meta.get('file_db', False),
                           fixture=self._fixture())
        else:
            o = self.e.run(prog, fixture=self._fixture())
        if o.status == 'timeout':
            self.ntimeouts = getattr(self, 'ntimeouts', 0) + 1
        self.cache[k] = o
        return o

    def close(self):
        if self.e.family == 'mysql':
            for st in self.s.meta.get('cleanup', ()):
                self.e.run([self._sub(st, None, 'raw')])
            if self.s.fixture or 'program_fn' in self.s.meta or 'CREATE' in ' '.join(self.s.setup):
                self.e.run(['DROP TABLE IF EXISTS ' + ', '.join(reversed(self.tables))])
        elif self.s.meta.get('cleanup'):          # statement slots on ClickHouse
            for st in self.s.meta['cleanup']:
                self.e.run([self._sub(st, None, 'raw')])


@dataclass
class Finding:
    oracle: str
    engine: str
    slot: Slot
    detail: dict
    gate: dict = None
    suppressed: str = ''           # why a guard dropped it ('' = reported)

    def to_json(self):
        d = {'oracle': self.oracle, 'engine': self.engine, 'slot': self.slot.describe(),
             'detail': self.detail, 'gate': self.gate}
        if self.suppressed:
            d['suppressed'] = self.suppressed
        return d
