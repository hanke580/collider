"""The checkers (the paper's "Checking Answers") and the guards ("Guarding Against False Positives").

Each checker compares an answer with something known without the correct answer.
In the records, a finding names its checker by the name used here:

  wrap       the collision checker: f(N) = f(N + 2^w) for three live bases N is
             impossible for an f that keeps all the bits, for every width
             w = 8, 16, 32, 64, and for negative N as well, where N + 2^w is the
             unsigned w-bit pattern of N: two inputs that differ by 2^w must not
             behave identically
  monotonic  a measure that is monotone over small and medium-sized N (a number,
             a length, a date or time) does not turn back at a binary width
  readback   (readback-bool, readback-collision) a setting may keep a request,
             clamp it or reject it, but two different requests must not read back
             the same; a non-zero value must not turn a boolean setting off
  paths      the equivalence checker: evaluation routes that must agree (index vs
             scan, literal vs column, prepared vs inline, widened vs narrow,
             two-step vs direct conversion, a round trip, an exact reference)
  exact      the arithmetic checker: the answer equals the exact result, NULL or
             an error
  siblings   MySQL, MariaDB and TiDB on the same statement, counted only when
             they agree on every small value, so dialect differences drop out

The guards of the collision checker are periodicity (N + 2^(w-2) must not
collide too), saturation (_saturated) and explicit conversion
(explicit_narrowing). The other checkers' filters are part of their definitions:
  - a monotonic or sibling finding on an integer or float slot counts only if
    its gate sits at a binary width (2^k for k >= 7, or a float power of two
    or FLT_MAX); LEFT(N, 3) failing at N = 1000 or a FLOAT printed to six
    digits failing at 10^6 is not a width effect. Such findings are kept in
    the record as suppressed, with the reason
  - a value is measured as a number only if its type is numeric, and by its
    length only if its type is text or binary (where the engine reports the
    type): '102' from LEFT(1023, 3) is text, a dynamic-column blob is not a
    count, a cube's printed length depends on float formatting
  - monotonicity must also hold on a mid ladder (17 .. 200) before the widths
    are probed: ieee754 helpers and YYMM periods are not monotone there
  - siblings require the slot to be live on the small values, compare only the
    value itself when it is present (its LENGTH and MD5 columns derive from
    it), and walk each sign separately so the gate has an anchor of that sign
  - a setting's effect is compared across engines only on the battery columns
    the engines agree on at their default settings
  - a gate must separate good from bad: six values sampled between the last
    good probe and the gate must all be good (COMPRESS's length wobbles with
    the digits, and bisection lands next to a pool value by construction)
  - a value every path rejects (an error on each route) is a rejection, not a
    wrong answer, and is not compared with the exact reference
"""
import math
import re
from decimal import Decimal

from . import values as V
from .core import Finding, as_number, same_obs, same_value, unquote
from .gate import bisect_float, bisect_int

SMALL_LADDER = [0, 1, 2, 3, 4, 5, 6, 8, 10, 16]
MID_LADDER = [17, 24, 31, 32, 33, 48, 63, 64, 65, 100, 127, 128, 129, 200]
FLOAT_SMALL = [0.0, 0.5, 1.0, 1.5, 2.0, 10.0, 100.0]


def width_boundary(x, vtype):
    """The binary width a gate value sits at ('2^32', 'FLT_MAX'), or None.
    Integers: within max(4, 2^(k-20)) of 2^k, k >= 7 (CONV's base window ends
    at 2^32 - 36 + ..., not exactly at 2^32). Floats: within 2^-20 relative of
    a power of two, or of FLT_MAX."""
    if vtype == 'int':
        try:
            a = abs(int(x))
        except (TypeError, ValueError):
            return None
        for k in range(7, 65):
            if abs(a - 2 ** k) <= max(4, 2 ** k >> 20):
                return '2^%d' % k
        return None
    try:
        a = abs(float(x))
    except (TypeError, ValueError):
        return None
    if a == 0 or a != a or a == float('inf'):
        return None
    if abs(a - V.FLT_MAX) <= V.FLT_MAX * 1e-6:
        return 'FLT_MAX'
    _, e = math.frexp(a)
    for k in (e - 1, e):
        p2 = math.ldexp(1.0, k)
        if abs(a - p2) <= p2 * 2.0 ** -20:
            return '2^%d' % k
    return None


def gate_verdict(gate, vtype):
    """'' if the gate is a width effect, else the reason to suppress."""
    if vtype not in ('int', 'float'):
        return ''
    g = gate or {}
    if g.get('status') != 'ok':
        return 'gate %s' % (g.get('status') or 'missing')
    for x in (g.get('first_bad'), g.get('last_good')):
        b = width_boundary(x, vtype)
        if b:
            g['width'] = b
            return ''
    return 'gate not at a binary width: last good %s, first bad %s' % (g.get('last_good'), g.get('first_bad'))


def gate_consistent(bad, gate, anchor, vtype, n=6):
    """A width effect separates good from bad at the gate: values between the
    last good probe and the gate must all still be good. An erratic measure (a
    compressed length, a last-digit float difference) also fails at scattered
    values below the gate, and the bisection only found one transition of it."""
    import random
    from .gate import _f2k, _k2f
    g = gate.get('last_good')
    if anchor is None or g is None:
        return True
    if vtype == 'int':
        lo, hi = sorted((int(anchor), int(g)))
        if hi - lo < 2:
            return True
        rng = random.Random(lo * 31 + hi)
        xs = [rng.randint(lo + 1, hi - 1) for _ in range(n)]
    else:
        a, b = float(anchor), float(g)
        if (a < 0) != (b < 0) or a == 0 or b == 0:
            return True
        sign = -1.0 if a < 0 else 1.0
        lo, hi = sorted((_f2k(abs(a)), _f2k(abs(b))))
        if hi - lo < 2:
            return True
        rng = random.Random(lo * 31 + hi)
        xs = [sign * _k2f(rng.randint(lo + 1, hi - 1)) for _ in range(n)]
    return not any(bad(x, False) for x in xs)


def value_kind(o, s):
    """num | str | other | None: the type of the probed expression's value,
    from the slot's type column (SQLite typeof, PostgreSQL pg_typeof) or from
    the result metadata (MySQL protocol). None when unknown."""
    if s is None or not o.ok or not o.rows or not o.rows[0]:
        return None
    kc = s.meta.get('kind_col')
    if kc is not None:
        if len(o.rows[0]) <= kc:
            return None
        t = unquote(o.rows[0][kc]) or ''
        if not t:
            return None
        from .engines import kind_of_typename
        return kind_of_typename(s.engine, t)
    if o.types:
        return o.types[0] or None
    return None


def int_range(eng):
    if getattr(eng, 'UNSIGNED64', eng.family == 'mysql'):
        return V.INT64_MIN, V.UINT64_MAX
    return V.INT64_MIN, V.INT64_MAX


def int_pool(eng, slot):
    lo, hi = int_range(eng)
    pool = set(V.width_neighbours(lo, hi))
    if slot.meta.get('size_like'):
        pool |= set(V.pow2_ladder(lo, hi, 4, 26))
    return sorted(pool)


_DIGEST = __import__('re').compile(r'^<(\d+) (?:bytes|chars) sha1:[0-9a-f]+>$')


def measure(o, col, kind, s=None):
    if not o.ok or not o.rows or len(o.rows[0]) <= col:
        return None
    vk = value_kind(o, s)
    if col > 0 and kind == 'num' and s is not None and s.meta.get('kind_col') is None:
        vk = (o.types[col] or None) if o.types and len(o.types) > col else None    # that column's own type
    x = o.rows[0][col]
    if kind == 'num':
        if vk in ('str', 'other'):
            return None                          # text that reads as a number is not a quantity
        return as_number(x)
    if kind == 'len':
        if vk in ('num', 'other'):
            return None                          # a printed number's length is not a size
        t = unquote(x)
        if t is None:
            return None
        dg = _DIGEST.match(t)
        if dg:                                   # a value too large to keep was hashed
            return Decimal(dg.group(1))
        if col > 0:
            # a length column: meaningful only for text, never for a number
            if vk is None and as_number(o.rows[0][0]) is not None:
                return None
            return as_number(x)
        if vk is None and as_number(x) is not None:
            return None
        return Decimal(len(t))
    if kind == 'rows':
        return Decimal(len(o.rows))
    if kind == 'time':
        if vk == 'num':
            return None                          # a number is measured as a number
        return temporal_seconds(x)
    return None


def _sign(x):
    return (x > 0) - (x < 0)


def _classes(obs):
    reps = []
    for o in obs:
        if not any(same_obs(o, r) for r in reps):
            reps.append(o)
    return len(reps)


def _live(obs):
    return all(o.ok for o in obs) and _classes(obs) >= 2


# ---------------------------------------------------------------- wrap ------
def _echo_canon(o, v):
    sv = str(v)
    c = o.rows[0][0] if o.ok and o.rows and o.rows[0] else None
    if c is None or c == 'NULL' or unquote(c) == sv:
        return None
    return c.replace(sv, '<V>')


# ------------------------------------------- collision (wrap), every width ------
def _canon_rows(o, s):
    """A statement slot whose query has no ORDER BY is compared as a multiset of
    rows: an engine may return the same rows in another order."""
    if s.meta.get('unordered') and o.ok and len(o.rows) > 1:
        from .core import Obs
        return Obs('ok', rows=sorted(o.rows), types=o.types)
    return o


def _same(a, b, s):
    return same_obs(_canon_rows(a, s), _canon_rows(b, s))


def _live_s(obs, s):
    return all(o.ok for o in obs) and _classes([_canon_rows(o, s) for o in obs]) >= 2


def _negative_bases(small):
    if len(small) >= 3 and all(b < 0 for b in small[:3]):
        return list(small[:3])           # a harvested negative literal: its own neighbours
    neg = [-b for b in small if b > 0][:3]
    return neg if len(neg) == 3 else [-1, -2, -3]


def _stable(p):
    """Statement slots replay a test's setup per probe: a query whose answer
    changes between two runs of the same value (an unordered LIMIT, a timestamp)
    cannot take part in an equality law."""
    if not hasattr(p, '_stable'):
        b = p.s.small[0]
        p._stable = _same(p.obs(b), p.obs(b, nocache=True), p.s)
    return p._stable


def _saturated(p, w, s):
    """(saturated?, the answer there, the three probes). The slot answers alike at
    2^(w-3), 2^(w-2) and 2^(w-1) - 1: large values that are not 2^w apart and whose
    decimal spellings start differently (2..., 4..., 9... for w = 64), so a function
    that compares the integer as text (STRCMP) cannot pass by its first digit."""
    xs = (2 ** (w - 3), 2 ** (w - 2), 2 ** (w - 1) - 1)
    os_ = [p.obs(x) for x in xs]
    ok = os_[-1].status in ('ok', 'err') and all(_same(o, os_[-1], s) for o in os_[:-1])
    return ok, os_[-1], list(zip(xs, os_))


def wrap_general(p, unsigned64):
    """The collision checker at every width and sign (values.wrap_grid): f(N) =
    f(N + 2^w) for three live N, for w = 8, 16, 32 and 64, with N >= 0 (the value
    was cut to w bits) and N < 0 (N + 2^w is the unsigned w-bit pattern of N, read
    back as N). At most one finding per sign, at the narrowest width that collides.

    The main cases, N >= 0 at 2^32 (and at 2^64 on engines with an unsigned 64-bit
    type), are what the checker is built for; there the saturation guard would
    also set aside real bugs, so it does not apply. Every other case adds that
    guard: the slot answers alike at 2^(w-3), 2^(w-2) and 2^(w-1) - 1, large
    values that are not 2^w apart, and N + 2^w does not answer like them. A
    length, count, scale, position or interval saturates (the whole string, NULL,
    an error) and passes. A function that is meant to work on the low bits
    (toUInt8, x % 256, HEX(-1) = HEX(2^64 - 1), a bit mask) answers differently
    at every large value, fails the guard, and is not reported."""
    s = p.s
    if s.vtype != 'int' or len(s.small) < 3:
        return []
    if s.surface == 'statement' and not _stable(p):
        return []
    kind = s.meta.get('kind', 'int')
    bases_of = {'pos': list(s.small)[:3], 'neg': _negative_bases(s.small)}
    out, done = [], set()
    for sign, w in V.wrap_grid(unsigned64, kind, s.surface):
        if sign in done:
            continue
        bases = bases_of[sign]
        main_case = sign == 'pos' and w in (32, 64)
        if sign == 'pos' and min(bases) < 0:
            continue
        # the other cases need N well inside the width: |N| < 2^(w-2), so that
        # N + 2^w lies above the saturation values (for N < 0 it is then the
        # unsigned pattern of N, not another negative number)
        if not main_case and max(abs(b) for b in bases) >= 2 ** (w - 2):
            continue
        f = _wrap_case(p, bases, sign, w, main_case=main_case)
        if f is not None:
            out.append(f)
            if not f.suppressed:
                done.add(sign)
    return out


def wrap_unanimous(probers, found):
    """In a family run, a collision of any case but the main ones (N >= 0 at 2^32
    or 2^64) that every engine shows, with the same answers, is set aside: MySQL and
    MariaDB share code, but TiDB reimplements the dialect, so three identical
    answers are its documented semantics (CAST(2^64 - 1 AS SIGNED) = -1, CONV and
    FORMAT of a negative), not one engine's narrowing. Kept in the record as
    suppressed."""
    names = list(probers)
    if len(names) < 2:
        return
    by_case = {}
    for f in found:
        d = f.detail if f.oracle == 'wrap' else None
        if d is None or f.suppressed or 'width' not in d:
            continue
        if d['sign'] == 'pos' and d['width'] in (32, 64):
            continue                           # the main cases are not set aside
        # by sign alone: an engine that narrows to 32 bits collides at 2^32 and
        # stops there, while another collides at 2^64 with the same answers
        by_case.setdefault(d['sign'], []).append(f)
    for case, fs in by_case.items():
        if {f.engine for f in fs} != set(names):
            continue
        answers = {tuple(w['f(N+off)'] for w in f.detail['witness']) for f in fs}
        if len(answers) == 1:
            for f in fs:
                f.suppressed = 'unanimous: every engine collides alike (the dialect semantics)'


def wrap_sibling_rescue(probers, found):
    """A collision the saturation guard set aside (the slot does not saturate:
    a stored value, a bit pattern) is reported after all when a sibling engine
    answers the same at the three base values, so the two implement the same
    thing there, and does not collide: then the collision is one engine's
    narrowing, not the shared design. HEX(-1) = HEX(2^64 - 1) holds on MySQL,
    MariaDB and TiDB alike and stays suppressed; TiDB storing -1 into a BIGINT
    UNSIGNED column as 2^64 - 1, where MySQL stores 0, is reported."""
    for f in found:
        if f.oracle != 'wrap' or not f.suppressed.startswith('saturation'):
            continue
        px = probers.get(f.engine)
        if px is None:
            continue
        s = px.s
        bases = [x['N'] for x in f.detail['witness']]
        off = f.detail['offset']
        for name, py in probers.items():
            if name == f.engine:
                continue
            ys = [py.obs(b) for b in bases]
            if not all(y.ok for y in ys) or not all(_same(y, px.obs(b), s) for y, b in zip(ys, bases)):
                continue
            yw = [py.obs(b + off) for b in bases]
            if all(_same(a, b, s) for a, b in zip(yw, ys)):
                continue                       # the sibling collides too: shared behaviour
            f.suppressed = ''
            f.detail['sibling_check'] = {'agrees_at_N': name, 'no_collision_on': name,
                                         name + ' f(N+off)': [y.short() for y in yw]}
            break


def _wrap_case(p, bases, sign, w, main_case):
    s = p.s
    off = 2 ** w
    B = [p.obs(b) for b in bases]
    flat = False
    if not _live_s(B, s):
        # N < 0 only: every negative N may answer alike (REPEAT of a negative count
        # is ''). Then the negatives must answer unlike the large values, which agree
        # among themselves, so that N + 2^w has to side with one of the two behaviours
        if sign != 'neg' or main_case or not all(o.ok for o in B):
            return None
        sat_ok, o_large, _ = _saturated(p, w, s)
        if not sat_ok or any(_same(o, o_large, s) for o in B):
            return None
        flat = True
    W1 = [p.obs(b + off) for b in bases]
    mode = None
    if all(_same(x, o, s) for x, o in zip(W1, B)):
        mode = 'exact'
    else:
        cb = [_echo_canon(o, b) for o, b in zip(B, bases)]
        cw = [_echo_canon(o, b + off) for o, b in zip(W1, bases)]
        if None not in cb and len(set(cb)) == len(cb) and cb == cw:
            mode = 'echo-normalised'
    if not mode:
        return None
    # a function whose period divides 2^(w-2) agrees with itself at N + 2^w
    # legitimately; a narrowing to w bits does not agree at N + 2^(w-2)
    quarter = off // 4
    Q = [p.obs(b + quarter) for b in bases]
    if all(_same(q, o, s) for q, o in zip(Q, B)):
        return None
    sat, unsaturated = None, ''
    if not main_case:
        sat_ok, o_large, probes = _saturated(p, w, s)
        plateau = all(_same(x, o_large, s) for x in W1)
        # set aside only when every N + 2^w answers like the saturated plateau; a base below the plateau that comes
        # back at N + 2^w (an integer as a boolean: f(0) = f(256) = 0, every other value 5) is no saturation
        if not sat_ok or plateau:
            # kept, suppressed: a sibling engine may still show it is one engine's narrowing
            unsaturated = 'saturation: ' + ', '.join('f(%d) = %s' % (x, o.short(24)) for x, o in probes)
        else:
            sat = {'at': [x for x, _ in probes], 'answer': o_large.short()}
    f = Finding('wrap', p.e.name, s, {
        'offset': off, 'width': w, 'sign': sign, 'mode': mode,
        'saturation': sat, 'flat_negatives': flat,
        'witness': [{'N': b, 'f(N)': o.short(), 'N+off': b + off, 'f(N+off)': x.short()}
                    for b, o, x in zip(bases, B, W1)]})
    if unsaturated:
        f.suppressed = unsaturated
        return f
    # gate: the first value that stops answering like a large value below the
    # width's sign bit (2^31 - 1 for the main cases, 2^(w-1) - 1 otherwise)
    lo, hi = int_range(p.e)
    if main_case:
        ref_v = 2**31 - 1 if bases[-1] < 2**31 - 1 else bases[-1]
    else:
        ref_v = 2 ** (w - 1) - 1
    target = bases[-1] + off
    in_range = target <= hi or s.meta.get('kind') == 'str-int'
    ref = p.obs(ref_v)
    if ref.status in ('ok', 'err') and ref_v < target and in_range:
        def bad(x, fresh, ref=ref):
            o = p.obs(x, nocache=fresh) if fresh else p.obs(x)
            return not _same(o, ref, s)
        if bad(target, False):
            f.gate = bisect_int(bad, ref_v, target)
    return f


# ----------------------------------------------------------- monotonic ------
def _measures(s):
    if s.meta.get('measures'):
        return s.meta['measures']
    # a number, a length, or a date, time or timestamp; a statement's answer is read in its other columns too
    # (SELECT * after an INSERT that omits a DEFAULT column: the default is in the second column)
    extra = [('num%d' % c, c, 'num') for c in range(1, 6)] if s.surface == 'statement' else []
    return [('num', 0, 'num'), ('len', 0, 'len'), ('time', 0, 'time')] + extra


_TEMPORAL = re.compile(r"^(-?\d{4,})-(\d\d)-(\d\d)(?:[ T](\d\d):(\d\d):(\d\d)(\.\d+)?)?(?:\s*(?:Z|[+-]\d\d(?::?\d\d)?|UTC))?$")
_TIME_OF_DAY = re.compile(r"^(-?\d+):(\d\d):(\d\d)(\.\d+)?$")
TEMPORAL_ENDS = ('9999-12-31', '0001-01-01', '0000-01-01', '2038-01-19', '1901-12-13', '2106-02-07',
                 '2262-04-11', '1677-09-21', '1970-01-01', '1900-01-01')


def temporal_seconds(text):
    """A date, timestamp or time of day as a number of seconds (dates from 0000-03-01 on, proleptic
    Gregorian), or None if the text is not one."""
    t = (unquote(str(text)) if text is not None else None) or ''
    t = t.strip()
    m = _TEMPORAL.match(t)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if not (1 <= mo <= 12 and 1 <= d <= 31):
            return None
        a = (14 - mo) // 12
        yy, mm = y + 4800 - a, mo + 12 * a - 3
        jdn = d + (153 * mm + 2) // 5 + 365 * yy + yy // 4 - yy // 100 + yy // 400 - 32045
        secs = Decimal(jdn) * 86400
        if m.group(4):
            secs += int(m.group(4)) * 3600 + int(m.group(5)) * 60 + int(m.group(6))
            if m.group(7):
                secs += Decimal(m.group(7))
        return secs
    m = _TIME_OF_DAY.match(t)
    if m:
        h = int(m.group(1))
        sign = -1 if t.startswith('-') else 1
        secs = Decimal(abs(h) * 3600 + int(m.group(2)) * 60 + int(m.group(3)))
        if m.group(4):
            secs += Decimal(m.group(4))
        return sign * secs
    return None


def temporal_range_end(text):
    """The range end of a common temporal representation that the answer sits at, or None."""
    t = (unquote(str(text)) if text is not None else None) or ''
    for e in TEMPORAL_ENDS:
        if t.strip().startswith(e):
            return e
    return None


def _integral(m):
    return m is not None and m == m.to_integral_value()


def _ladder_direction(ms):
    d = [_sign(b[1] - a[1]) for a, b in zip(ms, ms[1:])]
    if all(x >= 0 for x in d) and d.count(1) >= 2:
        return 1
    if all(x <= 0 for x in d) and d.count(-1) >= 2:
        return -1
    return 0


def monotonic(p, pool=None):
    s = p.s
    if s.vtype not in ('int', 'float'):
        return []
    str_int = s.meta.get('kind') == 'str-int'
    out = []
    if s.vtype == 'int':
        lo, hi = int_range(p.e)
        pool = pool or int_pool(p.e, s)
        top = max(MID_LADDER)
        sides = [(sorted(set(SMALL_LADDER) | {b for b in s.small if 0 <= b <= 64}),
                  sorted(MID_LADDER), sorted(x for x in pool if x > top)),
                 (sorted({-x for x in SMALL_LADDER} | {b for b in s.small if -64 <= b <= 0}, reverse=True),
                  [-x for x in sorted(MID_LADDER)], sorted((x for x in pool if x < -top), reverse=True))]
    else:
        pool = pool or V.FLOAT_POOL
        sides = [(FLOAT_SMALL, [], sorted(x for x in pool if x > 100.0)),
                 ([-x for x in FLOAT_SMALL], [], sorted((x for x in pool if x < -100.0), reverse=True))]
    if str_int:
        sides = sides[:1]                      # digits in a string: the value grows upward only
    for side, (small, mid, large) in enumerate(sides):
        reported = False
        for (mname, col, kind) in _measures(s):
            ms = [(v, measure(p.obs(v), col, kind, s)) for v in small]
            ms = [(v, m) for v, m in ms if m is not None]
            if s.vtype == 'int' and not all(_integral(m) for _, m in ms):
                continue                       # sin(), atan(): not a size, count or readback
            if len(ms) < 4:
                continue
            direction = _ladder_direction(ms)
            if not direction:
                continue
            if mid:
                # the mid ladder: a measure that is not monotone below 2^8 is
                # not a size (ieee754 helpers, YYMM periods, seconds of HHMMSS)
                mm = [(v, measure(p.obs(v), col, kind, s)) for v in mid]
                mm = [(v, m) for v, m in mm if m is not None]
                if s.vtype == 'int' and not all(_integral(m) for _, m in mm):
                    continue
                if _ladder_direction(ms + mm) != direction:
                    continue
                ms = ms + mm
            last_v, last_m = ms[-1]
            for v in large:
                m = measure(p.obs(v), col, kind, s)
                if m is None:
                    continue
                if direction * (m - last_m) < 0:
                    f = Finding('monotonic', p.e.name, s, {
                        'measure': mname, 'direction': direction, 'side': 'neg' if side else 'pos',
                        'small_ladder': [[str(a), str(b)] for a, b in ms],
                        'last_good': [str(last_v), str(last_m), p.obs(last_v).short()],
                        'bad': [str(v), str(m), p.obs(v).short()]})

                    def bad(x, fresh, last_m=last_m, col=col, kind=kind, direction=direction):
                        o = p.obs(x, nocache=fresh) if fresh else p.obs(x)
                        mm = measure(o, col, kind, s)
                        return mm is not None and direction * (mm - last_m) < 0
                    f.gate = (bisect_int(bad, last_v, v) if s.vtype == 'int'
                              else bisect_float(bad, last_v, v))
                    f.suppressed = gate_verdict(f.gate, s.vtype)
                    if f.suppressed.startswith('gate not at a binary width') and kind == 'time':
                        # a temporal answer turns back at the end of its representation's range
                        # (9999-12-31, 2038-01-19 for 32-bit seconds, 2262-04-11 for 64-bit nanoseconds)
                        end = temporal_range_end(p.obs(f.gate['last_good']).scalar()) or \
                            temporal_range_end(p.obs(f.gate['first_bad']).scalar())
                        if end:
                            f.gate['width'] = 'temporal range end ' + end
                            f.suppressed = ''
                    if not f.suppressed and not gate_consistent(bad, f.gate, last_v, s.vtype):
                        f.suppressed = 'erratic: values between the last good probe and the gate also fail'
                    out.append(f)
                    reported = reported or not f.suppressed
                    break
                last_v, last_m = v, m
            if reported:
                break
        if reported:
            return out
    return out


# ------------------------------------------------------------ readback ------
def readback_values(eng):
    lo, hi = int_range(eng)
    vals = [0, 1, 2, 3, 100, 101, 102, 2**31 - 1, 2**31, 2**31 + 1, 2**32 - 1, 2**32,
            2**32 + 100, 2**33, 2**53 + 1, 2**63 - 1, 2**63, 2**64 - 1, -1, -100,
            -2**31, -2**31 - 1, -2**63]
    return [v for v in vals if lo <= v <= hi]


def readback(p):
    s = p.s
    vals = readback_values(p.e)
    rb = {}
    for v in vals:
        o = p.obs(v)
        rb[v] = unquote(o.scalar()) if o.ok and o.rows else None
    seen = {r for r in rb.values() if r is not None}
    if len(seen) < 2:
        return []
    out = []
    norm = lambda r: None if r is None else r.strip().lower()   # noqa: E731
    boolean = (norm(rb.get(0)) in ('0', 'off', 'false') and
               all(norm(rb.get(k)) in ('1', 'on', 'true') for k in (1, 2, 3)))
    bigs = [v for v in vals if v >= 2**31 - 1 or v <= -2**31]
    if boolean:
        for b in bigs:
            if b > 0 and rb.get(b) is not None and norm(rb[b]) == norm(rb[0]):
                f = Finding('readback-bool', p.e.name, s, {
                    'set': b, 'reads': rb[b], 'zero_reads': rb[0], 'one_reads': rb[1]})

                def bad(x, fresh, zero=norm(rb[0])):
                    o = p.obs(x, nocache=fresh) if fresh else p.obs(x)
                    return o.ok and norm(unquote(o.scalar())) == zero
                f.gate = bisect_int(bad, 3, b)
                for k in range(2, 64):
                    if 2**k <= b and bad(2**k, False):
                        f.gate['smallest_bad_power_of_two'] = 2**k
                        break
                return [f]
        return []
    kept_small = [v for v in vals if 0 <= v < 2**31 - 1 and rb.get(v) == str(v)]
    clamp = str(max(kept_small)) if kept_small else None
    for b in bigs:
        r = rb.get(b)
        if b < 0 or r is None or r == str(b) or r == clamp:
            continue
        hit = [k for k in kept_small if r == str(k)]
        if hit:
            f = Finding('readback-collision', p.e.name, s, {
                'set': b, 'reads': r, 'same_as_setting': hit[0],
                'table': {str(k): v for k, v in rb.items()}})
            if b > 0:
                good = max([v for v in vals if 0 <= v < b and rb.get(v) == str(v)] or [hit[0]])

                def bad(x, fresh):
                    o = p.obs(x, nocache=fresh) if fresh else p.obs(x)
                    r2 = unquote(o.scalar()) if o.ok else None
                    return r2 is not None and r2 != str(x)
                f.gate = bisect_int(bad, good, b)
            out.append(f)
            break
    return out


# --------------------------------------------------------------- paths ------
def paths(p, max_reports=3):
    s = p.s
    names = list(s.meta['paths'])
    expect = s.meta.get('expect')
    pool = s.meta.get('pool') or []
    out = []
    if len(names) > 2 and s.small:
        # a route that rejects the slot's own small value where another answers is not a route of this slot
        # (a query that PREPARE does not accept)
        o0 = {n: p.obs(s.small[0], n) for n in names}
        if any(o.ok for o in o0.values()):
            names = [n for n in names if o0[n].ok]
    elif len(names) == 2 and s.small and expect is None:
        o0 = {n: p.obs(s.small[0], n) for n in names}
        if sum(1 for o in o0.values() if o.ok) == 1:
            return []
    for v in pool:
        obs = {n: p.obs(v, n) for n in names}
        if any(o.status in ('timeout', 'setup_err') for o in obs.values()):
            continue
        if not any(o.ok for o in obs.values()):
            continue                     # every route rejects the value: a rejection, not a wrong answer
        if s.meta.get('null_or_error_ok'):
            # a documented overflow contract: NULL or an error is a legal answer
            obs = {n: o for n, o in obs.items() if o.ok and o.scalar() not in (None, 'NULL')}
            if not obs:
                continue
        if expect is not None:
            e = expect(v)
            if e is not None:
                from .core import Obs
                obs['reference'] = e if isinstance(e, Obs) else Obs('ok', rows=[tuple(e)])
        groups = []
        for n, o in obs.items():
            for g in groups:
                if same_obs(obs[g[0]], o):
                    g.append(n)
                    break
            else:
                groups.append([n])
        if len(groups) > 1:
            groups.sort(key=len, reverse=True)
            minority = [n for g in groups[1:] for n in g] if len(groups[0]) > 1 else None
            out.append(Finding('paths', p.e.name, s, {
                'value': v if isinstance(v, (int, float, str)) else repr(v),
                'groups': groups, 'odd_path': minority,
                'obs': {n: o.short(80) for n, o in obs.items()}}))
            if len(out) >= max_reports:
                break
    return out


# ------------------------------------------------------------ siblings ------
def _sib_canon(o, s, keep=None):
    """What engines are compared by. For a wrapped function call (value,
    LENGTH, MD5) only the value when it is present: the other two derive from
    its text, so a last-digit float difference would count three times. For a
    setting-effect battery only the columns the engines agree on at their
    defaults."""
    from .core import Obs
    if not o.ok or not o.rows:
        return o
    if s.meta.get('unordered') and len(o.rows) > 1:
        # a statement's query without ORDER BY: engines may return its rows in any order
        o = Obs('ok', rows=sorted(o.rows, key=lambda r: tuple(str(x) for x in r)), types=list(o.types or []))
    if keep is not None:
        return Obs('ok', rows=[tuple(r[i] for i in keep if i < len(r)) for r in o.rows])
    if s.meta.get('derived_cols') and o.rows[0] and o.rows[0][0] != 'NULL':
        return Obs('ok', rows=[(o.rows[0][0],)])
    return o


TYPE_LIMITS = {2**w - 1 for w in (8, 16, 32, 64)} | {2**(w - 1) - 1 for w in (8, 16, 32, 64)} | \
    {-2**(w - 1) for w in (8, 16, 32, 64)}


def _answer_limit(os, defendant, others):
    """A type limit that every engine of the defendant group answers in some cell and no other engine does."""
    def cells(o):
        out = set()
        for r in (o.rows if o.ok else []):
            for x in r:
                try:
                    d = Decimal(unquote(str(x)))
                except Exception:
                    continue
                # a cell of 2^64 or more cannot be one of TYPE_LIMITS; int() of a Decimal such as
                # 5765646E6573646179 (a hex string read as 5.77e6573646185) does not end
                if d == d.to_integral_value() and abs(d) < 2 ** 64:
                    out.add(int(d))
        return out
    common = None
    for n in defendant:
        c = cells(os[n]) & TYPE_LIMITS
        common = c if common is None else common & c
    if not common:
        return None
    for g in others:
        for n in g:
            common -= cells(os[n])
    return max(common, key=abs) if common else None


def _sib_sides(pool, small, vtype):
    """Each sign separately, nearest to zero first, so a gate is bisected
    against an agreeing value of the same sign."""
    if vtype not in ('int', 'float'):
        return [(list(pool), small[-1] if small else None)]
    pos = sorted(x for x in pool if x > 0)
    neg = sorted((x for x in pool if x <= 0), reverse=True)
    sp = [b for b in small if b > 0]
    sn = [b for b in small if b <= 0]
    return [(pos, max(sp) if sp else None), (neg, min(sn) if sn else None)]


def siblings(probers, small, pool, path=None, max_reports=4):
    """probers: {engine_name: Prober}. One finding per divergence region: a new
    region starts when the grouping of engines changes."""
    names = list(probers)
    if len(names) < 2:
        return []
    s = probers[names[0]].s
    vtype = s.vtype
    keep = None
    if 'baseline' in (s.meta.get('paths') or {}):
        base = [probers[n].obs(None, 'baseline') for n in names]
        if not all(o.ok and o.rows for o in base):
            return []
        width = min(len(o.rows[0]) for o in base)
        keep = [i for i in range(width) if all(same_value(base[0].rows[0][i], o.rows[0][i]) for o in base[1:])]
        if not keep:
            return []
    canon = lambda o: _sib_canon(o, s, keep)       # noqa: E731
    obs_small = {n: [] for n in names}
    for v in small:
        os = [probers[n].obs(v, path) for n in names]
        if any(o.status in ('timeout', 'setup_err') for o in os):
            return []
        if not all(same_obs(canon(os[0]), canon(o)) for o in os[1:]):
            return []                                    # dialect difference
        for n, o in zip(names, os):
            obs_small[n].append(o)
    if vtype in ('int', 'float') and small:
        # the slot must be live: every engine answers, and the answer depends on {v}
        if not all(o.ok for n in names for o in obs_small[n]):
            return []
        if not any(_classes([canon(o) for o in obs_small[n]]) >= 2 for n in names):
            return []
    out = []
    for side_pool, anchor in _sib_sides(pool, small, vtype):
        last_agree, last_sig = anchor, None
        for v in side_pool:
            os = {n: probers[n].obs(v, path) for n in names}
            if any(o.status in ('timeout', 'setup_err', 'crash') for o in os.values()):
                continue
            groups = []
            for n in names:
                for g in groups:
                    if same_obs(canon(os[g[0]]), canon(os[n])):
                        g.append(n)
                        break
                else:
                    groups.append([n])
            if len(groups) == 1:
                last_agree, last_sig = v, None
                continue
            groups.sort(key=len, reverse=True)
            sig = tuple(tuple(g) for g in groups)
            if sig == last_sig:
                continue
            last_sig = sig
            defendant = groups[-1] if len(groups) == 2 and len(groups[0]) > len(groups[1]) else None
            f = Finding('siblings', ','.join(names), s, {
                'value': v, 'groups': groups, 'defendant': defendant,
                'obs': {n: os[n].short(80) for n in names}, 'last_agree': last_agree})

            def bad(x, fresh):
                o2 = [probers[n].obs(x, path, nocache=fresh) if fresh else probers[n].obs(x, path)
                      for n in names]
                return not all(same_obs(canon(o2[0]), canon(o)) for o in o2[1:])
            if last_agree is None:
                f.gate = {'status': 'no agreeing value of this sign'}
            elif isinstance(v, int) and isinstance(last_agree, int) and not isinstance(v, bool):
                f.gate = bisect_int(bad, last_agree, v)
            elif isinstance(v, float) and isinstance(last_agree, float):
                f.gate = bisect_float(bad, last_agree, v)
            f.suppressed = gate_verdict(f.gate, vtype)
            if not f.suppressed and vtype in ('int', 'float') and \
                    not gate_consistent(bad, f.gate, last_agree, vtype):
                f.suppressed = 'erratic: values between the last agreeing probe and the gate also differ'
            lim = None
            if f.suppressed.startswith('gate'):
                for g in ([defendant] if defendant else groups):
                    lim = _answer_limit(os, g, [h for h in groups if h != g])
                    if lim is not None:
                        break
                if lim is not None:
                    # the width is in the answer: the defendant answers a type limit that the others do
                    # not (TiDB stores 4294967295 for a negative into INT UNSIGNED, MySQL 0), wherever the
                    # literal's own gate lies (a generated column c1 - 100 goes negative at c1 = 99)
                    f.gate = dict(f.gate or {}, width='answer at the type limit %d' % lim)
                    f.suppressed = ''
            out.append(f)
            if sum(1 for x in out if not x.suppressed) >= max_reports:
                return out
    return out


# ------------------------------------------------------ explicit conversion ------
_NARROW_T = (r'(?:Nullable\(|LowCardinality\(|Array\()*\s*(?:U?Int(?:8|16|32|64)|U?INT[124]|TINYINT|SMALLINT|'
             r'MEDIUMINT|INTEGER|INT|UTINYINT|USMALLINT|UINTEGER|BYTE|SHORT|SIGNED|UNSIGNED)\b')
_NARROW_FN = re.compile(r'^(?:to(?:U)?Int(?:8|16|32|64)(?:OrZero|OrNull|OrDefault)?|reinterpret\w*)$', re.I)
_NARROW_TXT = [re.compile(p, re.I | re.S) for p in (
    r'\b(?:TRY_)?CAST\s*\([^()]*\{v\}[^()]*\bAS\s+' + _NARROW_T,
    r'\{v\}\s*(?:\)\s*)?::\s*' + _NARROW_T,
    r'\bCONVERT\s*\(\s*\{v\}\s*,\s*' + _NARROW_T,
    r'\bto(?:U)?Int(?:8|16|32|64)(?:OrZero|OrNull|OrDefault)?\s*\(\s*\{v\}',
    r'\breinterpret\w*\s*\(\s*\{v\}')]


def explicit_narrowing(s):
    """'' or why the slot's own statement asks for the narrowing: the probed value
    is converted to a fixed-width integer type by the query itself (CAST(N AS Int8),
    N::INT4, toUInt32(N), reinterpretAsInt16(N), CAST(N AS SIGNED)). A collision or
    a sign flip there is the documented semantics of that conversion, not a defect
    of the engine."""
    if s.surface == 'function' and s.pos == 0 and _NARROW_FN.match(s.obj or ''):
        return 'explicit narrowing: %s() converts the value to a fixed-width type' % s.obj
    texts = [s.query or ''] + list(s.setup or ()) + [s.meta.get('call') or '']
    for t in texts:
        if '{v}' in t and any(r.search(t) for r in _NARROW_TXT):
            return 'explicit narrowing: the statement converts the value to a fixed-width integer type'
    return ''


# --------------------------------------------------------------- exact ------
def exact(p, max_reports=3):
    """The answer must equal an exact Python reference, or be NULL / an error
    (the documented overflow contract). A plausible wrong number is the bug."""
    s = p.s
    out = []
    for v in s.meta.get('pool', []):
        o = p.obs(v)
        want = s.meta['expect'](v)
        if want is None or not o.ok or not o.rows:
            continue
        got = o.rows[0][0]
        if got == 'NULL' or same_value(got, want):
            continue
        if s.meta.get('float_compare') and _close_float(got, want):
            continue
        if s.meta.get('float_compare') == 'f32' and _f32_rendering(got, want):
            continue
        out.append(Finding('exact', p.e.name, s, {'value': v if isinstance(v, (int, str)) else repr(v),
                                                   'got': got, 'want': want}))
        if len(out) >= max_reports:
            break
    return out


def _close_float(got, want, rel=1e-12):
    """A float reference compared as floats: an engine may print 2^53 as 9007199254740991.9999 (20
    digits, past same_value's 17-digit float rule); a narrowing to float32 is 1e-7 off, far above rel."""
    try:
        g, w = float(unquote(str(got))), float(want)
    except (TypeError, ValueError):
        return False
    if g == w:
        return True
    return abs(g - w) <= rel * max(abs(g), abs(w))


def _f32_rendering(got, want):
    """A single-precision value printed with fewer digits (Materialize prints the REAL -4294967296 as
    -4294967300): the answer is the reference rounded to as many significant digits as it shows, at most 9. A cast
    that kept double precision prints a digit that the rounding does not give (16777217 for 2^24 + 1)."""
    try:
        g = Decimal(unquote(str(got))).normalize()
        w = Decimal(repr(float(want)))
    except Exception:
        return False
    n = len(g.as_tuple().digits)
    if not 0 < n <= 9 or w == 0:
        return False
    from decimal import Context, ROUND_HALF_EVEN
    return Context(prec=n, rounding=ROUND_HALF_EVEN).plus(w) == g


def exact_int(p, max_reports=3):
    """Integer arithmetic must give the exact integer, NULL or an error. Compared exactly: the float
    tolerance of same_value (2e-15 relative) would take 9007199254740992.0 for 9007199254740993, the answer of an
    operation that converted its integer operands to a double."""
    s = p.s
    out = []
    for v in s.meta.get('pool', []):
        o = p.obs(v)
        want = s.meta['expect'](v)
        if want is None or not o.ok or not o.rows:
            continue
        got = unquote(o.rows[0][0])
        if got is None or got == 'NULL':
            continue
        try:
            g = Decimal(got)
        except Exception:
            continue
        if g == Decimal(want):
            continue
        out.append(Finding('exact', p.e.name, s, {'value': v, 'got': got, 'want': str(want), 'law': 'exact integer'}))
        if len(out) >= max_reports:
            break
    return out
