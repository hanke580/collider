"""Gate search: reduce a finding to the last correct
value and the first wrong one. Bisection assumes determinism, so both
endpoints are re-observed, uncached, before any bisection step."""
import struct


def _deterministic(is_bad, good, bad):
    return (not is_bad(good, True)) and is_bad(bad, True) and \
           (not is_bad(good, True)) and is_bad(bad, True)


def bisect_int(is_bad, good, bad, max_steps=140):
    """is_bad(x, fresh) -> bool. Works for good < bad and good > bad."""
    if not _deterministic(is_bad, good, bad):
        return {'status': 'nondeterministic', 'good': good, 'bad': bad}
    steps = 0
    while abs(bad - good) > 1 and steps < max_steps:
        mid = (good + bad) // 2
        if mid == good or mid == bad:
            break
        if is_bad(mid, False):
            bad = mid
        else:
            good = mid
        steps += 1
    return {'status': 'ok', 'last_good': good, 'first_bad': bad, 'steps': steps}


def _f2k(x):
    return struct.unpack('<q', struct.pack('<d', x))[0]


def _k2f(k):
    return struct.unpack('<d', struct.pack('<q', k))[0]


def bisect_float(is_bad, good, bad, max_steps=80):
    """Bisect over adjacent doubles; endpoints must have the same sign."""
    if (good < 0) != (bad < 0) or good == 0 or bad == 0:
        return {'status': 'skipped', 'reason': 'endpoints straddle zero'}
    if not _deterministic(is_bad, good, bad):
        return {'status': 'nondeterministic', 'good': good, 'bad': bad}
    sign = -1.0 if good < 0 else 1.0
    kg, kb = _f2k(abs(good)), _f2k(abs(bad))
    steps = 0
    while abs(kb - kg) > 1 and steps < max_steps:
        km = (kg + kb) // 2
        if is_bad(sign * _k2f(km), False):
            kb = km
        else:
            kg = km
        steps += 1
    return {'status': 'ok', 'last_good': repr(sign * _k2f(kg)),
            'first_bad': repr(sign * _k2f(kb)), 'steps': steps}
