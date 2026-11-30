"""Run slots through the checkers, in parallel, and write one JSON record."""
import json
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed

from . import oracles as O
from . import values as V
from .core import Finding, Prober


def _wrap(p, unsigned64):
    return O.wrap_general(p, unsigned64)


def _explicit(slot, found):
    """Collision and monotonic findings on a slot whose statement itself
    converts the value to a fixed-width type are kept, suppressed."""
    why = O.explicit_narrowing(slot)
    if why:
        for f in found:
            if f.oracle in ('wrap', 'monotonic') and not f.suppressed:
                f.suppressed = why
    return found


def _crashes(p):
    out = []
    for (v, path), o in list(p.cache.items()):
        if o.status == 'crash':
            out.append(Finding('crash', p.e.name, p.s, {'value': v, 'path': path, 'err': o.err}))
            break
    return out


def run_slot(eng, slot, uid):
    p = Prober(eng, slot, uid)
    found = []
    try:
        ors = slot.meta.get('oracles') or ['wrap', 'monotonic']
        if 'readback' in ors:
            found += O.readback(p)
        if 'wrap' in ors:
            found += _wrap(p, getattr(eng, 'UNSIGNED64', eng.family == 'mysql'))
        if 'monotonic' in ors:
            found += O.monotonic(p)
        if 'paths' in ors:
            found += O.paths(p)
        if 'exact' in ors:
            found += O.exact(p)
        if 'exact_int' in ors:
            found += O.exact_int(p)
        found += _crashes(p)
        _explicit(slot, found)
    except Exception as ex:                       # a harness fault is recorded, never hidden
        found.append(Finding('harness-error', eng.name, slot, {'error': repr(ex)[:300]}))
    finally:
        try:
            p.close()
        except Exception:
            pass
    return found, p.nprobes


def run_slot_multi(engs, slot, uid):
    """Per-engine checkers on every engine, then the sibling differential,
    sharing one observation cache per engine."""
    probers = {e.name: Prober(e, slot, uid) for e in engs}
    found, n = [], 0
    try:
        ors = slot.meta.get('oracles') or ['wrap', 'monotonic', 'siblings']
        for e in engs:
            p = probers[e.name]
            try:
                if 'readback' in ors:
                    found += O.readback(p)
                if 'wrap' in ors:
                    found += _wrap(p, True)
                if 'monotonic' in ors:
                    found += O.monotonic(p)
                if 'paths' in ors:
                    found += O.paths(p)
                if 'exact' in ors:
                    found += O.exact(p)
                if 'exact_int' in ors:
                    found += O.exact_int(p)
                found += _crashes(p)
            except Exception as ex:
                found.append(Finding('harness-error', e.name, slot, {'error': repr(ex)[:300]}))
        if 'wrap' in ors:
            O.wrap_sibling_rescue(probers, found)
            O.wrap_unanimous(probers, found)
        _explicit(slot, found)
        if 'siblings' in ors:
            try:
                if slot.vtype == 'int':
                    lo, hi = V.INT64_MIN, V.UINT64_MAX
                    pool = sorted(set(V.width_neighbours(lo, hi)) |
                                  (set(V.pow2_ladder(lo, hi, 4, 26)) if slot.meta.get('size_like') else set()))
                    pool = [x for x in pool if x not in slot.small]
                    if slot.meta.get('kind') == 'str-int':
                        pool = [x for x in pool if x >= 0]       # digits inside a string are non-negative
                    small = list(slot.small)
                elif slot.vtype == 'float':
                    pool, small = V.FLOAT_POOL, [1.0, 1.5, 2.0]
                else:
                    pool, small = slot.meta.get('pool', []), slot.meta.get('sibling_small', [])
                for path in slot.meta.get('sibling_paths', [None]):
                    found += O.siblings(probers, small, pool, path)
            except Exception as ex:
                found.append(Finding('harness-error', 'siblings', slot, {'error': repr(ex)[:300]}))
    finally:
        for p in probers.values():
            n += p.nprobes
            try:
                p.close()
            except Exception:
                pass
    return found, n


def run(engs, slots, workers=32, log=print, every=500):
    multi = isinstance(engs, (list, tuple))
    findings, probes, done = [], 0, 0
    t0 = time.time()
    with ThreadPoolExecutor(workers) as ex:
        if multi:
            futs = [ex.submit(run_slot_multi, engs, s, str(i)) for i, s in enumerate(slots)]
        else:
            futs = [ex.submit(run_slot, engs, s, str(i)) for i, s in enumerate(slots)]
        for f in as_completed(futs):
            fs, n = f.result()
            findings += fs
            probes += n
            done += 1
            if done % every == 0:
                log('  %d/%d slots, %d probes, %d findings, %.0fs' %
                    (done, len(slots), probes, len(findings), time.time() - t0))
    return findings, probes, time.time() - t0


def write(path, meta, slots, findings, probes, secs):
    rec = dict(meta)
    rec['slots'] = {'total': len(slots),
                    'by_surface': Counter(s.surface for s in slots),
                    'by_source': Counter(s.source.split(':')[0] for s in slots)}
    rec['probes'] = probes
    rec['seconds'] = round(secs, 1)
    from .report import cluster_id, cluster_key
    rec['findings'] = [f.to_json() for f in findings if not f.suppressed]
    for f in rec['findings']:
        f['cluster'] = cluster_id(cluster_key(f))
    rec['clusters'] = len({f['cluster'] for f in rec['findings']})
    sup = [f for f in findings if f.suppressed]
    rec['suppressed_by_reason'] = Counter(f.suppressed.split(':')[0] for f in sup)
    rec['suppressed'] = [f.to_json() for f in sup]
    with open(path, 'w') as fh:
        json.dump(rec, fh, indent=1, default=str)
    return rec
