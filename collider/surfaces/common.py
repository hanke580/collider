"""Argument-type inference shared by every engine: put {v} in one position,
fill the others from a small filler set, and keep the first filling under
which the answer depends on {v} (the liveness filter)."""
from concurrent.futures import ThreadPoolExecutor
from itertools import islice, product

from ..core import Slot, render


def live(obs):
    return all(o.ok for o in obs) and len({o.key() for o in obs}) >= 2


def infer_int_slots(eng, engine_tag, fname, arities, fillers, wrap_call, small=(1, 2, 3),
                    max_combos=24, first_args=(), surface='function', fixture=(),
                    meta=None, run_kw=None, source='catalog'):
    out = []
    run_kw = run_kw or {}
    for n in arities:
        k = n - len(first_args)
        if k < 1:
            continue
        for pos in range(k):
            for combo in islice(product(fillers, repeat=k - 1), max_combos):
                args = list(combo)
                args.insert(pos, '{v}')
                call = '%s(%s)' % (fname, ', '.join(list(first_args) + args))
                q = wrap_call(call)
                obs = []
                for b in small:
                    prog = [x.replace('{v}', render(b, 'int')) for x in list(fixture) + [q]]
                    obs.append(eng.run(prog, **run_kw))
                    if not obs[-1].ok:
                        break
                if len(obs) == len(small) and live(obs):
                    out.append(Slot(engine_tag, surface, fname, q, fixture=tuple(fixture),
                                    small=tuple(small), pos=pos + len(first_args),
                                    source=source, meta=dict(meta or {}, call=call)))
                    break
    return out


def parallel_map(fn, items, workers=32):
    res = []
    with ThreadPoolExecutor(workers) as ex:
        for r in ex.map(fn, items):
            res.extend(r)
    return res
