#!/usr/bin/env python3
"""One line per run record: the engine, its version, the slots, the queries, the findings by checker and the alarms.

  python3 scripts/summary.py RECORD.json [RECORD.json ...]

The checkers are named as in the paper; the records name them as the code does (oracles.py):
wrap = collision, readback-bool and readback-collision = read-back, paths = equivalence, exact = arithmetic,
siblings = the MySQL family's sibling comparison, which the paper counts with equivalence.
"""
import json
import sys
from collections import Counter

NAMES = {'wrap': 'collision', 'monotonic': 'monotonic', 'readback-bool': 'read-back',
         'readback-collision': 'read-back', 'paths': 'equivalence', 'siblings': 'equivalence',
         'exact': 'arithmetic', 'crash': 'crash', 'harness-error': 'harness error'}


def main(paths):
    rows = []
    for p in paths:
        r = json.load(open(p))
        ver = r.get('version')
        unq = lambda v: str(v).strip("'")                      # noqa: E731  (versions read as SQL text)
        ver = ', '.join('%s %s' % (k, unq(v)) for k, v in ver.items()) if isinstance(ver, dict) else unq(ver)
        by = Counter(NAMES.get(f['oracle'], f['oracle']) for f in r['findings'])
        rows.append((r.get('label') or r.get('engine'), str(ver)[:40], r['slots']['total'], r['probes'],
                     len(r['findings']), r['clusters'], round(r.get('discovery_seconds', 0) + r['seconds']),
                     ', '.join('%s %d' % kv for kv in sorted(by.items()))))
    head = ('run', 'version', 'slots', 'queries', 'findings', 'alarms', 'seconds', 'findings by checker')
    w = [max(len(str(x[i])) for x in rows + [head]) for i in range(len(head) - 1)]
    for x in [head] + rows:
        print('  '.join(str(v).ljust(w[i]) if i < 2 else str(v).rjust(w[i]) for i, v in enumerate(x[:-1])) +
              '  ' + str(x[-1]))
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
