#!/usr/bin/env python3
"""Which of the paper's new narrowing bugs do the alarms of a run point to?

  python3 scripts/known_bugs.py RECORD.json [RECORD.json ...] [--engine sqlite] [--sources catalog,context]

The records are those that `python3 -m collider ENGINE ... --out RECORD.json` writes. Their findings are grouped
into alarms as `python3 -m collider report` groups them, and each alarm is looked up in known_bugs.json (the alarms
of the paper's runs that point to one of its bugs). The output lists, per engine, the paper's bugs that the run
flags, and the ones it does not flag with the slot sources the paper's run flagged them from, so a run with fewer
sources (as the minimal run) shows which bugs it could not reach. The exit status is 0.
"""
import argparse
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
from collider.report import cluster_id, cluster_key   # noqa: E402

ENGINE_ROW = {'sqlite': 'SQLite', 'postgres': 'PostgreSQL', 'mysql': 'MySQL', 'mariadb': 'MariaDB', 'tidb': 'TiDB',
              'clickhouse': 'ClickHouse', 'cockroach': 'CockroachDB', 'databend': 'Databend', 'monetdb': 'MonetDB',
              'doris': 'Doris', 'tdengine': 'TDengine', 'cratedb': 'CrateDB', 'neo4j': 'Neo4j',
              'elasticsearch': 'Elasticsearch', 'mongodb': 'MongoDB', 'leveldb': 'LevelDB'}
CHECKER = {'wrap': 'collision', 'monotonic': 'monotonic', 'readback-bool': 'read-back',
           'readback-collision': 'read-back', 'paths': 'equivalence', 'siblings': 'equivalence',
           'exact': 'arithmetic', 'crash': 'crash'}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('records', nargs='+')
    a = ap.parse_args()
    table = json.load(open(os.path.join(HERE, 'known_bugs.json')))
    alarms, bugs = table['alarms'], table['bugs']
    flagged = {}                 # bug -> {alarm ids}, checkers
    engines, sources = set(), {}
    for path in a.records:
        rec = json.load(open(path))
        srcs = rec.get('sources') or []
        for f in rec['findings']:
            cid = f.get('cluster') or cluster_id(cluster_key(f))
            for e in f['engine'].split(','):
                engines.add(e)
                sources.setdefault(e, set()).update(srcs)
            for b in (alarms.get(cid) or {}).get('bugs', []):
                if b['engine'] not in f['engine'].split(','):
                    continue
                x = flagged.setdefault(b['bug'], {'alarms': set(), 'checkers': set()})
                x['alarms'].add(cid)
                x['checkers'].add(CHECKER.get(f['oracle'], f['oracle']))
        for e in ([rec.get('engine')] if isinstance(rec.get('version'), str) else list((rec.get('version') or {}))):
            if e:
                engines.add(e)
                sources.setdefault(e, set()).update(srcs)
    total = 0
    for e in sorted(engines):
        row = ENGINE_ROW.get(e)
        if row is None:
            continue
        mine = sorted(b for b, v in bugs.items() if v['row'] == row)
        hit = [b for b in mine if b in flagged]
        total += len(hit)
        print('%s: %d of the paper\'s %d bugs on %s flagged (sources run: %s)' % (
            row, len(hit), len(mine), row, ','.join(sorted(sources.get(e, ()))) or '?'))
        for b in hit:
            v = bugs[b]
            al = sorted(flagged[b]['alarms'])
            print('  flagged      %-9s %-44s by %-34s alarm %s%s' % (
                b, v['what'][:44], ', '.join(sorted(flagged[b]['checkers'])), ', '.join(al[:3]),
                ' (+%d more)' % (len(al) - 3) if len(al) > 3 else ''))
        for b in mine:
            if b in flagged:
                continue
            v = bugs[b]
            reach = set(v['sources']) & sources.get(e, set())
            print('  not flagged  %-9s %-44s the paper flagged it from: %s%s' % (
                b, v['what'][:44], ', '.join(v['sources']), '' if reach else '  (none of them was used in this run)'))
    if engines & {'mysql', 'mariadb', 'tidb'}:
        print('Note: the paper\'s runs of MySQL, MariaDB and TiDB read the test suites of both MySQL and MariaDB, and '
              'compared the three engines with each other; a run with one suite or one engine reaches fewer of their '
              'bugs.')
    print('total: %d of the paper\'s bugs flagged' % total)
    return 0


if __name__ == '__main__':
    sys.exit(main())
