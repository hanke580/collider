"""Alarms: the findings of one or more records grouped by where they arise.

One alarm (a cluster in the code) is one item to triage: findings that a
developer would likely fix with one change. The key is built from the finding alone, so old records can be
re-clustered and two runs compared:

  function slots (catalog, harvest)  the engine family, the function, the argument
                                     position (one truncation shows at 2^32, 2^53 and
                                     2^63 alike; the widths seen are listed per cluster)
  digits inside a string argument    the engine family, the literal's shape with digit
                                     runs as '#' ('{v}-#-#'): a date parser is one
                                     defect whatever function the string reaches
  constant narrowing                 the engine, the column type without precision,
                                     the paths that disagree
  settings, pragmas                  the engine, the oracle, the gate (every pragma read
                                     through one atoi is one cluster)
  other contexts                     the engine, the surface, the object

The MySQL family (MySQL, MariaDB, TiDB) is clustered as one system: a sibling
finding blames the minority engine, which is wrong when two engines share the
defect, so the triager checks the witness on all three.

  python3 -m collider report RESULT.json [RESULT.json ...] --out TRIAGE.md
"""
import hashlib
import json
import re
from collections import Counter, OrderedDict

FAMILY = {'mysql': 'mysql-family', 'mariadb': 'mysql-family', 'tidb': 'mysql-family'}
WIDTH_CLASS = {7: '8-bit', 8: '8-bit', 15: '16-bit', 16: '16-bit', 31: '32-bit', 32: '32-bit',
               63: '64-bit', 64: '64-bit', 24: '24-bit', 53: '53-bit', 127: 'float32 range',
               128: 'float32 range', 1023: 'float64 range', 1024: 'float64 range'}
CONTEXT_SURFACES = ('narrowing', 'narrowing-column', 'am-neutrality', 'ext-guc-neutrality', 'accumulator',
                    'temporal-cast', 'depth', 'setting-effect', 'decimal-width', 'vtab-selffind',
                    'vtab-storage', 'roundtrip', 'text-roundtrip', 'temporal-route', 'shell-roundtrip')


def printable(s):
    """Engines return raw bytes (WKB geometry, compressed blobs); show them as \\xNN."""
    return ''.join(c if c >= ' ' and c != '\x7f' else '\\x%02x' % ord(c) for c in str(s))


def system_of(f):
    engs = f['engine'].split(',')
    fams = {FAMILY.get(e, e) for e in engs}
    return fams.pop() if len(fams) == 1 else '+'.join(sorted(fams))


def width_class(label):
    m = re.fullmatch(r'2\^(-?\d+)', label or '')
    if not m:
        return label or 'width?'
    k = int(m.group(1))
    return WIDTH_CLASS.get(k, '2^%d' % k)


def finding_width(f):
    if f['oracle'] == 'wrap':
        return width_class('2^%d' % (int(f['detail']['offset']).bit_length() - 1))
    g = f.get('gate') or {}
    if g.get('width'):
        return width_class(g['width'])
    if g.get('status') == 'ok':
        from .oracles import width_boundary
        vt = 'float' if isinstance(g.get('first_bad'), str) else 'int'
        for x in (g.get('first_bad'), g.get('last_good')):
            b = width_boundary(x, vt)
            if b:
                return width_class(b)
    if f['oracle'] == 'readback-bool' and g.get('smallest_bad_power_of_two'):
        return width_class('2^%d' % (int(g['smallest_bad_power_of_two']).bit_length() - 1))
    return 'width?'


def literal_shape(query):
    """The string literal that holds {v}, digit runs as '#'."""
    for m in re.finditer(r"'(?:[^']|'')*'", query or ''):
        if '{v}' in m.group():
            return re.sub(r'\d+', '#', m.group())[:48]
    return '?'


def type_family(obj):
    return re.sub(r'\(\d+(,\d+)?\)', '', obj or '').strip()


def cluster_key(f):
    s = f['slot']
    surf, obj, o = s['surface'], s.get('obj') or '', f['oracle']
    sysname = system_of(f)
    if o in ('harness-error', 'crash'):
        return (f['engine'], o, obj)
    if surf == 'statement':                         # statement slots
        if s.get('kind') == 'str-int':
            return (sysname, 'digits in a string', literal_shape(s.get('query')) if '{v}' in (s.get('query') or '')
                    else literal_shape(' '.join(s.get('setup') or [])))
        if s.get('context') == 'fn':
            return (sysname, obj.upper(), 'arg %s' % s.get('pos'))
        return (sysname, 'statement', s.get('context') or '?', s.get('op') or '?')
    if surf in ('function', 'vtab-function', 'temporal-function'):
        fn = obj.upper()
        if s.get('kind') == 'str-int':
            return (sysname, 'digits in a string', literal_shape(s.get('query')))
        if surf == 'temporal-function':
            return (sysname, 'temporal function range', fn)
        return (sysname, fn, 'arg %s' % s.get('pos'))
    if surf in ('narrowing', 'narrowing-column'):
        odd = f['detail'].get('odd_path')
        return (f['engine'], surf, type_family(obj), ','.join(sorted(odd)) if odd else 'no majority')
    if surf in ('pragma', 'setting'):
        g = f.get('gate') or {}
        at = g.get('smallest_bad_power_of_two') or g.get('first_bad') or finding_width(f)
        return (f['engine'], surf, o, str(at))
    if surf == 'am-neutrality':
        am, rest = obj.split('/', 1) if '/' in obj else (obj, '')
        return (f['engine'], surf, am, rest.split()[0] if rest else '')
    if surf == 'ext-guc-neutrality':
        return (f['engine'], surf, obj.split(' x ')[0])
    if surf in ('cast',):
        return (sysname, surf, obj, finding_width(f))
    if o == 'siblings':
        d = f['detail'].get('defendant')
        return (sysname, surf, obj, ','.join(d) if d else 'split')
    return (f['engine'], surf, type_family(obj) if surf in CONTEXT_SURFACES else obj)


def cluster_id(key):
    return 'C' + hashlib.sha1(json.dumps(list(key)).encode()).hexdigest()[:8]


def summarize(f):
    d, g = f['detail'], f.get('gate') or {}
    o = f['oracle']
    if o == 'wrap':
        w = d['witness'][0]
        s = 'f(%s) = f(%s + 2^%d) = %s' % (w['N'], w['N'], d['offset'].bit_length() - 1, w['f(N)'][:40])
    elif o == 'monotonic':
        s = '%s falls from %s at %s to %s at %s' % (d['measure'], d['last_good'][1], d['last_good'][0],
                                                 d['bad'][1], d['bad'][0])
    elif o == 'readback-bool':
        s = 'set %s, reads %s like 0' % (d['set'], d['reads'])
    elif o == 'readback-collision':
        s = 'set %s, reads %s like setting %s' % (d['set'], d['reads'], d['same_as_setting'])
    elif o == 'paths':
        s = 'at %s: %s' % (d['value'], '; '.join('%s=%s' % (k, v[:28]) for k, v in d['obs'].items()))
    elif o == 'siblings':
        s = 'at %s: %s' % (d['value'], '; '.join('%s=%s' % (k, v[:24]) for k, v in d['obs'].items()))
    elif o == 'exact':
        s = 'at %s: got %s, exact %s' % (d['value'], d['got'][:40], d['want'][:40])
    else:
        s = str(d)[:100]
    if g.get('status') == 'ok':
        s += ' | gate %s / %s' % (g['last_good'], g['first_bad'])
    return printable(s)


def slot_text(f):
    s = f['slot']
    t = s.get('call') or s.get('query') or ''
    if not t or s['surface'] in CONTEXT_SURFACES:
        t = ' '.join(str(x) for x in (s['surface'], s.get('obj'), s.get('op') or '', s.get('out') or '') if x)
    return printable(' '.join(t.split()))


_ORACLE_RANK = {'wrap': 0, 'readback-collision': 1, 'readback-bool': 1, 'exact': 2, 'paths': 3,
                'monotonic': 4, 'siblings': 5}


def clusters(findings):
    """findings: [(record_path, finding_json)] -> OrderedDict cid -> cluster."""
    out = OrderedDict()
    for path, f in findings:
        k = cluster_key(f)
        cid = cluster_id(k)
        c = out.setdefault(cid, {'id': cid, 'key': list(k), 'findings': [], 'engines': Counter(),
                                 'oracles': Counter(), 'sources': Counter(), 'records': Counter(),
                                 'widths': Counter()})
        c['findings'].append(f)
        c['widths'][finding_width(f)] += 1
        c['engines'][f['engine']] += 1
        c['oracles'][f['oracle']] += 1
        c['sources'][f['slot']['source'].split(':')[0]] += 1
        c['records'][path] += 1
    for c in out.values():
        c['rep'] = sorted(c['findings'], key=lambda f: (_ORACLE_RANK.get(f['oracle'], 9),
                                                        (f.get('gate') or {}).get('status') != 'ok',
                                                        f['slot']['source'] != 'catalog'))[0]
    return out


def write_triage(cl, path, title='Collider alarms'):
    L = ['# %s\n' % title,
         '%d findings in %d clusters. One row per cluster; the representative is the most direct '
         'witness (wrap before read-back before exact/paths before monotonic before siblings).\n' % (
             sum(len(c['findings']) for c in cl.values()), len(cl)),
         '| cluster | key | findings | widths | engines | oracles | sources | representative slot | witness |',
         '|---|---|---:|---|---|---|---|---|---|']
    for c in sorted(cl.values(), key=lambda c: (c['key'][0], -len(c['findings']))):
        r = c['rep']
        L.append('| %s | %s | %d | %s | %s | %s | %s | `%s` | %s |' % (
            c['id'], ' / '.join(str(x) for x in c['key']).replace('|', '\\|'), len(c['findings']),
            ', '.join('%s %d' % kv for kv in c['widths'].most_common()),
            ', '.join('%s %d' % kv for kv in c['engines'].most_common()),
            ', '.join('%s %d' % kv for kv in c['oracles'].most_common()),
            ', '.join('%s %d' % kv for kv in c['sources'].most_common()),
            slot_text(r)[:110].replace('|', '\\|').replace('`', "'"),
            summarize(r)[:200].replace('|', '\\|')))
    open(path, 'w').write('\n'.join(L) + '\n')


def main(paths, out):
    fs = []
    for p in paths:
        rec = json.load(open(p))
        fs += [(p, f) for f in rec['findings']]
    cl = clusters(fs)
    write_triage(cl, out)
    js = out.rsplit('.', 1)[0] + '.json'
    json.dump([{'id': c['id'], 'key': c['key'], 'n': len(c['findings']), 'widths': c['widths'],
                'engines': c['engines'],
                'oracles': c['oracles'], 'sources': c['sources'], 'records': c['records'],
                'rep_slot': slot_text(c['rep']), 'rep_witness': summarize(c['rep']),
                'rep': c['rep']} for c in cl.values()], open(js, 'w'), indent=1, default=str)
    return cl
