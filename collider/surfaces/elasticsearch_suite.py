"""The ES|QL specification tests as statements, and their data sets as indices.

The suite is `x-pack/plugin/esql/qa/testFixtures/src/main` of the Elasticsearch repository at the
release tag: the `.csv-spec` files (a test name, a query, the expected table) and the data sets they
query (`resources/data/*.csv`, loaded into indices by the repository's `CsvTestsDataLoader.java`).

  tests(dir)       reads every `.csv-spec` file by the rules of the repository's own SpecReader and
                   CsvSpecReader: a name line, directives, the query up to a line that ends with `;`,
                   the expected table up to a line that starts with `;`.
  sql_view(q)      the query in the lexical form the package's readers understand. They were
                   written for SQL, where a string is '...' and "..." is an identifier; in ES|QL a
                   string is "..." and comments are // and /* */. The view strips comments and writes
                   each string "..." as '...', character for character, so that the package's rule "every
                   run of digits in a string literal" sees ES|QL's strings. `esql_view` maps a
                   template of the package's readers back. A string that holds a single quote stays
                   double-quoted in the view (for the package's readers: an identifier, not a slot).
  load(eng)        creates the indices, enrich policies, views and the alias that the repository's
                   loader creates, from its own table of data sets (parsed from the Java source) and
                   its own CSV rules. A data set that this node cannot hold (an inference endpoint, a
                   mapping the release does not know) is skipped and listed.
"""
import json
import os
import re

SRC = os.environ.get('COLLIDER_ELASTICSEARCH_SRC', '')     # the Elasticsearch source tree (its ES|QL test fixtures)
MAIN = SRC + '/x-pack/plugin/esql/qa/testFixtures/src/main'
RES = MAIN + '/resources'
LOADER = MAIN + '/java/org/elasticsearch/xpack/esql/CsvTestsDataLoader.java'

DIRECTIVES = ('required_capability:', 'required_capability_coordinator:', 'missing_capability_coordinator:',
              'missing_capability_data_node:', 'dataset:', 'pragma:', 'request_stored:', 'request_time_filter:',
              'documents_found:', 'skip_flattened_rewrite:', 'skip_columnar:')
RESULT_DIRECTIVES = ('warning:', 'warningregex:', 'ignoreorder:')


# ------------------------------------------------------------------------- the spec files ---
def tests(resdir=RES):
    """[(file, [test, ...])] in file order; a test is a dict with name, query, directives, warnings."""
    out = []
    for name in sorted(os.listdir(resdir)):
        if not name.endswith('.csv-spec'):
            continue
        with open(os.path.join(resdir, name), encoding='utf-8', errors='replace') as fh:
            lines = fh.read().split('\n')
        ts, cur, phase = [], None, None
        for raw in lines:
            line = raw.strip()
            if not line or line.startswith('//') or line.startswith('#'):
                continue
            if cur is None:
                cur = {'file': name, 'name': line.split('#', 1)[0].strip(), 'query': [], 'directives': [],
                       'warnings': []}
                phase = 'query'
                continue
            low = line.lower()
            if low.startswith(DIRECTIVES):
                cur['directives'].append(line)
                continue
            if phase == 'query':
                if line.endswith('\\;'):
                    cur['query'].append(line[:-2] + ';')
                elif line.endswith(';'):
                    cur['query'].append(line[:-1].strip())
                    phase = 'result'
                else:
                    cur['query'].append(line)
                continue
            if low.startswith(RESULT_DIRECTIVES):
                cur['warnings'].append(line)
                continue
            if line.startswith(';'):
                cur['query'] = '\n'.join(cur['query']).strip()
                ts.append(cur)
                cur = None
        out.append((name, ts))
    return out


# ------------------------------------------------------------- lexical view for the readers ---
def _lex(q):
    """Pieces of an ES|QL query: (kind, text), kind in code | str | str3 | bq | comment."""
    out, i, n, start = [], 0, len(q), 0

    def flush(j):
        if j > start:
            out.append(('code', q[start:j]))
    while i < n:
        c = q[i]
        if c == '"':
            flush(i)
            if q.startswith('"""', i):
                j = q.find('"""', i + 3)
                if j < 0:
                    out.append(('code', q[i:]))
                    return out
                j += 3
                k = 0
                while j < n and q[j] == '"' and k < 2:
                    j += 1
                    k += 1
                out.append(('str3', q[i:j]))
            else:
                j = i + 1
                while j < n and q[j] != '"':
                    if q[j] == '\\':
                        j += 1
                    if j < n and q[j] in '\r\n':
                        break
                    j += 1
                if j >= n or q[j] != '"':
                    out.append(('code', q[i:]))
                    return out
                j += 1
                out.append(('str', q[i:j]))
            i = start = j
        elif c == '`':
            flush(i)
            j = i + 1
            while j < n:
                if q[j] == '`':
                    if q.startswith('``', j):
                        j += 2
                        continue
                    break
                j += 1
            j = min(j + 1, n)
            out.append(('bq', q[i:j]))
            i = start = j
        elif q.startswith('//', i):
            flush(i)
            j = q.find('\n', i)
            j = n if j < 0 else j
            out.append(('comment', q[i:j]))
            i = start = j
        elif q.startswith('/*', i):
            flush(i)
            depth, j = 1, i + 2
            while j < n and depth:
                if q.startswith('/*', j):
                    depth += 1
                    j += 2
                elif q.startswith('*/', j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            out.append(('comment', q[i:j]))
            i = start = j
        else:
            i += 1
    flush(n)
    return out


def sql_view(q):
    """The query for the package's readers: comments as a blank, each string "..." written '...'.
    A single quote of the query itself (inside a string that then stays double-quoted) is written
    as the control character 0x01, so that every single quote of the view is a delimiter."""
    parts = []
    for kind, text in _lex(q):
        if kind == 'comment':
            parts.append(' ')
        elif kind == 'str' and "'" not in text:
            parts.append("'" + text[1:-1] + "'")
        else:
            parts.append(text.replace("'", '\x01'))
    return ''.join(parts)


def esql_view(template):
    """A template of the package's readers, back in ES|QL."""
    return template.replace("'", '"').replace('\x01', "'")


# ----------------------------------------------------------------------------- data sets ---
def _split_top(text):
    """Top-level comma-separated items of a Java argument list."""
    out, depth, cur, instr = [], 0, [], False
    i = 0
    while i < len(text):
        c = text[i]
        if instr:
            cur.append(c)
            if c == '\\':
                cur.append(text[i + 1])
                i += 1
            elif c == '"':
                instr = False
        elif c == '"':
            instr = True
            cur.append(c)
        elif c in '([{':
            depth += 1
            cur.append(c)
        elif c in ')]}':
            depth -= 1
            cur.append(c)
        elif c == ',' and depth == 0:
            out.append(''.join(cur).strip())
            cur = []
        else:
            cur.append(c)
        i += 1
    if ''.join(cur).strip():
        out.append(''.join(cur).strip())
    return out


def _strings(text):
    return [json.loads(s) for s in re.findall(r'"(?:[^"\\]|\\.)*"', text)]


def _calls(expr):
    """`new TestDataset(a, b).withX(c).withY(d)` -> [('new', 'a, b'), ('withX', 'c'), ('withY', 'd')]"""
    out, i = [], 0
    m = re.match(r'\s*new\s+TestDataset\s*\(', expr)
    if not m:
        return None
    name, i = 'new', m.end()
    while True:
        depth, j, instr = 1, i, False
        while j < len(expr) and depth:
            c = expr[j]
            if instr:
                if c == '\\':
                    j += 1
                elif c == '"':
                    instr = False
            elif c == '"':
                instr = True
            elif c == '(':
                depth += 1
            elif c == ')':
                depth -= 1
            j += 1
        out.append((name, expr[i:j - 1]))
        m = re.match(r'\s*\.\s*(\w+)\s*\(', expr[j:])
        if not m:
            return out
        name, i = m.group(1), j + m.end()


def datasets(loader=LOADER):
    """The repository's table of data sets: [dict(index, mapping, data, settings, subfields, types, dynamic,
    skip)] in its order."""
    src = open(loader, encoding='utf-8').read()
    a = src.index('CSV_DATASET = Stream.of(') + len('CSV_DATASET = Stream.of(')
    b = src.index(').collect(toMap(TestDataset::indexName', a)
    out = []
    for item in _split_top(src[a:b]):
        calls = _calls(item)
        if not calls:
            out.append({'index': item[:60], 'skip': 'not understood'})
            continue
        args = _strings(calls[0][1])
        d = {'index': args[0], 'mapping': 'mapping-%s.json' % args[0], 'data': '%s.csv' % args[0], 'settings': None,
             'subfields': True, 'types': {}, 'dynamic': None, 'skip': ''}
        if len(args) >= 3:
            d['mapping'], d['data'] = args[1], args[2]
        if len(args) >= 4:
            d['settings'] = args[3]
        for name, arg in calls[1:]:
            s = _strings(arg)
            if name == 'withIndex':
                d['index'] = s[0]
            elif name == 'withData':
                d['data'] = s[0]
            elif name == 'withSetting':
                d['settings'] = s[0]
            elif name == 'noData':
                d['data'] = None
            elif name == 'noSubfields':
                d['subfields'] = False
            elif name == 'withDynamic':
                d['dynamic'] = s[0]
            elif name == 'withTypeMapping':
                if arg.strip().startswith('removeFields'):
                    d['types'].update({k: None for k in s})
                else:
                    d['types'].update(dict(zip(s[0::2], s[1::2])))
            elif name == 'withInferenceEndpoints':
                d['skip'] = 'needs inference endpoints (%s)' % ', '.join(s)
            elif name in ('withRequiredCapabilities', 'withDynamicTypeMapping'):
                pass          # a capability the node lacks shows as a failed load; the other only serves unit tests
            else:
                d['skip'] = 'modifier %s not ported' % name
        out.append(d)
    return out


def _table(src, name, cls):
    a = src.index(name + ' = Stream.of(')
    b = src.index('.collect(', a)
    return [_strings(x) for x in re.findall(r'new %s\((.*?)\)(?=\s*[,)])' % cls, src[a:b], re.S)]


def csv_split(line):
    """The repository's multiValuesAwareCsvToStringArray: commas split, [a,b] kept as one entry."""
    out, mv, prev = [], None, 0
    pos = 0
    while True:
        comma = line.find(',', pos)
        if comma == -1 and pos > len(line):
            break
        if comma > 0 and line[comma - 1] == '\\':
            pos = comma + 1
            continue
        last = comma == -1
        entry = line[prev:len(line) if last else comma].strip()
        if entry.startswith('['):
            if entry.endswith(']'):
                out.append(entry[1:-1] if len(entry) > 2 else '')
            else:
                mv = [entry[1:]]
        elif entry.endswith(']') and mv is not None:
            mv.append(entry[:-1])
            out.append(','.join(mv))
            mv = None
        elif mv is not None:
            mv.append(entry)
        else:
            out.append(entry)
        pos = 1 + (len(line) if last else comma)
        prev = pos
    return out


_NUM = re.compile(r'-?\d+(\.\d+)?\Z')
_RANGE = re.compile(r'([0-9\-.Z:]+)\.\.([0-9\-.Z:]+)\Z')
_SPLIT = re.compile(r'(?<!\\),')


def _to_json(typ, value):
    if typ in ('date_range', 'double_range', 'integer_range'):
        m = _RANGE.match(value)
        if not m:
            raise ValueError('range ' + value)
        return '{"gte": "%s", "lt": "%s"}' % (m.group(1), m.group(2))
    if typ in ('text', 'keyword'):
        c = value[1:-1] if len(value) >= 2 and value.startswith('"') and value.endswith('"') else value
        return '"' + c.replace('"', '\\"') + '"'
    quoted = (value.startswith('"') and value.endswith('"')) or (value.startswith('{') and value.endswith('}'))
    return value if quoted or _NUM.match(value) else '"' + value + '"'


def bulk_lines(index, path, subfields=True):
    """The bulk request body the repository's loader sends for a CSV file, as a list of chunks."""
    chunks, cur, size = [], [], 0
    cols, skip = None, set()
    for raw in open(path, encoding='utf-8'):
        line = raw.strip()
        if not line or line.startswith('//'):
            continue
        entries = csv_split(line)
        if cols is None:
            cols = []
            for i, e in enumerate(entries):
                k = e.find(':')
                if k < 0:
                    cols.append((e.strip(), None))
                else:
                    name, typ = e[:k].strip(), e[k + 1:].strip()
                    if subfields or '.' not in name:
                        cols.append((name, typ))
                    else:
                        cols.append(None)
                        skip.add(i)
            continue
        if len(entries) != len(cols):
            raise ValueError('%s: %d entries for %d columns: %s' % (path, len(entries), len(cols), line[:80]))
        row, doc_id = [], None
        for i, e in enumerate(entries):
            if i in skip or e == '':
                continue
            if cols[i] is not None and cols[i][0] == '_id':
                doc_id = e
                continue
            vals = _SPLIT.split(e)
            if len(vals) > 1:
                j = '[' + ','.join(_to_json(cols[i][1], s) for s in vals) + ']'
            else:
                j = _to_json(cols[i][1], e)
            row.append('"%s":%s' % (cols[i][0], j.replace('\\,', ',')))
        head = '{"index": {"_index":"%s"%s}}' % (index, (', "_id": "%s"' % doc_id) if doc_id is not None else '')
        text = head + '\n{' + ','.join(row) + '}\n'
        cur.append(text)
        size += len(text)
        if size > 4 << 20:
            chunks.append(''.join(cur))
            cur, size = [], 0
    if cur:
        chunks.append(''.join(cur))
    return chunks


def _mapping(d):
    m = json.load(open(os.path.join(RES, 'index', 'mappings', d['mapping']), encoding='utf-8'))
    for key, typ in d['types'].items():
        props = m.get('properties')
        segs = key.split('.')
        for s in segs[:-1]:
            props = (props or {}).get(s, {}).get('properties')
        if props is None:
            continue
        if typ is None:
            props.pop(segs[-1], None)
        elif segs[-1] in props:
            props[segs[-1]]['type'] = typ
    if d['dynamic'] is not None:
        m['dynamic'] = d['dynamic']
    return m


def load(eng, log=print, reload=False):
    """Create what the repository's loader creates. -> {'indices': [...], 'skipped': {name: why}, ...}"""
    src = open(LOADER, encoding='utf-8').read()
    done, skipped = [], {}
    for d in datasets():
        name = d['index']
        if d.get('skip'):
            skipped[name] = d['skip']
            continue
        st, cur = eng.rest('GET', '/%s/_count' % name)
        if st == 200 and not reload:
            done.append(name)
            continue
        eng.rest('DELETE', '/' + name)
        try:
            body = {'mappings': _mapping(d)}
            settings = {}
            if d['settings']:
                settings = json.load(open(os.path.join(RES, 'index', 'settings', d['settings']), encoding='utf-8'))
            idx = settings.setdefault('index', {}) if 'index' in settings or not settings else settings
            if isinstance(idx, dict) and 'number_of_replicas' not in idx and idx.get('mode') != 'lookup':
                idx['number_of_replicas'] = 0          # one node: a replica could never be assigned
            body['settings'] = settings
            st, r = eng.rest('PUT', '/' + name, body, timeout=120)
            if st != 200:
                raise ValueError('create: %s' % json.dumps(r)[:300])
            if d['data']:
                for chunk in bulk_lines(name, os.path.join(RES, 'data', d['data']), d['subfields']):
                    st, r = eng.rest('POST', '/%s/_bulk?refresh=false' % name, ndjson=chunk, timeout=300)
                    if st != 200 or (isinstance(r, dict) and r.get('errors')):
                        err = r
                        if isinstance(r, dict):
                            err = next((next(iter(it.values())).get('error') for it in r.get('items', [])
                                        if next(iter(it.values())).get('error')), r)
                        raise ValueError('bulk: %s' % json.dumps(err)[:300])
            eng.rest('POST', '/%s/_forcemerge?max_num_segments=1' % name, timeout=300)
            eng.rest('POST', '/%s/_refresh' % name, timeout=120)
            done.append(name)
        except Exception as ex:
            eng.rest('DELETE', '/' + name)
            skipped[name] = str(ex)[:300]
    # the alias, the enrich policies and the views of the loader
    eng.rest('POST', '/_aliases', {'actions': [{'add': {'index': 'employees', 'alias': 'employees_alias'}}]})
    policies, views = {}, {}
    for pol, fname, index in _table(src, 'ENRICH_POLICIES', 'EnrichConfig'):
        if index not in done:
            policies[pol] = 'source index %s not loaded' % index
            continue
        st, r = eng.rest('GET', '/_enrich/policy/' + pol)
        if st == 200 and r.get('policies') and not reload:
            policies[pol] = 'ok'
            continue
        eng.rest('DELETE', '/_enrich/policy/' + pol)
        body = json.load(open(os.path.join(RES, 'enrich', 'policy', fname), encoding='utf-8'))
        st, r = eng.rest('PUT', '/_enrich/policy/' + pol, body, timeout=120)
        if st == 200:
            st, r = eng.rest('POST', '/_enrich/policy/%s/_execute' % pol, timeout=300)
        policies[pol] = 'ok' if st == 200 else json.dumps(r)[:200]
    a = src.index('VIEW_CONFIGS = Stream.of(')
    b = src.index('.collect(', a)
    for vname in re.findall(r'new ViewConfig\(\s*"([^"]+)"', src[a:b]):
        path = os.path.join(RES, 'views', vname + '.esql')
        if not os.path.exists(path):
            views[vname] = 'no file'
            continue
        q = open(path, encoding='utf-8').read().replace('\r', '').replace('\n', '')
        st, r = eng.rest('PUT', '/_query/view/' + vname, {'query': q}, timeout=60)
        views[vname] = 'ok' if st == 200 else json.dumps(r)[:200]
    eng.rest('POST', '/_refresh', timeout=300)
    log('  suite data: %d indices loaded, %d skipped; enrich policies %d of %d; views %d of %d' % (
        len(done), len(skipped), sum(v == 'ok' for v in policies.values()), len(policies),
        sum(v == 'ok' for v in views.values()), len(views)))
    return {'indices': done, 'skipped': skipped, 'policies': policies, 'views': views}
