"""Readers of Neo4j's two test suites (the openCypher TCK and Neo4j's own tests).

This module chooses the files and splits them into statements; the package's readers
(surfaces.harvest.sites, surfaces.stmt.stmt_sites) choose which literal becomes a slot.
Both readers here return, per file, the records that the package's statement source takes:
[(statement, expected_error)] in file order, with ('', 'reset') where the state starts again.

  feature_records   the openCypher TCK: Gherkin `.feature` files. A scenario is a block of its own:
                    its `having executed` statements (and the creation script of a named graph), then
                    its query, then its control query. A query whose `Then` step expects an error is
                    marked. A Scenario Outline is expanded with every row of its Examples. A scenario
                    that needs a procedure of the TCK's own harness (`there exists a procedure`) is
                    left out; one with parameters keeps its statements, and the statements that use a
                    parameter are dropped later by the `$` rule.
  source_records    Neo4j's own tests: Java and Scala sources. A statement is a string literal, or a
                    chain of literals joined by `+` and nothing else, whose text begins with a Cypher
                    clause. A literal with an interpolator, a format call or a non-literal operand is
                    not a plain statement and is left out. A block is one test (`@Test`, `test("...")`,
                    a method).
  cypher_file_records  `.cypher` resource files: statements separated by `;`.

ok_text is Cypher's counterpart of the package's `stmt._ok_text` (whose word lists are SQL's): what
must not be run, and what is random or time-dependent.
"""
import os
import re
import textwrap

# ------------------------------------------------------------------------------ what to run ---
# string literals and comments, for the checks that look at keywords
_STR = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"|`[^`]*`", re.S)
_LINE_COMMENT = re.compile(r"//[^\n]*")
_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.S)

# never run: files and network (LOAD CSV), statements that commit on their own (IN TRANSACTIONS,
# PERIODIC COMMIT), every procedure call (the catalog source has its own list), administration and
# schema commands, plans, and a graph reference
DENY_ANYWHERE = re.compile(r'\bLOAD\s+CSV\b|\bIN\s+(\S+\s+)?(CONCURRENT\s+)?TRANSACTIONS\b|\bPERIODIC\s+COMMIT\b|'
                           r'\bCALL\s+[A-Za-z_`]|\bUSE\s+[A-Za-z_`]|\bgraph\s*\.\s*by(Name|ElementId)\s*\(', re.I)
DENY_START = re.compile(r'^\s*(SHOW|TERMINATE|GRANT|DENY|REVOKE|ALTER|RENAME|DROP|START|STOP|ENABLE|DEALLOCATE|'
                        r'REALLOCATE|DRYRUN|EXPLAIN|PROFILE)\b|'
                        r'^\s*CREATE\s+(OR\s+REPLACE\s+)?(\w+\s+){0,3}(DATABASE|USER|ROLE|ALIAS|SERVER|INDEX|'
                        r'CONSTRAINT)\b', re.I)
# random and time-dependent functions
VOLATILE = re.compile(r'\b(rand|randomUUID|timestamp|file|linenumber)\s*\(|\buuid\s*\(\s*\)|'
                      r'\b(date|datetime|time|localtime|localdatetime|local_time|local_datetime|zoned_time|'
                      r'zoned_datetime)\s*\(\s*\)|\.\s*(realtime|statement|transaction)\s*\(', re.I)
UPDATE = re.compile(r'\b(CREATE|MERGE|SET|DELETE|REMOVE|FOREACH|INSERT)\b', re.I)
RETURNS = re.compile(r'\bRETURN\b', re.I)


def bare(st):
    """The statement without string literals and comments."""
    return _LINE_COMMENT.sub(' ', _BLOCK_COMMENT.sub(' ', _STR.sub("''", st)))


def clean(st):
    """A statement as it is sent: no trailing ';', no // comment (the package's tokenizer does not
    know Cypher's line comment and would read a number inside one as a literal)."""
    out, i, n = [], 0, len(st)
    while i < n:
        c = st[i]
        if c in '\'"`':
            j = i + 1
            while j < n and st[j] != c:
                j += 2 if (st[j] == '\\' and c != '`') else 1
            out.append(st[i:j + 1])
            i = j + 1
        elif st.startswith('//', i):
            j = st.find('\n', i)
            i = n if j < 0 else j
        else:
            out.append(c)
            i += 1
    return ''.join(out).strip().rstrip(';').strip()


def ok_text(st):
    if not st or len(st) >= 2000 or '{v}' in st or re.search(r'\{t\d?\}', st):
        return False
    if '\\' in st:
        return False                 # a backslash escape: the package's tokenizer reads strings as SQL's
    b = bare(st)
    return not (DENY_ANYWHERE.search(b) or DENY_START.search(b) or VOLATILE.search(b) or '$' in b)


def is_query(st):
    """A statement with a RETURN clause gives rows."""
    return bool(RETURNS.search(bare(st)))


def is_update(st):
    return bool(UPDATE.search(bare(st)))


# -------------------------------------------------------------------------- the openCypher TCK ---
_STEP = re.compile(r'^\s*(Given|When|Then|And|But)\b\s*(.*)$')


def _gherkin(path):
    """-> [(kind, text, docstring, table)] steps in order; kind is 'scenario', 'outline',
    'background', 'examples' or 'step'."""
    lines = open(path, encoding='utf-8', errors='replace').read().split('\n')
    out, i = [], 0
    while i < len(lines):
        ln = lines[i]
        s = ln.strip()
        i += 1
        if not s or s.startswith('#') or s.startswith('@'):
            continue
        m = re.match(r'(Scenario Outline|Scenario|Background|Examples|Feature|Rule)\s*:\s*(.*)$', s)
        if m:
            kind = {'Scenario Outline': 'outline', 'Scenario': 'scenario', 'Background': 'background',
                    'Examples': 'examples', 'Feature': 'feature', 'Rule': 'feature'}[m.group(1)]
            table = []
            if kind == 'examples':
                while i < len(lines) and (lines[i].strip().startswith('|') or not lines[i].strip()
                                          or lines[i].strip().startswith('#')):
                    if lines[i].strip().startswith('|'):
                        table.append(_cells(lines[i]))
                    elif table and not lines[i].strip():
                        break
                    i += 1
            out.append((kind, m.group(2), None, table))
            continue
        m = _STEP.match(ln)
        if not m:
            continue
        text, doc, table = m.group(2).strip(), None, []
        # a docstring or a table may follow
        j = i
        while j < len(lines) and not lines[j].strip():
            j += 1
        if j < len(lines) and lines[j].strip().startswith('"""'):
            k = j + 1
            body = []
            while k < len(lines) and not lines[k].strip().startswith('"""'):
                body.append(lines[k])
                k += 1
            doc = textwrap.dedent('\n'.join(body)).strip()
            i = k + 1
        elif j < len(lines) and lines[j].strip().startswith('|'):
            while j < len(lines) and lines[j].strip().startswith('|'):
                table.append(_cells(lines[j]))
                j += 1
            i = j
        out.append(('step', text, doc, table))
    return out


def _cells(line):
    s = line.strip()
    parts = re.split(r'(?<!\\)\|', s)[1:-1]
    return [p.strip().replace('\\|', '|') for p in parts]


def _named_graph(tck, name):
    p = os.path.join(tck, 'graphs', name, name + '.cypher')
    try:
        text = open(p, encoding='utf-8', errors='replace').read()
    except OSError:
        return None
    return [clean(x) for x in text.split(';\n') if clean(x)] or None


def feature_records(path, tck):
    """-> (records, counts) for one feature file. tck: the TCK's root (for named graphs)."""
    steps = _gherkin(path)
    scenarios, cur, background = [], None, []
    for kind, text, doc, table in steps:
        if kind in ('scenario', 'outline'):
            cur = {'steps': [], 'examples': [], 'outline': kind == 'outline'}
            scenarios.append(cur)
        elif kind == 'background':
            cur = {'steps': background, 'examples': [], 'outline': False, 'bg': True}
        elif kind == 'examples' and cur is not None:
            if len(table) > 1:
                cur['examples'] += [dict(zip(table[0], row)) for row in table[1:]]
        elif kind == 'step' and cur is not None:
            cur['steps'].append((text, doc))
    recs = []
    counts = {'scenarios': 0, 'expanded': 0, 'skipped_procedure': 0, 'skipped_graph': 0, 'expect_error': 0}
    for sc in scenarios:
        counts['scenarios'] += 1
        rows = sc['examples'] if sc['outline'] else [None]
        for row in rows:
            def sub(t):
                if t is None or row is None:
                    return t
                return re.sub(r'<([^<>\n]+)>', lambda m: row.get(m.group(1), m.group(0)), t)
            block, skip, pending = [], None, None
            for text, doc in list(background) + sc['steps']:
                text, doc = sub(text), sub(doc)
                low = text.lower()
                if low.startswith('there exists a procedure'):
                    skip = 'skipped_procedure'
                    break
                m = re.match(r'the (\S+) graph$', text)
                if m:
                    g = _named_graph(tck, m.group(1))
                    if g is None:
                        skip = 'skipped_graph'
                        break
                    block += [(x, False) for x in g]
                elif low.startswith('having executed') and doc:
                    block.append((clean(doc), False))
                elif (low.startswith('executing query') or low.startswith('executing control query')) and doc:
                    pending = len(block)
                    block.append((clean(doc), False))
                elif re.match(r'an? \w+ should be raised', text) and pending is not None:
                    block[pending] = (block[pending][0], True)
                    counts['expect_error'] += 1
            if skip:
                counts[skip] += 1
                continue
            counts['expanded'] += 1
            recs.append(('', 'reset'))
            recs += block
    return recs, counts


def tck_files(tck):
    out = []
    for root, _, fs in os.walk(os.path.join(tck, 'features')):
        out += [os.path.join(root, f) for f in fs if f.endswith('.feature')]
    return sorted(out)


# ------------------------------------------------------------------ Neo4j's Java and Scala tests ---
_START = re.compile(r'^\s*(MATCH|OPTIONAL\s+MATCH|RETURN|WITH|UNWIND|CREATE|MERGE|CALL|FOREACH|FINISH|LET|FILTER|'
                    r'INSERT)\b', re.I)
_BLOCK = re.compile(r'^\s*(@Test|@ParameterizedTest|@RepeatedTest|@TestFactory|@BeforeEach|@AfterEach|@BeforeAll|'
                    r'test\s*\(|it\s*\(|describe\s*\(|ignore\s*\(|def\s+\w+|'
                    r'(public|private|protected)\s+[\w<>\[\], .?]+\s+\w+\s*\()', re.M)
_JAVA_ESC = {'n': '\n', 't': '\t', 'r': '\r', 'b': '\b', 'f': '\f', 's': ' ', '0': '\0', '"': '"', "'": "'",
             '\\': '\\'}


def _unescape(s):
    def rep(m):
        e = m.group(1)
        if e[0] == 'u':
            return chr(int(e.lstrip('u'), 16))
        if e == '\n':
            return ''
        return _JAVA_ESC.get(e, '\\' + e)
    return re.sub(r'\\(u+[0-9a-fA-F]{4}|.|\n)', rep, s, flags=re.S)


def _literals(text, scala):
    """-> [(start, end, value or None)] of the string literals of a Java or Scala source, comments
    and character literals skipped. value is None when the literal is not plain data (a Scala
    interpolator)."""
    out, i, n = [], 0, len(text)
    while i < n:
        c = text[i]
        if text.startswith('//', i):
            j = text.find('\n', i)
            i = n if j < 0 else j
        elif text.startswith('/*', i):
            j = text.find('*/', i + 2)
            i = n if j < 0 else j + 2
        elif c == "'":
            # a character literal ('a', '\n', '\u0041'); in Scala also a symbol: skip a short one
            m = re.compile(r"'(\\u+[0-9a-fA-F]{4}|\\.|[^'\\\n])'").match(text, i)
            i = m.end() if m else i + 1
        elif c == '"':
            interp = i > 0 and (text[i - 1].isalnum() or text[i - 1] == '_')
            if text.startswith('"""', i):
                j = text.find('"""', i + 3)
                if j < 0:
                    break
                while j + 3 < n and text[j + 3] == '"':      # """ ... """" ends at the last three quotes
                    j += 1
                raw = text[i + 3:j]
                end = j + 3
                if scala:
                    val = raw
                else:                                        # a Java text block
                    val = _unescape(textwrap.dedent(raw.split('\n', 1)[1] if '\n' in raw else raw))
            else:
                j = i + 1
                while j < n and text[j] != '"' and text[j] != '\n':
                    j += 2 if text[j] == '\\' else 1
                if j >= n or text[j] != '"':
                    i = j + 1
                    continue
                raw = text[i + 1:j]
                end = j + 1
                val = _unescape(raw)
            out.append((i, end, None if interp else val))
            i = end
        else:
            i += 1
    return out


def source_records(path):
    """-> records of one Java or Scala test source."""
    try:
        text = open(path, encoding='utf-8', errors='replace').read()
    except OSError:
        return []
    scala = path.endswith('.scala')
    lits = _literals(text, scala)
    if not lits:
        return []
    blocks = [m.start() for m in _BLOCK.finditer(text)]
    recs, k, bi, last_block = [], 0, 0, -1
    while k < len(lits):
        # a chain: literal (+ literal)*
        chain = [lits[k]]
        while k + 1 < len(lits) and re.fullmatch(r'\s*\+\s*', text[chain[-1][1]:lits[k + 1][0]]):
            k += 1
            chain.append(lits[k])
        k += 1
        start, end = chain[0][0], chain[-1][1]
        if any(v is None for _, _, v in chain):
            continue
        before = text[max(0, start - 40):start].rstrip()
        after = text[end:end + 60]
        if before.endswith('+') or re.match(r'\s*\+', after):
            continue                                         # joined with something that is not a literal
        val = ''.join(v for _, _, v in chain)
        m = re.match(r'\s*\.\s*(\w+)', after)
        if m:
            meth = m.group(1)
            if meth == 'stripMargin':
                val = '\n'.join(re.sub(r'^\s*\|', '', ln) for ln in val.split('\n'))
            elif meth not in ('trim', 'strip', 'stripIndent', 'stripLeading', 'stripTrailing'):
                continue                                     # format, formatted, replace, r, ...
        if '%s' in val or '%d' in val or not _START.match(val):
            continue
        st = clean(val)
        if not st:
            continue
        while bi < len(blocks) and blocks[bi] <= start:
            bi += 1
        if bi != last_block:
            recs.append(('', 'reset'))
            last_block = bi
        recs.append((st, False))
    return recs


def cypher_file_records(path):
    try:
        text = open(path, encoding='utf-8', errors='replace').read()
    except OSError:
        return []
    recs = [('', 'reset')]
    for part in re.split(r';[ \t]*\n', text):
        lines = [ln for ln in part.split('\n') if not ln.strip().startswith(':')]
        st = clean('\n'.join(lines))
        if st and _START.match(st):
            recs.append((st, False))
    return recs


def neo4j_test_files(src):
    out = []
    for root, _, fs in os.walk(os.path.join(src, 'community')):
        if '/src/test/' not in root + '/':
            continue
        out += [os.path.join(root, f) for f in fs if f.endswith(('.java', '.scala', '.cypher'))]
    return sorted(out)


def all_files(tck, src, log=None):
    """-> [(source name, records)] of both suites, and counts for the record."""
    files, counts = [], {'tck_files': 0, 'tck_statements': 0, 'neo4j_files': 0, 'neo4j_files_with_statements': 0,
                         'neo4j_statements': 0}
    tc = {}
    if tck:
        for p in tck_files(tck):
            recs, c = feature_records(p, tck)
            for k, v in c.items():
                tc[k] = tc.get(k, 0) + v
            counts['tck_files'] += 1
            counts['tck_statements'] += sum(1 for s, e in recs if e != 'reset')
            files.append(('tck/' + os.path.relpath(p, tck), recs))
    counts['tck'] = tc
    if src:
        for p in neo4j_test_files(src):
            recs = cypher_file_records(p) if p.endswith('.cypher') else source_records(p)
            counts['neo4j_files'] += 1
            n = sum(1 for s, e in recs if e != 'reset')
            if n:
                counts['neo4j_files_with_statements'] += 1
                counts['neo4j_statements'] += n
                files.append(('neo4j/' + os.path.relpath(p, src), recs))
    return files, counts
