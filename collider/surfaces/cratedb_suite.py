"""Readers for CrateDB's own test suite: they turn its files into statements. Which literal of a statement becomes
a slot is decided by the package's readers
(surfaces.harvest.sites, surfaces.stmt.candidates), not here.

A reader returns records as the package's ones do: (sql, expected_error) in file order, with ('', 'reset') where the
suite starts from an empty cluster.

  docs/**/*.rst          the documentation's doctests: a statement after a `cr>` prompt, continued on `...` lines.
                         A statement whose expected output is an exception is marked as expected to fail. The
                         tables that the doctest runner builds in Python before a document (blackbox/test_docs.py:
                         locations, quotes, ...) are put before the document's statements: the CREATE TABLE as it
                         stands there, the rows of blackbox/testdata/*.json as INSERT statements (the runner loads
                         them with COPY, which a probe may not run).
  **/src/test/**/*.java  statements that the tests pass to execute("..."), per test method (the test cluster is
                         wiped between methods), the class's @Before method first; and the expressions of the
                         scalar-function tests (assertEvaluate("expr", ...), assertEvaluateNull, assertNormalize),
                         each as the statement SELECT expr. Only a first argument that is a string literal (or
                         literals joined with +, or a text block) is read. A statement with bind parameters (?, $1)
                         has its values in Java and is marked as expected to fail, as the package's readers skip
                         statements with host variables; so is a statement inside assertThatThrownBy / assertSQLError.
  **/integtests/*.test   sqllogictest, by the package's stmt.slt_file_records.

REFRESH TABLE statements are not passed on: the adapter refreshes after every write, and the package's statement
reader looks for a statement's observing query among the next three statements.
"""
import ast
import json
import os
import re

REFRESH = re.compile(r'^\s*REFRESH\s+TABLE\b', re.I)
_SQL_STRINGS = re.compile(r"'(?:[^']|'')*'")


def has_parameters(sql):
    """A bind parameter (?, $1) outside string literals."""
    t = _SQL_STRINGS.sub("''", sql)
    return '?' in t or bool(re.search(r'\$\d', t))


def _clean(sql):
    sql = sql.strip()
    while sql.endswith(';'):
        sql = sql[:-1].rstrip()
    return sql


# ------------------------------------------------------------------- rst ---
_PROMPT = re.compile(r'^(\s*)cr> ?(.*)$')
_EXC = re.compile(r'^\s*\w*(Exception|Error)\b.*\[|^\s*\w+Exception\b')


def rst_statements(path):
    """[(sql, expected_error)] for the cr> prompts of one document."""
    try:
        lines = open(path, errors='replace').read().split('\n')
    except OSError:
        return []
    out, i = [], 0
    while i < len(lines):
        m = _PROMPT.match(lines[i])
        if not m:
            i += 1
            continue
        indent, parts = m.group(1), [m.group(2)]
        i += 1
        cont = re.compile('^' + re.escape(indent) + r'\.\.\. ?(.*)$')
        while i < len(lines):
            c = cont.match(lines[i])
            if not c:
                break
            parts.append(c.group(1))
            i += 1
        sql = _clean('\n'.join(parts))
        want = lines[i] if i < len(lines) else ''
        if not sql or sql.startswith('_') or sql.startswith('\\') or REFRESH.match(sql):
            continue
        out.append((sql, bool(_EXC.match(want)) or has_parameters(sql)))
    return out


def _sql_literal(v):
    if v is None:
        return 'NULL'
    if v is True:
        return 'TRUE'
    if v is False:
        return 'FALSE'
    if isinstance(v, (int, float)):
        return repr(v)
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    if isinstance(v, list):
        return '[' + ', '.join(_sql_literal(x) for x in v) + ']'
    if isinstance(v, dict):
        return '{' + ', '.join('"%s" = %s' % (k.replace('"', '""'), _sql_literal(x)) for k, x in v.items()) + '}'
    raise ValueError(type(v))


def json_rows_as_inserts(table, path):
    out = []
    try:
        lines = open(path, errors='replace').read().split('\n')
    except OSError:
        return out
    for ln in lines:
        if not ln.strip():
            continue
        try:
            row = json.loads(ln)
            out.append('INSERT INTO %s (%s) VALUES (%s)' % (
                table, ', '.join('"%s"' % k for k in row), ', '.join(_sql_literal(v) for v in row.values())))
        except ValueError:
            continue
    return out


def doctest_setups(repo):
    """{document (relative to docs/): [statements]} from blackbox/test_docs.py, read with ast (not run): the
    setUp* functions (their _execute_sql("...") texts; `copy <table> from` a testdata file becomes INSERTs) and
    load_tests' lists of documents per setup."""
    src = os.path.join(repo, 'blackbox', 'test_docs.py')
    try:
        tree = ast.parse(open(src, errors='replace').read())
    except (OSError, SyntaxError):
        return {}
    funcs = {n.name: n for n in tree.body if isinstance(n, ast.FunctionDef)}
    memo = {}

    def text(node, env):
        """The string a node stands for, if it is a constant, const.strip(), or "copy t from '{0}'".format(file)."""
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            return node.value
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            base = text(node.func.value, env)
            if base is None:
                return None
            if node.func.attr == 'strip':
                return base.strip()
            if node.func.attr == 'format' and len(node.args) == 1 and isinstance(node.args[0], ast.Name):
                return base.replace('{0}', '\0' + env.get(node.args[0].id, '?'))
        return None

    def stmts_of(name):
        if name in memo:
            return memo[name]
        memo[name] = out = []
        fn = funcs.get(name)
        if fn is None:
            return out
        env = {}
        for node in fn.body:
            if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call) and \
                    getattr(node.value.func, 'id', '') == 'get_abspath' and node.value.args and \
                    isinstance(node.value.args[0], ast.Constant):
                env[node.targets[0].id] = node.value.args[0].value
                continue
            call = node.value if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call) else None
            if call is None:
                continue
            callee = getattr(call.func, 'id', '')
            if callee.startswith('setUp') and callee != 'setUp':
                out += stmts_of(callee)
            elif callee == '_execute_sql' and call.args:
                t = text(call.args[0], env)
                if t is None:
                    continue
                m = re.match(r"\s*copy\s+(\w+)\s+from\s+'\0(.*)'\s*$", t, re.I | re.S)
                if m:
                    out += json_rows_as_inserts(m.group(1), os.path.join(repo, 'blackbox', 'testdata', m.group(2)))
                elif '\0' not in t and not REFRESH.match(t) and not re.match(r'\s*delete\s+from\b', t, re.I):
                    out.append(_clean(re.sub(r'\s+', ' ', t)))
        return out

    docs = {}
    load = funcs.get('load_tests')
    for node in ast.walk(load) if load is not None else ():
        if not isinstance(node, ast.For) or not isinstance(node.iter, ast.Call) or \
                getattr(node.iter.func, 'id', '') != 'doctest_files':
            continue
        setup = None
        for sub in ast.walk(node):
            if isinstance(sub, ast.keyword) and sub.arg == 'setUp' and isinstance(sub.value, ast.Name):
                setup = sub.value.id
        for a in node.iter.args:
            if isinstance(a, ast.Constant) and isinstance(a.value, str) and setup:
                docs[a.value] = list(stmts_of(setup))
    return docs


def rst_files(repo):
    """[(source, records)] for every document with a cr> prompt."""
    setups = doctest_setups(repo)
    root = os.path.join(repo, 'docs')
    out = []
    for r, _, fs in os.walk(root):
        for f in sorted(fs):
            if not f.endswith('.rst'):
                continue
            path = os.path.join(r, f)
            recs = rst_statements(path)
            if not recs:
                continue
            rel = os.path.relpath(path, root)
            out.append(('docs/' + rel, [(s, False) for s in setups.get(rel, [])] + recs))
    return sorted(out)


# ------------------------------------------------------------------ java ---
_METHOD = re.compile(r'^[ \t]*(?:(?:public|protected|private|static|final|synchronized)\s+)*'
                     r'(?:<[^>\n]+>\s+)?[\w.<>\[\], ?]+\s+(\w+)\s*\([^;{}]*\)\s*(?:throws\s+[\w., ]+)?\s*\{', re.M)
_CALL = re.compile(r'\b(execute|assertEvaluate|assertEvaluateNull|assertNormalize)\s*\(')
_THROWS = re.compile(r'(assertThatThrownBy|assertSQLError|assertThrows\w*|expectThrows)\s*\([^;]*$', re.S)
_ESC = {'n': '\n', 't': '\t', 'r': '\r', 'b': '\b', 'f': '\f', 's': ' ', '0': '\0', '"': '"', "'": "'", '\\': '\\'}


def _unescape(s):
    def rep(m):
        x = m.group(1)
        if x[0] == 'u':
            return chr(int(x.lstrip('u'), 16))
        if x == '\n':
            return ''                      # a line continuation in a text block
        return _ESC.get(x, x)
    return re.sub(r'\\(u+[0-9a-fA-F]{4}|.|\n)', rep, s)


def _first_string_argument(text, i):
    """The first argument of a call whose '(' ends at text[i], if it is made of string literals only (joined
    with +) or is one text block; else None. Returns (value, end)."""
    parts, n = [], len(text)
    while True:
        while i < n and text[i] in ' \t\r\n':
            i += 1
        if text.startswith('"""', i):
            j = text.find('"""', i + 3)
            while j > 0 and text[j - 1] == '\\':
                j = text.find('"""', j + 1)
            if j < 0:
                return None
            body = text[i + 3:j]
            body = body[body.find('\n') + 1:] if '\n' in body else body
            parts.append(_unescape(body))
            i = j + 3
        elif i < n and text[i] == '"':
            j = i + 1
            while j < n and text[j] != '"':
                if text[j] == '\n':
                    return None
                j += 2 if text[j] == '\\' else 1
            if j >= n:
                return None
            parts.append(_unescape(text[i + 1:j]))
            i = j + 1
        else:
            return None
        while i < n and text[i] in ' \t\r\n':
            i += 1
        if i < n and text[i] == '+':
            i += 1
            continue
        if i < n and text[i] in ',)':
            return ''.join(parts), i
        return None


def java_records(path):
    """[(sql, expected_error)] for one Java test source, a reset before every method."""
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    if not _CALL.search(text):
        return []
    heads = [(m.start(), m.end(), m.group(1)) for m in _METHOD.finditer(text)
             if m.group(1) not in ('if', 'for', 'while', 'switch', 'catch', 'try', 'synchronized', 'execute',
                                   'assertEvaluate', 'assertEvaluateNull', 'assertNormalize')]
    blocks = []                           # (annotations, [(sql, err)])
    for k, (a, b, name) in enumerate(heads):
        end = heads[k + 1][0] if k + 1 < len(heads) else len(text)
        before = text[max(0, a - 200):a]
        last = before.rsplit('}', 1)[-1].rsplit(';', 1)[-1]
        recs = []
        for m in _CALL.finditer(text, b, end):
            arg = _first_string_argument(text, m.end())
            if arg is None:
                continue
            sql = _clean(arg[0])
            if not sql:
                continue
            if m.group(1) != 'execute':
                sql = 'SELECT ' + sql
            elif REFRESH.match(sql):
                continue
            line_start = text.rfind('\n', 0, m.start()) + 1
            guarded = bool(_THROWS.search(text[max(b, m.start() - 300):m.start()])) and \
                '->' in text[max(line_start - 200, b):m.start()]
            recs.append((sql, guarded or has_parameters(sql)))
        blocks.append(('@Before' in last, '@Test' in last, recs))
    setup = [r for is_before, _, recs in blocks if is_before for r in recs]
    out = []
    for is_before, is_test, recs in blocks:
        if not recs or is_before:
            continue
        out.append(('', 'reset'))
        out += (setup if is_test else []) + recs
    return out


def java_files(repo):
    out = []
    for r, ds, fs in os.walk(repo):
        ds[:] = [d for d in ds if d not in ('.git', 'target', 'build', 'node_modules')]
        if os.sep + 'src' + os.sep + 'test' not in r + os.sep:
            continue
        for f in sorted(fs):
            if f.endswith('.java'):
                path = os.path.join(r, f)
                recs = java_records(path)
                if recs:
                    out.append((os.path.relpath(path, repo), recs))
    return sorted(out)


# ------------------------------------------------------------ sqllogictest ---
def slt_files(repo):
    from .stmt import slt_file_records
    out = []
    for r, ds, fs in os.walk(repo):
        ds[:] = [d for d in ds if d not in ('.git', 'target', 'build', 'node_modules')]
        if os.path.basename(r) != 'integtests':
            continue
        for f in sorted(fs):
            if f.endswith('.test'):
                path = os.path.join(r, f)
                recs = [(s, e) for s, e in slt_file_records(path) if e == 'reset' or not REFRESH.match(s)]
                out.append((os.path.relpath(path, repo), recs))
    return sorted(out)


def suite(repo):
    """[(source, records)] for the whole suite, and a count of what was read."""
    files = rst_files(repo) + slt_files(repo) + java_files(repo)
    n = {'files': len(files), 'rst': sum(1 for s, _ in files if s.endswith('.rst')),
         'java': sum(1 for s, _ in files if s.endswith('.java')),
         'slt': sum(1 for s, _ in files if s.endswith('.test')),
         'statements': sum(1 for _, rs in files for s, e in rs if e != 'reset'),
         'expected_to_fail': sum(1 for _, rs in files for s, e in rs if e is True)}
    return files, n
