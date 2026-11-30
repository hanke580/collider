"""Harvest slots from an engine's own regression suite.

Every integer literal that is a whole argument of a function call becomes a
slot, and so does every digit run inside a string-literal argument ('+3 days',
'$5$rounds=5000$...', '%5.2f'). The surrounding statements of the test block
are kept as the slot's setup, so the call runs in the context the developers
wrote for it.
"""
import os
import re
import sqlite3
from dataclasses import dataclass

TOKEN = re.compile(r"""
    (?P<ws>\s+)
  | (?P<lcomment>--[^\n]*)
  | (?P<bcomment>/\*.*?\*/)
  | (?P<str>[eEnNxX]?'(?:[^']|'')*')
  | (?P<dq>"(?:[^"]|"")*")
  | (?P<bt>`[^`]*`)
  | (?P<num>\d+\.\d*(?:[eE][+-]?\d+)?|\.\d+(?:[eE][+-]?\d+)?|\d+(?:[eE][+-]?\d+)?)
  | (?P<ident>[A-Za-z_][A-Za-z0-9_$]*)
  | (?P<op>::|<>|<=|>=|!=|\|\||->>|->|[(),;.\[\]+\-*/%<>=:|&~^?@!])
""", re.X | re.S)



def _no_placeholder(text):
    """A literal with braces is a slot too ('*{2}' of an lquery); only the tool's own placeholders
    ({v}, {t}, {t2}, {t3}) would clash."""
    return not re.search(r'\{(v|t\d?)\}', text)

def tokens(s):
    pos, out = 0, []
    while pos < len(s):
        m = TOKEN.match(s, pos)
        if not m:
            out.append(('other', s[pos], pos, pos + 1))
            pos += 1
            continue
        kind = m.lastgroup
        out.append((kind, m.group(), m.start(), m.end()))
        pos = m.end()
    return out


@dataclass
class Site:
    fn: str
    argpos: int
    kind: str           # int | str-int
    value: int
    template: str       # the statement with {v} in place of the literal
    literal: str = ''   # the literal the value came from

    def key(self):
        return (self.fn.lower(), self.argpos, self.kind, re.sub(r'\d+', '#', self.literal)[:64])


NOT_FUNCS = {'in', 'values', 'exists', 'on', 'using', 'as', 'and', 'or', 'not', 'when',
             'then', 'else', 'select', 'from', 'where', 'over', 'filter', 'within',
             'into', 'table', 'index', 'key', 'references', 'check', 'unique',
             'primary', 'default', 'constraint', 'returning', 'partition', 'set',
             'interval', 'window', 'is', 'like', 'between', 'by', 'limit', 'offset',
             'group', 'order', 'having', 'join', 'case', 'end', 'all', 'any', 'some',
             'distinct', 'union', 'with', 'recursive', 'lateral', 'array', 'row'}

TYPE_WORDS = {'varchar', 'char', 'decimal', 'numeric', 'float', 'double', 'time',
              'timestamp', 'datetime', 'int', 'integer', 'bigint', 'smallint', 'tinyint',
              'binary', 'varbinary', 'bit', 'real', 'number', 'nvarchar', 'character',
              'year', 'text', 'blob', 'vector', 'interval', 'timetz', 'timestamptz',
              'varying', 'precision', 'mediumint', 'enum'}


def sites(stmt, max_runs_per_string=3):
    toks = [t for t in tokens(stmt)]
    sig = [t for t in toks if t[0] not in ('ws', 'lcomment', 'bcomment')]
    out = []
    stack = []      # frames: [fn, argpos, current_arg_tokens, args]
    for i, t in enumerate(sig):
        kind, text = t[0], t[1]
        if text == '(':
            prev = sig[i - 1] if i > 0 else None
            fn = None
            if prev and prev[0] == 'ident' and prev[1].lower() not in NOT_FUNCS:
                fn = prev[1]
                if fn.lower() in TYPE_WORDS:
                    fn = None                    # VARCHAR(10), DECIMAL(10,2): not a call
            stack.append([fn, 0, [], [], prev[2] if prev else t[2]])
            continue
        if not stack:
            continue
        fr = stack[-1]
        if text == ',' :
            fr[3].append(fr[2]); fr[1] += 1; fr[2] = []
            continue
        if text == ')':
            fr[3].append(fr[2])
            stack.pop()
            fn = fr[0]
            if fn:
                call = stmt[fr[4]:t[3]]
                for ap, arg in enumerate(fr[3]):
                    out += _arg_sites(stmt, fn, ap, arg, max_runs_per_string, call)
            if stack:
                stack[-1][2].append(t)
            continue
        fr[2].append(t)
    return out


def _arg_sites(stmt, fn, ap, arg, max_runs, call=''):
    res = []
    call_shape = re.sub(r'\d+', '#', call)[:64]
    if len(arg) == 1 and arg[0][0] == 'num' and re.fullmatch(r'\d+', arg[0][1]):
        v = int(arg[0][1])
        if v < 2**31 - 1:
            s, e = arg[0][2], arg[0][3]
            res.append(Site(fn, ap, 'int', v, stmt[:s] + '{v}' + stmt[e:], call_shape))
    elif len(arg) == 2 and arg[0][1] == '-' and arg[1][0] == 'num' and re.fullmatch(r'\d+', arg[1][1]):
        v = -int(arg[1][1])
        if v > -2**31:
            s, e = arg[0][2], arg[1][3]
            res.append(Site(fn, ap, 'int', v, stmt[:s] + '{v}' + stmt[e:], call_shape))
    elif len(arg) == 1 and arg[0][0] == 'str' and arg[0][1][:1] == "'":
        lit, s0 = arg[0][1], arg[0][2]
        if len(lit) <= 80 and _no_placeholder(lit):
            runs = list(re.finditer(r'\d+', lit))
            if 0 < len(runs) <= max_runs:
                for m in runs:
                    v = int(m.group())
                    if v >= 2**31 - 1 or (len(m.group()) > 1 and m.group()[0] == '0'):
                        continue
                    a, b = s0 + m.start(), s0 + m.end()
                    res.append(Site(fn, ap, 'str-int', v, stmt[:a] + '{v}' + stmt[b:], lit[:m.start()] + '@' + lit[m.end():]))
    return res


# ----------------------------------------------------------- SQLite TCL ----
_TCL_KEYS = re.compile(r'\b(do_execsql_test|do_catchsql_test|execsql|catchsql|db\s+eval|reset_db)\b')


def _brace_block(text, i):
    """Return (body, end) for the brace block starting at text[i] == '{'."""
    depth, j = 0, i
    while j < len(text):
        c = text[j]
        if c == '\\':
            j += 2
            continue
        if c == '{':
            depth += 1
        elif c == '}':
            depth -= 1
            if depth == 0:
                return text[i + 1:j], j + 1
        j += 1
    return None, len(text)


def split_sql(sql):
    """Split on statement boundaries using SQLite's own completeness test,
    so trigger bodies and quoted semicolons are kept intact."""
    out, cur = [], ''
    for part in re.split(r'(;)', sql):
        cur += part
        if part == ';' and sqlite3.complete_statement(cur):
            st = cur.strip()
            if st and st != ';':
                out.append(st)
            cur = ''
    if cur.strip():
        out.append(cur.strip())
    return out


def sqlite_tcl_blocks(testdir, files=None):
    """Yield (file, setup_statements, block_statements) per SQL block. State
    accumulates within a file, as in the TCL suite, until reset_db."""
    names = files or sorted(f for f in os.listdir(testdir) if f.endswith('.test'))
    for name in names:
        try:
            text = open(os.path.join(testdir, name), errors='replace').read()
        except OSError:
            continue
        state = []
        for m in _TCL_KEYS.finditer(text):
            key = m.group(1)
            if key == 'reset_db':
                state = []
                continue
            j = m.end()
            # skip options and a test name
            while j < len(text) and text[j] in ' \t':
                j += 1
            if key.startswith('do_'):
                # name token (may be -db db2 name)
                rest = text[j:j + 200]
                mm = re.match(r'(-\w+\s+\S+\s+)*(\S+)\s+', rest)
                if not mm:
                    continue
                j += mm.end()
            if j >= len(text) or text[j] != '{':
                continue
            body, end = _brace_block(text, j)
            if not body or '$' in body:
                continue
            stmts = split_sql(body)
            if not stmts:
                continue
            yield name, list(state[-200:]), stmts
            state += [s for s in stmts if re.match(r'\s*(CREATE|INSERT|UPDATE|DELETE|DROP|ALTER|REPLACE|PRAGMA|BEGIN|COMMIT|WITH)', s, re.I)
                      and not re.match(r'\s*(SELECT)', s, re.I)]


# ------------------------------------------------------------- psql files ----
def psql_statements(path):
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    lines = [l for l in text.split('\n') if not l.lstrip().startswith('\\')]
    text = '\n'.join(lines)
    if '$$' in text:
        # keep only the parts outside dollar quotes
        text = re.sub(r'\$\$.*?\$\$', "''", text, flags=re.S)
    out, cur, q = [], [], False
    for t in tokens(text):
        cur.append(t[1])
        if t[0] == 'op' and t[1] == ';':
            st = ''.join(cur).strip()
            if st and st != ';':
                out.append(st.rstrip(';').strip())
            cur = []
    return out


# ------------------------------------------------------ mysqltest files ----
def mysqltest_statements(path):
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    out, cur = [], []
    delimiter = ';'
    for line in text.split('\n'):
        s = line.strip()
        if not cur and (not s or s.startswith('#') or s.startswith('--')):
            continue
        low = s.lower()
        if not cur and low.startswith('delimiter'):
            delimiter = s.split(None, 1)[1].strip() if len(s.split()) > 1 else ';'
            continue
        if delimiter != ';':
            continue
        if not cur and re.match(r'(let|eval|if|while|echo|source|connect|connection|disconnect|error|disable_|enable_|replace_|sleep|send|reap|exit|perl|end|}|vertical_results|horizontal_results|query_vertical|sorted_result|move_file|remove_file|write_file|cat_file|exec|system|die|skip|inc|dec)\b', low):
            continue
        cur.append(line)
        if s.endswith(';'):
            st = '\n'.join(cur).strip()
            out.append(st[:-1].strip())
            cur = []
    return out


# ------------------------------------------------------- sqllogictest ----
_SLT_HEAD = re.compile(r'^(statement|query)\b(.*)$')


def slt_records(path):
    """Yield (kind, header, sql) for each record of a sqllogictest file
    (DuckDB test/sql, CockroachDB logictest): the SQL runs from the line after
    'statement ...' / 'query ...' to '----' or a blank line. Records inside
    loop / foreach / repeat blocks use variables and are skipped; 'restart'
    and 'load' reset the file's state (kind 'reset')."""
    try:
        lines = open(path, errors='replace').read().split('\n')
    except OSError:
        return
    i, depth = 0, 0
    while i < len(lines):
        ln = lines[i].rstrip()
        w = ln.split()
        if w and w[0] in ('loop', 'foreach', 'concurrentloop', 'concurrentforeach', 'repeat'):
            depth += 1
        elif w and w[0] in ('endloop', 'endrepeat', 'endforeach'):
            depth = max(0, depth - 1)
        elif w and w[0] in ('restart', 'load', 'reconnect', 'reset'):
            yield ('reset', ln, '')
        m = _SLT_HEAD.match(ln)
        if not m:
            i += 1
            continue
        j = i + 1
        body = []
        while j < len(lines) and lines[j].strip() and lines[j].strip() != '----':
            body.append(lines[j])
            j += 1
        while j < len(lines) and lines[j].strip():          # skip expected output
            j += 1
        sql = '\n'.join(body).strip().rstrip(';')
        if depth == 0 and sql and '${' not in sql and not sql.startswith(('\\', '.')):
            yield (m.group(1), m.group(2).strip(), sql)
        i = j + 1


class Deduper:
    """At most `per_shape` sites per (function, position, kind, literal shape)
    and `per_key` per (function, position, kind): diversity before volume."""

    def __init__(self, per_key=6, per_shape=1):
        self.k, self.s, self.per_key, self.per_shape = {}, {}, per_key, per_shape

    def take(self, site):
        k = site.key()
        k0 = k[:3]
        if self.s.get(k, 0) >= self.per_shape or self.k.get(k0, 0) >= self.per_key:
            return False
        self.s[k] = self.s.get(k, 0) + 1
        self.k[k0] = self.k.get(k0, 0) + 1
        return True
