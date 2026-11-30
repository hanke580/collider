"""Test-suite source for MongoDB.

The server's tests (jstests) are JavaScript programs, not statements, so the package's SQL harvester does not
apply. This one takes what can be evaluated on its own: an object literal {$op: ...}, $op an
aggregation expression operator the server recognizes, whose text is plain data. The literal is read
by a small parser of JavaScript data syntax (unquoted keys, both quote styles, comments, NumberLong(),
NumberInt(), NumberDecimal(), ISODate(), new Date(), ObjectId(), regular expressions). Anything else
in it (a variable, a function call, an operator between values) drops the expression, and so does a
string that begins with "$" (a field path or a variable): there is no document to read it from.

Every integer literal in an operator's argument is then a slot, by the rule of the SQL builders: the
expression with that literal replaced by {v}, the slot named after the innermost operator that holds
the literal and its position in that operator's argument (the index of a positional argument, the
key of a named one). The three base values are the literal and its two successors, as in the SQL
harvest. A JavaScript number with an integral value is taken as an integer and sent as one (the
shell would send a double); a number with a fraction stays a double and is not a slot. At most 6
slots are kept per operator and position. A slot is kept only if the server answers at the three
base values with at least two different answers (the liveness rule of the catalog source; it drops
the query-language forms such as {$or: [{a: 1}]}, which the pattern also matches and which are
constant as expressions), and gives the same answer twice.
"""
import datetime
import json
import os
import re
from concurrent.futures import ThreadPoolExecutor

from ..core import Slot

from . import mongodb as S

PER_KEY = 6
LIMIT = 5000


class Reject(Exception):
    pass


class Int:
    def __init__(self, v, wrap=None):
        self.v, self.wrap = v, wrap


class Raw:
    def __init__(self, text):
        self.text = text


class Obj:
    def __init__(self, items):
        self.items = items


_IDENT = re.compile(r'[A-Za-z_$][\w$]*')
_NUM = re.compile(r'[-+]?(?:0[xX][0-9a-fA-F]+|(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)')


def _iso(text):
    t = text.strip()
    for fmt in ('%Y-%m-%dT%H:%M:%S.%fZ', '%Y-%m-%dT%H:%M:%SZ', '%Y-%m-%dT%H:%MZ', '%Y-%m-%d',
                '%Y-%m-%dT%H:%M:%S.%f', '%Y-%m-%dT%H:%M:%S', '%Y%m%dT%H%M%SZ', '%Y-%m-%d %H:%M:%S'):
        try:
            d = datetime.datetime.strptime(t, fmt)
        except ValueError:
            continue
        if not 1 <= d.year <= 9999:
            raise Reject('date')
        return d.strftime('%Y-%m-%dT%H:%M:%S.') + '%03dZ' % (d.microsecond // 1000)
    raise Reject('date format')


class Parser:
    def __init__(self, s, i):
        self.s, self.i = s, i

    def ws(self):
        s = self.s
        while self.i < len(s):
            c = s[self.i]
            if c in ' \t\r\n':
                self.i += 1
            elif s.startswith('//', self.i):
                j = s.find('\n', self.i)
                self.i = len(s) if j < 0 else j
            elif s.startswith('/*', self.i):
                j = s.find('*/', self.i)
                if j < 0:
                    raise Reject('comment')
                self.i = j + 2
            else:
                return

    def peek(self):
        self.ws()
        if self.i >= len(self.s):
            raise Reject('end')
        return self.s[self.i]

    def string(self):
        q = self.s[self.i]
        j, out = self.i + 1, []
        s = self.s
        while j < len(s):
            c = s[j]
            if c == '\\':
                if j + 1 >= len(s):
                    raise Reject('escape')
                e = s[j + 1]
                if e in 'nrtbfv0':
                    out.append({'n': '\n', 'r': '\r', 't': '\t', 'b': '\b', 'f': '\f', 'v': '\v', '0': '\0'}[e])
                    j += 2
                elif e == 'u' and re.match(r'[0-9a-fA-F]{4}', s[j + 2:j + 6]):
                    out.append(chr(int(s[j + 2:j + 6], 16)))
                    j += 6
                elif e == 'x' and re.match(r'[0-9a-fA-F]{2}', s[j + 2:j + 4]):
                    out.append(chr(int(s[j + 2:j + 4], 16)))
                    j += 4
                elif e == '\n':
                    j += 2
                else:
                    out.append(e)
                    j += 2
            elif c == q:
                self.i = j + 1
                return ''.join(out)
            elif c == '\n' and q != '`':
                raise Reject('newline in string')
            elif q == '`' and s.startswith('${', j):
                raise Reject('template')
            else:
                out.append(c)
                j += 1
        raise Reject('string')

    def number(self):
        m = _NUM.match(self.s, self.i)
        if not m:
            raise Reject('number')
        t = m.group()
        self.i = m.end()
        if self.i < len(self.s) and (self.s[self.i].isalnum() or self.s[self.i] in '_$'):
            raise Reject('number suffix')
        body = t.lstrip('+-')
        if body[:2].lower() == '0x':
            v = int(body, 16) * (-1 if t.startswith('-') else 1)
            return Int(v)
        if re.fullmatch(r'\d+', body):
            if len(body) > 1 and body[0] == '0':
                raise Reject('octal')
            return Int(int(t))
        f = float(t)
        if f == int(f) and abs(f) < 2 ** 53 and 'e' not in t.lower() and re.fullmatch(r'\d+\.0*', body):
            return Int(int(f))            # 5.0 written as an integral number
        return f

    def regex(self):
        s, j = self.s, self.i + 1
        out, cls = [], False
        while j < len(s):
            c = s[j]
            if c == '\\' and j + 1 < len(s):
                out.append(s[j:j + 2])
                j += 2
                continue
            if c == '\n':
                raise Reject('regex')
            if c == '[':
                cls = True
            elif c == ']':
                cls = False
            elif c == '/' and not cls:
                m = re.compile(r'[a-z]*').match(s, j + 1)
                self.i = m.end()
                return Raw(json.dumps({'$regularExpression': {'pattern': ''.join(out), 'options': m.group()}}))
            out.append(c)
            j += 1
        raise Reject('regex')

    def after_value(self):
        """What follows a value inside a literal must close it or separate it."""
        if self.peek() not in ',]}':
            raise Reject('operator after value')

    def value(self, top=False):
        c = self.peek()
        if c == '{':
            v = self.obj()
        elif c == '[':
            v = self.arr()
        elif c in '"\'`':
            v = self.string()
        elif c in '-+.' or c.isdigit():
            if c in '-+' and not re.match(r'[-+]\s*(\d|\.\d)', self.s[self.i:self.i + 8]):
                raise Reject('sign')
            v = self.number()
        elif c == '/':
            v = self.regex()
        else:
            m = _IDENT.match(self.s, self.i)
            if not m:
                raise Reject('token')
            name = m.group()
            self.i = m.end()
            if name == 'new':
                self.ws()
                m = _IDENT.match(self.s, self.i)
                if not m:
                    raise Reject('new')
                name = m.group()
                self.i = m.end()
            if name in ('true', 'false', 'null'):
                v = {'true': True, 'false': False, 'null': None}[name]
            elif name in ('MinKey', 'MaxKey') and self.peek_raw() != '(':
                v = Raw(json.dumps({'$minKey' if name == 'MinKey' else '$maxKey': 1}))
            else:
                v = self.call(name)
        if not top:
            self.after_value()
        return v

    def peek_raw(self):
        self.ws()
        return self.s[self.i] if self.i < len(self.s) else ''

    def call(self, name):
        if self.peek_raw() != '(':
            raise Reject('identifier ' + name)
        self.i += 1
        args = []
        while True:
            if self.peek() == ')':
                self.i += 1
                break
            c = self.peek()
            if c in '"\'`':
                args.append(self.string())
            elif c in '-+.' or c.isdigit():
                args.append(self.number())
            else:
                raise Reject('call argument')
            if self.peek() == ',':
                self.i += 1
            elif self.peek() != ')':
                raise Reject('call')

        def num(a):
            if isinstance(a, Int):
                return a.v
            if isinstance(a, str) and re.fullmatch(r'[-+]?\d+', a.strip()):
                return int(a)
            raise Reject('number argument')
        if name in ('NumberLong', 'NumberInt') and len(args) == 1:
            return Int(num(args[0]), '$numberLong' if name == 'NumberLong' else '$numberInt')
        if name == 'NumberDecimal' and len(args) == 1:
            a = args[0]
            return Raw(json.dumps({'$numberDecimal': str(a.v) if isinstance(a, Int) else str(a)}))
        if name in ('ISODate', 'Date') and len(args) == 1 and isinstance(args[0], str):
            return Raw(json.dumps({'$date': _iso(args[0])}))
        if name == 'Date' and len(args) == 1 and isinstance(args[0], Int):
            return Raw(json.dumps({'$date': {'$numberLong': str(args[0].v)}}))
        if name == 'ObjectId' and len(args) == 1 and isinstance(args[0], str) and \
                re.fullmatch(r'[0-9a-fA-F]{24}', args[0]):
            return Raw(json.dumps({'$oid': args[0]}))
        if name == 'Timestamp' and len(args) == 2 and all(isinstance(a, Int) for a in args):
            return Raw(json.dumps({'$timestamp': {'t': args[0].v, 'i': args[1].v}}))
        if name in ('MinKey', 'MaxKey') and not args:
            return Raw(json.dumps({'$minKey' if name == 'MinKey' else '$maxKey': 1}))
        raise Reject('call ' + name)

    def obj(self):
        self.i += 1
        items = []
        while True:
            c = self.peek()
            if c == '}':
                self.i += 1
                return Obj(items)
            if c in '"\'':
                k = self.string()
            else:
                m = _IDENT.match(self.s, self.i) or re.compile(r'\d+').match(self.s, self.i)
                if not m:
                    raise Reject('key')
                k = m.group()
                self.i = m.end()
            if self.peek() != ':':
                raise Reject('shorthand or computed key')
            self.i += 1
            items.append((k, self.value()))
            if self.peek() == ',':
                self.i += 1

    def arr(self):
        self.i += 1
        out = []
        while True:
            if self.peek() == ']':
                self.i += 1
                return out
            out.append(self.value())
            if self.peek() == ',':
                self.i += 1


def ser(node, target=None):
    if isinstance(node, Int):
        if node is target:
            return '{v}'
        if node.wrap:
            return json.dumps({node.wrap: str(node.v)})
        return str(node.v)
    if isinstance(node, Raw):
        return node.text
    if isinstance(node, Obj):
        return '{' + ', '.join(json.dumps(k) + ': ' + ser(v, target) for k, v in node.items) + '}'
    if isinstance(node, list):
        return '[' + ', '.join(ser(v, target) for v in node) + ']'
    if isinstance(node, float):
        if node != node or node in (float('inf'), float('-inf')):
            raise Reject('non-finite')
        return repr(node)
    return json.dumps(node)


def sites(node, ops):
    """(Int node, innermost operator, position) for every integer literal in an operator's argument."""
    out = []

    def walk(n, op, path):
        if isinstance(n, Int):
            if op is not None:
                out.append((n, op, path[0] if len(path) == 1 else '.'.join(str(p) for p in path)))
        elif isinstance(n, Obj):
            if len(n.items) == 1 and n.items[0][0] in ops:
                k, v = n.items[0]
                if isinstance(v, list):
                    for i, x in enumerate(v):
                        walk(x, k, [i])
                elif isinstance(v, Obj) and not (len(v.items) == 1 and v.items[0][0] in ops):
                    for kk, x in v.items:
                        walk(x, k, [kk])
                else:
                    walk(v, k, [0])
            else:
                for kk, x in n.items:
                    if kk.startswith('$') and kk not in ops:
                        raise Reject('unknown $key ' + kk)
                    walk(x, op, path + [kk])
        elif isinstance(n, list):
            for i, x in enumerate(n):
                walk(x, op, path + [i])
        elif isinstance(n, str):
            if n.startswith('$'):
                raise Reject('field path')
    walk(node, None, [])
    return out


def expressions(text, ops):
    """Outermost self-contained {$op: ...} literals of a file: (tree, start offset)."""
    out, end = [], 0
    for m in re.finditer(r'\{\s*["\']?(\$[A-Za-z]\w*)["\']?\s*:', text):
        if m.start() < end or m.group(1) not in ops:
            continue
        p = Parser(text, m.start())
        try:
            tree = p.value(top=True)
        except (Reject, IndexError):
            continue
        end = p.i
        out.append((tree, m.start()))
    return out


def harvest_slots(eng, testdir, ops, log=print, workers=16):
    ops = set(ops)
    cands, seen = [], set()
    nfiles = nexpr = 0
    for sub in ('aggregation', 'core'):
        for root, _, files in sorted(os.walk(os.path.join(testdir, sub))):
            for name in sorted(files):
                if not name.endswith('.js'):
                    continue
                path = os.path.join(root, name)
                try:
                    text = open(path, encoding='utf-8', errors='replace').read()
                except OSError:
                    continue
                nfiles += 1
                for tree, _ in expressions(text, ops):
                    try:
                        ss = sites(tree, ops)
                        for node, op, pos in ss:
                            tmpl = ser(tree, node)
                            if tmpl in seen or len(tmpl) > 4000:
                                continue
                            seen.add(tmpl)
                            cands.append((op, pos, node.v, tmpl, os.path.relpath(path, testdir)))
                    except Reject:
                        continue
                    nexpr += 1
    log('  jstests: %d files, %d self-contained expressions, %d integer literals' % (nfiles, nexpr, len(cands)))

    def check(c):
        op, pos, k, tmpl, rel = c
        if not -2 ** 62 < k < 2 ** 62:
            return None
        q = S.expr_query(tmpl)
        obs = []
        for b in (k, k + 1, k + 2):
            obs.append(eng.run([q.replace('{v}', str(b))]))
            if not obs[-1].ok:
                return None
        if not S.live(obs):
            return None                      # the answer does not depend on the literal
        if S._is_array(obs[0]):
            q = S.expr_query(tmpl, True)
        return q if S._stable(eng, q) else None
    with ThreadPoolExecutor(workers) as ex:
        qs = list(ex.map(check, cands))
    out, per = [], {}
    for c, q in zip(cands, qs):
        if q is None:
            continue
        op, pos, k, tmpl, rel = c
        key = (op, str(pos))
        if per.get(key, 0) >= PER_KEY:
            continue
        per[key] = per.get(key, 0) + 1
        out.append(Slot('mongodb', 'function', op, q, small=(k, k + 1, k + 2), pos=pos, source='harvest:' + rel,
                        meta={'kind': 'int', 'oracles': ['wrap', 'monotonic'], 'call': tmpl}))
        if len(out) >= LIMIT:
            break
    log('  live on the server: %d of %d; kept (at most %d per operator and position): %d' % (
        sum(q is not None for q in qs), len(cands), PER_KEY, len(out)))
    return out
