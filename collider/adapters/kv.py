"""Adapter for LevelDB and RocksDB, through a driver process (drivers/kv: kvdrv.cc, build.sh).

One driver process (drivers/kv/kvdrv.cc) runs one program in its own, fresh directory and is removed with it,
so a probe never sees state left by another probe, and a crash of the library ends only that process. The
observation is the answer of the last statement, as in the SQL adapters:

  ok          the last statement answered; one row, numbers bare and text in single quotes
  err         the last statement returned a status that is not OK (or the driver refused its size)
  setup_err   an earlier statement did
  crash       the process died on a signal (SIGSEGV, or SIGABRT from an exception that left the library)
  timeout     the program ran longer than the timeout

For an option probe (optset / optopen) the driver prints the whole option string of the result; the row is
the value of the probed option in it.
"""
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time

from ..core import Obs, unquote

MARK = '@@WBT@@'
_LOG_LOCK = threading.Lock()
# the drivers that drivers/kv/build.sh writes
BIN = os.environ.get('COLLIDER_KV_BIN', os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__)))), 'drivers', 'kv', 'bin'))
_INT = re.compile(r'^-?\d+$')


def split_top(s, sep=';'):
    """Split an option string on separators that are not inside braces."""
    out, depth, cur = [], 0, []
    for ch in s:
        if ch == '{':
            depth += 1
        elif ch == '}':
            depth -= 1
        if ch == sep and depth == 0:
            out.append(''.join(cur))
            cur = []
        else:
            cur.append(ch)
    if cur:
        out.append(''.join(cur))
    return [x for x in out if x.strip()]


def parse_opts(s):
    """'a=1;b={c=2;d=3;};' -> {'a': '1', 'b': {'c': '2', 'd': '3'}}"""
    d = {}
    for item in split_top(s):
        k, _, v = item.partition('=')
        k, v = k.strip(), v.strip()
        if v.startswith('{') and v.endswith('}'):
            inner = v[1:-1]
            d[k] = parse_opts(inner) if '=' in inner else inner
        else:
            d[k] = v
    return d


def assignment(path, value='{v}'):
    """('a', 'b', 'c') -> 'a={b={c=<value>;};}'"""
    s = '%s=%s' % (path[-1], value)
    for name in reversed(path[:-1]):
        s = '%s={%s;}' % (name, s)
    return s


def path_of(assign):
    """'a={b={c=5;};}' -> ['a', 'b', 'c']"""
    path, rest = [], assign
    while True:
        k, _, v = rest.partition('=')
        path.append(k.strip())
        v = v.strip()
        if v.startswith('{'):
            rest = v[1:]
        else:
            return path


class KV:
    family = 'kv'
    UNSIGNED64 = True              # both libraries have size_t and uint64_t fields

    def __init__(self, name, binary=None, workdir=os.path.join(tempfile.gettempdir(), 'collider-kv'), timeout=900,
                 opt_timeout=60,
                 opt_aslimit_gb=16):
        self.name = name
        self.binary = binary or os.path.join(BIN, 'kv_' + name)
        self.workdir = os.path.join(workdir, '%s-%d' % (name, os.getpid()))
        os.makedirs(self.workdir, exist_ok=True)
        self.timeout, self.opt_timeout, self.opt_aslimit_gb = timeout, opt_timeout, opt_aslimit_gb

    def version(self):
        return unquote(self.run(['version']).scalar())

    def run(self, stmts, fixture=(), fresh=False):
        t0 = time.time()
        o = self._run(stmts, fixture)
        secs = time.time() - t0
        # optional log of slow or failed programs (KV_PROBE_LOG=path): what a record cannot tell, such as
        # which programs timed out. Written after the observation is made; it changes nothing.
        path = os.environ.get('KV_PROBE_LOG')
        if path and (secs >= 60 or o.status in ('timeout', 'crash')):
            with _LOG_LOCK, open(path, 'a') as fh:
                fh.write('%s\t%s\t%.0f\t%s\t%s\t%s\n' % (time.strftime('%H:%M:%S'), self.name, secs, o.status,
                                                          o.err[:60], ' ; '.join(list(fixture) + list(stmts))))
        return o

    def _run(self, stmts, fixture=()):
        stmts = [s.strip() for s in list(fixture) + list(stmts)]
        heads = [s.split(' ', 1)[0] for s in stmts]
        light = any(h in ('optlist', 'optset', 'optopen', 'load') for h in heads)
        d = tempfile.mkdtemp(prefix='p', dir=self.workdir)
        args = [self.binary, os.path.join(d, 'db')]
        if light:
            args.append('--aslimit-gb=%d' % self.opt_aslimit_gb)
        try:
            r = subprocess.run(args, input='\n'.join(stmts) + '\n', capture_output=True, text=True,
                               errors='replace', timeout=self.opt_timeout if light else self.timeout)
        except subprocess.TimeoutExpired:
            return Obs('timeout', err='timeout', nstmts=len(stmts))
        finally:
            shutil.rmtree(d, ignore_errors=True)
        segs = r.stdout.split(MARK + '\n')
        answers = [s.rstrip('\n') for s in segs[:len(segs) - 1]]
        if r.returncode < 0:
            tail = (r.stderr or '').strip().splitlines()[-1:] or ['']
            return Obs('crash', err=('signal %d at statement %d (%s) %s' % (
                -r.returncode, len(answers), heads[len(answers)] if len(answers) < len(heads) else '?',
                tail[0]))[:160], outs=answers, nstmts=len(stmts))
        bad = next((i for i, a in enumerate(answers) if a.startswith('ERR')), None)
        if bad is None and len(answers) < len(stmts):
            bad = len(answers)                               # the driver ended without an answer
        if bad is not None:
            msg = answers[bad].split('\t', 1)[1] if bad < len(answers) and '\t' in answers[bad] else \
                'driver exit %d: %s' % (r.returncode, (r.stderr or '').strip()[:80])
            return Obs('setup_err' if bad < len(stmts) - 1 else 'err', err=msg[:160], outs=answers,
                       failed_at=bad, nstmts=len(stmts))
        cols = answers[-1].split('\t')[1:] if answers else []
        if heads[-1] in ('optset', 'optopen'):
            path = path_of(stmts[-1].split(' ', 2)[2])
            node = parse_opts(unquote(cols[0]) or '')
            for name in path:
                node = node.get(name) if isinstance(node, dict) else None
            if node is None or isinstance(node, dict):
                return Obs('err', err='harness: option %s is not in the read-back' % '.'.join(path),
                           outs=answers, failed_at=len(stmts) - 1, nstmts=len(stmts))
            cols = [node if _INT.match(node) else "'%s'" % node.replace("'", "''")]
        types = ['num' if _INT.match(c) else 'str' if c.startswith("'") else 'other' for c in cols]
        return Obs('ok', rows=[tuple(cols)] if cols else [], outs=answers, nstmts=len(stmts), types=types)

    def cleanup(self):
        shutil.rmtree(self.workdir, ignore_errors=True)
