"""TDengine adapter (servers/tdengine.sh starts its two containers).

A program (a list of statements) goes to the engine's own REST gateway, taosadapter, one statement per
request (POST /rest/sql/<database>, account root). The reply is JSON: column types from `column_meta`, numbers
as the gateway wrote them (the tokens are kept as text, so a BIGINT UNSIGNED of 2^64 - 1 arrives exact),
strings as strings, NULL as null. Why REST and not the native connector: no client library on the host, typed
results, exact integers, and the engine's client library, which evaluates constant expressions itself, stays
in a process of the engine's own (a statement that corrupts its heap kills a gateway, not the harness).

  isolation   REST requests share no session: there is no current database, no session setting. `USE x` is
              checked on the server and then kept by the adapter for the rest of the program. Programs without
              USE run in the database `wbt` (the slots' own tables, named by the prober).
  prefix      TDengine has no transaction to roll back, and CREATE DATABASE takes two seconds. A program whose
              first k statements are those of the thread's previous program is not rebuilt from the start when
              everything the previous program ran after those k statements only read (SELECT, SHOW, DESCRIBE,
              EXPLAIN, USE): the state is what replaying them would give. Any write, error of the transport,
              timeout or server restart ends the reuse.
  gateways    One taosadapter per worker thread, each in a loop inside the container that starts it again when
              it exits (gw-loop.sh below). The image's entrypoint runs taosd only (TAOS_DISABLE_ADAPTER=1).
  time limit  20 s per statement on the client. TDengine has no statement time limit of its own, so a statement
              that times out is looked up in SHOW QUERIES by the request id and stopped with KILL QUERY; if it
              stays, the worker's gateway is killed and starts again.
  memory      The engine has a per-query memory limit only with its query memory pool, which the image turns
              off (TAOS_QUERY_USE_MEMORY_POOL=0); it is left off. The container has 10 GB (engine.sh). A reply
              over 16 MB is an error answer (as the ClickHouse adapter's max_result_bytes).
  crash       A request that loses its connection: the adapter waits until the gateway answers again and asks
              what died: the container restarted (taosd died; its data is on tmpfs, so every database is
              gone), or the gateway has a new process id (it died), or neither (a transport fault; the program
              is run again). After a death the program is run once more, alone; it is a `crash` observation
              only if the same kind of death happens again (the rule of the MonetDB adapter), so
              probes in flight when another probe killed the server are not blamed.
  settings    A program that changes a server-wide variable (ALTER ALL DNODES, ALTER DNODE, ALTER LOCAL) runs
              on a second server (container collider-tdengine-cfg), one program at a time, so that no setting slot
              can change the server the other probes run on.
"""
import hashlib
import json
import os
import re
import subprocess
import threading
import time

import requests

from ..core import Obs

# the host directory whose log/ and log-cfg/ the two containers mount at /var/log/taos (docker/tdengine/engine.sh)
BUILD = os.environ.get('COLLIDER_TDENGINE_HOME', os.path.abspath('tdengine-home'))
GW_PORT = 7041
GW_LOOP = r'''#!/bin/bash
# One REST gateway (taosadapter), started again whenever it exits. $1 = index. Written by Collider's TDengine adapter.
k=$1; port=$((7041 + k)); d=/var/log/taos
while true; do
  taosadapter --port $port --instanceId $((100 + k)) >> $d/gw-$k.out 2>&1 &
  pid=$!; echo $pid > $d/gw-$k.pid
  wait $pid; rc=$?
  echo "$(date -u +%FT%T.%3NZ) pid $pid exit $rc" >> $d/gw-$k.exits
  sleep 0.2
done
'''

_NUM = re.compile(r'^((TINYINT|SMALLINT|INT|BIGINT)( UNSIGNED)?|FLOAT|DOUBLE|DECIMAL(\(\d+, ?\d+\))?)$')
_STR = {'VARCHAR', 'NCHAR', 'VARBINARY', 'BINARY'}
_USE = re.compile(r'^\s*USE\s+`?(\w+)`?\s*;?\s*$', re.I)
_READS = re.compile(r'^\s*\(?\s*(SELECT|SHOW|DESCRIBE|DESC|EXPLAIN|USE)\b', re.I)
# server-wide variables: such a program runs on the second server
SETTING = re.compile(r'^\s*ALTER\s+(ALL\s+DNODES|DNODE\s+\d+|LOCAL)\b', re.I)
# statements that change the server for every probe (nodes, accounts, running queries and transactions, the
# cluster's layout): never run. A refusal is an error answer for that statement.
SERVER_WIDE = re.compile(r'^\s*((CREATE|DROP|ALTER)\s+(DNODE|MNODE|QNODE|SNODE|BNODE|ANODE|XNODE|USER|ROLE|CLUSTER|'
                         r'ENCRYPT_KEY|TOKEN|MOUNT)\b|KILL\b|BALANCE\b|REDISTRIBUTE\b|SPLIT\b|RESTORE\b|'
                         r'GRANT\b|REVOKE\b|ALTER\s+CLUSTER\b|ROLLBACK\s+DATABASE\b|CREATE\s+ENCRYPT_KEY\b)', re.I)
_LEFTOVER = re.compile(r'^w[vh]?\d+_t$')
_RFC3339 = re.compile(r'^(\d{4}-\d\d-\d\d)T(\d\d:\d\d:\d\d(?:\.\d+)?)Z$')


def kind_of(typ):
    """num | str | other for a type name of column_meta."""
    t = (typ or '').upper()
    return 'num' if _NUM.match(t) else 'str' if t in _STR else 'other'


def render(v, typ, kind):
    """Like engines._render_py: numbers bare, everything else single-quoted with '' escaping, NULL as NULL, a
    value over 1 MB as its length and hash. A TIMESTAMP is written as the engine's shell and its SQL write
    it, '2020-01-01 00:00:01.000' (the gateway sends the same UTC instant as '2020-01-01T00:00:01.000Z')."""
    if v is None:
        return 'NULL'
    if kind == 'num':
        v = v if isinstance(v, str) else str(v)
        if typ in ('DOUBLE', 'FLOAT'):
            # The gateway writes a double in its shortest digits without an exponent below 1e21 (2^63 as
            # 9223372036854776000), which reads as an integer; the package's comparison knows a float by its
            # point or exponent. The same double as Python writes it: 9.223372036854776e+18
            try:
                v = repr(float(v))
            except ValueError:
                pass
        return v
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if not isinstance(v, str):
        v = _json_text(v)                            # a JSON value
    elif typ == 'TIMESTAMP':
        m = _RFC3339.match(v)
        if m:
            v = m.group(1) + ' ' + m.group(2)
    if len(v) > (1 << 20):
        return "'<%d chars sha1:%s>'" % (len(v), hashlib.sha1(v.encode('utf-8', 'replace')).hexdigest()[:16])
    return "'" + v.replace("'", "''") + "'"


class _Tok(str):
    """A number of the reply, kept as the text the gateway wrote."""


def _json_text(v):
    if isinstance(v, _Tok):
        return str(v)
    if isinstance(v, dict):
        return '{' + ','.join('%s:%s' % (json.dumps(k), _json_text(x)) for k, x in sorted(v.items())) + '}'
    if isinstance(v, list):
        return '[' + ','.join(_json_text(x) for x in v) + ']'
    return json.dumps(v)


class _Lost(Exception):
    """The connection to the gateway broke under a statement."""


class _TimedOut(Exception):
    pass


class _TooLarge(Exception):
    pass


def _docker(*args, timeout=60):
    return subprocess.run(('docker',) + args, capture_output=True, text=True, timeout=timeout)


class Server:
    """One container: taosd, and `n` gateways started here."""

    def __init__(self, container, logdir, n, init, log):
        self.container, self.logdir, self.n, self.init, self.log = container, logdir, n, list(init), log
        self.lock = threading.RLock()          # (re)starting gateways
        self.serial = threading.Lock()         # the second server: one program at a time
        self.rerun = threading.Lock()          # reruns after a death, one at a time
        self.epoch = 0                         # +1 per restart of the container: all state is gone
        self.started = self.ip = None
        self.gw_pid = {}
        self.server_restarts = 0
        self.gateway_deaths = 0
        self._next = 0
        self._tl = threading.local()

    # ---- the container -------------------------------------------------------------------------------
    def inspect(self):
        r = _docker('inspect', '-f', '{{.State.StartedAt}}|{{.State.Running}}|'
                    '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}', self.container)
        if r.returncode != 0:
            return None, '', False
        st, running, ip = (r.stdout.strip().split('|') + ['', ''])[:3]
        return st, ip, running == 'true'

    def url(self, k, db=''):
        return 'http://%s:%d/rest/sql%s' % (self.ip, GW_PORT + k, '/' + db if db else '')

    def _raw(self, k, sql, timeout=5):
        r = requests.post(self.url(k), data=sql.encode('utf-8'), auth=('root', 'taosdata'), timeout=timeout)
        return r.json()

    def _answers(self, k):
        try:
            j = self._raw(k, 'select server_status()', timeout=3)
            return j.get('code') == 0
        except Exception:
            return False

    def _pid(self, k):
        try:
            return open(os.path.join(self.logdir, 'gw-%d.pid' % k)).read().strip()
        except OSError:
            return ''

    def ensure(self, wait=240):
        """Container running, every gateway answering, the default database there. Called at the start and
        whenever a gateway stops answering; notices a restart of the container (a new taosd)."""
        with self.lock:
            t0 = time.time()
            while True:
                st, ip, running = self.inspect()
                if running and ip:
                    break
                if time.time() - t0 > wait:
                    raise RuntimeError('container %s is not running' % self.container)
                time.sleep(1)
            if st != self.started:
                if self.started is not None:
                    self.epoch += 1
                    self.server_restarts += 1
                    self.log('%s: the container restarted (taosd died): started %s, was %s'
                             % (self.container, st, self.started))
                self.started, self.ip = st, ip
            path = os.path.join(self.logdir, 'gw-loop.sh')
            if not os.path.exists(path) or open(path).read() != GW_LOOP:
                with open(path + '.new', 'w') as fh:
                    fh.write(GW_LOOP)
                os.replace(path + '.new', path)
            while True:
                r = _docker('exec', self.container, 'pgrep', '-fa', 'gw-loop.sh')
                have = {int(m.group(1)) for m in re.finditer(r'gw-loop\.sh (\d+)\s*$', r.stdout, re.M)}
                for k in range(self.n):
                    if k not in have:
                        _docker('exec', '-d', self.container, 'bash', '/var/log/taos/gw-loop.sh', str(k))
                deadline = time.time() + 30
                ok = False
                while time.time() < deadline:
                    if all(self._answers(k) for k in range(self.n)):
                        ok = True
                        break
                    if self.inspect()[0] != self.started:
                        break                          # restarted again while we waited
                    time.sleep(0.5)
                if ok:
                    break
                st, ip, running = self.inspect()
                if st != self.started and running and ip:
                    self.epoch += 1
                    self.server_restarts += 1
                    self.started, self.ip = st, ip
                if time.time() - t0 > wait:
                    raise RuntimeError('gateways of %s do not answer' % self.container)
                time.sleep(1)
            for k in range(self.n):
                self.gw_pid[k] = self._pid(k)
            for st in self.init:
                j = self._raw(0, st, timeout=60)
                if j.get('code') != 0:
                    raise RuntimeError('%s: %s: %s' % (self.container, st, j))

    def gateway(self):
        """This thread's gateway: threads take them in turn, so a pool of at most n threads shares none."""
        k = getattr(self._tl, 'k', None)
        if k is None:
            with self.lock:
                k = self._tl.k = self._next % self.n
                self._next += 1
        return k

    def kill_gateway(self, k):
        _docker('exec', self.container, 'bash', '-c', 'kill -9 $(cat /var/log/taos/gw-%d.pid)' % k)

    def what_died(self, k, epoch0):
        """After a lost connection: wait until gateway k answers, then 'server', 'gateway' or None."""
        t0 = time.time()
        while not self._answers(k):
            st, ip, running = self.inspect()
            if st != self.started or not running:
                self.ensure()
            elif time.time() - t0 > 20:
                self.ensure()                    # the loop itself is gone: start it again
            if time.time() - t0 > 300:
                raise RuntimeError('gateway %d of %s does not come back' % (k, self.container))
            time.sleep(0.2)
        with self.lock:
            if self.inspect()[0] != self.started:
                self.ensure()
            if self.epoch != epoch0:
                return 'server'
            pid = self._pid(k)
            if pid != self.gw_pid.get(k):
                self.gw_pid[k] = pid
                self.gateway_deaths += 1
                return 'gateway'
        return None


class TDengine:
    family = 'tdengine'
    # an integer literal above 2^63 - 1 is a BIGINT UNSIGNED (SELECT 18446744073709551615 has that type)
    UNSIGNED64 = True

    def __init__(self, name='tdengine', container='collider-tdengine', cfg_container='collider-tdengine-cfg', gateways=16,
                 timeout=20, database='wbt', max_result=1 << 24, log=print):
        self.name, self.timeout, self.database, self.max_result = name, timeout, database, max_result
        self.log = log
        init = ['CREATE DATABASE IF NOT EXISTS %s VGROUPS 1 KEEP 36500' % database]
        self.main = Server(container, os.path.join(BUILD, 'log'), gateways, init, log)
        self.cfg = Server(cfg_container, os.path.join(BUILD, 'log-cfg'), 1, init, log)
        self.gateways = gateways
        self._tl = threading.local()
        self._lock = threading.Lock()
        self._req = 0
        self.stats = {'programs': 0, 'statements': 0, 'prefix_reused': 0, 'timeouts': 0, 'killed_queries': 0,
                      'killed_gateways': 0, 'transport_retries': 0, 'deaths_not_repeated': 0, 'crashes': 0,
                      'refused': 0}
        self.crash_log = []
        for srv in (self.main, self.cfg):
            srv.ensure()
            self._drop_leftovers(srv)

    def _drop_leftovers(self, srv):
        j = srv._raw(0, 'show databases', timeout=30)
        for (n,) in j.get('data', []):
            if _LEFTOVER.match(n):
                srv._raw(0, 'drop database if exists `%s`' % n, timeout=60)

    def _count(self, key):
        with self._lock:
            self.stats[key] += 1

    def version(self):
        return self.run(['select server_version()']).scalar().strip("'")

    # ---- one statement ------------------------------------------------------------------------------
    def _session(self):
        s = getattr(self._tl, 's', None)
        if s is None:
            s = self._tl.s = requests.Session()
            s.auth = ('root', 'taosdata')
        return s

    def _req_id(self):
        with self._lock:
            self._req += 1
            return ((os.getpid() & 0x7fffff) << 32) | (self._req & 0xffffffff)

    def _post(self, srv, k, db, sql):
        """-> the reply as a dict. Raises _Lost, _TimedOut or _TooLarge."""
        rid = self._req_id()
        self._count('statements')
        try:
            r = self._session().post(srv.url(k, db), params={'req_id': str(rid)}, data=sql.encode('utf-8'),
                                     timeout=(10, self.timeout), stream=True)
            buf, size = [], 0
            t0 = time.time()
            for chunk in r.iter_content(1 << 16):
                buf.append(chunk)
                size += len(chunk)
                if size > self.max_result:
                    r.close()
                    self._stop(srv, k, rid)
                    raise _TooLarge()
                if time.time() - t0 > self.timeout:
                    r.close()
                    raise requests.exceptions.ReadTimeout()
            text = b''.join(buf).decode('utf-8', 'replace')
        except (requests.exceptions.ReadTimeout, requests.exceptions.ConnectTimeout):
            self._tl.s = None
            self._stop(srv, k, rid)
            raise _TimedOut()
        except (requests.exceptions.ConnectionError, requests.exceptions.ChunkedEncodingError) as e:
            self._tl.s = None
            raise _Lost('%s: %s' % (type(e).__name__, str(e)[:80]))
        try:
            return json.loads(text, parse_int=_Tok, parse_float=_Tok)
        except ValueError:
            # the gateway answered with something that is not JSON (an HTTP error page)
            return {'code': '-1', 'desc': 'gateway: HTTP %s %s' % (r.status_code, text[:80].replace('\n', ' '))}

    def _stop(self, srv, k, rid):
        """Stop the statement of request `rid` on the server; if it stays, kill the worker's gateway."""
        try:
            for _ in range(10):
                j = srv._raw(k, 'show queries', timeout=5)
                ids = [r[0] for r in j.get('data', []) if str(r[1]) == str(rid)]
                if not ids:
                    return
                for kid in ids:
                    srv._raw(k, "kill query '%s'" % kid, timeout=5)
                if _ == 0:
                    self._count('killed_queries')
                time.sleep(0.5)
        except Exception:
            pass
        self._count('killed_gateways')
        srv.kill_gateway(k)
        srv.what_died(k, srv.epoch)

    # ---- one program ------------------------------------------------------------------------------
    def _run_once(self, srv, prog):
        """-> (Obs, death). death: None, or 'server' / 'gateway' when the program lost its connection and
        that process had died."""
        k = srv.gateway()
        epoch0 = srv.epoch
        memos = getattr(self._tl, 'memo', None)
        if memos is None:
            memos = self._tl.memo = {}
        memo = memos.get(srv.container)
        # the statements of the previous program that this one starts with, if nothing was written after them
        skip, db = 0, self.database
        if memo and memo['epoch'] == epoch0:
            done = memo['done']
            c = 0
            while c < len(done) and c < len(prog) - 1 and done[c][0] == prog[c]:
                c += 1
            if c and all(_READS.match(s) for s, _ in done[c:]):
                skip, db = c, done[c - 1][1]
                self._count('prefix_reused')
        done = list(memo['done'][:skip]) if skip else []
        memos[srv.container] = None                  # set again below, unless the program is lost
        outs, rows, types = [], [], []
        n = len(prog)
        for i in range(skip, n):
            s = prog[i].strip()
            st = 'setup_err' if i < n - 1 else 'err'
            if SERVER_WIDE.match(s) or (SETTING.match(s) and srv is self.main):
                self._count('refused')
                memos[srv.container] = {'epoch': epoch0, 'done': done}
                return Obs(st, err='not run: the statement changes the server for every probe', outs=outs,
                           failed_at=i, nstmts=n), None
            m = _USE.match(s)
            try:
                j = self._post(srv, k, '' if m else db, s.rstrip().rstrip(';'))
            except _TimedOut:
                self._count('timeouts')
                return Obs('timeout', err='no answer in %d s' % self.timeout, outs=outs, failed_at=i, nstmts=n), None
            except _TooLarge:
                return Obs(st, err='result over %d bytes' % self.max_result, outs=outs, failed_at=i, nstmts=n), None
            except _Lost as e:
                death = srv.what_died(k, epoch0)
                o = Obs('lost', err=str(e), outs=outs, failed_at=i, nstmts=n)
                return o, death or 'transport'
            if str(j.get('code')) != '0':
                memos[srv.container] = {'epoch': epoch0, 'done': done}    # a refused statement changes nothing
                return Obs(st, err=str(j.get('desc') or 'error').splitlines()[0][:120] if j.get('desc') else 'error',
                           outs=outs, failed_at=i, nstmts=n), None
            if m:
                db = m.group(1)
            meta = j.get('column_meta') or []
            types = [kind_of(c[1]) for c in meta]
            if len(meta) == 1 and meta[0][0] == 'affected_rows' and not _READS.match(s):
                rows = []                             # a statement that returns nothing
            else:
                rows = [tuple(render(v, c[1], t) for v, c, t in zip(r, meta, types)) for r in j.get('data') or []]
            outs.append('\n'.join(','.join(r) for r in rows))
            done.append((prog[i], db))
        memos[srv.container] = {'epoch': epoch0, 'done': done}
        return Obs('ok', rows=rows, outs=outs, nstmts=n, types=types), None

    def run(self, stmts, fresh=False, fixture=()):
        prog = list(fixture) + list(stmts)
        self._count('programs')
        if any(SETTING.match(s) for s in prog):
            with self.cfg.serial:
                return self._run(self.cfg, prog)
        return self._run(self.main, prog)

    def _run(self, srv, prog):
        o, death = self._run_once(srv, prog)
        if death == 'transport':                      # nothing died: once more
            self._count('transport_retries')
            o, death = self._run_once(srv, prog)
        if not death:
            return o
        if death == 'transport':
            st = 'setup_err' if o.failed_at < len(prog) - 1 else 'err'
            return Obs(st, err='connection lost twice, nothing died: ' + o.err, outs=o.outs, failed_at=o.failed_at,
                       nstmts=len(prog))
        # the server or this worker's gateway died while the program ran: run it once more, alone
        with srv.rerun:
            o2, death2 = self._run_once(srv, prog)
            if death2 == 'transport':
                o2, death2 = self._run_once(srv, prog)
        if not death2 or death2 == 'transport':
            self._count('deaths_not_repeated')
            if death2 == 'transport':
                st = 'setup_err' if o2.failed_at < len(prog) - 1 else 'err'
                return Obs(st, err='connection lost: ' + o2.err, outs=o2.outs, failed_at=o2.failed_at, nstmts=len(prog))
            return o2
        self._count('crashes')
        what = 'taosd' if death2 == 'server' else 'the gateway (taosadapter, the client library)'
        stmt = prog[o2.failed_at] if 0 <= o2.failed_at < len(prog) else ''
        self.crash_log.append({'died': death2, 'first': death, 'statement': stmt[:2000], 'program': prog[-6:],
                               'time': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())})
        self.log('tdengine: %s died twice under one program, recorded as a crash: %s'
                 % (what, stmt[:200].replace('\n', ' ')))
        return Obs('crash', err='%s died twice under this statement (first death: %s): %s' % (what, death, o2.err),
                   outs=o2.outs, failed_at=o2.failed_at, nstmts=len(prog))
