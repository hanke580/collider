"""Elasticsearch (ES|QL) adapter (servers/elasticsearch.sh starts its two nodes).

The package asks an engine object for `name`, `family`, `version()` and
`run(statements, fixture=...) -> core.Obs`. Here a statement is one of two things.

  An ES|QL query, as text:

      ROW x = SUBSTRING("abcdefghij", {v}, 3)

  It is sent to `POST /_query` as {"query": text}. `{v}` is the slot's value and `{t}`, `{t2}`,
  `{t3}` are index names; the package's Prober substitutes both before the text reaches this adapter.

  A request of the adapter's own, as a JSON object (an ES|QL query never starts with a brace):

      {"@esql": "FROM {t} | WHERE c == ?", "params": [{v}]}      a query with parameters
      {"@rest": "PUT /{t}", "body": {...}}                        a REST call (fixtures, settings)
      {"@rest": "POST /{t}/_bulk?refresh=true", "ndjson": [...]}  a bulk request, one object per line

  Keys that begin with "@" are read by the adapter and not sent:

      "@server"  "b": the second node (cluster settings are set there, away from the other probes)
      "@pick"    list of keys into the JSON reply: the one value of the answer
      "@count"   true on a query: the answer is its number of rows (what a result-size setting changes;
                 which rows an unsorted query returns, and in what order, is not defined)
      "@ok"      HTTP statuses besides 2xx that are not an error (404 when an index to delete is absent)
      "@quiet"   true: run, ignore the outcome (restoring a setting after reading it)
      "@once"    true on a fixture's first statement: the fixture is read-only data, applied once

How an answer is rendered:

  values     as the SQL adapters render theirs: integers as digits, a double as the server wrote it
             in its JSON, strings quoted, null as NULL, a multi-value as [a, b, c]; a string of more
             than 1 MiB as its length and hash. The kind of each column (num | str | other) comes from
             the column types of the reply.
  rejection  an HTTP error is `err` (`setup_err` when it is not the last statement of the program).
  warned     ES|QL does not fail a query when an expression fails for a row: the value is null and
  null       the reply carries Warning headers ("evaluation of [...] failed, treating result as
             null", then the exception). A reply with such a warning is rendered as a rejection:
             status `err`, text "warned null: <exception>". A warned null is the engine saying no to
             the value; the package's checks treat an error as a legal answer to a large value and never
             as a value that can collide with another. Every warning of the reply is kept on the
             observation (`obs.warnings`). Warnings that do not come from an evaluation (the notice
             "No limit defined, adding default limit of [1000]", a shadowed field) do not change
             the status and are not compared.
  time       the client gives up after `timeout` seconds and closes the connection; Elasticsearch
             cancels a query whose client went away (checked; a task that is still there is
             cancelled by its X-Opaque-Id). The observation is `timeout`.
  crash      the node no longer answers, or it answers HTTP 500 (an internal error of the engine,
             as a panic is for the DataFusion adapter). When the node dies, every request in flight
             fails. Each of them waits for docker's restart and is then sent again with no other
             request running; `crash` is recorded only for a statement that takes the node down alone.
             A node can also stop answering without its process ending (after an out-of-memory error
             the JVM may hang while it exits). So a request that times out asks the node for its
             front page; if that gets no answer either, the node counts as down, and if it is not
             back after a minute the adapter restarts its own container. The statements that were in
             flight when a node went down are kept (`node_deaths`).
"""
import hashlib
import http.client
import json
import os
import re
import socket
import subprocess
import threading
import time
import urllib.parse

from ..core import Obs

LIMIT = 1 << 20
NUM_TYPES = {'integer', 'long', 'unsigned_long', 'double', 'float', 'half_float', 'scaled_float', 'short', 'byte',
             'counter_integer', 'counter_long', 'counter_double'}
STR_TYPES = {'keyword', 'text', 'semantic_text'}
# a warning that an evaluation raised: the value it comes with is not a silent answer
EVAL_WARNING = re.compile(r'(evaluation of \[.*\] failed, treating result as (null|false)|'
                          r'warnings during evaluation of \[)', re.S)
NOTICE = re.compile(r'^No limit defined, adding default limit of \[\d+\]$')
_CONN_ERRORS = (ConnectionError, http.client.RemoteDisconnected, http.client.IncompleteRead,
                http.client.BadStatusLine, http.client.CannotSendRequest, http.client.ResponseNotReady,
                BrokenPipeError)


class FloatText(str):
    """A double of the reply, kept as the server wrote it."""


def _q(s):
    return "'" + s.replace("'", "''") + "'"


def _digest(s):
    return "'<%d chars sha1:%s>'" % (len(s), hashlib.sha1(s.encode('utf-8', 'replace')).hexdigest()[:16])


def render(v):
    """One value as text, in the conventions of the SQL adapters (engines.py)."""
    if v is None:
        return 'NULL'
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if isinstance(v, FloatText):
        return str(v)
    if isinstance(v, int):
        return str(v)
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, str):
        return _digest(v) if len(v) > LIMIT else _q(v)
    if isinstance(v, (list, tuple)):
        t = '[' + ', '.join(render(x) for x in v) + ']'
    elif isinstance(v, dict):
        t = '{' + ', '.join('%s: %s' % (k, render(x)) for k, x in v.items()) + '}'
    else:
        t = '%s(%s)' % (type(v).__name__, v)
    return _digest(t) if len(t) > LIMIT else t


def kind_of(coltype):
    return 'num' if coltype in NUM_TYPES else 'str' if coltype in STR_TYPES else 'other'


def decode_warning(h):
    """The text of one Warning header: 299 Elasticsearch-<version>-<hash> "<text>"."""
    a, b = h.find('"'), h.rfind('"')
    t = h[a + 1:b] if 0 <= a < b else h
    t = re.sub(r'\\(.)', r'\1', t)
    try:
        return urllib.parse.unquote(t, errors='strict')
    except Exception:
        return t


class _Gate:
    """Many requests at a time, or one request alone (the check of who crashed the node)."""

    def __init__(self):
        self._c = threading.Condition()
        self._shared = 0
        self._excl = False

    def shared(self):
        return _Hold(self, False)

    def exclusive(self):
        return _Hold(self, True)


class _Hold:
    def __init__(self, gate, excl):
        self.g, self.excl = gate, excl

    def __enter__(self):
        g = self.g
        with g._c:
            if self.excl:
                while g._excl or g._shared:
                    g._c.wait()
                g._excl = True
            else:
                while g._excl:
                    g._c.wait()
                g._shared += 1

    def __exit__(self, *a):
        g = self.g
        with g._c:
            if self.excl:
                g._excl = False
            else:
                g._shared -= 1
            g._c.notify_all()


class NodeDown(Exception):
    pass


class EsqlEng:
    family = 'elasticsearch'
    # ES|QL has an unsigned 64-bit type: an integer literal in [2^63, 2^64) is an unsigned_long
    UNSIGNED64 = True

    def __init__(self, name='elasticsearch', port=35701, port_b=35704, timeout=10, host='127.0.0.1',
                 container='collider-elasticsearch', container_b='collider-elasticsearch-b'):
        self.name, self.timeout, self.host = name, timeout, host
        self.ports = {'a': port, 'b': port_b}
        self.containers = {'a': container, 'b': container_b}     # restarted with docker when a node hangs
        self._inflight = {}                      # thread -> (time, node, statement) of the request it waits for
        self._tl = threading.local()
        self._once = set()
        self._once_lock = threading.Lock()
        self._block = threading.RLock()          # one program at a time on node b
        self._gates = {'a': _Gate(), 'b': _Gate()}
        self._recover_lock = threading.Lock()
        self._n = 0
        self._n_lock = threading.Lock()
        self.counts = {}                         # outcome of every statement sent: ok, err, warned null, ...
        self.crashes = []                        # (time, node, statement) of every recorded crash
        self.node_deaths = []                    # (time, node, statements in flight) each time a node was down
        self.after_restart = None                # called with the node's letter once it answers again

    # ------------------------------------------------------------------ transport ---
    def _conn(self, which, fresh=False):
        key = 'c_' + which
        c = getattr(self._tl, key, None)
        if c is None or fresh:
            if c is not None:
                try:
                    c.close()
                except Exception:
                    pass
            c = http.client.HTTPConnection(self.host, self.ports[which], timeout=self.timeout)
            setattr(self._tl, key, c)
        return c

    def _drop(self, which):
        c = getattr(self._tl, 'c_' + which, None)
        if c is not None:
            try:
                c.close()
            except Exception:
                pass
            setattr(self._tl, 'c_' + which, None)

    def _http(self, which, method, path, body=None, ctype='application/json', opaque=None, timeout=None):
        """-> (status, body text, [warnings]). Raises socket.timeout, or a connection error."""
        c = self._conn(which)
        if c.sock is not None:
            c.sock.settimeout(timeout or self.timeout)
        else:
            c.timeout = timeout or self.timeout
        headers = {'Content-Type': ctype, 'Accept': 'application/json'}
        if opaque:
            headers['X-Opaque-Id'] = opaque
        data = body.encode('utf-8') if isinstance(body, str) else body
        try:
            c.request(method, path, body=data, headers=headers)
            r = c.getresponse()
            text = r.read().decode('utf-8', 'replace')
        except Exception:
            self._drop(which)
            raise
        warnings = [decode_warning(h) for h in (r.msg.get_all('Warning') or [])]
        if r.getheader('Connection', '').lower() == 'close':
            self._drop(which)
        return r.status, text, warnings

    def _alive(self, which, tries=3):
        for i in range(tries):
            try:
                c = http.client.HTTPConnection(self.host, self.ports[which], timeout=4)
                c.request('GET', '/')
                r = c.getresponse()
                r.read()
                c.close()
                if r.status == 200:
                    return True
            except Exception:
                pass
            if i + 1 < tries:
                time.sleep(1.5)
        return False

    def _recover(self, which, wait=600, grace=60):
        """After the node went down: wait for docker's restart (--restart always) and for its shards.
        A node that hangs instead of ending is restarted after `grace` seconds (docker restart of its
        container)."""
        with self._recover_lock:
            if self._alive(which, tries=1):
                return True
            self.node_deaths.append((time.time(), which,
                                     [x[2] for x in list(self._inflight.values()) if x[1] == which]))
            t0, forced = time.time(), False
            while time.time() - t0 < wait:
                if self._alive(which, tries=1):
                    try:
                        c = http.client.HTTPConnection(self.host, self.ports[which], timeout=60)
                        c.request('GET', '/_cluster/health?wait_for_status=yellow&wait_for_no_initializing_shards=true'
                                         '&timeout=50s')
                        c.getresponse().read()
                        c.close()
                    except Exception:
                        pass
                    with self._once_lock:
                        self._once.clear()      # transient settings and unflushed fixtures may be gone
                    if self.after_restart:
                        try:
                            self.after_restart(which)
                        except Exception:
                            pass
                    return True
                if not forced and time.time() - t0 > grace and self.containers.get(which):
                    forced = True
                    try:
                        subprocess.run(['docker', 'restart', '-t', '10', self.containers[which]],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=180)
                    except Exception:
                        pass
                time.sleep(3)
            return False

    def _cancel(self, which, opaque):
        """A query whose client gave up is cancelled by the server; make sure of it."""
        try:
            c = http.client.HTTPConnection(self.host, self.ports[which], timeout=5)
            c.request('GET', '/_tasks?actions=indices:data/read/esql*&detailed=false')
            r = json.loads(c.getresponse().read())
            for node in (r.get('nodes') or {}).values():
                for tid, t in (node.get('tasks') or {}).items():
                    if (t.get('headers') or {}).get('X-Opaque-Id') == opaque:
                        c.request('POST', '/_tasks/%s/_cancel' % tid)
                        c.getresponse().read()
            c.close()
        except Exception:
            pass

    def _send(self, which, method, path, body, ctype='application/json', label=''):
        """One request, with the time limit and the crash rule.
        -> ('http', status, text, warnings) | ('timeout', msg) | ('crash', msg) | ('conn', msg)"""
        with self._n_lock:
            self._n += 1
            opaque = 'wbt-%d-%d' % (os.getpid(), self._n)
        me = threading.get_ident()
        self._inflight[me] = (time.time(), which, (label or '%s %s' % (method, path))[:600])
        try:
            return self._send1(which, method, path, body, ctype, opaque)
        finally:
            self._inflight.pop(me, None)

    def _send1(self, which, method, path, body, ctype, opaque):
        gate = self._gates[which]

        def once():
            return ('http',) + self._http(which, method, path, body, ctype, opaque)

        def timed_out():
            """The request got no answer in time. -> a timeout observation if the node is there, else None."""
            if self._alive(which):
                self._cancel(which, opaque)
                return ('timeout', 'no answer in %d s' % self.timeout)
            return None
        first = ''
        for attempt in (1, 2):
            try:
                with gate.shared():
                    return once()
            except socket.timeout:
                r = timed_out()
                if r:
                    return r
                first = 'no answer, and none to GET /'
                break                                  # the node hangs: it is down
            except _CONN_ERRORS + (OSError,) as ex:
                first = '%s: %s' % (type(ex).__name__, str(ex)[:60])
                if not self._alive(which):
                    break                              # the node is gone
                if attempt == 2:
                    return ('conn', first)             # twice, with the node there: not a stale socket
        # the node is down. Wait for it, then send the statement again with nothing else running
        if not self._recover(which):
            return ('conn', 'node %s did not come back: %s' % (which, first))
        with gate.exclusive():
            try:
                return once()
            except socket.timeout:
                r = timed_out()
                if r:
                    return ('timeout', r[1] + ' (alone, after a restart)')
                msg = 'no answer, and none to GET /'
            except _CONN_ERRORS + (OSError,) as ex:
                msg = '%s: %s' % (type(ex).__name__, str(ex)[:60])
                if self._alive(which):
                    return ('conn', msg)
            self._recover(which)
            return ('crash', 'node %s went down under this statement, twice, the second time alone: %s' % (which, msg))

    # ----------------------------------------------------------------- one statement ---
    def _statement(self, text):
        """-> ('ok', rows, kinds, warnings) | ('err' | 'timeout' | 'crash', message, warnings)"""
        t = text.strip()
        opts, which = {}, 'a'
        if t.startswith('{'):
            try:
                req = json.loads(t)
            except Exception as ex:
                return ('err', 'client: unparseable statement: %s' % str(ex)[:80], [])
            opts = {k: req.pop(k) for k in list(req) if k.startswith('@')}
            which = opts.get('@server', 'a')
            if '@rest' in opts:
                return self._rest(which, opts, req)
            if '@esql' not in opts:
                return ('err', 'client: not a statement of this adapter', [])
            body = dict(req, query=opts['@esql'])
        else:
            body = {'query': t.rstrip(';') if not re.match(r'(?is)\s*SET\b', t) else t}
        r = self._send(which, 'POST', '/_query', json.dumps(body), label=body['query'])
        if r[0] != 'http':
            if r[0] == 'crash':
                self.crashes.append((time.time(), which, text[:400]))
            return (r[0] if r[0] != 'conn' else 'err', ('connection: ' if r[0] == 'conn' else '') + r[1], [])
        status, raw, warnings = r[1], r[2], r[3]
        if status == 500:
            self.crashes.append((time.time(), which, text[:400]))
            return ('crash', 'HTTP 500: ' + self._error_text(raw), warnings)
        if status != 200:
            return ('err', self._error_text(raw), warnings)
        try:
            doc = json.loads(raw, parse_float=FloatText)
        except Exception as ex:
            return ('err', 'client: answer not decodable: %s' % str(ex)[:80], warnings)
        failed = [w for w in warnings if EVAL_WARNING.search(w)]
        if failed:
            why = [w for w in warnings if not EVAL_WARNING.search(w) and not NOTICE.match(w)]
            return ('err', 'warned null: ' + re.sub(r'^Line \d+:\d+: ', '', (why or failed)[0]), warnings)
        cols = doc.get('columns') or []
        kinds = [kind_of(c.get('type')) for c in cols]
        if doc.get('is_partial'):
            return ('err', 'partial result', warnings)
        if opts.get('@count'):
            return ('ok', [(str(len(doc.get('values') or [])),)], ['num'], warnings)
        rows = [tuple(render(v) for v in row) for row in (doc.get('values') or [])]
        return ('ok', rows, kinds, warnings)

    @staticmethod
    def _error_text(raw):
        try:
            e = json.loads(raw).get('error')
            if isinstance(e, dict):
                root = (e.get('root_cause') or [{}])[0]
                msg = '%s: %s' % (e.get('type') or root.get('type'), e.get('reason') or root.get('reason'))
            else:
                msg = str(e)
        except Exception:
            msg = raw
        return ' '.join(msg.split())[:200] or 'error'

    def _rest(self, which, opts, req):
        method, _, path = opts['@rest'].partition(' ')
        if 'ndjson' in req:
            body = ''.join(json.dumps(x) + '\n' for x in req['ndjson'])
            ctype = 'application/x-ndjson'
        elif 'body' in req:
            body, ctype = json.dumps(req['body']), 'application/json'
        else:
            body, ctype = None, 'application/json'
        r = self._send(which, method, path, body, ctype)
        if method == 'DELETE':                    # an index that is dropped takes its once-only fixture with it
            name = path.strip('/').split('/')[0].split('?')[0]
            with self._once_lock:
                self._once = {k for k in self._once if ('DELETE /%s"' % name) not in k}
        if r[0] != 'http':
            return (r[0] if r[0] != 'conn' else 'err', ('connection: ' if r[0] == 'conn' else '') + r[1], [])
        status, raw, warnings = r[1], r[2], r[3]
        if status == 500:
            return ('err', 'HTTP 500 (REST): ' + self._error_text(raw), warnings)
        if not (200 <= status < 300 or status in (opts.get('@ok') or ())):
            return ('err', 'HTTP %d: %s' % (status, self._error_text(raw)), warnings)
        try:
            doc = json.loads(raw, parse_float=FloatText) if raw.strip() else {}
        except Exception:
            doc = {}
        if isinstance(doc, dict) and doc.get('errors') is True:          # a bulk request with a failed item
            for it in doc.get('items') or []:
                e = next(iter(it.values())).get('error')
                if e:
                    return ('err', 'bulk: %s: %s' % (e.get('type'), ' '.join(str(e.get('reason')).split())[:160]),
                            warnings)
            return ('err', 'bulk: errors', warnings)
        if '@pick' in opts:
            cur = doc
            for k in opts['@pick']:
                cur = cur.get(k) if isinstance(cur, dict) else None
            if cur is None:
                return ('ok', [('MISSING',)], [''], warnings)
            # a setting comes back as text; a text that is a number is rendered as the number
            if isinstance(cur, str) and re.fullmatch(r'-?\d+', cur):
                return ('ok', [(cur,)], ['num'], warnings)
            return ('ok', [(render(cur),)], ['num' if isinstance(cur, (int, FloatText)) and not isinstance(cur, bool)
                                             else 'str' if isinstance(cur, str) else 'other'], warnings)
        return ('ok', [], [], warnings)

    # ----------------------------------------------------------------------- a program ---
    def run(self, stmts, fresh=False, fixture=()):
        fixture, stmts = list(fixture), list(stmts)
        if any('"@server": "b"' in s for s in fixture + stmts):
            with self._block:
                return self._run(fixture, stmts)
        return self._run(fixture, stmts)

    def _run(self, fixture, stmts):
        if fixture and '"@once": true' in fixture[0]:
            key = '\n'.join(fixture)
            with self._once_lock:
                done = key in self._once
            if not done:
                fo = self._exec(fixture, all_setup=True)
                if not fo.ok:
                    return fo
                with self._once_lock:
                    self._once.add(key)
            fixture = []
        return self._exec(fixture + stmts)

    def _exec(self, stmts, all_setup=False):
        outs, allw = [], []
        last = Obs('ok', rows=[], nstmts=len(stmts))
        last.warnings = []
        tail = max([i for i, s in enumerate(stmts) if '"@quiet": true' not in s] or [len(stmts) - 1])
        for i, st in enumerate(stmts):
            r = self._statement(st)
            k = 'warned null' if r[0] == 'err' and r[1].startswith('warned null') else r[0]
            self.counts[k] = self.counts.get(k, 0) + 1          # a diagnostic; a lost update does not matter
            quiet = '"@quiet": true' in st
            if quiet:
                if r[0] == 'crash':
                    o = Obs('crash', err=r[1][:200], outs=outs, failed_at=i, nstmts=len(stmts))
                    o.warnings = allw
                    return o
                continue
            if r[0] != 'ok':
                status = r[0]
                if status == 'err' and (i < tail or all_setup):
                    status = 'setup_err'
                for rest in stmts[i + 1:]:          # what follows a failure and only restores state still runs
                    if '"@quiet": true' in rest:
                        self._statement(rest)
                o = Obs(status, err=r[1][:200], outs=outs, failed_at=i, nstmts=len(stmts))
                o.warnings = allw + list(r[2])
                return o
            rows, kinds = r[1], r[2]
            allw += [w for w in r[3] if not NOTICE.match(w)]
            outs.append('\n'.join(','.join(x) for x in rows))
            last = Obs('ok', rows=rows, outs=outs, nstmts=len(stmts), types=kinds)
            last.warnings = list(allw)
        return last

    def version(self):
        st, raw = self._rest_raw('a', 'GET', '/')
        v = json.loads(raw)['version']
        return '%s (build %s, %s%s)' % (v['number'], v['build_hash'][:12], v['build_date'][:10],
                                        ', snapshot' if v.get('build_snapshot') else '')

    def _rest_raw(self, which, method, path, body=None, ctype='application/json', timeout=None, tries=6):
        """A REST call for the builder, resilient to a brief outage: on a timeout or a dropped connection it
        waits for the node (recovering it if it is down) and tries again. -> (status, body text)."""
        last = ''
        for i in range(tries):
            try:
                st, raw, _ = self._http(which, method, path, body, ctype, timeout=timeout)
                return st, raw
            except (socket.timeout,) + _CONN_ERRORS + (OSError,) as ex:
                last = '%s: %s' % (type(ex).__name__, str(ex)[:80])
                if not self._alive(which):
                    self._recover(which)
                else:
                    time.sleep(2)
        raise RuntimeError('REST %s %s on node %s failed after %d tries: %s' % (method, path, which, tries, last))

    def rest(self, method, path, body=None, which='a', ndjson=None, timeout=None):
        """A REST call for the builder (loading the suite's data sets). -> (status, parsed JSON or text)"""
        if ndjson is not None:
            st, raw = self._rest_raw(which, method, path, ndjson, 'application/x-ndjson', timeout=timeout)
        else:
            st, raw = self._rest_raw(which, method, path, json.dumps(body) if body is not None else None,
                                     timeout=timeout)
        try:
            return st, json.loads(raw) if raw.strip() else {}
        except Exception:
            return st, raw
