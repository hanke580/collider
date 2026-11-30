"""CrateDB adapter (servers/cratedb.sh starts its server).

CrateDB is reached over its HTTP endpoint (/_sql), its native interface and the one its documentation's
examples run through: the answer carries CrateDB's own type id for every column (`?types`; over the PostgreSQL
protocol an `ip` is a varchar and an object is json) and its own error code and message. A value is kept as the
server wrote it: a number is the JSON token, untouched (1.0E10 stays 1.0E10); text is the string; an array or an
object is written back as compact JSON with the server's number tokens.

A *program* (a list of statements) never sees state left by another program:

  one read-only query      runs on the thread's session, in a schema that holds nothing
  anything else            runs on a session of its own (a new HTTP connection: session settings last as long as
                           the connection), in a schema of its own, which is dropped with everything in it when
                           the program ends (DROP SCHEMA ... CASCADE). CrateDB has no transactions to roll back.
                           If the program ends with a query, what the statements before it built is kept on
                           the thread, and the next program with the same statements before its final query
                           runs only that query (a slot's fixture is built once, not once per value).

CrateDB shows written rows to queries only after a refresh. After a statement that writes rows the adapter
refreshes the tables of the program's schema before the next statement runs, as CrateDB's own sqllogictest
runner does (SQLLogicITest.refreshTables, then dropRelations at the end).

Statements that reach outside the program's schema or session are not run; they answer with an error (REFUSE).

Limits. The server stops a statement after 10 s (`statement_timeout`, a node setting, so every session has it)
and an operation at 2 GiB (`memory.operation_limit`, likewise). The client gives up after 40 s. An answer over
16 MB is an error; one over 100,000 rows is kept as its row count and a hash.

Crash. A program whose connection is lost while the server restarts (the server's start time changes) is run
once more, alone, after the restart; it is recorded as a `crash` only if the server dies again under it, so the
probes in flight when another probe killed the server are not blamed (the rule of the MonetDB adapter).
"""
import hashlib
import json
import os
import re
import sys
import threading
import time

from ..core import Obs

# CrateDB type ids (io.crate.types.*Type.ID): byte, double, real, smallint, integer, bigint, numeric are numbers;
# text, json and character are text; the rest (boolean, ip, timestamps, date, interval, object, arrays, geo
# types, bit, ...) is neither. A timestamp arrives as epoch milliseconds: a JSON number, but not a quantity.
_NUM = {2, 6, 7, 8, 9, 10, 22}
_STR = {4, 26, 27}

# one read-only query: may share the thread's session
_QUERY = re.compile(r'^\s*\(?\s*(SELECT|WITH|VALUES)\b', re.I)
# statements that write rows: the schema's tables are refreshed before the next statement
_WRITES = re.compile(r'^\s*(INSERT|UPDATE|DELETE|CREATE\s+TABLE\b.*\bAS\b)', re.I | re.S)
# never run inside a probe: files and the network, other sessions, cluster-wide objects and settings, and
# anything that would put a relation outside the program's own schema
REFUSE = re.compile(r'''^\s*(?:
      (?:CREATE|DROP|ALTER)\s+(?:OR\s+REPLACE\s+)?(?:REPOSITORY|SNAPSHOT|PUBLICATION|SUBSCRIPTION|ANALYZER|USER|
                                                   ROLE|SERVER|FOREIGN|BLOB|SCHEMA|CLUSTER)\b
    | (?:COPY|RESTORE|GRANT|REVOKE|DENY|KILL)\b
    | (?:SET|RESET)\s+GLOBAL\b
    | SET\s+(?:SESSION\s+|LOCAL\s+)?(?:search_path|SESSION\s+AUTHORIZATION)\b
    | (?:CREATE\s+(?:TABLE|VIEW)(?:\s+IF\s+NOT\s+EXISTS)?|CREATE\s+OR\s+REPLACE\s+VIEW
        |ALTER\s+TABLE(?:\s+IF\s+EXISTS)?(?:\s+ONLY)?|DROP\s+(?:TABLE|VIEW)(?:\s+IF\s+EXISTS)?
        |INSERT\s+INTO|UPDATE|DELETE\s+FROM|REFRESH\s+TABLE|OPTIMIZE\s+TABLE)\s+(?:"[^"]+"|\w+)\s*\.\s*["\w]
    )''', re.I | re.X)
_NEEDS_DROP = re.compile(r'^\s*(CREATE|ALTER)\b', re.I)


class _Num(str):
    """A JSON number token, kept as the server wrote it."""
    __slots__ = ()


def _json(text):
    return json.loads(text, parse_float=_Num, parse_int=_Num, parse_constant=_Num)


def _nested(v):
    """An array or object as compact JSON, numbers as the server's own tokens."""
    if v is None:
        return 'null'
    if isinstance(v, _Num):
        return str(v)
    if v is True:
        return 'true'
    if v is False:
        return 'false'
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, list):
        return '[' + ','.join(_nested(x) for x in v) + ']'
    if isinstance(v, dict):
        return '{' + ','.join(json.dumps(k, ensure_ascii=False) + ':' + _nested(x) for k, x in v.items()) + '}'
    return str(v)


def _render(v):
    """Like the package's adapters: numbers bare, everything else single-quoted with '' escaping, NULL as NULL,
    a value over 1 MB as its length and hash."""
    if v is None:
        return 'NULL'
    if isinstance(v, _Num):
        return str(v)
    if v is True:
        return "'true'"
    if v is False:
        return "'false'"
    s = v if isinstance(v, str) else _nested(v)
    if len(s) > (1 << 20):
        return "'<%d chars sha1:%s>'" % (len(s), hashlib.sha1(s.encode('utf-8', 'replace')).hexdigest()[:16])
    return "'" + s.replace("'", "''") + "'"


def kind_of(t):
    """num | str | other for a CrateDB type id of an answer (`col_types`; an array is [100, inner])."""
    if isinstance(t, _Num):
        t = int(t)
    return 'num' if t in _NUM else 'str' if t in _STR else 'other'


class _Kept:
    """The state a program built before its final query, kept for the next program with the same statements."""
    __slots__ = ('prefix', 'sess', 'schema', 'outs', 'boot', 'drop', 'used', 'broken')

    def __init__(self, prefix, sess, schema, outs, boot, drop, used):
        self.prefix, self.sess, self.schema, self.outs, self.boot = prefix, sess, schema, outs, boot
        self.drop, self.used, self.broken = drop, used, False


class CrateDB:
    family = 'cratedb'
    KEEP = 2                       # program states kept per thread (0: every program builds its own)
    # no unsigned 64-bit type: an integer literal above 2^63 - 1 is a NUMERIC, so N + 2^64 is never the
    # unsigned pattern of a negative N
    UNSIGNED64 = False

    def __init__(self, name='cratedb', host='127.0.0.1', port=35200, timeout=40, max_bytes=1 << 24,
                 max_rows=100000, recover_wait=300):
        import requests  # noqa: F401
        self.name = name
        self.base = 'http://%s:%d/' % (host, port)
        self.url = self.base + '_sql?types'
        self.timeout, self.max_bytes, self.max_rows, self.recover_wait = timeout, max_bytes, max_rows, recover_wait
        self._tl = threading.local()
        self._lock = threading.Lock()
        self._rerun = threading.Lock()         # re-runs after a server restart, one at a time
        self._nthreads = 0
        self._all_kept = {}                    # every thread's kept program states, for flush()
        self.restarts_seen, self.crashes = 0, []
        self.outcomes = {}                     # how the statements of the probes ended (diagnostics, see count())
        self.unclean = []                      # schemas whose drop did not succeed: (schema, why), the first 50
        self.gave_up = []                      # statements the client gave up on after `timeout` s, the first 200
        self.boot = self._boot_wait()

    # ------------------------------------------------------------ sessions ---
    def _new_session(self, schema):
        import requests
        s = requests.Session()
        s.headers['Default-Schema'] = schema        # read when the server opens the session
        s.headers['Accept-Encoding'] = 'identity'
        return s

    def _thread(self):
        """(shared read-only session, name of the thread's own schema)."""
        tl = self._tl
        if getattr(tl, 'schema', None) is None:
            with self._lock:
                self._nthreads += 1
                k = self._nthreads
            tl.schema = 'wbt%dx%d' % (os.getpid(), k)
            tl.ro = None
            if not hasattr(tl, 'kept'):
                tl.kept, tl.spoiled, tl.tick = {}, set(), 0
        if tl.ro is None:
            tl.ro = self._new_session('wbt_nothing')
        return tl.ro, tl.schema

    def _drop_ro(self):
        ro = getattr(self._tl, 'ro', None)
        self._tl.ro = None
        if ro is not None:
            try:
                ro.close()
            except Exception:
                pass

    # ------------------------------------------------------- one statement ---
    def count(self, what, n=1):
        with self._lock:
            self.outcomes[what] = self.outcomes.get(what, 0) + n

    def _post(self, sess, sql):
        """(status, payload): ok -> (cols, col_types, rows); err/timeout -> message; lost -> message."""
        t0 = time.time()
        st, p = self._post1(sess, sql)
        if st == 'timeout' and p == 'client timeout':
            with self._lock:
                if len(self.gave_up) < 200:
                    self.gave_up.append((time.strftime('%H:%M:%S', time.gmtime(t0)), sql[:300]))
        self.count('client timeout' if st == 'timeout' and p == 'client timeout' else
                   'stopped by the server' if st == 'timeout' else
                   {'ok': 'answered', 'err': 'error', 'big': 'answer too large', 'lost': 'connection lost'}[st])
        return st, p

    def _post1(self, sess, sql):
        import requests
        try:
            r = sess.post(self.url, data=json.dumps({'stmt': sql}).encode('utf-8'),
                          headers={'Content-Type': 'application/json'}, timeout=(10, self.timeout), stream=True)
            body = r.raw.read(self.max_bytes + 1, decode_content=True)
            if len(body) > self.max_bytes:
                r.close()
                return 'big', 'result too large: over %d bytes' % self.max_bytes
            r.close()
        except requests.exceptions.Timeout:
            return 'timeout', 'client timeout'
        except (requests.exceptions.RequestException, OSError) as e:
            if 'timed out' in str(e).lower():
                return 'timeout', 'client timeout'
            return 'lost', '%s: %s' % (type(e).__name__, str(e)[:100])
        try:
            d = _json(body.decode('utf-8', 'replace'))
        except ValueError:
            return 'err', 'unreadable answer (HTTP %d): %s' % (r.status_code, body[:80].decode('utf-8', 'replace'))
        if r.status_code != 200 or 'error' in d:
            e = d.get('error') if isinstance(d, dict) else None
            msg = (e.get('message') if isinstance(e, dict) else None) or 'HTTP %d' % r.status_code
            msg = str(msg).strip().splitlines()[0] if str(msg).strip() else 'error'
            if 'statement_timeout' in msg:
                return 'timeout', msg[:120]
            return 'err', msg[:120]
        return 'ok', (d.get('cols') or [], d.get('col_types') or [], d.get('rows') or [])

    def _refresh(self, sess, schema):
        st, p = self._post(sess, "SELECT table_name FROM information_schema.tables WHERE table_schema = '%s' "
                                 "AND table_type = 'BASE TABLE'" % schema)
        if st != 'ok' or not p[2]:
            return st
        names = ', '.join('"%s"."%s"' % (schema, r[0].replace('"', '""')) for r in p[2])
        st, _ = self._post(sess, 'REFRESH TABLE ' + names)
        if st == 'err' and len(p[2]) > 1:           # a closed table among them: one by one
            for r in p[2]:
                st, _ = self._post(sess, 'REFRESH TABLE "%s"."%s"' % (schema, r[0].replace('"', '""')))
                if st in ('lost', 'timeout'):
                    return st
            st = 'ok'
        return st

    def _answer(self, cols, types, rows):
        kinds = [kind_of(t) if not isinstance(t, list) else 'other' for t in types]
        if not cols:
            return [], []                           # a statement without a result set
        if len(rows) > self.max_rows:
            head = repr(rows[:1000]).encode('utf-8', 'replace')
            return [("'<%d rows sha1:%s>'" % (len(rows), hashlib.sha1(head).hexdigest()[:16]),)], ['other']
        return [tuple(_render(v) for v in r) for r in rows], kinds

    # --------------------------------------------------------- one program ---
    def _nconn(self, sess):
        """How many connections the session has opened: more than one means the server saw a new session."""
        try:
            return sess.get_adapter(self.base).poolmanager.connection_from_url(self.base).num_connections
        except Exception:
            return 1

    def _run_alone(self, s):
        """One read-only query, on the thread's session."""
        ro, _ = self._thread()
        s = s.strip().rstrip(';').strip()
        st, p = self._post(ro, s)
        if st in ('lost', 'big') or (st == 'timeout' and p == 'client timeout'):
            self._drop_ro()                         # the rest of the answer was not read
        if st != 'ok':
            return Obs({'big': 'err'}.get(st, st), err=p, failed_at=0, nstmts=1)
        rows, types = self._answer(*p)
        return Obs('ok', rows=rows, outs=['\n'.join(','.join(r) for r in rows)], nstmts=1, types=types)

    def _end(self, sess, schema, drop, broken):
        """Drop the program's schema and close its session. False if the schema may still hold something."""
        clean = True
        if drop:
            if broken:
                try:
                    sess.close()
                except Exception:
                    pass
                sess = self._new_session(schema)
            st, p = self._post(sess, 'DROP SCHEMA IF EXISTS "%s" CASCADE' % schema)
            # after a statement the client gave up on, the server may still create what the statement asked for:
            # the schema's name is not used again even if the drop succeeded
            clean = st == 'ok' and not broken
            if st != 'ok':
                with self._lock:
                    if len(self.unclean) < 50:
                        self.unclean.append((schema, '%s: %s' % (st, p if st != 'ok' else '')))
                self.count('schema drop failed')
        try:
            sess.close()
        except Exception:
            pass
        return clean

    def _forget(self, k):
        """End a kept program state: its schema is dropped, its session closed."""
        kept = self._tl.kept
        if kept.get(k.schema) is k:
            del kept[k.schema]
        with self._lock:
            self._all_kept.pop(id(k), None)
        if not self._end(k.sess, k.schema, k.drop, k.broken):
            self._tl.spoiled.add(k.schema)

    def flush(self):
        """Drop every kept program state of every thread (called when no probe is running)."""
        with self._lock:
            ks, self._all_kept = list(self._all_kept.values()), {}
        for k in ks:
            self._end(k.sess, k.schema, k.drop, True)
        self.count('kept states dropped at the end of a run', len(ks))

    def _run_once(self, stmts):
        """A program of several statements, or of one that is not a query. If it ends with a query, the state
        that the statements before it built (schema, tables, session) is kept on the thread, and a later
        program with the same statements before its final query runs only that query on it: the fixture of a
        slot is built once, not once per value. Up to KEEP states per thread; a state is used again only if the
        server has not restarted and the session is the one that built it."""
        n = len(stmts)
        if n == 1 and _QUERY.match(stmts[0]):
            return self._run_alone(stmts[0])
        _, base = self._thread()
        tl = self._tl
        clean = [s.strip().rstrip(';').strip() for s in stmts]
        prefix, last = tuple(clean[:-1]), clean[-1]
        reusable = n >= 2 and bool(_QUERY.match(last)) and self.KEEP > 0
        if reusable:
            k = next((x for x in tl.kept.values() if x.prefix == prefix), None)
            if k is not None and k.boot != self.boot:
                self._forget(k)
                k = None
            if k is not None:
                tl.tick += 1
                k.used = tl.tick
                self.count('programs run on a kept state')
                st, p = self._post(k.sess, last)
                if st in ('lost', 'big') or (st == 'timeout' and p == 'client timeout') or self._nconn(k.sess) > 1:
                    k.broken = True
                    self._forget(k)
                    if st in ('ok', 'err', 'timeout') and p != 'client timeout':
                        st, p = 'lost', 'the session was reopened'
                if st == 'lost':
                    return Obs('lost', err=p, outs=list(k.outs), failed_at=n - 1, nstmts=n)
                if st != 'ok':
                    return Obs({'big': 'err'}.get(st, st), err=p, outs=list(k.outs), failed_at=n - 1, nstmts=n)
                rows, types = self._answer(*p)
                return Obs('ok', rows=rows, outs=k.outs + ['\n'.join(','.join(r) for r in rows)], nstmts=n,
                           types=types)
            # a schema for the state to keep: a free one of the thread's KEEP names, or the least recently used
            names = ['%sk%d' % (base, j) for j in range(self.KEEP)]
            free = [x for x in names if x not in tl.kept and x not in tl.spoiled]
            if free:
                schema = free[0]
            else:
                old = min(tl.kept.values(), key=lambda x: x.used) if tl.kept else None
                if old is None:
                    reusable, schema = False, base
                else:
                    schema = old.schema
                    self._forget(old)
                    if schema in tl.spoiled:
                        reusable, schema = False, base
        if not reusable:
            schema = base
        sess = self._new_session(schema)
        self.count('programs built')
        outs, last_rows, last_types = [], [], []
        dirty = drop = broken = keep = False
        try:
            for i, s in enumerate(clean):
                st_err = 'setup_err' if i < n - 1 else 'err'
                if REFUSE.match(s):
                    self.count('not run (refused)')
                    return Obs(st_err, err='not run inside a probe: ' + s[:60].replace('\n', ' '), outs=outs,
                               failed_at=i, nstmts=n)
                if dirty:
                    dirty = False
                    if self._refresh(sess, schema) == 'lost':
                        broken = True
                        return Obs('lost', err='connection lost in a refresh', outs=outs, failed_at=i, nstmts=n)
                if _NEEDS_DROP.match(s):
                    drop = True
                st, p = self._post(sess, s)
                if st in ('lost', 'big') or (st == 'timeout' and p == 'client timeout'):
                    broken = True                   # the rest of the answer was not read: the session is not reused
                elif self._nconn(sess) > 1:
                    broken = True                   # the connection was replaced: the session's settings are gone
                    st, p = 'lost', 'the session was reopened'
                # the statements before the final query all ran: the state can be kept, whatever the query answered
                keep = reusable and i == n - 1 and not broken
                if st == 'lost':
                    return Obs('lost', err=p, outs=outs, failed_at=i, nstmts=n)
                if st == 'timeout':
                    return Obs('timeout', err=p, outs=outs, failed_at=i, nstmts=n)
                if st in ('big', 'err'):
                    return Obs(st_err, err=p, outs=outs, failed_at=i, nstmts=n)
                last_rows, last_types = self._answer(*p)
                outs.append('\n'.join(','.join(r) for r in last_rows))
                if _WRITES.match(s):
                    dirty = True
            return Obs('ok', rows=last_rows, outs=outs, nstmts=n, types=last_types)
        finally:
            if keep:
                tl.tick += 1
                k = _Kept(prefix, sess, schema, outs[:n - 1], self.boot, drop, tl.tick)
                tl.kept[schema] = k
                with self._lock:
                    self._all_kept[id(k)] = k
            elif not self._end(sess, schema, drop, broken):
                if schema == base:
                    tl.schema = None                # not clean: the thread's next program gets a new schema
                else:
                    tl.spoiled.add(schema)

    def run(self, stmts, fresh=False, fixture=()):
        stmts = list(fixture) + list(stmts)
        if not stmts:
            return Obs('ok', nstmts=0)
        boot = self.boot
        o = self._run_once(stmts)
        if o.status != 'lost':
            return o
        self._drop_ro()
        now = self._boot_wait()
        st = 'setup_err' if o.failed_at < len(stmts) - 1 else 'err'
        if now is not None and now == boot:
            # the connection ended but the server did not restart (a kept-alive connection the server had
            # closed): once more; if it is lost again, an error answer
            o = self._run_once(stmts)
            if o.status != 'lost':
                return o
            self._drop_ro()
            now = self._boot_wait()
            if now is not None and now == boot:
                return Obs(st, err='connection lost: ' + o.err, outs=o.outs, failed_at=o.failed_at,
                           nstmts=len(stmts))
        with self._lock:
            self.restarts_seen += 1
            self.boot = now
        # the server restarted while this program ran: run it once more, alone
        with self._rerun:
            before = self._boot_wait()
            o2 = self._run_once(stmts)
            if o2.status != 'lost':
                return o2
            self._drop_ro()
            after = self._boot_wait()
            with self._lock:
                self.boot = after
        st = 'setup_err' if o2.failed_at < len(stmts) - 1 else 'err'
        if after is not None and after == before:
            return Obs(st, err='connection lost: ' + o2.err, outs=o2.outs, failed_at=o2.failed_at, nstmts=len(stmts))
        with self._lock:
            self.crashes.append((time.strftime('%Y-%m-%dT%H:%M:%S'), stmts[o2.failed_at][:300]))
        print('cratedb: the server died twice under one program (start %s -> %s), recorded as a crash: %s'
              % (before, after, stmts[o2.failed_at][:200].replace('\n', ' ')), file=sys.stderr, flush=True)
        return Obs('crash', err='server died (started %s, now %s): %s' % (before, after, o2.err), outs=o2.outs,
                   failed_at=o2.failed_at, nstmts=len(stmts))

    # ------------------------------------------------------- server state ---
    def _boot_once(self):
        """The server's start time, or None if it does not answer."""
        import requests
        try:
            r = requests.post(self.base + '_sql', data=json.dumps({'stmt': 'SELECT pg_postmaster_start_time()'}),
                              headers={'Content-Type': 'application/json'}, timeout=5)
            if r.status_code == 200:
                return str(r.json()['rows'][0][0])
        except Exception:
            pass
        return None

    def _boot_wait(self):
        """The start time of the server, waiting while docker restarts one that died."""
        t0 = time.time()
        while True:
            b = self._boot_once()
            if b is not None or time.time() - t0 > self.recover_wait:
                return b
            time.sleep(1)

    def version(self):
        return (self.run(['SELECT version()']).scalar() or '').strip("'")

    def leftovers(self):
        """User tables and schemas left on the server (none are expected once a run has ended)."""
        o = self.run(["SELECT table_schema || '.' || table_name FROM information_schema.tables WHERE table_schema "
                      "NOT IN ('sys', 'information_schema', 'pg_catalog', 'blob') ORDER BY 1"])
        return [r[0].strip("'") for r in o.rows] if o.ok else None
