"""Neo4j adapter, over Bolt (servers/neo4j.sh starts its two servers).

The package asks an engine object for `name`, `family`, `version()` and
`run(statements, fixture=...) -> core.Obs`. Here a statement is one Cypher query, sent as text
over Bolt with the official Python driver (`neo4j`, async API); `{v}` is the slot's value and
`{t}`, `{t2}`, `{t3}` are names, substituted by the package's Prober before the text reaches this file.

Why Bolt and not the HTTP API. Bolt is typed: an INTEGER arrives as a 64-bit integer and a FLOAT as
a double, so no digit is lost and 1 is told from 1.0; a node, a path, a temporal value and a vector
arrive as what they are. An error carries the server's status code, whose second part is the
server's own classification (ClientError, TransientError, DatabaseError), which the crash rule below
reads. The driver's async API gives a client-side deadline that does not depend on the server:
cancelling a session closes its connection.

A program (the fixture's statements, then the slot's) runs in ONE explicit transaction that is
always rolled back, so no probe sees another probe's data and the database stays empty. (The
community edition has one user database, so a database per probe is not possible.) A statement that
needs an implicit transaction, or a schema command after a data update, fails with the server's
error: a rejection. Three markers, each a Cypher block comment at the start of a statement:

    /*@b*/                the program runs on the second server (the one that holds committed
                          vectors: a vector index does not see a transaction's own uncommitted nodes)
    /*@auto*/             the program runs in implicit (auto-commit) transactions, statement by
                          statement; used only by read-only fixtures (CALL {...} IN TRANSACTIONS)
    /*@params {json}*/    Bolt parameters of the statement

Integer range. Cypher's INTEGER is a signed 64-bit integer. A literal above 2^63 - 1 is a syntax
error ("integer is too large"), integer arithmetic that overflows raises an ArithmeticError, and
there is no unsigned type. So UNSIGNED64 is False: the package's checks stay inside [-2^63, 2^63 - 1]
(the literal -9223372036854775808 is accepted), and N + 2^64 is tried only for digits inside a string.

Limits (every probe): a transaction time limit of `timeout` seconds, enforced by the server
(the Bolt transaction timeout), and a client deadline 4 s later that closes the connection
(`timeout`); the server's memory limit per transaction (db.memory.transaction.max, 1 GiB: its error
is a rejection); at most MAX_ROWS rows are read, then the stream is abandoned and the answer ends
with a '<more>' row; a value longer than 1 MB is kept as its length and hash.

What a crash is. (1) The server process dies under a program: the connection drops and the server's
start time (JMX) has changed or no new connection is possible. The container restarts the server
(docker --restart always); the program is then run once more, alone, and is recorded as `crash` only
if the server dies again, so the probes that were in flight beside it are not blamed. (2) The server
answers a statement with one of the two status codes that an exception gets which the server does
not attribute to the request: Neo.DatabaseError.General.UnknownError ("An unknown error occurred")
or Neo.DatabaseError.Statement.ExecutionFailed ("The database was unable to execute the
statement"). Every other error is a rejection: the ClientError and TransientError classes, the
memory limit, and the DatabaseError codes that name a refusal (TransactionStartFailed for
CALL {...} IN TRANSACTIONS inside an explicit transaction, IndexCreationFailed and the like).

A program whose last statement fails is `err`; an earlier failing statement is `setup_err`, with
`failed_at` the index of the statement, as in the SQL adapters.
"""
import asyncio
import datetime
import hashlib
import json
import re
import sys
import threading
import time
import uuid

import neo4j
from neo4j import AsyncGraphDatabase
from neo4j import exceptions as NE
from neo4j.graph import Node, Path, Relationship

from ..core import Obs

LIMIT = 1 << 20            # a value longer than this is kept as its length and hash
MAX_ROWS = 5000
MARK = re.compile(r'^\s*/\*@(b|auto|params\s+(.*?))\*/\s*', re.S)
TIMEOUT_CODES = ('TransactionTimedOut', 'TransactionTimedOutClientConfiguration')
# the two codes an exception gets that the server does not attribute to the request (Status.java:
# "An unknown error occurred", "The database was unable to execute the statement"). The other
# DatabaseError codes name a refusal (TransactionStartFailed for CALL {...} IN TRANSACTIONS inside an
# explicit transaction, IndexCreationFailed, ...) and are rejections.
INTERNAL = ('Neo.DatabaseError.General.UnknownError', 'Neo.DatabaseError.Statement.ExecutionFailed')
MEMORY = re.compile(r'OutOfMemory|MemoryPoolOutOfMemory|MemoryLimitExceeded|TransactionOutOfMemory', re.I)


def _q(s):
    return "'" + s.replace("'", "''") + "'"


def _digest(t, unit='chars'):
    raw = t if isinstance(t, (bytes, bytearray)) else t.encode('utf-8', 'replace')
    return "'<%d %s sha1:%s>'" % (len(t), unit, hashlib.sha1(raw).hexdigest()[:16])


def _props(d):
    return '{' + ', '.join('%s: %s' % (k, render(d[k])) for k in sorted(d)) + '}'


def _node(n):
    labels = ''.join(':' + x for x in sorted(n.labels))
    props = dict(n)
    return '(' + labels + ((' ' if labels else '') + _props(props) if props else '') + ')'


def _rel(r):
    props = dict(r)
    return '[:' + r.type + (' ' + _props(props) if props else '') + ']'


def render(v):
    """One value as text, in the conventions of the SQL adapters (engines.py): numbers as digits, strings
    quoted, NULL. A node or relationship is its labels (type) and properties, never its id: the id
    of an element created inside a probe differs from run to run."""
    if v is None:
        return 'NULL'
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if isinstance(v, int):
        return str(int(v))
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, str):
        return _digest(v) if len(v) > LIMIT else _q(v)
    if isinstance(v, (bytes, bytearray)):
        b = bytes(v)
        return _digest(b, 'bytes') if len(b) > LIMIT else "X'" + b.hex().upper() + "'"
    if isinstance(v, (list, tuple)):
        t = '[' + ', '.join(render(x) for x in v) + ']'
    elif isinstance(v, dict):
        t = _props(v)
    elif isinstance(v, Node):
        t = _node(v)
    elif isinstance(v, Relationship):
        t = _rel(v)
    elif isinstance(v, Path):
        nodes = list(v.nodes)
        parts = [_node(nodes[0])]
        for k, r in enumerate(v.relationships):
            fwd = r.start_node is not None and r.start_node.element_id == nodes[k].element_id
            parts.append(('-%s->' if fwd else '<-%s-') % _rel(r))
            parts.append(_node(nodes[k + 1]))
        t = '<' + ''.join(parts) + '>'
    elif isinstance(v, (neo4j.time.Date, neo4j.time.Time, neo4j.time.DateTime, neo4j.time.Duration)):
        t = _q(v.iso_format())
    elif isinstance(v, (datetime.date, datetime.time, datetime.datetime, datetime.timedelta)):
        t = _q(str(v))
    elif isinstance(v, neo4j.spatial.Point):
        t = 'point({srid: %s, %s})' % (v.srid, ', '.join('%s: %r' % (k, x) for k, x in zip('xyz', v)))
    elif isinstance(v, uuid.UUID):
        t = "uuid('%s')" % v
    elif type(v).__name__ == 'Vector':
        try:
            t = 'vector(%s, %s)' % (render(list(v.to_native())), getattr(v, 'dtype', ''))
        except Exception:
            t = 'vector(%s)' % (v,)
    else:
        t = '%s(%s)' % (type(v).__name__, v)
    return _digest(t) if len(t) > LIMIT else t


def kind(v):
    if v is None:
        return ''
    if isinstance(v, bool):
        return 'other'
    if isinstance(v, (int, float)):
        return 'num'
    if isinstance(v, (str, bytes, bytearray)):
        return 'str'
    return 'other'


class _Lost(Exception):
    """The connection went away under a statement."""


class Neo4jBolt:
    family = 'neo4j'
    # Cypher has one integer type, signed 64 bits. 9223372036854775808 is not an INTEGER (the parser
    # rejects it: "integer is too large"), and there is no unsigned type: N + 2^64 for N < 0 is never
    # the unsigned pattern of N. So the package's checks stay inside int64 (oracles.int_range).
    UNSIGNED64 = False

    def __init__(self, name='neo4j', host='127.0.0.1', port=35687, port_b=35688, timeout=8,
                 max_rows=MAX_ROWS, recover_wait=240):
        self.name, self.host, self.timeout, self.max_rows = name, host, timeout, max_rows
        self.ports = {'a': port, 'b': port_b}
        self.recover_wait = recover_wait
        self._tl = threading.local()
        self._rerun = threading.Lock()         # re-runs after a server restart, one at a time
        self._lock = threading.Lock()
        self.restarts_seen, self.crashes, self.client_timeouts = 0, [], 0
        self.epoch = {}
        for w in ('a', 'b'):
            if self.ports[w]:
                self.epoch[w] = self._epoch(w)
                if self.epoch[w] is None:
                    raise RuntimeError('no Neo4j server on port %s' % self.ports[w])

    # ------------------------------------------------------------- per-thread loop and drivers ---
    def _loop(self):
        lp = getattr(self._tl, 'loop', None)
        if lp is None:
            lp = asyncio.new_event_loop()
            self._tl.loop, self._tl.drv = lp, {}
        return lp

    def _driver(self, which):
        d = self._tl.drv.get(which)
        if d is None:
            d = AsyncGraphDatabase.driver('bolt://%s:%d' % (self.host, self.ports[which]), auth=None,
                                          max_connection_pool_size=2, connection_timeout=10,
                                          connection_acquisition_timeout=20, telemetry_disabled=True,
                                          notifications_min_severity='OFF')
            self._tl.drv[which] = d
        return d

    def _drop_driver(self, which):
        d = self._tl.drv.pop(which, None)
        if d is not None:
            try:
                self._loop().run_until_complete(asyncio.wait_for(d.close(), 5))
            except BaseException:
                pass

    def _sync(self, coro, deadline):
        return self._loop().run_until_complete(asyncio.wait_for(coro, deadline))

    # ----------------------------------------------------------------------- server state ---
    def _epoch(self, which):
        """The start time of the server's JVM (ms), or None if the server does not answer."""
        async def go():
            d = AsyncGraphDatabase.driver('bolt://%s:%d' % (self.host, self.ports[which]), auth=None,
                                          connection_timeout=5, telemetry_disabled=True,
                                          notifications_min_severity='OFF')
            try:
                async with d.session(database='neo4j') as s:
                    r = await s.run("CALL dbms.queryJmx('java.lang:type=Runtime') YIELD attributes "
                                    "RETURN attributes.StartTime.value AS t")
                    rec = await r.single()
                    return rec['t']
            finally:
                await d.close()
        try:
            return self._sync(go(), 12)
        except BaseException:
            return None

    def _wait_up(self, which):
        t0 = time.time()
        while time.time() - t0 < self.recover_wait:
            e = self._epoch(which)
            if e is not None:
                return e
            time.sleep(2)
        return None

    def version(self):
        o = self.run(['CALL dbms.components() YIELD name, versions, edition RETURN name, versions, edition'])
        d = {r[0].strip("'"): (r[1], r[2].strip("'")) for r in o.rows}
        k = d.get('Neo4j Kernel', ('?', '?'))
        lang = self.run(["SHOW SETTINGS YIELD name, value WHERE name = 'db.query.default_language' RETURN value"])
        return '%s %s (Cypher %s, default language %s)' % (
            k[0].strip('[]').strip("'"), k[1], d.get('Cypher', ('?',))[0],
            lang.scalar().strip("'") if lang.ok and lang.rows else '?')

    def commit(self, which, stmts):
        """Run statements in implicit transactions and keep what they do: used once, before any
        probe, for the indexes of the fixtures (and the vector nodes of the second server)."""
        async def go():
            async with self._driver(which).session(database='neo4j') as s:
                out = []
                for st in stmts:
                    r = await s.run(st)
                    out.append([rec.values() async for rec in r])
                return out
        return self._sync(go(), 180)

    # ------------------------------------------------------------------------- one program ---
    async def _program(self, which, stmts, auto):
        """-> Obs, or raises _Lost when the connection went away."""
        n = len(stmts)
        outs, last_rows, last_types = [], [], []
        session = self._driver(which).session(database='neo4j')
        tx, abandoned = None, False
        try:
            if not auto:
                try:
                    tx = await session.begin_transaction(timeout=self.timeout)
                except NE.Neo4jError as e:               # the server is starting or stopping
                    abandoned = True
                    raise _Lost('begin: %s' % (e.code or str(e))[:100])
            for i, st in enumerate(stmts):
                text, params = st, None
                while True:
                    m = MARK.match(text)
                    if not m:
                        break
                    if m.group(1).startswith('params'):
                        try:
                            params = json.loads(m.group(2))
                        except ValueError as ex:
                            return Obs('setup_err' if i < n - 1 else 'err', err='client: bad parameters: %s' % ex,
                                       outs=outs, failed_at=i, nstmts=n)
                    text = text[m.end():]
                rows, more = [], False
                try:
                    if auto:
                        res = await session.run(neo4j.Query(text, timeout=self.timeout), params)
                    else:
                        res = await tx.run(text, params)
                    async for rec in res:
                        if len(rows) >= self.max_rows:
                            more = True
                            break
                        rows.append(rec.values())
                    if more and i < n - 1:
                        await res.consume()              # a set-up statement: let it finish
                    elif more:
                        abandoned = True                 # the last statement: drop the stream
                    elif auto:
                        await res.consume()
                except NE.Neo4jError as e:
                    code = e.code or ''
                    msg = (e.message or str(e)).strip().splitlines()[0] if (e.message or str(e)).strip() else 'error'
                    cls = code.split('.')[1] if code.count('.') >= 2 else ''
                    st_ = 'setup_err' if i < n - 1 else 'err'
                    if code.rsplit('.', 1)[-1] in TIMEOUT_CODES or \
                            (code.endswith('.Terminated') and 'timeout' in msg.lower()):
                        return Obs('timeout', err='%s: %s' % (code, msg[:80]), outs=outs, failed_at=i, nstmts=n)
                    if MEMORY.search(code) or MEMORY.search(msg[:200]):
                        return Obs(st_, err=('memory limit: %s: %s' % (code, msg))[:160], outs=outs, failed_at=i,
                                   nstmts=n)
                    if code in INTERNAL:
                        return Obs('crash', err=('internal error: %s: %s' % (code, msg))[:200], outs=outs,
                                   failed_at=i, nstmts=n)
                    return Obs(st_, err=('%s: %s' % (code.replace('Neo.', '', 1), msg))[:160], outs=outs,
                               failed_at=i, nstmts=n)
                except (OverflowError, TypeError, ValueError) as e:
                    # the driver could not pack a parameter (an integer outside 64 bits): not sent
                    abandoned = True
                    return Obs('setup_err' if i < n - 1 else 'err', err='client: %s' % str(e)[:100], outs=outs,
                               failed_at=i, nstmts=n)
                rr = [tuple(render(x) for x in r) for r in rows]
                if more:
                    rr.append(("'<more>'",))
                outs.append('\n'.join(','.join(r) for r in rr))
                last_rows = rr
                last_types = [kind(x) for x in rows[0]] if rows else []
            return Obs('ok', rows=last_rows if stmts else [], outs=outs, nstmts=n,
                       types=last_types if stmts else [])
        except asyncio.CancelledError:                   # the client deadline: close the connection
            abandoned = True
            raise
        except (NE.ServiceUnavailable, NE.SessionExpired, NE.IncompleteCommit, OSError, EOFError) as e:
            abandoned = True
            raise _Lost('%s: %s' % (type(e).__name__, str(e)[:100]))
        except NE.DriverError as e:
            abandoned = True
            if re.search(r'closed|defunct|connection|broken|reset', str(e), re.I):
                raise _Lost('%s: %s' % (type(e).__name__, str(e)[:100]))
            return Obs('err', err='client: %s: %s' % (type(e).__name__, str(e)[:100]), outs=outs,
                       failed_at=len(outs), nstmts=n)
        finally:
            try:
                if abandoned:
                    session.cancel()                     # closes the connection; the server rolls back
                elif tx is not None:
                    try:
                        await tx.rollback()
                    except BaseException:
                        session.cancel()
                await session.close()
            except BaseException:
                pass

    def _run_once(self, which, stmts, auto):
        """-> (Obs | None when the connection was lost, message)"""
        try:
            return self._sync(self._program(which, stmts, auto), self.timeout + 4), ''
        except asyncio.TimeoutError:
            with self._lock:
                self.client_timeouts += 1
            self._drop_driver(which)                     # the connection is closed; a new one next time
            print('neo4j: client deadline (%d s): %s' % (self.timeout + 4, stmts[-1][:300].replace('\n', ' ')),
                  file=sys.stderr, flush=True)
            return Obs('timeout', err='client deadline (%d s)' % (self.timeout + 4), nstmts=len(stmts)), ''
        except _Lost as e:
            self._drop_driver(which)
            return None, str(e)

    def run(self, stmts, fresh=False, fixture=()):
        stmts = list(fixture) + list(stmts)
        which = 'b' if any(s.lstrip().startswith('/*@b*/') for s in stmts) else 'a'
        auto = any('/*@auto*/' in s[:40] for s in stmts)
        self._loop()
        o, why = self._run_once(which, stmts, auto)
        if o is not None:
            return o
        # the connection was lost. Did the server restart?
        now = self._epoch(which)
        if now is not None and now == self.epoch[which]:
            o, why2 = self._run_once(which, stmts, auto)     # server alive, same process: once more
            if o is not None:
                return o
            now = self._epoch(which)
            if now is not None and now == self.epoch[which]:
                return Obs('err', err='connection lost twice, server alive: ' + why2[:80], nstmts=len(stmts))
        with self._lock:
            self.restarts_seen += 1
        # the server died while this program ran: wait for it, then run the program once more, alone
        with self._rerun:
            up = self._wait_up(which)
            if up is None:
                return Obs('crash', err='server %s died and did not come back: %s' % (which, why[:80]),
                           nstmts=len(stmts))
            with self._lock:
                self.epoch[which] = up
            o2, why2 = self._run_once(which, stmts, auto)
            if o2 is not None:
                return o2
            after = self._wait_up(which)
            if after is not None and after == up:
                return Obs('err', err='connection lost, server alive: ' + why2[:80], nstmts=len(stmts))
            with self._lock:
                if after is not None:
                    self.epoch[which] = after
                self.crashes.append((time.time(), which, stmts[-1][:400]))
        print('neo4j: the server died twice under one program, recorded as a crash: %s'
              % stmts[-1][:200].replace('\n', ' '), file=sys.stderr, flush=True)
        return Obs('crash', err='server died under the program (twice): ' + why2[:80], nstmts=len(stmts))
