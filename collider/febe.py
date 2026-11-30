"""The adapter of the engines with a front end and back ends: StarRocks and Doris.

A client talks to the front end, which stays up when a back end dies and restarts (StarRocks' all-in-one image
restarts its BE itself; Doris' BE container runs with --restart). A statement that a dead back end could not run fails
with a server error ("Backend node not found", "Query cancelled by crash of backends", "There is no scanNode Backend
available", ...), not with a lost connection, so the MySQL adapter takes it for the engine's answer: the probe that
killed the back end is not recorded as a crash, and every probe of the other workers until the restart gets an error
instead of its answer. Here, a program that fails so waits for a back end, then runs again alone (no other program
runs meanwhile). If it fails so again and the back end is down, the program killed it: a crash, recorded for that
probe; otherwise its second answer counts, whatever it is.

A front end that dies is handled in the same way (its messages are in DOWN too).

A slot is abandoned after three crashes of a back end, as the prober abandons one after three timeouts: each crash
costs a restart of the back end and the front end's blacklist of it (one to two minutes, with no other program
running), and the slot's crash finding is already recorded at its first. Some slots kill the back end at every
probe (StarRocks' JSON number slots, surfaces/wide.json_number_slots, whose fixture holds 2^63 and 2^64 - 1). The
rest of an abandoned slot's probes are not run; each is recorded as the prober records a probe after three timeouts.
"""
import threading
import time

from . import core
from .core import Obs
from .engines import MySQLProto

DOWN = ('backend node not found', 'crash of backends', 'thrift_rpc_error', 'connection reset', 'not alive',
        'no available backend', 'no scannode backend', 'rpc failed', 'failed to send brpc', 'brpc', 'connection refused',
        'backend is down', 'be is down',
        # Doris: a statement in flight when its back end dies, then the front end until the back end is back
        # (about 17 s)
        'send fragments failed', 'unavailable: io exception', 'no backend available',
        # the front end itself (on Doris, a probe's constant can run its Java heap out, and docker restarts it):
        # the probe and every other one in flight lose their connection, and the next ones cannot connect.
        # engines.MySQLProto records the first as a crash ('server died: Lost connection ...') and the others as
        # setup errors ('connect: ...'); here each runs again, alone, once the engine is back
        'server died', 'lost connection', "can't connect", 'connect: ')
# a statement that needs a back end: StarRocks' front end answers SELECT 1 alone; Doris' folds repeat('ab', 2) and
# SELECT 1 + 1 too, and needs a table function
ALIVE = "SELECT repeat('ab', 2)"
ALIVE_BY_ENGINE = {'doris': "SELECT count(*) FROM numbers('number' = '3')"}
CRASH_LIMIT = 3                           # back-end crashes after which a slot is abandoned


def _abandon_after_crashes(limit=CRASH_LIMIT):
    """core.Prober.obs, on a FeBeProto engine, stops running a slot's probes after `limit` crashes"""
    P = core.Prober
    if getattr(P, '_febe_crash_limit', None):
        return
    obs0 = P.obs

    def obs(self, v, path=None, nocache=False):
        if not isinstance(self.e, FeBeProto):
            return obs0(self, v, path, nocache)
        k = (repr(v), path)
        if (k not in self.cache or nocache) and getattr(self, 'ncrashes', 0) >= limit:
            o = Obs('timeout', err='slot abandoned after %d back-end crashes' % limit)
            self.cache[k] = o
            return o
        n0 = self.nprobes
        o = obs0(self, v, path, nocache)
        if o.status == 'crash' and self.nprobes > n0:
            self.ncrashes = getattr(self, 'ncrashes', 0) + 1
        return o
    P.obs = obs
    P._febe_crash_limit = limit


class _Gate:
    """many programs at once (shared), or one alone (exclusive)"""

    def __init__(self):
        self.c = threading.Condition()
        self.n, self.alone = 0, False

    def enter(self):
        with self.c:
            while self.alone:
                self.c.wait()
            self.n += 1

    def leave(self):
        with self.c:
            self.n -= 1
            self.c.notify_all()

    def enter_alone(self):
        with self.c:
            while self.alone:
                self.c.wait()
            self.alone = True
            while self.n:
                self.c.wait()

    def leave_alone(self):
        with self.c:
            self.alone = False
            self.c.notify_all()


class FeBeProto(MySQLProto):
    """MySQL protocol to a front end; a program that a dead back end failed runs again, alone, once one is back"""

    def __init__(self, *a, backend_wait=900, **kw):
        super().__init__(*a, **kw)
        self._gate = _Gate()
        self.backend_wait = backend_wait
        self.replays, self.crashes = 0, 0
        _abandon_after_crashes()

    @staticmethod
    def _down(o):
        return not o.ok and any(m in (o.err or '').lower() for m in DOWN)

    def _backend_alive(self):
        return MySQLProto.run(self, [ALIVE_BY_ENGINE.get(self.name, ALIVE)], fresh=True).ok

    def _wait_backend(self):
        t0 = time.time()
        while time.time() - t0 < self.backend_wait:
            if self._backend_alive():
                return True
            time.sleep(5)
        return False

    def run(self, stmts, fresh=False, fixture=()):
        stmts = list(stmts)
        self._gate.enter()
        try:
            o = MySQLProto.run(self, stmts, fresh=fresh, fixture=fixture)
        finally:
            self._gate.leave()
        if not self._down(o):
            return o
        self._gate.enter_alone()
        try:
            self._wait_backend()
            o2 = MySQLProto.run(self, stmts, fresh=fresh, fixture=fixture)
            self.replays += 1
            if not self._down(o2) or self._backend_alive():
                return o2
            self.crashes += 1
            self._wait_backend()
            return Obs('crash', err='back end died: ' + (o2.err or '')[:100], outs=o2.outs, failed_at=o2.failed_at,
                       nstmts=o2.nstmts)
        finally:
            self._gate.leave_alone()


class Doris(FeBeProto):
    """Doris over the MySQL protocol, as StarRocks: flavor 'starrocks', so no session time limit is set at connect
    (Doris has no max_execution_time), and the version is the engine's, not the protocol's version() string."""

    def __init__(self, port, **kw):
        super().__init__('doris', port, 'starrocks', **kw)

    def version(self):
        o = self.run(["SHOW VARIABLES LIKE 'version_comment'"])
        return o.rows[0][1] if o.ok and o.rows else self.run(['SELECT version()']).scalar()
