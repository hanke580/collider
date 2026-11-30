"""MongoDB adapter (servers/mongodb.sh starts its two servers).

The package asks an engine object for `name`, `family`, `version()` and
`run(statements, fixture=...) -> core.Obs`. Here a statement is the text of one database
command in extended JSON, for example

    {"aggregate": 1, "pipeline": [{"$documents": [{}]},
                                  {"$project": {"r": {"$substrBytes": ["abcdef", {v}, 2]}}}],
     "cursor": {}, "@cols": ["r"]}

`{v}` is the slot's value and `{t}`, `{t2}`, `{t3}` are collection names; the package's Prober
substitutes both before the text reaches this adapter. The adapter parses the text
(bson.json_util), sends the command with pymongo and renders the answer the way the SQL adapters
do (numbers as digits, strings quoted, NULL), with the kind of each column (num | str | other).

Keys that start with "@" are read by the adapter and not sent:

    "@cols"   field names of the answer's documents, in order; a missing field renders as MISSING
    "@pick"   dotted path into a command's reply: the one value of the answer
    "@db"     database to send to (default: wbt)
    "@server" "b": the second server (server parameters are set there, away from the other probes)
    "@quiet"  true: run, ignore the outcome (restoring a parameter after reading it)
    "@first"  true: only the first batch of a cursor is the answer
    "@once"   true on a fixture's first statement: the fixture is read-only data and is applied once

Value rule. An integer is sent as pymongo sends a Python int: BSON int32 if it fits, else int64.
An integer outside the signed 64-bit range cannot be written in BSON; the command is not sent and
the observation is an error ("client: integer outside 64 bits"). The package's checks never produce
such a value here, because the engine object does not declare an unsigned 64-bit type.

A program whose last statement fails is `err`; an earlier failing statement is `setup_err`, as in
the SQL adapters. A time limit (maxTimeMS, added to reads) is `timeout`. A lost connection is
`crash` if the server no longer answers, and the server is then started again.
"""
import datetime
import hashlib
import os
import subprocess
import threading
import time

import bson
import pymongo
from bson import json_util
from bson.codec_options import CodecOptions, DatetimeConversion
from bson.datetime_ms import DatetimeMS
from bson.decimal128 import Decimal128
from pymongo import errors as PE

from ..core import Obs

MONGOD = os.environ.get('COLLIDER_MONGOD', 'mongod')     # the mongod binary of the release under test
DATA = os.environ.get('COLLIDER_MONGO_DATA', '/dev/shm/collider-mongo')   # data directories on tmpfs: a probe that creates a collection waits for no disk
LOGS = os.environ.get('COLLIDER_MONGO_LOGS', os.path.abspath('mongo-logs'))
LIMIT = 1 << 20
MAX_DOCS = 5000
READS = ('aggregate', 'find', 'count', 'distinct')
WRITES = ('insert', 'update', 'delete')
DROP_KEYS = ('ok', '$clusterTime', 'operationTime', 'electionId', 'opTime')
CODEC = CodecOptions(datetime_conversion=DatetimeConversion.DATETIME_AUTO, tz_aware=False)


def _q(s):
    return "'" + s.replace("'", "''") + "'"


def render(v):
    """One value as text, in the conventions of the SQL adapters (engines.py)."""
    if v is None:
        return 'NULL'
    if isinstance(v, bool):
        return 'true' if v else 'false'
    if isinstance(v, int):
        return str(int(v))
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, Decimal128):
        return str(v)
    if isinstance(v, str):
        if len(v) > LIMIT:
            return "'<%d chars sha1:%s>'" % (len(v), hashlib.sha1(v.encode('utf-8', 'replace')).hexdigest()[:16])
        return _q(v)
    if isinstance(v, (bytes, bytearray)):
        b = bytes(v)
        if len(b) > LIMIT:
            return "'<%d bytes sha1:%s>'" % (len(b), hashlib.sha1(b).hexdigest()[:16])
        return "X'" + b.hex().upper() + "'"
    if isinstance(v, datetime.datetime):
        return _q(v.isoformat(timespec='milliseconds') + 'Z')
    if isinstance(v, DatetimeMS):
        return _q('date(%d ms)' % int(v))
    if isinstance(v, (list, tuple)):
        t = '[' + ', '.join(render(x) for x in v) + ']'
    elif isinstance(v, dict):
        t = '{' + ', '.join('%s: %s' % (k, render(x)) for k, x in v.items()) + '}'
    else:
        t = '%s(%s)' % (type(v).__name__, v)
    if len(t) > LIMIT:
        return "'<%d chars sha1:%s>'" % (len(t), hashlib.sha1(t.encode('utf-8', 'replace')).hexdigest()[:16])
    return t


def kind(v):
    if v is None or v is _MISSING:
        return ''
    if isinstance(v, bool):
        return 'other'
    if isinstance(v, (int, float, Decimal128)):
        return 'num'
    if isinstance(v, (str, bytes, bytearray)):
        return 'str'
    return 'other'


class _Missing:
    pass


_MISSING = _Missing()


def _pick(doc, path):
    cur = doc
    for part in path.split('.'):
        if isinstance(cur, list):
            try:
                cur = cur[int(part)]
            except (ValueError, IndexError):
                return _MISSING
        elif isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return _MISSING
    return cur


def _row(doc, cols):
    if cols:
        return [_pick(doc, c) if '.' in c else doc.get(c, _MISSING) for c in cols]
    return list(doc.values())


def _render_row(vals):
    return tuple('MISSING' if v is _MISSING else render(v) for v in vals)


class MongoEng:
    family = 'mongodb'
    # no UNSIGNED64: BSON has no integer above 2^63 - 1, so the package's checks stay inside int64

    def __init__(self, name='mongodb', port=27100, port_b=27101, timeout=8, dbname='wbt'):
        self.name, self.timeout, self.dbname = name, timeout, dbname
        self.ports = {'a': port, 'b': port_b}
        self.clients = {}
        for k, p in self.ports.items():
            if p:
                self.clients[k] = self._client(p)
        self._once = set()
        self._lock = threading.Lock()
        self._block = threading.RLock()          # one program at a time on server b
        self._restart = threading.Lock()
        self.crashes = []

    def _client(self, port):
        return pymongo.MongoClient('127.0.0.1', port, serverSelectionTimeoutMS=5000,
                                   socketTimeoutMS=(self.timeout + 12) * 1000, maxPoolSize=128,
                                   retryReads=False, retryWrites=False, document_class=dict)

    def version(self):
        return self.clients['a'].server_info()['version']

    # ------------------------------------------------------------------ server state ---
    def _alive(self, which):
        try:
            c = pymongo.MongoClient('127.0.0.1', self.ports[which], serverSelectionTimeoutMS=3000)
            c.admin.command('ping')
            c.close()
            return True
        except Exception:
            return False

    def _start(self, which):
        """Start a dead server again on its data directory."""
        with self._restart:
            if self._alive(which):
                return
            d = os.path.join(DATA, 'data-' + which)
            cache = '8' if which == 'a' else '2'
            subprocess.run([MONGOD, '--dbpath', d, '--port', str(self.ports[which]), '--bind_ip', '127.0.0.1',
                            '--logpath', os.path.join(LOGS, 'mongod-%s.log' % which), '--logappend',
                            '--fork', '--wiredTigerCacheSizeGB', cache],
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)
            for _ in range(60):
                if self._alive(which):
                    break
                time.sleep(1)
            self._once.clear()

    # ----------------------------------------------------------------------- one command ---
    def _send(self, text):
        """-> ('ok', rows, kinds) | ('err' | 'timeout' | 'crash' | 'conn', message)"""
        try:
            cmd = json_util.loads(text)
        except Exception as ex:                                  # not a statement of this adapter
            return ('err', 'client: unparseable statement: %s' % str(ex)[:80])
        if not isinstance(cmd, dict) or not cmd:
            return ('err', 'client: not a command')
        opts = {k: cmd.pop(k) for k in list(cmd) if k.startswith('@')}
        which = opts.get('@server', 'a')
        name = next(iter(cmd))
        if name in READS and 'maxTimeMS' not in cmd:
            cmd['maxTimeMS'] = self.timeout * 1000
        db = self.clients[which].get_database(opts.get('@db', self.dbname), codec_options=CODEC)
        try:
            res = db.command(cmd)
        except OverflowError:
            return ('err', 'client: integer outside 64 bits, not sent')
        except bson.errors.InvalidDocument as ex:
            return ('err', 'client: %s' % str(ex)[:100])
        except PE.ExecutionTimeout:
            return ('timeout', 'maxTimeMS')
        except PE.OperationFailure as ex:
            if ex.code == 26 and name == 'drop':                 # NamespaceNotFound: nothing to drop
                return ('ok', [], [])
            if ex.code in (50, 262):                             # MaxTimeMSExpired, ExceededTimeLimit
                return ('timeout', 'maxTimeMS')
            return ('err', '%s %s' % (ex.code, (ex.details or {}).get('errmsg', str(ex)))[:160])
        except PE.NetworkTimeout:
            return ('timeout', 'socket')
        except (PE.ConnectionFailure, PE.ServerSelectionTimeoutError) as ex:
            if not self._alive(which):
                self.crashes.append((time.time(), which, text[:400]))
                self._start(which)
                return ('crash', 'server %s went away: %s' % (which, str(ex)[:60]))
            return ('conn', str(ex)[:80])
        except bson.errors.BSONError as ex:                      # an answer this driver cannot decode
            return ('err', 'client: answer not decodable: %s' % str(ex)[:80])
        if opts.get('@quiet'):
            return ('ok', None, None)
        if name in WRITES:
            if res.get('writeErrors'):
                we = res['writeErrors'][0]
                return ('err', '%s %s' % (we.get('code'), we.get('errmsg', ''))[:160])
            vals = [res.get('n')] + ([res.get('nModified')] if 'nModified' in res else [])
            return ('ok', [_render_row(vals)], [kind(v) for v in vals])
        cols = opts.get('@cols')
        if isinstance(res.get('cursor'), dict):
            cur = res['cursor']
            docs = list(cur.get('firstBatch', ()))
            cid, more = cur.get('id', 0), False
            if cid and opts.get('@first'):
                self._kill(db, cur, cid)
                cid = 0
            ns = (cur.get('ns') or '').split('.', 1)[-1]
            try:
                while cid:
                    if len(docs) > MAX_DOCS:
                        more = True
                        self._kill(db, cur, cid)
                        break
                    g = db.command({'getMore': cid, 'collection': ns, 'maxTimeMS': self.timeout * 1000})
                    docs += g['cursor'].get('nextBatch', ())
                    cid = g['cursor'].get('id', 0)
            except PE.ExecutionTimeout:
                return ('timeout', 'maxTimeMS (getMore)')
            except PE.OperationFailure as ex:
                if ex.code in (50, 262):
                    return ('timeout', 'maxTimeMS (getMore)')
                return ('err', '%s %s' % (ex.code, (ex.details or {}).get('errmsg', str(ex)))[:160])
            except PE.NetworkTimeout:
                return ('timeout', 'socket')
            except (PE.ConnectionFailure, PE.ServerSelectionTimeoutError) as ex:
                if not self._alive(which):
                    self.crashes.append((time.time(), which, text[:400]))
                    self._start(which)
                    return ('crash', 'server %s went away: %s' % (which, str(ex)[:60]))
                return ('conn', str(ex)[:80])
            vals = [_row(d, cols) for d in docs]
            rows = [_render_row(v) for v in vals]
            if more:
                rows.append(("'<more>'",))
            return ('ok', rows, [kind(v) for v in vals[0]] if vals else [])
        if '@pick' in opts:
            v = _pick(res, opts['@pick'])
            return ('ok', [_render_row([v])], [kind(v)])
        vals = [v for k, v in res.items() if k not in DROP_KEYS]
        return ('ok', [_render_row(vals)], [kind(v) for v in vals])

    def _kill(self, db, cur, cid):
        try:
            db.command({'killCursors': (cur.get('ns') or '').split('.', 1)[-1], 'cursors': [cid]})
        except Exception:
            pass

    # ----------------------------------------------------------------------- a program ---
    def run(self, stmts, fresh=False, fixture=()):
        fixture, stmts = list(fixture), list(stmts)
        on_b = any('"@server": "b"' in s for s in fixture + stmts)
        if on_b:
            with self._block:
                return self._run(fixture, stmts)
        return self._run(fixture, stmts)

    def _run(self, fixture, stmts):
        if fixture and '"@once": true' in fixture[0]:
            key = '\n'.join(fixture)
            with self._lock:
                done = key in self._once
            if done:
                fixture = []
            else:
                fo = self._exec(fixture, all_setup=True)
                if not fo.ok:
                    return fo
                with self._lock:
                    self._once.add(key)
                fixture = []
        return self._exec(fixture + stmts)

    def _exec(self, stmts, all_setup=False):
        outs = []
        last = Obs('ok', rows=[], nstmts=len(stmts))
        tail = max([i for i, s in enumerate(stmts) if '"@quiet": true' not in s] or [len(stmts) - 1])
        for i, st in enumerate(stmts):
            r = self._send(st)
            if r[0] == 'conn':                                   # a dropped connection, server alive: once more
                r = self._send(st)
                if r[0] == 'conn':
                    r = ('err', 'connection: ' + r[1])
            if '"@quiet": true' in st:
                if r[0] == 'crash':
                    return Obs('crash', err=r[1], outs=outs, failed_at=i, nstmts=len(stmts))
                continue
            if r[0] != 'ok':
                status = r[0]
                if status == 'err' and (i < tail or all_setup):
                    status = 'setup_err'
                # what follows a failure and only restores state still runs
                for rest in stmts[i + 1:]:
                    if '"@quiet": true' in rest:
                        self._send(rest)
                return Obs(status, err=r[1][:160], outs=outs, failed_at=i, nstmts=len(stmts))
            rows, kinds = r[1], r[2]
            outs.append('\n'.join(','.join(x) for x in rows))
            last = Obs('ok', rows=rows, outs=outs, nstmts=len(stmts), types=kinds)
        return last
