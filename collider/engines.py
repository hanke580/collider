"""Engine adapters. Each runs a *program* (a list of statements) in isolation
and returns an Obs for the last statement, so a probe never sees state left by
another probe.

  SQLiteCLI      one shell process per program, fresh database, .bail on, a
                 marker after every statement so echoes of setup statements
                 (PRAGMA journal_mode=OFF prints "off") are never read as data
  DuckDBCLI      the same for the DuckDB shell
  MySQLProto     MySQL, MariaDB, TiDB (and, through febe.py, StarRocks and
                 Doris); raw server text (conv={}) so the engine's own
                 rendering is compared, never a driver's
  Postgres       PostgreSQL and CockroachDB: every program inside a
                 transaction that is rolled back
  ClickHouseHTTP ClickHouse over its HTTP interface
  DataFusionPy   Apache DataFusion in worker processes
  MonetDB, DatabendProto, Materialize
"""
import os
import re
import subprocess
import tempfile
import threading

from .core import Obs

MARK = '@@WBT@@'
PRELUDE_MARK = '@@WBT-PRELUDE@@'


def _norm_err(msg):
    msg = re.sub(r'near line \d+:?\s*', '', msg)
    msg = re.sub(r'\(\d+\)\s*$', '', msg.strip())
    msg = re.sub(r'^(Parse|Runtime) error:?\s*', '', msg)
    msg = re.sub(r'^Error:\s*', '', msg)
    return msg.strip().splitlines()[0][:120] if msg.strip() else 'error'


class SQLiteCLI:
    family = 'sqlite'
    UNSIGNED64 = False             # integer literals above 2^63 - 1 are not integers here
    # 16 MB strings at most: enough for 2^24-sized values, and a probe can
    # never make the shell print a gigabyte
    PRELUDE = ['.bail on', '.mode quote', '.headers off', '.limit length 16777216']
    DB_SUFFIX = '.db'
    ENV = None                     # the caller's environment

    def __init__(self, binary, name='sqlite', workdir=None, timeout=8):
        self.binary, self.name, self.timeout = binary, name, timeout
        self.workdir = workdir or tempfile.mkdtemp(prefix='wbt-sqlite-')
        os.makedirs(self.workdir, exist_ok=True)

    def version(self):
        return self.run(['SELECT sqlite_version()']).scalar()

    def run(self, stmts, file_db=False, fixture=()):
        stmts = list(fixture) + list(stmts)
        # a marker after the prelude: older shells echo '.limit length N', and
        # nothing printed before the first statement may be read as its output
        lines = list(self.PRELUDE)
        if self.family == 'sqlite' and any('sqlite_dbpage' in s for s in stmts):
            # the shell's defensive mode refuses writes to sqlite_dbpage, which the suite's own tests
            # make with the mode off (a harness setting, as the suite's test harness sets it)
            lines.append('.dbconfig defensive off')
        lines += ['.print ' + PRELUDE_MARK]
        marked = []                      # statement indexes followed by a marker
        redirected = False
        for i, s in enumerate(stmts):
            s = s.strip()
            lines.append(s if s.startswith('.') else (s if s.endswith(';') else s + ';'))
            if s.startswith('.output') or s.startswith('.once'):
                parts = s.split()
                redirected = s.startswith('.once') or (len(parts) > 1 and parts[1] != 'stdout')
                continue
            if not redirected:
                lines.append('.print ' + MARK)
                marked.append(i)
        db = ':memory:'
        if file_db:
            fd, db = tempfile.mkstemp(suffix=self.DB_SUFFIX, dir=self.workdir)
            os.close(fd)
            os.remove(db)
        try:
            r = subprocess.run([self.binary, '-batch', '-noheader', db],
                               input='\n'.join(lines) + '\n', capture_output=True,
                               text=True, errors='replace', timeout=self.timeout,
                               cwd=self.workdir, env=self.ENV)
        except subprocess.TimeoutExpired:
            return Obs('timeout', err='timeout', nstmts=len(stmts))
        finally:
            if file_db:
                for f in (db, db + '-journal', db + '-wal', db + '-shm', db + '.wal'):
                    if os.path.exists(f):
                        os.remove(f)
        if r.returncode < 0:
            return Obs('crash', err='signal %d' % -r.returncode, nstmts=len(stmts))
        out = r.stdout
        k = out.find(PRELUDE_MARK + '\n')
        if k >= 0:
            out = out[k + len(PRELUDE_MARK) + 1:]
        segs = out.split(MARK + '\n')
        done = len(segs) - 1
        outs = [_digest(s.rstrip('\n')) for s in segs[:done]]
        if done < len(marked):
            failed = marked[done] if done < len(marked) else len(stmts) - 1
            st = 'setup_err' if failed < len(stmts) - 1 else 'err'
            return Obs(st, err=_norm_err(r.stderr or 'error'), outs=outs, failed_at=failed,
                       nstmts=len(stmts))
        last = outs[-1] if outs else ''
        rows = [tuple(_split_quote_row(l)) for l in last.split('\n')] if last else []
        return Obs('ok', rows=rows, outs=outs, nstmts=len(stmts))


class DuckDBCLI(SQLiteCLI):
    """The DuckDB shell, one process per program, like SQLite: an engine
    abort cannot take the harness down. One thread and 2 GB per process, so
    24 workers cannot exhaust the machine; the shell has no length limit, so
    probes that build 2^32-byte strings fail on the memory limit instead."""
    family = 'duckdb'
    UNSIGNED64 = True              # UBIGINT / HUGEINT literals
    PRELUDE = ['.bail on', '.mode quote', '.headers off', 'SET threads = 1;',
               "SET memory_limit = '2GB';", 'SET enable_progress_bar = false;']
    DB_SUFFIX = '.duckdb'
    # the 2.0 shell switches to another output format when its environment says
    # that an automated agent runs it and stdout is not a terminal;
    # DUCKDB_AGENT_MODE=0 forces it off, and older shells ignore it
    ENV = dict(os.environ, DUCKDB_AGENT_MODE='0')

    def __init__(self, binary, name='duckdb', workdir=None, timeout=8):
        super().__init__(binary, name=name, workdir=workdir, timeout=timeout)

    def version(self):
        return self.run(["SELECT version() || ' ' || (SELECT source_id FROM pragma_version())"]).scalar()


def _digest(seg, limit=1 << 20):
    if len(seg) <= limit:
        return seg
    import hashlib
    return "'<%d chars sha1:%s>'" % (len(seg), hashlib.sha1(seg.encode('utf-8', 'replace')).hexdigest()[:16])


def _split_quote_row(line):
    """Split a .mode quote row on commas that are outside quotes."""
    out, cur, q = [], [], False
    i = 0
    while i < len(line):
        c = line[i]
        if c == "'":
            if q and i + 1 < len(line) and line[i + 1] == "'":
                cur.append("''")
                i += 2
                continue
            q = not q
        if c == ',' and not q:
            out.append(''.join(cur))
            cur = []
        else:
            cur.append(c)
        i += 1
    out.append(''.join(cur))
    return out


def _render_py(v):
    if v is None:
        return 'NULL'
    if isinstance(v, (bytes, bytearray)) and len(v) > (1 << 20):
        import hashlib
        return "'<%d bytes sha1:%s>'" % (len(v), hashlib.sha1(v).hexdigest()[:16])
    if isinstance(v, (bytes, bytearray)):
        try:
            return "'" + bytes(v).decode('utf-8').replace("'", "''") + "'"
        except UnicodeDecodeError:
            return "X'" + bytes(v).hex().upper() + "'"
    if isinstance(v, str):
        return "'" + v.replace("'", "''") + "'"
    return str(v)


# MySQL protocol field types (include/field_types.h)
_MY_NUM = {0, 1, 2, 3, 4, 5, 8, 9, 13, 246}          # DECIMAL .. INT24, YEAR, NEWDECIMAL
_MY_STR = {15, 245, 249, 250, 251, 252, 253, 254}    # VARCHAR, JSON, BLOBs, VAR_STRING, STRING


def _my_kinds(description):
    out = []
    for d in description or ():
        t = d[1]
        out.append('num' if t in _MY_NUM else 'str' if t in _MY_STR else 'other')
    return out


class MySQLProto:
    """MySQL wire protocol. flavor: mysql | mariadb | tidb | starrocks."""
    family = 'mysql'
    UNSIGNED64 = True

    def __init__(self, name, port, flavor, host='127.0.0.1', user='root',
                 password='', database='wbt', read_timeout=20):
        import pymysql  # noqa: F401
        self.name, self.port, self.flavor = name, port, flavor
        self.host, self.user, self.password = host, user, password
        self.database, self.read_timeout = database, read_timeout
        self._tl = threading.local()
        self.init_global = []          # SET GLOBAL statements to re-apply after a server restart
        self._lock = threading.Lock()
        self._ensure_database()

    def _ensure_database(self):
        c = self._connect(db=None)
        cur = c.cursor()
        cur.execute('CREATE DATABASE IF NOT EXISTS `%s`' % self.database)
        for st in self.init_global:
            cur.execute(st)
        c.close()

    def _alive(self):
        """Can a new session connect within a few seconds? A server that died
        under a statement is restarted by docker (--restart), so a connection
        refused now means the crash is real, not that the network stalled."""
        import pymysql
        try:
            c = pymysql.connect(host=self.host, port=self.port, user=self.user, password=self.password,
                                connect_timeout=3, ssl_disabled=True)
            c.close()
            return True
        except Exception:
            return False

    def _recover(self, wait=120):
        """After a crash: wait for the restarted server, re-create the database
        and the global settings (a restart on tmpfs starts from an empty data
        directory)."""
        import time
        with self._lock:
            t0 = time.time()
            while time.time() - t0 < wait:
                try:
                    self._ensure_database()
                    return True
                except Exception:
                    time.sleep(2)
            return False

    def _connect(self, db='__default__'):
        import pymysql
        # raw bytes (use_unicode=False, conv={}): the engine's own rendering,
        # decoded leniently by us, so no driver exception can leave unread
        # packets on a connection that is then reused
        from pymysql.converters import conversions
        encoders_only = {k: v for k, v in conversions.items() if not isinstance(k, int)}
        # the server stops a statement the client has given up on (a recursive CTE
        # that never ends kept running for an hour after the client's read timeout)
        limit = {'mariadb': 'SET SESSION max_statement_time = %d' % (self.read_timeout + 5),
                 'starrocks': None,
                 # Databend: its own setting, in seconds; its MySQL shim
                 # accepts SET SESSION x = ... and ignores it
                 'databend': 'SET max_execute_time_in_seconds = %d' % (self.read_timeout + 5),
                 }.get(self.flavor, 'SET SESSION max_execution_time = %d' % ((self.read_timeout + 5) * 1000))
        return pymysql.connect(host=self.host, port=self.port, user=self.user,
                               password=self.password, autocommit=True, conv=encoders_only,
                               use_unicode=False, ssl_disabled=True,
                               database=self.database if db == '__default__' else db,
                               connect_timeout=10, read_timeout=self.read_timeout,
                               write_timeout=self.read_timeout, charset='utf8mb4',
                               init_command=limit)

    def conn(self, fresh=False):
        c = getattr(self._tl, 'c', None)
        if fresh or c is None:
            if c is not None:
                try:
                    c.close()
                except Exception:
                    pass
            c = self._connect()
            self._tl.c = c
        return c

    def version(self):
        if self.flavor == 'starrocks':          # version() is the MySQL protocol string
            return self.run(['SELECT current_version()']).scalar()
        return self.run(['SELECT version()']).scalar()

    def run(self, stmts, fresh=False, fixture=()):
        """fresh=True gives the program its own session (needed after SET)."""
        stmts = list(stmts)
        try:
            c = self.conn(fresh=fresh)
        except Exception as e:
            # a server that crashed under an earlier probe is being restarted
            if not self._recover():
                return Obs('setup_err', err='connect: ' + str(e)[:100], nstmts=len(stmts))
            try:
                c = self.conn(fresh=True)
            except Exception as e2:
                return Obs('setup_err', err='connect: ' + str(e2)[:100], nstmts=len(stmts))
        cur = c.cursor()
        outs = []
        for i, s in enumerate(stmts):
            try:
                cur.execute(s)
                rows = cur.fetchall() if cur.description else ()
            except Exception as e:
                import pymysql
                # 1000-1999 are server errors (the connection is intact); 0 is a
                # driver-internal error and 2000+ are client errors (it is not)
                server_error = isinstance(e, pymysql.err.MySQLError) and len(getattr(e, 'args', ())) > 1 \
                    and isinstance(e.args[0], int) and 1000 <= e.args[0] < 2000
                msg = str(e.args[1] if len(getattr(e, 'args', ())) > 1 else e)
                if isinstance(msg, bytes):
                    msg = msg.decode('utf-8', 'replace')
                if not server_error and not ('Lost connection' in msg or 'timed out' in msg or 'gone away' in msg):
                    # a client-side failure: the connection's state is unknown
                    try:
                        self.conn(fresh=True)
                    except Exception:
                        pass
                    st = 'setup_err' if i < len(stmts) - 1 else 'err'
                    return Obs(st, err='client: ' + msg[:110], outs=outs, failed_at=i, nstmts=len(stmts))
                if 'Lost connection' in msg or 'timed out' in msg or 'gone away' in msg:
                    if 'timed out' not in msg and not self._alive():
                        # the server died under this statement: a crash, recorded
                        # for this probe; later probes wait for the restart
                        self._tl.c = None
                        self._recover()
                        return Obs('crash', err='server died: ' + msg[:100], outs=outs, failed_at=i,
                                   nstmts=len(stmts))
                    try:
                        self.conn(fresh=True)
                    except Exception:
                        pass
                    st = 'timeout' if 'timed out' in msg else ('setup_err' if i < len(stmts) - 1 else 'err')
                    return Obs(st, err=msg[:120], outs=outs, failed_at=i, nstmts=len(stmts))
                st = 'setup_err' if i < len(stmts) - 1 else 'err'
                return Obs(st, err=msg[:120], outs=outs, failed_at=i, nstmts=len(stmts))
            outs.append('\n'.join(','.join(_render_py(x) for x in r) for r in rows))
            last_rows = [tuple(_render_py(x) for x in r) for r in rows]
            last_types = _my_kinds(cur.description)
        if fresh:
            try:
                c.close()
            except Exception:
                pass
            self._tl.c = None
        return Obs('ok', rows=last_rows if stmts else [], outs=outs, nstmts=len(stmts),
                   types=last_types if stmts else [])


_PG_TEXT_REGISTERED = False


def _pg_register_text():
    """Return every value as the server's own text."""
    global _PG_TEXT_REGISTERED
    if _PG_TEXT_REGISTERED:
        return
    import psycopg2.extensions as ext
    oids = (16, 17, 20, 21, 23, 26, 114, 700, 701, 790, 1082, 1083, 1114, 1184,
            1186, 1266, 1700, 3802, 1560, 1562, 600, 601, 602, 603, 604, 718, 869,
            650, 2950, 3614, 3615)
    t = ext.new_type(oids, 'WBT_TEXT', lambda v, c: v)
    ext.register_type(t)
    _PG_TEXT_REGISTERED = True


_PG_NUM = {20, 21, 23, 26, 700, 701, 1700}
_PG_STR = {17, 18, 19, 25, 114, 1042, 1043, 3802}


def pg_kind(typname_or_oid):
    """num | str | other for a PostgreSQL type, by OID or by pg_typeof() name."""
    names = {'bigint': 20, 'smallint': 21, 'integer': 23, 'oid': 26, 'real': 700, 'double precision': 701,
             'numeric': 1700, 'bytea': 17, '"char"': 18, 'name': 19, 'text': 25, 'json': 114,
             'character': 1042, 'character varying': 1043, 'jsonb': 3802}
    t = typname_or_oid
    if isinstance(t, str):
        t = names.get(t.strip("'"), -1)
    return 'num' if t in _PG_NUM else 'str' if t in _PG_STR else 'other'


class Postgres:
    family = 'postgres'
    UNSIGNED64 = False

    def __init__(self, name='postgres', dsn='host=127.0.0.1 port=5440 user=postgres dbname=postgres',
                 statement_timeout='5s', session_init=()):
        import psycopg2  # noqa: F401
        _pg_register_text()
        self.name, self.dsn, self.statement_timeout = name, dsn, statement_timeout
        self.session_init = tuple(session_init)
        self._tl = threading.local()

    def conn(self):
        import psycopg2
        c = getattr(self._tl, 'c', None)
        if c is None or c.closed:
            c = psycopg2.connect(self.dsn)
            if self.session_init:
                c.autocommit = True
                cur = c.cursor()
                for st in self.session_init:
                    try:
                        cur.execute(st)          # a setting older versions lack is skipped
                    except Exception:
                        pass
            c.autocommit = False
            self._tl.c = c
        return c

    def version(self):
        return self.run(['SHOW server_version']).scalar()

    def execute_autocommit(self, stmts):
        import psycopg2
        c = psycopg2.connect(self.dsn)
        c.autocommit = True
        cur = c.cursor()
        for s in stmts:
            cur.execute(s)
        c.close()

    def run(self, stmts, fresh=False, fixture=()):
        stmts = list(fixture) + list(stmts)
        try:
            c = self.conn()
        except Exception as e:
            return Obs('setup_err', err='connect: ' + str(e)[:100], nstmts=len(stmts))
        cur = c.cursor()
        outs, last_rows, last_types = [], [], []
        try:
            cur.execute("SET LOCAL statement_timeout = '%s'" % self.statement_timeout)
            for i, s in enumerate(stmts):
                try:
                    cur.execute(s)
                    rows = cur.fetchall() if cur.description else []
                except Exception as e:
                    msg = (getattr(e, 'pgerror', None) or str(e)).strip()
                    msg = re.sub(r'^ERROR:\s*', '', msg).splitlines()[0] if msg else 'error'
                    st = 'setup_err' if i < len(stmts) - 1 else 'err'
                    if 'statement timeout' in msg:
                        st = 'timeout'
                    return Obs(st, err=msg[:120], outs=outs, failed_at=i, nstmts=len(stmts))
                outs.append('\n'.join(','.join(_render_py(x) for x in r) for r in rows))
                last_rows = [tuple(_render_py(x) for x in r) for r in rows]
                last_types = [pg_kind(d[1]) for d in (cur.description or ())]
            return Obs('ok', rows=last_rows, outs=outs, nstmts=len(stmts), types=last_types)
        finally:
            try:
                c.rollback()
            except Exception:
                self._tl.c = None


class ClickHouseHTTP:
    """ClickHouse over HTTP. A program runs in its own session (temporary
    tables and SET are per session), one statement per request; the result is
    read as TabSeparatedWithNamesAndTypes, so the server's own text rendering
    and the column types are both kept. Every request carries a time and a
    memory limit, so no probe can stall the server or exhaust the machine."""
    family = 'clickhouse'
    UNSIGNED64 = True

    def __init__(self, name='clickhouse', host='127.0.0.1', port=8123, timeout=8,
                 max_memory=2 * 1024 ** 3):
        import requests  # noqa: F401
        self.name, self.url, self.timeout, self.max_memory = name, 'http://%s:%d/' % (host, port), timeout, max_memory
        self._tl = threading.local()
        self._n = 0
        self._lock = threading.Lock()

    def _session(self):
        import requests
        s = getattr(self._tl, 's', None)
        if s is None:
            s = requests.Session()
            self._tl.s = s
        return s

    def version(self):
        return self.run(['SELECT version()']).scalar()

    def _post(self, sid, sql, fmt):
        params = {'session_id': sid, 'session_timeout': '60', 'max_execution_time': str(self.timeout),
                  'max_memory_usage': str(self.max_memory), 'output_format_tsv_crlf_end_of_line': '0',
                  'max_result_bytes': str(1 << 24), 'result_overflow_mode': 'throw'}
        body = sql if not fmt else sql + '\nFORMAT TabSeparatedWithNamesAndTypes'
        return self._session().post(self.url, params=params, data=body.encode('utf-8'),
                                    timeout=self.timeout + 10)

    def run(self, stmts, fresh=False, fixture=()):
        import requests
        stmts = list(fixture) + list(stmts)
        with self._lock:
            self._n += 1
            sid = 'wbt-%d-%d-%d' % (os.getpid(), threading.get_ident() % 100000, self._n)
        outs = []
        last = Obs('ok', rows=[], nstmts=len(stmts))
        for i, st in enumerate(stmts):
            st = st.strip().rstrip(';')
            is_query = bool(re.match(r'\s*(SELECT|WITH|SHOW|DESCRIBE|DESC|EXPLAIN|EXISTS|VALUES)\b', st, re.I)) \
                and not re.search(r'\bFORMAT\s+\w+\s*$', st, re.I)
            try:
                r = self._post(sid, st, is_query)
            except requests.exceptions.Timeout:
                return Obs('timeout', err='timeout', outs=outs, failed_at=i, nstmts=len(stmts))
            except (requests.exceptions.ChunkedEncodingError, requests.exceptions.ContentDecodingError) as e:
                # the server started the answer and then failed (a memory limit while streaming
                # a huge array): an error answer, not a harness fault
                if not self._alive():
                    return Obs('crash', err='connection: ' + str(e)[:80], outs=outs, failed_at=i, nstmts=len(stmts))
                st_ = 'setup_err' if i < len(stmts) - 1 else 'err'
                return Obs(st_, err='response ended early', outs=outs, failed_at=i, nstmts=len(stmts))
            except requests.exceptions.ConnectionError as e:
                # the server went away: a crash if it does not answer a ping
                return Obs('crash' if not self._alive() else 'setup_err',
                           err='connection: ' + str(e)[:80], outs=outs, failed_at=i, nstmts=len(stmts))
            if r.status_code != 200:
                msg = r.content[:4096].decode('utf-8', 'replace')     # only its first line is kept
                msg = re.sub(r'^Code: \d+\. DB::Exception: ', '', msg).split('\n')[0]
                st_ = 'setup_err' if i < len(stmts) - 1 else 'err'
                if 'TIMEOUT_EXCEEDED' in msg or 'Timeout exceeded' in msg:
                    st_ = 'timeout'
                return Obs(st_, err=msg[:120], outs=outs, failed_at=i, nstmts=len(stmts))
            if not is_query:
                outs.append('')
                continue
            text = r.content.decode('utf-8', 'replace')
            lines = text.split('\n')
            if lines and lines[-1] == '':
                lines.pop()
            if len(lines) < 2:
                outs.append('')
                last = Obs('ok', rows=[], outs=outs, nstmts=len(stmts))
                continue
            types = lines[1].split('\t')
            rows = [tuple(_ch_render(v, t) for v, t in zip(l.split('\t'), types)) for l in lines[2:]]
            outs.append('\n'.join(','.join(r) for r in rows))
            last = Obs('ok', rows=rows, outs=outs, nstmts=len(stmts), types=[_ch_kind(t) for t in types])
        return last

    def _alive(self):
        import requests
        try:
            return requests.get(self.url + 'ping', timeout=5).status_code == 200
        except Exception:
            return False


_CH_NUM = re.compile(r'^(Nullable\()?(U?Int\d+|Float\d+|Decimal(\d+)?\(.*\)|BFloat16)\)?$')
_CH_STR = re.compile(r'^(Nullable\()?(String|FixedString\(\d+\)|LowCardinality\((Nullable\()?String\)?\))\)?$')


def _ch_kind(t):
    return 'num' if _CH_NUM.match(t) else 'str' if _CH_STR.match(t) else 'other'


_CH_ESC = re.compile(r'\\(.)', re.S)
_CH_MAP = {'t': '\t', 'n': '\n', 'r': '\r', '0': '\0', '\\': '\\', "'": "'", 'b': '\b', 'f': '\f'}


def _ch_unescape(v):
    """TSV escapes: a backslash and the next character. The character loop this
    replaces spent most of a ClickHouse run's time on large string results;
    the answer is the same (a trailing lone backslash stays)."""
    if '\\' not in v:
        return v
    return _CH_ESC.sub(lambda m: _CH_MAP.get(m.group(1), m.group(1)), v)


def _ch_render(v, t):
    """TSV text to the quoted form the other adapters produce: numbers bare,
    everything else quoted, NULL as NULL."""
    if v == '\\N':
        return 'NULL'
    if _CH_NUM.match(t):
        return v
    s = _ch_unescape(v)
    if len(s) > (1 << 20):
        import hashlib
        return "'<%d chars sha1:%s>'" % (len(s), hashlib.sha1(s.encode('utf-8', 'replace')).hexdigest()[:16])
    return "'" + s.replace("'", "''") + "'"


_DUCK_NUM = re.compile(r'^(U?(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT)|FLOAT|DOUBLE|DECIMAL\(\d+,\d+\))$')


def kind_of_typename(engine, t):
    """num | str | other | None for a type name reported in a slot's type
    column: SQLite typeof(), PostgreSQL pg_typeof(), DuckDB typeof(),
    ClickHouse toTypeName()."""
    if engine == 'sqlite':
        return {'integer': 'num', 'real': 'num', 'text': 'str', 'blob': 'str'}.get(t.lower())
    if engine in ('postgres', 'cockroach'):
        return pg_kind(t.lower())
    if engine == 'duckdb':
        u = t.upper()
        return 'num' if _DUCK_NUM.match(u) else 'str' if u in ('VARCHAR', 'BLOB') else 'other'
    if engine == 'clickhouse':
        return _ch_kind(t)
    if engine == 'datafusion':                   # arrow_typeof()
        return _df_kind(t)
    if engine == 'materialize':                   # pg_typeof names, plus uint2/4/8
        return Materialize.kind(t.lower())
    if engine == 'databend':                      # typeof() names
        return _databend_kind(t)
    return None


# ------------------------------------------------------------------------------
# Apache DataFusion. DataFusion is a library, so the adapter runs it in worker
# processes.
# ------------------------------------------------------------------------------
import atexit
import hashlib
import json
import queue
import select
import sys
import time

_DF_NUM = re.compile(r'^(U?Int(8|16|32|64)|Float(16|32|64)|Decimal(32|64|128|256)\(\d+, *-?\d+\))$')
_DF_STR = re.compile(r'^(Utf8|LargeUtf8|Utf8View|Binary|LargeBinary|BinaryView|FixedSizeBinary\(\d+\))$')
_DF_BIG = 1 << 20      # a value over 1 MB is reduced to its length and a hash, as _digest does
# a panic that is really an allocation the worker's memory limit refused
_DF_MEM = re.compile(r'memory allocation|out of memory|Cannot allocate memory|failed to spawn thread|'
                     r'os error 12|bad_alloc')


def _df_kind(t):
    """num | str | other for a DataFusion arrow_typeof() name ('Int64', 'Utf8View',
    'Decimal128(38, 10)', 'List(Int64)', 'Dictionary(Int32, Utf8)')."""
    t = (t or '').strip()
    m = re.match(r'^Dictionary\(\s*\w+\s*,\s*(.+)\)$', t)
    if m:
        return _df_kind(m.group(1))
    return 'num' if _DF_NUM.match(t) else 'str' if _DF_STR.match(t) else 'other'


def _df_type_kind(t):
    """num | str | other for a pyarrow type (Obs.types of a DataFusion result)."""
    import pyarrow as pa
    T = pa.types
    if isinstance(t, pa.ExtensionType):
        return _df_type_kind(t.storage_type)
    if T.is_dictionary(t):
        return _df_type_kind(t.value_type)
    if T.is_integer(t) or T.is_floating(t) or T.is_decimal(t):
        return 'num'
    if T.is_string(t) or T.is_large_string(t) or T.is_string_view(t) or T.is_binary(t) or \
            T.is_large_binary(t) or T.is_binary_view(t) or T.is_fixed_size_binary(t):
        return 'str'
    return 'other'


def _df_quote(s):
    if s is None:
        return 'NULL'
    if len(s) > _DF_BIG:
        return "'<%d chars sha1:%s>'" % (len(s), hashlib.sha1(s.encode('utf-8', 'replace')).hexdigest()[:16])
    return "'" + s.replace("'", "''") + "'"


def _df_text(arr, text):
    """Strings (text=True) and binary values. A large array is not turned into
    Python objects whole: values over 1 MB are hashed from the Arrow buffer."""
    import pyarrow as pa
    import pyarrow.compute as pc
    if arr.nbytes <= 4 * _DF_BIG:
        xs = arr.to_pylist()
        return [_df_quote(x) for x in xs] if text else [_render_py(x) for x in xs]
    if pa.types.is_string_view(arr.type):
        arr = arr.cast(pa.large_string())
    elif pa.types.is_binary_view(arr.type):
        arr = arr.cast(pa.large_binary())
    sizes = (pc.utf8_length(arr) if text else pc.binary_length(arr)).to_pylist()
    out = []
    for i, n in enumerate(sizes):
        if n is None:
            out.append('NULL')
        elif n > _DF_BIG:
            h = hashlib.sha1(memoryview(arr[i].as_buffer())).hexdigest()[:16]
            out.append("'<%d %s sha1:%s>'" % (n, 'chars' if text else 'bytes', h))
        else:
            x = arr[i].as_py()
            out.append(_df_quote(x) if text else _render_py(x))
    return out


def _df_trim_fraction(s):
    """'2020-01-01 00:00:01.500000000' -> '2020-01-01 00:00:01.5': Arrow prints
    every digit of the unit; trailing zeros of the fraction carry nothing."""
    m = re.match(r'^(.*\d\d:\d\d:\d\d)\.(\d+)(.*)$', s)
    if not m:
        return s
    frac = m.group(2).rstrip('0')
    return m.group(1) + ('.' + frac if frac else '') + m.group(3)


def _df_intervals(arr):
    """Intervals from their storage: (months, days, nanoseconds), (days,
    milliseconds) or months."""
    import struct
    fmt, form = {128: ('<iiq', "'%d months %d days %d ns'"), 64: ('<ii', "'%d days %d ms'"),
                 32: ('<i', "'%d months'")}[arr.type.bit_width]
    w = struct.calcsize(fmt)
    buf = arr.buffers()[1]
    nulls = arr.is_null().to_pylist()
    return ['NULL' if nulls[i] else form % struct.unpack_from(fmt, buf, (arr.offset + i) * w)
            for i in range(len(arr))]


def _df_cells(arr):
    """One Arrow array rendered the way the shell adapters' quote mode renders
    a column: numbers bare, text single-quoted with '' escaping, NULL as NULL,
    binary as text or X'..'. Other values are quoted text: dates and times in
    SQL text form, intervals and durations by their fields, lists, maps and
    structs as [..] and {..} of their rendered elements. Two different values
    never render alike."""
    import pyarrow as pa
    import pyarrow.compute as pc
    t = arr.type
    T = pa.types
    if isinstance(t, pa.ExtensionType):
        return _df_cells(arr.storage)
    if T.is_dictionary(t):
        return _df_cells(arr.dictionary_decode())
    if T.is_null(t):
        return ['NULL'] * len(arr)
    if T.is_boolean(t):
        return ['NULL' if x is None else ('true' if x else 'false') for x in arr.to_pylist()]
    if T.is_integer(t):
        return ['NULL' if x is None else str(x) for x in arr.to_pylist()]
    if T.is_floating(t):
        # the exact value, as _render_py prints a float: a float32's own shortest text
        # ('9.223372e+18' for 2^63) reads as a smaller number than an Int64 2^63 - 1
        return ['NULL' if x is None else repr(float(x)) for x in arr.to_pylist()]
    if T.is_decimal(t):
        return ['NULL' if x is None else format(x, 'f') for x in arr.to_pylist()]
    if T.is_string(t) or T.is_large_string(t) or T.is_string_view(t):
        return _df_text(arr, True)
    if T.is_binary(t) or T.is_large_binary(t) or T.is_binary_view(t) or T.is_fixed_size_binary(t):
        return _df_text(arr, False)
    if T.is_interval(t):
        return _df_intervals(arr)
    if T.is_duration(t):
        return ['NULL' if x is None else "'%d %s'" % (x, t.unit) for x in arr.cast(pa.int64()).to_pylist()]
    if T.is_date(t) or T.is_timestamp(t) or T.is_time(t):
        # Arrow's own text (a value out of chrono's range prints with its raw count)
        return ['NULL' if x is None else _df_quote(_df_trim_fraction(x))
                for x in pc.cast(arr, pa.string()).to_pylist()]
    if T.is_list(t) or T.is_large_list(t) or T.is_fixed_size_list(t) or T.is_list_view(t) or \
            T.is_large_list_view(t):
        out = []
        for i in range(len(arr)):
            v = arr[i].values
            out.append('NULL' if v is None else _df_quote('[' + ', '.join(_df_cells(v)) + ']'))
        return out
    if T.is_map(t):
        out = []
        for i in range(len(arr)):
            v = arr[i].values
            if v is None:
                out.append('NULL')
                continue
            ks, vs = [_df_cells(c) for c in v.flatten()]
            out.append(_df_quote('{' + ', '.join('%s: %s' % kv for kv in zip(ks, vs)) + '}'))
        return out
    if T.is_struct(t):
        names = [t.field(k).name for k in range(t.num_fields)]
        kids = [_df_cells(c) for c in arr.flatten()]
        nulls = arr.is_null().to_pylist()
        return ['NULL' if nulls[i] else
                _df_quote('{' + ', '.join('%s: %s' % (nm, kd[i]) for nm, kd in zip(names, kids)) + '}')
                for i in range(len(arr))]
    try:
        return ['NULL' if x is None else _df_quote(x) for x in pc.cast(arr, pa.string()).to_pylist()]
    except Exception:
        pass
    try:
        return ['NULL' if x is None else _df_quote(repr(x)) for x in arr.to_pylist()]
    except Exception:
        return [_df_quote('<%s>' % t)] * len(arr)


def _df_result(batches, schema):
    """(rows, kinds) of one statement's result. Every value over 1 MB is already
    a digest, so a row is small; only a result of many rows can be large, and
    past 16 MB the rows after the first become one digest row (the first row,
    which the measures read, stays as it is)."""
    kinds = [_df_type_kind(f.type) for f in schema]
    cols = [[] for _ in range(len(schema))]
    for b in batches:
        for j in range(b.num_columns):
            cols[j] += _df_cells(b.column(j))
    rows = [list(r) for r in zip(*cols)] if cols else []
    if len(rows) > 1 and sum(len(c) + 1 for r in rows for c in r) > 16 * _DF_BIG:
        text = '\n'.join(','.join(r) for r in rows[1:])
        rows = [rows[0], ["'<%d rows %d chars sha1:%s>'" % (
            len(rows) - 1, len(text), hashlib.sha1(text.encode('utf-8', 'replace')).hexdigest()[:16])]]
    return rows, kinds


def _df_program(ctx, stmts, pfd):
    """Run a program's statements in order in one fresh SessionContext; the
    last statement's result is the observation."""
    outs, n = [], len(stmts)
    for i, st in enumerate(stmts):
        os.pwrite(pfd, b'%12d' % i, 0)             # read by the parent if this statement kills the worker
        try:
            df = ctx.sql(st)
            batches = df.collect()                  # DML is lazy until collected; DDL and SET run in sql()
            rows, kinds = _df_result(batches, df.schema())
        except BaseException as e:                  # a Rust panic arrives as pyo3's PanicException
            msg = str(e).strip() or type(e).__name__
            first = re.sub(r'^DataFusion error:\s*', '', msg.splitlines()[0]).strip() or 'error'
            pos = 'setup_err' if i < n - 1 else 'err'
            panic = type(e).__name__ == 'PanicException' or re.search(r'\bpanicked\b', msg) is not None
            if isinstance(e, MemoryError) or (panic and _DF_MEM.search(msg)):
                return {'status': pos, 'err': ('memory limit: ' + first)[:120], 'failed_at': i, 'outs': outs,
                        'exit': True}
            if panic:                               # the worker is replaced: no state outlives a panic
                return {'status': 'crash', 'err': ('panic: ' + first)[:120], 'failed_at': i, 'outs': outs,
                        'exit': True}
            return {'status': pos, 'err': first[:120], 'failed_at': i, 'outs': outs}
        if i < n - 1:
            outs.append('\n'.join(','.join(r) for r in rows))
        else:
            return {'status': 'ok', 'rows': rows, 'types': kinds, 'outs': outs}
    return {'status': 'ok', 'rows': [], 'types': [], 'outs': outs}


def _df_worker_main():
    """A DataFusionPy worker process: one JSON program per line on stdin, run in
    a fresh SessionContext inside a fresh working directory (a test's COPY or
    external table writes there and is removed with it), one JSON answer per
    line on a private copy of stdout. argv: progress file, working directory,
    memory headroom (bytes), target partitions, memory pool (bytes), programs
    before the worker retires."""
    import resource
    import shutil
    import signal
    signal.signal(signal.SIGINT, signal.SIG_IGN)     # the parent decides when a worker ends
    # no file a program writes may pass 4 GB: the write fails (EFBIG), the worker lives
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE, (4 << 30, 4 << 30))
    out = os.fdopen(os.dup(1), 'w', encoding='ascii')
    os.dup2(2, 1)                                    # anything else printed goes to the worker's log
    progress, base, headroom, parts, pool, recycle = sys.argv[1:7]
    import datafusion
    from datafusion import RuntimeEnvBuilder, SessionConfig, SessionContext
    cfg = SessionConfig({'datafusion.catalog.information_schema': 'true',
                         'datafusion.execution.target_partitions': parts})
    rt = RuntimeEnvBuilder().with_greedy_memory_pool(int(pool)).with_disk_manager_disabled()
    SessionContext(cfg, rt).sql('SELECT 1').collect()    # the runtime and its threads exist from here on
    if int(headroom) > 0:
        # an address-space limit above what the warm worker maps: an allocation past it
        # fails (Rust aborts with 'memory allocation of N bytes failed'), never the machine
        with open('/proc/self/statm') as f:
            lim = int(f.read().split()[0]) * resource.getpagesize() + int(headroom)
        resource.setrlimit(resource.RLIMIT_AS, (lim, lim))
    pfd = os.open(progress, os.O_RDWR | os.O_CREAT, 0o644)
    out.write(json.dumps({'ready': True, 'pid': os.getpid(), 'package': datafusion.__version__}) + '\n')
    out.flush()
    n = 0
    while True:
        line = sys.stdin.buffer.readline()
        if not line:
            return
        stmts = json.loads(line)['stmts']
        n += 1
        wd = os.path.join(base, 'p%d-%d' % (os.getpid(), n))
        os.makedirs(wd, exist_ok=True)
        os.chdir(wd)
        try:
            ans = _df_program(SessionContext(cfg, rt), stmts, pfd)
        except BaseException as e:
            ans = {'status': 'setup_err', 'err': 'context: ' + str(e)[:100], 'failed_at': 0, 'exit': True}
        finally:
            os.chdir(base)
            shutil.rmtree(wd, ignore_errors=True)
        if n >= int(recycle):
            ans['exit'] = True                       # a fresh process now and then: nothing accumulates
        out.write(json.dumps(ans) + '\n')
        out.flush()
        if ans.get('exit'):
            os._exit(0)


_DF_PKG_PARENT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DF_BOOT = ("import sys; sys.path[:] = [p for p in sys.path if p not in ('', '.')]; "
            "sys.path.insert(0, %r); from collider.engines import _df_worker_main; _df_worker_main()")


class _DFWorker:
    """One worker process of a DataFusionPy pool; one thread uses it at a time."""

    def __init__(self, eng, k):
        self.eng, self.k = eng, k
        self.dir = os.path.join(eng.workdir, 'w%d' % k)
        self.progress = os.path.join(self.dir, 'progress')
        self.errlog = os.path.join(self.dir, 'stderr.log')
        self.proc, self.buf = None, bytearray()

    def _spawn(self):
        e = self.eng
        os.makedirs(self.dir, exist_ok=True)
        if os.path.exists(self.errlog) and os.path.getsize(self.errlog) > (64 << 20):
            os.replace(self.errlog, self.errlog + '.1')
        tmp = os.path.join(e.workdir, 'tmp')         # temporary files stay beside the worker, never in /tmp
        os.makedirs(tmp, exist_ok=True)
        env = dict(os.environ, TOKIO_WORKER_THREADS=str(e.tokio_threads), MIMALLOC_ARENA_RESERVE='65536',
                   RUST_BACKTRACE='0', PYTHONDONTWRITEBYTECODE='1', TMPDIR=tmp)
        with open(self.errlog, 'ab') as err:
            self.proc = subprocess.Popen(
                [e.python, '-c', _DF_BOOT % _DF_PKG_PARENT, self.progress, self.dir, str(e.headroom),
                 str(e.target_partitions), str(e.memory_pool), str(e.recycle)],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err, cwd=self.dir, env=env,
                close_fds=True)
        self.buf = bytearray()
        try:
            ready = json.loads(bytes(self._readline(time.monotonic() + 120)))
        except Exception as ex:
            tail = self._tail(0)
            self._kill()
            raise RuntimeError('datafusion worker did not start: %r %s' % (ex, tail[-300:]))
        e.package_version = ready.get('package', '')

    def _readline(self, deadline):
        fd = self.proc.stdout.fileno()
        poller = select.poll()
        poller.register(fd, select.POLLIN | select.POLLHUP | select.POLLERR)
        while True:
            k = self.buf.find(b'\n')
            if k >= 0:
                line = self.buf[:k]
                del self.buf[:k + 1]
                return line
            rem = deadline - time.monotonic()
            if rem <= 0 or not poller.poll(max(1, int(rem * 1000))):
                raise TimeoutError
            chunk = os.read(fd, 1 << 20)
            if not chunk:
                raise EOFError
            self.buf += chunk

    def _progress(self):
        try:
            with open(self.progress, 'rb') as f:
                return int(f.read(12).strip() or -1)
        except (OSError, ValueError):
            return -1

    def _tail(self, off, n=8192):
        try:
            with open(self.errlog, 'rb') as f:
                f.seek(max(off, os.path.getsize(self.errlog) - n))
                return f.read().decode('utf-8', 'replace')
        except OSError:
            return ''

    def _kill(self):
        p, self.proc = self.proc, None
        if p is not None:
            try:
                p.kill()
                p.wait(timeout=30)
            except Exception:
                pass
            self._sweep()

    def _reap(self):
        p, self.proc = self.proc, None
        if p is not None:
            try:
                p.wait(timeout=30)
            except Exception:
                p.kill()
            self._sweep()

    def _sweep(self):
        """The working directory of a program whose worker was killed is not
        removed by the worker: remove it here."""
        import glob
        import shutil
        for d in glob.glob(os.path.join(self.dir, 'p[0-9]*-[0-9]*')):
            shutil.rmtree(d, ignore_errors=True)

    def _died(self, n, off):
        """The worker ended under the program: an allocation past the memory limit
        (a rejection, like the other adapters' memory limits), or a crash."""
        rc = None
        try:
            rc = self.proc.wait(timeout=30)
        except Exception:
            pass
        self._kill()
        tail = self._tail(off)
        i = self._progress()
        pos = 'setup_err' if 0 <= i < n - 1 else 'err'
        m = re.search(r'memory allocation of \d+ bytes failed|std::bad_alloc|MemoryError', tail)
        if m:
            return Obs(pos, err=('memory limit: ' + m.group(0))[:120], failed_at=i, nstmts=n)
        why = ('signal %d' % -rc) if rc is not None and rc < 0 else 'exit %s' % rc
        lines = [l.strip() for l in tail.splitlines() if l.strip()]
        key = [l for l in lines if re.search(r'panicked|overflow|fatal|error|segmentation|abort', l, re.I)]
        return Obs('crash', err=('worker died (%s): %s' % (why, (key or lines or [''])[-1]))[:120],
                   failed_at=i, nstmts=n)

    def run(self, stmts):
        n = len(stmts)
        if self.proc is None or self.proc.poll() is not None:
            self._spawn()
        fd = os.open(self.progress, os.O_WRONLY | os.O_CREAT, 0o644)
        os.pwrite(fd, b'%12d' % -1, 0)
        os.close(fd)
        off = os.path.getsize(self.errlog)
        try:
            self.proc.stdin.write((json.dumps({'stmts': stmts}) + '\n').encode('ascii'))
            self.proc.stdin.flush()
            line = self._readline(time.monotonic() + self.eng.timeout)
        except TimeoutError:
            i = self._progress()
            self._kill()                             # the next program gets a new worker
            return Obs('timeout', err='timeout', failed_at=i, nstmts=n)
        except (EOFError, OSError):                  # BrokenPipeError is an OSError
            return self._died(n, off)
        try:
            a = json.loads(bytes(line))
        except ValueError:
            self._kill()
            raise RuntimeError('datafusion worker: unreadable answer %r' % bytes(line[:200]))
        if a.get('exit'):
            self._reap()
        if a['status'] == 'ok':
            rows = [tuple(r) for r in a.get('rows', [])]
            outs = a.get('outs', []) + [_digest('\n'.join(','.join(r) for r in rows))]
            return Obs('ok', rows=rows, outs=outs, nstmts=n, types=a.get('types', []))
        return Obs(a['status'], err=a.get('err', ''), outs=a.get('outs', []), failed_at=a.get('failed_at', -1),
                   nstmts=n)


class DataFusionPy:
    """Apache DataFusion through its Python package (`pip install datafusion`).

    DataFusion is a library, so the engine runs in a small pool of persistent
    worker processes (one per harness thread), each speaking JSON over pipes.
    Every program runs in a fresh SessionContext (statements in order, the last
    one observed) and a fresh working directory, so no probe sees another's
    tables, settings or files. information_schema is on (catalog, settings read
    back through df_settings); target_partitions is 4, as in DataFusion's own
    sqllogictest runner; a 2 GB memory pool and no spill files, like the DuckDB
    adapter's memory_limit.

    A Rust panic, a hang or a crash never reaches the harness:
      timeout  a program that runs past `timeout` (8 s) kills its worker; the
               next program gets a new one; Obs('timeout')
      crash    a worker that dies under a program (a signal, a stack overflow
               abort), or a statement that panics (pyo3's PanicException, after
               which the worker is replaced); Obs('crash', err=...)
      memory   each worker has an address-space limit `headroom` (3 GB) above
               its warm size, so a probe that asks for gigabytes (a 2^32-element
               result) cannot exhaust the machine. An allocation the limit
               refuses aborts the worker ('memory allocation of N bytes
               failed'): a rejection, Obs('err' or 'setup_err'), as a memory
               limit error is on the other adapters, not a crash
      files    a program writes only inside its own working directory, and no
               file past 4 GB; TMPDIR is under `workdir`, never /tmp

    Results are rendered as the shell adapters' quote mode renders them: numbers
    bare (floats exactly, as _render_py prints them), text single-quoted with ''
    escaping, NULL as NULL, rows as tuples of strings, values over 1 MB digested
    as _digest does (a result of many rows past 16 MB keeps its first row and
    digests the rest); Obs.types gives num | str | other per column from the
    Arrow schema."""
    family = 'datafusion'
    name = 'datafusion'
    # 18446744073709551615 parses as a UInt64 literal (2^64 and larger read as Float64,
    # as do integers below -2^63)
    UNSIGNED64 = True

    def __init__(self, name='datafusion', procs=16, timeout=8, workdir=None, target_partitions=4,
                 memory_pool=2 << 30, headroom=3 << 30, tokio_threads=2, recycle=20000, python=None):
        self.name, self.timeout = name, timeout
        self.workdir = workdir or tempfile.mkdtemp(prefix='wbt-datafusion-')
        os.makedirs(self.workdir, exist_ok=True)
        self.target_partitions, self.memory_pool, self.headroom = target_partitions, memory_pool, headroom
        self.tokio_threads, self.recycle = tokio_threads, recycle
        self.python = python or sys.executable
        self.package_version = ''
        self._workers = [_DFWorker(self, k) for k in range(max(1, procs))]
        self._idle = queue.LifoQueue()
        for w in self._workers:
            self._idle.put(w)
        atexit.register(self.close)

    def version(self):
        from .core import unquote
        return unquote(self.run(['SELECT version()']).scalar())

    def run(self, stmts, fresh=False, fixture=()):
        stmts = list(fixture) + list(stmts)
        w = self._idle.get()
        try:
            return w.run(stmts)
        finally:
            self._idle.put(w)

    def close(self):
        for w in self._workers:
            w._kill()

# ----------------------------------------------------------------- MonetDB ---
# Column types as the server names them in a result header. Numbers are sent
# bare and compared as numbers; text, binary and JSON are measured by length;
# the rest (dates, times, intervals, booleans, inet, uuid, geometry, oid) is
# neither, as for PostgreSQL.
_MDB_NUM = {'tinyint', 'smallint', 'int', 'bigint', 'hugeint', 'serial', 'bigserial', 'real', 'float',
            'double', 'decimal', 'shortint', 'mediumint', 'longint', 'wrd'}
_MDB_STR = {'char', 'varchar', 'clob', 'str', 'string', 'blob', 'json', 'url', 'xml'}
# statements that change the session rather than the transaction (SET SCHEMA,
# SET TIME ZONE, CALL sys.setworkerlimit(...), PREPARE, temporary tables): the
# session is closed after a program that ran one, so no probe sees another's
# settings, current schema or prepared statements
_MDB_SESSION = re.compile(r'(^|;)\s*(SET|CALL|DECLARE|PREPARE|DEALLOCATE|'
                          r'(CREATE|DROP)\s+((LOCAL|GLOBAL)\s+)?TEMP(ORARY)?)\b', re.I)
# transaction control would end the probe's transaction (a COMMIT inside it
# commits the probe's tables): refused, so stmt.validate drops it from a setup
_MDB_TXN = re.compile(r'^\s*(BEGIN|END)(\s+(TRANSACTION|WORK))?\s*;?\s*$|'
                      r'(^|;)\s*(COMMIT|ROLLBACK(?!\s+(WORK\s+)?TO\b)|START\s+TRANSACTION)\b', re.I)
_MDB_CURSOR = None


def _mdb_value(raw):
    """One value of the MAPI text protocol: None for NULL, the decoded string
    for a quoted (string-like) value, else the server's own text."""
    if raw == 'NULL':
        return None
    if raw[:1] == '"':
        from pymonetdb.sql.pythonize import strip
        return strip(raw)
    return raw


def _mdb_kind(t):
    t = (t or '').lower()
    return 'num' if t in _MDB_NUM else 'str' if t in _MDB_STR else 'other'


def _mdb_render(v, kind):
    """Like _render_py: numbers bare, everything else single-quoted with ''
    escaping, NULL as NULL, a value over 1 MB as its length and hash."""
    if v is None:
        return 'NULL'
    if kind == 'num':
        return v
    if len(v) > (1 << 20):
        import hashlib
        return "'<%d chars sha1:%s>'" % (len(v), hashlib.sha1(v.encode('utf-8', 'replace')).hexdigest()[:16])
    return "'" + v.replace("'", "''") + "'"


def _mdb_cursor_class():
    """A pymonetdb cursor that keeps the server's text (pymonetdb would turn a
    DECIMAL into a Python Decimal, a DOUBLE into a float, a DATE into a date)."""
    global _MDB_CURSOR
    if _MDB_CURSOR is None:
        from pymonetdb.exceptions import InterfaceError
        from pymonetdb.sql.cursors import Cursor

        class RawCursor(Cursor):
            def _parse_tuple(self, line):
                elements = line[1:-1].split(',\t')
                if len(elements) != len(self.description):
                    self._exception_handler(InterfaceError, "length of row doesn't match header")
                return tuple(_mdb_value(e.strip()) for e in elements)
        _MDB_CURSOR = RawCursor
    return _MDB_CURSOR


class MonetDB:
    """MonetDB over MAPI (pymonetdb), one connection per thread. Every program
    runs inside a transaction that is rolled back (autocommit off, as for
    PostgreSQL), under the server's statement time limit
    (sys.setquerytimeout, seconds), a per-session memory limit
    (sys.setmemorylimit, MB) and a client read timeout. Values are the
    server's own text (text protocol, binary result sets off), rendered like
    _render_py; Obs.types per column from the result header. The session time
    zone is UTC, not the client's.

    The memory limit bounds the columns one probe can build: a value of 2^32
    reaching a size (generate_series(1, N)) made the server materialize
    billions of values in a memory-mapped heap in its database farm, i.e. tens
    of GB on disk (a harness fault of the trial run). Over the limit, the
    statement fails with 'Could not allocate memory', a rejection.

    monetdbd restarts a server that died on the next connection. A program
    whose connection drops while the server restarts (its pid changes) is run
    once more, alone, after the restart: it is recorded as a 'crash' only if it
    brings the server down again, so the other probes in flight when a probe
    crashed the server are not blamed for it."""
    family = 'monetdb'
    # MonetDB has no unsigned 64-bit integer type. It has HUGEINT (128 bits): the
    # literal 18446744073709551615 (2^64 - 1) is typed hugeint, like every integer
    # literal above 2^63 - 1, so N + 2^64 is a wider signed integer, never the
    # unsigned 64-bit pattern of a negative N. (The most negative value of each
    # integer type is that type's NULL: -2^63 is not a BIGINT here.)
    UNSIGNED64 = False

    def __init__(self, name='monetdb', host='127.0.0.1', port=50000, user='monetdb', password='monetdb',
                 database='monetdb', query_timeout=5, memory_limit=2048, read_timeout=30, max_rows=100000,
                 recover_wait=180):
        import pymonetdb  # noqa: F401
        self.name, self.host, self.port = name, host, port
        self.user, self.password, self.database = user, password, database
        self.query_timeout, self.memory_limit, self.read_timeout = query_timeout, memory_limit, read_timeout
        self.max_rows, self.recover_wait = max_rows, recover_wait
        self._tl = threading.local()
        self._rerun = threading.Lock()         # re-runs after a server restart, one at a time
        self._lock = threading.Lock()
        self.restarts_seen, self.crashes = 0, 0
        c, _ = self._connect()
        c.close()

    def _connect(self):
        """A new session with the statement time limit, the memory limit and the
        read timeout, and the pid of the server process behind it (a restarted
        server has a new one)."""
        import pymonetdb
        c = pymonetdb.connect(database=self.database, hostname=self.host, port=self.port,
                              username=self.user, password=self.password, autocommit=True,
                              binary=0, timezone=0, connect_timeout=10)
        try:
            cur = c.cursor()
            cur.execute('CALL sys.setquerytimeout(%d)' % self.query_timeout)
            cur.execute('CALL sys.setmemorylimit(%d)' % self.memory_limit)
            cur.execute("SELECT value FROM sys.environment WHERE name = 'monet_pid'")
            pid = cur.fetchall()[0][0]
            cur.close()
            c.set_autocommit(False)
            c.mapi.sock.settimeout(self.read_timeout)
        except Exception:
            try:
                c.close()
            except Exception:
                pass
            raise
        return c, pid

    def _connect_wait(self):
        """Connect, waiting while monetdbd restarts a server that died."""
        import time
        t0 = time.time()
        while True:
            try:
                return self._connect()
            except Exception:
                if time.time() - t0 > self.recover_wait:
                    raise
                time.sleep(1)

    def conn(self):
        c = getattr(self._tl, 'c', None)
        if c is None:
            c, pid = self._connect_wait()
            self._tl.c, self._tl.pid = c, pid
        return c

    def _drop(self):
        c = getattr(self._tl, 'c', None)
        self._tl.c = None
        if c is not None:
            try:
                c.close()
            except Exception:
                pass

    def _server_pid(self):
        try:
            c, pid = self._connect_wait()
        except Exception:
            return None
        try:
            c.close()
        except Exception:
            pass
        return pid

    def version(self):
        o = self.run(["SELECT name, value FROM sys.environment "
                      "WHERE name IN ('monet_version', 'monet_release', 'revision')"])
        d = {r[0].strip("'"): r[1].strip("'") for r in o.rows}
        return '%s (%s, revision %s)' % (d.get('monet_version'), d.get('monet_release'), d.get('revision'))

    def _fetch(self, cur):
        if not cur.description:
            return [], []
        kinds = [_mdb_kind(d[1]) for d in cur.description]
        n = cur.rowcount
        if n is not None and n > self.max_rows:
            # a result this large is kept as its row count and a hash of its first rows
            import hashlib
            head = cur.fetchmany(self.max_rows)
            return [("'<%d rows sha1:%s>'" % (n, hashlib.sha1(repr(head).encode()).hexdigest()[:16]),)], ['other']
        return [tuple(_mdb_render(v, k) for v, k in zip(r, kinds)) for r in cur.fetchall()], kinds

    def _run_once(self, stmts, fresh=False):
        import socket
        import pymonetdb
        try:
            c = self.conn()
        except Exception as e:
            return Obs('setup_err', err='connect: ' + str(e)[:100], nstmts=len(stmts)), None
        pid = self._tl.pid
        cur = _mdb_cursor_class()(c)
        reset, broken = fresh, False
        outs, last_rows, last_types, prepared = [], [], [], None
        try:
            for i, s in enumerate(stmts):
                st = 'setup_err' if i < len(stmts) - 1 else 'err'
                if _MDB_TXN.search(s):
                    return Obs(st, err='transaction control is not run inside a probe', outs=outs, failed_at=i,
                               nstmts=len(stmts)), pid
                if _MDB_SESSION.search(s):
                    reset = True
                if '<LAST_PREPARE_ID>' in s:
                    # the placeholder of MonetDB's own sqllogictest runner: the id
                    # the last PREPARE of this program returned
                    if prepared is None:
                        return Obs(st, err='no prepared statement', outs=outs, failed_at=i, nstmts=len(stmts)), pid
                    s = s.replace('<LAST_PREPARE_ID>', str(prepared))
                try:
                    cur.execute(s)
                    rows, kinds = self._fetch(cur)
                except socket.timeout:
                    reset = broken = True
                    return Obs('timeout', err='client read timeout', outs=outs, failed_at=i, nstmts=len(stmts)), pid
                except OSError as e:
                    reset = broken = True          # the server went away: run() decides if it crashed
                    return Obs('lost', err='%s: %s' % (type(e).__name__, str(e)[:100]), outs=outs, failed_at=i,
                               nstmts=len(stmts)), pid
                except pymonetdb.Error as e:
                    msg = str(e).strip()
                    code = re.match(r'^([0-9A-Z]{5})!', msg)
                    if isinstance(e, pymonetdb.InterfaceError) or \
                            re.match(r'(unknown state|not connected|cursor is closed|connection closed)', msg, re.I):
                        # a driver failure (a reply it could not parse): the session's state is
                        # unknown. A server error has an SQLSTATE, or none ('GDK reported error')
                        reset = True
                        msg = 'client: ' + msg
                    msg = msg.splitlines()[0] if msg else 'error'
                    if code and code.group(1) == 'HYT00':
                        st = 'timeout'
                    return Obs(st, err=msg[:120], outs=outs, failed_at=i, nstmts=len(stmts)), pid
                if re.match(r'\s*PREPARE\b', s, re.I):
                    prepared = cur.lastrowid
                outs.append('\n'.join(','.join(r) for r in rows))
                last_rows, last_types = rows, kinds
            return Obs('ok', rows=last_rows, outs=outs, nstmts=len(stmts), types=last_types), pid
        finally:
            if not broken:
                try:
                    cur.close()
                    c.rollback()
                except Exception:
                    reset = True
            if reset:
                self._drop()

    def run(self, stmts, fresh=False, fixture=()):
        """fresh=True ends the session after the program."""
        import sys
        stmts = list(fixture) + list(stmts)
        o, pid = self._run_once(stmts, fresh)
        if o.status != 'lost':
            return o
        if self._server_pid() == pid:
            # the session ended but the server did not restart: an error answer
            st = 'setup_err' if o.failed_at < len(stmts) - 1 else 'err'
            return Obs(st, err='connection lost: ' + o.err, outs=o.outs, failed_at=o.failed_at, nstmts=len(stmts))
        with self._lock:
            self.restarts_seen += 1
        # the server restarted while this program ran: run it once more, alone
        with self._rerun:
            o2, pid2 = self._run_once(stmts, fresh)
            if o2.status != 'lost':
                return o2
            now = self._server_pid()
        if now == pid2:
            st = 'setup_err' if o2.failed_at < len(stmts) - 1 else 'err'
            return Obs(st, err='connection lost: ' + o2.err, outs=o2.outs, failed_at=o2.failed_at, nstmts=len(stmts))
        with self._lock:
            self.crashes += 1
        print('monetdb: the server died twice under one program (pid %s -> %s), recorded as a crash: %s'
              % (pid2, now, stmts[o2.failed_at][:200].replace('\n', ' ')), file=sys.stderr, flush=True)
        return Obs('crash', err='server died (pid %s, now %s): %s' % (pid2, now, o2.err), outs=o2.outs,
                   failed_at=o2.failed_at, nstmts=len(stmts))



# Databend typeof(): 'BIGINT UNSIGNED', 'DECIMAL(38, 10)', 'VARCHAR', 'ARRAY(UINT8)', a
# trailing ' NULL' for a nullable type; on a VARIANT value the JSON type ('INTEGER',
# 'DECIMAL', 'STRING', 'ARRAY', 'OBJECT', 'BOOLEAN', 'NULL_VALUE')
_DB_NUM = re.compile(r'^((TINYINT|SMALLINT|INT|BIGINT)( UNSIGNED)?|FLOAT|DOUBLE|DECIMAL\(\d+, ?\d+\)|INTEGER|DECIMAL)$')
_DB_STR = re.compile(r'^(VARCHAR|STRING|BINARY)$')


def _databend_kind(t):
    u = t.strip().upper()
    if u.endswith(' NULL'):
        u = u[:-5].strip()
    return 'num' if _DB_NUM.match(u) else 'str' if _DB_STR.match(u) else 'other'


class DatabendProto(MySQLProto):
    """Databend over its MySQL handler. Raw server text, as for the
    MySQL family (conv={}, use_unicode=False), and the same isolation: a fresh
    session per program where a slot asks for one, a statement slot's own database,
    transactions that end with the session. Databend specifics:
      - the server-side time limit is max_execute_time_in_seconds (MySQLProto's
        per-flavor branch 'databend'); Databend has no max_execution_time, and its
        MySQL shim accepts SET SESSION x = ... and ignores it (SET x = ... works)
      - every query may use at most 2 GiB (max_query_memory_usage, set globally and
        re-applied after a restart, like ClickHouse's 2 GB per request and DuckDB's
        2 GB per process): the server's own default is 80% of the host's memory, so
        one probe could push the container into the kernel's OOM killer
      - integer literals up to 2^64 - 1 are BIGINT UNSIGNED, so UNSIGNED64"""
    UNSIGNED64 = True

    def __init__(self, name='databend', port=3307, flavor='databend', max_query_memory=2 * 1024 ** 3, **kw):
        super().__init__(name, port, flavor, **kw)
        self.init_global.append('SET GLOBAL max_query_memory_usage = %d' % max_query_memory)
        self._ensure_database()

    def _connect(self, db='__default__'):
        """Results are read through a capped unbuffered cursor."""
        c = super()._connect(db)
        c.cursorclass = _databend_cursor(self.read_timeout + 5)
        return c


class _ResultCapped(Exception):
    pass


_DB_CURSORS = {}


def _databend_cursor(max_secs, max_rows=1000000, max_bytes=1 << 24):
    """A pymysql cursor that reads rows as they arrive and stops at a cap. A result over
    16 MB or a million rows is an error (the ClickHouse adapter's max_result_bytes = 16 MB
    with result_overflow_mode = throw), and one still streaming after max_secs is a
    timeout. Databend's max_execute_time_in_seconds does not stop a statement that is
    sending its result, and the buffered cursor of MySQLProto read on as long as rows kept
    coming: SELECT ... FROM numbers(4294967299) held a worker for minutes and grew the
    harness by gigabytes. Closing the connection stops the statement on the server."""
    key = (max_secs, max_rows, max_bytes)
    if key in _DB_CURSORS:
        return _DB_CURSORS[key]
    import time
    import pymysql.cursors

    class _Capped(pymysql.cursors.SSCursor):
        def execute(self, query, args=None):
            self._wbt_t0 = time.time()
            return super().execute(query, args)

        def _give_up(self, why):
            # the client stops reading: no unread result may be drained later (on the next
            # statement or when the result is collected), and the server stops the
            # statement when the connection closes
            if self._result is not None:
                self._result.unbuffered_active = False
            try:
                self.connection._force_close()
            except Exception:
                pass
            raise _ResultCapped(why)

        def fetchall(self):
            out, nbytes = [], 0
            t0 = getattr(self, '_wbt_t0', time.time())
            try:
                for row in self.fetchall_unbuffered():
                    out.append(row)
                    nbytes += sum(len(x) for x in row if x is not None)
                    if len(out) > max_rows or nbytes > max_bytes:
                        self._give_up('result too large: over %d rows or %d bytes' % (max_rows, max_bytes))
                    if time.time() - t0 > max_secs:
                        self._give_up('result timed out: still arriving after %d s' % max_secs)
            except _ResultCapped:
                raise
            except Exception:
                # an error packet ends the result set; a lost connection is replaced
                if self._result is not None:
                    self._result.unbuffered_active = False
                raise
            return out
    _DB_CURSORS[key] = _Capped
    return _Capped


class Materialize(Postgres):
    """Materialize over the PostgreSQL protocol. Every value is read as the
    server's own text, as for PostgreSQL. Materialize differs where a probe's
    isolation is concerned (each point checked on v26.47.0):

      - DDL is not transactional: inside an explicit transaction a CREATE TABLE is
        deferred to COMMIT, so the next statement cannot see the table, and a
        transaction that has written (INSERT) cannot read. A program that is not made
        only of SELECT / VALUES / WITH / SHOW / TABLE / SET therefore runs in
        autocommit, on a connection of its own, in a schema of its own (CREATE
        SCHEMA, search_path set to it alone), and the schema is dropped (DROP SCHEMA
        ... CASCADE) from another connection afterwards. The program's connection is
        closed, so no SET, PREPARE or session object outlives the probe.
      - A read-only program runs as on PostgreSQL: in a transaction on the thread's
        connection, rolled back (a SET in a rolled-back transaction is reverted).
      - statement_timeout (5 s, set for every session) did not stop a running SELECT:
        a LIMIT over generate_series(1, 10^8) ran 39 s under a 3 s timeout, and one
        over generate_series(1, 2^32) grew a replica past 10 GB. The protocol's cancel
        request does stop it, so the client also cancels every statement after the
        same 5 s (plus 0.5 s) and reports it as a timeout.
      - A cancelled SELECT can keep running in the replica: after `SELECT x FROM
        generate_series(1, 2^32) AS x LIMIT 3` was cancelled, the quickstart replica
        grew to 22 GB over 8 minutes and every later query on it timed out. So each
        worker thread runs its probes on a cluster of its own (wbt_w<k>, size 100cc,
        2 timely workers), held until the thread exits, and the client restarts that
        cluster's replica (REPLICATION FACTOR 0, then 1; about 0.4 s) after a
        statement it had to cancel. No probe of another slot shares the cluster, so
        none sees the restart.
      - auto_route_catalog_queries = off: otherwise a transaction whose first
        statement reads only constants or system tables is routed to the
        mz_catalog_server cluster, where user tables cannot be read.
      - environmentd dying under a statement (docker restarts it, --restart always)
        is a crash observation; later probes wait for the server to come back.
    """
    family = 'materialize'
    # an integer literal above 2^63 - 1 (18446744073709551615) is NUMERIC here
    # (pg_typeof), not uint8: N + 2^64 is not an integer in Materialize
    UNSIGNED64 = False
    READ_ONLY = re.compile(r'^\s*\(*\s*(SELECT|VALUES|WITH|SHOW|TABLE|SET|RESET)\b', re.I)
    UINT_OIDS = {16460, 16462, 16464}             # uint2, uint4, uint8 in Materialize's pg_type
    SCHEMA_PREFIX = 'wbtp'                        # per-probe schemas: wbtp<pid>_<n>

    class _Lost(Exception):
        """The connection broke under a statement (an error without a server code)."""

        def __init__(self, i, outs, msg):
            super().__init__(msg)
            self.i, self.outs, self.msg = i, outs, msg

    class _Watchdog:
        """Cancels a statement that has run past its limit through the protocol's
        cancel request (psycopg2's connection.cancel(), safe from another thread),
        and again every `again` seconds while it keeps running."""

        def __init__(self, limit, again=15.0):
            import time
            self._now = time.monotonic
            self.limit, self.again = limit, again
            self._lock = threading.Lock()
            self._active = {}
            threading.Thread(target=self._loop, name='wbt-materialize-watchdog', daemon=True).start()

        def _loop(self):
            import time
            while True:
                time.sleep(0.2)
                now = self._now()
                with self._lock:
                    due = [e for e in self._active.values() if now >= e[1]]
                for e in due:
                    e[1], e[2] = now + self.again, True
                    try:
                        e[0].cancel()
                    except Exception:
                        pass

        def start(self, conn):
            e = [conn, self._now() + self.limit, False]
            with self._lock:
                self._active[id(e)] = e
            return e

        def stop(self, e):
            """True if the statement was cancelled."""
            with self._lock:
                self._active.pop(id(e), None)
            return e[2]

    class _Token:
        """A thread's hold on a pool cluster; released when the thread exits."""

        def __init__(self, cluster):
            self.cluster = cluster

    def __init__(self, name='materialize', dsn='host=127.0.0.1 port=6885 user=materialize dbname=materialize',
                 statement_timeout=5, session_init=(), clusters=17, cluster_size='100cc'):
        import psycopg2  # noqa: F401
        _pg_register_text()
        self.name, self.dsn, self.session_init = name, dsn, tuple(session_init)
        self.statement_timeout = '%ds' % statement_timeout
        self.options = ('-c statement_timeout=%ds -c auto_route_catalog_queries=off -c welcome_message=off'
                        % statement_timeout)
        self._tl = threading.local()
        # reentrant: a pool cluster is released by a finalizer, which may run in a
        # thread that holds the lock
        self._lock = threading.RLock()
        self._n = 0
        self._leaked = {}                         # schema -> failed DROP attempts, retried later
        self.restarts = 0                         # replica restarts after a cancelled statement
        self.shared = 0                           # threads that ran on the default cluster
        self._dog = Materialize._Watchdog(statement_timeout + 0.5)
        self._started = self._start_time()
        self._free = self._ensure_clusters(clusters, cluster_size)
        self._sweep()
        import atexit
        atexit.register(self._report)

    def _report(self):
        """One line on stderr at exit: what the adapter had to do."""
        import sys
        print('materialize adapter: %d replica restarts after a cancelled statement, %d threads ran on the '
              'default cluster, %d probe schemas not dropped' % (self.restarts, self.shared, len(self._leaked)),
              file=sys.stderr, flush=True)

    # ------------------------------------------------------------- clusters
    def _ensure_clusters(self, n, size):
        """The pool: clusters wbt_w0 .. wbt_w<n-1>, created if missing, each with one
        replica. An empty pool (no privilege to create clusters) runs every probe on
        the default cluster."""
        import psycopg2
        names = ['wbt_w%d' % k for k in range(n)]
        try:
            c = psycopg2.connect(self.dsn, options=self.options, connect_timeout=10)
            c.autocommit = True
            cur = c.cursor()
            cur.execute("SELECT name FROM mz_catalog.mz_clusters WHERE name LIKE 'wbt\\_w%'")
            have = {r[0] for r in cur.fetchall()}
            for k in names:
                if k not in have:
                    cur.execute("CREATE CLUSTER %s SIZE '%s'" % (k, size))
                else:
                    cur.execute('ALTER CLUSTER %s SET (REPLICATION FACTOR 1)' % k)
            c.close()
            return names
        except Exception:
            return []

    def _cluster(self):
        """The cluster this thread's probes run on: a pool cluster held until the
        thread exits, or None (the default cluster) when the pool is exhausted."""
        tok = getattr(self._tl, 'tok', None)
        if tok is None:
            import weakref
            with self._lock:
                k = self._free.pop(0) if self._free else None
                if k is None:
                    self.shared += 1              # threads that found the pool exhausted
                    if self.shared == 1:
                        import sys
                        print('materialize adapter: cluster pool exhausted, a thread runs on the default cluster',
                              file=sys.stderr, flush=True)
            tok = Materialize._Token(k)
            if k is not None:
                weakref.finalize(tok, self._release, k)
            self._tl.tok = tok
        return tok.cluster

    def _release(self, k):
        with self._lock:
            self._free.append(k)
            self._free.sort(key=lambda x: int(x[len('wbt_w'):]))

    def _restart(self, k):
        """Restart cluster k's replica after a cancelled statement, which may still
        run there, and wait until the cluster answers a query again."""
        import time
        if k is None:
            return
        with self._lock:
            self.restarts += 1
        try:
            a = self._admin()
            for rf in (0, 1):
                o, _ = self._exec(a, ['ALTER CLUSTER %s SET (REPLICATION FACTOR %d)' % (k, rf)])
        except Exception:
            self._tl.a = None
            return
        t0 = time.time()
        while time.time() - t0 < 60:
            try:
                c = self._connect(True, cluster=k)
                try:
                    o, _ = self._exec(c, ['SELECT count(*) FROM mz_catalog.mz_functions'])
                finally:
                    c.close()
                if o.ok:
                    return
            except Exception:
                pass
            time.sleep(0.5)

    @staticmethod
    def kind(t):
        """num | str | other, by OID or by pg_typeof() name: PostgreSQL's kinds, plus
        Materialize's unsigned integers as numbers."""
        if isinstance(t, str):
            if t.strip("'") in ('uint2', 'uint4', 'uint8'):
                return 'num'
        elif t in Materialize.UINT_OIDS:
            return 'num'
        return pg_kind(t)

    # ------------------------------------------------------------ connections
    def _connect(self, autocommit, search_path=None, cluster='thread'):
        import psycopg2
        if cluster == 'thread':
            cluster = self._cluster()
        opts = self.options + (' -c search_path=%s' % search_path if search_path else '') + \
            (' -c cluster=%s' % cluster if cluster else '')
        c = psycopg2.connect(self.dsn, options=opts, connect_timeout=10)
        c.autocommit = True
        if self.session_init:
            cur = c.cursor()
            for st in self.session_init:
                try:
                    cur.execute(st)
                except Exception:
                    pass
        c.autocommit = autocommit
        return c

    def conn(self):
        c = getattr(self._tl, 'c', None)
        if c is None or c.closed:
            c = self._connect(False)
            self._tl.c = c
        return c

    def _admin(self):
        """The thread's autocommit connection for DROP SCHEMA and ALTER CLUSTER."""
        a = getattr(self._tl, 'a', None)
        if a is None or a.closed:
            a = self._connect(True, cluster=None)
            self._tl.a = a
        return a

    def _start_time(self, timeout=5):
        """environmentd's start time, or None if it does not answer."""
        import psycopg2
        try:
            c = psycopg2.connect(self.dsn, options=self.options, connect_timeout=timeout)
        except Exception:
            return None
        try:
            c.autocommit = True
            cur = c.cursor()
            cur.execute('SELECT pg_postmaster_start_time()::text')
            return cur.fetchone()[0]
        except Exception:
            return None
        finally:
            try:
                c.close()
            except Exception:
                pass

    def _recover(self, wait=300):
        """Wait for the server to answer again (docker restarts it)."""
        import time
        t0 = time.time()
        while time.time() - t0 < wait:
            st = self._start_time(timeout=3)
            if st is not None:
                with self._lock:
                    self._started = st
                return True
            time.sleep(2)
        return False

    def _lost(self, lost, stmts, offset=0):
        """A broken connection: a crash if the server no longer answers or answers
        with another start time (it restarted), else an error of the probe."""
        st = self._start_time(timeout=3)
        i = lost.i + offset
        if st is None or st != self._started:
            import sys
            import time
            print('materialize adapter: server died under a statement at %s (%s)' %
                  (time.strftime('%H:%M:%S'), lost.msg[:80]), file=sys.stderr, flush=True)
            self._recover()
            return Obs('crash', err='server died: ' + lost.msg[:100], outs=lost.outs, failed_at=i,
                       nstmts=len(stmts))
        status = 'setup_err' if i < len(stmts) - 1 else 'err'
        return Obs(status, err='connection lost: ' + lost.msg[:100], outs=lost.outs, failed_at=i,
                   nstmts=len(stmts))

    # ------------------------------------------------------------- programs
    def version(self):
        return self.run(['SELECT mz_version()']).scalar()

    def run(self, stmts, fresh=False, fixture=()):
        stmts = list(fixture) + list(stmts)
        if all(self.READ_ONLY.match(s) for s in stmts):
            o = self._run_txn(stmts)
        else:
            o = self._run_isolated(stmts)
        if o.status == 'timeout':
            self._restart(self._cluster())        # the cancelled statement may still run there
        return o

    def _exec(self, c, stmts):
        """(Obs of the last statement, whether a cancel was sent: the connection is
        then not reused, since a cancel sent as a statement finished could reach the
        next one). A broken connection raises _Lost."""
        import psycopg2
        cur = c.cursor()
        outs, last_rows, last_types, late = [], [], [], False
        for i, s in enumerate(stmts):
            e = self._dog.start(c)
            try:
                cur.execute(s)
                rows = cur.fetchall() if cur.description else []
            except Exception as ex:
                cancelled = self._dog.stop(e)
                code = getattr(ex, 'pgcode', None)
                msg = (getattr(ex, 'pgerror', None) or str(ex)).strip()
                msg = re.sub(r'^ERROR:\s*', '', msg).splitlines()[0] if msg else 'error'
                if code is None and not cancelled and isinstance(ex, (psycopg2.OperationalError,
                                                                      psycopg2.InterfaceError)):
                    raise Materialize._Lost(i, outs, msg)
                st = 'setup_err' if i < len(stmts) - 1 else 'err'
                if cancelled or 'statement timeout' in msg:
                    st = 'timeout'
                return Obs(st, err=msg[:120], outs=outs, failed_at=i, nstmts=len(stmts)), cancelled
            # a cancel sent just as the statement finished could still reach the next one
            late = self._dog.stop(e) or late
            outs.append('\n'.join(','.join(_render_py(x) for x in r) for r in rows))
            last_rows = [tuple(_render_py(x) for x in r) for r in rows]
            last_types = [Materialize.kind(d[1]) for d in (cur.description or ())]
        return Obs('ok', rows=last_rows, outs=outs, nstmts=len(stmts), types=last_types), late

    def _run_txn(self, stmts):
        """A read-only program: one transaction on the thread's connection, rolled back."""
        try:
            c = self.conn()
        except Exception as ex:
            if not self._recover():
                return Obs('setup_err', err='connect: ' + str(ex)[:100], nstmts=len(stmts))
            try:
                c = self.conn()
            except Exception as ex2:
                return Obs('setup_err', err='connect: ' + str(ex2)[:100], nstmts=len(stmts))
        keep = True
        try:
            o, tainted = self._exec(c, stmts)
            keep = not tainted
            return o
        except Materialize._Lost as lost:
            keep = False
            return self._lost(lost, stmts)
        finally:
            try:
                if not c.closed:
                    c.rollback()
            except Exception:
                keep = False
            if not keep:
                try:
                    c.close()
                except Exception:
                    pass
                self._tl.c = None

    def _schema(self):
        with self._lock:
            self._n += 1
            return '%s%d_%d' % (self.SCHEMA_PREFIX, os.getpid(), self._n)

    def _run_isolated(self, stmts):
        """A program with DDL or writes: autocommit, its own connection and schema."""
        name = self._schema()
        try:
            c = self._connect(True, search_path=name)
        except Exception as ex:
            if not self._recover():
                return Obs('setup_err', err='connect: ' + str(ex)[:100], nstmts=len(stmts))
            try:
                c = self._connect(True, search_path=name)
            except Exception as ex2:
                return Obs('setup_err', err='connect: ' + str(ex2)[:100], nstmts=len(stmts))
        try:
            try:
                o, _ = self._exec(c, ['CREATE SCHEMA ' + name])
            except Materialize._Lost as lost:
                o = self._lost(lost, stmts, offset=-1)
                if o.status == 'crash':
                    return o
                return Obs('setup_err', err='isolation: ' + o.err, failed_at=-1, nstmts=len(stmts))
            if not o.ok:
                return Obs('setup_err', err='isolation: ' + o.err, failed_at=-1, nstmts=len(stmts))
            try:
                o, _ = self._exec(c, stmts)
            except Materialize._Lost as lost:
                o = self._lost(lost, stmts)
            return o
        finally:
            try:
                c.close()
            except Exception:
                pass
            self._drop(name)

    def _drop(self, name):
        """DROP SCHEMA ... CASCADE on the thread's admin connection; a schema that
        cannot be dropped now (the server is restarting) is retried with the next
        drop, at most 20 times."""
        with self._lock:
            names = [name] + sorted(self._leaked)
            tries = {n: self._leaked.pop(n, 0) for n in names}
        failed = {}
        for n in names:
            try:
                a = self._admin()
                o, tainted = self._exec(a, ['DROP SCHEMA IF EXISTS %s CASCADE' % n])
                if tainted:
                    a.close()
                    self._tl.a = None
                if not o.ok:
                    failed[n] = tries[n] + 1
            except Exception:
                self._tl.a = None
                failed[n] = tries[n] + 1
        with self._lock:
            self._leaked.update({n: k for n, k in failed.items() if k < 20})

    def _sweep(self):
        """Drop the probe schemas that an exited process left behind."""
        o = self._run_txn(["SELECT name FROM mz_catalog.mz_schemas WHERE name LIKE '%s%%'" % self.SCHEMA_PREFIX])
        for row in (o.rows if o.ok else []):
            n = (row[0] or '').strip("'")
            m = re.match(r'%s(\d+)_\d+$' % self.SCHEMA_PREFIX, n)
            if not m or int(m.group(1)) == os.getpid():
                continue
            try:
                os.kill(int(m.group(1)), 0)
                continue                          # its process still runs
            except ProcessLookupError:
                self._drop(n)
            except OSError:
                continue

    def leaked(self):
        """Probe schemas whose DROP has not succeeded yet."""
        with self._lock:
            return sorted(self._leaked)
