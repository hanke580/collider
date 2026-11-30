"""Statement slots: every integer literal in every statement of an
engine's regression suite, not only the whole arguments of function calls.

The harvest (harvest.py) takes a literal only when it is a whole function
argument of a self-contained SELECT. A statement slot takes any integer literal
anywhere: in an INTERVAL, a LIMIT, an IN list, a comparison, a VALUES row, a
SET, an ALTER or a view definition, plus every run of digits inside a string
literal.

  observation  a literal in a query is observed through that query; a literal
               in a statement that returns nothing (INSERT, UPDATE, SET, ALTER,
               CREATE VIEW) through the next query of the test, at most three
               statements later
  setup        the statements the test ran before, replayed. Where a suite's
               state replays per block (SQLite) the whole block state; where a
               file is one long session (MySQL, MariaDB, PostgreSQL, ClickHouse,
               DuckDB, CockroachDB) a slice of it: the statements that define or
               change the tables the two statements name, and the latest session
               settings. A setup statement that fails is dropped (the test
               expected an error there)
  isolation    each probe runs in a fresh database or schema of its own (fresh
               process, rolled-back schema, or a dropped and re-created
               database), so no probe sees another's tables
  liveness     a slot is kept only if its three base values give at least two
               different answers on the reference engine, and the answer repeats

The checker is the collision checker at every width and sign
(oracles.wrap_general): the result set of the statement must not be the same
for N and N + 2^w.
"""
import os
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from ..core import Slot, same_obs, Obs
from .harvest import tokens, NOT_FUNCS, TYPE_WORDS, split_sql, _TCL_KEYS, _brace_block, slt_records

QUERY = re.compile(r'^\s*\(?\s*(SELECT|WITH|VALUES)\b', re.I)
TARGET = re.compile(r'^\s*(\(?\s*SELECT|WITH|VALUES|INSERT|UPSERT|UPDATE|DELETE|REPLACE|SET|ALTER\s+TABLE|'
                    r'CREATE\s+(OR\s+REPLACE\s+)?(TEMPORARY\s+|TEMP\s+)?(TABLE|VIEW)|PRAGMA)\b', re.I)
SETUP = re.compile(r'^\s*(CREATE|INSERT|UPSERT|UPDATE|DELETE|REPLACE|DROP|ALTER|SET|TRUNCATE|PRAGMA|'
                   r'ANALYZE|BEGIN|COMMIT|START\s+TRANSACTION)\b', re.I)
# global or server state, files, other sessions, plans, waits: never replayed or probed
UNSAFE = re.compile(r'\b(GLOBAL|PASSWORD|ROLE|AUTHORIZATION|USER|GRANT|REVOKE|DATABASE|SCHEMA|TABLESPACE|'
                    r'EXTENSION|PLUGIN|SERVER|SYSTEM|CLUSTER|ZONE|CHANGEFEED|REPLICA|REPLICATION|MASTER|SOURCE|'
                    r'BINLOG|OUTFILE|DUMPFILE|INFILE|LOAD\s+DATA|COPY|EXPLAIN|SHOW|DESCRIBE|FLUSH|KILL|SHUTDOWN|'
                    r'LOCK\s+TABLES|UNLOCK|HANDLER|XA|PREPARE|EXECUTE|DEALLOCATE|CALL|PROCEDURE|FUNCTION|'
                    r'TRIGGER|EVENT|DICTIONARY|LIVE\s+VIEW|MATERIALIZED|FORMAT\s+\w+\s*$|INTO\s+@|'
                    r'information_schema|performance_schema|pg_catalog|mysql\.|sys\.|crdb_internal|system\.|'
                    r'currentDatabase|session_user|current_user)\b', re.I)
VOLATILE = re.compile(r'\b(rand|random|now|sysdate|uuid|uuid_short|current_date|current_time|current_timestamp|'
                      r'curdate|curtime|unix_timestamp|utc_date|utc_time|utc_timestamp|localtime|localtimestamp|'
                      r'connection_id|last_insert_id|found_rows|row_count|sleep|benchmark|get_lock|pg_sleep|'
                      r'clock_timestamp|statement_timestamp|transaction_timestamp|timeofday|txid_current|'
                      r'gen_random_uuid|gen_random_bytes|today|yesterday|generateUUIDv4|generateUUIDv7|'
                      r'generateSnowflakeID|rowNumberInAllBlocks|blockNumber|hostName|version|database|schema|'
                      r'unique_rowid|nextval|currval|setval|lastval|setseed|randomString|randomPrintableASCII|'
                      r'fuzzBits|rand64|randConstant|randUniform|randNormal|serverUUID|uptime|stmtrand)\s*\(', re.I)
UNARY_BEFORE = {'select', 'where', 'and', 'or', 'not', 'then', 'else', 'when', 'interval', 'by', 'limit',
                'offset', 'values', 'return', 'in', 'is', 'set', 'between', 'having', 'on', 'case', 'default'}
CMP = {'=', '<', '>', '<=', '>=', '<>', '!=', '<=>'}
ARITH = {'+', '-', '*', '/', '%', '&', '|', '^', '<<', '>>', '||'}
CONTEXT_WORDS = {'interval': 'interval', 'limit': 'limit', 'offset': 'offset', 'top': 'limit',
                 'auto_increment': 'ddl', 'default': 'ddl', 'key_block_size': 'ddl', 'avg_row_length': 'ddl',
                 'max_rows': 'ddl', 'min_rows': 'ddl', 'partitions': 'ddl', 'buckets': 'ddl',
                 'when': 'case', 'then': 'case', 'else': 'case',
                 'div': 'arith', 'mod': 'arith', 'between': 'cmp', 'and': 'cmp'}
COLUMN_LIST_BEFORE = {'table', 'into', 'view', 'index', 'on', 'references', 'exists', 'join', 'from', 'update',
                      'key', 'constraint', 'type', 'replace', 'upsert'}


@dataclass
class SSite:
    kind: str           # int | str-int
    value: int
    template: str       # the statement with {v} in place of the literal
    context: str        # fn | interval | limit | offset | in-list | values | set | cmp | arith | case | ddl | string | other
    fn: str = ''        # the enclosing function call, if any
    argpos: int = -1
    shape: str = ''     # for digits in a string: the literal with the run as '@'


def _unary(sig, j):
    """Is the '-' at sig[j] a unary minus (SELECT -5, x = -5, VALUES (-5))?"""
    if j == 0:
        return True
    p = sig[j - 1]
    if p[0] == 'op':
        return p[1] not in (')', ']')
    return p[0] == 'ident' and p[1].lower() in UNARY_BEFORE


def _context(frame, before, clause):
    if before is not None and before[0] == 'ident' and before[1].lower() == 'interval':
        return 'interval', '', -1          # INTERVAL n unit, inside DATE_ADD(...) or not
    if frame is not None and frame[0]:
        return 'fn', frame[0], frame[2]
    if frame is not None and frame[3] == 'in':
        return 'in-list', '', -1
    if frame is not None and frame[3] == 'values':
        return 'values', '', -1
    if before is not None:
        b = before[1].lower()
        if before[0] == 'ident' and b in CONTEXT_WORDS:
            return CONTEXT_WORDS[b], '', -1
        if before[0] == 'op' and b in CMP:
            return ('set' if clause == 'set' else 'cmp'), '', -1
        if before[0] == 'op' and b in ARITH:
            return 'arith', '', -1
    return (clause or 'other').replace(' ', '-'), '', -1


def stmt_sites(stmt, max_runs=3):
    """Every integer literal of a statement, and every run of digits inside one
    of its string literals, except declared widths (VARCHAR(10)) and ORDER BY /
    GROUP BY column positions."""
    sig = [t for t in tokens(stmt) if t[0] not in ('ws', 'lcomment', 'bcomment')]
    out, stack, clause = [], [], ''
    for i, (kind, text, a, b) in enumerate(sig):
        low = text.lower()
        prev = sig[i - 1] if i else None
        if kind == 'ident':
            if low in ('select', 'from', 'where', 'having', 'set', 'values', 'into', 'on', 'returning',
                       'using', 'join', 'qualify', 'settings'):
                clause = low
            elif low == 'by' and prev is not None and prev[1].lower() in ('order', 'group', 'partition', 'cluster',
                                                                          'distribute', 'sort'):
                clause = prev[1].lower() + ' by'
            continue
        if text == '(':
            fn, opener = None, ''
            if prev is not None and prev[0] == 'ident':
                pl = prev[1].lower()
                p2 = sig[i - 2][1].lower() if i >= 2 else ''
                if pl in ('in', 'values'):
                    opener = pl
                elif p2 in COLUMN_LIST_BEFORE:
                    opener = 'columns'         # CREATE TABLE t (...), INSERT INTO t (a, b), REFERENCES p (id)
                elif pl not in NOT_FUNCS:
                    fn = prev[1]
            stack.append([fn, bool(fn and fn.lower() in TYPE_WORDS), 0, opener])
            continue
        if text == ')':
            if stack:
                stack.pop()
            continue
        if text == ',':
            if stack:
                stack[-1][2] += 1
            continue
        frame = stack[-1] if stack else None
        if kind == 'num' and text.isdigit():
            if frame is not None and frame[1]:
                continue                       # VARCHAR(10), DECIMAL(10,2), DATETIME(6): a declared width
            if clause in ('order by', 'group by') and frame is None:
                continue                       # ORDER BY 2: a column position
            if clause == 'settings':
                continue                       # ClickHouse per-query settings: not the statement's value
            v, s0, bi = int(text), a, i - 1
            if prev is not None and prev[1] == '-' and _unary(sig, i - 1):
                v, s0, bi = -v, prev[2], i - 2
            if abs(v) >= 2**31 - 1:
                continue
            before = sig[bi] if bi >= 0 else None
            # 'auto_increment = 100', 'key_block_size = 8': the option, not a comparison
            if before is not None and before[1] == '=' and bi >= 1 and sig[bi - 1][0] == 'ident' and \
                    sig[bi - 1][1].lower() in CONTEXT_WORDS:
                before = sig[bi - 1]
            ctx, fn, ap = _context(frame, before, clause)
            out.append(SSite('int', v, stmt[:s0] + '{v}' + stmt[b:], ctx, fn or '', ap))
            continue
        if kind == 'str' and text[:1] == "'" and len(text) <= 80 and _no_placeholder(text):
            runs = list(re.finditer(r'\d+', text))
            if not 0 < len(runs) <= max_runs:
                continue
            for m in runs:
                g = m.group()
                if len(g) > 1 and g[0] == '0':
                    continue
                v = int(g)
                if v >= 2**31 - 1:
                    continue
                s1, e1 = a + m.start(), a + m.end()
                fn = frame[0] if frame is not None and frame[0] else ''
                out.append(SSite('str-int', v, stmt[:s1] + '{v}' + stmt[e1:], 'string', fn,
                                 frame[2] if fn else -1, text[:m.start()] + '@' + text[m.end():]))
    return out



def _no_placeholder(text):
    """A literal with braces is a slot too ('*{2}' of an lquery); only the tool's own placeholders
    ({v}, {t}, {t2}, {t3}) would clash."""
    return not re.search(r'\{(v|t\d?)\}', text)


# ------------------------------------------------------------ setup slices ----
# statements that read the database's own pages or catalog depend on every table the test made, though
# they name none of them (SELECT ... FROM sqlite_dbpage WHERE pgno = 4 reads the pages a CREATE and INSERT filled);
# for them the slice keeps the whole state, up to its length limit
STATE_READERS = {'sqlite_dbpage', 'dbstat', 'sqlite_master', 'sqlite_schema', 'sqlite_stat1', 'sqlite_stat4',
                 'sqlite_sequence', 'pragma_page_count', 'pragma_freelist_count'}
_DEF = re.compile(r'^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:GLOBAL\s+|LOCAL\s+)?(?:TEMPORARY\s+|TEMP\s+|UNLOGGED\s+)?'
                  r'(?:TABLE|VIEW|INDEX|UNIQUE\s+INDEX|SEQUENCE|TYPE|DOMAIN)\s+(?:IF\s+NOT\s+EXISTS\s+)?'
                  r'(?:CONCURRENTLY\s+)?([`"\w.]+)', re.I)


def _name(x):
    return x.strip('`"').split('.')[-1].strip('`"').lower()


def idents(stmt):
    out = set()
    for t in tokens(stmt):
        if t[0] == 'ident':
            out.add(t[1].lower())
        elif t[0] in ('bt', 'dq'):
            out.add(t[1][1:-1].lower())
    return out


def slice_setup(state, needed, max_len=40):
    """The earlier statements the needed ones depend on: walking back from the
    end, every statement that names a table defined in the state and still
    wanted; a CREATE of a wanted name closes it (what came before belongs to an
    earlier table of that name); a picked statement's own defined names become
    wanted too (a view's base tables, INSERT ... SELECT's source). Plus the last
    session settings. None if the slice is longer than max_len."""
    defined = set()
    for st in state:
        m = _DEF.match(st)
        if m:
            defined.add(_name(m.group(1)))
    want = set()
    for st in needed:
        want |= idents(st) & defined
    if any(idents(st) & STATE_READERS for st in needed):
        tail = list(state)[-max_len:]
        return tail
    picked, closed = [], set()
    for k in range(len(state) - 1, -1, -1):
        st = state[k]
        ids = idents(st)
        if ids & (want - closed):
            picked.append(k)
            m = _DEF.match(st)
            if m and _name(m.group(1)) in want:
                closed.add(_name(m.group(1)))
            want |= (ids & defined) - closed
            if len(picked) > max_len:
                return None
    sets = [k for k in range(max(0, len(state) - 30), len(state))
            if re.match(r'\s*(SET|PRAGMA)\b', state[k], re.I)][-8:]
    keep = sorted(set(picked) | set(sets))
    return [state[k] for k in keep]


# -------------------------------------------------------- suite readers ----
def mysqltest_records(path):
    """(statement, expected_error) per statement of a mysqltest file; --error
    (or error ...;) marks the next statement."""
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    out, cur, delimiter, expect = [], [], ';', False
    for line in text.split('\n'):
        s = line.strip()
        low = s.lower()
        if not cur:
            if re.match(r'(--\s*error|error)\b', low):
                expect = True
                continue
            if not s or s.startswith('#') or s.startswith('--'):
                continue
            if low.startswith('delimiter'):
                delimiter = s.split(None, 1)[1].strip() if len(s.split()) > 1 else ';'
                continue
            if delimiter != ';':
                continue
            if re.match(r'(let|eval|if|while|echo|source|connect|connection|disconnect|disable_|enable_|replace_|'
                        r'sleep|send|reap|exit|perl|end|}|vertical_results|horizontal_results|query_vertical|'
                        r'sorted_result|move_file|remove_file|write_file|cat_file|exec|system|die|skip|inc|dec)\b',
                        low):
                continue
        cur.append(line)
        if s.endswith(';'):
            st = '\n'.join(cur).strip()[:-1].strip()
            out.append((st, expect))
            cur, expect = [], False
    return out


def ch_records(path):
    """(statement, expected_error) per statement of a ClickHouse .sql test; a
    '-- { serverError ... }' or '{ clientError ... }' comment after the
    statement marks it."""
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    out, cur = [], []
    toks = tokens(text)
    i = 0
    while i < len(toks):
        t = toks[i]
        if t[0] in ('lcomment', 'bcomment'):
            if out and cur == [] and re.search(r'(server|client)Error', t[1]):
                out[-1] = (out[-1][0], True)
            i += 1
            continue
        cur.append(t[1])
        if t[0] == 'op' and t[1] == ';':
            st = ''.join(cur).strip().rstrip(';').strip()
            if st:
                out.append((st, False))
            cur = []
            # an error marker on the same line as the ';'
            j = i + 1
            while j < len(toks) and toks[j][0] == 'ws' and '\n' not in toks[j][1]:
                j += 1
            if j < len(toks) and toks[j][0] == 'lcomment' and re.search(r'(server|client)Error', toks[j][1]):
                out[-1] = (out[-1][0], True)
                i = j
        i += 1
    return out


def psql_records(path):
    from .harvest import psql_statements
    return [(s, False) for s in psql_statements(path)]


def slt_file_records(path):
    """sqllogictest records flattened: (sql, expected_error); a 'reset'
    (restart, load) is kept as a marker so state can be cleared."""
    out = []
    for kind, head, sql in slt_records(path):
        if kind == 'reset':
            out.append(('', 'reset'))
        elif kind == 'statement':
            out.append((sql, not head.startswith('ok')))
        else:
            out.append((sql, False))
    return out


def sqlite_tcl_records(testdir, files=None):
    """Like harvest.sqlite_tcl_blocks, flattened per file, but a block is
    skipped only for a '$' outside string literals (a TCL host parameter), so
    JSON paths such as '$[1]' are reached; reset_db is a reset marker."""
    names = files or sorted(f for f in os.listdir(testdir) if f.endswith('.test'))
    for name in names:
        try:
            text = open(os.path.join(testdir, name), errors='replace').read()
        except OSError:
            continue
        recs = []
        for m in _TCL_KEYS.finditer(text):
            key = m.group(1)
            if key == 'reset_db':
                recs.append(('', 'reset'))
                continue
            j = m.end()
            while j < len(text) and text[j] in ' \t':
                j += 1
            if key.startswith('do_'):
                mm = re.match(r'(-\w+\s+\S+\s+)*(\S+)\s+', text[j:j + 200])
                if not mm:
                    continue
                j += mm.end()
            if j >= len(text) or text[j] != '{':
                continue
            body, end = _brace_block(text, j)
            if not body:
                continue
            if '$' in re.sub(r"'(?:[^']|'')*'", "''", body):
                continue                  # a TCL host parameter; '$[1]' inside a string is kept
            for st in split_sql(body):
                recs.append((st, key.startswith('do_catchsql') or key == 'catchsql'))
        yield name, recs


# -------------------------------------------------------- candidate slots ----
@dataclass
class Iso:
    """How a probe is isolated on one engine."""
    prefix: tuple = ()          # run first, value-independent ({t} = the slot's own name)
    where: str = 'fixture'      # fixture: prefix + setup replayed per program; setup: inside setup
    fresh: bool = False         # a new session per program (MySQL family)
    cleanup: tuple = ()
    txn_ok: bool = True         # False where the server has no BEGIN (Databend before 1.0)


ISO = {
    'sqlite': Iso(),
    'duckdb': Iso(),
    'datafusion': Iso(),        # every program runs in a fresh SessionContext
    'postgres': Iso(prefix=('CREATE SCHEMA {t}', 'SET LOCAL search_path TO {t}, public')),
    'cockroach': Iso(prefix=('CREATE SCHEMA {t}', 'SET search_path = {t}, public')),
    'clickhouse': Iso(prefix=('DROP DATABASE IF EXISTS {t} SYNC', 'CREATE DATABASE {t}', 'USE {t}'),
                      cleanup=('DROP DATABASE IF EXISTS {t} SYNC',)),
    'mysql': Iso(prefix=('DROP DATABASE IF EXISTS {t}', 'CREATE DATABASE {t}', 'USE {t}'), where='setup',
                 fresh=True, cleanup=('DROP DATABASE IF EXISTS {t}',)),
    'monetdb': Iso(prefix=('CREATE SCHEMA {t}', 'SET SCHEMA {t}')),
    # engines.Materialize runs every program with DDL or writes in a schema
    # of its own (and closes its connection), and a read-only one in a rolled-back
    # transaction, so the slot adds no prefix
    'materialize': Iso(),
}


_TABLE_DDL = re.compile(r'^\s*(?:CREATE\s+(?:TEMPORARY\s+)?TABLE(?:\s+IF\s+NOT\s+EXISTS)?|ALTER\s+TABLE)\s+([`"\w.]+)', re.I)


_DML_TABLE = re.compile(r'^\s*(?:INSERT(?:\s+OR\s+\w+)?\s+INTO|REPLACE\s+INTO|UPSERT\s+INTO|'
                        r'UPDATE(?:\s+OR\s+\w+)?|DELETE\s+FROM)\s+([`"\w.]+)', re.I)


def _open_txn(state):
    depth = 0
    for st in state:
        if re.match(r'\s*(BEGIN|START\s+TRANSACTION)\b', st, re.I):
            depth = 1
        elif re.match(r'\s*(COMMIT|END|ROLLBACK)\s*(TRANSACTION|WORK)?\s*;?\s*$', st, re.I):
            depth = 0
    return depth > 0


def _dml_readback(engine_tag, st):
    """The read-back query for a write that no query follows: the written table, whole (the page table of
    SQLite by its page numbers and the head of each page)."""
    m = _DML_TABLE.match(st)
    if not m:
        return None
    name = m.group(1)
    if name.strip('`"').split('.')[-1].lower() == 'sqlite_dbpage':
        return 'SELECT pgno, hex(substr(data, 1, 16)) FROM %s' % name
    return 'SELECT * FROM %s' % name


def _ddl_readback(engine_tag, st):
    """The read-back statement for a CREATE/ALTER TABLE whose option takes an integer (MySQL family:
    SHOW CREATE TABLE prints AVG_ROW_LENGTH, AUTO_INCREMENT, KEY_BLOCK_SIZE, ...), or None."""
    if engine_tag != 'mysql':
        return []
    m = _TABLE_DDL.match(st)
    if not m or not any(x.context == 'ddl' and not x.fn for x in stmt_sites(st)):
        return []
    name = m.group(1).strip('`').split('.')[-1].strip('`')
    # the definition as the server prints it, and the options as the data dictionary keeps them (MySQL 8.0.26
    # prints AVG_ROW_LENGTH=4294967296 back but keeps no option in information_schema.TABLES)
    return ['SHOW CREATE TABLE %s' % m.group(1),
            "SELECT CREATE_OPTIONS FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() "
            "AND TABLE_NAME = '%s'" % name]


# in DuckDB, CALL runs a table function (CALL dbgen(sf = 1)), not a stored procedure; its statements
# are slots and setup there
UNSAFE_DUCKDB = re.compile(UNSAFE.pattern.replace('PREPARE|EXECUTE|DEALLOCATE|CALL|', 'PREPARE|EXECUTE|DEALLOCATE|'), re.I)
CALL = re.compile(r'^\s*CALL\b', re.I)


def _calls_ok(engine_tag):
    return engine_tag == 'duckdb'


def _target(st, engine_tag):
    return TARGET.match(st) or (_calls_ok(engine_tag) and CALL.match(st))


_ATTACH_MEM = re.compile(r"^\s*ATTACH\s+(DATABASE\s+)?':memory:'\s+AS\s+\w+\s*;?\s*$", re.I)
_WITH_WRITE = re.compile(r'^\s*WITH\b.*\)\s*(INSERT|UPDATE|DELETE|REPLACE)\b', re.I | re.S)


def _setup(st, engine_tag):
    if engine_tag == 'sqlite' and (_ATTACH_MEM.match(st) or _WITH_WRITE.match(st)):
        # an in-memory ATTACH and a write under WITH build state too (dbpage.test fills t1 by WITH RECURSIVE
        # ... INSERT and attaches aux1; without them the replayed state does not run)
        return True
    return SETUP.match(st) or (_calls_ok(engine_tag) and CALL.match(st))


def _ok_text(st, engine_tag=None):
    unsafe = UNSAFE_DUCKDB if _calls_ok(engine_tag) else UNSAFE
    return not unsafe.search(st) and not VOLATILE.search(st) and '{v}' not in st and \
        not re.search(r'\{t\d?\}', st) and '$' not in re.sub(r"'(?:[^']|'')*'", "''", st) and len(st) < 2000


def candidates(engine_tag, files, per_key=6, per_file=3, per_context=400, limit=4000):
    """files: iterable of (source, records) with records [(sql, expected_error)]
    in file order ('reset' as expected_error clears the state). Returns raw
    candidates (source, setup_state, target_index, records, site, obs_index,
    verb). Diversity before volume: a literal inside a function call counts
    against (function, position) as in the harvest; any other literal
    against (file, statement verb, context), at most per_file, and against
    (verb, context), at most per_context; one per statement shape."""
    import hashlib
    files = sorted(files, key=lambda f: hashlib.sha1(f[0].encode()).hexdigest())
    seen, shapes, out, rb_out = {}, set(), [], []
    rb_limit = 1000    # the read-back and string-pattern candidates, apart from the other quotas
    for source, recs in files:
        state = []
        for i, (st, err) in enumerate(recs):
            if err == 'reset':
                state = []
                continue
            if err:
                continue
            if _target(st, engine_tag) and _ok_text(st, engine_tag):
                obs = i if QUERY.match(st) else None
                if obs is None:
                    for j in range(i + 1, min(i + 4, len(recs))):
                        sj, ej = recs[j]
                        if ej:
                            break
                        if QUERY.match(sj):
                            obs = j if _ok_text(sj, engine_tag) else None
                            break
                        if not _setup(sj, engine_tag) or not _ok_text(sj, engine_tag):
                            break
                for ddl in _ddl_readback(engine_tag, st):
                    # an option literal of CREATE/ALTER TABLE, observed by reading the table's definition
                    # back (the next query does not show it)
                    verb = st.split(None, 1)[0].upper()
                    recs2 = list(recs[:i + 1]) + [(ddl, None)] + list(recs[i + 1:])
                    for site in stmt_sites(st):
                        if site.context != 'ddl' or site.fn:
                            continue
                        key = ((source, verb, 'ddl-readback:' + ddl.split()[0], site.kind), per_file)
                        shp = (key[0], re.sub(r'\d+', '#', site.template)[:160], site.shape)
                        if shp in shapes or seen.get(key[0], 0) >= key[1]:
                            continue
                        shapes.add(shp)
                        seen[key[0]] = seen.get(key[0], 0) + 1
                        out.append((source, list(state), i, recs2, site, i + 1, verb))
                rb = _dml_readback(engine_tag, st) if obs is None else None
                if rb is not None and len(rb_out) < rb_limit:
                    # a write that no query follows (dbpage.test's INSERT INTO sqlite_dbpage is followed by
                    # ROLLBACK TO, its UPDATEs by PRAGMA integrity_check) is observed by reading the written table back.
                    # A quota of its own, keyed by the written table, so the other candidates are not crowded out.
                    verb = st.split(None, 1)[0].upper()
                    # a transaction the test left open is committed first: a write can take effect at commit
                    # (INSERT INTO sqlite_dbpage VALUES(n, NULL) truncates the file then)
                    commit = [('COMMIT', None)] if _open_txn(state) else []
                    recs2 = list(recs[:i + 1]) + commit + [(rb, None)] + list(recs[i + 1:])
                    table = rb.rsplit(' FROM ', 1)[1].lower()
                    for site in stmt_sites(st):
                        keys = [((source, verb, 'readback', site.kind, table), per_file),
                                (('readback', verb, site.kind, table), per_key)]
                        shp = (keys[0][0], re.sub(r'\d+', '#', site.template)[:160], site.shape)
                        if shp in shapes or any(seen.get(k, 0) >= cap for k, cap in keys) or len(rb_out) >= rb_limit:
                            continue
                        shapes.add(shp)
                        for k, _ in keys:
                            seen[k] = seen.get(k, 0) + 1
                        rb_out.append((source, list(state), i, recs2, site, i + 1 + len(commit), verb))
                if obs is not None:
                    verb = st.split(None, 1)[0].upper().lstrip('(')
                    for site in stmt_sites(st):
                        if site.fn:
                            keys = [(('fn', site.fn.lower(), site.argpos, site.kind), per_key)]
                        else:
                            keys = [((source, verb, site.context, site.kind), per_file),
                                    ((verb, site.context, site.kind), per_context)]
                        shp = (keys[-1][0], re.sub(r'\d+', '#', site.template)[:160], site.shape)
                        if shp in shapes:
                            if obs > i and len(rb_out) < rb_limit:
                                # the same statement again, followed by other statements, is a candidate of
                                # its own (a quota apart): 03_0027_insert_default.test repeats its CREATE TABLE before
                                # the INSERT that omits the DEFAULT column, the path that narrows the default
                                follow = tuple(re.sub(r'\d+', '#', recs[j][0])[:120] for j in range(i + 1, obs + 1))
                                shp2 = shp + (follow,)
                                k2 = (source, verb, site.context, site.kind, 'follow')
                                if shp2 not in shapes and seen.get(k2, 0) < per_file:
                                    shapes.add(shp2)
                                    seen[k2] = seen.get(k2, 0) + 1
                                    rb_out.append((source, list(state), i, recs, site, obs, verb))
                            continue
                        braces = site.kind == 'str-int' and '{' in site.shape    # a literal with braces (_no_placeholder)
                        if braces or any(seen.get(k, 0) >= cap for k, cap in keys):
                            if site.kind == 'str-int' and not site.fn and len(rb_out) < rb_limit:
                                # digits inside a string literal past the file's quota get a quota per literal
                                # pattern (letters and other digits collapsed), of their own: otherwise the first
                                # literals of a file take it all, and ltree.sql's lquery repeat counts ('a.*{3}.e')
                                # get no slot
                                skel = re.sub(r'\d+', '#', re.sub(r'[A-Za-z_]+', 'a', site.shape))
                                k2 = (source, verb, site.context, site.kind, skel)
                                if seen.get(k2, 0) < per_file:
                                    shapes.add(shp)
                                    seen[k2] = seen.get(k2, 0) + 1
                                    rb_out.append((source, list(state), i, recs, site, obs, verb))
                            continue
                        shapes.add(shp)
                        for k, _ in keys:
                            seen[k] = seen.get(k, 0) + 1
                        out.append((source, list(state), i, recs, site, obs, verb))
                        if len(out) >= limit:
                            return out + rb_out
            if _setup(st, engine_tag) and _ok_text(st, engine_tag):
                state.append(st)
    return out + rb_out


def _render(prog, v, name):
    return [x.replace('{v}', str(v)).replace('{t}', name) for x in prog]


def _canon(o, unordered):
    if unordered and o.ok and len(o.rows) > 1:
        return Obs('ok', rows=sorted(o.rows))
    return o


DDL = re.compile(r'^\s*(CREATE|ALTER|DROP|TRUNCATE|RENAME|ANALYZE|OPTIMIZE|REPAIR|LOCK|UNLOCK|FLUSH)\b', re.I)


def make_slot(engine_tag, cand, iso, state_slice):
    source, _, i, recs, site, obs, verb = cand
    mid = [recs[j][0] for j in range(i + 1, obs)] if obs > i else []
    query = site.template if obs == i else recs[obs][0]
    value_setup = ([site.template] if obs > i else []) + mid
    k = site.value
    small = (k, k + 1, k + 2) if k >= 0 else (k, k - 1, k - 2)
    unordered = not re.search(r'\bORDER\s+BY\b', query, re.I)
    txn = False
    if iso.where == 'setup' and iso.txn_ok and not any(DDL.match(st) for st in value_setup):
        # MySQL family, no DDL among the value's statements: the database and its
        # tables are built once per slot (fixture), and every probe runs in a
        # transaction on a fresh session, rolled back when the session closes. No
        # DDL per probe (TiDB runs DDL one job at a time: per-probe databases built
        # a backlog of hundreds of jobs on v7.5). Session settings are per probe.
        sess = [st for st in state_slice if re.match(r'\s*SET\b', st, re.I)]
        tables = [st for st in state_slice if not re.match(r'\s*SET\b', st, re.I)]
        fixture = tuple(iso.prefix) + tuple(tables)
        setup = ('USE {t}',) + tuple(sess) + ('BEGIN',) + tuple(value_setup)
        txn = True
    elif iso.where == 'setup':
        setup = tuple(iso.prefix) + tuple(state_slice) + tuple(value_setup)
        fixture = ()
    else:
        setup = tuple(value_setup)
        fixture = tuple(iso.prefix) + tuple(state_slice)
    in_fn = site.context == 'fn' or (site.kind == 'str-int' and site.fn)
    # a statement slot gets the collision check only: each of its probes replays the test's setup, and the
    # monotonic and sibling checks would need a ladder of about thirty values per slot
    ors = ['wrap']
    meta = {'kind': site.kind, 'oracles': ors, 'unordered': unordered,
            'context': 'fn' if site.context == 'fn' else site.context, 'op': verb,
            'fresh': iso.fresh, 'cleanup': list(iso.cleanup), 'txn': txn}
    if in_fn:
        meta['call'] = site.fn
    if iso.fresh and verb == 'SET' and QUERY.match(query):
        # a setting's value is also observed through a prepared statement: a setting that the direct query
        # honours can break the prepared one (group_concat_max_len >= 2^32 and EXECUTE of GROUP_CONCAT, MySQL #102344)
        prep = "PREPARE wbt_ps FROM '%s'" % query.rstrip().rstrip(';').replace('\\', '\\\\').replace("'", "''")
        meta['paths'] = {'direct': (setup, query), 'prepared': (tuple(setup) + (prep,), 'EXECUTE wbt_ps')}
        meta['pool'] = [2**31 - 1, 2**31, 2**32 - 1, 2**32, 2**32 + 1, 2**63 - 1, 2**63, 2**64 - 1]
        meta['oracles'] = ors + ['paths']
    return Slot(engine_tag, 'statement', site.fn if in_fn else site.context, query, setup=setup,
                fixture=fixture, small=small, pos=site.argpos if in_fn else -1,
                source='stmt:' + source, meta=meta)


def validate(eng, engine_tag, cand, iso, sliced, run_kw, uid, repairs=6):
    """Run the slot's three base values on the reference engine. A setup
    statement that fails is dropped and the run repeated (the test expected an
    error there, or depends on a file this harness does not load). The slot is
    kept if every base answers, the answers repeat, and at least two differ."""
    state = list(sliced)
    name = 'wv%s_t' % uid
    for _ in range(repairs + 1):
        slot = make_slot(engine_tag, cand, iso, state)
        prog_fixed = list(slot.fixture)
        prog_v = list(slot.setup) + [slot.query]
        n_prefix = len(iso.prefix)
        obs = []
        retry = False
        if slot.meta.get('txn'):
            # the fixture once; a failing table statement is dropped and the fixture rebuilt
            fx = eng.run(_render(prog_fixed, 0, name), **run_kw)
            if not fx.ok:
                for st in iso.cleanup:
                    eng.run(_render([st], 0, name), **run_kw)
                k = fx.failed_at - n_prefix
                tables = [st for st in state if not re.match(r'\s*SET\b', st, re.I)]
                if fx.status == 'setup_err' or (fx.status == 'err' and 0 <= k < len(tables)):
                    if 0 <= k < len(tables):
                        state.remove(tables[k])
                        continue
                return None
            prog_fixed = []                  # built; the probes below run on it
        for b in slot.small:
            o = eng.run(_render(prog_fixed + prog_v, b, name), **run_kw)
            if o.status == 'setup_err' and o.failed_at >= n_prefix and not slot.meta.get('txn'):
                k = o.failed_at - n_prefix
                if k < len(state):
                    del state[k]
                    retry = True
                    break
                obs = None
                break
            obs.append(o)
            if not o.ok:
                break
        again = None
        if slot.meta.get('txn') and obs and len(obs) == 3 and all(o.ok for o in obs):
            again = eng.run(_render(prog_v, slot.small[0], name), **run_kw)   # before the database goes
        for st in iso.cleanup:
            eng.run(_render([st], 0, name), **run_kw)
        if retry:
            continue
        if not obs or len(obs) < 3 or not all(o.ok for o in obs):
            return None
        if any(len(o.rows) > 1000 for o in obs):
            return None          # a large result makes every equality check slow (value by value, sorted)
        u = slot.meta['unordered']
        if again is None:
            again = eng.run(_render(prog_fixed + prog_v, slot.small[0], name), **run_kw)
            for st in iso.cleanup:
                eng.run(_render([st], 0, name), **run_kw)
        if not same_obs(_canon(again, u), _canon(obs[0], u)):
            return None
        reps = []
        for o in obs:
            c = _canon(o, u)
            if not any(same_obs(c, r) for r in reps):
                reps.append(c)
        return slot if len(reps) >= 2 else None
    return None


def build(eng, engine_tag, files, family, workers=16, per_key=6, limit=4000, max_setup=40,
          run_kw=None, log=print, sliced=True):
    """Statement slots for one engine (the reference engine of a family)."""
    iso = ISO[family]
    run_kw = run_kw or ({'fresh': True} if iso.fresh else {})
    if iso.where == 'setup':
        # a server without transactions (Databend before 1.0 rejects BEGIN) gets a database per probe
        # instead of a rolled-back transaction, which would lose every slot that needs one
        o = eng.run(['BEGIN', 'ROLLBACK'], **run_kw)
        if not o.ok:
            from dataclasses import replace
            iso = replace(iso, txn_ok=False)
            log('  no BEGIN on this server: statement slots use a database per probe')
    cands = candidates(engine_tag, files, per_key=per_key, limit=limit)
    items = []
    for n, c in enumerate(cands):
        source, state, i, recs, site, obs, verb = c
        needed = [site.template] + [recs[j][0] for j in range(i + 1, obs + 1)] if obs > i else [site.template]
        st = slice_setup(state, needed, max_setup) if sliced else state[-max_setup:]
        if st is None:
            continue
        items.append((n, c, st))
    log('  statement candidates: %d literals in %d statements; validating on %s' %
        (len(items), len({(c[0], c[2]) for _, c, _ in items}), getattr(eng, 'name', engine_tag)))

    def one(item):
        n, c, st = item
        try:
            return validate(eng, engine_tag, c, iso, st, run_kw, uid='%d' % n)
        except Exception:
            return None
    with ThreadPoolExecutor(workers) as ex:
        slots = [s for s in ex.map(one, items) if s is not None]
    log('  statement slots (live, stable): %d' % len(slots))
    return slots
