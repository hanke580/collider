"""PostgreSQL surfaces. Catalog: pg_proc (typed arguments, so integer positions
are known), pg_settings. Contexts: access-method neutrality per operator class
with NaN/inf values, extension GUC x extension operator class, text round trip
of typed literals, code-point round trip. Harvest: regress and contrib SQL."""
import os
import re

from .. import values as V
from ..core import Slot
from .common import parallel_map, live
from .harvest import psql_statements, sites, Deduper

WRAP = ("SELECT CASE WHEN length(x::text) <= 256 THEN x::text END, length(x::text), "
        "md5(x::text), pg_typeof(x)::text FROM (SELECT %CALL% AS x) s")
WRAP_SRF = ("SELECT count(*), md5(string_agg(x::text, ',')) FROM "
            "(SELECT x FROM %CALL% AS x LIMIT 1000) s")
FN_MEASURES = [('num', 0, 'num'), ('len', 1, 'len')]
FILL = {
    'text': ["'abcdefghij'", "'a.b.c.d'"], 'varchar': ["'abcdefghij'"], 'bpchar': ["'abcdefghij'"],
    'name': ["'abcdefghij'"], 'int2': ['3'], 'int4': ['3'], 'int8': ['3'], 'numeric': ['1.5'],
    'float8': ['1.5'], 'float4': ['1.5'], 'bool': ['true'], 'date': ["'2000-01-01'::date"],
    'timestamp': ["'2000-01-01 12:34:56'::timestamp"], 'timestamptz': ["'2000-01-01 12:34:56+00'::timestamptz"],
    'time': ["'12:34:56'::time"], 'interval': ["'1 day'::interval"], 'bytea': ["'\\x0102030405'::bytea"],
    'json': ["'[10,20,30]'::json"], 'jsonb': ["'[10,20,30]'::jsonb"], '_int4': ["ARRAY[1,2,3]"],
    '_text': ["ARRAY['a','b','c']"], 'bit': ["B'10101'"], 'varbit': ["B'10101'"],
    'inet': ["'192.168.1.5/24'::inet"], 'cidr': ["'192.168.1.0/24'::cidr"], 'tsvector': ["'a b c'::tsvector"],
    'tsquery': ["'a & b'::tsquery"], 'point': ["'(1,2)'::point"], 'box': ["'(0,0),(1,1)'::box"],
    'uuid': ["'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid"], 'money': ["'1.50'::money"],
}
DENY = re.compile(r'^(pg_sleep|pg_terminate_backend|pg_cancel_backend|pg_reload_conf|pg_rotate_logfile|'
                  r'pg_promote|lo_|pg_advisory|pg_try_advisory|pg_read_|pg_ls_|pg_stat_reset|pg_switch_wal|'
                  r'pg_create_|pg_drop_|pg_replication_|pg_logical_|pg_backup_|setval|nextval|currval|'
                  r'pg_notify|dblink|pg_import_system|pg_log_backend|pg_wal_replay|binary_upgrade|'
                  r'pg_copy_|pg_sync_|pg_stat_|txid_|pg_xact|pg_current_|pg_snapshot|gen_random|random|'
                  r'pg_get_|pg_relation_|pg_table|pg_index|pg_partition|pg_filenode|pg_tablespace|'
                  r'brin_|gin_clean|pg_visible|pg_column|pg_indexam|pg_event|pg_trigger|'
                  r'set_config|pg_set_|pg_clear_|pg_restore_|pg_sequence|pg_extension|pg_size|'
                  r'pg_database_size|pg_total|pg_ls|pg_file|lo|pg_blocking|pg_safe|pg_isolation|'
                  r'pg_listening|pg_postmaster|pg_conf|pg_jit|pg_has_|has_|pg_hba|pg_ident|pg_show|'
                  r'pg_available|pg_options|pg_mcv|pg_get_wal|pg_split|pg_walfile|pg_control|'
                  r'satisfies_hash_partition|generate_series$|repeat$|lpad$|rpad$|pg_input_|'
                  r'pg_numa|pg_shmem|pg_get_shmem|pg_buffercache|pg_prewarm|pg_wal|pg_last_)')


def ensure_extensions(eng):
    exts = ['pgcrypto', 'pg_trgm', 'cube', 'seg', 'hstore', 'ltree', 'intarray', 'fuzzystrmatch',
            'citext', 'isn', 'tablefunc', 'btree_gist', 'btree_gin', 'pg_trgm']
    got = []
    for x in exts:
        try:
            eng.execute_autocommit(['CREATE EXTENSION IF NOT EXISTS %s' % x])
            got.append(x)
        except Exception:
            pass
    return got


def catalog_functions(eng):
    q = ("SELECT p.proname, p.proretset, array_to_string(ARRAY(SELECT t.typname FROM unnest(p.proargtypes) "
         "WITH ORDINALITY a(oid, n) JOIN pg_type t ON t.oid = a.oid ORDER BY a.n), ',') "
         "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
         "WHERE n.nspname IN ('pg_catalog', 'public') AND p.prokind = 'f' AND p.pronargs BETWEEN 1 AND 4 "
         "AND p.proargtypes::oid[] && ARRAY[20, 21, 23]::oid[] AND p.prorettype NOT IN "
         "(SELECT oid FROM pg_type WHERE typname IN ('internal','trigger','event_trigger','language_handler',"
         "'fdw_handler','index_am_handler','tsm_handler','table_am_handler','void','record')) "
         "AND p.oid NOT IN (SELECT oprcode FROM pg_operator) "
         "AND p.oid NOT IN (SELECT unnest(ARRAY[aggtransfn, aggfinalfn, aggcombinefn, aggserialfn, "
         "aggdeserialfn, aggmtransfn, aggminvtransfn, aggmfinalfn])::oid FROM pg_aggregate) "
         "AND p.oid NOT IN (SELECT typinput FROM pg_type UNION SELECT typoutput FROM pg_type "
         "UNION SELECT typreceive FROM pg_type UNION SELECT typsend FROM pg_type)")
    o = eng.run([q])
    out = []
    for row in o.rows:
        name = row[0].strip("'")
        if DENY.match(name):
            continue
        types = row[2].strip("'").split(',')
        if any(t not in FILL for t in types):
            continue
        out.append((name, row[1].strip("'") == 't', types))
    return out


def function_slots(eng, fns, workers=32):
    def one(item):
        name, srf, types = item
        res = []
        for pos, t in enumerate(types):
            if t not in ('int2', 'int4', 'int8'):
                continue
            from itertools import islice, product
            others = [FILL[x] for i, x in enumerate(types) if i != pos]
            for combo in islice(product(*others), 12):
                args = list(combo)
                args.insert(pos, '({v})::%s' % t)
                call = '%s(%s)' % (name, ', '.join(args))
                q = (WRAP_SRF if srf else WRAP).replace('%CALL%', call)
                obs = []
                for b in (1, 2, 3):
                    obs.append(eng.run([q.replace('{v}', str(b))]))
                    if not obs[-1].ok:
                        break
                if len(obs) == 3 and live(obs):
                    res.append(Slot('postgres', 'function', name, q, small=(1, 2, 3), pos=pos,
                                    meta={'call': call, 'argtype': t, 'size_like': not srf,
                                          'kind_col': None if srf else 3,
                                          'measures': FN_MEASURES if not srf else [('num', 0, 'num')],
                                          'oracles': ['wrap', 'monotonic']}))
                    break
        return res
    return parallel_map(one, fns, workers)


def guc_slots(eng):
    o = eng.run(["SELECT name, vartype FROM pg_settings WHERE vartype IN ('integer','real') "
                 "AND context IN ('user','superuser') ORDER BY name"])
    out = []
    for name, vt in o.rows:
        n = name.strip("'")
        if n in ('statement_timeout', 'lock_timeout', 'idle_in_transaction_session_timeout',
                 'transaction_timeout', 'idle_session_timeout'):
            continue
        out.append(Slot('postgres', 'setting', n, "SELECT setting FROM pg_settings WHERE name = '%s'" % n,
                        setup=('SET %s = {v}' % (n if '.' not in n else '"%s"' % n),),
                        small=(100, 101, 102),
                        meta={'readback': True, 'measures': [('num', 0, 'num')],
                              'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


# literals of a normal value, and the special values that may poison a summary
AM_TYPES = {
    'box': ("'(0,0),(1,1)'::box", ["'(NaN,NaN),(0,0)'::box", "'(Infinity,Infinity),(0,0)'::box",
                                   "'(1e308,1e308),(0,0)'::box", "'(-Infinity,-Infinity),(Infinity,Infinity)'::box"],
            "'(-2,-2),(2,2)'::box"),
    'point': ("'(0.5,0.5)'::point", ["'(NaN,NaN)'::point", "'(Infinity,0)'::point", "'(1e308,-1e308)'::point"],
              "'(0.5,0.5)'::point"),
    'float8': ('0.5::float8', ["'NaN'::float8", "'Infinity'::float8", "'-Infinity'::float8", '1e308::float8',
                               "'-0'::float8"], '0.5::float8'),
    'float4': ('0.5::float4', ["'NaN'::float4", "'Infinity'::float4", '3.4e38::float4', "'-0'::float4"],
               '0.5::float4'),
    'numeric': ('0.5::numeric', ["'NaN'::numeric", "'Infinity'::numeric", "'-Infinity'::numeric"], '0.5::numeric'),
    'circle': ("'<(0,0),1>'::circle", ["'<(NaN,NaN),1>'::circle", "'<(0,0),Infinity>'::circle"],
               "'<(0,0),2>'::circle"),
    'polygon': ("'((0,0),(0,1),(1,1),(1,0))'::polygon", ["'((NaN,NaN),(0,1),(1,1))'::polygon"],
                "'((-2,-2),(-2,2),(2,2),(2,-2))'::polygon"),
}


def am_neutrality_slots(eng):
    q = ("SELECT am.amname, opc.opcname, t.typname, op.oid::regoperator::text, "
         "format_type(ao.amoplefttype, NULL), format_type(ao.amoprighttype, NULL) "
         "FROM pg_opclass opc JOIN pg_am am ON am.oid = opc.opcmethod JOIN pg_type t ON t.oid = opc.opcintype "
         "JOIN pg_amop ao ON ao.amopfamily = opc.opcfamily AND ao.amoppurpose = 's' "
         "JOIN pg_operator op ON op.oid = ao.amopopr "
         "WHERE t.typname IN (%s) AND ao.amoplefttype = opc.opcintype AND ao.amoprighttype = opc.opcintype "
         "ORDER BY 1, 2, 4" % ', '.join("'%s'" % k for k in AM_TYPES))
    o = eng.run([q])
    out = []
    for row in o.rows:
        am, opc, typ, oper = [x.strip("'") for x in row[:4]]
        opname = oper.split('(')[0]
        normal, specials, probe = AM_TYPES[typ]
        setup = ('CREATE TABLE {t}(v %s)' % typ,
                 'INSERT INTO {t} SELECT %s FROM generate_series(1, 3000)' % normal,
                 'INSERT INTO {t} VALUES ({v})',
                 'CREATE INDEX ON {t} USING %s (v %s)' % (am, opc), 'ANALYZE {t}')
        query = 'SELECT count(*) FROM {t} WHERE v %s %s' % (opname, probe)
        out.append(Slot('postgres', 'am-neutrality', '%s/%s %s' % (am, opc, opname), '', vtype='raw',
                        source='context:am-neutrality',
                        meta={'paths': {'seqscan': (setup + ('SET LOCAL enable_indexscan = off',
                                                             'SET LOCAL enable_bitmapscan = off'), query),
                                        'index': (setup + ('SET LOCAL enable_seqscan = off',), query)},
                              'pool': specials, 'oracles': ['paths']}))
    return out


def ext_guc_slots(eng):
    """A GUC owned by an extension, against every operator class of the same
    extension: the GUC's legal range end-points must not change an answer."""
    o = eng.run(["SELECT similarity('a', 'a')",
                 "SELECT name, min_val, max_val FROM pg_settings WHERE name LIKE '%.%' AND vartype = 'real'"])
    gucs = [(r[0].strip("'"), r[1].strip("'"), r[2].strip("'")) for r in o.rows]
    o2 = eng.run(["SELECT e.extname, am.amname, opc.opcname, op.oid::regoperator::text FROM pg_opclass opc "
                  "JOIN pg_depend d ON d.objid = opc.oid AND d.classid = 'pg_opclass'::regclass AND d.deptype = 'e' "
                  "JOIN pg_extension e ON e.oid = d.refobjid JOIN pg_am am ON am.oid = opc.opcmethod "
                  "JOIN pg_amop ao ON ao.amopfamily = opc.opcfamily AND ao.amoppurpose = 's' "
                  "JOIN pg_operator op ON op.oid = ao.amopopr JOIN pg_type t ON t.oid = opc.opcintype "
                  "WHERE t.typname = 'text' AND ao.amoprighttype = 'text'::regtype"])
    out = []
    for g, lo, hi in gucs:
        ext = g.split('.')[0]
        for row in o2.rows:
            e, am, opc, oper = [x.strip("'") for x in row]
            if e != ext:
                continue
            opname = oper.split('(')[0]
            setup = ('CREATE TABLE {t}(v text)',
                     "INSERT INTO {t} SELECT md5(i::text) FROM generate_series(1, 20000) i",
                     "INSERT INTO {t} VALUES ('apple')",
                     'CREATE INDEX ON {t} USING %s (v %s)' % (am, opc), 'ANALYZE {t}',
                     'SET LOCAL "%s" = {v}' % g)
            query = "SELECT count(*) FROM {t} WHERE v %s 'apple'" % opname
            out.append(Slot('postgres', 'ext-guc-neutrality', '%s x %s/%s %s' % (g, am, opc, opname), '',
                            vtype='raw', source='context:ext-guc',
                            meta={'paths': {'seqscan': (setup + ('SET LOCAL enable_indexscan = off',
                                                                 'SET LOCAL enable_bitmapscan = off'), query),
                                            'index': (setup + ('SET LOCAL enable_seqscan = off',), query)},
                                  'pool': [lo, '1e-300', '0.3', hi], 'oracles': ['paths']}))
    return out


def roundtrip_slots():
    out = []
    pool = [x for x in V.width_neighbours() if x]
    for unit in ('microseconds', 'milliseconds', 'seconds', 'minutes', 'hours', 'days', 'months', 'years'):
        lit = "('{v} %s'::interval)" % unit
        out.append(Slot('postgres', 'text-roundtrip', 'interval ' + unit, '', vtype='raw',
                        source='context:text-roundtrip',
                        meta={'paths': {'text': ((), 'SELECT %s::text' % lit),
                                        'reread': ((), 'SELECT (%s::text)::interval::text' % lit)},
                              'pool': pool, 'oracles': ['paths']}))
    for typ in ('int8', 'numeric', 'float8', 'money'):
        lit = "('{v}'::%s)" % typ
        out.append(Slot('postgres', 'text-roundtrip', typ, '', vtype='raw', source='context:text-roundtrip',
                        meta={'paths': {'text': ((), 'SELECT %s::text' % lit),
                                        'reread': ((), 'SELECT (%s::text)::%s::text' % (lit, typ))},
                              'pool': pool, 'oracles': ['paths']}))
    cps = [c for c in V.CODEPOINTS if c > 0]
    out.append(Slot('postgres', 'roundtrip', 'chr/ascii', '', vtype='raw', source='context:codepoint',
                    meta={'paths': {'roundtrip': ((), 'SELECT ascii(chr({v}))')},
                          'expect': lambda v: (str(v),), 'pool': cps, 'oracles': ['paths']}))
    return out


def harvest_slots(srcdir, per_key=6, limit=4000):
    files = []
    dd = Deduper(per_key)
    for sub in ('src/test/regress/sql', 'contrib'):
        root = os.path.join(srcdir, sub)
        for r, _, fs in os.walk(root):
            if sub == 'contrib' and not r.endswith('/sql'):
                continue
            files += [os.path.join(r, f) for f in sorted(fs) if f.endswith('.sql')]
    dd, out = Deduper(per_key), []
    for path in files:
        for st in psql_statements(path):
            if not re.match(r'\s*SELECT\b', st, re.I) or re.search(r'\bFROM\b', st, re.I):
                continue
            if re.search(r'pg_sleep|random|now\(\)|clock_|txid|pg_|:|\bcurrent_', st, re.I) and \
               not re.search(r'::', st):
                continue
            for site in sites(st):
                if DENY.match(site.fn.lower()):
                    continue
                if not dd.take(site):
                    continue
                k = site.value
                out.append(Slot('postgres', 'function', site.fn, site.template, small=(k, k + 1, k + 2),
                                pos=site.argpos, source='harvest:' + os.path.relpath(path, srcdir),
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, srcdir=None, sources=('catalog', 'context', 'harvest'), workers=32, log=print):
    exts = ensure_extensions(eng)
    log('postgres extensions: %s' % ', '.join(exts))
    slots = []
    if 'catalog' in sources:
        fns = catalog_functions(eng)
        fs = function_slots(eng, fns, workers)
        log('  catalog functions with an integer argument: %d; live slots: %d' % (len(fns), len(fs)))
        gs = guc_slots(eng)
        log('  setting slots: %d' % len(gs))
        ops = operator_slots(eng, workers)
        if ops:
            log('  operator slots (1.2): %d' % len(ops))
        slots += fs + gs + ops
    if 'context' in sources:
        am = am_neutrality_slots(eng)
        eg = ext_guc_slots(eng)
        rt = roundtrip_slots()
        log('  access-method slots: %d, extension-GUC slots: %d, round-trip slots: %d' % (len(am), len(eg), len(rt)))
        slots += am + eg + rt
        wd = _wide('postgres')
        log('  constant-narrowing slots at binary widths (1.2): %d' % len(wd))
        slots += wd
    if 'harvest' in sources and srcdir:
        hs = harvest_slots(srcdir)
        log('  harvested slots: %d' % len(hs))
        slots += hs
    if 'stmt' in sources and srcdir:
        from . import stmt
        files = []
        for sub in ('src/test/regress/sql', 'contrib'):
            for r, _, fs in os.walk(os.path.join(srcdir, sub)):
                if sub == 'contrib' and not r.endswith('/sql'):
                    continue
                for f in sorted(fs):
                    if f.endswith('.sql'):
                        path = os.path.join(r, f)
                        files.append((os.path.relpath(path, srcdir), stmt.psql_records(path)))
        slots += stmt.build(eng, 'postgres', files, 'postgres', workers, log=log)
    return slots


def _wide(engine):
    """Constant narrowing at binary widths (surfaces/wide.py)."""
    from . import wide
    return getattr(wide, engine)()


# operator slots: pg_proc alone (without the operators' implementations) and integer positions alone would
# leave out interval * float8, whose product reaches 2^63 microseconds. Every binary operator with an integer
# or float operand and a non-boolean result, the value at that operand, the other filled; an interval of one microsecond lets a product reach
# the 64-bit microsecond field at the float pool's 2^63.
WRAP_INTERVAL = "SELECT extract(epoch FROM x), pg_typeof(x)::text FROM (SELECT %CALL% AS x) s"
OP_FILL = dict(FILL, interval=["'1 microsecond'::interval", "'1 day'::interval"])
NUM = {'int2': 'int', 'int4': 'int', 'int8': 'int', 'float4': 'float', 'float8': 'float'}


def operator_slots(eng, workers=32):
    q = ("SELECT o.oprname, l.typname, r.typname, t.typname FROM pg_operator o "
         "JOIN pg_namespace n ON n.oid = o.oprnamespace JOIN pg_type l ON l.oid = o.oprleft "
         "JOIN pg_type r ON r.oid = o.oprright JOIN pg_type t ON t.oid = o.oprresult "
         "WHERE n.nspname IN ('pg_catalog', 'public') AND o.oprkind = 'b' AND t.typname <> 'bool' "
         "AND (l.typname IN ('int2','int4','int8','float4','float8') OR r.typname IN ('int2','int4','int8','float4','float8'))")
    o = eng.run([q])
    items = []
    for row in (o.rows if o.ok else []):
        op, lt, rt, res = (x.strip("'") for x in row)
        for pos, t in enumerate((lt, rt)):
            other = rt if pos == 0 else lt
            if t in NUM and other in OP_FILL:
                items.append((op, lt, rt, res, pos))

    def one(item):
        op, lt, rt, res, pos = item
        t = (lt, rt)[pos]
        vtype = NUM[t]
        small = (1, 2, 3) if vtype == 'int' else (1.0, 1.5, 2.0)
        other = rt if pos == 0 else lt
        meas = FN_MEASURES + [('time', 0, 'time')]
        wrap, kcol = WRAP, 3
        if res == 'interval':
            # an interval is measured by its length in seconds: its text output can fail on a value the operator
            # produced (PostgreSQL 12 prints 'interval out of range' for an interval of INT64_MIN microseconds,
            # which extract(epoch ...) reads as -9223372036854.775)
            wrap, kcol, meas = WRAP_INTERVAL, None, [("num", 0, "num")]
        for fill in OP_FILL[other]:
            val = '({v})::%s' % t
            call = '(%s %s %s)' % ((val, op, fill) if pos == 0 else (fill, op, val))
            q = wrap.replace('%CALL%', call)
            obs = []
            for b in small:
                obs.append(eng.run([q.replace('{v}', repr(b) if vtype == 'float' else str(b))]))
                if not obs[-1].ok:
                    break
            if len(obs) == 3 and live(obs):
                return [Slot('postgres', 'operator', op, q, small=small, vtype=vtype, pos=pos,
                             source='catalog:operator',
                             meta={'call': call, 'argtype': t, 'kind_col': kcol, 'measures': meas,
                                   'oracles': ['wrap', 'monotonic'] if vtype == 'int' else ['monotonic']})]
        return []
    return parallel_map(one, items, workers)
