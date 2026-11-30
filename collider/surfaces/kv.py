"""Slot builders for LevelDB and RocksDB.

Catalog (source 'catalog', surface 'setting'):
  RocksDB   every option whose default value is an integer in the option strings the library itself prints
            for default DBOptions, ColumnFamilyOptions and BlockBasedTableOptions, nested ones included.
            Two slots per option: set by its name from a string and read back from the result ('string'),
            and the same after a store was opened with the options ('open').
  LevelDB   the six integer fields of leveldb::Options (ReadOptions and WriteOptions have none), each
            through its effect on a fixed workload, since LevelDB has no read-back.
Fixtures (source 'context:storage', surface 'storage'):
  a value of N bytes and a key of N bytes, written beside two small neighbours and read back through each
  storage route, under each compression of the build; and a write batch of N entries.
"""
import re

from .. import oracles as O
from ..core import Slot, unquote
from ..adapters.kv import assignment, parse_opts

_INT = re.compile(r'^-?\d+$')

LEVELDB_INT_FIELDS = ('write_buffer_size', 'max_open_files', 'block_size', 'block_restart_interval',
                      'max_file_size', 'zstd_compression_level')
# compression of the build x how the data is filled: constant bytes under every setting, and bytes that do
# not compress under the library's default compression (snappy in both builds)
CONFIGS = {'leveldb': (('none', 'c'), ('snappy', 'c'), ('snappy', 'r')),
           'rocksdb': (('none', 'c'), ('snappy', 'c'), ('snappy', 'r'), ('zlib', 'c'))}
FILL = {'c': 'constant fill', 'r': 'random fill'}


def _int_leaves(node, prefix=()):
    for k, v in node.items():
        if isinstance(v, dict):
            yield from _int_leaves(v, prefix + (k,))
        elif isinstance(v, str) and _INT.match(v):
            yield prefix + (k,), v


def rocksdb_option_slots(eng, log=print):
    out = []
    for scope in ('db', 'cf', 'bbto'):
        o = eng.run(['optlist ' + scope])
        if not o.ok:
            raise RuntimeError('optlist %s: %s' % (scope, o.err))
        tree = parse_opts(unquote(o.scalar()))
        leaves = sorted(_int_leaves(tree))
        log('rocksdb %s options: %d listed at the top level, %d integer-valued (nested ones included)' % (
            scope, len(tree), len(leaves)))
        for path, default in leaves:
            name = '%s.%s' % (scope, '.'.join(path))
            for route, stmt in (('string', 'optset'), ('open', 'optopen')):
                out.append(Slot(eng.name, 'setting', '%s (%s)' % (name, route),
                                '%s %s %s' % (stmt, scope, assignment(path)), small=(100, 101, 102),
                                source='catalog',
                                meta={'readback': True, 'measures': [('num', 0, 'num')], 'default': default,
                                      'oracles': ['readback', 'wrap', 'monotonic']}))
    return out


def leveldb_option_slots(eng):
    out = []
    for f in LEVELDB_INT_FIELDS:
        out.append(Slot(eng.name, 'setting', 'Options.' + f, 'effect',
                        setup=('open compression=snappy opt.%s={v}' % f, 'load count=3000 size=1000', 'flush',
                               'reopen'),
                        small=(1, 2, 3), source='catalog',
                        meta={'measures': [('num', 0, 'num')], 'oracles': ['wrap', 'monotonic']}))
    return out


def storage_slots(eng):
    out = []
    for comp, fill in CONFIGS[eng.name]:
        for what in ('value', 'key'):
            if what == 'value':
                put, read, col = 'put key=t:k value=%s:{v}' % fill, 'read key=t:k', 0
            else:
                put, read, col = 'put key=%s:{v} value=t:value' % fill, 'read key=%s:{v}' % fill, 3
            nb = ('put key=lo value=t:first', 'put key=hi value=t:last')
            p0 = ('open compression=' + comp,) + nb + (put,)
            paths = {'reference': (('open model',) + nb + (put,), read),
                     'memtable': (p0, read),
                     'table': (p0 + ('flush',), read),
                     'compacted': (p0 + ('flush',) + nb + ('compact',), read),
                     'reopened': (p0 + ('reopen',), read)}
            s = Slot(eng.name, 'storage', '%s size (%s, %s)' % (what, comp, FILL[fill]), read,
                     setup=p0 + ('flush', 'reopen'), small=(1, 2, 3), source='context:storage',
                     meta={'size_like': True, 'measures': [('num', col, 'num')], 'paths': paths,
                           'oracles': ['wrap', 'monotonic', 'paths']})
            s.meta['pool'] = [x for x in O.int_pool(eng, s) if x >= 0]
            out.append(s)
    p0 = ('open compression=snappy', 'batch count={v}')
    read = 'read key=i:0'
    s = Slot(eng.name, 'storage', 'batch count', read, setup=p0 + ('flush', 'reopen'), small=(1, 2, 3),
             source='context:storage',
             meta={'measures': [('num', 2, 'num')],
                   'paths': {'reference': (('open model', 'batch count={v}'), read),
                             'memtable': (p0, read), 'table': (p0 + ('flush',), read),
                             'compacted': (p0 + ('flush', 'compact'), read),
                             'reopened': (p0 + ('reopen',), read)},
                   'oracles': ['wrap', 'monotonic', 'paths']})
    s.meta['pool'] = [x for x in O.int_pool(eng, s) if x >= 0]
    out.append(s)
    return out


def build(eng, sources=('catalog', 'context'), log=print):
    slots = []
    if 'catalog' in sources:
        cat = rocksdb_option_slots(eng, log) if eng.name == 'rocksdb' else leveldb_option_slots(eng)
        log('%s catalog slots: %d' % (eng.name, len(cat)))
        slots += cat
    if 'context' in sources:
        ctx = storage_slots(eng)
        log('%s fixture slots: %d' % (eng.name, len(ctx)))
        slots += ctx
    return slots
