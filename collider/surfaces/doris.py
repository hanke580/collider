"""Doris surfaces. Doris is StarRocks' sibling and shares its SQL, so the slots come from the same places, with
Doris' own catalog and tests:

  catalog   SHOW FULL BUILTIN FUNCTIONS (signatures, as on StarRocks) and the integer-valued session variables
            (starrocks.catalog, function_slots, setting_slots)
  context   the StarRocks context patterns (accumulators, decimal literal width, casts, and the constant-narrowing
            patterns of wide.py), with the engine named doris
  harvest   whole function arguments of the self-contained SELECTs of regression-test/suites
  stmt      every integer literal of those suites' statements (stmt.build, the MySQL family's isolation with a
            database per probe: Doris allows no query in a transaction)

The suites are Groovy: each statement is a string argument of sql, qt_<name>, order_qt_<name> or sql_<name>,
in triple or single quotes; a statement inside a test { } block that names an exception is an expected error.
${name} and $name are replaced by the file's own `def name = "..."` string constants; a statement that still
refers to anything else is left out."""
import dataclasses
import os
import re

from ..core import Slot
from . import starrocks as R

_CALL = re.compile(r'\b(sql|qt_\w+|order_qt_\w+|sql_\w+|explain)\s*\(?\s*("""|\'\'\'|"|\')(.*?)\2', re.S)
_DEF = re.compile(r'\bdef\s+(\w+)\s*=\s*("""|\'\'\'|"|\')([^"\'$\n]*)\2')
_TEST = re.compile(r'\btest\s*\{')
_VAR = re.compile(r'\$\{\s*(\w+)\s*\}|\$(\w+)')


def _blocks(text):
    """the spans of the test { } blocks that expect an exception"""
    out = []
    for m in _TEST.finditer(text):
        depth, i = 0, m.end() - 1
        while i < len(text):
            if text[i] == '{':
                depth += 1
            elif text[i] == '}':
                depth -= 1
                if depth == 0:
                    break
            i += 1
        if re.search(r'\bexception\b', text[m.start():i]):
            out.append((m.start(), i))
    return out


def doris_records(path):
    """(statement, expected_error) per statement of a Doris regression suite, in file order"""
    try:
        text = open(path, errors='replace').read()
    except OSError:
        return []
    consts = {m.group(1): m.group(3) for m in _DEF.finditer(text)}
    errs = _blocks(text)
    out = [('', 'reset')]
    for m in _CALL.finditer(text):
        body = m.group(3)

        def sub(v):
            k = v.group(1) or v.group(2)
            return consts.get(k, v.group(0))
        body = _VAR.sub(sub, body)
        if '$' in body:
            continue
        err = 'expected' if any(a <= m.start() <= b for a, b in errs) else None
        for st in [x.strip() for x in body.split(';')]:
            if st:
                out.append((' '.join(st.split()), err))
    return out


def test_files(testdir):
    for root, _, files in sorted(os.walk(testdir)):
        for f in sorted(files):
            if f.endswith('.groovy'):
                yield os.path.join(root, f)


def harvest_slots(testdir, per_key=6, limit=4000):
    from .harvest import sites, Deduper
    dd, out = Deduper(per_key), []
    for path in test_files(testdir):
        for sql, err in doris_records(path):
            if err or not re.match(r'\s*SELECT\b', sql, re.I) or re.search(r'\bFROM\b', sql, re.I):
                continue
            for site in sites(sql):
                if R.DENY.match(site.fn or '') or not dd.take(site):      # volatile or sleeping, as in the catalog
                    continue
                k = site.value
                out.append(Slot('doris', 'function', site.fn, site.template, small=(k, k + 1, k + 2),
                                pos=site.argpos, source='harvest:' + os.path.relpath(path, testdir),
                                meta={'kind': site.kind, 'oracles': ['wrap', 'monotonic']}))
                if len(out) >= limit:
                    return out
    return out


def build(eng, testdir=None, sources=('catalog', 'context', 'harvest', 'stmt'), workers=8, log=print):
    slots = []
    if 'catalog' in sources:
        sigs, nall = R.catalog(eng)
        fs = R.function_slots(eng, sigs, 'doris', workers, log=log)
        ss = R.setting_slots(eng, 'doris')
        log('doris catalog: %d functions listed, %d with an integer parameter; live integer positions: %d; '
            'setting slots: %d' % (nall, len(sigs), len(fs), len(ss)))
        slots += fs + ss
    if 'context' in sources:
        cs = R.accumulator_slots() + R.decimal_width_slots() + R.cast_slots()
        from . import wide
        cs += wide.starrocks()
        wide.float32_exact(cs)
        cs = [dataclasses.replace(s, engine='doris') for s in cs]
        log('  doris context slots: %d' % len(cs))
        slots += cs
    if testdir and 'harvest' in sources:
        hs = harvest_slots(testdir)
        log('  harvested slots: %d' % len(hs))
        slots += hs
    if testdir and 'stmt' in sources:
        from . import stmt
        # Doris accepts BEGIN, but in a transaction only INSERT, UPDATE, DELETE, COMMIT and ROLLBACK ("This is in a
        # transaction, only insert, update, delete, commit, rollback is acceptable"), so the MySQL family's probe in a
        # rolled-back transaction fails at its query: a database per probe instead, as on a server without BEGIN
        # (in a transaction, 20 of 3,000 literals were live; in a sample of 40, a database each keeps 16)
        stmt.ISO.setdefault('doris', dataclasses.replace(stmt.ISO['mysql'], txn_ok=False))
        files = [(os.path.relpath(p, testdir), doris_records(p)) for p in test_files(testdir)]
        slots += stmt.build(eng, 'doris', files, 'doris', min(workers, 8), limit=2000, log=log)
    return slots
