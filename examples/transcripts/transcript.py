#!/usr/bin/env python3
"""Run a case-study script on a MySQL-protocol server and print a transcript in statement order.

  python3 transcript.py --port PORT [--password PW] NAME.sql > NAME.txt

The script is plain SQL, one statement per line, ending in ';'. Comment lines ('-- ...') are copied
into the transcript. '-- @session TITLE' closes the connection and opens a new one, so everything
after it is read by a fresh session. For every statement the transcript shows the statement, then
its rows, 'Query OK' with the affected rows, or the error with its code and SQLSTATE, and then the
warnings the server reports for it (SHOW WARNINGS), also when there are none.

The stock command-line client prints an error before the echo of the statement that raised it when
its output is not a terminal; this runner exists only to keep the order. Nothing is filtered.
"""
import argparse
import datetime
import sys

import pymysql


def table(cols, rows):
    cells = [[('NULL' if v is None else (v.decode('utf-8', 'backslashreplace') if isinstance(v, bytes) else str(v)))
              for v in r] for r in rows]
    w = [max(len(c), *(len(r[i]) for r in cells)) if cells else len(c) for i, c in enumerate(cols)]
    line = '+' + '+'.join('-' * (x + 2) for x in w) + '+'
    out = [line, '| ' + ' | '.join(c.ljust(x) for c, x in zip(cols, w)) + ' |', line]
    out += ['| ' + ' | '.join(v.ljust(x) for v, x in zip(r, w)) + ' |' for r in cells]
    return '\n'.join(out + [line])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('script')
    ap.add_argument('--host', default='127.0.0.1')
    ap.add_argument('--port', type=int, required=True)
    ap.add_argument('--user', default='root')
    ap.add_argument('--password', default='')
    ap.add_argument('--db', default='collider_case_studies')
    ap.add_argument('--prompt', default='MariaDB')
    a = ap.parse_args()

    def connect(db=None):
        return pymysql.connect(host=a.host, port=a.port, user=a.user, password=a.password, database=db,
                               autocommit=True, charset='utf8mb4')
    c = connect()
    cur = c.cursor()
    cur.execute('DROP DATABASE IF EXISTS `%s`' % a.db)
    cur.execute('CREATE DATABASE `%s`' % a.db)
    try:
        cur.execute('SELECT VERSION(), @@version_comment, @@GLOBAL.sql_mode')
        ver, comment, mode = cur.fetchone()
        if str(comment).startswith('@'):       # Databend echoes the variable's name
            raise pymysql.MySQLError('no such variables')
    except pymysql.MySQLError:                 # a server that speaks the protocol but has no such variables
        cur.execute('SELECT VERSION()')
        ver, comment, mode = cur.fetchone()[0], 'no version_comment', 'not applicable'
    c.close()
    print('# transcript of %s, run %s' % (a.script, datetime.datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')))
    print('# server: %s (%s) at %s:%d; global sql_mode: %s' % (ver, comment, a.host, a.port, mode))
    print('# every session below is a new connection to an empty scratch database; autocommit is on')
    c = None
    for raw in open(a.script):
        line = raw.rstrip('\n')
        if not line.strip():
            print()
            continue
        if line.startswith('-- @session'):
            if c:
                c.close()
            c = connect(a.db)
            cur = c.cursor()
            print('\n===== session: %s (a new connection) =====' % line[len('-- @session'):].strip())
            continue
        if line.startswith('--'):
            print(line)
            continue
        stmt = line.rstrip().rstrip(';')
        print('%s> %s;' % (a.prompt, stmt))
        try:
            n = cur.execute(stmt)
            if cur.description:
                rows = cur.fetchall()
                if rows:
                    print(table([d[0] for d in cur.description], rows))
                print('%d row%s in set' % (len(rows), '' if len(rows) == 1 else 's') if rows else 'Empty set')
            else:
                print('Query OK, %d row%s affected' % (n, '' if n == 1 else 's'))
        except pymysql.MySQLError as e:
            code = e.args[0]
            state = getattr(e, 'sqlstate', None)
            print('ERROR %s%s: %s' % (code, ' (%s)' % state if state else '', e.args[1] if len(e.args) > 1 else e))
        if not stmt.upper().startswith('SHOW WARNINGS'):
            try:
                cur.execute('SHOW WARNINGS')
                w = cur.fetchall()
                print('  warnings: ' + ('; '.join('%s %s: %s' % x for x in w) if w else 'none'))
            except pymysql.MySQLError:
                print('  warnings: (the server has no SHOW WARNINGS)')
    if c:
        c.close()
    c = connect()
    c.cursor().execute('DROP DATABASE `%s`' % a.db)
    c.close()


if __name__ == '__main__':
    sys.exit(main())
