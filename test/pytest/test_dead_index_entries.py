"""An index entry of a row that is dead to every transaction is marked, so later scans
skip it (#2645).

Each UPDATE leaves an index entry for the old version of the row. On heap, the first
scan that finds the version dead to everyone marks the entry. Columnar never did, so
each lookup of a key went through every old version of the row, with catalog reads
for each.

A marked entry is gone for good: nbtree removes it from the page. So the mark must
wait until no snapshot can see the row, and the removal must tell a standby which
snapshots it conflicts with. Each arm runs on heap too, as the control.

Independent of test/dead_index_entries.sh: same public seam (what lookups return and
read, and the WAL), own database, its own connections in place of the shell's fifo.
"""

import re
import threading
import time

import psycopg
import pytest

from pgc_cluster import _asroot
from pgc_vacuity import query_error

DB = "pgc_die"
UPDATES = 800
VIA = ("SET enable_seqscan = off", "SET enable_bitmapscan = off", "SET enable_indexonlyscan = off",
       "SET pgcolumnar.enable_custom_scan = off")
MANY = ("DO $$ BEGIN FOR i IN 1..%d LOOP UPDATE {} SET v = v + 1 WHERE id = 7; COMMIT; "
        "END LOOP; END $$" % UPDATES)


def _past_half(c, am, table):
    """Move a columnar table's next row number past half of all of them, where a TRUNCATE
    in place starts the numbers again at 1 (#2714)."""
    if am != "heap":
        c.execute(f"SELECT pgcolumnar.reserve_row_numbers_test('{table}', 624917741424)")


def _one(conn, sql):
    return conn.execute(sql).fetchone()[0]


def _look(conn, t, key):
    return _one(conn, f"SELECT coalesce((SELECT id || '=' || v FROM {t} WHERE id = {key}), 'no row')")


def _bufs(conn, t, key):
    """-> the buffers one lookup of the key reads, the second time"""
    conn.execute(f"SELECT v FROM {t} WHERE id = {key}")
    plan = _one(conn, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY OFF, FORMAT JSON) "
                      f"SELECT v FROM {t} WHERE id = {key}")[0]["Plan"]
    return plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]


def _range_bufs(conn, t, lo, hi):
    plan = _one(conn, "EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY OFF, FORMAT JSON) "
                      f"SELECT count(v) FROM {t} WHERE id BETWEEN {lo} AND {hi}")[0]["Plan"]
    return plan["Shared Hit Blocks"] + plan["Shared Read Blocks"]


def _fresh(conn, t, am):
    conn.execute(f"DROP TABLE IF EXISTS {t}")
    conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
    conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 100) g")
    conn.execute(f"CREATE INDEX ON {t} (v)")    # keeps heap's updates from being HOT


def _horizon(cluster, node, start, end, x0, heap=None):
    """-> yes, or what is wrong with the conflict horizons of the index's DELETE records.
    Each update is one transaction, so a removal of n entries in all covers a deleter
    numbered at least x0 + n. heap is a heap table's own file: PostgreSQL may prune its page
    first. The PRUNE record has the horizon then, and the index's record says 0 (#2746)."""
    dump = _asroot(["pg_waldump", "-s", start, "-e", end, "-p", str(cluster.datadir / "pg_wal")],
                   cluster.bindir, cluster.datadir, check=False)
    n, seen, bad, newest = 0, 0, [], 0
    for line in dump.splitlines():
        if heap and re.search(rf"desc: PRUNE.*/{heap}[ ;,]", line):
            xid = re.search(r"(?:latestRemovedXid|snapshotConflictHorizon:?) (\d+)", line)
            newest = max(newest, int(xid.group(1)) if xid else 0)
        if "rmgr: Btree" not in line or "desc: DELETE " not in line or not re.search(rf"/{node}[ ;,]", line):
            continue
        xid = re.search(r"(?:latestRemovedXid|snapshotConflictHorizon:?) (\d+)", line)
        gone = re.search(r"ndeleted:? (\d+)", line)
        if not xid or not gone:
            bad.append(line)
            continue
        seen += 1
        n += int(gone.group(1))
        newest = max(newest, int(xid.group(1))) if heap else int(xid.group(1))
        if newest < x0 + n:
            bad.append(f"{newest}<{x0 + n}")
    return f"bad: {bad}" if bad else "yes" if seen else "no removal"


def _removal(cluster, b, t, am):
    """-> the row after UPDATES transactions updated it, and what the removal of its index entries logged"""
    node = _one(b, f"SELECT pg_relation_filenode('{t}_pkey')")
    heap = _one(b, f"SELECT pg_relation_filenode('{t}')") if am == "heap" else None
    lsn0 = str(_one(b, "SELECT pg_current_wal_insert_lsn()::text"))
    x0 = int(_one(b, "SELECT pg_current_xact_id()::text"))
    b.execute(MANY.format(t))
    row = _look(b, t, 7)
    lsn1 = str(_one(b, "SELECT pg_current_wal_insert_lsn()::text"))
    b.execute("SELECT pg_switch_wal()")
    return row, _horizon(cluster, node, lsn0, lsn1, x0, heap)


def _arms(cluster, dsn, am):
    r, t = {}, "d" + am[0]
    with psycopg.connect(dsn, autocommit=True) as a, psycopg.connect(dsn, autocommit=True) as b:
        for c in (a, b):
            c.prepare_threshold = None
            for s in VIA:
                c.execute(s)
        _fresh(b, t, am)
        r["plan"] = " ".join(x[0] for x in b.execute(f"EXPLAIN (COSTS OFF) SELECT v FROM {t} WHERE id = 7"))
        # another session's snapshot can delay the removal past the last update: do them again
        for _ in range(20):
            r["row"], r["horizon"] = _removal(cluster, b, t, am)
            if r["horizon"] != "no removal":
                break
            _fresh(b, t, am)
        # another session's snapshot, such as autovacuum's, delays the marks: ask again
        for _ in range(100):
            r["touched"], r["plain"] = _bufs(b, t, 7), _bufs(b, t, 8)
            if r["touched"] <= r["plain"] + 20:
                break
            time.sleep(0.1)
            b.execute("SELECT pg_current_xact_id()")    # a kept answer holds until an xid is used

        _fresh(b, t, am)
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        a.execute(f"SELECT count(*) FROM {t} WHERE id = 1")
        b.execute(MANY.format(t))
        _look(b, t, 7)
        b.execute(f"INSERT INTO {t} VALUES (7, 0) ON CONFLICT (id) DO NOTHING")
        r["old"] = f"{_look(a, t, 7)}, new {_look(b, t, 7)}"
        a.execute("COMMIT")

        b.execute("BEGIN")
        b.execute(f"DELETE FROM {t} WHERE id = 9")
        _look(b, t, 9)
        b.execute("ROLLBACK")
        r["back"] = _look(b, t, 9)

        a.execute("BEGIN")
        a.execute(f"INSERT INTO {t} VALUES (500, 5)")
        before = _look(b, t, 500)
        a.execute("COMMIT")
        r["new"] = f"before {before}, after {_look(b, t, 500)}"

        # one session reads the group's marks, then more of its rows are deleted
        _fresh(b, t, am)
        b.execute(f"DELETE FROM {t} WHERE id <= 40")
        b.execute(f"SELECT count(v) FROM {t} WHERE id <= 100")
        b.execute(f"DELETE FROM {t} WHERE id BETWEEN 41 AND 90")
        for _ in range(100):
            b.execute(f"SELECT count(v) FROM {t} WHERE id <= 100")
            r["later"] = (_range_bufs(b, t, 1, 100), _range_bufs(b, t, 91, 100))
            if r["later"][0] <= r["later"][1] + 20:
                break
            time.sleep(0.1)
            b.execute("SELECT pg_current_xact_id()")

        # a lookup in a temporary table, whose horizon passes the other sessions' running
        # transactions. With the system indexes off, its catalog scans read their rows too
        _fresh(b, t, am)
        a.execute("BEGIN")
        a.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(101, 200) g")
        a.execute(f"DELETE FROM {t} WHERE id <= 10")
        with psycopg.connect(dsn, autocommit=True, options="-c ignore_system_indexes=on") as c:
            for s in VIA:
                c.execute(s)
            c.execute(f"CREATE TEMP TABLE tt (id int PRIMARY KEY, v int) USING {am}")
            c.execute("INSERT INTO tt SELECT g, 0 FROM generate_series(1, 30) g")
            c.execute("DELETE FROM tt WHERE id = 2")
            found = _one(c, "SELECT count(v) FROM tt WHERE id = 2")
        a.execute("COMMIT")
        r["temp"] = f"temporary table {found}, {_one(b, f'SELECT count(*) FROM {t}')} rows"

        # one transaction updates a row many times (#2647): its old versions are not dead
        # to others, so no entry is marked, but it knows its own delete marks
        _fresh(b, t, am)
        with b.transaction(force_rollback=True):
            b.execute(f"DECLARE c CURSOR FOR SELECT id || '=' || v FROM {t} WHERE id = 7")
            b.execute(f"DO $$ BEGIN FOR i IN 1..300 LOOP UPDATE {t} SET v = v + 1 WHERE id = 7; END LOOP; END $$")
            r["own old"] = ",".join(x[0] for x in b.execute("FETCH ALL FROM c"))
            r["own"] = (_look(b, t, 7), _bufs(b, t, 7), _bufs(b, t, 8))
            b.execute("SAVEPOINT s")
            for _ in range(2):
                b.execute(f"UPDATE {t} SET v = v + 1 WHERE id IN (7, 8)")
            _look(b, t, 7)
            b.execute("ROLLBACK TO s")
            r["own undone"] = f"{_look(b, t, 7)},{_look(b, t, 8)}"

        # versions that were rolled back (#2658). They have no row group, like a row that a
        # running transaction has not written yet. A session tells them apart once every
        # transaction that ran at its first look has ended, so it looks more than once
        # the table is large enough for the live row to share a posting list with undone
        # versions. The index can never mark that list, so the session has to remember them
        u = f"ud{t}"
        _fresh(b, u, am)
        b.execute(f"INSERT INTO {u} SELECT g, 0 FROM generate_series(101, 2000) g")
        with b.transaction(force_rollback=True):
            b.execute(f"DO $$ BEGIN FOR i IN 1..400 LOOP UPDATE {u} SET v = v + 1 WHERE id = 7; END LOOP; END $$")
        for _ in range(100):
            r["undone"] = (_look(b, u, 7), _bufs(b, u, 7), _bufs(b, u, 8))
            if r["undone"][1] <= r["undone"][2] + 20:
                break
            time.sleep(0.05)
            b.execute("SELECT pg_current_xact_id()")

        # a table of more row groups than a session keeps hints for. b first learns that the
        # writer of higher numbers has ended. Then it looks for a deleted row that an older
        # snapshot of a still sees
        g = f"bg{t}"
        b.execute(f"CREATE TABLE {g} (id int, v int) USING {am}")
        b.execute(f"DO $$ BEGIN FOR i IN 1..66000 LOOP INSERT INTO {g} VALUES (i, 0); "
                  "IF i % 500 = 0 THEN COMMIT; END IF; END LOOP; END $$")
        b.execute(f"CREATE INDEX ON {g} (id)")
        with b.transaction(force_rollback=True):
            b.execute(f"INSERT INTO {g} SELECT CASE WHEN g < 401 THEN 9 ELSE 99600 + g END, 0 "
                      "FROM generate_series(1, 405) g")
        for _ in range(3):
            _one(b, f"SELECT count(v) FROM {g} WHERE id > 100000")
            _one(b, f"SELECT count(v) FROM {g} WHERE id = 9")
            b.execute("SELECT pg_current_xact_id()")
        r["many groups cost"] = (_bufs(b, g, 9), _bufs(b, g, 10))
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        _one(a, "SELECT count(*) FROM pg_class")
        b.execute(f"DELETE FROM {g} WHERE id = 7")
        r["many groups"] = (f"new {_one(b, f'SELECT count(v) FROM {g} WHERE id = 7')}, "
                            f"old {_one(a, f'SELECT count(v) FROM {g} WHERE id = 7')}")
        a.execute("COMMIT")
        b.execute(f"DROP TABLE {g}")
        r["retired"] = _retired_group(a, b, am)
        r["reuse"] = _reused_storage_id(dsn, am)

        # a transaction that has inserted a row runs on while another session looks for it
        # again and again, and transactions come and go. The row is in no row group yet
        a.execute("BEGIN")
        a.execute(f"INSERT INTO {t} VALUES (600, 6)")
        during = 0
        for _ in range(10):
            during += _one(b, f"SELECT count(v) FROM {t} WHERE id = 600")
            b.execute("SELECT pg_current_xact_id()")
        a.execute("COMMIT")
        r["running"] = f"during {during}, after {_look(b, t, 600)}"

        # a writer reserves many row numbers, and gives back at the end of its statement those
        # it did not use, so the next transaction's row has a number that was once reserved.
        # b looks while the first statement still runs: a lock of b's holds it there
        find = f"SELECT count(v) FROM {t} WHERE id = "
        b.execute("SELECT pg_advisory_lock(2658)")
        held = threading.Thread(target=a.execute, args=(
            f"INSERT INTO {t} SELECT g, 7 FROM generate_series(700, 701) g "
            "WHERE g = 700 OR pg_advisory_lock_shared(2658) IS NOT NULL",))
        held.start()
        state = "not held"
        for _ in range(100):
            if _one(b, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted") == 1:
                state = "held"
                break
            time.sleep(0.1)
        first = _one(b, find + "700")
        b.execute("SELECT pg_advisory_unlock(2658)")
        held.join()
        a.execute("SELECT pg_advisory_unlock_shared(2658)")
        a.execute("BEGIN")
        a.execute(f"INSERT INTO {t} VALUES (702, 8)")
        second = _one(b, find + "702")
        a.execute("COMMIT")
        r["reused"] = f"{state}, first {first}, second {second}, after {_look(b, t, 700)} {_look(b, t, 702)}"

        # b sees the numbers of 1000 rolled-back rows in a table it has just created. TRUNCATE
        # past half then starts the numbers again, and a's row gets one of them
        b.execute("BEGIN")
        b.execute(f"CREATE TABLE rn{t} (id int PRIMARY KEY, v int) USING {am}")
        b.execute("SAVEPOINT s")
        b.execute(f"INSERT INTO rn{t} SELECT g, 0 FROM generate_series(1, 1000) g")
        b.execute("ROLLBACK TO s")
        b.execute("RELEASE s")
        _one(b, f"SELECT count(v) FROM rn{t} WHERE id BETWEEN 990 AND 1000")
        _past_half(b, am, f"rn{t}")
        b.execute(f"TRUNCATE rn{t}")
        b.execute(f"INSERT INTO rn{t} VALUES (1, 1)")
        b.execute("COMMIT")
        a.execute("BEGIN")
        a.execute(f"INSERT INTO rn{t} VALUES (2, 2)")
        during = _one(b, f"SELECT count(v) FROM rn{t} WHERE id = 2")
        a.execute("COMMIT")
        r["numbers again"] = f"during {during}, after {_look(b, f'rn{t}', 2)}"

        # sessions a and c take turns, so a transaction is always running, and the horizon
        # never reaches the newest one
        with psycopg.connect(dsn, autocommit=True) as c:
            turn = [a, c]
            a.execute("BEGIN")
            a.execute("SELECT pg_current_xact_id()")
            for _ in range(12):
                with b.transaction(force_rollback=True):
                    b.execute(f"DO $$ BEGIN FOR i IN 1..25 LOOP UPDATE {t} SET v = v + 1 WHERE id = 8; END LOOP; END $$")
                turn[1].execute("BEGIN")
                turn[1].execute("SELECT pg_current_xact_id()")
                _look(b, t, 8)
                turn[0].execute("COMMIT")
                turn.reverse()
            r["busy"] = (_look(b, t, 8), _bufs(b, t, 8))
            turn[0].execute("COMMIT")

        # TRUNCATE empties a table that this transaction created in place, and past half of
        # the row numbers columnar starts them again: the old rows' marks must not answer
        # for the new
        with b.transaction(force_rollback=True):
            b.execute(f"CREATE TABLE tr{t} (id int PRIMARY KEY, v int) USING {am}")
            b.execute(f"INSERT INTO tr{t} SELECT g, 0 FROM generate_series(1, 20) g")
            b.execute(f"DELETE FROM tr{t} WHERE id <= 5")
            _past_half(b, am, f"tr{t}")
            b.execute(f"TRUNCATE tr{t}")
            b.execute(f"INSERT INTO tr{t} SELECT g, 1 FROM generate_series(1, 20) g")
            r["trunc"] = f"found {_one(b, f'SELECT count(v) FROM tr{t} WHERE id BETWEEN 1 AND 8')}, "
            try:
                with b.transaction():
                    b.execute(f"INSERT INTO tr{t} VALUES (3, 9)")
                r["trunc"] += "duplicate accepted"
            except psycopg.Error as exc:
                r["trunc"] += str(exc.sqlstate)

        # the keys are spread over 20 row groups, more than a session keeps the marks of
        for i in range(20):
            b.execute(f"INSERT INTO {t} SELECT g, 1 FROM generate_series({1001 + i}, 3000, 20) g")
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        a.execute(f"SELECT count(*) FROM {t} WHERE id = 1")
        b.execute(f"DELETE FROM {t} WHERE id BETWEEN 1001 AND 2500")
        seen = f"SELECT count(v) FROM {t} WHERE id BETWEEN 1001 AND 3000"
        b.execute(seen)
        plan = _one(b, f"EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, SUMMARY OFF, FORMAT JSON) {seen}")[0]["Plan"]
        r["scan"] = (_one(b, seen), _one(a, seen), plan["Shared Hit Blocks"] + plan["Shared Read Blocks"])
        a.execute("COMMIT")
    return r


def _serializable(dsn, am):
    """-> what a SERIALIZABLE lookup of a row deleted since an older snapshot finds. Core's
    conflict checks assert that a snapshot is the transaction's own."""
    t = "d" + am[0]
    try:
        with (psycopg.connect(dsn, autocommit=True) as a, psycopg.connect(dsn, autocommit=True) as b,
              psycopg.connect(dsn, autocommit=True) as c):
            _fresh(b, t, am)
            b.execute(f"DELETE FROM {t} WHERE id = 1")
            a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            a.execute(f"SELECT count(*) FROM {t} WHERE id = 5")
            b.execute(f"DELETE FROM {t} WHERE id = 2")
            for s in VIA + ("BEGIN ISOLATION LEVEL SERIALIZABLE",):
                c.execute(s)
            return f"found {_one(c, f'SELECT count(v) FROM {t} WHERE id = 2')}"
    except psycopg.Error as e:
        for _ in range(60):
            try:
                psycopg.connect(dsn).close()
                break
            except psycopg.Error:
                time.sleep(0.5)
        return query_error(str(e).splitlines()[0])


def _retired_group(a, b, am):
    """-> how many of 100 rows a finds by key, after b deleted 50 of them and retired their
    row group. a meets the rolled-back rows once, and reads the row groups at the next look.
    Its snapshot is older than the rewrite, so the retired group must be in the list."""
    undone = "SELECT count(v) FROM rg WHERE id BETWEEN 1001 AND 1100"
    found = "SELECT count(*) FROM generate_series(101, 200) g WHERE (SELECT v FROM rg WHERE id = g) = g"
    b.execute(f"CREATE TABLE rg (id int, v int) USING {am}")
    b.execute("CREATE INDEX ON rg (id)")
    for lo in (1, 101, 201):
        b.execute(f"INSERT INTO rg SELECT g, g FROM generate_series({lo}, {lo + 99}) g")
    with b.transaction(force_rollback=True):
        b.execute("INSERT INTO rg SELECT g, g FROM generate_series(1001, 1100) g")
    _one(a, undone)
    b.execute("SELECT pg_current_xact_id()")
    a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    _one(a, "SELECT v FROM rg WHERE id = 1")
    b.execute("DELETE FROM rg WHERE id BETWEEN 101 AND 150")
    if am == "pgcolumnar":
        b.execute("SELECT pgcolumnar.compact_rewrite('rg', 0.0)")
    _one(a, undone)
    old = _one(a, found)
    a.execute("COMMIT")
    got = f"old {old}, new {_one(a, found)}"
    b.execute("DROP TABLE rg")
    return got


def _reused_storage_id(dsn, am):
    """-> (the ids are the same, what the session finds in the second table). DROP EXTENSION
    and CREATE EXTENSION start the storage ids again. What the session knows of the first
    table's rolled-back rows must not answer for the second, which another session fills."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE DATABASE die_reuse_py")
    ids = []
    with psycopg.connect(dsn, dbname="die_reuse_py", autocommit=True) as conn:
        for t in ("a", "b"):
            conn.execute("DROP TABLE IF EXISTS a")
            conn.execute("DROP EXTENSION IF EXISTS pgcolumnar CASCADE")
            conn.execute("CREATE EXTENSION pgcolumnar")
            for sql in VIA:
                conn.execute(sql)
            conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
            if am == "pgcolumnar":
                ids.append(_one(conn, f"SELECT pgcolumnar.get_storage_id('{t}')"))
            if t == "a":
                conn.execute("INSERT INTO a SELECT g, g FROM generate_series(1, 10) g")
                with conn.transaction(force_rollback=True):
                    conn.execute("INSERT INTO a SELECT g, g FROM generate_series(11, 5000) g")
                for _ in range(2):
                    _one(conn, "SELECT count(v) FROM a WHERE id > 10")
                    conn.execute("SELECT pg_current_xact_id()")
        with psycopg.connect(dsn, dbname="die_reuse_py", autocommit=True) as other:
            other.execute("INSERT INTO b SELECT g, g FROM generate_series(1, 3000) g")
        got = f"missed {_one(conn, 'SELECT count(*) FROM generate_series(50, 3000, 50) g WHERE (SELECT v FROM b WHERE id = g) IS NULL')}"
        try:
            conn.execute("INSERT INTO b VALUES (50, 0)")
            got += " duplicate accepted"
        except psycopg.Error as exc:
            got += f" ERROR: {exc.sqlstate}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP DATABASE die_reuse_py")
    return "same" if ids and ids[0] == ids[1] else "other", got


def _reused(cluster, am):
    """-> whether the storage id came back, the rows found before their commit, and the
    rows that a new session finds after it. The delete marks that a session keeps belong to one table. DROP and
    CREATE EXTENSION start the storage ids again, so a new table gets the id of the dropped
    one (#2668). If the old table's marks call the uncommitted rows dead, their index
    entries are lost for good."""
    db = f"die_reuse_{am}"
    col = am == "pgcolumnar"
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        c.execute(f"CREATE DATABASE {db}")
    dsn = cluster.dsn(dbname=db)
    found = ("SELECT count(l.v) FROM generate_series(1, 20) g, "
             "LATERAL (SELECT v FROM t WHERE id = g OFFSET 0) l")
    try:
        with psycopg.connect(dsn, autocommit=True) as a, psycopg.connect(dsn, autocommit=True) as b:
            ids = []

            def table():
                a.execute(f"CREATE TABLE t (id int PRIMARY KEY, v int) USING {am}")
                ids.append(_one(a, "SELECT pgcolumnar.get_storage_id('t')") if col else 0)

            if col:
                a.execute("CREATE EXTENSION pgcolumnar")
            for s in VIA:
                a.execute(s)
            table()
            a.execute("INSERT INTO t SELECT g, 0 FROM generate_series(1, 2000) g")
            a.execute("DELETE FROM t WHERE id <= 1000")
            b.execute("CREATE TABLE bump (x int)")
            for i in (1, 2):
                a.execute(f"SELECT v FROM t WHERE id = {i}")
            if col:
                a.execute("DROP EXTENSION pgcolumnar CASCADE")
                a.execute("CREATE EXTENSION pgcolumnar")
            else:
                a.execute("DROP TABLE t")
            table()
            # a session of its own: b has the dropped extension's objects cached
            with psycopg.connect(dsn, autocommit=True) as w:
                w.execute("BEGIN")
                w.execute("INSERT INTO t SELECT g, g FROM generate_series(1, 2000) g")
                early = _one(a, found)
                w.execute("COMMIT")
        with psycopg.connect(dsn, autocommit=True) as n:
            for s in VIA:
                n.execute(s)
            return f"{'same id' if ids[0] == ids[1] else 'other id'}, early={early}, found {_one(n, found)}"
    finally:
        with psycopg.connect(cluster.dsn(), autocommit=True) as c:
            c.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


@pytest.fixture(scope="module")
def die(pgc_cluster):
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
        c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        c.execute(f"CREATE DATABASE {DB}")
    dsn = pgc_cluster.dsn(dbname=DB)
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {am: _arms(pgc_cluster, dsn, am) for am in ("pgcolumnar", "heap")}
        for am in ("heap", "pgcolumnar"):    # last, because a crash ends every session
            r[am]["serializable"] = _serializable(dsn, am)
        r["reused"] = {am: _reused(pgc_cluster, am) for am in ("heap", "pgcolumnar")}
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
            c.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _cheap(r):
    ok = r["touched"] <= r["plain"] + 20
    return f"{r['row']}, " + ("yes" if ok else f"no ({r['touched']} buffers, another key {r['plain']})")


def test_the_lookup_uses_the_index(die, expect):
    expect.num(die["pgcolumnar"]["plan"].count("Index Scan using dp_pkey"), 1,
               "premise: the lookup goes through the index")


def test_lookup_stays_cheap(die, expect):
    expect.text(_cheap(die["pgcolumnar"]), "7=800, yes",
                "after 800 transactions updated one row, a lookup of its key reads about as many buffers as a lookup of another key")


def test_removal_logs_a_horizon(die, expect):
    expect.text(die["pgcolumnar"]["horizon"], "yes",
                "the removal of the marked entries logs a standby conflict horizon as new as the newest version it removes")


def test_old_snapshot_keeps_its_version(die, expect):
    expect.text(die["pgcolumnar"]["old"], "7=0, new 7=800",
                "a snapshot older than the updates still finds its version through the index")


def test_rolled_back_delete(die, expect):
    expect.text(die["pgcolumnar"]["back"], "9=0",
                "a row is found through the index after a DELETE that looked for it rolled back")


def test_row_looked_for_before_its_commit(die, expect):
    expect.text(die["pgcolumnar"]["new"], "before no row, after 500=5",
                "a row that another session looked for before it was committed is found after the commit")


def _later(r):
    every, live = r["later"]
    return "yes" if every <= live + 20 else f"no ({every} buffers, the live rows alone {live})"


def test_rows_deleted_after_the_marks_were_read(die, expect):
    expect.text(_later(die["pgcolumnar"]), "yes",
                "a session that has read a row group's delete marks also marks the entries of rows deleted later")


def test_scan_over_rows_an_older_snapshot_sees(die, expect):
    new, old, bufs = die["pgcolumnar"]["scan"]
    expect.text(f"{new} and {old} rows, " + ("yes" if bufs < 12000 else f"no ({bufs} buffers)"), "500 and 2000 rows, yes",
                "a scan over 1500 deleted rows in 20 row groups that an older snapshot still sees reads fewer than 12000 buffers")


def test_heap_lookup_stays_cheap(die, expect):
    expect.text(_cheap(die["heap"]), "7=800, yes",
                "heap control: after 800 transactions updated one row, a lookup of its key reads about as many buffers as a lookup of another key")


def test_heap_removal_logs_a_horizon(die, expect):
    expect.text(die["heap"]["horizon"], "yes",
                "heap control: the removal of the marked entries logs a standby conflict horizon as new as the newest version it removes")


def test_heap_old_snapshot_keeps_its_version(die, expect):
    expect.text(die["heap"]["old"], "7=0, new 7=800",
                "heap control: a snapshot older than the updates still finds its version through the index")


def test_heap_rolled_back_delete(die, expect):
    expect.text(die["heap"]["back"], "9=0",
                "heap control: a row is found through the index after a DELETE that looked for it rolled back")


def test_heap_row_looked_for_before_its_commit(die, expect):
    expect.text(die["heap"]["new"], "before no row, after 500=5",
                "heap control: a row that another session looked for before it was committed is found after the commit")


def test_heap_rows_deleted_later(die, expect):
    expect.text(_later(die["heap"]), "yes",
                "heap control: a session that has read a row group's delete marks also marks the entries of rows deleted later")


def test_serializable_lookup(die, expect):
    expect.text(die["pgcolumnar"]["serializable"], "found 0",
                "a SERIALIZABLE lookup of a row that was deleted after an older snapshot finds nothing")


def test_temp_table_lookup(die, expect):
    expect.text(die["pgcolumnar"]["temp"], "temporary table 0, 190 rows",
                "a lookup in a temporary table leaves another session's uncommitted rows alone")


def test_heap_serializable_lookup(die, expect):
    expect.text(die["heap"]["serializable"], "found 0",
                "heap control: a SERIALIZABLE lookup of a row that was deleted after an older snapshot finds nothing")


def test_heap_temp_table_lookup(die, expect):
    expect.text(die["heap"]["temp"], "temporary table 0, 190 rows",
                "heap control: a lookup in a temporary table leaves another session's uncommitted rows alone")

def _own(r):
    seen, touched, plain = r["own"]
    return f"{seen}, " + ("yes" if touched <= plain + 20 else f"no ({touched} buffers, another key {plain})")


def test_own_updates_lookup(die, expect):
    expect.text(_own(die["pgcolumnar"]), "7=300, yes",
                "after one transaction updated a row 300 times, its own lookup of the key reads about as many buffers as a lookup of another key")


def test_cursor_older_than_own_updates(die, expect):
    expect.text(die["pgcolumnar"]["own old"], "7=0",
                "a cursor opened before a transaction updated the row still finds the first version through the index")


def test_own_updates_rolled_back(die, expect):
    expect.text(die["pgcolumnar"]["own undone"], "7=300,8=0",
                "after ROLLBACK TO SAVEPOINT a transaction finds the versions its undone updates replaced through the index")


def test_new_rows_after_truncate_in_place(die, expect):
    expect.text(die["pgcolumnar"]["trunc"], "found 8, 23505",
                "after a TRUNCATE in the transaction that created a table, its new rows are found through the index and a duplicate key is refused")


def test_heap_own_updates_lookup(die, expect):
    expect.text(_own(die["heap"]), "7=300, yes",
                "heap control: after one transaction updated a row 300 times, its own lookup of the key reads about as many buffers as a lookup of another key")


def test_heap_cursor_older_than_own_updates(die, expect):
    expect.text(die["heap"]["own old"], "7=0",
                "heap control: a cursor opened before a transaction updated the row still finds the first version through the index")


def test_heap_own_updates_rolled_back(die, expect):
    expect.text(die["heap"]["own undone"], "7=300,8=0",
                "heap control: after ROLLBACK TO SAVEPOINT a transaction finds the versions its undone updates replaced through the index")

def test_heap_new_rows_after_truncate_in_place(die, expect):
    expect.text(die["heap"]["trunc"], "found 8, 23505",
                "heap control: after a TRUNCATE in the transaction that created a table, its new rows are found through the index and a duplicate key is refused")


def test_a_storage_id_that_came_back(die, expect):
    expect.text(die["reused"]["pgcolumnar"], "same id, early=0, found 20",
                "rows that a session looked for before their commit are found after it, in a table that has a dropped table's storage id")


def test_heap_a_table_made_again(die, expect):
    expect.text(die["reused"]["heap"], "same id, early=0, found 20",
                "heap control: rows that a session looked for before their commit are found after it, in a table that has a dropped table's storage id")


def test_dead_index_entries_no_crash(die, expect):
    expect.num(die["crashes"], 0, "no backend was terminated by a signal")


def _undone(r):
    row, bufs, plain = r["undone"]
    return f"{row}, " + ("yes" if bufs <= plain + 20 else f"no ({bufs} buffers, another key {plain})")


def test_lookup_after_a_rollback(die, expect):
    expect.text(_undone(die["pgcolumnar"]), "7=0, yes",
                "after a transaction that updated a row 400 times rolled back, a lookup of its key reads about as many buffers as a lookup of another key")


def test_row_of_a_running_transaction(die, expect):
    expect.text(die["pgcolumnar"]["running"], "during 0, after 600=6",
                "a row that another session kept looking for while its transaction ran is found after the commit")


def test_heap_lookup_after_a_rollback(die, expect):
    expect.text(_undone(die["heap"]), "7=0, yes",
                "heap control: after a transaction that updated a row 400 times rolled back, a lookup of its key reads about as many buffers as a lookup of another key")


def test_heap_row_of_a_running_transaction(die, expect):
    expect.text(die["heap"]["running"], "during 0, after 600=6",
                "heap control: a row that another session kept looking for while its transaction ran is found after the commit")


def test_row_with_a_given_back_number(die, expect):
    expect.text(die["pgcolumnar"]["reused"], "held, first 0, second 0, after 700=7 702=8",
                "a row whose number an earlier transaction reserved and gave back is found after another session looked for it before the commit")


def test_marks_on_a_busy_table(die, expect):
    row, bufs = die["pgcolumnar"]["busy"]
    expect.text(f"{row}, " + ("yes" if bufs < 800 else f"no ({bufs} buffers)"), "8=0, yes",
                "while there is always a transaction running, the entries of rolled-back versions are still marked")


def test_heap_row_with_a_given_back_number(die, expect):
    expect.text(die["heap"]["reused"], "held, first 0, second 0, after 700=7 702=8",
                "heap control: a row whose number an earlier transaction reserved and gave back is found after another session looked for it before the commit")


def test_heap_marks_on_a_busy_table(die, expect):
    row, bufs = die["heap"]["busy"]
    expect.text(f"{row}, " + ("yes" if bufs < 800 else f"no ({bufs} buffers)"), "8=0, yes",
                "heap control: while there is always a transaction running, the entries of rolled-back versions are still marked")


def test_row_numbers_that_start_again(die, expect):
    expect.text(die["pgcolumnar"]["numbers again"], "during 0, after 2=2",
                "after a TRUNCATE in the transaction that created a table, a row of a running transaction is still found after its commit")


def test_heap_row_numbers_that_start_again(die, expect):
    expect.text(die["heap"]["numbers again"], "during 0, after 2=2",
                "heap control: after a TRUNCATE in the transaction that created a table, a row of a running transaction is still found after its commit")


def test_old_snapshot_and_many_row_groups(die, expect):
    expect.text(die["pgcolumnar"]["many groups"], "new 0, old 1",
                "a deleted row that an older snapshot sees is found through the index of a table of 66000 row groups, after another session looked for it")


def test_heap_old_snapshot_and_many_row_groups(die, expect):
    expect.text(die["heap"]["many groups"], "new 0, old 1",
                "heap control: a deleted row that an older snapshot sees is found through the index of a table of 66000 row groups, after another session looked for it")


def test_cost_with_many_row_groups(die, expect):
    bufs, plain = die["pgcolumnar"]["many groups cost"]
    expect.text("yes" if bufs <= plain + 20 else f"no ({bufs} buffers, another key {plain})", "yes",
                "in a table of 66000 row groups, a lookup of a key with 400 rolled-back rows reads about as many buffers as a lookup of another key")


def test_reused_storage_id(die, expect):
    expect.text(die["pgcolumnar"]["reuse"][1], "missed 0 ERROR: 23505",
                "after DROP and CREATE EXTENSION a session finds the rows of a new table through the index, and a duplicate key is refused")


def test_heap_cost_with_many_row_groups(die, expect):
    bufs, plain = die["heap"]["many groups cost"]
    expect.text("yes" if bufs <= plain + 20 else f"no ({bufs} buffers, another key {plain})", "yes",
                "heap control: in a table of 66000 row groups, a lookup of a key with 400 rolled-back rows reads about as many buffers as a lookup of another key")


def test_heap_reused_storage_id(die, expect):
    expect.text(die["heap"]["reuse"][1], "missed 0 ERROR: 23505",
                "heap control: after DROP and CREATE EXTENSION a session finds the rows of a new table through the index, and a duplicate key is refused")


def test_the_storage_id_is_reused(die, expect):
    expect.text(die["pgcolumnar"]["reuse"][0], "same",
                "premise: after DROP and CREATE EXTENSION a new table has the storage id of a dropped one")


def test_rows_of_a_retired_group(die, expect):
    expect.text(die["pgcolumnar"]["retired"], "old 100, new 50",
                "after another session retired a row group, an older snapshot finds its rows through the index, in a session that knows of rolled-back rows")


def test_heap_rows_of_a_retired_group(die, expect):
    expect.text(die["heap"]["retired"], "old 100, new 50",
                "heap control: after another session retired a row group, an older snapshot finds its rows through the index, in a session that knows of rolled-back rows")
