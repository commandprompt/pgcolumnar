"""The unique check's dirty fetch reports the xids of the row it fetched, not of the table
(#2390). The pytest twin of `test/dirty_fetch_xid.sh`, every check by the shell's name.

_bt_check_unique fetches each existing row with an equal key under its own SnapshotDirty
and waits on the xmin or xmax the fetch leaves there. pgcolumnar_index_fetch_tuple left
whatever HeapTupleSatisfiesDirty had set on the LAST catalog tuple it judged: the highest
row_group row of the storage, or a delete_vector version of the covering group, whoever
wrote it. So an open writer of any row group made an UPDATE of an unrelated key wait on
its transaction id, where heap doesn't wait. The leak also went the other way: with the
per-key insert lock off, a same-key insert behind a later committed row group did not
wait, failed with 23505, and after the other transaction rolled back the key existed
nowhere.

Each scenario runs on heap as the control and on pgcolumnar with the same SQL. b runs its
statements and stays open. a's statement then runs on a thread, while the main thread reads
a's ungranted lock from pg_locks: "none" means a finished while b was still open. Then b
ends, and the check reads a's outcome and the row it touched. An advisory lock reads as
advisory:<class>. a gives up after 30 s (statement_timeout, 57014), so main cannot hang
the module. Fixture: 3000 rows in row groups of 1000; keys 7 and 8 share group 1, 2500 is
in group 3. ON A PRIVATE DATABASE.
"""
import re
import threading
import time

import psycopg
import pytest

DB = "pgc_dirty_fetch_xid"
ROW7 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 7"
K5 = "SELECT count(*) FROM {t} WHERE id = 5000"
U7 = "UPDATE {t} SET v = 2 WHERE id = 7"
I7 = "INSERT INTO {t} VALUES (7, 9)"
D7 = "DELETE FROM {t} WHERE id = 7"
K8 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 8"
# b's open transaction that moves the live rows of row group 1: compact_rewrite on
# pgcolumnar, which deletes the group's row_group row and writes its live rows to a new
# group, in b's transaction; on heap, the control, an UPDATE of the same rows
MOVE = "SELECT dfx_move('{t}')"
DFX_MOVE = """
CREATE OR REPLACE FUNCTION dfx_move(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
        EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t);
        RETURN 1;
    END IF;
    RETURN pgcolumnar.compact_rewrite(t, 0.0);
END $$"""
RR = "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM {t}"
SER = "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM {t} WHERE id = 7"
NOLOCK = "SET pgcolumnar.enable_unique_insert_lock = off"
KNOW = "INSERT INTO {t} VALUES (5001, 9)"
RESET = "RESET pgcolumnar.enable_unique_insert_lock"
LOCKS = """SELECT string_agg(CASE WHEN locktype = 'advisory' THEN 'advisory:' || objsubid
                               ELSE locktype END, ',')
             FROM pg_locks WHERE pid = %s AND NOT granted"""

# (name, heap expects, pgcolumnar expects, b's SQL, b's end, a's SQL, options)
# options: pre (a, before b), post (a, after b ends), row, c (commits between), index
ARMS = [
    # the wait #2390 reports: a different key, nothing shared
    ("an UPDATE of key 7 does not wait for an open UPDATE of a key in another row group",
     "none|ok|1:2", "none|ok|1:2", "UPDATE {t} SET v = 1 WHERE id = 2500", "ROLLBACK", U7, {}),
    ("an UPDATE of key 7 does not wait for an open INSERT of a new key",
     "none|ok|1:2", "none|ok|1:2", "INSERT INTO {t} VALUES (5000, 1)", "ROLLBACK", U7, {}),
    ("an UPDATE of key 7 does not wait for an open transaction that inserted, updated and deleted in other row groups",
     "none|ok|1:2", "none|ok|1:2",
     "INSERT INTO {t} VALUES (5000, 1); UPDATE {t} SET v = 1 WHERE id = 2500; DELETE FROM {t} WHERE id = 2600",
     "COMMIT", U7, {}),
    ("an INSERT of a duplicate of committed key 7 fails with 23505 at once, without waiting for an open INSERT of another key",
     "none|23505|1:0", "none|23505|1:0", "INSERT INTO {t} VALUES (5000, 1)", "ROLLBACK", I7, {}),
    ("ON CONFLICT DO NOTHING on committed key 7 does not wait for an open INSERT of another key",
     "none|ok|1:0", "none|ok|1:0", "INSERT INTO {t} VALUES (5000, 1)", "ROLLBACK",
     "INSERT INTO {t} VALUES (7, 9) ON CONFLICT DO NOTHING", {}),
    ("REPEATABLE READ: an UPDATE of key 7 does not wait for an open UPDATE in another row group",
     "none|ok|1:2", "none|ok|1:2", "UPDATE {t} SET v = 1 WHERE id = 2500", "ROLLBACK", U7,
     {"pre": RR, "post": "COMMIT"}),
    ("SERIALIZABLE: an UPDATE of key 7 does not wait for an open UPDATE in another row group",
     "none|ok|1:2", "none|ok|1:2", "UPDATE {t} SET v = 1 WHERE id = 2500", "ROLLBACK", U7,
     {"pre": SER, "post": "COMMIT"}),
    ("an UPDATE of key 7 does not wait for an open transaction whose released savepoint inserted a key",
     "none|ok|1:2", "none|ok|1:2", "SAVEPOINT s; INSERT INTO {t} VALUES (5000, 1); RELEASE s", "ROLLBACK", U7, {}),
    ("an UPDATE of key 7 does not wait for an open transaction whose rolled-back savepoint updated another row group",
     "none|ok|1:2", "none|ok|1:2", "SAVEPOINT s; UPDATE {t} SET v = 1 WHERE id = 2500; ROLLBACK TO s",
     "ROLLBACK", U7, {}),
    ("an UPDATE of key 7 does not wait for an INSERT that already rolled back",
     "none|ok|1:2", "none|ok|1:2", "INSERT INTO {t} VALUES (5000, 1); ROLLBACK; BEGIN", "ROLLBACK", U7, {}),
    # key 7's delete committed before b ran; b's version of the group's delete_vector row
    # carries key 7's mark too, and that mark is not b's
    ("an INSERT of key 7, deleted and committed, does not wait for an open DELETE of key 8 in the same row group",
     "none|ok|1:9", "none|ok|1:9", "DELETE FROM {t} WHERE id = 8", "ROLLBACK", I7,
     {"pre": "DELETE FROM {t} WHERE id = 7"}),
    ("control: an UPDATE of key 7 on a table with a plain index does not wait for an open UPDATE in another row group",
     "none|ok|1:2", "none|ok|1:2", "UPDATE {t} SET v = 1 WHERE id = 2500", "ROLLBACK", U7, {"index": "plain"}),
    ("control: an UPDATE of key 7 does not wait for an open DELETE in another row group",
     "none|ok|1:2", "none|ok|1:2", "DELETE FROM {t} WHERE id = 2500", "ROLLBACK", U7, {}),
    # the same row group: pinned, the documented delete granularity (class 101)
    ("pinned: an UPDATE of key 7 waits for an open UPDATE of key 8 in the same row group on the delete-vector lock, not on b's transaction",
     "none|ok|1:2", "advisory:101|ok|1:2", "UPDATE {t} SET v = 1 WHERE id = 8; SAVEPOINT f", "ROLLBACK", U7, {}),
    ("pinned: an UPDATE of key 7 waits for an open DELETE of key 8 in the same row group on the delete-vector lock, not on b's transaction",
     "none|ok|1:2", "advisory:101|ok|1:2", "DELETE FROM {t} WHERE id = 8; SAVEPOINT f", "ROLLBACK", U7, {}),
    # the same key: a must still wait for b, then end as heap does
    ("an INSERT of key 7 waits for an open DELETE of key 7 and succeeds when it commits",
     "transactionid|ok|1:9", "transactionid|ok|1:9", "DELETE FROM {t} WHERE id = 7", "COMMIT", I7, {}),
    ("an INSERT of key 7 waits for an open DELETE of key 7 and fails with 23505 when it rolls back",
     "transactionid|23505|1:0", "transactionid|23505|1:0", "DELETE FROM {t} WHERE id = 7", "ROLLBACK", I7, {}),
    ("an INSERT of key 7 waits for an open DELETE and re-INSERT of key 7 and fails with 23505 when it commits",
     "transactionid|23505|1:5", "advisory:103|23505|1:5",
     "DELETE FROM {t} WHERE id = 7; INSERT INTO {t} VALUES (7, 5)", "COMMIT", I7, {}),
    ("an INSERT of key 7 waits for an open DELETE of key 7 in a savepoint and succeeds when it commits",
     "transactionid|ok|1:9", "transactionid|ok|1:9", "SAVEPOINT s; DELETE FROM {t} WHERE id = 7", "COMMIT", I7, {}),
    ("an INSERT of key 7 waits for an open DELETE of key 7 in a savepoint and fails with 23505 when it rolls back",
     "transactionid|23505|1:0", "transactionid|23505|1:0", "SAVEPOINT s; DELETE FROM {t} WHERE id = 7",
     "ROLLBACK", I7, {}),
    ("an INSERT of key 7 fails with 23505 at once when b's DELETE of key 7 was rolled back to a savepoint",
     "none|23505|1:0", "none|23505|1:0", "SAVEPOINT s; DELETE FROM {t} WHERE id = 7; ROLLBACK TO s",
     "COMMIT", I7, {}),
    ("an INSERT of key 7 fails with 23505 at once when a DELETE of key 7 already rolled back",
     "none|23505|1:0", "none|23505|1:0", "DELETE FROM {t} WHERE id = 7; ROLLBACK; BEGIN", "COMMIT", I7, {}),
    ("an INSERT of key 5000 does not wait for an INSERT of it that already rolled back",
     "none|ok|1", "none|ok|1", "INSERT INTO {t} VALUES (5000, 1); ROLLBACK; BEGIN", "COMMIT",
     "INSERT INTO {t} VALUES (5000, 9)", {"pre": NOLOCK, "post": RESET, "row": K5}),
    ("ON CONFLICT DO NOTHING on key 7 waits for an open DELETE of key 7 and inserts when it commits",
     "transactionid|ok|1:9", "transactionid|ok|1:9", "DELETE FROM {t} WHERE id = 7", "COMMIT",
     "INSERT INTO {t} VALUES (7, 9) ON CONFLICT DO NOTHING", {}),
    ("ON CONFLICT DO NOTHING on key 7 waits for an open DELETE of key 7 and does nothing when it rolls back",
     "transactionid|ok|1:0", "transactionid|ok|1:0", "DELETE FROM {t} WHERE id = 7", "ROLLBACK",
     "INSERT INTO {t} VALUES (7, 9) ON CONFLICT DO NOTHING", {}),
    # same-row UPDATEs serialize on the row identity (class 104); at READ COMMITTED heap
    # re-applies the second update and pgcolumnar fails it with 40001 (docs/limitations.md)
    ("an UPDATE of key 7 waits for an open UPDATE of key 7 and updates the new version when it commits",
     "transactionid|ok|1:2", "transactionid|ok|1:2", "UPDATE {t} SET v = 1 WHERE id = 7", "COMMIT", U7, {}),
    ("an UPDATE of key 7 waits for an open UPDATE of key 7 and succeeds when it rolls back",
     "transactionid|ok|1:2", "transactionid|ok|1:2", "UPDATE {t} SET v = 1 WHERE id = 7", "ROLLBACK", U7, {}),
    ("REPEATABLE READ: an UPDATE of key 7 waits for an open UPDATE of key 7 and fails with 40001 when it commits",
     "transactionid|40001|1:1", "transactionid|40001|1:1", "UPDATE {t} SET v = 1 WHERE id = 7", "COMMIT", U7,
     {"pre": RR, "post": "COMMIT"}),
    ("SERIALIZABLE: an UPDATE of key 7 waits for an open UPDATE of key 7 and fails with 40001 when it commits",
     "transactionid|40001|1:1", "transactionid|40001|1:1", "UPDATE {t} SET v = 1 WHERE id = 7", "COMMIT", U7,
     {"pre": SER, "post": "COMMIT"}),
    # the dirty fetch alone guards a same-key insert: the per-key insert lock is off in a,
    # and c commits a row after b's, so b's row group is not the last one the scan reads
    ("unique insert lock off: an INSERT of key 5000 waits for an open INSERT of it and succeeds when it rolls back",
     "transactionid|ok|1", "transactionid|ok|1", "INSERT INTO {t} VALUES (5000, 1)", "ROLLBACK",
     "INSERT INTO {t} VALUES (5000, 9)", {"pre": NOLOCK, "post": RESET, "row": K5}),
    ("unique insert lock off: an INSERT of key 5000 waits for an open INSERT of it, behind a later committed row group, and succeeds when it rolls back",
     "transactionid|ok|1", "transactionid|ok|1", "INSERT INTO {t} VALUES (5000, 1)", "ROLLBACK",
     "INSERT INTO {t} VALUES (5000, 9)",
     {"pre": NOLOCK, "post": RESET, "row": K5, "c": "INSERT INTO {t} VALUES (5001, 1)"}),
    ("unique insert lock off: an INSERT of key 5000 waits for an open INSERT of it, behind a later committed row group, and fails with 23505 when it commits",
     "transactionid|23505|1", "transactionid|23505|1", "INSERT INTO {t} VALUES (5000, 1)", "COMMIT",
     "INSERT INTO {t} VALUES (5000, 9)",
     {"pre": NOLOCK, "post": RESET, "row": K5, "c": "INSERT INTO {t} VALUES (5001, 1)"}),
    # the group's in-progress deleter, the one case it is the row's (#2391 review, A1): b
    # runs compact_rewrite on row group 1 and stays open, which moves its live rows
    ("an INSERT of live key 8 waits for an open transaction that moves its row, and fails with 23505 when it commits",
     "transactionid|23505|1:0", "transactionid|23505|1:0", MOVE, "COMMIT", "INSERT INTO {t} VALUES (8, 9)",
     {"pre": D7, "row": K8}),
    ("an INSERT of live key 8 waits for an open transaction that moves its row, and fails with 23505 when it rolls back",
     "transactionid|23505|1:0", "transactionid|23505|1:0", MOVE, "ROLLBACK", "INSERT INTO {t} VALUES (8, 9)",
     {"pre": D7, "row": K8}),
    # the same waits with the row's group found through the row group hint (#2634): a has
    # read the list before. To know b's open row group, a first gives up its wait for
    # another key of b's (KNOW).
    ("row group hint: an INSERT of live key 8 waits for an open transaction that moves its row, and fails with 23505 when it rolls back",
     "transactionid|23505|1:0", "transactionid|23505|1:0", MOVE, "ROLLBACK", "INSERT INTO {t} VALUES (8, 9)",
     {"pre": D7 + "; SELECT count(*) FROM {t}", "row": K8}),
    ("row group hint: an INSERT of key 5000 waits for an open INSERT of it whose row group it already knows, and succeeds when it rolls back",
     "transactionid|ok|1", "transactionid|ok|1", "INSERT INTO {t} VALUES (5000, 1), (5001, 1)", "ROLLBACK",
     "INSERT INTO {t} VALUES (5000, 9)",
     {"pre": NOLOCK, "post": RESET, "row": K5, "mid": KNOW}),
    ("row group hint: an INSERT of key 5000 waits for an open INSERT of it whose row group it already knows, and fails with 23505 when it commits",
     "transactionid|23505|1", "transactionid|23505|1", "INSERT INTO {t} VALUES (5000, 1), (5001, 1)", "COMMIT",
     "INSERT INTO {t} VALUES (5000, 9)",
     {"pre": NOLOCK, "post": RESET, "row": K5, "mid": KNOW}),
]


def _one(dsn, sql):
    with psycopg.connect(dsn, autocommit=True) as conn:
        cur = conn.execute(sql)
        row = cur.fetchone() if cur.description else None
        return "" if row is None or row[0] is None else str(row[0])


def _fresh(dsn, t, am, index=None):
    """3000 rows; index "plain" swaps the primary key for a plain index."""
    key = "" if index == "plain" else "PRIMARY KEY"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {t}")
        conn.execute(f"CREATE TABLE {t} (id int {key}, v int) USING {am}")
        if am == "pgcolumnar":
            conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
        if index == "plain":
            conn.execute(f"CREATE INDEX ON {t} (id)")


def _err(exc):
    return exc.sqlstate or type(exc).__name__


def _scenario(dsn, t, am, bsql, bend, asql, opt):
    """-> "<a's wait while b is open>|<a's outcome>|<row after both>" """
    _fresh(dsn, t, am, opt.get("index"))
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    th = threading.Thread(target=lambda: None)
    try:
        a.execute("SET statement_timeout = '30s'")
        if opt.get("pre"):
            a.execute(opt["pre"].format(t=t))
        bfail = ""
        try:
            b.execute("BEGIN")
            b.execute(bsql.format(t=t))
        except psycopg.Error as exc:
            bfail = f",b failed: {_err(exc)}"
        if opt.get("c"):
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(opt["c"].format(t=t))
        if opt.get("mid"):
            a.execute("SET lock_timeout = '100ms'")
            try:
                a.execute(opt["mid"].format(t=t))
            except psycopg.errors.LockNotAvailable:
                pass
            a.execute("RESET lock_timeout")
        got = {}

        def run_a():
            try:
                a.execute(asql.format(t=t))
                got["a"] = "ok"
            except psycopg.Error as exc:
                got["a"] = _err(exc)

        apid = a.info.backend_pid
        th = threading.Thread(target=run_a, daemon=True)
        th.start()
        wait = "timeout"
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if not th.is_alive():
                wait = "none"
                break
            held = watch.execute(LOCKS, (apid,)).fetchone()[0]
            if held:
                wait = held
                break
            time.sleep(0.05)
        try:
            b.execute(f"{bend}")
        except psycopg.Error as exc:
            bfail = bfail or f",b failed: {_err(exc)}"
        th.join(60)
        if th.is_alive():
            # statement_timeout did not end a's statement: a backend that loops in
            # _bt_check_unique with the index page locked (a mutant does) ignores
            # cancels too. Touch neither a's connection, whose lock its thread holds,
            # nor the table, whose index page that backend holds: abandon both, as the
            # shell abandons its session.
            watch.execute("SELECT pg_cancel_backend(%s)", (apid,))
            return f"{wait},a never finished|no outcome{bfail}|not read"
        out = got.get("a", "no outcome")
        if opt.get("post"):
            try:
                a.execute(opt["post"])
            except psycopg.Error as exc:
                out = out if out != "ok" else _err(exc)
        row = _one(dsn, opt.get("row", ROW7).format(t=t))
        return f"{wait}|{out}{bfail}|{row}"
    finally:
        for conn in ((a, b, watch) if not th.is_alive() else (b, watch)):
            conn.close()


def _vanish(dsn, t, bsql, asql, pre=None, csql=None, post=None, stays=False):
    """As _scenario, and b rolls back while a is about to read b's marks from TOAST (#2753).

    No snapshot keeps that TOAST then, and b's version of the marks can outlive it. So a
    reader that saw b as open can find chunks missing, and that is no damage. To get there
    every time, c's VACUUM FULL of the TOAST table queues behind b, and a's read of it
    queues behind c: a has looked at b, and reads b's marks only after they are gone. a's
    wait has to be "relation", or the check tests nothing. With stays, c does nothing, a
    reads b's marks while b is open, and b commits."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING pgcolumnar")
        conn.execute(f"CREATE TABLE {t}o (x int)")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 24000) g")
        conn.execute(f"ANALYZE {t}")
    toast = _one(dsn, "SELECT reltoastrelid::regclass FROM pg_class WHERE oid = 'pgcolumnar.delete_vector'::regclass")
    got = {}

    def run(who, conn, sql):
        try:
            conn.execute(sql)
            got.setdefault(who, "ok")
        except psycopg.Error as exc:
            got[who] = _err(exc)

    def waits(conn, th):
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if not th.is_alive():
                return "none"
            held = watch.execute(LOCKS, (conn.info.backend_pid,)).fetchone()[0]
            if held:
                return held
            time.sleep(0.05)
        return "timeout"

    a, b, c, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    try:
        a.execute("SET statement_timeout = '30s'")
        for sql in pre or ():
            a.execute(sql.format(t=t))
        for sql in csql or ():
            c.execute(sql.format(t=t))
        b.execute("BEGIN")
        for sql in bsql:
            b.execute(sql.format(t=t))
            b.execute("SAVEPOINT f")    # writes the marks to the catalog (#2760)
        vacuum = threading.Thread(target=run, args=("c", c, "SELECT 1" if stays else f"VACUUM FULL {toast}"), daemon=True)
        vacuum.start()
        waits(c, vacuum)
        reader = threading.Thread(target=run, args=("a", a, asql.format(t=t)), daemon=True)
        reader.start()
        wait = waits(a, reader)
        b.execute("COMMIT" if stays else "ROLLBACK")
        vacuum.join(60)
        reader.join(60)
        for sql in post or ():
            if got.get("a") == "ok":
                run("a", a, sql.format(t=t))
        if got.get("c") != "ok":
            got["a"] = f"{got.get('a')},c failed: {got.get('c')}"
        return f"{wait}|{got.get('a')}|{_one(dsn, ROW7.format(t=t))}"
    finally:
        for conn in (a, b, c, watch):
            conn.close()


def _endpoint(dsn, t):
    """The planner looks up the end of an index for a range that reaches past the histogram.
    It reads every version of the marks that a vacuum could not remove yet, so also one that
    a later DELETE replaced (#2759). b's old snapshot keeps that version, and a looks at it.
    Then b ends, and c's queued VACUUM FULL removes its TOAST before a reads it."""
    toast = _one(dsn, "SELECT reltoastrelid::regclass FROM pg_class WHERE oid = 'pgcolumnar.delete_vector'::regclass")
    got = {}

    def run(who, conn, sql):
        try:
            conn.execute(sql)
            got[who] = "ok"
        except psycopg.Error as exc:
            got[who] = _err(exc)

    def waits(conn, th):
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if not th.is_alive():
                return "none"
            held = watch.execute(LOCKS, (conn.info.backend_pid,)).fetchone()[0]
            if held:
                return held
            time.sleep(0.05)
        return "timeout"

    a, b, c, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    try:
        a.execute("SET statement_timeout = '30s'")
        for name in (t, f"{t}b"):
            c.execute(f"CREATE TABLE {name} (id int PRIMARY KEY, v int) USING pgcolumnar")
            c.execute(f"INSERT INTO {name} SELECT g, 0 FROM generate_series(1, 24000) g")
        c.execute(f"ANALYZE {t}")
        c.execute(f"DELETE FROM {t} WHERE id > 23990 OR (id > 10 AND hashint4(id) % 4 = 0)")
        b.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        b.execute(f"SELECT 1 FROM {t} WHERE id = 1")
        c.execute(f"DELETE FROM {t} WHERE id > 10 AND hashint4(id) % 4 = 1")
        b.execute(f"DELETE FROM {t}b WHERE id > 10 AND hashint4(id) % 2 = 0")
        b.execute("SAVEPOINT f")    # writes the marks to the catalog (#2760)
        vacuum = threading.Thread(target=run, args=("c", c, f"VACUUM FULL {toast}"), daemon=True)
        vacuum.start()
        waits(c, vacuum)
        reader = threading.Thread(target=run, daemon=True, args=(
            "a", a, f"SELECT count(*) FROM {t} WHERE id > 23980 AND id < 24100"))
        reader.start()
        wait = waits(a, reader)
        b.execute("COMMIT")
        vacuum.join(60)
        reader.join(60)
        return f"{wait}|{got.get('a')}|{got.get('c')}"
    finally:
        for conn in (a, b, c, watch):
            conn.close()


def _moves(dsn):
    """compact_rewrite in an open transaction: groups rewritten | did key 8 move"""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM prw WHERE id = 7")
        before = conn.execute("SELECT ctid::text FROM prw WHERE id = 8").fetchone()[0]
        conn.execute("BEGIN")
        n = conn.execute("SELECT dfx_move('prw')").fetchone()[0]
        after = conn.execute("SELECT ctid::text FROM prw WHERE id = 8").fetchone()[0]
        conn.execute("ROLLBACK")
    return f"{n}|{'true' if before != after else 'false'}"


def _damage(dsn):
    """Two row groups cover the same rows: what a unique check says, twice in one session."""
    _fresh(dsn, "dmg", "pgcolumnar")
    _one(dsn, "INSERT INTO pgcolumnar.row_group SELECT (jsonb_populate_record(g, '{\"group_number\": 900}')).* "
              "FROM pgcolumnar.row_group g WHERE storage_id = pgcolumnar.get_storage_id('dmg') AND group_number = 1")
    out = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        for _ in range(2):
            try:
                conn.execute("INSERT INTO dmg VALUES (7, 1)")
                out.append("no error")
            except psycopg.Error as exc:
                m = re.search(r"is covered by row groups (.*) under a dirty snapshot", str(exc))
                out.append(m.group(1) if m else _err(exc))
    return "|".join(out)


@pytest.fixture(scope="module")
def dfx(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _one(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        _fresh(dsn, "pre", "pgcolumnar")
        r["groups"] = _one(dsn, "SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number) "
                                "FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre')")
        # a row's item pointer encodes its row number as block * 291 + offset - 1
        r["where"] = _one(dsn, """
            SELECT string_agg(id || '@' || (SELECT group_number FROM pgcolumnar.row_group g
                                             WHERE g.storage_id = pgcolumnar.get_storage_id('pre')
                                               AND ((p.ctid::text::point)[0] * 291 + (p.ctid::text::point)[1] - 1)::bigint
                                                   BETWEEN g.first_row_number AND g.first_row_number + g.row_count - 1),
                              ',' ORDER BY id) FROM pre p WHERE id IN (7, 8, 2500)""")
        _one(dsn, DFX_MOVE)
        _fresh(dsn, "prw", "pgcolumnar")
        r["moves"] = _moves(dsn)
        for i, (name, _eh, _ec, bsql, bend, asql, opt) in enumerate(ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _scenario(dsn, f"s{i}_{am[0]}", am, bsql, bend, asql, opt)
        r["damage"] = _damage(dsn)
        r["gone dup"] = _vanish(dsn, "v0", ["DELETE FROM {t} WHERE id = 7 OR (id > 10 AND hashint4(id) % 2 = 0)"], I7)
        r["gone ins"] = _vanish(dsn, "v1", ["DELETE FROM {t} WHERE id > 10 AND hashint4(id) % 2 = 0"], I7, csql=[D7])
        for key, above in (("toast", 10), ("toast compressed", 6000)):
            r[key] = _vanish(dsn, f"w{above}",
                             [f"DELETE FROM {{t}} WHERE id = 23999 OR (id > {above} AND hashint4(id) % 2 = 0)"],
                             "INSERT INTO {t} VALUES (23999, 9)", stays=True)
        r["gone kind"] = _vanish(dsn, "v2", ["UPDATE {t} SET v = 1, id = CASE WHEN id > 10 AND hashint4(id) % 2 = 0 "
                                             "THEN -id ELSE id END"],
                                 "SELECT v FROM {t} WHERE id = 7 FOR KEY SHARE")
        r["gone endpoint"] = _endpoint(dsn, "vend")
        r["gone ssi"] = _vanish(
            dsn, "v3", [f"DELETE FROM {{t}} WHERE id > 10 AND hashint4(id) % 4 = {i}" for i in range(3)],
            "SELECT 1 FROM {t} WHERE id = 7",
            pre=["BEGIN ISOLATION LEVEL SERIALIZABLE", "SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off",
                 "SET LOCAL pgcolumnar.enable_custom_scan = off", "SELECT count(*) FROM pg_am"],
            csql=["BEGIN ISOLATION LEVEL SERIALIZABLE", "SELECT count(*) FROM {t}o", D7, "COMMIT"],
            post=["INSERT INTO {t}o VALUES (1)", "COMMIT"])
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            try:
                conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            except psycopg.Error as exc:
                # only an abandoned, spinning session (see _scenario) keeps it
                print(f"-- {DB} left behind: {str(exc).splitlines()[0]}")


def test_premise_three_row_groups(dfx, expect):
    expect.text(dfx["groups"], "3:1000,1000,1000", "premise: the fixture holds 3000 rows in three row groups of 1000")


def test_premise_keys_by_row_group(dfx, expect):
    expect.text(dfx["where"], "7@1,8@1,2500@3",
                "premise: keys 7 and 8 are in the first row group and 2500 in the third, by row number")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_dirty_fetch_heap_control(dfx, expect, arm):
    name, eh = arm[0], arm[1]
    expect.text(dfx[(name, "heap")], eh, f"heap control: {name}")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_dirty_fetch_pgcolumnar(dfx, expect, arm):
    name, ec = arm[0], arm[2]
    expect.text(dfx[(name, "pgcolumnar")], ec, name)


def test_dirty_fetch_premise_rewrite_moves(dfx, expect):
    expect.text(dfx["moves"], "1|true",
                "premise: compact_rewrite in an open transaction rewrites row group 1 once key 7 is deleted, "
                "and moves key 8 to a new row")


def test_dirty_fetch_reports_two_groups_for_one_row(dfx, expect):
    expect.text(dfx["damage"], "1 and 900|1 and 900",
                "a unique check of a row that two row groups cover reports the damage, after a read of the list and again")


def test_dirty_fetch_marks_gone_with_their_writer(dfx, expect):
    expect.text(dfx["gone dup"], "relation|23505|1:0",
                "an INSERT of key 7 that reads the marks of an open DELETE of it fails with 23505 when that "
                "rolls back and their TOAST is gone (#2753)")
    expect.text(dfx["gone ins"], "relation|ok|1:9",
                "an INSERT of key 7, deleted and committed before, that reads the marks of an open DELETE "
                "succeeds when that rolls back and their TOAST is gone (#2753)")


def test_dirty_fetch_reads_open_marks_from_toast(dfx, expect):
    """The same read of TOAST, when the writer stays open: key 23999 is in the last of two chunks."""
    expect.text(dfx["toast"], "transactionid|ok|1:0",
                "an INSERT of key 23999 reads the marks of an open DELETE of it from TOAST, waits for it and "
                "succeeds when it commits (#2753)")
    expect.text(dfx["toast compressed"], "transactionid|ok|1:0", "the same when the marks are compressed in TOAST (#2753)")


def test_dirty_fetch_kind_gone_with_its_writer(dfx, expect):
    """b updates every row, and gives half of them a new key. So the bitmap of the marks is all
    ones and stays out of TOAST, and only the mask of the changed keys is there."""
    expect.text(dfx["gone kind"], "relation|ok|1:0",
                "a FOR KEY SHARE of key 7 that reads how an open UPDATE marked it succeeds when that rolls "
                "back and the TOAST of it is gone (#2753)")


def test_serializable_fetch_marks_gone_with_their_writer(dfx, expect):
    """b leaves three versions, and c's committed one before them names the writer of key 7.
    A read that returns v asks for the marks twice, and the second time hides a fault here."""
    expect.text(dfx["gone ssi"], "relation|40001|0:-1",
                "SERIALIZABLE: a read by key of a row that another transaction deleted fails with 40001 when "
                "a later writer of the row group rolls back and the TOAST of its three versions is gone (#2753)")


def test_planner_endpoint_marks_replaced_and_vacuumed(dfx, expect):
    """The look at the end of an index skips a replaced version whose TOAST is gone (#2759)."""
    expect.text(dfx["gone endpoint"], "relation|ok|ok",
                "a SELECT whose planning looks up the end of the index succeeds when the marks of a replaced "
                "version lose their TOAST before it reads them (#2759)")


def test_dirty_fetch_no_backend_crashed(dfx, expect):
    expect.num(dfx["crashes"], 0, "no backend was terminated by a signal")
