"""A bulk DELETE or UPDATE over many columnar partitions must not fill the shared lock
table with row-identity locks (#2371): the pytest twin of `test/row_lock_table.sh`,
with the same check names.

Each flush took one row-identity bucket (advisory class 104) per flushed row and held
it to commit, up to pgcolumnar.row_lock_buckets (1024) per storage, so a statement over
P partitions held up to 1024 x P of them: with default settings 14 partitions ran the
server out of shared memory, and a heap table with the same rows held none. A
transaction now takes at most row_lock_buckets buckets in all, and past that one
storage lock (class 112) in each storage it writes, which a concurrent UPDATE of that
storage with a unique index waits on as it would have waited on the row's bucket.

A PRIVATE CLUSTER at max_locks_per_transaction = 24, so ten partitions of 3000 rows
fill its lock table (3265 locks on PG 19, 6241 on PG 18). Not lower: a PK UPDATE over
ten partitions also takes 128 unique-key buckets per partition, the documented insert
multiplier, which PG 19's table cannot hold at 10. The table's capacity is measured
(advisory locks one idle session can take), not assumed.

The second half covers a second UPDATE of a row that a transaction past the bound
wrote, on a table with a primary key. Since #2425 it first waits for that transaction,
as heap does, and at READ COMMITTED then updates the new version, never a 23505 for a
duplicate the user never wrote; before, it waited on the storage lock (112) or the
row's bucket (104) and failed with 40001. I7 and I8 still read the storage lock. Each
arm reads, from pg_locks, the class of the lock the second session waited on. The
fixture runs once, in the shell's order; each test asserts one reading.
"""
import pathlib
import shutil
import tempfile
import threading
import time

import psycopg
import pytest

PARTS = 10
ROWS = 3000
TOTAL = PARTS * ROWS
HELD = ("SELECT count(*) FILTER (WHERE objsubid = 104) || '|' || count(*) FILTER (WHERE objsubid = 112) "
        "FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'")
PAST = f"UPDATE pk SET v = v + 1 WHERE id < {3 * ROWS}"
CAP_SQL = ("DO $$ DECLARE i int := 0; BEGIN LOOP i := i + 1; PERFORM pg_advisory_xact_lock(i); END LOOP; "
           "EXCEPTION WHEN out_of_memory THEN RAISE NOTICE 'cap %', i - 1; END $$")
WAITED = ("SELECT coalesce(string_agg(CASE WHEN l.locktype = 'advisory' THEN l.objsubid::text "
          "ELSE l.locktype END, ','), '') FROM pg_locks l WHERE l.pid = %s AND NOT l.granted")


def _run(dsn, stmts):
    """Run stmts in one session; -> the last row's first value as text, or ERROR:SQLSTATE."""
    last = None
    with psycopg.connect(dsn, autocommit=True) as c:
        try:
            for s in stmts:
                cur = c.execute(s)
                if cur.description:
                    last = cur.fetchone()[0]
        except psycopg.Error as e:
            return f"ERROR:{e.sqlstate}"
    return str(last)


def _bg(conn, stmts, out):
    """Run stmts on conn in a thread; out[0] becomes 'ok' or the first error's SQLSTATE."""
    def work():
        try:
            for s in stmts:
                conn.execute(s)
            out.append("ok")
        except psycopg.Error as e:
            out.append(e.sqlstate)
    t = threading.Thread(target=work)
    t.start()
    return t


def _first_error(conn, stmts):
    try:
        for s in stmts:
            conn.execute(s)
        return "ok"
    except psycopg.Error as e:
        return e.sqlstate


def _waited(admin, pid):
    got = ""
    for _ in range(200):
        got = admin.execute(WAITED, (pid,)).fetchone()[0]
        if got:
            break
        time.sleep(0.1)
    return f"waited:{got or 'nothing'}"


def _contest(a, b, admin, a_stmts, b_stmts, b_after=(), finish="COMMIT"):
    """a runs a_stmts and stays open; b runs b_stmts in the background; once b waits, a
    runs finish. -> "waited:<class>|<a's outcome>|<b's outcome>". a and b are the same
    two sessions for every arm, as in the shell, so a backend's state carries across
    transactions the way it does there."""
    ra = _first_error(a, a_stmts)
    out = []
    t = _bg(b, b_stmts, out)
    w = _waited(admin, b.info.backend_pid)
    try:
        a.execute(finish)
    except psycopg.Error as e:
        if ra == "ok":
            ra = e.sqlstate
    t.join(120)
    rb = out[0] if out else "hung"
    for s in b_after:
        try:
            b.execute(s)
        except psycopg.Error:
            pass
    return f"{w}|{ra}|{rb}"


def _parked(admin, pid):
    """parked once pid waits on advisory lock 424242."""
    for _ in range(200):
        if admin.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted "
                         "AND locktype = 'advisory' AND objid = 424242", (pid,)).fetchone()[0] == 1:
            return "parked"
        time.sleep(0.1)
    return "not parked"


def _held(admin, pid):
    """held once pid is in pgcolumnar.row_lock_hold_ms's pause."""
    for _ in range(200):
        row = admin.execute("SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s AND state = 'active'",
                            (pid,)).fetchone()
        if row and row[0] == "Extension":
            return "held"
        time.sleep(0.1)
    return "not held"


def _join(t, out):
    t.join(120)
    return out[0] if out else "hung"


def _arm_i6(a, b, admin, dsn):
    """I6: the probe's own storage lock covers a row between the probe and the flush.
    a, past the bound, has probed and updated 27006 and is parked in rlt_wait() on
    27007, on an advisory lock a third session holds, before its statement flushes."""
    admin.execute("CREATE FUNCTION rlt_wait() RETURNS int LANGUAGE plpgsql VOLATILE AS $$ "
                  "BEGIN PERFORM pg_advisory_lock(424242); RETURN -1; END$$")
    with psycopg.connect(dsn, autocommit=True) as holder:
        holder.execute("SELECT pg_advisory_lock(424242)")
        aout, bout = [], []
        ta = _bg(a, ["BEGIN", PAST, "UPDATE pk SET v = CASE WHEN id = 27007 THEN rlt_wait() ELSE -1 END "
                     "WHERE id IN (27006, 27007)"], aout)
        p = _parked(admin, a.info.backend_pid)
        tb = _bg(b, ["UPDATE pk SET v = -2 WHERE id = 27006"], bout)
        w = _waited(admin, b.info.backend_pid)
        holder.execute("SELECT pg_advisory_unlock(424242)")
        ra = _join(ta, aout)
        try:
            a.execute("COMMIT")
        except psycopg.Error as e:
            ra = ra if ra != "ok" else e.sqlstate
        rb = _join(tb, bout)
    v = admin.execute("SELECT v FROM pk WHERE id = 27006").fetchone()[0]
    return f"{p}|{w}|{ra}|{rb}|{v}"


def _arm_i7(a, b, admin):
    """I7: the order of the probe's first two steps. row_lock_hold_ms pauses b's probe
    of 27008 between them; a, past the bound, updates the row in the pause."""
    a.execute("BEGIN")
    a.execute("SET LOCAL deadlock_timeout = '10min'")
    a.execute(PAST)
    bout, aout = [], []
    tb = _bg(b, ["SET pgcolumnar.row_lock_hold_ms = 5000", "UPDATE pk SET v = -2 WHERE id = 27008"], bout)
    h = _held(admin, b.info.backend_pid)
    ta = _bg(a, ["UPDATE pk SET v = -1 WHERE id = 27008"], aout)
    wa = _waited(admin, a.info.backend_pid)
    wb = _waited(admin, b.info.backend_pid)
    ra = _join(ta, aout)
    try:
        a.execute("COMMIT")
    except psycopg.Error as e:
        ra = ra if ra != "ok" else e.sqlstate
    rb = _join(tb, bout)
    _first_error(b, ["RESET pgcolumnar.row_lock_hold_ms"])
    v = admin.execute("SELECT v FROM pk WHERE id = 27008").fetchone()[0]
    return f"{h}|a:{wa}|b:{wb}|{ra}|{rb}|{v}"


def _arm_i8(a, b, admin):
    """I8: the price of the storage lock, pinned. b updates 27008 and stays open; a,
    past the bound, updates 27007 in the same partition, taking its storage lock. a
    does not wait for b: the unique check's dirty fetch reports only 27007's own
    writers (#2390); before, a waited and b's next UPDATE closed a deadlock (#2376).
    b's UPDATE of 27012, a row a never touched, waits on a's storage lock until a
    commits."""
    b.execute("BEGIN")
    b.execute("UPDATE pk SET v = -3 WHERE id = 27008")
    aout, bout = [], []
    ta = _bg(a, ["BEGIN", "SET LOCAL deadlock_timeout = '10min'", PAST,
                 "UPDATE pk SET v = -4 WHERE id = 27007"], aout)
    wa = _waited(admin, a.info.backend_pid)
    ra = _join(ta, aout)
    tb = _bg(b, ["UPDATE pk SET v = -5 WHERE id = 27012"], bout)
    wb = _waited(admin, b.info.backend_pid)
    try:
        a.execute("COMMIT")
    except psycopg.Error as e:
        ra = ra if ra != "ok" else e.sqlstate
    rb = _join(tb, bout)
    b.execute("ROLLBACK")
    v = admin.execute("SELECT string_agg(id || ':' || CASE WHEN v < 0 THEN v::text ELSE 'unchanged' END, ',' "
                      "ORDER BY id) FROM pk WHERE id IN (27007, 27008, 27012)").fetchone()[0]
    return f"a:{wa}|b:{wb}|{ra}|{rb}|{v}"


@pytest.fixture(scope="module")
def rlt(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-rlt-"))
    work.chmod(0o777)
    (work / "data").mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "rlt", work / "data", pick_port(19))
    r = {}
    try:
        cluster.initdb()
        with open(cluster.datadir / "postgresql.conf", "a") as fh:
            fh.write("max_locks_per_transaction=24\nmax_prepared_transactions=8\n")
        cluster.start()
        dsn = cluster.dsn()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for t, cols, am in (("p", "id int, v int", "USING pgcolumnar"),
                                ("pk", "id int PRIMARY KEY, v int", "USING pgcolumnar"),
                                ("h", "id int, v int", ""),
                                ("hpk", "id int PRIMARY KEY, v int", "")):
                c.execute(f"CREATE TABLE {t} ({cols}) PARTITION BY RANGE (id)")
                for i in range(PARTS):
                    c.execute(f"CREATE TABLE {t}_{i} PARTITION OF {t} FOR VALUES FROM ({i * ROWS}) "
                              f"TO ({(i + 1) * ROWS}) {am}")
                c.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(0, {TOTAL - 1}) g")

            r["settings"] = c.execute("SELECT current_setting('max_locks_per_transaction') || '|' || "
                                      "current_setting('pgcolumnar.row_lock_buckets')").fetchone()[0]
            notes = []
            c.add_notice_handler(lambda d: notes.append(d.message_primary or ""))
            c.execute(CAP_SQL)
            caps = [int(n.split()[1]) for n in notes if n.startswith("cap ")]
            cap = caps[0] if caps else None
            one = _run(dsn, ["BEGIN", f"DELETE FROM p WHERE id < {ROWS}", HELD, "ROLLBACK"]).split("|")[0]
            if cap is None or not one.isdigit():
                r["room"] = f"unmeasured: cap=[{cap}] one=[{one}]"
            elif int(one) * PARTS <= cap:
                r["room"] = f"fits: {one} x {PARTS} <= {cap}"
            elif cap <= 1536:
                r["room"] = f"no room: cap {cap}"
            else:
                r["room"] = "exceeds, with room"

            r["heap delete"] = _run(dsn, ["BEGIN", "WITH d AS (DELETE FROM h RETURNING 1) SELECT count(*) FROM d",
                                          "ROLLBACK"])
            r["heap pk update"] = _run(dsn, ["BEGIN", "WITH u AS (UPDATE hpk SET v = v + 1 RETURNING 1) "
                                             "SELECT count(*) FROM u", "ROLLBACK"])
            r["delete"] = _run(dsn, ["BEGIN", "WITH d AS (DELETE FROM p RETURNING 1) SELECT count(*) FROM d",
                                     "ROLLBACK"])
            r["update"] = _run(dsn, ["BEGIN", "WITH u AS (UPDATE p SET v = v + 1 RETURNING 1) SELECT count(*) FROM u",
                                     "ROLLBACK"])
            r["pk delete"] = _run(dsn, ["BEGIN", "WITH d AS (DELETE FROM pk RETURNING 1) SELECT count(*) FROM d",
                                        "ROLLBACK"])
            r["pk update"] = _run(dsn, ["BEGIN", "WITH u AS (UPDATE pk SET v = v + 1 RETURNING 1) "
                                        "SELECT count(*) FROM u", "ROLLBACK"])
            r["held delete"] = _run(dsn, ["BEGIN", "DELETE FROM p", HELD, "ROLLBACK"])
            r["held pk update"] = _run(dsn, ["BEGIN", "UPDATE pk SET v = v + 1", HELD, "ROLLBACK"])
            r["next xact"] = _run(dsn, ["BEGIN", "DELETE FROM p", "ROLLBACK", "BEGIN",
                                        f"DELETE FROM p WHERE id < {2 * ROWS}", HELD, "ROLLBACK"])
            _run(dsn, ["UPDATE p SET v = v + 1", "UPDATE pk SET v = v + 1"])
            r["committed"] = c.execute(
                "SELECT (SELECT count(*) || ':' || sum(v - id) FROM p) || '|' || "
                "(SELECT count(*) || ':' || sum(v - id) FROM pk)").fetchone()[0]

            # the rest of the server, while a bulk transaction is open
            a = psycopg.connect(dsn, autocommit=True)
            b = psycopg.connect(dsn, autocommit=True)
            try:
                ra = _first_error(a, ["BEGIN", f"DELETE FROM p WHERE id < {2 * ROWS}"])
                r["open"] = f"yes|yes|{ra}"
                n = (cap or 0) - 1536
                r["room while open"] = _run(dsn, [f"DO $$ BEGIN FOR i IN 1..{n} LOOP PERFORM "
                                                  f"pg_advisory_xact_lock(i); END LOOP; END $$", "SELECT 'ok'"])
                a.execute("ROLLBACK")

                # the storage lock does the bucket's job
                r["i1"] = _contest(a, b, c, ["BEGIN", PAST, "UPDATE pk SET v = -1 WHERE id = 27001"],
                                   ["UPDATE pk SET v = -2 WHERE id = 27001"])
                r["i2"] = _contest(a, b, c, ["BEGIN", PAST, "DELETE FROM pk WHERE id = 27002",
                                             "INSERT INTO pk VALUES (27002, -3)"],
                                   ["UPDATE pk SET v = -4 WHERE id = 27002"])
                r["i3"] = _contest(a, b, c, ["BEGIN", "UPDATE pk SET v = -5 WHERE id = 27003"],
                                   ["BEGIN", PAST, "UPDATE pk SET v = -6 WHERE id = 27003"], b_after=["ROLLBACK"])
                r["i4"] = _contest(a, b, c, ["BEGIN", "SAVEPOINT s", PAST, "UPDATE pk SET v = v + 1 WHERE id >= 27000",
                                             "ROLLBACK TO SAVEPOINT s", "UPDATE pk SET v = -7 WHERE id = 27004"],
                                   ["UPDATE pk SET v = -8 WHERE id = 27004"])
                r["i5"] = _contest(a, b, c, ["BEGIN", PAST, "UPDATE pk SET v = -9 WHERE id = 27005",
                                             "PREPARE TRANSACTION 'rlt_i5'"],
                                   ["UPDATE pk SET v = -10 WHERE id = 27005"], finish="COMMIT PREPARED 'rlt_i5'")

                r["i6"] = _arm_i6(a, b, c, dsn)
                r["i7"] = _arm_i7(a, b, c)
                r["i8"] = _arm_i8(a, b, c)
            finally:
                a.close()
                b.close()
            r["versions"] = c.execute(
                "SELECT (SELECT count(*) - count(DISTINCT id) FROM pk) || '|' || "
                "(SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM pk WHERE id BETWEEN 27001 AND 27005)"
            ).fetchone()[0]
        log = cluster.datadir / "server.log"
        try:
            r["signals"] = str(log.read_text(errors="replace").count("terminated by signal"))
        except OSError as e:
            r["signals"] = f"unreadable: {e}"
        yield r
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_settings(rlt, expect):
    expect.text(rlt["settings"], "24|1024",
                "premise: the cluster runs max_locks_per_transaction 24 and the default row_lock_buckets 1024")


def test_room(rlt, expect):
    expect.text(rlt["room"], "exceeds, with room",
                "premise: ten partitions of one DELETE's row buckets exceed the lock table, which has room for "
                "row_lock_buckets plus 512")


def test_heap_delete(rlt, expect):
    expect.text(rlt["heap delete"], str(TOTAL), "control: a DELETE over ten heap partitions succeeds")


def test_heap_pk_update(rlt, expect):
    expect.text(rlt["heap pk update"], str(TOTAL),
                "control: an UPDATE over ten heap partitions with a primary key succeeds")


def test_columnar_delete(rlt, expect):
    expect.text(rlt["delete"], str(TOTAL), "a DELETE over ten columnar partitions succeeds")


def test_columnar_update(rlt, expect):
    expect.text(rlt["update"], str(TOTAL), "an UPDATE over ten columnar partitions succeeds")


def test_columnar_pk_delete(rlt, expect):
    expect.text(rlt["pk delete"], str(TOTAL), "a DELETE over ten columnar partitions with a primary key succeeds")


def test_columnar_pk_update(rlt, expect):
    expect.text(rlt["pk update"], str(TOTAL), "an UPDATE over ten columnar partitions with a primary key succeeds")


def test_bound_delete(rlt, expect):
    expect.text(rlt["held delete"], "1024|9",
                "the bulk DELETE holds row_lock_buckets row buckets and one storage lock in each of the nine "
                "partitions past them")


def test_bound_pk_update(rlt, expect):
    expect.text(rlt["held pk update"], "1024|9",
                "the bulk UPDATE with a primary key, which takes its buckets row by row, holds the same")


def test_bound_next_transaction(rlt, expect):
    expect.text(rlt["next xact"], "1024|1", "the next transaction in the same session gets the whole bound again")


def test_committed(rlt, expect):
    expect.text(rlt["committed"], f"{TOTAL}:{TOTAL}|{TOTAL}:{TOTAL}",
                "and committed, the bulk UPDATEs changed every row once")


def test_open(rlt, expect):
    expect.text(rlt["open"], "yes|yes|ok", "premise: the DELETE over two columnar partitions is open")


def test_room_while_open(rlt, expect):
    expect.text(rlt["room while open"], "ok",
                "while a DELETE over two columnar partitions is open, another session can still take all but 1536 "
                "of the lock table")


def test_storage_lock_update(rlt, expect):
    expect.text(rlt["i1"], "waited:transactionid|ok|ok",
                "an UPDATE of a row that a transaction past the bound updated waits for that transaction, then "
                "updates the new version")


def test_storage_lock_delete(rlt, expect):
    expect.text(rlt["i2"], "waited:transactionid|ok|ok",
                "an UPDATE of a row that a transaction past the bound deleted and re-inserted waits for that "
                "transaction, then updates nothing and never fails with 23505")


def test_bucket_past_bound(rlt, expect):
    expect.text(rlt["i3"], "waited:transactionid|ok|ok",
                "a transaction past the bound waits for another transaction that updated the row, then updates "
                "the new version")


def test_storage_lock_savepoint(rlt, expect):
    expect.text(rlt["i4"], "waited:transactionid|ok|ok",
                "after a rolled-back savepoint, an UPDATE of a row updated past the bound waits for that "
                "transaction, then updates the new version")


def test_storage_lock_prepared(rlt, expect):
    expect.text(rlt["i5"], "waited:transactionid|ok|ok",
                "an UPDATE of a row a prepared transaction past the bound updated waits until COMMIT PREPARED, "
                "then updates the new version")


def test_storage_lock_mid_statement(rlt, expect):
    expect.text(rlt["i6"], "parked|waited:transactionid|ok|ok|-2",
                "an UPDATE of a row that a transaction past the bound updated, while that statement is still "
                "running, waits for that transaction, then updates the new version")


def test_probe_step_order(rlt, expect):
    expect.text(rlt["i7"], "held|a:waited:104|b:waited:112|ok|40P01|-1",
                "a probe takes the row's bucket before the storage lock: a transaction past the bound that updates "
                "the row between them waits on the bucket, and the probe then deadlocks with it and fails with 40P01")


def test_storage_lock_deadlock_pinned(rlt, expect):
    expect.text(rlt["i8"], "a:waited:nothing|b:waited:112|ok|ok|27007:-4,27008:-1,27012:unchanged",
                "pinned: a transaction past the bound does not wait at the unique index for another open writer of "
                "the partition (#2390), so that writer's next UPDATE there, even of a row it never touched, waits on "
                "its storage lock until it commits, and neither fails")


def test_versions(rlt, expect):
    expect.text(rlt["versions"], "0|27001:-2,27002:-3,27003:-5,27004:-8,27005:-10",
                "each contested row has one version: the second writer's where it followed the first's UPDATE, "
                "the first's where the first deleted the row or the second rolled back")


def test_no_signal(rlt, expect):
    expect.text(rlt["signals"], "0", "no backend was terminated by a signal")
