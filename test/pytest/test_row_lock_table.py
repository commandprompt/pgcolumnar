"""A bulk DELETE or UPDATE over many columnar partitions must not fill the shared lock
table with row-identity locks (#2371): the pytest twin of `test/row_lock_table.sh`,
with the same check names.

Each flush took one row-identity bucket (advisory class 104) per flushed row and held
it to commit, up to pgcolumnar.row_lock_buckets (1024) per storage: with default
settings 14 partitions ran the server out of shared memory. #2371 bounded that, with
one lock per storage past the bound (class 112). Since #2760 a transaction holds
neither: unrelated rows share a bucket, so transactions that held some and then waited
deadlocked. A writer of a table with a unique index takes the row's bucket between its
check of the row and its mark of it, and the mark is what a second writer waits for.

A PRIVATE CLUSTER at max_locks_per_transaction = 24, so one lock a row over ten
partitions of 3000 rows is far more than its lock table holds (3265 locks on PG 19,
6241 on PG 18). The capacity is measured (advisory locks one idle session can take),
not assumed.

The second half covers a second UPDATE of a row that a transaction wrote after it had
updated more than row_lock_buckets rows ("past the bound"). Since #2425 the second
writer waits for that transaction, as heap does, and at READ COMMITTED then updates
the new version, never a 23505. Each arm reads, from pg_locks, what the second session
waited on. I7 reads the bucket in the moment it is held; I8 and I9 update unrelated
rows, and there nobody may wait (#2760). The fixture runs once, in the shell's order;
each test asserts one reading.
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
    """I6: the published mark covers a row between its update and the flush. a, past
    the bound, has updated 27006 and is parked in rlt_wait() on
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
    """I7: the moment between the check and the mark. row_lock_hold_ms pauses b there,
    holding the bucket of 27008 with nothing published, so a waits on the bucket. b then
    marks the row, gives the bucket back and commits, and a goes on to b's version."""
    bout, aout = [], []
    tb = _bg(b, ["SET pgcolumnar.row_lock_hold_ms = 5000", "UPDATE pk SET v = -2 WHERE id = 27008"], bout)
    h = _held(admin, b.info.backend_pid)
    ta = _bg(a, ["UPDATE pk SET v = v - 1 WHERE id = 27008"], aout)
    wa = _waited(admin, a.info.backend_pid)
    ra = _join(ta, aout)
    rb = _join(tb, bout)
    _first_error(b, ["RESET pgcolumnar.row_lock_hold_ms"])
    v = admin.execute("SELECT v FROM pk WHERE id = 27008").fetchone()[0]
    return f"{h}|{wa}|{ra}|{rb}|{v}"


def _take_turns(a, b, steps):
    """Run (session, statement) steps in order, each session in one transaction with a
    5 s lock_timeout, and commit both. -> "<a's outcome>|<b's outcome>"."""
    got = {a: "ok", b: "ok"}
    for c in (a, b):
        c.execute("BEGIN")
        c.execute("SET LOCAL lock_timeout = '5s'")
    for c, stmt in [*steps, (a, "COMMIT"), (b, "COMMIT")]:
        r = _first_error(c, [stmt])
        if got[c] == "ok":
            got[c] = r
    return f"{got[a]}|{got[b]}"


def _arm_i8(a, b, admin):
    """I8: b updates 27008, a goes past the bound and updates 27007, and b updates
    27012, which a never touched. Past the bound a held a lock on the whole storage,
    and b waited on it until a ended (#2376)."""
    r = _take_turns(a, b, [(b, "UPDATE pk SET v = -3 WHERE id = 27008"), (a, PAST),
                           (a, "UPDATE pk SET v = -4 WHERE id = 27007"),
                           (b, "UPDATE pk SET v = -5 WHERE id = 27012")])
    v = admin.execute("SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM pk "
                      "WHERE id IN (27007, 27008, 27012)").fetchone()[0]
    return f"{r}|{v}"


def _arm_i9(a, b, admin):
    """I9: the same inside the bound, in a table of two row groups, one for each
    transaction (two writers of one group still wait for the group's lock). 300 rows of
    each share buckets with the other's for certain, of 1024 for the rows and of 128 for
    the keys; held to commit, they made b wait at once, and a's second UPDATE could then
    wait for b: a deadlock between unrelated rows."""
    admin.execute("CREATE TABLE two (id int PRIMARY KEY, v int) USING pgcolumnar")
    admin.execute("INSERT INTO two SELECT g, 0 FROM generate_series(1, 1000) g")
    admin.execute("INSERT INTO two SELECT g, 0 FROM generate_series(1001, 2000) g")
    r = _take_turns(a, b, [(a, "UPDATE two SET v = -6 WHERE id BETWEEN 1 AND 300"),
                           (b, "UPDATE two SET v = -7 WHERE id BETWEEN 1001 AND 1300"),
                           (a, "UPDATE two SET v = -6 WHERE id BETWEEN 301 AND 600"),
                           (b, "UPDATE two SET v = -7 WHERE id BETWEEN 1301 AND 1600")])
    v = admin.execute("SELECT count(*) FILTER (WHERE v = -6) || ':' || count(*) FILTER (WHERE v = -7) "
                      "FROM two").fetchone()[0]
    return f"{r}|{v}"


def _arm_i10(a, b, admin):
    """I10: a pauses while it holds 27009's bucket, and b, which has checked the row too,
    waits on it. a then marks the row, gives the bucket back and stays open; b gets the
    bucket, finds a's mark and waits for a. Had b kept the bucket in that wait, a could
    not have updated another row that shares it: a deadlock."""
    a.execute("BEGIN")
    a.execute("SET LOCAL pgcolumnar.row_lock_hold_ms = 3000")
    aout, bout = [], []
    ta = _bg(a, ["UPDATE pk SET v = -8 WHERE id = 27009"], aout)
    h = _held(admin, a.info.backend_pid)
    tb = _bg(b, ["UPDATE pk SET v = v - 1 WHERE id = 27009"], bout)
    w = _waited(admin, b.info.backend_pid)
    ra = _join(ta, aout)
    then = "never waited for a"
    for _ in range(200):
        row = admin.execute("SELECT (SELECT count(*) FROM pg_locks x WHERE x.pid = l.pid AND x.objsubid = 104 "
                            "AND x.granted) FROM pg_locks l WHERE l.pid = %s AND NOT l.granted "
                            "AND l.locktype = 'transactionid'", (b.info.backend_pid,)).fetchone()
        if row:
            then = f"then transactionid, holding {row[0]}"
            break
        time.sleep(0.1)
    a.execute("COMMIT")
    rb = _join(tb, bout)
    v = admin.execute("SELECT v FROM pk WHERE id = 27009").fetchone()[0]
    return f"{h}|{w}|{then}|{ra}|{rb}|{v}"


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
            if cap is None:
                r["room"] = f"unmeasured: cap=[{cap}]"
            elif TOTAL <= cap:
                r["room"] = f"fits: {ROWS} x {PARTS} <= {cap}"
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

                # a second writer of the row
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
                r["i9"] = _arm_i9(a, b, c)
                r["i10"] = _arm_i10(a, b, c)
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
                "premise: one lock a row over ten partitions exceeds the lock table, which has "
                "room for more than 1536 locks")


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


def test_bulk_delete_holds_nothing(rlt, expect):
    expect.text(rlt["held delete"], "0|0",
                "the bulk DELETE over ten partitions holds no row bucket and no storage lock")


def test_bulk_pk_update_holds_nothing(rlt, expect):
    expect.text(rlt["held pk update"], "0|0",
                "the bulk UPDATE with a primary key, which takes a bucket for each row it checks,"
                " gives each one back")


def test_committed(rlt, expect):
    expect.text(rlt["committed"], f"{TOTAL}:{TOTAL}|{TOTAL}:{TOTAL}",
                "and committed, the bulk UPDATEs changed every row once")


def test_open(rlt, expect):
    expect.text(rlt["open"], "yes|yes|ok", "premise: the DELETE over two columnar partitions is open")


def test_room_while_open(rlt, expect):
    expect.text(rlt["room while open"], "ok",
                "while a DELETE over two columnar partitions is open, another session can still take all but 1536 "
                "of the lock table")


def test_past_bound_update(rlt, expect):
    expect.text(rlt["i1"], "waited:transactionid|ok|ok",
                "an UPDATE of a row that a transaction past the bound updated waits for that transaction, then "
                "updates the new version")


def test_past_bound_delete(rlt, expect):
    expect.text(rlt["i2"], "waited:transactionid|ok|ok",
                "an UPDATE of a row that a transaction past the bound deleted and re-inserted waits for that "
                "transaction, then updates nothing and never fails with 23505")


def test_past_bound_second_writer(rlt, expect):
    expect.text(rlt["i3"], "waited:transactionid|ok|ok",
                "a transaction past the bound waits for another transaction that updated the row, then updates "
                "the new version")


def test_past_bound_savepoint(rlt, expect):
    expect.text(rlt["i4"], "waited:transactionid|ok|ok",
                "after a rolled-back savepoint, an UPDATE of a row updated past the bound waits for that "
                "transaction, then updates the new version")


def test_past_bound_prepared(rlt, expect):
    expect.text(rlt["i5"], "waited:transactionid|ok|ok",
                "an UPDATE of a row a prepared transaction past the bound updated waits until COMMIT PREPARED, "
                "then updates the new version")


def test_past_bound_mid_statement(rlt, expect):
    expect.text(rlt["i6"], "parked|waited:transactionid|ok|ok|-2",
                "an UPDATE of a row that a transaction past the bound updated, while that statement is still "
                "running, waits for that transaction, then updates the new version")


def test_bucket_between_check_and_mark(rlt, expect):
    expect.text(rlt["i7"], "held|waited:104|ok|ok|-3",
                "a writer that has checked a row and not yet marked it holds the row's bucket: a "
                "second UPDATE of the row waits on the bucket, then updates the new version")


def test_unrelated_rows_past_the_bound(rlt, expect):
    expect.text(rlt["i8"], "ok|ok|27007:-4,27008:-3,27012:-5",
                "an UPDATE does not wait for an open transaction that updated thousands of other "
                "rows of the table, and neither fails (#2760)")


def test_unrelated_rows_inside_the_bound(rlt, expect):
    expect.text(rlt["i9"], "ok|ok|600:600",
                "two open transactions that each update hundreds of rows of their own, twice, in separate row "
                "groups of one table, do not wait for each other (#2760)")


def test_no_bucket_while_waiting(rlt, expect):
    expect.text(rlt["i10"], "held|waited:104|then transactionid, holding 0|ok|ok|-9",
                "a second writer that lost the race to mark a row waits for the first one's transaction and holds no "
                "row bucket meanwhile, then updates the new version (#2760)")


def test_versions(rlt, expect):
    expect.text(rlt["versions"], "0|27001:-2,27002:-3,27003:-5,27004:-8,27005:-10",
                "each contested row has one version: the second writer's where it followed the first's UPDATE, "
                "the first's where the first deleted the row or the second rolled back")


def test_no_signal(rlt, expect):
    expect.text(rlt["signals"], "0", "no backend was terminated by a signal")
