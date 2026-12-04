"""A bulk INSERT or UPDATE over many columnar partitions with a unique index must not
fill the shared lock table with unique-key locks (#2377): the pytest twin of
`test/unique_lock_table.sh`, with the same check names.

Each insert into a table with a unique index takes the key's bucket (advisory class 103)
and holds it to commit, up to pgcolumnar.unique_lock_buckets (128) per index, so a
statement over P partitions with a primary key held up to 128 x P of them: at default
settings 105 partitions ran PG 18 out of shared memory on an UPDATE, and a heap table
with the same rows held none. A transaction now takes at most a budget of buckets in
all, the larger of row_lock_buckets and unique_lock_buckets (1024 here). Past it, an
insert into a further index takes that index's lock (class 113) in ExclusiveLock, held
to commit, and no bucket; an insert inside its budget holds the index lock in
RowExclusiveLock, so the two exclude each other.

A PRIVATE CLUSTER at max_locks_per_transaction = 24, so 64 partitions of 2000 rows fill
its lock table: 128 buckets per partition, 8192 in all, against 3265 (PG 19) to 6241
(PG 18) locks. 2000 rows fill all 128 buckets of each partition's index, so the budget
ends exactly after eight partitions and the counts are exact. The table's capacity is
measured (advisory locks one idle session can take), not assumed.

The second half proves the index lock does the bucket's job: a second inserter of a key
that a transaction past its budget inserted waits on the index lock and fails with
23505; without the wait its btree check cannot see the first row, still in the first
transaction's private buffer, and both commit. Each arm reads, from pg_locks, the class
of the lock the second session waited on. The fixture runs once, in the shell's order;
each test asserts one reading.
"""
import pathlib
import shutil
import tempfile
import threading
import time

import psycopg
import pytest

PARTS = 64
ROWS = 2000
TOTAL = PARTS * ROWS
HELD = ("SELECT count(*) FILTER (WHERE objsubid = 103) || '|' || "
        "count(*) FILTER (WHERE objsubid = 113 AND mode = 'ExclusiveLock') || '|' || "
        "count(*) FILTER (WHERE objsubid = 113 AND mode = 'RowExclusiveLock') "
        "FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'")
CAP_SQL = ("DO $$ DECLARE i int := 0; BEGIN LOOP i := i + 1; PERFORM pg_advisory_xact_lock(i); END LOOP; "
           "EXCEPTION WHEN out_of_memory THEN RAISE NOTICE 'cap %', i - 1; END $$")
# the gate and hold locks of the validate arm (2377, 2378) are not counted
WAITED = ("SELECT coalesce(string_agg(CASE WHEN l.locktype = 'advisory' THEN l.objsubid::text "
          "ELSE l.locktype END, ','), '') FROM pg_locks l WHERE l.pid = %s AND NOT l.granted "
          "AND NOT (l.locktype = 'advisory' AND l.objid IN (2377, 2378))")
WAITS_ON = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted "
            "AND locktype = 'advisory' AND objid = %s")
VXID_WAIT = "SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted AND locktype = 'virtualxid'"


def past(table, n):
    """The statement that spends the budget: 4000 rows into eight unique indexes."""
    return (f"INSERT INTO {table} SELECT g, g, g, g, g, g, g, g "
            f"FROM generate_series({n * 10000}, {n * 10000 + 3999}) g")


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


def _waited(admin, pid, tries=200):
    got = ""
    for _ in range(tries):
        got = admin.execute(WAITED, (pid,)).fetchone()[0]
        if got:
            break
        time.sleep(0.1)
    return f"waited:{got or 'nothing'}"


def _until(admin, sql, args, want=1, tries=300):
    for _ in range(tries):
        if admin.execute(sql, args).fetchone()[0] == want:
            return True
        time.sleep(0.1)
    return False


def _contest(a, b, admin, a_stmts, b_stmts, b_after=(), finish="COMMIT"):
    """a runs a_stmts and stays open; b runs b_stmts in the background; once b waits, a
    runs finish. -> "waited:<class>|<a's outcome>|<b's outcome>"."""
    ra = _first_error(a, a_stmts)
    out = []
    t = _bg(b, b_stmts, out)
    w = _waited(admin, b.info.backend_pid)
    try:
        a.execute(finish)
    except psycopg.Error as e:
        if ra == "ok":
            ra = e.sqlstate
    t.join(150)
    rb = out[0] if out else "hung"
    for s in b_after:
        try:
            b.execute(s)
        except psycopg.Error:
            pass
    return f"{w}|{ra}|{rb}"


def _held_contest(a, b, h, admin, a_stmts, b_stmts, b_after=()):
    """a runs a_stmts, the last of them held mid-statement by ult_hold until h lets go;
    b runs b_stmts meanwhile; then a commits. -> "waited:<class>|<a>|<b>"."""
    h.execute("SELECT pg_advisory_lock(2378)")
    aout, bout = [], []
    ta = _bg(a, a_stmts, aout)
    _until(admin, WAITS_ON, (a.info.backend_pid, 2378))
    tb = _bg(b, b_stmts, bout)
    w = _waited(admin, b.info.backend_pid)
    h.execute("SELECT pg_advisory_unlock(2378)")
    ta.join(150)
    ra = aout[0] if aout else "hung"
    try:
        a.execute("COMMIT")
    except psycopg.Error as e:
        if ra == "ok":
            ra = e.sqlstate
    tb.join(150)
    rb = bout[0] if bout else "hung"
    for s in b_after:
        try:
            b.execute(s)
        except psycopg.Error:
            pass
    return f"{w}|{ra}|{rb}"


def _validate_arm(dsn, admin):
    """CREATE UNIQUE INDEX CONCURRENTLY against an inserter past its budget held
    mid-statement. -> (premise reading, arm reading)."""
    conns = {n: psycopg.connect(dsn, autocommit=True) for n in ("g", "x", "w", "t")}
    g, x, w, t = conns["g"], conns["x"], conns["w"], conns["t"]
    try:
        xpid, tpid = x.info.backend_pid, t.info.backend_pid
        g.execute("SELECT pg_advisory_lock(2377)")
        xout = []
        xt = _bg(x, ["SET ult.gate = 'on'",
                     "CREATE UNIQUE INDEX CONCURRENTLY kc_u ON kc (k, (ult_gate(k)))"], xout)
        h = ["yes" if _until(admin, WAITS_ON, (xpid, 2377)) else "no"]
        w.execute("BEGIN")
        w.execute("INSERT INTO kc VALUES (9500, 0)")
        admin.execute("INSERT INTO kc VALUES (9001, 0)")
        g.execute("SELECT pg_advisory_unlock(2377)")
        v = 1 if _until(admin, VXID_WAIT, (xpid,)) else 0
        g.execute("SELECT pg_advisory_lock(2377)")
        w.execute("COMMIT")
        h.append("yes" if _until(admin, WAITS_ON, (xpid, 2377)) else "no")
        w.execute("SELECT pg_advisory_lock(2378)")
        tout = []
        tt = _bg(t, ["BEGIN", past("padb", 11), "INSERT INTO kc VALUES (9001, 1), (9002, ult_hold(2))",
                     "COMMIT"], tout)
        h.append("yes" if _until(admin, WAITS_ON, (tpid, 2378)) else "no")
        g.execute("SELECT pg_advisory_unlock(2377)")
        wt = _waited(admin, xpid, 100)
        w.execute("SELECT pg_advisory_unlock(2378)")
        tt.join(150)
        xt.join(150)
        valid = admin.execute("SELECT indisvalid FROM pg_index WHERE indexrelid = 'kc_u'::regclass").fetchone()[0]
        rows = admin.execute("SELECT count(*) FROM kc WHERE k = 9001").fetchone()[0]
        return ("|".join(h) + f"|{v}",
                f"{wt}|{xout[0] if xout else 'hung'}|{tout[0] if tout else 'hung'}|{'t' if valid else 'f'}|{rows}")
    finally:
        for c in conns.values():
            c.close()


@pytest.fixture(scope="module")
def ult(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-ult-"))
    work.chmod(0o777)
    (work / "data").mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "ult", work / "data", pick_port(23))
    r = {}
    try:
        cluster.initdb()
        with open(cluster.datadir / "postgresql.conf", "a") as fh:
            fh.write("max_locks_per_transaction=24\nmax_prepared_transactions=8\n")
        cluster.start()
        dsn = cluster.dsn()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            # no wait in this fixture may hang it
            c.execute("SELECT set_config('lock_timeout', '120s', false)")
            dbname = c.execute("SELECT current_database()").fetchone()[0]
            c.execute(f"ALTER DATABASE \"{dbname}\" SET lock_timeout = '120s'")
            for t, am in (("pk", "USING pgcolumnar"), ("ki", "USING pgcolumnar"), ("hpk", ""), ("hki", "")):
                c.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)")
                for i in range(PARTS):
                    c.execute(f"CREATE TABLE {t}_{i} PARTITION OF {t} FOR VALUES FROM ({i * ROWS}) "
                              f"TO ({(i + 1) * ROWS}) {am}")
            # eight partitions per transaction, so the fixture also loads where the bug is present
            for i in range(0, PARTS, 8):
                c.execute(f"INSERT INTO pk SELECT g, g FROM generate_series({i * ROWS}, {(i + 8) * ROWS - 1}) g")
            c.execute(f"INSERT INTO hpk SELECT g, g FROM generate_series(0, {TOTAL - 1}) g")
            # each contested table holds a row already: a storage's first insert takes its
            # storage-row lock (class 102) to commit, which a second inserter would wait on first
            c.execute("CREATE TABLE pada (c1 int UNIQUE, c2 int UNIQUE, c3 int UNIQUE, c4 int UNIQUE, "
                      "c5 int UNIQUE, c6 int UNIQUE, c7 int UNIQUE, c8 int UNIQUE) USING pgcolumnar")
            c.execute("CREATE TABLE padb (LIKE pada INCLUDING ALL) USING pgcolumnar")
            c.execute("CREATE TABLE ku (id int PRIMARY KEY, v int) USING pgcolumnar")
            c.execute("INSERT INTO ku VALUES (70, 0)")
            c.execute("CREATE TABLE kd (id int UNIQUE DEFERRABLE INITIALLY DEFERRED, v int) USING pgcolumnar")
            c.execute("INSERT INTO kd VALUES (60, 0)")
            c.execute("CREATE TABLE kn (id int UNIQUE, v int) USING pgcolumnar")
            c.execute("INSERT INTO kn VALUES (0, 0)")
            c.execute("CREATE TABLE kc (k int, v int) USING pgcolumnar")
            c.execute("INSERT INTO kc SELECT g, 0 FROM generate_series(1, 200) g")
            c.execute("CREATE FUNCTION ult_gate(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $f$ BEGIN "
                      "IF current_setting('ult.gate', true) = 'on' THEN PERFORM pg_advisory_lock_shared(2377); "
                      "PERFORM pg_advisory_unlock_shared(2377); END IF; RETURN x; END $f$")
            c.execute("CREATE FUNCTION ult_hold(x int) RETURNS int LANGUAGE plpgsql VOLATILE AS $f$ BEGIN "
                      "PERFORM pg_advisory_lock_shared(2378); PERFORM pg_advisory_unlock_shared(2378); "
                      "RETURN x; END $f$")

            r["settings"] = c.execute(
                "SELECT current_setting('max_locks_per_transaction') || '|' || "
                "current_setting('pgcolumnar.unique_lock_buckets') || '|' || "
                "current_setting('pgcolumnar.row_lock_buckets')").fetchone()[0]
            notes = []
            c.add_notice_handler(lambda d: notes.append(d.message_primary or ""))
            c.execute(CAP_SQL)
            caps = [int(n.split()[1]) for n in notes if n.startswith("cap ")]
            cap = caps[0] if caps else None
            one = _run(dsn, ["BEGIN", f"INSERT INTO ki SELECT g, g FROM generate_series(0, {ROWS - 1}) g",
                             HELD, "ROLLBACK"]).split("|")[0]
            r["one"] = one
            if cap is None or not one.isdigit():
                r["room"] = f"unmeasured: cap=[{cap}] one=[{one}]"
            elif int(one) * PARTS <= cap:
                r["room"] = f"fits: {one} x {PARTS} <= {cap}"
            elif cap <= 2560:
                r["room"] = f"no room: cap {cap}"
            else:
                r["room"] = "exceeds, with room"
            r["spender"] = _run(dsn, ["BEGIN", past("pada", 1), HELD, "ROLLBACK"]).split("|")[0]

            ins_all = f"INSERT INTO ki SELECT g, g FROM generate_series(0, {TOTAL - 1}) g"
            r["heap insert"] = _run(dsn, ["BEGIN", f"WITH i AS (INSERT INTO hki SELECT g, g FROM generate_series(0, "
                                          f"{TOTAL - 1}) g RETURNING 1) SELECT count(*) FROM i", "ROLLBACK"])
            r["heap update"] = _run(dsn, ["BEGIN", "WITH u AS (UPDATE hpk SET v = v + 1 RETURNING 1) "
                                          "SELECT count(*) FROM u", "ROLLBACK"])
            r["insert"] = _run(dsn, ["BEGIN", f"WITH i AS ({ins_all} RETURNING 1) SELECT count(*) FROM i",
                                     "ROLLBACK"])
            r["update"] = _run(dsn, ["BEGIN", "WITH u AS (UPDATE pk SET v = v + 1 RETURNING 1) "
                                     "SELECT count(*) FROM u", "ROLLBACK"])
            r["held insert"] = _run(dsn, ["BEGIN", ins_all, HELD, "ROLLBACK"])
            r["held update"] = _run(dsn, ["BEGIN", "UPDATE pk SET v = v + 1", HELD, "ROLLBACK"])
            r["next xact"] = _run(dsn, ["BEGIN", ins_all, "ROLLBACK", "BEGIN",
                                        f"INSERT INTO ki SELECT g, g FROM generate_series(0, {9 * ROWS - 1}) g",
                                        HELD, "ROLLBACK"])
            r["held bucket"] = _run(dsn, ["BEGIN", past("pada", 2),
                                          "INSERT INTO pada SELECT g, g, g, g, g, g, g, g "
                                          "FROM generate_series(30000, 33999) g", HELD, "ROLLBACK"])
            _run(dsn, [ins_all, "UPDATE pk SET v = v + 1"])
            r["committed"] = c.execute(
                "SELECT (SELECT count(*) || ':' || count(DISTINCT id) || ':' || sum(v - id) FROM ki) || '|' || "
                "(SELECT count(*) || ':' || count(DISTINCT id) || ':' || sum(v - id) FROM pk)").fetchone()[0]

            a = psycopg.connect(dsn, autocommit=True)
            b = psycopg.connect(dsn, autocommit=True)
            try:
                r["j1"] = _contest(a, b, c, ["BEGIN", past("pada", 3), "INSERT INTO ku VALUES (1, -1)"],
                                   ["INSERT INTO ku VALUES (1, -2)"])
                r["j2"] = _contest(a, b, c, ["BEGIN", past("pada", 4), "INSERT INTO ku VALUES (2, -1)"],
                                   ["BEGIN", past("padb", 4), "INSERT INTO ku VALUES (2, -2)"],
                                   b_after=["ROLLBACK"])
                r["j3"] = _contest(a, b, c, ["BEGIN", "INSERT INTO ku VALUES (3, -1)"],
                                   ["BEGIN", past("padb", 5), "INSERT INTO ku VALUES (3, -2)"],
                                   b_after=["ROLLBACK"])
                r["j4"] = _contest(a, b, c, ["BEGIN", "SAVEPOINT s", past("pada", 6), "INSERT INTO ku VALUES (40, 0)",
                                             "ROLLBACK TO SAVEPOINT s", "INSERT INTO ku VALUES (4, -1)"],
                                   ["INSERT INTO ku VALUES (4, -2)"])
                r["j5"] = _contest(a, b, c, ["BEGIN", past("pada", 7), "INSERT INTO ku VALUES (5, -1)",
                                             "PREPARE TRANSACTION 'ult_j5'"],
                                   ["INSERT INTO ku VALUES (5, -2)"], finish="COMMIT PREPARED 'ult_j5'")
                r["j6"] = _contest(a, b, c, ["BEGIN", past("pada", 8), "INSERT INTO kd VALUES (6, -1)"],
                                   ["INSERT INTO kd VALUES (6, -2)"])
                r["j7"] = _contest(a, b, c, ["BEGIN", past("pada", 9), "UPDATE ku SET id = 7, v = -1 WHERE id = 70"],
                                   ["INSERT INTO ku VALUES (7, -2)"])

                # the first inserter held mid-statement: its row is still in its private buffer
                with psycopg.connect(dsn, autocommit=True) as h:
                    r["j10"] = _held_contest(a, b, h, c, ["BEGIN", past("pada", 12),
                                                          "INSERT INTO ku VALUES (8, -1), (80, ult_hold(-1))"],
                                             ["INSERT INTO ku VALUES (8, -2)"])
                    r["j11"] = _held_contest(a, b, h, c, ["BEGIN", "INSERT INTO ku VALUES (9, -1), (90, ult_hold(-1))"],
                                             ["BEGIN", past("padb", 13), "INSERT INTO ku VALUES (9, -2)"],
                                             b_after=["ROLLBACK"])

                # a NULL key takes no lock, past the budget or not
                a.execute("BEGIN")
                a.execute(past("pada", 10))
                a.execute("INSERT INTO kn VALUES (NULL, -1)")
                n = a.execute("SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' "
                              "AND objsubid IN (103, 113) AND objid = 'kn_id_key'::regclass::oid").fetchone()[0]
                rb = _run(dsn, ["SET lock_timeout = '5s'", "INSERT INTO kn VALUES (NULL, -2)", "SELECT 'ok'"])
                a.execute("COMMIT")
                nulls = c.execute("SELECT count(*) FROM kn WHERE id IS NULL").fetchone()[0]
                r["j8"] = f"{n}|{rb}|{nulls}"
            finally:
                a.close()
                b.close()

            r["validate premise"], r["j9"] = _validate_arm(dsn, c)

            r["versions"] = c.execute(
                "SELECT (SELECT count(*) - count(DISTINCT id) FROM ku) || '|' || "
                "(SELECT count(*) - count(DISTINCT id) FROM kd) || '|' || "
                "(SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM ku WHERE id < 10) || '|' || "
                "(SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM kd WHERE id < 10)").fetchone()[0]
        log = cluster.datadir / "server.log"
        try:
            r["signals"] = str(log.read_text(errors="replace").count("terminated by signal"))
        except OSError as e:
            r["signals"] = f"unreadable: {e}"
        yield r
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_bucket_settings(ult, expect):
    expect.text(ult["settings"], "24|128|1024",
                "premise: the cluster runs max_locks_per_transaction 24 and the default bucket counts 128 and 1024")


def test_one_partition(ult, expect):
    expect.text(ult["one"], "128", "premise: one partition's INSERT fills all 128 buckets of its index")


def test_room_for_the_budget(ult, expect):
    expect.text(ult["room"], "exceeds, with room",
                "premise: 64 partitions of those buckets exceed the lock table, which has room for twice 1024 plus 512")


def test_spender(ult, expect):
    expect.text(ult["spender"], "1024", "premise: one pass over a budget spender takes 1024 buckets")


def test_heap_insert(ult, expect):
    expect.text(ult["heap insert"], str(TOTAL),
                "control: an INSERT over 64 heap partitions with a primary key succeeds")


def test_heap_update(ult, expect):
    expect.text(ult["heap update"], str(TOTAL),
                "control: an UPDATE over 64 heap partitions with a primary key succeeds")


def test_columnar_insert(ult, expect):
    expect.text(ult["insert"], str(TOTAL), "an INSERT over 64 columnar partitions with a primary key succeeds")


def test_columnar_update_over_64_pk_partitions(ult, expect):
    expect.text(ult["update"], str(TOTAL), "an UPDATE over 64 columnar partitions with a primary key succeeds")


def test_budget_insert(ult, expect):
    expect.text(ult["held insert"], "1024|56|8",
                "the bulk INSERT holds 1024 buckets, an index lock in each of the 56 partitions past them, and 8 inside")


def test_budget_update(ult, expect):
    expect.text(ult["held update"], "1024|56|8",
                "the bulk UPDATE, whose new row versions take the same locks, holds the same")


def test_budget_next_transaction(ult, expect):
    expect.text(ult["next xact"], "1024|1|8", "the next transaction in the same session gets the whole budget again")


def test_budget_held_bucket(ult, expect):
    expect.text(ult["held bucket"], "1024|0|8",
                "past the budget, an insert whose bucket the transaction holds takes no index lock")


def test_committed_rows_once(ult, expect):
    expect.text(ult["committed"], f"{TOTAL}:{TOTAL}:0|{TOTAL}:{TOTAL}:{TOTAL}",
                "and committed, the bulk INSERT and UPDATE wrote every row once")


def test_index_lock_insert(ult, expect):
    expect.text(ult["j1"], "waited:113|ok|23505",
                "an insert of a key that a transaction past its budget inserted waits on its index lock, then fails "
                "with 23505")


def test_index_lock_both_past(ult, expect):
    expect.text(ult["j2"], "waited:113|ok|23505",
                "a transaction past its budget inserting a key that another transaction past its budget inserted "
                "waits on the index lock, then fails with 23505")


def test_index_lock_inside_then_past(ult, expect):
    expect.text(ult["j3"], "waited:113|ok|23505",
                "a transaction past its budget inserting a key that another transaction inserted inside its budget "
                "waits on the index lock, then fails with 23505")


def test_index_lock_savepoint(ult, expect):
    expect.text(ult["j4"], "waited:113|ok|23505",
                "after a rolled-back savepoint, an insert of a key inserted past the budget still waits on the index "
                "lock, then fails with 23505")


def test_index_lock_prepared(ult, expect):
    expect.text(ult["j5"], "waited:113|ok|23505",
                "a prepared transaction past its budget keeps its index lock: an insert of its key waits until "
                "COMMIT PREPARED, then fails with 23505")


def test_index_lock_deferrable(ult, expect):
    expect.text(ult["j6"], "waited:113|ok|23505",
                "on a deferrable unique index, an insert of a key inserted past the budget waits on the index lock, "
                "then fails with 23505")


def test_index_lock_update(ult, expect):
    expect.text(ult["j7"], "waited:113|ok|23505",
                "an insert of a key that a transaction past its budget updated a row to waits on the index lock, then "
                "fails with 23505")


def test_index_lock_mid_statement(ult, expect):
    expect.text(ult["j10"], "waited:113|ok|23505",
                "an insert of a key that a transaction past its budget holds mid-statement waits on its index lock, "
                "then fails with 23505")


def test_index_lock_mid_statement_inside(ult, expect):
    expect.text(ult["j11"], "waited:113|ok|23505",
                "a transaction past its budget inserting a key that another transaction holds mid-statement inside "
                "its budget waits on the index lock, then fails with 23505")


def test_null_key(ult, expect):
    expect.text(ult["j8"], "0|ok|2",
                "past the budget, a NULL key takes no lock on its index, and a second NULL key does not wait")


def test_validate_premise(ult, expect):
    expect.text(ult["validate premise"], "yes|yes|yes|1",
                "premise: the concurrent build stopped at the gate twice, and the inserter past its budget "
                "mid-statement")


def test_validate(ult, expect):
    expect.text(ult["j9"], "waited:113|23505|ok|f|2",
                "CREATE UNIQUE INDEX CONCURRENTLY validating a key that an inserter past its budget holds "
                "mid-statement waits on its index lock, then fails with 23505")


def test_one_row_per_contested_key(ult, expect):
    expect.text(ult["versions"], "0|0|1:-1,2:-1,3:-1,4:-1,5:-1,7:-1,8:-1,9:-1|6:-1",
                "each contested key has one row, the first inserter's")


def test_no_backend_signalled(ult, expect):
    expect.text(ult["signals"], "0", "no backend was terminated by a signal")
