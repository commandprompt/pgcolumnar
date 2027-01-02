"""A bulk INSERT or UPDATE over many columnar partitions with a unique index must not
fill the shared lock table with unique-key locks (#2377): the pytest twin of
`test/unique_lock_table.sh`, with the same check names.

An UPDATE that keeps its keys takes none of these locks since #2760: the row's old
version, which is in the index, guards the key.

Each insert into a table with a unique index takes the key's bucket (advisory class 103)
and holds it to commit, up to pgcolumnar.unique_lock_buckets (128) per index, so a
statement over P partitions with a primary key held up to 128 x P of them: at default
settings 105 partitions ran PG 18 out of shared memory on an UPDATE, and a heap table
with the same rows held none. A transaction now takes at most a budget of buckets in
all, the larger of row_lock_buckets and unique_lock_buckets (1024 here). Past it, an
insert into a further index holds that index's lock (class 113) in ExclusiveLock to
commit and only probes the key's bucket; an insert inside its budget holds the bucket
and probes the index lock in RowShareLock. Holding one before probing the other orders
two inserters of one key across the two paths.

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

Z2 was pinned as a regression (#2396): a transaction past its budget kept its index lock
while it waited on a bucket, so the bucket's holder, inserting any other key into that
index, waited for it, and the two deadlocked. Now such a transaction holds the buckets of
the keys its index lock covered, gives the lock back, and only then waits. Z2 must commit
both, as its heap control does; the flip, savepoint, prepared and bound arms prove the
covered keys stay locked across the wait and only the index where it waited adds buckets.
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
        "count(*) FILTER (WHERE objsubid = 113 AND mode <> 'ExclusiveLock') "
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


def _pausing(admin, pid, tries=300):
    """yes once pid is in pgcolumnar.unique_lock_hold_ms's pause."""
    for _ in range(tries):
        if admin.execute("SELECT count(*) FROM pg_stat_activity WHERE pid = %s AND wait_event_type = 'Extension'",
                         (pid,)).fetchone()[0] == 1:
            return "yes"
        time.sleep(0.1)
    return "no"


def _r1(a, b, admin):
    """a, past its budget, holds the index lock and pauses before it probes the bucket;
    b inserts the key meanwhile. -> "<paused>|waited:<class>|<a>|<b>|<rows of the key>"."""
    aout, bout = [], []
    ta = _bg(a, ["BEGIN", past("pada", 17), "SET LOCAL pgcolumnar.unique_lock_hold_ms = 3000",
                 "INSERT INTO ku VALUES (15, -1)"], aout)
    p = _pausing(admin, a.info.backend_pid)
    tb = _bg(b, ["INSERT INTO ku VALUES (15, -2)"], bout)
    w = _waited(admin, b.info.backend_pid)
    ta.join(150)
    ra = aout[0] if aout else "hung"
    try:
        a.execute("COMMIT")
    except psycopg.Error as e:
        if ra == "ok":
            ra = e.sqlstate
    tb.join(150)
    rb = bout[0] if bout else "hung"
    n = admin.execute("SELECT count(*) FROM ku WHERE id = 15").fetchone()[0]
    return f"{p}|{w}|{ra}|{rb}|{n}"


def _r2(a, b, h, admin):
    """a, inside its budget, holds the bucket and pauses before it probes the index lock;
    b, past its budget, inserts the key meanwhile and then stays mid-statement.
    -> "<paused>|waited:<class>|<a>|<b>|<rows of the key>"."""
    h.execute("SELECT pg_advisory_lock(2378)")
    aout, bout = [], []
    ta = _bg(a, ["BEGIN", "SET LOCAL pgcolumnar.unique_lock_hold_ms = 3000", "INSERT INTO ku VALUES (16, -1)"], aout)
    p = _pausing(admin, a.info.backend_pid)
    tb = _bg(b, ["BEGIN", past("padb", 17), "INSERT INTO ku VALUES (16, -2), (160, ult_hold(-2))"], bout)
    w = _waited(admin, b.info.backend_pid)
    ta.join(150)
    ra = aout[0] if aout else "hung"
    try:
        a.execute("COMMIT")
    except psycopg.Error as e:
        if ra == "ok":
            ra = e.sqlstate
    h.execute("SELECT pg_advisory_unlock(2378)")
    tb.join(150)
    rb = bout[0] if bout else "hung"
    try:
        b.execute("COMMIT")
    except psycopg.Error:
        pass
    n = admin.execute("SELECT count(*) FROM ku WHERE id = 16").fetchone()[0]
    return f"{p}|{w}|{ra}|{rb}|{n}"


def _x1(a, b, admin):
    """a inserts keys 1..20 into ku2 and spends its budget; b inserts kt, a disjoint key
    whose bucket a holds, and waits on it; a then inserts kl, whose bucket nobody holds.
    -> "waited:<class>|<a>|<b>|<rows of kt and kl>"."""
    kt, kl = admin.execute(
        "WITH s AS (SELECT DISTINCT kb(g) AS b FROM generate_series(1, 20) g) SELECT "
        "(SELECT min(k) FROM generate_series(100000, 100400) k WHERE kb(k) IN (SELECT b FROM s)), "
        "(SELECT min(k) FROM generate_series(200000, 200400) k WHERE kb(k) NOT IN (SELECT b FROM s))"
    ).fetchone()
    kt, kl = kt or 0, kl or 0
    ra = _first_error(a, ["BEGIN", "INSERT INTO ku2 SELECT g, 0 FROM generate_series(1, 20) g", past("pada", 14)])
    out = []
    t = _bg(b, [f"INSERT INTO ku2 VALUES ({kt}, -2)"], out)
    w = _waited(admin, b.info.backend_pid)
    if ra == "ok":
        ra = _first_error(a, [f"INSERT INTO ku2 VALUES ({kl}, -1)", "COMMIT"])
    else:
        _first_error(a, ["ROLLBACK"])
    t.join(150)
    if ra != "ok":
        _first_error(a, ["ROLLBACK"])
    rows = admin.execute(f"SELECT count(*) FROM ku2 WHERE id IN ({kt}, {kl})").fetchone()[0]
    return f"{w}|{ra}|{out[0] if out else 'hung'}|{rows}"


def _x2(a, b, admin):
    """a and b both insert five keys into ku3, with no bucket in common, both spend their
    budgets, then each inserts one more key whose bucket nobody holds. -> "<a>|<b>|<rows>"."""
    ka = list(range(1, 6))
    kb = [r[0] for r in admin.execute(
        "WITH a AS (SELECT DISTINCT kb(g) AS b FROM generate_series(1, 5) g) "
        "SELECT k FROM generate_series(1000, 1400) k WHERE kb(k) NOT IN (SELECT b FROM a) "
        "ORDER BY k LIMIT 5").fetchall()]
    keys = "{" + ",".join(str(k) for k in ka + kb) + "}"
    xa, xb = admin.execute(
        f"WITH u AS (SELECT DISTINCT kb(k) AS b FROM unnest('{keys}'::int[]) k), "
        "ka AS (SELECT min(k) AS k FROM generate_series(2000, 2400) k WHERE kb(k) NOT IN (SELECT b FROM u)) "
        "SELECT (SELECT k FROM ka), (SELECT min(k) FROM generate_series(3000, 3400) k "
        "WHERE kb(k) NOT IN (SELECT b FROM u) AND kb(k) <> kb((SELECT k FROM ka)))"
    ).fetchone()
    xa, xb = xa or 0, xb or 0
    ra = _first_error(a, ["BEGIN", f"INSERT INTO ku3 SELECT k, -1 FROM unnest('{{{','.join(map(str, ka))}}}'::int[]) k"])
    rb = _first_error(b, ["BEGIN", f"INSERT INTO ku3 SELECT k, -2 FROM unnest('{{{','.join(map(str, kb))}}}'::int[]) k"])
    if ra == "ok":
        ra = _first_error(a, [past("pada", 15)])
    if rb == "ok":
        rb = _first_error(b, [past("padb", 15)])
    # b's insert may wait for a (an index lock a holds), so a commits before b is joined
    oa, ob = [], []
    ta = _bg(a, [f"INSERT INTO ku3 VALUES ({xa}, -1)"] if ra == "ok" else [], oa)
    for _ in range(150):
        if oa or admin.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted",
                               (a.info.backend_pid,)).fetchone()[0]:
            break
        time.sleep(0.1)
    tb = _bg(b, [f"INSERT INTO ku3 VALUES ({xb}, -2)"] if rb == "ok" else [], ob)
    ta.join(150)
    ra = ra if ra != "ok" else (oa[0] if oa else "hung")
    for conn, t in ((a, None), (b, tb)):
        if t is not None:
            t.join(150)
        try:
            conn.execute("COMMIT")
        except psycopg.Error:
            pass
    rb = rb if rb != "ok" else (ob[0] if ob else "hung")
    rows = admin.execute("SELECT count(*) FROM ku3 WHERE id > 0").fetchone()[0]
    return f"{ra}|{rb}|{rows}"


def _x3(a, b, admin):
    """a, past its budget, holds ku4's index lock; b, inside its budget, inserts key 2 and
    waits for it; a inserts kx, another key in key 2's bucket, and commits.
    -> "waited:<class>|<a>|<b>|<buckets b holds then>|<rows>"."""
    kx = admin.execute("SELECT min(k) FROM kbk WHERE b = kb(2) AND k > 2").fetchone()[0] or 0
    ra = _first_error(a, ["BEGIN", past("pada", 18), "INSERT INTO ku4 VALUES (1, -1)"])
    out = []
    t = _bg(b, ["BEGIN", "INSERT INTO ku4 VALUES (2, -2)"], out)
    w = _waited(admin, b.info.backend_pid)
    if ra == "ok":
        ra = _first_error(a, [f"INSERT INTO ku4 VALUES ({kx}, -1)", "COMMIT"])
    if ra != "ok":
        _first_error(a, ["ROLLBACK"])
    t.join(150)
    rb = out[0] if out else "hung"
    held = ""
    if rb == "ok":
        held = b.execute("SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' "
                         "AND objsubid = 103 AND classid = 'ku4_pkey'::regclass::oid").fetchone()[0]
    _first_error(b, ["COMMIT"])
    rows = admin.execute("SELECT count(*) FROM ku4 WHERE id > 0").fetchone()[0]
    return f"{w}|{ra}|{rb}|{held}|{rows}"


def _x4(a, b, admin):
    """a, inside its budget, inserts key 1 into ku5; b, past its budget, inserts kz,
    another key in key 1's bucket, and waits on it; a inserts k2, in a bucket nobody
    holds, and commits. -> "waited:<class>|<a>|<b>|<rows>"."""
    kz, k2 = admin.execute("SELECT (SELECT min(k) FROM kbk WHERE b = kb(1) AND k > 1), "
                           "(SELECT min(k) FROM kbk WHERE b <> kb(1) AND k > 1)").fetchone()
    ra = _first_error(a, ["BEGIN", "INSERT INTO ku5 VALUES (1, -1)"])
    out = []
    t = _bg(b, ["BEGIN", past("padb", 18), f"INSERT INTO ku5 VALUES ({kz or 0}, -2)"], out)
    w = _waited(admin, b.info.backend_pid)
    if ra == "ok":
        ra = _first_error(a, [f"INSERT INTO ku5 VALUES ({k2 or 0}, -1)", "COMMIT"])
    if ra != "ok":
        _first_error(a, ["ROLLBACK"])
    t.join(150)
    rb = out[0] if out else "hung"
    _first_error(b, ["COMMIT"])
    rows = admin.execute("SELECT count(*) FROM ku5 WHERE id > 0").fetchone()[0]
    return f"{w}|{ra}|{rb}|{rows}"


def _zarm(a, b, admin, table, k1, kx, k2, n, tries=200):
    """b inserts key 2 and stays open; a, past its budget, inserts k1 (taking the index
    lock) and kx, in key 2's bucket, and waits on it; b inserts k2. -> "waited:<class a
    waited on>|40P01|<rows>" when either was aborted, else "waited:<class>|<a>,<b>|<rows>"."""
    rb = _first_error(b, ["BEGIN", f"INSERT INTO {table} VALUES (2, -2)"])
    out = []
    t = _bg(a, ["BEGIN", past("pada", n), f"INSERT INTO {table} VALUES ({k1 or 0}, -1)",
                f"INSERT INTO {table} VALUES ({kx or 0}, -1)"], out)
    w = _waited(admin, a.info.backend_pid, tries)
    if rb == "ok":
        rb = _first_error(b, [f"INSERT INTO {table} VALUES ({k2 or 0}, -2)"])
    _first_error(b, ["COMMIT"])
    t.join(150)
    ra = out[0] if out else "hung"
    try:
        a.execute("COMMIT")
    except psycopg.Error as e:
        if ra == "ok":
            ra = e.sqlstate
    rows = admin.execute(f"SELECT count(*) FROM {table} WHERE id > 0").fetchone()[0]
    res = "40P01" if "40P01" in (ra, rb) else f"{ra},{rb}"
    return f"{w}|{res}|{rows}"


# this session's buckets and exclusive index locks on one index, as "103|113 exclusive"
ONIDX = ("SELECT count(*) FILTER (WHERE objsubid = 103) || '|' || "
         "count(*) FILTER (WHERE objsubid = 113 AND mode = 'ExclusiveLock') "
         "FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND classid = %s::regclass::oid")


def _farm(a, b, c, d, e, admin):
    """What the index lock protected stays protected across the waits, and the index flips
    back to its lock. d holds k4's bucket, b key 2's. a, past its budget, inserts f1 and fx
    (key 2's bucket) in one statement, so f1 is still in its private buffer; fx waits on b,
    and c inserts f1 meanwhile. Once b commits a inserts f3, then f6 and f5 (k4's bucket)
    in one statement; f5 waits on d, and e inserts f6 meanwhile. -> the four readings."""
    apid, cpid, epid = a.info.backend_pid, c.info.backend_pid, e.info.backend_pid
    f1, fx, f3, f4, f6, f5 = admin.execute(
        "WITH a AS (SELECT kother(2, 2) AS f1, ksame(2) AS fx), "
        "b AS (SELECT *, kother(f1, 2, f1) AS f3 FROM a), c AS (SELECT *, kother(f3, 2, f1, f3) AS f4 FROM b), "
        "d AS (SELECT *, kother(f4, 2, f1, f3, f4) AS f6 FROM c) "
        "SELECT f1, fx, f3, f4, f6, ksame(f4) FROM d").fetchone()
    rb = _first_error(b, ["BEGIN", "INSERT INTO ku8 VALUES (2, -2)"])
    rd = _first_error(d, ["BEGIN", f"INSERT INTO ku8 VALUES ({f4 or 0}, -4)"])
    aout, cout, eout, aout2 = [], [], [], []
    ta = _bg(a, ["BEGIN", past("pada", 21), f"INSERT INTO ku8 VALUES ({f1 or 0}, -1), ({fx or 0}, -1)"], aout)
    wa = _waited(admin, apid)
    tc = _bg(c, [f"INSERT INTO ku8 VALUES ({f1 or 0}, -3)"], cout)
    wc = _waited(admin, cpid)
    rb2 = _first_error(b, ["COMMIT"])
    rb = rb if rb != "ok" else rb2
    ta.join(150)
    ra = aout[0] if aout else "hung"
    held = ""
    if ra == "ok":
        ra = _first_error(a, [f"INSERT INTO ku8 VALUES ({f3 or 0}, -1)"])
    if ra == "ok":
        held = a.execute(ONIDX, ("ku8_pkey",)).fetchone()[0]
    ta2 = _bg(a, [f"INSERT INTO ku8 VALUES ({f6 or 0}, -1), ({f5 or 0}, -1)"] if ra == "ok" else [], aout2)
    wa2 = _waited(admin, apid)
    te = _bg(e, [f"INSERT INTO ku8 VALUES ({f6 or 0}, -5)"], eout)
    we = _waited(admin, epid)
    rd2 = _first_error(d, ["COMMIT"])
    rd = rd if rd != "ok" else rd2
    ta2.join(150)
    if ra == "ok":
        ra = aout2[0] if aout2 else "hung"
    ra2 = _first_error(a, ["COMMIT"])
    ra = ra if ra != "ok" else ra2
    after = a.execute("SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'"
                      ).fetchone()[0]
    tc.join(150)
    te.join(150)
    rc = cout[0] if cout else "hung"
    re_ = eout[0] if eout else "hung"
    rows = admin.execute("SELECT count(*) || ':' || count(DISTINCT id) FROM ku8 WHERE id > 0").fetchone()[0]
    return {"f1": f"{wa}|{wc}|{rc}", "f2": held, "f3": f"{wa2}|{we}|{re_}",
            "f4": f"{ra}|{rb}|{rd}|{after}|{rows}"}


def _sarm(a, b, admin):
    """Z2 with the wait in a savepoint: a inserts s1, then in a savepoint sx (key 2's
    bucket) and waits on b; b inserts s2, in a third bucket. After ROLLBACK TO, a reads its
    locks on ku9. -> "waited:<class>|<a>|<b>|<103>|<113 exclusive>|<rows>"."""
    apid = a.info.backend_pid
    s1, sx, s2 = admin.execute("SELECT kother(2, 2), ksame(2), kother(kother(2, 2), 2, kother(2, 2))").fetchone()
    rb = _first_error(b, ["BEGIN", "INSERT INTO ku9 VALUES (2, -2)"])
    aout = []
    ta = _bg(a, ["BEGIN", past("pada", 22), f"INSERT INTO ku9 VALUES ({s1 or 0}, -1)", "SAVEPOINT s",
                 f"INSERT INTO ku9 VALUES ({sx or 0}, -1)"], aout)
    w = _waited(admin, apid)
    # b in the background, so if a is the one aborted it lets go of what b waits on
    bout = []
    tb = _bg(b, [f"INSERT INTO ku9 VALUES ({s2 or 0}, -2)", "COMMIT"] if rb == "ok" else [], bout)
    ta.join(150)
    ra = aout[0] if aout else "hung"
    held = ""
    if _first_error(a, ["ROLLBACK TO SAVEPOINT s"]) == "ok":
        held = a.execute(ONIDX, ("ku9_pkey",)).fetchone()[0]
    ra2 = _first_error(a, ["COMMIT"])
    ra = ra if ra != "ok" else ra2
    tb.join(150)
    rb = rb if rb != "ok" else (bout[0] if bout else "hung")
    _first_error(b, ["ROLLBACK"])
    rows = admin.execute("SELECT count(*) FROM ku9 WHERE id > 0").fetchone()[0]
    return f"{w}|{ra}|{rb}|{held}|{rows}"


def _parm(a, b, c, admin):
    """After a wait past its budget, a prepares; c inserts a's earlier key p1 and waits
    until COMMIT PREPARED. -> "waited:<a's class>|<a>|waited:<c's class>|<c>|<rows of p1>"."""
    apid, cpid = a.info.backend_pid, c.info.backend_pid
    p1, px = admin.execute("SELECT kother(2, 2), ksame(2)").fetchone()
    _first_error(b, ["BEGIN", "INSERT INTO ku10 VALUES (2, -2)"])
    aout, cout = [], []
    ta = _bg(a, ["BEGIN", past("pada", 23), f"INSERT INTO ku10 VALUES ({p1 or 0}, -1), ({px or 0}, -1)"], aout)
    wa = _waited(admin, apid)
    _first_error(b, ["COMMIT"])
    ta.join(150)
    ra = aout[0] if aout else "hung"
    if ra == "ok":
        ra = _first_error(a, ["PREPARE TRANSACTION 'ult_p'"])
    else:
        _first_error(a, ["ROLLBACK"])
    tc = _bg(c, ["SET lock_timeout = '20s'", f"INSERT INTO ku10 VALUES ({p1 or 0}, -3)"], cout)
    wc = _waited(admin, cpid)
    try:
        admin.execute("COMMIT PREPARED 'ult_p'")
    except psycopg.Error:
        pass
    tc.join(150)
    rc = cout[0] if cout else "hung"
    _first_error(c, ["RESET lock_timeout"])
    rows = admin.execute(f"SELECT count(*) FROM ku10 WHERE id = {p1 or 0}").fetchone()[0]
    return f"{wa}|{ra}|{wc}|{rc}|{rows}"


def _warm(a, c, d, h, admin):
    """Taking a covered bucket must wait for an inserter passing through it (#2399 review).
    a, past its budget, inserts wk under ku11's index lock and is held mid-statement by
    ult_hold; c, paused by unique_lock_hold_ms, takes wk's bucket before its probe; d holds
    wm's bucket with another key of it. Released, a inserts wm and converts. -> (premise, reading)."""
    apid, cpid = a.info.backend_pid, c.info.backend_pid
    wk, wh, wm = admin.execute(
        "SELECT kother(2, 2), kother(kother(2, 2), 2, kother(2, 2)), "
        "kother(kother(kother(2, 2), 2, kother(2, 2)), 2, kother(2, 2), kother(kother(2, 2), 2, kother(2, 2)))"
    ).fetchone()
    wk, wh, wm = wk or 0, wh or 0, wm or 0
    wkb = admin.execute("SELECT kb(%s)", (wk,)).fetchone()[0] or 0
    wy = admin.execute("SELECT ksame(%s)", (wm,)).fetchone()[0] or 0
    rd = _first_error(d, ["BEGIN", f"INSERT INTO ku11 VALUES ({wy}, -4)"])
    h.execute("SELECT pg_advisory_lock(2378)")
    aout, cout = [], []
    ta = _bg(a, ["BEGIN", past("pada", 27),
                 f"INSERT INTO ku11 VALUES ({wk}, -1), ({wh}, ult_hold(-1)), ({wm}, -1)"], aout)
    held = "yes" if _until(admin, WAITS_ON, (apid, 2378)) else "no"
    tc = _bg(c, ["SET pgcolumnar.unique_lock_hold_ms = 6000", f"INSERT INTO ku11 VALUES ({wk}, -3)"], cout)
    paused = _pausing(admin, cpid)
    h.execute("SELECT pg_advisory_unlock(2378)")
    waits_k = "no"
    for _ in range(100):
        if admin.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted AND locktype = 'advisory' "
                         "AND objsubid = 103 AND objid = %s", (apid, wkb)).fetchone()[0] == 1:
            waits_k = "yes"
            break
        time.sleep(0.05)
    # c, its probe failed, must now wait on wk's bucket, which a holds. Had a skipped that
    # bucket, c's probe would pass, and its unique check would find a's index entry for wk
    # and wait on a's transaction (#2390), not on the bucket.
    waits_c = "hung"
    for _ in range(300):
        waits_c = admin.execute(
            "SELECT CASE WHEN state = 'idle' THEN 'done' "
            "WHEN EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = %s AND NOT l.granted AND l.locktype = 'advisory' "
            "AND l.objsubid = 103 AND l.objid = %s) THEN 'waited:103' "
            "WHEN EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = %s AND NOT l.granted "
            "AND l.locktype = 'transactionid') THEN 'waited:xid' ELSE 'hung' END "
            "FROM pg_stat_activity WHERE pid = %s", (cpid, wkb, cpid, cpid)).fetchone()[0]
        if waits_c != "hung":
            break
        time.sleep(0.05)
    if rd == "ok":
        _first_error(d, ["COMMIT"])
    ta.join(150)
    ra = aout[0] if aout else "hung"
    ra2 = _first_error(a, ["COMMIT"])
    ra = ra if ra != "ok" else ra2
    tc.join(150)
    rc = cout[0] if cout else "hung"
    _first_error(c, ["RESET pgcolumnar.unique_lock_hold_ms"])
    rows = admin.execute(f"SELECT count(*) FROM ku11 WHERE id = {wk}").fetchone()[0]
    return f"{held}|{paused}", f"{waits_k}|{waits_c}|{ra}|{rc}|{rows}"


def _c2arm(a, b, admin):
    """b holds a key in each partition of kci; a spends its budget and inserts C1's keys,
    partition 0's last, then kw, in b's bucket there, and waits on b. -> (premise, reading)."""
    apid = a.info.backend_pid
    n0 = admin.execute(f"SELECT count(DISTINCT b) FROM kbk WHERE k < {ROWS} AND k % {ROWS} BETWEEN 1 AND 139 "
                       "AND b <> kb(0)").fetchone()[0]
    premise = admin.execute(
        f"SELECT CASE WHEN {n0} BETWEEN 1 AND 127 THEN 'yes' ELSE 'no: {n0}' END || '|' || "
        f"CASE WHEN EXISTS (SELECT FROM kbk WHERE k > 0 AND k < {ROWS} AND b = kb(0) "
        f"AND k % {ROWS} NOT BETWEEN 1 AND 139) THEN 'yes' ELSE 'no' END").fetchone()[0]
    kw = admin.execute(f"SELECT min(k) FROM kbk WHERE k > 0 AND k < {ROWS} AND b = kb(0) "
                       f"AND k % {ROWS} NOT BETWEEN 1 AND 139").fetchone()[0] or 0
    _first_error(b, ["BEGIN", f"INSERT INTO kci SELECT p * {ROWS}, -2 FROM generate_series(0, {PARTS - 1}) p"])
    aout = []
    ta = _bg(a, ["BEGIN", past("pada", 26),
                 f"INSERT INTO kci SELECT k, -1 FROM (SELECT k, (k < {ROWS})::int AS o FROM kbk "
                 f"WHERE k < {TOTAL} AND k % {ROWS} BETWEEN 1 AND 139 AND b <> kb((k / {ROWS}) * {ROWS}) "
                 f"UNION ALL SELECT {kw}, 2) s ORDER BY o, k"], aout)
    w = _waited(admin, apid)
    _first_error(b, ["COMMIT"])
    ta.join(150)
    ra = aout[0] if aout else "hung"
    held = ""
    if ra == "ok":
        held = a.execute(
            f"SELECT ({HELD}) || '|' || (SELECT count(*) FILTER (WHERE l.classid = 'kci_0_pkey'::regclass::oid) "
            "|| '|' || count(*) FILTER (WHERE l.classid <> 'kci_0_pkey'::regclass::oid) "
            "FROM pg_locks l JOIN pg_index i ON i.indexrelid = l.classid "
            "WHERE l.pid = pg_backend_pid() AND l.locktype = 'advisory' AND l.objsubid = 103 "
            "AND i.indrelid::regclass::text LIKE 'kci\\_%')").fetchone()[0]
    _first_error(a, ["ROLLBACK"])
    return premise, f"{w}|{ra}|{held}", n0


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
            for t in ("ku2", "ku3"):
                c.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING pgcolumnar")
                c.execute(f"INSERT INTO {t} VALUES (0, 0)")
            for t in ("ku4", "ku5", "ku6", "ku7", "ku8", "ku9", "ku10", "ku11"):
                c.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING pgcolumnar")
                c.execute(f"INSERT INTO {t} VALUES (0, 0)")
            c.execute("CREATE TABLE kd2 (id int UNIQUE DEFERRABLE INITIALLY DEFERRED, v int) USING pgcolumnar")
            c.execute("INSERT INTO kd2 VALUES (0, 0)")
            c.execute("CREATE TABLE hku7 (id int PRIMARY KEY, v int)")
            c.execute("INSERT INTO hku7 VALUES (0, 0)")
            c.execute("CREATE TABLE kprobe (id int PRIMARY KEY) USING pgcolumnar")
            c.execute("INSERT INTO kprobe VALUES (-1)")
            # a key's bucket, read from the lock an insert into kprobe takes in a rolled-back
            # subtransaction; it depends on the key alone, not on the index
            c.execute("CREATE FUNCTION ult_bucket(k int) RETURNS int LANGUAGE plpgsql AS $f$ DECLARE b int; "
                      "BEGIN BEGIN INSERT INTO kprobe VALUES (k); SELECT objid INTO b FROM pg_locks "
                      "WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND objsubid = 103 "
                      "AND classid = 'kprobe_pkey'::regclass::oid; RAISE EXCEPTION 'undo'; "
                      "EXCEPTION WHEN raise_exception THEN RETURN b; END; END $f$")
            c.execute("CREATE TABLE kch (id int PRIMARY KEY, v int) USING pgcolumnar")
            c.execute("INSERT INTO kch SELECT g, 0 FROM generate_series(1, 2000) g")
            c.execute("CREATE TABLE kpart (k int, v int) USING pgcolumnar")
            c.execute("CREATE UNIQUE INDEX ON kpart (k) WHERE v > 0")
            c.execute("INSERT INTO kpart VALUES (1, 0)")
            c.execute("CREATE TABLE kexpr (k int, v int) USING pgcolumnar")
            c.execute("CREATE UNIQUE INDEX ON kexpr ((k + v))")
            c.execute("INSERT INTO kexpr VALUES (1, 0)")
            c.execute("CREATE TABLE kexcl (r int4range, v int, EXCLUDE USING gist (r WITH &&)) USING pgcolumnar")
            c.execute("INSERT INTO kexcl VALUES ('[1,2)', 0)")
            c.execute("CREATE TABLE kc (k int, v int) USING pgcolumnar")
            c.execute("INSERT INTO kc SELECT g, 0 FROM generate_series(1, 200) g")
            c.execute("CREATE FUNCTION ult_gate(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $f$ BEGIN "
                      "IF current_setting('ult.gate', true) = 'on' THEN PERFORM pg_advisory_lock_shared(2377); "
                      "PERFORM pg_advisory_unlock_shared(2377); END IF; RETURN x; END $f$")
            c.execute("CREATE FUNCTION ult_hold(x int) RETURNS int LANGUAGE plpgsql VOLATILE AS $f$ BEGIN "
                      "PERFORM pg_advisory_lock_shared(2378); PERFORM pg_advisory_unlock_shared(2378); "
                      "RETURN x; END $f$")

            # the buckets of the keys the arms pick from. Each probe is granted a bucket, which
            # a transaction counts against its budget even when the probe rolls back, so at
            # most 900 probes run in one transaction.
            c.execute("CREATE TABLE kbk (k int PRIMARY KEY, b int)")
            c.execute("CREATE FUNCTION kb(int) RETURNS int LANGUAGE sql STABLE AS 'SELECT b FROM kbk WHERE k = $1'")
            # the least key above lo in none of the buckets of ks; the least key above k0 in k0's bucket
            c.execute("CREATE FUNCTION kother(lo int, VARIADIC ks int[]) RETURNS int LANGUAGE sql STABLE AS "
                      "'SELECT min(k) FROM kbk WHERE k > $1 AND b <> ALL (SELECT kb(x) FROM unnest($2) x)'")
            c.execute("CREATE FUNCTION ksame(k0 int) RETURNS int LANGUAGE sql STABLE AS "
                      "'SELECT min(k) FROM kbk WHERE k > $1 AND b = kb($1)'")
            for keys in [f"SELECT p * {ROWS} + g FROM generate_series(0, {PARTS - 1}) p, generate_series(0, 139) g"] + \
                    [f"SELECT generate_series({r0}, {r0 + 400})" for r0 in (1000, 2000, 3000, 100000, 200000)]:
                n = c.execute(f"SELECT count(*) FROM ({keys}) s(k)").fetchone()[0]
                for o in range(0, n, 900):
                    c.execute(f"INSERT INTO kbk SELECT k, ult_bucket(k) FROM (SELECT k FROM ({keys}) s(k) ORDER BY k "
                              f"OFFSET {o} LIMIT 900) t ON CONFLICT DO NOTHING")
            r["kbk"] = c.execute("SELECT count(*) - count(b) || '|' || count(DISTINCT b) FROM kbk").fetchone()[0]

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
            r["held key update"] = _run(dsn, ["BEGIN", "UPDATE kch SET id = id + 100000", HELD, "ROLLBACK"])
            r["held partial"] = _run(dsn, ["BEGIN", "UPDATE kpart SET v = 1", HELD, "ROLLBACK"])
            r["held expression"] = _run(dsn, ["BEGIN", "UPDATE kexpr SET v = 1", HELD, "ROLLBACK"])
            r["held exclusion"] = _run(dsn, ["BEGIN", "UPDATE kexcl SET v = 1", HELD, "ROLLBACK"])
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
                    r["r1"] = _r1(a, b, c)
                    r["r2"] = _r2(a, b, h, c)

                # no deadlock between writers of disjoint keys once a transaction passes
                # its budget in an index it already inserted into
                r["x1"] = _x1(a, b, c)
                r["x2"] = _x2(a, b, c)
                r["x3"] = _x3(a, b, c)
                r["x4"] = _x4(a, b, c)
                k1, kx, k2a, k2b = c.execute(
                    "WITH k AS (SELECT min(k) AS k1 FROM kbk WHERE b <> kb(2) AND k > 2) SELECT k1, "
                    "(SELECT min(k) FROM kbk WHERE b = kb(2) AND k > 2), "
                    "(SELECT min(k) FROM kbk WHERE b = kb(k1) AND k > k1), "
                    "(SELECT min(k) FROM kbk WHERE b <> kb(2) AND b <> kb(k1) AND k > k1) FROM k").fetchone()
                r["z1"] = _zarm(a, b, c, "ku6", k1, kx, k2a, 19)
                r["z2"] = _zarm(a, b, c, "ku7", k1, kx, k2b, 20)
                r["z2h"] = _zarm(a, b, c, "hku7", k1, kx, k2b, 25, 30)
                r["z2d"] = _zarm(a, b, c, "kd2", k1, kx, k2b, 24)
                with psycopg.connect(dsn, autocommit=True) as cc, psycopg.connect(dsn, autocommit=True) as dd, \
                        psycopg.connect(dsn, autocommit=True) as ee:
                    r.update(_farm(a, b, cc, dd, ee, c))
                    r["s"] = _sarm(a, b, c)
                    r["p"] = _parm(a, b, cc, c)
                    with psycopg.connect(dsn, autocommit=True) as hh:
                        r["w premise"], r["w"] = _warm(a, cc, dd, hh, c)

                # the budget holds under concurrency
                c.execute("CREATE TABLE kci (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)")
                for i in range(PARTS):
                    c.execute(f"CREATE TABLE kci_{i} PARTITION OF kci FOR VALUES FROM ({i * ROWS}) TO "
                              f"({(i + 1) * ROWS}) USING pgcolumnar")
                # a row in each storage already, so no insert waits on its storage-row lock
                c.execute(f"INSERT INTO kci SELECT p * {ROWS} + {ROWS - 1}, 0 FROM generate_series(0, {PARTS - 1}) p")
                rb = _first_error(b, ["BEGIN", f"INSERT INTO kci SELECT p * {ROWS}, -2 FROM generate_series(0, {PARTS - 1}) p"])
                ra = _first_error(a, ["BEGIN", past("pada", 16),
                                      f"INSERT INTO kci SELECT k, -1 FROM kbk x WHERE k < {PARTS * ROWS} "
                                      f"AND k % {ROWS} BETWEEN 1 AND 139 AND b <> kb((k / {ROWS}) * {ROWS})"])
                a.execute("ROLLBACK")
                b.execute("ROLLBACK")
                r["c1"] = f"{ra}|{rb}"
                r["c2 premise"], r["c2"], r["c2 n0"] = _c2arm(a, b, c)

                # a NULL key takes no lock, past the budget or not
                a.execute("BEGIN")
                a.execute(past("pada", 10))
                a.execute("INSERT INTO kn VALUES (NULL, -1)")
                n = a.execute("SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' "
                              "AND objsubid IN (103, 113) AND classid = 'kn_id_key'::regclass::oid").fetchone()[0]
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


def test_buckets_of_picked_keys(ult, expect):
    expect.text(ult["kbk"], "0|128", "premise: every key the arms pick from has its bucket, and those buckets are all 128")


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
    expect.text(ult["held insert"], "1024|56|0",
                "the bulk INSERT holds 1024 buckets, an index lock in each of the 56 partitions past them, and nothing else")


def test_budget_update(ult, expect):
    expect.text(ult["held update"], "0|0|0",
                "the bulk UPDATE, which keeps every key, takes no bucket and no index lock (#2760)")


def test_budget_key_update(ult, expect):
    expect.text(ult["held key update"], "128|0|0",
                "an UPDATE that changes the key takes the new keys' buckets, as an INSERT does")


def test_update_locks_partial_index(ult, expect):
    expect.text(ult["held partial"], "1|0|0",
                "an UPDATE that changes only the column a partial unique index tests takes that index's key lock, for the row can enter the index")


def test_update_locks_expression_index(ult, expect):
    expect.text(ult["held expression"], "1|0|0",
                "an UPDATE that changes only a column inside a unique index's expression takes that index's key lock")


def test_update_locks_exclusion_constraint(ult, expect):
    expect.text(ult["held exclusion"], "1|0|0",
                "an UPDATE of any column takes the lock of an exclusion constraint")


def test_budget_next_transaction(ult, expect):
    expect.text(ult["next xact"], "1024|1|0", "the next transaction in the same session gets the whole budget again")


def test_budget_held_bucket(ult, expect):
    expect.text(ult["held bucket"], "1024|0|0",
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
    expect.text(ult["j3"], "waited:103|ok|23505",
                "a transaction past its budget inserting a key that another transaction inserted inside its budget "
                "takes the bucket and waits on it, then fails with 23505")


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
    expect.text(ult["j11"], "waited:103|ok|23505",
                "a transaction past its budget inserting a key that another transaction holds mid-statement inside "
                "its budget takes the bucket and waits on it, then fails with 23505")


def test_step_order_past(ult, expect):
    expect.text(ult["r1"], "yes|waited:113|ok|23505|1",
                "an insert of a key that a transaction past its budget is inserting, paused after taking the index "
                "lock, waits on the index lock, then fails with 23505")


def test_step_order_inside(ult, expect):
    expect.text(ult["r2"], "yes|waited:103|ok|23505|1",
                "a transaction past its budget inserting a key that an insert inside its budget holds the bucket of, "
                "paused before probing the index lock, waits on the bucket, then fails with 23505")


def test_no_deadlock_waiting_on_a_bucket(ult, expect):
    expect.text(ult["x1"], "waited:103|ok|ok|2",
                "a single-key insert waiting on a bucket of a transaction that then passes its budget in that index "
                "is not deadlocked by it: both commit")


def test_no_deadlock_both_past_in_one_index(ult, expect):
    expect.text(ult["x2"], "ok|ok|12",
                "two transactions that inserted into one index inside their budgets and then pass them there do not "
                "deadlock: both commit")


def test_no_deadlock_waiting_for_the_index_lock(ult, expect):
    expect.text(ult["x3"], "waited:113|ok|ok|1|3",
                "an insert past its budget into the bucket of an inserter waiting for its index lock is not "
                "deadlocked by it, and the waiter then holds its bucket: both commit")


def test_no_deadlock_holder_inserts_again(ult, expect):
    expect.text(ult["x4"], "waited:103|ok|ok|3",
                "an insert past its budget waiting on the bucket of a transaction that then inserts another key into "
                "that index does not deadlock it: both commit")


def test_pinned_deadlock_same_as_base(ult, expect):
    expect.text(ult["z1"].partition("|")[2], "40P01|2",
                "pinned, same as base (a false deadlock the buckets always had): an insert past its budget waiting on "
                "a bucket deadlocks with that bucket's holder inserting a key in the bucket of the waiter's earlier key")


def test_no_deadlock_holding_the_index_lock(ult, expect):
    expect.text(ult["z2"], "waited:103|ok,ok|4",
                "an insert past its budget, holding its index lock since an earlier key and waiting on a bucket, does "
                "not deadlock with that bucket's holder inserting another key into the index: both commit, all four rows")


def test_no_deadlock_holding_the_index_lock_heap_control(ult, expect):
    expect.text(ult["z2h"], "waited:nothing|ok,ok|4", "control: on heap, the same four inserts both commit, all four rows")


def test_no_deadlock_holding_the_index_lock_deferrable(ult, expect):
    expect.text(ult["z2d"], "waited:103|ok,ok|4",
                "on a deferrable unique index, the same four inserts both commit, all four rows")


def test_wait_keeps_earlier_key_locked(ult, expect):
    expect.text(ult["f1"], "waited:103|waited:103|23505",
                "while an insert past its budget waits on a bucket, an insert of its earlier key, still in its buffer, "
                "waits on that key's bucket, then fails with 23505")


def test_wait_flips_back_to_index_lock(ult, expect):
    expect.text(ult["f2"], "1|1",
                "after that wait, the next key past the budget takes the index lock again, and the transaction holds "
                "no bucket there but its earlier key's")


def test_second_wait_keeps_retaken_keys_locked(ult, expect):
    expect.text(ult["f3"], "waited:103|waited:103|23505",
                "a second wait in that index protects the keys inserted under the retaken index lock: an insert of one "
                "waits on its bucket, then fails with 23505")


def test_waiter_commits_and_releases(ult, expect):
    expect.text(ult["f4"], "ok|ok|ok|0|7:7",
                "and all three writers commit, each key once, and after COMMIT the waiter holds no advisory lock")


def test_wait_in_savepoint(ult, expect):
    expect.text(ult["s"], "waited:103|ok|ok|1|1|3",
                "in a savepoint, an insert past its budget waiting on a bucket does not deadlock with its holder "
                "inserting another key, and after ROLLBACK TO the earlier key's bucket and the index lock are still held")


def test_wait_then_prepare(ult, expect):
    expect.text(ult["p"], "waited:103|ok|waited:103|23505|1",
                "a prepared transaction that waited past its budget keeps its earlier key's bucket: an insert of that "
                "key waits on it until COMMIT PREPARED, then fails with 23505")


def test_budget_under_concurrency(ult, expect):
    expect.text(ult["c1"], "ok|ok",
                "an insert past its budget into 64 primary-key partitions that another open transaction inserted "
                "into stays within the lock table")


def test_convert_waits_premise(ult, expect):
    expect.text(ult["w premise"], "yes|yes",
                "premise: the inserter past its budget was held mid-statement, and the inserter inside its budget "
                "paused holding the earlier key's bucket")


def test_convert_waits_for_passing_inserter(ult, expect):
    expect.text(ult["w"], "yes|waited:103|ok|23505|1",
                "converting before a wait, an insert past its budget waits on a covered bucket that an inserter inside "
                "its budget holds before its probe, whose probe then fails, and that inserter waits on the bucket and "
                "fails with 23505: one row of the key")


def test_wait_bound_premise(ult, expect):
    expect.text(ult["c2 premise"], "yes|yes",
                "premise: C1's keys in partition 0 cover between 1 and 127 buckets, and partition 0 has another key in "
                "the open transaction's key's bucket")


def test_wait_bound(ult, expect):
    n0 = ult["c2 n0"]
    expect.text(ult["c2"], f"waited:103|ok|{1024 + n0}|64|0|{n0}|0",
                "an insert past its budget into 64 partitions that waits in the last one holds, beyond its 1024 "
                "buckets, only those its index lock there covered, and one index lock per partition")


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
