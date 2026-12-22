"""FOR KEY SHARE at REPEATABLE READ and SERIALIZABLE after a non-key UPDATE (#2526).

Connection a holds a snapshot and takes the lock on a row another connection
changed after the snapshot with a committed non-key UPDATE. A key share lock
does not conflict with that UPDATE, so heap locks the version the snapshot
sees, returns it, and carries the lock to the new version
(heap_lock_updated_tuple). A foreign-key check of a child INSERT takes the same
lock and succeeds. Columnar raised 40001 for both until #2526.

While a is open, connection b runs a DELETE or UPDATE of the new version on a
thread. Heap makes b's DELETE and key UPDATE wait for a and lets its non-key
UPDATE through. After a's child INSERT, b's DELETE of the parent fails 23503,
whether b starts before or after a commits. Controls raise 40001 on both: a key
UPDATE or a DELETE as the concurrent change, and FOR SHARE as the lock. READ
COMMITTED controls lock the new version on both. Every expected value was
measured on heap first.

Independent of test/rr_key_share.sh: same public seam (a's result and SQLSTATE,
whether b waits on a lock in pg_stat_activity, b's SQLSTATE, and the rows left),
own database and tables.
"""

import threading
import time

import psycopg
import pytest

DB = "pgc_rks"
NK = "UPDATE rkp SET v = v + 100 WHERE id = 1"
KEYUPD = "UPDATE rkp SET id = 11 WHERE id = 1"
DEL = "DELETE FROM rkp WHERE id = 1"
KS = "SELECT v FROM rkp WHERE id = 1 FOR KEY SHARE"
SH = "SELECT v FROM rkp WHERE id = 1 FOR SHARE"
CI = "INSERT INTO rkc VALUES (1)"
ISOS = ("REPEATABLE READ", "SERIALIZABLE")


def _fresh(conn, am):
    conn.execute("DROP TABLE IF EXISTS rkc")
    conn.execute("DROP TABLE IF EXISTS rkp")
    conn.execute(f"CREATE TABLE rkp (id int PRIMARY KEY, v int) USING {am}")
    conn.execute("INSERT INTO rkp SELECT g, g FROM generate_series(1, 10) g")
    conn.execute("CREATE TABLE rkc (pid int REFERENCES rkp (id))")


def _ids(conn):
    return conn.execute(
        "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '') FROM rkp WHERE id IN (1, 11)"
    ).fetchone()[0]


def _errs(errs):
    return ",".join(errs) if errs else "none"


def _run(conn, sql, rows, errs):
    """Run sql on conn; collect its rows and its SQLSTATE."""
    try:
        cur = conn.execute(sql)
        if cur.description is not None:
            rows.extend(str(r[0]) for r in cur.fetchall())
    except psycopg.Error as e:
        errs.append(e.sqlstate or "no sqlstate")


def _begin(ctl, a, am, iso, change, stmt):
    """a takes its snapshot, change commits on ctl, a runs stmt -> (rows, errs)."""
    _fresh(ctl, am)
    a.execute(f"BEGIN ISOLATION LEVEL {iso}")
    a.execute("SELECT count(*) FROM rkp").fetchall()
    ctl.execute(change)
    rows, errs = [], []
    _run(a, stmt, rows, errs)
    return rows, errs


def _end(a, sql, errs):
    _run(a, sql, [], errs)


def _lock(ctl, a, am, iso, change, stmt):
    """-> '<a's rows>|<a's SQLSTATEs through COMMIT>'"""
    rows, errs = _begin(ctl, a, am, iso, change, stmt)
    _end(a, "COMMIT", errs)
    return f"{','.join(rows)}|{_errs(errs)}"


def _child(ctl, a, am, iso, change):
    """-> '<a's SQLSTATEs through COMMIT>|<child rows after>'"""
    _, errs = _begin(ctl, a, am, iso, change, CI)
    _end(a, "COMMIT", errs)
    n = ctl.execute("SELECT count(*) FROM rkc").fetchone()[0]
    return f"{_errs(errs)}|{n}"


def _waiting(ctl, pid, thread):
    """Does b wait on a lock? Bounded; stops early when b's statement finished."""
    for _ in range(100):
        r = ctl.execute(
            "SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s", (pid,)
        ).fetchone()
        if r and r[0] == "Lock":
            return "waits"
        if not thread.is_alive():
            return "nowait"
        time.sleep(0.1)
    return "nowait"


def _carry(ctl, a, b, am, iso, astmt, bstmt):
    """a locks (or inserts a child) after the non-key UPDATE and stays open; b runs
    bstmt; a commits. -> '<a errs>|<b waited>|<b errs>|<ids 1 and 11 left>'.
    When a's own statement fails, b is not run and the rest reads '-'."""
    _, aerr = _begin(ctl, a, am, iso, NK, astmt)
    if aerr:
        a.execute("ROLLBACK")
        return f"{_errs(aerr)}|-|-|-"
    berr = []
    t = threading.Thread(target=_run, args=(b, bstmt, [], berr))
    t.start()
    w = _waiting(ctl, b.info.backend_pid, t)
    _end(a, "COMMIT", aerr)
    t.join(60)
    if t.is_alive():
        berr.append("b still running")
    return f"{_errs(aerr)}|{w}|{_errs(berr)}|{_ids(ctl)}"


def _after(ctl, a, b, am, iso):
    """a inserts a child after the non-key UPDATE and commits; then b deletes the
    parent. -> '<a errs>|<b errs>|<ids 1 and 11 left>'"""
    _, aerr = _begin(ctl, a, am, iso, NK, CI)
    _end(a, "COMMIT", aerr)
    if aerr:
        return f"{_errs(aerr)}|-|-"
    berr = []
    _run(b, DEL, [], berr)
    return f"none|{_errs(berr)}|{_ids(ctl)}"


def _arms(ctl, a, b, am, iso):
    return {
        "lock": _lock(ctl, a, am, iso, NK, KS),
        "child": _child(ctl, a, am, iso, NK),
        "delete waits": _carry(ctl, a, b, am, iso, KS, DEL),
        "key update waits": _carry(ctl, a, b, am, iso, KS, KEYUPD),
        "non-key update": _carry(ctl, a, b, am, iso, KS, "UPDATE rkp SET v = 0 WHERE id = 1"),
        "after": _after(ctl, a, b, am, iso),
        "during": _carry(ctl, a, b, am, iso, CI, DEL),
        "ctl keyupd": _lock(ctl, a, am, iso, KEYUPD, KS),
        "ctl delete": _lock(ctl, a, am, iso, DEL, KS),
        "ctl share": _lock(ctl, a, am, iso, NK, SH),
        "ctl keyupd child": _child(ctl, a, am, iso, KEYUPD),
    }


@pytest.fixture(scope="module")
def rks(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as ctl, \
                psycopg.connect(dsn, autocommit=True) as a, \
                psycopg.connect(dsn, autocommit=True) as b:
            ctl.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for c in (a, b):
                c.execute("SET statement_timeout = '60s'")
            for am in ("heap", "pgcolumnar"):
                for iso in ISOS:
                    r[(am, iso)] = _arms(ctl, a, b, am, iso)
                r[(am, "READ COMMITTED")] = {
                    "lock": _lock(ctl, a, am, "READ COMMITTED", NK, KS),
                    "child": _child(ctl, a, am, "READ COMMITTED", NK),
                }
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


AM_ISO = [(am, iso) for iso in ISOS for am in ("heap", "pgcolumnar")]
AM_ISO_IDS = [f"{am}-{iso.replace(' ', '_').lower()}" for am, iso in AM_ISO]
AMS = ("heap", "pgcolumnar")


def _h(am):
    """The prefix of an arm's name: heap's run of it is its control."""
    return "heap control: " if am == "heap" else ""


def _c(am):
    """The prefix of a control's name, on either table."""
    return "heap control: " if am == "heap" else "control: "


# ---- 1. FOR KEY SHARE returns the version the snapshot sees ---------------------------

@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_key_share_returns_old_row(rks, expect, am, iso):
    h = _h(am)
    expect.text(rks[(am, iso)]["lock"], "1|none",
                f"{h}at {iso}, FOR KEY SHARE after another session's committed non-key UPDATE returns the old row")


# ---- 2. the foreign-key check of a child INSERT ---------------------------------------

@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_child_insert_commits(rks, expect, am, iso):
    h = _h(am)
    expect.text(rks[(am, iso)]["child"], "none|1",
                f"{h}at {iso}, a child INSERT after another session's committed non-key UPDATE of the parent commits")


# ---- 3. the lock is carried to the new version ----------------------------------------

@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_delete_waits_for_locker(rks, expect, am, iso):
    h = _h(am)
    expect.text(rks[(am, iso)]["delete waits"], "none|waits|none|",
                f"{h}at {iso}, after that FOR KEY SHARE, another session's DELETE of the row waits for the locker and then deletes it")


@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_key_update_waits_for_locker(rks, expect, am, iso):
    h = _h(am)
    expect.text(rks[(am, iso)]["key update waits"], "none|waits|none|11",
                f"{h}at {iso}, after that FOR KEY SHARE, another session's key UPDATE of the row waits for the locker and then updates it")


@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_non_key_update_does_not_wait(rks, expect, am, iso):
    h = _h(am)
    expect.text(rks[(am, iso)]["non-key update"], "none|nowait|none|1",
                f"{h}at {iso}, after that FOR KEY SHARE, another session's non-key UPDATE of the row does not wait")


# ---- 4. the child row protects its parent ---------------------------------------------

@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_parent_delete_after_child_commit_fails(rks, expect, am, iso):
    h = _h(am)
    expect.text(rks[(am, iso)]["after"], "none|23503|1",
                f"{h}at {iso}, after that child INSERT commits, another session's DELETE of the parent fails 23503")


@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_parent_delete_during_child_insert_waits_then_fails(rks, expect, am, iso):
    h = _h(am)
    expect.text(rks[(am, iso)]["during"], "none|waits|23503|1",
                f"{h}at {iso}, a DELETE of the parent started before that child INSERT commits waits, then fails 23503")


# ---- 5. controls: these conflict with the lock on heap too ----------------------------

@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_control_key_update_raises(rks, expect, am, iso):
    c = _c(am)
    expect.text(rks[(am, iso)]["ctl keyupd"], "|40001",
                f"{c}at {iso}, FOR KEY SHARE after another session's committed key UPDATE raises 40001")


@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_control_delete_raises(rks, expect, am, iso):
    c = _c(am)
    expect.text(rks[(am, iso)]["ctl delete"], "|40001",
                f"{c}at {iso}, FOR KEY SHARE after another session's committed DELETE raises 40001")


@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_control_for_share_raises(rks, expect, am, iso):
    c = _c(am)
    expect.text(rks[(am, iso)]["ctl share"], "|40001",
                f"{c}at {iso}, FOR SHARE after another session's committed non-key UPDATE raises 40001")


@pytest.mark.parametrize("am,iso", AM_ISO, ids=AM_ISO_IDS)
def test_control_child_after_key_update_raises(rks, expect, am, iso):
    c = _c(am)
    expect.text(rks[(am, iso)]["ctl keyupd child"], "40001|0",
                f"{c}at {iso}, a child INSERT after another session's committed key UPDATE of the parent raises 40001")


# ---- 6. READ COMMITTED: the lock takes the new version, on both -----------------------

@pytest.mark.parametrize("am", AMS)
def test_read_committed_key_share_new_row(rks, expect, am):
    c = _c(am)
    expect.text(rks[(am, "READ COMMITTED")]["lock"], "101|none",
                f"{c}at READ COMMITTED, FOR KEY SHARE after another session's committed non-key UPDATE returns the new row")


@pytest.mark.parametrize("am", AMS)
def test_read_committed_child_insert_commits(rks, expect, am):
    c = _c(am)
    expect.text(rks[(am, "READ COMMITTED")]["child"], "none|1",
                f"{c}at READ COMMITTED, a child INSERT after another session's committed non-key UPDATE of the parent commits")


def test_rr_key_share_no_crash(rks, expect):
    expect.num(rks["crashes"], 0, "no backend was terminated by a signal")
