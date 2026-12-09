"""A unique index insert never waits on a pgcolumnar catalog lock while it holds the
btree leaf's LWLock (#2447): the pytest twin of `test/unique_check_catalog_lock.sh`,
every check by the shell's name.

_bt_check_unique calls our index fetch with the leaf page locked exclusively, and the
fetch reads pgcolumnar.row_group and pgcolumnar.delete_vector through their primary
keys. Every catalog read released its lock at close, so the fetch asked the lock
manager again, and a LOCK, VACUUM FULL or REINDEX of one of those relations, holding
AccessExclusiveLock or queued for it, made the fetch sleep under the LWLock. Interrupts
are held off there: lock_timeout, statement_timeout and a cancel did nothing until the
DDL ended.

A write now locks the four relations when it makes its write state, before its first
index insert, and the validation scan of CREATE INDEX CONCURRENTLY does the same. The
inserting connection W runs with lock_timeout = 2s. An ordinary lock wait ends with
55P03 after two seconds. A wait under the leaf lock outlives it: W is still waiting
eight seconds later, so the arm reports what W waits on, then ends the DDL so W can
finish. Each blocking statement runs in its own thread on its own connection; every
join is bounded.

Arms, as in the shell suite: L1, L2 (D holds LOCK on delete_vector, row_group, and W's
INSERT is its transaction's first statement), L3 (W reads the table first), L4 (W's
transaction inserted a row first, so D waits for the locks that write holds and gives
up, and W's duplicate fails at once), Q1 (VACUUM
FULL of delete_vector queued behind a reader), R1, R2 (REINDEX of delete_vector_pkey,
row_group_pkey queued behind a reader), C1 (CREATE UNIQUE INDEX CONCURRENTLY held by an
advisory lock in its validation scan, then D locks row_group), S1 (a write after
ROLLBACK TO SAVEPOINT, whose locks the rollback released, held in its index
expression while D asks for the lock). The catalogs are shared
by the database, so the tables live in their own schema and every session is closed by
the arm that opened it. Nothing here reads anything under `test/*.sh`.
"""
import threading
import time

import psycopg
import pytest

SCHEMA = "pgc_2447"
INSERT_DUP = "INSERT INTO u VALUES (5, 'dup')"
VALIDATING = "index validation: scanning table"


class _Session:
    """One autocommit connection that runs a statement list in a background thread."""

    def __init__(self, dsn):
        self.conn = psycopg.connect(dsn, autocommit=True)
        self.conn.execute(f"SET search_path TO {SCHEMA}, public")
        self.pid = self.conn.info.backend_pid
        self.out = None
        self.thread = None

    def start(self, stmts):
        """Run stmts in order; out becomes the first error's SQLSTATE, else the last
        statement's first value, else its command status."""
        self.out = None

        def work():
            last = None
            try:
                for s in stmts:
                    cur = self.conn.execute(s)
                    last = str(cur.fetchone()[0]) if cur.description else cur.statusmessage
                self.out = last
            except psycopg.Error as exc:
                self.out = exc.sqlstate
        self.thread = threading.Thread(target=work, daemon=True)
        self.thread.start()

    def done(self, seconds):
        if self.thread is None:
            return True
        self.thread.join(seconds)
        return not self.thread.is_alive()

    def run(self, stmts, seconds=30):
        self.start(stmts)
        self.done(seconds)
        return self.out

    def close(self, admin):
        if not self.done(20):
            admin.execute("SELECT pg_terminate_backend(%s)", (self.pid,))
            self.done(20)
        try:
            self.conn.close()
        except psycopg.Error:
            pass


def _waits_on(admin, pid):
    return admin.execute(
        "SELECT coalesce(string_agg(coalesce(relation::regclass::text, locktype) || ' ' || mode, ', '), "
        "'no lock') FROM pg_locks WHERE pid = %s AND NOT granted", (pid,)).fetchone()[0]


def _until(admin, sql, args, seconds):
    for _ in range(seconds * 10):
        if admin.execute(sql, args).fetchone()[0] == 1:
            return True
        time.sleep(0.1)
    return False


def _w_verdict(w, admin):
    """W's statement ended by itself within 8 seconds -> its SQLSTATE; else it is
    still waiting with lock_timeout = 2s unserviced -> what it waits on."""
    if w.done(8):
        return w.out
    return f"stuck past lock_timeout, waiting on: {_waits_on(admin, w.pid)}"


def _lock_arm(dsn, admin, cat, first):
    """first: what W's transaction did before D asks for the lock (None, read, write)."""
    w, d = _Session(dsn), _Session(dsn)
    try:
        w.run(["SET lock_timeout = '2s'"])
        if first == "read":
            w.run(["BEGIN", "SELECT count(*) FROM u"])
        elif first == "write":
            w.run(["BEGIN", "INSERT INTO u VALUES (2001, 'w')"])
        got = d.run(["BEGIN", "SET lock_timeout = '3s'",
                     f"LOCK pgcolumnar.{cat} IN ACCESS EXCLUSIVE MODE", "SELECT 'granted'"], 15)
        w.start([INSERT_DUP])
        verdict = _w_verdict(w, admin)
        d.conn.execute("ROLLBACK")
        w.done(30)
        if first:
            w.run(["ROLLBACK"])
        return got, verdict
    finally:
        w.close(admin)
        d.close(admin)


def _queued_arm(dsn, admin, cat, rel, ddl):
    r, d, w = _Session(dsn), _Session(dsn), _Session(dsn)
    try:
        r.run(["BEGIN", f"SELECT count(*) FROM pgcolumnar.{cat}"])
        d.run(["SET lock_timeout = '60s'"])
        d.start([ddl])
        queued = "queued" if _until(
            admin, "SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted AND relation = %s::regclass",
            (d.pid, rel), 15) else f"not queued (waits on: {_waits_on(admin, d.pid)})"
        w.run(["SET lock_timeout = '2s'"])
        w.start([INSERT_DUP])
        verdict = _w_verdict(w, admin)
        r.conn.execute("ROLLBACK")
        done = d.out if d.done(60) else f"not done after 60s (waits on: {_waits_on(admin, d.pid)})"
        w.done(30)
        return queued, verdict, done
    finally:
        w.close(admin)
        d.close(admin)
        r.close(admin)


def _advisory_wait(admin, pid, objid):
    if _until(admin, "SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' "
                     "AND NOT granted AND objid = %s", (pid, objid), 30):
        return "yes"
    return f"no (waits on: {_waits_on(admin, pid)})"


def _phase(admin, pid):
    row = admin.execute("SELECT phase FROM pg_stat_progress_create_index WHERE pid = %s", (pid,)).fetchone()
    return row[0] if row else ""


def _savepoint_arm(dsn, admin):
    """S1: a write after a rolled-back savepoint must take the locks again."""
    t, w, d = _Session(dsn), _Session(dsn), _Session(dsn)
    r = {}
    try:
        t.run(["SELECT pg_advisory_lock(42)"])
        w.run(["SET lock_timeout = '30s'", "BEGIN", "SAVEPOINT s", "INSERT INTO us VALUES (100, 'v')",
               "ROLLBACK TO s"])
        w.start(["INSERT INTO us VALUES (5, 'gate')"])
        r["s1_premise"] = _advisory_wait(admin, w.pid, 42)
        r["s1_lock"] = d.run(["BEGIN", "SET lock_timeout = '3s'",
                              "LOCK pgcolumnar.delete_vector IN ACCESS EXCLUSIVE MODE", "SELECT 'granted'"], 15)
        t.run(["SELECT pg_advisory_unlock(42)"])
        r["s1_w"] = _w_verdict(w, admin)
        d.conn.execute("ROLLBACK")
        w.done(30)
        w.run(["ROLLBACK"])
        return r
    finally:
        w.close(admin)
        d.close(admin)
        t.close(admin)


def _cic_arm(dsn, admin):
    t, c, d = _Session(dsn), _Session(dsn), _Session(dsn)
    r = {}
    try:
        t.run(["SELECT pg_advisory_lock(41), pg_advisory_lock(42)"])
        c.start(["CREATE UNIQUE INDEX CONCURRENTLY uc_g ON uc (ucl_gate(k, v))"])
        build = _advisory_wait(admin, c.pid, 41)
        # the moved key: k = 7 gets a new row the build did not see
        admin.execute("UPDATE uc SET v = 'gate' WHERE k = 7")
        t.run(["SELECT pg_advisory_unlock(41)"])
        gate = _advisory_wait(admin, c.pid, 42)
        r["c1_premise"] = f"{build}|{gate}|{_phase(admin, c.pid)}"
        d.start(["BEGIN", "SET lock_timeout = '20s'",
                 "LOCK pgcolumnar.row_group IN ACCESS EXCLUSIVE MODE", "SELECT 'granted'"])
        time.sleep(1)
        t.run(["SELECT pg_advisory_unlock(42)"])
        scan = ""
        for _ in range(60):
            if _phase(admin, c.pid) != VALIDATING:
                scan = "past the validation scan"
                break
            time.sleep(0.1)
        r["c1_scan"] = scan or f"stuck in the validation scan, waiting on: {_waits_on(admin, c.pid)}"
        d.done(30)
        d.conn.execute("ROLLBACK")
        c.done(60)
        valid = admin.execute("SELECT indisvalid FROM pg_index WHERE indexrelid = 'uc_g'::regclass").fetchone()
        r["c1_valid"] = f"{c.out}|{'t' if valid and valid[0] else 'f'}"
        return r
    finally:
        c.close(admin)
        d.close(admin)
        t.close(admin)


@pytest.fixture(scope="module")
def ucl(pgc_cluster):
    dsn = pgc_cluster.dsn()
    admin = psycopg.connect(dsn, autocommit=True)
    r = {}
    try:
        admin.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        admin.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        admin.execute(f"CREATE SCHEMA {SCHEMA}")
        admin.execute(f"SET search_path TO {SCHEMA}, public")
        admin.execute("CREATE TABLE u (k int, v text) USING pgcolumnar")
        admin.execute("CREATE UNIQUE INDEX u_k ON u (k)")
        admin.execute("INSERT INTO u SELECT g, 'v' || g FROM generate_series(1, 1000) g")
        admin.execute("DELETE FROM u WHERE k = 1000")
        # C1's gate: waits on advisory lock 41 for the row marked 'pause', on 42 for 'gate'
        admin.execute(
            "CREATE FUNCTION ucl_gate(k int, v text) RETURNS int IMMUTABLE LANGUAGE plpgsql AS $f$ BEGIN "
            "IF v = 'pause' THEN PERFORM pg_advisory_lock_shared(41); PERFORM pg_advisory_unlock_shared(41); END IF; "
            "IF v = 'gate' THEN PERFORM pg_advisory_lock_shared(42); PERFORM pg_advisory_unlock_shared(42); END IF; "
            "RETURN k; END $f$")
        admin.execute("CREATE TABLE uc (k int, v text) USING pgcolumnar")
        admin.execute("INSERT INTO uc SELECT g, CASE WHEN g = 500 THEN 'pause' ELSE 'v' END "
                      "FROM generate_series(1, 1000) g")
        # S1's table: its unique index runs the gate, so a 'gate' row waits on lock 42
        admin.execute("CREATE TABLE us (k int, v text) USING pgcolumnar")
        admin.execute("CREATE UNIQUE INDEX us_g ON us (ucl_gate(k, v))")
        admin.execute("INSERT INTO us SELECT g, 'v' FROM generate_series(1, 10) g")
        pid = admin.info.backend_pid

        r["l1_lock"], r["l1_w"] = _lock_arm(dsn, admin, "delete_vector", None)
        r["l2_lock"], r["l2_w"] = _lock_arm(dsn, admin, "row_group", None)
        r["l3_lock"], r["l3_w"] = _lock_arm(dsn, admin, "delete_vector", "read")
        r["l4_lock"], r["l4_w"] = _lock_arm(dsn, admin, "delete_vector", "write")
        r["q1_queued"], r["q1_w"], r["q1_done"] = _queued_arm(
            dsn, admin, "delete_vector", "pgcolumnar.delete_vector", "VACUUM FULL pgcolumnar.delete_vector")
        r["r1_queued"], r["r1_w"], r["r1_done"] = _queued_arm(
            dsn, admin, "delete_vector", "pgcolumnar.delete_vector_pkey", "REINDEX INDEX pgcolumnar.delete_vector_pkey")
        r["r2_queued"], r["r2_w"], r["r2_done"] = _queued_arm(
            dsn, admin, "row_group", "pgcolumnar.row_group_pkey", "REINDEX INDEX pgcolumnar.row_group_pkey")
        r.update(_cic_arm(dsn, admin))
        r.update(_savepoint_arm(dsn, admin))
        r["survived"] = "0" if admin.execute("SELECT pg_backend_pid()").fetchone()[0] == pid else "1"
    except psycopg.OperationalError as exc:
        r.setdefault("survived", f"1 (connection lost: {exc})")
    finally:
        if not admin.closed and not admin.broken:
            admin.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        admin.close()
    return r


CHECKS = [
    ("l1_lock", 'L1 premise: D holds ACCESS EXCLUSIVE on pgcolumnar.delete_vector',
     "granted"),
    ("l1_w", "L1: a duplicate INSERT, its transaction's first statement, behind D's lock on pgcolumnar.delete_vector, is ended by lock_timeout (55P03)",
     "55P03"),
    ("l2_lock", 'L2 premise: D holds ACCESS EXCLUSIVE on pgcolumnar.row_group',
     "granted"),
    ("l2_w", "L2: a duplicate INSERT, its transaction's first statement, behind D's lock on pgcolumnar.row_group, is ended by lock_timeout (55P03)",
     "55P03"),
    ("l3_lock", 'L3 premise: after W read the table, D holds ACCESS EXCLUSIVE on pgcolumnar.delete_vector',
     "granted"),
    ("l3_w", "L3: a duplicate INSERT after its transaction read the table, behind D's lock on pgcolumnar.delete_vector, is ended by lock_timeout (55P03)",
     "55P03"),
    ("l4_lock", "L4: after W's transaction wrote the table, D's LOCK of pgcolumnar.delete_vector is ended by lock_timeout (55P03)",
     "55P03"),
    ("l4_w", "L4: W's duplicate INSERT then fails at once (23505)",
     "23505"),
    ("q1_queued", 'Q1 premise: VACUUM FULL of pgcolumnar.delete_vector is queued behind a reader',
     "queued"),
    ("q1_w", 'Q1: a duplicate INSERT while VACUUM FULL of pgcolumnar.delete_vector is queued is ended by lock_timeout (55P03)',
     "55P03"),
    ("q1_done", 'Q1: VACUUM FULL of pgcolumnar.delete_vector completes once the reader ends',
     "VACUUM"),
    ("r1_queued", 'R1 premise: REINDEX of pgcolumnar.delete_vector_pkey is queued behind a reader',
     "queued"),
    ("r1_w", 'R1: a duplicate INSERT while REINDEX of pgcolumnar.delete_vector_pkey is queued is ended by lock_timeout (55P03)',
     "55P03"),
    ("r1_done", 'R1: REINDEX of pgcolumnar.delete_vector_pkey completes once the reader ends',
     "REINDEX"),
    ("r2_queued", 'R2 premise: REINDEX of pgcolumnar.row_group_pkey is queued behind a reader',
     "queued"),
    ("r2_w", 'R2: a duplicate INSERT while REINDEX of pgcolumnar.row_group_pkey is queued is ended by lock_timeout (55P03)',
     "55P03"),
    ("r2_done", 'R2: REINDEX of pgcolumnar.row_group_pkey completes once the reader ends',
     "REINDEX"),
    ("c1_premise", 'C1 premise: CREATE UNIQUE INDEX CONCURRENTLY is held in its validation scan, before it inserts the moved key',
     "yes|yes|index validation: scanning table"),
    ("c1_scan", "C1: the validation scan's unique check does not wait on pgcolumnar.row_group, which D locks",
     "past the validation scan"),
    ("c1_valid", 'C1: CREATE UNIQUE INDEX CONCURRENTLY completes, and the index is valid',
     "CREATE INDEX|t"),
    ("s1_premise", "S1 premise: W's INSERT after ROLLBACK TO SAVEPOINT is held in its index expression, past its write state",
     "yes"),
    ("s1_lock", "S1: after a write rolled back to a savepoint, D's LOCK of pgcolumnar.delete_vector is ended by lock_timeout (55P03)",
     "55P03"),
    ("s1_w", "S1: W's duplicate INSERT, once released, fails at once (23505)",
     "23505"),
]


@pytest.mark.parametrize("key,name,want", CHECKS, ids=[c[0] for c in CHECKS])
def test_no_unique_check_waits_on_a_catalog_lock_under_the_leaf_lock(ucl, expect, key, name, want):
    expect.text(ucl.get(key, "not measured"), want, name)


def test_no_backend_died_in_the_catalog_lock_arms(ucl, expect):
    expect.text(ucl.get("survived", "not measured"), "0", "no backend died in this suite")
