"""Row locks under concurrency on a columnar table, against heap controls (#2095 batch 2).
The pytest twin of `test/row_locking_conc.sh`, every check by the shell's name.

Batch 1 (test_row_locking.py) pins the row-lock semantics. This file pins what the
agreed design adds for many sessions and many rows: a mark not yet flushed still makes a
locker wait (P), the per-transaction budget and its gate (R1, R2, R3), a waiting locker
that stalls no other row (G1, G2), fairness on one hot row (F), the cycles the design
documents, a prepared transaction across a restart, and no row lock without preload.
It also pins which holders a non-key UPDATE carries to the new version (#2545), and that
its wait for a locker on its way is one the deadlock detector sees.

It needs settings the shared cluster does not have, an unflushed-marks table of 16
entries and a short deadlock_timeout, and it restarts the server twice. So it runs on a
private cluster of its own. Each arm runs on heap as the control and on pgcolumnar with
the same SQL. Batch 1's scenario helpers are reused from test_row_locking.py.
"""
import pathlib
import shutil
import tempfile
import threading
import time

import psycopg
import pytest

import test_row_locking as rl1
from pgc_vacuity import query_error

LK = rl1.LK
U1 = rl1.U1
RR = rl1.RR
SLEEPUP = ("WITH u AS (UPDATE {t} SET v = 5 WHERE id BETWEEN {lo} AND {hi} RETURNING 1), "
           "n AS (SELECT count(*) AS c FROM u) SELECT c, pg_sleep({s}) FROM n;")
SLEEPDEL = ("WITH u AS (DELETE FROM {t} WHERE id BETWEEN {lo} AND {hi} RETURNING 1), "
            "n AS (SELECT count(*) AS c FROM u) SELECT c, pg_sleep({s}) FROM n;")
HOT = """
CREATE OR REPLACE PROCEDURE rl_hot(t regclass, worker int) LANGUAGE plpgsql AS $$
DECLARE t0 timestamptz; w float8; mx float8 := 0; stop timestamptz := clock_timestamp() + interval '10 s';
BEGIN
    WHILE clock_timestamp() < stop LOOP
        t0 := clock_timestamp();
        EXECUTE format('SELECT v FROM %s WHERE id = 1 FOR UPDATE', t);
        w := extract(epoch FROM clock_timestamp() - t0) * 1000;
        mx := greatest(mx, w);
        PERFORM pg_sleep(0.002);
        COMMIT;
    END LOOP;
    INSERT INTO rl_hot_out VALUES (t::text, worker, mx);
END $$;
CREATE TABLE IF NOT EXISTS rl_hot_out (t text, worker int, max_ms float8);"""

# (key, name, heap expects, pgcolumnar expects)
NAP = [
    ("nap1", "FOR SHARE waits for a statement still running that already updated the row, and gets 40001 at REPEATABLE READ once it commits",
     "waits|40001|1:5", "waits|40001|1:5"),
    ("nap90", "with the unflushed-marks table at 16 entries, FOR SHARE on row 90 waits for a running statement that updated 100 rows",
     "waits|ok:0|1:0", "waits|ok:0|1:0"),
    # D: a running DELETE's kind is in the shared table, so the locker answers as heap does
    ("napdel", "FOR UPDATE waits for a statement still running that already deleted the row, and returns nothing once it commits",
     "waits|ok|0:-1", "waits|ok|0:-1"),
]
R1B = "INSERT INTO {t}_c SELECT g % 1500 + 1 FROM generate_series(1, 3000) g;"
ROW1400 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 1400"
ROW2500 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 2500"
R2W = "SELECT count(*) FROM (SELECT id FROM {t} WHERE id <= 1500 ORDER BY id FOR UPDATE) s;"
R2A1 = "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 1501 AND 2500 FOR UPDATE) s;"
R2B = "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1500 FOR UPDATE) s;"
R2A2 = "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 2501 AND 3000 FOR UPDATE) s;"
ESCK = "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id >= 1501 FOR KEY SHARE) s;"
SCEN = [
    ("r1", "a non-key UPDATE of a parent row does not wait while 5000 FK child inserts are open",
     "none|ok|1:5", "none|ok|1:5", "fk", "INSERT INTO {t}_c SELECT g % 3000 + 1 FROM generate_series(1, 5000) g;",
     "ROLLBACK", U1, {}),
    # R1's counterpart: an escalated KEY SHARE still blocks what heap's KEY SHARE blocks
    ("r1del", "past the budget, a DELETE of a parent its children reference waits, then fails (23503)",
     "waits|23503|1:0", "waits|23503|1:0", "fk", R1B, "COMMIT", "DELETE FROM {t} WHERE id = 1400;", {"row": ROW1400}),
    ("r1key", "past the budget, a key UPDATE of a parent its children reference waits, then fails (23503)",
     "waits|23503|1:0", "waits|23503|1:0", "fk", R1B, "COMMIT", "UPDATE {t} SET id = 9400 WHERE id = 1400;", {"row": ROW1400}),
    ("r1keyrb", "past the budget, a key UPDATE of a referenced parent waits for the children's insert, and goes through once it rolls back",
     "waits|ok|0:-1", "waits|ok|0:-1", "fk", R1B, "ROLLBACK", "UPDATE {t} SET id = 9400 WHERE id = 1400;", {"row": ROW1400}),
    ("r1free", "documented: past the budget, a DELETE of a parent no child references waits on pgcolumnar; heap does not wait",
     "none|ok|0:-1", "waits|ok|0:-1", "fk", R1B, "COMMIT", "DELETE FROM {t} WHERE id = 2500;", {"row": ROW2500}),
    # R2's writer side: rows past the budget are guarded only by the gate (section 4)
    ("r2upd", "past the budget, an UPDATE of a row an escalated FOR UPDATE holds waits for it",
     "waits|ok|1:5", "waits|ok|1:5", "", R2W, "COMMIT", "UPDATE {t} SET v = 5 WHERE id = 1400;", {"row": ROW1400}),
]
STEPS = [
    ("g1", "while one locker waits for a busy row, FOR NO KEY UPDATE of another row does not wait",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", False,
     [("b", f"{LK} FOR UPDATE;"), ("c&", f"{LK} FOR NO KEY UPDATE;"),
      ("a", "SELECT v FROM {t} WHERE id = 500 FOR NO KEY UPDATE;")]),
    ("g2", "while a locker waits for its row, the holder locks another row without a deadlock",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", True,
     [("b", f"{LK} FOR UPDATE;"), ("c&", f"{LK} FOR UPDATE;"), ("b", "SELECT v FROM {t} WHERE id = 500 FOR UPDATE;")]),
    ("r4", "documented: A updates row 1, B locks row 2, A waits for row 2, B updates row 3 of the same group: no deadlock on heap, 40P01 here",
     "a=ok b=ok c=ok", "deadlock: one session", True,
     [("a", U1), ("b", "SELECT v FROM {t} WHERE id = 2 FOR UPDATE;"), ("a&", "SELECT v FROM {t} WHERE id = 2 FOR UPDATE;"),
      ("b", "UPDATE {t} SET v = 5 WHERE id = 3;")]),
    ("ups", "documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here",
     "a=ok b=ok c=ok", "deadlock: one session", True,
     [("b", "UPDATE {t} SET v = 5 WHERE id = 2;"), ("a", f"{LK} FOR SHARE;"), ("b&", U1),
      ("a", "UPDATE {t} SET v = 6 WHERE id = 1;")]),
    ("esc", "documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here",
     "a=ok b=ok c=ok", "deadlock: one session", True,
     [("b", "SELECT v FROM {t} WHERE id = 3000 FOR UPDATE;"),
      ("c&", "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id >= 1500 FOR UPDATE) s;"), ("b", f"{LK} FOR UPDATE;")]),
    # R2 overlapping: A holds no gate lock below the budget, so B escalates without
    # waiting; A's next rows queue on B's gate. Under the upgrade design B deadlocks.
    ("r2", "documented: A locks 1000 rows, B locks 1500 others past the budget without waiting, A's next 500 wait for B, and both commit",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", True,
     {"heap": [("a", R2A1), ("b", R2B), ("a", R2A2)],
      "pgcolumnar": [("a", R2A1), ("b", R2B), ("a&", R2A2)]}),
    # #2095 review, finding 7: heap's writer never waits, so its control lets E wait instead.
    # Refused at E's gate, W takes its mark back and waits holding none (#2471 review, B3).
    ("escw", "a writer refused at an escalated FOR KEY SHARE's gate takes its mark back, so the escalator then locks the writer's row without a deadlock",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", True,
     {"heap": [("b", ESCK), ("c", "DELETE FROM {t} WHERE id = 1;"), ("b&", "SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE;")],
      "pgcolumnar": [("b", ESCK), ("c&", "DELETE FROM {t} WHERE id = 1;"), ("b", "SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE;")]}),
    # #2095 review, finding 5: the carried-record cache must follow the snapshot
    ("kc", "a DELETE in a transaction that already wrote the table waits for a FOR KEY SHARE that an UPDATE committed in between carried to the row",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", False,
     [("a", "DELETE FROM {t} WHERE id = 3000;"), ("b", "SELECT v FROM {t} WHERE id = 5 FOR KEY SHARE;"),
      ("c", "UPDATE {t} SET v = 7 WHERE id = 5; COMMIT; BEGIN;"), ("a&", "DELETE FROM {t} WHERE id = 5;")]),
    # #2095 step 4 review, finding 2: the follow must wait for an open delete or key update
    ("dfol", "FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then deleted it, and returns no row once it commits",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", False,
     [("b", "UPDATE {t} SET v = 5 WHERE id = 1;"), ("b", "DELETE FROM {t} WHERE id = 1;"),
      ("c&", "SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE;")]),
    ("kfol", "FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then changed its key, and returns no row once it commits",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", False,
     [("b", "UPDATE {t} SET v = 5 WHERE id = 1;"), ("b", "UPDATE {t} SET id = 9001 WHERE id = 1;"),
      ("c&", "SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE;")]),
    # #2095 step 4 review, finding 4
    ("capsub", "a DELETE waits for a FOR KEY SHARE taken inside a savepoint that stays open, after a committed non-key UPDATE carried it to the row",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", False,
     [("a", "SAVEPOINT s; SELECT v FROM {t} WHERE id = 5 FOR KEY SHARE;"), ("b", "UPDATE {t} SET v = 7 WHERE id = 5; COMMIT; BEGIN;"), ("c&", "DELETE FROM {t} WHERE id = 5;")]),
    # #2095 step 4 review, finding 4
    ("fwdany", "a DELETE waits for a FOR KEY SHARE taken after a writer updated the row, rolled a second update back to a savepoint and updated it again, then committed",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", False,
     [("b", "UPDATE {t} SET v = 5 WHERE id = 1; SAVEPOINT s; UPDATE {t} SET v = 6 WHERE id = 1; ROLLBACK TO s; UPDATE {t} SET v = 7 WHERE id = 1;"), ("a", "SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE;"), ("b", "COMMIT; BEGIN;"), ("c&", "DELETE FROM {t} WHERE id = 1;")]),
    # #2095 step 4 review, finding 4
    ("curcid", "a transaction that deleted another row, then updated a held row's non-key column, waits for the FOR KEY SHARE when it deletes its own new version",
     "a=ok b=ok c=ok", "a=ok b=ok c=ok", False,
     [("a", "SELECT v FROM {t} WHERE id = 5 FOR KEY SHARE;"), ("b", "DELETE FROM {t} WHERE id = 3000; UPDATE {t} SET v = 7 WHERE id = 5;"), ("b&", "DELETE FROM {t} WHERE id = 5;")]),
]


def _state(dsn, sql):
    """The SQLSTATE of the first error, or ok, as the shell's q_state()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
        return "ok"
    except psycopg.Error as exc:
        return rl1._err(exc)


def _bg(dsn, name, sql, out):
    """A writer on its own connection and thread, named rl_NAME -> (thread, pid box)."""
    box = {}

    def go():
        try:
            with psycopg.connect(dsn, autocommit=True, application_name=f"rl_{name}") as conn:
                box["pid"] = conn.info.backend_pid
                conn.execute("SET statement_timeout = '60s'")
                conn.execute("BEGIN")
                for st in sql:
                    conn.execute(st)
        except psycopg.Error as exc:
            out[name] = rl1._err(exc)
    th = threading.Thread(target=go, daemon=True)
    th.start()
    return th


def _asleep(dsn, name, seconds=15):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if rl1._read(dsn, f"SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rl_{name}' "
                          "AND wait_event = 'PgSleep'") == "1":
            return True
        time.sleep(0.05)
    return False


def _nap(dsn, t, am, row, asql, apre, lo=1, hi=100, writer=None):
    rl1._fresh(dsn, t, am)
    a = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    try:
        a.execute("SET statement_timeout = '30s'")
        if apre:
            a.execute(apre.format(t=t))
        errs = {}
        w = _bg(dsn, t, [(writer or SLEEPUP).format(t=t, lo=lo, hi=hi, s=4), "COMMIT" if apre else "ROLLBACK"], errs)
        if not _asleep(dsn, t):
            w.join(60)
            return f"the writer never slept: {errs.get(t, '')}"
        got = {}
        th = rl1._run_a(a, asql.format(t=t), got)
        wait = rl1._watch(watch, a.info.backend_pid, th)
        w.join(60)
        th.join(60)
        if apre:
            a.execute("ROLLBACK")
        out = got.get("a", "no outcome")
        if t in errs:
            out += f",the writer failed: {errs[t]}"
        return f"{wait}|{out}|{rl1._read(dsn, f'SELECT count(*) || chr(58) || coalesce(min(v), -1) FROM {t} WHERE id = {row}')}"
    finally:
        a.close()
        watch.close()


OVQ = "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()"
USAGE = {}


def _twowriters(dsn, t, am):
    """Y updates exactly 16 rows of one table in a sleeping statement, filling the
    16-entry table; X updates one row of another table in one. FOR SHARE NOWAIT on X's
    row -> its outcome. Two tables, so class 104 never makes X wait for Y."""
    rl1._fresh(dsn, f"{t}x", am)
    rl1._fresh(dsn, f"{t}y", am)
    errs = {}
    y = _bg(dsn, f"{t}y", [SLEEPUP.format(t=f"{t}y", lo=1, hi=16, s=6), "ROLLBACK"], errs)
    if not _asleep(dsn, f"{t}y"):
        y.join(60)
        return f"writer Y never slept: {errs.get(f'{t}y', '')}"
    used = rl1._read(dsn, "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")
    ov0 = rl1._read(dsn, OVQ)
    x = _bg(dsn, f"{t}x", [SLEEPUP.format(t=f"{t}x", lo=1, hi=1, s=4), "ROLLBACK"], errs)
    if not _asleep(dsn, f"{t}x"):
        x.join(60)
        y.join(60)
        return f"writer X never slept: {errs.get(f'{t}x', '')}"
    r = _state(dsn, f"SELECT v FROM {t}x WHERE id = 1 FOR SHARE NOWAIT")
    x.join(60)
    y.join(60)
    if am == "pgcolumnar":
        ov1 = rl1._read(dsn, OVQ)
        tail = "" if used else " (no usage function)"
        USAGE["tw"] = f"in use={used or 'none'} overflows={int(ov1 or 0) - int(ov0 or 0)}{tail}"
    return r


def _fulldead(dsn, t, am, op):
    """#2471 review, FULLDEADNORET, as the shell's fulldead. Y's 16 marks fill the table.
    B's UPDATE (op update) or DELETE (op delete) of row 1 of another table, with no unique
    index, passes its precheck and pauses at the 'publish' hold, while A's UPDATE of row 1
    commits. B's publish is refused, the table being full, and the liveness read after it
    finds row 1 gone: B takes its mark back unflushed and follows A's version, as heap's
    writer does. A B that flushed its mark anyway met A's committed one and raised 40001.
    On heap B runs at once and A follows it: both add 1, so the row is the same either way.
    -> "a:<A's outcome> b:<B's outcome>|<row 1>" """
    rl1._fresh(dsn, f"{t}x", am, "nokey")
    rl1._fresh(dsn, f"{t}y", am)
    errs = {}
    y = _bg(dsn, f"{t}y", [SLEEPUP.format(t=f"{t}y", lo=1, hi=16, s=30), "ROLLBACK"], errs)
    if not _asleep(dsn, f"{t}y"):
        y.join(60)
        return f"writer Y never slept: {errs.get(f'{t}y', '')}"
    ov0 = rl1._read(dsn, OVQ)
    bsql = (f"DELETE FROM {t}x WHERE id = 1" if op == "delete"
            else f"UPDATE {t}x SET v = v + 1 WHERE id = 1")
    b = _bg(dsn, f"{t}b", ["SET pgcolumnar.row_lock_hold_ms = 2000",
                           "SET pgcolumnar.row_lock_count_hold = 'publish'", bsql, "COMMIT"], errs)
    held = "no"
    for _ in range(200):
        if rl1._read(dsn, f"SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rl_{t}b' "
                          "AND wait_event_type = 'Extension'") == "1":
            held = "yes"
            break
        if not b.is_alive():
            break
        time.sleep(0.05)
    ao = _state(dsn, f"UPDATE {t}x SET v = v + 1 WHERE id = 1")
    b.join(60)
    bo = errs.get(f"{t}b", "ok")
    ov1 = rl1._read(dsn, OVQ)
    rl1._read(dsn, f"SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_{t}y'")
    y.join(60)
    if am == "pgcolumnar":
        tail = "" if ov1 else " (no usage function)"
        USAGE[f"fd_{op}"] = f"held={held} overflows={int(ov1 or 0) - int(ov0 or 0)}{tail}"
    row = rl1._read(dsn, f"SELECT count(*) || chr(58) || coalesce(min(v), -1) FROM {t}x WHERE id = 1")
    return f"a:{ao} b:{bo}|{row}"


def _fullwait(dsn, t):
    """#2760, as the shell's fullwait: the table is full. W's UPDATE of row 1, on a table
    with a primary key, holds the row's bucket and pauses at the 'publish' hold. D's DELETE
    of row 1 takes no bucket, flushes its mark and stays open. W meets the flushed mark and
    waits for D, and must hold no bucket then.
    -> "held=<W paused>|<W's wait>, <its buckets then>|<W's outcome>|<row 1 left>" """
    rl1._fresh(dsn, f"{t}x", "pgcolumnar")
    rl1._fresh(dsn, f"{t}y", "pgcolumnar")
    errs = {}
    y = _bg(dsn, f"{t}y", [SLEEPUP.format(t=f"{t}y", lo=1, hi=16, s=30), "ROLLBACK"], errs)
    if not _asleep(dsn, f"{t}y"):
        y.join(60)
        return f"writer Y never slept: {errs.get(f'{t}y', '')}"
    w = _bg(dsn, f"{t}w", ["SET pgcolumnar.row_lock_hold_ms = 2000",
                           "SET pgcolumnar.row_lock_count_hold = 'publish'",
                           f"UPDATE {t}x SET v = v + 1 WHERE id = 1", "COMMIT"], errs)
    held, wait = "no", "never waited for D"
    for _ in range(200):
        if rl1._read(dsn, "SELECT count(*) FROM pg_stat_activity s JOIN pg_locks l USING (pid) "
                          f"WHERE s.application_name = 'rl_{t}w' AND s.wait_event_type = 'Extension' "
                          "AND l.objsubid = 104 AND l.granted") == "1":
            held = "yes"
            break
        time.sleep(0.05)
    with psycopg.connect(dsn, autocommit=True) as d:
        d.execute("SET statement_timeout = '60s'")
        d.execute("BEGIN")
        d.execute(f"DELETE FROM {t}x WHERE id = 1")
        for _ in range(200):
            got = d.execute("SELECT l.locktype || ', ' || (SELECT count(*) FROM pg_locks x WHERE x.pid = l.pid "
                            "AND x.objsubid = 104 AND x.granted) FROM pg_locks l JOIN pg_stat_activity s USING (pid) "
                            f"WHERE s.application_name = 'rl_{t}w' AND NOT l.granted").fetchone()
            if got:
                wait = got[0]
                break
            time.sleep(0.05)
        d.execute("COMMIT")
    w.join(60)
    rl1._read(dsn, f"SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_{t}y'")
    y.join(60)
    left = rl1._read(dsn, f"SELECT count(*) FROM {t}x WHERE id = 1")
    return f"held={held}|{wait}|{errs.get(f'{t}w', 'ok')}|{left}"


def _fullcarry(dsn, t, am, op):
    """#2557, as the shell's fullcarry. A's FOR KEY SHARE on row 1 is carried to the row's new
    version by a committed non-key UPDATE. Y's 16 marks then fill the table, so the mark of
    D's DELETE (op delete) or key UPDATE (op key) goes to the catalog, and cannot be taken
    back. D must still wait for A. -> "d:<waits|none> <D's outcome>|<rows with key 1>" """
    rl1._fresh(dsn, f"{t}x", am)
    rl1._fresh(dsn, f"{t}y", am)
    a = psycopg.connect(dsn, autocommit=True)
    errs = {}
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("BEGIN")
        a.execute(f"SELECT v FROM {t}x WHERE id = 1 FOR KEY SHARE")
        rl1._one(dsn, f"UPDATE {t}x SET v = 5 WHERE id = 1")
        y = _bg(dsn, f"{t}y", [SLEEPUP.format(t=f"{t}y", lo=1, hi=16, s=30), "ROLLBACK"], errs)
        if not _asleep(dsn, f"{t}y"):
            y.join(60)
            return f"writer Y never slept: {errs.get(f'{t}y', '')}"
        ov0 = rl1._read(dsn, OVQ)
        d = _bg(dsn, f"{t}d", [f"DELETE FROM {t}x WHERE id = 1" if op == "delete"
                               else f"UPDATE {t}x SET id = 9001 WHERE id = 1", "COMMIT"], errs)
        dw = "none"
        for _ in range(200):
            if rl1._read(dsn, "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) "
                              f"WHERE s.application_name = 'rl_{t}d' AND NOT l.granted") != "0":
                dw = "waits"
                break
            if not d.is_alive():
                break
            time.sleep(0.05)
        ov1 = rl1._read(dsn, OVQ)
        a.execute("COMMIT")
        d.join(60)
        rl1._read(dsn, f"SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_{t}y'")
        y.join(60)
    finally:
        a.close()
    if am == "pgcolumnar":
        USAGE[f"fc_{op}"] = f"overflows={int(ov1 or 0) - int(ov0 or 0)}"
    row = rl1._read(dsn, f"SELECT count(*) FROM {t}x WHERE id = 1")
    return f"d:{dw} {errs.get(f'{t}d', 'ok')}|{row}"


def _keyshare(dsn, t, am):
    """W updates rows 1..100, not the key, in a sleeping statement; a inserts a child of
    row 1 meanwhile -> "<a's wait>|<a's outcome>|<orphans> orphans" """
    rl1._fresh(dsn, t, am, "fk")
    a = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    try:
        a.execute("SET statement_timeout = '30s'")
        errs = {}
        w = _bg(dsn, t, [SLEEPUP.format(t=t, lo=1, hi=100, s=4), "ROLLBACK"], errs)
        if not _asleep(dsn, t):
            w.join(60)
            return f"the writer never slept: {errs.get(t, '')}"
        got = {}
        th = rl1._run_a(a, f"INSERT INTO {t}_c VALUES (1)", got)
        wait = rl1._watch(watch, a.info.backend_pid, th)
        w.join(60)
        th.join(60)
        orphans = rl1._read(dsn, f"SELECT count(*) FROM {t}_c c LEFT JOIN {t} p ON p.id = c.pid WHERE p.id IS NULL")
        return f"{wait}|{got.get('a', 'no outcome')}|{orphans} orphans"
    finally:
        a.close()
        watch.close()


def _dirty(dsn, t, am):
    """B commits an update of row 1 at 0.7 s; a's READ COMMITTED FOR UPDATE, whose filter
    sleeps 2 s, began before that commit -> a's outcome"""
    rl1._fresh(dsn, t, am)
    errs = {}
    w = _bg(dsn, t, [f"UPDATE {t} SET v = 5 WHERE id = 1", "SELECT pg_sleep(0.7)", "COMMIT"], errs)
    if not _asleep(dsn, t):
        w.join(60)
        return f"the writer never slept: {errs.get(t, '')}"
    try:
        with psycopg.connect(dsn, autocommit=True) as a:
            out = rl1._outcome(a.execute(f"SELECT v FROM {t} WHERE id = 1 AND (SELECT pg_sleep(2)) IS NOT NULL FOR UPDATE"))
    except psycopg.Error as exc:
        out = rl1._err(exc)
    w.join(60)
    return out


def _subrb(dsn, t, am):
    """One statement updates row 1 in a block that raises, then sleeps 3 s; FOR SHARE
    NOWAIT on row 1 during the sleep -> its outcome"""
    rl1._fresh(dsn, t, am)
    errs = {}
    # the nested UPDATE fails itself, so it never reaches ExecutorEnd's flush
    w = _bg(dsn, t, [f"DO $$ DECLARE x int; BEGIN BEGIN UPDATE {t} SET v = 5 WHERE id = 1 RETURNING 1 / (v - v) INTO x; "
                     "EXCEPTION WHEN division_by_zero THEN NULL; END; PERFORM pg_sleep(3); END $$"], errs)
    if not _asleep(dsn, t):
        w.join(60)
        return f"the statement never slept: {errs.get(t, '')}"
    r = _state(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR SHARE NOWAIT")
    if am == "pgcolumnar":
        USAGE["sb"] = rl1._read(dsn, "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")
    w.join(60)
    return r


def _txn_state(dsn, sql):
    """sql in a transaction with a 2 s lock_timeout, rolled back -> its SQLSTATE, or ok"""
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute("SET LOCAL lock_timeout = '2s'")
            conn.execute(sql)
            conn.rollback()
        return "ok"
    except psycopg.Error as exc:
        return rl1._err(exc)


def _takeover(dsn, t, am):
    """#2095 review, finding 1, as the shell's takeover -> "B:<B's UPDATE>|L:<L's FOR UPDATE>|<row 1>" """
    rl1._fresh(dsn, t, am, "nokey")
    errs = {}
    w = _bg(dsn, t, [SLEEPUP.format(t=t, lo=1, hi=1, s=7), "COMMIT"], errs)
    if not _asleep(dsn, t):
        w.join(60)
        return f"the writer never slept: {errs.get(t, '')}"
    b = _txn_state(dsn, f"UPDATE {t} SET v = 2 WHERE id = 1")
    if am == "pgcolumnar":
        USAGE["to"] = rl1._read(dsn, "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")
    lk = _txn_state(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE")
    w.join(60)
    return f"B:{b}|L:{lk}|{rl1._read(dsn, f'SELECT count(*) || chr(58) || coalesce(min(v), -1) FROM {t} WHERE id = 1')}"


def _flushwait(dsn, t, am):
    """#2095 step 6, from index_only, as the shell's flushwait
    -> "wait:<a's wait event>|a:<rows a deleted or its SQLSTATE>|b:<b's second DELETE>|<rows 1 and 2 left>" """
    rl1._fresh(dsn, t, am)
    b = psycopg.connect(dsn)
    out = {}
    got = {}
    try:
        b.execute(f"DELETE FROM {t} WHERE id = 1")

        def go():
            try:
                with psycopg.connect(dsn, autocommit=True, application_name=f"rl_fw_{t}") as a:
                    a.execute("SET statement_timeout = '60s'")
                    a.execute("SET lock_timeout = '20s'")
                    got["a"] = str(a.execute(f"WITH d AS (DELETE FROM {t} WHERE id IN (1, 2) RETURNING 1) "
                                             "SELECT count(*) FROM d").fetchone()[0])
            except psycopg.Error as exc:
                got["a"] = rl1._err(exc)
        th = threading.Thread(target=go, daemon=True)
        th.start()
        w = "a never waited"
        for _ in range(200):
            if rl1._read(dsn, f"SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rl_fw_{t}' "
                              "AND wait_event_type = 'Lock'") == "1":
                w = rl1._read(dsn, f"SELECT wait_event FROM pg_stat_activity WHERE application_name = 'rl_fw_{t}'")
                break
            time.sleep(0.05)
        try:
            b.execute(f"DELETE FROM {t} WHERE id = 2")
            out["b"] = "ok"
        except psycopg.Error as exc:
            out["b"] = rl1._err(exc)
        b.rollback() if out["b"] != "ok" else b.commit()
        th.join(60)
        return f"wait:{w}|a:{got.get('a', 'no outcome')}|b:{out['b']}|{rl1._read(dsn, f'SELECT count(*) FROM {t} WHERE id IN (1, 2)')}"
    finally:
        b.close()


def _flushwait2(dsn, t, am):
    """#2095 step 6, the filter's cache, as the shell's flushwait2
    -> "wait:<a's wait after the gate>|a:<rows a deleted or its SQLSTATE>|<rows 1 and 2 left>" """
    rl1._fresh(dsn, t, am)
    gate = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn)
    got = {}
    try:
        gate.execute("SELECT pg_advisory_lock(2095606)")

        def go():
            try:
                with psycopg.connect(dsn, autocommit=True, application_name=f"rl_fx_{t}") as a:
                    a.execute("SET statement_timeout = '60s'")
                    a.execute("SET lock_timeout = '20s'")
                    got["a"] = str(a.execute(
                        f"WITH d AS (DELETE FROM {t} WHERE id IN (1, 2) AND "
                        "(id <> 2 OR pg_advisory_xact_lock(2095606)::text = '') RETURNING 1) "
                        "SELECT count(*) FROM d").fetchone()[0])
            except psycopg.Error as exc:
                got["a"] = rl1._err(exc)
        th = threading.Thread(target=go, daemon=True)
        th.start()
        for _ in range(200):
            if rl1._read(dsn, "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) "
                              f"WHERE s.application_name = 'rl_fx_{t}' AND NOT l.granted "
                              "AND l.locktype = 'advisory' AND l.objid = 2095606") == "1":
                break
            time.sleep(0.05)
        b.execute(f"DELETE FROM {t} WHERE id = 2")
        gate.execute("SELECT pg_advisory_unlock(2095606)")
        w = "a never waited after the gate"
        for _ in range(200):
            r = rl1._read(dsn, "SELECT l.locktype FROM pg_locks l JOIN pg_stat_activity s USING (pid) "
                               f"WHERE s.application_name = 'rl_fx_{t}' AND NOT l.granted "
                               "AND NOT (l.locktype = 'advisory' AND l.objid = 2095606)")
            if r:
                w = r
                break
            time.sleep(0.05)
        b.commit()
        th.join(60)
        return f"wait:{w}|a:{got.get('a', 'no outcome')}|{rl1._read(dsn, f'SELECT count(*) FROM {t} WHERE id IN (1, 2)')}"
    finally:
        b.close()
        gate.close()


def _pubfirst(dsn, t, hold):
    """#2095 review, finding 3, as the shell's pubfirst -> entries in use once W, paused at the
    'test' hold after its publish and before its test, has one in use (hold), or once W waits
    for b's FOR SHARE on a lock: refused by b's lock, W takes its mark back and waits holding
    none (#2471 review, B3). The hold also pauses W in its unique serialization, before the
    publish, so the read waits for the entry rather than for the pause."""
    rl1._fresh(dsn, t, "pgcolumnar")
    b = psycopg.connect(dsn)
    try:
        b.execute(f"SELECT v FROM {t} WHERE id = 1 FOR SHARE")
        errs = {}
        pre = (["SET pgcolumnar.row_lock_hold_ms = 3000", "SET pgcolumnar.row_lock_count_hold = 'test'"]
               if hold else [])
        w = _bg(dsn, f"pw_{t}", pre + [f"UPDATE {t} SET v = 5 WHERE id = 1", "COMMIT"], errs)
        mark = "on" if hold else "off"
        for _ in range(200):
            if rl1._read(dsn, "SELECT count(*) FROM pg_stat_activity s "
                              f"WHERE s.application_name = 'rl_pw_{t}' "
                              f"AND (('{mark}' = 'on' AND (SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()) > 0) "
                              "OR EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = s.pid AND NOT l.granted))") not in ("", "0"):
                break
            time.sleep(0.05)
        used = rl1._read(dsn, "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")
        b.rollback()
        w.join(60)
        return used
    finally:
        b.close()


def _escks(dsn, t, am):
    """#2095 review, finding 4, as the shell's escks -> the DELETE's outcome"""
    rl1._fresh(dsn, t, am)
    b = psycopg.connect(dsn)
    try:
        b.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1500 FOR KEY SHARE) s")
        r = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 1400")
        b.rollback()
        return r
    finally:
        b.close()


def _k1prep(dsn, t, am):
    """#2095 step 4 review, finding 1, as the shell's k1prep -> "D:<D's DELETE>|<row 5's count>" """
    rl1._fresh(dsn, t, am)
    rl1._quiet(dsn, f"BEGIN; SELECT v FROM {t} WHERE id = 5 FOR KEY SHARE; PREPARE TRANSACTION 'rl_kp_{am}';")
    rl1._quiet(dsn, f"UPDATE {t} SET v = 7 WHERE id = 5")
    d = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 5")
    rl1._quiet(dsn, f"ROLLBACK PREPARED 'rl_kp_{am}'")
    return f"D:{d}|{rl1._read(dsn, f'SELECT count(*) FROM {t} WHERE id = 5')}"


def _prune(dsn, t):
    """#2095 step 4 review, finding 5, as the shell's prune"""
    rl1._fresh(dsn, t, "pgcolumnar")
    cnt = (f"SELECT (SELECT count(*) FROM pgcolumnar.row_lock_record WHERE storage_id = pgcolumnar.get_storage_id('{t}'))"
           f" || ',' || (SELECT count(*) FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('{t}'))")
    a = psycopg.connect(dsn)
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 5 FOR KEY SHARE")
        rl1._quiet(dsn, f"UPDATE {t} SET v = 7 WHERE id = 5")
        rl1._quiet(dsn, f"UPDATE {t} SET v = 1 WHERE id BETWEEN 100 AND 110")
        before = rl1._read(dsn, cnt)
        rl1._quiet(dsn, f"VACUUM {t}")
        during = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 5")
        a.rollback()
    finally:
        a.close()
    rl1._quiet(dsn, f"VACUUM {t}")
    ok = "no" if before in ("", None) or before.startswith("0,") or before.endswith(",0") else "yes"
    return f"before:{ok} during:{during} after:{rl1._read(dsn, cnt)}"


def _vcoal(dsn, t):
    """#2095 step 4 recheck, new finding 1, as the shell's vcoal"""
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {t}")
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"CREATE TABLE {t} (id int, v int) USING pgcolumnar")
        c.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 1000) g")
        c.execute(f"UPDATE {t} SET v = 1")
        c.execute("SET pgcolumnar.reclaim_coalesce = off")
        try:
            c.execute(f"VACUUM {t}")
            out = "ok"
        except psycopg.Error as exc:
            out = rl1._err(exc)
    n = rl1._read(dsn, f"SELECT count(*) FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('{t}')")
    return f"vacuum:{out} pointers:{n}"


def _skipfol(dsn, t):
    """new finding 2, as the shell's skipfol -> "D:<D's DELETE>" """
    rl1._fresh(dsn, t, "pgcolumnar")
    b = psycopg.connect(dsn)
    a = psycopg.connect(dsn)
    try:
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("SAVEPOINT s")
        b.execute(f"DELETE FROM {t} WHERE id = 1")
        a.execute(f"SELECT count(*) FROM (SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE SKIP LOCKED) s")
        b.execute("ROLLBACK TO s")
        b.commit()
        d = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.rollback()
        return f"D:{d}"
    finally:
        a.close()
        b.close()


def _busyhop(dsn, t):
    """step 4 recheck, NOHOPREL, as the shell's busyhop -> "D:<D's DELETE>" """
    rl1._fresh(dsn, t, "pgcolumnar")
    b = psycopg.connect(dsn)
    a = psycopg.connect(dsn)
    try:
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("SAVEPOINT s")
        b.execute(f"UPDATE {t} SET v = 6 WHERE id = 1")
        b.execute(f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE")
        a.execute(f"SELECT count(*) FROM (SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE SKIP LOCKED) s")
        b.execute("ROLLBACK TO s")
        b.commit()
        d = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.rollback()
        return f"D:{d}"
    finally:
        a.close()
        b.close()


def _ptrprune(dsn, t):
    """new finding 3, as the shell's ptrprune -> "pointers:<rows after VACUUM> D:<D's DELETE>" """
    rl1._fresh(dsn, t, "pgcolumnar")
    b = psycopg.connect(dsn)
    a = psycopg.connect(dsn)
    try:
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute(f"SELECT count(*) FROM {t}")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        done = threading.Event()

        def lock():
            try:
                a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE")
            except psycopg.Error:
                pass
            done.set()
        th = threading.Thread(target=lock, daemon=True)
        th.start()
        time.sleep(1)
        b.commit()
        rl1._quiet(dsn, f"VACUUM {t}")
        p = rl1._read(dsn, f"SELECT count(*) FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('{t}')")
        th.join(60)
        d = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.rollback()
        return f"pointers:{p} D:{d}"
    finally:
        a.close()
        b.close()


def _ptrcap(dsn, t, am):
    """#2095 step 4 review, finding 4, as the shell's ptrcap -> "D:<D's DELETE>" """
    rl1._fresh(dsn, t, am, "nokey")
    errs = {}
    w = _bg(dsn, f"pc_{t}", ["SET pgcolumnar.row_lock_hold_ms = 3000",
                             f"UPDATE {t} SET v = 7 WHERE id = 5", "COMMIT"], errs)
    time.sleep(1)
    a = psycopg.connect(dsn)
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 5 FOR KEY SHARE")
        w.join(60)
        d = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 5")
        a.rollback()
        return f"D:{d}"
    finally:
        a.close()


def _held(dsn, pid, seconds=15):
    """True once backend pid pauses at a pgcolumnar hold point, as the shell's held()."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if rl1._read(dsn, f"SELECT count(*) FROM pg_stat_activity WHERE pid = {pid} "
                          "AND wait_event_type = 'Extension'") == "1":
            return True
        time.sleep(0.05)
    return False


def _waits(dsn, pid, seconds=20):
    """True once backend pid has an ungranted lock, as the shell's observe()."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if rl1._read(dsn, f"SELECT count(*) FROM pg_locks WHERE pid = {pid} AND NOT granted") not in ("", "0"):
            return True
        time.sleep(0.05)
    return False


def _run(conn, sql, out, key):
    """sql on conn in a thread -> the thread; out[key] is its outcome, as the shell's since()."""
    def go():
        try:
            out[key] = rl1._outcome(conn.execute(sql))
        except psycopg.Error as exc:
            out[key] = rl1._err(exc)
    th = threading.Thread(target=go, daemon=True)
    th.start()
    return th


PAUSE = ("CREATE OR REPLACE FUNCTION rl_pause() RETURNS int LANGUAGE plpgsql VOLATILE AS "
         "$$ BEGIN PERFORM pg_advisory_lock(4545); PERFORM pg_advisory_unlock(4545); RETURN 0; END $$")


def _transient(dsn, t, am, whold, wms, lms):
    """#2545, as the shell's transient: L's FOR UPDATE holds row 1's tag while W's non-key
    UPDATE reads its holders; W commits, D locks and deletes the new version, L follows.
    c's FOR KEY SHARE on row 500 keeps a row lock of the table held, so W reads the holders.
    -> "D:<D's DELETE>|L:<L's FOR UPDATE>|<row 1's count>" """
    rl1._fresh(dsn, t, am, "nokey")
    rl1._one(dsn, PAUSE)
    lsql = f"SELECT count(*) FROM (SELECT v FROM {t} WHERE id = 1 AND rl_pause() = 0 FOR UPDATE) s"
    errs, got, r = {}, {}, ""
    a, b, c = (psycopg.connect(dsn, autocommit=True) for _ in range(3))
    try:
        for s in (a, b, c):
            s.execute("SET statement_timeout = '30s'")
        c.execute("BEGIN")
        c.execute(f"SELECT v FROM {t} WHERE id = 500 FOR KEY SHARE")
        if am == "heap":
            c.execute("SELECT pg_advisory_xact_lock(4545)")
            a.execute("BEGIN")
            la = _run(a, lsql, got, "L")
            if not _waits(dsn, a.info.backend_pid):
                r += ",L did not wait"
            w = _bg(dsn, f"tr_{t}", [f"UPDATE {t} SET v = 7 WHERE id = 1", "COMMIT"], errs)
        else:
            w = _bg(dsn, f"tr_{t}", [f"SET pgcolumnar.row_lock_hold_ms = {wms}",
                                     f"SET pgcolumnar.row_lock_count_hold = '{whold}'",
                                     f"UPDATE {t} SET v = 7 WHERE id = 1", "COMMIT"], errs)
            deadline = time.monotonic() + 15
            pid = rl1._read(dsn, f"SELECT pid FROM pg_stat_activity WHERE application_name = 'rl_tr_{t}'")
            while not pid and time.monotonic() < deadline:
                time.sleep(0.05)
                pid = rl1._read(dsn, f"SELECT pid FROM pg_stat_activity WHERE application_name = 'rl_tr_{t}'")
            if not pid or not _held(dsn, pid):
                r += ",W never paused"
            a.execute(f"SET pgcolumnar.row_lock_hold_ms = {lms}")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'locker'")
            a.execute("BEGIN")
            la = _run(a, lsql, got, "L")
            if not _held(dsn, a.info.backend_pid):
                r += ",L never paused"
        w.join(60)
        if f"tr_{t}" in errs:
            r += f",W failed: {errs[f'tr_{t}']}"
        b.execute("BEGIN")
        b.execute(f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE")
        if am == "heap":
            c.execute("COMMIT")
        try:
            d = rl1._outcome(b.execute(f"WITH d AS (DELETE FROM {t} WHERE id = 1 RETURNING 1) SELECT count(*) FROM d"))
        except psycopg.Error as exc:
            d = rl1._err(exc)
        try:
            b.execute("COMMIT")
        except psycopg.Error:
            pass
        la.join(60)
        if la.is_alive():
            r += ",L never finished"
        try:
            a.execute("ROLLBACK")
        except psycopg.Error:
            pass
        if am != "heap":
            c.execute("COMMIT")
        return f"D:{d}|L:{got.get('L', '')}|{rl1._read(dsn, f'SELECT count(*) FROM {t} WHERE id = 1')}{r}"
    finally:
        for s in (a, b, c):
            s.close()


def _mixedcap(dsn, t, am):
    """#2545, as the shell's mixedcap: X holds FOR KEY SHARE on row 1 and asks for FOR
    UPDATE while W's non-key UPDATE is paused before its capture. The capture must still
    carry X. -> "D:<D's DELETE>|X:<X's FOR UPDATE>|<row 1's count>" """
    rl1._fresh(dsn, t, am, "nokey")
    xsql = f"SELECT count(*) FROM (SELECT v FROM {t} WHERE id = 1 FOR UPDATE) s"
    errs, got, r = {}, {}, ""
    a = psycopg.connect(dsn, autocommit=True)
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("BEGIN")
        a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE")
        if am == "heap":
            w = _bg(dsn, f"mc_{t}", [f"UPDATE {t} SET v = 7 WHERE id = 1", "COMMIT"], errs)
            w.join(60)
            d = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 1")
            xa = _run(a, xsql, got, "X")
        else:
            w = _bg(dsn, f"mc_{t}", ["SET pgcolumnar.row_lock_hold_ms = 1000",
                                     "SET pgcolumnar.row_lock_count_hold = 'pointer'",
                                     f"UPDATE {t} SET v = 7 WHERE id = 1", "COMMIT"], errs)
            deadline = time.monotonic() + 15
            pid = rl1._read(dsn, f"SELECT pid FROM pg_stat_activity WHERE application_name = 'rl_mc_{t}'")
            while not pid and time.monotonic() < deadline:
                time.sleep(0.05)
                pid = rl1._read(dsn, f"SELECT pid FROM pg_stat_activity WHERE application_name = 'rl_mc_{t}'")
            if not pid or not _held(dsn, pid):
                r += ",W never paused"
            a.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'locker'")
            xa = _run(a, xsql, got, "X")
            if not _held(dsn, a.info.backend_pid):
                r += ",X never paused"
            w.join(60)
            d = _txn_state(dsn, f"DELETE FROM {t} WHERE id = 1")
        if f"mc_{t}" in errs:
            r += f",W failed: {errs[f'mc_{t}']}"
        xa.join(60)
        if xa.is_alive():
            r += ",X never finished"
        a.execute("ROLLBACK")
        return f"D:{d}|X:{got.get('X', '')}|{rl1._read(dsn, f'SELECT count(*) FROM {t} WHERE id = 1')}{r}"
    finally:
        a.close()


def _vfull(dsn, t, am, st="UPDATE"):
    """#2552 review, as the shell's vfull: W's non-key UPDATE waits for L to give row 1's
    tag back while its statement holds AccessShareLock on pgcolumnar.row_group. L, after its
    tag, opens that catalog, and V's VACUUM FULL of it queues behind W, then L behind V. A
    wait the lock manager cannot see leaves the cycle to W's statement_timeout. On heap, L
    locks row 1 first and W's UPDATE, which reads row_group, waits for it in the lock
    manager; the detector puts L ahead of V. W is bounded at 15 s, L and V at 25 s. st is
    L's lock, UPDATE or SHARE: a FOR SHARE holds the tag in a mode a KeyShare request does
    not conflict with, so only a wait in NoKeyExclusive is one W really waits in
    (KEYSHAREWAIT). -> "W:<W> L:<L> V:<V>", each ok or its SQLSTATE"""
    rl1._fresh(dsn, t, am, "nokey")
    got, r = {}, ""
    a, c = (psycopg.connect(dsn, autocommit=True) for _ in range(2))
    w = psycopg.connect(dsn, autocommit=True, application_name=f"rl_vw_{t}")
    v = psycopg.connect(dsn, autocommit=True, application_name=f"rl_vv_{t}")
    try:
        w.execute("SET statement_timeout = '15s'")
        for s in (a, v):
            s.execute("SET statement_timeout = '25s'")
        c.execute("BEGIN")
        c.execute(f"SELECT v FROM {t} WHERE id = 500 FOR KEY SHARE")
        if am == "heap":
            a.execute("BEGIN")
            a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR {st}")
            wt = _run(w, f"UPDATE {t} SET v = 7 WHERE id = 1 AND (SELECT count(*) FROM pgcolumnar.row_group) >= 0", got, "W")
            if not _waits(dsn, w.info.backend_pid):
                r += ",W did not wait"
            vt = _run(v, "VACUUM FULL pgcolumnar.row_group", got, "V")
            if not _waits(dsn, v.info.backend_pid):
                r += ",V did not wait"
            la = _run(a, "SELECT count(*) >= 0 FROM pgcolumnar.row_group", got, "L")
        else:
            w.execute("SET pgcolumnar.row_lock_hold_ms = 1000")
            w.execute("SET pgcolumnar.row_lock_count_hold = 'pointer'")
            wt = _run(w, f"UPDATE {t} SET v = 7 WHERE id = 1", got, "W")
            if not _held(dsn, w.info.backend_pid):
                r += ",W never paused"
            a.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'locker'")
            a.execute("BEGIN")
            la = _run(a, f"SELECT count(*) FROM (SELECT v FROM {t} WHERE id = 1 FOR {st}) s", got, "L")
            if not _held(dsn, a.info.backend_pid):
                r += ",L never paused"
            vt = _run(v, "VACUUM FULL pgcolumnar.row_group", got, "V")
            if not _waits(dsn, v.info.backend_pid):
                r += ",V did not wait"
        la.join(60)
        if la.is_alive():
            r += ",L never finished"
        try:
            a.execute("ROLLBACK")
        except psycopg.Error:
            pass
        wt.join(60)
        c.execute("COMMIT")
        vt.join(60)
        if wt.is_alive() or vt.is_alive():
            r += ",W or V never finished"
        return " ".join(f"{k}:{got.get(k, '').split(':')[0]}" for k in "WLV") + r
    finally:
        for s in (a, c, w, v):
            s.close()


def _skiprel(dsn, t, am):
    """A writer holds row 1; b's SKIP LOCKED over rows 1..3 passes it and stays open; the
    writer rolls back; NOWAIT on row 1 -> "skipped=<b's count> after=<the NOWAIT's outcome>" """
    rl1._fresh(dsn, t, am)
    errs = {}
    w = _bg(dsn, t, [f"UPDATE {t} SET v = 5 WHERE id = 1", "SELECT pg_sleep(2)", "ROLLBACK"], errs)
    if not _asleep(dsn, t):
        w.join(60)
        return f"the writer never slept: {errs.get(t, '')}"
    with psycopg.connect(dsn, autocommit=True) as b:
        b.execute("SET statement_timeout = '30s'")
        b.execute("BEGIN")
        try:
            bo = rl1._outcome(b.execute(f"SELECT count(*) FROM (SELECT id FROM {t} WHERE id <= 3 FOR UPDATE SKIP LOCKED) s"))
        except psycopg.Error as exc:
            bo = rl1._err(exc)
        w.join(60)
        r = _state(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE NOWAIT")
        b.execute("ROLLBACK")
    return f"skipped={bo} after={r}"


def _stmtflush(dsn):
    """A statement's marks leave the table once flushed, in its open transaction ->
    "in use=<entries> nowait=<FOR SHARE NOWAIT's outcome>" """
    t = "sf_p"
    rl1._fresh(dsn, t, "pgcolumnar")
    errs = {}
    w = _bg(dsn, "sf", [f"UPDATE {t} SET v = 5 WHERE id BETWEEN 1 AND 5", "SELECT pg_sleep(3)", "ROLLBACK"], errs)
    _asleep(dsn, "sf")
    used = rl1._read(dsn, "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")
    nw = _state(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR SHARE NOWAIT")
    w.join(60)
    return f"in use={used or 'none'} nowait={nw}"


def _esc_rw(dsn, t, am):
    """b holds FOR UPDATE on rows 1..1500, past the budget; then the rewrite runs with a
    10 s timeout -> "<rewrite's result, or its SQLSTATE>|<b's outcome>" """
    rl1._fresh(dsn, t, am)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 1 AND 10 OR id BETWEEN 2001 AND 2010")
    with psycopg.connect(dsn, autocommit=True) as b:
        b.execute("SET statement_timeout = '30s'")
        b.execute("BEGIN")
        try:
            bout = rl1._outcome(b.execute(R2B.format(t=t)))
        except psycopg.Error as exc:
            bout = rl1._err(exc)
        try:
            with psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=10s") as c:
                g = str(c.execute(f"SELECT rl_rewrite('{t}')").fetchone()[0])
        except psycopg.Error as exc:
            g = rl1._err(exc)
        b.execute("ROLLBACK")
    return f"{g}|{bout}"


def _sweeps(dsn):
    """a DELETE of 1000 rows through 16 places (#2597) -> its overflow flushes and its sweeps"""
    q = ("SELECT overflow_flushes, split_part(debug_row_mark_cost(), '|', 4)::bigint "
         "FROM pgcolumnar.row_lock_mark_usage()")
    try:
        rl1._one(dsn, "CREATE FUNCTION debug_row_mark_cost() RETURNS text AS 'pgcolumnar', 'pgcolumnar_debug_row_mark_cost' LANGUAGE C")
        rl1._fresh(dsn, "rc_sw", "pgcolumnar")
        with psycopg.connect(dsn, autocommit=True) as conn:
            o0, s0 = conn.execute(q).fetchone()
            conn.execute("DELETE FROM rc_sw WHERE id <= 1000")
            o1, s1 = conn.execute(q).fetchone()
    except psycopg.Error as exc:
        return f"no: {rl1._err(exc)}"
    o, s = o1 - o0, s1 - s0
    return "yes" if o >= 50 and s < 10 else f"no: {o} overflows, {s} sweeps"


def _parts_fresh(conn, t, am):
    conn.execute(f"DROP TABLE IF EXISTS {t}")
    conn.execute(f"CREATE TABLE {t} (id int, v int) PARTITION BY RANGE (id)")
    for i in range(4):
        conn.execute(f"CREATE TABLE {t}_{i + 1} PARTITION OF {t} "
                     f"FOR VALUES FROM ({i * 100 + 1}) TO ({i * 100 + 101}) USING {am}")
    conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 400) g")


def _parts(dsn):
    """one statement writes 100 rows of each of 4 tables through 16 places (#2619)
    -> how often each finds no place, and the rows after it"""
    out = {}
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            _parts_fresh(conn, "pt_p", "pgcolumnar")
            for key, stmt, after in (
                    ("update", "UPDATE pt_p SET v = 1",
                     "SELECT count(*) || ' ' || count(DISTINCT id) || ' ' || sum(v) FROM pt_p"),
                    ("delete", "DELETE FROM pt_p", "SELECT count(*)::text FROM pt_p")):
                o0 = conn.execute(OVQ).fetchone()[0]
                conn.execute(stmt)
                d = conn.execute(OVQ).fetchone()[0] - o0
                out[key] = "10 to 40" if 10 <= d <= 40 else str(d)
                out[key + "_rows"] = conn.execute(after).fetchone()[0]
    except psycopg.Error as exc:
        for key in ("update", "update_rows", "delete", "delete_rows"):
            out.setdefault(key, query_error(rl1._err(exc)))
    return out


def _partsub(dsn, t, am):
    """a block inside a DELETE over partitions fills the mark table and fails (#2619)"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            _parts_fresh(conn, t, am)
            conn.execute(f"DROP TABLE IF EXISTS {t}_in")
            conn.execute(f"CREATE TABLE {t}_in (id int, v int) USING {am}")
            conn.execute(f"INSERT INTO {t}_in SELECT g, 0 FROM generate_series(1, 100) g")
            conn.execute(f"""CREATE OR REPLACE FUNCTION {t}_f(i int) RETURNS bool LANGUAGE plpgsql AS $$
                BEGIN
                  IF i = 210 THEN
                    BEGIN
                      DELETE FROM {t}_in;
                      RAISE EXCEPTION 'undo';
                    EXCEPTION WHEN raise_exception THEN NULL;
                    END;
                  END IF;
                  RETURN true;
                END $$""")
            conn.execute(f"DELETE FROM {t} WHERE id <= 300 AND {t}_f(id)")
            return conn.execute(f"SELECT count(*) || ' ' || min(id) || ' in=' || "
                                f"(SELECT count(*) FROM {t}_in) FROM {t}").fetchone()[0]
    except psycopg.Error as exc:
        return rl1._err(exc)


def _partheld(dsn, inner):
    """a block at the third partition's first row commits (#2626 review)
    -> the places in use after the DELETE, before its commit, then the rows"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            _parts_fresh(conn, "ph_p", "pgcolumnar")
            conn.execute("DROP TABLE IF EXISTS ph_in, ph_ran")
            conn.execute("CREATE TABLE ph_in (id int, v int) USING pgcolumnar")
            conn.execute("INSERT INTO ph_in SELECT g, 0 FROM generate_series(1, 100) g")
            conn.execute("CREATE TABLE ph_ran (i int)")
            conn.execute(f"""CREATE OR REPLACE FUNCTION ph_f(i int) RETURNS bool LANGUAGE plpgsql AS $$
                BEGIN
                  IF i = 201 THEN
                    BEGIN
                      {inner};
                      INSERT INTO ph_ran VALUES (i);
                    EXCEPTION WHEN division_by_zero THEN NULL;
                    END;
                  END IF;
                  RETURN true;
                END $$""")
            conn.execute("BEGIN")
            conn.execute("DELETE FROM ph_p WHERE id <= 300 AND ph_f(id)")
            got = conn.execute("SELECT 'in use=' || entries_in_use || ' ran=' || (SELECT count(*) FROM ph_ran) "
                               "|| ' left=' || (SELECT count(*) || ' ' || min(id) FROM ph_p) "
                               "FROM pgcolumnar.row_lock_mark_usage()").fetchone()[0]
            conn.execute("COMMIT")
            return got
    except psycopg.Error as exc:
        return query_error(rl1._err(exc))


def _reclaim(dsn):
    t = "rc_p"
    rl1._fresh(dsn, t, "pgcolumnar")
    usage = "SELECT {c} FROM pgcolumnar.row_lock_mark_usage()"
    ov0 = rl1._read(dsn, usage.format(c="overflow_flushes"))
    errs = {}
    w1 = _bg(dsn, "r1", [SLEEPUP.format(t=t, lo=1, hi=10, s=30), "ROLLBACK"], errs)
    _asleep(dsn, "r1")
    rl1._read(dsn, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_r1'")
    w1.join(60)
    USAGE["r1"] = rl1._read(dsn, "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")
    w2 = _bg(dsn, "r2", [SLEEPUP.format(t=t, lo=1001, hi=1010, s=3), "ROLLBACK"], errs)
    _asleep(dsn, "r2")
    used = rl1._read(dsn, usage.format(c="entries_in_use"))
    w2.join(60)
    ov1 = rl1._read(dsn, usage.format(c="overflow_flushes"))
    tail = " (no usage function)" if ov1 == "" else ""
    return f"in use={used or 'none'} overflows={int(ov1 or 0) - int(ov0 or 0)}{tail}"


def _wide(dsn, am):
    t = f"wide_{am[0]}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {t} CASCADE")
        conn.execute(f"CREATE TABLE {t} (id int, v int) PARTITION BY RANGE (id)")
        for i in range(64):
            conn.execute(f"CREATE TABLE {t}_{i} PARTITION OF {t} FOR VALUES FROM ({i * 20000}) TO ({(i + 1) * 20000}) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}_{i}', stripe_row_limit => 1000)")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(0, 1279999) g")
    try:
        with psycopg.connect(dsn) as conn:
            row = conn.execute(f"SELECT count(*), (SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid()) "
                               f"FROM (SELECT 1 FROM {t} FOR UPDATE) s").fetchone()
            conn.rollback()
    except psycopg.Error as exc:
        return rl1._err(exc)
    if row[0] != 1280000:
        return f"{row[0]} {row[1]}"
    return "1280000 within 1500" if row[1] <= 1500 else f"{row[0]} {row[1]}"


def _steps(dsn, t, am, steps):
    """-> "a=<outcome> b=<outcome> c=<outcome>", each the first SQLSTATE or ok, after
    every session commits; "<s> did not wait;" before it for a blocking step that didn't."""
    rl1._fresh(dsn, t, am)
    conns = {s: psycopg.connect(dsn, autocommit=True) for s in "abc"}
    watch = psycopg.connect(dsn, autocommit=True)
    first, threads, note = {}, {}, ""

    def run(s, sql):
        try:
            conns[s].execute(sql)
        except psycopg.Error as exc:
            first.setdefault(s, rl1._err(exc))
    try:
        for s in "abc":
            conns[s].execute("SET statement_timeout = '30s'")
            conns[s].execute("BEGIN")
        for who, sql in steps:
            s = who.rstrip("&")
            if who.endswith("&"):
                th = threading.Thread(target=run, args=(s, sql.format(t=t)), daemon=True)
                th.start()
                threads[s] = th
                if rl1._watch(watch, conns[s].info.backend_pid, th) != "waits":
                    note += f"{s} did not wait; "
            else:
                run(s, sql.format(t=t))
        for s in "abc":
            if s not in threads or not threads[s].is_alive():
                run(s, "COMMIT")
        for s, th in threads.items():
            th.join(60)
            if th.is_alive():
                note += f"{s} never finished; "
            else:
                run(s, "COMMIT")
        return note + " ".join(f"{s}={first.get(s, 'ok')}" for s in "abc")
    finally:
        for s, conn in conns.items():
            if s not in threads or not threads[s].is_alive():
                conn.close()
        watch.close()


def _hot(dsn, am):
    t = f"hot_{am[0]}"
    rl1._fresh(dsn, t, am)

    def work(i):
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("SET statement_timeout = '60s'")
                conn.execute(f"CALL rl_hot('{t}', {i})")
        except psycopg.Error:
            pass
    ths = [threading.Thread(target=work, args=(i,), daemon=True) for i in range(1, 9)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(90)
    return rl1._read(dsn, f"SELECT CASE WHEN count(*) = 8 THEN round(max(max_ms))::text "
                          f"ELSE count(*) || ' of 8 workers finished' END FROM rl_hot_out WHERE t = '{t}'")


def _crashes(cluster):
    return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")


@pytest.fixture(scope="module")
def rlc(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-rlconc-"))
    work.chmod(0o777)
    datadir = work / "data"
    datadir.mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "rlconc", datadir, pick_port(44))
    r = {}
    try:
        cluster.initdb()
        with open(datadir / "postgresql.conf", "a") as fh:
            fh.write("pgcolumnar.row_lock_marks=16\ndeadlock_timeout=200ms\n")
        cluster.start()
        dsn = cluster.dsn()
        before = _crashes(cluster)
        rl1._one(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(rl1.FUNCS)
            conn.execute(HOT)
        r["buckets"] = rl1._read(dsn, "SHOW pgcolumnar.row_lock_buckets")
        r["marks"] = rl1._read(dsn, "SELECT current_setting('pgcolumnar.row_lock_marks', true)")
        r["marks_min"] = rl1._read(dsn, "SELECT coalesce((SELECT min_val FROM pg_settings "
                                        "WHERE name = 'pgcolumnar.row_lock_marks'), 'no setting')")
        ovq = "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()"
        for key, _n, _eh, _ec in NAP:
            writer = None
            if key == "nap1":
                row, asql, apre = 1, f"{LK} FOR SHARE;", RR
            elif key == "napdel":
                row, asql, apre, writer = 1, f"{LK} FOR UPDATE;", "BEGIN", SLEEPDEL
            else:
                row, asql, apre = 90, "SELECT v FROM {t} WHERE id = 90 FOR SHARE;", ""
            ov0 = rl1._read(dsn, ovq)
            for am in ("heap", "pgcolumnar"):
                r[(key, am)] = _nap(dsn, f"{key}_{am[0]}", am, row, asql, apre, writer=writer)
            if key == "nap90":
                ov1 = rl1._read(dsn, ovq)
                d = int(ov1 or 0) - int(ov0 or 0)
                r["overflowed"] = "no usage function" if ov1 == "" else ("at least 1" if d >= 1 else f"{d} overflow flushes")
        for am in ("heap", "pgcolumnar"):
            r[("two", am)] = _twowriters(dsn, f"tw_{am[0]}", am)
        r["tw_usage"] = USAGE.get("tw", "not measured")
        for op in ("update", "delete"):
            for am in ("heap", "pgcolumnar"):
                r[("fulldead_" + op, am)] = _fulldead(dsn, f"fd{op[0]}_{am[0]}", am, op)
        r["fullwait"] = _fullwait(dsn, "fq")
        r["fd_usage"] = " ".join(f"{op}:{USAGE.get('fd_' + op, 'not measured')}" for op in ("update", "delete"))
        for op in ("delete", "key"):
            for am in ("heap", "pgcolumnar"):
                r[("fullcarry_" + op, am)] = _fullcarry(dsn, f"fc{op[0]}_{am[0]}", am, op)
        r["fc_usage"] = " ".join(f"{op}:{USAGE.get('fc_' + op, 'not measured')}" for op in ("delete", "key"))
        r["sweeps"] = _sweeps(dsn)
        r["parts"] = _parts(dsn)
        for am in ("heap", "pgcolumnar"):
            r[("partsub", am)] = _partsub(dsn, f"ps_{am[0]}", am)
        r["partheld other"] = _partheld(dsn, "DELETE FROM ph_in")
        r["partheld read"] = _partheld(dsn, "PERFORM count(*) FROM ph_p")
        r["reclaim"] = _reclaim(dsn)
        r["reclaim_gone"] = USAGE.get("r1", "") or "none"
        r["stmtflush"] = _stmtflush(dsn)
        for am in ("heap", "pgcolumnar"):
            r[("keyshare", am)] = _keyshare(dsn, f"ks_{am[0]}", am)
            r[("dirty", am)] = _dirty(dsn, f"dr_{am[0]}", am)
            r[("subrb", am)] = _subrb(dsn, f"sb_{am[0]}", am)
        r["subrb_used"] = USAGE.get("sb", "not measured")
        for am in ("heap", "pgcolumnar"):
            r[("takeover", am)] = _takeover(dsn, f"to_{am[0]}", am)
        r["takeover_used"] = USAGE.get("to", "not measured")
        for am in ("heap", "pgcolumnar"):
            r[("flushwait", am)] = _flushwait(dsn, f"fw_{am[0]}", am)
            r[("flushwait2", am)] = _flushwait2(dsn, f"fx_{am[0]}", am)
        r["pubfirst"] = _pubfirst(dsn, "pf", True)
        r["pubwait"] = _pubfirst(dsn, "pfw", False)
        r["prune"] = _prune(dsn, "prn")
        r["vcoal"] = _vcoal(dsn, "vco")
        r["skipfol"] = _skipfol(dsn, "skf")
        r["busyhop"] = _busyhop(dsn, "bhp")
        r["ptrprune"] = _ptrprune(dsn, "ptp")
        for am in ("heap", "pgcolumnar"):
            r[("k1prep", am)] = _k1prep(dsn, f"kp_{am[0]}", am)
            r[("ptrcap", am)] = _ptrcap(dsn, f"pc_{am[0]}", am)
            r[("transient", am)] = _transient(dsn, f"tr_{am[0]}", am, "pointer", 1000, 4000)
            r[("transient2", am)] = _transient(dsn, f"tr2_{am[0]}", am, "capture", 2000, 3000)
            r[("mixedcap", am)] = _mixedcap(dsn, f"mc_{am[0]}", am)
            r[("vfull", am)] = _vfull(dsn, f"vf_{am[0]}", am)
            r[("vfshare", am)] = _vfull(dsn, f"vs_{am[0]}", am, "SHARE")
        for am in ("heap", "pgcolumnar"):
            r[("escks", am)] = _escks(dsn, f"ek_{am[0]}", am)
        for am in ("heap", "pgcolumnar"):
            r[("skiprel", am)] = _skiprel(dsn, f"sk_{am[0]}", am)
        for key, _n, _eh, _ec, kind, bsql, bend, asql, opt in SCEN:
            for am in ("heap", "pgcolumnar"):
                r[(key, am)] = rl1._scenario(dsn, f"{key}_{am[0]}", am, kind, bsql, bend, asql, opt)
        for am in ("heap", "pgcolumnar"):
            r[("escrw", am)] = _esc_rw(dsn, f"er_{am[0]}", am)
        for am in ("heap", "pgcolumnar"):
            r[("wide", am)] = _wide(dsn, am)
        for key, _n, _eh, _ec, dl, steps in STEPS:
            for am in ("heap", "pgcolumnar"):
                res = _steps(dsn, f"{key}_{am[0]}", am, steps[am] if isinstance(steps, dict) else steps)
                # only the count of victims, as the shell's dl(): which session dies
                # depends on timing
                n = sum(f"{s}=40P01" in res for s in "abc")
                r[(key, am)] = res if not dl or n == 0 else ("deadlock: one session" if n == 1 else f"deadlock: {n} sessions")
        r["hot_h"], r["hot_c"] = _hot(dsn, "heap"), _hot(dsn, "pgcolumnar")
        print(f"note: the longest wait on one hot row: heap {r['hot_h']} ms, pgcolumnar {r['hot_c']} ms")
        for am in ("h", "p"):
            rl1._fresh(dsn, f"pr_{am}", "heap" if am == "h" else "pgcolumnar")
            rl1._quiet(dsn, f"BEGIN; SELECT v FROM pr_{am} WHERE id = 1 FOR UPDATE; PREPARE TRANSACTION 'rl_pr_{am}';")
        cluster.stop()
        cluster.start()
        for am in ("h", "p"):
            r[("prep", am)] = (f"{rl1._read(dsn, f'SELECT count(*) FROM pg_prepared_xacts WHERE gid = $$rl_pr_{am}$$')}:"
                               f"{_state(dsn, f'SELECT v FROM pr_{am} WHERE id = 1 FOR UPDATE NOWAIT')}")
            rl1._quiet(dsn, f"ROLLBACK PREPARED 'rl_pr_{am}'")
        r["crashes"] = _crashes(cluster) - before
        cluster.stop()
        with open(datadir / "postgresql.conf", "a") as fh:
            fh.write("shared_preload_libraries=''\n")
        cluster.start()
        r["nopreload"] = rl1._read(dsn, "SELECT (current_setting('shared_preload_libraries') = '')::text").replace("true", "t")
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("BEGIN")
                conn.execute("SELECT v FROM pr_p WHERE id = 1 FOR SHARE")
            r["np"] = "not refused: the lock was taken"
        except psycopg.Error as exc:
            msg = str(exc)
            r["np"] = ("refused" if "cannot create PGC_POSTMASTER variables after startup" in msg
                       else f"not refused: {msg.splitlines()[0]}")
        yield r
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_premise_budget(rlc, expect):
    expect.text(rlc["buckets"], "1024", "premise: the per-transaction budget is 1024 row locks, below the 1500-row and 3000-row arms")


def test_marks_setting(rlc, expect):
    expect.text(rlc["marks"], "16", "the unflushed-marks table is set to 16 entries")


def test_marks_minimum(rlc, expect):
    expect.text(rlc["marks_min"], "1", "the unflushed-marks table has at least 1 entry: the setting's minimum is 1")


def test_overflowed(rlc, expect):
    expect.text(rlc["overflowed"], "at least 1", "the 100-row writer of that arm overflowed the 16-entry table at least once")


MORE = [
    ("keyshare", "a FOR KEY SHARE (an FK insert) does not wait for a running statement that updated the row's non-key column, and leaves no orphan",
     "none|ok|0 orphans", "none|ok|0 orphans"),
    ("subrb", "a row updated by a failed statement in a rolled-back block of a still-running statement is not locked: FOR SHARE NOWAIT succeeds",
     "ok", "ok"),
    ("takeover", "on a table with no unique index, a second writer of a row a running statement updated waits, and after it rolls back FOR UPDATE still waits",
     "B:55P03|L:55P03|1:5", "B:55P03|L:55P03|1:5"),
    ("escks", "past the budget, a DELETE of a row an escalated FOR KEY SHARE holds waits for it, and gets 55P03 at its lock timeout",
     "55P03", "55P03"),
    ("ptrcap", "a FOR KEY SHARE taken while a non-key UPDATE pauses after its capture follows the forward pointer, so a later DELETE waits for it and gets 55P03 at its lock timeout",
     "D:55P03", "D:55P03"),
    ("k1prep", "a DELETE waits for a prepared FOR KEY SHARE that a committed non-key UPDATE carried to the row, and gets 55P03 at its lock timeout",
     "D:55P03|1", "D:55P03|1"),
    # #2545: a FOR UPDATE that holds the tag only between its grant and its read of the
    # mark is not carried; a FOR KEY SHARE holder that also took FOR UPDATE still is
    ("transient", "a FOR UPDATE that holds the row's tag when a non-key UPDATE captures its holders is not carried to the new version: a DELETE of that version does not wait for it, and neither gets 40P01",
     "D:ok:1|L:ok:0|0", "D:ok:1|L:ok:0|0"),
    ("transient2", "a FOR UPDATE that held the row's tag at a non-key UPDATE's first read of its holders and gave it back before the second is not carried: a DELETE of the new version does not wait for it, and neither gets 40P01",
     "D:ok:1|L:ok:0|0", "D:ok:1|L:ok:0|0"),
    ("mixedcap", "a FOR KEY SHARE holder that also holds the row's tag for FOR UPDATE when a non-key UPDATE captures its holders is still carried: a DELETE of the new version waits for it and gets 55P03 at its lock timeout",
     "D:55P03|X:ok:1|1", "D:55P03|X:ok:1|1"),
    # #2552 review: the UPDATE's wait for the locker must be one the deadlock detector sees
    ("vfull", "a non-key UPDATE that waits for a FOR UPDATE to give the row's tag back does not hang when the locker then queues for a catalog lock behind a VACUUM FULL that waits for the UPDATE: W, L and V all finish",
     "W:ok L:ok V:ok", "W:ok L:ok V:ok"),
    # the same with FOR SHARE, whose tag mode KeyShare does not conflict with (KEYSHAREWAIT)
    ("vfshare", "a non-key UPDATE that waits for a FOR SHARE to give the row's tag back does not hang when the locker then queues for a catalog lock behind a VACUUM FULL that waits for the UPDATE: W, L and V all finish",
     "W:ok L:ok V:ok", "W:ok L:ok V:ok"),
]
ALL = ([(k, n, eh, ec) for k, n, eh, ec in NAP] + [(a[0], a[1], a[2], a[3]) for a in SCEN] + MORE)


@pytest.mark.parametrize("arm", ALL, ids=[a[0] for a in ALL])
def test_heap_control(rlc, expect, arm):
    key, name, eh, _ec = arm
    expect.text(rlc[(key, "heap")], eh, f"heap control: {name}")


@pytest.mark.parametrize("arm", ALL, ids=[a[0] for a in ALL])
def test_pgcolumnar(rlc, expect, arm):
    key, name, _eh, ec = arm
    expect.text(rlc[(key, "pgcolumnar")], ec, name)


def test_pubfirst(rlc, expect):
    expect.text(rlc["pubfirst"], "1",
                "a writer about to test a FOR SHARE holder's lock has published its mark first: one entry is in use at its test")


def test_pubwait(rlc, expect):
    expect.text(rlc["pubwait"], "0",
                "a writer waiting for a FOR SHARE holder has taken its mark back: no entry is in use while it waits")


def test_flushwait_heap_control(rlc, expect):
    expect.text(rlc[("flushwait", "heap")], "wait:transactionid|a:0|b:ok|0",
                "heap control: a DELETE of two rows waits at the first for an open DELETE whose mark is flushed, before it marks the second")


def test_flushwait(rlc, expect):
    expect.text(rlc[("flushwait", "pgcolumnar")], "wait:transactionid|a:0|b:ok|0",
                "a DELETE of two rows waits at the first for an open DELETE whose mark is flushed, before it marks the second")


def test_flushwait2_heap_control(rlc, expect):
    expect.text(rlc[("flushwait2", "heap")], "wait:transactionid|a:1|0",
                "heap control: a DELETE that marked row 1 and paused waits at row 2 for an open DELETE whose mark was flushed meanwhile")


def test_flushwait2(rlc, expect):
    expect.text(rlc[("flushwait2", "pgcolumnar")], "wait:transactionid|a:1|0",
                "a DELETE that marked row 1 and paused waits at row 2 for an open DELETE whose mark was flushed meanwhile")


def test_takeover_mark_stays(rlc, expect):
    expect.text(rlc["takeover_used"], "1",
                "the running statement's mark stays in the table after another writer of its row rolls back")


def test_two_writers_heap_control(rlc, expect):
    expect.text(rlc[("two", "heap")], "55P03",
                "heap control: with another writer's 16 marks filling the table, FOR SHARE NOWAIT on a second writer's row of another table is refused (55P03)")


def test_two_writers(rlc, expect):
    expect.text(rlc[("two", "pgcolumnar")], "55P03",
                "with another writer's 16 marks filling the table, FOR SHARE NOWAIT on a second writer's row of another table is refused (55P03)")


def test_two_writers_usage(rlc, expect):
    expect.text(rlc["tw_usage"], "in use=16 overflows=1",
                "writer Y's 16 marks fill the 16-entry table, and writer X's mark overflows it once")


def test_full_dead_update_heap_control(rlc, expect):
    expect.text(rlc[("fulldead_update", "heap")], "a:ok b:ok|1:2",
                "heap control: with the table full, an UPDATE that passed its precheck while another UPDATE of the row committed follows the new version")


def test_full_dead_update(rlc, expect):
    expect.text(rlc[("fulldead_update", "pgcolumnar")], "a:ok b:ok|1:2",
                "with the table full, an UPDATE that passed its precheck while another UPDATE of the row committed follows the new version")


def test_full_dead_delete_heap_control(rlc, expect):
    expect.text(rlc[("fulldead_delete", "heap")], "a:ok b:ok|0:-1",
                "heap control: with the table full, a DELETE that passed its precheck while an UPDATE of the row committed deletes the new version")


def test_full_dead_delete(rlc, expect):
    expect.text(rlc[("fulldead_delete", "pgcolumnar")], "a:ok b:ok|0:-1",
                "with the table full, a DELETE that passed its precheck while an UPDATE of the row committed deletes the new version")


def test_full_dead_usage(rlc, expect):
    expect.text(rlc["fd_usage"], "update:held=yes overflows=2 delete:held=yes overflows=2",
                "the full table's UPDATE and DELETE each paused at the publish, and only A's flush and B's write of the new version overflowed it")


def test_full_wait_holds_no_bucket(rlc, expect):
    expect.text(rlc["fullwait"], "held=yes|transactionid, 0|ok|0",
                "with the table full, an UPDATE that holds its row's bucket while an open DELETE of the row flushes its mark gives the bucket back before it waits for that transaction (#2760)")


def test_full_carry_delete_heap_control(rlc, expect):
    expect.text(rlc[("fullcarry_delete", "heap")], "d:waits ok|0",
                "heap control: with the table full, a DELETE waits for a FOR KEY SHARE that a committed non-key UPDATE carried to the row, and goes on when it ends")


def test_full_carry_delete(rlc, expect):
    expect.text(rlc[("fullcarry_delete", "pgcolumnar")], "d:waits ok|0",
                "with the table full, a DELETE waits for a FOR KEY SHARE that a committed non-key UPDATE carried to the row, and goes on when it ends")


def test_full_carry_key_heap_control(rlc, expect):
    expect.text(rlc[("fullcarry_key", "heap")], "d:waits ok|0",
                "heap control: with the table full, a key UPDATE waits for a FOR KEY SHARE that a committed non-key UPDATE carried to the row, and goes on when it ends")


def test_full_carry_key(rlc, expect):
    expect.text(rlc[("fullcarry_key", "pgcolumnar")], "d:waits ok|0",
                "with the table full, a key UPDATE waits for a FOR KEY SHARE that a committed non-key UPDATE carried to the row, and goes on when it ends")


def test_full_carry_usage(rlc, expect):
    expect.text(rlc["fc_usage"], "delete:overflows=1 key:overflows=1",
                "the full table's DELETE and key UPDATE of a carried row each found it full, and flushed a mark to the catalog")


def test_esc_rewrite_heap_control(rlc, expect):
    expect.text(rlc[("escrw", "heap")], "57014|ok:1490",
                "heap control: while an escalated locker holds 1490 rows, a rewrite of its table waits for it")


def test_esc_rewrite(rlc, expect):
    expect.text(rlc[("escrw", "pgcolumnar")], "0|ok:1490",
                "while an escalated locker holds 1490 rows, compact_rewrite skips its storage and rewrites no row group")


def test_a_full_table_is_seldom_swept(rlc, expect):
    expect.text(rlc["sweeps"], "yes",
                "a DELETE of 1000 rows that fills the mark table 50 times or more sweeps it fewer than 10 times")


def test_parts_update(rlc, expect):
    expect.text(rlc["parts"].get("update", str(rlc["parts"])), "10 to 40",
                "an UPDATE of 400 rows in 4 partitions, through 16 places, finds no place 10 to 40 times")


def test_parts_update_rows(rlc, expect):
    expect.text(rlc["parts"].get("update_rows", str(rlc["parts"])), "400 400 400",
                "that UPDATE changed each of the 400 rows once")


def test_parts_delete(rlc, expect):
    expect.text(rlc["parts"].get("delete", str(rlc["parts"])), "10 to 40",
                "a DELETE of 400 rows in 4 partitions, through 16 places, finds no place 10 to 40 times")


def test_parts_delete_rows(rlc, expect):
    expect.text(rlc["parts"].get("delete_rows", str(rlc["parts"])), "0", "that DELETE left no row")


def test_partsub_heap_control(rlc, expect):
    expect.text(rlc[("partsub", "heap")], "100 301 in=100",
                "heap control: a DELETE over partitions keeps every mark when a block inside it fills the mark table and fails")


def test_partsub(rlc, expect):
    expect.text(rlc[("partsub", "pgcolumnar")], "100 301 in=100",
                "a DELETE over partitions keeps every mark when a block inside it fills the mark table and fails")


def test_partheld_other(rlc, expect):
    expect.text(rlc["partheld other"], "in use=0 ran=1 left=100 301",
                "a DELETE over partitions holds no place in the mark table once it ends, when a block inside it filled the table and committed")


def test_partheld_read(rlc, expect):
    expect.text(rlc["partheld read"], "in use=0 ran=1 left=100 301",
                "a DELETE over partitions holds no place in the mark table once it ends, when a block inside it read the partitions and committed")


def test_reclaim(rlc, expect):
    expect.text(rlc["reclaim"], "in use=10 overflows=0",
                "a writer terminated mid-statement leaves no lasting entries: the next writer's 10 marks fit with no overflow flush")


def test_skiprel_heap_control(rlc, expect):
    expect.text(rlc[("skiprel", "heap")], "skipped=ok:2 after=ok",
                "heap control: a row SKIP LOCKED passed over while a writer held it is not left locked: NOWAIT takes it once the writer rolls back")


def test_skiprel(rlc, expect):
    expect.text(rlc[("skiprel", "pgcolumnar")], "skipped=ok:2 after=ok",
                "a row SKIP LOCKED passed over while a writer held it is not left locked: NOWAIT takes it once the writer rolls back")


def test_reclaim_gone(rlc, expect):
    expect.text(rlc["reclaim_gone"], "0",
                "a writer terminated mid-statement leaves no entries: none is in use once it has gone")


def test_stmtflush(rlc, expect):
    expect.text(rlc["stmtflush"], "in use=0 nowait=55P03",
                "a finished statement's marks leave the table in its open transaction, and NOWAIT still finds the row taken (55P03)")


def test_subrb_used(rlc, expect):
    expect.text(rlc["subrb_used"], "0",
                "the rolled-back block's mark leaves the table: no entry is in use while the statement sleeps")


def test_wide_heap_control(rlc, expect):
    expect.text(rlc[("wide", "heap")], "1280000 within 1500",
                "heap control: FOR UPDATE of every row of 64 partitions of 20 row groups holds at most 1500 lock-table entries")


def test_wide(rlc, expect):
    expect.text(rlc[("wide", "pgcolumnar")], "1280000 within 1500",
                "FOR UPDATE of every row of 64 partitions of 20 row groups holds at most 1500 lock-table entries")


def _ran(v):
    return v.isdigit()


def test_hot_premise(rlc, expect):
    expect.text("ran" if _ran(rlc["hot_h"]) else rlc["hot_h"], "ran",
                "premise: all 8 heap workers ran their 10 s of FOR UPDATE on one row")


def test_hot(rlc, expect):
    h, c = rlc["hot_h"], rlc["hot_c"]
    got = c
    if _ran(h) and _ran(c):
        got = "within" if int(c) <= max(int(h) * 3, 1000) else f"pgcolumnar {c} ms, heap {h} ms"
    expect.text(got, "within", "8 workers locking one hot row for 10 s: no wait is longer than 3 times heap's longest, or 1 s")


def test_prepared_heap_control(rlc, expect):
    expect.text(rlc[("prep", "h")], "1:55P03", "heap control: a prepared transaction's FOR UPDATE still holds the row after a restart")


def test_prepared(rlc, expect):
    expect.text(rlc[("prep", "p")], "1:55P03", "a prepared transaction's FOR UPDATE still holds the row after a restart")


def test_row_locking_conc_no_crash(rlc, expect):
    expect.text(str(rlc["crashes"]), "0", "no backend was terminated by a signal")


def test_nopreload_premise(rlc, expect):
    expect.text(rlc["nopreload"], "t", "premise: the server now runs without pgcolumnar in shared_preload_libraries")


def test_nopreload(rlc, expect):
    expect.text(rlc["np"], "refused",
                "without shared_preload_libraries, FOR SHARE on a columnar table is refused: the library does not load")


def _want(key, am):
    for k, _n, eh, ec, _dl, _s in STEPS:
        if k == key:
            return eh if am == "heap" else ec
    raise KeyError(key)


def test_g1_heap_control(rlc, expect):
    expect.text(rlc[("g1", "heap")], _want("g1", "heap"),
                "heap control: while one locker waits for a busy row, FOR NO KEY UPDATE of another row does not wait")


def test_g1(rlc, expect):
    expect.text(rlc[("g1", "pgcolumnar")], _want("g1", "pgcolumnar"),
                "while one locker waits for a busy row, FOR NO KEY UPDATE of another row does not wait")

def test_g2_heap_control(rlc, expect):
    expect.text(rlc[("g2", "heap")], _want("g2", "heap"),
                "heap control: while a locker waits for its row, the holder locks another row without a deadlock")


def test_g2(rlc, expect):
    expect.text(rlc[("g2", "pgcolumnar")], _want("g2", "pgcolumnar"),
                "while a locker waits for its row, the holder locks another row without a deadlock")

def test_r4_heap_control(rlc, expect):
    expect.text(rlc[("r4", "heap")], _want("r4", "heap"),
                "heap control: documented: A updates row 1, B locks row 2, A waits for row 2, B updates row 3 of the same group: no deadlock on heap, 40P01 here")


def test_r4(rlc, expect):
    expect.text(rlc[("r4", "pgcolumnar")], _want("r4", "pgcolumnar"),
                "documented: A updates row 1, B locks row 2, A waits for row 2, B updates row 3 of the same group: no deadlock on heap, 40P01 here")

def test_ups_heap_control(rlc, expect):
    expect.text(rlc[("ups", "heap")], _want("ups", "heap"),
                "heap control: documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here")


def test_ups(rlc, expect):
    expect.text(rlc[("ups", "pgcolumnar")], _want("ups", "pgcolumnar"),
                "documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here")

def test_esc_heap_control(rlc, expect):
    expect.text(rlc[("esc", "heap")], _want("esc", "heap"),
                "heap control: documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here")


def test_esc(rlc, expect):
    expect.text(rlc[("esc", "pgcolumnar")], _want("esc", "pgcolumnar"),
                "documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here")


def test_r2_heap_control(rlc, expect):
    expect.text(rlc[("r2", "heap")], _want("r2", "heap"),
                "heap control: documented: A locks 1000 rows, B locks 1500 others past the budget without waiting, A's next 500 wait for B, and both commit")


def test_r2(rlc, expect):
    expect.text(rlc[("r2", "pgcolumnar")], _want("r2", "pgcolumnar"),
                "documented: A locks 1000 rows, B locks 1500 others past the budget without waiting, A's next 500 wait for B, and both commit")


def test_dfol_heap_control(rlc, expect):
    expect.text(rlc[("dfol", "heap")], _want("dfol", "heap"),
                "heap control: FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then deleted it, and returns no row once it commits")


def test_dfol(rlc, expect):
    expect.text(rlc[("dfol", "pgcolumnar")], _want("dfol", "pgcolumnar"),
                "FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then deleted it, and returns no row once it commits")


def test_kfol_heap_control(rlc, expect):
    expect.text(rlc[("kfol", "heap")], _want("kfol", "heap"),
                "heap control: FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then changed its key, and returns no row once it commits")


def test_kfol(rlc, expect):
    expect.text(rlc[("kfol", "pgcolumnar")], _want("kfol", "pgcolumnar"),
                "FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then changed its key, and returns no row once it commits")


def test_capsub_heap_control(rlc, expect):
    expect.text(rlc[("capsub", "heap")], _want("capsub", "heap"),
                "heap control: a DELETE waits for a FOR KEY SHARE taken inside a savepoint that stays open, after a committed non-key UPDATE carried it to the row")


def test_capsub(rlc, expect):
    expect.text(rlc[("capsub", "pgcolumnar")], _want("capsub", "pgcolumnar"),
                "a DELETE waits for a FOR KEY SHARE taken inside a savepoint that stays open, after a committed non-key UPDATE carried it to the row")


def test_fwdany_heap_control(rlc, expect):
    expect.text(rlc[("fwdany", "heap")], _want("fwdany", "heap"),
                "heap control: a DELETE waits for a FOR KEY SHARE taken after a writer updated the row, rolled a second update back to a savepoint and updated it again, then committed")


def test_fwdany(rlc, expect):
    expect.text(rlc[("fwdany", "pgcolumnar")], _want("fwdany", "pgcolumnar"),
                "a DELETE waits for a FOR KEY SHARE taken after a writer updated the row, rolled a second update back to a savepoint and updated it again, then committed")


def test_curcid_heap_control(rlc, expect):
    expect.text(rlc[("curcid", "heap")], _want("curcid", "heap"),
                "heap control: a transaction that deleted another row, then updated a held row's non-key column, waits for the FOR KEY SHARE when it deletes its own new version")


def test_curcid(rlc, expect):
    expect.text(rlc[("curcid", "pgcolumnar")], _want("curcid", "pgcolumnar"),
                "a transaction that deleted another row, then updated a held row's non-key column, waits for the FOR KEY SHARE when it deletes its own new version")


def test_prune(rlc, expect):
    expect.text(rlc["prune"], "before:yes during:55P03 after:0,0",
                "VACUUM keeps a carried record while its holder runs, so a DELETE still waits, and removes the records and forward pointers once the holders have ended")


def test_vcoal(rlc, expect):
    expect.text(rlc["vcoal"], "vacuum:ok pointers:0",
                "with pgcolumnar.reclaim_coalesce off, VACUUM retires a fully updated group and prunes its forward pointers without an error")


def test_skipfol(rlc, expect):
    expect.text(rlc["skipfol"], "D:ok",
                "a FOR KEY SHARE SKIP LOCKED that skips a row while following it to a version an open writer deletes leaves no tag behind, so a later DELETE does not wait")


def test_busyhop(rlc, expect):
    expect.text(rlc["busyhop"], "D:ok",
                "a FOR KEY SHARE SKIP LOCKED that skips a row because a later version's own tag is busy leaves no tag on the versions it passed, so a later DELETE does not wait")


def test_ptrprune(rlc, expect):
    expect.text(rlc["ptrprune"], "pointers:1 D:55P03",
                "VACUUM keeps the forward pointer of a writer that committed while a FOR KEY SHARE locker was reading the catalog for it, so a later DELETE waits for the locker")


def test_escw_heap_control(rlc, expect):
    expect.text(rlc[("escw", "heap")], _want("escw", "heap"),
                "heap control: a writer refused at an escalated FOR KEY SHARE's gate takes its mark back, so the escalator then locks the writer's row without a deadlock")


def test_kc_heap_control(rlc, expect):
    expect.text(rlc[("kc", "heap")], _want("kc", "heap"),
                "heap control: a DELETE in a transaction that already wrote the table waits for a FOR KEY SHARE that an UPDATE committed in between carried to the row")


def test_kc(rlc, expect):
    expect.text(rlc[("kc", "pgcolumnar")], _want("kc", "pgcolumnar"),
                "a DELETE in a transaction that already wrote the table waits for a FOR KEY SHARE that an UPDATE committed in between carried to the row")


def test_escw(rlc, expect):
    expect.text(rlc[("escw", "pgcolumnar")], _want("escw", "pgcolumnar"),
                "a writer refused at an escalated FOR KEY SHARE's gate takes its mark back, so the escalator then locks the writer's row without a deadlock")


def test_dirty_heap_control(rlc, expect):
    expect.text(rlc[("dirty", "heap")], "ok:5",
                "heap control: a READ COMMITTED FOR UPDATE whose snapshot predates the writer's commit returns the new row, as on heap")


def test_dirty(rlc, expect):
    expect.text(rlc[("dirty", "pgcolumnar")], "ok:5",
                "a READ COMMITTED FOR UPDATE whose snapshot predates the writer's commit returns the new row, as on heap")
