"""Online rewrites and row locks (#2095 step 5). The pytest twin of
`test/row_lock_pin.sh`, every check by the shell's name.

A rewrite must not move a row that a running transaction holds a row lock on, nor a
row whose carried record still names a running KeyShare holder. merge_small_groups and
expire skip such a group; compact_rewrite skips a group whose moved row has a live
record. Lazy VACUUM takes no pin, and two arms check why it needs none. A rewrite tries
its pins only after its group locks, so a writer it waits for can still lock a row of
the group.

compact_rewrite's and recluster's own pin arms, and the escalated storage's, are in
test_row_locking.py and test_row_locking_conc.py.
"""
import threading
import time

import psycopg
import pytest

import test_row_locking as rl1

DB = "rlpin"


def _small3(dsn, t):
    """three row groups of 300 rows under a 1000-row limit; rows 1..600 ten days old"""
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {t} (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar")
    rl1._one(dsn, f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000, "
                  f"ttl_column => 'ts', ttl_interval => '1 day')")
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0, now() - interval '10 days' FROM generate_series(1, 300) g")
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0, now() - interval '10 days' FROM generate_series(301, 600) g")
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0, now() FROM generate_series(601, 900) g")
    rl1._one(dsn, f"VACUUM {t}")


def _fresh(dsn, t, am="pgcolumnar"):
    """3000 rows, a primary key on id; under pgcolumnar (the default), row groups of 1000"""
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
    if am == "pgcolumnar":
        rl1._one(dsn, f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")


def _groups(dsn, t):
    return rl1._read(dsn, f"SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('{t}')")


def _ctid(dsn, t, i):
    return rl1._read(dsn, f"SELECT ctid FROM {t} WHERE id = {i}")


def _q(dsn, sql):
    """sql in its own session, with a 10 s statement_timeout -> its value, or its SQLSTATE"""
    try:
        with psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=10s") as conn:
            row = conn.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return rl1._err(exc)


def _state(dsn, sql):
    """sql in a transaction with a 2 s lock_timeout, rolled back -> its SQLSTATE, or ok"""
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute("SET LOCAL lock_timeout = '2s'")
            conn.execute(sql)
            conn.rollback()
        return "ok"
    except psycopg.Error as exc:
        return rl1._err(exc)


def _held(dsn, sql):
    """a session in an open transaction that ran sql"""
    a = psycopg.connect(dsn)
    a.execute(sql)
    return a


def _merge_lock(dsn):
    t = "ms"
    _small3(dsn, t)
    c1, c2 = _ctid(dsn, t, 1), _ctid(dsn, t, 601)
    a = _held(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR SHARE")
    try:
        r = _q(dsn, f"SELECT pgcolumnar.merge_small_groups('{t}')")
    finally:
        a.rollback()
        a.close()
    k1 = "kept" if _ctid(dsn, t, 1) == c1 else "moved"
    k2 = "kept" if _ctid(dsn, t, 601) == c2 else "moved"
    return f"{r}|{k1}|{k2}"


def _merge_split(dsn):
    t = "mx"
    _small3(dsn, t)
    c1, c2 = _ctid(dsn, t, 1), _ctid(dsn, t, 601)
    a = _held(dsn, f"SELECT v FROM {t} WHERE id = 301 FOR SHARE")
    try:
        r = _q(dsn, f"SELECT pgcolumnar.merge_small_groups('{t}')")
    finally:
        a.rollback()
        a.close()
    k1 = "kept" if _ctid(dsn, t, 1) == c1 else "moved"
    k2 = "kept" if _ctid(dsn, t, 601) == c2 else "moved"
    return f"{r}|{k1}|{k2}"


def _expire_lock(dsn):
    t = "el"
    _small3(dsn, t)
    a = _held(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE")
    try:
        r = _q(dsn, f"SELECT pgcolumnar.expire('{t}')")
    finally:
        a.rollback()
        a.close()
    return (f"{r}|{rl1._read(dsn, f'SELECT count(*) FROM {t} WHERE id = 1')}"
            f"|{rl1._read(dsn, f'SELECT count(*) FROM {t} WHERE id = 301')}")


def _expire_open(dsn):
    """#2712: the expire is open when the locker comes -> as the shell's expireopen()"""
    t = "eo"
    _small3(dsn, t)
    a = _held(dsn, f"SELECT pgcolumnar.expire('{t}')")
    try:
        h = _state(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE NOWAIT")
        s = rl1._read(dsn, f"SELECT count(*) FROM (SELECT v FROM {t} WHERE id = 1 FOR UPDATE SKIP LOCKED) x")
        y = _state(dsn, f"SELECT v FROM {t} WHERE id = 601 FOR UPDATE NOWAIT")
    finally:
        a.rollback()
        a.close()
    return f"held:{h} skip:{s} young:{y} after:" + _state(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE NOWAIT")


def _record(dsn):
    t = "rr"
    _fresh(dsn, t)
    a = _held(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE")
    try:
        rl1._one(dsn, f"UPDATE {t} SET v = 5 WHERE id IN (1, 2)")
        rl1._one(dsn, f"DELETE FROM {t} WHERE id = 2")
        c = _ctid(dsn, t, 1)
        _q(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
        live = "kept" if _ctid(dsn, t, 1) == c else "moved"
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.commit()
    finally:
        a.close()
    c = _ctid(dsn, t, 1)
    rl1._quiet(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
    ended = "kept" if _ctid(dsn, t, 1) == c else "moved"
    return f"live:{live}|del:{d} ended:{ended}"


def _follow_pin(dsn):
    t = "fp"
    _fresh(dsn, t)
    b = _held(dsn, f"UPDATE {t} SET v = 5 WHERE id BETWEEN 1 AND 10")
    a = psycopg.connect(dsn)
    try:
        try:
            ao = rl1._outcome(a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE"))
        except psycopg.Error as exc:
            ao = rl1._err(exc)
        b.commit()
        rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 10 OR id BETWEEN 2001 AND 2900")
        rw = _q(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.rollback()
    finally:
        a.close()
        b.close()
    return f"a:{ao} rw:{rw} del:{d}"


def _follow_buffered(dsn):
    t = "fb"
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {t} (id int, v int) USING pgcolumnar")
    rl1._one(dsn, f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
    c = _held(dsn, f"SELECT v FROM {t} WHERE id = 3000 FOR KEY SHARE")
    b = psycopg.connect(dsn, autocommit=True)
    a = psycopg.connect(dsn)
    got = {}
    try:
        b.execute("SET statement_timeout = '30s'")
        b.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        b.execute("BEGIN")
        th = rl1._run_a(b, f"UPDATE {t} SET v = 5 WHERE id IN (1, 2)", got)
        h = _in_hold(dsn, b.info.backend_pid)
        try:
            ao = rl1._outcome(a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE"))
        except psycopg.Error as exc:
            ao = rl1._err(exc)
        with psycopg.connect(dsn, autocommit=True) as w:
            sp = w.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' "
                           "AND objsubid = 117", (a.info.backend_pid,)).fetchone()[0]
            bh = w.execute("SELECT count(*) FROM pg_stat_activity WHERE pid = %s "
                           "AND wait_event_type = 'Extension'", (b.info.backend_pid,)).fetchone()[0]
        th.join(60)
        b.execute("COMMIT")
        c.rollback()
        rl1._one(dsn, f"DELETE FROM {t} WHERE id = 2")
        rw = _q(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.rollback()
    finally:
        a.close()
        b.close()
        c.close()
    return f"hold:{h} a:{ao} spin:{sp} bstill:{bh} rw:{rw} del:{d}"


def _vacuum_claim(dsn):
    t = "vc"
    _fresh(dsn, t)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id <= 1000")
    a = _held(dsn, f"SELECT v FROM {t} WHERE id = 2901 FOR KEY SHARE")
    try:
        g0 = _groups(dsn, t)
        rl1._quiet(dsn, f"VACUUM {t}")
        g1 = _groups(dsn, t)
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 2901")
    finally:
        a.rollback()
        a.close()
    return f"groups:{g0}->{g1}|del:{d}"


def _pin_order(dsn):
    t = "po"
    _fresh(dsn, t)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 100 AND 900")
    b = _held(dsn, f"UPDATE {t} SET v = 1 WHERE id = 5")
    c = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    got = {}
    try:
        c.execute("SET pgcolumnar.rewrite_lock_timeout = '20s'")
        th = rl1._run_a(c, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0) > 0", got)
        w = rl1._watch(watch, c.info.backend_pid, th)
        try:
            b.execute("SET LOCAL lock_timeout = '5s'")
            bo = rl1._outcome(b.execute(f"SELECT v FROM {t} WHERE id = 7 FOR UPDATE"))
        except psycopg.Error as exc:
            bo = rl1._err(exc)
        b.commit()
        th.join(60)
        co = "c never finished" if th.is_alive() else got.get("a", "no outcome")
        # COMMIT frees b's locks in steps, so c can wake while b's pin is still held. It
        # then skips the group and returns 0, as documented. b is done now: call it once
        # more (#2640).
        if co == "ok:False":
            co = f"ok:{rl1._one(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0) > 0")}"
        co = {"ok:True": "ok:t", "ok:False": "ok:f"}.get(co, co)
        return f"c:{w} b:{bo} c:{co}"
    finally:
        b.close()
        c.close()
        watch.close()


def _in_hold(dsn, pid):
    """yes once the backend pid is paused at a hold point"""
    deadline = time.monotonic() + 10
    with psycopg.connect(dsn, autocommit=True) as w:
        while time.monotonic() < deadline:
            if w.execute("SELECT count(*) FROM pg_stat_activity WHERE pid = %s "
                         "AND wait_event_type = 'Extension'", (pid,)).fetchone()[0] > 0:
                return "yes"
            time.sleep(0.05)
    return "timeout"


def _in_hold_tags(dsn, pid, n):
    """yes once the backend pid holds n row tags (class 114) and is paused at a hold point"""
    deadline = time.monotonic() + 10
    with psycopg.connect(dsn, autocommit=True) as w:
        while time.monotonic() < deadline:
            if w.execute("SELECT count(*) FROM pg_stat_activity a WHERE a.pid = %s "
                         "AND a.wait_event_type = 'Extension' AND (SELECT count(*) FROM pg_locks l "
                         "WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 114) = %s",
                         (pid, n)).fetchone()[0] > 0:
                return "yes"
            time.sleep(0.05)
    return "timeout"


def _follow_check(dsn, t, am, verb, fk=False, rr=False, nokey=False):
    """B2, #2522: a pauses before the follow's pin on the new version while b commits and
    an online rewrite moves it, or on heap a non-key UPDATE does; as the shell's
    followcheck(). rr: a runs at REPEATABLE READ (#2523), and heap's FOR KEY SHARE is a
    cursor declared while b is open and fetched after the stand-in UPDATE. nokey (#2553):
    a committed non-key UPDATE of row 1 replaces the new version before the rewrite, rows
    2..9 are deleted, and rw is row 10's position. Heap runs no rewrite (rw "-") and takes
    its lock from a cursor; with fk, the cursor holds the check's own query, and the child
    INSERT follows its FETCH."""
    _fresh(dsn, t, am)
    if fk:
        rl1._one(dsn, f"CREATE TABLE {t}_c (pid int REFERENCES {t} (id))")
    b = _held(dsn, f"UPDATE {t} SET v = 5 WHERE id BETWEEN 1 AND 10")
    a = psycopg.connect(dsn, autocommit=True)
    got = {}
    h = "-"
    cursor = am == "heap" and ((rr and not fk) or nokey)
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        a.execute("SET pgcolumnar.row_lock_count_hold = 'pin'")
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ" if rr else "BEGIN")
        if fk and cursor:
            th = rl1._run_a(a, f"DECLARE {t}k CURSOR FOR SELECT 1 FROM ONLY {t} x WHERE id = 1 "
                               "FOR KEY SHARE OF x", got)
        elif fk:
            th = rl1._run_a(a, f"INSERT INTO {t}_c VALUES (1)", got)
        elif cursor:
            th = rl1._run_a(a, f"DECLARE {t}k CURSOR FOR SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got)
        else:
            th = rl1._run_a(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got)
        if am == "pgcolumnar":
            h = _in_hold_tags(dsn, a.info.backend_pid, 2)
        else:
            th.join(60)
        b.commit()
        moving = 10 if nokey else 1
        if nokey:
            rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 9")
            rl1._one(dsn, f"UPDATE {t} SET v = 7 WHERE id = 1")
        else:
            rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 10")
        c0 = _ctid(dsn, t, moving)
        if am == "heap" and nokey:
            pass
        elif am == "heap":
            rl1._one(dsn, f"UPDATE {t} SET v = v WHERE id = 1")
        elif verb == "compact_rewrite":
            _q(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
        else:
            _q(dsn, f"SELECT pgcolumnar.recluster('{t}', 'v', 'id')")
        if am == "heap" and nokey:
            rw = "-"
        else:
            rw = "stayed" if _ctid(dsn, t, moving) == c0 else "moved"
        th.join(60)
        if cursor and fk:
            th = rl1._run_a(a, f"FETCH {t}k", got)
            th.join(60)
            if got.get("a", "").startswith("ok"):
                th = rl1._run_a(a, f"INSERT INTO {t}_c VALUES (1)", got)
                th.join(60)
        elif cursor:
            th = rl1._run_a(a, f"FETCH {t}k", got)
            th.join(60)
        sp = rl1._read(dsn, "SELECT count(*) FROM pg_locks WHERE pid = %d AND locktype = 'advisory' "
                            "AND objsubid = 117" % a.info.backend_pid)
        tg = rl1._read(dsn, "SELECT count(*) FROM pg_locks WHERE pid = %d AND locktype = 'advisory' "
                            "AND objsubid = 114" % a.info.backend_pid)
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.execute("ROLLBACK")
    finally:
        a.close()
        b.close()
    o = ""
    if fk:
        o = " orphans:" + rl1._read(dsn, f"SELECT count(*) FROM {t}_c c WHERE NOT EXISTS "
                                         f"(SELECT 1 FROM {t} p WHERE p.id = c.pid)")
    return f"hold:{h} rw:{rw} a:{got.get('a', 'no outcome')} spin:{sp} tags:{tg} del:{d}{o}"


def _follow_two(dsn):
    t = "ft"
    _fresh(dsn, t)
    b = _held(dsn, f"UPDATE {t} SET v = 5 WHERE id = 1")
    a = psycopg.connect(dsn, autocommit=True)
    c = None
    got = {}
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        a.execute("SET pgcolumnar.row_lock_count_hold = 'pin'")
        a.execute("BEGIN")
        th = rl1._run_a(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got)
        h = _in_hold_tags(dsn, a.info.backend_pid, 2)
        b.commit()
        c = _held(dsn, f"UPDATE {t} SET v = 6 WHERE id = 1")
        th.join(60)
        a.execute("ROLLBACK")
    finally:
        a.close()
        b.close()
        if c is not None:
            c.close()
    return f"hold:{h} a:{got.get('a', 'no outcome')}"


def _in_hold_pins(dsn, pid, tags, pins):
    """yes once the backend pid holds tags row tags (class 114) and pins group pins
    (class 116) and is paused at a hold point"""
    deadline = time.monotonic() + 15
    with psycopg.connect(dsn, autocommit=True) as w:
        while time.monotonic() < deadline:
            if w.execute("SELECT count(*) FROM pg_stat_activity a WHERE a.pid = %s "
                         "AND a.wait_event_type = 'Extension' AND (SELECT count(*) FROM pg_locks l "
                         "WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 114) = %s "
                         "AND (SELECT count(*) FROM pg_locks l "
                         "WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 116) = %s",
                         (pid, tags, pins)).fetchone()[0] > 0:
                return "yes"
            time.sleep(0.05)
    return "timeout"


def _follow_gone(dsn, t, fk, xsql, delete=False):
    """D2: a pauses at the follow's catalog read, b commits, another session removes the
    new version and commits; as the shell's followgone()."""
    _fresh(dsn, t)
    if fk:
        rl1._one(dsn, f"CREATE TABLE {t}_c (pid int REFERENCES {t} (id))")
    b = _held(dsn, f"UPDATE {t} SET v = 5 WHERE id BETWEEN 1 AND 10")
    b.execute(f"SELECT count(*) FROM {t}").fetchone()
    a = psycopg.connect(dsn, autocommit=True)
    got = {}
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
        if fk:
            th = rl1._run_a(a, f"INSERT INTO {t}_c VALUES (1)", got)
        else:
            a.execute("BEGIN")
            th = rl1._run_a(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got)
        h = _in_hold_pins(dsn, a.info.backend_pid, 1, 1)
        b.commit()
        x = _q(dsn, xsql.format(t=t))
        th.join(60)
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1") if delete else None
        if not fk:
            a.execute("ROLLBACK")
    finally:
        a.close()
        b.close()
    out = f"hold:{h} x:{x} a:{got.get('a', 'no outcome')}"
    if delete:
        out += f" del:{d}"
    if fk:
        out += " orphans:" + _q(dsn, f"SELECT count(*) FROM {t}_c c WHERE NOT EXISTS "
                                     f"(SELECT 1 FROM {t} p WHERE p.id = c.pid)")
    return out


def _sync_wait(dsn, t, fk):
    """D1: b's COMMIT waits for a synchronous standby that never connects, and a follows
    to b's new version; as the shell's syncwait(). The settings are reset at the end."""
    _fresh(dsn, t)
    if fk:
        rl1._one(dsn, f"CREATE TABLE {t}_c (pid int REFERENCES {t} (id))")
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    got = {}
    w = "timeout"
    try:
        rl1._one(dsn, "ALTER SYSTEM SET synchronous_commit = 'local'")
        rl1._one(dsn, "ALTER SYSTEM SET synchronous_standby_names = 'pgc_nosuch'")
        rl1._one(dsn, "SELECT pg_reload_conf()")
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and _q(dsn, "SHOW synchronous_standby_names") != "pgc_nosuch":
            time.sleep(0.05)
        b.execute("SET synchronous_commit = on")
        b.execute("BEGIN")
        b.execute(f"UPDATE {t} SET v = 5 WHERE id BETWEEN 1 AND 10")
        bth = rl1._run_a(b, "COMMIT", {})
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if _q(dsn, f"SELECT count(*) FROM pg_stat_activity WHERE pid = {b.info.backend_pid} "
                       "AND wait_event = 'SyncRep'") == "1":
                w = "yes"
                break
            time.sleep(0.05)
        a.execute("SET statement_timeout = '30s'")
        a.execute("SET synchronous_commit = local")
        if fk:
            th = rl1._run_a(a, f"INSERT INTO {t}_c VALUES (1)", got)
        else:
            a.execute("BEGIN")
            th = rl1._run_a(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got)
        th.join(60)
        if not fk:
            a.execute("ROLLBACK")
    finally:
        for g in ("synchronous_standby_names", "synchronous_commit"):
            try:
                rl1._one(dsn, f"ALTER SYSTEM RESET {g}")
            except psycopg.Error:
                pass
        rl1._one(dsn, "SELECT pg_reload_conf()")
        if "bth" in locals():
            bth.join(30)
        a.close()
        b.close()
    return f"sync:{w} a:{got.get('a', 'no outcome')}"


def _pin_first(dsn):
    t = "pf"
    _fresh(dsn, t)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 900")
    a = psycopg.connect(dsn, autocommit=True)
    got = {}
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
        a.execute("SET pgcolumnar.row_lock_count_hold = 'pin'")
        a.execute("BEGIN")
        th = rl1._run_a(a, f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE", got)
        h = _in_hold(dsn, a.info.backend_pid)
        r = _q(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
        th.join(60)
        a.execute("ROLLBACK")
    finally:
        a.close()
    return f"hold:{h} rw:{r} a:{got.get('a', 'no outcome')}"


def _blocked_by(dsn, pid, names, seconds=20):
    """poll until the backend pid waits in the lock manager -> the sessions it waits for"""
    deadline = time.monotonic() + seconds
    with psycopg.connect(dsn, autocommit=True) as w:
        while time.monotonic() < deadline:
            if w.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted",
                         (pid,)).fetchone()[0] > 0:
                got = w.execute("SELECT pg_blocking_pids(%s)", (pid,)).fetchone()[0] or []
                return ",".join(sorted({names.get(b, "?") for b in got})) or "-"
            time.sleep(0.05)
    return "timeout"


def _run_into(conn, sql, got, key):
    def go():
        try:
            got[key] = rl1._outcome(conn.execute(sql))
        except psycopg.Error as exc:
            got[key] = rl1._err(exc)
    th = threading.Thread(target=go, daemon=True)
    th.start()
    return th


def _pin_wait(dsn, t, lmode, wsql):
    """R rewrites row 950's group and stays open, L locks row 950 and waits for R's pin,
    W writes row 950 and waits, R commits (#2461) -> as the shell's pinwait()

    Once R commits, L and W both follow the rewrite's map to the moved row (#2425 M),
    and nothing orders them: W, autocommit, could write the moved row and commit before
    L locked it, and then never waited for L (jdatcmd, #2516 review). So W pauses at the
    'rewritten' hold, after it read that the row moved and before it goes on, and held
    reads W in that hold with no row tag once L's lock has returned."""
    _fresh(dsn, t)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 100 AND 900")
    r = psycopg.connect(dsn, options="-c statement_timeout=30s")
    lc = psycopg.connect(dsn, options="-c statement_timeout=30s")
    wc = psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=30s")
    got = {}
    try:
        rw = rl1._outcome(r.execute(f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)"))
        names = {r.info.backend_pid: "R", lc.info.backend_pid: "L", wc.info.backend_pid: "W"}
        lt = _run_into(lc, f"SELECT id FROM {t} WHERE id = 950 {lmode}", got, "L")
        lw = _blocked_by(dsn, lc.info.backend_pid, names)
        wc.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        wc.execute("SET pgcolumnar.row_lock_count_hold = 'rewritten'")
        wt = _run_into(wc, wsql, got, "W")
        ww = _blocked_by(dsn, wc.info.backend_pid, names)
        r.commit()
        lt.join(60)
        held = _in_hold_tags(dsn, wc.info.backend_pid, 0)
        then = _blocked_by(dsn, wc.info.backend_pid, names)
        lc.rollback()
        wt.join(60)
    finally:
        r.close()
        lc.close()
        wc.close()
    return (f"rw:{rw} l:{lw} w:{ww} L:{got.get('L', 'no outcome')} held:{held} then:{then} "
            f"W:{got.get('W', 'no outcome')}")


def _pin_wait_first(dsn):
    """b's DELETE of row 950 pauses between publish and tag test, c runs compact_rewrite,
    a locks row 950 (#2461). Since #2543 b holds the group's pin from before its mark, so
    c skips the group and a waits for b -> as the shell's pinwaitfirst()"""
    t = "pwf"
    _fresh(dsn, t)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 100 AND 900")
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=30s")
    c = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 2000 FOR KEY SHARE").fetchall()
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W", c.info.backend_pid: "R"}
        b.execute("SET pgcolumnar.row_lock_hold_ms = 6000")
        b.execute("SET pgcolumnar.row_lock_count_hold = 'test'")
        bt = _run_into(b, f"DELETE FROM {t} WHERE id = 950", got, "W")
        h = _in_hold(dsn, b.info.backend_pid)
        rw = rl1._outcome(c.execute(f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)"))
        at = _run_into(a, f"SELECT id FROM {t} WHERE id = 950 FOR UPDATE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        c.commit()
        bt.join(60)
        at.join(60)
        a.rollback()
    finally:
        a.close()
        b.close()
        c.close()
    return (f"hold:{h} rw:{rw} l:{lw} L:{got.get('L', 'no outcome')} "
            f"W:{got.get('W', 'no outcome')}")


def _blocked_by_who(dsn, pid, names):
    """the sessions the backend pid waits for now, by name, or -"""
    with psycopg.connect(dsn, autocommit=True) as w:
        got = w.execute("SELECT pg_blocking_pids(%s)", (pid,)).fetchone()[0] or []
    return ",".join(sorted({names.get(b, "?") for b in got})) or "-"


def _xid_wait(dsn):
    """a waits on the xid of b's DELETE, paused between publish and tag test (#2461)
    -> as the shell's xidwait()"""
    t = "xw"
    _fresh(dsn, t)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=30s")
    got = {}
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 2 FOR KEY SHARE").fetchall()
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W"}
        b.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        b.execute("SET pgcolumnar.row_lock_count_hold = 'test'")
        bt = _run_into(b, f"DELETE FROM {t} WHERE id = 1", got, "W")
        h = _in_hold(dsn, b.info.backend_pid)
        at = _run_into(a, f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        bt.join(60)
        at.join(60)
        a.rollback()
    finally:
        a.close()
        b.close()
    return f"hold:{h} l:{lw} L:{got.get('L', 'no outcome')} W:{got.get('W', 'no outcome')}"


def _follow_xid(dsn):
    """a's follow waits on the xid of b's DELETE of the new version, paused between
    publish and tag test (#2461) -> as the shell's followxid()"""
    t = "fx"
    _fresh(dsn, t)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 3000 FOR KEY SHARE").fetchall()
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W"}
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        b.execute("SET pgcolumnar.row_lock_count_hold = 'test'")

        def bgo():
            try:
                got["W"] = rl1._outcome(b.execute(f"DELETE FROM {t} WHERE id = 1"))
                b.commit()
            except psycopg.Error as exc:
                got["W"] = rl1._err(exc)
                b.rollback()
        bt = threading.Thread(target=bgo, daemon=True)
        bt.start()
        h = _in_hold(dsn, b.info.backend_pid)
        at = _run_into(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        bt.join(60)
        at.join(60)
        a.rollback()
    finally:
        a.close()
        b.close()
    return f"hold:{h} l:{lw} L:{got.get('L', 'no outcome')} W:{got.get('W', 'no outcome')}"


def _follow_reread(dsn):
    """a's follow waited on savepoint s, which aborts; a takes the new version's tag again.
    b's second delete is then refused by a's tag, takes its mark back and waits for a (#2471
    review, B3), so a is granted ahead of it -> as the shell's followreread()"""
    t = "fr"
    _fresh(dsn, t)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 3000 FOR KEY SHARE").fetchall()
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W"}
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("SAVEPOINT s")
        b.execute(f"DELETE FROM {t} WHERE id = 1")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 2000")
        a.execute("SET pgcolumnar.row_lock_count_hold = 'locker'")
        at = _run_into(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)

        b.execute("ROLLBACK TO s")
        h = _in_hold_tags(dsn, a.info.backend_pid, 3)

        def bgo():
            try:
                got["W"] = rl1._outcome(b.execute(f"DELETE FROM {t} WHERE id = 1"))
                b.commit()
            except psycopg.Error as exc:
                got["W"] = rl1._err(exc)
                b.rollback()
        bt = threading.Thread(target=bgo, daemon=True)
        bt.start()
        ww = _blocked_by(dsn, b.info.backend_pid, names)
        at.join(60)
        bw = 1 if "L" in _blocked_by_who(dsn, b.info.backend_pid, names).split(",") else 0
        a.rollback()
        a.execute("RESET pgcolumnar.row_lock_hold_ms")
        a.execute("RESET pgcolumnar.row_lock_count_hold")
        a.rollback()
        bt.join(60)
    finally:
        a.close()
        b.close()
    return (f"l:{lw} hold:{h} w:{ww} L:{got.get('L', 'no outcome')} bwait:{bw} "
            f"W:{got.get('W', 'no outcome')}")


def _follow_passed(dsn):
    """a's follow waited on savepoint s, which aborts; a pauses at the 'retake' hold holding
    no tag of the new version, and b deletes it again, passing its tag test. a then takes
    the tag again, reads the marks again and waits for b (NOREREAD) -> as the shell's
    followpassed()"""
    t = "fq"
    _fresh(dsn, t)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W"}
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("SAVEPOINT s")
        b.execute(f"DELETE FROM {t} WHERE id = 1")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        a.execute("SET pgcolumnar.row_lock_count_hold = 'retake'")
        at = _run_into(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        b.execute("ROLLBACK TO s")
        h = _in_hold(dsn, a.info.backend_pid)
        try:
            wo = rl1._outcome(b.execute(f"DELETE FROM {t} WHERE id = 1"))
        except psycopg.Error as exc:
            wo = rl1._err(exc)
        then = _blocked_by(dsn, a.info.backend_pid, names)
        b.commit()
        at.join(60)
        a.rollback()
        a.execute("RESET pgcolumnar.row_lock_hold_ms")
        a.execute("RESET pgcolumnar.row_lock_count_hold")
        a.rollback()
    finally:
        a.close()
        b.close()
    return f"l:{lw} hold:{h} W:{wo} then:{then} L:{got.get('L', 'no outcome')}"


def _probe_pin(dsn, t, am, csql):
    """c holds row 950's group pin (or, on heap, a table lock), a locks row 950 FOR UPDATE
    and waits, c rolls back (#2461 review B1) -> as the shell's probepin()"""
    _fresh(dsn, t, am)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 100 AND 900")
    c = psycopg.connect(dsn, options="-c statement_timeout=30s")
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        cur = c.execute(csql.format(t=t))
        if cur.description:
            cur.fetchall()
        names = {a.info.backend_pid: "L", c.info.backend_pid: "R"}
        at = _run_into(a, f"SELECT id FROM {t} WHERE id = 950 FOR UPDATE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        c.rollback()
        at.join(60)
        w = _state(dsn, f"UPDATE {t} SET v = 7 WHERE id = 950")
        a.rollback()
    finally:
        a.close()
        c.close()
    return f"l:{lw} L:{got.get('L', 'no outcome')} upd:{w}"


def _probe_xid(dsn, t, am):
    """b's DELETE of row 1 is open, a locks row 1 FOR UPDATE and waits on b, b rolls back
    (#2461 review B1) -> as the shell's probexid()"""
    _fresh(dsn, t, am)
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        b.execute(f"DELETE FROM {t} WHERE id = 1")
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W"}
        at = _run_into(a, f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        b.rollback()
        at.join(60)
        w = _state(dsn, f"UPDATE {t} SET v = 7 WHERE id = 1")
        a.rollback()
    finally:
        a.close()
        b.close()
    return f"l:{lw} L:{got.get('L', 'no outcome')} upd:{w}"


def _follow_retake(dsn, t, am):
    """a's FOR KEY SHARE follows to a version a savepoint deletes, s rolls back and b
    commits; a holds the new version in KEY SHARE (#2461 review B1)
    -> as the shell's followretake()"""
    _fresh(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 3000 FOR KEY SHARE").fetchall()
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W"}
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("SAVEPOINT s")
        b.execute(f"DELETE FROM {t} WHERE id = 1")
        at = _run_into(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got, "L")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        b.execute("ROLLBACK TO s")
        b.commit()
        at.join(60)
        k = _state(dsn, f"UPDATE {t} SET id = -1 WHERE id = 1")
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
        n = _state(dsn, f"UPDATE {t} SET v = 7 WHERE id = 1")
        a.rollback()
    finally:
        a.close()
        b.close()
    return f"l:{lw} L:{got.get('L', 'no outcome')} key:{k} del:{d} nokey:{n}"


def _follow_held(dsn):
    """review N2: a REPEATABLE READ writer of a version the follow moved on past, still
    holding its tag -> as the shell's followheld()"""
    t = "fh"
    _fresh(dsn, t)
    b = _held(dsn, f"UPDATE {t} SET v = 5 WHERE id BETWEEN 1 AND 10")
    b.execute(f"SELECT count(*) FROM {t}").fetchone()
    a = psycopg.connect(dsn, autocommit=True)
    c = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        a.execute("BEGIN")
        names = {a.info.backend_pid: "L", b.info.backend_pid: "W", c.info.backend_pid: "R"}
        th = rl1._run_a(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got)
        h = _in_hold_pins(dsn, a.info.backend_pid, 1, 1)
        b.commit()
        b.execute("SET statement_timeout = '30s'")
        b.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        b.execute(f"SELECT count(*) FROM {t}").fetchone()
        x = _q(dsn, f"UPDATE {t} SET v = 6 WHERE id = 1 RETURNING 'ok'")
        c.execute(f"DELETE FROM {t} WHERE id = 1")
        lw = _blocked_by(dsn, a.info.backend_pid, names)
        bt = _run_into(b, f"DELETE FROM {t} WHERE id = 1", got, "B")
        bt.join(2)
        if bt.is_alive():
            bw = "waits:" + _blocked_by(dsn, b.info.backend_pid, names)
            with psycopg.connect(dsn, autocommit=True) as w:
                bw += " lk:" + str(w.execute(
                    "SELECT string_agg(locktype || ':' || objsubid, ',') FROM pg_locks "
                    "WHERE pid = %s AND NOT granted", (b.info.backend_pid,)).fetchone()[0])
        else:
            bw = "none"
        c.rollback()
        th.join(60)
        a.execute("ROLLBACK")
        a.execute("RESET pgcolumnar.row_lock_hold_ms")
        bt.join(60)
        b.rollback()
    finally:
        a.close()
        b.close()
        c.close()
    return (f"hold:{h} x:{x} l:{lw} bwait:{bw} B:{got.get('B', 'no outcome')} "
            f"L:{got.get('a', 'no outcome')}")


def _fk_pin(dsn):
    """Step 5b: a child INSERT's FK check pauses before its pin while the rewrite
    moves the parent row; as the shell's fkpin()."""
    t = "fk5"
    _fresh(dsn, t)
    rl1._one(dsn, f"CREATE TABLE {t}_c (pid int REFERENCES {t} (id))")
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 900")
    a = psycopg.connect(dsn, autocommit=True)
    got = {}
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
        a.execute("SET pgcolumnar.row_lock_count_hold = 'pin'")
        a.execute("BEGIN")
        th = rl1._run_a(a, f"INSERT INTO {t}_c VALUES (1)", got)
        h = _in_hold(dsn, a.info.backend_pid)
        r = _q(dsn, f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
        th.join(60)
        a.execute("ROLLBACK")
    finally:
        a.close()
    return f"hold:{h} rw:{r} a:{got.get('a', 'no outcome')}"


def _rc_vacuum(dsn):
    t = "rv"
    _fresh(dsn, t)
    rl1._one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 1000")
    a = _held(dsn, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE")
    try:
        rl1._one(dsn, f"UPDATE {t} SET v = 5 WHERE id = 1")
        a.execute("SELECT 1")
        g0 = _groups(dsn, t)
        rl1._quiet(dsn, f"VACUUM {t}")
        g1 = _groups(dsn, t)
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
    finally:
        a.rollback()
        a.close()
    return f"groups:{g0}->{g1}|del:{d}"


def _in_hold_gate(dsn, pid):
    """yes once the backend pid holds the gate (class 115) and is paused at a hold point"""
    deadline = time.monotonic() + 10
    with psycopg.connect(dsn, autocommit=True) as w:
        while time.monotonic() < deadline:
            if w.execute("SELECT count(*) FROM pg_stat_activity a WHERE a.pid = %s "
                         "AND a.wait_event_type = 'Extension' AND EXISTS (SELECT 1 FROM pg_locks l "
                         "WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 115 "
                         "AND l.granted)", (pid,)).fetchone()[0] > 0:
                return "yes"
            time.sleep(0.05)
    return "timeout"


def _gate_pass(dsn, am):
    """a holds FOR KEY SHARE on row 2000, c deletes row 5 and pauses holding the gate in its
    tag test, then a FOR UPDATE NOWAIT of row 1 and a FOR UPDATE SKIP LOCKED over rows 1 to
    3 (#2095 gate review) -> as the shell's gatepass()"""
    t = "gp" + am[0]
    _fresh(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    c = psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=30s")
    got = {}
    h = "-"
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 2000 FOR KEY SHARE").fetchall()
        c.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
        c.execute("SET pgcolumnar.row_lock_count_hold = 'gate'")
        ct = _run_into(c, f"DELETE FROM {t} WHERE id = 5", got, "D")
        if am == "pgcolumnar":
            h = _in_hold_gate(dsn, c.info.backend_pid)
        nw = _q(dsn, f"SELECT id FROM {t} WHERE id = 1 FOR UPDATE NOWAIT") or "none"
        sk = _q(dsn, f"SELECT id FROM {t} WHERE id BETWEEN 1 AND 3 ORDER BY id LIMIT 1 "
                     "FOR UPDATE SKIP LOCKED") or "none"
        ct.join(60)
        a.rollback()
    finally:
        a.close()
        c.close()
    return f"hold:{h} nowait:{nw} skip:{sk} del:{got.get('D', 'no outcome')}"


def _fresh4(dsn, t, am="pgcolumnar"):
    """_fresh, with rows 3001 to 4000 added -> as the shell's fresh4()"""
    _fresh(dsn, t, am)
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0 FROM generate_series(3001, 4000) g")


def _budget(dsn, pid):
    """the row tags and group pins pid holds, and its gate locks -> as the shell's budget()"""
    with psycopg.connect(dsn, autocommit=True) as w:
        return w.execute("SELECT count(*) FILTER (WHERE objsubid IN (114, 116)) || ',' || "
                         "count(*) FILTER (WHERE objsubid = 115) FROM pg_locks "
                         "WHERE pid = %s AND locktype = 'advisory' AND granted", (pid,)).fetchone()[0]


def _esc_pair(dsn, am, m1, m2, i):
    """a locks rows 1 to 1022 in m1 and b rows 2001 to 3022 in m2, the 1024 the budget
    allows each, then a locks rows 1023 to 1100 and b rows 3023 to 3100 and row 1050,
    both past the budget (#2095 gate review, B1) -> as the shell's escpair()"""
    t = f"ep{am[0]}{i}"
    _fresh4(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    pre = "-"
    try:
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1022 ORDER BY id {m1}) s").fetchall()
        b.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 2001 AND 3022 "
                  f"ORDER BY id {m2}) s").fetchall()
        if am == "pgcolumnar":
            pre = f"{_budget(dsn, a.info.backend_pid)}/{_budget(dsn, b.info.backend_pid)}"
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 1023 AND 1100 "
                  f"ORDER BY id {m1}) s").fetchall()
        bt = _run_into(b, f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 3023 AND 3100 "
                          f"OR id = 1050 ORDER BY id DESC {m2}) s", got, "b")
        with psycopg.connect(dsn, autocommit=True) as w:
            o = rl1._watch(w, b.info.backend_pid, bt)
        a.rollback()
        bt.join(60)
        b.rollback()
    finally:
        a.close()
        b.close()
    return f"pre:{pre} b:{o}"


def _cross_pass(dsn, am):
    """a locks rows 1 to 1500 FOR KEY SHARE and escalates, then a FOR UPDATE NOWAIT of row
    1400 (#2095 gate review) -> as the shell's crosspass()"""
    t = "cp" + am[0]
    _fresh4(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    try:
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1500 ORDER BY id "
                  "FOR KEY SHARE) s").fetchall()
        r = _q(dsn, f"SELECT id FROM {t} WHERE id = 1400 FOR UPDATE NOWAIT") or "none"
        a.rollback()
    finally:
        a.close()
    return r


def _gate_queue(dsn, am):
    """a holds FOR KEY SHARE on row 3900, c deletes row 3500 and pauses holding the gate,
    b escalates over rows 1 to 1500 FOR UPDATE, then a FOR UPDATE NOWAIT of row 2000
    (#2095 gate review, B2) -> as the shell's gatequeue()"""
    t = "gq" + am[0]
    _fresh4(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    c = psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=30s")
    got = {}
    h = "-"
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 3900 FOR KEY SHARE").fetchall()
        c.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
        c.execute("SET pgcolumnar.row_lock_count_hold = 'gate'")
        ct = _run_into(c, f"DELETE FROM {t} WHERE id = 3500", got, "D")
        if am == "pgcolumnar":
            h = _in_hold_gate(dsn, c.info.backend_pid)
        bt = _run_into(b, f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1500 "
                          "ORDER BY id FOR UPDATE) s", got, "E")
        time.sleep(1)
        nw = _q(dsn, f"SELECT id FROM {t} WHERE id = 2000 FOR UPDATE NOWAIT") or "none"
        ct.join(60)
        bt.join(60)
        b.rollback()
        a.rollback()
    finally:
        a.close()
        b.close()
        c.close()
    return f"hold:{h} nowait:{nw} esc:{got.get('E', 'no outcome')} del:{got.get('D', 'no outcome')}"


def _queue_cycle(dsn, am):
    """a escalates FOR SHARE over rows 1 to 1500, b reaches the budget with FOR SHARE, c's
    FOR UPDATE of row 3900 queues at the FOR SHARE gate, a updates row 2500 and waits for
    b, then b's FOR SHARE goes past the budget (#2095 gate review) -> as the shell's
    queuecycle()"""
    t = "qc" + am[0]
    _fresh4(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=120s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    c = psycopg.connect(dsn, options="-c statement_timeout=120s")
    got = {}
    pre = "-"
    try:
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1500 ORDER BY id FOR SHARE) s").fetchall()
        b.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 2001 AND 3022 "
                  "ORDER BY id FOR SHARE) s").fetchall()
        if am == "pgcolumnar":
            pre = _budget(dsn, b.info.backend_pid)
        with psycopg.connect(dsn, autocommit=True) as w:
            ct = _run_into(c, f"SELECT id FROM {t} WHERE id = 3900 FOR UPDATE", got, "c")
            co = rl1._watch(w, c.info.backend_pid, ct)
            at = _run_into(a, f"UPDATE {t} SET v = 7 WHERE id = 2500", got, "a")
            ao = rl1._watch(w, a.info.backend_pid, at)
        try:
            bo = rl1._outcome(b.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN "
                                        "3023 AND 3100 ORDER BY id FOR SHARE) s"))
        except psycopg.Error as exc:
            bo = rl1._err(exc)
        b.rollback()
        at.join(60)
        a.rollback()
        ct.join(60)
        c.rollback()
    finally:
        a.close()
        b.close()
        c.close()
    return f"pre:{pre} c:{co} a:{ao} b:{bo}"


def _wait_holds(dsn, am):
    """a escalates FOR SHARE over rows 1 to 1500, b reaches the budget with FOR KEY SHARE,
    c's FOR UPDATE of row 3900 waits at the FOR SHARE gate, then b's FOR KEY SHARE goes
    past the budget (#2095 gate review) -> as the shell's waitholds()"""
    t = "wh" + am[0]
    _fresh4(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    c = psycopg.connect(dsn, options="-c statement_timeout=120s")
    got = {}
    pre = "-"
    try:
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1500 ORDER BY id FOR SHARE) s").fetchall()
        b.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 2001 AND 3022 "
                  "ORDER BY id FOR KEY SHARE) s").fetchall()
        if am == "pgcolumnar":
            pre = _budget(dsn, b.info.backend_pid)
        with psycopg.connect(dsn, autocommit=True) as w:
            ct = _run_into(c, f"SELECT id FROM {t} WHERE id = 3900 FOR UPDATE", got, "c")
            co = rl1._watch(w, c.info.backend_pid, ct)
        try:
            bo = rl1._outcome(b.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN "
                                        "3023 AND 3100 ORDER BY id FOR KEY SHARE) s"))
        except psycopg.Error as exc:
            bo = rl1._err(exc)
        b.rollback()
        a.rollback()
        ct.join(60)
        c.rollback()
    finally:
        a.close()
        b.close()
        c.close()
    return f"pre:{pre} c:{co} b:{bo}"


def _esc_cycle(dsn, am):
    """b holds row 9 and rows 2001 to 3020 FOR UPDATE, the 1024 the budget allows, a
    escalates over rows 100 to 1200 and waits for row 9, then b locks rows 3021 to 3100
    and row 150, past the budget (#2095 gate review) -> as the shell's esccycle()"""
    t = "ec" + am[0]
    _fresh4(dsn, t, am)
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    pre = "-"
    try:
        b.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id = 9 OR id BETWEEN 2001 AND 3020 "
                  "ORDER BY id FOR UPDATE) s").fetchall()
        if am == "pgcolumnar":
            pre = _budget(dsn, b.info.backend_pid)
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 100 AND 1200 "
                  "ORDER BY id FOR UPDATE) s").fetchall()
        at = _run_into(a, f"SELECT id FROM {t} WHERE id = 9 FOR UPDATE", got, "a")
        with psycopg.connect(dsn, autocommit=True) as w:
            rl1._watch(w, a.info.backend_pid, at)
        bt = _run_into(b, f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 3021 AND 3100 "
                          "OR id = 150 ORDER BY id DESC FOR UPDATE) s", got, "b")
        at.join(60)
        bt.join(60)
        a.rollback()
        b.rollback()
    finally:
        a.close()
        b.close()
    return f"pre:{pre} dl:{sum(1 for k in ('a', 'b') if got.get(k) == '40P01')}"


def _upsert_carried_key(dsn, am):
    """#2474 review: a key-changing ON CONFLICT DO UPDATE whose statement snapshot
    predates a concurrent non-key UPDATE must still wait for an open child INSERT's
    carried FOR KEY SHARE and leave no orphan -> as the shell's upsert_carried_key()"""
    tp = "uck" + am[0]
    tc = tp + "_c"
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {tc}, {tp} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {tp} (id int PRIMARY KEY, v int) USING {am}")
    rl1._one(dsn, f"CREATE TABLE {tc} (pid int REFERENCES {tp}(id))")
    rl1._one(dsn, f"INSERT INTO {tp} VALUES (1, 1)")
    a = _held(dsn, f"INSERT INTO {tc} VALUES (1)")
    b = _held(dsn, f"UPDATE {tp} SET v = 2 WHERE id = 1")
    c = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        ct = _run_into(c, f"INSERT INTO {tp} VALUES (1, 99) "
                          "ON CONFLICT (id) DO UPDATE SET id = 2, v = 99", got, "u2")
        with psycopg.connect(dsn, autocommit=True) as w:
            rl1._watch(w, c.info.backend_pid, ct)
        b.commit()
        with psycopg.connect(dsn, autocommit=True) as w:
            w2 = rl1._watch(w, c.info.backend_pid, ct)
        a.commit()
        ct.join(60)
        if got.get("u2", "").startswith("ok"):
            c.commit()
        else:
            c.rollback()
    finally:
        a.close()
        b.close()
        c.close()
    orphans = rl1._read(dsn, f"SELECT count(*) FROM {tc} WHERE NOT EXISTS "
                             f"(SELECT 1 FROM {tp} WHERE {tp}.id = {tc}.pid)")
    return f"w:{w2} u2:{got.get('u2', 'no outcome')} orphans:{orphans}"


def _upsert_carried_nokey(dsn, am):
    """#2474 review: a non-key ON CONFLICT DO UPDATE whose statement snapshot predates
    a concurrent non-key UPDATE must still carry an open child INSERT's FOR KEY SHARE
    forward so a DELETE waits -> as the shell's upsert_carried_nokey()"""
    tp = "ucn" + am[0]
    tc = tp + "_c"
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {tc}, {tp} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {tp} (id int PRIMARY KEY, v int) USING {am}")
    rl1._one(dsn, f"CREATE TABLE {tc} (pid int REFERENCES {tp}(id))")
    rl1._one(dsn, f"INSERT INTO {tp} VALUES (1, 1)")
    a = _held(dsn, f"INSERT INTO {tc} VALUES (1)")
    b = _held(dsn, f"UPDATE {tp} SET v = 2 WHERE id = 1")
    c = psycopg.connect(dsn, options="-c statement_timeout=30s")
    got = {}
    try:
        ct = _run_into(c, f"INSERT INTO {tp} VALUES (1, 99) "
                          "ON CONFLICT (id) DO UPDATE SET v = 99", got, "u2")
        with psycopg.connect(dsn, autocommit=True) as w:
            rl1._watch(w, c.info.backend_pid, ct)
        b.commit()
        ct.join(60)
        if got.get("u2", "").startswith("ok"):
            c.commit()
        else:
            c.rollback()
        d = _state(dsn, f"DELETE FROM {tp} WHERE id = 1")
        a.commit()
    finally:
        a.close()
        b.close()
        c.close()
    orphans = rl1._read(dsn, f"SELECT count(*) FROM {tc} WHERE NOT EXISTS "
                             f"(SELECT 1 FROM {tp} WHERE {tp}.id = {tc}.pid)")
    return f"u2:{got.get('u2', 'no outcome')} del:{d} orphans:{orphans}"


def _expire_carried(dsn):
    """#2474 review: expire skips a group holding a moved row whose carried record
    names an open child INSERT's FOR KEY SHARE, and retires it once the holder ends
    -> as the shell's expire_carried()"""
    tp, tc = "ecp", "ecc"
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {tc}, {tp} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {tp} (id int PRIMARY KEY, ts timestamptz NOT NULL, v int) USING pgcolumnar")
    rl1._one(dsn, f"SELECT pgcolumnar.set_options('{tp}', ttl_column => 'ts', ttl_interval => '1 day')")
    rl1._one(dsn, f"CREATE TABLE {tc} (pid int REFERENCES {tp}(id))")
    rl1._one(dsn, f"INSERT INTO {tp} VALUES (1, now() - interval '10 days', 1)")
    a = _held(dsn, f"INSERT INTO {tc} VALUES (1)")
    try:
        rl1._one(dsn, f"UPDATE {tp} SET v = 2 WHERE id = 1")
        live = _q(dsn, f"SELECT pgcolumnar.expire('{tp}')")
        a.commit()
    finally:
        a.close()
    orphans = rl1._read(dsn, f"SELECT count(*) FROM {tc} WHERE NOT EXISTS "
                             f"(SELECT 1 FROM {tp} WHERE {tp}.id = {tc}.pid)")
    rl1._one(dsn, f"DELETE FROM {tc}")
    ended = _q(dsn, f"SELECT pgcolumnar.expire('{tp}')")
    return f"live:{live}|orphans:{orphans} ended:{ended}"


def _esc_skip_no_leak(dsn, am):
    """#2474 review: past the budget on table A, a SKIP LOCKED on table B that skips
    a busy row (tag-busy or writer-marked) must not leak storage gates on table B
    -> as the shell's esc_skip_no_leak()"""
    ta, tb = "esa" + am[0], "esb" + am[0]
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {ta}, {tb} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {ta} (id int PRIMARY KEY, v int) USING {am}")
    rl1._one(dsn, f"CREATE TABLE {tb} (id int PRIMARY KEY, v int) USING {am}")
    if am == "pgcolumnar":
        rl1._one(dsn, f"SELECT pgcolumnar.set_options('{ta}', stripe_row_limit => 1000)")
    rl1._one(dsn, f"INSERT INTO {ta} SELECT g, 0 FROM generate_series(1, 1022) g")
    rl1._one(dsn, f"INSERT INTO {tb} VALUES (1, 0), (2, 0), (3, 0)")
    a = psycopg.connect(dsn, options="-c statement_timeout=30s -c lock_timeout=3s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s -c lock_timeout=3s")
    pre = "-"
    skip1 = free1 = skip2 = free2 = "err"
    try:
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {ta} ORDER BY id FOR KEY SHARE) s").fetchall()
        if am == "pgcolumnar":
            pre = _budget(dsn, a.info.backend_pid)
        b.execute(f"SELECT id FROM {tb} WHERE id = 1 FOR UPDATE").fetchall()
        try:
            skip1 = a.execute(f"SELECT count(*) FROM (SELECT id FROM {tb} WHERE id = 1 "
                              "FOR UPDATE SKIP LOCKED) s").fetchone()[0]
        except psycopg.Error as exc:
            skip1 = rl1._err(exc)
            a.rollback()
        free1 = _q(dsn, f"SELECT 'ok:' || id FROM {tb} WHERE id = 3 FOR UPDATE NOWAIT")
        b.rollback()
        try:
            b.execute(f"DELETE FROM {tb} WHERE id = 2")
        except psycopg.Error as exc:
            skip2 = rl1._err(exc)
            b.rollback()
        else:
            try:
                skip2 = a.execute(f"SELECT count(*) FROM (SELECT id FROM {tb} WHERE id = 2 "
                                  "FOR UPDATE SKIP LOCKED) s").fetchone()[0]
            except psycopg.Error as exc:
                skip2 = rl1._err(exc)
                a.rollback()
        free2 = _q(dsn, f"SELECT 'ok:' || id FROM {tb} WHERE id = 3 FOR UPDATE NOWAIT")
        b.rollback()
        a.rollback()
    finally:
        a.close()
        b.close()
    return f"pre:{pre} skip1:{skip1} free1:{free1} skip2:{skip2} free2:{free2}"


def _esc_skip_follow_no_leak(dsn, am):
    """#2474 review: escalated FOR KEY SHARE SKIP LOCKED following an open non-key
    UPDATE + DELETE chain must release every gate count it took (OK and ALREADY_HELD)
    -> as the shell's esc_skip_follow_no_leak()"""
    ta, tb = "esfa" + am[0], "esfb" + am[0]
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {ta}, {tb} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {ta} (id int PRIMARY KEY, v int) USING {am}")
    rl1._one(dsn, f"CREATE TABLE {tb} (id int PRIMARY KEY, v int) USING {am}")
    if am == "pgcolumnar":
        rl1._one(dsn, f"SELECT pgcolumnar.set_options('{ta}', stripe_row_limit => 1000)")
    rl1._one(dsn, f"INSERT INTO {ta} SELECT g, 0 FROM generate_series(1, 1022) g")
    rl1._one(dsn, f"INSERT INTO {tb} VALUES (1, 0), (2, 0), (3, 0)")
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s -c lock_timeout=3s")
    pre = "-"
    skip = "err"
    gates = "-"
    free = "err"
    try:
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {ta} ORDER BY id FOR KEY SHARE) s").fetchall()
        if am == "pgcolumnar":
            pre = _budget(dsn, a.info.backend_pid)
        b.execute(f"UPDATE {tb} SET v = 1 WHERE id = 1")
        b.execute(f"DELETE FROM {tb} WHERE id = 1")
        a.execute("SAVEPOINT sp")
        try:
            a.execute("SET LOCAL lock_timeout = '2s'")
            skip = str(a.execute(f"SELECT count(*) FROM (SELECT id FROM {tb} WHERE id = 1 "
                                 "FOR KEY SHARE SKIP LOCKED) s").fetchone()[0])
        except psycopg.Error as exc:
            skip = rl1._err(exc)
            a.execute("ROLLBACK TO SAVEPOINT sp")
        if am == "pgcolumnar":
            gates = rl1._read(dsn, "SELECT count(*) FROM pg_locks "
                              f"WHERE pid = {a.info.backend_pid} AND locktype = 'advisory' "
                              "AND objsubid = 115 AND granted")
        free = _q(dsn, f"SELECT 'ok:' || id FROM {tb} WHERE id = 3 FOR UPDATE NOWAIT")
        b.rollback()
        a.rollback()
    finally:
        a.close()
        b.close()
    if am == "pgcolumnar":
        return f"pre:{pre} skip:{skip} gates:{gates} free:{free}"
    return f"pre:{pre} free:{free}"


def _esc_skip_queue_no_leak(dsn, am):
    """#2474 review: escalated FOR KEY SHARE SKIP LOCKED refused by the gate queue alone
    must release ROW_GATE_ESCALATORS so a later escalated FOR UPDATE NOWAIT succeeds
    -> as the shell's esc_skip_queue_no_leak()"""
    ta, tb = "esqa" + am[0], "esqb" + am[0]
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {ta}, {tb} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {ta} (id int PRIMARY KEY, v int) USING {am}")
    rl1._one(dsn, f"CREATE TABLE {tb} (id int PRIMARY KEY, v int) USING {am}")
    if am == "pgcolumnar":
        rl1._one(dsn, f"SELECT pgcolumnar.set_options('{ta}', stripe_row_limit => 1000)")
        rl1._one(dsn, f"SELECT pgcolumnar.set_options('{tb}', stripe_row_limit => 1000)")
    rl1._one(dsn, f"INSERT INTO {ta} SELECT g, 0 FROM generate_series(1, 1022) g")
    rl1._one(dsn, f"INSERT INTO {tb} SELECT g, 0 FROM generate_series(1, 1500) g")
    a = psycopg.connect(dsn, options="-c statement_timeout=30s")
    b = psycopg.connect(dsn, options="-c statement_timeout=30s")
    c = psycopg.connect(dsn, options="-c statement_timeout=30s -c lock_timeout=3s")
    d = psycopg.connect(dsn, options="-c statement_timeout=30s -c lock_timeout=3s")
    pre = "-"
    w = "err"
    skip = "err"
    gates = "-"
    free = "err"
    try:
        a.execute(f"SELECT count(*) FROM (SELECT 1 FROM {tb} WHERE id <= 1100 ORDER BY id FOR KEY SHARE) s").fetchall()
        got = {}
        tb_b = _run_into(b, f"SELECT id FROM {tb} WHERE id = 1 FOR UPDATE", got, "b")
        with psycopg.connect(dsn, autocommit=True) as wc:
            w = rl1._watch(wc, b.info.backend_pid, tb_b)
        c.execute(f"SELECT count(*) FROM (SELECT 1 FROM {ta} ORDER BY id FOR KEY SHARE) s").fetchall()
        if am == "pgcolumnar":
            pre = _budget(dsn, c.info.backend_pid)
        try:
            skip = str(c.execute(f"SELECT count(*) FROM (SELECT id FROM {tb} WHERE id = 1200 "
                                 "FOR KEY SHARE SKIP LOCKED) s").fetchone()[0])
        except psycopg.Error as exc:
            skip = rl1._err(exc)
            c.rollback()
        a.commit()
        tb_b.join(timeout=15)
        b.commit()
        if am == "pgcolumnar":
            gates = rl1._read(dsn, "SELECT count(*) FROM pg_locks "
                              f"WHERE pid = {c.info.backend_pid} AND locktype = 'advisory' "
                              "AND objsubid = 115 AND granted")
        try:
            d.execute(f"SELECT count(*) FROM (SELECT 1 FROM {ta} ORDER BY id FOR KEY SHARE) s").fetchall()
            free = d.execute(f"SELECT 'ok:' || id FROM {tb} WHERE id = 1300 FOR UPDATE NOWAIT").fetchone()[0]
            d.rollback()
        except psycopg.Error as exc:
            free = rl1._err(exc)
            d.rollback()
        c.rollback()
    finally:
        a.close()
        b.close()
        c.close()
        d.close()
    if am == "pgcolumnar":
        return f"pre:{pre} w:{w} skip:{skip} gates:{gates} free:{free}"
    return f"pre:{pre} w:{w} free:{free}"


def _relock_weaker_vs_esc(dsn, am):
    """#2474 review: a session already holding FOR UPDATE on row 1 can re-lock row 1
    FOR KEY SHARE NOWAIT beside an escalator holding FOR UPDATE on other rows
    -> as the shell's relock_weaker_vs_esc()"""
    t = "rwv" + am[0]
    _fresh4(dsn, t, am)
    a = _held(dsn, f"SELECT id FROM {t} WHERE id = 1 FOR UPDATE")
    b = _held(dsn, f"SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id BETWEEN 2 AND 1501 "
                   "ORDER BY id FOR UPDATE) s")
    try:
        try:
            ao = rl1._outcome(a.execute(f"SELECT id FROM {t} WHERE id = 1 FOR KEY SHARE NOWAIT"))
        except psycopg.Error as exc:
            ao = rl1._err(exc)
        a.rollback()
        b.rollback()
    finally:
        a.close()
        b.close()
    return ao


# #2557: id -> (kind, iso, FIRST, d's statement, SECOND); @ is the table
CARRY = {
    "cicirc": ("twice", "rc", "INSERT INTO @_c VALUES (1)", "DELETE FROM @ WHERE id = 1", "INSERT INTO @_c VALUES (1)"),
    "ksksrc": ("twice", "rc", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "DELETE FROM @ WHERE id = 1", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE"),
    "kuksrc": ("twice", "rc", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "UPDATE @ SET id = 9001 WHERE id = 1", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE"),
    "cicirr": ("twice", "rr", "INSERT INTO @_c VALUES (1)", "DELETE FROM @ WHERE id = 1", "INSERT INTO @_c VALUES (1)"),
    "ksksrr": ("twice", "rr", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "DELETE FROM @ WHERE id = 1", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE"),
    "kuksrr": ("twice", "rr", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "UPDATE @ SET id = 9001 WHERE id = 1", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE"),
    "furc": ("twice", "rc", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "DELETE FROM @ WHERE id = 1", "SELECT v FROM @ WHERE id = 1 FOR UPDATE"),
    "uprc": ("twice", "rc", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "DELETE FROM @ WHERE id = 1", "UPDATE @ SET v = 8 WHERE id = 1 RETURNING v"),
    "fksrc": ("follow", "rc", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "DELETE FROM @ WHERE id = 1", ""),
    "fcirc": ("follow", "rc", "INSERT INTO @_c VALUES (1)", "DELETE FROM @ WHERE id = 1", ""),
    "fksrr": ("follow", "rr", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "DELETE FROM @ WHERE id = 1", ""),
    "fcirr": ("follow", "rr", "INSERT INTO @_c VALUES (1)", "DELETE FROM @ WHERE id = 1", ""),
    "fkurc": ("follow", "rc", "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE", "UPDATE @ SET id = 9001 WHERE id = 1", ""),
}
# id, table AM, check name, value. A literal, so compare_to_bash.py can read the names.
CARRY_CHECKS = [
    ("cicirc", "heap", "heap control: at READ COMMITTED, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE",
     "d:waits a:ok D:23503"),
    ("cicirc", "pgcolumnar", "at READ COMMITTED, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE",
     "d:waits a:ok D:23503"),
    ("ksksrc", "heap", "heap control: at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:6 D:ok"),
    ("ksksrc", "pgcolumnar", "at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:6 D:ok"),
    ("kuksrc", "heap", "heap control: at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:6 D:ok"),
    ("kuksrc", "pgcolumnar", "at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:6 D:ok"),
    ("cicirr", "heap", "heap control: at REPEATABLE READ, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE",
     "d:waits a:ok D:23503"),
    ("cicirr", "pgcolumnar", "at REPEATABLE READ, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE",
     "d:waits a:ok D:23503"),
    ("ksksrr", "heap", "heap control: at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:0 D:ok"),
    ("ksksrr", "pgcolumnar", "at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:0 D:ok"),
    ("kuksrr", "heap", "heap control: at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:0 D:ok"),
    ("kuksrr", "pgcolumnar", "at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE",
     "d:waits a:ok:0 D:ok"),
    ("furc", "heap", "heap control: at READ COMMITTED, a FOR UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE",
     "d:waits a:ok:6 D:ok"),
    ("furc", "pgcolumnar", "at READ COMMITTED, a FOR UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE",
     "d:waits a:ok:6 D:ok"),
    ("uprc", "heap", "heap control: at READ COMMITTED, an UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE",
     "d:waits a:ok:8 D:ok"),
    ("uprc", "pgcolumnar", "at READ COMMITTED, an UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE",
     "d:waits a:ok:8 D:ok"),
    ("fksrc", "heap", "heap control: at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:- d:waits paused:- a:ok:0 D:ok"),
    ("fksrc", "pgcolumnar", "at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:yes d:waits paused:yes a:ok:0 D:ok"),
    ("fcirc", "heap", "heap control: at READ COMMITTED, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:- d:waits paused:- a:ok D:23503"),
    ("fcirc", "pgcolumnar", "at READ COMMITTED, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:yes d:waits paused:yes a:ok D:23503"),
    ("fksrr", "heap", "heap control: at REPEATABLE READ, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:- d:waits paused:- a:ok:0 D:ok"),
    ("fksrr", "pgcolumnar", "at REPEATABLE READ, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:yes d:waits paused:yes a:ok:0 D:ok"),
    ("fcirr", "heap", "heap control: at REPEATABLE READ, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:- d:waits paused:- a:ok D:23503"),
    ("fcirr", "pgcolumnar", "at REPEATABLE READ, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it",
     "hold:yes d:waits paused:yes a:ok D:23503"),
    ("fkurc", "heap", "heap control: at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a key UPDATE of the newest one that waits for it",
     "hold:- d:waits paused:- a:ok:0 D:ok"),
    ("fkurc", "pgcolumnar", "at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a key UPDATE of the newest one that waits for it",
     "hold:yes d:waits paused:yes a:ok:0 D:ok"),
]


def _carry_wait(dsn, t, am, kind, iso, first, dsql, second):
    """#2557: a's KeyShare lock is carried to the row's new version by a committed non-key
    UPDATE, and d's DELETE or key UPDATE of that version waits for a; as the shell's
    carrywait(). twice: a then runs second, with no hold point. follow: a's first is
    paused at the follow's pin on the version b wrote, and goes on once d waits. Heap has
    no hold point, so there first ends before the non-key UPDATE."""
    first, dsql, second = (s.replace("@", t) for s in (first, dsql, second))
    _fresh(dsn, t, am)
    rl1._one(dsn, f"CREATE TABLE {t}_c (pid int REFERENCES {t} (id))")
    got = {}
    h = p = "-"
    b = None
    a = psycopg.connect(dsn, autocommit=True)
    d = psycopg.connect(dsn, autocommit=True)
    try:
        a.execute("SET statement_timeout = '30s'")
        d.execute("SET statement_timeout = '30s'")
        begin = "BEGIN ISOLATION LEVEL REPEATABLE READ" if iso == "rr" else "BEGIN"
        if kind == "twice":
            a.execute(begin)
            a.execute(first)
        else:
            b = _held(dsn, f"UPDATE {t} SET v = 5 WHERE id = 1")
            a.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'pin'")
            a.execute(begin)
            th = _run_into(a, first, got, "a")
            if am == "pgcolumnar":
                h = _in_hold_tags(dsn, a.info.backend_pid, 2)
            else:
                th.join(60)
            b.commit()
        rl1._one(dsn, f"UPDATE {t} SET v = 6 WHERE id = 1")
        dt = _run_into(d, dsql, got, "d")
        dw = "waits" if _blocked_by(dsn, d.info.backend_pid, {}, 10) != "timeout" else "none"
        if kind == "twice":
            th = _run_into(a, second, got, "a")
        elif am == "pgcolumnar":
            p = rl1._read(dsn, "SELECT CASE count(*) WHEN 1 THEN 'yes' ELSE 'no' END FROM pg_stat_activity "
                               f"WHERE pid = {a.info.backend_pid} AND wait_event_type = 'Extension'")
        th.join(60)
        a.execute("COMMIT")
        dt.join(60)
    finally:
        a.close()
        d.close()
        if b is not None:
            b.close()
    ao, do = got.get("a", "no outcome"), got.get("d", "no outcome")
    if kind == "twice":
        return f"d:{dw} a:{ao} D:{do}"
    return f"hold:{h} d:{dw} paused:{p} a:{ao} D:{do}"


# #2558 review: a writes the version its own KeyShare lock was carried to
OWN = {"del": "DELETE FROM @ WHERE id = 1", "key": "UPDATE @ SET id = 9001 WHERE id = 1"}
OWN_CHECKS = [
    ("del", "heap", "heap control: at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can DELETE the row"),
    ("del", "pgcolumnar", "at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can DELETE the row"),
    ("key", "heap", "heap control: at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can change the row's key"),
    ("key", "pgcolumnar", "at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can change the row's key"),
]


def _carry_own(dsn, t, am, sql):
    """As the shell's carryown(): a's own KeyShare lock is carried to the row's new version
    by a committed non-key UPDATE, and a then writes that version. It must not wait for
    itself. A lost backend (SELFCARRIED) is an outcome here, not a failed fixture, and
    each arm waits for the server first, so it fails on its own result."""
    for _ in range(150):
        try:
            psycopg.connect(dsn).close()
            break
        except psycopg.OperationalError:
            time.sleep(0.2)
    try:
        _fresh(dsn, t, am)
        with psycopg.connect(dsn, autocommit=True) as a:
            a.execute("SET statement_timeout = '30s'")
            a.execute("BEGIN")
            out = ["locked" for _ in a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE")]
            with psycopg.connect(dsn, autocommit=True) as b:
                out += ["updated" for _ in b.execute(f"UPDATE {t} SET v = 6 WHERE id = 1 RETURNING v")]
            a.execute(sql.replace("@", t))
            a.execute("COMMIT")
            out.append("done")
        return f"{' '.join(out)}|" + rl1._read(dsn, f"SELECT count(*) FROM {t} WHERE id = 1")
    except psycopg.Error as e:
        return f"error {e.sqlstate}"


@pytest.fixture(scope="module")
def rp(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        rl1._one(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        _small3(dsn, "pm")
        r["pmerge"] = _q(dsn, "SELECT pgcolumnar.merge_small_groups('pm')")
        _small3(dsn, "pe")
        r["pexpire"] = _q(dsn, "SELECT pgcolumnar.expire('pe')")
        r["merge"] = _merge_lock(dsn)
        r["mergesplit"] = _merge_split(dsn)
        r["expire"] = _expire_lock(dsn)
        r["expireopen"] = _expire_open(dsn)
        r["record"] = _record(dsn)
        r["followpin"] = _follow_pin(dsn)
        r["followbuf"] = _follow_buffered(dsn)
        r["followcheckheap"] = _follow_check(dsn, "fch", "heap", "-")
        r["followcheck"] = _follow_check(dsn, "fc", "pgcolumnar", "compact_rewrite")
        r["followcheckrc"] = _follow_check(dsn, "fcr", "pgcolumnar", "recluster")
        r["followcheckfkheap"] = _follow_check(dsn, "fchk", "heap", "-", True)
        r["followcheckfk"] = _follow_check(dsn, "fck", "pgcolumnar", "compact_rewrite", True)
        r["followcheckrrheap"] = _follow_check(dsn, "fchrr", "heap", "-", False, True)
        r["followcheckrr"] = _follow_check(dsn, "fcrr", "pgcolumnar", "compact_rewrite", False, True)
        r["followcheckrrrc"] = _follow_check(dsn, "fcrrr", "pgcolumnar", "recluster", False, True)
        r["followcheckrrfkheap"] = _follow_check(dsn, "fchkrr", "heap", "-", True, True)
        r["followcheckrrfk"] = _follow_check(dsn, "fckrr", "pgcolumnar", "compact_rewrite", True, True)
        r["nokeyheap"] = _follow_check(dsn, "fnh", "heap", "-", False, False, True)
        r["nokey"] = _follow_check(dsn, "fn", "pgcolumnar", "compact_rewrite", False, False, True)
        r["nokeyrc"] = _follow_check(dsn, "fnr", "pgcolumnar", "recluster", False, False, True)
        r["nokeyfkheap"] = _follow_check(dsn, "fnhk", "heap", "-", True, False, True)
        r["nokeyfk"] = _follow_check(dsn, "fnk", "pgcolumnar", "compact_rewrite", True, False, True)
        r["nokeyrrheap"] = _follow_check(dsn, "fnhrr", "heap", "-", False, True, True)
        r["nokeyrr"] = _follow_check(dsn, "fnrr", "pgcolumnar", "compact_rewrite", False, True, True)
        r["nokeyrrrc"] = _follow_check(dsn, "fnrrr", "pgcolumnar", "recluster", False, True, True)
        r["nokeyrrfkheap"] = _follow_check(dsn, "fnhkrr", "heap", "-", True, True, True)
        r["nokeyrrfk"] = _follow_check(dsn, "fnkrr", "pgcolumnar", "compact_rewrite", True, True, True)
        r["followtwo"] = _follow_two(dsn)
        r["gonedel"] = _follow_gone(dsn, "fgd", False, "DELETE FROM {t} WHERE id = 1 RETURNING 'ok'")
        r["gonefk"] = _follow_gone(dsn, "fgf", True, "DELETE FROM {t} WHERE id = 1 RETURNING 'ok'")
        r["gonekey"] = _follow_gone(dsn, "fgk", True, "UPDATE {t} SET id = -1 WHERE id = 1 RETURNING 'ok'")
        r["onnokey"] = _follow_gone(dsn, "fgn", False, "UPDATE {t} SET v = 6 WHERE id = 1 RETURNING 'ok'", True)
        r["onnokeyfk"] = _follow_gone(dsn, "fgm", True, "UPDATE {t} SET v = 6 WHERE id = 1 RETURNING 'ok'")
        r["syncplain"] = _sync_wait(dsn, "swp", False)
        r["syncfk"] = _sync_wait(dsn, "swf", True)
        r["vacuum"] = _vacuum_claim(dsn)
        r["pinorder"] = _pin_order(dsn)
        r["pinfirst"] = _pin_first(dsn)
        r["pinwaitdel"] = _pin_wait(dsn, "pwd", "FOR UPDATE", "DELETE FROM pwd WHERE id = 950")
        r["pinwaitks"] = _pin_wait(dsn, "pwk", "FOR KEY SHARE", "DELETE FROM pwk WHERE id = 950")
        r["pinwaitupd"] = _pin_wait(dsn, "pwu", "FOR UPDATE", "UPDATE pwu SET v = 7 WHERE id = 950")
        r["pinwaitfirst"] = _pin_wait_first(dsn)
        r["xidwait"] = _xid_wait(dsn)
        r["followxid"] = _follow_xid(dsn)
        r["followreread"] = _follow_reread(dsn)
        r["followpassed"] = _follow_passed(dsn)
        r["probepinheap"] = _probe_pin(dsn, "pph", "heap", "LOCK TABLE {t} IN EXCLUSIVE MODE")
        r["probepin"] = _probe_pin(dsn, "ppr", "pgcolumnar", "SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
        r["probexidheap"] = _probe_xid(dsn, "pxh", "heap")
        r["probexid"] = _probe_xid(dsn, "pxr", "pgcolumnar")
        r["retakeheap"] = _follow_retake(dsn, "frh", "heap")
        r["retake"] = _follow_retake(dsn, "frt", "pgcolumnar")
        r["followheld"] = _follow_held(dsn)
        r["fkpin"] = _fk_pin(dsn)
        r["rcvacuum"] = _rc_vacuum(dsn)
        r["gatepassheap"] = _gate_pass(dsn, "heap")
        r["gatepass"] = _gate_pass(dsn, "pgcolumnar")
        for i, m1, m2 in ((1, "FOR UPDATE", "FOR UPDATE"), (2, "FOR SHARE", "FOR NO KEY UPDATE"),
                          (3, "FOR KEY SHARE", "FOR SHARE"), (4, "FOR SHARE", "FOR SHARE")):
            r[f"escpairheap{i}"] = _esc_pair(dsn, "heap", m1, m2, i)
            r[f"escpair{i}"] = _esc_pair(dsn, "pgcolumnar", m1, m2, i)
        r["crosspassheap"] = _cross_pass(dsn, "heap")
        r["crosspass"] = _cross_pass(dsn, "pgcolumnar")
        r["gatequeueheap"] = _gate_queue(dsn, "heap")
        r["gatequeue"] = _gate_queue(dsn, "pgcolumnar")
        r["queuecycleheap"] = _queue_cycle(dsn, "heap")
        r["queuecycle"] = _queue_cycle(dsn, "pgcolumnar")
        r["waitholdsheap"] = _wait_holds(dsn, "heap")
        r["waitholds"] = _wait_holds(dsn, "pgcolumnar")
        r["esccycleheap"] = _esc_cycle(dsn, "heap")
        r["esccycle"] = _esc_cycle(dsn, "pgcolumnar")
        r["upskeyheap"] = _upsert_carried_key(dsn, "heap")
        r["upskey"] = _upsert_carried_key(dsn, "pgcolumnar")
        r["upsnokeyheap"] = _upsert_carried_nokey(dsn, "heap")
        r["upsnokey"] = _upsert_carried_nokey(dsn, "pgcolumnar")
        r["expcarried"] = _expire_carried(dsn)
        r["escskipheap"] = _esc_skip_no_leak(dsn, "heap")
        r["escskip"] = _esc_skip_no_leak(dsn, "pgcolumnar")
        r["escskipfollowheap"] = _esc_skip_follow_no_leak(dsn, "heap")
        r["escskipfollow"] = _esc_skip_follow_no_leak(dsn, "pgcolumnar")
        r["escskipqueueheap"] = _esc_skip_queue_no_leak(dsn, "heap")
        r["escskipqueue"] = _esc_skip_queue_no_leak(dsn, "pgcolumnar")
        r["relockheap"] = _relock_weaker_vs_esc(dsn, "heap")
        r["relock"] = _relock_weaker_vs_esc(dsn, "pgcolumnar")
        for i, arm in CARRY.items():
            for am in ("heap", "pgcolumnar"):
                r[("carry", i, am)] = _carry_wait(dsn, f"cw{am[0]}_{i}", am, *arm)
        for k, sql in OWN.items():
            for am in ("heap", "pgcolumnar"):
                r[("own", k, am)] = _carry_own(dsn, f"co{am[0]}_{k}", am, sql)
        r["crashes"] = str(log.read_text(errors="replace").count("terminated by signal") - crashes)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_premise_merge_small_groups(rp, expect):
    expect.text(rp["pmerge"], "3",
                "premise: merge_small_groups merges the three small groups when no row is locked")


def test_premise_expire(rp, expect):
    expect.text(rp["pexpire"], "2",
                "premise: expire retires the two old groups when no row is locked")


def test_merge_skips_a_locked_group(rp, expect):
    expect.text(rp["merge"], "2|kept|moved",
                "merge_small_groups skips the row group of a row held FOR SHARE, and merges the others")


def test_merge_split_run(rp, expect):
    expect.text(rp["mergesplit"], "0|kept|kept",
                "merge_small_groups merges nothing when the locked row's group splits its run into two groups each too small alone")


def test_expire_keeps_a_locked_group(rp, expect):
    expect.text(rp["expire"], "1|1|0",
                "expire keeps the row group of a row held FOR KEY SHARE past its retention, and retires the other old group")


def test_a_row_lock_meets_an_open_expire(rp, expect):
    expect.text(rp["expireopen"], "held:55P03 skip:0 young:ok after:ok",
                "while an expire is still open, FOR UPDATE NOWAIT of a row in a group it retired fails and SKIP LOCKED skips the row, a row in the young group can be locked, and so can the first once the expire rolls back")


def test_rewrite_skips_a_live_record(rp, expect):
    expect.text(rp["record"], "live:kept|del:55P03 ended:moved",
                "compact_rewrite skips the row group of a row whose carried record names a running FOR KEY SHARE, a DELETE of that row waits for it, and once it ends the rewrite moves the row")


def test_follow_pins_the_new_version(rp, expect):
    expect.text(rp["followpin"], "a:ok:0 rw:1 del:55P03",
                "a FOR KEY SHARE that followed an open non-key UPDATE pins only the new version's group: once the UPDATE commits, compact_rewrite rewrites another group, and a DELETE of the new version waits")


def test_follow_pins_a_buffered_version(rp, expect):
    expect.text(rp["followbuf"], "hold:yes a:ok:0 spin:1 bstill:1 rw:0 del:55P03",
                "a FOR KEY SHARE that followed a non-key UPDATE's new version while it was still buffered keeps a rewrite off it, and a DELETE of it waits")


def test_follow_check_heap_control(rp, expect):
    expect.text(rp["followcheckheap"], "hold:- rw:moved a:ok:0 spin:0 tags:0 del:55P03",
                "heap control: a FOR KEY SHARE that followed an open non-key UPDATE is granted, and a DELETE waits after the UPDATE commits and another non-key UPDATE moves the new version")


def test_follow_checks_after_its_pin(rp, expect):
    expect.text(rp["followcheck"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version follows the rewrite's map and is granted at READ COMMITTED, and a DELETE waits")


def test_follow_check_recluster(rp, expect):
    expect.text(rp["followcheckrc"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits and recluster moves the new version follows the rewrite's map and is granted at READ COMMITTED, and a DELETE waits")


def test_follow_check_fk_heap_control(rp, expect):
    expect.text(rp["followcheckfkheap"], "hold:- rw:moved a:ok spin:0 tags:0 del:55P03 orphans:0",
                "heap control: a child INSERT whose foreign-key check followed an open non-key UPDATE succeeds, and a DELETE of the parent waits after the UPDATE commits and another non-key UPDATE moves the new version")


def test_follow_check_fk(rp, expect):
    expect.text(rp["followcheckfk"], "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0",
                "a child INSERT whose foreign-key check paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version succeeds at READ COMMITTED, and a DELETE of the parent waits")


def test_follow_check_rr_heap_control(rp, expect):
    expect.text(rp["followcheckrrheap"], "hold:- rw:moved a:ok:0 spin:0 tags:0 del:55P03",
                "heap control: a FOR KEY SHARE at REPEATABLE READ, from a cursor declared while a non-key UPDATE is open and fetched after it commits and another non-key UPDATE moves the new version, is granted, and a DELETE waits")


def test_follow_check_rr(rp, expect):
    expect.text(rp["followcheckrr"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version follows the rewrite's map and is granted, and a DELETE waits")


def test_follow_check_rr_recluster(rp, expect):
    expect.text(rp["followcheckrrrc"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits and recluster moves the new version follows the rewrite's map and is granted, and a DELETE waits")


def test_follow_check_rr_fk_heap_control(rp, expect):
    expect.text(rp["followcheckrrfkheap"], "hold:- rw:moved a:ok spin:0 tags:0 del:55P03 orphans:0",
                "heap control: a child INSERT at REPEATABLE READ whose foreign-key check followed an open non-key UPDATE succeeds, and a DELETE of the parent waits after the UPDATE commits and another non-key UPDATE moves the new version")


def test_follow_check_rr_fk(rp, expect):
    expect.text(rp["followcheckrrfk"], "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0",
                "a child INSERT at REPEATABLE READ whose foreign-key check paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version succeeds, and a DELETE of the parent waits")


def test_follow_nokey_heap_control(rp, expect):
    expect.text(rp["nokeyheap"], "hold:- rw:- a:ok:0 spin:0 tags:0 del:55P03",
                "heap control: a FOR KEY SHARE from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version is granted, and a DELETE waits")


def test_follow_nokey_after_rewrite(rp, expect):
    expect.text(rp["nokey"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group follows the UPDATE's pointer and is granted at READ COMMITTED, and a DELETE waits")


def test_follow_nokey_after_recluster(rp, expect):
    expect.text(rp["nokeyrc"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and recluster retires its group follows the UPDATE's pointer and is granted at READ COMMITTED, and a DELETE waits")


def test_follow_nokey_fk_heap_control(rp, expect):
    expect.text(rp["nokeyfkheap"], "hold:- rw:- a:ok spin:0 tags:0 del:55P03 orphans:0",
                "heap control: a foreign-key check's query from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version, then the child INSERT, succeeds, and a DELETE of the parent waits")


def test_follow_nokey_fk(rp, expect):
    expect.text(rp["nokeyfk"], "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0",
                "a child INSERT whose foreign-key check paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group succeeds at READ COMMITTED, and a DELETE of the parent waits")


def test_follow_nokey_rr_heap_control(rp, expect):
    expect.text(rp["nokeyrrheap"], "hold:- rw:- a:ok:0 spin:0 tags:0 del:55P03",
                "heap control: a FOR KEY SHARE at REPEATABLE READ from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version is granted, and a DELETE waits")


def test_follow_nokey_rr(rp, expect):
    expect.text(rp["nokeyrr"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group follows the UPDATE's pointer and is granted, and a DELETE waits")


def test_follow_nokey_rr_recluster(rp, expect):
    expect.text(rp["nokeyrrrc"], "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03",
                "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and recluster retires its group follows the UPDATE's pointer and is granted, and a DELETE waits")


def test_follow_nokey_rr_fk_heap_control(rp, expect):
    expect.text(rp["nokeyrrfkheap"], "hold:- rw:- a:ok spin:0 tags:0 del:55P03 orphans:0",
                "heap control: a foreign-key check's query at REPEATABLE READ from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version, then the child INSERT, succeeds, and a DELETE of the parent waits")


def test_follow_nokey_rr_fk(rp, expect):
    expect.text(rp["nokeyrrfk"], "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0",
                "a child INSERT at REPEATABLE READ whose foreign-key check paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group succeeds, and a DELETE of the parent waits")


def test_follow_two_hops(rp, expect):
    expect.text(rp["followtwo"], "hold:yes a:ok:0",
                "a FOR KEY SHARE that follows two non-key UPDATEs, the first committed during its hold and the second still open, is granted")


def test_follow_gone_delete(rp, expect):
    expect.text(rp["gonedel"], "hold:yes x:ok a:ok",
                "a FOR KEY SHARE paused before the follow tags the new version returns no row when a committed DELETE removed that version meanwhile")


def test_follow_gone_fk_delete(rp, expect):
    expect.text(rp["gonefk"], "hold:yes x:ok a:23503 orphans:0",
                "a child INSERT whose foreign-key check paused before the follow tags the new version fails with 23503 when a committed DELETE removed that version meanwhile")


def test_follow_gone_fk_key_update(rp, expect):
    expect.text(rp["gonekey"], "hold:yes x:ok a:23503 orphans:0",
                "a child INSERT whose foreign-key check paused before the follow tags the new version fails with 23503 when a committed UPDATE changed that version's key meanwhile")


def test_follow_on_past_a_nokey_update(rp, expect):
    expect.text(rp["onnokey"], "hold:yes x:ok a:ok:0 del:55P03",
                "a FOR KEY SHARE paused before the follow tags the new version is granted, and locks the newest version, when a committed non-key UPDATE replaced that version meanwhile")


def test_follow_on_past_a_nokey_update_fk(rp, expect):
    expect.text(rp["onnokeyfk"], "hold:yes x:ok a:ok orphans:0",
                "a child INSERT whose foreign-key check paused before the follow tags the new version succeeds when a committed non-key UPDATE replaced that version meanwhile")


def test_follow_sync_standby(rp, expect):
    expect.text(rp["syncplain"], "sync:yes a:ok:0",
                "a FOR KEY SHARE that follows a non-key UPDATE whose COMMIT waits for a synchronous standby is granted, as on heap")


def test_follow_sync_standby_fk(rp, expect):
    expect.text(rp["syncfk"], "sync:yes a:ok",
                "a child INSERT whose foreign-key check follows a non-key UPDATE whose COMMIT waits for a synchronous standby succeeds, as on heap")


def test_vacuum_claim(rp, expect):
    expect.text(rp["vacuum"], "groups:3->2|del:55P03",
                "lazy VACUUM retires a fully deleted row group while a FOR KEY SHARE is held in another, and the lock still makes a DELETE wait")


def test_pin_order(rp, expect):
    expect.text(rp["pinorder"], "c:waits b:ok:0 c:ok:t",
                "a FOR UPDATE by a writer that a waiting compact_rewrite waits for goes through at once, and the rewrite then finishes")


def test_pin_first(rp, expect):
    expect.text(rp["pinfirst"], "hold:yes rw:1 a:ok:0",
                "a FOR UPDATE paused between its tag and its group pin while compact_rewrite moves the row returns the moved row at READ COMMITTED")


def test_pin_wait_for_update_delete(rp, expect):
    expect.text(rp["pinwaitdel"], "rw:ok:1 l:R w:R L:ok:950 held:yes then:L W:ok",
                "a FOR UPDATE waiting for an open compact_rewrite's pin holds no tag a DELETE of the row waits on: no 40P01, and once the rewrite commits it locks the moved row and the writer waits for it")


def test_pin_wait_key_share_delete(rp, expect):
    expect.text(rp["pinwaitks"], "rw:ok:1 l:R w:R L:ok:950 held:yes then:L W:ok",
                "a FOR KEY SHARE waiting for an open compact_rewrite's pin holds no tag a DELETE of the row waits on: no 40P01, and once the rewrite commits it locks the moved row and the writer waits for it")


def test_pin_wait_for_update_update(rp, expect):
    expect.text(rp["pinwaitupd"], "rw:ok:1 l:R w:R L:ok:950 held:yes then:L W:ok",
                "a FOR UPDATE waiting for an open compact_rewrite's pin holds no tag an UPDATE of the row waits on: no 40P01, and once the rewrite commits it locks the moved row and the writer waits for it")


def test_pin_wait_writer_first(rp, expect):
    expect.text(rp["pinwaitfirst"], "hold:yes rw:ok:0 l:W L:ok W:ok",
                "a writer paused between its publish and its tag test keeps its row group's pin: the rewrite beside it skips the group, and a FOR UPDATE that came later waits for the writer and finds the row deleted, with no 40P01")


def test_xid_wait(rp, expect):
    expect.text(rp["xidwait"], "hold:yes l:W L:ok W:ok",
                "a FOR UPDATE waiting on an open DELETE's xid holds no tag the DELETE's tag test waits on: no 40P01, the DELETE commits and the lock finds no row")


def test_follow_xid_wait(rp, expect):
    expect.text(rp["followxid"], "hold:yes l:W L:ok W:ok",
                "a FOR KEY SHARE whose follow waits on an open DELETE of the new version holds no tag of it the DELETE's tag test waits on: no 40P01, the follow finds the version deleted")


def test_follow_rereads_after_abort(rp, expect):
    expect.text(rp["followreread"], "l:W hold:yes w:L L:ok:0 bwait:1 W:ok",
                "a FOR KEY SHARE whose follow waited on a writer that aborted takes the new version's tag again ahead of the next writer, which takes its mark back and waits for it")


def test_follow_rereads_for_a_writer_that_passed(rp, expect):
    expect.text(rp["followpassed"], "l:W hold:yes W:ok then:W L:ok",
                "a FOR KEY SHARE whose follow waited on a writer that aborted reads the new version's marks again after taking its tag again, so it waits for a DELETE that passed its tag test before the retake")


def test_probe_pin_heap(rp, expect):
    expect.text(rp["probepinheap"], "l:R L:ok:950 upd:55P03",
                "heap control: a FOR UPDATE that waited on a table lock that then rolled back is granted, and a non-key UPDATE of the row waits for it")


def test_probe_pin(rp, expect):
    expect.text(rp["probepin"], "l:R L:ok:950 upd:55P03",
                "a FOR UPDATE that waited for an open compact_rewrite's pin that then rolled back is granted, and a non-key UPDATE of the row waits for it")


def test_probe_xid_heap(rp, expect):
    expect.text(rp["probexidheap"], "l:W L:ok:0 upd:55P03",
                "heap control: a FOR UPDATE that waited on an open DELETE that then rolled back is granted, and a non-key UPDATE of the row waits for it")


def test_probe_xid(rp, expect):
    expect.text(rp["probexid"], "l:W L:ok:0 upd:55P03",
                "a FOR UPDATE that waited on an open DELETE that then rolled back is granted, and a non-key UPDATE of the row waits for it")


def test_follow_retake_heap(rp, expect):
    expect.text(rp["retakeheap"], "l:W L:ok:0 key:55P03 del:55P03 nokey:ok",
                "heap control: a FOR KEY SHARE whose chain walk waited on a savepoint's DELETE of the new version that then rolled back is granted, and holds the new version in KEY SHARE")


def test_follow_retake(rp, expect):
    expect.text(rp["retake"], "l:W L:ok:0 key:55P03 del:55P03 nokey:ok",
                "a FOR KEY SHARE whose follow waited on a savepoint's DELETE of the new version that then rolled back is granted, and holds the new version in KEY SHARE")


def test_follow_held_tag(rp, expect):
    expect.text(rp["followheld"], "hold:yes x:ok l:R bwait:none B:40001 L:ok:0",
                "a REPEATABLE READ writer of a version the follow moved on past, still holding its tag, fails with 40001 at once, as on heap")


def test_fk_pin(rp, expect):
    expect.text(rp["fkpin"], "hold:yes rw:1 a:ok",
                "a child INSERT whose foreign-key check pauses between its tag and its pin while compact_rewrite moves the parent row succeeds at READ COMMITTED, as on heap")


def test_rc_vacuum(rp, expect):
    expect.text(rp["rcvacuum"], "groups:4->4|del:55P03",
                "a FOR KEY SHARE at READ COMMITTED carried onto a row's new version still makes a DELETE of it wait after VACUUM")


def test_gate_pass_heap(rp, expect):
    expect.text(rp["gatepassheap"], "hold:- nowait:1 skip:1 del:ok",
                "heap control: a FOR UPDATE NOWAIT and a FOR UPDATE SKIP LOCKED of a free row both get it while another session deletes a different row")


def test_gate_pass(rp, expect):
    expect.text(rp["gatepass"], "hold:yes nowait:1 skip:1 del:ok",
                "a FOR UPDATE NOWAIT and a FOR UPDATE SKIP LOCKED of a free row both get it while a writer of a different row holds the gate in its tag test")


def test_esc_pair_heap_1(rp, expect):
    expect.text(rp["escpairheap1"], "pre:- b:waits",
                "heap control: past the budget, b's FOR UPDATE of a row a holds FOR UPDATE waits for a")


def test_esc_pair_1(rp, expect):
    expect.text(rp["escpair1"], "pre:1024,0/1024,0 b:waits",
                "two escalated lockers: b's FOR UPDATE of a row escalated a holds FOR UPDATE waits for a")


def test_esc_pair_heap_2(rp, expect):
    expect.text(rp["escpairheap2"], "pre:- b:waits",
                "heap control: past the budget, b's FOR NO KEY UPDATE of a row a holds FOR SHARE waits for a")


def test_esc_pair_2(rp, expect):
    expect.text(rp["escpair2"], "pre:1024,0/1024,0 b:waits",
                "two escalated lockers: b's FOR NO KEY UPDATE of a row escalated a holds FOR SHARE waits for a")


def test_esc_pair_heap_3(rp, expect):
    expect.text(rp["escpairheap3"], "pre:- b:none",
                "heap control: past the budget, b's FOR SHARE of a row a holds FOR KEY SHARE does not wait for a")


def test_esc_pair_3(rp, expect):
    expect.text(rp["escpair3"], "pre:1024,0/1024,0 b:none",
                "two escalated lockers: b's FOR SHARE of a row escalated a holds FOR KEY SHARE does not wait for a")


def test_esc_pair_heap_4(rp, expect):
    expect.text(rp["escpairheap4"], "pre:- b:none",
                "heap control: past the budget, b's FOR SHARE of a row a holds FOR SHARE does not wait for a")


def test_esc_pair_4(rp, expect):
    expect.text(rp["escpair4"], "pre:1024,0/1024,0 b:none",
                "two escalated lockers: b's FOR SHARE of a row escalated a holds FOR SHARE does not wait for a")


def test_cross_pass_heap(rp, expect):
    expect.text(rp["crosspassheap"], "55P03",
                "heap control: a FOR UPDATE NOWAIT of a row a 1500-row FOR KEY SHARE holds gets 55P03")


def test_cross_pass(rp, expect):
    expect.text(rp["crosspass"], "55P03",
                "a FOR UPDATE NOWAIT of a row an escalated FOR KEY SHARE holds past its budget gets 55P03")


def test_gate_queue_heap(rp, expect):
    expect.text(rp["gatequeueheap"], "hold:- nowait:2000 esc:ok:1500 del:ok",
                "heap control: a FOR UPDATE NOWAIT of a free row gets it while a 1500-row FOR UPDATE runs beside a writer of a different row")


def test_gate_queue(rp, expect):
    expect.text(rp["gatequeue"], "hold:yes nowait:2000 esc:ok:1500 del:ok",
                "a FOR UPDATE NOWAIT of a free row gets it while an escalating FOR UPDATE waits for a writer that holds the gate in its tag test")


def test_queue_cycle_heap(rp, expect):
    expect.text(rp["queuecycleheap"], "pre:- c:none a:waits b:ok:78",
                "heap control: a 78-row FOR SHARE goes on beside a FOR SHARE holder that waits for it and a FOR UPDATE of another row")


def test_queue_cycle(rp, expect):
    expect.text(rp["queuecycle"], "pre:1024,0 c:waits a:waits b:ok:78",
                "an escalating FOR SHARE refused only by a passer queued at its gate waits in the queue, and the deadlock detector lets it on")


def test_wait_holds_heap(rp, expect):
    expect.text(rp["waitholdsheap"], "pre:- c:none b:ok:78",
                "heap control: a 78-row FOR KEY SHARE goes on beside a 1500-row FOR SHARE and a FOR UPDATE of another row")


def test_wait_holds(rp, expect):
    expect.text(rp["waitholds"], "pre:1024,0 c:waits b:ok:78",
                "an escalating FOR KEY SHARE goes on while a FOR UPDATE passer waits at another mode's gate: the waiting passer holds no gate")


def test_esc_cycle_heap(rp, expect):
    expect.text(rp["esccycleheap"], "pre:- dl:1",
                "heap control: two lockers that each wait for a row the other holds deadlock: one gets 40P01")


def test_esc_cycle(rp, expect):
    expect.text(rp["esccycle"], "pre:1024,0 dl:1",
                "an escalator waiting at its gate for a locker that waits on it is a deadlock: one gets 40P01, and neither hangs")


def test_upsert_carried_key_heap(rp, expect):
    expect.text(rp["upskeyheap"], "w:waits u2:23503 orphans:0",
                "heap control: a key-changing ON CONFLICT DO UPDATE that waited for a non-key UPDATE still waits for an open child INSERT's FOR KEY SHARE and leaves no orphan")


def test_upsert_carried_key(rp, expect):
    expect.text(rp["upskey"], "w:waits u2:23503 orphans:0",
                "a key-changing ON CONFLICT DO UPDATE that waited for a non-key UPDATE still waits for an open child INSERT's carried FOR KEY SHARE and leaves no orphan")


def test_upsert_carried_nokey_heap(rp, expect):
    expect.text(rp["upsnokeyheap"], "u2:ok del:55P03 orphans:0",
                "heap control: a non-key ON CONFLICT DO UPDATE that waited for a non-key UPDATE keeps an open child INSERT's FOR KEY SHARE so a DELETE waits and leaves no orphan")


def test_upsert_carried_nokey(rp, expect):
    expect.text(rp["upsnokey"], "u2:ok del:55P03 orphans:0",
                "a non-key ON CONFLICT DO UPDATE that waited for a non-key UPDATE carries an open child INSERT's FOR KEY SHARE forward so a DELETE waits and leaves no orphan")


def test_expire_skips_a_live_record(rp, expect):
    expect.text(rp["expcarried"], "live:0|orphans:0 ended:2",
                "expire keeps the row group of a moved row whose carried record names an open child INSERT's FOR KEY SHARE, and retires it once the holder commits")


def test_esc_skip_no_leak_heap(rp, expect):
    expect.text(rp["escskipheap"], "pre:- skip1:0 free1:ok:3 skip2:0 free2:ok:3",
                "heap control: a SKIP LOCKED that skips a busy row after 1022 locks on another table leaves a free row on that table lockable NOWAIT")


def test_esc_skip_no_leak(rp, expect):
    expect.text(rp["escskip"], "pre:1024,0 skip1:0 free1:ok:3 skip2:0 free2:ok:3",
                "an escalated SKIP LOCKED that skips a busy row on another table releases its newly taken gates so a free row on that table stays lockable NOWAIT")


def test_esc_skip_follow_no_leak_heap(rp, expect):
    expect.text(rp["escskipfollowheap"], "pre:- free:ok:3",
                "heap control: after FOR KEY SHARE SKIP LOCKED meets an open update-then-delete on row 1, free row 3 stays lockable NOWAIT")


def test_esc_skip_follow_no_leak(rp, expect):
    expect.text(rp["escskipfollow"], "pre:1024,0 skip:0 gates:0 free:ok:3",
                "an escalated FOR KEY SHARE SKIP LOCKED that follows an open update-then-delete chain releases every gate count it took so a free row stays lockable NOWAIT")


def test_esc_skip_queue_no_leak_heap(rp, expect):
    expect.text(rp["escskipqueueheap"], "pre:- w:waits free:ok:1300",
                "heap control: after FOR KEY SHARE SKIP LOCKED runs beside a queued FOR UPDATE, a later FOR UPDATE NOWAIT on another free row succeeds")


def test_esc_skip_queue_no_leak(rp, expect):
    expect.text(rp["escskipqueue"], "pre:1024,0 w:waits skip:0 gates:0 free:ok:1300",
                "an escalated FOR KEY SHARE SKIP LOCKED refused by the gate queue alone releases its escalators gate so a later escalated FOR UPDATE NOWAIT succeeds")


def test_relock_weaker_vs_esc_heap(rp, expect):
    expect.text(rp["relockheap"], "ok:1",
                "heap control: a session holding FOR UPDATE on row 1 can re-lock row 1 FOR KEY SHARE NOWAIT while another session locks 1500 other rows FOR UPDATE")


def test_relock_weaker_vs_esc(rp, expect):
    expect.text(rp["relock"], "ok:1",
                "a session holding FOR UPDATE on row 1 can re-lock row 1 FOR KEY SHARE NOWAIT while an escalator holds FOR UPDATE on other rows of the same table")


@pytest.mark.parametrize("arm,am,name,want", CARRY_CHECKS, ids=[f"{c[0]}-{c[1]}" for c in CARRY_CHECKS])
def test_carry_wait(rp, expect, arm, am, name, want):
    expect.text(rp[("carry", arm, am)], want, name)


@pytest.mark.parametrize("op,am,name", OWN_CHECKS, ids=[f"{c[0]}-{c[1]}" for c in OWN_CHECKS])
def test_carry_own(rp, expect, op, am, name):
    expect.text(rp[("own", op, am)], "locked updated done|0", name)


def test_pin_no_crash(rp, expect):
    expect.text(rp["crashes"], "0", "no backend was terminated by a signal")
