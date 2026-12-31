"""The holder count (#2095 step 4d). The pytest twin of `test/row_lock_count.sh`,
every check by the shell's name.

A writer of a table that no transaction holds a row lock on skips the gate and tag
tests and the capture. It still writes its pointer and its row_forward rows, so a
KeyShare locker that arrives later neither waits nor fails, as on heap. These arms pin
each way the count could read 0 while a holder exists, and the fast path itself, which
pgcolumnar.row_lock_holder_usage() reports as fast_writes.

It needs pgcolumnar.row_lock_count_entries = 4 and prepared transactions, so it runs on
a private cluster of its own.
"""
import pathlib
import shutil
import tempfile
import time

import psycopg
import pytest

import test_row_locking as rl1

FW = "SELECT fast_writes FROM pgcolumnar.row_lock_holder_usage()"


def _crashes(cluster):
    return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")


def _fresh(dsn, t, am):
    """3000 rows, a primary key on id, row groups of 1000 on pgcolumnar"""
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
    if am == "pgcolumnar":
        rl1._one(dsn, f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")


def _fresh_nokey(dsn, t):
    """the same rows with no index, so an UPDATE does not serialize before it publishes"""
    rl1._quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    rl1._one(dsn, f"CREATE TABLE {t} (id int, v int) USING pgcolumnar")
    rl1._one(dsn, f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
    rl1._one(dsn, f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")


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


def _fast(dsn, sql):
    """how far fast_writes moved while sql ran in its own session"""
    try:
        b = int(rl1._read(dsn, FW))
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
        a = int(rl1._read(dsn, FW))
        return str(a - b)
    except (psycopg.Error, ValueError):
        return "not measured"


def _usage(dsn, col):
    try:
        return rl1._read(dsn, f"SELECT {col} FROM pgcolumnar.row_lock_holder_usage()")
    except psycopg.Error as exc:
        return rl1._err(exc)


def _mark_cost(dsn):
    """what a writer costs the other writers (#2597) -> its locks, counter changes and snapshots"""
    out = []
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE FUNCTION debug_row_mark_cost() RETURNS text AS 'pgcolumnar', 'pgcolumnar_debug_row_mark_cost' LANGUAGE C")

            def cost():
                return [int(v) for v in conn.execute("SELECT debug_row_mark_cost()").fetchone()[0].split("|")]

            out.append(cost()[0])
            for field in (1, 2):
                _fresh(dsn, "mc", "pgcolumnar")
                before = cost()[field]
                conn.execute("DELETE FROM mc WHERE id <= 2000")
                out.append(cost()[field] - before)
    except psycopg.Error as exc:
        out += [rl1._err(exc)] * (3 - len(out))
    return out


SCANS = ("SELECT sum(pg_stat_get_xact_numscans(c.oid))::bigint FROM pg_class c WHERE c.oid IN "
         "('pgcolumnar.row_group_pkey'::regclass, 'pgcolumnar.delete_vector_pkey'::regclass)")


def _scans(dsn, sql):
    """how many times sql scanned the indexes of the row groups and of their marks (#2712)"""
    try:
        with psycopg.connect(dsn) as conn:
            before = conn.execute(SCANS).fetchone()[0]
            conn.execute(sql)
            return conn.execute(SCANS).fetchone()[0] - before
    except psycopg.Error as exc:
        return rl1._err(exc)


def _fastpath(dsn):
    t = "fp"
    _fresh(dsn, t, "pgcolumnar")
    f = _fast(dsn, f"UPDATE {t} SET v = 1 WHERE id <= 100; DELETE FROM {t} WHERE id BETWEEN 101 AND 150;")
    a = psycopg.connect(dsn)
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 3000 FOR KEY SHARE")
        h = _fast(dsn, f"UPDATE {t} SET v = 2 WHERE id BETWEEN 201 AND 300")
        a.rollback()
    finally:
        a.close()
    after = _fast(dsn, f"UPDATE {t} SET v = 3 WHERE id BETWEEN 301 AND 310")
    return f"fast:{f} held:{h} after:{after}"


def _twowriters(dsn):
    _fresh(dsn, "tw", "pgcolumnar")
    return _fast(dsn, "BEGIN; UPDATE tw SET v = 1 WHERE id <= 10; UPDATE tw SET v = 2 WHERE id BETWEEN 11 AND 20; COMMIT;")


def _parity(dsn, am, n):
    """-> "<a's wait while b is open>|<a's outcome>|<row 1 after both>" """
    t = f"pa{n}_{am[0]}"
    _fresh(dsn, t, am)
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    try:
        a.execute("SET statement_timeout = '30s'")
        a.execute("BEGIN")
        b.execute("BEGIN")
        b.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("SELECT 1")
        got = {}
        th = rl1._run_a(a, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", got)
        wait = rl1._watch(watch, a.info.backend_pid, th)
        b.execute("COMMIT")
        th.join(60)
        if th.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome|not read"
        row = rl1._read(dsn, f"SELECT count(*) || ':' || min(v) FROM {t} WHERE id = 1")
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.execute("ROLLBACK")
        return f"{wait}|{got.get('a', 'no outcome')}|{row}|del:{d}"
    finally:
        for c in (a, b, watch):
            c.close()


def _prepared(dsn):
    t = "pp"
    _fresh(dsn, t, "pgcolumnar")
    rl1._quiet(dsn, f"BEGIN; SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE; PREPARE TRANSACTION 'rc_pp';")
    d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
    h = _fast(dsn, f"UPDATE {t} SET v = 2 WHERE id = 2")
    rl1._quiet(dsn, "COMMIT PREPARED 'rc_pp'")
    after = _fast(dsn, f"UPDATE {t} SET v = 3 WHERE id = 3")
    return f"del:{d} held:{h} after:{after}"


def _earlydec(dsn):
    t = "ed"
    _fresh(dsn, t, "pgcolumnar")
    a = psycopg.connect(dsn)
    try:
        a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE")
        a.execute("SAVEPOINT s")
        a.execute(f"SELECT v FROM {t} WHERE id = 2 FOR KEY SHARE")
        a.execute("ROLLBACK TO s")
        d = _state(dsn, f"DELETE FROM {t} WHERE id = 1")
        a.rollback()
    finally:
        a.close()
    return d


def _subctx(dsn):
    t = "sc"
    _fresh(dsn, t, "pgcolumnar")
    rl1._quiet(dsn, f"BEGIN; SAVEPOINT s; SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE; ROLLBACK TO s; COMMIT;")
    return _fast(dsn, f"UPDATE {t} SET v = 2 WHERE id BETWEEN 2 AND 6")


def _overflow(dsn):
    for i in range(1, 6):
        _fresh(dsn, f"ov{i}", "pgcolumnar")
    a = psycopg.connect(dsn)
    try:
        for i in range(1, 6):
            a.execute(f"SELECT v FROM ov{i} WHERE id = 1 FOR KEY SHARE")
        o = _usage(dsn, "overflow")
        d = _state(dsn, "DELETE FROM ov5 WHERE id = 1")
        a.commit()
    finally:
        a.close()
    return f"overflow:{o} del:{d}"


def _removezero(dsn):
    _fresh(dsn, "ov6", "pgcolumnar")
    _fresh(dsn, "ov7", "pgcolumnar")
    a = psycopg.connect(dsn)
    try:
        a.execute("SELECT v FROM ov6 WHERE id = 1 FOR KEY SHARE")
        o = _usage(dsn, "overflow")
        f = _fast(dsn, "UPDATE ov7 SET v = 2 WHERE id BETWEEN 1 AND 3")
        a.rollback()
    finally:
        a.close()
    return f"overflow:{o} fast:{f}"


HOLD = ["SET pgcolumnar.row_lock_hold_ms = 4000", "SET pgcolumnar.row_lock_count_hold = '{}'"]


def _in_hold(dsn, pid):
    """yes once the backend pid is paused at a step 4d hold point"""
    deadline = time.monotonic() + 10
    with psycopg.connect(dsn, autocommit=True) as w:
        while time.monotonic() < deadline:
            if w.execute("SELECT count(*) FROM pg_stat_activity WHERE pid = %s "
                         "AND wait_event_type = 'Extension'", (pid,)).fetchone()[0] > 0:
                return "yes"
            time.sleep(0.05)
    return "timeout"


def _held(dsn, point):
    c = psycopg.connect(dsn, autocommit=True)
    c.execute("SET statement_timeout = '30s'")
    for s in HOLD:
        c.execute(s.format(point))
    c.execute("BEGIN")
    return c


def _race_locker(dsn):
    _fresh(dsn, "rl", "pgcolumnar")
    c0 = int(_usage(dsn, "relations_counted"))
    a = _held(dsn, "locker")
    try:
        got = {}
        th = rl1._run_a(a, "SELECT v FROM rl WHERE id = 1 FOR KEY SHARE", got)
        h = _in_hold(dsn, a.info.backend_pid)
        c = int(_usage(dsn, "relations_counted")) - c0
        d = _state(dsn, "DELETE FROM rl WHERE id = 1")
        th.join(60)
        a.execute("ROLLBACK")
    finally:
        a.close()
    return f"hold:{h} counted:{c} del:{d}"


def _race_publish(dsn):
    _fresh(dsn, "rb", "pgcolumnar")
    f0 = int(rl1._read(dsn, FW))
    b = _held(dsn, "publish")
    a = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    try:
        got = {}
        th = rl1._run_a(b, "DELETE FROM rb WHERE id = 1", got)
        h = _in_hold(dsn, b.info.backend_pid)
        f = int(rl1._read(dsn, FW)) - f0
        a.execute("BEGIN")
        try:
            out = rl1._outcome(a.execute("SELECT v FROM rb WHERE id = 1 FOR KEY SHARE"))
        except psycopg.Error as exc:
            out = rl1._err(exc)
        w = rl1._watch(watch, b.info.backend_pid, th)
        a.execute("ROLLBACK")
        th.join(60)
        b.execute("ROLLBACK")
    finally:
        for c in (a, b, watch):
            c.close()
    return f"hold:{h} fast:{f} a:{out} b:{w}"


def _race_pointer(dsn):
    _fresh_nokey(dsn, "rp")
    f0 = int(rl1._read(dsn, FW))
    b = _held(dsn, "pointer")
    a = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    try:
        gotb = {}
        thb = rl1._run_a(b, "UPDATE rp SET v = 5 WHERE id = 1", gotb)
        h = _in_hold(dsn, b.info.backend_pid)
        f = int(rl1._read(dsn, FW)) - f0
        a.execute("SET statement_timeout = '30s'")
        a.execute("BEGIN")
        got = {}
        th = rl1._run_a(a, "SELECT v FROM rp WHERE id = 1 FOR KEY SHARE", got)
        w = rl1._watch(watch, a.info.backend_pid, th)
        thb.join(60)
        b.execute("COMMIT")
        th.join(60)
        d = _state(dsn, "DELETE FROM rp WHERE id = 1")
        a.execute("ROLLBACK")
    finally:
        for c in (a, b, watch):
            c.close()
    return f"hold:{h} fast:{f} a:{w}|{got.get('a', 'no outcome')} del:{d}"


def _releasesp(dsn):
    _fresh(dsn, "rs", "pgcolumnar")
    out = []
    for setup, row in (
        (["SAVEPOINT s", "SELECT v FROM rs WHERE id = 1 FOR KEY SHARE", "RELEASE SAVEPOINT s"], 1),
        (["DO $$ BEGIN BEGIN PERFORM v FROM rs WHERE id = 2 FOR KEY SHARE; "
          "EXCEPTION WHEN others THEN NULL; END; END $$"], 2),
    ):
        a = psycopg.connect(dsn)
        try:
            for s in setup:
                a.execute(s)
            out.append(_state(dsn, f"DELETE FROM rs WHERE id = {row}"))
            a.rollback()
        finally:
            a.close()
    return f"release:{out[0]} exception:{out[1]}"


def _prepcycles(dsn):
    _fresh(dsn, "pc", "pgcolumnar")
    for i in range(1, 19):
        rl1._quiet(dsn, f"BEGIN; SELECT v FROM pc WHERE id = 1 FOR KEY SHARE; PREPARE TRANSACTION 'rc_pc{i}';")
        rl1._quiet(dsn, f"COMMIT PREPARED 'rc_pc{i}'")
    return _fast(dsn, "UPDATE pc SET v = 2 WHERE id = 2")


def _recovered(dsn):
    d = _state(dsn, "DELETE FROM rv WHERE id = 1")
    h = _fast(dsn, "UPDATE rv SET v = 2 WHERE id = 2")
    rl1._quiet(dsn, "ROLLBACK PREPARED 'rc_rv'")
    after = _fast(dsn, "UPDATE rv SET v = 3 WHERE id = 3")
    return f"del:{d} held:{h} after:{after}"


@pytest.fixture(scope="module")
def rc(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-rlcount-"))
    work.chmod(0o777)
    datadir = work / "data"
    datadir.mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "rlcount", datadir, pick_port(46))
    r = {}
    try:
        cluster.initdb()
        with open(datadir / "postgresql.conf", "a") as fh:
            fh.write("max_prepared_transactions=8\npgcolumnar.row_lock_count_entries=4\ndeadlock_timeout=200ms\n")
        cluster.start()
        dsn = cluster.dsn()
        before = _crashes(cluster)
        rl1._one(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r["entries"] = rl1._read(dsn, "SELECT current_setting('pgcolumnar.row_lock_count_entries', true)")
        r["prepmax"] = rl1._read(dsn, "SHOW max_prepared_transactions")
        r["fastpath"] = _fastpath(dsn)
        r["twowriters"] = _twowriters(dsn)
        r["parity_h"] = _parity(dsn, "heap", 1)
        r["parity_p"] = _parity(dsn, "pgcolumnar", 2)
        r["prepared"] = _prepared(dsn)
        r["prepcycles"] = _prepcycles(dsn)
        r["earlydec"] = _earlydec(dsn)
        r["releasesp"] = _releasesp(dsn)
        r["subctx"] = _subctx(dsn)
        r["overflow"] = _overflow(dsn)
        r["removezero"] = _removezero(dsn)
        r["racelocker"] = _race_locker(dsn)
        r["racepublish"] = _race_publish(dsn)
        r["racepointer"] = _race_pointer(dsn)
        r["locks"], r["counters"], r["snapshots"] = _mark_cost(dsn)
        _fresh(dsn, "mc", "pgcolumnar")
        r["lock scans"] = _scans(dsn, "SELECT count(*) FROM (SELECT 1 FROM mc WHERE id <= 2000 FOR UPDATE) x")
        r["conflict scans"] = _scans(dsn, "INSERT INTO mc SELECT g, 1 FROM generate_series(1, 2000) g "
                                          "ON CONFLICT (id) DO NOTHING")
        _fresh(dsn, "rv", "pgcolumnar")
        rl1._quiet(dsn, "BEGIN; SELECT v FROM rv WHERE id = 1 FOR KEY SHARE; PREPARE TRANSACTION 'rc_rv';")
        cluster.stop()
        cluster.start()
        r["recovered"] = _recovered(dsn)
        try:
            r["empty"] = rl1._read(dsn, "SELECT relations_counted || '|' || overflow FROM pgcolumnar.row_lock_holder_usage()")
        except psycopg.Error as exc:
            r["empty"] = rl1._err(exc)
        r["crashes"] = str(_crashes(cluster) - before)
        yield r
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_premise_entries(rc, expect):
    expect.text(rc["entries"], "4", "premise: the count table holds 4 relations in this cluster")


def test_premise_prepared(rc, expect):
    expect.text(rc["prepmax"], "8", "premise: the server allows prepared transactions")


def test_fastpath(rc, expect):
    expect.text(rc["fastpath"], "fast:150 held:0 after:10",
                "a writer of a table no one has locked writes every row on the fast path, none while a FOR KEY SHARE is held on another row, and every row again once it ends")


def test_twowriters(rc, expect):
    expect.text(rc["twowriters"], "20",
                "a writer's second UPDATE of a table in one transaction takes the fast path, because writers never raise the count")


def test_parity_heap_control(rc, expect):
    expect.text(rc["parity_h"], "none|ok:0|1:5|del:55P03",
                "heap control: FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails, and a DELETE of the row waits for it once that transaction commits")


def test_parity(rc, expect):
    expect.text(rc["parity_p"], "none|ok:0|1:5|del:55P03",
                "FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails, and a DELETE of the row waits for it once that transaction commits")


def test_count_prepared(rc, expect):
    expect.text(rc["prepared"], "del:55P03 held:0 after:1",
                "a prepared transaction's FOR KEY SHARE makes a DELETE of its row wait and keeps writers off the fast path, until COMMIT PREPARED ends it")


def test_earlydec(rc, expect):
    expect.text(rc["earlydec"], "55P03",
                "a FOR KEY SHARE taken before a savepoint still makes a DELETE wait after a lock in the savepoint rolls back")


def test_release_savepoint(rc, expect):
    expect.text(rc["releasesp"], "release:55P03 exception:55P03",
                "a FOR KEY SHARE taken in a released savepoint, or in a PL/pgSQL block with an EXCEPTION clause, makes a DELETE of its row wait")


def test_prepared_cycles(rc, expect):
    expect.text(rc["prepcycles"], "1",
                "after 18 prepared FOR KEY SHARE lockers of a table each commit, more than the 17 slots, a writer of the table takes the fast path")


def test_subctx(rc, expect):
    expect.text(rc["subctx"], "5",
                "after a transaction whose only FOR KEY SHARE rolled back with a savepoint commits, a writer of the table takes the fast path again")


def test_overflow(rc, expect):
    expect.text(rc["overflow"], "overflow:1 del:55P03",
                "a FOR KEY SHARE in a fifth table, past the 4 the count table holds, overflows and still makes a DELETE of its row wait")


def test_removezero(rc, expect):
    expect.text(rc["removezero"], "overflow:0 fast:3",
                "after the transaction that filled the count table ends, a locker of another table gets an entry, and a writer of an unlocked table takes the fast path")


def test_race_locker(rc, expect):
    expect.text(rc["racelocker"], "hold:yes counted:1 del:55P03",
                "a DELETE waits for a FOR KEY SHARE that holds its tag but has not yet read the marks")


def test_race_publish(rc, expect):
    expect.text(rc["racepublish"], "hold:yes fast:0 a:ok:0 b:waits",
                "a DELETE that read the count before a FOR KEY SHARE took its tag still waits for it, because it reads the count when it publishes")


def test_race_pointer(rc, expect):
    expect.text(rc["racepointer"], "hold:yes fast:1 a:none|ok:0 del:55P03",
                "a FOR KEY SHARE taken between a non-key UPDATE's publish and its forward pointer is carried to the new version, so a DELETE of it waits")


def test_marks_lie_under_many_locks(rc, expect):
    n = rc["locks"]
    expect.text("yes" if isinstance(n, int) and n > 100 else f"no: {n}", "yes",
                "the marks of 1000 rows lie under more than 100 different locks")


def test_a_delete_seldom_changes_the_shared_counters(rc, expect):
    n = rc["counters"]
    expect.text("yes" if isinstance(n, int) and n < 100 else f"no: {n}", "yes",
                "a DELETE of 2000 rows changes the counters all writers share fewer than 100 times")


def test_a_delete_takes_few_snapshots(rc, expect):
    n = rc["snapshots"]
    expect.text("yes" if isinstance(n, int) and n < 20 else f"no: {n}", "yes",
                "a DELETE of 2000 rows takes fewer than 20 snapshots to test its rows for liveness")


def test_a_row_lock_reads_no_catalog_per_row(rc, expect):
    n = rc["lock scans"]
    expect.text("yes" if isinstance(n, int) and n < 200 else f"no: {n}", "yes",
                "a SELECT FOR UPDATE of 2000 rows scans the catalogs of row groups and marks fewer than 200 times")


def test_a_conflict_check_looks_a_row_up_once(rc, expect):
    n = rc["conflict scans"]
    expect.text("yes" if isinstance(n, int) and n < 4500 else f"no: {n}", "yes",
                "an INSERT ON CONFLICT DO NOTHING of 2000 existing rows looks each up once: fewer than 4500 scans of those catalogs")


def test_recovered(rc, expect):
    expect.text(rc["recovered"], "del:55P03 held:0 after:1",
                "after a restart, a recovered prepared transaction's FOR KEY SHARE makes a DELETE of its row wait and keeps writers off the fast path, until ROLLBACK PREPARED")


def test_empty(rc, expect):
    expect.text(rc["empty"], "0|0",
                "after every locker ended, the count table holds no relation and nothing overflows")


def test_count_no_crash(rc, expect):
    expect.text(rc["crashes"], "0", "no backend was terminated by a signal")
