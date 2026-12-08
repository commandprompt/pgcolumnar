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
        return f"{wait}|{got.get('a', 'no outcome')}|{row}"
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
        r["earlydec"] = _earlydec(dsn)
        r["subctx"] = _subctx(dsn)
        r["overflow"] = _overflow(dsn)
        r["removezero"] = _removezero(dsn)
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
    expect.text(rc["parity_h"], "none|ok:0|1:5",
                "heap control: FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails")


def test_parity(rc, expect):
    expect.text(rc["parity_p"], "none|ok:0|1:5",
                "FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails")


def test_prepared(rc, expect):
    expect.text(rc["prepared"], "del:55P03 held:0 after:1",
                "a prepared transaction's FOR KEY SHARE makes a DELETE of its row wait and keeps writers off the fast path, until COMMIT PREPARED ends it")


def test_earlydec(rc, expect):
    expect.text(rc["earlydec"], "55P03",
                "a FOR KEY SHARE taken before a savepoint still makes a DELETE wait after a lock in the savepoint rolls back")


def test_subctx(rc, expect):
    expect.text(rc["subctx"], "5",
                "after a transaction whose only FOR KEY SHARE rolled back with a savepoint commits, a writer of the table takes the fast path again")


def test_overflow(rc, expect):
    expect.text(rc["overflow"], "overflow:1 del:55P03",
                "a FOR KEY SHARE in a fifth table, past the 4 the count table holds, overflows and still makes a DELETE of its row wait")


def test_removezero(rc, expect):
    expect.text(rc["removezero"], "overflow:0 fast:3",
                "after the transaction that filled the count table ends, a locker of another table gets an entry, and a writer of an unlocked table takes the fast path")


def test_empty(rc, expect):
    expect.text(rc["empty"], "0|0",
                "after every locker ended, the count table holds no relation and nothing overflows")


def test_no_crash(rc, expect):
    expect.text(rc["crashes"], "0", "no backend was terminated by a signal")
