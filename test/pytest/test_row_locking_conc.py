"""Row locks under concurrency on a columnar table, against heap controls (#2095 batch 2).
The pytest twin of `test/row_locking_conc.sh`, every check by the shell's name.

Batch 1 (test_row_locking.py) pins the row-lock semantics. This file pins what the
agreed design adds for many sessions and many rows: a mark not yet flushed still makes a
locker wait (P), the per-transaction budget and its gate (R1, R2, R3), a waiting locker
that stalls no other row (G1, G2), fairness on one hot row (F), the cycles the design
documents, a prepared transaction across a restart, and no row lock without preload.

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

LK = rl1.LK
U1 = rl1.U1
RR = rl1.RR
SLEEPUP = ("WITH u AS (UPDATE {t} SET v = 5 WHERE id BETWEEN {lo} AND {hi} RETURNING 1), "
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
]
SCEN = [
    ("r1", "a non-key UPDATE of a parent row does not wait while 5000 FK child inserts are open",
     "none|ok|1:5", "none|ok|1:5", "fk", "INSERT INTO {t}_c SELECT g % 3000 + 1 FROM generate_series(1, 5000) g;",
     "ROLLBACK", U1),
    ("r2", "documented: two FOR UPDATE over disjoint 1500-row ranges both commit; past the budget the second waits for the first",
     "none|ok:1500|1:0", "waits|ok:1500|1:0", "", "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 1500 FOR UPDATE) s;",
     "COMMIT", "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id > 1500 FOR UPDATE) s;"),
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
     "a=ok b=ok c=ok", "deadlock", True,
     [("a", U1), ("b", "SELECT v FROM {t} WHERE id = 2 FOR UPDATE;"), ("a&", "SELECT v FROM {t} WHERE id = 2 FOR UPDATE;"),
      ("b", "UPDATE {t} SET v = 5 WHERE id = 3;")]),
    ("ups", "documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here",
     "a=ok b=ok c=ok", "deadlock", True,
     [("b", "UPDATE {t} SET v = 5 WHERE id = 2;"), ("a", f"{LK} FOR SHARE;"), ("b&", U1),
      ("a", "UPDATE {t} SET v = 6 WHERE id = 1;")]),
    ("esc", "documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here",
     "a=ok b=ok c=ok", "deadlock", True,
     [("b", "SELECT v FROM {t} WHERE id = 3000 FOR UPDATE;"),
      ("c&", "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id >= 1500 FOR UPDATE) s;"), ("b", f"{LK} FOR UPDATE;")]),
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


def _nap(dsn, t, am, row, asql, apre, lo=1, hi=100):
    rl1._fresh(dsn, t, am)
    a = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    try:
        a.execute("SET statement_timeout = '30s'")
        if apre:
            a.execute(apre.format(t=t))
        errs = {}
        w = _bg(dsn, t, [SLEEPUP.format(t=t, lo=lo, hi=hi, s=4), "COMMIT" if apre else "ROLLBACK"], errs)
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


def _twowriters(dsn, t, am):
    rl1._fresh(dsn, t, am)
    errs = {}
    x = _bg(dsn, f"{t}x", [SLEEPUP.format(t=t, lo=1, hi=100, s=4), "ROLLBACK"], errs)
    y = _bg(dsn, f"{t}y", [SLEEPUP.format(t=t, lo=1001, hi=1100, s=4), "ROLLBACK"], errs)
    slept = _asleep(dsn, f"{t}x") and _asleep(dsn, f"{t}y")
    if not slept:
        x.join(60)
        y.join(60)
        return "the writers never slept"
    r = (f"{_state(dsn, f'SELECT v FROM {t} WHERE id = 90 FOR SHARE NOWAIT')},"
         f"{_state(dsn, f'SELECT v FROM {t} WHERE id = 1090 FOR SHARE NOWAIT')}")
    x.join(60)
    y.join(60)
    return r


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
                    note += f"{s} did not wait;"
            else:
                run(s, sql.format(t=t))
        for s in "abc":
            if s not in threads or not threads[s].is_alive():
                run(s, "COMMIT")
        for s, th in threads.items():
            th.join(60)
            if th.is_alive():
                note += f"{s} never finished;"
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
        for key, _n, _eh, _ec in NAP:
            row, asql, apre = (1, f"{LK} FOR SHARE;", RR) if key == "nap1" else \
                (90, "SELECT v FROM {t} WHERE id = 90 FOR SHARE;", "")
            for am in ("heap", "pgcolumnar"):
                r[(key, am)] = _nap(dsn, f"{key}_{am[0]}", am, row, asql, apre)
        for am in ("heap", "pgcolumnar"):
            r[("two", am)] = _twowriters(dsn, f"tw_{am[0]}", am)
        r["reclaim"] = _reclaim(dsn)
        for key, _n, _eh, _ec, kind, bsql, bend, asql in SCEN:
            for am in ("heap", "pgcolumnar"):
                r[(key, am)] = rl1._scenario(dsn, f"{key}_{am[0]}", am, kind, bsql, bend, asql, {})
        for am in ("heap", "pgcolumnar"):
            r[("wide", am)] = _wide(dsn, am)
        for key, _n, _eh, _ec, dl, steps in STEPS:
            for am in ("heap", "pgcolumnar"):
                res = _steps(dsn, f"{key}_{am[0]}", am, steps)
                r[(key, am)] = "deadlock" if dl and "40P01" in res else res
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
                       or exc.sqlstate == "0A000" or "not supported" in msg else f"not refused: {msg.splitlines()[0]}")
        yield r
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_premise_budget(rlc, expect):
    expect.text(rlc["buckets"], "1024", "premise: the per-transaction budget is 1024 row locks, below the 1500-row and 3000-row arms")


def test_marks_setting(rlc, expect):
    expect.text(rlc["marks"], "16", "the unflushed-marks table is set to 16 entries")


ALL = [(k, n, eh, ec) for k, n, eh, ec in NAP] + [(a[0], a[1], a[2], a[3]) for a in SCEN]


@pytest.mark.parametrize("arm", ALL, ids=[a[0] for a in ALL])
def test_heap_control(rlc, expect, arm):
    key, name, eh, _ec = arm
    expect.text(rlc[(key, "heap")], eh, f"heap control: {name}")


@pytest.mark.parametrize("arm", ALL, ids=[a[0] for a in ALL])
def test_pgcolumnar(rlc, expect, arm):
    key, name, _eh, ec = arm
    expect.text(rlc[(key, "pgcolumnar")], ec, name)


def test_two_writers_heap_control(rlc, expect):
    expect.text(rlc[("two", "heap")], "55P03,55P03",
                "heap control: with two running statements filling the 16-entry table, FOR SHARE NOWAIT on each writer's row 90 is refused (55P03)")


def test_two_writers(rlc, expect):
    expect.text(rlc[("two", "pgcolumnar")], "55P03,55P03",
                "with two running statements filling the 16-entry table, FOR SHARE NOWAIT on each writer's row 90 is refused (55P03)")


def test_reclaim(rlc, expect):
    expect.text(rlc["reclaim"], "in use=10 overflows=0",
                "a writer terminated mid-statement leaves no lasting entries: the next writer's 10 marks fit with no overflow flush")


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
        got = "within" if int(c) <= max(int(h) * 3, 100) else f"pgcolumnar {c} ms, heap {h} ms"
    expect.text(got, "within", "8 workers locking one hot row for 10 s: no wait is longer than 3 times heap's longest, or 100 ms")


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
                "without shared_preload_libraries, FOR SHARE on a columnar table is refused: the library does not load, or 0A000")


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
