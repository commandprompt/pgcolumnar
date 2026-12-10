"""READ COMMITTED follows the update chain (#2425): acceptance arms, RED BY DESIGN until
#2425 lands. The pytest twin of `test/rc_follow.sh`, every check by the shell's name.

At READ COMMITTED, heap's UPDATE, DELETE and SELECT ... FOR <mode> that waited for a
writer which then committed an UPDATE of the row follow the update chain to its last
version, recheck the WHERE against it (EvalPlanQual) and act on it. pgcolumnar raises
40001 instead (#683), as docs/limitations.md and test_row_locking.py's "documented:"
arms say. Every check here expects HEAP'S value and runs a heap control on the same
steps, so the follow arms fail on pgcolumnar until #2425 is implemented. The guards
(REPEATABLE READ, SERIALIZABLE, a move to another partition, a WHERE the new version no
longer matches, ON CONFLICT DO UPDATE) pass today and must keep passing.

b opens a transaction and writes the row; c, when an arm has one, starts its own write
and waits for b; a's statement runs on a thread while the main thread reads whether a
has an ungranted lock ("waits") or finished first ("none"). b commits, c commits once
its statement finished, and the check reads a's outcome and the row. An outcome is the
SQLSTATE, ok:<command tag> for a write, or ok:<last row> / ok for a SELECT. An error's
message is printed on a "note:" line and not compared. Statements give up after 30 s
(57014). Fixture: 3000 rows in row groups of 1000. ON A PRIVATE DATABASE.
"""
import threading
import time

import psycopg
import pytest

DB = "pgc_rc_follow"
ROW1 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 1"
ROW5000 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 5000"
PROW = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id IN (1, 9001)"
RWROW = ("SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM {t}_ct) = 2 "
         "THEN 'moved' ELSE 'stayed' END FROM {t} WHERE id = KEY")
LOCKS = "SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted"
U1 = "UPDATE {t} SET v = 1 WHERE id = 1"
AU = "UPDATE {t} SET v = v + 10 WHERE id = 1"
AD = "DELETE FROM {t} WHERE id = 1"
LK = "SELECT v FROM {t} WHERE id = 1"
RR = ["BEGIN ISOLATION LEVEL REPEATABLE READ", "SELECT count(*) FROM {t}"]
SR = ["BEGIN ISOLATION LEVEL SERIALIZABLE", "SELECT count(*) FROM {t}"]
MOVE = "UPDATE {t} SET id = 9001 WHERE id = 1"
AUG = "UPDATE {t} SET v = v + 10 WHERE id = 1 AND rf_gate()"
LKG = "SELECT v FROM {t} WHERE id = 1 AND rf_gate() FOR UPDATE"
FUNCS = """
CREATE OR REPLACE FUNCTION rf_isheap(t regclass) RETURNS boolean LANGUAGE sql AS
    $$ SELECT a.amname = 'heap' FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t $$;
CREATE OR REPLACE FUNCTION rf_rewrite(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t); RETURN 0; END IF;
    RETURN pgcolumnar.compact_rewrite(t, 0.0);
END $$;
CREATE OR REPLACE FUNCTION rf_recluster(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t); RETURN 0; END IF;
    RETURN pgcolumnar.recluster(t, 'v', 'id');
END $$;
CREATE OR REPLACE FUNCTION rf_merge(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id >= 5000', t); RETURN 0; END IF;
    RETURN pgcolumnar.merge_small_groups(t);
END $$;
CREATE OR REPLACE FUNCTION rf_gate() RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(4242);
    RETURN true;
END $$;
CREATE OR REPLACE FUNCTION rf_pass() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;"""

# (name, expected = heap's value, kind, b's SQL, a's SQL, options)
# options: pre (a, before b), post (a, after), row, c (waits for b, commits after it)
ARMS = [
    # 1. a waiter behind a committed UPDATE gets the new version
    ("READ COMMITTED UPDATE waiting for an UPDATE that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "", U1, AU, {}),
    ("READ COMMITTED DELETE waiting for an UPDATE that commits deletes the new version",
     "waits|ok:DELETE 1|0:-1", "", U1, AD, {}),
    ("READ COMMITTED FOR UPDATE waiting for an UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", U1, f"{LK} FOR UPDATE", {}),
    ("READ COMMITTED FOR NO KEY UPDATE waiting for an UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", U1, f"{LK} FOR NO KEY UPDATE", {}),
    ("READ COMMITTED FOR SHARE waiting for an UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", U1, f"{LK} FOR SHARE", {}),
    # FOR KEY SHARE does not wait for a non-key UPDATE, so b changes the key away and back
    ("READ COMMITTED FOR KEY SHARE waiting for a key UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", ["UPDATE {t} SET id = 9000, v = 1 WHERE id = 1", "UPDATE {t} SET id = 1 WHERE id = 9000"],
     f"{LK} FOR KEY SHARE", {}),
    ("READ COMMITTED UPDATE through a partitioned table waiting for an UPDATE within the partition that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "part", U1, AU, {}),
    ("READ COMMITTED UPDATE of a row in a one-row group waiting for an UPDATE that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "", "UPDATE {t} SET v = 1 WHERE id = 5000", "UPDATE {t} SET v = v + 10 WHERE id = 5000",
     {"pre": "INSERT INTO {t} VALUES (5000, 0)", "row": ROW5000}),
    # 2. a chain of two committed updates: the last version. a's snapshot predates b's
    # commit (rf_gate, see _scenario); c updates b's version and stays open, a waits for c.
    ("READ COMMITTED UPDATE behind a chain of two committed UPDATEs updates the last version",
     "waits|ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111", "", U1, AUG, {"c": "UPDATE {t} SET v = v + 100 WHERE id = 1"}),
    ("READ COMMITTED FOR UPDATE behind a chain of two committed UPDATEs returns the last version",
     "waits|ok:101|c:waits,ok:UPDATE 1|1:101", "", U1, LKG, {"c": "UPDATE {t} SET v = v + 100 WHERE id = 1"}),
    # 3. a chain that ends in a committed DELETE: no row, no error
    ("READ COMMITTED UPDATE behind an UPDATE and then a DELETE, both committed, updates nothing",
     "waits|ok:UPDATE 0|c:waits,ok:DELETE 1|0:-1", "", U1, AUG, {"c": AD}),
    ("READ COMMITTED FOR UPDATE behind an UPDATE and then a DELETE, both committed, returns nothing",
     "waits|ok|c:waits,ok:DELETE 1|0:-1", "", U1, LKG, {"c": AD}),
    ("READ COMMITTED UPDATE waiting for a transaction that updated the row and then deleted it updates nothing",
     "waits|ok:UPDATE 0|0:-1", "", [U1, AD], AU, {}),
    # 4. the new version no longer matches the WHERE: skipped
    ("READ COMMITTED UPDATE waiting for an UPDATE that commits skips the new version its WHERE no longer matches",
     "waits|ok:UPDATE 0|1:1", "", U1, "UPDATE {t} SET v = v + 10 WHERE id = 1 AND v = 0", {}),
    ("READ COMMITTED DELETE waiting for an UPDATE that commits skips the new version its WHERE no longer matches",
     "waits|ok:DELETE 0|1:1", "", U1, "DELETE FROM {t} WHERE id = 1 AND v = 0", {}),
    ("READ COMMITTED FOR UPDATE waiting for an UPDATE that commits skips the new version its WHERE no longer matches",
     "waits|ok|1:1", "", U1, "SELECT v FROM {t} WHERE id = 1 AND v = 0 FOR UPDATE", {}),
    # 5. a move to another partition: 40001, as on heap
    ("READ COMMITTED UPDATE waiting for an UPDATE that moved the row to another partition fails with 40001",
     "waits|40001|1:0", "part", MOVE, AU, {"row": PROW}),
    ("READ COMMITTED DELETE waiting for an UPDATE that moved the row to another partition fails with 40001",
     "waits|40001|1:0", "part", MOVE, AD, {"row": PROW}),
    ("READ COMMITTED FOR UPDATE waiting for an UPDATE that moved the row to another partition fails with 40001",
     "waits|40001|1:0", "part", MOVE, f"{LK} FOR UPDATE", {"row": PROW}),
    # 6. guards: REPEATABLE READ, SERIALIZABLE, and a waited-for DELETE
    ("REPEATABLE READ UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AU, {"pre": RR, "post": "ROLLBACK"}),
    ("REPEATABLE READ DELETE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AD, {"pre": RR, "post": "ROLLBACK"}),
    ("REPEATABLE READ FOR UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, f"{LK} FOR UPDATE", {"pre": RR, "post": "ROLLBACK"}),
    ("SERIALIZABLE UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AU, {"pre": SR, "post": "ROLLBACK"}),
    ("SERIALIZABLE DELETE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AD, {"pre": SR, "post": "ROLLBACK"}),
    ("SERIALIZABLE FOR UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, f"{LK} FOR UPDATE", {"pre": SR, "post": "ROLLBACK"}),
    ("REPEATABLE READ UPDATE waiting for a DELETE that commits fails with 40001",
     "waits|40001|0:-1", "", AD, AU, {"pre": RR, "post": "ROLLBACK"}),
    ("READ COMMITTED UPDATE waiting for a DELETE that commits updates nothing",
     "waits|ok:UPDATE 0|0:-1", "", AD, AU, {}),
    ("READ COMMITTED DELETE waiting for a DELETE that commits deletes nothing",
     "waits|ok:DELETE 0|0:-1", "", AD, AD, {}),
    ("READ COMMITTED FOR UPDATE waiting for a DELETE that commits returns nothing",
     "waits|ok|0:-1", "", AD, f"{LK} FOR UPDATE", {}),
]

# 7. a row an online rewrite moved (jdatcmd, #2425, 2026-12-09). b runs the rewrite and
# stays open, so a's statement takes its snapshot before the rewrite commits. {t}_ct
# holds the row's ctid before the rewrite and inside b after it; "moved" says the
# rewrite gave it a new ctid. Heap's control is a non-key UPDATE of the same rows.
RWPRE = ["DELETE FROM {t} WHERE id BETWEEN 2 AND 900", "CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 1"]
MGPRE = ["INSERT INTO {t} SELECT g, 0 FROM generate_series(5000, 5299) g",
         "INSERT INTO {t} SELECT g, 0 FROM generate_series(5300, 5599) g",
         "INSERT INTO {t} SELECT g, 0 FROM generate_series(5600, 5899) g",
         "VACUUM {t}", "CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 5000"]
for _fn, _verb, _key, _pre in (("rewrite", "compact_rewrite", 1, RWPRE), ("recluster", "recluster", 1, RWPRE),
                                ("merge", "merge_small_groups", 5000, MGPRE)):
    _bs = [f"SELECT rf_{_fn}('{{t}}') >= 0", f"INSERT INTO {{t}}_ct SELECT ctid FROM {{t}} WHERE id = {_key}"]
    _opt = {"pre": _pre, "row": RWROW.replace("KEY", str(_key))}
    ARMS += [
        (f"READ COMMITTED FOR UPDATE waiting for a {_verb} that moved the row returns the moved row once it commits",
         "waits|ok:0|1:0:moved", "", _bs, f"SELECT v FROM {{t}} WHERE id = {_key} FOR UPDATE", _opt),
        (f"READ COMMITTED UPDATE waiting for a {_verb} that moved the row updates the moved row once it commits",
         "waits|ok:UPDATE 1|1:10:moved", "", _bs, f"UPDATE {{t}} SET v = v + 10 WHERE id = {_key}", _opt),
        (f"READ COMMITTED DELETE waiting for a {_verb} that moved the row deletes the moved row once it commits",
         "waits|ok:DELETE 1|0:-1:moved", "", _bs, f"DELETE FROM {{t}} WHERE id = {_key}", _opt),
    ]

ARMS += [
    # 8. a BEFORE ROW trigger: EvalPlanQual through GetTupleForTrigger
    ("READ COMMITTED UPDATE of a table with a BEFORE ROW UPDATE trigger, waiting for an UPDATE that commits, updates the new version",
     "waits|ok:UPDATE 1|1:11", "trig", U1, AU, {}),
    ("READ COMMITTED DELETE from a table with a BEFORE ROW DELETE trigger, waiting for an UPDATE that commits, deletes the new version",
     "waits|ok:DELETE 1|0:-1", "trig", U1, AD, {}),
    # 9. ON CONFLICT DO UPDATE; SET reads the target's v, so old (0 + 10) and new (1 + 10) differ
    ("READ COMMITTED ON CONFLICT DO UPDATE waiting for an UPDATE of the conflicting row that commits updates the new version",
     "waits|ok:INSERT 0 1|1:11", "", U1, "INSERT INTO {t} AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v", {}),
]


def _list(sql):
    return sql if isinstance(sql, list) else [sql]


def _one(dsn, sql):
    with psycopg.connect(dsn, autocommit=True) as conn:
        cur = conn.execute(sql)
        row = cur.fetchone() if cur.description else None
        return "" if row is None or row[0] is None else str(row[0])


def _read(dsn, sql):
    """_one, or empty when the read fails, as the shell's q()."""
    try:
        return _one(dsn, sql)
    except psycopg.Error:
        return ""


def _quiet(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error:
        pass


def _fresh(dsn, t, am, kind=""):
    """3000 rows; kind part (partitioned at 2000) or trig, as the shell's fresh()."""
    _quiet(dsn, f"DROP TABLE IF EXISTS {t}_ct")
    _quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    with psycopg.connect(dsn, autocommit=True) as conn:
        if kind == "part":
            conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)")
            conn.execute(f"CREATE TABLE {t}_1 PARTITION OF {t} FOR VALUES FROM (0) TO (2000) USING {am}")
            conn.execute(f"CREATE TABLE {t}_2 PARTITION OF {t} FOR VALUES FROM (2000) TO (20000) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}_1', stripe_row_limit => 1000)")
                conn.execute(f"SELECT pgcolumnar.set_options('{t}_2', stripe_row_limit => 1000)")
        else:
            conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
        if kind == "trig":
            conn.execute(f"CREATE TRIGGER {t}_t BEFORE UPDATE OR DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION rf_pass()")


def _outcome(cur):
    """ok:<command tag> for a write, ok:<last row> or ok for a SELECT, as the shell's span()."""
    if cur.description:
        rows = cur.fetchall()
        if rows and rows[-1][0] is not None and str(rows[-1][0]) != "":
            return f"ok:{rows[-1][0]}"
        return "ok"
    return f"ok:{cur.statusmessage}"


def _err(exc):
    return exc.sqlstate or type(exc).__name__


def _note(who, exc):
    print(f"note: {who}: {_err(exc)} {exc.diag.message_primary}")


def _watch(watch, pid, th, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if not th.is_alive():
            return "none"
        if watch.execute(LOCKS, (pid,)).fetchone()[0] > 0:
            return "waits"
        time.sleep(0.05)
    return "timeout"


def _start(conn, stmts, got, key, who):
    def go():
        try:
            cur = None
            for st in stmts:
                cur = conn.execute(st)
            got[key] = _outcome(cur)
        except psycopg.Error as exc:
            _note(who, exc)
            got[key] = _err(exc)
    th = threading.Thread(target=go, daemon=True)
    th.start()
    return th


def _scenario(dsn, t, am, kind, bsql, asql, opt):
    """-> "<a's wait>|<a's outcome>[|c:<c's wait>,<c's outcome>]|<row after all>"

    With opt["c"], a chain, as the shell's scen(): g holds advisory lock 4242 and a's
    statement calls rf_gate(), so it takes its snapshot while b is open and stops before
    the row. c waits for b; b commits; c's statement finishes and c stays open; g lets
    a go; the wait is read with c open; then c commits. Without the gate, heap's a and c
    race for b's new version once b commits."""
    _fresh(dsn, t, am, kind)
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    c = psycopg.connect(dsn, autocommit=True)
    g = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    ta = tc = threading.Thread(target=lambda: None)
    fmt = lambda sql: [s.format(t=t) for s in _list(sql)]  # noqa: E731
    chain = bool(opt.get("c"))
    try:
        for conn in (a, b, c, g):
            conn.execute("SET statement_timeout = '30s'")
        for st in fmt(opt.get("pre", [])):
            try:
                a.execute(st)
            except psycopg.Error:
                pass
        if chain:
            g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4242)")
        extra = ""
        try:
            b.execute("BEGIN")
            for st in fmt(bsql):
                b.execute(st)
        except psycopg.Error as exc:
            extra = f",b failed: {_err(exc)}"
        got = {}
        cw = ""
        ta = _start(a, fmt(asql), got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        if chain:
            c.execute("BEGIN")
            tc = _start(c, fmt(opt["c"]), got, "c", f"{am} c")
            cw = _watch(watch, c.info.backend_pid, tc)
        try:
            b.execute("COMMIT")
        except psycopg.Error as exc:
            extra = extra or f",b failed: {_err(exc)}"
        if chain:
            tc.join(60)
            if tc.is_alive():
                cw += ",c never finished"
            if wait != "waits":
                wait += ",a was not held by the gate"
            g.execute("COMMIT")
            wait = _watch(watch, a.info.backend_pid, ta)
            if not tc.is_alive():
                c.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome{extra}|not read"
        out = got.get("a", "no outcome")
        for st in _list(opt.get("post", [])):
            try:
                a.execute(st)
            except psycopg.Error:
                pass
        if chain:
            extra += f"|c:{cw},{got.get('c', 'no outcome')}"
        return f"{wait}|{out}{extra}|{_read(dsn, opt.get('row', ROW1).format(t=t))}"
    finally:
        for conn, th in ((a, ta), (c, tc), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


@pytest.fixture(scope="module")
def rf(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _one(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(FUNCS)
        r = {}
        _fresh(dsn, "pre", "pgcolumnar")
        groups = ("SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number) "
                  "FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre')")
        r["groups"] = _one(dsn, groups)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("BEGIN")
            conn.execute("INSERT INTO pre VALUES (5000, 0)")
            r["buffered"] = str(conn.execute(groups).fetchone()[0])
            conn.execute("ROLLBACK")
        for i, (name, _want, kind, bsql, asql, opt) in enumerate(ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _scenario(dsn, f"rf{i}_{am[0]}", am, kind, bsql, asql, opt)
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            try:
                conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            except psycopg.Error as exc:
                print(f"-- {DB} left behind: {str(exc).splitlines()[0]}")


def test_rc_follow_premise_groups(rf, expect):
    expect.text(rf["groups"], "3:1000,1000,1000", "premise: the fixture holds 3000 rows in three row groups of 1000")


def test_rc_follow_premise_no_buffered_row(rf, expect):
    expect.text(rf["buffered"], "4:1000,1000,1000,1",
                "premise: an INSERT writes its row group when its statement ends, so no other session can wait on a still-buffered row")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_rc_follow_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], arm[1], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_rc_follow_pgcolumnar(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], arm[1], arm[0])


def test_rc_follow_no_crash(rf, expect):
    expect.text(str(rf["crashes"]), "0", "no backend was terminated by a signal")
