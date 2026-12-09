"""A foreign-key action at REPEATABLE READ or SERIALIZABLE does not change a columnar child
row the transaction's snapshot never saw (#2462). The pytest twin of `test/fk_crosscheck.sh`,
every check by the shell's name.

A referential action runs its DELETE or UPDATE of the child at the latest snapshot and passes
the transaction snapshot as the crosscheck. A row the crosscheck cannot see was committed after
the transaction began: heap returns TM_Updated for it and the executor raises 40001.
pgcolumnar's tuple_delete and tuple_update ignored the crosscheck, so the action changed that
row and the transaction committed.

Every case: a heap parent (1, 2, 150), a child holding (10, 1). T begins and reads the child;
another connection inserts (11, 1) and commits; T deletes or rekeys parent 1 and commits. Each
check runs the identical steps on a heap child and on a columnar child.

ONE THREAD ORDERS EVERY STEP. The shell needs an advisory-lock gate for the same order; here
it is the program order. The shell's ON_ERROR_ROLLBACK is a savepoint around T's action.
ON A PRIVATE DATABASE.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_fk_crosscheck"
ISOS = ["REPEATABLE READ", "SERIALIZABLE"]
CASES = ["del_cascade", "del_setnull", "upd_cascade", "move"]


def _err(exc):
    return exc.sqlstate or query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _one(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, *sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            conn.execute(sql)


def _block(dsn, sql):
    """The shell's psql_block: "ok", or the SQLSTATE the statement failed with."""
    try:
        _run(dsn, sql)
        return "ok"
    except psycopg.Error as exc:
        return _err(exc)


def _fresh(dsn, t, am, case):
    fk = {"del_cascade": "ON DELETE CASCADE", "del_setnull": "ON DELETE SET NULL"}.get(case, "ON UPDATE CASCADE")
    _run(dsn, f"DROP TABLE IF EXISTS {t}", f"DROP TABLE IF EXISTS {t}_p",
         f"CREATE TABLE {t}_p (id int PRIMARY KEY)", f"INSERT INTO {t}_p VALUES (1), (2), (150)")
    if case == "move":
        _run(dsn, f"CREATE TABLE {t} (id int, pid int REFERENCES {t}_p {fk}, v int) PARTITION BY RANGE (pid)",
             f"CREATE TABLE {t}_1 PARTITION OF {t} FOR VALUES FROM (0) TO (100) USING {am}",
             f"CREATE TABLE {t}_2 PARTITION OF {t} FOR VALUES FROM (100) TO (200) USING {am}",
             f"INSERT INTO {t} VALUES (10, 1, 0)")
    else:
        _run(dsn, f"CREATE TABLE {t} (id int PRIMARY KEY, pid int REFERENCES {t}_p {fk}, v int) USING {am}",
             f"INSERT INTO {t} VALUES (10, 1, 0)")


def _action_of(case, t):
    if case.startswith("del_"):
        return f"DELETE FROM {t}_p WHERE id = 1"
    if case == "upd_cascade":
        return f"UPDATE {t}_p SET id = 3 WHERE id = 1"
    return f"UPDATE {t}_p SET id = 151 WHERE id = 1"


def _race(dsn, child, iso, racer_sqls, cont=False, newrow="11, 1", between=None):
    """T begins at iso and reads child; another connection inserts newrow; T runs racer_sqls
    and commits. -> T's first SQLSTATE, else its last value, else "ok". With cont, T goes on
    past an error (a savepoint per statement, as psql's ON_ERROR_ROLLBACK) and commits:
    -> "<first SQLSTATE or ok>|<last value>"."""
    t = psycopg.connect(dsn, autocommit=True)
    try:
        t.execute(f"BEGIN ISOLATION LEVEL {iso}")
        t.execute(f"SELECT count(*) FROM {child}").fetchone()
        if between is None:
            _run(dsn, f"INSERT INTO {child} VALUES ({newrow}, 0)")
        else:
            between(child)
        first, last = None, None
        for sql in racer_sqls:
            if cont:
                t.execute("SAVEPOINT s")
            try:
                cur = t.execute(sql)
                if cur.description:
                    row = cur.fetchone()
                    last = "" if row is None or row[0] is None else str(row[0])
            except psycopg.Error as exc:
                if not cont:
                    t.execute("ROLLBACK")
                    return _err(exc)
                first = first or _err(exc)
                t.execute("ROLLBACK TO SAVEPOINT s")
        t.execute("COMMIT")
        if cont:
            return f"{first or 'ok'}|{last or ''}"
        return last if last is not None else "ok"
    finally:
        t.close()


def _rows(dsn, t):
    return _one(dsn, f"SELECT coalesce((SELECT string_agg(id || ':' || coalesce(pid::text, 'null'), ',' ORDER BY id)"
                     f" FROM {t}), 'none') || '/' || (SELECT string_agg(id::text, ',' ORDER BY id) FROM {t}_p)")


def _tag(iso):
    return iso.split()[0].lower()


def _both(dsn, case, iso):
    out = []
    for am in ("heap", "pgcolumnar"):
        t = f"xc_{case}_{_tag(iso)}_{am[0]}"
        _fresh(dsn, t, am, case)
        got = _race(dsn, t, iso, [_action_of(case, t)])
        out.append(f"{'columnar' if am == 'pgcolumnar' else am}={got}|{_rows(dsn, t)}")
    return " ".join(out)


def _seen(dsn, iso):
    out = []
    for case in CASES:
        for am in ("heap", "pgcolumnar"):
            t = f"xc_seen_{case}_{_tag(iso)}_{am[0]}"
            _fresh(dsn, t, am, case)
            got = _race(dsn, t, iso, [f"INSERT INTO {t} VALUES (12, 1, 0)", _action_of(case, t)], newrow="11, 2")
            out.append(f"{case}:{'columnar' if am == 'pgcolumnar' else am}={got}|{_rows(dsn, t)}")
    return " ".join(out)


def _after(dsn, case):
    out = []
    for am in ("heap", "pgcolumnar"):
        t = f"xc_after_{case}_{am[0]}"
        _fresh(dsn, t, am, case)
        got = _race(dsn, t, "REPEATABLE READ", [
            _action_of(case, t), f"UPDATE {t} SET v = 1 WHERE id = 10",
            f"SELECT string_agg(id || ':' || pid || ':' || v, ',' ORDER BY id) FROM {t}"], cont=True)
        other = _block(dsn, f"UPDATE {t} SET v = 2 WHERE id = 11")
        rows = _one(dsn, f"SELECT string_agg(id || ':' || pid || ':' || v, ',' ORDER BY id) FROM {t}")
        out.append(f"{'columnar' if am == 'pgcolumnar' else am}={got}|{other}|{rows}")
    return " ".join(out)


def _moved(dsn, r):
    """jdatcmd's probe on #2463: a row compact_rewrite moved is one T saw. The heap control
    runs VACUUM, which moves nothing."""
    out, notes = [], []
    for am in ("heap", "pgcolumnar"):
        t = f"xc_moved_{am[0]}"
        _run(dsn, f"DROP TABLE IF EXISTS {t}", f"DROP TABLE IF EXISTS {t}_p", f"DROP TABLE IF EXISTS {t}_before",
             f"CREATE TABLE {t}_p (id int PRIMARY KEY)", f"INSERT INTO {t}_p VALUES (1), (2)",
             f"CREATE TABLE {t} (id int, pid int REFERENCES {t}_p ON DELETE CASCADE, v int) USING {am}",
             f"INSERT INTO {t} SELECT g, CASE WHEN g <= 10 THEN 1 ELSE 2 END, 0 FROM generate_series(1, 3000) g",
             f"DELETE FROM {t} WHERE id BETWEEN 11 AND 900",
             f"CREATE TABLE {t}_before AS SELECT ctid AS t FROM {t} WHERE pid = 1")
        note = {}

        def between(child, am=am, note=note):
            if am == "heap":
                _run(dsn, f"VACUUM {child}")
                rewrote = "vacuum"
            else:
                rewrote = _one(dsn, f"SELECT pgcolumnar.compact_rewrite('{child}', 0.2)") or "none"
            moved = _one(dsn, f"SELECT count(*) FROM {child} WHERE pid = 1 AND ctid NOT IN (SELECT t FROM {child}_before)")
            total = _one(dsn, f"SELECT count(*) FROM {child} WHERE pid = 1")
            note["v"] = f"rewrote={rewrote} moved={moved}/{total}"

        got = _race(dsn, t, "REPEATABLE READ", [f"DELETE FROM {t}_p WHERE id = 1"], between=between)
        out.append(f"{'columnar' if am == 'pgcolumnar' else am}={got}|{_one(dsn, f'SELECT count(*) FROM {t} WHERE pid = 1')}")
        notes.append(note.get("v", "rewrite did not run"))
    r["moved premise"] = f"heap: {notes[0]} columnar: {notes[1]}"
    r["moved"] = f"{' '.join(out)} ({notes[1].split()[-1]})"


@pytest.fixture(scope="module")
def xc(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        for iso in ISOS + ["READ COMMITTED"]:
            out = []
            for am in ("heap", "pgcolumnar"):
                t = f"xc_pre_{_tag(iso)}_{am[0]}"
                _fresh(dsn, t, am, "del_cascade")
                got = _race(dsn, t, iso, [f"SELECT count(*) FROM {t}"])
                out.append(f"{'columnar' if am == 'pgcolumnar' else am}={got}|{_one(dsn, f'SELECT count(*) FROM {t}')}")
            r[("premise", iso)] = " ".join(out)
            for case in CASES:
                r[(case, iso)] = _both(dsn, case, iso)
            if iso in ISOS:
                r[("seen", iso)] = _seen(dsn, iso)
        for case in ("del_cascade", "upd_cascade"):
            r[("after", case)] = _after(dsn, case)
        _moved(dsn, r)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- premise: the new child row is committed, and T's snapshot cannot see it ----------------

@pytest.mark.parametrize("iso", ISOS)
def test_premise_new_row_committed_and_unseen(xc, expect, iso):
    expect.text(xc[("premise", iso)], "heap=1|2 columnar=1|2",
                f"premise ({iso}): row 11 is committed, and T's snapshot does not see it")


def test_premise_read_committed_sees_new_row(xc, expect):
    expect.text(xc[("premise", "READ COMMITTED")], "heap=2|2 columnar=2|2",
                "premise (READ COMMITTED): row 11 is committed, and T's snapshot sees it")


# ---- REPEATABLE READ and SERIALIZABLE: 40001, and the child is unchanged --------------------

UNCHANGED = "heap=40001|10:1,11:1/1,2,150 columnar=40001|10:1,11:1/1,2,150"


@pytest.mark.parametrize("iso", ISOS)
def test_cascade_delete_of_unseen_row_fails(xc, expect, iso):
    expect.text(xc[("del_cascade", iso)], UNCHANGED,
                f"{iso}: ON DELETE CASCADE into a columnar child fails with 40001 on a row T never saw, as heap")


@pytest.mark.parametrize("iso", ISOS)
def test_set_null_of_unseen_row_fails(xc, expect, iso):
    expect.text(xc[("del_setnull", iso)], UNCHANGED,
                f"{iso}: ON DELETE SET NULL into a columnar child fails with 40001 on a row T never saw, as heap")


@pytest.mark.parametrize("iso", ISOS)
def test_cascade_update_of_unseen_row_fails(xc, expect, iso):
    expect.text(xc[("upd_cascade", iso)], UNCHANGED,
                f"{iso}: ON UPDATE CASCADE into a columnar child fails with 40001 on a row T never saw, as heap")


@pytest.mark.parametrize("iso", ISOS)
def test_cascade_move_of_unseen_row_fails(xc, expect, iso):
    expect.text(xc[("move", iso)], UNCHANGED,
                f"{iso}: ON UPDATE CASCADE that moves a columnar partition's rows fails with 40001 on a row T never saw, as heap")


# ---- the controls: rows T can see are still changed ----------------------------------------

SEEN = " ".join([
    "del_cascade:heap=ok|11:2/2,150 del_cascade:columnar=ok|11:2/2,150",
    "del_setnull:heap=ok|10:null,11:2,12:null/2,150 del_setnull:columnar=ok|10:null,11:2,12:null/2,150",
    "upd_cascade:heap=ok|10:3,11:2,12:3/2,3,150 upd_cascade:columnar=ok|10:3,11:2,12:3/2,3,150",
    "move:heap=ok|10:151,11:2,12:151/2,150,151 move:columnar=ok|10:151,11:2,12:151/2,150,151"])


@pytest.mark.parametrize("iso", ISOS)
def test_actions_still_change_rows_t_saw(xc, expect, iso):
    expect.text(xc[("seen", iso)], SEEN,
                f"{iso}: every action still changes the columnar rows T saw and the row T inserted, beside a concurrent row of another parent, as heap")


# ---- READ COMMITTED: no crosscheck, so the action reaches the new row too -------------------

def test_read_committed_cascade_delete_reaches_new_row(xc, expect):
    expect.text(xc[("del_cascade", "READ COMMITTED")], "heap=ok|none/2,150 columnar=ok|none/2,150",
                "READ COMMITTED: ON DELETE CASCADE deletes the row committed after T began too, as heap")


def test_read_committed_set_null_reaches_new_row(xc, expect):
    expect.text(xc[("del_setnull", "READ COMMITTED")], "heap=ok|10:null,11:null/2,150 columnar=ok|10:null,11:null/2,150",
                "READ COMMITTED: ON DELETE SET NULL nulls the row committed after T began too, as heap")


def test_read_committed_cascade_update_reaches_new_row(xc, expect):
    expect.text(xc[("upd_cascade", "READ COMMITTED")], "heap=ok|10:3,11:3/2,3,150 columnar=ok|10:3,11:3/2,3,150",
                "READ COMMITTED: ON UPDATE CASCADE rekeys the row committed after T began too, as heap")


def test_read_committed_cascade_move_reaches_new_row(xc, expect):
    expect.text(xc[("move", "READ COMMITTED")], "heap=ok|10:151,11:151/2,150,151 columnar=ok|10:151,11:151/2,150,151",
                "READ COMMITTED: ON UPDATE CASCADE moves the row committed after T began to the other partition too, as heap")


# ---- a refused action leaves nothing behind ------------------------------------------------

AFTER = "heap=40001|10:1:1|ok|10:1:1,11:1:2 columnar=40001|10:1:1|ok|10:1:1,11:1:2"


def test_refused_cascade_delete_leaves_nothing(xc, expect):
    expect.text(xc[("after", "del_cascade")], AFTER,
                "REPEATABLE READ: after a refused ON DELETE CASCADE, T and then another session change both rows, as heap")


def test_refused_cascade_update_leaves_nothing(xc, expect):
    expect.text(xc[("after", "upd_cascade")], AFTER,
                "REPEATABLE READ: after a refused ON UPDATE CASCADE, T and then another session change both rows, as heap")


# ---- a row an online rewrite moved is one T saw (#2463 review) ----------------------------

def test_premise_rewrite_moved_the_rows(xc, expect):
    expect.text(xc["moved premise"], "heap: rewrote=vacuum moved=0/10 columnar: rewrote=1 moved=10/10",
                "premise: compact_rewrite rewrote one group and moved all ten rows of parent 1 to new row numbers, and VACUUM moved none of heap's")


def test_cascade_deletes_rows_a_rewrite_moved(xc, expect):
    """The value carries the move count, so it cannot pass on a rewrite that moved nothing."""
    expect.text(xc["moved"], "heap=ok|0 columnar=ok|0 (moved=10/10)",
                "REPEATABLE READ: ON DELETE CASCADE deletes the columnar rows T saw that a concurrent compact_rewrite moved, as heap")
