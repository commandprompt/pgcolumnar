"""A foreign-key check asks whether its row is live under SnapshotSelf, and the answer is
memoized (#2168). The pytest twin of `test/fk_self_liveness.sh`, every check by the
shell's name (#1341).

RI_FKey_check calls pgcolumnar_tuple_satisfies_snapshot under SnapshotSelf for every row
it checks, and since #2131 that is a real liveness lookup. SnapshotSelf is not MVCC, so
the row-group memo of #709 never served it: every check read the storage's whole
row-group list and the row's delete_vector rows. The SnapshotSelf memo keeps the list and
the last group's delete marks until this backend writes row_group or delete_vector again,
or a subtransaction aborts.

The cost is read as work done: pg_stat_get_xact_numscans on row_group_pkey and
delete_vector_pkey, before and after the measured INSERT in one transaction, because the
counters are pending stats of that backend. Each row also costs one row_group read that is
not the FK check's (the AFTER trigger re-fetches its row under SnapshotAny), so the bound
is rows + 20 for row_group, and 20 for delete_vector.

The correctness arms are the memo's invalidation: a group flushed, and a delete mark
flushed, after SET CONSTRAINTS ... IMMEDIATE filled the memo mid-transaction; a delete in
the second of two groups; two children that number their rows alike; and a deferrable
unique constraint's recheck, which also asks under SnapshotSelf, of a row in a group
flushed after the FK checks on the same table filled the memo. Controls:
immediate and deferred refusals, a parent inserted in the same transaction or statement,
and a self-referencing foreign key, accepted since row locks (#2095).

ON A PRIVATE DATABASE, built in the shell's order by a module fixture. A transaction runs
statement by statement on one connection, as psql runs a script, and reads "ok",
"connfail", or "<SQLSTATE>|<message>".
"""
import threading

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_fk_self_liveness"
COUNTERS = ("SELECT pg_stat_get_xact_numscans('pgcolumnar.row_group_pkey'::regclass), "
            "pg_stat_get_xact_numscans('pgcolumnar.row_group'::regclass), "
            "pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass)")
FK_B = 'insert or update on table "{t}" violates foreign key constraint "{t}_fk_b"'


def _failed(exc):
    diag = getattr(exc, "diag", None)
    primary = diag.message_primary if diag is not None else None
    return query_error(primary or (str(exc).splitlines()[0] if str(exc) else type(exc).__name__))


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return _failed(exc)
    return "" if row is None or row[0] is None else str(row[0])


def _xact(dsn, statements):
    """-> "ok", "connfail", or "<SQLSTATE>|<message>" of the first error, the shell's xact."""
    try:
        conn = psycopg.connect(dsn, autocommit=True, connect_timeout=10)
    except psycopg.OperationalError:
        return "connfail"
    with conn:
        try:
            for s in statements:
                conn.execute(s)
        except psycopg.Error as exc:
            return f"{exc.sqlstate}|{exc.diag.message_primary or ''}"
    return "ok"


def _setup(dsn, statements):
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            for s in statements:
                conn.execute(s)
    except psycopg.Error as exc:
        print(f"-- setup step failed: {_failed(exc)}")


def _child(dsn, t):
    _setup(dsn, [f"DROP TABLE IF EXISTS {t}",
                 f"CREATE TABLE {t} (id int, a int, b int) USING pgcolumnar",
                 f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)",
                 f"ALTER TABLE {t} ADD CONSTRAINT {t}_fk_a FOREIGN KEY (a) REFERENCES p DEFERRABLE INITIALLY DEFERRED",
                 f"ALTER TABLE {t} ADD CONSTRAINT {t}_fk_b FOREIGN KEY (b) REFERENCES p DEFERRABLE INITIALLY DEFERRED"])


def _count(dsn, t):
    return _value(dsn, f"SELECT count(*) FROM {t}")


def _groups(dsn, t):
    return _value(dsn, f"SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('{t}')")


def _crashes(cluster):
    try:
        return str((cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal"))
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _measured(dsn):
    """BEGIN, the counters, the 2000-row INSERT, the counters, COMMIT. -> (before, after),
    each a 3-tuple, or a query_error() in place of a reading that was not taken."""
    base = after = None
    try:
        with psycopg.connect(dsn, connect_timeout=10) as conn:
            base = conn.execute(COUNTERS).fetchone()
            conn.execute("INSERT INTO cf SELECT 100000 + g, 1 + g % 1000 FROM generate_series(1, 2000) g")
            after = conn.execute(COUNTERS).fetchone()
            conn.commit()
    except psycopg.Error as exc:
        err = _failed(exc)
        return (base or (err, err, err)), (after or (err, err, err))
    return base, after


def _ints(*vals):
    return all(isinstance(v, int) for v in vals)


AFTER_B = """CREATE FUNCTION after_b_flushed(k int) RETURNS int LANGUAGE plpgsql AS $$
    BEGIN
        PERFORM set_config('application_name', 'fk_self_a_probed', false);
        FOR i IN 1 .. 300 LOOP
            IF EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'fk_self_b'
                       AND state = 'active' AND query LIKE 'SELECT pg_sleep%') THEN
                RETURN k;
            END IF;
            PERFORM pg_sleep(0.1);
            PERFORM pg_stat_clear_snapshot();
        END LOOP;
        RAISE EXCEPTION 'session B did not flush within 30 s';
    END $$"""
WAIT_A = """DO $$ BEGIN
    FOR i IN 1 .. 300 LOOP
        EXIT WHEN EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'fk_self_a_probed');
        PERFORM pg_sleep(0.1);
        PERFORM pg_stat_clear_snapshot();
    END LOOP; END $$"""


def _session_b(dsn, out):
    """B: wait for A's first probe, flush a one-row group holding key 1001, sleep, commit. -> out["b"] is "b_rc=0" when every step ran, as the shell reads psql's status."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10, application_name="fk_self_b") as conn:
            conn.execute(WAIT_A)
            conn.execute("SET pgcolumnar.enable_unique_insert_lock = off")
            conn.execute("BEGIN")
            conn.execute("INSERT INTO u VALUES (1001, 0)")
            conn.execute("SELECT pg_sleep(2)")
            conn.execute("COMMIT")
        out["b"] = "b_rc=0"
    except psycopg.Error as exc:
        out["b"] = f"b_rc=failed {_failed(exc)}"


def _dirty_probe(dsn):
    _setup(dsn, ["CREATE TABLE u (id int, v int) USING pgcolumnar",
                 "SELECT pgcolumnar.set_options('u', stripe_row_limit => 1000)",
                 "CREATE UNIQUE INDEX u_id ON u (id)",
                 "INSERT INTO u SELECT g, 0 FROM generate_series(1, 10) g",
                 "DELETE FROM u WHERE id = 5",
                 AFTER_B])
    out = {"b": "b_rc=not run"}
    b = threading.Thread(target=_session_b, args=(dsn, out))
    b.start()
    a = _xact(dsn, ["SET lock_timeout = '20s'", "SET pgcolumnar.enable_unique_insert_lock = off",
                    "INSERT INTO u SELECT CASE WHEN g = 1 THEN 5 ELSE after_b_flushed(1001) END, 0 "
                    "FROM generate_series(1, 2) g"])
    b.join(timeout=60)
    return "|".join([a, out["b"] if not b.is_alive() else "b_rc=still running", _count(dsn, "u"),
                     _value(dsn, "SELECT count(*) FROM u WHERE id = 1001")])


@pytest.fixture(scope="module")
def fk(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _setup(dsn, ["CREATE EXTENSION IF NOT EXISTS pgcolumnar"])
        r = {"crashes before": _crashes(pgc_cluster),
             "clean": _xact(dsn, ["BEGIN", "SELECT 1", "COMMIT"]),
             "error": _xact(dsn, ["SELECT 1/0"])}
        _setup(dsn, ["CREATE TABLE p (id int PRIMARY KEY)",
                     "INSERT INTO p SELECT generate_series(1, 1000)"])

        # the cost
        _setup(dsn, ["CREATE TABLE cf (id int, pid int) USING pgcolumnar",
                     "SELECT pgcolumnar.set_options('cf', stripe_row_limit => 1000)",
                     "INSERT INTO cf SELECT g, 1 + g % 1000 FROM generate_series(1, 40000) g",
                     "ALTER TABLE cf ADD FOREIGN KEY (pid) REFERENCES p"])
        r["groups"] = _groups(dsn, "cf")
        (rg0, seq0, dv0), (rg1, seq1, dv1) = _measured(dsn)
        print(f"-- row_group_pkey scans {rg0} -> {rg1}, row_group seq scans {seq0} -> {seq1}, "
              f"delete_vector_pkey scans {dv0} -> {dv1}")
        r["measured rows"] = _count(dsn, "cf")
        r["index"] = ("yes" if _ints(rg0, rg1, seq0, seq1) and rg1 > rg0 and seq1 == seq0
                      else f"no ({rg0} -> {rg1}, seq {seq0} -> {seq1})")
        r["rg bound"] = ("bounded" if _ints(rg0, rg1) and rg1 - rg0 <= 2020
                         else f"unbounded ({rg0} -> {rg1})")
        r["dv bound"] = ("bounded" if _ints(dv0, dv1) and dv1 - dv0 <= 20
                         else f"unbounded ({dv0} -> {dv1})")

        # controls
        r["immediate orphan"] = "|".join([
            _xact(dsn, ["INSERT INTO cf SELECT 200000 + g, CASE WHEN g = 1500 THEN 5000 ELSE 1 END "
                        "FROM generate_series(1, 1500) g"]), _count(dsn, "cf")])
        r["parent same xact"] = "|".join([
            _xact(dsn, ["BEGIN", "INSERT INTO p VALUES (6000)",
                        "INSERT INTO cf SELECT 300000 + g, 6000 FROM generate_series(1, 1500) g", "COMMIT"]),
            _value(dsn, "SELECT count(*) FROM cf WHERE pid = 6000")])
        r["parent same statement"] = "|".join([
            _xact(dsn, ["WITH np AS (INSERT INTO p VALUES (7000) RETURNING id) "
                        "INSERT INTO cf SELECT 400000 + g, np.id FROM np, generate_series(1, 1500) g"]),
            _value(dsn, "SELECT count(*) FROM cf WHERE pid = 7000")])
        _child(dsn, "c")
        r["deferred orphan"] = "|".join([
            _xact(dsn, ["BEGIN", "INSERT INTO c SELECT g, 1, CASE WHEN g = 1500 THEN 5000 ELSE 1 END "
                                 "FROM generate_series(1, 1500) g", "COMMIT"]), _count(dsn, "c")])
        r["deferred parent later"] = "|".join([
            _xact(dsn, ["BEGIN", "INSERT INTO c SELECT g, 1, CASE WHEN g = 1500 THEN 8000 ELSE 1 END "
                                 "FROM generate_series(1, 1500) g", "INSERT INTO p VALUES (8000)", "COMMIT"]),
            _count(dsn, "c")])

        # invalidation: a group flushed after the memo was built
        _child(dsn, "c")
        r["flush"] = "|".join([
            _xact(dsn, ["BEGIN",
                        "INSERT INTO c SELECT g, 1, 1 FROM generate_series(1, 500) g",
                        "SET CONSTRAINTS c_fk_a IMMEDIATE",
                        "INSERT INTO c SELECT 1000 + g, 1, CASE WHEN g = 250 THEN 5000 ELSE 1 END "
                        "FROM generate_series(1, 500) g",
                        "COMMIT"]), _count(dsn, "c")])

        # invalidation: a delete mark flushed after the memo was built
        _child(dsn, "c")
        r["delete"] = "|".join([
            _xact(dsn, ["BEGIN",
                        "INSERT INTO c SELECT g, 1, CASE WHEN g = 250 THEN 5000 ELSE 1 END "
                        "FROM generate_series(1, 500) g",
                        "SET CONSTRAINTS c_fk_a IMMEDIATE",
                        "DELETE FROM c WHERE id = 250",
                        "COMMIT"]), _count(dsn, "c")])
        _child(dsn, "c")
        r["second group"] = "|".join([
            _xact(dsn, ["BEGIN",
                        "INSERT INTO c SELECT g, 1, CASE WHEN g = 1250 THEN 5000 ELSE 1 END "
                        "FROM generate_series(1, 1500) g",
                        "DELETE FROM c WHERE id = 1250",
                        "COMMIT"]), _count(dsn, "c"), _groups(dsn, "c")])

        # the memo is per storage
        _child(dsn, "c2")
        _child(dsn, "c3")
        try:
            with psycopg.connect(dsn, connect_timeout=10) as conn:
                conn.execute("INSERT INTO c2 VALUES (1, 1, 1)")
                conn.execute("INSERT INTO c3 VALUES (1, 1, 1)")
                same = conn.execute("SELECT (SELECT ctid FROM c2) = (SELECT ctid FROM c3)").fetchone()[0]
                conn.rollback()
            r["same numbering"] = f"same={'true' if same is True else same}"
        except psycopg.Error as exc:
            r["same numbering"] = _failed(exc)
        r["per storage"] = "|".join([
            _xact(dsn, ["BEGIN",
                        "INSERT INTO c3 SELECT g, 1, CASE WHEN g = 250 THEN 5000 ELSE 1 END "
                        "FROM generate_series(1, 500) g",
                        "DELETE FROM c3 WHERE id = 250",
                        "INSERT INTO c2 SELECT g, 1, 1 FROM generate_series(1, 500) g",
                        "SET CONSTRAINTS c2_fk_a IMMEDIATE",
                        "COMMIT"]), _count(dsn, "c2"), _count(dsn, "c3")])

        # the memo also answers the deferrable unique recheck
        _setup(dsn, ["CREATE TABLE u5 (k int, p int REFERENCES p, "
                     "CONSTRAINT u5_k UNIQUE (k) DEFERRABLE INITIALLY IMMEDIATE) USING pgcolumnar",
                     "SELECT pgcolumnar.set_options('u5', stripe_row_limit => 1000)"])
        try:
            with psycopg.connect(dsn, connect_timeout=10) as conn:
                conn.execute("INSERT INTO u5 SELECT g, 1 + g % 100 FROM generate_series(1, 3500) g")
                n = conn.execute("SELECT count(*) FROM pgcolumnar.row_group "
                                 "WHERE storage_id = pgcolumnar.get_storage_id('u5')").fetchone()[0]
                conn.rollback()
            r["recheck groups"] = f"groups={n}"
        except psycopg.Error as exc:
            r["recheck groups"] = _failed(exc)
        r["unique recheck"] = "|".join([
            _xact(dsn, ["INSERT INTO u5 SELECT CASE WHEN g = 3500 THEN 1 ELSE g END, 1 + g % 100 "
                        "FROM generate_series(1, 3500) g"]), _count(dsn, "u5")])

        # a self-referencing foreign key
        _setup(dsn, ["CREATE TABLE sr (id int PRIMARY KEY, parent int) USING pgcolumnar"])
        r["self reference"] = "|".join([
            _xact(dsn, ["ALTER TABLE sr ADD FOREIGN KEY (parent) REFERENCES sr (id)"]),
            _xact(dsn, ["INSERT INTO sr VALUES (1, NULL), (2, 1)"]),
            _xact(dsn, ["INSERT INTO sr VALUES (3, 99)"]).split("|")[0]])
        r["dirty"] = _dirty_probe(dsn)
        r["crashes after"] = _crashes(pgc_cluster)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the transaction reader -------------------------------------------------

def test_xact_reports_a_clean_transaction(fk, expect):
    expect.text(fk["clean"], "ok", "premise: xact reports a clean transaction")


def test_xact_reports_an_errors_sqlstate(fk, expect):
    expect.text(fk["error"], "22012|division by zero", "premise: xact reports an error's SQLSTATE and message")


# ---- the cost: no catalog read per checked row ------------------------------

def test_the_measured_child_has_40_groups(fk, expect):
    expect.text(fk["groups"], "40", "premise: the measured child holds 40 flushed row groups")


def test_the_measured_insert_committed(fk, expect):
    expect.text(fk["measured rows"], "42000", "premise: the measured INSERT committed its 2000 FK-checked rows")


def test_row_group_was_read_through_its_index(fk, expect):
    expect.text(fk["index"], "yes",
                "premise: row_group was read through its index in the measured window, never heap-scanned")


def test_fk_checks_add_no_row_group_read_per_row(fk, expect):
    expect.text(fk["rg bound"], "bounded",
                "2000 FK-checked rows add no row_group read per row (row_group_pkey scans <= rows + 20)")


def test_fk_checks_read_delete_vector_per_group(fk, expect):
    expect.text(fk["dv bound"], "bounded",
                "2000 FK-checked rows read delete_vector per row group, not per row (delete_vector_pkey scans <= 20)")


# ---- controls: the FK is enforced -------------------------------------------

def test_an_immediate_fk_refuses_an_orphan(fk, expect):
    expect.text(fk["immediate orphan"],
                '23503|insert or update on table "cf" violates foreign key constraint "cf_pid_fkey"|42000',
                "an immediate FK refuses an orphan in a multi-group INSERT with 23503, and nothing is added")


def test_an_immediate_fk_sees_a_parent_of_the_same_transaction(fk, expect):
    expect.text(fk["parent same xact"], "ok|1500",
                "an immediate FK sees a parent inserted earlier in the same transaction, across row group flushes")


def test_an_immediate_fk_sees_a_parent_of_the_same_statement(fk, expect):
    expect.text(fk["parent same statement"], "ok|1500",
                "an immediate FK sees a parent inserted in the same statement")


def test_a_deferred_fk_refuses_an_orphan(fk, expect):
    expect.text(fk["deferred orphan"], f"23503|{FK_B.format(t='c')}|0",
                "a deferred FK refuses an orphan at COMMIT with 23503, and nothing is added")


def test_a_deferred_fk_accepts_a_parent_inserted_later(fk, expect):
    expect.text(fk["deferred parent later"], "ok|1500",
                "a deferred FK accepts an orphan whose parent is inserted later in the same transaction")


# ---- invalidation -----------------------------------------------------------

def test_a_group_flushed_after_the_memo_is_seen(fk, expect):
    expect.text(fk["flush"], f"23503|{FK_B.format(t='c')}|0",
                "a deferred FK refuses an orphan flushed after the memo was built, with 23503 at COMMIT")


def test_a_delete_mark_flushed_after_the_memo_is_seen(fk, expect):
    expect.text(fk["delete"], "ok|499",
                "a deferred FK skips a row deleted after the memo was built, and COMMIT succeeds")


def test_the_marks_follow_the_group(fk, expect):
    expect.text(fk["second group"], "ok|1499|2",
                "a deferred FK skips a row deleted in the second of two row groups, and COMMIT succeeds")


# ---- the memo is per storage ------------------------------------------------

def test_two_children_number_their_rows_alike(fk, expect):
    expect.text(fk["same numbering"], "same=true", "premise: two children number their rows alike")


def test_each_child_has_its_own_memo(fk, expect):
    expect.text(fk["per storage"], "ok|500|499",
                "a deferred FK on one child is answered from that child's memo, not another's")


# ---- the memo also answers the deferrable unique recheck --------------------

def test_the_unique_recheck_insert_spans_four_groups(fk, expect):
    expect.text(fk["recheck groups"], "groups=4", "premise: the unique-recheck INSERT spans 4 row groups")


def test_the_unique_recheck_sees_the_last_group(fk, expect):
    expect.text(fk["unique recheck"], '23505|duplicate key value violates unique constraint "u5_k"|0',
                "a deferrable unique constraint refuses a duplicate in the last row group of an FK-checked "
                "INSERT with 23505, and nothing is added")


# ---- a self-referencing foreign key -----------------------------------------

def test_a_self_referencing_fk(fk, expect):
    expect.text(fk["self reference"], "ok|ok|23503",
                "a self-referencing foreign key on a pgcolumnar table can be created, accepts a parent and child in one INSERT, and refuses an orphan with 23503")


# ---- the memo is SnapshotSelf's alone ---------------------------------------

def test_the_unique_check_sees_another_sessions_group(fk, expect):
    expect.text(fk["dirty"], '23505|duplicate key value violates unique constraint "u_id"|b_rc=0|10|1',
                "the unique check still sees another session's group flushed after an earlier probe "
                "in the statement (23505)")


def test_no_backend_was_terminated(fk, expect):
    expect.text(fk["crashes after"], fk["crashes before"], "no backend was terminated by a signal")
