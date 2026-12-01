"""A whole-table rewrite refuses a table with pending trigger events (#2288). The pytest
twin of `test/rewrite_pending_triggers.sh`, every check by the shell's name (#1341).

pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert give every row a new row
number. A deferred AFTER trigger event queued earlier in the same transaction still held
the row's old item pointer, so at COMMIT the trigger could not fetch its row and the
transaction failed with XX000 "failed to fetch tuple1 for AFTER trigger". PostgreSQL's
CLUSTER and VACUUM FULL refuse such a table with 55006. The rewrites now refuse it the
same way. After SET CONSTRAINTS ALL IMMEDIATE the events have fired and each rewrite
succeeds. A deferred foreign key queues the same kind of event. An open cursor is not
refused: it reads the old storage under its own snapshot and returns every row.

ON A PRIVATE DATABASE, built by a module fixture in the shell's order, each statement
list on a connection of its own. A call reads "ok", "connfail" or the SQLSTATE.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_rewrite_pending_triggers"
IDS = ["vacuum", "vacuum_sorted", "cluster", "cluster_hilbert"]
VERBS = ["vacuum('rp')", "vacuum_sorted('rp', 'id')", "cluster('rp', 'id')", "cluster_hilbert('rp', 'id')"]
PENDING = "BEGIN; INSERT INTO rp SELECT g, 'n' FROM generate_series(1001, 1010) g; "


def _state(dsn, sql, **conn_kw):
    """-> "ok", "connfail", or the SQLSTATE, as the shell's sqlstate_of. The statements
    run as one simple query, as psql -c sends them."""
    try:
        conn = psycopg.connect(dsn, autocommit=True, connect_timeout=5, **conn_kw)
    except psycopg.OperationalError:
        return "connfail"
    with conn:
        try:
            conn.execute(sql.encode(), prepare=False)
        except psycopg.Error as exc:
            return exc.sqlstate
    return "ok"


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
            return None if row is None else row[0]
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                print(f"-- step failed: {str(exc).splitlines()[0]}")


def _build(dsn):
    _run(dsn, ["DROP TABLE IF EXISTS rp CASCADE", "DROP TABLE IF EXISTS rp_log",
               "CREATE TABLE rp_log (id int)",
               "CREATE TABLE rp (id int, v text) USING pgcolumnar",
               "INSERT INTO rp SELECT g, 'v' || g FROM generate_series(1, 1000) g",
               "CREATE OR REPLACE FUNCTION rp_f() RETURNS trigger LANGUAGE plpgsql AS "
               "$$ BEGIN INSERT INTO rp_log VALUES (NEW.id); RETURN NULL; END $$",
               "CREATE CONSTRAINT TRIGGER rp_t AFTER INSERT ON rp DEFERRABLE INITIALLY DEFERRED "
               "FOR EACH ROW EXECUTE FUNCTION rp_f()"])


def _moved(dsn, statements):
    """Run statements in one transaction and return the last single value ('t'/'f'), or the error."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            out = None
            for st in statements:
                cur = c.execute(st)
                if cur.description is not None:
                    row = cur.fetchone()
                    out = row[0] if row else None
            return "t" if out is True else ("f" if out is False else str(out))
    except psycopg.Error as exc:
        return f"SQLSTATE {exc.sqlstate}"


def _on_build(dsn):
    _run(dsn, ["DROP TABLE IF EXISTS on_ch",
               "CREATE TABLE on_ch (id int, k int, pid int REFERENCES on_pa DEFERRABLE INITIALLY DEFERRED) "
               "USING pgcolumnar",
               "SELECT pgcolumnar.set_options('on_ch', stripe_row_limit => 1000, chunk_group_row_limit => 500)",
               "INSERT INTO on_ch SELECT g, (g * 7919) % 5000, 1 + g % 100 FROM generate_series(1, 5000) g"])


ONLINE = ["recluster('on_ch', 'k')", "recluster_hilbert('on_ch', 'k')"]
ONLINE_IDS = ["recluster", "recluster_hilbert"]


def _online(dsn, r):
    """The online rewrites (OffgridwithJD, review of #2297): each must refuse a pending deferred check, since it
    moves rows and the check would skip the moved row's old version. A control whose events SET CONSTRAINTS ALL
    IMMEDIATE fired shows the operation moves the row."""
    _run(dsn, ["DROP TABLE IF EXISTS on_ch", "DROP TABLE IF EXISTS on_pa", "DROP TABLE IF EXISTS on_du",
               "CREATE TABLE on_pa (id int PRIMARY KEY)", "INSERT INTO on_pa SELECT generate_series(1, 100)"])
    for verb in ONLINE:
        _on_build(dsn)
        r[("moves", verb)] = _moved(dsn, [
            "BEGIN", "INSERT INTO on_ch VALUES (9001, 1, 7)", "SET CONSTRAINTS ALL IMMEDIATE",
            "CREATE TEMP TABLE b ON COMMIT DROP AS SELECT ctid AS t FROM on_ch WHERE id = 9001",
            f"SELECT pgcolumnar.{verb}",
            "SELECT (SELECT t FROM b) <> (SELECT ctid FROM on_ch WHERE id = 9001)", "COMMIT"])
        _on_build(dsn)
        st = _state(dsn, f"BEGIN; INSERT INTO on_ch VALUES (9002, 1, 999); SELECT pgcolumnar.{verb}; COMMIT;")
        r[("fk", verb)] = f"{st}|{_value(dsn, 'SELECT count(*) FROM on_ch WHERE pid = 999')}"
    _run(dsn, ["CREATE TABLE on_du (id int, k int, CONSTRAINT on_du_u UNIQUE (id) DEFERRABLE INITIALLY DEFERRED) "
               "USING pgcolumnar",
               "SELECT pgcolumnar.set_options('on_du', stripe_row_limit => 1000, chunk_group_row_limit => 500)",
               "INSERT INTO on_du SELECT g, (g * 7919) % 5000 FROM generate_series(1, 5000) g"])
    st = _state(dsn, "BEGIN; INSERT INTO on_du VALUES (5, 1); SELECT pgcolumnar.recluster('on_du', 'k'); COMMIT;")
    r["du"] = f"{st}|{_value(dsn, 'SELECT count(*) FROM on_du WHERE id = 5')}"
    _on_build(dsn)
    r["cr moves"] = _moved(dsn, [
        "BEGIN", "INSERT INTO on_ch SELECT 10000 + g, 1, 7 FROM generate_series(1, 500) g",
        "DELETE FROM on_ch WHERE id BETWEEN 10011 AND 10500", "SET CONSTRAINTS ALL IMMEDIATE",
        "CREATE TEMP TABLE b ON COMMIT DROP AS SELECT ctid AS t FROM on_ch WHERE id = 10001",
        "SELECT pgcolumnar.compact_rewrite('on_ch', 0.1, 0)",
        "SELECT (SELECT t FROM b) <> (SELECT ctid FROM on_ch WHERE id = 10001)", "COMMIT"])
    _on_build(dsn)
    st = _state(dsn, "BEGIN; INSERT INTO on_ch SELECT 10000 + g, 1, CASE WHEN g = 1 THEN 999 ELSE 7 END "
                     "FROM generate_series(1, 500) g; DELETE FROM on_ch WHERE id BETWEEN 10011 AND 10500; "
                     "SELECT pgcolumnar.compact_rewrite('on_ch', 0.1, 0); COMMIT;")
    r["cr fk"] = f"{st}|{_value(dsn, 'SELECT count(*) FROM on_ch WHERE pid = 999')}"


@pytest.fixture(scope="module")
def rp(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _state(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {"clean": _state(dsn, "SELECT 1"), "error": _state(dsn, "SELECT 1/0")}
        _build(dsn)
        r["fires"] = f"{_state(dsn, PENDING + 'COMMIT;')}|{_value(dsn, 'SELECT count(*) FROM rp_log')}"
        for verb in VERBS:
            _build(dsn)
            r[("refusal", verb)] = _state(dsn, PENDING + f"SELECT pgcolumnar.{verb}; COMMIT;")
            ok = _state(dsn, PENDING + f"SET CONSTRAINTS ALL IMMEDIATE; SELECT pgcolumnar.{verb}; COMMIT;")
            log = _value(dsn, "SELECT count(*) || '|' || count(*) FILTER (WHERE id > 1000) FROM rp_log")
            r[("immediate", verb)] = f"{ok}|{log}|{_value(dsn, 'SELECT count(*) FROM rp')}"
        _run(dsn, ["DROP TABLE IF EXISTS rp_child", "DROP TABLE IF EXISTS rp_parent",
                   "CREATE TABLE rp_parent (id int PRIMARY KEY)",
                   "INSERT INTO rp_parent SELECT generate_series(1, 100)",
                   "CREATE TABLE rp_child (id int, pid int REFERENCES rp_parent DEFERRABLE INITIALLY DEFERRED) "
                   "USING pgcolumnar",
                   "INSERT INTO rp_child SELECT g, g FROM generate_series(1, 100) g"])
        fk = _state(dsn, "BEGIN; INSERT INTO rp_child VALUES (101, 7); SELECT pgcolumnar.vacuum('rp_child'); COMMIT;")
        r["fk"] = f"{fk}|{_value(dsn, 'SELECT count(*) FROM rp_child')}"
        _build(dsn)
        with psycopg.connect(dsn) as conn:
            try:
                conn.execute("DECLARE c CURSOR FOR SELECT id FROM rp ORDER BY id")
                first = [row[0] for row in conn.execute("FETCH 2 FROM c").fetchall()]
                conn.execute("SELECT pgcolumnar.vacuum('rp')")
                moved = conn.execute("MOVE FORWARD ALL IN c").rowcount
                conn.commit()
                r["cursor"] = f"BEGIN DECLARE CURSOR {first[0]} {first[1]}  MOVE {moved} COMMIT"
            except psycopg.Error as exc:
                r["cursor"] = f"SQLSTATE {exc.sqlstate}"
        _online(dsn, r)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the error reader, and the fixture --------------------------------------

def test_the_rewrite_suites_reader_reports_a_clean_call(rp, expect):
    expect.text(rp["clean"], "ok", "premise: sqlstate_of reports a clean call")


def test_the_rewrite_suites_reader_reports_an_errors_sqlstate(rp, expect):
    expect.text(rp["error"], "22012", "premise: sqlstate_of reports an error's SQLSTATE")


def test_a_deferred_trigger_fires_at_commit(rp, expect):
    expect.text(rp["fires"], "ok|10", "premise: a deferred trigger fires for each inserted row at COMMIT")


# ---- each rewrite refuses pending events, and works once they fired ---------

@pytest.mark.parametrize("verb", VERBS, ids=IDS)
def test_the_rewrite_refuses_pending_trigger_events(rp, expect, verb):
    expect.text(rp[("refusal", verb)], "55006",
                f"pgcolumnar.{verb} refuses a table with a pending deferred trigger event, with 55006")


@pytest.mark.parametrize("verb", VERBS, ids=IDS)
def test_the_rewrite_succeeds_after_set_constraints_immediate(rp, expect, verb):
    expect.text(rp[("immediate", verb)], "ok|10|10|1010",
                f"pgcolumnar.{verb} succeeds after SET CONSTRAINTS ALL IMMEDIATE fires the pending events, "
                f"and the trigger saw every row")


# ---- a deferred foreign key, and an open cursor -----------------------------

def test_a_pending_foreign_key_check_is_refused(rp, expect):
    expect.text(rp["fk"], "55006|100",
                "pgcolumnar.vacuum refuses a table with a pending deferred foreign-key check, with 55006")


def test_an_open_cursor_does_not_block_vacuum(rp, expect):
    expect.text(rp["cursor"], "BEGIN DECLARE CURSOR 1 2  MOVE 998 COMMIT",
                "an open cursor does not block pgcolumnar.vacuum, and it reads the rest of its rows")


@pytest.mark.parametrize("verb", ONLINE, ids=ONLINE_IDS)
def test_an_online_rewrite_refuses_a_pending_foreign_key_check(rp, expect, verb):
    expect.text(rp[("moves", verb)], "t", f"premise: pgcolumnar.{verb} moves a row it is given: its ctid changes")
    expect.text(rp[("fk", verb)], "55006|0",
                f"pgcolumnar.{verb} refuses a table with a pending deferred foreign-key check, with 55006, "
                f"and stores no orphan")


def test_recluster_refuses_a_pending_unique_check(rp, expect):
    expect.text(rp["du"], "55006|1",
                "pgcolumnar.recluster refuses a table with a pending deferred unique check, with 55006, and stores "
                "no duplicate")


def test_compact_rewrite_refuses_a_pending_foreign_key_check(rp, expect):
    expect.text(rp["cr moves"], "t",
                "premise: pgcolumnar.compact_rewrite moves a row of a group it rewrites: its ctid changes")
    expect.text(rp["cr fk"], "55006|0",
                "pgcolumnar.compact_rewrite refuses a table with a pending deferred foreign-key check, with 55006, "
                "and stores no orphan")
