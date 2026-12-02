"""An open cursor over a vectorized aggregate holds its table in use (#2317). The pytest
twin of `test/cursor_table_in_use.sh`, every check by the shell's name (#1341).

PostgreSQL refuses TRUNCATE, ALTER TABLE ... ALTER COLUMN ... TYPE, CREATE INDEX and
CLUSTER on a table an open cursor of the same session still reads, with 55006
(CheckTableNotInUse), which counts relcache references. The vectorized aggregate nodes
have scanrelid 0, so core never opens their base relation, and their Begin callbacks
closed the one reference they took before returning. So an open cursor over such a node
did not count as a user of the table: TRUNCATE and ALTER TYPE ran under it, and the
cursor then read the emptied or rewritten table. The nodes now keep the relation open
until End, as a Seq Scan does.

Each arm is one cursor shape with the custom scan on or off, measured on a pgcolumnar
table and on a heap table with the same rows, and asserts both answers together. The
shapes are the ungrouped node's count(*) metadata fold, filtered scan fold, join fold and
approx_count_distinct sketch, the grouped node, and the plain custom scan, which core
opens and was never affected. A premise per arm shows the cursor's plan has the shape.

VACUUM FULL cannot run in a transaction block (25001), and a cursor without WITH HOLD
lives only inside one, so it has no arm. CLUSTER is not asserted after CLOSE: pgcolumnar
refuses it with 0A000 on its own (#2103). Under the open cursor 55006 comes first.

ON A PRIVATE DATABASE, built by a module fixture, each measurement on a connection of
its own. A call reads "ok", "connfail" or the SQLSTATE.
"""
import psycopg
import pytest

DB = "pgc_cursor_table_in_use"

BASE = ("SET max_parallel_workers_per_gather = 0; SET enable_nestloop = off; SET enable_mergejoin = off; "
        "SET pgcolumnar.enable_join_runtime_filter = off; SET pgcolumnar.enable_ungrouped_vector_agg = on;")

# shape label -> (query over %T, the plan line that names the shape with the custom scan on)
SHAPES = {
    "count(*) metadata fold": ("SELECT count(*) FROM %T", "Columnar Vectorized Aggregates: 1"),
    "filtered scan fold": ("SELECT count(*), sum(v) FROM %T WHERE v > 3", "Columnar Batch Fold: yes"),
    "grouped aggregate": ("SELECT g, count(*), sum(v) FROM %T GROUP BY g", "Columnar Vectorized Group Keys: 1"),
    "join fold": ("SELECT count(*), sum(%T.v) FROM %T JOIN cu_d ON %T.g = cu_d.k", "Columnar Join Fold: yes"),
    "approx_count_distinct sketch": ("SELECT pgcolumnar.approx_count_distinct(v) FROM %T",
                                     "Columnar Vectorized Aggregates: 1"),
    "plain custom scan": ("SELECT id, v FROM %T WHERE v = 5", "Custom Scan (PgColumnarScan) on cu_c"),
}

ARMS = ["count(*) metadata fold, custom scan on", "filtered scan fold, custom scan on",
        "grouped aggregate, custom scan on", "join fold, custom scan on",
        "approx_count_distinct sketch, custom scan on", "plain custom scan, custom scan on",
        "count(*) metadata fold, custom scan off", "filtered scan fold, custom scan off",
        "grouped aggregate, custom scan off", "join fold, custom scan off",
        "approx_count_distinct sketch, custom scan off", "plain custom scan, custom scan off"]

DDLS = [("TRUNCATE", "TRUNCATE %T"), ("ALTER COLUMN TYPE", "ALTER TABLE %T ALTER COLUMN v TYPE bigint"),
        ("CREATE INDEX", "CREATE INDEX ON %T (v)"), ("CLUSTER", "CLUSTER %T USING %T_id")]


def _connect(dsn, **kw):
    return psycopg.connect(dsn, connect_timeout=5, **kw)


def _state(dsn, settings, sql):
    """-> "ok", "connfail", or the SQLSTATE of the first error, as the shell's sqlstate_of.
    The statements run as one simple query, as psql -c sends them."""
    try:
        conn = _connect(dsn, autocommit=True)
    except psycopg.OperationalError:
        return "connfail"
    with conn:
        try:
            conn.execute(settings.encode(), prepare=False)
            conn.execute(sql.encode(), prepare=False)
        except psycopg.Error as exc:
            return exc.sqlstate
    return "ok"


def _plan(dsn, settings, query):
    with _connect(dsn, autocommit=True) as conn:
        conn.execute(settings.encode(), prepare=False)
        return "\n".join(r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF) DECLARE k CURSOR FOR {query}"))


def _catch(ddl):
    """DDL, run so that a 55006 refusal is caught and the transaction goes on."""
    return f"DO $$ BEGIN {ddl}; EXCEPTION WHEN object_in_use THEN NULL; END $$"


def _fetched(dsn, settings, query, table):
    """The cursor's rows after TRUNCATE and ALTER TYPE were tried under it, each row as psql -At
    prints it, sorted and joined by spaces; or the SQLSTATE of a step that failed."""
    with _connect(dsn) as conn:
        try:
            conn.execute(settings.encode(), prepare=False)
            conn.execute(f"DECLARE k CURSOR FOR {query}")
            conn.execute(_catch(f"TRUNCATE {table}"))
            conn.execute(_catch(f"ALTER TABLE {table} ALTER COLUMN v TYPE bigint"))
            rows = conn.execute("FETCH ALL FROM k").fetchall()
        except psycopg.Error as exc:
            return f"ERROR:{exc.sqlstate}"
        finally:
            conn.rollback()
    return " ".join(sorted("|".join("" if c is None else str(c) for c in row) for row in rows))


def _arm(dsn, arm):
    label, cs = arm.rsplit(", custom scan ", 1)
    tmpl, marker = SHAPES[label]
    s = f"{BASE} SET pgcolumnar.enable_custom_scan = {cs};"
    qc, qh = tmpl.replace("%T", "cu_c"), tmpl.replace("%T", "cu_h")
    r = {}
    plan = _plan(dsn, s, qc)
    r["shape"] = (marker in plan) if cs == "on" else ("PgColumnarScan" not in plan)
    for what, ddl in DDLS:
        c = _state(dsn, s, f"BEGIN; DECLARE k CURSOR FOR {qc}; {ddl.replace('%T', 'cu_c')}; ROLLBACK;")
        h = _state(dsn, s, f"BEGIN; DECLARE k CURSOR FOR {qh}; {ddl.replace('%T', 'cu_h')}; ROLLBACK;")
        r[what] = f"{c}|{h}"
    after = [_state(dsn, s, f"BEGIN; DECLARE k CURSOR FOR {q}; FETCH ALL FROM k; TRUNCATE {t}; ROLLBACK;")
             for q, t in ((qc, "cu_c"), (qh, "cu_h"))]
    r["after fetch"] = "|".join(after)
    r["fetched"] = _fetched(dsn, s, qc, "cu_c")
    r["heap fetched"] = _fetched(dsn, s, qh, "cu_h") or "heap answered nothing"
    closed = [_state(dsn, s, f"BEGIN; DECLARE k CURSOR FOR {q}; FETCH ALL FROM k; CLOSE k; TRUNCATE {t}; "
                             f"ALTER TABLE {t} ALTER COLUMN v TYPE bigint; CREATE INDEX ON {t} (v); ROLLBACK;")
              for q, t in ((qc, "cu_c"), (qh, "cu_h"))]
    r["closed"] = "|".join(closed)
    return r


# ---- the End close (jdatcmd, review of #2321) ----------------------------------
# Begin takes a relcache reference that End must give back. An End that never closes it
# leaves every answer right and leaks the reference, which the server reports with a
# WARNING to the client: "relcache reference leak: relation ... not closed" at COMMIT on
# PG 15 and 16, "resource was not closed: relation ..." when the portal is dropped on
# PG 17 and later.

NODES = ["ungrouped aggregate", "grouped aggregate"]
LEAK_QUERIES = {"ungrouped aggregate": ("SELECT count(*) FROM cu_c", 1),
                "grouped aggregate": ("SELECT g, count(*) FROM cu_c GROUP BY g", 10)}


def _leak(dsn, query, fetch, close):
    """-> "<relcache leak warnings the client received>|<rows fetched>", for a cursor
    fetched and then closed before COMMIT, or left open at COMMIT."""
    notices = []
    with _connect(dsn) as conn:
        conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
        try:
            conn.execute(f"{BASE} SET pgcolumnar.enable_custom_scan = on;".encode(), prepare=False)
            conn.execute(f"DECLARE k CURSOR FOR {query}")
            rows = conn.execute(fetch).fetchall()
            if close:
                conn.execute("CLOSE k")
            conn.commit()
        except psycopg.Error as exc:
            return f"ERROR:{exc.sqlstate}"
    leaks = sum(1 for m in notices if "relcache reference leak" in m or "resource was not closed" in m)
    return f"{leaks}|{len(rows)}"


@pytest.fixture(scope="module")
def cu(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for t, am in (("cu_c", "pgcolumnar"), ("cu_h", "heap")):
                conn.execute(f"CREATE TABLE {t} (id int, v int, g int) USING {am}")
                conn.execute(f"INSERT INTO {t} SELECT i, i % 97, i % 10 FROM generate_series(1, 5000) i")
                conn.execute(f"CREATE INDEX {t}_id ON {t} (id)")
                conn.execute(f"ANALYZE {t}")
            conn.execute("CREATE TABLE cu_d (k int PRIMARY KEY)")
            conn.execute("INSERT INTO cu_d SELECT generate_series(0, 9)")
            conn.execute("ANALYZE cu_d")
        r = {"clean": _state(dsn, "SELECT 1", "SELECT 1"), "error": _state(dsn, "SELECT 1", "SELECT 1/0")}
        for arm in ARMS:
            r[arm] = _arm(dsn, arm)
        for node in NODES:
            query, nrows = LEAK_QUERIES[node]
            r[("closed leak", node)] = _leak(dsn, query, "FETCH ALL FROM k", True)
            r[("open leak", node)] = _leak(dsn, query, "FETCH 1 FROM k", False)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the error reader --------------------------------------------------------

def test_the_cursor_suites_reader_reports_a_clean_call(cu, expect):
    expect.text(cu["clean"], "ok", "premise: sqlstate_of reports a clean call")


def test_the_cursor_suites_reader_reports_an_errors_sqlstate(cu, expect):
    expect.text(cu["error"], "22012", "premise: sqlstate_of reports an error's SQLSTATE")


# ---- each cursor shape, with the custom scan on and off ------------------------

@pytest.mark.parametrize("arm", ARMS)
def test_the_cursor_has_the_shape_under_test(cu, expect, arm):
    expect.num(1 if cu[arm]["shape"] else 0, 1, f"premise: {arm}: the cursor's plan has the shape under test")


@pytest.mark.parametrize("arm", ARMS)
def test_truncate_under_an_open_cursor_is_refused(cu, expect, arm):
    expect.text(cu[arm]["TRUNCATE"], "55006|55006",
                f"{arm}: TRUNCATE under an open cursor is refused with 55006, as on heap")


@pytest.mark.parametrize("arm", ARMS)
def test_alter_column_type_under_an_open_cursor_is_refused(cu, expect, arm):
    expect.text(cu[arm]["ALTER COLUMN TYPE"], "55006|55006",
                f"{arm}: ALTER COLUMN TYPE under an open cursor is refused with 55006, as on heap")


@pytest.mark.parametrize("arm", ARMS)
def test_create_index_under_an_open_cursor_is_refused(cu, expect, arm):
    expect.text(cu[arm]["CREATE INDEX"], "55006|55006",
                f"{arm}: CREATE INDEX under an open cursor is refused with 55006, as on heap")


@pytest.mark.parametrize("arm", ARMS)
def test_cluster_under_an_open_cursor_is_refused(cu, expect, arm):
    expect.text(cu[arm]["CLUSTER"], "55006|55006",
                f"{arm}: CLUSTER under an open cursor is refused with 55006, as on heap")


@pytest.mark.parametrize("arm", ARMS)
def test_truncate_after_the_cursor_fetched_every_row_is_refused(cu, expect, arm):
    expect.text(cu[arm]["after fetch"], "55006|55006",
                f"{arm}: TRUNCATE after the cursor fetched every row is still refused with 55006, as on heap")


@pytest.mark.parametrize("arm", ARMS)
def test_the_cursor_reads_heaps_answer(cu, expect, arm):
    expect.text(cu[arm]["fetched"], cu[arm]["heap fetched"],
                f"{arm}: the cursor reads heap's answer after TRUNCATE and ALTER TYPE are refused")


@pytest.mark.parametrize("arm", ARMS)
def test_ddl_after_close_succeeds(cu, expect, arm):
    expect.text(cu[arm]["closed"], "ok|ok",
                f"{arm}: after CLOSE, TRUNCATE, ALTER COLUMN TYPE and CREATE INDEX succeed, as on heap")


@pytest.mark.parametrize("node", NODES)
def test_a_closed_cursor_leaks_no_relcache_reference(cu, expect, node):
    expect.text(cu[("closed leak", node)], f"0|{LEAK_QUERIES[node][1]}",
                f"{node}: a cursor fetched, closed and committed leaves no relcache reference leak warning")


@pytest.mark.parametrize("node", NODES)
def test_a_cursor_open_at_commit_leaks_no_relcache_reference(cu, expect, node):
    expect.text(cu[("open leak", node)], "0|1",
                f"{node}: a cursor still open at COMMIT leaves no relcache reference leak warning")
