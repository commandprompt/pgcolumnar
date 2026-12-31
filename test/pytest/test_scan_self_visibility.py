"""A sequential scan does not see its own command's writes, or a later command's (#2267,
#2247 part B). The pytest twin of `test/scan_self_visibility.sh`, every check by the
shell's name (#1341).

A cursor's scan runs under the snapshot taken at DECLARE, and a query inside a writing
statement runs under that statement's snapshot. Neither may see rows or delete marks
that a command at or after its snapshot's command id wrote; heap never does. The
sequential paths -- the table AM scan, the custom scan and the vector aggregate --
read every flushed row and mark until #2267: a cursor declared before a DELETE
returned the deleted rows, and a STABLE function's query inside an UPDATE saw the
UPDATE's own delete marks. Every answer is compared with the same statements on a heap
copy. Shapes 2 and 3 (a writable CTE; a nested loop rescanning a table the same
statement flushes) answer as heap does on main too, and are regression arms.

ON A PRIVATE DATABASE, built by a module fixture in the shell's order.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_scan_self_visibility"
SET = ["SET pgcolumnar.stripe_row_limit = 1000", "SET statement_timeout = '120s'"]


def _answer(dsn, statements):
    """-> the first column of the last row any statement returned, as text, as the shell's
    answer() reads psql's last printed line; or query_error's sentinel if one failed."""
    out = ""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for st in SET + statements:
                cur = conn.execute(st)
                if cur.description is not None:
                    rows = cur.fetchall()
                    if rows:
                        out = "" if rows[-1][0] is None else str(rows[-1][0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
    return out


def _same(dsn, statements):
    """-> "same" when the columnar and heap tables answer alike, else both answers. A
    failed statement yields query_error's sentinel, unique per failure, so two failures
    never read as "same", and expect.text refuses the sentinel."""
    c = _answer(dsn, [s.replace("%t", "ssv_pgcolumnar") for s in statements])
    h = _answer(dsn, [s.replace("%t", "ssv_heap") for s in statements])
    return "same" if c == h else f"columnar={c} heap={h}"


def _run(dsn, statements):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for st in SET + statements:
            conn.execute(st)


def _fresh(dsn, n):
    for am in ("pgcolumnar", "heap"):
        _run(dsn, [f"DROP TABLE IF EXISTS ssv_{am} CASCADE",
                   f"CREATE TABLE ssv_{am} (id int, v int) USING {am}",
                   f"INSERT INTO ssv_{am} SELECT g, g FROM generate_series(1, {n}) g",
                   f"ANALYZE ssv_{am}"])


def _plan(dsn, settings, sql):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for st in settings:
            conn.execute(st)
        rows = conn.execute("EXPLAIN (COSTS OFF) " + sql.replace("%t", "ssv_pgcolumnar")).fetchall()
    return " ".join(r[0] for r in rows)


def _cs(cs):
    return [f"SET pgcolumnar.enable_custom_scan = {cs}", "SET max_parallel_workers_per_gather = 0"]


PAR = ["SET max_parallel_workers_per_gather = 2", "SET parallel_setup_cost = 0",
       "SET parallel_tuple_cost = 0", "SET min_parallel_table_scan_size = 0"]
SER = ["SET max_parallel_workers_per_gather = 0"]
NODE = {"on": "Custom Scan (PgColumnarScan)", "off": "Seq Scan on ssv_pgcolumnar"}


def _shape1(dsn, r, cs):
    CS = _cs(cs)
    _fresh(dsn, 3000)
    r[("premise1", cs)] = str(_plan(dsn, CS, "SELECT id, v FROM %t").count(NODE[cs]))
    agg = "DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t"
    r[("delete", cs)] = _same(dsn, ["BEGIN"] + CS + [agg, "DELETE FROM %t WHERE id <= 100",
                                                     "FETCH ALL FROM k", "ROLLBACK"])
    r[("insert", cs)] = _same(dsn, ["BEGIN"] + CS + [agg, "INSERT INTO %t SELECT g, g FROM generate_series(5001, 7500) g",
                                                     "FETCH ALL FROM k", "ROLLBACK"])
    r[("update", cs)] = _same(dsn, ["BEGIN"] + CS + [agg, "UPDATE %t SET v = v + 1000000 WHERE id % 3 = 0",
                                                     "FETCH ALL FROM k", "ROLLBACK"])
    r[("rows", cs)] = _same(dsn, ["BEGIN"] + CS + ["DECLARE k CURSOR FOR SELECT id, v FROM %t ORDER BY id",
                                                   "DELETE FROM %t WHERE id % 10 = 0",
                                                   "SELECT rows_of('k')", "ROLLBACK"])
    r[("between", cs)] = _same(dsn, ["BEGIN"] + CS + [
        "INSERT INTO %t SELECT g, g FROM generate_series(10001, 12500) g", agg,
        "INSERT INTO %t SELECT g, g FROM generate_series(20001, 22500) g", "FETCH ALL FROM k", "ROLLBACK"])
    r[("savepoint", cs)] = _same(dsn, ["BEGIN"] + CS + [agg, "SAVEPOINT s", "DELETE FROM %t WHERE id <= 100",
                                                        "ROLLBACK TO s", "FETCH ALL FROM k", "ROLLBACK"])


def _other_table(dsn, r):
    """Row numbers are per storage: a cursor on one table must not lose rows to a later
    write into another."""
    for cs in ("on", "off"):
        _fresh(dsn, 3000)
        _run(dsn, ["DROP TABLE IF EXISTS ssv_other", "CREATE TABLE ssv_other (id int, v int) USING pgcolumnar"])
        r[("other", cs)] = _same(dsn, ["BEGIN"] + _cs(cs) + [
            "DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t",
            "INSERT INTO ssv_other SELECT g, g FROM generate_series(1, 2500) g", "FETCH ALL FROM k", "ROLLBACK"])


def _mixed_group(dsn, r):
    """A VOLATILE function that writes the table flushes the outer statement's rows with
    its own into one group, which holds rows of a command the cursor sees and of one it
    does not; the mask's per-row hiding answers for it."""
    _run(dsn, ["CREATE OR REPLACE FUNCTION side_ins(t regclass, g int) RETURNS bigint VOLATILE LANGUAGE plpgsql "
               "AS $$ DECLARE n bigint; BEGIN EXECUTE format('INSERT INTO %s VALUES (%s, 0)', t, -g); "
               "EXECUTE format('SELECT count(*) FROM %s', t) INTO n; RETURN n; END $$"])
    for cs in ("on", "off"):
        _fresh(dsn, 3000)
        # 200 calls per statement already create 200 mixed groups before and after the
        # cursor while staying well clear of statement_timeout under CI load (#2581).
        r[("mixed", cs)] = _same(dsn, ["BEGIN"] + _cs(cs) + [
            "INSERT INTO %t SELECT 10000 + g, side_ins('%t', g) FROM generate_series(1, 200) g",
            "DECLARE k CURSOR FOR SELECT count(*) || ':' || sum(v) FROM %t",
            "INSERT INTO %t SELECT 20000 + g, side_ins('%t', g) FROM generate_series(1, 200) g",
            "FETCH ALL FROM k", "ROLLBACK"])


def _later_runs(dsn, r):
    """A cursor that the function itself opens sees the first rows of such a group and not
    the later ones. A count from the group's metadata must look at every command that wrote
    into it: looking at the first only answered 40 for heap's 24 (review of #2713)."""
    _run(dsn, ["CREATE OR REPLACE FUNCTION open_then_ins(t regclass, g int) RETURNS int VOLATILE LANGUAGE plpgsql "
               "AS $$ DECLARE k refcursor := 'kk'; BEGIN IF g = 5 THEN OPEN k FOR EXECUTE "
               "format('SELECT count(*) || '':'' || min(v) || '':'' || max(v) FROM %s', t); END IF; "
               "EXECUTE format('INSERT INTO %s VALUES (%s, %s)', t, -g, -g); RETURN g; END $$"])
    _fresh(dsn, 0)
    r["later runs"] = _same(dsn, ["BEGIN"] + _cs("on") + [
        "INSERT INTO %t SELECT g, open_then_ins('%t', g) FROM generate_series(1, 20) g",
        "FETCH ALL FROM kk", "ROLLBACK"])


def _shape1_projection(dsn, r):
    for am in ("pgcolumnar", "heap"):
        _run(dsn, [f"DROP TABLE IF EXISTS ssv_{am} CASCADE",
                   f"CREATE TABLE ssv_{am} (id int, v int, c int) USING {am}",
                   f"INSERT INTO ssv_{am} SELECT g, g, g % 500 FROM generate_series(1, 3000) g"])
    _run(dsn, ["SELECT pgcolumnar.add_projection('ssv_pgcolumnar', 'p', ARRAY['v', 'c'], ARRAY['c'])",
               "ANALYZE ssv_pgcolumnar", "ANALYZE ssv_heap"])
    PJ = ["SET pgcolumnar.enable_custom_scan = on", "SET max_parallel_workers_per_gather = 0"]
    r["proj plan"] = str(_plan(dsn, PJ, "SELECT count(*) FROM %t WHERE c BETWEEN 100 AND 200")
                         .count("Columnar Projection: p"))
    agg = "DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t WHERE c BETWEEN 100 AND 200"
    r["proj delete"] = _same(dsn, ["BEGIN"] + PJ + [agg, "DELETE FROM %t WHERE id <= 600", "FETCH ALL FROM k",
                                                    "ROLLBACK"])
    r["proj insert"] = _same(dsn, ["BEGIN"] + PJ + [
        agg, "INSERT INTO %t SELECT g, g, g % 500 FROM generate_series(5001, 7000) g", "FETCH ALL FROM k", "ROLLBACK"])


def _projection_long_write(dsn, r):
    """OffgridwithJD, review of #2309: a write of more than one stripe flushes groups
    mid-statement, which a projection scan the statement's function starts afterwards
    reads."""
    for am in ("pgcolumnar", "heap"):
        _run(dsn, [f"DROP TABLE IF EXISTS ssv_{am} CASCADE",
                   f"CREATE TABLE ssv_{am} (id int, v int, c int) USING {am}",
                   f"INSERT INTO ssv_{am} SELECT g, g, g % 500 FROM generate_series(1, 10000) g"])
    _run(dsn, ["SELECT pgcolumnar.add_projection('ssv_pgcolumnar', 'p', ARRAY['v', 'c'], ARRAY['c'])",
               "ANALYZE ssv_pgcolumnar", "ANALYZE ssv_heap",
               "CREATE OR REPLACE FUNCTION sum_rng(t regclass) RETURNS text STABLE LANGUAGE plpgsql AS $$ "
               "DECLARE n text; BEGIN EXECUTE format('SELECT count(*) || '':'' || sum(v) FROM %s "
               "WHERE c BETWEEN 100 AND 200', t) INTO n; RETURN n; END $$"])
    PJ = ["SET pgcolumnar.enable_custom_scan = on", "SET max_parallel_workers_per_gather = 0"]
    r["plw plan"] = str(_plan(dsn, PJ, "SELECT count(*) || ':' || sum(v) FROM %t WHERE c BETWEEN 100 AND 200")
                        .count("Columnar Projection: p"))
    # Sample sum_rng across the write rather than on every single row (#2581):
    # DELETE still removes 2500 rows (2.5 stripes) and probes every 50 rows;
    # INSERT still writes 1500 rows, probes at row 1, flushes a full 1000-row
    # stripe mid-statement, and probes every 50 rows afterwards.
    r["plw delete"] = _same(dsn, ["BEGIN"] + PJ + [
        "WITH d AS (DELETE FROM %t WHERE id <= 2500 "
        "RETURNING CASE WHEN id % 50 = 0 THEN sum_rng('%t') END AS n) "
        "SELECT count(DISTINCT n) || '|' || min(n) || '|' || max(n) FROM d WHERE n IS NOT NULL", "ROLLBACK"])
    r["plw insert"] = _same(dsn, ["BEGIN"] + PJ + [
        "WITH i AS (INSERT INTO %t SELECT g, g, g % 500 FROM generate_series(50001, 51500) g "
        "RETURNING CASE WHEN id = 50001 OR (id >= 51050 AND id % 50 = 0) THEN sum_rng('%t') END AS n) "
        "SELECT count(DISTINCT n) || '|' || min(n) || '|' || max(n) FROM i WHERE n IS NOT NULL",
        "ROLLBACK"])


def _shape4(dsn, r):
    _run(dsn, ["CREATE OR REPLACE FUNCTION cnt_seq(t regclass) RETURNS bigint STABLE LANGUAGE plpgsql AS $$ "
               "DECLARE n bigint; BEGIN EXECUTE format('SELECT count(*) FROM %s WHERE v %% 7 <> 3', t) INTO n; "
               "RETURN n; END $$"])
    for setting, S in (("serially", SER), ("in parallel", PAR)):
        for cs in ("on", "off"):
            CS = [f"SET pgcolumnar.enable_custom_scan = {cs}"] + S
            _fresh(dsn, 40000)
            r[("fn update", cs, setting)] = _same(dsn, ["BEGIN"] + CS + [
                "UPDATE %t SET v = cnt_seq('%t') WHERE id <= 5",
                "SELECT string_agg(v::text, ',' ORDER BY id) FROM %t WHERE id <= 5", "ROLLBACK"])
            r[("fn delete", cs, setting)] = _same(dsn, ["BEGIN"] + CS + [
                "WITH d AS (DELETE FROM %t WHERE id <= 5 RETURNING cnt_seq('%t') AS n) "
                "SELECT count(*) || '|' || min(n) || '|' || max(n) FROM d", "ROLLBACK"])
    _fresh(dsn, 40000)
    r["fn plan"] = str(_plan(dsn, ["SET pgcolumnar.enable_custom_scan = off"] + PAR,
                             "SELECT count(*) FROM %t WHERE v % 7 <> 3").count("Parallel Seq Scan"))


def _shapes23(dsn, r):
    _fresh(dsn, 30000)
    for cs in ("on", "off"):
        CS = _cs(cs)
        r[("cte delete", cs)] = _same(dsn, ["BEGIN"] + CS + [
            "WITH d AS (DELETE FROM %t WHERE id % 2 = 0 RETURNING 1) "
            "SELECT (SELECT count(*) FROM d) || '|' || count(*) || '|' || sum(v) FROM %t", "ROLLBACK"])
        r[("cte update", cs)] = _same(dsn, ["BEGIN"] + CS + [
            "WITH u AS (UPDATE %t SET v = v + 10000000 WHERE id % 2 = 1 RETURNING 1) "
            "SELECT (SELECT count(*) FROM u) || '|' || count(*) || '|' || max(v) FROM %t", "ROLLBACK"])
    _fresh(dsn, 1000)
    for cs in ("on", "off"):
        CS = _cs(cs)
        r[("cte scalar delete", cs)] = _same(dsn, ["BEGIN"] + CS + [
            "WITH d AS (DELETE FROM %t WHERE id % 4 = 0 RETURNING 1) "
            "SELECT (SELECT count(*) FROM d) || '|' || (SELECT count(*) FROM %t)", "ROLLBACK"])
        r[("cte scalar update", cs)] = _same(dsn, ["BEGIN"] + CS + [
            "WITH u AS (UPDATE %t SET v = v + 1000000 WHERE id % 4 = 0 RETURNING 1) "
            "SELECT (SELECT count(*) FROM u) || '|' || (SELECT count(*) || ':' || sum(v) FROM %t)", "ROLLBACK"])
    for am in ("pgcolumnar", "heap"):
        _run(dsn, [f"DROP TABLE IF EXISTS ssv_src_{am}", f"CREATE TABLE ssv_src_{am} (id int)",
                   f"INSERT INTO ssv_src_{am} SELECT generate_series(1, 3000)", f"ANALYZE ssv_src_{am}"])
    _fresh(dsn, 3000)
    NL = ["SET pgcolumnar.enable_custom_scan = off", "SET enable_hashjoin = off", "SET enable_mergejoin = off",
          "SET enable_material = off", "SET max_parallel_workers_per_gather = 0"]
    plan = _plan(dsn, NL, "UPDATE ssv_pgcolumnar SET v = ssv_pgcolumnar.v + 10000000 FROM ssv_src_pgcolumnar s "
                          "WHERE s.id = ssv_pgcolumnar.id")
    i_nl, i_src, i_tab = (plan.find("Nested Loop"), plan.find("Seq Scan on ssv_src_pgcolumnar"),
                          plan.find("Seq Scan on ssv_pgcolumnar"))
    r["nl plan"] = "1" if -1 < i_nl < i_src < i_tab else "0"
    r["nl"] = _same(dsn, ["BEGIN"] + NL + [
        "UPDATE %t SET v = %t.v + 10000000 FROM ssv_src_heap s WHERE s.id = %t.id",
        "SELECT count(*) FILTER (WHERE v > 20000000) || '|' || min(v) || '|' || max(v) || '|' || count(*) FROM %t",
        "ROLLBACK"])


def _write_cost(dsn, r):
    """A writing statement whose function scans the table: buffer fetches against 300
    plain scans (OffgridwithJD, review of #2309)."""
    _run(dsn, ["CREATE OR REPLACE FUNCTION ct_sum(t regclass) RETURNS text STABLE LANGUAGE plpgsql AS $$ "
               "DECLARE n text; BEGIN EXECUTE format('SELECT count(*) || '':'' || sum(v) FROM %s', t) INTO n; "
               "RETURN n; END $$"])
    for cs, bound in (("on", 8), ("off", 2)):
        _run(dsn, ["DROP TABLE IF EXISTS ct CASCADE", "CREATE TABLE ct (id int, v int) USING pgcolumnar",
                   "INSERT INTO ct SELECT g, g FROM generate_series(1, 40000) g", "ANALYZE ct"])
        with psycopg.connect(dsn) as c:
            for st in SET + [f"SET pgcolumnar.enable_custom_scan = {cs}", "SET max_parallel_workers_per_gather = 0"]:
                c.execute(st)
            b0 = c.execute("SELECT pg_stat_get_xact_blocks_fetched('ct'::regclass)").fetchone()[0]
            c.execute("SELECT count(*) || ':' || sum(v) FROM ct").fetchone()
            b1 = c.execute("SELECT pg_stat_get_xact_blocks_fetched('ct'::regclass)").fetchone()[0]
            c.execute("WITH u AS (UPDATE ct SET v = v + 1 WHERE id <= 300 RETURNING ct_sum('ct') AS x) "
                      "SELECT count(DISTINCT x) FROM u").fetchone()
            b2 = c.execute("SELECT pg_stat_get_xact_blocks_fetched('ct'::regclass)").fetchone()[0]
            c.rollback()
        one = b1 - b0
        r[("cost", cs)] = ("within" if (b2 - b1) <= bound * 300 * one
                           else f"{round((b2 - b1) / (300 * one), 2)}x")


def _liveness_cost(dsn, r):
    """The projection scan's base liveness, built per call inside a writing statement:
    delete_vector index scans against 300 plain projection queries."""
    _run(dsn, ["DROP TABLE IF EXISTS lc CASCADE", "CREATE TABLE lc (id int, v int, c int) USING pgcolumnar",
               "INSERT INTO lc SELECT g, g, g % 500 FROM generate_series(1, 10000) g",
               "SELECT pgcolumnar.add_projection('lc', 'p', ARRAY['v', 'c'], ARRAY['c'])", "ANALYZE lc"])
    q = "SELECT pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass)"
    with psycopg.connect(dsn) as c:
        for st in SET + ["SET pgcolumnar.enable_custom_scan = on", "SET max_parallel_workers_per_gather = 0"]:
            c.execute(st)
        s0 = c.execute(q).fetchone()[0]
        c.execute("SELECT sum_rng('lc')").fetchone()
        s1 = c.execute(q).fetchone()[0]
        c.execute("WITH i AS (INSERT INTO lc SELECT g, g, g % 500 FROM generate_series(50001, 50300) g "
                  "RETURNING sum_rng('lc') AS n) SELECT count(DISTINCT n) FROM i").fetchone()
        s2 = c.execute(q).fetchone()[0]
        c.rollback()
    one = s1 - s0
    r["lcost"] = "within" if (s2 - s1) <= 6 * 300 * one else f"{round((s2 - s1) / (300 * one), 2)}x"


def _rewrite_index(dsn, r):
    """ALTER COLUMN ... TYPE and SET ACCESS METHOD rebuild the indexes in the command
    that rewrote the table; the build must index the rows that command wrote
    (OffgridwithJD, review of #2309)."""
    RW = ["SET pgcolumnar.enable_custom_scan = off", "SET enable_seqscan = off", "SET enable_bitmapscan = off",
          "SET pgcolumnar.enable_index_fetch_penalty = off"]
    _run(dsn, ["DROP TABLE IF EXISTS rw CASCADE", "CREATE TABLE rw (id int, v int) USING pgcolumnar",
               "INSERT INTO rw SELECT g, g FROM generate_series(1, 20000) g", "CREATE INDEX rw_id ON rw (id)",
               "ALTER TABLE rw ALTER COLUMN v TYPE bigint"])
    r["rw alter"] = _answer(dsn, RW + ["SELECT count(*) FROM rw WHERE id > 0"])
    _run(dsn, ["DROP TABLE IF EXISTS rh CASCADE", "CREATE TABLE rh (id int, v int)",
               "INSERT INTO rh SELECT g, g FROM generate_series(1, 20000) g", "CREATE INDEX rh_id ON rh (id)",
               "ALTER TABLE rh SET ACCESS METHOD pgcolumnar"])
    r["rw am"] = _answer(dsn, RW + ["SELECT count(*) FROM rh WHERE id > 0"])
    _run(dsn, ["DROP TABLE IF EXISTS ru CASCADE", "CREATE TABLE ru (id int, v int) USING pgcolumnar",
               "INSERT INTO ru SELECT g, g FROM generate_series(1, 20000) g", "CREATE UNIQUE INDEX ru_id ON ru (id)",
               "ALTER TABLE ru ALTER COLUMN v TYPE bigint"])
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("INSERT INTO ru VALUES (5, 5)")
        r["rw unique"] = "ok"
    except psycopg.Error as exc:
        r["rw unique"] = exc.sqlstate
    _run(dsn, ["DROP TABLE IF EXISTS rd CASCADE", "CREATE TABLE rd (id int, v int) USING pgcolumnar",
               "INSERT INTO rd SELECT g, g % 100 FROM generate_series(1, 5000) g"])
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET pgcolumnar.stripe_row_limit = 1000")
            conn.execute("ALTER TABLE rd ALTER COLUMN v TYPE bigint, ADD CONSTRAINT rd_u UNIQUE (v)")
        r["rw constraint"] = "ok"
    except psycopg.Error as exc:
        r["rw constraint"] = exc.sqlstate


@pytest.fixture(scope="module")
def ssv(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, ["CREATE EXTENSION IF NOT EXISTS pgcolumnar",
                   "CREATE OR REPLACE FUNCTION rows_of(c refcursor) RETURNS text LANGUAGE plpgsql AS $$ "
                   "DECLARE r record; acc text := ''; BEGIN LOOP FETCH c INTO r; EXIT WHEN NOT FOUND; "
                   "acc := acc || r.id || ':' || r.v || ','; END LOOP; RETURN md5(acc) || '/' || length(acc); END $$"])
        r = {}
        for cs in ("on", "off"):
            _shape1(dsn, r, cs)
        _other_table(dsn, r)
        _mixed_group(dsn, r)
        _later_runs(dsn, r)
        _shape1_projection(dsn, r)
        _projection_long_write(dsn, r)
        _shape4(dsn, r)
        _shapes23(dsn, r)
        _write_cost(dsn, r)
        _liveness_cost(dsn, r)
        _rewrite_index(dsn, r)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


CS = ["on", "off"]


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_premise_plans_the_scan_node(ssv, expect, cs):
    expect.text(ssv[("premise1", cs)], "1", f"premise: with the custom scan {cs}, the cursor's row query plans {NODE[cs]}")


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_before_a_delete_reads_rows_as_at_declare(ssv, expect, cs):
    expect.text(ssv[("delete", cs)], "same",
                f"a cursor declared before a DELETE reads the rows as they were at DECLARE, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_before_an_insert_does_not_read_them(ssv, expect, cs):
    expect.text(ssv[("insert", cs)], "same",
                f"a cursor declared before an INSERT does not read the inserted rows, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_before_an_update_reads_old_versions(ssv, expect, cs):
    expect.text(ssv[("update", cs)], "same",
                f"a cursor declared before an UPDATE reads the old versions only, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_row_cursor_before_a_delete_returns_deleted_rows(ssv, expect, cs):
    expect.text(ssv[("rows", cs)], "same",
                f"a cursor of rows declared before a DELETE returns the deleted rows too, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_between_two_inserts(ssv, expect, cs):
    expect.text(ssv[("between", cs)], "same",
                f"a cursor declared between two INSERTs reads the first and not the second, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_before_a_rolled_back_delete_reads_every_row(ssv, expect, cs):
    expect.text(ssv[("savepoint", cs)], "same",
                "control: a cursor declared before a DELETE rolled back to a savepoint reads every row, "
                f"as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_does_not_lose_rows_to_another_table(ssv, expect, cs):
    expect.text(ssv[("other", cs)], "same",
                f"a cursor on one table does not lose rows to another table's later INSERT, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_cursor_reads_a_group_of_two_commands(ssv, expect, cs):
    expect.text(ssv[("mixed", cs)], "same",
                f"a cursor between two INSERTs whose function also writes the table reads as heap does (custom scan {cs})")


def test_scan_cursor_opened_inside_an_insert_counts_what_it_sees(ssv, expect):
    expect.text(ssv["later runs"], "same",
                "a cursor that a function opens while an INSERT writes, before the function's own INSERTs, counts the "
                "rows it sees only, as heap does")


def test_scan_projection_cursor_premise_plans_the_projection(ssv, expect):
    expect.text(ssv["proj plan"], "1", "premise: the cursor's range query plans the projection p")


def test_scan_projection_cursor_before_a_delete(ssv, expect):
    expect.text(ssv["proj delete"], "same",
                "a cursor through a projection scan declared before a DELETE reads the rows as they were at DECLARE, "
                "as heap does")


def test_scan_projection_cursor_before_an_insert(ssv, expect):
    expect.text(ssv["proj insert"], "same",
                "a cursor through a projection scan declared before an INSERT does not read the inserted rows, "
                "as heap does")


def test_scan_projection_long_write_premise_plans_the_projection(ssv, expect):
    expect.text(ssv["plw plan"], "1", "premise: the function's range query plans the projection p")


def test_scan_projection_function_inside_a_long_delete(ssv, expect):
    expect.text(ssv["plw delete"], "same",
                "a STABLE function's query through a projection scan inside a DELETE of 2500 rows does not see the "
                "DELETE, as heap does")


def test_scan_projection_function_inside_a_long_insert(ssv, expect):
    expect.text(ssv["plw insert"], "same",
                "a STABLE function's query through a projection scan inside an INSERT of 1500 rows does not see the "
                "INSERT, as heap does")


@pytest.mark.parametrize("setting", ["serially", "in parallel"])
@pytest.mark.parametrize("cs", CS)
def test_scan_stable_function_inside_an_update(ssv, expect, cs, setting):
    expect.text(ssv[("fn update", cs, setting)], "same",
                "a STABLE function's sequential query inside an UPDATE does not see the UPDATE, as heap does "
                f"(custom scan {cs}, {setting})")


@pytest.mark.parametrize("setting", ["serially", "in parallel"])
@pytest.mark.parametrize("cs", CS)
def test_scan_stable_function_inside_a_with_delete(ssv, expect, cs, setting):
    expect.text(ssv[("fn delete", cs, setting)], "same",
                "a STABLE function's sequential query inside a DELETE in a WITH clause does not see the DELETE, "
                f"as heap does (custom scan {cs}, {setting})")


def test_scan_stable_function_premise_parallel_seq_scan(ssv, expect):
    expect.text(ssv["fn plan"], "1",
                "premise: in parallel, the function's query plans a Parallel Seq Scan with the custom scan off")


@pytest.mark.parametrize("cs", CS)
def test_scan_writable_cte_delete_across_groups(ssv, expect, cs):
    expect.text(ssv[("cte delete", cs)], "same",
                f"a writable CTE's DELETE across groups is not seen by the outer query, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_writable_cte_update_across_groups(ssv, expect, cs):
    expect.text(ssv[("cte update", cs)], "same",
                f"a writable CTE's UPDATE across groups is not seen by the outer query, as heap does (custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_writable_cte_scalar_subquery_delete(ssv, expect, cs):
    expect.text(ssv[("cte scalar delete", cs)], "same",
                "a scalar subquery of a writable CTE's outer query does not see the CTE's DELETE, as heap does "
                f"(custom scan {cs})")


@pytest.mark.parametrize("cs", CS)
def test_scan_writable_cte_scalar_subquery_update(ssv, expect, cs):
    expect.text(ssv[("cte scalar update", cs)], "same",
                "a scalar subquery of a writable CTE's outer query does not see the CTE's UPDATE, as heap does "
                f"(custom scan {cs})")


def test_scan_nested_loop_premise_rescans_the_updated_table(ssv, expect):
    expect.text(ssv["nl plan"], "1",
                "premise: the UPDATE's nested loop rescans the sequential scan of the table it updates")


def test_scan_nested_loop_rescan_updates_each_row_once(ssv, expect):
    expect.text(ssv["nl"], "same",
                "a nested loop rescanning a table the same UPDATE flushes groups into updates each row once, as heap does")


@pytest.mark.parametrize("cs,bound", [("on", 8), ("off", 2)])
def test_scan_function_inside_an_update_reads_bounded_buffers(ssv, expect, cs, bound):
    expect.text(ssv[("cost", cs)], "within",
                f"an UPDATE of 300 rows whose function scans the table fetches at most {bound}x the buffers of 300 "
                f"plain scans (custom scan {cs})")


def test_scan_projection_function_reads_bounded_delete_marks(ssv, expect):
    expect.text(ssv["lcost"], "within",
                "an INSERT of 300 rows whose function reads a projection reads at most 6x the delete marks of 300 plain "
                "projection queries")


def test_scan_index_after_alter_column_type(ssv, expect):
    expect.text(ssv["rw alter"], "20000", "after ALTER COLUMN ... TYPE, an index scan finds every row")


def test_scan_index_after_set_access_method(ssv, expect):
    expect.text(ssv["rw am"], "20000", "after SET ACCESS METHOD pgcolumnar, an index scan finds every row")


def test_scan_unique_index_after_alter_column_type(ssv, expect):
    expect.text(ssv["rw unique"], "23505",
                "after ALTER COLUMN ... TYPE, a unique index still refuses a duplicate key (23505)")


def test_scan_unique_constraint_added_with_a_rewrite(ssv, expect):
    expect.text(ssv["rw constraint"], "23505",
                "a UNIQUE constraint added with ALTER COLUMN ... TYPE refuses the duplicate values the rewrite wrote (23505)")
