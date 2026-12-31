"""A row trigger whose body writes must not make its statement quadratic (#2369).
The pytest twin of `test/nested_write_fetch_cache.sh`, every check by the shell's
name.

An AFTER row trigger re-fetches its row by number when it fires, through the
decoded-group fetch cache. That cache was scoped to the command, and a nested
statement that writes advances the command id, so with a writing trigger body
every firing missed and decoded the row's whole group again: O(rows in the group)
per row. An AFTER INSERT trigger logging each row to a heap table took 1,075 ms
for 16,000 rows against 133 ms for 4,000 on release PG 18. UPDATE and DELETE
triggers over rows already on disk went the same way. The cache is now scoped to
the top-level statement, and a wipe of a storage's metadata retires it early.

MEASURED BY BLOCKS, NOT BY TIME. Each miss re-reads the group's column chunks
through the buffer manager, and pg_stat_get_xact_blocks_fetched counts those reads
for the table in the current transaction: deterministic for a plan, so a parallel
run reads the same number. The column is md5 text, which does not compress away,
so a re-decode costs blocks in proportion to the group. Before the fix, at 8,000
rows on PG 18, the writing body fetched 151,986 blocks against 8,022 for an empty
body, 18.9 times (8.2 for UPDATE, 7.0 for DELETE); after it, the same count. The
bound is 2 times.

THE BASELINE IS AN EMPTY BODY. A read such as PERFORM 1 is a nested statement too,
so a cache that every nested statement wrongly retired would make that baseline as
quadratic as the writing body and the ratio would stay 1. An empty body runs no
statement, and the AFTER trigger still fetches its row. A body that runs a nested
read is held to the same bound.

ON A PRIVATE DATABASE, built by a module fixture in the shell's order.
"""
import time

import psycopg
import pytest

DB = "pgc_nested_write_fetch_cache"
N = 8000

WRITES = "INSERT INTO nw_ev VALUES (NEW.id, NEW.s);"
WRITES_OLD = "INSERT INTO nw_ev VALUES (OLD.id, OLD.s);"
EMPTY = ""
NESTED_READ = "PERFORM 1;"
INS = f"INSERT INTO nw_t SELECT g, md5(g::text) FROM generate_series(1, {N}) g"

FN = """CREATE FUNCTION nw_g() RETURNS text LANGUAGE plpgsql AS $f$
DECLARE a text; b text; ga text; gb text; t1 tid;
BEGIN
    INSERT INTO nw_tt VALUES (1, 'old-1'), (2, 'old-2');
    SELECT group_number || ':' || first_row_number || ':' || file_offset || ':' || row_count INTO ga
        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('nw_tt');
    SELECT ctid INTO t1 FROM nw_tt WHERE id = 1;
    SELECT s INTO a FROM nw_tt WHERE ctid = t1;
    -- past half of the row numbers a TRUNCATE in place starts them again at 1 (#2714)
    PERFORM pgcolumnar.reserve_row_numbers_test('nw_tt', 624917741424);
    TRUNCATE nw_tt;
    INSERT INTO nw_tt VALUES (1, 'new-1'), (2, 'new-2');
    SELECT group_number || ':' || first_row_number || ':' || file_offset || ':' || row_count INTO gb
        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('nw_tt');
    SELECT s INTO b FROM nw_tt WHERE ctid = t1;
    RETURN (ga = gb) || ' ' || a || ' ' || b;
END $f$"""

GEOM = """CREATE OR REPLACE FUNCTION nw_geom(r regclass) RETURNS text LANGUAGE sql AS $$
    SELECT string_agg(group_number || ':' || first_row_number || ':' || file_offset || ':' || row_count,
        ',' ORDER BY group_number)
    FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id(r) $$"""

# Every other way a group number could come back inside one statement (#2369): each
# event happens between two fetches of ONE top-level statement, a function, which
# returns "premise|result". name -> (setup, committed first; the function's body).
ARMS = {
    "trunc": ("DROP TABLE IF EXISTS nw_hb; CREATE TABLE nw_hb (id int, s text) USING pgcolumnar", """
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid;
BEGIN
    INSERT INTO nw_hb VALUES (1, 'old-1'), (2, 'old-2');
    ga := nw_geom('nw_hb'); sa := pgcolumnar.get_storage_id('nw_hb');
    SELECT ctid INTO t1 FROM nw_hb WHERE id = 1;
    SELECT s INTO a FROM nw_hb WHERE ctid = t1;
    TRUNCATE nw_hb;
    INSERT INTO nw_hb VALUES (1, 'new-1'), (2, 'new-2');
    gb := nw_geom('nw_hb'); sb := pgcolumnar.get_storage_id('nw_hb');
    SELECT s INTO b FROM nw_hb WHERE ctid = t1;
    RETURN (sa <> sb) || ' ' || (ga = gb) || '|' || a || ' ' || coalesce(b, 'none');
END"""),
    "subxact": ("DROP TABLE IF EXISTS nw_hc; CREATE TABLE nw_hc (id int, s text) USING pgcolumnar", """
DECLARE a text; b text; c text; ga text; gb text; t1 tid; t2 tid;
BEGIN
    BEGIN
        INSERT INTO nw_hc VALUES (1, 'old-1'), (2, 'old-2');
        ga := nw_geom('nw_hc');
        SELECT ctid INTO t1 FROM nw_hc WHERE id = 1;
        SELECT s INTO a FROM nw_hc WHERE ctid = t1;
        RAISE EXCEPTION 'roll the block back';
    EXCEPTION WHEN raise_exception THEN NULL;
    END;
    INSERT INTO nw_hc VALUES (1, 'new-1'), (2, 'new-2');
    gb := nw_geom('nw_hc');
    SELECT ctid INTO t2 FROM nw_hc WHERE id = 1;
    SELECT s INTO b FROM nw_hc WHERE ctid = t2;
    SELECT s INTO c FROM nw_hc WHERE ctid = t1;
    RETURN (ga IS NOT NULL AND gb NOT LIKE '%,%' AND split_part(ga, ':', 1) <> split_part(gb, ':', 1))
        || '|' || a || ' ' || b || ' ' || coalesce(c, 'none');
END"""),
    "compact": ("DROP TABLE IF EXISTS nw_hd; CREATE TABLE nw_hd (id int, s text) USING pgcolumnar; "
                "INSERT INTO nw_hd SELECT g, 'v' || g FROM generate_series(1, 10) g; DELETE FROM nw_hd WHERE id <= 5", """
DECLARE a text; b text; c text; ga text; gb text; t1 tid; t2 tid; n bigint; allv text;
BEGIN
    ga := nw_geom('nw_hd');
    SELECT ctid INTO t1 FROM nw_hd WHERE id = 8;
    SELECT s INTO a FROM nw_hd WHERE ctid = t1;
    n := pgcolumnar.compact_rewrite('nw_hd', 0.2);
    gb := nw_geom('nw_hd');
    SELECT ctid INTO t2 FROM nw_hd WHERE id = 8;
    SELECT s INTO b FROM nw_hd WHERE ctid = t2;
    SELECT s INTO c FROM nw_hd WHERE ctid = t1;
    SELECT string_agg(x.s, ',' ORDER BY x.id) INTO allv
        FROM nw_hd h CROSS JOIN LATERAL (SELECT id, s FROM nw_hd WHERE ctid = h.ctid) x;
    RETURN (n > 0 AND ga <> gb) || '|' || a || ' ' || b || ' ' || coalesce(c, 'none') || ' ' || allv;
END"""),
    "alter": ("DROP TABLE IF EXISTS nw_he; CREATE TABLE nw_he (id int, s text) USING pgcolumnar", """
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid; t2 tid;
BEGIN
    INSERT INTO nw_he VALUES (1, 'old-1'), (2, 'old-2');
    ga := nw_geom('nw_he'); sa := pgcolumnar.get_storage_id('nw_he');
    SELECT ctid INTO t1 FROM nw_he WHERE id = 1;
    SELECT s INTO a FROM nw_he WHERE ctid = t1;
    ALTER TABLE nw_he ALTER COLUMN s TYPE varchar(20) USING upper(s);
    gb := nw_geom('nw_he'); sb := pgcolumnar.get_storage_id('nw_he');
    SELECT ctid INTO t2 FROM nw_he WHERE id = 1;
    SELECT s INTO b FROM nw_he WHERE ctid = t1;
    RETURN (sa <> sb) || ' ' || (ga = gb) || ' ' || (t1 = t2) || '|' || a || ' ' || coalesce(b, 'none');
END"""),
    # the premise by a function of its own that fetches nothing: without the natts
    # re-check the fetch below kills the backend, and the premise must survive it
    "addcol-shape": ("DROP TABLE IF EXISTS nw_hf; CREATE TABLE nw_hf (id int, s text) USING pgcolumnar", """
DECLARE sa bigint; sb bigint;
BEGIN
    INSERT INTO nw_hf VALUES (1, 'old-1'), (2, 'old-2');
    sa := pgcolumnar.get_storage_id('nw_hf');
    ALTER TABLE nw_hf ADD COLUMN c int DEFAULT 7;
    ALTER TABLE nw_hf ADD COLUMN d text DEFAULT 'dd';
    sb := pgcolumnar.get_storage_id('nw_hf');
    RETURN (sa = sb) || '|-';
END"""),
    "addcol": ("DROP TABLE IF EXISTS nw_hf; CREATE TABLE nw_hf (id int, s text) USING pgcolumnar", """
DECLARE a text; b text; t1 tid;
BEGIN
    INSERT INTO nw_hf VALUES (1, 'old-1'), (2, 'old-2');
    SELECT ctid INTO t1 FROM nw_hf WHERE id = 1;
    SELECT s INTO a FROM nw_hf WHERE ctid = t1;
    ALTER TABLE nw_hf ADD COLUMN c int DEFAULT 7;
    ALTER TABLE nw_hf ADD COLUMN d text DEFAULT 'dd';
    EXECUTE 'SELECT s || '':'' || c || '':'' || d FROM nw_hf WHERE ctid = $1' INTO b USING t1;
    RETURN '-|' || a || ' ' || coalesce(b, 'none');
END"""),
    "flush": ("DROP TABLE IF EXISTS nw_hg; CREATE TABLE nw_hg (id int, s text) USING pgcolumnar", """
DECLARE a text; b text; c text; d text; e text; g text; t2 tid; t5 tid; t2n tid;
BEGIN
    INSERT INTO nw_hg VALUES (1, 'v1'), (2, 'v2'), (3, 'v3');
    SELECT ctid INTO t2 FROM nw_hg WHERE id = 2;
    SELECT s INTO a FROM nw_hg WHERE ctid = t2;
    INSERT INTO nw_hg VALUES (4, 'v4'), (5, 'v5'), (6, 'v6');
    SELECT ctid INTO t5 FROM nw_hg WHERE id = 5;
    SELECT s INTO b FROM nw_hg WHERE ctid = t2;
    SELECT s INTO c FROM nw_hg WHERE ctid = t5;
    UPDATE nw_hg SET s = s || 'u' WHERE id = 2;
    SELECT ctid INTO t2n FROM nw_hg WHERE id = 2;
    SELECT s INTO d FROM nw_hg WHERE ctid = t2n;
    SELECT s INTO e FROM nw_hg WHERE ctid = t2;
    DELETE FROM nw_hg WHERE id = 5;
    SELECT s INTO g FROM nw_hg WHERE ctid = t5;
    RETURN (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('nw_hg'))
        || '|' || a || ' ' || b || ' ' || c || ' ' || d || ' ' || coalesce(e, 'none') || ' ' || coalesce(g, 'none');
END"""),
    "recreate": ("DROP TABLE IF EXISTS nw_hh; CREATE TABLE nw_hh (id int, s text) USING pgcolumnar", """
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid;
BEGIN
    INSERT INTO nw_hh VALUES (1, 'old-1'), (2, 'old-2');
    ga := nw_geom('nw_hh'); sa := pgcolumnar.get_storage_id('nw_hh');
    SELECT ctid INTO t1 FROM nw_hh WHERE id = 1;
    EXECUTE 'SELECT s FROM nw_hh WHERE ctid = $1' INTO a USING t1;
    DROP TABLE nw_hh;
    CREATE TABLE nw_hh (id int, s text) USING pgcolumnar;
    INSERT INTO nw_hh VALUES (1, 'new-1'), (2, 'new-2');
    gb := nw_geom('nw_hh'); sb := pgcolumnar.get_storage_id('nw_hh');
    EXECUTE 'SELECT s FROM nw_hh WHERE ctid = $1' INTO b USING t1;
    RETURN (sb > sa) || ' ' || (ga = gb) || '|' || a || ' ' || coalesce(b, 'none');
END"""),
    "sorted": ("DROP TABLE IF EXISTS nw_hv; CREATE TABLE nw_hv (id int, s text) USING pgcolumnar; "
               "INSERT INTO nw_hv VALUES (2, 'x-2'), (1, 'x-1')", """
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid; t2 tid;
BEGIN
    ga := nw_geom('nw_hv'); sa := pgcolumnar.get_storage_id('nw_hv');
    SELECT ctid INTO t1 FROM nw_hv WHERE id = 2;
    SELECT s INTO a FROM nw_hv WHERE ctid = t1;
    PERFORM pgcolumnar.vacuum_sorted('nw_hv', 'id');
    gb := nw_geom('nw_hv'); sb := pgcolumnar.get_storage_id('nw_hv');
    SELECT ctid INTO t2 FROM nw_hv WHERE id = 1;
    SELECT s INTO b FROM nw_hv WHERE ctid = t1;
    RETURN (sa <> sb) || ' ' || (ga = gb) || ' ' || (t1 = t2) || '|' || a || ' ' || coalesce(b, 'none');
END"""),
}


def within2(body, empty):
    """-> "within 2x", or both numbers."""
    if not isinstance(body, int) or not isinstance(empty, int) or empty == 0:
        return f"no reading: body=[{body}] empty=[{empty}]"
    if body <= 2 * empty:
        return "within 2x"
    return f"body {body} blocks, {body / empty:.1f}x the empty body {empty}"


class _Db:
    def __init__(self, dsn):
        self.dsn = dsn

    def run(self, *sqls):
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            for sql in sqls:
                conn.execute(sql)

    def value(self, sql):
        with psycopg.connect(self.dsn, autocommit=True) as conn:
            return conn.execute(sql).fetchone()[0]

    def fresh(self, event, body, preload=0):
        self.run("DROP TABLE IF EXISTS nw_t, nw_ev",
                 "CREATE TABLE nw_ev (e int, s text)",
                 "CREATE TABLE nw_t (id int, s text) USING pgcolumnar",
                 f"INSERT INTO nw_t SELECT g, md5(g::text) FROM generate_series(1, {preload}) g",
                 "CREATE OR REPLACE FUNCTION nw_f() RETURNS trigger LANGUAGE plpgsql AS "
                 f"$f$ BEGIN {body} RETURN NULL; END $f$",
                 f"CREATE TRIGGER nw_trg AFTER {event} ON nw_t FOR EACH ROW EXECUTE FUNCTION nw_f()")

    def blocks(self, stmt):
        """blocks of nw_t fetched by stmt, in its own transaction"""
        with psycopg.connect(self.dsn) as conn:
            conn.execute(stmt)
            n = conn.execute("SELECT pg_stat_get_xact_blocks_fetched('nw_t'::regclass)").fetchone()[0]
            conn.commit()
        return int(n)

    def logged(self):
        return self.value("SELECT count(*) || '/' || count(*) FILTER (WHERE s = md5(e::text)) FROM nw_ev")


def _wait_ready(dsn, seconds=60):
    """Wait for the server to accept connections again after a crash restart."""
    time.sleep(2)  # give the postmaster time to notice the dead backend first
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as conn:
                conn.execute("SELECT 1")
            return
        except psycopg.OperationalError:
            time.sleep(0.5)


def _log_size(cluster):
    return (cluster.datadir / "server.log").stat().st_size


@pytest.fixture(scope="module")
def nw(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    log_from = _log_size(pgc_cluster)
    try:
        d = _Db(pgc_cluster.dsn(dbname=DB))
        d.run("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}

        d.fresh("INSERT", EMPTY)
        ins_read = d.blocks(INS)
        d.fresh("INSERT", WRITES)
        ins_write = d.blocks(INS)
        r["ins logged"] = d.logged()
        r["ins groups"] = d.value("SELECT count(*) || '/' || sum(row_count) FROM pgcolumnar.row_group "
                                  "WHERE storage_id = pgcolumnar.get_storage_id('nw_t')")
        r["ins"] = within2(ins_write, ins_read)
        d.fresh("INSERT", NESTED_READ)
        r["ins nested"] = within2(d.blocks(INS), ins_read)

        copyfile = d.value("SHOW data_directory") + "/nw_copy.tsv"
        d.run(f"COPY (SELECT g, md5(g::text) FROM generate_series(1, {N}) g) TO '{copyfile}'")
        d.fresh("INSERT", EMPTY)
        copy_read = d.blocks(f"COPY nw_t FROM '{copyfile}'")
        d.fresh("INSERT", WRITES)
        copy_write = d.blocks(f"COPY nw_t FROM '{copyfile}'")
        r["copy logged"] = d.logged()
        r["copy"] = within2(copy_write, copy_read)

        d.fresh("UPDATE", EMPTY, N)
        upd_read = d.blocks("UPDATE nw_t SET id = id")
        d.fresh("UPDATE", WRITES, N)
        upd_write = d.blocks("UPDATE nw_t SET id = id")
        r["upd logged"] = d.logged()
        r["upd"] = within2(upd_write, upd_read)

        d.fresh("DELETE", EMPTY, N)
        del_read = d.blocks("DELETE FROM nw_t")
        d.fresh("DELETE", WRITES_OLD, N)
        del_write = d.blocks("DELETE FROM nw_t")
        r["del logged"] = d.logged()
        r["del"] = within2(del_write, del_read)

        # the by-number fetch path: Tid Scans, the sequential and custom scans off
        d.run("DROP FUNCTION IF EXISTS nw_g()", "DROP TABLE IF EXISTS nw_tt",
              "CREATE TABLE nw_tt (id int, s text) USING pgcolumnar", "INSERT INTO nw_tt VALUES (1, 'x')")
        with psycopg.connect(d.dsn) as conn:
            conn.execute("SET enable_seqscan = off")
            conn.execute("SET pgcolumnar.enable_custom_scan = off")
            plan = [row[0] for row in
                    conn.execute("EXPLAIN (COSTS OFF) SELECT s FROM nw_tt WHERE ctid = '(0,1)'").fetchall()]
            r["tid plan"] = next((node for line in plan
                                  for node in ("Tid Scan", "Seq Scan", "Custom Scan") if node in line),
                                 " | ".join(plan))
            conn.commit()
            conn.execute("DROP TABLE nw_tt")
            conn.execute("CREATE TABLE nw_tt (id int, s text) USING pgcolumnar")
            conn.execute(FN)
            same, rest = conn.execute("SELECT nw_g()").fetchone()[0].split(" ", 1)
            conn.rollback()
        r["same shape"] = same
        r["truncated"] = rest

        d.run(GEOM)
        for key, (setup, body) in ARMS.items():
            # A backend killed by one arm restarts the server: record the arm as
            # lost, wait for the server, and go on, so each later arm still reports
            # under its own name and the crash count below sees the kill.
            try:
                d.run("DROP FUNCTION IF EXISTS nw_arm()", setup)
                with psycopg.connect(d.dsn) as conn:
                    conn.execute("SET enable_seqscan = off")
                    conn.execute("SET pgcolumnar.enable_custom_scan = off")
                    conn.execute(f"CREATE FUNCTION nw_arm() RETURNS text LANGUAGE plpgsql AS $f$ {body} $f$")
                    got = conn.execute("SELECT nw_arm()").fetchone()[0]
                    conn.rollback()
            except psycopg.OperationalError as e:
                got = f"connection lost: {str(e).splitlines()[0]}|connection lost"
                _wait_ready(d.dsn)
            r[key + " premise"], _, r[key] = got.partition("|")

        with open(pgc_cluster.datadir / "server.log", "rb") as f:
            f.seek(log_from)
            r["crashes"] = f.read().decode(errors="replace").count("terminated by signal")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_premise_insert_logged(nw, expect):
    expect.text(nw["ins logged"], f"{N}/{N}",
                "premise: the writing AFTER INSERT trigger logged every row, each with its own values")


def test_premise_one_row_group(nw, expect):
    expect.text(nw["ins groups"], f"1/{N}", "premise: the inserted rows are one row group")


def test_after_insert_blocks(nw, expect):
    expect.text(nw["ins"], "within 2x",
                "an AFTER INSERT trigger that writes fetches no more than twice the blocks of an empty trigger body")


def test_after_insert_nested_read_blocks(nw, expect):
    expect.text(nw["ins nested"], "within 2x",
                "an AFTER INSERT trigger that runs a nested read fetches no more than twice the blocks of an empty trigger body")


def test_premise_copy_logged(nw, expect):
    expect.text(nw["copy logged"], f"{N}/{N}",
                "premise: the writing trigger logged every row COPY loaded, each with its own values")


def test_copy_blocks(nw, expect):
    expect.text(nw["copy"], "within 2x",
                "a COPY whose AFTER INSERT trigger writes fetches no more than twice the blocks of an empty trigger body")


def test_premise_update_logged(nw, expect):
    expect.text(nw["upd logged"], f"{N}/{N}",
                "premise: the writing AFTER UPDATE trigger logged every row, each with its own values")


def test_after_update_blocks(nw, expect):
    expect.text(nw["upd"], "within 2x",
                "an AFTER UPDATE trigger that writes fetches no more than twice the blocks of an empty trigger body")


def test_premise_delete_logged(nw, expect):
    expect.text(nw["del logged"], f"{N}/{N}",
                "premise: the writing AFTER DELETE trigger logged every row, each with its own values")


def test_after_delete_blocks(nw, expect):
    expect.text(nw["del"], "within 2x",
                "an AFTER DELETE trigger that writes fetches no more than twice the blocks of an empty trigger body")


def test_premise_tid_scan(nw, expect):
    expect.text(nw["tid plan"], "Tid Scan", "premise: a ctid equality on a columnar table plans a Tid Scan")


def test_premise_truncate_same_shape(nw, expect):
    expect.text(nw["same shape"], "true",
                "premise: after the TRUNCATE the new group has the old group's number, rows and offset")


def test_truncate_retires_cache(nw, expect):
    expect.text(nw["truncated"], "old-1 new-1",
                "a row fetched after a TRUNCATE in the same statement is the new row, not the old one")


def test_no_backend_crashed_across_the_arms(nw, expect):
    expect.num(nw["crashes"], 0, "no backend crashed")


def test_premise_transactional_truncate(nw, expect):
    expect.text(nw["trunc premise"], "true true",
                "premise: a transactional TRUNCATE gives a new storage id whose group has the old number, rows and offset")


def test_transactional_truncate(nw, expect):
    expect.text(nw["trunc"], "old-1 new-1",
                "a row fetched after a transactional TRUNCATE in the same statement is the new row")


def test_premise_subxact_group_number(nw, expect):
    expect.text(nw["subxact premise"], "true",
                "premise: the group a rolled-back block flushed keeps its number, and the next insert takes another")


def test_rolled_back_block(nw, expect):
    expect.text(nw["subxact"], "old-1 new-1 none",
                "after a rolled-back block in the same statement the new row is read and the rolled-back row is gone")


def test_premise_compact_rewrite(nw, expect):
    expect.text(nw["compact premise"], "true",
                "premise: compact_rewrite inside the statement rewrote the group it had fetched from")


def test_compact_rewrite_inside_the_statement(nw, expect):
    expect.text(nw["compact"], "v8 v8 none v6,v7,v8,v9,v10",
                "rows fetched after compact_rewrite in the same statement are the live rows")


def test_premise_alter_rewrite(nw, expect):
    expect.text(nw["alter premise"], "true true true",
                "premise: an ALTER TABLE rewrite gives a new storage id with the old group's number, rows, offset and item pointer")


def test_alter_rewrite(nw, expect):
    expect.text(nw["alter"], "old-1 OLD-1",
                "a row fetched after an ALTER TABLE rewrite in the same statement has the rewritten value")


def test_premise_add_column(nw, expect):
    expect.text(nw["addcol-shape premise"], "true", "premise: ADD COLUMN keeps the storage id")


def test_add_column(nw, expect):
    expect.text(nw["addcol"], "old-1 old-1:7:dd",
                "a row fetched after ADD COLUMN in the same statement carries the new columns' defaults")


def test_premise_flushes(nw, expect):
    expect.text(nw["flush premise"], "3",
                "premise: each insert and the UPDATE flushed a row group of its own inside the statement")


def test_flushes_update_delete(nw, expect):
    expect.text(nw["flush"], "v2 v2 v5 v2u none none",
                "rows fetched across mid-statement flushes, an UPDATE and a DELETE are the current rows")


def test_premise_recreate(nw, expect):
    expect.text(nw["recreate premise"], "true true",
                "premise: a re-created table gets a new storage id whose group has the old number, rows and offset")


def test_recreate(nw, expect):
    expect.text(nw["recreate"], "old-1 new-1",
                "a row fetched after DROP and CREATE in the same statement is the new table's row")


def test_premise_vacuum_sorted(nw, expect):
    expect.text(nw["sorted premise"], "true true true",
                "premise: vacuum_sorted gives a new storage id with the old geometry, and the rows trade item pointers")


def test_vacuum_sorted_inside_the_statement(nw, expect):
    expect.text(nw["sorted"], "x-2 x-1",
                "a row fetched after vacuum_sorted in the same statement is the row now at that item pointer")
