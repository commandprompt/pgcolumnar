"""Each backend caches a table's storage id (#2518).

PgColumnarStorageId read the metapage through the buffer manager on every
call, and a DELETE called it several times a row. The cache lives in
rd_amcache, which a relcache invalidation frees, keyed on the table's file as
well. One connection stays open with a warm cache while the table gets a new
storage: a rewrite on that connection, a rewrite on another, and a TRUNCATE
rolled back to a savepoint. Its next statement must reach the storage as it is
now. Each arm has a heap control. The last arm shows the cache itself.

Independent of test/storage_id_cache.sh: same public seam (rows deleted or
read after the storage changes, and the transaction's buffer reads), own
tables, own row ids.
"""

import psycopg
import pytest

DB = "pgc_sic"


def _one(conn, sql):
    row = conn.execute(sql).fetchone()
    return row[0] if row else None


def _fresh(conn, table, am):
    conn.execute(f"DROP TABLE IF EXISTS {table}")
    conn.execute(f"CREATE TABLE {table} (id int, v int) USING {am}")
    conn.execute(f"INSERT INTO {table} SELECT g, g FROM generate_series(1, 120) g")


def _rows(conn, table):
    return _one(
        conn,
        f"SELECT count(*) || '|' || coalesce((SELECT string_agg(g::text, ',' ORDER BY g) "
        f"FROM generate_series(1, 12) g WHERE NOT EXISTS "
        f"(SELECT 1 FROM {table} WHERE id = g)), '') FROM {table}",
    )


def _same(a, am):
    t = f"sicp_same_{am[0]}"
    _fresh(a, t, am)
    a.execute(f"DELETE FROM {t} WHERE id = 7")
    a.execute(f"VACUUM FULL {t}")
    a.execute(f"DELETE FROM {t} WHERE id = 8")
    return _rows(a, t)


def _other(a, b, am):
    t = f"sicp_other_{am[0]}"
    _fresh(a, t, am)
    a.execute(f"DELETE FROM {t} WHERE id = 9")
    b.execute(f"VACUUM FULL {t}")
    a.execute(f"DELETE FROM {t} WHERE id = 10")
    return _rows(b, t)


def _savepoint(a, am):
    t = f"sicp_sp_{am[0]}"
    _fresh(a, t, am)
    with a.transaction():
        a.execute(f"DELETE FROM {t} WHERE id = 11")
        try:
            with a.transaction():
                a.execute(f"TRUNCATE {t}")
                raise RuntimeError("roll back to the savepoint")
        except RuntimeError:
            pass
        a.execute(f"DELETE FROM {t} WHERE id = 12")
    return _rows(a, t)


def _savepoint_first(a, b, am):
    # b makes the table, so a's first use of it is inside the savepoint, after
    # the TRUNCATE: its INSERT reads the new storage's id (#2521 review)
    t = f"sicp_sf_{am[0]}"
    _fresh(b, t, am)
    with a.transaction():
        try:
            with a.transaction():
                a.execute(f"TRUNCATE {t}")
                a.execute(f"INSERT INTO {t} VALUES (1000, 1000)")
                raise RuntimeError("roll back to the savepoint")
        except RuntimeError:
            pass
        a.execute(f"DELETE FROM {t} WHERE id IN (11, 12)")
    return _rows(b, t)


def _reread(a, b, am):
    t = f"sicp_read_{am[0]}"
    _fresh(a, t, am)
    before = _one(a, f"SELECT count(*) FROM {t}")
    b.execute(f"TRUNCATE {t}")
    b.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 5) g")
    return f"{before}|{_one(a, f'SELECT count(*) FROM {t}')}"


def _own_delete(a, am):
    """A DELETE calls a function per row. The call for row 5 looks up row 6, row 5 is then
    deleted, and the call for row 6 looks up row 5. -> what each call saw, -1 for no row."""
    t = f"sicp_own_{am}"
    a.execute(f"CREATE TABLE {t} (id int, v int) USING {am}")
    a.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 20000) g")
    a.execute(f"CREATE INDEX ON {t} (id)")
    a.execute(f"ANALYZE {t}")
    a.execute(f"CREATE TABLE {t}_seen (k int, v int)")
    a.execute(f"""CREATE FUNCTION {t}_look(k int) RETURNS bool LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO {t}_seen SELECT k, coalesce((SELECT v FROM {t} WHERE id = k), -1);
        RETURN true; END $$""")
    with a.transaction():
        for off in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            a.execute(f"SET LOCAL {off} = off")
        a.execute(f"DELETE FROM {t} WHERE id IN (5, 6) AND {t}_look(11 - id)")
        return _one(a, f"SELECT string_agg(k || '=' || v, ' ' ORDER BY k) FROM {t}_seen")


@pytest.fixture(scope="module")
def sic(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as a, psycopg.connect(dsn, autocommit=True) as b:
            a.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for am in ("heap", "pgcolumnar"):
                r[f"same {am}"] = _same(a, am)
                r[f"other {am}"] = _other(a, b, am)
                r[f"savepoint {am}"] = _savepoint(a, am)
                r[f"savepoint_first {am}"] = _savepoint_first(a, b, am)
                r[f"reread {am}"] = _reread(a, b, am)
            # the premise reads each id on a fresh connection, so no cache is asked
            b.execute("CREATE TABLE sicp_probe (id int) USING pgcolumnar")
            b.execute("INSERT INTO sicp_probe VALUES (1)")
            with psycopg.connect(dsn, autocommit=True) as c:
                before = _one(c, "SELECT pgcolumnar.get_storage_id('sicp_probe')")
            b.execute("VACUUM FULL sicp_probe")
            with psycopg.connect(dsn, autocommit=True) as c:
                after = _one(c, "SELECT pgcolumnar.get_storage_id('sicp_probe')")
            r["new sid"] = "new" if before is not None and before != after else f"same: {before}"

            a.execute("CREATE TABLE sicp_reads (id int, v int) USING pgcolumnar")
            a.execute("INSERT INTO sicp_reads SELECT g, g FROM generate_series(1, 2000) g")
            with a.transaction():
                a.execute("DELETE FROM sicp_reads WHERE id <= 1000")
                r["reads"] = _one(a, "SELECT pg_stat_get_xact_blocks_fetched('sicp_reads'::regclass)")
            r["left"] = _one(a, "SELECT count(*) FROM sicp_reads")
            a.execute("CREATE TABLE sicp_pk (id int PRIMARY KEY, v int) USING pgcolumnar")
            a.execute("INSERT INTO sicp_pk SELECT g, 0 FROM generate_series(1, 2000) g")
            with a.transaction():
                # these counters also hold this session's scans not yet reported, so
                # only the difference across the UPDATE is its own
                scans = ("SELECT pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass)"
                         " + pg_stat_get_xact_numscans('pgcolumnar.row_group_pkey'::regclass)")
                before = _one(a, scans)
                a.execute("UPDATE sicp_pk SET v = 1 WHERE id <= 1000")
                r["scans"] = _one(a, scans) - before
            r["updated"] = _one(a, "SELECT count(*) FROM sicp_pk WHERE v = 1")
            a.execute("CREATE TABLE sicp_groups (id int PRIMARY KEY, v int) USING pgcolumnar")
            a.execute("SELECT pgcolumnar.set_options('sicp_groups', stripe_row_limit => 1000)")
            a.execute("INSERT INTO sicp_groups SELECT g, 0 FROM generate_series(1, 100000) g")
            r["groups"] = _one(a, "SELECT count(*) FROM pgcolumnar.row_group "
                                  "WHERE storage_id = pgcolumnar.get_storage_id('sicp_groups')")
            with a.transaction():
                a.execute("SET LOCAL enable_seqscan = off")
                a.execute("SET LOCAL pgcolumnar.enable_custom_scan = off")
                marks = "SELECT pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass)"
                before = _one(a, marks)
                a.execute("UPDATE sicp_groups SET v = 1 WHERE id = 500")
                r["one_scans"] = _one(a, marks) - before
            r["one_updated"] = _one(a, "SELECT count(*) FROM sicp_groups WHERE v = 1")
            a.execute("CREATE TABLE sicp_range (id int PRIMARY KEY, v int) USING pgcolumnar")
            a.execute("INSERT INTO sicp_range SELECT g, 1 FROM generate_series(1, 5000) g")
            a.execute("DELETE FROM sicp_range WHERE id <= 100")
            with a.transaction():
                for off in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
                    a.execute(f"SET LOCAL {off} = off")
                before = _one(a, marks)
                r["range_sum"] = _one(a, "SELECT sum(v) FROM sicp_range WHERE id <= 1000")
                r["range_scans"] = _one(a, marks) - before
                r["range_fetched"] = _one(a, "SELECT pg_stat_get_xact_numscans('sicp_range_pkey'::regclass)")
            for am in ("heap", "pgcolumnar"):
                r[f"own {am}"] = _own_delete(a, am)
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_same_session_heap(sic, expect):
    expect.text(sic["same heap"], "118|7,8",
                "heap control: a DELETE after VACUUM FULL in the same session deletes the row")


def test_rewrite_gives_new_storage(sic, expect):
    expect.text(sic["new sid"], "new",
                "premise: VACUUM FULL gives a columnar table a new storage id")


def test_same_session(sic, expect):
    expect.text(sic["same pgcolumnar"], "118|7,8",
                "a DELETE after VACUUM FULL in the same session deletes the row from the new storage")


def test_other_session_heap(sic, expect):
    expect.text(sic["other heap"], "118|9,10",
                "heap control: a DELETE after another session's VACUUM FULL deletes the row")


def test_other_session(sic, expect):
    expect.text(sic["other pgcolumnar"], "118|9,10",
                "a DELETE after another session's VACUUM FULL deletes the row from the new storage")


def test_savepoint_heap(sic, expect):
    expect.text(sic["savepoint heap"], "118|11,12",
                "heap control: a DELETE after a TRUNCATE rolled back to a savepoint deletes the row")


def test_savepoint(sic, expect):
    expect.text(sic["savepoint pgcolumnar"], "118|11,12",
                "a DELETE after a TRUNCATE rolled back to a savepoint deletes the row from the old storage")


def test_savepoint_first_heap(sic, expect):
    expect.text(sic["savepoint_first heap"], "118|11,12",
                "heap control: a DELETE after a savepoint rollback of the session's first TRUNCATE and INSERT deletes the rows")


def test_savepoint_first(sic, expect):
    expect.text(sic["savepoint_first pgcolumnar"], "118|11,12",
                "a DELETE after a savepoint rollback of the session's first TRUNCATE and INSERT deletes the rows from the old storage")


def test_reread_heap(sic, expect):
    expect.text(sic["reread heap"], "120|5",
                "heap control: a read after another session's TRUNCATE and INSERT sees the new rows")


def test_reread(sic, expect):
    expect.text(sic["reread pgcolumnar"], "120|5",
                "a read after another session's TRUNCATE and INSERT sees the new storage's rows")


def test_bulk_delete_deleted(sic, expect):
    expect.num(sic["left"], 1000, "premise: the 1000-row DELETE deleted 1000 rows")


def test_bulk_delete_reads_few_buffers(sic, expect):
    reads = sic["reads"]
    print(f"-- buffer reads for a 1000-row DELETE: {reads}")
    expect.text("under" if reads is not None and reads < 200 else f"reads: {reads}", "under",
                "a 1000-row DELETE reads the table's buffers fewer than 200 times, as the storage id is cached")


def test_pk_update_reads_no_catalog_per_row(sic, expect):
    scans = sic["scans"]
    print(f"-- row-group and delete record index scans for a 1000-row UPDATE: {scans}")
    under = "under" if scans is not None and 0 < scans < 100 else f"scans: {scans}"
    expect.text(f"{sic['updated']}|{under}", "1000|under",
                "a 1000-row UPDATE of a table with a primary key scans the row-group and delete record indexes fewer than 100 times")


def test_one_row_update_reads_one_groups_marks(sic, expect):
    scans = sic["one_scans"]
    print(f"-- delete record index scans for a one-row UPDATE of {sic['groups']} groups: {scans}")
    under = "under" if scans is not None and 0 < scans < 20 else f"scans: {scans}"
    expect.text(f"{sic['groups']}|{sic['one_updated']}|{under}", "100|1|under",
                "a one-row UPDATE of a table with 100 row groups scans the delete record index fewer than 20 times")


def test_index_range_reads_a_groups_marks_once(sic, expect):
    scans = sic["range_scans"]
    print(f"-- delete record index scans for a 1000-row index range: {scans}")
    under = "under" if scans is not None and 0 < scans < 20 else f"scans: {scans}"
    expect.text(f"sum {sic['range_sum']}|fetched {sic['range_fetched']}|{under}", "sum 900|fetched 1|under",
                "a 1000-row index range in one row group scans the delete record index fewer than 20 times")


def test_own_delete_lookup_heap(sic, expect):
    expect.text(sic["own heap"], "5=-1 6=6",
                "heap control: a lookup made by a function called per row of a DELETE does not find a row that DELETE already removed")


def test_own_delete_lookup(sic, expect):
    expect.text(sic["own pgcolumnar"], "5=-1 6=6",
                "a lookup made by a function called per row of a DELETE does not find a row that DELETE already removed")


def test_storage_id_cache_no_crash(sic, expect):
    expect.num(sic["crashes"], 0, "no backend was terminated by a signal")
