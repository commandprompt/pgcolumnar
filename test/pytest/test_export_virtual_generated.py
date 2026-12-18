"""export_parquet, parallel_export_parquet and export_arrow compute PostgreSQL 18+
VIRTUAL generated columns instead of writing NULLs (#2491). The pytest twin of
`test/export_virtual_generated.sh`, every check by the shell's name (#1341).

PostgreSQL 18 defaults `GENERATED ALWAYS AS (...)` to VIRTUAL (attgenerated = 'v').
pgColumnar stores no column chunks for virtual generated columns and lets PostgreSQL's
rewriter expand them on SELECT. Direct-storage exporters read from PgColumnarReadNextRow
and previously wrote NULL into every row of every virtual generated column.

STORED generated columns run on every supported major as the control. The VIRTUAL arms
run on PostgreSQL 18+ and decline as UNSUPPORTED_MAJOR on 15..17.
"""
import os
import pathlib
import shutil
import tempfile

import psycopg
import pytest

from pgc_vacuity import QUERY_ERROR, query_error

DB = "pgc_export_virtual_generated"
HASH = ("SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
        "FROM (SELECT _row::text AS t FROM ({}) _row) _s")


def _msg(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _failed(v):
    return str(v).startswith(QUERY_ERROR)


def _run(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode(), prepare=False)
    except psycopg.Error as exc:
        return _msg(exc)
    return ""


def _sqlstate(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode(), prepare=False)
    except psycopg.Error as exc:
        return exc.sqlstate or "err"
    return "ok"


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_msg(exc))
    return query_error(f"no value from {sql}") if row is None or row[0] is None else row[0]


def _counted_hash(dsn, sql):
    n = _value(dsn, f"SELECT count(*) FROM ({sql}) _c")
    h = _value(dsn, HASH.format(sql))
    return query_error(f"no counted hash: {n} / {h}") if _failed(n) or _failed(h) else f"{n}:{h}"


def _files_at(path):
    p = pathlib.Path(path)
    if not p.exists():
        return 0
    if p.is_file():
        return 1
    return sum(1 for x in p.rglob("*") if x.is_file())


@pytest.fixture(scope="module")
def evg(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    out = tempfile.mkdtemp(prefix="pgc_evg_")
    os.chmod(out, 0o777)
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}

        # STORED generated column control (all majors)
        _run(dsn, """
            CREATE TABLE gs (
                a int,
                b bigint GENERATED ALWAYS AS (a * 2) STORED,
                c text   GENERATED ALWAYS AS ('r' || coalesce(a::text, 'nil')) STORED
            ) USING pgcolumnar;
            SELECT pgcolumnar.set_options('gs', chunk_group_row_limit => 200);
            INSERT INTO gs (a) SELECT g FROM generate_series(1, 500) g;
            INSERT INTO gs (a) VALUES (NULL);
        """)
        r["gs_want"] = _counted_hash(dsn, "SELECT a, b, c FROM gs")
        _run(dsn, f"SELECT pgcolumnar.export_parquet('gs', '{out}/gs.parquet');")
        r["gs_pq"] = _counted_hash(
            dsn, f"SELECT a, b, c FROM pgcolumnar.read_parquet('{out}/gs.parquet') AS t(a int, b bigint, c text)")
        _run(dsn, f"SELECT pgcolumnar.parallel_export_parquet('gs', '{out}/gs_par', 2);")
        r["gs_ppq"] = _counted_hash(
            dsn, f"SELECT a, b, c FROM pgcolumnar.read_parquet('{out}/gs_par') AS t(a int, b bigint, c text)")
        _run(dsn, f"SELECT pgcolumnar.export_arrow('gs', '{out}/gs.arrow', 'file');")
        r["gs_ar"] = _counted_hash(
            dsn, f"SELECT a, b, c FROM pgcolumnar.read_arrow('{out}/gs.arrow') AS t(a int, b bigint, c text)")

        raw = _value(dsn, "SHOW server_version_num")
        r["major"] = int(raw) // 10000 if str(raw).isdigit() else 0

        if r["major"] >= 18:
            _run(dsn, """
                CREATE TABLE gv (
                    drop_first int,
                    a int,
                    drop_mid text,
                    b bigint GENERATED ALWAYS AS (a * 2) VIRTUAL,
                    c text   GENERATED ALWAYS AS ('r' || coalesce(a::text, 'nil')) VIRTUAL,
                    arr int[] GENERATED ALWAYS AS (ARRAY[a, a * 2]) VIRTUAL,
                    s bigint GENERATED ALWAYS AS (a * 3) STORED
                ) USING pgcolumnar;
                SELECT pgcolumnar.set_options('gv', chunk_group_row_limit => 250);
                ALTER TABLE gv DROP COLUMN drop_first;
                ALTER TABLE gv DROP COLUMN drop_mid;
                INSERT INTO gv (a) SELECT g FROM generate_series(1, 1500) g;
                INSERT INTO gv (a) VALUES (NULL);
                ALTER TABLE gv ADD COLUMN d int DEFAULT 42;
                ALTER TABLE gv ADD COLUMN vd int GENERATED ALWAYS AS (d + coalesce(a, 0)) VIRTUAL;
                INSERT INTO gv (a, d) VALUES (2000, 100);
            """)
            r["vchunks"] = _value(
                dsn,
                "SELECT count(*) FILTER (WHERE column_index IN (3, 4, 5, 8)) || '/' || "
                "(count(*) FILTER (WHERE column_index = 1) > 0) "
                "FROM pgcolumnar.column_chunk "
                "WHERE storage_id = pgcolumnar.get_storage_id('gv')",
            )
            r["gv_want"] = _counted_hash(dsn, "SELECT a, b, c, arr, s, d, vd FROM gv")
            cols_def = "t(a int, b bigint, c text, arr int[], s bigint, d int, vd int)"

            _run(dsn, f"SELECT pgcolumnar.export_parquet('gv', '{out}/gv.parquet');")
            r["gv_pq"] = _counted_hash(
                dsn, f"SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_parquet('{out}/gv.parquet') AS {cols_def}")

            _run(dsn, f"""
                CREATE SERVER evg_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;
                CREATE FOREIGN TABLE gv_fdw (a int, b bigint, c text, arr int[], s bigint, d int, vd int)
                    SERVER evg_srv OPTIONS (path '{out}/gv.parquet');
            """)
            r["gv_filt_want"] = _counted_hash(dsn, "SELECT a, b FROM gv WHERE b > 2900")
            r["gv_filt"] = _counted_hash(dsn, "SELECT a, b FROM gv_fdw WHERE b > 2900")

            _run(dsn, f"SELECT pgcolumnar.parallel_export_parquet('gv', '{out}/gv_par', 2);")
            r["gv_ppq"] = _counted_hash(
                dsn, f"SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_parquet('{out}/gv_par') AS {cols_def}")

            _run(dsn, f"SELECT pgcolumnar.export_arrow('gv', '{out}/gv.stream.arrow', 'stream');")
            r["gv_ar_stream"] = _counted_hash(
                dsn, f"SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_arrow('{out}/gv.stream.arrow') AS {cols_def}")

            _run(dsn, f"SELECT pgcolumnar.export_arrow('gv', '{out}/gv.file.arrow', 'file');")
            r["gv_ar_file"] = _counted_hash(
                dsn, f"SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_arrow('{out}/gv.file.arrow') AS {cols_def}")

            _run(dsn, """
                CREATE TABLE gvp (
                    k int,
                    a int,
                    b bigint GENERATED ALWAYS AS (a * 10) VIRTUAL,
                    c text   GENERATED ALWAYS AS ('p' || a) VIRTUAL
                ) PARTITION BY RANGE (k);
                CREATE TABLE gvp_1 PARTITION OF gvp FOR VALUES FROM (1) TO (500) USING pgcolumnar;
                CREATE TABLE gvp_2 (
                    b bigint GENERATED ALWAYS AS (a * 10) VIRTUAL,
                    drop_x int,
                    c text   GENERATED ALWAYS AS ('p' || a) VIRTUAL,
                    a int,
                    k int
                ) USING pgcolumnar;
                ALTER TABLE gvp_2 DROP COLUMN drop_x;
                ALTER TABLE gvp ATTACH PARTITION gvp_2 FOR VALUES FROM (500) TO (1000);
                INSERT INTO gvp (k, a) SELECT g, g FROM generate_series(1, 300) g;
                INSERT INTO gvp (k, a) SELECT g, g FROM generate_series(500, 799) g;
            """)
            r["gvp_want"] = _counted_hash(dsn, "SELECT k, a, b, c FROM gvp")
            _run(dsn, f"SELECT pgcolumnar.parallel_export_parquet('gvp', '{out}/gvp_par', 2);")
            r["gvp_ppq"] = _counted_hash(
                dsn, f"SELECT k, a, b, c FROM pgcolumnar.read_parquet('{out}/gvp_par') AS t(k int, a int, b bigint, c text)")

            _run(dsn, """
                CREATE TABLE gv_err (
                    a int,
                    inv int GENERATED ALWAYS AS (100 / a) VIRTUAL
                ) USING pgcolumnar;
                INSERT INTO gv_err (a) VALUES (10), (0), (5);
            """)
            r["err_pq_state"] = _sqlstate(dsn, f"SELECT pgcolumnar.export_parquet('gv_err', '{out}/err.parquet');")
            r["err_pq_files"] = _files_at(f"{out}/err.parquet")
            r["err_ar_state"] = _sqlstate(dsn, f"SELECT pgcolumnar.export_arrow('gv_err', '{out}/err.arrow', 'file');")
            r["err_ar_files"] = _files_at(f"{out}/err.arrow")

            _run(dsn, f"""
                BEGIN;
                SAVEPOINT sp;
                DO $$ BEGIN
                    PERFORM pgcolumnar.export_parquet('gv_err', '{out}/sp_err.parquet');
                EXCEPTION WHEN division_by_zero THEN
                    NULL;
                END $$;
                ROLLBACK TO SAVEPOINT sp;
                SELECT pgcolumnar.export_parquet('gv', '{out}/sp_ok.parquet');
                COMMIT;
            """)
            r["sp_ok"] = _counted_hash(
                dsn, f"SELECT a, b, c, arr, s, d, vd FROM pgcolumnar.read_parquet('{out}/sp_ok.parquet') AS {cols_def}")

        yield r
    finally:
        shutil.rmtree(out, ignore_errors=True)
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


STORED_CHECKS = [
    ("stored generated: export_parquet matches SELECT", "gs_pq", "gs_want"),
    ("stored generated: parallel_export_parquet matches SELECT", "gs_ppq", "gs_want"),
    ("stored generated: export_arrow matches SELECT", "gs_ar", "gs_want"),
]

VIRTUAL_TEXT_CHECKS = [
    ("premise: virtual columns have no stored chunks while base columns do", "vchunks", None, "0/true"),
    ("virtual generated: export_parquet matches SELECT", "gv_pq", "gv_want", None),
    ("virtual generated: export_parquet writes accurate column statistics", "gv_filt", "gv_filt_want", None),
    ("virtual generated: parallel_export_parquet (single table) matches SELECT", "gv_ppq", "gv_want", None),
    ("virtual generated: export_arrow (stream) matches SELECT", "gv_ar_stream", "gv_want", None),
    ("virtual generated: export_arrow (file) matches SELECT", "gv_ar_file", "gv_want", None),
    ("virtual generated: parallel_export_parquet (partitioned, reordered leaf) matches SELECT", "gvp_ppq", "gvp_want", None),
    ("virtual generated: export_parquet raises on failing expression (22012)", "err_pq_state", None, "22012"),
    ("virtual generated: export_arrow raises on failing expression (22012)", "err_ar_state", None, "22012"),
    ("virtual generated: session recovers after SAVEPOINT rollback of expression error", "sp_ok", "gv_want", None),
]

VIRTUAL_NUM_CHECKS = [
    ("virtual generated: export_parquet leaves no file on expression error", "err_pq_files", 0),
    ("virtual generated: export_arrow leaves no file on expression error", "err_ar_files", 0),
]


@pytest.mark.parametrize("name,key,want_key", STORED_CHECKS,
                         ids=[k for _n, k, _w in STORED_CHECKS])
def test_stored_generated_export_control(evg, expect, name, key, want_key):
    expect.text(evg[key], evg[want_key], name)


@pytest.mark.parametrize("name,key,want_key,literal", VIRTUAL_TEXT_CHECKS,
                         ids=[k for _n, k, _wk, _lit in VIRTUAL_TEXT_CHECKS])
def test_virtual_generated_export(evg, expect, name, key, want_key, literal):
    if evg["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"VIRTUAL generated columns arrived in PostgreSQL 18; "
                          f"this server is {evg['major']}", name=name)
        return
    want = literal if literal is not None else evg[want_key]
    expect.text(evg[key], want, name)


@pytest.mark.parametrize("name,key,want", VIRTUAL_NUM_CHECKS,
                         ids=[k for _n, k, _w in VIRTUAL_NUM_CHECKS])
def test_virtual_generated_export_error_leaves_no_file(evg, expect, name, key, want):
    if evg["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"VIRTUAL generated columns arrived in PostgreSQL 18; "
                          f"this server is {evg['major']}", name=name)
        return
    expect.num(evg[key], want, name)
