"""The Iceberg FDW pushes projection down, and doing so never changes a result. The
pytest twin of `test/iceberg_fdw_projection.sh`, every check by the shell's name
(#1341).

Over a 13-column fixture, each projection shape the FDW decodes -- one column, three,
the whole row, none (count(*)), a filter on an unselected column, one selected and
another filtered -- must answer exactly what bare iceberg_scan, which reads every
column, answers.

And the same when a column declared before the referenced one binds no field in
the data file (#2353): an added column the file predates (a copy of the metadata
whose schema 1 adds "added", field 14), or a dropped column. The projection mask
was built by attribute and read by bound target, so the referenced column read
NULL and a filter on it dropped every row. The Parquet FDW over the same data
file, with the same dropped column, is pinned beside it because its mask follows
the same convention.

ON A PRIVATE DATABASE, with the fixture warehouse copied into `server_dir`, because
the backend reads it. Both sides of each comparison are read and compared only when
both were taken. Where the fixture is missing the first test fails under the shell's
pgc_skip message, as pgc_skip does, and the rest decline unnamed.
"""
import json
import pathlib
import shutil

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_iceberg_fdw_projection"
WH = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "iceberg" / "warehouse_wide"
COLS = "k bigint" + "".join(f", c{i} text" for i in range(12))
COLSA = "k bigint, added text" + "".join(f", c{i} text" for i in range(12))
COLSD = "k bigint, gone text" + "".join(f", c{i} text" for i in range(12))
SHAPES = {
    "one column": ("string_agg(c0, ',' ORDER BY k)", ""),
    "three columns": ("string_agg(c0||c5||c11, ',' ORDER BY k)", ""),
    "whole row": ("string_agg(k||c0||c6||c11, ',' ORDER BY k)", ""),
    "count only": ("count(*)", ""),
    "filter unselected": ("string_agg(c1, ',' ORDER BY k)", "WHERE c7 = 'c7r10'"),
    "select one filter another": ("string_agg(c2, ',' ORDER BY k)", "WHERE c9 = 'c9r5' OR c9 = 'c9r6'"),
}


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return query_error(f"no value from {sql}") if row is None or row[0] is None else str(row[0])


def _rows(dsn, sql):
    """Every row as text, one line per row, NULL as the empty string."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    if not rows:
        return query_error(f"no rows from {sql}")
    return "\n".join("|".join("" if v is None else str(v) for v in r) for r in rows)


def _write_added(md, dest):
    """The same snapshot under a schema 1 that adds "added" (field 14)."""
    m = json.loads(md.read_text())
    old = [s for s in m["schemas"] if s["schema-id"] == m["current-schema-id"]][0]
    m["schemas"].append({"type": "struct", "schema-id": 1, "fields": old["fields"] + [
        {"id": 14, "name": "added", "required": False, "type": "string"}]})
    m["current-schema-id"] = 1
    m["last-column-id"] = 14
    dest.write_text(json.dumps(m))
    dest.chmod(0o666)


@pytest.fixture(scope="module")
def fp(pgc_cluster, server_dir):
    if not list(WH.glob("db/wide/data/*.parquet")):
        yield None
        return
    dest = server_dir / "whw"
    shutil.copytree(WH / "db", dest / "db")
    for p in [dest, *dest.rglob("*")]:
        p.chmod(0o777 if p.is_dir() else 0o666)
    md = sorted((dest / "db" / "wide" / "metadata").glob("*.metadata.json"))[-1]
    mda = md.parent / "added.metadata.json"
    _write_added(md, mda)
    pqf = sorted((dest / "db" / "wide" / "data").glob("*.parquet"))[0]
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute("CREATE SERVER ice FOREIGN DATA WRAPPER pgcolumnar_iceberg")
            c.execute(f"CREATE FOREIGN TABLE w ({COLS}) SERVER ice OPTIONS (metadata_path '{md}')")
        r = {}
        for key, (sel, where) in SHAPES.items():
            r[key] = (_value(dsn, f"SELECT {sel} FROM w {where}"),
                      _value(dsn, f"SELECT {sel} FROM pgcolumnar.iceberg_scan('{md}') AS t({COLS}) {where}"))
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"CREATE FOREIGN TABLE wa ({COLSA}) SERVER ice OPTIONS (metadata_path '{mda}')")
            c.execute(f"CREATE FOREIGN TABLE wd ({COLSD}) SERVER ice OPTIONS (metadata_path '{md}')")
            c.execute("ALTER FOREIGN TABLE wd DROP COLUMN gone")
            c.execute("CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
            c.execute(f"CREATE FOREIGN TABLE pd ({COLSD}) SERVER pq OPTIONS (path '{pqf}')")
            c.execute("ALTER FOREIGN TABLE pd DROP COLUMN gone")
        scan = f"pgcolumnar.iceberg_scan('{md}') AS t({COLS})"
        r["added null"] = (
            # through iceberg_scan, the oracle, not wa: a premise must hold for every
            # mutant of the code under test (#2355 review, B2)
            _value(dsn, "SELECT count(*) FILTER (WHERE added IS NULL) || '/' || count(*) "
                        f"FROM pgcolumnar.iceberg_scan('{mda}') AS t({COLSA})"),
            _value(dsn, f"SELECT count(*) || '/' || count(*) FROM {scan}"))
        r["added star"] = (
            _rows(dsn, "SELECT * FROM wa ORDER BY k"),
            _rows(dsn, f"SELECT * FROM pgcolumnar.iceberg_scan('{mda}') AS t({COLSA}) ORDER BY k"))
        r["added one"] = (_value(dsn, "SELECT string_agg(c0, ',' ORDER BY k) FROM wa"),
                          _value(dsn, f"SELECT string_agg(c0, ',' ORDER BY k) FROM {scan}"))
        r["added filter"] = (_value(dsn, "SELECT count(*) FROM wa WHERE c7 = 'c7r10'"),
                             _value(dsn, f"SELECT count(*) FROM {scan} WHERE c7 = 'c7r10'"))
        r["added join"] = (
            _value(dsn, "SELECT string_agg(wa.c5, ',' ORDER BY k) FROM wa JOIN w USING (k)"),
            _value(dsn, f"SELECT string_agg(c5, ',' ORDER BY k) FROM {scan}"))
        r["dropped one"] = (_value(dsn, "SELECT string_agg(c0, ',' ORDER BY k) FROM wd"),
                            _value(dsn, f"SELECT string_agg(c0, ',' ORDER BY k) FROM {scan}"))
        r["dropped star"] = (_rows(dsn, "SELECT * FROM wd ORDER BY k"),
                             _rows(dsn, f"SELECT * FROM {scan} ORDER BY k"))
        r["parquet dropped one"] = (_value(dsn, "SELECT string_agg(c3, ',' ORDER BY k) FROM pd"),
                                    _value(dsn, f"SELECT string_agg(c3, ',' ORDER BY k) FROM {scan}"))
        r["alive"] = _value(dsn, "SELECT 1")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _declined(fp, expect):
    if fp is not None:
        return False
    expect.cannot_run("ABSENT_FIXTURE", "the wide iceberg fixture is missing")
    return True


def test_one_column(fp, expect):
    expect.require_module("json", name="python3 is needed")
    if fp is None:
        expect.text("missing", "present", "wide iceberg fixture is missing")
        return
    f, s = fp["one column"]
    expect.text(f, s, "one column : FDW projection matches iceberg_scan")


def test_three_columns(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["three columns"]
    expect.text(f, s, "three columns : FDW projection matches iceberg_scan")


def test_whole_row(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["whole row"]
    expect.text(f, s, "whole row : FDW projection matches iceberg_scan")


def test_count_only(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["count only"]
    expect.text(f, s, "count only (no column referenced) : FDW projection matches iceberg_scan")


def test_filter_references_an_unselected_column(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["filter unselected"]
    expect.text(f, s, "filter references an unselected column : FDW projection matches iceberg_scan")


def test_select_one_filter_another(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["select one filter another"]
    expect.text(f, s, "select one, filter another : FDW projection matches iceberg_scan")


def test_premise_added_column_reads_null(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["added null"]
    expect.text(f, s, "premise: added column before it : the added column reads null on every row")


def test_premise_added_column_select_star(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["added star"]
    expect.text(f, s, "premise: added column before it : select-star matches iceberg_scan")


def test_added_column_one_column(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["added one"]
    expect.text(f, s, "added column before it : one column matches iceberg_scan")


def test_added_column_filter(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["added filter"]
    expect.text(f, s, "added column before it : a filter on the column keeps its rows")


def test_added_column_join(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["added join"]
    expect.text(f, s, "added column before it : a join reads the column")


def test_dropped_column_one_column(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["dropped one"]
    expect.text(f, s, "dropped column before it : one column matches iceberg_scan")


def test_dropped_column_select_star(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["dropped star"]
    expect.text(f, s, "dropped column before it : select-star matches iceberg_scan")


def test_parquet_fdw_dropped_column_one_column(fp, expect):
    if _declined(fp, expect):
        return
    f, s = fp["parquet dropped one"]
    expect.text(f, s, "parquet FDW, dropped column before it : one column matches iceberg_scan")


def test_backend_alive_after_the_projections(fp, expect):
    if _declined(fp, expect):
        return
    expect.text(str(fp["alive"]), "1", "backend alive")
