"""read_parquet and the Parquet foreign table bind declared columns to file columns by
NAME (#2109). The pytest twin of `test/parquet_bind_by_name.sh`, every check by the
shell's name.

Before #2109 both readers bound by position: every leaf column had to be declared, in
file order. A subset failed, another order failed when the types differed, and when the
types were the same the values came back swapped with no error.

Now each declared column binds the file column of the same name, compared as PostgreSQL
spells it (quoted names keep their case; match_by 'name_ci' folds ASCII letters); a
name matches a top-level column or a nested leaf by the dotted path parquet_schema
lists; a name the file lacks raises 42703 naming it, and one matching two columns
raises 42702; a composite binds a struct by name and each field must carry the struct
field's name; match_by 'position' keeps the old binding, and import_parquet is
unchanged.

Every comparison is an md5 of the rows against the SOURCE table (or, for a file pyarrow
writes, the VALUES it was written from), which never went through the reader. pyarrow
runs as a subprocess, so this module imports none of it; each pyarrow test declines by
its own name without it, as the shell skips them by name (#1215).

ON A PRIVATE DATABASE. The files live in `server_dir`.
"""
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_bind_by_name"

SOURCE = r"""
CREATE TABLE src (id bigint, ts timestamptz, region text, amount int,
    first_name text, last_name text) USING pgcolumnar;
INSERT INTO src SELECT g, '2026-01-01 00:00+00'::timestamptz + g * interval '7 minutes',
    CASE WHEN g % 17 = 0 THEN NULL ELSE (ARRAY['eu','us','ap'])[1 + g % 3] END,
    CASE WHEN g % 19 = 0 THEN NULL ELSE g * 3 % 101 END,
    'first' || g, CASE WHEN g % 23 = 0 THEN NULL ELSE 'last' || (g * 7 % 500) END
    FROM generate_series(1, 500) g;
CREATE TABLE nm USING pgcolumnar AS SELECT first_name, last_name FROM src;
CREATE TABLE cs (id int, "Region" text, "AMOUNT" int) USING pgcolumnar;
INSERT INTO cs SELECT g, 'r' || g % 5, g * 11 FROM generate_series(1, 40) g;
CREATE TABLE ci2 (a int, "A" int) USING pgcolumnar;
INSERT INTO ci2 SELECT g, -g FROM generate_series(1, 30) g;
CREATE TYPE pgc_pair AS (id int, name text);
CREATE TYPE pgc_ab AS (a int, b int);
CREATE TYPE pgc_ba AS (b int, a int);
CREATE TABLE nst (s pgc_pair, id int, tags text[], ab pgc_ab) USING pgcolumnar;
INSERT INTO nst SELECT ROW(g * 10, 'n' || g)::pgc_pair, g,
    ARRAY['t' || g, 'u' || g], ROW(g, -g)::pgc_ab FROM generate_series(1, 60) g;
CREATE TABLE nab USING pgcolumnar AS SELECT ab FROM nst;
CREATE TABLE ta (id bigint, amount int) USING pgcolumnar;
INSERT INTO ta SELECT g, g * 2 FROM generate_series(1, 50) g;
CREATE TABLE tb (id bigint, region text, amount int) USING pgcolumnar;
INSERT INTO tb SELECT g, 'r' || g, g * 5 FROM generate_series(51, 90) g;
CREATE FUNCTION pgc_try_msg(q text) RETURNS text LANGUAGE plpgsql AS $$
    BEGIN EXECUTE q; RETURN 'NO ERROR';
    EXCEPTION WHEN OTHERS THEN RETURN SQLERRM; END $$;
"""

# the files pyarrow writes, the same writer the shell runs
WRITER = r'''
import sys, pyarrow as pa, pyarrow.parquet as pq
W = sys.argv[1]
pq.write_table(pa.Table.from_arrays(
    [pa.array([1, 2, 3], pa.int32()), pa.array([4, 5, 6], pa.int32()),
     pa.array([10, 20, 30], pa.int32())], names=["a", "a", "b"]), f"{W}/dup.parquet")
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3], pa.int32()),
    "ll": pa.array([[[1], [2, 3]], None, [[]]], pa.list_(pa.list_(pa.int32()))),
    "v": pa.array(["x", None, "z"], pa.string())}), f"{W}/ll.parquet")
sch = pa.schema([pa.field("a", pa.int32(), metadata={b"PARQUET:field_id": b"2"}),
                 pa.field("b", pa.int32(), metadata={b"PARQUET:field_id": b"1"})])
pq.write_table(pa.table({"a": pa.array([1, 2, 3], pa.int32()),
                         "b": pa.array([10, 20, 30], pa.int32())}, schema=sch), f"{W}/fid.parquet")
pq.write_table(pa.table({
    "s.id": pa.array([7, 8], pa.int32()),
    "s": pa.array([{"id": 1}, {"id": 2}], pa.struct([("id", pa.int32())]))}), f"{W}/dotted.parquet")
'''

# what pyarrow reports about those files, one line
READER = r'''
import sys, pyarrow.parquet as pq
W = sys.argv[1]
dup = ",".join(pq.ParquetFile(f"{W}/dup.parquet").schema_arrow.names)
ll = str(pq.ParquetFile(f"{W}/ll.parquet").schema_arrow.field("ll").type)
fid = ",".join(f"{c.name}:{c.metadata[b'PARQUET:field_id'].decode()}"
               for c in pq.ParquetFile(f"{W}/fid.parquet").schema_arrow)
dot = ",".join(pq.ParquetFile(f"{W}/dotted.parquet").schema.column(i).path for i in range(2))
print(f"{dup}|{ll}|{fid}|{dot}")
'''


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _run(dsn, sql):
    """-> None when the statement ran, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return None


def _value(dsn, sql):
    """-> the first column of the first row as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    if row is None or row[0] is None:
        return query_error(f"no value from {sql}")
    return str(row[0])


def _rows(dsn, sql):
    """-> every row's columns as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            return [tuple("" if v is None else str(v) for v in r) for r in conn.execute(sql).fetchall()]
    except psycopg.Error as exc:
        return query_error(_message(exc))


def _set_hash(dsn, sql):
    """-> md5 of the rows' text, sorted, computed on the server; a failure is a query_error()."""
    return _value(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                       f"FROM (SELECT _row::text AS t FROM ({sql}) _row) _s")


def _sqlstate(dsn, sql):
    """-> the SQLSTATE the statement raised, or "NO ERROR"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return exc.sqlstate or query_error(_message(exc))
    return "NO ERROR"


def _errmsg(dsn, sql):
    """-> the primary message the statement raised, or "NO ERROR", read on the server."""
    return _value(dsn, "SELECT pgc_try_msg($q$" + sql + "$q$)")


def _same(r, key, dsn, read, source):
    r[key] = (_set_hash(dsn, read), _set_hash(dsn, source))


@pytest.fixture(scope="module")
def pbn(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir / "pbn"
        (w / "dir").mkdir(parents=True, exist_ok=True)
        w.chmod(0o777)
        (w / "dir").chmod(0o777)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {"dsn": dsn, "w": w}
        r["source setup"] = _run(dsn, SOURCE)
        r["export"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('src', '{w}/src.parquet')")
        r["schema"] = _value(dsn, "SELECT string_agg(column_name, ',') "
                                  f"FROM pgcolumnar.parquet_schema('{w}/src.parquet')")
        r["distinct"] = _value(dsn, "SELECT count(*) FROM src WHERE first_name IS DISTINCT FROM last_name")
        r["export names"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('nm', '{w}/names.parquet')")
        rp = f"pgcolumnar.read_parquet('{w}/src.parquet')"
        src_p = f"'{w}/src.parquet'"

        # read_parquet by name
        _same(r, "swap", dsn,
              f"SELECT * FROM pgcolumnar.read_parquet('{w}/names.parquet') AS t(last_name text, first_name text)",
              "SELECT last_name, first_name FROM src")
        _same(r, "subset", dsn, f"SELECT * FROM {rp} AS t(region text, amount int)",
              "SELECT region, amount FROM src")
        _same(r, "reorder", dsn,
              f"SELECT * FROM {rp} AS t(amount int, last_name text, region text, id bigint, "
              "first_name text, ts timestamptz)",
              "SELECT amount, last_name, region, id, first_name, ts FROM src")
        _same(r, "name explicit", dsn,
              f"SELECT * FROM pgcolumnar.read_parquet({src_p}, match_by => 'name') "
              "AS t(last_name text, first_name text)",
              "SELECT last_name, first_name FROM src")
        r["missing"] = _sqlstate(dsn, f"SELECT * FROM {rp} AS t(id bigint, nosuch int)")
        r["missing msg"] = _errmsg(dsn, f"SELECT * FROM {rp} AS t(id bigint, nosuch int)")
        renamed = "AS t(a bigint, b timestamptz, c text, d int, e text, f text)"
        r["renamed default"] = _sqlstate(dsn, f"SELECT * FROM {rp} {renamed}")
        _same(r, "position", dsn,
              f"SELECT * FROM pgcolumnar.read_parquet({src_p}, match_by => 'position') {renamed}",
              "SELECT * FROM src")
        r["bogus"] = _sqlstate(dsn, f"SELECT * FROM pgcolumnar.read_parquet({src_p}, match_by => 'bogus') "
                                    "AS t(id bigint)")
        r["untyped ids"] = _errmsg(dsn, f"SELECT * FROM pgcolumnar.read_parquet({src_p}, '{{1,2}}') "
                                        "AS t(id bigint)")

        # case
        _run(dsn, f"SELECT pgcolumnar.export_parquet('cs', '{w}/cs.parquet')")
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ci2', '{w}/ci2.parquet')")
        r["unquoted"] = _sqlstate(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/cs.parquet') "
                                       "AS t(id int, region text)")
        _same(r, "quoted", dsn,
              f'SELECT * FROM pgcolumnar.read_parquet(\'{w}/cs.parquet\') AS t("Region" text, id int)',
              'SELECT "Region", id FROM cs')
        _same(r, "name_ci", dsn,
              f"SELECT * FROM pgcolumnar.read_parquet('{w}/cs.parquet', match_by => 'name_ci') "
              "AS t(amount int, region text)",
              'SELECT "AMOUNT", "Region" FROM cs')
        _same(r, "case apart", dsn,
              f'SELECT * FROM pgcolumnar.read_parquet(\'{w}/ci2.parquet\') AS t("A" int, a int)',
              'SELECT "A", a FROM ci2')
        r["ci ambiguous"] = _sqlstate(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/ci2.parquet', "
                                           "match_by => 'name_ci') AS t(a int)")
        r["ci twice"] = _sqlstate(dsn, f"SELECT * FROM pgcolumnar.read_parquet({src_p}, match_by => 'name_ci') "
                                       'AS t(region text, "REGION" text)')

        # nested names
        _run(dsn, f"SELECT pgcolumnar.export_parquet('nst', '{w}/nst.parquet')")
        r["nst schema"] = _value(dsn, "SELECT string_agg(column_name || '=' || data_type, ';') "
                                      f"FROM pgcolumnar.parquet_schema('{w}/nst.parquet')")
        np_ = f"pgcolumnar.read_parquet('{w}/nst.parquet')"
        _same(r, "top id", dsn, f"SELECT * FROM {np_} AS t(id int)", "SELECT id FROM nst")
        _same(r, "composite list", dsn, f"SELECT * FROM {np_} AS t(tags text[], s pgc_pair)",
              "SELECT tags, s FROM nst")
        _same(r, "dotted", dsn, f'SELECT * FROM {np_} AS t("s.name" text, id int)',
              "SELECT (s).name, id FROM nst")
        _run(dsn, f"SELECT pgcolumnar.export_parquet('nab', '{w}/ab.parquet')")
        r["composite names"] = _sqlstate(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/ab.parquet') "
                                              "AS t(ab pgc_ba)")
        r["composite and path"] = _sqlstate(dsn, f'SELECT * FROM {np_} AS t(s pgc_pair, "s.id" int)')

        # a directory whose files add a column
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ta', '{w}/dir/a.parquet')")
        _run(dsn, f"SELECT pgcolumnar.export_parquet('tb', '{w}/dir/b.parquet')")
        _same(r, "dir", dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/dir') AS t(amount int, id bigint)",
              "SELECT amount, id FROM ta UNION ALL SELECT amount, id FROM tb")
        r["dir missing"] = _errmsg(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/dir') "
                                        "AS t(id bigint, region text)")

        # the foreign table
        _run(dsn, "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
        _run(dsn, "CREATE FOREIGN TABLE f_swap (last_name text, first_name text) SERVER pq "
                  f"OPTIONS (path '{w}/names.parquet')")
        _run(dsn, f"CREATE FOREIGN TABLE f_sub (amount int, region text) SERVER pq OPTIONS (path {src_p})")
        _run(dsn, "CREATE FOREIGN TABLE f_pos (a bigint, b timestamptz, c text, d int, e text, f text) "
                  f"SERVER pq OPTIONS (path {src_p}, match_by 'position')")
        _same(r, "fdw swap", dsn, "SELECT * FROM f_swap", "SELECT last_name, first_name FROM src")
        _same(r, "fdw subset", dsn, "SELECT * FROM f_sub", "SELECT amount, region FROM src")
        _same(r, "fdw predicate", dsn, "SELECT * FROM f_sub WHERE amount < 30",
              "SELECT amount, region FROM src WHERE amount < 30")
        plan = _rows(dsn, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT sum(amount) FROM f_sub")
        if isinstance(plan, list):
            r["fdw explain"] = ",".join(row[0].replace(" ", "") for row in plan
                                        if row[0].strip().startswith(("Columns Read", "Columns Total")))
        else:
            r["fdw explain"] = plan
        _same(r, "fdw position", dsn, "SELECT * FROM f_pos", "SELECT * FROM src")
        r["fdw bogus"] = _sqlstate(dsn, "CREATE FOREIGN TABLE f_bad (id bigint) SERVER pq "
                                        f"OPTIONS (path {src_p}, match_by 'bogus')")

        # import_parquet is unchanged
        _run(dsn, "CREATE TABLE imp (a bigint, b timestamptz, c text, d int, e text, f text) USING pgcolumnar")
        r["import"] = (f"{_value(dsn, f'SELECT pgcolumnar.import_parquet($$imp$$, {src_p})')}"
                       f"|{_set_hash(dsn, 'SELECT * FROM imp')}")
        r["import want"] = f"500|{_set_hash(dsn, 'SELECT * FROM src')}"
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


@pytest.fixture(scope="module")
def pbn_pa(pbn):
    """The pyarrow arms' readings. Requested only after the test's require_module."""
    dsn, w = pbn["dsn"], pbn["w"]
    wr = subprocess.run([sys.executable, "-c", WRITER, str(w)], capture_output=True, text=True)
    for f in w.glob("*.parquet"):
        f.chmod(0o644)
    r = {"writer": wr.returncode}
    rd = subprocess.run([sys.executable, "-c", READER, str(w)], capture_output=True, text=True)
    r["premise"] = (rd.stdout.strip() if rd.returncode == 0 and rd.stdout.strip()
                    else query_error((rd.stderr.strip().splitlines() or ["no output"])[-1]))
    rp = lambda f: f"pgcolumnar.read_parquet('{w}/{f}.parquet')"  # noqa: E731
    r["dup"] = _sqlstate(dsn, f"SELECT * FROM {rp('dup')} AS t(a int)")
    _same(r, "dup other", dsn, f"SELECT * FROM {rp('dup')} AS t(b int)",
          "SELECT * FROM (VALUES (10), (20), (30)) v(b)")
    _same(r, "ll skipped", dsn, f"SELECT * FROM {rp('ll')} AS t(v text, id int)",
          "SELECT * FROM (VALUES ('x', 1), (NULL, 2), ('z', 3)) v(v, id)")
    r["ll declared"] = _sqlstate(dsn, f"SELECT * FROM {rp('ll')} AS t(id int, ll int[])")
    _same(r, "fid name", dsn, f"SELECT * FROM {rp('fid')} AS t(b int, a int)",
          "SELECT * FROM (VALUES (10, 1), (20, 2), (30, 3)) v(b, a)")
    _same(r, "fid id", dsn,
          f"SELECT * FROM pgcolumnar.read_parquet('{w}/fid.parquet', ARRAY[2, 1]) AS t(x int, y int)",
          "SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) v(x, y)")
    _run(dsn, f"CREATE FOREIGN TABLE f_fid (b int, a int) SERVER pq OPTIONS (path '{w}/fid.parquet')")
    _same(r, "fid fdw", dsn, "SELECT * FROM f_fid", "SELECT * FROM (VALUES (10, 1), (20, 2), (30, 3)) v(b, a)")
    r["dotted"] = _sqlstate(dsn, f'SELECT * FROM {rp("dotted")} AS t("s.id" int)')
    return r


# ---- premises ----------------------------------------------------------------

def test_premise_export_parquet_writes_every_row(pbn, expect):
    expect.text(pbn["export"], "500", "premise: export_parquet writes every source row")


def test_premise_schema_lists_six_columns(pbn, expect):
    expect.text(pbn["schema"], "id,ts,region,amount,first_name,last_name",
                "premise: parquet_schema lists the source's six columns in table order")


def test_premise_first_and_last_names_differ(pbn, expect):
    expect.text(pbn["distinct"], "500", "premise: first_name differs from last_name on every source row")


def test_premise_names_file(pbn, expect):
    expect.text(pbn["export names"], "500", "premise: export_parquet writes the two-column names file")


# ---- read_parquet by name ------------------------------------------------------

def test_swapped_same_type_names(pbn, expect):
    expect.hash(*pbn["swap"], "read_parquet binds swapped same-type names by name")


def test_subset(pbn, expect):
    expect.hash(*pbn["subset"], "read_parquet reads a subset of the columns")


def test_every_column_in_another_order(pbn, expect):
    expect.hash(*pbn["reorder"], "read_parquet reads every column in another order")


def test_match_by_name_is_the_default(pbn, expect):
    expect.hash(*pbn["name explicit"], "match_by => 'name' binds as the default does")


def test_missing_column_sqlstate(pbn, expect):
    expect.text(pbn["missing"], "42703", "a declared column missing from the file raises 42703")


def test_missing_column_message(pbn, expect):
    expect.text(pbn["missing msg"], 'column "nosuch" is not in the Parquet file',
                "the missing-column error names the column")


def test_default_refuses_renamed_columns(pbn, expect):
    expect.text(pbn["renamed default"], "42703",
                "the default refuses names the file lacks, which position would have read (42703)")


def test_match_by_position(pbn, expect):
    expect.hash(*pbn["position"], "match_by => 'position' keeps the positional binding")


def test_unknown_match_by(pbn, expect):
    expect.text(pbn["bogus"], "22023", "an unknown match_by value raises 22023")


def test_untyped_field_id_literal(pbn, expect):
    expect.text(pbn["untyped ids"], 'invalid match_by value "{1,2}"',
                "an untyped field-id literal is refused as a match_by value")


# ---- case ----------------------------------------------------------------------

def test_unquoted_name_misses_mixed_case(pbn, expect):
    expect.text(pbn["unquoted"], "42703", "an unquoted name does not bind a mixed-case file column (42703)")


def test_quoted_name_binds_mixed_case(pbn, expect):
    expect.hash(*pbn["quoted"], "a quoted name binds the mixed-case file column")


def test_name_ci(pbn, expect):
    expect.hash(*pbn["name_ci"], "match_by => 'name_ci' binds an unquoted name to the mixed-case column")


def test_case_sensitive_tells_apart(pbn, expect):
    expect.hash(*pbn["case apart"], "case-sensitive binding tells apart two columns that differ only in case")


def test_name_ci_ambiguous(pbn, expect):
    expect.text(pbn["ci ambiguous"], "42702",
                "name_ci refuses a name two file columns share apart from case (42702)")


def test_two_declared_bind_one(pbn, expect):
    expect.text(pbn["ci twice"], "42701", "two declared columns that bind one file column raise 42701")


# ---- nested names ----------------------------------------------------------------

def test_premise_nested_schema(pbn, expect):
    expect.text(pbn["nst schema"],
                "s=composite (id integer, name text);id=integer;tags=text[];ab=composite (a integer, b integer)",
                "premise: parquet_schema lists the struct, the top-level id, the list and the second struct")


def test_top_level_name_not_struct_field(pbn, expect):
    expect.hash(*pbn["top id"], "a top-level name binds the top-level column, not a struct field of that name")


def test_composite_and_list_by_name(pbn, expect):
    expect.hash(*pbn["composite list"], "a composite and a list bind by name in another order")


def test_dotted_path_scalar(pbn, expect):
    expect.hash(*pbn["dotted"], "a dotted path binds one struct field as a scalar")


def test_composite_field_names(pbn, expect):
    expect.text(pbn["composite names"], "42804",
                "a composite whose field names differ from the struct's raises 42804")


def test_composite_and_path_one_leaf(pbn, expect):
    expect.text(pbn["composite and path"], "42701",
                "a composite and a dotted path that bind one leaf raise 42701")


# ---- a directory whose files add a column -----------------------------------------

def test_directory_shared_columns(pbn, expect):
    expect.hash(*pbn["dir"], "a directory whose files add a column reads the shared columns by name")


def test_directory_added_column(pbn, expect):
    expect.text("1" if pbn["dir missing"] == 'column "region" is not in the Parquet file' else "0", "1",
                "a directory read declaring the added column raises 42703 on the file that lacks it")


# ---- the foreign table ---------------------------------------------------------------

def test_fdw_swapped_names(pbn, expect):
    expect.hash(*pbn["fdw swap"], "a foreign table binds swapped same-type names by name")


def test_fdw_subset(pbn, expect):
    expect.hash(*pbn["fdw subset"], "a foreign table reads a subset in another order")


def test_fdw_predicate(pbn, expect):
    expect.hash(*pbn["fdw predicate"], "a predicate on a foreign table's by-name column returns the source's rows")


def test_fdw_explain(pbn, expect):
    expect.text(pbn["fdw explain"], "ColumnsRead:1,ColumnsTotal:2",
                "EXPLAIN reads one of a subset foreign table's two columns")


def test_fdw_position(pbn, expect):
    expect.hash(*pbn["fdw position"], "a foreign table with match_by 'position' binds by position")


def test_fdw_bogus_option(pbn, expect):
    expect.text(pbn["fdw bogus"], "HV024", "an unknown match_by option value is refused (HV024)")


# ---- import_parquet is unchanged -----------------------------------------------------

def test_import_still_positional(pbn, expect):
    expect.text(pbn["import"], pbn["import want"],
                "import_parquet still binds by position into differently named columns")


# ---- files pyarrow writes ------------------------------------------------------------

def test_pyarrow_premise(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: pyarrow wrote the duplicate name, the list of lists, the field ids and the dotted name") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.text(r["premise"], "a,a,b|list<element: list<element: int32>>|a:2,b:1|s.id,s.id",
                "premise: pyarrow wrote the duplicate name, the list of lists, the field ids and the dotted name")


def test_pyarrow_duplicate_name(request, expect):
    if expect.require_module("pyarrow.parquet", name="a declared name two file columns share raises 42702") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.text(r["dup"], "42702", "a declared name two file columns share raises 42702")


def test_pyarrow_duplicate_other_columns(request, expect):
    if expect.require_module("pyarrow.parquet", name="a file with a duplicate name still reads its other columns") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.hash(*r["dup other"], "a file with a duplicate name still reads its other columns")


def test_pyarrow_list_of_lists_undeclared(request, expect):
    if expect.require_module("pyarrow.parquet", name="an undeclared list of lists does not stop the other columns being read") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.hash(*r["ll skipped"], "an undeclared list of lists does not stop the other columns being read")


def test_pyarrow_list_of_lists_declared(request, expect):
    if expect.require_module("pyarrow.parquet", name="a declared list of lists is still refused (42804)") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.text(r["ll declared"], "42804", "a declared list of lists is still refused (42804)")


def test_pyarrow_field_ids_ignored_by_name(request, expect):
    if expect.require_module("pyarrow.parquet", name="by-name binding ignores field ids that disagree with the names") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.hash(*r["fid name"], "by-name binding ignores field ids that disagree with the names")


def test_pyarrow_field_id_binding(request, expect):
    if expect.require_module("pyarrow.parquet", name="read_parquet by field id still binds by id") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.hash(*r["fid id"], "read_parquet by field id still binds by id")


def test_pyarrow_fdw_field_ids(request, expect):
    if expect.require_module("pyarrow.parquet", name="a foreign table binds by name on a file with field ids") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.hash(*r["fid fdw"], "a foreign table binds by name on a file with field ids")


def test_pyarrow_dotted_name_ambiguous(request, expect):
    if expect.require_module("pyarrow.parquet", name="a top-level name and a nested path that spell the same raise 42702") is None:
        return
    r = request.getfixturevalue("pbn_pa")
    expect.text(r["dotted"], "42702", "a top-level name and a nested path that spell the same raise 42702")
