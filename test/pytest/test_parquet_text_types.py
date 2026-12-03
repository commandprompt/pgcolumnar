"""Parquet round trip of numeric, json and jsonb held as text (#2114). The pytest twin of
`test/parquet_text_types.sh`, every check by the shell's name.

export_parquet writes an unconstrained numeric, a numeric(p,s) with p above 38, json and
jsonb as UTF8 strings: a Parquet DECIMAL has no NaN, no infinity and at most 38 digits,
and Parquet has no type for jsonb. Before #2114 the reader had no rule that read a string
into those types, so import_parquet and read_parquet refused, with 42804, the file
export_parquet had just written. The reader now parses such a string with the target
type's input function, as a cast from text does, and applies a declared typmod afterwards.

Every comparison is an md5 of (id, column) rows against the SOURCE table, which never went
through the reader: an unconstrained numeric must come back exactly (NaN, both
infinities, a 300-digit scale, 40-digit integers, 1.50 not 1.5), json with its text
unchanged (whitespace and duplicate keys), jsonb equal, and a numeric[] too.

The pyarrow arms check the interop both ways. pyarrow runs as a subprocess, so this module
imports none of it; each of those tests declines by its own name without it, as the shell
skips them by name (#1215). The rest runs either way.

ON A PRIVATE DATABASE. The files live in `server_dir`.
"""
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_text_types"

SOURCE = r"""
CREATE TABLE src (id int, n numeric, nw numeric(50,20), np numeric(12,4),
    j json, jb jsonb, na numeric[]) USING pgcolumnar;
INSERT INTO src VALUES
 (1, 'NaN', NULL, NULL, '{"a":1,  "a":2}', '{"a":1, "a":2}', '{NaN,Infinity,-Infinity}'),
 (2, 'Infinity', 999999999999999999999999999999.99999999999999999999, 99999999.9999,
     E'\t[ 1 ,\n 2 ]  ', '[1, 2]', '{0}'),
 (3, '-Infinity', -999999999999999999999999999999.99999999999999999999, -99999999.9999,
     '"x"', '"x"', '{}'),
 (4, 0, 0, 0, 'null', 'null', NULL),
 (5, 1e-300, 1e-20, 0.0001, '{ }', '{}', '{1e-300}'),
 (6, 1234567890123456789012345678901234567890, 1.5, 1.5, E'{"k" : "\\u00e9 \\"q\\""}',
     E'{"k": "\\u00e9"}', '{1234567890123456789012345678901234567890}'),
 (7, -1234567890123456789012345678901234567890, -1.5, -1.5, '[]', '[]', '{-1.5,NULL}'),
 (8, 1.50, 1.50000000000000000000, 1.5000, ' {"b":2,"a":1} ', '{"b":2,"a":1}', '{1.50}'),
 (9, -0.000, 0.1, 0.1, '1e400', '1.0', '{-0.000}'),
 (10, NULL, NULL, NULL, NULL, NULL, NULL);
INSERT INTO src
SELECT g,
       CASE g % 4 WHEN 0 THEN (g * 7919 - 4000000)::numeric / 10::numeric ^ (g % 40)
                  WHEN 1 THEN g::numeric ^ 7 * 10::numeric ^ (g % 20)
                  WHEN 2 THEN round(1 / g::numeric, g % 60)
                  ELSE -(g::numeric * 1e-30) END,
       (g * 123456789.123456789)::numeric * 10::numeric ^ (g % 18),
       g * 1.2345,
       format(E'{"k" : %s,  "k":%s,\n "s":"%s"}', g, g + 1, repeat(' ', g % 5))::json,
       jsonb_build_object('g', g, 'arr', jsonb_build_array(g, 'x' || g, NULL), 'f', g / 7.0),
       ARRAY[g::numeric / 7, CASE WHEN g % 3 = 0 THEN 'NaN'::numeric END]
  FROM generate_series(1000, 3999) g;
UPDATE src SET n = NULL, nw = NULL, np = NULL, j = NULL, jb = NULL, na = NULL
 WHERE id >= 1000 AND id % 13 = 0;
"""

# the files pyarrow writes: a DECIMAL(38,10), a string tagged JSON, numbers as plain
# strings, and two row groups whose string min and max would, read as numbers, bound
# the first group below 15
WRITER = r'''
import sys, decimal, pyarrow as pa, pyarrow.parquet as pq
W = sys.argv[1]
D = decimal.Decimal
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3, 4], pa.int32()),
    "v": pa.array([D("1234567890123456789012345678.0123456789"), D("-0.0000000001"), D("0"), None],
                  pa.decimal128(38, 10))}), f"{W}/dec.parquet")
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3], pa.int32()),
    "j": pa.array(['{"b": [true, null], "a": 1}', ' {"z":1,  "z":2} ', None], pa.json_(pa.string()))}),
    f"{W}/jsontag.parquet")
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3, 4, 5], pa.int32()),
    "s": pa.array(["1.5", "NaN", "-Infinity", "1e-5", None], pa.string())}), f"{W}/strnum.parquet")
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3, 4, 5], pa.int32()),
    "n": pa.array(["1", "15", "2", "3", "4"], pa.string())}), f"{W}/groups.parquet", row_group_size=3)
pq.write_table(pa.table({"v": pa.array([b"12\x00junk"], pa.binary())}), f"{W}/nul.parquet")
pq.write_table(pa.table({"v": pa.array([b"1\xff2"], pa.binary())}), f"{W}/badutf8.parquet")
'''

# what pyarrow reports about those files and the export, one line per question
READER = r'''
import sys, hashlib, pyarrow.parquet as pq
W = sys.argv[1]
j = pq.ParquetFile(f"{W}/jsontag.parquet").schema.column(1)
d = pq.ParquetFile(f"{W}/dec.parquet").schema.column(1)
print(f"{j.converted_type}|{d.converted_type}({d.precision},{d.scale})")
md = pq.ParquetFile(f"{W}/groups.parquet").metadata
print(f"{md.num_row_groups}:" + ",".join(str(md.row_group(i).column(1).statistics.has_min_max)
                                          for i in range(md.num_row_groups)))
t = pq.read_table(f"{W}/src.parquet")
print(",".join(str(t.schema.field(c).type) for c in ("n", "nw", "j", "jb")))
t = t.sort_by("id")
for c in ("n", "j"):
    vals = ["NULL" if v is None else v for v in t.column(c).to_pylist()]
    print(hashlib.md5("\n".join(vals).encode()).hexdigest())
'''

RP = ("(SELECT * FROM pgcolumnar.read_parquet('{w}/src.parquet') AS t(id int, n numeric, "
      "nw numeric(50,20), np numeric(12,4), j json, jb jsonb, na numeric[])) r")

COLUMNS = ("n", "nw", "np", "j", "jb", "na")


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


@pytest.fixture(scope="module")
def ptt(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir / "ptt"
        w.mkdir(exist_ok=True)
        w.chmod(0o777)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {"dsn": dsn, "w": w}
        r["source setup"] = _run(dsn, SOURCE)
        r["source"] = _value(dsn, (
            "SELECT count(*) FILTER (WHERE n = 'NaN') || ',' || count(*) FILTER (WHERE n = 'Infinity') "
            "|| ',' || count(*) FILTER (WHERE n = '-Infinity') || ',' || count(*) FILTER (WHERE scale(n) = 300) "
            "|| ',' || count(*) FILTER (WHERE abs(n) = 1234567890123456789012345678901234567890) "
            "|| ',' || count(*) FILTER (WHERE n IS NULL) || ',' || count(*) FROM src"))
        r["export"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('src', '{w}/src.parquet')")
        r["schema"] = _value(dsn, "SELECT string_agg(column_name || '=' || data_type, ',') "
                                  f"FROM pgcolumnar.parquet_schema('{w}/src.parquet')")
        _run(dsn, "CREATE TABLE dst (LIKE src) USING pgcolumnar")
        r["import"] = _value(dsn, f"SELECT pgcolumnar.import_parquet('dst', '{w}/src.parquet')")
        rp = RP.format(w=w)
        for c in COLUMNS:
            r[f"src {c}"] = _set_hash(dsn, f"SELECT id, {c} FROM src")
            r[f"import {c}"] = _set_hash(dsn, f"SELECT id, {c} FROM dst")
            r[f"read {c}"] = _set_hash(dsn, f"SELECT id, {c} FROM {rp}")
        r["import specials"] = _value(dsn, "SELECT string_agg(n::text, ',' ORDER BY id) FROM dst "
                                           "WHERE id IN (1, 2, 3)")
        r["read specials"] = _value(dsn, f"SELECT string_agg(n::text, ',' ORDER BY id) FROM {rp} "
                                         "WHERE id IN (1, 2, 3)")
        _run(dsn, "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
        _run(dsn, "CREATE FOREIGN TABLE fsrc (id int, n numeric, nw numeric(50,20), np numeric(12,4), "
                  f"j json, jb jsonb, na numeric[]) SERVER pq OPTIONS (path '{w}/src.parquet')")
        r["fdw"] = _set_hash(dsn, "SELECT * FROM fsrc")
        r["src rows"] = _set_hash(dsn, "SELECT * FROM src")
        # a declared typmod, and text that is not a value of the type
        _run(dsn, "CREATE TABLE tx (id int, n numeric, t text) USING pgcolumnar")
        _run(dsn, "INSERT INTO tx VALUES (1, 1.005, 'abc'), (2, 2.5, '{'), (3, 123.45, '1')")
        _run(dsn, f"SELECT pgcolumnar.export_parquet('tx', '{w}/tx.parquet')")
        tx = f"pgcolumnar.read_parquet('{w}/tx.parquet')"
        r["typmod"] = _value(dsn, f"SELECT string_agg(n::text, ',' ORDER BY id) FROM {tx} "
                                  "AS t(id int, n numeric(6,2), t text)")
        r["overflow"] = _sqlstate(dsn, f"SELECT * FROM {tx} AS t(id int, n numeric(3,1), t text)")
        for ty in ("numeric", "jsonb", "json", "int"):
            r[f"bad {ty}"] = _sqlstate(dsn, f"SELECT * FROM {tx} AS t(id int, n text, t {ty})")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


@pytest.fixture(scope="module")
def ptt_pa(ptt):
    """The pyarrow arms' readings. Requested only after the test's require_module."""
    dsn, w = ptt["dsn"], ptt["w"]
    wr = subprocess.run([sys.executable, "-c", WRITER, str(w)], capture_output=True, text=True)
    for f in w.glob("*.parquet"):
        f.chmod(0o644)
    r = {"writer": wr.returncode}
    rd = subprocess.run([sys.executable, "-c", READER, str(w)], capture_output=True, text=True)
    lines = rd.stdout.splitlines() if rd.returncode == 0 else []
    fail = query_error((rd.stderr.strip().splitlines() or ["no output"])[-1])
    for i, key in enumerate(("tags", "groups", "export types", "pa n", "pa j")):
        r[key] = lines[i] if len(lines) > i else fail
    for c in ("n", "j"):
        r[f"src md5 {c}"] = _value(dsn, f"SELECT md5(string_agg(coalesce({c}::text, 'NULL'), chr(10) "
                                        "ORDER BY id)) FROM src")
    _run(dsn, "CREATE TABLE pdec (id int, v numeric) USING pgcolumnar")
    _run(dsn, f"SELECT pgcolumnar.import_parquet('pdec', '{w}/dec.parquet')")
    r["dec"] = _value(dsn, "SELECT string_agg(coalesce(v::text, 'null'), ',' ORDER BY id) FROM pdec")
    _run(dsn, "CREATE TABLE pjb (id int, j jsonb) USING pgcolumnar")
    _run(dsn, f"SELECT pgcolumnar.import_parquet('pjb', '{w}/jsontag.parquet')")
    r["jsonb"] = _value(dsn, "SELECT string_agg(coalesce(j::text, 'null'), '|' ORDER BY id) FROM pjb")
    r["json"] = _value(dsn, "SELECT string_agg(coalesce(j::text, 'null'), '|' ORDER BY id) "
                            f"FROM pgcolumnar.read_parquet('{w}/jsontag.parquet') AS t(id int, j json)")
    _run(dsn, "CREATE TABLE pnum (id int, s numeric) USING pgcolumnar")
    _run(dsn, f"SELECT pgcolumnar.import_parquet('pnum', '{w}/strnum.parquet')")
    r["strnum"] = _value(dsn, "SELECT string_agg(coalesce(s::text, 'null'), ',' ORDER BY id) FROM pnum")
    _run(dsn, f"CREATE FOREIGN TABLE fgroups (id int, n numeric) SERVER pq OPTIONS (path '{w}/groups.parquet')")
    # the encoding check (#1821) runs before the input function: 22021, as in text
    for tag in ("nul", "badutf8"):
        for ty in ("text", "numeric", "jsonb"):
            r[f"{tag} {ty}"] = _sqlstate(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/{tag}.parquet') "
                                              f"AS t(v {ty})")
    r["pushdown"] = _value(dsn, "SELECT string_agg(n::text, ',' ORDER BY id) FROM fgroups WHERE n > 10")
    return r


# ---- premises ----------------------------------------------------------------

def test_premise_the_source_holds_the_special_values(ptt, expect):
    expect.text(ptt["source"], "1,1,1,1,2,232,3010",
                "premise: the source holds NaN, both infinities, a 300-digit scale, 40-digit integers and NULLs")


def test_premise_export_writes_every_row(ptt, expect):
    expect.text(ptt["export"], "3010", "premise: export_parquet writes every source row")


def test_premise_parquet_schema_reports_text(ptt, expect):
    expect.text(ptt["schema"], "id=integer,n=text,nw=text,np=numeric(12,4),j=text,jb=text,na=text[]",
                "premise: parquet_schema reports the unconstrained numeric, numeric(50,20), json and jsonb "
                "columns as text")


# ---- import_parquet into (LIKE src) ------------------------------------------

def test_import_returns_every_row(ptt, expect):
    expect.text(ptt["import"], "3010", "import_parquet into (LIKE source) returns every row")


def test_import_unconstrained_numeric(ptt, expect):
    expect.hash(ptt["import n"], ptt["src n"], "import_parquet: unconstrained numeric equals the source")


def test_import_numeric_50_20(ptt, expect):
    expect.hash(ptt["import nw"], ptt["src nw"], "import_parquet: numeric(50,20) equals the source")


def test_import_numeric_12_4(ptt, expect):
    expect.hash(ptt["import np"], ptt["src np"], "import_parquet: numeric(12,4) equals the source")


def test_import_json(ptt, expect):
    expect.hash(ptt["import j"], ptt["src j"],
                "import_parquet: json keeps its text, whitespace and duplicate keys")


def test_import_jsonb(ptt, expect):
    expect.hash(ptt["import jb"], ptt["src jb"], "import_parquet: jsonb equals the source")


def test_import_numeric_array(ptt, expect):
    expect.hash(ptt["import na"], ptt["src na"], "import_parquet: numeric[] equals the source")


def test_import_specials(ptt, expect):
    expect.text(ptt["import specials"], "NaN,Infinity,-Infinity",
                "import_parquet: NaN and both infinities come back as themselves")


# ---- read_parquet AS t(...) --------------------------------------------------

def test_read_unconstrained_numeric(ptt, expect):
    expect.hash(ptt["read n"], ptt["src n"], "read_parquet: unconstrained numeric equals the source")


def test_read_numeric_50_20(ptt, expect):
    expect.hash(ptt["read nw"], ptt["src nw"], "read_parquet: numeric(50,20) equals the source")


def test_read_numeric_12_4(ptt, expect):
    expect.hash(ptt["read np"], ptt["src np"], "read_parquet: numeric(12,4) equals the source")


def test_read_json(ptt, expect):
    expect.hash(ptt["read j"], ptt["src j"],
                "read_parquet: json keeps its text, whitespace and duplicate keys")


def test_read_jsonb(ptt, expect):
    expect.hash(ptt["read jb"], ptt["src jb"], "read_parquet: jsonb equals the source")


def test_read_numeric_array(ptt, expect):
    expect.hash(ptt["read na"], ptt["src na"], "read_parquet: numeric[] equals the source")


def test_read_specials(ptt, expect):
    expect.text(ptt["read specials"], "NaN,Infinity,-Infinity",
                "read_parquet: NaN and both infinities come back as themselves")


def test_foreign_table_reads_the_source_rows(ptt, expect):
    expect.hash(ptt["fdw"], ptt["src rows"], "a foreign table over the export reads the same rows as the source")


# ---- a declared typmod, and text that is not a value of the type -------------

def test_typmod_rounds(ptt, expect):
    expect.text(ptt["typmod"], "1.01,2.50,123.45",
                "read_parquet rounds a text-held numeric to a declared numeric(6,2)")


def test_typmod_overflow(ptt, expect):
    expect.text(ptt["overflow"], "22003",
                "a text-held numeric too wide for a declared numeric(3,1) raises 22003")


def test_not_a_number(ptt, expect):
    expect.text(ptt["bad numeric"], "22P02", "text that is not a number raises 22P02 when read into numeric")


def test_not_json_into_jsonb(ptt, expect):
    expect.text(ptt["bad jsonb"], "22P02", "text that is not JSON raises 22P02 when read into jsonb")


def test_not_json_into_json(ptt, expect):
    expect.text(ptt["bad json"], "22P02", "text that is not JSON raises 22P02 when read into json")


def test_text_into_integer_still_refused(ptt, expect):
    expect.text(ptt["bad int"], "42804", "a text column is still refused for an integer target with 42804")


# ---- interop with pyarrow ----------------------------------------------------

def test_pyarrow_premise_tags(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: pyarrow tagged the JSON column JSON and the decimal column DECIMAL(38,10)") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["tags"], "JSON|DECIMAL(38,10)",
                "premise: pyarrow tagged the JSON column JSON and the decimal column DECIMAL(38,10)")


def test_pyarrow_decimal_into_numeric(request, expect):
    if expect.require_module("pyarrow.parquet", name="a pyarrow DECIMAL(38,10) column imports into unconstrained numeric") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["dec"], "1234567890123456789012345678.0123456789,-0.0000000001,0.0000000000,null",
                "a pyarrow DECIMAL(38,10) column imports into unconstrained numeric")


def test_pyarrow_json_into_jsonb(request, expect):
    if expect.require_module("pyarrow.parquet", name="a pyarrow string column tagged JSON imports into jsonb") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["jsonb"], '{"a": 1, "b": [true, null]}|{"z": 2}|null',
                "a pyarrow string column tagged JSON imports into jsonb")


def test_pyarrow_json_into_json(request, expect):
    if expect.require_module("pyarrow.parquet", name="a pyarrow string column tagged JSON reads into json with its text unchanged") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["json"], '{"b": [true, null], "a": 1}| {"z":1,  "z":2} |null',
                "a pyarrow string column tagged JSON reads into json with its text unchanged")


def test_pyarrow_string_into_numeric(request, expect):
    if expect.require_module("pyarrow.parquet", name="a pyarrow string column imports into unconstrained numeric") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["strnum"], "1.5,NaN,-Infinity,0.00001,null",
                "a pyarrow string column imports into unconstrained numeric")


def test_pyarrow_premise_groups(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: the pyarrow string file has two row groups with min and max statistics") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["groups"], "2:True,True",
                "premise: the pyarrow string file has two row groups with min and max statistics")


def test_pyarrow_predicate_on_text_numeric(request, expect):
    if expect.require_module("pyarrow.parquet", name="a predicate on a text-held numeric returns every matching row") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["pushdown"], "15", "a predicate on a text-held numeric returns every matching row")


def test_pyarrow_reads_export_as_strings(request, expect):
    if expect.require_module("pyarrow.parquet", name="pyarrow reads the exported numeric, json and jsonb columns as strings") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["export types"], "string,string,string,string",
                "pyarrow reads the exported numeric, json and jsonb columns as strings")


def test_pyarrow_reads_export_numeric_text(request, expect):
    if expect.require_module("pyarrow.parquet", name="pyarrow reads the exported unconstrained numeric as the source's text") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.hash(r["pa n"], r["src md5 n"], "pyarrow reads the exported unconstrained numeric as the source's text")


def test_pyarrow_reads_export_json_text(request, expect):
    if expect.require_module("pyarrow.parquet", name="pyarrow reads the exported json as the source's exact text") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.hash(r["pa j"], r["src md5 j"], "pyarrow reads the exported json as the source's exact text")


def test_pyarrow_premise_bad_cells_into_text(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: the NUL and invalid UTF-8 cells each raise 22021 when read into text") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(f"{r['nul text']},{r['badutf8 text']}", "22021,22021",
                "premise: the NUL and invalid UTF-8 cells each raise 22021 when read into text")


def test_pyarrow_nul_into_numeric(request, expect):
    if expect.require_module("pyarrow.parquet", name="a cell with an embedded NUL raises 22021 when read into numeric") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["nul numeric"], "22021", "a cell with an embedded NUL raises 22021 when read into numeric")


def test_pyarrow_nul_into_jsonb(request, expect):
    if expect.require_module("pyarrow.parquet", name="a cell with an embedded NUL raises 22021 when read into jsonb") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["nul jsonb"], "22021", "a cell with an embedded NUL raises 22021 when read into jsonb")


def test_pyarrow_bad_utf8_into_numeric(request, expect):
    if expect.require_module("pyarrow.parquet", name="a cell with an invalid UTF-8 sequence raises 22021 when read into numeric") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["badutf8 numeric"], "22021",
                "a cell with an invalid UTF-8 sequence raises 22021 when read into numeric")


def test_pyarrow_bad_utf8_into_jsonb(request, expect):
    if expect.require_module("pyarrow.parquet", name="a cell with an invalid UTF-8 sequence raises 22021 when read into jsonb") is None:
        return
    r = request.getfixturevalue("ptt_pa")
    expect.text(r["badutf8 jsonb"], "22021",
                "a cell with an invalid UTF-8 sequence raises 22021 when read into jsonb")
