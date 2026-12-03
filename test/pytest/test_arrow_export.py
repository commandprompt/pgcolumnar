"""pgcolumnar.export_arrow writes an Arrow IPC stream that pyarrow reads back equal to a
heap oracle (gap 27, piece 1). The pytest twin of `test/arrow_export.sh`, every check by
the shell's name (#1341).

A mixed-type columnar table (NULLs, integer boundaries, NaN and infinities, empty and
unicode text, bytea) copied from a heap table is exported across more than one record
batch, and every value must equal the heap's; an empty table writes a readable
schema-only stream; a heap table and an unsupported column type are refused, each by
its own message; and date, time, timestamps, uuid, numeric and json export to the
representation each maps to. A table with dropped columns exports its live columns,
and import_arrow loads into a table with a dropped column (#2076). A date, timestamp or
timestamptz infinity and a NaN in a numeric(p,s) column, which Arrow cannot represent,
are refused with 22008 or 0A000 rather than written as NULL, and the special values
Arrow can hold round-trip byte for byte through import_arrow and pyarrow (#2294).

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each test
asserts one reading, so one red cannot stop the next (#1339). The heap oracle is read
over the driver with the shell's own SQL expressions, not through the file. Each file
reading requires the oracle to hold the fixture's rows, so two empty sides cannot agree,
and the file's row count to equal the oracle's: rows are compared by id, so without it
a row written twice would collapse into one. The shell skips whole
without pyarrow, so every test declines by the shell's skip name first. The files live
in `server_dir`, because the backend writes them.
"""
import hashlib
import math
import os
import re
import struct

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_arrow_export"
COLS = ["id", "a", "b", "c", "d", "e", "f", "g", "h"]
DEFS = "id int, a int2, b int4, c int8, d float4, e float8, f bool, g text, h bytea"
BODY = r"""
  SELECT s AS id, (s%30000-15000)::int2, s*2, s::int8*1000,
         (s::float4/3), (s::float8/7), (s%2=0), 'r'||s,
         decode(lpad(to_hex(s),6,'0'),'hex')
  FROM generate_series(1,20000) s
  UNION ALL VALUES
   (100001, NULL::int2, NULL::int4, NULL::int8, NULL::float4, NULL::float8, NULL::bool, NULL::text, NULL::bytea),
   (100002, (-32768)::int2, (-2147483648)::int4, (-9223372036854775808)::int8, '-Infinity'::float4, 'NaN'::float8, false, ''::text, '\x'::bytea),
   (100003, (32767)::int2, (2147483647)::int4, (9223372036854775807)::int8, 'Infinity'::float4, (3.14)::float8, true, 'unicode q'::text, '\x00ff10'::bytea)
"""
# float4 widened to float8 so its value matches Arrow's, as the shell's COPY does
ORACLE = "SELECT id, a, b, c, (d::float8), e, f, g, encode(h,'hex') FROM t_heap ORDER BY id"
EXT_INSERT = """INSERT INTO t_ext_heap VALUES
  (1,'2021-03-04','12:34:56.789012','2021-03-04 12:34:56.789012',
     '2021-03-04 12:34:56.789012+00','11111111-2222-3333-4444-555555555555',
     12345.6789, 9999999999999999.1234, '{"a": 1}', '{"b": 2}'),
  (2,'1970-01-01','00:00:00','2000-01-01 00:00:00','2000-01-01 00:00:00+00',
     '00000000-0000-0000-0000-000000000000', -0.0001, -1234567890.5,
     '[1, 2, 3]', '[3, 2, 1]'),
  (3, NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL),
  (4,'5874897-12-31','23:59:59.999999','4714-11-24 00:00:00 BC',
     '1969-12-31 23:59:59.999999+00', 'ffffffff-ffff-ffff-ffff-ffffffffffff',
     -9999999999999999.9999, 'NaN', 'null', 'true')"""
EXT_ORACLE = """SELECT id,
    CASE WHEN dt IS NULL THEN NULL ELSE (dt - DATE '1970-01-01') END,
    CASE WHEN tm IS NULL THEN NULL ELSE (extract(epoch from tm)*1000000)::bigint END,
    CASE WHEN ts IS NULL THEN NULL ELSE (extract(epoch from ts)*1000000)::bigint END,
    CASE WHEN tz IS NULL THEN NULL ELSE (extract(epoch from tz)*1000000)::bigint END,
    CASE WHEN u IS NULL THEN NULL ELSE replace(u::text,'-','') END,
    CASE WHEN num IS NULL THEN NULL ELSE num::text END,
    CASE WHEN numun IS NULL THEN NULL ELSE numun::text END,
    j::text, jb::text
   FROM t_ext_heap ORDER BY id"""
BYTES_DIGEST = "SELECT string_agg(id || ':' || length(s) || ':' || md5(s), ' ' ORDER BY id) FROM ar_bytes"
TXT_DIGEST = ("SELECT string_agg(id || '|' || coalesce(n::text, 'NULL') || '|' || coalesce(array_to_string(a, ',', 'N'), 'NULL')"
              " || '|' || j::text || '|' || (c).x::text || '|' || (c).y, ' ' ORDER BY id) FROM ar_txt")
OVER_NAME = ("over 1 GiB of one column (2200 values of 500000 bytes) exports whole, "
             "in 5 record batches of at most 536 rows")
TS_RANGE_MSG = 'a value in column "%s" is out of range for an Arrow timestamp'
SCHEMA = "id:int32,a:int16,b:int32,c:int64,d:float,e:double,f:bool,g:string,h:binary"
EXT_SCHEMA = ("id:int32,dt:date32[day],tm:time64[us],ts:timestamp[us],tz:timestamp[us, tz=UTC],"
              "u:fixed_size_binary[16],num:decimal128(20, 4),numun:string,j:string,jb:string")


def _failed(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _value(dsn, sql):
    """-> the first column of the first row as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return _failed(exc)
    return "" if row is None or row[0] is None else str(row[0])


def _rows(dsn, sql):
    """-> every row as a tuple, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            return [tuple(r) for r in conn.execute(sql)]
    except psycopg.Error as exc:
        return _failed(exc)


def _run(dsn, sql):
    """Run one statement and swallow its failure, as the shell's psql_run does: a
    failed step shows up in the readings after it."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error:
        pass


def _refusal(dsn, sql, msg, sqlstate=None):
    """-> "refused" when `sql` fails with `msg` (and, when given, with `sqlstate`),
    "succeeded", or the other error, led by its SQLSTATE as the shell's verbose psql
    prints it."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        text = str(exc)
        if msg in text and (sqlstate is None or exc.sqlstate == sqlstate):
            return "refused"
        return f"other error: {exc.sqlstate}: {text.splitlines()[0] if text else type(exc).__name__}"
    return "succeeded"


def _detail(dsn, sql):
    """-> the DETAIL of the error `sql` raises, "succeeded", or "no detail"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return exc.diag.message_detail or "no detail"
    return "succeeded"


def _value_after(dsn, setup, sql):
    """-> `sql`'s first value after the `setup` statements on the same session, or the
    failure as a query_error(). A failed setup statement is passed over, as psql passes
    over a failed -c, so the reading is what `sql` did without it."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for st in setup:
                try:
                    conn.execute(st)
                except psycopg.Error:
                    pass
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return _failed(exc)
    return "" if row is None or row[0] is None else str(row[0])


@pytest.fixture(scope="module")
def ae(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        f = {k: server_dir / n for k, n in
             (("t", "t.arrows"), ("e", "e.arrows"), ("x", "x.arrows"), ("ext", "ext.arrows"))}
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        # make_pair and load_pair: generated once into heap, then copied to columnar
        _run(dsn, f"CREATE TABLE t_heap ({DEFS}) USING heap")
        _run(dsn, f"CREATE TABLE t_col ({DEFS}) USING pgcolumnar")
        _run(dsn, f"INSERT INTO t_heap {BODY}")
        _run(dsn, "INSERT INTO t_col SELECT * FROM t_heap")
        r = {"files": f, "rows": _value(dsn, f"SELECT pgcolumnar.export_arrow('t_col', '{f['t']}')"),
             "oracle": _rows(dsn, ORACLE)}
        _run(dsn, "CREATE TABLE t_empty (a int, b text) USING pgcolumnar")
        r["empty rows"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('t_empty', '{f['e']}')")
        r["non-columnar"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('t_heap', '{f['x']}')",
                                     "is not a columnar table")
        _run(dsn, "CREATE TABLE t_un (a int, p point) USING pgcolumnar")
        _run(dsn, "INSERT INTO t_un VALUES (1, '(1,2)')")
        r["unsupported"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('t_un', '{f['x']}')",
                                    "which columnar.export_arrow does not support")
        _run(dsn, "CREATE TABLE t_ext_heap (id int, dt date, tm time, ts timestamp, "
                  "tz timestamptz, u uuid, num numeric(20,4), numun numeric, j json, jb jsonb)")
        _run(dsn, "CREATE TABLE t_ext_col (LIKE t_ext_heap) USING pgcolumnar")
        _run(dsn, EXT_INSERT)
        _run(dsn, "INSERT INTO t_ext_col SELECT * FROM t_ext_heap")
        r["ext rows"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('t_ext_col', '{f['ext']}')")
        r["ext oracle"] = _rows(dsn, EXT_ORACLE)
        # #1811: record batches cut by bytes, shown at small scale under a lowered cap
        f["bytes"] = server_dir / "bytes.arrows"
        _run(dsn, "CREATE TABLE ar_bytes (id int, s text) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_bytes SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g")
        r["bytes rows"] = _value_after(dsn, ["SET pgcolumnar.export_group_bytes = 65536"],
                                       f"SELECT pgcolumnar.export_arrow('ar_bytes', '{f['bytes']}')")
        r["bytes digest"] = _value(dsn, BYTES_DIGEST)
        # #1843 review: the cut counts each row as written, not as stored
        for t, ddl, gen in (("ar_w4", "id int", "SELECT g FROM generate_series(1, 1000) g"),
                            ("ar_wnum", "n numeric", "SELECT 1e1000 FROM generate_series(1, 10)"),
                            ("ar_wlist", "a numeric[]", "SELECT ARRAY[1e300, 1e300, 1e300] FROM generate_series(1, 10)")):
            f[t] = server_dir / f"{t}.arrows"
            _run(dsn, f"CREATE TABLE {t} ({ddl}) USING pgcolumnar")
            _run(dsn, f"INSERT INTO {t} {gen}")
            r[f"{t} rows"] = _value_after(dsn, ["SET pgcolumnar.export_group_bytes = 1024"],
                                          f"SELECT pgcolumnar.export_arrow('{t}', '{f[t]}')")
        # #1843 review, second round: the incoming row's estimate counts every column shape
        _run(dsn, "CREATE TYPE ar_rec AS (t text)")
        for t, ddl, gen in (("ar_wst", "id int, r ar_rec", "SELECT g, ROW(repeat('x', 10000))::ar_rec FROM generate_series(1, 40) g"),
                            ("ar_wtl", "id int, a text[]", "SELECT g, ARRAY[repeat('x', 5000), repeat('y', 5000)] FROM generate_series(1, 40) g"),
                            ("ar_wil", "id int, a int[]", "SELECT g, array_fill(7, ARRAY[2000]) FROM generate_series(1, 40) g"),
                            ("ar_wbig", "s text", "SELECT repeat('z', 2000) FROM generate_series(1, 3)")):
            f[t] = server_dir / f"{t}.arrows"
            _run(dsn, f"CREATE TABLE {t} ({ddl}) USING pgcolumnar")
            _run(dsn, f"INSERT INTO {t} {gen}")
            cap = 1024 if t.endswith("_wbig") else 65536
            r[f"{t} rows"] = _value_after(dsn, [f"SET pgcolumnar.export_group_bytes = {cap}"],
                                          f"SELECT pgcolumnar.export_arrow('{t}', '{f[t]}')")
        # #1843 review: each kept numeric or jsonb text reaches its own value
        _run(dsn, "CREATE TYPE ar_tpair AS (x numeric, y text)")
        _run(dsn, "CREATE TABLE ar_txt (id int, n numeric, a numeric[], j jsonb, c ar_tpair) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_txt SELECT g, CASE WHEN g % 10 = 0 THEN NULL ELSE g::numeric / 7 END, "
                  "CASE WHEN g % 7 = 0 THEN NULL ELSE ARRAY[g::numeric / 3, NULL, g * 1e20] END, "
                  "jsonb_build_object('k', g, 'v', g::numeric / 9), ROW(g::numeric / 11, 't' || g)::ar_tpair "
                  "FROM generate_series(1, 300) g")
        f["txt"] = server_dir / "txt.arrows"
        r["txt rows"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_txt', '{f['txt']}')")
        r["txt digest"] = _value(dsn, TXT_DIGEST)
        # #2085: a timestamp past Arrow's int64 range is refused, not wrapped
        for k in ("tsover", "tzover", "tsedge"):
            f[k] = server_dir / f"{k}.arrows"
        _run(dsn, "CREATE TABLE ar_tsover (ts timestamp) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_tsover VALUES ('294247-01-10 04:00:54.775808')")
        _run(dsn, "CREATE TABLE ar_tzover (tz timestamptz) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_tzover VALUES ('294276-12-31 23:59:59.999999+00')")
        _run(dsn, "CREATE TABLE ar_tsedge (ts timestamp, tz timestamptz) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_tsedge VALUES ('294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00')")
        r["tsover"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('ar_tsover', '{f['tsover']}')",
                               TS_RANGE_MSG % "ts", "22008")
        r["tsover file"] = "present" if f["tsover"].exists() else "absent"
        r["tzover"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('ar_tzover', '{f['tzover']}')",
                               TS_RANGE_MSG % "tz", "22008")
        r["tsedge rows"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_tsedge', '{f['tsedge']}')")
        _run(dsn, "CREATE TABLE ar_tsback (ts timestamp, tz timestamptz) USING pgcolumnar")
        r["tsback rows"] = _value(dsn, f"SELECT pgcolumnar.import_arrow('ar_tsback', '{f['tsedge']}')")
        r["tsback values"] = _value(dsn, "SELECT string_agg(ts::text || ',' || (tz AT TIME ZONE 'UTC')::text, ' ')"
                                         " FROM ar_tsback")
        # a timestamp before 1970 is a negative Arrow value and must still export
        f["tspre"] = server_dir / "tspre.arrows"
        _run(dsn, "CREATE TABLE ar_tspre (ts timestamp, tz timestamptz) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_tspre VALUES ('1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00'),"
                  " ('4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC')")
        r["tspre rows"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_tspre', '{f['tspre']}')")
        # an array element and a composite field reach the same check; the error names the column
        _run(dsn, "CREATE TABLE ar_tsarr (tsarr timestamp[]) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_tsarr VALUES (ARRAY['2000-01-01', '294247-01-10 04:00:54.775808']::timestamp[])")
        _run(dsn, "CREATE TYPE ar_tsfield AS (t timestamp)")
        _run(dsn, "CREATE TABLE ar_tscomp (tscomp ar_tsfield) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_tscomp VALUES (ROW('294247-01-10 04:00:54.775808'))")
        r["tsarr"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('ar_tsarr', '{server_dir / 'tsarr.arrows'}')",
                              TS_RANGE_MSG % "tsarr", "22008")
        r["tscomp"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('ar_tscomp', '{server_dir / 'tscomp.arrows'}')",
                               TS_RANGE_MSG % "tscomp", "22008")
        # two levels deep, the parent's own name differs from the table column
        _run(dsn, "CREATE TYPE ar_tsrow AS (a int, ts timestamp)")
        _run(dsn, "CREATE TABLE ar_aoc (aoc ar_tsrow[]) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_aoc VALUES (ARRAY[ROW(1, '294247-01-10 04:00:54.775808')::ar_tsrow])")
        _run(dsn, "CREATE TYPE ar_tsarrrow AS (a int, tsa timestamp[])")
        _run(dsn, "CREATE TABLE ar_coa (coa ar_tsarrrow) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_coa VALUES (ROW(1, ARRAY['294247-01-10 04:00:54.775808'::timestamp]))")
        r["aoc"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('ar_aoc', '{server_dir / 'aoc.arrows'}')",
                            TS_RANGE_MSG % "aoc", "22008")
        r["coa"] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('ar_coa', '{server_dir / 'coa.arrows'}')",
                            TS_RANGE_MSG % "coa", "22008")
        # an in-range timestamp inside an array or a composite still exports
        f["tsnest"] = server_dir / "tsnest.arrows"
        _run(dsn, "CREATE TYPE ar_tspair AS (lo timestamp, hi timestamptz)")
        _run(dsn, "CREATE TABLE ar_tsnest (tsa timestamp[], tza timestamptz[], tsc ar_tspair) USING pgcolumnar")
        _run(dsn, "INSERT INTO ar_tsnest VALUES ("
                  "ARRAY['1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807']::timestamp[], "
                  "ARRAY['1969-12-31 23:59:59.999999+00', '294247-01-10 04:00:54.775807+00']::timestamptz[], "
                  "ROW('1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807+00')::ar_tspair)")
        r["tsnest rows"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_tsnest', '{f['tsnest']}')")
        # the refusal's DETAIL gives Arrow's last timestamp
        r["tsover detail"] = _detail(dsn, f"SELECT pgcolumnar.export_arrow('ar_tsover', '{f['tsover']}')")
        r["dsn"] = dsn
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _read(pa, path):
    return pa.ipc.open_stream(pa.OSFile(str(path), "rb")).read_all()


def _reading(fn, pa, *args):
    """-> fn(pa, *args), or the failure to read the file as a query_error()."""
    try:
        return fn(pa, *args)
    except (OSError, KeyError, IndexError, ValueError, TypeError, pa.ArrowException) as exc:
        # a missing or unreadable file, or a field it lacks, is a failed reading
        return query_error(f"{type(exc).__name__}: {exc}")


def _feq(x, y):
    if isinstance(x, float) or isinstance(y, float):
        if x is None or y is None:
            return x is y
        if math.isnan(x) and math.isnan(y):
            return True
        return x == y
    return x == y


def _values(pa, path, oracle):
    if isinstance(oracle, str):
        return oracle
    tbl = _read(pa, path)
    ad = tbl.to_pydict()
    ar = {ad["id"][i]: tuple(ad[c][i] for c in COLS) for i in range(tbl.num_rows)}
    pg = {r[0]: (r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7],
                 None if r[8] is None else bytes.fromhex(r[8])) for r in oracle}
    if len(pg) != 20003:  # with the load failed, both sides were empty and agreed
        return f"ORACLE {len(pg)} rows, not 20003"
    if tbl.num_rows != len(pg):
        return f"ROWS {tbl.num_rows} in the file, {len(pg)} in the oracle"
    ok = set(ar) == set(pg) and all(all(_feq(a, b) for a, b in zip(ar[k], pg[k])) for k in pg)
    return "MATCH" if ok else "MISMATCH"


def _schema(pa, path):
    return ",".join(f"{f.name}:{f.type}" for f in _read(pa, path).schema)


def _empty(pa, path):
    t = _read(pa, path)
    return f"{t.num_rows} {','.join(t.schema.names)}"


def _ext_values(pa, path, oracle):
    if isinstance(oracle, str):
        return oracle
    t = _read(pa, path)

    def col(n):
        return t.column(n)

    def i(n):
        return col(n).cast(pa.int64()).to_pylist()

    ids = col("id").to_pylist()
    dt = col("dt").cast(pa.int32()).to_pylist()  # date32 casts to int32, not int64
    tm, ts, tz = i("tm"), i("ts"), i("tz")
    u = [None if v is None else v.hex() for v in col("u").to_pylist()]
    num = [None if v is None else str(v) for v in col("num").to_pylist()]
    nun = [None if v is None else str(v) for v in col("numun").to_pylist()]
    j, jb = col("j").to_pylist(), col("jb").to_pylist()
    ar = {ids[k]: (ids[k], dt[k], tm[k], ts[k], tz[k], u[k], num[k], nun[k], j[k], jb[k])
          for k in range(t.num_rows)}
    pg = {r[0]: tuple(r) for r in oracle}
    if len(pg) != 4:
        return f"ORACLE {len(pg)} rows, not 4"
    if t.num_rows != len(pg):
        return f"ROWS {t.num_rows} in the file, {len(pg)} in the oracle"
    return "MATCH" if ar == pg else f"MISMATCH {ar!r} {pg!r}"


def test_export_arrow_reports_every_row(ae, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["rows"], "20003", "export_arrow rows written")


def test_arrow_values_match_the_heap_oracle(ae, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_reading(_values, pa, ae["files"]["t"], ae["oracle"]), "MATCH", "arrow values match heap oracle")


def test_the_arrow_schema_has_the_expected_types(ae, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_reading(_schema, pa, ae["files"]["t"]), SCHEMA, "arrow schema")


def test_an_empty_table_reports_no_rows(ae, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["empty rows"], "0", "empty export rows written")


def test_an_empty_table_writes_a_readable_stream(ae, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_reading(_empty, pa, ae["files"]["e"]), "0 a,b", "empty arrow readable")


def test_a_heap_table_is_refused(ae, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["non-columnar"], "refused", "reject non-columnar table")


def test_an_unsupported_column_type_is_refused(ae, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["unsupported"], "refused", "reject unsupported type")


def test_the_extended_export_reports_every_row(ae, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["ext rows"], "4", "extended export rows written")


def test_extended_values_match_the_heap_oracle(ae, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_reading(_ext_values, pa, ae["files"]["ext"], ae["ext oracle"]), "MATCH",
                "extended values match heap oracle")


def test_the_extended_schema_has_the_expected_types(ae, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_reading(_schema, pa, ae["files"]["ext"]), EXT_SCHEMA, "extended arrow schema")


def _batches(pa, path):
    """-> "rows|n1,n2,..." from the stream: the rows in each record batch."""
    with pa.OSFile(str(path), "rb") as fh:
        sizes = [b.num_rows for b in pa.ipc.open_stream(fh)]
    return f"{sum(sizes)}|" + ",".join(str(n) for n in sizes)


def _digest(pa, path):
    """-> "id:length:md5 ..." by id, as BYTES_DIGEST reads the table."""
    t = _read(pa, path).to_pydict()
    return " ".join(f"{i}:{len(v)}:{hashlib.md5(v.encode()).hexdigest()}" for i, v in sorted(zip(t["id"], t["s"])))


def test_a_record_batch_is_cut_at_the_byte_cap(ae, expect):
    """#1811: 40 rows that each buffer 10010 bytes, under a 65536-byte cap. The writer
    starts a new batch before a row that would pass the cap, so batches hold 6 rows."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{ae['bytes rows']}|{_reading(_batches, pa, ae['files']['bytes'])}", "40|40|6,6,6,6,6,6,4",
                "a record batch is cut at the byte cap: 40 rows of 10000 bytes under a 65536-byte cap make batches of 6,6,6,6,6,6,4")


def test_the_byte_cut_arrow_stream_reads_back_exactly(ae, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_reading(_digest, pa, ae["files"]["bytes"]), ae["bytes digest"],
                "and the byte-cut stream reads back every row exactly, by id, length and md5")


def test_over_1gib_of_one_column_exports_in_several_record_batches(ae, expect):
    """#1811's repro, opt-in as the shell's arm is: about 1.1 GB in the table and in the
    stream. Each row buffers 500010 bytes, so a 256 MiB batch holds 536 rows."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    if os.environ.get("PGC_RUN_OVER_1GB", "0") != "1":
        expect.cannot_run("UNMET_PRECONDITION",
                          "PGC_RUN_OVER_1GB is not 1; the arm needs several GB of memory and disk",
                          name=OVER_NAME)
        return
    dsn = ae["dsn"]
    path = ae["files"]["t"].parent / "huge.arrows"
    _run(dsn, "CREATE TABLE ar_huge (id int, s text) USING pgcolumnar")
    _run(dsn, "SELECT pgcolumnar.set_options('ar_huge', stripe_row_limit => 1000)")
    _run(dsn, "INSERT INTO ar_huge SELECT g, repeat('x', 500000) FROM generate_series(1, 2200) g")
    try:
        got = _value_after(dsn, ["SET statement_timeout = '900s'"],
                           f"SELECT pgcolumnar.export_arrow('ar_huge', '{path}')")
        expect.text(f"{got}|{_reading(_batches, pa, path)}", "2200|2200|536,536,536,536,56", OVER_NAME)
    finally:
        path.unlink(missing_ok=True)
        _run(dsn, "DROP TABLE ar_huge")


WIDE_NAME = "a row of 8200 numerics of 1e100000 (98 KB stored, 820 MB as text) after a 260 MB row exports whole, in 2 record batches of 1"


def _cut(fix, pa, table):
    return f"{fix[table + ' rows']}|{_reading(_batches, pa, fix['files'][table])}"


def test_a_record_batch_cut_counts_an_int4s_validity_byte(ae, expect):
    """#1843 review: an int4 buffers 4 bytes and a validity byte, so a 1024-byte batch
    holds 204 rows (1020 bytes), not 205."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_cut(ae, pa, "ar_w4"), "1000|1000|204,204,204,204,184",
                "the byte cut counts an int4's validity byte: 1000 int4 rows under a 1024-byte cap make batches of 204,204,204,204,184")


def test_a_record_batch_cut_counts_a_numerics_text_form(ae, expect):
    """#1843 review: 1e1000 stores in a few bytes but is written as 1001 digits."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_cut(ae, pa, "ar_wnum"), "10|10|1,1,1,1,1,1,1,1,1,1",
                "the byte cut counts a numeric's text form: 10 rows of 1e1000 under a 1024-byte cap make 10 batches of 1")


def test_a_record_batch_cut_counts_a_lists_elements_as_written(ae, expect):
    """#1843 review: three 1e300 elements are written as 301 digits each."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_cut(ae, pa, "ar_wlist"), "10|10|1,1,1,1,1,1,1,1,1,1",
                "the byte cut counts a list's elements as written: 10 rows of three 1e300 under a 1024-byte cap make 10 batches of 1")


def test_a_record_batch_cut_counts_a_composites_fields_as_written(ae, expect):
    """#1843 review, second round: a composite row counts its field as written, so a
    10 KB field cannot join a nearly full batch."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_cut(ae, pa, "ar_wst"), "40|40|6,6,6,6,6,6,4",
                "the byte cut counts a composite's fields as written: 40 rows of a 10000-byte text field under a 65536-byte cap make batches of 6,6,6,6,6,6,4")


def test_a_record_batch_cut_counts_a_text_lists_elements_as_written(ae, expect):
    """#1843 review, second round: a text[] row counts each element as written."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_cut(ae, pa, "ar_wtl"), "40|40|6,6,6,6,6,6,4",
                "the byte cut counts a text list's elements as written: 40 rows of two 5000-byte texts under a 65536-byte cap make batches of 6,6,6,6,6,6,4")


def test_a_record_batch_cut_counts_an_int_lists_elements_as_written(ae, expect):
    """#1843 review, second round: an int[] row counts each fixed-width element as written."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_cut(ae, pa, "ar_wil"), "40|40|6,6,6,6,6,6,4",
                "the byte cut counts an int list's elements as written: 40 rows of 2000 int4 under a 65536-byte cap make batches of 6,6,6,6,6,6,4")


def test_a_row_larger_than_the_byte_cap_goes_in_a_batch_of_its_own(ae, expect):
    """#1843 review: a row larger than the cap is written alone, with no empty batch
    before it."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_cut(ae, pa, "ar_wbig"), "3|3|1,1,1",
                "a row larger than the byte cap goes in a batch of its own: 3 rows of 2000 bytes under a 1024-byte cap make batches of 1,1,1")


def test_a_row_far_wider_as_written_than_stored_goes_in_a_batch_of_its_own(ae, expect):
    """#1843 review, opt-in as the shell's arm is. Row 1 holds 260 MB of text; row 2
    holds 8200 numerics of 1e100000, about 98 KB stored but 820 MB as text."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    if os.environ.get("PGC_RUN_OVER_1GB", "0") != "1":
        expect.cannot_run("UNMET_PRECONDITION",
                          "PGC_RUN_OVER_1GB is not 1; the arm needs several GB of memory and disk",
                          name=WIDE_NAME)
        return
    dsn = ae["dsn"]
    path = ae["files"]["t"].parent / "wide.arrows"
    _run(dsn, "CREATE TABLE ar_wide (id int, t text, n numeric[]) USING pgcolumnar")
    _run(dsn, "INSERT INTO ar_wide VALUES (1, repeat('a', 260000000), NULL)")
    _run(dsn, "INSERT INTO ar_wide SELECT 2, NULL, array_fill(1e100000::numeric, ARRAY[8200])")
    try:
        got = _value_after(dsn, ["SET statement_timeout = '900s'"],
                           f"SELECT pgcolumnar.export_arrow('ar_wide', '{path}')")
        expect.text(f"{got}|{_reading(_batches, pa, path)}", "2|2|1,1", WIDE_NAME)
    finally:
        path.unlink(missing_ok=True)
        _run(dsn, "DROP TABLE ar_wide")


def _texts(pa, path):
    """-> "id|n|a|j|x|y ..." by id, as TXT_DIGEST prints the table."""
    t = _read(pa, path).to_pydict()

    def arr(v):
        return "NULL" if v is None else ",".join("N" if e is None else e for e in v)
    return " ".join(f"{i}|{'NULL' if n is None else n}|{arr(a)}|{j}|{c['x']}|{c['y']}"
                    for i, n, a, j, c in sorted(zip(t["id"], t["n"], t["a"], t["j"], t["c"])))


def test_every_kept_text_reaches_its_own_value_in_the_stream(ae, expect):
    """#1843 review: the writer converts a numeric or jsonb once, while it counts the
    row, and keeps the text for the append. Scalars, list elements and a composite's
    field each get their own text."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{ae['txt rows']}|{_reading(_texts, pa, ae['files']['txt'])}", f"300|{ae['txt digest']}",
                "every numeric and jsonb text reaches its own value: 300 rows of numeric, numeric[], jsonb and a composite read back from the stream as PostgreSQL prints them")


def test_a_timestamp_past_arrows_range_is_refused(ae, expect):
    """#2085: Arrow stores a timestamp as int64 microseconds since 1970-01-01, so its
    last value is 294247-01-10 04:00:54.775807. One microsecond later used to wrap to
    a large negative number while the export reported success."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["tsover"], "refused",
                "a timestamp one microsecond past 294247-01-10 04:00:54.775807 is refused as out of range for Arrow, not written as a wrapped negative value (#2085)")


def test_a_refused_timestamp_export_leaves_no_file(ae, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["tsover file"], "absent", "and the refused timestamp export leaves no file at the target path")


def test_a_timestamptz_past_arrows_range_is_refused(ae, expect):
    """#2085: the latest timestamptz PostgreSQL holds wrapped the same way."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["tzover"], "refused",
                "a timestamptz of 294276-12-31 23:59:59.999999+00 is refused as out of range for Arrow, not written as a wrapped negative value (#2085)")


def _edge(pa, path):
    t = _read(pa, path)
    return ",".join(str(t.column(n).cast(pa.int64())[0].as_py()) for n in ("ts", "tz"))


def test_the_last_timestamp_arrow_holds_still_exports(ae, expect):
    """#2085: the range check must not refuse the last value that fits."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{ae['tsedge rows']}|{_reading(_edge, pa, ae['files']['tsedge'])}",
                "1|9223372036854775807,9223372036854775807",
                "the last timestamp Arrow can hold, 294247-01-10 04:00:54.775807, still exports as int64 9223372036854775807 in timestamp and timestamptz")


def test_the_last_timestamp_arrow_holds_imports_back_unchanged(ae, expect):
    """#2085: the issue asks that the last value that fits still exports and imports
    back unchanged."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{ae['tsback rows']}|{ae['tsback values']}",
                "1|294247-01-10 04:00:54.775807,294247-01-10 04:00:54.775807",
                "and that last timestamp imports back unchanged from the export, in timestamp and timestamptz (#2085)")


def _pre1970(pa, path):
    t = _read(pa, path)
    ts, tz = (t.column(n).cast(pa.int64()).to_pylist() for n in ("ts", "tz"))
    return " ".join(f"{a},{b}" for a, b in zip(ts, tz))


def test_a_timestamp_before_1970_still_exports(ae, expect):
    """#2085 review: Arrow stores a timestamp before 1970-01-01 as a negative number.
    The range check must refuse only a value past the top, not every negative one."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{ae['tspre rows']}|{_reading(_pre1970, pa, ae['files']['tspre'])}",
                "2|-1,-1 -210866803200000000,-210866803200000000",
                "a timestamp before 1970 still exports: 1969-12-31 23:59:59.999999 and 4714-11-24 00:00:00 BC read back as int64 -1 and -210866803200000000, in timestamp and timestamptz (#2085 review)")


def test_a_timestamp_array_element_past_arrows_range_names_the_column(ae, expect):
    """#2085: an array element reaches the same check. Arrow names the element "item";
    the error must name the table column."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["tsarr"], "refused",
                "a timestamp[] element past Arrow's range is refused, and the error names the table column, not the Arrow element (#2085)")


def test_a_timestamp_composite_field_past_arrows_range_names_the_column(ae, expect):
    """#2085: a composite field reaches the same check; the error names the column, not the field."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["tscomp"], "refused",
                "a timestamp field of a composite column past Arrow's range is refused, and the error names the table column, not the field (#2085)")


def test_a_timestamp_in_an_array_of_composites_past_arrows_range_names_the_column(ae, expect):
    """#2085 review: two levels deep, the struct inside the list is named "item", so a
    field that took its parent's own name would report "item", not the table column."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["aoc"], "refused",
                "a timestamp field of an array-of-composites column past Arrow's range is refused, and the error names the table column, not the Arrow element or the field (#2085 review)")


def test_a_timestamp_array_in_a_composite_past_arrows_range_names_the_column(ae, expect):
    """#2085 review: two levels deep, the list is a field named "tsa", so an element that
    took its parent's own name would report "tsa", not the table column."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["coa"], "refused",
                "a timestamp[] element inside a composite column past Arrow's range is refused, and the error names the table column, not the field (#2085 review)")


def _nested(pa, path):
    t = _read(pa, path)
    lists = [t.column(n).combine_chunks().flatten().cast(pa.int64()).to_pylist() for n in ("tsa", "tza")]
    tsc = t.column("tsc").combine_chunks()
    pair = [tsc.field(n).cast(pa.int64())[0].as_py() for n in ("lo", "hi")]
    return " ".join(",".join(str(v) for v in vals) for vals in lists + [pair])


def test_an_in_range_nested_timestamp_still_exports(ae, expect):
    """#2085 review: the range check must not refuse an in-range timestamp inside an
    array or a composite. The values sit next to both ends of the check."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{ae['tsnest rows']}|{_reading(_nested, pa, ae['files']['tsnest'])}",
                "1|-1,9223372036854775807 -1,9223372036854775807 -1,9223372036854775807",
                "an in-range timestamp inside an array or a composite still exports: 1969-12-31 23:59:59.999999 and 294247-01-10 04:00:54.775807 read back as int64 -1 and 9223372036854775807 from timestamp[], timestamptz[] and composite fields (#2085 review)")


def test_the_out_of_range_timestamp_error_gives_arrows_last_value(ae, expect):
    """#2085 review: the refusal's DETAIL tells the reader where Arrow's range ends."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(ae["tsover detail"],
                "Arrow stores a timestamp as 64-bit microseconds since 1970-01-01, so its last value is 294247-01-10 04:00:54.775807.",
                "and the out-of-range timestamp error's DETAIL gives Arrow's last timestamp, 294247-01-10 04:00:54.775807 (#2085 review)")


# ---- #2076: a table with dropped columns exports and imports its live columns ------
#
# A dropped column stays in the tuple descriptor, marked attisdropped, and export_arrow
# and import_arrow refused any such table. The table loses a middle column and its last
# column, with rows written before and after the drops. The stream must hold the live
# columns a, c, d, in order, and every row. import_arrow loads a stream of a, c, d,
# exported from a copy of the table with no dropped column, into a table that has one,
# so the import is tested whatever export_arrow does. The dropped column in ar_drop_in
# is text: import_arrow must set every slot to null before it fills the live ones, or
# the dropped slot keeps a stale pointer and the server crashes (#2143 review).
# export_arrow writes at most 16 columns, counted as live columns: a table with 16 live
# columns and 1 dropped column exports, and a table with 17 live columns is refused with
# SQLSTATE 0A000. The second review round (#2143) added: imports into tables whose
# first or last column is dropped, a table with 1 live column beside 60 dropped text
# columns, and the byte cut on a table with a dropped column before its text column.
# On its own database.
DROP_DB = "pgc_arrow_export_drop"
DROP_SETUP = (
    "CREATE TABLE ar_drop (a int, junk int, c text, d int8, tail text) USING pgcolumnar",
    "INSERT INTO ar_drop SELECT g, -g, CASE WHEN g % 9 = 0 THEN NULL ELSE 'v' || g END, g * 1000, 'x' "
    "FROM generate_series(1, 150) g",
    "ALTER TABLE ar_drop DROP COLUMN junk",
    "ALTER TABLE ar_drop DROP COLUMN tail",
    "INSERT INTO ar_drop SELECT g, 'w' || g, g * 1000 FROM generate_series(151, 200) g",
    "CREATE TABLE ar_nodrop USING pgcolumnar AS SELECT a, c, d FROM ar_drop",
    "CREATE TABLE ar_drop_in (a int, junk text, c text, d int8) USING pgcolumnar",
    "ALTER TABLE ar_drop_in DROP COLUMN junk",
    "CREATE TABLE ar_w16 (junk text, " + ", ".join(f"c{i} int" for i in range(1, 17)) + ") USING pgcolumnar",
    "ALTER TABLE ar_w16 DROP COLUMN junk",
    "INSERT INTO ar_w16 SELECT g, " + ", ".join(f"g + {i}" for i in range(2, 17)) + " FROM generate_series(1, 5) g",
    "CREATE TABLE ar_w17 (" + ", ".join(f"c{i} int" for i in range(1, 18)) + ") USING pgcolumnar",
    "INSERT INTO ar_w17 SELECT g, " + ", ".join(f"g + {i}" for i in range(2, 18)) + " FROM generate_series(1, 5) g",
    "CREATE TABLE ar_drop_last (a int, c text, d int8, junk text) USING pgcolumnar",
    "ALTER TABLE ar_drop_last DROP COLUMN junk",
    "CREATE TABLE ar_drop_first (junk text, a int, c text, d int8) USING pgcolumnar",
    "ALTER TABLE ar_drop_first DROP COLUMN junk",
    "CREATE TABLE ar_wdrop (a int" + "".join(f", x{i} text" for i in range(1, 61)) + ") USING pgcolumnar",
    "INSERT INTO ar_wdrop SELECT g" + "".join(f", 'x{i}-' || g" for i in range(1, 61)) + " FROM generate_series(1, 2000) g",
    "ALTER TABLE ar_wdrop " + ", ".join(f"DROP COLUMN x{i}" for i in range(1, 61)),
    "INSERT INTO ar_wdrop SELECT g FROM generate_series(2001, 4000) g",
    "CREATE TABLE ar_bdrop (id int, junk int, s text) USING pgcolumnar",
    "ALTER TABLE ar_bdrop DROP COLUMN junk",
    "INSERT INTO ar_bdrop SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g",
)
ONE_LIVE = ("SELECT 'a|' || count(*) || '|' || count(*) FILTER (WHERE a IS NULL) || '|' || "
            "md5(string_agg(a::text, ' ' ORDER BY a)) FROM {}")


def _state_refusal(dsn, sql):
    """-> "SQLSTATE: message" of the error `sql` raises, or "succeeded"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        text = str(exc)
        return f"{exc.sqlstate}: {text.splitlines()[0] if text else type(exc).__name__}"
    return "succeeded"


@pytest.fixture(scope="module")
def aed(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DROP_DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DROP_DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DROP_DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        for st in DROP_SETUP:
            _run(dsn, st)
        f = {"drop": server_dir / "drop.arrows", "nodrop": server_dir / "nodrop.arrows"}
        r = {"files": f, "oracle": _rows(dsn, "SELECT a, c, d FROM ar_drop ORDER BY a")}
        r["export"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_drop', '{f['drop']}')")
        _run(dsn, f"SELECT pgcolumnar.export_arrow('ar_nodrop', '{f['nodrop']}')")
        r["import"] = _value(dsn, f"SELECT pgcolumnar.import_arrow('ar_drop_in', '{f['nodrop']}')")
        r["imported"] = _rows(dsn, "SELECT a, c, d FROM ar_drop_in ORDER BY a")
        r["w16"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_w16', '{server_dir / 'w16.arrows'}')")
        r["w17"] = _state_refusal(dsn, f"SELECT pgcolumnar.export_arrow('ar_w17', '{server_dir / 'w17.arrows'}')")
        for t in ("ar_drop_last", "ar_drop_first"):
            r[f"{t} import"] = _value(dsn, f"SELECT pgcolumnar.import_arrow('{t}', '{f['nodrop']}')")
            r[f"{t} rows"] = _rows(dsn, f"SELECT a, c, d FROM {t} ORDER BY a")
        f["wdrop"] = server_dir / "wdrop.arrows"
        r["wdrop"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_wdrop', '{f['wdrop']}')")
        r["wdrop want"] = _value(dsn, ONE_LIVE.format("ar_wdrop"))
        f["bdrop"] = server_dir / "bdrop.arrows"
        r["bdrop"] = _value_after(dsn, ["SET pgcolumnar.export_group_bytes = 65536"],
                                  f"SELECT pgcolumnar.export_arrow('ar_bdrop', '{f['bdrop']}')")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DROP_DB} WITH (FORCE)")


def _live(pa, path, oracle):
    """-> "columns|rows|MATCH" for the stream at `path` against `oracle`."""
    if isinstance(oracle, str):
        return oracle
    if len(oracle) != 200:
        return f"the oracle holds {len(oracle)} rows, not the 200 the setup wrote"
    t = _read(pa, path)
    d = t.to_pydict()
    got = sorted(zip(d.get("a", []), d.get("c", []), d.get("d", [])))
    return f"{','.join(t.schema.names)}|{t.num_rows}|{'MATCH' if got == sorted(oracle) else 'MISMATCH'}"


def test_export_arrow_writes_the_live_columns_of_a_table_with_dropped_columns(aed, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{aed['export']}|{_reading(_live, pa, aed['files']['drop'], aed['oracle'])}",
                "200|a,c,d|200|MATCH",
                "export_arrow writes a table with a dropped middle and last column as its live columns a,c,d, every row")


def test_import_arrow_loads_into_a_table_with_a_dropped_column(aed, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    oracle, got = aed["oracle"], aed["imported"]
    if isinstance(oracle, str) or len(oracle) != 200:
        reading = f"premise: the source holds {oracle!r}, not 200 rows"
    elif isinstance(got, str):
        reading = got
    else:
        reading = f"{len(got)}|{'MATCH' if got == oracle else 'MISMATCH'}"
    expect.text(f"{aed['import']}|{reading}", "200|200|MATCH",
                "import_arrow loads a,c,d into a table with a dropped column, every row")


def test_export_arrow_writes_16_live_columns_beside_a_dropped_one(aed, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(aed["w16"], "5",
                "export_arrow writes a table with 16 live columns and 1 dropped column, every row")


def test_export_arrow_refuses_17_live_columns(aed, expect):
    """The refusal is checked by its SQLSTATE, 0A000 (feature not supported), as well
    as by its message."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(aed["w17"], "0A000: columnar.export_arrow supports at most 16 columns",
                "export_arrow refuses a table with 17 live columns")


def _imported(fix, table):
    """-> "rows|rows|MATCH" for the import into `table` against the source's rows."""
    oracle, got = fix["oracle"], fix[f"{table} rows"]
    if isinstance(oracle, str) or len(oracle) != 200:
        return f"{fix[table + ' import']}|premise: the source holds {oracle!r}, not 200 rows"
    if isinstance(got, str):
        return f"{fix[table + ' import']}|{got}"
    return f"{fix[table + ' import']}|{len(got)}|{'MATCH' if got == oracle else 'MISMATCH'}"


def test_import_arrow_loads_into_a_table_whose_last_column_is_dropped(aed, expect):
    """#2143 review, second round: the dropped text column is last, at an index past
    the live count, so a null fill bounded by the live count leaves its slot stale."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_imported(aed, "ar_drop_last"), "200|200|MATCH",
                "import_arrow loads a,c,d into a table whose last column is dropped, every row")


def test_import_arrow_loads_into_a_table_whose_first_column_is_dropped(aed, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_imported(aed, "ar_drop_first"), "200|200|MATCH",
                "import_arrow loads a,c,d into a table whose first column is dropped, every row")


def _one_live(pa, path):
    """-> "columns|rows|nulls|md5 of a, ascending", in the form ONE_LIVE reads the table."""
    t = _read(pa, path)
    a = t.column("a").to_pylist()
    s = " ".join(str(v) for v in sorted(v for v in a if v is not None))
    return f"{','.join(t.schema.names)}|{t.num_rows}|{sum(v is None for v in a)}|{hashlib.md5(s.encode()).hexdigest()}"


def test_export_arrow_writes_one_live_column_beside_60_dropped_ones(aed, expect):
    """#2143 review, second round: the reader fills one slot per attribute, so the row
    buffer is sized by every attribute. The values are compared, not only the count."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{aed['wdrop']}|{_reading(_one_live, pa, aed['files']['wdrop'])}", f"4000|{aed['wdrop want']}",
                "export_arrow writes the one live column of a table with 60 dropped text columns, every value")


def test_a_record_batch_cut_on_a_table_with_a_dropped_column(aed, expect):
    """#1811, #2143 review: each row is sized from its live values. A row sized from
    the slots by position reads the dropped slot in place of the 10000-byte text."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{aed['bdrop']}|{_reading(_batches, pa, aed['files']['bdrop'])}", "40|40|6,6,6,6,6,6,4",
                "a record batch is cut at the byte cap on a table with a dropped column before its text column: 40 rows of 10000 bytes make batches of 6,6,6,6,6,6,4")


# ---- #2294: a value Arrow cannot represent is refused, not written as NULL ---------
#
# Arrow's date32 and timestamp are plain counts of days and microseconds since
# 1970-01-01, with no infinity, and its decimal128 is a scaled integer with no NaN. The
# writer wrote date, timestamp and timestamptz +-infinity, and a NaN in a numeric(p,s)
# column, as NULL and reported success. Now the export fails, names the table column
# and the value, and leaves no file, as export_parquet does since #2078: 22008 for a
# datetime, as for #2085, and 0A000 for a decimal, as PostgreSQL's numeric to integer
# casts refuse NaN. A numeric(p,s) cannot hold +-Infinity at all, so NaN is the one
# decimal case. Each case is its own table, so one refusal cannot hide a missing other.
# What Arrow can hold must still round-trip byte for byte through import_arrow, and
# read exactly in pyarrow. On its own database.
NF_DB = "pgc_arrow_export_nf"
NF_CASES = (
    # key, table, column, value, message tail, SQLSTATE
    ("dpinf", "ar_nf_dpinf", "d", "infinity", "date", "22008"),
    ("dninf", "ar_nf_dninf", "d", "-infinity", "date", "22008"),
    ("tspinf", "ar_nf_tspinf", "ts", "infinity", "timestamp", "22008"),
    ("tsninf", "ar_nf_tsninf", "ts", "-infinity", "timestamp", "22008"),
    ("tzpinf", "ar_nf_tzpinf", "tz", "infinity", "timestamp", "22008"),
    ("tzninf", "ar_nf_tzninf", "tz", "-infinity", "timestamp", "22008"),
    ("nan", "ar_nf_nan", "n", "NaN", "decimal", "0A000"),
    ("darr", "ar_nf_darr", "da", "infinity", "date", "22008"),
    ("ncomp", "ar_nf_ncomp", "nc", "NaN", "decimal", "0A000"),
    ("aoc", "ar_nf_aoc", "w", "-infinity", "timestamp", "22008"),
)
NF_DETAIL = ("Arrow stores a date as a count of days since 1970-01-01, with no infinity.|"
             "Arrow stores a timestamp as a count of microseconds since 1970-01-01, with no infinity.|"
             "A numeric(10,2) column is written as an Arrow decimal128, which has no NaN or infinity.")
NF_HINT = ("Replace the value before the export, for example with NULL or a far-off date.|"
           "Replace the value before the export, for example with NULL or a far-off timestamp.|"
           "Replace the value before the export, or declare the column as unconstrained numeric, which is written as text.")
NF_SETUP = (
    "CREATE TABLE ar_nf_dpinf (id int, d date) USING pgcolumnar",
    "INSERT INTO ar_nf_dpinf VALUES (1, '2000-01-01'), (2, 'infinity')",
    "CREATE TABLE ar_nf_dninf (id int, d date) USING pgcolumnar",
    "INSERT INTO ar_nf_dninf VALUES (1, '2000-01-01'), (2, '-infinity')",
    "CREATE TABLE ar_nf_tspinf (id int, ts timestamp) USING pgcolumnar",
    "INSERT INTO ar_nf_tspinf VALUES (1, '2000-01-01'), (2, 'infinity')",
    "CREATE TABLE ar_nf_tsninf (id int, ts timestamp) USING pgcolumnar",
    "INSERT INTO ar_nf_tsninf VALUES (1, '2000-01-01'), (2, '-infinity')",
    "CREATE TABLE ar_nf_tzpinf (id int, tz timestamptz) USING pgcolumnar",
    "INSERT INTO ar_nf_tzpinf VALUES (1, '2000-01-01+00'), (2, 'infinity')",
    "CREATE TABLE ar_nf_tzninf (id int, tz timestamptz) USING pgcolumnar",
    "INSERT INTO ar_nf_tzninf VALUES (1, '2000-01-01+00'), (2, '-infinity')",
    "CREATE TABLE ar_nf_nan (id int, n numeric(10,2)) USING pgcolumnar",
    "INSERT INTO ar_nf_nan VALUES (1, 9.99), (2, 'NaN')",
    "CREATE TABLE ar_nf_darr (id int, da date[]) USING pgcolumnar",
    "INSERT INTO ar_nf_darr VALUES (1, ARRAY['2000-01-01', 'infinity']::date[])",
    "CREATE TYPE ar_nf_amount AS (amt numeric(12,3))",
    "CREATE TABLE ar_nf_ncomp (id int, nc ar_nf_amount) USING pgcolumnar",
    "INSERT INTO ar_nf_ncomp VALUES (1, ROW('NaN'))",
    "CREATE TYPE ar_nf_when AS (a int, at timestamptz)",
    "CREATE TABLE ar_nf_aoc (id int, w ar_nf_when[]) USING pgcolumnar",
    "INSERT INTO ar_nf_aoc VALUES (1, ARRAY[ROW(1, '2000-01-01+00'), ROW(2, '-infinity')]::ar_nf_when[])",
)
# The round trip: import_arrow reads an unconstrained numeric's text back into numeric,
# so the target has the source's columns; record_send is each row's binary form, so -0
# against 0 or a lost digit of scale shows.
NFRT_COLS = ("id int, d date, ts timestamp, tz timestamptz, n numeric(38,10), nu numeric,"
             " f4 float4, f8 float8, na numeric[], fa float8[], c ar_nf_amount")
NFRT_VALUES = (
    "(1, '4714-11-24 BC', '4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC',"
    " '9999999999999999999999999999.9999999999', 'NaN', 'NaN', 'NaN', '{NaN,Infinity}', '{NaN,-Infinity}',"
    " ROW(999999999.999)),"
    " (2, '5874897-12-31', '294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00',"
    " '-9999999999999999999999999999.9999999999', 'Infinity', 'Infinity', '-Infinity', '{-Infinity,1.5}',"
    " '{Infinity,-0}', ROW(-999999999.999)),"
    " (3, '1970-01-01', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00',"
    " '-0.0000000001', '-Infinity', '-0', '-0', NULL, NULL, ROW(NULL)),"
    " (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),"
    " (5, '2000-01-01', '2000-01-01', '2000-01-01+00', 0, '1.000000000000000000000000000000000000000000001',"
    " '1.4e-45', '4.9e-324', '{}', '{}', ROW(0.001))")
NFRT_ARROW = (
    "1 -2440588 -210866803200000000 -210866803200000000 9999999999999999999999999999.9999999999 NaN"
    " 7fc00000 7ff8000000000000 [NaN,Infinity] [7ff8000000000000,fff0000000000000] 999999999.999"
    " | 2 2145042905 9223372036854775807 9223372036854775807 -9999999999999999999999999999.9999999999 Infinity"
    " 7f800000 fff0000000000000 [-Infinity,1.5] [7ff0000000000000,8000000000000000] -999999999.999"
    " | 3 0 -1 -1 -1E-10 -Infinity 80000000 8000000000000000 - - -"
    " | 4 - - - - - - - - - -"
    " | 5 10957 946684800000000 946684800000000 0E-10 1.000000000000000000000000000000000000000000001"
    " 00000001 0000000000000001 [] [] 0.001")


def _nf_msg(col, value, kind):
    return f'columnar: a value in column "{col}" is {value}, which an Arrow {kind} cannot represent'


def _hint(dsn, sql):
    """-> the HINT of the error `sql` raises, "succeeded", or "no hint"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return exc.diag.message_hint or "no hint"
    return "succeeded"


def _nf_digest(dsn, table):
    return _value(dsn, f"SELECT md5(string_agg(encode(record_send(t), 'hex'), ',' ORDER BY id)) FROM {table} t")


@pytest.fixture(scope="module")
def aen(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {NF_DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {NF_DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=NF_DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        for st in NF_SETUP:
            _run(dsn, st)
        f = {"nfrt": server_dir / "nfrt.arrows"}
        r = {"files": f}
        for key, table, col, value, kind, code in NF_CASES:
            f[key] = server_dir / f"nf_{key}.arrows"
            r["export", key] = _refusal(dsn, f"SELECT pgcolumnar.export_arrow('{table}', '{f[key]}')",
                                        _nf_msg(col, value, kind), code)
        r["dpinf file"] = "present" if f["dpinf"].exists() else "absent"
        r["detail"] = "|".join(_detail(dsn, f"SELECT pgcolumnar.export_arrow('{t}', '{f[k]}')")
                               for k, t in (("dpinf", "ar_nf_dpinf"), ("tspinf", "ar_nf_tspinf"),
                                            ("nan", "ar_nf_nan")))
        r["hint"] = "|".join(_hint(dsn, f"SELECT pgcolumnar.export_arrow('{t}', '{f[k]}')")
                             for k, t in (("dninf", "ar_nf_dninf"), ("tzninf", "ar_nf_tzninf"),
                                          ("nan", "ar_nf_nan")))
        _run(dsn, f"CREATE TABLE ar_nfrt ({NFRT_COLS}) USING pgcolumnar")
        _run(dsn, f"INSERT INTO ar_nfrt VALUES {NFRT_VALUES}")
        _run(dsn, f"CREATE TABLE ar_nfrt_in ({NFRT_COLS}) USING pgcolumnar")
        r["rt src"] = _nf_digest(dsn, "ar_nfrt")
        r["rt src rows"] = _value(dsn, "SELECT count(*) FROM ar_nfrt")
        r["rt rows"] = _value(dsn, f"SELECT pgcolumnar.export_arrow('ar_nfrt', '{f['nfrt']}')")
        r["rt import"] = _value(dsn, f"SELECT pgcolumnar.import_arrow('ar_nfrt_in', '{f['nfrt']}')")
        r["rt imported"] = _nf_digest(dsn, "ar_nfrt_in")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {NF_DB} WITH (FORCE)")


NF_EXPORT_NAMES = (
    ("dpinf", "export_arrow refuses a date of infinity with 22008 and names the column and the value, not writing a NULL (#2294)"),
    ("dninf", "export_arrow refuses a date of -infinity with 22008 and names the column and the value, not writing a NULL (#2294)"),
    ("tspinf", "export_arrow refuses a timestamp of infinity with 22008 and names the column and the value, not writing a NULL (#2294)"),
    ("tsninf", "export_arrow refuses a timestamp of -infinity with 22008 and names the column and the value, not writing a NULL (#2294)"),
    ("tzpinf", "export_arrow refuses a timestamptz of infinity with 22008 and names the column and the value, not writing a NULL (#2294)"),
    ("tzninf", "export_arrow refuses a timestamptz of -infinity with 22008 and names the column and the value, not writing a NULL (#2294)"),
    ("nan", "export_arrow refuses a NaN in a numeric(10,2) column with 0A000 and names the column and the value, not writing a NULL (#2294)"),
    ("darr", "export_arrow refuses an infinite date[] element, and the error names the table column, not the Arrow element (#2294)"),
    ("ncomp", "export_arrow refuses a NaN in a numeric(12,3) field of a composite column, and the error names the table column, not the field (#2294)"),
    ("aoc", "export_arrow refuses a timestamptz of -infinity in a field of an array-of-composites column, and the error names the table column (#2294)"),
)


@pytest.mark.parametrize("key,name", NF_EXPORT_NAMES)
def test_export_arrow_refuses_a_value_arrow_cannot_represent(aen, expect, key, name):
    """#2294: each value used to be written as NULL while the export reported success.
    The refusal must carry its SQLSTATE and name the table column and the value."""
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(aen["export", key], "refused", name)


def test_a_refused_unrepresentable_arrow_export_leaves_no_file(aen, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(aen["dpinf file"], "absent", "and the refused Arrow date export leaves no file at the target path (#2294)")


def test_the_arrow_unrepresentable_value_refusals_say_what_arrow_stores(aen, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(aen["detail"], NF_DETAIL,
                "the Arrow refusals' DETAIL says what Arrow stores: days or microseconds since 1970-01-01 with no infinity, and a decimal128 with no NaN (#2294)")


def test_the_arrow_unrepresentable_value_refusals_say_how_to_proceed(aen, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(aen["hint"], NF_HINT,
                "and the Arrow refusals' HINT says to replace the value first, or for a decimal to declare the column unconstrained numeric (#2294)")


def test_the_arrow_round_trip_source_is_a_real_digest(aen, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    md5 = 1 if re.fullmatch(r"[0-9a-f]{32}", aen["rt src"]) else 0
    expect.text(f"{aen['rt src rows']}|{md5}", "5|1",
                "premise: the Arrow round-trip source holds 5 rows and its byte digest is an md5 (#2294)")


def test_import_arrow_loads_representable_special_values_byte_for_byte(aen, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(f"{aen['rt rows']}|{aen['rt import']}|{aen['rt imported']}", f"5|5|{aen['rt src']}",
                "export_arrow writes the special values Arrow can hold, and import_arrow loads them back byte for byte: float NaN, +-Infinity and -0, the first and last date and timestamp, numeric(38,10) extremes, and unconstrained numeric NaN and +-Infinity (#2294)")


def _nf_arrow(pa, path):
    t = _read(pa, path)

    def s(v):
        return "-" if v is None else str(v)

    def bits4(v):
        return "-" if v is None else struct.pack(">f", v).hex()

    def bits8(v):
        return "-" if v is None else struct.pack(">d", v).hex()

    out = []
    for k in range(t.num_rows):
        row = [s(t.column("id")[k].as_py()),
               s(t.column("d").cast(pa.int32())[k].as_py()),
               s(t.column("ts").cast(pa.int64())[k].as_py()),
               s(t.column("tz").cast(pa.int64())[k].as_py()),
               s(t.column("n")[k].as_py()), s(t.column("nu")[k].as_py()),
               bits4(t.column("f4")[k].as_py()), bits8(t.column("f8")[k].as_py())]
        na, fa, c = t.column("na")[k].as_py(), t.column("fa")[k].as_py(), t.column("c")[k].as_py()
        row.append("-" if na is None else "[" + ",".join(na) + "]")
        row.append("-" if fa is None else "[" + ",".join(bits8(v) for v in fa) + "]")
        row.append("-" if c is None else s(c["amt"]))
        out.append(" ".join(row))
    return " | ".join(out)


def test_pyarrow_reads_representable_arrow_special_values_exactly(aen, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Arrow export verification")
    if pa is None or expect.require_module("pyarrow.ipc", name="pyarrow not available; skipping Arrow export verification") is None:
        return
    expect.text(_reading(_nf_arrow, pa, aen["files"]["nfrt"]), NFRT_ARROW,
                "pyarrow reads each special value Arrow can hold in its exact physical form (#2294)")
