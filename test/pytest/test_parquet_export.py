"""pgcolumnar.export_parquet writes a Parquet file that pyarrow, and DuckDB where it is
installed, read back equal to a heap oracle (gap 27, piece 2). The pytest twin of
`test/parquet_export.sh`, every check by the shell's name (#1341).

A mixed-type columnar table (NULLs, integer boundaries, NaN and infinities, empty and
unicode text, bytea) copied from a heap table is exported across more than one row
group (80003 rows, over PARQUET_ROWGROUP_ROWS of 65536), and every value must equal the
heap's; DuckDB, a second and independent reader, must count the same rows and the same
non-null b. An empty table writes a readable schema-only file; a heap table and an
unsupported column type are refused, each by its own message; and date, time,
timestamps, uuid, numeric and json export to the representation each maps to. A table
with dropped columns exports its live columns through export_parquet,
parallel_export_parquet and tier_partition (#2076).
A timestamp past Parquet's int64 range is refused with SQLSTATE 22008 by
export_parquet, parallel_export_parquet and tier_partition alike, and the last value
that fits still exports (#2160). A date, timestamp or timestamptz infinity and a NaN in
a numeric(p,s) column, which Parquet cannot represent, are refused by all three with
22008 or 0A000 rather than written as NULL, and the special values Parquet can hold
round-trip byte for byte through each (#2078).

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each test
asserts one reading, so one red cannot stop the next (#1339). The heap oracle is read
over the driver with the shell's own SQL expressions, not through the file. Each file
reading requires the oracle and the file to hold the generator's ids, so two empty
sides cannot agree, and the file's row count to equal them: rows are compared by id,
so without it a row written twice would collapse into one. The shell skips whole
without pyarrow, so every test declines by the shell's skip name first. The shell
reads the file with the `duckdb` CLI where it is installed and skips those four checks
by name where it is not; here DuckDB is the `duckdb` Python package, pinned in
requirements-test.txt, and without it the same four tests decline by the same names.
CI sets PGC_REQUIRE=pyarrow,duckdb, which turns either decline into a failure. The
files live in `server_dir`, because the backend writes them. A failed query is a
`query_error()`.
"""
import hashlib
import math
import os
import re
import struct

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_export"
COLS = ["id", "a", "b", "c", "d", "e", "f", "g", "h"]
DEFS = "id int, a int2, b int4, c int8, d float4, e float8, f bool, g text, h bytea"
# > PARQUET_ROWGROUP_ROWS (65536) rows to force multiple row groups, plus explicit
# edge-case rows.
BODY = r"""
  SELECT s AS id, (s%30000-15000)::int2, s*2, s::int8*1000,
         (s::float4/3), (s::float8/7), (s%2=0), 'r'||s,
         decode(lpad(to_hex(s),6,'0'),'hex')
  FROM generate_series(1,80000) s
  UNION ALL VALUES
   (100001, NULL::int2, NULL::int4, NULL::int8, NULL::float4, NULL::float8, NULL::bool, NULL::text, NULL::bytea),
   (100002, (-32768)::int2, (-2147483648)::int4, (-9223372036854775808)::int8, '-Infinity'::float4, 'NaN'::float8, false, ''::text, '\x'::bytea),
   (100003, (32767)::int2, (2147483647)::int4, (9223372036854775807)::int8, 'Infinity'::float4, (3.14)::float8, true, 'unicode q'::text, '\x00ff10'::bytea)
"""
# The ids the generator wrote.
IDS = set(range(1, 80001)) | {100001, 100002, 100003}
# float4 widened to float8 so its value matches Parquet's, as the shell's COPY does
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
SCHEMA = "id:int32,a:int16,b:int32,c:int64,d:float,e:double,f:bool,g:string,h:binary"
EXT_TYPES = "date32[day]|time64[us]|fixed_size_binary[16]|decimal128(20, 4)"
BYTES_DIGEST = "SELECT string_agg(id || ':' || length(s) || ':' || md5(s), ' ' ORDER BY id) FROM pq_bytes"
TXT_DIGEST = ("SELECT string_agg(id || '|' || coalesce(n::text, 'NULL') || '|' || coalesce(array_to_string(a, ',', 'N'), 'NULL')"
              " || '|' || j::text || '|' || (c).x::text || '|' || (c).y, ' ' ORDER BY id) FROM pq_txt")
CAP_REFUSAL = '268435457 is outside the valid range for parameter "pgcolumnar.export_group_bytes" (1024 .. 268435456)'
OVER_NAME = ("over 1 GiB of one column (2200 values of 500000 bytes) exports whole, "
             "in 5 row groups of at most 536 rows")
NOT_COLUMNAR = "is not a columnar table"
UNSUPPORTED = 'column "p" has type point, which columnar parquet export does not support'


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


def _refusal(dsn, sql, msg):
    """-> "refused: MSG" when `sql` fails with `msg`, "succeeded", or the other error.
    Any error used to count, so a backend crash passed as the refusal."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        text = str(exc)
        return f"refused: {msg}" if msg in text else f"other error: {text.splitlines()[0] if text else type(exc).__name__}"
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


def _set_refusal(dsn, sql):
    """-> "accepted", or the message of the refusal, as the shell reads its ERROR line."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return _failed(exc) if not exc.diag.message_primary else exc.diag.message_primary
    return "accepted"


@pytest.fixture(scope="module")
def pqx(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        f = {k: server_dir / n for k, n in
             (("t", "t.parquet"), ("e", "e.parquet"), ("x", "x.parquet"), ("ext", "ext.parquet"))}
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        # make_pair and load_pair: generated once into heap, then copied to columnar
        _run(dsn, f"CREATE TABLE t_heap ({DEFS}) USING heap")
        _run(dsn, f"CREATE TABLE t_col ({DEFS}) USING pgcolumnar")
        _run(dsn, f"INSERT INTO t_heap {BODY}")
        _run(dsn, "INSERT INTO t_col SELECT * FROM t_heap")
        r = {"files": f, "rows": _value(dsn, f"SELECT pgcolumnar.export_parquet('t_col', '{f['t']}')"),
             "oracle": _rows(dsn, ORACLE)}
        _run(dsn, "CREATE TABLE t_empty (a int, b text) USING pgcolumnar")
        r["empty rows"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('t_empty', '{f['e']}')")
        r["non-columnar"] = _refusal(dsn, f"SELECT pgcolumnar.export_parquet('t_heap', '{f['x']}')",
                                     NOT_COLUMNAR)
        _run(dsn, "CREATE TABLE t_un (a int, p point) USING pgcolumnar")
        _run(dsn, "INSERT INTO t_un VALUES (1, '(1,2)')")
        r["unsupported"] = _refusal(dsn, f"SELECT pgcolumnar.export_parquet('t_un', '{f['x']}')",
                                    UNSUPPORTED)
        _run(dsn, "CREATE TABLE t_ext_heap (id int, dt date, tm time, ts timestamp, "
                  "tz timestamptz, u uuid, num numeric(20,4), numun numeric, j json, jb jsonb)")
        _run(dsn, "CREATE TABLE t_ext_col (LIKE t_ext_heap) USING pgcolumnar")
        _run(dsn, EXT_INSERT)
        _run(dsn, "INSERT INTO t_ext_col SELECT * FROM t_ext_heap")
        r["ext rows"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('t_ext_col', '{f['ext']}')")
        r["ext oracle"] = _rows(dsn, EXT_ORACLE)
        # #1811: row groups cut by bytes, shown at small scale under a lowered cap
        f["bytes"] = server_dir / "bytes.parquet"
        _run(dsn, "CREATE TABLE pq_bytes (id int, s text) USING pgcolumnar")
        _run(dsn, "INSERT INTO pq_bytes SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g")
        r["bytes rows"] = _value_after(dsn, ["SET pgcolumnar.export_group_bytes = 65536"],
                                       f"SELECT pgcolumnar.export_parquet('pq_bytes', '{f['bytes']}')")
        r["bytes digest"] = _value(dsn, BYTES_DIGEST)
        # #1843 review: the cut counts each row as written, not as stored
        for t, ddl, gen in (("pq_w4", "id int", "SELECT g FROM generate_series(1, 1000) g"),
                            ("pq_wnum", "n numeric", "SELECT 1e1000 FROM generate_series(1, 10)"),
                            ("pq_wlist", "a numeric[]", "SELECT ARRAY[1e300, 1e300, 1e300] FROM generate_series(1, 10)")):
            f[t] = server_dir / f"{t}.parquet"
            _run(dsn, f"CREATE TABLE {t} ({ddl}) USING pgcolumnar")
            _run(dsn, f"INSERT INTO {t} {gen}")
            r[f"{t} rows"] = _value_after(dsn, ["SET pgcolumnar.export_group_bytes = 1024"],
                                          f"SELECT pgcolumnar.export_parquet('{t}', '{f[t]}')")
        # #1843 review, second round: an int2 is written as a 4-byte INT32
        f["pq_w2"] = server_dir / "pq_w2.parquet"
        _run(dsn, "CREATE TABLE pq_w2 (id int2) USING pgcolumnar")
        _run(dsn, "INSERT INTO pq_w2 SELECT g FROM generate_series(1, 1000) g")
        r["pq_w2 rows"] = _value_after(dsn, ["SET pgcolumnar.export_group_bytes = 1024"],
                                       f"SELECT pgcolumnar.export_parquet('pq_w2', '{f['pq_w2']}')")
        # #1843 review, second round: the incoming row's estimate counts every column shape
        _run(dsn, "CREATE TYPE pq_rec AS (t text)")
        for t, ddl, gen in (("pq_wst", "id int, r pq_rec", "SELECT g, ROW(repeat('x', 10000))::pq_rec FROM generate_series(1, 40) g"),
                            ("pq_wtl", "id int, a text[]", "SELECT g, ARRAY[repeat('x', 5000), repeat('y', 5000)] FROM generate_series(1, 40) g"),
                            ("pq_wil", "id int, a int[]", "SELECT g, array_fill(7, ARRAY[2000]) FROM generate_series(1, 40) g"),
                            ("pq_wbig", "s text", "SELECT repeat('z', 2000) FROM generate_series(1, 3)")):
            f[t] = server_dir / f"{t}.parquet"
            _run(dsn, f"CREATE TABLE {t} ({ddl}) USING pgcolumnar")
            _run(dsn, f"INSERT INTO {t} {gen}")
            cap = 1024 if t.endswith("_wbig") else 65536
            r[f"{t} rows"] = _value_after(dsn, [f"SET pgcolumnar.export_group_bytes = {cap}"],
                                          f"SELECT pgcolumnar.export_parquet('{t}', '{f[t]}')")
        # #1843 review: each kept numeric or jsonb text reaches its own value
        _run(dsn, "CREATE TYPE pq_tpair AS (x numeric, y text)")
        _run(dsn, "CREATE TABLE pq_txt (id int, n numeric, a numeric[], j jsonb, c pq_tpair) USING pgcolumnar")
        _run(dsn, "INSERT INTO pq_txt SELECT g, CASE WHEN g % 10 = 0 THEN NULL ELSE g::numeric / 7 END, "
                  "CASE WHEN g % 7 = 0 THEN NULL ELSE ARRAY[g::numeric / 3, NULL, g * 1e20] END, "
                  "jsonb_build_object('k', g, 'v', g::numeric / 9), ROW(g::numeric / 11, 't' || g)::pq_tpair "
                  "FROM generate_series(1, 300) g")
        f["txt"] = server_dir / "txt.parquet"
        r["txt rows"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_txt', '{f['txt']}')")
        r["txt digest"] = _value(dsn, TXT_DIGEST)
        r["cap refusal"] = _set_refusal(dsn, "SET pgcolumnar.export_group_bytes = 268435457")
        r["dsn"] = dsn
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _read(pa, path):
    # pyarrow.parquet is a submodule: each caller has imported it through
    # require_module, which binds it on the package
    return pa.parquet.read_table(str(path))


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
    if tbl.schema.names != COLS:
        return "SCHEMA_NAMES_MISMATCH"
    ad = tbl.to_pydict()
    ar = {ad["id"][i]: tuple(ad[c][i] for c in COLS) for i in range(tbl.num_rows)}
    pg = {r[0]: (r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7],
                 None if r[8] is None else bytes.fromhex(r[8])) for r in oracle}
    # the generator's ids on both sides, so that two empty readings cannot agree, and
    # the file's own count, so that a row written twice cannot collapse into one
    if set(pg) != IDS or set(ar) != IDS or tbl.num_rows != len(IDS):
        return f"ROWS heap {len(pg)} parquet {tbl.num_rows}, not the generator's 80003"
    ok = all(all(_feq(a, b) for a, b in zip(ar[k], pg[k])) for k in pg)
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
    if set(pg) != {1, 2, 3, 4} or set(ar) != {1, 2, 3, 4} or t.num_rows != 4:
        return f"ROWS heap {sorted(pg)!r} parquet {ids!r}, not ids 1..4"
    return "MATCH" if ar == pg else f"MISMATCH {ar!r} {pg!r}"


def _ext_types(pa, path):
    d = {f.name: str(f.type) for f in _read(pa, path).schema}
    return f"{d['dt']}|{d['tm']}|{d['u']}|{d['num']}"


def _duckdb_value(db, sql):
    """-> the one value DuckDB answers `sql` with, or its failure as a query_error().

    `db` is the duckdb module that the test's require_module returned: a fixture or a
    module-level import could not decline by name. A connection of its own, in memory,
    so nothing outlives the reading."""
    try:
        con = db.connect()
        try:
            row = con.execute(sql).fetchone()
        finally:
            con.close()
    except db.Error as exc:
        return query_error(f"duckdb: {exc}")
    if row is None or row[0] is None:
        return query_error(f"duckdb answered no value to {sql!r}")
    return row[0]


def test_export_parquet_reports_every_row(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(pqx["rows"], "80003", "export_parquet rows written")


def test_parquet_values_match_the_heap_oracle(pqx, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_reading(_values, pa, pqx["files"]["t"], pqx["oracle"]), "MATCH",
                "parquet values match heap oracle")


def test_the_parquet_schema_has_the_expected_types(pqx, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_reading(_schema, pa, pqx["files"]["t"]), SCHEMA, "parquet schema")


def test_duckdb_counts_every_parquet_row(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    db = expect.require_module("duckdb", name="duckdb row count")
    if db is None:
        return
    expect.num(_duckdb_value(db, f"SELECT count(*) FROM read_parquet('{pqx['files']['t']}')"), 80003,
               "duckdb row count")


def test_duckdb_counts_the_generators_non_null_b(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    db = expect.require_module("duckdb", name="duckdb non-null count(b)")
    if db is None:
        return
    # 80000 generated rows plus the two edge rows with a b, from the generator: t_col is
    # the table under test, so its own count agreed with whatever it lost (#1341)
    expect.num(_duckdb_value(db, f"SELECT count(b) FROM read_parquet('{pqx['files']['t']}')"), 80002,
               "duckdb non-null count(b)")


def test_an_empty_table_exports_no_parquet_rows(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(pqx["empty rows"], "0", "empty export rows written")


def test_an_empty_table_writes_a_readable_parquet_file(pqx, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_reading(_empty, pa, pqx["files"]["e"]), "0 a,b", "empty parquet readable")


def test_parquet_export_refuses_a_heap_table(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(pqx["non-columnar"], f"refused: {NOT_COLUMNAR}", "reject non-columnar table")


def test_parquet_export_refuses_an_unsupported_type(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(pqx["unsupported"], f"refused: {UNSUPPORTED}", "reject unsupported type")


def test_the_extended_parquet_export_reports_every_row(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(pqx["ext rows"], "4", "extended export rows written")


def test_extended_parquet_values_match_the_heap_oracle(pqx, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_reading(_ext_values, pa, pqx["files"]["ext"], pqx["ext oracle"]), "MATCH",
                "extended values match heap oracle")


def test_the_extended_parquet_types_are_the_mapped_ones(pqx, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_reading(_ext_types, pa, pqx["files"]["ext"]), EXT_TYPES, "extended parquet types")


def test_duckdb_reads_the_parquet_decimal(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    db = expect.require_module("duckdb", name="duckdb reads decimal")
    if db is None:
        return
    # cast in DuckDB, so the reading is text as the CLI printed it
    expect.text(_duckdb_value(db, f"SELECT num::VARCHAR FROM read_parquet('{pqx['files']['ext']}') WHERE id=1"),
                "12345.6789", "duckdb reads decimal")


def test_duckdb_counts_every_extended_parquet_row(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    db = expect.require_module("duckdb", name="duckdb extended row count")
    if db is None:
        return
    expect.num(_duckdb_value(db, f"SELECT count(*) FROM read_parquet('{pqx['files']['ext']}')"), 4,
               "duckdb extended row count")


def _groups(pa, path):
    """-> "rows|n1,n2,..." from the file's footer: the rows in each row group."""
    md = pa.parquet.ParquetFile(str(path)).metadata
    return f"{md.num_rows}|" + ",".join(str(md.row_group(i).num_rows) for i in range(md.num_row_groups))


def _digest(pa, path):
    """-> "id:length:md5 ..." by id, as BYTES_DIGEST reads the table."""
    t = _read(pa, path).to_pydict()
    return " ".join(f"{i}:{len(v)}:{hashlib.md5(v.encode()).hexdigest()}" for i, v in sorted(zip(t["id"], t["s"])))


def test_a_row_group_is_cut_at_the_byte_cap(pqx, expect):
    """#1811: 40 rows that each buffer 10010 bytes, under a 65536-byte cap. The writer
    starts a new group before a row that would pass the cap, so groups hold 6 rows."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqx['bytes rows']}|{_reading(_groups, pa, pqx['files']['bytes'])}", "40|40|6,6,6,6,6,6,4",
                "a row group is cut at the byte cap: 40 rows of 10000 bytes under a 65536-byte cap make groups of 6,6,6,6,6,6,4")


def test_the_byte_cut_parquet_file_reads_back_exactly(pqx, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_reading(_digest, pa, pqx["files"]["bytes"]), pqx["bytes digest"],
                "and the byte-cut file reads back every row exactly, by id, length and md5")


def test_the_group_byte_cap_refuses_more_than_256_mib(pqx, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(pqx["cap refusal"], CAP_REFUSAL, "export_group_bytes refuses a value above its 256 MiB maximum")


def test_over_1gib_of_one_column_exports_in_several_row_groups(pqx, expect):
    """#1811's repro, opt-in as the shell's arm is: about 1.1 GB in the table and in the
    file. Each row buffers 500010 bytes, so a 256 MiB group holds 536 rows."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    if os.environ.get("PGC_RUN_OVER_1GB", "0") != "1":
        expect.cannot_run("UNMET_PRECONDITION",
                          "PGC_RUN_OVER_1GB is not 1; the arm needs several GB of memory and disk",
                          name=OVER_NAME)
        return
    dsn = pqx["dsn"]
    path = pqx["files"]["t"].parent / "huge.parquet"
    _run(dsn, "CREATE TABLE pq_huge (id int, s text) USING pgcolumnar")
    _run(dsn, "SELECT pgcolumnar.set_options('pq_huge', stripe_row_limit => 1000)")
    _run(dsn, "INSERT INTO pq_huge SELECT g, repeat('x', 500000) FROM generate_series(1, 2200) g")
    try:
        got = _value_after(dsn, ["SET statement_timeout = '900s'"],
                           f"SELECT pgcolumnar.export_parquet('pq_huge', '{path}')")
        expect.text(f"{got}|{_reading(_groups, pa, path)}", "2200|2200|536,536,536,536,56", OVER_NAME)
    finally:
        path.unlink(missing_ok=True)
        _run(dsn, "DROP TABLE pq_huge")


WIDE_NAME = "a row of 8200 numerics of 1e100000 (98 KB stored, 820 MB as text) after a 260 MB row exports whole, in 2 row groups of 1"


def _cut(fix, pa, table):
    return f"{fix[table + ' rows']}|{_reading(_groups, pa, fix['files'][table])}"


def test_a_row_group_cut_counts_an_int4s_level_byte(pqx, expect):
    """#1843 review: an int4 buffers 4 bytes and a level byte, so a 1024-byte group
    holds 204 rows (1020 bytes), not 205."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_w4"), "1000|1000|204,204,204,204,184",
                "the byte cut counts an int4's level byte: 1000 int4 rows under a 1024-byte cap make groups of 204,204,204,204,184")


def test_a_row_group_cut_counts_a_numerics_text_form(pqx, expect):
    """#1843 review: 1e1000 stores in a few bytes but is written as 1001 digits."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_wnum"), "10|10|1,1,1,1,1,1,1,1,1,1",
                "the byte cut counts a numeric's text form: 10 rows of 1e1000 under a 1024-byte cap make 10 groups of 1")


def test_a_row_group_cut_counts_a_lists_elements_as_written(pqx, expect):
    """#1843 review: three 1e300 elements are written as 301 digits each."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_wlist"), "10|10|1,1,1,1,1,1,1,1,1,1",
                "the byte cut counts a list's elements as written: 10 rows of three 1e300 under a 1024-byte cap make 10 groups of 1")


def test_a_row_group_cut_counts_an_int2_as_the_int32_it_is_written_as(pqx, expect):
    """#1843 review, second round: an int2 is written as a 4-byte INT32, so it
    buffers 4 bytes and a level byte, as an int4 does."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_w2"), "1000|1000|204,204,204,204,184",
                "the byte cut counts an int2 as the INT32 it is written as: 1000 int2 rows under a 1024-byte cap make groups of 204,204,204,204,184")


def test_a_row_group_cut_counts_a_composites_fields_as_written(pqx, expect):
    """#1843 review, second round: a composite row counts its field as written, so a
    10 KB field cannot join a nearly full group."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_wst"), "40|40|6,6,6,6,6,6,4",
                "the byte cut counts a composite's fields as written: 40 rows of a 10000-byte text field under a 65536-byte cap make groups of 6,6,6,6,6,6,4")


def test_a_row_group_cut_counts_a_text_lists_elements_as_written(pqx, expect):
    """#1843 review, second round: a text[] row counts each element as written."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_wtl"), "40|40|6,6,6,6,6,6,4",
                "the byte cut counts a text list's elements as written: 40 rows of two 5000-byte texts under a 65536-byte cap make groups of 6,6,6,6,6,6,4")


def test_a_row_group_cut_counts_an_int_lists_elements_as_written(pqx, expect):
    """#1843 review, second round: an int[] row counts each fixed-width element as written."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_wil"), "40|40|5,5,5,5,5,5,5,5",
                "the byte cut counts an int list's elements as written: 40 rows of 2000 int4 under a 65536-byte cap make groups of 5,5,5,5,5,5,5,5")


def test_a_row_larger_than_the_byte_cap_goes_in_a_group_of_its_own(pqx, expect):
    """#1843 review: a row larger than the cap is written alone, with no empty group
    before it."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(_cut(pqx, pa, "pq_wbig"), "3|3|1,1,1",
                "a row larger than the byte cap goes in a group of its own: 3 rows of 2000 bytes under a 1024-byte cap make groups of 1,1,1")


def test_a_row_far_wider_as_written_than_stored_goes_in_a_group_of_its_own(pqx, expect):
    """#1843 review, opt-in as the shell's arm is. Row 1 holds 260 MB of text; row 2
    holds 8200 numerics of 1e100000, about 98 KB stored but 820 MB as text."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    if os.environ.get("PGC_RUN_OVER_1GB", "0") != "1":
        expect.cannot_run("UNMET_PRECONDITION",
                          "PGC_RUN_OVER_1GB is not 1; the arm needs several GB of memory and disk",
                          name=WIDE_NAME)
        return
    dsn = pqx["dsn"]
    path = pqx["files"]["t"].parent / "wide.parquet"
    _run(dsn, "CREATE TABLE pq_wide (id int, t text, n numeric[]) USING pgcolumnar")
    _run(dsn, "INSERT INTO pq_wide VALUES (1, repeat('a', 260000000), NULL)")
    _run(dsn, "INSERT INTO pq_wide SELECT 2, NULL, array_fill(1e100000::numeric, ARRAY[8200])")
    try:
        got = _value_after(dsn, ["SET statement_timeout = '900s'"],
                           f"SELECT pgcolumnar.export_parquet('pq_wide', '{path}')")
        expect.text(f"{got}|{_reading(_groups, pa, path)}", "2|2|1,1", WIDE_NAME)
    finally:
        path.unlink(missing_ok=True)
        _run(dsn, "DROP TABLE pq_wide")


def _texts(pa, path):
    """-> "id|n|a|j|x|y ..." by id, as TXT_DIGEST prints the table."""
    t = _read(pa, path).to_pydict()

    def arr(v):
        return "NULL" if v is None else ",".join("N" if e is None else e for e in v)
    return " ".join(f"{i}|{'NULL' if n is None else n}|{arr(a)}|{j}|{c['x']}|{c['y']}"
                    for i, n, a, j, c in sorted(zip(t["id"], t["n"], t["a"], t["j"], t["c"])))


def test_every_kept_text_reaches_its_own_value_in_the_file(pqx, expect):
    """#1843 review: the writer converts a numeric or jsonb once, while it counts the
    row, and keeps the text for the append. Scalars, list elements and a composite's
    field each get their own text."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqx['txt rows']}|{_reading(_texts, pa, pqx['files']['txt'])}", f"300|{pqx['txt digest']}",
                "every numeric and jsonb text reaches its own value: 300 rows of numeric, numeric[], jsonb and a composite read back from the file as PostgreSQL prints them")


# ---- #2076: a table with dropped columns exports its live columns ------------------
#
# A dropped column stays in the tuple descriptor, marked attisdropped, and the writer
# refused any such table. The table loses a middle column and its last column, with rows
# written before and after the drops; each export must hold the live columns a, c, d, in
# order, and every row. The oracle is the table's rows read over the driver; the file is
# read with pyarrow. On its own database, so the fixture above is not disturbed. The
# second review round (#2143) added: a table with a dropped first column and three
# composites after the dropped columns, a table with 1 live column beside 60 dropped
# text columns, and the byte cut on a table with a dropped column before its text
# column.
DROP_DB = "pgc_parquet_export_drop"
DROP_SETUP = (
    "CREATE TABLE pq_drop (a int, junk int, c text, d int8, tail text) USING pgcolumnar",
    "INSERT INTO pq_drop SELECT g, -g, CASE WHEN g % 9 = 0 THEN NULL ELSE 'v' || g END, g * 1000, 'x' "
    "FROM generate_series(1, 150) g",
    "ALTER TABLE pq_drop DROP COLUMN junk",
    "ALTER TABLE pq_drop DROP COLUMN tail",
    "INSERT INTO pq_drop SELECT g, 'w' || g, g * 1000 FROM generate_series(151, 200) g",
    # a partition prepared on its own, given a column that is dropped to match the
    # parent, then attached
    "CREATE SERVER pq_drop_srv FOREIGN DATA WRAPPER pgcolumnar_parquet",
    "CREATE TABLE pq_dpar (id int, v text) PARTITION BY RANGE (id)",
    "CREATE TABLE pq_dpar1 (id int, junk int, v text) USING pgcolumnar",
    "ALTER TABLE pq_dpar1 DROP COLUMN junk",
    "ALTER TABLE pq_dpar ATTACH PARTITION pq_dpar1 FOR VALUES FROM (0) TO (100)",
    "CREATE TABLE pq_dpar2 PARTITION OF pq_dpar FOR VALUES FROM (100) TO (200) USING pgcolumnar",
    "INSERT INTO pq_dpar SELECT g, 'p' || g FROM generate_series(1, 150) g",
    # a dropped first column and composites after the dropped columns; each field
    # holds a * 100 + its number
    "CREATE TYPE pq_ten AS (" + ", ".join(f"f{i} int" for i in range(1, 21)) + ")",
    "CREATE TABLE pq_dcmp (junk text, a int, junk2 int, b text, t pq_ten, t2 pq_ten, t3 pq_ten) USING pgcolumnar",
    "INSERT INTO pq_dcmp SELECT 'j' || g, g, -g, 'b' || g, {t}, {t}, {t} FROM generate_series(1, 1500) g",
    "ALTER TABLE pq_dcmp DROP COLUMN junk",
    "ALTER TABLE pq_dcmp DROP COLUMN junk2",
    "INSERT INTO pq_dcmp SELECT g, 'b' || g, {t}, {t}, {t} FROM generate_series(1501, 3000) g",
    # 1 live column beside 60 dropped text columns
    "CREATE TABLE pq_wdrop (a int" + "".join(f", x{i} text" for i in range(1, 61)) + ") USING pgcolumnar",
    "INSERT INTO pq_wdrop SELECT g" + "".join(f", 'x{i}-' || g" for i in range(1, 61)) + " FROM generate_series(1, 2000) g",
    "ALTER TABLE pq_wdrop " + ", ".join(f"DROP COLUMN x{i}" for i in range(1, 61)),
    "INSERT INTO pq_wdrop SELECT g FROM generate_series(2001, 4000) g",
    # a dropped column before the wide text column, for the byte cut
    "CREATE TABLE pq_bdrop (id int, junk int, s text) USING pgcolumnar",
    "ALTER TABLE pq_bdrop DROP COLUMN junk",
    "INSERT INTO pq_bdrop SELECT g, repeat(chr(64 + g % 26), 10000) FROM generate_series(1, 40) g",
)
_TEN = "ROW(" + ", ".join(f"g * 100 + {i}" for i in range(1, 21)) + ")::pq_ten"
DROP_SETUP = tuple(st.replace("{t}", _TEN) for st in DROP_SETUP)
CMP_DIGEST = ("SELECT 'a,b,t,t2,t3|' || count(*) || '|' || md5(string_agg(a || ':' || b || ':' || (t).f1 || ':' || "
              "(t2).f10 || ':' || (t3).f20, ' ' ORDER BY a)) FROM pq_dcmp")
ONE_LIVE = ("SELECT 'a|' || count(*) || '|' || count(*) FILTER (WHERE a IS NULL) || '|' || "
            "md5(string_agg(a::text, ' ' ORDER BY a)) FROM pq_wdrop")
DROP_ORACLE = "SELECT a, c, d FROM pq_drop ORDER BY a"
DPAR_ORACLE = "SELECT id, v FROM pq_dpar ORDER BY id"


@pytest.fixture(scope="module")
def pqd(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DROP_DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DROP_DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DROP_DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        for st in DROP_SETUP:
            _run(dsn, st)
        f = {"serial": server_dir / "drop.parquet", "par": server_dir / "drop_par",
             "tier": server_dir / "dpar1.parquet"}
        r = {"files": f, "oracle": _rows(dsn, DROP_ORACLE), "dpar before": _rows(dsn, DPAR_ORACLE)}
        r["serial"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_drop', '{f['serial']}')")
        r["par"] = _value(dsn, f"SELECT pgcolumnar.parallel_export_parquet('pq_drop'::regclass, '{f['par']}', 2)")
        r["tier"] = _value(dsn, f"SELECT pgcolumnar.tier_partition('pq_dpar1', 'pq_drop_srv', '{f['tier']}')")
        r["dpar after"] = _rows(dsn, DPAR_ORACLE)
        f["cmp"], f["cmp par"] = server_dir / "dcmp.parquet", server_dir / "dcmp_par"
        r["cmp want"] = _value(dsn, CMP_DIGEST)
        r["cmp"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_dcmp', '{f['cmp']}')")
        r["cmp par"] = _value(dsn, f"SELECT pgcolumnar.parallel_export_parquet('pq_dcmp'::regclass, '{f['cmp par']}', 2)")
        f["wdrop"] = server_dir / "wdrop.parquet"
        r["wdrop want"] = _value(dsn, ONE_LIVE)
        r["wdrop"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_wdrop', '{f['wdrop']}')")
        f["bdrop"] = server_dir / "bdrop.parquet"
        r["bdrop"] = _value_after(dsn, ["SET pgcolumnar.export_group_bytes = 65536"],
                                  f"SELECT pgcolumnar.export_parquet('pq_bdrop', '{f['bdrop']}')")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DROP_DB} WITH (FORCE)")


def _live(pa, path, oracle):
    """-> "columns|rows|MATCH" for the file or directory at `path` against `oracle`."""
    if isinstance(oracle, str):
        return oracle
    t = _read(pa, path)
    d = t.to_pydict()
    got = sorted(zip(d.get("a", []), d.get("c", []), d.get("d", [])))
    want = sorted(oracle)
    if len(want) != 200:
        return f"the oracle holds {len(want)} rows, not the 200 the setup wrote"
    return f"{','.join(t.schema.names)}|{t.num_rows}|{'MATCH' if got == want else 'MISMATCH'}"


def test_export_parquet_writes_the_live_columns_of_a_table_with_dropped_columns(pqd, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqd['serial']}|{_reading(_live, pa, pqd['files']['serial'], pqd['oracle'])}",
                "200|a,c,d|200|MATCH",
                "export_parquet writes a table with a dropped middle and last column as its live columns a,c,d, every row")


def test_parallel_export_parquet_writes_the_live_columns_of_a_table_with_dropped_columns(pqd, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqd['par']}|{_reading(_live, pa, pqd['files']['par'], pqd['oracle'])}",
                "200|a,c,d|200|MATCH",
                "parallel_export_parquet writes a table with a dropped middle and last column as its live columns a,c,d, every row")


def test_tier_partition_moves_a_partition_with_a_dropped_column(pqd, expect):
    if expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    before, after = pqd["dpar before"], pqd["dpar after"]
    if isinstance(before, str) or len(before) != 150:
        got = f"{pqd['tier']}|premise: the parent held {before!r} before the move, not 150 rows"
    elif isinstance(after, str):
        got = f"{pqd['tier']}|{after}"
    else:
        got = f"{pqd['tier']}|{len(after)}|{'MATCH' if after == before else 'MISMATCH'}"
    expect.text(got, "99|150|MATCH",
                "tier_partition moves a partition with a dropped column, and the parent reads back every row")


def _cmp(pa, path):
    """-> "columns|rows|md5 of a:b:t.f1:t2.f10:t3.f20 ...", in the form CMP_DIGEST reads the table."""
    t = _read(pa, path)
    d = t.to_pydict()
    rows = sorted(zip(d["a"], d["b"], d["t"], d["t2"], d["t3"]), key=lambda r: r[0])
    s = " ".join(f"{a}:{b}:{x['f1']}:{y['f10']}:{z['f20']}" for a, b, x, y, z in rows)
    return f"{','.join(t.schema.names)}|{t.num_rows}|{hashlib.md5(s.encode()).hexdigest()}"


def test_export_parquet_writes_a_dropped_first_column_and_composites_after_it(pqd, expect):
    """#2143 review, second round: attribute 0 is dropped, and each composite's 20
    leaves are counted through the map of live attributes."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqd['cmp']}|{_reading(_cmp, pa, pqd['files']['cmp'])}", f"3000|{pqd['cmp want']}",
                "export_parquet writes a table with a dropped first column and composites after it as its live columns a,b,t,t2,t3, every row")


def test_parallel_export_parquet_writes_a_dropped_first_column_and_composites_after_it(pqd, expect):
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqd['cmp par']}|{_reading(_cmp, pa, pqd['files']['cmp par'])}", f"3000|{pqd['cmp want']}",
                "parallel_export_parquet writes a table with a dropped first column and composites after it as its live columns a,b,t,t2,t3, every row")


def _one_live(pa, path):
    """-> "columns|rows|nulls|md5 of a, ascending", in the form ONE_LIVE reads the table."""
    t = _read(pa, path)
    a = t.column("a").to_pylist()
    s = " ".join(str(v) for v in sorted(v for v in a if v is not None))
    return f"{','.join(t.schema.names)}|{t.num_rows}|{sum(v is None for v in a)}|{hashlib.md5(s.encode()).hexdigest()}"


def test_export_parquet_writes_one_live_column_beside_60_dropped_ones(pqd, expect):
    """#2143 review, second round: the reader fills one slot per attribute, so the row
    buffer is sized by every attribute. The values are compared, not only the count."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqd['wdrop']}|{_reading(_one_live, pa, pqd['files']['wdrop'])}", f"4000|{pqd['wdrop want']}",
                "export_parquet writes the one live column of a table with 60 dropped text columns, every value")


def test_a_row_group_cut_on_a_table_with_a_dropped_column(pqd, expect):
    """#1811, #2143 review: each row is sized from its live values. A row sized from
    the slots by position reads the dropped slot in place of the 10000-byte text."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return
    expect.text(f"{pqd['bdrop']}|{_reading(_groups, pa, pqd['files']['bdrop'])}", "40|40|6,6,6,6,6,6,4",
                "a row group is cut at the byte cap on a table with a dropped column before its text column: 40 rows of 10000 bytes make groups of 6,6,6,6,6,6,4")


# ---- #2160: a timestamp past Parquet's int64 range is refused, not wrapped --------
#
# Parquet stores a timestamp as int64 microseconds since 1970-01-01, so its last value
# is 294247-01-10 04:00:54.775807. PostgreSQL timestamps reach 294276-12-31. The writer
# added the epoch shift without an overflow check, so a later value wrapped to a large
# negative number while the export reported success. Now the export fails with SQLSTATE
# 22008, names the table column, and leaves no file. The Parquet twin of #2085. On its
# own database, so the fixtures above are not disturbed. parallel_export_parquet's
# workers and tier_partition write through the same encoder, and are checked too.
TS_DB = "pgc_parquet_export_ts"
TS_RANGE_MSG = 'columnar: a value in column "%s" is out of range for a Parquet timestamp'
TS_DETAIL = ("Parquet stores a timestamp as 64-bit microseconds since 1970-01-01, "
             "so its last value is 294247-01-10 04:00:54.775807.")
TS_SETUP = (
    "CREATE TABLE pq_tsover (ts timestamp) USING pgcolumnar",
    "INSERT INTO pq_tsover VALUES ('294247-01-10 04:00:54.775808')",
    "CREATE TABLE pq_tzover (tz timestamptz) USING pgcolumnar",
    "INSERT INTO pq_tzover VALUES ('294276-12-31 23:59:59.999999+00')",
    "CREATE TABLE pq_tsedge (ts timestamp, tz timestamptz) USING pgcolumnar",
    "INSERT INTO pq_tsedge VALUES ('294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00')",
    "CREATE TABLE pq_tspre (ts timestamp, tz timestamptz) USING pgcolumnar",
    "INSERT INTO pq_tspre VALUES ('1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00'),"
    " ('4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC')",
    "CREATE TABLE pq_tsarr (tsarr timestamp[]) USING pgcolumnar",
    "INSERT INTO pq_tsarr VALUES (ARRAY['2000-01-01', '294247-01-10 04:00:54.775808']::timestamp[])",
    "CREATE TYPE pq_tsfield AS (t timestamp)",
    "CREATE TABLE pq_tscomp (tscomp pq_tsfield) USING pgcolumnar",
    "INSERT INTO pq_tscomp VALUES (ROW('294247-01-10 04:00:54.775808'))",
    "CREATE TYPE pq_tspair AS (lo timestamp, hi timestamptz)",
    "CREATE TABLE pq_tsnest (tsa timestamp[], tza timestamptz[], tsc pq_tspair) USING pgcolumnar",
    "INSERT INTO pq_tsnest VALUES ("
    "ARRAY['1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807']::timestamp[], "
    "ARRAY['1969-12-31 23:59:59.999999+00', '294247-01-10 04:00:54.775807+00']::timestamptz[], "
    "ROW('1969-12-31 23:59:59.999999', '294247-01-10 04:00:54.775807+00')::pq_tspair)",
    "CREATE SERVER pq_ts_srv FOREIGN DATA WRAPPER pgcolumnar_parquet",
    "CREATE TABLE pq_tspar (id int, ts timestamp) PARTITION BY RANGE (id)",
    "CREATE TABLE pq_tspar1 PARTITION OF pq_tspar FOR VALUES FROM (0) TO (100) USING pgcolumnar",
    "INSERT INTO pq_tspar VALUES (1, '294247-01-10 04:00:54.775808')",
)


def _refusal_code(dsn, sql, msg, sqlstate):
    """-> "refused: SQLSTATE: MSG" when `sql` fails with `msg` and `sqlstate`,
    "succeeded", or the other error led by its SQLSTATE, as the shell reads it."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        text = str(exc)
        if msg in text and exc.sqlstate == sqlstate:
            return f"refused: {sqlstate}: {msg}"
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


@pytest.fixture(scope="module")
def pqt(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {TS_DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {TS_DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=TS_DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        for st in TS_SETUP:
            _run(dsn, st)
        f = {k: server_dir / f"{k}.parquet" for k in ("tsover", "tzover", "tsedge", "tspre", "tsarr",
                                                       "tscomp", "tsnest", "tstier")}
        f["tspar"] = server_dir / "tsover_par"
        r = {"files": f}
        r["tsover"] = _refusal_code(dsn, f"SELECT pgcolumnar.export_parquet('pq_tsover', '{f['tsover']}')",
                                    TS_RANGE_MSG % "ts", "22008")
        r["tsover file"] = "present" if f["tsover"].exists() else "absent"
        r["tzover"] = _refusal_code(dsn, f"SELECT pgcolumnar.export_parquet('pq_tzover', '{f['tzover']}')",
                                    TS_RANGE_MSG % "tz", "22008")
        r["tsedge rows"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_tsedge', '{f['tsedge']}')")
        r["tsedge back"] = _value(dsn, "SELECT ts::text || ',' || (tz AT TIME ZONE 'UTC')::text FROM "
                                       f"pgcolumnar.read_parquet('{f['tsedge']}') AS t(ts timestamp, tz timestamptz)")
        r["tspre rows"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_tspre', '{f['tspre']}')")
        r["tsarr"] = _refusal_code(dsn, f"SELECT pgcolumnar.export_parquet('pq_tsarr', '{f['tsarr']}')",
                                   TS_RANGE_MSG % "tsarr", "22008")
        r["tscomp"] = _refusal_code(dsn, f"SELECT pgcolumnar.export_parquet('pq_tscomp', '{f['tscomp']}')",
                                    TS_RANGE_MSG % "tscomp", "22008")
        r["tsnest rows"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_tsnest', '{f['tsnest']}')")
        r["tsover detail"] = _detail(dsn, f"SELECT pgcolumnar.export_parquet('pq_tsover', '{f['tsover']}')")
        r["tspar"] = _refusal_code(dsn, "SELECT pgcolumnar.parallel_export_parquet("
                                        f"'pq_tsover'::regclass, '{f['tspar']}', 2)",
                                   TS_RANGE_MSG % "ts", "22008")
        r["tspar files"] = str(len(list(f["tspar"].rglob("*.parquet*"))) if f["tspar"].exists() else 0)
        r["tstier"] = _refusal_code(dsn, f"SELECT pgcolumnar.tier_partition('pq_tspar1', 'pq_ts_srv', '{f['tstier']}')",
                                    TS_RANGE_MSG % "ts", "22008")
        r["tstier kind"] = _value(dsn, "SELECT c.relkind::text || ',' || a.amname FROM pg_class c "
                                       "JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'pq_tspar1'::regclass")
        r["tstier rows"] = _value(dsn, "SELECT ts::text FROM pq_tspar")
        r["tstier file"] = "present" if f["tstier"].exists() else "absent"
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {TS_DB} WITH (FORCE)")


def _need_pyarrow(expect):
    """-> pyarrow with pyarrow.parquet imported, or None after declining by the shell's skip name."""
    pa = expect.require_module("pyarrow", name="pyarrow not available; skipping Parquet export verification")
    if pa is None or expect.require_module("pyarrow.parquet", name="pyarrow not available; skipping Parquet export verification") is None:
        return None
    return pa


def test_a_timestamp_past_parquets_range_is_refused(pqt, expect):
    """#2160: one microsecond past Parquet's last timestamp used to wrap to a large
    negative number while the export reported success."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tsover"], f"refused: 22008: {TS_RANGE_MSG % 'ts'}",
                "a timestamp one microsecond past 294247-01-10 04:00:54.775807 is refused as out of range for Parquet, not written as a wrapped negative value (#2160)")


def test_a_refused_parquet_timestamp_export_leaves_no_file(pqt, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tsover file"], "absent",
                "and the refused Parquet timestamp export leaves no file at the target path (#2160)")


def test_a_timestamptz_past_parquets_range_is_refused(pqt, expect):
    """#2160: the latest timestamptz PostgreSQL holds wrapped the same way."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tzover"], f"refused: 22008: {TS_RANGE_MSG % 'tz'}",
                "a timestamptz of 294276-12-31 23:59:59.999999+00 is refused as out of range for Parquet, not written as a wrapped negative value (#2160)")


def _ts_edge(pa, path):
    t = _read(pa, path)
    return ",".join(str(t.column(n).cast(pa.int64())[0].as_py()) for n in ("ts", "tz"))


def test_the_last_timestamp_parquet_holds_still_exports(pqt, expect):
    """#2160: the range check must not refuse the last value that fits."""
    pa = _need_pyarrow(expect)
    if pa is None:
        return
    expect.text(f"{pqt['tsedge rows']}|{_reading(_ts_edge, pa, pqt['files']['tsedge'])}",
                "1|9223372036854775807,9223372036854775807",
                "the last timestamp Parquet can hold, 294247-01-10 04:00:54.775807, still exports as int64 9223372036854775807 in timestamp and timestamptz (#2160)")


def test_read_parquet_reads_the_last_timestamp_back_unchanged(pqt, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tsedge back"], "294247-01-10 04:00:54.775807,294247-01-10 04:00:54.775807",
                "and read_parquet reads that last timestamp back unchanged, in timestamp and timestamptz (#2160)")


def _ts_pre(pa, path):
    t = _read(pa, path)
    ts, tz = (t.column(n).cast(pa.int64()).to_pylist() for n in ("ts", "tz"))
    return " ".join(f"{a},{b}" for a, b in zip(ts, tz))


def test_a_timestamp_before_1970_still_exports_to_parquet(pqt, expect):
    """#2160: Parquet stores a timestamp before 1970-01-01 as a negative number. The
    range check must refuse only a value past the top, not every negative one."""
    pa = _need_pyarrow(expect)
    if pa is None:
        return
    expect.text(f"{pqt['tspre rows']}|{_reading(_ts_pre, pa, pqt['files']['tspre'])}",
                "2|-1,-1 -210866803200000000,-210866803200000000",
                "a timestamp before 1970 still exports to Parquet: 1969-12-31 23:59:59.999999 and 4714-11-24 00:00:00 BC read back as int64 -1 and -210866803200000000, in timestamp and timestamptz (#2160)")


def test_a_timestamp_array_element_past_parquets_range_names_the_column(pqt, expect):
    """#2160: Parquet names an array's leaf "element"; the error names the table column."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tsarr"], f"refused: 22008: {TS_RANGE_MSG % 'tsarr'}",
                "a timestamp[] element past Parquet's range is refused, and the error names the table column, not the Parquet element (#2160)")


def test_a_timestamp_composite_field_past_parquets_range_names_the_column(pqt, expect):
    """#2160: a composite's leaf is named after its field; the error names the table column."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tscomp"], f"refused: 22008: {TS_RANGE_MSG % 'tscomp'}",
                "a timestamp field of a composite column past Parquet's range is refused, and the error names the table column, not the field (#2160)")


def _ts_nested(pa, path):
    t = _read(pa, path)
    lists = [t.column(n).combine_chunks().flatten().cast(pa.int64()).to_pylist() for n in ("tsa", "tza")]
    tsc = t.column("tsc").combine_chunks()
    pair = [tsc.field(n).cast(pa.int64())[0].as_py() for n in ("lo", "hi")]
    return " ".join(",".join(str(v) for v in vals) for vals in lists + [pair])


def test_an_in_range_nested_timestamp_still_exports_to_parquet(pqt, expect):
    """#2160: the values sit next to both ends of the check, inside arrays and a composite."""
    pa = _need_pyarrow(expect)
    if pa is None:
        return
    expect.text(f"{pqt['tsnest rows']}|{_reading(_ts_nested, pa, pqt['files']['tsnest'])}",
                "1|-1,9223372036854775807 -1,9223372036854775807 -1,9223372036854775807",
                "an in-range timestamp inside an array or a composite still exports to Parquet: 1969-12-31 23:59:59.999999 and 294247-01-10 04:00:54.775807 read back as int64 -1 and 9223372036854775807 from timestamp[], timestamptz[] and composite fields (#2160)")


def test_the_out_of_range_parquet_timestamp_error_gives_parquets_last_value(pqt, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tsover detail"], TS_DETAIL,
                "and the out-of-range Parquet timestamp error's DETAIL gives Parquet's last timestamp, 294247-01-10 04:00:54.775807 (#2160)")


def test_parallel_export_parquet_refuses_a_timestamp_past_parquets_range(pqt, expect):
    """#2160: each worker writes its part through the same encoder."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tspar"], f"refused: 22008: {TS_RANGE_MSG % 'ts'}",
                "parallel_export_parquet refuses a timestamp past Parquet's range, and the error names the table column (#2160)")


def test_a_refused_parallel_export_leaves_no_part_file(pqt, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tspar files"], "0",
                "and the refused parallel export leaves no Parquet part file in its directory (#2160)")


def test_tier_partition_refuses_a_timestamp_past_parquets_range(pqt, expect):
    """#2160: tier_partition exports with export_parquet. On main it moved the
    partition, and the parent could no longer be read."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqt["tstier"], f"refused: 22008: {TS_RANGE_MSG % 'ts'}",
                "tier_partition refuses a partition holding a timestamp past Parquet's range, and the error names the table column (#2160)")


def test_a_refused_tier_partition_leaves_the_partition_in_place(pqt, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(f"{pqt['tstier kind']}|{pqt['tstier rows']}|{pqt['tstier file']}",
                "r,pgcolumnar|294247-01-10 04:00:54.775808|absent",
                "and the refused tier_partition leaves the partition in place: it is still a pgcolumnar table, the parent reads its timestamp back unchanged, and no file is left (#2160)")


# ---- #2078: a value Parquet cannot represent is refused, not written as NULL -------
#
# Parquet's DATE and TIMESTAMP are plain counts of days and microseconds since
# 1970-01-01, with no infinity, and its DECIMAL is a scaled integer with no NaN. The
# writer wrote date, timestamp and timestamptz +-infinity, and a NaN in a numeric(p,s)
# column, as NULL and reported success; tier_partition, which checks its move by row
# count only, committed with the values gone from the database and the file. Now the
# export fails, names the table column and the value, and leaves no file: 22008 for a
# datetime, as for #2160, and 0A000 for a decimal, as PostgreSQL's numeric to integer
# casts refuse NaN. A numeric(p,s) cannot hold +-Infinity at all, so NaN is the one
# decimal case. Each case is its own table, so one refusal cannot hide a missing other.
# What Parquet can hold must still round-trip byte for byte through every path. On its
# own database.
NF_DB = "pgc_parquet_export_nf"
NF_CASES = (
    # key, table, column, value, message tail, SQLSTATE
    ("dpinf", "pq_nf_dpinf", "d", "infinity", "date", "22008"),
    ("dninf", "pq_nf_dninf", "d", "-infinity", "date", "22008"),
    ("tspinf", "pq_nf_tspinf", "ts", "infinity", "timestamp", "22008"),
    ("tsninf", "pq_nf_tsninf", "ts", "-infinity", "timestamp", "22008"),
    ("tzpinf", "pq_nf_tzpinf", "tz", "infinity", "timestamp", "22008"),
    ("tzninf", "pq_nf_tzninf", "tz", "-infinity", "timestamp", "22008"),
    ("nan", "pq_nf_nan", "n", "NaN", "decimal", "0A000"),
)
NF_NESTED = (
    ("darr", "pq_nf_darr", "da", "infinity", "date", "22008"),
    ("ncomp", "pq_nf_ncomp", "nc", "NaN", "decimal", "0A000"),
)
NF_DETAIL = ("Parquet stores a date as a count of days since 1970-01-01, with no infinity.|"
             "Parquet stores a timestamp as a count of microseconds since 1970-01-01, with no infinity.|"
             "A numeric(10,2) column is written as a Parquet DECIMAL, which has no NaN or infinity.")
NF_HINT = ("Replace the value before the export, for example with NULL or a far-off date.|"
           "Replace the value before the export, for example with NULL or a far-off timestamp.|"
           "Replace the value before the export, or declare the column as unconstrained numeric, which is written as text.")
NF_SETUP = (
    "CREATE TABLE pq_nf_dpinf (id int, d date) USING pgcolumnar",
    "INSERT INTO pq_nf_dpinf VALUES (1, '2000-01-01'), (2, 'infinity')",
    "CREATE TABLE pq_nf_dninf (id int, d date) USING pgcolumnar",
    "INSERT INTO pq_nf_dninf VALUES (1, '2000-01-01'), (2, '-infinity')",
    "CREATE TABLE pq_nf_tspinf (id int, ts timestamp) USING pgcolumnar",
    "INSERT INTO pq_nf_tspinf VALUES (1, '2000-01-01'), (2, 'infinity')",
    "CREATE TABLE pq_nf_tsninf (id int, ts timestamp) USING pgcolumnar",
    "INSERT INTO pq_nf_tsninf VALUES (1, '2000-01-01'), (2, '-infinity')",
    "CREATE TABLE pq_nf_tzpinf (id int, tz timestamptz) USING pgcolumnar",
    "INSERT INTO pq_nf_tzpinf VALUES (1, '2000-01-01+00'), (2, 'infinity')",
    "CREATE TABLE pq_nf_tzninf (id int, tz timestamptz) USING pgcolumnar",
    "INSERT INTO pq_nf_tzninf VALUES (1, '2000-01-01+00'), (2, '-infinity')",
    "CREATE TABLE pq_nf_nan (id int, n numeric(10,2)) USING pgcolumnar",
    "INSERT INTO pq_nf_nan VALUES (1, 9.99), (2, 'NaN')",
    "CREATE TABLE pq_nf_darr (id int, da date[]) USING pgcolumnar",
    "INSERT INTO pq_nf_darr VALUES (1, ARRAY['2000-01-01', 'infinity']::date[])",
    "CREATE TYPE pq_nf_amount AS (amt numeric(12,3))",
    "CREATE TABLE pq_nf_ncomp (id int, nc pq_nf_amount) USING pgcolumnar",
    "INSERT INTO pq_nf_ncomp VALUES (1, ROW('NaN'))",
    "CREATE SERVER pq_nf_srv FOREIGN DATA WRAPPER pgcolumnar_parquet",
    "CREATE TABLE pq_nft (k int, d date, ts timestamp, tz timestamptz, n numeric(10,2)) PARTITION BY RANGE (k)",
    *(f"CREATE TABLE pq_nft{i} PARTITION OF pq_nft FOR VALUES FROM ({i * 10}) TO ({i * 10 + 10}) USING pgcolumnar"
      for i in range(1, 8)),
    "INSERT INTO pq_nft SELECT k * 10 + 1, '2000-01-01', '2000-01-01', '2000-01-01+00', 1.25 FROM generate_series(1, 7) k",
    "INSERT INTO pq_nft (k, d) VALUES (12, 'infinity'), (22, '-infinity')",
    "INSERT INTO pq_nft (k, ts) VALUES (32, 'infinity'), (42, '-infinity')",
    "INSERT INTO pq_nft (k, tz) VALUES (52, 'infinity'), (62, '-infinity')",
    "INSERT INTO pq_nft (k, n) VALUES (72, 'NaN')",
    "CREATE TABLE pq_nfnn (k int, until date NOT NULL) PARTITION BY RANGE (k)",
    "CREATE TABLE pq_nfnn1 PARTITION OF pq_nfnn FOR VALUES FROM (0) TO (10) USING pgcolumnar",
    "INSERT INTO pq_nfnn VALUES (1, 'infinity'), (2, '2030-01-01')",
)
NFT_DIGEST = ("SELECT string_agg(k || ':' || coalesce(d::text, '-') || ',' || coalesce(ts::text, '-') || ','"
              " || coalesce(tz::text, '-') || ',' || coalesce(n::text, '-'), ' ' ORDER BY k) FROM pq_nft")
NFT_PREMISE = ("SELECT concat(count(*) FILTER (WHERE d = 'infinity'), count(*) FILTER (WHERE d = '-infinity'),"
               " count(*) FILTER (WHERE ts = 'infinity'), count(*) FILTER (WHERE ts = '-infinity'),"
               " count(*) FILTER (WHERE tz = 'infinity'), count(*) FILTER (WHERE tz = '-infinity'),"
               " count(*) FILTER (WHERE n = 'NaN'), '|', count(*)) FROM pq_nft")
# The round trip. read_parquet and import_parquet read an unconstrained numeric back as
# text, so the digest casts it back; record_send is each row's binary form, so -0
# against 0 or a lost digit of scale shows.
NFRT_COLS = ("id int, d date, ts timestamp, tz timestamptz, n numeric(38,10), nu numeric,"
             " f4 float4, f8 float8, na numeric[], fa float8[]")
NFRT_READ = ("id int, d date, ts timestamp, tz timestamptz, n numeric(38,10), nu text,"
             " f4 float4, f8 float8, na text[], fa float8[]")
NFRT_ROW = "ROW(id, d, ts, tz, n, nu::numeric, f4, f8, na::numeric[], fa)"
NFRT_VALUES = (
    "(1, '4714-11-24 BC', '4714-11-24 00:00:00 BC', '4714-11-24 00:00:00+00 BC',"
    " '9999999999999999999999999999.9999999999', 'NaN', 'NaN', 'NaN', '{NaN,Infinity}', '{NaN,-Infinity}'),"
    " (2, '5874897-12-31', '294247-01-10 04:00:54.775807', '294247-01-10 04:00:54.775807+00',"
    " '-9999999999999999999999999999.9999999999', 'Infinity', 'Infinity', '-Infinity', '{-Infinity,1.5}', '{Infinity,-0}'),"
    " (3, '1970-01-01', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59.999999+00',"
    " '-0.0000000001', '-Infinity', '-0', '-0', NULL, NULL),"
    " (4, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),"
    " (5, '2000-01-01', '2000-01-01', '2000-01-01+00', 0, '1.000000000000000000000000000000000000000000001',"
    " '1.4e-45', '4.9e-324', '{}', '{}')")
NFRT_TROW = "ROW(id, d, ts, tz, n, f4, f8, fa)"
NFRT_ARROW = (
    "1 -2440588 -210866803200000000 -210866803200000000 9999999999999999999999999999.9999999999 NaN"
    " 7fc00000 7ff8000000000000 [NaN,Infinity] [7ff8000000000000,fff0000000000000]"
    " | 2 2145042905 9223372036854775807 9223372036854775807 -9999999999999999999999999999.9999999999 Infinity"
    " 7f800000 fff0000000000000 [-Infinity,1.5] [7ff0000000000000,8000000000000000]"
    " | 3 0 -1 -1 -1E-10 -Infinity 80000000 8000000000000000 - -"
    " | 4 - - - - - - - - -"
    " | 5 10957 946684800000000 946684800000000 0E-10 1.000000000000000000000000000000000000000000001"
    " 00000001 0000000000000001 [] []")


def _nf_msg(col, value, kind):
    return f'columnar: a value in column "{col}" is {value}, which a Parquet {kind} cannot represent'


def _hint(dsn, sql):
    """-> the HINT of the error `sql` raises, "succeeded", or "no hint"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return exc.diag.message_hint or "no hint"
    return "succeeded"


def _nf_digest(dsn, row, source):
    return _value(dsn, f"SELECT md5(string_agg(encode(record_send({row}), 'hex'), ',' ORDER BY id)) FROM {source}")


@pytest.fixture(scope="module")
def pqn(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {NF_DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {NF_DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=NF_DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        for st in NF_SETUP:
            _run(dsn, st)
        f = {"nfrt": server_dir / "nfrt.parquet", "nfrt_par": server_dir / "nfrt_par",
             "nf_par": server_dir / "nf_par", "nfrtp1": server_dir / "nfrtp1.parquet",
             "nfnn1": server_dir / "nfnn1.parquet"}
        r = {"files": f}
        for key, table, col, value, kind, code in NF_CASES + NF_NESTED:
            f[key] = server_dir / f"nf_{key}.parquet"
            r["export", key] = _refusal_code(dsn, f"SELECT pgcolumnar.export_parquet('{table}', '{f[key]}')",
                                             _nf_msg(col, value, kind), code)
        r["dpinf file"] = "present" if f["dpinf"].exists() else "absent"
        r["detail"] = "|".join(_detail(dsn, f"SELECT pgcolumnar.export_parquet('{t}', '{f[k]}')")
                               for k, t in (("dpinf", "pq_nf_dpinf"), ("tspinf", "pq_nf_tspinf"),
                                            ("nan", "pq_nf_nan")))
        r["hint"] = "|".join(_hint(dsn, f"SELECT pgcolumnar.export_parquet('{t}', '{f[k]}')")
                             for k, t in (("dninf", "pq_nf_dninf"), ("tzninf", "pq_nf_tzninf"),
                                          ("nan", "pq_nf_nan")))
        for key, table, col, value, kind, code in NF_CASES:
            d = f["nf_par"] if key == "dpinf" else server_dir / f"nf_par_{key}"
            r["par", key] = _refusal_code(dsn, f"SELECT pgcolumnar.parallel_export_parquet('{table}'::regclass, '{d}', 2)",
                                          _nf_msg(col, value, kind), code)
        r["par files"] = str(len(list(f["nf_par"].rglob("*.parquet*"))) if f["nf_par"].exists() else 0)
        r["nft before"] = _value(dsn, NFT_DIGEST)
        r["nft premise"] = _value(dsn, NFT_PREMISE)
        for i, (key, table, col, value, kind, code) in enumerate(NF_CASES, start=1):
            r["tier", key] = _refusal_code(dsn, f"SELECT pgcolumnar.tier_partition('pq_nft{i}', 'pq_nf_srv', "
                                                f"'{server_dir / f'nft{i}.parquet'}')",
                                           _nf_msg(col, value, kind), code)
        r["nft after"] = "|".join((
            _value(dsn, "SELECT string_agg(c.relkind::text || a.amname, ',' ORDER BY c.relname) FROM pg_class c"
                        " JOIN pg_am a ON a.oid = c.relam WHERE c.relname LIKE 'pq\\_nft_'"),
            _value(dsn, NFT_DIGEST),
            str(sum(1 for i in range(1, 8) if (server_dir / f"nft{i}.parquet").exists()))))
        r["nfnn"] = _refusal_code(dsn, f"SELECT pgcolumnar.tier_partition('pq_nfnn1', 'pq_nf_srv', '{f['nfnn1']}')",
                                  _nf_msg("until", "infinity", "date"), "22008")
        r["nfnn after"] = "|".join((
            _value(dsn, "SELECT c.relkind::text || a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam"
                        " WHERE c.oid = 'pq_nfnn1'::regclass"),
            _value(dsn, "SELECT string_agg(k::text, ',' ORDER BY k) FROM pq_nfnn WHERE until = 'infinity'")))
        _run(dsn, f"CREATE TABLE pq_nfrt ({NFRT_COLS}) USING pgcolumnar")
        _run(dsn, f"INSERT INTO pq_nfrt VALUES {NFRT_VALUES}")
        _run(dsn, f"CREATE TABLE pq_nfrt_in ({NFRT_READ}) USING pgcolumnar")
        r["rt src"] = _nf_digest(dsn, NFRT_ROW, "pq_nfrt")
        r["rt src rows"] = _value(dsn, "SELECT count(*) FROM pq_nfrt")
        r["rt rows"] = _value(dsn, f"SELECT pgcolumnar.export_parquet('pq_nfrt', '{f['nfrt']}')")
        r["rt back"] = _nf_digest(dsn, NFRT_ROW, f"pgcolumnar.read_parquet('{f['nfrt']}') AS t({NFRT_READ})")
        r["rt import"] = _value(dsn, f"SELECT pgcolumnar.import_parquet('pq_nfrt_in', '{f['nfrt']}')")
        r["rt imported"] = _nf_digest(dsn, NFRT_ROW, "pq_nfrt_in")
        r["rt par"] = _value(dsn, f"SELECT pgcolumnar.parallel_export_parquet('pq_nfrt'::regclass, '{f['nfrt_par']}', 2)")
        r["rt par back"] = _nf_digest(dsn, NFRT_ROW, f"pgcolumnar.read_parquet('{f['nfrt_par'] / 'part-0000.parquet'}')"
                                                     f" AS t({NFRT_READ})")
        _run(dsn, "CREATE TABLE pq_nfrtp (id int, d date, ts timestamp, tz timestamptz, n numeric(38,10),"
                  " f4 float4, f8 float8, fa float8[]) PARTITION BY RANGE (id)")
        _run(dsn, "CREATE TABLE pq_nfrtp1 PARTITION OF pq_nfrtp FOR VALUES FROM (0) TO (100) USING pgcolumnar")
        _run(dsn, "INSERT INTO pq_nfrtp SELECT id, d, ts, tz, n, f4, f8, fa FROM pq_nfrt")
        r["rtp src"] = _nf_digest(dsn, NFRT_TROW, "pq_nfrt")
        r["rtp"] = "|".join((
            _value(dsn, f"SELECT pgcolumnar.tier_partition('pq_nfrtp1', 'pq_nf_srv', '{f['nfrtp1']}')"),
            _value(dsn, "SELECT relkind FROM pg_class WHERE oid = 'pq_nfrtp1'::regclass"),
            _nf_digest(dsn, NFRT_TROW, "pq_nfrtp")))
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {NF_DB} WITH (FORCE)")


NF_EXPORT_NAMES = (
    ("dpinf", "export_parquet refuses a date of infinity with 22008 and names the column and the value, not writing a NULL (#2078)"),
    ("dninf", "export_parquet refuses a date of -infinity with 22008 and names the column and the value, not writing a NULL (#2078)"),
    ("tspinf", "export_parquet refuses a timestamp of infinity with 22008 and names the column and the value, not writing a NULL (#2078)"),
    ("tsninf", "export_parquet refuses a timestamp of -infinity with 22008 and names the column and the value, not writing a NULL (#2078)"),
    ("tzpinf", "export_parquet refuses a timestamptz of infinity with 22008 and names the column and the value, not writing a NULL (#2078)"),
    ("tzninf", "export_parquet refuses a timestamptz of -infinity with 22008 and names the column and the value, not writing a NULL (#2078)"),
    ("nan", "export_parquet refuses a NaN in a numeric(10,2) column with 0A000 and names the column and the value, not writing a NULL (#2078)"),
    ("darr", "export_parquet refuses an infinite date[] element, and the error names the table column, not the Parquet element (#2078)"),
    ("ncomp", "export_parquet refuses a NaN in a numeric(12,3) field of a composite column, and the error names the table column, not the field (#2078)"),
)
NF_PAR_NAMES = (
    ("dpinf", "parallel_export_parquet refuses a date of infinity with 22008, not writing a NULL (#2078)"),
    ("dninf", "parallel_export_parquet refuses a date of -infinity with 22008, not writing a NULL (#2078)"),
    ("tspinf", "parallel_export_parquet refuses a timestamp of infinity with 22008, not writing a NULL (#2078)"),
    ("tsninf", "parallel_export_parquet refuses a timestamp of -infinity with 22008, not writing a NULL (#2078)"),
    ("tzpinf", "parallel_export_parquet refuses a timestamptz of infinity with 22008, not writing a NULL (#2078)"),
    ("tzninf", "parallel_export_parquet refuses a timestamptz of -infinity with 22008, not writing a NULL (#2078)"),
    ("nan", "parallel_export_parquet refuses a NaN in a numeric(10,2) column with 0A000, not writing a NULL (#2078)"),
)
NF_TIER_NAMES = (
    ("dpinf", "tier_partition refuses a partition holding a date of infinity with 22008, not moving it with a NULL (#2078)"),
    ("dninf", "tier_partition refuses a partition holding a date of -infinity with 22008, not moving it with a NULL (#2078)"),
    ("tspinf", "tier_partition refuses a partition holding a timestamp of infinity with 22008, not moving it with a NULL (#2078)"),
    ("tsninf", "tier_partition refuses a partition holding a timestamp of -infinity with 22008, not moving it with a NULL (#2078)"),
    ("tzpinf", "tier_partition refuses a partition holding a timestamptz of infinity with 22008, not moving it with a NULL (#2078)"),
    ("tzninf", "tier_partition refuses a partition holding a timestamptz of -infinity with 22008, not moving it with a NULL (#2078)"),
    ("nan", "tier_partition refuses a partition holding a NaN numeric(10,2) with 0A000, not moving it with a NULL (#2078)"),
)


def _nf_want(key):
    for k, _table, col, value, kind, code in NF_CASES + NF_NESTED:
        if k == key:
            return f"refused: {code}: {_nf_msg(col, value, kind)}"
    raise KeyError(key)


@pytest.mark.parametrize("key,name", NF_EXPORT_NAMES)
def test_export_parquet_refuses_a_value_parquet_cannot_represent(pqn, expect, key, name):
    """#2078: each value used to be written as NULL while the export reported success."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["export", key], _nf_want(key), name)


def test_a_refused_unrepresentable_export_leaves_no_file(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["dpinf file"], "absent", "and the refused date export leaves no file at the target path (#2078)")


def test_the_unrepresentable_value_refusals_say_what_parquet_stores(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["detail"], NF_DETAIL,
                "the refusals' DETAIL says what Parquet stores: days or microseconds since 1970-01-01 with no infinity, and a DECIMAL with no NaN (#2078)")


def test_the_unrepresentable_value_refusals_say_how_to_proceed(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["hint"], NF_HINT,
                "and the refusals' HINT says to replace the value first, or for a decimal to declare the column unconstrained numeric (#2078)")


@pytest.mark.parametrize("key,name", NF_PAR_NAMES)
def test_parallel_export_parquet_refuses_a_value_parquet_cannot_represent(pqn, expect, key, name):
    """#2078: each worker writes its part through the same encoder, and the caller
    re-raises its error with the SQLSTATE (#2245)."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["par", key], _nf_want(key), name)


def test_a_refused_unrepresentable_parallel_export_leaves_no_part_file(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["par files"], "0",
                "and the refused parallel export leaves no Parquet part file in its directory (#2078)")


def test_the_tier_partitions_hold_every_unrepresentable_value(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["nft premise"], "1111111|14",
                "premise: the seven partitions hold infinity and -infinity in date, timestamp and timestamptz, and a NaN numeric (#2078)")


@pytest.mark.parametrize("key,name", NF_TIER_NAMES)
def test_tier_partition_refuses_a_value_parquet_cannot_represent(pqn, expect, key, name):
    """#2078: on main the move committed with the value NULL in the file."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["tier", key], _nf_want(key), name)


def test_refused_unrepresentable_moves_leave_the_partitions_in_place(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["nft after"], ",".join(["rpgcolumnar"] * 7) + f"|{pqn['nft before']}|0",
                "and the refused moves leave all seven partitions in place: each is still a pgcolumnar table, the parent reads every value back unchanged, and no file is left (#2078)")


def test_tier_partition_refuses_an_infinite_not_null_date(pqn, expect):
    """#2078: on main the foreign partition kept NOT NULL, and IS NULL folded to false."""
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["nfnn"], f"refused: 22008: {_nf_msg('until', 'infinity', 'date')}",
                "tier_partition refuses a partition whose NOT NULL date column holds infinity with 22008 (#2078)")


def test_a_refused_not_null_move_still_finds_the_row(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["nfnn after"], "rpgcolumnar|1",
                "and after the refused NOT NULL move the partition is still a pgcolumnar table and WHERE until = 'infinity' finds its row (#2078)")


def test_the_round_trip_source_is_a_real_digest(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    md5 = 1 if re.fullmatch(r"[0-9a-f]{32}", pqn["rt src"]) else 0
    expect.text(f"{pqn['rt src rows']}|{md5}", "5|1",
                "premise: the round-trip source holds 5 rows and its byte digest is an md5 (#2078)")


def test_read_parquet_reads_representable_special_values_back_byte_for_byte(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(f"{pqn['rt rows']}|{pqn['rt back']}", f"5|{pqn['rt src']}",
                "export_parquet writes the special values Parquet can hold, and read_parquet reads them back byte for byte: float NaN, +-Infinity and -0, the first and last date and timestamp, numeric(38,10) extremes, and unconstrained numeric NaN and +-Infinity (#2078)")


def test_import_parquet_loads_representable_special_values_byte_for_byte(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(f"{pqn['rt import']}|{pqn['rt imported']}", f"5|{pqn['rt src']}",
                "and import_parquet loads that file back byte for byte (#2078)")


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
        na, fa = t.column("na")[k].as_py(), t.column("fa")[k].as_py()
        row.append("-" if na is None else "[" + ",".join(na) + "]")
        row.append("-" if fa is None else "[" + ",".join(bits8(v) for v in fa) + "]")
        out.append(" ".join(row))
    return " | ".join(out)


def test_pyarrow_reads_representable_special_values_exactly(pqn, expect):
    pa = _need_pyarrow(expect)
    if pa is None:
        return
    expect.text(_reading(_nf_arrow, pa, pqn["files"]["nfrt"]), NFRT_ARROW,
                "pyarrow reads each special value Parquet can hold in its exact physical form (#2078)")


def test_parallel_export_parquet_round_trips_representable_special_values(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(f"{pqn['rt par']}|{pqn['rt par back']}", f"5|{pqn['rt src']}",
                "parallel_export_parquet writes the same values, and read_parquet reads its part back byte for byte (#2078)")


def test_tier_partition_round_trips_representable_special_values(pqn, expect):
    if _need_pyarrow(expect) is None:
        return
    expect.text(pqn["rtp"], f"5|f|{pqn['rtp src']}",
                "tier_partition moves a partition holding the special values Parquet can hold, and the parent reads them back byte for byte from the foreign partition (#2078)")
