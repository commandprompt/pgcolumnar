"""A Parquet FLOAT16 column reads as real or double precision (#2122). The pytest twin of
`test/parquet_float16.sh`, every check by the shell's name.

FLOAT16 is a logical type on a 2-byte FIXED_LEN_BYTE_ARRAY: an IEEE 754 half precision
value, little-endian. pyarrow writes it for pa.float16(). Before #2122 the reader ignored
the annotation and saw a plain 2-byte binary, so parquet_schema advised bytea, and
read_parquet, import_parquet and a foreign table refused real with 42804. The reader now
converts each value exactly: every half value, subnormals, both zeros, both infinities and
NaN included, is exactly representable in a float4.

The oracle is Python's, not the reader's: numpy's float16 -> float32 cast when numpy is
importable, and the standard library's struct "<e" otherwise (both exact; they agree on
all 65536 patterns). Each value is put in a canonical text form both sides can produce
without rounding -- NaN (any payload), the infinities, or a sign and the integer value *
2^24, which every finite half value is a whole multiple of -- and the comparison is an md5
of "id|value" lines in id order, the id being the bit pattern.

pyarrow runs as a subprocess. Every arm needs it to write the files, so each test declines
by its own name without it, as the shell skips them by name (#1215).

ON A PRIVATE DATABASE. The files live in `server_dir`.
"""
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_float16"

# Writes all.parquet (PLAIN) and all_dict.parquet (dictionary): id 0..65535 holds the half
# whose bit pattern is id, laid in as raw bytes, then ids 65536..65539 are NULL; and
# few.parquet, the issue's 1.5, -2.25, inf and NULL, then the edge patterns. Prints the
# oracle md5, its class counts, which oracle ran, and what pyarrow reports of the files.
WRITER = r'''
import sys, struct, hashlib, math
import pyarrow as pa, pyarrow.parquet as pq
W = sys.argv[1]
N = 65536

def halves(patterns, nulls=0):
    data = pa.py_buffer(b"".join(struct.pack("<H", p) for p in patterns))
    a = pa.Array.from_buffers(pa.float16(), len(patterns), [None, data])
    return pa.concat_arrays([a, pa.nulls(nulls, pa.float16())]) if nulls else a

t = pa.table({"id": pa.array(range(N + 4), pa.int32()), "h": halves(range(N), 4)})
pq.write_table(t, f"{W}/all.parquet", use_dictionary=False)
pq.write_table(t, f"{W}/all_dict.parquet")
edges = [0x8000, 0x0001, 0x8001, 0x03FF, 0x0400, 0x7BFF, 0xFBFF, 0xFC00, 0x7E00]
fh = pa.concat_arrays([halves([0x3E00, 0xC080, 0x7C00]), pa.nulls(1, pa.float16()), halves(edges)])
pq.write_table(pa.table({"id": pa.array(range(1, len(fh) + 1), pa.int32()), "h": fh}),
               f"{W}/few.parquet")
# [1.5, -2.25], NULL, [], [inf, NULL]
la = pa.ListArray.from_arrays(pa.array([0, 2, 2, 2, 4], pa.int32()),
                              pa.concat_arrays([halves([0x3E00, 0xC080, 0x7C00]), pa.nulls(1, pa.float16())]),
                              mask=pa.array([False, True, False, False]))
pq.write_table(pa.table({"id": pa.array([1, 2, 3, 4], pa.int32()), "a": la}), f"{W}/list.parquet")

try:
    import numpy as np
    vals = [float(x) for x in np.arange(N, dtype=np.uint16).view(np.float16).astype(np.float32)]
    which = "numpy"
except ImportError:
    vals = [struct.unpack("<e", struct.pack("<H", p))[0] for p in range(N)]
    which = "struct"

def canon(v):
    if math.isnan(v):
        return "NaN"
    if math.isinf(v):
        return "-Infinity" if v < 0 else "Infinity"
    m = abs(v) * 16777216
    assert m == int(m)
    return ("-" if math.copysign(1.0, v) < 0 else "") + str(int(m))

lines = [f"{i}|{canon(v)}" for i, v in enumerate(vals)] + [f"{i}|NULL" for i in range(N, N + 4)]
print(hashlib.md5("\n".join(lines).encode()).hexdigest())
print("nan=%d inf=%d sub=%d zero=%d null=%d" % (
    sum(math.isnan(v) for v in vals), sum(math.isinf(v) for v in vals),
    sum(v != 0 and not math.isnan(v) and abs(v) < 2.0 ** -14 for v in vals),
    sum(v == 0 for v in vals), sum(l.endswith("|NULL") for l in lines)))
print(which)
c = pq.ParquetFile(f"{W}/all.parquet").schema.column(1)
print(f"{c.logical_type}|{c.physical_type}|{c.length}")
def dict_encoded(f):
    md = pq.ParquetFile(f"{W}/{f}.parquet").metadata
    return any("RLE_DICTIONARY" in md.row_group(g).column(1).encodings for g in range(md.num_row_groups))
print(f"{dict_encoded('all')}|{dict_encoded('all_dict')}")
'''

# the oracle's canonical form, computed by the server: float4 -> float8 and the
# multiplication by 2^24 are exact, and so the bigint is
CANON = ("SELECT md5(string_agg(id || '|' || CASE WHEN h IS NULL THEN 'NULL' "
         "WHEN h = 'NaN' THEN 'NaN' "
         "WHEN h = 'Infinity' THEN 'Infinity' WHEN h = '-Infinity' THEN '-Infinity' "
         "ELSE CASE WHEN h::float8::text LIKE '-%' THEN '-' ELSE '' END "
         "|| (abs(h::float8) * 16777216)::bigint END, chr(10) ORDER BY id)) FROM {}")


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


def _sqlstate(dsn, sql):
    """-> the SQLSTATE the statement raised, or "NO ERROR"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return exc.sqlstate or query_error(_message(exc))
    return "NO ERROR"


@pytest.fixture(scope="module")
def f16(pgc_cluster, server_dir):
    """Every reading. Requested only after the test's require_module."""
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir / "pqf16"
        w.mkdir(exist_ok=True)
        w.chmod(0o777)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        wr = subprocess.run([sys.executable, "-c", WRITER, str(w)], capture_output=True, text=True)
        for f in w.glob("*.parquet"):
            f.chmod(0o644)
        lines = wr.stdout.splitlines() if wr.returncode == 0 else []
        fail = query_error((wr.stderr.strip().splitlines() or ["no output"])[-1])
        r = {}
        for i, key in enumerate(("oracle", "classes", "which", "logical", "encodings")):
            r[key] = lines[i] if len(lines) > i else fail
        print(f"oracle: {r['which']}")
        allf, few = f"'{w}/all.parquet'", f"'{w}/few.parquet'"
        r["bytea"] = _value(dsn, "SELECT count(DISTINCT h) || ',' || count(*) FILTER (WHERE length(h) = 2) "
                                 "|| ',' || count(*) FILTER (WHERE h IS NULL) "
                                 f"FROM pgcolumnar.read_parquet({allf}) AS t(id int, h bytea)")
        r["schema"] = _value(dsn, "SELECT string_agg(column_name || '=' || data_type, ',') "
                                  f"FROM pgcolumnar.parquet_schema({allf})")
        r["read real"] = _value(dsn, CANON.format(f"pgcolumnar.read_parquet({allf}) AS t(id int, h real)"))
        r["read dict"] = _value(dsn, CANON.format(
            f"pgcolumnar.read_parquet('{w}/all_dict.parquet') AS t(id int, h real)"))
        r["read double"] = _value(dsn, CANON.format(
            f"pgcolumnar.read_parquet({allf}) AS t(id int, h double precision)"))
        for tab, ty in (("imp4", "real"), ("imp8", "double precision")):
            _run(dsn, f"CREATE TABLE {tab} (id int, h {ty}) USING pgcolumnar")
            _run(dsn, f"SELECT pgcolumnar.import_parquet('{tab}', {allf})")
            r[tab] = _value(dsn, CANON.format(tab))
        _run(dsn, "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
        for tab, ty in (("f4", "real"), ("f8", "double precision")):
            _run(dsn, f"CREATE FOREIGN TABLE {tab} (id int, h {ty}) SERVER pq OPTIONS (path {allf})")
            r[tab] = _value(dsn, CANON.format(tab))
        fr = f"pgcolumnar.read_parquet({few}) AS t(id int, h real)"
        r["issue"] = _value(dsn, f"SELECT string_agg(coalesce(h::text, 'NULL'), ',' ORDER BY id) FROM {fr} "
                                 "WHERE id <= 4")
        r["edges"] = _value(dsn, f"SELECT string_agg(h::text, ',' ORDER BY id) FROM {fr} WHERE id > 4")
        r["nulls"] = _value(dsn, "SELECT string_agg(id::text, ',' ORDER BY id) "
                                 f"FROM pgcolumnar.read_parquet({allf}) AS t(id int, h real) WHERE h IS NULL")
        r["list"] = _value(dsn, "SELECT string_agg(coalesce(a::text, 'NULL'), '|' ORDER BY id) "
                                f"FROM pgcolumnar.read_parquet('{w}/list.parquet') AS t(id int, a real[])")
        r["int"] = _sqlstate(dsn, f"SELECT * FROM pgcolumnar.read_parquet({few}) AS t(id int, h int)")
        r["as bytea"] = _value(dsn, "SELECT string_agg(coalesce(h::text, 'NULL'), ',' ORDER BY id) "
                                    f"FROM pgcolumnar.read_parquet({few}) AS t(id int, h bytea) WHERE id <= 4")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- premises ----------------------------------------------------------------

def test_premise_float16_on_flba2(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: pyarrow wrote the column as Float16 on a 2-byte FIXED_LEN_BYTE_ARRAY") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["logical"], "Float16|FIXED_LEN_BYTE_ARRAY|2",
                "premise: pyarrow wrote the column as Float16 on a 2-byte FIXED_LEN_BYTE_ARRAY")


def test_premise_encodings(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: all.parquet is PLAIN and all_dict.parquet is dictionary-encoded") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["encodings"], "False|True",
                "premise: all.parquet is PLAIN and all_dict.parquet is dictionary-encoded")


def test_premise_oracle_classes(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: the oracle holds 2046 NaN patterns, both infinities, 2046 subnormals, both zeros and 4 NULLs") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["classes"], "nan=2046 inf=2 sub=2046 zero=2 null=4",
                "premise: the oracle holds 2046 NaN patterns, both infinities, 2046 subnormals, both zeros and 4 NULLs")


def test_premise_bytea_patterns(request, expect):
    if expect.require_module("pyarrow.parquet", name="premise: read as bytea, the full file holds 65536 distinct 2-byte values and 4 NULLs") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["bytea"], "65536,65536,4",
                "premise: read as bytea, the full file holds 65536 distinct 2-byte values and 4 NULLs")


# ---- parquet_schema ----------------------------------------------------------

def test_parquet_schema_advises_real(request, expect):
    if expect.require_module("pyarrow.parquet", name="parquet_schema advises real for a FLOAT16 column") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["schema"], "id=integer,h=real", "parquet_schema advises real for a FLOAT16 column")


# ---- every bit pattern, through each read path -------------------------------

def test_read_real_all_patterns(request, expect):
    if expect.require_module("pyarrow.parquet", name="read_parquet into real: all 65536 bit patterns and the NULLs match the oracle") is None:
        return
    r = request.getfixturevalue("f16")
    expect.hash(r["read real"], r["oracle"],
                "read_parquet into real: all 65536 bit patterns and the NULLs match the oracle")


def test_read_real_dictionary(request, expect):
    if expect.require_module("pyarrow.parquet", name="read_parquet into real from a dictionary-encoded file matches the oracle") is None:
        return
    r = request.getfixturevalue("f16")
    expect.hash(r["read dict"], r["oracle"],
                "read_parquet into real from a dictionary-encoded file matches the oracle")


def test_read_double(request, expect):
    if expect.require_module("pyarrow.parquet", name="read_parquet into double precision matches the oracle") is None:
        return
    r = request.getfixturevalue("f16")
    expect.hash(r["read double"], r["oracle"], "read_parquet into double precision matches the oracle")


def test_import_real(request, expect):
    if expect.require_module("pyarrow.parquet", name="import_parquet into real matches the oracle") is None:
        return
    r = request.getfixturevalue("f16")
    expect.hash(r["imp4"], r["oracle"], "import_parquet into real matches the oracle")


def test_import_double(request, expect):
    if expect.require_module("pyarrow.parquet", name="import_parquet into double precision matches the oracle") is None:
        return
    r = request.getfixturevalue("f16")
    expect.hash(r["imp8"], r["oracle"], "import_parquet into double precision matches the oracle")


def test_foreign_table_real(request, expect):
    if expect.require_module("pyarrow.parquet", name="a foreign table with a real column matches the oracle") is None:
        return
    r = request.getfixturevalue("f16")
    expect.hash(r["f4"], r["oracle"], "a foreign table with a real column matches the oracle")


def test_foreign_table_double(request, expect):
    if expect.require_module("pyarrow.parquet", name="a foreign table with a double precision column matches the oracle") is None:
        return
    r = request.getfixturevalue("f16")
    expect.hash(r["f8"], r["oracle"], "a foreign table with a double precision column matches the oracle")


# ---- literal values, as PostgreSQL prints a real ------------------------------

def test_issue_values(request, expect):
    if expect.require_module("pyarrow.parquet", name="read_parquet into real gives the issue's 1.5, -2.25, Infinity and NULL") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["issue"], "1.5,-2.25,Infinity,NULL",
                "read_parquet into real gives the issue's 1.5, -2.25, Infinity and NULL")


def test_edge_values(request, expect):
    if expect.require_module("pyarrow.parquet", name="read_parquet into real gives -0, the subnormal bounds, the normal bounds, -Infinity and NaN") is None:
        return
    r = request.getfixturevalue("f16")
    # 0x8000 -0, 0x0001 2^-24, 0x8001 -2^-24, 0x03ff the largest subnormal, 0x0400 2^-14,
    # 0x7bff 65504, 0xfbff -65504, 0xfc00 -inf, 0x7e00 NaN
    expect.text(r["edges"], "-0,5.9604645e-08,-5.9604645e-08,6.097555e-05,6.1035156e-05,65504,-65504,-Infinity,NaN",
                "read_parquet into real gives -0, the subnormal bounds, the normal bounds, -Infinity and NaN")


def test_null_rows(request, expect):
    if expect.require_module("pyarrow.parquet", name="the four NULL rows read as NULL into real") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["nulls"], "65536,65537,65538,65539", "the four NULL rows read as NULL into real")


def test_list_into_real_array(request, expect):
    if expect.require_module("pyarrow.parquet", name="a list of FLOAT16 reads into real[], with its NULL list, empty list and NULL element") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["list"], "{1.5,-2.25}|NULL|{}|{Infinity,NULL}",
                "a list of FLOAT16 reads into real[], with its NULL list, empty list and NULL element")


# ---- what is refused, and what still works -----------------------------------

def test_integer_target_refused(request, expect):
    if expect.require_module("pyarrow.parquet", name="a FLOAT16 column is refused for an integer target with 42804") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["int"], "42804", "a FLOAT16 column is refused for an integer target with 42804")


def test_still_reads_as_bytea(request, expect):
    if expect.require_module("pyarrow.parquet", name="a FLOAT16 column still reads as bytea, its raw little-endian bytes") is None:
        return
    r = request.getfixturevalue("f16")
    expect.text(r["as bytea"], r"\x003e,\x80c0,\x007c,NULL",
                "a FLOAT16 column still reads as bytea, its raw little-endian bytes")
