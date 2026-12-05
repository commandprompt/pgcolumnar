"""A Parquet codec this build cannot decode is refused by name (#2124, part 2). The
pytest twin of `test/parquet_codec_refusal.sh`, every check by the shell's name.

The reader decodes UNCOMPRESSED, SNAPPY, GZIP, ZSTD and LZ4_RAW pages, the last three
only with their library. BROTLI, LZO, the Hadoop-framed LZ4 (codec 5) and a codec
number parquet.thrift does not define used to fail as XX001 "could not decode Parquet
column 0 in row group 0", naming neither the codec nor the file. They are now refused
with 0A000, and the message names the file, the column and the codec.

Asserted: each file carries the codec numbers its footer claims, as the crafter's own
Thrift walker reads them back (codecs.txt), so no arm rests on the reader under test; a
foreign-table query that reads only `id` from a file whose `s` is BROTLI reads every
row, and a SNAPPY file reads too, so neither a check on unread columns nor a refusal of
every codec passes; each refusal is 0A000 with the message the reader words, through
read_parquet, the foreign table and import_parquet.

The files come from `test/craft_parquet_codec_refusal.py`, run as a subprocess so this
module never imports pyarrow: each test declines under the shell's skip name first,
and only then asks for the fixture.

ON A PRIVATE DATABASE; each test asserts one reading. A failed reading is a
query_error(), never a value: two failed reads never agree.
"""
import pathlib
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_codec_refusal"
CRAFTER = pathlib.Path(__file__).resolve().parents[1] / "craft_parquet_codec_refusal.py"


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _value(dsn, sql):
    """-> the first column of the first row as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    if row is None or row[0] is None:
        return query_error(f"no value from {sql}")
    return str(row[0])


def _refusal(dsn, sql, path, column, codec):
    """-> "<sqlstate>|yes" when `sql` fails with a message naming the file, the column
    and the codec as the reader words it; "<sqlstate>|no (<message>)" otherwise; "ran"
    when it succeeds."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        state = exc.sqlstate or "?"
        text = exc.diag.message_primary or _message(exc)
        want = (f'Parquet file "{path}" column "{column}" is compressed with {codec}, '
                "which this build cannot decode")
        return f"{state}|yes" if want in text else f"{state}|no ({text})"
    return "ran"


@pytest.fixture(scope="module")
def pcr(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir / "pcr"
        w.mkdir(exist_ok=True)
        w.chmod(0o777)
        crafted = subprocess.run([sys.executable, str(CRAFTER), str(w)], capture_output=True, text=True)
        for f in w.iterdir():
            f.chmod(0o644)
        codecs = {}
        try:
            for line in (w / "codecs.txt").read_text().splitlines():
                k, _, v = line.partition(" ")
                codecs[k] = v
        except OSError as exc:
            codecs = {"": f"codecs.txt unreadable: {exc}; {crafted.stderr.strip()[-300:]}"}

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            conn.execute("CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
            conn.execute("CREATE FOREIGN TABLE f_brotli (id int, s text) SERVER pq "
                         f"OPTIONS (path '{w}/col_brotli.parquet')")
            conn.execute("CREATE FOREIGN TABLE fpos (a int, b text) SERVER pq "
                         f"OPTIONS (path '{w}/col_brotli.parquet', match_by 'position')")
            conn.execute("CREATE TABLE ip (id int, s text) USING pgcolumnar")

        def rp(name, agg):
            return (f"SELECT count(*) || '|' || {agg} FROM pgcolumnar.read_parquet("
                    f"'{w}/{name}.parquet') AS t(id int, s text)")

        def path(name):
            return f"{w}/{name}.parquet"

        r = {}
        for name in ("col_brotli", "all_brotli", "snappy", "lzo", "lz4h", "codec8", "codecneg", "rg2"):
            r[f"codec {name}"] = codecs.get(name, f"unread ({codecs.get('', 'no line')})")
        r["id only"] = _value(dsn, "SELECT count(*) || '|' || sum(id) FROM f_brotli")
        r["snappy"] = _value(dsn, rp("snappy", "string_agg(s, ',' ORDER BY id)"))
        r["col brotli"] = _refusal(dsn, rp("col_brotli", "string_agg(s, ',')"), path("col_brotli"), "s", "BROTLI")
        r["all brotli"] = _refusal(dsn, rp("all_brotli", "sum(id)"), path("all_brotli"), "id", "BROTLI")
        r["lzo"] = _refusal(dsn, rp("lzo", "sum(id)"), path("lzo"), "id", "LZO")
        r["lz4h"] = _refusal(dsn, rp("lz4h", "sum(id)"), path("lz4h"), "id", "LZ4")
        r["codec8"] = _refusal(dsn, rp("codec8", "sum(id)"), path("codec8"), "id", "codec 8")
        r["codecneg"] = _refusal(dsn, rp("codecneg", "sum(id)"), path("codecneg"), "id", "codec -1")
        r["rg2"] = _refusal(dsn, rp("rg2", "string_agg(s, ',')"), path("rg2"), "s", "BROTLI")
        r["fpos"] = _refusal(dsn, "SELECT string_agg(b, ',') FROM fpos", path("col_brotli"), "s", "BROTLI")
        r["fdw"] = _refusal(dsn, "SELECT string_agg(s, ',') FROM f_brotli", path("col_brotli"), "s", "BROTLI")
        r["import"] = _refusal(dsn, f"SELECT pgcolumnar.import_parquet('ip', '{path('col_brotli')}')",
                               path("col_brotli"), "s", "BROTLI")
        r["import rg2"] = _refusal(dsn, f"SELECT pgcolumnar.import_parquet('ip', '{path('rg2')}')",
                                   path("rg2"), "s", "BROTLI")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _r(request, expect):
    if expect.require_module("pyarrow.parquet",
                             name="pyarrow not available; codec refusal suite needs it to write the files") is None:
        return None
    return request.getfixturevalue("pcr")  # after the decline: the crafter needs pyarrow


def test_the_brotli_column_file_stores_s_as_brotli(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec col_brotli"], "0,4",
                    "premise: col_brotli.parquet stores id uncompressed and s as BROTLI")


def test_the_all_brotli_file_is_brotli_throughout(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec all_brotli"], "4,4", "premise: all_brotli.parquet stores every column as BROTLI")


def test_the_snappy_file_is_snappy(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec snappy"], "1,1", "premise: snappy.parquet stores every column as SNAPPY")


def test_the_lzo_files_footer_names_lzo(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec lzo"], "3,3", "premise: lzo.parquet's footer names LZO for every column")


def test_the_lz4h_files_footer_names_hadoop_lz4(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec lz4h"], "5,5",
                    "premise: lz4h.parquet's footer names the Hadoop-framed LZ4 for every column")


def test_the_codec8_files_footer_names_codec_8(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec codec8"], "8,8", "premise: codec8.parquet's footer names codec 8 for every column")


def test_the_codecneg_files_footer_names_codec_minus_1(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec codecneg"], "-1,-1", "premise: codecneg.parquet's footer names codec -1 for every column")


def test_the_rg2_file_has_brotli_only_in_its_second_row_group(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec rg2"], "0,0,0,4",
                    "premise: rg2.parquet has two row groups and only row group 1's s is BROTLI")


def test_a_query_that_leaves_the_brotli_column_unread_reads_every_row(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["id only"], "3|6", "a query that reads only id from a file whose s is BROTLI reads every row")


def test_a_snappy_file_reads_every_row(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["snappy"], "3|a,b,c", "a SNAPPY file reads every row")


def test_the_brotli_column_is_refused_by_name(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["col brotli"], "0A000|yes",
                    "reading the BROTLI column is refused with 0A000 naming BROTLI, the file and the column")


def test_a_brotli_file_is_refused_at_its_first_column(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["all brotli"], "0A000|yes", "a file that is BROTLI throughout is refused at its first column")


def test_an_lzo_file_is_refused_by_name(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["lzo"], "0A000|yes", "an LZO file is refused with 0A000 naming LZO")


def test_a_hadoop_lz4_file_is_refused_by_name(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["lz4h"], "0A000|yes", "a Hadoop-framed LZ4 file is refused with 0A000 naming LZ4")


def test_an_undefined_codec_is_refused_by_number(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codec8"], "0A000|yes",
                    "a codec parquet.thrift does not define is refused with 0A000 naming its number")


def test_a_negative_codec_is_refused_by_number(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["codecneg"], "0A000|yes",
                    "a negative codec from a corrupt footer is refused with 0A000 naming its number")


def test_a_brotli_chunk_in_the_second_row_group_is_refused(request, expect):
    """The codec is per column chunk: a check made once per column, or on the first
    row group's codec, passes row group 0 and fails later as XX001."""
    r = _r(request, expect)
    if r is not None:
        expect.text(r["rg2"], "0A000|yes", "a BROTLI chunk in the second row group is refused by name")


def test_a_table_bound_by_position_names_the_files_column(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["fpos"], "0A000|yes",
                    "a table bound by position is refused naming the file's column, not the table's")


def test_the_foreign_table_refuses_the_brotli_column(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["fdw"], "0A000|yes", "the foreign table refuses the BROTLI column the same way")


def test_import_parquet_refuses_the_brotli_file(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["import"], "0A000|yes", "import_parquet refuses the BROTLI file the same way")


def test_import_parquet_refuses_a_brotli_chunk_in_the_second_row_group(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["import rg2"], "0A000|yes", "import_parquet refuses a BROTLI chunk in the second row group")
