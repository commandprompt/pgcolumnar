"""Parquet value encodings: DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY,
DELTA_BYTE_ARRAY and BYTE_STREAM_SPLIT (#2125). The pytest twin of
`test/parquet_encodings.sh`, every check by the shell's name.

The reader decoded only PLAIN, the dictionary encodings and RLE booleans, and refused
a valid file in any of these four as corrupt (XX001) without naming the encoding.
DuckDB writes them by default with parquet_version 'v2'; pyarrow writes them when
asked.

Asserted: every case file carries the encoding, the page version and the several data
pages it claims, read from its own metadata and page headers; each encoding, for every
physical type it applies to, with DATA_PAGE and DATA_PAGE_V2 pages, reads through
`read_parquet` exactly as pyarrow reads it, compared by an md5 over every row with a
heap table loaded from what pyarrow decoded (never with the reader under test); a file
with one column of each kind reads the same through `read_parquet`, `import_parquet`
and the foreign table; DuckDB's own v2 file reads as pyarrow reads it and gives
DuckDB's count and sum (declined by name without the duckdb module); each malformed
page is refused as corrupt (XX001) and kills no backend, while a valid hand-built
stream spliced the same way reads; and an encoding the reader does not decode is
refused as not supported (0A000), by name.

The files come from `test/craft_parquet_encodings.py`, the shell's own crafter, run as
a subprocess so the fixture never imports pyarrow: each test declines under the
shell's skip name first, and only then asks for the fixture.

ON A PRIVATE DATABASE. A failed reading is a query_error(), never a value: two failed
reads never agree.
"""
import pathlib
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_encodings"
CRAFTER = pathlib.Path(__file__).resolve().parents[1] / "craft_parquet_encodings.py"
WIDE_COLS = "id bigint, i int, s text, p text, f float8, r real, u uuid, d numeric(20,2)"
DUCK_COLS = "id bigint, f float8, s text"
DUCK_ENCODINGS = "encodings id=DELTA_BINARY_PACKED f=BYTE_STREAM_SPLIT s=DELTA_LENGTH_BYTE_ARRAY"

CASES = ["dbp_int32 v1", "dbp_int32 v2", "dbp_int64 v1", "dbp_int64 v2",
         "dbp_date v1", "dbp_date v2", "dbp_list v1", "dbp_list v2",
         "dlba_text v1", "dlba_text v2", "dba_text v1", "dba_text v2",
         "dba_uuid v1", "dba_uuid v2", "dba_decimal v1", "dba_decimal v2",
         "bss_float v1", "bss_float v2", "bss_double v1", "bss_double v2",
         "bss_int32 v1", "bss_int32 v2", "bss_int64 v1", "bss_int64 v2",
         "bss_decimal v1", "bss_decimal v2"]

# malformed file, column type, check name: each must be refused as corrupt
MALFORMED = [
    ("m_dbp_bitwidth", "bigint", "a miniblock bit width wider than INT64 is refused as corrupt (XX001)"),
    ("m_dbp_mbcount", "bigint", "a miniblock count past the page is refused as corrupt (XX001)"),
    ("m_dbp_total", "bigint", "a DELTA_BINARY_PACKED value count past the page is refused as corrupt (XX001)"),
    ("m_dbp_blocksize", "bigint",
     "a DELTA_BINARY_PACKED block size that is not a multiple of 128 is refused as corrupt (XX001)"),
    ("m_dbp_varint", "bigint", "a DELTA_BINARY_PACKED header varint that never ends is refused as corrupt (XX001)"),
    ("m_dbp_truncated", "bigint", "a truncated DELTA_BINARY_PACKED page is refused as corrupt (XX001)"),
    ("m_dlba_truncated", "text", "a truncated DELTA_LENGTH_BYTE_ARRAY page is refused as corrupt (XX001)"),
    ("m_dlba_length", "text", "a DELTA_LENGTH_BYTE_ARRAY length past the page is refused as corrupt (XX001)"),
    ("m_dba_prefix", "text",
     "a DELTA_BYTE_ARRAY prefix longer than the previous value is refused as corrupt (XX001)"),
    ("m_dba_width", "uuid",
     "a DELTA_BYTE_ARRAY value of the wrong FIXED_LEN_BYTE_ARRAY width is refused as corrupt (XX001)"),
    ("m_bss_truncated", "float8", "a truncated BYTE_STREAM_SPLIT page is refused as corrupt (XX001)"),
]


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


def _set_hash(dsn, query):
    """-> the shell's pgc_set_hash: md5 of the sorted row texts, EMPTY for no rows."""
    return _value(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                       f"FROM (SELECT _row::text AS t FROM ( {query} ) _row) _s")


def _error(dsn, sql):
    """-> (sqlstate, message) of the error `sql` raises, or ("NO ERROR", "")."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return (exc.sqlstate or f"no sqlstate ({_message(exc)})", _message(exc))
    return ("NO ERROR", "")


def _crashes(cluster):
    try:
        text = (cluster.datadir / "server.log").read_text(errors="replace")
    except OSError as exc:
        return query_error(f"server log unreadable: {exc}")
    return sum(1 for line in text.splitlines() if "terminated by signal" in line)


def _survived(cluster, dsn, before):
    """-> "1" when the server answers and no backend died since `before`, as the shell's."""
    up = _value(dsn, "SELECT 1")
    now = _crashes(cluster)
    if not (isinstance(before, int) and isinstance(now, int)):
        return "no (crash count unreadable)"
    if up == "1" and now == before:
        return "1"
    return f"no ([{up}], {now - before} backend crashes)"


def _manifest(w):
    """-> [(file, encoding, has-it, version wanted, versions found, data pages)]."""
    try:
        return [tuple(line.split()) for line in (w / "manifest.txt").read_text().splitlines()]
    except OSError:
        return []


@pytest.fixture(scope="module")
def enc(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        start = _crashes(pgc_cluster)
        w = server_dir / "enc"
        w.mkdir(exist_ok=True)
        w.chmod(0o777)
        subprocess.run([sys.executable, str(CRAFTER), str(w)], capture_output=True, text=True)
        for f in w.iterdir():
            f.chmod(0o644)
        cases = {}
        try:
            for line in (w / "cases.txt").read_text().splitlines():
                k, _, v = line.partition(" ")
                cases[k] = v
        except OSError:
            pass
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            conn.execute("CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")

        r = {}
        man = _manifest(w)
        files = [m for m in man if not m[0].startswith("wide")]
        r["case premise"] = (f"{sum(1 for m in files if m[2] == 'yes' and m[3] == m[4] and int(m[5]) > 1)}"
                             f"/{len(files)}")
        r["wide premise"] = str(sum(1 for m in man if m[0].startswith("wide")
                                    and m[2] == "yes" and m[3] == m[4]))

        # the oracle: what pyarrow read, loaded into heap tables
        loaded = 0
        for tsv in sorted(w.glob("*_v[12].tsv")):
            b = tsv.stem
            if b == "duck_v2":
                continue
            cols = WIDE_COLS if b == "wide_v2" else cases.get(b[:-3], "")
            try:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    conn.execute(f"CREATE TABLE o_{b} ({cols})")
                    conn.execute(f"COPY o_{b} FROM '{tsv}'")
                    if conn.execute(f"SELECT count(*) FROM o_{b}").fetchone()[0] == 3000:
                        loaded += 1
            except psycopg.Error:
                pass
        r["loaded"] = str(loaded)

        for case in CASES:
            name, ver = case.split()
            f = f"{name}_{ver}"
            r[f"read {case}"] = _set_hash(
                dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/{f}.parquet') AS t({cases.get(name, '')})")
            r[f"ora {case}"] = _set_hash(dsn, f"SELECT * FROM o_{f}")

        wide = w / "wide_v2.parquet"
        r["ora wide"] = _set_hash(dsn, "SELECT * FROM o_wide_v2")
        r["wide read"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{wide}') AS t({WIDE_COLS})")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"CREATE TABLE imp_wide ({WIDE_COLS}) USING pgcolumnar")
            conn.execute(f"CREATE FOREIGN TABLE f_wide ({WIDE_COLS}) SERVER pq OPTIONS (path '{wide}')")
        imported = _value(dsn, f"SELECT pgcolumnar.import_parquet('imp_wide', '{wide}')")
        r["wide import"] = f"{imported} {_set_hash(dsn, 'SELECT * FROM imp_wide')}"
        r["wide fdw"] = _set_hash(dsn, "SELECT * FROM f_wide")

        # DuckDB's own v2 output, when the crafter could write it
        try:
            duck = (w / "duck.txt").read_text().splitlines()
        except OSError:
            duck = []
        if "duckdb yes" in duck:
            line = {ln.split(" ", 1)[0]: ln for ln in duck}
            r["duck encodings"] = line.get("encodings", query_error("no encodings line"))
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(f"CREATE TABLE o_duck_v2 ({DUCK_COLS})")
                conn.execute(f"COPY o_duck_v2 FROM '{w}/duck_v2.tsv'")
                conn.execute(f"CREATE TABLE imp_duck ({DUCK_COLS}) USING pgcolumnar")
            dfile = w / "duck_v2.parquet"
            r["duck ora"] = _set_hash(dsn, "SELECT * FROM o_duck_v2")
            r["duck read"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{dfile}') AS t({DUCK_COLS})")
            ans = _value(dsn, "SELECT count(*) || '|' || sum(id) FROM "
                              f"pgcolumnar.read_parquet('{dfile}') AS t({DUCK_COLS})")
            r["duck answer"] = f"answer {ans}"
            r["duck want"] = line.get("answer", query_error("no answer line"))
            dimp = _value(dsn, f"SELECT pgcolumnar.import_parquet('imp_duck', '{dfile}')")
            r["duck import"] = f"{dimp} {_set_hash(dsn, 'SELECT * FROM imp_duck')}"
        else:
            for k in ("duck encodings", "duck ora", "duck read", "duck answer", "duck want", "duck import"):
                r[k] = query_error("the crafter wrote no DuckDB file")

        # malformed pages
        before = _crashes(pgc_cluster)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE o_m_dba_ok (c text)")
            conn.execute(f"COPY o_m_dba_ok FROM '{w}/m_dba_ok.tsv'")
        r["dba ok"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/m_dba_ok.parquet') AS t(c text)")
        r["dba ok want"] = _set_hash(dsn, "SELECT * FROM o_m_dba_ok")
        for f, typ, _name in MALFORMED:
            r[f] = _error(dsn, "SELECT md5(string_agg(c::text, ',')) FROM "
                               f"pgcolumnar.read_parquet('{w}/{f}.parquet') AS t(c {typ})")[0]
        state, msg = _error(dsn, "SELECT md5(string_agg(c::text, ',')) FROM "
                                 f"pgcolumnar.read_parquet('{w}/m_unsupported.parquet') AS t(c bigint)")
        r["unsupported"] = ("0A000 naming BIT_PACKED" if state == "0A000" and "BIT_PACKED" in msg
                            else f"{state}: {msg}")
        r["malformed survived"] = _survived(pgc_cluster, dsn, before)
        r["all survived"] = _survived(pgc_cluster, dsn, start)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _enc(request, expect):
    """-> the fixture, or None after declining under the shell's skip name."""
    if expect.require_module(
            "pyarrow.parquet",
            name="pyarrow not available; the encodings suite needs it to write and read the files") is None:
        return None
    return request.getfixturevalue("enc")  # after the decline: the crafter needs pyarrow


def test_every_case_file_carries_its_encoding_page_version_and_pages(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["case premise"], "26/26",
                "premise: every case file carries its encoding, its page version and several data pages")


def test_every_wide_column_carries_its_encoding(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["wide premise"], "8",
                "premise: every column of the wide file carries its encoding and DATA_PAGE_V2 pages")


def test_every_oracle_table_holds_the_rows_pyarrow_read(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["loaded"], "27", "premise: every oracle table holds the 3000 rows pyarrow read")


@pytest.mark.parametrize("case", CASES)
def test_each_encoding_reads_as_pyarrow_reads_it(case, request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r[f"read {case}"], r[f"ora {case}"], f"{case} reads as pyarrow reads it")


def test_read_parquet_reads_the_wide_file(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["wide read"], r["ora wide"], "read_parquet reads the wide v2 file as pyarrow reads it")


def test_import_parquet_loads_the_wide_file(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["wide import"], f"3000 {r['ora wide']}",
                "import_parquet loads the wide v2 file as pyarrow reads it")


def test_the_foreign_table_reads_the_wide_file(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["wide fdw"], r["ora wide"], "the foreign table reads the wide v2 file as pyarrow reads it")


def test_duckdb_wrote_the_v2_encodings(request, expect):
    if expect.require_module(
            "duckdb",
            name="premise: DuckDB wrote DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT and DELTA_LENGTH_BYTE_ARRAY") is None:
        return
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["duck encodings"], DUCK_ENCODINGS,
                "premise: DuckDB wrote DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT and DELTA_LENGTH_BYTE_ARRAY")


def test_the_duckdb_v2_file_reads_as_pyarrow_reads_it(request, expect):
    if expect.require_module("duckdb", name="the DuckDB v2 file reads as pyarrow reads it") is None:
        return
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["duck read"], r["duck ora"], "the DuckDB v2 file reads as pyarrow reads it")


def test_the_duckdb_v2_file_gives_duckdbs_count_and_sum(request, expect):
    if expect.require_module("duckdb", name="the DuckDB v2 file's count and sum are DuckDB's") is None:
        return
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["duck answer"], r["duck want"], "the DuckDB v2 file's count and sum are DuckDB's")


def test_import_parquet_loads_the_duckdb_v2_file(request, expect):
    if expect.require_module("duckdb", name="import_parquet loads the DuckDB v2 file as pyarrow reads it") is None:
        return
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["duck import"], f"1000 {r['duck ora']}",
                "import_parquet loads the DuckDB v2 file as pyarrow reads it")


def test_a_hand_built_delta_byte_array_page_reads(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["dba ok"], r["dba ok want"], "a hand-built DELTA_BYTE_ARRAY page reads the values it encodes")


def test_a_miniblock_bit_width_wider_than_int64_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dbp_bitwidth"], "XX001", "a miniblock bit width wider than INT64 is refused as corrupt (XX001)")


def test_a_miniblock_count_past_the_page_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dbp_mbcount"], "XX001", "a miniblock count past the page is refused as corrupt (XX001)")


def test_a_delta_value_count_past_the_page_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dbp_total"], "XX001",
                "a DELTA_BINARY_PACKED value count past the page is refused as corrupt (XX001)")


def test_a_delta_block_size_not_a_multiple_of_128_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dbp_blocksize"], "XX001",
                "a DELTA_BINARY_PACKED block size that is not a multiple of 128 is refused as corrupt (XX001)")


def test_a_delta_header_varint_that_never_ends_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dbp_varint"], "XX001",
                "a DELTA_BINARY_PACKED header varint that never ends is refused as corrupt (XX001)")


def test_a_truncated_delta_binary_packed_page_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dbp_truncated"], "XX001", "a truncated DELTA_BINARY_PACKED page is refused as corrupt (XX001)")


def test_a_truncated_delta_length_byte_array_page_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dlba_truncated"], "XX001",
                "a truncated DELTA_LENGTH_BYTE_ARRAY page is refused as corrupt (XX001)")


def test_a_delta_length_past_the_page_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dlba_length"], "XX001",
                "a DELTA_LENGTH_BYTE_ARRAY length past the page is refused as corrupt (XX001)")


def test_a_delta_byte_array_prefix_too_long_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dba_prefix"], "XX001",
                "a DELTA_BYTE_ARRAY prefix longer than the previous value is refused as corrupt (XX001)")


def test_a_delta_byte_array_value_of_the_wrong_width_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_dba_width"], "XX001",
                "a DELTA_BYTE_ARRAY value of the wrong FIXED_LEN_BYTE_ARRAY width is refused as corrupt (XX001)")


def test_a_truncated_byte_stream_split_page_is_refused(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["m_bss_truncated"], "XX001", "a truncated BYTE_STREAM_SPLIT page is refused as corrupt (XX001)")


def test_an_encoding_the_reader_does_not_decode_is_refused_by_name(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["unsupported"], "0A000 naming BIT_PACKED",
                "a page in an encoding the reader does not decode is refused as not supported (0A000), by name")


def test_no_malformed_page_crashed_the_backend(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["malformed survived"], "1", "no malformed page crashed the backend")


def test_no_read_in_this_suite_crashed_the_backend(request, expect):
    r = _enc(request, expect)
    if r is None:
        return
    expect.text(r["all survived"], "1", "no read in this suite crashed the backend")
