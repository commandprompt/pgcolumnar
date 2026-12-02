"""A Parquet definition or repetition level above the column's maximum is refused as
corrupt (#2332). The pytest twin of `test/parquet_level_bounds.sh`, every check by the
shell's name.

The level decoder never compared a decoded level with the column's maximum. A
definition level above it failed the "== max_def" test that marks a value present, so
the entry read as NULL, or for a list as a list of whatever the page held; a
repetition level above it read as a continuation. The file read without error and gave
wrong rows, where pyarrow refuses it.

Asserted: each malformed file holds a level one above its maximum, in the run kind
(RLE or bit-packed) and page version (DATA_PAGE or DATA_PAGE_V2) it names, read back
from its own level runs; the intact files, whose levels reach their maximum, read as
pyarrow reads them, by an md5 over every row against a heap table loaded from what
pyarrow decoded; a REQUIRED column's v2 page with a level section reads as pyarrow
reads it; each level above the maximum is refused with XX001, the row group, the
target column, and the level and maximum the detail names, through `read_parquet`,
`import_parquet` (which loads no row), the foreign table and `iceberg_scan`; and no
backend dies.

The files come from `test/craft_parquet_level_bounds.py`, the shell's own crafter, run
as a subprocess so the fixture never imports pyarrow: each test declines under the
shell's skip name first, and only then asks for the fixture.

ON A PRIVATE DATABASE. A failed reading is a query_error(), never a value: two failed
reads never agree.
"""
import pathlib
import re
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_level_bounds"
TEST = pathlib.Path(__file__).resolve().parents[1]
CRAFTER = TEST / "craft_parquet_level_bounds.py"
WAREHOUSE = TEST / "fixtures" / "iceberg" / "warehouse"

DEF2 = "Column \"a\" DATA_PAGE page holds definition level 2, above the column's maximum definition level of 1"
DEF2_V2 = DEF2.replace("DATA_PAGE", "DATA_PAGE_V2")
LD = "Column \"l\" DATA_PAGE page holds definition level 3, above the column's maximum definition level of 2"
LD_V2 = LD.replace("DATA_PAGE", "DATA_PAGE_V2")
LR = "Column \"l\" DATA_PAGE page holds repetition level 2, above the column's maximum repetition level of 1"
LR_V2 = LR.replace("DATA_PAGE", "DATA_PAGE_V2")

INTACT = [
    ("flat_v1", "a bigint", "flat_v1", "the intact flat v1 file reads as pyarrow reads it"),
    ("flat_v2", "a bigint", "flat_v2", "the intact flat v2 file reads as pyarrow reads it"),
    ("list_v1", "l bigint[]", "list_v1", "the intact list v1 file reads as pyarrow reads it"),
    ("list_v2", "l bigint[]", "list_v2", "the intact list v2 file reads as pyarrow reads it"),
    ("req_v2", "a bigint", "req_v2", "the hand-built REQUIRED v2 file reads as pyarrow reads it"),
    ("bad_req_v2", "a bigint", "req_v2", "a REQUIRED column's v2 page with a level section reads as pyarrow reads it"),
]

# file, columns, what the refusal names, check name
MALFORMED = [
    ("bad_flat_rle_v1", "a bigint",
     'Column "a" DATA_PAGE page holds definition level 2, above the column\'s maximum definition level of 1',
     "a definition level above the maximum in a flat column's RLE run, DATA_PAGE, is refused as corrupt (XX001)"),
    ("bad_flat_rle_v2", "a bigint",
     'Column "a" DATA_PAGE_V2 page holds definition level 2, above the column\'s maximum definition level of 1',
     "a definition level above the maximum in a flat column's RLE run, DATA_PAGE_V2, is refused as corrupt (XX001)"),
    ("bad_list_def_rle_v1", "l bigint[]",
     'Column "l" DATA_PAGE page holds definition level 3, above the column\'s maximum definition level of 2',
     "a definition level above the maximum in a list column's RLE run, DATA_PAGE, is refused as corrupt (XX001)"),
    ("bad_list_def_rle_v2", "l bigint[]",
     'Column "l" DATA_PAGE_V2 page holds definition level 3, above the column\'s maximum definition level of 2',
     "a definition level above the maximum in a list column's RLE run, DATA_PAGE_V2, is refused as corrupt (XX001)"),
    ("bad_list_def_bp_v1", "l bigint[]",
     'Column "l" DATA_PAGE page holds definition level 3, above the column\'s maximum definition level of 2',
     "a definition level above the maximum in a bit-packed run, DATA_PAGE, is refused as corrupt (XX001)"),
    ("bad_list_def_bp_v2", "l bigint[]",
     'Column "l" DATA_PAGE_V2 page holds definition level 3, above the column\'s maximum definition level of 2',
     "a definition level above the maximum in a bit-packed run, DATA_PAGE_V2, is refused as corrupt (XX001)"),
    ("bad_list_rep_rle_v1", "l bigint[]",
     'Column "l" DATA_PAGE page holds repetition level 2, above the column\'s maximum repetition level of 1',
     "a repetition level above the maximum at a record's start, DATA_PAGE, is refused as corrupt (XX001)"),
    ("bad_list_rep_rle_v2", "l bigint[]",
     'Column "l" DATA_PAGE_V2 page holds repetition level 2, above the column\'s maximum repetition level of 1',
     "a repetition level above the maximum at a record's start, DATA_PAGE_V2, is refused as corrupt (XX001)"),
    ("bad_list_rep_cont_v1", "l bigint[]",
     'Column "l" DATA_PAGE page holds repetition level 2, above the column\'s maximum repetition level of 1',
     "a repetition level above the maximum inside a list, DATA_PAGE, is refused as corrupt (XX001)"),
    ("bad_list_rep_cont_v2", "l bigint[]",
     'Column "l" DATA_PAGE_V2 page holds repetition level 2, above the column\'s maximum repetition level of 1',
     "a repetition level above the maximum inside a list, DATA_PAGE_V2, is refused as corrupt (XX001)"),
]

_LEVEL = re.compile(r"DATA_PAGE(?:_V2)? page holds [a-z]+ level [0-9]+, "
                    r"above the column's maximum [a-z]+ level of [0-9]+")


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
    """-> md5 of the sorted row texts, EMPTY for no rows."""
    return _value(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                       f"FROM (SELECT _row::text AS t FROM ( {query} ) _row) _s")


def _refusal(dsn, sql):
    """-> "SQLSTATE | row group N | Column "c" <the level the detail names>", or
    NO ERROR. Each part is the whole message or detail when its pattern misses."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(f"no sqlstate ({_message(exc)})")
        msg = exc.diag.message_primary or ""
        det = exc.diag.message_detail or ""
        rg = re.search(r"row group [0-9]+", msg)
        col = re.match(r'Column "[^"]*"', det)
        lvl = _LEVEL.search(det)
        return (f"{exc.sqlstate} | {rg.group(0) if rg else msg} | "
                f"{col.group(0) if col else ''} {lvl.group(0) if lvl else det}")
    return "NO ERROR"


def _crashes(cluster):
    try:
        text = (cluster.datadir / "server.log").read_text(errors="replace")
    except OSError as exc:
        return query_error(f"server log unreadable: {exc}")
    return sum(1 for line in text.splitlines() if "terminated by signal" in line)


def _survived(cluster, dsn, before):
    """-> "1" when the server answers and no backend died since `before`."""
    up = _value(dsn, "SELECT 1")
    now = _crashes(cluster)
    if not (isinstance(before, int) and isinstance(now, int)):
        return "no (crash count unreadable)"
    if up == "1" and now == before:
        return "1"
    return f"no ([{up}], {now - before} backend crashes)"


def _manifest(w):
    try:
        return [line.split() for line in (w / "manifest.txt").read_text().splitlines()]
    except OSError:
        return []


def _premises(man):
    r = {}
    n = 0
    for m in man:
        if not re.match(r"bad_(flat|list)_", m[0]):
            continue
        want = "v1" if m[0].endswith("_v1") else "v2"
        mx = int(m[3] if m[4] == "rep" else m[2])
        kind = "bp" if "_bp_" in m[0] else "rle"
        strm = "rep" if "_rep_" in m[0] else "def"
        if m[1] == want and m[4] == strm and m[5] == kind and int(m[7]) == mx + 1:
            n += 1
    r["bad"] = str(n)
    ice = [m for m in man if m[0] == "ice_bad"]
    r["ice_bad"] = " ".join([ice[0][i] for i in (1, 2, 4, 5, 7)]) if ice else query_error("no ice_bad line")
    n = 0
    for m in man:
        if re.fullmatch(r"(flat|list)_v[12]|ice", m[0]):
            mx = m[3] if m[4] == "rep" else m[2]
            seen = m[6].split("=")[1]
            at = int(m[7].split("=")[1])
            if seen == mx and at > 0:
                n += 1
    r["intact"] = str(n)
    r["kinds"] = "\n".join(sorted({m[5] for m in man if re.fullmatch(r"list_v[12]", m[0]) and m[4] == "def"}))
    r["req"] = "".join(f"{m[0]} {m[5]} {m[6]};" for m in man if m[0].endswith("req_v2"))
    return r


@pytest.fixture(scope="module")
def lvl(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        start = _crashes(pgc_cluster)
        w = server_dir / "lvl"
        w.mkdir(exist_ok=True)
        w.chmod(0o777)
        subprocess.run([sys.executable, str(CRAFTER), str(w), str(WAREHOUSE)],
                       capture_output=True, text=True)
        for p in [w, *w.rglob("*")]:
            p.chmod(0o755 if p.is_dir() else 0o644)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            conn.execute("CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
        r = _premises(_manifest(w))
        loaded = 0
        for f, cols in (("flat_v1", "a bigint"), ("flat_v2", "a bigint"), ("list_v1", "l bigint[]"),
                        ("list_v2", "l bigint[]"), ("req_v2", "a bigint")):
            try:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    conn.execute(f"CREATE TABLE o_{f} ({cols})")
                    conn.execute(f"COPY o_{f} FROM '{w}/{f}.tsv'")
                    if conn.execute(f"SELECT count(*) FROM o_{f}").fetchone()[0] == 200:
                        loaded += 1
            except psycopg.Error:
                pass
        r["loaded"] = str(loaded)
        for f, cols, ora, _name in INTACT:
            r[f"read {f}"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/{f}.parquet') AS t({cols})")
            r[f"ora {f}"] = _set_hash(dsn, f"SELECT * FROM o_{ora}")
        before = _crashes(pgc_cluster)
        for f, cols, _want, _name in MALFORMED:
            r[f] = _refusal(dsn, "SELECT md5(string_agg(t::text, ',')) FROM "
                                 f"pgcolumnar.read_parquet('{w}/{f}.parquet') AS t({cols})")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE imp_ok (a bigint) USING pgcolumnar")
            conn.execute("CREATE TABLE imp_bad (a bigint) USING pgcolumnar")
            conn.execute("CREATE TABLE imp_lbad (l bigint[]) USING pgcolumnar")
            conn.execute(f"CREATE FOREIGN TABLE f_ok (l bigint[]) SERVER pq OPTIONS (path '{w}/list_v2.parquet')")
            conn.execute("CREATE FOREIGN TABLE f_bad (a bigint) SERVER pq "
                         f"OPTIONS (path '{w}/bad_flat_rle_v2.parquet')")
            conn.execute("CREATE FOREIGN TABLE f_lbad (l bigint[]) SERVER pq "
                         f"OPTIONS (path '{w}/bad_list_rep_cont_v1.parquet')")
        imported = _value(dsn, f"SELECT pgcolumnar.import_parquet('imp_ok', '{w}/flat_v1.parquet')")
        r["imp ok"] = f"{imported} {_set_hash(dsn, 'SELECT * FROM imp_ok')}"
        ref = _refusal(dsn, f"SELECT pgcolumnar.import_parquet('imp_bad', '{w}/bad_flat_rle_v1.parquet')")
        r["imp bad"] = f"{ref} | rows {_value(dsn, 'SELECT count(*) FROM imp_bad')}"
        ref = _refusal(dsn, f"SELECT pgcolumnar.import_parquet('imp_lbad', '{w}/bad_list_rep_cont_v2.parquet')")
        r["imp lbad"] = f"{ref} | rows {_value(dsn, 'SELECT count(*) FROM imp_lbad')}"
        r["fdw ok"] = _set_hash(dsn, "SELECT * FROM f_ok")
        r["fdw bad"] = _refusal(dsn, "SELECT md5(string_agg(a::text, ',')) FROM f_bad")
        r["fdw lbad"] = _refusal(dsn, "SELECT md5(string_agg(l::text, ',')) FROM f_lbad")
        mds = {d: sorted((w / d / "db" / "events" / "metadata").glob("*.metadata.json")) for d in ("ice", "ice_bad")}
        cols = "id bigint, region text, amount int"
        if mds["ice"] and mds["ice_bad"]:
            r["ice ok"] = _value(dsn, "SELECT string_agg(id || '/' || region || '/' || amount, ',' ORDER BY id) "
                                      f"FROM pgcolumnar.iceberg_scan('{mds['ice'][-1]}') AS t({cols})")
            r["ice bad"] = _refusal(dsn, "SELECT md5(string_agg(t::text, ',')) FROM "
                                         f"pgcolumnar.iceberg_scan('{mds['ice_bad'][-1]}') AS t({cols})")
        else:
            r["ice ok"] = r["ice bad"] = query_error("the crafter wrote no Iceberg table")
        r["malformed survived"] = _survived(pgc_cluster, dsn, before)
        r["all survived"] = _survived(pgc_cluster, dsn, start)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _lvl(request, expect):
    """-> the fixture, or None after declining under the shell's skip name."""
    if expect.require_module(
            "pyarrow.parquet",
            name="pyarrow not available; the level-bounds suite needs it to write and read the files") is None:
        return None
    return request.getfixturevalue("lvl")  # after the decline: the crafter needs pyarrow


def test_each_malformed_file_holds_a_level_one_above_its_maximum(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["bad"], "10", "premise: each malformed file holds a level one above its maximum, "
                                "in the run kind and page version it names")


def test_the_malformed_iceberg_data_file_holds_level_2(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["ice_bad"], "v1 1 def rle 2",
                "premise: the malformed Iceberg data file holds definition level 2 where the maximum is 1")


def test_every_intact_level_stream_reaches_its_maximum(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["intact"], "7", "premise: every intact level stream reaches its maximum and nothing above it")


def test_the_list_file_holds_rle_and_bit_packed_runs(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["kinds"], "rle+bp",
                "premise: the list file's definition levels hold both RLE and bit-packed runs")


def test_the_required_page_carries_level_bytes(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["req"], "req_v2 0 required=1;bad_req_v2 3 required=1;",
                "premise: the REQUIRED page carries 3 level bytes, and its control none")


def test_every_level_oracle_table_holds_the_rows_pyarrow_read(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["loaded"], "5", "premise: every oracle table holds the 200 rows pyarrow read")


@pytest.mark.parametrize("f,cols,ora,name", INTACT)
def test_each_intact_file_reads_as_pyarrow_reads_it(f, cols, ora, name, request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r[f"read {f}"], r[f"ora {f}"], name)


@pytest.mark.parametrize("f,cols,want,name", MALFORMED)
def test_each_level_above_the_maximum_is_refused(f, cols, want, name, request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r[f], f"XX001 | row group 0 | {want}", name)


def test_import_parquet_loads_the_intact_flat_file(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["imp ok"], f"200 {r['ora flat_v1']}", "import_parquet loads the intact flat file as pyarrow reads it")


def test_import_parquet_refuses_a_definition_level_above_the_maximum(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["imp bad"], f"XX001 | row group 0 | {DEF2} | rows 0",
                "import_parquet refuses a definition level above the maximum (XX001), and loads no row")


def test_import_parquet_refuses_a_repetition_level_above_the_maximum(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["imp lbad"], f"XX001 | row group 0 | {LR_V2} | rows 0",
                "import_parquet refuses a repetition level above the maximum (XX001), and loads no row")


def test_the_foreign_table_reads_the_intact_list_file(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["fdw ok"], r["ora list_v2"], "the foreign table reads the intact list file as pyarrow reads it")


def test_the_foreign_table_refuses_a_definition_level_above_the_maximum(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["fdw bad"], f"XX001 | row group 0 | {DEF2_V2}",
                "the foreign table refuses a definition level above the maximum (XX001)")


def test_the_foreign_table_refuses_a_repetition_level_above_the_maximum(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["fdw lbad"], f"XX001 | row group 0 | {LR}",
                "the foreign table refuses a repetition level above the maximum (XX001)")


def test_iceberg_scan_reads_the_rewritten_table(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["ice ok"], "1/eu/10,2/eu/20,3/us/30,4/us/40,5/us/50",
                "iceberg_scan reads the table with its data file rewritten uncompressed")


def test_iceberg_scan_refuses_a_definition_level_above_the_maximum(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["ice bad"], "XX001 | row group 0 | " + DEF2.replace('"a"', '"id"'),
                "iceberg_scan refuses a data file with a definition level above the maximum (XX001)")


def test_no_backend_died_reading_the_malformed_files(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["malformed survived"], "1", "no backend died reading the malformed files")


def test_no_backend_died_in_the_whole_suite(request, expect):
    r = _lvl(request, expect)
    if r is None:
        return
    expect.text(r["all survived"], "1", "no backend died in the whole suite")
