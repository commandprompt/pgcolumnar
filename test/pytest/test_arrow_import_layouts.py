"""pgcolumnar.import_arrow reads the large, view and run-end encoded Arrow layouts
(#2119). The pytest twin of `test/arrow_import_layouts.sh`, every check by the shell's
name, one test per check.

import_arrow read only the 32-bit offset layouts. large_string, large_binary and
large_list (64-bit offsets, which polars writes by default), string_view and
binary_view (16-byte views over variadic buffers, which recent pyarrow and DuckDB
write) and run-end encoded columns were refused with 42804.

The files come from `test/arrow_layout_fixtures.py`. Each layout file has a baseline,
the same values in the matching 32-bit layout, and a test passes when the layout file
imports to the same rows, by md5, as its baseline does. A premise shows that each
baseline imports with the md5 of pyarrow's own reading, rendered here. Every file has
NULLs and three record batches, and each family is read from a stream and from an IPC
file. A malformed file must be refused with XX001 naming its problem, store no row,
and leave the server up: the crash test imports every one of them and counts
"terminated by signal" in the server log over those imports. list_view and
large_list_view are still not read and stay refused with 42804.

Every test needs pyarrow and declines by name without it.
"""
import hashlib
import pathlib
import subprocess
import sys
import time

import psycopg
import pytest

GENERATOR = pathlib.Path(__file__).resolve().parents[1] / "arrow_layout_fixtures.py"
M = "columnar: malformed Arrow IPC file:"
BASELINES = ["strings", "hand_strings", "lists", "ree_plain", "pair_plain"]
LAYOUTS = ["large_strings", "large_strings_file", "views", "views_file", "hand_views",
           "large_lists", "large_lists_file", "ree", "ree_file", "ree_struct"]


@pytest.fixture(scope="module")
def fixtures(server_dir):
    """-> {name: (path, coldef, facts)} written by the generator, or {} when it
    cannot run (pyarrow absent: each test declines first)."""
    out = server_dir / "layouts"
    out.mkdir(exist_ok=True)
    out.chmod(0o755)
    res = subprocess.run([sys.executable, str(GENERATOR), str(out)],
                         capture_output=True, text=True, timeout=300)
    got = {}
    for line in res.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 6:
            got[parts[0]] = (parts[1], parts[2], parts[5])
    return got


@pytest.fixture(autouse=True)
def _server_up(pgc_cluster):
    """Wait out a crash recovery an earlier test caused, at most 60 s, before this
    test connects: autouse runs before pgc_conn, so each refusal reports on its own
    file and not on the restart."""
    for _ in range(60):
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True, connect_timeout=5) as c:
                c.execute("SELECT 1")
            return
        except psycopg.Error:
            time.sleep(1)


def _pyarrow(expect):
    return expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow layout suite builds its files with it")


# ---- the oracle: PostgreSQL's text output of each value, as pyarrow reads it ----
def _quote_array_elem(s):
    if s == "" or s.upper() == "NULL" or any(c in s for c in '{},"\\ \t\n\r\v\f'):
        return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return s


def _quote_record_field(s):
    if s == "" or any(c in s for c in '(),"\\ \t\n\r\v\f'):
        return '"' + s.replace("\\", "\\\\").replace('"', '""') + '"'
    return s


def _render(v):
    if v is None:
        return "\\N"
    if isinstance(v, bytes):
        return "\\x" + v.hex()
    if isinstance(v, list):
        return "{" + ",".join("NULL" if e is None else _quote_array_elem(_render(e)) for e in v) + "}"
    if isinstance(v, dict):
        return "(" + ",".join("" if e is None else _quote_record_field(_render(e))
                              for e in v.values()) + ")"
    return str(v)


def _oracle(pa, path):
    """-> "<rows>|<md5>" of pyarrow's own reading of the file."""
    with open(path, "rb") as f:
        head = f.read(6)
    reader = pa.ipc.open_file(path) if head == b"ARROW1" else pa.ipc.open_stream(path)
    table = reader.read_all()
    cols = [c.to_pylist() for c in table.columns]
    lines = ["|".join(_render(c[r]) for c in cols) for r in range(table.num_rows)]
    return f"{table.num_rows}|{hashlib.md5(chr(10).join(lines).encode()).hexdigest()}"


def _fact(fixtures, name, key):
    for kv in fixtures.get(name, ("", "", ""))[2].split():
        if kv.startswith(key + "="):
            return kv.split("=", 1)[1]
    return f"(no {key} for {name})"


def _one(conn, sql):
    row = conn.execute(sql).fetchone()
    return None if row is None else row[0]


def _load(conn, fixtures, name):
    """-> the import's row count, or "SQLSTATE message|rows stored" when refused,
    into the fresh table ai_<name>; (n, None) or (None, refusal)."""
    path, cols, _ = fixtures[name]
    t = f"ai_{name}"
    conn.execute(f"DROP TABLE IF EXISTS {t}")
    conn.execute(f"CREATE TABLE {t} ({cols}) USING pgcolumnar")
    try:
        return _one(conn, f"SELECT pgcolumnar.import_arrow('{t}', '{path}')"), None
    except psycopg.Error as e:
        if e.sqlstate is None:		# no server error: the connection was lost
            return None, f"{str(e).splitlines()[0] if str(e) else type(e).__name__}|?"
        return None, f"{e.sqlstate} {e.diag.message_primary}|{_one(conn, f'SELECT count(*) FROM {t}')}"


def _import(conn, fixtures, name):
    """-> "<rows imported>|<md5 of the table>", or "<SQLSTATE message>|<rows stored>"."""
    if name not in fixtures:
        return f"(no fixture {name})"
    n, refused = _load(conn, fixtures, name)
    if refused is not None:
        return refused
    names = [c.strip().split()[0] for c in fixtures[name][1].split(",")]
    expr = ", ".join(f"coalesce({c}::text, '\\N')" for c in names)
    md5 = _one(conn, f"SELECT md5(string_agg(concat_ws('|', {expr}), E'\\n' ORDER BY rid)) FROM ai_{name}")
    return f"{n}|{md5}"


def _values(conn, fixtures, name, col):
    """-> "<rows imported>|<the column's values in rid order, comma-joined>"."""
    if name not in fixtures:
        return f"(no fixture {name})"
    n, refused = _load(conn, fixtures, name)
    head = refused.split("|")[0] if refused is not None else str(n)
    vals = _one(conn, f"SELECT string_agg({col}::text, ',' ORDER BY rid) FROM ai_{name}")
    return f"{head}|{'' if vals is None else vals}"


@pytest.fixture
def conn(pgc_conn):
    pgc_conn.execute("DROP TYPE IF EXISTS ail_pair CASCADE")
    pgc_conn.execute("CREATE TYPE ail_pair AS (x int, y text)")
    return pgc_conn


def _arm(conn, fixtures, expect, fixture):
    """-> (the layout file's import, its baseline's import)."""
    if _pyarrow(expect) is None:
        return None
    return _import(conn, fixtures, fixture), _import(conn, fixtures, _fact(fixtures, fixture, "base"))


# ---- premises -----------------------------------------------------------------
def test_layout_generator_wrote_every_file(fixtures, expect):
    if _pyarrow(expect) is None:
        return
    expect.text(str(len(fixtures)), "50", "premise: the fixture generator wrote all 50 files")


def test_premise_baselines(conn, fixtures, expect):
    pa = _pyarrow(expect)
    if pa is None:
        return
    ok = [b for b in BASELINES
          if b in fixtures and _import(conn, fixtures, b) == _oracle(pa, fixtures[b][0])]
    expect.text(" ".join(ok), " ".join(BASELINES),
                "premise: each 32-bit baseline imports with the md5 of pyarrow's reading")


def test_premise_layouts_match(fixtures, expect):
    pa = _pyarrow(expect)
    if pa is None:
        return
    ok = [lay for lay in LAYOUTS
          if lay in fixtures and _fact(fixtures, lay, "base") in fixtures
          and _oracle(pa, fixtures[lay][0]) == _oracle(pa, fixtures[_fact(fixtures, lay, "base")][0])]
    expect.text(" ".join(ok), " ".join(LAYOUTS),
                "premise: pyarrow reads each layout file as the same rows as its baseline")


def test_premise_variadic(fixtures, expect):
    if _pyarrow(expect) is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'views', 'variadic')} {_fact(f, 'views_file', 'variadic')} "
                f"{_fact(f, 'hand_views', 'variadic')} {_fact(f, 'large_lists', 'variadic')}",
                "2,2 2,2 3 4",
                "premise: the view columns span several variadic buffers per batch")


def test_premise_ree_types(fixtures, expect):
    if _pyarrow(expect) is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'ree', 'type.r16')} {_fact(f, 'ree', 'type.r32')} {_fact(f, 'ree', 'type.r64')} "
                f"{_fact(f, 'ree_file', 'format')} {_fact(f, 'ree_struct', 'type.p')}",
                "run_end_encoded<run_ends:int16,values:int32> run_end_encoded<run_ends:int32,values:string>"
                " run_end_encoded<run_ends:int64,values:int64> file"
                " struct<x:run_end_encoded<run_ends:int32,values:int32>,y:run_end_encoded<run_ends:int16,values:string>>",
                "premise: the run-end encoded files have int16, int32 and int64 run ends, and a struct of them")


def test_premise_layout_types(fixtures, expect):
    if _pyarrow(expect) is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'large_strings', 'type.s')} {_fact(f, 'large_strings', 'type.b')} "
                f"{_fact(f, 'views', 'type.s')} {_fact(f, 'views', 'type.b')} "
                f"{_fact(f, 'large_lists', 'type.a')} {_fact(f, 'large_lists', 'type.t')} "
                f"{_fact(f, 'large_lists', 'type.u')}",
                "large_string large_binary string_view binary_view large_list<item:int32>"
                " list<item:large_string> large_list<item:string_view>",
                "premise: the layout files are large_string, large_binary, string_view, binary_view and large_list")


# ---- large layouts: 64-bit offsets ---------------------------------------------
def test_large_strings(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "large_strings")
    if r:
        expect.text(r[0], r[1],
                    "large_string and large_binary columns import as their 32-bit baseline does, from a stream (#2119)")


def test_large_strings_file(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "large_strings_file")
    if r:
        expect.text(r[0], r[1],
                    "large_string and large_binary columns import as their 32-bit baseline does, from an IPC file (#2119)")


def test_spec_large_string(conn, fixtures, expect):
    if _pyarrow(expect) is None:
        return
    expect.text(_values(conn, fixtures, "spec_large_string", "s"), "2|hi,there",
                "a large_string ['hi','there'] imports as hi and there (#2119)")


# ---- views --------------------------------------------------------------------------
def test_views(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "views")
    if r:
        expect.text(r[0], r[1],
                    "string_view and binary_view columns, inline and out of line over several buffers,"
                    " import as their baseline does, from a stream (#2119)")


def test_views_file(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "views_file")
    if r:
        expect.text(r[0], r[1],
                    "string_view and binary_view columns, inline and out of line over several buffers,"
                    " import as their baseline does, from an IPC file (#2119)")


def test_hand_views(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "hand_views")
    if r:
        expect.text(r[0], r[1],
                    "string views laid out by hand, out of order over three buffers, import as their baseline does (#2119)")


# ---- lists ------------------------------------------------------------------------------
def test_large_lists(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "large_lists")
    if r:
        expect.text(r[0], r[1],
                    "large_list<int32>, list<large_string> and large_list<string_view> import as their list"
                    " baseline does, from a stream (#2119)")


def test_large_lists_file(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "large_lists_file")
    if r:
        expect.text(r[0], r[1],
                    "large_list<int32>, list<large_string> and large_list<string_view> import as their list"
                    " baseline does, from an IPC file (#2119)")


# ---- run-end encoded ----------------------------------------------------------------------
def test_ree(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "ree")
    if r:
        expect.text(r[0], r[1],
                    "run-end encoded columns with int16, int32 and int64 run ends and NULL values import as their"
                    " plain baseline does, from a stream (#2119)")


def test_ree_file(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "ree_file")
    if r:
        expect.text(r[0], r[1],
                    "run-end encoded columns with int16, int32 and int64 run ends and NULL values import as their"
                    " plain baseline does, from an IPC file (#2119)")


def test_ree_struct(conn, fixtures, expect):
    r = _arm(conn, fixtures, expect, "ree_struct")
    if r:
        expect.text(r[0], r[1], "a struct whose fields are run-end encoded imports as its plain baseline does (#2119)")


def test_spec_ree(conn, fixtures, expect):
    if _pyarrow(expect) is None:
        return
    expect.text(_values(conn, fixtures, "spec_ree", "r"), "3|1,1,2",
                "a run-end encoded [1,1,2] imports as three rows 1, 1 and 2 (#2119)")


# ---- compressed bodies (#2342 after #2340's field bound) -----------------------------------------
def test_premise_compressed_codecs(fixtures, expect):
    if _pyarrow(expect) is None:
        return
    got = " ".join(f"{_fact(fixtures, f + '_zstd', 'codec')} {_fact(fixtures, f + '_lz4', 'codec')}"
                   for f in ("large_strings", "views", "large_lists", "ree"))
    expect.text(got, "ZSTD LZ4_FRAME ZSTD LZ4_FRAME ZSTD LZ4_FRAME ZSTD LZ4_FRAME",
                "premise: the compressed layout files are ZSTD and LZ4_FRAME, one of each per layout")


def _compressed(conn, fixtures, expect, layout):
    """-> (the ZSTD and LZ4_FRAME files' imports, their baseline's import under each)."""
    if _pyarrow(expect) is None:
        return None
    base = _import(conn, fixtures, _fact(fixtures, layout + "_zstd", "base"))
    got = (f"zstd {_import(conn, fixtures, layout + '_zstd')} "
           f"lz4 {_import(conn, fixtures, layout + '_lz4')}")
    return got, f"zstd {base} lz4 {base}"


def test_compressed_large_strings(conn, fixtures, expect):
    r = _compressed(conn, fixtures, expect, "large_strings")
    if r:
        expect.text(r[0], r[1],
                    "large_string and large_binary columns with a ZSTD or LZ4_FRAME body import as their 32-bit"
                    " baseline does (#2342)")


def test_compressed_views(conn, fixtures, expect):
    r = _compressed(conn, fixtures, expect, "views")
    if r:
        expect.text(r[0], r[1],
                    "string_view and binary_view columns with a ZSTD or LZ4_FRAME body import as their baseline"
                    " does (#2342)")


def test_compressed_large_lists(conn, fixtures, expect):
    r = _compressed(conn, fixtures, expect, "large_lists")
    if r:
        expect.text(r[0], r[1],
                    "large_list<int32>, list<large_string> and large_list<string_view> with a ZSTD or LZ4_FRAME"
                    " body import as their list baseline does (#2342)")


def test_compressed_ree(conn, fixtures, expect):
    r = _compressed(conn, fixtures, expect, "ree")
    if r:
        expect.text(r[0], r[1],
                    "run-end encoded columns with a ZSTD or LZ4_FRAME body import as their plain baseline does"
                    " (#2342)")


# ---- layouts still not read -----------------------------------------------------------------
def test_list_view_refused(conn, fixtures, expect):
    if _pyarrow(expect) is None:
        return
    expect.text(_import(conn, fixtures, "list_view"),
                '42804 Arrow column "a" holds a list view, which pgcolumnar.import_arrow cannot read into type integer[]|0',
                "premise: a list_view column is still refused with 42804 naming the type")


def test_large_list_view_refused(conn, fixtures, expect):
    if _pyarrow(expect) is None:
        return
    expect.text(_import(conn, fixtures, "large_list_view"),
                '42804 Arrow column "a" holds a large list view, which pgcolumnar.import_arrow cannot read into'
                ' type integer[]|0',
                "premise: a large_list_view column is still refused with 42804 naming the type")


# ---- malformed files ---------------------------------------------------------------------
# fixture -> the refusal it must get, "SQLSTATE message|rows stored"
BAD = {
    "bad_large_past": f"XX001 {M} string/binary data runs past its buffer|0",
    "bad_large_decreasing": f"XX001 {M} offsets are not non-negative and non-decreasing|0",
    "bad_large_list_past": f"XX001 {M} value buffer too small for the row count|0",
    "bad_view_index": f"XX001 {M} view 2 names data buffer 5, but its column has 1|0",
    "bad_view_past": f"XX001 {M} view 2 reads 20 bytes at offset 2146435072, past the end of its 20-byte data buffer|0",
    "bad_view_inline13": f"XX001 {M} view 1 names data buffer 830041204, but its column has 1|0",
    "bad_view_negative": f"XX001 {M} view 2 has a negative length -1|0",
    "bad_view_prefix": f"XX001 {M} view 2 has a prefix that does not match its data|0",
    "bad_view_count": f"XX001 {M} variadic buffer count -1 is out of range|0",
    "bad_ree_repeat": f"XX001 {M} run 1 ends at 2, not after 2: run ends must be positive and strictly increasing|0",
    "bad_ree_short": f"XX001 {M} the last run end 5 is below the array length 6|0",
    "bad_ree_zero": f"XX001 {M} run 0 ends at 0, not after 0: run ends must be positive and strictly increasing|0",
    "bad_ree_negative": f"XX001 {M} run 0 ends at -5, not after 0: run ends must be positive and strictly increasing|0",
    "bad_ree_runs": f"XX001 {M} run end buffer too small for the run count|0",
    "bad_ree_length": f"XX001 {M} a run-end encoded array of 1099511627776 values where its parent holds 6|0",
}


# A compressed buffer that claims more than its field reads: 2^28 bytes under
# ZSTD, 2^20 under LZ4_FRAME, each within its codec's ratio bound (#2342).
def _over(conn, fixtures, expect, layout, buf):
    """-> (both codecs' outcomes, the refusal naming buffer buf under each)."""
    if _pyarrow(expect) is None:
        return None
    want = (f"zstd XX001 {M} compressed buffer {buf} claims an uncompressed length of 268435456 bytes, more than"
            f" its field can use|0 lz4 XX001 {M} compressed buffer {buf} claims an uncompressed length of 1048576"
            f" bytes, more than its field can use|0")
    got = (f"zstd {_import(conn, fixtures, 'over_' + layout + '_zstd')} "
           f"lz4 {_import(conn, fixtures, 'over_' + layout + '_lz4')}")
    return got, want


def test_over_claim_large(conn, fixtures, expect):
    r = _over(conn, fixtures, expect, "large", 4)
    if r:
        expect.text(r[0], r[1],
                    "a 4-row large_string column whose data buffer claims more than its last int64 offset is"
                    " refused with XX001, under ZSTD and LZ4_FRAME (#2342)")


def test_over_claim_view(conn, fixtures, expect):
    r = _over(conn, fixtures, expect, "view", 4)
    if r:
        expect.text(r[0], r[1],
                    "a 4-row string_view column whose variadic data buffer claims more than its views reach is"
                    " refused with XX001, under ZSTD and LZ4_FRAME (#2342)")


def test_over_claim_large_list(conn, fixtures, expect):
    r = _over(conn, fixtures, expect, "large_list", 5)
    if r:
        expect.text(r[0], r[1],
                    "a 4-row large_list column whose element buffer claims more than its last int64 offset is"
                    " refused with XX001, under ZSTD and LZ4_FRAME (#2342)")


def test_over_claim_ree(conn, fixtures, expect):
    r = _over(conn, fixtures, expect, "ree", 5)
    if r:
        expect.text(r[0], r[1],
                    "a run-end encoded column whose values buffer claims more than its runs is refused with"
                    " XX001, under ZSTD and LZ4_FRAME (#2342)")


def _bad(conn, fixtures, expect, fixture):
    if _pyarrow(expect) is None:
        return None
    return _import(conn, fixtures, fixture), BAD[fixture]


def test_bad_large_past(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_large_past")
    if r:
        expect.text(r[0], r[1], "a large_string offset of 2^40, past its data buffer, is refused with XX001 (#2119)")


def test_bad_large_decreasing(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_large_decreasing")
    if r:
        expect.text(r[0], r[1], "decreasing large_string offsets are refused with XX001 (#2119)")


def test_bad_large_list_past(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_large_list_past")
    if r:
        expect.text(r[0], r[1], "a large_list offset of 2^62, past its child array, is refused with XX001 (#2119)")


def test_bad_view_index(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_view_index")
    if r:
        expect.text(r[0], r[1], "a string view naming a data buffer out of range is refused with XX001 (#2119)")


def test_bad_view_past(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_view_past")
    if r:
        expect.text(r[0], r[1], "a string view reading past the end of its data buffer is refused with XX001 (#2119)")


def test_bad_view_inline13(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_view_inline13")
    if r:
        expect.text(r[0], r[1], "an inline string view whose length is raised to 13 is read as out of line and"
                    " refused with XX001 (#2119)")


def test_bad_view_negative(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_view_negative")
    if r:
        expect.text(r[0], r[1], "a string view with a negative length is refused with XX001 (#2119)")


def test_bad_view_prefix(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_view_prefix")
    if r:
        expect.text(r[0], r[1], "a string view whose prefix does not match its data is refused with XX001 (#2119)")


def test_bad_view_count(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_view_count")
    if r:
        expect.text(r[0], r[1], "a negative variadic buffer count is refused with XX001 (#2119)")


def test_bad_ree_repeat(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_ree_repeat")
    if r:
        expect.text(r[0], r[1], "run ends that repeat a value are refused with XX001 (#2119)")


def test_bad_ree_short(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_ree_short")
    if r:
        expect.text(r[0], r[1], "a last run end below the array length is refused with XX001 (#2119)")


def test_bad_ree_zero(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_ree_zero")
    if r:
        expect.text(r[0], r[1], "a run end of 0 is refused with XX001 (#2119)")


def test_bad_ree_negative(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_ree_negative")
    if r:
        expect.text(r[0], r[1], "a negative run end is refused with XX001 (#2119)")


def test_bad_ree_runs(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_ree_runs")
    if r:
        expect.text(r[0], r[1], "2^40 run ends in a 6-byte buffer are refused with XX001 (#2119)")


def test_bad_ree_length(conn, fixtures, expect):
    r = _bad(conn, fixtures, expect, "bad_ree_length")
    if r:
        expect.text(r[0], r[1], "a run-end encoded array longer than its batch is refused with XX001 (#2119)")


def _crashes(pgc_cluster):
    """-> how many backends the server log says died, or None when it can't be read:
    a blind count must not read as "no crashes"."""
    try:
        return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError:
        return None


def test_no_malformed_layout_file_crashed_the_server(pgc_cluster, fixtures, expect):
    """Imports every malformed file on a fresh connection each, because a crash ends
    every backend, then counts the crashes the server log reports over them."""
    if _pyarrow(expect) is None:
        return
    before = _crashes(pgc_cluster)
    for fixture in BAD:
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True, connect_timeout=10) as c:
                _import(c, fixtures, fixture)
        except psycopg.Error:
            pass
    after = _crashes(pgc_cluster)
    alive = "?"
    for _ in range(60):		# after a crash, the server answers once recovery ends
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True, connect_timeout=5) as c:
                alive = str(_one(c, "SELECT 1"))
            break
        except psycopg.Error as e:
            alive = f"no connection: {e}"
            time.sleep(1)
    got = f"{after - before} crashes, {alive}" if before is not None and after is not None \
        else f"{before} / {after}"
    expect.text(got, "0 crashes, 1", "no malformed large, view or run-end encoded file crashed the server (#2119)")
