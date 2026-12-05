"""zstd and lz4 are optional, and a build without them says so (#2385). The pytest twin
of `test/zstd_lz4_optional.sh`, every check by the shell's name.

The Makefile links libzstd and liblz4 when pkg-config finds them, and defines the
extension's own PGC_HAVE_ZSTD and PGC_HAVE_LZ4. `make PGC_WITHOUT_ZSTD=1` and
`make PGC_WITHOUT_LZ4=1` leave each out. The sources used to test PostgreSQL's
HAVE_LIBZSTD and HAVE_LIBLZ4, which pg_config.h defines on every server configured
--with-zstd/--with-lz4, so no build on such a server could leave them out. Where
pkg-config could not find the library, the calls were compiled anyway and left for the
dynamic loader, which found them in the postgres binary's own libzstd.

EVERY ARM RUNS IN BOTH KINDS OF BUILD. Whether the module links each library is read
from the installed .so (its undefined dynamic symbols), never from the code under test.
Each arm then expects what a build with the library answers, or what one without it
must answer: a columnar table asking for the codec is stored uncompressed and reads
back its rows; a chunk recorded as compressed with it is refused with 0A000; a Parquet
ZSTD or LZ4_RAW column, export_parquet's codec, and an Arrow IPC body are refused with
0A000. Premises pin which kind of build this must be: it links libzstd unless
PGC_WITHOUT_ZSTD=1, and liblz4 unless PGC_WITHOUT_LZ4=1.

THE CHUNK ARMS ARE FORGED IN THE CATALOG: a table written uncompressed has its chunks
recorded as zstd (3) or lz4 (2) in pgcolumnar.column_chunk, which the reader dispatches
on. No build without the library could write such a chunk itself.

The files come from `test/craft_zstd_lz4_optional.py`, run as a subprocess so this
module never imports pyarrow. ON A PRIVATE DATABASE; each test asserts one reading. A
failed reading is a query_error(), never a value.
"""
import os
import pathlib
import re
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_zstd_lz4_optional"
ROOT = pathlib.Path(__file__).resolve().parents[2]
CRAFTER = ROOT / "test" / "craft_zstd_lz4_optional.py"
COLS = "id int, s text"
ROWSQL = ("SELECT i, 'row-' || (i % 100) || '-' || repeat(md5((i % 13)::text), 4) "
          "FROM generate_series(1, 20000) i")
SWEEP = re.compile(r"^\s*#\s*(if|ifdef|ifndef|elif)\b.*\bHAVE_LIB(ZSTD|LZ4)\b")


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _outcome(dsn, sql, *before):
    """-> "<sqlstate>|<primary message>" when `sql`, or one of the statements `before` it
    in the same session, fails; "ok|<first value of sql>" when none does."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            for b in before:
                conn.execute(b)
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return f"{exc.sqlstate or '?'}|{exc.diag.message_primary or _message(exc)}"
    return f"ok|{'' if row is None or row[0] is None else row[0]}"


def _value(dsn, sql):
    o = _outcome(dsn, sql)
    return o[3:] if o.startswith("ok|") else query_error(o)


def _tool(argv):
    try:
        return subprocess.run(argv, capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as exc:
        return query_error(f"{argv[0]} failed: {exc}")


def _sweep():
    hits = []
    for f in sorted([*ROOT.glob("src/*.[ch]"), *ROOT.glob("objstore/*.[ch]")]):
        for n, line in enumerate(f.read_text(errors="replace").splitlines(), 1):
            if SWEEP.search(line):
                hits.append(f"{f.relative_to(ROOT)}:{n}:{line}")
    return "\n".join(hits) or "none"


@pytest.fixture(scope="module")
def zl(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes0 = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir / "zl"
        w.mkdir(exist_ok=True)
        w.chmod(0o777)
        crafted = subprocess.run([sys.executable, str(CRAFTER), str(w)], capture_output=True, text=True)
        facts = {}
        try:
            for line in (w / "facts.txt").read_text().splitlines():
                k, _, v = line.partition(" ")
                facts[k] = v
        except OSError as exc:
            facts = {"": f"facts.txt unreadable: {exc}; {crafted.stderr.strip()[-300:]}"}

        so = str(pathlib.Path(pgc_cluster.libdir) / "pgcolumnar.so")
        undef = _tool(["nm", "-D", "--undefined-only", so])
        undef = [ln.split()[-1] for ln in undef.splitlines() if ln.split()] \
            if isinstance(undef, str) else []
        needed = re.findall(r"\(NEEDED\).*\[(.*)\]", str(_tool(["readelf", "-d", so])))
        zstd = "yes" if any(s.startswith("ZSTD_") for s in undef) else "no"
        lz4 = "yes" if any(s.startswith("LZ4") for s in undef) else "no"

        def zs(linked, not_linked):
            return linked if zstd == "yes" else not_linked

        def lz(linked, not_linked):
            return linked if lz4 == "yes" else not_linked

        def pq_refusal(name, codec):
            return (f'0A000|Parquet file "{w}/{name}.parquet" column "id" is compressed with '
                    f"{codec}, which this build cannot decode")

        def ar_refusal(codec, lib):
            return (f"0A000|columnar: this build of pgcolumnar cannot read an Arrow body "
                    f"compressed with {codec}: it was built without {lib}")

        def codecs(t):
            return _value(dsn, "SELECT string_agg(DISTINCT block_codec::text, ',' ORDER BY "
                          "block_codec::text) FROM pgcolumnar.column_chunk WHERE storage_id = "
                          f"pgcolumnar.get_storage_id('{t}')")

        def rows(t):
            return _value(dsn, f"SELECT md5(string_agg(id || ':' || s, '|' ORDER BY id)) FROM {t}")

        def digest(src):
            return f"SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM {src}"

        def rp(name):
            return f"pgcolumnar.read_parquet('{w}/{name}.parquet') AS t({COLS})"

        def ra(name):
            return digest(f"pgcolumnar.read_arrow('{w}/{name}.arrows') AS t({COLS})")

        def forged(t):
            o = _outcome(dsn, f"SELECT md5(string_agg(s, '|' ORDER BY id)) FROM {t}")
            state, _, msg = o.partition("|")
            return f"{state}|{re.sub(r'(^|[^A-Za-z0-9_])-?[0-9]+', lambda m: m.group(1) + 'N', msg)}"

        r = {k: facts.get(k, f"unread ({facts.get('', 'no line')})") for k in ("pq_codecs", "arrow_codecs")}
        r["zstd"] = (zstd, "no" if os.environ.get("PGC_WITHOUT_ZSTD") == "1" else "yes")
        r["lz4"] = (lz4, "no" if os.environ.get("PGC_WITHOUT_LZ4") == "1" else "yes")
        r["zstd needed"] = (f"{zstd} {'yes' if any(n.startswith('libzstd.') for n in needed) else 'no'}",
                            f"{zstd} {zstd}")
        r["lz4 needed"] = (f"{lz4} {'yes' if any(n.startswith('liblz4.') for n in needed) else 'no'}",
                           f"{lz4} {lz4}")
        r["sweep"] = _sweep()

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            conn.execute(f"CREATE TABLE heap_src (id int, s text); INSERT INTO heap_src {ROWSQL}")
            for c in ("zstd", "lz4"):
                conn.execute(f"CREATE TABLE t_{c} (id int, s text) USING pgcolumnar "
                             f"WITH (compression = '{c}'); INSERT INTO t_{c} SELECT * FROM heap_src")
            for f in ("f_zstd", "f_lz4"):
                conn.execute(f"CREATE TABLE {f} (id int, s text) USING pgcolumnar "
                             f"WITH (compression = 'none'); INSERT INTO {f} SELECT * FROM heap_src")
        guc = "SELECT set_config('pgcolumnar.compression', '{}', false)"
        r["options"] = (
            f"{_value(dsn, guc.format('zstd'))} {_value(dsn, guc.format('lz4'))} "
            + _outcome(dsn, "SELECT 'made'",
                       "CREATE TABLE opt_z (a int) USING pgcolumnar WITH (compression = 'zstd')",
                       "CREATE TABLE opt_l (a int) USING pgcolumnar WITH (compression = 'lz4')"))
        want_rows = rows("heap_src")
        r["zstd codecs"] = (codecs("t_zstd"), zs("3", "0"))
        r["zstd rows"] = (rows("t_zstd"), want_rows)
        r["lz4 codecs"] = (codecs("t_lz4"), lz("2", "0"))
        r["lz4 rows"] = (rows("t_lz4"), want_rows)
        r["forge premise"] = f"{codecs('f_zstd')} {codecs('f_lz4')}"
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("UPDATE pgcolumnar.column_chunk SET block_codec = 3 "
                         "WHERE storage_id = pgcolumnar.get_storage_id('f_zstd')")
            conn.execute("UPDATE pgcolumnar.column_chunk SET block_codec = 2 "
                         "WHERE storage_id = pgcolumnar.get_storage_id('f_lz4')")
        r["forged zstd"] = (forged("f_zstd"), zs(
            "XX000|columnar: zstd decompression failed or produced the wrong length (expected N)",
            "0A000|columnar: this build was compiled without zstd support, but a chunk requires it"))
        r["forged lz4"] = (forged("f_lz4"), lz(
            "XX000|columnar: lz4 decompression produced N bytes, expected N",
            "0A000|columnar: this build was compiled without lz4 support, but a chunk requires it"))

        want_pq = _outcome(dsn, digest(rp("rows")))
        if not want_pq.startswith("ok|"):
            want_pq = query_error(f"the uncompressed copy did not read: {want_pq}")
        r["pq zstd"] = (_outcome(dsn, digest(rp("zstd"))), zs(want_pq, pq_refusal("zstd", "ZSTD")))
        r["pq lz4"] = (_outcome(dsn, digest(rp("lz4"))), lz(want_pq, pq_refusal("lz4", "LZ4_RAW")))

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE ex_src (id int, s text) USING pgcolumnar; INSERT INTO ex_src "
                         "SELECT id, 'row-' || (id % 100) || '-' || (id % 7) FROM generate_series(0, 19999) id")

        def export_as(codec):
            o = _outcome(dsn, f"SELECT pgcolumnar.export_parquet('ex_src', '{w}/ex_{codec}.parquet', "
                              f"compression => '{codec}')")
            return _outcome(dsn, digest(rp(f"ex_{codec}"))) if o.startswith("ok|") else o

        r["export zstd"] = (export_as("zstd"), zs(
            want_pq, "0A000|columnar: this build of pgcolumnar cannot write Parquet compression \"zstd\""))
        r["export lz4"] = (export_as("lz4_raw"), lz(
            want_pq, "0A000|columnar: this build of pgcolumnar cannot write Parquet compression \"lz4_raw\""))

        want_ar = _outcome(dsn, ra("rows"))
        r["ra zstd"] = (_outcome(dsn, ra("zstd")), zs(want_ar, ar_refusal("ZSTD", "zstd")))
        r["ra lz4"] = (_outcome(dsn, ra("lz4")), lz(want_ar, ar_refusal("LZ4_FRAME", "lz4")))

        def import_as(name):
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(f"CREATE TABLE ia_{name} (id int, s text) USING pgcolumnar")
            o = _outcome(dsn, f"SELECT pgcolumnar.import_arrow('ia_{name}', '{w}/{name}.arrows')")
            return _outcome(dsn, digest(f"ia_{name} t")) if o.startswith("ok|") else o

        r["ia zstd"] = (import_as("zstd"), zs(want_ar, ar_refusal("ZSTD", "zstd")))
        r["ia lz4"] = (import_as("lz4"), lz(want_ar, ar_refusal("LZ4_FRAME", "lz4")))
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes0
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _r(request, expect):
    if expect.require_module("pyarrow.parquet",
                             name="pyarrow not available; the zstd and lz4 suite needs it to write the files") is None:
        return None
    return request.getfixturevalue("zl")  # after the decline: the crafter needs pyarrow


def test_the_parquet_files_are_zstd_and_lz4_raw(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["pq_codecs"], "ZSTD LZ4",
                    "premise: zstd.parquet and lz4.parquet store every column as ZSTD and LZ4_RAW (pyarrow says LZ4)")


def test_the_arrow_files_are_zstd_and_lz4_frame(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["arrow_codecs"], "ZSTD LZ4_FRAME",
                    "premise: zstd.arrows and lz4.arrows carry ZSTD and LZ4_FRAME bodies")


def test_the_module_links_libzstd_unless_told_not_to(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["zstd"], "premise: the module links libzstd unless PGC_WITHOUT_ZSTD=1")


def test_the_module_links_liblz4_unless_told_not_to(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["lz4"], "premise: the module links liblz4 unless PGC_WITHOUT_LZ4=1")


def test_zstd_symbols_come_with_libzstd(request, expect):
    """A module that calls ZSTD_ functions without listing libzstd still loads: the
    postgres binary of a --with-zstd server has libzstd loaded already."""
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["zstd needed"],
                    "the module references ZSTD_ symbols exactly when it lists libzstd as needed")


def test_lz4_symbols_come_with_liblz4(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["lz4 needed"], "the module references LZ4 symbols exactly when it lists liblz4 as needed")


def test_no_source_tests_the_servers_macros(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["sweep"], "none", "no source tests PostgreSQL's HAVE_LIBZSTD or HAVE_LIBLZ4")


def test_the_setting_and_option_accept_zstd_and_lz4(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["options"], "zstd lz4 ok|made",
                    "pgcolumnar.compression and the table option still accept zstd and lz4")


def test_a_zstd_tables_chunks(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["zstd codecs"],
                    "a zstd table's chunks are zstd (3), or stored uncompressed (0) without libzstd")


def test_a_zstd_table_reads_back(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["zstd rows"], "a zstd table reads back its rows either way")


def test_an_lz4_tables_chunks(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["lz4 codecs"],
                    "an lz4 table's chunks are lz4 (2), or stored uncompressed (0) without liblz4")


def test_an_lz4_table_reads_back(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["lz4 rows"], "an lz4 table reads back its rows either way")


def test_the_tables_to_forge_are_uncompressed(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["forge premise"], "0 0", "premise: the tables to forge were written uncompressed")


def test_a_chunk_recorded_as_zstd(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["forged zstd"],
                    "a chunk recorded as zstd fails to decompress, or is refused with 0A000 without libzstd")


def test_a_chunk_recorded_as_lz4(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["forged lz4"],
                    "a chunk recorded as lz4 fails to decompress, or is refused with 0A000 without liblz4")


def test_read_parquet_zstd(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["pq zstd"], "read_parquet decodes a ZSTD file, or refuses it by name without libzstd")


def test_read_parquet_lz4_raw(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["pq lz4"], "read_parquet decodes an LZ4_RAW file, or refuses it by name without liblz4")


def test_export_parquet_zstd(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["export zstd"], "export_parquet writes ZSTD, or refuses it with 0A000 without libzstd")


def test_export_parquet_lz4_raw(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["export lz4"], "export_parquet writes LZ4_RAW, or refuses it with 0A000 without liblz4")


def test_read_arrow_zstd(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["ra zstd"], "read_arrow reads a ZSTD body, or refuses it with 0A000 without libzstd")


def test_read_arrow_lz4_frame(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["ra lz4"], "read_arrow reads an LZ4_FRAME body, or refuses it with 0A000 without liblz4")


def test_import_arrow_zstd(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["ia zstd"],
                    "import_arrow stores a ZSTD body's rows, or refuses it with 0A000 without libzstd")


def test_import_arrow_lz4_frame(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["ia lz4"],
                    "import_arrow stores an LZ4_FRAME body's rows, or refuses it with 0A000 without liblz4")


def test_no_backend_crashed_in_the_zstd_lz4_suite(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.num(r["crashes"], 0, "no backend was terminated by a signal")
