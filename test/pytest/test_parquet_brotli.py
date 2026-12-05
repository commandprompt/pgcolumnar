"""BROTLI-compressed Parquet pages decode with libbrotlidec (#2124, part 3). The pytest
twin of `test/parquet_brotli.sh`, every check by the shell's name.

libbrotlidec is optional, as lz4 and zstd are: the Makefile links it when pkg-config
finds it, and `make PGC_WITHOUT_BROTLI=1` builds without it. A build without it refuses
a BROTLI column by name with 0A000 (#2124, part 2).

EVERY ARM RUNS IN BOTH KINDS OF BUILD. Whether the module links libbrotlidec is read from
the installed .so itself (does it reference BrotliDecoderDecompress?), never from the
reader. Each arm then expects the decoded answer from a build that links it, and the
0A000 refusal from one that does not. A premise pins which kind this build must be: it
links libbrotlidec unless PGC_WITHOUT_BROTLI=1, the variable CI's leg without the
optional libraries sets.

THE DECODE RULE: the page header's uncompressed_page_size is bounded before any
allocation, the stream is decompressed in one shot into exactly that many bytes, and
any other output is refused with XX001. The hand-built pages claim one byte more and one
byte less than their stream decodes to, and one expands to 256 MiB while claiming 12
bytes; its arm also bounds the backend's peak memory.

The files come from `test/craft_parquet_brotli.py`, run as a subprocess so this module
never imports pyarrow: each test declines under the shell's skip name first, and only
then asks for the fixture.

ON A PRIVATE DATABASE; each test asserts one reading. A failed reading is a
query_error(), never a value: two failed reads never agree.
"""
import os
import pathlib
import re
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_brotli"
CRAFTER = pathlib.Path(__file__).resolve().parents[1] / "craft_parquet_brotli.py"
COLS = "id int, grp int, val float8, s text"
BAD = "XX001|could not decode Parquet column 0 in row group 0"
HWM = r"SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _outcome(dsn, sql):
    """-> "<sqlstate>|<primary message>" when `sql` fails, "ok|<first value>" when not."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return f"{exc.sqlstate or '?'}|{exc.diag.message_primary or _message(exc)}"
    return f"ok|{'' if row is None or row[0] is None else row[0]}"


def _bomb_peak(dsn, sql):
    """One session reads the backend's peak resident memory, runs `sql`, and reads the
    peak again: "<sqlstate> peak under 64 MB", or the growth, or why it was not read."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            base = int(conn.execute(HWM).fetchone()[0])
            try:
                conn.execute(sql).fetchall()
                state = "ok"
            except psycopg.Error as exc:
                state = exc.sqlstate or "?"
            peak = int(conn.execute(HWM).fetchone()[0])
    except (psycopg.Error, TypeError, ValueError) as exc:
        return query_error(f"no reading: {_message(exc)}")
    grew = peak - base
    return f"{state} peak under 64 MB" if grew < 65536 else f"{state} peak rose {grew} kB"


@pytest.fixture(scope="module")
def pb(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes0 = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir / "pb"
        w.mkdir(exist_ok=True)
        w.chmod(0o777)
        crafted = subprocess.run([sys.executable, str(CRAFTER), str(w)], capture_output=True, text=True)
        for f in w.iterdir():
            f.chmod(0o644)
        facts = {}
        try:
            for line in (w / "facts.txt").read_text().splitlines():
                k, _, v = line.partition(" ")
                facts[k] = v
        except OSError as exc:
            facts = {"": f"facts.txt unreadable: {exc}; {crafted.stderr.strip()[-300:]}"}

        so = pathlib.Path(pgc_cluster.libdir) / "pgcolumnar.so"
        try:
            linked = "yes" if b"BrotliDecoderDecompress" in so.read_bytes() else "no"
        except OSError as exc:
            linked = f"unread: {exc}"
        want_linked = "no" if os.environ.get("PGC_WITHOUT_BROTLI") == "1" else "yes"

        def either(when_linked, name, column):
            if linked == "yes":
                return when_linked
            return (f'0A000|Parquet file "{w}/{name}.parquet" column "{column}" is compressed '
                    "with BROTLI, which this build cannot decode")

        def digest(src):
            return f"SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM {src}"

        def rp(name):
            return f"pgcolumnar.read_parquet('{w}/{name}.parquet') AS t({COLS})"

        def hb(name):
            return (f"SELECT string_agg(a::text, ',' ORDER BY a) FROM "
                    f"pgcolumnar.read_parquet('{w}/{name}.parquet') AS t(a int)")

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            conn.execute("CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
            conn.execute(f"CREATE FOREIGN TABLE f_brotli ({COLS}) SERVER pq "
                         f"OPTIONS (path '{w}/brotli.parquet')")
            conn.execute(f"CREATE TABLE ip ({COLS}) USING pgcolumnar")

        r = {k: facts.get(k, f"unread ({facts.get('', 'no line')})")
             for k in ("brotli_codecs", "rows_codecs", "rows_count", "allnull", "hb_ok_values", "bomb",
                       "trunc", "v2")}
        r["linked"], r["want linked"] = linked, want_linked
        want = _outcome(dsn, digest(rp("rows")))
        if not want.startswith("ok|"):
            want = query_error(f"the uncompressed copy did not read: {want}")
        r["rp"] = (_outcome(dsn, digest(rp("brotli"))), either(want, "brotli", "id"))
        r["fdw"] = (_outcome(dsn, digest("f_brotli t")), either(want, "brotli", "id"))
        imp = _outcome(dsn, f"SELECT pgcolumnar.import_parquet('ip', '{w}/brotli.parquet')")
        if imp.startswith("ok|"):
            imp = _outcome(dsn, digest("ip t"))
        r["import"] = (imp, either(want, "brotli", "id"))
        r["allnull rows"] = (_outcome(dsn, "SELECT count(*) || '|' || count(s) FROM pgcolumnar.read_parquet("
                                       f"'{w}/allnull.parquet') AS t(id bigint, s text)"),
                             either("ok|3|0", "allnull", "id"))
        def v2d(name):
            return (f"SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM "
                    f"pgcolumnar.read_parquet('{w}/{name}.parquet') AS t(id int, s text)")

        want2 = _outcome(dsn, v2d("v2_plain"))
        if not want2.startswith("ok|"):
            want2 = query_error(f"the uncompressed v2 copy did not read: {want2}")
        r["v2 rows"] = (_outcome(dsn, v2d("v2")), either(want2, "v2", "id"))
        r["hb trunc"] = (_outcome(dsn, hb("hb_trunc")), either(BAD, "hb_trunc", "a"))
        r["hb ok"] = (_outcome(dsn, hb("hb_ok")), either("ok|1,2,3", "hb_ok", "a"))
        r["hb long"] = (_outcome(dsn, hb("hb_long")), either(BAD, "hb_long", "a"))
        r["hb short"] = (_outcome(dsn, hb("hb_short")), either(BAD, "hb_short", "a"))
        r["hb bomb"] = (_outcome(dsn, hb("hb_bomb")), either(BAD, "hb_bomb", "a"))
        r["bomb peak"] = (_bomb_peak(dsn, hb("hb_bomb")),
                          "XX001 peak under 64 MB" if linked == "yes" else "0A000 peak under 64 MB")
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes0
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _r(request, expect):
    if expect.require_module("pyarrow.parquet",
                             name="pyarrow not available; brotli suite needs it to write the files") is None:
        return None
    return request.getfixturevalue("pb")  # after the decline: the crafter needs pyarrow


def test_the_brotli_file_is_brotli_throughout(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["brotli_codecs"], "BROTLI,BROTLI,BROTLI,BROTLI",
                    "premise: brotli.parquet stores every column as BROTLI")


def test_the_rows_file_is_the_same_rows_uncompressed(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(f"{r['rows_codecs']} {r['rows_count']}",
                    "UNCOMPRESSED,UNCOMPRESSED,UNCOMPRESSED,UNCOMPRESSED 20000",
                    "premise: rows.parquet holds the same 20000 rows uncompressed")


def test_pyarrow_reads_the_hand_built_page(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["hb_ok_values"], "1,2,3", "premise: pyarrow reads the hand-built BROTLI page as 1,2,3")


def test_the_allnull_files_s_is_brotli_with_a_dictionary_page(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["allnull"], "BROTLI dict", "premise: allnull.parquet's s is BROTLI with a dictionary page")


def test_the_bomb_page_expands_to_256_mib_and_states_12(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["bomb"], "268435456 12",
                    "premise: the bomb page's stream expands to 268435456 bytes and its header states 12")


def test_the_cut_page_lost_only_its_last_meta_block_byte(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["trunc"], "03 refused",
                    "premise: the cut page lost only its stream's final empty meta-block byte (03), "
                    "and pyarrow refuses it")


def test_the_v2_file_has_v2_pages_and_nulls(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["v2"], "3,3 1667",
                    "premise: v2.parquet's first data pages are DATA_PAGE_V2 and s holds 1667 NULLs")


def test_the_module_links_libbrotlidec_unless_told_not_to(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["linked"], r["want linked"],
                    "premise: the module links libbrotlidec unless PGC_WITHOUT_BROTLI=1")


def test_read_parquet_decodes_a_brotli_file(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["rp"], "read_parquet decodes a BROTLI file to its uncompressed copy's rows, "
                    "or refuses it by name without libbrotlidec")


def test_the_foreign_table_decodes_a_brotli_file(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["fdw"], "the foreign table decodes the BROTLI file to the same rows, "
                    "or refuses it by name without libbrotlidec")


def test_import_parquet_stores_a_brotli_files_rows(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["import"], "import_parquet stores the BROTLI file's rows, "
                    "or refuses it by name without libbrotlidec")


def test_an_all_null_brotli_column_reads(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["allnull rows"], "an all-NULL BROTLI column reads as 3 rows, none non-NULL")


def test_read_parquet_decodes_a_brotli_v2_file(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["v2 rows"], "read_parquet decodes a BROTLI data page v2 file to its uncompressed copy's rows")


def test_the_hand_built_page_reads(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["hb ok"], "the hand-built BROTLI page reads as 1,2,3")


def test_a_page_stating_one_byte_more_is_refused(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["hb long"],
                    "a BROTLI page whose header states one byte more than its stream holds is refused with XX001")


def test_a_page_stating_one_byte_less_is_refused(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["hb short"],
                    "a BROTLI page whose header states one byte less than its stream holds is refused with XX001")


def test_a_page_cut_before_its_last_meta_block_is_refused(request, expect):
    """The decoder has written all 12 bytes when the cut stream runs out, so only its
    result refuses it: a streaming decode that accepted NEEDS_MORE_INPUT would read it."""
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["hb trunc"], "a BROTLI page cut before its final empty meta-block byte is refused with XX001")


def test_a_bomb_page_is_refused(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["hb bomb"],
                    "a BROTLI page that expands to 256 MiB while its header states 12 bytes is refused with XX001")


def test_refusing_the_bomb_keeps_peak_memory_low(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["bomb peak"], "refusing that page raises the backend's peak memory by less than 64 MB")


def test_no_backend_crashed_reading_brotli(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.num(r["crashes"], 0, "no backend was terminated by a signal")
