"""zlib is optional, and a build without it says so (#2389). The pytest twin of
`test/zlib_optional.sh`, every check by the shell's name.

The Makefile links zlib when pkg-config finds it, and defines the extension's own
PGC_HAVE_ZLIB; `make PGC_WITHOUT_ZLIB=1` leaves it out. The sources used to test
PostgreSQL's HAVE_LIBZ, which pg_config.h defines on every server built with zlib, and
the Avro and Puffin readers used zlib with no test at all, so a build without zlib did
not compile.

THE CRCs NEED NO zlib: they are the standard CRC-32, zlib's crc32 when linked and
PostgreSQL's TRADITIONAL_CRC32 otherwise (src/columnar_crc32.h).
So a snappy Avro manifest and a Puffin deletion vector read the same in either build,
and a wrong CRC is refused in either. Without zlib an Avro deflate block, a gzip
metadata.json, and a Parquet GZIP page or export are refused with 0A000, by name.

EVERY ARM RUNS IN BOTH KINDS OF BUILD. Whether the module links zlib is read from the
installed .so, never from the code under test, and a premise ties it to
PGC_WITHOUT_ZLIB. Each quoted path in a refusal is cut to its last component, as the
shell suite cuts it.

The files come from `test/craft_zlib_optional.py`, run as a subprocess so this module
never imports pyarrow. ON A PRIVATE DATABASE; each test asserts one reading. A failed
reading is a query_error(), never a value.
"""
import json
import os
import pathlib
import re
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_zlib_optional"
ROOT = pathlib.Path(__file__).resolve().parents[2]
CRAFTER = ROOT / "test" / "craft_zlib_optional.py"
ORACLE = ROOT / "test" / "fixtures" / "iceberg" / "warehouse_del" / "expected_deletes.json"
COLS = "id int, s text"
SWEEP = re.compile(r"^\s*#\s*(if|ifdef|ifndef|elif)\b.*\bHAVE_LIBZ\b")
INCLUDE = re.compile(r"^\s*#\s*include\s*<zlib\.h>")
GUARD = re.compile(r"^\s*#\s*ifdef\s+PGC_HAVE_ZLIB")
ZSYM = re.compile(r"^(inflate|deflate|crc32|adler32)")


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _outcome(dsn, sql):
    """-> "<sqlstate>|<primary message, paths cut to their last component>" when `sql`
    fails; "ok|<first value>" when not."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        msg = re.sub(r'"[^"]*/([^/"]+)"', r'"\1"', exc.diag.message_primary or _message(exc))
        return f"{exc.sqlstate or '?'}|{msg}"
    return f"ok|{'' if row is None or row[0] is None else row[0]}"


def _tool(argv):
    try:
        return subprocess.run(argv, capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as exc:
        return query_error(f"{argv[0]} failed: {exc}")


def _sources(pattern):
    return sorted([*ROOT.glob(f"src/{pattern}"), *ROOT.glob(f"objstore/{pattern}")])


def _sweep():
    hits = []
    for f in _sources("*.[ch]"):
        for n, line in enumerate(f.read_text(errors="replace").splitlines(), 1):
            if SWEEP.search(line):
                hits.append(f"{f.relative_to(ROOT)}:{n}:{line}")
    return "\n".join(hits) or "none"


def _includes():
    hits = []
    for f in _sources("*.[ch]"):
        lines = f.read_text(errors="replace").splitlines()
        for n, line in enumerate(lines, 1):
            if INCLUDE.search(line) and not (n >= 2 and GUARD.search(lines[n - 2])):
                hits.append(f"{f.relative_to(ROOT)}:{n}")
    return "\n".join(hits) or "none"


@pytest.fixture(scope="module")
def zo(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes0 = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir / "zo"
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

        def fact(k):
            return facts.get(k, f"unread ({facts.get('', 'no line')})")

        so = str(pathlib.Path(pgc_cluster.libdir) / "pgcolumnar.so")
        undef = _tool(["nm", "-D", "--undefined-only", so])
        undef = [ln.split()[-1] for ln in undef.splitlines() if ln.split()] if isinstance(undef, str) else []
        needed = re.findall(r"\(NEEDED\).*\[(.*)\]", str(_tool(["readelf", "-d", so])))
        zlib = "yes" if any(ZSYM.match(s) for s in undef) else "no"

        def zl(linked, not_linked):
            return linked if zlib == "yes" else not_linked

        r = {}
        r["pq_codecs"] = fact("pq_codecs")
        r["trees"] = " ".join(fact(k) for k in ("day_avro", "day_data_codecs", "del_avro", "del_data_codecs"))
        r["zlib"] = (zlib, "no" if os.environ.get("PGC_WITHOUT_ZLIB") == "1" else "yes")
        r["needed"] = (f"{zlib} {'yes' if any(n.startswith('libz.') for n in needed) else 'no'}",
                       f"{zlib} {zlib}")
        r["sweep"] = _sweep()
        r["includes"] = _includes()

        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")

        def md_of(tree):
            mds = sorted(p for p in (w / tree / "db" / "byday" / "metadata").glob("*.metadata.json")
                         if not p.name.endswith(".gz.metadata.json"))
            return str(mds[-1]) if mds else f"{w}/{tree}/no-metadata.json"

        def day(md):
            return ("SELECT count(*) || ':' || sum(id) || ':' || min(dt) || ':' || max(dt) "
                    f"FROM pgcolumnar.iceberg_scan('{md}') AS t(id bigint, dt date)")

        want_day = _outcome(dsn, day(md_of("day-null")))
        r["day null"] = want_day.partition("|")[0]
        r["day snappy"] = (_outcome(dsn, day(md_of("day-snappy"))), want_day)
        bad = _outcome(dsn, day(md_of("day-badcrc")))
        r["day badcrc"] = f"{bad.partition('|')[0]}|{1 if 'CRC' in bad else 0}"
        lists = sorted((w / "day-deflate" / "db" / "byday" / "metadata").glob("snap-*.avro"))
        lst = lists[0].name if lists else "no-list"
        r["day deflate"] = (_outcome(dsn, day(md_of("day-deflate"))), zl(
            want_day, f'0A000|columnar: Avro file "{lst}" uses codec "deflate", which this build cannot decode'))
        r["gz magic"] = fact("gz_magic")
        gzs = sorted((w / "day-null" / "db" / "byday" / "metadata").glob("*.gz.metadata.json"))
        gz = gzs[0] if gzs else w / "no.gz.metadata.json"
        r["day gz"] = (_outcome(dsn, day(gz)), zl(
            want_day, f'0A000|iceberg: "{gz.name}" is gzip-compressed metadata, and this build has no zlib'))

        oracle = json.loads(ORACLE.read_text())["dv_surviving"]
        dmd = w / "del-null" / "db" / "t" / "metadata"

        def dv(name):
            return _outcome(dsn, "SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_scan("
                                 f"'{dmd}/{name}.metadata.json') AS t(id bigint, region text, amount int)")

        r["dv apply"] = (dv("dvapply"), "ok|" + ",".join(map(str, oracle["dvapply"])))
        r["dv run"] = (dv("dvrun"), "ok|" + ",".join(map(str, oracle["dvrun"])))
        dvbad = dv("dvbadcrc")
        r["dv badcrc"] = f"{dvbad.partition('|')[0]}|{1 if 'fails its CRC-32 check' in dvbad else 0}"

        def digest(src):
            return f"SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM {src}"

        def rp(name):
            return f"pgcolumnar.read_parquet('{w}/{name}.parquet') AS t({COLS})"

        want_pq = _outcome(dsn, digest(rp("rows")))
        if not want_pq.startswith("ok|"):
            want_pq = query_error(f"the uncompressed copy did not read: {want_pq}")
        r["pq gzip"] = (_outcome(dsn, digest(rp("gzip"))), zl(
            want_pq, '0A000|Parquet file "gzip.parquet" column "id" is compressed with GZIP, '
                     "which this build cannot decode"))
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"CREATE TABLE ex_src (id int, s text) USING pgcolumnar; "
                         f"INSERT INTO ex_src SELECT id, s FROM {rp('rows')}")
        ex = _outcome(dsn, f"SELECT pgcolumnar.export_parquet('ex_src', '{w}/ex_gzip.parquet', compression => 'gzip')")
        if ex.startswith("ok|"):
            ex = _outcome(dsn, digest(rp("ex_gzip")))
        r["export gzip"] = (ex, zl(want_pq, '0A000|columnar: this build of pgcolumnar cannot write Parquet compression "gzip"'))
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes0
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _r(request, expect):
    if expect.require_module("pyarrow.parquet",
                             name="pyarrow not available; the zlib suite needs it to write the files") is None:
        return None
    return request.getfixturevalue("zo")  # after the decline: the crafter needs pyarrow


def test_the_parquet_file_is_gzip(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["pq_codecs"], "GZIP", "premise: gzip.parquet stores every column as GZIP")


def test_the_iceberg_copies_were_reencoded(request, expect):
    r = _r(request, expect)
    if r is not None:
        # Every manifest of the deletes warehouse, counted from the committed tree, not a
        # number: a PR that adds a manifest there would otherwise redden this premise (#2395).
        n = sum(1 for f in (ROOT / "test" / "fixtures" / "iceberg" / "warehouse_del").rglob("*.avro")
                if f.parent.name == "metadata" and f.is_file())
        expect.text(r["trees"],
                    f"day-null:2 day-deflate:2 day-snappy:2 day-badcrc:2 UNCOMPRESSED del-null:{n} UNCOMPRESSED",
                    "premise: the Iceberg copies' manifests were re-encoded and decoded back, their data uncompressed")


def test_the_module_links_zlib_unless_told_not_to(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["zlib"], "the module links zlib unless PGC_WITHOUT_ZLIB=1")


def test_zlib_symbols_come_with_libz(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["needed"], "the module references zlib symbols exactly when it lists libz as needed")


def test_no_source_tests_have_libz(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["sweep"], "none", "no source tests PostgreSQL's HAVE_LIBZ")


def test_zlib_h_is_included_only_under_the_macro(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["includes"], "none", "every source includes zlib.h only under PGC_HAVE_ZLIB")


def test_the_null_codec_table_reads(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["day null"], "ok", "premise: the table with null-codec manifests reads")


def test_a_snappy_manifest_reads_in_either_build(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["day snappy"], "a snappy manifest reads as the null one in either build: its CRC needs no zlib")


def test_a_snappy_manifest_with_a_wrong_crc(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["day badcrc"], "XX001|1", "a snappy manifest with a wrong CRC is refused in either build")


def test_a_deflate_manifest(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["day deflate"],
                    "a deflate manifest reads as the null one, or is refused naming the codec and file without zlib")


def test_the_gzip_metadata_has_the_magic(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["gz magic"], "1f8b", "premise: the gzip metadata.json starts with the gzip magic")


def test_a_gzip_metadata_json(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["day gz"], "a gzip metadata.json reads as the plain one, or is refused by name without zlib")


def test_a_deletion_vector_applies(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["dv apply"], "a deletion vector applies in either build (survivors as the oracle)")


def test_a_run_optimized_deletion_vector(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["dv run"], "a run-optimized deletion vector decodes in either build")


def test_a_deletion_vector_with_a_wrong_crc(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(r["dv badcrc"], "XX001|1", "a deletion vector with a wrong CRC is refused in either build")


def test_read_parquet_gzip(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["pq gzip"], "read_parquet decodes a GZIP file, or refuses it by name without zlib")


def test_export_parquet_gzip(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.text(*r["export gzip"], "export_parquet writes GZIP, or refuses it with 0A000 without zlib")


def test_no_backend_crashed_in_the_zlib_suite(request, expect):
    r = _r(request, expect)
    if r is not None:
        expect.num(r["crashes"], 0, "no backend was terminated by a signal")
