"""Avro codecs in Iceberg manifests and manifest lists (#2124).
The pytest twin of `test/avro_codecs.sh`, every check by the shell's name.

Iceberg writers compress manifests with the Avro codec the table names:
"deflate", "zstandard" or "snappy" (and "bzip2" from pyiceberg). The reader decoded
only "null" and "deflate". Every fixture comes from `test/gen_avro_codec.py`, called
exactly as the shell calls it: it re-encodes the committed real manifest block by
block and checks each file by decoding it back with an independent decoder, and it
builds the hostile files by hand from the formats' own rules.

Decoding is judged by md5 over every column against the committed file's rows.
snappy's CRC (big-endian, over the uncompressed bytes) is checked three wrong ways.
No allocation is sized from a claim the bytes cannot back: a snappy length past the
64/3 expansion bound, a zstd frame stating more than AV_MAX_BLOCK, a frame stating
no size that grows past it, and blocks holding no object that add up past
AV_MAX_TOTAL are each refused. bzip2 stays refused with 0A000, naming the codec and
the file, and a build without libzstd refuses zstandard the same way. Whether this
build has libzstd is read from the installed module, and a premise ties that to how
it reads a ZSTD Parquet page (#2384 review, B1).

A BACKEND THAT DIED DOES NOT PASS AS ONE THAT SURVIVED: survival also reads the
server log's count of killed backends. ON A PRIVATE DATABASE.
"""
import json
import pathlib
import shutil
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_avro_codecs"
TEST = pathlib.Path(__file__).resolve().parents[1]
FX = TEST / "fixtures" / "iceberg"
GEN = TEST / "gen_avro_codec.py"

TRANSCODES = ("null", "deflate", "snappy", "zstandard", "bzip2")
VARIANTS = (("snappy", "badcrc"), ("snappy", "crcle"), ("snappy", "crccomp"),
            ("zstandard", "frames"), ("zstandard", "nosize"), ("zstandard", "window27"),
            ("zstandard", "window28"))
BOMBS = ("snappy-claim", "snappy-total", "snappy-window", "snappy-long", "snappy-longlit", "snappy-max",
         "zstd-fcs-huge", "zstd-fcs-short", "zstd-fcs-window", "zstd-over", "zstd-over-w27", "zstd-max",
         "zstd-total", "zstd-trunc")
JX = TEST / "fixtures" / "java_avro_codecs"
JAVA = ("snappy-manifest-700entries-3blocks", "snappy-manifest-1entry-1block",
        "zstd-manifest-700entries-3blocks", "zstd-manifest-1entry-1block")
JFACTS_WANT = ("snappy blocks=3 crc=be length=decoded; snappy blocks=1 crc=be length=decoded; "
               "zstandard blocks=3 frames=1 fcs=none; zstandard blocks=1 frames=1 fcs=none; ")
HWM = r"SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
GEN_WANT = ("null:roundtrip ok 2 deflate:roundtrip ok 2 snappy:roundtrip ok 2 zstandard:roundtrip ok 2 "
            "bzip2:roundtrip ok 2 snappy-badcrc:roundtrip ok 2 snappy-crcle:roundtrip ok 2 "
            "snappy-crccomp:roundtrip ok 2 zstandard-frames:roundtrip ok 2 zstandard-nosize:roundtrip ok 2 "
            "zstandard-window27:roundtrip ok 2 zstandard-window28:roundtrip ok 2 ")
PLAIN_WANT = "plain 3 rows=3 codecs=UNCOMPRESSED " * 3


def _gen(*args):
    """-> the generator's last line of output, stdout and stderr together."""
    p = subprocess.run([sys.executable, str(GEN), *map(str, args)], capture_output=True, text=True)
    lines = (p.stdout + p.stderr).strip().splitlines()
    return lines[-1] if lines else ""


def _err_of(dsn, sql):
    """-> "SQLSTATE message" of the statement's error, or "ok" when it ran."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET statement_timeout = '120s'")
            cur = conn.execute(sql)
            if cur.description is not None:     # a statement with no rows has nothing to fetch
                cur.fetchall()
    except psycopg.Error as exc:
        return f"{exc.sqlstate} {exc.diag.message_primary}"
    return "ok"


def _refusal(dsn, sql, want, *words):
    """-> "STATE|words:yes" when the error has that SQLSTATE and its message holds
    every word, else what it got."""
    e = _err_of(dsn, sql)
    ok = e.split(" ", 1)[0] == want and all(w in e for w in words)
    return f"{want}|words:yes" if ok else f"got [{e}]"


def _rows(dsn, sql):
    """-> the statement's one value, or a query_error() naming the failure: unique to
    it, so two failed reads never compare equal."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET statement_timeout = '120s'")
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(f"{exc.sqlstate} {exc.diag.message_primary}")
    return query_error(f"no value from {sql}") if row is None or row[0] is None else row[0]


def _peak(dsn, sql, mb):
    """One session reads the backend's peak resident memory, runs `sql`, and reads it
    again: "<sqlstate> peak under MB MB", or the growth, or why it was not read."""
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
        return query_error(f"no reading: {exc}")
    grew = peak - base
    return f"{state} peak under {mb} MB" if grew < mb * 1024 else f"{state} peak rose {grew} kB"


def _md5_of(source):
    return f"SELECT count(*) || '|' || md5(string_agg(t::text, ';' ORDER BY t::text)) FROM {source} t"


def _crashes(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


@pytest.fixture(scope="module")
def avc(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    dsn = pgc_cluster.dsn(dbname=DB)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
    before = _crashes(pgc_cluster)
    w = server_dir / "avc"
    shutil.rmtree(w, ignore_errors=True)
    w.mkdir()
    w.chmod(0o777)
    # From the installed module: a build with libzstd references ZSTD_decompress,
    # which columnar's own zstd codec calls. A columnar table cannot tell: its
    # writer falls back to a built-in codec without libzstd (#2384 review, B1).
    so = pathlib.Path(pgc_cluster.libdir) / "pgcolumnar.so"
    try:
        r = {"zstd": "yes" if b"ZSTD_decompress" in so.read_bytes() else "no"}
    except OSError as exc:
        r = {"zstd": f"unread: {exc}"}

    m, ml = w / "m.avro", w / "l.avro"
    shutil.copyfile(FX / "manifest-0.avro", m)
    shutil.copyfile(FX / "manifest-list.avro", ml)
    rows_m = lambda p: _rows(dsn, _md5_of(f"pgcolumnar.read_avro_manifest('{p}')"))
    rows_l = lambda p: _rows(dsn, _md5_of(f"pgcolumnar.read_manifest_list('{p}')"))
    r["oracle m"], r["oracle l"] = rows_m(m), rows_l(ml)
    r["n want"] = str(len(json.loads((FX / "expected.json").read_text())["entries"]))

    gen = ""
    for c in TRANSCODES:
        gen += f"{c}:{_gen('transcode', m, c, w / f'm-{c}.avro')} "
        _gen("transcode", ml, c, w / f"l-{c}.avro")
    for c, v in VARIANTS:
        gen += f"{c}-{v}:{_gen('transcode', m, c, w / f'm-{c}-{v}.avro', v)} "
    r["gen"] = gen
    r["null deflate"] = f"{rows_m(w / 'm-null.avro')} {rows_m(w / 'm-deflate.avro')}"
    for name in ("snappy", "zstandard", "zstandard-frames", "zstandard-nosize", "zstandard-window27"):
        r[f"m {name}"] = rows_m(w / f"m-{name}.avro")
    for name in ("snappy", "zstandard"):
        r[f"l {name}"] = rows_l(w / f"l-{name}.avro")
    for fn, name in (("read_avro_manifest", "m-zstandard"), ("read_manifest_list", "l-zstandard"),
                     ("read_avro_manifest", "m-zstandard-frames"), ("read_avro_manifest", "m-zstandard-nosize"),
                     ("read_avro_manifest", "m-zstandard-window27")):
        p = w / f"{name}.avro"
        r[f"refuse {name}"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.{fn}('{p}')", "0A000", "zstandard", str(p))

    md = {}
    for c in ("deflate", "snappy", "zstandard"):
        dest = w / f"wh-{c}"
        shutil.copytree(FX / "warehouse_day" / "db", dest / "db")
        for f in sorted((dest / "db" / "byday" / "metadata").glob("*.avro")):
            new = f.with_name(f.name + ".new")
            _gen("transcode", f, c, new)
            new.replace(f)
        md[c] = sorted((dest / "db" / "byday" / "metadata").glob("*.metadata.json"))[-1]
    # The committed table's data files are ZSTD Parquet: a build with libzstd reads
    # them, and one without refuses them 0A000 naming ZSTD.
    shutil.copytree(FX / "warehouse_day" / "db", w / "wh-orig" / "db")
    md["orig"] = sorted((w / "wh-orig" / "db" / "byday" / "metadata").glob("*.metadata.json"))[-1]
    pqz = _err_of(dsn, f"SELECT count(*) FROM pgcolumnar.iceberg_scan('{md['orig']}') AS t(id bigint, dt date)")
    r["pq zstd"] = "yes" if pqz == "ok" else "no" if pqz.startswith("0A000 ") and "ZSTD" in pqz else pqz
    # So that a build without libzstd reads them, each table's data files are
    # rewritten uncompressed (#2384 review, B1).
    r["plain"] = "".join(f"{_gen('plain-parquet', w / f'wh-{c}' / 'db')} " for c in ("deflate", "snappy", "zstandard"))
    scan = lambda c: f"pgcolumnar.iceberg_scan('{md[c]}') AS t(id bigint, dt date)"
    for c in ("deflate", "snappy", "zstandard"):
        r[f"t {c}"] = _rows(dsn, f"SELECT count(*) || '|' || md5(string_agg(t::text, ';' ORDER BY t::text)) FROM {scan(c)}")
    r["t refuse zstandard"] = _refusal(dsn, f"SELECT count(*) FROM {scan('zstandard')}", "0A000", "zstandard", ".avro")

    jfacts, jcount = "", ""
    for j in JAVA:
        src, null = w / f"j-{j}.avro", w / f"j-{j}-null.avro"
        shutil.copyfile(JX / f"java-{j}.avro", src)
        _gen("transcode", src, "null", null)
        jfacts += f"{_gen('facts', src)}; "
        jcount += f"{str(rows_m(null)).split('|')[0]} "
        r[f"j {j}"], r[f"j {j} null"] = rows_m(src), rows_m(null)
        r[f"j refuse {j}"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.read_avro_manifest('{src}')",
                                      "0A000", "zstandard", str(src))
    r["j facts"], r["j count"] = jfacts, jcount

    for v in ("badcrc", "crcle", "crccomp"):
        r[f"crc {v}"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.read_avro_manifest('{w / f'm-snappy-{v}.avro'}')",
                                 "XX001", "CRC")
    for b in BOMBS:
        _gen("bomb", b, w / f"bomb-{b}.avro")
    rd = lambda b: f"SELECT count(*) FROM pgcolumnar.read_avro_manifest('{w / f'bomb-{b}.avro'}')"
    r["snappy-claim"] = _refusal(dsn, rd("snappy-claim"), "XX001", "snappy", "claims")
    r["snappy-total"] = _refusal(dsn, rd("snappy-total"), "54000", "decompresses past")
    r["snappy-window"] = _refusal(dsn, rd("snappy-window"), "54000", "exceeds")
    r["peak snappy-long"] = _peak(dsn, rd("snappy-long"), 64)
    r["peak snappy-longlit"] = _peak(dsn, rd("snappy-longlit"), 170)
    r["peak snappy-total"] = _peak(dsn, rd("snappy-total"), 256)
    r["peak zstd-over"] = _peak(dsn, rd("zstd-over"), 320)
    r["peak zstd-total"] = _peak(dsn, rd("zstd-total"), 256)
    r["peak zstd-over-w27"] = _peak(dsn, rd("zstd-over-w27"), 448)
    r["snappy-max"] = _rows(dsn, rd("snappy-max"))
    r["zstd-max"] = _rows(dsn, rd("zstd-max"))
    r["zstd-max nolib"] = _refusal(dsn, rd("zstd-max"), "0A000", "zstandard", str(w / "bomb-zstd-max.avro"))
    w28 = w / "m-zstandard-window28.avro"
    r["window28"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.read_avro_manifest('{w28}')", "XX001", "zstd")
    r["window28 nolib"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.read_avro_manifest('{w28}')",
                                   "0A000", "zstandard", str(w28))
    for b, state, word in (("zstd-fcs-huge", "54000", "states"), ("zstd-fcs-short", "XX001", "zstd"),
                           ("zstd-fcs-window", "54000", "states"), ("zstd-trunc", "XX001", "zstd"),
                           ("zstd-over", "54000", "exceeds"), ("zstd-total", "54000", "decompresses past")):
        r[b] = _refusal(dsn, rd(b), state, word)
        r[f"{b} nolib"] = _refusal(dsn, rd(b), "0A000", "zstandard", str(w / f"bomb-{b}.avro"))

    r["bzip2 m"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.read_avro_manifest('{w / 'm-bzip2.avro'}')",
                            "0A000", "bzip2", str(w / "m-bzip2.avro"))
    r["bzip2 l"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.read_manifest_list('{w / 'l-bzip2.avro'}')",
                            "0A000", "bzip2", str(w / "l-bzip2.avro"))

    now = _crashes(pgc_cluster)
    if isinstance(before, int) and isinstance(now, int):
        r["survived"] = f"{_rows(dsn, 'SELECT 1')}|{now - before}"
    else:
        r["survived"] = "crash count unreadable"
    shutil.rmtree(w, ignore_errors=True)
    return r


# ---- what the shell needs before it starts ------------------------------------
def _ready(request, expect):
    """-> the module fixture, or None after declining by the shell's skip name.

    THE DECLINE COMES FIRST, BEFORE THE FIXTURE IS ASKED FOR (#2417). The fixture runs
    a generator that needs pyarrow, so without it the fixture errored at setup and
    every test that named it as a parameter failed rather than declined: only the
    one test below declined, and the shell skips the whole suite under this name.
    capability_sweep.sh's twins half found it.
    """
    if expect.require_module("pyarrow", name="pyarrow writes the snappy and zstd fixtures") is None:
        return None
    return request.getfixturevalue("avc")


def test_the_committed_fixtures_are_present(expect):
    """The shell skips the whole suite without the committed fixtures, under this name."""
    if not (FX / "manifest-0.avro").is_file():
        expect.cannot_run("MISSING_DEPENDENCY", "the committed Iceberg manifest fixtures are not in this tree",
                          name="iceberg manifest fixtures are missing")
        return
    expect.at_least((FX / "manifest-0.avro").stat().st_size, 1,
                    "premise: the committed manifest fixture is not empty")


def test_pyarrow_is_present(expect):
    """The shell skips the whole suite without pyarrow, under this name."""
    pyarrow = expect.require_module("pyarrow", name="pyarrow writes the snappy and zstd fixtures")
    if pyarrow is None:
        return
    expect.text(str(pyarrow.Codec.is_available("snappy")), "True",
                "premise: pyarrow has the snappy codec the generator uses")


# ---- the source and its controls ---------------------------------------------
def test_the_committed_manifest_decodes_to_the_oracle_count(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(str(avc["oracle m"]).split("|")[0], avc["n want"],
                "premise: the committed deflate manifest decodes to the oracle's entry count")


def test_the_generator_round_trips_every_manifest(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["gen"], GEN_WANT,
                "premise: the generator wrote every re-encoded manifest and decoded each back to the source blocks")


def test_re_encoding_keeps_the_content(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["null deflate"], f"{avc['oracle m']} {avc['oracle m']}",
                "premise: the re-encoded null and deflate copies read as the committed manifest, so re-encoding keeps the content")


# ---- decoding ----------------------------------------------------------------
def test_a_snappy_manifest_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["m snappy"], avc["oracle m"], "a snappy manifest reads as the deflate one")


def test_a_snappy_manifest_list_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["l snappy"], avc["oracle l"], "a snappy manifest list reads as the deflate one")


def _zstd(avc, got_key, oracle_key, refuse_key):
    """-> (got, want): the decode with libzstd, the 0A000 refusal without it."""
    if avc["zstd"] == "yes":
        return avc[got_key], avc[oracle_key]
    return avc[refuse_key], "0A000|words:yes"


def test_a_zstandard_manifest_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_zstd(avc, "m zstandard", "oracle m", "refuse m-zstandard"),
                "a zstandard manifest reads as the deflate one (refused 0A000 naming the codec and file without libzstd)")


def test_a_zstandard_manifest_list_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_zstd(avc, "l zstandard", "oracle l", "refuse l-zstandard"),
                "a zstandard manifest list reads as the deflate one (refused 0A000 naming the codec and file without libzstd)")


def test_a_zstandard_block_of_two_frames_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_zstd(avc, "m zstandard-frames", "oracle m", "refuse m-zstandard-frames"),
                "a zstandard block of two concatenated frames reads as one block (refused without libzstd)")


def test_a_zstandard_frame_with_no_stated_size_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_zstd(avc, "m zstandard-nosize", "oracle m", "refuse m-zstandard-nosize"),
                "a zstandard frame that states no content size reads as the deflate one (refused without libzstd)")


def test_a_zstandard_frame_naming_a_2_27_window_reads(request, expect):
    """libzstd streaming with no stated size, as Java's zstd-jni does, names a 2^27
    window at level 22: a lower window cap would refuse real files (#2384 review, B2)."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_zstd(avc, "m zstandard-window27", "oracle m", "refuse m-zstandard-window27"),
                "a zstandard frame naming a 2^27-byte window, as libzstd's level 22 writes, "
                "reads as the deflate one (refused without libzstd)")


def test_the_module_probe_agrees_with_parquet(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["zstd"], avc["pq zstd"],
                "premise: the module references libzstd exactly when it reads a ZSTD Parquet page")


def test_the_table_data_is_rewritten_uncompressed(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["plain"], PLAIN_WANT,
                "premise: the generator rewrote each table's data files uncompressed and read them back")


def test_the_deflate_table_reads_its_rows(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(str(avc["t deflate"]).split("|")[0], "3",
                "premise: the deflate table reads its 3 rows through iceberg_scan")


def test_a_snappy_table_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["t snappy"], avc["t deflate"],
                "a table whose manifest list and manifest are snappy reads as the deflate table")


def test_a_zstandard_table_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_zstd(avc, "t zstandard", "t deflate", "t refuse zstandard"),
                "a table whose manifest list and manifest are zstandard reads as the deflate table (refused without libzstd)")


# ---- Java Iceberg's own manifests ---------------------------------------------
def test_the_java_manifests_hold_their_entries(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["j count"], "700 1 700 1 ",
                "premise: Java's manifests re-encode to null with 700, 1, 700 and 1 entries")


def test_the_java_frame_facts(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["j facts"], JFACTS_WANT,
                "premise: Java's snappy CRCs are big-endian over the decoded bytes, "
                "and its zstd blocks are one frame each stating no content size")


def test_javas_700_entry_snappy_manifest_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    j = "snappy-manifest-700entries-3blocks"
    expect.text(avc[f"j {j}"], avc[f"j {j} null"],
                "Java Iceberg's 700-entry snappy manifest reads as its null re-encoding")


def test_javas_1_entry_snappy_manifest_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    j = "snappy-manifest-1entry-1block"
    expect.text(avc[f"j {j}"], avc[f"j {j} null"],
                "Java Iceberg's 1-entry snappy manifest reads as its null re-encoding")


def test_javas_700_entry_zstandard_manifest_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    j = "zstd-manifest-700entries-3blocks"
    expect.text(*_zstd(avc, f"j {j}", f"j {j} null", f"j refuse {j}"),
                "Java Iceberg's 700-entry zstandard manifest reads as its null re-encoding (refused without libzstd)")


def test_javas_1_entry_zstandard_manifest_reads(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    j = "zstd-manifest-1entry-1block"
    expect.text(*_zstd(avc, f"j {j}", f"j {j} null", f"j refuse {j}"),
                "Java Iceberg's 1-entry zstandard manifest reads as its null re-encoding (refused without libzstd)")


# ---- snappy's CRC -------------------------------------------------------------
def test_a_flipped_snappy_crc_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["crc badcrc"], "XX001|words:yes", "a snappy block whose CRC is flipped is refused XX001")


def test_a_little_endian_snappy_crc_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["crc crcle"], "XX001|words:yes", "a snappy block whose CRC is written little-endian is refused XX001")


def test_a_snappy_crc_of_the_compressed_bytes_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["crc crccomp"], "XX001|words:yes",
                "a snappy block whose CRC covers the compressed bytes is refused XX001")


# ---- bounds -------------------------------------------------------------------
def test_a_snappy_claim_past_the_format_bound_is_refused(request, expect):
    """One byte past ceil(9 * 64 / 3), so a loosened bound passes it (#2384 review, N2)."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["snappy-claim"], "XX001|words:yes",
                "a snappy length header claiming more than 64/3 of its compressed bytes is refused XX001 before decoding")


def test_empty_snappy_blocks_count_toward_the_total(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["snappy-total"], "54000|words:yes",
                "snappy blocks holding no object still count toward the 1 GiB total and are refused 54000")


def _bound(avc, key, state):
    """-> (got, want): the bound's refusal with libzstd, the 0A000 refusal without it."""
    if avc["zstd"] == "yes":
        return avc[key], f"{state}|words:yes"
    return avc[f"{key} nolib"], "0A000|words:yes"


def test_a_zstd_frame_stating_a_huge_size_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_bound(avc, "zstd-fcs-huge", "54000"),
                "a zstd frame stating 1 TiB is refused 54000 before decoding, not sized from the frame (0A000 without libzstd)")


def test_a_zstd_frame_shorter_than_it_states_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_bound(avc, "zstd-fcs-short", "XX001"),
                "a zstd frame stating 100 bytes and holding 50 is refused XX001 (0A000 without libzstd)")


def test_a_zstd_frame_cut_before_its_last_block_is_refused(request, expect):
    """A streaming decoder would wait for more input; the reader's walk over the
    frame's block headers refuses it before decoding."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_bound(avc, "zstd-trunc", "XX001"),
                "a zstd frame stating no size that ends before its last block is refused XX001 (0A000 without libzstd)")


def test_a_zstd_frame_with_no_size_past_the_block_cap_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_bound(avc, "zstd-over", "54000"),
                "a zstd frame stating no size that expands past AV_MAX_BLOCK is refused 54000 (0A000 without libzstd)")


def test_empty_zstd_blocks_count_toward_the_total(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_bound(avc, "zstd-total", "54000"),
                "zstd blocks holding no object still count toward the 1 GiB total and are refused 54000 (0A000 without libzstd)")


def test_a_zstd_frame_naming_a_2_28_window_is_refused(request, expect):
    """Refused before libzstd allocates the window: the real manifest, in raw
    blocks, under a 2^28 window."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_bound(avc, "window28", "XX001"),
                "a zstandard frame naming a 2^28-byte window, past the 2^27 limit, is refused XX001 (0A000 without libzstd)")


def test_a_snappy_block_of_exactly_the_block_limit_decodes(request, expect):
    """Exactly AV_MAX_BLOCK is allowed (#2384 review, N1)."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.num(avc["snappy-max"], 0, "a snappy block of exactly AV_MAX_BLOCK bytes decodes")


def test_a_zstd_block_of_exactly_the_block_limit_decodes(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    if avc["zstd"] == "yes":
        expect.num(avc["zstd-max"], 0,
                   "a zstd block of exactly AV_MAX_BLOCK bytes decodes (refused 0A000 without libzstd)")
    else:
        expect.text(avc["zstd-max nolib"], "0A000|words:yes",
                    "a zstd block of exactly AV_MAX_BLOCK bytes decodes (refused 0A000 without libzstd)")


def test_a_snappy_claim_inside_the_window_is_refused_by_the_block_limit(request, expect):
    """Between AV_MAX_BLOCK and MaxAllocSize only our bound refuses a claim: without
    it palloc grants 512 MiB untouched and the short output fails later, as XX001."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["snappy-window"], "54000|words:yes",
                "a snappy length header claiming 512 MiB, inside the 64/3 bound, is refused 54000 by the block limit")


def test_a_zstd_frame_stating_a_size_inside_the_window_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(*_bound(avc, "zstd-fcs-window", "54000"),
                "a zstd frame stating 512 MiB, inside palloc's limit, is refused 54000 before decoding (0A000 without libzstd)")


def test_a_snappy_stream_past_its_claim_stops_there(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["peak snappy-long"], "XX001 peak under 64 MB",
                "a snappy stream that writes past its length header is refused XX001 with peak memory under 64 MB")


def test_a_snappy_literal_past_its_claim_stops_there(request, expect):
    """One 100 MiB literal under a 1 MiB claim (#2384 review, B3). Reading the file
    costs its 100 MiB; copying the literal past the claim would cost another 128."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["peak snappy-longlit"], "XX001 peak under 170 MB",
                "a snappy literal that runs past its length header is refused XX001 with peak memory under 170 MB")


def test_empty_snappy_blocks_keep_peak_memory_to_one_block(request, expect):
    """One block's buffer and the file at a time (measured: 182 MB). Keeping every
    block would pass 1 GiB, and a buffer rounded up to 256 MiB, 310 MB."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["peak snappy-total"], "54000 peak under 256 MB",
                "refusing 9 empty snappy blocks of 128 MiB keeps peak memory under 256 MB")


def _zw(avc):
    return "54000" if avc["zstd"] == "yes" else "0A000"


def test_a_zstd_frame_past_the_block_cap_keeps_peak_memory_low(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["peak zstd-over"], f"{_zw(avc)} peak under 320 MB",
                "refusing a zstd frame that grows past AV_MAX_BLOCK keeps peak memory under 320 MB (0A000 without libzstd)")


def test_empty_zstd_blocks_keep_peak_memory_to_one_block(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["peak zstd-total"], f"{_zw(avc)} peak under 256 MB",
                "refusing 9 empty zstd blocks of 128 MiB keeps peak memory under 256 MB (0A000 without libzstd)")


def test_a_zstd_frame_with_a_2_27_window_keeps_peak_memory_bounded(request, expect):
    """libzstd's window, outside palloc, is resident once the output passes it:
    AV_MAX_BLOCK + 128 MiB + 64 MiB (#2384 review, B2)."""
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["peak zstd-over-w27"], f"{_zw(avc)} peak under 448 MB",
                "refusing a zstd frame naming a 2^27-byte window that grows past AV_MAX_BLOCK "
                "keeps peak memory under 448 MB (0A000 without libzstd)")


# ---- refusals -----------------------------------------------------------------
def test_a_bzip2_manifest_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["bzip2 m"], "0A000|words:yes", "a bzip2 manifest is refused 0A000, naming the codec and the file")


def test_a_bzip2_manifest_list_is_refused(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["bzip2 l"], "0A000|words:yes",
                "a bzip2 manifest list is refused 0A000, naming the codec and the file")


# ---- survival -----------------------------------------------------------------
def test_no_backend_died(request, expect):
    avc = _ready(request, expect)
    if avc is None:
        return
    expect.text(avc["survived"], "1|0", "no backend died on any of these files")

