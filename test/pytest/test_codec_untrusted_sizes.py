"""Sizes the file states, and decodes nobody could cancel, in the Parquet codecs and the
Avro reader (#2433). The pytest twin of `test/codec_untrusted_sizes.sh`, every check by
the shell's name.

Six defects, each measured on main: a GZIP page set zlib up with zlib's own malloc before
enlarging its output buffer, so a failed enlargement leaked zlib's state; a SNAPPY page
sized its buffer from the stream's own length varint before comparing it with the page's
usize (0x3FFFFFF0 bought a 1 GB VmPeak, 0xFFFFFFFF an XX000); the size guard let usize ==
MaxAllocSize through to a 54000; GZIP, BROTLI and ZSTD decoded a page in one call no
cancel could stop; an Avro block's object count sized and zeroed the entry array before
any entry decoded (6,500,000 gave XX000, and 112 bytes of an empty record returned
6,000,000 rows); and that array grew by each block's count. Every file comes from
`test/gen_codec_untrusted_sizes.py`, called exactly as the shell calls it.

SQLSTATE AND MESSAGE: each refusal is read whole. VmPeak (address space) and VmHWM
(resident) are read by the backend itself before and after the statement. THE LEAK: one
backend, held under an address-space limit 170 MiB above its own size (set from here
with resource.prlimit), reads a page of usize 0x3FFFFFFE 4000 times, each failing 53200
with the decoder's state set up, and grows under 2 MiB more than 4000 reads of an
LZ4_RAW page of the same usize, which fail 53200 the same way but hold no decoder state,
so what an out-of-memory ERROR itself costs a backend (about 20 MB over 4000 on CI's PG 17 and 18)
cancels out. CANCEL: a statement_timeout of three tenths of one uncancelled read of
a page of 0x3FFFFFFE zeros ends the statement within an eighth of that read's time past
the timeout, both measured back to back here, so PGC_SKIP_TIMING does not apply. LZ4_RAW
has no cancel arm: its 255:1 bound and the reader's check before every page bound the
wait at one page of about half a second. THE AVRO COUNT may not pass the bytes left in
its block, for every schema, and the array doubles as entries decode, as the reader's
DEBUG1 line counts.

EVERY ARM RUNS IN EVERY KIND OF BUILD: a build without zlib, libzstd, liblz4 or
libbrotlidec refuses that codec's pages 0A000 naming the codec and the file, and each
check expects that instead. Whether the module links each library is read from the
installed .so. A BACKEND THAT DIED DOES NOT PASS AS ONE THAT SURVIVED: survival reads the
server log's count of killed backends. ON A PRIVATE DATABASE.
"""
import pathlib
import re
import resource
import shutil
import subprocess
import sys
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_codec_untrusted_sizes"
TEST = pathlib.Path(__file__).resolve().parents[1]
GEN = TEST / "gen_codec_untrusted_sizes.py"
SYMS = {"gzip": r"^inflate", "zstd": r"^ZSTD_", "lz4_raw": r"^LZ4_", "brotli": r"^Brotli"}
NAME = {"none": "UNCOMPRESSED", "snappy": "SNAPPY", "gzip": "GZIP", "zstd": "ZSTD",
        "lz4_raw": "LZ4_RAW", "brotli": "BROTLI"}
DECODE = "XX001 could not decode Parquet column 0 in row group 0"
TIMEOUT_MESSAGE = "canceling statement due to statement timeout"
FAIL_LOOP = r"""
CREATE OR REPLACE FUNCTION pgc_cus_fail_loop(f text, n int) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r0 bigint; r1 bigint; st text; states text := ''; lim text; i int;
BEGIN
  FOR i IN 1..500 LOOP
    lim := substring(pg_read_file('/proc/self/limits') from 'Max address space +(\S+)');
    EXIT WHEN lim <> 'unlimited';
    PERFORM pg_sleep(0.01);
  END LOOP;
  IF lim = 'unlimited' THEN RETURN 'no address-space limit arrived'; END IF;
  BEGIN PERFORM count(*) FROM pgcolumnar.read_parquet(f) AS t(c int); EXCEPTION WHEN others THEN NULL; END;
  r0 := substring(pg_read_file('/proc/self/status') from 'VmRSS:\s*(\d+)')::bigint;
  FOR i IN 1..n LOOP
    BEGIN
      PERFORM count(*) FROM pgcolumnar.read_parquet(f) AS t(c int);
      st := 'ok';
    EXCEPTION WHEN others THEN
      GET STACKED DIAGNOSTICS st = RETURNED_SQLSTATE;
    END;
    IF position(st IN states) = 0 THEN states := ltrim(states || ',' || st, ','); END IF;
  END LOOP;
  r1 := substring(pg_read_file('/proc/self/status') from 'VmRSS:\s*(\d+)')::bigint;
  RETURN states || ' ' || (r1 - r0);
END $$
"""


def _err_of(dsn, sql):
    """-> "SQLSTATE message" of the statement's error, or "ok VALUE"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET statement_timeout = '120s'")
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return f"{exc.sqlstate} {exc.diag.message_primary}"
    return f"ok {row[0] if row else ''}"


def _peak(dsn, field, sql, mb):
    """-> "<_err_of> | under MB MB", or the growth of FIELD (VmPeak or VmHWM), read by
    the backend itself before and after `sql`."""
    st = f"SELECT substring(pg_read_file('/proc/self/status') from '{field}:\\s*(\\d+)')"
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute("SET statement_timeout = '120s'")
            base = int(conn.execute(st).fetchone()[0])
            try:
                row = conn.execute(sql).fetchone()
                err = f"ok {row[0] if row else ''}"
            except psycopg.Error as exc:
                err = f"{exc.sqlstate} {exc.diag.message_primary}"
            peak = int(conn.execute(st).fetchone()[0])
    except (psycopg.Error, TypeError, ValueError) as exc:
        return query_error(f"no reading: {exc}")
    grew = peak - base
    return f"{err} | under {mb} MB" if grew < mb * 1024 else f"{err} | rose {grew} kB"


def _timed(dsn, sql, timeout_ms=120000):
    """-> (state, ms): the statement's SQLSTATE ("ok" when it ran, "57014-other" for a
    cancel that was not the timeout) and its time, on a session already connected."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(f"SET statement_timeout = {int(timeout_ms)}")
            t0 = time.monotonic()
            try:
                conn.execute(sql).fetchall()
                state = "ok"
            except psycopg.Error as exc:
                state = exc.sqlstate or "?"
                if state == "57014" and exc.diag.message_primary != TIMEOUT_MESSAGE:
                    state = "57014-other"
            return state, int((time.monotonic() - t0) * 1000)
    except psycopg.Error as exc:
        return f"no connection: {exc}", None


def _crashes(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _vm_size_bytes(pid):
    for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmSize:"):
            return int(line.split()[1]) * 1024
    raise ValueError(f"no VmSize for {pid}")


def _fail_loop(dsn, path):
    """-> "<states> <kB>" from one backend held 170 MiB above its own size, which reads
    `path` 4000 times; or what happened instead."""
    app = "pgc_cus_leak"
    got = {}

    def run():
        try:
            with psycopg.connect(dsn, autocommit=True, application_name=app) as conn:
                conn.execute("SET statement_timeout = '300s'")
                got["r"] = str(conn.execute("SELECT pgc_cus_fail_loop(%s, 4000)", (str(path),)).fetchone()[0])
        except psycopg.Error as exc:
            got["r"] = f"failed: {exc.sqlstate} {exc.diag.message_primary}"

    t = threading.Thread(target=run)
    t.start()
    pid = None
    with psycopg.connect(dsn, autocommit=True) as c:
        for _ in range(1000):
            row = c.execute("SELECT pid FROM pg_stat_activity WHERE application_name = %s AND state = 'active'",
                            (app,)).fetchone()
            if row:
                pid = row[0]
                break
            if not t.is_alive():
                break
            time.sleep(0.01)
    if pid is None:
        t.join(600)
        return f"never active: {got.get('r')}"
    try:
        hard = resource.prlimit(pid, resource.RLIMIT_AS)[1]
        resource.prlimit(pid, resource.RLIMIT_AS, (_vm_size_bytes(pid) + 170 * 1024 * 1024, hard))
    except (OSError, ValueError) as exc:
        t.join(600)
        return f"no limit set: {exc}"
    t.join(600)
    return got.get("r", "still running after 600 s")


@pytest.fixture(scope="module")
def cus(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    dsn = pgc_cluster.dsn(dbname=DB)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        c.execute(FAIL_LOOP)
    w = server_dir / "cus"
    shutil.rmtree(w, ignore_errors=True)
    w.mkdir()
    w.chmod(0o755)
    p = subprocess.run([sys.executable, str(GEN), str(w)], capture_output=True, text=True)
    lines = (p.stdout + p.stderr).strip().splitlines()
    facts = {}
    try:
        for line in (w / "facts.txt").read_text().splitlines():
            name, *fields = line.split()
            facts[name] = dict(f.split("=", 1) for f in fields)
    except OSError:
        pass
    so = str(pathlib.Path(pgc_cluster.libdir) / "pgcolumnar.so")
    try:
        nm = subprocess.run(["nm", "-D", "--undefined-only", so], capture_output=True, text=True, check=True).stdout
        undef = [ln.split()[-1] for ln in nm.splitlines() if ln.split()]
    except (OSError, subprocess.CalledProcessError):
        undef = []
    linked = {"none": True, "snappy": True}
    for c, pat in SYMS.items():
        linked[c] = any(re.match(pat, s) for s in undef)
    print("-- the installed module links: " + " ".join(f"{c} {'yes' if linked[c] else 'no'}" for c in SYMS))
    r = {"dsn": dsn, "w": w, "gen": lines[-1] if lines else "", "facts": facts, "linked": linked,
         "before": _crashes(pgc_cluster), "cluster": pgc_cluster}
    yield r
    shutil.rmtree(w, ignore_errors=True)
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _rp(cus, name):
    return (f"SELECT count(*) || '|' || sum(c) FROM pgcolumnar.read_parquet('{cus['w']}/{name}.parquet') "
            f"AS t(c int)")


def _av(cus, name):
    return f"SELECT count(*) FROM pgcolumnar.read_avro_manifest('{cus['w']}/{name}.avro')"


def _want(cus, name, codec, want):
    if cus["linked"][codec]:
        return want
    return (f'0A000 Parquet file "{cus["w"]}/{name}.parquet" column "c" is compressed with {NAME[codec]}, '
            f"which this build cannot decode")


def _fact(cus, name, field):
    return cus["facts"].get(name, {}).get(field, "")


CODECS = ["none", "snappy", "gzip", "zstd", "lz4_raw", "brotli"]


def _ready(request, expect):
    """-> the module fixture, or None after declining by the shell's skip name. The
    decline comes before the fixture is asked for: the generator needs pyarrow, so
    without it the fixture would error at setup instead (#2417)."""
    if expect.require_module("pyarrow.parquet",
                             name="pyarrow not available; this suite needs it to write the files") is None:
        return None
    return request.getfixturevalue("cus")


def test_the_generator_wrote_every_untrusted_size_file(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(cus["gen"], "wrote 31 files", "premise: the generator wrote every file")


def test_pyarrow_reads_every_honest_page(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text("".join(f"{c}:{_fact(cus, f'ok_{c}', 'pyarrow')} " for c in CODECS),
                "none:0,7,14,21 snappy:0,7,14,21 gzip:0,7,14,21 zstd:0,7,14,21 lz4_raw:0,7,14,21 brotli:0,7,14,21 ",
                "premise: pyarrow reads every honest page as 0, 7, 14, 21")


def test_python_zlib_inflates_the_gzip_bomb(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_fact(cus, "bomb_gzip", "zlib"), "ok:1073741822",
                "premise: Python's zlib inflates the GZIP bomb to 1073741822 bytes")


# ---- still reads --------------------------------------------------------------------
@pytest.mark.parametrize("codec", CODECS)
def test_an_honest_page_reads(request, expect, codec):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_err_of(cus["dsn"], _rp(cus, f"ok_{codec}")), _want(cus, f"ok_{codec}", codec, "ok 4|42"),
                f"an honest {NAME[codec]} page reads as four values summing to 42")


# ---- the ZSTD window (#2433's review, B1) -------------------------------------------
# One frame of the 16 bytes in one raw block, three headers. Decoded into the page's
# own buffer, none allocates a window; a decoder that keeps its own allocates the
# window the frame names, 128 MiB for zstd_win27.
ZSTD_FRAMES = ["zstd_size", "zstd_win10", "zstd_win27"]


def test_pyarrow_reads_the_hand_built_zstd_frames(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text("".join(f"{f}:{_fact(cus, f, 'pyarrow')} " for f in ZSTD_FRAMES),
                "zstd_size:0,7,14,21 zstd_win10:0,7,14,21 zstd_win27:0,7,14,21 ",
                "premise: pyarrow reads the three hand-built ZSTD frames as 0, 7, 14, 21")


@pytest.mark.parametrize("frame, name", [
    ("zstd_size", "a ZSTD page whose frame states its content size reads as four values summing to 42 "
                  "without a 16 MB VmPeak"),
    ("zstd_win10", "a ZSTD page whose frame states no content size and a 2^10 window reads as four values "
                   "summing to 42 without a 16 MB VmPeak"),
    ("zstd_win27", "a ZSTD page whose frame states no content size and a 2^27 window reads as four values "
                   "summing to 42 without a 16 MB VmPeak"),
])
def test_a_zstd_page_decodes_without_the_window_its_frame_names(request, expect, frame, name):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_peak(cus["dsn"], "VmPeak", _rp(cus, frame), 16),
                _want(cus, frame, "zstd", "ok 4|42") + " | under 16 MB", name)


# ---- 2. SNAPPY's length varint ------------------------------------------------------
@pytest.mark.parametrize("claim", ["3ffffff0", "7fffffff", "ffffffff"])
def test_a_snappy_claim_against_usize_is_refused_before_the_buffer(request, expect, claim):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_peak(cus["dsn"], "VmPeak", _rp(cus, f"snappy_claim_{claim}"), 256), f"{DECODE} | under 256 MB",
                f"a SNAPPY page whose stream claims 0x{claim} bytes against a usize of 16 is refused XX001 "
                f"without a 256 MB VmPeak")


def test_a_snappy_claim_past_the_64_3_bound_is_refused_before_the_buffer(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_peak(cus["dsn"], "VmPeak", _rp(cus, "snappy_bound"), 256), f"{DECODE} | under 256 MB",
                "a SNAPPY page whose usize and stream agree on 0x3FFFFFF0 bytes from 17 is refused XX001 "
                "without a 256 MB VmPeak")


def test_a_snappy_claim_inside_the_bound_but_not_usize_is_refused_before_the_buffer(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_peak(cus["dsn"], "VmPeak", _rp(cus, "snappy_mismatch"), 96), f"{DECODE} | under 96 MB",
                "a SNAPPY page whose stream claims 128 MiB within the 64/3 bound against a usize of 16 is refused "
                "XX001 without a 96 MB VmPeak")


# ---- 3. the size guard --------------------------------------------------------------
@pytest.mark.parametrize("codec", ["gzip", "zstd", "lz4_raw", "brotli"])
def test_usize_at_max_alloc_is_refused_xx001(request, expect, codec):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_err_of(cus["dsn"], _rp(cus, f"max_{codec}")), _want(cus, f"max_{codec}", codec, DECODE),
                f"a {NAME[codec]} page with usize 0x3FFFFFFF, MaxAllocSize, is refused XX001")


@pytest.mark.parametrize("codec", ["gzip", "zstd", "lz4_raw", "brotli"])
def test_usize_below_max_alloc_is_refused_xx001(request, expect, codec):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_err_of(cus["dsn"], _rp(cus, f"maxm1_{codec}")), _want(cus, f"maxm1_{codec}", codec, DECODE),
                f"a {NAME[codec]} page with usize 0x3FFFFFFE is refused XX001")


# ---- 5 and 6. the Avro entry array --------------------------------------------------
def test_zero_byte_avro_entries_are_refused(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_err_of(cus["dsn"], _av(cus, "avro_empty_6m")),
                f'XX001 columnar: Avro data block in "{cus["w"]}/avro_empty_6m.avro" claims 6000000 entries in 0 bytes',
                "an Avro block claiming 6000000 empty-record entries in 0 bytes is refused XX001")


def test_an_avro_count_past_its_bytes_is_refused_without_the_array(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_peak(cus["dsn"], "VmHWM", _av(cus, "avro_int_6m"), 256),
                f'XX001 columnar: Avro data block in "{cus["w"]}/avro_int_6m.avro" claims 6000000 entries in 1 byte '
                f"| under 256 MB",
                "an Avro block claiming 6000000 entries in 1 byte is refused XX001 without a 256 MB VmHWM")


def test_an_avro_count_past_max_alloc_is_not_xx000(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_err_of(cus["dsn"], _av(cus, "avro_int_6m5")),
                f'XX001 columnar: Avro data block in "{cus["w"]}/avro_int_6m5.avro" claims 6500000 entries in 1 byte',
                "an Avro block claiming 6500000 entries in 1 byte is refused XX001, not XX000")


def test_more_avro_entries_than_one_array_holds_are_refused_54000(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(re.sub(r"exceeds \d+ entries", "exceeds N entries", _err_of(cus["dsn"], _av(cus, "avro_int_6m5_full"))),
                "54000 columnar: Avro manifest exceeds N entries",
                "an Avro manifest of 6500000 one-byte entries, more than a 1 GiB array holds, is refused 54000, "
                "not XX000")


def test_the_avro_array_grows_as_entries_decode(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    expect.text(_peak(cus["dsn"], "VmHWM", _av(cus, "avro_int_6m_bad"), 256),
                "XX001 columnar: corrupt Avro manifest entry | under 256 MB",
                "an Avro block of 6000000 bytes claiming 6000000 entries, the second corrupt, is refused XX001 "
                "without a 256 MB VmHWM")


@pytest.fixture(scope="module")
def blocks_4096(cus):
    """-> (the entry count, the DEBUG1 notices) of one read of 4096 one-entry blocks"""
    notices = []
    try:
        with psycopg.connect(cus["dsn"], autocommit=True) as conn:
            conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
            conn.execute("SET client_min_messages = debug1")
            count = str(conn.execute(_av(cus, "avro_blocks_4096")).fetchone()[0])
    except psycopg.Error as exc:
        count = query_error(f"{exc.sqlstate} {exc.diag.message_primary}")
    return count, notices


def test_4096_avro_blocks_read(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    blocks_4096 = request.getfixturevalue("blocks_4096")
    expect.text(blocks_4096[0], "4096", "4096 Avro blocks of one entry each read as 4096 entries")


def test_the_avro_array_doubles(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    blocks_4096 = request.getfixturevalue("blocks_4096")
    notices = blocks_4096[1]
    m = [re.fullmatch(r"pgcolumnar avro: entries=4096 blocks=4096 array_grows=(\d+)", n) for n in notices]
    m = [x for x in m if x]
    if m:
        n = int(m[0].group(1))
        got = "yes" if n <= 16 else f"no (grew {n} times)"
    else:
        got = f"no DEBUG1 line ({next((n for n in notices if 'avro' in n.lower()), '')})"
    expect.text(got, "yes", "4096 Avro blocks of one entry each grow the entry array at most 16 times")


# ---- 1. the decoder state on a failed allocation ------------------------------------
@pytest.fixture(scope="module")
def leak(cus):
    ctrl = _fail_loop(cus["dsn"], cus["w"] / "maxm1_lz4_raw.parquet")
    print(f"-- 4000 reads of maxm1_lz4_raw, the control, under the limit: [{ctrl}]")
    out = {"ctrl": ctrl}
    for c in ("gzip", "zstd", "brotli"):
        out[c] = _fail_loop(cus["dsn"], cus["w"] / f"maxm1_{c}.parquet")
        print(f"-- 4000 reads of maxm1_{c} under the limit: [{out[c]}]")
    return out


def test_every_control_read_fails_53200_under_the_limit(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    leak = request.getfixturevalue("leak")
    expect.text(leak["ctrl"].rsplit(" ", 1)[0], "53200" if cus["linked"]["lz4_raw"] else "0A000",
                "premise: each of 4000 reads of a LZ4_RAW page of usize 0x3FFFFFFE, which holds no decoder state, "
                "under the address-space limit fails 53200")


@pytest.mark.parametrize("codec", ["gzip", "zstd", "brotli"])
def test_every_read_fails_53200_under_the_limit(request, expect, codec):
    cus = _ready(request, expect)
    if cus is None:
        return
    leak = request.getfixturevalue("leak")
    expect.text(leak[codec].rsplit(" ", 1)[0], "53200" if cus["linked"][codec] else "0A000",
                f"each of 4000 reads of a {NAME[codec]} page of usize 0x3FFFFFFE under the address-space "
                f"limit fails 53200")


@pytest.mark.parametrize("codec", ["gzip", "zstd", "brotli"])
def test_a_failed_output_allocation_frees_the_decoder(request, expect, codec):
    cus = _ready(request, expect)
    if cus is None:
        return
    leak = request.getfixturevalue("leak")
    got = leak[codec]
    try:
        d = int(got.rsplit(" ", 1)[1]) - int(leak["ctrl"].rsplit(" ", 1)[1])
        v = "yes" if d < 2048 else f"no (grew {d} kB more than the control)"
    except (IndexError, ValueError):
        v = f"no reading: [{got}] [{leak['ctrl']}]"
    expect.text(v, "yes",
                f"4000 {NAME[codec]} reads whose output buffer cannot be allocated grow one backend by under 2 MiB "
                f"more than 4000 LZ4_RAW reads that fail the same way")


# ---- 4. cancel ----------------------------------------------------------------------
@pytest.fixture(scope="module")
def cancel(cus):
    return {c: _cancel(cus, c) for c in ("gzip", "zstd", "brotli")}


def _cancel(cus, codec):
    """One uncancelled read's time, the best of two, then up to three statement_timeouts
    at three tenths of it, as the shell measures them: (premise, cancel)."""
    sql = _rp(cus, f"bomb_{codec}")
    t = None
    for _ in range(2):
        state, ms = _timed(cus["dsn"], sql)
        if state != "ok":
            t = f"(read refused {state})"
            break
        t = ms if t is None else min(t, ms)
    print(f"-- one uncancelled read of bomb_{codec}, best of two: {t} ms")
    if isinstance(t, int):
        to, bound = t * 3 // 10, t // 8
        lat = None
        for _ in range(3):
            state, ms = _timed(cus["dsn"], sql, to)
            if state != "57014" or ms is None:
                lat = f"(read: {state} {ms})"
                break
            lat = ms - to if lat is None else min(lat, ms - to)
            if lat < bound:
                break
        print(f"-- statement_timeout {to} ms: ended {lat} ms past it, best of up to three; bound {bound} ms")
        prem = "yes" if t >= 120 else f"no ({t} ms)"
        cancel = ("yes" if isinstance(lat, int) and lat < bound
                  else f"no ({lat} ms past a {to} ms timeout, bound {bound})")
    else:
        prem = cancel = t
    return prem, cancel


@pytest.mark.parametrize("codec", ["gzip", "zstd", "brotli"])
def test_one_uncancelled_read_takes_120_ms(request, expect, codec):
    cus = _ready(request, expect)
    if cus is None:
        return
    cancel = request.getfixturevalue("cancel")
    expect.text(cancel[codec][0], "yes" if cus["linked"][codec] else "(read refused 0A000)",
                f"premise: one uncancelled read of a {NAME[codec]} page of 0x3FFFFFFE zeros runs to its end and "
                f"takes at least 120 ms")


@pytest.mark.parametrize("codec", ["gzip", "zstd", "brotli"])
def test_a_statement_timeout_lands_mid_decode(request, expect, codec):
    cus = _ready(request, expect)
    if cus is None:
        return
    cancel = request.getfixturevalue("cancel")
    expect.text(cancel[codec][1], "yes" if cus["linked"][codec] else "(read refused 0A000)",
                f"a statement_timeout mid-decode of a {NAME[codec]} page of 0x3FFFFFFE zeros ends the statement "
                f"57014 within an eighth of one read's time")


# ---- survival -----------------------------------------------------------------------
def test_no_backend_died_on_these_files(request, expect):
    cus = _ready(request, expect)
    if cus is None:
        return
    now = _crashes(cus["cluster"])
    before = cus["before"]
    try:
        with psycopg.connect(cus["dsn"], autocommit=True) as conn:
            one = str(conn.execute("SELECT 1").fetchone()[0])
    except psycopg.Error as exc:
        one = query_error(f"{exc.sqlstate} {exc.diag.message_primary}")
    got = f"{one}|{now - before}" if isinstance(before, int) and isinstance(now, int) else "crash count unreadable"
    expect.text(got, "1|0", "no backend died on any of these files")
