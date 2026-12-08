"""The raw snappy decoder: copies at memcpy speed, a cancel that lands, and the same
bytes out (#2386). The pytest twin of `test/snappy_copies.sh`, every check by the
shell's name.

One decoder, snappy_raw_uncompress, reads Parquet SNAPPY pages and Avro snappy blocks
(#2384). It copied every copy element one byte at a time, which took 2.9 s for a
256 MiB page, and it never checked for interrupts, so a cancel waited for the whole
block. Every stream comes from `test/gen_snappy_copies.py`, called exactly as the shell
calls it: it builds each stream element by element and stops unless pyarrow's snappy
decoder, an independent implementation, decodes it to the generator's own output.

OUTPUT: the md5 of the Parquet value against the generator's, and the Avro block's CRC,
for overlapping copies, copies straddling each MiB boundary, an output of exactly 8 MiB,
4-byte offsets and seeded random streams. REFUSALS: copies from offset 0 or before the
output, and past the stream's own length, are XX001; copies running 255 MiB past a 1 MiB
length stop at it, by peak memory. CANCEL: pg_cancel_backend returns 57014 within 500 ms,
the best of three; main waited 2.3 s. The offset-1 block decodes for over a second even
after the fix, so only an interrupt check inside the copy loop meets the bound there.

SPEED, as same-run ratios of the minimum of three runs: a 256 MiB page of
non-overlapping copies against the same bytes as one literal (bound 2), and a 256 MiB
Avro block of them against the same bytes as one deflate block (bound 6).
PGC_SKIP_TIMING, AS lib.sh READS IT (#2370): with PGC_SKIP_TIMING=1 the two ratios are
declared unrunnable under the shell's names and nothing is timed, and
expected_unrunnable.txt lists both tests `if-env PGC_SKIP_TIMING=1`. The cancel checks
run everywhere, as test/cancel_decode.sh's do.

A BACKEND THAT DIED DOES NOT PASS AS ONE THAT SURVIVED: survival reads the server log's
count of killed backends. ON A PRIVATE DATABASE.
"""
import os
import pathlib
import shutil
import subprocess
import sys
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_snappy_copies"
TEST = pathlib.Path(__file__).resolve().parents[1]
GEN = TEST / "gen_snappy_copies.py"
MEASURING = os.environ.get("PGC_SKIP_TIMING", "0") != "1"
SKIP_RATIO = ("PGC_SKIP_TIMING: wall-clock ratio; the shell twin skips it under the same flag "
              "and measures nothing")
GEN_WANT = "wrote 10 streams, each decoded the same by pyarrow, and 6 to refuse"
HWM = r"SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
SAME = (("run1", "copies from offset 1, in every copy encoding"),
        ("lenm1", "copies whose offset is the length less one"),
        ("mixed", "copies from offsets below, at and past their length, ending on a copy"),
        ("span", "copies straddling every MiB boundary, and a literal straddling three"),
        ("exact", "exactly 8 MiB, ending on a copy at its last byte"),
        ("far", "copies with 4-byte offsets, up to 3 MiB back"),
        ("random", "seeded random elements of every type"),
        ("fastcopy", "256 MiB of non-overlapping copies"),
        ("slowrun", "256 MiB of copies from offset 1"))
BAD = (("offset0", "a copy from offset 0"),
       ("before1", "a copy from one byte before its output"),
       ("beforefar", "a copy from 2 GiB before its output"),
       ("pastclaim", "a copy one byte past the stream's length"),
       ("pastclaimov", "an overlapping copy one byte past the stream's length"))
CANCEL_MESSAGE = "canceling statement due to user request"


def _err_of(dsn, sql):
    """-> "SQLSTATE message" of the statement's error, or "ok" when it ran."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET statement_timeout = '120s'")
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return f"{exc.sqlstate} {exc.diag.message_primary}"
    return "ok"


def _value(dsn, sql):
    """-> the statement's one value as text, or a query_error() naming the failure."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET statement_timeout = '120s'")
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(f"{exc.sqlstate} {exc.diag.message_primary}")
    return query_error(f"no value from {sql}") if row is None or row[0] is None else str(row[0])


def _refusal(dsn, sql, want, word):
    e = _err_of(dsn, sql)
    return f"{want}|words:yes" if e.split(" ", 1)[0] == want and word in e else f"got [{e}]"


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


def _crashes(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _cancel_once(dsn, sql):
    """-> milliseconds from pg_cancel_backend to the statement's end, or what happened
    instead. The statement reads the file 50 times, each a fresh decode, so it is still
    running when the cancel arrives 150 ms after it started."""
    app = "pgc_snappy_cancel"
    got = {}

    def run():
        try:
            with psycopg.connect(dsn, autocommit=True, application_name=app) as conn:
                conn.execute(sql).fetchall()
            got["r"] = "not cancelled: it ran to the end"
        except psycopg.Error as exc:
            got["r"] = (None if exc.sqlstate == "57014" and exc.diag.message_primary == CANCEL_MESSAGE
                        else f"not cancelled: {exc.sqlstate} {exc.diag.message_primary}")

    t = threading.Thread(target=run)
    t.start()
    with psycopg.connect(dsn, autocommit=True) as c:
        pid = None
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
            t.join()
            return f"never active: {got.get('r')}"
        time.sleep(0.15)
        t0 = time.monotonic()
        c.execute("SELECT pg_cancel_backend(%s)", (pid,))
        t.join()
        t1 = time.monotonic()
    return got["r"] if got.get("r") else int((t1 - t0) * 1000)


def _cancel_ms(dsn, sql):
    """-> the best of three, or the first reading that was not a number: scheduling
    noise only adds latency, so the minimum is the cleanest reading."""
    best = None
    for _ in range(3):
        ms = _cancel_once(dsn, sql)
        if not isinstance(ms, int):
            return ms
        best = ms if best is None else min(best, ms)
    return best


def _under(ms, bound):
    return "yes" if isinstance(ms, int) and ms < bound else f"no ({ms} ms)"


def _ms_of(dsn, sql):
    """-> the minimum of three timed runs in ms, each on its own connection, or the error."""
    best = None
    for _ in range(3):
        t0 = time.monotonic()
        e = _err_of(dsn, sql)
        ms = (time.monotonic() - t0) * 1000.0
        if e != "ok":
            return f"error: {e}"
        best = ms if best is None else min(best, ms)
    return best


def _ratio(a, b, bound):
    if not isinstance(a, float) or not isinstance(b, float) or b <= 0:
        return f"not a measurement: a=[{a}] b=[{b}]"
    return "yes" if a / b <= bound else f"no ({a / b:.2f}x, a={a:.0f}ms b={b:.0f}ms)"


@pytest.fixture(scope="module")
def snc(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    dsn = pgc_cluster.dsn(dbname=DB)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
    w = server_dir / "snc"
    shutil.rmtree(w, ignore_errors=True)
    w.mkdir()
    w.chmod(0o777)
    p = subprocess.run([sys.executable, str(GEN), str(w)], capture_output=True, text=True)
    lines = (p.stdout + p.stderr).strip().splitlines()
    facts = {}
    try:
        for line in (w / "facts.txt").read_text().splitlines():
            name, *fields = line.split()
            facts[name] = dict(f.split("=", 1) for f in fields)
    except OSError:
        pass
    r = {"dsn": dsn, "w": w, "gen": lines[-1] if lines else "", "facts": facts,
         "before": _crashes(pgc_cluster), "cluster": pgc_cluster}
    yield r
    shutil.rmtree(w, ignore_errors=True)
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _pq(snc, name):
    return f"pgcolumnar.read_parquet('{snc['w'] / (name + '.parquet')}') AS t(v bytea)"


def _av(snc, name):
    return f"pgcolumnar.read_avro_manifest('{snc['w'] / (name + '.avro')}')"


def _fact(snc, name, field):
    return snc["facts"].get(name, {}).get(field, "")


def _rep(snc, kind, name):
    if kind == "pq":
        return ("SELECT sum(octet_length(v)) FROM generate_series(1, 50) g, LATERAL pgcolumnar.read_parquet("
                f"CASE WHEN g > 0 THEN '{snc['w'] / (name + '.parquet')}' END) AS t(v bytea)")
    return ("SELECT count(*) FROM generate_series(1, 50) g, LATERAL pgcolumnar.read_avro_manifest("
            f"CASE WHEN g > 0 THEN '{snc['w'] / (name + '.avro')}' END) t")


def _ready(request, expect):
    """-> the module fixture, or None after declining by the shell's skip name.

    THE DECLINE COMES FIRST, BEFORE THE FIXTURE IS ASKED FOR (#2417). The fixture runs
    a generator that needs pyarrow, so without it the fixture errored at setup and
    every test that named it as a parameter failed rather than declined: only the
    one test below declined, and the shell skips the whole suite under this name.
    capability_sweep.sh's twins half found it.
    """
    if expect.require_module("pyarrow", name="pyarrow checks every snappy stream the generator writes") is None:
        return None
    return request.getfixturevalue("snc")


# ---- what the shell needs before it starts ------------------------------------------
def test_pyarrow_checks_the_snappy_streams(expect):
    """The shell skips the whole suite without pyarrow, under this name."""
    pyarrow = expect.require_module("pyarrow", name="pyarrow checks every snappy stream the generator writes")
    if pyarrow is None:
        return
    expect.text(str(pyarrow.Codec.is_available("snappy")), "True",
                "premise: pyarrow has the snappy codec the generator checks with")


def test_the_generator_checked_every_stream(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    f = lambda n, k: _fact(snc, n, k)
    expect.text(snc["gen"], GEN_WANT,
                "premise: the generator wrote every stream, and pyarrow decoded each to the generator's own output")
    expect.text(f"{f('fastcopy', 'copies')}/{f('fastcopy', 'overlapping')} "
                f"{f('slowrun', 'copies')}/{f('slowrun', 'overlapping')} {f('fastlit', 'copies')} md5={f('fastlit', 'md5')}",
                f"4194240/0 4194304/4194304 0 md5={f('fastcopy', 'md5')}",
                "premise: fastcopy holds only non-overlapping copies, slowrun only overlapping ones, "
                "and fastlit is fastcopy's bytes as one literal")
    expect.text(f"{f('run1', 'overlapping')} {f('lenm1', 'overlapping')} {f('span', 'bytes')} {f('exact', 'bytes')}",
                "16450 134 12582935 8388608",
                "premise: every copy in run1 and lenm1 overlaps, span is 12 MiB and 7 bytes, and exact is 8 MiB")
    refs = "".join(f"{f(n, 'pyarrow')} " for n in ("offset0", "before1", "beforefar", "pastclaim",
                                                    "pastclaimov", "pastclaimbig"))
    expect.text(refs, "refuses " * 6, "premise: pyarrow refuses each of the six streams the reader must refuse")


# ---- output -------------------------------------------------------------------------
@pytest.mark.parametrize("name,what", SAME, ids=[s[0] for s in SAME])
def test_a_stream_decodes_to_the_bytes_pyarrow_decodes(request, expect, name, what):
    snc = _ready(request, expect)
    if snc is None:
        return
    expect.text(_value(snc["dsn"], f"SELECT md5(v) FROM {_pq(snc, name)}"), _fact(snc, name, "md5"),
                f"a Parquet SNAPPY page of {what} decodes to the bytes pyarrow decodes")
    expect.text(_value(snc["dsn"], f"SELECT count(*) FROM {_av(snc, name)}"), "0",
                f"an Avro snappy block of {what} decodes to the bytes pyarrow decodes, by its CRC")


# ---- refusals -----------------------------------------------------------------------
@pytest.mark.parametrize("name,what", BAD, ids=[b[0] for b in BAD])
def test_a_bad_copy_is_refused(request, expect, name, what):
    snc = _ready(request, expect)
    if snc is None:
        return
    expect.text(_refusal(snc["dsn"], f"SELECT md5(v) FROM {_pq(snc, name)}", "XX001", "could not decode"),
                "XX001|words:yes", f"a Parquet SNAPPY page with {what} is refused XX001")
    expect.text(_refusal(snc["dsn"], f"SELECT count(*) FROM {_av(snc, name)}", "XX001", "corrupt Avro snappy block"),
                "XX001|words:yes", f"an Avro snappy block with {what} is refused XX001")


def test_copies_past_the_length_stop_at_it(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    expect.text(_peak(snc["dsn"], f"SELECT count(*) FROM {_pq(snc, 'pastclaimbig')}", 64), "XX001 peak under 64 MB",
                "a Parquet SNAPPY page whose copies run 255 MiB past its 1 MiB length is refused XX001 "
                "with peak memory under 64 MB")
    expect.text(_peak(snc["dsn"], f"SELECT count(*) FROM {_av(snc, 'pastclaimbig')}", 64), "XX001 peak under 64 MB",
                "an Avro snappy block whose copies run 255 MiB past its 1 MiB length is refused XX001 "
                "with peak memory under 64 MB")


# ---- cancel -------------------------------------------------------------------------
def test_one_offset_1_read_outlasts_the_cancel_bound(request, expect):
    """What makes the offset-1 arms mean something: a cancel that waited for the decoder
    could not meet the bound."""
    snc = _ready(request, expect)
    if snc is None:
        return
    t0 = time.monotonic()
    got = _value(snc["dsn"], f"SELECT count(*) FROM {_av(snc, 'slowrun')}")
    ms = int((time.monotonic() - t0) * 1000)
    print(f"-- one uncancelled read of the 256 MiB offset-1 Avro block: {ms} ms ({got})")
    expect.text("yes" if got == "0" and ms > 500 else f"no ({ms} ms, {got})", "yes",
                "premise: one read of the 256 MiB offset-1 Avro block outlasts the 500 ms bound")


def test_a_cancel_lands_in_avro_copies(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    ms = _cancel_ms(snc["dsn"], _rep(snc, "av", "fastcopy"))
    print(f"-- cancel latency, best of three: {ms} ms")
    expect.text(_under(ms, 500), "yes",
                "a backend decoding a 256 MiB Avro snappy block of non-overlapping copies is cancelled 57014 within 500 ms")


def test_a_cancel_lands_in_avro_offset_1_copies(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    ms = _cancel_ms(snc["dsn"], _rep(snc, "av", "slowrun"))
    print(f"-- cancel latency, best of three: {ms} ms")
    expect.text(_under(ms, 500), "yes",
                "a backend decoding a 256 MiB Avro snappy block of offset-1 copies is cancelled 57014 within 500 ms")


def test_a_cancel_lands_in_parquet_offset_1_copies(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    ms = _cancel_ms(snc["dsn"], _rep(snc, "pq", "slowrun"))
    print(f"-- cancel latency, best of three: {ms} ms")
    expect.text(_under(ms, 500), "yes",
                "a backend decoding a 256 MiB Parquet SNAPPY page of offset-1 copies is cancelled 57014 within 500 ms")


# ---- speed --------------------------------------------------------------------------
def test_parquet_copies_decode_about_as_fast_as_a_literal(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    if not MEASURING:
        expect.cannot_run("UNMET_PRECONDITION", SKIP_RATIO,
                          name="a 256 MiB Parquet SNAPPY page of non-overlapping copies decodes in at most twice "
                               "the time of the same bytes as one literal")
        return
    a = _ms_of(snc["dsn"], f"SELECT octet_length(v) FROM {_pq(snc, 'fastcopy')}")
    b = _ms_of(snc["dsn"], f"SELECT octet_length(v) FROM {_pq(snc, 'fastlit')}")
    print(f"-- 256 MiB Parquet, minimum of three: copies {a} ms, literal {b} ms")
    expect.text(_ratio(a, b, 2), "yes",
                "a 256 MiB Parquet SNAPPY page of non-overlapping copies decodes in at most twice "
                "the time of the same bytes as one literal")


def test_avro_copies_decode_within_6x_of_deflate(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    if not MEASURING:
        expect.cannot_run("UNMET_PRECONDITION", SKIP_RATIO,
                          name="a 256 MiB Avro snappy block of non-overlapping copies decodes in at most 6 times "
                               "the time of the same bytes as one deflate block")
        return
    a = _ms_of(snc["dsn"], f"SELECT count(*) FROM {_av(snc, 'fastcopy')}")
    b = _ms_of(snc["dsn"], f"SELECT count(*) FROM {_av(snc, 'fastdeflate')}")
    print(f"-- 256 MiB Avro, minimum of three: snappy copies {a} ms, deflate {b} ms")
    expect.text(_ratio(a, b, 6), "yes",
                "a 256 MiB Avro snappy block of non-overlapping copies decodes in at most 6 times "
                "the time of the same bytes as one deflate block")


# ---- survival -----------------------------------------------------------------------
def test_no_backend_died_on_a_snappy_stream(request, expect):
    snc = _ready(request, expect)
    if snc is None:
        return
    now = _crashes(snc["cluster"])
    before = snc["before"]
    got = (f"{_value(snc['dsn'], 'SELECT 1')}|{now - before}"
           if isinstance(before, int) and isinstance(now, int) else "crash count unreadable")
    expect.text(got, "1|0", "no backend died on any of these streams")
