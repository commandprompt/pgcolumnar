"""The Avro deflate codec: errors that name the file, a cancel that lands, and no leak
when a block fails mid-stream (#2400). The pytest twin of `test/avro_deflate.sh`, every
check by the shell's name.

av_inflate set its z_stream up with zlib's own malloc allocator, so an ERROR raised
while the stream was open (repalloc out of memory as the buffer grew towards 256 MiB)
never ran inflateEnd, and zlib's state and window, about 40 kB, leaked for the life of
the backend. It never checked for interrupts, so a cancel waited for the whole block,
and its three errors named no file. Every file comes from `test/gen_avro_deflate.py`,
called exactly as the shell calls it.

THE FILE'S NAME: a corrupt block, a truncated block and a block one MiB past
AV_MAX_BLOCK are each refused with their SQLSTATE and a message naming the file, read
whole. CANCEL: a statement_timeout of seven tenths of one uncancelled read of a
200 MiB block ends the statement 57014 within an eighth of that read's time past the
timeout, the best of three; main waited out the block. The timeout lands well inside
the buffer's last big doubling, so an interrupt check once per doubling fails too. The
read must take 80 ms or more, which keeps the bound well above the fix's flat 3 ms and
well below a missed check's 0.23 of a read (#2507). THE LEAK: one backend, held
under an address-space limit 170 MiB above its own size (set from here with
resource.prlimit), reads the block 200 times, each failing 53200 mid-inflate, and its
resident memory grows by under 2 MiB more than 200 reads of a file refused before zlib
starts; main grew 8 MiB. ZFREE: 4000 blocks of 64 KiB each read with peak memory under 64 MB.

EVERY ARM RUNS IN BOTH KINDS OF BUILD: without zlib every read of a deflate file is
refused 0A000 naming the codec and the file, and each check expects that instead.
Whether the module links zlib is read from the installed .so.

A BACKEND THAT DIED DOES NOT PASS AS ONE THAT SURVIVED: survival reads the server log's
count of killed backends. ON A PRIVATE DATABASE.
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

DB = "pgc_avro_deflate"
TEST = pathlib.Path(__file__).resolve().parents[1]
GEN = TEST / "gen_avro_deflate.py"
ZSYM = re.compile(r"^(inflate|deflate|crc32|adler32)")
HWM = r"SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
TIMEOUT_MESSAGE = "canceling statement due to statement timeout"
FAIL_LOOP = r"""
CREATE OR REPLACE FUNCTION pgc_deflate_fail_loop(f text, n int) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r0 bigint; r1 bigint; st text; states text := ''; lim text; i int;
BEGIN
  FOR i IN 1..500 LOOP
    lim := substring(pg_read_file('/proc/self/limits') from 'Max address space +(\S+)');
    EXIT WHEN lim <> 'unlimited';
    PERFORM pg_sleep(0.01);
  END LOOP;
  IF lim = 'unlimited' THEN RETURN 'no address-space limit arrived'; END IF;
  BEGIN PERFORM count(*) FROM pgcolumnar.read_avro_manifest(f); EXCEPTION WHEN others THEN NULL; END;
  r0 := substring(pg_read_file('/proc/self/status') from 'VmRSS:\s*(\d+)')::bigint;
  FOR i IN 1..n LOOP
    BEGIN
      PERFORM count(*) FROM pgcolumnar.read_avro_manifest(f);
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


def _outcome(dsn, sql):
    """-> the statement's one value as text, or "error: SQLSTATE message"."""
    e = _err_of(dsn, sql)
    return _value(dsn, sql) if e == "ok" else f"error: {e}"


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
    `path` 200 times; or what happened instead."""
    app = "pgc_deflate_leak"
    got = {}

    def run():
        try:
            with psycopg.connect(dsn, autocommit=True, application_name=app) as conn:
                conn.execute("SET statement_timeout = '300s'")
                got["r"] = str(conn.execute("SELECT pgc_deflate_fail_loop(%s, 200)", (str(path),)).fetchone()[0])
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
def avd(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    dsn = pgc_cluster.dsn(dbname=DB)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        c.execute(FAIL_LOOP)
    w = server_dir / "avd"
    shutil.rmtree(w, ignore_errors=True)
    w.mkdir()
    w.chmod(0o755)
    p = subprocess.run([sys.executable, str(GEN), str(w)], capture_output=True, text=True)
    lines = (p.stdout + p.stderr).strip().splitlines()
    for f in w.glob("*.avro"):
        f.chmod(0o644)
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
    zlib = any(ZSYM.match(s) for s in undef)
    print(f"-- the installed module links zlib: {'yes' if zlib else 'no'}")
    r = {"dsn": dsn, "w": w, "gen": lines[-1] if lines else "", "facts": facts, "zlib": zlib,
         "before": _crashes(pgc_cluster), "cluster": pgc_cluster}
    yield r
    shutil.rmtree(w, ignore_errors=True)
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _path(avd, name):
    return avd["w"] / f"{name}.avro"


def _av(avd, name):
    return f"pgcolumnar.read_avro_manifest('{_path(avd, name)}')"


def _zl(avd, linked, not_linked):
    return linked if avd["zlib"] else not_linked


def _nozlib(avd, name):
    return f'0A000 columnar: Avro file "{_path(avd, name)}" uses codec "deflate", which this build cannot decode'


def _fact(avd, name, field):
    return avd["facts"].get(name, {}).get(field, "")


def test_the_generator_wrote_every_file(avd, expect):
    f = lambda n, k: _fact(avd, n, k)
    expect.text(avd["gen"], "wrote 6 files", "premise: the generator wrote every file")
    expect.text(f"{f('corrupt', 'zlib')} {f('truncated', 'zlib')} {f('over', 'zlib')} {f('big', 'zlib')} "
                f"{f('many', 'zlib')} {f('many', 'blocks')}",
                "error:Error_-3_while_decompressing_data truncated:523845 ok:269484032 ok:209715200 ok:65536 4000",
                "premise: Python's zlib refuses the corrupt block, finds the truncated one short, "
                "and inflates the rest to their stated sizes")


# ---- the file's name ---------------------------------------------------------------
def test_a_corrupt_block_names_the_file(avd, expect):
    expect.text(_err_of(avd["dsn"], f"SELECT count(*) FROM {_av(avd, 'corrupt')}"),
                _zl(avd, f'XX001 columnar: corrupt Avro deflate block in "{_path(avd, "corrupt")}"',
                    _nozlib(avd, "corrupt")),
                "a corrupt Avro deflate block is refused XX001 naming the file")


def test_a_truncated_block_names_the_file(avd, expect):
    expect.text(_err_of(avd["dsn"], f"SELECT count(*) FROM {_av(avd, 'truncated')}"),
                _zl(avd, f'XX001 columnar: truncated Avro deflate block in "{_path(avd, "truncated")}"',
                    _nozlib(avd, "truncated")),
                "a truncated Avro deflate block is refused XX001 naming the file")


def test_a_block_past_the_limit_names_the_file(avd, expect):
    expect.text(_err_of(avd["dsn"], f"SELECT count(*) FROM {_av(avd, 'over')}"),
                _zl(avd, f'54000 columnar: Avro block in "{_path(avd, "over")}" exceeds 268435456 bytes',
                    _nozlib(avd, "over")),
                "an Avro deflate block one MiB past the 256 MiB block limit is refused 54000 naming the file")


# ---- still reads --------------------------------------------------------------------
def test_a_200_mib_block_reads_as_no_entries(avd, expect):
    expect.text(_outcome(avd["dsn"], f"SELECT count(*) FROM {_av(avd, 'big')}"),
                _zl(avd, "0", "error: " + _nozlib(avd, "big")),
                "a 200 MiB Avro deflate block reads as no entries (refused 0A000 without zlib)")


def test_4000_blocks_read_with_flat_peak_memory(avd, expect):
    expect.text(_peak(avd["dsn"], f"SELECT count(*) FROM {_av(avd, 'many')}", 64),
                _zl(avd, "ok peak under 64 MB", "0A000 peak under 64 MB"),
                "a file of 4000 Avro deflate blocks of 64 KiB each reads with peak memory under 64 MB, so each block's "
                "zlib state is freed with it (refused 0A000 without zlib)")


def test_4000_blocks_read_as_no_entries(avd, expect):
    expect.text(_outcome(avd["dsn"], f"SELECT count(*) FROM {_av(avd, 'many')}"),
                _zl(avd, "0", "error: " + _nozlib(avd, "many")),
                "a file of 4000 Avro deflate blocks of 64 KiB each reads as no entries (refused 0A000 without zlib)")


# ---- cancel -------------------------------------------------------------------------
@pytest.fixture(scope="module")
def cancel(avd):
    """One uncancelled read's time, the best of three, then the best of three
    statement_timeouts at seven tenths of it, as the shell measures them."""
    sql = f"SELECT count(*) FROM {_av(avd, 'big')}"
    t = None
    for _ in range(3):
        state, ms = _timed(avd["dsn"], sql)
        if state != "ok":
            t = f"(read refused {state})"
            break
        t = ms if t is None else min(t, ms)
    print(f"-- one uncancelled read of the 200 MiB block, best of three: {t} ms")
    if not isinstance(t, int):
        return {"premise": t, "cancel": t}
    to, bound = t * 7 // 10, t // 8
    lat = None
    for _ in range(3):
        state, ms = _timed(avd["dsn"], sql, to)
        if state != "57014" or ms is None:
            lat = f"(read: {state} {ms})"
            break
        lat = ms - to if lat is None else min(lat, ms - to)
    print(f"-- statement_timeout {to} ms: ended {lat} ms past it, best of three; bound {bound} ms")
    return {"premise": "yes" if t >= 80 else f"no ({t} ms)",
            "cancel": "yes" if isinstance(lat, int) and lat < bound
            else f"no ({lat} ms past a {to} ms timeout, bound {bound})"}


def test_one_read_of_the_200_mib_block_runs_and_takes_80_ms(avd, cancel, expect):
    expect.text(cancel["premise"], _zl(avd, "yes", "(read refused 0A000)"),
                "one uncancelled read of the 200 MiB Avro deflate block runs to its end and takes at least 80 ms "
                "(refused 0A000 without zlib)")


def test_a_statement_timeout_lands_mid_inflate(avd, cancel, expect):
    expect.text(cancel["cancel"], _zl(avd, "yes", "(read refused 0A000)"),
                "a statement_timeout mid-inflate of a 200 MiB Avro deflate block ends the statement 57014 "
                "within an eighth of one read's time (refused 0A000 without zlib)")


# ---- the leak -----------------------------------------------------------------------
@pytest.fixture(scope="module")
def leak(avd):
    big = _fail_loop(avd["dsn"], _path(avd, "big"))
    ctrl = _fail_loop(avd["dsn"], _path(avd, "malformed"))
    print(f"-- 200 failed reads in one backend: mid-inflate [{big}], refused before zlib [{ctrl}]")
    return big, ctrl


def test_every_oom_read_fails_53200(avd, leak, expect):
    expect.text(leak[0].rsplit(" ", 1)[0], _zl(avd, "53200", "0A000"),
                "premise: each of 200 reads of the 200 MiB block under the address-space limit fails 53200, "
                "out of memory mid-inflate (0A000 without zlib)")


def test_every_control_read_fails_before_zlib(avd, leak, expect):
    expect.text(leak[1].rsplit(" ", 1)[0], _zl(avd, "XX001", "0A000"),
                "premise: each of 200 reads of the control file fails XX001, refused before zlib starts "
                "(0A000 without zlib)")


def test_failed_inflates_do_not_leak(avd, leak, expect):
    try:
        d = int(leak[0].rsplit(" ", 1)[1]) - int(leak[1].rsplit(" ", 1)[1])
        got = "yes" if d < 2048 else f"no (grew {d} kB more than the control)"
    except (IndexError, ValueError):
        got = f"no reading: [{leak[0]}] [{leak[1]}]"
    expect.text(got, "yes",
                "200 Avro deflate reads that fail out of memory mid-inflate grow one backend by under 2 MiB "
                "more than 200 refused before zlib starts")


# ---- survival -----------------------------------------------------------------------
def test_no_backend_died_on_a_deflate_file(avd, expect):
    now = _crashes(avd["cluster"])
    before = avd["before"]
    got = (f"{_value(avd['dsn'], 'SELECT 1')}|{now - before}"
           if isinstance(before, int) and isinstance(now, int) else "crash count unreadable")
    expect.text(got, "1|0", "no backend died on any of these files")
