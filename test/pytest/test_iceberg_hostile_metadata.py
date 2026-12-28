"""What a hostile Iceberg table or REST catalog can make one backend hold or do is bounded
by what the scan reads (#2434). The pytest twin of `test/iceberg_hostile_metadata.sh`,
every check by the shell's name.

Before the fix: a manifest listed K times held K times its decoded entries; every
deletion vector was decoded and kept to the 16M-position cap, scanned file or not, past
its file's rows or not; each vector re-read its whole Puffin file; metadata.json and a
REST loadTable reply inflated about 88 times as jsonb (60 MB of zeros raised XX000); and a
delete file listed K times was read and kept K times.

The tables are generated at test time by `test/fixtures/iceberg/gen_hostile_metadata.py`,
fixture data both harnesses run; its header is the oracle. Each memory reading is VmHWM
from /proc for the backend of a connection opened for that one statement, before and
after it, at work_mem 64kB, judged against a control that reads the same data file; an
arm whose peak is well below its control's is not a measurement (#2199), and its claim is
then unrunnable. The DEBUG1 lines the scan prints count what it read. ON A PRIVATE
DATABASE, with the tables in `server_dir`. Without pyarrow every test declines by the
shell's skip name.
"""
import os
import pathlib
import subprocess
import sys
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_iceberg_hostile_metadata"
TEST = pathlib.Path(__file__).resolve().parents[1]
GENERATOR = TEST / "fixtures" / "iceberg" / "gen_hostile_metadata.py"
COLS = "AS t(id bigint)"
ALLOW = "SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'"
MAXC = "pgcolumnar.iceberg_json_max_containers"
MAXV = "pgcolumnar.iceberg_json_max_values"
NOSUPER = "pgc_hm_nosuper"
REST_NAME = ("a REST loadTable reply holding more than 1000000 JSON arrays is refused before it is "
             "built (54000)")


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _one(dsn, sql, setup=None):
    """-> the first column of the first row as text ("" for NULL), or the failed query"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            if setup:
                conn.execute(setup)
            v = conn.execute(sql).fetchone()[0]
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "" if v is None else str(v)


def _refusal(dsn, sql, phrase, setup=None):
    """-> the SQLSTATE when sql is refused with phrase in its primary message, the
    SQLSTATE with another refusal's message, "no error (...)", or query_error()"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            if setup:
                conn.execute(setup)
            v = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        msg = exc.diag.message_primary or ""
        return exc.sqlstate if phrase in msg else f"{exc.sqlstate} (another refusal: {msg})"
    return f"no error ({v[0][0] if v and v[0] else ''})"


def _hint(dsn, sql):
    """-> the hint of the error sql raised, "(no hint)" when it raised one without a
    hint, "no error (...)", or query_error()"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            v = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        return exc.diag.message_hint or "(no hint)"
    return f"no error ({v[0][0] if v and v[0] else ''})"


def _debug_line(dsn, sql, pattern):
    """-> the first DEBUG1 line holding pattern, from after it, or "(no line)" """
    lines = []
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.add_notice_handler(lambda d: lines.append(d.message_primary or ""))
            conn.execute("SET client_min_messages = debug1")
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    for line in lines:
        if pattern in line:
            return line.split(pattern, 1)[1].strip()
    return "(no line)"


def _field(line, key):
    kv = dict(w.split("=", 1) for w in line.split() if "=" in w)
    return f"{key}={kv.get(key, '')}"


def _hwm(pid):
    try:
        for line in pathlib.Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1])
    except OSError:
        pass
    return None


def _peak(dsn, sql):
    """-> kB the backend's VmHWM rose by over sql, in a connection of its own; None when
    it cannot be read or the statement errored"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET work_mem = '64kB'")
            pid = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
            base = _hwm(pid)
            conn.execute(sql).fetchall()
            pk = _hwm(pid)
    except psycopg.Error:
        return None
    return pk - base if base is not None and pk is not None else None


def _scan(mdir, t):
    return f"SELECT count(*) FROM pgcolumnar.iceberg_scan('{mdir / (t + '.metadata.json')}') {COLS}"


def _ids_sql(mdir, t):
    return (f"SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM "
            f"pgcolumnar.iceberg_scan('{mdir / (t + '.metadata.json')}') {COLS}")


def _objstore_installed(pg_config):
    try:
        lib = subprocess.run([pg_config, "--pkglibdir"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return False
    return bool(lib) and (pathlib.Path(lib) / "pgcolumnar_objstore.so").is_file()


IDS = ("base", "datatwice", "rep1", "rep8", "dvctl", "dvall", "dvfake", "dvpast", "dvmany",
       "pd1", "pd4", "pdseq", "eq4", "jsonnear")
PEAKS = ("base", "rep1", "rep8", "dvctl", "dvfake", "dvpast", "pd1", "pd4")


@pytest.fixture(scope="module")
def hm(pgc_cluster, server_dir):
    # Without pyarrow the generator fails and writes nothing; every test then
    # declines by the shell's skip name before reading any of this.
    dest = server_dir / "hostile"
    dest.mkdir(exist_ok=True)
    dest.chmod(0o777)
    res = subprocess.run([sys.executable, str(GENERATOR), str(dest)],
                         capture_output=True, text=True, timeout=600)
    facts = dict(l.split("\t", 1) for l in res.stdout.splitlines() if "\t" in l)
    for p in [dest, *dest.rglob("*")]:
        p.chmod(0o777 if p.is_dir() else 0o666)
    mdir = dest / "db" / "t" / "metadata"
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    srv = None
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {"facts": facts, "gen_err": res.stderr.strip()}
        for t in IDS:
            r[t] = _one(dsn, _ids_sql(mdir, t))
        r["dvrepeat"] = _refusal(dsn, _scan(mdir, "dvrepeat"), "repeats a position")
        r["dbg dvfake"] = _debug_line(dsn, _scan(mdir, "dvfake"), "deletion vectors:")
        r["dbg dvmany"] = _debug_line(dsn, _scan(mdir, "dvmany"), "deletion vectors:")
        r["dbg pd4"] = _debug_line(dsn, _scan(mdir, "pd4"), "position-delete index:")
        r["dbg eq4"] = _debug_line(dsn, _scan(mdir, "eq4"), "equality-delete probe:")
        r["jsonmany"] = _refusal(dsn, _scan(mdir, "jsonmany"),
                                 "holds more than 1000000 JSON objects and arrays")
        r["jsonzeros"] = _refusal(dsn, _scan(mdir, "jsonzeros"), "holds more than 8000000 JSON values")
        r["jsonvalues"] = _refusal(dsn, _scan(mdir, "jsonvalues"), "holds more than 8000000 JSON values")
        r["jsonmany raised"] = _one(dsn, _ids_sql(mdir, "jsonmany"), setup=f"SET {MAXC} = 2000000")
        r["jsonvalues raised"] = _one(dsn, _ids_sql(mdir, "jsonvalues"), setup=f"SET {MAXV} = 9000000")
        r["hints"] = f"{_hint(dsn, _scan(mdir, 'jsonmany'))}|{_hint(dsn, _scan(mdir, 'jsonvalues'))}"
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP ROLE IF EXISTS {NOSUPER}")
            a.execute(f"CREATE ROLE {NOSUPER}")
        r["nosuper"] = "|".join(
            _refusal(dsn, f"SET {g} = {v}", "permission denied to set parameter", setup=f"SET ROLE {NOSUPER}")
            for g, v in ((MAXC, 2000000), (MAXV, 9000000)))
        r["objstore"] = _objstore_installed(pgc_cluster.pg_config)
        r["mdloc"] = f"file://{mdir / 'base.metadata.json'}"
        if r["objstore"]:
            from pgc_cluster import pick_port
            port = pick_port(40)
            out = server_dir / "hm_rest.out"
            srv = subprocess.Popen([sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(port),
                                    "--log", str(server_dir / "hm_rest.log"), "--namespace", "db",
                                    "--table", "events", "--metadata-location", r["mdloc"]],
                                   stdout=open(out, "w"), stderr=subprocess.STDOUT)
            for _ in range(50):
                if out.is_file() and "READY" in out.read_text(errors="replace"):
                    break
                time.sleep(0.1)
            cat = f"http://127.0.0.1:{port}"
            r["rest events"] = _one(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{cat}', 'db', 'events')",
                                    setup=ALLOW)
            r["rest hugejson"] = _refusal(
                dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{cat}', 'db', 'hugejson')",
                "REST catalog's table reply holds more than 1000000 JSON objects and arrays", setup=ALLOW)
        r["peaks"] = {t: _peak(dsn, _scan(mdir, t)) for t in PEAKS}
        print(f"-- VmHWM rise, kB: {r['peaks']}")
        yield r
    finally:
        if srv is not None:
            srv.kill()
            srv.wait()
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            a.execute(f"DROP ROLE IF EXISTS {NOSUPER}")


def _hm(request, expect):
    """-> the module fixture, or None after declining by the shell's skip name"""
    if expect.require_module(
            "pyarrow", name="pyarrow not available; the hostile-metadata suite builds its tables with it") is None:
        return None
    return request.getfixturevalue("hm")  # after the decline (#2417)


def _fact(hm, key):
    return hm["facts"].get(key, "none")


def test_premise_hostile_generator(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(f"{_fact(hm, 'rep_entries')}|{_fact(hm, 'fake_dvs')}|{_fact(hm, 'pd_rows')}",
                "150000|16|2000000", "premise: the generator wrote the tables")


@pytest.mark.parametrize("table,want,name", [
    ("base", "1,2,3,4,5", "premise: the control table returns its five rows"),
    ("datatwice", "1,1,2,2,3,3,4,4,5,5", "a data file listed twice still returns its rows twice"),
    ("dvctl", "1,3,4", "a deletion vector on the scanned data file drops the rows it names"),
    ("dvall", "none", "a deletion vector naming every row of its data file drops them all"),
    ("dvfake", "1,3,4", "deletion vectors naming data files the snapshot lacks drop no row"),
    ("dvpast", "1,3,4", "a deletion vector naming positions past its data file's rows drops the rows it names"),
    ("dvmany", "1,2,3,4,5",
     "three hundred deletion vectors in one Puffin file each drop their own data file's row"),
    ("pdseq", "1,3,4,5", "a delete file listed at two sequence numbers applies where its newer listing does"),
    ("eq4", "1,2,4,5", "an equality-delete file listed four times drops the rows it matches"),
    ("jsonnear", "1,2,3,4,5", "a metadata file holding 990000 JSON arrays still reads"),
])
def test_rows(request, expect, table, want, name):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm[table], want, name)


def test_premise_removed_entries_add_no_row(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(f"{hm['rep1']}|{hm['rep8']}", "1,2,3,4,5|1,2,3,4,5",
                "premise: a manifest of removed entries listed once or eight times adds no row")


def test_position_delete_file_listed_four_times_rows(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(f"{hm['pd1']}|{hm['pd4']}", "1,3,4,5|1,3,4,5",
                "a position-delete file listed once or four times drops the same row")


def test_repeating_vector_refused(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["dvrepeat"], "XX001",
                "a deletion vector repeating a position more often than its file has rows is refused (XX001)")


def test_unscanned_vectors_not_decoded(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["dbg dvfake"], "read=1 skipped=16 puffin_reads=1",
                "deletion vectors naming no data file in the scan are not decoded, and their Puffin "
                "file is read once (#2434)")


def test_puffin_read_once(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["dbg dvmany"], "read=300 skipped=0 puffin_reads=1",
                "three hundred deletion vectors in one Puffin file read it once (#2434)")


def test_position_delete_file_read_once(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    line = hm["dbg pd4"]
    expect.text(f"{_field(line, 'rows')} {_field(line, 'kept')}", "rows=2000000 kept=2000000",
                "a position-delete file listed four times is read once (#2434)")


def test_equality_delete_file_probed_once(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    line = hm["dbg eq4"]
    expect.text(f"{_field(line, 'delete_files')} {_field(line, 'delete_rows')}", "delete_files=1 delete_rows=1",
                "an equality-delete file listed four times is probed once (#2434)")


def test_json_containers_refused(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["jsonmany"], "54000",
                "a metadata file holding more than 1000000 JSON arrays is refused before it is built (54000)")


def test_json_values_refused(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["jsonzeros"], "54000",
                "a metadata file of 30000000 zeros is refused before it is built (54000, not XX000)")


# The two limits are settings a superuser raises for a table whose history is longer
# than the defaults allow (#2434, jdatcmd's review): each refusal's hint names the
# setting that lifts it, and with it raised the same file reads.
def test_json_values_refused_at_default(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["jsonvalues"], "54000",
                "a metadata file holding 8000100 JSON nulls is refused at the default value limit (54000)")


def test_json_containers_raised_reads(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["jsonmany raised"], "1,2,3,4,5",
                "a metadata file holding more than 1000000 JSON arrays reads with iceberg_json_max_containers "
                "raised to 2000000 (#2434)")


def test_json_values_raised_reads(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["jsonvalues raised"], "1,2,3,4,5",
                "a metadata file holding 8000100 JSON nulls reads with iceberg_json_max_values raised to "
                "9000000 (#2434)")


def test_json_refusal_hints_name_the_setting(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["hints"], f"A superuser can raise {MAXC} to read it.|A superuser can raise {MAXV} to read it.",
                "each JSON refusal's hint names the setting that raises its limit (#2434)")


def test_json_limits_need_superuser(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    expect.text(hm["nosuper"], "42501|42501",
                "a role that is not a superuser cannot raise iceberg_json_max_containers or "
                "iceberg_json_max_values (42501)")


def test_premise_rest_fixture(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    if not hm["objstore"]:
        expect.cannot_run("UNMET_PRECONDITION", "the object-store module is not installed",
                          name="premise: the REST fixture resolves an ordinary table")
        return
    expect.text(hm["rest events"], hm["mdloc"], "premise: the REST fixture resolves an ordinary table")


def test_rest_reply_refused(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    if not hm["objstore"]:
        expect.cannot_run("UNMET_PRECONDITION", "the object-store module is not installed", name=REST_NAME)
        return
    expect.text(hm["rest hugejson"], "54000", REST_NAME)


def test_premise_memory_readings(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    p = hm["peaks"]
    ok = all(isinstance(v, int) for v in p.values())
    expect.text("1" if ok else f"0 (readings {p})", "1", "premise: the eight memory arms each produced a reading")


# An arm that costs what its control costs lands on either side of it: one CI run read
# 4 kB, one page, below (#2564). The margin is over the noise and under the control
# itself, 1992 kB at the least, so an arm that read nothing is still refused.
NOISE_KB = 1024


def _below_control(ctl, arm):
    return arm + NOISE_KB < ctl


def test_measurement_rule_allows_noise(expect):
    got = " ".join("refused" if _below_control(c, a) else "measured"
                   for c, a in ((2412, 2408), (2412, 0), (1992, 0)))
    expect.text(got, "measured refused refused",
                "the measurement rule takes an arm one page below its control, and refuses one that read nothing "
                "(#2564)")


def _unmeasured(hm, ctl, arm):
    """-> why the arm is not a measurement, or None. ctl is the data file's own control,
    base: an arm well below it is not a measurement (#2199). The verdict compares the arm with
    its nearer control, which a fixed reader matches to within noise in either direction,
    so that pair is not held to an order."""
    p = hm["peaks"]
    if not all(isinstance(v, int) for v in p.values()) or _below_control(p[ctl], p[arm]):
        return (f"an arm's peak over {NOISE_KB} kB below its control's is not a measurement, from readings "
                f"[{p.get(ctl)}] [{p.get(arm)}]")
    return None


def test_manifest_listed_eight_times(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    p = hm["peaks"]
    why = _unmeasured(hm, "base", "rep8")
    if why:
        expect.cannot_run("UNMET_PRECONDITION", why,
                          name="a manifest listed eight times costs under twice one listing (#2434)")
        return
    expect.text("1" if p["rep8"] < 2 * p["rep1"] else f"0 (one listing [{p['rep1']}] kB, eight [{p['rep8']}] kB)",
                "1", "a manifest listed eight times costs under twice one listing (#2434)")


def test_unscanned_vectors_memory(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    p = hm["peaks"]
    why = _unmeasured(hm, "base", "dvfake")
    if why:
        expect.cannot_run("UNMET_PRECONDITION", why,
                          name="16 deletion vectors naming data files the snapshot lacks cost under 16 MB above "
                               "the control (#2434)")
        return
    expect.text("1" if p["dvfake"] - p["dvctl"] < 16384 else f"0 ({p['dvfake'] - p['dvctl']} kB above the control)",
                "1", "16 deletion vectors naming data files the snapshot lacks cost under 16 MB above the "
                     "control (#2434)")


def test_positions_past_rows_memory(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    p = hm["peaks"]
    why = _unmeasured(hm, "base", "dvpast")
    if why:
        expect.cannot_run("UNMET_PRECONDITION", why,
                          name="a deletion vector naming 4194304 positions past its file's rows costs under 8 MB "
                               "above the control (#2434)")
        return
    expect.text("1" if p["dvpast"] - p["dvctl"] < 8192 else f"0 ({p['dvpast'] - p['dvctl']} kB above the control)",
                "1", "a deletion vector naming 4194304 positions past its file's rows costs under 8 MB above "
                     "the control (#2434)")


def test_position_delete_listed_four_times_memory(request, expect):
    hm = _hm(request, expect)
    if hm is None:
        return
    p = hm["peaks"]
    why = _unmeasured(hm, "base", "pd4")
    if why:
        expect.cannot_run("UNMET_PRECONDITION", why,
                          name="a position-delete file listed four times costs under 1.5 times one listing (#2434)")
        return
    expect.text("1" if 2 * (p["pd4"] - p["base"]) < 3 * (p["pd1"] - p["base"]) else
                f"0 (one listing [{p['pd1'] - p['base']}] kB, four [{p['pd4'] - p['base']}] kB above the "
                f"delete-free control)",
                "1", "a position-delete file listed four times costs under 1.5 times one listing (#2434)")
