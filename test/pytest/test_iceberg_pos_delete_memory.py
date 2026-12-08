"""iceberg_scan holds position deletes in memory near the size of the positions (#2126).
The pytest twin of `test/iceberg_pos_delete_memory.sh`, every check by the shell's name.

Before the fix each position-delete row cost a palloc'd (path, pos, seq) struct, a full
copy of its data-file path and two list cells, held until the scan ended with no
work_mem bound: about 100 bytes plus the path length a row, and the same for rows
naming a data file outside the snapshot, which removed nothing.

The tables are generated at test time by `test/fixtures/iceberg/gen_posdel_memory.py`,
fixture data both harnesses run, as both run `test/arrow_codec_fixtures.py`; its header
is the oracle. Each memory reading is VmHWM from /proc for the backend of a connection
opened for that one statement, before and after it, at work_mem 64kB. The claim is the
excess over the delete-free control, per delete row: under 24 bytes for deletes naming
the data file and under 4 for deletes naming no data file in the snapshot. A delete
arm whose peak is below the control's is not a measurement (#2199), and the two claims
are then unrunnable. ON A PRIVATE DATABASE, with the tables in `server_dir`. Without
pyarrow every test declines by the shell's skip name.
"""
import pathlib
import re
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_iceberg_pos_delete_memory"
GENERATOR = pathlib.Path(__file__).resolve().parents[1] / "fixtures" / "iceberg" / "gen_posdel_memory.py"
N = 2000000
COLS = "AS t(id bigint)"


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _one(dsn, sql):
    """-> the first column of the first row as text ("" for NULL), or the failed query"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            v = conn.execute(sql).fetchone()[0]
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "" if v is None else str(v)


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


def _index_line(dsn, sql):
    """-> "rows=R kept=K paths=P" from the position-delete index's DEBUG1 line (an empty
    value for a field the line lacks), or the failed query"""
    lines = []
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.add_notice_handler(lambda d: lines.append(d.message_primary or ""))
            conn.execute("SET client_min_messages = debug1")
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    for line in lines:
        if "position-delete index:" in line:
            kv = dict(w.split("=", 1) for w in line.split() if "=" in w)
            return f"rows={kv.get('rows', '')} kept={kv.get('kept', '')} paths={kv.get('paths', '')}"
    return "(no position-delete index line)"


def _scan(md):
    return f"SELECT count(*) FROM pgcolumnar.iceberg_scan('{md}') {COLS}"


def _ids(md):
    return f"SELECT string_agg(id::text, ',' ORDER BY id) FROM pgcolumnar.iceberg_scan('{md}') {COLS}"


@pytest.fixture(scope="module")
def pm(pgc_cluster, server_dir):
    # Without pyarrow the generator fails and writes nothing; every test then
    # declines by the shell's skip name before reading any of this.
    dest = server_dir / "posmem"
    dest.mkdir(exist_ok=True)
    dest.chmod(0o777)
    res = subprocess.run([sys.executable, str(GENERATOR), str(dest), str(N)],
                         capture_output=True, text=True, timeout=600)
    facts = dict(l.split("\t", 1) for l in res.stdout.splitlines() if "\t" in l)
    for p in [dest, *dest.rglob("*")]:
        p.chmod(0o777 if p.is_dir() else 0o666)
    mdir = dest / "db" / "t" / "metadata"
    ddir = dest / "db" / "t" / "data"
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {"facts": facts, "gen_err": res.stderr.strip()}
        r["delete file"] = _one(dsn, f"SELECT count(*) || '|' || count(DISTINCT file_path) || '|' || "
                                     f"bool_and(file_path = '{ddir}/big.parquet') FROM pgcolumnar.read_parquet("
                                     f"'{ddir}/posdel-big.parquet') AS t(file_path text, pos bigint)")
        r["control rows"] = _one(dsn, _scan(mdir / "nodel.metadata.json"))
        r["big"] = _one(dsn, f"SELECT count(*) || '|' || sum(id) FROM pgcolumnar.iceberg_scan("
                             f"'{mdir / 'big.metadata.json'}') {COLS}")
        r["other rows"] = _one(dsn, _scan(mdir / "other.metadata.json"))
        r["peaks"] = tuple(_peak(dsn, _scan(mdir / f"{m}.metadata.json")) for m in ("nodel", "big", "other"))
        print(f"-- VmHWM rise, kB (control, naming the file, naming no file): {r['peaks']}")
        for m in ("corr", "dvmix", "twice"):
            r[m] = _one(dsn, _ids(mdir / f"{m}.metadata.json"))
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE SERVER pdm_ice FOREIGN DATA WRAPPER pgcolumnar_iceberg")
            c.execute(f"CREATE FOREIGN TABLE pdm_pr (id bigint) SERVER pdm_ice "
                      f"OPTIONS (metadata_path '{mdir / 'pruned.metadata.json'}')")
            pruned = []
            for qual in ("id < 100", "id >= 200"):
                plan = "\n".join(row[0] for row in c.execute(
                    f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT * FROM pdm_pr WHERE {qual}"))
                m = re.search(r"Files Pruned: (\d+)", plan)
                pruned.append(m.group(1) if m else "")
            r["files pruned"] = "|".join(pruned)
        r["pruned a"] = _one(dsn, "SELECT string_agg(id::text, ',' ORDER BY id) FROM pdm_pr WHERE id < 100")
        r["pruned c"] = _one(dsn, "SELECT string_agg(id::text, ',' ORDER BY id) FROM pdm_pr WHERE id >= 200")
        r["index"] = (_index_line(dsn, _scan(mdir / "corr.metadata.json")) + " | " +
                      _index_line(dsn, "SELECT count(*) FROM pdm_pr WHERE id >= 200"))
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _pa(expect):
    """-> True after declining by the shell's skip name when pyarrow is absent"""
    return expect.require_module(
        "pyarrow", name="pyarrow not available; the position-delete memory suite builds its tables with it") is None


def _fact(pm, key):
    return pm["facts"].get(key, "none")


def test_premise_delete_file(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["delete file"], f"{N}|1|true",
                "premise: the position-delete file holds 2000000 rows, all naming the data file")


def test_premise_the_generator_reports_the_deletes(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(f"{_fact(pm, 'deletes')}|{_fact(pm, 'data_rows')}", f"{N}|{N + 5}",
                "premise: the generator reports 2000000 deletes over 2000005 data rows")


def test_premise_control_rows(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["control rows"], str(N + 5), "premise: the delete-free control returns every row of the data file")


def test_deletes_naming_the_file(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["big"], f"5|{_fact(pm, 'big_survivor_sum')}",
                "the deletes naming the data file leave exactly its 5 undeleted rows")


def test_deletes_naming_no_file(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["other rows"], str(N + 5), "deletes naming a data file outside the snapshot remove no row")


def test_premise_readings(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    ok = all(isinstance(v, int) for v in pm["peaks"])
    expect.text("1" if ok else f"0 (readings {pm['peaks']})", "1", "premise: the three memory arms each produced a reading")


def _per_row(pm, expect, name):
    """-> (naming the file, naming no file) bytes a row above the control, or None after
    declaring name unrunnable: a delete arm below the control is not a measurement"""
    ctl, big, oth = pm["peaks"]
    if not all(isinstance(v, int) for v in (ctl, big, oth)) or big < ctl or oth < ctl:
        expect.cannot_run("UNMET_PRECONDITION",
                          f"a delete arm's peak below the delete-free control is not a measurement, "
                          f"from readings {pm['peaks']}", name=name)
        return None
    return int(((big - ctl) * 1024) / N), int(((oth - ctl) * 1024) / N)


def test_position_deletes_cost_under_24_bytes_a_row(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    pr = _per_row(pm, expect, "position deletes cost under 24 bytes a row above the delete-free control (#2126)")
    if pr is None:
        return
    print(f"-- bytes per delete row above the control: naming the file={pr[0]} naming no file={pr[1]}")
    expect.text("1" if pr[0] < 24 else f"0 ({pr[0]} bytes a row, from readings {pm['peaks']})", "1",
                "position deletes cost under 24 bytes a row above the delete-free control (#2126)")


def test_deletes_naming_no_data_file_cost_under_4_bytes_a_row(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    pr = _per_row(pm, expect, "position deletes naming no data file in the snapshot cost under 4 bytes a row (#2126)")
    if pr is None:
        return
    expect.text("1" if pr[1] < 4 else f"0 ({pr[1]} bytes a row, from readings {pm['peaks']})", "1",
                "position deletes naming no data file in the snapshot cost under 4 bytes a row (#2126)")


def test_interleaved_deletes(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["corr"], _fact(pm, "corr"),
                "interleaved, unsorted and duplicated deletes over three data files apply by path and sequence number")


def test_deletion_vectors_mixed(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["dvmix"], _fact(pm, "dvmix"),
                "a deletion vector supersedes its data file's position deletes, and an older one does not")


def test_data_file_listed_twice(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["twice"], _fact(pm, "twice"), "a data file listed twice takes each listing's own sequence-number deletes")


def test_premise_fdw_prunes(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["files pruned"], "3|2", "premise: the FDW prunes three listings for id < 100 and two for id >= 200")


def test_fdw_pruning_keeps_surviving_listing(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["pruned a"], _fact(pm, "pruned_a"),
                "FDW pruning keeps the deletes of the surviving listing of a data file listed twice")


def test_fdw_pruning_keeps_read_files(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    expect.text(pm["pruned c"], _fact(pm, "pruned_c"), "FDW pruning keeps the deletes of the data files it reads")


def test_rows_naming_no_read_file_not_kept(request, expect):
    if _pa(expect):
        return
    pm = request.getfixturevalue("pm")  # after the decline (#2417)
    rows = _fact(pm, "pd_rows")
    expect.text(pm["index"],
                f"rows={rows} kept={_fact(pm, 'kept_corr')} paths=3 | rows={rows} kept={_fact(pm, 'kept_ge200')} paths=2",
                "position-delete rows naming no data file the scan reads are not kept (#2126)")
