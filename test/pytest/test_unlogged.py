"""Unlogged columnar tables (#2105). The pytest twin of `test/unlogged.sh`, every
check by the shell's name.

pgcolumnar_relation_set_new_filelocator refused RELPERSISTENCE_UNLOGGED with 0A000
"unlogged columnar tables are not supported", so CREATE UNLOGGED TABLE ... USING
pgcolumnar, ALTER TABLE ... SET UNLOGGED and SET ACCESS METHOD pgcolumnar on an
unlogged heap table all failed.

What an unlogged columnar table has to do, and what these arms measure: its file
writes no WAL (pg_waldump --relation over a load, against the same load into a logged
columnar table; the catalog rows are logged heap rows and are not counted); it has an
init fork, WAL-logged at CREATE; after an immediate stop core replaces the main fork
with the init fork while the logged catalog rows survive, so the reset table must read
empty, take new rows, keep its index and projection consistent and drop the old rows,
twice over; a clean shutdown keeps the rows; SET LOGGED and SET UNLOGGED keep them, and
after SET LOGGED a crash keeps them; a logged columnar table beside it keeps its rows.

PRIVATE CLUSTER: the arms stop the server, immediately and cleanly, so they need a
primary of this module's own.
"""
import os
import pathlib
import shutil
import subprocess
import tempfile
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

MD5_SQL = "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM {} t"
CNT_SQL = "SELECT count(*) || '|' || coalesce(sum(id), 0) FROM {}"
PERS_SQL = "SELECT relpersistence FROM pg_class WHERE oid = '{}'::regclass"
AM_SQL = "SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = '{}'::regclass"
INIT_SQL = ("SELECT coalesce((pg_stat_file(pg_relation_filepath('{}') || '_init', true)).size::text, "
            "'none')")
SID_SQL = "SELECT pgcolumnar.get_storage_id('{}')"
GROUPS_SQL = "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = {}"
RELSPEC_SQL = ("SELECT (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default') || '/' || "
               "(SELECT oid FROM pg_database WHERE datname = current_database()) || '/' || "
               "pg_relation_filenode('{}')")
PROJ_SQL = ("SELECT count(*) || '|' || md5(coalesce(string_agg(x::text, '' ORDER BY x::text), '')) "
            "FROM pgcolumnar.read_projection('{}', '{}') x")
# the same rows from a heap table, in read_projection's form: values joined by |
HEAP_PROJ_SQL = ("SELECT count(*) || '|' || md5(coalesce(string_agg(x, '' ORDER BY x), '')) "
                 "FROM (SELECT concat_ws('|', {}) AS x FROM {}) s")
NO_IDX = ("SET enable_seqscan = off", "SET enable_bitmapscan = off",
          "SET pgcolumnar.enable_custom_scan = off")
LOAD = "SELECT g, g % 97, 'v' || g FROM generate_series(1, 60000) g"
RANGE = "SELECT count(*) || '|' || coalesce(sum(a), 0) FROM {} WHERE id BETWEEN 1000 AND 3000"
RECOVERY_LINE = "database system was not properly shut down"


def _q(cluster, sql):
    """-> the first column of the first row as text, or a distinct failure sentinel."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            row = c.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return query_error(f"no value from {sql}") if row is None or row[0] is None else str(row[0])


def _state(cluster, sql):
    """-> "ok", or the SQLSTATE the statement failed with."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            c.execute(sql)
        return "ok"
    except psycopg.Error as exc:
        return exc.sqlstate or "?"


def _session(cluster, *sqls):
    """Run the statements in one session; -> the values the ones that return rows
    gave, joined with |, or the first error."""
    out = []
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            for sql in sqls:
                cur = c.execute(sql)
                if cur.description is not None:
                    out.append(str(cur.fetchone()[0]))
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return "|".join(out)


def _run(cluster, *sqls):
    """Each statement on its own, as the shell's psql_run calls are; a failure is
    printed and the scenario goes on, so the reading after it is what fails."""
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        for sql in sqls:
            try:
                c.execute(sql)
            except psycopg.Error as exc:
                print(f"-- {sql[:60]}: {str(exc).splitlines()[0]}")


def _index_used(cluster, sql):
    """-> "yes" when the plan, with sequential, bitmap and custom scans off, reads an index."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            for s in NO_IDX:
                c.execute(s)
            plan = " ".join(r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) {sql}").fetchall())
    except psycopg.Error as exc:
        return f"no: {str(exc).splitlines()[0]}"
    return "yes" if ("Index Scan" in plan or "Index Only Scan" in plan) else f"no: {plan}"


def _by_index(cluster, sql):
    return _session(cluster, *NO_IDX, sql)


def _wal_records(cluster, start, end, relspec, fork):
    """WAL records between two LSNs that touch one fork of one relation, by pg_waldump."""
    out = subprocess.run([str(pathlib.Path(cluster.bindir) / "pg_waldump"),
                          "-p", str(cluster.datadir / "pg_wal"), "-s", start, "-e", end,
                          f"--relation={relspec}", f"--fork={fork}"],
                         capture_output=True, text=True)
    return sum(1 for line in out.stdout.splitlines() if "rel " in line)


def _recoveries(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count(RECOVERY_LINE)
    except OSError:
        return 0


def _restart(cluster, mode):
    """pg_ctl stop -m MODE, then start, then wait until it answers."""
    from pgc_cluster import _asroot

    _asroot(["pg_ctl", "-D", str(cluster.datadir), "-m", mode, "-w", "stop"],
            cluster.bindir, cluster.datadir, check=False)
    cluster._started = False
    cluster.start()
    for _ in range(60):
        if _q(cluster, "SELECT 1") == "1":
            break
        time.sleep(0.5)


def _at_least(value, floor, word):
    try:
        return word if int(value) >= floor else f"only {value}"
    except ValueError:
        return f"not a number: {value}"


@pytest.fixture(scope="module")
def ul(pgc_cluster):
    """Every reading the arms assert, in the shell's order."""
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-unlogged-"))
    work.chmod(0o777)
    (work / "primary").mkdir()
    pri = Cluster(pgc_cluster.pg_config, "unlogged", work / "primary", pick_port(12))
    r = {}
    try:
        pri.initdb()
        pri.start()
        _run(pri, "CREATE EXTENSION pgcolumnar")

        md5_of = lambda t: _q(pri, MD5_SQL.format(t))
        cnt = lambda t: _q(pri, CNT_SQL.format(t))
        pers = lambda t: _q(pri, PERS_SQL.format(t))
        init_bytes = lambda t: _q(pri, INIT_SQL.format(t))
        sid = lambda t: _q(pri, SID_SQL.format(t))
        groups = lambda s: _q(pri, GROUPS_SQL.format(s))
        proj = lambda t, p: _q(pri, PROJ_SQL.format(t, p))
        heap_proj = lambda t, cols: _q(pri, HEAP_PROJ_SQL.format(cols, t))
        lsn = lambda: _q(pri, "SELECT pg_current_wal_insert_lsn()")
        flushed = lambda: _q(pri, "SELECT pg_current_wal_flush_lsn()")

        # 1. CREATE UNLOGGED TABLE, DML, an index and a projection, against heap
        c0 = lsn()
        created = _state(pri, "CREATE UNLOGGED TABLE ul (id int, a int, t text) USING pgcolumnar")
        c1 = flushed()
        r["created"] = f"{created}|{pers('ul')}|{_q(pri, AM_SQL.format('ul'))}"
        r["init fork"] = init_bytes("ul")
        ul_rel = _q(pri, RELSPEC_SQL.format("ul"))
        n = _wal_records(pri, c0, c1, ul_rel, "init")
        r["init wal"] = "logged" if n >= 1 else f"not logged: {n}"

        _run(pri, "SELECT pgcolumnar.set_options('ul', stripe_row_limit => 10000)",
             "CREATE INDEX ul_id ON ul (id)",
             "SELECT pgcolumnar.add_projection('ul', 'ul_p', ARRAY['a', 'id'], ARRAY['a'])",
             "CREATE TABLE lc (id int, a int, t text) USING pgcolumnar",
             "SELECT pgcolumnar.set_options('lc', stripe_row_limit => 10000)",
             "CREATE TABLE uh (id int, a int, t text) USING heap",
             "CREATE INDEX uh_id ON uh (id)")
        l0 = lsn()
        _run(pri, f"INSERT INTO lc {LOAD}")
        l1 = flushed()
        logged_recs = _wal_records(pri, l0, l1, _q(pri, RELSPEC_SQL.format("lc")), "main")
        u0 = lsn()
        _run(pri, f"INSERT INTO ul {LOAD}")
        u1 = flushed()
        r["wal logged"] = "wal" if logged_recs >= 6 else f"no wal: {logged_recs}"
        r["wal unlogged"] = f"{cnt('ul')}|{_wal_records(pri, u0, u1, ul_rel, 'main')}"

        _run(pri, f"INSERT INTO uh {LOAD}",
             "UPDATE ul SET t = 'u' || id WHERE id % 11 = 0", "UPDATE uh SET t = 'u' || id WHERE id % 11 = 0",
             "DELETE FROM ul WHERE id % 7 = 0", "DELETE FROM uh WHERE id % 7 = 0")
        r["groups"] = _at_least(groups(sid("ul")), 6, "several")
        r["dml"] = (f"{cnt('ul')}|{md5_of('ul')}", f"{cnt('uh')}|{md5_of('uh')}")
        r["index"] = (f"{_index_used(pri, RANGE.format('ul'))}|{_by_index(pri, RANGE.format('ul'))}",
                      f"yes|{_q(pri, RANGE.format('uh'))}")
        r["proj"] = (proj("ul", "ul_p"), heap_proj("uh", "a, id"))

        # 2. conversions
        _run(pri, "CREATE UNLOGGED TABLE uconv (id int, a int, t text) USING pgcolumnar",
             f"INSERT INTO uconv {LOAD}",
             "CREATE UNLOGGED TABLE uheap (id int, a int, t text)",
             f"INSERT INTO uheap {LOAD}",
             "CREATE TABLE lconv (id int, a int, t text) USING pgcolumnar",
             f"INSERT INTO lconv {LOAD}")
        load_md5 = md5_of("uheap")
        st = _state(pri, "ALTER TABLE uconv SET LOGGED")
        r["set logged"] = (f"{st}|{pers('uconv')}|{init_bytes('uconv')}|{md5_of('uconv')}", f"ok|p|none|{load_md5}")
        st = _state(pri, "ALTER TABLE uconv SET UNLOGGED")
        r["set unlogged"] = (f"{st}|{pers('uconv')}|{init_bytes('uconv')}|{md5_of('uconv')}", f"ok|u|16384|{load_md5}")
        st = _state(pri, "ALTER TABLE uheap SET ACCESS METHOD pgcolumnar")
        r["set am"] = (f"{st}|{pers('uheap')}|{_q(pri, AM_SQL.format('uheap'))}|{md5_of('uheap')}",
                       f"ok|u|pgcolumnar|{load_md5}")
        s1 = _state(pri, "ALTER TABLE lconv SET UNLOGGED")
        p1 = pers("lconv")
        s2 = _state(pri, "ALTER TABLE lconv SET LOGGED")
        r["round trip"] = (f"{s1}|{p1}|{s2}|{pers('lconv')}|{md5_of('lconv')}", f"ok|u|ok|p|{load_md5}")

        # 3. a clean shutdown and restart
        ul_md5 = md5_of("ul")
        _restart(pri, "fast")
        r["clean"] = (f"{md5_of('ul')}|{_by_index(pri, RANGE.format('ul'))}|{proj('ul', 'ul_p')}",
                      f"{ul_md5}|{_q(pri, RANGE.format('uh'))}|{heap_proj('uh', 'a, id')}")

        # 4. an immediate stop
        _run(pri, "CREATE TABLE upart (id int, a int, t text) PARTITION BY RANGE (id)",
             "CREATE UNLOGGED TABLE upart_1 PARTITION OF upart FOR VALUES FROM (1) TO (30001) USING pgcolumnar",
             "CREATE UNLOGGED TABLE upart_2 PARTITION OF upart FOR VALUES FROM (30001) TO (60001) USING pgcolumnar",
             f"INSERT INTO upart {LOAD}",
             "CREATE UNLOGGED TABLE uhc (id int)",
             "INSERT INTO uhc SELECT generate_series(1, 100)",
             "CREATE UNLOGGED TABLE upc (id int, t text) USING pgcolumnar")
        # made logged after the clean restart's checkpoint, so only its WAL can carry
        # it through the crash
        _run(pri, "CREATE UNLOGGED TABLE ulog (id int, a int, t text) USING pgcolumnar",
             f"INSERT INTO ulog {LOAD}")
        ulog_set = _state(pri, "ALTER TABLE ulog SET LOGGED")
        pc_dir = work / "pcload"
        pc_dir.mkdir(mode=0o777)
        pc_dir.chmod(0o777)
        if os.geteuid() == 0:
            shutil.chown(pc_dir, user="postgres")
        pc_file = pc_dir / "load.txt"
        _run(pri, f"COPY (SELECT g, 'f' || g FROM generate_series(1, 20000) g) TO '{pc_file}'")
        pc_sql = f"SELECT pgcolumnar.parallel_copy('upc', '{pc_file}', 2, true)"
        pc1 = _q(pri, pc_sql)
        pc2 = _q(pri, pc_sql)
        r["dedup premise"] = f"{pc1}|{pc2}|{cnt('upc')}"
        r["part premise"] = (cnt("upart"), cnt("uheap"))
        lc_md5 = md5_of("lc")
        sid_before = sid("ul")
        r["rows premise"] = _at_least(groups(sid_before), 6, "rows")

        redo_before = _recoveries(pri)
        _restart(pri, "immediate")
        redo_after = _recoveries(pri)
        r["recovered"] = (("recovered" if redo_after > redo_before else f"no recovery: {redo_before} -> {redo_after}")
                          + f"|{cnt('uhc')}")
        r["empty"] = f"{_state(pri, 'SELECT count(*) FROM ul')}|{cnt('ul')}|{groups(sid('ul'))}"
        r["index empty"] = f"{_index_used(pri, RANGE.format('ul'))}|{_by_index(pri, RANGE.format('ul'))}"
        r["proj empty"] = proj("ul", "ul_p")
        r["logged kept"] = (md5_of("lc"), lc_md5)
        r["set logged kept"] = (f"{ulog_set}|{pers('ulog')}|{md5_of('ulog')}", f"ok|p|{load_md5}")
        r["parts empty"] = (f"{cnt('upart')}|"
                            f"{_q(pri, 'SELECT count(*) FROM pg_inherits WHERE inhparent = ' + repr('upart') + '::regclass')}")
        r["dedup again"] = f"{_q(pri, pc_sql)}|{cnt('upc')}"

        r["rollback"] = _session(pri, "BEGIN",
                                 "INSERT INTO ul SELECT g, g % 97, 'r' || g FROM generate_series(1, 500) g",
                                 "ROLLBACK", "SELECT count(*) FROM ul")
        _run(pri, "TRUNCATE uh",
             "INSERT INTO ul SELECT g, g % 13, 'n' || g FROM generate_series(1, 25000) g",
             "INSERT INTO uh SELECT g, g % 13, 'n' || g FROM generate_series(1, 25000) g",
             "DELETE FROM ul WHERE id % 9 = 0", "DELETE FROM uh WHERE id % 9 = 0",
             "INSERT INTO upart SELECT g, g % 13, 'n' || g FROM generate_series(29001, 31000) g")
        r["new rows"] = (f"{cnt('ul')}|{md5_of('ul')}", f"{cnt('uh')}|{md5_of('uh')}")
        r["new index"] = (_by_index(pri, RANGE.format("ul")), _q(pri, RANGE.format("uh")))
        r["new proj"] = (proj("ul", "ul_p"), heap_proj("uh", "a, id"))
        r["old rows"] = (f"{groups(sid_before)}|"
                         f"{_q(pri, f'SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = {sid_before}')}")
        r["parts new"] = cnt("upart")

        # 5. a second immediate stop
        sid_mid = sid("ul")
        # a table whose first write after this crash comes from several sessions at once
        _run(pri, "CREATE UNLOGGED TABLE uc (id int, s text) USING pgcolumnar",
             "INSERT INTO uc SELECT g, 'b' || g FROM generate_series(1, 2000) g")
        # a table whose first write after this crash comes from a session that
        # asked for its storage id first (#2518), and its heap control
        _run(pri, "CREATE UNLOGGED TABLE usid (id int) USING pgcolumnar",
             "INSERT INTO usid SELECT generate_series(1, 40)",
             "CREATE UNLOGGED TABLE usid_h (id int)",
             "INSERT INTO usid_h SELECT generate_series(1, 40)")
        _restart(pri, "immediate")
        r["second"] = f"{_state(pri, 'SELECT count(*) FROM ul')}|{cnt('ul')}|{groups(sid('ul'))}"
        _run(pri, "INSERT INTO ul SELECT g, g % 5, 's' || g FROM generate_series(1, 3000) g")
        want = _q(pri, "SELECT count(*) || '|' || md5(string_agg(x, '' ORDER BY x)) "
                       "FROM (SELECT concat_ws('|', g % 5, g) AS x FROM generate_series(1, 3000) g) s")
        r["second rows"] = (f"{cnt('ul')}|{_by_index(pri, 'SELECT count(*) FROM ul WHERE id BETWEEN 100 AND 199')}|"
                            f"{proj('ul', 'ul_p')}|{groups(sid_mid)}", f"3000|4501500|100|{want}|0")
        # one session reads the reset table's storage id (0), then writes, which
        # moves the table to a fresh storage in place; its own later reads of the id
        # and its write must use the fresh one (#2518)
        r["usid heap"] = f"{_state(pri, 'INSERT INTO usid_h SELECT generate_series(1, 25)')}|{_q(pri, 'SELECT count(*) FROM usid_h')}"
        got = _session(pri, "SELECT pgcolumnar.get_storage_id('usid')",
                       "INSERT INTO usid SELECT generate_series(1, 25)",
                       "SELECT (pgcolumnar.get_storage_id('usid') <> 0)::int")
        r["usid"] = f"{got}|{_q(pri, 'SELECT count(*) FROM usid')}"

        # 6. concurrent first writers after a crash: eight sessions held behind an
        # advisory lock the test owns, then released together into the reset table
        r["uc empty"] = cnt("uc")
        gate = psycopg.connect(pri.dsn(), autocommit=True)
        gate.execute("SELECT pg_advisory_lock(2314105)")
        outcomes = {}

        def writer(w):
            try:
                with psycopg.connect(pri.dsn()) as c:
                    c.execute("SELECT pg_advisory_xact_lock_shared(2314105)")
                    c.execute(f"INSERT INTO uc SELECT g, 'w{w}' FROM generate_series({(w - 1) * 1000 + 1}, {w * 1000}) g")
                    c.commit()
                outcomes[w] = "ok"
            except psycopg.Error as exc:
                outcomes[w] = f"{exc.sqlstate} {str(exc).splitlines()[0]}"

        threads = [threading.Thread(target=writer, args=(w,)) for w in range(1, 9)]
        for t in threads:
            t.start()
        time.sleep(1)
        gate.execute("SELECT pg_advisory_unlock(2314105)")
        for t in threads:
            t.join(60)
        gate.close()
        failed = [f"w{w}: {o}" for w, o in sorted(outcomes.items()) if o != "ok"]
        r["uc writers"] = f"{8 - sum(1 for o in outcomes.values() if o == 'ok')}|{len(failed)}" + (
            "" if not failed else " " + "; ".join(failed))
        r["uc rows"] = _q(pri, "SELECT count(*) || '|' || count(DISTINCT id) || '|' || count(DISTINCT s) FROM uc")
        r["uc storage"] = _q(pri, "SELECT count(*) FROM pgcolumnar.storage WHERE relation_oid = 'uc'::regclass")
        yield r
    finally:
        pri.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_create_unlogged(ul, expect):
    expect.text(ul["created"], "ok|u|pgcolumnar",
                "CREATE UNLOGGED TABLE USING pgcolumnar makes an unlogged columnar table")


def test_init_fork(ul, expect):
    expect.text(ul["init fork"], "16384", "the unlogged table has an init fork holding an initialised metapage")


def test_init_fork_wal(ul, expect):
    expect.text(ul["init wal"], "logged", "the init fork is WAL-logged when the table is created")


def test_premise_logged_load_writes_wal(ul, expect):
    expect.text(ul["wal logged"], "wal", "premise: the same load into a logged columnar table writes WAL for its file")


def test_unlogged_load_writes_no_wal(ul, expect):
    expect.text(ul["wal unlogged"], "60000|1800030000|0", "a bulk load into an unlogged columnar table writes no WAL for its file")


def test_several_groups(ul, expect):
    expect.text(ul["groups"], "several", "the unlogged table spans several row groups")


def test_dml_matches_heap(ul, expect):
    expect.text(ul["dml"][0], ul["dml"][1],
                "INSERT, UPDATE and DELETE on an unlogged columnar table read the same rows as heap")


def test_index_matches_heap(ul, expect):
    expect.text(ul["index"][0], ul["index"][1], "an index on the unlogged table answers like heap")


def test_projection_holds_rows(ul, expect):
    expect.text(ul["proj"][0], ul["proj"][1], "a projection on the unlogged table holds its rows")


def test_set_logged(ul, expect):
    expect.text(ul["set logged"][0], ul["set logged"][1],
                "SET LOGGED keeps the rows of an unlogged columnar table and makes it permanent")


def test_set_unlogged(ul, expect):
    expect.text(ul["set unlogged"][0], ul["set unlogged"][1], "SET UNLOGGED keeps the rows and makes it unlogged again")


def test_set_access_method(ul, expect):
    expect.text(ul["set am"][0], ul["set am"][1], "SET ACCESS METHOD pgcolumnar converts an unlogged heap table")


def test_round_trip(ul, expect):
    expect.text(ul["round trip"][0], ul["round trip"][1],
                "a logged columnar table goes to SET UNLOGGED and back to SET LOGGED with its rows")


def test_clean_restart(ul, expect):
    expect.text(ul["clean"][0], ul["clean"][1],
                "a clean shutdown and restart keeps the unlogged table's rows, index and projection")


def test_dedup_loads_once(ul, expect):
    expect.text(ul["dedup premise"], "20000|0|20000|200010000",
                "a deduplicating parallel_copy into the unlogged table loads once and skips the repeat")


def test_partitions_hold_the_load(ul, expect):
    expect.text(ul["part premise"][0], ul["part premise"][1], "before the crash the unlogged partitions hold the load")


def test_catalog_rows_before_crash(ul, expect):
    expect.text(ul["rows premise"], "rows", "before the crash the unlogged table has catalog rows")


def test_premise_recovered(ul, expect):
    expect.text(ul["recovered"], "recovered|0|0",
                "premise: the restart ran crash recovery and reset an unlogged heap table")


def test_empty_after_crash(ul, expect):
    expect.text(ul["empty"], "ok|0|0|0", "after an immediate stop the unlogged columnar table is empty and readable")


def test_index_empty_after_crash(ul, expect):
    expect.text(ul["index empty"], "yes|0|0", "its index is empty after the crash")


def test_projection_empty_after_crash(ul, expect):
    expect.text(ul["proj empty"], "0|d41d8cd98f00b204e9800998ecf8427e",
                "its declared projection reads empty after the crash")


def test_logged_table_keeps_rows(ul, expect):
    expect.text(ul["logged kept"][0], ul["logged kept"][1],
                "a logged columnar table in the same cluster keeps its rows across the crash")


def test_set_logged_survives_crash(ul, expect):
    expect.text(ul["set logged kept"][0], ul["set logged kept"][1], "after SET LOGGED an immediate stop keeps the rows")


def test_partitions_empty(ul, expect):
    expect.text(ul["parts empty"], "0|0|2", "unlogged columnar partitions are empty after the crash")


def test_dedup_after_crash(ul, expect):
    expect.text(ul["dedup again"], "20000|20000|200010000",
                "a deduplicating parallel_copy after the crash loads the file again")


def test_heap_first_write_after_crash(ul, expect):
    expect.text(ul["usid heap"], "ok|25",
                "heap control: after the crash a session's first write to the reset table succeeds")


def test_storage_id_then_write_after_crash(ul, expect):
    expect.text(ul["usid"], "0|1|25",
                "after the crash a session that read the storage id writes to the fresh storage and sees it")


def test_rolled_back_first_write(ul, expect):
    expect.text(ul["rollback"], "0", "a first write after the crash that rolls back leaves the table empty")


def test_new_rows_match_heap(ul, expect):
    expect.text(ul["new rows"][0], ul["new rows"][1], "after the crash the table takes new rows and reads them like heap")


def test_new_rows_index(ul, expect):
    expect.text(ul["new index"][0], ul["new index"][1], "its index answers for the rows written after the crash")


def test_new_rows_projection(ul, expect):
    expect.text(ul["new proj"][0], ul["new proj"][1], "its projection holds exactly the rows written after the crash")


def test_old_rows_deleted(ul, expect):
    expect.text(ul["old rows"], "0|0", "the catalog rows from before the crash are deleted")


def test_partitions_take_rows(ul, expect):
    expect.text(ul["parts new"], "2000|60001000", "the partitioned parent takes new rows after the crash")


def test_second_crash(ul, expect):
    expect.text(ul["second"], "ok|0|0|0", "a second immediate stop empties the table again")


def test_second_crash_takes_rows(ul, expect):
    expect.text(ul["second rows"][0], ul["second rows"][1], "and it takes rows again, with its index and projection")


def test_premise_the_crash_emptied_uc(ul, expect):
    expect.text(ul["uc empty"], "0|0", "premise: the crash emptied uc before its first write")


def test_concurrent_first_writers_all_commit(ul, expect):
    expect.text(ul["uc writers"], "0|0", "eight sessions writing first after a crash all commit, with no error")


def test_concurrent_first_writers_keep_every_row(ul, expect):
    expect.text(ul["uc rows"], "8000|8000|8", "and every row of every session is there exactly once")


def test_concurrent_first_writers_make_one_storage_row(ul, expect):
    expect.text(ul["uc storage"], "1", "and the table has one storage row")
