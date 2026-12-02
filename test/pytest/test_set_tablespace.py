"""ALTER TABLE ... SET TABLESPACE moves a columnar table (#2102). The pytest twin of
`test/set_tablespace.sh`, every check by the shell's name.

The table access method's relation_copy_data callback raised "relation copy (ALTER
TABLE SET TABLESPACE) is not supported yet", for a full table and an empty one alike,
and ALTER TABLE ALL IN TABLESPACE failed on the first columnar table it reached, so
the heap tables beside it did not move either.

Every page of a columnar table is in its main fork, a projection's pages included,
and every catalog row is keyed by the storage id in the metapage or by the relation's
oid. So a byte copy of the forks, the way core copies a heap, keeps the storage id and
everything that hangs off it. These arms assert that from the outside: the rows by md5
against a heap copy, the storage id, the indexes, a projection, the files the move
leaves behind, a rollback, writes after the move, a physical standby and an immediate
stop.

The standby is what holds the WAL. After an immediate stop the copied file is still in
the kernel's page cache, so the restarted server reads it whether or not the copy was
WAL-logged. A standby has files of its own, its tablespaces mapped to directories of
its own with pg_basebackup -T, so the moved table reaches it only through the copy's
WAL. The moves run without a CHECKPOINT first, so the table's pages are still dirty in
shared buffers.

PRIVATE CLUSTERS, two of them: the immediate stop needs a primary of this module's
own, and the standby needs a primary it can back up.
"""
import os
import pathlib
import shutil
import subprocess
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

TS_SQL = ("SELECT coalesce((SELECT spcname FROM pg_tablespace WHERE oid = c.reltablespace), 'pg_default') "
          "FROM pg_class c WHERE c.oid = '{}'::regclass")
MD5_SQL = "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM {} t"
CNT_SQL = "SELECT count(*) || '|' || coalesce(sum(id), 0) FROM {}"
RFN_SQL = "SELECT relfilenode FROM pg_class WHERE oid = '{}'::regclass"
FILES_SQL = ("SELECT count(f) || '|' || coalesce(sum((pg_stat_file(d || '/' || f)).size), 0) "
             "FROM (SELECT 'pg_tblspc/' || t.oid || '/' || v || '/' || db.oid AS d "
             "      FROM pg_tablespace t, pg_database db, pg_ls_dir('pg_tblspc/' || t.oid) v "
             "      WHERE t.spcname = '{}' AND db.datname = current_database()) s "
             "LEFT JOIN LATERAL pg_ls_dir(s.d, true, false) f ON true")
FILTER = "SELECT count(*) || '|' || sum(id) FROM {} WHERE a = 5 AND id > 30000"
RANGE = "SELECT count(*) || '|' || sum(a) FROM {} WHERE id BETWEEN 1000 AND 3000"
RANGE2 = "SELECT count(*) || '|' || sum(a) FROM {} WHERE id BETWEEN 59000 AND 61000"
NO_SEQ = ("SET enable_seqscan = off", "SET pgcolumnar.enable_custom_scan = off")
PROJ_MD5 = ("SELECT md5(string_agg(x::text, '' ORDER BY x::text)) "
            "FROM pgcolumnar.read_projection('st_proj', 'st_p') x")
PROJ_N = "SELECT count(*) FROM pgcolumnar.read_projection('st_proj', 'st_p')"
RECOVERY_LINE = "database system was not properly shut down"


# columnar_visibilitymap.c keeps all-visible bits in the stock visibility-map fork;
# copying only the main fork loses them with no wrong answer (jdatcmd's review).
VM_SQL = ("SELECT count(*) FILTER (WHERE pgcolumnar.vm_is_visible('st_vm', b)) "
          "FROM generate_series(1, 9) b")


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
    """-> "yes" when the plan, with sequential and custom scans off, reads an index."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            for s in NO_SEQ:
                c.execute(s)
            plan = " ".join(r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) {sql}").fetchall())
    except psycopg.Error as exc:
        return f"no: {str(exc).splitlines()[0]}"
    return "yes" if ("Index Scan" in plan or "Index Only Scan" in plan) else f"no: {plan}"


def _by_index(cluster, sql):
    return _session(cluster, *NO_SEQ, sql)


def _own(path):
    """The server's user must own a directory it writes into."""
    if os.geteuid() == 0:
        for p in [path, *path.rglob("*")]:
            shutil.chown(p, user="postgres")


def _recoveries(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count(RECOVERY_LINE)
    except OSError:
        return 0


def _caught_up(primary, standby, tries=360):
    """Has the standby replayed at least the primary's current LSN? Polled, three
    minutes, like the shell: a slow standby is not a broken one."""
    target = _q(primary, "SELECT pg_current_wal_lsn()")
    for _ in range(tries):
        if _q(standby, f"SELECT pg_last_wal_replay_lsn() >= '{target}'::pg_lsn") == "True":
            return True
        time.sleep(0.5)
    return False


@pytest.fixture(scope="module")
def st(pgc_cluster):
    """Every reading the arms assert, in the shell's order."""
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-settbs-"))
    work.chmod(0o777)
    (work / "primary").mkdir()
    pri = Cluster(pgc_cluster.pg_config, "settbs", work / "primary", pick_port(12))
    sb = None
    r = {}
    try:
        pri.initdb()
        pri.start()
        _run(pri, "CREATE EXTENSION pgcolumnar")
        for ts in ("stsa", "stsb", "stsc"):
            (work / ts).mkdir(mode=0o700)
            _own(work / ts)
            _run(pri, f"CREATE TABLESPACE {ts} LOCATION '{work / ts}'")

        ts_of = lambda t: _q(pri, TS_SQL.format(t))
        md5_of = lambda t: _q(pri, MD5_SQL.format(t))
        cnt = lambda t: _q(pri, CNT_SQL.format(t))

        # 1. an empty table
        _run(pri, "CREATE TABLE st_empty (id int) USING pgcolumnar")
        r["empty"] = f"{_state(pri, 'ALTER TABLE st_empty SET TABLESPACE stsa')}|{ts_of('st_empty')}|{cnt('st_empty')}"
        _run(pri, "INSERT INTO st_empty SELECT generate_series(1, 1000)")
        r["empty rows"] = cnt("st_empty")
        r["empty back"] = (f"{_state(pri, 'ALTER TABLE st_empty SET TABLESPACE pg_default')}|"
                           f"{ts_of('st_empty')}|{cnt('st_empty')}")

        # 2. several row groups, deletes, compared with a heap copy
        _run(pri, "CREATE TABLE st_main (id int, a int, t text) USING pgcolumnar",
             "SELECT pgcolumnar.set_options('st_main', stripe_row_limit => 10000)",
             "INSERT INTO st_main SELECT g, g % 97, 'v' || g FROM generate_series(1, 60000) g",
             "DELETE FROM st_main WHERE id % 7 = 0",
             "CREATE INDEX st_main_id ON st_main (id)",
             "CREATE TABLE st_heap (id int, a int, t text) USING heap",
             "INSERT INTO st_heap SELECT * FROM st_main",
             "CREATE INDEX st_heap_id ON st_heap (id)")
        r["groups"] = (f"{_q(pri, 'SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id(' + repr('st_main') + ')')}|"
                       f"{cnt('st_main')}",
                       "6|" + _q(pri, "SELECT count(*) || '|' || sum(g) FROM generate_series(1, 60000) g WHERE g % 7 <> 0"))
        r["heap copy"] = (md5_of("st_heap"), md5_of("st_main"))

        sid_before = _q(pri, "SELECT pgcolumnar.get_storage_id('st_main')")
        rfn_before = _q(pri, RFN_SQL.format("st_main"))
        r["main"] = (f"{_state(pri, 'ALTER TABLE st_main SET TABLESPACE stsa')}|{ts_of('st_main')}|{md5_of('st_main')}",
                     f"ok|stsa|{md5_of('st_heap')}")
        sid_after = _q(pri, "SELECT pgcolumnar.get_storage_id('st_main')")
        rfn_after = _q(pri, RFN_SQL.format("st_main"))
        r["file and id"] = ("new" if rfn_after != rfn_before else f"same:{rfn_before}->{rfn_after}") + "|" + \
                           ("kept" if sid_after == sid_before else f"changed:{sid_before}->{sid_after}")
        r["filter"] = (_q(pri, FILTER.format("st_main")), _q(pri, FILTER.format("st_heap")))

        # 3. indexes
        heap_range = _q(pri, RANGE.format("st_heap"))
        r["index stays"] = (f"{ts_of('st_main_id')}|{_index_used(pri, RANGE.format('st_main'))}|"
                            f"{_by_index(pri, RANGE.format('st_main'))}", f"pg_default|yes|{heap_range}")
        r["index moves"] = (f"{_state(pri, 'ALTER INDEX st_main_id SET TABLESPACE stsb')}|{ts_of('st_main_id')}|"
                            f"{_index_used(pri, RANGE.format('st_main'))}|{_by_index(pri, RANGE.format('st_main'))}",
                            f"ok|stsb|yes|{heap_range}")

        # 4. a second move, and the files the first tablespace keeps
        before = _q(pri, FILES_SQL.format("stsa"))
        try:
            n, size = (int(x) for x in before.split("|"))
            r["files before"] = "yes" if n >= 1 and size > 0 else f"no:{before}"
        except ValueError:
            r["files before"] = f"no:{before}"
        r["second"] = (f"{_state(pri, 'ALTER TABLE st_main SET TABLESPACE stsb')}|{ts_of('st_main')}|{md5_of('st_main')}",
                       f"ok|stsb|{md5_of('st_heap')}")
        r["bytes at commit"] = _q(pri, FILES_SQL.format("stsa")).split("|")[-1]
        _run(pri, "CHECKPOINT")
        r["files after checkpoint"] = _q(pri, FILES_SQL.format("stsa"))

        # 5. a projection
        _run(pri, "CREATE TABLE st_proj (id int, a int, b text) USING pgcolumnar",
             "SELECT pgcolumnar.add_projection('st_proj', 'st_p', ARRAY['a', 'b'], ARRAY['a'])",
             "INSERT INTO st_proj SELECT g, g % 50, 'b' || g FROM generate_series(1, 20000) g")
        proj_before = _q(pri, PROJ_MD5)
        r["proj before"] = f"{_q(pri, PROJ_N)}|{'hashed' if len(proj_before) == 32 else 'empty'}"
        r["proj"] = (f"{_state(pri, 'ALTER TABLE st_proj SET TABLESPACE stsb')}|{ts_of('st_proj')}|"
                     f"{_q(pri, PROJ_N)}|{_q(pri, PROJ_MD5)}", f"ok|stsb|20000|{proj_before}")
        _run(pri, "INSERT INTO st_proj SELECT g, g % 50, 'b' || g FROM generate_series(20001, 25000) g")
        r["proj after"] = f"{_q(pri, PROJ_N)}|{cnt('st_proj')}"

        # 6. ALTER TABLE ALL IN TABLESPACE
        _run(pri, "CREATE TABLE st_all_c (id int) USING pgcolumnar TABLESPACE stsc",
             "INSERT INTO st_all_c SELECT generate_series(1, 3000)",
             "CREATE TABLE st_all_h (id int) USING heap TABLESPACE stsc",
             "INSERT INTO st_all_h SELECT generate_series(1, 2000)")
        r["all in"] = (f"{_state(pri, 'ALTER TABLE ALL IN TABLESPACE stsc SET TABLESPACE pg_default')}|"
                       f"{ts_of('st_all_c')}|{ts_of('st_all_h')}|{cnt('st_all_c')}|{cnt('st_all_h')}")

        # 6b. the visibility-map fork moves too
        _run(pri, "CREATE TABLE st_vm (id int) USING pgcolumnar",
             "INSERT INTO st_vm SELECT generate_series(1, 3000)",
             "VACUUM st_vm")
        r["vm before"] = _q(pri, VM_SQL)
        r["vm"] = (f"{_state(pri, 'ALTER TABLE st_vm SET TABLESPACE stsa')}|{ts_of('st_vm')}|"
                   f"{_q(pri, VM_SQL)}")

        # 7. rollback
        _run(pri, "CREATE TABLE st_rb (id int, v text) USING pgcolumnar",
             "INSERT INTO st_rb SELECT g, 'r' || g FROM generate_series(1, 10000) g")
        rb_md5 = md5_of("st_rb")
        rb_path = _q(pri, "SELECT pg_relation_filepath('st_rb')")
        r["inside"] = (_session(pri, "BEGIN", "ALTER TABLE st_rb SET TABLESPACE stsa", TS_SQL.format("st_rb"),
                                MD5_SQL.format("st_rb"), "ROLLBACK"), f"stsa|{rb_md5}")
        r["rolled back"] = (f"{ts_of('st_rb')}|{_q(pri, 'SELECT pg_relation_filepath(' + repr('st_rb') + ')')}|"
                            f"{md5_of('st_rb')}", f"pg_default|{rb_path}|{rb_md5}")

        _run(pri, "CREATE TABLE st_tx (id int) USING pgcolumnar")
        print("--", _session(pri, "BEGIN", "INSERT INTO st_tx SELECT generate_series(1, 5000)",
                             "ALTER TABLE st_tx SET TABLESPACE stsa",
                             "INSERT INTO st_tx SELECT generate_series(5001, 10000)", "COMMIT"))
        r["same xact"] = f"{ts_of('st_tx')}|{cnt('st_tx')}"
        # The read inside the savepoint writes out the rows buffered before it, under
        # the savepoint and into the new file. Its rollback takes them, and the buffer
        # is written again at commit, into the old file.
        print("--", _session(pri, "BEGIN", "INSERT INTO st_tx SELECT generate_series(10001, 15000)", "SAVEPOINT s",
                             "ALTER TABLE st_tx SET TABLESPACE stsb",
                             "INSERT INTO st_tx SELECT generate_series(15001, 20000)",
                             "SELECT count(*) FROM st_tx", "ROLLBACK TO s",
                             "INSERT INTO st_tx SELECT generate_series(20001, 25000)", "COMMIT"))
        r["savepoint"] = (f"{ts_of('st_tx')}|{cnt('st_tx')}",
                          "stsa|20000|" + _q(pri, "SELECT sum(g) FROM generate_series(1, 25000) g "
                                                  "WHERE g <= 15000 OR g > 20000"))
        r["truncate"] = (f"{_state(pri, 'TRUNCATE st_tx')}|{cnt('st_tx')}|"
                         f"{_state(pri, 'INSERT INTO st_tx SELECT generate_series(1, 100)')}|"
                         f"{ts_of('st_tx')}|{cnt('st_tx')}")

        # 8. writes after the move
        for t in ("st_main", "st_heap"):
            _run(pri, f"INSERT INTO {t} SELECT g, g % 97, 'n' || g FROM generate_series(60001, 70000) g",
                 f"UPDATE {t} SET a = a + 1000, t = t || '-u' WHERE id % 11 = 0",
                 f"DELETE FROM {t} WHERE id % 13 = 0",
                 f"VACUUM {t}")
        r["dml"] = (f"{ts_of('st_main')}|{md5_of('st_main')}", f"stsb|{md5_of('st_heap')}")
        r["index after dml"] = (f"{_index_used(pri, RANGE2.format('st_main'))}|{_by_index(pri, RANGE2.format('st_main'))}",
                                f"yes|{_q(pri, RANGE2.format('st_heap'))}")
        rfn_before = _q(pri, RFN_SQL.format("st_main"))
        vac = _state(pri, "SELECT pgcolumnar.vacuum('st_main')")
        rfn_after = _q(pri, RFN_SQL.format("st_main"))
        r["rewrite"] = (f"{vac}|{'rewritten' if rfn_after != rfn_before else f'not rewritten:{rfn_before}->{rfn_after}'}|"
                        f"{ts_of('st_main')}|{md5_of('st_main')}", f"ok|rewritten|stsb|{md5_of('st_heap')}")

        # 9. a physical standby, then an immediate stop
        sb_dir = work / "standby"
        maps = []
        for ts in ("stsa", "stsb", "stsc"):
            (work / f"sb_{ts}").mkdir(mode=0o700)
            maps += ["-T", f"{work / ts}={work / f'sb_{ts}'}"]
        bb = subprocess.run([str(pathlib.Path(pri.bindir) / "pg_basebackup"), "-h", "127.0.0.1",
                             "-p", str(pri.port), "-U", "postgres", "-D", str(sb_dir), "-R",
                             "-C", "-S", "st_standby", "-X", "stream", "-c", "fast", *maps],
                            capture_output=True, text=True)
        if bb.returncode != 0:
            print("-- pg_basebackup:", bb.stderr)
        sb = Cluster(pgc_cluster.pg_config, "settbs-sb", sb_dir, pick_port(13))
        with open(sb_dir / "postgresql.conf", "a") as fh:
            fh.write(f"\nport={sb.port}\nunix_socket_directories='{sb_dir}'\n")
        for ts in ("stsa", "stsb", "stsc"):
            _own(work / f"sb_{ts}")
        sb.start()
        for _ in range(120):
            if _q(sb, "SELECT 1") == "1":
                break
            time.sleep(0.5)
        stsa_oid = _q(pri, "SELECT oid FROM pg_tablespace WHERE spcname = 'stsa'")
        try:
            link = os.readlink(sb_dir / "pg_tblspc" / stsa_oid)
        except OSError as exc:
            link = f"unreadable: {exc}"
        r["standby premise"] = (f"{_q(sb, 'SELECT pg_is_in_recovery()')}|{link}", f"True|{work / 'sb_stsa'}")

        _run(pri, "CREATE TABLE st_rep (id int, v text) USING pgcolumnar",
             "SELECT pgcolumnar.set_options('st_rep', stripe_row_limit => 10000)",
             "INSERT INTO st_rep SELECT g, 'p' || g FROM generate_series(1, 40000) g",
             "DELETE FROM st_rep WHERE id % 5 = 0")
        rep_md5 = md5_of("st_rep")
        moved = _state(pri, "ALTER TABLE st_rep SET TABLESPACE stsa")
        synced = "synced" if _caught_up(pri, sb) else "not caught up"
        r["standby"] = (f"{moved}|{synced}|{_q(sb, TS_SQL.format('st_rep'))}|{_q(sb, MD5_SQL.format('st_rep'))}",
                        f"ok|synced|stsa|{rep_md5}")

        redo_before = _recoveries(pri)
        moved = _state(pri, "ALTER TABLE st_rep SET TABLESPACE stsb")
        pri.stop()      # pg_ctl stop -m immediate
        pri.start()
        redo_after = _recoveries(pri)
        r["recovered"] = "recovered" if redo_after > redo_before else f"no recovery: {redo_before} -> {redo_after}"
        r["crash"] = (f"{moved}|{ts_of('st_rep')}|{md5_of('st_rep')}", f"ok|stsb|{rep_md5}")
        yield r
    finally:
        if sb is not None:
            sb.stop()
        pri.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_an_empty_table_moves(st, expect):
    expect.text(st["empty"], "ok|stsa|0|0", "an empty table moves to another tablespace")


def test_the_empty_table_takes_rows_after_the_move(st, expect):
    expect.text(st["empty rows"], "1000|500500", "and takes rows in its new tablespace")


def test_the_empty_table_moves_back(st, expect):
    expect.text(st["empty back"], "ok|pg_default|1000|500500", "and moves back to pg_default with them")


def test_premise_six_row_groups_with_deletes(st, expect):
    expect.text(st["groups"][0], st["groups"][1], "premise: the table spans six row groups and has deleted rows")


def test_premise_the_heap_copy(st, expect):
    expect.hash(st["heap copy"][0], st["heap copy"][1], "premise: the heap copy holds the same rows")


def test_a_multi_group_table_moves_with_its_rows(st, expect):
    expect.text(st["main"][0], st["main"][1],
                "a table of several row groups with deletes moves, and reads the same rows as its heap copy")


def test_the_move_keeps_the_storage_id(st, expect):
    expect.text(st["file and id"], "new|kept", "the move gives the table a new file and keeps its storage id")


def test_a_filtered_read_after_the_move(st, expect):
    expect.text(st["filter"][0], st["filter"][1], "a filtered read after the move matches heap")


def test_the_index_stays_and_answers(st, expect):
    expect.text(st["index stays"][0], st["index stays"][1],
                "the index stays where it was and still finds rows after the move")


def test_the_index_moves_where_asked(st, expect):
    expect.text(st["index moves"][0], st["index moves"][1],
                "SET TABLESPACE on the index moves it where asked, and it still answers")


def test_the_first_move_leaves_files_in_its_tablespace(st, expect):
    expect.text(st["files before"], "yes",
                "the first move leaves the table's files in the tablespace it moved to")


def test_a_second_move_keeps_the_rows(st, expect):
    expect.text(st["second"][0], st["second"][1], "a second move, between two tablespaces, keeps the rows")


def test_the_old_files_are_empty_at_commit(st, expect):
    expect.text(st["bytes at commit"], "0", "at commit the files left in the old tablespace hold no bytes")


def test_the_old_files_are_gone_after_a_checkpoint(st, expect):
    expect.text(st["files after checkpoint"], "0|0", "after a checkpoint the old tablespace holds no files")


def test_premise_the_projection_holds_rows(st, expect):
    expect.text(st["proj before"], "20000|hashed", "premise: the projection holds the table's rows before the move")


def test_a_projection_reads_after_the_move(st, expect):
    expect.text(st["proj"][0], st["proj"][1], "a projection reads the same rows after the move")


def test_the_projection_keeps_up_after_the_move(st, expect):
    expect.text(st["proj after"], "25000|25000|312512500", "and keeps up with rows written after the move")


def test_all_in_tablespace_moves_columnar_and_heap(st, expect):
    expect.text(st["all in"], "ok|pg_default|pg_default|3000|4501500|2000|2001000",
                "ALTER TABLE ALL IN TABLESPACE moves a columnar table and the heap table beside it")


def test_premise_vacuum_sets_the_visibility_map(st, expect):
    expect.text(st["vm before"], "9",
                "premise: VACUUM leaves blocks 1 to 9 of the table all-visible before the move")


def test_the_visibility_map_moves_with_the_table(st, expect):
    expect.text(st["vm"], "ok|stsa|9",
                "the visibility-map fork moves with the table: its all-visible bits read the same after the move")


def test_the_moving_transaction_reads_the_new_file(st, expect):
    expect.text(st["inside"][0], st["inside"][1],
                "inside the moving transaction the table reads its rows from the new tablespace")


def test_a_rolled_back_move_leaves_the_table(st, expect):
    expect.text(st["rolled back"][0], st["rolled back"][1],
                "a move rolled back leaves the table where it was, readable")


def test_rows_around_a_move_in_one_transaction(st, expect):
    expect.text(st["same xact"], "stsa|10000|50005000",
                "rows written before and after a move in one transaction are all kept")


def test_a_move_rolled_back_to_a_savepoint(st, expect):
    expect.text(st["savepoint"][0], st["savepoint"][1],
                "a move rolled back to a savepoint keeps the rows written around it")


def test_truncate_after_the_move(st, expect):
    expect.text(st["truncate"], "ok|0|0|ok|stsa|100|5050",
                "TRUNCATE after the move leaves an empty table in its tablespace that takes rows")


def test_writes_after_the_move_match_heap(st, expect):
    expect.text(st["dml"][0], st["dml"][1], "INSERT, UPDATE, DELETE and VACUUM after the move read the same as heap")


def test_the_index_answers_after_writes(st, expect):
    expect.text(st["index after dml"][0], st["index after dml"][1],
                "the index answers for the rows written after the move")


def test_a_rewrite_keeps_the_tablespace(st, expect):
    expect.text(st["rewrite"][0], st["rewrite"][1], "a rewrite after the move keeps the table in its new tablespace")


def test_premise_the_standby(st, expect):
    expect.text(st["standby premise"][0], st["standby premise"][1],
                "premise: the standby is in recovery, with its own copy of the tablespace")


def test_a_standby_replays_the_move(st, expect):
    expect.text(st["standby"][0], st["standby"][1],
                "a standby replays the move and reads the same rows as the primary")


def test_premise_the_restart_recovered(st, expect):
    expect.text(st["recovered"], "recovered", "premise: the restart ran crash recovery")


def test_the_move_survives_an_immediate_stop(st, expect):
    expect.text(st["crash"][0], st["crash"][1],
                "after an immediate stop and restart the moved table reads the same rows")
