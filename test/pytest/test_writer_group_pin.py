"""A writer holds its row's group pin to commit, so an online rewrite cannot retire the group
between the writer's mark and its flush (#2543). The pytest twin of `test/writer_group_pin.sh`,
every check by the shell's name.

A columnar UPDATE or DELETE marks the old row in a buffer, and the group's delete lock (class
101) comes only with the flush. The writer's pass through the group's pin (#2425, E2) gave the
pin back at once, so a rewrite that started after the mark retired the group and committed, and
the flush raised 40001 "row group was compacted concurrently". The writer now keeps the pin to
commit, and the rewrite skips the group.

Each writer waits at a gate INSIDE its statement, after its mark: its RETURNING clause takes a
shared advisory lock the gate connection holds. A thread runs it. Meanwhile the rewrite runs on
its own connection, then the gate opens. The heap control runs VACUUM in the rewrite's place.

The rewrite never waits for a pin, only tries them, so two arms hold there is no deadlock: each
rewrite returns while its writer is still at its gate, and a writer that holds a pin and a delete
lock across statements, beside a rewrite that waits for that lock, commits, and the rewrite then
rewrites every group. Past row_lock_buckets groups a writer holds the storage pin instead. The
last arm runs a rewrite between the writer's check and its pin (the 'premark' hold point): the
writer reads the group again once it holds the pin, and follows the moved row.

Independent of the shell suite: its own database, tables, gate keys and threads.
"""
import threading
import time

import psycopg
import pytest

DB = "pgc_writer_group_pin"
GATE = "(SELECT pg_advisory_lock_shared(25430)) IS NOT NULL"


def _err(exc):
    return exc.sqlstate or (str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _one(dsn, sql):
    with psycopg.connect(dsn, autocommit=True) as conn:
        row = conn.execute(sql).fetchone()
        return "" if row is None or row[0] is None else str(row[0])


def _fresh(dsn, t, am, key=True):
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {t}")
        conn.execute(f"CREATE TABLE {t} (id int {'PRIMARY KEY' if key else ''}, v int) USING {am}")
        if am == "pgcolumnar":
            conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")


def _rewrite(am, t):
    return f"VACUUM {t}" if am == "heap" else f"SELECT pgcolumnar.recluster('{t}', 'id')"


def _rowk(dsn, t, k):
    return _one(dsn, f"SELECT count(*) || ':' || coalesce(min(v)::text, '-') FROM {t} WHERE id = {k}")


def _g1(dsn, t):
    return _one(dsn, "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = "
                     f"pgcolumnar.get_storage_id('{t}') AND first_row_number <= 1000")


def _ungranted(dsn, pid):
    return _one(dsn, f"SELECT count(*) FROM pg_locks WHERE pid = {pid} AND NOT granted")


def _wait_ungranted(dsn, pid):
    for _ in range(300):
        if _ungranted(dsn, pid) == "1":
            return True
        time.sleep(0.1)
    return False


def _between(dsn, sql):
    """sql on its own connection -> its value, "ok", or its SQLSTATE."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET statement_timeout = '30s'")
            cur = conn.execute(sql)
            row = cur.fetchone() if cur.description else None
            return "ok" if row is None else str(row[0])
    except psycopg.Error as exc:
        return _err(exc)


def _paused(dsn, st, iso, sql, between, ret=GATE):
    """The writer runs `sql` RETURNING the gate, so it stops after its mark; `between` runs on
    its own connection; then the gate opens. -> (writer, between). Records in st whether the
    writer waited at its gate and whether it was still there when `between` returned."""
    gate = psycopg.connect(dsn, autocommit=True)
    writer = psycopg.connect(dsn, autocommit=True)
    out = {}

    def run():
        try:
            writer.execute("SET statement_timeout = '60s'")
            writer.execute(f"BEGIN ISOLATION LEVEL {iso}")
            writer.execute(f"{sql} RETURNING {ret}")
            writer.execute("COMMIT")
            out["got"] = "ok"
        except psycopg.Error as exc:
            writer.rollback()
            out["got"] = _err(exc)

    try:
        gate.execute("SELECT pg_advisory_lock(25430)")
        pid = writer.info.backend_pid
        th = threading.Thread(target=run)
        th.start()
        st["waits"].append(_wait_ungranted(dsn, pid))
        b = _between(dsn, between)
        st["paused"].append(_ungranted(dsn, pid) == "1")
        gate.close()
        th.join(90)
        return out.get("got", "writer did not finish"), b
    finally:
        gate.close()
        writer.close()


def _across(dsn, am):
    """The writer updates row 7 (group 1's pin and delete lock to commit), waits at a gate
    between statements, then updates row 1500 and commits; the rewrite starts while it waits.
    -> (writer, rewrite, waited)."""
    t = f"pa_{am}"
    _fresh(dsn, t, am)
    gate = psycopg.connect(dsn, autocommit=True)
    writer = psycopg.connect(dsn, autocommit=True)
    rewriter = psycopg.connect(dsn, autocommit=True)
    out = {}

    def run_writer():
        try:
            writer.execute("SET statement_timeout = '60s'")
            writer.execute("BEGIN")
            writer.execute(f"UPDATE {t} SET v = v + 1 WHERE id = 7")
            writer.execute("SELECT pg_advisory_lock_shared(25440)")
            writer.execute(f"UPDATE {t} SET v = v + 1 WHERE id = 1500")
            writer.execute("COMMIT")
            out["w"] = "ok"
        except psycopg.Error as exc:
            writer.rollback()
            out["w"] = _err(exc)

    def run_rewrite():
        try:
            rewriter.execute("SET statement_timeout = '60s'")
            cur = rewriter.execute(_rewrite(am, t))
            row = cur.fetchone() if cur.description else None
            out["r"] = "ok" if row is None else str(row[0])
        except psycopg.Error as exc:
            out["r"] = _err(exc)

    try:
        gate.execute("SELECT pg_advisory_lock(25440)")
        tw = threading.Thread(target=run_writer)
        tw.start()
        _wait_ungranted(dsn, writer.info.backend_pid)
        tr = threading.Thread(target=run_rewrite)
        tr.start()
        if am == "pgcolumnar":
            waited = _wait_ungranted(dsn, rewriter.info.backend_pid)
        else:
            tr.join(60)
            waited = True
        gate.close()
        tw.join(90)
        tr.join(90)
        return out.get("w", "writer did not finish"), out.get("r", "rewrite did not finish"), waited
    finally:
        gate.close()
        writer.close()
        rewriter.close()


def _premark(dsn, am):
    """pgcolumnar.row_lock_count_hold = 'premark' pauses the writer after its check found the
    row live and before it pins the row's group; the rewrite runs in that pause.
    -> (writer, rewrite, paused)."""
    t = f"pk_{am}"
    _fresh(dsn, t, am, key=False)
    writer = psycopg.connect(dsn, autocommit=True)
    out = {}

    def run():
        try:
            writer.execute("SET statement_timeout = '60s'")
            if am == "pgcolumnar":
                writer.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
                writer.execute("SET pgcolumnar.row_lock_count_hold = 'premark'")
            writer.execute(f"UPDATE {t} SET v = v + 1 WHERE id = 7")
            out["w"] = "ok"
        except psycopg.Error as exc:
            out["w"] = _err(exc)

    try:
        pid = writer.info.backend_pid
        held = (f"SELECT count(*) FROM pg_stat_activity WHERE pid = {pid} "
                "AND wait_event_type = 'Extension'")
        th = threading.Thread(target=run)
        th.start()
        paused = True
        if am == "pgcolumnar":
            paused = False
            for _ in range(600):
                if _one(dsn, held) == "1":
                    paused = True
                    break
                time.sleep(0.05)
        rw = _between(dsn, _rewrite(am, t))
        if am == "pgcolumnar" and _one(dsn, held) != "1":
            paused = False
        th.join(90)
        return out.get("w", "writer did not finish"), rw, paused
    finally:
        writer.close()


@pytest.fixture(scope="module")
def wgp(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    r = {}
    st = {"waits": [], "paused": []}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        _fresh(dsn, "pw0", "pgcolumnar")
        r["three"] = _one(dsn, _rewrite("pgcolumnar", "pw0"))

        for am in ("heap", "pgcolumnar"):
            t = f"pu_{am}"
            _fresh(dsn, t, am)
            got, b = _paused(dsn, st, "READ COMMITTED", f"UPDATE {t} SET v = v + 1 WHERE id = 7", _rewrite(am, t))
            r[("upd", am)] = f"{got}|{_rowk(dsn, t, 7)}"
            if am == "pgcolumnar":
                r["skips"] = b
                before = _g1(dsn, t)
                again = _one(dsn, _rewrite(am, t))
                r["after"] = (f"{before}|{1 if again.isdigit() and int(again) > 0 else 0}|"
                              f"{_g1(dsn, t)}|{_rowk(dsn, t, 7)}")

        _fresh(dsn, "pn", "pgcolumnar", key=False)
        got, _ = _paused(dsn, st, "READ COMMITTED", "UPDATE pn SET v = v + 1 WHERE id = 7",
                         _rewrite("pgcolumnar", "pn"))
        r["nopk"] = f"{got}|{_rowk(dsn, 'pn', 7)}"

        for am in ("heap", "pgcolumnar"):
            t = f"pd_{am}"
            _fresh(dsn, t, am)
            got, _ = _paused(dsn, st, "READ COMMITTED", f"DELETE FROM {t} WHERE id = 7", _rewrite(am, t))
            r[("del", am)] = f"{got}|{_rowk(dsn, t, 7)}"

        for am in ("heap", "pgcolumnar"):
            t = f"pr_{am}"
            _fresh(dsn, t, am)
            got, _ = _paused(dsn, st, "REPEATABLE READ", f"UPDATE {t} SET v = v + 1 WHERE id = 7", _rewrite(am, t))
            r[("rr", am)] = f"{got}|{_rowk(dsn, t, 7)}"

        # 1200 one-row groups; the UPDATE marks 1..1100 and stops at row 1100's RETURNING
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS pb")
            conn.execute("CREATE TABLE pb (id int PRIMARY KEY, v int) USING pgcolumnar")
            conn.execute("DO $$ BEGIN FOR i IN 1..1200 LOOP INSERT INTO pb VALUES (i, 0); END LOOP; END $$")
        r["bound premise"] = _one(dsn, "SELECT count(*) || '|' || current_setting('pgcolumnar.row_lock_buckets') "
                                       "FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pb')")
        got, b = _paused(dsn, st, "READ COMMITTED", "UPDATE pb SET v = v + 1 WHERE id <= 1100",
                         _rewrite("pgcolumnar", "pb"),
                         "CASE WHEN id = 1100 THEN pg_advisory_lock_shared(25430) IS NOT NULL END")
        r["bound"] = f"{got}|{_one(dsn, 'SELECT count(*) || chr(58) || sum(v) FROM pb')}"
        r["bound rewrite"] = b

        r["waits"] = f"{sum(st['waits'])}/{len(st['waits'])}"
        r["paused"] = f"{sum(st['paused'])}/{len(st['paused'])}"

        for am in ("heap", "pgcolumnar"):
            w, rw, waited = _across(dsn, am)
            r[("across", am)] = (w, rw, waited, f"{_rowk(dsn, f'pa_{am}', 7)}|{_rowk(dsn, f'pa_{am}', 1500)}")
        for am in ("heap", "pgcolumnar"):
            w, rw, paused = _premark(dsn, am)
            r[("premark", am)] = (w, rw, paused, _rowk(dsn, f"pk_{am}", 7))
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_fixture_has_three_row_groups(wgp, expect):
    expect.text(wgp["three"], "3", "premise: a recluster of the untouched fixture rewrites its three row groups")


def test_heap_control_rc_update(wgp, expect):
    expect.text(wgp[("upd", "heap")], "ok|1:1",
                "heap control: READ COMMITTED, an UPDATE paused after it changed its row, VACUUM beside it: the UPDATE commits")


def test_rc_update_paused_after_its_mark_commits(wgp, expect):
    expect.text(wgp[("upd", "pgcolumnar")], "ok|1:1",
                "READ COMMITTED: an UPDATE paused after its mark, a recluster beside it: the UPDATE commits")


def test_recluster_skips_the_writers_group(wgp, expect):
    expect.text(wgp["skips"], "2",
                "the recluster beside the paused UPDATE rewrites the two other row groups and skips the writer's")


def test_skipped_group_is_rewritten_after_commit(wgp, expect):
    expect.text(wgp["after"], "1|1|0|1:1",
                "once the UPDATE committed, a recluster rewrites the row group it skipped")


def test_rc_update_without_an_index_commits(wgp, expect):
    expect.text(wgp["nopk"], "ok|1:1",
                "READ COMMITTED: an UPDATE of a table without an index, paused after its mark, a recluster beside it: the UPDATE commits")


def test_heap_control_rc_delete(wgp, expect):
    expect.text(wgp[("del", "heap")], "ok|0:-",
                "heap control: READ COMMITTED, a DELETE paused after it removed its row, VACUUM beside it: the DELETE commits")


def test_rc_delete_paused_after_its_mark_commits(wgp, expect):
    expect.text(wgp[("del", "pgcolumnar")], "ok|0:-",
                "READ COMMITTED: a DELETE paused after its mark, a recluster beside it: the DELETE commits")


def test_heap_control_rr_update(wgp, expect):
    expect.text(wgp[("rr", "heap")], "ok|1:1",
                "heap control: REPEATABLE READ, an UPDATE paused after it changed its row, VACUUM beside it: the UPDATE commits")


def test_rr_update_paused_after_its_mark_commits(wgp, expect):
    expect.text(wgp[("rr", "pgcolumnar")], "ok|1:1",
                "REPEATABLE READ: an UPDATE paused after its mark, a recluster beside it: the UPDATE commits")


def test_bound_table_has_more_groups_than_buckets(wgp, expect):
    expect.text(wgp["bound premise"], "1200|1024",
                "premise: the bound's table has 1200 row groups, more than row_lock_buckets")


def test_update_past_the_bound_commits(wgp, expect):
    expect.text(wgp["bound"], "ok|1200:1100",
                "an UPDATE over more row groups than row_lock_buckets, paused after its marks, commits")


def test_storage_pin_past_the_bound(wgp, expect):
    expect.text(wgp["bound rewrite"], "0",
                "past row_lock_buckets the writer holds the storage pin: the recluster beside it rewrites no row group")


def test_every_writer_waited_at_its_gate(wgp, expect):
    expect.text(wgp["waits"], "8/8",
                "premise: each writer above waited at its gate, after its mark, while the other session ran")


def test_every_rewrite_returned_while_its_writer_was_paused(wgp, expect):
    expect.text(wgp["paused"], "8/8",
                "each rewrite beside a paused writer returned while the writer was still at its gate")


def test_heap_control_writer_across_statements(wgp, expect):
    w, _, _, rows = wgp[("across", "heap")]
    expect.text(f"{w}|{rows}", "ok|1:1|1:1",
                "heap control: a writer across two statements, VACUUM beside it: the writer commits")


def test_recluster_waited_for_the_writers_delete_lock(wgp, expect):
    _, _, waited, _ = wgp[("across", "pgcolumnar")]
    expect.text("1" if waited else "0", "1",
                "premise: the recluster waited for the writer's delete lock while the writer was at its gate")


def test_writer_holding_a_pin_across_statements_commits(wgp, expect):
    w, _, _, rows = wgp[("across", "pgcolumnar")]
    expect.text(f"{w}|{rows}", "ok|1:1|1:1",
                "a writer that holds its row group's pin across two statements, beside a recluster that waits for it, commits")


def test_waiting_recluster_rewrites_every_group(wgp, expect):
    _, rw, _, _ = wgp[("across", "pgcolumnar")]
    expect.text(rw, "3", "the recluster that waited for that writer then rewrites every row group, with no deadlock")


def test_heap_control_update_beside_vacuum(wgp, expect):
    w, _, _, row = wgp[("premark", "heap")]
    expect.text(f"{w}|{row}", "ok|1:1", "heap control: a READ COMMITTED UPDATE with VACUUM beside it commits")


def test_writer_paused_before_its_pin(wgp, expect):
    _, _, paused, _ = wgp[("premark", "pgcolumnar")]
    expect.text("1" if paused else "0", "1",
                "premise: the writer was still paused before its pin when the recluster beside it returned")


def test_recluster_before_the_pin_rewrites_the_writers_group(wgp, expect):
    _, rw, _, _ = wgp[("premark", "pgcolumnar")]
    expect.text(rw, "3", "a recluster between the writer's check and its pin rewrites the writer's row group too")


def test_update_after_a_retire_before_its_pin_follows(wgp, expect):
    w, _, _, row = wgp[("premark", "pgcolumnar")]
    expect.text(f"{w}|{row}", "ok|1:1",
                "READ COMMITTED: an UPDATE whose row group a recluster retired after its check and before its pin updates the moved row")


def test_writer_group_pin_no_crash(wgp, expect):
    expect.num(wgp["crashes"], 0, "no backend was terminated by a signal")
