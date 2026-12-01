"""A transaction that writes few rows gives back the row numbers it reserved and did not
use (#2180). The pytest twin of `test/row_number_giveback.sh`, every check by the shell's
name (#1341).

The writer reserves a whole stripe_row_limit of row numbers when a stripe's first row is
buffered. A flush that ended the reservation early left the unused tail as a gap, so
every single-row transaction used up stripe_row_limit row numbers, and the finite space
(#2073) ran out after 582 single-row transactions at the largest stripe_row_limit. The
flush now gives back the tail, rounded up to the next block, when no other reservation
has been made since. A row number ever handed out as an item pointer is never handed
out again: rows rolled back to a savepoint, rows of an aborted transaction, a buffer kept
after a flush under an EXCEPTION block (#1360), concurrent writers, and a crash with a writer's
transaction open. No writer path puts a new row in an all-visible block. The test hook
pgcolumnar.reserve_row_numbers_test is superuser-only and moves forward only.

A PRIVATE CLUSTER, because two checks crash the postmaster.
"""
import pathlib
import shutil
import tempfile
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

RN = "((ctid::text::point)[0]::bigint * 291 + (ctid::text::point)[1]::bigint - 1)"
RT = "((t::text::point)[0]::bigint * 291 + (t::text::point)[1]::bigint - 1)"
IOS = ["SET pgcolumnar.enable_custom_scan = off", "SET enable_seqscan = off",
       "SET enable_bitmapscan = off", "SET pgcolumnar.enable_index_fetch_penalty = off"]
VM_ARMS = [("an INSERT", "INSERT INTO vt SELECT g, g FROM generate_series(3001, 3100) g"),
           ("a COPY", "COPY vt FROM PROGRAM 'seq -f %g,0 4001 4100' WITH (FORMAT csv)"),
           ("an import_parquet", "SELECT pgcolumnar.import_parquet('vt', '{file}')"),
           ("a compact_rewrite", "SELECT pgcolumnar.compact_rewrite('vt', 0.1, 0)"),
           ("a recluster", "SELECT pgcolumnar.recluster('vt', 'id')")]


@pytest.fixture(scope="module")
def gb(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-giveback-"))
    work.chmod(0o777)
    datadir = work / "data"
    datadir.mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "giveback", datadir, pick_port(17))
    try:
        cluster.initdb()
        cluster.start()
        _run(cluster, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        yield cluster, work
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def _run(cluster, *sqls):
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        for sql in sqls:
            c.execute(sql)


def _one(cluster, sql, setup=()):
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True) as c:
            for s in setup:
                c.execute(s)
            return c.execute(sql).fetchone()[0]
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])


def _loop(cluster, table, lo, hi, extra=""):
    """single-row INSERTs, each its own transaction"""
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        for i in range(lo, hi + 1):
            c.execute(f"INSERT INTO {table} VALUES ({i}{extra})")


def _err(cluster, sqls):
    """-> 'ok' or 'SQLSTATE: message' of the first error"""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True) as c:
            for s in sqls:
                c.execute(s)
    except psycopg.Error as exc:
        return f"{exc.sqlstate}: {exc.diag.message_primary}"
    return "ok"


def _crash_and_restart(cluster):
    cluster.stop()          # -m immediate, as the shell's kill -9
    cluster.start()


def _settle_horizon(cluster):
    """wait until no other session holds a snapshot older than now (as #2293)"""
    x = _one(cluster, "SELECT txid_current() % 4294967296")
    q = ("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() "
         f"AND (age(backend_xmin) > age('{x}'::xid) OR age(backend_xid) > age('{x}'::xid))")
    for _ in range(600):
        if _one(cluster, q) == 0:
            return
        time.sleep(0.1)


def _held(cluster, sql, mark, seconds):
    """run sql in a transaction held open for `seconds` in a thread; return once it
    holds. The thread's .error is None after a clean COMMIT, else the error's text."""
    def work():
        try:
            with psycopg.connect(cluster.dsn(), autocommit=True) as c:
                c.execute("BEGIN")
                c.execute(sql)
                c.execute(f"SELECT pg_sleep({seconds}) AS {mark}")
                c.execute("COMMIT")
        except psycopg.Error as exc:
            t.error = str(exc).splitlines()[0]
    t = threading.Thread(target=work)
    t.error = None
    t.start()
    for _ in range(100):
        if _one(cluster, f"SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%{mark}%' "
                         "AND state = 'active' AND pid <> pg_backend_pid()") == 1:
            break
        time.sleep(0.1)
    return t


def _held_writer(cluster, writer, mark, seconds):
    """As _held, for a VM arm: in its own transaction the writer copies every row's
    item pointer, writes, and reports its new rows (ids it added, or rows whose item
    pointer it changed) and how many lie in a block marked all-visible, as
    "<new> <in-visible>", in t.vmnew."""
    def work():
        try:
            with psycopg.connect(cluster.dsn(), autocommit=True) as c:
                c.execute("BEGIN")
                c.execute("CREATE TEMP TABLE vm_before ON COMMIT DROP AS SELECT id, ctid AS t FROM vt")
                c.execute(writer)
                row = c.execute("SELECT count(*), count(*) FILTER (WHERE pgcolumnar.vm_is_visible('vt', "
                                "(n.ctid::text::point)[0]::int)) FROM vt n LEFT JOIN vm_before b USING (id) "
                                "WHERE b.t IS DISTINCT FROM n.ctid").fetchone()
                t.vmnew = f"{row[0]} {row[1]}"
                c.execute(f"SELECT pg_sleep({seconds}) AS {mark}")
                c.execute("COMMIT")
        except psycopg.Error as exc:
            t.error = str(exc).splitlines()[0]
    t = threading.Thread(target=work)
    t.error = None
    t.vmnew = None
    t.start()
    for _ in range(100):
        if _one(cluster, f"SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%{mark}%' "
                         "AND state = 'active' AND pid <> pg_backend_pid()") == 1:
            break
        time.sleep(0.1)
    return t


@pytest.fixture(scope="module")
def r(gb):
    cluster, work = gb
    out = {}
    out["formula"] = _one(cluster, f"""SELECT string_agg({RT}::text, ',' ORDER BY r)
        FROM (SELECT r, pgcolumnar.row_tid(r) AS t FROM unnest(ARRAY[1, 290, 291, 150001, 1249835482844]) r) s""")

    _run(cluster, "CREATE TABLE gb (id int, v text) USING pgcolumnar", "CREATE INDEX gb_id ON gb (id)")
    _loop(cluster, "gb", 1, 1000, ", 'x'")
    out["gb rows"] = _one(cluster, "SELECT count(*) FROM gb")
    out["gb range"] = _one(cluster, f"SELECT min({RN}) || '..' || max({RN}) || '|' || "
                                    "count(DISTINCT (ctid::text::point)[0]) FROM gb")
    out["gb index"] = _one(cluster, "SELECT count(*) FROM gb WHERE id > 0", IOS)

    _run(cluster, "CREATE TABLE eg (id int) USING pgcolumnar", "INSERT INTO eg SELECT generate_series(1, 290)")
    out["edge"] = f"{_one(cluster, f'SELECT max({RN}) FROM eg')}|" \
                  f"{_one(cluster, f'INSERT INTO eg VALUES (291) RETURNING {RN}')}"
    _run(cluster, "CREATE TABLE fb (id int, pad int) USING pgcolumnar", "CREATE INDEX fb_id ON fb (id)",
         "INSERT INTO fb SELECT g, g FROM generate_series(1, 1000) g")
    _settle_horizon(cluster)
    _run(cluster, "VACUUM fb")
    out["full block"] = _one(cluster, "SELECT string_agg(b || ':' || pgcolumnar.vm_is_visible('fb', b), ' ' ORDER BY b) "
                                      "FROM generate_series(0, 3) b")
    _run(cluster, "INSERT INTO fb VALUES (1001, 0)")
    out["next block"] = _one(cluster, "SELECT (ctid::text::point)[0]::int || ':' || "
                                      "pgcolumnar.vm_is_visible('fb', (ctid::text::point)[0]::int) FROM fb WHERE id = 1001")

    _run(cluster, "CREATE TABLE sp (id int, v text) USING pgcolumnar", "CREATE INDEX sp_id ON sp (id)")
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute("BEGIN")
        c.execute("INSERT INTO sp VALUES (1, 'kept')")
        c.execute("SAVEPOINT s")
        c.execute("CREATE TEMP TABLE gone ON COMMIT DROP AS WITH ins AS (INSERT INTO sp SELECT g, 'gone' "
                  "FROM generate_series(100, 109) g RETURNING ctid AS t) SELECT * FROM ins")
        sp = c.execute(f"SELECT string_agg({RT}::text, ',' ORDER BY t) FROM gone").fetchone()[0]
        c.execute("ROLLBACK TO s")
        c.execute("INSERT INTO sp VALUES (2, 'kept')")
        c.execute("COMMIT")
    out["sp took"] = "yes" if sp else "none"
    _loop(cluster, "sp", 1001, 1020, ", 'later'")
    out["sp reused"] = _one(cluster, f"SELECT count(*) FROM sp WHERE {RN} = ANY ('{{{sp}}}'::bigint[])") if sp else "none"
    out["sp index"] = _one(cluster, "SELECT count(*) FROM sp WHERE id BETWEEN 100 AND 109", IOS)

    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute("BEGIN")
        c.execute("CREATE TEMP TABLE ab ON COMMIT DROP AS WITH ins AS (INSERT INTO sp SELECT g, 'aborted' "
                  "FROM generate_series(200, 204) g RETURNING ctid AS t) SELECT * FROM ins")
        ab = c.execute(f"SELECT string_agg({RT}::text, ',' ORDER BY t) FROM ab").fetchone()[0]
        c.execute("ROLLBACK")
    _loop(cluster, "sp", 2001, 2020, ", 'after abort'")
    out["ab reused"] = _one(cluster, f"SELECT count(*) FROM sp WHERE {RN} = ANY ('{{{ab}}}'::bigint[])") \
        if ab else "no numbers recorded"

    _run(cluster, "CREATE TABLE kb (id int, w text) USING pgcolumnar", "CREATE INDEX kb_id ON kb (id)",
         "INSERT INTO kb VALUES (0, 'seed')",
         "CREATE OR REPLACE FUNCTION kb_f(g int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN "
         "IF g = 292 THEN BEGIN PERFORM count(*) FROM kb; RAISE EXCEPTION 'kb'; EXCEPTION WHEN OTHERS THEN NULL; END; "
         "END IF; IF g = 293 THEN PERFORM pg_advisory_lock(2180); PERFORM pg_advisory_unlock(2180); END IF; "
         "RETURN g; END $$")
    lock_waiters = ("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2180 AND NOT granted")
    with psycopg.connect(cluster.dsn(), autocommit=True) as holder:
        holder.execute("SELECT pg_advisory_lock(2180)")
        writer = threading.Thread(target=_run, args=(
            cluster, "INSERT INTO kb SELECT kb_f(g), 'outer' FROM generate_series(1, 600) g"))
        writer.start()
        for _ in range(100):
            if _one(cluster, lock_waiters) == 1:
                break
            time.sleep(0.1)
        out["kb waiting"] = _one(cluster, lock_waiters)
        _loop(cluster, "kb", 1001, 1005, ", 'other'")
        holder.execute("SELECT pg_advisory_unlock(2180)")
        writer.join()
    out["kb outer"] = _one(cluster, "SELECT count(*) FROM kb WHERE w = 'outer'")
    out["kb distinct"] = _one(cluster, "SELECT count(*) || '|' || count(DISTINCT ctid) FROM kb")

    _run(cluster, "CREATE TABLE rs (id int) USING pgcolumnar",
         "SELECT pgcolumnar.set_options('rs', stripe_row_limit => 1000)", "CREATE INDEX rs_id ON rs (id)",
         "CREATE OR REPLACE FUNCTION rs_hold() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.id = -1 THEN "
         "PERFORM pg_advisory_lock(2182); PERFORM pg_advisory_unlock(2182); END IF; RETURN NULL; END $$",
         "CREATE TRIGGER rs_hold AFTER INSERT ON rs FOR EACH ROW EXECUTE FUNCTION rs_hold()")
    rs_waiters = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2182 AND NOT granted"
    with psycopg.connect(cluster.dsn(), autocommit=True) as holder:
        holder.execute("SELECT pg_advisory_lock(2182)")
        a = threading.Thread(target=_run, args=(cluster, "INSERT INTO rs VALUES (-1)"))
        a.start()
        for _ in range(100):
            if _one(cluster, rs_waiters) == 1:
                break
            time.sleep(0.1)
        out["rs waiting"] = _one(cluster, rs_waiters)
        _run(cluster, "INSERT INTO rs VALUES (2)")
        holder.execute("SELECT pg_advisory_unlock(2182)")
        a.join()
    _run(cluster, "INSERT INTO rs SELECT g FROM generate_series(1000, 1999) g")
    out["rs distinct"] = _one(cluster, "SELECT count(*) || '|' || count(DISTINCT ctid) FROM rs")

    _run(cluster, "CREATE TABLE cw (id int, w int) USING pgcolumnar", "CREATE INDEX cw_id ON cw (id)")
    ts = [threading.Thread(target=_loop, args=(cluster, "cw", w * 100000 + 1, w * 100000 + 300, f", {w}"))
          for w in (1, 2, 3)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    out["cw rows"] = _one(cluster, "SELECT count(*) FROM cw")
    out["cw distinct"] = _one(cluster, "SELECT count(DISTINCT ctid) FROM cw")
    out["cw index"] = (_one(cluster, "SELECT count(*) || '|' || sum(id) FROM cw WHERE id > 0", IOS),
                       _one(cluster, "SELECT count(*) || '|' || sum(id) FROM cw"))

    parquet = work / "vt_src.parquet"
    _run(cluster, "CREATE TABLE vt_src (id int, pad int) USING pgcolumnar",
         "INSERT INTO vt_src SELECT g, g FROM generate_series(5001, 5100) g",
         f"SELECT pgcolumnar.export_parquet('vt_src', '{parquet}')")
    for name, writer in VM_ARMS:
        _run(cluster, "DROP TABLE IF EXISTS vt", "CREATE TABLE vt (id int, pad int) USING pgcolumnar",
             "CREATE INDEX vt_id ON vt (id)", "INSERT INTO vt SELECT g, g FROM generate_series(1, 1000) g",
             "DELETE FROM vt WHERE id % 2 = 0", "INSERT INTO vt SELECT g, g FROM generate_series(2001, 3000) g")
        _settle_horizon(cluster)
        _run(cluster, "VACUUM vt")
        out[("vm premise", name)] = _one(cluster, "SELECT count(*) > 0 FROM (SELECT DISTINCT "
                                                  "(ctid::text::point)[0]::int AS b FROM vt WHERE id > 2000) s "
                                                  "WHERE pgcolumnar.vm_is_visible('vt', b)")
        with psycopg.connect(cluster.dsn(), autocommit=True) as c:
            for st in IOS:
                c.execute(st)
            plan = " ".join(row[0] for row in c.execute(
                "EXPLAIN (COSTS OFF) SELECT count(*) FROM vt WHERE id > 0").fetchall())
        out[("ios premise", name)] = 1 if "Index Only Scan" in plan else 0
        before = _one(cluster, "SELECT count(*) FROM vt")
        t = _held_writer(cluster, writer.format(file=parquet), "vm_arm_hold", 6)
        got = _one(cluster, "SELECT count(*) FROM vt WHERE id > 0", IOS)
        t.join()
        out[("writer", name)] = 0 if t.error is None else t.error
        out[("vmnew", name)] = t.vmnew
        out[("vm", name)] = (got, before)

    _run(cluster, "CREATE TABLE hk (id int) USING pgcolumnar", "CREATE TABLE hk_heap (id int)",
         "CREATE ROLE rn_nosu", "GRANT USAGE ON SCHEMA pgcolumnar TO rn_nosu",
         "GRANT EXECUTE ON FUNCTION pgcolumnar.reserve_row_numbers_test(regclass, bigint) TO rn_nosu")
    out["hook nosu"] = _err(cluster, ["SET ROLE rn_nosu", "SELECT pgcolumnar.reserve_row_numbers_test('hk', 5000)"])
    fwd = _err(cluster, ["SELECT pgcolumnar.reserve_row_numbers_test('hk', 5000)"])
    out["hook forward"] = f"{fwd}|{_one(cluster, f'INSERT INTO hk VALUES (1) RETURNING {RN}')}"
    out["hook back"] = _err(cluster, ["SELECT pgcolumnar.reserve_row_numbers_test('hk', 100)"]).split(":")[0]
    out["hook heap"] = _err(cluster, ["SELECT pgcolumnar.reserve_row_numbers_test('hk_heap', 5000)"]).split(":")[0]
    out["hook past"] = _err(cluster, ["SELECT pgcolumnar.reserve_row_numbers_test('hk', 1249835482846)"]).split(":")[0]

    _run(cluster, "CREATE TABLE cr (id int) USING pgcolumnar", "CREATE INDEX cr_id ON cr (id)")
    _loop(cluster, "cr", 1, 10)
    cr_before = _one(cluster, f"SELECT string_agg({RN}::text, ',' ORDER BY id) FROM cr")
    _crash_and_restart(cluster)
    out["cr up"] = _one(cluster, "SELECT 1")
    out["cr kept"] = (_one(cluster, f"SELECT string_agg({RN}::text, ',' ORDER BY id) FROM cr"), cr_before)
    _run(cluster, "INSERT INTO cr VALUES (11)")
    out["cr row 11"] = _one(cluster, f"SELECT {RN} FROM cr WHERE id = 11")
    _loop(cluster, "cr", 12, 20)
    out["cr new"] = _one(cluster, "SELECT count(*) || '|' || count(DISTINCT ctid) FROM cr")

    _run(cluster, "CREATE TABLE ca (id int) USING pgcolumnar", "CREATE INDEX ca_id ON ca (id)",
         "INSERT INTO ca VALUES (1)")
    t = _held(cluster, "INSERT INTO ca SELECT g FROM generate_series(100, 104) g", "ca_hold", 60)
    _run(cluster, "CHECKPOINT")
    _crash_and_restart(cluster)
    t.join()
    out["ca up"] = _one(cluster, "SELECT 1")
    _loop(cluster, "ca", 200, 230)
    out["ca distinct"] = _one(cluster, "SELECT count(*) || '|' || count(DISTINCT ctid) FROM ca")
    out["ca index"] = _one(cluster, "SELECT count(*) || '|' || count(*) FILTER (WHERE id BETWEEN 100 AND 104) "
                                    "FROM ca WHERE id > 0", IOS)
    _run(cluster, "CREATE TABLE hc (id int) USING pgcolumnar", "SELECT pgcolumnar.reserve_row_numbers_test('hc', 5000)")
    _crash_and_restart(cluster)
    out["hc up"] = _one(cluster, "SELECT 1")
    out["hc row"] = _one(cluster, f"INSERT INTO hc VALUES (1) RETURNING {RN}")
    return out


def test_the_row_number_formula_inverts_row_tid(r, expect):
    expect.text(r["formula"], "1,290,291,150001,1249835482844", "premise: the row-number formula inverts row_tid")


def test_single_row_transactions_use_one_block_each(r, expect):
    expect.num(r["gb rows"], 1000, "premise: 1000 single-row transactions wrote 1000 rows")
    expect.text(r["gb range"], "1..290709|1000",
                "1000 single-row transactions use one block of row numbers each, not stripe_row_limit each")
    expect.num(r["gb index"], 1000, "an index scan finds every one of the 1000 rows")


def test_a_savepoint_rollback_keeps_its_rows_numbers(r, expect):
    expect.text(r["sp took"], "yes", "premise: the rolled-back rows took row numbers")
    expect.num(r["sp reused"], 0, "no later row takes a row number a row rolled back to a savepoint took")
    expect.num(r["sp index"], 0, "an index scan finds none of the rolled-back keys")


def test_an_aborted_transaction_keeps_its_rows_numbers(r, expect):
    expect.num(r["ab reused"], 0, "no later row takes a row number a row of an aborted transaction took")


def test_a_kept_buffer_gives_back_nothing(r, expect):
    expect.num(r["kb waiting"], 1, "premise: the statement waits at f(293), after its kept flush")
    expect.num(r["kb outer"], 600, "premise: the statement committed its 600 rows")
    expect.text(r["kb distinct"], "606|606",
                "a buffer kept after a flush under a savepoint gives back nothing: every row has its own item pointer")


def test_a_flush_after_another_reservation_gives_back_nothing(r, expect):
    expect.num(r["rs waiting"], 1, "premise: writer A waits between its reservation and its flush")
    expect.text(r["rs distinct"], "1002|1002",
                "a writer whose flush comes after another writer's reservation gives back nothing: every row has its "
                "own item pointer")


def test_concurrent_writers_never_share_an_item_pointer(r, expect):
    expect.num(r["cw rows"], 900, "premise: three concurrent writers wrote 900 rows")
    expect.num(r["cw distinct"], 900, "three concurrent single-row writers give every row its own item pointer")
    got, want = r["cw index"]
    expect.text(got, want, "and an index scan returns exactly the rows a sequential scan does")


@pytest.mark.parametrize("name", [n for n, _ in VM_ARMS])
def test_no_new_row_lands_in_an_all_visible_block(r, expect, name):
    expect.text(str(r[("vm premise", name)]).lower()[:1], "t",
                f"premise ({name}): VACUUM marked blocks of the clean group all-visible")
    expect.num(r[("ios premise", name)], 1, f"premise ({name}): the count runs as an index-only scan")
    expect.text(str(r[("writer", name)]), "0",
                f"premise ({name}): the writer's transaction committed without an error")
    got, before = r[("vm", name)]
    expect.num(got, before,
               f"{name} with its transaction open: another session's index-only scan counts only the committed rows")
    vmnew = r[("vmnew", name)] or "none none"
    new, visible = vmnew.split()
    expect.text("yes" if new.isdigit() and int(new) > 0 else f"new rows: {new}", "yes",
                f"premise ({name}): the writer wrote new rows")
    expect.text(visible, "0",
                f"{name} with its transaction open: none of the writer's new rows lies in a block marked all-visible")


def test_the_test_hooks_limits(r, expect):
    expect.text(r["hook nosu"], "42501: pgcolumnar.reserve_row_numbers_test is a test hook and requires superuser",
                "the test hook refuses a role that is not superuser even with EXECUTE granted (42501)")
    expect.text(r["hook forward"], "ok|5000",
                "the test hook moves the next row number forward, and the next row lands there")
    expect.text(r["hook back"], "22023", "the test hook refuses to move the next row number backward (22023)")
    expect.text(r["hook heap"], "42809", "the test hook refuses a table that is not columnar (42809)")
    expect.text(r["hook past"], "22003",
                "the test hook refuses a next row number past the end of the row-number space (22003)")


def test_a_crash_after_a_give_back(r, expect):
    expect.num(r["cr up"], 1, "premise: the server came back after the crash")
    got, before = r["cr kept"]
    expect.text(got, before, "after the crash the committed rows keep their row numbers")
    expect.text(r["cr new"], "20|20", "and rows written after the crash take new item pointers, none a committed row's")


def test_a_crash_with_an_open_writer(r, expect):
    expect.num(r["ca up"], 1, "premise: the server came back after the crash that killed an open writer")
    expect.text(r["ca distinct"], "32|32", "after the crash, rows written later take item pointers no other row has")
    expect.text(r["ca index"], "32|0",
                "and every index entry leads to at most one live row: the index finds 32 rows and none of the "
                "killed writer's keys")


def test_a_give_back_from_an_exact_block_edge(r, expect):
    expect.text(r["edge"], "290|291",
                "a statement whose rows end exactly on a block edge gives back from that edge: after rows 1..290 the "
                "next row is 291")


def test_vacuum_leaves_a_block_with_a_free_row_number_unset(r, expect):
    expect.text(r["full block"], "0:false 1:true 2:true 3:false",
                "VACUUM leaves a block with a free row number unset: after rows 1..1000, blocks 1 and 2 are all-visible "
                "and blocks 0 and 3 are not")


def test_the_next_writers_block_is_not_all_visible(r, expect):
    expect.text(r["next block"], "4:false",
                "the next writer's row lands in the block after the given-back range, and that block is not all-visible")


def test_the_first_row_after_a_crash_lands_where_the_give_backs_left_it(r, expect):
    expect.num(r["cr row 11"], 2910,
               "the first row after the crash lands where the committed give-backs left the next row number, 2910")


def test_the_test_hooks_move_survives_a_crash(r, expect):
    expect.num(r["hc up"], 1, "premise: the server came back after the crash right after the test hook")
    expect.num(r["hc row"], 5000, "the test hook's move survives a crash right after it: the next row lands at 5000")
