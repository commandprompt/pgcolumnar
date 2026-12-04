"""INSERT ... ON CONFLICT DO NOTHING at REPEATABLE READ and SERIALIZABLE does not fail for a
row an online rewrite moved (#2166). The pytest twin of `test/moved_row_conflict.sh`, every
check by the shell's name (#1341).

compact_rewrite and recluster copy live rows to new row numbers, in row groups their own
transaction writes. A snapshot taken before the rewrite committed cannot see those groups, so
core read the conflicting row as changed by another transaction and raised 40001, where heap
skips the insert. Each group a rewrite writes now records the newest xmin among the rows it
copied (row_group.source_xmin), and pgcolumnar_tuple_satisfies_snapshot answers "visible" for
a moved row only when that xmin precedes the snapshot.

ONE THREAD ORDERS EVERY STEP: the racer's connection takes its snapshot, a second connection
moves the rows, and only then does the racer insert. The shell needs an advisory-lock gate for
the same order; here it is the program order. ON A PRIVATE DATABASE, plus a private cluster
for the wraparound arm.
"""
import pathlib
import shutil
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_moved_row_conflict"
DO5 = "INSERT INTO {t} VALUES (5, 50) ON CONFLICT DO NOTHING"
DIGEST = "SELECT count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM {t}"


def _one(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, *sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                print(f"-- step failed: {str(exc).splitlines()[0]}")


def _fresh(dsn, t, am):
    """100 rows, then 40 deleted, so compact_rewrite moves the group."""
    _run(dsn, f"DROP TABLE IF EXISTS {t}",
         f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}",
         f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 100) g",
         f"DELETE FROM {t} WHERE id > 60")


def _rewrite_of(am, verb, t):
    if am == "heap":
        return f"VACUUM {t}"
    if verb == "compact":
        return f"SELECT pgcolumnar.compact_rewrite('{t}', 0.2)"
    return f"SELECT pgcolumnar.recluster('{t}', 'v')"


def _race(dsn, iso, racer_sql, between):
    """The racer takes its snapshot (SELECT 1, so it holds no table lock), each statement of
    `between` runs on its own connection, then the racer runs `racer_sql` and commits.
    -> "ok", the racer's last value, or the SQLSTATE of its first error."""
    racer = psycopg.connect(dsn, autocommit=True)
    try:
        racer.execute(f"BEGIN ISOLATION LEVEL {iso}")
        racer.execute("SELECT 1")
        for sql in between:
            _run(dsn, sql)
        try:
            for sql in ([racer_sql] if isinstance(racer_sql, str) else racer_sql):
                cur = racer.execute(sql)
            row = cur.fetchone() if cur.description else None
            racer.execute("COMMIT")
            return "ok" if row is None else str(row[0])
        except psycopg.Error as exc:
            racer.rollback()
            return exc.sqlstate or query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
    finally:
        racer.close()


def _row5(dsn, t):
    return _one(dsn, f"SELECT count(*) || ':' || min(v) FROM {t} WHERE id = 5")


def _ctid5(dsn, t):
    return _one(dsn, f"SELECT ctid FROM {t} WHERE id = 5")


def _headline(dsn, r):
    for iso in ("REPEATABLE READ", "SERIALIZABLE"):
        tag = iso.split()[0].lower()
        _fresh(dsn, f"mh_{tag}", "heap")
        r[("heap", iso)] = (_race(dsn, iso, DO5.format(t=f"mh_{tag}"), [f"VACUUM mh_{tag}"])
                            + "|" + _row5(dsn, f"mh_{tag}"))
        for verb in ("compact", "recluster"):
            t = f"m{verb[0]}_{tag}"
            _fresh(dsn, t, "pgcolumnar")
            c0 = _ctid5(dsn, t)
            got = _race(dsn, iso, DO5.format(t=t), [_rewrite_of("pgcolumnar", verb, t)])
            r[("moved", iso, verb)] = "moved" if c0 and _ctid5(dsn, t) != c0 else f"not moved: {c0}"
            r[("skip", iso, verb)] = f"{got}|{_row5(dsn, t)}"
    for i in (1, 2, 3):
        _fresh(dsn, f"ms{i}", "pgcolumnar")
        r[("ser run", i)] = _race(dsn, "SERIALIZABLE", DO5.format(t=f"ms{i}"),
                                  [_rewrite_of("pgcolumnar", "compact", f"ms{i}")])


def _late(dsn, t, am, iso):
    _fresh(dsn, t, am)
    return _race(dsn, iso, f"INSERT INTO {t} VALUES (70, 700) ON CONFLICT DO NOTHING",
                 [f"INSERT INTO {t} VALUES (70, 70), (71, 71)", f"DELETE FROM {t} WHERE id = 71",
                  _rewrite_of(am, "compact", t)])


def _late_rows(dsn, r):
    r["late heap"] = _late(dsn, "lh", "heap", "REPEATABLE READ")
    r["late columnar"] = (_late(dsn, "lc", "pgcolumnar", "REPEATABLE READ") + "|"
                          + _one(dsn, "SELECT count(*) || ':' || min(v) FROM lc WHERE id = 70"))
    for i in (1, 2, 3):
        r[("late ser", i)] = _late(dsn, f"ls{i}", "pgcolumnar", "SERIALIZABLE")
    for t, key in (("lr70", 70), ("lr5", 5)):
        _fresh(dsn, t, "pgcolumnar")
        r[t] = _race(dsn, "REPEATABLE READ", f"INSERT INTO {t} VALUES ({key}, 700) ON CONFLICT DO NOTHING",
                     [f"INSERT INTO {t} VALUES (70, 70)", _rewrite_of("pgcolumnar", "recluster", t)])


KF_SETUP = """
CREATE FUNCTION kf_count() RETURNS trigger LANGUAGE plpgsql AS $f$
DECLARE n bigint;
BEGIN
  BEGIN
    EXECUTE format('SELECT count(*) FROM %I', TG_TABLE_NAME) INTO n;
  EXCEPTION WHEN raise_exception THEN NULL;
  END;
  RETURN NEW;
END $f$;
"""


def _xid_of(dsn, pid):
    return _one(dsn, f"SELECT backend_xid FROM pg_stat_activity WHERE pid = {pid}")


def _kept(dsn, t, am):
    """A kept flush's rows, moved (#2360). Writer W takes its id, then O takes one and stays
    open, then W inserts: the trigger's EXCEPTION block counts the table, which flushes W's
    buffer under the block (#1360), so the block's id is newer than O's. A REPEATABLE READ
    snapshot taken while O runs has xmin O; the rows are moved; the snapshot runs DO NOTHING
    on row 302. -> (outcome|row 302's count:min(v), W, O, block, snapshot xmin, ctid before)."""
    _fresh(dsn, t, am)
    _run(dsn, f"CREATE TRIGGER kf AFTER INSERT ON {t} FOR EACH ROW EXECUTE FUNCTION kf_count()")
    w = psycopg.connect(dsn, autocommit=True)
    o = psycopg.connect(dsn, autocommit=True)
    try:
        w.execute("BEGIN")
        w.execute("SELECT txid_current()")
        xw = _xid_of(dsn, w.info.backend_pid)
        o.execute("BEGIN")
        o.execute("SELECT txid_current()")
        xo = _xid_of(dsn, o.info.backend_pid)
        try:
            w.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(301, 310) g")
            w.execute("COMMIT")
        except psycopg.Error as exc:
            print(f"-- writer failed: {str(exc).splitlines()[0]}")
            w.rollback()
        blk = ""
        if am == "pgcolumnar":
            blk = _one(dsn, "SELECT max(xmin::text::bigint) FROM pgcolumnar.row_group "
                            f"WHERE storage_id = pgcolumnar.get_storage_id('{t}')")
        _run(dsn, f"DELETE FROM {t} WHERE id BETWEEN 305 AND 310")
        c0 = _one(dsn, f"SELECT ctid FROM {t} WHERE id = 302")
        racer = psycopg.connect(dsn, autocommit=True)
        try:
            racer.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            racer.execute("SELECT 1")
            sx = _one(dsn, f"SELECT backend_xmin FROM pg_stat_activity WHERE pid = {racer.info.backend_pid}")
            _run(dsn, _rewrite_of(am, "compact", t))
            try:
                racer.execute(f"INSERT INTO {t} VALUES (302, 0) ON CONFLICT DO NOTHING")
                racer.execute("COMMIT")
                got = "ok"
            except psycopg.Error as exc:
                racer.rollback()
                got = exc.sqlstate or query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
        finally:
            racer.close()
    finally:
        o.close()
        w.close()
    row = _one(dsn, f"SELECT count(*) || ':' || min(v) FROM {t} WHERE id = 302")
    return f"{got}|{row}", xw, xo, blk, sx, c0


def _kept_rows(dsn, r):
    _run(dsn, KF_SETUP)
    r["kept heap"] = _kept(dsn, "kh", "heap")[0]
    got, xw, xo, blk, sx, c0 = _kept(dsn, "kc", "pgcolumnar")
    try:
        ordered = int(xw) < int(sx) <= int(xo) < int(blk)
    except ValueError:
        ordered = False
    r["kept order"] = ("ordered" if ordered else
                       f"writer [{xw}], snapshot xmin [{sx}], open [{xo}], block [{blk}]")
    r["kept moved"] = "moved" if c0 and _one(dsn, "SELECT ctid FROM kc WHERE id = 302") != c0 else f"not moved: {c0}"
    r["kept"] = got


def _merge_small_groups(dsn, r):
    """600 autocommit single-row INSERTs, VACUUMed all-visible, then merge_small_groups (#2254)."""
    _run(dsn, "DROP TABLE IF EXISTS sg", "CREATE TABLE sg (id int PRIMARY KEY, v int) USING pgcolumnar",
         "SELECT pgcolumnar.set_options('sg', stripe_row_limit => 1000)",
         "DO $$ BEGIN FOR i IN 1..600 LOOP INSERT INTO sg VALUES (i, i); COMMIT; END LOOP; END $$")
    for _ in range(100):
        if _one(dsn, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                     "AND backend_xmin IS NOT NULL AND pid <> pg_backend_pid()") == "0":
            break
        time.sleep(0.1)
    _run(dsn, "VACUUM sg")
    c0 = _ctid5(dsn, "sg")
    got = _race(dsn, "REPEATABLE READ", DO5.format(t="sg"), ["SELECT pgcolumnar.merge_small_groups('sg')"])
    r["sg moved"] = "moved" if c0 and _ctid5(dsn, "sg") != c0 else f"not moved: {c0}"
    r["sg"] = f"{got}|{_row5(dsn, 'sg')}"


def _others(dsn, r):
    _fresh(dsn, "mt", "pgcolumnar")
    r["twice"] = (_race(dsn, "REPEATABLE READ", DO5.format(t="mt"),
                        [_rewrite_of("pgcolumnar", "compact", "mt"), _rewrite_of("pgcolumnar", "recluster", "mt")])
                  + "|" + _row5(dsn, "mt"))

    _fresh(dsn, "sc", "pgcolumnar")
    r["scan want"] = _one(dsn, DIGEST.format(t="sc"))
    r["scan"] = _race(dsn, "REPEATABLE READ",
                      ["SET LOCAL pgcolumnar.enable_custom_scan = off", DIGEST.format(t="sc")],
                      [_rewrite_of("pgcolumnar", "compact", "sc")])

    _fresh(dsn, "ri", "pgcolumnar")
    got = _race(dsn, "REPEATABLE READ", DO5.format(t="ri"),
                [_rewrite_of("pgcolumnar", "compact", "ri"), "REINDEX TABLE ri"])
    r["reindex premise"] = _one(dsn, "SELECT reltuples::int FROM pg_class WHERE relname = 'ri_pkey'")
    r["reindex"] = f"{got}|{_row5(dsn, 'ri')}"

    _fresh(dsn, "ow", "pgcolumnar")
    r["own"] = _race(dsn, "REPEATABLE READ", "INSERT INTO ow VALUES (70, 700) ON CONFLICT DO NOTHING",
                     ["BEGIN; INSERT INTO ow VALUES (70, 70), (71, 71); DELETE FROM ow WHERE id = 71; "
                      "SELECT pgcolumnar.compact_rewrite('ow', 0.2); COMMIT;"])

    for am in ("heap", "pgcolumnar"):
        t = f"oa_{am}"
        _fresh(dsn, t, am)
        work = "SELECT 1" if am == "heap" else _rewrite_of("pgcolumnar", "compact", t)
        r[("after write", am)] = (_race(dsn, "REPEATABLE READ", f"INSERT INTO {t} VALUES (80, 800) ON CONFLICT DO NOTHING",
                                        [f"BEGIN; {work}; INSERT INTO {t} VALUES (80, 80); COMMIT;"])
                                  + "|" + _one(dsn, f"SELECT count(*) || ':' || min(v) FROM {t} WHERE id = 80"))

    _fresh(dsn, "fz", "pgcolumnar")
    _run(dsn, "VACUUM (FREEZE) pgcolumnar.row_group")
    r["frozen premise"] = _one(dsn, "SELECT bool_and(age(r.xmin) > age(c.relfrozenxid))::text FROM pgcolumnar.row_group r, "
                                    "pg_class c WHERE r.storage_id = pgcolumnar.get_storage_id('fz') "
                                    "AND c.oid = 'pgcolumnar.row_group'::regclass")
    r["frozen"] = (_race(dsn, "REPEATABLE READ", DO5.format(t="fz"), [_rewrite_of("pgcolumnar", "compact", "fz")])
                   + "|" + _row5(dsn, "fz"))

    for am in ("heap", "pgcolumnar"):
        t = f"dl_{am}"
        _fresh(dsn, t, am)
        r[("deleted", am)] = (_race(dsn, "REPEATABLE READ", DO5.format(t=t),
                                    [_rewrite_of(am, "compact", t), f"DELETE FROM {t} WHERE id = 5"])
                              + "|" + _row5(dsn, t))

    _fresh(dsn, "co", "pgcolumnar")
    with psycopg.connect(dsn) as conn:
        conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        conn.execute("SELECT count(*) FROM co").fetchone()
        stat = ("SELECT idx_scan FROM pg_stat_xact_all_tables "
                "WHERE schemaname = 'pgcolumnar' AND relname = 'row_group'")
        before = conn.execute(stat).fetchone()[0]
        conn.execute(DO5.format(t="co"))
        r["cost"] = str(conn.execute(stat).fetchone()[0] - before)
        conn.execute("COMMIT")


def _wraparound(pgc_cluster, r):
    """A private cluster 32768 xids before the 32-bit xid wraps, as the shell's."""
    from pgc_cluster import Cluster, pick_port, _asroot

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-wrap-"))
    work.chmod(0o777)
    c = None
    try:
        try:
            port = pick_port(28)
        except RuntimeError as exc:
            r["wrap skip"] = f"no free port for the wraparound cluster ({exc})"
            return
        (work / "d").mkdir()
        c = Cluster(pgc_cluster.pg_config, "wrap", work / "d", port)
        c.initdb()
        with open(work / "d" / "postgresql.conf", "a") as fh:
            fh.write("\nautovacuum=off\n")
        c.start()
        _asroot(["vacuumdb", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", "--all", "--freeze", "-q"],
                c.bindir, c.datadir)
        _asroot(["pg_ctl", "-D", str(c.datadir), "-m", "fast", "-w", "stop"], c.bindir, c.datadir)
        c._started = False
        _asroot(["pg_resetwal", "-x", "0xFFFF8000", "-D", str(c.datadir)], c.bindir, c.datadir)
        c.start()
        dsn = c.dsn()
        _run(dsn, "CREATE EXTENSION pgcolumnar")
        _fresh(dsn, "w", "pgcolumnar")
        r["wrap epoch0"] = _one(dsn, "SELECT (txid_current() >> 32)::text || ':' || "
                                     "(max(xmin::text::bigint) > 4294900000)::text FROM pgcolumnar.row_group")
        _run(dsn, "DO $$ BEGIN FOR i IN 1..33000 LOOP PERFORM txid_current(); COMMIT; END LOOP; END $$")
        r["wrap epoch1"] = _one(dsn, "SELECT (txid_current() >> 32) || ':' || (SELECT count(*) FROM w)")
        racer = psycopg.connect(dsn, autocommit=True)
        try:
            racer.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            racer.execute("SELECT 1")
            moved = _one(dsn, "SELECT pgcolumnar.compact_rewrite('w', 0.2)")
            try:
                racer.execute(DO5.format(t="w"))
                racer.execute("COMMIT")
                got = "ok"
            except psycopg.Error as exc:
                racer.rollback()
                got = exc.sqlstate
        finally:
            racer.close()
        r["wrap"] = f"{got}|{moved}|{_row5(dsn, 'w')}"
    finally:
        if c is not None:
            c.stop()
        shutil.rmtree(work, ignore_errors=True)


@pytest.fixture(scope="module")
def mr(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        _headline(dsn, r)
        _late_rows(dsn, r)
        _kept_rows(dsn, r)
        _merge_small_groups(dsn, r)
        _others(dsn, r)
        _wraparound(pgc_cluster, r)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the headline: a moved row no longer fails DO NOTHING -----------------------------------

ISOS = ["REPEATABLE READ", "SERIALIZABLE"]


@pytest.mark.parametrize("iso", ISOS)
def test_heap_control_vacuum_does_not_fail_do_nothing(mr, expect, iso):
    expect.text(mr[("heap", iso)], "ok|1:5",
                f"heap control ({iso}): a concurrent VACUUM does not make DO NOTHING fail")


@pytest.mark.parametrize("verb", ["compact", "recluster"])
@pytest.mark.parametrize("iso", ISOS)
def test_rewrite_moved_row_five(mr, expect, iso, verb):
    expect.text(mr[("moved", iso, verb)], "moved", f"premise ({iso}): {verb} moved row 5 to a new row number")


@pytest.mark.parametrize("verb", ["compact", "recluster"])
@pytest.mark.parametrize("iso", ISOS)
def test_do_nothing_skips_a_moved_row(mr, expect, iso, verb):
    expect.text(mr[("skip", iso, verb)], "ok|1:5",
                f"{iso}: DO NOTHING on a row a concurrent {verb} moved skips, as heap does")


@pytest.mark.parametrize("i", [1, 2, 3])
def test_serializable_runs_skip_a_moved_row(mr, expect, i):
    expect.text(mr[("ser run", i)], "ok", f"SERIALIZABLE run {i}: DO NOTHING on a row compact_rewrite moved skips")


# ---- a row committed after the snapshot still fails ----------------------------------------

def test_heap_control_late_row_fails(mr, expect):
    expect.text(mr["late heap"], "40001", "heap control: a row committed after the snapshot fails DO NOTHING (40001)")


def test_late_row_moved_still_fails(mr, expect):
    expect.text(mr["late columnar"], "40001|1:70",
                "a row committed after the snapshot and then moved still fails DO NOTHING (40001), not skipped")


@pytest.mark.parametrize("i", [1, 2, 3])
def test_serializable_runs_late_row_still_fails(mr, expect, i):
    expect.text(mr[("late ser", i)], "40001",
                f"SERIALIZABLE run {i}: a row committed after the snapshot and then moved still fails (40001)")


def test_late_row_moved_by_recluster_still_fails(mr, expect):
    expect.text(mr["lr70"], "40001",
                "a row committed after the snapshot and moved by recluster with older rows still fails (40001)")


def test_old_row_beside_a_late_row_fails_conservatively(mr, expect):
    expect.text(mr["lr5"], "40001",
                "an old row recluster moved beside a row committed after the snapshot fails too (40001), conservatively")


# ---- a kept flush's rows: the source is the writer, not the flush's block (#2360) -----------

def test_heap_control_kept_flush_row_vacuum_does_not_fail(mr, expect):
    expect.text(mr["kept heap"], "ok|1:302",
                "heap control (kept flush): a concurrent VACUUM does not make DO NOTHING on a row from a kept flush fail")


def test_kept_flush_ids_are_ordered_around_the_snapshot(mr, expect):
    expect.text(mr["kept order"], "ordered",
                "premise (kept flush): the writer took its id before a transaction still running at the snapshot, and the flush's block took a newer one (writer < snapshot xmin <= that transaction < block)")


def test_kept_flush_row_moved(mr, expect):
    expect.text(mr["kept moved"], "moved", "premise (kept flush): compact_rewrite moved row 302 to a new row number")


def test_do_nothing_skips_a_moved_kept_flush_row(mr, expect):
    expect.text(mr["kept"], "ok|1:302",
                "REPEATABLE READ: DO NOTHING on a row from a kept flush that compact_rewrite moved skips, as heap does, though the flush's block took its id after the snapshot's xmin")


# ---- merge_small_groups moves rows too ----------------------------------------------------

def test_merge_small_groups_moved_row_five(mr, expect):
    expect.text(mr["sg moved"], "moved", "premise: merge_small_groups moved row 5 to a new row number")


def test_do_nothing_skips_a_row_merge_small_groups_moved(mr, expect):
    expect.text(mr["sg"], "ok|1:5", "DO NOTHING on a row a concurrent merge_small_groups moved skips, as heap does")


# ---- moved twice, scans, the stale entry, own inserts, frozen sources, deletes ---------------

def test_row_moved_twice_skips(mr, expect):
    expect.text(mr["twice"], "ok|1:5", "a row moved twice (compact_rewrite, then recluster) before the insert skips")


def test_old_snapshot_scan_returns_each_row_once(mr, expect):
    expect.text(mr["scan"], mr["scan want"], "a scan under the old snapshot returns each row once after the rewrite")


def test_reindex_left_one_entry_per_live_row(mr, expect):
    expect.text(mr["reindex premise"], "60",
                "premise: REINDEX left one index entry per live row (the moved rows' old entries are gone)")


def test_do_nothing_skips_after_reindex(mr, expect):
    expect.text(mr["reindex"], "ok|1:5", "with the old entries reindexed away, DO NOTHING on the moved row still skips")


def test_rewrites_own_insert_fails_another_snapshot(mr, expect):
    expect.text(mr["own"], "40001",
                "a key the rewrite's own transaction inserted and moved fails another snapshot's DO NOTHING (40001)")


def test_heap_control_key_inserted_after_other_work_fails(mr, expect):
    expect.text(mr[("after write", "heap")], "40001|1:80",
                "heap control: a key inserted in a transaction after its other work fails an older snapshot's DO NOTHING (40001)")


def test_key_inserted_after_the_rewrite_in_its_transaction_fails(mr, expect):
    expect.text(mr[("after write", "pgcolumnar")], "40001|1:80",
                "a key the rewrite's own transaction inserts after the rewrite fails an older snapshot's DO NOTHING (40001), as on heap")


def test_source_group_catalog_row_frozen(mr, expect):
    expect.text(mr["frozen premise"], "true",
                "premise: VACUUM (FREEZE) froze the source group's catalog row (its xmin precedes relfrozenxid)")


def test_frozen_sources_skip(mr, expect):
    expect.text(mr["frozen"], "ok|1:5", "DO NOTHING on a moved row whose sources are frozen skips")


def test_deleted_after_rewrite_ends_as_heap(mr, expect):
    expect.text(mr[("deleted", "pgcolumnar")], mr[("deleted", "heap")],
                "a row deleted after the rewrite: DO NOTHING ends as on heap")


# ---- across the xid wraparound -------------------------------------------------------------

def _wrap_runnable(mr, expect):
    if "wrap skip" in mr:
        expect.cannot_run("UNAVAILABLE_ENDPOINT", mr["wrap skip"], name="across the xid wraparound")
        return False
    return True


def test_wrap_cluster_wrote_in_epoch_zero(mr, expect):
    if _wrap_runnable(mr, expect):
        expect.text(mr["wrap epoch0"], "0:true",
                    "premise: the wraparound cluster wrote the table in epoch 0, just below 2^32")


def test_wrap_cluster_reached_epoch_one(mr, expect):
    if _wrap_runnable(mr, expect):
        expect.text(mr["wrap epoch1"], "1:60",
                    "premise: the wraparound cluster is in epoch 1 and still reads the table")


def test_do_nothing_skips_across_the_wraparound(mr, expect):
    if _wrap_runnable(mr, expect):
        expect.text(mr["wrap"], "ok|1|1:5",
                    "across the xid wraparound, DO NOTHING on a row moved from an epoch-0 group skips")


# ---- cost ------------------------------------------------------------------------------------

def test_unmoved_conflict_reads_no_more_catalog(mr, expect):
    expect.text(mr["cost"], "4",
                "DO NOTHING on an unmoved conflicting row reads row_group's index no more than before (4 scans, as on main 3aa257d3)")
