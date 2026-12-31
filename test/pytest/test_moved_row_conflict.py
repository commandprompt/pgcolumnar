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

An UPDATE of a moved row on a table with a unique index fails with 40001, not 23505 (#2441):
there the racer waits at a gate inside its statement, so a thread runs it.
"""
import pathlib
import shutil
import tempfile
import threading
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
    # another session's snapshot, such as autovacuum's ANALYZE, stops the freeze: repeat it (#2643)
    for _ in range(100):
        _run(dsn, "VACUUM (FREEZE) pgcolumnar.row_group")
        r["frozen premise"] = _one(dsn, "SELECT bool_and(age(r.xmin) > age(c.relfrozenxid))::text FROM pgcolumnar.row_group r, "
                                        "pg_class c WHERE r.storage_id = pgcolumnar.get_storage_id('fz') "
                                        "AND c.oid = 'pgcolumnar.row_group'::regclass")
        if r["frozen premise"] == "true":
            break
        time.sleep(0.1)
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


GATE = "(SELECT pg_advisory_lock_shared(2441)) IS NOT NULL"
UPD7 = "UPDATE {t} SET v = v + 1 WHERE id = 7 AND " + GATE
N4_PLAN = "SET pgcolumnar.enable_custom_scan = off SET enable_seqscan = off SET enable_bitmapscan = off"


def _gated(dsn, waits, iso, racer_sql, between):
    """The racer's statement takes its snapshot and waits at a gate INSIDE the statement (an
    InitPlan taking a shared advisory lock the gate connection holds); each statement of
    `between` runs on its own connection; then the gate opens. -> "ok" or the racer's
    SQLSTATE. Appends to `waits` whether the racer was seen waiting at the gate. A thread
    runs the racer, because the gate holds it inside one statement."""
    gate = psycopg.connect(dsn, autocommit=True)
    racer = psycopg.connect(dsn, autocommit=True)
    out = {}

    def run():
        try:
            racer.execute(f"BEGIN ISOLATION LEVEL {iso}")
            racer.execute(racer_sql)
            racer.execute("COMMIT")
            out["got"] = "ok"
        except psycopg.Error as exc:
            racer.rollback()
            out["got"] = exc.sqlstate or query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)

    try:
        gate.execute("SELECT pg_advisory_lock(2441)")
        th = threading.Thread(target=run)
        th.start()
        waited = False
        for _ in range(300):
            if _one(dsn, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                         f"AND pid = {racer.info.backend_pid}") == "1":
                waited = True
                break
            time.sleep(0.1)
        waits.append(waited)
        for sql in between:
            _run(dsn, sql)
        gate.close()
        th.join(60)
        return out.get("got", "racer did not finish")
    finally:
        gate.close()
        racer.close()


def _txn_of(dsn, sqls):
    """Run `sqls` on one connection in order. -> "ok" or the SQLSTATE of the first error."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            for sql in sqls:
                conn.execute(sql)
            return "ok"
        except psycopg.Error as exc:
            return exc.sqlstate or query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _sqlstate_of(dsn, sql):
    """ok, or the SQLSTATE sql fails with, as the shell's sqlstate_of()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
        return "ok"
    except psycopg.Error as exc:
        return exc.sqlstate or "no sqlstate"


def _rowk(dsn, t, k):
    return _one(dsn, f"SELECT count(*) || ':' || min(v) FROM {t} WHERE id = {k}")


def _plain(dsn, t):
    """fresh's rows under a non-unique index."""
    _run(dsn, f"DROP TABLE IF EXISTS {t}", f"CREATE TABLE {t} (id int, v int) USING pgcolumnar",
         f"CREATE INDEX ON {t} (id)", f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 100) g",
         f"DELETE FROM {t} WHERE id > 60")


def _moved_writes(dsn, r):
    """An UPDATE or DELETE of a row a concurrent rewrite moved (#2441), and the rows the
    writer's own transaction wrote, which must not be mistaken for moved ones."""
    waits = []
    for iso in ("READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"):
        t = "uu_" + iso.split()[0].lower()
        _fresh(dsn, t, "pgcolumnar")
        c0 = _one(dsn, f"SELECT ctid FROM {t} WHERE id = 7")
        got = _gated(dsn, waits, iso, UPD7.format(t=t), [_rewrite_of("pgcolumnar", "compact", t)])
        if iso == "REPEATABLE READ":
            r["upd moved"] = ("moved" if c0 and _one(dsn, f"SELECT ctid FROM {t} WHERE id = 7") != c0
                              else f"not moved: {c0}")
        r[("upd", iso)] = f"{got}|{_rowk(dsn, t, 7)}"
    _fresh(dsn, "uu_rl", "pgcolumnar")
    r["upd recluster"] = (_gated(dsn, waits, "REPEATABLE READ", UPD7.format(t="uu_rl"),
                                 [_rewrite_of("pgcolumnar", "recluster", "uu_rl")]) + "|" + _rowk(dsn, "uu_rl", 7))
    _fresh(dsn, "ud", "pgcolumnar")
    r["del unique"] = (_gated(dsn, waits, "REPEATABLE READ", "DELETE FROM ud WHERE id = 7 AND " + GATE,
                              [_rewrite_of("pgcolumnar", "compact", "ud")]) + "|" + _rowk(dsn, "ud", 7))
    _plain(dsn, "un")
    r["upd plain"] = (_gated(dsn, waits, "REPEATABLE READ", UPD7.format(t="un"),
                             [_rewrite_of("pgcolumnar", "compact", "un")]) + "|" + _rowk(dsn, "un", 7))
    _run(dsn, "DROP TABLE IF EXISTS up",
         "CREATE TABLE up (k int, id int, v int, PRIMARY KEY (k, id)) PARTITION BY LIST (k)",
         "CREATE TABLE up1 PARTITION OF up FOR VALUES IN (1) USING pgcolumnar",
         "CREATE TABLE up2 PARTITION OF up FOR VALUES IN (2) USING pgcolumnar",
         "INSERT INTO up SELECT 1, g, g FROM generate_series(1, 100) g", "DELETE FROM up WHERE id > 60")
    r["upd partition"] = (_gated(dsn, waits, "REPEATABLE READ", "UPDATE up SET k = 2 WHERE id = 7 AND " + GATE,
                                 [_rewrite_of("pgcolumnar", "compact", "up1")])
                          + "|" + _one(dsn, "SELECT string_agg(k || '/' || id, ',') FROM up WHERE id = 7"))
    _fresh(dsn, "u0", "pgcolumnar")
    r["upd no rewrite"] = (_gated(dsn, waits, "REPEATABLE READ", UPD7.format(t="u0"), ["SELECT 1"])
                           + "|" + _rowk(dsn, "u0", 7))
    r["gate waits"] = f"{sum(1 for w in waits if w)}/{len(waits)}"

    _fresh(dsn, "n1", "pgcolumnar")
    r["own insert"] = (_txn_of(dsn, ["BEGIN", "INSERT INTO n1 VALUES (500, 1)",
                                     "UPDATE n1 SET v = 2 WHERE id = 500", "COMMIT"]) + "|" + _rowk(dsn, "n1", 500))
    _fresh(dsn, "n2", "pgcolumnar")
    r["own twice"] = (_txn_of(dsn, ["BEGIN", "UPDATE n2 SET v = v + 1 WHERE id = 7",
                                    "UPDATE n2 SET v = v + 1 WHERE id = 7", "COMMIT"]) + "|" + _rowk(dsn, "n2", 7))
    _fresh(dsn, "n3", "pgcolumnar")
    r["own rewrite"] = (_txn_of(dsn, ["BEGIN", _rewrite_of("pgcolumnar", "compact", "n3"),
                                      "UPDATE n3 SET v = v + 1 WHERE id = 7", "COMMIT"]) + "|" + _rowk(dsn, "n3", 7))
    _fresh(dsn, "n4", "pgcolumnar")
    # through an index scan, which reads the row from the INSERT's buffer: a scan's
    # scan_begin would flush it first, and then the probe would not be the code that does
    _run(dsn, "CREATE FUNCTION n4_bump() RETURNS trigger LANGUAGE plpgsql " + N4_PLAN + " AS $f$ "
              "BEGIN UPDATE n4 SET v = v + 1000 WHERE id = NEW.id; RETURN NEW; END $f$",
         "CREATE TRIGGER n4_bump AFTER INSERT ON n4 FOR EACH ROW WHEN (NEW.id = 600) EXECUTE FUNCTION n4_bump()")
    with psycopg.connect(dsn, autocommit=True) as conn:
        for g in ("pgcolumnar.enable_custom_scan", "enable_seqscan", "enable_bitmapscan"):
            conn.execute(f"SET {g} = off")
        plan = [row[0] for row in conn.execute("EXPLAIN (COSTS OFF) UPDATE n4 SET v = v + 1000 WHERE id = 600")]
    r["trigger plan"] = str(sum(1 for line in plan if "Index Scan using n4_pkey" in line))
    r["own trigger"] = _txn_of(dsn, ["INSERT INTO n4 VALUES (600, 1)"]) + "|" + _rowk(dsn, "n4", 600)
    _fresh(dsn, "n5", "pgcolumnar")
    r["own savepoint"] = (_txn_of(dsn, ["BEGIN", "SAVEPOINT s", "INSERT INTO n5 VALUES (700, 1)", "RELEASE s",
                                        "UPDATE n5 SET v = 2 WHERE id = 700", "COMMIT"]) + "|" + _rowk(dsn, "n5", 700))
    _fresh(dsn, "n6", "pgcolumnar")
    _run(dsn, _rewrite_of("pgcolumnar", "compact", "n6"))
    r["after commit"] = _txn_of(dsn, ["UPDATE n6 SET v = v + 1 WHERE id = 7"]) + "|" + _rowk(dsn, "n6", 7)


def _oprw(dsn, waits, iso, verb, fin, t, wsql=None, pre=None, r_sql=None, info=None):
    """#2446: R runs the rewrite in an open transaction and stays open; W's UPDATE of row 7
    meets the rewrite's uncommitted copy of key 7 at its unique check and waits on R's
    transaction; then R ends with `fin`. -> "W's outcome|row 7's count:min(v)". Appends to
    `waits` whether W was seen blocked by R's session. A thread runs W. `r_sql` replaces R's
    rewrite; `info["detail"]` receives the DETAIL of W's error, if any."""
    _fresh(dsn, t, "pgcolumnar")
    if pre:
        _run(dsn, pre)
    custom = wsql is not None
    wsql = wsql or f"UPDATE {t} SET v = v + 1 WHERE id = 7"
    rw = psycopg.connect(dsn, autocommit=True)
    w = psycopg.connect(dsn, autocommit=True)
    out = {}

    def run():
        try:
            w.execute(f"BEGIN ISOLATION LEVEL {iso}")
            w.execute(wsql)
            w.execute("COMMIT")
            out["got"] = "ok"
        except psycopg.Error as exc:
            w.rollback()
            out["got"] = exc.sqlstate or query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
            if info is not None:
                info["detail"] = exc.diag.message_detail

    try:
        rw.execute("BEGIN")
        rw.execute(r_sql or _rewrite_of("pgcolumnar", verb, t))
        xid = str(rw.execute("SELECT txid_current() % (2^32)::bigint").fetchone()[0])
        th = threading.Thread(target=run)
        th.start()
        if custom:  # a writer that meets a committed key need not wait for R: let it finish, or block
            for _ in range(300):
                th.join(0.1)
                if not th.is_alive() or _one(
                        dsn, f"SELECT ({rw.info.backend_pid} = ANY (pg_blocking_pids({w.info.backend_pid})))::int") == "1":
                    break
            rw.execute(fin)
            th.join(60)
            return out.get("got", "writer did not finish") + "|" + _rowk(dsn, t, 7)
        waited = False
        for _ in range(300):
            if xid and _one(dsn, f"SELECT ({rw.info.backend_pid} = ANY (pg_blocking_pids({w.info.backend_pid})))::int") == "1":
                waited = True
                break
            time.sleep(0.1)
        waits.append(waited)
        rw.execute(fin)
        th.join(60)
        return out.get("got", "writer did not finish") + "|" + _rowk(dsn, t, 7)
    finally:
        rw.close()
        w.close()


def _open_rewrite(dsn, r):
    """An UPDATE that reaches a row while the rewrite is still open (#2446)."""
    waits = []
    for verb in ("compact", "recluster"):
        for iso in ("READ COMMITTED", "REPEATABLE READ"):
            t = f"or{verb[0]}_{iso.split()[0].lower()}"
            r[("open", verb, iso, "COMMIT")] = _oprw(dsn, waits, iso, verb, "COMMIT", t + "_c")
            r[("open", verb, iso, "ROLLBACK")] = _oprw(dsn, waits, iso, verb, "ROLLBACK", t + "_r")
    for iso in ("READ COMMITTED", "REPEATABLE READ"):
        t = f"ord_{iso.split()[0].lower()}"
        r[("open dup", iso)] = (_oprw(dsn, waits, iso, "compact", "COMMIT", t, f"UPDATE {t} SET id = 200 WHERE id = 7",
                                      f"INSERT INTO {t} VALUES (200, 0)") + "|" + _rowk(dsn, t, 200)
                                + "|retry:" + _sqlstate_of(dsn, f"UPDATE {t} SET id = 200 WHERE id = 7"))
    _open_rewrite_more(dsn, waits, r)
    r["open waits"] = f"{sum(1 for x in waits if x)}/{len(waits)}"


def _deferrable(t, when):
    return (f"DROP TABLE {t}; CREATE TABLE {t} (id int PRIMARY KEY DEFERRABLE INITIALLY {when}, v int) USING pgcolumnar;"
            f" INSERT INTO {t} SELECT g, g FROM generate_series(1, 100) g; DELETE FROM {t} WHERE id > 60;")


def _two_partitions(t, cols="id int PRIMARY KEY, v int", vals="g, g"):
    """Rows 1-100 in {t}_a and 1001-1100 in {t}_b, each with its last 40 deleted."""
    return (f"DROP TABLE {t}; CREATE TABLE {t} ({cols}) PARTITION BY RANGE (id);"
            f" CREATE TABLE {t}_a PARTITION OF {t} FOR VALUES FROM (1) TO (1000) USING pgcolumnar;"
            f" CREATE TABLE {t}_b PARTITION OF {t} FOR VALUES FROM (1000) TO (2000) USING pgcolumnar;"
            f" INSERT INTO {t} SELECT {vals} FROM generate_series(1, 100) g;"
            f" INSERT INTO {t} SELECT {vals} FROM generate_series(1001, 1100) g;"
            f" DELETE FROM {t} WHERE id % 1000 > 60;")


def _open_rewrite_more(dsn, waits, r):
    """#2446's design review: deferrable unique constraints, a foreign key, a partition move,
    the moved second key and a TRUNCATE in the same transaction."""
    for iso in ("READ COMMITTED", "REPEATABLE READ"):
        t = f"ori_{iso.split()[0].lower()}"
        r[("open deferrable immediate", iso)] = (
            _oprw(dsn, waits, iso, "compact", "COMMIT", t, f"UPDATE {t} SET v = v + 1 WHERE id IN (7, 8)",
                  _deferrable(t, "IMMEDIATE")) + "|" + _rowk(dsn, t, 8))
    r["open deferrable deferred"] = (
        _oprw(dsn, waits, "READ COMMITTED", "compact", "COMMIT", "ord_def", "UPDATE ord_def SET v = v + 1 WHERE id IN (7, 8)",
              _deferrable("ord_def", "DEFERRED")) + "|" + _rowk(dsn, "ord_def", 8))

    # The foreign key's check runs on the insert half of a partition move, after an AFTER
    # INSERT trigger that sorts before it has waited for R to commit. The trigger spins in
    # plpgsql simple expressions: a PERFORM's executor end would flush the delete and raise
    # 40001 before the foreign key check, hiding a hook in tuple_satisfies_snapshot.
    info = {}
    got = _oprw(dsn, waits, "READ COMMITTED", "compact", "COMMIT", "orf", "UPDATE orf SET id = 1500 WHERE id = 7",
                "CREATE TABLE orf_p (pid int PRIMARY KEY); INSERT INTO orf_p VALUES (1); "
                + _two_partitions("orf", "id int PRIMARY KEY, v int, pid int REFERENCES orf_p", "g, g, 1")
                + " CREATE FUNCTION orf_wait() RETURNS trigger LANGUAGE plpgsql AS $f$"
                  " BEGIN WHILE NOT pg_try_advisory_xact_lock_shared(2447) LOOP END LOOP; RETURN NULL; END $f$;"
                  ' CREATE TRIGGER "A_wait" AFTER INSERT ON orf FOR EACH ROW EXECUTE FUNCTION orf_wait();',
                "SELECT pg_advisory_xact_lock(2447); " + _rewrite_of("pgcolumnar", "compact", "orf_a") + "; "
                + _rewrite_of("pgcolumnar", "compact", "orf_b"), info)
    r["open fk"] = f"{got}|{0 if info.get('detail') is None else 1}|{_rowk(dsn, 'orf', 1500)}"

    for iso in ("READ COMMITTED", "REPEATABLE READ"):
        t = f"orp_{iso.split()[0].lower()}"
        r[("open move", iso)] = (
            _oprw(dsn, waits, iso, "compact", "COMMIT", t, f"UPDATE {t} SET id = 1007 WHERE id = 7", _two_partitions(t),
                  _rewrite_of("pgcolumnar", "compact", f"{t}_a") + "; " + _rewrite_of("pgcolumnar", "compact", f"{t}_b"))
            + "|" + _rowk(dsn, t, 1007))
    # The same move with a BEFORE INSERT trigger on the destination that catches an error:
    # its EXCEPTION block rolls back a subtransaction between the move's delete and its
    # insert, which must not forget the pending move whose delete it didn't undo.
    for iso in ("READ COMMITTED", "REPEATABLE READ"):
        t = f"orx_{iso.split()[0].lower()}"
        r[("open move catch", iso)] = (
            _oprw(dsn, waits, iso, "compact", "COMMIT", t, f"UPDATE {t} SET id = 1007 WHERE id = 7",
                  _two_partitions(t)
                  + f" CREATE FUNCTION {t}_catch() RETURNS trigger LANGUAGE plpgsql AS $f$"
                    " BEGIN BEGIN PERFORM 1 / 0; EXCEPTION WHEN division_by_zero THEN NULL; END; RETURN NEW; END $f$;"
                    f" CREATE TRIGGER catch BEFORE INSERT ON {t}_b FOR EACH ROW EXECUTE FUNCTION {t}_catch();",
                  _rewrite_of("pgcolumnar", "compact", f"{t}_a") + "; " + _rewrite_of("pgcolumnar", "compact", f"{t}_b"))
            + "|" + _rowk(dsn, t, 1007))
    for iso in ("READ COMMITTED", "REPEATABLE READ"):
        t = f"orm_{iso.split()[0].lower()}"
        r[("open second key", iso)] = (
            _oprw(dsn, waits, iso, "compact", "COMMIT", t, f"UPDATE {t} SET id = 50 WHERE id = 7") + "|" + _rowk(dsn, t, 50))

    # TRUNCATE gives the table a new storage, which numbers its rows from 1 again: the
    # duplicate lands on the row number of the UPDATE's new version. No rewrite runs.
    _fresh(dsn, "ort", "pgcolumnar")
    r["truncate dup"] = _txn_of(dsn, [
        "BEGIN",
        "DO $$ DECLARE c tid; n bigint; BEGIN"
        " UPDATE ort SET v = v + 1 WHERE id = 7;"
        " SELECT ctid INTO c FROM ort WHERE id = 7;"
        " n := (c::text::point)[0]::bigint * 291 + (c::text::point)[1]::bigint - 1;"
        " IF pgcolumnar.row_tid(n) <> c THEN RAISE EXCEPTION 'row number of % not found', c USING ERRCODE = 'XX000'; END IF;"
        " TRUNCATE ort;"
        " INSERT INTO ort SELECT g, g FROM generate_series(1, n - 1) g UNION ALL SELECT 1, 0;"
        " END $$",
        "COMMIT"]) + "|" + _rowk(dsn, "ort", 7)

    # The memo set lives in the transaction's memory: a session's next transaction starts its own.
    _fresh(dsn, "orx", "pgcolumnar")
    r["next transaction"] = "|".join([_txn_of(dsn, [
        "BEGIN", "UPDATE orx SET v = v + 1 WHERE id = 7", "COMMIT",
        "BEGIN", "UPDATE orx SET v = v + 1 WHERE id = 8", "COMMIT",
        "UPDATE orx SET v = v + 1 WHERE id IN (9, 10)"]),
        _rowk(dsn, "orx", 7), _rowk(dsn, "orx", 8), _rowk(dsn, "orx", 10)])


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
        _moved_writes(dsn, r)
        _open_rewrite(dsn, r)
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


# ---- an UPDATE or DELETE of a row a concurrent rewrite moved (#2441) -----------------------

def test_compact_rewrite_moved_row_seven(mr, expect):
    expect.text(mr["upd moved"], "moved",
                "premise (#2441): compact_rewrite moved row 7 of the unique-indexed table to a new row number")


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE"])
def test_update_of_a_moved_row_with_a_unique_index_fails_40001(mr, expect, iso):
    if iso == "READ COMMITTED":  # #2425 M: it follows the rewrite's map, as heap follows t_ctid
        expect.text(mr[("upd", iso)], "ok|1:8",
                    "READ COMMITTED: an UPDATE of a row a concurrent compact_rewrite moved updates the moved row, as on heap, on a table with a unique index")
        return
    expect.text(mr[("upd", iso)], "40001|1:7",
                f"{iso}: an UPDATE of a row a concurrent compact_rewrite moved fails with 40001, not 23505, on a table with a unique index")


def test_update_of_a_row_recluster_moved_with_a_unique_index_fails_40001(mr, expect):
    expect.text(mr["upd recluster"], "40001|1:7",
                "REPEATABLE READ: an UPDATE of a row a concurrent recluster moved fails with 40001, not 23505, on a table with a unique index")


def test_delete_of_a_moved_row_with_a_unique_index_fails_40001(mr, expect):
    expect.text(mr["del unique"], "40001|1:7",
                "REPEATABLE READ: a DELETE of a row a concurrent compact_rewrite moved fails with 40001 on a table with a unique index")


def test_update_of_a_moved_row_with_a_non_unique_index_fails_40001(mr, expect):
    expect.text(mr["upd plain"], "40001|1:7",
                "REPEATABLE READ: an UPDATE of a row a concurrent compact_rewrite moved fails with 40001 on a table with a non-unique index")


def test_update_moving_a_moved_row_to_another_partition_fails_40001(mr, expect):
    expect.text(mr["upd partition"], "40001|1/7",
                "REPEATABLE READ: an UPDATE moving a row a concurrent compact_rewrite moved to another partition fails with 40001")


def test_update_with_no_rewrite_while_it_waited_commits(mr, expect):
    expect.text(mr["upd no rewrite"], "ok|1:8",
                "REPEATABLE READ: with no rewrite while it waited, an UPDATE on a table with a unique index commits")


def test_every_racing_writer_waited_at_its_gate(mr, expect):
    expect.text(mr["gate waits"], "8/8",
                "premise (#2441): each racing writer above waited at its gate, inside its statement, while the other session ran")


def test_update_of_a_row_inserted_the_statement_before_commits(mr, expect):
    expect.text(mr["own insert"], "ok|1:2",
                "an UPDATE of a row its own transaction inserted in the statement before commits on a table with a unique index")


def test_second_update_of_one_row_commits(mr, expect):
    expect.text(mr["own twice"], "ok|1:9",
                "a second UPDATE of one row in one transaction commits on a table with a unique index")


def test_update_of_a_row_its_own_rewrite_moved_commits(mr, expect):
    expect.text(mr["own rewrite"], "ok|1:8",
                "an UPDATE of a row its own transaction's compact_rewrite moved commits on a table with a unique index")


def test_trigger_update_reaches_its_row_through_an_index_scan(mr, expect):
    expect.text(mr["trigger plan"], "1",
                "premise (#2441): under the trigger function's settings, its UPDATE reaches the row through an index scan")


def test_trigger_update_of_its_buffered_new_row_commits(mr, expect):
    expect.text(mr["own trigger"], "ok|1:1001",
                "an AFTER INSERT trigger's UPDATE of its own new row, still buffered, commits on a table with a unique index")


def test_update_of_a_row_from_a_released_savepoint_commits(mr, expect):
    expect.text(mr["own savepoint"], "ok|1:2",
                "an UPDATE of a row inserted under a released savepoint commits on a table with a unique index")


def test_update_after_a_committed_rewrite_updates_the_moved_row(mr, expect):
    expect.text(mr["after commit"], "ok|1:8",
                "READ COMMITTED: an UPDATE that starts after a concurrent compact_rewrite committed updates the moved row")


# ---- an UPDATE that reaches a row while the rewrite is still open (#2446) ------------------

OPEN_VERBS = [("compact", "compact_rewrite"), ("recluster", "recluster")]


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ"])
@pytest.mark.parametrize("verb,vn", OPEN_VERBS)
def test_update_racing_an_open_rewrite_fails_40001_once_it_commits(mr, expect, verb, vn, iso):
    if iso == "READ COMMITTED":  # #2425 M
        expect.text(mr[("open", verb, iso, "COMMIT")], "ok|1:8",
                    f"READ COMMITTED: an UPDATE that reaches a row while a concurrent {vn} is still open updates the moved row once the rewrite commits, as on heap, on a table with a unique index")
        return
    expect.text(mr[("open", verb, iso, "COMMIT")], "40001|1:7",
                f"{iso}: an UPDATE that reaches a row while a concurrent {vn} is still open fails with 40001, not 23505, once the rewrite commits, on a table with a unique index")


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ"])
@pytest.mark.parametrize("verb,vn", OPEN_VERBS)
def test_update_waiting_on_an_open_rewrite_commits_once_it_rolls_back(mr, expect, verb, vn, iso):
    expect.text(mr[("open", verb, iso, "ROLLBACK")], "ok|1:8",
                f"{iso}: an UPDATE that waited on a still-open {vn} commits once the rewrite rolls back, on a table with a unique index")


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ"])
def test_genuine_duplicate_during_an_open_rewrite_waits_for_it(mr, expect, iso):
    if iso == "READ COMMITTED":  # #2425 M: it follows the rewrite's map, as heap follows t_ctid
        expect.text(mr[("open dup", iso)], "23505|1:7|1:0|retry:23505",
                    "READ COMMITTED: an UPDATE that sets row 7's key to a key a committed transaction inserted fails with 23505 once a concurrent compact_rewrite that moved row 7 commits, as on heap")
        return
    expect.text(mr[("open dup", iso)], "40001|1:7|1:0|retry:23505",
                f"{iso}: an UPDATE that sets row 7's key to a key a committed transaction inserted fails with 40001 while a concurrent compact_rewrite is open, and with 23505 on retry once the rewrite commits")


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ"])
def test_two_row_update_racing_an_open_rewrite_fails_40001_under_a_deferrable_immediate_unique(mr, expect, iso):
    if iso == "READ COMMITTED":  # #2425 M: it follows the rewrite's map, as heap follows t_ctid
        expect.text(mr[("open deferrable immediate", iso)], "ok|1:8|1:9",
                    "READ COMMITTED: a two-row UPDATE whose rows a still-open compact_rewrite moved updates the moved rows once the rewrite commits, not 23505, under a DEFERRABLE INITIALLY IMMEDIATE unique constraint")
        return
    expect.text(mr[("open deferrable immediate", iso)], "40001|1:7|1:8",
                f"{iso}: a two-row UPDATE whose rows a still-open compact_rewrite moved fails with 40001, not 23505, once the rewrite commits, under a DEFERRABLE INITIALLY IMMEDIATE unique constraint")


def test_two_row_update_racing_an_open_rewrite_fails_40001_under_a_deferred_unique(mr, expect):
    expect.text(mr["open deferrable deferred"], "ok|1:8|1:9",
                "READ COMMITTED: a two-row UPDATE whose rows a still-open compact_rewrite moved updates the moved rows once the rewrite commits, not 23505, under a DEFERRABLE INITIALLY DEFERRED unique constraint")


def test_foreign_key_check_does_not_raise_for_a_row_an_open_rewrite_moved(mr, expect):
    expect.text(mr["open fk"], "ok||0|1:7",
                "READ COMMITTED: an UPDATE moving a referencing row whose group a still-open compact_rewrite moved follows the moved row once the rewrite commits, and the foreign key check passes")


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ"])
def test_partition_move_racing_an_open_rewrite_fails_40001(mr, expect, iso):
    if iso == "READ COMMITTED":  # #2425 M: it follows the rewrite's map, as heap follows t_ctid
        expect.text(mr[("open move", iso)], "23505|1:7|1:1007",
                    "READ COMMITTED: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 23505 on the moved destination key once the rewrite commits, as on heap")
        return
    expect.text(mr[("open move", iso)], "40001|1:7|1:1007",
                f"{iso}: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 40001, not 23505, once the rewrite commits")


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ"])
def test_partition_move_whose_destination_trigger_catches_an_error_fails_40001(mr, expect, iso):
    if iso == "READ COMMITTED":  # #2425 M: it follows the rewrite's map, as heap follows t_ctid
        expect.text(mr[("open move catch", iso)], "23505|1:7|1:1007",
                    "READ COMMITTED: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 23505 on the moved destination key, as on heap, when the destination's BEFORE INSERT trigger catches an error")
        return
    expect.text(mr[("open move catch", iso)], "40001|1:7|1:1007",
                f"{iso}: an UPDATE moving a row to another partition, both rewritten by a still-open compact_rewrite, fails with 40001, not 23505, when the destination's BEFORE INSERT trigger catches an error")


@pytest.mark.parametrize("iso", ["READ COMMITTED", "REPEATABLE READ"])
def test_moved_second_key_fails_40001(mr, expect, iso):
    if iso == "READ COMMITTED":  # #2425 M: it follows the rewrite's map, as heap follows t_ctid
        expect.text(mr[("open second key", iso)], "23505|1:7|1:50",
                    "READ COMMITTED: an UPDATE that sets row 7's key to a key the still-open compact_rewrite also moved fails with 23505 once the rewrite commits, as on heap")
        return
    expect.text(mr[("open second key", iso)], "40001|1:7|1:50",
                f"{iso}: an UPDATE that sets row 7's key to a key the still-open compact_rewrite also moved fails with 40001 once the rewrite commits (accepted, a retry gets 23505)")


def test_duplicate_after_truncate_in_the_same_transaction_fails_23505(mr, expect):
    expect.text(mr["truncate dup"], "23505|1:7",
                "an INSERT of a duplicate key after an UPDATE and a TRUNCATE in the same transaction fails with 23505, its new row on the row number of the UPDATE's new version")


def test_next_transaction_of_a_session_updating_a_unique_table_commits(mr, expect):
    expect.text(mr["next transaction"], "ok|1:8|1:9|1:11",
                "a session's second transaction that updates a row of a table with a unique index commits, as its first did")


def test_every_update_waited_on_the_open_rewrite(mr, expect):
    expect.text(mr["open waits"], "8/8",
                "premise (#2446): each UPDATE above waited for the open rewrite's session before it ended")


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
    expect.text(mr["cost"], "3",
                "DO NOTHING on an unmoved conflicting row reads row_group's index no more than before (3 scans since #2712, 4 before)")
