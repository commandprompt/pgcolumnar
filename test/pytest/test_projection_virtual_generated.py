"""add_projection refuses a PostgreSQL 18+ VIRTUAL generated column (#2494). The
pytest twin of `test/projection_virtual_generated.sh`, every check by the shell's name.

pgColumnar stores no column data for a virtual generated column (`attgenerated = 'v'`).
A query on the table is right, because the rewriter expands the column into its
expression, but a projection is read directly: add_projection accepted a virtual
column, as a stored column or as the sort key, and the projection held NULL for it in
every row. add_projection now refuses one with 0A000, naming the column, as PostgreSQL
18 refuses an index on one.

The two sort-key arms put the virtual column in `sort_key` and NOT in `columns`, so
only a check of `sort_key` gives 0A000 there; without it the subset check gives 22023.

**SQLSTATE from `exc.sqlstate`, and the message from `diag.message_primary`**, both
typed fields, where the shell parses `VERBOSITY verbose` output.

A declaration naming a virtual column, as a restore from a pre-fix dump leaves it, is
skipped by rebuild_projections() with a WARNING while the others are built, and
drop_projection then removes it.

The repair after a rewrite and the crash reset of an unlogged table build projections
straight from the declarations, without add_projection (#2503). Each now skips such a
declaration with rebuild_projections()'s WARNING, and still builds the good one. The
crash arms stop the server immediately, so they run on a PRIVATE CLUSTER of their own,
as test_unlogged.py does.

STORED generated columns and an ordinary projection on the same table are the controls
on every major. The virtual arms decline as UNSUPPORTED_MAJOR on 15 to 17, each by its
own name.
"""
import pathlib
import shutil
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import QUERY_ERROR, query_error

DB = "pgc_projection_virtual_generated"
HASH = ("SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
        "FROM (SELECT _row::text AS t FROM ({}) _row) _s")


def _msg(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _failed(v):
    return str(v).startswith(QUERY_ERROR)


def _run(dsn, sql):
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.encode(), prepare=False)


def _attempt(dsn, sql):
    """-> (sqlstate, primary message); ("00000", "") when the statement succeeded."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode(), prepare=False)
    except psycopg.Error as exc:
        return exc.sqlstate or "err", exc.diag.message_primary or _msg(exc)
    return "00000", ""


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_msg(exc))
    return query_error(f"no value from {sql}") if row is None or row[0] is None else row[0]


def _counted_hash(dsn, sql):
    n = _value(dsn, f"SELECT count(*) FROM ({sql}) _c")
    h = _value(dsn, HASH.format(sql))
    return query_error(f"no counted hash: {n} / {h}") if _failed(n) or _failed(h) else f"{n}:{h}"


def _rebuild(dsn):
    """-> (sqlstate, returned value, [(WARNING message, its hint), ...]) of one
    rebuild_projections() call. Notices are collected off the connection, typed, and
    copied inside the handler: psycopg's Diagnostic is only valid during the call."""
    notices = []
    state, value = "00000", ""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.add_notice_handler(lambda n: notices.append(
                (n.severity_nonlocalized, n.message_primary, n.message_hint)))
            row = conn.execute("SELECT pgcolumnar.rebuild_projections()").fetchone()
            value = str(row[0]) if row else ""
    except psycopg.Error as exc:
        state = exc.sqlstate or "err"
    warn = [n for n in notices if n[0] == "WARNING"]
    return (state, value or "<none>", [(n[1] or "", n[2] or "") for n in warn])


def _warning_for(warnings, projection):
    """-> (message, hint) of the WARNING naming this projection, or ("", "")."""
    for msg, hint in warnings:
        if f'"{projection}"' in msg:
            return msg, hint
    return "", ""


def _stmt(dsn, sql):
    """-> (sqlstate, first "could not rebuild projection" WARNING's message, its
    SQLSTATE, its hint, every such WARNING as "SQLSTATE|message") of one statement,
    the notices typed and copied in the handler."""
    notices = []
    state = "00000"
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.add_notice_handler(lambda n: notices.append(
                (n.severity_nonlocalized, n.sqlstate, n.message_primary, n.message_hint)))
            conn.execute(sql.encode(), prepare=False)
    except psycopg.Error as exc:
        state = exc.sqlstate or "err"
    warn = [n for n in notices if n[0] == "WARNING"
            and (n[2] or "").startswith("could not rebuild projection")]
    w = warn[0] if warn else ("", "", "", "")
    return state, w[2] or "", w[1] or "", w[3] or "", [f"{n[1]}|{n[2]}" for n in warn]


def _stale_readings(dsn, r, key, out, t, stale, good):
    """The readings test/projection_virtual_generated.sh's stale_checks takes, after
    the statement that ran the path (#2503). OUT is _stmt's result for it. GOOD holds a
    STORED generated column, so a skip of every generated column fails its control."""
    r[f"{key} stays"] = _value(
        dsn, f"SELECT (SELECT count(*) FROM pgcolumnar.projection_declaration "
             f"WHERE rel = '{t}'::regclass AND name = '{stale}') || '/' || "
             f"(SELECT count(*) FROM pgcolumnar.projection "
             f"WHERE storage_id = pgcolumnar.get_storage_id('{t}') AND name = '{stale}')")
    r[f"{key} warn"], r[f"{key} warn state"], r[f"{key} hint"] = out[1], out[2], out[3]
    r[f"{key} good"] = _counted_hash(dsn, f"SELECT r FROM pgcolumnar.read_projection('{t}', '{good}') r")
    r[f"{key} good want"] = _counted_hash(dsn, f"SELECT a || '|' || k || '|' || s AS r FROM {t}")
    r[f"{key} v"] = _counted_hash(dsn, f"SELECT a || '|' || v AS r FROM {t}")
    r[f"{key} v want"] = _counted_hash(dsn, f"SELECT a || '|' || v AS r FROM {t}_heap")
    drop = _attempt(dsn, f"SELECT pgcolumnar.drop_projection('{t}', '{stale}')")[0]
    left = _value(dsn, f"SELECT count(*) FROM pgcolumnar.projection_declaration "
                       f"WHERE rel = '{t}'::regclass AND name = '{stale}'")
    r[f"{key} drop"] = f"{drop}|{left}"


@pytest.fixture(scope="module")
def pvg(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        raw = _value(dsn, "SHOW server_version_num")
        r["major"] = int(raw) // 10000 if str(raw).isdigit() else query_error(f"got [{raw}]")
        virtual = isinstance(r["major"], int) and r["major"] >= 18

        # One table on every major; on 18+ it also carries the virtual column, so
        # the ordinary control runs on the table the refusals were raised against.
        vcol = ", v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL" if virtual else ""
        _run(dsn, f"CREATE TABLE pvg (a int, k int, "
                  f"s bigint GENERATED ALWAYS AS (a * 2) STORED{vcol}) USING pgcolumnar")
        _run(dsn, "INSERT INTO pvg (a, k) SELECT g, g % 5 FROM generate_series(1, 500) g")

        r["ps"] = _attempt(dsn, "SELECT pgcolumnar.add_projection('pvg', 'ps', ARRAY['a','s'], ARRAY['s'])")[0]
        # Rows written after the projection exists reach it through the write path.
        _run(dsn, "INSERT INTO pvg (a, k) SELECT g, g % 5 FROM generate_series(501, 800) g")
        r["ps values"] = _counted_hash(dsn, "SELECT r FROM pgcolumnar.read_projection('pvg', 'ps') r")
        r["ps values want"] = _counted_hash(dsn, "SELECT a || '|' || s AS r FROM pvg")

        if virtual:
            r["premise"] = _value(dsn, "SELECT attgenerated FROM pg_attribute "
                                       "WHERE attrelid = 'pvg'::regclass AND attname = 'v'")
            r["cols"], r["cols msg"] = _attempt(
                dsn, "SELECT pgcolumnar.add_projection('pvg', 'pv_cols', ARRAY['a','v'])")
            r["both"] = _attempt(
                dsn, "SELECT pgcolumnar.add_projection('pvg', 'pv_both', ARRAY['a','v'], ARRAY['v'])")[0]
            r["sort1"] = _attempt(
                dsn, "SELECT pgcolumnar.add_projection('pvg', 'pv_sort1', ARRAY['a','k'], ARRAY['v'])")[0]
            r["sort2"] = _attempt(
                dsn, "SELECT pgcolumnar.add_projection('pvg', 'pv_sort2', ARRAY['a','k'], ARRAY['k','v'])")[0]
            r["left proj"] = _value(dsn, "SELECT count(*) FROM pgcolumnar.projection "
                                         "WHERE storage_id = pgcolumnar.get_storage_id('pvg') "
                                         "AND name LIKE 'pv\\_%'")
            r["left decl"] = _value(dsn, "SELECT count(*) FROM pgcolumnar.projection_declaration "
                                         "WHERE rel = 'pvg'::regclass AND name LIKE 'pv\\_%'")

            # A stale declaration, as a restore from a pre-fix dump leaves it: a
            # build before #2494 recorded a declaration naming a virtual column,
            # and pg_dump carries the declarations (#266) but not the storage.
            # Inserted directly, because that is the state the restore leaves and
            # this build's add_projection can no longer write the stale one.
            # pvr_bad sorts before pvr_good, so the stale ones are met first.
            #
            # pvr_bad has a second stale declaration, pv_sk, whose virtual column is in
            # sort_key only: a skip that looked only at columns would pass it on to
            # add_projection, whose 0A000 aborts the whole rebuild (#2499 review, B2).
            # pv_sk sorts before pv_stale, so it is the first declaration of pvr_bad in
            # the catalog's primary-key order and, inserted first, in heap order too: a
            # drop_projection that removed whichever declaration of the table came
            # first, not the one named, removes it (B3).
            _run(dsn, """
                CREATE TABLE pvr_bad (a int, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL) USING pgcolumnar;
                CREATE TABLE pvr_good (a int, k int) USING pgcolumnar;
                INSERT INTO pvr_bad (a) SELECT g FROM generate_series(1, 200) g;
                INSERT INTO pvr_good SELECT g, g % 7 FROM generate_series(1, 200) g;
                INSERT INTO pgcolumnar.projection_declaration (rel, name, columns, sort_key) VALUES
                    ('pvr_bad', 'pv_sk', ARRAY['a'], ARRAY['v']),
                    ('pvr_bad', 'pv_stale', ARRAY['a','v'], ARRAY['a']),
                    ('pvr_good', 'pr_ok', ARRAY['a','k'], ARRAY['k']);
            """)
            r["stale premise"] = _value(
                dsn, "SELECT (SELECT count(*) FROM pgcolumnar.projection p "
                     "WHERE p.name IN ('pv_stale', 'pr_ok')) || '/' || "
                     "(SELECT count(*) FROM pgcolumnar.projection_declaration d "
                     "WHERE d.name IN ('pv_stale', 'pr_ok'))")
            r["sk premise"] = _value(
                dsn, "SELECT (SELECT count(*) FROM pgcolumnar.projection p WHERE p.name = 'pv_sk') "
                     "|| '|' || ('v' = ANY (d.columns)) || '|' || ('v' = ANY (d.sort_key)) "
                     "FROM pgcolumnar.projection_declaration d WHERE d.name = 'pv_sk'")
            r["rb state"], r["rb value"], warnings = _rebuild(dsn)
            r["rb warn"], r["rb hint"] = _warning_for(warnings, "pv_stale")
            r["rb warn sk"] = _warning_for(warnings, "pv_sk")[0]
            r["rb good"] = _counted_hash(dsn, "SELECT r FROM pgcolumnar.read_projection('pvr_good', 'pr_ok') r")
            r["rb good want"] = _counted_hash(dsn, "SELECT a || '|' || k AS r FROM pvr_good")
            r["rb drop"] = _attempt(dsn, "SELECT pgcolumnar.drop_projection('pvr_bad', 'pv_stale')")[0]
            r["rb left"] = _value(dsn, "SELECT count(*) FROM pgcolumnar.projection_declaration "
                                       "WHERE name = 'pv_stale'")
            r["rb other"] = _value(dsn, "SELECT count(*) FROM pgcolumnar.projection_declaration "
                                        "WHERE rel = 'pvr_bad'::regclass AND name = 'pv_sk'")

            # The same stale declaration, met by the repair after a rewrite, which
            # builds from the declaration without add_projection (#2503). ALTER
            # COLUMN ... TYPE on k is the rewrite; v does not depend on k. pw_stale_sort
            # names v only in its sort key, which rebuild_projections() also skips.
            _run(dsn, """
                CREATE TABLE pvw (a int, k int, s bigint GENERATED ALWAYS AS (a * 2) STORED, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL) USING pgcolumnar;
                CREATE TABLE pvw_heap (a int, k int, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL);
                INSERT INTO pvw (a, k) SELECT g, g % 7 FROM generate_series(1, 200) g;
                INSERT INTO pvw_heap (a, k) SELECT g, g % 7 FROM generate_series(1, 200) g;
                INSERT INTO pgcolumnar.projection_declaration (rel, name, columns, sort_key) VALUES
                    ('pvw', 'pw_stale', ARRAY['a','v'], ARRAY['a']),
                    ('pvw', 'pw_stale_sort', ARRAY['a','k'], ARRAY['v']),
                    ('pvw', 'pw_ok', ARRAY['a','k','s'], ARRAY['k']);
            """)
            r["rw premise"] = _value(
                dsn, "SELECT (SELECT count(*) FROM pgcolumnar.projection p "
                     "WHERE p.name IN ('pw_stale', 'pw_stale_sort', 'pw_ok')) || '/' || "
                     "(SELECT count(*) FROM pgcolumnar.projection_declaration d "
                     "WHERE d.rel = 'pvw'::regclass AND d.name IN ('pw_stale', 'pw_stale_sort', 'pw_ok'))")
            sid0 = _value(dsn, "SELECT pgcolumnar.get_storage_id('pvw')")
            out = _stmt(dsn, "ALTER TABLE pvw ALTER COLUMN k TYPE bigint")
            ktype = _value(dsn, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute "
                                "WHERE attrelid = 'pvw'::regclass AND attname = 'k'")
            sid1 = _value(dsn, "SELECT pgcolumnar.get_storage_id('pvw')")
            # a new storage id is what makes it a rewrite, and the repair's job
            moved = "rewritten" if not _failed(sid0) and not _failed(sid1) and sid0 != sid1 else "same storage"
            r["rw alter"] = f"{out[0]}|{ktype}|{moved}"
            _stale_readings(dsn, r, "rw", out, "pvw", "pw_stale", "pw_ok")
            # add_projection's subset check never records a sort key outside
            # columns, so this pins only that the sort key is checked, as
            # rebuild_projections() checks it. Here alone: on the crash path
            # materialising it raises 22023, which fails the write, and the
            # rewrite catches that in a subtransaction.
            built = _value(
                dsn, "SELECT (SELECT count(*) FROM pgcolumnar.projection_declaration "
                     "WHERE rel = 'pvw'::regclass AND name = 'pw_stale_sort') || '/' || "
                     "(SELECT count(*) FROM pgcolumnar.projection "
                     "WHERE storage_id = pgcolumnar.get_storage_id('pvw') AND name = 'pw_stale_sort')")
            want = '0A000|could not rebuild projection "pw_stale_sort" on public.pvw: column "v" is a virtual generated column'
            r["rw sort"] = f"{built}/{'warned' if want in out[4] else 'not warned'}"

        # After the refusals, so a refusal that left the table in a bad state shows.
        r["po"] = _attempt(dsn, "SELECT pgcolumnar.add_projection('pvg', 'po', ARRAY['a','k'], ARRAY['k'])")[0]
        _run(dsn, "INSERT INTO pvg (a, k) SELECT g, g % 5 FROM generate_series(801, 900) g")
        r["po values"] = _counted_hash(dsn, "SELECT r FROM pgcolumnar.read_projection('pvg', 'po') r")
        r["po values want"] = _counted_hash(dsn, "SELECT a || '|' || k AS r FROM pvg")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_stored_generated_column_is_accepted(pvg, expect):
    expect.text(pvg["ps"], "00000", "stored generated: add_projection accepts a STORED generated column")


def test_stored_generated_projection_holds_the_computed_values(pvg, expect):
    expect.text(pvg["ps values"], pvg["ps values want"],
                "stored generated: the projection holds the computed values")


def test_ordinary_projection_is_accepted(pvg, expect):
    expect.text(pvg["po"], "00000", "ordinary projection: add_projection accepts plain columns")


def test_ordinary_projection_holds_the_tables_values(pvg, expect):
    expect.text(pvg["po values"], pvg["po values want"],
                "ordinary projection: the projection holds the table's values")


VIRTUAL_CHECKS = [
    ("premise: v is a virtual generated column", "premise", "v"),
    ("virtual generated: a virtual column in columns is refused (0A000)", "cols", "0A000"),
    ("virtual generated: the refusal names the column", "cols msg",
     'cannot use virtual generated column "v" in a projection'),
    ("virtual generated: a virtual column in columns and sort_key is refused (0A000)", "both", "0A000"),
    ("virtual generated: a virtual column as the only sort key is refused (0A000)", "sort1", "0A000"),
    ("virtual generated: a virtual column among several sort keys is refused (0A000)", "sort2", "0A000"),
    ("virtual generated: no projection is left after the refusals", "left proj", "0"),
    ("virtual generated: no declaration is left after the refusals", "left decl", "0"),
    ("premise: the stale declaration and the other one are both unbuilt", "stale premise", "0/2"),
    ("premise: the sort-key-only stale declaration names v only in sort_key", "sk premise", "0|false|true"),
    ("stale declaration: rebuild_projections() returns normally", "rb state", "00000"),
    ("stale declaration: rebuild_projections() rebuilds the other declaration", "rb value", "1"),
    ("stale declaration: the other table's projection is rebuilt and readable", "rb good", None),
    ("stale declaration: the WARNING names the table and projection", "rb warn",
     'could not rebuild projection "pv_stale" on public.pvr_bad: column "v" is a virtual generated column'),
    ("stale declaration: the HINT says to drop it with drop_projection", "rb hint",
     "Drop it with pgcolumnar.drop_projection('public.pvr_bad', 'pv_stale')."),
    ("stale declaration: the WARNING names the sort-key-only declaration", "rb warn sk",
     'could not rebuild projection "pv_sk" on public.pvr_bad: column "v" is a virtual generated column'),
    ("stale declaration: drop_projection removes the stale declaration", "rb drop", "00000"),
    ("stale declaration: no declaration is left for it afterwards", "rb left", "0"),
    ("stale declaration: dropping one stale declaration leaves the table's other", "rb other", "1"),
]


@pytest.mark.parametrize("name,key,want", VIRTUAL_CHECKS,
                         ids=[k.replace(" ", "_") for _n, k, _w in VIRTUAL_CHECKS])
def test_virtual_generated_refusal(pvg, expect, name, key, want):
    m = pvg["major"]
    if not isinstance(m, int):
        expect.text(m, "readable", "could not read the server major, so the virtual arms cannot be gated")
        return
    if m < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"VIRTUAL generated columns arrived in PostgreSQL 18; this server is {m}",
                          name=name)
        return
    if want is None:
        want = pvg[key + " want"]
    expect.text(str(pvg[key]), want, name)


REWRITE_CHECKS = [
    ("premise: the rewrite table has two stale declarations and a good one, none built", "rw premise", "0/3"),
    ("premise: the rewriting ALTER TABLE succeeds", "rw alter", "00000|bigint|rewritten"),
    ("rewrite: the stale declaration stays, with no projection built for it", "rw stays", "1/0"),
    ("rewrite: the WARNING names the table, projection and virtual column", "rw warn",
     'could not rebuild projection "pw_stale" on public.pvw: column "v" is a virtual generated column'),
    ("rewrite: the WARNING is SQLSTATE 0A000", "rw warn state", "0A000"),
    ("rewrite: the HINT says to drop it with drop_projection", "rw hint",
     "Drop it with pgcolumnar.drop_projection('public.pvw', 'pw_stale')."),
    ("rewrite control: the good declaration is rebuilt and holds the table's rows", "rw good", None),
    ("rewrite control: a query of v gives the heap answer", "rw v", None),
    ("rewrite control: drop_projection removes the stale declaration", "rw drop", "00000|0"),
    ("rewrite: a declaration with v only in its sort key is skipped with the WARNING too", "rw sort", "1/0/warned"),
]
CRASH_CHECKS = [
    ("premise: before the crash the stale declaration is unbuilt and the good one built", "cr premise", "0/1/1"),
    ("premise: the crash reset emptied the unlogged table", "cr empty", "0"),
    ("premise: the first write after the crash succeeds", "cr write", "00000"),
    ("crash reset: the stale declaration stays, with no projection built for it", "cr stays", "1/0"),
    ("crash reset: the WARNING names the table, projection and virtual column", "cr warn",
     'could not rebuild projection "pu_stale" on public.pvu: column "v" is a virtual generated column'),
    ("crash reset: the WARNING is SQLSTATE 0A000", "cr warn state", "0A000"),
    ("crash reset: the HINT says to drop it with drop_projection", "cr hint",
     "Drop it with pgcolumnar.drop_projection('public.pvu', 'pu_stale')."),
    ("crash reset control: the good declaration is rebuilt and holds the table's rows", "cr good", None),
    ("crash reset control: a query of v gives the heap answer", "cr v", None),
    ("crash reset control: drop_projection removes the stale declaration", "cr drop", "00000|0"),
]


def _gated(r, expect, name, key, want):
    m = r["major"]
    if not isinstance(m, int):
        expect.text(m, "readable", "could not read the server major, so the virtual arms cannot be gated")
        return
    if m < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"VIRTUAL generated columns arrived in PostgreSQL 18; this server is {m}",
                          name=name)
        return
    if want is None:
        want = r[key + " want"]
    expect.text(str(r[key]), want, name)


@pytest.mark.parametrize("name,key,want", REWRITE_CHECKS,
                         ids=[k.replace(" ", "_") for _n, k, _w in REWRITE_CHECKS])
def test_rewrite_skips_a_virtual_declaration(pvg, expect, name, key, want):
    _gated(pvg, expect, name, key, want)


def _restart_immediate(cluster):
    """pg_ctl stop -m immediate, then start, then wait until it answers, as
    test_unlogged.py's _restart does: core resets every unlogged table on the way up."""
    from pgc_cluster import _asroot

    _asroot(["pg_ctl", "-D", str(cluster.datadir), "-m", "immediate", "-w", "stop"],
            cluster.bindir, cluster.datadir, check=False)
    cluster._started = False
    cluster.start()
    for _ in range(60):
        if _value(cluster.dsn(), "SELECT 1") == 1:
            break
        time.sleep(0.5)


@pytest.fixture(scope="module")
def pvu(pgc_cluster):
    """The crash reset of an unlogged table (#2105) records every declared projection
    on the table's first write, straight from the declaration (#2503). PRIVATE
    CLUSTER: the arm stops the server immediately."""
    from pgc_cluster import Cluster, pick_port

    raw = _value(pgc_cluster.dsn(), "SHOW server_version_num")
    r = {"major": int(raw) // 10000 if str(raw).isdigit() else query_error(f"got [{raw}]")}
    if not (isinstance(r["major"], int) and r["major"] >= 18):
        yield r
        return
    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-pvu-"))
    work.chmod(0o777)
    (work / "data").mkdir()
    pri = Cluster(pgc_cluster.pg_config, "pvu", work / "data", pick_port(6))
    try:
        pri.initdb()
        pri.start()
        dsn = pri.dsn()
        _run(dsn, "CREATE EXTENSION pgcolumnar")
        # The good projection is built with add_projection before the crash, as a
        # user would have it; the stale one is inserted, as a restore leaves it.
        _run(dsn, """
            CREATE UNLOGGED TABLE pvu (a int, k int, s bigint GENERATED ALWAYS AS (a * 2) STORED, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL) USING pgcolumnar;
            CREATE TABLE pvu_heap (a int, k int, v bigint GENERATED ALWAYS AS (a * 3) VIRTUAL);
            INSERT INTO pvu (a, k) SELECT g, g % 7 FROM generate_series(1, 200) g;
            SELECT pgcolumnar.add_projection('pvu', 'pu_ok', ARRAY['a','k','s'], ARRAY['k']);
            INSERT INTO pgcolumnar.projection_declaration (rel, name, columns, sort_key) VALUES
                ('pvu', 'pu_stale', ARRAY['a','v'], ARRAY['a']);
        """)
        r["cr premise"] = _value(
            dsn, "SELECT (SELECT count(*) FROM pgcolumnar.projection p "
                 "WHERE p.storage_id = pgcolumnar.get_storage_id('pvu') AND p.name = 'pu_stale') || '/' || "
                 "(SELECT count(*) FROM pgcolumnar.projection_declaration d "
                 "WHERE d.rel = 'pvu'::regclass AND d.name = 'pu_stale') || '/' || "
                 "(SELECT count(*) FROM pgcolumnar.projection p "
                 "WHERE p.storage_id = pgcolumnar.get_storage_id('pvu') AND p.name = 'pu_ok')")
        _restart_immediate(pri)
        r["cr empty"] = _value(dsn, "SELECT count(*) FROM pvu")
        out = _stmt(dsn, "INSERT INTO pvu (a, k) SELECT g, g % 7 FROM generate_series(1, 150) g")
        _run(dsn, "INSERT INTO pvu_heap (a, k) SELECT g, g % 7 FROM generate_series(1, 150) g")
        r["cr write"] = out[0]
        _stale_readings(dsn, r, "cr", out, "pvu", "pu_stale", "pu_ok")
        yield r
    finally:
        pri.stop()
        shutil.rmtree(work, ignore_errors=True)


@pytest.mark.parametrize("name,key,want", CRASH_CHECKS,
                         ids=[k.replace(" ", "_") for _n, k, _w in CRASH_CHECKS])
def test_crash_reset_skips_a_virtual_declaration(pvu, expect, name, key, want):
    _gated(pvu, expect, name, key, want)
