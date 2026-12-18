"""xmin, xmax, cmin and cmax on a columnar table (#2101): the pytest twin of
`test/system_columns.sh`, with the same check names.

Reading any of the four failed with 0A000 "cannot retrieve a system column in
this context": the scan slot inherited getsysattr from the virtual slot.

Columnar stores no transaction id per row. Each statement flushes row groups of
its own, and no transaction appends to another's group, so the xmin of a group's
pgcolumnar.row_group row is the id of the transaction that wrote every row in it.
That is the xmin a columnar row reports; xmax, cmin and cmax are 0.

The oracle is heap: every write goes to a heap table h and a columnar table c in
the same transaction, so heap's xmin for an id is the xmin columnar must report.
"""
import functools

import psycopg
import pytest
from pgc_vacuity import query_error

DB = "sc_py"

SHAPE = {
    "custom": ["SET LOCAL pgcolumnar.enable_custom_scan = on"],
    "lm_on": ["SET LOCAL pgcolumnar.enable_custom_scan = on", "SET LOCAL pgcolumnar.enable_late_materialization = on"],
    "lm_off": ["SET LOCAL pgcolumnar.enable_custom_scan = on", "SET LOCAL pgcolumnar.enable_late_materialization = off"],
    "seq": ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_indexscan = off",
            "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_indexonlyscan = off"],
    "index": ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
              "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_indexonlyscan = off"],
    "bitmap": ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
               "SET LOCAL enable_indexscan = off", "SET LOCAL enable_indexonlyscan = off"],
}
NODE = {"custom": "Custom Scan (PgColumnarScan)", "lm_on": "Custom Scan (PgColumnarScan)",
        "lm_off": "Custom Scan (PgColumnarScan)", "seq": "Seq Scan", "index": "Index Scan",
        "bitmap": "Bitmap Heap Scan"}
SHAPES = ["custom", "lm_on", "lm_off", "seq", "index", "bitmap"]
FILTER_SHAPES = ["custom", "lm_on", "lm_off", "seq"]
XS = "SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM {t} WHERE id > 0"
XQ = "SELECT id, xmin FROM {t} WHERE id > 0"


def _one(dsn, sql):
    """-> the first column of sql's first row as text, or "" on an error, as the
    shell's q gives."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            row = c.execute(sql).fetchone()
        if row is None or row[0] is None:
            return ""
        v = row[0]
        return "t" if v is True else "f" if v is False else str(v)
    except psycopg.Error:
        return ""


def _shaped(dsn, shape, sql):
    """-> sql's first row under shape's settings, or "error:SQLSTATE"."""
    try:
        with psycopg.connect(dsn) as c:
            for s in SHAPE[shape]:
                c.execute(s)
            rows = c.execute(sql).fetchall()
            c.commit()
        if not rows or rows[0][0] is None:
            return ""
        return str(rows[0][0])
    except psycopg.Error as e:
        return f"error:{e.sqlstate}"


def _plan_of(dsn, t, shape, sql):
    import re
    try:
        with psycopg.connect(dsn) as c:
            for s in SHAPE[shape]:
                c.execute(s)
            plan = "\n".join(r[0] for r in c.execute("EXPLAIN (COSTS OFF) " + sql))
            c.rollback()
    except psycopg.Error:
        return ""
    m = re.search(r"(Custom Scan \(PgColumnarScan\)|Seq Scan|Index Only Scan|Index Scan|Bitmap Heap Scan)"
                  r"( using [a-z_]+)? on " + t + r"\b", plan)
    return m.group(1) if m else ""


def _guarded(dsn, t, ident, xmin):
    return _one(dsn, f"WITH u AS (UPDATE {t} SET v = 0 WHERE id = {ident} AND xmin = '{xmin}' RETURNING 1) "
                     "SELECT count(*) FROM u")


@pytest.fixture(scope="module")
def sc(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    dsn = pgc_cluster.dsn(dbname=DB)
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute("CREATE TABLE h (id int, v int) USING heap")
            c.execute("CREATE TABLE c (id int, v int) USING pgcolumnar")
            c.execute("SELECT pgcolumnar.set_options('c', stripe_row_limit => 1000)")
        # three transactions: 1000 rows, 1000 rows, and three single-row statements
        with psycopg.connect(dsn) as c:
            for t in ("h", "c"):
                c.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 1000) g")
            c.commit()
            for t in ("h", "c"):
                c.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1001, 2000) g")
            c.commit()
            for i in (2001, 2002, 2003):
                for t in ("h", "c"):
                    c.execute(f"INSERT INTO {t} VALUES ({i}, {i})")
            c.commit()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE INDEX h_id ON h (id)")
            c.execute("CREATE INDEX c_id ON c (id)")
            c.execute("ANALYZE h")
            c.execute("ANALYZE c")
        yield {"cluster": pgc_cluster, "dsn": dsn, "x1500": _one(dsn, "SELECT xmin FROM h WHERE id = 1500")}
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_heap_has_three_xmins(sc, expect):
    expect.text(_one(sc["dsn"], "SELECT count(DISTINCT xmin::text) FROM h"), "3",
                "premise: heap's rows carry three xmins, one for each writing transaction")


def test_heap_statements_of_one_transaction_share_an_xmin(sc, expect):
    expect.text(_one(sc["dsn"], "SELECT count(DISTINCT xmin::text) FROM h WHERE id > 2000"), "1",
                "premise: heap's three single-row statements of one transaction share one xmin")


# ---- each scan path: every row's xmin is heap's for the same id
@pytest.mark.parametrize("shape", SHAPES)
def test_plan_of_the_read(sc, expect, shape):
    expect.text(_plan_of(sc["dsn"], "c", shape, XQ.format(t="c")), NODE[shape],
                f"premise: the {shape} read of c is: {NODE[shape]}")


@pytest.mark.parametrize("shape", SHAPES)
def test_xmin_is_heaps(sc, expect, shape):
    expect.text(_shaped(sc["dsn"], shape, XS.format(t="c")), _shaped(sc["dsn"], "seq", XS.format(t="h")),
                f"on columnar, {shape}, every row's xmin is the xmin heap gives the same id")


@pytest.mark.parametrize("shape", SHAPES)
def test_xmax_cmin_cmax_are_0(sc, expect, shape):
    expect.text(_shaped(sc["dsn"], shape,
                        "SELECT string_agg(DISTINCT xmax || '/' || cmin || '/' || cmax, ',') FROM c WHERE id > 0"),
                "0/0/0", f"on columnar, {shape}, xmax, cmin and cmax are 0 on every row")


@pytest.mark.parametrize("shape", FILTER_SHAPES)
def test_filter_on_xmin(sc, expect, shape):
    expect.text(_shaped(sc["dsn"], shape, f"SELECT count(*) FROM c WHERE xmin = '{sc['x1500']}'"), "1000",
                f"on columnar, {shape}, a filter on xmin finds exactly the 1000 rows of the second transaction")


def test_heap_filter_on_xmin(sc, expect):
    expect.text(_one(sc["dsn"], f"SELECT count(*) FROM h WHERE xmin = '{sc['x1500']}'"), "1000",
                "premise: on heap, a filter on xmin finds exactly the 1000 rows of the second transaction")


def test_aggregate_over_xmin(sc, expect):
    expect.text(_one(sc["dsn"], "SELECT count(DISTINCT xmin::text) FROM c"), "3",
                "on columnar, an aggregate over xmin through the default plan counts the three transactions")


# ---- UPDATE writes a new version: its xmin is the updater's
@functools.lru_cache(maxsize=None)
def _after_noop_update(dsn):
    before = _one(dsn, "SELECT xmin FROM c WHERE id = 5")
    with psycopg.connect(dsn) as c:
        c.execute("UPDATE h SET v = v WHERE id = 5")
        c.execute("UPDATE c SET v = v WHERE id = 5")
        c.commit()
    heap = _one(dsn, "SELECT xmin::text <> (SELECT xmin::text FROM h WHERE id = 6) FROM h WHERE id = 5")
    col = (_one(dsn, "SELECT (SELECT xmin::text FROM c WHERE id = 5) = (SELECT xmin::text FROM h WHERE id = 5)")
           + "|" + _one(dsn, f"SELECT xmin::text <> '{before}' FROM c WHERE id = 5"))
    return heap, col


def test_heap_noop_update_gives_a_new_xmin(sc, expect):
    expect.text(_after_noop_update(sc["dsn"])[0], "t",
                "premise: on heap, an UPDATE that changes no value still gives the row a new xmin")


def test_columnar_noop_update_gives_the_updaters_xmin(sc, expect):
    expect.text(_after_noop_update(sc["dsn"])[1], "t|t",
                "on columnar, an UPDATE that changes no value gives the row the updater's xmin, as heap does")


def test_own_uncommitted_row(sc, expect):
    try:
        with psycopg.connect(sc["dsn"]) as c:
            c.execute("INSERT INTO h VALUES (3001, 3001)")
            c.execute("INSERT INTO c VALUES (3001, 3001)")
            v = c.execute("SELECT (SELECT xmin::text FROM c WHERE id = 3001) = "
                          "(SELECT xmin::text FROM h WHERE id = 3001)").fetchone()[0]
            c.rollback()
        got = "t" if v else "f"
    except psycopg.Error as e:
        got = query_error(e.diag.message_primary or "")
    expect.text(got, "t", "on columnar, a row read in the transaction that wrote it carries that transaction's xmin")


# ---- optimistic concurrency, as an ORM does it
@functools.lru_cache(maxsize=None)
def _optimistic(dsn, t):
    x7 = _one(dsn, f"SELECT xmin FROM {t} WHERE id = 7")
    x8 = _one(dsn, f"SELECT xmin FROM {t} WHERE id = 8")
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"UPDATE {t} SET v = v + 1 WHERE id = 7")
    return _guarded(dsn, t, 7, x7), _guarded(dsn, t, 8, x8)


@pytest.mark.parametrize("t", ["h", "c"])
def test_guard_after_another_update(sc, expect, t):
    expect.text(_optimistic(sc["dsn"], t)[0], "0",
                f"on {t}, an UPDATE guarded by the xmin read before another transaction updated the row changes nothing")


@pytest.mark.parametrize("t", ["h", "c"])
def test_guard_on_an_unchanged_row(sc, expect, t):
    expect.text(_optimistic(sc["dsn"], t)[1], "1",
                f"on {t}, an UPDATE guarded by the xmin of a row nobody changed since changes it")


# ---- subtransactions: a row written in a savepoint carries the subtransaction's xid
SUB = "SELECT string_agg(id || ':' || xmin, ',' ORDER BY id) FROM {t} WHERE id BETWEEN 4001 AND 4005"


@functools.lru_cache(maxsize=None)
def _savepoints(dsn):
    with psycopg.connect(dsn) as c:	# one transaction
        for t in ("h", "c"):
            c.execute(f"INSERT INTO {t} VALUES (4001, 4001)")
        c.execute("SAVEPOINT s")
        for t in ("h", "c"):
            c.execute(f"INSERT INTO {t} VALUES (4002, 4002)")
        c.execute("RELEASE s")
        c.execute("SAVEPOINT t")
        for t in ("h", "c"):
            c.execute(f"INSERT INTO {t} VALUES (4003, 4003)")
        c.execute("ROLLBACK TO t")
        for t in ("h", "c"):
            c.execute(f"INSERT INTO {t} VALUES (4004, 4004)")
        c.execute("SAVEPOINT u")
        for t in ("h", "c"):
            c.execute(f"INSERT INTO {t} VALUES (4005, 4005)")
        c.execute("RELEASE u")
        c.commit()
    return True


def test_heap_savepoints_carry_four_xmins(sc, expect):
    _savepoints(sc["dsn"])
    # ROLLBACK TO leaves its savepoint open, so 4004 is written in a new subtransaction of t
    expect.text(_one(sc["dsn"], "SELECT count(DISTINCT xmin::text) FROM h WHERE id BETWEEN 4001 AND 4005"), "4",
                "premise: on heap, the four rows written at the top, in s, in t after ROLLBACK TO, and in u carry four xmins")


def test_rolled_back_savepoint_row_is_gone(sc, expect):
    _savepoints(sc["dsn"])
    got = f"{_one(sc['dsn'], 'SELECT count(*) FROM h WHERE id = 4003')}|{_one(sc['dsn'], 'SELECT count(*) FROM c WHERE id = 4003')}"
    expect.text(got, "0|0", "premise: on heap and on columnar, the row of a rolled-back savepoint is gone")


def test_savepoint_rows_carry_the_subtransactions_xmin(sc, expect):
    _savepoints(sc["dsn"])
    expect.text(_one(sc["dsn"], SUB.format(t="c")), _one(sc["dsn"], SUB.format(t="h")),
                "on columnar, rows written in released savepoints carry each subtransaction's xmin, as heap's do")


# ---- parallel_copy and import_parquet: the caller's xid, as heap's COPY and INSERT
@pytest.fixture(scope="module")
def files_dir(tmp_path_factory):
    return tmp_path_factory.mktemp("sc_files")


@functools.lru_cache(maxsize=None)
def _loads(dsn, d):
    csv = f"{d}/sc_pc.csv"
    with open(csv, "w") as fh:
        fh.write("".join(f"{i},{i}\n" for i in range(5001, 7001)))
    groups = "SELECT count(DISTINCT xmin::text) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('c')"
    g0 = int(_one(dsn, groups))
    # parallel_copy commits on its own: the caller rolls back, and the rows stay
    with psycopg.connect(dsn) as c:
        caller = str(c.execute("SELECT txid_current()").fetchone()[0])
        c.execute(f"SELECT pgcolumnar.parallel_copy('c', '{csv}', 4, false, 'csv')")
        c.rollback()
    g1 = int(_one(dsn, groups))
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE sc_src (id int, v int) USING pgcolumnar")
        c.execute("INSERT INTO sc_src SELECT g, g FROM generate_series(8001, 8100) g")
        c.execute(f"SELECT pgcolumnar.export_parquet('sc_src', '{d}/sc_src.parquet')")
    with psycopg.connect(dsn) as c:
        c.execute("INSERT INTO h SELECT g, g FROM generate_series(8001, 8100) g")
        c.execute(f"SELECT pgcolumnar.import_parquet('c', '{d}/sc_src.parquet')")
        c.commit()
    return "t" if g1 - g0 > 1 else "f", caller


XD = "SELECT string_agg(DISTINCT xmin::text, ',') FROM {t} WHERE id BETWEEN {lo} AND {hi}"


def test_parallel_copy_premise(sc, files_dir, expect):
    more, caller = _loads(sc["dsn"], str(files_dir))
    got = (f"{_one(sc['dsn'], 'SELECT count(*) FROM c WHERE id BETWEEN 5001 AND 7000')}|{more}|"
           f"{_one(sc['dsn'], f'SELECT pg_xact_status({caller!r}::xid8)')}")
    expect.text(got, "2000|t|aborted",
                "premise: parallel_copy's 2000 rows outlive the caller's ROLLBACK, loaded through more than one worker transaction")


def test_parallel_copy_rows_carry_the_workers_xmins(sc, files_dir, expect):
    _, caller = _loads(sc["dsn"], str(files_dir))
    got = _one(sc["dsn"], "SELECT bool_and(pg_xact_status(xmin::text::xid8) = 'committed') || '|' || "
                          f"bool_or(xmin::text = '{caller}') FROM c WHERE id BETWEEN 5001 AND 7000")
    expect.text(got, "true|false",
                "on columnar, rows loaded by parallel_copy carry the xmins of the worker transactions that committed them, never the aborted caller's")


def test_import_parquet_premise(sc, files_dir, expect):
    _loads(sc["dsn"], str(files_dir))
    expect.text(_one(sc["dsn"], "SELECT count(*) FROM c WHERE id BETWEEN 8001 AND 8100"), "100",
                "premise: import_parquet loaded 100 rows into columnar")


def test_import_parquet_rows_carry_the_callers_xmin(sc, files_dir, expect):
    _loads(sc["dsn"], str(files_dir))
    expect.text(_one(sc["dsn"], XD.format(t="c", lo=8001, hi=8100)), _one(sc["dsn"], XD.format(t="h", lo=8001, hi=8100)),
                "on columnar, rows loaded by import_parquet carry the xmin of the transaction that called it, as heap's INSERT rows do")


@functools.lru_cache(maxsize=None)
def _more_loads(dsn, d):
    """import_arrow, and parallel_copy with dedup (#403) plus its skipped repeat."""
    _loads(dsn, d)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"SELECT pgcolumnar.export_arrow('sc_src', '{d}/sc_src.arrow')")
        c.execute("CREATE TABLE ca (id int, v int) USING pgcolumnar")
        c.execute("CREATE TABLE cd (id int, v int) USING pgcolumnar")
    with psycopg.connect(dsn) as c:
        c.execute("INSERT INTO h SELECT g + 2000, g FROM generate_series(8001, 8100) g")
        c.execute(f"SELECT pgcolumnar.import_arrow('ca', '{d}/sc_src.arrow')")
        c.commit()
    csv = f"{d}/sc_pd.csv"
    with open(csv, "w") as fh:
        fh.write("".join(f"{i},{i}\n" for i in range(1, 2001)))
    with psycopg.connect(dsn) as c:
        caller = str(c.execute("SELECT txid_current()").fetchone()[0])
        c.execute(f"SELECT pgcolumnar.parallel_copy('cd', '{csv}', 4, true, 'csv')")
        c.rollback()
    before = _one(dsn, "SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM cd")
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"SELECT pgcolumnar.parallel_copy('cd', '{csv}', 4, true, 'csv')")
    except psycopg.Error:
        pass    # the shell ignores the repeat's outcome too; the arm reads the rows
    return caller, before


def test_import_arrow_premise(sc, files_dir, expect):
    _more_loads(sc["dsn"], str(files_dir))
    expect.text(_one(sc["dsn"], "SELECT count(*) FROM ca"), "100",
                "premise: import_arrow loaded 100 rows into columnar")


def test_import_arrow_rows_carry_the_callers_xmin(sc, files_dir, expect):
    _more_loads(sc["dsn"], str(files_dir))
    expect.text(_one(sc["dsn"], "SELECT string_agg(DISTINCT xmin::text, ',') FROM ca"),
                _one(sc["dsn"], XD.format(t="h", lo=10001, hi=10100)),
                "on columnar, rows loaded by import_arrow carry the xmin of the transaction that called it, as heap's INSERT rows do")


def test_parallel_copy_dedup_premise(sc, files_dir, expect):
    caller, _ = _more_loads(sc["dsn"], str(files_dir))
    groups = ("SELECT count(DISTINCT xmin::text) > 1 FROM pgcolumnar.row_group "
              "WHERE storage_id = pgcolumnar.get_storage_id('cd')")
    got = (f"{_one(sc['dsn'], 'SELECT count(*) FROM cd')}|{_one(sc['dsn'], groups)}|"
           f"{_one(sc['dsn'], f'SELECT pg_xact_status({caller!r}::xid8)')}")
    expect.text(got, "2000|t|aborted",
                "premise: parallel_copy with dedup loaded 2000 rows through more than one worker transaction, and the caller aborted")


def test_parallel_copy_dedup_rows_carry_the_workers_xmins(sc, files_dir, expect):
    caller, _ = _more_loads(sc["dsn"], str(files_dir))
    got = _one(sc["dsn"], "SELECT bool_and(pg_xact_status(xmin::text::xid8) = 'committed') || '|' || "
                          f"bool_or(xmin::text = '{caller}') FROM cd")
    expect.text(got, "true|false",
                "on columnar, rows loaded by parallel_copy with dedup carry the xmins of committed worker transactions, never the aborted caller's")


def test_parallel_copy_dedup_repeat_changes_no_xmin(sc, files_dir, expect):
    _, before = _more_loads(sc["dsn"], str(files_dir))
    expect.text(_one(sc["dsn"], "SELECT count(*) || '|' || md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM cd"),
                f"2000|{before}",
                "on columnar, a repeat parallel_copy with dedup of the same file changes no row's xmin")


# ---- statements that do not rewrite the rows leave xmin alone
def test_set_options_and_rename_keep_xmin(sc, expect):
    dsn = sc["dsn"]
    d0 = _one(dsn, XS.format(t="c"))
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("SELECT pgcolumnar.set_options('c', compression => 'lz4')")
        c.execute("ALTER TABLE c RENAME COLUMN v TO w")
        c.execute("ALTER TABLE c RENAME COLUMN w TO v")
        # the catalog itself rewritten: heap's VACUUM FULL keeps a tuple's xmin
        c.execute("VACUUM FULL pgcolumnar.row_group")
    # the digest's length rides along, so two failed reads cannot compare equal
    expect.text(f"{_one(dsn, XS.format(t='c'))}|{len(d0)}", f"{d0}|32",
                "on columnar, set_options, RENAME COLUMN and a VACUUM FULL of pgcolumnar.row_group leave every row's xmin as it was")


# ---- A1: the group lookup uses the scan's snapshot
@functools.lru_cache(maxsize=None)
def _repeatable_read(dsn):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("DELETE FROM h WHERE id = 3")
        c.execute("DELETE FROM c WHERE id = 3")
    d1 = d2 = other = None
    with psycopg.connect(dsn) as a:
        a.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        try:
            d1 = a.execute(XS.format(t="c")).fetchone()[0]
        except psycopg.Error as e:
            d1 = f"error:{e.sqlstate}"
            a.rollback()
            a.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            a.execute("SELECT 1")
        with psycopg.connect(dsn, autocommit=True) as b:
            try:
                n = b.execute("SELECT pgcolumnar.compact_rewrite('c', 0.0)").fetchone()[0]
                other = "rewrote" if n and n > 0 else str(n)
            except psycopg.Error as e:
                other = e.sqlstate
        try:
            d2 = a.execute(XS.format(t="c")).fetchone()[0]
        except psycopg.Error as e:
            d2 = f"error:{e.sqlstate}"
        a.rollback()
    same = "same" if d1 == d2 and isinstance(d1, str) and len(d1) == 32 else f"{d1}|{d2}"
    return other, same


def test_repeatable_read_premise(sc, expect):
    expect.text(_repeatable_read(sc["dsn"])[0], "rewrote",
                "premise: another session's compact_rewrite rewrote groups of c while the reader's transaction was open")


def test_repeatable_read_keeps_its_xmin(sc, expect):
    expect.text(_repeatable_read(sc["dsn"])[1], "same",
                "on columnar, a REPEATABLE READ reader reads the same xmin before and after another session's compact_rewrite commits")


def test_cursor_open_refuses_the_rewrite_and_keeps_xmin(sc, expect):
    _repeatable_read(sc["dsn"])
    state, vals = "", []
    try:
        with psycopg.connect(sc["dsn"]) as c:
            c.execute("DECLARE x CURSOR FOR SELECT id, xmin FROM c WHERE id = 10")
            vals += [f"{r[0]}|{r[1]}" for r in c.execute("FETCH 1 FROM x").fetchall()]
            c.execute("SAVEPOINT p")
            try:
                c.execute("SELECT pgcolumnar.compact_rewrite('c', 0.0)")
            except psycopg.Error as e:
                state = e.sqlstate
            c.execute("ROLLBACK TO p")
            vals += [f"{r[0]}|{r[1]}" for r in c.execute("SELECT id, xmin FROM c WHERE id = 10").fetchall()]
            c.commit()
    except psycopg.Error as e:
        state = state or e.sqlstate
    expect.text(f"{state}|{len(set(vals))}|{len(vals)}", "55006|1|2",
                "on columnar, with a cursor open in the transaction, compact_rewrite is refused (55006) and the row's xmin read again is unchanged")


# ---- a rewrite that merges groups from several transactions: the newest source
@functools.lru_cache(maxsize=None)
def _merged(dsn):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE mh (id int) USING heap")
        c.execute("CREATE TABLE mc (id int) USING pgcolumnar")
    for i in (1, 2, 3):
        with psycopg.connect(dsn) as c:
            c.execute(f"INSERT INTO mh VALUES ({i})")
            c.execute(f"INSERT INTO mc VALUES ({i})")
            c.commit()
    n = _one(dsn, "SELECT pgcolumnar.recluster('mc', 'id')")
    groups = _one(dsn, "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('mc')")
    return f"{n}|{groups}"


def test_recluster_merges_three_groups(sc, expect):
    expect.text(_merged(sc["dsn"]), "3|1",
                "premise: recluster merges mc's three groups, each from its own transaction, into one")


def test_merged_group_reports_the_newest_xmin(sc, expect):
    _merged(sc["dsn"])
    expect.text(_one(sc["dsn"], "SELECT string_agg(DISTINCT xmin::text, ',') FROM mc"),
                _one(sc["dsn"], "SELECT xmin FROM mh WHERE id = 3"),
                "on columnar, after recluster merged three transactions' groups, every row reports the newest of their xmins")


# ---- A4: xmax after a row lock (#2095, section 6a)
def _lastrow(dsn, sql):
    """The last row's first column of a script, as psql's last line, or the first SQLSTATE."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            last = ""
            for st in [s for s in sql.split(";") if s.strip()]:
                cur = c.execute(st)
                if cur.description is not None:
                    rows = cur.fetchall()
                    if rows:
                        last = "" if rows[-1][0] is None else str(rows[-1][0])
            return last
    except psycopg.Error as e:
        return e.sqlstate


@pytest.fixture(scope="module")
def su(sc):
    with psycopg.connect(sc["dsn"], autocommit=True) as c:
        c.execute("CREATE TABLE su (id int PRIMARY KEY, v int) USING pgcolumnar")
        c.execute("INSERT INTO su VALUES (1, 1)")
        c.execute("CREATE TABLE suh (id int PRIMARY KEY, v int)")
        c.execute("INSERT INTO suh VALUES (1, 1)")
    return {}


def _xmax_pair(sc, su, key, sql):
    if key not in su:
        su[key] = f"heap={_lastrow(sc['dsn'], sql.replace('%s', 'suh'))} columnar={_lastrow(sc['dsn'], sql.replace('%s', 'su'))}"
    return su[key]


def test_xmax_upsert(sc, su, expect):
    expect.text(_xmax_pair(sc, su, "ups", "WITH r AS (INSERT INTO %s VALUES (1, 2), (5, 5) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, (xmax = 0) AS ins) SELECT string_agg(id || ':' || ins, ',' ORDER BY id) FROM r"),
                "heap=1:false,5:true columnar=1:false,5:true",
                "on columnar, ON CONFLICT DO UPDATE RETURNING (xmax = 0) gives heap's answer: false for the updated row, true for the inserted row")


def test_xmax_for_update_then_update(sc, su, expect):
    expect.text(_xmax_pair(sc, su, "fup", "BEGIN; SELECT id FROM %s WHERE id = 1 FOR UPDATE; WITH r AS (UPDATE %s SET v = 7 WHERE id = 1 RETURNING xmax) SELECT (xmax = pg_current_xact_id()::xid)::text FROM r; COMMIT"),
                "heap=true columnar=true",
                "on columnar, FOR UPDATE then UPDATE of the row in one transaction returns this transaction's xid as the new version's xmax, as on heap")


def test_xmax_plain_update(sc, su, expect):
    expect.text(_xmax_pair(sc, su, "pln", "WITH r AS (UPDATE %s SET v = 8 WHERE id = 1 RETURNING xmax) SELECT xmax FROM r"),
                "heap=0 columnar=0",
                "on columnar, a plain UPDATE returns xmax 0 for the new version, as on heap")


def test_xmax_scan_of_a_locked_row(sc, su, expect):
    expect.text(_xmax_pair(sc, su, "scn", "BEGIN; SELECT id FROM %s WHERE id = 1 FOR UPDATE; SELECT (xmax = pg_current_xact_id()::xid)::text FROM %s WHERE id = 1; COMMIT"),
                "heap=true columnar=false",
                "documented: in the transaction that locked it FOR UPDATE, a columnar row reads xmax 0, where heap reads the locker's xid")


# ---- a whole-table rewrite: xmin becomes the rewriter's (documented)
@functools.lru_cache(maxsize=None)
def _rewrite(dsn):
    x9 = _one(dsn, "SELECT xmin FROM c WHERE id = 9")
    xh9 = _one(dsn, "SELECT xmin FROM h WHERE id = 9")
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("VACUUM FULL h")
    heap = (_one(dsn, "SELECT xmin FROM h WHERE id = 9"), xh9)
    with psycopg.connect(dsn) as c:
        c.execute("SELECT pgcolumnar.vacuum('c')")
        rw = str(c.execute("SELECT txid_current() % 4294967296").fetchone()[0])
        c.commit()
    return heap, rw, _one(dsn, "SELECT string_agg(DISTINCT xmin::text, ',') FROM c"), _guarded(dsn, "c", 9, x9)


def test_heap_vacuum_full_keeps_xmin(sc, expect):
    got, want = _rewrite(sc["dsn"])[0]
    expect.text(got, want, "premise: on heap, VACUUM FULL keeps a row's xmin")


def test_columnar_vacuum_gives_the_rewriters_xmin(sc, expect):
    _, rw, got, _ = _rewrite(sc["dsn"])
    expect.text(got, rw, "on columnar, after pgcolumnar.vacuum, every row's xmin is the rewriting transaction's")


def test_columnar_vacuum_guard_changes_nothing(sc, expect):
    expect.text(_rewrite(sc["dsn"])[3], "0",
                "on columnar, after pgcolumnar.vacuum, an UPDATE guarded by the xmin read before it changes nothing")


# ---- every rewrite verb, as docs/limitations.md lists it
REWRITER = "the rewriting transaction's xmin"
NEWEST = "the newest xmin among the rows merged into its group"
VERB_CASES = [
    ("pgcolumnar.vacuum", "SELECT pgcolumnar.vacuum('@')", "rewriter", REWRITER),
    ("vacuum_sorted", "SELECT pgcolumnar.vacuum_sorted('@', 'k')", "rewriter", REWRITER),
    ("cluster", "SELECT pgcolumnar.cluster('@', 'k')", "rewriter", REWRITER),
    ("cluster_hilbert", "SELECT pgcolumnar.cluster_hilbert('@', 'k', 'id')", "rewriter", REWRITER),
    ("CLUSTER", "CLUSTER @ USING @_id", "rewriter", REWRITER),
    ("VACUUM FULL", "VACUUM FULL @", "rewriter", REWRITER),
    ("recluster", "SELECT pgcolumnar.recluster('@', 'k')", "newest", NEWEST),
    ("recluster_hilbert", "SELECT pgcolumnar.recluster_hilbert('@', 'k', 'id')", "newest", NEWEST),
    ("merge_small_groups", "SELECT pgcolumnar.merge_small_groups('@')", "newest", NEWEST),
    ("compact_rewrite", "SELECT pgcolumnar.compact_rewrite('@', 0.0)", "own", "its own xmin, its group rewritten alone"),
]
VERB_IDS = [v[0].replace(" ", "_").replace(".", "_") for v in VERB_CASES]


@functools.lru_cache(maxsize=None)
def _verb_case(dsn, vname, sql, interlope=None, table=None):
    """-> (rewrote:<t|f|error:SQLSTATE>, <rewriter|newest|own|other:...|error>, committed
    transactions in VACUUM's txid window). The shell's verb_case.

    VACUUM FULL cannot run in a transaction, so its rewriter is a committed transaction
    between two txid_current() calls. The window is read as a SET: another session can
    commit inside it (the cluster tests share one server), and taking its first
    committed xid read that session's as the rewriter (#2401). interlope, "before" or
    "after", commits another transaction inside the window on that side of the verb,
    so the arms hold the set reading whichever order the other session takes: the
    first committed xid fails "before", the last fails "after"."""
    t = table or "vm_" + vname.lower().replace(" ", "_").replace(".", "_")
    groups = f"SELECT string_agg(group_number::text, ',' ORDER BY group_number) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('{t}')"
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {t}")
        c.execute(f"CREATE TABLE {t} (id int, k int) USING pgcolumnar")
        c.execute(f"CREATE INDEX {t}_id ON {t} (id)")
        c.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        for i in range(3):
            c.execute(f"INSERT INTO {t} SELECT g, g % 7 FROM generate_series({i * 300 + 1}, {i * 300 + 300}) g")
        # compact_rewrite rewrites only groups with deleted rows; merge_small_groups
        # merges only groups without them, so the delete is compact_rewrite's alone
        if "compact_rewrite" in sql:
            c.execute(f"DELETE FROM {t} WHERE id % 10 = 0")
    before = _one(dsn, groups)
    src = _one(dsn, f"SELECT max(xmin::text::bigint) FROM {t}")
    own = _one(dsn, f"SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM {t}")
    stmt = sql.replace("@", t)
    if stmt.startswith("VACUUM"):
        x0 = int(_one(dsn, "SELECT txid_current()"))
        if interlope == "before":
            _one(dsn, "SELECT txid_current()")
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(stmt)
        if interlope == "after":
            _one(dsn, "SELECT txid_current()")
        x1 = int(_one(dsn, "SELECT txid_current()"))
        rw = _one(dsn, f"SELECT string_agg(x::text, ',' ORDER BY x) FROM generate_series({x0 + 1}, {x1 - 1}) x "
                       "WHERE pg_xact_status(x::text::xid8) = 'committed'") or ""
        nwin = len(rw.split(",")) if rw else 0
    else:
        try:
            with psycopg.connect(dsn) as c:
                rw = str(c.execute("SELECT txid_current()").fetchone()[0])
                c.execute(stmt)
                c.commit()
        except psycopg.Error as e:
            return query_error(e.sqlstate or ""), query_error(e.sqlstate or ""), 1
        nwin = 1
    rewrote = "t" if _one(dsn, groups) != before else "f"
    got = _one(dsn, f"""SELECT CASE
      WHEN md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) = '{own}' THEN 'own'
      WHEN count(DISTINCT xmin::text) = 1 AND min(xmin::text) = ANY (string_to_array('{rw}', ',')) THEN 'rewriter'
      WHEN count(DISTINCT xmin::text) = 1 AND min(xmin::text) = '{src}' THEN 'newest'
      ELSE 'other:' || string_agg(DISTINCT xmin::text, ',') END FROM {t}""")
    return f"rewrote:{rewrote}", got, nwin


@pytest.mark.parametrize("vname,sql,want,what", VERB_CASES, ids=VERB_IDS)
def test_rewrite_verb_rewrote(sc, expect, vname, sql, want, what):
    expect.text(_verb_case(sc["dsn"], vname, sql)[0], "rewrote:t",
                f"premise: {vname} rewrote the row groups of its table")


@pytest.mark.parametrize("vname,sql,want,what", VERB_CASES, ids=VERB_IDS)
def test_rewrite_verb_xmin(sc, expect, vname, sql, want, what):
    expect.text(_verb_case(sc["dsn"], vname, sql)[1], want,
                f"on columnar, after {vname}, every row reports {what}")


# VACUUM FULL with another transaction committed inside its window, as a busy server
# gives it, once before the verb and once after: each window then holds two committed
# transactions, and the arms read the rewriter from the set, not the window's first or
# last (#2401).
SIDES = ["before", "after"]


def _busy(dsn, side):
    return _verb_case(dsn, "VACUUM FULL", "VACUUM FULL @", side, f"vm_vacuum_full_busy_{side}")


@pytest.mark.parametrize("side", SIDES)
def test_vacuum_full_busy_window_rewrote(sc, expect, side):
    expect.text(_busy(sc["dsn"], side)[0], "rewrote:t",
                f"premise: VACUUM FULL with another transaction committed {side} it in its window "
                "rewrote the row groups of its table")


@pytest.mark.parametrize("side", SIDES)
def test_vacuum_full_busy_window_holds_two(sc, expect, side):
    n = _busy(sc["dsn"], side)[2]
    expect.text("yes" if n >= 2 else f"no: win:{n}", "yes",
                f"premise: that VACUUM FULL's txid window, another transaction committed {side} it, "
                "holds at least two committed transactions")


@pytest.mark.parametrize("side", SIDES)
def test_vacuum_full_busy_window_xmin(sc, expect, side):
    expect.text(_busy(sc["dsn"], side)[1], "rewriter",
                f"on columnar, after VACUUM FULL with another transaction committed {side} it in its window, "
                "every row reports the rewriting transaction's xmin")


# ---- B1 (OffgridwithJD, review of #2354): RETURNING xmin from INSERT and UPDATE
def _session(dsn, stmts):
    """-> each statement's first value as text, in one transaction; after an error,
    the error text, then "" for each statement the aborted transaction refused."""
    out = []
    with psycopg.connect(dsn) as c:
        for s in stmts:
            try:
                cur = c.execute(s)
                row = cur.fetchone() if cur.description else None
                out.append("" if row is None or row[0] is None else str(row[0]))
            except psycopg.Error as e:
                out.append(query_error(e.diag.message_primary or ""))
                break
        c.rollback() if c.info.transaction_status == psycopg.pq.TransactionStatus.INERROR else c.commit()
    return out + [""] * (len(stmts) - len(out))


@functools.lru_cache(maxsize=None)
def _ret_case(dsn, t, i):
    """The shell's ret_case: the four properties of RETURNING xmin."""
    tx, r1, r2, _, r3, r4, _ = _session(dsn, [
        "SELECT txid_current()",
        f"INSERT INTO {t} VALUES ({i}, 1) RETURNING xmin || '|' || xmax",
        f"UPDATE {t} SET v = 2 WHERE id = {i} RETURNING xmin",
        "SAVEPOINT s",
        f"INSERT INTO {t} VALUES ({i + 1}, 1) RETURNING xmin || '|' || xmax",
        f"UPDATE {t} SET v = 3 WHERE id = {i + 1} RETURNING xmin",
        "RELEASE s"])
    a1 = _one(dsn, f"SELECT xmin FROM {t} WHERE id = {i}")
    a2 = _one(dsn, f"SELECT xmin FROM {t} WHERE id = {i + 1}")
    ins = r3.split("|")[0]
    return "|".join([
        "insert:" + ("ok" if tx and r1 == f"{tx}|0" else f"[{r1}] for txid [{tx}]"),
        "update:" + ("ok" if tx and r2 == tx and r2 == a1 else f"[{r2}] for txid [{tx}], row [{a1}]"),
        "sp-insert:" + ("ok" if r3 and ins != tx and r3.partition("|")[2] == "0" else f"[{r3}] for txid [{tx}]"),
        "sp-update:" + ("ok" if r4 and r4 == ins and r4 == a2 else f"[{r4}], insert [{ins}], row [{a2}]")])


RET_OK = "insert:ok|update:ok|sp-insert:ok|sp-update:ok"


def test_returning_xmin_on_heap_premise(sc, expect):
    expect.text(_ret_case(sc["dsn"], "h", 9101), RET_OK,
                "premise: on heap, INSERT and UPDATE ... RETURNING xmin give the writer's id, a savepoint's own id inside one, and the row's xmin afterwards")


def test_returning_xmin_on_columnar(sc, expect):
    expect.text(_ret_case(sc["dsn"], "c", 9101), RET_OK,
                "on columnar, INSERT and UPDATE ... RETURNING xmin give the writer's id, a savepoint's own id inside one, and the row's xmin afterwards, as on heap")


# ---- B2: an AFTER ROW trigger's first read of xmin for the row its statement wrote
NOCS = "SET LOCAL pgcolumnar.enable_custom_scan = off"


@functools.lru_cache(maxsize=None)
def _trig_setup(dsn):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE tg_log (t text, id int, x text)")
        c.execute("CREATE TABLE tg_h (id int, v int) USING heap")
        c.execute("CREATE TABLE tg_c (id int, v int) USING pgcolumnar")
        c.execute("""CREATE FUNCTION tg_f() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE x text;
BEGIN
  EXECUTE format('SELECT string_agg(xmin::text, '','') FROM %I WHERE id = $1', TG_TABLE_NAME) INTO x USING NEW.id;
  INSERT INTO tg_log VALUES (TG_TABLE_NAME, NEW.id, x);
  RETURN NEW;
END $$""")
        c.execute("CREATE TRIGGER tg_a AFTER INSERT ON tg_h FOR EACH ROW EXECUTE FUNCTION tg_f()")
        c.execute("CREATE TRIGGER tg_a AFTER INSERT ON tg_c FOR EACH ROW EXECUTE FUNCTION tg_f()")
    return True


@functools.lru_cache(maxsize=None)
def _trig_case(dsn, t, i, setting):
    _trig_setup(dsn)
    stmts = ([setting] if setting else []) + ["SELECT txid_current()", f"INSERT INTO {t} VALUES ({i}, 1)"]
    out = _session(dsn, stmts)
    tx = out[-2]
    lg = _one(dsn, f"SELECT x FROM tg_log WHERE t = '{t}' AND id = {i}")
    row = _one(dsn, f"SELECT xmin FROM {t} WHERE id = {i}")
    if tx and lg == tx and row == tx:
        return "logged=txid=row"
    return f"logged [{lg}], txid [{tx}], row [{row}]: {out[-1]}"


def test_trigger_scan_plans_premise(sc, expect):
    _trig_setup(sc["dsn"])
    with psycopg.connect(sc["dsn"], autocommit=True) as c:
        plan = "\n".join(r[0] for r in c.execute("EXPLAIN (COSTS OFF) SELECT xmin FROM tg_c WHERE id = 1"))
        custom = str(plan.count("Custom Scan"))
        c.execute("SET pgcolumnar.enable_custom_scan = off")
        plan = "\n".join(r[0] for r in c.execute("EXPLAIN (COSTS OFF) SELECT xmin FROM tg_c WHERE id = 1"))
        seq = str(plan.count("Seq Scan on tg_c"))
    expect.text(f"{custom}|{seq}", "1|1",
                "premise: the trigger's read of tg_c is a Custom Scan by default and a Seq Scan with the custom scan off")


def test_trigger_first_read_on_heap_premise(sc, expect):
    got = f"{_trig_case(sc['dsn'], 'tg_h', 1, '')}|{_trig_case(sc['dsn'], 'tg_h', 2, NOCS)}"
    expect.text(got, "logged=txid=row|logged=txid=row",
                "premise: on heap, an AFTER ROW trigger's first read of xmin gives the inserting transaction's id, the row's xmin afterwards")


def test_trigger_first_read_on_columnar_custom_scan(sc, expect):
    expect.text(_trig_case(sc["dsn"], "tg_c", 1, ""), "logged=txid=row",
                "on columnar, through the custom scan, an AFTER ROW trigger's first read of xmin for the row its statement wrote gives the inserting transaction's id, as on heap")


def test_trigger_first_read_on_columnar_seq_scan(sc, expect):
    expect.text(_trig_case(sc["dsn"], "tg_c", 2, NOCS), "logged=txid=row",
                "on columnar, through a Seq Scan, an AFTER ROW trigger's first read of xmin for the row its statement wrote gives the inserting transaction's id, as on heap")


# The same read through an Index Scan (OffgridwithJD, review of #2354): the index
# fetch returns the row from the statement's write buffer, which no group holds yet.
# In "exc" mode the read is inside an EXCEPTION block, whose own subtransaction is
# not the writer, which rules out answering the reader's id.
IXOFF = ["SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off",
         "SET LOCAL pgcolumnar.enable_custom_scan = off"]
IXEXC = "SET LOCAL sc.ix_mode = 'exc'"


@functools.lru_cache(maxsize=None)
def _ix_setup(dsn):
    _trig_setup(dsn)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE ix_h (id int PRIMARY KEY, v int) USING heap")
        c.execute("CREATE TABLE ix_c (id int PRIMARY KEY, v int) USING pgcolumnar")
        c.execute("INSERT INTO ix_h SELECT g, g FROM generate_series(1, 100) g")
        c.execute("INSERT INTO ix_c SELECT g, g FROM generate_series(1, 100) g")
        c.execute("""CREATE FUNCTION ix_f() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE x text;
BEGIN
  SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
  SET LOCAL pgcolumnar.enable_custom_scan = off;
  IF current_setting('sc.ix_mode', true) = 'exc' THEN
    BEGIN
      EXECUTE format('SELECT xmin::text FROM %I WHERE id = $1', TG_TABLE_NAME) INTO x USING NEW.id;
    EXCEPTION WHEN others THEN
      x := SQLSTATE;
    END;
  ELSE
    EXECUTE format('SELECT xmin::text FROM %I WHERE id = $1', TG_TABLE_NAME) INTO x USING NEW.id;
  END IF;
  INSERT INTO tg_log VALUES (TG_TABLE_NAME, NEW.id, x);
  RETURN NEW;
END $$""")
        c.execute("CREATE TRIGGER ix_a AFTER INSERT ON ix_h FOR EACH ROW EXECUTE FUNCTION ix_f()")
        c.execute("CREATE TRIGGER ix_a AFTER INSERT ON ix_c FOR EACH ROW EXECUTE FUNCTION ix_f()")
        c.execute("CREATE TRIGGER ix_u AFTER UPDATE ON ix_h FOR EACH ROW EXECUTE FUNCTION ix_f()")
        c.execute("CREATE TRIGGER ix_u AFTER UPDATE ON ix_c FOR EACH ROW EXECUTE FUNCTION ix_f()")
    return True


def test_trigger_index_scan_plan_premise(sc, expect):
    _ix_setup(sc["dsn"])
    with psycopg.connect(sc["dsn"]) as c:
        for s in IXOFF:
            c.execute(s)
        plan = "\n".join(r[0] for r in c.execute("EXPLAIN (COSTS OFF) SELECT xmin FROM ix_c WHERE id = 1"))
        c.rollback()
    expect.text(str(plan.count("Index Scan using ix_c_pkey on ix_c")), "1",
                "premise: with the other scans off, as the trigger sets them, its read of ix_c is an Index Scan on the primary key")


def test_trigger_index_scan_on_heap_premise(sc, expect):
    _ix_setup(sc["dsn"])
    got = f"{_trig_case(sc['dsn'], 'ix_h', 1001, '')}|{_trig_case(sc['dsn'], 'ix_h', 1002, IXEXC)}"
    expect.text(got, "logged=txid=row|logged=txid=row",
                "premise: on heap, an AFTER ROW trigger's first read of xmin through an Index Scan gives the inserting transaction's id, inside an EXCEPTION block too")


def test_trigger_index_scan_on_columnar(sc, expect):
    _ix_setup(sc["dsn"])
    expect.text(_trig_case(sc["dsn"], "ix_c", 1001, ""), "logged=txid=row",
                "on columnar, through an Index Scan, an AFTER ROW trigger's first read of xmin for the row its statement wrote gives the inserting transaction's id, as on heap")


def test_trigger_index_scan_in_exception_block_on_columnar(sc, expect):
    _ix_setup(sc["dsn"])
    expect.text(_trig_case(sc["dsn"], "ix_c", 1002, IXEXC), "logged=txid=row",
                "on columnar, through an Index Scan inside an EXCEPTION block, that read gives the inserting transaction's id, not the block's own, as on heap")


# The cases above assign the transaction's id first (txid_current()), which hid a
# row buffered before its writer had an id. Here nothing does: the first row of a
# savepoint, a COPY row, and the new version of an UPDATE.
@functools.lru_cache(maxsize=None)
def _first_case(dsn, t, i, how):
    _ix_setup(dsn)
    err = ""
    tx = ""
    with psycopg.connect(dsn) as c:
        try:
            if how == "sp":
                c.execute("SAVEPOINT s")
                c.execute(f"INSERT INTO {t} VALUES ({i}, 1)")
                c.execute("RELEASE s")
            elif how == "copy":
                with c.cursor().copy(f"COPY {t} FROM STDIN") as cp:
                    cp.write(f"{i}\t1\n")
            else:
                c.execute(f"UPDATE {t} SET v = -1 WHERE id = {i}")
            tx = str(c.execute("SELECT txid_current()").fetchone()[0])
            c.commit()
        except psycopg.Error as e:
            err = query_error(e.diag.message_primary or "")
            c.rollback()
    lg = _one(dsn, f"SELECT x FROM tg_log WHERE t = '{t}' AND id = {i}")
    row = _one(dsn, f"SELECT xmin FROM {t} WHERE id = {i}")
    if how == "sp" and lg and lg == row and lg != tx:
        return "logged=row, not top"
    if how != "sp" and tx and lg == tx and row == tx:
        return "logged=row=top"
    return f"logged [{lg}], top [{tx}], row [{row}]: {err}"


def test_trigger_index_scan_first_rows_on_heap_premise(sc, expect):
    got = (f"{_first_case(sc['dsn'], 'ix_h', 1003, 'sp')}|{_first_case(sc['dsn'], 'ix_h', 1004, 'copy')}"
           f"|{_first_case(sc['dsn'], 'ix_h', 7, 'upd')}")
    expect.text(got, "logged=row, not top|logged=row=top|logged=row=top",
                "premise: on heap, the trigger's Index Scan read of the first row of a savepoint gives the savepoint's id, and of a COPY row and an UPDATE's new version the transaction's, each the row's later xmin")


def test_trigger_index_scan_first_row_of_savepoint_on_columnar(sc, expect):
    expect.text(_first_case(sc["dsn"], "ix_c", 1003, "sp"), "logged=row, not top",
                "on columnar, the trigger's Index Scan read of the first row a savepoint wrote, before it had an id, gives the savepoint's id, the row's later xmin, as on heap")


def test_trigger_index_scan_copy_row_on_columnar(sc, expect):
    expect.text(_first_case(sc["dsn"], "ix_c", 1004, "copy"), "logged=row=top",
                "on columnar, the trigger's Index Scan read of a row COPY wrote, before the transaction had an id, gives the transaction's id, the row's later xmin, as on heap")


def test_trigger_index_scan_update_new_version_on_columnar(sc, expect):
    expect.text(_first_case(sc["dsn"], "ix_c", 7, "upd"), "logged=row=top",
                "on columnar, an AFTER UPDATE trigger's Index Scan read of the new version, before the transaction had an id, gives the transaction's id, the row's later xmin, as on heap")


# B4 (OffgridwithJD, #2354): a trigger's EXCEPTION block that counts the table
# flushes the writer's buffer under the block, keeping it (#1360). Without the
# writer's id stamped on that group, xmin read the block's id.
KP_SETUP = """
CREATE TABLE kp_log (t text, id int, tag text, x text);
CREATE TABLE kp_h (id int PRIMARY KEY, v int) USING heap;
CREATE TABLE kp_c (id int PRIMARY KEY, v int) USING pgcolumnar;
CREATE FUNCTION kp_f() RETURNS trigger LANGUAGE plpgsql AS $f$
DECLARE n bigint; x text;
BEGIN
  BEGIN
    EXECUTE format('SELECT count(*) FROM %I', TG_TABLE_NAME) INTO n;
    EXECUTE format('SELECT xmin::text FROM %I WHERE id = $1', TG_TABLE_NAME) INTO x USING NEW.id;
    INSERT INTO kp_log VALUES (TG_TABLE_NAME, NEW.id, 'in block', x);
    IF NEW.v < 0 THEN RAISE EXCEPTION 'undo'; END IF;
  EXCEPTION WHEN raise_exception THEN
    INSERT INTO kp_log VALUES (TG_TABLE_NAME, NEW.id, 'in rolled-back block', x);
  END;
  RETURN NEW;
END $f$;
CREATE TRIGGER kp AFTER INSERT ON kp_h FOR EACH ROW EXECUTE FUNCTION kp_f();
CREATE TRIGGER kp AFTER INSERT ON kp_c FOR EACH ROW EXECUTE FUNCTION kp_f();
CREATE TABLE kp_mark (t text, id int);
"""


@functools.lru_cache(maxsize=None)
def _kp_setup(dsn):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(KP_SETUP)
    return True


@functools.lru_cache(maxsize=None)
def _kept_case(dsn, t, i, v):
    _kp_setup(dsn)
    err = ""
    tx = ""
    with psycopg.connect(dsn) as c:
        try:
            c.execute(f"INSERT INTO {t} VALUES ({i}, {v})")
            tx = str(c.execute("SELECT txid_current()").fetchone()[0])
            c.commit()
        except psycopg.Error as e:
            err = query_error(e.diag.message_primary or "")
            c.rollback()
    tag = _one(dsn, f"SELECT tag FROM kp_log WHERE t = '{t}' AND id = {i}")
    x = _one(dsn, f"SELECT x FROM kp_log WHERE t = '{t}' AND id = {i}")
    row = _one(dsn, f"SELECT xmin FROM {t} WHERE id = {i}")
    if tx and x == tx and row == tx:
        return f"{tag}: read=ins, later=ins"
    return f"{tag}: inserting [{tx}], read [{x}], later [{row}]: {err}"


def test_trigger_kept_flush_on_heap_premise(sc, expect):
    got = f"{_kept_case(sc['dsn'], 'kp_h', 1, 1)}|{_kept_case(sc['dsn'], 'kp_h', 2, -1)}"
    expect.text(got, "in block: read=ins, later=ins|in rolled-back block: read=ins, later=ins",
                "premise: on heap, a trigger's EXCEPTION block that counts the table and then reads the row's xmin gives the inserting transaction's id, in a block that commits and in one that rolls back, each the row's later xmin")


def test_trigger_kept_flush_block_commits_on_columnar(sc, expect):
    expect.text(_kept_case(sc["dsn"], "kp_c", 1, 1), "in block: read=ins, later=ins",
                "on columnar, a trigger's EXCEPTION block that counts the table, flushing the writer's buffer under the block, and its read of the row's xmin gives the inserting transaction's id, not the block's, and so does the row's later xmin")


def test_trigger_kept_flush_block_rolls_back_on_columnar(sc, expect):
    expect.text(_kept_case(sc["dsn"], "kp_c", 2, -1), "in rolled-back block: read=ins, later=ins",
                "on columnar, the same read in an EXCEPTION block that then rolls back gives the inserting transaction's id, not the aborted block's, and so does the row's later xmin")


# B5 (OffgridwithJD, #2354): a savepoint writer, so the top transaction's id
# cannot stand in for the writer's. Its id comes from a heap marker row.
@functools.lru_cache(maxsize=None)
def _kept_sp_case(dsn, t, i, v):
    _kp_setup(dsn)
    err = ""
    top = ""
    with psycopg.connect(dsn) as c:
        try:
            c.execute("SAVEPOINT s")
            c.execute(f"INSERT INTO kp_mark VALUES ('{t}', {i})")
            c.execute(f"INSERT INTO {t} VALUES ({i}, {v})")
            c.execute("RELEASE s")
            top = str(c.execute("SELECT txid_current()").fetchone()[0])
            c.commit()
        except psycopg.Error as e:
            err = query_error(e.diag.message_primary or "")
            c.rollback()
    sp = _one(dsn, f"SELECT xmin FROM kp_mark WHERE t = '{t}' AND id = {i}")
    tag = _one(dsn, f"SELECT tag FROM kp_log WHERE t = '{t}' AND id = {i}")
    x = _one(dsn, f"SELECT x FROM kp_log WHERE t = '{t}' AND id = {i}")
    row = _one(dsn, f"SELECT xmin FROM {t} WHERE id = {i}")
    if sp and sp != top and x == sp and row == sp:
        return f"{tag}: read=sp, later=sp, sp not top"
    return f"{tag}: savepoint [{sp}], top [{top}], read [{x}], later [{row}]: {err}"


def test_trigger_kept_flush_savepoint_writer_on_heap_premise(sc, expect):
    got = f"{_kept_sp_case(sc['dsn'], 'kp_h', 3, 1)}|{_kept_sp_case(sc['dsn'], 'kp_h', 4, -1)}"
    expect.text(got, "in block: read=sp, later=sp, sp not top|in rolled-back block: read=sp, later=sp, sp not top",
                "premise: on heap, a savepoint writer's row read in a trigger's EXCEPTION block that counts the table gives the savepoint's id, not the top transaction's, in a block that commits and in one that rolls back, each the row's later xmin")


def test_trigger_kept_flush_savepoint_writer_block_commits_on_columnar(sc, expect):
    expect.text(_kept_sp_case(sc["dsn"], "kp_c", 3, 1), "in block: read=sp, later=sp, sp not top",
                "on columnar, a savepoint writer's row read in a trigger's EXCEPTION block that counts the table, flushing the buffer under the block, gives the savepoint's id, not the top transaction's or the block's, and so does the row's later xmin")


def test_trigger_kept_flush_savepoint_writer_block_rolls_back_on_columnar(sc, expect):
    expect.text(_kept_sp_case(sc["dsn"], "kp_c", 4, -1), "in rolled-back block: read=sp, later=sp, sp not top",
                "on columnar, the same savepoint writer's row read in an EXCEPTION block that then rolls back gives the savepoint's id, not the top transaction's or the aborted block's, and so does the row's later xmin")


# S9 (#2362): with one savepoint, the outermost savepoint below the top
# transaction is the writer, so a stamp that walks up to it passes the arms
# above. Savepoint b inside savepoint a tells them apart: each writes a heap
# marker row, and heap gives b's id, not a's.
@functools.lru_cache(maxsize=None)
def _kp_nest_setup(dsn):
    _kp_setup(dsn)
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE kp_nmark (t text, id int, k text)")
    return True


@functools.lru_cache(maxsize=None)
def _kept_nest_case(dsn, t, i, v):
    _kp_nest_setup(dsn)
    err = ""
    top = ""
    with psycopg.connect(dsn) as c:
        try:
            c.execute("SAVEPOINT a")
            c.execute(f"INSERT INTO kp_nmark VALUES ('{t}', {i}, 'A')")
            c.execute("SAVEPOINT b")
            c.execute(f"INSERT INTO kp_nmark VALUES ('{t}', {i}, 'B')")
            c.execute(f"INSERT INTO {t} VALUES ({i}, {v})")
            c.execute("RELEASE b")
            c.execute("RELEASE a")
            top = str(c.execute("SELECT txid_current()").fetchone()[0])
            c.commit()
        except psycopg.Error as e:
            err = query_error(e.diag.message_primary or "")
            c.rollback()
    a = _one(dsn, f"SELECT xmin FROM kp_nmark WHERE t = '{t}' AND id = {i} AND k = 'A'")
    b = _one(dsn, f"SELECT xmin FROM kp_nmark WHERE t = '{t}' AND id = {i} AND k = 'B'")
    tag = _one(dsn, f"SELECT tag FROM kp_log WHERE t = '{t}' AND id = {i}")
    x = _one(dsn, f"SELECT x FROM kp_log WHERE t = '{t}' AND id = {i}")
    row = _one(dsn, f"SELECT xmin FROM {t} WHERE id = {i}")
    if a and b and top and b != a and a != top and b != top and x == b and row == b:
        return f"{tag}: read=b, later=b, b not a, a not top"
    return f"{tag}: savepoint a [{a}], savepoint b [{b}], top [{top}], read [{x}], later [{row}]: {err}"


def test_trigger_kept_flush_nested_savepoint_writer_on_heap_premise(sc, expect):
    expect.text(_kept_nest_case(sc["dsn"], "kp_h", 5, 1), "in block: read=b, later=b, b not a, a not top",
                "premise: on heap, the row of a writer in savepoint b inside savepoint a, read in a trigger's EXCEPTION block that counts the table, gives b's id, not a's or the top transaction's, and so does the row's later xmin")


def test_trigger_kept_flush_nested_savepoint_writer_block_commits_on_columnar(sc, expect):
    expect.text(_kept_nest_case(sc["dsn"], "kp_c", 5, 1), "in block: read=b, later=b, b not a, a not top",
                "on columnar, the row of a writer in savepoint b inside savepoint a, read in a trigger's EXCEPTION block that counts the table, flushing the buffer under the block, gives b's id, not a's, the top transaction's or the block's, and so does the row's later xmin")


# ---- B3: the scans no other arm reads xmin through
PAR = ["SET pgcolumnar.enable_custom_scan = off", "SET max_parallel_workers_per_gather = 2",
       "SET parallel_setup_cost = 0", "SET parallel_tuple_cost = 0", "SET min_parallel_table_scan_size = 0"]
DIG = "SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM"


@functools.lru_cache(maxsize=None)
def _pp(dsn):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE pp_h (id int, v int) USING heap")
        c.execute("CREATE TABLE pp_c (id int, v int) USING pgcolumnar")
    for i in range(3):
        with psycopg.connect(dsn) as c:
            for t in ("pp_h", "pp_c"):
                c.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series({i * 20000 + 1}, {i * 20000 + 20000}) g")
            c.commit()
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("ANALYZE pp_h")
        c.execute("ANALYZE pp_c")
    return True


def _par(dsn, sql):
    """sql's rows as text under PAR; a failed query is one query_error() row."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            for s in PAR:
                c.execute(s)
            return [str(r[0]) for r in c.execute(sql)]
    except psycopg.Error as e:
        return [query_error(e.diag.message_primary or "")]


def test_parallel_seq_scan_premise(sc, expect):
    _pp(sc["dsn"])
    plan = "\n".join(_par(sc["dsn"], f"EXPLAIN (COSTS OFF) {DIG} pp_c"))
    expect.text(str(plan.count("Parallel Seq Scan on pp_c")), "1",
                "premise: the parallel read of pp_c is a Parallel Seq Scan")


def test_parallel_seq_scan_digest(sc, expect):
    _pp(sc["dsn"])
    expect.text(_par(sc["dsn"], f"{DIG} pp_c")[-1], _one(sc["dsn"], f"{DIG} pp_h"),
                "on columnar, a Parallel Seq Scan gives heap's id:xmin digest")


def test_tablesample_premise(sc, expect):
    _pp(sc["dsn"])
    with psycopg.connect(sc["dsn"], autocommit=True) as c:
        plan = "\n".join(r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) {DIG} pp_c TABLESAMPLE SYSTEM (100)"))
    expect.text(str(plan.count("Sample Scan on pp_c")), "1",
                "premise: TABLESAMPLE SYSTEM (100) on pp_c is a Sample Scan")


def test_tablesample_digest(sc, expect):
    _pp(sc["dsn"])
    expect.text(_one(sc["dsn"], f"{DIG} pp_c TABLESAMPLE SYSTEM (100)"), _one(sc["dsn"], f"{DIG} pp_h"),
                "on columnar, TABLESAMPLE SYSTEM (100) gives heap's id:xmin digest")


@functools.lru_cache(maxsize=None)
def _delete(dsn):
    _pp(dsn)
    tx, dh, dc = _session(dsn, ["SELECT txid_current()",
                                "DELETE FROM pp_h WHERE id = 7 RETURNING xmin || '|' || xmax",
                                "DELETE FROM pp_c WHERE id = 7 RETURNING xmin || '|' || xmax"])
    return tx, dh, dc


def test_delete_returning_on_heap_premise(sc, expect):
    tx, dh, _ = _delete(sc["dsn"])
    expect.text(dh.partition("|")[2], tx,
                "premise: on heap, DELETE ... RETURNING xmax gives the deleting transaction's id")


def test_delete_returning_on_columnar(sc, expect):
    _, dh, dc = _delete(sc["dsn"])
    expect.text(dc, dh.split("|")[0] + "|0",
                "on columnar, DELETE ... RETURNING xmin gives heap's value, and xmax 0 where heap gives the deleter's id")


def test_no_backend_crashed_reading_system_columns(sc, expect):
    log = (sc["cluster"].datadir / "server.log").read_text(errors="replace")
    expect.num(log.count("terminated by signal"), 0,
               "no backend was terminated by a signal while reading system columns")
