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
        got = f"ERROR:  {e.diag.message_primary}"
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


# ---- statements that do not rewrite the rows leave xmin alone
def test_set_options_and_rename_keep_xmin(sc, expect):
    dsn = sc["dsn"]
    d0 = _one(dsn, XS.format(t="c"))
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("SELECT pgcolumnar.set_options('c', compression => 'lz4')")
        c.execute("ALTER TABLE c RENAME COLUMN v TO w")
        c.execute("ALTER TABLE c RENAME COLUMN w TO v")
    # the digest's length rides along, so two failed reads cannot compare equal
    expect.text(f"{_one(dsn, XS.format(t='c'))}|{len(d0)}", f"{d0}|32",
                "on columnar, set_options and RENAME COLUMN leave every row's xmin as it was")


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


def test_no_backend_crashed_reading_system_columns(sc, expect):
    log = (sc["cluster"].datadir / "server.log").read_text(errors="replace")
    expect.num(log.count("terminated by signal"), 0,
               "no backend was terminated by a signal while reading system columns")
