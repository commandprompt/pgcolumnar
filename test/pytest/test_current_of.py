"""UPDATE and DELETE ... WHERE CURRENT OF a cursor on a columnar table (#2100): the
pytest twin of `test/current_of.sh`, with the same check names.

They failed with 0A000 "columnar: get latest tid is not supported yet": the
tuple_get_latest_tid callback was unimplemented, and a TID scan for CURRENT OF
calls it. currtid2() failed the same way.

The danger in making it work is the wrong row, not the error. execCurrentOf reads
the cursor's current row from its scan node's scan slot (tts_tid), so each plan
shape runs the same cursor on a heap table h and a columnar table c, and the row
the cursor last returned must be the row that changed, and only it.

A positioned statement follows the row to its newest version, as heap does (#2513):
every UPDATE records a forward pointer (a key UPDATE too since #2425 phase B), and
tuple_get_latest_tid walks them. An online rewrite moves rows without one; that
difference is pinned below.
"""
import functools
import re

import psycopg
import pytest

DB = "co_py"
PEON = "co_peon_py"

SHAPE = {
    "custom": ["SET LOCAL pgcolumnar.enable_custom_scan = on"],
    "lm_on": ["SET LOCAL pgcolumnar.enable_custom_scan = on", "SET LOCAL pgcolumnar.enable_late_materialization = on"],
    "lm_off": ["SET LOCAL pgcolumnar.enable_custom_scan = on", "SET LOCAL pgcolumnar.enable_late_materialization = off"],
    "seq": ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_indexscan = off",
            "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_indexonlyscan = off"],
    "index": ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
              "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_indexonlyscan = off"],
    "ios": ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
            "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_indexscan = off"],
    "bitmap": ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
               "SET LOCAL enable_indexscan = off", "SET LOCAL enable_indexonlyscan = off"],
}
NODE = {"custom": "Custom Scan (PgColumnarScan)", "seq": "Seq Scan", "index": "Index Scan",
        "ios": "Index Only Scan", "bitmap": "Bitmap Heap Scan"}
OPS = {
    "update": ["UPDATE {t} SET v = 'cur' WHERE CURRENT OF x RETURNING id"],
    "delete": ["DELETE FROM {t} WHERE CURRENT OF x RETURNING id"],
    "update2": ["UPDATE {t} SET v = 'cur' WHERE CURRENT OF x RETURNING id",
                "UPDATE {t} SET v = 'cur2' WHERE CURRENT OF x RETURNING id"],
    "updel": ["UPDATE {t} SET v = 'cur' WHERE CURRENT OF x RETURNING id",
              "DELETE FROM {t} WHERE CURRENT OF x RETURNING id"],
}
FORWARD = ["FETCH 1 FROM x;", "FETCH 1500 FROM x;", "FETCH ABSOLUTE 2345 FROM x;"]
BACKWARD = ["FETCH 10 FROM x; FETCH BACKWARD 3 FROM x;", "FETCH LAST FROM x;"]
FORWARD_SHAPES = ["custom", "seq", "index", "ios", "bitmap"]


def _sel(shape):
    if shape == "index":
        return "SELECT id, v FROM @ WHERE id > 0 ORDER BY id"
    if shape == "ios":
        return "SELECT id, id FROM @ WHERE id > 0 ORDER BY id"
    return "SELECT id, v FROM @ WHERE id > 0"


def _restore(dsn, t):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"UPDATE {t} SET v = id::text WHERE v IN ('cur', 'cur2')")
        c.execute(f"INSERT INTO {t} SELECT g, g::text, repeat('x', 20) FROM generate_series(1, 3000) g"
                  f" WHERE NOT EXISTS (SELECT 1 FROM {t} WHERE id = g)")


def _positioned(dsn, t, shape, sel, fetches, op):
    """The shell's positioned: -> "fetched:<last id fetched>|changed:<ids>" or "error:<SQLSTATE>"."""
    sel = sel.replace("@", t)
    scroll = "SCROLL" if re.search(r"BACKWARD|LAST|PRIOR", fetches) else ""
    fetched, changed = None, []
    try:
        with psycopg.connect(dsn) as c:	# one transaction
            for s in SHAPE[shape]:
                c.execute(s)
            c.execute(f"DECLARE x {scroll} CURSOR FOR {sel}")
            for f in [p.strip() for p in fetches.split(";") if p.strip()]:
                cur = c.execute(f)
                if cur.description is not None:
                    for row in cur.fetchall():
                        fetched = row[0]
            for s in OPS[op]:
                changed += [r[0] for r in c.execute(s.format(t=t)).fetchall()]
            c.commit()
        res = f"fetched:{fetched if fetched is not None else 'none'}|changed:{','.join(map(str, changed)) or 'none'}"
    except psycopg.Error as e:
        res = f"error:{e.sqlstate}"
    _restore(dsn, t)
    return res


def _own_row(res):
    m = re.fullmatch(r"fetched:(\d+)\|changed:(\d+)", res)
    return "fetched=changed" if m and m.group(1) == m.group(2) else res


def _plan_of(dsn, t, shape, sel):
    with psycopg.connect(dsn) as c:
        for s in SHAPE[shape]:
            c.execute(s)
        plan = "\n".join(r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) DECLARE x CURSOR FOR {sel.replace('@', t)}"))
        c.rollback()
    m = re.search(r"(Custom Scan \(PgColumnarScan\)|Seq Scan|Index Only Scan|Index Scan|Bitmap Heap Scan)"
                  r"( using [a-z_]+)? on " + t + r"\b", plan)
    return m.group(1) if m else ""


def _sqlstate(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return "ok"
    except psycopg.Error as e:
        return e.sqlstate


def _concurrent(dsn, t, iso="READ COMMITTED", op="update"):
    """The shell's concurrent: another session updates row 77 and commits between
    the FETCH and the positioned UPDATE, or DELETE with op="delete"."""
    stmt = (f"DELETE FROM {t} WHERE CURRENT OF x RETURNING id" if op == "delete"
            else f"UPDATE {t} SET v = 'cur' WHERE CURRENT OF x RETURNING id")
    err, changed = None, []
    try:
        with psycopg.connect(dsn) as a:
            a.execute(f"SET TRANSACTION ISOLATION LEVEL {iso}")
            for s in SHAPE["index"]:
                a.execute(s)
            a.execute(f"DECLARE x CURSOR FOR SELECT id, v FROM {t} WHERE id > 0 ORDER BY id")
            a.execute("FETCH 77 FROM x").fetchall()
            with psycopg.connect(dsn, autocommit=True) as b:
                b.execute(f"UPDATE {t} SET v = 'other' WHERE id = 77")
            changed = [r[0] for r in a.execute(stmt).fetchall()]
            a.commit()
    except psycopg.Error as e:
        err = e.sqlstate
    with psycopg.connect(dsn, autocommit=True) as c:
        rows = c.execute(f"SELECT string_agg(v, ',' ORDER BY v) FROM {t} WHERE id = 77").fetchone()[0]
        c.execute(f"DELETE FROM {t} WHERE id = 77")
        c.execute(f"INSERT INTO {t} VALUES (77, '77', repeat('x', 20))")
    if err:
        return f"error:{err}|rows77:{rows}"
    return f"changed:{','.join(map(str, changed))}|rows77:{rows}"


def _cursor_on(dsn, t, sets, sel, fetches, key):
    """The shell's cursor_on: declare x over sel under sets, run fetches, then UPDATE ...
    WHERE CURRENT OF x, and roll back. -> "fetched:<first column of the last row>|
    changed:<key of each row changed>" or "error:<SQLSTATE>"."""
    fetched, changed = None, []
    try:
        with psycopg.connect(dsn) as c:	# one transaction, rolled back
            for s in sets:
                c.execute(s)
            c.execute(f"DECLARE x CURSOR FOR {sel}")
            for f in [p.strip() for p in fetches.split(";") if p.strip()]:
                cur = c.execute(f)
                if cur.description is not None:
                    for row in cur.fetchall():
                        fetched = row[0]
            changed = [r[0] for r in c.execute(f"UPDATE {t} SET v = 'cur' WHERE CURRENT OF x RETURNING {key}").fetchall()]
            c.rollback()
    except psycopg.Error as e:
        return f"error:{e.sqlstate}"
    return f"fetched:{fetched if fetched is not None else 'none'}|changed:{','.join(map(str, changed)) or 'none'}"


def _cursor_plan(dsn, sets, sel):
    """The cursor's plan, one line per node, joined with spaces."""
    with psycopg.connect(dsn) as c:
        for s in sets:
            c.execute(s)
        plan = " ".join(r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) DECLARE x CURSOR FOR {sel}"))
        c.rollback()
    return plan


def _rewrite_beside(dsn, t, am, iso, other, pre=None):
    """The shell's rewrite_beside: another session runs `other` (lock_timeout 2s)
    between the FETCH of row 7 and the positioned UPDATE, after `pre`, when given,
    as its own transaction.
    -> (other's result: "rewrote", a SQLSTATE, or its value; the rest)."""
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"DROP TABLE IF EXISTS {t}")
        c.execute(f"CREATE TABLE {t} (id int, v text) USING {am}")
        if am == "pgcolumnar":
            c.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        # a deleted row in every group, never row 7, so compact_rewrite has every group to rewrite
        c.execute(f"INSERT INTO {t} SELECT g, g::text FROM generate_series(1, 3000) g")
        c.execute(f"DELETE FROM {t} WHERE id % 10 = 0")
        c.execute(f"ANALYZE {t}")
    err, changed, res = None, [], None
    try:
        with psycopg.connect(dsn) as a:
            a.execute(f"SET TRANSACTION ISOLATION LEVEL {iso}")
            a.execute(f"DECLARE x CURSOR FOR SELECT id, v FROM {t}")
            a.execute("FETCH 7 FROM x").fetchall()
            try:
                with psycopg.connect(dsn, autocommit=True) as b:
                    b.execute("SET lock_timeout = '2s'")
                    if pre is not None:
                        b.execute(pre)
                    cur = b.execute(other)
                    v = cur.fetchone()[0] if cur.description is not None else None
                    res = "rewrote" if isinstance(v, int) and v > 0 else str(v)
            except psycopg.Error as e:
                res = e.sqlstate
            changed = [r[0] for r in a.execute(f"UPDATE {t} SET v = 'cur' WHERE CURRENT OF x RETURNING id").fetchall()]
            a.commit()
    except psycopg.Error as e:
        err = e.sqlstate
    with psycopg.connect(dsn, autocommit=True) as c:
        row7 = c.execute(f"SELECT string_agg(v, ',') FROM {t} WHERE id = 7").fetchone()[0]
    if err:
        return f"other:{res}", f"error:{err}|row7:{row7}"
    return f"other:{res}", f"changed:{','.join(map(str, changed))}|row7:{row7}"


@functools.lru_cache(maxsize=None)
def _rw(dsn, t, am, iso, other, pre=None):
    return _rewrite_beside(dsn, t, am, iso, other, pre)


@functools.lru_cache(maxsize=None)
def _pos(dsn, t, shape, sel, fetches, op):
    return _positioned(dsn, t, shape, sel, fetches, op)


@functools.lru_cache(maxsize=None)
def _conc(dsn, t, iso="READ COMMITTED", op="update"):
    return _concurrent(dsn, t, iso, op)


@functools.lru_cache(maxsize=None)
def _currtid2_after_update(dsn):
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE co_old (t text, old tid)")
        c.execute("INSERT INTO co_old SELECT 'h', ctid FROM h WHERE id = 900")
        c.execute("INSERT INTO co_old SELECT 'c', ctid FROM c WHERE id = 900")
        c.execute("UPDATE h SET v = 'moved' WHERE id = 900")
        c.execute("UPDATE c SET v = 'moved' WHERE id = 900")
        h = c.execute("SELECT currtid2('h', old) = (SELECT ctid FROM h WHERE id = 900) FROM co_old WHERE t = 'h'").fetchone()[0]
        try:
            cc = "t" if c.execute("SELECT currtid2('c', old) = (SELECT ctid FROM c WHERE id = 900) FROM co_old WHERE t = 'c'").fetchone()[0] else "f"
        except psycopg.Error as e:
            cc = f"error:{e.sqlstate}"
        c.execute("UPDATE h SET v = id::text WHERE v = 'moved'")
        c.execute("UPDATE c SET v = id::text WHERE v = 'moved'")
    return ("t" if h else "f"), cc


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            v = c.execute(sql).fetchone()[0]
        return "t" if v is True else "f" if v is False else str(v)
    except psycopg.Error as e:
        return f"error:{e.sqlstate}"


@pytest.fixture(scope="module")
def co(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
        a.execute(f"DROP ROLE IF EXISTS {PEON}")
        a.execute(f"CREATE ROLE {PEON} LOGIN")
    dsn = pgc_cluster.dsn(dbname=DB)
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute("CREATE TABLE h (id int, v text, pad text) USING heap WITH (autovacuum_enabled = off)")
            c.execute("CREATE TABLE c (id int, v text, pad text) USING pgcolumnar")
            c.execute("SELECT pgcolumnar.set_options('c', stripe_row_limit => 1000)")
            for t in ("h", "c"):
                c.execute(f"INSERT INTO {t} SELECT g, g::text, repeat('x', 20) FROM generate_series(1, 3000) g")
                c.execute(f"CREATE INDEX {t}_id ON {t} (id)")
                c.execute(f"ANALYZE {t}")
            c.execute(f"GRANT USAGE ON SCHEMA public TO {PEON}")
        yield {"cluster": pgc_cluster, "dsn": dsn, "peon": f"host=127.0.0.1 port={pgc_cluster.port} user={PEON} dbname={DB}"}
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            a.execute(f"DROP ROLE IF EXISTS {PEON}")


# #2453: an autovacuum of h partway through the file makes its pages all-visible, and the
# index-only cursor then positions on the pruned HOT chain's root: the heap premise fails.
def test_autovacuum_off_on_heap(co, expect):
    with psycopg.connect(co["dsn"], autocommit=True) as c:
        got = c.execute("SELECT coalesce((SELECT option_value FROM pg_options_to_table(reloptions) WHERE option_name = 'autovacuum_enabled'), 'unset') FROM pg_class WHERE oid = 'h'::regclass").fetchone()[0]
    expect.text(got, "off", "premise: autovacuum is off on the heap control h, so only this file's statements change its pages (#2453)")


# ---- the plan shapes, forward: the row the cursor returned is the row that changes
@pytest.mark.parametrize("shape", FORWARD_SHAPES)
def test_plan_over_columnar(co, expect, shape):
    want = NODE[shape]
    expect.text(_plan_of(co["dsn"], "c", shape, _sel(shape)), want, f"premise: the {shape} cursor over columnar is: {want}")


@pytest.mark.parametrize("shape", FORWARD_SHAPES)
def test_plan_over_heap(co, expect, shape):
    want = "Seq Scan" if shape == "custom" else NODE[shape]
    expect.text(_plan_of(co["dsn"], "h", shape, _sel(shape)), want, f"premise: the {shape} cursor over heap is: {want}")


@pytest.mark.parametrize("shape", FORWARD_SHAPES)
@pytest.mark.parametrize("f", FORWARD)
def test_forward_heap(co, expect, shape, f):
    expect.text(_own_row(_pos(co["dsn"], "h", shape, _sel(shape), f, "update")), "fetched=changed",
                f"premise: on heap, {shape}, after '{f}', UPDATE ... WHERE CURRENT OF changes exactly the row last fetched")


@pytest.mark.parametrize("shape", FORWARD_SHAPES)
@pytest.mark.parametrize("f", FORWARD)
def test_forward_columnar(co, expect, shape, f):
    expect.text(_own_row(_pos(co["dsn"], "c", shape, _sel(shape), f, "update")), "fetched=changed",
                f"on columnar, {shape}, after '{f}', UPDATE ... WHERE CURRENT OF changes exactly the row last fetched")


@pytest.mark.parametrize("shape", ["index", "ios"])
@pytest.mark.parametrize("f", FORWARD)
def test_forward_heaps_row(co, expect, shape, f):
    expect.text(_pos(co["dsn"], "c", shape, _sel(shape), f, "update"), _pos(co["dsn"], "h", shape, _sel(shape), f, "update"),
                f"on columnar, {shape}, after '{f}', it is heap's row too")


# ---- the plan shapes, backward
IDX = "SELECT id, v FROM @ WHERE id > 0 ORDER BY id"
ANY = "SELECT id, v FROM @ WHERE id > 0"


@pytest.mark.parametrize("f", BACKWARD)
def test_backward_heap(co, expect, f):
    expect.text(_own_row(_pos(co["dsn"], "h", "index", IDX, f, "update")), "fetched=changed",
                f"premise: on heap, index, after '{f}', UPDATE ... WHERE CURRENT OF changes exactly the row last fetched")


@pytest.mark.parametrize("f", BACKWARD)
def test_backward_columnar_index(co, expect, f):
    expect.text(_pos(co["dsn"], "c", "index", IDX, f, "update"), _pos(co["dsn"], "h", "index", IDX, f, "update"),
                f"on columnar, index, after '{f}', UPDATE ... WHERE CURRENT OF changes heap's row, and only it")


@pytest.mark.parametrize("f", BACKWARD)
def test_backward_custom_scroll(co, expect, f):
    expect.text(_pos(co["dsn"], "c", "custom", ANY, f, "update"), "error:24000",
                f"on columnar, the custom scan under SCROLL, after '{f}', the cursor is not updatable (24000)")


@pytest.mark.parametrize("f", BACKWARD)
def test_backward_seq(co, expect, f):
    expect.text(_pos(co["dsn"], "c", "seq", ANY, f, "update"), "error:0A000",
                f"on columnar, a plain Seq Scan, after '{f}', refuses the backward fetch (0A000)")


def test_no_row_changed_by_the_refused_cursors(co, expect):
    expect.num(int(_value(co["dsn"], "SELECT count(*) FROM c WHERE v <> id::text")), 0,
               "after the refused cursors, no columnar row was changed")


# ---- DELETE ... WHERE CURRENT OF
@pytest.mark.parametrize("shape", ["custom", "index"])
def test_delete_heap(co, expect, shape):
    expect.text(_own_row(_pos(co["dsn"], "h", shape, _sel(shape), "FETCH 700 FROM x;", "delete")), "fetched=changed",
                f"premise: on heap, {shape}, DELETE ... WHERE CURRENT OF deletes exactly the row last fetched")


@pytest.mark.parametrize("shape", ["custom", "index"])
def test_delete_columnar(co, expect, shape):
    expect.text(_own_row(_pos(co["dsn"], "c", shape, _sel(shape), "FETCH 700 FROM x;", "delete")), "fetched=changed",
                f"on columnar, {shape}, DELETE ... WHERE CURRENT OF deletes exactly the row last fetched")


def test_rows_restored_after_the_deletes(co, expect):
    expect.num(int(_value(co["dsn"], "SELECT count(DISTINCT id) FROM c WHERE v = id::text")), 3000,
               "after the DELETE arms and their restore, columnar holds 3000 rows, each id once")


# ---- the custom scan's own read paths: a projection, late materialization
def test_two_expressions(co, expect):
    expect.text(_own_row(_pos(co["dsn"], "c", "custom", "SELECT id, length(v) FROM @ WHERE id > 0", "FETCH 1234 FROM x;",
                              "update")), "fetched=changed",
                "on columnar, a cursor reading two expressions, after 1234 rows, updates exactly the row last fetched")


@pytest.mark.parametrize("lm", ["on", "off"])
def test_late_materialization(co, expect, lm):
    expect.text(_own_row(_pos(co["dsn"], "c", f"lm_{lm}", "SELECT id, v FROM @ WHERE v LIKE '2%'", "FETCH 500 FROM x;",
                              "update")), "fetched=changed",
                f"on columnar, with late materialization {lm}, a cursor filtering on v, after 500 rows, "
                "updates exactly the row last fetched")


# ---- a cursor declared FOR UPDATE (#2095): execCurrentOf reads the row mark's TID
@pytest.mark.parametrize("shape", ["custom", "index"])
def test_for_update_cursor_heap_control(co, expect, shape):
    sel = "SELECT id, v FROM @ WHERE id > 0" + (" ORDER BY id" if shape == "index" else "")
    expect.text(_own_row(_pos(co["dsn"], "h", shape, sel + " FOR UPDATE", "FETCH 700 FROM x;", "update")),
                "fetched=changed",
                f"premise: on heap, a cursor declared FOR UPDATE, {shape}, after 700 rows, updates exactly the row last fetched")


@pytest.mark.parametrize("shape", ["custom", "index"])
def test_for_update_cursor(co, expect, shape):
    sel = "SELECT id, v FROM @ WHERE id > 0" + (" ORDER BY id" if shape == "index" else "")
    expect.text(_own_row(_pos(co["dsn"], "c", shape, sel + " FOR UPDATE", "FETCH 700 FROM x;", "update")),
                "fetched=changed",
                f"on columnar, a cursor declared FOR UPDATE, {shape}, after 700 rows, updates exactly the row last fetched")


# ---- a cursor not on a row
# ---- the other scan nodes execCurrentOf reads a TID from: a projection, TABLESAMPLE
PSETS = ["SET LOCAL pgcolumnar.enable_custom_scan = on", "SET LOCAL pgcolumnar.enable_projection_scan = on"]
PSEL = "SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200"
SSETS = ["SET LOCAL pgcolumnar.enable_custom_scan = off"]
TSETS = ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
         "SET LOCAL enable_indexscan = off", "SET LOCAL enable_bitmapscan = off", "SET LOCAL enable_indexonlyscan = off"]


@pytest.fixture(scope="module")
def ps(co):
    """A projection declared before the rows arrive, so the writes fill it; the wide pad
    makes reading it the cheaper path."""
    with psycopg.connect(co["dsn"], autocommit=True) as c:
        c.execute("CREATE TABLE ps (a int, c int, v text, pad text) USING pgcolumnar")
        c.execute("SELECT pgcolumnar.set_options('ps', stripe_row_limit => 1000, chunk_group_row_limit => 100)")
        c.execute("SELECT pgcolumnar.add_projection('ps', 'p1', ARRAY['a','c'], ARRAY['c'])")
        c.execute("INSERT INTO ps SELECT g, (g * 37) % 1000, g::text, repeat(md5(g::text), 12) FROM generate_series(1, 5000) g")
        c.execute("ANALYZE ps")
    return co["dsn"]


def test_projection_plan(ps, expect):
    plan = _cursor_plan(ps, PSETS, PSEL)
    got = "Columnar Projection: p1" if re.search(r"Custom Scan \(PgColumnarScan\) on ps.*Columnar Projection: p1", plan) else ""
    expect.text(got, "Columnar Projection: p1", "premise: the cursor over ps reads through the projection p1")


def test_projection_scan(ps, expect):
    expect.text(_own_row(_cursor_on(ps, "ps", PSETS, PSEL, "FETCH 5 FROM x;", "a")), "fetched=changed",
                "on columnar, a cursor over a projection scan, after 5 rows, updates exactly the row last fetched")


@pytest.mark.parametrize("t", ["h", "c"])
def test_tablesample_plan(co, expect, t):
    m = re.search(r"Sample Scan on " + t + r"\b", _cursor_plan(co["dsn"], SSETS, f"SELECT id, v FROM {t} TABLESAMPLE SYSTEM (100) REPEATABLE (1)"))
    expect.text(m.group(0) if m else "", f"Sample Scan on {t}",
                f"premise: the cursor over {t} TABLESAMPLE SYSTEM (100) is a Sample Scan")


@pytest.mark.parametrize("t", ["h", "c"])
def test_tablesample(co, expect, t):
    res = _cursor_on(co["dsn"], t, SSETS, f"SELECT id, v FROM {t} TABLESAMPLE SYSTEM (100) REPEATABLE (1)",
                     "MOVE 1700 FROM x; FETCH 1 FROM x;", "id")
    expect.text(_own_row(res), "fetched=changed",
                f"on {t}, a cursor over TABLESAMPLE, after 1701 rows, updates exactly the row last fetched")


def test_tid_range_plan_heap(co, expect):
    plan = _cursor_plan(co["dsn"], TSETS, "SELECT id, v FROM h WHERE ctid >= '(0,1)'")
    expect.text("Tid Range Scan on h" if plan.startswith("Tid Range Scan on h") else plan, "Tid Range Scan on h",
                "premise: the cursor over a TID range of h is a Tid Range Scan, not materialized")


def test_tid_range_heap(co, expect):
    expect.text(_own_row(_cursor_on(co["dsn"], "h", TSETS, "SELECT id, v FROM h WHERE ctid >= '(0,1)'", "FETCH 3 FROM x;", "id")),
                "fetched=changed", "premise: on heap, a cursor over a TID range, after 3 rows, updates exactly the row last fetched")


def test_tid_range_plan_columnar(co, expect):
    m = re.search(r"Materialize +-> +Tid Range Scan on c\b", _cursor_plan(co["dsn"], TSETS, "SELECT id, v FROM c WHERE ctid >= '(0,1)'"))
    expect.text(m.group(0) if m else "", "Materialize   ->  Tid Range Scan on c",
                "premise: the cursor over a TID range of c is a Tid Range Scan under a Materialize")


def test_tid_range_columnar(co, expect):
    expect.text(_cursor_on(co["dsn"], "c", TSETS, "SELECT id, v FROM c WHERE ctid >= '(0,1)'", "FETCH 3 FROM x;", "id"),
                "error:24000", "on columnar, a cursor over a TID range refuses UPDATE ... WHERE CURRENT OF (24000)")


@pytest.mark.parametrize("t", ["h", "c"])
def test_before_the_first_fetch(co, expect, t):
    expect.text(_pos(co["dsn"], t, "custom", ANY, "", "update"), "error:24000",
                f"on {t}, UPDATE ... WHERE CURRENT OF before the first FETCH is refused (24000)")


@pytest.mark.parametrize("t", ["h", "c"])
def test_after_the_last_row(co, expect, t):
    expect.text(_pos(co["dsn"], t, "index", IDX, "MOVE ALL FROM x;", "update"), "error:24000",
                f"on {t}, UPDATE ... WHERE CURRENT OF after the last row is refused (24000)")


# ---- PL/pgSQL: FOR r IN cursor LOOP UPDATE ... WHERE CURRENT OF
@pytest.mark.parametrize("t", ["h", "c"])
def test_plpgsql_loop(co, expect, t):
    with psycopg.connect(co["dsn"], autocommit=True) as c:
        try:
            c.execute(f"DO $$DECLARE r record; cr CURSOR FOR SELECT * FROM {t} WHERE id BETWEEN 10 AND 12;"
                      f" BEGIN FOR r IN cr LOOP UPDATE {t} SET v = 'loop' WHERE CURRENT OF cr; END LOOP; END$$")
        except psycopg.Error:
            pass
        got = c.execute(f"SELECT string_agg(id::text, ',' ORDER BY id) FROM {t} WHERE v = 'loop'").fetchone()[0]
        c.execute(f"UPDATE {t} SET v = id::text WHERE v = 'loop'")
    expect.text(got or "", "10,11,12",
                f"on {t}, a PL/pgSQL loop over a cursor updates exactly rows 10, 11 and 12 through WHERE CURRENT OF")


# ---- the newest version: a non-key UPDATE leaves a forward pointer (#2513)
def test_second_update_heap(co, expect):
    expect.text(_pos(co["dsn"], "h", "index", IDX, "FETCH 42 FROM x;", "update2"), "fetched:42|changed:42,42",
                "premise: on heap, a second UPDATE ... WHERE CURRENT OF at one position changes the new version again")


def test_second_update_columnar(co, expect):
    expect.text(_pos(co["dsn"], "c", "index", IDX, "FETCH 42 FROM x;", "update2"), "fetched:42|changed:42,42",
                "on columnar, a second UPDATE ... WHERE CURRENT OF at one position changes the new version again, as heap does (#2513)")


def test_update_then_delete_heap(co, expect):
    expect.text(_pos(co["dsn"], "h", "index", IDX, "FETCH 43 FROM x;", "updel"), "fetched:43|changed:43,43",
                "premise: on heap, a positioned DELETE after a positioned UPDATE at one position deletes the new version")


def test_update_then_delete_columnar(co, expect):
    expect.text(_pos(co["dsn"], "c", "index", IDX, "FETCH 43 FROM x;", "updel"), "fetched:43|changed:43,43",
                "on columnar, a positioned DELETE after a positioned UPDATE at one position deletes the new version, as heap does (#2513)")


def test_concurrent_heap(co, expect):
    expect.text(_conc(co["dsn"], "h"), "changed:77|rows77:cur",
                "premise: on heap, after another session updates the fetched row and commits, "
                "UPDATE ... WHERE CURRENT OF changes its new version")


def test_concurrent_columnar(co, expect):
    expect.text(_conc(co["dsn"], "c"), "changed:77|rows77:cur",
                "on columnar, after another session updates the fetched row and commits, "
                "UPDATE ... WHERE CURRENT OF changes its new version, as heap does (#2513)")


@pytest.mark.parametrize("t", ["h", "c"])
def test_concurrent_repeatable_read(co, expect, t):
    expect.text(_conc(co["dsn"], t, "REPEATABLE READ"), "error:40001|rows77:other",
                f"on {t}, at REPEATABLE READ, after another session updates the fetched row and commits, "
                "UPDATE ... WHERE CURRENT OF fails to serialize (40001), and the other session's value stays")


# The snapshot cannot see the other session's version, so the walk must not take it:
# the DELETE then finds the old version changed and fails, as heap does. Taking the
# invisible version would delete nothing, without an error.
def test_concurrent_repeatable_read_delete_heap(co, expect):
    expect.text(_conc(co["dsn"], "h", "REPEATABLE READ", "delete"), "error:40001|rows77:other",
                "premise: on heap, at REPEATABLE READ, after another session updates the fetched row and commits, "
                "DELETE ... WHERE CURRENT OF fails to serialize (40001)")


def test_concurrent_repeatable_read_delete_columnar(co, expect):
    expect.text(_conc(co["dsn"], "c", "REPEATABLE READ", "delete"), "error:40001|rows77:other",
                "on columnar, at REPEATABLE READ, after another session updates the fetched row and commits, "
                "DELETE ... WHERE CURRENT OF fails to serialize (40001), as heap does (#2513)")


# ---- another session's online rewrite, between the FETCH and the UPDATE (D4)
VERBS = ["compact_rewrite('cr', 0.0)", "recluster('cr', 'id')"]


def test_rewrite_beside_heap(co, expect):
    other, rest = _rw(co["dsn"], "hr", "heap", "READ COMMITTED", "VACUUM FULL hr")
    expect.text(f"{other}|{rest}", "other:55P03|changed:7|row7:cur",
                "premise: on heap, another session's VACUUM FULL waits for the open cursor and times out (55P03), "
                "and UPDATE ... WHERE CURRENT OF changes the fetched row")


@pytest.mark.parametrize("verb", VERBS)
def test_rewrite_beside_ran(co, expect, verb):
    other, _ = _rw(co["dsn"], "cr", "pgcolumnar", "READ COMMITTED", f"SELECT pgcolumnar.{verb}")
    expect.text(other, "other:rewrote",
                f"premise: another session's pgcolumnar.{verb.split('(')[0]} runs beside the open cursor without waiting, and rewrites")


@pytest.mark.parametrize("verb", VERBS)
def test_rewrite_beside_columnar(co, expect, verb):
    _, rest = _rw(co["dsn"], "cr", "pgcolumnar", "READ COMMITTED", f"SELECT pgcolumnar.{verb}")
    expect.text(rest, "changed:|row7:7",
                f"on columnar, at READ COMMITTED, after another session's pgcolumnar.{verb.split('(')[0]} commits, "
                "UPDATE ... WHERE CURRENT OF changes nothing, without an error, and the row keeps its value")


# The other session updates the fetched row and then rewrites. Row 7's old version is
# in a group the rewrite retires, and the UPDATE's forward pointer outlives the group
# (#2425 M3), so the walk still finds the new version, as heap's t_ctid does.
def test_update_then_rewrite_beside_heap(co, expect):
    other, rest = _rw(co["dsn"], "hr", "heap", "READ COMMITTED", "VACUUM FULL hr",
                      "UPDATE hr SET v = 'other' WHERE id = 7")
    expect.text(f"{other}|{rest}", "other:55P03|changed:7|row7:cur",
                "premise: on heap, after another session updates the fetched row and its VACUUM FULL times out on the "
                "open cursor (55P03), UPDATE ... WHERE CURRENT OF changes the new version")


def test_update_then_rewrite_beside_ran(co, expect):
    other, _ = _rw(co["dsn"], "cr", "pgcolumnar", "READ COMMITTED", "SELECT pgcolumnar.compact_rewrite('cr', 0.0)",
                   "UPDATE cr SET v = 'other' WHERE id = 7")
    expect.text(other, "other:rewrote",
                "premise: another session's UPDATE of the fetched row and then pgcolumnar.compact_rewrite run beside "
                "the open cursor, and the rewrite rewrites")


def test_update_then_rewrite_beside_columnar(co, expect):
    _, rest = _rw(co["dsn"], "cr", "pgcolumnar", "READ COMMITTED", "SELECT pgcolumnar.compact_rewrite('cr', 0.0)",
                  "UPDATE cr SET v = 'other' WHERE id = 7")
    expect.text(rest, "changed:7|row7:cur",
                "on columnar, at READ COMMITTED, after another session updates the fetched row and then a "
                "pgcolumnar.compact_rewrite retires the old version's group, UPDATE ... WHERE CURRENT OF changes the "
                "new version, as heap does (#2425 phase M)")


@pytest.mark.parametrize("verb", VERBS)
def test_rewrite_beside_repeatable_read_ran(co, expect, verb):
    other, _ = _rw(co["dsn"], "cr", "pgcolumnar", "REPEATABLE READ", f"SELECT pgcolumnar.{verb}")
    expect.text(other, "other:rewrote",
                f"premise: at REPEATABLE READ too, another session's pgcolumnar.{verb.split('(')[0]} runs beside the open cursor and rewrites")


@pytest.mark.parametrize("verb", VERBS)
def test_rewrite_beside_repeatable_read(co, expect, verb):
    _, rest = _rw(co["dsn"], "cr", "pgcolumnar", "REPEATABLE READ", f"SELECT pgcolumnar.{verb}")
    expect.text(rest, "error:40001|row7:7",
                f"on columnar, at REPEATABLE READ, after another session's pgcolumnar.{verb.split('(')[0]} commits, "
                "UPDATE ... WHERE CURRENT OF fails to serialize (40001), and the row keeps its value")


# ---- currtid2(), which the ODBC driver uses
def test_currtid2_heap_live(co, expect):
    expect.text(_value(co["dsn"], "SELECT currtid2('h', ctid) = ctid FROM h WHERE id = 500"), "t",
                "premise: on heap, currtid2 returns a live row's own ctid")


def test_currtid2_columnar_live(co, expect):
    expect.text(_value(co["dsn"], "SELECT currtid2('c', ctid) = ctid FROM c WHERE id = 500"), "t",
                "on columnar, currtid2 returns a live row's own ctid")


def test_currtid2_heap_offset_0(co, expect):
    expect.text(_sqlstate(co["dsn"], "SELECT currtid2('h', '(0,0)')"), "22023",
                "premise: on heap, currtid2 refuses a ctid with offset 0, which is no row (22023)")


def test_currtid2_columnar_offset_0(co, expect):
    expect.text(_sqlstate(co["dsn"], "SELECT currtid2('c', '(0,0)')"), "22023",
                "on columnar, currtid2 refuses a ctid with offset 0 the same way (22023)")


def test_currtid2_columnar_offset_past_the_block(co, expect):
    expect.text(_sqlstate(co["dsn"], "SELECT currtid2('c', '(0,999)')"), "22023",
                "on columnar, currtid2 refuses an offset past the last a columnar block holds (22023)")


def test_currtid2_privilege(co, expect):
    expect.text(_sqlstate(co["peon"], "SELECT currtid2('c', '(0,1)')"), "42501",
                "on columnar, currtid2 by a role that may not read the table is refused (42501)")


def test_currtid2_heap_after_update(co, expect):
    expect.text(_currtid2_after_update(co["dsn"])[0], "t",
                "premise: on heap, currtid2 of an updated row's old ctid returns its new ctid")


def test_currtid2_columnar_after_update(co, expect):
    expect.text(_currtid2_after_update(co["dsn"])[1], "t",
                "on columnar, currtid2 of an updated row's old ctid returns its new ctid, as heap does (#2513)")


# ---- a small table (#2464): the UPDATE's scan must be the Tid Scan, as on heap
@pytest.fixture(scope="module")
def small(co):
    with psycopg.connect(co["dsn"], autocommit=True) as c:
        c.execute("CREATE TABLE sh (id int, v int) USING heap WITH (autovacuum_enabled = off)")
        c.execute("CREATE TABLE sc (id int, v int) USING pgcolumnar")
        c.execute("CREATE TABLE ph (id int, v int) PARTITION BY RANGE (id)")
        c.execute("CREATE TABLE ph1 PARTITION OF ph FOR VALUES FROM (1) TO (6) WITH (autovacuum_enabled = off)")
        c.execute("CREATE TABLE ph2 PARTITION OF ph FOR VALUES FROM (6) TO (11) WITH (autovacuum_enabled = off)")
        c.execute("CREATE TABLE pc (id int, v int) PARTITION BY RANGE (id)")
        c.execute("CREATE TABLE pc1 PARTITION OF pc FOR VALUES FROM (1) TO (6) USING pgcolumnar")
        c.execute("CREATE TABLE pc2 PARTITION OF pc FOR VALUES FROM (6) TO (11) USING pgcolumnar")
        for t in ("sh", "sc", "ph", "pc"):
            c.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 10) g")
            c.execute(f"ANALYZE {t}")
        c.execute("CREATE TABLE rh (id int, v int) USING heap WITH (autovacuum_enabled = off)")
        c.execute("CREATE TABLE rc (id int, v int) USING pgcolumnar")
        for t in ("rh", "rc"):
            c.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 10) g")
            c.execute(f"ALTER TABLE {t} ENABLE ROW LEVEL SECURITY")
            c.execute(f"CREATE POLICY not2 ON {t} USING (id <> 2)")
            c.execute(f"GRANT SELECT, UPDATE ON {t} TO {PEON}")
            c.execute(f"ANALYZE {t}")
    return co["dsn"]


def _small(dsn, t, op, suffix=""):
    """fetched:<id>|changed:<ids>|rows:<count>, or error:<SQLSTATE>, as the shell's small()."""
    stmt = (f"UPDATE {t} SET v = 9 WHERE CURRENT OF k RETURNING id" if op == "update"
            else f"DELETE FROM {t} WHERE CURRENT OF k RETURNING id")
    try:
        with psycopg.connect(dsn) as c:
            c.execute(f"DECLARE k CURSOR FOR SELECT id FROM {t} WHERE id > 3 {suffix}")
            fetched = c.execute("FETCH 1 FROM k").fetchone()[0]
            changed = ",".join(str(r[0]) for r in c.execute(stmt).fetchall())
            rows = c.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
            c.rollback()
        return f"fetched:{fetched}|changed:{changed}|rows:{rows}"
    except psycopg.Error as exc:
        return f"error:{exc.sqlstate}"


def _small_plan(dsn, t):
    with psycopg.connect(dsn) as c:
        c.execute(f"DECLARE k CURSOR FOR SELECT id FROM {t} WHERE id > 3")
        c.execute("FETCH 1 FROM k")
        plan = "\n".join(r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) UPDATE {t} SET v = 9 WHERE CURRENT OF k"))
        c.rollback()
    m = re.search(r"(Custom Scan \(PgColumnarScan\)|Tid Scan|Seq Scan) on [a-z0-9_]+", plan)
    return m.group(1) if m else ""


def test_small_plan_heap(small, expect):
    expect.text(_small_plan(small, "sh"), "Tid Scan", "premise: on heap, a small table's positioned UPDATE uses a Tid Scan")


def test_small_plan_columnar(small, expect):
    expect.text(_small_plan(small, "sc"), "Tid Scan",
                "on columnar, a small table's positioned UPDATE uses a Tid Scan, as heap does (#2464)")


@pytest.mark.parametrize("op", ["update", "delete"])
def test_small_heap(small, expect, op):
    expect.text(_small(small, "sh", op), f"fetched:4|changed:4|rows:{9 if op == 'delete' else 10}",
                f"premise: on heap, a small table's {op} ... WHERE CURRENT OF changes the row fetched")


@pytest.mark.parametrize("op", ["update", "delete"])
def test_small_columnar(small, expect, op):
    expect.text(_small(small, "sc", op), _small(small, "sh", op),
                f"on columnar, a small table's {op} ... WHERE CURRENT OF changes the row fetched, as heap does (#2464)")


def test_small_partitioned_heap(small, expect):
    expect.text(_small(small, "ph", "update"), "fetched:4|changed:4|rows:10",
                "premise: on heap, a small partitioned table's UPDATE ... WHERE CURRENT OF changes the row fetched")


def test_small_partitioned_columnar(small, expect):
    expect.text(_small(small, "pc", "update"), _small(small, "ph", "update"),
                "on columnar, a small partitioned table's UPDATE ... WHERE CURRENT OF changes the row fetched, as heap does (#2464)")


# Row-level security adds its policy's clause to the UPDATE's restriction list, ahead of
# the CURRENT OF clause, so the hook must look past the first clause.
def test_small_rls_heap(co, small, expect):
    expect.text(_small(co["peon"], "rh", "update"), "fetched:4|changed:4|rows:9",
                "premise: on heap, a small table under a row-level security policy, updated by a role it applies to, changes the row fetched")


def test_small_rls_columnar(co, small, expect):
    expect.text(_small(co["peon"], "rc", "update"), _small(co["peon"], "rh", "update"),
                "on columnar, a small table under a row-level security policy, updated by a role it applies to, changes the row fetched, as heap does (#2464)")


@pytest.mark.parametrize("op", ["update", "delete"])
def test_small_for_update_heap(small, expect, op):
    expect.text(_small(small, "sh", op, "FOR UPDATE"), f"fetched:4|changed:4|rows:{9 if op == 'delete' else 10}",
                f"premise: on heap, a small table's cursor declared FOR UPDATE, then {op} ... WHERE CURRENT OF, "
                "changes the row fetched")


@pytest.mark.parametrize("op", ["update", "delete"])
def test_small_for_update_columnar(small, expect, op):
    expect.text(_small(small, "sc", op, "FOR UPDATE"), _small(small, "sh", op, "FOR UPDATE"),
                f"on columnar, a small table's cursor declared FOR UPDATE, then {op} ... WHERE CURRENT OF, "
                "changes the row fetched, as heap does (#2095)")


def test_small_select_keeps_the_custom_scan(small, expect):
    with psycopg.connect(small, autocommit=True) as c:
        plan = "\n".join(r[0] for r in c.execute("EXPLAIN (COSTS OFF) SELECT id FROM sc WHERE id > 3"))
    expect.text("Custom Scan (PgColumnarScan)" if "Custom Scan (PgColumnarScan)" in plan else plan,
                "Custom Scan (PgColumnarScan)",
                "on columnar, the small table's plain SELECT still uses the custom scan (#2464)")



# ---- the chain of versions (#2513)
# tuple_get_latest_tid walks the forward pointers a non-key UPDATE records, from the
# cursor's row to the last version the statement's snapshot can see, as
# heap_get_latest_tid walks t_ctid. Each shape runs on a heap table vh and a columnar
# table vc with the same rows; id is the primary key, so SET id = ... is a key UPDATE.
@pytest.fixture(scope="module")
def vt(co):
    with psycopg.connect(co["dsn"], autocommit=True) as c:
        c.execute("CREATE TABLE vh (id int PRIMARY KEY, v int) USING heap WITH (autovacuum_enabled = off)")
        c.execute("CREATE TABLE vc (id int PRIMARY KEY, v int) USING pgcolumnar")
        for t in ("vh", "vc"):
            c.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 10) g")
            c.execute(f"ANALYZE {t}")
        c.execute("CREATE TABLE co_saved (t text, old tid)")
        for t in ("vh", "vc"):
            c.execute(f"INSERT INTO co_saved SELECT '{t}', ctid FROM {t} WHERE id = 3")
        c.execute("CREATE FUNCTION co_latest(rel text) RETURNS tid LANGUAGE plpgsql AS "
                  "$$ BEGIN RETURN (SELECT currtid2(rel, old) FROM co_saved WHERE t = rel); END $$")
    return co["dsn"]


def _chain(dsn, t, suffix, *steps):
    """The shell's chain: "counts:<rows each counted step changed>|row:<id=v of rows 4
    and 40>", or "error:<SQLSTATE>". uN is UPDATE ... SET v = N WHERE CURRENT OF, d is
    DELETE ... WHERE CURRENT OF, k is the key UPDATE SET id = 40, and fwd counts the
    table's rows in pgcolumnar.row_forward. Any other step is SQL run as is."""
    counts = []
    try:
        with psycopg.connect(dsn) as c:	# one transaction, rolled back
            c.execute(f"DECLARE k CURSOR FOR SELECT id, v FROM {t} WHERE id = 4 {suffix}")
            c.execute("FETCH 1 FROM k").fetchall()
            for st in steps:
                if re.fullmatch(r"u\d+", st):
                    counts.append(len(c.execute(f"UPDATE {t} SET v = {st[1:]} WHERE CURRENT OF k RETURNING id").fetchall()))
                elif st == "d":
                    counts.append(len(c.execute(f"DELETE FROM {t} WHERE CURRENT OF k RETURNING id").fetchall()))
                elif st == "k":
                    counts.append(len(c.execute(f"UPDATE {t} SET id = 40 WHERE CURRENT OF k RETURNING id").fetchall()))
                elif st == "fwd":
                    counts.append(c.execute("SELECT count(*) FROM pgcolumnar.row_forward "
                                            f"WHERE storage_id = pgcolumnar.get_storage_id('{t}')").fetchone()[0])
                else:
                    c.execute(st)
            row = c.execute(f"SELECT coalesce(string_agg(id || '=' || v, ',' ORDER BY id), 'gone') FROM {t} "
                            "WHERE id IN (4, 40)").fetchone()[0]
            c.rollback()
    except psycopg.Error as e:
        return f"error:{e.sqlstate}"
    return f"counts:{','.join(map(str, counts))}|row:{row}"


def test_chain_second_update_heap(vt, expect):
    expect.text(_chain(vt, "vh", "", "u1", "u2"), "counts:1,1|row:4=2",
                "premise: on heap, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version")


def test_chain_second_update_columnar(vt, expect):
    expect.text(_chain(vt, "vc", "", "u1", "u2"), "counts:1,1|row:4=2",
                "on columnar, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version, as heap does (#2513)")


def test_chain_for_update_heap(vt, expect):
    expect.text(_chain(vt, "vh", "FOR UPDATE", "u1", "u2"), "counts:1,1|row:4=2",
                "premise: on heap, through a cursor declared FOR UPDATE, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version")


def test_chain_for_update_columnar(vt, expect):
    expect.text(_chain(vt, "vc", "FOR UPDATE", "u1", "u2"), "counts:1,1|row:4=2",
                "on columnar, through a cursor declared FOR UPDATE, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version, as heap does (#2513)")


def test_chain_delete_after_update_heap(vt, expect):
    expect.text(_chain(vt, "vh", "", "u1", "d"), "counts:1,1|row:gone",
                "premise: on heap, a DELETE ... WHERE CURRENT OF after an UPDATE deletes the new version")


def test_chain_delete_after_update_columnar(vt, expect):
    expect.text(_chain(vt, "vc", "", "u1", "d"), "counts:1,1|row:gone",
                "on columnar, a DELETE ... WHERE CURRENT OF after an UPDATE deletes the new version, as heap does (#2513)")


# Two hops: the third UPDATE's walk passes the first new version, which the second
# UPDATE removed, to the second new version.
def test_chain_three_updates_heap(vt, expect):
    expect.text(_chain(vt, "vh", "", "u1", "u2", "u3"), "counts:1,1,1|row:4=3",
                "premise: on heap, three UPDATEs ... WHERE CURRENT OF in a row each change the newest version")


def test_chain_three_updates_columnar(vt, expect):
    expect.text(_chain(vt, "vc", "", "u1", "u2", "u3"), "counts:1,1,1|row:4=3",
                "on columnar, three UPDATEs ... WHERE CURRENT OF in a row each change the newest version, as heap does (#2513)")


# Three hops: a walk that gives up after two would leave the fourth UPDATE on a
# removed version, and it would change nothing (#2514 review, B1).
def test_chain_four_updates_heap(vt, expect):
    expect.text(_chain(vt, "vh", "", "u1", "u2", "u3", "u4"), "counts:1,1,1,1|row:4=4",
                "premise: on heap, four UPDATEs ... WHERE CURRENT OF in a row each change the newest version")


def test_chain_four_updates_columnar(vt, expect):
    expect.text(_chain(vt, "vc", "", "u1", "u2", "u3", "u4"), "counts:1,1,1,1|row:4=4",
                "on columnar, four UPDATEs ... WHERE CURRENT OF in a row each change the newest version, as heap does (#2513)")


# The rolled-back UPDATE's pointer goes with its savepoint, so the old version is the
# target again; the next UPDATE's own pointer then leads the third to its version.
def test_chain_savepoint_heap(vt, expect):
    expect.text(_chain(vt, "vh", "", "SAVEPOINT s", "u1", "ROLLBACK TO SAVEPOINT s", "u2", "u3"), "counts:1,1,1|row:4=3",
                "premise: on heap, after an UPDATE ... WHERE CURRENT OF rolled back to a savepoint, the next one changes the old version and a third the newest")


def test_chain_savepoint_columnar(vt, expect):
    expect.text(_chain(vt, "vc", "", "SAVEPOINT s", "u1", "ROLLBACK TO SAVEPOINT s", "u2", "u3"), "counts:1,1,1|row:4=3",
                "on columnar, after an UPDATE ... WHERE CURRENT OF rolled back to a savepoint, the next one changes the old version and a third the newest, as heap does (#2513)")


# The pointers are flushed: between the UPDATEs each one before is in the catalog, so
# the walk reads pgcolumnar.row_forward, not a buffer. The first UPDATE's statement
# flushed it, and a TID scan's begin flushes this backend's marks of the table too.
def test_chain_pointers_are_flushed(vt, expect):
    expect.text(_chain(vt, "vc", "", "fwd", "u1", "fwd", "u2", "fwd", "u3"), "counts:0,1,1,1,2,1|row:4=3",
                "on columnar, three UPDATEs ... WHERE CURRENT OF in a row each change the newest version with each earlier one's forward pointer flushed to pgcolumnar.row_forward (#2513)")


# currtid2 from a function in the UPDATE's own RETURNING list. The function's statement
# runs at a later command, so its latest snapshot sees the new version. The pointer is
# flushed only by currtid2's own scan, at that later command, so a snapshot read of the
# catalog would miss it; the walk reads pointers under a dirty snapshot, as heap reads
# t_ctid, whoever wrote it.
def _in_returning(dsn, t):
    try:
        with psycopg.connect(dsn) as c:
            got = c.execute(f"UPDATE {t} SET v = 7 WHERE id = 3 RETURNING co_latest('{t}') = ctid").fetchone()[0]
            c.rollback()
    except psycopg.Error as e:
        return f"error:{e.sqlstate}"
    return "t" if got is True else "f" if got is False else str(got)


def test_currtid2_in_returning_heap(vt, expect):
    expect.text(_in_returning(vt, "vh"), "t",
                "premise: on heap, currtid2 called from the RETURNING list of the UPDATE that moved the row returns its new ctid")


def test_currtid2_in_returning_columnar(vt, expect):
    expect.text(_in_returning(vt, "vc"), "t",
                "on columnar, currtid2 called from the RETURNING list of the UPDATE that moved the row returns its new ctid, as heap does (#2513)")


# A key UPDATE records its forward pointer too since #2425 phase B, so the walk goes on
# to the new version and the second UPDATE changes it, as heap's does.
def test_chain_after_key_update_heap(vt, expect):
    expect.text(_chain(vt, "vh", "", "k", "u2"), "counts:1,1|row:40=2",
                "premise: on heap, a second UPDATE ... WHERE CURRENT OF after a key UPDATE changes the new version")


def test_chain_after_key_update_columnar(vt, expect):
    expect.text(_chain(vt, "vc", "", "k", "u2"), "counts:1,1|row:40=2",
                "on columnar, a second UPDATE ... WHERE CURRENT OF after a key UPDATE changes the new version, "
                "as heap does (#2425 phase B)")


def test_no_backend_crashed_during_the_cursors(co, expect):
    log = (co["cluster"].datadir / "server.log").read_text(errors="replace")
    expect.num(log.count("terminated by signal"), 0, "no backend was terminated by a signal during the cursors")
