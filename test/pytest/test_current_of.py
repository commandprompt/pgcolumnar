"""UPDATE and DELETE ... WHERE CURRENT OF a cursor on a columnar table (#2100): the
pytest twin of `test/current_of.sh`, with the same check names.

They failed with 0A000 "columnar: get latest tid is not supported yet": the
tuple_get_latest_tid callback was unimplemented, and a TID scan for CURRENT OF
calls it. currtid2() failed the same way.

The danger in making it work is the wrong row, not the error. execCurrentOf reads
the cursor's current row from its scan node's scan slot (tts_tid), so each plan
shape runs the same cursor on a heap table h and a columnar table c, and the row
the cursor last returned must be the row that changed, and only it.

Columnar keeps no forward pointer from an updated row to its new version, so the
TID stays where it is. Where heap would follow the chain, columnar finds the old
row deleted and changes nothing. Those differences are pinned below.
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


def _concurrent(dsn, t, iso="READ COMMITTED"):
    """The shell's concurrent: another session updates row 77 and commits between
    the FETCH and the positioned UPDATE."""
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
            changed = [r[0] for r in a.execute(f"UPDATE {t} SET v = 'cur' WHERE CURRENT OF x RETURNING id").fetchall()]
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


@functools.lru_cache(maxsize=None)
def _pos(dsn, t, shape, sel, fetches, op):
    return _positioned(dsn, t, shape, sel, fetches, op)


@functools.lru_cache(maxsize=None)
def _conc(dsn, t, iso="READ COMMITTED"):
    return _concurrent(dsn, t, iso)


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
            cc = "t" if c.execute("SELECT currtid2('c', old) = old FROM co_old WHERE t = 'c'").fetchone()[0] else "f"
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
            c.execute("CREATE TABLE h (id int, v text, pad text) USING heap")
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


# ---- a cursor not on a row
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


# ---- where columnar differs from heap: it keeps no forward pointer
def test_second_update_heap(co, expect):
    expect.text(_pos(co["dsn"], "h", "index", IDX, "FETCH 42 FROM x;", "update2"), "fetched:42|changed:42,42",
                "premise: on heap, a second UPDATE ... WHERE CURRENT OF at one position changes the new version again")


def test_second_update_columnar(co, expect):
    expect.text(_pos(co["dsn"], "c", "index", IDX, "FETCH 42 FROM x;", "update2"), "fetched:42|changed:42",
                "on columnar, a second UPDATE ... WHERE CURRENT OF at one position changes nothing, without an error")


def test_concurrent_heap(co, expect):
    expect.text(_conc(co["dsn"], "h"), "changed:77|rows77:cur",
                "premise: on heap, after another session updates the fetched row and commits, "
                "UPDATE ... WHERE CURRENT OF changes its new version")


def test_concurrent_columnar(co, expect):
    expect.text(_conc(co["dsn"], "c"), "changed:|rows77:other",
                "on columnar, after another session updates the fetched row and commits, "
                "UPDATE ... WHERE CURRENT OF changes nothing, and the other session's value stays")


@pytest.mark.parametrize("t", ["h", "c"])
def test_concurrent_repeatable_read(co, expect, t):
    expect.text(_conc(co["dsn"], t, "REPEATABLE READ"), "error:40001|rows77:other",
                f"on {t}, at REPEATABLE READ, after another session updates the fetched row and commits, "
                "UPDATE ... WHERE CURRENT OF fails to serialize (40001), and the other session's value stays")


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
                "on columnar, currtid2 of an updated row's old ctid returns that old ctid")


def test_no_backend_crashed_during_the_cursors(co, expect):
    log = (co["cluster"].datadir / "server.log").read_text(errors="replace")
    expect.num(log.count("terminated by signal"), 0, "no backend was terminated by a signal during the cursors")
