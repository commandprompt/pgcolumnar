"""A verb that moves or retires row groups refuses a table an open cursor of the same
session still reads (#2319). The pytest twin of `test/cursor_rewrite_in_use.sh`, every
check by the shell's name (#1341).

The online rewrites (compact_rewrite, recluster, recluster_hilbert, merge_small_groups)
and expire retire row groups by deleting their catalog rows in the current transaction.
Heap MVCC keeps those rows readable to other sessions' older snapshots, but not to an
older snapshot of the SAME transaction: the by-row-number read paths read the catalog
with curcid moved up to the current command, so they see the retirement. A cursor opened
before the verb then read through its index wrong: an Index Scan or Index Only Scan
returned 2726 of 3000 rows after compact_rewrite, and a Bitmap Heap Scan returned one row
218 times, with no error. After a whole-table rewrite (vacuum, vacuum_sorted, cluster,
cluster_hilbert) a Seq Scan cursor died with XX001, and with an index on the table core's
REINDEX refused afterwards with 55006, naming the index, after the rewrite had run.

PostgreSQL refuses CLUSTER, VACUUM FULL and TRUNCATE on a table an open cursor of the
session still reads, with 55006. Each verb now refuses the same way, naming the table.
After CLOSE the same verb runs in the same transaction.

Each refusal arm is one verb with a cursor of one plan shape, with a premise that the
cursor's plan has that shape, and an arm per verb that it runs and moves or drops rows when
no cursor is open, which a refusal that fired whatever the cursor would redden.

ON A PRIVATE DATABASE, built by a module fixture in the shell's order. A scenario is a
list of statements on one connection, each its own simple query; its output is every
row's value, and "ERROR:<sqlstate>" for a statement that fails, joined by spaces, as the
shell's `steps` prints it.
"""
import psycopg
import pytest

DB = "pgc_cursor_rewrite_in_use"

PLANS = {
    "index": ("Index Scan", "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; "
                            "SET LOCAL enable_indexonlyscan = off"),
    "indexonly": ("Index Only Scan", "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off"),
    "bitmap": ("Bitmap Heap Scan", "SET LOCAL enable_seqscan = off; SET LOCAL enable_indexscan = off; "
                                   "SET LOCAL enable_indexonlyscan = off"),
    "seq": ("Seq Scan", "SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off; "
                        "SET LOCAL enable_indexonlyscan = off"),
}
NODES = ("Index Only Scan", "Index Scan", "Bitmap Heap Scan", "Seq Scan")

# name, table, call, the rows the cursor's snapshot holds
VERBS = [
    ("compact_rewrite", "t", "compact_rewrite('t', 0.2)", 3000),
    ("recluster", "t", "recluster('t', 'v')", 3000),
    ("recluster_hilbert", "t", "recluster_hilbert('t', 'v')", 3000),
    ("merge_small_groups", "m", "merge_small_groups('m', 1.0)", 4000),
    ("expire", "e", "expire('e')", 4000),
    ("vacuum", "t", "vacuum('t')", 3000),
    ("vacuum_sorted", "t", "vacuum_sorted('t', 'v')", 3000),
    ("cluster", "t", "cluster('t', 'v')", 3000),
    ("cluster_hilbert", "t", "cluster_hilbert('t', 'v')", 3000),
]
WHOLE_TABLE = {"vacuum", "vacuum_sorted", "cluster", "cluster_hilbert"}
CASES = [(v, p) for v in VERBS for p in PLANS]
CASE_IDS = [f"{v[0]}-{p}" for v, p in CASES]
IN_USE = 'because it is being used by active queries in this session'


def _value(v):
    if v is True:
        return "t"
    if v is False:
        return "f"
    return str(v)


def _steps(dsn, steps):
    """-> the output of every step on one connection, as the shell's steps prints it."""
    out = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        for st in steps:
            try:
                cur = conn.execute(st.encode(), prepare=False)
                while True:
                    if cur.description is not None:
                        out.extend("|".join(_value(c) for c in row) for row in cur.fetchall())
                    if not cur.nextset():
                        break
            except psycopg.Error as exc:
                out.append(f"ERROR:{exc.sqlstate}")
    return " ".join(out)


def _message(dsn, steps):
    """-> the first failing step's primary message, or "none"."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        for st in steps:
            try:
                conn.execute(st.encode(), prepare=False)
            except psycopg.Error as exc:
                return exc.diag.message_primary or str(exc)
    return "none"


def _run(dsn, sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            conn.execute(sql.encode(), prepare=False)


def _groups(table, ts=False):
    rows = []
    for b in range(8):
        lo, hi = b * 500 + 1, b * 500 + 500
        if ts:
            days = 10 if b < 4 else 0
            rows.append(f"INSERT INTO {table} SELECT g, now() - interval '{days} days' "
                        f"FROM generate_series({lo}, {hi}) g")
        else:
            rows.append(f"INSERT INTO {table} SELECT g, (g * 7919) % 4000 FROM generate_series({lo}, {hi}) g")
    return rows


def _build(dsn, table):
    """t: 8 groups of 500 rows with every fourth row deleted (3000 live). m: the same rows,
    none deleted, so merge_small_groups merges them. e: half the groups past a one-day
    retention, so expire drops 4 of 8."""
    if table == "e":
        _run(dsn, ["DROP TABLE IF EXISTS e",
                   "CREATE TABLE e (id int, ts timestamptz) USING pgcolumnar",
                   "SELECT pgcolumnar.set_options('e', stripe_row_limit => 1000, chunk_group_row_limit => 500, "
                   "ttl_column => 'ts', ttl_interval => '1 day')"]
             + _groups("e", ts=True) + ["CREATE INDEX e_id ON e (id)"])
        return
    _run(dsn, [f"DROP TABLE IF EXISTS {table}",
               f"CREATE TABLE {table} (id int, v int) USING pgcolumnar",
               f"SELECT pgcolumnar.set_options('{table}', stripe_row_limit => 1000, chunk_group_row_limit => 500)"]
         + _groups(table) + [f"CREATE INDEX {table}_id ON {table} (id)"]
         + (["DELETE FROM t WHERE id % 4 = 0"] if table == "t" else []))


def _cursor(sets, table, *after):
    return ["BEGIN", f"SET LOCAL pgcolumnar.enable_custom_scan = off; {sets}",
            f"DECLARE k CURSOR FOR SELECT id FROM {table} WHERE id > 0", "FETCH 1 FROM k", *after]


def _first_node(plan_text):
    """-> the plan's first scan node, by position, as the shell's grep -o | head -1."""
    hits = [(plan_text.find(n), n) for n in NODES if plan_text.find(n) >= 0]
    return min(hits)[1] if hits else "none"


def _crashes(pgc_cluster):
    return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")


@pytest.fixture(scope="module")
def cr(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        before = _crashes(pgc_cluster)
        _run(dsn, ["CREATE EXTENSION IF NOT EXISTS pgcolumnar"])
        r = {"clean": _steps(dsn, ["SELECT 1"]), "error": _steps(dsn, ["SELECT 1/0", "SELECT 2"])}
        for name, table, call, live in VERBS:
            _build(dsn, table)
            if name == "expire":
                r[("moves", name)] = _steps(dsn, [f"SELECT pgcolumnar.{call} > 0", f"SELECT count(*) FROM {table}"])
            elif name in WHOLE_TABLE:
                r[("moves", name)] = _steps(dsn, [
                    f"CREATE TEMP TABLE b AS SELECT pgcolumnar.get_storage_id('{table}') AS s0",
                    f"SELECT pgcolumnar.{call} IS NOT NULL",
                    f"SELECT (SELECT s0 FROM b) <> pgcolumnar.get_storage_id('{table}')"])
            else:
                r[("moves", name)] = _steps(dsn, [
                    f"CREATE TEMP TABLE b AS SELECT ctid AS t0 FROM {table} WHERE id = 1",
                    f"SELECT pgcolumnar.{call} IS NOT NULL",
                    f"SELECT (SELECT t0 FROM b) <> (SELECT ctid FROM {table} WHERE id = 1)"])
            for plan, (node, sets) in PLANS.items():
                _build(dsn, table)
                r[("plan", name, plan)] = _first_node(_steps(dsn, [
                    "BEGIN", f"SET LOCAL pgcolumnar.enable_custom_scan = off; {sets}",
                    f"EXPLAIN (COSTS OFF) SELECT id FROM {table} WHERE id > 0", "ROLLBACK"]))
                r[("refusal", name, plan)] = _steps(dsn, _cursor(sets, table, f"SELECT pgcolumnar.{call}",
                                                                 "ROLLBACK"))
                msg = _message(dsn, _cursor(sets, table, f"SELECT pgcolumnar.{call}", "ROLLBACK"))
                why = "table" if f'pgcolumnar table "{table}" {IN_USE}' in msg else f"other: {msg}"
                r[("message", name, plan)] = f"{why}|{_steps(dsn, [f'SELECT count(*) FROM {table}'])}"
            _build(dsn, table)
            r[("close", name)] = _steps(dsn, _cursor(PLANS["index"][1], table, "CLOSE k",
                                                     f"SELECT pgcolumnar.{call} IS NOT NULL",
                                                     f"SELECT count(*) FROM {table}", "COMMIT"))
        r["crashes"] = _crashes(pgc_cluster) - before
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_the_steps_reader_reports_a_clean_step(cr, expect):
    expect.text(cr["clean"], "1", "premise: steps reports a clean step")


def test_the_steps_reader_reports_a_failed_steps_sqlstate(cr, expect):
    expect.text(cr["error"], "ERROR:22012 2", "premise: steps reports a failed step's SQLSTATE and runs the next")


@pytest.mark.parametrize("verb", VERBS, ids=[v[0] for v in VERBS])
def test_the_verb_moves_or_drops_rows_with_no_cursor_open(cr, expect, verb):
    name, table = verb[0], verb[1]
    if name == "expire":
        expect.text(cr[("moves", name)], "t 2000", f"with no cursor open, pgcolumnar.{name} runs and drops the expired rows")
    elif name in WHOLE_TABLE:
        expect.text(cr[("moves", name)], "t t",
                    f"with no cursor open, pgcolumnar.{name} runs and gives {table} a new storage id")
    else:
        expect.text(cr[("moves", name)], "t t", f"with no cursor open, pgcolumnar.{name} runs and moves row 1")


@pytest.mark.parametrize("verb,plan", CASES, ids=CASE_IDS)
def test_the_cursor_has_the_plan_shape(cr, expect, verb, plan):
    name, table, node = verb[0], verb[1], PLANS[plan][0]
    expect.text(cr[("plan", name, plan)], node,
                f"premise: for pgcolumnar.{name}, the cursor over {table} plans as {node}")


@pytest.mark.parametrize("verb,plan", CASES, ids=CASE_IDS)
def test_the_verb_refuses_a_table_an_open_cursor_reads(cr, expect, verb, plan):
    name, table, node = verb[0], verb[1], PLANS[plan][0]
    expect.text(cr[("refusal", name, plan)], "1 ERROR:55006",
                f"pgcolumnar.{name} refuses {table} with 55006 while the session's {node} cursor reads it")


@pytest.mark.parametrize("verb,plan", CASES, ids=CASE_IDS)
def test_the_cursor_refusal_names_the_table(cr, expect, verb, plan):
    name, table, node = verb[0], verb[1], PLANS[plan][0]
    expect.text(cr[("message", name, plan)], f"table|{3000 if table == 't' else 4000}",
                f"the refusal of pgcolumnar.{name} under the session's {node} cursor names the table, "
                f"and the table keeps its rows")


@pytest.mark.parametrize("verb", VERBS, ids=[v[0] for v in VERBS])
def test_after_close_the_verb_runs_in_the_same_transaction(cr, expect, verb):
    name, live = verb[0], verb[3]
    want = 2000 if name == "expire" else live
    expect.text(cr[("close", name)], f"1 t {want}",
                f"after CLOSE, pgcolumnar.{name} runs in the same transaction and keeps the live rows")


def test_no_backend_crashed_under_the_cursor_refusals(cr, expect):
    expect.num(cr["crashes"], 0, "no backend terminated by signal during the scenarios")
