"""Port of test/projections.sh -- the multiple-projections DDL, catalog and read path.

A PROJECTION IS A SECOND COPY OF SOME COLUMNS, and every property here is about the
copy staying honest: it holds the rows the base holds, it loses the rows the base
loses, it survives a vacuum that renumbers every row underneath it, and the planner
only reads it when it can answer the whole query from it.

That makes a wrong projection a WRONG ANSWER rather than a slow one. A scan that reads
a stale projection returns rows the base no longer has, and nothing downstream
re-checks. So the suite is organised by what can make the copy diverge:

    CATALOG    what add_projection records, and what it refuses to record
    FAN-OUT    a write reaching the projection, including deletes
    RECONSTRUCT columns the projection does NOT store, fetched from the base by row
               number -- the linkage that makes a partial projection usable
    PLANNER    when a covering projection is chosen, and when it must not be
    REBUILD    vacuum compacts the base into new row numbers; the projection must
               follow
    MVCC       an old snapshot must not see rows committed after it, through a
               projection scan as much as through the base
    LIFECYCLE  a dropped table's declaration, and a projection added or dropped
               mid-transaction (#304, #875)

FOUR DELIBERATE DIFFERENCES IN MECHANISM, each asserting the same property by a
stronger means.

1.  `pgc_set_hash` becomes `expect.row_set`. The bash compares
    `md5(string_agg(t ORDER BY t))`, which is order-blind by construction; `row_set`
    is order-blind by declaration. A hash mismatch says two hashes differ, a row-set
    mismatch says which row.

2.  `expect_fail` becomes `expect.sqlstate`. The original's helper passes when the
    statement errors AT ALL, so a typo in a table name satisfies it just as well as
    the refusal it is named for. Every code here was MEASURED against this build
    rather than guessed, and they are all distinct:

        duplicate name          42710      add on heap table       42809
        unknown column          42703      drop base               22023
        empty columns           22023      drop unknown            42704
        duplicate column        42701      read_projection base    42704
        sort key not in columns 22023

    This is the one place the port is strictly stronger than its original, and it is
    worth saying which way: the names are the bash suite's, the assertions are not.

3.  The EXPLAIN grep becomes a typed JSON field. `grep -c 'Columnar Projection: pc'`
    is a substring test over text; the plan carries `"Columnar Projection": "pc"` as
    a property, so the port reads the value. For the two NEGATIVE arms it uses
    `expect.plan_marker(absent=True)`, which refuses an empty plan -- a plan that
    never arrived looks exactly like a plan with no projection, and that is the worst
    place for a silent pass.

4.  The second session is a second connection, not a psql on a fifo. The bash drives a
    background `psql -f fifo` and waits by polling its output file for a token, up to
    20 seconds. A second `psycopg` connection makes the wait unnecessary rather than
    shorter: the query returns when it returns. Its two TIMEOUT arms
    (`session A opened snapshot`, `session A responded post-commit`) exist in the
    original only to name the failure, and are carried here as the positive
    assertions they are the negative of.

ARRAYS ARE CAST TO ::text IN SQL. `psycopg` returns a PostgreSQL array as a Python
list, so `{1,2,3}` arrives as `[1, 2, 3]` and a transcribed comparison against the
bash suite's expected `{1,2,3}` fails for a reason that has nothing to do with
projections. Casting in SQL keeps both harnesses reading the same string the server
produced.
"""

import pytest

from pgc_horizon import wait_older_xacts

# The original's magic numbers, named once. Where the bash suite writes 5000 twice and
# 20000 four times, a changed fixture size that moves one and not the other produces an
# arm that still passes and no longer tests what it says.
CATALOG_ROWS = 100
FANOUT_ROWS = 5000
PLANNER_ROWS = 20000
STRIPE_LIMIT = 2000
MULTISTRIPE_ROWS = 7000


# --------------------------------------------------------------------------- helpers

def _one(cur, sql, params=None):
    cur.execute(sql, params)
    row = cur.fetchone()
    return None if row is None else row[0]


def _rows(cur, sql, params=None):
    """-> every row, IN THE ORDER THE SERVER RETURNED THEM.

    Not sorted here. Which comparison is wanted is the assertion's business, and
    sorting in the fetch helper is how a set claim silently becomes an ordered one or
    the reverse.
    """
    cur.execute(sql, params)
    return cur.fetchall()


def _proj(cur, sid, field, where=""):
    """The original's `proj_q`: one field of one projection row, by storage id."""
    return _one(cur, f"SELECT {field} FROM pgcolumnar.projection "
                     f"WHERE storage_id = {sid} {where}")


def _sid(cur, table):
    return _one(cur, "SELECT pgcolumnar.get_storage_id(%s)", (table,))


def _plan(cur, sql):
    """The plan as parsed JSON, so an assertion reads a typed field rather than text.
    After the older transactions are gone: a plan scans a projection only when its
    writer precedes the planning transaction's TransactionXmin (#2291)."""
    wait_older_xacts(cur)
    return _one(cur, f"EXPLAIN (COSTS OFF, FORMAT JSON) {sql}")


def _projection_in_plan(plan):
    """-> the value of the plan's `Columnar Projection` property, or None.

    The NAME, not merely the presence: the bash arm greps for `Columnar Projection:
    pc` and a port that only asserted the property exists would pass for a plan that
    chose a DIFFERENT projection. `plan_marker` deliberately tests presence of a key
    rather than equality of a value, because its usual subject is a count that varies
    -- this value is a name and does not.
    """
    found = []

    def walk(node):
        if isinstance(node, dict):
            if "Columnar Projection" in node:
                found.append(node["Columnar Projection"])
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk(plan)
    return found[0] if found else None


def _plan_field(plan, key):
    """-> the first value of `key` anywhere in a JSON plan, or None."""
    if isinstance(plan, dict):
        if key in plan:
            return plan[key]
        plan = list(plan.values())
    if isinstance(plan, list):
        for v in plan:
            found = _plan_field(v, key)
            if found is not None:
                return found
    return None


def _read_projection(cur, table, name):
    """The projection's rows as the server renders them: columns joined by '|'."""
    return _rows(cur, "SELECT pgcolumnar.read_projection(%s, %s)", (table, name))


# ==================== CATALOG: what add_projection records
#
# The base projection is recorded LAZILY -- it does not exist until the first real
# projection is added, at which point both appear. That is why the "no rows before
# first add" arm is not a tautology: it pins that the catalog is empty rather than
# holding a base row nobody asked for.

@pytest.fixture
def cat(pgc_conn):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE p (a int, b text, c int) USING pgcolumnar")
        cur.execute("INSERT INTO p SELECT g, 'r'||g, g*2 FROM generate_series(1,%s) g",
                    (CATALOG_ROWS,))
    return pgc_conn


def test_the_catalog_is_empty_until_the_first_projection_is_added(cat, expect):
    with cat.cursor() as cur:
        expect.num(_one(cur, "SELECT count(*) FROM p"), CATALOG_ROWS,
                   "table populated")
        sid = _sid(cur, "p")
        expect.text("ok" if sid is not None else "missing", "ok",
                    "storage id resolves")
        expect.num(_proj(cur, sid, "count(*)"), 0,
                   "no projection rows before first add")


def test_the_first_add_records_the_base_and_the_new_projection(cat, expect):
    with cat.cursor() as cur:
        cur.execute("SELECT pgcolumnar.add_projection('p','p1',"
                    "ARRAY['a','c'],ARRAY['c'])")
        sid = _sid(cur, "p")
        expect.num(_proj(cur, sid, "count(*)"), 2,
                   "two rows after first add (base + p1)")

        # ::text on every array, so both harnesses compare the string the server
        # produced rather than a Python list against a brace literal.
        expect.text(_proj(cur, sid, "columns::text", "AND projection_id = 0"),
                    "{1,2,3}", "base id 0 columns are all attrs")
        expect.text(_proj(cur, sid, "sort_key::text", "AND projection_id = 0"),
                    "{}", "base id 0 sort_key empty")
        expect.text(_proj(cur, sid, "name", "AND projection_id = 0"),
                    "base", "base id 0 name")
        expect.text(str(_proj(cur, sid, "proj_storage_id = storage_id",
                              "AND projection_id = 0")), "True",
                    "base proj_storage_id == base")

        expect.num(_proj(cur, sid, "projection_id", "AND name = 'p1'"), 1,
                   "p1 id is 1")
        expect.text(_proj(cur, sid, "columns::text", "AND name = 'p1'"),
                    "{1,3}", "p1 columns")
        expect.text(_proj(cur, sid, "sort_key::text", "AND name = 'p1'"),
                    "{3}", "p1 sort_key")
        expect.text(str(_proj(cur, sid, "proj_storage_id <> storage_id",
                              "AND name = 'p1'")), "True",
                    "p1 has its own storage id")


def test_a_second_projection_may_have_no_sort_key(cat, expect):
    with cat.cursor() as cur:
        cur.execute("SELECT pgcolumnar.add_projection('p','p1',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("SELECT pgcolumnar.add_projection('p','p2',ARRAY['b'])")
        sid = _sid(cur, "p")
        expect.num(_proj(cur, sid, "projection_id", "AND name = 'p2'"), 2,
                   "p2 id is 2")
        expect.text(_proj(cur, sid, "columns::text", "AND name = 'p2'"),
                    "{2}", "p2 columns")
        expect.text(_proj(cur, sid, "sort_key::text", "AND name = 'p2'"),
                    "{}", "p2 sort_key empty")
        expect.num(_one(cur, "SELECT count(DISTINCT proj_storage_id) "
                             f"FROM pgcolumnar.projection WHERE storage_id = {sid}"),
                   3, "distinct storage ids")


# ==================== CATALOG: what it refuses, and with which code
#
# THE ORIGINAL ASSERTS ONLY THAT THE STATEMENT ERRORED. Its `expect_fail` runs the SQL
# and passes on any non-zero exit, so a misspelt table name satisfies every one of
# these eight. The codes below were measured against this build and are distinct, so
# each arm now names the refusal it is for.

REFUSALS = [
    ("duplicate name rejected", "42710",
     "SELECT pgcolumnar.add_projection('p','p1',ARRAY['a'])"),
    ("unknown column rejected", "42703",
     "SELECT pgcolumnar.add_projection('p','px',ARRAY['zzz'])"),
    ("empty columns rejected", "22023",
     "SELECT pgcolumnar.add_projection('p','pe',ARRAY[]::text[])"),
    ("duplicate column rejected", "42701",
     "SELECT pgcolumnar.add_projection('p','pd',ARRAY['a','a'])"),
    ("sort key not in columns", "22023",
     "SELECT pgcolumnar.add_projection('p','ps',ARRAY['a'],ARRAY['b'])"),
    ("drop base rejected", "22023",
     "SELECT pgcolumnar.drop_projection('p','base')"),
    ("drop unknown rejected", "42704",
     "SELECT pgcolumnar.drop_projection('p','nope')"),
]


@pytest.mark.parametrize("name,code,sql", REFUSALS,
                         ids=[r[0] for r in REFUSALS])
def test_a_bad_projection_is_refused_by_its_own_code(cat, expect, name, code, sql):
    import psycopg
    with cat.cursor() as cur:
        cur.execute("SELECT pgcolumnar.add_projection('p','p1',"
                    "ARRAY['a','c'],ARRAY['c'])")
        with pytest.raises(psycopg.Error) as exc:
            cur.execute(sql)
        expect.sqlstate(exc.value, code, name)


def test_a_sort_key_with_no_ordering_is_refused(pgc_conn, expect):
    """add_projection does not check the sort column's type; the writer does, when
    the back-fill builds it (#1341). json has no btree comparison, so the refusal is
    0A000 with the type named, rather than a sort by a comparison that does not
    exist, and nothing of the projection is left declared."""
    import psycopg
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE pjs (id int, j json) USING pgcolumnar")
        cur.execute("INSERT INTO pjs SELECT g, json_build_object('k', g) FROM generate_series(1, 500) g")
    try:
        with pgc_conn.cursor() as cur:
            cur.execute("SELECT pgcolumnar.add_projection('pjs', 'pjp', ARRAY['id','j'], ARRAY['j'])")
        got = "ok"
    except psycopg.Error as e:
        got = e.sqlstate or "?"
    expect.text(got, "0A000", "a projection sorted on a type with no ordering (json) is refused (0A000)")
    with pgc_conn.cursor() as cur:
        expect.num(_one(cur, "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE name = 'pjp'"), 0,
                   "and nothing of it is declared")


def test_a_projection_on_a_heap_table_is_refused(cat, expect):
    """SEPARATE, because it needs a heap table the other refusals do not, and because
    the refusal is about the ACCESS METHOD rather than about the arguments."""
    import psycopg
    with cat.cursor() as cur:
        cur.execute("CREATE TABLE h (x int)")
        with pytest.raises(psycopg.Error) as exc:
            cur.execute("SELECT pgcolumnar.add_projection('h','ph',ARRAY['x'])")
        expect.sqlstate(exc.value, "42809", "add on heap table rejected")


# ==================== DROP, and the back-fill that follows a late add

def test_drop_removes_one_projection_and_leaves_the_rest(cat, expect):
    with cat.cursor() as cur:
        cur.execute("SELECT pgcolumnar.add_projection('p','p1',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("SELECT pgcolumnar.add_projection('p','p2',ARRAY['b'])")
        cur.execute("SELECT pgcolumnar.drop_projection('p','p1')")
        sid = _sid(cur, "p")
        expect.num(_proj(cur, sid, "count(*)", "AND name = 'p1'"), 0,
                   "p1 gone after drop")
        expect.num(_proj(cur, sid, "count(*)"), 2, "base + p2 remain")
        expect.num(_one(cur, "SELECT count(*) FROM p"), CATALOG_ROWS,
                   "table still readable after DDL")


def test_a_projection_added_late_is_back_filled_from_the_existing_rows(cat, expect):
    """p2 is added AFTER the table already holds rows, so its storage must be filled
    from them. Without the back-fill it would be empty and every later fan-out arm
    would still pass."""
    with cat.cursor() as cur:
        cur.execute("SELECT pgcolumnar.add_projection('p','p2',ARRAY['b'])")
        expect.num(_one(cur, "SELECT count(*) FROM pgcolumnar.read_projection('p','p2')"),
                   CATALOG_ROWS, "back-fill: p2 populated from existing rows")
        expect.row_set(_read_projection(cur, "p", "p2"),
                       _rows(cur, "SELECT b FROM p"),
                       "back-fill: p2 matches base (b column)")


# ==================== FAN-OUT: a write reaches the projection
#
# Declared BEFORE the load, so these arms are about the write path rather than the
# back-fill above.

@pytest.fixture
def fanout(pgc_conn):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE fo (a int, b text, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.add_projection('fo','fp',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("SELECT pgcolumnar.add_projection('fo','fq',ARRAY['b'])")
        cur.execute("INSERT INTO fo SELECT g, 'r'||g, (g*7)%%100 "
                    "FROM generate_series(1,%s) g", (FANOUT_ROWS,))
    return pgc_conn


def test_a_write_fans_out_to_every_projection(fanout, expect):
    with fanout.cursor() as cur:
        expect.row_set(_read_projection(cur, "fo", "fp"),
                       _rows(cur, "SELECT a::text || '|' || c::text FROM fo"),
                       "fp fan-out matches base (a,c)")
        expect.row_set(_read_projection(cur, "fo", "fq"),
                       _rows(cur, "SELECT b FROM fo"),
                       "fq fan-out matches base (b)")
        expect.num(_one(cur, "SELECT count(*) FROM pgcolumnar.read_projection('fo','fp')"),
                   _one(cur, "SELECT count(*) FROM fo"),
                   "fp row count matches base")


def test_projection_chunks_carry_skip_metadata(fanout, expect):
    """A sorted projection is only worth choosing if its chunks carry min/max, which is
    what lets the scan skip. Without it the projection is read end to end and the
    planner arm below would still pass."""
    with fanout.cursor() as cur:
        # EVERY zone map, not one (#1339): "n >= 1" held for a projection whose
        # chunks carried min/max in one zone map and not in the rest.
        cur.execute("SELECT count(*) FILTER (WHERE minimum IS NOT NULL), count(*) "
                    "FROM pgcolumnar.zone_map WHERE storage_id = "
                    "(SELECT proj_storage_id FROM pgcolumnar.projection "
                    " WHERE storage_id = pgcolumnar.get_storage_id('fo') AND name='fp')")
        with_minmax, total = cur.fetchone()
        expect.text("yes" if with_minmax == total and total >= 2
                    else f"no ({with_minmax}/{total} zone maps carry min/max)", "yes",
                    "fp chunks carry min/max skip metadata")


def test_a_delete_reaches_the_projection_through_the_base_delete_vector(fanout, expect):
    """The projection has no delete vector of its own: liveness comes from the BASE. So
    a delete that never touches the projection's storage must still remove its rows
    from every read."""
    with fanout.cursor() as cur:
        cur.execute("DELETE FROM fo WHERE a BETWEEN 1000 AND 2000")
        expect.row_set(_read_projection(cur, "fo", "fp"),
                       _rows(cur, "SELECT a::text || '|' || c::text FROM fo"),
                       "fp reflects deletes (a,c)")
        expect.num(_one(cur, "SELECT count(*) FROM pgcolumnar.read_projection('fo','fp')"),
                   _one(cur, "SELECT count(*) FROM fo"),
                   "fp count after delete matches base")


def test_fan_out_spans_more_than_one_row_group(pgc_conn, expect):
    """One row group is the case where a fan-out bug cannot show: the projection's
    row numbering only has to agree with the base ACROSS groups."""
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE fo2 (a int, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('fo2', stripe_row_limit => %s)",
                    (STRIPE_LIMIT,))
        cur.execute("SELECT pgcolumnar.add_projection('fo2','fp2',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("INSERT INTO fo2 SELECT g, (g*13)%%1000 "
                    "FROM generate_series(1,%s) g", (MULTISTRIPE_ROWS,))
        expect.row_set(_read_projection(cur, "fo2", "fp2"),
                       _rows(cur, "SELECT a::text || '|' || c::text FROM fo2"),
                       "fp2 multi-stripe fan-out matches base")
        groups = _one(cur,
                      "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = "
                      "(SELECT proj_storage_id FROM pgcolumnar.projection "
                      " WHERE storage_id = pgcolumnar.get_storage_id('fo2') "
                      " AND name='fp2')")
        # 0 and 1 are different failures: no projection storage at all, against a
        # projection that exists and did not span. `no` said neither.
        expect.text("yes" if groups >= 2 else f"no ({groups} row group(s))", "yes",
                    "fp2 spans multiple projection row groups")


def test_the_base_projection_cannot_be_read_by_name(fanout, expect):
    """`base` names a catalog row, not something `read_projection` addresses."""
    import psycopg
    with fanout.cursor() as cur:
        with pytest.raises(psycopg.Error) as exc:
            cur.execute("SELECT pgcolumnar.read_projection('fo','base')")
        expect.sqlstate(exc.value, "42704", "read_projection base rejected")


# ==================== RECONSTRUCT: columns the projection does not store
#
# `rp` stores (a,c) and the base has (a,b,c), so reading b means going back to the base
# BY THE PROJECTION'S STORED ROW NUMBER. That linkage is the thing under test; the
# NULLs and the delete are there because a row number that drifts shows up first where
# rows are missing or values are absent.

@pytest.fixture
def recon(pgc_conn):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE rc (a int, b text, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.add_projection('rc','rp',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("INSERT INTO rc SELECT g, 'r'||g, (g*7)%%100 "
                    "FROM generate_series(1,%s) g", (FANOUT_ROWS,))
    return pgc_conn


def test_columns_the_projection_lacks_are_reconstructed_from_the_base(recon, expect):
    with recon.cursor() as cur:
        expect.row_set(
            _rows(cur, "SELECT pgcolumnar.reconstruct_via_projection('rc','rp')"),
            _rows(cur, "SELECT a::text || '|' || b || '|' || c::text FROM rc"),
            "reconstruct full row matches base")


def test_reconstruction_survives_deletes_and_nulls(recon, expect):
    with recon.cursor() as cur:
        cur.execute("INSERT INTO rc VALUES (99991, NULL, NULL), (99992, 'x', NULL)")
        cur.execute("DELETE FROM rc WHERE a BETWEEN 2000 AND 3000")
        expect.row_set(
            _rows(cur, "SELECT pgcolumnar.reconstruct_via_projection('rc','rp')"),
            _rows(cur, r"SELECT coalesce(a::text,'\N') || '|' || "
                       r"coalesce(b,'\N') || '|' || coalesce(c::text,'\N') FROM rc"),
            "reconstruct matches base after delete + NULLs")
        expect.num(
            _one(cur, "SELECT count(*) FROM "
                      "pgcolumnar.reconstruct_via_projection('rc','rp')"),
            _one(cur, "SELECT count(*) FROM rc"),
            "reconstruct row count matches base")


# ==================== PLANNER: when a covering projection is chosen
#
# A HEAP TABLE HOLDING THE SAME ROWS IS THE ORACLE. Asserting only that the plan chose
# the projection says nothing about the rows it returned, and the failure this pair
# exists for is a plan that looks right over a projection that is wrong.

@pytest.fixture
def planner(pgc_conn):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ps (a int, b text, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('ps', stripe_row_limit => 2500, "
                    "chunk_group_row_limit => 1000)")
        cur.execute("SELECT pgcolumnar.add_projection('ps','pc',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("INSERT INTO ps SELECT g, 'r'||g, (g*7)%%1000 "
                    "FROM generate_series(1,%s) g", (PLANNER_ROWS,))
        cur.execute("ANALYZE ps")
        cur.execute("CREATE TABLE ps_h (a int, b text, c int) USING heap")
        cur.execute("INSERT INTO ps_h SELECT g, 'r'||g, (g*7)%%1000 "
                    "FROM generate_series(1,%s) g", (PLANNER_ROWS,))
    return pgc_conn


COVERING = "SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200"
COVERING_H = "SELECT a, c FROM ps_h WHERE c BETWEEN 100 AND 200"


def test_a_covering_sort_key_query_reads_the_projection(planner, expect):
    with planner.cursor() as cur:
        expect.text(_projection_in_plan(_plan(cur, COVERING)), "pc",
                    "projection chosen for covering + sort-key query")
        expect.row_set(_rows(cur, COVERING), _rows(cur, COVERING_H),
                       "projection-scan results match heap oracle")
        # `rows`, not `text(str(...))`. Comparing the repr of two lists reports "these
        # two strings differ" where `rows` names the differing row -- the same weakness
        # as comparing hashes, wearing a Python spelling.
        expect.rows(_rows(cur, "SELECT count(*), sum(a) FROM ps "
                               "WHERE c BETWEEN 100 AND 200"),
                    _rows(cur, "SELECT count(*), sum(a) FROM ps_h "
                               "WHERE c BETWEEN 100 AND 200"),
                    "aggregate over projection scan matches oracle")
        # THE EXECUTOR, NOT THE PLANNER (#1339). The first arm reads the name from
        # EXPLAIN, which takes it before the executor decides what to open, and the
        # two oracle arms pass whichever storage is read. So a scan that EXPLAINs as
        # `pc` and reads the base passed all three. Executed, the sorted projection
        # lets the reader skip the vectors outside 100..200 and the filter sees only
        # part of the table; the base, unsorted on c, sends every row to the filter.
        # Measured on PG17: 5980 removed against 17980 for the base.
        analyzed = _one(cur, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF, "
                             "FORMAT JSON) " + COVERING)
        removed = _plan_field(analyzed, "Rows Removed by Filter")
        outside = _one(cur, "SELECT count(*) FROM ps_h WHERE NOT (c BETWEEN 100 AND 200)")
        expect.text(
            "unread" if removed is None
            else ("fewer" if removed < outside else f"all {removed} of {outside}"),
            "fewer",
            "executing it reads the projection, so the filter sees fewer rows than "
            "the base holds")


def test_the_guc_is_an_off_switch(planner, expect):
    with planner.cursor() as cur:
        cur.execute("SET pgcolumnar.enable_projection_scan=off")
        # absent=True rather than a None check, because it refuses an EMPTY plan:
        # a plan that never arrived looks exactly like one carrying no projection.
        expect.plan_marker(_plan(cur, COVERING), "Columnar Projection", absent=True,
                           name="GUC off: no projection scan")
        cur.execute("RESET pgcolumnar.enable_projection_scan")


def test_a_query_naming_an_uncovered_column_falls_back_to_the_base(planner, expect):
    """`b` is not in `pc`, so the projection cannot answer the query and must not be
    chosen. Choosing it anyway would drop the column, not merely cost more."""
    with planner.cursor() as cur:
        expect.plan_marker(
            _plan(cur, "SELECT a, b, c FROM ps WHERE c BETWEEN 100 AND 200"),
            "Columnar Projection", absent=True,
            name="non-covering query (references b) uses the base")


def test_a_projection_scan_reflects_deletes(planner, expect):
    with planner.cursor() as cur:
        cur.execute("DELETE FROM ps   WHERE a BETWEEN 5000 AND 6000")
        cur.execute("DELETE FROM ps_h WHERE a BETWEEN 5000 AND 6000")
        expect.row_set(_rows(cur, COVERING), _rows(cur, COVERING_H),
                       "projection scan matches oracle after delete")
        # WHAT THE UNRESTRICTED QUERY READS (#1339). This arm was named "full-range
        # projection scan", but the planner considers a projection only when its first
        # sort-key column is restricted, so it read the base. Measured: even
        # `WHERE c BETWEEN 0 AND 999`, which keeps every row, plans the base, because
        # the projection prunes nothing. The arm above is the one that reads the
        # projection after the delete; this one is named for what it reads, and the
        # plan is asserted so the name cannot drift from it again.
        expect.text(str(_projection_in_plan(_plan(cur, "SELECT a, c FROM ps"))), "None",
                    "an unrestricted query reads the base, not the projection")
        expect.row_set(_rows(cur, "SELECT a, c FROM ps"),
                       _rows(cur, "SELECT a, c FROM ps_h"),
                       "an unrestricted base scan matches oracle after delete")


# ==================== REBUILD: vacuum renumbers every row underneath the projection
#
# `pgcolumnar.vacuum` compacts the base into FRESH STORAGE with new row numbers. A
# projection that survived unchanged would now be keyed to numbers that mean something
# else, which is why "still exists" and "still chosen" are not enough on their own and
# every arm here is paired with the heap oracle.

@pytest.fixture
def vac(pgc_conn):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE pv (a int, b text, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('pv', stripe_row_limit => 2500, "
                    "chunk_group_row_limit => 1000)")
        cur.execute("SELECT pgcolumnar.add_projection('pv','pvp',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("INSERT INTO pv SELECT g, 'r'||g, (g*7)%%1000 "
                    "FROM generate_series(1,%s) g", (PLANNER_ROWS,))
        cur.execute("DELETE FROM pv WHERE a BETWEEN 5000 AND 8000")
        cur.execute("ANALYZE pv")
        cur.execute("CREATE TABLE pv_h (a int, b text, c int) USING heap")
        cur.execute("INSERT INTO pv_h SELECT g, 'r'||g, (g*7)%%1000 "
                    "FROM generate_series(1,%s) g WHERE g NOT BETWEEN 5000 AND 8000",
                    (PLANNER_ROWS,))
    return pgc_conn


def test_vacuum_rebuilds_the_projection_against_the_compacted_base(vac, expect):
    with vac.cursor() as cur:
        cur.execute("SELECT pgcolumnar.vacuum('pv')")
        expect.num(_one(cur, "SELECT count(*) FROM pgcolumnar.projection "
                             "WHERE storage_id = pgcolumnar.get_storage_id('pv') "
                             "AND name='pvp'"), 1,
                   "projection survives vacuum")
        expect.row_set(_read_projection(cur, "pv", "pvp"),
                       _rows(cur, "SELECT a::text || '|' || c::text FROM pv_h"),
                       "read_projection matches base after vacuum")
        expect.text(_projection_in_plan(
                        _plan(cur, "SELECT a, c FROM pv WHERE c BETWEEN 100 AND 200")),
                    "pvp", "planner still uses projection after vacuum")
        expect.row_set(_rows(cur, "SELECT a, c FROM pv WHERE c BETWEEN 100 AND 200"),
                       _rows(cur, "SELECT a, c FROM pv_h WHERE c BETWEEN 100 AND 200"),
                       "projection-scan matches oracle after vacuum")
        expect.row_set(
            _rows(cur, "SELECT pgcolumnar.reconstruct_via_projection('pv','pvp')"),
            _rows(cur, "SELECT a::text||'|'||b||'|'||c::text FROM pv_h"),
            "reconstruct (a,b,c) matches base after vacuum")


def test_a_second_vacuum_renumbers_again_and_stays_correct(vac, expect):
    """ONCE IS NOT THE PROPERTY. A rebuild that reads the pre-vacuum numbering is right
    the first time and wrong the second, so the suite vacuums twice."""
    with vac.cursor() as cur:
        cur.execute("SELECT pgcolumnar.vacuum('pv')")
        cur.execute("DELETE FROM pv   WHERE a BETWEEN 100 AND 200")
        cur.execute("DELETE FROM pv_h WHERE a BETWEEN 100 AND 200")
        cur.execute("SELECT pgcolumnar.vacuum('pv')")
        expect.row_set(_read_projection(cur, "pv", "pvp"),
                       _rows(cur, "SELECT a::text || '|' || c::text FROM pv_h"),
                       "projection matches base after second vacuum")


# ==================== MVCC: an old snapshot, through a projection scan
#
# The projection stripe list AND the base liveness check both have to use the QUERY
# snapshot. If either used a current one, a REPEATABLE READ transaction would see rows
# committed after it -- through the projection only, which is the case no single-session
# test can reach.
#
# A SECOND CONNECTION, not a psql on a fifo. The original sends statements down a fifo
# to a background psql and polls its output file for a token, retrying 200 times at
# 0.1s. Here the second connection's query returns when it returns, so the two arms the
# original carries for the polling TIMEOUT are asserted as the positive facts they are
# the negative of.

def test_an_old_snapshot_never_sees_rows_committed_after_it(pgc_conn, expect):
    import psycopg

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE pm (a int, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.add_projection('pm','pmp',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("INSERT INTO pm SELECT g, g FROM generate_series(1,10000) g")
        schema = _one(cur, "SELECT current_schema()")
        dsn = pgc_conn.info.dsn

    COUNT = "SELECT count(a) FROM pm WHERE c BETWEEN 1 AND 20000"

    # THE PLAN THE ARMS BELOW NAME (#1339). Four of them say "via projection" or
    # "projection scan", and nothing asked how COUNT plans. Planned on the base, every
    # one of them passes whatever the projection scan does with the snapshot.
    with pgc_conn.cursor() as cur:
        cur.execute("SET pgcolumnar.enable_projection_scan = on")
        expect.text(_projection_in_plan(_plan(cur, COUNT)) or "none", "pmp",
                    "the old-snapshot count is planned as a projection scan")

    def answer(ac):
        """-> session A's count, or the error that stopped it.

        The shell suite's two timeout arms fail when session A gives no count. Here a
        statement_timeout stands in for its 20-second poll, and an error is caught
        rather than raised, so those two arms read what they say: that A answered.
        """
        try:
            return _one(ac, COUNT)
        except psycopg.Error as exc:
            ac.connection.rollback()
            return exc

    def answered(reading):
        return ("answered" if not isinstance(reading, psycopg.Error)
                else f"no answer: {reading.sqlstate}")

    a = psycopg.connect(dsn, autocommit=False)
    try:
        with a.cursor() as ac:
            # The fixture's schema is per-CONNECTION, so session A must be pointed at
            # the same one or it would read a different (absent) table.
            ac.execute(f'SET search_path TO "{schema}", public')
            ac.execute("SET pgcolumnar.enable_projection_scan = on")
            ac.execute("SET statement_timeout = '20s'")
            ac.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")

            base = answer(ac)
            expect.text(answered(base), "answered", "session A opened snapshot")
            expect.num(base, 10000,
                       "session A baseline via projection sees batch 1")

            with pgc_conn.cursor() as cur:
                cur.execute("INSERT INTO pm SELECT g, g "
                            "FROM generate_series(10001,20000) g")

            after = answer(ac)
            expect.text(answered(after), "answered", "session A responded post-commit")
            expect.num(after, 10000,
                       "old snapshot projection scan does not see post-snapshot rows")
        a.commit()

        with a.cursor() as ac:
            expect.num(_one(ac, COUNT), 20000,
                       "new snapshot projection scan sees both batches")
    finally:
        a.close()


# ==================== MVCC: a snapshot older than a projection's storage does not plan it
#
# The planner reads pgcolumnar.projection with a catalog snapshot, so a transaction
# whose snapshot predates add_projection still found the new projection and planned
# it. The projection's row groups were written by the add_projection transaction,
# which that snapshot cannot see, so the scan returned no rows and no error while
# the base answered (#2291). The same holds for every path that writes a
# projection's storage anew: rebuild_projections, the ALTER TABLE that materializes
# a declared projection, and the vacuum rewrites. The planner now skips a projection
# whose catalog row's xmin does not precede TransactionXmin, as heap does for an
# index with indcheckxmin.
#
# Each arm compares the answer with projection scans on against the answer with
# them off, in the same snapshot, by count and md5 over the sorted rows. Every table
# carries an older projection on b, so its base projection row predates the snapshot
# under test and cannot stand in for the new one. Separate connections, as in the
# arm above; each sets a 20 s statement_timeout so nothing here can hang.

_OSN_Q = ("SELECT count(*) || ':' || coalesce(md5(string_agg(a || '|' || c, ',' "
          "ORDER BY a, c)), '-') FROM {t} WHERE c BETWEEN 100 AND 200")

_OSN_FUNCTIONS = r"""
CREATE FUNCTION osn_plan(stmt text) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE l text; r text := 'none';
BEGIN
    FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || stmt LOOP
        IF l ~ 'Columnar Projection: ' THEN r := substring(l from 'Columnar Projection: (\S+)'); END IF;
    END LOOP;
    RETURN r;
END $f$;
CREATE FUNCTION osn_state(stmt text) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
    EXECUTE stmt;
    RETURN 'ok';
EXCEPTION WHEN OTHERS THEN
    RETURN SQLSTATE;
END $f$;
CREATE FUNCTION osn_probe(t regclass) RETURNS text STABLE LANGUAGE plpgsql AS $f$
DECLARE
    q text := format('SELECT count(*) || '':'' || coalesce(md5(string_agg(a || ''|'' || c, '','' ORDER BY a, c)), ''-'') FROM %s WHERE c BETWEEN 100 AND 200', t);
    r_on text; r_off text;
BEGIN
    PERFORM set_config('pgcolumnar.enable_projection_scan', 'on', true);
    EXECUTE q INTO r_on;
    PERFORM set_config('pgcolumnar.enable_projection_scan', 'off', true);
    EXECUTE q INTO r_off;
    PERFORM set_config('pgcolumnar.enable_projection_scan', 'on', true);
    RETURN r_on || ' / ' || r_off;
END $f$;
CREATE FUNCTION osn_gate(g int, t regclass) RETURNS text STABLE LANGUAGE plpgsql AS $f$
BEGIN
    IF g = 1 THEN RETURN ''; END IF;
    PERFORM pg_advisory_lock(2291);
    PERFORM pg_advisory_unlock(2291);
    RETURN osn_probe(t);
END $f$;
"""


def _osn_setup(pgc_conn, *tables):
    """The helper functions, and per table 20000 rows with an older projection on b.
    -> (dsn, schema)."""
    with pgc_conn.cursor() as cur:
        cur.execute(_OSN_FUNCTIONS)
        for t in tables:
            cur.execute(f"CREATE TABLE {t} (a int, b text, c int) USING pgcolumnar")
            cur.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000, "
                        "chunk_group_row_limit => 500)")
            cur.execute(f"SELECT pgcolumnar.add_projection('{t}', '{t}_b', ARRAY['b'])")
            cur.execute(f"INSERT INTO {t} SELECT g, repeat('r', 200) || g, (g * 7) % 1000 "
                        "FROM generate_series(1, 20000) g")
            cur.execute(f"ANALYZE {t}")
        return pgc_conn.info.dsn, _one(cur, "SELECT current_schema()")


def _osn_session(dsn, schema):
    """An autocommit connection, so each test says BEGIN and COMMIT itself: psycopg's
    own BEGIN would come first and leave the isolation level unset."""
    import psycopg
    c = psycopg.connect(dsn, autocommit=True)
    c.execute(f'SET search_path TO "{schema}", public')
    c.execute("SET statement_timeout = '20s'")
    return c


def _osn_one(conn, sql, params=None):
    row = conn.execute(sql, params).fetchone()
    return None if row is None else row[0]


def _osn_addp(pgc_conn, t):
    with pgc_conn.cursor() as cur:
        cur.execute(f"SELECT pgcolumnar.add_projection('{t}', 'p', ARRAY['a','c'], ARRAY['c'])")


def _osn_answers(conn, t):
    """-> (plan, on, off) in conn's open transaction."""
    q = _OSN_Q.format(t=t)
    plan = _osn_one(conn, "SELECT osn_plan(%s)", (q,))
    on = _osn_one(conn, q)
    conn.execute("SET LOCAL pgcolumnar.enable_projection_scan = off")
    off = _osn_one(conn, q)
    conn.execute("SET LOCAL pgcolumnar.enable_projection_scan = on")
    return plan, on, off


def _osn_fresh(pgc_conn, t):
    """-> (plan, answer) from a statement that starts now, once no older
    transaction is running."""
    wait_older_xacts(pgc_conn)
    q = _OSN_Q.format(t=t)
    with pgc_conn.cursor() as cur:
        return _one(cur, "SELECT osn_plan(%s)", (q,)), _one(cur, q)


def _osn_split(probe):
    """osn_probe's "on / off" -> (on, off)."""
    on, _, off = probe.partition(" / ")
    return on, off


def test_a_repeatable_read_snapshot_older_than_add_projection_does_not_plan_it(pgc_conn, expect):
    """The issue's shape. The prepared statement is planned while the projection is
    skipped; after COMMIT the next transaction must replan it rather than keep the
    plan without the projection."""
    dsn, schema = _osn_setup(pgc_conn, "osn_rr")
    a = _osn_session(dsn, schema)
    try:
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        base = _osn_one(a, _OSN_Q.format(t="osn_rr"))
        _osn_addp(pgc_conn, "osn_rr")
        plan, on, off = _osn_answers(a, "osn_rr")
        a.execute(f"PREPARE osn_prep AS {_OSN_Q.format(t='osn_rr')}")
        prep_in = _osn_one(a, "SELECT osn_plan('EXECUTE osn_prep')")
        a.execute("COMMIT")
        wait_older_xacts(pgc_conn)
        prep_after = _osn_one(a, "SELECT osn_plan('EXECUTE osn_prep')")
    finally:
        a.close()
    fplan, fon = _osn_fresh(pgc_conn, "osn_rr")
    expect.text(f"{base.split(':')[0]}|{off}", f"2020|{base}",
                "#2291 premise: with projection scans off, a REPEATABLE READ snapshot taken before"
                " add_projection gives the 2020 rows it gave before")
    expect.text(plan, "none",
                "a REPEATABLE READ snapshot older than add_projection does not plan the new projection (#2291)")
    expect.text(on, off,
                "a REPEATABLE READ snapshot older than add_projection answers as with projection scans off (#2291)")
    expect.text(fplan, "p",
                "control: a session that starts after add_projection plans Columnar Projection: p (#2291)")
    expect.text(fon, off,
                "control: and its projection scan answers as the old snapshot did with projection scans off (#2291)")
    expect.text(prep_in, "none",
                "a statement prepared in that old snapshot is planned without the projection (#2291)")
    expect.text(prep_after, "p",
                "a plan made while the projection was skipped is replanned in the next transaction (#2291)")


def test_a_cursor_declared_before_add_projection_that_plans_at_fetch(pgc_conn, expect):
    """osn_probe runs under the cursor's snapshot, and plans its query only at FETCH,
    after add_projection has committed."""
    dsn, schema = _osn_setup(pgc_conn, "osn_cur")
    a = _osn_session(dsn, schema)
    try:
        a.execute("BEGIN")
        a.execute("DECLARE osn_c CURSOR FOR SELECT osn_probe('osn_cur')")
        _osn_addp(pgc_conn, "osn_cur")
        on, off = _osn_split(_osn_one(a, "FETCH ALL FROM osn_c"))
        a.execute("COMMIT")
    finally:
        a.close()
    expect.text(off.split(":")[0], "2020",
                "#2291 premise: with projection scans off, a cursor declared before add_projection sees 2020 rows"
                " at FETCH")
    expect.text(on, off,
                "a cursor declared before add_projection, planning the table at FETCH, answers as with projection"
                " scans off (#2291)")


def test_a_long_statement_that_plans_the_table_after_add_projection(pgc_conn, expect):
    """The statement's snapshot is taken at its start; it plans the table at its
    second row, held there by advisory lock 2291 until add_projection has committed."""
    import threading
    import time
    dsn, schema = _osn_setup(pgc_conn, "osn_long")
    hold = _osn_session(dsn, schema)
    out = {}

    def run_long():
        import psycopg
        try:
            with _osn_session(dsn, schema) as c:
                out["got"] = _osn_one(c, "SELECT string_agg(osn_gate(g, 'osn_long'), '') "
                                     "FROM generate_series(1, 2) g")
        except psycopg.Error as exc:
            out["got"] = f"no answer: {exc.sqlstate}"

    try:
        hold.execute("SELECT pg_advisory_lock(2291)")
        held = _osn_one(hold, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2291"
                          " AND granted AND pid = pg_backend_pid()")
        th = threading.Thread(target=run_long)
        th.start()
        waited = "no"
        with pgc_conn.cursor() as cur:
            for _ in range(200):
                if _one(cur, "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2291"
                             " AND NOT granted") == 1:
                    waited = "yes"
                    break
                time.sleep(0.05)
        _osn_addp(pgc_conn, "osn_long")
        hold.execute("SELECT pg_advisory_unlock(2291)")
        th.join(60)
    finally:
        hold.close()
    on, off = _osn_split(out.get("got", "no answer"))
    expect.text(f"{held}|{waited}|{off.split(':')[0]}", "1|yes|2020",
                "#2291 premise: the long statement waited at its gate while add_projection ran, and with projection"
                " scans off sees 2020 rows")
    expect.text(on, off,
                "a statement that started before add_projection, planning the table after it, answers as with"
                " projection scans off (#2291)")


def test_a_snapshot_whose_xmin_is_add_projections_own_xid(pgc_conn, expect):
    """The boundary: a snapshot taken while add_projection's transaction was still
    open, so its xmin IS that transaction's xid. Equal is not visible."""
    dsn, schema = _osn_setup(pgc_conn, "osn_bnd")
    w = _osn_session(dsn, schema)
    a = _osn_session(dsn, schema)
    try:
        w.execute("BEGIN")
        w.execute("SELECT pgcolumnar.add_projection('osn_bnd', 'p', ARRAY['a','c'], ARRAY['c'])")
        xid = str(_osn_one(w, "SELECT pg_current_xact_id()"))
        # Every transaction older than add_projection's must be gone before the
        # snapshot, or it, not add_projection, is the snapshot's xmin.
        wait_older_xacts(pgc_conn, int(xid) % 4294967296)
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        xmin = str(_osn_one(a, "SELECT pg_snapshot_xmin(pg_current_snapshot())"))
        w.execute("COMMIT")
        done = _osn_one(w, "SELECT count(*) FROM pgcolumnar.projection WHERE name = 'p' AND storage_id ="
                       " pgcolumnar.get_storage_id('osn_bnd')")
        plan, on, off = _osn_answers(a, "osn_bnd")
        a.execute("COMMIT")
    finally:
        a.close()
        w.close()
    expect.text(f"{xmin}|{done}|{off.split(':')[0]}", f"{xid}|1|2020",
                "#2291 premise: the snapshot's xmin is add_projection's own xid, and with projection scans off it"
                " sees 2020 rows")
    expect.text(on, off,
                "a snapshot whose xmin is add_projection's own xid answers as with projection scans off (#2291)")


def test_a_plan_cached_by_a_newer_statement_under_an_older_cursors_snapshot(pgc_conn, expect):
    """osn_cached's query is static SQL, so plpgsql keeps its plan. The cursor is
    declared first; the SELECT after add_projection plans and caches; the FETCH then
    runs that cached plan under the cursor's older snapshot. This is why the test is
    against TransactionXmin and not the current snapshot."""
    dsn, schema = _osn_setup(pgc_conn, "osn_cache")
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE FUNCTION osn_cached() RETURNS text STABLE LANGUAGE plpgsql AS $f$ BEGIN "
                    f"RETURN ({_OSN_Q.format(t='osn_cache')}); END $f$")
    a = _osn_session(dsn, schema)
    try:
        a.execute("BEGIN")
        a.execute("DECLARE osn_cc CURSOR FOR SELECT osn_cached()")
        _osn_addp(pgc_conn, "osn_cache")
        new = _osn_one(a, "SELECT osn_cached()")
        old = _osn_one(a, "FETCH ALL FROM osn_cc")
        a.execute("COMMIT")
    finally:
        a.close()
    expect.text(new.split(":")[0], "2020",
                "#2291 premise: a statement after add_projection, in the cursor's transaction, sees 2020 rows")
    expect.text(old, new,
                "a plan cached by a newer statement does not read the projection under an older cursor's snapshot"
                " (#2291)")


def test_the_transaction_that_adds_a_projection(pgc_conn, expect):
    """Its later statements see the projection's storage, so they plan it (#2273
    measured that such a scan answers as the base does). A cursor it declared before
    add_projection does not see that storage, so when the cursor plans the table at
    FETCH it must plan the base."""
    dsn, schema = _osn_setup(pgc_conn, "osn_own")
    a = _osn_session(dsn, schema)
    try:
        a.execute("BEGIN")
        a.execute("DECLARE osn_oc CURSOR FOR SELECT osn_probe('osn_own')")
        a.execute("SELECT pgcolumnar.add_projection('osn_own', 'p', ARRAY['a','c'], ARRAY['c'])")
        plan = _osn_one(a, "SELECT osn_plan(%s)", (_OSN_Q.format(t="osn_own"),))
        on, off = _osn_split(_osn_one(a, "FETCH ALL FROM osn_oc"))
        a.execute("COMMIT")
    finally:
        a.close()
    expect.text(plan, "p", "the transaction that added a projection plans it in its next statement (#2291)")
    expect.text(off.split(":")[0], "2020",
                "#2291 premise: with projection scans off, a cursor declared before add_projection in the same"
                " transaction sees 2020 rows at FETCH")
    expect.text(on, off,
                "a cursor declared before add_projection in the same transaction, planning the table at FETCH,"
                " answers as with projection scans off (#2291)")


def _osn_rr_around(pgc_conn, t, stmt):
    """-> (base, plan, on, off): a REPEATABLE READ snapshot taken on t, then stmt
    from another session, then the three answers in the old snapshot."""
    dsn, schema = pgc_conn.info.dsn, None
    with pgc_conn.cursor() as cur:
        schema = _one(cur, "SELECT current_schema()")
    a = _osn_session(dsn, schema)
    try:
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        base = _osn_one(a, _OSN_Q.format(t=t))
        with pgc_conn.cursor() as cur:
            cur.execute(stmt)
        plan, on, off = _osn_answers(a, t)
        a.execute("COMMIT")
    finally:
        a.close()
    return base, plan, on, off


def test_a_snapshot_older_than_rebuild_projections(pgc_conn, expect):
    """rebuild_projections materializes a declaration that has no storage."""
    _osn_setup(pgc_conn, "osn_reb")
    with pgc_conn.cursor() as cur:
        cur.execute("INSERT INTO pgcolumnar.projection_declaration VALUES "
                    "('osn_reb'::regclass, 'p', ARRAY['a','c'], ARRAY['c'])")
    base, plan, on, off = _osn_rr_around(pgc_conn, "osn_reb",
                                         "SELECT pgcolumnar.rebuild_projections('osn_reb')")
    fplan, _ = _osn_fresh(pgc_conn, "osn_reb")
    expect.text(f"{base.split(':')[0]}|{off}", f"2020|{base}",
                "#2291 premise: with projection scans off, a REPEATABLE READ snapshot taken before rebuild_projections gives"
                " the 2020 rows it gave before")
    expect.text(fplan, "p", "control: after rebuild_projections a new session plans Columnar Projection: p (#2291)")
    expect.text(on, off,
                "a REPEATABLE READ snapshot older than rebuild_projections answers as with projection scans off"
                " (#2291)")


def test_a_snapshot_older_than_an_alter_table_that_materializes_a_projection(pgc_conn, expect):
    """A metadata-only ALTER TABLE on a table whose declared projection has no storage
    materializes it (PgColumnarRerecordProjectionsAfterRewrite)."""
    _osn_setup(pgc_conn, "osn_alt")
    with pgc_conn.cursor() as cur:
        cur.execute("INSERT INTO pgcolumnar.projection_declaration VALUES "
                    "('osn_alt'::regclass, 'p', ARRAY['a','c'], ARRAY['c'])")
    base, plan, on, off = _osn_rr_around(pgc_conn, "osn_alt",
                                         "ALTER TABLE osn_alt ALTER COLUMN a SET STATISTICS 200")
    fplan, _ = _osn_fresh(pgc_conn, "osn_alt")
    expect.text(f"{base.split(':')[0]}|{off}", f"2020|{base}",
                "#2291 premise: with projection scans off, a REPEATABLE READ snapshot taken before the ALTER TABLE gives"
                " the 2020 rows it gave before")
    expect.text(fplan, "p", "control: after the ALTER TABLE a new session plans Columnar Projection: p (#2291)")
    expect.text(on, off,
                "a REPEATABLE READ snapshot older than an ALTER TABLE that materialized a declared projection"
                " answers as with projection scans off (#2291)")


def test_a_snapshot_older_than_pgcolumnar_vacuum(pgc_conn, expect):
    """pgcolumnar.vacuum rewrites the base and every projection under new storage ids.
    It takes ACCESS EXCLUSIVE, so the old snapshot is taken without touching the
    table. The base rewrite is not visible to that snapshot either, so since #2298 a
    read of the table from it is refused with 40001 rather than answered with no
    rows, with projection scans on or off. The planner arm is #2291's; the refusal
    is #2298's (test_rewrite_snapshot.py covers its other paths)."""
    dsn, schema = _osn_setup(pgc_conn, "osn_vac")
    _osn_addp(pgc_conn, "osn_vac")
    with pgc_conn.cursor() as cur:
        cur.execute("DELETE FROM osn_vac WHERE a <= 3000")
    a = _osn_session(dsn, schema)
    try:
        a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        snap = _osn_one(a, "SELECT 1")
        with pgc_conn.cursor() as cur:
            cur.execute("SELECT pgcolumnar.vacuum('osn_vac')")
        q = _OSN_Q.format(t="osn_vac")
        plan = _osn_one(a, "SELECT osn_plan(%s)", (q,))
        on = _osn_one(a, "SELECT osn_state(%s)", (q,))
        a.execute("SET LOCAL pgcolumnar.enable_projection_scan = off")
        off = _osn_one(a, "SELECT osn_state(%s)", (q,))
        a.execute("SET LOCAL pgcolumnar.enable_projection_scan = on")
        a.execute("COMMIT")
    finally:
        a.close()
    fplan, _ = _osn_fresh(pgc_conn, "osn_vac")
    expect.num(snap, 1, "#2291 premise: the old snapshot was open before pgcolumnar.vacuum")
    expect.text(fplan, "p", "control: after pgcolumnar.vacuum a new session plans Columnar Projection: p (#2291)")
    expect.text(plan, "none",
                "a snapshot older than pgcolumnar.vacuum does not plan the projection the vacuum rewrote (#2291)")
    expect.text(f"{on}|{off}", "40001|40001",
                "a snapshot older than pgcolumnar.vacuum is refused with 40001, with projection scans on and off"
                " (#2291, #2298)")


# ==================== LIFECYCLE: a dropped table must not orphan its declaration
#
# `pgcolumnar.projection_declaration` is keyed by regclass and is DUMPED, so a row left
# behind by a dropped table holds a regclass that no longer resolves. That is not
# confined to the dropped table: `rebuild_projections()` resolves `pd.rel` for every
# declaration, and resolving a dropped relation raises -- so one orphan used to abort
# the rebuild for every other table in the database (#304).

def test_dropping_a_table_removes_only_its_own_declaration(pgc_conn, expect):
    with pgc_conn.cursor() as cur:
        for t in ("od1", "od2"):
            cur.execute(f"CREATE TABLE {t} (id int, v text) USING pgcolumnar")
            cur.execute(f"INSERT INTO {t} SELECT g, md5(g::text) "
                        "FROM generate_series(1,500) g")
            cur.execute("SELECT pgcolumnar.add_projection(%s,%s,"
                        "ARRAY['id','v'],ARRAY['id'])", (t, t + "_p"))

        declared = ("SELECT count(*) FROM pgcolumnar.projection_declaration "
                    "WHERE rel::text IN ('od1','od2')")
        expect.num(_one(cur, declared), 2, "two declared projections to start")

        cur.execute("DROP TABLE od1")
        expect.num(_one(cur, declared), 1,
                   "DROP TABLE removes its declaration (#304)")
        expect.text(_one(cur, "SELECT name FROM pgcolumnar.projection_declaration "
                              "WHERE rel::text = 'od2'"), "od2_p",
                    "and leaves the other table's declaration alone")
        expect.num(_one(cur, "SELECT pgcolumnar.rebuild_projections()"), 0,
                   "so a rebuild still works for the rest of the database")


def test_the_rebuild_repairs_an_orphan_rather_than_aborting_on_it(pgc_conn, expect):
    """A database created by the build that shipped WITHOUT the drop hook already holds
    orphans, so removing the hook's cause is not enough -- the rebuild has to survive
    what is already on disk and clean it up."""
    with pgc_conn.cursor() as cur:
        cur.execute("INSERT INTO pgcolumnar.projection_declaration VALUES "
                    "(2147483647::oid::regclass, 'ghost', ARRAY['id'], ARRAY['id'])")
        ghost = ("SELECT count(*) FROM pgcolumnar.projection_declaration "
                 "WHERE name = 'ghost'")
        expect.num(_one(cur, ghost), 1,
                   "an orphan left by an older build is present")
        expect.num(_one(cur, "SELECT pgcolumnar.rebuild_projections()"), 0,
                   "the rebuild does not abort on it")
        expect.num(_one(cur, ghost), 0, "and it removed the orphan")


# ==================== LIFECYCLE: the mid-transaction latch (#875)
#
# `PgColumnarProjectionFanoutRow` builds the write state's projection-writer list on
# first use and LATCHES it -- including when the list comes back empty. So a write
# before `add_projection()` latches an empty list, the add back-fills the rows that
# already existed, and every later write in that transaction skips the projection with
# no error. The rows are in the base and absent from the projection, and a covering
# projection scan answers as if they were never inserted.
#
# THE LEADING WRITE IS THE WHOLE TRIGGER, so the control is the same transaction
# without it. That path already worked, and an arm that only ran the broken shape could
# not tell a fix from a change that broke both.

def test_a_projection_added_mid_transaction_receives_the_later_writes(pgc_conn, expect):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE nt (a int, c int) USING pgcolumnar")
        cur.execute("INSERT INTO nt SELECT g, g FROM generate_series(1,100) g")

    with pgc_conn.transaction():
        with pgc_conn.cursor() as cur:
            cur.execute("INSERT INTO nt SELECT g, g FROM generate_series(101,105) g")
            cur.execute("SELECT pgcolumnar.add_projection('nt','np',"
                        "ARRAY['a','c'],ARRAY['c'])")
            cur.execute("INSERT INTO nt SELECT g, g FROM generate_series(200,210) g")

    with pgc_conn.cursor() as cur:
        expect.num(_one(cur, "SELECT count(*) FROM nt"), 116,
                   "premise: the base table holds every committed row")
        expect.num(
            _one(cur, "SELECT count(*) FROM pgcolumnar.read_projection('nt','np')"),
            116,
            "a projection added after a write in the same transaction gets the "
            "later rows")
        # NOT JUST THE COUNT. 116 of the WRONG rows satisfies the arm above.
        expect.row_set(_read_projection(cur, "nt", "np"),
                       _rows(cur, "SELECT a::text||'|'||c::text FROM nt"),
                       "and they are the right rows, not merely the right number")


def test_the_control_a_transaction_with_no_write_before_the_add(pgc_conn, expect):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ct (a int, c int) USING pgcolumnar")
        cur.execute("INSERT INTO ct SELECT g, g FROM generate_series(1,100) g")

    with pgc_conn.transaction():
        with pgc_conn.cursor() as cur:
            cur.execute("SELECT pgcolumnar.add_projection('ct','cp',"
                        "ARRAY['a','c'],ARRAY['c'])")
            cur.execute("INSERT INTO ct SELECT g, g FROM generate_series(200,210) g")

    with pgc_conn.cursor() as cur:
        expect.num(
            _one(cur, "SELECT count(*) FROM pgcolumnar.read_projection('ct','cp')"),
            111,
            "control: with no write before add_projection the projection was always "
            "right")


def _orphan_storage(cur, table):
    """Row-group storage ids under this relation that no projection row names.

    DO NOT also exclude ids present in `pgcolumnar.storage`: a projection's storage is
    registered there too, so that filter hides exactly the row this is for.

    SCOPED TO ONE RELATION, because a database-wide count is not independent -- the
    first arm's orphan would still be there when the control runs, and the control
    would fail for the previous arm's reason while reading as if it had caught its own.
    """
    return _one(cur,
                "SELECT count(*) FROM (SELECT DISTINCT rg.storage_id "
                "  FROM pgcolumnar.row_group rg "
                "  JOIN pgcolumnar.storage s ON s.storage_id = rg.storage_id "
                f" WHERE s.relation_oid = '{table}'::regclass) x "
                "WHERE NOT EXISTS (SELECT 1 FROM pgcolumnar.projection p "
                "                  WHERE p.proj_storage_id = x.storage_id)")


def test_a_projection_dropped_mid_transaction_stops_receiving_writes(pgc_conn, expect):
    """The same latch in the other direction. Same cache, opposite sign: a writer
    cached before the drop keeps taking rows, which land in a projection storage whose
    catalog rows are already deleted and commit as an orphan."""
    import psycopg
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE dt (a int, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.add_projection('dt','dp',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("INSERT INTO dt SELECT g, g FROM generate_series(1,50) g")

    with pgc_conn.transaction():
        with pgc_conn.cursor() as cur:
            cur.execute("INSERT INTO dt SELECT g, g FROM generate_series(51,55) g")
            cur.execute("SELECT pgcolumnar.drop_projection('dt','dp')")
            cur.execute("INSERT INTO dt SELECT g, g FROM generate_series(200,210) g")

    with pgc_conn.cursor() as cur:
        expect.num(_one(cur, "SELECT count(*) FROM pgcolumnar.projection_declaration "
                             "WHERE name = 'dp'"), 0,
                   "the drop really removed the projection")
        expect.num(_one(cur, "SELECT count(*) FROM dt"), 66,
                   "and the base table still took every row")

        # The declaration going is only half. Reading it must FAIL as undefined rather
        # than return rows written to a writer the cache was still holding.
        with pytest.raises(psycopg.Error) as exc:
            cur.execute("SELECT pgcolumnar.read_projection('dt','dp')")
        expect.sqlstate(exc.value, "42704",
                        "a projection dropped mid-transaction is gone, not still "
                        "being written")

        expect.num(_orphan_storage(cur, "dt"), 0,
                   "a mid-transaction drop leaves no orphan projection storage")


def test_the_control_a_drop_in_its_own_transaction(pgc_conn, expect):
    """Pins the arm above to the CACHE rather than to drop_projection's own cleanup:
    the same drop with the transaction to itself was always 0."""
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE dt2 (a int, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.add_projection('dt2','dp2',"
                    "ARRAY['a','c'],ARRAY['c'])")
        cur.execute("INSERT INTO dt2 SELECT g, g FROM generate_series(1,50) g")
        cur.execute("SELECT pgcolumnar.drop_projection('dt2','dp2')")
        cur.execute("INSERT INTO dt2 SELECT g, g FROM generate_series(200,300) g")
        expect.num(_orphan_storage(cur, "dt2"), 0,
                   "control: a drop in its own transaction never left one")


# ==================== LIFECYCLE: projection DDL holds its lock to commit (#2215)
#
# add_projection opened the table with SHARE and released it at the end of the
# function, before its transaction committed, so a writer in another session went
# ahead at once, could not see the uncommitted projection, and its rows never reached
# it. drop_projection took SHARE UPDATE EXCLUSIVE, which no writer waits for, so a
# writer during an open drop wrote row groups into the storage being dropped. A
# metadata-only ALTER TABLE that materializes a declared projection released its SHARE
# the same way. Each now keeps its lock until its transaction ends.
#
# The holder is a second connection with its transaction open, which is simpler than
# the shell's background psql and needs no release poll: the holder commits when the
# test says so. The other session's statement runs under a 1 s lock_timeout, so 55P03
# means it waited on a lock and "ok N" means it went ahead.

_DDL_INS = "INSERT INTO {t} SELECT g, 'n'||g FROM generate_series(1001, 1100) g"


def _ddl_table(cur, t):
    """Ids 1..1000 stored out of id order (389 is prime to 1000), so a projection
    sorted on id is what plans for an id range that spans them."""
    cur.execute(f"CREATE TABLE {t} (id int, txt text) USING pgcolumnar")
    cur.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000, "
                "chunk_group_row_limit => 500)")
    cur.execute(f"INSERT INTO {t} SELECT (g * 389) % 1000 + 1, 'r'||g "
                "FROM generate_series(0, 999) g")


def _ddl_session(dsn, schema):
    import psycopg
    c = psycopg.connect(dsn, autocommit=False)
    c.execute(f'SET search_path TO "{schema}", public')
    c.execute("SET statement_timeout = '30s'")
    c.commit()
    return c


def _ddl_try(dsn, schema, sql):
    """-> the SQLSTATE `sql` failed with under a 1 s lock_timeout, or "ok N" with
    the first column of its result (N empty when it returns no rows)."""
    import psycopg
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f'SET search_path TO "{schema}", public')
            c.execute("SET lock_timeout = '1s'")
            cur = c.execute(sql)
            row = cur.fetchone() if cur.description else None
    except psycopg.Error as exc:
        return exc.sqlstate or f"no server answer: {exc}"
    return f"ok {row[0] if row else ''}".rstrip() if row else "ok"


def _ddl_open(cur, holder):
    """-> "yes" when the holder's backend is in a transaction with an xid. Not the lock
    it holds: that is what the arms measure, and a premise reading it would go red
    with them."""
    n = _one(cur, "SELECT count(*) FROM pg_stat_activity WHERE pid = %s AND backend_xid IS NOT NULL",
             (holder.info.backend_pid,))
    return "yes" if n == 1 else "no"


def _ddl_hold(pgc_conn, ddl, probes):
    """Run `ddl` in a second connection with its transaction left open, then each
    (key, sql) probe from a third under a 1 s lock_timeout, then commit the holder.
    -> {key: reading, "open": "yes yes" when the holder was open before and after}."""
    with pgc_conn.cursor() as cur:
        schema = _one(cur, "SELECT current_schema()")
        dsn = pgc_conn.info.dsn
        h = _ddl_session(dsn, schema)
        try:
            h.execute(ddl)
            got = {"open": _ddl_open(cur, h)}
            for key, sql in probes:
                got[key] = _ddl_try(dsn, schema, sql)
            got["open"] += " " + _ddl_open(cur, h)
            h.commit()
        finally:
            h.close()
    return got


def _ddl_answers(cur, t):
    """-> "table N|projection N|plan P|on N|off N" for ids 951..1100."""
    import re
    cur.execute(f"ANALYZE {t}")
    wait_older_xacts(cur)
    qy = f"SELECT count(*) FROM {t} WHERE id BETWEEN 951 AND 1100"
    cur.execute("SET pgcolumnar.enable_projection_scan = on")
    plan = [r[0] for r in _rows(cur, f"EXPLAIN (COSTS OFF) {qy}")]
    on = _one(cur, qy)
    cur.execute("SET pgcolumnar.enable_projection_scan = off")
    off = _one(cur, qy)
    cur.execute("RESET pgcolumnar.enable_projection_scan")
    return (f"table {_one(cur, f'SELECT count(*) FROM {t}')}"
            f"|projection {_one(cur, f'SELECT count(*) FROM pgcolumnar.read_projection(%s, %s)', (t, 'p'))}"
            f"|plan {sum(1 for ln in plan if re.search(r'Columnar Projection: p$', ln))}"
            f"|on {on}|off {off}")


def test_add_projection_holds_its_lock_until_its_transaction_ends(pgc_conn, expect):
    """#2215: while add_projection's transaction is open, another session's SELECT runs
    and its INSERT waits; after the commit the projection holds every row. Before, the
    INSERT went in and missed the projection: table 1200 rows, projection 1100, and the
    projection scan answered 150 where the table holds 250."""
    with pgc_conn.cursor() as cur:
        _ddl_table(cur, "pjl_a")
    got = _ddl_hold(pgc_conn,
                    "SELECT pgcolumnar.add_projection('pjl_a', 'p', columns => ARRAY['id'], sort_key => ARRAY['id'])",
                    (("sel", "SELECT count(*) FROM pjl_a"), ("ins", _DDL_INS.format(t="pjl_a"))))
    with pgc_conn.cursor() as cur:
        cur.execute(_DDL_INS.format(t="pjl_a"))
        expect.text(got["open"], "yes yes",
                    "#2215 premise: add_projection's session had its transaction open before and after the other"
                    " session's statements")
        expect.text(got["sel"], "ok 1000",
                    "a SELECT from another session still runs while add_projection's transaction is open (#2215)")
        expect.text(got["ins"], "55P03",
                    "an INSERT from another session waits for add_projection's transaction to end, not written"
                    " past the uncommitted projection (#2215)")
        expect.text(_ddl_answers(cur, "pjl_a"), "table 1100|projection 1100|plan 1|on 150|off 150",
                    "after add_projection commits, the projection holds every row and answers as the table does"
                    " with projection scans on and off (#2215)")


def test_drop_projection_holds_its_lock_until_its_transaction_ends(pgc_conn, expect):
    """#2215: while drop_projection's transaction is open, another session's INSERT
    waits, so none of its rows lands in the storage being dropped. Before, it went in
    and left a row group nothing named."""
    with pgc_conn.cursor() as cur:
        _ddl_table(cur, "pjl_d")
        cur.execute("SELECT pgcolumnar.add_projection('pjl_d', 'p', columns => ARRAY['id'], "
                    "sort_key => ARRAY['id'])")
        d_ps = _one(cur, "SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = "
                         "pgcolumnar.get_storage_id('pjl_d') AND name = 'p'")
    got = _ddl_hold(pgc_conn, "SELECT pgcolumnar.drop_projection('pjl_d', 'p')",
                    (("ins", _DDL_INS.format(t="pjl_d")),))
    with pgc_conn.cursor() as cur:
        expect.text(got["open"], "yes yes",
                    "#2215 premise: drop_projection's session had its transaction open before and after the other"
                    " session's INSERT")
        expect.text(got["ins"], "55P03",
                    "an INSERT from another session waits for drop_projection's transaction to end, not written"
                    " into the storage being dropped (#2215)")
        expect.text(f"{_one(cur, 'SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = %s', (d_ps,))}"
                    f" row groups, {_one(cur, 'SELECT count(*) FROM pjl_d')} rows",
                    "0 row groups, 1000 rows",
                    "after drop_projection commits, no row group is left in the dropped projection's storage"
                    " (#2215)")


def test_alter_table_that_materializes_a_projection_holds_its_lock_until_its_transaction_ends(pgc_conn, expect):
    """#2215: ALTER TABLE ... SET STATISTICS takes SHARE UPDATE EXCLUSIVE, which a writer
    does not wait for, and on a table whose declared projection has no storage it
    materializes the projection under SHARE. That SHARE is now held to transaction
    end, so another session's INSERT waits and reaches the projection."""
    with pgc_conn.cursor() as cur:
        _ddl_table(cur, "pjl_r")
        cur.execute("INSERT INTO pgcolumnar.projection_declaration VALUES "
                    "('pjl_r'::regclass, 'p', ARRAY['id'], ARRAY['id'])")
    got = _ddl_hold(pgc_conn, "ALTER TABLE pjl_r ALTER COLUMN id SET STATISTICS 200",
                    (("ins", _DDL_INS.format(t="pjl_r")),))
    with pgc_conn.cursor() as cur:
        cur.execute(_DDL_INS.format(t="pjl_r"))
        expect.text(got["open"], "yes yes",
                    "#2215 premise: the ALTER TABLE's session had its transaction open before and after the other"
                    " session's INSERT")
        expect.text(got["ins"], "55P03",
                    "an INSERT from another session waits for an ALTER TABLE that materialized a declared"
                    " projection, until its transaction ends (#2215)")
        expect.text(_ddl_answers(cur, "pjl_r"), "table 1100|projection 1100|plan 1|on 150|off 150",
                    "after that ALTER TABLE commits, the projection holds every row and answers as the table"
                    " does with projection scans on and off (#2215)")


def test_add_projection_waits_for_a_writers_open_transaction(pgc_conn, expect):
    """#2215, the other direction, which was already right: a writer's open transaction
    makes add_projection wait."""
    with pgc_conn.cursor() as cur:
        _ddl_table(cur, "pjl_w")
    got = _ddl_hold(pgc_conn, _DDL_INS.format(t="pjl_w"),
                    (("add", "SELECT pgcolumnar.add_projection('pjl_w', 'p', columns => ARRAY['id'], "
                             "sort_key => ARRAY['id'])"),))
    expect.text(got["open"], "yes yes",
                "#2215 premise: the writer's session had its transaction open before and after add_projection")
    expect.text(got["add"], "55P03",
                "add_projection waits for a writer's open transaction in another session (#2215)")


# ==================== LIFECYCLE: the back-fill sees the write it waited for (#2273)
#
# add_projection waits for its SHARE lock when another session's write is open. The
# back-fill read the table with the statement's snapshot, taken before that wait, so it
# missed every row the write committed while add_projection waited: the projection held
# fewer rows than the table, and a projection scan answered without them.
#
# Each case holds a write open in session A, starts add_projection in session B on a
# thread, waits until B is waiting on a lock, then ends A. B's snapshot must predate
# A's end: at READ COMMITTED B counts the table in the same statement as add_projection,
# at REPEATABLE READ before it, and the premise wants the 1000 rows from before A.
#
# parallel_copy's loaders commit inside the call, before A's statement ends, so for it
# the gate is a CHECK constraint whose function holds the loader that reaches id 1500
# until the test releases it.

_BFW_KINDS = ("insert", "copy", "pcopy", "update", "delete", "abort")
_BFW_ADD = "pgcolumnar.add_projection('{t}', 'p', ARRAY['c','id'], ARRAY['c'])"


def _bfw_setup(cur, server_dir):
    """The gate table and function, and the COPY file of ids 1001..2000. -> (schema, file)."""
    import os
    schema = _one(cur, "SELECT current_schema()")
    cur.execute("CREATE TABLE bfw_go (name text)")
    cur.execute(f'''CREATE FUNCTION bfw_gate(t text, id int) RETURNS bool LANGUAGE plpgsql AS $$
        BEGIN
            IF id = 1500 THEN
                WHILE NOT EXISTS (SELECT 1 FROM "{schema}".bfw_go WHERE name = t) LOOP
                    PERFORM pg_sleep(0.05);
                END LOOP;
            END IF;
            RETURN true;
        END $$''')
    f = server_dir / "bfw.txt"
    f.write_text("".join(f"{g}\t{g % 10}\n" for g in range(1001, 2001)))
    os.chmod(f, 0o644)
    return schema, str(f)


def _bfw_mk(cur, schema, t, gate=False):
    """Ids 1..1000, c = id % 10; with `gate`, the parallel_copy gate as a CHECK."""
    chk = f"CHECK (\"{schema}\".bfw_gate('{t}', id))" if gate else ""
    cur.execute(f"CREATE TABLE {t} (id int, c int {chk}) USING pgcolumnar")
    cur.execute(f"INSERT INTO {t} SELECT g, g % 10 FROM generate_series(1, 1000) g")


def _bfw_write(kind, t, f):
    return {
        "insert": f"INSERT INTO {t} SELECT g, g % 10 FROM generate_series(1001, 2000) g",
        "abort": f"INSERT INTO {t} SELECT g, g % 10 FROM generate_series(1001, 2000) g",
        "copy": f"COPY {t} FROM '{f}'",
        "pcopy": f"SELECT pgcolumnar.parallel_copy('{t}', '{f}', 2)",
        "update": f"UPDATE {t} SET c = 3 WHERE id <= 100",
        "delete": f"DELETE FROM {t} WHERE id <= 500",
    }[kind]


def _bfw_poll(cur, sql, params=None):
    """-> True once `sql` counts 1, polled for up to 10 s."""
    import time
    for _ in range(200):
        if _one(cur, sql, params) == 1:
            return True
        time.sleep(0.05)
    return False


def _bfw_case(pgc_conn, schema, f, kind, t, b_sql):
    """Hold A's `kind` write open, run `b_sql` (a list of statements) in session B, end
    A once B waits on a lock. -> (waited "yes"/"no", B's rows per statement as lists of
    text tuples, with "ERROR <sqlstate>" where a statement failed and B stopped)."""
    import threading
    import psycopg
    dsn = pgc_conn.info.dsn

    def connect(autocommit, app):
        c = psycopg.connect(dsn, autocommit=autocommit)
        c.execute(f'SET search_path TO "{schema}", public')
        c.execute(f"SET application_name = '{app}'")
        c.execute("SET statement_timeout = '30s'")
        if not autocommit:
            c.commit()
        return c

    b_out = []

    def run_b():
        with connect(True, f"bfw_b_{t}") as b:
            for sql in b_sql:
                try:
                    cur = b.execute(sql)
                    b_out.append([tuple("" if v is None else str(v) for v in r)
                                  for r in cur.fetchall()] if cur.description else [])
                except psycopg.Error as exc:
                    b_out.append(f"ERROR {exc.sqlstate}")
                    break

    a_thread = None
    with pgc_conn.cursor() as cur:
        if kind == "pcopy":
            a = connect(True, f"bfw_a_{t}")
            a_thread = threading.Thread(target=lambda: a.execute(_bfw_write(kind, t, f)))
            a_thread.start()
            _bfw_poll(cur, "SELECT count(*) FROM pg_stat_activity WHERE backend_type = "
                           "'pgcolumnar parallel_copy loader' AND wait_event = 'PgSleep'")
        else:
            a = connect(False, f"bfw_a_{t}")
            a.execute(_bfw_write(kind, t, f))
        try:
            b_thread = threading.Thread(target=run_b)
            b_thread.start()
            waited = _bfw_poll(cur, "SELECT count(*) FROM pg_stat_activity WHERE application_name = %s "
                                    "AND wait_event_type = 'Lock'", (f"bfw_b_{t}",))
        finally:
            if kind == "pcopy":
                cur.execute("INSERT INTO bfw_go VALUES (%s)", (t,))
                a_thread.join(60)
            elif kind == "abort":
                a.rollback()
            else:
                a.commit()
            a.close()
        b_thread.join(60)
    return ("yes" if waited else "no"), b_out


def _bfw_answers(cur, t):
    """-> "table N|projection N|plan P|on N|off N" for c = 3."""
    import re
    cur.execute(f"ANALYZE {t}")
    wait_older_xacts(cur)
    qy = f"SELECT count(*) FROM {t} WHERE c = 3"
    cur.execute("SET pgcolumnar.enable_projection_scan = on")
    plan = [r[0] for r in _rows(cur, f"EXPLAIN (COSTS OFF) {qy}")]
    on = _one(cur, qy)
    cur.execute("SET pgcolumnar.enable_projection_scan = off")
    off = _one(cur, qy)
    cur.execute("RESET pgcolumnar.enable_projection_scan")
    return (f"table {_one(cur, f'SELECT count(*) FROM {t}')}"
            f"|projection {_one(cur, 'SELECT count(*) FROM pgcolumnar.read_projection(%s, %s)', (t, 'p'))}"
            f"|plan {sum(1 for ln in plan if re.search(r'Columnar Projection: p$', ln))}"
            f"|on {on}|off {off}")


def _bfw_first(out):
    """-> the first column of B's first statement's first row, or its ERROR."""
    if not out:
        return ""
    if isinstance(out[0], str):
        return out[0]
    return out[0][0][0] if out[0] else ""


def test_add_projection_backfill_sees_the_write_it_waited_for_at_read_committed(pgc_conn, server_dir, expect):
    """#2273 at READ COMMITTED: for each write kind, the projection holds the rows the
    write committed while add_projection waited, and answers as the table does. Before,
    INSERT, COPY and parallel_copy gave table 2000, projection 1000, on 100, off 200."""
    with pgc_conn.cursor() as cur:
        schema, f = _bfw_setup(cur, server_dir)
    premise, got = [], {}
    for kind in _BFW_KINDS:
        t = f"bfw_{kind}_rc"
        with pgc_conn.cursor() as cur:
            _bfw_mk(cur, schema, t, gate=(kind == "pcopy"))
        waited, out = _bfw_case(pgc_conn, schema, f, kind, t,
                                [f"SELECT (SELECT count(*) FROM {t}), {_BFW_ADD.format(t=t)}"])
        premise.append(f"{kind} {waited} {_bfw_first(out)}")
        with pgc_conn.cursor() as cur:
            got[kind] = _bfw_answers(cur, t)
    expect.text(", ".join(premise),
                "insert yes 1000, copy yes 1000, pcopy yes 1000, update yes 1000, delete yes 1000, abort yes 1000",
                "#2273 premise: at READ COMMITTED add_projection waited on a lock for each write, with a snapshot"
                " from before the write ended")
    expect.text(got["insert"], "table 2000|projection 2000|plan 1|on 200|off 200",
                "after add_projection waited for an INSERT at READ COMMITTED, the projection holds the INSERT's"
                " rows and answers as the table does (#2273)")
    expect.text(got["copy"], "table 2000|projection 2000|plan 1|on 200|off 200",
                "after add_projection waited for a COPY at READ COMMITTED, the projection holds the COPY's rows"
                " and answers as the table does (#2273)")
    expect.text(got["pcopy"], "table 2000|projection 2000|plan 1|on 200|off 200",
                "after add_projection waited for a 2-worker parallel_copy at READ COMMITTED, the projection holds"
                " the loaded rows and answers as the table does (#2273)")
    expect.text(got["update"], "table 1000|projection 1000|plan 1|on 190|off 190",
                "after add_projection waited for an UPDATE at READ COMMITTED, the projection holds the new row"
                " versions and answers as the table does (#2273)")
    expect.text(got["delete"], "table 500|projection 500|plan 1|on 50|off 50",
                "after add_projection waited for a DELETE at READ COMMITTED, the projection answers as the table"
                " does (#2273)")
    expect.text(got["abort"], "table 1000|projection 1000|plan 1|on 100|off 100",
                "after add_projection waited for an INSERT that rolled back at READ COMMITTED, the projection"
                " answers as the table does (#2273)")


def test_add_projection_backfill_sees_the_write_it_waited_for_at_repeatable_read(pgc_conn, server_dir, expect):
    """#2273 at REPEATABLE READ: after the commit the projection holds every row, as at
    READ COMMITTED; and inside B's own transaction, after add_projection, the projection
    scan agrees with the plain scan as B's snapshot sees the table, including for the
    rows the write deleted (UPDATE, DELETE)."""
    import re
    with pgc_conn.cursor() as cur:
        schema, f = _bfw_setup(cur, server_dir)
    premise, inside, got = [], [], {}
    for kind in _BFW_KINDS:
        t = f"bfw_{kind}_rr"
        with pgc_conn.cursor() as cur:
            _bfw_mk(cur, schema, t, gate=(kind == "pcopy"))
        qy = f"SELECT count(*) FROM {t} WHERE c = 3"
        waited, out = _bfw_case(pgc_conn, schema, f, kind, t, [
            "BEGIN ISOLATION LEVEL REPEATABLE READ",
            f"SELECT count(*) FROM {t}",
            f"SELECT {_BFW_ADD.format(t=t)}",
            f"ANALYZE {t}",
            "SET pgcolumnar.enable_projection_scan = on",
            f"EXPLAIN (COSTS OFF) {qy}",
            qy,
            "SET pgcolumnar.enable_projection_scan = off",
            qy,
            "COMMIT"])
        premise.append(f"{kind} {waited} {out[1][0][0] if len(out) > 1 and not isinstance(out[1], str) else ''}")
        errors = [o for o in out if isinstance(o, str)]
        if errors:
            inside.append(f"{kind} {' '.join(errors)}")
        else:
            plan = sum(1 for (ln,) in out[5] if re.search(r"Columnar Projection: p$", ln))
            inside.append(f"{kind} plan {plan} on {out[6][0][0]} off {out[8][0][0]}")
        with pgc_conn.cursor() as cur:
            got[kind] = _bfw_answers(cur, t)
    expect.text(", ".join(premise),
                "insert yes 1000, copy yes 1000, pcopy yes 1000, update yes 1000, delete yes 1000, abort yes 1000",
                "#2273 premise: at REPEATABLE READ add_projection waited on a lock for each write, with a snapshot"
                " from before the write ended")
    expect.text(", ".join(inside),
                "insert plan 1 on 100 off 100, copy plan 1 on 100 off 100, pcopy plan 1 on 100 off 100,"
                " update plan 1 on 100 off 100, delete plan 1 on 100 off 100, abort plan 1 on 100 off 100",
                "inside the REPEATABLE READ transaction that added it, the projection scan answers as the plain"
                " scan does for that transaction's snapshot, after each write (#2273)")
    expect.text(got["insert"], "table 2000|projection 2000|plan 1|on 200|off 200",
                "after add_projection waited for an INSERT at REPEATABLE READ, the projection holds the INSERT's"
                " rows and answers as the table does (#2273)")
    expect.text(got["copy"], "table 2000|projection 2000|plan 1|on 200|off 200",
                "after add_projection waited for a COPY at REPEATABLE READ, the projection holds the COPY's rows"
                " and answers as the table does (#2273)")
    expect.text(got["pcopy"], "table 2000|projection 2000|plan 1|on 200|off 200",
                "after add_projection waited for a 2-worker parallel_copy at REPEATABLE READ, the projection holds"
                " the loaded rows and answers as the table does (#2273)")
    expect.text(got["update"], "table 1000|projection 1000|plan 1|on 190|off 190",
                "after add_projection waited for an UPDATE at REPEATABLE READ, the projection holds the new row"
                " versions and answers as the table does (#2273)")
    expect.text(got["delete"], "table 500|projection 500|plan 1|on 50|off 50",
                "after add_projection waited for a DELETE at REPEATABLE READ, the projection answers as the table"
                " does (#2273)")
    expect.text(got["abort"], "table 1000|projection 1000|plan 1|on 100|off 100",
                "after add_projection waited for an INSERT that rolled back at REPEATABLE READ, the projection"
                " answers as the table does (#2273)")


def test_rebuild_alter_and_drop_after_waiting_for_a_write(pgc_conn, server_dir, expect):
    """#2273: rebuild_projections materializes a declaration through add_projection, and
    an ALTER TABLE that materializes one (#2215) runs the same back-fill; each waits for
    an open INSERT and must then hold its rows. drop_projection waits for one too, and
    the rows that INSERT wrote into the projection's storage must go with it."""
    with pgc_conn.cursor() as cur:
        schema, f = _bfw_setup(cur, server_dir)
        for t in ("bfw_rb", "bfw_at", "bfw_dp"):
            _bfw_mk(cur, schema, t)
        for t in ("bfw_rb", "bfw_at"):
            cur.execute(f"INSERT INTO pgcolumnar.projection_declaration VALUES "
                        f"('{t}'::regclass, 'p', ARRAY['c','id'], ARRAY['c'])")
        cur.execute(f"SELECT {_BFW_ADD.format(t='bfw_dp')}")
        dp_ps = _one(cur, "SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = "
                          "pgcolumnar.get_storage_id('bfw_dp') AND name = 'p'")
    rb_w, rb_out = _bfw_case(pgc_conn, schema, f, "insert", "bfw_rb",
                             ["SELECT (SELECT count(*) FROM bfw_rb), pgcolumnar.rebuild_projections('bfw_rb')"])
    at_w, at_out = _bfw_case(pgc_conn, schema, f, "insert", "bfw_at",
                             ["ALTER TABLE bfw_at ALTER COLUMN id SET STATISTICS 200"])
    dp_w, dp_out = _bfw_case(pgc_conn, schema, f, "insert", "bfw_dp",
                             ["SELECT pgcolumnar.drop_projection('bfw_dp', 'p')"])
    rb_first = "|".join(rb_out[0][0]) if rb_out and not isinstance(rb_out[0], str) else str(rb_out)
    with pgc_conn.cursor() as cur:
        expect.text(f"{rb_w} {rb_first} | {at_w} | {dp_w}", "yes 1000|1 | yes | yes",
                    "#2273 premise: rebuild_projections, the ALTER TABLE and drop_projection each waited on a lock"
                    " for an INSERT")
        expect.text(_bfw_answers(cur, "bfw_rb"), "table 2000|projection 2000|plan 1|on 200|off 200",
                    "after rebuild_projections waited for an INSERT, the projection it materialized holds the"
                    " INSERT's rows (#2273)")
        expect.text(_bfw_answers(cur, "bfw_at"), "table 2000|projection 2000|plan 1|on 200|off 200",
                    "after an ALTER TABLE that materialized a declared projection waited for an INSERT, the"
                    " projection holds the INSERT's rows (#2273)")
        expect.text(f"{_one(cur, 'SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = %s', (dp_ps,))}"
                    f" row groups, {_one(cur, 'SELECT count(*) FROM bfw_dp')} rows",
                    "0 row groups, 2000 rows",
                    "after drop_projection waited for an INSERT, no row group is left in the dropped projection's"
                    " storage (#2273)")
