"""pgcolumnar.merge_small_groups merges runs of small, settled row groups online (#2254). The
pytest twin of `test/row_group_merge.sh`, every check by the shell's name (#1341).

Every statement that writes a few rows ends its own row group, so a single-row workload stores
one row group per row. merge_small_groups merges runs of physically adjacent, all-visible row
groups that are each below min_fill of stripe_row_limit, online, and returns how many groups it
retired. The arms follow OffgridwithJD's challenges on #2254: an open writer's rows, an older
snapshot, a concurrent DELETE, a projection, no second rewrite, compact_rewrite's own count, and
adjacency and order.

ON A PRIVATE DATABASE, built by a module fixture in the shell's order. A call reads "ok",
"connfail" or the SQLSTATE.
"""
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_row_group_merge"
IOS = ("SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; "
       "SET enable_bitmapscan = off; SET pgcolumnar.enable_index_fetch_penalty = off")
IDX = ("SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off; "
       "SET enable_indexonlyscan = off; SET pgcolumnar.enable_index_fetch_penalty = off")
DIGEST = "SELECT count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM {t} WHERE id > 0"
PROJ_Q = ("SELECT count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) "
          "FROM os WHERE id BETWEEN 100 AND 300")


def _state(dsn, sql):
    """-> "ok", "connfail", or the SQLSTATE, as the shell's sqlstate_of."""
    try:
        conn = psycopg.connect(dsn, autocommit=True, connect_timeout=5)
    except psycopg.OperationalError:
        return "connfail"
    with conn:
        try:
            conn.execute(sql.encode(), prepare=False)
        except psycopg.Error as exc:
            return exc.sqlstate
    return "ok"


def _value(dsn, sql, settings=None):
    """The first column of the last statement's first row, as text, or the error."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            if settings:
                for s in settings.split(";"):
                    if s.strip():
                        conn.execute(s)
            row = conn.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                print(f"-- step failed: {str(exc).splitlines()[0]}")


def _settle(dsn):
    """Wait until no other session of this database holds a snapshot older than now (as #2293)."""
    x = _value(dsn, "SELECT txid_current() % 4294967296")
    old = ("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
           f"AND pid <> pg_backend_pid() AND (age(backend_xmin) > age('{x}'::xid) "
           f"OR age(backend_xid) > age('{x}'::xid))")
    for _ in range(600):
        if _value(dsn, old) == "0":
            return
        time.sleep(0.1)


def _groups(dsn, t):
    return _value(dsn, f"SELECT count(*) FROM pgcolumnar.stats('{t}')")


def _small_table(dsn, t, n):
    """N autocommit single-row INSERTs, an index, and a settled VACUUM, as the shell's small_table."""
    _run(dsn, [f"DROP TABLE IF EXISTS {t} CASCADE", f"CREATE TABLE {t} (id int, v text) USING pgcolumnar",
               f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)",
               f"CREATE INDEX {t}_id ON {t} (id)",
               f"DO $$ BEGIN FOR i IN 1..{n} LOOP INSERT INTO {t} VALUES (i, 'v' || i); COMMIT; END LOOP; END $$"])
    _settle(dsn)
    _run(dsn, [f"VACUUM {t}"])


def _headline(dsn, r):
    _small_table(dsn, "mg", 2500)
    r["mg premise"] = _groups(dsn, "mg")
    before = _value(dsn, DIGEST.format(t="mg"))
    r["mg retired"] = _value(dsn, "SELECT pgcolumnar.merge_small_groups('mg')")
    g = int(_groups(dsn, "mg"))
    r["mg groups"] = "yes" if g <= 4 else f"{g} groups"
    r["mg digest"] = (_value(dsn, DIGEST.format(t="mg")), before)
    r["mg ios"] = _value(dsn, "SELECT count(*) FROM mg WHERE id > 0", IOS)
    r["mg ctid"] = _value(dsn, "SELECT count(*) - count(DISTINCT ctid) FROM mg")
    r["mg again"] = _value(dsn, "SELECT pgcolumnar.merge_small_groups('mg')")
    _small_table(dsn, "cr", 50)
    r["cr"] = _value(dsn, "SELECT pgcolumnar.compact_rewrite('cr', 0.0, 0)")


def _open_writer(dsn, r):
    _small_table(dsn, "ot", 600)
    with psycopg.connect(dsn) as w:
        w.execute("INSERT INTO ot VALUES (100000, 'open')")
        w.execute("SELECT count(*) FROM ot")
        own = w.execute("SELECT count(*) FROM pgcolumnar.stats('ot')").fetchone()[0]
        r["ot premise"] = f"{own}|{_groups(dsn, 'ot')}"
        r["ot 55P03"] = _state(dsn, "SET pgcolumnar.rewrite_lock_timeout = 2000; "
                                    "SELECT pgcolumnar.merge_small_groups('ot');")
        r["ot unchanged"] = _groups(dsn, "ot")
        w.commit()
    r["ot retired"] = _value(dsn, "SELECT pgcolumnar.merge_small_groups('ot')")
    r["ot once"] = (f"{_value(dsn, 'SELECT count(*) FROM ot WHERE id = 100000')}|"
                    f"{_value(dsn, 'SELECT count(*) FROM ot')}")


def _old_snapshot(dsn, r):
    _small_table(dsn, "os", 600)
    _run(dsn, ["SELECT pgcolumnar.add_projection('os', 'os_p', ARRAY['id', 'v'], ARRAY['id'])"])
    r["os projection"] = _value(dsn, "SELECT count(*) FROM pgcolumnar.projection "
                                     "WHERE storage_id = pgcolumnar.get_storage_id('os') AND projection_id <> 0")
    with psycopg.connect(dsn) as rr:
        rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        rr.execute("SELECT count(*) FROM pg_class")

        def read(settings):
            for s in settings.split(";"):
                if s.strip():
                    rr.execute(s)
            out = rr.execute(DIGEST.format(t="os")).fetchone()[0]
            rr.execute("RESET ALL")
            return out

        r["os want"] = read("SET pgcolumnar.enable_custom_scan = off")
        r["os retired"] = _value(dsn, "SELECT pgcolumnar.merge_small_groups('os')")
        r[("os", "sequential scan")] = read("SET pgcolumnar.enable_custom_scan = off")
        r[("os", "custom scan")] = read("SET pgcolumnar.enable_custom_scan = on")
        r[("os", "index scan")] = read(IDX)
        r[("os", "index-only scan")] = read(IOS)
        rr.commit()
    plan = _plan(dsn, f"EXPLAIN (COSTS OFF) {PROJ_Q}")
    r["os plan"] = str(sum("Columnar Projection: os_p" in line for line in plan))
    r["os proj"] = (_value(dsn, PROJ_Q, "SET pgcolumnar.enable_projection_scan = on"),
                    _value(dsn, PROJ_Q, "SET pgcolumnar.enable_projection_scan = off"))


def _plan(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            return [row[0] for row in conn.execute(sql).fetchall()]
    except psycopg.Error as exc:
        return [str(exc)]


def _concurrent_delete(dsn, r):
    """The DELETE starts after merge_small_groups chose its runs and before it locks them
    (pgcolumnar.merge_hold_ms), and stays open; the merge must wait for it on the group locks."""
    _small_table(dsn, "cd", 600)
    merged = {}

    def merge():
        merged["v"] = _value(dsn, "SELECT 'CD_MERGED ' || pgcolumnar.merge_small_groups('cd')",
                             "SET pgcolumnar.merge_hold_ms = 3000")

    t = threading.Thread(target=merge)
    t.start()
    for _ in range(100):
        if _value(dsn, "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Extension' "
                       "AND query LIKE '%merge_small_groups(''cd'')%' AND pid <> pg_backend_pid()") == "1":
            break
        time.sleep(0.1)
    held = 0
    with psycopg.connect(dsn) as d:
        d.execute("DELETE FROM cd WHERE id BETWEEN 100 AND 149")
        held = 1
        time.sleep(5)
        d.commit()
    t.join()
    r["cd premise"] = f"{held}|{1 if str(merged.get('v', '')).startswith('CD_MERGED ') else 0}"
    r["cd rows"] = _value(dsn, "SELECT count(*) || ':' || count(*) FILTER (WHERE id BETWEEN 100 AND 149) FROM cd")
    r["cd ios"] = _value(dsn, "SELECT count(*) FROM cd WHERE id > 0", IOS)


def _visibility_map(dsn, r):
    _run(dsn, ["DROP TABLE IF EXISTS vg CASCADE", "CREATE TABLE vg (id int, v text) USING pgcolumnar",
               "SELECT pgcolumnar.set_options('vg', stripe_row_limit => 2000)", "CREATE INDEX vg_id ON vg (id)"]
         + [f"INSERT INTO vg SELECT g, 'v' || g FROM generate_series({b * 700 + 1}, {b * 700 + 700}) g"
            for b in range(4)])
    _settle(dsn)
    _run(dsn, ["VACUUM vg"])
    r["vg premise"] = _value(dsn, "SELECT count(*) > 0 FROM (SELECT DISTINCT (ctid::text::point)[0]::int AS b "
                                  "FROM vg) s WHERE pgcolumnar.vm_is_visible('vg', b)")
    r["vg premise"] = {"True": "t", "False": "f"}.get(r["vg premise"], r["vg premise"])
    r["vg retired"] = _value(dsn, "SELECT pgcolumnar.merge_small_groups('vg', 0.5)")
    r["vg ios"] = _value(dsn, "SELECT count(*) FROM vg WHERE id > 0", IOS)


def _adjacency(dsn, r):
    _small_table(dsn, "ad", 300)
    _run(dsn, ["INSERT INTO ad SELECT g, 'bulk' || g FROM generate_series(1001, 2000) g",
               "DO $$ BEGIN FOR i IN 2001..2300 LOOP INSERT INTO ad VALUES (i, 'v' || i); COMMIT; END LOOP; END $$"])
    _settle(dsn)
    _run(dsn, ["VACUUM ad", "SELECT pgcolumnar.merge_small_groups('ad')"])
    r["ad"] = (f"{_value(dsn, 'SELECT count(*) FROM (SELECT id, lag(id) OVER (ORDER BY ctid) AS p FROM ad) s WHERE id < p')}|"
               f"{_value(dsn, 'SELECT count(*) FROM pgcolumnar.stats(' + chr(39) + 'ad' + chr(39) + ') WHERE rowcount = 1000')}")


def _limits(dsn, r):
    _run(dsn, ["DROP ROLE IF EXISTS mg_other", "CREATE ROLE mg_other LOGIN",
               "GRANT USAGE ON SCHEMA pgcolumnar TO mg_other", "GRANT SELECT, INSERT, DELETE ON mg TO mg_other",
               "DROP TABLE IF EXISTS mg_heap", "CREATE TABLE mg_heap (id int)"])
    r["lim read"] = _state(dsn, "SET ROLE mg_other; SELECT count(*) FROM mg;")
    r["lim owner"] = _state(dsn, "SET ROLE mg_other; SELECT pgcolumnar.merge_small_groups('mg');")
    r["lim null"] = _state(dsn, "SELECT pgcolumnar.merge_small_groups(NULL);")
    r["lim zero"] = _state(dsn, "SELECT pgcolumnar.merge_small_groups('mg', 0);")
    r["lim over"] = _state(dsn, "SELECT pgcolumnar.merge_small_groups('mg', 1.5);")
    r["lim heap"] = _state(dsn, "SELECT pgcolumnar.merge_small_groups('mg_heap');")


@pytest.fixture(scope="module")
def mg(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _state(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        _headline(dsn, r)
        _open_writer(dsn, r)
        _old_snapshot(dsn, r)
        _concurrent_delete(dsn, r)
        _visibility_map(dsn, r)
        _adjacency(dsn, r)
        _limits(dsn, r)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the headline: single-row inserts end up in full row groups ----------------------------

def test_single_row_inserts_make_one_group_each(mg, expect):
    expect.text(mg["mg premise"], "2500", "premise: 2500 autocommit single-row INSERTs make 2500 row groups")


def test_merge_retires_the_small_groups(mg, expect):
    expect.text(mg["mg retired"], "2500", "merge_small_groups retires the 2500 small groups")


def test_merge_leaves_full_groups(mg, expect):
    expect.text(mg["mg groups"], "yes", "and leaves the table in at most ceil(2500 / 1000) + 1 = 4 row groups")


def test_merge_keeps_every_row_once(mg, expect):
    expect.text(mg["mg digest"][0], mg["mg digest"][1], "and every row is still there, once, with its value")


def test_merge_index_only_finds_every_row(mg, expect):
    expect.text(mg["mg ios"], "2500", "and an index-only scan finds every row")


def test_merge_gives_every_row_its_own_item_pointer(mg, expect):
    expect.text(mg["mg ctid"], "0", "and every row has its own item pointer")


def test_second_merge_retires_nothing(mg, expect):
    expect.text(mg["mg again"], "0", "a second merge_small_groups on the unchanged table retires nothing")


def test_compact_rewrite_count_is_unchanged(mg, expect):
    expect.text(mg["cr"], "0",
                "compact_rewrite still counts only groups with deleted rows: on 50 clean small groups it returns 0")


# ---- an open writer ---------------------------------------------------------------------------

def test_open_writer_sees_its_own_group(mg, expect):
    expect.text(mg["ot premise"], "601|600",
                "premise: the open transaction sees its own row in a row group of its own (601 groups), the others 600")


def test_merge_beside_open_writer_stops_with_55p03(mg, expect):
    expect.text(mg["ot 55P03"], "55P03",
                "beside an open writer, merge_small_groups stops with 55P03 once pgcolumnar.rewrite_lock_timeout runs out")


def test_merge_beside_open_writer_changes_nothing(mg, expect):
    expect.text(mg["ot unchanged"], "600", "and changes nothing: the 600 committed groups are still there")


def test_merge_after_writer_commits_retires_all_groups(mg, expect):
    expect.text(mg["ot retired"], "601", "once the writer commits, the merge retires all 601 groups, its row's included")


def test_writers_row_appears_once_after_merge(mg, expect):
    expect.text(mg["ot once"], "1|601",
                "and after the merge the writer's row is there exactly once, beside the other 600")


# ---- an older snapshot, and the projection ---------------------------------------------------

def test_merge_table_has_its_projection(mg, expect):
    expect.text(mg["os projection"], "1", "premise: the table has its projection")


def test_merge_under_old_snapshot_retires_the_groups(mg, expect):
    expect.text(mg["os retired"], "600", "under the old snapshot, the merge retires the 600 small groups")


def test_old_snapshot_read_the_rows_before_the_merge(mg, expect):
    expect.text(mg["os want"].split(":")[0], "600",
                "premise: the REPEATABLE READ snapshot read 600 rows before the merge")


@pytest.mark.parametrize("path", ["sequential scan", "custom scan", "index scan", "index-only scan"])
def test_old_snapshot_reads_the_same_rows_after_the_merge(mg, expect, path):
    expect.text(mg[("os", path)], mg["os want"],
                f"a REPEATABLE READ snapshot from before the merge reads the same rows afterwards ({path})")


def test_merge_range_query_plans_the_projection(mg, expect):
    expect.text(mg["os plan"], "1", "premise: the range query plans the projection")


def test_projection_scan_answers_as_the_plain_scan_after_merge(mg, expect):
    expect.text(mg["os proj"][0], mg["os proj"][1], "after the merge, a projection scan answers as the plain scan does")


# ---- a concurrent DELETE -----------------------------------------------------------------------

def test_delete_ran_during_the_merge_hold(mg, expect):
    expect.text(mg["cd premise"], "1|1", "premise: the DELETE ran during the merge's hold, and both finished")


def test_delete_during_merge_is_neither_lost_nor_doubled(mg, expect):
    expect.text(mg["cd rows"], "550:0",
                "a DELETE that starts after the merge chose its runs is neither lost nor applied twice")


def test_delete_during_merge_index_only_agrees(mg, expect):
    expect.text(mg["cd ios"], "550", "and an index-only scan agrees")


# ---- the visibility map of the merged groups --------------------------------------------------

def test_vacuum_marked_the_merge_groups_blocks(mg, expect):
    expect.text(mg["vg premise"], "t", "premise: VACUUM marked blocks of the 700-row groups all-visible")


def test_merge_retired_the_four_groups(mg, expect):
    expect.text(mg["vg retired"], "4", "the merge retires the four 700-row groups")


def test_index_only_counts_every_merged_row_once(mg, expect):
    expect.text(mg["vg ios"], "2800", "after the merge, an index-only scan counts every row once")


# ---- adjacency and order -------------------------------------------------------------------------

def test_merge_joins_only_adjacent_groups_in_order(mg, expect):
    expect.text(mg["ad"], "0|1",
                "only physically adjacent small groups merge: the full group between two runs stays, "
                "and row order by item pointer is kept")


# ---- the function's limits ------------------------------------------------------------------------

def test_merge_role_can_read_the_table(mg, expect):
    expect.text(mg["lim read"], "ok", "premise: the role can read the table it may not merge")


def test_merge_refuses_a_role_that_does_not_own_the_table(mg, expect):
    expect.text(mg["lim owner"], "42501", "a role that does not own the table may not merge it (42501)")


def test_merge_refuses_a_null_table_name(mg, expect):
    expect.text(mg["lim null"], "22004", "a NULL table name is refused (22004)")


def test_merge_refuses_min_fill_zero(mg, expect):
    expect.text(mg["lim zero"], "22023", "min_fill 0 is refused (22023)")


def test_merge_refuses_min_fill_above_one(mg, expect):
    expect.text(mg["lim over"], "22023", "min_fill above 1 is refused (22023)")


def test_merge_refuses_a_table_that_is_not_columnar(mg, expect):
    expect.text(mg["lim heap"], "42809", "a table that is not columnar is refused (42809)")
