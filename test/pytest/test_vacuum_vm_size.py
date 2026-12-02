"""VACUUM bounds the visibility-map fork by the table's rows, not by its highest row
number (#2313). The pytest twin of `test/vacuum_vm_size.sh`, every check by the shell's
name.

The VM holds two bits per synthetic block (row number / 291), and the bit for block B
lives on VM page B / 32672. Before #2313 lazy VACUUM set a bit for every block an
all-visible row group covers, so the fork reached the highest such block: 1300 rows
with one row group past a gap gave a 529 MB fork. VACUUM now sets bits only below
max(1, ceil(64 * (ceil(rows / 291) + 1) / 32672)) VM pages, and truncates a longer fork
unless VACUUM (TRUNCATE false) says not to.

A missing bit is safe and a wrong bit is not: an index-only scan answers from the index
only where the bit is set. So the readings are the fork's size on the issue's fixture,
index-only answers against a sequential scan by md5, 0 heap fetches on dense blocks (the
bound must not switch the VM off), a fork already past the bound shrinking while keeping
its low bits, and a delete and an insert committed after VACUUM leaving index-only scans
right. That the truncation is WAL-logged needs a crash restart, which this file does not
do; the PR for #2313 measured it by hand.

The gap is made by #2299's test hook, pgcolumnar.reserve_row_numbers_test, which moves the
next row number to block 2,200,000,000. Since #2299 a writer gives back the row numbers it
did not use, so neither single-row commits nor inserts rolled back to a savepoint leave a
gap on demand any more. A premise reads the highest ctid.

ON A PRIVATE DATABASE, and each VACUUM that a reading depends on is retried until the
measured blocks are all-visible (#1875): a session in this database with an older
snapshot holds back VACUUM's horizon. Built once by a module fixture in the shell's
order; each test asserts one reading.
"""
import re
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_vacuum_vm_size"
SPAN = 291        # row numbers per synthetic block: MaxHeapTuplesPerPage at BLCKSZ 8192
PAGE = 8192
VAC_TRIES = 100   # VACUUMs before a held-back horizon is a premise failure (#1875)
VAC_PAUSE = 0.2

# an index-only scan forced, with the columnar custom scan, which would otherwise
# take the table, off; and every index path off, so the answer comes from the table
IOS = "-c enable_seqscan=off -c enable_bitmapscan=off -c enable_indexscan=off -c pgcolumnar.enable_custom_scan=off"
HEAP = "-c enable_indexscan=off -c enable_indexonlyscan=off -c enable_bitmapscan=off"


def _failed(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _rows(dsn, sql, options=None):
    """-> every row of sql on a connection of its own, or the failure as a query_error()."""
    try:
        kw = {"options": options} if options else {}
        with psycopg.connect(dsn, autocommit=True, **kw) as conn:
            return conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return _failed(exc)


def _value(dsn, sql, options=None):
    rows = _rows(dsn, sql, options)
    if not isinstance(rows, list):
        return rows
    if not rows or rows[0][0] is None:
        return ""
    v = rows[0][0]
    return {True: "t", False: "f"}[v] if isinstance(v, bool) else str(v)


def _num(v):
    return int(v) if isinstance(v, str) and v.isdigit() else v


def _run(dsn, *sqls):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for sql in sqls:
                conn.execute(sql)
    except psycopg.Error as exc:
        print(f"-- step failed: {str(exc).splitlines()[0] if str(exc) else exc!r}")


def _ids_sql(rel, lo, hi):
    return (f"SELECT md5(coalesce(string_agg(id::text, ',' ORDER BY id), '')) FROM "
            f"(SELECT id FROM {rel} WHERE id BETWEEN {lo} AND {hi} ORDER BY id) s")


def _plan(dsn, rel, lo, hi):
    """-> "ios" when the ids query runs as an Index Only Scan on rel, else its first line."""
    rows = _rows(dsn, "EXPLAIN (COSTS OFF) " + _ids_sql(rel, lo, hi), IOS)
    if not isinstance(rows, list):
        return rows
    plan = "\n".join(r[0] for r in rows)
    return "ios" if re.search(rf"Index Only Scan using \S+ on {rel}\b", plan) else plan.splitlines()[0]


def _fetches(dsn, rel, lo, hi):
    """-> the Heap Fetches of an index-only scan of ids in [lo, hi], or the plan."""
    rows = _rows(dsn, "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
                      f"SELECT count(id) FROM {rel} WHERE id BETWEEN {lo} AND {hi}", IOS)
    if not isinstance(rows, list):
        return rows
    plan = " | ".join(r[0] for r in rows)
    m = re.search(r"Heap Fetches: (\d+)", plan)
    return int(m.group(1)) if m else f"no heap fetches line: {plan}"


def _vacuum_until_visible(dsn, rel, *blocks):
    miss = list(blocks)
    for n in range(1, VAC_TRIES + 1):
        if n > 1:
            time.sleep(VAC_PAUSE)
        _run(dsn, f"VACUUM {rel}")
        miss = [b for b in blocks
                if _value(dsn, f"SELECT pgcolumnar.vm_is_visible('{rel}', {b})") != "t"]
        if not miss:
            return "yes"
    holders = _value(dsn, "SELECT coalesce(string_agg(backend_type || ' pid ' || pid || ' xmin ' || "
                          "backend_xmin, ', '), 'none') FROM pg_stat_activity WHERE datname = "
                          "current_database() AND pid <> pg_backend_pid() AND backend_xmin IS NOT NULL")
    return (f"no (after {VAC_TRIES} VACUUMs of {rel}, blocks {miss} of {list(blocks)} still not "
            f"all-visible; xmin holders in this database: {holders})")


def _crashes(cluster):
    """-> how many backends the server log says died, or a failed reading when the log
    can't be read: a blind count must not read as "no crashes"."""
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


@pytest.fixture(scope="module")
def vm(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        vis = lambda rel, blk: _value(dsn, f"SELECT pgcolumnar.vm_is_visible('{rel}', {blk})")
        vm_bytes = lambda rel: _num(_value(dsn, f"SELECT pg_relation_size('{rel}', 'vm')"))
        ios_md5 = lambda rel, lo, hi: _value(dsn, _ids_sql(rel, lo, hi), IOS)
        heap_md5 = lambda rel, lo, hi: _value(dsn, _ids_sql(rel, lo, hi), HEAP)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        if _value(dsn, "SELECT current_setting('block_size')") != "8192":
            pytest.fail("PREMISE FAILED: block_size is not 8192; the arithmetic is written for it",
                        pytrace=False)
        r = {}

        # ---- Part 1: the issue's table: 2000 dense rows, a gap, one 1000-row group ----
        _run(dsn, "CREATE TABLE gv (id int PRIMARY KEY, v text) USING pgcolumnar",
             "INSERT INTO gv SELECT g, 'low' FROM generate_series(1, 2000) g",
             "SELECT pgcolumnar.reserve_row_numbers_test('gv', 291 * 2200000000::bigint)",
             "INSERT INTO gv SELECT g, 'high' FROM generate_series(100001, 101000) g")
        r["gv rows"] = _value(dsn, "SELECT count(*) FROM gv")
        r["gv top block"] = _num(_value(dsn, "SELECT max((ctid::text::point)[0])::bigint FROM gv"))
        r["gv vacuumed"] = _vacuum_until_visible(dsn, "gv", 1, 5)
        r["gv vm"] = vm_bytes("gv")
        r["gv plan"] = _plan(dsn, "gv", 1, 200000)
        r["gv ios"], r["gv heap"] = ios_md5("gv", 1, 200000), heap_md5("gv", 1, 200000)
        r["gv high fetches"] = _fetches(dsn, "gv", 100001, 101000)
        r["gv low fetches"] = _fetches(dsn, "gv", 300, 1700)

        # ---- Part 2: a dense table keeps its VM ----
        _run(dsn, "CREATE TABLE dv (id int PRIMARY KEY, v text) USING pgcolumnar",
             "INSERT INTO dv SELECT g, 'd' FROM generate_series(1, 30000) g")
        r["dv vacuumed"] = _vacuum_until_visible(dsn, "dv", 1000 // SPAN, 29000 // SPAN)
        r["dv plan"] = _plan(dsn, "dv", 1, 40000)
        r["dv fetches"] = _fetches(dsn, "dv", 1000, 29000)

        # ---- Part 3: a fork already past the bound shrinks, and keeps its low bits ----
        _run(dsn, "CREATE TABLE sv (id int PRIMARY KEY, v text) USING pgcolumnar",
             "INSERT INTO sv SELECT g, 's' FROM generate_series(1, 30000) g")
        r["sv vacuumed"] = _vacuum_until_visible(dsn, "sv", 1000 // SPAN, 29000 // SPAN)
        grew = _value(dsn, "SELECT pgcolumnar.vm_selftest('sv', 100000000)")
        r["sv grown"] = f"{grew} {vm_bytes('sv')}"
        _run(dsn, "VACUUM (TRUNCATE false) sv")
        r["sv kept"] = vm_bytes("sv")
        # The shrink's AccessExclusiveLock is WAL-logged at wal_level >= replica and
        # assigns an xid; taken under PROC_IN_VACUUM it aborted every cassert build
        # (jdatcmd's review of #2316). The crash count is what a cassert leg reads.
        r["wal_level"] = _value(dsn, "SELECT current_setting('wal_level') IN ('replica', 'logical')")
        before = _crashes(pgc_cluster)
        _run(dsn, "VACUUM sv")
        after = _crashes(pgc_cluster)
        alive = _value(dsn, "SELECT 1")
        r["sv crashes"] = (f"{after - before}|{alive}" if isinstance(before, int) and isinstance(after, int)
                           else after if not isinstance(after, int) else before)
        r["sv shrunk"] = vm_bytes("sv")
        r["sv high bit"] = vis("sv", 100000000)
        r["sv plan"] = _plan(dsn, "sv", 1, 40000)
        r["sv fetches"] = _fetches(dsn, "sv", 1000, 29000)

        # ---- Part 4: no wrong bit after writes committed from other sessions ----
        for sql in ("DELETE FROM dv WHERE id BETWEEN 2000 AND 2100",
                    "INSERT INTO dv SELECT g, 'n' FROM generate_series(30001, 30500) g",
                    "DELETE FROM gv WHERE id BETWEEN 600 AND 650 OR id BETWEEN 100001 AND 100100",
                    "INSERT INTO gv SELECT g, 'n' FROM generate_series(101001, 101300) g",
                    "DELETE FROM sv WHERE id BETWEEN 5000 AND 5050",
                    "INSERT INTO sv SELECT g, 'n' FROM generate_series(30001, 30500) g"):
            _run(dsn, sql)
        r["after counts"] = _value(dsn, "SELECT (SELECT count(*) FROM dv) || ' ' || (SELECT count(*) FROM gv)"
                                        " || ' ' || (SELECT count(*) FROM sv)")
        for t, hi in (("dv", 40000), ("gv", 200000), ("sv", 40000)):
            r[f"{t} after"] = (ios_md5(t, 1, hi), heap_md5(t, 1, hi))

        # ---- Part 5 (jdatcmd's review): the bound without the truncation, and a truncation
        # that never waits. W13 (no bound in the setter) passed every arm a plain VACUUM
        # reaches, because the truncation cut the fork back; VACUUM (TRUNCATE false) keeps it.
        _run(dsn, "CREATE TABLE tv (id int PRIMARY KEY, v text) USING pgcolumnar",
             "INSERT INTO tv SELECT g, 'low' FROM generate_series(1, 1000) g",
             "SELECT pgcolumnar.reserve_row_numbers_test('tv', 20000000)",
             "INSERT INTO tv SELECT g, 'high' FROM generate_series(100001, 100500) g")
        r["tv top block"] = _num(_value(dsn, "SELECT max((ctid::text::point)[0])::bigint FROM tv"))
        r["tv vacuumed"] = "no"
        for n in range(1, VAC_TRIES + 1):
            if n > 1:
                time.sleep(VAC_PAUSE)
            _run(dsn, "VACUUM (TRUNCATE false) tv")
            if vis("tv", 1) == "t" and vis("tv", 2) == "t":
                r["tv vacuumed"] = "yes"
                break
        r["tv vm"] = vm_bytes("tv")

        # W2 (an unconditional lock before the truncation) waited behind any reader.
        _run(dsn, "CREATE TABLE wv (id int PRIMARY KEY, v text) USING pgcolumnar",
             "INSERT INTO wv SELECT g, 'w' FROM generate_series(1, 30000) g")
        r["wv vacuumed"] = _vacuum_until_visible(dsn, "wv", 1, 100)
        _value(dsn, "SELECT pgcolumnar.vm_selftest('wv', 100000000)")
        r["wv grown"] = vm_bytes("wv")
        reader = psycopg.connect(dsn)
        try:
            reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            reader.execute("SELECT count(*) FROM wv").fetchone()
            r["wv held"] = _value(dsn, "SELECT count(*) FROM pg_locks WHERE relation = 'wv'::regclass AND granted "
                                       "AND pid <> pg_backend_pid()")
            try:
                with psycopg.connect(dsn, autocommit=True) as v:
                    v.execute("SET statement_timeout = '10s'")
                    v.execute("VACUUM wv")
                vac = "ok"
            except psycopg.Error as exc:
                vac = exc.sqlstate or type(exc).__name__
            r["wv held vacuum"] = f"{vac}|{vm_bytes('wv')}"
        finally:
            reader.close()
        _run(dsn, "VACUUM wv")
        r["wv shrunk"] = vm_bytes("wv")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- Part 1: the issue's table ------------------------------------------------

def test_the_gapped_table_holds_3000_rows(vm, expect):
    expect.text(vm["gv rows"], "3000", "premise: the gapped table holds 3000 rows")


def test_the_gapped_tables_highest_row_lies_past_block_1000000000(vm, expect):
    top = vm["gv top block"]
    expect.text("yes" if isinstance(top, int) and top > 1000000000 else f"no [{top}]", "yes",
                "premise: the gapped table's highest row lies past synthetic block 1000000000")


def test_a_vacuum_of_gv_set_its_low_blocks_all_visible(vm, expect):
    expect.text(vm["gv vacuumed"], "yes",
                "a VACUUM of gv set its low blocks all-visible within the retry budget")


def test_vacuum_leaves_the_gapped_tables_vm_fork_at_one_page(vm, expect):
    expect.num(vm["gv vm"], PAGE, "VACUUM leaves the gapped table's VM fork at one page")


def test_the_gapped_tables_reads_use_an_index_only_scan(vm, expect):
    expect.text(vm["gv plan"], "ios", "premise: the gapped table's reads use an Index Only Scan")


def test_an_index_only_scan_of_the_gapped_table_returns_what_a_sequential_scan_returns(vm, expect):
    expect.text(vm["gv ios"], vm["gv heap"],
                "an index-only scan of the gapped table returns what a sequential scan returns")


def test_the_gapped_tables_rows_past_the_bound_are_fetched(vm, expect):
    expect.num(vm["gv high fetches"], 1000,
               "the gapped table's rows past the bound are fetched, one heap fetch per row")


def test_the_gapped_tables_low_blocks_keep_their_bits(vm, expect):
    expect.num(vm["gv low fetches"], 0, "the gapped table's low blocks keep their bits: 0 heap fetches")


# ---- Part 2: a dense table keeps its VM ----------------------------------------

def test_a_vacuum_of_dv_set_its_blocks_all_visible(vm, expect):
    expect.text(vm["dv vacuumed"], "yes",
                "a VACUUM of dv set its blocks all-visible within the retry budget")


def test_the_dense_tables_reads_use_an_index_only_scan(vm, expect):
    expect.text(vm["dv plan"], "ios", "premise: the dense table's reads use an Index Only Scan")


def test_a_dense_tables_index_only_scan_makes_0_heap_fetches_after_vacuum(vm, expect):
    expect.num(vm["dv fetches"], 0, "a dense table's index-only scan makes 0 heap fetches after VACUUM")


# ---- Part 3: a fork already past the bound shrinks ------------------------------

def test_a_vacuum_of_sv_set_its_blocks_all_visible(vm, expect):
    expect.text(vm["sv vacuumed"], "yes",
                "a VACUUM of sv set its blocks all-visible within the retry budget")


def test_a_bit_set_at_block_100000000_grew_svs_vm_fork(vm, expect):
    expect.text(vm["sv grown"], f"t {3061 * PAGE}",
                "premise: a bit set at block 100000000 grew sv's VM fork to 3061 pages")


def test_vacuum_truncate_false_leaves_the_oversized_fork_alone(vm, expect):
    expect.num(vm["sv kept"], 3061 * PAGE, "VACUUM (TRUNCATE false) leaves the oversized fork alone")


def test_premise_the_server_runs_at_wal_level_replica(vm, expect):
    expect.text(vm["wal_level"], "t",
                "premise: the server runs at wal_level replica or above, so the shrink's lock is WAL-logged")


def test_no_backend_terminated_during_the_shrinking_vacuum(vm, expect):
    expect.text(vm["sv crashes"], "0|1", "no backend was terminated by a signal during the shrinking VACUUM")


def test_vacuum_shrinks_the_oversized_fork_to_one_page(vm, expect):
    expect.num(vm["sv shrunk"], PAGE, "VACUUM shrinks the oversized fork to one page")


def test_the_shrunk_fork_no_longer_reports_block_100000000_all_visible(vm, expect):
    expect.text(vm["sv high bit"], "f", "the shrunk fork no longer reports block 100000000 all-visible")


def test_the_shrunk_tables_reads_use_an_index_only_scan(vm, expect):
    expect.text(vm["sv plan"], "ios", "premise: the shrunk table's reads use an Index Only Scan")


def test_the_shrunk_tables_index_only_scan_still_makes_0_heap_fetches(vm, expect):
    expect.num(vm["sv fetches"], 0, "the shrunk table's index-only scan still makes 0 heap fetches")


# ---- Part 4: no wrong bit ------------------------------------------------------

def test_the_writes_after_vacuum_changed_the_three_tables(vm, expect):
    expect.text(vm["after counts"], "30399 3149 30449",
                "premise: the writes after VACUUM changed the three tables")


def test_after_writes_the_dense_tables_index_only_scan_is_right(vm, expect):
    ios, heap = vm["dv after"]
    expect.text(ios, heap,
                "after a delete and an insert, the dense table's index-only scan returns what a sequential scan returns")


def test_after_writes_the_gapped_tables_index_only_scan_is_right(vm, expect):
    ios, heap = vm["gv after"]
    expect.text(ios, heap,
                "after a delete and an insert, the gapped table's index-only scan returns what a sequential scan returns")


def test_after_writes_the_shrunk_tables_index_only_scan_is_right(vm, expect):
    ios, heap = vm["sv after"]
    expect.text(ios, heap,
                "after a delete and an insert, the shrunk table's index-only scan returns what a sequential scan returns")


def test_premise_tv_high_rows_lie_past_one_vm_page(vm, expect):
    expect.text("yes" if isinstance(vm["tv top block"], int) and vm["tv top block"] > 32672
                else f"no [{vm['tv top block']}]", "yes",
                "premise: tv's high rows lie past one VM page of blocks (32672)")


def test_premise_vacuum_truncate_false_sets_tv_low_blocks(vm, expect):
    expect.text(vm["tv vacuumed"], "yes",
                "premise: VACUUM (TRUNCATE false) sets tv's low blocks all-visible within the retry budget")


def test_vacuum_truncate_false_keeps_the_fork_within_the_bound(vm, expect):
    expect.num(vm["tv vm"], PAGE, "VACUUM (TRUNCATE false) keeps tv's VM fork within the bound, one page")


def test_premise_wv_vacuumed(vm, expect):
    expect.text(vm["wv vacuumed"], "yes", "premise: a VACUUM of wv set its blocks all-visible within the retry budget")


def test_premise_wv_fork_grew(vm, expect):
    expect.num(vm["wv grown"], 3061 * PAGE, "premise: a bit set at block 100000000 grew wv's VM fork to 3061 pages")


def test_premise_a_reader_holds_wv(vm, expect):
    expect.text(vm["wv held"], "1", "premise: a REPEATABLE READ reader holds wv open")


def test_vacuum_does_not_wait_behind_a_reader(vm, expect):
    expect.text(vm["wv held vacuum"], f"ok|{3061 * PAGE}",
                "with a reader holding wv open, VACUUM returns without waiting and leaves the fork")


def test_next_vacuum_shrinks_once_the_reader_is_gone(vm, expect):
    expect.num(vm["wv shrunk"], PAGE, "once the reader is gone, the next VACUUM shrinks wv's fork to one page")
