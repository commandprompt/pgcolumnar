"""Coalescing adjacent frees must merge them, stay correct, and never cost file size.

Phase F split/coalesce: with `pgcolumnar.reclaim_coalesce` on, an oversized freed
range is split on reuse and adjacent same-transaction frees are merged. The same
retire+recluster workload runs in both modes and must agree on the data while
disagreeing on the free list -- fewer `free_space` rows with coalescing on is the
direct, deterministic evidence that the coalesce path ran at all.

Independent of test/native_reclaim_frag.sh: same public seam (`pgcolumnar.free_space`,
`pg_relation_size`, and the maintenance functions), own fixture, own observations.
Assertion names match the shell suite so the two can be compared by name, not by
importing each other.

Row sets are compared as sorted tuples in Python rather than through `pgc_set_hash`,
which keeps the two harnesses independent by construction.

WHAT THE PORT ASSERTS THAT THE ORIGINAL SWALLOWS. The original wraps the whole
build-and-compact sequence in `{ ... } >/dev/null 2>&1`. That is deliberate -- the
noise is real -- but it means a failed `INSERT`, a refused `set_options` or an errored
`compact` produces exactly the same visible state as a successful one, and the arms
below it would then compare two empty tables and report parity. Here the driver raises
on any of them, and the row counts are asserted per mode before anything is compared,
so "both modes agree" cannot be satisfied by both modes having done nothing.

THE SPLIT IS MEASURED AS A GAP (#1339). "Never larger" cannot see it: with the split
switched off (`if (pgcolumnar_reclaim_coalesce)` around the remnant insert made
`if (false)`) the final sizes stayed 262144 against 286720, and the arm stayed green.
What the missing split does leave is a tail that belongs to nothing: no live group
and no `free_space` row covers it. So the live groups, rounded up to whole pages as
the allocator reserves them, and the free ranges are laid out in offset order, and
each must end where the next one starts.
"""
import contextlib
import io

import psycopg

from pgc_horizon import retry_past_horizon, settle_horizon

ROWS = 30_000
GROUP = 1_000
DEL_LO, DEL_HI = 6001, 24000
LIVE = ROWS - (DEL_HI - DEL_LO + 1)
DEAD_GROUPS = (DEL_HI - DEL_LO + 1) // GROUP   # 18 whole groups of 1000 rows

GEN = (f"SELECT g AS id, repeat('ab', 5 + ((g / 1000) % 16) * 8) AS payload "
       f"FROM generate_series(1, {ROWS}) g")


GAPS = """
WITH p AS (SELECT current_setting('block_size')::bigint - 24 AS pg),
r AS (SELECT file_offset AS off, ((byte_length + p.pg - 1) / p.pg) * p.pg AS len
        FROM pgcolumnar.row_group, p
       WHERE storage_id = pgcolumnar.get_storage_id('n') AND byte_length > 0
      UNION ALL
      SELECT file_offset, byte_length FROM pgcolumnar.free_space
       WHERE storage_id = pgcolumnar.get_storage_id('n')),
s AS (SELECT off, len, lead(off) OVER (ORDER BY off) AS nxt FROM r)
SELECT count(*) FILTER (WHERE nxt > off + len),
       coalesce(sum(nxt - off - len) FILTER (WHERE nxt > off + len), 0)
  FROM s
"""


def _rows(conn, table):
    with conn.cursor() as cur:
        cur.execute(f"SELECT id, payload FROM {table}")
        return sorted(cur.fetchall())


def _run(conn, expect, mode):
    """One whole cycle in one coalesce mode.

    -> (free rows after compact, final size, (gaps, unowned bytes) after recluster,
        (groups compact retired, compact calls))
    """
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS n")
        cur.execute("DROP TABLE IF EXISTS h")
        cur.execute(f"SET pgcolumnar.reclaim_coalesce = {mode}")
        # NO AUTOVACUUM ON THE FIXTURE (#1975). An autovacuum of n would retire the
        # dead groups itself, in the server's coalesce mode rather than this one. An
        # autoanalyze holds a snapshot, and while it does, compact retires nothing.
        cur.execute("CREATE TABLE h (id int, payload text) WITH (autovacuum_enabled = false)")
        cur.execute("CREATE TABLE n (id int, payload text) USING pgcolumnar "
                    "WITH (autovacuum_enabled = false)")
        cur.execute(
            f"SELECT pgcolumnar.set_options('n', stripe_row_limit => {GROUP}, "
            f"chunk_group_row_limit => {GROUP})"
        )
        cur.execute(f"INSERT INTO h {GEN}")
        cur.execute(f"INSERT INTO n {GEN}")
        cur.execute("SELECT count(*) FROM n")
        expect.num(cur.fetchone()[0], ROWS,
                   f"premise: coalesce {mode} -- n holds all {ROWS} rows before the delete")

        # A large CONTIGUOUS block, so compaction frees many small adjacent ranges in
        # one transaction -- which is the only shape coalescing can merge.
        cur.execute(f"DELETE FROM h WHERE id BETWEEN {DEL_LO} AND {DEL_HI}")
        cur.execute(f"DELETE FROM n WHERE id BETWEEN {DEL_LO} AND {DEL_HI}")
        # WAIT FOR THE HORIZON (#1975). compact retires a group only once no
        # transaction in this database can still see its rows. A transaction whose
        # snapshot or transaction ID is older than the DELETE holds that back: an
        # autoanalyze of some other table, a prepared transaction, a replication
        # slot. compact then retires 0 groups and frees nothing. So
        # retry_past_horizon calls it again, for up to 30 s, until all the dead
        # groups are retired. An error from compact raises at once. When the wait
        # runs out, it prints what holds the horizon back (#1981).
        retired, tries = retry_past_horizon(conn, "SELECT pgcolumnar.compact('n')",
                                            DEAD_GROUPS)
        cur.execute("SELECT count(*) FROM n")
        expect.num(cur.fetchone()[0], LIVE,
                   f"premise: coalesce {mode} -- {LIVE} rows survive the delete")

        # Counted before anything consumes them.
        cur.execute(
            "SELECT count(*) FROM pgcolumnar.free_space "
            "WHERE storage_id = pgcolumnar.get_storage_id('n')"
        )
        free_rows = cur.fetchone()[0]

        # Force large output groups and recluster, which reuses the freed space.
        cur.execute(
            "SELECT pgcolumnar.set_options('n', stripe_row_limit => 20000, "
            "chunk_group_row_limit => 20000)"
        )
        cur.execute("SELECT pgcolumnar.recluster('n', 'id')")
        cur.execute("SELECT pg_relation_size('n')")
        size = cur.fetchone()[0]
        cur.execute(GAPS)
        gaps, unowned = cur.fetchone()
    return free_rows, size, (gaps, int(unowned)), (retired, tries)


def test_native_reclaim_frag(pgc_conn, expect):
    on_free, on_size, on_gap, on_ret = _run(pgc_conn, expect, "on")
    expect.rows(_rows(pgc_conn, "n"), _rows(pgc_conn, "h"),
                "coalesce on: parity with heap")

    off_free, off_size, off_gap, off_ret = _run(pgc_conn, expect, "off")
    expect.rows(_rows(pgc_conn, "n"), _rows(pgc_conn, "h"),
                "coalesce off: parity with heap")

    print(f"-- (groups compact retired, compact calls): on={on_ret} off={off_ret}, "
          f"of {DEAD_GROUPS}")
    print(f"-- free_space rows after compact: on={on_free} off={off_free}")
    print(f"-- final file size: on={on_size} off={off_size}")
    print(f"-- (gaps, unowned bytes) after recluster: on={on_gap} off={off_gap}")

    # EACH MODE MUST HAVE FREED THE SAME 18 GROUPS (#1975). If compact retired
    # nothing in one mode, that mode freed nothing, and every arm below compares
    # against an empty free list. With the on run empty, "fewer rows with
    # coalescing on" reads 0 < 18 as a pass. So both counts are checked, as numbers.
    expect.num(on_ret[0], DEAD_GROUPS, "coalesce on: compact retired every dead group")
    expect.num(off_ret[0], DEAD_GROUPS, "coalesce off: compact retired every dead group")

    # THE COMPARISON NEEDS SOMETHING TO MERGE (#1975). With coalescing off, compact
    # must leave many separate free ranges. CI once counted 0 here, and "fewer rows
    # with coalescing on" then failed as a verdict on coalescing it could not give.
    # An arm, not a premise: a snapshot held past the wait above reddens it.
    expect.text(
        "yes" if off_free > 1 else f"no (off={off_free})",
        "yes",
        "coalesce off: compact leaves more than one free_space row",
    )
    expect.text(
        "yes" if on_free < off_free else f"no (on={on_free} off={off_free})",
        "yes",
        "coalesce merges adjacent frees (fewer free_space rows)",
    )
    expect.text(
        "yes" if on_size <= off_size else f"no (on={on_size} off={off_size})",
        "yes",
        "coalesce never larger than whole-range reuse",
    )
    expect.text(
        f"{on_gap[0]} gaps of {on_gap[1]} bytes",
        "0 gaps of 0 bytes",
        "coalesce on: reuse splits an oversized freed range, so no byte between "
        "ranges is lost",
    )

    # A RED NAMES WHAT HOLDS THE HORIZON (#1981). When compact still retires too
    # few groups after the wait, retry_past_horizon prints horizon_holders. CI once
    # went red here with no way to tell which session held the horizon. So a second
    # session holds a snapshot, and a wait that cannot reach its count ("SELECT 0",
    # 2 calls) must print a report that names its pid.
    with psycopg.connect(pgc_conn.info.dsn, autocommit=True) as holder:
        holder.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        pid = holder.execute("SELECT pg_backend_pid()").fetchone()[0]
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            retry_past_horizon(pgc_conn, "SELECT 0", 1, calls=2, pause=0)
        holder.execute("ROLLBACK")
    lines = out.getvalue().splitlines()
    print(f"-- what a short wait printed while pid {pid} holds a snapshot:")
    for line in lines:
        print(f"--   {line}")
    expect.text(
        "named" if any(f"session pid={pid} " in line for line in lines)
        else f"not named (pid={pid})",
        "named",
        "the horizon report names a session that holds a snapshot",
    )


def _rewrite(conn, mode, groups, *wheres):
    """One DELETE and one compact_rewrite for each WHERE, all in one transaction, on a
    table of `groups` row groups of 4 rows. -> per step "groups/rows written/ranges", then
    the gaps and the rows. The free_space rows written are counted, not the time (#2665)."""
    written = "SELECT pg_stat_get_xact_tuples_inserted('pgcolumnar.free_space'::regclass)"
    out = ""
    with conn.cursor() as cur:
        def one(sql):
            cur.execute(sql)
            return cur.fetchone()

        cur.execute(f"SET pgcolumnar.reclaim_coalesce = {mode}")
        cur.execute("DROP TABLE IF EXISTS n")
        cur.execute("CREATE TABLE n (id int, v int) USING pgcolumnar "
                    "WITH (autovacuum_enabled = false)")
        cur.execute(f"DO $$ BEGIN FOR i IN 0..{groups} - 1 LOOP INSERT INTO n "
                    "SELECT i * 4 + k, k FROM generate_series(1, 4) k; END LOOP; END $$")
        with conn.transaction():
            for where in wheres:
                cur.execute(f"DELETE FROM n WHERE {where}")
                was = one(written)[0]
                done = one("SELECT pgcolumnar.compact_rewrite('n')")[0]
                ranges = one("SELECT count(*) FROM pgcolumnar.free_space "
                             "WHERE storage_id = pgcolumnar.get_storage_id('n')")[0]
                out += f"{done}/{one(written)[0] - was}/{ranges} "
        gaps, unowned = one(GAPS)
        rows = one("SELECT count(*) FROM n")[0]
        cur.execute("RESET pgcolumnar.reclaim_coalesce")
    return f"{out}{gaps} gaps of {int(unowned)} bytes, {rows} rows"


def test_one_command_records_its_ranges_once(pgc_conn, expect):
    expect.text(_rewrite(pgc_conn, "on", 600, "id % 4 = 0"),
                "600/1/1 0 gaps of 0 bytes, 1800 rows",
                "compact_rewrite of many row groups writes their joined range once")
    expect.text(_rewrite(pgc_conn, "on", 300, "id % 8 = 0", "id % 8 = 4"),
                "150/150/150 150/1/1 0 gaps of 0 bytes, 900 rows",
                "it joins its ranges with those that the same transaction freed before, on both sides")
    expect.text(_rewrite(pgc_conn, "off", 300, "id % 8 = 0", "id % 8 = 4"),
                "150/150/150 150/150/300 0 gaps of 0 bytes, 900 rows",
                "coalesce off: compact_rewrite records a range for each row group")


def _retire(conn, options, call):
    """-> "groups retired, whether free_space holds all their bytes in whole pages", for a
    table of 30 row groups of 100 rows. Each command that retires groups records their space
    with a call of its own, so a missed call loses the space without a word (#2665)."""
    page = conn.execute("SELECT current_setting('block_size')::int - 24").fetchone()[0]
    conn.execute("DROP TABLE IF EXISTS n")
    conn.execute("CREATE TABLE n (id int, ts timestamptz) USING pgcolumnar WITH (autovacuum_enabled = false)")
    conn.execute(f"SELECT pgcolumnar.set_options('n', {options})")
    for i in range(30):
        conn.execute(f"INSERT INTO n SELECT {i * 100} + k, now() - interval '10 days' FROM generate_series(1, 100) k")
    lengths = conn.execute("SELECT byte_length FROM pgcolumnar.row_group "
                           "WHERE storage_id = pgcolumnar.get_storage_id('n')").fetchall()
    was = sum(-(-int(b) // page) * page for (b,) in lengths)
    settle_horizon(conn)  # merge_small_groups leaves a group that an open snapshot does not see
    retired = conn.execute(f"SELECT {call}").fetchone()[0]
    free = sum(int(b) for (b,) in conn.execute(
        "SELECT byte_length FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('n')"))
    return f"{retired} retired, " + ("all their space" if free == was else f"{free} of {was} bytes")


def test_merge_small_groups_records_the_space(pgc_conn, expect):
    expect.text(_retire(pgc_conn, "stripe_row_limit => 1000", "pgcolumnar.merge_small_groups('n')"),
                "30 retired, all their space",
                "merge_small_groups records the space of every row group it retires")


def test_expire_records_the_space(pgc_conn, expect):
    expect.text(_retire(pgc_conn, "ttl_column => 'ts', ttl_interval => '1 day'", "pgcolumnar.expire('n')"),
                "30 retired, all their space",
                "expire records the space of every row group it retires")
