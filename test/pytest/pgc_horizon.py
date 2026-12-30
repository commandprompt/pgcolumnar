"""Wait for the oldest-xmin horizon before reading what compact or truncate freed.

The pytest twin of `pgc_retry_past_horizon` and `pgc_horizon_holders` in
test/lib.sh (#1979, #1981).

compact retires a dead row group only when no transaction in the database is older
than the DELETE. truncate removes a freed range only when no transaction is older
than the compact that freed it. While such a transaction is open, either one returns
0 and the check after it measures nothing. An autoanalyze, or a session another test
left open, is enough. So `retry_past_horizon` runs the statement again every 0.5 s,
up to 60 calls (30 s), until the counts it returns add up to the number wanted.

When the total is still short, it prints what holds the horizon back, so a red
names the holder. pytest shows that output beside the failed check. The caller's
check reports the total itself.
"""
import time

CALLS = 60
PAUSE = 0.5

HOLDERS = """
SELECT 'session pid=' || pid || ' backend_type=' || coalesce(backend_type, '-')
       || ' database=' || coalesce(datname, '-') || ' state=' || coalesce(state, '-')
       || ' backend_xid=' || coalesce(backend_xid::text, '-')
       || ' backend_xmin=' || coalesce(backend_xmin::text, '-')
       || ' xact_start=' || coalesce(xact_start::text, '-')
       || ' query=' || translate(left(coalesce(query, ''), 200), E'\\n\\r\\t', '   ')
  FROM pg_stat_activity
 WHERE pid <> pg_backend_pid() AND (backend_xmin IS NOT NULL OR backend_xid IS NOT NULL)
UNION ALL
SELECT 'prepared transaction gid=' || gid || ' transaction=' || transaction
       || ' database=' || database || ' prepared=' || prepared
  FROM pg_prepared_xacts
UNION ALL
SELECT 'replication slot ' || slot_name || ' xmin=' || coalesce(xmin::text, '-')
       || ' catalog_xmin=' || coalesce(catalog_xmin::text, '-')
  FROM pg_replication_slots WHERE xmin IS NOT NULL OR catalog_xmin IS NOT NULL
"""


def horizon_holders(conn):
    """One line for each session, prepared transaction or replication slot that
    can hold the horizon back, or ["none found"]. Leaves out this session."""
    with conn.cursor() as cur:
        cur.execute(HOLDERS)
        rows = [r[0] for r in cur.fetchall()]
    return rows or ["none found"]


def retry_past_horizon(conn, sql, want, calls=CALLS, pause=PAUSE):
    """Run `sql`, which returns one integer, until the counts add up to `want`.

    -> (total, calls made). An error from `sql` raises at once, so it does not
    read as a held horizon.
    """
    total = made = 0
    with conn.cursor() as cur:
        while total < want and made < calls:
            if made:
                time.sleep(pause)
            cur.execute(sql)
            total += cur.fetchone()[0]
            made += 1
    if total < want:
        print(f"-- [{sql}] returned {total} of {want} in {made} calls. "
              "What holds the horizon back:")
        for line in horizon_holders(conn):
            print(f"--   {line}")
    return total, made


# The twin of `_pgc_horizon_blockers_since` in test/lib.sh (#1988, #1992, #1993).
# `since` is a query that returns one column, a: the age of the transaction to
# compare against, or NULL. compact and truncate use one horizon. The caller's own
# snapshot has as its xmin the oldest transaction ID running in any database. So a
# session with an xid, or a prepared transaction, holds the horizon back from any
# database. A snapshot with no xid holds it only from this database, or from a
# session with no database such as a walsender. Replication slots count too,
# physical or logical. xid has no ordering operator, so age() compares: the older
# xid has the larger age, and an xid equal to the one compared against holds it
# too. With nothing to compare against the query returns NULL, because a count
# would read 0 without measuring anything.
BLOCKERS_SINCE = """
WITH f AS ({since})
SELECT CASE WHEN f.a IS NOT NULL THEN
         (SELECT count(*) FROM pg_stat_activity
           WHERE pid <> pg_backend_pid()
             AND (age(backend_xid) >= f.a
                  OR ((datname = current_database() OR datid IS NULL)
                      AND age(backend_xmin) >= f.a)))
       + (SELECT count(*) FROM pg_prepared_xacts WHERE age(transaction) >= f.a)
       + (SELECT count(*) FROM pg_replication_slots WHERE age(xmin) >= f.a)
       END
  FROM f
"""
# truncate removes a freed range only when the horizon has passed the transaction
# that freed it (free_space.freed_xid). That is a full 64-bit xid (#2445), so it goes
# through xid8 to xid, its low 32 bits, before age(), as in lib.sh.
FREED_RANGE_BLOCKERS = BLOCKERS_SINCE.format(since="""
SELECT min(age(freed_xid::text::xid8::xid)) AS a FROM pgcolumnar.free_space
 WHERE storage_id = pgcolumnar.get_storage_id(%s) AND freed_xid >= 3""")
# compact retires a fully deleted row group only when the horizon has passed the
# transaction that deleted its rows: the xmin of its row in delete_vector.
DELETE_BLOCKERS = BLOCKERS_SINCE.format(since="""
SELECT min(age(xmin)) AS a FROM pgcolumnar.delete_vector
 WHERE storage_id = pgcolumnar.get_storage_id(%s) AND xmin::text::bigint >= 3""")


def _blockers(conn, sql, table):
    with conn.cursor() as cur:
        cur.execute(sql, (table,))
        return cur.fetchone()[0]


def freed_range_blockers(conn, table):
    """How many sessions, prepared transactions and replication slots hold the
    horizon at or before the newest range compact freed in `table` (see above).
    None when `table` has no freed range. A backend running VACUUM is counted
    although PostgreSQL skips it; that only makes a wait longer."""
    return _blockers(conn, FREED_RANGE_BLOCKERS, table)


def delete_blockers(conn, table):
    """How many sessions, prepared transactions and replication slots hold the
    horizon at or before the newest DELETE in `table` (#1993). None when `table`
    has no deleted rows."""
    return _blockers(conn, DELETE_BLOCKERS, table)


def _wait_no_blockers(conn, counter, table, what, calls, pause):
    """Call counter(conn, table) every `pause` seconds, up to `calls` times, until
    it reads 0. -> (blockers, calls made). When blockers is not 0, what holds the
    horizon is printed. blockers is None, after one call, when there is nothing to
    compare against (#1992), so a check that wants 0 fails."""
    n = made = 0
    while made < calls:
        if made:
            time.sleep(pause)
        n = counter(conn, table)
        made += 1
        if n is None:
            print(f"-- no count for {table}: nothing to compare against")
            return None, made
        if n == 0:
            break
    if n != 0:
        print(f"-- {what} is still held after {made} calls ({n}). What holds the horizon back:")
        for line in horizon_holders(conn):
            print(f"--   {line}")
    return n, made


def wait_freed_range_past_horizon(conn, table, calls=CALLS, pause=PAUSE):
    """Wait until nothing holds the horizon at or before the newest range compact
    freed in `table` (#1988). For a check that a truncate does NOT shrink the file:
    while the horizon holds, truncate leaves the file alone for that reason alone.
    -> (blockers, calls made), as `_wait_no_blockers`."""
    return _wait_no_blockers(conn, freed_range_blockers, table,
                             f"the newest range freed in {table}", calls, pause)


def wait_delete_past_horizon(conn, table, calls=CALLS, pause=PAUSE):
    """Wait until nothing holds the horizon at or before the newest DELETE in
    `table` (#1993). For a compact that must run once, inside a statement the check
    reads. Once this reads 0, no new session can hold the horizon there: a snapshot
    taken later has a newer xmin. -> (blockers, calls made), as `_wait_no_blockers`."""
    return _wait_no_blockers(conn, delete_blockers, table,
                             f"the newest delete in {table}", calls, pause)


WAIT_CALLS = 600
WAIT_PAUSE = 0.1


def wait_older_xacts(conn, xid=None, calls=WAIT_CALLS, pause=WAIT_PAUSE):
    """Wait, at most 60 s, until no other session of this cluster runs a transaction
    whose xid is older than `xid` (#2291). With no `xid`, the marker is the next xid
    this call can see, so the wait covers every transaction that had an xid before
    it. `conn` is a connection, a cursor, or a DSN string. -> the number of older
    transactions still running when it returned, 0 unless it timed out; on a timeout
    it prints what holds them.

    For a check that a plan scans a projection. The planner uses a projection only
    when the transaction that wrote it precedes the planning transaction's
    TransactionXmin, which is the oldest xid still running, in any database, when
    the planning transaction takes its first snapshot. So a transaction with an
    older xid (an autoanalyze writing pg_statistic, another test's session) makes a
    plan taken just after add_projection, rebuild_projections or a rewrite scan the
    base. After the wait no xid older than the marker is left.

    backend_xid only, not backend_xmin: a new snapshot's xmin comes from the xids
    still running, never from another session's snapshot. Every database, for the
    same reason.
    """
    import psycopg

    def run(c):
        def one(sql):
            return c.execute(sql).fetchone()[0]
        x = xid if xid is not None else one(
            "SELECT txid_snapshot_xmax(txid_current_snapshot()) % 4294967296")
        old = ("SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
               f"AND backend_xid IS NOT NULL AND age(backend_xid) > age('{x}'::xid)")
        n = None
        for _ in range(calls):
            n = one(old)
            if n == 0:
                return 0
            time.sleep(pause)
        print(f"-- wait_older_xacts: after {calls} calls {n} transaction(s) older than xid {x}"
              " are still running:")
        for line in (horizon_holders(c.connection if hasattr(c, "connection") else c)):
            print(f"--   {line}")
        return n

    if isinstance(conn, str):
        with psycopg.connect(conn, autocommit=True) as c:
            return run(c)
    return run(conn)


def settle_horizon(conn, calls=WAIT_CALLS, pause=WAIT_PAUSE):
    """Wait, at most 60 s, until no other session of this database holds a snapshot older
    than every row committed so far, and no session of any database runs a transaction
    that old (#2280, #2688). `conn` is an autocommit connection, a cursor of one, or a
    DSN string. -> the number of such
    sessions left, 0 unless it timed out; on a timeout it prints what holds the horizon.

    VACUUM sets a row group's blocks all-visible only when the group's catalog row
    precedes the database's oldest xmin. So a snapshot older than the load (an
    autoanalyze of another table, say) leaves the bits unset, and a check that reads
    them, or a plan that is priced with them, just after the VACUUM fails. A snapshot
    taken after the wait cannot hold the horizon below the load: its xmin is no older
    than the oldest running xid, in any database, and none older than the marker xid is
    left. Not for a VACUUM that runs while a writer or an old snapshot of the test itself
    is open.

    The marker comes from a snapshot, not from txid_current(). A transaction that only
    takes an xid commits without a flush, and for heap that also counts as unflushed the
    commits that share its group of 32 xids: a VACUUM just after it marks no page of a
    new heap table."""
    import psycopg

    if isinstance(conn, str):
        with psycopg.connect(conn, autocommit=True) as c:
            return settle_horizon(c, calls, pause)
    x = conn.execute("SELECT txid_snapshot_xmax(txid_current_snapshot()) % 4294967296").fetchone()[0]
    old = ("SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() "
           f"AND ((datname = current_database() AND age(backend_xmin) > age('{x}'::xid)) "
           f"OR age(backend_xid) > age('{x}'::xid))")
    n = None
    for _ in range(calls):
        n = conn.execute(old).fetchone()[0]
        if n == 0:
            return 0
        time.sleep(pause)
    print(f"-- settle_horizon: after {calls} calls {n} session(s) still hold a snapshot or a transaction older than xid {x}:")
    for line in horizon_holders(conn.connection if hasattr(conn, "connection") else conn):
        print(f"--   {line}")
    return n


def vacuum_settled(conn, table):
    """VACUUM `table` once no older snapshot can hold its bits back. `conn` is as for
    `settle_horizon`."""
    import psycopg

    if isinstance(conn, str):
        with psycopg.connect(conn, autocommit=True) as c:
            return vacuum_settled(c, table)
    settle_horizon(conn)
    conn.execute(f"VACUUM {table}")
