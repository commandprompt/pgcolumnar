"""A rewrite inside a REPEATABLE READ or SERIALIZABLE transaction must not change what
that transaction sees (#2167).

The verbs read the newest committed rows and write them into groups the calling
transaction owns, so before #2167 a REPEATABLE READ transaction that ran one saw rows
inserted after its snapshot and lost rows deleted after it. Heap's CLUSTER keeps each
row's xmin and xmax. Now, at those levels, the verb raises 40001 when its read and the
transaction's snapshot differ over the groups it rewrites, and runs when they agree.

The maintenance daemon forces READ COMMITTED, as core's autovacuum does, so a
default_transaction_isolation of repeatable read does not make it refuse on a busy table.

Independent of test/rewrite_snapshot.sh: same public seam, own fixtures. Check names
match the shell twin so the two compare by name. Every other arm is sequential: A takes its
snapshot, B commits, A runs the verb. Both sessions carry a statement_timeout and a
lock_timeout, so a hang fails the arm.
"""

import re
import time

import psycopg
import pytest

OPTS = "-c statement_timeout=60s -c lock_timeout=30s"


def _msg(tbl):
    return f'could not rewrite table "{tbl}": rows changed after this transaction\'s snapshot'


def _counts(conn, tbl):
    with conn.cursor() as cur:
        cur.execute(f"SELECT count(*) || '|' || coalesce(sum(id), 0) FROM {tbl}")
        return cur.fetchone()[0]


def _change(name, tbl):
    return {
        "none": ["SELECT 1"],
        "ins": [f"INSERT INTO {tbl} VALUES (70, 30)"],
        "del": [f"DELETE FROM {tbl} WHERE id = 3"],
        "both": [f"INSERT INTO {tbl} VALUES (70, 30)", f"DELETE FROM {tbl} WHERE id = 3"],
        "replace": [f"DELETE FROM {tbl} WHERE id BETWEEN 101 AND 105",
                    f"SELECT pgcolumnar.compact_rewrite('{tbl}', 0.0)"],
    }[name]


def _race(cluster, conn, tbl, am, iso, change, verbs, pre=(), second=False):
    """-> "ok|<A's count|sum after the verbs>|<count|sum after commit>", or
    "<SQLSTATE>|<message>|<count|sum after the rollback>".

    ids 1-50 in one group (51-60 deleted), plus 101-110 in a second when `second`.
    `pre` runs in A's transaction after its snapshot, before the verbs.
    """
    schema = conn.execute("SELECT current_schema()").fetchone()[0]
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {tbl}")
        cur.execute(f"CREATE TABLE {tbl} (id int PRIMARY KEY, v int) USING {am}")
        cur.execute(f"CREATE INDEX {tbl}_v ON {tbl} (v)")
        cur.execute(f"INSERT INTO {tbl} SELECT g, 100 - g FROM generate_series(1, 60) g")
        cur.execute(f"DELETE FROM {tbl} WHERE id > 50")
        if second:
            cur.execute(f"INSERT INTO {tbl} SELECT g, g FROM generate_series(101, 110) g")
    a = psycopg.connect(cluster.dsn(), autocommit=True, options=OPTS)
    try:
        a.execute(f'SET search_path TO "{schema}"')
        a.execute(f"BEGIN ISOLATION LEVEL {iso}")
        a.execute(f"SELECT count(*) FROM {tbl}")            # takes the snapshot
        with psycopg.connect(cluster.dsn(), autocommit=True, options=OPTS) as b:
            b.execute(f'SET search_path TO "{schema}"')
            for sql in _change(change, tbl):
                b.execute(sql)
        try:
            for sql in pre:
                a.execute(sql)
            for verb in verbs:
                a.execute(verb)
            after = _counts(a, tbl)
            a.execute("COMMIT")
            got = f"ok|{after}"
        except psycopg.Error as e:
            got = f"{e.sqlstate}|{e.diag.message_primary}"
            a.execute("ROLLBACK")
    finally:
        a.close()
    return f"{got}|{_counts(conn, tbl)}"


def _own(tbl):
    return [f"INSERT INTO {tbl} VALUES (80, 20)", f"DELETE FROM {tbl} WHERE id = 4"]


def test_heap_cluster_keeps_the_snapshot(pgc_cluster, pgc_conn, expect):
    """CLUSTER copies each row with its xmin and xmax: row 70, inserted after the
    snapshot, stays invisible, and row 3, deleted after it, stays visible."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_heap", "heap", "REPEATABLE READ", "both",
                      ["CLUSTER rs_heap USING rs_heap_v"]),
                "ok|50|1275|50|1342",
                "heap control: CLUSTER at REPEATABLE READ keeps a row inserted and a row deleted after the snapshot as the snapshot saw them")


def test_recluster_refuses_an_insert_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """Before #2167 A counted 51|1345: row 70 became visible."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_rc_ins", "pgcolumnar", "REPEATABLE READ", "ins",
                      ["SELECT pgcolumnar.recluster('rs_rc_ins', 'v')"]),
                f"40001|{_msg('rs_rc_ins')}|51|1345",
                "recluster at REPEATABLE READ raises 40001 when a row was inserted after the snapshot")


def test_recluster_refuses_a_delete_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """Before #2167 A counted 49|1272: row 3 vanished."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_rc_del", "pgcolumnar", "REPEATABLE READ", "del",
                      ["SELECT pgcolumnar.recluster('rs_rc_del', 'v')"]),
                f"40001|{_msg('rs_rc_del')}|49|1272",
                "recluster at REPEATABLE READ raises 40001 when a row was deleted after the snapshot")


def test_recluster_refuses_at_serializable(pgc_cluster, pgc_conn, expect):
    """SERIALIZABLE keeps its first snapshot too."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_rc_ser", "pgcolumnar", "SERIALIZABLE", "ins",
                      ["SELECT pgcolumnar.recluster('rs_rc_ser', 'v')"]),
                f"40001|{_msg('rs_rc_ser')}|51|1345",
                "recluster at SERIALIZABLE raises 40001 when a row was inserted after the snapshot")


def test_compact_rewrite_refuses_a_delete_in_its_group(pgc_cluster, pgc_conn, expect):
    """Before #2167 A counted 49|1272."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_cr_del", "pgcolumnar", "REPEATABLE READ", "del",
                      ["SELECT pgcolumnar.compact_rewrite('rs_cr_del', 0.0)"]),
                f"40001|{_msg('rs_cr_del')}|49|1272",
                "compact_rewrite at REPEATABLE READ raises 40001 when a row in a group it rewrites was deleted after the snapshot")


def test_cluster_refuses_an_insert_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """Before #2167 A counted 51|1345."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_cl_ins", "pgcolumnar", "REPEATABLE READ", "ins",
                      ["SELECT pgcolumnar.cluster('rs_cl_ins', 'v')"]),
                f"40001|{_msg('rs_cl_ins')}|51|1345",
                "cluster at REPEATABLE READ raises 40001 when a row was inserted after the snapshot")


def test_cluster_refuses_a_delete_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """Before #2167 A counted 49|1272."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_cl_del", "pgcolumnar", "REPEATABLE READ", "del",
                      ["SELECT pgcolumnar.cluster('rs_cl_del', 'v')"]),
                f"40001|{_msg('rs_cl_del')}|49|1272",
                "cluster at REPEATABLE READ raises 40001 when a row was deleted after the snapshot")


def test_cluster_refuses_groups_another_compact_rewrite_replaced(pgc_cluster, pgc_conn, expect):
    """B deletes five rows of the second group, then its compact_rewrite replaces both
    groups. The two snapshots list as many groups, with no deleted rows in the new ones;
    only the numbers differ. Before #2167 A counted 55 of the 60 rows it saw."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_cl_rep", "pgcolumnar", "REPEATABLE READ", "replace",
                      ["SELECT pgcolumnar.cluster('rs_cl_rep', 'v')"], second=True),
                f"40001|{_msg('rs_cl_rep')}|55|1815",
                "cluster at REPEATABLE READ raises 40001 when another session's compact_rewrite replaced its groups after the snapshot")


def test_recluster_hilbert_refuses_an_insert_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """The Hilbert verb reaches the online rewrite with another curve (#2249 review, B2).
    Before #2167 A counted 51|1345."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_rh_ins", "pgcolumnar", "REPEATABLE READ", "ins",
                      ["SELECT pgcolumnar.recluster_hilbert('rs_rh_ins', 'v')"]),
                f"40001|{_msg('rs_rh_ins')}|51|1345",
                "recluster_hilbert at REPEATABLE READ raises 40001 when a row was inserted after the snapshot")


def test_cluster_hilbert_refuses_an_insert_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """The Hilbert verb reaches the whole-table rewrite with another curve (#2249 review,
    B2). Before #2167 A counted 51|1345."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_ch_ins", "pgcolumnar", "REPEATABLE READ", "ins",
                      ["SELECT pgcolumnar.cluster_hilbert('rs_ch_ins', 'v')"]),
                f"40001|{_msg('rs_ch_ins')}|51|1345",
                "cluster_hilbert at REPEATABLE READ raises 40001 when a row was inserted after the snapshot")


def test_vacuum_refuses_a_change_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """Before #2167 A counted 50|1342."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_va", "pgcolumnar", "REPEATABLE READ", "both",
                      ["SELECT pgcolumnar.vacuum('rs_va')"]),
                f"40001|{_msg('rs_va')}|50|1342",
                "vacuum at REPEATABLE READ raises 40001 when rows were inserted and deleted after the snapshot")


def test_vacuum_sorted_refuses_a_change_after_the_snapshot(pgc_cluster, pgc_conn, expect):
    """Before #2167 A counted 50|1342."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_vs", "pgcolumnar", "REPEATABLE READ", "both",
                      ["SELECT pgcolumnar.vacuum_sorted('rs_vs', 'v')"]),
                f"40001|{_msg('rs_vs')}|50|1342",
                "vacuum_sorted at REPEATABLE READ raises 40001 when rows were inserted and deleted after the snapshot")


def test_every_verb_runs_with_nothing_changed(pgc_cluster, pgc_conn, expect):
    """Each verb in its own statement: two rewrites in one statement is another matter."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_none", "pgcolumnar", "REPEATABLE READ", "none",
                      ["SELECT pgcolumnar.compact_rewrite('rs_none', 0.0)",
                       "SELECT pgcolumnar.recluster('rs_none', 'v')",
                       "SELECT pgcolumnar.cluster('rs_none', 'v')",
                       "SELECT pgcolumnar.vacuum('rs_none')",
                       "SELECT pgcolumnar.vacuum_sorted('rs_none', 'v')"]),
                "ok|50|1275|50|1275",
                "at REPEATABLE READ, with nothing changed after the snapshot, all five verbs run and the transaction sees the rows it saw")


def test_compact_rewrite_runs_past_an_insert_elsewhere(pgc_cluster, pgc_conn, expect):
    """compact_rewrite compares only the groups it rewrites; A still does not see row 70."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_cr_ins", "pgcolumnar", "REPEATABLE READ", "ins",
                      ["SELECT pgcolumnar.compact_rewrite('rs_cr_ins', 0.0)"]),
                "ok|50|1275|51|1345",
                "at REPEATABLE READ, compact_rewrite runs when the only change after the snapshot is a row in a group it does not rewrite")


def test_recluster_runs_after_own_writes(pgc_cluster, pgc_conn, expect):
    """A's own insert and delete are seen by both snapshots alike."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_own_recluster", "pgcolumnar", "REPEATABLE READ", "none",
                      ["SELECT pgcolumnar.recluster('rs_own_recluster', 'v')"],
                      pre=_own("rs_own_recluster")),
                "ok|50|1351|50|1351",
                "at REPEATABLE READ, recluster runs after the transaction's own insert and delete, and it sees both")


def test_cluster_runs_after_own_writes(pgc_cluster, pgc_conn, expect):
    """A's own insert and delete are seen by both snapshots alike."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_own_cluster", "pgcolumnar", "REPEATABLE READ", "none",
                      ["SELECT pgcolumnar.cluster('rs_own_cluster', 'v')"],
                      pre=_own("rs_own_cluster")),
                "ok|50|1351|50|1351",
                "at REPEATABLE READ, cluster runs after the transaction's own insert and delete, and it sees both")


def test_read_committed_sees_what_its_statement_sees(pgc_cluster, pgc_conn, expect):
    """Each statement takes a new snapshot, so the verb's statement already sees the
    other session's commit."""
    expect.text(_race(pgc_cluster, pgc_conn, "rs_rcom", "pgcolumnar", "READ COMMITTED", "both",
                      ["SELECT pgcolumnar.recluster('rs_rcom', 'v')"]),
                "ok|50|1342|50|1342",
                "at READ COMMITTED, recluster in a transaction runs, and the transaction sees rows committed before it")


DAEMON = (("default_transaction_isolation", "'repeatable read'"), ("pgcolumnar.autovacuum_naptime", "1"),
          ("pgcolumnar.autovacuum_compact_threshold", "0.1"), ("pgcolumnar.maintenance_hold_ms", "3000"),
          ("pgcolumnar.autovacuum", "on"))


def test_the_daemon_runs_at_read_committed(pgc_cluster, pgc_conn, expect):
    """The daemon takes its snapshot before the verb's locks. At a default of REPEATABLE
    READ that snapshot would be the transaction's, and a delete committed while the verb
    waited would make it refuse. The daemon forces READ COMMITTED, as core's autovacuum
    does. Its compact_rewrite holds its lock for 3 s before it lists and locks its
    groups; the delete commits inside that hold. Settings by ALTER SYSTEM and a reload,
    reset at the end, since this corpus shares one cluster per worker."""
    schema = pgc_conn.execute("SELECT current_schema()").fetchone()[0]
    log = pgc_cluster.datadir / "server.log"
    start = len(log.read_text(errors="replace"))
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE rs_av (id int, v int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('rs_av', chunk_group_row_limit => 1000)")
        cur.execute("INSERT INTO rs_av SELECT g, g FROM generate_series(1, 2000) g")
        cur.execute("DELETE FROM rs_av WHERE id % 5 = 0 AND id <= 1000")
    admin = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    try:
        for k, v in DAEMON:
            admin.execute(f"ALTER SYSTEM SET {k} = {v}")
        admin.execute("SELECT pg_reload_conf()")
        time.sleep(1)
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as fresh:
            settings = fresh.execute("SELECT current_setting('default_transaction_isolation') || '/' || "
                                     "current_setting('pgcolumnar.autovacuum')").fetchone()[0]
        held = "no"
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            n = pgc_conn.execute(
                "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE l.relation = 'rs_av'::regclass AND l.mode = 'ShareUpdateExclusiveLock' "
                "AND l.granted AND a.backend_type = 'pgcolumnar autovacuum worker'").fetchone()[0]
            if n == 1:
                held = "yes"
                break
            time.sleep(0.5)
        pgc_conn.execute("DELETE FROM rs_av WHERE id = 3")
        outcome = "no log line for rs_av"
        mine = re.compile(rf"pgcolumnar autovacuum: (compact_rewrite|skipped) {re.escape(schema)}\.rs_av(: (.*))?$")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            hits = [m for m in map(mine.search, log.read_text(errors="replace")[start:].splitlines()) if m]
            if hits:
                outcome = "compact_rewrite" if hits[0].group(1) == "compact_rewrite" else f"skipped: {hits[0].group(3)}"
                break
            time.sleep(0.5)
        count = pgc_conn.execute("SELECT count(*) FROM rs_av").fetchone()[0]
    finally:
        for k, _ in DAEMON:
            admin.execute(f"ALTER SYSTEM RESET {k}")
        admin.execute("SELECT pg_reload_conf()")
        admin.close()
    expect.text(settings, "repeatable read/on",
                "premise: a new session's default_transaction_isolation is repeatable read, with the daemon on")
    expect.text(f"{held}|{outcome}|{count}", "yes|compact_rewrite|1799",
                "under default_transaction_isolation = repeatable read, the daemon's compact_rewrite rewrites a group a delete changed while it held its lock")


# ---- a snapshot older than a whole-table rewrite, in another session (#2298) -------
#
# vacuum, vacuum_sorted, cluster and cluster_hilbert copy the live rows into a new
# relfilenode, in row groups the rewriting transaction owns; the old storage goes at
# commit. A REPEATABLE READ snapshot taken before, on a table it had not touched,
# found the new relfilenode and none of its groups: 0 rows, no error. Heap's VACUUM
# FULL and CLUSTER keep each row's xmin and xmax. The rewrite now stamps its
# transaction into the new metapage, and a read whose snapshot cannot see that
# transaction raises 40001. Each table holds a = 1..3000 less every third row: 2000.

def _os_msg(tbl):
    return f'could not read table "{tbl}": it was rewritten after this transaction\'s snapshot'


def _os_rows(tbl):
    return (f"SELECT count(*) || '|' || coalesce(md5(string_agg(a || ':' || c, ',' ORDER BY a)), '-') "
            f"FROM {tbl}")


def _os_mk(conn, tbl, am, proj=False):
    with conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS rs_other (x int)")
        cur.execute(f"DROP TABLE IF EXISTS {tbl}")
        cur.execute(f"CREATE TABLE {tbl} (a int, c int) USING {am}")
        cur.execute(f"INSERT INTO {tbl} SELECT g, g % 100 FROM generate_series(1, 3000) g")
        cur.execute(f"CREATE INDEX {tbl}_a ON {tbl} (a)")
        cur.execute(f"DELETE FROM {tbl} WHERE a % 3 = 0")
        if proj:
            cur.execute(f"SELECT pgcolumnar.add_projection('{tbl}', 'p', ARRAY['a','c'], ARRAY['c'])")


def _one(conn, sql):
    return conn.execute(sql).fetchone()[0]


def _session(cluster, conn):
    s = psycopg.connect(cluster.dsn(), autocommit=True, options=OPTS)
    s.execute(f'SET search_path TO "{_one(conn, "SELECT current_schema()")}", public')
    return s


def _ask(s, sqls):
    """-> "ok|<the last statement's value>" or "<SQLSTATE>|<message>" of the first error."""
    try:
        val = None
        for sql in sqls:
            cur = s.execute(sql)
            if cur.description:
                val = cur.fetchone()[0]
        return f"ok|{val}"
    except psycopg.Error as e:
        return f"{e.sqlstate}|{e.diag.message_primary}"


def _try(cluster, conn, sql, opts=OPTS):
    with psycopg.connect(cluster.dsn(), autocommit=True, options=opts) as s:
        s.execute(f'SET search_path TO "{_one(conn, "SELECT current_schema()")}", public')
        try:
            s.execute(sql)
            return "ok"
        except psycopg.Error as e:
            return f"{e.sqlstate}|{e.diag.message_primary}"


def _snap(cluster, conn):
    """A REPEATABLE READ snapshot that touches only rs_other."""
    a = _session(cluster, conn)
    a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    a.execute("SELECT count(*) FROM rs_other")
    return a


def _os_arm(cluster, conn, tbl, verb, mid=None, read=None):
    """-> A's answer to `read` (default: the rows) after `verb`, run in another session
    after A's snapshot. `mid` runs in another session between the two."""
    a = _snap(cluster, conn)
    try:
        with _session(cluster, conn) as b:
            if mid:
                b.execute(mid)
            b.execute(verb)
        return _ask(a, read or [_os_rows(tbl)])
    finally:
        a.close()


def _sid(conn, tbl):
    return _one(conn, f"SELECT pgcolumnar.get_storage_id('{tbl}')")


def test_heap_vacuum_full_keeps_an_older_snapshot(pgc_cluster, pgc_conn, expect):
    """Heap copies each row's xmin and xmax, so the snapshot keeps its 2000 rows."""
    _os_mk(pgc_conn, "rs_os_hv", "heap")
    before = _one(pgc_conn, _os_rows("rs_os_hv"))
    expect.text(_os_arm(pgc_cluster, pgc_conn, "rs_os_hv", "VACUUM FULL rs_os_hv"), f"ok|{before}",
                "heap control: VACUUM FULL keeps the rows of a table a REPEATABLE READ snapshot taken before it had not touched (#2298)")


def test_heap_cluster_keeps_an_older_snapshot(pgc_cluster, pgc_conn, expect):
    _os_mk(pgc_conn, "rs_os_hc", "heap")
    before = _one(pgc_conn, _os_rows("rs_os_hc"))
    expect.text(_os_arm(pgc_cluster, pgc_conn, "rs_os_hc", "CLUSTER rs_os_hc USING rs_os_hc_a"), f"ok|{before}",
                "heap control: CLUSTER keeps the rows of a table a REPEATABLE READ snapshot taken before it had not touched (#2298)")


OS_VERBS = ["vacuum", "vacuum_sorted", "cluster", "cluster_hilbert"]


@pytest.mark.parametrize("verb", OS_VERBS)
def test_an_older_snapshot_is_refused_after_a_rewrite(pgc_cluster, pgc_conn, expect, verb):
    """Before #2298 A read ok|0|-. A new snapshot afterwards reads what the heap twin
    keeps, and the verb moved the table to a new storage id."""
    tbl = f"rs_os_{verb}"
    _os_mk(pgc_conn, "rs_os_twin", "heap")
    twin = _one(pgc_conn, _os_rows("rs_os_twin"))
    _os_mk(pgc_conn, tbl, "pgcolumnar")
    sid = _sid(pgc_conn, tbl)
    sql = f"SELECT pgcolumnar.vacuum('{tbl}')" if verb == "vacuum" else f"SELECT pgcolumnar.{verb}('{tbl}', 'a')"
    got = _os_arm(pgc_cluster, pgc_conn, tbl, sql)
    moved = "new" if _sid(pgc_conn, tbl) != sid else "same"
    expect.text(moved, "new", f"premise: pgcolumnar.{verb} moved its table to a new storage id (#2298)")
    expect.text(_one(pgc_conn, _os_rows(tbl)), twin,
                f"control: after pgcolumnar.{verb} a new snapshot reads the rows the heap twin keeps (#2298)")
    expect.text(got, f"40001|{_os_msg(tbl)}",
                f"a REPEATABLE READ snapshot older than pgcolumnar.{verb} raises 40001 instead of reading the rewritten table (#2298)")


def test_a_delete_after_the_snapshot_before_the_rewrite(pgc_cluster, pgc_conn, expect):
    """Heap keeps the deleted row for A (2000 rows). pgcolumnar copies only 1999, so A
    is refused rather than read anything."""
    _os_mk(pgc_conn, "rs_os_hdel", "heap")
    before = _one(pgc_conn, _os_rows("rs_os_hdel"))
    heap = _os_arm(pgc_cluster, pgc_conn, "rs_os_hdel", "VACUUM FULL rs_os_hdel",
                   mid="DELETE FROM rs_os_hdel WHERE a = 1")
    _os_mk(pgc_conn, "rs_os_del", "pgcolumnar")
    col = _os_arm(pgc_cluster, pgc_conn, "rs_os_del", "SELECT pgcolumnar.vacuum('rs_os_del')",
                  mid="DELETE FROM rs_os_del WHERE a = 1")
    expect.text(heap, f"ok|{before}",
                "heap control: a row deleted after the snapshot and before VACUUM FULL stays visible to the snapshot (#2298)")
    expect.text(_one(pgc_conn, _os_rows("rs_os_del")), _one(pgc_conn, _os_rows("rs_os_hdel")),
                "control: after that delete and pgcolumnar.vacuum a new snapshot reads the 1999 rows the heap twin keeps (#2298)")
    expect.text(col, f"40001|{_os_msg('rs_os_del')}",
                "a snapshot older than a delete that committed before pgcolumnar.vacuum raises 40001 rather than miss the deleted row (#2298)")


def test_a_delete_in_progress_during_the_rewrite(pgc_cluster, pgc_conn, expect):
    """The rewrite's ACCESS EXCLUSIVE lock waits for the deleter: with lock_timeout 1 s
    it gives up and the table keeps its storage. Once the deleter commits it runs, and
    A, older than both, is refused."""
    _os_mk(pgc_conn, "rs_os_twin", "heap")
    pgc_conn.execute("DELETE FROM rs_os_twin WHERE a = 1")
    _os_mk(pgc_conn, "rs_os_prog", "pgcolumnar")
    sid = _sid(pgc_conn, "rs_os_prog")
    a = _snap(pgc_cluster, pgc_conn)
    try:
        with _session(pgc_cluster, pgc_conn) as d:
            d.execute("BEGIN")
            d.execute("DELETE FROM rs_os_prog WHERE a = 1")
            wait = _try(pgc_cluster, pgc_conn, "SELECT pgcolumnar.vacuum('rs_os_prog')",
                        "-c lock_timeout=1s -c statement_timeout=20s")
            wait += "|same" if _sid(pgc_conn, "rs_os_prog") == sid else "|new"
            d.execute("COMMIT")
        ran = _try(pgc_cluster, pgc_conn, "SELECT pgcolumnar.vacuum('rs_os_prog')")
        got = _ask(a, [_os_rows("rs_os_prog")])
    finally:
        a.close()
    expect.text(wait, "55P03|canceling statement due to lock timeout|same",
                "premise: pgcolumnar.vacuum waits for a delete still in progress: lock_timeout 1 s raises 55P03 and the table keeps its storage (#2298)")
    expect.text(_one(pgc_conn, _os_rows("rs_os_prog")), _one(pgc_conn, _os_rows("rs_os_twin")),
                "control: after the delete committed and pgcolumnar.vacuum ran, a new snapshot reads the 1999 rows the heap twin keeps (#2298)")
    expect.text(f"{ran}|{got}", f"ok|40001|{_os_msg('rs_os_prog')}",
                "a snapshot older than an in-progress delete and the pgcolumnar.vacuum that ran once it committed raises 40001 (#2298)")


def test_a_snapshot_whose_xmin_is_the_rewriter(pgc_cluster, pgc_conn, expect):
    """The rewriting transaction was already running at A's snapshot, so A's xmin is
    its xid: A saw it running and must be refused."""
    _os_mk(pgc_conn, "rs_os_run", "pgcolumnar")
    v = _session(pgc_cluster, pgc_conn)
    try:
        v.execute("BEGIN")
        vxid = str(_one(v, "SELECT txid_current()"))
        a = _snap(pgc_cluster, pgc_conn)
        try:
            xmin = str(_one(a, "SELECT txid_snapshot_xmin(txid_current_snapshot())"))
            v.execute("SELECT pgcolumnar.vacuum('rs_os_run')")
            v.execute("COMMIT")
            got = _ask(a, [_os_rows("rs_os_run")])
        finally:
            a.close()
    finally:
        v.close()
    expect.text(xmin, vxid,
                "premise: the snapshot's xmin is the xid of the transaction that then ran pgcolumnar.vacuum (#2298)")
    expect.text(got, f"40001|{_os_msg('rs_os_run')}",
                "a snapshot whose xmin is the rewriting transaction's xid raises 40001 (#2298)")


def test_a_newer_snapshot_with_an_older_transaction_open(pgc_cluster, pgc_conn, expect):
    """A snapshot taken after the rewrite committed sees it, even while an older
    transaction is open: its xmin is below the rewrite's xid, and only its list of
    running transactions says the rewrite is done."""
    _os_mk(pgc_conn, "rs_os_old", "pgcolumnar")
    before = _one(pgc_conn, _os_rows("rs_os_old"))
    h = _session(pgc_cluster, pgc_conn)
    try:
        h.execute("BEGIN")
        hxid = str(_one(h, "SELECT txid_current()"))
        with _session(pgc_cluster, pgc_conn) as b:
            b.execute("SELECT pgcolumnar.vacuum('rs_os_old')")
        a = _snap(pgc_cluster, pgc_conn)
        try:
            xmin = str(_one(a, "SELECT txid_snapshot_xmin(txid_current_snapshot())"))
            got = _ask(a, [_os_rows("rs_os_old")])
        finally:
            a.close()
        h.execute("ROLLBACK")
    finally:
        h.close()
    expect.text(xmin, hxid,
                "premise: a snapshot taken after pgcolumnar.vacuum, with an older transaction open, has that transaction's xid as its xmin (#2298)")
    expect.text(got, f"ok|{before}",
                "a snapshot taken after pgcolumnar.vacuum committed reads the table while an older transaction is still open (#2298)")


OS_PATHS = (
    ("agg", "SELECT count(*) FROM {t}", "Columnar Vectorized Aggregates"),
    ("idx", "SELECT sum(a) FROM {t} WHERE a BETWEEN 10 AND 20", r"Index.* Scan using"),
    ("tid", "SELECT sum(a) FROM {t} WHERE ctid = '(0,1)'", "Tid Scan"),
    ("tidr", "SELECT count(*) FROM {t} WHERE ctid < '(1,1)'", "Tid Range Scan"),
    ("proj", "SELECT sum(a) FROM (SELECT a, c FROM {t} WHERE c BETWEEN 10 AND 20 OFFSET 0) s", "Columnar Projection: p"),
)
OS_PATH_NAMES = ["agg", "idx", "tid", "tidr", "proj"]
OS_NOCS = ["SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
           "SET LOCAL enable_bitmapscan = off"]


@pytest.mark.parametrize("path", OS_PATH_NAMES)
def test_every_read_path_refuses(pgc_cluster, pgc_conn, expect, path):
    """The vectorized aggregate, an index scan, a TID scan, a TID range scan and a
    projection scan each reach the storage another way. The older
    snapshot plans the query after the vacuum and sees an empty table, so the premise
    is its own EXPLAIN; the index and TID paths turn the custom scan off so the planner
    cannot pick it instead."""
    sql, node = {p: (q, n) for p, q, n in OS_PATHS}[path]
    t = f"rs_os_p_{path}"
    _os_mk(pgc_conn, t, "pgcolumnar", proj=True)
    query = sql.format(t=t)
    a = _snap(pgc_cluster, pgc_conn)
    try:
        with _session(pgc_cluster, pgc_conn) as b:
            b.execute(f"SELECT pgcolumnar.vacuum('{t}')")
        for s in (OS_NOCS if path in ("idx", "tid", "tidr") else []):
            a.execute(s)
        plan = "\n".join(r[0] for r in a.execute(f"EXPLAIN (COSTS OFF) {query}").fetchall())
        got = _ask(a, [query])
    finally:
        a.close()
    expect.text(f"ok|{len(re.findall(node, plan))}", "ok|1",
                f"premise: the older snapshot plans the {path} path query on the node it is meant to reach (#2298)")
    expect.text(got, f"40001|{_os_msg(t)}",
                f"a snapshot older than pgcolumnar.vacuum is refused on the {path} path (#2298)")


def test_an_older_snapshot_can_still_insert(pgc_cluster, pgc_conn, expect):
    """An INSERT reads nothing, so it is not refused."""
    _os_mk(pgc_conn, "rs_os_ins", "pgcolumnar")
    expect.text(_os_arm(pgc_cluster, pgc_conn, "rs_os_ins", "SELECT pgcolumnar.vacuum('rs_os_ins')",
                        read=["INSERT INTO rs_os_ins VALUES (9999, 1) RETURNING a"]),
                "ok|9999",
                "control: a snapshot older than pgcolumnar.vacuum can still INSERT into the table (#2298)")


OS_DAEMON = (("pgcolumnar.autovacuum_naptime", "1"), ("pgcolumnar.autovacuum_compact_threshold", "0.1"),
             ("pgcolumnar.autovacuum", "on"))


def test_the_daemon_keeps_an_older_snapshot(pgc_cluster, pgc_conn, expect):
    """The daemon runs only compact_rewrite, recluster and expire, never the four
    whole-table rewrites (columnar_autovacuum.c). compact_rewrite rewrites groups
    inside the same storage, so a snapshot older than its pass reads the rows it saw.
    Settings by ALTER SYSTEM and a reload, reset at the end."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    log = pgc_cluster.datadir / "server.log"
    start = len(log.read_text(errors="replace"))
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE IF NOT EXISTS rs_other (x int)")
        cur.execute("CREATE TABLE rs_os_av (a int, c int) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('rs_os_av', chunk_group_row_limit => 1000)")
        cur.execute("INSERT INTO rs_os_av SELECT g, g % 100 FROM generate_series(1, 3000) g")
        cur.execute("DELETE FROM rs_os_av WHERE a % 3 = 0")
    before = _one(pgc_conn, _os_rows("rs_os_av"))
    sid = _sid(pgc_conn, "rs_os_av")
    a = _snap(pgc_cluster, pgc_conn)
    admin = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    try:
        for k, v in OS_DAEMON:
            admin.execute(f"ALTER SYSTEM SET {k} = {v}")
        admin.execute("SELECT pg_reload_conf()")
        mine = f"pgcolumnar autovacuum: compact_rewrite {schema}.rs_os_av"
        line = "no"
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if mine in log.read_text(errors="replace")[start:]:
                line = "yes"
                break
            time.sleep(0.5)
        got = _ask(a, [_os_rows("rs_os_av")])
    finally:
        a.close()
        for k, _ in OS_DAEMON:
            admin.execute(f"ALTER SYSTEM RESET {k}")
        admin.execute("SELECT pg_reload_conf()")
        admin.close()
    moved = "same" if _sid(pgc_conn, "rs_os_av") == sid else "new"
    expect.text(f"{line}|{moved}|{got}", f"yes|same|ok|{before}",
                "a snapshot older than the maintenance daemon's compact_rewrite reads the rows it saw: the daemon keeps the storage (#2298)")
