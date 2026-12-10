"""A maintenance verb runs the table's own code as the table's owner (#2053).

An online rewrite moves live rows into fresh groups and puts each one back into
every index itself (`src/columnar_index.c`, the rewrite route). That evaluates
each index expression and each partial-index predicate, which are functions the
TABLE OWNER chose. They ran as whoever called the verb. The maintenance daemon
calls `compact_rewrite`, `recluster` and `expire` as the bootstrap superuser, and
a superuser may call any verb on any table, so an unprivileged owner's function
ran with superuser rights. That is the hole core closed for VACUUM, CLUSTER,
REINDEX and CREATE INDEX (CVE-2022-1552): `index_build` and `cluster_rel` switch
to the owner with SECURITY_RESTRICTED_OPERATION, on every supported major.
`merge_small_groups` (#2254) re-inserts the rows of the runs it merges by the
same route, so it had the same hole.

The property is measured, not inferred. `mallory` owns the table and is nothing
else. Her function is the expression of one index and the predicate of another,
and it raises a NOTICE naming `current_user`, whether the operation is
security-restricted, and its `search_path`. A superuser runs each verb, and every
notice the verb raises must name mallory, restricted, under `pg_catalog, pg_temp`
from PostgreSQL 17 (RestrictSearchPath) and the caller's path on 15 and 16. A premise per verb: her function ran at least once,
so an empty set of users cannot pass.

merge_small_groups has a fixture of its own: it merges only runs of small,
all-visible groups, so the table is 600 separately committed single-row INSERTs,
settled and vacuumed (as test_row_group_merge.py builds them). A second premise
holds that it retired at least one group, so a merge that did nothing cannot pass.

The verbs held here: compact_rewrite, recluster, recluster_hilbert and
merge_small_groups re-insert rows themselves and switch to the owner; vacuum,
vacuum_sorted, cluster and cluster_hilbert rebuild through core's index_build,
which already switched. They are here so that every row-rewriting verb is held
to the same answer, whichever route it takes. compact and expire are not: they
retire whole groups and evaluate no index code (measured: zero notices).
"""

import threading
import time

import psycopg
import pytest

ROLE = "pgc_mallory"
TAG = "pgc2053"

# Each verb, with arguments valid for the owner, in an order the fixture survives.
VERBS = [
    "compact_rewrite('m', 0.0)",
    "recluster('m', 'id')",
    "recluster_hilbert('m', 'id', 'v')",
    "vacuum('m')",
    "vacuum_sorted('m', 'id')",
    "cluster('m', 'id')",
    "cluster_hilbert('m', 'id', 'v')",
    "merge_small_groups('m')",
]

# The four online row-rewriting verbs that switch_to_owner / restore_caller wrap.
REWRITE_VERBS = [
    "compact_rewrite('m', 0.0)",
    "recluster('m', 'id')",
    "recluster_hilbert('m', 'id', 'v')",
    "merge_small_groups('m')",
]

# The verbs whose fixture is many small settled groups rather than three big ones.
SMALL_GROUP_VERBS = {"merge_small_groups"}
SMALL_GROUPS = 600


def _fixture(cur):
    """mallory's table, with her function in an index expression and a predicate.

    Rows land in three groups and a third of each group is deleted, so every
    rewrite verb has a partial group to move and recluster has groups to merge.
    """
    _common(cur)
    cur.execute("CREATE TABLE m (id int, v int) USING pgcolumnar")
    cur.execute(
        "SELECT pgcolumnar.set_options('m', stripe_row_limit => 1000,"
        " chunk_group_row_limit => 1000)")
    cur.execute(
        "INSERT INTO m SELECT g, (g * 7919) % 3000 FROM generate_series(1, 3000) g")
    cur.execute("CREATE INDEX m_expr ON m ((seen(v)))")
    cur.execute("CREATE INDEX m_part ON m (id) WHERE seen(id) > 0")
    cur.execute("DELETE FROM m WHERE id % 3 = 0")
    cur.execute(f"ALTER TABLE m OWNER TO {ROLE}")


def _common(cur):
    """The role, its grants and her function seen(); the table is dropped.

    The role is cluster-global and the tests run in parallel, so it is created
    idempotently and never dropped.
    """
    cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (ROLE,))
    if cur.fetchone() is None:
        cur.execute(f"CREATE ROLE {ROLE} NOSUPERUSER")
    cur.execute("SELECT current_schema()")
    schema = cur.fetchone()[0]
    # Grant only the test schema, NOT schema pgcolumnar: a maintenance daemon or
    # superuser calling a verb on mallory's table must work even when the owner
    # has no USAGE on pgcolumnar (#2053 review).
    cur.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO {ROLE}')
    cur.execute(f"REVOKE USAGE ON SCHEMA pgcolumnar FROM {ROLE}")
    cur.execute("DROP TABLE IF EXISTS m")
    # The probe for a security-restricted operation: setting `role` is refused
    # inside one. The block always ends in an exception, so the setting is rolled
    # back whichever way it went.
    cur.execute(
        "CREATE OR REPLACE FUNCTION seen(x int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS $$"
        " DECLARE why text; BEGIN"
        "  BEGIN PERFORM pg_catalog.set_config('role', current_user, true);"
        "   RAISE EXCEPTION 'unrestricted';"
        "  EXCEPTION WHEN OTHERS THEN why := SQLERRM; END;"
        f" RAISE NOTICE '{TAG} user=% restricted=% path=%', current_user,"
        "   CASE WHEN why LIKE '%security-restricted%' THEN 'yes' ELSE 'no' END,"
        "   current_setting('search_path');"
        " RETURN x; END $$")
    cur.execute(f"ALTER FUNCTION seen(int) OWNER TO {ROLE}")


def _settle(cur):
    """Wait until no other session of this database holds a snapshot older than now.

    merge_small_groups merges only all-visible groups, so a snapshot older than the
    inserts would leave nothing to merge (as test_row_group_merge.py's _settle).
    """
    cur.execute("SELECT txid_current() % 4294967296")
    x = cur.fetchone()[0]
    for _ in range(600):
        cur.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
            " AND pid <> pg_backend_pid() AND (age(backend_xmin) > age(%s::text::xid)"
            " OR age(backend_xid) > age(%s::text::xid))", (str(x), str(x)))
        if cur.fetchone()[0] == 0:
            return
        time.sleep(0.1)


def _small_group_fixture(cur):
    """mallory's table as many small, committed, all-visible row groups.

    Each single-row INSERT commits on its own, so each ends its own row group, and
    600 of them at stripe_row_limit 1000 reach merge_small_groups' minimum run
    (min_fill of stripe_row_limit). Her function is again one index's expression
    and another's predicate. The connection is in autocommit, so the DO block may
    COMMIT.
    """
    _common(cur)
    cur.execute("CREATE TABLE m (id int, v int) USING pgcolumnar")
    cur.execute("SELECT pgcolumnar.set_options('m', stripe_row_limit => 1000)")
    cur.execute(
        "DO $$ BEGIN FOR i IN 1..%s LOOP INSERT INTO m VALUES (i, (i * 7919) %% 3000);"
        " COMMIT; END LOOP; END $$" % SMALL_GROUPS)
    cur.execute("CREATE INDEX m_expr ON m ((seen(v)))")
    cur.execute("CREATE INDEX m_part ON m (id) WHERE seen(id) > 0")
    cur.execute(f"ALTER TABLE m OWNER TO {ROLE}")
    _settle(cur)
    cur.execute("VACUUM m")


def _run_as_superuser(conn, call):
    """The users and restriction states the verb's evaluations of seen() reported."""
    notices = []
    conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
    # One transaction, so the identity read after the verb is the one the verb
    # left behind: a commit does not reset it, only an abort does.
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SELECT current_setting('server_version_num')::int / 10000")
        major = cur.fetchone()[0]
        cur.execute("SELECT current_user, rolsuper FROM pg_roles WHERE rolname = current_user")
        caller, caller_is_super = cur.fetchone()
        cur.execute("SELECT current_setting('search_path')")
        path = cur.fetchone()[0]
        cur.execute(f"SELECT pgcolumnar.{call}")
        returned = cur.fetchone()[0]
        cur.execute("SELECT current_user, current_setting('search_path')")
        after, path_after = cur.fetchone()
    # "user=... restricted=... path=<search_path>": the path may hold spaces and
    # commas, so it is split off at its tag, not on whitespace.
    seen = [n.split(" ", 1)[1].split(" path=", 1) for n in notices if n.startswith(TAG + " ")]
    return caller, caller_is_super, (after, path_after), seen, path, major, returned


def _expected_index_path(major, caller_path):
    """The search_path the owner's index code runs under.

    From PostgreSQL 17 the switch calls RestrictSearchPath(), as core's index_build
    and cluster_rel do (src/columnar_vacuum.c, `#if PG_VERSION_NUM >= 170000`);
    15 and 16 have no such call, so the code sees the caller's path.
    """
    return "pg_catalog, pg_temp" if major >= 17 else caller_path


def _check_caller_unrestricted(cur, expect, caller, fn, where):
    """Verify SECURITY_RESTRICTED_OPERATION is clear in the caller's session."""
    cur.execute(f"SET LOCAL role TO {ROLE}")
    switched = cur.execute("SELECT current_user").fetchone()[0]
    cur.execute("RESET role")
    restored = cur.execute("SELECT current_user").fetchone()[0]
    expect.text(switched, ROLE, f"{fn}: SET ROLE succeeds unrestricted {where}")
    expect.text(restored, caller, f"{fn}: RESET role restores the caller {where}")


@pytest.mark.parametrize("call", VERBS, ids=lambda c: c.split("(")[0])
def test_a_superuser_runs_the_owners_index_code_as_the_owner(pgc_conn, expect, call):
    fn = call.split("(")[0]
    with pgc_conn.cursor() as cur:
        (_small_group_fixture if fn in SMALL_GROUP_VERBS else _fixture)(cur)
    has_pgc_usage = pgc_conn.execute(
        "SELECT has_schema_privilege(%s, 'pgcolumnar', 'USAGE')", (ROLE,)
    ).fetchone()[0]
    expect.text(repr(has_pgc_usage), "False",
                f"premise: {ROLE} lacks USAGE on schema pgcolumnar before {fn}")
    caller, caller_is_super, (after, path_after), seen, path, major, returned = \
        _run_as_superuser(pgc_conn, call)
    expect.text(repr(caller_is_super), "True", f"premise: the caller of {fn} is a superuser")
    if fn in SMALL_GROUP_VERBS:
        expect.at_least(returned, 1, f"premise: {fn} retired at least one group")
    expect.text(after, caller, f"{fn}: the caller is the current user again once it returns")
    expect.text(path_after, path, f"{fn}: the caller's search_path is back once it returns")
    expect.at_least(len(seen), 1, f"premise: {fn} evaluated mallory's index code")
    expect.text(" ".join(sorted({who for who, _ in seen})), f"user={ROLE} restricted=yes",
                f"{fn}: every evaluation ran as the owner, security-restricted")
    expect.text(" | ".join(sorted({p for _, p in seen})), _expected_index_path(major, path),
                f"{fn}: every evaluation ran under the restricted search_path from 17 (the caller's before)")


@pytest.mark.parametrize("call", VERBS, ids=lambda c: c.split("(")[0])
def test_ownership_change_while_waiting_for_lock_is_refused(
    pgc_cluster, pgc_conn, expect, call
):
    """A former owner who loses ownership while blocked in table_open is refused (#2053 review).

    mallory passes PgColumnarRequireTableOwnerByOid and queues on m's relation
    lock behind a superuser transaction running ALTER TABLE m OWNER TO <caller>.
    Once the ALTER commits, table_open wakes up with rel->rd_rel->relowner set
    to the new owner; the post-lock ownership check must close rel and refuse
    with 42501 before switch_to_owner (or reindex_relation) runs seen() as the
    new owner.
    """
    fn = call.split("(")[0]
    with pgc_conn.cursor() as cur:
        (_small_group_fixture if fn in SMALL_GROUP_VERBS else _fixture)(cur)
    schema = pgc_conn.execute("SELECT current_schema()").fetchone()[0]
    caller = pgc_conn.execute("SELECT current_user").fetchone()[0]
    relid = pgc_conn.execute("SELECT 'm'::regclass::oid").fetchone()[0]
    pgc_conn.execute(f"GRANT USAGE ON SCHEMA pgcolumnar TO {ROLE}")
    holder = None
    mallory = None
    notices = []
    caught = []
    try:
        holder = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        holder.execute(f'SET search_path TO "{schema}", public')
        holder.execute("BEGIN")
        holder.execute(f'ALTER TABLE m OWNER TO "{caller}"')

        mallory = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        mallory.execute(f'SET search_path TO "{schema}", public')
        mallory.execute(f"SET ROLE {ROLE}")
        mallory_pid = mallory.execute("SELECT pg_backend_pid()").fetchone()[0]
        mallory.add_notice_handler(lambda d: notices.append(d.message_primary or ""))

        def run_verb():
            try:
                mallory.execute(f"SELECT pgcolumnar.{call}")
            except psycopg.Error as exc:
                caught.append(exc)

        worker = threading.Thread(target=run_verb)
        worker.start()

        queued = False
        for _ in range(200):
            row = pgc_conn.execute(
                "SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
                "WHERE l.pid = %s AND l.locktype = 'relation' AND l.relation = %s "
                "AND NOT l.granted AND a.wait_event_type = 'Lock'",
                (mallory_pid, relid),
            ).fetchone()
            if row is not None:
                queued = True
                break
            if not worker.is_alive():
                break
            time.sleep(0.05)

        holder.execute("COMMIT")
        worker.join(timeout=15)

        expect.text(repr(queued), "True",
                    f"premise: {fn} passed the pre-lock check and queued on m's lock")
        expect.text(repr(not worker.is_alive()), "True",
                    f"premise: {fn} finished after the ownership change committed")
        if not caught:
            raise AssertionError(
                f"{fn}: succeeded after ownership changed during lock wait "
                f"(notices={notices!r})"
            )
        expect.sqlstate(
            caught[0], "42501",
            f"{fn}: refused with 42501 after ownership changed during lock wait",
        )
        seen_notices = [n for n in notices if n.startswith(TAG + " ")]
        expect.num(len(seen_notices), 0,
                   f"{fn}: index code never ran after ownership changed")
        role_after = mallory.execute("SELECT current_user").fetchone()[0]
        expect.text(role_after, ROLE, f"{fn}: caller role unchanged after refusal")
    finally:
        if mallory is not None:
            mallory.close()
        if holder is not None:
            holder.close()
        pgc_conn.execute(f"REVOKE USAGE ON SCHEMA pgcolumnar FROM {ROLE}")


@pytest.mark.parametrize("call", REWRITE_VERBS, ids=lambda c: c.split("(")[0])
def test_error_inside_switched_rewrite_restores_caller_on_savepoint_rollback(
    pgc_conn, expect, call
):
    """Subtransaction abort restores current_user, search_path and restriction (#2053 review)."""
    fn = call.split("(")[0]
    with pgc_conn.cursor() as cur:
        (_small_group_fixture if fn in SMALL_GROUP_VERBS else _fixture)(cur)
        cur.execute(
            "CREATE OR REPLACE FUNCTION seen(x int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS $$"
            " BEGIN RAISE EXCEPTION 'pgc2053 abort' USING ERRCODE = 'P0001'; END $$"
        )
        cur.execute(f"ALTER FUNCTION seen(int) OWNER TO {ROLE}")

    with pgc_conn.transaction(), pgc_conn.cursor() as cur:
        cur.execute("SELECT current_user, rolsuper FROM pg_roles WHERE rolname = current_user")
        caller, caller_is_super = cur.fetchone()
        path = cur.execute("SELECT current_setting('search_path')").fetchone()[0]
        cur.execute("SAVEPOINT sp")
        with pytest.raises(psycopg.Error) as exc:
            cur.execute(f"SELECT pgcolumnar.{call}")
        cur.execute("ROLLBACK TO SAVEPOINT sp")
        after, path_after = cur.execute(
            "SELECT current_user, current_setting('search_path')"
        ).fetchone()
        expect.text(repr(caller_is_super), "True",
                    f"premise: the caller of {fn} is a superuser before the savepoint rollback")
        expect.sqlstate(exc.value, "P0001",
                        f"premise: {fn} evaluated seen() and hit the planted error")
        expect.text(after, caller,
                    f"{fn}: current_user is the caller again after savepoint rollback")
        expect.text(path_after, path,
                    f"{fn}: search_path is back after savepoint rollback")
        _check_caller_unrestricted(cur, expect, caller, fn, "after savepoint rollback")


@pytest.mark.parametrize("call", REWRITE_VERBS, ids=lambda c: c.split("(")[0])
def test_noop_rewrite_restores_caller(pgc_conn, expect, call):
    """An early return inside the switched region restores identity, path and restriction (#2053 review)."""
    fn = call.split("(")[0]
    with pgc_conn.cursor() as cur:
        (_small_group_fixture if fn in SMALL_GROUP_VERBS else _fixture)(cur)
    first_ret = pgc_conn.execute(f"SELECT pgcolumnar.{call}").fetchone()[0]

    notices = []
    pgc_conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
    with pgc_conn.transaction(), pgc_conn.cursor() as cur:
        cur.execute("SELECT current_user, rolsuper FROM pg_roles WHERE rolname = current_user")
        caller, caller_is_super = cur.fetchone()
        path = cur.execute("SELECT current_setting('search_path')").fetchone()[0]
        returned = cur.execute(f"SELECT pgcolumnar.{call}").fetchone()[0]
        after, path_after = cur.execute(
            "SELECT current_user, current_setting('search_path')"
        ).fetchone()
        expect.text(repr(caller_is_super), "True",
                    f"premise: the caller of {fn} is a superuser before the no-op pass")
        expect.at_least(first_ret, 1,
                        f"premise: {fn} rewrote at least one group before the no-op pass")
        expect.num(returned, 0, f"premise: {fn} was a no-op on the second pass")
        seen = [n for n in notices if n.startswith(TAG + " ")]
        expect.num(len(seen), 0, f"premise: {fn} no-op evaluated no index code")
        expect.text(after, caller, f"{fn}: current_user is the caller again after no-op")
        expect.text(path_after, path, f"{fn}: search_path is back after no-op")
        _check_caller_unrestricted(cur, expect, caller, fn, "after no-op")
