"""`pgcolumnar.expire` drops fully expired row groups and keeps every other row.

This is the suite for the one function in the tree that DELETES ROWS, so a wrong
answer here destroys data rather than reporting a wrong number. That is why it is
written twice (#1188).

THE ARM THAT MATTERS IS THE STRADDLING GROUP. Retiring a group whose rows are all
past the retention is the feature; retiring one that still holds live rows is data
loss. Every fixture below that can straddle is built to straddle, and the survivors
are counted. A suite that only proved expired data disappears would pass on an
implementation that dropped everything.

Two more ways "the maximum is expired" is not "every row is expired", and both have
their own section: a NULL in the retention column, which the zone map's maximum does
not cover, and an index-only scan after VACUUM, where the visibility-map bits stay
set over a group `expire` removed without going through the delete vector.

Independent of `test/ttl_expire.sh`. Same public seam -- `pgcolumnar.expire`, the
options catalog and the row-group catalog -- with its own tables, its own row
counts, its own retention windows and its own SQL. Neither file is read by the
other. Check names match so the pair can be graded by name.

THE GEOMETRY IS DECLARED PER TABLE, NOT PER CLUSTER, AND THEN ASSERTED. The shell
suite bakes `pgcolumnar.stripe_row_limit=1000` into the cluster config before the
postmaster starts, so its writing session cannot disagree with a later one (#806).
This corpus has one connection and no per-test cluster config, so it uses
`pgcolumnar.set_options(..., stripe_row_limit => 1000)`, which is catalog state
rather than a session setting and therefore travels with the table.

**A procedural substitute for a structural guarantee has to be asserted**, because
it can fail silently where the original cannot: `set_options` REFUSES a
`stripe_row_limit` below 1000 by raising, and 1000 is exactly its floor, so a future
change to that floor turns this fixture into one large row group where nothing
straddles and several arms below stop asserting anything. Every fixture therefore
pins its resulting group count.

AND THE TWO MECHANISMS WERE COMPARED RATHER THAN ASSUMED EQUIVALENT. Asked by
@OffgridwithJD: if the straddle premise holds under one and not the other, this file
is testing a different tree from the suite it is graded against. The same 5,000-row
fixture written both ways, read from the catalog:

    relname  | groups | min_rows | max_rows | first_row_numbers
    geo_guc  |      5 |     1000 |     1000 | 1,1001,2001,3001,4001   <- the GUC
    geo_opt  |      5 |     1000 |     1000 | 1,1001,2001,3001,4001   <- set_options

Identical boundaries, not merely an identical count, so the group a row lands in is
the same under both and the straddling group is the same group.
"""

import time

import psycopg

# 1,000 rows to a group, which is `set_options`' floor for `stripe_row_limit`.
GROUP = 1000


def _one(conn, sql, args=None):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        row = cur.fetchone()
    return row[0] if row else None


def _groups(conn, table):
    """-> how many row groups `table` has, from the catalog."""
    return _one(
        conn,
        "SELECT count(*) FROM pgcolumnar.storage s "
        "JOIN pgcolumnar.row_group rg USING (storage_id) "
        "WHERE s.relation_oid = %s::regclass",
        (table,),
    )


def _refusal(conn, sql):
    """-> "SQLSTATE message" of the error `sql` raises, or '' when it succeeds."""
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        return ""
    except psycopg.Error as exc:
        return f"{exc.sqlstate} {exc.diag.message_primary}"


def _decl(conn, table):
    """-> ttl_column|ttl_interval from the options catalog, NULL for NULL."""
    return _one(conn, "SELECT coalesce(ttl_column::text, 'NULL') || '|' || coalesce(ttl_interval::text, 'NULL')"
                      " FROM pgcolumnar.options WHERE regclass = %s::regclass", (table,))


def _sqlstate(conn, sql):
    """-> the SQLSTATE `sql` raises, or '' when it succeeds."""
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        return ""
    except psycopg.Error as exc:
        return exc.sqlstate or ""


def test_expire_retires_expired_groups_and_keeps_the_straddling_one(pgc_conn, expect):
    """The headline property, and the safety property that constrains it.

    5,000 rows three minutes apart span about ten days, so a four-day retention
    puts the cutoff INSIDE a group rather than between two. That is the whole
    point of the fixture: "drop every group holding an expired row" and "drop
    every group whose rows are all expired" give different answers on it.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_ts (id int, ts timestamptz, v text) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_ts', stripe_row_limit => {GROUP})")
        cur.execute(
            "INSERT INTO ttl_ts SELECT g, now() - interval '8 days' "
            "+ make_interval(mins => g * 3), 'v' || g FROM generate_series(1,5000) g"
        )
        cur.execute("ANALYZE ttl_ts")

    cutoff = "now() - interval '4 days'"
    groups_before = _groups(pgc_conn, "ttl_ts")
    rows_before = _one(pgc_conn, "SELECT count(*) FROM ttl_ts")
    expired = _one(pgc_conn, f"SELECT count(*) FROM ttl_ts WHERE ts < {cutoff}")
    live = _one(pgc_conn, f"SELECT count(*) FROM ttl_ts WHERE ts >= {cutoff}")

    expect.at_least(
        groups_before, 4,
        "premise: the fixture is laid out in several row groups")
    expect.text(
        "both" if expired > 0 and live > 0 else f"expired {expired}, live {live}",
        "both",
        "premise: some rows are past the retention and some are not")

    # A GROUP THAT SPANS THE CUTOFF EXISTS, which is what makes the safety arm
    # below able to fail. Counted within a day either side, because a day is
    # wider than the ~2.1 days a 1,000-row group covers here only in the sense
    # that matters: rows on both sides of the cutoff close to it.
    # Each side counted on its own (#1339): one count over the two-day window was
    # met by rows on one side alone.
    below, above = (_one(pgc_conn, f"SELECT count(*) FROM ttl_ts WHERE ts >= {cutoff} - interval '1 day'"
                                   f" AND ts < {cutoff}"),
                    _one(pgc_conn, f"SELECT count(*) FROM ttl_ts WHERE ts >= {cutoff}"
                                   f" AND ts < {cutoff} + interval '1 day'"))
    expect.text("straddled" if below > 0 and above > 0 else f"NO STRADDLE ({below}|{above})", "straddled",
                "premise: rows exist on both sides of the cutoff within one day of it")

    with pgc_conn.cursor() as cur:
        cur.execute(
            "SELECT pgcolumnar.set_options('ttl_ts', ttl_column => 'ts',"
            " ttl_interval => '4 days')")
    expect.text(
        _one(pgc_conn,
             "SELECT ttl_column || ' / ' || ttl_interval FROM pgcolumnar.options"
             " WHERE regclass = 'ttl_ts'::regclass"),
        "ts / 4 days",
        "the retention is recorded where the other options live")

    retired = _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ts')")
    rows_after = _one(pgc_conn, "SELECT count(*) FROM ttl_ts")
    groups_after = _groups(pgc_conn, "ttl_ts")
    live_after = _one(pgc_conn, f"SELECT count(*) FROM ttl_ts WHERE ts >= {cutoff}")
    print(f"-- before: {rows_before} rows in {groups_before} groups "
          f"({expired} past retention)")
    print(f"-- expire retired {retired} group(s): {rows_after} rows in {groups_after}")

    expect.at_least(
        retired, 1,
        "expire retires at least one group (#403 item 5a)")
    expect.num(
        groups_before - retired, groups_after,
        "and the table lost exactly the groups it retired")

    # THE SAFETY CHECK. An implementation that retired the straddling group fails
    # here and nowhere else.
    expect.num(
        live_after, live,
        "NO row still inside the retention was dropped (#403 item 5a)")
    expect.text(
        "smaller" if rows_after < rows_before else f"UNCHANGED ({rows_after} of {rows_before})",
        "smaller",
        "and the table really is smaller than it was")
    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_ts WHERE v <> 'v' || id"), 0,
        "every remaining row reads back its own value")
    expect.num(
        _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ts')"), 0,
        "running it again retires nothing, because nothing new expired")

    # A TABLE WITH NO RETENTION IS AN ERROR, ASSERTED BY SQLSTATE. The shell twin
    # greps the message; 55000 comes from the prerequisite-state check, while a
    # missing function is 42883 and a non-owner 42501, so the state distinguishes
    # the refusal from three other ways the call can fail.
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_bare (id int, ts timestamptz) USING pgcolumnar")
        cur.execute("INSERT INTO ttl_bare SELECT g, now() FROM generate_series(1,10) g")
    expect.text(
        _sqlstate(pgc_conn, "SELECT pgcolumnar.expire('ttl_bare')") or "ACCEPTED",
        "55000",
        "a table with no declared retention is an error, not a silent success")


def test_a_null_retention_value_keeps_its_group(pgc_conn, expect):
    """The zone map's maximum covers non-NULL values only.

    A group of old timestamps plus NULLs looks fully expired from the maximum
    alone, and retiring it would drop rows whose retention is unknown.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_nul (id int, ts timestamptz, v text) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_nul', stripe_row_limit => {GROUP})")
        # ONE statement, so the NULLs cannot land in a group of their own.
        cur.execute(
            "INSERT INTO ttl_nul SELECT g, CASE WHEN g <= 12 THEN NULL "
            "ELSE now() - interval '30 days' END, 'v' || g "
            "FROM generate_series(1,1000) g")
        cur.execute(
            "SELECT pgcolumnar.set_options('ttl_nul', ttl_column => 'ts',"
            " ttl_interval => '4 days')")

    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_nul WHERE ts IS NULL"), 12,
        "premise: the table holds NULL retention rows at all")

    # A TABLE-LEVEL COUNT CANNOT SEE A ROW GROUP, and passes just as readily on a
    # fixture where the NULLs sit in a group of their own -- which is the
    # arrangement this premise exists to exclude. Count the groups holding both.
    # And THAT group holds an expired row (#1339): counting groups with NULLs alone
    # was met by a group of nothing but NULLs. Rows reach their group through
    # row_tid() over the group's row numbers.
    expect.text(
        _one(pgc_conn,
             "WITH ng AS (SELECT DISTINCT z.storage_id, z.group_number FROM pgcolumnar.zone_map z"
             " JOIN pgcolumnar.storage s ON s.storage_id = z.storage_id"
             " WHERE s.relation_oid = 'ttl_nul'::regclass AND z.null_count > 0)"
             " SELECT (SELECT count(*) FROM ng) || '|' ||"
             " (SELECT count(*) > 0 FROM ttl_nul t WHERE t.ts < now() - interval '4 days'"
             " AND t.ctid IN (SELECT pgcolumnar.row_tid(n) FROM pgcolumnar.row_group rg"
             " JOIN ng USING (storage_id, group_number),"
             " generate_series(rg.first_row_number, rg.first_row_number + rg.row_count - 1) n))"),
        "1|true",
        "premise: and the SAME row group holds expired rows and NULL ones")

    expect.num(
        _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_nul')"), 0,
        "expire does not retire a group that still holds NULL retention rows")
    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_nul WHERE ts IS NULL"), 12,
        "and those NULL rows are still there")
    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_nul"), 1000,
        "and the expired timestamps sharing the group were kept with them")


def test_an_index_only_scan_does_not_return_retired_rows(pgc_conn, expect):
    """`expire` retires live groups without going through the delete vector.

    So the visibility-map bits VACUUM set stay on, and an index-only scan can
    answer from the index alone about a group that is no longer there.

    SESSION SETTINGS, NOT `ALTER DATABASE`. The shell twin runs each statement in
    a fresh backend and therefore has to put the settings in the database; this
    corpus holds one connection, so a `SET` reaches every statement below. It is
    a procedural substitute for the same structural guarantee, so the premise
    arm asserts the plan it is meant to produce rather than assuming it.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_ios (id int, ts timestamptz) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('ttl_ios', stripe_row_limit => 16384)")
        cur.execute(
            "INSERT INTO ttl_ios SELECT g, now() - interval '30 days' "
            "FROM generate_series(1,6000) g")
        cur.execute("CREATE INDEX ttl_ios_id ON ttl_ios (id)")
        cur.execute("SET pgcolumnar.enable_index_only_scan = on")
        cur.execute("SET pgcolumnar.enable_custom_scan = off")
        cur.execute("SET enable_seqscan = off")
        cur.execute("SET enable_bitmapscan = off")
        # VACUUM UNTIL THE BITS ARE SET, OR SAY WHY THEY ARE NOT.
        #
        # A page is marked all-visible only when every tuple on it is visible to
        # ALL transactions, so ANY concurrent snapshot older than these rows
        # suppresses the bits entirely. The shell twin never meets that: it gets a
        # cluster to itself. This corpus shares one, so the condition the shell
        # suite has structurally is one the port has to establish.
        #
        # MEASURED by @OffgridwithJD, directly on this arm's SQL:
        #
        #     quiet cluster                         allvisible = 2 of 3, 6 of 6
        #     a snapshot opened before the INSERT   allvisible = 0,      3 of 3
        #     the holder commits, VACUUM again      allvisible = 2,      3 of 3
        #
        # and with ordinary one-statement churn rather than a held snapshot,
        # 7 of 20 runs read 0 without a retry and 0 of 20 with one, every recovery
        # taking exactly two attempts. Eight attempts is about four times the worst
        # case observed.
        #
        # NOT XDIST, which is what an earlier version of this comment said. The
        # ci.yml cluster job runs serial -- no `-n` anywhere in it -- and pgc_conn
        # is autocommit and function-scoped, so the corpus holds no second
        # snapshot of its own. The actor is other activity on the shared cluster.
        #
        # A retry is the honest remedy for a transient horizon and not for a broken
        # VACUUM, which is why the premise below still refuses if the bits never
        # arrive: under a SUSTAINED holder the loop correctly fails to save it.
        for _attempt in range(8):
            cur.execute("VACUUM ttl_ios")
            cur.execute("SELECT relallvisible FROM pg_class"
                        " WHERE oid = 'ttl_ios'::regclass")
            if cur.fetchone()[0] > 0:
                break
            time.sleep(0.25)
        cur.execute(
            "SELECT pgcolumnar.set_options('ttl_ios', ttl_column => 'ts',"
            " ttl_interval => '4 days')")
        cur.execute("EXPLAIN (COSTS OFF) SELECT id FROM ttl_ios WHERE id BETWEEN 1 AND 6000")
        plan_before = "\n".join(r[0] for r in cur.fetchall())

    expect.num(
        plan_before.count("Index Only Scan"), 1,
        "premise: an index-only scan is chosen on the all-visible table")

    # THE PLAN SHAPE IS DECIDED BY relallvisible AND THE TWO DISABLED SCANS, not
    # by the visibility-map bit this section is about. Stop the bits being written
    # and the plan is unchanged, so the arm above cannot fail for the thing under
    # test. Assert the bits.
    #
    # STILL A REFUSAL, not a tolerance. The loop above retries a transient xmin
    # horizon; if the bits never arrive this arm goes red, because everything
    # below it is vacuous without them.
    expect.text(
        _one(pgc_conn,
             "SELECT CASE WHEN relallvisible > 0 THEN 'set' ELSE 'none' END "
             "FROM pg_class WHERE oid = 'ttl_ios'::regclass"),
        "set",
        "and VACUUM really did set visibility-map bits to clear")

    expect.at_least(
        _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ios')"), 1,
        "expire retires the all-visible expired group")

    # The catalog truth, read with the custom scan back on: the group is gone.
    with pgc_conn.cursor() as cur:
        cur.execute("SET enable_seqscan = on")
        cur.execute("SET pgcolumnar.enable_custom_scan = on")
        cur.execute("SELECT count(*) FROM ttl_ios")
        seq_after = cur.fetchone()[0]
        cur.execute("SET enable_seqscan = off")
        cur.execute("SET pgcolumnar.enable_custom_scan = off")
    expect.num(seq_after, 0, "seqscan agrees the expired rows are gone")

    with pgc_conn.cursor() as cur:
        cur.execute("EXPLAIN (COSTS OFF) SELECT id FROM ttl_ios WHERE id BETWEEN 1 AND 6000")
        plan_after = "\n".join(r[0] for r in cur.fetchall())
        cur.execute("SELECT count(*) FROM ttl_ios WHERE id BETWEEN 1 AND 6000")
        ios_after = cur.fetchone()[0]
    expect.num(
        plan_after.count("Index Only Scan"), 1,
        "the index-only scan is still the plan after expire")
    expect.num(
        ios_after, 0,
        "index-only scan does not return rows expire already retired")

    with pgc_conn.cursor() as cur:
        cur.execute("RESET pgcolumnar.enable_index_only_scan")
        cur.execute("RESET pgcolumnar.enable_custom_scan")
        cur.execute("RESET enable_seqscan")
        cur.execute("RESET enable_bitmapscan")


def test_a_non_positive_retention_is_refused(pgc_conn, expect):
    """A negative interval puts the cutoff in the FUTURE.

    `maximum < cutoff` is then true for groups entirely inside their retention,
    so `expire` would drop live rows: the failure this suite is named for.

    SQLSTATE, not message text. 22023 comes from the range check, while a missing
    function is 42883 and a non-owner 42501.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_neg (id int, ts timestamptz) USING pgcolumnar")
        cur.execute("INSERT INTO ttl_neg SELECT g, now() FROM generate_series(1,120) g")

    expect.text(
        _sqlstate(pgc_conn,
                  "SELECT pgcolumnar.set_options('ttl_neg', ttl_column => 'ts',"
                  " ttl_interval => '-4 days')") or "ACCEPTED",
        "22023",
        "a negative ttl_interval is refused with 22023")
    expect.text(
        _sqlstate(pgc_conn,
                  "SELECT pgcolumnar.set_options('ttl_neg', ttl_column => 'ts',"
                  " ttl_interval => '0 seconds')") or "ACCEPTED",
        "22023",
        "and a zero ttl_interval is refused too")

    # WITHOUT THIS PAIR, a guard that refused EVERY interval would look identical
    # to one that refuses only the dangerous ones.
    expect.text(
        _sqlstate(pgc_conn,
                  "SELECT pgcolumnar.set_options('ttl_neg', ttl_column => 'ts',"
                  " ttl_interval => '4 days')") or "accepted",
        "accepted",
        "control: and a positive one is still accepted")
    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_neg"), 120,
        "control: and the rows are all still there")


def test_expire_refuses_what_it_cannot_honour(pgc_conn, expect):
    """A non-owner, a retention column that is not a time type, and a dropped one.

    Each refused table holds 3,000 rows ten days old, every one past a one-day
    retention, so a missing refusal is not a quiet no-op: it is retired groups. The
    row count beside each SQLSTATE is what says nothing was dropped (#1341). ttl_ctl
    is the same fixture as ttl_own on its own table, so the owner's control cannot be
    reached by whatever a missing refusal did to ttl_own.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("DO $$ BEGIN CREATE ROLE ttl_nobody; "
                    "EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        cur.execute("GRANT USAGE ON SCHEMA pgcolumnar TO ttl_nobody")
        cur.execute("SELECT current_schema()")
        cur.execute(f'GRANT USAGE ON SCHEMA "{cur.fetchone()[0]}" TO ttl_nobody')
        for t, ty in (("ttl_own", "timestamptz"), ("ttl_ctl", "timestamptz"), ("ttl_int", "int"),
                      ("ttl_gone", "timestamptz")):
            cur.execute(f"CREATE TABLE {t} (id int, ts {ty}, ts2 timestamptz) USING pgcolumnar")
            cur.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        for t in ("ttl_own", "ttl_ctl"):
            cur.execute(f"INSERT INTO {t} SELECT g, now() - interval '10 days', now()"
                        " FROM generate_series(1,3000) g")
        cur.execute("INSERT INTO ttl_int SELECT g, g - 1500, now() FROM generate_series(1,3000) g")
        cur.execute("INSERT INTO ttl_gone SELECT g, now() - interval '10 days', now() - interval '10 days'"
                    " FROM generate_series(1,3000) g")
    def count(t):
        return _one(pgc_conn, f"SELECT count(*) FROM {t}")

    def groups(t):
        return _one(pgc_conn, "SELECT count(*) FROM pgcolumnar.row_group"
                              " WHERE storage_id = pgcolumnar.get_storage_id(%s::regclass)", (t,))

    lay = "".join(f"{groups(t)}:{count(t)} " for t in ("ttl_ctl", "ttl_gone", "ttl_int", "ttl_own"))
    expect.text(lay, "3:3000 3:3000 3:3000 3:3000 ",
                "premise: each table holds 3000 rows in three row groups")

    # Ownership: DELETE on the table is not enough, expire drops whole row groups.
    with pgc_conn.cursor() as cur:
        for t in ("ttl_own", "ttl_ctl"):
            cur.execute(f"SELECT pgcolumnar.set_options('{t}', ttl_column => 'ts', ttl_interval => '1 day')")
        cur.execute("GRANT SELECT, DELETE ON ttl_own TO ttl_nobody")
        cur.execute("SET ROLE ttl_nobody")
    try:
        state = _sqlstate(pgc_conn, "SELECT pgcolumnar.expire('ttl_own')")
    finally:
        with pgc_conn.cursor() as cur:
            cur.execute("RESET ROLE")
    expect.text(f"{state}|{count('ttl_own')}", "42501|3000",
                "a role that does not own the table cannot expire it, even holding DELETE (42501)")
    retired = _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ctl')")
    expect.text(f"{retired}|{count('ttl_ctl')}", "3|0",
                "control: and its owner's expire retires every aged group")

    # Type: set_options takes a column of any type, and expire is what refuses one
    # that is not date, timestamp or timestamptz.
    expect.text(
        _sqlstate(pgc_conn, "SELECT pgcolumnar.set_options('ttl_int', ttl_column => 'ts',"
                            " ttl_interval => '1 day')") or "accepted",
        "accepted", "set_options accepts an int retention column, so the refusal is expire's")
    int_state = _sqlstate(pgc_conn, "SELECT pgcolumnar.expire('ttl_int')")
    expect.text(f"{int_state}|{count('ttl_int')}", "42804|3000",
                "expire refuses a retention column that is not a time type (42804)")

    # A dropped retention column. Since #2070 the drop clears the declaration (see
    # test_dropping_the_retention_column_clears_the_declaration), but a table whose
    # column was dropped on an older build still carries the stale name. It is written
    # back by hand, and expire must refuse it rather than read some other column.
    with pgc_conn.cursor() as cur:
        cur.execute("SELECT pgcolumnar.set_options('ttl_gone', ttl_column => 'ts', ttl_interval => '1 day')")
        cur.execute("ALTER TABLE ttl_gone DROP COLUMN ts")
        cur.execute("UPDATE pgcolumnar.options SET ttl_column = 'ts', ttl_interval = '1 day'"
                    " WHERE regclass = 'ttl_gone'::regclass")
    expect.text(_one(pgc_conn, "SELECT ttl_column FROM pgcolumnar.options"
                               " WHERE regclass = 'ttl_gone'::regclass"), "ts",
                "premise: the declaration written back by hand names the dropped column, as an older build left it")
    gone_state = _sqlstate(pgc_conn, "SELECT pgcolumnar.expire('ttl_gone')")
    expect.text(f"{gone_state}|{count('ttl_gone')}", "42703|3000",
                "expire refuses a retention column that no longer exists (42703)")


def test_a_half_declaration_is_no_retention(pgc_conn, expect):
    """A column with no interval names nothing to compare against, and an interval
    with no column has nothing to compare: either alone reads as "no retention", so
    a half declaration cannot drop rows (#1341). Every row is ten days old, so a
    reader that filled in the missing half with a default would retire them all."""
    with pgc_conn.cursor() as cur:
        for t in ("ttl_hcol", "ttl_hiv"):
            cur.execute(f"CREATE TABLE {t} (id int, ts timestamptz) USING pgcolumnar")
            cur.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
            cur.execute(f"INSERT INTO {t} SELECT g, now() - interval '10 days' FROM generate_series(1, 3000) g")

    def declared(t):
        return _one(pgc_conn, "SELECT coalesce(ttl_column::text, '-') || '|' || coalesce(ttl_interval::text, '-')"
                              " FROM pgcolumnar.options WHERE regclass = %s::regclass", (t,))

    col_state = _sqlstate(pgc_conn, "SELECT pgcolumnar.set_options('ttl_hcol', ttl_column => 'ts')")
    expect.text(f"{col_state}|{declared('ttl_hcol')}", "|ts|-",
                "set_options takes a retention column without an interval")
    iv_state = _sqlstate(pgc_conn, "SELECT pgcolumnar.set_options('ttl_hiv', ttl_interval => '1 day')")
    expect.text(f"{iv_state}|{declared('ttl_hiv')}", "|-|1 day",
                "and an interval without a column")
    hcol = _sqlstate(pgc_conn, "SELECT pgcolumnar.expire('ttl_hcol')")
    expect.text(f"{hcol}|{_one(pgc_conn, 'SELECT count(*) FROM ttl_hcol')}", "55000|3000",
                "a retention column without an interval is no retention: refused (55000), every row kept")
    hiv = _sqlstate(pgc_conn, "SELECT pgcolumnar.expire('ttl_hiv')")
    expect.text(f"{hiv}|{_one(pgc_conn, 'SELECT count(*) FROM ttl_hiv')}", "55000|3000",
                "and an interval without a column is no retention either")


def test_a_deleted_null_stops_pinning_its_group(pgc_conn, expect):
    """`null_count` is recorded at WRITE time and never revised.

    Read as the LIVE count it keeps a group whose every live row is past
    retention and whose NULL rows have all been deleted, and keeps it forever,
    because nothing rewrites a zone map on delete. That trades data loss for
    permanent over-retention, which is quieter and not better.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_dn (id int, ts timestamptz, v text) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_dn', stripe_row_limit => {GROUP})")
        # ONE statement. Two would flush two groups and the NULLs would never
        # share a group with the rows under test, so every arm below would answer
        # a question nobody asked.
        cur.execute(
            "INSERT INTO ttl_dn SELECT g, CASE WHEN g % 8 = 0 THEN NULL "
            "ELSE now() - interval '500 days' END, 'v' || g "
            "FROM generate_series(1,800) g")
        cur.execute(
            "SELECT pgcolumnar.set_options('ttl_dn', ttl_column => 'ts',"
            " ttl_interval => '120 days')")

    expect.num(
        _groups(pgc_conn, "ttl_dn"), 1,
        "premise: the fixture is ONE row group, so the NULLs share it")

    with pgc_conn.cursor() as cur:
        cur.execute("DELETE FROM ttl_dn WHERE ts IS NULL")

    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_dn WHERE ts IS NULL"), 0,
        "premise: no LIVE row holds a NULL retention value any more")
    expect.text(
        _one(pgc_conn,
             "SELECT CASE WHEN sum(z.null_count) > 0 THEN 'still recorded' ELSE 'gone' END "
             "FROM pgcolumnar.zone_map z JOIN pgcolumnar.storage s "
             "ON s.storage_id = z.storage_id WHERE s.relation_oid = 'ttl_dn'::regclass"),
        "still recorded",
        "but the zone map still records the deleted NULLs")
    expect.num(
        _one(pgc_conn,
             "SELECT count(*) FROM ttl_dn WHERE ts >= now() - interval '120 days'"),
        0,
        "premise: and every live row is past the retention")

    expect.num(
        _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_dn')"), 1,
        "a group whose only NULLs have been deleted is retired")
    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_dn"), 0,
        "and its rows are gone")

    # CONTROL: the live-NULL case must still be refused, or the behaviour above
    # is just "retire everything" wearing a delete.
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_dl (id int, ts timestamptz, v text) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_dl', stripe_row_limit => {GROUP})")
        cur.execute(
            "INSERT INTO ttl_dl SELECT g, CASE WHEN g % 8 = 0 THEN NULL "
            "ELSE now() - interval '500 days' END, 'v' || g "
            "FROM generate_series(1,800) g")
        cur.execute(
            "SELECT pgcolumnar.set_options('ttl_dl', ttl_column => 'ts',"
            " ttl_interval => '120 days')")
        # One row deleted, so the table HAS a delete vector and takes the same
        # path as ttl_dn -- but the NULLs are still live.
        cur.execute("DELETE FROM ttl_dl WHERE id = 1")

    expect.num(
        _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_dl')"), 0,
        "control: a group whose NULLs are still live is NOT retired")
    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_dl WHERE ts IS NULL"), 100,
        "control: and those NULL rows survive")


def test_a_date_retention_column_truncates_toward_keeping(pgc_conn, expect):
    """`date - interval` yields a TIMESTAMP, so the cutoff has to be truncated.

    Truncation KEEPS a row slightly older than the window rather than dropping
    one slightly younger, and for a function whose failure mode is deleting data
    that is the direction to err in (#1135). It is asserted rather than left to
    the reader: every other arm here passes whichever way the rounding goes.
    """
    days = 6
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_dt (id int, d date, v text) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_dt', stripe_row_limit => {GROUP})")
        cur.execute(
            f"INSERT INTO ttl_dt SELECT g, (CURRENT_DATE - {days}) + ((g - 1) / {GROUP}), "
            f"'v' || g FROM generate_series(1,6000) g")
        cur.execute("ANALYZE ttl_dt")
        cur.execute(
            "SELECT pgcolumnar.set_options('ttl_dt', ttl_column => 'd',"
            " ttl_interval => '4 days')")

    cutoff = "(CURRENT_DATE - 4)"
    groups_before = _groups(pgc_conn, "ttl_dt")
    rows_before = _one(pgc_conn, "SELECT count(*) FROM ttl_dt")
    d_expired = _one(pgc_conn, f"SELECT count(*) FROM ttl_dt WHERE d < {cutoff}")
    d_live = _one(pgc_conn, f"SELECT count(*) FROM ttl_dt WHERE d >= {cutoff}")
    on_cutoff = _one(pgc_conn, f"SELECT count(*) FROM ttl_dt WHERE d = {cutoff}")

    expect.at_least(
        groups_before, 4,
        "premise: the date fixture is laid out in several row groups")
    expect.text(
        "both" if d_expired > 0 and d_live > 0 else f"expired {d_expired}, live {d_live}",
        "both",
        "premise: the date fixture has rows on both sides of the cutoff")
    expect.at_least(
        on_cutoff, 1,
        "premise: and rows dated exactly ON the cutoff, which decide the rounding")

    # THE CALL'S OWN ANSWER, AS THE SHELL TWIN READS IT (#1339). This used to discard
    # it and call expire a second time, so "retires at least one group" was decided
    # by the row count alone, and an expire that retired groups but reported 0 passed.
    try:
        first = _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_dt')")
        state = ""
    except psycopg.Error as exc:
        first, state = None, exc.sqlstate or "?"
    expect.text(
        "accepted" if state == "" else f"refused ({state})",
        "accepted",
        "a date retention column is accepted, not refused (#1135)")

    rows_after = _one(pgc_conn, "SELECT count(*) FROM ttl_dt")
    live_after = _one(pgc_conn, f"SELECT count(*) FROM ttl_dt WHERE d >= {cutoff}")
    print(f"-- date: {rows_before} rows in {groups_before} groups, "
          f"{d_expired} past retention, {on_cutoff} on the cutoff")
    print(f"-- date: expire returned {first}, rows left {rows_after}")

    expect.text(
        "retired" if (first or 0) > 0 else f"RETIRED NOTHING ({first})",
        "retired",
        "expire on a date column retires at least one group")
    expect.num(
        live_after, d_live,
        "NO row still inside the retention was dropped, on a date column")
    expect.text(
        "smaller" if rows_after < rows_before else f"UNCHANGED ({rows_after} of {rows_before})",
        "smaller",
        "and the date table really is smaller than it was")

    # THE ROUNDING, PINNED. A row dated exactly on the cutoff day is inside the
    # window by the `<` rule the timestamp arms use, and truncation must not move
    # it outside. This is the only arm that notices if the cutoff rounds the
    # other way.
    expect.num(
        _one(pgc_conn, f"SELECT count(*) FROM ttl_dt WHERE d = {cutoff}"), on_cutoff,
        "a row dated exactly on the cutoff is kept, so truncation errs toward keeping")
    expect.num(
        _one(pgc_conn, "SELECT count(*) FROM ttl_dt WHERE v <> 'v' || id"), 0,
        "every remaining date row reads back its own value")


def test_the_cutoff_is_the_sessions_own_date(pgc_conn, expect):
    """`timestamptz_timestamp` converts through the SESSION's TimeZone.

    So the cutoff a `date` column is compared against is the calling session's
    own date, and two sessions can expire different sets.

    IT IS INHERITED, NOT INTRODUCED. timestamptz is zone-independent; the
    timestamp arms already convert through the session zone, because a zone-naive
    column forces a choice, and `date` follows its sibling. What changes is the
    GRANULARITY: hours for a timestamp, a whole day of rows for a date.

    THE ARM PINS THE RULE, NOT A DIFFERENCE. Asserting that two zones disagree
    would be a coin toss on the time of day -- at 23:00 UTC, Midway is 12:00 on
    the SAME date and there is nothing to see. So each zone asserts the identity
    that holds in every zone at every instant, and the two cutoffs are printed so
    a reader can see they are free to differ.

    THE ZONE LIST MUST MATCH THE SHELL TWIN'S. The zone is interpolated into the
    check name, so a port over different zones asserts every property correctly
    and still cannot be graded against the suite it mirrors.
    """
    # The second zone is chosen so its date is not UTC's (#1339): Midway alone had
    # UTC's date from 11:00 UTC on, and an expire that ignored the session zone
    # passed there for half of every day. Arms name the zone by what it is, so their
    # ledger keys do not move with the clock.
    other = _one(pgc_conn, "SELECT CASE WHEN extract(hour FROM now() AT TIME ZONE 'UTC') < 11"
                           " THEN 'Pacific/Midway' ELSE 'Pacific/Kiritimati' END")
    expect.text(str(_one(pgc_conn, "SELECT (now() AT TIME ZONE %s)::date <> (now() AT TIME ZONE 'UTC')::date",
                         (other,))), "True", "premise: the second zone's date is not UTC's right now")
    for tz, lbl in (("UTC", "UTC"), (other, "a zone on another date")):
        table = "ttl_tz_" + "".join(c if c.isalnum() else "_" for c in lbl)
        with pgc_conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
            cur.execute(f"CREATE TABLE {table} (id int, d date, v text) USING pgcolumnar")
            cur.execute(
                f"SELECT pgcolumnar.set_options('{table}', stripe_row_limit => {GROUP})")
            cur.execute(
                f"INSERT INTO {table} SELECT g, (CURRENT_DATE - 7) + ((g - 1) / {GROUP}), "
                f"'v' || g FROM generate_series(1,7000) g")
            cur.execute(f"SET TimeZone = '{tz}'")
            cur.execute("SELECT ((now() AT TIME ZONE %s) - interval '4 days')::date", (tz,))
            cut = cur.fetchone()[0]
            cur.execute(
                f"SELECT pgcolumnar.set_options('{table}', ttl_column => 'd',"
                " ttl_interval => '4 days')")
            cur.execute(f"SELECT count(*) FROM {table} WHERE d >= %s", (cut,))
            want = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM {table}")
            before = cur.fetchone()[0]
            groups = _groups(pgc_conn, table)
            cur.execute(f"SELECT count(DISTINCT d) FROM {table}")
            dates = cur.fetchone()[0]
            cur.execute(f"SELECT DISTINCT count(*) FROM {table} GROUP BY d")
            per_date = [r[0] for r in cur.fetchall()]
            cur.execute(f"SELECT pgcolumnar.expire('{table}')")
            retired = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM {table}")
            after = cur.fetchone()[0]
            cur.execute(f"SELECT count(*) FROM {table} WHERE d < %s", (cut,))
            below = cur.fetchone()[0]
            cur.execute("RESET TimeZone")
        print(f"-- tz {tz}: cutoff {cut}, {before} rows -> {after}, "
              f"retired {retired} group(s)")

        expect.text(
            "straddles" if 0 < want < before else f"want {want} of {before}",
            "straddles",
            f"premise: in {lbl} the fixture straddles that session's cutoff")

        # AND NO GROUP STRADDLES IT, which is what makes the identity below legal.
        # `expire` keeps a straddling group WHOLE, so "survivors == rows at or
        # after the cutoff" is STRONGER than the contract and holds only on a
        # geometry where every group sits entirely on one side. That geometry
        # comes from set_options above, so a change to it must fail as a FIXTURE
        # problem rather than as a date defect. Asserted from counts, because the
        # zone map stores its bounds encoded.
        expect.text(
            "one per group" if groups == dates and per_date == [GROUP]
            else f"{groups} groups, {dates} dates, rows per date {per_date}",
            "one per group",
            f"premise: one date per row group in {lbl}, so no group straddles the cutoff")
        expect.num(
            after, want,
            f"expire in {lbl} keeps exactly the rows at or after that session's cutoff")
        expect.num(
            below, 0,
            f"and no row older than {lbl}'s own cutoff survives")


def test_a_timestamp_retention_column_uses_the_sessions_local_time(pgc_conn, expect):
    """A `timestamp` column has no zone, so expire's cutoff is the session's LOCAL now
    minus the interval (#1339: no test had a timestamp retention column at all).

    In Kiritimati, UTC+14, the local cutoff and a UTC one are fourteen hours apart.
    6,000 rows 36 s apart are six groups of ten hours, starting 40 hours before the
    local cutoff: four groups lie wholly before it and go, the fifth holds it and
    stays. A cutoff taken in UTC would sit 26 hours in and retire two.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_lt (id int, ts timestamp, v text) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_lt', stripe_row_limit => {GROUP})")
        cur.execute("SET TimeZone = 'Pacific/Kiritimati'")
        cur.execute("INSERT INTO ttl_lt SELECT g, localtimestamp - interval '2 days' - interval '40 hours'"
                    " + (g - 1) * interval '36 s', 'v' || g FROM generate_series(1, 6000) g")
        cur.execute("SELECT pgcolumnar.set_options('ttl_lt', ttl_column => 'ts', ttl_interval => '2 days')")
    expect.num(_groups(pgc_conn, "ttl_lt"), 6, "premise: the timestamp fixture is six groups of 1,000 rows")
    with pgc_conn.cursor() as cur:
        cur.execute("SELECT pgcolumnar.expire('ttl_lt')")
        cur.execute("RESET TimeZone")
    expect.text(_one(pgc_conn, "SELECT count(*) || '|' || min(id) FROM ttl_lt"), "2000|4001",
                "expire on a timestamp column retires the groups wholly before the session's local cutoff")


def test_expire_records_what_it_retires_and_nothing_else(pgc_conn, expect):
    """expire writes each group it retires to pgcolumnar.retired_group (#1294).

    An incremental rollup keeps its buckets when retention drops their raw rows,
    the owner's decision on #1294, so its refresh has to tell a group retired by
    retention from one deleted or rewritten. Only expire records, and only in its
    own transaction: a rolled-back expire and a compaction both leave nothing.
    """
    def rgs(sid):
        return _one(pgc_conn, "SELECT COALESCE(string_agg(group_number::text, ',' "
                              "ORDER BY group_number), '') FROM pgcolumnar.row_group "
                              "WHERE storage_id = %s", (sid,))

    def rec(sid):
        return _one(pgc_conn, "SELECT COALESCE(string_agg(group_number::text, ',' "
                              "ORDER BY group_number), '') FROM pgcolumnar.retired_group "
                              "WHERE storage_id = %s", (sid,))

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_rr (ts timestamptz, v int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_rr', stripe_row_limit => {GROUP},"
                    " ttl_column => 'ts', ttl_interval => '2 days')")
        # Three groups dated ten days back, then two current ones.
        cur.execute(f"INSERT INTO ttl_rr SELECT now() - interval '10 days' + g * interval '1 minute', g"
                    f" FROM generate_series(1, {3 * GROUP}) g")
        cur.execute(f"INSERT INTO ttl_rr SELECT now() + g * interval '1 minute', g"
                    f" FROM generate_series(1, {2 * GROUP}) g")
    sid = _one(pgc_conn, "SELECT pgcolumnar.get_storage_id('ttl_rr')")
    expect.text(rgs(sid), "1,2,3,4,5", "premise: the record fixture has three aged-out row groups ahead of the current ones")

    pgc_conn.execute("BEGIN")
    pgc_conn.execute("SELECT pgcolumnar.expire('ttl_rr')")
    pgc_conn.execute("ROLLBACK")
    expect.text(f"{rec(sid)}|{rgs(sid)}", "|1,2,3,4,5", "a rolled-back expire records nothing")

    n = _one(pgc_conn, "SELECT pgcolumnar.expire('ttl_rr')")
    expect.num(n, 3, "expire retired the three aged groups")
    expect.text(rec(sid), "1,2,3", "expire records exactly the groups it retired")
    expect.text(rgs(sid), "4,5", "and they are the groups gone from the row-group catalog")

    with pgc_conn.cursor() as cur:
        cur.execute("DELETE FROM ttl_rr WHERE v % 10 < 6")
        cur.execute("SELECT pgcolumnar.compact_rewrite('ttl_rr', 0.1)")
    expect.text("retired" if rgs(sid) != "4,5" else "nothing retired [4,5]", "retired",
                "compact_rewrite retired a group")
    expect.text(rec(sid), "1,2,3", "a compaction's retired groups are not recorded as retention")

    pgc_conn.execute("DROP TABLE ttl_rr")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM pgcolumnar.retired_group WHERE storage_id = %s",
                    (sid,)), 0, "dropping the table drops its retention record")


def test_a_no_op_expire_reads_the_extent_not_every_zone_map(pgc_conn, pgc_cluster, expect):
    """Most of the daemon's passes retire nothing (#1310). When the retention
    column's extent (#1304 option 5) puts its minimum past the cutoff, no group can
    qualify, and expire answers 0 without a zone-map probe per group.

    Counted as native_groupagg counts: the transaction's own scans of zone_map and
    its index, in a fresh connection, because the counters carry a backend's earlier
    reads for about a second.
    """
    dsn = pgc_cluster.dsn(dbname=_one(pgc_conn, "SELECT current_database()"))
    path = _one(pgc_conn, "SHOW search_path")

    def run(table, first=None):
        """'n=<retired> scans=<zone-map scans>', in one transaction rolled back."""
        with psycopg.connect(dsn) as c:
            with c.cursor() as cur:
                cur.execute(f"SET search_path TO {path}")
                if first:
                    cur.execute(first)
                cur.execute(f"SELECT pgcolumnar.expire('{table}'),"
                            " pg_stat_get_xact_numscans('pgcolumnar.zone_map'::regclass)"
                            " + pg_stat_get_xact_numscans('pgcolumnar.zone_map_pkey'::regclass)")
                n, scans = cur.fetchone()
            c.rollback()
        return f"n={n} scans={scans}"

    def table(name, interval, *inserts):
        with pgc_conn.cursor() as cur:
            cur.execute(f"CREATE TABLE {name} (ts timestamptz, v int) USING pgcolumnar")
            cur.execute(f"SELECT pgcolumnar.set_options('{name}', stripe_row_limit => {GROUP},"
                        f" ttl_column => 'ts', ttl_interval => '{interval}')")
            for sql in inserts:
                cur.execute(sql)
        return _one(pgc_conn, f"SELECT pgcolumnar.get_storage_id('{name}')")

    sid = table("ttl_nx", "4000 days",
                f"INSERT INTO ttl_nx SELECT now() - interval '20 hours' + g * interval '1 s', g"
                f" FROM generate_series(1, {40 * GROUP}) g")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = %s", (sid,)), 40,
               "premise: the no-op fixture has many row groups")
    expect.text(run("ttl_nx"), "n=0 scans=0",
                "a no-op expire reads no zone map when the extent's minimum is past the cutoff")
    expect.text(run("ttl_nx", f"DELETE FROM pgcolumnar.column_extent WHERE storage_id = {sid}"), "n=0 scans=40",
                "without the extent the same expire probes every group's zone map")

    sid = table("ttl_ny", "3 days",
                f"INSERT INTO ttl_ny SELECT now() - interval '12 days' + g * interval '1 s', g"
                f" FROM generate_series(1, {4 * GROUP}) g",
                f"INSERT INTO ttl_ny SELECT now() + g * interval '1 s', g FROM generate_series(1, {GROUP}) g")
    without = run("ttl_ny", f"DELETE FROM pgcolumnar.column_extent WHERE storage_id = {sid}").split(" ")[0]
    expect.text(without, "n=4", "without the extent, expire retires the aged groups")
    expect.text(run("ttl_ny").split(" ")[0], without, "with the extent, expire retires the same groups")

    table("ttl_nz", "3 days",
          f"INSERT INTO ttl_nz SELECT now() + g * interval '1 s', g FROM generate_series(1, {GROUP}) g")
    expect.text(run("ttl_nz", f"INSERT INTO ttl_nz SELECT now() - interval '12 days' + g * interval '1 s', g"
                              f" FROM generate_series(1, {4 * GROUP}) g").split(" ")[0], "n=4",
                "expire in the transaction that wrote aged rows retires their groups")

    table("ttl_nn", "3 days",
          f"INSERT INTO ttl_nn SELECT now() - interval '12 days' + g * interval '1 s', g"
          f" FROM generate_series(1, {3 * GROUP}) g",
          f"INSERT INTO ttl_nn SELECT NULL, g FROM generate_series(1, {2 * GROUP}) g")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_nn')"), 3,
               "expire retires the aged groups and keeps those of NULLs")
    expect.text(run("ttl_nn"), "n=0 scans=0", "a later expire on a column of only NULLs reads no zone map")


def test_the_retention_column_follows_a_rename(pgc_conn, expect):
    """RENAME COLUMN carries the new name into `ttl_column` (#2070).

    The options catalog stores the retention column by NAME, and `expire` resolves
    that name each time it runs. Before the fix, a rename left the old name behind.
    `expire` then failed, and if another timestamp column later took the old name,
    `expire` applied the cutoff to that column and retired groups whose rows were
    all inside the retention. The fixture gives the second column old values on
    purpose, so that the wrong column would retire every group.

    Columns `t` (a prefix of `ts`), `ts_old` (starts with `ts`), `old_ts` (ends with
    `ts`), `tx` (same first letter and length) and `"TS"` (`ts` in upper case) are
    near misses. A name test that matched too much would point retention at one of
    them, and they hold old values too.

    The rename handler updates `sort_by`, `sketch_columns` and `ttl_column` in one
    catalog row, so the fixture declares all three. A rename that hits `sort_by`
    must still move `ttl_column`, and a rename that hits only `sort_by` or
    `sketch_columns` must not move it.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_ren (id int, ts timestamptz, loaded timestamptz,"
                    ' t timestamptz, "TS" timestamptz, ts_old timestamptz, old_ts timestamptz,'
                    " tx timestamptz, sorted_old timestamptz, sketched_old timestamptz) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_ren', stripe_row_limit => {GROUP},"
                    " sort_by => ARRAY['ts', 'sorted_old']::name[],"
                    " sketch_columns => ARRAY['sketched_old']::name[],"
                    " ttl_column => 'ts', ttl_interval => '10 days')")
        cur.execute("INSERT INTO ttl_ren SELECT g, now(), now() - interval '2 years',"
                    " now() - interval '2 years', now() - interval '2 years',"
                    " now() - interval '2 years', now() - interval '2 years',"
                    " now() - interval '2 years', now() - interval '2 years',"
                    " now() - interval '2 years'"
                    f" FROM generate_series(1, {4 * GROUP}) g")
    expect.num(_groups(pgc_conn, "ttl_ren"), 4,
               "premise: the rename fixture has several row groups")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ren')"), 0,
               "premise: expire retires nothing while every row is inside the retention")

    def ttl_column(also=None):
        extra = f" || '|' || {also}::text" if also else ""
        return _one(pgc_conn, f"SELECT ttl_column::text{extra} FROM pgcolumnar.options"
                              " WHERE regclass = 'ttl_ren'::regclass")

    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN t TO t2")
    expect.text(ttl_column(), "ts",
                "renaming a column whose name is a prefix of the retention column leaves ttl_column alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute('ALTER TABLE ttl_ren RENAME COLUMN "TS" TO upper_ts')
    expect.text(ttl_column(), "ts",
                "renaming a column whose name differs from the retention column only in case"
                " leaves ttl_column alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN ts_old TO legacy")
    expect.text(ttl_column(), "ts",
                "renaming a column whose name starts with the retention column's name"
                " leaves ttl_column alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN old_ts TO archived_at")
    expect.text(ttl_column(), "ts",
                "renaming a column whose name ends with the retention column's name"
                " leaves ttl_column alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN tx TO tx2")
    expect.text(ttl_column(), "ts",
                "renaming a column with the retention column's first letter and length"
                " leaves ttl_column alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN sorted_old TO sorted_legacy")
    expect.text(ttl_column("sort_by"), "ts|{ts,sorted_legacy}",
                "renaming a sort_by column that is not the retention column leaves ttl_column alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN sketched_old TO sketched_legacy")
    expect.text(ttl_column("sketch_columns"), "ts|{sketched_legacy}",
                "renaming a sketch_columns column that is not the retention column leaves ttl_column alone (#2070)")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ren')"), 0,
               "expire retires nothing after a sort_by and a sketch_columns column are renamed (#2070)")

    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN ts TO event_at")
    expect.text(ttl_column(), "event_at", "the retention column follows RENAME COLUMN (#2070)")
    expect.text(ttl_column("sort_by"), "event_at|{event_at,sorted_legacy}",
                "a rename that hits sort_by and the retention column moves both (#2070)")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ren')"), 0,
               "expire still runs after the retention column is renamed")

    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_ren RENAME COLUMN loaded TO ts")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_ren')"), 0,
               "a column that takes the old name is not used for retention (#2070)")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM ttl_ren"), 4 * GROUP,
               "NO row inside the retention is dropped after the retention column is renamed")

def test_the_retention_column_follows_a_rename_on_a_retention_only_table(pgc_conn, expect):
    """RENAME COLUMN moves `ttl_column` on a table that declares only retention (#2070).

    `ttl_rnp` has no `sort_by` and no `sketch_columns`, as most tables with
    retention do. On `ttl_ren`, renaming `ts` also hits `sort_by`, and the
    `sort_by` loop then writes the catalog row on its own. A `ttl_column` update
    that forgot to ask for the write would still pass there. Here only the
    `ttl_column` update asks for it. As on `ttl_ren`, `loaded` holds old values and
    takes the old name, so a stale `ttl_column` would retire every group.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_rnp (id int, ts timestamptz, loaded timestamptz) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_rnp', stripe_row_limit => {GROUP},"
                    " ttl_column => 'ts', ttl_interval => '7 days')")
        cur.execute("INSERT INTO ttl_rnp SELECT g, now(), now() - interval '1 year'"
                    f" FROM generate_series(1, {3 * GROUP}) g")
    expect.num(_groups(pgc_conn, "ttl_rnp"), 3,
               "premise: the retention-only rename fixture has several row groups")
    expect.text(_one(pgc_conn, "SELECT coalesce(sort_by::text, 'NULL') || '|' || coalesce(sketch_columns::text, 'NULL')"
                               " FROM pgcolumnar.options WHERE regclass = 'ttl_rnp'::regclass"),
                "NULL|NULL", "premise: the retention-only rename fixture declares no sort_by and no sketch_columns")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_rnp RENAME COLUMN ts TO event_at")
    expect.text(_one(pgc_conn, "SELECT ttl_column::text FROM pgcolumnar.options WHERE regclass = 'ttl_rnp'::regclass"),
                "event_at",
                "on a table that declares only retention, the retention column follows RENAME COLUMN (#2070)")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_rnp')"), 0,
               "on a table that declares only retention, expire still runs after the retention column is renamed (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_rnp RENAME COLUMN loaded TO ts")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_rnp')"), 0,
               "on a table that declares only retention, a column that takes the old name is not used for retention (#2070)")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM ttl_rnp"), 3 * GROUP,
               "on a table that declares only retention, NO row inside the retention is dropped after a rename (#2070)")


def test_dropping_the_retention_column_clears_the_declaration(pgc_conn, expect):
    """DROP COLUMN of the retention column clears `ttl_column` and `ttl_interval` (#2070).

    A drop frees the name. A stale `ttl_column` made `expire` fail with 42703 until
    another time column took the name, and from then on `expire` cut on that column.
    `loaded` holds old values and takes the dropped name, so cutting on it would
    retire every group. `t` (a prefix of `ts`) and `ts_old` (starts with `ts`) are
    near misses whose drop must leave the declaration alone, and so is `"TS"`, which
    differs only in case (#2237 review).
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_drop (id int, ts timestamptz, loaded timestamptz, t timestamptz,"
                    ' ts_old timestamptz, "TS" timestamptz) USING pgcolumnar')
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_drop', stripe_row_limit => {GROUP},"
                    " ttl_column => 'ts', ttl_interval => '10 days')")
        cur.execute("INSERT INTO ttl_drop SELECT g, now(), now() - interval '2 years',"
                    " now() - interval '2 years', now() - interval '2 years', now() - interval '2 years'"
                    f" FROM generate_series(1, {4 * GROUP}) g")
    expect.num(_groups(pgc_conn, "ttl_drop"), 4, "premise: the drop fixture has several row groups")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_drop')"), 0,
               "premise: expire retires nothing on the drop fixture while every row is inside the retention")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_drop DROP COLUMN t")
    expect.text(_decl(pgc_conn, "ttl_drop"), "ts|10 days",
                "dropping a column whose name is a prefix of the retention column leaves the declaration alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_drop DROP COLUMN ts_old")
    expect.text(_decl(pgc_conn, "ttl_drop"), "ts|10 days",
                "dropping a column whose name starts with the retention column's name"
                " leaves the declaration alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute('ALTER TABLE ttl_drop DROP COLUMN "TS"')
    expect.text(_decl(pgc_conn, "ttl_drop"), "ts|10 days",
                "dropping a column whose name differs from the retention column only in case"
                " leaves the declaration alone (#2070)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_drop DROP COLUMN ts")
    expect.text(_decl(pgc_conn, "ttl_drop"), "NULL|NULL",
                "DROP COLUMN of the retention column clears ttl_column and ttl_interval (#2070)")
    refused = 'table "ttl_drop" has no declared retention'
    state = _refusal(pgc_conn, "SELECT pgcolumnar.expire('ttl_drop')")
    expect.text(f"{state}|{_one(pgc_conn, 'SELECT count(*) FROM ttl_drop')}", f"55000 {refused}|{4 * GROUP}",
                "after the retention column is dropped, expire refuses: no retention is declared (55000)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TABLE ttl_drop RENAME COLUMN loaded TO ts")
    state = _refusal(pgc_conn, "SELECT pgcolumnar.expire('ttl_drop')")
    expect.text(f"{state}|{_one(pgc_conn, 'SELECT count(*) FROM ttl_drop')}", f"55000 {refused}|{4 * GROUP}",
                "a column that takes a dropped retention column's name is not used for retention (#2070)")


def test_the_retention_column_follows_rename_attribute_on_a_typed_table(pgc_conn, expect):
    """ALTER TYPE ... RENAME ATTRIBUTE moves a typed table's `ttl_column` (#2177).

    PostgreSQL refuses ALTER TABLE ... RENAME COLUMN on a typed table (42809), so
    renaming through the type is the only way, and it reaches pgcolumnar as a rename
    of the type's attribute rather than of a column. `loaded` holds old values and
    then takes the old name, so a stale `ttl_column` would retire every group.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TYPE ttl_typed_t AS (id int, ts timestamptz, loaded timestamptz)")
        cur.execute("CREATE TABLE ttl_typed OF ttl_typed_t USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_typed', stripe_row_limit => {GROUP},"
                    " ttl_column => 'ts', ttl_interval => '10 days')")
        cur.execute("INSERT INTO ttl_typed SELECT g, now(), now() - interval '2 years'"
                    f" FROM generate_series(1, {4 * GROUP}) g")
    expect.num(_groups(pgc_conn, "ttl_typed"), 4, "premise: the typed-table fixture has several row groups")
    expect.text(_refusal(pgc_conn, "ALTER TABLE ttl_typed RENAME COLUMN ts TO event_at"),
                "42809 cannot rename column of typed table",
                "premise: ALTER TABLE cannot rename a typed table's column (42809)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TYPE ttl_typed_t RENAME ATTRIBUTE ts TO event_at CASCADE")
    expect.text(_decl(pgc_conn, "ttl_typed"), "event_at|10 days",
                "on a typed table, the retention column follows ALTER TYPE ... RENAME ATTRIBUTE (#2177)")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_typed')"), 0,
               "on a typed table, expire still runs after the retention column is renamed (#2177)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TYPE ttl_typed_t RENAME ATTRIBUTE loaded TO ts CASCADE")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_typed')"), 0,
               "on a typed table, a column that takes the old name is not used for retention (#2177)")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM ttl_typed"), 4 * GROUP,
               "on a typed table, NO row inside the retention is dropped after a rename (#2177)")


def test_the_retention_column_follows_rename_attribute_on_every_typed_table(pgc_conn, expect):
    """ALTER TYPE ... RENAME ATTRIBUTE moves `ttl_column` on every columnar table of the
    type, not only the first one pg_class returns (#2237 review). Both are read."""
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TYPE ttl_two_t AS (id int, ts timestamptz, loaded timestamptz)")
        for t in ("ttl_two_a", "ttl_two_b"):
            cur.execute(f"CREATE TABLE {t} OF ttl_two_t USING pgcolumnar")
            cur.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => {GROUP},"
                        " ttl_column => 'ts', ttl_interval => '10 days')")
            cur.execute(f"INSERT INTO {t} SELECT g, now(), now() - interval '2 years'"
                        f" FROM generate_series(1, {2 * GROUP}) g")
        cur.execute("ALTER TYPE ttl_two_t RENAME ATTRIBUTE ts TO event_at CASCADE")
    expect.text(f"{_decl(pgc_conn, 'ttl_two_a')} / {_decl(pgc_conn, 'ttl_two_b')}",
                "event_at|10 days / event_at|10 days",
                "on two typed tables of one type, the retention column follows ALTER TYPE ... RENAME ATTRIBUTE"
                " on both (#2177)")
    with pgc_conn.cursor() as cur:
        cur.execute("ALTER TYPE ttl_two_t RENAME ATTRIBUTE loaded TO ts CASCADE")
    readings = []
    for t in ("ttl_two_a", "ttl_two_b"):
        retired = _one(pgc_conn, "SELECT pgcolumnar.expire(%s::regclass)", (t,))
        readings.append(f"{retired}:{_one(pgc_conn, f'SELECT count(*) FROM {t}')}")
    got = " ".join(readings)
    expect.text(got, f"0:{2 * GROUP} 0:{2 * GROUP}",
                "on two typed tables of one type, neither expire cuts on the column that takes the old name,"
                " and every row is kept (#2177)")


def test_a_rename_leaves_a_null_retention_column_null(pgc_conn, expect):
    """A rename on a table that names no retention column leaves `ttl_column` NULL (#2070).

    `ttl_rniv` declares only an interval, so `expire` refuses it (#1341). Writing
    the new column name into a NULL `ttl_column` would turn retention on for a
    column nobody chose, and every row here is a year old, so `expire` would then
    retire every group.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_rniv (id int, created timestamptz) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_rniv', stripe_row_limit => {GROUP},"
                    " ttl_interval => '7 days')")
        cur.execute("INSERT INTO ttl_rniv SELECT g, now() - interval '1 year'"
                    f" FROM generate_series(1, {3 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_rniv RENAME COLUMN created TO created_at")
    expect.text(_one(pgc_conn, "SELECT coalesce(ttl_column::text, 'NULL') || '|' || coalesce(ttl_interval::text, '-')"
                               " FROM pgcolumnar.options WHERE regclass = 'ttl_rniv'::regclass"),
                "NULL|7 days", "a rename on a table with no retention column leaves ttl_column NULL (#2070)")
    state = _sqlstate(pgc_conn, "SELECT pgcolumnar.expire('ttl_rniv')")
    expect.text(f"{state}|{_one(pgc_conn, 'SELECT count(*) FROM ttl_rniv')}", "55000|3000",
                "after a rename, a table with no retention column is still refused (55000) and keeps every row (#2070)")


def test_expire_handles_fast_default_retention_columns(pgc_conn, expect):
    """Row groups predating `ALTER TABLE ... ADD COLUMN ... DEFAULT` expire on `attmissingval` (#2538).

    PostgreSQL 11+ metadata-only `ADD COLUMN ... DEFAULT` stores the default in
    `pg_attribute.attmissingval` without rewriting pre-existing row groups. Those
    groups carry no `column_chunk` and no `zone_map` for the new column, while
    reads supply the missing value through `getmissingattr()`. `expire` must
    evaluate the same missing value for those groups—including after subsequent
    `SET DEFAULT` / `DROP DEFAULT`, and for `date` and `timestamp` retention
    columns as well as `timestamptz`.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_exp (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_exp', stripe_row_limit => {GROUP})")
        cur.execute(f"INSERT INTO ttl_py_fd_exp SELECT g FROM generate_series(1, {3 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_exp ADD COLUMN ts timestamptz NOT NULL"
                    " DEFAULT '2019-06-01 00:00:00+00'")
        cur.execute(f"INSERT INTO ttl_py_fd_exp SELECT g, now()"
                    f" FROM generate_series({3 * GROUP + 1}, {4 * GROUP}) g")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_exp', ttl_column => 'ts', ttl_interval => '10 days')")
    expect.text(
        _one(pgc_conn,
             "SELECT (SELECT count(*) FROM pgcolumnar.row_group"
             " WHERE storage_id = pgcolumnar.get_storage_id('ttl_py_fd_exp'))"
             " || '/' ||"
             " (SELECT count(*) FROM pgcolumnar.zone_map"
             " WHERE storage_id = pgcolumnar.get_storage_id('ttl_py_fd_exp')"
             " AND column_index = 1 AND vector_index = -1)"),
        "4/1",
        "premise: fast-default fixture has pre-add groups with no zone map for the retention column (#2538)",
    )
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_py_fd_exp')"), 3,
               "expire retires pre-ADD COLUMN groups whose fast-default timestamptz is past retention (#2538)")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM ttl_py_fd_exp"), GROUP,
               "and keeps post-ADD COLUMN live rows intact after expiring fast-default groups (#2538)")

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_chg (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_chg', stripe_row_limit => {GROUP})")
        cur.execute(f"INSERT INTO ttl_py_fd_chg SELECT g FROM generate_series(1, {3 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_chg ADD COLUMN ts timestamptz NOT NULL"
                    " DEFAULT '2019-06-01 00:00:00+00'")
        cur.execute("ALTER TABLE ttl_py_fd_chg ALTER COLUMN ts SET DEFAULT now()")
        cur.execute(f"INSERT INTO ttl_py_fd_chg (id) SELECT g"
                    f" FROM generate_series({3 * GROUP + 1}, {4 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_chg ALTER COLUMN ts DROP DEFAULT")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_chg', ttl_column => 'ts', ttl_interval => '10 days')")
    expect.num(_one(pgc_conn, "SELECT pgcolumnar.expire('ttl_py_fd_chg')"), 3,
               "expire still retires pre-ADD COLUMN groups after SET DEFAULT and DROP DEFAULT (#2538)")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM ttl_py_fd_chg"), GROUP,
               "and keeps post-SET DEFAULT live rows intact (#2538)")

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_date (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_date', stripe_row_limit => {GROUP})")
        cur.execute(f"INSERT INTO ttl_py_fd_date SELECT g FROM generate_series(1, {2 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_date ADD COLUMN d date NOT NULL DEFAULT '2019-06-01'")
        cur.execute(f"INSERT INTO ttl_py_fd_date SELECT g, CURRENT_DATE"
                    f" FROM generate_series({2 * GROUP + 1}, {3 * GROUP}) g")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_date', ttl_column => 'd', ttl_interval => '10 days')")
    expect.text(
        f'{_one(pgc_conn, "SELECT pgcolumnar.expire(\'ttl_py_fd_date\')")}|'
        f"{_one(pgc_conn, 'SELECT count(*) FROM ttl_py_fd_date')}",
        f"2|{GROUP}",
        "expire retires pre-ADD COLUMN groups on a fast-default date retention column (#2538)",
    )

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_ts (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_ts', stripe_row_limit => {GROUP})")
        cur.execute(f"INSERT INTO ttl_py_fd_ts SELECT g FROM generate_series(1, {2 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_ts ADD COLUMN ts timestamp NOT NULL DEFAULT '2019-06-01 00:00:00'")
        cur.execute(f"INSERT INTO ttl_py_fd_ts SELECT g, localtimestamp"
                    f" FROM generate_series({2 * GROUP + 1}, {3 * GROUP}) g")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_ts', ttl_column => 'ts', ttl_interval => '10 days')")
    expect.text(
        f'{_one(pgc_conn, "SELECT pgcolumnar.expire(\'ttl_py_fd_ts\')")}|'
        f"{_one(pgc_conn, 'SELECT count(*) FROM ttl_py_fd_ts')}",
        f"2|{GROUP}",
        "expire retires pre-ADD COLUMN groups on a fast-default timestamp retention column (#2538)",
    )


def test_expire_keeps_safe_and_ambiguous_fast_default_groups(pgc_conn, expect):
    """Safety checks for fast-default `expire` (#2538).

    Groups must NEVER be retired when:
    - `attmissingval` is inside the retention window (`DEFAULT now()`);
    - the added column has no default or `DEFAULT NULL` (every pre-add row is NULL);
    - the group actually has a `column_chunk` for the retention column and only
      lacks its `zone_map` row (falling back to `attmissingval` there would drop
      live post-`ADD COLUMN` data).
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_live (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_live', stripe_row_limit => {GROUP})")
        cur.execute(f"INSERT INTO ttl_py_fd_live SELECT g FROM generate_series(1, {2 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_live ADD COLUMN ts timestamptz NOT NULL DEFAULT now()")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_live', ttl_column => 'ts', ttl_interval => '10 days')")
    expect.text(
        f'{_one(pgc_conn, "SELECT pgcolumnar.expire(\'ttl_py_fd_live\')")}|'
        f"{_one(pgc_conn, 'SELECT count(*) FROM ttl_py_fd_live')}",
        f"0|{2 * GROUP}",
        "expire keeps pre-ADD COLUMN groups whose fast-default timestamp is still inside retention (#2538)",
    )

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_null (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_null', stripe_row_limit => {GROUP})")
        cur.execute(f"INSERT INTO ttl_py_fd_null SELECT g FROM generate_series(1, {2 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_null ADD COLUMN ts timestamptz")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_null', ttl_column => 'ts', ttl_interval => '10 days')")
    expect.text(
        f'{_one(pgc_conn, "SELECT pgcolumnar.expire(\'ttl_py_fd_null\')")}|'
        f"{_one(pgc_conn, 'SELECT count(*) FROM ttl_py_fd_null')}",
        f"0|{2 * GROUP}",
        "expire keeps pre-ADD COLUMN groups when the added retention column has no default (NULL) (#2538)",
    )

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_dnull (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_dnull', stripe_row_limit => {GROUP})")
        cur.execute(f"INSERT INTO ttl_py_fd_dnull SELECT g FROM generate_series(1, {2 * GROUP}) g")
        cur.execute("ALTER TABLE ttl_py_fd_dnull ADD COLUMN ts timestamptz DEFAULT NULL")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_dnull', ttl_column => 'ts', ttl_interval => '10 days')")
    expect.text(
        f'{_one(pgc_conn, "SELECT pgcolumnar.expire(\'ttl_py_fd_dnull\')")}|'
        f"{_one(pgc_conn, 'SELECT count(*) FROM ttl_py_fd_dnull')}",
        f"0|{2 * GROUP}",
        "expire keeps pre-ADD COLUMN groups when the added retention column defaults to NULL (#2538)",
    )

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE ttl_py_fd_chunk (id int) USING pgcolumnar")
        cur.execute(f"SELECT pgcolumnar.set_options('ttl_py_fd_chunk', stripe_row_limit => {GROUP})")
        cur.execute("ALTER TABLE ttl_py_fd_chunk ADD COLUMN ts timestamptz NOT NULL"
                    " DEFAULT '2019-06-01 00:00:00+00'")
        cur.execute(f"INSERT INTO ttl_py_fd_chunk SELECT g, now() FROM generate_series(1, {GROUP}) g")
        cur.execute("SELECT pgcolumnar.set_options('ttl_py_fd_chunk', ttl_column => 'ts', ttl_interval => '10 days')")
        cur.execute("DELETE FROM pgcolumnar.zone_map"
                    " WHERE storage_id = pgcolumnar.get_storage_id('ttl_py_fd_chunk') AND column_index = 1")
        cur.execute("DELETE FROM pgcolumnar.column_extent"
                    " WHERE storage_id = pgcolumnar.get_storage_id('ttl_py_fd_chunk') AND column_index = 1")
    expect.text(
        _one(pgc_conn,
             "SELECT (SELECT count(*) FROM pgcolumnar.column_chunk"
             " WHERE storage_id = pgcolumnar.get_storage_id('ttl_py_fd_chunk') AND column_index = 1)"
             " || '/' ||"
             " (SELECT count(*) FROM pgcolumnar.zone_map"
             " WHERE storage_id = pgcolumnar.get_storage_id('ttl_py_fd_chunk') AND column_index = 1)"),
        "1/0",
        "premise: a post-ADD COLUMN live group has a column chunk even with its zone map removed (#2538)",
    )
    expect.text(
        f'{_one(pgc_conn, "SELECT pgcolumnar.expire(\'ttl_py_fd_chunk\')")}|'
        f"{_one(pgc_conn, 'SELECT count(*) FROM ttl_py_fd_chunk')}",
        f"0|{GROUP}",
        "expire keeps a group that has a column chunk but no zone map instead of falling back to attmissingval (#2538)",
    )
