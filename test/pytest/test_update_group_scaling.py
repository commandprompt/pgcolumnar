"""An UPDATE re-fetches each old row without reading the table's whole row-group list
again (#2374). The pytest twin of `test/update_group_scaling.sh`, every check by the
shell's name.

Core fetches the old version of every row an UPDATE changes by its item pointer under
SnapshotAny (ExecModifyTable), and so does DELETE ... RETURNING for the row it returns
and an AFTER ROW trigger for OLD and NEW. The row-group lookup behind that fetch memoized
only MVCC snapshots, so each SnapshotAny fetch read the storage's whole row_group list
out of the catalog: O(rows x row groups) catalog tuples per statement. A DELETE, which
re-fetches nothing, stayed linear.

The work is counted, not timed: the row_group catalog tuples, heap and index, that the
statement read, from this transaction's own statistics
(pg_stat_get_xact_tuples_returned), at two table sizes with the same group size. LARGE
has 4 times the rows and the groups of SMALL, so linear work reads about 4 times as many
tuples and rows x groups work about 16 times. The bound is 6, as check_ratio applies it
(rounded to two places). Both sizes are past the few groups a
statement looks up one at a time before it reads the list (PGCOLUMNAR_FIND_GROUPS_MAX,
#2599). Each arm gets a fresh pair of tables, because an UPDATE appends
its new versions as new groups. Last, an UPDATE through two columnar partitions whose
row numbers coincide, in groups of different sizes, keeps every row's own values.
"""
import re

import psycopg
import pytest

GROUP = 1000
SMALL = 16000
LARGE = 64000
BOUND = 6

WORK = """SELECT sum(pg_stat_get_xact_tuples_returned(x.r))
            FROM (SELECT 'pgcolumnar.row_group'::regclass::oid
                  UNION ALL SELECT indexrelid FROM pg_index
                            WHERE indrelid = 'pgcolumnar.row_group'::regclass) x(r)"""

ARMS = {
    "update": ("UPDATE {t} SET s = 'z'", None),
    "returning": ("WITH d AS (DELETE FROM {t} RETURNING id) SELECT count(*) FROM d", None),
    "trigger": ("UPDATE {t} SET s = 'z'",
                "CREATE TRIGGER ugs_t AFTER UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION ugs_noop()"),
    "delete": ("DELETE FROM {t}", None),
}


# Two storages in one statement: each partition's row numbers start at 1, and the
# partitions get different group sizes, so a memo slot answering for the wrong storage
# would decode the wrong row.
PART_SETUP = [
    "DROP TABLE IF EXISTS ugs_part",
    "CREATE TABLE ugs_part (id int, tag text, s text) PARTITION BY RANGE (id)",
    "CREATE TABLE ugs_part_1 PARTITION OF ugs_part FOR VALUES FROM (1) TO (100000) USING pgcolumnar",
    "CREATE TABLE ugs_part_2 PARTITION OF ugs_part FOR VALUES FROM (100000) TO (200000) USING pgcolumnar",
    "SET pgcolumnar.stripe_row_limit = 1000",
    "INSERT INTO ugs_part SELECT x, 'one', md5(x::text) FROM generate_series(1, 3000) x",
    "SET pgcolumnar.stripe_row_limit = 1500",
    "INSERT INTO ugs_part SELECT 100000 + x, 'two', md5(x::text) FROM generate_series(1, 3000) x",
]
PART_PREMISE = """SELECT string_agg(r, ' ' ORDER BY r) FROM (
    SELECT min(first_row_number) || '-' || max(first_row_number + row_count - 1) || ':' || count(*) AS r
      FROM pgcolumnar.row_group
     WHERE storage_id IN (pgcolumnar.get_storage_id('ugs_part_1'), pgcolumnar.get_storage_id('ugs_part_2'))
     GROUP BY storage_id) z"""
PART_ROWS = """SELECT md5(string_agg(tableoid::regclass || ':' || id || ':' || tag, ',' ORDER BY id))
    || '|' || count(*) FILTER (WHERE s = 'z') FROM ugs_part"""


def _limits(conn):
    conn.execute(f"SET pgcolumnar.stripe_row_limit = {GROUP}")
    conn.execute(f"SET pgcolumnar.chunk_group_row_limit = {GROUP}")


def _build(dsn, table, rows):
    with psycopg.connect(dsn, autocommit=True) as conn:
        _limits(conn)
        conn.execute(f"DROP TABLE IF EXISTS {table}")
        conn.execute(f"CREATE TABLE {table} (id int, s text) USING pgcolumnar")
        conn.execute(f"INSERT INTO {table} SELECT x, md5(x::text) FROM generate_series(1, {rows}) x")


def _one(dsn, sql):
    with psycopg.connect(dsn, autocommit=True) as conn:
        return conn.execute(sql).fetchone()[0]


def _work(dsn, sql):
    """-> the row_group catalog tuples sql read, in one transaction of its own, or
    "ERROR:<sqlstate>" when sql fails, which no ratio accepts."""
    with psycopg.connect(dsn) as conn:
        _limits(conn)
        try:
            conn.execute(sql)
        except psycopg.Error as exc:
            return f"ERROR:{exc.sqlstate}"
        got = conn.execute(WORK).fetchone()[0]
        conn.commit()
        return int(got)


def _ratio(a, b, bound):
    """-> 'within' when a/b, rounded to two places, is at most bound, as check_ratio."""
    if not isinstance(a, int) or not isinstance(b, int):
        return f"not a measurement, so no ratio was formed: a=[{a}] b=[{b}]"
    if not a or not b:
        return f"a side of the ratio is zero, so nothing was measured: a=[{a}] b=[{b}]"
    r = round(a / b, 2)
    return "within" if r <= bound else f"{r:.2f}x exceeds the {bound}x bound (a={a} b={b})"


INDEX_ONLY = f"""SET enable_seqscan = off; SET enable_bitmapscan = off;
    SET pgcolumnar.enable_custom_scan = off; SET plan_cache_mode = force_generic_plan;
    SET pgcolumnar.stripe_row_limit = {GROUP}; SET pgcolumnar.chunk_group_row_limit = {GROUP}"""


def _one_row(dsn, table, statement):
    """-> the row_group tuples one prepared statement reads, its plan warm (#2599).
    Planning reads the list, so the plan is generic and made before the count."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INDEX_ONLY)
        conn.execute(f"PREPARE u(int) AS UPDATE {table} SET v = v + 1 WHERE id = $1")
        conn.execute(f"PREPARE s(int) AS SELECT v FROM {table} WHERE id = $1")
        for warm in ("EXECUTE s(8)", "EXECUTE u(9)", "EXECUTE u(7)"):
            conn.execute(warm)
        with conn.transaction():
            before = conn.execute(WORK).fetchone()[0]
            conn.execute(statement)
            return int(conn.execute(WORK).fetchone()[0] - before)


def _one_rows(dsn, table, rows):
    """-> (what a one-row UPDATE reads, a one-row SELECT of a moved row, whether both were
    counted under the lock). The counts also depend on other sessions. A lookup reads more
    when it meets old versions of its row that some snapshot can still see, and an
    autovacuum of the table makes the plan again. So a second session holds a transaction
    older than the table, and a lock that keeps autovacuum away."""
    with psycopg.connect(dsn) as holder:
        holder.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        holder.execute("SELECT pg_current_xact_id()")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(INDEX_ONLY)
            conn.execute(f"CREATE TABLE {table} (id int PRIMARY KEY, v int) USING pgcolumnar")
            conn.execute(f"INSERT INTO {table} SELECT g, g FROM generate_series(1, {rows}) g")
            conn.execute(f"ANALYZE {table}")
        holder.execute(f"LOCK TABLE {table} IN SHARE UPDATE EXCLUSIVE MODE")
        update = _one_row(dsn, table, "EXECUTE u(2500)")
        select = _one_row(dsn, table, "EXECUTE s(7)")
        held = holder.execute("SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND granted "
                              "AND mode = 'ShareUpdateExclusiveLock' AND relation = %s::regclass", (table,)).fetchone()[0]
        holder.rollback()
    return update, select, "yes" if held == 1 else "no"


def _after_row(dsn, am):
    """An AFTER ROW trigger gets the new row by its address when the statement ends, and no
    row group holds it yet (#2675). -> (the row_group tuples an INSERT and an UPDATE of 300
    rows read, how many rows the trigger got and a sum of their values). The function runs
    no query, because the end of a query writes the buffer out."""
    t, reads, got = f"ugs_trg_{am}", [], []
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("""CREATE OR REPLACE FUNCTION ugs_sum() RETURNS trigger LANGUAGE plpgsql AS $$ DECLARE x text; BEGIN
            x := set_config('ugs.n', (current_setting('ugs.n')::int + 1)::text, false);
            x := set_config('ugs.v', (current_setting('ugs.v')::bigint + NEW.v
                    + CASE WHEN TG_OP = 'UPDATE' THEN 1000 * OLD.v ELSE 0 END)::text, false);
            RETURN NULL; END $$""")
        conn.execute(f"CREATE TABLE {t} (id int, v int) USING {am}")
        conn.execute(f"SET pgcolumnar.stripe_row_limit = {GROUP}")
        conn.execute(f"INSERT INTO {t} SELECT g, 1 FROM generate_series(1, {LARGE}) g")
        conn.execute(f"CREATE TRIGGER t AFTER INSERT OR UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION ugs_sum()")
        for sql in (f"INSERT INTO {t} SELECT 0, g FROM generate_series(1, 300) g",
                    f"UPDATE {t} SET v = v + 1 WHERE id = 0"):
            conn.execute("SET ugs.n = 0")
            conn.execute("SET ugs.v = 0")
            with conn.transaction():
                before = conn.execute(WORK).fetchone()[0]
                conn.execute(sql)
                reads.append(int(conn.execute(WORK).fetchone()[0] - before))
            got.append("{}/{}".format(*conn.execute(
                "SELECT current_setting('ugs.n'), current_setting('ugs.v')").fetchone()))
        if am == "pgcolumnar":
            reads.append(_six_partitions(conn))
        conn.execute(f"DROP TABLE {t}")
        conn.execute("DROP FUNCTION ugs_sum()")
    return reads, " ".join(got)


def _six_partitions(conn):
    """A backend keeps the row groups of the last 4 storages it fetched from. Rows that go
    to 6 partitions in turn find none of them kept, so each fetch starts from nothing. It
    must not read the list then either. -> the row_group tuples an INSERT of 300 rows read,
    or how many rows the trigger got."""
    conn.execute("CREATE TABLE ugs_six (p int, v int) PARTITION BY LIST (p)")
    for p in range(6):
        conn.execute(f"CREATE TABLE ugs_six_{p} PARTITION OF ugs_six FOR VALUES IN ({p}) USING pgcolumnar")
        for _ in range(20):
            conn.execute(f"INSERT INTO ugs_six_{p} SELECT {p}, g FROM generate_series(1, 10) g")
    conn.execute("CREATE TRIGGER t AFTER INSERT ON ugs_six FOR EACH ROW EXECUTE FUNCTION ugs_sum()")
    conn.execute("SET ugs.n = 0")
    conn.execute("SET ugs.v = 0")
    with conn.transaction():
        before = conn.execute(WORK).fetchone()[0]
        conn.execute("INSERT INTO ugs_six SELECT g % 6, g FROM generate_series(1, 300) g")
        read = int(conn.execute(WORK).fetchone()[0] - before)
    rows = conn.execute("SELECT current_setting('ugs.n')").fetchone()[0]
    conn.execute("DROP TABLE ugs_six")
    return read if rows == "300" else f"the trigger got {rows} rows"


def _round_partitions(dsn):
    """#2775. At SERIALIZABLE a lookup without a row group hint learns the storage's whole list
    first. A backend kept the hints of 4 storages, so rows that go to 6 partitions in turn
    found none. After an UPDATE that rolled back, each row also has an index entry of a row in
    no row group, and that must cost one read of the list. -> for each statement the rows it
    counted and the row_group tuples it read."""
    got = {}
    look = ("SELECT count(x.v) FROM ugs_key k, LATERAL "
            "(SELECT v FROM ugs_ser s WHERE s.p = k.p AND s.id = k.i OFFSET 0) x")
    upd = "UPDATE ugs_ser s SET v = v + 1 FROM ugs_key k WHERE s.p = k.p AND s.id = k.i"

    def session(statement, level="SERIALIZABLE", end="COMMIT"):
        with psycopg.connect(dsn, autocommit=True, prepare_threshold=None) as conn:
            conn.execute(INDEX_ONLY)
            conn.execute("SET enable_hashjoin = off")
            conn.execute("SET enable_mergejoin = off")
            conn.execute(f"BEGIN ISOLATION LEVEL {level}")
            before = conn.execute(WORK).fetchone()[0]
            rows = conn.execute(statement).fetchone()[0]
            read = int(conn.execute(WORK).fetchone()[0] - before)
            conn.execute(end)
        return rows, read

    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE ugs_ser (p int, id int, v int, PRIMARY KEY (p, id)) PARTITION BY LIST (p)")
        for p in range(6):
            conn.execute(f"CREATE TABLE ugs_ser_{p} PARTITION OF ugs_ser FOR VALUES IN ({p}) USING pgcolumnar")
            for i in range(1, 41):
                conn.execute(f"INSERT INTO ugs_ser VALUES ({p}, {i}, 0)")
        conn.execute("CREATE TABLE ugs_key AS SELECT p, i FROM generate_series(1, 40) i, "
                     "generate_series(0, 5) p ORDER BY i, p")
    counted = f"WITH u AS ({upd} RETURNING 1) SELECT count(*) FROM u"
    got["clean"] = session(look)
    session(counted, "READ COMMITTED", "ROLLBACK")
    got["rolled back"] = session(look)
    got["update"] = session(counted)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP TABLE ugs_ser, ugs_key")
    return got


def _old_snapshot(dsn, am):
    """An online rewrite gives each row a new index entry, in a row group that an older
    snapshot does not see (#2745). Each lookup that met one read the whole list again.
    OFFSET 0 keeps the lookup from stopping at the row's first entry. -> (the row groups
    rewritten, the row_group tuples that 200 lookups read, 'rows/sum' of their values)"""
    t, rewrote = f"ugs_old_{am}", None
    with psycopg.connect(dsn, autocommit=True) as conn, psycopg.connect(dsn, autocommit=True) as other:
        other.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        _limits(other)
        other.execute(f"INSERT INTO {t} SELECT g, 1 FROM generate_series(1, {LARGE}) g")
        other.execute(f"DELETE FROM {t} WHERE id % 1000 = 1")
        other.execute(f"ANALYZE {t}")
        for name in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            conn.execute(f"SET {name} = off")
        conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        conn.execute("SELECT count(*) FROM pg_am")
        if am == "pgcolumnar":
            rewrote = other.execute(f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0, 0)").fetchone()[0]
        other.execute(f"UPDATE {t} SET v = 5 WHERE id % 320 = 7")
        before = conn.execute(WORK).fetchone()[0]
        got = conn.execute("SELECT count(z.v) || '/' || sum(z.v) FROM generate_series(1, 200) g CROSS JOIN LATERAL "
                           f"(SELECT v FROM {t} WHERE id = g * 320 - 313 OFFSET 0) z").fetchone()[0]
        read = int(conn.execute(WORK).fetchone()[0] - before)
        conn.execute("COMMIT")
    return rewrote, read, got


def _two_parts(dsn, am):
    """Every table numbers its rows from 1, and each later row group starts at a multiple of 291.
    The first partition's new rows, from 2328, are in the write buffer while the second
    one's old rows are fetched. A statement finds the first eight groups one at a time. It
    needs the whole list for the ninth, which starts at row 2328 too. -> the rows
    of each partition, and how many are changed, or the error."""
    t = f"ugs_two_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (p int, id int, v int) PARTITION BY LIST (p)")
        for p in (1, 2):
            conn.execute(f"CREATE TABLE {t}_{p} PARTITION OF {t} FOR VALUES IN ({p}) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT 1, g, 0 FROM generate_series(1, 2327) g")
        for i in range(20):
            conn.execute(f"INSERT INTO {t} SELECT 2, {i} * 10 + k, 0 FROM generate_series(1, 10) k")
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            conn.execute(f"UPDATE {t} SET v = id")
        except psycopg.Error as exc:
            return exc.sqlstate
        got = conn.execute(f"SELECT count(*), count(*) FILTER (WHERE v = id) FROM {t} GROUP BY p ORDER BY p").fetchall()
        conn.execute(f"DROP TABLE {t}")
    return " ".join("{}/{}".format(*g) for g in got)


def _same_work(small, large):
    return "same" if small > 0 and small == large else f"16 groups: {small}, 64 groups: {large}"


def _hot_row(dsn):
    """One row updated many times (#2634). -> (the row_group tuples one more UPDATE
    reads after 21 of them, after 80, the row's value and the table's row count)."""
    one = "UPDATE ugs_hot SET v = v + 1 WHERE id = 5"
    cost = {}
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INDEX_ONLY)
        conn.execute("CREATE TABLE ugs_hot (id int PRIMARY KEY, v int) USING pgcolumnar")
        conn.execute("INSERT INTO ugs_hot SELECT g, 0 FROM generate_series(1, 1000) g")
        conn.execute("ANALYZE ugs_hot")
        conn.execute(f"PREPARE u AS {one}")
        conn.execute("BEGIN")
        for before, key in ((20, "few"), (58, "many")):
            for _ in range(before):
                conn.execute(one)
            conn.execute("EXECUTE u")
            at = conn.execute(WORK).fetchone()[0]
            conn.execute("EXECUTE u")
            cost[key] = int(conn.execute(WORK).fetchone()[0] - at)
        conn.execute("COMMIT")
        state = conn.execute("SELECT (SELECT v FROM ugs_hot WHERE id = 5) || ',' || count(*) FROM ugs_hot").fetchone()[0]
    return cost["few"], cost["many"], state


def _old_cursor(dsn, am):
    """-> (rows a lookup found, ids an older cursor returned). The cursor's scan starts
    after the lookup has read the range of the group the other session wrote."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INDEX_ONLY)
        conn.execute(f"CREATE TABLE ugs_cur_{am} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO ugs_cur_{am} SELECT g, g FROM generate_series(1, 3000) g")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(INDEX_ONLY)
        with conn.transaction(), psycopg.connect(dsn, autocommit=True) as other:
            conn.execute(f"DECLARE c CURSOR FOR SELECT id FROM ugs_cur_{am} WHERE id >= 2999 ORDER BY id")
            other.execute(f"INSERT INTO ugs_cur_{am} SELECT g, g FROM generate_series(3001, 3005) g")
            found = conn.execute(f"SELECT count(*) FROM ugs_cur_{am} WHERE id = 3003").fetchone()[0]
            ids = [r[0] for r in conn.execute("FETCH ALL c").fetchall()]
        conn.execute(f"DROP TABLE ugs_cur_{am}")
    return f"{found}|{ids}"


def _reused_storage_id(dsn):
    """DROP and CREATE EXTENSION start the storage ids again, so the session's ranges for
    the first table have the second table's id. Its groups are other sizes, and another
    session fills them, so nothing makes this one read the new list first."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE DATABASE ugs_reuse_py")
    ids = []
    with psycopg.connect(dsn, dbname="ugs_reuse_py", autocommit=True) as conn:
        conn.execute(INDEX_ONLY)
        conn.execute("CREATE EXTENSION pgcolumnar")
        conn.execute("CREATE TABLE a (id int PRIMARY KEY, v int) USING pgcolumnar")
        conn.execute("INSERT INTO a SELECT g, g FROM generate_series(1, 3000) g")
        conn.execute("SELECT v FROM a WHERE id = 1500")
        ids.append(conn.execute("SELECT pgcolumnar.get_storage_id('a')").fetchone()[0])
        conn.execute("DROP EXTENSION pgcolumnar CASCADE")
        conn.execute("CREATE EXTENSION pgcolumnar")
        conn.execute("CREATE TABLE b (id int PRIMARY KEY, v int) USING pgcolumnar")
        conn.execute("PREPARE s(int) AS SELECT v FROM b WHERE id = $1")
        conn.execute("EXECUTE s(60)")
        with psycopg.connect(dsn, dbname="ugs_reuse_py", autocommit=True) as other:
            other.execute("INSERT INTO b SELECT g, -g FROM generate_series(1, 50) g")
            other.execute("INSERT INTO b SELECT g, -g FROM generate_series(51, 3000) g")
        got = []
        for i in (60, 1500):
            try:
                got.append(conn.execute(f"EXECUTE s({i})").fetchall())
            except psycopg.Error as exc:
                got.append(exc.sqlstate)
        ids.append(conn.execute("SELECT pgcolumnar.get_storage_id('b')").fetchone()[0])
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP DATABASE ugs_reuse_py")
    return f"{'same id' if ids[0] == ids[1] else 'other id'}|{got}"


def _logcount(pgc_cluster, needle):
    return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count(needle)


def _steps(dsn, groups):
    """-> the lookup steps of a DELETE of every row of a table with 4 rows to a group. The
    writer counts them, and logs them at DEBUG2 when it writes the marks (#2664)."""
    said = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE ugs_many_{groups} (id int, v int) USING pgcolumnar")
        conn.execute(f"DO $$ BEGIN FOR i IN 0..{groups} - 1 LOOP INSERT INTO ugs_many_{groups} "
                     "SELECT i * 4 + k, 0 FROM generate_series(1, 4) k; END LOOP; END $$")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.add_notice_handler(lambda d: said.append(d.message_primary or ""))
        conn.execute("SET client_min_messages = debug2")
        conn.execute(f"DELETE FROM ugs_many_{groups}")
    got = re.findall(rf"delete marks in {groups} row groups, (\d+) lookup steps", "\n".join(said))
    return int(got[0]) if len(got) == 1 else f"{len(got)} lines"


def _own_mark_steps(dsn, n, rows=1):
    """-> the lookup steps of n DELETEs of `rows` rows each, in one transaction. Before a
    write marks a row, it asks whether this transaction marked it already (#2676, #2684)."""
    said, t = [], f"ugs_one_{n}_{rows}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int, v int) USING pgcolumnar")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, {n * rows}) g")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.add_notice_handler(lambda d: said.append(d.message_primary or ""))
        conn.execute("SET client_min_messages = debug2")
        conn.execute(f"DO $$ BEGIN FOR i IN 1..{n} LOOP DELETE FROM {t} "
                     f"WHERE id > (i - 1) * {rows} AND id <= i * {rows}; END LOOP; END $$")
    got = re.findall(r"delete marks in 1 row groups, (\d+) lookup steps", "\n".join(said))
    return sum(map(int, got)) if len(got) == n else f"{len(got)} lines"


def _loop_steps(dsn, n, own=False):
    """-> the lookup steps of a loop that reads n rows by index and writes each to another
    table. For each row that it reads, it asks whether a later command of this transaction
    wrote it. That was a walk over an entry for each write, to any table (#2711). With
    `own`, the transaction itself wrote the n rows first, one by one."""
    said = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS ugs_from, ugs_to")
        conn.execute("CREATE TABLE ugs_from (id int PRIMARY KEY, v int) USING pgcolumnar")
        conn.execute("CREATE TABLE ugs_to (id int, v int) USING pgcolumnar")
        if not own:
            conn.execute(f"INSERT INTO ugs_from SELECT g, 0 FROM generate_series(1, {n}) g")
    first = f"FOR i IN 1..{n} LOOP INSERT INTO ugs_from VALUES (i, 0); END LOOP;" if own else ""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.add_notice_handler(lambda d: said.append(d.message_primary or ""))
        for guc in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            conn.execute(f"SET {guc} = off")
        conn.execute("SET client_min_messages = debug2")
        conn.execute(f"""DO $$ DECLARE r record; n int := 0; BEGIN {first}
            FOR r IN SELECT id, v FROM ugs_from WHERE id <= {n} ORDER BY id LOOP
                INSERT INTO ugs_to VALUES (r.id, r.v); n := n + 1; END LOOP;
            DELETE FROM ugs_from WHERE id = 1; RAISE NOTICE 'rows %', n; END $$""")
        conn.execute("SET client_min_messages = notice")
        conn.execute("DROP TABLE ugs_from, ugs_to")
    got = re.findall(r"delete marks in 1 row groups, (\d+) lookup steps", "\n".join(said))
    return int(got[0]) if len(got) == 1 and f"rows {n}" in said else f"{len(got)} lines"


def _row_runs(dsn, am):
    """-> "rows/sum" that three cursors see by the index and three by a scan, or the error. The
    rows of one write are found by their row numbers (#2711). An INSERT whose function writes
    the same table in a block takes its numbers first, and is written out last."""
    t = f"ugs_rr_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 50) g")
        conn.execute(f"""CREATE FUNCTION {t}(i int) RETURNS int LANGUAGE plpgsql VOLATILE AS $$ BEGIN
            BEGIN INSERT INTO {t} VALUES (1000 + i, 0); EXCEPTION WHEN unique_violation THEN NULL; END;
            BEGIN INSERT INTO {t} VALUES (2000 + i, 0); RAISE division_by_zero;
                EXCEPTION WHEN division_by_zero THEN NULL; END;
            RETURN i; END $$""")
        got = []
        try:
            with conn.transaction():
                for k in (1, 2, 3):
                    for guc, v in (("enable_seqscan", "off"), ("enable_bitmapscan", "off"), ("enable_indexscan", "on"),
                                   ("pgcolumnar.enable_custom_scan", "off")):
                        conn.execute(f"SET LOCAL {guc} = {v}")
                    conn.execute(f"DECLARE i{k} CURSOR FOR SELECT id, v FROM {t} WHERE id > 0 ORDER BY id")
                    for guc, v in (("enable_seqscan", "on"), ("enable_indexscan", "off"),
                                   ("pgcolumnar.enable_custom_scan", "on")):
                        conn.execute(f"SET LOCAL {guc} = {v}")
                    conn.execute(f"DECLARE s{k} CURSOR FOR SELECT id, v FROM {t}")
                    conn.execute(f"INSERT INTO {t} SELECT {t}(100 * {k} + g) + 5000, 0 "
                                 f"FROM generate_series(1, 5 * {k}) g")
                for c in ("i1", "i2", "i3", "s1", "s2", "s3"):
                    ids = [r[0] for r in conn.execute(f"FETCH ALL FROM {c}").fetchall()]
                    got.append(f"{len(ids)}/{sum(ids)}")
        except psycopg.Error as e:
            return f"{e.sqlstate} {e}"
        conn.execute(f"DROP TABLE {t}")
        conn.execute(f"DROP FUNCTION {t}(int)")
    return " ".join(got)


def _run_reuse(dsn, am):
    """-> the rows that a cursor sees, opened after a TRUNCATE and before an INSERT, and those
    that are there, or the error. The table is new in its transaction, so TRUNCATE empties it
    in place: its storage stays, and its row numbers start again."""
    t = f"ugs_ru_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            with conn.transaction(force_rollback=True):
                conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
                conn.execute(f"DO $$ BEGIN FOR i IN 1..10 LOOP INSERT INTO {t} VALUES (i, 0); END LOOP; END $$")
                # past half of the row numbers a TRUNCATE in place starts them again at 1 (#2714)
                if am != "heap":
                    conn.execute(f"SELECT pgcolumnar.reserve_row_numbers_test('{t}', 624917741424)")
                conn.execute(f"TRUNCATE {t}")
                for guc in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
                    conn.execute(f"SET LOCAL {guc} = off")
                conn.execute(f"DECLARE c CURSOR FOR SELECT id FROM {t} WHERE id > 0 ORDER BY id")
                conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 10) g")
                seen = len(conn.execute("FETCH ALL FROM c").fetchall())
                return f"{seen}/{conn.execute(f'SELECT count(*) FROM {t}').fetchone()[0]}"
        except psycopg.Error as e:
            return f"{e.sqlstate} {e}"


def _index_cursor(dsn, am):
    """A DELETE of 100 rows and one of a single row are remembered in different ways. An
    index fetch by a cursor that is older than both must still find their rows. The next
    transaction must start with neither of them. -> the rows that the cursor sees, those
    then deleted, and those deleted after the commit, or the error."""
    t = f"ugs_oc_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 400) g")
        for s in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            conn.execute(f"SET {s} = off")
        try:
            with conn.transaction():
                conn.execute(f"DECLARE c CURSOR FOR SELECT id, v FROM {t} WHERE id > 0 ORDER BY id")
                conn.execute(f"DELETE FROM {t} WHERE id <= 100")
                conn.execute(f"DELETE FROM {t} WHERE id = 150")
                with conn.transaction(force_rollback=True):
                    conn.execute(f"DELETE FROM {t} WHERE id BETWEEN 201 AND 300")
                    conn.execute(f"DELETE FROM {t} WHERE id = 350")
                seen = len(conn.execute("FETCH ALL FROM c").fetchall())
                conn.execute("CLOSE c")
                got = conn.execute(f"DELETE FROM {t}").rowcount
            conn.execute(f"INSERT INTO {t} VALUES (1, 0)")
            after = conn.execute(f"DELETE FROM {t} WHERE id = 1").rowcount
        except psycopg.Error as exc:
            return exc.sqlstate
        conn.execute(f"DROP TABLE {t}")
    return f"{seen}/{got}/{after}"


def _wide_deletes(dsn, am):
    """-> "rows an older cursor sees/rows of two wide DELETEs/rows of another table's DELETE", or
    the error. A large write is found by the 1,024 row numbers around each row (#2684), so one
    DELETE is wide and dense and one wide and sparse. Both tables number their rows alike."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        for t in ("a", "b"):
            conn.execute(f"CREATE TABLE ugs_w{t}_{am} (id int PRIMARY KEY) USING {am}")
            conn.execute(f"INSERT INTO ugs_w{t}_{am} SELECT generate_series(1, 8000)")
        for guc in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            conn.execute(f"SET {guc} = off")
        try:
            with conn.transaction():
                conn.execute(f"DECLARE c CURSOR FOR SELECT id FROM ugs_wa_{am} WHERE id > 0 ORDER BY id")
                dense = conn.execute(f"DELETE FROM ugs_wa_{am} WHERE id <= 3000").rowcount
                sparse = conn.execute(f"DELETE FROM ugs_wa_{am} WHERE id > 3000 AND id % 40 = 0").rowcount
                seen = len(conn.execute("FETCH ALL FROM c").fetchall())
                other = conn.execute(f"DELETE FROM ugs_wb_{am} WHERE id > 0").rowcount
        except psycopg.Error as e:
            return f"{e.sqlstate} {e}"
    return f"{seen}/{dense}/{sparse}/{other}"


def _block_steps(dsn, n):
    """-> the lookup steps of n one-row DELETEs, each in an EXCEPTION block. A block is a
    subtransaction with buffers of its own, which pass to the parent, empty. They stayed, and
    every later row walked them all (#2690)."""
    said, t = [], f"ugs_blk_{n}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int, v int) USING pgcolumnar")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, {n}) g")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.add_notice_handler(lambda d: said.append(d.message_primary or ""))
        conn.execute("SET client_min_messages = debug2")
        conn.execute(f"DO $$ BEGIN FOR i IN 1..{n} LOOP BEGIN DELETE FROM {t} WHERE id = i; "
                     "EXCEPTION WHEN division_by_zero THEN NULL; END; END LOOP; END $$")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP TABLE {t}")  # left here, the daemon of a later test in this cluster works on it first
    got = re.findall(r"delete marks in 1 row groups, (\d+) lookup steps", "\n".join(said))
    return sum(map(int, got)) if len(got) == n else f"{len(got)} lines"


def _block_contexts(dsn):
    """-> the backend's columnar memory contexts after 20 one-row INSERTs, each in a block,
    and after 200. With a projection each block kept 2.3 MB until the transaction ended."""
    got = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE ugs_blkp (id int, v int) USING pgcolumnar")
        conn.execute("SELECT pgcolumnar.add_projection('ugs_blkp', 'p1', ARRAY['v', 'id'], ARRAY['v'])")
        for n in (1, 20, 200):  # the first makes what a session keeps once
            with conn.transaction():
                conn.execute(f"DO $$ BEGIN FOR i IN 1..{n} LOOP BEGIN INSERT INTO ugs_blkp VALUES ({n} * 1000 + i, i); "
                             "EXCEPTION WHEN division_by_zero THEN NULL; END; END LOOP; END $$")
                got.append(conn.execute("SELECT count(*) FROM pg_backend_memory_contexts "
                                        "WHERE name LIKE 'columnar%'").fetchone()[0])
        conn.execute("DROP TABLE ugs_blkp")
    return got[1:]


def _buffer_bytes(dsn):
    """#2699 -> for each kind of round, the bytes in write buffers after 20 rounds and after
    100, in one transaction. 200 failed blocks held 476 MB with a projection. 40 columns and
    a sketch are there because those parts were kept even when the block committed."""
    ins = "INSERT INTO ugs_buf (id, v) VALUES (i, i);"
    alter = "EXECUTE 'ALTER TABLE ugs_buf ALTER {} TYPE ' || CASE i % 2 WHEN 0 THEN '{}' ELSE '{}' END;"
    bodies = {
        "commits": f"BEGIN {ins} EXCEPTION WHEN division_by_zero THEN NULL; END;",
        "fails": f"BEGIN {ins} RAISE division_by_zero; EXCEPTION WHEN division_by_zero THEN NULL; END;",
        "truncate": f"TRUNCATE ugs_buf; {ins}",
        "alter": ins + alter.format("c1", "text", "varchar"),
        "rewrite": ins + alter.format("v", "int", "bigint"),
    }
    got = {}
    with psycopg.connect(dsn, autocommit=True) as conn:
        cols = ", ".join(f"c{i} text" for i in range(1, 41))
        conn.execute(f"CREATE TABLE ugs_buf (id int, v int, {cols}) USING pgcolumnar")
        conn.execute("SELECT pgcolumnar.set_options('ugs_buf', sketch_columns => '{v}')")
        conn.execute("SELECT pgcolumnar.add_projection('ugs_buf', 'p1', ARRAY['v', 'id'], ARRAY['v'])")
        for kind, body in bodies.items():
            got[kind] = []
            for n in (20, 100):
                with conn.transaction(force_rollback=True):
                    conn.execute(f"DO $$ BEGIN FOR i IN 1..{n} LOOP {body} END LOOP; END $$")
                    got[kind].append(int(conn.execute(
                        "SELECT sum(total_bytes) FROM pg_backend_memory_contexts "
                        "WHERE name ~ '^columnar (write|stripe|proj)'").fetchone()[0]))
        conn.execute("DROP TABLE ugs_buf")
    return got


def _block_rows(dsn, am):
    """-> count, sum of ids and sum of values, and that sum by the projection's column, after
    90 rounds of blocks that commit, fail and nest."""
    t = f"ugs_br_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        if am == "pgcolumnar":
            conn.execute(f"SELECT pgcolumnar.add_projection('{t}', 'p1', ARRAY['v'], ARRAY['v'])")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 300) g")
        conn.execute(f"""DO $$ BEGIN FOR i IN 1..90 LOOP
            BEGIN
                INSERT INTO {t} VALUES (1000 + i, i);
                BEGIN
                    DELETE FROM {t} WHERE id = i; INSERT INTO {t} VALUES (2000 + i, i);
                    IF i % 3 = 0 THEN PERFORM 1 / 0; END IF;
                EXCEPTION WHEN division_by_zero THEN NULL; END;
                UPDATE {t} SET v = v + 1 WHERE id IN (i, 1000 + i, 2000 + i);
                IF i % 5 = 0 THEN PERFORM 1 / 0; END IF;
            EXCEPTION WHEN division_by_zero THEN NULL; END;
            INSERT INTO {t} VALUES (3000 + i, i);
        END LOOP; END $$""")
        got = conn.execute(f"SELECT count(*), sum(id), sum(v), (SELECT sum(v) FROM {t} WHERE v > 0) FROM {t}").fetchone()
        conn.execute(f"DROP TABLE {t}")
    return "/".join(map(str, got))


def _block_undo(dsn, am):
    """-> the rows an index read sees, later in the transaction, after three DELETEs in a
    block that committed inside a block that failed."""
    t = f"ugs_bu_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
        for guc in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            conn.execute(f"SET {guc} = off")
        with conn.transaction():
            conn.execute(f"""DO $$ BEGIN
                BEGIN
                    BEGIN DELETE FROM {t} WHERE id = 1; DELETE FROM {t} WHERE id = 2; DELETE FROM {t} WHERE id = 3;
                    EXCEPTION WHEN division_by_zero THEN NULL; END;
                    PERFORM 1 / 0;
                EXCEPTION WHEN division_by_zero THEN NULL; END;
            END $$""")
            got = conn.execute(f"SELECT count(*) FROM (SELECT id FROM {t} WHERE id BETWEEN 1 AND 700 "
                               "ORDER BY id) s").fetchone()[0]
        conn.execute(f"DROP TABLE {t}")
    return got


def _group_locks(dsn):
    """-> the row-group locks (class 101) a transaction holds after 40 UPDATEs of one row,
    after a DELETE over 5 groups it inserted itself, and after one over 5 older groups. No one
    else can see a group that the transaction wrote, so it needs no lock (#2694)."""
    got = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE TABLE ugs_gl (id int, v int) USING pgcolumnar")
        conn.execute("SELECT pgcolumnar.set_options('ugs_gl', stripe_row_limit => 1000)")
        conn.execute("INSERT INTO ugs_gl SELECT g, 0 FROM generate_series(1, 5000) g")
        for sql in (["UPDATE ugs_gl SET v = v + 1 WHERE id = 7"] * 40,
                    ["INSERT INTO ugs_gl SELECT g, 1 FROM generate_series(10001, 13000) g", "SAVEPOINT s",
                     "INSERT INTO ugs_gl SELECT g, 1 FROM generate_series(13001, 15000) g", "RELEASE s",
                     "DELETE FROM ugs_gl WHERE id > 10000"],
                    ["DELETE FROM ugs_gl WHERE id % 1000 = 500 AND id <= 5000"]):
            with conn.transaction():
                for s in sql:
                    conn.execute(s)
                got.append(conn.execute("SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() "
                                        "AND locktype = 'advisory' AND objsubid = 101").fetchone()[0])
        conn.execute("DROP TABLE ugs_gl")
    return got


def _own_function(dsn, am):
    """The UPDATE meets row 1 first. Its function deletes rows that the UPDATE comes to
    later. -> what the UPDATE gives after each of the two DELETEs."""
    out, t = [], f"ugs_of_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        for what in ("BETWEEN 2 AND 101", "= 2"):
            conn.execute(f"DROP TABLE IF EXISTS {t}")
            conn.execute(f"CREATE TABLE {t} (id int, v int) USING {am}")
            conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 200) g")
            conn.execute(f"CREATE OR REPLACE FUNCTION {t}(i int) RETURNS int LANGUAGE plpgsql VOLATILE AS $$ BEGIN "
                         f"IF i = 1 THEN DELETE FROM {t} WHERE id {what}; END IF; RETURN i; END $$")
            try:
                out.append(conn.execute(f"UPDATE {t} SET v = {t}(id)").statusmessage)
            except psycopg.Error as exc:
                out.append(exc.sqlstate)
        conn.execute(f"DROP TABLE {t}")
        conn.execute(f"DROP FUNCTION {t}(int)")
    return " ".join(out)


def _reverse(dsn, am):
    """-> rows, sum of v, ids after an UPDATE that meets the rows from the last row group to
    the first, and then all of them again. The marks are kept in row order whatever order
    the rows arrive in, so the second time each row must be found marked. Six groups, because
    a statement keeps the first eight it needs one at a time, each put in its place too."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE ugs_rev_{am} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"DO $$ BEGIN FOR i IN 0..5 LOOP INSERT INTO ugs_rev_{am} "
                     "SELECT i * 4 + k, 0 FROM generate_series(1, 4) k; END LOOP; END $$")
        for s in ("enable_hashjoin", "enable_mergejoin", "enable_material"):
            conn.execute(f"SET {s} = off")
        try:
            conn.execute(f"UPDATE ugs_rev_{am} SET v = v + 1 FROM (SELECT g FROM generate_series(1, 2) k, "
                         "generate_series(24, 1, -1) g ORDER BY k, g DESC) s WHERE id = s.g")
        except psycopg.Error as exc:
            return f"ERROR {exc.sqlstate}"
        return conn.execute(f"SELECT count(*) || ' rows, sum ' || sum(v) || ', ' || count(DISTINCT id) || ' ids' "
                            f"FROM ugs_rev_{am}").fetchone()[0]


@pytest.fixture(scope="module")
def ugs(pgc_cluster):
    dsn = pgc_cluster.dsn()
    crashes = _logcount(pgc_cluster, "terminated by signal")
    r = {}
    _build(dsn, "ugs_p_s", SMALL)
    _build(dsn, "ugs_p_l", LARGE)
    r["groups"] = "|".join(
        str(_one(dsn, f"SELECT count(*) FROM pgcolumnar.row_group "
                      f"WHERE storage_id = pgcolumnar.get_storage_id('{t}')"))
        for t in ("ugs_p_s", "ugs_p_l"))
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("CREATE OR REPLACE FUNCTION ugs_noop() RETURNS trigger LANGUAGE plpgsql "
                     "AS $$BEGIN RETURN NULL; END$$")
    for name, (sql, setup) in ARMS.items():
        for size, rows in (("s", SMALL), ("l", LARGE)):
            t = f"ugs_{name}_{size}"
            _build(dsn, t, rows)
            if setup:
                with psycopg.connect(dsn, autocommit=True) as conn:
                    conn.execute(setup.format(t=t))
            r[(name, size)] = _work(dsn, sql.format(t=t))

    def answers(name):
        return "|".join(
            _one(dsn, f"SELECT count(*) || ',' || count(*) FILTER (WHERE s = 'z') FROM ugs_{name}_{size}")
            for size in ("s", "l"))

    r["ans_update"] = answers("update")
    r["ans_trigger"] = answers("trigger")
    r["ans_deletes"] = answers("returning") + "|" + answers("delete")
    r["ids"] = _one(dsn, "SELECT count(DISTINCT id) || ',' || min(id) || ',' || max(id) FROM ugs_update_l")
    with psycopg.connect(dsn, autocommit=True) as conn:
        for st in PART_SETUP:
            conn.execute(st)
        r["part_premise"] = conn.execute(PART_PREMISE).fetchone()[0]
        r["part_before"] = conn.execute(PART_ROWS).fetchone()[0]
        conn.execute(f"SET pgcolumnar.stripe_row_limit = {GROUP}")
        try:
            conn.execute("UPDATE ugs_part SET s = 'z'")
        except psycopg.Error as exc:
            r["part_error"] = exc.sqlstate
        r["part_after"] = conn.execute(PART_ROWS).fetchone()[0]
    for size, rows in (("s", SMALL), ("l", LARGE)):
        r[("hint_update", size)], r[("hint_select", size)], r[("held", size)] = _one_rows(dsn, f"ugs_hint_{size}", rows)
    r["hot"] = _hot_row(dsn)
    for am in ("heap", "pgcolumnar"):
        r[f"cursor {am}"] = _old_cursor(dsn, am)
    r["reuse"] = _reused_storage_id(dsn)
    r["steps 256"], r["steps 1024"] = _steps(dsn, 256), _steps(dsn, 1024)
    r["reverse"] = {am: _reverse(dsn, am) for am in ("heap", "pgcolumnar")}
    r["round"] = _round_partitions(dsn)
    r["after row"] = {am: _after_row(dsn, am) for am in ("heap", "pgcolumnar")}
    r["old snapshot"] = {am: _old_snapshot(dsn, am) for am in ("heap", "pgcolumnar")}
    r["two parts"] = {am: _two_parts(dsn, am) for am in ("heap", "pgcolumnar")}
    r["one row 200"], r["one row 800"] = _own_mark_steps(dsn, 200), _own_mark_steps(dsn, 800)
    r["large 40"], r["large 160"] = _own_mark_steps(dsn, 40, 100), _own_mark_steps(dsn, 160, 100)
    r["loop"] = [_loop_steps(dsn, n) for n in (400, 1600)]
    r["loop own"] = [_loop_steps(dsn, n, own=True) for n in (400, 1600)]
    r["run reuse"] = {am: _run_reuse(dsn, am) for am in ("heap", "pgcolumnar")}
    r["row runs"] = {am: _row_runs(dsn, am) for am in ("heap", "pgcolumnar")}
    r["index cursor"] = {am: _index_cursor(dsn, am) for am in ("heap", "pgcolumnar")}
    r["wide"] = {am: _wide_deletes(dsn, am) for am in ("heap", "pgcolumnar")}
    r["own function"] = {am: _own_function(dsn, am) for am in ("heap", "pgcolumnar")}
    r["block 100"], r["block 400"] = _block_steps(dsn, 100), _block_steps(dsn, 400)
    r["block contexts"] = _block_contexts(dsn)
    r["buffer bytes"] = _buffer_bytes(dsn)
    r["group locks"] = _group_locks(dsn)
    r["block undo"] = {am: _block_undo(dsn, am) for am in ("heap", "pgcolumnar")}
    r["block rows"] = {am: _block_rows(dsn, am) for am in ("heap", "pgcolumnar")}
    r["crashes"] = _logcount(pgc_cluster, "terminated by signal") - crashes
    yield r
    with psycopg.connect(dsn, autocommit=True) as conn:
        for name in ["p", *ARMS]:
            for size in ("s", "l"):
                conn.execute(f"DROP TABLE IF EXISTS ugs_{name}_{size}")
        conn.execute("DROP FUNCTION IF EXISTS ugs_noop()")
        conn.execute("DROP TABLE IF EXISTS ugs_part, ugs_hint_s, ugs_hint_l, ugs_hot")
        # and every table an arm left: the daemon of a later test here works on them first (#2705)
        for (t,) in conn.execute("SELECT oid::regclass::text FROM pg_class WHERE relkind IN ('r', 'p') "
                                 "AND NOT relispartition AND relname LIKE 'ugs\\_%'").fetchall():
            conn.execute(f"DROP TABLE {t}")


def test_the_fixture_has_the_intended_row_groups(ugs, expect):
    expect.text(ugs["groups"], f"{SMALL // GROUP}|{LARGE // GROUP}",
                "premise: the small table has 16 row groups and the large one 64")


def test_update_reads_the_row_group_catalog_linearly(ugs, expect):
    expect.text(_ratio(ugs[("update", "l")], ugs[("update", "s")], BOUND), "within",
                "UPDATE reads the row-group catalog in proportion to its rows, not rows times groups")


def test_delete_returning_reads_the_row_group_catalog_linearly(ugs, expect):
    expect.text(_ratio(ugs[("returning", "l")], ugs[("returning", "s")], BOUND), "within",
                "DELETE ... RETURNING reads the row-group catalog in proportion to its rows")


def test_update_under_a_row_trigger_reads_the_row_group_catalog_linearly(ugs, expect):
    expect.text(_ratio(ugs[("trigger", "l")], ugs[("trigger", "s")], BOUND), "within",
                "UPDATE under an AFTER ROW trigger reads the row-group catalog in proportion to its rows")


def test_delete_control_reads_the_row_group_catalog_linearly(ugs, expect):
    expect.text(_ratio(ugs[("delete", "l")], ugs[("delete", "s")], BOUND), "within",
                "control: DELETE reads the row-group catalog in proportion to its rows")


def test_update_changed_every_row(ugs, expect):
    expect.text(ugs["ans_update"], f"{SMALL},{SMALL}|{LARGE},{LARGE}",
                "UPDATE changed every row and kept the row count")


def test_update_under_the_trigger_changed_every_row(ugs, expect):
    expect.text(ugs["ans_trigger"], f"{SMALL},{SMALL}|{LARGE},{LARGE}",
                "UPDATE under the trigger changed every row and kept the row count")


def test_the_deletes_left_no_row(ugs, expect):
    expect.text(ugs["ans_deletes"], "0,0|0,0|0,0|0,0", "DELETE ... RETURNING and DELETE left no row")


def test_update_kept_the_original_ids(ugs, expect):
    expect.text(ugs["ids"], f"{LARGE},1,{LARGE}", "after UPDATE, the ids are the original ones")


def test_the_partitions_number_their_rows_alike(ugs, expect):
    expect.text(ugs["part_premise"], "1-3000:2 1-3000:3",
                "premise: the two partitions number their rows alike, in 3 and 2 groups")


def test_update_across_two_partitions_keeps_each_rows_values(ugs, expect):
    expect.text(ugs["part_after"], ugs["part_before"].split("|")[0] + "|6000",
                "UPDATE across two columnar partitions keeps every row's id, tag and partition")


def test_one_row_counts_are_held(ugs, expect):
    expect.text(f"{ugs[('held', 's')]} {ugs[('held', 'l')]}", "yes yes",
                "premise: a second session held an old transaction and a lock on the table while the one-row statements were counted")


def test_one_row_update_does_not_read_the_list(ugs, expect):
    expect.text(_same_work(ugs[("hint_update", "s")], ugs[("hint_update", "l")]), "same",
                "a prepared one-row UPDATE by key reads as many row-group catalog rows with 64 groups as with 16")


def test_one_row_select_of_a_moved_row_does_not_read_the_list(ugs, expect):
    expect.text(_same_work(ugs[("hint_select", "s")], ugs[("hint_select", "l")]), "same",
                "a prepared one-row SELECT of a row this session just moved reads as many row-group catalog rows with 64 groups as with 16")


def test_an_update_of_a_row_updated_many_times(ugs, expect):
    few, many, _state = ugs["hot"]
    print(f"-- one more UPDATE of one row reads {few} row_group tuples after 21 of them, {many} after 80")
    expect.text(_ratio(many, few, BOUND), "within",
                "one more UPDATE of a row updated 80 times reads row-group catalog rows in proportion to the old versions")


def test_many_updates_of_one_row_are_all_counted(ugs, expect):
    expect.text(ugs["hot"][2], "82,1000", "82 UPDATEs of one row are all counted, and the table keeps its rows")


def test_an_older_cursor_heap(ugs, expect):
    expect.text(ugs["cursor heap"], "1|[2999, 3000]",
                "heap control: a cursor opened before another session's INSERT does not return its rows, though a later lookup found their group")


def test_an_older_cursor_does_not_see_the_new_group(ugs, expect):
    expect.text(ugs["cursor pgcolumnar"], "1|[2999, 3000]",
                "a cursor opened before another session's INSERT does not return its rows, though a later lookup found their group")


def test_a_storage_id_given_out_again(ugs, expect):
    expect.text(ugs["reuse"], "same id|[[(-60,)], [(-1500,)]]",
                "a new table with a dropped table's storage id is read by its own row groups")


def test_a_delete_over_many_small_groups(ugs, expect):
    few, many = ugs["steps 256"], ugs["steps 1024"]
    print(f"-- a DELETE of 256 small row groups takes {few} lookup steps, of 1024 {many}")
    expect.text(_ratio(many, few, BOUND), "within",
                "a DELETE over 1024 small row groups finds its rows' groups in steps proportional to the rows, not rows times groups")


def test_rows_met_in_reverse_order_heap(ugs, expect):
    expect.text(ugs["reverse"]["heap"], "24 rows, sum 24, 24 ids",
                "heap control: an UPDATE that meets each row twice, in the reverse order of the row groups, changes it once")


def test_rows_met_in_reverse_order(ugs, expect):
    expect.text(ugs["reverse"]["pgcolumnar"], "24 rows, sum 24, 24 ids",
                "an UPDATE that meets each row twice, in the reverse order of the row groups, changes it once")


def test_no_backend_crashed_in_the_scaling_scenarios(ugs, expect):
    expect.num(ugs["crashes"], 0, "no backend terminated by signal during the scenarios")


def test_after_row_trigger_reads(ugs, expect):
    ins, upd = ugs["after row"]["pgcolumnar"][0][:2]
    expect.text("yes" if ins < 300 and upd < 300 else f"no ({ins}, {upd})", "yes",
                "under an AFTER ROW trigger, an INSERT and an UPDATE of 300 rows each read fewer than 300 row-group catalog rows with 64 groups")


def test_after_row_trigger_values_heap(ugs, expect):
    expect.text(ugs["after row"]["heap"][1], "300/45150 300/45195450",
                "heap control: an AFTER ROW trigger gets the old and new values of the 300 rows that an INSERT and an UPDATE wrote")


def test_after_row_trigger_values(ugs, expect):
    expect.text(ugs["after row"]["pgcolumnar"][1], "300/45150 300/45195450",
                "an AFTER ROW trigger gets the old and new values of the 300 rows that an INSERT and an UPDATE wrote")


def test_lookups_under_a_snapshot_older_than_a_rewrite(ugs, expect):
    rewrote, read, _ = ugs["old snapshot"]["pgcolumnar"]
    expect.text("yes" if rewrote == 64 and 0 < read < 600 else f"no ({rewrote}, {read})", "yes",
                "a transaction older than compact_rewrite reads fewer than 600 row-group catalog rows for 200 lookups by key with 64 groups")


def test_values_under_an_older_snapshot_heap(ugs, expect):
    expect.text(ugs["old snapshot"]["heap"][2], "200/200",
                "heap control: a transaction reads the old values of 200 rows by key that another session updated since")


def test_values_under_a_snapshot_older_than_a_rewrite(ugs, expect):
    expect.text(ugs["old snapshot"]["pgcolumnar"][2], "200/200",
                "a transaction older than compact_rewrite reads the old values of 200 rows by key that another session updated since")


def test_two_partitions_heap(ugs, expect):
    expect.text(ugs["two parts"]["heap"], "2327/2327 200/200",
                "heap control: an UPDATE of two partitions changes every row, while the first one's new rows have row numbers of the second one's old rows")


def test_two_partitions(ugs, expect):
    expect.text(ugs["two parts"]["pgcolumnar"], "2327/2327 200/200",
                "an UPDATE of two partitions changes every row, while the first one's new rows have row numbers of the second one's old rows")


def test_one_row_deletes_in_one_transaction(ugs, expect):
    few, many = ugs["one row 200"], ugs["one row 800"]
    print(f"-- 200 one-row DELETEs in one transaction take {few} lookup steps, 800 take {many}")
    expect.text(_ratio(many, few, BOUND), "within",
                "800 one-row DELETEs in one transaction look for their own earlier marks in steps proportional to their number")


def test_large_deletes_in_one_transaction(ugs, expect):
    # a DELETE of more than 64 rows is not in the hash of single rows (#2684)
    few, many = ugs["large 40"], ugs["large 160"]
    print(f"-- 40 DELETEs of 100 rows in one transaction take {few} lookup steps, 160 take {many}")
    expect.text(_ratio(many, few, BOUND), "within",
                "160 DELETEs of 100 rows in one transaction look for their own earlier marks in steps proportional to their number")


def test_a_loop_that_writes_to_another_table(ugs, expect):
    few, many = ugs["loop"]
    print(f"-- a loop that reads 400 rows by index and writes them to another table takes {few} lookup steps, 1600 rows {many}")
    expect.text(_ratio(many, few, BOUND), "within",
                "a loop that reads 1600 rows by index and writes each to another table "
                "looks for its own writes in steps proportional to the rows")


def test_a_loop_over_rows_of_its_own_transaction(ugs, expect):
    few, many = ugs["loop own"]
    print(f"-- a loop that reads 400 rows that its transaction wrote one by one takes {few} lookup steps, 1600 rows {many}")
    expect.text(_ratio(many, few, BOUND), "within",
                "a loop that reads by index 1600 rows that its transaction wrote one by"
                " one, and writes each to another table, looks for them in steps proportional to the rows")


def test_cursors_between_writes_out_of_order_heap(ugs, expect):
    expect.text(ugs["row runs"]["heap"], "50/1275 60/32305 80/96415 50/1275 60/32305 80/96415",
                "heap control: cursors opened between INSERTs whose function writes the"
                " same table in blocks see their rows by the index and by a scan")


def test_cursors_between_writes_out_of_order(ugs, expect):
    expect.text(ugs["row runs"]["pgcolumnar"], "50/1275 60/32305 80/96415 50/1275 60/32305 80/96415",
                "cursors opened between INSERTs whose function writes the same table in"
                " blocks see their rows by the index and by a scan")


def test_cursor_after_truncate_in_place_heap(ugs, expect):
    expect.text(ugs["run reuse"]["heap"], "0/10",
                "heap control: a cursor opened after TRUNCATE emptied a new table in pl"
                "ace, and before an INSERT, sees no row")


def test_cursor_after_truncate_in_place(ugs, expect):
    expect.text(ugs["run reuse"]["pgcolumnar"], "0/10",
                "a cursor opened after TRUNCATE emptied a new table in place, and befor"
                "e an INSERT, sees no row")


def test_index_cursor_older_than_the_deletes_heap(ugs, expect):
    expect.text(ugs["index cursor"]["heap"], "400/299/1",
                "heap control: an index cursor older than a transaction's large and one-row DELETEs sees their rows, after a savepoint undid two more, and the next transaction starts afresh")


def test_index_cursor_older_than_the_deletes(ugs, expect):
    expect.text(ugs["index cursor"]["pgcolumnar"], "400/299/1",
                "an index cursor older than a transaction's large and one-row DELETEs sees their rows, after a savepoint undid two more, and the next transaction starts afresh")


def test_wide_deletes_heap(ugs, expect):
    expect.text(ugs["wide"]["heap"], "8000/3000/125/8000",
                "heap control: an index cursor older than wide DELETEs of one table sees every row, and a DELETE of another table with the same row numbers takes all of its rows")


def test_wide_deletes(ugs, expect):
    expect.text(ugs["wide"]["pgcolumnar"], "8000/3000/125/8000",
                "an index cursor older than wide DELETEs of one table sees every row, and a DELETE of another table with the same row numbers takes all of its rows")


def test_update_of_a_row_its_function_deleted_heap(ugs, expect):
    expect.text(ugs["own function"]["heap"], "27000 27000",
                "heap control: an UPDATE of a row that its own function deleted fails, for a DELETE of 100 rows and one of a single row")


def test_update_of_a_row_its_function_deleted(ugs, expect):
    expect.text(ugs["own function"]["pgcolumnar"], "27000 27000",
                "an UPDATE of a row that its own function deleted fails, for a DELETE of 100 rows and one of a single row")


def test_after_row_trigger_reads_over_six_partitions(ugs, expect):
    read = ugs["after row"]["pgcolumnar"][0][2]
    expect.text("yes" if isinstance(read, int) and read < 300 else f"no ({read})", "yes",
                "under an AFTER ROW trigger, an INSERT of 300 rows into 6 partitions reads fewer than 300 row-group catalog rows with 20 groups in each")


def test_serializable_lookups_over_six_partitions(ugs, expect):
    rows, read = ugs["round"]["clean"]
    print(f"-- at SERIALIZABLE, {rows} rows of 6 partitions (clean) read {read} row_group tuples")
    expect.text("yes" if rows == 240 and read < 2400 else f"no ({rows} rows, {read} read)", "yes",
                "at SERIALIZABLE, 240 lookups by key that go round 6 partitions of 40 row groups read fewer than 2400 row-group catalog rows")


def test_serializable_lookups_after_a_rollback(ugs, expect):
    rows, read = ugs["round"]["rolled back"]
    print(f"-- at SERIALIZABLE, {rows} rows of 6 partitions (rolled back) read {read} row_group tuples")
    expect.text("yes" if rows == 240 and read < 15000 else f"no ({rows} rows, {read} read)", "yes",
                "at SERIALIZABLE, after an UPDATE of the 240 rows that rolled back, the lookups read the row-group list once for each, not twice")


def test_serializable_update_over_six_partitions(ugs, expect):
    rows, read = ugs["round"]["update"]
    print(f"-- at SERIALIZABLE, {rows} rows of 6 partitions (update) read {read} row_group tuples")
    expect.text("yes" if rows == 240 and read < 25000 else f"no ({rows} rows, {read} read)", "yes",
                "at SERIALIZABLE, an UPDATE by key of the 240 rows after that reads fewer than 25000 row-group catalog rows")


def test_deletes_in_exception_blocks(ugs, expect):
    few, many = ugs["block 100"], ugs["block 400"]
    print(f"-- 100 one-row DELETEs in EXCEPTION blocks take {few} lookup steps, 400 take {many}")
    expect.text(_ratio(many, few, BOUND), "within",
                "400 one-row DELETEs, each in an EXCEPTION block, look for their own earlier marks in steps proportional to their number")


def test_inserts_in_exception_blocks(ugs, expect):
    few, many = ugs["block contexts"]
    expect.num(many, few,
               "200 INSERTs, each in an EXCEPTION block, leave as many columnar memory contexts as 20 on a table with a projection")


def test_buffers_of_blocks_that_commit(ugs, expect):
    few, many = ugs["buffer bytes"]["commits"]
    expect.num(many, few, "100 INSERTs in EXCEPTION blocks that commit keep as many bytes of write buffers as 20")


def test_buffers_of_blocks_that_fail(ugs, expect):
    few, many = ugs["buffer bytes"]["fails"]
    expect.num(many, few, "100 INSERTs in EXCEPTION blocks that fail keep as many bytes of write buffers as 20")


def test_buffers_after_truncate(ugs, expect):
    few, many = ugs["buffer bytes"]["truncate"]
    expect.num(many, few, "100 rounds of TRUNCATE and INSERT keep as many bytes of write buffers as 20")


def test_buffers_after_alter_column_type(ugs, expect):
    few, many = ugs["buffer bytes"]["alter"]
    expect.num(many, few, "100 rounds of INSERT and ALTER COLUMN TYPE keep as many bytes of write buffers as 20")


def test_buffers_after_a_table_rewrite(ugs, expect):
    few, many = ugs["buffer bytes"]["rewrite"]
    expect.text(_ratio(many, few, 3), "within",
                "100 rounds of INSERT and an ALTER that rewrites the table keep write buffers of at most 3 times the bytes of 20")


def test_rows_of_exception_blocks_heap(ugs, expect):
    expect.text(ugs["block rows"]["heap"], "462/490485/9639/9639",
                "heap control: statements in EXCEPTION blocks that commit, fail and nest leave the rows, and the projection's rows, that heap has")


def test_rows_of_exception_blocks(ugs, expect):
    expect.text(ugs["block rows"]["pgcolumnar"], "462/490485/9639/9639",
                "statements in EXCEPTION blocks that commit, fail and nest leave the rows, and the projection's rows, that heap has")


def test_a_failed_block_gives_back_the_rows_heap(ugs, expect):
    expect.num(ugs["block undo"]["heap"], 700,
               "heap control: a block that commits inside one that fails gives back every row its DELETEs took")


def test_a_failed_block_gives_back_the_rows(ugs, expect):
    expect.num(ugs["block undo"]["pgcolumnar"], 700,
               "a block that commits inside one that fails gives back every row its DELETEs took")


def test_updates_of_one_row_hold_one_group_lock(ugs, expect):
    expect.num(ugs["group locks"][0], 1,
               "after 40 UPDATEs of one row in a transaction, the transaction holds one row-group lock, for the group that was there before")


def test_own_row_groups_need_no_lock(ugs, expect):
    expect.num(ugs["group locks"][1], 0,
               "a DELETE over 5 row groups that the same transaction inserted, in a savepoint too, holds no row-group lock")


def test_older_row_groups_are_locked(ugs, expect):
    expect.num(ugs["group locks"][2], 5,
               "control: a DELETE over 5 row groups of an earlier transaction holds 5 row-group locks")
