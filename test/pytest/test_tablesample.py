"""TABLESAMPLE on a columnar table returns a sample (#2104). The pytest twin of
`test/tablesample.sh`, every check by the shell's name.

The access method's sample callbacks used to raise 0A000 "TABLESAMPLE is not supported
yet". A columnar block holds encoded column bytes, not rows, so the rows "on" block B are
the rows whose synthetic item pointer (r / 291, r % 291 + 1) names it. The sampler offers
only the blocks a row group's row range reaches, and reads their rows through the
sequential reader under the scan's snapshot.

Asserted, as the shell asserts it: SYSTEM (100) and BERNOULLI (100) return exactly the live
rows (md5 against a heap copy) with their own item pointers; REPEATABLE repeats; SYSTEM (30)
and BERNOULLI (10) counts fall inside wide bounds with fixed seeds; SYSTEM returns whole
blocks and BERNOULLI reaches every block; deleted rows, this transaction's deletes, an
INSERT's own rows and another session's uncommitted inserts never appear, and its
uncommitted deletes hide nothing; a gap of billions of blocks in the row numbers finishes;
empty tables return nothing; SYSTEM (1) reads a fixed number of buffers, under a quarter
of SYSTEM (100)'s; the planner hooks still leave a sampled scan to Sample Scan (#866);
ANALYZE is unaffected; tsm_system_rows (n) returns exactly n rows.

The other session is a second connection here, holding its transaction open while the
checks run, where the shell backgrounds a psql that sleeps until it is cancelled.
"""
import psycopg
import pytest

DB = "pgc_tablesample"
# The shell's cluster runs with max_parallel_workers_per_gather = 0.
NOPAR = "SET max_parallel_workers_per_gather = 0"
BLK = "(ctid::text::point)[0]::bigint"
GAP = "SET statement_timeout = '60s'"
SHAPES = [
    "SELECT count(*) FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7)",
    "SELECT sum(id) FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7)",
    "SELECT id FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7)",
    "SELECT id % 10, count(*) FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7) GROUP BY 1",
]


def _within(got, lo, hi):
    return "ok" if isinstance(got, int) and lo <= got <= hi else f"got [{got}], want {lo}..{hi}"


def _one(conn, sql):
    row = conn.execute(sql).fetchone()
    return None if row is None else row[0]


def _md5(conn, from_clause):
    return _one(conn, f"SELECT md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM {from_clause}")


def _connect(dsn):
    conn = psycopg.connect(dsn, autocommit=True)
    conn.execute(NOPAR)
    return conn


@pytest.fixture(scope="module")
def ts(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with _connect(dsn) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            # 100,000 rows in 10 row groups, and a heap copy; tsx/tshx are the same
            # pair after a DELETE of every seventh id.
            for col, heap, gone in (("tsc", "tsh", False), ("tsx", "tshx", True)):
                c.execute(f"CREATE TABLE {heap} (id int, v text)")
                c.execute(f"INSERT INTO {heap} SELECT g, md5(g::text) FROM generate_series(1, 100000) g")
                c.execute(f"CREATE TABLE {col} (id int, v text) USING pgcolumnar")
                c.execute(f"SELECT pgcolumnar.set_options('{col}', stripe_row_limit => 10000)")
                c.execute(f"INSERT INTO {col} SELECT * FROM {heap}")
                if gone:
                    c.execute(f"DELETE FROM {col} WHERE id % 7 = 0")
                    c.execute(f"DELETE FROM {heap} WHERE id % 7 = 0")
            # a gap of 3.4 billion blocks between two loads of 50,000 rows
            c.execute("CREATE TABLE tsgh (id int, v text)")
            c.execute("INSERT INTO tsgh SELECT g, md5(g::text) FROM generate_series(1, 100000) g")
            c.execute("CREATE TABLE tsg (id int, v text) USING pgcolumnar")
            c.execute("SELECT pgcolumnar.set_options('tsg', stripe_row_limit => 10000)")
            c.execute("INSERT INTO tsg SELECT * FROM tsgh WHERE id <= 50000")
            c.execute("SELECT pgcolumnar.reserve_row_numbers_test('tsg', 1000000000000)")
            c.execute("INSERT INTO tsg SELECT * FROM tsgh WHERE id > 50000")
            # empty, and emptied
            c.execute("CREATE TABLE tse (id int, v text) USING pgcolumnar")
            c.execute("CREATE TABLE tsd (id int, v text) USING pgcolumnar")
            c.execute("INSERT INTO tsd SELECT g, 'd' FROM generate_series(1, 2000) g")
            c.execute("DELETE FROM tsd")
            # 100 row groups of 1000 rows
            c.execute("CREATE TABLE tsb (id int, v text) USING pgcolumnar")
            c.execute("SELECT pgcolumnar.set_options('tsb', stripe_row_limit => 1000)")
            c.execute("INSERT INTO tsb SELECT g, md5(g::text) FROM generate_series(1, 100000) g")
            c.execute("CREATE TABLE n (id int, v text) USING pgcolumnar")
            c.execute("INSERT INTO n SELECT g, 'x' || g FROM generate_series(1, 10000) g")
        yield dsn
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_the_sample_fixture(ts, expect):
    with _connect(ts) as c:
        expect.text(f"{_one(c, 'SELECT count(*) FROM tsc')}|{_md5(c, 'tsc')}",
                    f"100000|{_md5(c, 'tsh')}",
                    "premise: the columnar table and its heap copy hold the same 100000 rows")
        plans = "\n".join(r[0] for m in ("SYSTEM", "BERNOULLI")
                          for r in c.execute(f"EXPLAIN (COSTS OFF) SELECT * FROM tsc TABLESAMPLE {m} (10)"))
        expect.num(plans.count("Sample Scan on tsc"), 2,
                   "premise: SYSTEM and BERNOULLI both plan a Sample Scan on the columnar table")


def test_a_full_sample_is_the_whole_table(ts, expect):
    with _connect(ts) as c:
        heap = _md5(c, "tsh")
        expect.text(_md5(c, "tsc TABLESAMPLE SYSTEM (100)"), heap,
                    "TABLESAMPLE SYSTEM (100) returns exactly the live rows")
        expect.text(_md5(c, "tsc TABLESAMPLE BERNOULLI (100)"), heap,
                    "TABLESAMPLE BERNOULLI (100) returns exactly the live rows")
        tids = "SELECT md5(string_agg(id || '@' || ctid::text, ',' ORDER BY id)) FROM tsc"
        expect.text(_one(c, f"{tids} TABLESAMPLE SYSTEM (100)"), _one(c, tids),
                    "every row SYSTEM (100) returns carries its own item pointer")


def test_repeatable_gives_the_same_sample(ts, expect):
    with _connect(ts) as c:
        s1, s1b, s2 = (_md5(c, f"tsc TABLESAMPLE SYSTEM (30) REPEATABLE ({k})") for k in (11, 11, 12))
        b1, b1b, b2 = (_md5(c, f"tsc TABLESAMPLE BERNOULLI (10) REPEATABLE ({k})") for k in (11, 11, 12))
        expect.text(s1b, s1, "SYSTEM REPEATABLE (seed) returns the same rows twice")
        expect.text(b1b, b1, "BERNOULLI REPEATABLE (seed) returns the same rows twice")
        expect.text(f"{'yes' if s1 and s1 != s2 else f'no, seed 11 [{s1}] seed 12 [{s2}]'}|"
                    f"{'yes' if b1 and b1 != b2 else f'no, seed 11 [{b1}] seed 12 [{b2}]'}", "yes|yes",
                    "another seed picks other rows, for SYSTEM and for BERNOULLI")


def test_sample_counts_and_blocks(ts, expect):
    """SYSTEM (30): about 103 of 344 blocks, sd 8.5. BERNOULLI (10): 10,000 rows, sd 95."""
    with _connect(ts) as c:
        expect.text(_within(_one(c, "SELECT count(*) FROM tsc TABLESAMPLE SYSTEM (30) REPEATABLE (11)"), 21000, 39000),
                    "ok", "SYSTEM (30) returns between 21000 and 39000 of the 100000 rows")
        expect.text(_within(_one(c, "SELECT count(*) FROM tsc TABLESAMPLE BERNOULLI (10) REPEATABLE (11)"), 9000, 11000),
                    "ok", "BERNOULLI (10) returns between 9000 and 11000 of the 100000 rows")
        expect.num(_one(c, f"""SELECT count(*) FROM
                (SELECT {BLK} AS b, count(*) AS n FROM tsc TABLESAMPLE SYSTEM (30) REPEATABLE (11) GROUP BY 1) s
                JOIN (SELECT {BLK} AS b, count(*) AS n FROM tsc GROUP BY 1) f USING (b) WHERE s.n <> f.n"""),
                   0, "every block SYSTEM picks comes back whole")
        expect.num(_one(c, f"""SELECT (SELECT count(DISTINCT {BLK}) FROM tsc) - count(DISTINCT {BLK})
                FROM tsc TABLESAMPLE BERNOULLI (10) REPEATABLE (11)"""),
                   0, "BERNOULLI (10) draws rows from every block")


def test_a_sample_never_shows_a_deleted_row(ts, expect):
    with _connect(ts) as c:
        live = _md5(c, "tshx")
        expect.text(_md5(c, "tsx TABLESAMPLE SYSTEM (100)"), live,
                    "after a DELETE, SYSTEM (100) returns exactly the live rows")
        expect.text(_md5(c, "tsx TABLESAMPLE BERNOULLI (100)"), live,
                    "after a DELETE, BERNOULLI (100) returns exactly the live rows")
        got = "|".join(_one(c, f"SELECT count(*) FILTER (WHERE id % 7 = 0) || '|' || sign(count(*)) "
                               f"FROM tsx TABLESAMPLE {m} (50) REPEATABLE (3)") for m in ("SYSTEM", "BERNOULLI"))
        expect.text(got, "0|1|0|1", "no deleted row appears in SYSTEM (50) or BERNOULLI (50)")
        # 85,715 rows are live; ids 1..1000 hold 858 of them.
        c.execute("BEGIN")
        try:
            c.execute("DELETE FROM tsx WHERE id <= 1000")
            own = "|".join(str(_one(c, f"SELECT count(*) FROM tsx{t}"))
                           for t in (" TABLESAMPLE SYSTEM (100)", " TABLESAMPLE BERNOULLI (100)", ""))
        finally:
            c.execute("ROLLBACK")
        expect.text(own, "84857|84857|84857",
                    "a row this transaction deleted is gone from its own sample, as from its own sequential scan")
        # A cursor's scan starts at its first fetch; the DELETE after its DECLARE, flushed
        # by the count, is a later command and must not hide rows from it (#2267).
        c.execute("BEGIN")
        try:
            c.execute("DECLARE ts_s CURSOR FOR SELECT id FROM tsx TABLESAMPLE SYSTEM (100)")
            c.execute("DECLARE ts_b CURSOR FOR SELECT id FROM tsx TABLESAMPLE BERNOULLI (100)")
            c.execute("DELETE FROM tsx WHERE id <= 1000")
            cur = [str(_one(c, "SELECT count(*) FROM tsx"))]
            cur += [c.execute(f"MOVE FORWARD ALL IN {n}").statusmessage for n in ("ts_s", "ts_b")]
        finally:
            c.execute("ROLLBACK")
        expect.text("|".join(cur), "84857|MOVE 85715|MOVE 85715",
                    "a cursor over a sample keeps the rows a later command of its transaction deleted")


def test_an_insert_never_samples_its_own_rows(ts, expect):
    with _connect(ts) as c:
        c.execute("CREATE TABLE tsi (id int, v text) USING pgcolumnar")
        c.execute("SELECT pgcolumnar.set_options('tsi', stripe_row_limit => 1000)")
        c.execute("INSERT INTO tsi SELECT g, 'x' FROM generate_series(1, 3000) g")
        c.execute("INSERT INTO tsi SELECT * FROM tsi TABLESAMPLE SYSTEM (100)")
        after_system = _one(c, "SELECT count(*) FROM tsi")
        c.execute("INSERT INTO tsi SELECT * FROM tsi TABLESAMPLE BERNOULLI (100)")
        expect.text(f"{after_system}|{_one(c, 'SELECT count(*) FROM tsi')}", "6000|12000",
                    "an INSERT that reads its own table through TABLESAMPLE does not see its own rows")


def test_a_sample_ignores_another_sessions_uncommitted_writes(ts, expect):
    """The holder inserts 1000 rows above id 1000000 and deletes the multiples of 11, then
    reads the table, which flushes both, and keeps its transaction open."""
    with _connect(ts) as c, psycopg.connect(ts) as holder:
        holder.execute("INSERT INTO tsx SELECT g, 'u' FROM generate_series(1000001, 1001000) g")
        holder.execute("DELETE FROM tsx WHERE id % 11 = 0")
        seen = _one(holder, "SELECT count(*) FROM tsx")
        try:
            pid = _one(holder, "SELECT pg_backend_pid()")
            expect.num(_one(c, f"""SELECT count(*) FROM pg_stat_activity WHERE pid = {pid}
                    AND backend_xid IS NOT NULL AND state = 'idle in transaction'"""), 1,
                       "premise: another session holds uncommitted inserts and deletes on the table, in an open transaction")
            ins = "|".join(str(_one(c, f"SELECT count(*) FROM tsx TABLESAMPLE {m} (100) WHERE id > 1000000"))
                           for m in ("SYSTEM", "BERNOULLI"))
            expect.text(ins, "0|0",
                        "rows another session inserted and has not committed never appear in SYSTEM (100) or BERNOULLI (100)")
            live = _md5(c, "tshx")
            expect.text(f"{_md5(c, 'tsx TABLESAMPLE SYSTEM (100)')}|{_md5(c, 'tsx TABLESAMPLE BERNOULLI (100)')}",
                        f"{live}|{live}",
                        "rows another session deleted and has not committed still appear in SYSTEM (100) and BERNOULLI (100)")
        finally:
            holder.rollback()
        # 85,715 live, plus 1000, less 7,792 live multiples of 11 below 100000 and 91 above
        expect.num(seen, 78832, "premise: the holder's own transaction sees its writes")


def test_a_sample_over_a_gap_in_the_row_numbers_finishes(ts, expect):
    with _connect(ts) as c:
        expect.text(_one(c, f"SELECT count(*) || '|' || (min({BLK}) < 1000) || '|' || (max({BLK}) > 3000000000) FROM tsg"),
                    "100000|true|true",
                    "premise: the gap table's rows sit on both sides of a gap of more than three billion blocks")
        c.execute(GAP)
        heap = _md5(c, "tsgh")
        expect.text(f"{_md5(c, 'tsg TABLESAMPLE SYSTEM (100)')}|{_md5(c, 'tsg TABLESAMPLE BERNOULLI (100)')}",
                    f"{heap}|{heap}", "SYSTEM (100) and BERNOULLI (100) over the gap return exactly its live rows")
        sysc = _one(c, "SELECT count(*) FROM tsg TABLESAMPLE SYSTEM (30) REPEATABLE (5)")
        berc = _one(c, "SELECT count(*) FROM tsg TABLESAMPLE BERNOULLI (10) REPEATABLE (5)")
        expect.text(f"{_within(sysc, 21000, 39000)}|{_within(berc, 9000, 11000)}", "ok|ok",
                    "SYSTEM (30) and BERNOULLI (10) over the gap finish with sane counts")


def test_an_empty_table_samples_nothing(ts, expect):
    with _connect(ts) as c:
        expect.text(f"{_one(c, 'SELECT count(*) FROM tse TABLESAMPLE SYSTEM (100)')}|"
                    f"{_one(c, 'SELECT count(*) FROM tse TABLESAMPLE BERNOULLI (100)')}", "0|0",
                    "SYSTEM (100) and BERNOULLI (100) on an empty table return no rows")
        expect.text(f"{_one(c, 'SELECT count(*) FROM tsd TABLESAMPLE SYSTEM (100)')}|"
                    f"{_one(c, 'SELECT count(*) FROM tsd TABLESAMPLE BERNOULLI (100)')}", "0|0",
                    "SYSTEM (100) and BERNOULLI (100) on a table whose rows are all deleted return no rows")


def _bufs(c, sample):
    plan = _one(c, "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT JSON) "
                   f"SELECT * FROM tsb TABLESAMPLE {sample}")[0]["Plan"]
    todo = [plan]
    while todo:
        node = todo.pop()
        if node.get("Node Type") == "Sample Scan":
            return node["Shared Hit Blocks"] + node["Shared Read Blocks"]
        todo.extend(node.get("Plans", []))
    return None


def test_a_low_system_percentage_reads_fewer_buffers(ts, expect):
    with _connect(ts) as c:
        expect.num(_one(c, "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('tsb')"),
                   100, "premise: the buffer table spans 100 row groups")
        _bufs(c, "SYSTEM (1) REPEATABLE (4)")  # warm the caches the first run fills
        # the lowest of three runs: about one run in 200 also looks up a system
        # catalog row inside the scan, which adds 2 or 3 buffers (#2594)
        lo1 = min(_bufs(c, "SYSTEM (1) REPEATABLE (4)") for _ in range(3))
        lo2 = min(_bufs(c, "SYSTEM (1) REPEATABLE (4)") for _ in range(3))
        full = _bufs(c, "SYSTEM (100)")
        expect.num(lo2, lo1, "SYSTEM (1) reads the same number of buffers on every run")
        ratio = "ok" if lo1 and full and lo1 / full <= 0.25 else f"SYSTEM (1) {lo1} of SYSTEM (100) {full}"
        expect.text(ratio, "ok", "SYSTEM (1) reads under a quarter of the buffers SYSTEM (100) reads")


def test_planner_hooks_leave_a_sample_to_sample_scan(ts, expect):
    """#866: the custom scan and the vectorized aggregate used to answer every row."""
    with _connect(ts) as c:
        c.execute("SET pgcolumnar.enable_group_vectorization = on")
        plans = "\n".join(r[0] for s in SHAPES for r in c.execute(f"EXPLAIN (COSTS OFF) {s}"))
        expect.text(f"{plans.count('Sample Scan on n')}|{plans.count('Custom Scan')}", "4|0",
                    "a sampled count, sum, projection and grouping each plan a Sample Scan, and no custom scan")
        expect.text(_within(_one(c, SHAPES[0]), 800, 1200), "ok",
                    "count(*) TABLESAMPLE counts a sample rather than every row")
        folded = _one(c, SHAPES[1])
        rows = _one(c, "SELECT sum(id) FROM (SELECT id FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7) OFFSET 0) s")
        expect.text("t" if folded is not None and folded == rows and folded < 10000000 else f"{folded} vs {rows}",
                    "t", "sum() TABLESAMPLE sums a sample rather than the whole table")
        expect.text(_within(len(c.execute(SHAPES[2]).fetchall()), 800, 1200), "ok",
                    "a projected TABLESAMPLE scan returns a sample rather than every id")
        grouped = sum(r[1] for r in c.execute(SHAPES[3]).fetchall())
        expect.text(_within(grouped, 800, 1200), "ok",
                    "grouped TABLESAMPLE groups a sample rather than every row")


def test_analyze_is_unaffected_by_sampling(ts, expect):
    """tsb's file has far fewer blocks than ANALYZE's 30,000-row target, so every block is
    visited and the count is exact."""
    with _connect(ts) as c:
        c.execute("ANALYZE tsb")
        before = _one(c, "SELECT reltuples::bigint FROM pg_class WHERE relname = 'tsb'")
        c.execute("SELECT count(*) FROM tsb TABLESAMPLE SYSTEM (5) REPEATABLE (1)").fetchall()
        c.execute("SELECT count(*) FROM tsb TABLESAMPLE BERNOULLI (5) REPEATABLE (1)").fetchall()
        c.execute("ANALYZE tsb")
        after = _one(c, "SELECT reltuples::bigint FROM pg_class WHERE relname = 'tsb'")
        nd = _one(c, "SELECT n_distinct FROM pg_stats WHERE tablename = 'tsb' AND attname = 'id'")
        expect.text(f"{before}|{after}|{nd:g}" if nd is not None else f"{before}|{after}|none",
                    "100000|100000|-1",
                    "ANALYZE records every row, before and after sample scans of the table")


def test_tsm_system_rows_returns_exactly_n_rows(ts, expect):
    with _connect(ts) as c:
        if _one(c, "SELECT count(*) FROM pg_available_extensions WHERE name = 'tsm_system_rows'") != 1:
            expect.cannot_run("MISSING_DEPENDENCY", "tsm_system_rows is not installed for this major",
                              name="tsm_system_rows is not installed for this major")
            return
        c.execute("CREATE EXTENSION IF NOT EXISTS tsm_system_rows")
        expect.num(_one(c, "SELECT count(*) FROM pg_extension WHERE extname = 'tsm_system_rows'"), 1,
                   "premise: tsm_system_rows is installed in this database")
        expect.text(_one(c, "SELECT count(*) || '|' || count(DISTINCT id) || '|' || count(*) FILTER (WHERE id % 7 = 0) "
                            "FROM tsx TABLESAMPLE SYSTEM_ROWS (500)"), "500|500|0",
                    "SYSTEM_ROWS (500) returns exactly 500 distinct rows, none of them deleted")
        expect.text(_md5(c, "tsx TABLESAMPLE SYSTEM_ROWS (200000)"), _md5(c, "tshx"),
                    "SYSTEM_ROWS asking for more rows than the table holds returns every live row")
        c.execute(GAP)
        expect.num(_one(c, "SELECT count(*) FROM tsg TABLESAMPLE SYSTEM_ROWS (500)"), 500,
                   "SYSTEM_ROWS (500) over the gap returns exactly 500 rows")
        expect.num(_one(c, "SELECT count(*) FROM tse TABLESAMPLE SYSTEM_ROWS (10)"), 0,
                   "SYSTEM_ROWS (10) on an empty table returns no rows")
