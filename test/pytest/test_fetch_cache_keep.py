"""Decoded row groups outlive the statement that decoded them (#2595).

A lookup by key decodes a whole column chunk for each column it needs. Up to
pgcolumnar.fetch_cache_keep of the decoded groups is now kept past the
statement, and past the transaction when it commits. One connection holds the
entries while the ways a key can come back with other bytes are driven at it:
the extension dropped and created again (by another connection and by the same
one), columns added with defaults, a table truncated in the transaction that
made it, and a rolled-back write. Then the setting at 0, and the bound.

Independent of test/fetch_cache_keep.sh: same public seam (rows returned, the
table's buffer reads, and pg_backend_memory_contexts), own database.
"""

import psycopg
import pytest

DB = "pgc_fck"
# each group's context and its columns'
KEPT = ("SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts "
        "WHERE name IN ('columnar fetch group', 'columnar fetch column')")


def _set(conn, sql):
    """Run a SET or RESET of the setting; an error is returned as its SQLSTATE, as psql
    would print it, so a build without the setting fails the checks rather than the
    fixture."""
    try:
        conn.execute(sql)
        return ""
    except psycopg.Error as e:
        return f"ERROR {e.sqlstate}"


def _row(conn, sql):
    """A row as psql -At prints it: its values joined by |."""
    row = conn.execute(sql).fetchone()
    return "|".join("" if v is None else str(v) for v in row) if row else None


def _one(conn, sql):
    row = conn.execute(sql).fetchone()
    return row[0] if row else None


def _mk(conn, table, prefix):
    """A 20,000-row table in one row group, looked up by its key."""
    conn.execute("SET pgcolumnar.stripe_row_limit = 20000")
    conn.execute("SET pgcolumnar.chunk_group_row_limit = 20000")
    conn.execute(f"DROP TABLE IF EXISTS {table}")
    conn.execute(f"CREATE TABLE {table} (a int PRIMARY KEY, b int, c text) USING pgcolumnar")
    conn.execute(f"INSERT INTO {table} SELECT g, g, '{prefix}' || g FROM generate_series(1, 20000) g")
    conn.execute("RESET pgcolumnar.stripe_row_limit")
    conn.execute("RESET pgcolumnar.chunk_group_row_limit")


def _geometry(conn, table):
    return _one(conn, "SELECT storage_id || '/' || group_number || '/' || first_row_number || '/' || row_count "
                      f"FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('{table}') "
                      "ORDER BY group_number LIMIT 1")


def _lookup_reads(a, table, key):
    """The table's buffers one lookup reads, inside its own transaction."""
    buf = f"SELECT pg_stat_get_xact_blocks_fetched('{table}'::regclass)"
    with a.transaction():
        before = _one(a, buf)
        _one(a, f"SELECT c FROM {table} WHERE a = {key}")
        return _one(a, buf) - before


@pytest.fixture(scope="module")
def fck(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as a, psycopg.connect(dsn, autocommit=True) as b:
            # a new extension: the first table made after it gets the first storage id
            b.execute("CREATE EXTENSION pgcolumnar")
            a.execute("SET enable_seqscan = off")
            a.execute("SET enable_bitmapscan = off")
            a.execute("SET pgcolumnar.enable_custom_scan = off")

            # 1. the extension dropped and created again by another connection
            _mk(b, "fckp_x", "old")
            before = _geometry(b, "fckp_x")
            plan = " ".join(row[0] for row in a.execute("EXPLAIN (COSTS OFF) SELECT c FROM fckp_x WHERE a = 5"))
            r["plan"] = "Index Scan" if "Index Scan" in plan else plan
            r["x old"] = _one(a, "SELECT c FROM fckp_x WHERE a = 5")
            b.execute("DROP EXTENSION pgcolumnar CASCADE")
            b.execute("CREATE EXTENSION pgcolumnar")
            _mk(b, "fckp_x", "new")
            r["x geometry 2"] = (_geometry(b, "fckp_x"), before)
            r["x new"] = _one(a, "SELECT c FROM fckp_x WHERE a = 5")

            # 2. the same, on the connection that holds the entry
            r["x second"] = _one(a, "SELECT c FROM fckp_x WHERE a = 6")
            a.execute("SET client_min_messages = warning")
            a.execute("DROP EXTENSION pgcolumnar CASCADE")
            a.execute("CREATE EXTENSION pgcolumnar")
            a.execute("RESET client_min_messages")
            _mk(a, "fckp_x", "third")
            r["x geometry 3"] = (_geometry(a, "fckp_x"), before)
            r["x third"] = _one(a, "SELECT c FROM fckp_x WHERE a = 6")

            # 3. a column added with a default
            _mk(b, "fckp_add", "v")
            r["add before"] = "|".join(str(v) for v in a.execute("SELECT a, b, c FROM fckp_add WHERE a = 7").fetchone())
            # five columns, not one: one more slot can fall in the allocator's padding
            b.execute("ALTER TABLE fckp_add ADD COLUMN d int DEFAULT 42, ADD COLUMN e int DEFAULT 43, "
                      "ADD COLUMN f text DEFAULT 'f', ADD COLUMN g int DEFAULT 45, ADD COLUMN h text DEFAULT 'h'")
            r["add storage"] = (str(_geometry(b, "fckp_add")).split("/")[0],
                                str(_one(b, "SELECT pgcolumnar.get_storage_id('fckp_add')")))
            r["add after"] = "|".join(str(v) for v in a.execute("SELECT a, b, c, d, e, f, g, h FROM fckp_add WHERE a = 7").fetchone())

            # 4. a table truncated in the transaction that made it
            with a.transaction():
                a.execute("CREATE TABLE fckp_t (a int PRIMARY KEY, c text) USING pgcolumnar")
                a.execute("INSERT INTO fckp_t SELECT g, 'old' || g FROM generate_series(1, 1000) g")
                first = _one(a, "SELECT c FROM fckp_t WHERE a = 8")
                # past half of the row numbers a TRUNCATE in place starts them again at 1 (#2714)
                a.execute("SELECT pgcolumnar.reserve_row_numbers_test('fckp_t', 624917741424)")
                a.execute("TRUNCATE fckp_t")
                a.execute("INSERT INTO fckp_t SELECT g, 'new' || g FROM generate_series(1, 1000) g")
                r["truncate"] = f"{first} {_one(a, 'SELECT c FROM fckp_t WHERE a = 8')}"

            # 5. an abort
            # the rows go in as a full 1000-row group, so the lookup decodes a group
            _mk(b, "fckp_ab", "kept")
            a.execute("SET pgcolumnar.stripe_row_limit = 1000")
            a.execute("SET pgcolumnar.chunk_group_row_limit = 1000")
            with a.transaction() as tx:
                a.execute("INSERT INTO fckp_ab SELECT g, g, 'aborted' || g FROM generate_series(30001, 31000) g")
                aborted = _one(a, "SELECT c FROM fckp_ab WHERE a = 30005")
                groups = _one(a, "SELECT count(*) FROM pgcolumnar.row_group "
                                 "WHERE storage_id = pgcolumnar.get_storage_id('fckp_ab')")
                before_abort = _one(a, KEPT)
                raise psycopg.Rollback(tx)
            after_abort = _one(a, KEPT)
            a.execute("INSERT INTO fckp_ab SELECT g, g, 'later' || g FROM generate_series(30001, 31000) g")
            a.execute("RESET pgcolumnar.stripe_row_limit")
            a.execute("RESET pgcolumnar.chunk_group_row_limit")
            r["abort premise"] = (groups, before_abort)
            r["abort"] = f"{aborted} {after_abort} {_one(a, 'SELECT c FROM fckp_ab WHERE a = 30005')}"

            # a rolled-back savepoint keeps the cache, so its write must not be found again
            _mk(b, "fckp_sp", "kept")
            a.execute("SET pgcolumnar.stripe_row_limit = 1000")
            a.execute("SET pgcolumnar.chunk_group_row_limit = 1000")
            with a.transaction():
                with a.transaction() as sp:
                    a.execute("INSERT INTO fckp_sp SELECT g, g, 'rolled' || g FROM generate_series(30001, 31000) g")
                    rolled = _one(a, "SELECT c FROM fckp_sp WHERE a = 30005")
                    raise psycopg.Rollback(sp)
                a.execute("INSERT INTO fckp_sp SELECT g, g, 'after' || g FROM generate_series(30001, 31000) g")
                inside = _one(a, "SELECT c FROM fckp_sp WHERE a = 30005")
            a.execute("RESET pgcolumnar.stripe_row_limit")
            a.execute("RESET pgcolumnar.chunk_group_row_limit")
            r["savepoint"] = f"{rolled} {inside} {_one(a, 'SELECT c FROM fckp_sp WHERE a = 30005')}"

            # 6. kept past the statement, against the setting at 0
            _mk(b, "fckp_k", "k")
            _set(a, "SET pgcolumnar.fetch_cache_keep = 0")
            _one(a, "SELECT c FROM fckp_k WHERE a = 9")
            r["zero kept"] = _one(a, KEPT)
            r["base"] = _lookup_reads(a, "fckp_k", 9)
            _set(a, "RESET pgcolumnar.fetch_cache_keep")
            _one(a, "SELECT c FROM fckp_k WHERE a = 9")
            r["kept"] = _one(a, KEPT)
            r["warm"] = _lookup_reads(a, "fckp_k", 9)

            # a function that catches an error per row of an outer scan
            b.execute("CREATE FUNCTION fckp_catch(x int) RETURNS int LANGUAGE plpgsql AS "
                      "$$ BEGIN PERFORM 1 / (x - x); RETURN 1; "
                      "EXCEPTION WHEN division_by_zero THEN RETURN 0; END $$")
            b.execute("CREATE FUNCTION fckp_plain(x int) RETURNS int LANGUAGE plpgsql AS $$ BEGIN RETURN 0; END $$")
            buf = "SELECT pg_stat_get_xact_blocks_fetched('fckp_k'::regclass)"
            for fn in ("fckp_plain", "fckp_catch"):
                with a.transaction():
                    before = _one(a, buf)
                    _one(a, f"SELECT sum({fn}(x) + length((SELECT c FROM fckp_k WHERE a = x))) "
                            "FROM generate_series(9, 40) x")
                    r[fn] = _one(a, buf) - before

            # 7. the bound: the whole group under the default, then half of it
            r["full value"] = _row(a, "SELECT a, b, c FROM fckp_k WHERE a = 10")
            r["full kept"] = _one(a, KEPT)
            half = (r["full kept"] or 0) // 2048
            r["half"] = half
            r["bound set"] = _set(a, f"SET pgcolumnar.fetch_cache_keep = '{half}kB'")
            r["bound value"] = _row(a, "SELECT a, b, c FROM fckp_k WHERE a = 11")
            r["bound kept"] = _one(a, KEPT)
            _set(a, "RESET pgcolumnar.fetch_cache_keep")

            # 7b. a kept column takes no more than its values (#2749): 160,000 bytes each,
            # from four decoders, and each lookup starts with nothing kept
            a.execute("CREATE TABLE fckp_eight (a bigint, b bigint, e timestamptz, r bigint, f float8) "
                      "USING pgcolumnar")
            a.execute("INSERT INTO fckp_eight SELECT g, g, timestamptz '2026-01-01' + g * interval '1 s', "
                      "hashint8(g)::bigint * 4294967296, (g * 7919 % 20000) * 0.01 "
                      "FROM generate_series(1, 20000) g")
            a.execute("CREATE INDEX ON fckp_eight (a)")
            a.execute("ANALYZE fckp_eight")
            cols = "FROM pg_backend_memory_contexts WHERE name = 'columnar fetch column'"
            for key, size, look, count in (
                    ("each", "16MB", "SELECT a, b, r, f FROM fckp_eight WHERE a = 9 AND e IS NOT NULL",
                     f"SELECT count(*), max(total_bytes) {cols}"),
                    ("both", "400kB", "SELECT b FROM fckp_eight WHERE a = 9", f"SELECT count(*) {cols}")):
                _set(a, "SET pgcolumnar.fetch_cache_keep = 0")
                a.execute("SELECT 1")
                _set(a, f"SET pgcolumnar.fetch_cache_keep = '{size}'")
                r[key] = (_row(a, look), _row(a, count))
            _set(a, "RESET pgcolumnar.fetch_cache_keep")

            # 8. more than four groups, in turn (#2611): consecutive keys lie in
            # consecutive groups, and each statement starts with nothing decoded. The
            # index on b is in row order, so 80 of its keys lie in one group. The sum
            # reads both columns, so neither index answers it alone
            b.execute("SET pgcolumnar.stripe_row_limit = 2000")
            b.execute("SET pgcolumnar.chunk_group_row_limit = 2000")
            b.execute("CREATE TABLE fckp_m (a int, b int) USING pgcolumnar")
            b.execute("INSERT INTO fckp_m SELECT (p % 2000) * 8 + p / 2000, p "
                      "FROM generate_series(0, 15999) p ORDER BY p")
            b.execute("CREATE INDEX ON fckp_m (a)")
            b.execute("CREATE INDEX ON fckp_m (b)")
            r["turn groups"] = _one(b, "SELECT count(*) FROM pgcolumnar.row_group "
                                       "WHERE storage_id = pgcolumnar.get_storage_id('fckp_m')")
            _set(a, "SET pgcolumnar.fetch_cache_keep = 0")
            _one(a, "SELECT sum(a + b) FROM fckp_m WHERE a < 8")
            buf = "SELECT pg_stat_get_xact_blocks_fetched('fckp_m'::regclass)"
            for cond in ("a < 8", "a < 80", "b < 80"):
                with a.transaction():
                    before = _one(a, buf)
                    total = _one(a, f"SELECT sum(a + b) FROM fckp_m WHERE {cond}")
                    r[cond] = (_one(a, buf) - before, total)
            r["turn want"] = _one(b, "SELECT sum(a + b) FROM fckp_m WHERE a < 80")

            # 24 groups that decode to about 8 MB each, and a setting that keeps
            # what the statement held
            b.execute("CREATE TABLE fckp_w (a int, c text) USING pgcolumnar")
            b.execute("ALTER TABLE fckp_w ALTER COLUMN c SET STORAGE PLAIN")
            b.execute("INSERT INTO fckp_w SELECT (p % 2000) * 24 + p / 2000, repeat(chr(97 + p % 26), 4000) "
                      "FROM generate_series(0, 47999) p ORDER BY p")
            b.execute("CREATE INDEX ON fckp_w (a)")
            _set(a, "SET pgcolumnar.fetch_cache_keep = '1GB'")
            total = _one(a, "SELECT sum(length(c)) FROM fckp_w WHERE a < 48")
            r["held"] = (total, _one(a, "SELECT count(*) FROM pg_backend_memory_contexts "
                                        "WHERE name = 'columnar fetch group'"), _one(a, KEPT))
            _set(a, "RESET pgcolumnar.fetch_cache_keep")

            # the last four of the 24 groups: with nothing held, then after a
            # visit to each of the 24 in turn
            buf = "SELECT pg_stat_get_xact_blocks_fetched('fckp_w'::regclass)"
            reads = []
            for setup in (("SET pgcolumnar.fetch_cache_keep = 0", "SELECT 1"),
                          ("SET pgcolumnar.fetch_cache_keep = '1GB'",
                           "SELECT sum(length(c)) FROM fckp_w WHERE a < 24")):
                _set(a, setup[0])
                _one(a, setup[1])
                with a.transaction():
                    before = _one(a, buf)
                    _one(a, "SELECT sum(length(c)) FROM fckp_w WHERE a BETWEEN 20 AND 23")
                    reads.append(_one(a, buf) - before)
            r["last four"] = reads

            # four groups, each just under 32 MB before the offsets of 40 short columns
            names = [f"t{i}" for i in range(1, 41)]
            b.execute("SET pgcolumnar.stripe_row_limit = 20000")
            b.execute("SET pgcolumnar.chunk_group_row_limit = 20000")
            b.execute(f"CREATE TABLE fckp_f (a int, c text, {', '.join(n + ' text' for n in names)}) USING pgcolumnar")
            b.execute("ALTER TABLE fckp_f ALTER COLUMN c SET STORAGE PLAIN")
            b.execute("INSERT INTO fckp_f SELECT (p % 20000) * 4 + p / 20000, repeat(chr(97 + p % 26), 1600)"
                      + ", 'v' || p % 7" * 40 + " FROM generate_series(0, 79999) p ORDER BY p")
            b.execute("CREATE INDEX ON fckp_f (a)")
            total = _one(a, f"SELECT sum(length(c) + {' + '.join(f'length({n})' for n in names)}) "
                            "FROM fckp_f WHERE a < 8")
            r["four"] = (total, _one(a, "SELECT count(*) FROM pg_backend_memory_contexts "
                                        "WHERE name = 'columnar fetch group'"), _one(a, KEPT))
            _set(a, "RESET pgcolumnar.fetch_cache_keep")
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_extension_dropped_by_another_session(fck, expect):
    expect.text(fck["plan"], "Index Scan", "premise: a lookup by key plans an index scan")
    expect.text(fck["x old"], "old5", "premise: the session reads row 5 of the first table")
    got, want = fck["x geometry 2"]
    expect.text(got, want, "premise: the table made after the extension was created again has the "
                           "dropped table's storage id, group and shape")
    expect.text(fck["x new"], "new5", "after another session drops and creates the extension and the "
                                     "table again, a lookup returns the new table's row")


def test_extension_dropped_by_the_same_session(fck, expect):
    expect.text(fck["x second"], "new6", "a second lookup after another session drops and creates the extension "
                                         "and the table again returns the new table's row")
    got, want = fck["x geometry 3"]
    expect.text(got, want, "premise: the third table has the same storage id, group and shape again")
    expect.text(fck["x third"], "third6", "after the same session drops and creates the extension and the "
                                         "table again, a lookup returns the new table's row")


def test_column_added_with_a_default(fck, expect):
    expect.text(fck["add before"], "7|7|v7", "premise: the session reads every column of row 7")
    got, want = fck["add storage"]
    expect.text(got, want, "premise: adding a column with a default keeps the table's storage")
    expect.text(fck["add after"], "7|7|v7|42|43|f|45|h", "after a column is added with a default, a lookup of an "
                                              "old row returns every column and the default")


def test_table_truncated_in_its_own_transaction(fck, expect):
    expect.text(fck["truncate"], "old8 new8", "after a table made in the transaction is truncated and "
                                             "filled again, a lookup returns the new row")


def test_abort(fck, expect):
    groups, kept = fck["abort premise"]
    expect.text("yes" if groups == 2 and kept and kept > 0 else f"groups {groups}, kept {kept}", "yes",
                "before the rollback, its rows are a row group of their own and the session keeps "
                "a decoded group")
    expect.text(fck["abort"], "aborted30005 0 later30005",
                "a lookup of a row a rolled-back transaction wrote and read finds the row written after it, "
                "and nothing is kept across the rollback")


def test_a_rolled_back_savepoint_write(fck, expect):
    expect.text(fck["savepoint"], "rolled30005 after30005 after30005",
                "after a savepoint's write is rolled back, a lookup returns the row written in its place, "
                "in the transaction and after it")


def test_a_function_that_catches_per_row(fck, expect):
    plain, catch = fck["fckp_plain"], fck["fckp_catch"]
    print(f"-- table buffers for 32 lookups: through a plain function {plain}, "
          f"through one that catches an error {catch}")
    expect.text("yes" if isinstance(plain, int) and plain > 0 else f"plain: {plain}", "yes",
                "premise: 32 lookups through a function read the table's buffers")
    expect.text("no more" if isinstance(catch, int) and isinstance(plain, int) and catch <= plain
                else f"catching {catch}, plain {plain}", "no more",
                "a function that catches an error per row costs an outer scan's lookups no more of the "
                "table's buffers")


def test_kept_past_the_statement(fck, expect):
    base, warm, kept = fck["base"], fck["warm"], fck["kept"]
    print(f"-- table buffers for one lookup: nothing kept {base} (kept bytes {fck['zero kept']}), "
          f"group kept {warm} (kept bytes {kept})")
    expect.text("yes" if base and base > 0 else f"nothing kept: {base}", "yes",
                "premise: with nothing kept, a lookup in a later transaction reads the table's buffers")
    expect.num(fck["zero kept"], 0, "with pgcolumnar.fetch_cache_keep at 0, nothing is kept past the statement")
    expect.text("kept" if kept and kept > 0 else f"kept: {kept}", "kept",
                "a lookup leaves its decoded group kept past the statement")
    expect.text("fewer" if warm is not None and base is not None and warm < base
                else f"kept {warm}, nothing kept {base}", "fewer",
                "a lookup in a later transaction reads fewer of the table's buffers when its group was kept")


def test_kept_stays_within_the_setting(fck, expect):
    full, fkept, half = fck["full value"], fck["full kept"], fck["half"]
    value, bound, err = fck["bound value"], fck["bound kept"], fck["bound set"]
    print(f"-- the whole group: {full} {fkept}; under {half} kB: {value} {bound}")
    expect.text("yes" if full == "10|10|k10" and fkept and fkept > 65536 else f"got: {full} {fkept}", "yes",
                "a lookup of every column keeps the whole group by default, and it is over 64 kB")
    expect.text("within" if not err and value == "11|11|k11" and bound is not None and bound <= half * 1024
                else f"got: {err} {value} {bound}",
                "within", "what is kept past the statement stays within pgcolumnar.fetch_cache_keep")
    expect.text("kept" if not err and bound else f"got: {err} {value} {bound}", "kept",
                "under a setting smaller than the whole group, the columns that fit are still kept")


def test_a_kept_column_takes_its_own_size(fck, expect):
    each, both = fck["each"], fck["both"]
    print(f"-- columns kept and the largest: {each}; kept under 400 kB: {both}")
    count, largest = (each[1] or "0|0").split("|")
    expect.text("yes" if count == "5" else f"got: {each}", "yes",
                "premise: a lookup of five columns of 8 bytes keeps all five")
    expect.text("yes" if largest and int(largest) <= 200000 else f"got: {each}", "yes",
                "a kept column of 160,000 bytes of values takes at most 200,000 bytes, whatever its encoding")
    expect.text(" ".join(str(v) for v in both), "9 2",
                "two columns of 160,000 bytes are both kept under a setting of 400 kB")


def test_more_than_four_groups_in_turn(fck, expect):
    (once, _), (tens, total), (row, _) = fck["a < 8"], fck["a < 80"], fck["b < 80"]
    print(f"-- eight groups in turn, table buffers: one visit each {once}, "
          f"ten visits each {tens}; 80 rows of one group {row}")
    expect.num(fck["turn groups"], 8, "premise: the table has eight row groups")
    expect.text("yes" if once > 0 else f"got: {once}", "yes",
                "premise: one visit to each of eight groups reads the table's buffers")
    expect.text("yes" if row > 0 else f"got: {row}", "yes",
                "premise: 80 index fetches in one group read the table's buffers")
    expect.text("no more" if tens <= row + once
                else f"in turn {tens}, in one group {row}, a visit to each {once}", "no more",
                "80 index fetches in turn from eight groups read no more of the table's buffers than "
                "80 in one group and a visit to each")
    expect.text(str(total), str(fck["turn want"]),
                "index fetches in turn from eight groups return the same sum as a scan")


def test_groups_held_at_once(fck, expect):
    total, groups, held = fck["held"]
    print(f"-- 24 groups of about 8 MB in turn: sum {total}, groups held {groups}, bytes held {held}")
    expect.text("yes" if total == 192000 and groups > 4 else f"got: {total} {groups}", "yes",
                "more than four groups are held at once while they fit")
    expect.text("within" if 0 < held <= 134217728 else f"got: {held}", "within",
                "the groups held at once stay within 128 MB together")


def test_the_groups_used_last_are_held(fck, expect):
    cold, warmed = fck["last four"]
    print(f"-- the last four of 24 groups, table buffers: nothing held {cold}, after the 24 in turn {warmed}")
    expect.text("yes" if cold > 0 else f"got: {cold}", "yes",
                "premise: reading the last four groups with nothing held reads the table's buffers")
    expect.text("held" if warmed < cold else f"after the 24 {warmed}, nothing held {cold}", "held",
                "after a visit to each of 24 groups in turn, the last four are still held")


def test_four_groups_are_always_held(fck, expect):
    total, groups, held = fck["four"]
    print(f"-- four groups of over 32 MB in turn: sum {total}, groups held {groups}, bytes held {held}")
    expect.text("yes" if total == 13440 and groups == 4 and held > 134217728 else f"got: {total} {groups} {held}",
                "yes", "four groups are held at once even when they take more than 128 MB together")


def test_fetch_cache_keep_no_crash(fck, expect):
    expect.num(fck["crashes"], 0, "no backend was terminated by a signal")
