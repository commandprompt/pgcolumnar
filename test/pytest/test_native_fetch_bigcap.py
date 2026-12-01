"""Fetching from a row group larger than the fetch-cache cap (#433, #1341). The pytest
twin of `test/native_fetch_bigcap.sh`, every check by the shell's name.

Above the 32 MB cap the hit rate used to be zero by construction: the entry was
populated, used once and dropped whole, so every fetched row re-read the whole group.
The measure is BUFFERS, a count rather than a time. The fixture's premise is its
on-disk size, read back from pgcolumnar.row_group. Every measured query is forced
onto the index path, with the custom scan off, and asserts its plan. A narrow
projection, and columns that fit, must be cached. A payload wider than the cap used to
re-decode per fetch (#359); since #2179 it is held while fetches stay in its group,
and released when one leaves, so only one group holds one. An UPDATE re-fetches every
old row by number, which made an UPDATE of every row of such a group quadratic; its
buffers are counted against the table's pages, and its rows compared with heap's.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

CAP = 32 * 1024 * 1024
# a second key whose order leaves the first group (ids 1..10000) for one row of the
# second and comes back: ids 1..10 are 10..100, id 10001 is 105, ids 11..20 are 110..200
KEXPR = "(CASE WHEN id = 10001 THEN 105 ELSE id * 10 END)"
INTERLEAVED = f"SELECT sum(length(payload)) FROM bigcap WHERE {KEXPR} BETWEEN 10 AND 200"
FORCE_INDEX = ("max_parallel_workers_per_gather=0", "enable_seqscan=off", "enable_bitmapscan=off",
               "pgcolumnar.enable_index_fetch_penalty=off", "pgcolumnar.enable_custom_scan=off")


class _Sets:
    def __init__(self, c, sets):
        self.c, self.sets = c, sets

    def __enter__(self):
        for s in self.sets:
            self.c.execute(f"SET {s}")

    def __exit__(self, *exc):
        for s in self.sets:
            self.c.execute(f"RESET {s.split('=')[0]}")


def _one(c, sql):
    try:
        return c.execute(sql).fetchone()[0]
    except psycopg.Error as exc:
        return query_error(exc.diag.message_primary)


def _index_scan(c, sql):
    """-> 1 when `sql` plans an Index Scan under FORCE_INDEX, as the shell counts it."""
    with _Sets(c, FORCE_INDEX):
        return int(any("Index Scan" in r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) {sql}")))


def _bufs(c, sql):
    """-> the buffers EXPLAIN (ANALYZE, BUFFERS) reports for `sql`, after one warming run,
    summed as the shell's awk sums them: every shared/read/hit token's digits."""
    total = 0
    with _Sets(c, FORCE_INDEX):
        c.execute(f"EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT) {sql}").fetchall()
        for (line,) in c.execute(f"EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT) {sql}"):
            if "Buffers:" not in line:
                continue
            for tok in line.split():
                if tok.startswith(("shared", "read", "hit")):
                    digits = "".join(ch for ch in tok if ch.isdigit())
                    if digits:
                        total += int(digits)
    return total


def _ratio(a, b, bound):
    """-> 'within' when a/b, rounded to two places, is at most `bound`, as check_ratio."""
    if a == 0 or b == 0:
        return f"a side of the ratio is zero, so nothing was measured: a=[{a}] b=[{b}]"
    r = round(a / b, 2)
    return "within" if r <= bound else f"{r:.2f}x exceeds the {bound}x bound (a={a} b={b})"


@pytest.fixture(scope="module")
def bigcap(pgc_cluster):
    db = "pgc_bigcap"
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {db}")
    try:
        with psycopg.connect(pgc_cluster.dsn(dbname=db), autocommit=True) as c:
            c.execute("CREATE EXTENSION pgcolumnar")
            c.execute("CREATE TABLE bigcap (id int, tag int, m1 text, m2 text, m3 text, payload text) USING pgcolumnar")
            # per-row distinct hex from a subquery correlated on g, the codec off: this
            # fixture compressed 17x and 25x in earlier attempts, so its size is asserted
            c.execute("SELECT pgcolumnar.set_options('bigcap', stripe_row_limit => 10000, compression => 'none')")
            c.execute("""INSERT INTO bigcap
                SELECT g, g % 97, md5((g * 7)::text), md5((g * 11)::text), md5((g * 13)::text),
                       (SELECT string_agg(md5((g * 300 + s)::text), '') FROM generate_series(1, 256) s)
                  FROM generate_series(1, 20000) g""")
            c.execute("CREATE INDEX bigcap_id ON bigcap (id)")
            c.execute(f"CREATE INDEX bigcap_k ON bigcap ({KEXPR})")
            c.execute("ANALYZE bigcap")
            yield c
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


def test_a_group_above_the_cap_is_read_once_for_what_fits(bigcap, expect):
    c = bigcap
    maxg = _one(c, "SELECT max(byte_length) FROM pgcolumnar.row_group "
                   "WHERE storage_id = pgcolumnar.get_storage_id('bigcap')")
    print(f"-- largest row group: {maxg} bytes, cap {CAP}")
    expect.at_least(maxg if isinstance(maxg, int) else 0, CAP + 1,
                    "premise: the fixture really has a row group above the cap")
    expect.num(_one(c, "SELECT count(*) FROM bigcap"), 20000, "premise: the table loaded every row")

    payload = "SELECT sum(length(payload)) FROM bigcap WHERE id BETWEEN 1 AND {}"
    expect.num(_index_scan(c, payload.format(1)), 1, "premise: one row is fetched through an index scan")
    expect.num(_index_scan(c, payload.format(10)), 1, "premise: ten rows are fetched through an index scan")
    b1, b10 = _bufs(c, payload.format(1)), _bufs(c, payload.format(10))
    print(f"-- buffers: 1 row = {b1}, 10 rows = {b10}")
    # both sides a measurement before any comparison (#418): a failed EXPLAIN reads as 0
    expect.at_least(b1, 101, "premise: fetching one row touched a measurable number of buffers")
    expect.at_least(b10, 101, "premise: fetching ten rows touched a measurable number of buffers")

    narrow = "SELECT sum(tag) FROM bigcap WHERE id BETWEEN 1 AND {}"
    expect.num(_index_scan(c, narrow.format(10)), 1, "premise: the narrow projection is fetched through an index scan")
    n1, n10 = _bufs(c, narrow.format(1)), _bufs(c, narrow.format(10))
    print(f"-- narrow projection buffers: 1 row = {n1}, 10 rows = {n10}")
    expect.at_least(n1, 1, "premise: the narrow projection touched a measurable number of buffers")
    expect.text(_ratio(n10, n1, 3), "within", "a narrow projection over a wide group is cached too (#433)")

    medium = "SELECT count(m1 || m2 || m3) FROM bigcap WHERE id BETWEEN 1 AND {}"
    expect.num(_index_scan(c, medium.format(10)), 1, "premise: the medium projection is fetched through an index scan")
    m1, m10 = _bufs(c, medium.format(1)), _bufs(c, medium.format(10))
    print(f"-- three medium columns from an oversized group: 1 row = {m1}, 10 rows = {m10}")
    expect.at_least(m1, 1, "premise: the medium projection touched a measurable number of buffers")
    expect.text(_ratio(m10, m1, 3), "within", "columns that fit are cached even when their group does not (#433)")


def test_a_wide_column_is_held_while_fetches_stay_in_its_group(bigcap, expect):
    c = bigcap
    payload = "SELECT sum(length(payload)) FROM bigcap WHERE id BETWEEN 1 AND {}"
    b1, b10 = _bufs(c, payload.format(1)), _bufs(c, payload.format(10))
    print(f"-- buffers: 1 row = {b1}, 10 rows = {b10}")
    # the payload alone decodes past the cap; before #2179 every fetch decoded it again (~10x)
    expect.text(_ratio(b10, b1, 3), "within",
                "a column wider than the cap is decoded once while fetches stay in its group (#2179)")


def test_a_group_left_and_revisited(bigcap, expect):
    c = bigcap
    expect.num(_index_scan(c, INTERLEAVED), 1, "premise: the interleaved fetch is an index scan on the second key")
    with _Sets(c, FORCE_INDEX):
        order = _one(c, f"SELECT string_agg(id::text, ' ') FROM (SELECT id FROM bigcap WHERE {KEXPR} BETWEEN 10 AND 200) s")
    expect.text(order, " ".join(str(i) for i in [*range(1, 11), 10001, *range(11, 21)]),
                "premise: the interleaved fetch leaves the first group for one row and comes back")
    b1 = _bufs(c, "SELECT sum(length(payload)) FROM bigcap WHERE id BETWEEN 1 AND 1")
    bi = _bufs(c, INTERLEAVED)
    print(f"-- interleaved fetch buffers: {bi}, one row {b1}")
    # three visits decode the payload three times; per fetch was 21, no re-hold on return 12
    expect.text(_ratio(bi, b1, 5), "within",
                "a group left and then revisited decodes its wide column once per visit (#2179)")


def _held_past_cap(c, sql):
    """-> how many fetch-cache columns are over the cap once `sql` is done, read in the
    same transaction, where the cache lives."""
    with c.transaction():
        with _Sets(c, FORCE_INDEX):
            c.execute(sql).fetchall()
            return _one(c, "SELECT count(*) FROM pg_backend_memory_contexts "
                           f"WHERE name = 'columnar fetch column' AND total_bytes > {CAP}")


def test_only_one_group_holds_a_column_past_the_cap(bigcap, expect):
    c = bigcap
    # ends on the return to the first group: its payload, nothing of the second
    expect.num(_held_past_cap(c, INTERLEAVED), 1,
               "only the group being fetched holds a column wider than the cap (#2179)")



def test_an_update_of_every_row_over_wide_groups(bigcap, expect):
    c = bigcap
    wide = "(SELECT string_agg(md5((g * 10000 + s)::text), '') FROM generate_series(1, 8192) s)"
    c.execute("DROP TABLE IF EXISTS bigupd, bigupd_h")
    c.execute("CREATE TABLE bigupd (id int, v text) USING pgcolumnar")
    c.execute("SELECT pgcolumnar.set_options('bigupd', compression => 'none')")
    c.execute("CREATE TABLE bigupd_h (id int, v text)")
    c.execute(f"INSERT INTO bigupd_h SELECT g, {wide} FROM generate_series(1, 340) g")
    # one INSERT per group: a statement's rows flush when it ends
    for lo, hi in ((0, 140), (140, 280), (280, 340)):
        c.execute(f"INSERT INTO bigupd SELECT * FROM bigupd_h WHERE id > {lo} AND id <= {hi}")

    expect.text(_one(c, f"SELECT count(*) || ',' || count(*) FILTER (WHERE row_count * 262144 > {CAP}) "
                        "FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('bigupd')"),
                "3,2", "premise: the UPDATE fixture is three groups, two of them wider than the cap")
    expect.text(_one(c, "SELECT (SELECT count(*) FROM bigupd WHERE length(v) = 262144) || ',' || "
                        "(SELECT count(*) FROM bigupd_h WHERE length(v) = 262144)"),
                "340,340", "premise: every value of the UPDATE fixture is 256 KB, in both tables")
    # _ratio refuses a zero side, so a failed read of the pages cannot pass the arm
    pages = _one(c, "SELECT pg_relation_size('bigupd') / 8192")

    # the ModifyTable node's Buffers line comes first and is inclusive
    ubufs = 0
    c.execute("SET statement_timeout = '300s'")
    try:
        lines = [r[0] for r in c.execute("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT) "
                                         "UPDATE bigupd SET id = id + 1000")]
    except psycopg.Error as exc:
        lines = [query_error(exc.diag.message_primary)]
    finally:
        c.execute("RESET statement_timeout")
    first = next((ln for ln in lines if "Buffers:" in ln), "")
    for tok in first.split():
        if tok.startswith(("shared", "read", "hit")):
            digits = "".join(ch for ch in tok if ch.isdigit())
            if digits:
                ubufs += int(digits)
    c.execute("UPDATE bigupd_h SET id = id + 1000")
    print(f"-- UPDATE of every row: {ubufs} buffers, {pages} pages")
    # 2.13x measured; before #2179 116.6x, every row reading its group again
    expect.text(_ratio(ubufs, pages if isinstance(pages, int) else 0, 4), "within",
                "an UPDATE of every row reads each group wider than the cap a bounded number of times (#2179)")

    digest = "SELECT md5(string_agg(id || ':' || md5(v), ',' ORDER BY id)) FROM {}"
    expect.hash(_one(c, digest.format("bigupd")), _one(c, digest.format("bigupd_h")),
                "an UPDATE across groups wider than the cap leaves heap's rows, by hash (#2179)")
    expect.text(_one(c, "SELECT count(*) || ',' || count(DISTINCT id) || ',' || min(id) || ',' || max(id) FROM bigupd"),
                "340,340,1001,1340", "an UPDATE across groups wider than the cap leaves each row once, updated (#2179)")


def test_a_fetch_into_a_new_group_drops_every_column_held_past_the_cap(bigcap, expect):
    c = bigcap
    # two columns that each decode past the cap, from the UPDATE fixture's 256 KB values;
    # ids renumbered from 1001 as the shell's are after its UPDATE
    src = "(SELECT (row_number() OVER (ORDER BY id) + 1000)::int AS id, v FROM bigupd_h) s"
    c.execute("DROP TABLE IF EXISTS twowide")
    c.execute("CREATE TABLE twowide (id int, v text, w text) USING pgcolumnar")
    c.execute("SELECT pgcolumnar.set_options('twowide', compression => 'none')")
    c.execute(f"INSERT INTO twowide SELECT id, v, v FROM {src} WHERE id <= 1140")
    c.execute(f"INSERT INTO twowide SELECT id, v, v FROM {src} WHERE id > 1140 AND id <= 1280")
    c.execute("CREATE INDEX twowide_id ON twowide (id)")
    c.execute("ANALYZE twowide")
    twowide = "SELECT sum(length(v) + length(w)) FROM twowide WHERE id IN (1001, 1002, 1141)"
    expect.text(_one(c, f"SELECT count(*) || ',' || count(*) FILTER (WHERE row_count * 262144 > {CAP}) "
                        "FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('twowide')"),
                "2,2", "premise: the two-column fixture is two groups whose two columns each decode past the cap")
    expect.num(_index_scan(c, twowide), 1, "premise: the two-column fetch is an index scan")
    with _Sets(c, FORCE_INDEX):
        total = _one(c, twowide)
    expect.num(total, 3 * 2 * 262144, "premise: the two-column fetch reads three full rows")
    # ends on the first fetch into the second group, a miss: its two columns, none of the first's.
    # No release on a miss holds 4; dropping only the first column found holds 3.
    expect.num(_held_past_cap(c, twowide), 2,
               "a fetch into a new group drops every column the last group held past the cap (#2179)")


def test_caching_changes_no_row(bigcap, expect):
    c = bigcap
    row = "md5(string_agg(id || ':' || tag || ':' || m1 || m2 || m3 || ':' || md5(payload), ',' ORDER BY id))"
    expect.text(str(_one(c, f"SELECT {row} FROM bigcap WHERE id BETWEEN 1 AND 10")),
                str(_one(c, f"SELECT {row} FROM (SELECT * FROM bigcap ORDER BY id LIMIT 10) s")),
                "the fetched rows are the right rows")
    expect.num(_one(c, "SELECT count(*) FROM bigcap WHERE length(payload) <> 8192"), 0,
               "every payload survived the round trip at full length")
