"""Megabyte-scale values are stored exactly (#1341). The pytest twin of
`test/large_values.sh`, every check by the shell's name.

A columnar table has no TOAST table: the writer detoasts each value and stores it
inline. Each value goes into heap first and is copied to a columnar table, and the
two must agree on each value's length and md5: 1 MB and two 16 MB incompressible
values and a 200 MB compressible one, then an UPDATE that takes a value heap has
TOASTed.

Rows whose column passes 1 GB in one row group, or in one chunk group, load and are
stored exactly (#2071), also when they are copied from heap, which stores them
compressed: the writer closes a row group early instead of building a buffer past
what one allocation may hold, so the 8 KB rows make row groups just under 256 MiB. An opt-in arm does the same with about
1.1 GB of incompressible text and compression off; before #2071 that INSERT failed
with 54000. That arm needs several GB of memory, so it is opt-in, as the shell's is:
it runs only with PGC_RUN_OVER_1GB=1, and otherwise declines as UNMET_PRECONDITION,
which expected_unrunnable.txt lists for every major (#432, the same shape as
test_objstore_s3_read.py's real-S3 arm).

A single row may take at most 1056964608 bytes uncompressed, and a value in a column
whose zone map keeps a minimum and a maximum half that (#2178). A row past either
limit is refused with 54000 before anything is buffered: both sides of each limit
under pgcolumnar.row_bytes_limit_test, a test setting that lowers it; a savepoint
rollback past refused rows, against a control, so a refused row leaves nothing and
reserves no row numbers; and the real limits one byte over, copied from heap, with
the backend's peak memory under 256 MB. An opt-in arm loads a lone 400 MB row with
parallel_flush on, which flushes serially; it and its premise decline without
PGC_RUN_OVER_1GB=1, as the 1.1 GB arm does.
"""
import os

import psycopg


def _one(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def _mb(n, salt):
    return f"(SELECT string_agg(md5(g::text || '{salt}'), '') FROM generate_series(1, {n} * 32768) g)"


OVER = "1.1 GB of incompressible text in one chunk group's rows loads, and the server stays up"
DIGEST = "SELECT string_agg(id || ':' || length(big) || ':' || md5(big), ' ' ORDER BY id) FROM "


def test_megabyte_values_are_stored_exactly(pgc_conn, expect):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE lv_heap (id int, big text)")
        cur.execute("CREATE TABLE lv (id int, big text) USING pgcolumnar")
        cur.execute(f"INSERT INTO lv_heap VALUES (1, {_mb(1, 'a')}), (2, {_mb(16, 'b')}), (3, {_mb(16, 'c')}), "
                    f"(4, repeat('z', 200 * 1024 * 1024))")
    expect.text(_one(pgc_conn, "SELECT string_agg(length(big)::text, ',' ORDER BY id) FROM lv_heap"),
                "1048576,16777216,16777216,209715200",
                "premise: heap holds a 1 MB, two 16 MB and a 200 MB value")
    with pgc_conn.cursor() as cur:
        cur.execute("INSERT INTO lv SELECT * FROM lv_heap")
    expect.text(_one(pgc_conn, DIGEST + "lv"), _one(pgc_conn, DIGEST + "lv_heap"),
                "the values copied into a columnar table are stored exactly, by length and md5")

    with pgc_conn.cursor() as cur:
        cur.execute("UPDATE lv_heap SET big = big || 'x' WHERE id = 2")
    expect.text(str(_one(pgc_conn, "SELECT pg_column_size(big) < length(big) OR pg_column_size(big) > 8192 "
                                   "FROM lv_heap WHERE id = 2")),
                "True", "premise: heap stores the new 16 MB value TOASTed, not inline")
    with pgc_conn.cursor() as cur:
        cur.execute("UPDATE lv SET big = h.big FROM lv_heap h WHERE lv.id = h.id AND h.id = 2")
    expect.text(_one(pgc_conn, DIGEST + "lv WHERE id = 2"), _one(pgc_conn, DIGEST + "lv_heap WHERE id = 2"),
                "an UPDATE that takes a TOASTed heap value stores it exactly in the columnar row")
    expect.text(_one(pgc_conn, DIGEST + "lv WHERE id <> 2"), _one(pgc_conn, DIGEST + "lv_heap WHERE id <> 2"),
                "and the other rows are unchanged")


def _load(conn, sql):
    """The INSERT's command tag. A failed load raises, so the test fails on the
    server's own error rather than on a comparison."""
    with conn.cursor() as cur:
        cur.execute(sql)
        return f"INSERT 0 {cur.rowcount}"


def _summary(conn, table, value_sql):
    return _one(conn, f"SELECT count(*) || ',' || sum(id) || ',' || sum(length(t)) || ',' "
                      f"|| count(*) FILTER (WHERE t <> {value_sql}) FROM {table}")


def _premise_default_limits(conn, expect):
    expect.text(_one(conn, "SELECT current_setting('pgcolumnar.stripe_row_limit') || ',' "
                           "|| current_setting('pgcolumnar.chunk_group_row_limit')"),
                "150000,10000",
                "premise: the row limits are the defaults, 150000 per row group and 10000 per chunk group")
    with conn.cursor() as cur:
        cur.execute("SET statement_timeout = '600s'")


def test_rows_past_1gb_per_row_group_load(pgc_conn, expect):
    """#2071. The writer used to cut row groups by row count alone. With the default
    limits, 150000 rows of 8 KB put 1.2 GB of one column into one buffer, and the
    INSERT failed with "string buffer exceeds maximum allowed length". The values
    compress to almost nothing.

    A row of 8 KB measures 8012 bytes (8000, a 4-byte header, a 4-byte int), and
    33504 x 8012 = 268434048 is the most rows under the 256 MiB cap (268435456). So
    the row-group shape pins the cap's value, and that the byte count goes back to 0
    after each flush: without that, every row group after the first holds one row."""
    _premise_default_limits(pgc_conn, expect)
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE lv_rg (id int, t text) USING pgcolumnar")
    tag = _load(pgc_conn, "INSERT INTO lv_rg SELECT g, repeat('y', 8000) FROM generate_series(1, 150000) g")
    got = _summary(pgc_conn, "lv_rg", "repeat('y', 8000)")
    expect.text(f"{tag}|{got}",
                "INSERT 0 150000|150000,11250075000,1200000000,0",
                "150000 rows of 8 KB text, 1.2 GB for one row group, load and are stored exactly")
    expect.text(_one(pgc_conn, "SELECT count(*) || ',' || min(rowcount) || ',' || max(rowcount) "
                               "FROM pgcolumnar.stats('lv_rg')"),
                "5,15984,33504",
                "the 8 KB rows make 5 row groups of 15984 to 33504 rows: the cap closes each one just under 256 MiB")
    with pgc_conn.cursor() as cur:
        cur.execute("DROP TABLE lv_rg")


def test_rows_past_1gb_per_chunk_group_load(pgc_conn, expect):
    """#2071. With the default limits, 10000 rows of 120 KB put 1.2 GB of one column
    into one chunk group's value stream, and the INSERT failed with "string buffer
    exceeds maximum allowed length". A test of its own, so a failed 8 KB load does not
    hide this one."""
    _premise_default_limits(pgc_conn, expect)
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE lv_cg (id int, t text) USING pgcolumnar")
    tag = _load(pgc_conn, "INSERT INTO lv_cg SELECT g, repeat('x', 120000) FROM generate_series(1, 10000) g")
    got = _summary(pgc_conn, "lv_cg", "repeat('x', 120000)")
    expect.text(f"{tag}|{got}",
                "INSERT 0 10000|10000,50005000,1200000000,0",
                "10000 rows of 120 KB text, 1.2 GB for one chunk group, load and are stored exactly")
    with pgc_conn.cursor() as cur:
        cur.execute("DROP TABLE lv_cg")


def test_compressed_heap_rows_past_1gb_load(pgc_conn, expect):
    """#2071. The same 1.2 GB copied from heap, which stores each 8 KB value
    compressed to about 100 bytes. The writer detoasts every value before it encodes
    it, so the cap must count a value at its raw size, not at the size it is stored
    at in the source."""
    with pgc_conn.cursor() as cur:
        cur.execute("SET statement_timeout = '600s'")
        cur.execute("CREATE TABLE lv_hz (id int, t text)")
        cur.execute("INSERT INTO lv_hz SELECT g, repeat('y', 8000) FROM generate_series(1, 150000) g")
        cur.execute("CREATE TABLE lv_hc (id int, t text) USING pgcolumnar")
    expect.text(str(_one(pgc_conn, "SELECT sum(pg_column_size(t)) < 20000000 FROM lv_hz")), "True",
                "premise: heap stores the 150000 values of 8 KB compressed, under 20 MB in all")
    tag = _load(pgc_conn, "INSERT INTO lv_hc SELECT * FROM lv_hz")
    got = _summary(pgc_conn, "lv_hc", "repeat('y', 8000)")
    expect.text(f"{tag}|{got}",
                "INSERT 0 150000|150000,11250075000,1200000000,0",
                "150000 rows of 8 KB text that heap stores compressed, copied to columnar, load and are stored exactly")
    with pgc_conn.cursor() as cur:
        cur.execute("DROP TABLE lv_hz, lv_hc")


def test_incompressible_text_past_1gb_loads(pgc_cluster, expect):
    """About 1.1 GB of incompressible text in one chunk group's rows, compression off,
    so no codec makes the data smaller (#2071; before it, the INSERT failed with 54000).
    A failure is read as its SQLSTATE, and the table and the server are read on fresh
    connections, so a crash is not a pass."""
    if os.environ.get("PGC_RUN_OVER_1GB", "0") != "1":
        expect.cannot_run("UNMET_PRECONDITION",
                          "PGC_RUN_OVER_1GB is not 1; the arm needs several GB of memory",
                          name=OVER)
        return
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
        c.execute("DROP TABLE IF EXISTS lv_huge")
        c.execute("CREATE TABLE lv_huge (id int, big text) USING pgcolumnar")
    state = "committed"
    try:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
            c.execute("SET statement_timeout = '900s'")
            c.execute("SET pgcolumnar.compression = none")
            c.execute("INSERT INTO lv_huge SELECT k, " + _mb(1, "k' || k || '")
                      + " FROM generate_series(1, 1100) k")
    except psycopg.Error as exc:
        state = exc.sqlstate or "no SQLSTATE"

    def fresh(sql):
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True, connect_timeout=10) as c:
                return str(c.execute(sql).fetchone()[0])
        except psycopg.Error as exc:
            return f"unreachable ({str(exc).splitlines()[0]})"

    got = fresh("SELECT count(*) || ',' || sum(length(big)) FROM lv_huge")
    expect.text(f"{state}|{got}|{fresh('SELECT 1')}", "committed|1100,1153433600|1", OVER)


# ---- the row size limit (#2178) ------------------------------------------------------
# A row's values may take at most 1056964608 bytes uncompressed (1 GiB less 16 MiB),
# and a value in a column whose zone map keeps a minimum and a maximum half that,
# 528482304. A value counts with its 4-byte header: a text of n characters is n + 4.
# Before #2178 such a row failed partway through its flush with PostgreSQL's raw
# buffer error, or loaded at many times its size in memory; the writer now measures
# the row first and refuses it with 54000. Both sides of each limit are reached with
# pgcolumnar.row_bytes_limit_test lowered to 1200000; the real limits are refused one
# byte over, copying from heap, and the backend's peak memory must stay under 256 MB.

LIM = "SET pgcolumnar.row_bytes_limit_test = 1200000"
HWM = ("SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\\s*(\\d+)')::bigint < 262144")
OVR = "(NULL, repeat('a', 399996), repeat('b', 399996), repeat('c', 399997))"
LVLEN = ("SELECT count(*) || ',' || coalesce(sum(4 + octet_length(a) + octet_length(b) + octet_length(c) + 12), 0) "
         "FROM lv_lim")
PAR = "with parallel_flush on, a row of one 400 MB text value loads and flushes serially"
PARP = "premise: with parallel_flush on, a one-row INSERT into the same shape of table flushes in parallel"


class _Session:
    """Statements run in order on one fresh connection, in the test's schema, the way
    one psql session runs its -c list: an error ends only its statement. Keeps every
    error's SQLSTATE, the last error, the last value a query returned, and the notices
    (where the DEBUG1 dispatch line arrives)."""

    def __init__(self, conn, *stmts):
        schema = _one(conn, "SELECT current_schema()")
        self.states, self.err, self.last, self.notices = [], None, None, []
        with psycopg.connect(_dsn(conn), autocommit=True,
                             options=f"-c search_path={schema},public") as c:
            c.add_notice_handler(lambda d: self.notices.append(d.message_primary or ""))
            for sql in stmts:
                try:
                    cur = c.execute(sql)
                    if cur.description:
                        self.last = cur.fetchone()[0]
                except psycopg.Error as exc:
                    self.states.append(exc.sqlstate or "none")
                    self.err = exc

    def error(self):
        if self.err is None:
            return "ok"
        return f"{self.err.sqlstate}|{self.err.diag.message_primary}"

    def detail_hint(self):
        if self.err is None:
            return "no error"
        return f"{self.err.diag.message_detail}|{self.err.diag.message_hint}"

    def dispatch(self):
        lines = [n for n in self.notices if "parallel_flush dispatch:" in n]
        return lines[-1].rsplit("-> ", 1)[-1] if lines else "no dispatch line"


def _dsn(conn):
    info = conn.info
    return f"host={info.host} port={info.port} dbname={info.dbname} user={info.user}"


def _crashes(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return f"crash count unreadable: {exc}"


def test_the_row_size_limit_under_a_lowered_setting(pgc_conn, expect):
    """Both sides of each limit, under pgcolumnar.row_bytes_limit_test = 1200000, so
    one value may take 600000. Then one transaction refuses a single row and the second
    row of a two-row INSERT, each rolled back to a savepoint; a control does the same
    without the refused rows, so the item pointers agree only if a refused row reserves
    no row numbers."""
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE lv_lim (id int, a text, b text, c text) USING pgcolumnar")
        cur.execute("CREATE TABLE lv_val (v text) USING pgcolumnar")
        cur.execute("CREATE TABLE lv_js (j json) USING pgcolumnar")
        cur.execute("CREATE TABLE lv_sp (k text, a text, b text, c text) USING pgcolumnar")
        cur.execute("CREATE TABLE lv_spc (k text, a text, b text, c text) USING pgcolumnar")
    setting = "SELECT current_setting('pgcolumnar.row_bytes_limit_test')"
    expect.text(f"{_one(pgc_conn, setting)}|{_Session(pgc_conn, LIM, setting).last}",
                "0|1200000", "premise: pgcolumnar.row_bytes_limit_test is 0 by default and 1200000 once set")

    s = _Session(pgc_conn, LIM, "INSERT INTO lv_lim VALUES (1, repeat('a', 399992), repeat('b', 399996), repeat('c', 399996))")
    expect.text(f"{s.error()}|{_one(pgc_conn, LVLEN)}", "ok|1,1200000",
                "under a 1200000-byte limit, a row of exactly 1200000 bytes, an int and three text values, loads")
    s = _Session(pgc_conn, LIM, "INSERT INTO lv_lim VALUES (1, repeat('a', 399992), repeat('b', 399996), repeat('c', 399997))")
    expect.text(s.error(), '54000|row is too big for pgcolumnar table "lv_lim": size 1200001, maximum size 1200000',
                "a row one byte over the limit is refused with 54000, naming the table, the row's size and the limit")
    expect.text(s.detail_hint(),
                'The size counts each value uncompressed. The largest value is in column "c", 400001 bytes.'
                '|Store the largest values in a heap table, or split the row across tables.',
                "the row refusal's detail names the largest value's column and size, and its hint says where such values go")
    s = _Session(pgc_conn, LIM, "INSERT INTO lv_lim VALUES (1, repeat('a', 399993), repeat('b', 399996), repeat('c', 399996))")
    expect.text(f"{s.error()}|{s.err.diag.message_detail if s.err else 'no error'}",
                '54000|row is too big for pgcolumnar table "lv_lim": size 1200001, maximum size 1200000'
                '|The size counts each value uncompressed. The largest value is in column "b", 400000 bytes.',
                "when two values tie for the largest, the row refusal's detail names the first one's column")
    same = _one(pgc_conn, "SELECT md5(id || a || b || c) = md5(1 || repeat('a', 399992) || repeat('b', 399996) || repeat('c', 399996)) "
                          "FROM lv_lim")
    expect.text(f"{_one(pgc_conn, LVLEN)}|{same}", "1,1200000|True", "the table holds only the row at the limit, intact")

    s = _Session(pgc_conn, LIM, "INSERT INTO lv_val VALUES (repeat('v', 599996))")
    got = _one(pgc_conn, "SELECT count(*) || ',' || sum(octet_length(v) + 4) FROM lv_val")
    expect.text(f"{s.error()}|{got}",
                "ok|1,600000", "a text value of exactly half the limit, 600000 bytes, loads")
    s = _Session(pgc_conn, LIM, "INSERT INTO lv_val VALUES (repeat('v', 599997))")
    expect.text(s.error(), '54000|value in column "v" of pgcolumnar table "lv_val" is too big: size 600001, maximum size 600000',
                "a text value one byte over half the limit is refused with 54000, naming the column, the table, its size and the maximum")
    expect.text(s.detail_hint(),
                "A column with a minimum and a maximum in its zone map holds a value of at most half the 1200000 bytes a "
                "row may take, because the zone map stores the value twice.|Store values this large in a heap table.",
                "the value refusal's detail gives the row limit and why half of it, and its hint says where such values go")
    expect.text(str(_one(pgc_conn, "SELECT count(*) FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod "
                                   "WHERE m.amname = 'btree' AND c.opcdefault AND c.opcintype = 'json'::regtype")),
                "0", "premise: json has no default btree operator class, so a json column's zone map keeps no minimum or maximum")
    s = _Session(pgc_conn, LIM, "INSERT INTO lv_js VALUES (('\"' || repeat('j', 899994) || '\"')::json)")
    got = _one(pgc_conn, "SELECT count(*) || ',' || sum(octet_length(j::text) + 4) FROM lv_js")
    expect.text(f"{s.error()}|{got}",
                "ok|1,900000", "a json value of 900000 bytes, over half the limit and under it, loads")

    s = _Session(pgc_conn, LIM, "BEGIN", "INSERT INTO lv_sp VALUES ('k1', NULL, NULL, NULL)", "SAVEPOINT s",
                 f"INSERT INTO lv_sp VALUES {OVR}", "ROLLBACK TO SAVEPOINT s",
                 f"INSERT INTO lv_sp VALUES ('x', NULL, NULL, NULL), {OVR}", "ROLLBACK TO SAVEPOINT s",
                 "INSERT INTO lv_sp VALUES ('k2', NULL, NULL, NULL)", "COMMIT")
    c = _Session(pgc_conn, LIM, "BEGIN", "INSERT INTO lv_spc VALUES ('k1', NULL, NULL, NULL)", "SAVEPOINT s",
                 "ROLLBACK TO SAVEPOINT s",
                 "INSERT INTO lv_spc VALUES ('x', NULL, NULL, NULL), ('y', NULL, NULL, (1 / (0 * random())::int)::text)",
                 "ROLLBACK TO SAVEPOINT s", "INSERT INTO lv_spc VALUES ('k2', NULL, NULL, NULL)", "COMMIT")
    rows = _one(pgc_conn, "SELECT string_agg(k, ',' ORDER BY k) || ',' || count(a) FROM lv_sp")
    expect.text(f"{','.join(s.states)}|{s.error()}|{rows}",
                '54000,54000|54000|row is too big for pgcolumnar table "lv_sp": size 1200001, maximum size 1200000|k1,k2,0',
                "after ROLLBACK TO SAVEPOINT past two refused rows, the transaction commits the rows around them and nothing of either statement")
    ctl = _one(pgc_conn, "SELECT string_agg(k, ',' ORDER BY k) FROM lv_spc")
    used = _one(pgc_conn, "SELECT (max(ctid) > '(1,0)'::tid) FROM lv_spc")
    expect.text(f"{c.error()}|{ctl}|{used}",
                "22012|division by zero|k1,k2|True", "premise: the control's rows are the same, and its first write in the savepoint used up row numbers")
    expect.text(_one(pgc_conn, "SELECT string_agg(k || ctid::text, ',' ORDER BY k) FROM lv_sp"),
                _one(pgc_conn, "SELECT string_agg(k || ctid::text, ',' ORDER BY k) FROM lv_spc"),
                "a refused row reserves no row numbers: each row's item pointer equals the control's")


def test_the_real_row_size_limits_refuse_before_reading(pgc_cluster, pgc_conn, expect):
    """The real limits, one byte over, copied from heap, where the values are stored
    compressed. Heap's UPDATEs keep each value TOASTed on its own; one INSERT of all
    three would build a tuple past 1 GB. A refusal reads only the values' headers, so
    the backend's peak memory stays under 256 MB, less than any one value."""
    crashes0 = _crashes(pgc_cluster)
    with pgc_conn.cursor() as cur:
        cur.execute("SET statement_timeout = '600s'")
        cur.execute("CREATE TABLE lv_rowh (a text, b text, c text)")
        cur.execute("CREATE TABLE lv_row (a text, b text, c text) USING pgcolumnar")
        cur.execute("CREATE TABLE lv_oneh (v text)")
        cur.execute("CREATE TABLE lv_one (v text) USING pgcolumnar")
        cur.execute("INSERT INTO lv_rowh (a) VALUES (repeat('a', 352321532))")
        cur.execute("UPDATE lv_rowh SET b = repeat('b', 352321532)")
        cur.execute("UPDATE lv_rowh SET c = repeat('c', 352321533)")
        cur.execute("INSERT INTO lv_oneh VALUES (repeat('v', 528482301))")
    heap = (f"{_one(pgc_conn, 'SELECT sum(octet_length(a) + octet_length(b) + octet_length(c) + 12) || chr(44) || (sum(pg_column_size(a) + pg_column_size(b) + pg_column_size(c)) < 50000000) FROM lv_rowh')}|"
            f"{_one(pgc_conn, 'SELECT sum(octet_length(v) + 4) || chr(44) || (sum(pg_column_size(v)) < 50000000) FROM lv_oneh')}")
    expect.text(heap, "1056964609,true|528482305,true",
                "premise: heap holds a row of 1056964609 bytes uncompressed and a text value of 528482305, under 50 MB stored")
    expect.text(str(_Session(pgc_conn, HWM).last), "True",
                "premise: a fresh backend's peak memory is under 256 MB, less than any of the values")

    s = _Session(pgc_conn, "SET statement_timeout = '60s'", "INSERT INTO lv_row SELECT * FROM lv_rowh", HWM)
    expect.text(f"{s.error()}|{s.detail_hint()}",
                '54000|row is too big for pgcolumnar table "lv_row": size 1056964609, maximum size 1056964608'
                '|The size counts each value uncompressed. The largest value is in column "c", 352321537 bytes.'
                '|Store the largest values in a heap table, or split the row across tables.',
                "a row one byte over the 1056964608-byte limit, copied from heap, is refused with 54000, naming the table, its size and the limit")
    expect.text(str(s.last), "True",
                "the row refusal comes before any value is read: the backend's peak memory stays under 256 MB")
    s = _Session(pgc_conn, "SET statement_timeout = '60s'", "INSERT INTO lv_one SELECT * FROM lv_oneh", HWM)
    expect.text(s.error(), '54000|value in column "v" of pgcolumnar table "lv_one" is too big: size 528482305, maximum size 528482304',
                "a text value one byte over the 528482304-byte maximum, copied from heap, is refused with 54000, naming the column, the table, its size and the maximum")
    expect.text(str(s.last), "True",
                "the value refusal comes before the value is read: the backend's peak memory stays under 256 MB")
    crashes1 = _crashes(pgc_cluster)
    died = crashes1 - crashes0 if isinstance(crashes0, int) and isinstance(crashes1, int) else f"{crashes0}/{crashes1}"
    expect.text(f"{_one(pgc_conn, 'SELECT (SELECT count(*) FROM lv_row) || chr(44) || (SELECT count(*) FROM lv_one)')}|{died}",
                "0,0|0", "the refused rows leave both tables empty, and no backend died")


def _opted_in():
    return os.environ.get("PGC_RUN_OVER_1GB", "0") == "1"


def test_parallel_flush_premise_for_the_lone_row_arm(pgc_conn, expect):
    """The premise of the next test: with parallel_flush on, a one-row INSERT into a
    table of that shape flushes in parallel, so its serial flush is the cap's doing.
    Opt-in with the arm it premises."""
    if not _opted_in():
        expect.cannot_run("UNMET_PRECONDITION",
                          "PGC_RUN_OVER_1GB is not 1; the arm it premises needs several GB of memory", name=PARP)
        return
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE lv_parp (id int, v text) USING pgcolumnar")
    s = _Session(pgc_conn, "SET client_min_messages = debug1", "SET pgcolumnar.parallel_flush = on",
                 "INSERT INTO lv_parp VALUES (1, 'p')")
    expect.text(s.dispatch(), "parallel", PARP)


def test_a_lone_row_past_256mib_flushes_serially_under_parallel_flush(pgc_conn, expect):
    """With parallel_flush on, a row of one 400 MB value loads, because a row past
    256 MiB flushes serially (#2178). The parallel path copies a column's values and
    its minimum and maximum into one buffer, three times 400 MB, which failed with
    54000 before. It needs several GB of memory, so it is opt-in."""
    if not _opted_in():
        expect.cannot_run("UNMET_PRECONDITION",
                          "PGC_RUN_OVER_1GB is not 1; the arm needs several GB of memory", name=PAR)
        return
    with pgc_conn.cursor() as cur:
        cur.execute("SET statement_timeout = '900s'")
        cur.execute("CREATE TABLE lv_parh (id int, v text)")
        cur.execute("CREATE TABLE lv_par (id int, v text) USING pgcolumnar")
        cur.execute("INSERT INTO lv_parh VALUES (1, repeat('p', 419430400))")
    s = _Session(pgc_conn, "SET statement_timeout = '900s'", "SET client_min_messages = debug1",
                 "SET pgcolumnar.parallel_flush = on", "INSERT INTO lv_par SELECT * FROM lv_parh")
    got = _one(pgc_conn, "SELECT count(*) || ',' || sum(length(v)) || ',' || bool_and(v = repeat('p', 419430400)) FROM lv_par")
    expect.text(f"{s.error()}|{s.dispatch()}|{got}|{_Session(pgc_conn, 'SELECT 1').last}",
                "ok|serial|1,419430400,true|1", PAR)
