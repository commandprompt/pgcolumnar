"""A columnar table writes the native format, judged by the catalog rows it produces,
and DROP clears them (#1341). The pytest twin of `test/native_writer.sh`, every check
by the shell's name.

5000 rows, a quarter of them NULL in v, under a 1000-row stripe limit: one storage row
at format version 2 with 1024-value vectors, five row groups holding 5000 rows, and ten
column chunks (five groups, two columns) counting 10000 values. Dropping the table
deletes the storage, row-group and column-chunk rows for its storage id. The first test
reads no data back; native_roundtrip does that.

The second test is #2073: the writer refuses row numbers past the item-pointer
range rather than wrapping the block number, and pgcolumnar.row_tid refuses them too.
It does read the table back, to show that no row number wrapped. The third test
reserves a run that ends exactly at the largest row number, and one row number more.
"""

import psycopg
import pytest


def _one(cur, sql):
    cur.execute(sql)
    return cur.fetchone()[0]


def test_the_native_writer_by_its_catalog_rows(pgc_conn, expect):
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE nw (id int, v text) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('nw', stripe_row_limit => 1000)")
        cur.execute("INSERT INTO nw SELECT g, CASE WHEN g % 4 = 0 THEN NULL ELSE 'v'||g END "
                    "FROM generate_series(1, 5000) g")
        sid = _one(cur, "SELECT pgcolumnar.get_storage_id('nw')")
        of = lambda sql: _one(cur, sql.format(sid=sid))  # noqa: E731
        expect.num(of("SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = {sid}"), 1,
                   "native storage row written")
        expect.num(of("SELECT format_version FROM pgcolumnar.storage WHERE storage_id = {sid}"), 2,
                   "native format version recorded")
        expect.num(of("SELECT vector_length FROM pgcolumnar.storage WHERE storage_id = {sid}"), 1024,
                   "native vector length recorded")
        expect.num(of("SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = {sid}"), 5,
                   "native row groups (5000 rows / 1000 limit)")
        expect.num(int(of("SELECT sum(row_count) FROM pgcolumnar.row_group WHERE storage_id = {sid}")), 5000,
                   "native row-group row total")
        expect.num(of("SELECT count(*) FROM pgcolumnar.column_chunk WHERE storage_id = {sid}"), 10,
                   "native column chunks (5 groups x 2 cols)")
        expect.num(int(of("SELECT sum(value_count) FROM pgcolumnar.column_chunk WHERE storage_id = {sid}")), 10000,
                   "native column-chunk value total")

        cur.execute("DROP TABLE nw")
        expect.num(of("SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = {sid}"), 0,
                   "drop clears native storage row")
        expect.num(of("SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = {sid}"), 0,
                   "drop clears native row groups")
        expect.num(of("SELECT count(*) FROM pgcolumnar.column_chunk WHERE storage_id = {sid}"), 0,
                   "drop clears native column chunks")


def test_row_numbers_past_the_item_pointer_range_are_refused(pgc_conn, expect):
    """#2073. A row number maps to an item pointer whose block number holds 32 bits,
    so there is a largest row number. A transaction reserves stripe_row_limit row
    numbers when it starts writing, so once fewer than that are left the 583rd row's
    reservation must be refused with 54000 (program limit exceeded). Before the fix it
    was accepted: its block number wrapped, its item pointer fell below the rows before
    it, and an index scan missed it. pgcolumnar.vacuum renumbers the rows, so inserts
    work again after it. Since #2180 a short transaction gives back the row numbers it
    did not use, so 582 single-row transactions no longer reach the end: the test hook
    pgcolumnar.reserve_row_numbers_test moves the next row number to 1000 before the
    end after them, as the shell does.

    pgcolumnar.row_tid maps a row number by the same arithmetic, and any role may call
    it. It must refuse a row number at or past the limit with 22003, as it refuses one
    below 1. The largest row number, 1249835482844, is the last offset (291) of block
    MaxBlockNumber (4294967294). It is checked last: on a build with assertions, a
    row_tid without the check fails an Assert and restarts the server.
    """
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE nw_rn (id int, v text) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('nw_rn', stripe_row_limit => 2147483647)")
        cur.execute("CREATE INDEX nw_rn_id ON nw_rn (id)")
        # autocommit: every INSERT is its own transaction and its own reservation
        for i in range(1, 583):
            cur.execute("INSERT INTO nw_rn VALUES (%s, %s)", (i, f"v{i}"))
        cur.execute("SELECT pgcolumnar.reserve_row_numbers_test('nw_rn', 1249835481845)")
        with pytest.raises(psycopg.Error) as refused:
            cur.execute("INSERT INTO nw_rn VALUES (583, 'v583')")
        expect.sqlstate(refused.value, "54000",
                        "a reservation past the largest row number is refused (54000)")
        expect.num(_one(cur, "SELECT count(*) FROM nw_rn"), 582,
                   "the rows committed before the refusal are kept")
        expect.num(_one(cur, "SELECT count(*) FROM (SELECT ctid, lag(ctid) OVER (ORDER BY id) AS p "
                             "FROM nw_rn) s WHERE ctid <= p"), 0,
                   "no committed row's item pointer wraps below the row before it")
        cur.execute("BEGIN")
        for guc in ("pgcolumnar.enable_custom_scan", "enable_seqscan", "enable_bitmapscan",
                    "pgcolumnar.enable_index_fetch_penalty"):
            cur.execute(f"SET LOCAL {guc} = off")
        expect.num(_one(cur, "SELECT count(*) FROM nw_rn WHERE id > 0"), 582,
                   "an index scan finds every committed row")
        cur.execute("ROLLBACK")
        cur.execute("SELECT pgcolumnar.vacuum('nw_rn')")
        cur.execute("INSERT INTO nw_rn VALUES (601, 'after')")
        expect.text(_one(cur, "SELECT count(*) || '|' || count(*) FILTER (WHERE id = 601) FROM nw_rn"),
                    "583|1", "pgcolumnar.vacuum renumbers the rows, so inserts work again")
        cur.execute("DROP TABLE nw_rn")

        def row_tid(n):
            try:
                return str(_one(cur, f"SELECT pgcolumnar.row_tid({n})"))
            except psycopg.Error as e:
                return e.sqlstate
        expect.text(f"{row_tid(1249835482844)}|{row_tid(1249835482845)}|{row_tid(9223372036854775807)}",
                    "(4294967294,291)|22003|22003",
                    "row_tid maps the largest row number and refuses the ones past it (22003)")


def test_a_reservation_that_ends_exactly_at_the_last_row_number_fits(pgc_conn, expect):
    """#2073, the exact boundary of the reservation. The test above asks for 2^31 row
    numbers when only 1000 are left, so a check that is off by one, or off by a million,
    refuses it just the same. Here the writer is left exactly 1000 row numbers: 582
    rows, then the test hook moves the next row number to 1000 before the end (#2180). A
    reservation of 1001 must be refused with 54000. A reservation of 1000 must fit, end
    at the largest row number, item pointer (4294967294,291), and stay findable by an
    index scan. The refusal before it must use up nothing. After it nothing is left, so
    the next insert is refused.
    """
    def value_or_sqlstate(cur, sql):
        try:
            cur.execute(sql)
            return cur.statusmessage
        except psycopg.Error as e:
            return e.sqlstate

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE nw_rb (id int PRIMARY KEY, v text) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('nw_rb', stripe_row_limit => 2147483647)")
        cur.execute("INSERT INTO nw_rb SELECT g, 'v' || g FROM generate_series(1, 582) g")
        cur.execute("SELECT pgcolumnar.reserve_row_numbers_test('nw_rb', 1249835481845)")
        cur.execute("SELECT pgcolumnar.set_options('nw_rb', stripe_row_limit => 1001)")
        over = value_or_sqlstate(cur, "INSERT INTO nw_rb SELECT g, 'x' FROM generate_series(3001, 4001) g")
        cur.execute("SELECT pgcolumnar.set_options('nw_rb', stripe_row_limit => 1000)")
        fit = value_or_sqlstate(cur, "INSERT INTO nw_rb SELECT g, 'w' FROM generate_series(1001, 2000) g")
        top = str(_one(cur, "SELECT max(ctid) FROM nw_rb"))
        full = value_or_sqlstate(cur, "INSERT INTO nw_rb VALUES (9999, 'full')")
        expect.text(f"{over}|{fit}|{top}|{full}", "54000|INSERT 0 1000|(4294967294,291)|54000",
                    "one row number too many is refused (54000), an exact fit ends at the largest "
                    "row number, and then none are left")
        cur.execute("BEGIN")
        for guc in ("pgcolumnar.enable_custom_scan", "enable_seqscan", "enable_bitmapscan",
                    "pgcolumnar.enable_index_fetch_penalty"):
            cur.execute(f"SET LOCAL {guc} = off")
        expect.text(str(_one(cur, "SELECT ctid FROM nw_rb WHERE id = 2000")), "(4294967294,291)",
                    "an index scan finds the row at the largest row number")
        cur.execute("ROLLBACK")
        cur.execute("DROP TABLE nw_rb")


def test_rows_near_the_end_of_the_row_numbers_stay_reachable(pgc_conn, expect):
    """#2073, walked up to the end by short transactions, as the issue's reproduction
    did. Rows near the end of the row numbers must stay reachable by every path that
    finds a row by its item pointer, and a primary key over them must stay unique.

    The test hook moves the next row number to 20 blocks (5820 row numbers) before the
    end, after 582 rows at the start. Then single-row transactions insert ids 1001 to
    1030 at stripe_row_limit 1000, one transaction each. Each reserves 1000 row numbers
    and gives back all but its own row's block (#2180), so they take the first row of
    block 4294967275, 4294967276 and so on. Once fewer than 1000 are left, the next
    reservation must be refused with 54000. Before the fix nothing refused it: ids 1021
    to 1030 took block 4294967295 (InvalidBlockNumber) and then blocks 0 to 8. An index
    scan, a TID scan and a TID range scan then missed those rows, a DELETE through the
    index deleted nothing, a DELETE through the columnar scan failed, and the primary
    key took duplicates both of ids near the end and of id 5 from the start. A check off
    by one block let a row take block 4294967295, which every path still found, so the
    test also asks that no row's item pointer lies past (4294967294,291). Every path
    is compared with what a scan that reads no item pointer finds, as the shell does.
    """
    no_index = ("enable_indexscan", "enable_indexonlyscan", "enable_bitmapscan", "enable_tidscan")
    by_index = ("pgcolumnar.enable_custom_scan", "enable_seqscan", "enable_bitmapscan",
                "pgcolumnar.enable_index_fetch_penalty")
    by_tid = ("pgcolumnar.enable_custom_scan", "enable_indexscan", "enable_indexonlyscan",
              "enable_bitmapscan")

    def under(cur, gucs, sql, fetch=True):
        # one transaction with the given scan types turned off, rolled back unless it writes
        cur.execute("BEGIN")
        for guc in gucs:
            cur.execute(f"SET LOCAL {guc} = off")
        try:
            cur.execute(sql)
            got = cur.fetchall() if fetch else cur.statusmessage
        except psycopg.Error as e:
            cur.execute("ROLLBACK")
            return f"ERROR {e.sqlstate}"
        cur.execute("COMMIT" if not fetch else "ROLLBACK")
        return got

    def scalar(cur, gucs, sql):
        rows = under(cur, gucs, sql)
        return rows[0][0] if isinstance(rows, list) and rows else rows

    def plan(cur, gucs, sql, node):
        text = "\n".join(r[0] for r in under(cur, gucs, "EXPLAIN (COSTS OFF) " + sql))
        return node if node in text.replace("Index Only Scan", "Index Scan") else text

    def sqlstate_or_status(cur, sql):
        try:
            cur.execute(sql)
            return cur.statusmessage
        except psycopg.Error as e:
            return e.sqlstate

    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE nw_tk (id int PRIMARY KEY, v text) USING pgcolumnar")
        cur.execute("SELECT pgcolumnar.set_options('nw_tk', stripe_row_limit => 1000)")
        cur.execute("INSERT INTO nw_tk SELECT g, 'start' FROM generate_series(1, 582) g")
        cur.execute("SELECT pgcolumnar.reserve_row_numbers_test('nw_tk', 1249835477025)")
        state = None
        for i in range(1001, 1031):  # autocommit: one transaction, one reservation each
            try:
                cur.execute("INSERT INTO nw_tk VALUES (%s, 'end')", (i,))
            except psycopg.Error as e:
                state = e.sqlstate
                break
        n = scalar(cur, no_index, "SELECT count(*) FROM nw_tk WHERE id > 1000")
        top = scalar(cur, no_index, "SELECT max(id) FROM nw_tk")
        top_ctid = str(scalar(cur, no_index, f"SELECT ctid FROM nw_tk WHERE id = {top}"))
        first = str(scalar(cur, no_index, "SELECT ctid FROM nw_tk WHERE id = 1001"))
        expect.text(f"{first}|{'many' if n > 1 else f'[{n}]'}", "(4294967275,1)|many",
                    "premise: the first transaction near the end took the first row of block "
                    "4294967275, and more than one committed")
        paths = "|".join((
            plan(cur, by_index, "SELECT count(*) FROM nw_tk WHERE id > 1000", "Index Scan"),
            plan(cur, by_tid, "SELECT count(*) FROM nw_tk WHERE ctid >= '(4294967275,1)'",
                 "Tid Range Scan"),
            plan(cur, by_tid, "SELECT id FROM nw_tk WHERE ctid = '(0,1)'", "Tid Scan")))
        expect.text(paths, "Index Scan|Tid Range Scan|Tid Scan",
                    "premise: the paths below are an index scan, a TID range scan and a TID scan")
        expect.text(str(state), "54000",
                    "single-row transactions near the end of the row numbers stop with 54000 "
                    "instead of wrapping an item pointer")
        expect.num(scalar(cur, no_index, "SELECT count(*) FROM nw_tk WHERE ctid > '(4294967294,291)'"), 0,
                   "no row near the end takes an item pointer past the largest one, (4294967294,291)")
        expect.num(scalar(cur, by_index, "SELECT count(*) FROM nw_tk WHERE id > 1000"), n,
                   "an index scan finds every row near the end of the row numbers")
        expect.num(scalar(cur, by_tid, "SELECT count(*) FROM nw_tk WHERE ctid >= '(4294967275,1)'"), n,
                   "a TID range scan from the first row near the end returns every row near the end")
        expect.text(str(scalar(cur, by_tid, f"SELECT id FROM nw_tk WHERE ctid = '{top_ctid}'")), str(top),
                    "a TID scan finds the last row near the end by its own ctid")
        dup1 = sqlstate_or_status(cur, f"INSERT INTO nw_tk VALUES ({top}, 'dup')")
        dup2 = sqlstate_or_status(cur, "INSERT INTO nw_tk VALUES (5, 'dup')")
        rows = scalar(cur, no_index, "SELECT count(*) FROM nw_tk")
        keys = scalar(cur, no_index, "SELECT count(DISTINCT id) FROM nw_tk")
        expect.text(f"{dup1}|{dup2}|{rows} rows, {keys} keys",
                    f"54000|54000|{582 + n} rows, {582 + n} keys",
                    "near the end the primary key stores no duplicate, of a key near the end or of "
                    "one from the start")
        deleted = under(cur, by_index, f"DELETE FROM nw_tk WHERE id = {top}", fetch=False)
        left = scalar(cur, no_index, f"SELECT count(*) FROM nw_tk WHERE id = {top}")
        expect.text(f"{deleted}|{left}", "DELETE 1|0",
                    "a DELETE through the index deletes the last row near the end")
        deleted = under(cur, no_index[:3], f"DELETE FROM nw_tk WHERE id = {top - 1}", fetch=False)
        left = scalar(cur, no_index, f"SELECT count(*) FROM nw_tk WHERE id = {top - 1}")
        expect.text(f"{deleted}|{left}", "DELETE 1|0",
                    "a DELETE through the columnar scan deletes the row before it")
        cur.execute("DROP TABLE nw_tk")
