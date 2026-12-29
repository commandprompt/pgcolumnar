#!/usr/bin/env bash
#
# TABLESAMPLE on a columnar table returns a sample (#2104).
#
# The access method's two sample callbacks used to raise 0A000 "TABLESAMPLE is
# not supported yet", so SYSTEM, BERNOULLI and tsm_system_rows all failed on a
# columnar table while a heap table returned a sample.
#
# A columnar block holds encoded column bytes, not rows, so "the rows on block
# B" is defined by the synthetic item pointer instead: row r has item pointer
# (r / 291, r % 291 + 1), and block B holds the rows whose item pointers name it.
# The sampler offers only the blocks some row group's row range reaches, so a
# gap in the row numbers costs nothing. It reads the rows of a block through the
# sequential reader, under the scan's snapshot, so a sample sees exactly the rows
# a sequential scan sees.
#
# What is asserted:
#   - SYSTEM (100) and BERNOULLI (100) return exactly the live rows, md5 against
#     a heap copy, each row with its own item pointer;
#   - REPEATABLE (seed) gives the same rows twice, and another seed other rows;
#   - SYSTEM (30) and BERNOULLI (10) counts fall inside wide bounds around the
#     percentage, over 100,000 rows. The seeds are fixed, so the counts are too:
#     the bounds are there to say what "about p%" means, not to absorb noise;
#   - SYSTEM returns whole blocks, and BERNOULLI reaches every block;
#   - deleted rows never appear, a row this transaction deleted is gone from its
#     own sample, an INSERT reading its own table through a sample does not see
#     its own rows, and another session's uncommitted inserts never appear while
#     its uncommitted deletes do not hide anything;
#   - a table with a gap of billions of blocks in its row numbers finishes, with
#     the right rows and sane counts;
#   - an empty table, and one whose rows are all deleted, return nothing;
#   - SYSTEM (1) reads a fixed number of buffers, under a quarter of what
#     SYSTEM (100) reads, on a table of 100 row groups;
#   - the planner hooks still leave a sampled scan to Sample Scan (#866): a
#     sampled count, sum, projection or grouping answers a sample, not the table;
#   - ANALYZE is unaffected;
#   - tsm_system_rows (n) returns exactly n rows. That arm is last, because a
#     missing tsm_system_rows ends the suite through pgc_skip.
#
# Usage:  test/tablesample.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# within GOT LO HI -> "ok", or what was measured
within() {
	if pgc_is_number "$1" && [ "$1" -ge "$2" ] && [ "$1" -le "$3" ]; then echo ok
	else echo "got [$1], want $2..$3"; fi
}
# rows_md5 FROM-CLAUSE -> md5 of every (id, v) the FROM returns, in id order
rows_md5() { q "SELECT md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM $1"; }
# blk -> the block number of a row's item pointer
BLK="(ctid::text::point)[0]::bigint"

# ---- the fixture: 100,000 rows in 10 row groups, and a heap copy ---------------
psql_run "CREATE TABLE tsh (id int, v text);"
psql_run "INSERT INTO tsh SELECT g, md5(g::text) FROM generate_series(1, 100000) g;"
psql_run "CREATE TABLE tsc (id int, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('tsc', stripe_row_limit => 10000);"
psql_run "INSERT INTO tsc SELECT * FROM tsh;"
HEAP_ALL="$(rows_md5 tsh)"
check_text "premise: the columnar table and its heap copy hold the same 100000 rows" \
	"$(q 'SELECT count(*) FROM tsc')|$(rows_md5 tsc)" "100000|$HEAP_ALL"
check_num "premise: SYSTEM and BERNOULLI both plan a Sample Scan on the columnar table" \
	"$( (q "EXPLAIN (COSTS OFF) SELECT * FROM tsc TABLESAMPLE SYSTEM (10)"
		q "EXPLAIN (COSTS OFF) SELECT * FROM tsc TABLESAMPLE BERNOULLI (10)") | grep -c 'Sample Scan on tsc')" "2"

# ---- the whole table ------------------------------------------------------------
check_text "TABLESAMPLE SYSTEM (100) returns exactly the live rows" \
	"$(rows_md5 'tsc TABLESAMPLE SYSTEM (100)')" "$HEAP_ALL"
check_text "TABLESAMPLE BERNOULLI (100) returns exactly the live rows" \
	"$(rows_md5 'tsc TABLESAMPLE BERNOULLI (100)')" "$HEAP_ALL"
check_text "every row SYSTEM (100) returns carries its own item pointer" \
	"$(q "SELECT md5(string_agg(id || '@' || ctid::text, ',' ORDER BY id)) FROM tsc TABLESAMPLE SYSTEM (100)")" \
	"$(q "SELECT md5(string_agg(id || '@' || ctid::text, ',' ORDER BY id)) FROM tsc")"

# ---- REPEATABLE ---------------------------------------------------------------------
S1="$(rows_md5 'tsc TABLESAMPLE SYSTEM (30) REPEATABLE (11)')"
S1B="$(rows_md5 'tsc TABLESAMPLE SYSTEM (30) REPEATABLE (11)')"
S2="$(rows_md5 'tsc TABLESAMPLE SYSTEM (30) REPEATABLE (12)')"
B1="$(rows_md5 'tsc TABLESAMPLE BERNOULLI (10) REPEATABLE (11)')"
B1B="$(rows_md5 'tsc TABLESAMPLE BERNOULLI (10) REPEATABLE (11)')"
B2="$(rows_md5 'tsc TABLESAMPLE BERNOULLI (10) REPEATABLE (12)')"
check_text "SYSTEM REPEATABLE (seed) returns the same rows twice" "$S1B" "$S1"
check_text "BERNOULLI REPEATABLE (seed) returns the same rows twice" "$B1B" "$B1"
check "another seed picks other rows, for SYSTEM and for BERNOULLI" \
	"$([ -n "$S1" ] && [ "$S1" != "$S2" ] && echo yes || echo "no, seed 11 [$S1] seed 12 [$S2]")|$([ -n "$B1" ] && [ "$B1" != "$B2" ] && echo yes || echo "no, seed 11 [$B1] seed 12 [$B2]")" \
	"yes|yes"

# ---- how many rows, and which ---------------------------------------------------------
# SYSTEM picks each of the table's 344 blocks with probability 0.3: about 103
# blocks, standard deviation 8.5, so 21,000..39,000 rows is more than 3.5 standard
# deviations either side. BERNOULLI picks each row with probability 0.1: 10,000
# rows, standard deviation 95, so 9,000..11,000 is over 10.
check "SYSTEM (30) returns between 21000 and 39000 of the 100000 rows" \
	"$(within "$(q 'SELECT count(*) FROM tsc TABLESAMPLE SYSTEM (30) REPEATABLE (11)')" 21000 39000)" "ok"
check "BERNOULLI (10) returns between 9000 and 11000 of the 100000 rows" \
	"$(within "$(q 'SELECT count(*) FROM tsc TABLESAMPLE BERNOULLI (10) REPEATABLE (11)')" 9000 11000)" "ok"
check_num "every block SYSTEM picks comes back whole" \
	"$(q "SELECT count(*) FROM (SELECT $BLK AS b, count(*) AS n FROM tsc TABLESAMPLE SYSTEM (30) REPEATABLE (11) GROUP BY 1) s
		JOIN (SELECT $BLK AS b, count(*) AS n FROM tsc GROUP BY 1) f USING (b) WHERE s.n <> f.n")" "0"
check_num "BERNOULLI (10) draws rows from every block" \
	"$(q "SELECT (SELECT count(DISTINCT $BLK) FROM tsc) - count(DISTINCT $BLK) FROM tsc TABLESAMPLE BERNOULLI (10) REPEATABLE (11)")" "0"

# ---- deleted rows ---------------------------------------------------------------------
psql_run "DELETE FROM tsc WHERE id % 7 = 0;"
psql_run "DELETE FROM tsh WHERE id % 7 = 0;"
HEAP_LIVE="$(rows_md5 tsh)"
check_text "after a DELETE, SYSTEM (100) returns exactly the live rows" \
	"$(rows_md5 'tsc TABLESAMPLE SYSTEM (100)')" "$HEAP_LIVE"
check_text "after a DELETE, BERNOULLI (100) returns exactly the live rows" \
	"$(rows_md5 'tsc TABLESAMPLE BERNOULLI (100)')" "$HEAP_LIVE"
check "no deleted row appears in SYSTEM (50) or BERNOULLI (50)" \
	"$(q 'SELECT count(*) FILTER (WHERE id % 7 = 0) || chr(124) || sign(count(*)) FROM tsc TABLESAMPLE SYSTEM (50) REPEATABLE (3)')|$(q 'SELECT count(*) FILTER (WHERE id % 7 = 0) || chr(124) || sign(count(*)) FROM tsc TABLESAMPLE BERNOULLI (50) REPEATABLE (3)')" \
	"0|1|0|1"
# 85,715 rows are live; ids 1..1000 hold 858 of them.
check "a row this transaction deleted is gone from its own sample, as from its own sequential scan" \
	"$(q "BEGIN; DELETE FROM tsc WHERE id <= 1000;
		SELECT (SELECT count(*) FROM tsc TABLESAMPLE SYSTEM (100)) || chr(124) || (SELECT count(*) FROM tsc TABLESAMPLE BERNOULLI (100)) || chr(124) || (SELECT count(*) FROM tsc);
		ROLLBACK;" | grep -v '^DELETE\|^BEGIN\|^ROLLBACK')" \
	"84857|84857|84857"

# A cursor's scan starts at its first fetch. A DELETE run after the DECLARE, and
# flushed by the count before the fetch, is a later command than the cursor's
# snapshot, so its marks must not hide rows from the cursor: the rule a sequential
# scan's cursor follows since #2267.
CUR="$(q "BEGIN;
	DECLARE ts_s CURSOR FOR SELECT id FROM tsc TABLESAMPLE SYSTEM (100);
	DECLARE ts_b CURSOR FOR SELECT id FROM tsc TABLESAMPLE BERNOULLI (100);
	DELETE FROM tsc WHERE id <= 1000;
	SELECT count(*) FROM tsc;
	MOVE FORWARD ALL IN ts_s; MOVE FORWARD ALL IN ts_b;
	ROLLBACK;" | grep -E '^[0-9]+$|^MOVE' | paste -sd'|')"
check "a cursor over a sample keeps the rows a later command of its transaction deleted" \
	"$CUR" "84857|MOVE 85715|MOVE 85715"

# An INSERT that reads its own table must not read the rows it is writing, which a
# sequential scan already gets right (#2247). Groups of 1000 rows, so the insert
# flushes groups while the sample is still reading.
psql_run "CREATE TABLE tsi (id int, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('tsi', stripe_row_limit => 1000);"
psql_run "INSERT INTO tsi SELECT g, 'x' FROM generate_series(1, 3000) g;"
psql_run "INSERT INTO tsi SELECT * FROM tsi TABLESAMPLE SYSTEM (100);"
TSI_A="$(q 'SELECT count(*) FROM tsi')"
psql_run "INSERT INTO tsi SELECT * FROM tsi TABLESAMPLE BERNOULLI (100);"
check "an INSERT that reads its own table through TABLESAMPLE does not see its own rows" \
	"$TSI_A|$(q 'SELECT count(*) FROM tsi')" "6000|12000"

# ---- another session's uncommitted writes ---------------------------------------------
# The holder inserts 1000 rows with ids above 1000000 and deletes the ids that are
# multiples of 11, then reads the table, which flushes both to storage, then sleeps
# until it is cancelled. Its transaction never commits.
HOLD_OUT="$PGC_WORKDIR/ts_holder.out"
env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=ts_holder psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
	-c "BEGIN; INSERT INTO tsc SELECT g, 'u' FROM generate_series(1000001, 1001000) g;
		DELETE FROM tsc WHERE id % 11 = 0; SELECT count(*) FROM tsc; SELECT pg_sleep(60); ROLLBACK;" \
	>"$HOLD_OUT" 2>&1 &
HOLD_PID=$!
HOLD_READY=no
for _i in $(seq 1 100); do
	if [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'ts_holder'
		AND backend_xid IS NOT NULL AND query LIKE '%pg_sleep%' AND wait_event = 'PgSleep'")" = 1 ]; then
		HOLD_READY=yes; break
	fi
	sleep 0.2
done
check "premise: another session holds uncommitted inserts and deletes on the table, in an open transaction" \
	"$HOLD_READY" "yes"
check "rows another session inserted and has not committed never appear in SYSTEM (100) or BERNOULLI (100)" \
	"$(q 'SELECT count(*) FROM tsc TABLESAMPLE SYSTEM (100) WHERE id > 1000000')|$(q 'SELECT count(*) FROM tsc TABLESAMPLE BERNOULLI (100) WHERE id > 1000000')" \
	"0|0"
check_text "rows another session deleted and has not committed still appear in SYSTEM (100) and BERNOULLI (100)" \
	"$(rows_md5 'tsc TABLESAMPLE SYSTEM (100)')|$(rows_md5 'tsc TABLESAMPLE BERNOULLI (100)')" \
	"$HEAP_LIVE|$HEAP_LIVE"
q "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'ts_holder'" >/dev/null
wait "$HOLD_PID"
# 85,715 live, plus 1000 inserted, less the 7,792 live multiples of 11 below 100000
# and the 91 among the inserted ids.
check_num "premise: the holder's own transaction sees its writes" \
	"$(head -1 "$HOLD_OUT")" "78832"

# ---- a gap of billions of blocks in the row numbers -------------------------------------
# pgcolumnar.reserve_row_numbers_test moves the next row number to 10^12, block
# 3436426116, between two loads of 50,000 rows. A sampler that walked every block
# number up to the last would visit 3.4 billion empty blocks.
psql_run "CREATE TABLE tsgh (id int, v text);"
psql_run "INSERT INTO tsgh SELECT g, md5(g::text) FROM generate_series(1, 100000) g;"
psql_run "CREATE TABLE tsg (id int, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('tsg', stripe_row_limit => 10000);"
psql_run "INSERT INTO tsg SELECT * FROM tsgh WHERE id <= 50000;"
psql_run "SELECT pgcolumnar.reserve_row_numbers_test('tsg', 1000000000000);"
psql_run "INSERT INTO tsg SELECT * FROM tsgh WHERE id > 50000;"
check "premise: the gap table's rows sit on both sides of a gap of more than three billion blocks" \
	"$(q "SELECT count(*) || chr(124) || (min($BLK) < 1000) || chr(124) || (max($BLK) > 3000000000) FROM tsg")" \
	"100000|true|true"
GAP="SET statement_timeout = '60s';"
check_text "SYSTEM (100) and BERNOULLI (100) over the gap return exactly its live rows" \
	"$(q "$GAP SELECT md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM tsg TABLESAMPLE SYSTEM (100)" | tail -1)|$(q "$GAP SELECT md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM tsg TABLESAMPLE BERNOULLI (100)" | tail -1)" \
	"$(rows_md5 tsgh)|$(rows_md5 tsgh)"
check "SYSTEM (30) and BERNOULLI (10) over the gap finish with sane counts" \
	"$(within "$(q "$GAP SELECT count(*) FROM tsg TABLESAMPLE SYSTEM (30) REPEATABLE (5)" | tail -1)" 21000 39000)|$(within "$(q "$GAP SELECT count(*) FROM tsg TABLESAMPLE BERNOULLI (10) REPEATABLE (5)" | tail -1)" 9000 11000)" \
	"ok|ok"

# ---- empty tables -----------------------------------------------------------------------
psql_run "CREATE TABLE tse (id int, v text) USING pgcolumnar;"
psql_run "CREATE TABLE tsd (id int, v text) USING pgcolumnar;"
psql_run "INSERT INTO tsd SELECT g, 'd' FROM generate_series(1, 2000) g;"
psql_run "DELETE FROM tsd;"
check "SYSTEM (100) and BERNOULLI (100) on an empty table return no rows" \
	"$(q 'SELECT count(*) FROM tse TABLESAMPLE SYSTEM (100)')|$(q 'SELECT count(*) FROM tse TABLESAMPLE BERNOULLI (100)')" "0|0"
check "SYSTEM (100) and BERNOULLI (100) on a table whose rows are all deleted return no rows" \
	"$(q 'SELECT count(*) FROM tsd TABLESAMPLE SYSTEM (100)')|$(q 'SELECT count(*) FROM tsd TABLESAMPLE BERNOULLI (100)')" "0|0"

# ---- buffers -----------------------------------------------------------------------------
# 100 row groups of 1000 rows. SYSTEM picks blocks, and only the row groups those
# blocks reach are read; the seed is fixed, so the blocks and the buffers are too.
psql_run "CREATE TABLE tsb (id int, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('tsb', stripe_row_limit => 1000);"
psql_run "INSERT INTO tsb SELECT g, md5(g::text) FROM generate_series(1, 100000) g;"
check_num "premise: the buffer table spans 100 row groups" "$(stripe_count tsb)" "100"
# bufs SAMPLE-CLAUSE -> shared buffers (hit + read) the Sample Scan node touched
bufs() {
	q "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT JSON) SELECT * FROM tsb TABLESAMPLE $1" \
		| python3 -c 'import json, sys
def walk(n):
    if n.get("Node Type") == "Sample Scan":
        print(n["Shared Hit Blocks"] + n["Shared Read Blocks"]); sys.exit(0)
    for c in n.get("Plans", []): walk(c)
walk(json.load(sys.stdin)[0]["Plan"])'
}
# bufs3 SAMPLE-CLAUSE -> the lowest of three runs. About one run in 200 also looks up
# a system catalog row inside the scan, which adds 2 or 3 buffers (#2594). The
# table's own blocks are the same in every run.
bufs3() {
	local i
	for i in 1 2 3; do bufs "$1"; done | sort -n | head -n 1
}
bufs "SYSTEM (1) REPEATABLE (4)" >/dev/null	# warm the caches the first run fills
BUF_LO1="$(bufs3 "SYSTEM (1) REPEATABLE (4)")"
BUF_LO2="$(bufs3 "SYSTEM (1) REPEATABLE (4)")"
BUF_FULL="$(bufs "SYSTEM (100)")"
echo "-- buffers: SYSTEM (1) $BUF_LO1 then $BUF_LO2, SYSTEM (100) $BUF_FULL"
check_num "SYSTEM (1) reads the same number of buffers on every run" "$BUF_LO2" "$BUF_LO1"
check_ratio "SYSTEM (1) reads under a quarter of the buffers SYSTEM (100) reads" "$BUF_LO1" "$BUF_FULL" 0.25

# ---- the planner hooks still leave a sampled scan to Sample Scan (#866) ------------------
# Before #866 the custom scan and the vectorized aggregate replaced Sample Scan and
# answered every row; those shapes must answer a sample of about 1000 of 10,000.
psql_run "CREATE TABLE n (id int, v text) USING pgcolumnar;"
psql_run "INSERT INTO n SELECT g, 'x' || g FROM generate_series(1, 10000) g;"
SHAPES=("SELECT count(*) FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7)"
	"SELECT sum(id) FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7)"
	"SELECT id FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7)"
	"SELECT id % 10, count(*) FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7) GROUP BY 1")
PLANS="$(for s in "${SHAPES[@]}"; do q "SET pgcolumnar.enable_group_vectorization = on; EXPLAIN (COSTS OFF) $s"; done)"
check "a sampled count, sum, projection and grouping each plan a Sample Scan, and no custom scan" \
	"$(printf '%s\n' "$PLANS" | grep -c 'Sample Scan on n')|$(printf '%s\n' "$PLANS" | grep -c 'Custom Scan')" "4|0"
check "count(*) TABLESAMPLE counts a sample rather than every row" \
	"$(within "$(q "${SHAPES[0]}")" 800 1200)" "ok"
check "sum() TABLESAMPLE sums a sample rather than the whole table" \
	"$(q "SELECT CASE WHEN f = r AND f < 10000000 THEN 't' ELSE f || ' vs ' || r END FROM (SELECT (${SHAPES[1]}) AS f,
		(SELECT sum(id) FROM (SELECT id FROM n TABLESAMPLE BERNOULLI (10) REPEATABLE (7) OFFSET 0) s) AS r) x")" "t"
check "a projected TABLESAMPLE scan returns a sample rather than every id" \
	"$(within "$(q "${SHAPES[2]}" | wc -l)" 800 1200)" "ok"
check "grouped TABLESAMPLE groups a sample rather than every row" \
	"$(within "$(q "SET pgcolumnar.enable_group_vectorization = on; SELECT sum(c) FROM (${SHAPES[3]/count(\*)/count(*) AS c}) s" | tail -1)" 800 1200)" "ok"

# ---- ANALYZE is unaffected -----------------------------------------------------------------
# tsb's file has far fewer blocks than ANALYZE's 30,000-row target, so ANALYZE
# visits every block and its count is exact.
psql_run "ANALYZE tsb;"
AN1="$(q "SELECT reltuples::bigint FROM pg_class WHERE relname = 'tsb'")"
q "SELECT count(*) FROM tsb TABLESAMPLE SYSTEM (5) REPEATABLE (1)" >/dev/null
q "SELECT count(*) FROM tsb TABLESAMPLE BERNOULLI (5) REPEATABLE (1)" >/dev/null
psql_run "ANALYZE tsb;"
check "ANALYZE records every row, before and after sample scans of the table" \
	"$AN1|$(q "SELECT reltuples::bigint FROM pg_class WHERE relname = 'tsb'")|$(q "SELECT n_distinct FROM pg_stats WHERE tablename = 'tsb' AND attname = 'id'")" \
	"100000|100000|-1"

# ---- tsm_system_rows (last: a missing extension ends the suite) ------------------------------
if [ "$(q "SELECT count(*) FROM pg_available_extensions WHERE name = 'tsm_system_rows'")" != 1 ]; then
	pgc_skip tsm_system_rows "tsm_system_rows is not installed for this major"
fi
psql_run "CREATE EXTENSION tsm_system_rows;"
check_num "premise: tsm_system_rows is installed in this database" \
	"$(q "SELECT count(*) FROM pg_extension WHERE extname = 'tsm_system_rows'")" "1"
check "SYSTEM_ROWS (500) returns exactly 500 distinct rows, none of them deleted" \
	"$(q 'SELECT count(*) || chr(124) || count(DISTINCT id) || chr(124) || count(*) FILTER (WHERE id % 7 = 0) FROM tsc TABLESAMPLE SYSTEM_ROWS (500)')" \
	"500|500|0"
check_text "SYSTEM_ROWS asking for more rows than the table holds returns every live row" \
	"$(rows_md5 'tsc TABLESAMPLE SYSTEM_ROWS (200000)')" "$HEAP_LIVE"
check_num "SYSTEM_ROWS (500) over the gap returns exactly 500 rows" \
	"$(q "$GAP SELECT count(*) FROM tsg TABLESAMPLE SYSTEM_ROWS (500)" | tail -1)" "500"
check_num "SYSTEM_ROWS (10) on an empty table returns no rows" \
	"$(q 'SELECT count(*) FROM tse TABLESAMPLE SYSTEM_ROWS (10)')" "0"

pgc_summary
