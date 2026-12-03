#!/usr/bin/env bash
#
# pgColumnar native writer: a columnar table writes the native format (PGCN v1).
# This validates the writer by its catalog output: the pgcolumnar.storage /
# row_group / column_chunk rows it produces, and that dropping the table clears
# them. The round trip of the data is native_roundtrip.sh's job. The #2073
# checks below do read the table back: they need its row count, item pointers
# and an index scan to show that no row number wrapped.
#
# Usage:  test/native_writer.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# A columnar table with a small row-group limit so several row groups are written.
psql_run "CREATE TABLE nw (id int, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('nw', stripe_row_limit => 1000);"
psql_run "INSERT INTO nw SELECT g, CASE WHEN g % 4 = 0 THEN NULL ELSE 'v'||g END FROM generate_series(1, 5000) g;"

SID="$(q "SELECT pgcolumnar.get_storage_id('nw');")"
check "native storage row written" \
	"$(q "SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = $SID;")" "1"
check "native format version recorded" \
	"$(q "SELECT format_version FROM pgcolumnar.storage WHERE storage_id = $SID;")" "2"
check "native vector length recorded" \
	"$(q "SELECT vector_length FROM pgcolumnar.storage WHERE storage_id = $SID;")" "1024"
check "native row groups (5000 rows / 1000 limit)" \
	"$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = $SID;")" "5"
check "native row-group row total" \
	"$(q "SELECT sum(row_count) FROM pgcolumnar.row_group WHERE storage_id = $SID;")" "5000"
check "native column chunks (5 groups x 2 cols)" \
	"$(q "SELECT count(*) FROM pgcolumnar.column_chunk WHERE storage_id = $SID;")" "10"
check "native column-chunk value total" \
	"$(q "SELECT sum(value_count) FROM pgcolumnar.column_chunk WHERE storage_id = $SID;")" "10000"

# Drop cleanup removes the native catalog rows for the storage.
psql_run "DROP TABLE nw;"
check "drop clears native storage row" \
	"$(q "SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = $SID;")" "0"
check "drop clears native row groups" \
	"$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = $SID;")" "0"
check "drop clears native column chunks" \
	"$(q "SELECT count(*) FROM pgcolumnar.column_chunk WHERE storage_id = $SID;")" "0"


# Row numbers run out (#2073). A row number maps to an item pointer, and a block
# number holds 32 bits, so there is a largest row number, 1249835482844. A
# transaction reserves stripe_row_limit row numbers when it starts writing, so
# once fewer than that are left, the reservation would need row numbers past the
# largest one. The writer must refuse it with 54000 (program limit exceeded) and
# keep the rows before it. Before the fix it wrapped the block number: the row
# got an item pointer below the rows before it, and an index scan no longer found
# it. Since #2180 a short transaction gives back the row numbers it did not use,
# so 582 single-row transactions no longer reach the end. The test hook
# pgcolumnar.reserve_row_numbers_test moves the table's next row number to 1000
# before the end instead, after 582 rows.
psql_run "CREATE TABLE nw_rn (id int, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('nw_rn', stripe_row_limit => 2147483647);"
psql_run "CREATE INDEX nw_rn_id ON nw_rn (id);"
psql_run "DO \$\$ BEGIN FOR i IN 1..582 LOOP INSERT INTO nw_rn VALUES (i, 'v' || i); COMMIT; END LOOP; END \$\$;"
psql_run "SELECT pgcolumnar.reserve_row_numbers_test('nw_rn', 1249835481845);"
RN_STATE="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -At -v VERBOSITY=sqlstate -c \
	"DO \$\$ BEGIN FOR i IN 583..600 LOOP INSERT INTO nw_rn VALUES (i, 'v' || i); COMMIT; END LOOP; END \$\$;" 2>&1 \
	| sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' | head -1)"
check "a reservation past the largest row number is refused (54000)" "$RN_STATE" "54000"
check "the rows committed before the refusal are kept" \
	"$(q "SELECT count(*) FROM nw_rn;")" "582"
check "no committed row's item pointer wraps below the row before it" \
	"$(q "SELECT count(*) FROM (SELECT ctid, lag(ctid) OVER (ORDER BY id) AS p FROM nw_rn) s WHERE ctid <= p;")" "0"
check "an index scan finds every committed row" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	      SET pgcolumnar.enable_index_fetch_penalty = off; SELECT count(*) FROM nw_rn WHERE id > 0;" | tail -1)" "582"
psql_run "SELECT pgcolumnar.vacuum('nw_rn');"
psql_run "INSERT INTO nw_rn VALUES (601, 'after');"
check "pgcolumnar.vacuum renumbers the rows, so inserts work again" \
	"$(q "SELECT count(*) || '|' || count(*) FILTER (WHERE id = 601) FROM nw_rn;")" "583|1"
psql_run "DROP TABLE nw_rn;"

# The exact boundary of the reservation (#2073). The arm above asks for 2^31
# row numbers when only 1000 are left, so a check that is off by one, or off by
# a million, refuses it just the same. Here the writer is left exactly 1000 row
# numbers: 582 rows, then the test hook moves the next row number to 1000 before
# the end (#2180). A reservation of 1001 must be refused with 54000. A
# reservation of 1000 must fit, end at the largest row number, item pointer
# (4294967294,291), and stay findable by an index scan. The refusal before it
# must use up nothing. After it nothing is left, so the next insert is refused.
rn_sqlstate_or() {	# rn_sqlstate_or SQL -> the single value it returns, or the SQLSTATE it fails with
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)
	case "$out" in ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1;; *) echo "$out" | head -1;; esac
}
psql_run "CREATE TABLE nw_rb (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('nw_rb', stripe_row_limit => 2147483647);"
psql_run "INSERT INTO nw_rb SELECT g, 'v' || g FROM generate_series(1, 582) g;"
psql_run "SELECT pgcolumnar.reserve_row_numbers_test('nw_rb', 1249835481845);"
psql_run "SELECT pgcolumnar.set_options('nw_rb', stripe_row_limit => 1001);"
RB_OVER="$(rn_sqlstate_or "INSERT INTO nw_rb SELECT g, 'x' FROM generate_series(3001, 4001) g")"
psql_run "SELECT pgcolumnar.set_options('nw_rb', stripe_row_limit => 1000);"
RB_FIT="$(rn_sqlstate_or "INSERT INTO nw_rb SELECT g, 'w' FROM generate_series(1001, 2000) g")"
RB_MAX="$(q "SELECT max(ctid) FROM nw_rb;")"
RB_FULL="$(rn_sqlstate_or "INSERT INTO nw_rb VALUES (9999, 'full')")"
check "one row number too many is refused (54000), an exact fit ends at the largest row number, and then none are left" \
	"$RB_OVER|$RB_FIT|$RB_MAX|$RB_FULL" "54000|INSERT 0 1000|(4294967294,291)|54000"
check "an index scan finds the row at the largest row number" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	      SET pgcolumnar.enable_index_fetch_penalty = off; SELECT ctid FROM nw_rb WHERE id = 2000;" | tail -1)" "(4294967294,291)"
psql_run "DROP TABLE nw_rb;"

# Rows near the end of the row numbers stay reachable by every path that finds a
# row by its item pointer, and a primary key over them stays unique (#2073). The
# arms above end the table with one big reservation. Here many short
# transactions walk up to the end, as the issue's reproduction did: the test
# hook moves the next row number to 20 blocks (5820 row numbers) before the end,
# after 582 rows at the start, and then single-row transactions insert ids 1001
# to 1030 at stripe_row_limit 1000, one transaction each. Each one reserves 1000
# row numbers and gives back all but its own row's block (#2180), so they take
# the first row of block 4294967275, 4294967276 and so on. Once fewer than 1000
# are left, the next reservation must be refused with 54000. Before the fix
# nothing refused it: ids 1021 to 1030 took blocks 4294967295 (InvalidBlockNumber)
# and then 0 to 8, the block number having wrapped. An index scan, a TID scan
# and a TID range scan then missed those rows, a DELETE through the index
# deleted nothing, a DELETE through the columnar scan failed, and the primary
# key took duplicates both of ids near the end and of id 5 from the start. A check off by one
# block let a row take block 4294967295, which every path still found, so the
# arm also asks that no row's item pointer lies past (4294967294,291).
# Every path is compared with what a scan that reads no item pointer finds, so
# the checks hold whatever number of transactions fits.
tk_seq() {	# tk_seq WHERE -> count(*) by a scan that reads no item pointer
	q "SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;
	   SET enable_tidscan = off; SELECT count(*) FROM nw_tk WHERE $1;" | tail -1
}
TK_IDX="SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	SET pgcolumnar.enable_index_fetch_penalty = off;"
TK_TID="SET pgcolumnar.enable_custom_scan = off; SET enable_indexscan = off; SET enable_indexonlyscan = off;
	SET enable_bitmapscan = off;"
psql_run "CREATE TABLE nw_tk (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('nw_tk', stripe_row_limit => 1000);"
psql_run "INSERT INTO nw_tk SELECT g, 'start' FROM generate_series(1, 582) g;"
psql_run "SELECT pgcolumnar.reserve_row_numbers_test('nw_tk', 1249835477025);"
TK_STATE="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -At -v VERBOSITY=sqlstate -c \
	"DO \$\$ BEGIN FOR i IN 1001..1030 LOOP INSERT INTO nw_tk VALUES (i, 'end'); COMMIT; END LOOP; END \$\$;" 2>&1 \
	| sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' | head -1)"
TK_N="$(tk_seq "id > 1000")"
TK_MAX="$(q "SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;
	SELECT max(id) FROM nw_tk;" | tail -1)"
TK_CTID="$(q "SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;
	SELECT ctid FROM nw_tk WHERE id = $TK_MAX;" | tail -1)"
check "premise: the first transaction near the end took the first row of block 4294967275, and more than one committed" \
	"$(q "SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;
	      SELECT ctid FROM nw_tk WHERE id = 1001;" | tail -1)|$([ "${TK_N:-0}" -gt 1 ] && echo many || echo "[$TK_N]")" \
	"(4294967275,1)|many"
check "premise: the paths below are an index scan, a TID range scan and a TID scan" \
	"$(q "$TK_IDX EXPLAIN (COSTS OFF) SELECT count(*) FROM nw_tk WHERE id > 1000;" | grep -o 'Index[A-Za-z ]* Scan' | head -1 | sed 's/Index Only Scan/Index Scan/')|$(q "$TK_TID EXPLAIN (COSTS OFF) SELECT count(*) FROM nw_tk WHERE ctid >= '(4294967275,1)';" | grep -o 'Tid Range Scan' | head -1)|$(q "$TK_TID EXPLAIN (COSTS OFF) SELECT id FROM nw_tk WHERE ctid = '(0,1)';" | grep -o 'Tid Scan' | head -1)" \
	"Index Scan|Tid Range Scan|Tid Scan"
check "single-row transactions near the end of the row numbers stop with 54000 instead of wrapping an item pointer" \
	"$TK_STATE" "54000"
check "no row near the end takes an item pointer past the largest one, (4294967294,291)" \
	"$(tk_seq "ctid > '(4294967294,291)'")" "0"
check "an index scan finds every row near the end of the row numbers" \
	"$(q "$TK_IDX SELECT count(*) FROM nw_tk WHERE id > 1000;" | tail -1)" "$TK_N"
check "a TID range scan from the first row near the end returns every row near the end" \
	"$(q "$TK_TID SELECT count(*) FROM nw_tk WHERE ctid >= '(4294967275,1)';" | tail -1)" "$TK_N"
check "a TID scan finds the last row near the end by its own ctid" \
	"$(q "$TK_TID SELECT id FROM nw_tk WHERE ctid = '$TK_CTID';" | tail -1)" "$TK_MAX"
TK_DUP1="$(rn_sqlstate_or "INSERT INTO nw_tk VALUES ($TK_MAX, 'dup')")"
TK_DUP2="$(rn_sqlstate_or "INSERT INTO nw_tk VALUES (5, 'dup')")"
check "near the end the primary key stores no duplicate, of a key near the end or of one from the start" \
	"$TK_DUP1|$TK_DUP2|$(tk_seq "true") rows, $(q "SELECT count(DISTINCT id) FROM nw_tk;") keys" \
	"54000|54000|$((582 + TK_N)) rows, $((582 + TK_N)) keys"
check "a DELETE through the index deletes the last row near the end" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At \
	   -c "$TK_IDX" -c "DELETE FROM nw_tk WHERE id = $TK_MAX;" 2>&1 | tail -1)|$(tk_seq "id = $TK_MAX")" \
	"DELETE 1|0"
check "a DELETE through the columnar scan deletes the row before it" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At \
	   -c "SET enable_indexscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;" \
	   -c "DELETE FROM nw_tk WHERE id = $((TK_MAX - 1));" 2>&1 | tail -1)|$(tk_seq "id = $((TK_MAX - 1))")" \
	"DELETE 1|0"
psql_run "DROP TABLE nw_tk;"

# pgcolumnar.row_tid maps a row number to an item pointer by the same arithmetic
# (#2073), and any role may call it. It must refuse a row number at or past the
# limit with 22003, as it refuses one below 1, instead of returning a wrapped
# item pointer. The largest row number, 1249835482844, is the last offset (291)
# of block MaxBlockNumber (4294967294). LAST IN THE SUITE ON PURPOSE: on a build
# with assertions, a row_tid without the check fails an Assert and restarts the
# server, and that would take the checks after it down too.
check "row_tid maps the largest row number and refuses the ones past it (22003)" \
	"$(rn_sqlstate_or "SELECT pgcolumnar.row_tid(1249835482844)")|$(rn_sqlstate_or "SELECT pgcolumnar.row_tid(1249835482845)")|$(rn_sqlstate_or "SELECT pgcolumnar.row_tid(9223372036854775807)")" \
	"(4294967294,291)|22003|22003"

pgc_summary
