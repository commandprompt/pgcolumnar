#!/usr/bin/env bash
#
# Megabyte-scale values are stored exactly (#1341). A columnar table has no TOAST
# table: the writer detoasts every value and stores it inline in the value stream.
# The largest value any test stored was 70 KB.
#
# Each value goes into a heap table first and is copied to a columnar one, and the
# two must agree on each value's length and md5:
#   - 1 MB and two 16 MB incompressible values (md5 text), and a 200 MB value that
#     compresses to almost nothing;
#   - an UPDATE that takes a value heap has TOASTed and stores it in a columnar row.
#
# Rows whose column passes 1 GB in one row group, or in one chunk group, load and
# are stored exactly (#2071), also when they are copied from heap, which stores them
# compressed. The writer closes a row group early instead of building a buffer past
# what one allocation may hold, so the 8 KB rows make row groups just under 256 MiB. An opt-in arm (PGC_RUN_OVER_1GB=1)
# does the same with about 1.1 GB of incompressible text and compression off, so no
# codec makes the data smaller. Before #2071 that INSERT failed with 54000. It is
# opt-in because it needs several GB of memory, more than a CI runner should spend
# on one arm.
#
# A single row may take at most 1056964608 bytes uncompressed, and a value in a
# column whose zone map keeps a minimum and a maximum half that (#2178). A row past
# either limit is refused with 54000 before anything is buffered: both sides of each
# limit under pgcolumnar.row_bytes_limit_test, a test setting that lowers it; a
# savepoint rollback past refused rows, against a control, so a refused row leaves
# nothing and reserves no row numbers; and the real limits one byte over, copied
# from heap, with the backend's peak memory under 256 MB. An opt-in arm loads a lone
# 400 MB row with parallel_flush on, which flushes serially.
#
# Usage:  test/large_values.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

mb() {	# mb N SALT -> an SQL expression for N MB of incompressible text
	echo "(SELECT string_agg(md5(g::text || '$2'), '') FROM generate_series(1, $1 * 32768) g)"
}
DIGEST="SELECT string_agg(id || ':' || length(big) || ':' || md5(big), ' ' ORDER BY id) FROM"

psql_run "CREATE TABLE lv_heap (id int, big text);
          CREATE TABLE lv (id int, big text) USING pgcolumnar;
          INSERT INTO lv_heap VALUES (1, $(mb 1 a)), (2, $(mb 16 b)), (3, $(mb 16 c)),
                                     (4, repeat('z', 200 * 1024 * 1024));"
check "premise: heap holds a 1 MB, two 16 MB and a 200 MB value" \
	"$(q "SELECT string_agg(length(big)::text, ',' ORDER BY id) FROM lv_heap")" "1048576,16777216,16777216,209715200"
check "the values copied into a columnar table are stored exactly, by length and md5" \
	"$(psql_run "INSERT INTO lv SELECT * FROM lv_heap;" >/dev/null 2>&1; q "$DIGEST lv")" "$(q "$DIGEST lv_heap")"

# ---- an UPDATE from a TOASTed heap value ----------------------------------------------
psql_run "UPDATE lv_heap SET big = big || 'x' WHERE id = 2;"
check "premise: heap stores the new 16 MB value TOASTed, not inline" \
	"$(q "SELECT pg_column_size(big) < length(big) OR pg_column_size(big) > 8192 FROM lv_heap WHERE id = 2")" "t"
check "an UPDATE that takes a TOASTed heap value stores it exactly in the columnar row" \
	"$(psql_run "UPDATE lv SET big = h.big FROM lv_heap h WHERE lv.id = h.id AND h.id = 2;" >/dev/null 2>&1
	   q "$DIGEST lv WHERE id = 2")" "$(q "$DIGEST lv_heap WHERE id = 2")"
check "and the other rows are unchanged" "$(q "$DIGEST lv WHERE id <> 2")" "$(q "$DIGEST lv_heap WHERE id <> 2")"

# ---- many rows whose column passes 1 GB per row group or chunk group (#2071) ---------
# The writer used to cut row groups and chunk groups by row count alone. With the
# default limits, 150000 rows of 8 KB, or 10000 rows of 120 KB, put 1.2 GB of one
# column into one buffer, and the INSERT failed with "string buffer exceeds maximum
# allowed length". The values compress to almost nothing, so this costs little disk.
lv_load() {	# lv_load SQL -> psql's command tag, or the first line of its error
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X \
		-c "$1" 2>&1 | head -1
}
LVSUM="SELECT count(*) || ',' || sum(id) || ',' || sum(length(t)) || ',' || count(*) FILTER (WHERE t <> repeat"
check "premise: the row limits are the defaults, 150000 per row group and 10000 per chunk group" \
	"$(q "SELECT current_setting('pgcolumnar.stripe_row_limit') || ',' || current_setting('pgcolumnar.chunk_group_row_limit')")" \
	"150000,10000"
psql_run "CREATE TABLE lv_rg (id int, t text) USING pgcolumnar;
          CREATE TABLE lv_cg (id int, t text) USING pgcolumnar;"
check "150000 rows of 8 KB text, 1.2 GB for one row group, load and are stored exactly" \
	"$(lv_load "INSERT INTO lv_rg SELECT g, repeat('y', 8000) FROM generate_series(1, 150000) g")|$(q "$LVSUM('y', 8000)) FROM lv_rg")" \
	"INSERT 0 150000|150000,11250075000,1200000000,0"
# A row of 8 KB measures 8012 bytes (8000, a 4-byte header, a 4-byte int), and
# 33504 x 8012 = 268434048 is the most rows under the 256 MiB cap (268435456). So
# this shape pins the cap's value, and that the byte count goes back to 0 after
# each flush: without that, every row group after the first holds one row.
check "the 8 KB rows make 5 row groups of 15984 to 33504 rows: the cap closes each one just under 256 MiB" \
	"$(q "SELECT count(*) || ',' || min(rowcount) || ',' || max(rowcount) FROM pgcolumnar.stats('lv_rg')")" \
	"5,15984,33504"
check "10000 rows of 120 KB text, 1.2 GB for one chunk group, load and are stored exactly" \
	"$(lv_load "INSERT INTO lv_cg SELECT g, repeat('x', 120000) FROM generate_series(1, 10000) g")|$(q "$LVSUM('x', 120000)) FROM lv_cg")" \
	"INSERT 0 10000|10000,50005000,1200000000,0"
# The same 1.2 GB copied from heap, which stores each 8 KB value compressed to about
# 100 bytes. The writer detoasts every value before it encodes it, so the cap must
# count a value at its raw size, not at the size it is stored at in the source.
psql_run "CREATE TABLE lv_hz (id int, t text);
          INSERT INTO lv_hz SELECT g, repeat('y', 8000) FROM generate_series(1, 150000) g;
          CREATE TABLE lv_hc (id int, t text) USING pgcolumnar;"
check "premise: heap stores the 150000 values of 8 KB compressed, under 20 MB in all" \
	"$(q "SELECT sum(pg_column_size(t)) < 20000000 FROM lv_hz")" "t"
check "150000 rows of 8 KB text that heap stores compressed, copied to columnar, load and are stored exactly" \
	"$(lv_load "INSERT INTO lv_hc SELECT * FROM lv_hz")|$(q "$LVSUM('y', 8000)) FROM lv_hc")" \
	"INSERT 0 150000|150000,11250075000,1200000000,0"
psql_run "DROP TABLE lv_rg, lv_cg, lv_hz, lv_hc;"

# ---- the row size limit (#2178) ------------------------------------------------------
# A row's values may take at most 1056964608 bytes uncompressed (1 GiB less 16 MiB),
# and a value in a column whose zone map keeps a minimum and a maximum half that,
# 528482304. A value counts with its 4-byte header: a text of n characters is n + 4.
# Before #2178 such a row failed partway through its flush with PostgreSQL's raw
# buffer error, or loaded at many times its size in memory. The writer now measures
# the row first and refuses it with 54000, before it buffers or reserves anything.
#
# Both sides of each limit are reached with pgcolumnar.row_bytes_limit_test, a test
# setting that lowers the limit (here to 1200000 bytes, so 600000 for one value): a
# row at the real limit needs about 15 GB of memory to load. The real limits are
# then refused one byte over, copying from heap, where the values are stored
# compressed: a refusal reads only their headers, so the backend's peak memory
# stays under 256 MB, less than any one of the values.
lv_sess() {	# lv_sess SQL... -> psql's verbose output of the statements, one session
	local a=() s
	for s in "$@"; do a+=(-c "$s"); done
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At -q \
		-v VERBOSITY=verbose "${a[@]}" 2>&1
}
lv_err() {	# lv_err OUTPUT -> "SQLSTATE|message" of its last error, or "ok"
	local e
	e="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1|\2/p' <<<"$1" | tail -1)"
	echo "${e:-ok}"
}
lv_errs() {	# lv_errs OUTPUT -> the SQLSTATE of every error in it, comma-separated
	sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*$/\1/p' <<<"$1" | paste -sd, -
}
lv_dh() {	# lv_dh OUTPUT -> "detail|hint" of its last error
	echo "$(sed -n 's/^DETAIL: *//p' <<<"$1" | tail -1)|$(sed -n 's/^HINT: *//p' <<<"$1" | tail -1)"
}
LIM="SET pgcolumnar.row_bytes_limit_test = 1200000"
HWM="SELECT 'hwm:' || (substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')::bigint < 262144)"
lv_hwm() {	# lv_hwm OUTPUT -> t when the session's peak memory was under 256 MB
	sed -n 's/^hwm://p' <<<"$1" | tail -1
}
LVSIG0="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)"
psql_run "CREATE TABLE lv_lim (id int, a text, b text, c text) USING pgcolumnar;
          CREATE TABLE lv_val (v text) USING pgcolumnar;
          CREATE TABLE lv_js (j json) USING pgcolumnar;
          CREATE TABLE lv_sp (k text, a text, b text, c text) USING pgcolumnar;
          CREATE TABLE lv_spc (k text, a text, b text, c text) USING pgcolumnar;"
check "premise: pgcolumnar.row_bytes_limit_test is 0 by default and 1200000 once set" \
	"$(q "SELECT current_setting('pgcolumnar.row_bytes_limit_test')")|$(lv_sess "$LIM" "SELECT current_setting('pgcolumnar.row_bytes_limit_test')")" \
	"0|1200000"
LVLEN="SELECT count(*) || ',' || coalesce(sum(4 + octet_length(a) + octet_length(b) + octet_length(c) + 12), 0) FROM lv_lim"
check "under a 1200000-byte limit, a row of exactly 1200000 bytes, an int and three text values, loads" \
	"$(lv_err "$(lv_sess "$LIM" "INSERT INTO lv_lim VALUES (1, repeat('a', 399992), repeat('b', 399996), repeat('c', 399996))")")|$(q "$LVLEN")" \
	"ok|1,1200000"
out="$(lv_sess "$LIM" "INSERT INTO lv_lim VALUES (1, repeat('a', 399992), repeat('b', 399996), repeat('c', 399997))")"
check "a row one byte over the limit is refused with 54000, naming the table, the row's size and the limit" \
	"$(lv_err "$out")" '54000|row is too big for pgcolumnar table "lv_lim": size 1200001, maximum size 1200000'
check "the row refusal's detail names the largest value's column and size, and its hint says where such values go" \
	"$(lv_dh "$out")" 'The size counts each value uncompressed. The largest value is in column "c", 400001 bytes.|Store the largest values in a heap table, or split the row across tables.'
out="$(lv_sess "$LIM" "INSERT INTO lv_lim VALUES (1, repeat('a', 399993), repeat('b', 399996), repeat('c', 399996))")"
check "when two values tie for the largest, the row refusal's detail names the first one's column" \
	"$(lv_err "$out")|$(sed -n 's/^DETAIL: *//p' <<<"$out" | tail -1)" \
	'54000|row is too big for pgcolumnar table "lv_lim": size 1200001, maximum size 1200000|The size counts each value uncompressed. The largest value is in column "b", 400000 bytes.'
check "the table holds only the row at the limit, intact" \
	"$(q "$LVLEN")|$(q "SELECT md5(id || a || b || c) = md5(1 || repeat('a', 399992) || repeat('b', 399996) || repeat('c', 399996)) FROM lv_lim")" "1,1200000|t"
check "a text value of exactly half the limit, 600000 bytes, loads" \
	"$(lv_err "$(lv_sess "$LIM" "INSERT INTO lv_val VALUES (repeat('v', 599996))")")|$(q "SELECT count(*) || ',' || sum(octet_length(v) + 4) FROM lv_val")" \
	"ok|1,600000"
out="$(lv_sess "$LIM" "INSERT INTO lv_val VALUES (repeat('v', 599997))")"
check "a text value one byte over half the limit is refused with 54000, naming the column, the table, its size and the maximum" \
	"$(lv_err "$out")" '54000|value in column "v" of pgcolumnar table "lv_val" is too big: size 600001, maximum size 600000'
check "the value refusal's detail gives the row limit and why half of it, and its hint says where such values go" \
	"$(lv_dh "$out")" 'A column with a minimum and a maximum in its zone map holds a value of at most half the 1200000 bytes a row may take, because the zone map stores the value twice.|Store values this large in a heap table.'
check "premise: json has no default btree operator class, so a json column's zone map keeps no minimum or maximum" \
	"$(q "SELECT count(*) FROM pg_opclass c JOIN pg_am m ON m.oid = c.opcmethod WHERE m.amname = 'btree' AND c.opcdefault AND c.opcintype = 'json'::regtype")" "0"
check "a json value of 900000 bytes, over half the limit and under it, loads" \
	"$(lv_err "$(lv_sess "$LIM" "INSERT INTO lv_js VALUES (('\"' || repeat('j', 899994) || '\"')::json)")")|$(q "SELECT count(*) || ',' || sum(octet_length(j::text) + 4) FROM lv_js")" \
	"ok|1,900000"
# One transaction: a refused single row, then a refused second row of a two-row
# INSERT, each rolled back to a savepoint. The control does the same without the
# refused single row, and its two-row INSERT fails on the second row for another
# reason, a division by zero at run time. Both two-row INSERTs reserve row numbers
# for their first row and then fail, so neither flushes or gives any back
# (#2180), and the two tables' item pointers agree only if a refused row reserves
# no row numbers.
OVR="(NULL, repeat('a', 399996), repeat('b', 399996), repeat('c', 399997))"
out="$(lv_sess "$LIM" "BEGIN" "INSERT INTO lv_sp VALUES ('k1', NULL, NULL, NULL)" "SAVEPOINT s" \
	"INSERT INTO lv_sp VALUES $OVR" "ROLLBACK TO SAVEPOINT s" \
	"INSERT INTO lv_sp VALUES ('x', NULL, NULL, NULL), $OVR" "ROLLBACK TO SAVEPOINT s" \
	"INSERT INTO lv_sp VALUES ('k2', NULL, NULL, NULL)" "COMMIT")"
lv_sess "$LIM" "BEGIN" "INSERT INTO lv_spc VALUES ('k1', NULL, NULL, NULL)" "SAVEPOINT s" "ROLLBACK TO SAVEPOINT s" \
	"INSERT INTO lv_spc VALUES ('x', NULL, NULL, NULL), ('y', NULL, NULL, (1 / (0 * random())::int)::text)" "ROLLBACK TO SAVEPOINT s" \
	"INSERT INTO lv_spc VALUES ('k2', NULL, NULL, NULL)" "COMMIT" >/dev/null
check "after ROLLBACK TO SAVEPOINT past two refused rows, the transaction commits the rows around them and nothing of either statement" \
	"$(lv_errs "$out")|$(lv_err "$out")|$(q "SELECT string_agg(k, ',' ORDER BY k) || ',' || count(a) FROM lv_sp")" \
	'54000,54000|54000|row is too big for pgcolumnar table "lv_sp": size 1200001, maximum size 1200000|k1,k2,0'
check "premise: the control's rows are the same, and its first write in the savepoint used up row numbers" \
	"$(q "SELECT string_agg(k, ',' ORDER BY k) FROM lv_spc")|$(q "SELECT (max(ctid) > '(1,0)'::tid) FROM lv_spc")" "k1,k2|t"
check "a refused row reserves no row numbers: each row's item pointer equals the control's" \
	"$(q "SELECT string_agg(k || ctid::text, ',' ORDER BY k) FROM lv_sp")" "$(q "SELECT string_agg(k || ctid::text, ',' ORDER BY k) FROM lv_spc")"

# The real limits, one byte over, copied from heap. Heap's UPDATEs keep each value
# TOASTed on its own; one INSERT of all three would build a tuple past 1 GB.
psql_run "CREATE TABLE lv_rowh (a text, b text, c text);
          CREATE TABLE lv_row (a text, b text, c text) USING pgcolumnar;
          CREATE TABLE lv_oneh (v text);
          CREATE TABLE lv_one (v text) USING pgcolumnar;"
psql_run "INSERT INTO lv_rowh (a) VALUES (repeat('a', 352321532));"
psql_run "UPDATE lv_rowh SET b = repeat('b', 352321532);"
psql_run "UPDATE lv_rowh SET c = repeat('c', 352321533);"
psql_run "INSERT INTO lv_oneh VALUES (repeat('v', 528482301));"
check "premise: heap holds a row of 1056964609 bytes uncompressed and a text value of 528482305, under 50 MB stored" \
	"$(q "SELECT sum(octet_length(a) + octet_length(b) + octet_length(c) + 12) || ',' || (sum(pg_column_size(a) + pg_column_size(b) + pg_column_size(c)) < 50000000) FROM lv_rowh")|$(q "SELECT sum(octet_length(v) + 4) || ',' || (sum(pg_column_size(v)) < 50000000) FROM lv_oneh")" \
	"1056964609,true|528482305,true"
check "premise: a fresh backend's peak memory is under 256 MB, less than any of the values" \
	"$(lv_hwm "$(lv_sess "$HWM")")" "true"
out="$(lv_sess "SET statement_timeout = '60s'" "INSERT INTO lv_row SELECT * FROM lv_rowh" "$HWM")"
check "a row one byte over the 1056964608-byte limit, copied from heap, is refused with 54000, naming the table, its size and the limit" \
	"$(lv_err "$out")|$(lv_dh "$out")" \
	'54000|row is too big for pgcolumnar table "lv_row": size 1056964609, maximum size 1056964608|The size counts each value uncompressed. The largest value is in column "c", 352321537 bytes.|Store the largest values in a heap table, or split the row across tables.'
check "the row refusal comes before any value is read: the backend's peak memory stays under 256 MB" "$(lv_hwm "$out")" "true"
out="$(lv_sess "SET statement_timeout = '60s'" "INSERT INTO lv_one SELECT * FROM lv_oneh" "$HWM")"
check "a text value one byte over the 528482304-byte maximum, copied from heap, is refused with 54000, naming the column, the table, its size and the maximum" \
	"$(lv_err "$out")" '54000|value in column "v" of pgcolumnar table "lv_one" is too big: size 528482305, maximum size 528482304'
check "the value refusal comes before the value is read: the backend's peak memory stays under 256 MB" "$(lv_hwm "$out")" "true"
LVSIG1="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)"
check "the refused rows leave both tables empty, and no backend died" \
	"$(q "SELECT (SELECT count(*) FROM lv_row) || ',' || (SELECT count(*) FROM lv_one)")|$(( ${LVSIG1:-99} - ${LVSIG0:-0} ))" \
	"0,0|0"
psql_run "DROP TABLE lv_lim, lv_val, lv_js, lv_sp, lv_spc, lv_rowh, lv_row, lv_oneh, lv_one;"

# ---- 1.1 GB of incompressible text in one chunk group's rows (opt-in) -----------------
OVER="1.1 GB of incompressible text in one chunk group's rows loads, and the server stays up"
if [ "${PGC_RUN_OVER_1GB:-0}" = 1 ]; then
	psql_run "CREATE TABLE lv_huge (id int, big text) USING pgcolumnar;"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-v VERBOSITY=sqlstate -c "SET statement_timeout = '900s'; SET pgcolumnar.compression = none;" \
		-c "INSERT INTO lv_huge SELECT k, $(mb 1 "k' || k || '") FROM generate_series(1, 1100) k;" 2>&1)"
	st="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | tail -1)"
	check "$OVER" "${st:-committed}|$(q "SELECT count(*) || ',' || sum(length(big)) FROM lv_huge" | tail -1)|$(q "SELECT 1" | tail -1)" \
		"committed|1100,1153433600|1"
else
	check_skip "$OVER" "SKIP  $OVER (set PGC_RUN_OVER_1GB=1; it needs several GB of memory)" "opt-in heavy arm"
fi

# ---- a lone row past 256 MiB under parallel_flush (opt-in) ---------------------------
# With parallel_flush on, a row of one 400 MB value loads, because a row past 256 MiB
# flushes serially (#2178). The parallel path copies a column's values and its
# minimum and maximum into one buffer, three times 400 MB, which failed with 54000
# before. It needs several GB of memory, so it is opt-in.
PAR="with parallel_flush on, a row of one 400 MB text value loads and flushes serially"
PARP="premise: with parallel_flush on, a one-row INSERT into the same shape of table flushes in parallel"
if [ "${PGC_RUN_OVER_1GB:-0}" = 1 ]; then
	psql_run "CREATE TABLE lv_parh (id int, v text);
	          CREATE TABLE lv_par (id int, v text) USING pgcolumnar;
	          CREATE TABLE lv_parp (id int, v text) USING pgcolumnar;"
	out="$(lv_sess "SET client_min_messages = debug1" "SET pgcolumnar.parallel_flush = on" "INSERT INTO lv_parp VALUES (1, 'p')")"
	check "$PARP" "$(grep -oE 'parallel_flush dispatch: .*-> (parallel|serial)' <<<"$out" | tail -1 | sed 's/^.*-> //')" "parallel"
	psql_run "INSERT INTO lv_parh VALUES (1, repeat('p', 419430400));"
	out="$(lv_sess "SET statement_timeout = '900s'" "SET client_min_messages = debug1" "SET pgcolumnar.parallel_flush = on" "INSERT INTO lv_par SELECT * FROM lv_parh")"
	check "$PAR" "$(lv_err "$out")|$(grep -oE 'parallel_flush dispatch: .*-> (parallel|serial)' <<<"$out" | tail -1 | sed 's/^.*-> //')|$(q "SELECT count(*) || ',' || sum(length(v)) || ',' || bool_and(v = repeat('p', 419430400)) FROM lv_par" | tail -1)|$(q "SELECT 1" | tail -1)" \
		"ok|serial|1,419430400,true|1"
	psql_run "DROP TABLE lv_parh, lv_par, lv_parp;"
else
	check_skip "$PARP" "SKIP  $PARP (set PGC_RUN_OVER_1GB=1; the arm it premises needs several GB of memory)" "opt-in heavy arm"
	check_skip "$PAR" "SKIP  $PAR (set PGC_RUN_OVER_1GB=1; it needs several GB of memory)" "opt-in heavy arm"
fi

pgc_summary
