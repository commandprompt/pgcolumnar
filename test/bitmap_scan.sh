#!/usr/bin/env bash
#
# pgColumnar: bitmap heap scans on a columnar table (#2108).
#
# The access method used to set no bitmap-scan callback, so the planner never
# built a Bitmap Heap Scan on a columnar table: GIN and BRIN indexes were built
# and kept up to date on every write but no plan could read them, and two btree
# conditions joined by OR or AND could not be combined with BitmapOr or
# BitmapAnd. The callbacks are now set for every major (15 to 17 declare
# scan_bitmap_next_block and scan_bitmap_next_tuple; 18 moved the iteration into
# the access method and declares only the latter).
#
# A bitmap names synthetic blocks: row r is offset r % 291 + 1 of block r / 291,
# so a block is a run of 291 row numbers, inside one row group or across a
# group boundary. The scan settles which rows of a block the snapshot sees in
# one pass over the block (the group's delete marks read once, the #2247
# registry of which command wrote a row applied), then fetches each live row
# through the deferred slot, which decodes from the statement's fetch cache, so
# a group's columns are decoded once while the scan is in it.
#
# Three things are specific to columnar and each has a check below that fails
# without it:
#
#   - BRIN bounds its walk by RelationGetNumberOfBlocks, which for a columnar
#     table is the size of its compressed file: 15 pages here against 217
#     synthetic blocks. While BRIN builds a bitmap for a columnar table the
#     access method reports the synthetic count, so no range is left out.
#   - Through PG 17 the executor prefetches the blocks a bitmap names as pages
#     of the file. Past the first segment's 131,072 blocks that opens a segment
#     that does not exist and raises an error, so the prefetch is turned off for
#     columnar tables (PG 18 hands prefetching to the access method).
#   - The scan's slot records the columns the node reads, its recheck
#     conditions included (#2057), and the decode counter shows it.
#
# EVERY ANSWER IS COMPARED WITH A HEAP COPY BY MD5, and every plan the
# comparison relies on is asserted first. Plans are forced towards bitmap scans
# (no sequential or index scan, no columnar custom scan, no parallelism unless
# asked); each query runs in a session of its own with the settings in
# PGOPTIONS.
#
# The buffer arms count buffers, never time: a selective BRIN query against a
# full scan, and 291 rows of one group against one row of it, which is where a
# decode or a catalog read per row instead of per group or per block shows.
#
# Usage:  test/bitmap_scan.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
CRASHES_BEFORE="$(crashes)"

BM="-c enable_seqscan=off -c enable_indexscan=off -c enable_indexonlyscan=off -c pgcolumnar.enable_custom_scan=off -c max_parallel_workers_per_gather=0"
PAR="-c enable_seqscan=off -c enable_indexscan=off -c enable_indexonlyscan=off -c pgcolumnar.enable_custom_scan=off -c max_parallel_workers_per_gather=2 -c parallel_setup_cost=0 -c parallel_tuple_cost=0 -c min_parallel_table_scan_size=0 -c min_parallel_index_scan_size=0"
NL="$BM -c enable_hashjoin=off -c enable_mergejoin=off -c enable_material=off"

qo() {	# qo OPTIONS SQL -> the last line of the answer, or the first ERROR line
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$1" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -qAt -c "$2" 2>&1)" || { grep -m1 -E 'ERROR|FATAL|server' <<<"$out"; return; }
	tail -1 <<<"$out"
}
plan() {	# plan OPTIONS SQL -> EXPLAIN (COSTS OFF) as one line, nodes joined by |
	env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$1" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qAt -c "EXPLAIN (COSTS OFF) $2" 2>&1 | tr '\n' '|'
}
analyze() {	# analyze OPTIONS SQL -> EXPLAIN (ANALYZE, BUFFERS) as one line
	env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$1" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qAt -c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) $2" 2>&1 | tr '\n' '|'
}
found() {	# found TEXT REGEX -> every match, in order, each followed by |
	grep -oE "$2" <<<"$(tr '|' '\n' <<<"$1")" | tr '\n' '|'
}
# top_buffers TEXT -> shared hit + read of the plan's first Buffers: line
top_buffers() {
	local line h r
	line="$(grep -oE 'Buffers: shared[^|]*' <<<"$1" | head -1 | sed 's/, local .*//')"
	[ -n "$line" ] || return
	h="$(grep -oE 'hit=[0-9]+' <<<"$line" | cut -d= -f2)"; r="$(grep -oE 'read=[0-9]+' <<<"$line" | cut -d= -f2)"
	echo $(( ${h:-0} + ${r:-0} ))
}
# both OPTIONS TEMPLATE -> "same" when the columnar table (bm) and the heap copy
# (bmh) give the same md5, else both answers; a side that is not an md5 is
# shown, never compared
both() {
	local a b
	a="$(qo "$1" "${2//TBL/${3:-bm}}")"; b="$(qo "$1" "${2//TBL/${4:-bmh}}")"
	if [[ "$a" =~ ^[0-9]+\|[0-9a-f]{32}$ ]] && [ "$a" = "$b" ]; then echo same
	else echo "columnar=[$a] heap=[$b]"; fi
}
ROWS="count(*) || '|' || md5(coalesce(string_agg(id || ':' || a || ':' || b || ':' || coalesce(pad, '-') || ':' || array_to_string(tags, ','), ',' ORDER BY id), ''))"

# ---- the fixture: the same rows on columnar and on heap ----------------------
#
# Row groups of 10,000 rows, so a group boundary falls inside a bitmap block
# (10,000 is not a multiple of 291). Rows 60,001 to 63,000 are written after the
# indexes, so they are in GIN's pending list and in a BRIN range never
# summarised. Then some rows are deleted and some updated, on both tables.
FILL="timestamptz '2026-01-01 00:00+00' + g * interval '1 minute', g % 101, g % 103,
	ARRAY['t' || g % 50, 'u' || g % 7], to_tsvector('simple', 'w' || g % 40 || ' z' || g % 9), 'p' || g"
for am in pgcolumnar heap; do
	t=bm; [ "$am" = heap ] && t=bmh
	psql_run "SET pgcolumnar.stripe_row_limit = 10000;
		DROP TABLE IF EXISTS $t;
		CREATE TABLE $t (id int, ts timestamptz, a int, b int, tags text[], doc tsvector, pad text) USING $am;
		INSERT INTO $t SELECT g, $FILL FROM generate_series(1, 60000) g;
		CREATE INDEX ${t}_ts ON $t USING brin (ts) WITH (pages_per_range = 4);
		CREATE INDEX ${t}_tags ON $t USING gin (tags);
		CREATE INDEX ${t}_doc ON $t USING gin (doc);
		CREATE INDEX ${t}_a ON $t (a);
		CREATE INDEX ${t}_b ON $t (b);
		INSERT INTO $t SELECT g, $FILL FROM generate_series(60001, 63000) g;
		DELETE FROM $t WHERE id % 17 = 0;
		UPDATE $t SET pad = 'upd' || id, a = a + 1 WHERE id % 23 = 0;
		ANALYZE $t;"
done
psql_run "DROP TABLE IF EXISTS k; CREATE TABLE k AS SELECT x FROM generate_series(1, 9) x; ANALYZE k;
	DROP TABLE IF EXISTS k2; CREATE TABLE k2 AS SELECT x FROM generate_series(1, 9) x UNION ALL VALUES (500), (501); ANALYZE k2;"

check "premise: both tables hold 59,295 live rows, the columnar one in 8 row groups" \
	"$(q "SELECT count(*) FROM bm")|$(q "SELECT count(*) FROM bmh")|$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('bm')")" \
	"59295|59295|8"
check "premise: a row group boundary falls inside a bitmap block" \
	"$(q "SELECT count(*) > 0 FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('bm') AND first_row_number > 1 AND first_row_number % 291 <> 0")" "t"
check "premise: the columnar table's file has fewer pages than its row numbers fill blocks" \
	"$(q "SELECT (pg_relation_size('bm') / current_setting('block_size')::int) < max((ctid::text::point)[0]) FROM bm")" "t"

# ---- BRIN ------------------------------------------------------------------
BRIN_Q="SELECT $ROWS FROM TBL WHERE ts >= timestamptz '2026-01-01 00:00+00' + LO * interval '1 minute' AND ts < timestamptz '2026-01-01 00:00+00' + HI * interval '1 minute'"
brin() { local s="${BRIN_Q//LO/$1}"; echo "${s//HI/$2}"; }
check "the BRIN range query plans a Bitmap Heap Scan over a Bitmap Index Scan on the BRIN index" \
	"$(found "$(plan "$BM" "$(brin 9800 10400 | sed 's/TBL/bm/')")" 'Bitmap Heap Scan on bm|Bitmap Index Scan on bm_ts')" \
	"Bitmap Heap Scan on bm|Bitmap Index Scan on bm_ts|"
differ=""
for r in "100 400" "9800 10400" "29000 31000" "55000 56000"; do
	res="$(both "$BM" "$(brin $r)")"; [ "$res" = same ] || differ="$differ [$r] $res"
done
check "a BRIN range query returns the rows heap returns, at the start, across a group boundary and past the file's last page" \
	"${differ:-same}" "same"
check "a BRIN range query finds rows written after the index was built, in a range never summarised, as heap does" \
	"$(both "$BM" "$(brin 60500 62500)")" "same"
check "a BRIN query reading only the last column rechecks its range and returns heap's rows" \
	"$(both "$BM" "SELECT count(*) || '|' || md5(string_agg(pad, ',' ORDER BY pad)) FROM TBL WHERE ts >= timestamptz '2026-01-01 00:00+00' + 20000 * interval '1 minute' AND ts < timestamptz '2026-01-01 00:00+00' + 20500 * interval '1 minute'")" "same"

# ---- GIN -------------------------------------------------------------------
check "the GIN array query plans a Bitmap Heap Scan over a Bitmap Index Scan on the GIN index" \
	"$(found "$(plan "$BM" "SELECT count(*) FROM bm WHERE tags @> ARRAY['t3']")" 'Bitmap Heap Scan on bm|Bitmap Index Scan on bm_tags')" \
	"Bitmap Heap Scan on bm|Bitmap Index Scan on bm_tags|"
check "a GIN array containment query returns the rows heap returns" \
	"$(both "$BM" "SELECT $ROWS FROM TBL WHERE tags @> ARRAY['t3', 'u2']")" "same"
check "a GIN array query finds rows written after the index was built (its pending list), as heap does" \
	"$(both "$BM" "SELECT $ROWS FROM TBL WHERE tags @> ARRAY['t7'] AND id > 60000")" "same"
check "the full-text query plans a Bitmap Index Scan on the tsvector GIN index" \
	"$(found "$(plan "$BM" "SELECT count(*) FROM bm WHERE doc @@ to_tsquery('simple', 'w3 & z4')")" 'Bitmap Heap Scan on bm|Bitmap Index Scan on bm_doc')" \
	"Bitmap Heap Scan on bm|Bitmap Index Scan on bm_doc|"
check "a GIN full-text query returns the rows heap returns" \
	"$(both "$BM" "SELECT $ROWS FROM TBL WHERE doc @@ to_tsquery('simple', 'w3 & z4')")" "same"

# ---- BitmapOr and BitmapAnd over btree --------------------------------------
check "a = 1 OR b = 2 plans a BitmapOr of Bitmap Index Scans on both btree indexes" \
	"$(found "$(plan "$BM" "SELECT count(*) FROM bm WHERE a = 1 OR b = 2")" 'BitmapOr|Bitmap Index Scan on bm_[ab]' | tr '|' '\n' | LC_ALL=C sort | tr '\n' '|')" \
	"Bitmap Index Scan on bm_a|Bitmap Index Scan on bm_b|BitmapOr|"
check "a = 1 OR b = 2 through BitmapOr returns the rows heap returns" \
	"$(both "$BM" "SELECT $ROWS FROM TBL WHERE a = 1 OR b = 2")" "same"
check "a = 5 AND b = 7 plans a BitmapAnd of Bitmap Index Scans on both btree indexes" \
	"$(found "$(plan "$BM" "SELECT count(*) FROM bm WHERE a = 5 AND b = 7")" 'BitmapAnd|Bitmap Index Scan on bm_[ab]' | tr '|' '\n' | LC_ALL=C sort | tr '\n' '|')" \
	"Bitmap Index Scan on bm_a|Bitmap Index Scan on bm_b|BitmapAnd|"
check "a = 5 AND b = 7, or a < 3 AND b < 3, through BitmapAnd returns the rows heap returns" \
	"$(both "$BM" "SELECT $ROWS FROM TBL WHERE (a = 5 AND b = 7) OR (a < 3 AND b < 3)")" "same"

# ---- what the scan decodes, and EXPLAIN ANALYZE's block counts ----------------
decodes() {	# decodes OPTIONS SQL -> each distinct "decodes N of M" line as "COUNTx N of M"
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$1 -c client_min_messages=debug2" \
		psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At -c "$2" 2>&1 >/dev/null)"
	grep -o 'deferred fetch decodes [0-9]* of [0-9]* columns' <<<"$out" \
		| awk '{print $4" "$6}' | sort -n | uniq -c \
		| awk '{printf "%s%sx %s of %s", (NR>1?", ":""), $1, $2, $3} END {if (NR == 0) printf "no decode lines"}'
}
check "a bitmap scan reading the last column decodes 2 of 7 columns per row: the recheck column and the one read" \
	"$(decodes "$BM" "SELECT pad FROM bm WHERE b = 7")" "$(q "SELECT count(*) FROM bmh WHERE b = 7")x 2 of 7"
check "EXPLAIN ANALYZE counts one exact block for each block the matching rows lie in" \
	"$(found "$(analyze "$BM" "SELECT count(*) FROM bm WHERE b = 7")" 'Heap Blocks: [a-z=0-9 ]*' | sed 's/ *|$//')" \
	"Heap Blocks: exact=$(q "SELECT count(DISTINCT (ctid::text::point)[0]) FROM bm WHERE b = 7")"

# ---- lossy bitmaps -------------------------------------------------------------
# 900,000 rows, 3,093 blocks: more than a 64 kB bitmap holds exactly, so it goes
# lossy and every row of a lossy block is returned and rechecked.
for am in pgcolumnar heap; do
	t=lz; [ "$am" = heap ] && t=lzh
	psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t (id int, b int, a int, pad text) USING $am;
		INSERT INTO $t SELECT g, g % 103, g % 101, 'z' || g FROM generate_series(1, 900000) g;
		CREATE INDEX ${t}_b ON $t (b); DELETE FROM $t WHERE id % 13 = 0; ANALYZE $t;"
done
LOSSY="$BM -c work_mem=64kB"
LZ_Q="SELECT count(*) || '|' || md5(string_agg(id || ':' || a || ':' || pad, ',' ORDER BY id)) FROM TBL WHERE b < 40"
lzplan="$(analyze "$LOSSY" "${LZ_Q//TBL/lz}")"
check "with work_mem at 64kB the bitmap on lz goes lossy" \
	"$(grep -qE 'lossy=[1-9]' <<<"$lzplan" && echo lossy || echo "not lossy: $(found "$lzplan" 'Heap Blocks: [a-z=0-9 ]*')")" "lossy"
check "a lossy bitmap returns the rows heap returns, each lossy block's rows rechecked" \
	"$(both "$LOSSY" "$LZ_Q" lz lzh)" "same"
check "EXPLAIN ANALYZE's exact and lossy blocks add up to the blocks the matching rows lie in" \
	"$(found "$lzplan" 'Heap Blocks: [a-z=0-9 ]*' | grep -oE '[0-9]+' | awk '{s += $1} END {if (NR) print s}')" \
	"$(q "SELECT count(DISTINCT (ctid::text::point)[0]) FROM lz WHERE b < 40")"

# ---- a rescan in a nested loop, and parallel workers -----------------------------
check "the join rescans a parameterized Bitmap Heap Scan on bm in a nested loop" \
	"$(found "$(plan "$NL" "SELECT count(*) FROM k JOIN bm ON bm.a = k.x")" 'Nested Loop|Bitmap Heap Scan on bm')" \
	"Nested Loop|Bitmap Heap Scan on bm|"
check "a bitmap heap scan rescanned in a nested loop returns the rows heap returns" \
	"$(both "$NL" "SELECT count(*) || '|' || md5(string_agg(k.x || ':' || TBL.id || ':' || TBL.pad, ',' ORDER BY k.x, TBL.id)) FROM k JOIN TBL ON TBL.a = k.x")" "same"
# A semi-join stops its inner scan at the first match, part-way through a
# block, and rescans for the next outer row: nothing of the old block may leak
# into the new scan. 500 and 501 match no row.
SEMI_Q="SELECT count(*) || ':' || string_agg(x::text, ',' ORDER BY x) FROM k2 WHERE EXISTS (SELECT 1 FROM TBL WHERE TBL.a = k2.x)"
check "the semi-join rescans a parameterized Bitmap Heap Scan on bm that stops at the first match" \
	"$(found "$(plan "$NL" "${SEMI_Q//TBL/bm}")" 'Nested Loop Semi Join|Bitmap Heap Scan on bm')" \
	"Nested Loop Semi Join|Bitmap Heap Scan on bm|"
check "a bitmap heap scan stopped part-way through a block and rescanned matches only its own rows, as heap's does" \
	"$(a="$(qo "$NL" "${SEMI_Q//TBL/bm}")"; b="$(qo "$NL" "${SEMI_Q//TBL/bmh}")"; [ "$a" = "$b" ] && [ "$a" = "9:1,2,3,4,5,6,7,8,9" ] && echo same || echo "columnar=[$a] heap=[$b]")" "same"
parplan="$(analyze "$PAR" "SELECT count(*) FROM bm WHERE b < 50 OR tags @> ARRAY['u3']")"
check "with parallel costs at 0 the plan is a Parallel Bitmap Heap Scan and workers are launched" \
	"$(found "$parplan" 'Parallel Bitmap Heap Scan on bm|Workers Launched: [1-9]' | sed 's/Launched: [1-9]/Launched: N/')" \
	"Workers Launched: N|Parallel Bitmap Heap Scan on bm|"
check "a parallel bitmap heap scan returns the rows heap returns" \
	"$(both "$PAR" "SELECT $ROWS FROM TBL WHERE b < 50 OR tags @> ARRAY['u3']")" "same"

# ---- prefetch ------------------------------------------------------------------
# Rows from row number 45,000,000 on, past block 131,072: the first segment of a
# file holds 131,072 pages, and through PG 17 the executor prefetches the
# blocks a bitmap names as pages of the file.
for am in pgcolumnar heap; do
	t=pf; [ "$am" = heap ] && t=pfh
	psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t (id int, b int) USING $am;
		INSERT INTO $t SELECT g, g % 10 FROM generate_series(1, 3000) g;"
	[ "$am" = pgcolumnar ] && psql_run "SELECT pgcolumnar.reserve_row_numbers_test('pf', 45000000);" >/dev/null
	psql_run "INSERT INTO $t SELECT g, g % 10 FROM generate_series(3001, 6000) g; CREATE INDEX ${t}_b ON $t (b); ANALYZE $t;"
done
check "premise: half of pf's rows lie past block 131072" \
	"$(q "SELECT count(*) FILTER (WHERE (ctid::text::point)[0] > 131072) FROM pf")" "3000"
PF_Q="SELECT count(*) || '|' || md5(string_agg(id::text, ',' ORDER BY id)) FROM TBL WHERE b = 3"
check "with effective_io_concurrency at 64, a bitmap scan over rows past the first segment's blocks returns heap's rows" \
	"$(both "$BM -c effective_io_concurrency=64" "$PF_Q" pf pfh)" "same"
check "with effective_io_concurrency at 0, the same scan returns heap's rows" \
	"$(both "$BM -c effective_io_concurrency=0" "$PF_Q" pf pfh)" "same"
# The prefetch is turned off for each bitmap scan the executor-start walk finds,
# and it reaches subplans only because planstate_tree_walker visits each node's
# initPlans and subPlans. Walking only the outer and inner children (jdatcmd's
# B1) left a scan in a scalar subquery or a MATERIALIZED CTE prefetching, and it
# failed past block 131072 while the top-level arm above stayed green.
PF_SUB="SELECT (SELECT count(*) || '|' || md5(string_agg(id::text, ',' ORDER BY id)) FROM TBL WHERE b = 3)"
PF_CTE="WITH m AS MATERIALIZED (SELECT id FROM TBL WHERE b = 3) SELECT count(*) || '|' || md5(string_agg(id::text, ',' ORDER BY id)) FROM m"
check "with effective_io_concurrency at 64, the same bitmap scan inside a scalar subquery returns heap's rows" \
	"$(both "$BM -c effective_io_concurrency=64" "$PF_SUB" pf pfh)" "same"
check "with effective_io_concurrency at 64, the same bitmap scan inside a MATERIALIZED CTE returns heap's rows" \
	"$(both "$BM -c effective_io_concurrency=64" "$PF_CTE" pf pfh)" "same"

# ---- writes in the same transaction --------------------------------------------
OWN_W="INSERT INTO TBL SELECT g, $FILL FROM generate_series(70001, 70300) g;
	UPDATE TBL SET pad = 'own' || id WHERE b = 7 AND id < 20000;
	DELETE FROM TBL WHERE b = 7 AND id BETWEEN 20000 AND 40000;"
OWN_R="SELECT $ROWS FROM TBL WHERE b = 7"
check "in one transaction, a bitmap scan sees the transaction's earlier INSERT, UPDATE and DELETE, as heap does" \
	"$(both "$BM" "BEGIN; ${OWN_W//$'\n'/ } $OWN_R; ROLLBACK;")" "same"
cc="$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$BM" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-c "BEGIN; DECLARE c CURSOR FOR ${OWN_R//TBL/bm}; ${OWN_W//TBL/bm} FETCH ALL FROM c; ROLLBACK;" 2>&1 | grep -E '^[0-9]+\|')"
ch="$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$BM" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-c "BEGIN; DECLARE c CURSOR FOR ${OWN_R//TBL/bmh}; ${OWN_W//TBL/bmh} FETCH ALL FROM c; ROLLBACK;" 2>&1 | grep -E '^[0-9]+\|')"
check "the cursor's query plans a Bitmap Heap Scan" \
	"$(found "$(plan "$BM" "${OWN_R//TBL/bm}")" 'Bitmap Heap Scan on bm')" "Bitmap Heap Scan on bm|"
check "a bitmap cursor declared before the transaction's INSERT, UPDATE and DELETE does not see them, as heap does" \
	"$([[ "$cc" =~ ^[0-9]+\|[0-9a-f]{32}$ ]] && [ "$cc" = "$ch" ] && echo same || echo "columnar=[$cc] heap=[$ch]")" "same"
check "premise: the cursor read differs from the read after the writes, so the cursor arm can tell them apart" \
	"$([ "$ch" != "$(qo "$BM" "BEGIN; ${OWN_W//TBL/bmh} $(sed 's/TBL/bmh/g' <<<"$OWN_R"); ROLLBACK;" | grep -E '^[0-9]+\|' | tail -1)" ] && echo differs || echo "same as after")" "differs"

# ---- another transaction's DELETE and UPDATE, at each isolation level ------------
# Session A opens a transaction and reads through a bitmap; another session then
# deletes and updates matching rows and commits; A reads again and commits; a
# new transaction reads a third time. Heap's three answers are the oracle.
SESS_DIR="$PGC_WORKDIR/sess"; mkdir -p "$SESS_DIR"; chmod 777 "$SESS_DIR"
IV_R="SELECT count(*) || '|' || md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM TBL WHERE k = 3 OR k = 5"
IV_W="DELETE FROM TBL WHERE k = 3 AND id % 2 = 0; UPDATE TBL SET v = v + 1000 WHERE k = 5 AND id % 3 = 0; UPDATE TBL SET k = 3 WHERE k = 8 AND id % 5 = 0;"
three_reads() {	# three_reads TABLE ISOLATION -> "r1 r2 r3"
	local t="$1" iso="$2" in="$SESS_DIR/$1.in" out="$SESS_DIR/$1.out" fd pid i r1 r2 r3
	rm -f "$in" "$out"; mkfifo "$in"; : >"$out"
	env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$BM" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAt <"$in" >"$out" 2>&1 &
	pid=$!
	exec {fd}<>"$in"
	printf '%s\n' "BEGIN ISOLATION LEVEL $iso;" "${IV_R//TBL/$t};" '\echo <<one>>' >&"$fd"
	i=0; while ! grep -q '<<one>>' "$out" && [ "$i" -lt 600 ]; do sleep 0.05; i=$((i + 1)); done
	qo "" "${IV_W//TBL/$t}" >/dev/null
	printf '%s\n' "${IV_R//TBL/$t};" "COMMIT;" '\echo <<two>>' '\q' >&"$fd"
	i=0; while ! grep -q '<<two>>' "$out" && [ "$i" -lt 600 ]; do sleep 0.05; i=$((i + 1)); done
	exec {fd}>&-
	wait "$pid" 2>/dev/null
	r1="$(grep -E '^[0-9]+\|' "$out" | sed -n 1p)"; r2="$(grep -E '^[0-9]+\|' "$out" | sed -n 2p)"
	r3="$(qo "$BM" "BEGIN ISOLATION LEVEL $iso; ${IV_R//TBL/$t}; COMMIT;")"
	echo "${r1:-none} ${r2:-none} ${r3:-none}"
}
for iso in "READ COMMITTED" "REPEATABLE READ" "SERIALIZABLE"; do
	for am in pgcolumnar heap; do
		t=iv; [ "$am" = heap ] && t=ivh
		psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t (id int, k int, v int) USING $am;
			INSERT INTO $t SELECT g, g % 200, g FROM generate_series(1, 40000) g;
			CREATE INDEX ${t}_k ON $t (k); ANALYZE $t;"
	done
	if [ "$iso" = "READ COMMITTED" ]; then
		check "the isolation arm's read plans a Bitmap Heap Scan on iv" \
			"$(found "$(plan "$BM" "${IV_R//TBL/iv}")" 'Bitmap Heap Scan on iv')" "Bitmap Heap Scan on iv|"
	fi
	rc="$(three_reads iv "$iso")"; rh="$(three_reads ivh "$iso")"
	read -r h1 h2 h3 <<<"$rh"
	if [ "$iso" = "READ COMMITTED" ]; then want="differs"; got="$([ "$h1" != "$h2" ] && [ "$h2" = "$h3" ] && echo differs || echo "heap: $rh")"
	else want="holds"; got="$([ "$h1" = "$h2" ] && [ "$h2" != "$h3" ] && echo holds || echo "heap: $rh")"; fi
	check "premise: at $iso heap's second read sees the other transaction's commit exactly when that level allows" "$got" "$want"
	check "at $iso, deleted and updated rows are absent from a bitmap scan exactly when they are absent on heap" \
		"$([[ "$rc" =~ ^[0-9]+\|[0-9a-f]{32}\ [0-9]+\|[0-9a-f]{32}\ [0-9]+\|[0-9a-f]{32}$ ]] && [ "$rc" = "$rh" ] && echo same || echo "columnar=[$rc] heap=[$rh]")" "same"
done

# ---- buffers: a selective BRIN query, and one group's rows against one row ----------
# bw holds 200,000 rows in groups of 10,000 with a payload that does not
# compress, so a full scan reads many pages. pages_per_range = 1 makes a BRIN
# range one block, 291 row numbers.
psql_run "SET pgcolumnar.stripe_row_limit = 10000; DROP TABLE IF EXISTS bw;
	CREATE TABLE bw (id int, ts timestamptz, payload text) USING pgcolumnar;
	INSERT INTO bw SELECT g, timestamptz '2026-01-01 00:00+00' + g * interval '1 second', md5(g::text) || md5((g * 7)::text) FROM generate_series(1, 200000) g;
	CREATE INDEX bw_ts ON bw USING brin (ts) WITH (pages_per_range = 1); ANALYZE bw;"
BW_Q="SELECT count(*), md5(string_agg(payload, ',' ORDER BY id)) FROM bw"
# block 400 holds row numbers 116,400 to 116,690, all inside the group of rows 110,001 to 120,000
ONE_BLOCK="$BW_Q WHERE ts >= timestamptz '2026-01-01 00:00+00' + 116400 * interval '1 second' AND ts <= timestamptz '2026-01-01 00:00+00' + 116690 * interval '1 second'"
ONE_ROW="$BW_Q WHERE ts = timestamptz '2026-01-01 00:00+00' + 116500 * interval '1 second'"
# block 687, the last, holds row numbers 199,917 to 200,207 and rows only to 200,000
LAST_BLOCK="$BW_Q WHERE ts >= timestamptz '2026-01-01 00:00+00' + 199917 * interval '1 second'"
p_block="$(analyze "$BM" "$ONE_BLOCK")"; p_row="$(analyze "$BM" "$ONE_ROW")"
p_full="$(analyze "-c max_parallel_workers_per_gather=0" "$BW_Q")"; p_last="$(analyze "$BM" "$LAST_BLOCK")"
b_block="$(top_buffers "$p_block")"; b_row="$(top_buffers "$p_row")"; b_full="$(top_buffers "$p_full")"; b_last="$(top_buffers "$p_last")"
echo "buffers: 291 rows of one block=$b_block, one row=$b_row, last block=$b_last, full scan=$b_full"
check "the 291-row and the one-row queries are Bitmap Heap Scans of one lossy block, returning 291 and 1 rows" \
	"$(found "$p_block" 'Bitmap Heap Scan on bw \(actual rows=[0-9]+|lossy=[0-9]+' | sed 's/(actual rows=\([0-9]*\)/\1/; s/\.00//')$(found "$p_row" 'Bitmap Heap Scan on bw \(actual rows=[0-9]+|lossy=[0-9]+' | sed 's/(actual rows=\([0-9]*\)/\1/; s/\.00//')" \
	"Bitmap Heap Scan on bw 291|lossy=1|Bitmap Heap Scan on bw 1|lossy=1|"
check "premise: the full scan reads more than 400 buffers" \
	"$(pgc_is_number "$b_full" && [ "$b_full" -gt 400 ] && echo yes || echo "no: [$b_full]")" "yes"
check "a selective BRIN query reads fewer than a tenth of the buffers a full scan reads" \
	"$(pgc_is_number "$b_block" && pgc_is_number "$b_full" && [ $((b_block * 10)) -lt "$b_full" ] && echo yes || echo "no: bitmap=[$b_block] full=[$b_full]")" "yes"
check "the last block, partly past the last row number, is one lossy block of 84 rows" \
	"$(found "$p_last" 'Bitmap Heap Scan on bw \(actual rows=[0-9]+|lossy=[0-9]+' | sed 's/(actual rows=\([0-9]*\)/\1/; s/\.00//')" \
	"Bitmap Heap Scan on bw 84|lossy=1|"
check "the last block reads at most twice the buffers of a full block: row numbers no group holds are not looked up one by one" \
	"$(pgc_is_number "$b_last" && pgc_is_number "$b_block" && [ "$b_last" -le $((2 * b_block)) ] && echo yes || echo "no: last block=[$b_last] full block=[$b_block]")" "yes"
check "291 rows of one row group read at most twice the buffers one row of it reads" \
	"$(pgc_is_number "$b_block" && pgc_is_number "$b_row" && [ "$b_block" -le $((2 * b_row)) ] && echo yes || echo "no: 291 rows=[$b_block] one row=[$b_row]")" "yes"

# ---- blocks without rows (#2717) -------------------------------------------------
# A table emptied in place goes on with its row numbers, and BRIN hands over every range
# without a summary, so the bitmap has all the blocks from before. Asking the catalog about
# each of 10,000 such blocks read 20,000 buffers.
# emptied N -> "<rows of a BRIN query on 10,000 rows, after N row numbers>|<its EXPLAIN
# ANALYZE>|<the rows of three rescans>|"
emptied() {
	env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$BM" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -v ON_ERROR_STOP=1 -qAt \
		-c "CREATE TEMP TABLE br (id int, v int) USING pgcolumnar ON COMMIT DELETE ROWS" -c "CREATE INDEX ON br USING brin (id)" \
		-c "BEGIN" -c "INSERT INTO br VALUES (1, 1)" -c "DO \$\$ BEGIN IF $1 > 0 THEN PERFORM pgcolumnar.reserve_row_numbers_test('br', $1); END IF; END \$\$" -c "COMMIT" \
		-c "BEGIN" -c "INSERT INTO br SELECT g, g FROM generate_series(1, 10000) g" -c "SELECT count(*) FROM br WHERE id < 50" \
		-c "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM br WHERE id < 50" \
		-c "SET LOCAL enable_material = off" -c "SET LOCAL enable_memoize = off" \
		-c "SELECT array_agg((SELECT count(*) FROM br WHERE id > 0 AND id < o * 100)) FROM generate_series(1, 3) o" 2>&1 | tr '\n' '|'
}
p_none="$(emptied 0)"; p_used="$(emptied 3000000)"; b_none="$(top_buffers "$p_none")"; b_used="$(top_buffers "$p_used")"
echo "buffers: no row numbers used before=$b_none, 3,000,000 used=$b_used"
check "a BRIN scan of a table emptied in place after 3,000,000 row numbers reads at most twice the buffers of a table that used none" \
	"$([[ "$p_none" == *"Bitmap Heap Scan on br"* && "$p_used" == *"Bitmap Heap Scan on br"* ]] && pgc_is_number "$b_none" && pgc_is_number "$b_used" && [ "$b_used" -le $((2 * b_none)) ] && echo yes || echo "no: used=[$b_used] none=[$b_none]")" "yes"
check "a BRIN scan of a table emptied in place finds its 49 rows, though its first row group starts inside a block" "${p_used%%|*}" "49"
p_used="${p_used%|}"
check "a BRIN scan of a table emptied in place finds the rows again at each rescan" "${p_used##*|}" "{99,199,299}"
# The outer INSERT's rows are visible to this cursor, those too that it writes later. So a
# block that had no row when the scan met the first row number without a group can have rows
# when the scan gets there: first in the write buffer, then in a new group. The first read
# is late, because the bitmap ends at the row numbers reserved then, and through PG 16 there
# are fewer of them when the cursor opens.
psql_run "DROP TABLE IF EXISTS gc, gclog; CREATE TABLE gc (id int, v int) USING pgcolumnar; CREATE INDEX ON gc USING brin (id); CREATE TABLE gclog (ids int[]);
	CREATE OR REPLACE FUNCTION gc_f(g int) RETURNS int VOLATILE LANGUAGE plpgsql AS \$\$
	DECLARE k refcursor := 'gck'; i int; a int[]; BEGIN
	IF g = 1500 THEN OPEN k FOR SELECT id FROM gc WHERE id > 0; END IF;
	IF g >= 3100 AND (g - 3100) % 200 = 0 THEN
		FOR n IN 1..700 LOOP FETCH k INTO i; EXIT WHEN NOT FOUND; a := a || i; END LOOP; INSERT INTO gclog VALUES (a);
	END IF; RETURN g; END \$\$;"
check "a bitmap cursor that a function opens inside an INSERT still finds the rows that the INSERT writes behind those it has read" \
	"$(qo "$BM" "SET pgcolumnar.stripe_row_limit = 3000; BEGIN; INSERT INTO gc SELECT g, gc_f(g) FROM generate_series(1, 9000) g;
		SELECT count(DISTINCT i) || ' of ' || count(i) || ' up to ' || max(i) FROM gclog, unnest(ids) i; ROLLBACK")" "4099 of 4099 up to 4099"

check "no backend terminated by signal during the suite" \
	"$(c="$(crashes)"; pgc_is_number "$c" && pgc_is_number "$CRASHES_BEFORE" && echo $((c - CRASHES_BEFORE)) || echo "unreadable [$c]")" "0"

pgc_summary
