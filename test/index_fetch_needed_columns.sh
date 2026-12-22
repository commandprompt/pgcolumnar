#!/usr/bin/env bash
#
# pgColumnar: an index fetch decodes the columns its scan reads, not every column
# before the last of them (#2057).
#
# The deferred index-fetch slot (#157) decodes when the executor asks, and the
# executor asks through slot_getsomeattrs for a PREFIX: the highest attribute it
# needs. A query reading column 41 of 41 therefore decoded all 41. Reported on a
# 40-text-column table: 300 nested-loop fetches took about 3 s reading c40 and
# 4 ms reading c1, against 1 to 3 ms on heap.
#
# The fix has two halves. The planner gives an indexed columnar table's scans an
# exact target list, by recording tableoid as needed by the relation itself, so
# an index scan names the columns it reads instead of carrying all of them. At
# executor start every index scan on a columnar table that projects records in
# its scan slot the columns of its target list, filter, original index
# conditions and original ORDER BY operators, and a fetch decodes only those.
# A whole-row reference leaves the scan alone.
#
# WHAT IS RISKED IS WRONG DATA, NOT SPEED. A column left out of the set reads as
# null and nothing raises. So most of this file reads every column, of every
# type and position, back through each way an index scan can be reached, and
# compares it with a heap copy by md5: a nested loop one column at a time, all
# columns together, a filter, an ORDER BY in both directions, a merge join, a
# lossy hash index that rechecks, a GiST ORDER BY that reorders, a parallel index
# scan, partitions, whole-row references, a correlated subquery, rows written in
# the same transaction, UPDATE and DELETE with RETURNING, AFTER triggers reading
# OLD and NEW, and a concurrent UPDATE of the same row.
#
# THE DETERMINISTIC MEASURE is the DEBUG2 line each deferred decode logs, "decodes
# N of M columns": N decoded out of the prefix of M asked for. On main the line
# does not exist. With the line and without the fix, reading c40 decodes 41 of
# 41; with the fix, 2 of 41 (the index key, which a lossy index would recheck,
# and c40). Times are not asserted; the PR reports them.
#
# NOT HERE: a bitmap heap scan, which since #2108 fetches through the same
# deferred slot and is narrowed the same way; test/bitmap_scan.sh covers it.
# NOT REACHABLE ON A COLUMNAR TABLE, and therefore not here: an EvalPlanQual
# recheck. Row locks work since #2095, but a concurrent writer of the same row
# gets 40001 rather than a recheck, as the concurrent UPDATE below pins.
#
# Usage:  test/index_fetch_needed_columns.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
CRASHES_BEFORE="$(crashes)"

# Index plans, forced: no seq or bitmap scan, no hash or merge join, no columnar
# custom scan, no parallelism. Each call is its own session, so the settings go
# in PGOPTIONS.
IDX="-c max_parallel_workers_per_gather=0 -c enable_seqscan=off -c enable_bitmapscan=off -c enable_hashjoin=off -c enable_mergejoin=off -c pgcolumnar.enable_custom_scan=off"
qo() {	# qo OPTIONS SQL -> the value
	PGOPTIONS="$1" q "$2"
}
qi() { qo "$IDX" "$1"; }

# decodes OPTIONS SQL -> each distinct "decodes N of M" line with its count, as
# "COUNTx N of M", comma-separated, in order of N then M
decodes() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$1 -c client_min_messages=debug2" \
		psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At -c "$2" 2>&1 >/dev/null)"
	grep -o 'deferred fetch decodes [0-9]* of [0-9]* columns' <<<"$out" \
		| awk '{print $4" "$6}' | sort -n -k1,1 -k2,2 | uniq -c \
		| awk '{printf "%s%sx %s of %s", (NR>1?", ":""), $1, $2, $3} END {if (NR == 0) printf "no decode lines"}'
}

# plan OPTIONS SQL -> the EXPLAIN (COSTS OFF, VERBOSE) text, one line
plan() {
	qo "$1" "EXPLAIN (COSTS OFF, VERBOSE) $2" | tr '\n' ' ' | tr -s ' '
}

# output_of PLAN NODE -> the Output: line that follows the first line naming NODE
output_of() {
	awk -v node="$2" 'found && /Output:/ {sub(/^.*Output: /, ""); print; exit} index($0, node) {found=1}' \
		<<<"$(tr '|' '\n' <<<"$1")"
}

# ---- the fixture: every type, a dropped column, a column added later ---------

TYPED="b bool, i2 int2, i4 int4, i8 int8, f4 float4, f8 float8, nm numeric(12,3), t text, vc varchar(20), ch char(5), d date, ts timestamp, tz timestamptz, iv interval, u uuid, by bytea, j jsonb, ar int[], ip inet, tm time, pt point"
TYPED_VALS="CASE WHEN g % 11 = 0 THEN NULL ELSE g % 2 = 0 END, (g % 30000)::int2, g * 7, g::int8 * 1000003, (g / 7.0)::float4, g / 3.0, (g * 1.5)::numeric(12,3), CASE WHEN g % 13 = 0 THEN NULL ELSE 't' || g END, ('v' || g)::varchar(20), lpad((g % 999)::text, 5, '0')::char(5), date '2020-01-01' + g, timestamp '2020-01-01' + g * interval '37 minutes', timestamptz '2020-01-01 00:00+00' + g * interval '61 seconds', make_interval(days => g % 40, secs => g % 60), md5(g::text)::uuid, decode(md5(g::text), 'hex'), jsonb_build_object('g', g, 'h', 'x' || g), ARRAY[g, g + 1, NULL], ('10.0.' || (g % 256) || '.' || (g % 200))::inet, time '00:00' + g * interval '1 second', point(g, -g)"
PADS=""; PAD_VALS=""
for i in $(seq 1 16); do PADS="$PADS, p$i text"; PAD_VALS="$PAD_VALS, 'p$i-' || repeat('x', 20) || g"; done
LAST_VAL="CASE WHEN g % 17 = 0 THEN NULL ELSE 'last' || g END"
make_fixture() {	# make_fixture TABLE AM
	psql_run "DROP TABLE IF EXISTS $1;
		CREATE TABLE $1 (id int, $TYPED$PADS, gone text, last text) USING $2;
		INSERT INTO $1 SELECT g, $TYPED_VALS$PAD_VALS, 'gone' || g, $LAST_VAL FROM generate_series(1, 4000) g;
		ALTER TABLE $1 DROP COLUMN gone;
		ALTER TABLE $1 ADD COLUMN added int DEFAULT 42;
		INSERT INTO $1 SELECT g, $TYPED_VALS$PAD_VALS, $LAST_VAL, g FROM generate_series(4001, 5000) g;
		CREATE INDEX ${1}_id ON $1 (id);"
}
make_fixture nf pgcolumnar
make_fixture nfh heap
psql_run "DROP TABLE IF EXISTS k; CREATE TABLE k AS SELECT g AS id FROM generate_series(3, 5000, 37) g; ANALYZE;"

COLS="$(q "SELECT string_agg(attname, ' ' ORDER BY attnum) FROM pg_attribute
	WHERE attrelid = 'nf'::regclass AND attnum > 0 AND NOT attisdropped")"
NCOLS="$(wc -w <<<"$COLS")"
ROWLIST="$(sed 's/ /, TBL./g' <<<"TBL.$COLS")"

check "premise: both tables hold 5000 rows of 40 live columns, a dropped one among them, and 136 keys" \
	"$(q "SELECT count(*) FROM nf")|$(q "SELECT count(*) FROM nfh")|$NCOLS|$(q "SELECT count(*) FROM pg_attribute WHERE attrelid = 'nf'::regclass AND attisdropped")|$(q "SELECT count(*) FROM k")" \
	"5000|5000|40|1|136"

# both TEMPLATE -> "same" or "nf=<hash> nfh=<hash>", the template's TBL replaced by
# each table; a side that is not an md5 is shown, never compared
both() {
	local opts="${2:-$IDX}" a b
	a="$(qo "$opts" "${1//TBL/nf}")"; b="$(qo "$opts" "${1//TBL/nfh}")"
	if [[ "$a" =~ ^[0-9a-f]{32}$ ]] && [ "$a" = "$b" ]; then echo same
	else echo "nf=[$a] nfh=[$b]"; fi
}

# agree A B -> "same" when A equals B and A looks like a measurement (an md5,
# a "count|md5" or a non-empty list), else both sides shown: two failed or empty
# queries must not agree
agree() {
	if [ -n "$1" ] && [ "$1" = "$2" ] && [[ "$1" =~ ^([0-9]+\|)?[0-9a-f]{32}$|^[0-9]+:z[0-9]+(,[0-9]+:z[0-9]+)+$ ]]; then echo same
	else echo "a=[$1] b=[$2]"; fi
}

NL="SELECT md5(string_agg(TBL.id || ':' || coalesce(TBL.COL::text, '<null>'), ',' ORDER BY TBL.id)) FROM k JOIN TBL ON TBL.id = k.id"
check "premise: the join reads nf through a nested loop of index scans on nf_id" \
	"$(plan "$IDX" "$(sed 's/COL/last/; s/TBL/nf/g' <<<"$NL")" | grep -oE 'Nested Loop|Index Scan using nf_id on public.nf' | tr '\n' '|')" \
	"Nested Loop|Index Scan using nf_id on public.nf|"

# ---- correctness: every column, alone and together, against heap -------------

differ=""
for c in $COLS; do
	r="$(both "${NL//COL/$c}")"
	[ "$r" = same ] || differ="$differ $c:$r"
done
check "every column read alone through a nested-loop index join matches heap, by md5" \
	"${differ:-none of $NCOLS differ}" "none of 40 differ"

check "all columns read together by name through the nested loop match heap" \
	"$(both "SELECT md5(string_agg(ROW($ROWLIST)::text, ',' ORDER BY TBL.id)) FROM k JOIN TBL ON TBL.id = k.id")" "same"

check "distant column sets (b and last; i2, p8 and added; u and ar) through the nested loop match heap" \
	"$(both "SELECT md5(string_agg(ROW(TBL.b, TBL.last)::text || ROW(TBL.i2, TBL.p8, TBL.added)::text || ROW(TBL.u, TBL.ar)::text, ',' ORDER BY TBL.id)) FROM k JOIN TBL ON TBL.id = k.id")" "same"

check "a point lookup by IN through the index returns the late columns of heap" \
	"$(both "SELECT md5(string_agg(ROW(TBL.last, TBL.t, TBL.j, TBL.added)::text, ',' ORDER BY TBL.id)) FROM TBL WHERE TBL.id IN (5, 777, 3999, 4500)")" "same"

FILTER="SELECT md5(string_agg(TBL.id::text, ',' ORDER BY TBL.id)) FROM TBL WHERE TBL.id BETWEEN 50 AND 4800 AND TBL.p16 LIKE '%7'"
check "premise: the late-column filter runs on an index scan of nf_id" \
	"$(plan "$IDX" "${FILTER//TBL/nf}" | grep -oE 'Index Scan using nf_id on public.nf|Filter: \(nf.p16' | tr '\n' '|')" \
	"Index Scan using nf_id on public.nf|Filter: (nf.p16|"
check "a filter on a late column the scan does not return matches heap" "$(both "$FILTER")" "same"

check "an ORDER BY through the index returning late columns matches heap" \
	"$(both "SELECT md5(string_agg(ROW(s.id, s.last, s.ar)::text, ',')) FROM (SELECT TBL.id, TBL.last, TBL.ar FROM TBL WHERE TBL.id > 100 ORDER BY TBL.id LIMIT 300) s")" "same"
check "a backward index scan returning late columns matches heap" \
	"$(both "SELECT md5(string_agg(ROW(s.id, s.added, s.tz)::text, ',')) FROM (SELECT TBL.id, TBL.added, TBL.tz FROM TBL WHERE TBL.id < 4900 ORDER BY TBL.id DESC LIMIT 300) s")" "same"

# whole-row references: the scan must decode every column
check "a whole-row reference to each fetched row matches heap" \
	"$(both "SELECT md5(string_agg(TBL::text, ',' ORDER BY TBL.id)) FROM k JOIN TBL ON TBL.id = k.id")" "same"
check "row_to_json of each fetched row matches heap" \
	"$(both "SELECT md5(string_agg(row_to_json(TBL)::text, ',' ORDER BY TBL.id)) FROM k JOIN TBL ON TBL.id = k.id")" "same"
nn_nf="$(qi "SELECT count(*) FROM k JOIN nf ON nf.id = k.id WHERE nf IS NOT NULL")"
nn_heap="$(qi "SELECT count(*) FROM k JOIN nfh ON nfh.id = k.id WHERE nfh IS NOT NULL")"
check "a whole-row test in the filter (ROW IS NOT NULL) counts the rows heap counts" \
	"$([[ "$nn_heap" =~ ^[1-9][0-9]*$ && "$nn_nf" = "$nn_heap" ]] && echo same || echo "nf=[$nn_nf] nfh=[$nn_heap]")" "same"
check "a correlated subquery reading a late column of the fetched row matches heap" \
	"$(both "SELECT md5(string_agg(k.id || ':' || coalesce((SELECT TBL.last), '<null>'), ',' ORDER BY k.id)) FROM k JOIN TBL ON TBL.id = k.id")" "same"

# a merge join drives the index scan with mark and restore; the outer side
# repeats every key, so restore is reached
MJ="-c max_parallel_workers_per_gather=0 -c enable_seqscan=off -c enable_bitmapscan=off -c enable_hashjoin=off -c enable_nestloop=off -c pgcolumnar.enable_custom_scan=off"
MJQ="SELECT md5(string_agg(TBL.id || ':' || coalesce(TBL.last, '<null>') || ':' || TBL.added, ',' ORDER BY TBL.id)) FROM (SELECT id FROM k UNION ALL SELECT id FROM k) kk JOIN TBL ON TBL.id = kk.id"
check "premise: the merge join reads nf through an index scan on nf_id" \
	"$(plan "$MJ" "${MJQ//TBL/nf}" | grep -oE 'Merge Join|Index Scan using nf_id on public.nf' | tr '\n' '|')" \
	"Merge Join|Index Scan using nf_id on public.nf|"
check "a merge join over the index scan, with every key twice on the outer side, matches heap" \
	"$(both "$MJQ" "$MJ")" "same"

# a hash index is lossy: every row it returns is rechecked against the original
# condition, on a column the query does not return
psql_run "CREATE INDEX nf_t_h ON nf USING hash (t); CREATE INDEX nfh_t_h ON nfh USING hash (t);"
HQ="SELECT md5(string_agg(TBL.id || ':' || TBL.i4, ',' ORDER BY TBL.id)) FROM TBL WHERE TBL.t = 't777'"
check "premise: the lookup on t uses the hash index" \
	"$(plan "$IDX" "${HQ//TBL/nf}" | grep -oE 'Index Scan using nf_t_h on public.nf' | tr '\n' '|')" \
	"Index Scan using nf_t_h on public.nf|"
check "a hash index lookup, rechecked on a column not returned, matches heap" "$(both "$HQ")" "same"

# a parallel index scan: each worker starts its own executor
PAR="-c max_parallel_workers_per_gather=2 -c parallel_setup_cost=0 -c parallel_tuple_cost=0 -c min_parallel_index_scan_size=0 -c min_parallel_table_scan_size=0 -c enable_seqscan=off -c enable_bitmapscan=off -c pgcolumnar.enable_custom_scan=off"
# sum of a hash per row: order-free, so it aggregates in the workers
PQ="SELECT md5(count(*) || ':' || sum(hashtext(TBL.id || ':' || coalesce(TBL.last, '<null>') || ':' || TBL.p12 || ':' || TBL.added)::bigint)) FROM TBL WHERE TBL.id < 4500"
check "premise: the range query runs as a parallel index scan on nf_id" \
	"$(plan "$PAR" "${PQ//TBL/nf}" | grep -oE 'Parallel Index Scan using nf_id on public.nf' | tr '\n' '|')" \
	"Parallel Index Scan using nf_id on public.nf|"
check "a parallel index scan returning late columns matches heap" "$(both "$PQ" "$PAR")" "same"

# partitions are other-member rels, which already had exact target lists
psql_run "DROP TABLE IF EXISTS pp, pph;
	CREATE TABLE pp (id int, a text, b text, c text, d text, e text, f text, g text, h text, last text) PARTITION BY RANGE (id);
	CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (1) TO (2501) USING pgcolumnar;
	CREATE TABLE pp2 PARTITION OF pp FOR VALUES FROM (2501) TO (5001) USING pgcolumnar;
	CREATE TABLE pph (LIKE pp) PARTITION BY RANGE (id);
	CREATE TABLE pph1 PARTITION OF pph FOR VALUES FROM (1) TO (2501);
	CREATE TABLE pph2 PARTITION OF pph FOR VALUES FROM (2501) TO (5001);
	INSERT INTO pp SELECT g, 'a'||g, 'b'||g, 'c'||g, 'd'||g, 'e'||g, 'f'||g, 'g'||g, 'h'||g, 'last'||g FROM generate_series(1, 5000) g;
	INSERT INTO pph SELECT * FROM pp;
	CREATE INDEX ON pp (id); CREATE INDEX ON pph (id); ANALYZE pp, pph;"
check "a nested loop into a partitioned table's index scans returns the last column of heap" \
	"$(agree "$(qi "SELECT md5(string_agg(pp.id || ':' || pp.last, ',' ORDER BY pp.id)) FROM k JOIN pp ON pp.id = k.id")" \
	"$(qi "SELECT md5(string_agg(pph.id || ':' || pph.last, ',' ORDER BY pph.id)) FROM k JOIN pph ON pph.id = k.id")")" "same"

# rows this transaction wrote, read back through the index before commit
INTX="BEGIN; INSERT INTO TBL (id, last, added, p16) VALUES (9001, 'b1', 1, 'q1'), (9002, NULL, 2, 'q2'); SELECT md5(string_agg(ROW(TBL.id, TBL.last, TBL.added, TBL.p16, TBL.t)::text, ',' ORDER BY TBL.id)) FROM TBL WHERE TBL.id > 8999; ROLLBACK;"
check "rows written earlier in the same transaction read back through the index as on heap" \
	"$(agree "$(qi "${INTX//TBL/nf}" | grep -E '^[0-9a-f]{32}$')" "$(qi "${INTX//TBL/nfh}" | grep -E '^[0-9a-f]{32}$')")" "same"

# ---- the counter: how many columns a fetch decodes ---------------------------

# The reported shape: an int key and 40 text columns, 30 keys.
WCOLS=""; WVALS=""
for i in $(seq 1 40); do WCOLS="$WCOLS, c$i text"; WVALS="$WVALS, repeat('x', 40)"; done
psql_run "DROP TABLE IF EXISTS w, wh, wn, kw;
	CREATE TABLE w (id int$WCOLS) USING pgcolumnar;
	INSERT INTO w SELECT g$WVALS FROM generate_series(1, 3000) g;
	CREATE INDEX w_id ON w (id);
	CREATE TABLE wh AS SELECT * FROM w; CREATE INDEX wh_id ON wh (id);
	CREATE TABLE wn (id int$WCOLS) USING pgcolumnar; INSERT INTO wn SELECT * FROM w;
	CREATE TABLE kw AS SELECT g AS id FROM generate_series(1, 3000, 100) g;
	ANALYZE w, wh, wn, kw;"
WJ="FROM kw JOIN w ON w.id = kw.id"
check "premise: the reported join is a nested loop of index scans on w_id" \
	"$(plan "$IDX" "SELECT count(w.c40) $WJ" | grep -oE 'Nested Loop|Index Scan using w_id on public.w' | tr '\n' '|')" \
	"Nested Loop|Index Scan using w_id on public.w|"
check "an index fetch for the last of 40 columns decodes 2 of 41 columns, the key and that column" \
	"$(decodes "$IDX" "SELECT count(w.c40) $WJ")" "30x 2 of 41"
check "an index fetch for two late columns decodes 3 of 41 columns" \
	"$(decodes "$IDX" "SELECT count(w.c20 || w.c40) $WJ")" "30x 3 of 41"
check "a filter on the last column with the first returned decodes 3 of 41 columns" \
	"$(decodes "$IDX" "SELECT count(w.c1) $WJ WHERE w.c40 <> 'z'")" "30x 3 of 41"
check "control: an index fetch for the first column decodes 2 of 2 columns" \
	"$(decodes "$IDX" "SELECT count(w.c1) $WJ")" "30x 2 of 2"
check "a whole-row fetch decodes all 41 columns (after 1 of 1 for the join key the scan also returns)" \
	"$(decodes "$IDX" "SELECT count(w.*::text) $WJ")" "30x 1 of 1, 30x 41 of 41"
check "with pgcolumnar.enable_column_projection off the fetch decodes the whole prefix, 41 of 41" \
	"$(decodes "$IDX -c pgcolumnar.enable_column_projection=off" "SELECT count(w.c40) $WJ")" "30x 41 of 41"

# A plan made with the GUC on and run again with it off: the executor half obeys
# the setting at run time, not the plan's shape. One session, a generic plan
# cached by the first EXECUTE.
check "a cached plan made with pgcolumnar.enable_column_projection on decodes the whole prefix once it is off" \
	"$(decodes "$IDX -c plan_cache_mode=force_generic_plan" "PREPARE p AS SELECT count(w.c40) $WJ; EXECUTE p; SET pgcolumnar.enable_column_projection = off; EXECUTE p;")" \
	"30x 2 of 41, 30x 41 of 41"

# the plan half, read from EXPLAIN VERBOSE
nwords() { tr ',' '\n' <<<"$1" | grep -c .; }
check "the index scan under the nested loop outputs only the columns it reads, c40 and the join key" \
	"$(output_of "$(qo "$IDX" "EXPLAIN (COSTS OFF, VERBOSE) SELECT count(w.c40) $WJ" | tr '\n' '|')" 'Index Scan using w_id')" \
	"w.c40, w.id"
check "a heap table's index scan keeps its physical target list of 41 columns" \
	"$(nwords "$(output_of "$(qo "$IDX" "EXPLAIN (COSTS OFF, VERBOSE) SELECT count(wh.c40) FROM kw JOIN wh ON wh.id = kw.id" | tr '\n' '|')" 'Index Scan using wh_id')")" \
	"41"
check "a columnar table with no index keeps its physical target list of 41 columns" \
	"$(nwords "$(output_of "$(qo "-c max_parallel_workers_per_gather=0 -c pgcolumnar.enable_custom_scan=off -c enable_nestloop=off -c enable_mergejoin=off" "EXPLAIN (COSTS OFF, VERBOSE) SELECT count(wn.c40) FROM wn JOIN kw ON wn.id = kw.id" | tr '\n' '|')" 'Seq Scan on public.wn')")" \
	"41"
check "with pgcolumnar.enable_column_projection off the index scan keeps its physical target list of 41 columns" \
	"$(nwords "$(output_of "$(qo "$IDX -c pgcolumnar.enable_column_projection=off" "EXPLAIN (COSTS OFF, VERBOSE) SELECT count(w.c40) $WJ" | tr '\n' '|')" 'Index Scan using w_id')")" \
	"41"

# A GiST ORDER BY on circles reorders: the scan copies each row whole into its
# queue, and the copy must not keep the nulls of a partial decode.
psql_run "DROP TABLE IF EXISTS g, gh;
	CREATE TABLE g (id int, a text, z text, c circle) USING pgcolumnar;
	INSERT INTO g SELECT i, 'a' || i, 'z' || i, circle(point(i, (i * i) % 1009), 0.5) FROM generate_series(1, 2000) i;
	CREATE TABLE gh AS SELECT * FROM g;
	CREATE INDEX g_c ON g USING gist (c); CREATE INDEX gh_c ON gh USING gist (c); ANALYZE g, gh;"
GQ="SELECT string_agg(s.id || ':' || s.z, ',') FROM (SELECT TBL.id, TBL.z FROM TBL ORDER BY TBL.c <-> point(0, 0) LIMIT 20) s"
check "premise: the nearest-circle query is an ordered index scan on g_c" \
	"$(plan "$IDX" "${GQ//TBL/g}" | grep -oE 'Index Scan using g_c on public.g|Order By: \(g.c <->' | tr '\n' '|')" \
	"Index Scan using g_c on public.g|Order By: (g.c <->|"
check "premise: the 21 smallest distances are distinct, so the order is defined" \
	"$(q "SELECT count(DISTINCT dd) FROM (SELECT c <-> point(0, 0) AS dd FROM gh ORDER BY 1 LIMIT 21) s")" "21"
check "a reordering GiST scan returns the rows heap returns, in its order" \
	"$(agree "$(qi "${GQ//TBL/g}")" "$(qi "${GQ//TBL/gh}")")" "same"
check "a row the reorder queue copies is decoded whole (4 of 4 columns)" \
	"$(decodes "$IDX" "${GQ//TBL/g}" | grep -oE '[0-9]+x 4 of 4' | sed 's/^[0-9]*x //')" "4 of 4"

# ---- writes through the index -------------------------------------------------

RET="WITH r AS (UPDATE TBL SET last = coalesce(TBL.last, '') || '-u', i4 = TBL.i4 + 1 WHERE TBL.id IN (10, 20, 4010, 4991) RETURNING ROW($ROWLIST)::text AS x) SELECT md5(string_agg(x, ',' ORDER BY x)) FROM r"
check "an UPDATE through the index returns, by RETURNING, the rows heap returns" "$(both "$RET")" "same"
DRET="WITH r AS (DELETE FROM TBL WHERE TBL.id IN (15, 4015) RETURNING TBL.last, TBL.added, TBL.p16, TBL.ts) SELECT md5(string_agg(ROW(r.*)::text, ',' ORDER BY r.ts)) FROM r"
check "a DELETE through the index returns, by RETURNING, the rows heap returns" "$(both "$DRET")" "same"
qi "UPDATE nf SET p1 = coalesce(last, '<n>') || added::text WHERE id BETWEEN 100 AND 140" >/dev/null
qi "UPDATE nfh SET p1 = coalesce(last, '<n>') || added::text WHERE id BETWEEN 100 AND 140" >/dev/null
check "an UPDATE through the index whose SET reads late columns leaves the rows heap leaves" \
	"$(both "SELECT md5(string_agg(ROW($ROWLIST)::text, ',' ORDER BY TBL.id)) FROM TBL WHERE TBL.id BETWEEN 90 AND 150")" "same"

# AFTER row triggers read OLD and NEW whole
psql_run "DROP TABLE IF EXISTS tlog;
	CREATE TABLE tlog (tab text, n serial, x text);
	CREATE FUNCTION tlogf() RETURNS trigger LANGUAGE plpgsql AS \$\$
	BEGIN
		INSERT INTO tlog (tab, x) VALUES (TG_TABLE_NAME, TG_OP || ' old=' || coalesce(OLD::text, '-') || ' new=' || coalesce(NEW::text, '-')
			|| ' last=' || coalesce(OLD.last, '-') || '/' || coalesce(NEW.last, '-'));
		RETURN NULL;
	END \$\$;
	CREATE TRIGGER au AFTER UPDATE ON nf FOR EACH ROW EXECUTE FUNCTION tlogf();
	CREATE TRIGGER ad AFTER DELETE ON nf FOR EACH ROW EXECUTE FUNCTION tlogf();
	CREATE TRIGGER au AFTER UPDATE ON nfh FOR EACH ROW EXECUTE FUNCTION tlogf();
	CREATE TRIGGER ad AFTER DELETE ON nfh FOR EACH ROW EXECUTE FUNCTION tlogf();"
qi "UPDATE nf SET p3 = 'trig' WHERE id IN (30, 4030)" >/dev/null
qi "DELETE FROM nf WHERE id IN (40, 4040)" >/dev/null
qi "UPDATE nfh SET p3 = 'trig' WHERE id IN (30, 4030)" >/dev/null
qi "DELETE FROM nfh WHERE id IN (40, 4040)" >/dev/null
check "AFTER UPDATE and AFTER DELETE triggers read the OLD and NEW rows heap's triggers read" \
	"$(agree "$(q "SELECT count(*) || '|' || md5(string_agg(x, ',' ORDER BY n)) FROM tlog WHERE tab = 'nf'")" \
	"$(q "SELECT count(*) || '|' || md5(string_agg(x, ',' ORDER BY n)) FROM tlog WHERE tab = 'nfh'")")" "same"

# A concurrent UPDATE of the same row. The second writer waits, then at READ
# COMMITTED updates the winner's version (EvalPlanQual), as heap does (#2425);
# before, it failed with 40001. Heap's table gets both updates, in the same order.
# sqlstate_of SQL -> "ok" or the SQLSTATE
sqlstate_of() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$IDX" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
}
check "premise: SELECT FOR UPDATE through the index is granted, now that row locks work (#2095)" \
	"$(sqlstate_of "SELECT id FROM nf WHERE id = 50 FOR UPDATE")" "ok"

# The holder updates row 60, names itself, and commits once another backend
# waits on a lock, or after 15 s. The second writer has a 20 s lock_timeout.
HOLD="BEGIN; UPDATE nf SET last = 'winner', p2 = 'w2' WHERE id = 60; SET LOCAL application_name = 'f2057_holder';
	DO \$\$ BEGIN FOR i IN 1..300 LOOP
		EXIT WHEN EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND pid <> pg_backend_pid() AND datname = current_database());
		PERFORM pg_sleep(0.05); END LOOP; END \$\$;
	COMMIT;"
env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$IDX" psql -X -q -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -c "$HOLD" >/dev/null 2>&1 &
HOLDER=$!
held=no
for _ in $(seq 1 200); do
	[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'f2057_holder'")" = 1 ] && { held=yes; break; }
	sleep 0.05
done
loser="$(sqlstate_of "SET lock_timeout = '20s'; SET statement_timeout = '30s'; UPDATE nf SET last = nf.last || '-loser', p2 = nf.p16 WHERE id = 60")"
wait "$HOLDER"
check "a concurrent UPDATE through the index of a row another session changed waits, then updates the new version, as on heap" \
	"$held|$loser" "yes|ok"
qi "UPDATE nfh SET last = 'winner', p2 = 'w2' WHERE id = 60" >/dev/null
qi "UPDATE nfh SET last = nfh.last || '-loser', p2 = nfh.p16 WHERE id = 60" >/dev/null
check "after the second UPDATE the row holds the winner's values with the second writer's change on top, in every column, as on heap" \
	"$(both "SELECT md5(string_agg(ROW($ROWLIST)::text, ',' ORDER BY TBL.id)) FROM TBL WHERE TBL.id BETWEEN 55 AND 65")" "same"

crashes_after="$(crashes)"
check "no backend terminated by signal during the suite" \
	"$([[ "$CRASHES_BEFORE" =~ ^[0-9]+$ && "$crashes_after" =~ ^[0-9]+$ ]] && echo $((crashes_after - CRASHES_BEFORE)) || echo "unreadable: [$CRASHES_BEFORE] [$crashes_after]")" "0"

pgc_summary
