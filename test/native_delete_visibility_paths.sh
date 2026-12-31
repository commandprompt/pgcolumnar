#!/usr/bin/env bash
#
# pgColumnar delete visibility agrees across every access path.
#
# The delete-vector fold (OR the group's bitmaps into one mask) and the per-row
# bit test are consulted by four independent paths: the sequential scan, the
# index fetch, the index-only scan, and the buffered (read-your-writes) path. The
# fold is single-sourced in pgcolumnar_merge_delete_vectors and the bit test in
# dv_row_deleted, so a deleted row is invisible through all of them identically.
#
# This is the characterization test for that seam: it deletes a known set and
# asserts every path returns the same live set. It does not go red when the seam
# is un-refactored (the paths behaved the same before), which is the point -- it
# guards the INVARIANT the shared helpers protect, so a future change that breaks
# one path's fold or bit test fails here rather than only under one plan shape.
#
# Usage:  test/native_delete_visibility_paths.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# Small stripes so the 5000 rows span five groups (each builds its own mask).
q "SET pgcolumnar.stripe_row_limit=1000;
   CREATE TABLE t (id int, v int) USING pgcolumnar;
   INSERT INTO t SELECT g, g FROM generate_series(1,5000) g;
   CREATE UNIQUE INDEX t_id ON t (id);" >/dev/null
check "premise: the table holds all 5000 rows" "$(q 'SELECT count(*) FROM t;')" "5000"
q "DELETE FROM t WHERE id % 7 = 0;" >/dev/null
# Each group builds its own mask, so one group would test the fold of one bitmap.
check "premise: the deletes span more than one row group" \
	"$(q "SELECT (count(*) >= 2)::int FROM pgcolumnar.storage s
	      JOIN pgcolumnar.row_group rg USING (storage_id)
	      WHERE s.relation_oid = 't'::regclass;")" "1"

# Live count = 5000 - floor(5000/7) = 5000 - 714 = 4286. Five row groups.
LIVE=4286

# The last line of each probe is the count; SET/BEGIN precede it under a
# multi-statement send.
last() { q "$1" | tail -1; }

# EACH ARM FORCES THE PATH IT IS NAMED FOR, AND ASSERTS THE NODE FIRST (#1339).
# The arms set enable_seqscan/enable_indexonlyscan and trusted the names, but none
# of the enable_* scan GUCs governs Custom Scan (PgColumnarScan): measured, the
# index / bitmap and index-only arms planned as the columnar custom scan, the same
# path as the sequential arm, so three of four named paths were one path counted
# three times. pgcolumnar.enable_custom_scan=off is what moves the plan; the
# pytest twin has forced each path this way since it was written.
NO_COLUMNAR="SET pgcolumnar.enable_custom_scan = off;"
path_plan() {	# path_plan SETS QUERY NODE -> yes, or the plan's node lines
	local plan
	plan="$(q "$1 EXPLAIN (COSTS OFF) $2")"
	case "$plan" in
		*"$3"*) echo yes ;;
		*) echo "no: $(grep -E 'Scan|Aggregate' <<<"$plan" | sed 's/^ *//' | tr '\n' '/')" ;;
	esac
}

SEQ="$NO_COLUMNAR SET enable_indexscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=off;"
check "premise: the sequential arm really plans a Seq Scan" \
	"$(path_plan "$SEQ" "SELECT count(*) FROM t WHERE v >= 0" "Seq Scan")" yes
check "sequential scan sees the live set (row-emitting path)" \
	"$(last "$SEQ SELECT count(*) FROM t WHERE v >= 0;")" "$LIVE"

IDX="$NO_COLUMNAR SET enable_seqscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=off;"
check "premise: the index arm really plans an Index Scan" \
	"$(path_plan "$IDX" "SELECT count(*) FROM t WHERE id >= 0" "Index Scan")" yes
check "index / bitmap scan sees the live set" \
	"$(last "$IDX SELECT count(*) FROM t WHERE id >= 0;")" "$LIVE"

IOS="$NO_COLUMNAR SET enable_seqscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=on;"
check "premise: the index-only arm really plans an Index Only Scan" \
	"$(path_plan "$IOS" "SELECT count(id) FROM t WHERE id >= 0" "Index Only Scan")" yes
check "index-only scan sees the live set" \
	"$(last "$IOS SELECT count(id) FROM t WHERE id >= 0;")" "$LIVE"

# The columnar path, left to the planner: a different consumer of the same fold.
check "premise: the whole-table aggregate stays on the columnar path" \
	"$(path_plan "" "SELECT count(*) FROM t" "Custom Scan")" yes
check "aggregate over the whole table sees the live set" \
	"$(q 'SELECT count(*) FROM t;')" "$LIVE"

# A specific deleted row is invisible, and its live neighbour visible, via the
# index (which reaches the same bit test through a different path).
check "a deleted row is invisible via the index" \
	"$(last "$NO_COLUMNAR SET enable_seqscan=off; SELECT count(*) FROM t WHERE id = 700;")" "0"
check "a live row is visible via the index" \
	"$(last "$NO_COLUMNAR SET enable_seqscan=off; SELECT count(*) FROM t WHERE id = 701;")" "1"
# The buffered (same-transaction) path: delete more inside a txn, then read it back.
check "a row deleted in-transaction is invisible in the same transaction" \
	"$(q 'BEGIN; DELETE FROM t WHERE id = 8; SELECT count(*) FROM t WHERE id = 8; ROLLBACK;' | grep -E '^[0-9]+$' | head -1)" "0"
# and the rollback really rolled back, so the arm above is not a delete that persisted
check "the rolled-back delete left the row in place" "$(q 'SELECT count(*) FROM t WHERE id = 8;')" "1"

# A DELETE whose qual deletes another row of the same table (#1394). The inner DELETE's
# scan start writes the outer statement's buffered marks, and its statement end writes
# its own mark to the same row group, both in one command. The second write updated a
# delete_vector row the first had written in that command, and failed with "attempted
# to update invisible tuple". Run on heap too; the columnar answer must be heap's.
psql_run "CREATE FUNCTION del_next(i int, t text) RETURNS int LANGUAGE plpgsql AS \$\$
BEGIN EXECUTE format('DELETE FROM %s WHERE id = %s', t, i + 1); RETURN 1; END \$\$;"
for am in pgcolumnar heap; do
	psql_run "CREATE TABLE dn_$am (id int, v int) USING $am;
	          INSERT INTO dn_$am SELECT g, 0 FROM generate_series(1, 20) g;"
done
dn() {	# dn AM -> ok, or the SQLSTATE the DELETE fails with
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "DELETE FROM dn_$1 WHERE id % 2 = 0 AND del_next(id, 'dn_$1') IS NOT NULL" 2>&1 >/dev/null)
	[ -z "$out" ] && { echo ok; return; }
	echo "$out" | sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' | head -1
}
dn_after() { q "SELECT count(*) || '|' || coalesce(sum(id), 0) FROM dn_$1"; }
check "a DELETE whose qual deletes another row of the table succeeds and leaves heap's rows (#1394)" \
	"$(dn pgcolumnar)|$(dn_after pgcolumnar)" "$(dn heap)|$(dn_after heap)"

# A row group whose rows are all deleted needs neither its metadata nor its data (#2634). The
# groups hold 1001 rows, so the last byte of a full mask is not 0xFF.
q "SELECT set_config('pgcolumnar.stripe_row_limit', '1001', false);
   CREATE TABLE dg (id int, v int) USING pgcolumnar;
   INSERT INTO dg SELECT g, g FROM generate_series(1, 40040) g;" >/dev/null
check "premise: the table has 40 row groups of 1001 rows" \
	"$(q "SELECT count(*) || ':' || min(row_count) || ':' || max(row_count) FROM pgcolumnar.row_group
	       WHERE storage_id = pgcolumnar.get_storage_id('dg')")" "40:1001:1001"
dg_bufs() {	# the buffers a scan of dg reads, or nothing
	q "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF, FORMAT JSON) SELECT * FROM dg WHERE v >= 0" |
		awk -F'[:,]' '/"Shared Hit Blocks"/ && !h {h = $2 + 1} /"Shared Read Blocks"/ && !r {r = $2 + 1} END {if (h && r) print h + r - 2}'
}
dg_bufs >/dev/null
dg_full="$(dg_bufs)"
dg_groups() {	# dg_groups QUERY -> the row groups that its plan reports, "total N read N ..."
	q "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) $1" |
		sed -n 's/^ *Columnar Chunk Groups Total: /total /p; s/^ *Columnar Chunk Groups Read: /read /p; s/^ *Columnar Chunk Groups Removed by Filter: /removed /p; s/^ *Columnar Chunk Groups Skipped, All Rows Deleted: /deleted /p' | paste -sd' '
}
check "EXPLAIN has no line for deleted row groups when there are none" \
	"$(dg_groups "SELECT * FROM dg WHERE v >= 0")" "total 40 read 40 removed 0"
q "DELETE FROM dg WHERE id <= 39039;" >/dev/null
# A scan, an aggregate and a grouped aggregate are three plan nodes. Before #2704 each said read 40.
check "EXPLAIN counts a row group whose rows are all deleted apart from those a scan read" \
	"$(dg_groups "SELECT * FROM dg WHERE v >= 0")" "total 40 read 1 removed 0 deleted 39"
check "EXPLAIN counts a row group whose rows are all deleted apart from those an aggregate read" \
	"$(dg_groups "SELECT sum(v) FROM dg WHERE v >= 0")" "total 40 read 1 removed 0 deleted 39"
check "EXPLAIN counts a row group whose rows are all deleted apart from those a grouped aggregate read" \
	"$(dg_groups "SELECT v, count(*) FROM dg WHERE v >= 0 GROUP BY v")" "total 40 read 1 removed 0 deleted 39"
check "EXPLAIN counts a deleted row group that the filter removes only as removed by the filter" \
	"$(dg_groups "SELECT * FROM dg WHERE v > 20020")" "total 40 read 1 removed 20 deleted 19"
dg_dead="$(dg_bufs)"
echo "-- a scan reads ${dg_full:-none} buffers with every row there, ${dg_dead:-none} with 39 groups deleted"
check "a scan reads at most three quarters of the buffers once every row of 39 of 40 row groups is deleted" \
	"$(awk -v f="${dg_full:-0}" -v d="${dg_dead:-0}" 'BEGIN { print (d > 0 && d * 4 <= f * 3) ? "at most three quarters" : d " of " f }')" "at most three quarters"
q "SELECT set_config('pgcolumnar.stripe_row_limit', '1001', false);
   CREATE TABLE dl (id int, v int) USING pgcolumnar;
   INSERT INTO dl SELECT g, g FROM generate_series(1, 3003) g; DELETE FROM dl WHERE id <> 2002;" >/dev/null
check "a row group whose rows are all deleted but its last returns that row, by scan and by aggregate" \
	"$(q "SELECT string_agg(id::text, ',') FROM (SELECT id FROM dl WHERE v >= 0 OFFSET 0) x")|$(q "SELECT count(*) || ':' || sum(id) FROM dl")" "2002|1:2002"
dc() {	# dc AM -> the rows a cursor returns after a DELETE of them all, and how many are left
	q "CREATE TABLE dc_$1 (id int) USING $1; INSERT INTO dc_$1 SELECT generate_series(1, 5);
	   BEGIN; DECLARE c CURSOR FOR SELECT 'row ' || id FROM dc_$1; DELETE FROM dc_$1; FETCH ALL c;
	   SELECT 'left ' || count(*) FROM dc_$1; COMMIT;" | grep -E '^(row|left) ' | tr '\n' ' '
}
check "heap control: a cursor opened before every row is deleted returns them all" "$(dc heap)" "row 1 row 2 row 3 row 4 row 5 left 0 "
check "a cursor opened before every row is deleted returns them all" "$(dc pgcolumnar)" "row 1 row 2 row 3 row 4 row 5 left 0 "

# An index build does read such a group: a snapshot older than the DELETE may use the index.
dx() {	# dx AM -> the older snapshot's rows before | its plan after | its rows after, by the index
	q "CREATE TABLE dx_$1 (id int) USING $1; INSERT INTO dx_$1 SELECT generate_series(1, 5);" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX 2>&1 <<-SQL | grep -oE '^n [0-9]+|Index Scan|Seq Scan|ERROR.*' | tr '\n' '|'
		SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_indexonlyscan = off; SET pgcolumnar.enable_custom_scan = off;
		BEGIN ISOLATION LEVEL REPEATABLE READ;
		SELECT 'n ' || count(*) FROM dx_$1;
		\\! env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $PGC_DB -qAtX -c "DELETE FROM dx_$1" -c "CREATE INDEX ON dx_$1 (id)"
		EXPLAIN (COSTS OFF) SELECT 'n ' || count(*) FROM dx_$1 WHERE id > 0;
		SELECT 'n ' || count(*) FROM dx_$1 WHERE id > 0;
		COMMIT;
	SQL
}
check "heap control: an index built after every row is deleted still gives an older snapshot its rows" "$(dx heap)" "n 5|Index Scan|n 5|"
check "an index built after every row is deleted still gives an older snapshot its rows" "$(dx pgcolumnar)" "n 5|Index Scan|n 5|"

pgc_summary
