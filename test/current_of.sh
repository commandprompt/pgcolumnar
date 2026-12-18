#!/usr/bin/env bash
#
# UPDATE and DELETE ... WHERE CURRENT OF a cursor on a columnar table (#2100).
#
# They failed with 0A000 "columnar: get latest tid is not supported yet": the
# tuple_get_latest_tid callback was unimplemented, and a TID scan for CURRENT OF
# calls it. currtid2() failed the same way.
#
# The danger in making it work is not the error but the wrong row. execCurrentOf
# reads the cursor's current row from its scan node's scan slot (tts_tid). A scan
# path that reads ahead, decodes in batches, projects or materializes late could
# leave a different row's TID there, and the UPDATE would then change a row the
# cursor never returned, with no error. So each shape below runs the same cursor on
# a heap table h and on a columnar table c with the same rows, and the columnar
# result must equal the heap result: the row the cursor last returned is the row
# that changed, and only that row.
#
# A positioned statement follows the row to its newest version, as heap does (#2513):
# every UPDATE records a forward pointer (a key UPDATE too since #2425 phase B), and
# tuple_get_latest_tid walks them. An online rewrite moves rows without one; that
# difference is pinned below and listed in docs/limitations.md.
#
# Usage:  test/current_of.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
psql_run "CREATE TABLE h (id int, v text, pad text) USING heap WITH (autovacuum_enabled = off);
CREATE TABLE c (id int, v text, pad text) USING pgcolumnar;
SELECT pgcolumnar.set_options('c', stripe_row_limit => 1000);
INSERT INTO h SELECT g, g::text, repeat('x', 20) FROM generate_series(1, 3000) g;
INSERT INTO c SELECT g, g::text, repeat('x', 20) FROM generate_series(1, 3000) g;
CREATE INDEX h_id ON h (id);
CREATE INDEX c_id ON c (id);
ANALYZE h; ANALYZE c;
CREATE ROLE co_peon LOGIN;"
# #2453: an autovacuum of h partway through the file makes its pages all-visible, and the
# index-only cursor then positions on the pruned HOT chain's root: the heap premise fails.
check "premise: autovacuum is off on the heap control h, so only this file's statements change its pages (#2453)" \
	"$(q "SELECT coalesce((SELECT option_value FROM pg_options_to_table(reloptions) WHERE option_name = 'autovacuum_enabled'), 'unset') FROM pg_class WHERE oid = 'h'::regclass;")" "off"

# The plan shapes. Each is a list of SET LOCAL statements.
declare -A SHAPE=(
	[custom]="SET LOCAL pgcolumnar.enable_custom_scan = on;"
	[lm_on]="SET LOCAL pgcolumnar.enable_custom_scan = on; SET LOCAL pgcolumnar.enable_late_materialization = on;"
	[lm_off]="SET LOCAL pgcolumnar.enable_custom_scan = on; SET LOCAL pgcolumnar.enable_late_materialization = off;"
	[seq]="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off;"
	[index]="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off;"
	[ios]="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexscan = off;"
	[bitmap]="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off;"
)

# positioned TABLE SHAPE SELECT FETCHES OP
#   Declares a cursor `x` over SELECT (with TABLE substituted for @), runs FETCHES,
#   then OP ... WHERE CURRENT OF x on TABLE, in one transaction.
#   -> "fetched:<id of the last row fetched>|changed:<ids OP changed, by RETURNING>"
#      or "error:<SQLSTATE>" when a statement failed. The table is restored after.
positioned() {
	local t=$1 shape=$2 sel=${3//@/$1} fetches=$4 op=$5 out
	local stmt scroll=""
	case "$fetches" in *BACKWARD*|*LAST*|*PRIOR*) scroll=SCROLL ;; esac
	case "$op" in
		update) stmt="UPDATE $t SET v = 'cur' WHERE CURRENT OF x RETURNING 'R:' || id;" ;;
		delete) stmt="DELETE FROM $t WHERE CURRENT OF x RETURNING 'R:' || id;" ;;
		update2) stmt="UPDATE $t SET v = 'cur' WHERE CURRENT OF x RETURNING 'R:' || id;
UPDATE $t SET v = 'cur2' WHERE CURRENT OF x RETURNING 'R:' || id;" ;;
		updel) stmt="UPDATE $t SET v = 'cur' WHERE CURRENT OF x RETURNING 'R:' || id;
DELETE FROM $t WHERE CURRENT OF x RETURNING 'R:' || id;" ;;
	esac
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN;
${SHAPE[$shape]}
DECLARE x $scroll CURSOR FOR $sel;
$fetches
$stmt
COMMIT;
SQL
)"
	# restore the rows OP touched, outside the measured transaction
	q "UPDATE $t SET v = id::text WHERE v IN ('cur', 'cur2');
	   INSERT INTO $t SELECT g, g::text, repeat('x', 20) FROM generate_series(1, 3000) g
	   WHERE NOT EXISTS (SELECT 1 FROM $t WHERE id = g);" >/dev/null
	local err; err="$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-)"
	[ -n "$err" ] && { echo "error:$err"; return; }
	local fetched changed
	fetched="$(grep -E '^[0-9]+\|' <<<"$out" | tail -1 | cut -d'|' -f1)"
	changed="$(grep -E '^R:' <<<"$out" | cut -c3- | paste -sd, -)"
	echo "fetched:${fetched:-none}|changed:${changed:-none}"
}

# same_as_heap NAME SHAPE SELECT FETCHES OP
#   Runs the cursor on h, then on c. Premise: on heap the last fetched row is the
#   row that changed. The check: columnar gives exactly heap's result.
same_as_heap() {
	local name=$1 hres cres
	hres="$(positioned h "${@:2}")"
	cres="$(positioned c "${@:2}")"
	echo "$hres;$cres"
}

# plan_of TABLE SHAPE SELECT -> the cursor's scan node, as EXPLAIN names it
plan_of() {
	local t=$1 sel=${3//@/$1} plan
	plan="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At 2>&1 <<SQL
BEGIN;
${SHAPE[$2]}
EXPLAIN (COSTS OFF) DECLARE x CURSOR FOR $sel;
ROLLBACK;
SQL
)"
	grep -oE '(Custom Scan \(PgColumnarScan\)|Seq Scan|Index Only Scan|Index Scan|Bitmap Heap Scan)( using [a-z_]+)? on '"$t" <<<"$plan" |
		head -1 | sed -E "s/( using [a-z_]+)? on $t\$//"
}
declare -A NODE=([custom]="Custom Scan (PgColumnarScan)" [seq]="Seq Scan" [index]="Index Scan"
	[ios]="Index Only Scan" [bitmap]="Bitmap Heap Scan")

# own_row RESULT -> "fetched=changed" when the one row changed is the row last
# fetched, else RESULT itself, so a failure shows what happened.
own_row() {
	local f="${1#fetched:}"; f="${f%%|*}"
	if [ "$1" = "fetched:$f|changed:$f" ] && [ "$f" != none ]; then echo "fetched=changed"; else echo "$1"; fi
}

# --- the plan shapes, forward: the row the cursor returned is the row that changes --
# Each shape returns rows in its own order (an index scan by id, the others in
# storage order, which UPDATEs change differently on heap and columnar), so each
# table is checked against the row ITS cursor returned. The index shape returns id
# order on both, so there columnar must also change heap's exact row.
for shape in custom seq index ios bitmap; do
	sel="SELECT id, v FROM @ WHERE id > 0"
	[ "$shape" = index ] && sel="$sel ORDER BY id"
	[ "$shape" = ios ] && sel="SELECT id, id FROM @ WHERE id > 0 ORDER BY id"
	want="${NODE[$shape]}"
	check "premise: the $shape cursor over columnar is: $want" "$(plan_of c "$shape" "$sel")" "$want"
	[ "$shape" = custom ] && want="Seq Scan"
	check "premise: the $shape cursor over heap is: $want" "$(plan_of h "$shape" "$sel")" "$want"
	for f in "FETCH 1 FROM x;" "FETCH 1500 FROM x;" "FETCH ABSOLUTE 2345 FROM x;"; do
		hres="$(positioned h "$shape" "$sel" "$f" update)"
		cres="$(positioned c "$shape" "$sel" "$f" update)"
		check "premise: on heap, $shape, after '$f', UPDATE ... WHERE CURRENT OF changes exactly the row last fetched" \
			"$(own_row "$hres")" "fetched=changed"
		check "on columnar, $shape, after '$f', UPDATE ... WHERE CURRENT OF changes exactly the row last fetched" \
			"$(own_row "$cres")" "fetched=changed"
		case "$shape" in index|ios)
			check "on columnar, $shape, after '$f', it is heap's row too" "$cres" "$hres" ;;
		esac
	done
done

# --- the plan shapes, backward ---------------------------------------------------
# An index scan runs backward on both, so the row must be heap's. A columnar scan
# cannot run backward: under SCROLL the custom scan is materialized, and a
# materialized cursor is not updatable (24000, as for any Sort or Materialize); with
# the custom scan off, the plain Seq Scan refuses the backward fetch (0A000). Either
# way nothing changes, never a wrong row.
for f in "FETCH 10 FROM x; FETCH BACKWARD 3 FROM x;" "FETCH LAST FROM x;"; do
	hres="$(positioned h index "SELECT id, v FROM @ WHERE id > 0 ORDER BY id" "$f" update)"
	cres="$(positioned c index "SELECT id, v FROM @ WHERE id > 0 ORDER BY id" "$f" update)"
	check "premise: on heap, index, after '$f', UPDATE ... WHERE CURRENT OF changes exactly the row last fetched" \
		"$(own_row "$hres")" "fetched=changed"
	check "on columnar, index, after '$f', UPDATE ... WHERE CURRENT OF changes heap's row, and only it" "$cres" "$hres"
	check "on columnar, the custom scan under SCROLL, after '$f', the cursor is not updatable (24000)" \
		"$(positioned c custom "SELECT id, v FROM @ WHERE id > 0" "$f" update)" "error:24000"
	check "on columnar, a plain Seq Scan, after '$f', refuses the backward fetch (0A000)" \
		"$(positioned c seq "SELECT id, v FROM @ WHERE id > 0" "$f" update)" "error:0A000"
done
check_num "after the refused cursors, no columnar row was changed" \
	"$(q "SELECT count(*) FROM c WHERE v <> id::text;")" "0"

# --- DELETE ... WHERE CURRENT OF -----------------------------------------------------
for shape in custom index; do
	sel="SELECT id, v FROM @ WHERE id > 0"; [ "$shape" = index ] && sel="$sel ORDER BY id"
	hres="$(positioned h "$shape" "$sel" "FETCH 700 FROM x;" delete)"
	cres="$(positioned c "$shape" "$sel" "FETCH 700 FROM x;" delete)"
	check "premise: on heap, $shape, DELETE ... WHERE CURRENT OF deletes exactly the row last fetched" \
		"$(own_row "$hres")" "fetched=changed"
	check "on columnar, $shape, DELETE ... WHERE CURRENT OF deletes exactly the row last fetched" \
		"$(own_row "$cres")" "fetched=changed"
done
check_num "after the DELETE arms and their restore, columnar holds 3000 rows, each id once" \
	"$(q "SELECT count(DISTINCT id) FROM c WHERE v = id::text;")" "3000"

# --- the custom scan's own read paths: a projection, late materialization ---------------
# A cursor that reads only id, and one whose filter on v is decided before the other
# columns are decoded. Each must still leave the returned row's TID in the slot.
cres="$(positioned c custom "SELECT id, length(v) FROM @ WHERE id > 0" "FETCH 1234 FROM x;" update)"
check "on columnar, a cursor reading two expressions, after 1234 rows, updates exactly the row last fetched" \
	"$(own_row "$cres")" "fetched=changed"
for lm in on off; do
	cres="$(positioned c lm_$lm "SELECT id, v FROM @ WHERE v LIKE '2%'" "FETCH 500 FROM x;" update)"
	check "on columnar, with late materialization $lm, a cursor filtering on v, after 500 rows, updates exactly the row last fetched" \
		"$(own_row "$cres")" "fetched=changed"
done

# --- a cursor declared FOR UPDATE (#2095) ------------------------------------------------
# Its rows are locked as it fetches them, and execCurrentOf reads the TID from the row
# mark (curCtid), not from the scan node. Until row locks, the FETCH failed with 0A000.
for shape in custom index; do
	sel="SELECT id, v FROM @ WHERE id > 0"
	[ "$shape" = index ] && sel="$sel ORDER BY id"
	check "premise: on heap, a cursor declared FOR UPDATE, $shape, after 700 rows, updates exactly the row last fetched" \
		"$(own_row "$(positioned h "$shape" "$sel FOR UPDATE" "FETCH 700 FROM x;" update)")" "fetched=changed"
	check "on columnar, a cursor declared FOR UPDATE, $shape, after 700 rows, updates exactly the row last fetched" \
		"$(own_row "$(positioned c "$shape" "$sel FOR UPDATE" "FETCH 700 FROM x;" update)")" "fetched=changed"
done

# --- the other scan nodes execCurrentOf reads a TID from: a projection, TABLESAMPLE --
# cursor_on TABLE SETS SELECT FETCHES KEY
#   Declares x over SELECT under SETS, runs FETCHES, then UPDATE ... WHERE CURRENT OF
#   x, and rolls back. -> "fetched:<first column of the last row>|changed:<KEY of
#   each row changed>", or "error:<SQLSTATE>"; own_row reads it.
cursor_on() {
	local t=$1 out err fetched changed
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN;
$2
DECLARE x CURSOR FOR $3;
$4
UPDATE $t SET v = 'cur' WHERE CURRENT OF x RETURNING 'R:' || $5;
ROLLBACK;
SQL
)"
	err="$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-)"
	[ -n "$err" ] && { echo "error:$err"; return; }
	fetched="$(grep -E '^[0-9]+\|' <<<"$out" | tail -1 | cut -d'|' -f1)"
	changed="$(grep -E '^R:' <<<"$out" | cut -c3- | paste -sd, -)"
	echo "fetched:${fetched:-none}|changed:${changed:-none}"
}
# cursor_plan SETS SELECT -> the cursor's plan, one line
cursor_plan() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At 2>&1 <<SQL | paste -sd' ' -
BEGIN;
$1
EXPLAIN (COSTS OFF) DECLARE x CURSOR FOR $2;
ROLLBACK;
SQL
}
# A projection scan reads the projection's rows, sorted by c, and maps each back to
# its base row; the TID it leaves must be the base row's, not its neighbour's. The
# projection is declared before the rows arrive, so the writes fill it, and the wide
# pad makes reading it the cheaper path.
psql_run "CREATE TABLE ps (a int, c int, v text, pad text) USING pgcolumnar;
SELECT pgcolumnar.set_options('ps', stripe_row_limit => 1000, chunk_group_row_limit => 100);
SELECT pgcolumnar.add_projection('ps', 'p1', ARRAY['a','c'], ARRAY['c']);
INSERT INTO ps SELECT g, (g * 37) % 1000, g::text, repeat(md5(g::text), 12) FROM generate_series(1, 5000) g;
ANALYZE ps;" >/dev/null
PSETS="SET LOCAL pgcolumnar.enable_custom_scan = on; SET LOCAL pgcolumnar.enable_projection_scan = on;"
PSEL="SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200"
check "premise: the cursor over ps reads through the projection p1" \
	"$(cursor_plan "$PSETS" "$PSEL" | grep -oE 'Custom Scan \(PgColumnarScan\) on ps.*Columnar Projection: p1' | grep -oE 'Columnar Projection: p1')" \
	"Columnar Projection: p1"
check "on columnar, a cursor over a projection scan, after 5 rows, updates exactly the row last fetched" \
	"$(own_row "$(cursor_on ps "$PSETS" "$PSEL" "FETCH 5 FROM x;" a)")" "fetched=changed"
# TABLESAMPLE: search_plan_tree takes a Sample Scan's TID like any scan's
SSETS="SET LOCAL pgcolumnar.enable_custom_scan = off;"
for t in h c; do
	SSEL="SELECT id, v FROM $t TABLESAMPLE SYSTEM (100) REPEATABLE (1)"
	check "premise: the cursor over $t TABLESAMPLE SYSTEM (100) is a Sample Scan" \
		"$(cursor_plan "$SSETS" "$SSEL" | grep -oE 'Sample Scan on '"$t" | head -1)" "Sample Scan on $t"
	check "on $t, a cursor over TABLESAMPLE, after 1701 rows, updates exactly the row last fetched" \
		"$(own_row "$(cursor_on $t "$SSETS" "$SSEL" "MOVE 1700 FROM x; FETCH 1 FROM x;" id)")" "fetched=changed"
done
# A TID range, forced to a Tid Range Scan: heap's is updatable; columnar's is
# materialized, so the positioned UPDATE is refused (24000) and changes no row. (Left
# to the planner, columnar may read the range with the custom scan and a ctid filter,
# which is updatable.)
TSETS="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off;"
check "premise: the cursor over a TID range of h is a Tid Range Scan, not materialized" \
	"$(cursor_plan "$TSETS" "SELECT id, v FROM h WHERE ctid >= '(0,1)'" | grep -oE '(BEGIN|SET) Tid Range Scan on h' | sed 's/^[A-Z]* //')" "Tid Range Scan on h"
check "premise: on heap, a cursor over a TID range, after 3 rows, updates exactly the row last fetched" \
	"$(own_row "$(cursor_on h "$TSETS" "SELECT id, v FROM h WHERE ctid >= '(0,1)'" "FETCH 3 FROM x;" id)")" "fetched=changed"
check "premise: the cursor over a TID range of c is a Tid Range Scan under a Materialize" \
	"$(cursor_plan "$TSETS" "SELECT id, v FROM c WHERE ctid >= '(0,1)'" | grep -oE 'Materialize +-> +Tid Range Scan on c')" "Materialize   ->  Tid Range Scan on c"
check "on columnar, a cursor over a TID range refuses UPDATE ... WHERE CURRENT OF (24000)" \
	"$(cursor_on c "$TSETS" "SELECT id, v FROM c WHERE ctid >= '(0,1)'" "FETCH 3 FROM x;" id)" "error:24000"

# --- a cursor not on a row ------------------------------------------------------------
for t in h c; do
	check "on $t, UPDATE ... WHERE CURRENT OF before the first FETCH is refused (24000)" \
		"$(positioned $t custom "SELECT id, v FROM @ WHERE id > 0" "" update)" "error:24000"
	check "on $t, UPDATE ... WHERE CURRENT OF after the last row is refused (24000)" \
		"$(positioned $t index "SELECT id, v FROM @ WHERE id > 0 ORDER BY id" "MOVE ALL FROM x;" update)" "error:24000"
done

# --- PL/pgSQL: FOR r IN cursor LOOP UPDATE ... WHERE CURRENT OF ----------------------------
for t in h c; do
	q "DO \$\$DECLARE r record; cr CURSOR FOR SELECT * FROM $t WHERE id BETWEEN 10 AND 12;
	   BEGIN FOR r IN cr LOOP UPDATE $t SET v = 'loop' WHERE CURRENT OF cr; END LOOP; END\$\$;" >/dev/null 2>&1
	check "on $t, a PL/pgSQL loop over a cursor updates exactly rows 10, 11 and 12 through WHERE CURRENT OF" \
		"$(q "SELECT string_agg(id::text, ',' ORDER BY id) FROM $t WHERE v = 'loop';")" "10,11,12"
	q "UPDATE $t SET v = id::text WHERE v = 'loop';" >/dev/null
done

# --- the newest version: a non-key UPDATE leaves a forward pointer (#2513) ---------------
# D1. A second UPDATE ... WHERE CURRENT OF at the same position. Heap follows the
# first UPDATE's new version and changes it again. Columnar follows the forward pointer
# the first UPDATE recorded; before #2513 it found the old row number deleted and
# changed nothing, without an error.
check "premise: on heap, a second UPDATE ... WHERE CURRENT OF at one position changes the new version again" \
	"$(positioned h index "SELECT id, v FROM @ WHERE id > 0 ORDER BY id" "FETCH 42 FROM x;" update2)" \
	"fetched:42|changed:42,42"
check "on columnar, a second UPDATE ... WHERE CURRENT OF at one position changes the new version again, as heap does (#2513)" \
	"$(positioned c index "SELECT id, v FROM @ WHERE id > 0 ORDER BY id" "FETCH 42 FROM x;" update2)" \
	"fetched:42|changed:42,42"
# The same holds for a positioned DELETE after a positioned UPDATE.
check "premise: on heap, a positioned DELETE after a positioned UPDATE at one position deletes the new version" \
	"$(positioned h index "SELECT id, v FROM @ WHERE id > 0 ORDER BY id" "FETCH 43 FROM x;" updel)" \
	"fetched:43|changed:43,43"
check "on columnar, a positioned DELETE after a positioned UPDATE at one position deletes the new version, as heap does (#2513)" \
	"$(positioned c index "SELECT id, v FROM @ WHERE id > 0 ORDER BY id" "FETCH 43 FROM x;" updel)" \
	"fetched:43|changed:43,43"

# D2. Another session updates the fetched row and commits before the positioned
# UPDATE runs, at READ COMMITTED. Both follow the committed version: columnar reads the
# other session's forward pointer from the catalog (#2513). The other
# session runs from psql's \! between the FETCH and the UPDATE, so the order is
# fixed, not timed.
concurrent() {	# concurrent TABLE [ISOLATION [OP]] -> "changed:<ids>|rows77:<v of each row with id 77>" or "error:<SQLSTATE>"
	local t=$1 iso=${2:-READ COMMITTED} op=${3:-update} out err other stmt
	stmt="UPDATE $t SET v = 'cur' WHERE CURRENT OF x RETURNING 'R:' || id;"
	[ "$op" = delete ] && stmt="DELETE FROM $t WHERE CURRENT OF x RETURNING 'R:' || id;"
	other="env PATH='$PGC_BINDIR:$PATH' psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $PGC_DB -X -qAt -c \"UPDATE $t SET v = 'other' WHERE id = 77\""
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN ISOLATION LEVEL $iso;
${SHAPE[index]}
DECLARE x CURSOR FOR SELECT id, v FROM $t WHERE id > 0 ORDER BY id;
FETCH 77 FROM x;
\! $other
$stmt
COMMIT;
SQL
)"
	err="$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-)"
	local rows; rows="$(q "SELECT string_agg(v, ',' ORDER BY v) FROM $t WHERE id = 77;")"
	q "DELETE FROM $t WHERE id = 77; INSERT INTO $t VALUES (77, '77', repeat('x', 20));" >/dev/null
	[ -n "$err" ] && { echo "error:$err|rows77:$rows"; return; }
	echo "changed:$(grep '^R:' <<<"$out" | cut -c3- | paste -sd, -)|rows77:$rows"
}
check "premise: on heap, after another session updates the fetched row and commits, UPDATE ... WHERE CURRENT OF changes its new version" \
	"$(concurrent h)" "changed:77|rows77:cur"
check "on columnar, after another session updates the fetched row and commits, UPDATE ... WHERE CURRENT OF changes its new version, as heap does (#2513)" \
	"$(concurrent c)" "changed:77|rows77:cur"
for t in h c; do
	check "on $t, at REPEATABLE READ, after another session updates the fetched row and commits, UPDATE ... WHERE CURRENT OF fails to serialize (40001), and the other session's value stays" \
		"$(concurrent $t 'REPEATABLE READ')" "error:40001|rows77:other"
done
# The snapshot cannot see the other session's version, so the walk must not take it:
# the DELETE then finds the old version changed and fails, as heap does. Taking the
# invisible version would delete nothing, without an error.
check "premise: on heap, at REPEATABLE READ, after another session updates the fetched row and commits, DELETE ... WHERE CURRENT OF fails to serialize (40001)" \
	"$(concurrent h 'REPEATABLE READ' delete)" "error:40001|rows77:other"
check "on columnar, at REPEATABLE READ, after another session updates the fetched row and commits, DELETE ... WHERE CURRENT OF fails to serialize (40001), as heap does (#2513)" \
	"$(concurrent c 'REPEATABLE READ' delete)" "error:40001|rows77:other"

# --- another session's online rewrite, between the FETCH and the UPDATE (D4) ---------
# compact_rewrite and recluster take SHARE UPDATE EXCLUSIVE, which does not wait for
# the cursor's ACCESS SHARE, so they move every row under an open cursor; so can the
# maintenance daemon. #2346 refuses them only in the cursor's own session. Heap's
# rewrite, VACUUM FULL, waits for the cursor instead.
# rewrite_beside TABLE AM ISOLATION OTHER [PRE]
#   -> "other:<OTHER's last line or SQLSTATE>|changed:<ids>|row7:<v>", or with
#      "error:<SQLSTATE>" in place of changed when the UPDATE failed. PRE, when
#      given, runs first in the other session, as its own transaction.
rewrite_beside() {
	local t=$1 am=$2 iso=$3 o="$PGC_WORKDIR/co_rewrite_other.out" out err other res
	psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t (id int, v text) USING $am;" >/dev/null
	[ "$am" = pgcolumnar ] && q "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);" >/dev/null
	# a deleted row in every group, never row 7, so compact_rewrite has every group to rewrite
	q "INSERT INTO $t SELECT g, g::text FROM generate_series(1, 3000) g; DELETE FROM $t WHERE id % 10 = 0; ANALYZE $t;" >/dev/null
	other="env PATH='$PGC_BINDIR:$PATH' psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $PGC_DB -X -qAt -v VERBOSITY=sqlstate -c \"SET lock_timeout = '2s'\"${5:+ -c \"$5\"} -c \"$4\" > $o 2>&1"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN ISOLATION LEVEL $iso;
DECLARE x CURSOR FOR SELECT id, v FROM $t;
FETCH 7 FROM x;
\! $other
UPDATE $t SET v = 'cur' WHERE CURRENT OF x RETURNING 'R:' || id;
COMMIT;
SQL
)"
	res="$(grep -oE '^ERROR:  [0-9A-Z]{5}' "$o" | head -1 | cut -c9-)"
	# a verb's group count: "rewrote" when it rewrote any group
	[ -n "$res" ] || res="$(tail -1 "$o" | sed -E 's/^[1-9][0-9]*$/rewrote/')"
	err="$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-)"
	local row7; row7="$(q "SELECT string_agg(v, ',') FROM $t WHERE id = 7;")"
	if [ -n "$err" ]; then echo "other:$res|error:$err|row7:$row7"
	else echo "other:$res|changed:$(grep '^R:' <<<"$out" | cut -c3- | paste -sd, -)|row7:$row7"; fi
}
rb="$(rewrite_beside hr heap 'READ COMMITTED' "VACUUM FULL hr")"
check "premise: on heap, another session's VACUUM FULL waits for the open cursor and times out (55P03), and UPDATE ... WHERE CURRENT OF changes the fetched row" \
	"$rb" "other:55P03|changed:7|row7:cur"
for verb in "compact_rewrite('cr', 0.0)" "recluster('cr', 'id')"; do
	rb="$(rewrite_beside cr pgcolumnar 'READ COMMITTED' "SELECT pgcolumnar.$verb")"
	check "premise: another session's pgcolumnar.${verb%%(*} runs beside the open cursor without waiting, and rewrites" \
		"${rb%%|*}" "other:rewrote"
	check "on columnar, at READ COMMITTED, after another session's pgcolumnar.${verb%%(*} commits, UPDATE ... WHERE CURRENT OF changes nothing, without an error, and the row keeps its value" \
		"${rb#*|}" "changed:|row7:7"
done
# The other session updates the fetched row and then rewrites. Row 7's old version
# is in a group the rewrite retires, and the UPDATE's forward pointer outlives the
# group (#2425 M3), so the walk still finds the new version, as heap's t_ctid does.
rb="$(rewrite_beside hr heap 'READ COMMITTED' "VACUUM FULL hr" "UPDATE hr SET v = 'other' WHERE id = 7")"
check "premise: on heap, after another session updates the fetched row and its VACUUM FULL times out on the open cursor (55P03), UPDATE ... WHERE CURRENT OF changes the new version" \
	"$rb" "other:55P03|changed:7|row7:cur"
rb="$(rewrite_beside cr pgcolumnar 'READ COMMITTED' "SELECT pgcolumnar.compact_rewrite('cr', 0.0)" "UPDATE cr SET v = 'other' WHERE id = 7")"
check "premise: another session's UPDATE of the fetched row and then pgcolumnar.compact_rewrite run beside the open cursor, and the rewrite rewrites" \
	"${rb%%|*}" "other:rewrote"
check "on columnar, at READ COMMITTED, after another session updates the fetched row and then a pgcolumnar.compact_rewrite retires the old version's group, UPDATE ... WHERE CURRENT OF changes the new version, as heap does (#2425 phase M)" \
	"${rb#*|}" "changed:7|row7:cur"
for verb in "compact_rewrite('cr', 0.0)" "recluster('cr', 'id')"; do
	rb="$(rewrite_beside cr pgcolumnar 'REPEATABLE READ' "SELECT pgcolumnar.$verb")"
	check "premise: at REPEATABLE READ too, another session's pgcolumnar.${verb%%(*} runs beside the open cursor and rewrites" \
		"${rb%%|*}" "other:rewrote"
	check "on columnar, at REPEATABLE READ, after another session's pgcolumnar.${verb%%(*} commits, UPDATE ... WHERE CURRENT OF fails to serialize (40001), and the row keeps its value" \
		"${rb#*|}" "error:40001|row7:7"
done

# --- currtid2(), which the ODBC driver uses --------------------------------------------
sqlstate() {	# sqlstate ROLE SQL -> the SQLSTATE of the first error, or "ok"
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U "$1" -d "$PGC_DB" -X -qAt \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$2" 2>&1)" && { echo ok; return; }
	grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-
}
check "premise: on heap, currtid2 returns a live row's own ctid" \
	"$(q "SELECT currtid2('h', ctid) = ctid FROM h WHERE id = 500;")" "t"
check "on columnar, currtid2 returns a live row's own ctid" \
	"$(q "SELECT currtid2('c', ctid) = ctid FROM c WHERE id = 500;" 2>&1)" "t"
check "premise: on heap, currtid2 refuses a ctid with offset 0, which is no row (22023)" \
	"$(sqlstate postgres "SELECT currtid2('h', '(0,0)');")" "22023"
check "on columnar, currtid2 refuses a ctid with offset 0 the same way (22023)" \
	"$(sqlstate postgres "SELECT currtid2('c', '(0,0)');")" "22023"
check "on columnar, currtid2 refuses an offset past the last a columnar block holds (22023)" \
	"$(sqlstate postgres "SELECT currtid2('c', '(0,999)');")" "22023"
q "GRANT USAGE ON SCHEMA public TO co_peon;" >/dev/null
check "on columnar, currtid2 by a role that may not read the table is refused (42501)" \
	"$(sqlstate co_peon "SELECT currtid2('c', '(0,1)');")" "42501"
# D3. currtid2 moves forward past an UPDATE to the new version's ctid (#2513).
q "CREATE TABLE co_old (t text, old tid);
   INSERT INTO co_old SELECT 'h', ctid FROM h WHERE id = 900;
   INSERT INTO co_old SELECT 'c', ctid FROM c WHERE id = 900;
   UPDATE h SET v = 'moved' WHERE id = 900;
   UPDATE c SET v = 'moved' WHERE id = 900;" >/dev/null
check "premise: on heap, currtid2 of an updated row's old ctid returns its new ctid" \
	"$(q "SELECT currtid2('h', old) = (SELECT ctid FROM h WHERE id = 900) FROM co_old WHERE t = 'h';")" "t"
check "on columnar, currtid2 of an updated row's old ctid returns its new ctid, as heap does (#2513)" \
	"$(q "SELECT currtid2('c', old) = (SELECT ctid FROM c WHERE id = 900) FROM co_old WHERE t = 'c';" 2>&1)" "t"
q "UPDATE h SET v = id::text WHERE v = 'moved'; UPDATE c SET v = id::text WHERE v = 'moved';" >/dev/null

# --- a small table (#2464) -----------------------------------------------------------
# On ten rows the UPDATE's own scan of the table is cheaper as the custom scan than as a
# Tid Scan, and the planner chose it, with CURRENT OF left as a filter. Core never
# evaluates a CURRENT OF filter (ExecEvalCurrentOfExpr only raises 0A000): it relies on
# the Tid Scan. So the UPDATE failed with 0A000 where heap changed the row. The 3000-row
# tables above never saw it, because the Tid Scan wins on cost there.
psql_run "CREATE TABLE sh (id int, v int) USING heap WITH (autovacuum_enabled = off);
CREATE TABLE sc (id int, v int) USING pgcolumnar;
INSERT INTO sh SELECT g, 0 FROM generate_series(1, 10) g;
INSERT INTO sc SELECT g, 0 FROM generate_series(1, 10) g;
CREATE TABLE ph (id int, v int) PARTITION BY RANGE (id);
CREATE TABLE ph1 PARTITION OF ph FOR VALUES FROM (1) TO (6) WITH (autovacuum_enabled = off);
CREATE TABLE ph2 PARTITION OF ph FOR VALUES FROM (6) TO (11) WITH (autovacuum_enabled = off);
CREATE TABLE pc (id int, v int) PARTITION BY RANGE (id);
CREATE TABLE pc1 PARTITION OF pc FOR VALUES FROM (1) TO (6) USING pgcolumnar;
CREATE TABLE pc2 PARTITION OF pc FOR VALUES FROM (6) TO (11) USING pgcolumnar;
INSERT INTO ph SELECT g, 0 FROM generate_series(1, 10) g;
INSERT INTO pc SELECT g, 0 FROM generate_series(1, 10) g;
ANALYZE sh; ANALYZE sc; ANALYZE ph; ANALYZE pc;
CREATE TABLE rh (id int, v int) USING heap WITH (autovacuum_enabled = off);
CREATE TABLE rc (id int, v int) USING pgcolumnar;
INSERT INTO rh SELECT g, 0 FROM generate_series(1, 10) g;
INSERT INTO rc SELECT g, 0 FROM generate_series(1, 10) g;
ALTER TABLE rh ENABLE ROW LEVEL SECURITY; ALTER TABLE rc ENABLE ROW LEVEL SECURITY;
CREATE POLICY not2 ON rh USING (id <> 2); CREATE POLICY not2 ON rc USING (id <> 2);
GRANT USAGE ON SCHEMA public TO co_peon; GRANT SELECT, UPDATE ON rh, rc TO co_peon;
ANALYZE rh; ANALYZE rc;" >/dev/null

# small TABLE OP [CURSOR_SUFFIX [ROLE]] -> "fetched:<id>|changed:<ids>|rows:<count>" or "error:<SQLSTATE>"
#   A cursor over id > 3 fetches one row, then OP ... WHERE CURRENT OF it. Rolled back.
small() {
	local t=$1 op=$2 suffix=${3:-} role=${4:-postgres} stmt out err
	case "$op" in
		update) stmt="UPDATE $t SET v = 9 WHERE CURRENT OF k RETURNING 'R:' || id;" ;;
		delete) stmt="DELETE FROM $t WHERE CURRENT OF k RETURNING 'R:' || id;" ;;
	esac
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U "$role" -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN;
DECLARE k CURSOR FOR SELECT id FROM $t WHERE id > 3 $suffix;
FETCH 1 FROM k;
$stmt
SELECT 'N:' || count(*) FROM $t;
ROLLBACK;
SQL
)"
	err="$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-)"
	[ -n "$err" ] && { echo "error:$err"; return; }
	echo "fetched:$(grep -E '^[0-9]+$' <<<"$out" | head -1)|changed:$(grep -E '^R:' <<<"$out" | cut -c3- | paste -sd, -)|rows:$(grep -E '^N:' <<<"$out" | cut -c3-)"
}
# small_plan TABLE -> the scan node of the positioned UPDATE's plan on TABLE (a partition's for a parent)
small_plan() {
	local plan
	plan="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At 2>&1 <<SQL
BEGIN;
DECLARE k CURSOR FOR SELECT id FROM $1 WHERE id > 3;
FETCH 1 FROM k;
EXPLAIN (COSTS OFF) UPDATE $1 SET v = 9 WHERE CURRENT OF k;
ROLLBACK;
SQL
)"
	grep -oE '(Custom Scan \(PgColumnarScan\)|Tid Scan|Seq Scan) on [a-z0-9_]+' <<<"$plan" | head -1 | sed -E 's/ on [a-z0-9_]+$//'
}

check "premise: on heap, a small table's positioned UPDATE uses a Tid Scan" "$(small_plan sh)" "Tid Scan"
check "on columnar, a small table's positioned UPDATE uses a Tid Scan, as heap does (#2464)" "$(small_plan sc)" "Tid Scan"
for op in update delete; do
	check "premise: on heap, a small table's $op ... WHERE CURRENT OF changes the row fetched" \
		"$(small sh $op)" "fetched:4|changed:4|rows:$([ $op = delete ] && echo 9 || echo 10)"
	check "on columnar, a small table's $op ... WHERE CURRENT OF changes the row fetched, as heap does (#2464)" \
		"$(small sc $op)" "$(small sh $op)"
done
check "premise: on heap, a small partitioned table's UPDATE ... WHERE CURRENT OF changes the row fetched" \
	"$(small ph update)" "fetched:4|changed:4|rows:10"
check "on columnar, a small partitioned table's UPDATE ... WHERE CURRENT OF changes the row fetched, as heap does (#2464)" \
	"$(small pc update)" "$(small ph update)"
# Row-level security adds its policy's clause to the UPDATE's restriction list, ahead of
# the CURRENT OF clause, so the hook must look past the first clause.
check "premise: on heap, a small table under a row-level security policy, updated by a role it applies to, changes the row fetched" \
	"$(small rh update "" co_peon)" "fetched:4|changed:4|rows:9"
check "on columnar, a small table under a row-level security policy, updated by a role it applies to, changes the row fetched, as heap does (#2464)" \
	"$(small rc update "" co_peon)" "$(small rh update "" co_peon)"
# A cursor declared FOR UPDATE locks each row it returns (#2095), and core then finds
# the CURRENT OF row through the cursor's row mark, not its scan position. Main
# refused the lock (0A000), so #2464's arms above could not cover this shape.
for op in update delete; do
	check "premise: on heap, a small table's cursor declared FOR UPDATE, then $op ... WHERE CURRENT OF, changes the row fetched" \
		"$(small sh $op "FOR UPDATE")" "fetched:4|changed:4|rows:$([ $op = delete ] && echo 9 || echo 10)"
	check "on columnar, a small table's cursor declared FOR UPDATE, then $op ... WHERE CURRENT OF, changes the row fetched, as heap does (#2095)" \
		"$(small sc $op "FOR UPDATE")" "$(small sh $op "FOR UPDATE")"
done
check "on columnar, the small table's plain SELECT still uses the custom scan (#2464)" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -At \
	   -c "EXPLAIN (COSTS OFF) SELECT id FROM sc WHERE id > 3" | grep -oE 'Custom Scan \(PgColumnarScan\)' | head -1)" \
	"Custom Scan (PgColumnarScan)"

# --- the chain of versions (#2513) -----------------------------------------------------
# tuple_get_latest_tid walks the forward pointers a non-key UPDATE records, from the
# cursor's row to the last version the statement's snapshot can see, as
# heap_get_latest_tid walks t_ctid. Each shape runs on a heap table vh and a columnar
# table vc with the same rows; id is the primary key, so SET id = ... is a key UPDATE.
psql_run "CREATE TABLE vh (id int PRIMARY KEY, v int) USING heap WITH (autovacuum_enabled = off);
CREATE TABLE vc (id int PRIMARY KEY, v int) USING pgcolumnar;
INSERT INTO vh SELECT g, 0 FROM generate_series(1, 10) g;
INSERT INTO vc SELECT g, 0 FROM generate_series(1, 10) g;
ANALYZE vh; ANALYZE vc;" >/dev/null

# chain TABLE CURSOR_SUFFIX STEP... -> "counts:<rows each counted step changed>|row:<id=v of rows 4 and 40>"
#   or "error:<SQLSTATE>". One transaction, rolled back: a cursor over id = 4 fetches the
#   row, then each STEP runs in order. uN is UPDATE ... SET v = N WHERE CURRENT OF, d is
#   DELETE ... WHERE CURRENT OF, k is the key UPDATE SET id = 40 WHERE CURRENT OF, and
#   fwd counts the table's rows in pgcolumnar.row_forward. Any other step is SQL run as
#   is and not counted.
chain() {
	local t=$1 suffix=$2 sql="" i=0 st out err counts="" n
	shift 2
	for st in "$@"; do
		case "$st" in
			u[0-9]*) i=$((i + 1)); sql+="UPDATE $t SET v = ${st#u} WHERE CURRENT OF k RETURNING 'S$i:' || id;"$'\n' ;;
			d) i=$((i + 1)); sql+="DELETE FROM $t WHERE CURRENT OF k RETURNING 'S$i:' || id;"$'\n' ;;
			k) i=$((i + 1)); sql+="UPDATE $t SET id = 40 WHERE CURRENT OF k RETURNING 'S$i:' || id;"$'\n' ;;
			fwd) i=$((i + 1)); sql+="SELECT 'S$i:' FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('$t');"$'\n' ;;
			*) sql+="$st;"$'\n' ;;
		esac
	done
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN;
DECLARE k CURSOR FOR SELECT id, v FROM $t WHERE id = 4 $suffix;
FETCH 1 FROM k;
$sql
SELECT 'V:' || coalesce(string_agg(id || '=' || v, ',' ORDER BY id), 'gone') FROM $t WHERE id IN (4, 40);
ROLLBACK;
SQL
)"
	err="$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-)"
	[ -n "$err" ] && { echo "error:$err"; return; }
	for n in $(seq 1 "$i"); do counts+="${counts:+,}$(grep -c "^S$n:" <<<"$out")"; done
	echo "counts:$counts|row:$(grep '^V:' <<<"$out" | cut -c3-)"
}

check "premise: on heap, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version" \
	"$(chain vh "" u1 u2)" "counts:1,1|row:4=2"
check "on columnar, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version, as heap does (#2513)" \
	"$(chain vc "" u1 u2)" "counts:1,1|row:4=2"
check "premise: on heap, through a cursor declared FOR UPDATE, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version" \
	"$(chain vh "FOR UPDATE" u1 u2)" "counts:1,1|row:4=2"
check "on columnar, through a cursor declared FOR UPDATE, a second UPDATE ... WHERE CURRENT OF after an UPDATE changes the new version, as heap does (#2513)" \
	"$(chain vc "FOR UPDATE" u1 u2)" "counts:1,1|row:4=2"
check "premise: on heap, a DELETE ... WHERE CURRENT OF after an UPDATE deletes the new version" \
	"$(chain vh "" u1 d)" "counts:1,1|row:gone"
check "on columnar, a DELETE ... WHERE CURRENT OF after an UPDATE deletes the new version, as heap does (#2513)" \
	"$(chain vc "" u1 d)" "counts:1,1|row:gone"
# Two hops: the third UPDATE's walk passes the first new version, which the second
# UPDATE removed, to the second new version.
check "premise: on heap, three UPDATEs ... WHERE CURRENT OF in a row each change the newest version" \
	"$(chain vh "" u1 u2 u3)" "counts:1,1,1|row:4=3"
check "on columnar, three UPDATEs ... WHERE CURRENT OF in a row each change the newest version, as heap does (#2513)" \
	"$(chain vc "" u1 u2 u3)" "counts:1,1,1|row:4=3"
# Three hops: a walk that gives up after two would leave the fourth UPDATE on a
# removed version, and it would change nothing (#2514 review, B1).
check "premise: on heap, four UPDATEs ... WHERE CURRENT OF in a row each change the newest version" \
	"$(chain vh "" u1 u2 u3 u4)" "counts:1,1,1,1|row:4=4"
check "on columnar, four UPDATEs ... WHERE CURRENT OF in a row each change the newest version, as heap does (#2513)" \
	"$(chain vc "" u1 u2 u3 u4)" "counts:1,1,1,1|row:4=4"
# The rolled-back UPDATE's pointer goes with its savepoint, so the old version is the
# target again; the next UPDATE's own pointer then leads the third to its version.
check "premise: on heap, after an UPDATE ... WHERE CURRENT OF rolled back to a savepoint, the next one changes the old version and a third the newest" \
	"$(chain vh "" "SAVEPOINT s" u1 "ROLLBACK TO SAVEPOINT s" u2 u3)" "counts:1,1,1|row:4=3"
check "on columnar, after an UPDATE ... WHERE CURRENT OF rolled back to a savepoint, the next one changes the old version and a third the newest, as heap does (#2513)" \
	"$(chain vc "" "SAVEPOINT s" u1 "ROLLBACK TO SAVEPOINT s" u2 u3)" "counts:1,1,1|row:4=3"
# The pointers are flushed: between the UPDATEs each one before is in the catalog, so
# the walk reads pgcolumnar.row_forward, not a buffer. The first UPDATE's statement
# flushed it, and a TID scan's begin flushes this backend's marks of the table too.
check "on columnar, three UPDATEs ... WHERE CURRENT OF in a row each change the newest version with each earlier one's forward pointer flushed to pgcolumnar.row_forward (#2513)" \
	"$(chain vc "" fwd u1 fwd u2 fwd u3)" "counts:0,1,1,1,2,1|row:4=3"
# currtid2 from a function in the UPDATE's own RETURNING list. The function's statement
# runs at a later command, so its latest snapshot sees the new version. The pointer is
# flushed only by currtid2's own scan, at that later command, so a snapshot read of the
# catalog would miss it; the walk reads pointers under a dirty snapshot, as heap reads
# t_ctid, whoever wrote it.
psql_run "CREATE TABLE co_saved (t text, old tid);
INSERT INTO co_saved SELECT 'vh', ctid FROM vh WHERE id = 3;
INSERT INTO co_saved SELECT 'vc', ctid FROM vc WHERE id = 3;
CREATE FUNCTION co_latest(rel text) RETURNS tid LANGUAGE plpgsql AS
\$\$ BEGIN RETURN (SELECT currtid2(rel, old) FROM co_saved WHERE t = rel); END \$\$;" >/dev/null
in_returning() {	# in_returning TABLE -> "t" when currtid2 in RETURNING gave the new version's ctid
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN;
UPDATE $1 SET v = 7 WHERE id = 3 RETURNING co_latest('$1') = ctid;
ROLLBACK;
SQL
}
check "premise: on heap, currtid2 called from the RETURNING list of the UPDATE that moved the row returns its new ctid" \
	"$(in_returning vh)" "t"
check "on columnar, currtid2 called from the RETURNING list of the UPDATE that moved the row returns its new ctid, as heap does (#2513)" \
	"$(in_returning vc)" "t"
# A key UPDATE records its forward pointer too since #2425 phase B, so the walk goes on
# to the new version and the second UPDATE changes it, as heap's does.
check "premise: on heap, a second UPDATE ... WHERE CURRENT OF after a key UPDATE changes the new version" \
	"$(chain vh "" k u2)" "counts:1,1|row:40=2"
check "on columnar, a second UPDATE ... WHERE CURRENT OF after a key UPDATE changes the new version, as heap does (#2425 phase B)" \
	"$(chain vc "" k u2)" "counts:1,1|row:40=2"

check_num "no backend was terminated by a signal during the cursors" \
	"$(grep -c 'terminated by signal' "$PGC_LOGFILE")" "0"

pgc_summary
