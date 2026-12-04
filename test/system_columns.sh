#!/usr/bin/env bash
# xmin, xmax, cmin and cmax on a columnar table (#2101).
#
# Reading any of the four failed with 0A000 "cannot retrieve a system column in
# this context": the scan slot inherited getsysattr from the virtual slot. ctid
# and tableoid worked.
#
# Columnar stores no transaction id per row. Each statement flushes row groups of
# its own, and no transaction appends to another's group, so the xmin of a
# group's pgcolumnar.row_group row is the id of the transaction that wrote every
# row in it; an UPDATE writes the new version into a new group. That is the xmin
# a columnar row reports. xmax, cmin and cmax are 0.
#
# The oracle is heap: every write below goes to a heap table h and a columnar
# table c in the same transaction, so heap's xmin for an id is the xmin columnar
# must report for it. What columnar does differently (a rewrite changes xmin;
# xmax, cmin and cmax are always 0) is pinned and documented in
# docs/limitations.md.
set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# three transactions: 1000 rows, 1000 rows, and three single-row statements
psql_run "CREATE TABLE h (id int, v int) USING heap;
CREATE TABLE c (id int, v int) USING pgcolumnar;
SELECT pgcolumnar.set_options('c', stripe_row_limit => 1000);
BEGIN;
INSERT INTO h SELECT g, g FROM generate_series(1, 1000) g;
INSERT INTO c SELECT g, g FROM generate_series(1, 1000) g;
COMMIT;
BEGIN;
INSERT INTO h SELECT g, g FROM generate_series(1001, 2000) g;
INSERT INTO c SELECT g, g FROM generate_series(1001, 2000) g;
COMMIT;
BEGIN;
INSERT INTO h VALUES (2001, 2001); INSERT INTO c VALUES (2001, 2001);
INSERT INTO h VALUES (2002, 2002); INSERT INTO c VALUES (2002, 2002);
INSERT INTO h VALUES (2003, 2003); INSERT INTO c VALUES (2003, 2003);
COMMIT;
CREATE INDEX h_id ON h (id);
CREATE INDEX c_id ON c (id);
ANALYZE h; ANALYZE c;"

declare -A SHAPE=(
	[custom]="SET LOCAL pgcolumnar.enable_custom_scan = on;"
	[lm_on]="SET LOCAL pgcolumnar.enable_custom_scan = on; SET LOCAL pgcolumnar.enable_late_materialization = on;"
	[lm_off]="SET LOCAL pgcolumnar.enable_custom_scan = on; SET LOCAL pgcolumnar.enable_late_materialization = off;"
	[seq]="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off;"
	[index]="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off;"
	[bitmap]="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off;"
)
declare -A NODE=([custom]="Custom Scan (PgColumnarScan)" [lm_on]="Custom Scan (PgColumnarScan)"
	[lm_off]="Custom Scan (PgColumnarScan)" [seq]="Seq Scan" [index]="Index Scan" [bitmap]="Bitmap Heap Scan")

# shaped SHAPE SQL -> SQL's first row under SHAPE's settings, or "error:SQLSTATE"
shaped() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN;
${SHAPE[$1]}
$2;
COMMIT;
SQL
)" || { echo "error:$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-)"; return; }
	echo "$out"
}

plan_of() {	# plan_of TABLE SHAPE SQL -> the scan node on TABLE
	local t=$1
	shaped "$2" "EXPLAIN (COSTS OFF) $3" |
		grep -oE '(Custom Scan \(PgColumnarScan\)|Seq Scan|Index Only Scan|Index Scan|Bitmap Heap Scan)( using [a-z_]+)? on '"$t" |
		head -1 | sed -E "s/( using [a-z_]+)? on $t\$//"
}

# the id -> xmin list of a table, as one digest; every row, in id order
XS="SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM @ WHERE id > 0;"
XQ="SELECT id, xmin FROM @ WHERE id > 0"
X1500="$(q "SELECT xmin FROM h WHERE id = 1500;")"

check "premise: heap's rows carry three xmins, one for each writing transaction" \
	"$(q "SELECT count(DISTINCT xmin::text) FROM h;")" "3"
check "premise: heap's three single-row statements of one transaction share one xmin" \
	"$(q "SELECT count(DISTINCT xmin::text) FROM h WHERE id > 2000;")" "1"

# --- each scan path: every row's xmin is heap's for the same id -------------------
for shape in custom lm_on lm_off seq index bitmap; do
	check "premise: the $shape read of c is: ${NODE[$shape]}" "$(plan_of c $shape "${XQ//@/c}")" "${NODE[$shape]}"
	check "on columnar, $shape, every row's xmin is the xmin heap gives the same id" \
		"$(shaped $shape "${XS//@/c}")" "$(shaped seq "${XS//@/h}")"
	check "on columnar, $shape, xmax, cmin and cmax are 0 on every row" \
		"$(shaped $shape "SELECT string_agg(DISTINCT xmax || '/' || cmin || '/' || cmax, ',') FROM c WHERE id > 0;")" "0/0/0"
done

# A qualifier on xmin: with late materialization it is decided before the other
# columns are built, so the slot's TID must already be set.
for shape in custom lm_on lm_off seq; do
	check "on columnar, $shape, a filter on xmin finds exactly the 1000 rows of the second transaction" \
		"$(shaped $shape "SELECT count(*) FROM c WHERE xmin = '$X1500';")" "1000"
done
check "premise: on heap, a filter on xmin finds exactly the 1000 rows of the second transaction" \
	"$(q "SELECT count(*) FROM h WHERE xmin = '$X1500';")" "1000"
check "on columnar, an aggregate over xmin through the default plan counts the three transactions" \
	"$(q "SELECT count(DISTINCT xmin::text) FROM c;")" "3"

# --- UPDATE writes a new version: its xmin is the updater's -------------------------
before="$(q "SELECT xmin FROM c WHERE id = 5;")"
psql_run "BEGIN; UPDATE h SET v = v WHERE id = 5; UPDATE c SET v = v WHERE id = 5; COMMIT;"
check "premise: on heap, an UPDATE that changes no value still gives the row a new xmin" \
	"$(q "SELECT xmin::text <> (SELECT xmin::text FROM h WHERE id = 6) FROM h WHERE id = 5;")" "t"
check "on columnar, an UPDATE that changes no value gives the row the updater's xmin, as heap does" \
	"$(q "SELECT (SELECT xmin::text FROM c WHERE id = 5) = (SELECT xmin::text FROM h WHERE id = 5);")|$(q "SELECT xmin::text <> '$before' FROM c WHERE id = 5;")" "t|t"

# --- a row read in the uncommitted transaction that wrote it -------------------------
check "on columnar, a row read in the transaction that wrote it carries that transaction's xmin" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt 2>&1 <<'SQL'
BEGIN;
INSERT INTO h VALUES (3001, 3001); INSERT INTO c VALUES (3001, 3001);
SELECT (SELECT xmin::text FROM c WHERE id = 3001) = (SELECT xmin::text FROM h WHERE id = 3001);
ROLLBACK;
SQL
)" "t"

# --- optimistic concurrency, as an ORM does it: read a row version, then update
# only that version. An intervening committed UPDATE makes the second one change
# nothing; with no intervening UPDATE it changes the row.
for t in h c; do
	x7="$(q "SELECT xmin FROM $t WHERE id = 7;")"
	x8="$(q "SELECT xmin FROM $t WHERE id = 8;")"
	psql_run "UPDATE $t SET v = v + 1 WHERE id = 7;"
	check "on $t, an UPDATE guarded by the xmin read before another transaction updated the row changes nothing" \
		"$(q "WITH u AS (UPDATE $t SET v = 0 WHERE id = 7 AND xmin = '$x7' RETURNING 1) SELECT count(*) FROM u;")" "0"
	check "on $t, an UPDATE guarded by the xmin of a row nobody changed since changes it" \
		"$(q "WITH u AS (UPDATE $t SET v = 0 WHERE id = 8 AND xmin = '$x8' RETURNING 1) SELECT count(*) FROM u;")" "1"
done

# --- statements that do not rewrite the rows leave xmin alone ------------------------
d0="$(q "${XS//@/c}")"
psql_run "SELECT pgcolumnar.set_options('c', compression => 'lz4'); ALTER TABLE c RENAME COLUMN v TO w; ALTER TABLE c RENAME COLUMN w TO v;"
# the digest's length rides along, so two failed reads cannot compare equal
check "on columnar, set_options and RENAME COLUMN leave every row's xmin as it was" \
	"$(q "${XS//@/c}")|${#d0}" "$d0|32"

# --- a whole-table rewrite: xmin becomes the rewriter's (documented). Heap's
# VACUUM FULL keeps it. A guard on the old xmin then changes nothing: a spurious
# conflict, never a lost update.
x9="$(q "SELECT xmin FROM c WHERE id = 9;")"
xh9="$(q "SELECT xmin FROM h WHERE id = 9;")"
psql_run "VACUUM FULL h;"
check "premise: on heap, VACUUM FULL keeps a row's xmin" "$(q "SELECT xmin FROM h WHERE id = 9;")" "$xh9"
rw="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt 2>&1 <<'SQL'
BEGIN;
SELECT pgcolumnar.vacuum('c');
SELECT txid_current() % 4294967296;
COMMIT;
SQL
)"
rw="$(tail -1 <<<"$rw")"
check "on columnar, after pgcolumnar.vacuum, every row's xmin is the rewriting transaction's" \
	"$(q "SELECT string_agg(DISTINCT xmin::text, ',') FROM c;")" "$rw"
check "on columnar, after pgcolumnar.vacuum, an UPDATE guarded by the xmin read before it changes nothing" \
	"$(q "WITH u AS (UPDATE c SET v = 0 WHERE id = 9 AND xmin = '$x9' RETURNING 1) SELECT count(*) FROM u;")" "0"

check_num "no backend was terminated by a signal while reading system columns" \
	"$(grep -c 'terminated by signal' "$PGC_LOGFILE")" "0"

pgc_summary
