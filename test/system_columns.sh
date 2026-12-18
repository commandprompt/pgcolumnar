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
# parallel_copy prepares one transaction per worker; the setting is PGC_POSTMASTER
export PGC_EXTRA_CONF=$'max_prepared_transactions=8'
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

# --- subtransactions: a row written in a savepoint carries the subtransaction's xid,
# as on heap. Each statement flushes its own group under the current subtransaction,
# so a group never mixes two writers; a rolled-back savepoint's group is not visible.
psql_run "BEGIN;
INSERT INTO h VALUES (4001, 4001); INSERT INTO c VALUES (4001, 4001);
SAVEPOINT s; INSERT INTO h VALUES (4002, 4002); INSERT INTO c VALUES (4002, 4002); RELEASE s;
SAVEPOINT t; INSERT INTO h VALUES (4003, 4003); INSERT INTO c VALUES (4003, 4003); ROLLBACK TO t;
INSERT INTO h VALUES (4004, 4004); INSERT INTO c VALUES (4004, 4004);
SAVEPOINT u; INSERT INTO h VALUES (4005, 4005); INSERT INTO c VALUES (4005, 4005); RELEASE u;
COMMIT;"
SUB="SELECT string_agg(id || ':' || xmin, ',' ORDER BY id) FROM @ WHERE id BETWEEN 4001 AND 4005;"
# ROLLBACK TO leaves its savepoint open, so 4004 is written in a new subtransaction
# of t, not at the top: four writers, four xmins on heap.
check "premise: on heap, the four rows written at the top, in s, in t after ROLLBACK TO, and in u carry four xmins" \
	"$(q "SELECT count(DISTINCT xmin::text) FROM h WHERE id BETWEEN 4001 AND 4005;")" "4"
check "premise: on heap and on columnar, the row of a rolled-back savepoint is gone" \
	"$(q "SELECT count(*) FROM h WHERE id = 4003;")|$(q "SELECT count(*) FROM c WHERE id = 4003;")" "0|0"
check "on columnar, rows written in released savepoints carry each subtransaction's xmin, as heap's do" \
	"$(q "${SUB//@/c}")" "$(q "${SUB//@/h}")"

# --- parallel_copy commits on its own (docs/limitations.md): its workers' prepared
# transactions commit the rows, and a ROLLBACK in the caller leaves them. So the rows
# are the workers', and their xmins must be those committed transactions, never the
# caller's, which here aborted (#2101: measured on main, the plan's A2 was wrong).
seq 5001 7000 | awk '{print $1","$1}' > "$PGC_WORKDIR/sc_pc.csv"
g0="$(q "SELECT count(DISTINCT xmin::text) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('c');")"
# captured whole, then the first line: a `| head -1` would kill psql with SIGPIPE
pcout="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt 2>&1 <<SQL
BEGIN;
SELECT txid_current();
SELECT pgcolumnar.parallel_copy('c', '$PGC_WORKDIR/sc_pc.csv', 4, false, 'csv');
ROLLBACK;
SQL
)"
caller="$(sed -n 1p <<<"$pcout")"
check "premise: parallel_copy's 2000 rows outlive the caller's ROLLBACK, loaded through more than one worker transaction" \
	"$(q "SELECT count(*) FROM c WHERE id BETWEEN 5001 AND 7000;")|$(q "SELECT count(DISTINCT xmin::text) - $g0 > 1 FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('c');")|$(q "SELECT pg_xact_status('$caller'::xid8);")" "2000|t|aborted"
check "on columnar, rows loaded by parallel_copy carry the xmins of the worker transactions that committed them, never the aborted caller's" \
	"$(q "SELECT bool_and(pg_xact_status(xmin::text::xid8) = 'committed') || '|' || bool_or(xmin::text = '$caller') FROM c WHERE id BETWEEN 5001 AND 7000;")" "true|false"

# --- import_parquet: one statement, so the caller's xid, as heap's INSERT
psql_run "CREATE TABLE sc_src (id int, v int) USING pgcolumnar;
INSERT INTO sc_src SELECT g, g FROM generate_series(8001, 8100) g;
SELECT pgcolumnar.export_parquet('sc_src', '$PGC_WORKDIR/sc_src.parquet');" >/dev/null
psql_run "BEGIN;
INSERT INTO h SELECT g, g FROM generate_series(8001, 8100) g;
SELECT pgcolumnar.import_parquet('c', '$PGC_WORKDIR/sc_src.parquet');
COMMIT;" >/dev/null
check "premise: import_parquet loaded 100 rows into columnar" "$(q "SELECT count(*) FROM c WHERE id BETWEEN 8001 AND 8100;")" "100"
check "on columnar, rows loaded by import_parquet carry the xmin of the transaction that called it, as heap's INSERT rows do" \
	"$(q "SELECT string_agg(DISTINCT xmin::text, ',') FROM c WHERE id BETWEEN 8001 AND 8100;")" \
	"$(q "SELECT string_agg(DISTINCT xmin::text, ',') FROM h WHERE id BETWEEN 8001 AND 8100;")"

# --- import_arrow: the same, from an Arrow IPC file
psql_run "SELECT pgcolumnar.export_arrow('sc_src', '$PGC_WORKDIR/sc_src.arrow');" >/dev/null
psql_run "CREATE TABLE ca (id int, v int) USING pgcolumnar;" >/dev/null
psql_run "BEGIN;
INSERT INTO h SELECT g + 2000, g FROM generate_series(8001, 8100) g;
SELECT pgcolumnar.import_arrow('ca', '$PGC_WORKDIR/sc_src.arrow');
COMMIT;" >/dev/null
check "premise: import_arrow loaded 100 rows into columnar" "$(q "SELECT count(*) FROM ca;")" "100"
check "on columnar, rows loaded by import_arrow carry the xmin of the transaction that called it, as heap's INSERT rows do" \
	"$(q "SELECT string_agg(DISTINCT xmin::text, ',') FROM ca;")" \
	"$(q "SELECT string_agg(DISTINCT xmin::text, ',') FROM h WHERE id BETWEEN 10001 AND 10100;")"

# --- parallel_copy with dedup (#403): the same commit-on-its-own rule, and a repeat
# load of the same file is skipped, so it changes no row's xmin
seq 1 2000 | awk '{print $1","$1}' > "$PGC_WORKDIR/sc_pd.csv"
psql_run "CREATE TABLE cd (id int, v int) USING pgcolumnar;" >/dev/null
pdout="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt 2>&1 <<SQL
BEGIN;
SELECT txid_current();
SELECT pgcolumnar.parallel_copy('cd', '$PGC_WORKDIR/sc_pd.csv', 4, true, 'csv');
ROLLBACK;
SQL
)"
pdcaller="$(sed -n 1p <<<"$pdout")"
pdbefore="$(q "SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM cd;")"
psql_run "SELECT pgcolumnar.parallel_copy('cd', '$PGC_WORKDIR/sc_pd.csv', 4, true, 'csv');" >/dev/null 2>&1
check "premise: parallel_copy with dedup loaded 2000 rows through more than one worker transaction, and the caller aborted" \
	"$(q "SELECT count(*) FROM cd;")|$(q "SELECT count(DISTINCT xmin::text) > 1 FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('cd');")|$(q "SELECT pg_xact_status('$pdcaller'::xid8);")" "2000|t|aborted"
check "on columnar, rows loaded by parallel_copy with dedup carry the xmins of committed worker transactions, never the aborted caller's" \
	"$(q "SELECT bool_and(pg_xact_status(xmin::text::xid8) = 'committed') || '|' || bool_or(xmin::text = '$pdcaller') FROM cd;")" "true|false"
check "on columnar, a repeat parallel_copy with dedup of the same file changes no row's xmin" \
	"$(q "SELECT count(*) || '|' || md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM cd;")" "2000|$pdbefore"

# --- statements that do not rewrite the rows leave xmin alone ------------------------
d0="$(q "${XS//@/c}")"
psql_run "SELECT pgcolumnar.set_options('c', compression => 'lz4'); ALTER TABLE c RENAME COLUMN v TO w; ALTER TABLE c RENAME COLUMN w TO v;"
# the catalog itself rewritten: heap's VACUUM FULL keeps a tuple's xmin, and so must
# the group rows the xmin comes from (#2101 plan, (c))
psql_run "VACUUM FULL pgcolumnar.row_group;"
# the digest's length rides along, so two failed reads cannot compare equal
check "on columnar, set_options, RENAME COLUMN and a VACUUM FULL of pgcolumnar.row_group leave every row's xmin as it was" \
	"$(q "${XS//@/c}")|${#d0}" "$d0|32"

# --- A1: the group lookup uses the scan's snapshot. A REPEATABLE READ reader that
# began before another session's compact_rewrite keeps reading the xmin it read first.
psql_run "DELETE FROM h WHERE id = 3; DELETE FROM c WHERE id = 3;"
o="$PGC_WORKDIR/sc_rr_other.out"
other="env PATH='$PGC_BINDIR:$PATH' psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $PGC_DB -X -qAt -c \"SELECT pgcolumnar.compact_rewrite('c', 0.0)\" > $o 2>&1"
rr="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt 2>&1 <<SQL
BEGIN ISOLATION LEVEL REPEATABLE READ;
${XS//@/c}
\! $other
${XS//@/c}
COMMIT;
SQL
)"
check "premise: another session's compact_rewrite rewrote groups of c while the reader's transaction was open" \
	"$(sed -E 's/^[1-9][0-9]*$/rewrote/' "$o" | tail -1)" "rewrote"
d1="$(sed -n 1p <<<"$rr")"; d2="$(sed -n 2p <<<"$rr")"
check "on columnar, a REPEATABLE READ reader reads the same xmin before and after another session's compact_rewrite commits" \
	"$([ "$d1" = "$d2" ] && [ ${#d1} = 32 ] && echo same || echo "$d1|$d2")" "same"
# The same through a cursor opened before the rewrite, in the same transaction: #2346
# refuses the rewrite there, and the value read again is unchanged.
cur="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt -v VERBOSITY=sqlstate 2>&1 <<'SQL'
BEGIN;
DECLARE x CURSOR FOR SELECT id, xmin FROM c WHERE id = 10;
FETCH 1 FROM x;
SAVEPOINT p;
SELECT pgcolumnar.compact_rewrite('c', 0.0);
ROLLBACK TO p;
SELECT id || '|' || xmin FROM c WHERE id = 10;
COMMIT;
SQL
)"
check "on columnar, with a cursor open in the transaction, compact_rewrite is refused (55006) and the row's xmin read again is unchanged" \
	"$(grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$cur" | head -1 | cut -c9-)|$(grep -E '^10\|' <<<"$cur" | sort -u | wc -l)|$(grep -cE '^10\|' <<<"$cur")" "55006|1|2"

# --- a rewrite that merges groups from several transactions: the merged group's rows
# report its newest source (source_xmin), never an older one (#2101 plan, (a))
psql_run "CREATE TABLE mh (id int) USING heap; CREATE TABLE mc (id int) USING pgcolumnar;" >/dev/null
for i in 1 2 3; do psql_run "BEGIN; INSERT INTO mh VALUES ($i); INSERT INTO mc VALUES ($i); COMMIT;" >/dev/null; done
check "premise: recluster merges mc's three groups, each from its own transaction, into one" \
	"$(q "SELECT pgcolumnar.recluster('mc', 'id');")|$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('mc');")" "3|1"
check "on columnar, after recluster merged three transactions' groups, every row reports the newest of their xmins" \
	"$(q "SELECT string_agg(DISTINCT xmin::text, ',') FROM mc;")" "$(q "SELECT xmin FROM mh WHERE id = 3;")"

# --- A4: xmax after a row lock (#2095, section 6a). heap_update gives the new version
# the old version's xmax when a locker remains, so upsert reads xmax <> 0 for an updated
# row, and FOR UPDATE then UPDATE shows the locker's xid. A scan of a locked row shows 0
# here: columnar keeps no xmax per row (documented in docs/limitations.md).
psql_run "CREATE TABLE su (id int PRIMARY KEY, v int) USING pgcolumnar; INSERT INTO su VALUES (1, 1);
	CREATE TABLE suh (id int PRIMARY KEY, v int); INSERT INTO suh VALUES (1, 1);" >/dev/null
# lastrow SQL -> the last line psql prints for a script, or the first SQLSTATE it raised
lastrow() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)"
	if grep -q '^ERROR:' <<<"$out"; then grep -oE '^ERROR:  [0-9A-Z]{5}' <<<"$out" | head -1 | cut -c9-
	else grep -v '^$' <<<"$out" | tail -1; fi
}
# xmax_pair SQL-WITH-%s -> "heap=<suh's answer> columnar=<su's answer>"
xmax_pair() { echo "heap=$(lastrow "${1//%s/suh}") columnar=$(lastrow "${1//%s/su}")"; }
check "on columnar, ON CONFLICT DO UPDATE RETURNING (xmax = 0) gives heap's answer: false for the updated row, true for the inserted row" \
	"$(xmax_pair "WITH r AS (INSERT INTO %s VALUES (1, 2), (5, 5) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, (xmax = 0) AS ins) SELECT string_agg(id || ':' || ins, ',' ORDER BY id) FROM r;")" "heap=1:false,5:true columnar=1:false,5:true"
check "on columnar, FOR UPDATE then UPDATE of the row in one transaction returns this transaction's xid as the new version's xmax, as on heap" \
	"$(xmax_pair "BEGIN; SELECT id FROM %s WHERE id = 1 FOR UPDATE; WITH r AS (UPDATE %s SET v = 7 WHERE id = 1 RETURNING xmax) SELECT (xmax = pg_current_xact_id()::xid)::text FROM r; COMMIT;")" "heap=true columnar=true"
check "on columnar, a plain UPDATE returns xmax 0 for the new version, as on heap" \
	"$(xmax_pair "WITH r AS (UPDATE %s SET v = 8 WHERE id = 1 RETURNING xmax) SELECT xmax FROM r;")" "heap=0 columnar=0"
check "documented: in the transaction that locked it FOR UPDATE, a columnar row reads xmax 0, where heap reads the locker's xid" \
	"$(xmax_pair "BEGIN; SELECT id FROM %s WHERE id = 1 FOR UPDATE; SELECT (xmax = pg_current_xact_id()::xid)::text FROM %s WHERE id = 1; COMMIT;")" "heap=true columnar=false"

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

# --- every rewrite verb, as docs/limitations.md lists it (#2101). Three single-
# statement transactions of 300 rows each, under a 1000-row limit, so the groups
# are small enough for merge_small_groups to merge. A full rewrite gives every row
# the rewriter's xmin; a merge gives every row the newest xmin among the rows it
# merged; compact_rewrite rewrites each group alone, so each row keeps its own.
# Output is captured whole and read afterwards: a `| head -1` on psql's output
# would kill psql with SIGPIPE before its COMMIT, and the verb would roll back.
# Each verb runs in a transaction that records its own id first; VACUUM FULL
# cannot run in one, so its rewriter is a committed transaction between two
# txid_current() calls. The window is read as a SET: another session can commit
# inside it (CI's cluster tests share one server), and taking its first committed
# xid read that session's as the rewriter (#2401). "rewriter" holds when every row
# carries one xmin and it is one of the window's committed transactions. A third
# argument, before or after, commits another transaction inside the window on that
# side of the verb, so the arms hold the set reading whichever order the other
# session takes: the first committed xid fails "before", the last fails "after".
# The last field counts the window's committed transactions.
verb_case() {	# verb_case TABLE VERBSQL [before|after] -> "rewrote:<t|f>|<rewriter|newest|own|other:...>|win:N"
	local t=$1 sql=$2 interlope=${3:-} rw before src out nwin=1
	psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t (id int, k int) USING pgcolumnar;
	  CREATE INDEX ${t}_id ON $t (id);
	  SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);" >/dev/null
	for i in 0 1 2; do psql_run "INSERT INTO $t SELECT g, g % 7 FROM generate_series($i * 300 + 1, $i * 300 + 300) g;" >/dev/null; done
	# compact_rewrite rewrites only groups with deleted rows; merge_small_groups
	# merges only groups without them, so the delete is compact_rewrite's alone
	case "$sql" in *compact_rewrite*) psql_run "DELETE FROM $t WHERE id % 10 = 0;" >/dev/null ;; esac
	before="$(q "SELECT string_agg(group_number::text, ',' ORDER BY group_number) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$t');")"
	src="$(q "SELECT max(xmin::text::bigint) FROM $t;")"
	own="$(q "SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM $t;")"
	case "$sql" in
	VACUUM*)
		local x0 x1
		x0="$(q "SELECT txid_current();")"
		[ "$interlope" = before ] && q "SELECT txid_current();" >/dev/null
		psql_run "${sql//@/$t};" >/dev/null
		[ "$interlope" = after ] && q "SELECT txid_current();" >/dev/null
		x1="$(q "SELECT txid_current();")"
		rw="$(q "SELECT string_agg(x::text, ',' ORDER BY x) FROM generate_series($x0 + 1, $x1 - 1) x WHERE pg_xact_status(x::text::xid8) = 'committed';")"
		nwin="$(awk -F, '{ print ($0 == "" ? 0 : NF) }' <<<"$rw")" ;;
	*)
		out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt \
			-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<SQL
BEGIN;
SELECT txid_current();
${sql//@/$t};
COMMIT;
SQL
)"
		rw="$(sed -n 1p <<<"$out")"
		if grep -q '^ERROR' <<<"$out"; then
			printf 'rewrote:error:%s|error\n' "$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1)"
			return
		fi ;;
	esac
	out="$(q "SELECT CASE WHEN string_agg(group_number::text, ',' ORDER BY group_number) <> '$before' THEN 't' ELSE 'f' END FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$t');")"
	printf 'rewrote:%s|%s|win:%s\n' "$out" "$(q "SELECT CASE
	  WHEN md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) = '$own' THEN 'own'
	  WHEN count(DISTINCT xmin::text) = 1 AND min(xmin::text) = ANY (string_to_array('$rw', ',')) THEN 'rewriter'
	  WHEN count(DISTINCT xmin::text) = 1 AND min(xmin::text) = '$src' THEN 'newest'
	  ELSE 'other:' || string_agg(DISTINCT xmin::text, ',') END FROM $t;")" "$nwin"
}
for vc in "pgcolumnar.vacuum|SELECT pgcolumnar.vacuum('@')|rewriter|the rewriting transaction's xmin" \
          "vacuum_sorted|SELECT pgcolumnar.vacuum_sorted('@', 'k')|rewriter|the rewriting transaction's xmin" \
          "cluster|SELECT pgcolumnar.cluster('@', 'k')|rewriter|the rewriting transaction's xmin" \
          "cluster_hilbert|SELECT pgcolumnar.cluster_hilbert('@', 'k', 'id')|rewriter|the rewriting transaction's xmin" \
          "CLUSTER|CLUSTER @ USING @_id|rewriter|the rewriting transaction's xmin" \
          "VACUUM FULL|VACUUM FULL @|rewriter|the rewriting transaction's xmin" \
          "recluster|SELECT pgcolumnar.recluster('@', 'k')|newest|the newest xmin among the rows merged into its group" \
          "recluster_hilbert|SELECT pgcolumnar.recluster_hilbert('@', 'k', 'id')|newest|the newest xmin among the rows merged into its group" \
          "merge_small_groups|SELECT pgcolumnar.merge_small_groups('@')|newest|the newest xmin among the rows merged into its group" \
          "compact_rewrite|SELECT pgcolumnar.compact_rewrite('@', 0.0)|own|its own xmin, its group rewritten alone"; do
	IFS='|' read -r vname vsql vwant vwhat <<<"$vc"
	vt="vm_$(echo "$vname" | tr 'A-Z .' 'a-z__')"
	got="$(verb_case "$vt" "$vsql")"
	check "premise: $vname rewrote the row groups of its table" "${got%%|*}" "rewrote:t"
	check "on columnar, after $vname, every row reports $vwhat" "$(cut -d'|' -f2 <<<"$got")" "$vwant"
done
# VACUUM FULL with another transaction committed inside its window, as a busy
# server gives it, once before the verb and once after: each window then holds two
# committed transactions, and the arms read the rewriter from the set, not the
# window's first or last (#2401).
for side in before after; do
	got="$(verb_case "vm_vacuum_full_busy_$side" "VACUUM FULL @" "$side")"
	check "premise: VACUUM FULL with another transaction committed $side it in its window rewrote the row groups of its table" "${got%%|*}" "rewrote:t"
	check "premise: that VACUUM FULL's txid window, another transaction committed $side it, holds at least two committed transactions" \
		"$([ "${got##*win:}" -ge 2 ] 2>/dev/null && echo yes || echo "no: ${got##*|}")" "yes"
	check "on columnar, after VACUUM FULL with another transaction committed $side it in its window, every row reports the rewriting transaction's xmin" \
		"$(cut -d'|' -f2 <<<"$got")" "rewriter"
done

# --- B1 (OffgridwithJD, review of #2354): RETURNING xmin from INSERT and UPDATE,
# the path an ORM takes to read back an xmin concurrency token (Npgsql's EF Core
# provider). One session per table, so a columnar error cannot abort heap's
# statements. The oracle is the property heap shows in the premise: at the top the
# value is txid_current(), in a savepoint it is another id, and each is the xmin the
# row has afterwards. Output is captured whole, then split (no `| head`).
sess() {	# sess <<SQL -> psql -qAt output of one session, stderr included
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -qAt 2>&1
}
ret_case() {	# ret_case TABLE ID -> "top:<..>|sp:<..>|upd:<..>|spupd:<..>" as properties
	local t=$1 id=$2 out tx r1 r2 r3 r4 a1 a2
	out="$(sess <<SQL
BEGIN;
SELECT txid_current();
INSERT INTO $t VALUES ($id, 1) RETURNING xmin || '|' || xmax;
UPDATE $t SET v = 2 WHERE id = $id RETURNING xmin;
SAVEPOINT s;
INSERT INTO $t VALUES ($id + 1, 1) RETURNING xmin || '|' || xmax;
UPDATE $t SET v = 3 WHERE id = $id + 1 RETURNING xmin;
RELEASE s;
COMMIT;
SQL
)"
	tx="$(sed -n 1p <<<"$out")"; r1="$(sed -n 2p <<<"$out")"; r2="$(sed -n 3p <<<"$out")"
	r3="$(sed -n 4p <<<"$out")"; r4="$(sed -n 5p <<<"$out")"
	a1="$(q "SELECT xmin FROM $t WHERE id = $id;")"; a2="$(q "SELECT xmin FROM $t WHERE id = $id + 1;")"
	printf 'insert:%s|update:%s|sp-insert:%s|sp-update:%s\n' \
		"$([ -n "$tx" ] && [ "$r1" = "$tx|0" ] && echo ok || echo "[$r1] for txid [$tx]")" \
		"$([ -n "$tx" ] && [ "$r2" = "$tx" ] && [ "$r2" = "$a1" ] && echo ok || echo "[$r2] for txid [$tx], row [$a1]")" \
		"$([ -n "$r3" ] && [ "${r3%%|*}" != "$tx" ] && [ "${r3#*|}" = "0" ] && echo ok || echo "[$r3] for txid [$tx]")" \
		"$([ -n "$r4" ] && [ "$r4" = "${r3%%|*}" ] && [ "$r4" = "$a2" ] && echo ok || echo "[$r4], insert [${r3%%|*}], row [$a2]")"
}
RET_OK="insert:ok|update:ok|sp-insert:ok|sp-update:ok"
check "premise: on heap, INSERT and UPDATE ... RETURNING xmin give the writer's id, a savepoint's own id inside one, and the row's xmin afterwards" \
	"$(ret_case h 9101)" "$RET_OK"
check "on columnar, INSERT and UPDATE ... RETURNING xmin give the writer's id, a savepoint's own id inside one, and the row's xmin afterwards, as on heap" \
	"$(ret_case c 9101)" "$RET_OK"

# --- B2: an AFTER ROW trigger whose first read of the table is the xmin of the row
# its statement just wrote. The read flushes the statement's buffer under the
# current command, which the reading query's snapshot does not see, so the group
# must be found among this transaction's own. One transaction per insert; the
# oracle, as for B1, is the inserting transaction's id and the row's later xmin.
psql_run "CREATE TABLE tg_log (t text, id int, x text);
CREATE TABLE tg_h (id int, v int) USING heap;
CREATE TABLE tg_c (id int, v int) USING pgcolumnar;
CREATE FUNCTION tg_f() RETURNS trigger LANGUAGE plpgsql AS \$\$
DECLARE x text;
BEGIN
  EXECUTE format('SELECT string_agg(xmin::text, '','') FROM %I WHERE id = \$1', TG_TABLE_NAME) INTO x USING NEW.id;
  INSERT INTO tg_log VALUES (TG_TABLE_NAME, NEW.id, x);
  RETURN NEW;
END \$\$;
CREATE TRIGGER tg_a AFTER INSERT ON tg_h FOR EACH ROW EXECUTE FUNCTION tg_f();
CREATE TRIGGER tg_a AFTER INSERT ON tg_c FOR EACH ROW EXECUTE FUNCTION tg_f();" >/dev/null
trig_case() {	# trig_case TABLE ID SETTING -> "logged=txid=row" or what differed
	local t=$1 id=$2 set=$3 out tx lg row
	out="$(sess <<SQL
BEGIN;
$set
SELECT txid_current();
INSERT INTO $t VALUES ($id, 1);
COMMIT;
SQL
)"
	tx="$(sed -n 1p <<<"$out")"
	lg="$(q "SELECT x FROM tg_log WHERE t = '$t' AND id = $id;")"; row="$(q "SELECT xmin FROM $t WHERE id = $id;")"
	if [ -n "$tx" ] && [ "$lg" = "$tx" ] && [ "$row" = "$tx" ]; then echo "logged=txid=row"
	else echo "logged [$lg], txid [$tx], row [$row]: $(grep -m1 ERROR <<<"$out")"; fi
}
NOCS="SET LOCAL pgcolumnar.enable_custom_scan = off;"
check "premise: the trigger's read of tg_c is a Custom Scan by default and a Seq Scan with the custom scan off" \
	"$(q "EXPLAIN (COSTS OFF) SELECT xmin FROM tg_c WHERE id = 1;" | grep -c 'Custom Scan')|$(sess <<'SQL' | grep -c 'Seq Scan on tg_c'
SET pgcolumnar.enable_custom_scan = off;
EXPLAIN (COSTS OFF) SELECT xmin FROM tg_c WHERE id = 1;
SQL
)" "1|1"
check "premise: on heap, an AFTER ROW trigger's first read of xmin gives the inserting transaction's id, the row's xmin afterwards" \
	"$(trig_case tg_h 1 '')|$(trig_case tg_h 2 "$NOCS")" "logged=txid=row|logged=txid=row"
check "on columnar, through the custom scan, an AFTER ROW trigger's first read of xmin for the row its statement wrote gives the inserting transaction's id, as on heap" \
	"$(trig_case tg_c 1 '')" "logged=txid=row"
check "on columnar, through a Seq Scan, an AFTER ROW trigger's first read of xmin for the row its statement wrote gives the inserting transaction's id, as on heap" \
	"$(trig_case tg_c 2 "$NOCS")" "logged=txid=row"

# The same read through an Index Scan (OffgridwithJD, review of #2354): the index
# fetch returns the row from the statement's write buffer, which no group holds
# yet. The trigger looks its row up by primary key, the usual audit shape, with
# the other scans off. In "exc" mode it reads inside an EXCEPTION block, whose own
# subtransaction is not the writer: the answer must stay the inserting
# transaction's id, which rules out answering the reader's id.
psql_run "CREATE TABLE ix_h (id int PRIMARY KEY, v int) USING heap;
CREATE TABLE ix_c (id int PRIMARY KEY, v int) USING pgcolumnar;
INSERT INTO ix_h SELECT g, g FROM generate_series(1, 100) g;
INSERT INTO ix_c SELECT g, g FROM generate_series(1, 100) g;
CREATE FUNCTION ix_f() RETURNS trigger LANGUAGE plpgsql AS \$\$
DECLARE x text;
BEGIN
  SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
  SET LOCAL pgcolumnar.enable_custom_scan = off;
  IF current_setting('sc.ix_mode', true) = 'exc' THEN
    BEGIN
      EXECUTE format('SELECT xmin::text FROM %I WHERE id = \$1', TG_TABLE_NAME) INTO x USING NEW.id;
    EXCEPTION WHEN others THEN
      x := SQLSTATE;
    END;
  ELSE
    EXECUTE format('SELECT xmin::text FROM %I WHERE id = \$1', TG_TABLE_NAME) INTO x USING NEW.id;
  END IF;
  INSERT INTO tg_log VALUES (TG_TABLE_NAME, NEW.id, x);
  RETURN NEW;
END \$\$;
CREATE TRIGGER ix_a AFTER INSERT ON ix_h FOR EACH ROW EXECUTE FUNCTION ix_f();
CREATE TRIGGER ix_a AFTER INSERT ON ix_c FOR EACH ROW EXECUTE FUNCTION ix_f();
CREATE TRIGGER ix_u AFTER UPDATE ON ix_h FOR EACH ROW EXECUTE FUNCTION ix_f();
CREATE TRIGGER ix_u AFTER UPDATE ON ix_c FOR EACH ROW EXECUTE FUNCTION ix_f();" >/dev/null
IXOFF="SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off;"
check "premise: with the other scans off, as the trigger sets them, its read of ix_c is an Index Scan on the primary key" \
	"$(sess <<SQL | grep -c 'Index Scan using ix_c_pkey on ix_c'
BEGIN; $IXOFF
EXPLAIN (COSTS OFF) SELECT xmin FROM ix_c WHERE id = 1;
COMMIT;
SQL
)" "1"
check "premise: on heap, an AFTER ROW trigger's first read of xmin through an Index Scan gives the inserting transaction's id, inside an EXCEPTION block too" \
	"$(trig_case ix_h 1001 '')|$(trig_case ix_h 1002 "SET LOCAL sc.ix_mode = 'exc';")" "logged=txid=row|logged=txid=row"
check "on columnar, through an Index Scan, an AFTER ROW trigger's first read of xmin for the row its statement wrote gives the inserting transaction's id, as on heap" \
	"$(trig_case ix_c 1001 '')" "logged=txid=row"
check "on columnar, through an Index Scan inside an EXCEPTION block, that read gives the inserting transaction's id, not the block's own, as on heap" \
	"$(trig_case ix_c 1002 "SET LOCAL sc.ix_mode = 'exc';")" "logged=txid=row"

# The cases above assign the transaction's id before the insert (txid_current()),
# which hid a row buffered before its writer had an id. Here nothing does: the
# first row of a savepoint, whose id must be the savepoint's own, a COPY row, and
# the new version of an UPDATE (an AFTER UPDATE trigger, same function).
# The oracle is the row's later xmin, and for the savepoint that it is not the
# top transaction's id.
first_case() {	# first_case TABLE ID sp|copy|upd -> "logged=row, not top" / "logged=row=top" or what differed
	local t=$1 id=$2 how=$3 out tx lg row body
	if [ "$how" = sp ]; then body="SAVEPOINT s;
INSERT INTO $t VALUES ($id, 1);
RELEASE s;"
	elif [ "$how" = copy ]; then body="COPY $t FROM STDIN;
$id	1
\\."
	else body="UPDATE $t SET v = -1 WHERE id = $id;"; fi
	out="$(sess <<SQL
BEGIN;
$body
SELECT txid_current();
COMMIT;
SQL
)"
	tx="$(grep -E '^[0-9]+$' <<<"$out" | tail -1)"
	lg="$(q "SELECT x FROM tg_log WHERE t = '$t' AND id = $id;")"; row="$(q "SELECT xmin FROM $t WHERE id = $id;")"
	if [ "$how" = sp ] && [ -n "$lg" ] && [ "$lg" = "$row" ] && [ "$lg" != "$tx" ]; then echo "logged=row, not top"
	elif [ "$how" != sp ] && [ -n "$tx" ] && [ "$lg" = "$tx" ] && [ "$row" = "$tx" ]; then echo "logged=row=top"
	else echo "logged [$lg], top [$tx], row [$row]: $(grep -m1 ERROR <<<"$out")"; fi
}
check "premise: on heap, the trigger's Index Scan read of the first row of a savepoint gives the savepoint's id, and of a COPY row and an UPDATE's new version the transaction's, each the row's later xmin" \
	"$(first_case ix_h 1003 sp)|$(first_case ix_h 1004 copy)|$(first_case ix_h 7 upd)" "logged=row, not top|logged=row=top|logged=row=top"
check "on columnar, the trigger's Index Scan read of the first row a savepoint wrote, before it had an id, gives the savepoint's id, the row's later xmin, as on heap" \
	"$(first_case ix_c 1003 sp)" "logged=row, not top"
check "on columnar, the trigger's Index Scan read of a row COPY wrote, before the transaction had an id, gives the transaction's id, the row's later xmin, as on heap" \
	"$(first_case ix_c 1004 copy)" "logged=row=top"
check "on columnar, an AFTER UPDATE trigger's Index Scan read of the new version, before the transaction had an id, gives the transaction's id, the row's later xmin, as on heap" \
	"$(first_case ix_c 7 upd)" "logged=row=top"

# --- B4 (OffgridwithJD, #2354): a trigger's EXCEPTION block that counts the
# table flushes the writer's buffer under the block, keeping it (#1360). The
# group's catalog row is then the block's, and without the writer's id stamped
# on it xmin read the block's id: for good when the block committed, and an
# aborted subtransaction's id when it rolled back. Heap gives the writer's id.
psql_run "CREATE TABLE kp_log (t text, id int, tag text, x text);
CREATE TABLE kp_h (id int PRIMARY KEY, v int) USING heap;
CREATE TABLE kp_c (id int PRIMARY KEY, v int) USING pgcolumnar;
CREATE FUNCTION kp_f() RETURNS trigger LANGUAGE plpgsql AS \$f\$
DECLARE n bigint; x text;
BEGIN
  BEGIN
    EXECUTE format('SELECT count(*) FROM %I', TG_TABLE_NAME) INTO n;
    EXECUTE format('SELECT xmin::text FROM %I WHERE id = \$1', TG_TABLE_NAME) INTO x USING NEW.id;
    INSERT INTO kp_log VALUES (TG_TABLE_NAME, NEW.id, 'in block', x);
    IF NEW.v < 0 THEN RAISE EXCEPTION 'undo'; END IF;
  EXCEPTION WHEN raise_exception THEN
    INSERT INTO kp_log VALUES (TG_TABLE_NAME, NEW.id, 'in rolled-back block', x);
  END;
  RETURN NEW;
END \$f\$;
CREATE TRIGGER kp AFTER INSERT ON kp_h FOR EACH ROW EXECUTE FUNCTION kp_f();
CREATE TRIGGER kp AFTER INSERT ON kp_c FOR EACH ROW EXECUTE FUNCTION kp_f();" >/dev/null
kept_case() {	# kept_case TABLE ID V -> "TAG: read=ins, later=ins" or what differed
	local t=$1 id=$2 v=$3 out tx tag x row
	out="$(sess <<SQL
BEGIN;
INSERT INTO $t VALUES ($id, $v);
SELECT txid_current();
COMMIT;
SQL
)"
	tx="$(grep -E '^[0-9]+$' <<<"$out" | tail -1)"
	tag="$(q "SELECT tag FROM kp_log WHERE t = '$t' AND id = $id;")"; x="$(q "SELECT x FROM kp_log WHERE t = '$t' AND id = $id;")"
	row="$(q "SELECT xmin FROM $t WHERE id = $id;")"
	if [ -n "$tx" ] && [ "$x" = "$tx" ] && [ "$row" = "$tx" ]; then echo "$tag: read=ins, later=ins"
	else echo "$tag: inserting [$tx], read [$x], later [$row]: $(grep -m1 ERROR <<<"$out")"; fi
}
check "premise: on heap, a trigger's EXCEPTION block that counts the table and then reads the row's xmin gives the inserting transaction's id, in a block that commits and in one that rolls back, each the row's later xmin" \
	"$(kept_case kp_h 1 1)|$(kept_case kp_h 2 -1)" "in block: read=ins, later=ins|in rolled-back block: read=ins, later=ins"
check "on columnar, a trigger's EXCEPTION block that counts the table, flushing the writer's buffer under the block, and its read of the row's xmin gives the inserting transaction's id, not the block's, and so does the row's later xmin" \
	"$(kept_case kp_c 1 1)" "in block: read=ins, later=ins"
check "on columnar, the same read in an EXCEPTION block that then rolls back gives the inserting transaction's id, not the aborted block's, and so does the row's later xmin" \
	"$(kept_case kp_c 2 -1)" "in rolled-back block: read=ins, later=ins"
# B5 (OffgridwithJD, #2354): with the writer at the top level, the top
# transaction's id passes the arms above. A savepoint writer tells them apart:
# its id, read from a heap marker it writes just before the insert, is heap's.
psql_run "CREATE TABLE kp_mark (t text, id int);" >/dev/null
kept_sp_case() {	# kept_sp_case TABLE ID V -> "TAG: read=sp, later=sp, sp not top" or what differed
	local t=$1 id=$2 v=$3 out top sp tag x row
	out="$(sess <<SQL
BEGIN;
SAVEPOINT s;
INSERT INTO kp_mark VALUES ('$t', $id);
INSERT INTO $t VALUES ($id, $v);
RELEASE s;
SELECT txid_current();
COMMIT;
SQL
)"
	top="$(grep -E '^[0-9]+$' <<<"$out" | tail -1)"
	sp="$(q "SELECT xmin FROM kp_mark WHERE t = '$t' AND id = $id;")"
	tag="$(q "SELECT tag FROM kp_log WHERE t = '$t' AND id = $id;")"; x="$(q "SELECT x FROM kp_log WHERE t = '$t' AND id = $id;")"
	row="$(q "SELECT xmin FROM $t WHERE id = $id;")"
	if [ -n "$sp" ] && [ "$sp" != "$top" ] && [ "$x" = "$sp" ] && [ "$row" = "$sp" ]; then echo "$tag: read=sp, later=sp, sp not top"
	else echo "$tag: savepoint [$sp], top [$top], read [$x], later [$row]: $(grep -m1 ERROR <<<"$out")"; fi
}
check "premise: on heap, a savepoint writer's row read in a trigger's EXCEPTION block that counts the table gives the savepoint's id, not the top transaction's, in a block that commits and in one that rolls back, each the row's later xmin" \
	"$(kept_sp_case kp_h 3 1)|$(kept_sp_case kp_h 4 -1)" "in block: read=sp, later=sp, sp not top|in rolled-back block: read=sp, later=sp, sp not top"
check "on columnar, a savepoint writer's row read in a trigger's EXCEPTION block that counts the table, flushing the buffer under the block, gives the savepoint's id, not the top transaction's or the block's, and so does the row's later xmin" \
	"$(kept_sp_case kp_c 3 1)" "in block: read=sp, later=sp, sp not top"
check "on columnar, the same savepoint writer's row read in an EXCEPTION block that then rolls back gives the savepoint's id, not the top transaction's or the aborted block's, and so does the row's later xmin" \
	"$(kept_sp_case kp_c 4 -1)" "in rolled-back block: read=sp, later=sp, sp not top"
# S9 (#2362): with one savepoint, the outermost savepoint below the top
# transaction is the writer, so a stamp that walks up to it passes the arms
# above. Savepoint b inside savepoint a tells them apart: each writes a heap
# marker row, and heap gives b's id, not a's.
psql_run "CREATE TABLE kp_nmark (t text, id int, k text);" >/dev/null
kept_nest_case() {	# kept_nest_case TABLE ID V -> "TAG: read=b, later=b, b not a, a not top" or what differed
	local t=$1 id=$2 v=$3 out top a b tag x row
	out="$(sess <<SQL
BEGIN;
SAVEPOINT a;
INSERT INTO kp_nmark VALUES ('$t', $id, 'A');
SAVEPOINT b;
INSERT INTO kp_nmark VALUES ('$t', $id, 'B');
INSERT INTO $t VALUES ($id, $v);
RELEASE b;
RELEASE a;
SELECT txid_current();
COMMIT;
SQL
)"
	top="$(grep -E '^[0-9]+$' <<<"$out" | tail -1)"
	a="$(q "SELECT xmin FROM kp_nmark WHERE t = '$t' AND id = $id AND k = 'A';")"
	b="$(q "SELECT xmin FROM kp_nmark WHERE t = '$t' AND id = $id AND k = 'B';")"
	tag="$(q "SELECT tag FROM kp_log WHERE t = '$t' AND id = $id;")"; x="$(q "SELECT x FROM kp_log WHERE t = '$t' AND id = $id;")"
	row="$(q "SELECT xmin FROM $t WHERE id = $id;")"
	if [ -n "$a" ] && [ -n "$b" ] && [ -n "$top" ] && [ "$b" != "$a" ] && [ "$a" != "$top" ] && [ "$b" != "$top" ] \
		&& [ "$x" = "$b" ] && [ "$row" = "$b" ]; then echo "$tag: read=b, later=b, b not a, a not top"
	else echo "$tag: savepoint a [$a], savepoint b [$b], top [$top], read [$x], later [$row]: $(grep -m1 ERROR <<<"$out")"; fi
}
check "premise: on heap, the row of a writer in savepoint b inside savepoint a, read in a trigger's EXCEPTION block that counts the table, gives b's id, not a's or the top transaction's, and so does the row's later xmin" \
	"$(kept_nest_case kp_h 5 1)" "in block: read=b, later=b, b not a, a not top"
check "on columnar, the row of a writer in savepoint b inside savepoint a, read in a trigger's EXCEPTION block that counts the table, flushing the buffer under the block, gives b's id, not a's, the top transaction's or the block's, and so does the row's later xmin" \
	"$(kept_nest_case kp_c 5 1)" "in block: read=b, later=b, b not a, a not top"

# --- B3: the scans no other arm reads xmin through. pp_h and pp_c get the same rows
# from the same three transactions, so heap's id:xmin digest is the oracle.
psql_run "CREATE TABLE pp_h (id int, v int) USING heap; CREATE TABLE pp_c (id int, v int) USING pgcolumnar;" >/dev/null
for i in 0 1 2; do psql_run "BEGIN; INSERT INTO pp_h SELECT g, g FROM generate_series($i * 20000 + 1, $i * 20000 + 20000) g; INSERT INTO pp_c SELECT g, g FROM generate_series($i * 20000 + 1, $i * 20000 + 20000) g; COMMIT;" >/dev/null; done
psql_run "ANALYZE pp_h; ANALYZE pp_c;" >/dev/null
PAR="SET pgcolumnar.enable_custom_scan = off; SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0;"
DIG="SELECT md5(string_agg(id || ':' || xmin, ',' ORDER BY id)) FROM"
check "premise: the parallel read of pp_c is a Parallel Seq Scan" \
	"$(sess <<SQL | grep -c 'Parallel Seq Scan on pp_c'
$PAR
EXPLAIN (COSTS OFF) $DIG pp_c;
SQL
)" "1"
check "on columnar, a Parallel Seq Scan gives heap's id:xmin digest" \
	"$(sess <<SQL | tail -1
$PAR
$DIG pp_c;
SQL
)" "$(q "$DIG pp_h;")"
check "premise: TABLESAMPLE SYSTEM (100) on pp_c is a Sample Scan" \
	"$(q "EXPLAIN (COSTS OFF) $DIG pp_c TABLESAMPLE SYSTEM (100);" | grep -c 'Sample Scan on pp_c')" "1"
check "on columnar, TABLESAMPLE SYSTEM (100) gives heap's id:xmin digest" \
	"$(q "$DIG pp_c TABLESAMPLE SYSTEM (100);")" "$(q "$DIG pp_h;")"
dout="$(sess <<'SQL'
BEGIN;
SELECT txid_current();
DELETE FROM pp_h WHERE id = 7 RETURNING xmin || '|' || xmax;
DELETE FROM pp_c WHERE id = 7 RETURNING xmin || '|' || xmax;
COMMIT;
SQL
)"
dx="$(sed -n 1p <<<"$dout")"; dh="$(sed -n 2p <<<"$dout")"; dc="$(sed -n 3p <<<"$dout")"
check "premise: on heap, DELETE ... RETURNING xmax gives the deleting transaction's id" "${dh#*|}" "$dx"
check "on columnar, DELETE ... RETURNING xmin gives heap's value, and xmax 0 where heap gives the deleter's id" \
	"$dc" "${dh%%|*}|0"

check_num "no backend was terminated by a signal while reading system columns" \
	"$(grep -c 'terminated by signal' "$PGC_LOGFILE")" "0"

pgc_summary
