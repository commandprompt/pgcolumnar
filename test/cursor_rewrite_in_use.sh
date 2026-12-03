#!/usr/bin/env bash
#
# pgColumnar: a verb that moves or retires row groups refuses a table that an
# open cursor of the same session still reads (#2319).
#
# The online rewrites (compact_rewrite, recluster, recluster_hilbert,
# merge_small_groups) and expire retire row groups by deleting their catalog
# rows in the current transaction. Heap MVCC keeps those rows readable to other
# sessions' older snapshots, but not to an older snapshot of the SAME
# transaction: the by-row-number read paths read the catalog with curcid moved
# up to the current command (PgColumnarCatalogSnapshot), so they see the
# retirement. A cursor opened before the verb then read through its index wrong:
# an Index Scan or Index Only Scan returned 2726 of 3000 rows after
# compact_rewrite, and a Bitmap Heap Scan returned one row 218 times. No error.
#
# The whole-table rewrites (vacuum, vacuum_sorted, cluster, cluster_hilbert)
# failed differently: a Seq Scan cursor read on after the rewrite and died with
# XX001 "columnar row group 2 of relation ... has no column chunks". With an
# index on the table core's REINDEX refused afterwards with 55006, naming the
# index, after the rewrite had run.
#
# PostgreSQL refuses CLUSTER, VACUUM FULL and TRUNCATE on a table an open cursor
# of the session still reads, with 55006 (CheckTableNotInUse). Each verb now
# refuses the same way, before it changes anything, naming the table. After
# CLOSE the same verb runs in the same transaction, which shows the refusal is
# about the open cursor and not about the transaction.
#
# Each refusal arm is one verb with a cursor of one plan shape (Index Scan,
# Index Only Scan, Bitmap Heap Scan, Seq Scan), with a premise that the cursor's
# plan has that shape, and an arm per verb that it runs and moves or drops rows
# when no cursor is open: the refusal is not mistaken for a verb with nothing to
# do, and a refusal that fired whatever the cursor would redden it.
#
# Twin: test/pytest/test_cursor_rewrite_in_use.py, every check by this name.
#
# Usage:  test/cursor_rewrite_in_use.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	echo "${_n:-0}"
}
crashes_before="$(crashes)"

# steps STEP... -> every step's output on one connection, each step its own
# simple query, lines joined by spaces. A step that fails prints
# "ERROR:<sqlstate>" and the later steps still run (no ON_ERROR_STOP).
steps() {
	local args=() s
	for s in "$@"; do args+=(-c "$s"); done
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -q -At -v VERBOSITY=sqlstate "${args[@]}" 2>&1 \
		| sed 's/^ERROR: */ERROR:/' | tr '\n' ' ' | sed 's/ *$//'
}

# message_of STEP... -> the first ERROR line's message text, or "none"
message_of() {
	local args=() s out
	for s in "$@"; do args+=(-c "$s"); done
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -q -At -v VERBOSITY=terse "${args[@]}" 2>&1)
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *//p' <<<"$out" | head -1 ;;
		*) echo none ;;
	esac
}

check "premise: steps reports a clean step" "$(steps 'SELECT 1')" "1"
check "premise: steps reports a failed step's SQLSTATE and runs the next" \
	"$(steps 'SELECT 1/0' 'SELECT 2')" "ERROR:22012 2"

# t: 8 groups of 500 rows, every fourth row deleted, 3000 live rows summing to
# 6000000, so compact_rewrite (0.2) rewrites every group. m: the same rows with
# no delete, so merge_small_groups (min_fill 1.0) merges them. e: half the
# groups past a one-day retention, so expire drops 4 of 8.
build_t() {
	psql_run "DROP TABLE IF EXISTS t;
	          CREATE TABLE t (id int, v int) USING pgcolumnar;
	          SELECT pgcolumnar.set_options('t', stripe_row_limit => 1000, chunk_group_row_limit => 500);"
	for b in 0 1 2 3 4 5 6 7; do
		psql_run "INSERT INTO t SELECT g, (g * 7919) % 4000 FROM generate_series($((b * 500 + 1)), $((b * 500 + 500))) g;"
	done
	psql_run "CREATE INDEX t_id ON t (id); DELETE FROM t WHERE id % 4 = 0;"
}
build_m() {
	psql_run "DROP TABLE IF EXISTS m;
	          CREATE TABLE m (id int, v int) USING pgcolumnar;
	          SELECT pgcolumnar.set_options('m', stripe_row_limit => 1000, chunk_group_row_limit => 500);"
	for b in 0 1 2 3 4 5 6 7; do
		psql_run "INSERT INTO m SELECT g, (g * 7919) % 4000 FROM generate_series($((b * 500 + 1)), $((b * 500 + 500))) g;"
	done
	psql_run "CREATE INDEX m_id ON m (id);"
}
build_e() {
	psql_run "DROP TABLE IF EXISTS e;
	          CREATE TABLE e (id int, ts timestamptz) USING pgcolumnar;
	          SELECT pgcolumnar.set_options('e', stripe_row_limit => 1000, chunk_group_row_limit => 500,
	                                        ttl_column => 'ts', ttl_interval => '1 day');"
	for b in 0 1 2 3 4 5 6 7; do
		psql_run "INSERT INTO e SELECT g, now() - interval '$([ $b -lt 4 ] && echo 10 || echo 0) days'
		          FROM generate_series($((b * 500 + 1)), $((b * 500 + 500))) g;"
	done
	psql_run "CREATE INDEX e_id ON e (id);"
}

# The plan shapes. Each is a SET LOCAL list; the custom scan is off so the
# planner picks a core node.
plan_sets() {
	case "$1" in
		index)     echo "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off" ;;
		indexonly) echo "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off" ;;
		bitmap)    echo "SET LOCAL enable_seqscan = off; SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off" ;;
		seq)       echo "SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off" ;;
	esac
}
plan_node() {
	case "$1" in
		index) echo "Index Scan" ;; indexonly) echo "Index Only Scan" ;;
		bitmap) echo "Bitmap Heap Scan" ;; seq) echo "Seq Scan" ;;
	esac
}

# verb table: NAME|TABLE|CALL|LIVE_ROWS. LIVE_ROWS is what the cursor's snapshot holds.
VERBS=(
	"compact_rewrite|t|compact_rewrite('t', 0.2)|3000"
	"recluster|t|recluster('t', 'v')|3000"
	"recluster_hilbert|t|recluster_hilbert('t', 'v')|3000"
	"merge_small_groups|m|merge_small_groups('m', 1.0)|4000"
	"expire|e|expire('e')|4000"
	"vacuum|t|vacuum('t')|3000"
	"vacuum_sorted|t|vacuum_sorted('t', 'v')|3000"
	"cluster|t|cluster('t', 'v')|3000"
	"cluster_hilbert|t|cluster_hilbert('t', 'v')|3000"
)
build_for() { case "$1" in t) build_t ;; m) build_m ;; e) build_e ;; esac; }

for entry in "${VERBS[@]}"; do
	IFS='|' read -r name tbl call live <<<"$entry"

	# With no cursor open, the verb runs and moves or drops rows: row 1's ctid
	# changes (the online rewrites), the table gets a new storage id (the
	# whole-table rewrites, which keep row order and so can keep row 1's ctid),
	# or the table loses its expired rows (expire).
	build_for "$tbl"
	if [ "$name" = expire ]; then
		check "with no cursor open, pgcolumnar.$name runs and drops the expired rows" \
			"$(steps "SELECT pgcolumnar.$call > 0" "SELECT count(*) FROM $tbl")" "t 2000"
	elif [[ "$name" =~ ^(vacuum|vacuum_sorted|cluster|cluster_hilbert)$ ]]; then
		check "with no cursor open, pgcolumnar.$name runs and gives $tbl a new storage id" \
			"$(steps "CREATE TEMP TABLE b AS SELECT pgcolumnar.get_storage_id('$tbl') AS s0" \
			         "SELECT pgcolumnar.$call IS NOT NULL" \
			         "SELECT (SELECT s0 FROM b) <> pgcolumnar.get_storage_id('$tbl')")" "t t"
	else
		check "with no cursor open, pgcolumnar.$name runs and moves row 1" \
			"$(steps "CREATE TEMP TABLE b AS SELECT ctid AS t0 FROM $tbl WHERE id = 1" \
			         "SELECT pgcolumnar.$call IS NOT NULL" \
			         "SELECT (SELECT t0 FROM b) <> (SELECT ctid FROM $tbl WHERE id = 1)")" "t t"
	fi

	for plan in index indexonly bitmap seq; do
		sets="$(plan_sets "$plan")"
		node="$(plan_node "$plan")"
		build_for "$tbl"
		check "premise: for pgcolumnar.$name, the cursor over $tbl plans as $node" \
			"$(steps "BEGIN" "SET LOCAL pgcolumnar.enable_custom_scan = off; $sets" \
			         "EXPLAIN (COSTS OFF) SELECT id FROM $tbl WHERE id > 0" "ROLLBACK" \
			   | grep -oE '(Index Only Scan|Index Scan|Bitmap Heap Scan|Seq Scan)' | head -1)" "$node"

		check "pgcolumnar.$name refuses $tbl with 55006 while the session's $node cursor reads it" \
			"$(steps "BEGIN" "SET LOCAL pgcolumnar.enable_custom_scan = off; $sets" \
			         "DECLARE k CURSOR FOR SELECT id FROM $tbl WHERE id > 0" "FETCH 1 FROM k" \
			         "SELECT pgcolumnar.$call" "ROLLBACK")" "1 ERROR:55006"

		msg="$(message_of "BEGIN" "SET LOCAL pgcolumnar.enable_custom_scan = off; $sets" \
		                  "DECLARE k CURSOR FOR SELECT id FROM $tbl WHERE id > 0" "FETCH 1 FROM k" \
		                  "SELECT pgcolumnar.$call" "ROLLBACK")"
		case "$msg" in
			*"pgcolumnar table \"$tbl\" because it is being used by active queries in this session"*) why=table ;;
			*) why="other: $msg" ;;
		esac
		check "the refusal of pgcolumnar.$name under the session's $node cursor names the table, and the table keeps its rows" \
			"$why|$(q "SELECT count(*) FROM $tbl")" "table|$( [ "$tbl" = t ] && echo 3000 || echo 4000)"
	done

	# After CLOSE the verb runs in the same transaction, and the table keeps every
	# live row (expire drops the expired half).
	build_for "$tbl"
	want_after=$live
	[ "$name" = expire ] && want_after=2000
	check "after CLOSE, pgcolumnar.$name runs in the same transaction and keeps the live rows" \
		"$(steps "BEGIN" "SET LOCAL pgcolumnar.enable_custom_scan = off; $(plan_sets index)" \
		         "DECLARE k CURSOR FOR SELECT id FROM $tbl WHERE id > 0" "FETCH 1 FROM k" "CLOSE k" \
		         "SELECT pgcolumnar.$call IS NOT NULL" "SELECT count(*) FROM $tbl" "COMMIT")" "1 t $want_after"
done

check "no backend terminated by signal during the scenarios" "$(( $(crashes) - crashes_before ))" "0"

pgc_summary
