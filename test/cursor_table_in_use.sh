#!/usr/bin/env bash
#
# pgColumnar: an open cursor over a vectorized aggregate holds its table in use
# (#2317).
#
# PostgreSQL refuses TRUNCATE, ALTER TABLE ... ALTER COLUMN ... TYPE, CREATE
# INDEX and CLUSTER on a table that an open cursor of the same session still
# reads, with 55006 (CheckTableNotInUse). That check counts relcache
# references. The vectorized aggregate nodes have scanrelid 0, so core never
# opens their base relation, and their Begin callbacks closed the one reference
# they took before returning. An open cursor over such a node therefore did not
# count as a user of the table: TRUNCATE and ALTER TYPE ran under it, and the
# cursor then read the emptied or rewritten table (count(*) gave 0, where the
# snapshot at DECLARE holds 5000 rows). The nodes now keep the relation open
# until End, as a Seq Scan does.
#
# Each arm is one cursor shape with the custom scan on or off, measured on a
# pgcolumnar table and on a heap table holding the same rows, and asserts the
# heap answer and the columnar answer together. The shapes are the four query
# shapes of the ungrouped node (the count(*) metadata fold, the filtered scan
# fold, the join fold and the approx_count_distinct sketch), the grouped node,
# and the plain custom scan, which core opens and was never affected. A premise
# per arm shows the cursor's plan has the shape under test.
#
# VACUUM FULL cannot run in a transaction block (25001), and a cursor without
# WITH HOLD only lives inside one, so it has no arm. After CLOSE, CLUSTER is
# not asserted: pgcolumnar refuses CLUSTER with 0A000 on its own (#2103), so it
# succeeds on heap only. Under the open cursor 55006 comes first on both.
#
# Usage:  test/cursor_table_in_use.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# sql_steps SETTINGS STEP... -> every step's output on one connection, each step
# its own simple query, lines joined by spaces. A step that fails prints its
# SQLSTATE as "ERROR:<code>" and the later steps still run.
sql_steps() {
	local settings="$1" args=() s
	shift
	for s in "$@"; do args+=(-c "$s"); done
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -q -At -v VERBOSITY=sqlstate -c "$settings" "${args[@]}" 2>&1 \
		| sed 's/^ERROR: */ERROR:/' | tr '\n' ' ' | sed 's/ *$//'
}

# sqlstate_of SETTINGS SQL -> "ok", or the SQLSTATE of the first error
sqlstate_of() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" -c "$2" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
}

check "premise: sqlstate_of reports a clean call" "$(sqlstate_of 'SELECT 1' 'SELECT 1')" "ok"
check "premise: sqlstate_of reports an error's SQLSTATE" "$(sqlstate_of 'SELECT 1' 'SELECT 1/0')" "22012"

# One pgcolumnar table and one heap table with the same 5000 rows, an index on
# id for CLUSTER, and a dimension with a unique key for the join fold.
for t in "cu_c USING pgcolumnar" "cu_h USING heap"; do
	psql_run "CREATE TABLE ${t% USING*} (id int, v int, g int) USING ${t#* USING };"
	psql_run "INSERT INTO ${t% USING*} SELECT i, i % 97, i % 10 FROM generate_series(1, 5000) i;"
	psql_run "CREATE INDEX ${t% USING*}_id ON ${t% USING*} (id); ANALYZE ${t% USING*};"
done
psql_run "CREATE TABLE cu_d (k int PRIMARY KEY); INSERT INTO cu_d SELECT generate_series(0, 9); ANALYZE cu_d;"

BASE="SET max_parallel_workers_per_gather = 0; SET enable_nestloop = off; SET enable_mergejoin = off;
      SET pgcolumnar.enable_join_runtime_filter = off; SET pgcolumnar.enable_ungrouped_vector_agg = on;"

# shape label | query over %T | the plan line that names the shape with the custom scan on
SHAPES=(
	"count(*) metadata fold|SELECT count(*) FROM %T|Columnar Vectorized Aggregates: 1"
	"filtered scan fold|SELECT count(*), sum(v) FROM %T WHERE v > 3|Columnar Batch Fold: yes"
	"grouped aggregate|SELECT g, count(*), sum(v) FROM %T GROUP BY g|Columnar Vectorized Group Keys: 1"
	"join fold|SELECT count(*), sum(%T.v) FROM %T JOIN cu_d ON %T.g = cu_d.k|Columnar Join Fold: yes"
	"approx_count_distinct sketch|SELECT pgcolumnar.approx_count_distinct(v) FROM %T|Columnar Vectorized Aggregates: 1"
	"plain custom scan|SELECT id, v FROM %T WHERE v = 5|Custom Scan (PgColumnarScan) on cu_c"
)

# in_use SETTINGS QUERY DDL -> the SQLSTATE of DDL run under an open cursor
in_use() {
	sqlstate_of "$1" "BEGIN; DECLARE k CURSOR FOR $2; $3; ROLLBACK;"
}

catch() {	# DDL, run so that a 55006 refusal is caught and the transaction goes on
	echo "DO \$\$ BEGIN $1; EXCEPTION WHEN object_in_use THEN NULL; END \$\$"
}

for cs in on off; do
	for row in "${SHAPES[@]}"; do
		IFS='|' read -r label tmpl marker <<<"$row"
		arm="$label, custom scan $cs"
		S="$BASE SET pgcolumnar.enable_custom_scan = $cs;"
		qc=${tmpl//%T/cu_c}
		qh=${tmpl//%T/cu_h}

		plan=$(sql_steps "$S" "EXPLAIN (COSTS OFF) DECLARE k CURSOR FOR $qc")
		if [ "$cs" = on ]; then
			shape=$(grep -cF "$marker" <<<"$plan")
		else
			# off: no pgcolumnar custom scan anywhere in the plan
			shape=$(grep -c 'PgColumnarScan' <<<"$plan")
			shape=$([ "$shape" = 0 ] && echo 1 || echo 0)
		fi
		check "premise: $arm: the cursor's plan has the shape under test" "$shape" "1"

		# both() DDL -> the columnar and the heap SQLSTATE of DDL under an open cursor
		both() {
			echo "$(in_use "$S" "$qc" "${1//%T/cu_c}")|$(in_use "$S" "$qh" "${1//%T/cu_h}")"
		}
		check "$arm: TRUNCATE under an open cursor is refused with 55006, as on heap" \
			"$(both "TRUNCATE %T")" "55006|55006"
		check "$arm: ALTER COLUMN TYPE under an open cursor is refused with 55006, as on heap" \
			"$(both "ALTER TABLE %T ALTER COLUMN v TYPE bigint")" "55006|55006"
		check "$arm: CREATE INDEX under an open cursor is refused with 55006, as on heap" \
			"$(both "CREATE INDEX ON %T (v)")" "55006|55006"
		check "$arm: CLUSTER under an open cursor is refused with 55006, as on heap" \
			"$(both "CLUSTER %T USING %T_id")" "55006|55006"

		check "$arm: TRUNCATE after the cursor fetched every row is still refused with 55006, as on heap" \
			"$(both "FETCH ALL FROM k; TRUNCATE %T")" \
			"55006|55006"

		# the snapshot at DECLARE: the rows, sorted, after both rewrites were refused
		fetched() {
			sql_steps "$S" "BEGIN" "DECLARE k CURSOR FOR $1" "$(catch "TRUNCATE $2")" \
				"$(catch "ALTER TABLE $2 ALTER COLUMN v TYPE bigint")" "FETCH ALL FROM k" "ROLLBACK" \
				| tr ' ' '\n' | sort | tr '\n' ' ' | sed 's/^ *//; s/ *$//'
		}
		want=$(fetched "$qh" cu_h)
		check "$arm: the cursor reads heap's answer after TRUNCATE and ALTER TYPE are refused" \
			"$(fetched "$qc" cu_c)" "${want:-heap answered nothing}"

		closed() {
			sqlstate_of "$S" "BEGIN; DECLARE k CURSOR FOR $1; FETCH ALL FROM k; CLOSE k;
			                  TRUNCATE $2; ALTER TABLE $2 ALTER COLUMN v TYPE bigint; CREATE INDEX ON $2 (v); ROLLBACK;"
		}
		check "$arm: after CLOSE, TRUNCATE, ALTER COLUMN TYPE and CREATE INDEX succeed, as on heap" \
			"$(closed "$qc" cu_c)|$(closed "$qh" cu_h)" "ok|ok"
	done
done

# ---- the End close (jdatcmd, review of #2321) ---------------------------------
#
# Begin now takes a relcache reference that End must give back. An End that
# never closes it leaves every answer right and leaks the reference, which the
# server reports with a WARNING to the client: "relcache reference leak: relation
# ... not closed" at COMMIT on PG 15 and 16, "resource was not closed: relation
# ..." when the portal is dropped on PG 17 and later. Per node, a cursor that
# is fetched, closed and committed, and one still open at COMMIT (portal cleanup
# runs End), must reach the client with no such warning.

# leak_of SETTINGS QUERY FETCH CLOSE -> "<relcache leak warnings>|<rows fetched>"
leak_of() {
	local out err rows steps=(-c "BEGIN" -c "DECLARE k CURSOR FOR $2" -c "$3")
	[ -n "$4" ] && steps+=(-c "$4")
	steps+=(-c "COMMIT")
	err=$(mktemp)
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -q -At -c "$1" "${steps[@]}" 2>"$err")
	rows=$(grep -c . <<<"$out")
	echo "$(grep -cE 'relcache reference leak|resource was not closed' "$err")|$rows"
	rm -f "$err"
}

LS="$BASE SET pgcolumnar.enable_custom_scan = on;"
for row in "ungrouped aggregate|SELECT count(*) FROM cu_c|1" "grouped aggregate|SELECT g, count(*) FROM cu_c GROUP BY g|10"; do
	IFS='|' read -r node query nrows <<<"$row"
	check "$node: a cursor fetched, closed and committed leaves no relcache reference leak warning" \
		"$(leak_of "$LS" "$query" "FETCH ALL FROM k" "CLOSE k")" "0|$nrows"
	check "$node: a cursor still open at COMMIT leaves no relcache reference leak warning" \
		"$(leak_of "$LS" "$query" "FETCH 1 FROM k" "")" "0|1"
done

pgc_summary
