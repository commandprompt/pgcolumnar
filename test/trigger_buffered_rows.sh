#!/usr/bin/env bash
#
# A row trigger that deletes or updates a row its own statement inserted, as heap
# does (#2356). Row triggers fire in ExecutorFinish, and the inserting statement
# flushes its write buffer in ExecutorEnd, after them. So the trigger's statement
# runs while NEW is still buffered. An Index Scan fetches the row from the buffer,
# which the unique check needs, and the delete then looked for the row group
# covering it, which a buffered row does not have yet:
#
#     ERROR:  columnar: cannot delete row 150001: no row group covers it
#
# A seq, bitmap or custom scan flushes the relation's buffer when it begins, so
# they never hit this. Delete and update now flush first when their row is still
# buffered.
#
# Each shape runs on a columnar table and on heap, and heap is the answer. A shape
# is compared by the statement's outcome and by what the table holds afterwards:
# rows, sum of ids, sum of values, and how many of the inserted rows an Index Scan
# still finds. A shape counts only when heap's statement succeeded, so two failing
# statements on two untouched tables cannot agree.
#
# Usage:  test/trigger_buffered_rows.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

LOG_FROM=$(wc -c <"$PGC_LOGFILE" 2>/dev/null || echo 0)

INDEX="SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_indexscan = on; SET pgcolumnar.enable_custom_scan = off;"
BITMAP="SET enable_seqscan = off; SET enable_bitmapscan = on; SET enable_indexscan = off; SET pgcolumnar.enable_custom_scan = off;"
SEQ="SET enable_seqscan = on; SET enable_bitmapscan = off; SET enable_indexscan = off; SET pgcolumnar.enable_custom_scan = off;"
CUSTOM="SET enable_seqscan = on; SET enable_bitmapscan = off; SET enable_indexscan = off; SET pgcolumnar.enable_custom_scan = on;"

# statement STMT -> "ok", or the SQLSTATE and first line of the error it raised
statement() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -X -q -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -v VERBOSITY=verbose 2>&1 >/dev/null <<<"$1")"
	[ $? = 0 ] && { echo ok; return; }
	grep -m1 -E 'ERROR|FATAL|connection' <<<"$out" | sed -E 's/^.*ERROR: +//'
}

# holds TABLE -> rows/sum(id)/sum(v)/inserted rows an Index Scan finds
holds() {
	local all idx
	all="$(q "SELECT count(*) || '/' || coalesce(sum(id), 0) || '/' || coalesce(sum(v), 0) FROM $1")"
	idx="$(q "$INDEX SELECT count(*) FROM $1 WHERE id < 1000" | tail -1)"
	echo "$all/$idx"
}

# fresh TABLE AM TIMING BODY -> the table again, rows 1000..1100 committed, with a row
# trigger running BODY. RETURN NEW for a BEFORE trigger, NULL otherwise.
fresh() {
	local ret=NULL
	[ "${3%% *}" = BEFORE ] && ret=NEW
	psql_run "DROP TABLE IF EXISTS $1;
		CREATE TABLE $1 (id int PRIMARY KEY, v int) USING $2;
		INSERT INTO $1 SELECT g, g FROM generate_series(1000, 1100) g;
		CREATE OR REPLACE FUNCTION ${1}_f() RETURNS trigger LANGUAGE plpgsql AS \$f\$
		BEGIN $4 RETURN $ret; END \$f\$;
		CREATE TRIGGER ${1}_t $3 ON $1 FOR EACH ROW EXECUTE FUNCTION ${1}_f();" >/dev/null
}

# shape SCAN TIMING BODY STMT -> "same", or both sides. %t is the table in BODY and STMT.
shape() {
	local scan=$1 timing=$2 body=$3 stmt=$4 c h hs
	fresh tb_c pgcolumnar "$timing" "${body//%t/tb_c}"
	fresh tb_h heap "$timing" "${body//%t/tb_h}"
	c="$(statement "$scan ${stmt//%t/tb_c}") $(holds tb_c)"
	hs="$(statement "$scan ${stmt//%t/tb_h}")"
	h="$hs $(holds tb_h)"
	if [ "$hs" != ok ]; then echo "no reading: heap failed: $h"
	elif [ "$c" = "$h" ]; then echo same
	else echo "columnar [$c] heap [$h]"; fi
}

# plan SCAN STMT -> the scan node EXPLAIN shows for STMT on the columnar table
plan() {
	q "$1 EXPLAIN (COSTS OFF) $2" | grep -m1 -oE 'Index Scan|Bitmap Heap Scan|Custom Scan \([A-Za-z]+\)|Seq Scan'
}

DEL="EXECUTE format('DELETE FROM %I WHERE id = \$1', TG_TABLE_NAME) USING NEW.id;"
UPD="EXECUTE format('UPDATE %I SET v = v + 1000 WHERE id = \$1', TG_TABLE_NAME) USING NEW.id;"

# ---- premises: which scan each setting gives the trigger's statement ------------
fresh tb_c pgcolumnar "AFTER INSERT" "NULL;"
check "premise: the index settings plan an Index Scan" "$(plan "$INDEX" "DELETE FROM tb_c WHERE id = 1")" "Index Scan"
check "premise: the bitmap settings plan a Bitmap Heap Scan" "$(plan "$BITMAP" "DELETE FROM tb_c WHERE id = 1")" "Bitmap Heap Scan"
check "premise: the seq settings plan a Seq Scan" "$(plan "$SEQ" "DELETE FROM tb_c WHERE id = 1")" "Seq Scan"
check "premise: the custom settings plan the custom scan" "$(plan "$CUSTOM" "DELETE FROM tb_c WHERE id = 1")" "Custom Scan (PgColumnarScan)"

fresh tb_h heap "AFTER INSERT" "${DEL}"
statement "INSERT INTO tb_h VALUES (1, 1)" >/dev/null
check "premise: on heap the trigger deletes the row it was fired for" "$(holds tb_h)" "101/106050/106050/0"

# ---- through an Index Scan: each was XX000 "no row group covers it" -------------
check "after insert, delete NEW through an Index Scan" \
	"$(shape "$INDEX" "AFTER INSERT" "$DEL" "INSERT INTO %t VALUES (1, 1)")" same
check "after insert, update NEW through an Index Scan" \
	"$(shape "$INDEX" "AFTER INSERT" "$UPD" "INSERT INTO %t VALUES (1, 1)")" same
check "after insert, delete NEW of a multi-row VALUES through an Index Scan" \
	"$(shape "$INDEX" "AFTER INSERT" "$DEL" "INSERT INTO %t VALUES (1, 1), (2, 2), (3, 3)")" same
check "after insert, update NEW of a multi-row VALUES through an Index Scan" \
	"$(shape "$INDEX" "AFTER INSERT" "$UPD" "INSERT INTO %t VALUES (1, 1), (2, 2), (3, 3)")" same
check "after insert, delete NEW of an INSERT SELECT through an Index Scan" \
	"$(shape "$INDEX" "AFTER INSERT" "$DEL" "INSERT INTO %t SELECT g, g FROM generate_series(1, 50) g")" same
check "after insert, delete NEW of a COPY through an Index Scan" \
	"$(shape "$INDEX" "AFTER INSERT" "$DEL" "COPY %t FROM PROGRAM 'printf \"1,7\\n2,7\\n3,7\\n4,7\\n5,7\\n\"' WITH (FORMAT csv)")" same
check "before insert, delete the previous row of the same INSERT through an Index Scan" \
	"$(shape "$INDEX" "BEFORE INSERT" \
		"EXECUTE format('DELETE FROM %I WHERE id = \$1', TG_TABLE_NAME) USING NEW.id - 1;" \
		"INSERT INTO %t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")" same
check "after insert, delete NEW in each of two INSERTs of one transaction" \
	"$(shape "$INDEX" "AFTER INSERT" "$DEL" "BEGIN; INSERT INTO %t VALUES (1, 1); INSERT INTO %t VALUES (2, 2); COMMIT;")" same
check "after update, update NEW once through an Index Scan" \
	"$(shape "$INDEX" "AFTER UPDATE" "IF pg_trigger_depth() = 1 THEN $UPD END IF;" "UPDATE %t SET v = -1 WHERE id = 1005")" same

# ---- inside a plpgsql EXCEPTION block: the flush goes under the block's ----------
# subtransaction, and the enclosing statement still owns the buffer (#1360)
check "after insert, delete NEW inside an EXCEPTION block" \
	"$(shape "$INDEX" "AFTER INSERT" "BEGIN $DEL EXCEPTION WHEN raise_exception THEN NULL; END;" \
		"INSERT INTO %t VALUES (1, 1), (2, 2)")" same
check "a block that deletes NEW and then raises keeps the row" \
	"$(shape "$INDEX" "AFTER INSERT" "BEGIN $DEL RAISE EXCEPTION 'undo'; EXCEPTION WHEN raise_exception THEN NULL; END;" \
		"INSERT INTO %t VALUES (1, 1), (2, 2)")" same
check "before insert, a block that deletes the previous row, then more rows of the INSERT" \
	"$(shape "$INDEX" "BEFORE INSERT" \
		"BEGIN EXECUTE format('DELETE FROM %I WHERE id = \$1', TG_TABLE_NAME) USING NEW.id - 1; EXCEPTION WHEN raise_exception THEN NULL; END;" \
		"INSERT INTO %t SELECT g, g FROM generate_series(1, 6) g")" same
check "before insert, a block that deletes the previous row and raises, then more rows" \
	"$(shape "$INDEX" "BEFORE INSERT" \
		"BEGIN EXECUTE format('DELETE FROM %I WHERE id = \$1', TG_TABLE_NAME) USING NEW.id - 1; RAISE EXCEPTION 'undo'; EXCEPTION WHEN raise_exception THEN NULL; END;" \
		"INSERT INTO %t SELECT g, g FROM generate_series(1, 6) g")" same

# ---- the other scans flushed already, and still agree --------------------------
check "after insert, delete NEW through a Bitmap Heap Scan" \
	"$(shape "$BITMAP" "AFTER INSERT" "$DEL" "INSERT INTO %t VALUES (1, 1), (2, 2)")" same
check "after insert, delete NEW through a Seq Scan" \
	"$(shape "$SEQ" "AFTER INSERT" "$DEL" "INSERT INTO %t VALUES (1, 1), (2, 2)")" same
check "after insert, update NEW through the custom scan" \
	"$(shape "$CUSTOM" "AFTER INSERT" "$UPD" "INSERT INTO %t VALUES (1, 1), (2, 2)")" same

# ---- outside a trigger ---------------------------------------------------------
check "a writable CTE's DELETE does not see the CTE's inserted rows" \
	"$(shape "$INDEX" "AFTER INSERT" "NULL;" \
		"WITH i AS (INSERT INTO %t VALUES (1, 1), (2, 2) RETURNING id) DELETE FROM %t USING i WHERE %t.id = i.id")" same
check "an INSERT then a DELETE in one transaction" \
	"$(shape "$INDEX" "AFTER INSERT" "NULL;" "BEGIN; INSERT INTO %t VALUES (1, 1), (2, 2); DELETE FROM %t WHERE id = 1; COMMIT;")" same

# ---- an UPDATE does not write a row group per row --------------------------------
# The flush is for a buffered target row only. An UPDATE whose new versions are
# buffered must not flush before each later row: 2000 rows updated in one
# statement stay one row group, as without the flush.
psql_run "DROP TABLE IF EXISTS tb_u; CREATE TABLE tb_u (id int PRIMARY KEY, v int) USING pgcolumnar;
	INSERT INTO tb_u SELECT g, g FROM generate_series(1, 2000) g;" >/dev/null
before="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('tb_u')")"
statement "$INDEX UPDATE tb_u SET v = v + 1 WHERE id BETWEEN 1 AND 2000" >/dev/null
after="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('tb_u')")"
check_num "an UPDATE of 2000 rows through an Index Scan adds one row group" "$((after - before))" 1

# ---- at the default plan --------------------------------------------------------
# 150,000 rows and ANALYZE: the planner picks the Index Scan with no setting changed.
psql_run "DROP TABLE IF EXISTS tb_n; CREATE TABLE tb_n (id int PRIMARY KEY, v int) USING pgcolumnar;
	INSERT INTO tb_n SELECT g, g FROM generate_series(1, 150000) g; ANALYZE tb_n;
	CREATE OR REPLACE FUNCTION tb_n_f() RETURNS trigger LANGUAGE plpgsql AS \$f\$
	BEGIN DELETE FROM tb_n WHERE id = NEW.id; RETURN NULL; END \$f\$;
	CREATE TRIGGER tb_n_t AFTER INSERT ON tb_n FOR EACH ROW EXECUTE FUNCTION tb_n_f();" >/dev/null
check "premise: the default plan of the trigger's DELETE is an Index Scan" \
	"$(plan "" "DELETE FROM tb_n WHERE id = 1")" "Index Scan"
check "at the default plan, an after-insert trigger deletes NEW" \
	"$(statement "INSERT INTO tb_n VALUES (200001, 1)") $(q "SELECT count(*) FROM tb_n WHERE id = 200001")" "ok 0"

check_num "no backend crashed" \
	"$(tail -c +"$((LOG_FROM + 1))" "$PGC_LOGFILE" | grep -c 'terminated by signal')" 0

pgc_summary
