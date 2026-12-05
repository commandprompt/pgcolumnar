#!/usr/bin/env bash
#
# pgColumnar: an UPDATE re-fetches each old row without reading the table's
# whole row-group list again (#2374).
#
# Core fetches the old version of every row an UPDATE changes by its item
# pointer under SnapshotAny (ExecModifyTable), and so does DELETE ... RETURNING
# for the row it returns and an AFTER ROW trigger for OLD and NEW. The row-group
# lookup behind that fetch memoized only MVCC snapshots, so each SnapshotAny
# fetch read the storage's whole row_group list out of the catalog: O(row
# groups) catalog tuples per row, O(rows x row groups) per statement. Measured
# on PG18 with one row group per 1000 rows: UPDATE of 20,000 rows read 590,120
# row_group tuples and of 40,000 rows 2,380,240 (4.03x for 2x the rows), and
# 80,000 rows took 2.2 s against 0.2 s for 20,000. A DELETE of the same rows,
# which re-fetches nothing, read 100 and 200.
#
# The work is counted, not timed: the row_group catalog tuples the statement
# read, heap and index, from this transaction's own statistics
# (pg_stat_get_xact_tuples_returned), at two table sizes with the same group
# size. LARGE has 4 times the rows and so 4 times the groups of SMALL. Linear
# work reads about 4 times as many tuples; work proportional to rows x groups
# reads about 16 times as many. The bound is 6.
#
# Each arm gets a fresh pair of tables, because the measured statement changes
# the geometry it measures: an UPDATE appends its new versions as new groups.
#
# Arms: UPDATE, DELETE ... RETURNING, UPDATE under an AFTER ROW trigger whose
# body runs no SQL, and a plain DELETE as the control, linear before and after.
# Premises: the group counts the fixture intends. Then each statement's answer
# is checked, an UPDATE through two columnar partitions whose row numbers
# coincide keeps every row's own values, and no backend terminated by signal.
#
# Twin: test/pytest/test_update_group_scaling.py, every check by this name.
#
# Usage:  test/update_group_scaling.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

GROUP=1000
SMALL=4000
LARGE=16000
BOUND=6

logcount() {
	pgc_pg "grep -c '$1' '$PGC_LOGFILE'" 2>/dev/null || true
}
crashes_before="$(logcount 'terminated by signal')"

# build TABLE ROWS -> a fresh columnar table of ROWS rows, one group per GROUP
build() {
	psql_run "DROP TABLE IF EXISTS $1;
		SET pgcolumnar.stripe_row_limit = $GROUP;
		SET pgcolumnar.chunk_group_row_limit = $GROUP;
		CREATE TABLE $1 (id int, s text) USING pgcolumnar;
		INSERT INTO $1 SELECT x, md5(x::text) FROM generate_series(1, $2) x;" >/dev/null
}

groups_of() {
	q "SELECT count(*) FROM pgcolumnar.row_group
	   WHERE storage_id = pgcolumnar.get_storage_id('$1')"
}

# work SQL -> the row_group catalog tuples, heap and index, that SQL read. One q,
# so one transaction: the xact counters start at zero with it.
work() {
	q "SET pgcolumnar.stripe_row_limit = $GROUP;
	   SET pgcolumnar.chunk_group_row_limit = $GROUP;
	   $1;
	   SELECT sum(pg_stat_get_xact_tuples_returned(x.r))
	     FROM (SELECT 'pgcolumnar.row_group'::regclass::oid
		   UNION ALL SELECT indexrelid FROM pg_index
			     WHERE indrelid = 'pgcolumnar.row_group'::regclass) x(r);" | tail -1
}

# arm NAME SQL [SETUP] -> measure SQL on a fresh small and a fresh large table.
# TBL in SQL and SETUP names the table. Sets ws_NAME and wl_NAME.
arm() {
	local name=$1 sql=$2 setup=${3:-} t
	for t in s l; do
		if [ $t = s ]; then build "ugs_${name}_$t" $SMALL; else build "ugs_${name}_$t" $LARGE; fi
		[ -n "$setup" ] && psql_run "${setup//TBL/ugs_${name}_$t}" >/dev/null
		eval "w${t}_${name}=\"\$(work \"\${sql//TBL/ugs_${name}_$t}\")\""
	done
}

build ugs_p_s $SMALL
build ugs_p_l $LARGE
check "premise: the small table has 4 row groups and the large one 16" \
	"$(groups_of ugs_p_s)|$(groups_of ugs_p_l)" "$((SMALL / GROUP))|$((LARGE / GROUP))"

psql_run "CREATE OR REPLACE FUNCTION ugs_noop() RETURNS trigger LANGUAGE plpgsql
	AS \$\$BEGIN RETURN NULL; END\$\$;" >/dev/null

arm update "UPDATE TBL SET s = 'z'"
arm returning "WITH d AS (DELETE FROM TBL RETURNING id) SELECT count(*) FROM d"
arm trigger "UPDATE TBL SET s = 'z'" \
	"CREATE TRIGGER ugs_t AFTER UPDATE ON TBL FOR EACH ROW EXECUTE FUNCTION ugs_noop()"
arm delete "DELETE FROM TBL"

check_ratio "UPDATE reads the row-group catalog in proportion to its rows, not rows times groups" \
	"$wl_update" "$ws_update" $BOUND
check_ratio "DELETE ... RETURNING reads the row-group catalog in proportion to its rows" \
	"$wl_returning" "$ws_returning" $BOUND
check_ratio "UPDATE under an AFTER ROW trigger reads the row-group catalog in proportion to its rows" \
	"$wl_trigger" "$ws_trigger" $BOUND
check_ratio "control: DELETE reads the row-group catalog in proportion to its rows" \
	"$wl_delete" "$ws_delete" $BOUND

answers() {  # NAME -> small|large: rows, rows with s = 'z'
	echo "$(q "SELECT count(*) || ',' || count(*) FILTER (WHERE s = 'z') FROM ugs_$1_s")|$(q "SELECT count(*) || ',' || count(*) FILTER (WHERE s = 'z') FROM ugs_$1_l")"
}
check "UPDATE changed every row and kept the row count" "$(answers update)" "$SMALL,$SMALL|$LARGE,$LARGE"
check "UPDATE under the trigger changed every row and kept the row count" \
	"$(answers trigger)" "$SMALL,$SMALL|$LARGE,$LARGE"
check "DELETE ... RETURNING and DELETE left no row" \
	"$(answers returning)|$(answers delete)" "0,0|0,0|0,0|0,0"
check "after UPDATE, the ids are the original ones" \
	"$(q "SELECT count(DISTINCT id) || ',' || min(id) || ',' || max(id) FROM ugs_update_l")" "$LARGE,1,$LARGE"

# Two storages in one statement. An UPDATE through a partitioned table re-fetches
# rows of both partitions under SnapshotAny in one command, and each partition's
# row numbers start at 1, so a memo slot that answered for the wrong storage would
# find a group covering the row in the other partition and decode the wrong row.
# The partitions get different group sizes, so the groups the two storages number
# alike cover different rows.
psql_run "DROP TABLE IF EXISTS ugs_part;
	CREATE TABLE ugs_part (id int, tag text, s text) PARTITION BY RANGE (id);
	CREATE TABLE ugs_part_1 PARTITION OF ugs_part FOR VALUES FROM (1) TO (100000) USING pgcolumnar;
	CREATE TABLE ugs_part_2 PARTITION OF ugs_part FOR VALUES FROM (100000) TO (200000) USING pgcolumnar;
	SET pgcolumnar.stripe_row_limit = 1000;
	INSERT INTO ugs_part SELECT x, 'one', md5(x::text) FROM generate_series(1, 3000) x;
	SET pgcolumnar.stripe_row_limit = 1500;
	INSERT INTO ugs_part SELECT 100000 + x, 'two', md5(x::text) FROM generate_series(1, 3000) x;" >/dev/null
part_rows() {
	q "SELECT md5(string_agg(tableoid::regclass || ':' || id || ':' || tag, ',' ORDER BY id))
	   || '|' || count(*) FILTER (WHERE s = 'z') FROM ugs_part"
}
check "premise: the two partitions number their rows alike, in 3 and 2 groups" \
	"$(q "SELECT string_agg(r, ' ' ORDER BY r) FROM (SELECT min(first_row_number) || '-' || max(first_row_number + row_count - 1) || ':' || count(*) AS r
	      FROM pgcolumnar.row_group WHERE storage_id IN (pgcolumnar.get_storage_id('ugs_part_1'), pgcolumnar.get_storage_id('ugs_part_2'))
	      GROUP BY storage_id) z")" "1-3000:2 1-3000:3"
part_before="$(part_rows)"
psql_run "SET pgcolumnar.stripe_row_limit = 1000; UPDATE ugs_part SET s = 'z';" >/dev/null 2>&1
check "UPDATE across two columnar partitions keeps every row's id, tag and partition" \
	"$(part_rows)" "${part_before%%|*}|6000"

check "no backend terminated by signal during the scenarios" \
	"$(( $(logcount 'terminated by signal') - crashes_before ))" "0"

pgc_summary
