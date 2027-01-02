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
# Both sizes are past the few groups a statement looks up one at a time before it
# reads the list (PGCOLUMNAR_FIND_GROUPS_MAX, #2599): below it the small side is cheaper
# and the ratio says nothing about growth.
#
# Each arm gets a fresh pair of tables, because the measured statement changes
# the geometry it measures: an UPDATE appends its new versions as new groups.
#
# Arms: UPDATE, DELETE ... RETURNING, UPDATE under an AFTER ROW trigger whose
# body runs no SQL, and a plain DELETE as the control, linear before and after.
# Premises: the group counts the fixture intends. Then each statement's answer
# is checked, an UPDATE through two columnar partitions whose row numbers
# coincide keeps every row's own values, and no backend terminated by signal.
# The last arms hold the lookups that a writer makes in memory (#2664).
#
# Twin: test/pytest/test_update_group_scaling.py, every check by this name.
#
# Usage:  test/update_group_scaling.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

GROUP=1000
SMALL=16000
LARGE=64000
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
check "premise: the small table has 16 row groups and the large one 64" \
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

# ---- the row-group hint (#2599) -------------------------------------------------------
# A one-row statement finds its row's group through the ranges this backend read before,
# with one catalog row, and does not read the storage's list. The plans are generic, so
# the counts hold the execution alone: planning reads the list.
IDX="SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;
     SET plan_cache_mode = force_generic_plan; SET pgcolumnar.stripe_row_limit = $GROUP;
     SET pgcolumnar.chunk_group_row_limit = $GROUP;"
OTHER="env PATH=$PGC_BINDIR:$PATH psql -h 127.0.0.1 -p $PGC_PORT -U postgres -qAtX"
script() {	# script DB: run the SQL on stdin in one session, where \\! can be another session
	$OTHER -d "$1" 2>&1 || true
}
READS="(SELECT sum(pg_stat_get_xact_tuples_returned(x.r)) FROM (SELECT 'pgcolumnar.row_group'::regclass::oid
        UNION ALL SELECT indexrelid FROM pg_index WHERE indrelid = 'pgcolumnar.row_group'::regclass) x(r))"
one_row() {	# one_row TABLE STATEMENT -> the row_group tuples it reads, its plan warm
	q "$IDX PREPARE u(int) AS UPDATE $1 SET v = v + 1 WHERE id = \$1;
	   PREPARE s(int) AS SELECT v FROM $1 WHERE id = \$1;
	   EXECUTE s(8); EXECUTE u(9); EXECUTE u(7);
	   BEGIN; SELECT 'before ' || $READS; $2; SELECT 'after ' || $READS; COMMIT;" |
		awk '$1 == "before" {b = $2} $1 == "after" {print $2 - b}'
}
# The counts also depend on other sessions. A lookup reads more when it meets old versions
# of its row that some snapshot can still see, and an autovacuum of the table makes the
# plan again. So a second session holds a transaction older than the table, and a lock
# that keeps autovacuum away.
hold() {	# hold SQL -> run SQL in the second session, and wait for it. Its answer is in SAID
	[ -n "${HOLDER_IN:-}" ] || { coproc HOLDER { $OTHER -d "$PGC_DB" 2>&1; }; HOLDER_IN=${HOLDER[1]} HOLDER_OUT=${HOLDER[0]} HOLDER_JOB=$HOLDER_PID; }
	SAID=""
	echo "$1" >&"$HOLDER_IN"
	read -r -t 60 SAID <&"$HOLDER_OUT" || true
}
HELD=""
for t in s l; do
	[ $t = s ] && n=$SMALL || n=$LARGE
	hold "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT pg_current_xact_id();"
	q "$IDX CREATE TABLE ugs_hint_$t (id int PRIMARY KEY, v int) USING pgcolumnar;
	   INSERT INTO ugs_hint_$t SELECT g, g FROM generate_series(1, $n) g; ANALYZE ugs_hint_$t;" >/dev/null
	hold "LOCK TABLE ugs_hint_$t IN SHARE UPDATE EXCLUSIVE MODE;
		SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND granted AND mode = 'ShareUpdateExclusiveLock' AND relation = 'ugs_hint_$t'::regclass;"
	[ "$SAID" = 1 ] && HELD="${HELD}yes " || HELD="${HELD}no ($SAID) "
	eval "hu_$t=\"\$(one_row ugs_hint_$t 'EXECUTE u(2500)')\"; hs_$t=\"\$(one_row ugs_hint_$t 'EXECUTE s(7)')\""
	hold "ROLLBACK; SELECT 'free';"
done
echo "\\q" >&"$HOLDER_IN"
wait "$HOLDER_JOB" 2>/dev/null || true
same_work() { if [ "${1:-0}" -gt 0 ] && [ "$1" = "$2" ]; then echo same; else echo "16 groups: ${1:-none}, 64 groups: ${2:-none}"; fi; }
check "premise: a second session held an old transaction and a lock on the table while the one-row statements were counted" "$HELD" "yes yes "
check "a prepared one-row UPDATE by key reads as many row-group catalog rows with 64 groups as with 16" "$(same_work "$hu_s" "$hu_l")" "same"
check "a prepared one-row SELECT of a row this session just moved reads as many row-group catalog rows with 64 groups as with 16" "$(same_work "$hs_s" "$hs_l")" "same"

# One row updated many times (#2634). Each UPDATE leaves an index entry and a row group,
# and the next one's unique check asks about every old version. It must find each one's
# group with one catalog row: after 4 times the UPDATEs it reads about 4 times as many
# rows. When it read the whole list for each, it was about 16 times.
hot="$(q "$IDX CREATE TABLE ugs_hot (id int PRIMARY KEY, v int) USING pgcolumnar;
	INSERT INTO ugs_hot SELECT g, 0 FROM generate_series(1, 1000) g; ANALYZE ugs_hot;
	PREPARE u AS UPDATE ugs_hot SET v = v + 1 WHERE id = 5; BEGIN;
	DO \$\$ BEGIN FOR i IN 1..20 LOOP EXECUTE 'UPDATE ugs_hot SET v = v + 1 WHERE id = 5'; END LOOP; END \$\$;
	EXECUTE u; SELECT 'b20 ' || $READS; EXECUTE u; SELECT 'a20 ' || $READS;
	DO \$\$ BEGIN FOR i IN 1..58 LOOP EXECUTE 'UPDATE ugs_hot SET v = v + 1 WHERE id = 5'; END LOOP; END \$\$;
	EXECUTE u; SELECT 'b80 ' || $READS; EXECUTE u; SELECT 'a80 ' || $READS; COMMIT;
	SELECT 'v ' || v || ' ' || (SELECT count(*) FROM ugs_hot) FROM ugs_hot WHERE id = 5;" |
	awk '{r[$1] = $2} $1 == "v" {v = $2 "," $3} END {print r["a20"] - r["b20"], r["a80"] - r["b80"], v}')"
read -r hot_20 hot_80 hot_v <<<"$hot"
echo "-- one more UPDATE of one row reads ${hot_20:-none} row_group tuples after 21 of them, ${hot_80:-none} after 80"
check_ratio "one more UPDATE of a row updated 80 times reads row-group catalog rows in proportion to the old versions" \
	"${hot_80:-0}" "${hot_20:-0}" 6
check "82 UPDATEs of one row are all counted, and the table keeps its rows" "${hot_v:-none}" "82,1000"

# The hint is not an answer: the caller's snapshot is. The cursor's snapshot is older
# than the other session's INSERT, and its scan starts after the lookup has read the new
# group's range.
old_cursor() {	# old_cursor AM -> rows the lookup found|ids the cursor returned
	q "$IDX DROP TABLE IF EXISTS ugs_cur; CREATE TABLE ugs_cur (id int PRIMARY KEY, v int) USING $1;
	   INSERT INTO ugs_cur SELECT g, g FROM generate_series(1, 3000) g;" >/dev/null
	script "$PGC_DB" <<-SQL | awk '$1 == "lookup" {l = $2} $1 == "cursor" {c = c " " $2} END {print l "|" c}'
		$IDX
		BEGIN; DECLARE c CURSOR FOR SELECT 'cursor ' || id FROM ugs_cur WHERE id >= 2999 ORDER BY id;
		\\! $OTHER -d $PGC_DB -c "INSERT INTO ugs_cur SELECT g, g FROM generate_series(3001, 3005) g"
		SELECT 'lookup ' || count(*) FROM ugs_cur WHERE id = 3003;
		FETCH ALL c; COMMIT;
	SQL
}
check "heap control: a cursor opened before another session's INSERT does not return its rows, though a later lookup found their group" \
	"$(old_cursor heap)" "1| 2999 3000"
check "a cursor opened before another session's INSERT does not return its rows, though a later lookup found their group" \
	"$(old_cursor pgcolumnar)" "1| 2999 3000"

# DROP EXTENSION and CREATE EXTENSION start the storage ids again, so this session's
# ranges for the first table have the second table's id. Its groups are other sizes, and
# another session fills them, so nothing makes this one read the new list first.
psql_run "CREATE DATABASE ugs_reuse;" >/dev/null
reuse="$(script ugs_reuse <<-SQL | awk '$1 == "id" {if (a == "") a = $2; else s = (a == $2)} $1 == "got" {g = g "|" $2} /ERROR/ {g = g "|error"} END {print (s ? "same id" : "other id") g}'
	$IDX
	CREATE EXTENSION pgcolumnar;
	CREATE TABLE a (id int PRIMARY KEY, v int) USING pgcolumnar;
	INSERT INTO a SELECT g, g FROM generate_series(1, 3000) g;
	SELECT v FROM a WHERE id = 1500;
	SELECT 'id ' || pgcolumnar.get_storage_id('a');
	DROP EXTENSION pgcolumnar CASCADE;
	CREATE EXTENSION pgcolumnar;
	CREATE TABLE b (id int PRIMARY KEY, v int) USING pgcolumnar;
	PREPARE s(int) AS SELECT 'got ' || v FROM b WHERE id = \$1;
	EXECUTE s(60);
	\\! $OTHER -d ugs_reuse -c "INSERT INTO b SELECT g, -g FROM generate_series(1, 50) g" -c "INSERT INTO b SELECT g, -g FROM generate_series(51, 3000) g"
	EXECUTE s(60);
	EXECUTE s(1500);
	SELECT 'id ' || pgcolumnar.get_storage_id('b');
SQL
)"
check "a new table with a dropped table's storage id is read by its own row groups" "$reuse" "same id|-60|-1500"

# ---- one statement over many small row groups (#2664) --------------------------------
# For each row, a DELETE asks which group holds it and whether it is already marked. Both
# walked a list with an entry for each group, so the work was rows times groups. The writer
# counts the steps of these lookups, and logs them at DEBUG2 when it writes the marks.
steps() {	# steps GROUPS -> the lookup steps of a DELETE of every row, 4 rows to a group
	psql_run "CREATE TABLE ugs_many_$1 (id int, v int) USING pgcolumnar;
		DO \$\$ BEGIN FOR i IN 0..$1 - 1 LOOP INSERT INTO ugs_many_$1 SELECT i * 4 + k, 0 FROM generate_series(1, 4) k; END LOOP; END \$\$;" >/dev/null
	psql_run "SET client_min_messages = debug2; DELETE FROM ugs_many_$1;" 2>&1 |
		sed -n "s/.*delete marks in $1 row groups, \([0-9]*\) lookup steps.*/\1/p"
}
steps_s="$(steps 256)" steps_l="$(steps 1024)"
echo "-- a DELETE of 256 small row groups takes ${steps_s:-none} lookup steps, of 1024 ${steps_l:-none}"
check_ratio "a DELETE over 1024 small row groups finds its rows' groups in steps proportional to the rows, not rows times groups" \
	"$steps_l" "$steps_s" 6

# The marks are kept in row order whatever order the rows arrive in. Here they arrive from
# the last group to the first, and then all of them again. The second time, each row must be
# found marked: heap changes it once. Six groups, because a statement keeps the first eight
# groups it needs one at a time, and must put each in its place too.
for am in heap pgcolumnar; do
	psql_run "CREATE TABLE ugs_rev_$am (id int PRIMARY KEY, v int) USING $am;
		DO \$\$ BEGIN FOR i IN 0..5 LOOP INSERT INTO ugs_rev_$am SELECT i * 4 + k, 0 FROM generate_series(1, 4) k; END LOOP; END \$\$;
		SET enable_hashjoin = off; SET enable_mergejoin = off; SET enable_material = off;
		UPDATE ugs_rev_$am SET v = v + 1 FROM (SELECT g FROM generate_series(1, 2) k, generate_series(24, 1, -1) g ORDER BY k, g DESC) s WHERE id = s.g;" >/dev/null
done
rev_of() { q "SELECT count(*) || ' rows, sum ' || sum(v) || ', ' || count(DISTINCT id) || ' ids' FROM ugs_rev_$1"; }
check "heap control: an UPDATE that meets each row twice, in the reverse order of the row groups, changes it once" "$(rev_of heap)" "24 rows, sum 24, 24 ids"
check "an UPDATE that meets each row twice, in the reverse order of the row groups, changes it once" "$(rev_of pgcolumnar)" "24 rows, sum 24, 24 ids"

# ---- an AFTER ROW trigger fetches rows that are still in the write buffer (#2675) ------
# The trigger gets the new row by its address when the statement ends. No row group holds
# it yet. A lookup that does not find it must not read the whole list again for each row.
# The function runs no query, because the end of a query writes the buffer out.
psql_run "CREATE FUNCTION ugs_sum() RETURNS trigger LANGUAGE plpgsql AS \$\$ DECLARE x text; BEGIN
	x := set_config('ugs.n', (current_setting('ugs.n')::int + 1)::text, false);
	x := set_config('ugs.v', (current_setting('ugs.v')::bigint + NEW.v + CASE WHEN TG_OP = 'UPDATE' THEN 1000 * OLD.v ELSE 0 END)::text, false);
	RETURN NULL; END \$\$;" >/dev/null
after_row() {	# after_row AM -> the catalog rows an INSERT and an UPDATE read, and what the trigger got
	psql_run "CREATE TABLE ugs_trg_$1 (id int, v int) USING $1; SET pgcolumnar.stripe_row_limit = 1000;
		INSERT INTO ugs_trg_$1 SELECT g, 1 FROM generate_series(1, 64000) g;
		CREATE TRIGGER t AFTER INSERT OR UPDATE ON ugs_trg_$1 FOR EACH ROW EXECUTE FUNCTION ugs_sum();" >/dev/null
	q "SET ugs.n = 0; SET ugs.v = 0; BEGIN; SELECT 'a ' || $READS;
	   INSERT INTO ugs_trg_$1 SELECT 0, g FROM generate_series(1, 300) g; SELECT 'b ' || $READS; COMMIT;
	   SELECT 'got ' || current_setting('ugs.n') || '/' || current_setting('ugs.v'); SET ugs.n = 0; SET ugs.v = 0;
	   BEGIN; SELECT 'c ' || $READS; UPDATE ugs_trg_$1 SET v = v + 1 WHERE id = 0; SELECT 'd ' || $READS; COMMIT;
	   SELECT 'got ' || current_setting('ugs.n') || '/' || current_setting('ugs.v');" |
		awk '{r[$1] = $2} $1 == "got" {g = g " " $2} END {print r["b"] - r["a"], r["d"] - r["c"], g}'
}
read -r tr_ins tr_upd tr_got <<<"$(after_row pgcolumnar)"
read -r _ _ tr_heap <<<"$(after_row heap)"
echo "-- under an AFTER ROW trigger, 300 rows read ${tr_ins:-none} row_group tuples in an INSERT and ${tr_upd:-none} in an UPDATE"
check "under an AFTER ROW trigger, an INSERT and an UPDATE of 300 rows each read fewer than 300 row-group catalog rows with 64 groups" \
	"$([ -n "$tr_upd" ] && [ "$tr_ins" -lt 300 ] && [ "$tr_upd" -lt 300 ] && echo yes || echo "no (${tr_ins:-none}, ${tr_upd:-none})")" "yes"
check "heap control: an AFTER ROW trigger gets the old and new values of the 300 rows that an INSERT and an UPDATE wrote" "$tr_heap" "300/45150 300/45195450"
check "an AFTER ROW trigger gets the old and new values of the 300 rows that an INSERT and an UPDATE wrote" "$tr_got" "300/45150 300/45195450"

# A backend keeps the row groups of the last 4 storages it fetched from. Rows that go to 6
# partitions in turn find none of them kept, so each fetch starts from nothing. It must not
# read the list then either.
psql_run "CREATE TABLE ugs_six (p int, v int) PARTITION BY LIST (p);
	DO \$\$ BEGIN FOR p IN 0..5 LOOP
		EXECUTE format('CREATE TABLE ugs_six_%s PARTITION OF ugs_six FOR VALUES IN (%s) USING pgcolumnar', p, p);
		FOR i IN 1..20 LOOP EXECUTE format('INSERT INTO ugs_six_%s SELECT %s, g FROM generate_series(1, 10) g', p, p); END LOOP;
	END LOOP; END \$\$;
	CREATE TRIGGER t AFTER INSERT ON ugs_six FOR EACH ROW EXECUTE FUNCTION ugs_sum();" >/dev/null
six="$(q "SET ugs.n = 0; SET ugs.v = 0; BEGIN; SELECT 'a ' || $READS;
	INSERT INTO ugs_six SELECT g % 6, g FROM generate_series(1, 300) g; SELECT 'b ' || $READS; COMMIT;
	SELECT 'got ' || current_setting('ugs.n');" | awk '{r[$1] = $2} END {if (r["got"] == 300) print r["b"] - r["a"]}')"
echo "-- under an AFTER ROW trigger, 300 rows into 6 partitions read ${six:-none} row_group tuples"
check "under an AFTER ROW trigger, an INSERT of 300 rows into 6 partitions reads fewer than 300 row-group catalog rows with 20 groups in each" \
	"$([ -n "$six" ] && [ "$six" -lt 300 ] && echo yes || echo "no (${six:-none})")" "yes"

# At SERIALIZABLE a lookup without a hint learns the storage's whole list first (#2775). When
# a backend kept the hints of 4 storages, rows that go to 6 partitions in turn found none,
# and each read a list. The key table gives the order.
psql_run "CREATE TABLE ugs_ser (p int, id int, v int, PRIMARY KEY (p, id)) PARTITION BY LIST (p);
	DO \$\$ BEGIN FOR p IN 0..5 LOOP
		EXECUTE format('CREATE TABLE ugs_ser_%s PARTITION OF ugs_ser FOR VALUES IN (%s) USING pgcolumnar', p, p);
		FOR i IN 1..40 LOOP EXECUTE format('INSERT INTO ugs_ser VALUES (%s, %s, 0)', p, i); END LOOP;
	END LOOP; END \$\$;
	CREATE TABLE ugs_key AS SELECT p, i FROM generate_series(1, 40) i, generate_series(0, 5) p ORDER BY i, p;" >/dev/null
ser() {	# ser STATEMENT -> what it returns or counts, and the row_group tuples it reads
	q "$IDX SET enable_hashjoin = off; SET enable_mergejoin = off;
	   BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT 'a ' || $READS;
	   $1; SELECT 'b ' || $READS; COMMIT;" | awk '{r[$1] = $2} END {print r["got"], r["b"] - r["a"]}'
}
read -r ser_got ser_read <<<"$(ser "SELECT 'got ' || count(x.v) FROM ugs_key k, LATERAL (SELECT v FROM ugs_ser s WHERE s.p = k.p AND s.id = k.i OFFSET 0) x")"
q "$IDX SET enable_hashjoin = off; SET enable_mergejoin = off;
   BEGIN; UPDATE ugs_ser s SET v = v + 1 FROM ugs_key k WHERE s.p = k.p AND s.id = k.i; ROLLBACK;" >/dev/null
read -r ser_dead ser_again <<<"$(ser "SELECT 'got ' || count(x.v) FROM ugs_key k, LATERAL (SELECT v FROM ugs_ser s WHERE s.p = k.p AND s.id = k.i OFFSET 0) x")"
read -r ser_upd ser_wrote <<<"$(ser "WITH u AS (UPDATE ugs_ser s SET v = v + 1 FROM ugs_key k WHERE s.p = k.p AND s.id = k.i RETURNING 1) SELECT 'got ' || count(*) FROM u")"
echo "-- at SERIALIZABLE, 240 rows of 6 partitions read ${ser_read:-none} row_group tuples in lookups, ${ser_again:-none} after an UPDATE that rolled back, and ${ser_wrote:-none} in an UPDATE"
check "at SERIALIZABLE, 240 lookups by key that go round 6 partitions of 40 row groups read fewer than 2400 row-group catalog rows" \
	"$([ "${ser_got:-0}" = 240 ] && [ -n "$ser_read" ] && [ "$ser_read" -lt 2400 ] && echo yes || echo "no (${ser_got:-none} rows, ${ser_read:-none} read)")" "yes"
# Each row then has an index entry of a row in no row group. It costs one read of the list, not two.
check "at SERIALIZABLE, after an UPDATE of the 240 rows that rolled back, the lookups read the row-group list once for each, not twice" \
	"$([ "${ser_dead:-0}" = 240 ] && [ -n "$ser_again" ] && [ "$ser_again" -lt 15000 ] && echo yes || echo "no (${ser_dead:-none} rows, ${ser_again:-none} read)")" "yes"
check "at SERIALIZABLE, an UPDATE by key of the 240 rows after that reads fewer than 25000 row-group catalog rows" \
	"$([ "${ser_upd:-0}" = 240 ] && [ -n "$ser_wrote" ] && [ "$ser_wrote" -lt 25000 ] && echo yes || echo "no (${ser_upd:-none} rows, ${ser_wrote:-none} read)")" "yes"

# An online rewrite gives each row a new index entry, in a row group that an older snapshot
# does not see (#2745). Each lookup that met one read the whole list again. OFFSET 0 keeps
# the lookup from stopping at the row's first entry.
old_snapshot() {	# old_snapshot AM -> the row_group tuples that 200 lookups read, and "rows/sum" of their values
	local other="$PGC_BINDIR/psql -h 127.0.0.1 -p $PGC_PORT -U postgres -qAtX -d $PGC_DB" t="ugs_old_$1" rw=""
	[ "$1" = pgcolumnar ] && rw="SELECT 'rewrote ' || pgcolumnar.compact_rewrite('$t', 0.0, 0);"
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $1; SET pgcolumnar.stripe_row_limit = $GROUP;
		SET pgcolumnar.chunk_group_row_limit = $GROUP; INSERT INTO $t SELECT g, 1 FROM generate_series(1, $LARGE) g;
		DELETE FROM $t WHERE id % 1000 = 1; ANALYZE $t;" >/dev/null
	script "$PGC_DB" <<-SQL | awk '{r[$1] = $2} END {print r["after"] - r["before"], r["got"], r["rewrote"]}'
		$IDX
		BEGIN ISOLATION LEVEL REPEATABLE READ;
		SELECT 'snapshot ' || count(*) FROM pg_am;
		\\! $other -c "$rw UPDATE $t SET v = 5 WHERE id % 320 = 7"
		SELECT 'before ' || $READS;
		SELECT 'got ' || count(z.v) || '/' || sum(z.v) FROM generate_series(1, 200) g CROSS JOIN LATERAL (SELECT v FROM $t WHERE id = g * 320 - 313 OFFSET 0) z;
		SELECT 'after ' || $READS;
		COMMIT;
	SQL
}
read -r old_reads old_got old_rw <<<"$(old_snapshot pgcolumnar)"
read -r _ old_heap _ <<<"$(old_snapshot heap)"
echo "-- 200 lookups under a snapshot older than a rewrite of ${old_rw:-no} groups read ${old_reads:-none} row_group tuples"
check "a transaction older than compact_rewrite reads fewer than 600 row-group catalog rows for 200 lookups by key with 64 groups" \
	"$([ "${old_rw:-0}" = 64 ] && [ "${old_reads:-0}" -gt 0 ] && [ "$old_reads" -lt 600 ] && echo yes || echo "no (${old_rw:-none}, ${old_reads:-none})")" "yes"
check "heap control: a transaction reads the old values of 200 rows by key that another session updated since" "$old_heap" "200/200"
check "a transaction older than compact_rewrite reads the old values of 200 rows by key that another session updated since" "$old_got" "200/200"

# Every table numbers its rows from 1, and each later row group starts at a multiple of 291.
# The first partition's new rows, from 2328, are in the write buffer while the second
# one's old rows are fetched. A statement finds the first eight groups one at a time. It
# needs the whole list for the ninth, which starts at row 2328 too.
two_parts() {	# two_parts AM -> the rows of each partition, and how many are changed, or the error
	psql_run "CREATE TABLE ugs_two_$1 (p int, id int, v int) PARTITION BY LIST (p);
		CREATE TABLE ugs_two_$1_1 PARTITION OF ugs_two_$1 FOR VALUES IN (1) USING $1;
		CREATE TABLE ugs_two_$1_2 PARTITION OF ugs_two_$1 FOR VALUES IN (2) USING $1;
		INSERT INTO ugs_two_$1 SELECT 1, g, 0 FROM generate_series(1, 2327) g;
		DO \$\$ BEGIN FOR i IN 0..19 LOOP INSERT INTO ugs_two_$1 SELECT 2, i * 10 + k, 0 FROM generate_series(1, 10) k; END LOOP; END \$\$;" >/dev/null
	psql_run "UPDATE ugs_two_$1 SET v = id;" 2>&1 | sed -n 's/^.*\(ERROR.*\)/\1/p'
	q "SELECT string_agg(c, ' ' ORDER BY p) FROM (SELECT p, count(*) || '/' || count(*) FILTER (WHERE v = id) AS c FROM ugs_two_$1 GROUP BY p) z"
}
check "heap control: an UPDATE of two partitions changes every row, while the first one's new rows have row numbers of the second one's old rows" "$(two_parts heap)" "2327/2327 200/200"
check "an UPDATE of two partitions changes every row, while the first one's new rows have row numbers of the second one's old rows" "$(two_parts pgcolumnar)" "2327/2327 200/200"

# ---- many one-row writes in one transaction (#2676) ------------------------------------
# Before a write marks a row, it asks whether this transaction marked it already. That was
# a walk over a list with an entry for each earlier write.
one_steps() {	# one_steps N [ROWS] -> the lookup steps of N DELETEs of one or ROWS rows in one transaction
	local r="${2:-1}"
	psql_run "DROP TABLE IF EXISTS ugs_one_$1; CREATE TABLE ugs_one_$1 (id int, v int) USING pgcolumnar;
		INSERT INTO ugs_one_$1 SELECT g, 0 FROM generate_series(1, $1 * $r) g;" >/dev/null
	psql_run "SET client_min_messages = debug2;
		DO \$\$ BEGIN FOR i IN 1..$1 LOOP DELETE FROM ugs_one_$1 WHERE id > (i - 1) * $r AND id <= i * $r; END LOOP; END \$\$;" 2>&1 |
		sed -n 's/.*delete marks in 1 row groups, \([0-9]*\) lookup steps.*/\1/p' |
		awk -v n="$1" '{s += $1} END {if (NR == n) print s; else print NR " lines"}'
}
one_s="$(one_steps 200)" one_l="$(one_steps 800)"
echo "-- 200 one-row DELETEs in one transaction take ${one_s:-none} lookup steps, 800 take ${one_l:-none}"
check_ratio "800 one-row DELETEs in one transaction look for their own earlier marks in steps proportional to their number" \
	"$one_l" "$one_s" 6

# A DELETE of more than 64 rows is not in the hash of single rows (#2684). Its marks must
# not be found by a walk over all the large writes before it either.
big_s="$(one_steps 40 100)" big_l="$(one_steps 160 100)"
echo "-- 40 DELETEs of 100 rows in one transaction take ${big_s:-none} lookup steps, 160 take ${big_l:-none}"
check_ratio "160 DELETEs of 100 rows in one transaction look for their own earlier marks in steps proportional to their number" \
	"$big_l" "$big_s" 6

# A loop reads a table by its index and writes a row for each row that it reads (#2711).
# For each one it asks whether a later command of this transaction wrote it. That was a
# walk over a list with an entry for each write, to any table.
loop_steps() {	# loop_steps N [own] -> the lookup steps of such a loop over N rows; own: its transaction wrote them one by one
	psql_run "DROP TABLE IF EXISTS ugs_from, ugs_to; CREATE TABLE ugs_from (id int PRIMARY KEY, v int) USING pgcolumnar;
		CREATE TABLE ugs_to (id int, v int) USING pgcolumnar;
		$([ "${2:-}" = own ] || echo "INSERT INTO ugs_from SELECT g, 0 FROM generate_series(1, $1) g;")" >/dev/null
	psql_run "SET client_min_messages = debug2;
		DO \$\$ DECLARE r record; n int := 0; BEGIN
			$([ "${2:-}" = own ] && echo "FOR i IN 1..$1 LOOP INSERT INTO ugs_from VALUES (i, 0); END LOOP;")
			SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;
			FOR r IN SELECT id, v FROM ugs_from WHERE id <= $1 ORDER BY id LOOP INSERT INTO ugs_to VALUES (r.id, r.v); n := n + 1; END LOOP;
			DELETE FROM ugs_from WHERE id = 1; RAISE NOTICE 'rows %', n; END \$\$;" 2>&1 |
		sed -n 's/.*delete marks in 1 row groups, \([0-9]*\) lookup steps.*/\1/p; s/.*NOTICE: *\(rows .*\)/\1/p' | paste -sd' ' | sed -n "s/ rows $1\$//p"
}
loop_s="$(loop_steps 400)" loop_l="$(loop_steps 1600)"
echo "-- a loop that reads 400 rows by index and writes them to another table takes ${loop_s:-none} lookup steps, 1600 rows ${loop_l:-none}"
check_ratio "a loop that reads 1600 rows by index and writes each to another table looks for its own writes in steps proportional to the rows" \
	"$loop_l" "$loop_s" 6
loop_s="$(loop_steps 400 own)" loop_l="$(loop_steps 1600 own)"
echo "-- a loop that reads 400 rows that its transaction wrote one by one takes ${loop_s:-none} lookup steps, 1600 rows ${loop_l:-none}"
check_ratio "a loop that reads by index 1600 rows that its transaction wrote one by one, and writes each to another table, looks for them in steps proportional to the rows" \
	"$loop_l" "$loop_s" 6

# The rows of one write are found by their row numbers (#2711). An INSERT whose function
# writes the same table in a block takes its numbers first, and is written out last.
# Cursors opened between the writes must see what heap's see, by the index and by a scan.
row_runs() {	# row_runs AM -> "rows/sum" that three cursors see by the index and three by a scan, or the error
	local k sql=""
	psql_run "CREATE TABLE ugs_rr_$1 (id int PRIMARY KEY, v int) USING $1; INSERT INTO ugs_rr_$1 SELECT g, 0 FROM generate_series(1, 50) g;
		CREATE FUNCTION ugs_rr_$1(i int) RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$ BEGIN
			BEGIN INSERT INTO ugs_rr_$1 VALUES (1000 + i, 0); EXCEPTION WHEN unique_violation THEN NULL; END;
			BEGIN INSERT INTO ugs_rr_$1 VALUES (2000 + i, 0); RAISE division_by_zero; EXCEPTION WHEN division_by_zero THEN NULL; END;
			RETURN i; END \$\$;
		CREATE FUNCTION ugs_rr_$1_all(c refcursor) RETURNS text LANGUAGE plpgsql AS \$\$ DECLARE r record; n int := 0; s bigint := 0; BEGIN
			LOOP FETCH c INTO r; EXIT WHEN NOT FOUND; n := n + 1; s := s + r.id; END LOOP; RETURN n || '/' || s; END \$\$;" >/dev/null
	for k in 1 2 3; do
		sql="$sql SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexscan = on; SET LOCAL pgcolumnar.enable_custom_scan = off;
			DECLARE i$k CURSOR FOR SELECT id, v FROM ugs_rr_$1 WHERE id > 0 ORDER BY id;
			SET LOCAL enable_seqscan = on; SET LOCAL enable_indexscan = off; SET LOCAL pgcolumnar.enable_custom_scan = on;
			DECLARE s$k CURSOR FOR SELECT id, v FROM ugs_rr_$1;
			INSERT INTO ugs_rr_$1 SELECT ugs_rr_$1(100 * $k + g) + 5000, 0 FROM generate_series(1, 5 * $k) g;"
	done
	psql_run "BEGIN; $sql SELECT 'got ' || concat_ws(' ', $(for k in i1 i2 i3 s1 s2 s3; do printf "ugs_rr_$1_all('%s')," $k; done) NULL); ROLLBACK;" 2>&1 |
		sed -n 's/^ *got \(.*\)/\1/p; s/^.*\(ERROR.*\)/\1/p'
}
check "heap control: cursors opened between INSERTs whose function writes the same table in blocks see their rows by the index and by a scan" "$(row_runs heap)" "50/1275 60/32305 80/96415 50/1275 60/32305 80/96415"
check "cursors opened between INSERTs whose function writes the same table in blocks see their rows by the index and by a scan" "$(row_runs pgcolumnar)" "50/1275 60/32305 80/96415 50/1275 60/32305 80/96415"
# The table is new in its transaction, so TRUNCATE empties it in place: its storage stays,
# and past half of the row numbers they start again at 1 (#2714). The writes from before
# must not answer for the new rows.
run_reuse() {	# run_reuse AM -> the rows that the cursor sees, and those that are there, or the error
	q "BEGIN; CREATE TABLE ugs_ru_$1 (id int PRIMARY KEY, v int) USING $1;
		DO \$\$ BEGIN FOR i IN 1..10 LOOP INSERT INTO ugs_ru_$1 VALUES (i, 0); END LOOP; END \$\$;
		$([ "$1" = heap ] || echo "DO \$\$ BEGIN PERFORM pgcolumnar.reserve_row_numbers_test('ugs_ru_$1', 624917741424); END \$\$;")
		TRUNCATE ugs_ru_$1; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off;
		DECLARE c CURSOR FOR SELECT 'seen', id FROM ugs_ru_$1 WHERE id > 0 ORDER BY id;
		INSERT INTO ugs_ru_$1 SELECT g, 0 FROM generate_series(1, 10) g;
		FETCH ALL FROM c; SELECT 'there ' || count(*) FROM ugs_ru_$1; ROLLBACK;" 2>&1 |
		awk '/^seen/ {n++} /^there/ {print n + 0 "/" $2} /ERROR/'
}
check "heap control: a cursor opened after TRUNCATE emptied a new table in place, and before an INSERT, sees no row" "$(run_reuse heap)" "0/10"
check "a cursor opened after TRUNCATE emptied a new table in place, and before an INSERT, sees no row" "$(run_reuse pgcolumnar)" "0/10"

# A DELETE of 100 rows and one of a single row are remembered in different ways. An index
# fetch by a cursor that is older than both must still find their rows. The next
# transaction must start with neither of them.
index_cursor() {	# index_cursor AM -> rows a cursor sees, then deleted, then deleted after a commit, or the error
	psql_run "CREATE TABLE ugs_oc_$1 (id int PRIMARY KEY, v int) USING $1;
		INSERT INTO ugs_oc_$1 SELECT g, 0 FROM generate_series(1, 400) g;" >/dev/null
	psql_run "DO \$\$ DECLARE c refcursor; r record; seen int := 0; n int; k int; BEGIN
		SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;
		OPEN c FOR SELECT id, v FROM ugs_oc_$1 WHERE id > 0 ORDER BY id;
		DELETE FROM ugs_oc_$1 WHERE id <= 100; DELETE FROM ugs_oc_$1 WHERE id = 150;
		BEGIN DELETE FROM ugs_oc_$1 WHERE id BETWEEN 201 AND 300; DELETE FROM ugs_oc_$1 WHERE id = 350;
			RAISE EXCEPTION 'undo'; EXCEPTION WHEN raise_exception THEN NULL; END;
		LOOP FETCH c INTO r; EXIT WHEN NOT FOUND; seen := seen + 1; END LOOP; CLOSE c;
		DELETE FROM ugs_oc_$1; GET DIAGNOSTICS n = ROW_COUNT; COMMIT;
		INSERT INTO ugs_oc_$1 VALUES (1, 0); DELETE FROM ugs_oc_$1 WHERE id = 1; GET DIAGNOSTICS k = ROW_COUNT;
		RAISE NOTICE 'got %/%/%', seen, n, k; END \$\$;" 2>&1 |
		sed -n 's/.*NOTICE: *got \(.*\)/\1/p; s/^.*\(ERROR.*\)/\1/p'
}
check "heap control: an index cursor older than a transaction's large and one-row DELETEs sees their rows, after a savepoint undid two more, and the next transaction starts afresh" "$(index_cursor heap)" "400/299/1"
check "an index cursor older than a transaction's large and one-row DELETEs sees their rows, after a savepoint undid two more, and the next transaction starts afresh" "$(index_cursor pgcolumnar)" "400/299/1"

# A large write is found by the 1,024 row numbers around each row (#2684). So the DELETEs
# are wider than that, one of rows close together and one of rows far apart. The second
# table has the same row numbers, and none of its rows is deleted yet.
wide_deletes() {	# wide_deletes AM -> rows a cursor sees, rows of the two DELETEs, rows of the other table's, or the error
	psql_run "CREATE TABLE ugs_wa_$1 (id int PRIMARY KEY) USING $1; CREATE TABLE ugs_wb_$1 (id int PRIMARY KEY) USING $1;
		INSERT INTO ugs_wa_$1 SELECT generate_series(1, 8000); INSERT INTO ugs_wb_$1 SELECT generate_series(1, 8000);" >/dev/null
	psql_run "DO \$\$ DECLARE c refcursor; r record; seen int := 0; a int; b int; o int; BEGIN
		SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;
		OPEN c FOR SELECT id FROM ugs_wa_$1 WHERE id > 0 ORDER BY id;
		DELETE FROM ugs_wa_$1 WHERE id <= 3000; GET DIAGNOSTICS a = ROW_COUNT;
		DELETE FROM ugs_wa_$1 WHERE id > 3000 AND id % 40 = 0; GET DIAGNOSTICS b = ROW_COUNT;
		LOOP FETCH c INTO r; EXIT WHEN NOT FOUND; seen := seen + 1; END LOOP;
		DELETE FROM ugs_wb_$1 WHERE id > 0; GET DIAGNOSTICS o = ROW_COUNT;
		RAISE NOTICE 'got %/%/%/%', seen, a, b, o; END \$\$;" 2>&1 |
		sed -n 's/.*NOTICE: *got \(.*\)/\1/p; s/^.*\(ERROR.*\)/\1/p'
}
check "heap control: an index cursor older than wide DELETEs of one table sees every row, and a DELETE of another table with the same row numbers takes all of its rows" "$(wide_deletes heap)" "8000/3000/125/8000"
check "an index cursor older than wide DELETEs of one table sees every row, and a DELETE of another table with the same row numbers takes all of its rows" "$(wide_deletes pgcolumnar)" "8000/3000/125/8000"

# The UPDATE meets row 1 first. Its function deletes rows that the UPDATE comes to later.
own_function() {	# own_function AM -> what the UPDATE gives after each of the two DELETEs
	local what
	for what in "BETWEEN 2 AND 101" "= 2"; do
		psql_run "DROP TABLE IF EXISTS ugs_of_$1; CREATE TABLE ugs_of_$1 (id int, v int) USING $1;
			INSERT INTO ugs_of_$1 SELECT g, 0 FROM generate_series(1, 200) g;
			CREATE OR REPLACE FUNCTION ugs_of_$1(i int) RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$ BEGIN
				IF i = 1 THEN DELETE FROM ugs_of_$1 WHERE id $what; END IF; RETURN i; END \$\$;" >/dev/null
		psql_run "DO \$\$ BEGIN UPDATE ugs_of_$1 SET v = ugs_of_$1(id); RAISE NOTICE 'got no error';
			EXCEPTION WHEN OTHERS THEN RAISE NOTICE 'got %', SQLSTATE; END \$\$;" 2>&1 | sed -n 's/.*NOTICE: *got //p'
	done | paste -sd' '
}
check "heap control: an UPDATE of a row that its own function deleted fails, for a DELETE of 100 rows and one of a single row" "$(own_function heap)" "27000 27000"
check "an UPDATE of a row that its own function deleted fails, for a DELETE of 100 rows and one of a single row" "$(own_function pgcolumnar)" "27000 27000"

# ---- statements in EXCEPTION blocks of one transaction (#2690) ---------------------------
# Each block is a subtransaction with buffers of its own. When it commits they pass to the
# parent, empty. They must not stay: every later row walked them all, and with a projection
# each kept 2.3 MB until the end of the transaction.
block_steps() {	# block_steps N -> the lookup steps of N one-row DELETEs, each in a block
	psql_run "CREATE TABLE ugs_blk_$1 (id int, v int) USING pgcolumnar;
		INSERT INTO ugs_blk_$1 SELECT g, 0 FROM generate_series(1, $1) g;" >/dev/null
	psql_run "SET client_min_messages = debug2;
		DO \$\$ BEGIN FOR i IN 1..$1 LOOP
			BEGIN DELETE FROM ugs_blk_$1 WHERE id = i; EXCEPTION WHEN division_by_zero THEN NULL; END;
		END LOOP; END \$\$;" 2>&1 |
		sed -n 's/.*delete marks in 1 row groups, \([0-9]*\) lookup steps.*/\1/p' |
		awk -v n="$1" '{s += $1} END {if (NR == n) print s; else print NR " lines"}'
}
blk_s="$(block_steps 100)" blk_l="$(block_steps 400)"
echo "-- 100 one-row DELETEs in EXCEPTION blocks take ${blk_s:-none} lookup steps, 400 take ${blk_l:-none}"
check_ratio "400 one-row DELETEs, each in an EXCEPTION block, look for their own earlier marks in steps proportional to their number" \
	"$blk_l" "$blk_s" 6

block_contexts() {	# block_contexts N -> the columnar memory contexts after N one-row INSERTs, each in a block
	q "BEGIN; DO \$\$ BEGIN FOR i IN 1..$1 LOOP
			BEGIN INSERT INTO ugs_blkp VALUES ($1 * 1000 + i, i); EXCEPTION WHEN division_by_zero THEN NULL; END;
		END LOOP; END \$\$;
		SELECT 'got ' || count(*) FROM pg_backend_memory_contexts WHERE name LIKE 'columnar%'; COMMIT;" | sed -n 's/^got //p'
}
psql_run "CREATE TABLE ugs_blkp (id int, v int) USING pgcolumnar;
	SELECT pgcolumnar.add_projection('ugs_blkp', 'p1', ARRAY['v', 'id'], ARRAY['v']);" >/dev/null
ctx_s="$(block_contexts 20)" ctx_l="$(block_contexts 200)"
check "200 INSERTs, each in an EXCEPTION block, leave as many columnar memory contexts as 20 on a table with a projection" \
	"$ctx_l" "${ctx_s:-no answer}"

# ---- a write buffer goes with the block, or the table, that it belongs to (#2699) -------
# 200 failed blocks held 476 MB with a projection. 40 columns and a sketch are there
# because those parts of a buffer were kept even when the block committed.
psql_run "CREATE TABLE ugs_buf (id int, v int, $(seq -s, -f 'c%g text' 1 40)) USING pgcolumnar;
	SELECT pgcolumnar.set_options('ugs_buf', sketch_columns => '{v}');
	SELECT pgcolumnar.add_projection('ugs_buf', 'p1', ARRAY['v', 'id'], ARRAY['v']);" >/dev/null
buffer_bytes() {	# buffer_bytes N BODY -> the bytes in write buffers after N rounds of BODY in one transaction
	q "BEGIN; DO \$\$ BEGIN FOR i IN 1..$1 LOOP $2 END LOOP; END \$\$;
		SELECT 'got ' || sum(total_bytes) FROM pg_backend_memory_contexts WHERE name ~ '^columnar (write|stripe|proj)'; ROLLBACK;" |
		sed -n 's/^got //p'
}
BUF_INS="INSERT INTO ugs_buf (id, v) VALUES (i, i);"
buf_body="BEGIN $BUF_INS EXCEPTION WHEN division_by_zero THEN NULL; END;"
buf_s="$(buffer_bytes 20 "$buf_body")" buf_l="$(buffer_bytes 100 "$buf_body")"
check "100 INSERTs in EXCEPTION blocks that commit keep as many bytes of write buffers as 20" "$buf_l" "${buf_s:-no answer}"
buf_body="BEGIN $BUF_INS RAISE division_by_zero; EXCEPTION WHEN division_by_zero THEN NULL; END;"
buf_s="$(buffer_bytes 20 "$buf_body")" buf_l="$(buffer_bytes 100 "$buf_body")"
check "100 INSERTs in EXCEPTION blocks that fail keep as many bytes of write buffers as 20" "$buf_l" "${buf_s:-no answer}"
buf_body="TRUNCATE ugs_buf; $BUF_INS"
buf_s="$(buffer_bytes 20 "$buf_body")" buf_l="$(buffer_bytes 100 "$buf_body")"
check "100 rounds of TRUNCATE and INSERT keep as many bytes of write buffers as 20" "$buf_l" "${buf_s:-no answer}"
buf_body="$BUF_INS EXECUTE 'ALTER TABLE ugs_buf ALTER c1 TYPE ' || CASE i % 2 WHEN 0 THEN 'text' ELSE 'varchar' END;"
buf_s="$(buffer_bytes 20 "$buf_body")" buf_l="$(buffer_bytes 100 "$buf_body")"
check "100 rounds of INSERT and ALTER COLUMN TYPE keep as many bytes of write buffers as 20" "$buf_l" "${buf_s:-no answer}"
buf_body="$BUF_INS EXECUTE 'ALTER TABLE ugs_buf ALTER v TYPE ' || CASE i % 2 WHEN 0 THEN 'int' ELSE 'bigint' END;"
buf_s="$(buffer_bytes 20 "$buf_body")" buf_l="$(buffer_bytes 100 "$buf_body")"
# a rewrite's own table keeps a small empty buffer, so this one has a bound
check_ratio "100 rounds of INSERT and an ALTER that rewrites the table keep write buffers of at most 3 times the bytes of 20" "$buf_l" "$buf_s" 3

block_rows() {	# block_rows AM -> count, sum of ids and sum of values, by the table and by the projection's columns
	psql_run "CREATE TABLE ugs_br_$1 (id int PRIMARY KEY, v int) USING $1;
		$([ "$1" = heap ] || echo "SELECT pgcolumnar.add_projection('ugs_br_$1', 'p1', ARRAY['v'], ARRAY['v']);")
		INSERT INTO ugs_br_$1 SELECT g, 0 FROM generate_series(1, 300) g;" >/dev/null
	psql_run "BEGIN; DO \$\$ BEGIN FOR i IN 1..90 LOOP
			BEGIN
				INSERT INTO ugs_br_$1 VALUES (1000 + i, i);
				BEGIN
					DELETE FROM ugs_br_$1 WHERE id = i; INSERT INTO ugs_br_$1 VALUES (2000 + i, i);
					IF i % 3 = 0 THEN PERFORM 1 / 0; END IF;
				EXCEPTION WHEN division_by_zero THEN NULL; END;
				UPDATE ugs_br_$1 SET v = v + 1 WHERE id IN (i, 1000 + i, 2000 + i);
				IF i % 5 = 0 THEN PERFORM 1 / 0; END IF;
			EXCEPTION WHEN division_by_zero THEN NULL; END;
			INSERT INTO ugs_br_$1 VALUES (3000 + i, i);
		END LOOP; END \$\$; COMMIT;" >/dev/null
	q "SELECT count(*) || '/' || sum(id) || '/' || sum(v) || '/' || (SELECT sum(v) FROM ugs_br_$1 WHERE v > 0) FROM ugs_br_$1"
}
check "heap control: statements in EXCEPTION blocks that commit, fail and nest leave the rows, and the projection's rows, that heap has" "$(block_rows heap)" "462/490485/9639/9639"
check "statements in EXCEPTION blocks that commit, fail and nest leave the rows, and the projection's rows, that heap has" "$(block_rows pgcolumnar)" "462/490485/9639/9639"

# Three DELETEs in a block that commits, inside a block that fails. The marks of all three
# pass to the outer block, and go with it; an index read later in the transaction asks.
block_undo() {	# block_undo AM -> the rows an index read sees after the outer block failed
	psql_run "CREATE TABLE ugs_bu_$1 (id int PRIMARY KEY, v int) USING $1;
		INSERT INTO ugs_bu_$1 SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	q "SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;
		BEGIN; DO \$\$ BEGIN
			BEGIN
				BEGIN DELETE FROM ugs_bu_$1 WHERE id = 1; DELETE FROM ugs_bu_$1 WHERE id = 2; DELETE FROM ugs_bu_$1 WHERE id = 3;
				EXCEPTION WHEN division_by_zero THEN NULL; END;
				PERFORM 1 / 0;
			EXCEPTION WHEN division_by_zero THEN NULL; END;
		END \$\$;
		SELECT 'got ' || count(*) FROM (SELECT id FROM ugs_bu_$1 WHERE id BETWEEN 1 AND 700 ORDER BY id) s; COMMIT;" | sed -n 's/^got //p'
}
check "heap control: a block that commits inside one that fails gives back every row its DELETEs took" "$(block_undo heap)" "700"
check "a block that commits inside one that fails gives back every row its DELETEs took" "$(block_undo pgcolumnar)" "700"

# ---- the lock of each row group a transaction marks rows in (#2694) ---------------------
# It keeps two writers of one group apart until the first one ends. No one else can see a
# group that this transaction wrote, so it needs none. It took one for each UPDATE of the
# same row, and 16,000 of them ran out of shared memory.
group_locks() {	# group_locks SQL -> the row-group locks (class 101) this transaction holds after SQL
	q "BEGIN; $1; SELECT 'got ' || count(*) FROM pg_locks
		WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND objsubid = 101; COMMIT;" | sed -n 's/^got //p'
}
psql_run "CREATE TABLE ugs_gl (id int, v int) USING pgcolumnar;
	SELECT pgcolumnar.set_options('ugs_gl', stripe_row_limit => 1000);
	INSERT INTO ugs_gl SELECT g, 0 FROM generate_series(1, 5000) g;" >/dev/null
check "after 40 UPDATEs of one row in a transaction, the transaction holds one row-group lock, for the group that was there before" \
	"$(group_locks "DO \$\$ BEGIN FOR i IN 1..40 LOOP UPDATE ugs_gl SET v = v + 1 WHERE id = 7; END LOOP; END \$\$")" "1"
check "a DELETE over 5 row groups that the same transaction inserted, in a savepoint too, holds no row-group lock" \
	"$(group_locks "INSERT INTO ugs_gl SELECT g, 1 FROM generate_series(10001, 13000) g; SAVEPOINT s;
		INSERT INTO ugs_gl SELECT g, 1 FROM generate_series(13001, 15000) g; RELEASE s; DELETE FROM ugs_gl WHERE id > 10000")" "0"
check "control: a DELETE over 5 row groups of an earlier transaction holds 5 row-group locks" \
	"$(group_locks "DELETE FROM ugs_gl WHERE id % 1000 = 500 AND id <= 5000")" "5"

check "no backend terminated by signal during the scenarios" \
	"$(( $(logcount 'terminated by signal') - crashes_before ))" "0"

pgc_summary
