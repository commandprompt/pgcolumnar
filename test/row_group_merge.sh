#!/usr/bin/env bash
#
# pgColumnar: pgcolumnar.merge_small_groups merges runs of small, settled row
# groups online (#2254).
#
# Every statement that writes a few rows ends its own row group, so a
# single-row workload stores one row group per row: 2000 autocommit single-row
# INSERTs made 2000 groups and 16 MB, against 1 group and 24 kB after
# pgcolumnar.vacuum, which takes ACCESS EXCLUSIVE. compact_rewrite merges
# nothing: it rewrites only groups with deleted rows. merge_small_groups merges
# runs of physically adjacent, all-visible row groups that are each below
# min_fill of stripe_row_limit, online, and returns how many groups it retired.
#
# The arms follow OffgridwithJD's challenges on #2254: never merge rows another
# transaction may still own; keep an older snapshot's answer; lock a run before
# reading it, so a concurrent DELETE is neither lost nor applied twice; keep a
# projection's answers; do not rewrite an already merged table again; leave
# compact_rewrite's own count alone; merge only adjacent groups, in order.
#
# Usage:  test/row_group_merge.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

sqlstate_of() {	# sqlstate_of SQL -> "ok", or the SQLSTATE of the first error
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
}
settle_horizon() {	# wait until no other session holds a snapshot older than now (as #2293)
	local x i old="SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
	x="$(q "SELECT txid_current() % 4294967296;")"
	old="$old AND (age(backend_xmin) > age('$x'::xid) OR age(backend_xid) > age('$x'::xid))"
	for i in $(seq 1 600); do [ "$(q "$old;")" = "0" ] && return 0; sleep 0.1; done
	echo "NOTE  settle_horizon: a session still holds a snapshot older than xid $x"
}
groups() { q "SELECT count(*) FROM pgcolumnar.stats('$1');"; }
digest() { q "SELECT count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM $1;"; }
IOS="SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
     SET pgcolumnar.enable_index_fetch_penalty = off;"
small_table() {	# small_table NAME N: N autocommit single-row INSERTs, an index, and a settled VACUUM
	psql_run "DROP TABLE IF EXISTS $1 CASCADE; CREATE TABLE $1 (id int, v text) USING pgcolumnar;"
	psql_run "SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000);"
	psql_run "CREATE INDEX ${1}_id ON $1 (id);"
	psql_run "DO \$\$ BEGIN FOR i IN 1..$2 LOOP INSERT INTO $1 VALUES (i, 'v' || i); COMMIT; END LOOP; END \$\$;"
	settle_horizon; psql_run "VACUUM $1;"
}

# ---- the headline: single-row inserts end up in full row groups ----------------

small_table mg 2500
check "premise: 2500 autocommit single-row INSERTs make 2500 row groups" "$(groups mg)" "2500"
before="$(digest mg)"
check "merge_small_groups retires the 2500 small groups" "$(q "SELECT pgcolumnar.merge_small_groups('mg');")" "2500"
check "and leaves the table in at most ceil(2500 / 1000) + 1 = 4 row groups" \
	"$([ "$(groups mg)" -le 4 ] && echo yes || echo "$(groups mg) groups")" "yes"
check "and every row is still there, once, with its value" "$(digest mg)" "$before"
check "and an index-only scan finds every row" \
	"$(q "$IOS SELECT count(*) FROM mg WHERE id > 0;" | tail -1)" "2500"
check "and every row has its own item pointer" "$(q "SELECT count(*) - count(DISTINCT ctid) FROM mg;")" "0"

# ---- 5: no churn ---------------------------------------------------------------

check "a second merge_small_groups on the unchanged table retires nothing" \
	"$(q "SELECT pgcolumnar.merge_small_groups('mg');")" "0"

# The guard against churn is the run total: a run merges only once it holds at
# least min_fill * stripe_row_limit rows. A table that gets a row at a time must
# not have its tail rewritten on every call (OffgridwithJD, review of #2306).
tr=""
for i in 1 2 3; do
	psql_run "INSERT INTO mg VALUES (90000 + $i, 'trickle');"
	tr="$tr$(q "SELECT pgcolumnar.merge_small_groups('mg');"),"
done
check "after a merge, a row at a time then a merge retires nothing, three times over" "$tr" "0,0,0,"

# ---- 6: compact_rewrite's count is unchanged -----------------------------------

small_table cr 600
check "compact_rewrite still counts only groups with deleted rows: on 600 clean small groups, enough to merge, it returns 0" \
	"$(q "SELECT pgcolumnar.compact_rewrite('cr', 0.0, 0);")" "0"

# ---- 1: rows an open transaction owns are never merged away ---------------------

small_table ot 600
OT_FIFO="$PGC_WORKDIR/ot.in"; mkfifo "$OT_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq < "$OT_FIFO" > "$PGC_WORKDIR/ot.out" 2>&1 &
OT_PID=$!; exec 7> "$OT_FIFO"
# the open transaction's row is flushed into a group of its own by its next statement
echo "BEGIN; INSERT INTO ot VALUES (100000, 'open'); SELECT count(*) FROM ot; SELECT 'OT_GROUPS ' || count(*) FROM pgcolumnar.stats('ot');" >&7
for i in $(seq 1 100); do grep -q '^ *OT_GROUPS' "$PGC_WORKDIR/ot.out" && break; sleep 0.1; done
check "premise: the open transaction sees its own row in a row group of its own (601 groups), the others 600" \
	"$(sed -n 's/^ *OT_GROUPS \([0-9]*\).*/\1/p' "$PGC_WORKDIR/ot.out")|$(groups ot)" "601|600"
# A writer holds the storage-row lock in share mode until it commits, and a
# merge needs it exclusively (#2074), so no merge runs beside an open writer:
# it waits pgcolumnar.rewrite_lock_timeout, then stops with 55P03.
check "beside an open writer, merge_small_groups stops with 55P03 once pgcolumnar.rewrite_lock_timeout runs out" \
	"$(sqlstate_of "SET pgcolumnar.rewrite_lock_timeout = 2000; SELECT pgcolumnar.merge_small_groups('ot');")" "55P03"
check "and changes nothing: the 600 committed groups are still there" "$(groups ot)" "600"
echo "COMMIT;" >&7; exec 7>&-; wait $OT_PID
check "once the writer commits, the merge retires all 601 groups, its row's included" \
	"$(q "SELECT pgcolumnar.merge_small_groups('ot');")" "601"
check "and after the merge the writer's row is there exactly once, beside the other 600" \
	"$(q "SELECT count(*) FROM ot WHERE id = 100000;")|$(q "SELECT count(*) FROM ot;")" "1|601"

# ---- 2: an older snapshot keeps its answer -------------------------------------

small_table os 600
psql_run "SELECT pgcolumnar.add_projection('os', 'os_p', ARRAY['id', 'v'], ARRAY['id']);"
check "premise: the table has its projection" "$(q "SELECT count(*) FROM pgcolumnar.projection WHERE storage_id = pgcolumnar.get_storage_id('os') AND projection_id <> 0;")" "1"
OS_FIFO="$PGC_WORKDIR/os.in"; mkfifo "$OS_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XqAt < "$OS_FIFO" > "$PGC_WORKDIR/os.out" 2>&1 &
OS_PID=$!; exec 8> "$OS_FIFO"
os_read() {	# os_read TAG SETTINGS: the old snapshot's count and hash, tagged
	echo "$2 SELECT '$1 ' || count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM os WHERE id > 0; RESET ALL;" >&8
}
echo "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class;" >&8
echo "SET pgcolumnar.enable_projection_scan = on; SELECT 'OS_PROJ_BEFORE ' || count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM os WHERE id BETWEEN 100 AND 300; RESET ALL;" >&8
os_read OS_SEQ_BEFORE "SET pgcolumnar.enable_custom_scan = off;"
for i in $(seq 1 100); do grep -q '^OS_SEQ_BEFORE' "$PGC_WORKDIR/os.out" && break; sleep 0.1; done
check "under the old snapshot, the merge retires the 600 small groups" "$(q "SELECT pgcolumnar.merge_small_groups('os');")" "600"
os_read OS_SEQ "SET pgcolumnar.enable_custom_scan = off;"
os_read OS_CUSTOM "SET pgcolumnar.enable_custom_scan = on;"
os_read OS_IDX "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_indexonlyscan = off; SET pgcolumnar.enable_index_fetch_penalty = off;"
os_read OS_IOS "$IOS"
echo "SET pgcolumnar.enable_projection_scan = on; SELECT 'OS_PROJ ' || count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM os WHERE id BETWEEN 100 AND 300; RESET ALL;" >&8
echo "COMMIT;" >&8; exec 8>&-; wait $OS_PID
OS_WANT="$(sed -n 's/^OS_SEQ_BEFORE //p' "$PGC_WORKDIR/os.out")"
check "premise: the REPEATABLE READ snapshot read 600 rows before the merge" "${OS_WANT%%:*}" "600"
for pair in "OS_SEQ:sequential scan" "OS_CUSTOM:custom scan" "OS_IDX:index scan" "OS_IOS:index-only scan"; do
	tag=${pair%%:*}
	check "a REPEATABLE READ snapshot from before the merge reads the same rows afterwards (${pair#*:})" \
		"$(sed -n "s/^$tag //p" "$PGC_WORKDIR/os.out")" "$OS_WANT"
done

check "a REPEATABLE READ snapshot from before the merge reads the same rows afterwards (projection scan)" \
	"$(sed -n 's/^OS_PROJ //p' "$PGC_WORKDIR/os.out")" "$(sed -n 's/^OS_PROJ_BEFORE //p' "$PGC_WORKDIR/os.out")"

# ---- 4: projections keep their answers -----------------------------------------

PROJ_Q="SELECT count(*) || ':' || md5(string_agg(id || '/' || v, ',' ORDER BY id)) FROM os WHERE id BETWEEN 100 AND 300"
check "premise: the range query plans the projection" \
	"$(q "EXPLAIN (COSTS OFF) $PROJ_Q;" | grep -c 'Columnar Projection: os_p')" "1"
check "after the merge, a projection scan answers as the plain scan does" \
	"$(q "SET pgcolumnar.enable_projection_scan = on; $PROJ_Q;" | tail -1)" \
	"$(q "SET pgcolumnar.enable_projection_scan = off; $PROJ_Q;" | tail -1)"

# ---- 3: a concurrent DELETE is neither lost nor applied twice -------------------
#
# The DELETE starts after merge_small_groups has chosen its runs and before it
# locks them (pgcolumnar.merge_hold_ms), and stays open. The merge must wait for
# it on the group locks, and then read with the delete committed: without the
# locks it would copy the rows the DELETE is removing, retire their groups, and
# bring the rows back once the DELETE commits.
small_table cd 600
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XqAt \
	-c "SET pgcolumnar.merge_hold_ms = 4000; SELECT 'CD_MERGED ' || pgcolumnar.merge_small_groups('cd');" > "$PGC_WORKDIR/cd_merge.out" 2>&1 &
CD_MERGE=$!
# Wait until merge_small_groups chose its runs and entered WaitLatch (#2581).
_cd_saw_ext=0
for i in $(seq 1 200); do
	if [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Extension' AND query LIKE '%merge_small_groups(''cd'')%' AND pid <> pg_backend_pid();")" = "1" ]; then
		_cd_saw_ext=1
		break
	fi
	sleep 0.05
done
CD_FIFO="$PGC_WORKDIR/cd.in"; mkfifo "$CD_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq < "$CD_FIFO" > "$PGC_WORKDIR/cd.out" 2>&1 &
CD_PID=$!; exec 9> "$CD_FIFO"
if [ "$_cd_saw_ext" = "1" ]; then
	echo "BEGIN; DELETE FROM cd WHERE id BETWEEN 100 AND 149; SELECT 'CD_HELD';" >&9
	for i in $(seq 1 100); do grep -q CD_HELD "$PGC_WORKDIR/cd.out" && break; sleep 0.1; done
	# Wait until the merge wakes from its hold and blocks on our group lock (or finishes).
	for i in $(seq 1 200); do
		_st="$(q "SELECT coalesce(max(CASE WHEN wait_event_type = 'Lock' THEN 'lock' ELSE 'run' END), 'done') FROM pg_stat_activity WHERE query LIKE '%merge_small_groups(''cd'')%' AND pid <> pg_backend_pid();")"
		[ "$_st" = "lock" ] || [ "$_st" = "done" ] && break
		sleep 0.1
	done
	echo "COMMIT;" >&9
fi
exec 9>&-; wait $CD_PID; wait $CD_MERGE
check "premise: the DELETE ran during the merge's hold, and both finished" \
	"$(grep -c CD_HELD "$PGC_WORKDIR/cd.out")|$(grep -c '^CD_MERGED [0-9]' "$PGC_WORKDIR/cd_merge.out")" "1|1"
check "a DELETE that starts after the merge chose its runs is neither lost nor applied twice" \
	"$(q "SELECT count(*) || ':' || count(*) FILTER (WHERE id BETWEEN 100 AND 149) FROM cd;")" "550:0"
check "and an index-only scan agrees" "$(q "$IOS SELECT count(*) FROM cd WHERE id > 0;" | tail -1)" "550"

# ---- the visibility map of the merged groups -----------------------------------
#
# Groups of 700 rows cover whole blocks of 291 row numbers, which VACUUM sets
# all-visible. A merge
# gives their rows new numbers, so the old blocks' bits must be cleared, or an
# index-only scan counts the old index entries as well as the new ones.
psql_run "DROP TABLE IF EXISTS vg CASCADE; CREATE TABLE vg (id int, v text) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('vg', stripe_row_limit => 2000);"
psql_run "CREATE INDEX vg_id ON vg (id);"
for b in 0 1 2 3; do psql_run "INSERT INTO vg SELECT g, 'v' || g FROM generate_series($((b * 700 + 1)), $((b * 700 + 700))) g;"; done
settle_horizon; psql_run "VACUUM vg;"
check "premise: VACUUM marked blocks of the 700-row groups all-visible" \
	"$(q "SELECT count(*) > 0 FROM (SELECT DISTINCT (ctid::text::point)[0]::int AS b FROM vg) s WHERE pgcolumnar.vm_is_visible('vg', b);")" "t"
check "the merge retires the four 700-row groups" "$(q "SELECT pgcolumnar.merge_small_groups('vg', 0.5);")" "4"
check "after the merge, an index-only scan counts every row once" "$(q "$IOS SELECT count(*) FROM vg WHERE id > 0;" | tail -1)" "2800"

# ---- 7: adjacency and order ------------------------------------------------------
#
# Two runs of 600 one-row groups with a full group of 1000 between them. Each run
# merges into groups written at the end of the table, with new row numbers, so
# ctid order no longer follows id across the table; it does within each merged
# group, and the full group is not touched (OffgridwithJD, review of #2306).
small_table ad 600
psql_run "INSERT INTO ad SELECT g, 'bulk' || g FROM generate_series(1001, 2000) g;"
psql_run "DO \$\$ BEGIN FOR i IN 2001..2600 LOOP INSERT INTO ad VALUES (i, 'v' || i); COMMIT; END LOOP; END \$\$;"
settle_horizon; psql_run "VACUUM ad;"
AD_FULL="SELECT string_agg(group_number || ':' || first_row_number, ',' ORDER BY group_number) FROM pgcolumnar.row_group
         WHERE storage_id = pgcolumnar.get_storage_id('ad') AND row_count = 1000"
ad_full_before="$(q "$AD_FULL;")"
check "the merge retires both runs of 600 small groups" "$(q "SELECT pgcolumnar.merge_small_groups('ad');")" "1200"
check "the full group between the two runs is not touched, and no other group of 1000 rows appears" \
	"$(q "$AD_FULL;")" "$ad_full_before"
check "within each merged group, item-pointer order follows id" \
	"$(q "SELECT count(*) FROM (
	        SELECT id, lag(id) OVER (PARTITION BY g.group_number ORDER BY r.rn) AS p
	        FROM (SELECT id, ((ctid::text::point)[0]::bigint * 291 + (ctid::text::point)[1]::bigint - 1) AS rn FROM ad) r
	        JOIN pgcolumnar.row_group g ON g.storage_id = pgcolumnar.get_storage_id('ad')
	         AND r.rn >= g.first_row_number AND r.rn < g.first_row_number + g.row_count
	        WHERE g.row_count <> 1000) s WHERE id < p;")" "0"

# ---- a merge of two runs does not deadlock a writer -------------------------------
#
# A merge of several runs locks every group of every run before it writes any.
# Locking run B only after writing run A held the storage-row lock while it waited
# for a group lock, the wait lock_rewrite_groups exists to prevent: a writer that
# holds a group lock in run B and then inserts was killed with 40P01 (OffgridwithJD,
# review of #2306).
small_table dl 600
psql_run "INSERT INTO dl SELECT g, 'bulk' || g FROM generate_series(1001, 2000) g;"
psql_run "DO \$\$ BEGIN FOR i IN 2001..2600 LOOP INSERT INTO dl VALUES (i, 'v' || i); COMMIT; END LOOP; END \$\$;"
settle_horizon; psql_run "VACUUM dl;"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XqAt \
	-c "SET pgcolumnar.merge_hold_ms = 4000; SELECT 'DL_MERGED ' || pgcolumnar.merge_small_groups('dl');" > "$PGC_WORKDIR/dl_merge.out" 2>&1 &
DL_MERGE=$!
# Wait until merge_small_groups chose both runs and entered WaitLatch (#2581).
_dl_saw_ext=0
for i in $(seq 1 200); do
	if [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Extension' AND query LIKE '%merge_small_groups(''dl'')%' AND pid <> pg_backend_pid();")" = "1" ]; then
		_dl_saw_ext=1
		break
	fi
	sleep 0.05
done
DL_FIFO="$PGC_WORKDIR/dl.in"; mkfifo "$DL_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XqAt -v VERBOSITY=sqlstate < "$DL_FIFO" > "$PGC_WORKDIR/dl.out" 2>&1 &
DL_PID=$!; exec 6> "$DL_FIFO"
if [ "$_dl_saw_ext" = "1" ]; then
	echo "BEGIN; DELETE FROM dl WHERE id = 2300; SELECT count(*) FROM dl; SELECT 'DL_DELETED';" >&6
	for i in $(seq 1 100); do grep -q '^DL_DELETED' "$PGC_WORKDIR/dl.out" && break; sleep 0.1; done
	# Wait until the merge wakes from its hold and blocks on our group lock (or finishes).
	for i in $(seq 1 200); do
		_st="$(q "SELECT coalesce(max(CASE WHEN wait_event_type = 'Lock' THEN 'lock' ELSE 'run' END), 'done') FROM pg_stat_activity WHERE query LIKE '%merge_small_groups(''dl'')%' AND pid <> pg_backend_pid();")"
		[ "$_st" = "lock" ] || [ "$_st" = "done" ] && break
		sleep 0.1
	done
	echo "SET LOCAL lock_timeout = '30s'; INSERT INTO dl VALUES (30000, 'x'); SELECT 'DL_INSERTED'; COMMIT;" >&6
fi
exec 6>&-; wait $DL_PID; wait $DL_MERGE
check "premise: the writer deleted a row of the second run while the merge held" "$(grep -c '^DL_DELETED' "$PGC_WORKDIR/dl.out")" "1"
check "a writer holding a group of the second run, then inserting, is not killed by a deadlock with the merge" \
	"$(grep -c '^DL_INSERTED' "$PGC_WORKDIR/dl.out")|$(grep -c '40P01' "$PGC_WORKDIR/dl.out")" "1|0"
check "and the merge finishes" "$(grep -c '^DL_MERGED [0-9]' "$PGC_WORKDIR/dl_merge.out")" "1"
check "and every row is there once: the deleted row gone, the inserted row present" \
	"$(q "SELECT count(*) || ':' || count(DISTINCT id) || ':' || count(*) FILTER (WHERE id IN (2300, 30000)) FROM dl;")" "2200:2200:1"

# ---- the merging transaction's own snapshot ---------------------------------------
#
# A merge in a REPEATABLE READ transaction reads with a snapshot taken after its
# locks. A DELETE that committed after the transaction's snapshot would then be
# merged away for the transaction's later reads: the merge refuses with 40001
# instead (refuse_rewrite_past_snapshot; OffgridwithJD, review of #2306).
small_table rs 600
RS_FIFO="$PGC_WORKDIR/rs.in"; mkfifo "$RS_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XqAt -v VERBOSITY=sqlstate < "$RS_FIFO" > "$PGC_WORKDIR/rs.out" 2>&1 &
RS_PID=$!; exec 5> "$RS_FIFO"
echo "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 'RS_BEFORE ' || count(*) FROM rs;
      SET LOCAL pgcolumnar.merge_hold_ms = 5000; SELECT 'RS_MERGED ' || pgcolumnar.merge_small_groups('rs');" >&5
# Wait until merge_small_groups chose candidates and entered WaitLatch (#2581).
# Fail closed: if Extension was never observed, skip the DELETE so the merge
# does not raise 40001 and the arm fails red.
_rs_saw_ext=0
for i in $(seq 1 200); do
	if [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Extension' AND query LIKE '%merge_small_groups(''rs'')%' AND pid <> pg_backend_pid();")" = "1" ]; then
		_rs_saw_ext=1
		break
	fi
	sleep 0.05
done
[ "$_rs_saw_ext" = "1" ] && psql_run "DELETE FROM rs WHERE id <= 10;"
echo "ROLLBACK;" >&5; exec 5>&-; wait $RS_PID
check "premise: the REPEATABLE READ transaction read 600 rows before the merge" "$(sed -n 's/^RS_BEFORE //p' "$PGC_WORKDIR/rs.out")" "600"
check "a merge in a REPEATABLE READ transaction refuses with 40001 when a DELETE committed after its snapshot" \
	"$(grep -c 'ERROR: *40001' "$PGC_WORKDIR/rs.out")|$(grep -c '^RS_MERGED' "$PGC_WORKDIR/rs.out")" "1|0"
check "and the DELETE stands: 590 rows remain" "$(q "SELECT count(*) FROM rs;")" "590"

# ---- an open DELETE's group is worked around ---------------------------------------
#
# A DELETE not yet committed flushes its mark at the end of its statement, so its
# group is not all-visible and is not a candidate. The merge takes the other 597
# groups and does not wait for the DELETE (OffgridwithJD, review of #2306).
small_table od 600
OD_FIFO="$PGC_WORKDIR/od.in"; mkfifo "$OD_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XqAt < "$OD_FIFO" > "$PGC_WORKDIR/od.out" 2>&1 &
OD_PID=$!; exec 4> "$OD_FIFO"
echo "BEGIN; DELETE FROM od WHERE id = 3; SELECT 'OD_HELD';" >&4
for i in $(seq 1 100); do grep -q '^OD_HELD' "$PGC_WORKDIR/od.out" && break; sleep 0.1; done
check "beside an open DELETE, the merge retires the other groups without waiting for it" \
	"$(q "SET pgcolumnar.rewrite_lock_timeout = 15000; SELECT pgcolumnar.merge_small_groups('od');" | tail -1)" "597"
echo "COMMIT;" >&4; exec 4>&-; wait $OD_PID
check "and once the DELETE commits, 599 rows remain" "$(q "SELECT count(*) FROM od;")" "599"

# ---- a pending deferred trigger event (#2288) --------------------------------------
psql_run "DROP TABLE IF EXISTS pt CASCADE; CREATE TABLE pt (id int, v text,
            CONSTRAINT pt_u UNIQUE (id) DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar;
          SELECT pgcolumnar.set_options('pt', stripe_row_limit => 1000);"
psql_run "DO \$\$ BEGIN FOR i IN 1..600 LOOP INSERT INTO pt VALUES (i, 'v' || i); COMMIT; END LOOP; END \$\$;"
settle_horizon; psql_run "VACUUM pt;"
check "a merge in a transaction with a pending deferred unique check refuses with 55006" \
	"$(sqlstate_of "BEGIN; INSERT INTO pt VALUES (5, 'dup'); SELECT pgcolumnar.merge_small_groups('pt'); COMMIT;")" "55006"

# ---- the function's limits ---------------------------------------------------------

psql_run "DROP ROLE IF EXISTS mg_other; CREATE ROLE mg_other LOGIN;"
psql_run "GRANT USAGE ON SCHEMA pgcolumnar TO mg_other; GRANT SELECT, INSERT, DELETE ON mg TO mg_other;"
psql_run "DROP TABLE IF EXISTS mg_heap; CREATE TABLE mg_heap (id int);"
check "premise: the role can read the table it may not merge" \
	"$(sqlstate_of "SET ROLE mg_other; SELECT count(*) FROM mg;")" "ok"
check "a role that does not own the table may not merge it (42501)" \
	"$(sqlstate_of "SET ROLE mg_other; SELECT pgcolumnar.merge_small_groups('mg');")" "42501"
check "a NULL table name is refused (22004)" "$(sqlstate_of "SELECT pgcolumnar.merge_small_groups(NULL);")" "22004"
check "min_fill 0 is refused (22023)" "$(sqlstate_of "SELECT pgcolumnar.merge_small_groups('mg', 0);")" "22023"
check "min_fill 1, the upper bound, is accepted" "$(sqlstate_of "SELECT pgcolumnar.merge_small_groups('mg', 1);")" "ok"
check "min_fill above 1 is refused (22023)" "$(sqlstate_of "SELECT pgcolumnar.merge_small_groups('mg', 1.5);")" "22023"
check "a table that is not columnar is refused (42809)" "$(sqlstate_of "SELECT pgcolumnar.merge_small_groups('mg_heap');")" "42809"

pgc_summary
