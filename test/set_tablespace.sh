#!/usr/bin/env bash
#
# pgColumnar: ALTER TABLE ... SET TABLESPACE moves a columnar table (#2102).
#
# The table access method's relation_copy_data callback raised "relation copy
# (ALTER TABLE SET TABLESPACE) is not supported yet", for a full table and an
# empty one alike. ALTER TABLE ALL IN TABLESPACE failed on the first columnar
# table it reached, so the heap tables beside it did not move either.
#
# What a move has to carry, measured from the source rather than assumed:
#
#   - Every page is in the main fork: the metapage, the column chunks of the
#     table AND of each projection (a projection has a storage id of its own but
#     writes into the base relation's file), and nothing in any other fork.
#   - Every catalog row is keyed by the 64-bit storage id, which lives in the
#     metapage, or by the relation's oid. No catalog names the relfilenode.
#
# So a byte copy of the forks, the way core copies a heap
# (heapam_relation_copy_data: flush the shared buffers, RelationCopyStorage per
# fork, which WAL-logs each page with log_newpage, then RelationDropStorage),
# keeps the storage id and every row that hangs off it. These arms assert that
# from the outside: the rows (by md5 against a heap copy), the storage id, the
# indexes, a projection, the files the move leaves behind, a rollback, writes
# after the move, a physical standby and an immediate stop.
#
# The standby is what holds the WAL. After an immediate stop the copied file is
# still in the kernel's page cache, so the restarted server reads it whether or
# not the copy was WAL-logged. A standby has its own files: the moved table
# reaches them only through the copy's WAL. Its tablespaces are mapped to
# directories of its own with pg_basebackup -T, so it cannot read the primary's.
#
# The moves run without a CHECKPOINT first, so the table's pages are still dirty
# in shared buffers. A copy that reads the file without flushing them loses the
# last writes.
#
# The pytest twin is test/pytest/test_set_tablespace.py, with the same check names.
#
# Usage:  test/set_tablespace.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

SB_DIR="$PGC_WORKDIR/standby"
SB_LOG="$PGC_WORKDIR/standby.log"
SB_PORT=""

# "ok", or the SQLSTATE the statement failed with
state() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-At -v VERBOSITY=sqlstate -v ON_ERROR_STOP=1 -c "$1" 2>&1)" && { echo ok; return; }
	sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
}

# a multi-statement script in one session, values only, errors shown
qx() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -q -At -v ON_ERROR_STOP=1 -c "$1" 2>&1
}

TS_SQL="SELECT coalesce((SELECT spcname FROM pg_tablespace WHERE oid = c.reltablespace), 'pg_default')
	FROM pg_class c WHERE c.oid = '%s'::regclass"
ts_of() { q "$(printf "$TS_SQL" "$1")"; }
md5_sql() { echo "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM $1 t"; }
md5_of() { q "$(md5_sql "$1")"; }
cnt() { q "SELECT count(*) || '|' || coalesce(sum(id), 0) FROM $1"; }

# "files|bytes" in this database's directory of tablespace $1
ts_files() {
	q "SELECT count(f) || '|' || coalesce(sum((pg_stat_file(d || '/' || f)).size), 0)
		FROM (SELECT 'pg_tblspc/' || t.oid || '/' || v || '/' || db.oid AS d
		      FROM pg_tablespace t, pg_database db, pg_ls_dir('pg_tblspc/' || t.oid) v
		      WHERE t.spcname = '$1' AND db.datname = current_database()) s
		LEFT JOIN LATERAL pg_ls_dir(s.d, true, false) f ON true"
}

# "yes" when the plan of $1, with sequential and custom scans off, reads an index
index_used() {
	local plan
	plan="$(qx "SET enable_seqscan = off; SET pgcolumnar.enable_custom_scan = off; EXPLAIN (COSTS OFF) $1")"
	grep -qE 'Index (Only )?Scan|Bitmap Index Scan' <<<"$plan" && echo yes || echo "no: $(tr '\n' ' ' <<<"$plan")"
}
by_index() { qx "SET enable_seqscan = off; SET pgcolumnar.enable_custom_scan = off; $1"; }

for ts in stsa stsb stsc; do
	pgc_pg "mkdir -p -m 700 '$PGC_WORKDIR/$ts'"
	psql_run "CREATE TABLESPACE $ts LOCATION '$PGC_WORKDIR/$ts';" >/dev/null
done

# --- 1. an empty table ------------------------------------------------------

psql_run "CREATE TABLE st_empty (id int) USING pgcolumnar;" >/dev/null
check "an empty table moves to another tablespace" \
	"$(state "ALTER TABLE st_empty SET TABLESPACE stsa")|$(ts_of st_empty)|$(cnt st_empty)" "ok|stsa|0|0"
psql_run "INSERT INTO st_empty SELECT generate_series(1, 1000);" >/dev/null
check "and takes rows in its new tablespace" "$(cnt st_empty)" "1000|500500"
check "and moves back to pg_default with them" \
	"$(state "ALTER TABLE st_empty SET TABLESPACE pg_default")|$(ts_of st_empty)|$(cnt st_empty)" \
	"ok|pg_default|1000|500500"

# --- 2. several row groups, deletes, compared with a heap copy --------------

psql_run "CREATE TABLE st_main (id int, a int, t text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('st_main', stripe_row_limit => 10000);" >/dev/null
psql_run "INSERT INTO st_main SELECT g, g % 97, 'v' || g FROM generate_series(1, 60000) g;
	DELETE FROM st_main WHERE id % 7 = 0;
	CREATE INDEX st_main_id ON st_main (id);
	CREATE TABLE st_heap (id int, a int, t text) USING heap;
	INSERT INTO st_heap SELECT * FROM st_main;
	CREATE INDEX st_heap_id ON st_heap (id);" >/dev/null
check "premise: the table spans six row groups and has deleted rows" \
	"$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('st_main')")|$(cnt st_main)" \
	"6|$(q "SELECT count(*) || '|' || sum(g) FROM generate_series(1, 60000) g WHERE g % 7 <> 0")"
check "premise: the heap copy holds the same rows" "$(md5_of st_heap)" "$(md5_of st_main)"

sid_before="$(q "SELECT pgcolumnar.get_storage_id('st_main')")"
rfn_before="$(q "SELECT relfilenode FROM pg_class WHERE oid = 'st_main'::regclass")"
check "a table of several row groups with deletes moves, and reads the same rows as its heap copy" \
	"$(state "ALTER TABLE st_main SET TABLESPACE stsa")|$(ts_of st_main)|$(md5_of st_main)" \
	"ok|stsa|$(md5_of st_heap)"
sid_after="$(q "SELECT pgcolumnar.get_storage_id('st_main')")"
rfn_after="$(q "SELECT relfilenode FROM pg_class WHERE oid = 'st_main'::regclass")"
check "the move gives the table a new file and keeps its storage id" \
	"$([ -n "$rfn_after" ] && [ "$rfn_after" != "$rfn_before" ] && echo new || echo "same:$rfn_before->$rfn_after")|$([ -n "$sid_after" ] && [ "$sid_after" = "$sid_before" ] && echo kept || echo "changed:$sid_before->$sid_after")" \
	"new|kept"
FILTER="SELECT count(*) || '|' || sum(id) FROM %s WHERE a = 5 AND id > 30000"
check "a filtered read after the move matches heap" \
	"$(q "$(printf "$FILTER" st_main)")" "$(q "$(printf "$FILTER" st_heap)")"

# --- 3. indexes -------------------------------------------------------------

RANGE="SELECT count(*) || '|' || sum(a) FROM %s WHERE id BETWEEN 1000 AND 3000"
check "the index stays where it was and still finds rows after the move" \
	"$(ts_of st_main_id)|$(index_used "$(printf "$RANGE" st_main)")|$(by_index "$(printf "$RANGE" st_main)")" \
	"pg_default|yes|$(q "$(printf "$RANGE" st_heap)")"
check "SET TABLESPACE on the index moves it where asked, and it still answers" \
	"$(state "ALTER INDEX st_main_id SET TABLESPACE stsb")|$(ts_of st_main_id)|$(index_used "$(printf "$RANGE" st_main)")|$(by_index "$(printf "$RANGE" st_main)")" \
	"ok|stsb|yes|$(q "$(printf "$RANGE" st_heap)")"

# --- 4. a second move, and the files the first tablespace keeps -------------

before="$(ts_files stsa)"
check "the first move leaves the table's files in the tablespace it moved to" \
	"$(awk -F'|' '{ print ($1 >= 1 && $2 > 0) ? "yes" : "no:" $0 }' <<<"$before")" "yes"
check "a second move, between two tablespaces, keeps the rows" \
	"$(state "ALTER TABLE st_main SET TABLESPACE stsb")|$(ts_of st_main)|$(md5_of st_main)" \
	"ok|stsb|$(md5_of st_heap)"
# Core empties the old main fork at commit and unlinks it at the next checkpoint
# (mdunlink); the other forks go at commit.
check "at commit the files left in the old tablespace hold no bytes" "$(ts_files stsa | cut -d'|' -f2)" "0"
psql_run "CHECKPOINT;" >/dev/null
check "after a checkpoint the old tablespace holds no files" "$(ts_files stsa)" "0|0"

# --- 5. a projection --------------------------------------------------------

PROJ_MD5="SELECT md5(string_agg(x::text, '' ORDER BY x::text)) FROM pgcolumnar.read_projection('st_proj', 'st_p') x"
PROJ_N="SELECT count(*) FROM pgcolumnar.read_projection('st_proj', 'st_p')"
psql_run "CREATE TABLE st_proj (id int, a int, b text) USING pgcolumnar;
	SELECT pgcolumnar.add_projection('st_proj', 'st_p', ARRAY['a', 'b'], ARRAY['a']);
	INSERT INTO st_proj SELECT g, g % 50, 'b' || g FROM generate_series(1, 20000) g;" >/dev/null
proj_before="$(q "$PROJ_MD5")"
check "premise: the projection holds the table's rows before the move" \
	"$(q "$PROJ_N")|$([ -n "$proj_before" ] && echo hashed || echo empty)" "20000|hashed"
check "a projection reads the same rows after the move" \
	"$(state "ALTER TABLE st_proj SET TABLESPACE stsb")|$(ts_of st_proj)|$(q "$PROJ_N")|$(q "$PROJ_MD5")" \
	"ok|stsb|20000|$proj_before"
psql_run "INSERT INTO st_proj SELECT g, g % 50, 'b' || g FROM generate_series(20001, 25000) g;" >/dev/null
check "and keeps up with rows written after the move" \
	"$(q "$PROJ_N")|$(cnt st_proj)" "25000|25000|312512500"

# --- 6. ALTER TABLE ALL IN TABLESPACE ---------------------------------------

psql_run "CREATE TABLE st_all_c (id int) USING pgcolumnar TABLESPACE stsc;
	INSERT INTO st_all_c SELECT generate_series(1, 3000);
	CREATE TABLE st_all_h (id int) USING heap TABLESPACE stsc;
	INSERT INTO st_all_h SELECT generate_series(1, 2000);" >/dev/null
check "ALTER TABLE ALL IN TABLESPACE moves a columnar table and the heap table beside it" \
	"$(state "ALTER TABLE ALL IN TABLESPACE stsc SET TABLESPACE pg_default")|$(ts_of st_all_c)|$(ts_of st_all_h)|$(cnt st_all_c)|$(cnt st_all_h)" \
	"ok|pg_default|pg_default|3000|4501500|2000|2001000"

# --- 6b. the visibility-map fork moves too -----------------------------------
#
# columnar_visibilitymap.c keeps all-visible bits in the stock visibility-map
# fork. Copying only the main fork loses every bit with no wrong answer, so
# only a read of the bits themselves can tell (jdatcmd's review of #2311).
VM_SQL="SELECT count(*) FILTER (WHERE pgcolumnar.vm_is_visible('st_vm', b)) FROM generate_series(1, 9) b"
psql_run "CREATE TABLE st_vm (id int) USING pgcolumnar;
	INSERT INTO st_vm SELECT generate_series(1, 3000);" >/dev/null
psql_run "VACUUM st_vm;" >/dev/null
check "premise: VACUUM leaves blocks 1 to 9 of the table all-visible before the move" "$(q "$VM_SQL")" "9"
check "the visibility-map fork moves with the table: its all-visible bits read the same after the move" \
	"$(state "ALTER TABLE st_vm SET TABLESPACE stsa")|$(ts_of st_vm)|$(q "$VM_SQL")" "ok|stsa|9"

# --- 7. rollback ------------------------------------------------------------

psql_run "CREATE TABLE st_rb (id int, v text) USING pgcolumnar;
	INSERT INTO st_rb SELECT g, 'r' || g FROM generate_series(1, 10000) g;" >/dev/null
rb_md5="$(md5_of st_rb)"
rb_path="$(q "SELECT pg_relation_filepath('st_rb')")"
check "inside the moving transaction the table reads its rows from the new tablespace" \
	"$(qx "BEGIN; ALTER TABLE st_rb SET TABLESPACE stsa; $(printf "$TS_SQL" st_rb); $(md5_sql st_rb); ROLLBACK;" | tr '\n' '|')" \
	"stsa|$rb_md5|"
check "a move rolled back leaves the table where it was, readable" \
	"$(ts_of st_rb)|$(q "SELECT pg_relation_filepath('st_rb')")|$(md5_of st_rb)" "pg_default|$rb_path|$rb_md5"

psql_run "CREATE TABLE st_tx (id int) USING pgcolumnar;" >/dev/null
qx "BEGIN; INSERT INTO st_tx SELECT generate_series(1, 5000);
	ALTER TABLE st_tx SET TABLESPACE stsa;
	INSERT INTO st_tx SELECT generate_series(5001, 10000); COMMIT;" | sed 's/^/  -- /'
check "rows written before and after a move in one transaction are all kept" \
	"$(ts_of st_tx)|$(cnt st_tx)" "stsa|10000|50005000"
# The read inside the savepoint writes out the rows buffered before it, under the
# savepoint and into the new file. Its rollback takes them, and the buffer is
# written again at commit, into the old file.
qx "BEGIN; INSERT INTO st_tx SELECT generate_series(10001, 15000); SAVEPOINT s;
	ALTER TABLE st_tx SET TABLESPACE stsb;
	INSERT INTO st_tx SELECT generate_series(15001, 20000);
	SELECT count(*) FROM st_tx; ROLLBACK TO s;
	INSERT INTO st_tx SELECT generate_series(20001, 25000); COMMIT;" | sed 's/^/  -- /'
check "a move rolled back to a savepoint keeps the rows written around it" \
	"$(ts_of st_tx)|$(cnt st_tx)" "stsa|20000|$(q "SELECT sum(g) FROM generate_series(1, 25000) g WHERE g <= 15000 OR g > 20000")"
check "TRUNCATE after the move leaves an empty table in its tablespace that takes rows" \
	"$(state "TRUNCATE st_tx")|$(cnt st_tx)|$(state "INSERT INTO st_tx SELECT generate_series(1, 100)")|$(ts_of st_tx)|$(cnt st_tx)" \
	"ok|0|0|ok|stsa|100|5050"

# --- 8. writes after the move -----------------------------------------------

for t in st_main st_heap; do
	psql_run "INSERT INTO $t SELECT g, g % 97, 'n' || g FROM generate_series(60001, 70000) g;
		UPDATE $t SET a = a + 1000, t = t || '-u' WHERE id % 11 = 0;
		DELETE FROM $t WHERE id % 13 = 0;" >/dev/null
	psql_run "VACUUM $t;" >/dev/null
done
check "INSERT, UPDATE, DELETE and VACUUM after the move read the same as heap" \
	"$(ts_of st_main)|$(md5_of st_main)" "stsb|$(md5_of st_heap)"
RANGE2="SELECT count(*) || '|' || sum(a) FROM %s WHERE id BETWEEN 59000 AND 61000"
check "the index answers for the rows written after the move" \
	"$(index_used "$(printf "$RANGE2" st_main)")|$(by_index "$(printf "$RANGE2" st_main)")" \
	"yes|$(q "$(printf "$RANGE2" st_heap)")"
# pgcolumnar.vacuum() rewrites into a new relfilenode through
# relation_set_new_filelocator, which must create it in the table's tablespace.
rfn_before="$(q "SELECT relfilenode FROM pg_class WHERE oid = 'st_main'::regclass")"
vac="$(state "SELECT pgcolumnar.vacuum('st_main')")"
rfn_after="$(q "SELECT relfilenode FROM pg_class WHERE oid = 'st_main'::regclass")"
check "a rewrite after the move keeps the table in its new tablespace" \
	"$vac|$([ -n "$rfn_after" ] && [ "$rfn_after" != "$rfn_before" ] && echo rewritten || echo "not rewritten:$rfn_before->$rfn_after")|$(ts_of st_main)|$(md5_of st_main)" \
	"ok|rewritten|stsb|$(md5_of st_heap)"

# --- 9. a physical standby, then an immediate stop --------------------------

sb_q() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$SB_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>/dev/null || true
}
sb_stop() { [ -d "$SB_DIR" ] && pgc_pg "pg_ctl -D '$SB_DIR' stop -m immediate -w" >/dev/null 2>&1 || true; }
st_teardown() { local _rc=$?; sb_stop; pgc_exit_accounting; pgc_teardown; return $_rc; }
trap st_teardown EXIT

SB_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
maps=""
for ts in stsa stsb stsc; do
	pgc_pg "mkdir -p -m 700 '$PGC_WORKDIR/sb_$ts'"
	maps="$maps -T '$PGC_WORKDIR/$ts=$PGC_WORKDIR/sb_$ts'"
done
pgc_pg "pg_basebackup -h 127.0.0.1 -p $PGC_PORT -U postgres -D '$SB_DIR' -R -C -S st_standby -X stream -c fast $maps" \
	>"$PGC_WORKDIR/basebackup.log" 2>&1 || sed 's/^/  basebackup: /' "$PGC_WORKDIR/basebackup.log"
pgc_pg "sed -i 's/^port=.*/port=$SB_PORT/' '$SB_DIR/postgresql.conf'" >/dev/null 2>&1
pgc_pg "pg_ctl -D '$SB_DIR' -l '$SB_LOG' -t 120 start -w" >/dev/null 2>&1
for _i in $(seq 1 120); do [ "$(sb_q 'SELECT 1')" = 1 ] && break; sleep 0.5; done

stsa_oid="$(q "SELECT oid FROM pg_tablespace WHERE spcname = 'stsa'")"
check "premise: the standby is in recovery, with its own copy of the tablespace" \
	"$(sb_q 'SELECT pg_is_in_recovery()')|$(pgc_pg "readlink '$SB_DIR/pg_tblspc/$stsa_oid'" 2>/dev/null)" \
	"t|$PGC_WORKDIR/sb_stsa"

# Polled, three minutes: a slow standby is not a broken one.
sync_standby() {
	local target i
	target="$(q "SELECT pg_current_wal_lsn()")"
	for i in $(seq 1 360); do
		[ "$(sb_q "SELECT pg_last_wal_replay_lsn() >= '$target'::pg_lsn")" = t ] && return 0
		sleep 0.5
	done
	echo "  the standby did not catch up to $target; last lines of its log:"
	pgc_pg "tail -15 '$SB_LOG'" 2>/dev/null | sed 's/^/    /'
	return 1
}

psql_run "CREATE TABLE st_rep (id int, v text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('st_rep', stripe_row_limit => 10000);
	INSERT INTO st_rep SELECT g, 'p' || g FROM generate_series(1, 40000) g;
	DELETE FROM st_rep WHERE id % 5 = 0;" >/dev/null
rep_md5="$(md5_of st_rep)"
check "a standby replays the move and reads the same rows as the primary" \
	"$(state "ALTER TABLE st_rep SET TABLESPACE stsa")|$(sync_standby && echo synced)|$(sb_q "$(printf "$TS_SQL" st_rep)")|$(sb_q "$(md5_sql st_rep)")" \
	"ok|synced|stsa|$rep_md5"

redo_count() { pgc_pg "grep -c 'database system was not properly shut down' '$PGC_LOGFILE'" 2>/dev/null || true; }
redo_before="$(redo_count)"
moved="$(state "ALTER TABLE st_rep SET TABLESPACE stsb")"
pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m immediate -w" >/dev/null 2>&1
for _a in 1 2 3 4 5 6; do
	pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1 && break
	sleep 2
done
check "premise: the restart ran crash recovery" \
	"$([ "$(redo_count)" -gt "${redo_before:-0}" ] && echo recovered || echo "no recovery: $redo_before -> $(redo_count)")" \
	"recovered"
check "after an immediate stop and restart the moved table reads the same rows" \
	"$moved|$(ts_of st_rep)|$(md5_of st_rep)" "ok|stsb|$rep_md5"

pgc_summary
