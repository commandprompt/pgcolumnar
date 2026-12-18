#!/usr/bin/env bash
#
# pgColumnar: unlogged columnar tables (#2105).
#
# pgcolumnar_relation_set_new_filelocator refused RELPERSISTENCE_UNLOGGED with
# 0A000 "unlogged columnar tables are not supported", so CREATE UNLOGGED TABLE
# ... USING pgcolumnar, ALTER TABLE ... SET UNLOGGED and SET ACCESS METHOD
# pgcolumnar on an unlogged heap table all failed. Staging loads, the workload
# unlogged tables exist for, had to go through heap or a logged columnar table.
#
# What an unlogged columnar table has to do, and what these arms measure:
#
#   - Its file writes no WAL. Measured with pg_waldump --relation over the load,
#     against the same load into a logged columnar table. The catalog rows are
#     ordinary logged heap rows and do write WAL; the arms count the table's own
#     file only.
#   - It has an init fork, WAL-logged at CREATE, so crash recovery can find it.
#   - After an immediate stop core replaces the main fork with the init fork.
#     The catalog rows keyed by the old storage id survive that, because the
#     catalogs are logged. The init fork's metapage names no storage id, so the
#     reset table reads empty, and its first write moves it to a fresh one,
#     deleting the old rows and re-recording the declared projections. The arms
#     assert the table empty and readable, its index empty, its projection, new
#     rows by md5 against heap, the old rows gone, and a second crash.
#   - A clean shutdown keeps the rows; SET LOGGED and SET UNLOGGED keep them, and
#     after SET LOGGED a crash keeps them; a logged columnar table in the same
#     cluster keeps its rows across the crash.
#
# The pytest twin is test/pytest/test_unlogged.py, with the same check names.
#
# Usage:  test/unlogged.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
export PGC_EXTRA_CONF=$'max_prepared_transactions=8\nmax_worker_processes=16'
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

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

md5_sql() { echo "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM $1 t"; }
md5_of() { q "$(md5_sql "$1")"; }
cnt() { q "SELECT count(*) || '|' || coalesce(sum(id), 0) FROM $1"; }
pers() { q "SELECT relpersistence FROM pg_class WHERE oid = '$1'::regclass"; }
am_of() { q "SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = '$1'::regclass"; }
# bytes in the relation's init fork, or "none"
init_bytes() { q "SELECT coalesce((pg_stat_file(pg_relation_filepath('$1') || '_init', true)).size::text, 'none')"; }
sid() { q "SELECT pgcolumnar.get_storage_id('$1')"; }
groups_of_sid() { q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = $1"; }
by_index() { qx "SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off; $1"; }
index_used() {
	local plan
	plan="$(qx "SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off; EXPLAIN (COSTS OFF) $1")"
	grep -qE 'Index (Only )?Scan' <<<"$plan" && echo yes || echo "no: $(tr '\n' ' ' <<<"$plan")"
}
proj_md5() { q "SELECT count(*) || '|' || md5(coalesce(string_agg(x::text, '' ORDER BY x::text), '')) FROM pgcolumnar.read_projection('$1', '$2') x"; }
# the same rows from a heap table, in read_projection's form: values joined by |
heap_proj_md5() { q "SELECT count(*) || '|' || md5(coalesce(string_agg(x, '' ORDER BY x), '')) FROM (SELECT concat_ws('|', $2) AS x FROM $1) s"; }

# tablespace/database/filenode, the form pg_waldump --relation takes
relspec() {
	q "SELECT (SELECT oid FROM pg_tablespace WHERE spcname = 'pg_default') || '/' ||
	          (SELECT oid FROM pg_database WHERE datname = current_database()) || '/' ||
	          pg_relation_filenode('$1')"
}
# WAL records between two LSNs that touch the relation's fork $4
wal_records() {
	pgc_pg "'$PGC_BINDIR/pg_waldump' -p '$PGC_PGDATA/pg_wal' -s '$1' -e '$2' --relation='$3' --fork='$4' 2>/dev/null" \
		| grep -c 'rel ' || true
}
lsn() { q "SELECT pg_current_wal_insert_lsn()"; }
flushed() { q "SELECT pg_current_wal_flush_lsn()"; }

recoveries() { pgc_pg "grep -c 'database system was not properly shut down' '$PGC_LOGFILE'" 2>/dev/null || true; }
restart() {	# restart MODE
	pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m $1 -w" >/dev/null 2>&1
	for _a in 1 2 3 4 5 6; do
		pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1 && break
		sleep 2
	done
	for _a in $(seq 1 60); do
		[ "$(q "SELECT 1")" = "1" ] && break
		sleep 0.5
	done
}

LOAD="SELECT g, g % 97, 'v' || g FROM generate_series(1, 60000) g"
RANGE="SELECT count(*) || '|' || coalesce(sum(a), 0) FROM %s WHERE id BETWEEN 1000 AND 3000"

# --- 1. CREATE UNLOGGED TABLE, DML, an index and a projection, against heap ---

lsn_c0="$(lsn)"
created="$(state "CREATE UNLOGGED TABLE ul (id int, a int, t text) USING pgcolumnar")"
lsn_c1="$(flushed)"
check "CREATE UNLOGGED TABLE USING pgcolumnar makes an unlogged columnar table" \
	"$created|$(pers ul)|$(am_of ul)" "ok|u|pgcolumnar"
check "the unlogged table has an init fork holding an initialised metapage" "$(init_bytes ul)" "16384"
ul_rel="$(relspec ul)"
check "the init fork is WAL-logged when the table is created" \
	"$(awk '{ print ($1 >= 1) ? "logged" : "not logged: " $1 }' <<<"$(wal_records "$lsn_c0" "$lsn_c1" "$ul_rel" init)")" "logged"

psql_run "SELECT pgcolumnar.set_options('ul', stripe_row_limit => 10000);
	CREATE INDEX ul_id ON ul (id);
	SELECT pgcolumnar.add_projection('ul', 'ul_p', ARRAY['a', 'id'], ARRAY['a']);" >/dev/null
psql_run "CREATE TABLE lc (id int, a int, t text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('lc', stripe_row_limit => 10000);
	CREATE TABLE uh (id int, a int, t text) USING heap;
	CREATE INDEX uh_id ON uh (id);" >/dev/null

l0="$(lsn)"; psql_run "INSERT INTO lc $LOAD;" >/dev/null; l1="$(flushed)"
logged_recs="$(wal_records "$l0" "$l1" "$(relspec lc)" main)"
u0="$(lsn)"; psql_run "INSERT INTO ul $LOAD;" >/dev/null; u1="$(flushed)"
unlogged_recs="$(wal_records "$u0" "$u1" "$ul_rel" main)"
check "premise: the same load into a logged columnar table writes WAL for its file" \
	"$(awk '{ print ($1 >= 6) ? "wal" : "no wal: " $1 }' <<<"$logged_recs")" "wal"
check "a bulk load into an unlogged columnar table writes no WAL for its file" \
	"$(cnt ul)|$unlogged_recs" "60000|1800030000|0"

psql_run "INSERT INTO uh $LOAD;
	UPDATE uh SET t = 'u' || id WHERE id % 11 = 0;
	DELETE FROM uh WHERE id % 7 = 0;" >/dev/null
psql_run "UPDATE ul SET t = 'u' || id WHERE id % 11 = 0;
	DELETE FROM ul WHERE id % 7 = 0;" >/dev/null
check "the unlogged table spans several row groups" \
	"$(awk '{ print ($1 >= 6) ? "several" : "only " $1 }' <<<"$(groups_of_sid "$(sid ul)")")" "several"
check "INSERT, UPDATE and DELETE on an unlogged columnar table read the same rows as heap" \
	"$(cnt ul)|$(md5_of ul)" "$(cnt uh)|$(md5_of uh)"
check "an index on the unlogged table answers like heap" \
	"$(index_used "$(printf "$RANGE" ul)")|$(by_index "$(printf "$RANGE" ul)")" "yes|$(q "$(printf "$RANGE" uh)")"
check "a projection on the unlogged table holds its rows" \
	"$(proj_md5 ul ul_p)" "$(heap_proj_md5 uh "a, id")"

# --- 2. conversions ---------------------------------------------------------

psql_run "CREATE UNLOGGED TABLE uheap (id int, a int, t text);
	INSERT INTO uheap $LOAD;
	CREATE TABLE lconv (id int, a int, t text) USING pgcolumnar;
	INSERT INTO lconv $LOAD;" >/dev/null
psql_run "CREATE UNLOGGED TABLE uconv (id int, a int, t text) USING pgcolumnar;
	INSERT INTO uconv $LOAD;" >/dev/null
load_md5="$(md5_of uheap)"
check "SET LOGGED keeps the rows of an unlogged columnar table and makes it permanent" \
	"$(state "ALTER TABLE uconv SET LOGGED")|$(pers uconv)|$(init_bytes uconv)|$(md5_of uconv)" "ok|p|none|$load_md5"
check "SET UNLOGGED keeps the rows and makes it unlogged again" \
	"$(state "ALTER TABLE uconv SET UNLOGGED")|$(pers uconv)|$(init_bytes uconv)|$(md5_of uconv)" "ok|u|16384|$load_md5"
check "SET ACCESS METHOD pgcolumnar converts an unlogged heap table" \
	"$(state "ALTER TABLE uheap SET ACCESS METHOD pgcolumnar")|$(pers uheap)|$(am_of uheap)|$(md5_of uheap)" \
	"ok|u|pgcolumnar|$load_md5"
check "a logged columnar table goes to SET UNLOGGED and back to SET LOGGED with its rows" \
	"$(state "ALTER TABLE lconv SET UNLOGGED")|$(pers lconv)|$(state "ALTER TABLE lconv SET LOGGED")|$(pers lconv)|$(md5_of lconv)" \
	"ok|u|ok|p|$load_md5"

# --- 3. a clean shutdown and restart ----------------------------------------

ul_md5="$(md5_of ul)"
restart fast
check "a clean shutdown and restart keeps the unlogged table's rows, index and projection" \
	"$(md5_of ul)|$(by_index "$(printf "$RANGE" ul)")|$(proj_md5 ul ul_p)" \
	"$ul_md5|$(q "$(printf "$RANGE" uh)")|$(heap_proj_md5 uh "a, id")"

# --- 4. an immediate stop ---------------------------------------------------

psql_run "CREATE UNLOGGED TABLE uhc (id int);
	INSERT INTO uhc SELECT generate_series(1, 100);
	CREATE TABLE upart (id int, a int, t text) PARTITION BY RANGE (id);" >/dev/null
psql_run "CREATE UNLOGGED TABLE upart_1 PARTITION OF upart FOR VALUES FROM (1) TO (30001) USING pgcolumnar;
	CREATE UNLOGGED TABLE upart_2 PARTITION OF upart FOR VALUES FROM (30001) TO (60001) USING pgcolumnar;
	INSERT INTO upart $LOAD;" >/dev/null
psql_run "CREATE UNLOGGED TABLE upc (id int, t text) USING pgcolumnar;" >/dev/null
# made logged after the clean restart's checkpoint, so only its WAL can carry it
# through the crash
psql_run "CREATE UNLOGGED TABLE ulog (id int, a int, t text) USING pgcolumnar;
	INSERT INTO ulog $LOAD;" >/dev/null
ulog_set="$(state "ALTER TABLE ulog SET LOGGED")"
PC_DIR="$PGC_WORKDIR/pcload"
mkdir -p "$PC_DIR"; chmod 777 "$PC_DIR"
if [ "$(id -u)" = "0" ]; then chown postgres "$PC_DIR"; fi
psql_run "COPY (SELECT g, 'f' || g FROM generate_series(1, 20000) g) TO '$PC_DIR/load.txt';" >/dev/null
pc1="$(q "SELECT pgcolumnar.parallel_copy('upc', '$PC_DIR/load.txt', 2, true)")"
pc2="$(q "SELECT pgcolumnar.parallel_copy('upc', '$PC_DIR/load.txt', 2, true)")"
check "a deduplicating parallel_copy into the unlogged table loads once and skips the repeat" \
	"$pc1|$pc2|$(cnt upc)" "20000|0|20000|200010000"
check "before the crash the unlogged partitions hold the load" "$(cnt upart)" "$(cnt uheap)"
lc_md5="$(md5_of lc)"
ulog_md5="$(md5_of ulog)"
sid_before="$(sid ul)"
check "before the crash the unlogged table has catalog rows" \
	"$(awk '{ print ($1 >= 6) ? "rows" : "only " $1 }' <<<"$(groups_of_sid "$sid_before")")" "rows"

redo_before="$(recoveries)"
restart immediate
check "premise: the restart ran crash recovery and reset an unlogged heap table" \
	"$([ "$(recoveries)" -gt "${redo_before:-0}" ] && echo recovered || echo "no recovery: $redo_before -> $(recoveries)")|$(cnt uhc)" \
	"recovered|0|0"
check "after an immediate stop the unlogged columnar table is empty and readable" \
	"$(state "SELECT count(*) FROM ul")|$(cnt ul)|$(groups_of_sid "$(sid ul)")" "ok|0|0|0"
check "its index is empty after the crash" \
	"$(index_used "$(printf "$RANGE" ul)")|$(by_index "$(printf "$RANGE" ul)")" "yes|0|0"
check "its declared projection reads empty after the crash" "$(proj_md5 ul ul_p)" "0|d41d8cd98f00b204e9800998ecf8427e"
check "a logged columnar table in the same cluster keeps its rows across the crash" "$(md5_of lc)" "$lc_md5"
check "after SET LOGGED an immediate stop keeps the rows" \
	"$ulog_set|$(pers ulog)|$(md5_of ulog)" "ok|p|$load_md5"
check "unlogged columnar partitions are empty after the crash" \
	"$(cnt upart)|$(q "SELECT count(*) FROM pg_inherits WHERE inhparent = 'upart'::regclass")" "0|0|2"
check "a deduplicating parallel_copy after the crash loads the file again" \
	"$(q "SELECT pgcolumnar.parallel_copy('upc', '$PC_DIR/load.txt', 2, true)")|$(cnt upc)" "20000|20000|200010000"

# the first write after the crash rolls back: the table stays empty, and the
# write after it still finds its projection
check "a first write after the crash that rolls back leaves the table empty" \
	"$(qx "BEGIN; INSERT INTO ul SELECT g, g % 97, 'r' || g FROM generate_series(1, 500) g; ROLLBACK; SELECT count(*) FROM ul")" "0"
psql_run "TRUNCATE uh;
	INSERT INTO uh SELECT g, g % 13, 'n' || g FROM generate_series(1, 25000) g;
	DELETE FROM uh WHERE id % 9 = 0;" >/dev/null
psql_run "INSERT INTO ul SELECT g, g % 13, 'n' || g FROM generate_series(1, 25000) g;
	DELETE FROM ul WHERE id % 9 = 0;" >/dev/null
psql_run "INSERT INTO upart SELECT g, g % 13, 'n' || g FROM generate_series(29001, 31000) g;" >/dev/null
check "after the crash the table takes new rows and reads them like heap" \
	"$(cnt ul)|$(md5_of ul)" "$(cnt uh)|$(md5_of uh)"
check "its index answers for the rows written after the crash" \
	"$(by_index "$(printf "$RANGE" ul)")" "$(q "$(printf "$RANGE" uh)")"
check "its projection holds exactly the rows written after the crash" \
	"$(proj_md5 ul ul_p)" "$(heap_proj_md5 uh "a, id")"
check "the catalog rows from before the crash are deleted" \
	"$(groups_of_sid "$sid_before")|$(q "SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = $sid_before")" "0|0"
check "the partitioned parent takes new rows after the crash" "$(cnt upart)" "2000|60001000"

# --- 5. a second immediate stop ---------------------------------------------

sid_mid="$(sid ul)"
# a table whose first write after this crash comes from several sessions at once
psql_run "CREATE UNLOGGED TABLE uc (id int, s text) USING pgcolumnar;
	INSERT INTO uc SELECT g, 'b' || g FROM generate_series(1, 2000) g;" >/dev/null
# a table whose first write after this crash comes from a session that asked for
# its storage id first (#2518), and its heap control
psql_run "CREATE UNLOGGED TABLE usid (id int) USING pgcolumnar;
	INSERT INTO usid SELECT generate_series(1, 40);
	CREATE UNLOGGED TABLE usid_h (id int);
	INSERT INTO usid_h SELECT generate_series(1, 40);" >/dev/null
restart immediate
check "a second immediate stop empties the table again" \
	"$(state "SELECT count(*) FROM ul")|$(cnt ul)|$(groups_of_sid "$(sid ul)")" "ok|0|0|0"
psql_run "INSERT INTO ul SELECT g, g % 5, 's' || g FROM generate_series(1, 3000) g;" >/dev/null
check "and it takes rows again, with its index and projection" \
	"$(cnt ul)|$(by_index "SELECT count(*) FROM ul WHERE id BETWEEN 100 AND 199")|$(proj_md5 ul ul_p)|$(groups_of_sid "$sid_mid")" \
	"3000|4501500|100|$(q "SELECT count(*) || '|' || md5(string_agg(x, '' ORDER BY x)) FROM (SELECT concat_ws('|', g % 5, g) AS x FROM generate_series(1, 3000) g) s")|0"

# One session reads the reset table's storage id (0, as the init fork names no
# storage), then writes, which moves the table to a fresh storage in place. The
# session's own later reads of the id, and its write, must use the fresh one:
# a backend that cached the 0 would hand it to the catalog writers (#2518).
sid_then_write() {	# sid_then_write TABLE -> "<state>|<sid before>|<sid after nonzero>|<count>"
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-At -v VERBOSITY=sqlstate -v ON_ERROR_STOP=1 \
		-c "SELECT 'before:' || pgcolumnar.get_storage_id('$1')" \
		-c "INSERT INTO $1 SELECT generate_series(1, 25)" \
		-c "SELECT 'after:' || (pgcolumnar.get_storage_id('$1') <> 0)::int" 2>&1)" || {
		echo "$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1)"; return; }
	echo "ok|$(sed -n 's/^before://p' <<<"$out")|$(sed -n 's/^after://p' <<<"$out")|$(q "SELECT count(*) FROM $1")"
}
check "heap control: after the crash a session's first write to the reset table succeeds" \
	"$(state "INSERT INTO usid_h SELECT generate_series(1, 25)")|$(q "SELECT count(*) FROM usid_h")" "ok|25"
check "after the crash a session that read the storage id writes to the fresh storage and sees it" \
	"$(sid_then_write usid)" "ok|0|1|25"


# --- 6. concurrent first writers after a crash ------------------------------
#
# The reset table's first writer moves it to a fresh storage id under the reset
# lock (advisory class 111). Without the lock, writers racing that move each
# made their own storage and all but one lost their rows or failed with XX000
# (jdatcmd's review of #2314). Eight sessions are held behind an advisory lock
# the test owns, then released together into the reset table.
check "premise: the crash emptied uc before its first write" "$(cnt uc)" "0|0"
UC_DIR="$PGC_WORKDIR/uc_writers"; mkdir -p "$UC_DIR"; rm -f "$UC_DIR"/*
( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-c "SELECT pg_advisory_lock(2314105)" -c "SELECT pg_sleep(3)" >/dev/null 2>&1 ) &
gate_pid=$!
sleep 1
for w in 1 2 3 4 5 6 7 8; do
	( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt -v ON_ERROR_STOP=1 \
		-c "BEGIN; SELECT pg_advisory_xact_lock_shared(2314105);
		    INSERT INTO uc SELECT g, 'w$w' FROM generate_series($(( (w - 1) * 1000 + 1 )), $(( w * 1000 ))) g; COMMIT;" \
		> "$UC_DIR/w$w.out" 2>&1; echo "rc=$?" >> "$UC_DIR/w$w.out" ) &
done
wait
uc_failed="$(grep -L '^rc=0$' "$UC_DIR"/w*.out | wc -l)"
uc_errors="$(cat "$UC_DIR"/w*.out | grep -c 'ERROR')"
check "eight sessions writing first after a crash all commit, with no error" "$uc_failed|$uc_errors" "0|0"
check "and every row of every session is there exactly once" \
	"$(q "SELECT count(*) || '|' || count(DISTINCT id) || '|' || count(DISTINCT s) FROM uc")" "8000|8000|8"
check "and the table has one storage row" \
	"$(q "SELECT count(*) FROM pgcolumnar.storage WHERE relation_oid = 'uc'::regclass")" "1"

pgc_summary
