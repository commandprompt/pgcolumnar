#!/usr/bin/env bash
#
# pgColumnar: CREATE INDEX CONCURRENTLY and REINDEX CONCURRENTLY on a columnar table
# (#2099).
#
# Core runs a concurrent build in three phases and keeps every lock and every wait
# itself. Phase 1 builds the index under a snapshot (index_build_range_scan). Then the
# index is marked ready, so writers maintain it, and core waits for every transaction
# that might not know that. Phase 3 is validate_index: it collects the index's TIDs into
# a sorted set and calls the table AM's index_validate_scan with a reference snapshot,
# which must insert every row visible to that snapshot whose TID the index lacks: the
# rows written between the build's snapshot and "ready". pgcolumnar refused that
# callback, so every CREATE INDEX CONCURRENTLY and REINDEX CONCURRENTLY failed and left
# an invalid index (or a _ccnew one) behind.
#
# THE GATE. The indexes are on (k, cic_gate(k)). cic_gate blocks on advisory lock 2099
# only in a session that set cic.gate = on, which only the DDL session does. A gate
# session holds 2099, so the DDL stops inside the build (phase 1) or inside validate
# (phase 3) at a known point, and writes land there. Phase 2 is held by a writer whose
# transaction is open, which core waits for. Each hold is polled in pg_locks, never
# slept for. Every scenario runs on a heap table too, through the same script, and the
# heap control must give the same answer.
#
# The arms: an idle table; INSERT, UPDATE and DELETE landed in each phase, with a
# REPEATABLE READ reader whose snapshot is newer than the reference snapshot; a delete
# committed after the reference snapshot and before validate reads the row group (a
# developer pause, pgcolumnar.validate_hold_ms); a partial index whose predicate column
# is not an index column; CIC UNIQUE with and without a duplicate in the window, the
# invalid index a failed one leaves behind, two inserters of one key while the index is
# ready but not valid, a mid-statement inserter racing validate, and two inserters of
# one row's keys in two unique indexes while the second is built, and an inserter that
# waited for a key lock across an invalidation of the table; REINDEX INDEX and
# REINDEX TABLE CONCURRENTLY, also on a partitioned table with columnar and heap
# partitions; with a REPEATABLE READ snapshot older than a delete held in another
# session (#2379), the deleted rows' entries reclaimed by REINDEX INDEX, CREATE INDEX,
# parallel and partitioned REINDEX CONCURRENTLY, writes during such a build, CIC UNIQUE
# over reused keys and over a duplicate, and a plain REINDEX that must keep the rows the
# held snapshot sees; and no backend terminated by signal.
#
# Usage:  test/index_concurrently.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

crashes() { pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true; }
crashes_before="$(crashes)"

# No wait in this suite may hang it: a lock wait gives up after two minutes (55P03).
psql_run "ALTER DATABASE $PGC_DB SET lock_timeout = '120s';"
psql_run "CREATE FUNCTION cic_gate(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$
BEGIN
	IF current_setting('cic.gate', true) = 'on' THEN
		PERFORM pg_advisory_lock_shared(2099);
		PERFORM pg_advisory_unlock_shared(2099);
	END IF;
	RETURN x;
END \$\$;
CREATE FUNCTION cic_hold(x int) RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN
	PERFORM pg_advisory_lock_shared(2100);
	PERFORM pg_advisory_unlock_shared(2100);
	RETURN x;
END \$\$;"

# ---- sessions ------------------------------------------------------------------------
#
# A session is a psql reading a fifo, named cic_<name> in pg_stat_activity. Statements
# are sent to it, and a SELECT of a token marks where it has got to.

# A session whose backend crashed has a dead psql: a write to its fifo then raised
# SIGPIPE and killed the whole arm, so the arm reported nothing. Ignored, the write fails
# and the arm goes on to report what it saw (the crash count says the rest).
trap '' PIPE

sess_open() {	# sess_open NAME
	local n="$1" fd
	mkfifo "$PGC_WORKDIR/s_$n.in"; : > "$PGC_WORKDIR/s_$n.out"
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME="cic_$n" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -XAtq -v VERBOSITY=sqlstate -f "$PGC_WORKDIR/s_$n.in" >> "$PGC_WORKDIR/s_$n.out" 2>&1 &
	printf -v "SESS_PID_$n" '%s' "$!"
	exec {fd}> "$PGC_WORKDIR/s_$n.in"
	printf -v "SESS_FD_$n" '%s' "$fd"
}
sess_send() {	# sess_send NAME SQL
	local v="SESS_FD_$1"
	printf '%s\n' "$2" >&"${!v}"
}
sess_mark() {	# sess_mark NAME -> sends a fresh token, echoes it
	# Callers run it in a command substitution, where a counter's increment is
	# lost: every token came out the same, and a wait for the second statement of a
	# session returned at once, on the first statement's token. The clock is unique.
	local tok
	tok="TOKEN_$(date +%s%N)"
	sess_send "$1" "SELECT '$tok';"
	echo "$tok"
}
sess_wait() {	# sess_wait NAME TOKEN [TENTHS] -> 0 once the session printed TOKEN
	local i
	for i in $(seq 1 "${3:-600}"); do
		grep -qx "$2" "$PGC_WORKDIR/s_$1.out" && return 0
		sleep 0.1
	done
	return 1
}
sess_close() {	# sess_close NAME: end the session and wait for its psql
	local v="SESS_FD_$1" p="SESS_PID_$1"
	sess_send "$1" '\q'
	eval "exec ${!v}>&-"
	wait "${!p}" 2>/dev/null
	rm -f "$PGC_WORKDIR/s_$1.in"
}
sess_err() {	# sess_err NAME -> the first SQLSTATE the session printed, or ok
	local got
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$PGC_WORKDIR/s_$1.out" | head -1)"
	echo "${got:-ok}"
}
sess_run() {	# sess_run NAME SQL: send SQL and wait until it has finished
	local tok
	sess_send "$1" "$2"
	tok="$(sess_mark "$1")"
	sess_wait "$1" "$tok" || echo "-- session $1 did not finish: $2" >&2
}

# waiting KIND NAME -> "waiting" once session NAME waits on KIND, else "not waiting on KIND"
#   gate   advisory lock 2099 (the cic_gate function)
#   hold   advisory lock 2100 (the cic_hold function)
#   vxid   a virtual transaction (core waiting for older transactions)
#   other  any lock but the gate (a unique-key lock, or another transaction's xid)
waiting() {
	local cond i
	case "$1" in
		gate) cond="l.locktype = 'advisory' AND l.objid = 2099" ;;
		hold) cond="l.locktype = 'advisory' AND l.objid = 2100" ;;
		vxid) cond="l.locktype = 'virtualxid'" ;;
		other) cond="NOT (l.locktype = 'advisory' AND l.objid IN (2099, 2100))" ;;
	esac
	for i in $(seq 1 "${3:-300}"); do
		if [ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
			  WHERE a.application_name = 'cic_$2' AND NOT l.granted AND $cond")" = 1 ]; then
			echo waiting; return
		fi
		sleep 0.1
	done
	echo "not waiting on $1"
}

# held NAME -> "held" once session NAME waits on wait event Extension: the validate
# pass's developer pause (pgcolumnar.validate_hold_ms), the only such wait on its path
held() {
	local i
	for i in $(seq 1 "${2:-300}"); do
		if [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cic_$1'
			  AND wait_event_type = 'Extension' AND wait_event = 'Extension'")" = 1 ]; then
			echo held; return
		fi
		sleep 0.1
	done
	echo "not held"
}

# state SQL -> ok, or the SQLSTATE the statement raised
state() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-At -v VERBOSITY=sqlstate -v ON_ERROR_STOP=1 -c "$1" 2>&1)" && { echo ok; return; }
	sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
}

g_lock() { sess_run gate "SELECT pg_advisory_lock(2099);"; }
g_unlock() { sess_run gate "SELECT pg_advisory_unlock(2099);"; }

# ---- answers ---------------------------------------------------------------------------

# enable_indexscan stays on for an index-only scan: turning it off disables both.
IOS="SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;"
IXS="SET enable_seqscan = off; SET enable_bitmapscan = off; SET enable_indexonlyscan = off; SET pgcolumnar.enable_custom_scan = off;"
SEQ="SET enable_indexscan = off; SET enable_bitmapscan = off; SET enable_indexonlyscan = off; SET pgcolumnar.enable_custom_scan = off;"
plan_of() {	# plan_of SETTINGS QUERY -> the scan node and its index
	q "$1 EXPLAIN (COSTS OFF) $2" | grep -oE 'Index Only Scan using [a-z0-9_]+|Index Scan using [a-z0-9_]+|Seq Scan|Custom Scan' | head -1
}
# Each answer is "plan|count:md5", the plan of the very query that was digested, so an
# answer read through the wrong scan cannot match one read through the index.
answer() {	# answer SETTINGS QUERY
	echo "$(plan_of "$1" "$2")|$(q "$1 $2" | tail -1)"
}
digest() {	# digest SETTINGS TABLE COL -> plan|count:md5 of COL over the rows with COL > 0
	answer "$1" "SELECT count(*) || ':' || md5(string_agg($3::text, ',' ORDER BY $3)) FROM $2 WHERE $3 > 0"
}
rows_digest() {	# rows_digest SETTINGS TABLE -> plan|count:md5 of every (k, v) with k > 0
	answer "$1" "SELECT count(*) || ':' || md5(string_agg(k || '/' || v, ',' ORDER BY k, v)) FROM $2 WHERE k > 0"
}
seq_as() {	# seq_as TABLE INDEX_FOR_COL ... -> the seq-scan digests, labelled as the index answers should be
	local t="$1"
	echo "Index Only Scan using $2|$(digest "$SEQ" "$t" "$3" | cut -d'|' -f2)|Index Scan using $4|$(rows_digest "$SEQ" "$t" | cut -d'|' -f2)"
}
indexes_of() {	# indexes_of TABLE -> name:valid of each index, by name
	q "SELECT string_agg(c.relname || ':' || i.indisvalid, ',' ORDER BY c.relname)
	   FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = '$1'::regclass"
}

fresh() {	# fresh TABLE AM [ROWS]: k = v = 1..ROWS, every seventh row deleted
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (k int, v int) USING $2;
	          INSERT INTO $1 SELECT g, g FROM generate_series(1, ${3:-20000}) g;
	          DELETE FROM $1 WHERE k % 7 = 0;"
}

# ---- an idle table -----------------------------------------------------------------------

for am in heap pgcolumnar; do
	fresh "id_$am" "$am"
	sess_open cic
	sess_run cic "CREATE INDEX CONCURRENTLY id_${am}_k ON id_$am (k);"
	idle_ddl="$(sess_err cic)"
	sess_close cic
	printf -v "IDLE_$am" '%s' "$idle_ddl|$(indexes_of "id_$am")"
	printf -v "IDLE_ANS_$am" '%s' "$(digest "$IOS" "id_$am" k)|$(rows_digest "$IXS" "id_$am")"
	printf -v "IDLE_SEQ_$am" '%s' "$(seq_as "id_$am" "id_${am}_k" k "id_${am}_k")"
done
check "heap control: CREATE INDEX CONCURRENTLY on an idle table leaves a valid index" "$IDLE_heap" "ok|id_heap_k:true"
check_text "heap control: on the idle table, an Index Only Scan and an Index Scan through it answer as a seq scan does (md5)" "$IDLE_ANS_heap" "$IDLE_SEQ_heap"
check "CREATE INDEX CONCURRENTLY on an idle columnar table leaves a valid index" "$IDLE_pgcolumnar" "ok|id_pgcolumnar_k:true"
check_text "premise: the idle columnar table holds the same rows as its heap control" \
	"$(cut -d'|' -f2,4 <<<"$IDLE_SEQ_pgcolumnar")" "$(cut -d'|' -f2,4 <<<"$IDLE_SEQ_heap")"
check_text "on the idle columnar table, an Index Only Scan and an Index Scan through it answer as a seq scan does (md5)" "$IDLE_ANS_pgcolumnar" "$IDLE_SEQ_pgcolumnar"

# ---- writes landed in each phase -----------------------------------------------------------
#
# conc TABLE DDL: run DDL in the DDL session with writes landed at three points.
#   phase 1  the build is held at the gate. A writer commits inserts, updates and
#            deletes; then writer w opens a transaction and inserts.
#   phase 2  the gate is released; core finishes the build, marks the index ready and
#            waits for w. The gate is taken again; w inserts, updates and deletes,
#            and commits.
# w updates and deletes only in phase 2, after the phase-1 writer committed: a delete
# holds its row group's delete lock to commit, so an earlier one would block the other.
#   phase 3  validate is held at the gate, inserting the rows the build missed. Writes
#            commit; then reader r takes a REPEATABLE READ snapshot, newer than the
#            reference snapshot, and 50 rows from phase 1 are deleted.
# Sets C_HOLDS (gate|vxid|gate), C_WRITES (each write's psql_block verdict), C_DDL (ok
# or the DDL's SQLSTATE) and C_READER (the reader's index and seq-scan counts of the 50
# deleted rows, and the plan it used).
conc() {
	local t="$1" ddl="$2" h1 h2 h3 w1 w3 tok
	sess_open gate; sess_open cic; sess_open w; sess_open r
	g_lock
	sess_send cic "SET cic.gate = 'on'; $ddl"
	tok="$(sess_mark cic)"
	h1="$(waiting gate cic)"
	w1="$(psql_block "INSERT INTO $t SELECT g, g FROM generate_series(100001, 100200) g;
	                  UPDATE $t SET k = k + 200000 WHERE k BETWEEN 1 AND 100; DELETE FROM $t WHERE k BETWEEN 101 AND 200;")"
	sess_run w "BEGIN; INSERT INTO $t SELECT g, g FROM generate_series(100201, 100300) g;"
	g_unlock
	h2="$(waiting vxid cic)"
	g_lock
	sess_run w "INSERT INTO $t SELECT g, g FROM generate_series(100301, 100400) g;
	            UPDATE $t SET k = k + 200000 WHERE k BETWEEN 201 AND 300; DELETE FROM $t WHERE k BETWEEN 301 AND 400;
	            UPDATE $t SET k = k + 200000 WHERE k BETWEEN 401 AND 500; DELETE FROM $t WHERE k BETWEEN 501 AND 600; COMMIT;"
	h3="$(waiting gate cic)"
	w3="$(psql_block "INSERT INTO $t SELECT g, g FROM generate_series(100401, 100500) g;
	                  UPDATE $t SET k = k + 200000 WHERE k BETWEEN 601 AND 700; DELETE FROM $t WHERE k BETWEEN 701 AND 800;")"
	sess_run r "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	w3="$w3|$(psql_block "DELETE FROM $t WHERE k BETWEEN 100001 AND 100050;")"
	g_unlock
	sess_wait cic "$tok" 1200 || echo "-- the DDL did not finish: $ddl" >&2
	C_DDL="$(sess_err cic)"
	sess_run r "$IXS SELECT 'RI:' || count(*) FROM $t WHERE k BETWEEN 100001 AND 100050;
	            EXPLAIN (COSTS OFF) SELECT count(*) FROM $t WHERE k BETWEEN 100001 AND 100050;
	            SET enable_seqscan = on; $SEQ SELECT 'RS:' || count(*) FROM $t WHERE k BETWEEN 100001 AND 100050; COMMIT;"
	C_READER="$(sed -n 's/^RI://p' "$PGC_WORKDIR/s_r.out")|$(sed -n 's/^RS://p' "$PGC_WORKDIR/s_r.out")|$(grep -oE 'Index Scan using [a-z0-9_]+' "$PGC_WORKDIR/s_r.out" | head -1)"
	C_HOLDS="$h1|$h2|$h3"
	C_WRITES="$w1|$w3|$(sess_err w)"
	sess_close gate; sess_close cic; sess_close w; sess_close r
}

# The heap control and the columnar table go through the same choreography, so their
# rows must be the same at the end: a premise that the writes landed alike.
for am in heap pgcolumnar; do
	fresh "ph_$am" "$am"
	conc "ph_$am" "CREATE INDEX CONCURRENTLY ph_${am}_i ON ph_$am (k, (cic_gate(k)));"
	printf -v "PH_HOLDS_$am" '%s' "$C_HOLDS"
	printf -v "PH_WRITES_$am" '%s' "$C_WRITES"
	printf -v "PH_$am" '%s' "$C_DDL|$(indexes_of "ph_$am")"
	printf -v "PH_READER_$am" '%s' "$C_READER"
	printf -v "PH_ANS_$am" '%s' "$(digest "$IOS" "ph_$am" k)|$(rows_digest "$IXS" "ph_$am")"
	printf -v "PH_SEQ_$am" '%s' "$(seq_as "ph_$am" "ph_${am}_i" k "ph_${am}_i")"
	# a fresh, non-concurrent index over the same rows, used in place of the CIC one
	psql_run "DROP INDEX ph_${am}_i; CREATE INDEX ph_${am}_f ON ph_$am (k, (cic_gate(k)));"
	printf -v "PH_FRESH_$am" '%s' "$(digest "$IOS" "ph_$am" k)|$(rows_digest "$IXS" "ph_$am")"
done
check "the build is held in phase 1, core waits for the open writer in phase 2, and validate is held in phase 3" \
	"$PH_HOLDS_pgcolumnar" "waiting|waiting|waiting"
check "premise: every write landed (phase 1, phase 3, the phase-3 delete, and the open writer's)" "$PH_WRITES_pgcolumnar" "ok|ok|ok|ok"
check "heap control: CREATE INDEX CONCURRENTLY with writes in each phase leaves a valid index" "$PH_heap" "ok|ph_heap_i:true"
check "CREATE INDEX CONCURRENTLY with writes in each phase leaves a valid columnar index" "$PH_pgcolumnar" "ok|ph_pgcolumnar_i:true"
check_text "premise: the columnar table and its heap control hold the same rows after the writes" \
	"$(cut -d'|' -f2,4 <<<"$PH_SEQ_pgcolumnar")" "$(cut -d'|' -f2,4 <<<"$PH_SEQ_heap")"
check_text "heap control: the index built with writes in each phase answers as a seq scan does, index-only and by fetch (md5)" \
	"$PH_ANS_heap" "$PH_SEQ_heap"
check_text "the columnar index built with writes in each phase answers as a seq scan does, index-only and by fetch (md5)" \
	"$PH_ANS_pgcolumnar" "$PH_SEQ_pgcolumnar"
check_text "a fresh non-concurrent index over the same rows gives the same answers as the concurrent one" \
	"$PH_FRESH_pgcolumnar" "$(sed 's/ph_pgcolumnar_i/ph_pgcolumnar_f/g' <<<"$PH_ANS_pgcolumnar")"
check "heap control: a snapshot newer than the reference snapshot finds through the index the rows deleted after it" \
	"$PH_READER_heap" "50|50|Index Scan using ph_heap_i"
check "a snapshot newer than the reference snapshot finds through the columnar index the rows deleted after it" \
	"$PH_READER_pgcolumnar" "50|50|Index Scan using ph_pgcolumnar_i"

# ---- a delete the reference snapshot does not see ---------------------------------------
#
# Validate's pass 1 must leave out only rows whose delete the reference snapshot sees.
# Here the delete commits after that snapshot, and before pass 1 reads the first row
# group: the CIC session pauses there (pgcolumnar.validate_hold_ms, wait event
# Extension), and the delete runs while it is held. The deleted rows were written during
# the build, so the index lacks them and only validate can insert them. A REPEATABLE
# READ reader whose snapshot is older than the delete must find them through the index.
# Columnar only: heap's validate has no such pause.
delvis() {	# delvis TABLE -> holds|writes|CIC outcome|validity|reader
	local t="$1" tok h1 h2 h3 w1 w2
	sess_open gate; sess_open cic; sess_open r
	g_lock
	sess_send cic "SET cic.gate = 'on'; SET pgcolumnar.validate_hold_ms = 8000; CREATE INDEX CONCURRENTLY ${t}_i ON $t (k, (cic_gate(k)));"
	tok="$(sess_mark cic)"
	h1="$(waiting gate cic)"
	w1="$(psql_block "INSERT INTO $t SELECT g, g FROM generate_series(100001, 100200) g;")"
	g_unlock
	h2="$(held cic)"
	# an xid after the reference snapshot, so the reader's xmin follows it and the
	# build does not wait for the reader (WaitForOlderSnapshots)
	q "SELECT txid_current();" > /dev/null
	sess_run r "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	w2="$(psql_block "DELETE FROM $t WHERE k BETWEEN 100001 AND 100050;")"
	h3="$(held cic 1)"
	sess_wait cic "$tok" 1200 || echo "-- the DDL did not finish on $t" >&2
	sess_run r "$IXS SELECT 'RI:' || count(*) FROM $t WHERE k BETWEEN 100001 AND 100050;
	            EXPLAIN (COSTS OFF) SELECT count(*) FROM $t WHERE k BETWEEN 100001 AND 100050;
	            SET enable_seqscan = on; $SEQ SELECT 'RS:' || count(*) FROM $t WHERE k BETWEEN 100001 AND 100050; COMMIT;"
	echo "$h1|$h2|$h3|$w1|$w2|$(sess_err cic)|$(indexes_of "$t")|$(sed -n 's/^RI://p' "$PGC_WORKDIR/s_r.out")|$(sed -n 's/^RS://p' "$PGC_WORKDIR/s_r.out")|$(grep -oE 'Index Scan using [a-z0-9_]+' "$PGC_WORKDIR/s_r.out" | head -1)"
	sess_close gate; sess_close cic; sess_close r
}
fresh dv_pgcolumnar pgcolumnar
DV="$(delvis dv_pgcolumnar)"
check "the build is held in phase 1, and validate is held before its first row group until after the delete has committed" \
	"$(cut -d'|' -f1-3 <<<"$DV")" "waiting|held|held"
check "premise: the build-time insert and the delete during the validate hold both committed" "$(cut -d'|' -f4-5 <<<"$DV")" "ok|ok"
check "a delete committed after the reference snapshot, before validate reads the row group, leaves a valid columnar index" \
	"$(cut -d'|' -f6-7 <<<"$DV")" "ok|dv_pgcolumnar_i:true"
check "a snapshot older than that delete finds through the columnar index the rows it deleted" \
	"$(cut -d'|' -f8-10 <<<"$DV")" "50|50|Index Scan using dv_pgcolumnar_i"
check_text "the index built across that delete answers as a seq scan does, index-only and by fetch (md5)" \
	"$(digest "$IOS" dv_pgcolumnar k)|$(rows_digest "$IXS" dv_pgcolumnar)" "$(seq_as dv_pgcolumnar dv_pgcolumnar_i k dv_pgcolumnar_i)"

# ---- a partial index whose predicate column is not an index column ------------------------
#
# The index is on (k, cic_gate(k)) WHERE v % 2 = 0, so validate's fetch must return v,
# which no index column needs, to decide which window rows the index holds. The window
# inserts rows of both parities and flips the parity of others with an update.
gated() {	# gated TABLE DDL WINDOW_SQL: DDL held in phase 1 while WINDOW_SQL commits
	local t="$1" tok win
	sess_open gate; sess_open cic
	g_lock
	sess_send cic "SET cic.gate = 'on'; $2"
	tok="$(sess_mark cic)"
	win="$(waiting gate cic)|$(psql_block "$3")"
	g_unlock
	sess_wait cic "$tok" 1200 || echo "-- the DDL did not finish on $t" >&2
	echo "$(sess_err cic)|$(indexes_of "$t")|$win"
	sess_close gate; sess_close cic
}
PART_WHERE="v % 2 = 0 AND k > 0"
part_digest() {	# part_digest SETTINGS TABLE -> plan|count:md5 of every (k, v) the partial index holds
	answer "$1" "SELECT count(*) || ':' || md5(string_agg(k || '/' || v, ',' ORDER BY k, v)) FROM $2 WHERE $PART_WHERE"
}
for am in heap pgcolumnar; do
	fresh "pi_$am" "$am"
	printf -v "PI_$am" '%s' "$(gated "pi_$am" "CREATE INDEX CONCURRENTLY pi_${am}_i ON pi_$am (k, (cic_gate(k))) WHERE v % 2 = 0;" \
		"INSERT INTO pi_$am SELECT g, g / 3 FROM generate_series(100001, 100300) g;
		 UPDATE pi_$am SET v = v + 1 WHERE k BETWEEN 1 AND 200; DELETE FROM pi_$am WHERE k BETWEEN 100001 AND 100010;")"
	printf -v "PI_ANS_$am" '%s' "$(part_digest "$IXS" "pi_$am")"
	printf -v "PI_SEQ_$am" '%s' "Index Scan using pi_${am}_i|$(part_digest "$SEQ" "pi_$am" | cut -d'|' -f2)"
done
check "heap control: CIC of a partial index whose predicate column is not an index column, with writes during the build, leaves a valid index" \
	"$PI_heap" "ok|pi_heap_i:true|waiting|ok"
check "CIC of a partial columnar index whose predicate column is not an index column, with writes during the build, leaves a valid index" \
	"$PI_pgcolumnar" "ok|pi_pgcolumnar_i:true|waiting|ok"
check_text "heap control: that partial index answers as a seq scan does (md5)" "$PI_ANS_heap" "$PI_SEQ_heap"
check_text "that partial columnar index holds exactly the rows its predicate admits: it answers as a seq scan does (md5)" \
	"$PI_ANS_pgcolumnar" "$PI_SEQ_pgcolumnar"
check_text "premise: the partial-index columnar table holds the same rows as its heap control" \
	"$(rows_digest "$SEQ" pi_pgcolumnar | cut -d'|' -f2)" "$(rows_digest "$SEQ" pi_heap | cut -d'|' -f2)"

# ---- CREATE UNIQUE INDEX CONCURRENTLY ------------------------------------------------------
#
# uniq TABLE WINDOW_SQL: CIC UNIQUE held in phase 1 while WINDOW_SQL commits.
# -> the DDL's outcome|the index's validity|the window's psql_block verdict
uniq() {
	local t="$1" tok win
	sess_open gate; sess_open cic
	g_lock
	sess_send cic "SET cic.gate = 'on'; CREATE UNIQUE INDEX CONCURRENTLY ${t}_u ON $t (k, (cic_gate(k)));"
	tok="$(sess_mark cic)"
	win="$(waiting gate cic)|$(psql_block "$2")"
	g_unlock
	sess_wait cic "$tok" 1200 || echo "-- CIC UNIQUE did not finish on $t" >&2
	echo "$(sess_err cic)|$(indexes_of "$t")|$win"
	sess_close gate; sess_close cic
}
DUP="INSERT INTO %s VALUES (2500, -1);"
NODUP="INSERT INTO %s SELECT g, g FROM generate_series(9001, 9100) g;
       UPDATE %s SET k = k + 20000 WHERE k BETWEEN 1 AND 100;
       INSERT INTO %s VALUES (9101, 1); UPDATE %s SET v = v + 1 WHERE k = 9101;
       DELETE FROM %s WHERE k BETWEEN 200 AND 300; INSERT INTO %s VALUES (250, -250);"
for am in heap pgcolumnar; do
	fresh "ud_$am" "$am" 5000
	printf -v "UD_$am" '%s' "$(uniq "ud_$am" "$(printf "$DUP" "ud_$am")")"
	fresh "un_$am" "$am" 5000
	printf -v "UN_$am" '%s' "$(uniq "un_$am" "$(printf "$NODUP" un_$am un_$am un_$am un_$am un_$am un_$am)")"
	printf -v "UN_ANS_$am" '%s' "$(digest "$IOS" "un_$am" k)|$(rows_digest "$IXS" "un_$am")"
	printf -v "UN_SEQ_$am" '%s' "$(seq_as "un_$am" "un_${am}_u" k "un_${am}_u")"
done
check "heap control: CIC UNIQUE with a duplicate committed during the build fails (23505) and leaves an invalid index" \
	"$UD_heap" "23505|ud_heap_u:false|waiting|ok"
check "CIC UNIQUE on columnar with a duplicate committed during the build fails (23505) and leaves an invalid index, as heap does" \
	"$UD_pgcolumnar" "23505|ud_pgcolumnar_u:false|waiting|ok"
check "heap control: CIC UNIQUE with inserts, updates, an insert then update of one key, and a deleted key reused during the build succeeds" \
	"$UN_heap" "ok|un_heap_u:true|waiting|ok"
check "CIC UNIQUE on columnar with inserts, updates, an insert then update of one key, and a deleted key reused during the build succeeds" \
	"$UN_pgcolumnar" "ok|un_pgcolumnar_u:true|waiting|ok"
check_text "the unique index built during those writes answers as a seq scan does (md5)" "$UN_ANS_pgcolumnar" "$UN_SEQ_pgcolumnar"
check_text "premise: the columnar table and its heap control hold the same rows after the unique-build writes" \
	"$(cut -d'|' -f2,4 <<<"$UN_SEQ_pgcolumnar")" "$(cut -d'|' -f2,4 <<<"$UN_SEQ_heap")"

# The failed CIC UNIQUE leaves its index behind, invalid but still ready, as core does.
# Writers maintain it and check uniqueness on it, so every insert also takes its key
# lock until it is dropped (docs/limitations.md). Pinned beside heap: a new key goes in,
# a second copy of it and a copy of a key the index already holds are refused, an
# inserter of another key does not wait for an open one, and an inserter of the same
# key does (it times out, 55P03), with no deadlock.
leftover() {	# leftover TABLE -> new key|its copy|an indexed key|another key beside an open one|the same key|rows with k 7001
	local t="$1" a b c d e
	a="$(state "INSERT INTO $t VALUES (7001, 1);")"
	b="$(state "INSERT INTO $t VALUES (7001, 2);")"
	c="$(state "INSERT INTO $t VALUES (2501, 0);")"
	sess_open h; sess_open s
	sess_run h "BEGIN; INSERT INTO $t VALUES (7002, 0);"
	sess_run s "SET lock_timeout = '2s'; INSERT INTO $t VALUES (7003, 0);"
	d="$(sess_err s)"
	sess_run s "INSERT INTO $t VALUES (7002, 1);"
	e="$(sess_err s)"
	sess_run h "COMMIT;"
	echo "$a|$b|$c|$d|$e|$(q "SELECT count(*) FROM $t WHERE k = 7001")|$(sess_err h)"
	sess_close h; sess_close s
}
for am in heap pgcolumnar; do
	ud="UD_$am"
	printf -v "LF_$am" '%s' "$(cut -d'|' -f1-2 <<<"${!ud}")|$(leftover "ud_$am")"
done
check "heap control: after a failed CIC UNIQUE, the invalid index left behind refuses duplicates (23505) and blocks only an inserter of the same key" \
	"$LF_heap" "23505|ud_heap_u:false|ok|23505|23505|ok|55P03|1|ok"
check "after a failed CIC UNIQUE on columnar, the invalid index left behind refuses duplicates (23505) and blocks only an inserter of the same key, as on heap" \
	"$LF_pgcolumnar" "23505|ud_pgcolumnar_u:false|ok|23505|23505|ok|55P03|1|ok"

# Two inserters of one key while the unique index is ready but not yet valid: CIC waits
# for a REPEATABLE READ transaction that began before it (WaitForOlderSnapshots). The
# first inserter is held mid-statement, after its key row, by cic_hold; the second must
# wait for it, as on heap, so it times out (55P03). Then everything is let go.
ready() {	# ready TABLE -> second inserter|CIC outcome|validity|rows with k 9001|holds
	local t="$1" tok t1 h1 h2 t2
	sess_open h; sess_open cic; sess_open hd; sess_open t1; sess_open t2
	sess_run h "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	sess_send cic "CREATE UNIQUE INDEX CONCURRENTLY ${t}_u ON $t (k, (cic_gate(k)));"
	tok="$(sess_mark cic)"
	h1="$(waiting vxid cic)"
	sess_run hd "SELECT pg_advisory_lock(2100);"
	sess_send t1 "INSERT INTO $t VALUES (9001, 1), (9002, cic_hold(2));"
	t1="$(sess_mark t1)"
	h2="$(waiting hold t1)"
	sess_run t2 "SET lock_timeout = '2s'; INSERT INTO $t VALUES (9001, 3);"
	t2="$(sess_err t2)"
	sess_run hd "SELECT pg_advisory_unlock(2100);"
	sess_wait t1 "$t1" || echo "-- the first inserter did not finish on $t" >&2
	sess_run h "COMMIT;"
	sess_wait cic "$tok" 1200 || echo "-- CIC UNIQUE did not finish on $t" >&2
	echo "$t2|$(sess_err cic)|$(indexes_of "$t")|$(q "SELECT count(*) FROM $t WHERE k = 9001")|$h1|$h2|$(sess_err t1)"
	sess_close h; sess_close cic; sess_close hd; sess_close t1; sess_close t2
}
for am in heap pgcolumnar; do
	fresh "ur_$am" "$am" 5000
	printf -v "UR_$am" '%s' "$(ready "ur_$am")"
done
check "heap control: while CIC UNIQUE waits for an older snapshot, a second inserter of a key another inserter holds mid-statement waits (55P03)" \
	"$UR_heap" "55P03|ok|ur_heap_u:true|1|waiting|waiting|ok"
check "while CIC UNIQUE waits for an older snapshot, a second inserter of a key another inserter holds mid-statement waits (55P03), as on heap" \
	"$UR_pgcolumnar" "55P03|ok|ur_pgcolumnar_u:true|1|waiting|waiting|ok"

# A mid-statement inserter racing validate on one key. Key 9001 is committed during the
# build, so validate must insert it. Validate is held at the gate; an inserter puts 9001
# in the (ready) index and is held mid-statement by cic_hold. Released, validate must
# wait for that inserter, then fail with 23505 once it commits, as heap does.
race() {	# race TABLE -> validate waited|CIC outcome|validity|rows with k 9001|holds
	local t="$1" tok t1 h1 h2 h3 h4 wt
	sess_open gate; sess_open cic; sess_open w; sess_open hd; sess_open t1
	g_lock
	sess_send cic "SET cic.gate = 'on'; CREATE UNIQUE INDEX CONCURRENTLY ${t}_u ON $t (k, (cic_gate(k)));"
	tok="$(sess_mark cic)"
	h1="$(waiting gate cic)"
	sess_run w "BEGIN; INSERT INTO $t VALUES (9500, 0);"
	psql_run "INSERT INTO $t VALUES (9001, 0);"
	g_unlock
	h2="$(waiting vxid cic)"
	g_lock
	sess_run w "COMMIT;"
	h3="$(waiting gate cic)"
	sess_run hd "SELECT pg_advisory_lock(2100);"
	sess_send t1 "INSERT INTO $t VALUES (9001, 1), (9002, cic_hold(2));"
	t1="$(sess_mark t1)"
	h4="$(waiting hold t1)"
	g_unlock
	wt="$(waiting other cic 100)"
	sess_run hd "SELECT pg_advisory_unlock(2100);"
	sess_wait t1 "$t1" || echo "-- the inserter did not finish on $t" >&2
	sess_wait cic "$tok" 1200 || echo "-- CIC UNIQUE did not finish on $t" >&2
	echo "$wt|$(sess_err cic)|$(indexes_of "$t")|$(q "SELECT count(*) FROM $t WHERE k = 9001")|$h1|$h2|$h3|$h4|$(sess_err t1)"
	sess_close gate; sess_close cic; sess_close w; sess_close hd; sess_close t1
}
for am in heap pgcolumnar; do
	fresh "uv_$am" "$am" 5000
	printf -v "UV_$am" '%s' "$(race "uv_$am")"
done
check "heap control: validate inserting a key that a mid-statement inserter holds waits for it, then fails (23505)" \
	"$UV_heap" "waiting|23505|uv_heap_u:false|2|waiting|waiting|waiting|waiting|ok"
check "validate inserting a key that a mid-statement inserter holds waits for it, then fails (23505), as heap does" \
	"$UV_pgcolumnar" "waiting|23505|uv_pgcolumnar_u:false|2|waiting|waiting|waiting|waiting|ok"

# An UPDATE that keeps the key, racing validate (#2760). Such an UPDATE takes no key lock
# in a valid index, because the row's old version is there and guards the key. It must
# take one in an index that is ready and not yet valid. w1 commits two rows of key 9001
# after the build's snapshot, so the index has neither. t1 updates the second, its new
# version goes into the index, and cic_hold stops t1 before its statement ends. Validate
# then inserts the first row: on columnar the new version is still in t1's memory, so
# only t1's key lock says that it is there. h, an open insert of key 9500, stops validate
# between the two rows. Each row t1 updates is in a row group of its own, because a
# columnar scan computes the new values of a group before it writes one. Without the lock, validate passed the first row, t1 committed,
# and the second row was dead by then: a valid unique index over two live rows of a key.
# On heap the new version is in the old one's HOT chain, so validate stops at h and
# finds the chain live afterwards.
blocker() {	# blocker -> t1 or h, the session that CIC waits for, else "nobody"
	local i got=""
	for i in $(seq 1 300); do
		got="$(q "SELECT substr(b.application_name, 5) FROM pg_stat_activity a
		          JOIN pg_stat_activity b ON b.pid = ANY (pg_blocking_pids(a.pid))
		          WHERE a.application_name = 'cic_cic' AND b.application_name IN ('cic_t1', 'cic_h')")"
		[ -n "$got" ] && { echo "$got"; return; }
		sleep 0.1
	done
	echo nobody
}
is_ready() {	# is_ready INDEX -> "ready" once the index takes inserts
	local i
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_index WHERE indexrelid = to_regclass('$1') AND indisready")" = 1 ] && { echo ready; return; }
		sleep 0.1
	done
	echo "not ready"
}
keptkey() {	# keptkey TABLE -> whom CIC waited for|CIC outcome|validity|rows with k 9001|holds|t1
	local t="$1" tok m1 h1 h2 h3 by
	sess_open o; sess_open cic; sess_open w1; sess_open w2; sess_open hd; sess_open t1; sess_open h
	sess_run o "BEGIN; INSERT INTO $t VALUES (8001, 0);"
	sess_send cic "CREATE UNIQUE INDEX CONCURRENTLY ${t}_u ON $t (k);"
	tok="$(sess_mark cic)"
	h1="$(waiting vxid cic)"
	sess_run w1 "BEGIN; INSERT INTO $t VALUES (9001, -10), (9500, -11); INSERT INTO $t VALUES (9001, -12); INSERT INTO $t VALUES (9600, -14);"
	sess_run w2 "BEGIN; INSERT INTO $t VALUES (8002, 0);"
	sess_run o "COMMIT;"
	h2="$(is_ready "${t}_u")"
	sess_run w1 "COMMIT;"
	sess_run hd "SELECT pg_advisory_lock(2100);"
	sess_send t1 "UPDATE $t SET v = CASE WHEN k = 9001 THEN -13 ELSE cic_hold(-15) END WHERE v = -12 OR k = 9600;"
	m1="$(sess_mark t1)"
	h3="$(waiting hold t1)"
	sess_run h "BEGIN; INSERT INTO $t VALUES (9500, -50);"
	sess_run w2 "COMMIT;"
	by="$(blocker)"
	sess_run hd "SELECT pg_advisory_unlock(2100);"
	sess_wait t1 "$m1" || echo "-- the UPDATE did not finish on $t" >&2
	sess_run h "ROLLBACK;"
	sess_wait cic "$tok" 1200 || echo "-- CIC UNIQUE did not finish on $t" >&2
	echo "$by|$(sess_err cic)|$(indexes_of "$t")|$(q "SELECT count(*) FROM $t WHERE k + 0 = 9001")|$h1|$h2|$h3|$(sess_err t1)"
	sess_close o; sess_close cic; sess_close w1; sess_close w2; sess_close hd; sess_close t1; sess_close h
}
for am in heap pgcolumnar; do
	fresh "kk_$am" "$am" 100
	printf -v "KK_$am" '%s' "$(keptkey "kk_$am")"
done
check "heap control: CIC UNIQUE over two rows of one key, one of which an UPDATE that keeps the key replaces while validate runs, fails (23505)" \
	"$KK_heap" "h|23505|kk_heap_u:false|2|waiting|ready|waiting|ok"
check "CIC UNIQUE over two rows of one key, one of which an UPDATE that keeps the key replaces while validate runs, waits for the UPDATE and fails (23505), and never leaves a valid index over both" \
	"$KK_pgcolumnar" "t1|23505|kk_pgcolumnar_u:false|2|waiting|ready|waiting|ok"

# Lock order across unique indexes. The table has a valid unique index on k, and CIC
# UNIQUE builds a second one on v while three sessions insert the same (k, v): h holds
# its row open; s1 starts while the new index is ready but not valid, and waits; the
# build finishes; s2 starts once both are valid, and waits. Then h rolls back. Each
# session takes its row's key locks in index OID order whatever the indexes' validity,
# so s1 and s2 wait on the same first lock: one inserts, the other fails (23505), and
# neither deadlocks (40P01).
lockorder() {	# lockorder TABLE -> s1 and s2 outcomes, sorted|CIC outcome|validity|rows with k 9001|holds|h
	local t="$1" tok h1 h2 h3 h4 h5 m1 m2
	psql_run "CREATE UNIQUE INDEX ${t}_a ON $t (k);"
	sess_open gate; sess_open cic; sess_open w; sess_open h; sess_open s1; sess_open s2
	g_lock
	sess_send cic "SET cic.gate = 'on'; CREATE UNIQUE INDEX CONCURRENTLY ${t}_b ON $t (v, (cic_gate(v)));"
	tok="$(sess_mark cic)"
	h1="$(waiting gate cic)"
	sess_run w "BEGIN; INSERT INTO $t VALUES (9600, 9600);"
	psql_run "INSERT INTO $t VALUES (9500, 9500);"
	g_unlock
	h2="$(waiting vxid cic)"
	g_lock
	sess_run w "COMMIT;"
	h3="$(waiting gate cic)"
	# an xid after the reference snapshot, so s1's xmin follows it and the build does
	# not wait for s1 (WaitForOlderSnapshots)
	q "SELECT txid_current();" > /dev/null
	sess_run h "BEGIN; INSERT INTO $t VALUES (9001, 9001);"
	sess_send s1 "INSERT INTO $t VALUES (9001, 9001);"
	m1="$(sess_mark s1)"
	h4="$(waiting other s1)"
	g_unlock
	sess_wait cic "$tok" 1200 || echo "-- CIC UNIQUE did not finish on $t" >&2
	sess_send s2 "INSERT INTO $t VALUES (9001, 9001);"
	m2="$(sess_mark s2)"
	h5="$(waiting other s2)"
	sess_run h "ROLLBACK;"
	sess_wait s1 "$m1" || echo "-- s1 did not finish on $t" >&2
	sess_wait s2 "$m2" || echo "-- s2 did not finish on $t" >&2
	echo "$(printf '%s\n' "$(sess_err s1)" "$(sess_err s2)" | sort | paste -sd,)|$(sess_err cic)|$(indexes_of "$t")|$(q "SELECT count(*) FROM $t WHERE k = 9001")|$h1|$h2|$h3|$h4|$h5|$(sess_err h)"
	sess_close gate; sess_close cic; sess_close w; sess_close h; sess_close s1; sess_close s2
}
for am in heap pgcolumnar; do
	fresh "lo_$am" "$am" 5000
	printf -v "LO_$am" '%s' "$(lockorder "lo_$am")"
done
check "heap control: two inserters of one row's keys in two unique indexes, one of them built concurrently meanwhile, serialize: one inserts, one fails (23505), no deadlock" \
	"$LO_heap" "23505,ok|ok|lo_heap_a:true,lo_heap_b:true|1|waiting|waiting|waiting|waiting|waiting|ok"
check "two inserters of one row's keys in two unique columnar indexes, one of them built concurrently meanwhile, serialize: one inserts, one fails (23505), no deadlock" \
	"$LO_pgcolumnar" "23505,ok|ok|lo_pgcolumnar_a:true,lo_pgcolumnar_b:true|1|waiting|waiting|waiting|waiting|waiting|ok"

# The unique-index cache across an invalidation. Two valid unique indexes, the second on
# a plpgsql expression. h holds (9001, 9001) open; s1, a new session, inserts the same
# row and waits for the first index's key lock; the table is analyzed meanwhile, which
# invalidates its relcache entry; h rolls back. s1 then computes its key for the second
# index, and compiling cic_gate reads the catalogs, which accepts the invalidation. The
# cache entry the lock loop was walking was freed there, and the loop read freed memory:
# on main, "unrecognized node type: 0" (XX000) in every round, and a segfault in the
# concurrent-build arm above. Three rounds, each with a new session.
cacheinval() {	# cacheinval TABLE -> s1's outcome in each round|its waits|rows with k 9001
	local t="$1" i m outs="" waits=""
	psql_run "CREATE UNIQUE INDEX ${t}_a ON $t (k); CREATE UNIQUE INDEX ${t}_b ON $t (v, (cic_gate(v)));"
	for i in 1 2 3; do
		sess_open h; sess_open s1
		sess_run h "BEGIN; INSERT INTO $t VALUES (9001, 9001);"
		sess_send s1 "INSERT INTO $t VALUES (9001, 9001);"
		m="$(sess_mark s1)"
		waits="$waits${waits:+,}$(waiting other s1)"
		psql_run "ANALYZE $t;"
		sess_run h "ROLLBACK;"
		# s1's backend can die here (main crashed in this loop): a session that never
		# printed its mark reports "unfinished", not the "ok" of a session without errors.
		if sess_wait s1 "$m"; then
			outs="$outs${outs:+,}$(sess_err s1)"
		else
			echo "-- s1 did not finish on $t" >&2
			outs="$outs${outs:+,}unfinished"
		fi
		sess_close h; sess_close s1
		psql_run "DELETE FROM $t WHERE k = 9001;"
	done
	echo "$outs|$waits|$(q "SELECT count(*) FROM $t WHERE k = 9001")"
}
for am in heap pgcolumnar; do
	fresh "ci_$am" "$am" 5000
	printf -v "CI_$am" '%s' "$(cacheinval "ci_$am")"
done
check "heap control: an inserter that waited out a conflict across an ANALYZE of the table inserts, in each of three rounds" \
	"$CI_heap" "ok,ok,ok|waiting,waiting,waiting|0"
check "an inserter that waited for one unique index's key lock across an ANALYZE of the table computes the next index's plpgsql key and inserts, in each of three rounds" \
	"$CI_pgcolumnar" "ok,ok,ok|waiting,waiting,waiting|0"

# ---- REINDEX CONCURRENTLY ------------------------------------------------------------------

for am in heap pgcolumnar; do
	fresh "ri_$am" "$am"
	psql_run "CREATE INDEX ri_${am}_i ON ri_$am (k, (cic_gate(k)));"
	conc "ri_$am" "REINDEX INDEX CONCURRENTLY ri_${am}_i;"
	printf -v "RI_$am" '%s' "$C_DDL|$(indexes_of "ri_$am")|$C_HOLDS|$C_WRITES|$C_READER"
	printf -v "RI_ANS_$am" '%s' "$(digest "$IOS" "ri_$am" k)|$(rows_digest "$IXS" "ri_$am")"
	printf -v "RI_SEQ_$am" '%s' "$(seq_as "ri_$am" "ri_${am}_i" k "ri_${am}_i")"

	fresh "rt_$am" "$am"
	# The gated index is created last, so core rebuilds and validates it last: a later
	# validate's reference snapshot would be newer than the reader's, and core would
	# wait for the reader, which waits for the REINDEX.
	psql_run "CREATE INDEX rt_${am}_v ON rt_$am (v); CREATE INDEX rt_${am}_i ON rt_$am (k, (cic_gate(k)));"
	conc "rt_$am" "REINDEX TABLE CONCURRENTLY rt_$am;"
	printf -v "RT_$am" '%s' "$C_DDL|$(indexes_of "rt_$am")|$C_HOLDS|$C_WRITES|$C_READER"
	printf -v "RT_ANS_$am" '%s' "$(digest "$IOS" "rt_$am" k)|$(rows_digest "$IXS" "rt_$am")|$(digest "$IOS" "rt_$am" v)"
	printf -v "RT_SEQ_$am" '%s' "$(seq_as "rt_$am" "rt_${am}_i" k "rt_${am}_i")|Index Only Scan using rt_${am}_v|$(digest "$SEQ" "rt_$am" v | cut -d'|' -f2)"
done
check "heap control: REINDEX INDEX CONCURRENTLY with writes in each phase leaves one valid index and no _ccnew" \
	"$RI_heap" "ok|ri_heap_i:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using ri_heap_i"
check "REINDEX INDEX CONCURRENTLY with writes in each phase leaves one valid columnar index and no _ccnew" \
	"$RI_pgcolumnar" "ok|ri_pgcolumnar_i:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using ri_pgcolumnar_i"
check_text "the index REINDEX INDEX CONCURRENTLY rebuilt answers as a seq scan does (md5)" "$RI_ANS_pgcolumnar" "$RI_SEQ_pgcolumnar"
check "heap control: REINDEX TABLE CONCURRENTLY with writes in each phase leaves both indexes valid and no _ccnew" \
	"$RT_heap" "ok|rt_heap_i:true,rt_heap_v:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using rt_heap_i"
check "REINDEX TABLE CONCURRENTLY with writes in each phase leaves both columnar indexes valid and no _ccnew" \
	"$RT_pgcolumnar" "ok|rt_pgcolumnar_i:true,rt_pgcolumnar_v:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using rt_pgcolumnar_i"
check_text "both indexes REINDEX TABLE CONCURRENTLY rebuilt answer as a seq scan does (md5)" "$RT_ANS_pgcolumnar" "$RT_SEQ_pgcolumnar"
check_text "premise: the reindexed columnar tables hold the same rows as their heap controls" \
	"$(rows_digest "$SEQ" ri_pgcolumnar | cut -d'|' -f2)|$(rows_digest "$SEQ" rt_pgcolumnar | cut -d'|' -f2)" \
	"$(rows_digest "$SEQ" ri_heap | cut -d'|' -f2)|$(rows_digest "$SEQ" rt_heap | cut -d'|' -f2)"

# REINDEX is how a stale entry is reclaimed (docs/limitations.md), and the concurrent
# form must reclaim as the plain one does (#1407): the build leaves out rows dead to
# every transaction, and validate must not put them back.
#
# AND IT MUST WHILE ANOTHER SESSION HOLDS A SNAPSHOT (#2379). Heap's concurrent build
# indexes exactly the rows its own MVCC snapshot sees; only a plain build asks for the
# horizon of every running snapshot. pgcolumnar asked for that horizon in both, so one
# idle REPEATABLE READ session anywhere kept every deleted row's entry, and this check
# flaked whenever another xdist worker had a snapshot open. Session hz now holds one,
# taken before the delete, so the arm no longer depends on what else is running. The
# build runs while hz is open: core then waits for hz (WaitForOlderSnapshots, a wait on
# its virtual xid), which is when hz counts the rows it still sees and commits.
#
# hz_sess_out NAME TAG -> the value the session printed after TAG:
hz_sess_out() { sed -n "s/^$2://p" "$PGC_WORKDIR/s_$1.out" | head -1; }
# size_verdict BEFORE AFTER -> reclaimed, when AFTER is under half BEFORE
size_verdict() {
	[ -n "$1" ] && [ -n "$2" ] && [ "$2" -lt $(($1 / 2)) ] && echo reclaimed || echo "kept:$1->$2"
}
# hz_build TABLE KIND [SETTINGS]: TABLE (a int) holds 1..100000 with index TABLE_a.
# hz takes its snapshot, a > 10000 is deleted, and KIND (reindex or cic, which drops
# TABLE_a first and builds it again) runs under SETTINGS while hz is open.
# -> hz's count|DDL waited for hz|DDL outcome|validity|size verdict
hz_build() {
	local t="$1" tok before ddl wt
	sess_open hz; sess_open hzd
	sess_run hz "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	psql_run "DELETE FROM $t WHERE a > 10000;"
	before="$(q "SELECT pg_relation_size('${t}_a')")"
	case "$2" in
		reindex) ddl="REINDEX INDEX CONCURRENTLY ${t}_a;" ;;
		cic) psql_run "DROP INDEX ${t}_a;"; ddl="CREATE INDEX CONCURRENTLY ${t}_a ON $t (a);" ;;
	esac
	sess_send hzd "${3:-} $ddl"
	tok="$(sess_mark hzd)"
	wt="$(waiting vxid hzd)"
	sess_run hz "$SEQ SELECT 'HZ:' || count(*) FROM $t; COMMIT;"
	sess_wait hzd "$tok" 1200 || echo "-- the DDL did not finish on $t" >&2
	echo "$(hz_sess_out hz HZ)|$wt|$(sess_err hzd)|$(indexes_of "$t")|$(size_verdict "$before" "$(q "SELECT pg_relation_size('${t}_a')")")"
	sess_close hz; sess_close hzd
}
hz_table() {	# hz_table TABLE AM: (a int) 1..100000 and its index TABLE_a
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (a int) USING $2;
	          INSERT INTO $1 SELECT g FROM generate_series(1, 100000) g; CREATE INDEX ${1}_a ON $1 (a);"
}
cc_reclaim() {	# cc_reclaim AM -> hz_build's answer for REINDEX INDEX CONCURRENTLY
	hz_table "rc_$1" "$1"
	hz_build "rc_$1" reindex
}
for am in heap pgcolumnar; do
	printf -v "RC_$am" '%s' "$(cc_reclaim "$am")"
	hz_table "hc_$am" "$am"
	printf -v "HC_$am" '%s' "$(hz_build "hc_$am" cic)"
done
check "premise: the held snapshot is older than the delete, and REINDEX INDEX and CREATE INDEX CONCURRENTLY wait for it after their build, on columnar and heap" \
	"$(cut -d'|' -f1-2 <<<"$RC_pgcolumnar")|$(cut -d'|' -f1-2 <<<"$HC_pgcolumnar")|$(cut -d'|' -f1-2 <<<"$RC_heap")|$(cut -d'|' -f1-2 <<<"$HC_heap")" \
	"100000|waiting|100000|waiting|100000|waiting|100000|waiting"
check "REINDEX INDEX CONCURRENTLY after a committed delete of most rows reclaims their entries, as heap's does" \
	"$(cut -d'|' -f5 <<<"$RC_pgcolumnar")|$(cut -d'|' -f5 <<<"$RC_heap")|$(q "$IOS SELECT count(*) FROM rc_pgcolumnar WHERE a > 0;" | tail -1)" \
	"reclaimed|reclaimed|10000"
check "heap control: with a snapshot older than the delete held elsewhere, REINDEX INDEX CONCURRENTLY leaves a valid index" \
	"$(cut -d'|' -f3-4 <<<"$RC_heap")" "ok|rc_heap_a:true"
check "with a snapshot older than the delete held elsewhere, REINDEX INDEX CONCURRENTLY leaves a valid columnar index" \
	"$(cut -d'|' -f3-4 <<<"$RC_pgcolumnar")" "ok|rc_pgcolumnar_a:true"
check "heap control: with a snapshot older than the delete held elsewhere, CREATE INDEX CONCURRENTLY leaves a valid index without the deleted rows' entries" \
	"$(cut -d'|' -f3-5 <<<"$HC_heap")" "ok|hc_heap_a:true|reclaimed"
check "with a snapshot older than the delete held elsewhere, CREATE INDEX CONCURRENTLY leaves a valid columnar index without the deleted rows' entries, as heap's" \
	"$(cut -d'|' -f3-5 <<<"$HC_pgcolumnar")" "ok|hc_pgcolumnar_a:true|reclaimed"
# Answers through each rebuilt index, three ways, against a seq scan of the same rows.
BMS="SET enable_seqscan = off; SET enable_indexscan = off; SET enable_indexonlyscan = off; SET pgcolumnar.enable_custom_scan = off;"
a_answers() {	# a_answers TABLE -> IOS plan|answer|bitmap plan|answer|index scan plan|answer, over a
	local qa="SELECT count(*) || ':' || md5(string_agg(a::text, ',' ORDER BY a)) FROM $1 WHERE a > 0"
	echo "$(plan_of "$IOS" "$qa")|$(q "$IOS $qa" | tail -1)|$(q "$BMS EXPLAIN (COSTS OFF) $qa" | grep -oE 'Bitmap Index Scan on [a-z0-9_]+' | head -1)|$(q "$BMS $qa" | tail -1)|$(plan_of "$IXS" "$qa")|$(q "$IXS $qa" | tail -1)"
}
a_seq_as() {	# a_seq_as TABLE -> a_answers as a seq scan would give them through TABLE_a
	local s
	s="$(q "$SEQ SELECT count(*) || ':' || md5(string_agg(a::text, ',' ORDER BY a)) FROM $1 WHERE a > 0" | tail -1)"
	echo "Index Only Scan using ${1}_a|$s|Bitmap Index Scan on ${1}_a|$s|Index Scan using ${1}_a|$s"
}
check_text "the columnar indexes REINDEX INDEX and CREATE INDEX CONCURRENTLY built with that snapshot held answer as a seq scan does: index-only, bitmap and by fetch (md5)" \
	"$(a_answers rc_pgcolumnar)|$(a_answers hc_pgcolumnar)" "$(a_seq_as rc_pgcolumnar)|$(a_seq_as hc_pgcolumnar)"

# A parallel build reads through the parallel scan's reader, not a private one, and
# every participant, the leader included, arrives with that scan (see #413): fixing the
# horizon for the serial branch alone leaves this one keeping every entry. Premise: the
# DEBUG1 line names the parallel branch.
# psql prints a DEBUG line's text only at the default verbosity.
PAR_HZ="\\set VERBOSITY default
SET max_parallel_maintenance_workers = 4; SET min_parallel_table_scan_size = '0';
        SET maintenance_work_mem = '256MB'; SET client_min_messages = debug1;"
for am in heap pgcolumnar; do
	hz_table "hp_$am" "$am"
	printf -v "HP_$am" '%s' "$(hz_build "hp_$am" reindex "$PAR_HZ")"
done
HP_BRANCH="$(grep -oE 'parallel index build on "hp_pgcolumnar_a_ccnew"' "$PGC_WORKDIR/s_hzd.out" | head -1)"
check "premise: with parallel maintenance workers, REINDEX INDEX CONCURRENTLY of the columnar index takes the parallel branch, and waits for the held snapshot" \
	"$HP_BRANCH|$(cut -d'|' -f1-2 <<<"$HP_pgcolumnar")" 'parallel index build on "hp_pgcolumnar_a_ccnew"|100000|waiting'
check "heap control: a parallel REINDEX INDEX CONCURRENTLY with a snapshot older than the delete held elsewhere reclaims the deleted rows' entries" \
	"$(cut -d'|' -f2-5 <<<"$HP_heap")" "waiting|ok|hp_heap_a:true|reclaimed"
check "a parallel REINDEX INDEX CONCURRENTLY of a columnar index with a snapshot older than the delete held elsewhere reclaims the deleted rows' entries, as heap's does" \
	"$(cut -d'|' -f3-5 <<<"$HP_pgcolumnar")" "ok|hp_pgcolumnar_a:true|reclaimed"
check_text "the columnar index the parallel REINDEX INDEX CONCURRENTLY built answers as a seq scan does: index-only, bitmap and by fetch (md5)" \
	"$(a_answers hp_pgcolumnar)" "$(a_seq_as hp_pgcolumnar)"

# REINDEX TABLE CONCURRENTLY on a partitioned table runs core's loop over the partitions,
# one transaction each, so only the first partition (the lower OID) is built while hz is
# open: core waits for hz there. Two partitions of one access method; the first is the
# one asserted.
hz_part() {	# hz_part AM -> hz's count|waited|DDL|first partition's verdict|second's
	local p="hq_$1" tok b1 b2 wt
	psql_run "DROP TABLE IF EXISTS $p; CREATE TABLE $p (a int) PARTITION BY RANGE (a);
	          CREATE TABLE ${p}_1 PARTITION OF $p FOR VALUES FROM (1) TO (50001) USING $1;
	          CREATE TABLE ${p}_2 PARTITION OF $p FOR VALUES FROM (50001) TO (100001) USING $1;
	          INSERT INTO $p SELECT g FROM generate_series(1, 100000) g; CREATE INDEX ${p}_a ON $p (a);"
	sess_open hz; sess_open hzd
	sess_run hz "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	psql_run "DELETE FROM $p WHERE a % 10 <> 0;"
	b1="$(q "SELECT pg_relation_size('${p}_1_a_idx')")"; b2="$(q "SELECT pg_relation_size('${p}_2_a_idx')")"
	sess_send hzd "REINDEX TABLE CONCURRENTLY $p;"
	tok="$(sess_mark hzd)"
	wt="$(waiting vxid hzd)"
	sess_run hz "$SEQ SELECT 'HZ:' || count(*) FROM $p; COMMIT;"
	sess_wait hzd "$tok" 1200 || echo "-- the DDL did not finish on $p" >&2
	echo "$(hz_sess_out hz HZ)|$wt|$(sess_err hzd)|$(size_verdict "$b1" "$(q "SELECT pg_relation_size('${p}_1_a_idx')")")|$(size_verdict "$b2" "$(q "SELECT pg_relation_size('${p}_2_a_idx')")")"
	sess_close hz; sess_close hzd
}
for am in heap pgcolumnar; do
	printf -v "HQ_$am" '%s' "$(hz_part "$am")"
done
check "heap control: REINDEX TABLE CONCURRENTLY on a partitioned table, with a snapshot older than the delete held elsewhere, reclaims the deleted rows' entries in each partition" \
	"$HQ_heap" "100000|waiting|ok|reclaimed|reclaimed"
check "REINDEX TABLE CONCURRENTLY on a partitioned columnar table, with a snapshot older than the delete held elsewhere, reclaims the deleted rows' entries in each partition, as heap's does" \
	"$HQ_pgcolumnar" "100000|waiting|ok|reclaimed|reclaimed"
# A TRANSACTION THAT HOLDS AN XID BUT NO SNAPSHOT (#2380 review, B1). A snapshot's
# xmin is the oldest xid still running, so an idle READ COMMITTED transaction that has
# written anything becomes the build snapshot's xmin. The delete committed after it is
# above that xmin and not in xip: committed under the build's full snapshot, in
# progress under its xmin alone. Core does not wait for such a transaction (it has no
# snapshot, and holds no lock on the table), so the build runs while it is open. The
# arms above cannot tell the full snapshot from its xmin alone, because their held
# snapshot has no xid; this one can.
# xi_build AM -> X held an xid|DDL outcome|validity|size verdict|rows through the index
xi_build() {
	local t="xi_$1" before r
	hz_table "$t" "$1"
	psql_run "CREATE TABLE IF NOT EXISTS xi_side (x int);"
	sess_open xi
	sess_run xi "BEGIN; INSERT INTO xi_side VALUES (1); SELECT 'XI:' || (txid_current() > 0);"
	psql_run "DELETE FROM $t WHERE a > 10000;"
	before="$(q "SELECT pg_relation_size('${t}_a')")"
	r="$(psql_block "REINDEX INDEX CONCURRENTLY ${t}_a;")"
	echo "$(hz_sess_out xi XI)|$r|$(indexes_of "$t")|$(size_verdict "$before" "$(q "SELECT pg_relation_size('${t}_a')")")|$(q "$IOS SELECT count(*) FROM $t WHERE a > 0;" | tail -1)"
	sess_run xi "COMMIT;"
	sess_close xi
}
for am in heap pgcolumnar; do
	printf -v "XI_$am" '%s' "$(xi_build "$am")"
done
check "heap control: REINDEX INDEX CONCURRENTLY while an idle transaction that holds an xid is open reclaims the deleted rows' entries" \
	"$XI_heap" "true|ok|xi_heap_a:true|reclaimed|10000"
check "REINDEX INDEX CONCURRENTLY of a columnar index while an idle transaction that holds an xid is open reclaims the deleted rows' entries, as heap's does" \
	"$XI_pgcolumnar" "true|ok|xi_pgcolumnar_a:true|reclaimed|10000"

HQ_K="SELECT count(*) || ':' || md5(string_agg(a::text, ',' ORDER BY a)) FROM hq_pgcolumnar WHERE a > 0"
hq_answer() {	# hq_answer SETTINGS -> index nodes in the plan of HQ_K|its answer
	echo "$(q "$1 EXPLAIN (COSTS OFF) $HQ_K" | grep -cE 'Index (Only )?Scan using')|$(q "$1 $HQ_K" | tail -1)"
}
check_text "the partition indexes it rebuilt answer as a seq scan does, index-only and by fetch (md5)" \
	"$(hq_answer "$IOS")|$(hq_answer "$IXS")" "2|$(q "$SEQ $HQ_K" | tail -1)|2|$(q "$SEQ $HQ_K" | tail -1)"

# Writes during the build, with hz open. The build's snapshot is taken when the gate
# stops it (phase 1). Then reader hr takes a snapshot, and a writer commits a delete of
# rows the build's snapshot sees (k 1001 to 1050, 42 live), inserts, and an update. The
# build indexes the deleted rows as live, because its snapshot sees them. No snapshot that
# sees them can use the new index: core waits for hr and for hz before it marks the index
# valid or swaps it in, and that wait is asserted here. That wait is what makes heap's rule
# safe, and it is also why no reader can be shown finding those rows through the new
# index. Validate adds the inserted and updated rows, which the build's snapshot missed.
hz_writes() {	# hz_writes TABLE DDL -> holds|writes|hr's and hz's counts|DDL|validity
	local t="$1" tok h1 h2 h3 w1
	sess_open gate; sess_open hz; sess_open hzd; sess_open hr
	sess_run hz "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	psql_run "DELETE FROM $t WHERE k > 15000;"
	g_lock
	sess_send hzd "SET cic.gate = 'on'; $2"
	tok="$(sess_mark hzd)"
	h1="$(waiting gate hzd)"
	sess_run hr "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	w1="$(psql_block "DELETE FROM $t WHERE k BETWEEN 1001 AND 1050;
	                  INSERT INTO $t SELECT g, g FROM generate_series(100001, 100200) g;
	                  UPDATE $t SET k = k + 200000 WHERE k BETWEEN 2001 AND 2100;")"
	g_unlock
	h2="$(waiting vxid hzd)"
	sess_run hr "$SEQ SELECT 'HR:' || count(*) FROM $t WHERE k BETWEEN 1001 AND 1050; COMMIT;"
	h3="$(waiting vxid hzd)"
	sess_run hz "$SEQ SELECT 'HZ:' || count(*) FROM $t WHERE k > 15000; COMMIT;"
	sess_wait hzd "$tok" 1200 || echo "-- the DDL did not finish on $t" >&2
	echo "$h1|$h2|$h3|$w1|$(hz_sess_out hr HR)|$(hz_sess_out hz HZ)|$(sess_err hzd)|$(indexes_of "$t")"
	sess_close gate; sess_close hz; sess_close hzd; sess_close hr
}
# k_answers TABLE INDEX -> IOS|bitmap over k, by fetch over (k, v), and the window's rows by fetch
k_answers() {
	local qk="SELECT count(*) || ':' || md5(string_agg(k::text, ',' ORDER BY k)) FROM $1 WHERE k > 0"
	local qw="SELECT count(*) FROM $1 WHERE k BETWEEN 100001 AND 202100"
	echo "$(digest "$IOS" "$1" k)|$(q "$BMS EXPLAIN (COSTS OFF) $qk" | grep -oE 'Bitmap Index Scan on [a-z0-9_]+' | head -1)|$(q "$BMS $qk" | tail -1)|$(rows_digest "$IXS" "$1")|$(plan_of "$IXS" "$qw")|$(q "$IXS $qw" | tail -1)"
}
k_seq_as() {	# k_seq_as TABLE INDEX -> k_answers as a seq scan would give them
	local k
	k="$(digest "$SEQ" "$1" k | cut -d'|' -f2)"
	echo "Index Only Scan using $2|$k|Bitmap Index Scan on $2|$k|Index Scan using $2|$(rows_digest "$SEQ" "$1" | cut -d'|' -f2)|Index Scan using $2|$(q "$SEQ SELECT count(*) FROM $1 WHERE k BETWEEN 100001 AND 202100" | tail -1)"
}
for am in heap pgcolumnar; do
	fresh "hw_$am" "$am"
	printf -v "HW_$am" '%s' "$(hz_writes "hw_$am" "CREATE INDEX CONCURRENTLY hw_${am}_i ON hw_$am (k, (cic_gate(k)));")"
	printf -v "HW_ANS_$am" '%s' "$(k_answers "hw_$am" "hw_${am}_i")"
	printf -v "HW_SEQ_$am" '%s' "$(k_seq_as "hw_$am" "hw_${am}_i")"
	fresh "hx_$am" "$am"
	psql_run "CREATE INDEX hx_${am}_i ON hx_$am (k, (cic_gate(k)));"
	printf -v "HX_$am" '%s' "$(hz_writes "hx_$am" "REINDEX INDEX CONCURRENTLY hx_${am}_i;")"
	printf -v "HX_ANS_$am" '%s' "$(k_answers "hx_$am" "hx_${am}_i")"
	printf -v "HX_SEQ_$am" '%s' "$(k_seq_as "hx_$am" "hx_${am}_i")"
done
check "premise: the build is held at the gate, then waits for the reader that sees the deleted rows and for the held snapshot; the writes landed; both snapshots saw their rows" \
	"$(cut -d'|' -f1-6 <<<"$HW_pgcolumnar")|$(cut -d'|' -f1-6 <<<"$HX_pgcolumnar")" \
	"waiting|waiting|waiting|ok|42|4285|waiting|waiting|waiting|ok|42|4285"
check "heap control: CREATE INDEX and REINDEX INDEX CONCURRENTLY with writes during the build and a snapshot older than a delete held elsewhere leave valid indexes" \
	"$(cut -d'|' -f1-8 <<<"$HW_heap")|$(cut -d'|' -f7-8 <<<"$HX_heap")" "waiting|waiting|waiting|ok|42|4285|ok|hw_heap_i:true|ok|hx_heap_i:true"
check "CREATE INDEX and REINDEX INDEX CONCURRENTLY with writes during the build and a snapshot older than a delete held elsewhere leave valid columnar indexes" \
	"$(cut -d'|' -f7-8 <<<"$HW_pgcolumnar")|$(cut -d'|' -f7-8 <<<"$HX_pgcolumnar")" "ok|hw_pgcolumnar_i:true|ok|hx_pgcolumnar_i:true"
check_text "heap control: those indexes answer as a seq scan does, and find the rows inserted and updated during the build (md5)" \
	"$HW_ANS_heap|$HX_ANS_heap" "$HW_SEQ_heap|$HX_SEQ_heap"
check_text "the columnar indexes built with writes during the build and that snapshot held answer as a seq scan does: index-only, bitmap and by fetch, and find the rows inserted and updated during the build (md5)" \
	"$HW_ANS_pgcolumnar|$HX_ANS_pgcolumnar" "$HW_SEQ_pgcolumnar|$HX_SEQ_pgcolumnar"
check_text "premise: the columnar tables and their heap controls hold the same rows after those writes" \
	"$(rows_digest "$SEQ" hw_pgcolumnar | cut -d'|' -f2)|$(rows_digest "$SEQ" hx_pgcolumnar | cut -d'|' -f2)" \
	"$(rows_digest "$SEQ" hw_heap | cut -d'|' -f2)|$(rows_digest "$SEQ" hx_heap | cut -d'|' -f2)"

# CIC UNIQUE with hz open. A key deleted and inserted again before the build is not a
# duplicate: the build's snapshot sees only the new row (no false 23505). A key inserted
# twice before the build is one, and the build itself fails (23505), before any wait for
# hz. -> waited for hz or finished first|DDL|validity
hz_unique() {	# hz_unique TABLE WRITE_SQL
	local t="$1" tok i st="finished"
	sess_open hz; sess_open hzd
	sess_run hz "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	psql_run "$2"
	sess_send hzd "CREATE UNIQUE INDEX CONCURRENTLY ${t}_u ON $t (k);"
	tok="$(sess_mark hzd)"
	for i in $(seq 1 300); do
		grep -qx "$tok" "$PGC_WORKDIR/s_hzd.out" && break
		[ "$(waiting vxid hzd 1)" = waiting ] && { st=waiting; break; }
	done
	sess_run hz "COMMIT;"
	sess_wait hzd "$tok" 1200 || echo "-- CIC UNIQUE did not finish on $t" >&2
	echo "$st|$(sess_err hzd)|$(indexes_of "$t")"
	sess_close hz; sess_close hzd
}
for am in heap pgcolumnar; do
	fresh "hu_$am" "$am" 5000
	printf -v "HU_$am" '%s' "$(hz_unique "hu_$am" "DELETE FROM hu_$am WHERE k BETWEEN 2401 AND 2500; INSERT INTO hu_$am SELECT g, -g FROM generate_series(2401, 2500) g;")"
	fresh "hd_$am" "$am" 5000
	printf -v "HD_$am" '%s' "$(hz_unique "hd_$am" "INSERT INTO hd_$am VALUES (2500, -1);")"
done
check "heap control: with a snapshot older than a delete held elsewhere, CIC UNIQUE over keys deleted and inserted again succeeds" \
	"$HU_heap" "waiting|ok|hu_heap_u:true"
check "with a snapshot older than a delete held elsewhere, CIC UNIQUE on columnar over keys deleted and inserted again succeeds (no false 23505), as on heap" \
	"$HU_pgcolumnar" "waiting|ok|hu_pgcolumnar_u:true"
check "heap control: with a snapshot held elsewhere, CIC UNIQUE over a duplicate committed before the build fails in the build (23505)" \
	"$HD_heap" "finished|23505|hd_heap_u:false"
check "with a snapshot held elsewhere, CIC UNIQUE on columnar over a duplicate committed before the build fails in the build (23505), as on heap" \
	"$HD_pgcolumnar" "finished|23505|hd_pgcolumnar_u:false"
check_text "the columnar unique index built over the reused keys answers as a seq scan does (md5)" \
	"$(digest "$IOS" hu_pgcolumnar k)|$(rows_digest "$IXS" hu_pgcolumnar)" "$(seq_as hu_pgcolumnar hu_pgcolumnar_u k hu_pgcolumnar_u)"

# A PLAIN build keeps the rows hz still sees (#1341): only a concurrent build may use its
# own snapshot, because core waits for nobody before a plain index is used. After a
# plain REINDEX, hz's index scans must answer as its seq scan does.
hz_plain() {	# hz_plain TABLE -> hz's IOS|bitmap|by fetch|seq answers over k, under its snapshot
	local t="$1" qk="SELECT count(*) || ':' || md5(string_agg(k::text, ',' ORDER BY k)) FROM $1 WHERE k > 0"
	sess_open hz
	sess_run hz "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"
	psql_run "DELETE FROM $t WHERE k > 15000; REINDEX INDEX ${t}_k;"
	sess_run hz "$IOS SELECT 'IO:' || ($qk); RESET ALL; $BMS SELECT 'BM:' || ($qk); RESET ALL;
	             $IXS SELECT 'IX:' || ($qk); RESET ALL; $SEQ SELECT 'SQ:' || ($qk); COMMIT;"
	echo "$(hz_sess_out hz IO)|$(hz_sess_out hz BM)|$(hz_sess_out hz IX)|$(hz_sess_out hz SQ)"
	sess_close hz
}
for am in heap pgcolumnar; do
	fresh "hn_$am" "$am"
	psql_run "CREATE INDEX hn_${am}_k ON hn_$am (k);"
	printf -v "HN_$am" '%s' "$(hz_plain "hn_$am")"
	printf -v "HN_PLANS_$am" '%s' "$(plan_of "$IOS" "SELECT count(*) FROM hn_$am WHERE k > 0")|$(q "$BMS EXPLAIN (COSTS OFF) SELECT count(*) FROM hn_$am WHERE k > 0" | grep -oE 'Bitmap Index Scan on [a-z0-9_]+' | head -1)|$(plan_of "$IXS" "SELECT k FROM hn_$am WHERE k > 0")"
done
HN_SQ="$(cut -d'|' -f4 <<<"$HN_pgcolumnar")"
check "premise: the plain REINDEX's index is the one an index-only, a bitmap and an index scan read, and the held snapshot still sees the deleted rows" \
	"$HN_PLANS_pgcolumnar|$(cut -d: -f1 <<<"$HN_SQ")" "Index Only Scan using hn_pgcolumnar_k|Bitmap Index Scan on hn_pgcolumnar_k|Index Scan using hn_pgcolumnar_k|17143"
check_text "heap control: after a plain REINDEX, a snapshot older than the delete finds every row it sees through the index, three ways (md5)" \
	"$(cut -d'|' -f1-3 <<<"$HN_heap")" "$(cut -d'|' -f4 <<<"$HN_heap")|$(cut -d'|' -f4 <<<"$HN_heap")|$(cut -d'|' -f4 <<<"$HN_heap")"
check_text "after a plain REINDEX of a columnar index, a snapshot older than the delete finds every row it sees through the index: index-only, bitmap and by fetch (md5)" \
	"$(cut -d'|' -f1-3 <<<"$HN_pgcolumnar")" "$HN_SQ|$HN_SQ|$HN_SQ"

# REINDEX TABLE CONCURRENTLY on a partitioned table goes through core's loop over the
# partitions: two columnar partitions and a heap one beside them, each with two indexes
# from the parent's, one of them unique.
psql_run "CREATE TABLE pt (k int, v int) PARTITION BY RANGE (k);
          CREATE TABLE pt_c1 PARTITION OF pt FOR VALUES FROM (1) TO (10001) USING pgcolumnar;
          CREATE TABLE pt_c2 PARTITION OF pt FOR VALUES FROM (10001) TO (20001) USING pgcolumnar;
          CREATE TABLE pt_h PARTITION OF pt FOR VALUES FROM (20001) TO (30001) USING heap;
          INSERT INTO pt SELECT g, g FROM generate_series(1, 30000) g; DELETE FROM pt WHERE k % 7 = 0;
          CREATE INDEX pt_v ON pt (v); CREATE UNIQUE INDEX pt_k ON pt (k);"
PT_PARTS="('pt_c1'::regclass, 'pt_c2'::regclass, 'pt_h'::regclass)"
PT_LAST="$(q "SELECT max(indexrelid::int8) FROM pg_index WHERE indrelid IN $PT_PARTS")"
PT_DDL="$(state "REINDEX TABLE CONCURRENTLY pt;")"
# a rebuilt index is a new one: core swaps the _ccnew index in under the old name
PT_NEW="$(q "SELECT count(*) FROM pg_index WHERE indrelid IN $PT_PARTS AND indexrelid::int8 > ${PT_LAST:-0}")"
PT_IDX="$(q "SELECT string_agg(c.relname || ':' || i.indisvalid, ',' ORDER BY c.relname)
             FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
             WHERE i.indrelid IN ('pt'::regclass, 'pt_c1'::regclass, 'pt_c2'::regclass, 'pt_h'::regclass)")"
# only the partitioned table's own: an earlier arm's failure may have left one elsewhere
PT_CC="$(q "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
            WHERE i.indrelid IN ('pt'::regclass, 'pt_c1'::regclass, 'pt_c2'::regclass, 'pt_h'::regclass)
              AND c.relname LIKE '%ccnew%'")"
pt_answer() {	# pt_answer SETTINGS QUERY -> index nodes in the plan|count:md5
	echo "$(q "$1 EXPLAIN (COSTS OFF) $2" | grep -cE 'Index (Only )?Scan using')|$(q "$1 $2" | tail -1)"
}
PT_K="SELECT count(*) || ':' || md5(string_agg(k::text, ',' ORDER BY k)) FROM pt WHERE k > 0"
PT_V="SELECT count(*) || ':' || md5(string_agg(v::text, ',' ORDER BY v)) FROM pt WHERE v > 0"
PT_R="SELECT count(*) || ':' || md5(string_agg(k || '/' || v, ',' ORDER BY k, v)) FROM pt WHERE k > 0"
check "REINDEX TABLE CONCURRENTLY on a partitioned table with columnar and heap partitions leaves every index valid and no _ccnew" \
	"$PT_DDL|$PT_IDX|$PT_CC" \
	"ok|pt_c1_k_idx:true,pt_c1_v_idx:true,pt_c2_k_idx:true,pt_c2_v_idx:true,pt_h_k_idx:true,pt_h_v_idx:true,pt_k:true,pt_v:true|0"
check_text "the partition indexes REINDEX TABLE CONCURRENTLY rebuilt answer as a seq scan does, index-only and by fetch (md5)" \
	"rebuilt $PT_NEW|$(pt_answer "$IOS" "$PT_K")|$(pt_answer "$IOS" "$PT_V")|$(pt_answer "$IXS" "$PT_R")" \
	"rebuilt 6|3|$(q "$SEQ $PT_K" | tail -1)|3|$(q "$SEQ $PT_V" | tail -1)|3|$(q "$SEQ $PT_R" | tail -1)"

# ---- a rewrite verb run by hand during a concurrent build ----------------------------------
#
# compact_rewrite and recluster are function calls: the statement holds a snapshot while
# it waits for SHARE UPDATE EXCLUSIVE, which the build holds. After validate the build
# waits for that snapshot (WaitForOlderSnapshots), so the two deadlock. The verb began
# waiting first, while the build was held in validate, and its one deadlock check found
# no cycle. The build's check, a deadlock_timeout after it starts waiting, finds one, so
# the build is the side that fails. VACUUM and the maintenance daemon are left out of
# that wait by core; a verb run by hand is not. Columnar only: heap has no such verb.
#
# Two races made that timing-dependent (#2392). If the verb began waiting less than its
# deadlock_timeout before the hold ended, its own check ran after the build began waiting,
# and the verb failed. If it took its snapshot after the build's validate transaction ended,
# there was no cycle at all. So the verb's session sets deadlock_timeout far past the hold and
# reads it back, and the first check requires the build to be still held once the verb waits.
#
# The build waits only for snapshots whose xmin is at or before its reference snapshot's. Any xid
# assigned on the cluster between that snapshot and the verb's statement snapshot made the verb's
# xmin newer, so the build never waited for it and there was no cycle (#2392, #2421). So the verb
# runs in a transaction whose cursor took its snapshot before the build began.
rwcic() {	# rwcic TABLE VERB_SQL -> held|verb waiting|still held|verb's deadlock_timeout|build|validity|verb|live rows before|after
	local t="$1" tok before h1 w1 h2 dt
	before="$(q "SELECT count(*) FROM $t")"
	sess_open cic; sess_open rw
	sess_run rw "BEGIN; DECLARE pin CURSOR FOR SELECT 1;"
	sess_send cic "SET pgcolumnar.validate_hold_ms = 4000; CREATE INDEX CONCURRENTLY ${t}_i ON $t (k);"
	tok="$(sess_mark cic)"
	h1="$(held cic)"
	sess_run rw "SET deadlock_timeout = '60s'; SELECT 'DT:' || current_setting('deadlock_timeout');"
	dt="$(sed -n 's/^DT://p' "$PGC_WORKDIR/s_rw.out" | head -1)"
	sess_send rw "$2"
	w1="$(waiting other rw)"
	h2="$(held cic 1)"
	# the verb's transaction ends first: a verb that did not wait would otherwise hold the build's wait
	sess_send rw "COMMIT;"
	sess_wait rw "$(sess_mark rw)" 1200 || echo "-- the verb did not finish on $t" >&2
	sess_wait cic "$tok" 1200 || echo "-- the DDL did not finish on $t" >&2
	echo "$h1|$w1|$h2|$dt|$(sess_err cic)|$(indexes_of "$t")|$(sess_err rw)|$before|$(q "SELECT count(*) FROM $t")"
	sess_close cic; sess_close rw
}
for verb in compact_rewrite recluster; do
	fresh "rw_$verb" pgcolumnar
	case "$verb" in
		compact_rewrite) sql="SELECT pgcolumnar.compact_rewrite('rw_$verb', 0.0);" ;;
		recluster) sql="SELECT pgcolumnar.recluster('rw_$verb', 'v');" ;;
	esac
	RW="$(rwcic "rw_$verb" "$sql")"
	check "a $verb run by hand waits for the table's lock while the build is still held in validate, with the verb's deadlock_timeout read back as 1min" \
		"$(cut -d'|' -f1-4 <<<"$RW")" "held|waiting|held|1min"
	check "a $verb run by hand during a concurrent build deadlocks with it: the build fails (40P01) and leaves its index invalid, and the $verb succeeds" \
		"$(cut -d'|' -f5-7 <<<"$RW")" "40P01|rw_${verb}_i:false|ok"
	check "the table keeps its live rows across a $verb that deadlocked with a concurrent build" \
		"$(cut -d'|' -f8-9 <<<"$RW")" "17143|17143"
done

check "no backend terminated by signal during the scenarios" "$(( $(crashes) - crashes_before ))" "0"

pgc_summary
