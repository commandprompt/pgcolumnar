#!/usr/bin/env bash
#
# A rewrite inside a REPEATABLE READ or SERIALIZABLE transaction must not change what
# that transaction sees (#2167).
#
# compact_rewrite, recluster, cluster, vacuum and vacuum_sorted read the newest
# committed rows, because a row they skipped would be lost when they retire the old
# groups. They write those rows into groups the calling transaction owns, and a
# transaction always sees its own rows. So a REPEATABLE READ transaction that ran one
# of them saw a row another session inserted after its snapshot, and lost a row
# another session deleted after it. Heap's CLUSTER keeps each row's xmin and xmax, so
# the transaction sees neither change (the heap control below).
#
# A row group has one xmin for all its rows, so a rewrite cannot keep them. Instead,
# at those levels, the verb compares what the transaction's snapshot and its own read
# see of the groups it rewrites. When they differ it raises a serialization failure
# (40001), and a retry, with a new snapshot, runs. When they agree it runs, and the
# transaction sees the rows it saw before.
#
# The maintenance daemon runs these verbs too, and it now forces READ COMMITTED, as
# core's autovacuum does, so a default_transaction_isolation of repeatable read does not
# make it refuse on every busy table. The last arm checks that.
#
# Every other arm is sequential: session A takes its snapshot, session B commits its
# change from inside A's script (psql \!), then A runs the verb. Each session has a
# statement_timeout and a lock_timeout, so a hang fails the arm instead of the run.
#
# Usage:  test/rewrite_snapshot.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

RS_OPTS="-c statement_timeout=60s -c lock_timeout=30s"
RS_MSG='could not rewrite table "%s": rows changed after this transaction'"'"'s snapshot'

# The other session's change, as SQL, by name. TBL is the arm's table.
rs_change() {	# rs_change NAME TBL
	case "$1" in
		none) echo "SELECT 1;" ;;
		ins) echo "INSERT INTO $2 VALUES (70, 30);" ;;
		del) echo "DELETE FROM $2 WHERE id = 3;" ;;
		both) echo "INSERT INTO $2 VALUES (70, 30); DELETE FROM $2 WHERE id = 3;" ;;
		replace) echo "DELETE FROM $2 WHERE id BETWEEN 101 AND 105; SELECT pgcolumnar.compact_rewrite('$2', 0.0);" ;;
	esac
}

# rs_race TBL AM ISO CHANGE VERB [PRE] [SECOND]
#   -> "ok|<count>|<sum of id> A reads after the verb|<count>|<sum> after commit"
#   or "<SQLSTATE>|<message>|<count>|<sum> after the rollback"
# The table holds ids 1-50 in one group (51-60 deleted, so compact_rewrite has work),
# plus ids 101-110 in a second group when SECOND is set. PRE runs in A's transaction
# after its snapshot and before the verb.
rs_race() {
	local tbl="$1" am="$2" iso="$3" change="$4" verb="$5" pre="${6:-}" second="${7:-}"
	local bsql="$PGC_WORKDIR/$tbl.b.sql" out="$PGC_WORKDIR/$tbl.a.out" err
	psql_run "DROP TABLE IF EXISTS $tbl; CREATE TABLE $tbl (id int PRIMARY KEY, v int) USING $am;
	          CREATE INDEX ${tbl}_v ON $tbl (v);
	          INSERT INTO $tbl SELECT g, 100 - g FROM generate_series(1, 60) g;
	          DELETE FROM $tbl WHERE id > 50;"
	[ -n "$second" ] && psql_run "INSERT INTO $tbl SELECT g, g FROM generate_series(101, 110) g;"
	rs_change "$change" "$tbl" > "$bsql"
	env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$RS_OPTS" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -Atq -v ON_ERROR_STOP=1 -v VERBOSITY=verbose > "$out" 2>&1 <<SQL
BEGIN ISOLATION LEVEL $iso;
SELECT 'snap|' || count(*) FROM $tbl;
\\! env PGOPTIONS="$RS_OPTS" psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $PGC_DB -q -v ON_ERROR_STOP=1 -f $bsql > /dev/null 2>&1
$pre
SELECT $verb;
SELECT 'after|' || count(*) || '|' || coalesce(sum(id), 0) FROM $tbl;
COMMIT;
SQL
	err="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):[[:space:]]*\(.*\)$/\1|\2/p' "$out" | head -1)"
	if [ -n "$err" ]; then
		echo "$err|$(q "SELECT count(*) || '|' || coalesce(sum(id), 0) FROM $tbl")"
	else
		echo "ok|$(sed -n 's/^after|//p' "$out" | head -1)|$(q "SELECT count(*) || '|' || coalesce(sum(id), 0) FROM $tbl")"
	fi
}
msg() { printf "$RS_MSG" "$1"; }

# ---- heap's answer ------------------------------------------------------------------
#
# CLUSTER copies each row with its xmin and xmax, so the REPEATABLE READ transaction
# still counts 50 rows summing 1275: row 70, inserted after its snapshot, stays
# invisible, and row 3, deleted after it, stays visible. The commit then shows both.
check "heap control: CLUSTER at REPEATABLE READ keeps a row inserted and a row deleted after the snapshot as the snapshot saw them" \
	"$(rs_race rs_heap heap 'REPEATABLE READ' both 'NULL; CLUSTER rs_heap USING rs_heap_v')" "ok|50|1275|50|1342"

# ---- a change after the snapshot: refused ------------------------------------------
#
# Each arm's other session inserts row 70 (a new group), deletes row 3 (a deletion in
# a group the verb rewrites), or both. Before #2167 each verb ran and A then counted
# 51|1345, 49|1272 or 50|1342. The rollback leaves the other session's change alone.
check "recluster at REPEATABLE READ raises 40001 when a row was inserted after the snapshot" \
	"$(rs_race rs_rc_ins pgcolumnar 'REPEATABLE READ' ins "pgcolumnar.recluster('rs_rc_ins', 'v')")" \
	"40001|$(msg rs_rc_ins)|51|1345"
check "recluster at REPEATABLE READ raises 40001 when a row was deleted after the snapshot" \
	"$(rs_race rs_rc_del pgcolumnar 'REPEATABLE READ' del "pgcolumnar.recluster('rs_rc_del', 'v')")" \
	"40001|$(msg rs_rc_del)|49|1272"
check "recluster at SERIALIZABLE raises 40001 when a row was inserted after the snapshot" \
	"$(rs_race rs_rc_ser pgcolumnar 'SERIALIZABLE' ins "pgcolumnar.recluster('rs_rc_ser', 'v')")" \
	"40001|$(msg rs_rc_ser)|51|1345"
check "compact_rewrite at REPEATABLE READ raises 40001 when a row in a group it rewrites was deleted after the snapshot" \
	"$(rs_race rs_cr_del pgcolumnar 'REPEATABLE READ' del "pgcolumnar.compact_rewrite('rs_cr_del', 0.0)")" \
	"40001|$(msg rs_cr_del)|49|1272"
check "cluster at REPEATABLE READ raises 40001 when a row was inserted after the snapshot" \
	"$(rs_race rs_cl_ins pgcolumnar 'REPEATABLE READ' ins "pgcolumnar.cluster('rs_cl_ins', 'v')")" \
	"40001|$(msg rs_cl_ins)|51|1345"
check "cluster at REPEATABLE READ raises 40001 when a row was deleted after the snapshot" \
	"$(rs_race rs_cl_del pgcolumnar 'REPEATABLE READ' del "pgcolumnar.cluster('rs_cl_del', 'v')")" \
	"40001|$(msg rs_cl_del)|49|1272"
# The other session deletes five rows of the second group, then its compact_rewrite
# replaces both groups with two new ones. The two snapshots list as many groups, with
# no deleted rows in the new ones, and only the group numbers differ. 60 rows at the
# snapshot; before #2167 A counted 55 after its cluster.
check "cluster at REPEATABLE READ raises 40001 when another session's compact_rewrite replaced its groups after the snapshot" \
	"$(rs_race rs_cl_rep pgcolumnar 'REPEATABLE READ' replace "pgcolumnar.cluster('rs_cl_rep', 'v')" '' second)" \
	"40001|$(msg rs_cl_rep)|55|1815"
# The Hilbert verbs reach the same two rewrites with another curve (#2249 review, B2).
check "recluster_hilbert at REPEATABLE READ raises 40001 when a row was inserted after the snapshot" \
	"$(rs_race rs_rh_ins pgcolumnar 'REPEATABLE READ' ins "pgcolumnar.recluster_hilbert('rs_rh_ins', 'v')")" \
	"40001|$(msg rs_rh_ins)|51|1345"
check "cluster_hilbert at REPEATABLE READ raises 40001 when a row was inserted after the snapshot" \
	"$(rs_race rs_ch_ins pgcolumnar 'REPEATABLE READ' ins "pgcolumnar.cluster_hilbert('rs_ch_ins', 'v')")" \
	"40001|$(msg rs_ch_ins)|51|1345"
check "vacuum at REPEATABLE READ raises 40001 when rows were inserted and deleted after the snapshot" \
	"$(rs_race rs_va pgcolumnar 'REPEATABLE READ' both "pgcolumnar.vacuum('rs_va')")" \
	"40001|$(msg rs_va)|50|1342"
check "vacuum_sorted at REPEATABLE READ raises 40001 when rows were inserted and deleted after the snapshot" \
	"$(rs_race rs_vs pgcolumnar 'REPEATABLE READ' both "pgcolumnar.vacuum_sorted('rs_vs', 'v')")" \
	"40001|$(msg rs_vs)|50|1342"

# ---- no change the verb would carry: it runs ----------------------------------------
#
# With nothing changed after the snapshot, every verb runs at REPEATABLE READ and the
# transaction still counts the 50 rows it saw. compact_rewrite compares only the
# groups it rewrites, so a row inserted into a new group does not stop it, and A still
# does not see that row. A's own insert and delete, earlier in its transaction, are
# seen by both snapshots alike, so they do not stop the verb either.
check "at REPEATABLE READ, with nothing changed after the snapshot, all five verbs run and the transaction sees the rows it saw" \
	"$(rs_race rs_none pgcolumnar 'REPEATABLE READ' none "pgcolumnar.compact_rewrite('rs_none', 0.0); SELECT pgcolumnar.recluster('rs_none', 'v');
		SELECT pgcolumnar.cluster('rs_none', 'v'); SELECT pgcolumnar.vacuum('rs_none'); SELECT pgcolumnar.vacuum_sorted('rs_none', 'v')")" \
	"ok|50|1275|50|1275"
check "at REPEATABLE READ, compact_rewrite runs when the only change after the snapshot is a row in a group it does not rewrite" \
	"$(rs_race rs_cr_ins pgcolumnar 'REPEATABLE READ' ins "pgcolumnar.compact_rewrite('rs_cr_ins', 0.0)")" \
	"ok|50|1275|51|1345"
check "at REPEATABLE READ, recluster runs after the transaction's own insert and delete, and it sees both" \
	"$(rs_race rs_own_recluster pgcolumnar 'REPEATABLE READ' none "pgcolumnar.recluster('rs_own_recluster', 'v')" \
		"INSERT INTO rs_own_recluster VALUES (80, 20); DELETE FROM rs_own_recluster WHERE id = 4;")" \
	"ok|50|1351|50|1351"
check "at REPEATABLE READ, cluster runs after the transaction's own insert and delete, and it sees both" \
	"$(rs_race rs_own_cluster pgcolumnar 'REPEATABLE READ' none "pgcolumnar.cluster('rs_own_cluster', 'v')" \
		"INSERT INTO rs_own_cluster VALUES (80, 20); DELETE FROM rs_own_cluster WHERE id = 4;")" \
	"ok|50|1351|50|1351"

# ---- READ COMMITTED -----------------------------------------------------------------
#
# Each statement takes a new snapshot, so the verb's statement already sees the other
# session's commit, and so does every statement after it.
check "at READ COMMITTED, recluster in a transaction runs, and the transaction sees rows committed before it" \
	"$(rs_race rs_rcom pgcolumnar 'READ COMMITTED' both "pgcolumnar.recluster('rs_rcom', 'v')")" \
	"ok|50|1342|50|1342"

# ---- a snapshot older than a whole-table rewrite, in another session (#2298) ------
#
# pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert copy the live rows
# into a new relfilenode, in row groups the rewriting transaction owns, and the old
# storage goes at commit. A REPEATABLE READ snapshot taken before that commit, on a
# table it had not touched (so it held no lock the rewrite waits for), found the new
# relfilenode and none of its groups: it counted 0 rows, with no error. Heap's
# VACUUM FULL and CLUSTER copy each row's xmin and xmax, so the same snapshot keeps
# its rows (the heap controls). A row group has one xmin, so a rewrite cannot do
# that. The rewrite now stamps its transaction into the new metapage, and a read
# whose snapshot cannot see that transaction raises 40001 instead.
#
# Session A takes its snapshot on rs_other. The verbs run in other sessions, after
# A's snapshot. Each session is a psql reading a FIFO; every answer is awaited for
# at most 20 s, and every session carries a statement_timeout and a lock_timeout.
# Each table holds a = 1..3000 with every third row deleted: 2000 rows.
OS_MSG='could not read table "%s": it was rewritten after this transaction'"'"'s snapshot'
osmsg() { printf "$OS_MSG" "$1"; }
psql_run "CREATE TABLE rs_other (x int);"

os_mk() {	# os_mk TBL AM [projection]
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (a int, c int) USING $2;
	          INSERT INTO $1 SELECT g, g % 100 FROM generate_series(1, 3000) g;
	          CREATE INDEX ${1}_a ON $1 (a);
	          DELETE FROM $1 WHERE a % 3 = 0;"
	[ -n "${3:-}" ] && psql_run "SELECT pgcolumnar.add_projection('$1', 'p', ARRAY['a','c'], ARRAY['c']);"
	return 0
}
# the rows of TBL as "count|md5", one value
os_rows() { echo "SELECT count(*) || '|' || coalesce(md5(string_agg(a || ':' || c, ',' ORDER BY a)), '-') FROM $1"; }
os_run() { local PGOPTIONS="$RS_OPTS"; export PGOPTIONS; psql_run "$1" > /dev/null; }
# os_try SQL [OPTS] -> "ok", or "<SQLSTATE>|<message>" of its first error
os_try() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="${2:-$RS_OPTS}" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -Atq -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):[[:space:]]*\(.*\)$/\1|\2/p' <<<"$out" | head -1
	else
		echo ok
	fi
}

# A session on a FIFO. os_ask waits for the line its statement prints as TOKEN=...,
# or for an ERROR, after the lines already there.
os_open() {
	rm -f "$PGC_WORKDIR/os_$1.in"; mkfifo "$PGC_WORKDIR/os_$1.in"; : > "$PGC_WORKDIR/os_$1.out"
	# The psql must not hold another session's FIFO open, or that session never
	# reads its end of file and os_close waits for it.
	(
		for v in ${!os_fd_@}; do n="${!v}"; exec {n}>&-; done 2>/dev/null
		exec timeout -s KILL 120 env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$RS_OPTS" psql -X -h 127.0.0.1 \
			-p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq -v VERBOSITY=verbose -f "$PGC_WORKDIR/os_$1.in" \
			>> "$PGC_WORKDIR/os_$1.out" 2>&1
	) &
	eval "os_pid_$1=\$!"
	eval "exec {os_fd_$1}>\"\$PGC_WORKDIR/os_$1.in\""
}
os_send() { local fd; eval "fd=\$os_fd_$1"; printf '%s\n' "$2" >&"$fd"; }
os_close() { local fd; eval "fd=\$os_fd_$1"; exec {fd}>&-; unset "os_fd_$1"; eval "wait \$os_pid_$1" 2>/dev/null; }
os_ask() {	# os_ask NAME TOKEN SQL -> "ok|<value>" or "<SQLSTATE>|<message>"
	local out="$PGC_WORKDIR/os_$1.out" n i line
	n="$(wc -l < "$out")"
	os_send "$1" "$3;"
	for i in $(seq 1 400); do
		# psql -f prefixes an error with "psql:FILE:LINE: "
		line="$(tail -n +"$((n + 1))" "$out" | sed 's/^psql:[^ ]*: //' | grep -E "^($2=|ERROR:)" | head -1)"
		if [ -n "$line" ]; then
			case "$line" in
				ERROR:*) sed 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):[[:space:]]*/\1|/' <<<"$line" ;;
				*) echo "ok|${line#"$2="}" ;;
			esac
			return
		fi
		sleep 0.05
	done
	echo "no answer ($2)"
}
os_snap() {	# os_snap NAME: a REPEATABLE READ snapshot that touches only rs_other
	os_open "$1"
	os_send "$1" "BEGIN ISOLATION LEVEL REPEATABLE READ;"
	os_ask "$1" S "SELECT 'S=' || count(*) FROM rs_other" > /dev/null
}

# os_arm TBL VERB [MID] [READ] -> A's answer to READ (default: os_rows) after VERB.
# MID runs in another session after A's snapshot and before VERB.
os_arm() {
	local tbl="$1" verb="$2" mid="${3:-}" read="${4:-}" got
	[ -n "$read" ] || read="SELECT 'R=' || ($(os_rows "$tbl"))"
	os_snap a
	[ -n "$mid" ] && os_run "$mid"
	os_run "$verb"
	got="$(os_ask a R "$read")"
	os_send a "ROLLBACK;"
	os_close a
	echo "$got"
}

# heap controls: the same snapshot keeps its 2000 rows across VACUUM FULL and CLUSTER
os_mk rs_os_hv heap; os_hv_before="$(q "$(os_rows rs_os_hv)")"
check "heap control: VACUUM FULL keeps the rows of a table a REPEATABLE READ snapshot taken before it had not touched (#2298)" \
	"$(os_arm rs_os_hv "VACUUM FULL rs_os_hv")" "ok|$os_hv_before"
os_mk rs_os_hc heap; os_hc_before="$(q "$(os_rows rs_os_hc)")"
check "heap control: CLUSTER keeps the rows of a table a REPEATABLE READ snapshot taken before it had not touched (#2298)" \
	"$(os_arm rs_os_hc "CLUSTER rs_os_hc USING rs_os_hc_a")" "ok|$os_hc_before"

# the four whole-table rewrites. Before #2298 each arm read ok|0|-.
for v in vacuum vacuum_sorted cluster cluster_hilbert; do
	t="rs_os_$v"
	os_mk "$t" pgcolumnar
	sid="$(storage_id_of "$t")"
	case "$v" in
		vacuum) verb="SELECT pgcolumnar.vacuum('$t')" ;;
		*) verb="SELECT pgcolumnar.$v('$t', 'a')" ;;
	esac
	got="$(os_arm "$t" "$verb")"
	[ "$(storage_id_of "$t")" != "$sid" ] && moved=new || moved=same
	check "a REPEATABLE READ snapshot older than pgcolumnar.$v raises 40001 instead of reading the rewritten table (#2298)" \
		"$got" "40001|$(osmsg "$t")"
	check "control: after pgcolumnar.$v a new snapshot reads the rows the heap twin keeps (#2298)" \
		"$(q "$(os_rows "$t")")" "$os_hv_before"
	check "premise: pgcolumnar.$v moved its table to a new storage id (#2298)" "$moved" "new"
done

# A delete that commits after A's snapshot and before the rewrite. Heap's VACUUM FULL
# keeps the deleted row for A, which still counts 2000. pgcolumnar's rewrite copies
# only the 1999 rows, so A must be refused rather than read anything.
os_mk rs_os_hdel heap; os_hdel_before="$(q "$(os_rows rs_os_hdel)")"
check "heap control: a row deleted after the snapshot and before VACUUM FULL stays visible to the snapshot (#2298)" \
	"$(os_arm rs_os_hdel "VACUUM FULL rs_os_hdel" "DELETE FROM rs_os_hdel WHERE a = 1")" "ok|$os_hdel_before"
os_mk rs_os_del pgcolumnar
check "a snapshot older than a delete that committed before pgcolumnar.vacuum raises 40001 rather than miss the deleted row (#2298)" \
	"$(os_arm rs_os_del "SELECT pgcolumnar.vacuum('rs_os_del')" "DELETE FROM rs_os_del WHERE a = 1")" "40001|$(osmsg rs_os_del)"
check "control: after that delete and pgcolumnar.vacuum a new snapshot reads the 1999 rows the heap twin keeps (#2298)" \
	"$(q "$(os_rows rs_os_del)")" "$(q "$(os_rows rs_os_hdel)")"

# A delete still in progress. The rewrite's ACCESS EXCLUSIVE lock waits for the
# deleter, so it cannot copy around an uncommitted delete: with lock_timeout 1 s it
# gives up and the table keeps its storage. Once the deleter commits it runs, and A,
# older than both, is refused.
os_mk rs_os_prog pgcolumnar
sid="$(storage_id_of rs_os_prog)"
os_snap a
os_open d
os_send d "BEGIN;"
os_ask d D "DELETE FROM rs_os_prog WHERE a = 1 RETURNING 'D=' || a" > /dev/null
os_prog_wait="$(os_try "SELECT pgcolumnar.vacuum('rs_os_prog')" "-c lock_timeout=1s -c statement_timeout=20s")"
[ "$(storage_id_of rs_os_prog)" = "$sid" ] && os_prog_wait="$os_prog_wait|same" || os_prog_wait="$os_prog_wait|new"
os_ask d C "COMMIT; SELECT 'C=' || 1" > /dev/null
os_close d
os_prog_run="$(os_try "SELECT pgcolumnar.vacuum('rs_os_prog')")"
os_prog_a="$(os_ask a R "SELECT 'R=' || ($(os_rows rs_os_prog))")"
os_send a "ROLLBACK;"; os_close a
check "premise: pgcolumnar.vacuum waits for a delete still in progress: lock_timeout 1 s raises 55P03 and the table keeps its storage (#2298)" \
	"$os_prog_wait" "55P03|canceling statement due to lock timeout|same"
check "a snapshot older than an in-progress delete and the pgcolumnar.vacuum that ran once it committed raises 40001 (#2298)" \
	"$os_prog_run|$os_prog_a" "ok|40001|$(osmsg rs_os_prog)"
check "control: after the delete committed and pgcolumnar.vacuum ran, a new snapshot reads the 1999 rows the heap twin keeps (#2298)" \
	"$(q "$(os_rows rs_os_prog)")" "$(q "$(os_rows rs_os_hdel)")"

# The rewriting transaction was already running when A took its snapshot, so A's
# xmin is that transaction's xid: the snapshot saw it running, and must be refused.
os_mk rs_os_run pgcolumnar
os_open v
os_send v "BEGIN;"
os_vxid="$(os_ask v V "SELECT 'V=' || txid_current()")"
os_snap a
os_run_xmin="$(os_ask a X "SELECT 'X=' || txid_snapshot_xmin(txid_current_snapshot())")"
os_send v "SELECT pgcolumnar.vacuum('rs_os_run');"
os_ask v C "COMMIT; SELECT 'C=' || 1" > /dev/null
os_close v
os_run_a="$(os_ask a R "SELECT 'R=' || ($(os_rows rs_os_run))")"
os_send a "ROLLBACK;"; os_close a
check "premise: the snapshot's xmin is the xid of the transaction that then ran pgcolumnar.vacuum (#2298)" \
	"$os_run_xmin" "$os_vxid"
check "a snapshot whose xmin is the rewriting transaction's xid raises 40001 (#2298)" \
	"$os_run_a" "40001|$(osmsg rs_os_run)"

# A snapshot taken after the rewrite committed sees it, even while an older
# transaction is still open: its xmin is then below the rewrite's xid, and only
# the snapshot's own list of running transactions says the rewrite is done.
os_mk rs_os_old pgcolumnar
os_old_before="$(q "$(os_rows rs_os_old)")"
os_open h
os_send h "BEGIN;"
os_hxid="$(os_ask h H "SELECT 'H=' || txid_current()")"
os_run "SELECT pgcolumnar.vacuum('rs_os_old')"
os_snap a
os_old_xmin="$(os_ask a X "SELECT 'X=' || txid_snapshot_xmin(txid_current_snapshot())")"
os_old_a="$(os_ask a R "SELECT 'R=' || ($(os_rows rs_os_old))")"
os_send a "ROLLBACK;"; os_close a
os_send h "ROLLBACK;"; os_close h
check "premise: a snapshot taken after pgcolumnar.vacuum, with an older transaction open, has that transaction's xid as its xmin (#2298)" \
	"$os_old_xmin" "$os_hxid"
check "a snapshot taken after pgcolumnar.vacuum committed reads the table while an older transaction is still open (#2298)" \
	"$os_old_a" "ok|$os_old_before"

# Every read path refuses, not only the scan above: the vectorized aggregate, an
# index scan, a TID scan, a TID range scan, and a read of the projection's storage. Since #2300 an
# older snapshot no longer plans a projection the vacuum rewrote, so the projection path is reached
# through pgcolumnar.read_projection. The older snapshot plans the query itself, after the vacuum, and sees an
# empty table, so its plan can differ from a new session's: the premise is read
# from its own EXPLAIN (rs_plan), and the index and TID paths turn the custom scan
# off so the planner cannot pick it instead.
psql_run "CREATE FUNCTION rs_plan(q text) RETURNS text LANGUAGE plpgsql AS \$\$
	DECLARE l text; r text := ''; BEGIN
	FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP r := r || l || chr(10); END LOOP;
	RETURN r; END \$\$;"
os_nocs="SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;"
os_paths="agg|SELECT count(*) FROM %s|Columnar Vectorized Aggregates
idx|SELECT sum(a) FROM %s WHERE a BETWEEN 10 AND 20|Index.* Scan using
tid|SELECT sum(a) FROM %s WHERE ctid = '(0,1)'|Tid Scan
tidr|SELECT count(*) FROM %s WHERE ctid < '(1,1)'|Tid Range Scan
proj|SELECT count(*) FROM pgcolumnar.read_projection('%s', 'p')|Function Scan on read_projection"
while IFS='|' read -r p sql node; do
	t="rs_os_p_$p"
	os_mk "$t" pgcolumnar proj
	query="$(printf "$sql" "$t")"
	pre=""; case "$p" in idx|tid|tidr) pre="$os_nocs" ;; esac
	os_snap a
	os_run "SELECT pgcolumnar.vacuum('$t')"
	[ -n "$pre" ] && os_send a "$pre"
	plan="$(os_ask a P "SELECT 'P=' || (SELECT count(*) FROM regexp_matches(rs_plan(\$q\$$query\$q\$), '$node', 'g'))")"
	got="$(os_ask a R "SELECT 'R=' || coalesce(($query)::text, '-')")"
	os_send a "ROLLBACK;"; os_close a
	check "premise: the older snapshot plans the $p path query on the node it is meant to reach (#2298)" "$plan" "ok|1"
	check "a snapshot older than pgcolumnar.vacuum is refused on the $p path (#2298)" "$got" "40001|$(osmsg "$t")"
done <<<"$os_paths"

# Writing without reading is not refused: an INSERT reads nothing.
os_mk rs_os_ins pgcolumnar
check "control: a snapshot older than pgcolumnar.vacuum can still INSERT into the table (#2298)" \
	"$(os_arm rs_os_ins "SELECT pgcolumnar.vacuum('rs_os_ins')" "" "INSERT INTO rs_os_ins VALUES (9999, 1) RETURNING 'R=' || a")" "ok|9999"

# ---- the maintenance daemon runs at READ COMMITTED ----------------------------------
#
# The daemon opens one transaction per table and takes its snapshot before the verb's
# locks. With default_transaction_isolation = 'repeatable read' that snapshot would
# be the transaction's, and a writer that changed a group while the verb waited would
# make the verb refuse, pass after pass on a busy table. The daemon forces READ
# COMMITTED, as core's autovacuum does. Its compact_rewrite holds its lock for 3 s
# (pgcolumnar.maintenance_hold_ms) before it lists and locks its groups; a delete in
# the group it is about to rewrite commits inside that hold.
psql_run "DO \$\$DECLARE t text; BEGIN FOR t IN SELECT relname FROM pg_class WHERE relname LIKE 'rs\_%' AND relkind = 'r' LOOP EXECUTE format('DROP TABLE %I', t); END LOOP; END\$\$;"
psql_run "CREATE TABLE rs_av (id int, v int) USING pgcolumnar;
          SELECT pgcolumnar.set_options('rs_av', chunk_group_row_limit => 1000);
          INSERT INTO rs_av SELECT g, g FROM generate_series(1, 2000) g;
          DELETE FROM rs_av WHERE id % 5 = 0 AND id <= 1000;"
# one ALTER SYSTEM per psql -c: several in one -c run as one transaction, which it refuses
for set in "default_transaction_isolation = 'repeatable read'" "pgcolumnar.autovacuum_naptime = 1" \
	"pgcolumnar.autovacuum_compact_threshold = 0.1" "pgcolumnar.maintenance_hold_ms = 3000" "pgcolumnar.autovacuum = on"; do
	psql_run "ALTER SYSTEM SET $set;"
done
psql_run "SELECT pg_reload_conf();" >/dev/null
sleep 1
check "premise: a new session's default_transaction_isolation is repeatable read, with the daemon on" \
	"$(q "SELECT current_setting('default_transaction_isolation') || '/' || current_setting('pgcolumnar.autovacuum')")" \
	"repeatable read/on"
rs_av_held() {
	q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
	   WHERE l.relation = 'rs_av'::regclass AND l.mode = 'ShareUpdateExclusiveLock'
	     AND l.granted AND a.backend_type = 'pgcolumnar autovacuum worker'"
}
rs_av_outcome() {	# the daemon's log line for rs_av: rewrote, or skipped and why
	local i line
	for i in $(seq 1 60); do
		line="$(grep -E 'pgcolumnar autovacuum: (compact_rewrite|skipped) public\.rs_av' "$PGC_LOGFILE" | head -1)"
		[ -n "$line" ] && break
		sleep 0.5
	done
	case "$line" in
		*"compact_rewrite public.rs_av"*) echo "compact_rewrite" ;;
		*skipped*) echo "skipped: ${line#*rs_av: }" ;;
		*) echo "no log line for rs_av" ;;
	esac
}
held=no
for _ in $(seq 1 60); do
	[ "$(rs_av_held)" = 1 ] && { held=yes; break; }
	sleep 0.5
done
psql_run "DELETE FROM rs_av WHERE id = 3;"
check "under default_transaction_isolation = repeatable read, the daemon's compact_rewrite rewrites a group a delete changed while it held its lock" \
	"$held|$(rs_av_outcome)|$(q "SELECT count(*) FROM rs_av")" "yes|compact_rewrite|1799"
for set in default_transaction_isolation pgcolumnar.autovacuum pgcolumnar.autovacuum_naptime \
	pgcolumnar.autovacuum_compact_threshold pgcolumnar.maintenance_hold_ms; do
	psql_run "ALTER SYSTEM RESET $set;"
done
psql_run "SELECT pg_reload_conf();" >/dev/null

# ---- the maintenance daemon keeps the storage (#2298) --------------------------------
#
# The daemon runs only compact_rewrite, recluster and expire, never the four
# whole-table rewrites (columnar_autovacuum.c). compact_rewrite rewrites groups inside
# the same storage, so a snapshot older than the daemon's pass reads the rows it saw.
psql_run "CREATE TABLE IF NOT EXISTS rs_other (x int);"
psql_run "CREATE TABLE rs_os_av (a int, c int) USING pgcolumnar;
          SELECT pgcolumnar.set_options('rs_os_av', chunk_group_row_limit => 1000);
          INSERT INTO rs_os_av SELECT g, g % 100 FROM generate_series(1, 3000) g;
          DELETE FROM rs_os_av WHERE a % 3 = 0;"
os_av_before="$(q "$(os_rows rs_os_av)")"
sid="$(storage_id_of rs_os_av)"
os_snap a
for set in "pgcolumnar.autovacuum_naptime = 1" "pgcolumnar.autovacuum_compact_threshold = 0.1" "pgcolumnar.autovacuum = on"; do
	psql_run "ALTER SYSTEM SET $set;"
done
psql_run "SELECT pg_reload_conf();" >/dev/null
os_av_line=no
for _ in $(seq 1 120); do
	grep -q 'pgcolumnar autovacuum: compact_rewrite public\.rs_os_av' "$PGC_LOGFILE" && { os_av_line=yes; break; }
	sleep 0.5
done
os_av_a="$(os_ask a R "SELECT 'R=' || ($(os_rows rs_os_av))")"
os_send a "ROLLBACK;"; os_close a
for set in pgcolumnar.autovacuum pgcolumnar.autovacuum_naptime pgcolumnar.autovacuum_compact_threshold; do
	psql_run "ALTER SYSTEM RESET $set;"
done
psql_run "SELECT pg_reload_conf();" >/dev/null
[ "$(storage_id_of rs_os_av)" = "$sid" ] && os_av_sid=same || os_av_sid=new
check "a snapshot older than the maintenance daemon's compact_rewrite reads the rows it saw: the daemon keeps the storage (#2298)" \
	"$os_av_line|$os_av_sid|$os_av_a" "yes|same|ok|$os_av_before"

pgc_summary
