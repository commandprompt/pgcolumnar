#!/usr/bin/env bash
#
# The holder count (#2095 step 4d, design/ISSUE_2095_ROW_LOCKING.md section 7). A writer
# of a table that no transaction holds a row lock on skips the gate and tag tests and
# the capture. It still writes its pointer and its row_forward rows, so a KeyShare
# locker that arrives later neither waits nor fails, as on heap. The count must never
# read 0 while a holder exists: these arms pin each way it could, and the fast path.
#
# pgcolumnar.row_lock_holder_usage() reports fast_writes, the rows written on the fast
# path. The fast-path arms read how much it moves around one statement.
#
# THE CLUSTER RUNS pgcolumnar.row_lock_count_entries = 4, so a fifth counted table
# overflows, and max_prepared_transactions = 8 for the prepared arms.
#
# Usage:  test/row_lock_count.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_row_lock_count.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF=$'max_prepared_transactions=8\npgcolumnar.row_lock_count_entries=4\ndeadlock_timeout=200ms'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

# fresh NAME AM: 3000 rows, a primary key on id, row groups of 1000 on pgcolumnar
fresh() {
	local t="$1" am="$2" opt=""
	psql_run "DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;" >/dev/null
	[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);"
	psql_run "$opt INSERT INTO $t SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	return 0
}
# q_state SQL -> SQL in a transaction with a 2 s lock_timeout, rolled back: its SQLSTATE, or ok
q_state() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate -c "BEGIN; SET LOCAL lock_timeout = '2s'; $1; ROLLBACK;" 2>&1)"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
	else
		echo ok
	fi
}
FW="SELECT fast_writes FROM pgcolumnar.row_lock_holder_usage()"
# fast SQL -> how far fast_writes moved while SQL ran in its own session
fast() {
	local b a
	b="$(q "$FW")"
	q "$1" >/dev/null
	a="$(q "$FW")"
	if [ -n "$b" ] && [ -n "$a" ]; then echo "$((a - b))"; else echo "not measured"; fi
}

# ---- sessions over fifos ------------------------------------------------------------
W="$PGC_WORKDIR/rc"
mkdir -p "$W" && chmod 777 "$W"
declare -A SFD SPID
sess_open() {
	mkfifo "$W/$1.in"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate <"$W/$1.in" >"$W/$1.out" 2>&1 &
	SPID[$1]=$!
	local fd
	exec {fd}>"$W/$1.in"
	SFD[$1]=$fd
	printf '%s\n' "SET application_name = 'rc_$1'; SET statement_timeout = '30s';" >&"$fd"
}
send() { printf '%s\n' "$2" >&"${SFD[$1]}"; }
seen() { grep -q "^<<$2>>\$" "$W/$1.out" 2>/dev/null; }
sess_sync() {
	local i
	send "$1" "\\echo <<$2>>"
	for i in $(seq 1 600); do
		seen "$1" "$2" && { echo yes; return; }
		sleep 0.1
	done
	echo timeout
}
since() {
	local out last
	out="$(sed -n "/^<<$2>>\$/,\$p" "$W/$1.out" | grep -v '^<<')"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
	else
		last="$(grep -v '^$' <<<"$out" | tail -1)"
		if [ -n "$last" ]; then echo "ok:$last"; else echo ok; fi
	fi
}
observe() {
	local i got=""
	for i in $(seq 1 400); do
		seen "$1" "$2" && { echo none; return; }
		got="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rc_$1' AND NOT l.granted")"
		[ "${got:-0}" -gt 0 ] && { echo waits; return; }
		sleep 0.05
	done
	echo timeout
}
sess_open a
sess_open b
N=0

# ---- premises ------------------------------------------------------------------------
check "premise: the count table holds 4 relations in this cluster" \
	"$(q "SELECT current_setting('pgcolumnar.row_lock_count_entries', true)")" "4"
check "premise: the server allows prepared transactions" \
	"$(q "SHOW max_prepared_transactions")" "8"

# ---- the fast path -------------------------------------------------------------------
# A writer of a table no one has locked takes the fast path for every row. With a
# FOR KEY SHARE held on another row of the table, it takes none. Once that locker
# ends, the fast path returns. -> "fast:<rows> held:<rows> after:<rows>"
fastpath() {
	local t="fp" f h a
	fresh "$t" pgcolumnar
	f="$(fast "UPDATE $t SET v = 1 WHERE id <= 100; DELETE FROM $t WHERE id BETWEEN 101 AND 150;")"
	send a "BEGIN; SELECT v FROM $t WHERE id = 3000 FOR KEY SHARE;"
	sess_sync a "fpa" >/dev/null
	h="$(fast "UPDATE $t SET v = 2 WHERE id BETWEEN 201 AND 300;")"
	send a "ROLLBACK;"
	sess_sync a "fpb" >/dev/null
	a="$(fast "UPDATE $t SET v = 3 WHERE id BETWEEN 301 AND 310;")"
	echo "fast:$f held:$h after:$a"
}
check "a writer of a table no one has locked writes every row on the fast path, none while a FOR KEY SHARE is held on another row, and every row again once it ends" \
	"$(fastpath)" "fast:150 held:0 after:10"

# A writer's own earlier UPDATE does not send its later statements to the slow path:
# writers never raise the count (WRITERCOUNTS). Two writers of one table cannot both be
# open, because the delete vector's lock serializes them, so the second statement is in
# the same transaction. -> "<rows written fast>"
check "a writer's second UPDATE of a table in one transaction takes the fast path, because writers never raise the count" \
	"$(fresh tw pgcolumnar; fast "BEGIN; UPDATE tw SET v = 1 WHERE id <= 10; UPDATE tw SET v = 2 WHERE id BETWEEN 11 AND 20; COMMIT;")" "20"

# ---- parity after the statement --------------------------------------------------------
# b runs a non-key UPDATE of row 1 and then another statement, and stays open. a's
# FOR KEY SHARE of row 1 must neither wait nor fail, as on heap: b wrote the pointer
# and its row_forward rows, whatever the count (E1, NOROWS).
# -> "<a's wait while b is open>|<a's outcome>|<row 1 after both>"
parity() {
	local am="$1" t w out
	N=$((N + 1)); t="pa${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "ROLLBACK;"; send b "ROLLBACK;"
	sess_sync a "pa0$N" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SELECT 1;"
	sess_sync b "pab$N" >/dev/null
	send a "\\echo <<pa$N>>"
	send a "SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	send a "\\echo <<pad$N>>"
	w="$(observe a "pad$N")"
	send b "COMMIT;"
	sess_sync b "pac$N" >/dev/null
	[ "$(sess_sync a "pae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "pa$N")"
	echo "$w|${out%%$'\n'*}|$(q "SELECT count(*) || ':' || min(v) FROM $t WHERE id = 1")"
}
check "heap control: FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails" \
	"$(parity heap)" "none|ok:0|1:5"
check "FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails" \
	"$(parity pgcolumnar)" "none|ok:0|1:5"

# ---- a prepared locker -----------------------------------------------------------------
# A prepared transaction's FOR KEY SHARE still counts: a DELETE of its row waits for it
# (PREPDEC), and no writer of the table takes the fast path. Once COMMIT PREPARED ends
# it, the fast path returns. -> "del:<DELETE> held:<rows> after:<rows>"
prepared() {
	local t="pp" d h a
	fresh "$t" pgcolumnar
	q "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE; PREPARE TRANSACTION 'rc_pp';" >/dev/null
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	h="$(fast "UPDATE $t SET v = 2 WHERE id = 2;")"
	q "COMMIT PREPARED 'rc_pp'" >/dev/null
	a="$(fast "UPDATE $t SET v = 3 WHERE id = 3;")"
	echo "del:$d held:$h after:$a"
}
check "a prepared transaction's FOR KEY SHARE makes a DELETE of its row wait and keeps writers off the fast path, until COMMIT PREPARED ends it" \
	"$(prepared)" "del:55P03 held:0 after:1"

# ---- savepoints ------------------------------------------------------------------------
# A locker's tag in a savepoint is released when the savepoint rolls back, but the count
# falls only at the top-level end: an earlier tag still counts (EARLYDEC).
# -> "<DELETE of row 1>"
earlydec() {
	local t="ed" d
	fresh "$t" pgcolumnar
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE; SAVEPOINT s; SELECT v FROM $t WHERE id = 2 FOR KEY SHARE; ROLLBACK TO s;"
	sess_sync a "eda" >/dev/null
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "edb" >/dev/null
	echo "$d"
}
check "a FOR KEY SHARE taken before a savepoint still makes a DELETE wait after a lock in the savepoint rolls back" \
	"$(earlydec)" "55P03"

# A locker whose only lock was in a rolled-back savepoint still lowers the count at
# commit, so the fast path returns (LISTSUBCTX). -> "<rows written fast after it commits>"
subctx() {
	local t="sc"
	fresh "$t" pgcolumnar
	q "BEGIN; SAVEPOINT s; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE; ROLLBACK TO s; COMMIT;" >/dev/null
	fast "UPDATE $t SET v = 2 WHERE id BETWEEN 2 AND 6;"
}
check "after a transaction whose only FOR KEY SHARE rolled back with a savepoint commits, a writer of the table takes the fast path again" \
	"$(subctx)" "5"

# ---- more tables than entries ----------------------------------------------------------
# a locks a row in five tables, one more than the count table holds. The fifth overflows,
# and a DELETE of its row still waits (COUNTFULLZERO). -> "overflow:<n> del:<DELETE>"
overflow() {
	local i d o
	for i in 1 2 3 4 5; do fresh "ov$i" pgcolumnar; done
	send a "BEGIN; SELECT v FROM ov1 WHERE id = 1 FOR KEY SHARE; SELECT v FROM ov2 WHERE id = 1 FOR KEY SHARE; SELECT v FROM ov3 WHERE id = 1 FOR KEY SHARE; SELECT v FROM ov4 WHERE id = 1 FOR KEY SHARE; SELECT v FROM ov5 WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "ova" >/dev/null
	o="$(q "SELECT overflow FROM pgcolumnar.row_lock_holder_usage()")"
	d="$(q_state "DELETE FROM ov5 WHERE id = 1")"
	send a "COMMIT;"
	sess_sync a "ovb" >/dev/null
	echo "overflow:$o del:$d"
}
check "a FOR KEY SHARE in a fifth table, past the 4 the count table holds, overflows and still makes a DELETE of its row wait" \
	"$(overflow)" "overflow:1 del:55P03"

# Entries at zero are removed (NOREMOVEZERO). After the five-table transaction ends, a
# locker of a sixth table gets an entry, so the overflow is 0 and a writer of a seventh,
# unlocked table takes the fast path. -> "overflow:<n> fast:<rows>"
removezero() {
	local o f
	fresh ov6 pgcolumnar; fresh ov7 pgcolumnar
	send a "BEGIN; SELECT v FROM ov6 WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "rza" >/dev/null
	o="$(q "SELECT overflow FROM pgcolumnar.row_lock_holder_usage()")"
	f="$(fast "UPDATE ov7 SET v = 2 WHERE id BETWEEN 1 AND 3;")"
	send a "ROLLBACK;"
	sess_sync a "rzb" >/dev/null
	echo "overflow:$o fast:$f"
}
check "after the transaction that filled the count table ends, a locker of another table gets an entry, and a writer of an unlocked table takes the fast path" \
	"$(removezero)" "overflow:0 fast:3"

check "after every locker ended, the count table holds no relation and nothing overflows" \
	"$(q "SELECT relations_counted || '|' || overflow FROM pgcolumnar.row_lock_holder_usage()")" "0|0"
check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"

pgc_summary
