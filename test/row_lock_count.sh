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
# fresh_nokey NAME: the same rows with no index, so an UPDATE does not serialize on a
# unique key before it publishes (review 4d, should-fix 1)
fresh_nokey() {
	psql_run "DROP TABLE IF EXISTS $1 CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $1 (id int, v int) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000); INSERT INTO $1 SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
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
# and its row_forward rows, whatever the count (E1). a stays open. On heap its lock
# reaches the new version too, so once b commits a DELETE of row 1 waits for a. On
# pgcolumnar a follows b's row_forward row to the new version (NOROWS).
# -> "<a's wait while b is open>|<a's outcome>|<row 1 after both>|del:<DELETE>"
parity() {
	local am="$1" t w out
	N=$((N + 1)); t="pa${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "ROLLBACK;"; send b "ROLLBACK;"
	sess_sync a "pa0$N" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SELECT 1;"
	sess_sync b "pab$N" >/dev/null
	send a "\\echo <<pa$N>>"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	send a "\\echo <<pad$N>>"
	w="$(observe a "pad$N")"
	send b "COMMIT;"
	sess_sync b "pac$N" >/dev/null
	[ "$(sess_sync a "pae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "pa$N")"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "paf$N" >/dev/null
	echo "$w|${out%%$'\n'*}|$(q "SELECT count(*) || ':' || min(v) FROM $t WHERE id = 1")|del:$d"
}
check "heap control: FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails, and a DELETE of the row waits for it once that transaction commits" \
	"$(parity heap)" "none|ok:0|1:5|del:55P03"
check "FOR KEY SHARE of a row that an open transaction updated without changing its key, in an earlier statement, neither waits nor fails, and a DELETE of the row waits for it once that transaction commits" \
	"$(parity pgcolumnar)" "none|ok:0|1:5|del:55P03"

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

# 18 prepared lockers of one table each commit, with no writer between them, past the
# 17 slots this cluster has (2 * max_prepared_transactions + 1). PREPARE sweeps the ended
# slots when it finds none free, so no count leaks, and a writer of the table then takes
# the fast path (review 4d, should-fix 3, NOPREPSWEEP). -> "<rows written fast>"
prepcycles() {
	local t="pc" i
	fresh "$t" pgcolumnar
	for i in $(seq 1 18); do
		q "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE; PREPARE TRANSACTION 'rc_pc$i';" >/dev/null 2>&1
		q "COMMIT PREPARED 'rc_pc$i'" >/dev/null 2>&1
	done
	fast "UPDATE $t SET v = 2 WHERE id = 2;"
}
check "after 18 prepared FOR KEY SHARE lockers of a table each commit, more than the 17 slots, a writer of the table takes the fast path" \
	"$(prepcycles)" "1"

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

# A lock taken in a savepoint that is released, and one taken in a PL/pgSQL block with
# an EXCEPTION clause, are held to the top-level end, and so is the count: a DELETE of
# each row waits (review 4d, should-fix 2, EARLYDECCOMMIT).
# -> "release:<DELETE> exception:<DELETE>"
releasesp() {
	local t="rs" r x
	fresh "$t" pgcolumnar
	send a "BEGIN; SAVEPOINT s; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE; RELEASE SAVEPOINT s;"
	sess_sync a "rsa" >/dev/null
	r="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "rsb" >/dev/null
	send a "BEGIN; DO \$\$ BEGIN BEGIN PERFORM v FROM $t WHERE id = 2 FOR KEY SHARE; EXCEPTION WHEN others THEN NULL; END; END \$\$;"
	sess_sync a "rsc" >/dev/null
	x="$(q_state "DELETE FROM $t WHERE id = 2")"
	send a "ROLLBACK;"
	sess_sync a "rsd" >/dev/null
	echo "release:$r exception:$x"
}
check "a FOR KEY SHARE taken in a released savepoint, or in a PL/pgSQL block with an EXCEPTION clause, makes a DELETE of its row wait" \
	"$(releasesp)" "release:55P03 exception:55P03"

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

# ---- the windows the count closes ------------------------------------------------------
# pgcolumnar.row_lock_count_hold pauses one session for row_lock_hold_ms at a named point,
# so the other session runs inside the window. in_hold NAME -> yes once NAME is paused.
in_hold() {
	local i got
	for i in $(seq 1 200); do
		got="$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rc_$1' AND wait_event_type = 'Extension'")"
		[ "${got:-0}" -gt 0 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}
HOLD="SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold"
UNHOLD="RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"

# A locker paused after its tag, before it reads the marks: its count is raised already,
# so a DELETE of its row tests the tag and waits (COUNTAFTERREAD).
# -> "hold:<> counted:<how far relations_counted rose while it pauses> del:<DELETE>"
racelocker() {
	local t="rl" h c c0 d
	fresh "$t" pgcolumnar
	c0="$(q "SELECT relations_counted FROM pgcolumnar.row_lock_holder_usage()")"
	send a "$HOLD = 'locker'; BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	h="$(in_hold a)"
	c="$(( $(q "SELECT relations_counted FROM pgcolumnar.row_lock_holder_usage()") - c0 ))"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	sess_sync a "rla" >/dev/null
	send a "ROLLBACK; $UNHOLD"
	sess_sync a "rlb" >/dev/null
	echo "hold:$h counted:$c del:$d"
}
check "a DELETE waits for a FOR KEY SHARE that holds its tag but has not yet read the marks" \
	"$(racelocker)" "hold:yes counted:1 del:55P03"

# A writer paused before its publish hold, with the count still 0. A locker takes its tag
# then, and finds no mark. The writer reads the count in its publish hold, sees the
# locker, and waits for it (COUNTBEFOREPUB). -> "hold:<> a:<FOR KEY SHARE> b:<DELETE>"
racepublish() {
	local t="rb" h out w f0 f
	fresh "$t" pgcolumnar
	f0="$(q "$FW")"
	send b "$HOLD = 'publish'; BEGIN; DELETE FROM $t WHERE id = 1;"
	h="$(in_hold b)"
	f="$(( $(q "$FW") - f0 ))"
	send a "\\echo <<rba>>"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "rbb" >/dev/null
	out="$(since a "rba")"
	send b "\\echo <<rbd>>"
	w="$(observe b "rbd")"
	send a "ROLLBACK;"
	sess_sync a "rbc" >/dev/null
	send b "ROLLBACK; $UNHOLD"
	sess_sync b "rbe" >/dev/null
	echo "hold:$h fast:$f a:${out%%$'\n'*} b:$w"
}
check "a DELETE that read the count before a FOR KEY SHARE took its tag still waits for it, because it reads the count when it publishes" \
	"$(racepublish)" "hold:yes fast:0 a:ok:0 b:waits"

# A non-key UPDATE published with the count at 0 and paused before its pointer. A
# FOR KEY SHARE locks the old version then. The writer reads the count again with the
# pointer, captures the locker, and a DELETE of the new version waits for it after the
# UPDATE commits (NOREREAD). The table has no unique index: with one, the UPDATE
# pauses first in step 4's serialize, before it publishes. fast is the premise that B
# wrote its row on the fast path before A starts.
# -> "hold:<> fast:<> a:<wait>|<FOR KEY SHARE> del:<DELETE>"
racepointer() {
	local t="rp" h w out d f0 f
	fresh_nokey "$t"
	f0="$(q "$FW")"
	send b "$HOLD = 'pointer'; BEGIN; UPDATE $t SET v = 5 WHERE id = 1;"
	h="$(in_hold b)"
	f="$(( $(q "$FW") - f0 ))"
	send a "\\echo <<rpa>>"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	send a "\\echo <<rpw>>"
	w="$(observe a "rpw")"
	send b "COMMIT; $UNHOLD"
	sess_sync b "rpb" >/dev/null
	sess_sync a "rpc" >/dev/null
	out="$(since a "rpa")"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "rpd" >/dev/null
	echo "hold:$h fast:$f a:$w|${out%%$'\n'*} del:$d"
}
check "a FOR KEY SHARE taken between a non-key UPDATE's publish and its forward pointer is carried to the new version, so a DELETE of it waits" \
	"$(racepointer)" "hold:yes fast:1 a:none|ok:0 del:55P03"

# ---- what a writer costs the other writers (#2597) -------------------------------------
# Every written row publishes a mark in shared memory. Under one lock, with counters that
# change per row and a snapshot per row, 16 bulk writers of 16 tables took 60 times
# alpha4's time. These arms count the shared work, because a timing would depend on the
# machine. The usage function reads this backend's own counts, so each statement and its
# reading share a session.
psql_run "CREATE FUNCTION debug_row_mark_cost() RETURNS text AS 'pgcolumnar', 'pgcolumnar_debug_row_mark_cost' LANGUAGE C;" >/dev/null 2>&1
fresh mc pgcolumnar
# cost FIELD SQL -> how far that field of the cost moved while SQL ran
cost() {
	q "SELECT set_config('mc.b', split_part(debug_row_mark_cost(), '|', $1), false);
$2;
SELECT split_part(debug_row_mark_cost(), '|', $1)::bigint - current_setting('mc.b')::bigint;" | tail -n 1
}
# below N LIMIT -> yes, or the number that was not
below() { if [[ "$1" =~ ^[0-9]+$ ]] && [ "$1" -lt "$2" ]; then echo yes; else echo "no: ${1:-nothing}"; fi; }
mclocks="$(q "SELECT split_part(debug_row_mark_cost(), '|', 1)")"
check "the marks of 1000 rows lie under more than 100 different locks" \
	"$(if [[ "$mclocks" =~ ^[0-9]+$ ]] && [ "$mclocks" -gt 100 ]; then echo yes; else echo "no: ${mclocks:-nothing}"; fi)" "yes"
check "a DELETE of 2000 rows changes the counters all writers share fewer than 100 times" \
	"$(below "$(cost 2 "DELETE FROM mc WHERE id <= 2000")" 100)" "yes"
fresh mc pgcolumnar
check "a DELETE of 2000 rows takes fewer than 20 snapshots to test its rows for liveness" \
	"$(below "$(cost 3 "DELETE FROM mc WHERE id <= 2000")" 20)" "yes"

# ---- what a row lock and an ON CONFLICT check read from the catalog (#2712) ------------
# Both use a dirty snapshot, which no cache serves. A row lock looked up the row's group and
# its marks once per row, and an ON CONFLICT check twice. 2000 rows are more than
# row_lock_buckets, so the lock case also covers the pin of the whole table.
# scans SQL -> how many times SQL scanned the indexes of the row groups and of their marks
scans() {
	local n="SELECT sum(pg_stat_get_xact_numscans(c.oid)) FROM pg_class c WHERE c.oid IN ('pgcolumnar.row_group_pkey'::regclass, 'pgcolumnar.delete_vector_pkey'::regclass)"
	q "SELECT set_config('mc.b', ($n)::text, false);
$1;
SELECT ($n) - current_setting('mc.b')::bigint;" | tail -n 1
}
fresh mc pgcolumnar
check "a SELECT FOR UPDATE of 2000 rows scans the catalogs of row groups and marks fewer than 200 times" \
	"$(below "$(scans "SELECT count(*) FROM (SELECT 1 FROM mc WHERE id <= 2000 FOR UPDATE) x")" 200)" "yes"
check "an INSERT ON CONFLICT DO NOTHING of 2000 existing rows looks each up once: fewer than 4500 scans of those catalogs" \
	"$(below "$(scans "INSERT INTO mc SELECT g, 1 FROM generate_series(1, 2000) g ON CONFLICT (id) DO NOTHING")" 4500)" "yes"

# ---- a prepared locker after a restart -------------------------------------------------
# A prepared transaction's FOR KEY SHARE holds its tag again after a restart, but the count
# starts empty. The first writer counts the recovered holder, so a DELETE of its row waits
# and no writer takes the fast path until ROLLBACK PREPARED (NORECOVERSCAN).
# -> "del:<DELETE> held:<rows> after:<rows>"
fresh rv pgcolumnar
q "BEGIN; SELECT v FROM rv WHERE id = 1 FOR KEY SHARE; PREPARE TRANSACTION 'rc_rv';" >/dev/null 2>&1
for s in a b; do eval "exec ${SFD[$s]}>&-"; done
pgc_pg "pg_ctl -D '$PGC_PGDATA' -m fast -w stop" >/dev/null 2>&1
pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' -w start" >/dev/null 2>&1
for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && break; sleep 0.5; done
recovered() {
	local d h a
	d="$(q_state "DELETE FROM rv WHERE id = 1")"
	h="$(fast "UPDATE rv SET v = 2 WHERE id = 2;")"
	q "ROLLBACK PREPARED 'rc_rv'" >/dev/null
	a="$(fast "UPDATE rv SET v = 3 WHERE id = 3;")"
	echo "del:$d held:$h after:$a"
}
check "after a restart, a recovered prepared transaction's FOR KEY SHARE makes a DELETE of its row wait and keeps writers off the fast path, until ROLLBACK PREPARED" \
	"$(recovered)" "del:55P03 held:0 after:1"

check "after every locker ended, the count table holds no relation and nothing overflows" \
	"$(q "SELECT relations_counted || '|' || overflow FROM pgcolumnar.row_lock_holder_usage()")" "0|0"
check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"

pgc_summary
