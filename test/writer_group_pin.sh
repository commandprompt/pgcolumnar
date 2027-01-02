#!/usr/bin/env bash
#
# A writer holds its row's group pin to commit, so an online rewrite cannot retire
# the group between the writer's mark and its flush (#2543).
#
# A columnar UPDATE or DELETE marks the old row in a buffer. The group's delete lock
# (class 101) comes only with the flush, at the end of the statement or later. The
# writer's pass through the group's pin (#2425, E2) gave the pin back at once. So a
# rewrite that started after the mark took the group's delete lock and pin, retired
# the group and committed, and the flush raised 40001 "row group was compacted
# concurrently": a lone single-row UPDATE at READ COMMITTED failed beside a recluster
# loop. The writer now keeps the pin to commit, and the rewrite skips the group, as
# it skips a group a row lock pins.
#
# Each writer here waits at a gate INSIDE its statement, after it marked its row: a
# RETURNING clause takes a shared advisory lock a gate session holds. While it waits,
# the rewrite runs in another session, then the gate opens. Every wait is read from
# pg_locks; nothing sleeps for ordering. The heap control runs VACUUM in the
# rewrite's place: it moves no row, and the writer commits.
#
# The rewrite never waits for a pin: it only tries them, once it holds every group's
# delete lock. So a pin a writer holds adds no edge to the wait-for graph. Two arms
# hold that: each rewrite here returns while its writer is still at its gate, and a
# writer that holds a pin and a delete lock across statements, beside a rewrite that
# waits for that lock, commits, and the rewrite then rewrites every group. The last
# arm runs a rewrite between the writer's check of its row and its pin: the writer
# reads the group again once it holds the pin, and follows the moved row.
#
# Fixture: 3000 rows, id 1..3000, v = 0, a primary key on id (unless "nopk"), in row
# groups of 1000 (stripe_row_limit). Row 7 is the row the writers touch, and row 8,
# in the same group, the second row of the arms that write twice.
#
# Usage:  test/writer_group_pin.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_writer_group_pin.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/lib/postgresql/18/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

fresh() {	# fresh NAME AM [nopk]
	local key="PRIMARY KEY"
	[ "${3:-}" = nopk ] && key=""
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int $key, v int) USING $2;" >/dev/null
	[ "$2" = pgcolumnar ] && psql_run "SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO $1 SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
}
rewrite_of() {	# rewrite_of AM TABLE: recluster on pgcolumnar, VACUUM on heap
	if [ "$1" = heap ]; then echo "VACUUM $2"; else echo "SELECT pgcolumnar.recluster('$2', 'id')"; fi
}
g1() {	# g1 TABLE -> how many row groups still hold row numbers 1..1000, the first group's
	q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$1') AND first_row_number <= 1000"
}
rowk() { q "SELECT count(*) || ':' || coalesce(min(v)::text, '-') FROM $1 WHERE id = $2"; }
wait_for_app() {	# wait_for_app APPLICATION_NAME -> its pid, once it has named itself
	local i pid=""
	for i in $(seq 1 300); do
		pid="$(q "SELECT pid FROM pg_stat_activity WHERE application_name = '$1'")"
		[ -n "$pid" ] && break
		sleep 0.1
	done
	echo "$pid"
}
ungranted() {	# ungranted PID -> the number of locks PID waits for
	q "SELECT count(*) FROM pg_locks WHERE pid = ${1:-0} AND NOT granted"
}
sqlstate_or() {	# sqlstate_or FILE RC -> the first error's SQLSTATE, "psql rc=N", or the last line
	local got
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$1" | head -1)"
	[ -z "$got" ] && [ "$2" -ne 0 ] && got="psql rc=$2"	# a crash prints no SQLSTATE
	[ -z "$got" ] && got="$(grep -v '^\(BEGIN\|COMMIT\|SET\|VACUUM\|SAVEPOINT\|ROLLBACK\|RELEASE\|UPDATE [0-9]*\|DELETE [0-9]*\|t\)$' "$1" | tail -1)"
	echo "${got:-ok}"
}

GATE="(SELECT pg_advisory_lock_shared(2543)) IS NOT NULL"
WAITS="$PGC_WORKDIR/wgp.waits"
PAUSED="$PGC_WORKDIR/wgp.paused"
: > "$WAITS"
: > "$PAUSED"
# paused ISOLATION WRITER_SQL BETWEEN_SQL [RETURNING] -> "WRITER|BETWEEN"
#   The writer runs WRITER_SQL RETURNING the gate (or RETURNING, which takes the
#   gate's lock), so it stops after it marked its row. BETWEEN_SQL runs in its own session meanwhile, then the gate opens. WRITER is
#   ok or the writer's SQLSTATE; BETWEEN is BETWEEN_SQL's last output line, ok, or its
#   SQLSTATE. Appends to WAITS whether the writer waited at its gate, and to PAUSED
#   whether it was still there when BETWEEN_SQL returned.
paused() {
	local iso="$1" sql="$2" between="$3" ret="${4:-$GATE}" out="$PGC_WORKDIR/wgp_writer.out" bout="$PGC_WORKDIR/wgp_between.out"
	local gate gate_pid writer wpid waited=0 i rc brc
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock(2543); SET application_name = 'wgp_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app wgp_gate)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "SET application_name = 'wgp_writer'; SET statement_timeout = '60s'; BEGIN ISOLATION LEVEL $iso;
		    $sql RETURNING $ret; COMMIT;" > "$out" 2>&1 &
	writer=$!
	wpid="$(wait_for_app wgp_writer)"
	for i in $(seq 1 300); do
		[ "$(ungranted "$wpid")" = 1 ] && { waited=1; break; }
		sleep 0.1
	done
	echo "$waited" >> "$WAITS"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "SET statement_timeout = '30s';" -c "$between" > "$bout" 2>&1; brc=$?
	[ "$(ungranted "$wpid")" = 1 ] && echo 1 >> "$PAUSED" || echo 0 >> "$PAUSED"
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$writer"; rc=$?
	if [ -z "$gate_pid" ] || [ -z "$wpid" ]; then
		echo "no session (gate ${gate_pid:-none}, writer ${wpid:-none})"
		return
	fi
	echo "$(sqlstate_or "$out" "$rc")|$(sqlstate_or "$bout" "$brc")"
}

# ---- premise: the fixture's three row groups -----------------------------------------
fresh wp0 pgcolumnar
check "premise: a recluster of the untouched fixture rewrites its three row groups" \
	"$(q "$(rewrite_of pgcolumnar wp0)")" "3"

# ---- a writer paused after its mark, a rewrite beside it -----------------------------
for am in heap pgcolumnar; do
	fresh "wu_$am" "$am"
	got="$(paused "READ COMMITTED" "UPDATE wu_$am SET v = v + 1 WHERE id = 7" "$(rewrite_of "$am" "wu_$am")")"
	if [ "$am" = heap ]; then
		check "heap control: READ COMMITTED, an UPDATE paused after it changed its row, VACUUM beside it: the UPDATE commits" \
			"${got%%|*}|$(rowk wu_heap 7)" "ok|1:1"
	else
		check "READ COMMITTED: an UPDATE paused after its mark, a recluster beside it: the UPDATE commits" \
			"${got%%|*}|$(rowk wu_pgcolumnar 7)" "ok|1:1"
		check "the recluster beside the paused UPDATE rewrites the two other row groups and skips the writer's" \
			"${got#*|}" "2"
		check "once the UPDATE committed, a recluster rewrites the row group it skipped" \
			"$(g1 wu_pgcolumnar)|$(q "$(rewrite_of pgcolumnar wu_pgcolumnar)" | grep -c '^[1-9]')|$(g1 wu_pgcolumnar)|$(rowk wu_pgcolumnar 7)" \
			"1|1|0|1:1"
	fi
done

fresh wn pgcolumnar nopk
check "READ COMMITTED: an UPDATE of a table without an index, paused after its mark, a recluster beside it: the UPDATE commits" \
	"$(paused "READ COMMITTED" "UPDATE wn SET v = v + 1 WHERE id = 7" "$(rewrite_of pgcolumnar wn)" | cut -d'|' -f1)|$(rowk wn 7)" "ok|1:1"

for am in heap pgcolumnar; do
	fresh "wd_$am" "$am"
	got="$(paused "READ COMMITTED" "DELETE FROM wd_$am WHERE id = 7" "$(rewrite_of "$am" "wd_$am")")"
	if [ "$am" = heap ]; then
		check "heap control: READ COMMITTED, a DELETE paused after it removed its row, VACUUM beside it: the DELETE commits" \
			"${got%%|*}|$(rowk wd_heap 7)" "ok|0:-"
	else
		check "READ COMMITTED: a DELETE paused after its mark, a recluster beside it: the DELETE commits" \
			"${got%%|*}|$(rowk wd_pgcolumnar 7)" "ok|0:-"
	fi
done

for am in heap pgcolumnar; do
	fresh "wr_$am" "$am"
	got="$(paused "REPEATABLE READ" "UPDATE wr_$am SET v = v + 1 WHERE id = 7" "$(rewrite_of "$am" "wr_$am")")"
	if [ "$am" = heap ]; then
		check "heap control: REPEATABLE READ, an UPDATE paused after it changed its row, VACUUM beside it: the UPDATE commits" \
			"${got%%|*}|$(rowk wr_heap 7)" "ok|1:1"
	else
		check "REPEATABLE READ: an UPDATE paused after its mark, a recluster beside it: the UPDATE commits" \
			"${got%%|*}|$(rowk wr_pgcolumnar 7)" "ok|1:1"
	fi
done

# ---- past the bound: the storage pin -----------------------------------------------
# 1200 row groups of one row each. The UPDATE marks rows 1..1100, one per group, and
# stops at row 1100's RETURNING. Its first row_lock_buckets (1024) groups get their
# own pins; past that the storage pin stands for the rest, so the recluster beside it
# rewrites no group at all, not just the 100 the writer never touched.
psql_run "DROP TABLE IF EXISTS wb; CREATE TABLE wb (id int PRIMARY KEY, v int) USING pgcolumnar;
          DO \$\$ BEGIN FOR i IN 1..1200 LOOP INSERT INTO wb VALUES (i, 0); END LOOP; END \$\$;" >/dev/null
check "premise: the bound's table has 1200 row groups, more than row_lock_buckets" \
	"$(q "SELECT count(*) || '|' || current_setting('pgcolumnar.row_lock_buckets') FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('wb')")" "1200|1024"
got="$(paused "READ COMMITTED" "UPDATE wb SET v = v + 1 WHERE id <= 1100" "$(rewrite_of pgcolumnar wb)" \
	"CASE WHEN id = 1100 THEN pg_advisory_lock_shared(2543) IS NOT NULL END")"
check "an UPDATE over more row groups than row_lock_buckets, paused after its marks, commits" \
	"${got%%|*}|$(q "SELECT count(*) || ':' || sum(v) FROM wb")" "ok|1200:1100"
check "past row_lock_buckets the writer holds the storage pin: the recluster beside it rewrites no row group" \
	"${got#*|}" "0"

# ---- a pin a ROLLBACK TO SAVEPOINT released, a pin a new transaction never took ------
# The writer remembers the last row group it pinned, so a statement over many rows of
# one group asks for its pin once. The memory names the transaction and the
# subtransaction: ROLLBACK TO SAVEPOINT releases every lock taken since the savepoint,
# the group's pin with them, and a transaction's pins end at its commit. Each arm
# below pins group 1 (row 7), loses or keeps that pin, then updates row 8 in the
# same group and stops after its mark; the recluster beside it must still skip the
# group. Remembered by the transaction alone, the pin the rollback released is taken
# for held, the recluster retires the group and the writer's flush raises 40001.
# Each recluster's count is of the groups it rewrote; the first transaction of the
# last arm left row 7's new version in a fourth group, so that recluster rewrites
# three. A released savepoint keeps the delete lock its UPDATE's flush took, so the
# recluster beside that arm waits for it until pgcolumnar.rewrite_lock_timeout.
for am in heap pgcolumnar; do
	fresh "ws_$am" "$am"
	got="$(paused "READ COMMITTED" "SAVEPOINT s; UPDATE ws_$am SET v = v + 1 WHERE id = 7; ROLLBACK TO s;
		UPDATE ws_$am SET v = v + 1 WHERE id = 8" "$(rewrite_of "$am" "ws_$am")")"
	if [ "$am" = heap ]; then
		check "heap control: an UPDATE after a ROLLBACK TO SAVEPOINT undid one in the same table, paused after it changed its row, VACUUM beside it: it commits" \
			"${got%%|*}|$(rowk ws_heap 7)|$(rowk ws_heap 8)" "ok|1:0|1:1"
	else
		check "an UPDATE in the row group whose pin a ROLLBACK TO SAVEPOINT released, paused after its mark, a recluster beside it: the UPDATE commits" \
			"${got%%|*}|$(rowk ws_pgcolumnar 7)|$(rowk ws_pgcolumnar 8)" "ok|1:0|1:1"
		check "the recluster beside the UPDATE after the ROLLBACK TO SAVEPOINT skips its row group" \
			"${got#*|}|$(g1 ws_pgcolumnar)" "2|1"
	fi
done

fresh wl pgcolumnar
got="$(paused "READ COMMITTED" "SAVEPOINT s; UPDATE wl SET v = v + 1 WHERE id = 7; RELEASE s;
	UPDATE wl SET v = v + 1 WHERE id = 8" "$(rewrite_of pgcolumnar wl)")"
check "an UPDATE in the row group whose pin a released savepoint took, paused after its mark, a recluster beside it: the UPDATE commits" \
	"${got%%|*}|$(rowk wl 7)|$(rowk wl 8)" "ok|1:1|1:1"
check "the recluster beside the UPDATE after the released savepoint waits for the delete lock the savepoint's UPDATE took, and gives up" \
	"${got#*|}|$(g1 wl)" "55P03|1"

for am in heap pgcolumnar; do
	fresh "wt_$am" "$am"
	got="$(paused "READ COMMITTED" "UPDATE wt_$am SET v = v + 1 WHERE id = 7; COMMIT; BEGIN ISOLATION LEVEL READ COMMITTED;
		UPDATE wt_$am SET v = v + 1 WHERE id = 8" "$(rewrite_of "$am" "wt_$am")")"
	if [ "$am" = heap ]; then
		check "heap control: a second transaction in one session updates the table the first one updated, paused after it changed its row, VACUUM beside it: it commits" \
			"${got%%|*}|$(rowk wt_heap 7)|$(rowk wt_heap 8)" "ok|1:1|1:1"
	else
		check "a second transaction in one session updates the row group the first one updated, paused after its mark, a recluster beside it: it commits" \
			"${got%%|*}|$(rowk wt_pgcolumnar 7)|$(rowk wt_pgcolumnar 8)" "ok|1:1|1:1"
		check "the recluster beside the second transaction's UPDATE skips its row group" \
			"${got#*|}|$(g1 wt_pgcolumnar)" "3|1"
	fi
done

# The remembered pin names the table (#2546 review). Row group numbers repeat between
# tables: the writer's first UPDATE pins group 1 of wx1_, and its second marks row 7 in
# group 1 of wx2_. Remembered by group alone, the second mark takes wx1_'s pin for wx2_'s,
# the recluster of wx2_ retires the group, and the writer's flush raises 40001.
for am in heap pgcolumnar; do
	fresh "wx1_$am" "$am"
	fresh "wx2_$am" "$am"
	got="$(paused "READ COMMITTED" "UPDATE wx1_$am SET v = v + 1 WHERE id = 7; UPDATE wx2_$am SET v = v + 1 WHERE id = 7" \
		"$(rewrite_of "$am" "wx2_$am")")"
	if [ "$am" = heap ]; then
		check "heap control: an UPDATE of a second table after one of the first, paused after it changed its row, VACUUM of the second beside it: it commits" \
			"${got%%|*}|$(rowk wx1_heap 7)|$(rowk wx2_heap 7)" "ok|1:1|1:1"
	else
		check "an UPDATE of a second table, in the row group whose number the first table's UPDATE pinned, paused after its mark, a recluster of the second beside it: it commits" \
			"${got%%|*}|$(rowk wx1_pgcolumnar 7)|$(rowk wx2_pgcolumnar 7)" "ok|1:1|1:1"
		check "the recluster of the second table beside the UPDATE skips its row group" \
			"${got#*|}|$(g1 wx2_pgcolumnar)" "2|1"
	fi
done

check "premise: each writer above waited at its gate, after its mark, while the other session ran" \
	"$(grep -c '^1$' "$WAITS")/$(grep -c . "$WAITS")" "15/15"
check "each rewrite beside a paused writer returned while the writer was still at its gate" \
	"$(grep -c '^1$' "$PAUSED")/$(grep -c . "$PAUSED")" "15/15"

# ---- a writer holding a pin and a delete lock, a rewrite that waits for it ------------
# The writer updates row 7 and flushes, so it holds group 1's pin and delete lock to
# commit, then waits at a gate between statements. The rewrite waits for that delete
# lock holding none of its own. The gate opens: the writer updates row 1500, in group
# 2, which the rewrite has not pinned, and commits; the rewrite then takes every lock.
# A commit gives its locks back one lock partition after the other. So the rewrite can
# get the delete lock before the writer's pin is free, and then it skips the group, as it
# may (#2777). Another rewrite, after the writer has ended, must take every group there is
# by then, and that counts as the 3: a pin that outlived its transaction would stop it too.
across() {	# across AM -> "WRITER|REWRITE|WAITED"
	local am="$1" t="wa_$1" out="$PGC_WORKDIR/wga_writer.out" rout="$PGC_WORKDIR/wga_rewrite.out"
	local gate gate_pid writer wpid rewrite rpid i rc rrc waited=0 took
	fresh "$t" "$am"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock(2544); SET application_name = 'wga_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app wga_gate)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "SET application_name = 'wga_writer'; SET statement_timeout = '60s'; BEGIN;
		    UPDATE $t SET v = v + 1 WHERE id = 7; SELECT pg_advisory_lock_shared(2544) IS NOT NULL;
		    UPDATE $t SET v = v + 1 WHERE id = 1500; COMMIT;" > "$out" 2>&1 &
	writer=$!
	wpid="$(wait_for_app wga_writer)"
	for i in $(seq 1 300); do [ "$(ungranted "$wpid")" = 1 ] && break; sleep 0.1; done
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "SET application_name = 'wga_rewrite'; SET statement_timeout = '60s';" -c "$(rewrite_of "$am" "$t")" > "$rout" 2>&1 &
	rewrite=$!
	if [ "$am" = pgcolumnar ]; then
		rpid="$(wait_for_app wga_rewrite)"
		for i in $(seq 1 300); do [ "$(ungranted "$rpid")" = 1 ] && { waited=1; break; }; sleep 0.1; done
	else
		wait "$rewrite"; waited=1
	fi
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$writer"; rc=$?
	wait "$rewrite" 2>/dev/null; rrc=$?
	[ "$am" = heap ] && rrc=0
	if [ "$am" = pgcolumnar ] && [ "$rrc" = 0 ] && grep -qx '[012]' "$rout"; then
		i="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$t')")"
		took="$(q "$(rewrite_of "$am" "$t")")"
		echo "-- the recluster skipped a group whose pin was not free yet; another one took $took of $i" >&2
		[ "$took" = "$i" ] && echo 3 > "$rout"
	fi
	echo "$(sqlstate_or "$out" "$rc")|$(sqlstate_or "$rout" "$rrc")|$waited"
}
got="$(across heap)"
check "heap control: a writer across two statements, VACUUM beside it: the writer commits" \
	"${got%%|*}|$(rowk wa_heap 7)|$(rowk wa_heap 1500)" "ok|1:1|1:1"
got="$(across pgcolumnar)"
check "premise: the recluster waited for the writer's delete lock while the writer was at its gate" \
	"${got##*|}" "1"
check "a writer that holds its row group's pin across two statements, beside a recluster that waits for it, commits" \
	"${got%%|*}|$(rowk wa_pgcolumnar 7)|$(rowk wa_pgcolumnar 1500)" "ok|1:1|1:1"
got="${got#*|}"
check "the recluster that waited for that writer then rewrites every row group, with no deadlock" \
	"${got%%|*}" "3"

# ---- a rewrite between the writer's check and its pin ----------------------------------
# pgcolumnar.row_lock_count_hold = 'premark' pauses a writer for row_lock_hold_ms after
# its precheck found the row live and before it pins the row's group to mark the row.
# A recluster that runs in that pause takes the group, since nothing pins it yet, and
# commits. The writer's pin is then new, so it reads the group again, finds it retired
# and follows the row to where the recluster moved it, as READ COMMITTED does.
premark() {	# premark AM -> "WRITER|REWRITE|PAUSED"
	local am="$1" t="wk_$1" out="$PGC_WORKDIR/wgk_writer.out" writer wpid i rc paused=0 rw hold=""
	fresh "$t" "$am" nopk
	[ "$am" = pgcolumnar ] && hold="SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'premark';"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate \
		-c "SET application_name = 'wgk_writer'; SET statement_timeout = '60s';
		    $hold UPDATE $t SET v = v + 1 WHERE id = 7;" > "$out" 2>&1 &
	writer=$!
	wpid="$(wait_for_app wgk_writer)"
	if [ "$am" = pgcolumnar ]; then
		for i in $(seq 1 300); do
			[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE pid = ${wpid:-0} AND wait_event_type = 'Extension'")" = 1 ] && { paused=1; break; }
			sleep 0.05
		done
	else
		paused=1
	fi
	rw="$(q "$(rewrite_of "$am" "$t")")"
	[ "$am" = pgcolumnar ] && [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE pid = ${wpid:-0} AND wait_event_type = 'Extension'")" != 1 ] && paused=0
	wait "$writer"; rc=$?
	echo "$(sqlstate_or "$out" "$rc")|${rw:-ok}|$paused"
}
got="$(premark heap)"
check "heap control: a READ COMMITTED UPDATE with VACUUM beside it commits" \
	"${got%%|*}|$(rowk wk_heap 7)" "ok|1:1"
got="$(premark pgcolumnar)"
check "premise: the writer was still paused before its pin when the recluster beside it returned" \
	"${got##*|}" "1"
check "a recluster between the writer's check and its pin rewrites the writer's row group too" \
	"$(cut -d'|' -f2 <<<"$got")" "3"
check "READ COMMITTED: an UPDATE whose row group a recluster retired after its check and before its pin updates the moved row" \
	"${got%%|*}|$(rowk wk_pgcolumnar 7)" "ok|1:1"

check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
