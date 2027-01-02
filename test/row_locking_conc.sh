#!/usr/bin/env bash
# #2095 batch 2: row locks under concurrency, against heap controls.
#
# Batch 1 (test/row_locking.sh) pins the row-lock semantics. This suite pins what the
# agreed design adds for many sessions and many rows, and needs settings batch 1 does
# not: an unflushed-marks table of 16 entries, a short deadlock_timeout, and a server
# restarted without the library preloaded, last.
#
# - P: a mark a writer has not flushed yet still makes a locker wait. That includes a
#   writer whose statement is still running, a full table, two writers filling it,
#   and a writer terminated mid-statement, whose entries are reclaimed.
# - R1, R2, R3: past the per-transaction budget (row_lock_buckets), a transaction
#   holds one gate per storage. A non-key UPDATE still passes an escalated KEY SHARE.
#   Two escalators over disjoint rows serialize instead of deadlocking. Group pins
#   count against the same budget, so 64 partitions stay inside the lock table.
# - G1, G2: a locker waiting for a busy row holds no gate, so it stalls no other row.
# - F: waiters on one hot row are served about as fairly as on heap.
# - The cycles the design accepts and documents: R4's, FOR SHARE then UPDATE, and an
#   escalator's false deadlock. Each is marked "documented" and expects 40P01 where
#   heap has none.
# - #2545: a FOR UPDATE that holds a row's tag only on its way to wait for a non-key
#   UPDATE is not carried to the new version, and a FOR KEY SHARE holder still is. The
#   UPDATE's wait for such a locker, FOR UPDATE or FOR SHARE, is one the deadlock
#   detector sees (#2552 review).
# - A prepared transaction keeps its row lock across a restart.
# - Without preload, a columnar row lock is never taken without the table.
#
# Each arm runs on heap as the control and on pgcolumnar with the same SQL, as in
# batch 1. A result reads <a's wait>|<a's outcome>|<the row>, or as the arm says.
#
# Usage:  test/row_locking_conc.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_row_locking_conc.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF=$'max_prepared_transactions=8\npgcolumnar.row_lock_marks=16\ndeadlock_timeout=200ms'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# rl_rewrite(t): on pgcolumnar, compact_rewrite of every group with a deleted row;
# on heap, the control, an UPDATE that moves the same live rows to new versions.
psql_run "CREATE OR REPLACE FUNCTION rl_rewrite(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
		EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t);
		RETURN 0;
	END IF;
	RETURN pgcolumnar.compact_rewrite(t, 0.0);
END \$\$;
CREATE OR REPLACE FUNCTION rl_keytrig() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	IF NEW.v = 42 THEN NEW.id := NEW.id + 10000; END IF;
	RETURN NEW;
END \$\$;
CREATE OR REPLACE FUNCTION rl_vtrig() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	NEW.v := NEW.v + 100;
	RETURN NEW;
END \$\$;" >/dev/null

# fresh NAME AM [KIND]: 3000 rows. KIND fk adds the heap child table NAME_c; trig a
# BEFORE ROW UPDATE OR DELETE trigger that adds 100 to v; keytrig a BEFORE UPDATE
# trigger that moves the key by 10000 when v becomes 42; afterins an AFTER INSERT
# trigger whose ON CONFLICT DO UPDATE hits a row of the outer statement; part a
# table partitioned by id at 2000, with the child table.
fresh() {
	local t="$1" am="$2" kind="${3:-}" opt=""
	psql_run "DROP TABLE IF EXISTS ${t}_c; DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	if [ "$kind" = part ]; then
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
		          CREATE TABLE ${t}_1 PARTITION OF $t FOR VALUES FROM (0) TO (2000) USING $am;
		          CREATE TABLE ${t}_2 PARTITION OF $t FOR VALUES FROM (2000) TO (20000) USING $am;" >/dev/null
	elif [ "$kind" = nokey ]; then
		psql_run "CREATE TABLE $t (id int, v int) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);"
	else
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);"
	fi
	psql_run "$opt INSERT INTO $t SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	case "$kind" in
		fk|part) psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id));" >/dev/null 2>&1 ;;
		trig) psql_run "CREATE TRIGGER ${t}_t BEFORE UPDATE OR DELETE ON $t FOR EACH ROW EXECUTE FUNCTION rl_vtrig();" >/dev/null ;;
		keytrig) psql_run "CREATE TRIGGER ${t}_t BEFORE UPDATE ON $t FOR EACH ROW EXECUTE FUNCTION rl_keytrig();" >/dev/null ;;
		afterins) psql_run "CREATE FUNCTION ${t}_ai() RETURNS trigger LANGUAGE plpgsql AS \$\$
		                    BEGIN INSERT INTO $t VALUES (7000, 77) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v; RETURN NULL; END \$\$;
		                    CREATE TRIGGER ${t}_t AFTER INSERT ON $t FOR EACH ROW WHEN (NEW.id = 7001) EXECUTE FUNCTION ${t}_ai();" >/dev/null ;;
	esac
	return 0
}

# ---- sessions over fifos ------------------------------------------------------------
W="$PGC_WORKDIR/rl"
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
	printf '%s\n' "SET application_name = 'rl_$1'; SET statement_timeout = '30s';" >&"$fd"
}
send() { printf '%s\n' "$2" >&"${SFD[$1]}"; }
seen() { grep -q "^<<$2>>\$" "$W/$1.out" 2>/dev/null; }
# sess_sync NAME TAG: wait until NAME has run everything sent so far -> yes|timeout
sess_sync() {
	local i
	send "$1" "\\echo <<$2>>"
	for i in $(seq 1 600); do
		seen "$1" "$2" && { echo yes; return; }
		sleep 0.1
	done
	echo timeout
}
# since NAME TAG: NAME's output after <<TAG>>, as the first ERROR's SQLSTATE, ok, or
# ok:<the last line printed>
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
# observe NAME TAG: waits if NAME has an ungranted lock before it prints <<TAG>>, none
# if it prints <<TAG>> first
observe() {
	local i got=""
	for i in $(seq 1 400); do
		seen "$1" "$2" && { echo none; return; }
		got="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rl_$1' AND NOT l.granted")"
		[ "${got:-0}" -gt 0 ] && { echo waits; return; }
		sleep 0.05
	done
	echo timeout
}
sess_open a
sess_open b
sess_open c

ROW1="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 1"
N=0
# scen AM KIND BSQL BEND ASQL [APRE] [APOST] [ROW] [CSQL]
#   -> "<a's wait while b is open>|<a's outcome>|<ROW after both>"
scen() {
	local am="$1" kind="$2" bsql="$3" bend="$4" asql="$5" apre="${6:-}" apost="${7:-}"
	local row="${8:-$ROW1}" csql="${9:-}"
	local t w out
	t="s${N}_${am:0:1}"
	fresh "$t" "$am" "$kind"
	send a "ROLLBACK;"; send b "ROLLBACK;"
	[ -n "$apre" ] && send a "${apre//%s/$t}"
	sess_sync a "p$N" >/dev/null
	send b "\\echo <<b$N>>"
	send b "BEGIN; ${bsql//%s/$t}"
	sess_sync b "bd$N" >/dev/null
	[ -n "$csql" ] && { send c "${csql//%s/$t}"; sess_sync c "c$N" >/dev/null; }
	send a "\\echo <<a$N>>"
	send a "${asql//%s/$t}"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	send b "$bend;"
	sess_sync b "be$N" >/dev/null
	[ -n "$apost" ] && send a "$apost"
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "a$N")"
	out="${out%%$'\n'*}"
	case "$(since b "b$N")" in ok*) ;; *) out="$out,b failed: $(since b "b$N")" ;; esac
	echo "$w|$out|$(q "$(printf "$row" "$t")")"
}
# both NAME EXPECT-HEAP EXPECT-COLUMNAR KIND ARGS...: one check per access method
both() {
	local name="$1" eh="$2" ec="$3"
	shift 3
	N=$((N + 1))	# here, not in scen: scen runs in a command substitution's subshell
	check "heap control: $name" "$(scen heap "$@")" "$eh"
	N=$((N + 1))
	check "$name" "$(scen pgcolumnar "$@")" "$ec"
}

LK="SELECT v FROM %s WHERE id = 1"
U1="UPDATE %s SET v = 5 WHERE id = 1;"
BUCKETS="$(q "SHOW pgcolumnar.row_lock_buckets")"
check "premise: the per-transaction budget is 1024 row locks, below the 1500-row and 3000-row arms" "$BUCKETS" "1024"
check "the unflushed-marks table is set to 16 entries" \
	"$(q "SELECT current_setting('pgcolumnar.row_lock_marks', true)")" "16"
# A table of 0 entries would be the "no table" case, so the setting may not go below 1.
check "the unflushed-marks table has at least 1 entry: the setting's minimum is 1" \
	"$(q "SELECT coalesce((SELECT min_val FROM pg_settings WHERE name = 'pgcolumnar.row_lock_marks'), 'no setting')")" "1"

# ---- P: sleeping writers ------------------------------------------------------------
# bgw NAME SQL: a one-shot writer in the background, named rl_NAME
declare -A BGW
bgw() {
	env PGAPPNAME="rl_$1" PGOPTIONS="-c statement_timeout=60s" PATH="$PGC_BINDIR:$PATH" \
		psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate \
		-c "$2" >"$W/bg_$1.out" 2>&1 &
	BGW[$1]=$!
}
# asleep NAME: yes once rl_NAME is inside pg_sleep, else timeout
asleep() {
	local i
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rl_$1' AND wait_event = 'PgSleep'")" = 1 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}
# SLEEPUP T LO HI SECS: one statement that updates rows LO..HI, then sleeps
SLEEPUP="WITH u AS (UPDATE %s SET v = 5 WHERE id BETWEEN %d AND %d RETURNING 1), n AS (SELECT count(*) AS c FROM u) SELECT c, pg_sleep(%d) FROM n;"
SLEEPDEL="WITH u AS (DELETE FROM %s WHERE id BETWEEN %d AND %d RETURNING 1), n AS (SELECT count(*) AS c FROM u) SELECT c, pg_sleep(%d) FROM n;"
# napscen AM ROW ASQL APRE [LO HI]: W updates LO..HI in a sleeping statement, then
# rolls back (commits when APRE is set, so a REPEATABLE READ a sees the update).
# -> "<a's wait>|<a's outcome>|<the row>"
napscen() {
	local am="$1" row="$2" asql="$3" apre="$4" lo="${5:-1}" hi="${6:-100}" wfmt="${7:-$SLEEPUP}" t w out end=ROLLBACK
	t="n${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "ROLLBACK;"
	[ -n "$apre" ] && { send a "${apre//%s/$t}"; end=COMMIT; }
	sess_sync a "np$N" >/dev/null
	bgw "w$N" "BEGIN; $(printf "$wfmt" "$t" "$lo" "$hi" 4) $end;"
	w="$(asleep "w$N")"
	[ "$w" = yes ] || { wait "${BGW[w$N]}"; echo "the writer never slept: $(head -1 "$W/bg_w$N.out")"; return; }
	send a "\\echo <<a$N>>"
	send a "${asql//%s/$t}"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	wait "${BGW[w$N]}"
	[ -n "$apre" ] && send a "ROLLBACK;"
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "a$N")"
	out="${out%%$'\n'*}"
	grep -q '^ERROR' "$W/bg_w$N.out" && out="$out,the writer failed: $(head -1 "$W/bg_w$N.out")"
	echo "$w|$out|$(q "SELECT count(*) || ':' || coalesce(min(v), -1) FROM $t WHERE id = $row")"
}
RR="BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;"
both1() {	# both1 NAME EXPECT FUNC ARGS...: the same expectation on heap and pgcolumnar
	local name="$1" e="$2" f="$3"
	shift 3
	N=$((N + 1)); check "heap control: $name" "$("$f" heap "$@")" "$e"
	N=$((N + 1)); check "$name" "$("$f" pgcolumnar "$@")" "$e"
}
both1 "FOR SHARE waits for a statement still running that already updated the row, and gets 40001 at REPEATABLE READ once it commits" \
	"waits|40001|1:5" napscen 1 "SELECT v FROM %s WHERE id = 1 FOR SHARE;" "$RR"
OVN0="$(q "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()")"
both1 "with the unflushed-marks table at 16 entries, FOR SHARE on row 90 waits for a running statement that updated 100 rows" \
	"waits|ok:0|1:0" napscen 90 "SELECT v FROM %s WHERE id = 90 FOR SHARE;" ""
OVN1="$(q "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()")"
# D: a DELETE still running when the locker arrives has its kind in the shared
# table, so the locker can tell it from an UPDATE: once it commits, the READ
# COMMITTED FOR UPDATE returns nothing, as on heap, not 40001.
both1 "FOR UPDATE waits for a statement still running that already deleted the row, and returns nothing once it commits" \
	"waits|ok|0:-1" napscen 1 "SELECT v FROM %s WHERE id = 1 FOR UPDATE;" "BEGIN;" 1 100 "$SLEEPDEL"
# The heap and pgcolumnar arms both ran between the two readings; only pgcolumnar
# writes marks. Without an overflow, the arm above proves nothing about a full table.
check "the 100-row writer of that arm overflowed the 16-entry table at least once" \
	"$( [ -z "$OVN1" ] && echo 'no usage function' || { d=$(( OVN1 - ${OVN0:-0} )); [ "$d" -ge 1 ] && echo 'at least 1' || echo "$d overflow flushes"; })" "at least 1"

# twowriters AM: writer Y updates exactly 16 rows of one table in a sleeping
# statement, filling the 16-entry table with its marks. Then writer X updates one
# row of another table in a sleeping statement: its mark cannot fit. FOR SHARE
# NOWAIT on X's row must still be refused. Two tables, so the write path's
# row-identity locks (advisory class 104) never make X wait for Y.
twowriters() {
	local am="$1" t r
	t="tw${N}_${am:0:1}"
	fresh "${t}x" "$am"; fresh "${t}y" "$am"
	local twused twov0
	bgw "y$N" "BEGIN; $(printf "$SLEEPUP" "${t}y" 1 16 6) ROLLBACK;"
	[ "$(asleep "y$N")" = yes ] || { wait "${BGW[y$N]}"; echo "writer Y never slept: $(head -1 "$W/bg_y$N.out")"; return; }
	twused="$(q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")"
	twov0="$(q "$OVQ")"
	bgw "x$N" "BEGIN; $(printf "$SLEEPUP" "${t}x" 1 1 4) ROLLBACK;"
	[ "$(asleep "x$N")" = yes ] || { wait "${BGW[x$N]}" "${BGW[y$N]}"; echo "writer X never slept: $(head -1 "$W/bg_x$N.out")"; return; }
	r="$(q_state "SELECT v FROM ${t}x WHERE id = 1 FOR SHARE NOWAIT")"
	wait "${BGW[x$N]}" "${BGW[y$N]}"
	if [ "$am" = pgcolumnar ]; then
		local twov1; twov1="$(q "$OVQ")"
		echo "in use=${twused:-none} overflows=$(( ${twov1:-0} - ${twov0:-0} ))$([ -z "$twused" ] && echo ' (no usage function)')" > "$W/tw_usage"
	fi
	echo "$r"
}
# q_state SQL -> the SQLSTATE of its first error, or ok
q_state() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate -c "$1" 2>&1)"
	if grep -q '^ERROR' <<<"$out"; then sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1; else echo ok; fi
}
# skiprel AM (E): a writer holds row 1. B's FOR UPDATE SKIP LOCKED over rows 1..3
# passes it and stays open. The writer rolls back. A NOWAIT on row 1 must then
# succeed: B never took it. -> "skipped=<B's count> after=<the NOWAIT's outcome>"
skiprel() {
	local am="$1" t r bo
	t="sk${N}_${am:0:1}"
	fresh "$t" "$am"
	send b "ROLLBACK;"
	sess_sync b "bp$N" >/dev/null
	bgw "s$N" "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SELECT pg_sleep(2); ROLLBACK;"
	[ "$(asleep "s$N")" = yes ] || { wait "${BGW[s$N]}"; echo "the writer never slept: $(head -1 "$W/bg_s$N.out")"; return; }
	send b "\\echo <<b$N>>"
	send b "BEGIN; SELECT count(*) FROM (SELECT id FROM $t WHERE id <= 3 FOR UPDATE SKIP LOCKED) s;"
	sess_sync b "bs$N" >/dev/null
	bo="$(since b "b$N")"
	wait "${BGW[s$N]}"
	r="$(q_state "SELECT v FROM $t WHERE id = 1 FOR UPDATE NOWAIT")"
	send b "ROLLBACK;"
	sess_sync b "be$N" >/dev/null
	echo "skipped=$bo after=$r"
}
OVQ="SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()"
both1 "a row SKIP LOCKED passed over while a writer held it is not left locked: NOWAIT takes it once the writer rolls back" \
	"skipped=ok:2 after=ok" skiprel
both1 "with another writer's 16 marks filling the table, FOR SHARE NOWAIT on a second writer's row of another table is refused (55P03)" \
	"55P03" twowriters
check "writer Y's 16 marks fill the 16-entry table, and writer X's mark overflows it once" \
	"$(cat "$W/tw_usage" 2>/dev/null || echo 'not measured')" "in use=16 overflows=1"

# fulldead AM OP (#2471 review, FULLDEADNORET): writer Y's 16 marks fill the table.
# B's UPDATE (OP update) or DELETE (OP delete) of row 1 of another table, with no
# unique index, passes its precheck and pauses at the 'publish' hold. A's UPDATE of
# row 1 commits meanwhile, its mark flushed to the full table's catalog. B's publish is
# refused, the table being full, and the liveness read after it finds row 1 gone: B
# takes its mark back unflushed and follows A's version under READ COMMITTED, as
# heap's writer follows a committed update. A B that flushed its mark anyway met A's
# committed one in its flush and raised 40001. On heap B runs at once and A follows
# it: both add 1, so the row is the same either way.
# -> "a:<A's outcome> b:<B's outcome>|<row 1>"
fulldead() {
	local am="$1" op="$2" t i bsql held=no ao bo ov0 ov1
	t="fd${N}_${am:0:1}"
	fresh "${t}x" "$am" nokey; fresh "${t}y" "$am"
	bgw "y$N" "BEGIN; $(printf "$SLEEPUP" "${t}y" 1 16 30) ROLLBACK;"
	[ "$(asleep "y$N")" = yes ] || { wait "${BGW[y$N]}"; echo "writer Y never slept: $(head -1 "$W/bg_y$N.out")"; return; }
	ov0="$(q "$OVQ")"
	if [ "$op" = delete ]; then bsql="DELETE FROM ${t}x WHERE id = 1;"; else bsql="UPDATE ${t}x SET v = v + 1 WHERE id = 1;"; fi
	bgw "b$N" "SET pgcolumnar.row_lock_hold_ms = 2000; SET pgcolumnar.row_lock_count_hold = 'publish'; $bsql"
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rl_b$N' AND wait_event_type = 'Extension'")" = 1 ] && { held=yes; break; }
		kill -0 "${BGW[b$N]}" 2>/dev/null || break
		sleep 0.05
	done
	ao="$(q_state "UPDATE ${t}x SET v = v + 1 WHERE id = 1")"
	wait "${BGW[b$N]}"
	if grep -q '^ERROR' "$W/bg_b$N.out"; then
		bo="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' "$W/bg_b$N.out" | head -1)"
	else
		bo=ok
	fi
	ov1="$(q "$OVQ")"
	q "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_y$N'" >/dev/null
	wait "${BGW[y$N]}"
	[ "$am" = pgcolumnar ] && echo "held=$held overflows=$(( ${ov1:-0} - ${ov0:-0} ))$([ -z "$ov1" ] && echo ' (no usage function)')" > "$W/fd_usage_$op"
	echo "a:$ao b:$bo|$(q "SELECT count(*) || ':' || coalesce(min(v), -1) FROM ${t}x WHERE id = 1")"
}
both1 "with the table full, an UPDATE that passed its precheck while another UPDATE of the row committed follows the new version" \
	"a:ok b:ok|1:2" fulldead update
both1 "with the table full, a DELETE that passed its precheck while an UPDATE of the row committed deletes the new version" \
	"a:ok b:ok|0:-1" fulldead delete
check "the full table's UPDATE and DELETE each paused at the publish, and only A's flush and B's write of the new version overflowed it" \
	"update:$(cat "$W/fd_usage_update" 2>/dev/null || echo 'not measured') delete:$(cat "$W/fd_usage_delete" 2>/dev/null || echo 'not measured')" \
	"update:held=yes overflows=2 delete:held=yes overflows=2"

# fullwait (#2760): the same full table. W's UPDATE of row 1, on a table with a primary
# key, holds the row's bucket and pauses at the 'publish' hold. D's DELETE of row 1 takes
# no bucket, flushes its mark to the catalog and stays open. W finds no place, meets D's
# flushed mark and waits for D. It must hold no bucket then, for D could need it.
# -> "held=<W paused>|<W's wait>, <its buckets then>|<W's outcome>|<row 1 left>"
fullwait() {
	local t i held=no w="never waited for D" got wo
	t="fq${N}"
	fresh "${t}x" pgcolumnar; fresh "${t}y" pgcolumnar
	bgw "y$N" "BEGIN; $(printf "$SLEEPUP" "${t}y" 1 16 30) ROLLBACK;"
	[ "$(asleep "y$N")" = yes ] || { wait "${BGW[y$N]}"; echo "writer Y never slept: $(head -1 "$W/bg_y$N.out")"; return; }
	bgw "w$N" "SET pgcolumnar.row_lock_hold_ms = 2000; SET pgcolumnar.row_lock_count_hold = 'publish'; UPDATE ${t}x SET v = v + 1 WHERE id = 1;"
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity s JOIN pg_locks l USING (pid) WHERE s.application_name = 'rl_w$N' AND s.wait_event_type = 'Extension' AND l.objsubid = 104 AND l.granted")" = 1 ] && { held=yes; break; }
		sleep 0.05
	done
	send b "BEGIN; DELETE FROM ${t}x WHERE id = 1;"
	sess_sync b "fqb$N" >/dev/null
	for i in $(seq 1 200); do
		got="$(q "SELECT l.locktype || ', ' || (SELECT count(*) FROM pg_locks x WHERE x.pid = l.pid AND x.objsubid = 104 AND x.granted)
		            FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rl_w$N' AND NOT l.granted")"
		[ -n "$got" ] && { w="$got"; break; }
		sleep 0.05
	done
	send b "COMMIT;"
	sess_sync b "fqc$N" >/dev/null
	wait "${BGW[w$N]}"
	wo="$(grep -v '^SET$' "$W/bg_w$N.out" | tail -1)"
	q "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_y$N'" >/dev/null
	wait "${BGW[y$N]}"
	echo "held=$held|$w|${wo:-ok}|$(q "SELECT count(*) FROM ${t}x WHERE id = 1")"
}
N=$((N + 1)); check "with the table full, an UPDATE that holds its row's bucket while an open DELETE of the row flushes its mark gives the bucket back before it waits for that transaction (#2760)" \
	"$(fullwait)" "held=yes|transactionid, 0|ok|0"

# fullcarry AM OP (#2557): A holds FOR KEY SHARE on row 1, and a committed non-key UPDATE
# carries it to the row's new version. Writer Y's 16 marks then fill the table, so the
# mark of D's DELETE (OP delete) or key UPDATE (OP key) goes to the catalog. It cannot
# be taken back, so D waits for A with the mark up. It must still wait (FULLDEL,
# FULLUPD). -> "d:<waits|none> <D's outcome>|<rows with key 1>"
fullcarry() {
	local am="$1" op="$2" t i dsql dw=none do_ ov0 ov1
	t="fc${N}_${am:0:1}"
	fresh "${t}x" "$am"; fresh "${t}y" "$am"
	send b "BEGIN; SELECT v FROM ${t}x WHERE id = 1 FOR KEY SHARE;"
	sess_sync b "fca$N" >/dev/null
	psql_run "UPDATE ${t}x SET v = 5 WHERE id = 1;" >/dev/null
	bgw "y$N" "BEGIN; $(printf "$SLEEPUP" "${t}y" 1 16 30) ROLLBACK;"
	[ "$(asleep "y$N")" = yes ] || { wait "${BGW[y$N]}"; send b "ROLLBACK;"; echo "writer Y never slept: $(head -1 "$W/bg_y$N.out")"; return; }
	ov0="$(q "$OVQ")"
	if [ "$op" = delete ]; then dsql="DELETE FROM ${t}x WHERE id = 1;"; else dsql="UPDATE ${t}x SET id = 9001 WHERE id = 1;"; fi
	bgw "d$N" "$dsql"
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rl_d$N' AND NOT l.granted")" -gt 0 ] 2>/dev/null && { dw=waits; break; }
		kill -0 "${BGW[d$N]}" 2>/dev/null || break
		sleep 0.05
	done
	ov1="$(q "$OVQ")"
	send b "COMMIT;"
	sess_sync b "fcb$N" >/dev/null
	wait "${BGW[d$N]}"
	do_="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' "$W/bg_d$N.out" | head -1)"
	q "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_y$N'" >/dev/null
	wait "${BGW[y$N]}"
	[ "$am" = pgcolumnar ] && echo "overflows=$(( ${ov1:-0} - ${ov0:-0} ))" > "$W/fc_usage_$op"
	echo "d:$dw ${do_:-ok}|$(q "SELECT count(*) FROM ${t}x WHERE id = 1")"
}
both1 "with the table full, a DELETE waits for a FOR KEY SHARE that a committed non-key UPDATE carried to the row, and goes on when it ends" \
	"d:waits ok|0" fullcarry delete
both1 "with the table full, a key UPDATE waits for a FOR KEY SHARE that a committed non-key UPDATE carried to the row, and goes on when it ends" \
	"d:waits ok|0" fullcarry key
check "the full table's DELETE and key UPDATE of a carried row each found it full, and flushed a mark to the catalog" \
	"delete:$(cat "$W/fc_usage_delete" 2>/dev/null || echo 'not measured') key:$(cat "$W/fc_usage_key" 2>/dev/null || echo 'not measured')" \
	"delete:overflows=1 key:overflows=1"

# sweeps: a writer that fills the 16 places again and again flushes its marks each time. The
# sweep for dead entries stops every writer, so it runs at most once a second (#2597).
psql_run "CREATE FUNCTION debug_row_mark_cost() RETURNS text AS 'pgcolumnar', 'pgcolumnar_debug_row_mark_cost' LANGUAGE C;" >/dev/null 2>&1
fresh rc_sw pgcolumnar
SWQ="SELECT overflow_flushes || '|' || split_part(debug_row_mark_cost(), '|', 4) FROM pgcolumnar.row_lock_mark_usage()"
SW0="$(q "$SWQ")"
q "DELETE FROM rc_sw WHERE id <= 1000" >/dev/null
SW1="$(q "$SWQ")"
swept="$(awk -F'|' -v a="$SW0" 'BEGIN { split(a, x, "|") } NF == 2 { o = $1 - x[1]; s = $2 - x[2]; if (o >= 50 && s < 10) print "yes"; else print "no: " o " overflows, " s " sweeps" }' <<<"$SW1")"
check "a DELETE of 1000 rows that fills the mark table 50 times or more sweeps it fewer than 10 times" \
	"${swept:-no: not measured}" "yes"

# parts: one statement writes 100 rows of each of 4 tables through the 16 places. A writer
# that finds no place frees the places of all its tables, so it finds none about once in 17
# rows. If it freed only the current table's, the others would keep their places, and almost
# every later row would find none (#2619).
parts_fresh() {
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int, v int) PARTITION BY RANGE (id);
	          CREATE TABLE $1_1 PARTITION OF $1 FOR VALUES FROM (1) TO (101) USING $2;
	          CREATE TABLE $1_2 PARTITION OF $1 FOR VALUES FROM (101) TO (201) USING $2;
	          CREATE TABLE $1_3 PARTITION OF $1 FOR VALUES FROM (201) TO (301) USING $2;
	          CREATE TABLE $1_4 PARTITION OF $1 FOR VALUES FROM (301) TO (401) USING $2;
	          INSERT INTO $1 SELECT g, 0 FROM generate_series(1, 400) g;" >/dev/null
}
parts_run() {
	local o0 o1
	o0="$(q "$OVQ")"
	q "$1" >/dev/null
	o1="$(q "$OVQ")"
	awk -v a="${o0:-x}" -v b="${o1:-x}" 'BEGIN { d = b - a; if (a == "x" || b == "x") print "not measured"; else if (d >= 10 && d <= 40) print "10 to 40"; else print d }'
}
parts_fresh pt_p pgcolumnar
check "an UPDATE of 400 rows in 4 partitions, through 16 places, finds no place 10 to 40 times" \
	"$(parts_run "UPDATE pt_p SET v = 1")" "10 to 40"
check "that UPDATE changed each of the 400 rows once" \
	"$(q "SELECT count(*) || ' ' || count(DISTINCT id) || ' ' || sum(v) FROM pt_p")" "400 400 400"
check "a DELETE of 400 rows in 4 partitions, through 16 places, finds no place 10 to 40 times" \
	"$(parts_run "DELETE FROM pt_p")" "10 to 40"
check "that DELETE left no row" "$(q "SELECT count(*) FROM pt_p")" "0"

# partsub: a block inside a DELETE fills the mark table and fails. The rows the statement
# around it had already deleted must stay deleted. A flush for room that wrote and dropped that
# statement's marks under the block would lose them with the block's rollback.
for am in heap pgcolumnar; do
	t="ps_${am:0:1}"
	parts_fresh "$t" "$am"
	psql_run "DROP TABLE IF EXISTS ${t}_in; CREATE TABLE ${t}_in (id int, v int) USING $am;
	          INSERT INTO ${t}_in SELECT g, 0 FROM generate_series(1, 100) g;
	          CREATE OR REPLACE FUNCTION ${t}_f(i int) RETURNS bool LANGUAGE plpgsql AS \$\$
	          BEGIN
	            IF i = 210 THEN
	              BEGIN
	                DELETE FROM ${t}_in;
	                RAISE EXCEPTION 'undo';
	              EXCEPTION WHEN raise_exception THEN NULL;
	              END;
	            END IF;
	            RETURN true;
	          END \$\$;" >/dev/null
	psgot="$(q "DELETE FROM $t WHERE id <= 300 AND ${t}_f(id)" >/dev/null; q "SELECT count(*) || ' ' || min(id) || ' in=' || (SELECT count(*) FROM ${t}_in) FROM $t")"
	case $am in
	heap) check "heap control: a DELETE over partitions keeps every mark when a block inside it fills the mark table and fails" \
		"${psgot:-nothing}" "100 301 in=100" ;;
	*) check "a DELETE over partitions keeps every mark when a block inside it fills the mark table and fails" \
		"${psgot:-nothing}" "100 301 in=100" ;;
	esac
done

# partheld: the block commits instead. Its flush wrote the marks of the statement around it, which
# stayed buffered until the commit, and their places must go when the buffer does (#2626 review).
# Else they are held to the end of the transaction, and every later write flushes row by row.
# The block runs at the first row of the third partition: a later flush of the second's marks
# would free them, and none comes. ph_ran tells that the block ran.
partheld() { # inner statement -> places in use after the DELETE, before its commit, then the rows
	parts_fresh ph_p pgcolumnar
	psql_run "DROP TABLE IF EXISTS ph_in, ph_ran; CREATE TABLE ph_in (id int, v int) USING pgcolumnar;
	          INSERT INTO ph_in SELECT g, 0 FROM generate_series(1, 100) g; CREATE TABLE ph_ran (i int);
	          CREATE OR REPLACE FUNCTION ph_f(i int) RETURNS bool LANGUAGE plpgsql AS \$\$
	          BEGIN
	            IF i = 201 THEN
	              BEGIN
	                $1;
	                INSERT INTO ph_ran VALUES (i);
	              EXCEPTION WHEN division_by_zero THEN NULL;
	              END;
	            END IF;
	            RETURN true;
	          END \$\$;" >/dev/null
	q "BEGIN; DELETE FROM ph_p WHERE id <= 300 AND ph_f(id);
	   SELECT 'in use=' || entries_in_use || ' ran=' || (SELECT count(*) FROM ph_ran) || ' left='
	          || (SELECT count(*) || ' ' || min(id) FROM ph_p) FROM pgcolumnar.row_lock_mark_usage();
	   COMMIT;" | grep '^in use='
}
check "a DELETE over partitions holds no place in the mark table once it ends, when a block inside it filled the table and committed" \
	"$(partheld "DELETE FROM ph_in")" "in use=0 ran=1 left=100 301"
check "a DELETE over partitions holds no place in the mark table once it ends, when a block inside it read the partitions and committed" \
	"$(partheld "PERFORM count(*) FROM ph_p")" "in use=0 ran=1 left=100 301"

# reclaim: W1 updates 10 rows in a sleeping statement and is terminated; then W2
# updates 10 rows in one. W1's entries must be gone, not overflowed. A terminated
# backend runs its abort, so this pins the abort's cleanup, not a sweep: a backend
# killed outright restarts the server, which resets the table anyway.
t=rc_p
fresh "$t" pgcolumnar
OV0="$(q "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()")"
bgw r1 "BEGIN; $(printf "$SLEEPUP" "$t" 1 10 30) ROLLBACK;"
asleep r1 >/dev/null
q "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_r1'" >/dev/null
wait "${BGW[r1]}"
r1used="$(q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")"
bgw r2 "BEGIN; $(printf "$SLEEPUP" "$t" 1001 1010 3) ROLLBACK;"
asleep r2 >/dev/null
r2used="$(q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")"
wait "${BGW[r2]}"
OV1="$(q "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()")"
check "a writer terminated mid-statement leaves no lasting entries: the next writer's 10 marks fit with no overflow flush" \
	"in use=${r2used:-none} overflows=$(( ${OV1:-0} - ${OV0:-0} ))$([ -z "$OV1" ] && echo ' (no usage function)')" "in use=10 overflows=0"
# The next writer's sweep would clear the dead writer's entries anyway, so the
# check above passes without the abort's cleanup. Read the table before it runs.
check "a writer terminated mid-statement leaves no entries: none is in use once it has gone" \
	"${r1used:-none}" "0"

# C: a statement's marks leave the table once its flush writes them to the
# catalog, while the transaction stays open. NOWAIT still finds them there.
t=sf_p
fresh "$t" pgcolumnar
bgw sf "BEGIN; UPDATE $t SET v = 5 WHERE id BETWEEN 1 AND 5; SELECT pg_sleep(3); ROLLBACK;"
asleep sf >/dev/null
sfused="$(q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")"
sfnw="$(q_state "SELECT v FROM $t WHERE id = 1 FOR SHARE NOWAIT")"
wait "${BGW[sf]}"
check "a finished statement's marks leave the table in its open transaction, and NOWAIT still finds the row taken (55P03)" \
	"in use=${sfused:-none} nowait=$sfnw" "in use=0 nowait=55P03"

# ---- P, more: a key-share inside a running statement; a snapshot older than the commit;
# a rolled-back block of a running statement ---------------------------------------------
# keyshare AM: W updates rows 1..100 (not the key) in a sleeping statement, then
# rolls back. A inserts a child of row 1 meanwhile: KEY SHARE does not conflict with
# a non-key UPDATE, so A does not wait. -> "<a's wait>|<a's outcome>|<orphans>"
keyshare() {
	local am="$1" t w out
	t="ks${N}_${am:0:1}"
	fresh "$t" "$am" fk
	send a "ROLLBACK;"; sess_sync a "ksp$N" >/dev/null
	bgw "k$N" "BEGIN; $(printf "$SLEEPUP" "$t" 1 100 4) ROLLBACK;"
	[ "$(asleep "k$N")" = yes ] || { wait "${BGW[k$N]}"; echo "the writer never slept: $(head -1 "$W/bg_k$N.out")"; return; }
	send a "\\echo <<ka$N>>"
	send a "INSERT INTO ${t}_c VALUES (1);"
	send a "\\echo <<kad$N>>"
	w="$(observe a "kad$N")"
	wait "${BGW[k$N]}"
	[ "$(sess_sync a "kae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "ka$N")"
	echo "$w|${out%%$'\n'*}|$(q "SELECT count(*) FROM ${t}_c c LEFT JOIN $t p ON p.id = c.pid WHERE p.id IS NULL") orphans"
}
both1 "a FOR KEY SHARE (an FK insert) does not wait for a running statement that updated the row's non-key column, and leaves no orphan" \
	"none|ok|0 orphans" keyshare

# dirty AM: B updates row 1 to 5 and commits 0.7 s later. A, at READ COMMITTED,
# starts FOR UPDATE of row 1 meanwhile, and its filter sleeps 2 s, so its snapshot
# predates B's commit. Heap follows the update and returns 5, and so does pgcolumnar
# since #2425 (before, 40001, #683); reading the old version would return 0.
dirty() {
	local am="$1" t out
	t="dr${N}_${am:0:1}"
	fresh "$t" "$am"
	bgw "d$N" "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SELECT pg_sleep(0.7); COMMIT;"
	[ "$(asleep "d$N")" = yes ] || { wait "${BGW[d$N]}"; echo "the writer never slept: $(head -1 "$W/bg_d$N.out")"; return; }
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate \
		-c "SELECT v FROM $t WHERE id = 1 AND (SELECT pg_sleep(2)) IS NOT NULL FOR UPDATE" 2>&1)"
	wait "${BGW[d$N]}"
	if grep -q '^ERROR' <<<"$out"; then sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1
	else echo "ok:$(tail -1 <<<"$out")"; fi
}
N=$((N + 1)); check "heap control: a READ COMMITTED FOR UPDATE whose snapshot predates the writer's commit returns the new row, as on heap" \
	"$(dirty heap)" "ok:5"
N=$((N + 1)); check "a READ COMMITTED FOR UPDATE whose snapshot predates the writer's commit returns the new row, as on heap" \
	"$(dirty pgcolumnar)" "ok:5"

# subrb AM: one statement's nested UPDATE of row 1 fails itself (division by zero in
# its RETURNING), so it never reaches its ExecutorEnd and its mark is never flushed
# to the catalog. Its subtransaction rolls back, and the statement sleeps 3 s. The
# mark in the table names the aborted subtransaction, so FOR SHARE NOWAIT on row 1
# during the sleep succeeds. A table entry that stored the top-level xid would give
# 55P03.
subrb() {
	local am="$1" t r
	t="sb${N}_${am:0:1}"
	fresh "$t" "$am"
	bgw "u$N" "DO \$\$ DECLARE x int; BEGIN BEGIN UPDATE $t SET v = 5 WHERE id = 1 RETURNING 1 / (v - v) INTO x; EXCEPTION WHEN division_by_zero THEN NULL; END; PERFORM pg_sleep(3); END \$\$;"
	[ "$(asleep "u$N")" = yes ] || { wait "${BGW[u$N]}"; echo "the statement never slept: $(head -1 "$W/bg_u$N.out")"; return; }
	r="$(q_state "SELECT v FROM $t WHERE id = 1 FOR SHARE NOWAIT")"
	[ "$am" = pgcolumnar ] && q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()" > "$W/sb_used" 2>/dev/null
	wait "${BGW[u$N]}"
	echo "$r"
}
both1 "a row updated by a failed statement in a rolled-back block of a still-running statement is not locked: FOR SHARE NOWAIT succeeds" \
	"ok" subrb
# The reader ignores an entry whose subtransaction aborted, so the NOWAIT above
# passes whether or not the abort removed it. The table's use says which.
check "the rolled-back block's mark leaves the table: no entry is in use while the statement sleeps" \
	"$(cat "$W/sb_used" 2>/dev/null || echo 'not measured')" "0"

# #2095 review, finding 1: on a table with no unique index, B reaches row 1 while A's
# statement that updated it still runs. B's rollback must not take A's mark with it.
# -> "B:<B's UPDATE>|L:<L's FOR UPDATE>|<row 1>"
takeover() {
	local am="$1" t b l
	t="to${N}_${am:0:1}"
	fresh "$t" "$am" nokey
	bgw "a$N" "BEGIN; $(printf "$SLEEPUP" "$t" 1 1 7) COMMIT;"
	[ "$(asleep "a$N")" = yes ] || { wait "${BGW[a$N]}"; echo "the writer never slept: $(head -1 "$W/bg_a$N.out")"; return; }
	b="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; UPDATE $t SET v = 2 WHERE id = 1; ROLLBACK;")"
	[ "$am" = pgcolumnar ] && q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()" > "$W/to_used" 2>/dev/null
	l="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; SELECT v FROM $t WHERE id = 1 FOR UPDATE; ROLLBACK;")"
	wait "${BGW[a$N]}"
	echo "B:$b|L:$l|$(q "SELECT count(*) || ':' || coalesce(min(v), -1) FROM $t WHERE id = 1")"
}
both1 "on a table with no unique index, a second writer of a row a running statement updated waits, and after it rolls back FOR UPDATE still waits" \
	"B:55P03|L:55P03|1:5" takeover
check "the running statement's mark stays in the table after another writer of its row rolls back" \
	"$(cat "$W/to_used" 2>/dev/null || echo 'not measured')" "1"

# #2095 step 6, from index_only: b's DELETE of row 1 is flushed and still open, so its
# mark is in the catalog, not the shared table. a's DELETE of rows 1 and 2 must wait for
# b at row 1, before it marks row 2, as heap waits on the row's xmax. Then b deletes
# row 2 without waiting. A writer that read only the shared table marked row 2 first:
# b then waited for a's mark of row 2, and a's flush waited for b's group lock (40P01).
# -> "wait:<a's wait event>|a:<rows a deleted or its SQLSTATE>|b:<b's second DELETE>|<rows 1 and 2 left>"
flushwait() {
	local am="$1" t w i ao bo
	t="fw${N}_${am:0:1}"
	fresh "$t" "$am"
	send b "BEGIN; DELETE FROM $t WHERE id = 1;"
	sess_sync b "fwb$N" >/dev/null
	bgw "fw$N" "SET lock_timeout = '20s'; WITH d AS (DELETE FROM $t WHERE id IN (1, 2) RETURNING 1) SELECT count(*) FROM d;"
	w="a never waited"
	for i in $(seq 1 200); do
		if [ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rl_fw$N' AND wait_event_type = 'Lock'")" = 1 ]; then
			w="$(q "SELECT wait_event FROM pg_stat_activity WHERE application_name = 'rl_fw$N'")"
			break
		fi
		sleep 0.05
	done
	send b "\\echo <<fwc$N>>"
	send b "DELETE FROM $t WHERE id = 2;"
	bo="$( [ "$(sess_sync b "fwd$N")" = yes ] && since b "fwc$N" || echo "b never finished")"
	send b "COMMIT;"
	sess_sync b "fwe$N" >/dev/null
	wait "${BGW[fw$N]}"
	if grep -q '^ERROR' "$W/bg_fw$N.out"; then
		ao="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' "$W/bg_fw$N.out" | head -1)"
	else
		ao="$(grep -v '^SET$' "$W/bg_fw$N.out" | tail -1)"
	fi
	echo "wait:$w|a:$ao|b:$bo|$(q "SELECT count(*) FROM $t WHERE id IN (1, 2)")"
}
N=$((N + 1)); check "heap control: a DELETE of two rows waits at the first for an open DELETE whose mark is flushed, before it marks the second" \
	"$(flushwait heap)" "wait:transactionid|a:0|b:ok|0"
N=$((N + 1)); check "a DELETE of two rows waits at the first for an open DELETE whose mark is flushed, before it marks the second" \
	"$(flushwait pgcolumnar)" "wait:transactionid|a:0|b:ok|0"

# The same wait when the writer has already written the group in this statement. a marks
# row 1 and pauses in a gate before row 2. b then deletes row 2, and its statement's flush
# writes the mark to the catalog. a resumes and must wait for b at row 2. A writer that
# kept its first finding for the group (no open flushed mark there) marked row 2 and
# waited at its own flush instead, for b's group lock: wait:advisory. c holds the gate.
# The gate is a plain function call in the qual: a PL/pgSQL gate runs a nested
# statement, which flushes a's mark of row 1 and waits for b's group lock there.
# -> "wait:<a's wait after the gate>|a:<rows a deleted or its SQLSTATE>|<rows 1 and 2 left>"
flushwait2() {
	local am="$1" t w i ao
	t="fx${N}_${am:0:1}"
	fresh "$t" "$am"
	send c "SELECT pg_advisory_lock(2095606);"
	sess_sync c "fxc$N" >/dev/null
	bgw "fx$N" "SET lock_timeout = '20s'; WITH d AS (DELETE FROM $t WHERE id IN (1, 2) AND (id <> 2 OR pg_advisory_xact_lock(2095606)::text = '') RETURNING 1) SELECT count(*) FROM d;"
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rl_fx$N' AND NOT l.granted AND l.locktype = 'advisory' AND l.objid = 2095606")" = 1 ] && break
		sleep 0.05
	done
	send b "BEGIN; DELETE FROM $t WHERE id = 2;"
	sess_sync b "fxb$N" >/dev/null
	send c "SELECT pg_advisory_unlock(2095606);"
	sess_sync c "fxd$N" >/dev/null
	w="a never waited after the gate"
	for i in $(seq 1 200); do
		w="$(q "SELECT l.locktype FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rl_fx$N' AND NOT l.granted AND NOT (l.locktype = 'advisory' AND l.objid = 2095606)")"
		[ -n "$w" ] && break
		w="a never waited after the gate"
		sleep 0.05
	done
	send b "COMMIT;"
	sess_sync b "fxe$N" >/dev/null
	wait "${BGW[fx$N]}"
	if grep -q '^ERROR' "$W/bg_fx$N.out"; then
		ao="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' "$W/bg_fx$N.out" | head -1)"
	else
		ao="$(grep -v '^SET$' "$W/bg_fx$N.out" | tail -1)"
	fi
	echo "wait:$w|a:$ao|$(q "SELECT count(*) FROM $t WHERE id IN (1, 2)")"
}
N=$((N + 1)); check "heap control: a DELETE that marked row 1 and paused waits at row 2 for an open DELETE whose mark was flushed meanwhile" \
	"$(flushwait2 heap)" "wait:transactionid|a:1|0"
N=$((N + 1)); check "a DELETE that marked row 1 and paused waits at row 2 for an open DELETE whose mark was flushed meanwhile" \
	"$(flushwait2 pgcolumnar)" "wait:transactionid|a:1|0"

# #2095 review, finding 3: the writer publishes its mark before it tests the row's
# lockers (section 5). W pauses at the 'test' hold, after its publish and before its
# test of b's FOR SHARE, and its mark is in use there. Refused by b's lock, it takes
# the mark back and waits holding none (#2471 review, B3), as heap's writer sets no
# xmax before a locker ends. The hold also pauses W in its unique serialization, before
# the publish. pubfirst HOLD -> entries in use once W has one in use (HOLD on) or waits
# for b on a lock
pubfirst() {
	local t i used hold="$1" pre=""
	t="pf${N}"
	fresh "$t" pgcolumnar
	[ "$hold" = on ] && pre="SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'test'; "
	send b "BEGIN; SELECT v FROM $t WHERE id = 1 FOR SHARE;"
	sess_sync b "pfb$N" >/dev/null
	bgw "pw$N" "${pre}UPDATE $t SET v = 5 WHERE id = 1;"
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity s WHERE s.application_name = 'rl_pw$N'
		        AND (('$hold' = 'on' AND (SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()) > 0)
		             OR EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = s.pid AND NOT l.granted))")" -gt 0 ] && break
		sleep 0.05
	done
	used="$(q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")"
	send b "ROLLBACK;"
	sess_sync b "pfe$N" >/dev/null
	wait "${BGW[pw$N]}"
	echo "$used"
}
N=$((N + 1)); check "a writer about to test a FOR SHARE holder's lock has published its mark first: one entry is in use at its test" "$(pubfirst on)" "1"
N=$((N + 1)); check "a writer waiting for a FOR SHARE holder has taken its mark back: no entry is in use while it waits" "$(pubfirst off)" "0"

# #2095 review, finding 4: past the budget the gate alone guards the escalated rows,
# so a DELETE tests it in AccessExclusive, which an escalated FOR KEY SHARE blocks.
escks() {
	local am="$1" t r
	t="ek${N}_${am:0:1}"
	fresh "$t" "$am"
	send b "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id <= 1500 FOR KEY SHARE) s;"
	sess_sync b "ekb$N" >/dev/null
	r="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 1400; ROLLBACK;")"
	send b "ROLLBACK;"
	sess_sync b "eke$N" >/dev/null
	echo "$r"
}
both1 "past the budget, a DELETE of a row an escalated FOR KEY SHARE holds waits for it, and gets 55P03 at its lock timeout" \
	"55P03" escks

# ---- R1, R2: past the budget ------------------------------------------------------------
both "a non-key UPDATE of a parent row does not wait while 5000 FK child inserts are open" \
	"none|ok|1:5" "none|ok|1:5" fk "INSERT INTO %s_c SELECT g % 3000 + 1 FROM generate_series(1, 5000) g;" ROLLBACK "$U1"
# R1's counterpart: an escalated KEY SHARE must still block what heap's KEY SHARE
# blocks. B inserts 3000 children referencing parents 1..1500, past the budget,
# and commits. A's DELETE or key UPDATE of parent 1400 waits, then fails or wins as
# on heap. A DELETE of parent 2500, which no child references, does not wait on
# heap; the design documents a false wait there.
R1B="INSERT INTO %s_c SELECT g % 1500 + 1 FROM generate_series(1, 3000) g;"
ROW1400="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 1400"
ROW2500="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 2500"
both "past the budget, a DELETE of a parent its children reference waits, then fails (23503)" \
	"waits|23503|1:0" "waits|23503|1:0" fk "$R1B" COMMIT "DELETE FROM %s WHERE id = 1400;" "" "" "$ROW1400"
both "past the budget, a key UPDATE of a parent its children reference waits, then fails (23503)" \
	"waits|23503|1:0" "waits|23503|1:0" fk "$R1B" COMMIT "UPDATE %s SET id = 9400 WHERE id = 1400;" "" "" "$ROW1400"
# The same key UPDATE, with B rolled back: the lock must not outlive its locker, so
# the UPDATE waits for B and then goes through, as on heap.
both "past the budget, a key UPDATE of a referenced parent waits for the children's insert, and goes through once it rolls back" \
	"waits|ok|0:-1" "waits|ok|0:-1" fk "$R1B" ROLLBACK "UPDATE %s SET id = 9400 WHERE id = 1400;" "" "" "$ROW1400"
both "documented: past the budget, a DELETE of a parent no child references waits on pgcolumnar; heap does not wait" \
	"none|ok|0:-1" "waits|ok|0:-1" fk "$R1B" COMMIT "DELETE FROM %s WHERE id = 2500;" "" "" "$ROW2500"
# R2's writer side: B holds FOR UPDATE on rows 1..1500, past the budget, so rows
# past the first 1024 are guarded only by B's gate. A's plain UPDATE of row 1400
# must wait for B, as on heap. A writer that tested only the row's tag would pass:
# the escalator took that tag and released it at once (section 4).
R2W="SELECT count(*) FROM (SELECT id FROM %s WHERE id <= 1500 ORDER BY id FOR UPDATE) s;"
both "past the budget, an UPDATE of a row an escalated FOR UPDATE holds waits for it" \
	"waits|ok|1:5" "waits|ok|1:5" "" "$R2W" COMMIT "UPDATE %s SET v = 5 WHERE id = 1400;" "" "" "$ROW1400"

# R3's storage pin: B holds FOR UPDATE on rows 1..1500, 1490 once 10 are deleted,
# past the budget. A rewrite of
# the table must not move them: compact_rewrite skips the storage and rewrites
# nothing. Rows 1..10 and 2001..2010 are deleted first, so there is work it skips.
# Heap's control, rl_rewrite's UPDATE, waits for B until its 10 s timeout.
ESCB="SELECT count(*) FROM (SELECT 1 FROM %s WHERE id <= 1500 FOR UPDATE) s;"
esc_rw() {
	local am="$1" t out
	t="er${N}_${am:0:1}"
	fresh "$t" "$am"
	psql_run "DELETE FROM $t WHERE id BETWEEN 1 AND 10 OR id BETWEEN 2001 AND 2010;" >/dev/null
	send b "ROLLBACK;"; send b "\\echo <<erb$N>>"
	send b "BEGIN; ${ESCB//%s/$t}"
	sess_sync b "erd$N" >/dev/null
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX \
		-v VERBOSITY=sqlstate -c "SET statement_timeout = '10s'" -c "SELECT rl_rewrite('$t')" 2>&1 | tail -1)"
	out="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p;/^[0-9]*$/p' <<<"$out" | head -1)"
	send b "ROLLBACK;"
	sess_sync b "ere$N" >/dev/null
	echo "${out:-no result}|$(since b "erb$N")"
}
N=$((N + 1)); check "heap control: while an escalated locker holds 1490 rows, a rewrite of its table waits for it" \
	"$(esc_rw heap)" "57014|ok:1490"
N=$((N + 1)); check "while an escalated locker holds 1490 rows, compact_rewrite skips its storage and rewrites no row group" \
	"$(esc_rw pgcolumnar)" "0|ok:1490"

# ---- R3: 64 partitions of 20 row groups ---------------------------------------------------
# wide AM -> "<rows locked> <lock-table entries the session held>"
wide() {
	local am="$1" t="wide_${1:0:1}" i
	psql_run "DROP TABLE IF EXISTS $t CASCADE; CREATE TABLE $t (id int, v int) PARTITION BY RANGE (id);" >/dev/null
	for i in $(seq 0 63); do
		psql_run "CREATE TABLE ${t}_$i PARTITION OF $t FOR VALUES FROM ($((i * 20000))) TO ($(((i + 1) * 20000))) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && psql_run "SELECT pgcolumnar.set_options('${t}_$i', stripe_row_limit => 1000);" >/dev/null
	done
	psql_run "INSERT INTO $t SELECT g, 0 FROM generate_series(0, 1279999) g;" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate \
		-c "BEGIN; SELECT count(*) || ' ' || (SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid()) FROM (SELECT 1 FROM $t FOR UPDATE) s; ROLLBACK;" 2>&1 |
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p;/^[0-9]/p' | head -1
}
wide_check() { local r; r="$(wide "$1")"; case "$r" in "1280000 "*) [ "${r#* }" -le 1500 ] && echo "1280000 within 1500" || echo "$r" ;; *) echo "${r:-no result}" ;; esac; }
both1 "FOR UPDATE of every row of 64 partitions of 20 row groups holds at most 1500 lock-table entries" \
	"1280000 within 1500" wide_check

# ---- multi-session steps -----------------------------------------------------------------
# steps AM STEP...: STEP is S:SQL, run on session S in order and waited for; S&:SQL is
# sent without waiting, for a statement that blocks. %s is the table. Then every session
# commits. -> "a=<outcome> b=<outcome> c=<outcome>", each the first SQLSTATE or ok
steps() {
	local am="$1" t s sql st r=""
	shift
	t="st${N}_${am:0:1}"
	fresh "$t" "$am"
	for s in a b c; do send "$s" "ROLLBACK;"; send "$s" "\\echo <<s$N$s>>"; send "$s" "BEGIN;"; done
	for st in "$@"; do
		s="${st%%:*}" sql="${st#*:}"
		if [ "${s: -1}" = "&" ]; then
			s="${s%&}"
			send "$s" "${sql//%s/$t}"
			send "$s" "\\echo <<sb$N$s>>"
			[ "$(observe "$s" "sb$N$s")" = waits ] || r="$r$s did not wait;"
		else
			send "$s" "${sql//%s/$t}"
			sess_sync "$s" "sd$N$s$RANDOM" >/dev/null
		fi
	done
	for s in a b c; do send "$s" "COMMIT;"; done
	for s in a b c; do [ "$(sess_sync "$s" "se$N$s")" = yes ] || r="$r$s never finished;"; done
	for s in a b c; do st="$(since "$s" "s$N$s")"; st="${st%%$'\n'*}"; r="$r $s=${st%%:*}"; done
	echo "${r# }"
}
# dl RESULT -> "deadlock: one session" when exactly one session got 40P01, else the
# result. The victim depends on timing: the first waiter checks once, at its
# deadlock_timeout, and a cycle that closes after that cancels the session that
# closed it. So only the count is pinned.
dl() {
	local n
	n="$(grep -o '[abc]=40P01' <<<"$1" | wc -l)"
	case "$n" in 0) echo "$1" ;; 1) echo "deadlock: one session" ;; *) echo "deadlock: $n sessions" ;; esac
}
stepsdl() { dl "$(steps "$@")"; }
N=$((N + 1)); check "heap control: while one locker waits for a busy row, FOR NO KEY UPDATE of another row does not wait" \
	"$(steps heap "b:$LK FOR UPDATE;" "c&:$LK FOR NO KEY UPDATE;" "a:SELECT v FROM %s WHERE id = 500 FOR NO KEY UPDATE;")" "a=ok b=ok c=ok"
N=$((N + 1)); check "while one locker waits for a busy row, FOR NO KEY UPDATE of another row does not wait" \
	"$(steps pgcolumnar "b:$LK FOR UPDATE;" "c&:$LK FOR NO KEY UPDATE;" "a:SELECT v FROM %s WHERE id = 500 FOR NO KEY UPDATE;")" "a=ok b=ok c=ok"
N=$((N + 1)); check "heap control: while a locker waits for its row, the holder locks another row without a deadlock" \
	"$(stepsdl heap "b:$LK FOR UPDATE;" "c&:$LK FOR UPDATE;" "b:SELECT v FROM %s WHERE id = 500 FOR UPDATE;")" "a=ok b=ok c=ok"
N=$((N + 1)); check "while a locker waits for its row, the holder locks another row without a deadlock" \
	"$(stepsdl pgcolumnar "b:$LK FOR UPDATE;" "c&:$LK FOR UPDATE;" "b:SELECT v FROM %s WHERE id = 500 FOR UPDATE;")" "a=ok b=ok c=ok"
R4S=("a:$U1" "b:SELECT v FROM %s WHERE id = 2 FOR UPDATE;" "a&:SELECT v FROM %s WHERE id = 2 FOR UPDATE;" "b:UPDATE %s SET v = 5 WHERE id = 3;")
N=$((N + 1)); check "heap control: documented: A updates row 1, B locks row 2, A waits for row 2, B updates row 3 of the same group: no deadlock on heap, 40P01 here" \
	"$(stepsdl heap "${R4S[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "documented: A updates row 1, B locks row 2, A waits for row 2, B updates row 3 of the same group: no deadlock on heap, 40P01 here" \
	"$(stepsdl pgcolumnar "${R4S[@]}")" "deadlock: one session"
UPS=("b:UPDATE %s SET v = 5 WHERE id = 2;" "a:$LK FOR SHARE;" "b&:$U1" "a:UPDATE %s SET v = 6 WHERE id = 1;")
N=$((N + 1)); check "heap control: documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here" \
	"$(stepsdl heap "${UPS[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here" \
	"$(stepsdl pgcolumnar "${UPS[@]}")" "deadlock: one session"
ESC=("b:SELECT v FROM %s WHERE id = 3000 FOR UPDATE;" "c&:SELECT count(*) FROM (SELECT 1 FROM %s WHERE id >= 1500 FOR UPDATE) s;" "b:$LK FOR UPDATE;")
N=$((N + 1)); check "heap control: documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here" \
	"$(stepsdl heap "${ESC[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here" \
	"$(stepsdl pgcolumnar "${ESC[@]}")" "deadlock: one session"
# #2095 review, finding 7: E escalates its FOR KEY SHARE (rows 1501..3000), so it holds
# the gate. W's DELETE of row 1 publishes its mark and is refused at the gate. E then
# asks for row 1 and waited on W's mark: 40P01. Refused, W now takes its mark back and
# waits holding none (#2471 review, B3), so E locks row 1 and both commit, as on heap.
# Heap's W never waits, so its control lets E wait instead.
ESCK="SELECT count(*) FROM (SELECT 1 FROM %s WHERE id >= 1501 FOR KEY SHARE) s;"
N=$((N + 1)); check "heap control: a writer refused at an escalated FOR KEY SHARE's gate takes its mark back, so the escalator then locks the writer's row without a deadlock" \
	"$(stepsdl heap "b:$ESCK" "c:DELETE FROM %s WHERE id = 1;" "b&:SELECT v FROM %s WHERE id = 1 FOR KEY SHARE;")" "a=ok b=ok c=ok"
N=$((N + 1)); check "a writer refused at an escalated FOR KEY SHARE's gate takes its mark back, so the escalator then locks the writer's row without a deadlock" \
	"$(stepsdl pgcolumnar "b:$ESCK" "c&:DELETE FROM %s WHERE id = 1;" "b:SELECT v FROM %s WHERE id = 1 FOR KEY SHARE;")" "a=ok b=ok c=ok"
# #2095 review, finding 5: the carried-record cache. A's first DELETE caches "no records"
# for the table. B takes FOR KEY SHARE on row 5, and C's non-key UPDATE of row 5 commits,
# carrying B to the new version. A's next DELETE, in the same transaction but a new
# snapshot, must see that record and wait for B. A cache that ignored the snapshot would not.
KC=("a:DELETE FROM %s WHERE id = 3000;" "b:SELECT v FROM %s WHERE id = 5 FOR KEY SHARE;" "c:UPDATE %s SET v = 7 WHERE id = 5; COMMIT; BEGIN;" "a&:DELETE FROM %s WHERE id = 5;")
N=$((N + 1)); check "heap control: a DELETE in a transaction that already wrote the table waits for a FOR KEY SHARE that an UPDATE committed in between carried to the row" "$(steps heap "${KC[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "a DELETE in a transaction that already wrote the table waits for a FOR KEY SHARE that an UPDATE committed in between carried to the row" "$(steps pgcolumnar "${KC[@]}")" "a=ok b=ok c=ok"
# #2095 step 4 review, finding 1: L's FOR KEY SHARE on row 5 is prepared, and its backend
# leaves. W's non-key UPDATE of row 5 commits, so the capture must record the prepared xid.
# -> "D:<D's DELETE>|<row 5's count>"
k1prep() {
	local am="$1" t d
	t="kp${N}_${am:0:1}"
	fresh "$t" "$am"
	q "BEGIN; SELECT v FROM $t WHERE id = 5 FOR KEY SHARE; PREPARE TRANSACTION 'rl_kp_$am';" >/dev/null 2>&1
	q "UPDATE $t SET v = 7 WHERE id = 5;" >/dev/null 2>&1
	d="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 5; ROLLBACK;")"
	q "ROLLBACK PREPARED 'rl_kp_$am';" >/dev/null 2>&1
	echo "D:$d|$(q "SELECT count(*) FROM $t WHERE id = 5")"
}
both1 "a DELETE waits for a prepared FOR KEY SHARE that a committed non-key UPDATE carried to the row, and gets 55P03 at its lock timeout" "D:55P03|1" k1prep
# finding 2: the follow stops at a version the open writer deleted or key-updated, so it
# must wait for that writer, as heap_lock_updated_tuple does.
DFOL=("b:UPDATE %s SET v = 5 WHERE id = 1;" "b:DELETE FROM %s WHERE id = 1;" "c&:SELECT v FROM %s WHERE id = 1 FOR KEY SHARE;")
N=$((N + 1)); check "heap control: FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then deleted it, and returns no row once it commits" "$(steps heap "${DFOL[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then deleted it, and returns no row once it commits" "$(steps pgcolumnar "${DFOL[@]}")" "a=ok b=ok c=ok"
KFOL=("b:UPDATE %s SET v = 5 WHERE id = 1;" "b:UPDATE %s SET id = 9001 WHERE id = 1;" "c&:SELECT v FROM %s WHERE id = 1 FOR KEY SHARE;")
N=$((N + 1)); check "heap control: FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then changed its key, and returns no row once it commits" "$(steps heap "${KFOL[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "FOR KEY SHARE waits for an open transaction that updated the row's non-key column and then changed its key, and returns no row once it commits" "$(steps pgcolumnar "${KFOL[@]}")" "a=ok b=ok c=ok"
# #2095 step 4 review, finding 4: arms for the mutants CAPNOSUB, FWDANY and CACHENOCURCID
CAPSUB=("a:SAVEPOINT s; SELECT v FROM %s WHERE id = 5 FOR KEY SHARE;" "b:UPDATE %s SET v = 7 WHERE id = 5; COMMIT; BEGIN;" "c&:DELETE FROM %s WHERE id = 5;")
N=$((N + 1)); check "heap control: a DELETE waits for a FOR KEY SHARE taken inside a savepoint that stays open, after a committed non-key UPDATE carried it to the row" "$(steps heap "${CAPSUB[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "a DELETE waits for a FOR KEY SHARE taken inside a savepoint that stays open, after a committed non-key UPDATE carried it to the row" "$(steps pgcolumnar "${CAPSUB[@]}")" "a=ok b=ok c=ok"
FWDANY=("b:UPDATE %s SET v = 5 WHERE id = 1; SAVEPOINT s; UPDATE %s SET v = 6 WHERE id = 1; ROLLBACK TO s; UPDATE %s SET v = 7 WHERE id = 1;" "a:SELECT v FROM %s WHERE id = 1 FOR KEY SHARE;" "b:COMMIT; BEGIN;" "c&:DELETE FROM %s WHERE id = 1;")
N=$((N + 1)); check "heap control: a DELETE waits for a FOR KEY SHARE taken after a writer updated the row, rolled a second update back to a savepoint and updated it again, then committed" "$(steps heap "${FWDANY[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "a DELETE waits for a FOR KEY SHARE taken after a writer updated the row, rolled a second update back to a savepoint and updated it again, then committed" "$(steps pgcolumnar "${FWDANY[@]}")" "a=ok b=ok c=ok"
CURCID=("a:SELECT v FROM %s WHERE id = 5 FOR KEY SHARE;" "b:DELETE FROM %s WHERE id = 3000; UPDATE %s SET v = 7 WHERE id = 5;" "b&:DELETE FROM %s WHERE id = 5;")
N=$((N + 1)); check "heap control: a transaction that deleted another row, then updated a held row's non-key column, waits for the FOR KEY SHARE when it deletes its own new version" "$(steps heap "${CURCID[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "a transaction that deleted another row, then updated a held row's non-key column, waits for the FOR KEY SHARE when it deletes its own new version" "$(steps pgcolumnar "${CURCID[@]}")" "a=ok b=ok c=ok"
# finding 4, PTRAFTERCAP: W's non-key UPDATE pauses for pgcolumnar.row_lock_hold_ms after
# its capture read row 5's holders. L locks row 5 in that pause, so only the forward
# pointer, set before the capture, leads it to the new version. -> "D:<D's DELETE>"
ptrcap() {
	local am="$1" t d
	t="pc${N}_${am:0:1}"
	fresh "$t" "$am" nokey
	bgw "pc$N" "SET pgcolumnar.row_lock_hold_ms = 3000; UPDATE $t SET v = 7 WHERE id = 5;"
	sleep 1
	send a "BEGIN; SELECT v FROM $t WHERE id = 5 FOR KEY SHARE;"
	sess_sync a "pca$N" >/dev/null
	wait "${BGW[pc$N]}"
	d="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 5; ROLLBACK;")"
	send a "ROLLBACK;"
	sess_sync a "pcb$N" >/dev/null
	echo "D:$d"
}
both1 "a FOR KEY SHARE taken while a non-key UPDATE pauses after its capture follows the forward pointer, so a later DELETE waits for it and gets 55P03 at its lock timeout" "D:55P03" ptrcap
# #2545: L's FOR UPDATE takes row 1's tag while W's non-key UPDATE is between its tag
# test and its read of the tag's holders for the carried record. W's hold point
# (pgcolumnar.row_lock_count_hold) is 'pointer', before the capture, or 'capture', at
# its first read and between its reads; 'locker' pauses L after its tag. W commits,
# then D locks the new version FOR UPDATE and deletes it, and L follows to it. On heap,
# rl_pause() in L's WHERE waits for c's advisory lock 4545 until D holds the new
# version. Heap carries no FOR UPDATE to a new version, so D does not wait for L, and L
# finds the row gone. Captured, L was a carried holder: D waited for L while L waited
# for D's tag, and one got 40P01. With 'capture', L gives its tag back between W's two
# reads, so only the second read shows it gone. c holds FOR KEY SHARE on row 500, so a
# row lock of the table is held when W publishes and W reads the holders at all.
# -> "D:<D's DELETE>|L:<L's FOR UPDATE>|<row 1's count>"
held() {	# held NAME: yes once rl_NAME pauses at a pgcolumnar hold point, else timeout
	local i
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rl_$1' AND wait_event_type = 'Extension'")" = 1 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}
# transient AM WHOLD WMS LMS: W pauses WMS ms at WHOLD, L LMS ms at 'locker'
transient() {
	local am="$1" whold="$2" wms="$3" lms="$4" t d l r=""
	local lsql="SELECT count(*) FROM (SELECT v FROM %s WHERE id = 1 AND rl_pause() = 0 FOR UPDATE) s;"
	t="tr${N}_${am:0:1}"
	fresh "$t" "$am" nokey
	psql_run "CREATE OR REPLACE FUNCTION rl_pause() RETURNS int LANGUAGE plpgsql VOLATILE AS
		\$\$ BEGIN PERFORM pg_advisory_lock(4545); PERFORM pg_advisory_unlock(4545); RETURN 0; END \$\$;" >/dev/null
	send a "ROLLBACK;"; send b "ROLLBACK;"; send c "ROLLBACK;"
	send c "BEGIN; SELECT v FROM $t WHERE id = 500 FOR KEY SHARE;"
	[ "$am" = heap ] && send c "SELECT pg_advisory_xact_lock(4545);"
	sess_sync c "trc$N" >/dev/null
	if [ "$am" = heap ]; then
		send a "BEGIN;"
		send a "\\echo <<a$N>>"
		send a "${lsql//%s/$t}"
		send a "\\echo <<ad$N>>"
		[ "$(observe a "ad$N")" = waits ] || r="$r,L did not wait"
		bgw "tr$N" "UPDATE $t SET v = 7 WHERE id = 1;"
	else
		bgw "tr$N" "SET pgcolumnar.row_lock_hold_ms = $wms; SET pgcolumnar.row_lock_count_hold = '$whold'; UPDATE $t SET v = 7 WHERE id = 1;"
		[ "$(held "tr$N")" = yes ] || r="$r,W never paused"
		send a "SET pgcolumnar.row_lock_hold_ms = $lms; SET pgcolumnar.row_lock_count_hold = 'locker'; BEGIN;"
		send a "\\echo <<a$N>>"
		send a "${lsql//%s/$t}"
		send a "\\echo <<ad$N>>"
		[ "$(held a)" = yes ] || r="$r,L never paused"
	fi
	wait "${BGW[tr$N]}"
	grep -q '^ERROR' "$W/bg_tr$N.out" && r="$r,W failed: $(head -1 "$W/bg_tr$N.out")"
	send b "BEGIN; SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	sess_sync b "trb$N" >/dev/null
	[ "$am" = heap ] && { send c "COMMIT;"; sess_sync c "trd$N" >/dev/null; }
	send b "\\echo <<b$N>>"
	send b "WITH d AS (DELETE FROM $t WHERE id = 1 RETURNING 1) SELECT count(*) FROM d;"
	[ "$(sess_sync b "be$N")" = yes ] || r="$r,D never finished"
	d="$(since b "b$N")"
	send b "COMMIT;"
	[ "$(sess_sync a "ae$N")" = yes ] || r="$r,L never finished"
	l="$(since a "a$N")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	send c "COMMIT;"
	sess_sync a "af$N" >/dev/null
	sess_sync b "bf$N" >/dev/null
	sess_sync c "cf$N" >/dev/null
	echo "D:${d%%$'\n'*}|L:${l%%$'\n'*}|$(q "SELECT count(*) FROM $t WHERE id = 1")$r"
}
both1 "a FOR UPDATE that holds the row's tag when a non-key UPDATE captures its holders is not carried to the new version: a DELETE of that version does not wait for it, and neither gets 40P01" "D:ok:1|L:ok:0|0" transient pointer 1000 4000
both1 "a FOR UPDATE that held the row's tag at a non-key UPDATE's first read of its holders and gave it back before the second is not carried: a DELETE of the new version does not wait for it, and neither gets 40P01" "D:ok:1|L:ok:0|0" transient capture 2000 3000
# #2545, the other side: X holds FOR KEY SHARE on row 1 and asks for FOR UPDATE while W's
# non-key UPDATE is paused before its capture, so X also holds the tag in the stronger
# mode, paused by 'locker'. X gives that mode back once it reads W's mark and keeps its
# KEY SHARE, so the capture must still carry X, as heap_update keeps a KEY SHARE locker
# in the new version's xmax. On heap D's DELETE of the new version comes before X's FOR
# UPDATE, so what it waits for is the KEY SHARE. -> "D:<D's DELETE>|X:<X's FOR UPDATE>|<row 1's count>"
mixedcap() {
	local am="$1" t d x r=""
	local xsql="SELECT count(*) FROM (SELECT v FROM %s WHERE id = 1 FOR UPDATE) s;"
	t="mc${N}_${am:0:1}"
	fresh "$t" "$am" nokey
	send a "ROLLBACK;"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "mca$N" >/dev/null
	if [ "$am" = heap ]; then
		bgw "mc$N" "UPDATE $t SET v = 7 WHERE id = 1;"
		wait "${BGW[mc$N]}"
		d="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 1; ROLLBACK;")"
		send a "\\echo <<a$N>>"
		send a "${xsql//%s/$t}"
	else
		bgw "mc$N" "SET pgcolumnar.row_lock_hold_ms = 1000; SET pgcolumnar.row_lock_count_hold = 'pointer'; UPDATE $t SET v = 7 WHERE id = 1;"
		[ "$(held "mc$N")" = yes ] || r="$r,W never paused"
		send a "SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'locker';"
		send a "\\echo <<a$N>>"
		send a "${xsql//%s/$t}"
		[ "$(held a)" = yes ] || r="$r,X never paused"
		wait "${BGW[mc$N]}"
		d="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 1; ROLLBACK;")"
	fi
	grep -q '^ERROR' "$W/bg_mc$N.out" && r="$r,W failed: $(head -1 "$W/bg_mc$N.out")"
	[ "$(sess_sync a "ae$N")" = yes ] || r="$r,X never finished"
	x="$(since a "a$N")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "af$N" >/dev/null
	echo "D:$d|X:${x%%$'\n'*}|$(q "SELECT count(*) FROM $t WHERE id = 1")$r"
}
both1 "a FOR KEY SHARE holder that also holds the row's tag for FOR UPDATE when a non-key UPDATE captures its holders is still carried: a DELETE of the new version waits for it and gets 55P03 at its lock timeout" "D:55P03|X:ok:1|1" mixedcap
# #2552 review: W's non-key UPDATE waits for L to give row 1's tag back, and its statement
# holds AccessShareLock on pgcolumnar.row_group. L, after its tag, opens that catalog. V's
# VACUUM FULL of it queues behind W, then L's open queues behind V. If W's wait is one the
# lock manager cannot see, nothing breaks that cycle: W waits until its statement_timeout.
# The same pause points as transient: 'pointer' pauses W before the capture, 'locker'
# pauses L after its tag, and V starts while L is paused. Heap's control is the same cycle
# with W's wait for L in the lock manager: L locks row 1 first, W's UPDATE, which reads
# pgcolumnar.row_group, waits for it, V queues behind W, and L then reads row_group. The
# detector puts L ahead of V, and all three finish. Every statement is bounded: W at 15 s,
# L and V at 25 s, so a stuck W ends first. The VACUUM FULL gives row_group a new
# relfilenode, which every later arm then runs on. STRENGTH is L's lock, UPDATE or SHARE:
# a FOR SHARE holds the tag in a mode a KeyShare request does not conflict with, so only
# a wait in the UPDATE's own mode, NoKeyExclusive, is one W really waits in (#2552
# review, KEYSHAREWAIT). -> "W:<W> L:<L> V:<V>", each ok or its SQLSTATE
blocked() {	# blocked NAME: yes once rl_NAME waits for a lock, else timeout
	local i
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		        WHERE s.application_name = 'rl_$1' AND NOT l.granted")" -gt 0 ] 2>/dev/null && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}
bgt() {	# bgt NAME TIMEOUT SQL: bgw with statement_timeout TIMEOUT
	env PGAPPNAME="rl_$1" PGOPTIONS="-c statement_timeout=$2" PATH="$PGC_BINDIR:$PATH" \
		psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate \
		-c "$3" >"$W/bg_$1.out" 2>&1 &
	BGW[$1]=$!
}
bgstate() {	# bgstate NAME: the SQLSTATE of rl_NAME's first error, or ok
	if grep -q '^ERROR' "$W/bg_$1.out"; then sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' "$W/bg_$1.out" | head -1; else echo ok; fi
}
vfull() {	# vfull AM [STRENGTH]
	local am="$1" st="${2:-UPDATE}" t l r=""
	t="vf${N}_${am:0:1}"
	fresh "$t" "$am" nokey
	send a "ROLLBACK;"; send c "ROLLBACK;"
	send c "BEGIN; SELECT v FROM $t WHERE id = 500 FOR KEY SHARE;"
	sess_sync c "vfc$N" >/dev/null
	if [ "$am" = heap ]; then
		send a "SET statement_timeout = '25s'; BEGIN; SELECT v FROM $t WHERE id = 1 FOR $st;"
		sess_sync a "vfa$N" >/dev/null
		bgt "vw$N" 15s "UPDATE $t SET v = 7 WHERE id = 1 AND (SELECT count(*) FROM pgcolumnar.row_group) >= 0;"
		[ "$(blocked "vw$N")" = yes ] || r="$r,W did not wait"
		bgt "vv$N" 25s "VACUUM FULL pgcolumnar.row_group;"
		[ "$(blocked "vv$N")" = yes ] || r="$r,V did not wait"
		send a "\\echo <<a$N>>"
		send a "SELECT count(*) >= 0 FROM pgcolumnar.row_group;"
	else
		bgt "vw$N" 15s "SET pgcolumnar.row_lock_hold_ms = 1000; SET pgcolumnar.row_lock_count_hold = 'pointer'; UPDATE $t SET v = 7 WHERE id = 1;"
		[ "$(held "vw$N")" = yes ] || r="$r,W never paused"
		send a "SET statement_timeout = '25s'; SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'locker'; BEGIN;"
		send a "\\echo <<a$N>>"
		send a "SELECT count(*) FROM (SELECT v FROM $t WHERE id = 1 FOR $st) s;"
		[ "$(held a)" = yes ] || r="$r,L never paused"
		bgt "vv$N" 25s "VACUUM FULL pgcolumnar.row_group;"
		[ "$(blocked "vv$N")" = yes ] || r="$r,V did not wait"
	fi
	[ "$(sess_sync a "vfd$N")" = yes ] || r="$r,L never finished"
	l="$(since a "a$N")"
	send a "ROLLBACK; RESET statement_timeout; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "vfe$N" >/dev/null
	wait "${BGW[vw$N]}"
	send c "COMMIT;"
	sess_sync c "vff$N" >/dev/null
	wait "${BGW[vv$N]}"
	l="${l%%$'\n'*}"
	echo "W:$(bgstate "vw$N") L:${l%%:*} V:$(bgstate "vv$N")$r"
}
both1 "a non-key UPDATE that waits for a FOR UPDATE to give the row's tag back does not hang when the locker then queues for a catalog lock behind a VACUUM FULL that waits for the UPDATE: W, L and V all finish" "W:ok L:ok V:ok" vfull
both1 "a non-key UPDATE that waits for a FOR SHARE to give the row's tag back does not hang when the locker then queues for a catalog lock behind a VACUUM FULL that waits for the UPDATE: W, L and V all finish" "W:ok L:ok V:ok" vfull SHARE
# finding 5: nothing pruned row_lock_record or row_forward. L's FOR KEY SHARE on row 5 is
# carried by W's non-key UPDATE, and a second non-key UPDATE no one holds writes pointers.
# After L ends, VACUUM must leave neither table a row for the storage.
# A VACUUM while L runs must keep L's record, so D's DELETE of row 5 still waits.
# -> "before:<both tables had rows: yes|no> during:<D's DELETE> after:<records>,<pointers>"
prune() {
	local t cnt before during
	t="pr${N}"
	fresh "$t" pgcolumnar
	cnt="SELECT (SELECT count(*) FROM pgcolumnar.row_lock_record WHERE storage_id = pgcolumnar.get_storage_id('$t'))
	         || ',' || (SELECT count(*) FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('$t'))"
	send a "BEGIN; SELECT v FROM $t WHERE id = 5 FOR KEY SHARE;"
	sess_sync a "pra$N" >/dev/null
	q "UPDATE $t SET v = 7 WHERE id = 5;" >/dev/null
	q "UPDATE $t SET v = 1 WHERE id BETWEEN 100 AND 110;" >/dev/null
	before="$(q "$cnt")"
	q "VACUUM $t;" >/dev/null
	during="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 5; ROLLBACK;")"
	send a "ROLLBACK;"
	sess_sync a "prb$N" >/dev/null
	q "VACUUM $t;" >/dev/null
	case "$before" in 0,*|*,0|"") before=no ;; *) before=yes ;; esac
	echo "before:$before during:$during after:$(q "$cnt")"
}
N=$((N + 1)); check "VACUUM keeps a carried record while its holder runs, so a DELETE still waits, and removes the records and forward pointers once the holders have ended" "$(prune)" "before:yes during:55P03 after:0,0"
# #2095 step 4 recheck, new finding 1: the retire deletes a group's row_forward rows, and the
# prune then met them again in the same command. Only coalescing's CommandCounterIncrement
# hid it. -> "vacuum:<VACUUM's outcome> pointers:<row_forward rows left>"
vcoal() {
	local t out
	t="vc${N}"
	psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t (id int, v int) USING pgcolumnar;
	          INSERT INTO $t SELECT g, 0 FROM generate_series(1, 1000) g;" >/dev/null
	q "UPDATE $t SET v = 1;" >/dev/null
	out="$(env PGOPTIONS="-c pgcolumnar.reclaim_coalesce=off" PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 \
		-p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate -c "VACUUM $t;" 2>&1)"
	if grep -q '^ERROR' <<<"$out"; then out="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1)"; else out=ok; fi
	echo "vacuum:$out pointers:$(q "SELECT count(*) FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('$t')")"
}
N=$((N + 1)); check "with pgcolumnar.reclaim_coalesce off, VACUUM retires a fully updated group and prunes its forward pointers without an error" "$(vcoal)" "vacuum:ok pointers:0"
# new finding 2: W updates row 1 and, in a savepoint, deletes the new version. L's SKIP
# LOCKED follows to that version and skips. W rolls the savepoint back and commits. L stays
# open, so a tag the follow kept would make D wait. -> "D:<D's DELETE>"
skipfol() {
	local t d
	t="sf${N}"
	fresh "$t" pgcolumnar
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SAVEPOINT s; DELETE FROM $t WHERE id = 1;"
	sess_sync b "sfb$N" >/dev/null
	send a "BEGIN; SELECT count(*) FROM (SELECT v FROM $t WHERE id = 1 FOR KEY SHARE SKIP LOCKED) s;"
	sess_sync a "sfa$N" >/dev/null
	send b "ROLLBACK TO s; COMMIT;"
	sess_sync b "sfc$N" >/dev/null
	d="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 1; ROLLBACK;")"
	send a "ROLLBACK;"
	sess_sync a "sfd$N" >/dev/null
	echo "D:$d"
}
N=$((N + 1)); check "a FOR KEY SHARE SKIP LOCKED that skips a row while following it to a version an open writer deletes leaves no tag behind, so a later DELETE does not wait" "$(skipfol)" "D:ok"
# step 4 recheck, NOHOPREL: W updates row 1 twice, with a savepoint between, then locks the
# newest version FOR UPDATE. L's SKIP LOCKED takes version 2's tag fresh, then finds version
# 3's tag busy and skips. W rolls the savepoint back and commits, so version 2 is the row. L
# stays open, so a version 2 tag the follow kept would make D wait. -> "D:<D's DELETE>"
busyhop() {
	local t d
	t="bh${N}"
	fresh "$t" pgcolumnar
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SAVEPOINT s; UPDATE $t SET v = 6 WHERE id = 1; SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	sess_sync b "bhb$N" >/dev/null
	send a "BEGIN; SELECT count(*) FROM (SELECT v FROM $t WHERE id = 1 FOR KEY SHARE SKIP LOCKED) s;"
	sess_sync a "bha$N" >/dev/null
	send b "ROLLBACK TO s; COMMIT;"
	sess_sync b "bhc$N" >/dev/null
	d="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 1; ROLLBACK;")"
	send a "ROLLBACK;"
	sess_sync a "bhd$N" >/dev/null
	echo "D:$d"
}
N=$((N + 1)); check "a FOR KEY SHARE SKIP LOCKED that skips a row because a later version's own tag is busy leaves no tag on the versions it passed, so a later DELETE does not wait" "$(busyhop)" "D:ok"
# new finding 3: W's non-key UPDATE of row 1 is flushed, so L reads W's pointer from the
# catalog. pgcolumnar.row_lock_hold_ms pauses L just before that read. W commits and VACUUM
# runs in the pause. L's snapshot is older than W's commit, so the pointer must stay.
# -> "pointers:<row_forward rows after VACUUM> D:<D's DELETE>"
ptrprune() {
	local t p d
	t="pp${N}"
	fresh "$t" pgcolumnar
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SELECT count(*) FROM $t;"
	sess_sync b "ppb$N" >/dev/null
	send a "SET pgcolumnar.row_lock_hold_ms = 3000; BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sleep 1
	send b "COMMIT;"
	sess_sync b "ppc$N" >/dev/null
	q "VACUUM $t;" >/dev/null
	p="$(q "SELECT count(*) FROM pgcolumnar.row_forward WHERE storage_id = pgcolumnar.get_storage_id('$t')")"
	sess_sync a "ppa$N" >/dev/null
	d="$(q_state "BEGIN; SET LOCAL lock_timeout = '2s'; DELETE FROM $t WHERE id = 1; ROLLBACK;")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms;"
	sess_sync a "ppd$N" >/dev/null
	echo "pointers:$p D:$d"
}
N=$((N + 1)); check "VACUUM keeps the forward pointer of a writer that committed while a FOR KEY SHARE locker was reading the catalog for it, so a later DELETE waits for the locker" "$(ptrprune)" "pointers:1 D:55P03"

# R2 overlapping: A locks 1000 rows, below the budget, so it holds no gate lock. B
# locks 1500 others and escalates at once, without waiting. A's next 500 rows then
# queue on the gate B holds, so A waits for B, and both commit. Under the rejected
# upgrade design B deadlocks instead. On heap nobody waits.
R2A1="SELECT count(*) FROM (SELECT 1 FROM %s WHERE id BETWEEN 1501 AND 2500 FOR UPDATE) s;"
R2B="SELECT count(*) FROM (SELECT 1 FROM %s WHERE id <= 1500 FOR UPDATE) s;"
R2A2="SELECT count(*) FROM (SELECT 1 FROM %s WHERE id BETWEEN 2501 AND 3000 FOR UPDATE) s;"
N=$((N + 1)); check "heap control: documented: A locks 1000 rows, B locks 1500 others past the budget without waiting, A's next 500 wait for B, and both commit" \
	"$(stepsdl heap "a:$R2A1" "b:$R2B" "a:$R2A2")" "a=ok b=ok c=ok"
N=$((N + 1)); check "documented: A locks 1000 rows, B locks 1500 others past the budget without waiting, A's next 500 wait for B, and both commit" \
	"$(stepsdl pgcolumnar "a:$R2A1" "b:$R2B" "a&:$R2A2")" "a=ok b=ok c=ok"

# ---- F: fairness on one hot row ---------------------------------------------------------
psql_run "CREATE OR REPLACE PROCEDURE rl_hot(t regclass, worker int) LANGUAGE plpgsql AS \$\$
DECLARE t0 timestamptz; w float8; mx float8 := 0; stop timestamptz := clock_timestamp() + interval '10 s';
BEGIN
	WHILE clock_timestamp() < stop LOOP
		t0 := clock_timestamp();
		EXECUTE format('SELECT v FROM %s WHERE id = 1 FOR UPDATE', t);
		w := extract(epoch FROM clock_timestamp() - t0) * 1000;
		mx := greatest(mx, w);
		PERFORM pg_sleep(0.002);
		COMMIT;
	END LOOP;
	INSERT INTO rl_hot_out VALUES (t::text, worker, mx);
END \$\$;
CREATE TABLE IF NOT EXISTS rl_hot_out (t text, worker int, max_ms float8);" >/dev/null
hot() {	# hot AM -> the longest wait any of 8 workers saw, in ms
	local am="$1" t="hot_${1:0:1}" i pids=()
	fresh "$t" "$am"
	for i in 1 2 3 4 5 6 7 8; do
		env PGOPTIONS='-c statement_timeout=60s' PATH="$PGC_BINDIR:$PATH" \
			psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -c "CALL rl_hot('$t', $i);" >"$W/hot$i.out" 2>&1 &
		pids+=($!)
	done
	wait "${pids[@]}"
	q "SELECT CASE WHEN count(*) = 8 THEN round(max(max_ms))::text ELSE count(*) || ' of 8 workers finished' END FROM rl_hot_out WHERE t = '$t'"
}
HOT_H="$(hot heap)"; HOT_C="$(hot pgcolumnar)"
echo "note: the longest wait on one hot row: heap ${HOT_H} ms, pgcolumnar ${HOT_C} ms"
check "premise: all 8 heap workers ran their 10 s of FOR UPDATE on one row" \
	"$([[ "$HOT_H" =~ ^[0-9]+$ ]] && echo ran || echo "$HOT_H")" "ran"
# The floor is 1 s: heap's longest wait is about 20 ms, so 3 times it would catch
# one fsync stall. A protocol that releases after the wait and retries livelocks:
# measured at 50 s or more on stock with an emulation, so 1 s still separates them.
check "8 workers locking one hot row for 10 s: no wait is longer than 3 times heap's longest, or 1 s" \
	"$( [[ "$HOT_C" =~ ^[0-9]+$ && "$HOT_H" =~ ^[0-9]+$ ]] && { [ "$HOT_C" -le $(( HOT_H * 3 > 1000 ? HOT_H * 3 : 1000 )) ] && echo within || echo "pgcolumnar $HOT_C ms, heap $HOT_H ms"; } || echo "$HOT_C")" "within"

# ---- a prepared transaction across a restart ---------------------------------------------
fresh pr_h heap; fresh pr_p pgcolumnar
for am in h p; do q "BEGIN; SELECT v FROM pr_$am WHERE id = 1 FOR UPDATE; PREPARE TRANSACTION 'rl_pr_$am';" >/dev/null 2>&1; done
for s in a b c; do eval "exec ${SFD[$s]}>&-"; done
pgc_pg "pg_ctl -D '$PGC_PGDATA' -m fast -w stop" >/dev/null 2>&1
pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' -w start" >/dev/null 2>&1
for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && break; sleep 0.5; done
check "heap control: a prepared transaction's FOR UPDATE still holds the row after a restart" \
	"$(q "SELECT count(*) FROM pg_prepared_xacts WHERE gid = 'rl_pr_h'"):$(q_state "SELECT v FROM pr_h WHERE id = 1 FOR UPDATE NOWAIT")" "1:55P03"
check "a prepared transaction's FOR UPDATE still holds the row after a restart" \
	"$(q "SELECT count(*) FROM pg_prepared_xacts WHERE gid = 'rl_pr_p'"):$(q_state "SELECT v FROM pr_p WHERE id = 1 FOR UPDATE NOWAIT")" "1:55P03"
for am in h p; do q "ROLLBACK PREPARED 'rl_pr_$am'" >/dev/null 2>&1; done

check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"

# ---- without preload, last ----------------------------------------------------------------
# The library defines settings fixed at server start, so without preload no session can
# load it (statement_self_visibility.sh pins that). A row lock is then refused, never
# taken without the unflushed-marks table: the load fails, or tuple_lock gives 0A000.
pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
pgc_pg "echo \"shared_preload_libraries=''\" >> '$PGC_PGDATA/postgresql.conf'" >/dev/null 2>&1
pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && break; sleep 0.5; done
check "premise: the server now runs without pgcolumnar in shared_preload_libraries" \
	"$(q "SELECT current_setting('shared_preload_libraries') = ''")" "t"
np="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX \
	-c "BEGIN; SELECT v FROM pr_p WHERE id = 1 FOR SHARE; ROLLBACK;" 2>&1 | tr '\n' ' ')"
check "without shared_preload_libraries, FOR SHARE on a columnar table is refused: the library does not load" \
	"$(grep -q 'cannot create PGC_POSTMASTER variables after startup' <<<"$np" && echo refused || echo "not refused: $np")" "refused"

pgc_summary
