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
# napscen AM ROW ASQL APRE [LO HI]: W updates LO..HI in a sleeping statement, then
# rolls back (commits when APRE is set, so a REPEATABLE READ a sees the update).
# -> "<a's wait>|<a's outcome>|<the row>"
napscen() {
	local am="$1" row="$2" asql="$3" apre="$4" lo="${5:-1}" hi="${6:-100}" t w out end=ROLLBACK
	t="n${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "ROLLBACK;"
	[ -n "$apre" ] && { send a "${apre//%s/$t}"; end=COMMIT; }
	sess_sync a "np$N" >/dev/null
	bgw "w$N" "BEGIN; $(printf "$SLEEPUP" "$t" "$lo" "$hi" 4) $end;"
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
both1 "with the unflushed-marks table at 16 entries, FOR SHARE on row 90 waits for a running statement that updated 100 rows" \
	"waits|ok:0|1:0" napscen 90 "SELECT v FROM %s WHERE id = 90 FOR SHARE;" ""

# twowriters AM: two sleeping writers of 100 rows each fill the 16-entry table;
# a takes FOR SHARE NOWAIT on each writer's row 90 -> "<row 90>,<row 1090>"
twowriters() {
	local am="$1" t r1 r2
	t="tw${N}_${am:0:1}"
	fresh "$t" "$am"
	bgw "x$N" "BEGIN; $(printf "$SLEEPUP" "$t" 1 100 4) ROLLBACK;"
	bgw "y$N" "BEGIN; $(printf "$SLEEPUP" "$t" 1001 1100 4) ROLLBACK;"
	[ "$(asleep "x$N")$(asleep "y$N")" = yesyes ] || { echo "the writers never slept"; return; }
	r1="$(q_state "SELECT v FROM $t WHERE id = 90 FOR SHARE NOWAIT")"
	r2="$(q_state "SELECT v FROM $t WHERE id = 1090 FOR SHARE NOWAIT")"
	wait "${BGW[x$N]}" "${BGW[y$N]}"
	echo "$r1,$r2"
}
# q_state SQL -> the SQLSTATE of its first error, or ok
q_state() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate -c "$1" 2>&1)"
	if grep -q '^ERROR' <<<"$out"; then sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1; else echo ok; fi
}
both1 "with two running statements filling the 16-entry table, FOR SHARE NOWAIT on each writer's row 90 is refused (55P03)" \
	"55P03,55P03" twowriters

# reclaim: W1 updates 10 rows in a sleeping statement and is terminated; then W2
# updates 10 rows in one. W1's entries must be reclaimed, not overflowed.
t=rc_p
fresh "$t" pgcolumnar
OV0="$(q "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()")"
bgw r1 "BEGIN; $(printf "$SLEEPUP" "$t" 1 10 30) ROLLBACK;"
asleep r1 >/dev/null
q "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'rl_r1'" >/dev/null
wait "${BGW[r1]}"
bgw r2 "BEGIN; $(printf "$SLEEPUP" "$t" 1001 1010 3) ROLLBACK;"
asleep r2 >/dev/null
r2used="$(q "SELECT entries_in_use FROM pgcolumnar.row_lock_mark_usage()")"
wait "${BGW[r2]}"
OV1="$(q "SELECT overflow_flushes FROM pgcolumnar.row_lock_mark_usage()")"
check "a writer terminated mid-statement leaves no lasting entries: the next writer's 10 marks fit with no overflow flush" \
	"in use=${r2used:-none} overflows=$(( ${OV1:-0} - ${OV0:-0} ))$([ -z "$OV1" ] && echo ' (no usage function)')" "in use=10 overflows=0"

# ---- R1, R2: past the budget ------------------------------------------------------------
both "a non-key UPDATE of a parent row does not wait while 5000 FK child inserts are open" \
	"none|ok|1:5" "none|ok|1:5" fk "INSERT INTO %s_c SELECT g % 3000 + 1 FROM generate_series(1, 5000) g;" ROLLBACK "$U1"
both "documented: two FOR UPDATE over disjoint 1500-row ranges both commit; past the budget the second waits for the first" \
	"none|ok:1500|1:0" "waits|ok:1500|1:0" "" "SELECT count(*) FROM (SELECT 1 FROM %s WHERE id <= 1500 FOR UPDATE) s;" COMMIT \
	"SELECT count(*) FROM (SELECT 1 FROM %s WHERE id > 1500 FOR UPDATE) s;"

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
	q "BEGIN; SELECT count(*) || ' ' || (SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid()) FROM (SELECT 1 FROM $t FOR UPDATE) s; ROLLBACK;" 2>&1 | sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p;/^[0-9]/p' | head -1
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
dl() {	# dl RESULT -> deadlock when any session got 40P01, else the result
	grep -q 40P01 <<<"$1" && echo deadlock || echo "$1"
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
	"$(stepsdl pgcolumnar "${R4S[@]}")" "deadlock"
UPS=("b:UPDATE %s SET v = 5 WHERE id = 2;" "a:$LK FOR SHARE;" "b&:$U1" "a:UPDATE %s SET v = 6 WHERE id = 1;")
N=$((N + 1)); check "heap control: documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here" \
	"$(stepsdl heap "${UPS[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "documented: A takes FOR SHARE on row 1 and then updates it while B, a writer of the group, waits for row 1: no deadlock on heap, 40P01 here" \
	"$(stepsdl pgcolumnar "${UPS[@]}")" "deadlock"
ESC=("b:SELECT v FROM %s WHERE id = 3000 FOR UPDATE;" "c&:SELECT count(*) FROM (SELECT 1 FROM %s WHERE id >= 1500 FOR UPDATE) s;" "b:$LK FOR UPDATE;")
N=$((N + 1)); check "heap control: documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here" \
	"$(stepsdl heap "${ESC[@]}")" "a=ok b=ok c=ok"
N=$((N + 1)); check "documented: an escalated locker waits for B's row, and B locks a row outside its set: no deadlock on heap, 40P01 here" \
	"$(stepsdl pgcolumnar "${ESC[@]}")" "deadlock"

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
check "8 workers locking one hot row for 10 s: no wait is longer than 3 times heap's longest, or 100 ms" \
	"$( [[ "$HOT_C" =~ ^[0-9]+$ && "$HOT_H" =~ ^[0-9]+$ ]] && { [ "$HOT_C" -le $(( HOT_H * 3 > 100 ? HOT_H * 3 : 100 )) ] && echo within || echo "pgcolumnar $HOT_C ms, heap $HOT_H ms"; } || echo "$HOT_C")" "within"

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
check "without shared_preload_libraries, FOR SHARE on a columnar table is refused: the library does not load, or 0A000" \
	"$(grep -qE 'cannot create PGC_POSTMASTER variables after startup|0A000|not supported' <<<"$np" && echo refused || echo "not refused: $np")" "refused"

pgc_summary
