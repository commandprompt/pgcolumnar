#!/usr/bin/env bash
#
# READ COMMITTED follows the update chain (#2425): acceptance arms, RED BY DESIGN
# until #2425 lands.
#
# At READ COMMITTED, heap's UPDATE, DELETE and SELECT ... FOR <mode> that waited for
# a writer which then committed an UPDATE of the row follow the row's update chain to
# its last version, recheck the statement's WHERE against it (EvalPlanQual) and act
# on it. pgcolumnar raises 40001 there instead (#683's Option A), and documents it in
# docs/limitations.md and in test/row_locking.sh's "documented:" arms. #2425 gives
# columnar heap's behaviour, for a user's UPDATE and for a rewrite's move alike.
#
# Every check here expects HEAP'S value, and each runs a heap control on the same
# steps. So the follow arms fail on pgcolumnar until #2425 is implemented: they are
# its specification. The guards, where heap raises 40001 too (REPEATABLE READ,
# SERIALIZABLE, a move to another partition) or skips the row (a waited-for DELETE,
# a new version the WHERE no longer matches), pass today and must keep passing.
#
# Sessions a, b and c run over fifos. b opens a transaction and writes the row. c,
# when an arm has one, starts its own write of the row and waits for b. a then runs
# one statement, and the arm reads whether a waits while b is open: "waits" if a has
# an ungranted lock, "none" if a finished first. Then b commits, c (if any) commits
# after its statement finished, and the arm reads a's outcome and the row. Every wait
# is read from pg_locks; nothing sleeps for ordering. a, b and c give up after 30 s
# (statement_timeout, 57014), so a hang cannot stall the suite.
#
# An outcome is the first error's SQLSTATE, or ok:<command tag> for a write, or
# ok:<the last row> or ok for a SELECT. An error's primary message is printed on a
# "note:" line beside the check, and is not compared: columnar's 40001 says
# "columnar: could not serialize access due to concurrent update or delete of the
# same row" where heap's says "could not serialize access due to concurrent update".
#
# Fixture: 3000 rows, id 1..3000, v = 0, a primary key on id, in row groups of 1000
# (stripe_row_limit) on pgcolumnar, so every write flushes and the row is in a stripe.
# Row 1 is the row the arms touch.
#
# Usage:  test/rc_follow.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_rc_follow.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# rf_rewrite(t) / rf_recluster(t) / rf_merge(t): on pgcolumnar the online rewrite; on
# heap, the control, a non-key UPDATE that moves the same live rows to new versions
# (VACUUM FULL and CLUSTER cannot run beside an open statement on the table).
psql_run "CREATE OR REPLACE FUNCTION rf_isheap(t regclass) RETURNS boolean LANGUAGE sql AS
	\$\$ SELECT a.amname = 'heap' FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t \$\$;
CREATE OR REPLACE FUNCTION rf_rewrite(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t); RETURN 0; END IF;
	RETURN pgcolumnar.compact_rewrite(t, 0.0);
END \$\$;
CREATE OR REPLACE FUNCTION rf_recluster(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t); RETURN 0; END IF;
	RETURN pgcolumnar.recluster(t, 'v', 'id');
END \$\$;
CREATE OR REPLACE FUNCTION rf_merge(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id >= 5000', t); RETURN 0; END IF;
	RETURN pgcolumnar.merge_small_groups(t);
END \$\$;
CREATE OR REPLACE FUNCTION rf_gate() RETURNS boolean LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN
	PERFORM pg_advisory_xact_lock(4242);
	RETURN true;
END \$\$;
CREATE OR REPLACE FUNCTION rf_pass() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	RETURN NEW;
END \$\$;" >/dev/null

# fresh NAME AM [KIND]: 3000 rows. KIND part: partitioned by id at 2000, both
# partitions on AM; trig: a BEFORE ROW UPDATE OR DELETE trigger that returns the row
# unchanged.
fresh() {
	local t="$1" am="$2" kind="${3:-}" opt=""
	psql_run "DROP TABLE IF EXISTS ${t}_ct; DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	if [ "$kind" = part ]; then
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
		          CREATE TABLE ${t}_1 PARTITION OF $t FOR VALUES FROM (0) TO (2000) USING $am;
		          CREATE TABLE ${t}_2 PARTITION OF $t FOR VALUES FROM (2000) TO (20000) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('${t}_1', stripe_row_limit => 1000); SELECT pgcolumnar.set_options('${t}_2', stripe_row_limit => 1000);"
	else
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);"
	fi
	psql_run "$opt INSERT INTO $t SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	case "$kind" in
		trig) psql_run "CREATE TRIGGER ${t}_t BEFORE UPDATE OR DELETE ON $t FOR EACH ROW EXECUTE FUNCTION rf_pass();" >/dev/null ;;
	esac
	return 0
}

# ---- sessions over fifos ------------------------------------------------------------
W="$PGC_WORKDIR/rf"
mkdir -p "$W" && chmod 777 "$W"
declare -A SFD SPID
# Not quiet (-q), so a write prints its command tag; VERBOSITY verbose, so an error
# prints its SQLSTATE beside its message.
sess_open() {
	mkfifo "$W/$1.in"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-AtX -v VERBOSITY=verbose <"$W/$1.in" >"$W/$1.out" 2>&1 &
	SPID[$1]=$!
	local fd
	exec {fd}>"$W/$1.in"
	SFD[$1]=$fd
	printf '%s\n' "SET application_name = 'rf_$1'; SET statement_timeout = '30s';" >&"$fd"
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
# span NAME FROM TO: NAME's output between <<FROM>> and <<TO>>, as the first error's
# "SQLSTATE message", or ok:<the last line printed>, or ok
span() {
	local out last
	out="$(sed -n "/^<<$2>>\$/,/^<<$3>>\$/p" "$W/$1.out" | grep -v '^<<')"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):[[:space:]]*\(.*\)$/\1 \2/p' <<<"$out" | head -1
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
		           WHERE s.application_name = 'rf_$1' AND NOT l.granted")"
		[ "${got:-0}" -gt 0 ] && { echo waits; return; }
		sleep 0.05
	done
	echo timeout
}
sess_open a
sess_open b
sess_open c
sess_open g

ROW1="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 1"
N=0
# scen AM KIND BSQL ASQL [APRE] [APOST] [ROW] [CSQL]
#   -> "<a's wait>|<a's outcome>|<ROW after all>", with "|c:<c's wait>,<c's outcome>"
#      before ROW when CSQL is given. %s in any SQL is the table.
# b runs BEGIN; BSQL and stays open. a runs APRE, then ASQL, and the wait is read while
# b is open. b commits, and a runs APOST.
# With CSQL, a chain: g holds advisory lock 4242, and ASQL must call rf_gate(), which
# waits for it. So a's statement takes its snapshot while b is open, then stops before
# it reaches the row. c runs BEGIN; CSQL, which waits for b. b commits, c's statement
# finishes (on heap it follows b's version) and c stays open; g lets a go, and the wait
# is read now, with c open; then c commits. Without the gate, heap's a and c race for
# b's new version once b commits, and a won one run in twelve.
scen() {
	local am="$1" kind="$2" bsql="$3" asql="$4" apre="${5:-}" apost="${6:-}"
	local row="${7:-$ROW1}" csql="${8:-}"
	local t w out cw="" cout="" extra=""
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am" "$kind"
	[ -n "$apre" ] && send a "${apre//%s/$t}"
	sess_sync a "p$N" >/dev/null
	if [ -n "$csql" ]; then
		send g "BEGIN; SELECT pg_advisory_xact_lock(4242);"
		sess_sync g "g$N" >/dev/null
	fi
	send b "\\echo <<b$N>>"
	send b "BEGIN; ${bsql//%s/$t}"
	sess_sync b "bd$N" >/dev/null
	send a "\\echo <<a$N>>"
	send a "${asql//%s/$t}"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	if [ -n "$csql" ]; then
		send c "\\echo <<c$N>>"
		send c "BEGIN; ${csql//%s/$t}"
		send c "\\echo <<cd$N>>"
		cw="$(observe c "cd$N")"
	fi
	send b "COMMIT;"
	sess_sync b "be$N" >/dev/null
	case "$(span b "b$N" "bd$N")" in ok*) ;; *) extra="$extra,b failed: $(span b "b$N" "bd$N")" ;; esac
	if [ -n "$csql" ]; then
		[ "$(sess_sync c "cs$N")" = yes ] || cw="$cw,c never finished"
		cout="$(span c "c$N" "cd$N")"
		case "$cout" in ok*) ;; *) echo "note: $am arm $N: c's error: $cout" >&2; cout="${cout%% *}" ;; esac
		[ "$w" = waits ] || w="$w,a was not held by the gate"
		send g "COMMIT;"
		sess_sync g "ge$N" >/dev/null
		w="$(observe a "ad$N")"
		send c "COMMIT;"
		sess_sync c "ce$N" >/dev/null
	fi
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	[ -n "$apost" ] && { send a "$apost"; sess_sync a "ap$N" >/dev/null; }
	[ -n "$csql" ] && extra="$extra|c:$cw,$cout"
	echo "$w|$out$extra|$(q "${row//%s/$t}")"
}
# both NAME EXPECT KIND ARGS...: the heap control and the pgcolumnar check, each
# expecting heap's value
both() {
	local name="$1" want="$2"
	shift 2
	N=$((N + 1))	# here, not in scen: scen runs in a command substitution's subshell
	check "heap control: $name" "$(scen heap "$@")" "$want"
	N=$((N + 1))
	check "$name" "$(scen pgcolumnar "$@")" "$want"
}

U1="UPDATE %s SET v = 1 WHERE id = 1;"
AU="UPDATE %s SET v = v + 10 WHERE id = 1;"
AD="DELETE FROM %s WHERE id = 1;"
LK="SELECT v FROM %s WHERE id = 1"
RR="BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;"
SR="BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM %s;"

# ---- premises ------------------------------------------------------------------------
fresh pre pgcolumnar
check "premise: the fixture holds 3000 rows in three row groups of 1000" \
	"$(q "SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number)
	        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre')")" "3:1000,1000,1000"
# No arm runs on a still-buffered row: no other session can reach one, because an
# INSERT writes its row group when its statement ends, even inside an open transaction.
check "premise: an INSERT writes its row group when its statement ends, so no other session can wait on a still-buffered row" \
	"$(q "BEGIN; INSERT INTO pre VALUES (5000, 0); SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number)
	        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre'); ROLLBACK;" | grep -E '^[0-9]+:' | tail -1)" "4:1000,1000,1000,1"

# ---- 1. a waiter behind a committed UPDATE gets the new version ----------------------
both "READ COMMITTED UPDATE waiting for an UPDATE that commits updates the new version" \
	"waits|ok:UPDATE 1|1:11" "" "$U1" "$AU"
both "READ COMMITTED DELETE waiting for an UPDATE that commits deletes the new version" \
	"waits|ok:DELETE 1|0:-1" "" "$U1" "$AD"
both "READ COMMITTED FOR UPDATE waiting for an UPDATE that commits returns the new version" \
	"waits|ok:1|1:1" "" "$U1" "$LK FOR UPDATE;"
both "READ COMMITTED FOR NO KEY UPDATE waiting for an UPDATE that commits returns the new version" \
	"waits|ok:1|1:1" "" "$U1" "$LK FOR NO KEY UPDATE;"
both "READ COMMITTED FOR SHARE waiting for an UPDATE that commits returns the new version" \
	"waits|ok:1|1:1" "" "$U1" "$LK FOR SHARE;"
# FOR KEY SHARE does not wait for a non-key UPDATE, so b changes the key away and back
both "READ COMMITTED FOR KEY SHARE waiting for a key UPDATE that commits returns the new version" \
	"waits|ok:1|1:1" "" "UPDATE %s SET id = 9000, v = 1 WHERE id = 1; UPDATE %s SET id = 1 WHERE id = 9000;" "$LK FOR KEY SHARE;"
both "READ COMMITTED UPDATE through a partitioned table waiting for an UPDATE within the partition that commits updates the new version" \
	"waits|ok:UPDATE 1|1:11" part "$U1" "$AU"
both "READ COMMITTED UPDATE of a row in a one-row group waiting for an UPDATE that commits updates the new version" \
	"waits|ok:UPDATE 1|1:11" "" "UPDATE %s SET v = 1 WHERE id = 5000;" "UPDATE %s SET v = v + 10 WHERE id = 5000;" \
	"INSERT INTO %s VALUES (5000, 0);" "" "SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 5000"

# ---- 2. a chain of two committed updates: the last version ---------------------------
# a's snapshot predates b's commit (rf_gate, see scen). c's UPDATE waits for b, updates
# b's version once b commits, and stays open; a then waits for c, and acts on the
# version c wrote once c commits.
AUG="UPDATE %s SET v = v + 10 WHERE id = 1 AND rf_gate();"
LKG="SELECT v FROM %s WHERE id = 1 AND rf_gate() FOR UPDATE;"
both "READ COMMITTED UPDATE behind a chain of two committed UPDATEs updates the last version" \
	"waits|ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111" "" "$U1" "$AUG" "" "" "$ROW1" "UPDATE %s SET v = v + 100 WHERE id = 1;"
both "READ COMMITTED FOR UPDATE behind a chain of two committed UPDATEs returns the last version" \
	"waits|ok:101|c:waits,ok:UPDATE 1|1:101" "" "$U1" "$LKG" "" "" "$ROW1" "UPDATE %s SET v = v + 100 WHERE id = 1;"

# ---- 3. a chain that ends in a committed DELETE: no row, no error ---------------------
both "READ COMMITTED UPDATE behind an UPDATE and then a DELETE, both committed, updates nothing" \
	"waits|ok:UPDATE 0|c:waits,ok:DELETE 1|0:-1" "" "$U1" "$AUG" "" "" "$ROW1" "$AD"
both "READ COMMITTED FOR UPDATE behind an UPDATE and then a DELETE, both committed, returns nothing" \
	"waits|ok|c:waits,ok:DELETE 1|0:-1" "" "$U1" "$LKG" "" "" "$ROW1" "$AD"
both "READ COMMITTED UPDATE waiting for a transaction that updated the row and then deleted it updates nothing" \
	"waits|ok:UPDATE 0|0:-1" "" "$U1 $AD" "$AU"

# ---- 4. the new version no longer matches the WHERE: skipped --------------------------
both "READ COMMITTED UPDATE waiting for an UPDATE that commits skips the new version its WHERE no longer matches" \
	"waits|ok:UPDATE 0|1:1" "" "$U1" "UPDATE %s SET v = v + 10 WHERE id = 1 AND v = 0;"
both "READ COMMITTED DELETE waiting for an UPDATE that commits skips the new version its WHERE no longer matches" \
	"waits|ok:DELETE 0|1:1" "" "$U1" "DELETE FROM %s WHERE id = 1 AND v = 0;"
both "READ COMMITTED FOR UPDATE waiting for an UPDATE that commits skips the new version its WHERE no longer matches" \
	"waits|ok|1:1" "" "$U1" "SELECT v FROM %s WHERE id = 1 AND v = 0 FOR UPDATE;"

# ---- 5. a move to another partition: 40001, as on heap --------------------------------
PROW="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id IN (1, 9001)"
both "READ COMMITTED UPDATE waiting for an UPDATE that moved the row to another partition fails with 40001" \
	"waits|40001|1:0" part \
	"UPDATE %s SET id = 9001 WHERE id = 1;" "$AU" "" "" "$PROW"
both "READ COMMITTED DELETE waiting for an UPDATE that moved the row to another partition fails with 40001" \
	"waits|40001|1:0" part \
	"UPDATE %s SET id = 9001 WHERE id = 1;" "$AD" "" "" "$PROW"
both "READ COMMITTED FOR UPDATE waiting for an UPDATE that moved the row to another partition fails with 40001" \
	"waits|40001|1:0" part \
	"UPDATE %s SET id = 9001 WHERE id = 1;" "$LK FOR UPDATE;" "" "" "$PROW"

# ---- 6. guards: REPEATABLE READ, SERIALIZABLE, and a waited-for DELETE ----------------
both "REPEATABLE READ UPDATE waiting for an UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$U1" "$AU" "$RR" "ROLLBACK;"
both "REPEATABLE READ DELETE waiting for an UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$U1" "$AD" "$RR" "ROLLBACK;"
both "REPEATABLE READ FOR UPDATE waiting for an UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$U1" "$LK FOR UPDATE;" "$RR" "ROLLBACK;"
both "SERIALIZABLE UPDATE waiting for an UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$U1" "$AU" "$SR" "ROLLBACK;"
both "SERIALIZABLE DELETE waiting for an UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$U1" "$AD" "$SR" "ROLLBACK;"
both "SERIALIZABLE FOR UPDATE waiting for an UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$U1" "$LK FOR UPDATE;" "$SR" "ROLLBACK;"
both "REPEATABLE READ UPDATE waiting for a DELETE that commits fails with 40001" \
	"waits|40001|0:-1" "" "$AD" "$AU" "$RR" "ROLLBACK;"
both "READ COMMITTED UPDATE waiting for a DELETE that commits updates nothing" \
	"waits|ok:UPDATE 0|0:-1" "" "$AD" "$AU"
both "READ COMMITTED DELETE waiting for a DELETE that commits deletes nothing" \
	"waits|ok:DELETE 0|0:-1" "" "$AD" "$AD"
both "READ COMMITTED FOR UPDATE waiting for a DELETE that commits returns nothing" \
	"waits|ok|0:-1" "" "$AD" "$LK FOR UPDATE;"

# ---- 7. a row an online rewrite moved (jdatcmd, #2425, 2026-12-09) -------------------
# b runs the rewrite and stays open, so a's statement takes its snapshot before the
# rewrite commits. %s_ct holds row 1's ctid before the rewrite and inside b after it;
# "moved" says the rewrite gave row 1 a new ctid, so no arm passes on a rewrite that
# left the row where it was. Heap's control is a non-key UPDATE of the same rows.
RWROW="SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM %s_ct) = 2 THEN 'moved' ELSE 'stayed' END FROM %s WHERE id = KEY"
RWPRE="DELETE FROM %s WHERE id BETWEEN 2 AND 900; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 1;"
MGPRE="INSERT INTO %s SELECT g, 0 FROM generate_series(5000, 5299) g; INSERT INTO %s SELECT g, 0 FROM generate_series(5300, 5599) g; INSERT INTO %s SELECT g, 0 FROM generate_series(5600, 5899) g; VACUUM %s; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 5000;"
for fn in rewrite recluster merge; do
	case "$fn" in
		rewrite) verb=compact_rewrite key=1 pre="$RWPRE" ;;
		recluster) verb=recluster key=1 pre="$RWPRE" ;;
		merge) verb=merge_small_groups key=5000 pre="$MGPRE" ;;
	esac
	bs="SELECT rf_$fn('%s') >= 0; INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = $key;"
	both "READ COMMITTED FOR UPDATE waiting for a $verb that moved the row returns the moved row once it commits" \
		"waits|ok:0|1:0:moved" "" "$bs" "SELECT v FROM %s WHERE id = $key FOR UPDATE;" "$pre" "" "${RWROW//KEY/$key}"
	both "READ COMMITTED UPDATE waiting for a $verb that moved the row updates the moved row once it commits" \
		"waits|ok:UPDATE 1|1:10:moved" "" "$bs" "UPDATE %s SET v = v + 10 WHERE id = $key;" "$pre" "" "${RWROW//KEY/$key}"
	both "READ COMMITTED DELETE waiting for a $verb that moved the row deletes the moved row once it commits" \
		"waits|ok:DELETE 1|0:-1:moved" "" "$bs" "DELETE FROM %s WHERE id = $key;" "$pre" "" "${RWROW//KEY/$key}"
done

# ---- 8. a BEFORE ROW trigger: EvalPlanQual through GetTupleForTrigger ----------------
both "READ COMMITTED UPDATE of a table with a BEFORE ROW UPDATE trigger, waiting for an UPDATE that commits, updates the new version" \
	"waits|ok:UPDATE 1|1:11" trig "$U1" "$AU"
both "READ COMMITTED DELETE from a table with a BEFORE ROW DELETE trigger, waiting for an UPDATE that commits, deletes the new version" \
	"waits|ok:DELETE 1|0:-1" trig "$U1" "$AD"

# ---- 9. ON CONFLICT DO UPDATE behind a committed UPDATE of the conflicting row --------
# SET reads the target's v, so the old version (0 + 10) and the new one (1 + 10) differ.
both "READ COMMITTED ON CONFLICT DO UPDATE waiting for an UPDATE of the conflicting row that commits updates the new version" \
	"waits|ok:INSERT 0 1|1:11" "" "$U1" "INSERT INTO %s AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v;"

sess_close() { send "$1" "\\q"; exec {SFD[$1]}>&-; wait "${SPID[$1]}" 2>/dev/null; }
sess_close a
sess_close b
sess_close c
sess_close g
check "no backend was terminated by a signal" \
	"$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
