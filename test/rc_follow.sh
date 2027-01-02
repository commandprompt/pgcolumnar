#!/usr/bin/env bash
#
# READ COMMITTED follows the update chain (#2425): acceptance arms.
#
# At READ COMMITTED, heap's UPDATE, DELETE and SELECT ... FOR <mode> that waited for
# a writer which then committed an UPDATE of the row follow the row's update chain to
# its last version, recheck the statement's WHERE against it (EvalPlanQual) and act
# on it. #2425 gives columnar heap's behaviour, for a user's UPDATE and for a
# rewrite's move alike.
#
# Every check here expects HEAP'S value, and each runs a heap control on the same
# steps. #2425's first phase follows a user's non-key UPDATE, and its phase B a key
# UPDATE too, so those arms pass. Still red by design until its later phases: every
# arm behind an online rewrite (the rewrite map). The guards, where heap raises 40001 too (REPEATABLE
# READ, SERIALIZABLE, a move to another partition) or skips the row (a waited-for
# DELETE, a new version the WHERE no longer matches), must keep passing.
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
CREATE OR REPLACE FUNCTION rf_settle() RETURNS void LANGUAGE plpgsql VOLATILE AS \$\$
DECLARE
	cut xid := pg_snapshot_xmax(pg_current_snapshot())::xid;
	stop timestamptz := clock_timestamp() + interval '20 seconds';
BEGIN
	LOOP
		PERFORM pg_stat_clear_snapshot();
		EXIT WHEN clock_timestamp() > stop OR NOT EXISTS (
			SELECT 1 FROM pg_stat_activity WHERE pid <> pg_backend_pid()
			AND (age(backend_xmin) > age(cut) OR age(backend_xid) > age(cut)));
		PERFORM pg_sleep(0.05);
	END LOOP;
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
END \$\$;
CREATE OR REPLACE FUNCTION rf_bump(t regclass, i int) RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN
	EXECUTE format('UPDATE %s SET v = v + 100 WHERE id = %s', t, i);
	RETURN 7;
END \$\$;
CREATE OR REPLACE FUNCTION rf_bumped(t regclass, i int) RETURNS boolean LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN
	RETURN rf_bump(t, i) = 7;
END \$\$;
CREATE OR REPLACE FUNCTION rf_bumptrig() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	IF pg_trigger_depth() < 2 THEN
		EXECUTE format('UPDATE %s SET v = v + 100 WHERE id = %s', TG_RELID::regclass, NEW.id);
	END IF;
	RETURN NEW;
END \$\$;
CREATE OR REPLACE FUNCTION rf_pause() RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN
	PERFORM pg_advisory_xact_lock(4243);
	RETURN 0;
END \$\$;
CREATE OR REPLACE FUNCTION rf_try(sql text) RETURNS text LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN
	EXECUTE sql;
	RETURN 'free';
EXCEPTION WHEN OTHERS THEN
	RETURN SQLSTATE;
END \$\$;
CREATE OR REPLACE FUNCTION rf_hold(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$
BEGIN
	IF current_setting('rf.pause', true) = 'on' THEN
		PERFORM pg_advisory_lock_shared(4244);
		PERFORM pg_advisory_unlock_shared(4244);
	END IF;
	RETURN x;
END \$\$;
CREATE OR REPLACE FUNCTION rf_peek() RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN
	PERFORM pg_advisory_lock_shared(4245);
	PERFORM pg_advisory_unlock_shared(4245);
	RETURN 0;
END \$\$;" >/dev/null

# fresh NAME AM [KIND]: 3000 rows. KIND part: partitioned by id at 2000, both
# partitions on AM; trig: a BEFORE ROW UPDATE OR DELETE trigger that returns the row
# unchanged; bump: a BEFORE ROW UPDATE trigger that updates the row itself (rf_bumptrig);
# nopk: no primary key.
fresh() {
	local t="$1" am="$2" kind="${3:-}" opt=""
	psql_run "DROP TABLE IF EXISTS ${t}_ct; DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	if [ "$kind" = part ]; then
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
		          CREATE TABLE ${t}_1 PARTITION OF $t FOR VALUES FROM (0) TO (2000) USING $am;
		          CREATE TABLE ${t}_2 PARTITION OF $t FOR VALUES FROM (2000) TO (20000) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('${t}_1', stripe_row_limit => 1000); SELECT pgcolumnar.set_options('${t}_2', stripe_row_limit => 1000);"
	else
		if [ "$kind" = nopk ]; then psql_run "CREATE TABLE $t (id int, v int) USING $am;" >/dev/null
		else psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;" >/dev/null; fi
		[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);"
	fi
	psql_run "$opt INSERT INTO $t SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	case "$kind" in
		trig) psql_run "CREATE TRIGGER ${t}_t BEFORE UPDATE OR DELETE ON $t FOR EACH ROW EXECUTE FUNCTION rf_pass();" >/dev/null ;;
		bump) psql_run "CREATE TRIGGER ${t}_t BEFORE UPDATE ON $t FOR EACH ROW EXECUTE FUNCTION rf_bumptrig();" >/dev/null ;;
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
# merge_small_groups takes only groups committed before every running snapshot, so its
# setup ends in rf_settle(): it waits for every older transaction and snapshot, such as
# an automatic ANALYZE's, to end (#2568).
RWROW="SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM %s_ct) = 2 THEN 'moved' ELSE 'stayed' END FROM %s WHERE id = KEY"
RWPRE="DELETE FROM %s WHERE id BETWEEN 2 AND 900; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 1;"
MGPRE="INSERT INTO %s SELECT g, 0 FROM generate_series(5000, 5299) g; INSERT INTO %s SELECT g, 0 FROM generate_series(5300, 5599) g; INSERT INTO %s SELECT g, 0 FROM generate_series(5600, 5899) g; VACUUM %s; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 5000; SELECT rf_settle();"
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

# ---- 12. behind a key UPDATE (#2425 phase B) ------------------------------------------
# heap sets t_ctid on every UPDATE, so a waiter follows a key UPDATE as it follows any
# other. b moves row 1's key to 0 and back (KU2), so a's WHERE id = 1 still matches the
# last version, or moves it to 0 only (KU1). Key 0 is free and lies in the first
# partition, so on a partitioned table KU2 stays inside it.
KU1="UPDATE %s SET id = 0, v = 1 WHERE id = 1;"
KU2="UPDATE %s SET id = 0, v = 1 WHERE id = 1; UPDATE %s SET id = 1 WHERE id = 0;"
KROW="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id IN (0, 1)"
both "READ COMMITTED UPDATE waiting for a key UPDATE that commits updates the new version" \
	"waits|ok:UPDATE 1|1:11" "" "$KU2" "$AU"
both "READ COMMITTED DELETE waiting for a key UPDATE that commits deletes the new version" \
	"waits|ok:DELETE 1|0:-1" "" "$KU2" "$AD"
both "READ COMMITTED FOR UPDATE waiting for a key UPDATE that commits returns the new version" \
	"waits|ok:1|1:1" "" "$KU2" "$LK FOR UPDATE;"
both "READ COMMITTED FOR NO KEY UPDATE waiting for a key UPDATE that commits returns the new version" \
	"waits|ok:1|1:1" "" "$KU2" "$LK FOR NO KEY UPDATE;"
both "READ COMMITTED FOR SHARE waiting for a key UPDATE that commits returns the new version" \
	"waits|ok:1|1:1" "" "$KU2" "$LK FOR SHARE;"
both "READ COMMITTED UPDATE whose WHERE matches both keys, waiting for a key UPDATE that commits, updates the new version" \
	"waits|ok:UPDATE 1|1:11" "" "$KU1" "UPDATE %s SET v = v + 10 WHERE id IN (0, 1);" "" "" "$KROW"
both "READ COMMITTED UPDATE waiting for a key UPDATE that commits skips the new version whose key its WHERE no longer matches" \
	"waits|ok:UPDATE 0|1:1" "" "$KU1" "$AU" "" "" "$KROW"
both "READ COMMITTED FOR KEY SHARE waiting for a key UPDATE that commits skips the new version whose key its WHERE no longer matches" \
	"waits|ok|1:1" "" "$KU1" "$LK FOR KEY SHARE;" "" "" "$KROW"
both "READ COMMITTED UPDATE through a partitioned table waiting for a key UPDATE within the partition that commits updates the new version" \
	"waits|ok:UPDATE 1|1:11" part "$KU2" "$AU"
both "READ COMMITTED UPDATE of a table with a BEFORE ROW UPDATE trigger, waiting for a key UPDATE that commits, updates the new version" \
	"waits|ok:UPDATE 1|1:11" trig "$KU2" "$AU"
# b's non-key UPDATE first: FOR KEY SHARE does not wait for it and follows its pointer,
# then waits on b's key UPDATE of the new version, and follows on once b commits.
both "READ COMMITTED FOR KEY SHARE waiting for a transaction that updated the row's non-key column and then its key away and back returns the new version" \
	"waits|ok:1|1:1" "" "$U1 UPDATE %s SET id = 0 WHERE id = 1; UPDATE %s SET id = 1 WHERE id = 0;" "$LK FOR KEY SHARE;"
# The same follow, in a transaction: once its lock returns, a holds the row tags and
# gates (ROW_TAG 114, ROW_GATE 115) one FOR KEY SHARE of an unchanged row takes, read
# in APRE, so none on the version b's non-key UPDATE wrote and its key UPDATE replaced.
# Heap holds nothing on the versions its chain walk fails on, and no advisory lock at all.
RTAGS="(SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND objsubid IN (114, 115))"
both "READ COMMITTED FOR KEY SHARE that followed a non-key UPDATE and then waited for a key UPDATE that commits holds row tags on the new version only" \
	"waits|ok:1:as one row|1:1" "" "$U1 UPDATE %s SET id = 0 WHERE id = 1; UPDATE %s SET id = 1 WHERE id = 0;" \
	"$LK FOR KEY SHARE; SELECT v || ':' || CASE WHEN $RTAGS = current_setting('rf.base')::bigint THEN 'as one row' ELSE $RTAGS || ' tags, ' || current_setting('rf.base') || ' for one row' END FROM %s WHERE id = 1;" \
	"BEGIN; $LK FOR KEY SHARE; SELECT set_config('rf.base', $RTAGS::text, false); COMMIT; BEGIN;" "COMMIT;"
# a chain: c's key UPDATE waits for b's and follows it; a waits for c and follows both
both "READ COMMITTED UPDATE behind a chain of two committed key UPDATEs updates the last version" \
	"waits|ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111" "" "$KU2" "$AUG" "" "" "$ROW1" \
	"UPDATE %s SET id = 2000000 WHERE id = 1; UPDATE %s SET id = 1, v = v + 100 WHERE id = 2000000;"
# guards: REPEATABLE READ and SERIALIZABLE still fail, FOR KEY SHARE included, and a
# FOR KEY SHARE at REPEATABLE READ beside a non-key UPDATE still gets the old version
both "REPEATABLE READ UPDATE waiting for a key UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$KU2" "$AU" "$RR" "ROLLBACK;"
both "REPEATABLE READ FOR KEY SHARE waiting for a key UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$KU2" "$LK FOR KEY SHARE;" "$RR" "ROLLBACK;"
both "SERIALIZABLE FOR KEY SHARE waiting for a key UPDATE that commits fails with 40001" \
	"waits|40001|1:1" "" "$KU2" "$LK FOR KEY SHARE;" "$SR" "ROLLBACK;"
both "REPEATABLE READ FOR KEY SHARE beside an open non-key UPDATE returns the old version" \
	"none|ok:0|1:1" "" "$U1" "$LK FOR KEY SHARE;" "$RR" "ROLLBACK;"

# ---- 14. the rewrite map (#2425 phase M) ----------------------------------------------
# An online rewrite records where each row of a group it retires went, and the kind of
# mark of each row it did not move (G2), in row_forward, found by row number; a
# retirement keeps the group's rows there, and lazy VACUUM prunes them once no snapshot
# can need them. b writes and rewrites in one transaction and stays open; a waits for
# b and follows the chain once b commits. %s_ct holds what each rewrite returned, so
# "rewrote" says the rewrite retired row 1's group; heap's control has no group and
# runs a non-key UPDATE of the same rows instead.
MPRE="DELETE FROM %s WHERE id BETWEEN 2 AND 900; CREATE TABLE %s_ct (c bigint);"
MROW="SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || (SELECT CASE WHEN rf_isheap('RWT') OR bool_and(c > 0) THEN 'rewrote' ELSE 'not rewritten' END FROM %s_ct) FROM %s WHERE id IN (1, 9001)"
# G2: a row deleted and then compacted is gone, as on heap: no row, no error
both "READ COMMITTED UPDATE waiting for a transaction that deleted the row and then compacted its group updates nothing" \
	"waits|ok:UPDATE 0|0:-1:rewrote" "" "$AD INSERT INTO %s_ct SELECT rf_rewrite('%s');" "$AU" "$MPRE" "" "${MROW//RWT/%s}"
both "READ COMMITTED FOR UPDATE waiting for a transaction that deleted the row and then compacted its group returns nothing" \
	"waits|ok|0:-1:rewrote" "" "$AD INSERT INTO %s_ct SELECT rf_rewrite('%s');" "$LK FOR UPDATE;" "$MPRE" "" "${MROW//RWT/%s}"
# the map keeps a mark's kind: a row moved to another partition still gets heap's 40001
both "READ COMMITTED UPDATE waiting for a transaction that moved the row to another partition and then compacted the old partition fails with 40001" \
	"waits|40001|1:0:rewrote" part "UPDATE %s SET id = 9001 WHERE id = 1; INSERT INTO %s_ct SELECT rf_rewrite('%s_1');" "$AU" "$MPRE" "" "${MROW//RWT/%s_1}"
# chains through a retired group: a user's pointer out of it (M3), and into a rewrite's map
both "READ COMMITTED UPDATE waiting for a transaction that updated the row, ran compact_rewrite and updated it again updates the last version" \
	"waits|ok:UPDATE 1|1:111:rewrote" "" "$U1 INSERT INTO %s_ct SELECT rf_rewrite('%s'); UPDATE %s SET v = v + 100 WHERE id = 1;" "$AU" "$MPRE" "" "${MROW//RWT/%s}"
both "READ COMMITTED UPDATE waiting for a transaction that updated the row, ran recluster and updated it again updates the last version" \
	"waits|ok:UPDATE 1|1:111:rewrote" "" "$U1 INSERT INTO %s_ct SELECT rf_recluster('%s'); UPDATE %s SET v = v + 100 WHERE id = 1;" "$AU" "$MPRE" "" "${MROW//RWT/%s}"
# a rewrite of a rewrite: two maps in a row
RW2ROW="SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM %s_ct) = 3 THEN 'moved twice' ELSE (SELECT count(DISTINCT c) FROM %s_ct) || ' places' END FROM %s WHERE id = 1"
RW2="SELECT rf_rewrite('%s') >= 0; INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = 1; DELETE FROM %s WHERE id BETWEEN 901 AND 950; SELECT rf_rewrite('%s') >= 0; INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = 1;"
both "READ COMMITTED FOR UPDATE waiting for a transaction whose two compact_rewrites moved the row twice returns the twice-moved row" \
	"waits|ok:0|1:0:moved twice" "" "$RW2" "$LK FOR UPDATE;" "$RWPRE" "" "$RW2ROW"
# guards: REPEATABLE READ still fails behind a rewrite, as heap fails behind an UPDATE
RWBS="SELECT rf_rewrite('%s') >= 0; INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = 1;"
both "REPEATABLE READ FOR UPDATE waiting for a compact_rewrite that moved the row fails with 40001" \
	"waits|40001|1:0:moved" "" "$RWBS" "$LK FOR UPDATE;" "$RWPRE $RR" "ROLLBACK;" "${RWROW//KEY/1}"
both "REPEATABLE READ UPDATE waiting for a compact_rewrite that moved the row fails with 40001" \
	"waits|40001|1:0:moved" "" "$RWBS" "$AU" "$RWPRE $RR" "ROLLBACK;" "${RWROW//KEY/1}"

# a run of the map that starts mid-group: rows 901 and 950 are the first and the 50th
# of the run after the deleted rows 2..900
RUNROW="SELECT count(*) || ':' || coalesce(sum(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM %s_ct) = 2 THEN 'moved' ELSE 'stayed' END FROM %s WHERE id IN (901, 950)"
both "READ COMMITTED UPDATE waiting for a compact_rewrite that moved rows after a run of deleted rows updates both moved rows once it commits" \
	"waits|ok:UPDATE 2|2:20:moved" "" "SELECT rf_rewrite('%s') >= 0; INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = 901;" \
	"UPDATE %s SET v = v + 10 WHERE id IN (901, 950);" \
	"DELETE FROM %s WHERE id BETWEEN 2 AND 900; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 901;" "" "$RUNROW"

# G2, seen through the locks: a's FOR UPDATE of a row deleted and then compacted finds it
# gone and locks no other row, so another session's FOR UPDATE NOWAIT of row 901, whose
# copy follows row 1's place in the map, is free while a is still open. EvalPlanQual would
# hide a follow to the wrong row from a's own result. -> "<a's wait>|<a's outcome>|<c's try>"
g2lock() {
	local am="$1" t w out try
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "${MPRE//%s/$t}"
	sess_sync a "p$N" >/dev/null
	send b "BEGIN; DELETE FROM $t WHERE id = 1; INSERT INTO ${t}_ct SELECT rf_rewrite('$t');"
	sess_sync b "bd$N" >/dev/null
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	send b "COMMIT;"
	sess_sync b "be$N" >/dev/null
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	try="$(q "SELECT rf_try('SELECT 1 FROM $t WHERE id = 901 FOR UPDATE NOWAIT')")"
	send a "COMMIT;"
	sess_sync a "ac$N" >/dev/null
	echo "$w|$out|$try"
}
G2LOCK="READ COMMITTED FOR UPDATE waiting for a transaction that deleted the row and then compacted its group locks no other row"
N=$((N + 1)); check "heap control: $G2LOCK" "$(g2lock heap)" "waits|ok|free"
N=$((N + 1)); check "$G2LOCK" "$(g2lock pgcolumnar)" "waits|ok|free"

# M3: lazy VACUUM keeps a map while a snapshot that predates the rewrite is open. a's
# FOR UPDATE takes its snapshot and stops at the gate (rf_gate); b's rewrite commits and
# b runs VACUUM; then a goes on, reaches row 1 through its retired group and follows the
# map. -> "<a's wait>|<a's outcome>|<row>|<map rows after b's VACUUM>,<after a VACUUM
# once a is done>", the map rows read on pgcolumnar only.
MAPROWS="SELECT count(*) FROM pgcolumnar.row_forward WHERE map_row_count IS NOT NULL AND storage_id = pgcolumnar.get_storage_id('%s')"
prunearm() {
	local am="$1" t w out k1="-" k2="-"
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "${RWPRE//%s/$t}"
	sess_sync a "p$N" >/dev/null
	send g "BEGIN; SELECT pg_advisory_xact_lock(4242);"
	sess_sync g "g$N" >/dev/null
	send a "\\echo <<a$N>>"
	send a "SELECT v FROM $t WHERE id = 1 AND rf_gate() FOR UPDATE;"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	send b "SELECT rf_rewrite('$t') >= 0; INSERT INTO ${t}_ct SELECT ctid FROM $t WHERE id = 1; VACUUM $t;"
	sess_sync b "bv$N" >/dev/null
	[ "$am" = pgcolumnar ] && k1="$(q "${MAPROWS//%s/$t}")"
	send g "COMMIT;"
	sess_sync g "ge$N" >/dev/null
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	if [ "$am" = pgcolumnar ]; then
		psql_run "VACUUM $t;" >/dev/null
		k2="$(q "${MAPROWS//%s/$t}")"
	fi
	echo "$w|$out|$(q "$(sed "s/%s/$t/g" <<<"${RWROW//KEY/1}")")|$k1,$k2"
}
PRUNE_NAME="READ COMMITTED FOR UPDATE whose snapshot predates a committed compact_rewrite and a lazy VACUUM returns the moved row"
N=$((N + 1))
got="$(prunearm heap)"
check "heap control: $PRUNE_NAME" "${got%|*}" "waits|ok:0|1:0:moved"
N=$((N + 1))
got="$(prunearm pgcolumnar)"
check "$PRUNE_NAME" "${got%|*}" "waits|ok:0|1:0:moved"
check "lazy VACUUM keeps a rewrite's map while a snapshot that predates the rewrite is open, and prunes it once none is" \
	"$(awk -F'|' '{split($NF, k, ","); print (k[1] > 0 ? "kept" : "pruned: " k[1]) "," (k[2] == 0 ? "pruned" : "kept: " k[2])}' <<<"$got")" "kept,pruned"

# A map answers only for its own group's rows (map_row_count). Group 1 (rows 1..1000)
# loses row 2 and compact_rewrite retires it, which leaves a map for rows 1..1000. Group 2
# (rows 1001..2000) is ten days old under a one-day retention. a's FOR UPDATE of row 1001
# takes its snapshot and stops at the gate; expire then retires group 2, and expire
# writes no map. a reaches row 1001 through its retired group. The map found for it by
# row number, the last one at or below it, is group 1's, which ends at row 1000, so no
# fate is known: 40001. Read past its end (MAPRANGE), group 1's last run would carry
# row 1001 on past the rows it moved: 54000, a chain longer than 100000 versions, or a
# lock on some other row. Heap has no retention, so there is no control; a premise
# reads the maps and the groups expire dropped instead.
# -> "<a's wait>|<a's outcome>|<maps, first_row:map_row_count>|<groups expire dropped>"
maprange() {
	local t="rf${N}_p" w out maps x
	psql_run "DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000, ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
	psql_run "INSERT INTO $t SELECT g, 0, now() FROM generate_series(1, 1000) g;" >/dev/null
	psql_run "INSERT INTO $t SELECT g, 0, now() - interval '10 days' FROM generate_series(1001, 2000) g;" >/dev/null
	psql_run "INSERT INTO $t SELECT g, 0, now() FROM generate_series(2001, 3000) g;" >/dev/null
	psql_run "DELETE FROM $t WHERE id = 2;" >/dev/null
	psql_run "SELECT pgcolumnar.compact_rewrite('$t', 0.0);" >/dev/null
	send g "BEGIN; SELECT pg_advisory_xact_lock(4242);"
	sess_sync g "g$N" >/dev/null
	send a "\\echo <<a$N>>"
	send a "SELECT v FROM $t WHERE id = 1001 AND rf_gate() FOR UPDATE;"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	x="$(q "SELECT pgcolumnar.expire('$t')")"
	maps="$(q "SELECT coalesce(string_agg(first_row || ':' || map_row_count, ',' ORDER BY first_row), 'none')
	             FROM pgcolumnar.row_forward WHERE map_row_count IS NOT NULL AND storage_id = pgcolumnar.get_storage_id('$t')")"
	send g "COMMIT;"
	sess_sync g "ge$N" >/dev/null
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: pgcolumnar arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	echo "$w|$out|$maps|$x"
}
N=$((N + 1))
got="$(maprange)"
check "premise (map range): compact_rewrite left one map, for group 1's 1000 rows, and expire retired group 2 with none" \
	"${got#*|*|}" "1:1000|1"
check "READ COMMITTED FOR UPDATE whose snapshot predates an expire that retired the row's group fails with 40001, not reading an earlier group's map past its rows" \
	"${got%|*|*}" "waits|40001"
# The map's arrays are written in place (#2524), not by construct_array: they must be
# what SQL builds, one dimension from 1. Group 1's map is three runs: row 1 moved, row 2
# deleted, rows 3..1000 moved on from row 1's new number. -> "<offsets>|<rows' lower
# bound>:<rows' length>"
check "compact_rewrite's map of a group that lost one row is three runs, its offsets and rows arrays from 1 as SQL builds them" \
	"$(q "SELECT string_agg(offsets::text || '|' || array_lower(rows, 1) || ':' || cardinality(rows), ',')
	        FROM pgcolumnar.row_forward WHERE map_row_count IS NOT NULL AND storage_id = pgcolumnar.get_storage_id('rf${N}_p')")" \
	"{0,1,2}|1:3"

# ---- 10. a row this transaction's own later command changed (#2425 G1) --------------
# One session. A volatile function in a's statement, or a BEFORE ROW trigger, updates
# row 1 in a later command of a's transaction, and then a's statement writes row 1
# itself. Heap reports TM_SelfModified with cmax the later command, and the executor
# raises 27000; the write must not take its own later change for another transaction's
# (40001) or for its own current command's (UPDATE 0).
# selfarm AM KIND ASQL [ROW] -> "<a's outcome>|<ROW>"
selfarm() {
	local am="$1" kind="$2" asql="$3" row="${4:-$ROW1}" t out
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am" "$kind"
	send a "\\echo <<s$N>>"
	send a "${asql//%s/$t}"
	send a "\\echo <<sd$N>>"
	[ "$(sess_sync a "se$N")" = yes ] || { echo "a never finished"; return; }
	out="$(span a "s$N" "sd$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	echo "$out|$(q "${row//%s/$t}")"
}
selfboth() {
	local name="$1" want="$2"
	shift 2
	N=$((N + 1))
	check "heap control: $name" "$(selfarm heap "$@")" "$want"
	N=$((N + 1))
	check "$name" "$(selfarm pgcolumnar "$@")" "$want"
}
selfboth "READ COMMITTED UPDATE of a row a function in its SET updated in a later command fails with 27000" \
	"27000|1:0" "" "UPDATE %s SET v = rf_bump('%s', id) WHERE id = 1;"
selfboth "READ COMMITTED DELETE of a row a function in its WHERE updated in a later command fails with 27000" \
	"27000|1:0" "" "DELETE FROM %s WHERE id = 1 AND rf_bumped('%s', id);"
selfboth "READ COMMITTED UPDATE of a row its BEFORE ROW trigger updated in a later command fails with 27000" \
	"27000|1:0" bump "UPDATE %s SET v = 5 WHERE id = 1;"
# The other side of the same comparison (#2471 review, B2). nodeModifyTable.c compares
# tmfd.cmax with the statement's own command id: equal, the row is one this command
# already changed, and the executor skips it in silence; different, 27000. Here a join
# reaches row 1 twice, and the join filter runs a nested command (rf_bumped updates row
# 3000) before each visit, so the command counter has moved on when the second visit
# finds the statement's own mark. cmax must still be the statement's command, not the
# current one: one write of row 1, and row 3000 bumped twice (0 + 100 + 100).
SELFROW="SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || (SELECT v FROM %s WHERE id = 3000) FROM %s WHERE id = 1"
selfboth "READ COMMITTED UPDATE that reaches its own command's change of a row again, after a nested command, skips it" \
	"ok:UPDATE 1|1:1:200" "" "UPDATE %s SET v = v + 1 FROM (VALUES (1), (2)) x(k) WHERE %s.id = 1 AND rf_bumped('%s', 3000);" "$SELFROW"
selfboth "READ COMMITTED DELETE that reaches its own command's deletion of a row again, after a nested command, skips it" \
	"ok:DELETE 1|0:-1:200" "" "DELETE FROM %s USING (VALUES (1), (2)) x(k) WHERE %s.id = 1 AND rf_bumped('%s', 3000);" "$SELFROW"

# ---- 11. a writer that commits after the precheck (#2425 E4) --------------------------
# a decides to write row 1, and only then does b write it and commit. The table has no
# primary key: with one, a's unique serialization holds the row's identity lock from
# before its publish, and b's UPDATE waits for a instead. On pgcolumnar
# pgcolumnar.row_lock_count_hold = 'publish' pauses a after its precheck found row 1
# live and before it publishes its mark; on heap rf_pause() in a's SET waits for g's
# advisory lock 4243, after a read row 1 and before heap_update. Either way a then waits
# for b and, once b commits, acts on b's version, as heap does: 0 + 1 (b) + 10 (a).
# paused NAME: NAME waits in its hold (Extension) or on an advisory lock
paused() {
	local i got
	for i in $(seq 1 200); do
		got="$(q "SELECT count(*) FROM pg_stat_activity s WHERE s.application_name = 'rf_$1'
		           AND (s.wait_event_type = 'Extension' OR EXISTS (SELECT 1 FROM pg_locks l
		                WHERE l.pid = s.pid AND l.locktype = 'advisory' AND NOT l.granted))")"
		[ "${got:-0}" -gt 0 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}
# onxid NAME: NAME waits for another transaction (an ungranted transactionid lock)
onxid() {
	local i got
	for i in $(seq 1 300); do
		got="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_$1' AND l.locktype = 'transactionid' AND NOT l.granted")"
		[ "${got:-0}" -gt 0 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}
HOLDA="SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'publish';"
UNHOLD="RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
AUP="UPDATE %s SET v = v + 10 + rf_pause() WHERE id = 1;"
# The wait in the flushed-mark check, and a third writer that saw a's mark. b's UPDATE
# ends, so its mark is in the catalog and its shared entry is gone: a publishes and then
# waits for b. c's UPDATE comes now and waits too, on pgcolumnar for a, whose shared mark
# it sees. b commits: a withdraws its mark and follows to b's version; c, once a commits,
# must read row 1 again rather than act on a's withdrawn mark, and follows to a's.
# -> "a:<paused>,<a waits on a transaction>,<a>|c:<c's wait>,<c>|<ROW>"
racewait() {
	local am="$1" t pa xa cw ao co
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am" nopk
	[ "$am" = heap ] && { send g "BEGIN; SELECT pg_advisory_xact_lock(4243);"; sess_sync g "g$N" >/dev/null; }
	[ "$am" = pgcolumnar ] && send a "$HOLDA"
	send a "\\echo <<a$N>>"
	send a "${AUP//%s/$t}"
	send a "\\echo <<ad$N>>"
	pa="$(paused a)"
	send b "BEGIN; ${U1//%s/$t}"
	sess_sync b "bd$N" >/dev/null
	[ "$am" = heap ] && { send g "COMMIT;"; sess_sync g "ge$N" >/dev/null; }
	xa="$(onxid a)"
	send c "\\echo <<c$N>>"
	send c "UPDATE $t SET v = v + 100 WHERE id = 1;"
	send c "\\echo <<cd$N>>"
	cw="$(observe c "cd$N")"
	send b "COMMIT;"
	sess_sync b "be$N" >/dev/null
	sess_sync a "ae$N" >/dev/null
	sess_sync c "ce$N" >/dev/null
	ao="$(span a "a$N" "ad$N")"
	case "$ao" in ok*) ;; *) echo "note: $am arm $N: a's error: $ao" >&2; ao="${ao%% *}" ;; esac
	co="$(span c "c$N" "cd$N")"
	case "$co" in ok*) ;; *) echo "note: $am arm $N: c's error: $co" >&2; co="${co%% *}" ;; esac
	send a "$UNHOLD"
	sess_sync a "au$N" >/dev/null
	echo "a:$pa,$xa,$ao|c:$cw,$co|$(q "${ROW1//%s/$t}")"
}
N=$((N + 1))
check "heap control: READ COMMITTED UPDATE that finds b's committed mark after its precheck, with a third writer waiting on it, updates b's version, and the third updates the last" \
	"$(racewait heap)" "a:yes,yes,ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111"
N=$((N + 1))
check "READ COMMITTED UPDATE that finds b's committed mark after its precheck, with a third writer waiting on it, updates b's version, and the third updates the last" \
	"$(racewait pgcolumnar)" "a:yes,yes,ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111"
# The wait in the publish: b's mark is still in the shared table when a publishes. g
# holds FOR KEY SHARE on row 3000, so b's UPDATE tests row 1's tag and, on pgcolumnar,
# pauses for row_lock_hold_ms at the 'test' hold, after its publish and before its
# statement ends. a's pause ends inside b's: a publishes, finds b's mark and waits for b.
# -> "a:<paused>,<a waits on a transaction>,<a>|<ROW>"
racepublish() {
	local am="$1" t pa xa ao
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am" nopk
	send g "BEGIN; SELECT v FROM $t WHERE id = 3000 FOR KEY SHARE;"
	[ "$am" = heap ] && send g "SELECT pg_advisory_xact_lock(4243);"
	sess_sync g "g$N" >/dev/null
	[ "$am" = pgcolumnar ] && send a "$HOLDA"
	send a "\\echo <<a$N>>"
	send a "${AUP//%s/$t}"
	send a "\\echo <<ad$N>>"
	pa="$(paused a)"
	[ "$am" = pgcolumnar ] && send b "SET pgcolumnar.row_lock_hold_ms = 6000; SET pgcolumnar.row_lock_count_hold = 'test';"
	send b "BEGIN; ${U1//%s/$t}"
	[ "$am" = heap ] && sess_sync b "bd$N" >/dev/null
	[ "$am" = pgcolumnar ] && [ "$(paused b)" != yes ] && pa="$pa,b never paused"
	if [ "$am" = heap ]; then send g "COMMIT;"; sess_sync g "ge$N" >/dev/null; fi
	xa="$(onxid a)"
	send b "COMMIT;"
	sess_sync b "be$N" >/dev/null
	sess_sync a "ae$N" >/dev/null
	ao="$(span a "a$N" "ad$N")"
	case "$ao" in ok*) ;; *) echo "note: $am arm $N: a's error: $ao" >&2; ao="${ao%% *}" ;; esac
	send a "$UNHOLD"
	sess_sync a "au$N" >/dev/null
	send b "$UNHOLD"
	sess_sync b "bu$N" >/dev/null
	[ "$am" = pgcolumnar ] && { send g "COMMIT;"; sess_sync g "ge$N" >/dev/null; }
	echo "a:$pa,$xa,$ao|$(q "${ROW1//%s/$t}")"
}
N=$((N + 1))
check "heap control: READ COMMITTED UPDATE that finds b's open mark in the shared table after its precheck updates b's version once b commits" \
	"$(racepublish heap)" "a:yes,yes,ok:UPDATE 1|1:11"
N=$((N + 1))
check "READ COMMITTED UPDATE that finds b's open mark in the shared table after its precheck updates b's version once b commits" \
	"$(racepublish pgcolumnar)" "a:yes,yes,ok:UPDATE 1|1:11"

# ---- 12. a followed lock holds nothing on the dead version (#2471 review, B1) -----------
# b's non-key UPDATE of row 1 commits while a's READ COMMITTED FOR UPDATE waits for it,
# so a's lock follows to the new version. Heap holds nothing on the version it passed,
# and neither may columnar: a's lock gives back the row tag (class 114, objid the row
# number) and the group pin (class 116, objid the group number) it took on the dead
# version. With a still open:
#   dead:   a's locks on the dead version, read from pg_locks; on heap, a's tuple
#           locks on the old ctid; on pgcolumnar, a's row tag on its row number and
#           its group pin on its group (classid the storage id's low 32 bits);
#   nowait: a third session's FOR UPDATE NOWAIT of row 1, so a holds the new version;
#   then the rewrite: on pgcolumnar c runs compact_rewrite(t, 0.0), which takes each
#   group's pin only if it is free and skips a busy group, and the dead version's
#   group must be gone from the catalog ("retired"); on heap c runs VACUUM (VERBOSE),
#   whose report must say it removed the dead version: "tuples: 1 removed", or, when a
#   read already pruned it to a dead item, "1 dead item identifiers" ("had ... removed",
#   or "have ..." when VACUUM bypassed the index scan).
# A row's item pointer encodes its row number as block * 291 + offset - 1.
# followheld AM -> "<a's wait>|<a>|dead:<n>|nowait:<c>" and, after "#", "<rewrite>|<ROW>"
followheld() {
	local am="$1" t w out orow opage otup ogrp sid dead nw rw ret
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	read -r orow opage otup <<<"$(q "SELECT ((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint || ' ' ||
	        (ctid::text::point)[0]::bigint || ' ' || (ctid::text::point)[1]::bigint FROM $t WHERE id = 1")"
	if [ "$am" = pgcolumnar ]; then
		sid="$(q "SELECT pgcolumnar.get_storage_id('$t')")"
		ogrp="$(q "SELECT group_number FROM pgcolumnar.row_group WHERE storage_id = $sid
		           AND $orow >= first_row_number AND $orow < first_row_number + row_count")"
	fi
	send b "\\echo <<b$N>>"
	send b "BEGIN; ${U1//%s/$t}"
	sess_sync b "bd$N" >/dev/null
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	send b "COMMIT;"
	sess_sync b "be$N" >/dev/null
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	if [ "$am" = pgcolumnar ]; then
		dead="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'advisory'
		             AND l.classid::bigint = $sid % 4294967296
		             AND ((l.objsubid = 114 AND l.objid::bigint = $orow)
		               OR (l.objsubid = 116 AND l.objid::bigint = ${ogrp:--1}))")"
	else
		dead="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'tuple'
		             AND l.relation = '$t'::regclass AND l.page = $opage AND l.tuple = $otup")"
	fi
	send c "\\echo <<c$N>>"
	send c "SELECT v FROM $t WHERE id = 1 FOR UPDATE NOWAIT;"
	send c "\\echo <<cd$N>>"
	sess_sync c "ce$N" >/dev/null
	nw="$(span c "c$N" "cd$N")"
	nw="${nw%% *}"
	send c "\\echo <<r$N>>"
	if [ "$am" = pgcolumnar ]; then
		send c "SELECT pgcolumnar.compact_rewrite('$t', 0.0);"
	else
		send c "VACUUM (VERBOSE) $t;"
	fi
	send c "\\echo <<rd$N>>"
	[ "$(sess_sync c "re$N")" = yes ] || rw="c never finished"
	if [ "$am" = pgcolumnar ]; then
		case "$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = $sid AND group_number = ${ogrp:--1}")" in
			0) ret=retired ;;
			*) ret=kept ;;
		esac
		[ -n "$ogrp" ] || ret="no group"
	else
		case "$(sed -n "/^<<r$N>>\$/,/^<<rd$N>>\$/p" "$W/c.out" | grep -oE 'tuples: 1 removed|have 1 dead item identifiers|had 1 dead item identifiers removed' | head -1)" in
			"") ret=kept ;;
			*) ret=retired ;;
		esac
	fi
	send a "COMMIT;"
	sess_sync a "ac$N" >/dev/null
	echo "$w|$out|dead:$dead|nowait:$nw#${rw:+$rw,}$ret|$(q "${ROW1//%s/$t}")"
}
FH_LOCKS="READ COMMITTED FOR UPDATE that followed an UPDATE to its new version holds no lock on the dead version, and holds the new one"
FH_RETIRE="READ COMMITTED FOR UPDATE that followed an UPDATE to its new version leaves the dead version for a rewrite to retire while it is still open"
N=$((N + 1))
fh="$(followheld heap)"
check "heap control: $FH_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "heap control: $FH_RETIRE" "${fh#*#}" "retired|1:1"
N=$((N + 1))
fh="$(followheld pgcolumnar)"
check "$FH_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "$FH_RETIRE" "${fh#*#}" "retired|1:1"

# ---- 13. a lock that followed a key UPDATE holds nothing on the dead versions -----------
# (#2515, jdatcmd: give the pins back, as B1 asks of phase 1.) The same reads as section
# 12, behind b's key UPDATE away and back (KU2), so the chain has two dead versions, the
# old row and the version with id 0, each in its own row group. "dead" now counts a's
# locks on every version but the live one: on pgcolumnar a's row tags (114) on any row
# but the new version's and its group pins (116) on any group but the new version's
# group; on heap a's tuple locks on any ctid but the new one. The rewrite must retire
# the old row's group, as in section 12. The groups b's UPDATEs wrote hold one row
# each, so the dead versions there leave a group fully deleted: compact_rewrite leaves
# such a group to pgcolumnar.compact, which takes no pin, so there only "dead" can see
# a pin a kept. Two shapes:
#   FOR UPDATE waits for b's key UPDATE and follows its pointer (PgColumnarTupleLockLive);
#   FOR KEY SHARE skips b's non-key UPDATE, follows its pointer, waits for b's key UPDATE
#   of that version, and is handed back to follow on (pgcolumnar_follow_forward, #2425 B):
#   a hand-back must give back the group pins the follow took, not only the tags.
# followkey AM BSQL MODE -> "<a's wait>|<a>|dead:<n>|nowait:<c>" and, after "#",
# "<rewrite>|<ROW>"
followkey() {
	local am="$1" bsql="$2" mode="$3" t w out orow ogrp sid nrow npage ntup ngrp dead nw rw ret
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	orow="$(q "SELECT ((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint FROM $t WHERE id = 1")"
	if [ "$am" = pgcolumnar ]; then
		sid="$(q "SELECT pgcolumnar.get_storage_id('$t')")"
		ogrp="$(q "SELECT group_number FROM pgcolumnar.row_group WHERE storage_id = $sid
		           AND $orow >= first_row_number AND $orow < first_row_number + row_count")"
	fi
	send b "BEGIN; ${bsql//%s/$t}"
	sess_sync b "bd$N" >/dev/null
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "SELECT v FROM $t WHERE id = 1 FOR $mode;"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	send b "COMMIT;"
	sess_sync b "be$N" >/dev/null
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	read -r nrow npage ntup <<<"$(q "SELECT ((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint || ' ' ||
	        (ctid::text::point)[0]::bigint || ' ' || (ctid::text::point)[1]::bigint FROM $t WHERE id = 1")"
	if [ "$am" = pgcolumnar ]; then
		ngrp="$(q "SELECT group_number FROM pgcolumnar.row_group WHERE storage_id = $sid
		           AND $nrow >= first_row_number AND $nrow < first_row_number + row_count")"
		dead="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'advisory'
		             AND l.classid::bigint = $sid % 4294967296
		             AND ((l.objsubid = 114 AND l.objid::bigint <> ${nrow:--1})
		               OR (l.objsubid = 116 AND l.objid::bigint <> ${ngrp:--1}))")"
	else
		dead="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'tuple' AND l.relation = '$t'::regclass
		             AND NOT (l.page = ${npage:--1} AND l.tuple = ${ntup:--1})")"
	fi
	send c "\\echo <<c$N>>"
	send c "SELECT v FROM $t WHERE id = 1 FOR UPDATE NOWAIT;"
	send c "\\echo <<cd$N>>"
	sess_sync c "ce$N" >/dev/null
	nw="$(span c "c$N" "cd$N")"
	nw="${nw%% *}"
	send c "\\echo <<r$N>>"
	if [ "$am" = pgcolumnar ]; then
		send c "SELECT pgcolumnar.compact_rewrite('$t', 0.0);"
	else
		send c "VACUUM (VERBOSE) $t;"
	fi
	send c "\\echo <<rd$N>>"
	[ "$(sess_sync c "re$N")" = yes ] || rw="c never finished"
	if [ "$am" = pgcolumnar ]; then
		case "$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = $sid AND group_number = ${ogrp:--1}")" in
			0) ret=retired ;;
			*) ret=kept ;;
		esac
		[ -n "$ogrp" ] && [ "$ogrp" != "$ngrp" ] || ret="no group"
	else
		case "$(sed -n "/^<<r$N>>\$/,/^<<rd$N>>\$/p" "$W/c.out" | grep -oE 'tuples: [1-9][0-9]* removed|have [1-9][0-9]* dead item identifiers|had [1-9][0-9]* dead item identifiers removed' | head -1)" in
			"") ret=kept ;;
			*) ret=retired ;;
		esac
	fi
	send a "COMMIT;"
	sess_sync a "ac$N" >/dev/null
	echo "$w|$out|dead:$dead|nowait:$nw#${rw:+$rw,}$ret|$(q "${ROW1//%s/$t}")"
}
FK_LOCKS="READ COMMITTED FOR UPDATE that followed a key UPDATE to its new version holds no lock on the dead versions, and holds the new one"
FK_RETIRE="READ COMMITTED FOR UPDATE that followed a key UPDATE to its new version leaves the dead versions for a rewrite to retire while it is still open"
FKH_LOCKS="READ COMMITTED FOR KEY SHARE that followed a non-key UPDATE and then a key UPDATE to the new version holds no lock on the dead versions, and holds the new one"
FKH_RETIRE="READ COMMITTED FOR KEY SHARE that followed a non-key UPDATE and then a key UPDATE to the new version leaves the dead versions for a rewrite to retire while it is still open"
FKH2_LOCKS="READ COMMITTED FOR KEY SHARE that followed two non-key UPDATEs and then a key UPDATE to the new version holds no lock on the dead versions, and holds the new one"
FKH2_RETIRE="READ COMMITTED FOR KEY SHARE that followed two non-key UPDATEs and then a key UPDATE to the new version leaves the dead versions for a rewrite to retire while it is still open"
KUH="$U1 UPDATE %s SET id = 0 WHERE id = 1; UPDATE %s SET id = 1 WHERE id = 0;"
# The hand-back passes two versions here, so it holds two pins to give back: a
# give-back of only the first leaves one (#2515 review, B1, HBPINONE).
KUH2="$U1 $U1 UPDATE %s SET id = 0 WHERE id = 1; UPDATE %s SET id = 1 WHERE id = 0;"
N=$((N + 1))
fh="$(followkey heap "$KU2" "UPDATE")"
check "heap control: $FK_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "heap control: $FK_RETIRE" "${fh#*#}" "retired|1:1"
N=$((N + 1))
fh="$(followkey pgcolumnar "$KU2" "UPDATE")"
check "$FK_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "$FK_RETIRE" "${fh#*#}" "retired|1:1"
N=$((N + 1))
fh="$(followkey heap "$KUH" "KEY SHARE")"
check "heap control: $FKH_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "heap control: $FKH_RETIRE" "${fh#*#}" "retired|1:1"
N=$((N + 1))
fh="$(followkey pgcolumnar "$KUH" "KEY SHARE")"
check "$FKH_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "$FKH_RETIRE" "${fh#*#}" "retired|1:1"
N=$((N + 1))
fh="$(followkey heap "$KUH2" "KEY SHARE")"
check "heap control: $FKH2_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "heap control: $FKH2_RETIRE" "${fh#*#}" "retired|1:1"
N=$((N + 1))
fh="$(followkey pgcolumnar "$KUH2" "KEY SHARE")"
check "$FKH2_LOCKS" "${fh%%#*}" "waits|ok:1|dead:0|nowait:55P03"
check "$FKH2_RETIRE" "${fh#*#}" "retired|1:1"

# ---- 15. a writer inside a rewrite's pin window (#2425 E2, #2471 review) ---------------
# compact_rewrite takes its groups' pins (class 116) in pin_rewrite_groups, holding the
# storage-row lock and every group lock, and keeps all of them to commit. It retires the
# old group only after it has written the moved rows and their index entries. A writer
# that reaches row 1 in between meets no mark and no deleted catalog row: its
# flushed-mark check (E1) reads the row dirty and finds no xmax, so only its pass through
# the group's pin (E2, in pgcolumnar_write_live) waits for the rewrite. Without the pass
# it marks the row, then waits for the storage-row or group lock the rewrite holds, and
# its flush finds the group retired: 40001, where heap follows the moved row.
# b's rewrite stops in that window: the table has an index on rf_hold(v), which, with
# rf.pause set in b only, waits for g's advisory lock 4244. So b stops in its index entry
# for the first row it moves, after its pins and before it retires the group. Heap's
# control is the non-key UPDATE of the same rows, which may stop in the same index or
# finish; either way a waits for b. a's statement reaches row 1 while b is stopped; g
# then lets b go, b commits, and a acts on the moved row.
#   paused: on pgcolumnar, b waits for lock 4244, has not yet retired row 1's group
#           (its row_group row has no xmax of b's), and holds row 1's group pin in
#           AccessExclusive (a premise);
#   class:  on pgcolumnar, the lock a waits for: 116 is the group pin.
# pinwin AM ASQL -> "<a's wait>|<a's outcome>|<ROW>#<paused>|<class>"
PWPRE="DELETE FROM %s WHERE id BETWEEN 2 AND 900; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 1; CREATE INDEX %s_h ON %s (rf_hold(v));"
pinwin() {
	local am="$1" asql="$2" t i w out paused="-" cls="-" sid="" grp="" got
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "${PWPRE//%s/$t}"
	sess_sync a "p$N" >/dev/null
	if [ "$am" = pgcolumnar ]; then
		sid="$(q "SELECT pgcolumnar.get_storage_id('$t')")"
		grp="$(q "SELECT group_number FROM pgcolumnar.row_group WHERE storage_id = $sid
		          AND (SELECT ((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint FROM $t WHERE id = 1)
		              BETWEEN first_row_number AND first_row_number + row_count - 1")"
	fi
	send g "BEGIN; SELECT pg_advisory_xact_lock(4244);"
	sess_sync g "g$N" >/dev/null
	send b "\\echo <<b$N>>"
	send b "SET rf.pause = 'on'; BEGIN; SELECT rf_rewrite('$t') >= 0; INSERT INTO ${t}_ct SELECT ctid FROM $t WHERE id = 1;"
	send b "\\echo <<bd$N>>"
	for i in $(seq 1 200); do
		seen b "bd$N" && break
		got="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_b' AND l.locktype = 'advisory' AND NOT l.granted
		             AND l.objid = 4244 AND l.objsubid = 1")"
		[ "${got:-0}" -gt 0 ] && break
		sleep 0.05
	done
	if [ "$am" = pgcolumnar ]; then
		paused="$(q "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		               WHERE s.application_name = 'rf_b' AND l.locktype = 'advisory' AND NOT l.granted
		                 AND l.objid = 4244 AND l.objsubid = 1)
		             AND EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		               WHERE s.application_name = 'rf_b' AND l.locktype = 'advisory' AND l.granted
		                 AND l.objsubid = 116 AND l.mode = 'AccessExclusiveLock'
		                 AND l.classid::bigint = $sid % 4294967296 AND l.objid::bigint = ${grp:--1})
		             AND EXISTS (SELECT 1 FROM pgcolumnar.row_group r
		               WHERE r.storage_id = $sid AND r.group_number = ${grp:--1}
		                 AND r.xmax <> (SELECT backend_xid FROM pg_stat_activity WHERE application_name = 'rf_b'))
		             THEN 'yes' ELSE 'no' END")"
	fi
	send a "\\echo <<a$N>>"
	send a "${asql//%s/$t}"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	if [ "$am" = pgcolumnar ]; then
		for i in $(seq 1 100); do
			cls="$(q "SELECT coalesce(string_agg(CASE WHEN l.locktype = 'advisory' THEN l.objsubid::text ELSE l.locktype END, ','), 'none')
			          FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rf_a' AND NOT l.granted")"
			[ "$cls" = 116 ] && break
			sleep 0.05
		done
	fi
	send g "COMMIT;"
	sess_sync g "ge$N" >/dev/null
	[ "$(sess_sync b "bs$N")" = yes ] || w="$w,b never finished"
	send b "COMMIT; RESET rf.pause;"
	sess_sync b "be$N" >/dev/null
	case "$(span b "b$N" "bd$N")" in ok*) ;; *) w="$w,b failed: $(span b "b$N" "bd$N")" ;; esac
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	echo "$w|$out|$(q "$(sed "s/%s/$t/g" <<<"${RWROW//KEY/1}")")#$paused|$cls"
}
PW_U="READ COMMITTED UPDATE of a row whose group an open compact_rewrite has pinned but not yet retired updates the moved row once it commits"
PW_D="READ COMMITTED DELETE of a row whose group an open compact_rewrite has pinned but not yet retired deletes the moved row once it commits"
PW_PREMISE="premise (pin window): compact_rewrite, stopped in its index entry for the first row it moves, holds row 1's group pin, and its row_group row is not yet deleted"
PW_CLASS="a READ COMMITTED UPDATE and a DELETE of a row whose group an open compact_rewrite has pinned but not yet retired wait for the group's pin"
N=$((N + 1))
pw="$(pinwin heap "UPDATE %s SET v = v + 10 WHERE id = 1;")"
check "heap control: $PW_U" "${pw%%#*}" "waits|ok:UPDATE 1|1:10:moved"
N=$((N + 1))
pwu="$(pinwin pgcolumnar "UPDATE %s SET v = v + 10 WHERE id = 1;")"
check "$PW_U" "${pwu%%#*}" "waits|ok:UPDATE 1|1:10:moved"
N=$((N + 1))
pw="$(pinwin heap "DELETE FROM %s WHERE id = 1;")"
check "heap control: $PW_D" "${pw%%#*}" "waits|ok:DELETE 1|0:-1:moved"
N=$((N + 1))
pwd_="$(pinwin pgcolumnar "DELETE FROM %s WHERE id = 1;")"
check "$PW_D" "${pwd_%%#*}" "waits|ok:DELETE 1|0:-1:moved"
pwu="${pwu#*#}"
pwd_="${pwd_#*#}"
check "$PW_PREMISE" "${pwu%|*},${pwd_%|*}" "yes,yes"
check "$PW_CLASS" "${pwu#*|},${pwd_#*|}" "116,116"

# ---- 16. the same pin window behind a warm liveness memo (#2471 review, B2) -----------
# pgcolumnar_write_live keeps the merged marks of the last group it read (the liveness
# memo) while the xact completion count stands, and answers from them without the pin
# pass (E2). An open rewrite's pins do not move that count. So a transaction whose first
# statement read the group, and whose second reaches a row of it while a rewrite holds
# the group's pin, must still wait for the pin, as section 15's cold statement does.
# a's first statement waits for c's DELETE of row 1 and, once c commits, deletes
# nothing: it read row 1's group at the latest snapshot after c's commit, and holds
# nothing on it. Then b's rewrite takes the group's pin and stops in its index entry for
# the first row it moves (section 15's rf_hold), and a's second statement, in the same
# transaction, writes row 950 of the same group. g lets b go, b commits, and a acts on
# the moved row. Heap's control runs the same steps, but its b, the non-key UPDATE of the
# same rows, does not stop, so it holds row 950 when a reaches it.
#   first:  a's first statement: "<wait>|<outcome>"; the premise wants it to wait for c
#           and change nothing;
#   paused: as section 15's, for row 950's group;
#   same:   a's two statements ran in one transaction (pg_stat_activity.xact_start),
#           and on pgcolumnar rows 1 and 950 share a group;
#   class:  on pgcolumnar, the lock a's second statement waits for (116 is the pin), and
#           the identity buckets it holds then: none, or b could wait for one (#2760).
# pinwarm AM ASQL1 ASQL2 -> "<first>#<a's wait>|<a's outcome>|<ROW 950>#<paused>|<class>|<same>"
PWWPRE="DELETE FROM %s WHERE id BETWEEN 2 AND 900; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 950; CREATE INDEX %s_h ON %s (rf_hold(v));"
pinwarm() {
	local am="$1" s1="$2" s2="$3" t i w1 o1 x1 x2 g1="" w out paused="-" cls="-" same sid="" grp="" got
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "${PWWPRE//%s/$t}"
	sess_sync a "p$N" >/dev/null
	if [ "$am" = pgcolumnar ]; then
		sid="$(q "SELECT pgcolumnar.get_storage_id('$t')")"
		for i in 950 1; do
			got="$(q "SELECT group_number FROM pgcolumnar.row_group WHERE storage_id = $sid
			          AND (SELECT ((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint FROM $t WHERE id = $i)
			              BETWEEN first_row_number AND first_row_number + row_count - 1")"
			if [ "$i" = 950 ]; then grp="$got"; else g1="$got"; fi
		done
	fi
	send c "\\echo <<c$N>>"
	send c "BEGIN; DELETE FROM $t WHERE id = 1;"
	sess_sync c "cd$N" >/dev/null
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "${s1//%s/$t}"
	send a "\\echo <<ad$N>>"
	w1="$(observe a "ad$N")"
	x1="$(q "SELECT xact_start FROM pg_stat_activity WHERE application_name = 'rf_a'")"
	send c "COMMIT;"
	sess_sync c "ce$N" >/dev/null
	[ "$(sess_sync a "as$N")" = yes ] || w1="$w1,a never finished"
	o1="$(span a "a$N" "ad$N")"
	send g "BEGIN; SELECT pg_advisory_xact_lock(4244);"
	sess_sync g "g$N" >/dev/null
	send b "\\echo <<b$N>>"
	# on heap b does not stop: stopped at the first row it moves, it would not yet hold
	# row 950, which a would then update first
	[ "$am" = pgcolumnar ] && send b "SET rf.pause = 'on';"
	send b "BEGIN; SELECT rf_rewrite('$t') >= 0; INSERT INTO ${t}_ct SELECT ctid FROM $t WHERE id = 950;"
	send b "\\echo <<bd$N>>"
	for i in $(seq 1 200); do
		seen b "bd$N" && break
		got="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_b' AND l.locktype = 'advisory' AND NOT l.granted
		             AND l.objid = 4244 AND l.objsubid = 1")"
		[ "${got:-0}" -gt 0 ] && break
		sleep 0.05
	done
	if [ "$am" = pgcolumnar ]; then
		paused="$(q "SELECT CASE WHEN EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		               WHERE s.application_name = 'rf_b' AND l.locktype = 'advisory' AND NOT l.granted
		                 AND l.objid = 4244 AND l.objsubid = 1)
		             AND EXISTS (SELECT 1 FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		               WHERE s.application_name = 'rf_b' AND l.locktype = 'advisory' AND l.granted
		                 AND l.objsubid = 116 AND l.mode = 'AccessExclusiveLock'
		                 AND l.classid::bigint = $sid % 4294967296 AND l.objid::bigint = ${grp:--1})
		             AND EXISTS (SELECT 1 FROM pgcolumnar.row_group r
		               WHERE r.storage_id = $sid AND r.group_number = ${grp:--1}
		                 AND r.xmax <> (SELECT backend_xid FROM pg_stat_activity WHERE application_name = 'rf_b'))
		             THEN 'yes' ELSE 'no' END")"
	fi
	send a "\\echo <<a2$N>>"
	send a "${s2//%s/$t}"
	send a "\\echo <<a2d$N>>"
	w="$(observe a "a2d$N")"
	x2="$(q "SELECT xact_start FROM pg_stat_activity WHERE application_name = 'rf_a'")"
	if [ "$am" = pgcolumnar ]; then
		for i in $(seq 1 100); do
			cls="$(q "SELECT coalesce(string_agg(CASE WHEN l.locktype = 'advisory' THEN l.objsubid::text ELSE l.locktype END, ','), 'none')
			          FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rf_a' AND NOT l.granted")"
			[ "$cls" = 116 ] && { cls="116/$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
			                                   WHERE s.application_name = 'rf_a' AND l.objsubid = 104 AND l.granted")"; break; }
			sleep 0.05
		done
	fi
	send g "COMMIT;"
	sess_sync g "ge$N" >/dev/null
	[ "$(sess_sync b "bs$N")" = yes ] || w="$w,b never finished"
	send b "COMMIT; RESET rf.pause;"
	sess_sync b "be$N" >/dev/null
	case "$(span b "b$N" "bd$N")" in ok*) ;; *) w="$w,b failed: $(span b "b$N" "bd$N")" ;; esac
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a2$N" "a2d$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	send a "COMMIT;"
	sess_sync a "ac$N" >/dev/null
	same=no
	[ -n "$x1" ] && [ "$x1" = "$x2" ] && { [ "$am" = heap ] || { [ -n "$grp" ] && [ "$grp" = "$g1" ]; }; } && same=yes
	echo "$w1|$o1#$w|$out|$(q "$(sed "s/%s/$t/g" <<<"${RWROW//KEY/950}")")#$paused|$cls|$same"
}
PWW_U="READ COMMITTED UPDATE, in a transaction whose earlier statement read the row's group, of a row whose group an open compact_rewrite has pinned but not yet retired updates the moved row once it commits"
PWW_D="READ COMMITTED DELETE, in a transaction whose earlier statement read the row's group, of a row whose group an open compact_rewrite has pinned but not yet retired deletes the moved row once it commits"
PWW_PREMISE="premise (warm pin window): the transaction's first statement waited for a committed DELETE of row 1 of the group and changed nothing, both statements ran in one transaction on one group, and compact_rewrite, stopped in its index entry, holds the group's pin"
PWW_CLASS="a READ COMMITTED UPDATE and a DELETE, in a transaction whose earlier statement read the row's group, of a row whose group an open compact_rewrite has pinned wait for the group's pin and hold no identity bucket meanwhile"
N=$((N + 1))
pw="$(pinwarm heap "UPDATE %s SET v = v + 10 WHERE id = 1;" "UPDATE %s SET v = v + 10 WHERE id = 950;")"
check "heap control: $PWW_U" "${pw%#*}" "waits|ok:UPDATE 0#waits|ok:UPDATE 1|1:10:moved"
N=$((N + 1))
pwwu="$(pinwarm pgcolumnar "UPDATE %s SET v = v + 10 WHERE id = 1;" "UPDATE %s SET v = v + 10 WHERE id = 950;")"
check "$PWW_U" "$(cut -d'#' -f2 <<<"$pwwu")" "waits|ok:UPDATE 1|1:10:moved"
N=$((N + 1))
pw="$(pinwarm heap "DELETE FROM %s WHERE id = 1;" "DELETE FROM %s WHERE id = 950;")"
check "heap control: $PWW_D" "${pw%#*}" "waits|ok:DELETE 0#waits|ok:DELETE 1|0:-1:moved"
N=$((N + 1))
pwwd="$(pinwarm pgcolumnar "DELETE FROM %s WHERE id = 1;" "DELETE FROM %s WHERE id = 950;")"
check "$PWW_D" "$(cut -d'#' -f2 <<<"$pwwd")" "waits|ok:DELETE 1|0:-1:moved"
check "$PWW_PREMISE" \
	"$(cut -d'#' -f1 <<<"$pwwu"),$(cut -d'|' -f1,3 <<<"${pwwu##*#}")/$(cut -d'#' -f1 <<<"$pwwd"),$(cut -d'|' -f1,3 <<<"${pwwd##*#}")" \
	"waits|ok:UPDATE 0,yes|yes/waits|ok:DELETE 0,yes|yes"
check "$PWW_CLASS" "$(cut -d'|' -f2 <<<"${pwwu##*#}"),$(cut -d'|' -f2 <<<"${pwwd##*#}")" "116/0,116/0"

# ---- 17. a writer inside its unique serialization (#2471 review B1) -------------------
# With a unique index, an UPDATE, and a DELETE that moves a row to another partition,
# serialize on the old row's identity bucket (class 104, PgColumnarSerializeRowNow)
# after the precheck and before the mark is published. pgcolumnar.row_lock_hold_ms
# pauses a writer there, holding the bucket. In serwin b pauses there; a's statement
# then passes its precheck (b has published nothing) and waits on b's bucket. Once b
# commits, a must follow to b's version as heap does, not raise 40001. In serrw a
# pauses before it pins the group (the 'premark' hold) while b's compact_rewrite moves
# the row and commits: a finds the group gone once it has the bucket, and must follow
# the rewrite's map. Heap's controls: a waits for b's open UPDATE; a's
# rf_pause() waits for g while b's non-key UPDATE of the same rows commits.
#   class: on pgcolumnar, the lock a waits for while b pauses (104, the bucket);
#   held:  a's identity buckets once its statement ends, its transaction open: none. The
#          dead version's went back when a followed, and the new one's once a had
#          published its mark (#2760).
# serwin AM KIND ASQL ROW -> "<a's wait>|<a's outcome>|<ROW>#<class>|<held>"
serwin() {
	local am="$1" kind="$2" asql="$3" row="$4" t w out cls="-" held="-" i extra=""
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am" "$kind"
	[ "$am" = pgcolumnar ] && send b "SET pgcolumnar.row_lock_hold_ms = 3000;"
	send b "\\echo <<b$N>>"
	send b "BEGIN; ${U1//%s/$t}"
	send b "\\echo <<bd$N>>"
	if [ "$am" = pgcolumnar ]; then
		[ "$(paused b)" = yes ] || extra=",b never paused"
	else
		sess_sync b "bs$N" >/dev/null
	fi
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "${asql//%s/$t}"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")$extra"
	if [ "$am" = pgcolumnar ]; then
		for i in $(seq 1 40); do
			cls="$(q "SELECT coalesce(string_agg(CASE WHEN l.locktype = 'advisory' THEN l.objsubid::text ELSE l.locktype END, ','), 'none')
			          FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rf_a' AND NOT l.granted")"
			[ "$cls" = 104 ] && break
			sleep 0.05
		done
	fi
	[ "$(sess_sync b "bs2$N")" = yes ] || w="$w,b never finished"
	send b "COMMIT; RESET pgcolumnar.row_lock_hold_ms;"
	sess_sync b "be$N" >/dev/null
	case "$(span b "b$N" "bd$N")" in ok*) ;; *) w="$w,b failed: $(span b "b$N" "bd$N")" ;; esac
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	[ "$am" = pgcolumnar ] && held="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
	                                     WHERE s.application_name = 'rf_a' AND l.locktype = 'advisory' AND l.objsubid = 104 AND l.granted")"
	send a "COMMIT;"
	sess_sync a "ac$N" >/dev/null
	echo "$w|$out|$(q "${row//%s/$t}")#$cls|$held"
}
SW_U="READ COMMITTED UPDATE waiting in its unique serialization for an UPDATE that commits updates the new version"
SW_M="READ COMMITTED UPDATE that moves the row to another partition, waiting in its unique serialization for an UPDATE that commits, moves the new version"
SW_PREMISE="premise (unique window): a waits for b's identity bucket (class 104) while b pauses in its unique serialization, before its publish"
SW_HELD="a READ COMMITTED UPDATE and a partition move that followed out of their unique serialization hold no identity bucket, neither the dead version's nor the new one's (#2760)"
MROW="SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || coalesce(min(id), -1) FROM %s WHERE id IN (1, 4001)"
N=$((N + 1))
sw="$(serwin heap "" "$AU" "$ROW1")"
check "heap control: $SW_U" "${sw%%#*}" "waits|ok:UPDATE 1|1:11"
N=$((N + 1))
swu="$(serwin pgcolumnar "" "$AU" "$ROW1")"
check "$SW_U" "${swu%%#*}" "waits|ok:UPDATE 1|1:11"
N=$((N + 1))
sw="$(serwin heap part "UPDATE %s SET id = id + 4000 WHERE id = 1;" "$MROW")"
check "heap control: $SW_M" "${sw%%#*}" "waits|ok:UPDATE 1|1:1:4001"
N=$((N + 1))
swm="$(serwin pgcolumnar part "UPDATE %s SET id = id + 4000 WHERE id = 1;" "$MROW")"
check "$SW_M" "${swm%%#*}" "waits|ok:UPDATE 1|1:1:4001"
swu="${swu#*#}"
swm="${swm#*#}"
check "$SW_PREMISE" "${swu%|*},${swm%|*}" "104,104"
check "$SW_HELD" "${swu#*|},${swm#*|}" "0,0"

# serrw AM -> "a:<paused>,<b finished inside a's pause>|<a's outcome>|<RWROW>"
serrw() {
	local am="$1" t pa inside out
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	send a "DELETE FROM $t WHERE id BETWEEN 2 AND 900; CREATE TABLE ${t}_ct AS SELECT ctid AS c FROM $t WHERE id = 1;"
	sess_sync a "p$N" >/dev/null
	if [ "$am" = heap ]; then
		send g "BEGIN; SELECT pg_advisory_xact_lock(4243);"
		sess_sync g "g$N" >/dev/null
		send a "\\echo <<a$N>>"
		send a "${AUP//%s/$t}"
	else
		send a "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'premark';"
		send a "\\echo <<a$N>>"
		send a "${AU//%s/$t}"
	fi
	send a "\\echo <<ad$N>>"
	pa="$(paused a)"
	send b "SELECT rf_rewrite('$t') >= 0; INSERT INTO ${t}_ct SELECT ctid FROM $t WHERE id = 1;"
	sess_sync b "bd$N" >/dev/null
	if seen a "ad$N"; then inside=no; else inside=yes; fi
	[ "$am" = heap ] && { send g "COMMIT;"; sess_sync g "ge$N" >/dev/null; }
	[ "$(sess_sync a "ae$N")" = yes ] || pa="$pa,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	send a "RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "au$N" >/dev/null
	echo "a:$pa,$inside|$out|$(q "$(sed "s/%s/$t/g" <<<"${RWROW//KEY/1}")")"
}
SR_U="READ COMMITTED UPDATE of a table with a primary key, paused after its check of the row and before it pins the row's group while a compact_rewrite moves the row and commits, updates the moved row"
N=$((N + 1))
check "heap control: $SR_U" "$(serrw heap)" "a:yes,yes|ok:UPDATE 1|1:10:moved"
N=$((N + 1))
check "$SR_U" "$(serrw pgcolumnar)" "a:yes,yes|ok:UPDATE 1|1:10:moved"

# ---- 18. a row lock's holder writes the row another writer waits on (#2471, B3) --------
# A writer publishes its mark and then tests the row's tag (section 4 of #2095). When
# a transaction holds that tag, the writer waits for it; if the holder then writes the
# row itself, it found the writer's mark and waited for the writer, and on a table with
# a unique index for the writer's identity bucket too: a cycle, 40P01. Heap's locker
# updates the row it locked and the writer, once the locker commits, follows to the new
# version. Each arm runs on a table with a primary key and on one without.
#   lockwrite: a locks row 1 FOR UPDATE; c's UPDATE waits on it; a updates row 1.
#   followwrite: a's UPDATE waits for b's, follows to b's version and locks it, then
#     stops in its recheck (rf_peek() waits for g); c's UPDATE of b's version waits on
#     a's lock; g lets a go and a updates b's version. This is the shape plain
#     contention takes (4 sessions x 30 UPDATEs of one row).
#   testwrite: as lockwrite, but on pgcolumnar c pauses at the 'test' hold, after its
#     publish and before its tag test, so a's UPDATE meets c's published mark.
#   testdel: as testwrite, but c DELETEs the row: a's UPDATE takes c's mark over, and
#     c, once a commits, must see the mark is no longer its own and follow.
# -> "<c waits or paused>|a:<a's outcome>|c:<c's outcome>|<ROW>"
lockwrite() {
	local am="$1" kind="$2" shape="$3" t cw ao co cstmt="$AU" held=no mode=UPDATE ahold=no
	t="rf${N}_${am:0:1}"
	case "$shape" in testdel | refuseddel | refusedks) cstmt="DELETE FROM %s WHERE id = 1;" ;; esac
	case "$shape" in test | testdel | refused*) [ "$am" = pgcolumnar ] && held=yes ;; esac
	case "$shape" in refused*) [ "$am" = pgcolumnar ] && ahold=yes ;; esac
	[ "$shape" = refusedks ] && mode="KEY SHARE"
	fresh "$t" "$am" "$kind"
	if [ "$shape" = follow ]; then
		send b "BEGIN; ${U1//%s/$t}"
		sess_sync b "bd$N" >/dev/null
		send a "\\echo <<a$N>>"
		send a "UPDATE $t SET v = v + 10 + rf_peek() WHERE id = 1;"
		send a "\\echo <<ad$N>>"
		[ "$(observe a "ad$N")" = waits ] && cw=yes || cw=no
		send g "BEGIN; SELECT pg_advisory_xact_lock(4245);"
		sess_sync g "g$N" >/dev/null
		send b "COMMIT;"
		sess_sync b "be$N" >/dev/null
		[ "$(paused a)" = yes ] || cw="$cw,a never stopped in its recheck"
	else
		send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR $mode;"
		sess_sync a "l$N" >/dev/null
	fi
	[ "$held" = yes ] && \
		send c "SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'test';"
	send c "\\echo <<c$N>>"
	send c "${cstmt//%s/$t}"
	send c "\\echo <<cd$N>>"
	if [ "$held" = yes ]; then
		[ "$(paused c)" = yes ] && cw=yes || cw=no
	else
		[ "$(observe c "cd$N")" = waits ] && cw="${cw:+$cw,}yes" || cw="${cw:+$cw,}no"
	fi
	if [ "$shape" = follow ]; then
		send g "COMMIT;"
		sess_sync g "ge$N" >/dev/null
	else
		[ "$ahold" = yes ] && \
			send a "SET pgcolumnar.row_lock_hold_ms = 6000; SET pgcolumnar.row_lock_count_hold = 'refused';"
		send a "\\echo <<a$N>>"
		send a "UPDATE $t SET v = v + 10 WHERE id = 1;"
		send a "\\echo <<ad$N>>"
		[ "$ahold" = yes ] && { [ "$(paused a)" = yes ] || cw="$cw,a never paused"; }
	fi
	[ "$(sess_sync a "ae$N")" = yes ] || cw="$cw,a never finished"
	[ "$shape" = follow ] || { send a "COMMIT;"; sess_sync a "ac$N" >/dev/null; }
	[ "$(sess_sync c "ce$N")" = yes ] || cw="$cw,c never finished"
	ao="$(span a "a$N" "ad$N")"
	case "$ao" in ok*) ;; *) echo "note: $am arm $N: a's error: $ao" >&2; ao="${ao%% *}" ;; esac
	co="$(span c "c$N" "cd$N")"
	case "$co" in ok*) ;; *) echo "note: $am arm $N: c's error: $co" >&2; co="${co%% *}" ;; esac
	send c "$UNHOLD"
	sess_sync c "cu$N" >/dev/null
	send a "$UNHOLD"
	sess_sync a "au$N" >/dev/null
	echo "$cw|a:$ao|c:$co|$(q "${ROW1//%s/$t}")"
}
LW_LOCK="READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, while another UPDATE waits on that lock, updates it, and the other then updates the new version"
LW_FOLLOW="READ COMMITTED UPDATE that followed an UPDATE to its new version and locked it, while a third UPDATE waits on that lock, updates it, and the third then updates the last version"
LW_TEST="READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, while another UPDATE has published its mark and not yet tested the lock, updates it, and the other then updates the new version"
for lw in "lock|$LW_LOCK|yes|1:20" "follow|$LW_FOLLOW|yes,yes|1:21" "test|$LW_TEST|yes|1:20"; do
	IFS='|' read -r shape name cwant rwant <<<"$lw"
	for kind in "" nopk; do
		sfx=""
		[ "$kind" = nopk ] && sfx=" (no primary key)"
		arm="$name$sfx"
		N=$((N + 1))
		check "heap control: $arm" "$(lockwrite heap "$kind" "$shape")" "$cwant|a:ok:UPDATE 1|c:ok:UPDATE 1|$rwant"
		N=$((N + 1))
		check "$arm" "$(lockwrite pgcolumnar "$kind" "$shape")" "$cwant|a:ok:UPDATE 1|c:ok:UPDATE 1|$rwant"
	done
done
LW_TESTDEL="READ COMMITTED DELETE of a row another transaction locked FOR UPDATE, published and not yet tested when that transaction updates the row, then deletes the new version"
for kind in "" nopk; do
	sfx=""
	[ "$kind" = nopk ] && sfx=" (no primary key)"
	arm="$LW_TESTDEL$sfx"
	N=$((N + 1))
	check "heap control: $arm" "$(lockwrite heap "$kind" testdel)" "yes|a:ok:UPDATE 1|c:ok:DELETE 1|0:-1"
	N=$((N + 1))
	check "$arm" "$(lockwrite pgcolumnar "$kind" testdel)" "yes|a:ok:UPDATE 1|c:ok:DELETE 1|0:-1"
done

# ---- 19. the writer whose mark refused the holder's publish takes it back (#2471, B5) --
# As testwrite, but on pgcolumnar a pauses at the 'refused' hold, after c's published
# mark refused a's publish and before a looks that mark up. c's own pause ends inside
# a's: c's tag test meets a's lock, so c takes its mark back and waits for that lock.
# a's lookup then finds no mark. Waiting for c's transaction would close a cycle
# (40P01), so a publishes again. No primary key: with one, a's unique serialization
# waits for c's identity bucket before it publishes, and c gives the bucket back with
# its mark, so a's publish meets no mark.
#   refused:    a locks row 1 FOR UPDATE, c UPDATEs it;
#   refuseddel: a locks row 1 FOR UPDATE, c DELETEs it;
#   refusedks:  a locks row 1 FOR KEY SHARE, which a DELETE's test meets, c DELETEs it,
#               and a's UPDATE of v is a non-key UPDATE.
LW_REFUSED="READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, whose publish another UPDATE's mark refused and which that UPDATE then took back, updates it, and the other then updates the new version (no primary key)"
LW_REFUSEDDEL="READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, whose publish a DELETE's mark refused and which that DELETE then took back, updates it, and the DELETE then deletes the new version (no primary key)"
LW_REFUSEDKS="READ COMMITTED UPDATE of a row this transaction locked FOR KEY SHARE, whose publish a DELETE's mark refused and which that DELETE then took back, updates it, and the DELETE then deletes the new version (no primary key)"
for lw in "refused|$LW_REFUSED|ok:UPDATE 1|1:20" "refuseddel|$LW_REFUSEDDEL|ok:DELETE 1|0:-1" \
	"refusedks|$LW_REFUSEDKS|ok:DELETE 1|0:-1"; do
	IFS='|' read -r shape name cwant rwant <<<"$lw"
	N=$((N + 1))
	check "heap control: $name" "$(lockwrite heap nopk "$shape")" "yes|a:ok:UPDATE 1|c:$cwant|$rwant"
	N=$((N + 1))
	check "$name" "$(lockwrite pgcolumnar nopk "$shape")" "yes|a:ok:UPDATE 1|c:$cwant|$rwant"
done

# ---- 20. a writer that commits between the precheck and the publish (#2471, B6) ------
# a decides to write row 1; on pgcolumnar the 'publish' hold pauses it after its
# precheck found row 1 live and before it publishes its mark, on heap rf_pause() waits
# for g's advisory lock 4243. b's UPDATE of row 1 commits inside that pause, so a's
# publish finds no open mark and no open writer in the catalog. Heap's a follows to b's
# version: 0 + 1 (b) + 10 (a), or deletes it. With a primary key b's UPDATE serializes
# on the row's identity bucket, which a's UPDATE holds from before its pause, so b
# waits for a there instead: that arm is a control, the same row either way.
# -> "a:<paused>|<a's outcome>|<ROW>"
commitwin() {
	local am="$1" kind="$2" stmt="$3" t pa ao
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am" "$kind"
	if [ "$am" = heap ]; then
		send g "BEGIN; SELECT pg_advisory_xact_lock(4243);"
		sess_sync g "g$N" >/dev/null
	else
		send a "$HOLDA"
	fi
	send a "\\echo <<a$N>>"
	send a "${stmt//%s/$t}"
	send a "\\echo <<ad$N>>"
	pa="$(paused a)"
	send b "UPDATE $t SET v = v + 1 WHERE id = 1;"
	sess_sync b "bd$N" >/dev/null
	[ "$am" = heap ] && { send g "COMMIT;"; sess_sync g "ge$N" >/dev/null; }
	[ "$(sess_sync a "ae$N")" = yes ] || pa="$pa,a never finished"
	ao="$(span a "a$N" "ad$N")"
	case "$ao" in ok*) ;; *) echo "note: $am arm $N: a's error: $ao" >&2; ao="${ao%% *}" ;; esac
	send a "$UNHOLD"
	sess_sync a "au$N" >/dev/null
	echo "a:$pa|$ao|$(q "${ROW1//%s/$t}")"
}
CW_DEL="READ COMMITTED DELETE that passed its precheck before another UPDATE of the row committed deletes the new version"
CW_UPD="READ COMMITTED UPDATE that passed its precheck before another UPDATE of the row committed updates the new version"
for cw in "DELETE FROM %s WHERE id = 1 AND rf_pause() = 0;|$CW_DEL|ok:DELETE 1|0:-1" \
	"$AUP|$CW_UPD|ok:UPDATE 1|1:11"; do
	IFS='|' read -r stmt name owant rwant <<<"$cw"
	for kind in nopk ""; do
		sfx=" (no primary key)"
		[ -z "$kind" ] && sfx=" (primary key)"
		arm="$name$sfx"
		N=$((N + 1))
		check "heap control: $arm" "$(commitwin heap "$kind" "$stmt")" "a:yes|$owant|$rwant"
		N=$((N + 1))
		check "$arm" "$(commitwin pgcolumnar "$kind" "$stmt")" "a:yes|$owant|$rwant"
	done
done

# ---- 21. a writer that meets a committed DELETE after its precheck gives its bucket back
# (#2471 review, E4NOBUCKET) ------------------------------------------------------------
# On a table with a unique index an UPDATE takes the row's identity bucket (class 104)
# before it publishes, and so does a DELETE that moves the row to another partition.
# Here a pauses after its precheck, b's DELETE of row 1 publishes its mark and stays
# open, a's publish meets that mark and waits for b, and b commits. a takes its mark
# back and reports the row deleted: UPDATE 0. With a's transaction still open it must
# hold no lock on the deleted row, as heap's holds none: no identity bucket on
# pgcolumnar, no tuple lock on heap. A kept bucket makes every later writer of a row
# that hashes to it wait for a's commit.
#   upd:  a's UPDATE of v;
#   move: a's UPDATE moves row 1 to the other partition (id 9001).
# -> "a:<paused>,<a waits on a transaction>|<a's outcome>|locks:<n>|<rows 1 and 9001>"
bucketback() {
	local am="$1" shape="$2" t kind="" stmt pa xa ao n
	t="rf${N}_${am:0:1}"
	stmt="UPDATE %s SET v = v + 10 + rf_pause() WHERE id = 1;"
	[ "$shape" = move ] && { kind=part; stmt="UPDATE %s SET id = 9001 + rf_pause() WHERE id = 1;"; }
	fresh "$t" "$am" "$kind"
	if [ "$am" = heap ]; then
		send g "BEGIN; SELECT pg_advisory_xact_lock(4243);"
		sess_sync g "g$N" >/dev/null
	else
		send a "$HOLDA"
	fi
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "${stmt//%s/$t}"
	send a "\\echo <<ad$N>>"
	pa="$(paused a)"
	send b "BEGIN; DELETE FROM $t WHERE id = 1;"
	sess_sync b "bd$N" >/dev/null
	[ "$am" = heap ] && { send g "COMMIT;"; sess_sync g "ge$N" >/dev/null; }
	xa="$(onxid a)"
	send b "COMMIT;"
	sess_sync b "be$N" >/dev/null
	[ "$(sess_sync a "ae$N")" = yes ] || pa="$pa,a never finished"
	ao="$(span a "a$N" "ad$N")"
	case "$ao" in ok*) ;; *) echo "note: $am arm $N: a's error: $ao" >&2; ao="${ao%% *}" ;; esac
	n="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
	        WHERE s.application_name = 'rf_a' AND (l.locktype = 'tuple'
	              OR (l.locktype = 'advisory' AND l.objsubid = 104))")"
	send a "COMMIT; $UNHOLD"
	sess_sync a "au$N" >/dev/null
	echo "a:$pa,$xa|$ao|locks:$n|$(q "${PROW//%s/$t}")"
}
BB_UPD="READ COMMITTED UPDATE on a table with a primary key that met a committed DELETE after its precheck holds no lock on the deleted row"
BB_MOVE="READ COMMITTED UPDATE that moves a row to another partition and met a committed DELETE after its precheck holds no lock on the deleted row"
for bb in "upd|$BB_UPD" "move|$BB_MOVE"; do
	IFS='|' read -r shape name <<<"$bb"
	N=$((N + 1))
	check "heap control: $name" "$(bucketback heap "$shape")" "a:yes,yes|ok:UPDATE 0|locks:0|0:-1"
	N=$((N + 1))
	check "$name" "$(bucketback pgcolumnar "$shape")" "a:yes,yes|ok:UPDATE 0|locks:0|0:-1"
done

# ---- 22. a lock that finds its row deleted holds nothing on it (#2520) ----------------
# A READ COMMITTED FOR UPDATE that finds its row deleted returns no row, as heap does,
# and heap holds no tuple lock on it afterwards. Nor may columnar: a gives back the row
# tag (class 114, objid the row number) and the group pin (class 116, objid the group
# number; class 117, the storage's pin, when the row has no group) it took on the
# deleted version. The table loses ids 2..900 first, so a compact_rewrite moves row 1's
# group (101 live rows) to a new group. Four shapes:
#   delete:   a's FOR UPDATE takes its snapshot and stops at the gate (rf_gate); b's
#             DELETE of row 1 commits; g lets a go, and a finds the row deleted;
#   update:   the same, behind b's committed non-key UPDATE and then its DELETE, so a
#             follows the UPDATE to the new version and finds that deleted (#2425 1);
#   rewrite:  the same, behind b's rf_rewrite (compact_rewrite(t, 0.0); on heap the
#             control's UPDATE of rows 1..1000) and then its DELETE, so a follows the
#             move (#2425 M);
#   keyshare: no gate: b opens, updates row 1's v and deletes the new version; a's FOR
#             KEY SHARE skips the non-key UPDATE, follows it to the new version, waits
#             for b's DELETE of it, and b commits (pgcolumnar_follow_forward).
# With a still open, "held" counts a's locks on the table, read from pg_locks: on heap
# its tuple locks; on pgcolumnar its row tags and pins (classes 114, 116, 117, classid
# the storage id's low 32 bits). The premise reads b's moves and the row: "moved" when
# row 1 had another item pointer before its DELETE, and the count of row 1 after.
# delheld AM SHAPE -> "<a's wait>|<a>|held:<n>" and, after "#", "<moved>|gone:<n>"
delheld() {
	local am="$1" shape="$2" t w out sid held orow nrow mode=UPDATE asql moved
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	psql_run "DELETE FROM $t WHERE id BETWEEN 2 AND 900;" >/dev/null
	[ "$am" = pgcolumnar ] && sid="$(q "SELECT pgcolumnar.get_storage_id('$t')")"
	orow="$(q "SELECT ctid FROM $t WHERE id = 1")"
	nrow="$orow"
	[ "$shape" = keyshare ] && mode="KEY SHARE"
	asql="SELECT v FROM $t WHERE id = 1 AND rf_gate() FOR $mode;"
	if [ "$shape" = keyshare ]; then
		asql="SELECT v FROM $t WHERE id = 1 FOR $mode;"
		send b "\\echo <<b$N>>"
		send b "BEGIN; UPDATE $t SET v = 1 WHERE id = 1; SELECT 'at:' || ctid FROM $t WHERE id = 1; DELETE FROM $t WHERE id = 1;"
		sess_sync b "bd$N" >/dev/null
		nrow="$(sed -n "/^<<b$N>>\$/,/^<<bd$N>>\$/p" "$W/b.out" | sed -n 's/^at://p' | tail -1)"
	else
		send g "BEGIN; SELECT pg_advisory_xact_lock(4242);"
		sess_sync g "g$N" >/dev/null
	fi
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "$asql"
	send a "\\echo <<ad$N>>"
	w="$(observe a "ad$N")"
	if [ "$shape" = keyshare ]; then
		send b "COMMIT;"
		sess_sync b "be$N" >/dev/null
	else
		case "$shape" in
			update) psql_run "UPDATE $t SET v = 1 WHERE id = 1;" >/dev/null ;;
			rewrite) psql_run "SELECT rf_rewrite('$t');" >/dev/null ;;
		esac
		nrow="$(q "SELECT ctid FROM $t WHERE id = 1")"
		psql_run "DELETE FROM $t WHERE id = 1;" >/dev/null
		send g "COMMIT;"
		sess_sync g "ge$N" >/dev/null
	fi
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	if [ "$am" = pgcolumnar ]; then
		held="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'advisory'
		             AND l.classid::bigint = $sid % 4294967296 AND l.objsubid IN (114, 116, 117)")"
	else
		held="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'tuple' AND l.relation = '$t'::regclass")"
	fi
	send a "COMMIT;"
	sess_sync a "ac$N" >/dev/null
	if [ -z "$nrow" ]; then moved="not read"
	elif [ "$nrow" = "$orow" ]; then moved=stayed
	else moved=moved; fi
	echo "$w|$out|held:$held#$moved|gone:$(q "SELECT count(*) FROM $t WHERE id = 1")"
}
DH_DELETE="READ COMMITTED FOR UPDATE that finds its row deleted by a committed DELETE returns no row and holds no lock on it"
DH_UPDATE="READ COMMITTED FOR UPDATE that follows a committed UPDATE to a version a committed DELETE removed returns no row and holds no lock on it"
DH_REWRITE="READ COMMITTED FOR UPDATE that follows a committed compact_rewrite's move to a version a committed DELETE removed returns no row and holds no lock on it"
DH_KEYSHARE="READ COMMITTED FOR KEY SHARE that follows an open non-key UPDATE to a version the same transaction deletes returns no row and holds no lock on it once that commits"
for dh in "delete|stayed|$DH_DELETE" "update|moved|$DH_UPDATE" "rewrite|moved|$DH_REWRITE" "keyshare|moved|$DH_KEYSHARE"; do
	IFS='|' read -r dhshape dhmoved dhname <<<"$dh"
	N=$((N + 1))
	fh="$(delheld heap "$dhshape")"
	check "heap control: $dhname" "${fh%%#*}" "waits|ok|held:0"
	N=$((N + 1))
	fh="$(delheld pgcolumnar "$dhshape")"
	check "premise: b's steps left row 1 $dhmoved and deleted it ($dhshape)" "${fh#*#}" "$dhmoved|gone:0"
	check "$dhname" "${fh%%#*}" "waits|ok|held:0"
done

# The lock without FIND_LAST_VERSION: ON CONFLICT DO UPDATE locks the conflicting row
# with flags 0 and, on TM_Deleted, starts again and inserts. On pgcolumnar
# pgcolumnar.row_lock_count_hold = 'pretag' pauses a's lock before it takes row 1's tag;
# b's DELETE of row 1 then commits, and a finds the row deleted. ('pin', after the tag,
# no longer opens this window: since #2471 a writer that meets a locker's tag takes its
# mark back and waits, so a sees no mark and updates the row.) Heap has no
# pause there, so its control is the same conflict met earlier: b's DELETE is open when
# a's INSERT comes, a waits for it, and b commits. Either way a inserts, and with a
# still open "held" counts its locks on the table, as above.
# onconf AM -> "<a>|held:<n>|<ROW>" and, after "#", "<a paused or waited>"
onconf() {
	local am="$1" t pa out sid held
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	if [ "$am" = pgcolumnar ]; then
		sid="$(q "SELECT pgcolumnar.get_storage_id('$t')")"
		send a "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'pretag';"
	else
		send b "BEGIN; DELETE FROM $t WHERE id = 1;"
		sess_sync b "bd$N" >/dev/null
	fi
	send a "BEGIN;"
	send a "\\echo <<a$N>>"
	send a "INSERT INTO $t VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET v = 5;"
	send a "\\echo <<ad$N>>"
	if [ "$am" = pgcolumnar ]; then
		pa="$(paused a)"
		send b "DELETE FROM $t WHERE id = 1;"
	else
		pa="$(observe a "ad$N")"
		send b "COMMIT;"
	fi
	sess_sync b "be$N" >/dev/null
	[ "$(sess_sync a "ae$N")" = yes ] || pa="$pa,a never finished"
	out="$(span a "a$N" "ad$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	if [ "$am" = pgcolumnar ]; then
		held="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'advisory'
		             AND l.classid::bigint = $sid % 4294967296 AND l.objsubid IN (114, 116, 117)")"
	else
		held="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rf_a' AND l.locktype = 'tuple' AND l.relation = '$t'::regclass")"
	fi
	send a "COMMIT; $UNHOLD"
	sess_sync a "ac$N" >/dev/null
	echo "$out|held:$held|$(q "${ROW1//%s/$t}")#$pa"
}
DH_ONCONF="READ COMMITTED INSERT ... ON CONFLICT DO UPDATE whose lock finds the conflicting row deleted inserts the row and holds no lock on the deleted one"
N=$((N + 1))
fh="$(onconf heap)"
check "heap control: $DH_ONCONF" "${fh%%#*}" "ok:INSERT 0 1|held:0|1:5"
check "premise: heap control: a's INSERT waits for b's open DELETE of the conflicting row" "${fh#*#}" "waits"
N=$((N + 1))
fh="$(onconf pgcolumnar)"
check "premise: a's ON CONFLICT lock pauses before it takes the conflicting row's tag, and b's DELETE commits inside the pause" "${fh#*#}" "yes"
check "$DH_ONCONF" "${fh%%#*}" "ok:INSERT 0 1|held:0|1:5"

# ---- 22b. a row lock reads the row as it was when it found it live (#2719) ----------------
# a waits for b's key UPDATE of row 1 and follows it to the new version, which a's own
# snapshot does not see. a's FOR KEY SHARE does not conflict with an UPDATE that changes no
# key column, so b can commit one while a, holding its lock, has yet to read the row's
# columns. pgcolumnar.row_lock_count_hold = 'live' pauses a there. Heap takes the lock and
# reads the row under one buffer lock, so in its control a is done before b's second UPDATE.
# keylive AM -> "<a's wait>|<a>|<b's second UPDATE>|<count>:<v> of the row" and, after "#",
# whether a was paused before and after b's second UPDATE
keylive() {
	local am="$1" t wait pa="" out upd
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	psql_run "UPDATE $t SET v = 7 WHERE id = 1;" >/dev/null
	send b "BEGIN; UPDATE $t SET id = 5001 WHERE id = 1;"
	sess_sync b "kb$N" >/dev/null
	[ "$am" = pgcolumnar ] && send a "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'live';"
	send a "\\echo <<k$N>>"
	send a "SELECT id || ':' || v FROM $t WHERE v = 7 FOR KEY SHARE;"
	send a "\\echo <<kd$N>>"
	wait="$(observe a "kd$N")"
	send b "COMMIT;"
	if [ "$am" = pgcolumnar ]; then pa="$(paused a)"; else sess_sync a "kh$N" >/dev/null; fi
	send b "\\echo <<u$N>>"
	send b "UPDATE $t SET v = v + 100 WHERE id = 5001;"
	sess_sync b "ud$N" >/dev/null
	[ "$am" = pgcolumnar ] && pa="$pa,$(paused a)"
	[ "$(sess_sync a "ke$N")" = yes ] || wait="$wait,a never finished"
	out="$(span a "k$N" "kd$N")"
	case "$out" in ok*) ;; *) echo "note: $am arm $N: a's error: $out" >&2; out="${out%% *}" ;; esac
	upd="$(span b "u$N" "ud$N")"
	send a "$UNHOLD"
	echo "$wait|$out|$upd|$(q "SELECT count(*) || ':' || coalesce(min(v), -1) FROM $t WHERE id = 5001")#$pa"
}
KEYLIVE="READ COMMITTED FOR KEY SHARE that followed a key UPDATE returns the version it locked, when an UPDATE that changes no key column commits before it reads that version's columns"
N=$((N + 1))
fh="$(keylive heap)"
check "heap control: $KEYLIVE" "${fh%%#*}" "waits|ok:5001:7|ok:UPDATE 1|1:107"
N=$((N + 1))
fh="$(keylive pgcolumnar)"
check "premise: a's FOR KEY SHARE pauses once it found the followed version live, and b's UPDATE of it commits inside the pause" "${fh#*#}" "yes,yes"
check "$KEYLIVE" "${fh%%#*}" "waits|ok:5001:7|ok:UPDATE 1|1:107"

# ---- 23. the map of a recluster whose rows are sparse (#2547 review) -----------------
# rewrite_map_sort places each pair at its old row's slot when the old rows fill at
# least a quarter of their range, and sorts them with qsort otherwise. Here every group
# of 1000 keeps one row in eight, so recluster's 1250 pairs span about 10000 old rows
# and take the qsort branch; k, a permutation of id, makes recluster add them
# shuffled. Each group's map must still cover the group in runs whose offsets ascend
# from 0, and send each kept row's old row number to the row that now holds its id.
# %s_old holds each id's row number before the recluster (a ctid's block x 291 +
# offset - 1). -> "<recluster>|<maps>|<offsets>|<moved rows>" and "<rows mapped
# right>/<rows kept>"
RNUM="((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint"
SPRUNS="WITH r AS (SELECT f.first_row, u.o, u.r, u.i, lead(u.o, 1, f.map_row_count::int) OVER (PARTITION BY f.first_row ORDER BY u.i) AS e
        FROM pgcolumnar.row_forward f, unnest(f.offsets, f.rows) WITH ORDINALITY u(o, r, i)
        WHERE f.map_row_count IS NOT NULL AND f.storage_id = pgcolumnar.get_storage_id('%s'))"
SPSHAPE="$SPRUNS SELECT count(DISTINCT first_row) || '|' || CASE WHEN bool_and(e > o AND (i > 1 OR o = 0)) THEN 'ascend from 0' ELSE 'out of order' END
        || '|' || coalesce(sum(e - o) FILTER (WHERE r >= 0), 0) FROM r"
SPRIGHT="$SPRUNS, n AS (SELECT id, $RNUM AS rn FROM %s)
        SELECT count(*) FILTER (WHERE r.r >= 0 AND r.r + (o.rn - r.first_row - r.o) = n.rn) || '/' || count(*)
        FROM %s_old o JOIN n USING (id) LEFT JOIN r ON o.rn >= r.first_row + r.o AND o.rn < r.first_row + r.e"
sparsemap() {
	local t="rf${N}_p" x
	psql_run "DROP TABLE IF EXISTS $t, ${t}_old CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $t (id int, k int, v int) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO $t SELECT g, (g * 7919) % 10007, 0 FROM generate_series(1, 10000) g;" >/dev/null
	psql_run "DELETE FROM $t WHERE id % 8 <> 0;" >/dev/null
	psql_run "CREATE TABLE ${t}_old AS SELECT id, $RNUM AS rn FROM $t;" >/dev/null
	x="$(q "SELECT pgcolumnar.recluster('$t', 'k')")"
	echo "$x|$(q "${SPSHAPE//%s/$t}")|$(q "${SPRIGHT//%s/$t}")"
}
N=$((N + 1))
got="$(sparsemap)"
check "recluster of a table that keeps one row in eight writes a map for each of its 10 groups, offsets ascending from 0, holding the 1250 rows it moved" \
	"${got%|*}" "10|10|ascend from 0|1250"
check "recluster's map of a table that keeps one row in eight sends each kept row's old row number to the row that now holds its id" \
	"${got##*|}" "1250/1250"

# ---- 24. a row lock and an UPDATE that rolls back under it (#2722) --------------------
# b's open UPDATE changes no key column and its new version is flushed, by the count b runs.
# a's FOR KEY SHARE does not wait for it, but follows it, to lock that version too.
# pgcolumnar.row_lock_count_hold = 'marks' pauses a in each read of who marked a row: first
# in those of row 1's old version, then in that of the new one, once a holds its tag and
# its group's pin as well. b rolls back there, and the new version's group is gone.
# rolledback AM -> "<a>|<count>:<v> of the row" and, after "#", whether a paused there
rolledback() {
	local am="$1" t pa="" i got
	t="rf${N}_${am:0:1}"
	fresh "$t" "$am"
	send b "BEGIN; UPDATE $t SET v = v + 1 WHERE id = 1; SELECT count(*) FROM $t;"
	sess_sync b "rb$N" >/dev/null
	[ "$am" = pgcolumnar ] && send a "SET pgcolumnar.row_lock_hold_ms = 2000; SET pgcolumnar.row_lock_count_hold = 'marks';"
	send a "\\echo <<r$N>>"
	send a "SELECT id || ':' || v FROM $t WHERE id = 1 FOR KEY SHARE;"
	send a "\\echo <<rd$N>>"
	if [ "$am" = pgcolumnar ]; then
		pa=timeout
		for i in $(seq 1 400); do
			got="$(q "SELECT count(*) FROM pg_stat_activity s WHERE s.application_name = 'rf_a' AND s.wait_event_type = 'Extension'
			           AND (SELECT count(*) FROM pg_locks l WHERE l.pid = s.pid AND l.locktype = 'advisory' AND l.granted) >= 4")"
			[ "${got:-0}" -gt 0 ] && { pa=yes; break; }
			sleep 0.05
		done
	else
		sess_sync a "rh$N" >/dev/null
	fi
	send b "ROLLBACK;"
	sess_sync b "rc$N" >/dev/null
	sess_sync a "re$N" >/dev/null
	got="$(span a "r$N" "rd$N")"
	case "$got" in ok*) ;; *) echo "note: $am arm $N: a's error: $got" >&2; got="${got%% *}" ;; esac
	send a "$UNHOLD"
	echo "$got|$(q "SELECT count(*) || ':' || coalesce(min(v), -1) FROM $t WHERE id = 1")#$pa"
}
ROLLEDBACK="FOR KEY SHARE that follows another session's open non-key UPDATE returns the row when that UPDATE rolls back while the lock reads who marked the new version"
N=$((N + 1))
fh="$(rolledback heap)"
check "heap control: $ROLLEDBACK" "${fh%%#*}" "ok:1:0|1:0"
N=$((N + 1))
fh="$(rolledback pgcolumnar)"
check "premise: a's FOR KEY SHARE pauses in its read of who marked the new version, and b rolls back inside the pause" "${fh#*#}" "yes"
check "$ROLLEDBACK" "${fh%%#*}" "ok:1:0|1:0"

sess_close() { send "$1" "\\q"; exec {SFD[$1]}>&-; wait "${SPID[$1]}" 2>/dev/null; }
sess_close a
sess_close b
sess_close c
sess_close g
check "no backend was terminated by a signal" \
	"$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
