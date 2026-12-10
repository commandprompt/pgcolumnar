#!/usr/bin/env bash
#
# BEFORE ROW UPDATE and DELETE triggers on a columnar table give heap's results (#2098).
#
# Before core runs a BEFORE ROW UPDATE or DELETE trigger it locks the row and reads its
# latest version (GetTupleForTrigger calls table_tuple_lock). Until row locks (#2095)
# pgcolumnar_tuple_lock refused every call with 0A000, so every UPDATE or DELETE of a
# table with such a trigger failed. row_locking covers the hard cases: a self-join that
# reaches a row twice, a trigger that advances the command, 27000, and a key-changing
# trigger under FOR KEY SHARE. This suite covers the ordinary shapes: the issue's own
# repro, BEFORE DELETE alone, RETURN NULL, WHEN and UPDATE OF, a trigger that moves the
# primary key or moves a row to another partition, a transition table beside the
# trigger, and 20000 rows. The last arm is the documented READ COMMITTED difference.
#
# Each arm runs twice with the same SQL: in schema bt_heap with every table heap, the
# control, and in schema bt_pgcolumnar with every table columnar (@AM@ in the SQL). One
# psql runs the arm's statements in order and goes on past an error, as a script would.
# The arm's result is each statement's output line, or the SQLSTATE of its error, joined
# with '|'; a statement with no output adds nothing. Both runs must give the same
# result, which is heap's. bt_by_index and bt_by_seq run a count with the planner held
# to an index scan or to a sequential scan, and name the scan the plan used.
#
# The concurrent arm: b updates row 7 and stays open, a's UPDATE of row 7 waits (an
# ungranted lock in pg_locks, polled, never a sleep), b commits. Heap re-reads the row
# and applies a's update on b's version (EvalPlanQual). The columnar design raises 40001
# instead, as docs/limitations.md says (#2425), so that arm is marked "documented
# (#2425)" and expects 40001; it flips when #2425 lands.
#
# Usage:  test/before_row_triggers.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_before_row_triggers.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;
DROP SCHEMA IF EXISTS bt_heap CASCADE; CREATE SCHEMA bt_heap;
DROP SCHEMA IF EXISTS bt_pgcolumnar CASCADE; CREATE SCHEMA bt_pgcolumnar;
CREATE OR REPLACE FUNCTION public.bt_by_index(q text) RETURNS text LANGUAGE plpgsql
	SET enable_seqscan = off SET enable_bitmapscan = off SET pgcolumnar.enable_custom_scan = off AS \$\$
DECLARE p text := ''; l text; r text;
BEGIN
	FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP p := p || l || ' '; END LOOP;
	EXECUTE q INTO r;
	RETURN CASE WHEN p LIKE '%Index%Scan%' THEN 'index' ELSE 'not an index scan' END || ':' || r;
END \$\$;
CREATE OR REPLACE FUNCTION public.bt_by_seq(q text) RETURNS text LANGUAGE plpgsql
	SET enable_indexscan = off SET enable_indexonlyscan = off SET enable_bitmapscan = off AS \$\$
DECLARE p text := ''; l text; r text;
BEGIN
	FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP p := p || l || ' '; END LOOP;
	EXECUTE q INTO r;
	RETURN CASE WHEN p NOT LIKE '%Index%' THEN 'seq' ELSE 'not a seq scan' END || ':' || r;
END \$\$;" >/dev/null 2>&1

# arm AM SQL -> the arm's result, run in schema bt_AM with @AM@ replaced by AM
arm() {
	local am="$1" out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -q -v VERBOSITY=sqlstate 2>&1 <<SQL
SET client_min_messages = warning;
SET search_path = bt_$am, public;
${2//@AM@/$am}
SQL
)"
	sed -E 's/^.*ERROR:  ([0-9A-Z]{5}).*$/\1/' <<<"$out" | paste -sd'|' -
}

# both NAME WANT SQL: the heap control and the columnar run must each give WANT
both() {
	local name="$1"
	check "heap control: $name" "$(arm heap "$3")" "$2"
	check "$name" "$(arm pgcolumnar "$3")" "$2"
}

both "the issue's repro: a BEFORE UPDATE OR DELETE trigger that changes NEW runs on each row, and the UPDATE and the DELETE apply" \
	"1:x!|BEFORE DELETE ROW 2,BEFORE UPDATE ROW 1" "
CREATE TABLE r1 (id int, v text) USING @AM@;
INSERT INTO r1 VALUES (1, 'a'), (2, 'b');
CREATE TABLE r1_log (e text);
CREATE FUNCTION r1_t() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	INSERT INTO r1_log VALUES (TG_WHEN || ' ' || TG_OP || ' ' || TG_LEVEL || ' ' || OLD.id);
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	NEW.v := NEW.v || '!';
	RETURN NEW;
END \$\$;
CREATE TRIGGER r1_b BEFORE UPDATE OR DELETE ON r1 FOR EACH ROW EXECUTE FUNCTION r1_t();
UPDATE r1 SET v = 'x' WHERE id = 1;
DELETE FROM r1 WHERE id = 2;
SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r1;
SELECT string_agg(e, ',' ORDER BY e) FROM r1_log;"
both "a BEFORE DELETE trigger alone sees each deleted row's OLD, and an UPDATE of the table does not run it" \
	"1,3|2,4,5,6|1,3|2:7" "
CREATE TABLE r2 (id int, v int) USING @AM@;
INSERT INTO r2 SELECT g, 0 FROM generate_series(1, 6) g;
CREATE TABLE r2_log (id int);
CREATE FUNCTION r2_t() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN INSERT INTO r2_log VALUES (OLD.id); RETURN OLD; END \$\$;
CREATE TRIGGER r2_d BEFORE DELETE ON r2 FOR EACH ROW EXECUTE FUNCTION r2_t();
WITH d AS (DELETE FROM r2 WHERE id IN (1, 3) RETURNING id) SELECT string_agg(id::text, ',' ORDER BY id) FROM d;
SELECT string_agg(id::text, ',' ORDER BY id) FROM r2;
UPDATE r2 SET v = 7 WHERE id = 2;
SELECT string_agg(id::text, ',' ORDER BY id) FROM r2_log;
SELECT id || ':' || v FROM r2 WHERE id = 2;"
both "a BEFORE DELETE trigger that returns NULL skips its rows: they stay, and only the others are deleted" \
	"1,3|2,4,5,6" "
CREATE TABLE r3 (id int, v int) USING @AM@;
INSERT INTO r3 SELECT g, 0 FROM generate_series(1, 6) g;
CREATE FUNCTION r3_t() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN IF OLD.id % 2 = 0 THEN RETURN NULL; END IF; RETURN OLD; END \$\$;
CREATE TRIGGER r3_d BEFORE DELETE ON r3 FOR EACH ROW EXECUTE FUNCTION r3_t();
WITH d AS (DELETE FROM r3 WHERE id <= 4 RETURNING id) SELECT string_agg(id::text, ',' ORDER BY id) FROM d;
SELECT string_agg(id::text, ',' ORDER BY id) FROM r3;"
both "a BEFORE UPDATE trigger that returns NULL skips its rows: they keep their values, and only the others change" \
	"1,3,5|1:9,2:0,3:9,4:0,5:9,6:0" "
CREATE TABLE r4 (id int, v int) USING @AM@;
INSERT INTO r4 SELECT g, 0 FROM generate_series(1, 6) g;
CREATE FUNCTION r4_t() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN IF OLD.id % 2 = 0 THEN RETURN NULL; END IF; RETURN NEW; END \$\$;
CREATE TRIGGER r4_u BEFORE UPDATE ON r4 FOR EACH ROW EXECUTE FUNCTION r4_t();
WITH u AS (UPDATE r4 SET v = 9 RETURNING id) SELECT string_agg(id::text, ',' ORDER BY id) FROM u;
SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r4;"
both "a BEFORE UPDATE trigger with WHEN (OLD.id > 2) runs only on the rows its condition holds for" \
	"1:1,2:1,3:101,4:101" "
CREATE TABLE r5 (id int, a int, b int) USING @AM@;
INSERT INTO r5 SELECT g, 0, 0 FROM generate_series(1, 4) g;
CREATE FUNCTION r5_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN NEW.b := NEW.b + 100; RETURN NEW; END \$\$;
CREATE TRIGGER r5_w BEFORE UPDATE ON r5 FOR EACH ROW WHEN (OLD.id > 2) EXECUTE FUNCTION r5_t();
UPDATE r5 SET b = b + 1;
SELECT string_agg(id || ':' || b, ',' ORDER BY id) FROM r5;"
both "a BEFORE UPDATE OF a trigger does not run for an UPDATE of another column, and runs for one that sets a" \
	"1:1,2:1,3:1,4:1|1:101,2:1,3:101,4:1" "
CREATE TABLE r6 (id int, a int, b int) USING @AM@;
INSERT INTO r6 SELECT g, 0, 0 FROM generate_series(1, 4) g;
CREATE FUNCTION r6_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN NEW.b := NEW.b + 100; RETURN NEW; END \$\$;
CREATE TRIGGER r6_o BEFORE UPDATE OF a ON r6 FOR EACH ROW EXECUTE FUNCTION r6_t();
UPDATE r6 SET b = b + 1;
SELECT string_agg(id || ':' || b, ',' ORDER BY id) FROM r6;
UPDATE r6 SET a = 1 WHERE id IN (1, 3);
SELECT string_agg(id || ':' || b, ',' ORDER BY id) FROM r6;"
both "a BEFORE UPDATE trigger that moves the primary key: RETURNING shows the new key, and an index scan and a sequential scan find the row once, under it" \
	"11500:1|index:1|index:0|seq:1|3000" "
CREATE TABLE r7 (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO r7 SELECT g, 0 FROM generate_series(1, 3000) g;
CREATE FUNCTION r7_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN NEW.id := NEW.id + 10000; RETURN NEW; END \$\$;
CREATE TRIGGER r7_k BEFORE UPDATE ON r7 FOR EACH ROW EXECUTE FUNCTION r7_t();
UPDATE r7 SET v = 1 WHERE id = 1500 RETURNING id || ':' || v;
SELECT bt_by_index('SELECT count(*)::text FROM r7 WHERE id = 11500');
SELECT bt_by_index('SELECT count(*)::text FROM r7 WHERE id = 1500');
SELECT bt_by_seq('SELECT count(*)::text FROM r7 WHERE id IN (1500, 11500)');
SELECT count(*)::text FROM r7;"
both "a BEFORE UPDATE trigger that moves the primary key onto an existing key fails with 23505 and changes neither row" \
	"23505|2:0,3:0" "
CREATE TABLE r8 (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO r8 SELECT g, 0 FROM generate_series(1, 10) g;
CREATE FUNCTION r8_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN NEW.id := 2; RETURN NEW; END \$\$;
CREATE TRIGGER r8_k BEFORE UPDATE ON r8 FOR EACH ROW EXECUTE FUNCTION r8_t();
UPDATE r8 SET v = 2 WHERE id = 3;
SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r8 WHERE id IN (2, 3);"
both "a BEFORE UPDATE trigger whose NEW changes the partition key moves the row to the other partition, running the trigger for the move's DELETE from the source, and a later DELETE of it runs the trigger there" \
	"r9b:104:42|r9b:104|9:1|r9a UPDATE 4,r9a DELETE 4|r9b DELETE 104|9:0" "
CREATE TABLE r9 (id int, v int) PARTITION BY RANGE (id);
CREATE TABLE r9a PARTITION OF r9 FOR VALUES FROM (0) TO (100) USING @AM@;
CREATE TABLE r9b PARTITION OF r9 FOR VALUES FROM (100) TO (200) USING @AM@;
INSERT INTO r9 SELECT g, 0 FROM generate_series(1, 10) g;
CREATE TABLE r9_log (n serial, e text);
CREATE FUNCTION r9_t() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	INSERT INTO r9_log (e) VALUES (TG_TABLE_NAME || ' ' || TG_OP || ' ' || OLD.id);
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	IF NEW.v = 42 THEN NEW.id := NEW.id + 100; END IF;
	RETURN NEW;
END \$\$;
CREATE TRIGGER r9_b BEFORE UPDATE OR DELETE ON r9 FOR EACH ROW EXECUTE FUNCTION r9_t();
UPDATE r9 SET v = 42 WHERE id = 4 RETURNING tableoid::regclass::text || ':' || id || ':' || v;
SELECT string_agg(tableoid::regclass::text || ':' || id, ',' ORDER BY id) FROM r9 WHERE id IN (4, 104);
SELECT count(*) || ':' || (SELECT count(*) FROM r9b) FROM r9a;
SELECT string_agg(e, ',' ORDER BY n) FROM r9_log;
DELETE FROM r9 WHERE id = 104;
SELECT e FROM r9_log ORDER BY n DESC LIMIT 1;
SELECT count(*) || ':' || (SELECT count(*) FROM r9b) FROM r9a;"
both "a BEFORE ROW UPDATE trigger beside an AFTER statement trigger with OLD and NEW transition tables: the tables hold the rows before and after the BEFORE trigger" \
	"3:0:3:18" "
CREATE TABLE r10 (id int, v int) USING @AM@;
INSERT INTO r10 SELECT g, 0 FROM generate_series(1, 5) g;
CREATE TABLE r10_log (e text);
CREATE FUNCTION r10_tt() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
	INSERT INTO r10_log SELECT (SELECT count(*) || ':' || sum(v) FROM oldt) || ':' || (SELECT count(*) || ':' || sum(v) FROM newt);
	RETURN NULL;
END \$\$;
CREATE FUNCTION r10_b() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN NEW.v := NEW.v + 1; RETURN NEW; END \$\$;
CREATE TRIGGER r10_a AFTER UPDATE ON r10 REFERENCING OLD TABLE AS oldt NEW TABLE AS newt FOR EACH STATEMENT EXECUTE FUNCTION r10_tt();
CREATE TRIGGER r10_r BEFORE UPDATE ON r10 FOR EACH ROW EXECUTE FUNCTION r10_b();
UPDATE r10 SET v = 5 WHERE id <= 3;
SELECT e FROM r10_log;"
both "a BEFORE UPDATE OR DELETE trigger over 20000 rows: UPDATE of every third row and DELETE of every seventh, and an index scan and a sequential scan agree" \
	"17143:11428|index:5714|seq:5714|index:0" "
CREATE TABLE r11 (id int PRIMARY KEY, v int) USING @AM@;
DO \$\$ BEGIN IF '@AM@' = 'pgcolumnar' THEN PERFORM pgcolumnar.set_options('r11', stripe_row_limit => 5000); END IF; END \$\$;
INSERT INTO r11 SELECT g, 0 FROM generate_series(1, 20000) g;
CREATE FUNCTION r11_t() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; NEW.v := NEW.v + 1; RETURN NEW; END \$\$;
CREATE TRIGGER r11_b BEFORE UPDATE OR DELETE ON r11 FOR EACH ROW EXECUTE FUNCTION r11_t();
UPDATE r11 SET v = v + 1 WHERE id % 3 = 0;
DELETE FROM r11 WHERE id % 7 = 0;
SELECT count(*) || ':' || sum(v) FROM r11;
SELECT bt_by_index('SELECT count(*)::text FROM r11 WHERE id BETWEEN 1 AND 20000 AND v = 2');
SELECT bt_by_seq('SELECT count(*)::text FROM r11 WHERE v = 2');
SELECT bt_by_index('SELECT count(*)::text FROM r11 WHERE id = 21');"
check "premise: on columnar, the 20000-row table spans at least four row groups (stripe_row_limit 5000)" \
	"$(q "SELECT (count(*) >= 4)::text FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('bt_pgcolumnar.r11')")" "true"

# ---- READ COMMITTED: an UPDATE that waited for a committed UPDATE of the row ----------
wait_for_app() {	# wait_for_app APPLICATION_NAME -> its pid, once it has named itself
	local i pid=""
	for i in $(seq 1 300); do
		pid="$(q "SELECT pid FROM pg_stat_activity WHERE application_name = '$1'")"
		[ -n "$pid" ] && break
		sleep 0.1
	done
	echo "$pid"
}

# waited AM -> "<waits|none>|<a's outcome: ok or its SQLSTATE>|<row 7's v>"
#   b (held open by an advisory lock a gate session holds) updates row 7 by 1; a then
#   updates row 7 by 10 and waits; once pg_locks shows a's ungranted lock, the gate
#   ends, b commits, and a finishes.
waited() {
	local am="$1" t="bt_$1.cz" key=2098 out="$PGC_WORKDIR/bt_waited_$1.out"
	local gate gate_pid b a b_pid a_pid w=none i
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;
		INSERT INTO $t SELECT g, 0 FROM generate_series(1, 10) g;
		CREATE FUNCTION bt_$am.cz_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN RETURN NEW; END \$\$;
		CREATE TRIGGER cz_b BEFORE UPDATE ON $t FOR EACH ROW EXECUTE FUNCTION bt_$am.cz_t();" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock($key); SET application_name = 'bt_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app bt_gate)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq >/dev/null 2>&1 <<SQL &
BEGIN;
UPDATE $t SET v = v + 1 WHERE id = 7;
SET application_name = 'bt_b';
SELECT pg_advisory_lock_shared($key);
COMMIT;
SQL
	b=$!
	b_pid="$(wait_for_app bt_b)"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-v VERBOSITY=sqlstate >"$out" 2>&1 <<SQL &
SET application_name = 'bt_a';
SET statement_timeout = '30s';
UPDATE $t SET v = v + 10 WHERE id = 7;
SQL
	a=$!
	a_pid="$(wait_for_app bt_a)"
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks WHERE pid = ${a_pid:-0} AND NOT granted")" -gt 0 ] 2>/dev/null && { w=waits; break; }
		kill -0 "$a" 2>/dev/null || break
		sleep 0.1
	done
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$b" 2>/dev/null
	wait "$a" 2>/dev/null
	if [ -z "$gate_pid" ] || [ -z "$b_pid" ] || [ -z "$a_pid" ]; then
		echo "no session (gate ${gate_pid:-none}, b ${b_pid:-none}, a ${a_pid:-none})"
		return
	fi
	local got
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$out" | head -1)"
	echo "$w|${got:-ok}|$(q "SELECT v FROM $t WHERE id = 7")"
}
check "heap control: at READ COMMITTED, an UPDATE of a table with a BEFORE ROW UPDATE trigger that waited for a committed UPDATE of the same row applies on the new version" \
	"$(waited heap)" "waits|ok|11"
check "documented (#2425): at READ COMMITTED, an UPDATE of a table with a BEFORE ROW UPDATE trigger that waited for a committed UPDATE of the same row fails with 40001, where heap applies on the new version" \
	"$(waited pgcolumnar)" "waits|40001|1"

check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"
psql_run "DROP SCHEMA bt_heap CASCADE; DROP SCHEMA bt_pgcolumnar CASCADE;
	DROP FUNCTION public.bt_by_index(text); DROP FUNCTION public.bt_by_seq(text);" >/dev/null 2>&1
pgc_summary
