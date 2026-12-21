#!/usr/bin/env bash
#
# Row locks on a columnar table give heap's results (#2095, with #2094, #2096 and
# #2098, which are the same callback).
#
# pgcolumnar_tuple_lock refused every call with 0A000 "row locking is not supported
# yet". So SELECT ... FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE and FOR KEY SHARE
# failed, with or without NOWAIT or SKIP LOCKED. INSERT ... ON CONFLICT DO UPDATE
# failed whenever a row conflicted. No foreign key could refer to a columnar table,
# and a BEFORE ROW UPDATE or DELETE trigger made every UPDATE or DELETE fail.
#
# Each scenario runs on heap as the control and on pgcolumnar, with the same SQL. b
# runs its statements and stays open. c, when a scenario has one, runs and commits
# after b. a then runs one statement, and the suite reads whether a waits while b is
# open: "waits" if a has an ungranted lock of any kind, "none" if a finished first.
# Heap waits on a transaction id or a tuple and the columnar design on its own tags,
# so the kind is not compared. Then b ends, and the check reads a's outcome and the
# row a touched. An outcome is the first error's SQLSTATE, or ok, or ok:<a's last
# output line> when a's statement returned rows. Every wait is bounded: a gives up
# after 30 s with statement_timeout (57014), so main cannot hang the suite.
#
# Where the agreed design differs from heap on purpose, the check is marked
# "documented" and expects the design's result. Under READ COMMITTED, heap follows a
# committed UPDATE to the new version (EvalPlanQual), and so does pgcolumnar since
# #2425 for a user's UPDATE, non-key or key, and a row an online rewrite moved through
# the rewrite's map. Under REPEATABLE READ a FOR KEY SHARE, as a foreign-key check takes,
# of a row a committed rewrite moved succeeds, as heap's behind a non-key UPDATE (#2523).
#
# Fixture: 3000 rows, id 1..3000, v = 0, in row groups of 1000 (stripe_row_limit) on
# pgcolumnar. Row 1 is the row the scenarios lock, row 2 its neighbour in the same
# group. The foreign-key fixture adds a heap child table <t>_c (pid int REFERENCES
# <t>(id)).
#
# Usage:  test/row_locking.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_row_locking.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF=$'max_prepared_transactions=8'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# rl_rewrite(t): on pgcolumnar, compact_rewrite of every group with a deleted row;
# on heap, the control, an UPDATE that moves the same live rows to new versions.
# rl_moved(t): row 1's count and v, then whether t_ct holds two ctids of it, saved
# before and after the rewrite: "moved", so no arm passes on a rewrite that left it.
psql_run "CREATE OR REPLACE FUNCTION rl_rewrite(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
		EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t);
		RETURN 0;
	END IF;
	RETURN pgcolumnar.compact_rewrite(t, 0.0);
END \$\$;
CREATE OR REPLACE FUNCTION rl_recluster(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
		EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t);
		RETURN 0;
	END IF;
	RETURN pgcolumnar.recluster(t, 'id');
END \$\$;
CREATE OR REPLACE FUNCTION rl_moved(t regclass) RETURNS text LANGUAGE plpgsql AS \$\$
DECLARE r text; m text;
BEGIN
	EXECUTE format('SELECT count(*) || '':'' || coalesce(min(v), -1) FROM %s WHERE id = 1', t) INTO r;
	EXECUTE format('SELECT CASE count(DISTINCT c) WHEN 2 THEN ''moved'' ELSE ''not moved'' END FROM %s', t::text || '_ct') INTO m;
	RETURN r || ':' || m;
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
# trigger that moves the key by 10000 when v becomes 42; afterins (afterscan) an AFTER INSERT
# trigger whose ON CONFLICT DO UPDATE hits a row of the outer statement (after a scan
# of the table, for afterscan); part a
# table partitioned by id at 2000, with the child table; mixpart the same with a heap first
# partition; lowerk and partk a table with a text column k (#2094).
fresh() {
	local t="$1" am="$2" kind="${3:-}" opt=""
	psql_run "DROP TABLE IF EXISTS ${t}_c; DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	if [ "$kind" = part ] || [ "$kind" = mixpart ]; then
		# mixpart: the first partition is always heap (#2094)
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
		          CREATE TABLE ${t}_1 PARTITION OF $t FOR VALUES FROM (0) TO (2000) USING $([ "$kind" = mixpart ] && echo heap || echo "$am");
		          CREATE TABLE ${t}_2 PARTITION OF $t FOR VALUES FROM (2000) TO (20000) USING $am;" >/dev/null
	elif [ "$kind" = lowerk ] || [ "$kind" = partk ]; then
		# a text column k = 'K' || id, with a unique index on lower(k), or a partial one on k (#2094)
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int, k text) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && psql_run "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);" >/dev/null
		psql_run "INSERT INTO $t SELECT g, 0, 'K' || g FROM generate_series(1, 3000) g;" >/dev/null
		if [ "$kind" = lowerk ]; then
			psql_run "CREATE UNIQUE INDEX ${t}_lk ON $t ((lower(k)));" >/dev/null
		else
			psql_run "CREATE UNIQUE INDEX ${t}_pk ON $t (k) WHERE v >= 0;" >/dev/null
		fi
		return 0
	else
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;" >/dev/null
		[ "$am" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);"
	fi
	psql_run "$opt INSERT INTO $t SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	case "$kind" in
		fk|part) psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id));" >/dev/null 2>&1 ;;
		trig) psql_run "CREATE TRIGGER ${t}_t BEFORE UPDATE OR DELETE ON $t FOR EACH ROW EXECUTE FUNCTION rl_vtrig();" >/dev/null ;;
		keytrig) psql_run "CREATE TRIGGER ${t}_t BEFORE UPDATE ON $t FOR EACH ROW EXECUTE FUNCTION rl_keytrig();" >/dev/null ;;
		triglog) psql_run "DROP TABLE IF EXISTS ${t}_log; CREATE TABLE ${t}_log (id int);
		                   CREATE FUNCTION ${t}_tl() RETURNS trigger LANGUAGE plpgsql AS \$\$
		                   BEGIN INSERT INTO ${t}_log VALUES (NEW.id); RETURN NEW; END \$\$;
		                   CREATE TRIGGER ${t}_t BEFORE UPDATE ON $t FOR EACH ROW EXECUTE FUNCTION ${t}_tl();" >/dev/null ;;
		fkcasc) psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id) ON DELETE CASCADE) USING $am;
		                  INSERT INTO ${t}_c VALUES (1);" >/dev/null ;;
		trigupd) psql_run "CREATE FUNCTION ${t}_tu() RETURNS trigger LANGUAGE plpgsql AS \$\$
		                   BEGIN IF NEW.id = 1 THEN UPDATE $t SET v = v + 1000 WHERE id = 2; END IF; RETURN NEW; END \$\$;
		                   CREATE TRIGGER ${t}_t BEFORE UPDATE ON $t FOR EACH ROW EXECUTE FUNCTION ${t}_tu();" >/dev/null ;;
		afterins) psql_run "CREATE FUNCTION ${t}_ai() RETURNS trigger LANGUAGE plpgsql AS \$\$
		                    BEGIN INSERT INTO $t VALUES (7000, 77) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v; RETURN NULL; END \$\$;
		                    CREATE TRIGGER ${t}_t AFTER INSERT ON $t FOR EACH ROW WHEN (NEW.id = 7001) EXECUTE FUNCTION ${t}_ai();" >/dev/null ;;
		afterscan) psql_run "CREATE FUNCTION ${t}_ai() RETURNS trigger LANGUAGE plpgsql AS \$\$
		                     BEGIN INSERT INTO $t SELECT 7000, 77 WHERE (SELECT count(*) FROM $t) > 0 ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v; RETURN NULL; END \$\$;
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
	[ -n "$apre" ] && send a "${apre//%s/$t}"
	sess_sync a "p$N" >/dev/null
	send b "\\echo <<b$N>>"
	send b "BEGIN; ${bsql//%s/$t}"
	sess_sync b "bd$N" >/dev/null
	[ -n "$csql" ] && { send c "\\echo <<cs$N>>"; send c "${csql//%s/$t}"; sess_sync c "c$N" >/dev/null; }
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
	if [ -n "$csql" ]; then case "$(since c "cs$N")" in ok*) ;; *) out="$out,c failed: $(since c "cs$N")" ;; esac; fi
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
# ---- premises ------------------------------------------------------------------------
fresh pre pgcolumnar
check "premise: the fixture holds 3000 rows in three row groups of 1000" \
	"$(q "SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number)
	        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre')")" "3:1000,1000,1000"

# ---- the 4x4 matrix -------------------------------------------------------------------
# matrix AM: b holds each mode on row 1; a asks for each mode on row 1 with NOWAIT,
# and for FOR UPDATE NOWAIT on row 2 -> "HOLD/ASK:ok|55P03,...;row2:..."
MODES="KEY_SHARE SHARE NO_KEY_UPDATE UPDATE"
# Tags carry the access method: matrix runs in $(...), so N does not advance between
# the heap and the pgcolumnar runs, and a shared tag would read heap's output.
matrix() {
	local am="$1" t="mx_${1:0:1}" p="${1:0:1}" h k res="" r2="" o
	fresh "$t" "$am"
	for h in $MODES; do
		for k in $MODES; do
			N=$((N + 1))
			send b "BEGIN; SELECT v FROM $t WHERE id = 1 FOR ${h//_/ };"
			sess_sync b "mh$p$N" >/dev/null
			send a "\\echo <<m$p$N>>"
			send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR ${k//_/ } NOWAIT; ROLLBACK;"
			sess_sync a "ma$p$N" >/dev/null
			o="$(since a "m$p$N")"; o="${o%%:*}"
			res="$res${res:+,}$h/$k:$o"
			send a "\\echo <<n$p$N>>"
			send a "BEGIN; SELECT v FROM $t WHERE id = 2 FOR UPDATE NOWAIT; ROLLBACK;"
			sess_sync a "na$p$N" >/dev/null
			o="$(since a "n$p$N")"; o="${o%%:*}"
			[ "$o" = ok ] || r2="$r2${r2:+,}$h:$o"
			send a "ROLLBACK;"
			send b "ROLLBACK;"
			sess_sync b "me$p$N" >/dev/null
		done
	done
	echo "$res;row2:${r2:-ok}"
}
MX_HEAP="KEY_SHARE/KEY_SHARE:ok,KEY_SHARE/SHARE:ok,KEY_SHARE/NO_KEY_UPDATE:ok,KEY_SHARE/UPDATE:55P03,SHARE/KEY_SHARE:ok,SHARE/SHARE:ok,SHARE/NO_KEY_UPDATE:55P03,SHARE/UPDATE:55P03,NO_KEY_UPDATE/KEY_SHARE:ok,NO_KEY_UPDATE/SHARE:55P03,NO_KEY_UPDATE/NO_KEY_UPDATE:55P03,NO_KEY_UPDATE/UPDATE:55P03,UPDATE/KEY_SHARE:55P03,UPDATE/SHARE:55P03,UPDATE/NO_KEY_UPDATE:55P03,UPDATE/UPDATE:55P03;row2:ok"
check "heap control: each row-lock mode against each, with NOWAIT, gives heap's 4x4 conflicts, and none on the neighbouring row" \
	"$(matrix heap)" "$MX_HEAP"
check "each row-lock mode against each, with NOWAIT, gives heap's 4x4 conflicts, and none on the neighbouring row" \
	"$(matrix pgcolumnar)" "$MX_HEAP"

# ---- waits, NOWAIT, SKIP LOCKED -------------------------------------------------------
both "FOR UPDATE of row 1 waits for an open FOR UPDATE of row 1 and is granted when it rolls back" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" "" "$LK FOR UPDATE;" ROLLBACK "$LK FOR UPDATE;"
both "FOR UPDATE of row 2 does not wait for an open FOR UPDATE of row 1 in the same row group" \
	"none|ok:0|1:0" "none|ok:0|1:0" "" "$LK FOR UPDATE;" ROLLBACK "SELECT v FROM %s WHERE id = 2 FOR UPDATE;"
both "FOR UPDATE NOWAIT of a row another session holds fails at once with 55P03" \
	"none|55P03|1:0" "none|55P03|1:0" "" "$LK FOR UPDATE;" ROLLBACK "$LK FOR UPDATE NOWAIT;"
both "FOR UPDATE SKIP LOCKED skips the row another session holds and returns the others" \
	"none|ok:2,3|1:0" "none|ok:2,3|1:0" "" "$LK FOR UPDATE;" ROLLBACK \
	"SELECT string_agg(id::text, ',' ORDER BY id) FROM (SELECT id FROM %s WHERE id IN (1, 2, 3) FOR UPDATE SKIP LOCKED) s;"
# Q8: no hashing of row numbers. b holds rows 1..500; a SKIP LOCKED over the other
# 2500 must return all of them. 1000 adjacent rows never collide modulo 1024, so the
# queue below cannot catch a hash; 500 against 2500 does (#2095 review B9).
both "FOR UPDATE SKIP LOCKED returns all 2500 rows another session does not hold, while it holds 500 others" \
	"none|ok:2500|1:0" "none|ok:2500|1:0" "" "SELECT count(*) FROM (SELECT 1 FROM %s WHERE id <= 500 FOR UPDATE) s;" ROLLBACK \
	"SELECT count(*) FROM (SELECT 1 FROM %s WHERE id > 500 FOR UPDATE SKIP LOCKED) s;"
both "FOR KEY SHARE does not wait for an open FOR NO KEY UPDATE" \
	"none|ok:0|1:0" "none|ok:0|1:0" "" "$LK FOR NO KEY UPDATE;" ROLLBACK "$LK FOR KEY SHARE;"
both "FOR UPDATE waits for an open DELETE of the row and returns nothing once it commits" \
	"waits|ok|0:-1" "waits|ok|0:-1" "" "DELETE FROM %s WHERE id = 1;" COMMIT "$LK FOR UPDATE;"
both "FOR UPDATE waits for an open UPDATE of the row and, once it rolls back, returns the old row" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" "" "$U1" ROLLBACK "$LK FOR UPDATE;"
both "READ COMMITTED FOR UPDATE waiting for an UPDATE that commits gets the new row, as on heap" \
	"waits|ok:5|1:5" "waits|ok:5|1:5" "" "$U1" COMMIT "$LK FOR UPDATE;"
# The second statement's flush rewrites the group's delete_vector row, so the
# first one's UPDATE kind survives only if the upsert keeps the stored kinds.
# Lost, the row reads as deleted and FOR UPDATE returns nothing (#2095, step 3).
# Since #2425 a READ COMMITTED lock follows the UPDATE to the new version.
both "FOR UPDATE waiting for a transaction that updated the row, then deleted another row of its group, gets the new row, as on heap" \
	"waits|ok:5|1:5" "waits|ok:5|1:5" "" "$U1 DELETE FROM %s WHERE id = 2;" COMMIT "$LK FOR UPDATE;"
both "REPEATABLE READ FOR UPDATE waiting for an UPDATE that commits fails with 40001" \
	"waits|40001|1:5" "waits|40001|1:5" "" "$U1" COMMIT "$LK FOR UPDATE;" \
	"BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;" "ROLLBACK;"
both "pg_advisory_unlock_all() leaves a row lock held" \
	"none|55P03|1:0" "none|55P03|1:0" "" "$LK FOR UPDATE; SELECT pg_advisory_unlock_all();" ROLLBACK "$LK FOR UPDATE NOWAIT;"

# ---- savepoints -------------------------------------------------------------------------
both "a row lock taken in a savepoint that rolled back is released" \
	"none|ok:0|1:0" "none|ok:0|1:0" "" "SAVEPOINT s; $LK FOR UPDATE; ROLLBACK TO s;" ROLLBACK "$LK FOR UPDATE NOWAIT;"
both "FOR SHARE does not wait for an UPDATE rolled back to a savepoint in a transaction still open" \
	"none|ok:0|1:0" "none|ok:0|1:0" "" "SAVEPOINT s; $U1 ROLLBACK TO s;" COMMIT "$LK FOR SHARE;"
both "FOR SHARE waits for an UPDATE in a released savepoint until its transaction rolls back" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" "" "SAVEPOINT s; $U1 RELEASE s;" ROLLBACK "$LK FOR SHARE;"
both "FOR SHARE waiting for an UPDATE in a released savepoint gets the new row once it commits, as on heap" \
	"waits|ok:5|1:5" "waits|ok:5|1:5" "" "SAVEPOINT s; $U1 RELEASE s;" COMMIT "$LK FOR SHARE;"

# ---- key and non-key updates (FOR KEY SHARE) ------------------------------------------
both "FOR KEY SHARE does not wait for an open UPDATE that sets the key to itself" \
	"none|ok:0|1:0" "none|ok:0|1:0" "" "UPDATE %s SET id = id WHERE id = 1;" ROLLBACK "$LK FOR KEY SHARE;"
both "FOR KEY SHARE does not wait for an open UPDATE of a non-key column" \
	"none|ok:0|1:0" "none|ok:0|1:0" "" "$U1" ROLLBACK "$LK FOR KEY SHARE;"
both "FOR KEY SHARE waits for an open UPDATE of the key" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" "" "UPDATE %s SET id = 9000 WHERE id = 1;" ROLLBACK "$LK FOR KEY SHARE;"
both "FOR KEY SHARE waits for an open UPDATE whose BEFORE trigger changes the key" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" keytrig "UPDATE %s SET v = 42 WHERE id = 1;" ROLLBACK "$LK FOR KEY SHARE;"
# b's backend fetches row 1 of the first storage, truncates and reloads, so the same row
# number now holds key 2, then changes that row's key to 1, the key the old row had
both "FOR KEY SHARE waits for an open key UPDATE after TRUNCATE and a reload in the same backend" \
	"waits|ok:1|1:0" "waits|ok:1|1:0" "" \
	"UPDATE %s SET v = v WHERE id = 1; COMMIT; TRUNCATE %s; INSERT INTO %s SELECT g, 0 FROM generate_series(2, 3001) g; BEGIN; UPDATE %s SET id = 1 WHERE id = 2;" \
	ROLLBACK "SELECT count(*) FROM (SELECT 1 FROM %s WHERE id = 2 FOR KEY SHARE) s;" "" "" \
	"SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 2"

# ---- INSERT ... ON CONFLICT DO UPDATE ---------------------------------------------------
both "ON CONFLICT DO UPDATE updates the conflicting row" \
	"none|ok|1:10" "none|ok|1:10" "" "SELECT 1;" COMMIT "INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;"
both "ON CONFLICT DO UPDATE with the same key twice in one command fails with 21000, the row still buffered" \
	"none|21000|0:-1" "none|21000|0:-1" "" "SELECT 1;" COMMIT \
	"INSERT INTO %s VALUES (5000, 1), (5000, 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;" "" "" \
	"SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 5000"
both "ON CONFLICT DO UPDATE with the same key twice in one command fails with 21000, the row already flushed" \
	"none|21000|0:-1" "none|21000|0:-1" "" "SELECT 1;" COMMIT \
	"INSERT INTO %s SELECT * FROM (SELECT g, 0 FROM generate_series(5000, 5999) g UNION ALL SELECT 5000, 1) s ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;" "" "" \
	"SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 5000"
both "an AFTER ROW trigger's ON CONFLICT DO UPDATE updates a row its outer statement inserted" \
	"none|ok|1:77" "none|ok|1:77" afterins "SELECT 1;" COMMIT "INSERT INTO %s VALUES (7000, 0), (7001, 0);" "" "" \
	"SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 7000"
# B3. On main, a already waits here, on b's xid through the speculative insert's index
# check, and then fails with 0A000. So only "ok|1:10" tests the design.
# The trigger's statement scans the table first, which flushes the outer statement's
# rows into a group created under the trigger command's cid. tuple_lock then reads a
# flushed row whose cmin is the outer command's (M1's cmin mutant).
both "an AFTER ROW trigger whose statement scans the table first, then updates with ON CONFLICT a row its outer statement inserted" \
	"none|ok|1:77" "none|ok|1:77" afterscan "SELECT 1;" COMMIT "INSERT INTO %s VALUES (7000, 0), (7001, 0);" "" "" \
	"SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 7000"
both "ON CONFLICT DO UPDATE waits for an open UPDATE of the conflicting row and applies its values once it commits" \
	"waits|ok|1:10" "waits|ok|1:10" "" "$U1" COMMIT "INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;"
# Step 6 review G2 and G3, and item 5 (section 6a): at REPEATABLE READ the conflicting
# row's new version is invisible to a's snapshot, so ON CONFLICT raises 40001 as on heap.
# xmax: the new version shows the transaction's xid when it locked the old row first.
both "at REPEATABLE READ, ON CONFLICT DO UPDATE that waits for an open UPDATE of the conflicting row fails with 40001 once it commits" \
	"waits|40001|1:5" "waits|40001|1:5" "" "$U1" COMMIT "INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;" "ROLLBACK;"
# The conflicting row is new: no mark, live at the latest snapshot, invisible to a's.
# tuple_lock fills the slot at the latest snapshot; ExecCheckTupleVisible must still
# refuse it (FILLVISIBLE).
both "at REPEATABLE READ, ON CONFLICT DO UPDATE that waits for an open INSERT of the conflicting key fails with 40001 once it commits" \
	"waits|40001|1:7" "waits|40001|1:7" "" "INSERT INTO %s VALUES (5000, 7);" COMMIT "INSERT INTO %s VALUES (5000, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;" "ROLLBACK;" \
	"SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 5000"
both "at REPEATABLE READ, ON CONFLICT DO NOTHING that waits for an open UPDATE of the conflicting row fails with 40001 once it commits" \
	"waits|40001|1:5" "waits|40001|1:5" "" "$U1" COMMIT "INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO NOTHING;" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;" "ROLLBACK;"
both "ON CONFLICT DO UPDATE RETURNING (xmax = 0) reports an updated row as not inserted and a new row as inserted" \
	"none|ok:1:false,5000:true|1:10" "none|ok:1:false,5000:true|1:10" "" "SELECT 1;" COMMIT "WITH r AS (INSERT INTO %s VALUES (1, 10), (5000, 1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, (xmax = 0) AS ins) SELECT string_agg(id || ':' || ins, ',' ORDER BY id) FROM r;"
both "an UPDATE after FOR UPDATE of the same row in the same transaction returns its new version with a nonzero xmax" \
	"none|ok:false|1:7" "none|ok:false|1:7" "" "SELECT 1;" COMMIT "WITH r AS (UPDATE %s SET v = 7 WHERE id = 1 RETURNING (xmax = 0) AS z) SELECT string_agg(z::text, ',') FROM r;" "BEGIN; SELECT v FROM %s WHERE id = 1 FOR UPDATE;" "COMMIT;"
both "a plain UPDATE returns its new version with xmax 0" \
	"none|ok:true|1:7" "none|ok:true|1:7" "" "SELECT 1;" COMMIT "WITH r AS (UPDATE %s SET v = 7 WHERE id = 1 RETURNING (xmax = 0) AS z) SELECT string_agg(z::text, ',') FROM r;"

# ---- step 6 item 3: BEFORE ROW triggers -------------------------------------------------
# GetTupleForTrigger locks the row. A row this statement already changed gives
# TM_SelfModified: skipped when its cmax is the current command, 27000 otherwise.
both "a self-join UPDATE ... FROM that reaches a row twice, on a table with a BEFORE ROW UPDATE trigger, updates it once" \
	"none|ok|1:101" "none|ok|1:101" trig "SELECT 1;" COMMIT "UPDATE %s t SET v = t.v + 1 FROM (VALUES (1), (1)) s(x) WHERE t.id = s.x;"
# The trigger's INSERT advances the command counter, so the current command is no
# longer the statement's own when the scan reaches row 1 again: cmax must be the
# mark's command, not the current one (CMAXCURRENT).
both "a self-join UPDATE ... FROM whose BEFORE ROW trigger writes a log row updates the row once, though the trigger advanced the command" \
	"none|ok|1:1" "none|ok|1:1" triglog "SELECT 1;" COMMIT "UPDATE %s t SET v = t.v + 1 FROM (VALUES (1), (1)) s(x) WHERE t.id = s.x;"
# The trigger updates row 2 in a later command when the scan reaches row 1, so row 2's
# lock sees a change by a command that is not the current one.
both "an UPDATE whose BEFORE ROW trigger updated a later row of the same statement fails with 27000 when it reaches that row" \
	"none|27000|1:0,2:0" "none|27000|1:0,2:0" trigupd "SELECT 1;" COMMIT "UPDATE %s SET v = v + 1 WHERE id IN (1, 2);" "" "" \
	"SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM %s WHERE id IN (1, 2)"

# ---- DEF-1: the follow's writer aborts (step 5 review of 15fe279d) ----------------------
# b updates row 1 and locks its own new version FOR UPDATE, so a, which follows to that
# version, waits for b's lock. b then rolls back, or rolls back to a savepoint and stays
# open for a second. Heap's heap_lock_updated_tuple_rec ends the chain at an aborted
# version, and a is granted. ABORTOK's inverse gives 40001.
both "DEF-1: a FOR KEY SHARE that follows to a new version whose writer rolls back is granted the row, as heap" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" "" "UPDATE %s SET v = 5 WHERE id = 1; SELECT v FROM %s WHERE id = 1 FOR UPDATE;" "ROLLBACK" "SELECT v FROM %s WHERE id = 1 FOR KEY SHARE;" "BEGIN;" "ROLLBACK;"
both "DEF-1: a FOR KEY SHARE that follows to a new version whose writer rolls back to a savepoint is granted the row, as heap" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" "" "SAVEPOINT s; UPDATE %s SET v = 5 WHERE id = 1; SELECT v FROM %s WHERE id = 1 FOR UPDATE;" "ROLLBACK TO s; SELECT pg_sleep(1); COMMIT" "SELECT v FROM %s WHERE id = 1 FOR KEY SHARE;" "BEGIN;" "ROLLBACK;"
both "DEF-1: a child INSERT whose foreign-key check follows to a new version whose writer rolls back succeeds, as heap" \
	"waits|ok|1" "waits|ok|1" fk "UPDATE %s SET v = 5 WHERE id = 1; SELECT v FROM %s WHERE id = 1 FOR UPDATE;" "ROLLBACK" "INSERT INTO %s_c VALUES (1);" "" "" "SELECT count(*)::text FROM %s_c"
both "DEF-1: a child INSERT whose foreign-key check follows to a new version whose writer rolls back to a savepoint succeeds, as heap" \
	"waits|ok|1" "waits|ok|1" fk "SAVEPOINT s; UPDATE %s SET v = 5 WHERE id = 1; SELECT v FROM %s WHERE id = 1 FOR UPDATE;" "ROLLBACK TO s; SELECT pg_sleep(1); COMMIT" "INSERT INTO %s_c VALUES (1);" "" "" "SELECT count(*)::text FROM %s_c"

# ---- G1: the cascade's crosscheck, with both sides columnar (#2462, #2463) -------------
# a's snapshot predates c's committed child row. The cascade runs at the latest snapshot
# with a's snapshot as crosscheck, so it must not delete a row a never saw: 40001.
both "G1: at REPEATABLE READ, ON DELETE CASCADE from a columnar parent fails with 40001 on a columnar child row committed after the snapshot, as heap" \
	"none|40001|2" "none|40001|2" fkcasc "SELECT 1;" COMMIT "DELETE FROM %s WHERE id = 1;" "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s_c;" "ROLLBACK;" \
	"SELECT count(*)::text FROM %s_c WHERE pid = 1" "INSERT INTO %s_c VALUES (1);"

# ---- NOWAIT and SKIP LOCKED against an in-progress writer ------------------------------
SKIP3="SELECT string_agg(id::text, ',' ORDER BY id) FROM (SELECT id FROM %s WHERE id IN (1, 2, 3) FOR UPDATE SKIP LOCKED) s;"
both "FOR UPDATE NOWAIT of a row an open UPDATE changed fails with 55P03" \
	"none|55P03|1:0" "none|55P03|1:0" "" "$U1" ROLLBACK "$LK FOR UPDATE NOWAIT;"
both "FOR UPDATE SKIP LOCKED skips a row an open UPDATE changed" \
	"none|ok:2,3|1:0" "none|ok:2,3|1:0" "" "$U1" ROLLBACK "$SKIP3"
both "FOR KEY SHARE NOWAIT of a row an open non-key UPDATE changed is granted" \
	"none|ok:0|1:0" "none|ok:0|1:0" "" "$U1" ROLLBACK "$LK FOR KEY SHARE NOWAIT;"
both "FOR UPDATE NOWAIT of a row an open DELETE removed fails with 55P03" \
	"none|55P03|1:0" "none|55P03|1:0" "" "DELETE FROM %s WHERE id = 1;" ROLLBACK "$LK FOR UPDATE NOWAIT;"
both "FOR UPDATE SKIP LOCKED skips a row an open DELETE removed" \
	"none|ok:2,3|1:0" "none|ok:2,3|1:0" "" "DELETE FROM %s WHERE id = 1;" ROLLBACK "$SKIP3"
both "FOR KEY SHARE NOWAIT of a row an open DELETE removed fails with 55P03" \
	"none|55P03|1:0" "none|55P03|1:0" "" "DELETE FROM %s WHERE id = 1;" ROLLBACK "$LK FOR KEY SHARE NOWAIT;"
# B2: a queue job that an open UPDATE moves to another partition is skipped, not an
# error; once the move commits, the job is there under its new key
both "FOR UPDATE SKIP LOCKED skips a job an open UPDATE is moving to another partition, and the job survives the move" \
	"none|ok:2|1:0" "none|ok:2|1:0" part "UPDATE %s SET id = 9001 WHERE id = 1;" COMMIT \
	"SELECT string_agg(id::text, ',' ORDER BY id) FROM (SELECT id FROM %s WHERE id IN (1, 2, 9001) FOR UPDATE SKIP LOCKED) s;" \
	"" "" "SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 9001"

# ---- BEFORE ROW triggers (#2098) -------------------------------------------------------
both "an UPDATE of a table with a BEFORE ROW UPDATE trigger runs the trigger" \
	"none|ok|1:103" "none|ok|1:103" trig "SELECT 1;" COMMIT "UPDATE %s SET v = 3 WHERE id = 1;"
both "a DELETE from a table with a BEFORE ROW DELETE trigger deletes the row" \
	"none|ok|0:-1" "none|ok|0:-1" trig "SELECT 1;" COMMIT "DELETE FROM %s WHERE id = 1;"

# ---- foreign keys that refer to a columnar table (#2096) ----------------------------------
both "a foreign key can refer to the table" \
	"none|ok|1:0" "none|ok|1:0" "" "SELECT 1;" COMMIT "CREATE TABLE %s_x (pid int REFERENCES %s (id));"
both "a child row that refers to no parent row fails with 23503" \
	"none|23503|1:0" "none|23503|1:0" fk "SELECT 1;" COMMIT "INSERT INTO %s_c VALUES (99999);"
both "a DELETE of a parent row that a child refers to fails with 23503" \
	"none|23503|1:0" "none|23503|1:0" fk "SELECT 1;" COMMIT "DELETE FROM %s WHERE id = 1;" "INSERT INTO %s_c VALUES (1);"
both "a DELETE of a parent row waits for an open child insert and succeeds when it rolls back" \
	"waits|ok|0:-1" "waits|ok|0:-1" fk "INSERT INTO %s_c VALUES (1);" ROLLBACK "DELETE FROM %s WHERE id = 1;"
both "a DELETE of a parent row waits for an open child insert and fails with 23503 when it commits" \
	"waits|23503|1:0" "waits|23503|1:0" fk "INSERT INTO %s_c VALUES (1);" COMMIT "DELETE FROM %s WHERE id = 1;"
both "a child insert waits for an open DELETE of its parent and fails with 23503 when it commits" \
	"waits|23503|0:-1" "waits|23503|0:-1" fk "DELETE FROM %s WHERE id = 1;" COMMIT "INSERT INTO %s_c VALUES (1);"
both "a child insert does not wait for an open non-key UPDATE of its parent" \
	"none|ok|1:5" "none|ok|1:5" fk "$U1" COMMIT "INSERT INTO %s_c VALUES (1);"
both "a child insert waits for an open key UPDATE of its parent and succeeds when it rolls back" \
	"waits|ok|1:0" "waits|ok|1:0" fk "UPDATE %s SET id = 9000 WHERE id = 1;" ROLLBACK "INSERT INTO %s_c VALUES (1);"
# K1: b inserts a child (KEY SHARE on row 1) and stays open; c updates a non-key column
# of row 1 and commits, which writes a new version; a deletes the parent's new version
both "a DELETE of a parent's new version waits for a child insert that locked the old one, and fails with 23503 when it commits" \
	"waits|23503|1:5" "waits|23503|1:5" fk "INSERT INTO %s_c VALUES (1);" COMMIT "DELETE FROM %s WHERE id = 1;" "" "" "" "$U1"
both "a DELETE of a parent's version two updates on waits for a child insert that locked the first, and fails with 23503 when it commits" \
	"waits|23503|1:6" "waits|23503|1:6" fk "INSERT INTO %s_c VALUES (1);" COMMIT "DELETE FROM %s WHERE id = 1;" "" "" "" \
	"$U1 UPDATE %s SET v = 6 WHERE id = 1;"

# K1 with a lock-only locker: b takes FOR KEY SHARE, which gets it an xid, and stays
# open; c's non-key UPDATE commits; a's DELETE or key UPDATE of the new version waits
# for b. An FK child insert has an xid from its own heap insert, so only this arm sees
# a locker that takes no xid.
both "a DELETE of a row's new version waits for a FOR KEY SHARE on the old one, and deletes it when that rolls back" \
	"waits|ok|0:-1" "waits|ok|0:-1" "" "$LK FOR KEY SHARE;" ROLLBACK "DELETE FROM %s WHERE id = 1;" "" "" "" "$U1"
both "a key UPDATE of a row's new version waits for a FOR KEY SHARE on the old one, and moves it when that rolls back" \
	"waits|ok|0:-1" "waits|ok|0:-1" "" "$LK FOR KEY SHARE;" ROLLBACK "UPDATE %s SET id = 9001 WHERE id = 1;" "" "" "" "$U1"
# the second UPDATE carries the record the first one wrote (section 6)
both "a DELETE of a row's version two committed updates on waits for a FOR KEY SHARE on the first, and deletes it when that rolls back" \
	"waits|ok|0:-1" "waits|ok|0:-1" "" "$LK FOR KEY SHARE;" ROLLBACK "DELETE FROM %s WHERE id = 1;" "" "" "" "$U1 UPDATE %s SET v = 6 WHERE id = 1;"
# K1 is per row: a child of row 1 does not make a DELETE of row 2 wait, before or
# after an update of row 1
ROW2="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 2"
both "a DELETE of another parent row does not wait for an open child insert" \
	"none|ok|0:-1" "none|ok|0:-1" fk "INSERT INTO %s_c VALUES (1);" ROLLBACK "DELETE FROM %s WHERE id = 2;" "" "" "$ROW2"
both "a DELETE of another parent row does not wait for an open child insert after its parent was updated" \
	"none|ok|0:-1" "none|ok|0:-1" fk "INSERT INTO %s_c VALUES (1);" ROLLBACK "DELETE FROM %s WHERE id = 2;" "" "" "$ROW2" "$U1"

# K1': the updater is in progress when the child locks the old version, then commits;
# the child's transaction sits idle with no snapshot (READ COMMITTED) or is prepared
k1late() {	# k1late AM END -> "<L's wait>|<T's wait>|<T's outcome>|<row 1>|<children>"
	local am="$1" end="$2" t lw w out
	t="k${N}_${am:0:1}"
	fresh "$t" "$am" fk
	send c "BEGIN; UPDATE $t SET v = 5 WHERE id = 1;"
	sess_sync c "k1c$N" >/dev/null
	send b "\\echo <<k1b$N>>"
	send b "BEGIN; INSERT INTO ${t}_c VALUES (1);"
	send b "\\echo <<k1bd$N>>"
	lw="$(observe b "k1bd$N")"
	send c "COMMIT;"
	sess_sync c "k1ce$N" >/dev/null
	sess_sync b "k1bs$N" >/dev/null
	[ "$end" = prepared ] && { send b "PREPARE TRANSACTION 'rl_$t';"; sess_sync b "k1bp$N" >/dev/null; }
	send a "\\echo <<k1a$N>>"
	send a "DELETE FROM $t WHERE id = 1;"
	send a "\\echo <<k1ad$N>>"
	w="$(observe a "k1ad$N")"
	if [ "$end" = prepared ]; then send b "COMMIT PREPARED 'rl_$t';"; else send b "COMMIT;"; fi
	sess_sync b "k1be$N" >/dev/null
	[ "$(sess_sync a "k1ae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "k1a$N")"
	echo "$lw|$w|$out|$(q "$(printf "$ROW1" "$t")")|$(q "SELECT count(*) FROM ${t}_c")"
}
# K1' without a foreign key (step 4c): b takes FOR KEY SHARE on the old version while
# c's non-key UPDATE is open, so c's capture cannot see b, and only the forward
# pointer from c's mark leads b to the new version. UPDATES=2 has c update twice.
k1ks() {	# k1ks AM END UPDATES -> "<b's wait>|<a's wait>|<a's outcome>|<row 1>"
	local am="$1" end="$2" ups="$3" t lw w out
	t="q${N}_${am:0:1}"
	fresh "$t" "$am"
	send c "BEGIN; UPDATE $t SET v = 5 WHERE id = 1;"
	[ "$ups" = 2 ] && send c "UPDATE $t SET v = 6 WHERE id = 1;"
	sess_sync c "kqc$N" >/dev/null
	send b "\\echo <<kqb$N>>"
	send b "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	send b "\\echo <<kqbd$N>>"
	lw="$(observe b "kqbd$N")"
	send c "COMMIT;"
	sess_sync c "kqce$N" >/dev/null
	sess_sync b "kqbs$N" >/dev/null
	[ "$end" = prepared ] && { send b "PREPARE TRANSACTION 'rq_$t';"; sess_sync b "kqbp$N" >/dev/null; }
	send a "\\echo <<kqa$N>>"
	send a "DELETE FROM $t WHERE id = 1;"
	send a "\\echo <<kqad$N>>"
	w="$(observe a "kqad$N")"
	if [ "$end" = prepared ]; then send b "COMMIT PREPARED 'rq_$t';"; else send b "COMMIT;"; fi
	sess_sync b "kqbe$N" >/dev/null
	[ "$(sess_sync a "kqae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "kqa$N")"
	out="${out%%$'\n'*}"
	echo "$lw|$w|$out|$(q "$(printf "$ROW1" "$t")")"
}
K1KS_EXPECT="none|waits|ok|0:-1"
for spec in "idle 1:a DELETE of a row's new version waits for a FOR KEY SHARE taken on the old one while the update was open" \
	"prepared 1:a DELETE of a row's new version waits for a prepared FOR KEY SHARE taken on the old one while the update was open" \
	"idle 2:a DELETE of a row's version two updates on waits for a FOR KEY SHARE taken on the first while the updates were open"; do
	sp="${spec%%:*}"; nm="${spec#*:}"
	N=$((N + 1)); check "heap control: $nm" "$(k1ks heap ${sp% *} ${sp#* })" "$K1KS_EXPECT"
	N=$((N + 1)); check "$nm" "$(k1ks pgcolumnar ${sp% *} ${sp#* })" "$K1KS_EXPECT"
done
# K1' while the updating statement still runs (step 4c): c's AFTER UPDATE trigger waits on
# advisory lock 77, which a holds, so c's mark and pointer are in the shared table only, not
# yet flushed. b takes FOR KEY SHARE on the old version then, after c's capture.
k1mid() {	# k1mid AM -> "<b's wait>|<a's wait>|<a's outcome>|<row 1>"
	local am="$1" t lw w out i
	t="m${N}_${am:0:1}"
	fresh "$t" "$am"
	psql_run "CREATE OR REPLACE FUNCTION rl_gate77() RETURNS trigger LANGUAGE plpgsql AS \$\$
	          BEGIN PERFORM pg_advisory_lock_shared(77); PERFORM pg_advisory_unlock_shared(77); RETURN NULL; END \$\$;
	          CREATE TRIGGER ${t}_g AFTER UPDATE ON $t FOR EACH ROW EXECUTE FUNCTION rl_gate77();" >/dev/null
	send a "SELECT pg_advisory_lock(77);"
	sess_sync a "kma$N" >/dev/null
	send c "BEGIN; UPDATE $t SET v = 5 WHERE id = 1;"
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		        WHERE s.application_name = 'rl_c' AND l.locktype = 'advisory' AND NOT l.granted")" = 1 ] && break
		sleep 0.05
	done
	send b "\\echo <<kmb$N>>"
	send b "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	send b "\\echo <<kmbd$N>>"
	lw="$(observe b "kmbd$N")"
	send a "SELECT pg_advisory_unlock(77);"
	sess_sync a "kmau$N" >/dev/null
	sess_sync c "kmc$N" >/dev/null
	send c "COMMIT;"
	sess_sync c "kmce$N" >/dev/null
	sess_sync b "kmbs$N" >/dev/null
	send a "\\echo <<kmx$N>>"
	send a "DELETE FROM $t WHERE id = 1;"
	send a "\\echo <<kmxd$N>>"
	w="$(observe a "kmxd$N")"
	send b "COMMIT;"
	sess_sync b "kmbe$N" >/dev/null
	[ "$(sess_sync a "kmxe$N")" = yes ] || w="$w,a never finished"
	out="$(since a "kmx$N")"
	out="${out%%$'\n'*}"
	echo "$lw|$w|$out|$(q "$(printf "$ROW1" "$t")")"
}
N=$((N + 1)); check "heap control: a DELETE of a row's new version waits for a FOR KEY SHARE taken on the old one while the updating statement still ran" "$(k1mid heap)" "$K1KS_EXPECT"
N=$((N + 1)); check "a DELETE of a row's new version waits for a FOR KEY SHARE taken on the old one while the updating statement still ran" "$(k1mid pgcolumnar)" "$K1KS_EXPECT"
N=$((N + 1)); check "heap control: a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and sits idle in its transaction" "$(k1late heap idle)" "none|waits|23503|1:5|1"
N=$((N + 1)); check "a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and sits idle in its transaction" "$(k1late pgcolumnar idle)" "none|waits|23503|1:5|1"
N=$((N + 1)); check "heap control: a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and is prepared" "$(k1late heap prepared)" "none|waits|23503|1:5|1"
N=$((N + 1)); check "a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and is prepared" "$(k1late pgcolumnar prepared)" "none|waits|23503|1:5|1"

# ---- a row moved to another partition (B2) ----------------------------------------------
both "FOR UPDATE waiting for an UPDATE that moves the row to another partition fails with 40001 once it commits" \
	"waits|40001|0:-1" "waits|40001|0:-1" part "UPDATE %s SET id = 9001 WHERE id = 1;" COMMIT "$LK FOR UPDATE;"
both "a child insert waiting for an UPDATE that moves its parent to another partition fails with 40001, not 23503" \
	"waits|40001|0:-1" "waits|40001|0:-1" part "UPDATE %s SET id = 9001 WHERE id = 1;" COMMIT "INSERT INTO %s_c VALUES (1);"

# ---- G5: a foreign key to a partitioned parent with columnar partitions -----------------
both "G5: a child insert referencing a row of a partitioned parent with columnar partitions succeeds" \
	"none|ok|1" "none|ok|1" part "SELECT 1;" COMMIT "INSERT INTO %s_c VALUES (2500);" "" "" \
	"SELECT count(*)::text FROM %s_c WHERE pid = 2500"
both "G5: a child insert waits for an open DELETE of its parent row in a columnar partition and fails with 23503 once it commits" \
	"waits|23503|0" "waits|23503|0" part "DELETE FROM %s WHERE id = 2500;" COMMIT "INSERT INTO %s_c VALUES (2500);" "" "" \
	"SELECT count(*)::text FROM %s_c WHERE pid = 2500"
both "G5: a child insert waits for an open DELETE of its parent row in a columnar partition and succeeds once it rolls back" \
	"waits|ok|1" "waits|ok|1" part "DELETE FROM %s WHERE id = 2500;" ROLLBACK "INSERT INTO %s_c VALUES (2500);" "" "" \
	"SELECT count(*)::text FROM %s_c WHERE pid = 2500"
both "G5: DETACH PARTITION of a columnar partition holding a referenced row fails with 23503" \
	"none|23503|1" "none|23503|1" part "SELECT 1;" COMMIT "ALTER TABLE %s DETACH PARTITION %s_2;" "INSERT INTO %s_c VALUES (2500);" "" \
	"SELECT count(*)::text FROM %s_c WHERE pid = 2500"

# ---- an online rewrite and a row lock (B1) ----------------------------------------------
# rw AM: b holds FOR UPDATE on row 1 after rows 2..900 were deleted; c runs the rewrite
# and commits; a updates row 1 -> "<groups c rewrote>|<a's wait>|<a's outcome>|<row 1>"
# rw AM [FN] -> "<FN's result, or its SQLSTATE>|<a's wait>|<a's outcome>|<row 1>", FN rl_rewrite
# (compact_rewrite) or rl_recluster; with rl_recluster, FN's result reads "skipped"
# when it returned and row 1 kept its row number
rw() {
	local am="$1" fn="${2:-rl_rewrite}" t g w out c0 bf=""
	t="rw${N}_${am:0:1}"
	fresh "$t" "$am"
	# rows 2001..2900 too, so the rewrite has a group it must rewrite: one that does
	# nothing cannot pass (#2095 review B15)
	psql_run "DELETE FROM $t WHERE id BETWEEN 2 AND 900 OR id BETWEEN 2001 AND 2900;" >/dev/null
	c0="$(q "SELECT ctid FROM $t WHERE id = 1")"
	local c2; c2="$(q "SELECT ctid FROM $t WHERE id = 2901")"
	send b "\\echo <<rwbs$N>>"
	send b "BEGIN; SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	sess_sync b "rwb$N" >/dev/null
	case "$(since b "rwbs$N")" in ok*) ;; *) bf=",b failed: $(since b "rwbs$N")" ;; esac
	g="$(env PGOPTIONS='-c statement_timeout=10s' PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate -c "SELECT $fn('$t')" 2>&1)"
	local gerr=""
	case "$g" in *ERROR*) gerr=1; g="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*/\1/p' <<<"$g" | head -1)" ;; esac
	if [ "$fn" = rl_recluster ] && [ -z "$gerr" ] && [ -n "$g" ]; then
		[ "$(q "SELECT ctid FROM $t WHERE id = 1")" = "$c0" ] && g=skipped || g="moved row 1"
		[ "$(q "SELECT ctid FROM $t WHERE id = 2901")" = "$c2" ] && g="$g,2901 stayed" || g="$g,2901 moved"
	fi
	send a "\\echo <<rwa$N>>"
	send a "UPDATE $t SET v = 7 WHERE id = 1;"
	send a "\\echo <<rwad$N>>"
	w="$(observe a "rwad$N")"
	send b "ROLLBACK;"
	sess_sync b "rwbe$N" >/dev/null
	[ "$(sess_sync a "rwae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "rwa$N")"
	echo "${g:-no result}|$w|$out$bf|$(q "$(printf "$ROW1" "$t")")"
}
# on heap the control's UPDATE of the same rows waits for b, so it is run with
# statement_timeout and reads as 57014; the columnar rewrite skips the locked group
N=$((N + 1)); check "heap control: an UPDATE of a row held FOR UPDATE waits for the holder" "$(rw heap)" "57014|waits|ok|1:7"
N=$((N + 1)); check "compact_rewrite skips the row group of a row held FOR UPDATE, and an UPDATE of that row waits for the holder" "$(rw pgcolumnar)" "1|waits|ok|1:7"
N=$((N + 1)); check "heap control: an UPDATE of a row held FOR UPDATE waits for the holder, beside a recluster" "$(rw heap rl_recluster)" "57014|waits|ok|1:7"
N=$((N + 1)); check "recluster skips the row group of a row held FOR UPDATE, and an UPDATE of that row waits for the holder" "$(rw pgcolumnar rl_recluster)" "skipped,2901 moved|waits|ok|1:7"
both "FOR UPDATE waiting for an open rewrite that moved the row gets the moved row once it commits, as on heap" \
	"waits|ok:0|1:0" "waits|ok:0|1:0" "" "DELETE FROM %s WHERE id BETWEEN 2 AND 900; SELECT rl_rewrite('%s');" COMMIT "$LK FOR UPDATE;"
# Step 5b: a's snapshot predates the rewrite, which c runs and commits. On heap
# rl_rewrite is a non-key UPDATE, which a REPEATABLE READ or SERIALIZABLE FOR KEY SHARE,
# and so a foreign-key check, passes. A rewrite is not a change to the row, so the lock
# follows the rewrite's map to the moved row and returns the row a's snapshot sees
# (#2523). Until then it was 40001 (design item D).
RWMOVE="CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 1; DELETE FROM %s WHERE id BETWEEN 2 AND 900; SELECT rl_rewrite('%s'); INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = 1;"
for iso in "REPEATABLE READ" SERIALIZABLE; do
	both "at $iso, a child INSERT after a committed rewrite moved its parent row succeeds, as heap's control, a committed non-key UPDATE, does" \
		"none|ok|1:0:moved" "none|ok|1:0:moved" fk "SELECT 1;" COMMIT "INSERT INTO %s_c VALUES (1);" "BEGIN ISOLATION LEVEL $iso; SELECT count(*) FROM %s;" "ROLLBACK;" "SELECT rl_moved('%s')" \
		"$RWMOVE"
	both "at $iso, FOR KEY SHARE of a row a committed rewrite moved returns the row, as heap's control, a committed non-key UPDATE, does" \
		"none|ok:0|1:0:moved" "none|ok:0|1:0:moved" "" "SELECT 1;" COMMIT "$LK FOR KEY SHARE;" "BEGIN ISOLATION LEVEL $iso; SELECT count(*) FROM %s;" "ROLLBACK;" "SELECT rl_moved('%s')" \
		"$RWMOVE"
done

# ---- #2094: INSERT ... ON CONFLICT DO UPDATE, the acceptance arms -------------------------
# The upsert arms above cover the plain conflict, the same key twice, the waits, and
# REPEATABLE READ. These add partitions, DO UPDATE ... WHERE, the other arbiter forms, a
# conflicting row an online rewrite moved, the row's flush state, MERGE beside an upsert
# in one transaction, and a non-key upsert beside a FOR KEY SHARE. Each runs on heap as
# the control, with the same SQL. A count from RETURNING stands for the command tag:
# 1 for INSERT 0 1, 0 for INSERT 0 0.
#
# rl_merge(t): on pgcolumnar, merge_small_groups; on heap, an UPDATE that moves the same
# rows to new versions. rl_agree(t, k): whether the row with key k has two ctids in
# t_ct (saved before and after the rewrite), then its count and v read by an index scan
# and by a sequential scan, each named by its plan.
psql_run "CREATE OR REPLACE FUNCTION rl_merge(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
		EXECUTE format('UPDATE %s SET v = v WHERE id >= 5000', t);
		RETURN 0;
	END IF;
	RETURN pgcolumnar.merge_small_groups(t);
END \$\$;
CREATE OR REPLACE FUNCTION rl_by_index(t regclass, k int) RETURNS text LANGUAGE plpgsql
	SET enable_seqscan = off SET enable_bitmapscan = off SET pgcolumnar.enable_custom_scan = off AS \$\$
DECLARE p text := ''; l text; r text;
BEGIN
	FOR l IN EXECUTE format('EXPLAIN (COSTS OFF) SELECT count(*), min(v) FROM %s WHERE id = %s', t, k) LOOP p := p || l || ' '; END LOOP;
	EXECUTE format('SELECT count(*) || '':'' || coalesce(min(v), -1) FROM %s WHERE id = %s', t, k) INTO r;
	RETURN CASE WHEN p LIKE '%Index Scan%' THEN 'index' ELSE 'not an index scan' END || ':' || r;
END \$\$;
CREATE OR REPLACE FUNCTION rl_by_seq(t regclass, k int) RETURNS text LANGUAGE plpgsql
	SET enable_indexscan = off SET enable_indexonlyscan = off SET enable_bitmapscan = off AS \$\$
DECLARE p text := ''; l text; r text;
BEGIN
	FOR l IN EXECUTE format('EXPLAIN (COSTS OFF) SELECT count(*), min(v) FROM %s WHERE id = %s', t, k) LOOP p := p || l || ' '; END LOOP;
	EXECUTE format('SELECT count(*) || '':'' || coalesce(min(v), -1) FROM %s WHERE id = %s', t, k) INTO r;
	RETURN CASE WHEN p NOT LIKE '%Index%' THEN 'seq' ELSE 'not a seq scan' END || ':' || r;
END \$\$;
CREATE OR REPLACE FUNCTION rl_agree(t regclass, k int) RETURNS text LANGUAGE plpgsql AS \$\$
DECLARE m text;
BEGIN
	EXECUTE format('SELECT CASE count(DISTINCT c) WHEN 2 THEN ''moved'' ELSE ''not moved'' END FROM %s', t::text || '_ct') INTO m;
	RETURN m || '|' || rl_by_index(t, k) || '|' || rl_by_seq(t, k);
END \$\$;" >/dev/null

# An INSERT writes its row group when its statement ends, even inside an open
# transaction, so an upsert in a later statement of the same transaction meets a
# flushed row. A row is still buffered only inside its own statement: the writable CTE
# arm below, and the AFTER ROW trigger arms above.
fresh fl pgcolumnar
check "premise: #2094: on pgcolumnar, an INSERT in an open transaction writes its row group when the statement ends, before any read" \
	"$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX \
		-c "BEGIN" -c "INSERT INTO fl VALUES (5000, 1)" \
		-c "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('fl')" \
		-c "ROLLBACK" 2>&1)" "4"

PART2="SELECT string_agg(id || ':' || v, ',' ORDER BY id) FILTER (WHERE id IN (1, 2500)) || '|' || count(*) FROM %s"
PART0="SELECT string_agg(id || ':' || v, ',' ORDER BY id) FILTER (WHERE id IN (0, 5000)) || '|' || count(*) FROM %s"
ROW5000="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 5000"
UPSR="WITH r AS (INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;"
UPS5000="WITH r AS (INSERT INTO %s AS x VALUES (5000, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;"
MRG="MERGE INTO %s x USING (VALUES (1, 5)) s(id, v) ON x.id = s.id WHEN MATCHED THEN UPDATE SET v = x.v + s.v"
# 1. partitions
both "#2094: ON CONFLICT DO UPDATE through a partitioned table updates the conflicting row in each columnar partition" \
	"none|ok:1:10,2500:25|1:10,2500:25|3000" "none|ok:1:10,2500:25|1:10,2500:25|3000" part "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (1, 10), (2500, 25) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r;" "" "" "$PART2"
both "#2094: ON CONFLICT DO UPDATE through a partitioned table inserts the rows that conflict with nothing, in each columnar partition" \
	"none|ok:0:5,5000:50|0:5,5000:50|3002" "none|ok:0:5,5000:50|0:5,5000:50|3002" part "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (0, 5), (5000, 50) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r;" "" "" "$PART0"
both "#2094: ON CONFLICT DO UPDATE through a table with a heap and a columnar partition updates the conflicting row in each" \
	"none|ok:1:10,2500:25|1:10,2500:25|3000" "none|ok:1:10,2500:25|1:10,2500:25|3000" mixpart "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (1, 10), (2500, 25) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r;" "" "" "$PART2"
both "#2094: ON CONFLICT DO UPDATE through a table with a heap and a columnar partition inserts the rows that conflict with nothing, in each" \
	"none|ok:0:5,5000:50|0:5,5000:50|3002" "none|ok:0:5,5000:50|0:5,5000:50|3002" mixpart "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (0, 5), (5000, 50) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r;" "" "" "$PART0"
# 2. DO UPDATE ... WHERE
both "#2094: ON CONFLICT DO UPDATE ... WHERE, true for the conflicting row, updates it from EXCLUDED and the row's own columns" \
	"none|ok:1:11|1:11" "none|ok:1:11|1:11" "" "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v + x.v + 1 WHERE EXCLUDED.v > x.v AND x.id = 1 RETURNING v) SELECT count(*) || ':' || coalesce(min(v), -1) FROM r;"
both "#2094: ON CONFLICT DO UPDATE ... WHERE, false for the conflicting row, inserts nothing and leaves the row unchanged" \
	"none|ok:0:-1|1:0" "none|ok:0:-1|1:0" "" "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE x.v > EXCLUDED.v AND x.id = 1 RETURNING v) SELECT count(*) || ':' || coalesce(min(v), -1) FROM r;"
# 3. the arbiter named by its constraint, by an expression index, by a partial index
both "#2094: ON CONFLICT ON CONSTRAINT the primary key DO UPDATE updates the conflicting row" \
	"none|ok:1:10|1:10" "none|ok:1:10|1:10" "" "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (1, 10) ON CONFLICT ON CONSTRAINT %s_pkey DO UPDATE SET v = EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;"
both "#2094: ON CONFLICT ((lower(k))) DO UPDATE on a unique expression index updates the row whose key differs only in case" \
	"none|ok:1:1:10|1:1:10:k1" "none|ok:1:1:10|1:1:10:k1" lowerk "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (9001, 10, 'k1') ON CONFLICT ((lower(k))) DO UPDATE SET v = EXCLUDED.v, k = EXCLUDED.k RETURNING id, v) SELECT count(*) || ':' || min(id) || ':' || min(v) FROM r;" "" "" \
	"SELECT count(*) || ':' || min(id) || ':' || min(v) || ':' || min(k) FROM %s WHERE lower(k) = 'k1'"
both "#2094: ON CONFLICT (k) WHERE <the partial unique index's predicate> DO UPDATE updates the conflicting row" \
	"none|ok:1:1:10|1:1:10" "none|ok:1:1:10|1:1:10" partk "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (9001, 10, 'K1') ON CONFLICT (k) WHERE v >= 0 DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT count(*) || ':' || min(id) || ':' || min(v) FROM r;" "" "" \
	"SELECT count(*) || ':' || min(id) || ':' || min(v) FROM %s WHERE k = 'K1'"
both "#2094: ON CONFLICT (k) WHERE <the partial unique index's predicate> inserts a row outside the predicate beside the row with its key" \
	"none|ok:1:9002:-1|2:2:-1" "none|ok:1:9002:-1|2:2:-1" partk "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (9002, -1, 'K2') ON CONFLICT (k) WHERE v >= 0 DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT count(*) || ':' || min(id) || ':' || min(v) FROM r;" "" "" \
	"SELECT count(*) || ':' || min(id) || ':' || min(v) FROM %s WHERE k = 'K2'"
# 4. a conflicting row a committed online rewrite moved (c rewrites and commits before a)
both "#2094: ON CONFLICT DO UPDATE of a row a committed compact_rewrite moved updates it once, and an index scan and a sequential scan agree" \
	"none|ok:1:10|moved|index:1:10|seq:1:10" "none|ok:1:10|moved|index:1:10|seq:1:10" "" "SELECT 1;" COMMIT "$UPSR" "" "" \
	"SELECT rl_agree('%s', 1)" \
	"CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 1; DELETE FROM %s WHERE id BETWEEN 2 AND 900; SELECT rl_rewrite('%s'); INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = 1;"
both "#2094: ON CONFLICT DO UPDATE of a row a committed merge_small_groups moved updates it once, and an index scan and a sequential scan agree" \
	"none|ok:1:10|moved|index:1:10|seq:1:10" "none|ok:1:10|moved|index:1:10|seq:1:10" "" "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s VALUES (5000, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;" "" "" \
	"SELECT rl_agree('%s', 5000)" \
	"INSERT INTO %s SELECT g, 0 FROM generate_series(5000, 5299) g; INSERT INTO %s SELECT g, 0 FROM generate_series(5300, 5599) g; INSERT INTO %s SELECT g, 0 FROM generate_series(5600, 5899) g; CREATE TABLE %s_ct AS SELECT ctid AS c FROM %s WHERE id = 5000; VACUUM %s; SELECT rl_merge('%s'); INSERT INTO %s_ct SELECT ctid FROM %s WHERE id = 5000;"
# 5. the conflicting row buffered, or flushed
both "#2094: ON CONFLICT DO UPDATE meeting the row a writable CTE of the same statement inserted, still buffered, fails with 21000" \
	"none|21000|0:-1" "none|21000|0:-1" "" "SELECT 1;" COMMIT \
	"WITH i AS (INSERT INTO %s VALUES (5000, 1) RETURNING id) INSERT INTO %s AS x SELECT id, 10 FROM i ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v;" "" "" "$ROW5000"
both "#2094: ON CONFLICT DO UPDATE of the row an earlier statement of the same transaction inserted updates it" \
	"none|ok:1:11|1:11" "none|ok:1:11|1:11" "" "SELECT 1;" COMMIT "$UPS5000" \
	"BEGIN; INSERT INTO %s VALUES (5000, 1);" "COMMIT;" "$ROW5000"
both "#2094: ON CONFLICT DO UPDATE of the transaction's own row after a read of the table updates it" \
	"none|ok:1:11|1:11" "none|ok:1:11|1:11" "" "SELECT 1;" COMMIT "$UPS5000" \
	"BEGIN; INSERT INTO %s VALUES (5000, 1); SELECT count(*) FROM %s;" "COMMIT;" "$ROW5000"
both "#2094: ON CONFLICT DO UPDATE of a row another transaction inserted and committed updates it" \
	"none|ok:1:11|1:11" "none|ok:1:11|1:11" "" "SELECT 1;" COMMIT "$UPS5000" "" "" "$ROW5000" \
	"INSERT INTO %s VALUES (5000, 1);"
# 6. MERGE and an upsert on the same row in one transaction
both "#2094: MERGE ... WHEN MATCHED UPDATE, then ON CONFLICT DO UPDATE of the same row in the same transaction, applies both" \
	"none|ok:1:15|1:15" "none|ok:1:15|1:15" "" "SELECT 1;" COMMIT \
	"WITH r AS (INSERT INTO %s AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;" \
	"BEGIN; $MRG;" "COMMIT;"
both "#2094: ON CONFLICT DO UPDATE, then MERGE ... WHEN MATCHED UPDATE of the same row in the same transaction, applies both" \
	"none|ok|1:15" "none|ok|1:15" "" "SELECT 1;" COMMIT "$MRG WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v);" \
	"BEGIN; INSERT INTO %s AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v;" "COMMIT;"
# 7. a non-key upsert beside a FOR KEY SHARE. a also sets lock_timeout = 3 s, so an
# upsert that blocked fails within 3 s with 55P03, besides showing as "waits".
both "#2094: ON CONFLICT DO UPDATE of a non-key column does not wait for an open FOR KEY SHARE of the row" \
	"none|ok|1:10" "none|ok|1:10" "" "$LK FOR KEY SHARE;" ROLLBACK \
	"INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;" \
	"BEGIN; SET LOCAL lock_timeout = '3s';" "COMMIT;"
both "#2094: ON CONFLICT DO UPDATE of a non-key column does not wait for an open child insert's foreign-key check" \
	"none|ok|1:10" "none|ok|1:10" fk "INSERT INTO %s_c VALUES (1);" COMMIT \
	"INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;" \
	"BEGIN; SET LOCAL lock_timeout = '3s';" "COMMIT;"
both "#2094: ON CONFLICT DO UPDATE of the key waits for an open FOR KEY SHARE of the row, and moves the row once it rolls back" \
	"waits|ok|0:-1" "waits|ok|0:-1" "" "$LK FOR KEY SHARE;" ROLLBACK \
	"INSERT INTO %s VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id + 9000;" \
	"BEGIN; SET LOCAL lock_timeout = '3s';" "COMMIT;"

# ---- a queue drained by eight workers with SKIP LOCKED ----------------------------------
# Each worker takes the first job it can lock, deletes it and logs it, one job per
# transaction, until it finds none it can lock. A worker that stops early leaves the
# rest to the others, so the check is on the totals. Each worker also records that it
# finished, and, whenever it found no job it could lock, how many jobs were left. The
# other seven hold at most one job each, so more than 7 left means a worker skipped a
# job nobody held.
queue() {	# queue AM -> "<jobs logged>|<distinct jobs>|<jobs left>|<workers done>|<most left when idle>"
	local t="qu_${1:0:1}" i
	psql_run "DROP TABLE IF EXISTS $t, ${t}_log; CREATE TABLE $t (id int PRIMARY KEY, v int) USING $1;
	          INSERT INTO $t SELECT g, 0 FROM generate_series(1, 1000) g;
	          CREATE TABLE ${t}_log (id int, w int);
	          DROP TABLE IF EXISTS ${t}_idle, ${t}_done; CREATE TABLE ${t}_idle (w int, left_n int); CREATE TABLE ${t}_done (w int);
	          CREATE OR REPLACE PROCEDURE ${t}_work(w int) LANGUAGE plpgsql AS \$\$
	          DECLARE j int; idle int := 0;
	          BEGIN
	            LOOP
	              SELECT id INTO j FROM $t ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED;
	              IF NOT FOUND THEN
	                INSERT INTO ${t}_idle SELECT w, count(*) FROM $t;
	                COMMIT;
	                EXIT WHEN NOT EXISTS (SELECT 1 FROM $t) OR idle > 200;
	                idle := idle + 1; PERFORM pg_sleep(0.01); CONTINUE;
	              END IF;
	              DELETE FROM $t WHERE id = j;
	              INSERT INTO ${t}_log VALUES (j, w);
	              COMMIT;
	            END LOOP;
	            INSERT INTO ${t}_done VALUES (w);
	          END \$\$;" >/dev/null 2>&1
	local pids=()
	for i in 1 2 3 4 5 6 7 8; do
		env PGOPTIONS='-c statement_timeout=120s' PATH="$PGC_BINDIR:$PATH" \
			psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -c "CALL ${t}_work($i);" >"$W/q$i.out" 2>&1 &
		pids+=($!)
	done
	wait "${pids[@]}"
	q "SELECT (SELECT count(*) FROM ${t}_log) || '|' || (SELECT count(DISTINCT id) FROM ${t}_log) || '|' || (SELECT count(*) FROM $t)
	     || '|' || (SELECT count(*) FROM ${t}_done) || '|' || CASE WHEN (SELECT coalesce(max(left_n), 0) FROM ${t}_idle) <= 7 THEN 'at most 7' ELSE (SELECT max(left_n) FROM ${t}_idle)::text END"
}
check "heap control: eight workers draining 1000 jobs with FOR UPDATE SKIP LOCKED process each job exactly once, all finish, and none skips a job nobody holds" "$(queue heap)" "1000|1000|0|8|at most 7"
check "eight workers draining 1000 jobs with FOR UPDATE SKIP LOCKED process each job exactly once, all finish, and none skips a job nobody holds" "$(queue pgcolumnar)" "1000|1000|0|8|at most 7"

sess_close() { send "$1" "\\q"; exec {SFD[$1]}>&-; wait "${SPID[$1]}" 2>/dev/null; }
sess_close a
sess_close b
sess_close c
check "no backend was terminated by a signal" \
	"$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
