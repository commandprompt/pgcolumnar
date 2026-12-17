#!/usr/bin/env bash
#
# A maintenance verb runs the table's own code as the table's owner (#2053).
#
# An online rewrite moves live rows into fresh groups and puts each one back into
# every index itself (src/columnar_index.c, the rewrite route). That evaluates each
# index expression and each partial-index predicate, which are functions the TABLE
# OWNER chose. They ran as whoever called the verb. The maintenance daemon calls
# compact_rewrite and recluster as the bootstrap superuser, and a superuser may call
# any verb on any table, so an unprivileged owner's function ran with superuser
# rights. Core closed that hole for VACUUM, CLUSTER, REINDEX and CREATE INDEX
# (CVE-2022-1552): index_build and cluster_rel switch to the owner with
# SECURITY_RESTRICTED_OPERATION, on every supported major. merge_small_groups
# (#2254) re-inserts the rows of the runs it merges by the same route.
#
# mallory owns the table and is nothing else: she holds no USAGE on schema
# pgcolumnar (a premise per verb), like an owner whose table the daemon rewrites.
# Her function seen() is one index's expression and another's predicate, and it
# raises a NOTICE naming current_user, whether setting `role` is refused (how a
# security-restricted operation shows from SQL), and its search_path. A superuser
# runs each verb in one transaction, and every notice must name mallory,
# restricted, under `pg_catalog, pg_temp` from PostgreSQL 17 (RestrictSearchPath)
# and the caller's path on 15 and 16. vacuum, vacuum_sorted, cluster and
# cluster_hilbert rebuild through core's index_build and are held to the same
# answer.
#
# THE OWNER IS JUDGED AFTER THE LOCK (#2056 review). Every verb checked ownership
# before table_open (#568). The online rewrites then switch to the relowner read
# after the lock, and core's reindex_relation does the same for vacuum and
# vacuum_sorted, so an ALTER TABLE ... OWNER TO a superuser that committed while
# the old owner waited for the lock ran her index code as that superuser. Made
# deterministic with locks, for all eight verbs: a superuser session holds
# ALTER TABLE m OWNER TO <itself> uncommitted, mallory (SET ROLE, holding USAGE on
# pgcolumnar for this arm only) calls the verb and is seen waiting for m's lock in
# pg_locks, and only then does the ALTER commit. The verb must refuse her (42501),
# run none of the index code, and leave her role as it was.
#
# An error in the owner's code mid-rewrite, inside a SAVEPOINT rolled back to, and
# a second, no-op pass of each online rewrite must leave the caller as it was: the
# current user, the search_path, and a SET ROLE that is not refused. The abort case
# is restored by core's subtransaction abort, the no-op case by the verb itself.
#
# The same race for every other owner-only entry point that checked by Oid and
# then waited in table_open (#2472): expire, compact, truncate, add_projection,
# drop_projection, the debug hooks debug_advance_reserved_offset and
# debug_set_metapage_version, and vm_selftest and vm_is_visible. The heir is an
# ordinary role. Each must refuse the former owner (42501), and expire must keep
# the heir's rows. Without a race, a non-owner is refused and the owner succeeds.
#
# The pytest twin is test/pytest/test_maintenance_runs_as_owner.py, with the same
# check names.
#
# Usage:  test/maintenance_runs_as_owner.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

ROLE=pgc_mallory
TAG=pgc2053
OUT="$PGC_WORKDIR/mro"
mkdir -p "$OUT"
VERBS=("compact_rewrite('m', 0.0)" "recluster('m', 'id')" "recluster_hilbert('m', 'id', 'v')"
	"vacuum('m')" "vacuum_sorted('m', 'id')" "cluster('m', 'id')" "cluster_hilbert('m', 'id', 'v')"
	"merge_small_groups('m')")
# The four online row-rewriting verbs that switch_to_owner / restore_caller wrap.
REWRITE_VERBS=("compact_rewrite('m', 0.0)" "recluster('m', 'id')" "recluster_hilbert('m', 'id', 'v')"
	"merge_small_groups('m')")

# psql_script FILE SQL -- run SQL as a script (no ON_ERROR_STOP), stdout and stderr
# (the NOTICEs and the errors, with their SQLSTATEs) into FILE.
psql_script() {
	env PATH="$PGC_BINDIR:$PATH" psql -X -At -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v VERBOSITY=verbose >"$1" 2>&1 <<<"$2"
}

common() {	# the role, no USAGE on schema pgcolumnar, seen(); the table dropped
	psql_run "DO \$\$ BEGIN CREATE ROLE $ROLE NOSUPERUSER;
	          EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;"
	psql_run "REVOKE USAGE ON SCHEMA pgcolumnar FROM $ROLE;"
	psql_run "DROP TABLE IF EXISTS m;"
	# The probe for a security-restricted operation: setting `role` is refused
	# inside one. The block always ends in an exception, so the setting is rolled
	# back whichever way it went.
	psql_run "CREATE OR REPLACE FUNCTION seen(x int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS \$\$
	  DECLARE why text; BEGIN
	    BEGIN PERFORM pg_catalog.set_config('role', current_user, true);
	      RAISE EXCEPTION 'unrestricted';
	    EXCEPTION WHEN OTHERS THEN why := SQLERRM; END;
	    RAISE NOTICE '$TAG user=% restricted=% path=%', current_user,
	      CASE WHEN why LIKE '%security-restricted%' THEN 'yes' ELSE 'no' END,
	      current_setting('search_path');
	    RETURN x; END \$\$;"
	psql_run "ALTER FUNCTION seen(int) OWNER TO $ROLE;"
}

fixture() {	# three groups, a third of each deleted, both indexes, owned by mallory
	common
	psql_run "CREATE TABLE m (id int, v int) USING pgcolumnar;"
	psql_run "SELECT pgcolumnar.set_options('m', stripe_row_limit => 1000, chunk_group_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO m SELECT g, (g * 7919) % 3000 FROM generate_series(1, 3000) g;"
	psql_run "CREATE INDEX m_expr ON m ((seen(v)));"
	psql_run "CREATE INDEX m_part ON m (id) WHERE seen(id) > 0;"
	psql_run "DELETE FROM m WHERE id % 3 = 0;"
	psql_run "ALTER TABLE m OWNER TO $ROLE;"
}

settle_horizon() {	# wait until no other session holds a snapshot older than now (as #2293)
	local x i old="SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
	x="$(q "SELECT txid_current() % 4294967296;")"
	old="$old AND (age(backend_xmin) > age('$x'::xid) OR age(backend_xid) > age('$x'::xid))"
	for i in $(seq 1 600); do [ "$(q "$old;")" = "0" ] && return 0; sleep 0.1; done
	echo "NOTE  settle_horizon: a session still holds a snapshot older than xid $x"
}

small_fixture() {	# 600 committed single-row groups, settled and vacuumed, owned by mallory
	common
	psql_run "CREATE TABLE m (id int, v int) USING pgcolumnar;"
	psql_run "SELECT pgcolumnar.set_options('m', stripe_row_limit => 1000);" >/dev/null
	psql_run "DO \$\$ BEGIN FOR i IN 1..600 LOOP INSERT INTO m VALUES (i, (i * 7919) % 3000);
	          COMMIT; END LOOP; END \$\$;"
	psql_run "CREATE INDEX m_expr ON m ((seen(v)));"
	psql_run "CREATE INDEX m_part ON m (id) WHERE seen(id) > 0;"
	psql_run "ALTER TABLE m OWNER TO $ROLE;"
	settle_horizon
	psql_run "VACUUM m;"
}

fixture_for() { case "$1" in merge_small_groups) small_fixture ;; *) fixture ;; esac; }

line() { sed -n "s/^$1=//p" "$2" | head -1; }	# line KEY FILE -> the value of KEY=...
NOTICE_RE="^NOTICE: *\(00000: \)\{0,1\}$TAG"
users() {	# users FILE -> "user=X restricted=Y" per distinct pair, sorted, space-joined
	sed -n "s/$NOTICE_RE \(user=[^ ]* restricted=[^ ]*\) path=.*/\2/p" "$1" \
		| LC_ALL=C sort -u | paste -sd' ' -
}
paths() {	# paths FILE -> each distinct search_path, sorted, " | "-joined
	sed -n "s/$NOTICE_RE user=[^ ]* restricted=[^ ]* path=//p" "$1" \
		| LC_ALL=C sort -u | awk 'NR > 1 { printf " | " } { printf "%s", $0 } END { print "" }'
}
evaluations() { grep -c "$NOTICE_RE " "$1"; }
first_sqlstate() {	# first_sqlstate FILE -> the SQLSTATE of the first ERROR, or "none"
	local s
	s="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): .*/\1/p' "$1" | head -1)"
	echo "${s:-none}"
}
at_least_one() { pgc_is_number "$1" && [ "$1" -ge 1 ] && echo yes || echo "no [$1]"; }
IDENTITY="SELECT 'super=' || CASE WHEN rolsuper THEN 'True' ELSE 'False' END FROM pg_roles WHERE rolname = current_user;
SELECT 'caller=' || current_user;
SELECT 'path=' || current_setting('search_path');"
AFTER="SELECT 'after=' || current_user;
SELECT 'path_after=' || current_setting('search_path');"
UNRESTRICTED="SET LOCAL role TO $ROLE;
SELECT 'switched=' || current_user;
RESET role;
SELECT 'restored=' || current_user;"

# ---- every row-rewriting verb, called by a superuser on mallory's table ----------
for call in "${VERBS[@]}"; do
	fn="${call%%(*}"
	fixture_for "$fn"
	check_text "premise: $ROLE lacks USAGE on schema pgcolumnar before $fn" \
		"$(q "SELECT CASE WHEN has_schema_privilege('$ROLE', 'pgcolumnar', 'USAGE') THEN 'True' ELSE 'False' END;")" "False"
	f="$OUT/$fn.verb"
	# One transaction, so the identity read after the verb is the one the verb left
	# behind: a commit does not reset it, only an abort does.
	psql_script "$f" "BEGIN;
$IDENTITY
SELECT 'returned=' || pgcolumnar.$call;
$AFTER
COMMIT;"
	path="$(line path "$f")"
	check_text "premise: the caller of $fn is a superuser" "$(line super "$f")" "True"
	[ "$fn" = merge_small_groups ] &&
		check "premise: $fn retired at least one group" "$(at_least_one "$(line returned "$f")")" "yes"
	check_text "$fn: the caller is the current user again once it returns" "$(line after "$f")" "$(line caller "$f")"
	check_text "$fn: the caller's search_path is back once it returns" "$(line path_after "$f")" "$path"
	check "premise: $fn evaluated mallory's index code" "$(at_least_one "$(evaluations "$f")")" "yes"
	check_text "$fn: every evaluation ran as the owner, security-restricted" "$(users "$f")" "user=$ROLE restricted=yes"
	check "premise: the caller's search_path before $fn is not the pin" \
		"$([ "$path" != "pg_catalog, pg_temp" ] && echo yes || echo "no [$path]")" "yes"
	# Every version: the verb's SQL function pins search_path (#2483), and from
	# 17 switch_to_owner also calls RestrictSearchPath(). The premise above makes
	# the caller's path differ, so a missing pin on 15 or 16 shows here (#2511).
	check_text "$fn: every evaluation ran under the pinned search_path pg_catalog, pg_temp" \
		"$(paths "$f")" "pg_catalog, pg_temp"
done

# ---- the ownership race: the owner is judged again after the lock ----------------
psql_run "DROP TABLE IF EXISTS race_go; CREATE TABLE race_go (x int);"
SU="$(q "SELECT current_user;")"
for call in "${VERBS[@]}"; do
	fn="${call%%(*}"
	fixture_for "$fn"
	psql_run "GRANT USAGE ON SCHEMA pgcolumnar TO $ROLE;"
	psql_run "TRUNCATE race_go;"
	# The holder: ALTER OWNER uncommitted (AccessExclusiveLock on m) until race_go
	# has a row, bounded at five minutes.
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2053_holder psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" >"$OUT/$fn.holder" 2>&1 <<<"BEGIN;
ALTER TABLE m OWNER TO \"$SU\";
DO \$\$ BEGIN FOR i IN 1..3000 LOOP EXIT WHEN EXISTS (SELECT 1 FROM race_go);
  PERFORM pg_sleep(0.1); END LOOP; END \$\$;
COMMIT;" &
	holder=$!
	for _i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		        WHERE a.application_name = 'pgc2053_holder' AND l.granted
		          AND l.mode = 'AccessExclusiveLock' AND l.relation = 'm'::regclass;")" = 1 ] && break
		sleep 0.05
	done
	# mallory, still m's owner in every committed catalog row, calls the verb.
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2053_mallory psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -v VERBOSITY=verbose >"$OUT/$fn.race" 2>&1 <<<"SET ROLE $ROLE;
SELECT pgcolumnar.$call;
SELECT 'after=' || current_user;" &
	worker=$!
	queued=False
	for _i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		        WHERE a.application_name = 'pgc2053_mallory' AND l.locktype = 'relation'
		          AND l.relation = 'm'::regclass AND NOT l.granted AND a.wait_event_type = 'Lock';")" = 1 ] \
			&& { queued=True; break; }
		kill -0 "$worker" 2>/dev/null || break
		sleep 0.05
	done
	psql_run "INSERT INTO race_go VALUES (1);"	# commit the ALTER whatever the poll saw
	finished=False
	for _i in $(seq 1 300); do
		kill -0 "$worker" 2>/dev/null || { finished=True; break; }
		sleep 0.05
	done
	[ "$finished" = True ] || kill "$worker" 2>/dev/null
	wait "$worker"; wait "$holder"
	check_text "premise: $fn passed the pre-lock check and queued on m's lock" "$queued" "True"
	check_text "premise: $fn finished after the ownership change committed" "$finished" "True"
	check_text "$fn: refused with 42501 after ownership changed during lock wait" \
		"$(first_sqlstate "$OUT/$fn.race")" "42501"
	check_num "$fn: index code never ran after ownership changed" "$(evaluations "$OUT/$fn.race")" "0"
	check_text "$fn: caller role unchanged after refusal" "$(line after "$OUT/$fn.race")" "$ROLE"
	psql_run "REVOKE USAGE ON SCHEMA pgcolumnar FROM $ROLE;"
done

# ---- an error in the owner's index code, rolled back to a savepoint --------------
for call in "${REWRITE_VERBS[@]}"; do
	fn="${call%%(*}"
	fixture_for "$fn"
	psql_run "CREATE OR REPLACE FUNCTION seen(x int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS \$\$
	  BEGIN RAISE EXCEPTION 'pgc2053 abort' USING ERRCODE = 'P0001'; END \$\$;"
	psql_run "ALTER FUNCTION seen(int) OWNER TO $ROLE;"
	f="$OUT/$fn.abort"
	psql_script "$f" "BEGIN;
$IDENTITY
SAVEPOINT sp;
SELECT pgcolumnar.$call;
ROLLBACK TO SAVEPOINT sp;
$AFTER
$UNRESTRICTED
COMMIT;"
	check_text "premise: the caller of $fn is a superuser before the savepoint rollback" "$(line super "$f")" "True"
	check_text "premise: $fn evaluated seen() and hit the planted error" "$(first_sqlstate "$f")" "P0001"
	check_text "$fn: current_user is the caller again after savepoint rollback" "$(line after "$f")" "$(line caller "$f")"
	check_text "$fn: search_path is back after savepoint rollback" "$(line path_after "$f")" "$(line path "$f")"
	# as the pytest file's _check_caller_unrestricted(cur, expect, caller, fn, where)
	where="after savepoint rollback"
	check_text "$fn: SET ROLE succeeds unrestricted $where" "$(line switched "$f")" "$ROLE"
	check_text "$fn: RESET role restores the caller $where" "$(line restored "$f")" "$(line caller "$f")"
done

# ---- a no-op second pass gives the caller back -----------------------------------
for call in "${REWRITE_VERBS[@]}"; do
	fn="${call%%(*}"
	fixture_for "$fn"
	first="$(q "SELECT pgcolumnar.$call;")"
	f="$OUT/$fn.noop"
	psql_script "$f" "BEGIN;
$IDENTITY
SELECT 'returned=' || pgcolumnar.$call;
$AFTER
$UNRESTRICTED
COMMIT;"
	check_text "premise: the caller of $fn is a superuser before the no-op pass" "$(line super "$f")" "True"
	check "premise: $fn rewrote at least one group before the no-op pass" "$(at_least_one "$first")" "yes"
	check_num "premise: $fn was a no-op on the second pass" "$(line returned "$f")" "0"
	check_num "premise: $fn no-op evaluated no index code" "$(evaluations "$f")" "0"
	check_text "$fn: current_user is the caller again after no-op" "$(line after "$f")" "$(line caller "$f")"
	check_text "$fn: search_path is back after no-op" "$(line path_after "$f")" "$(line path "$f")"
	# as the pytest file's _check_caller_unrestricted(cur, expect, caller, fn, where)
	where="after no-op"
	check_text "$fn: SET ROLE succeeds unrestricted $where" "$(line switched "$f")" "$ROLE"
	check_text "$fn: RESET role restores the caller $where" "$(line restored "$f")" "$(line caller "$f")"
done

# ---- the owner is judged after the lock in every owner-only entry point (#2472) ----
# expire, compact, truncate, add_projection, drop_projection, the two debug hooks
# and the two visibility-map helpers checked ownership before the lock wait only.
# The same race as above, with a holder keeping ALTER TABLE t OWNER TO the heir
# (an ordinary role, as in the issue) uncommitted until the owner's call is seen
# waiting for t's lock. Each must refuse her with 42501, and expire must keep the
# heir's rows. Two controls: without a race a non-owner is refused, and the owner's
# own call succeeds.
OWNER2472=pgc_m2472
HEIR2472=pgc_b2472
ROWS2472=3000
RECHECK_VERBS=("pgcolumnar.expire('t')" "pgcolumnar.compact('t')" "pgcolumnar.truncate('t')"
	"pgcolumnar.add_projection('t', 'p2', ARRAY['id'])" "pgcolumnar.drop_projection('t', 'p')"
	"debug_advance_reserved_offset('t', 1)" "debug_set_metapage_version('t', 2, 2)"
	"pgcolumnar.vm_selftest('t', 7)" "pgcolumnar.vm_is_visible('t', 7)")
for role in "$OWNER2472" "$HEIR2472"; do
	psql_run "DO \$\$ BEGIN CREATE ROLE $role NOSUPERUSER;
	          EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;"
done
psql_run "GRANT USAGE ON SCHEMA public TO $OWNER2472, $HEIR2472;"
psql_run "GRANT USAGE ON SCHEMA pgcolumnar TO $OWNER2472;"
psql_run "GRANT EXECUTE ON FUNCTION pgcolumnar.vm_selftest(regclass, int),
          pgcolumnar.vm_is_visible(regclass, int) TO $OWNER2472;"
# The debug hooks, bound as the native suites bind them. debug_set_metapage_version
# writes back the version t already has (COLUMNAR_VERSION_MAJOR/MINOR, src/columnar.h).
psql_run "CREATE OR REPLACE FUNCTION debug_advance_reserved_offset(regclass, int)
  RETURNS void AS 'pgcolumnar', 'pgcolumnar_debug_advance_reserved_offset' LANGUAGE C;"
psql_run "CREATE OR REPLACE FUNCTION debug_set_metapage_version(regclass, int, int)
  RETURNS void AS 'pgcolumnar', 'pgcolumnar_debug_set_metapage_version' LANGUAGE C;"

recheck_fixture() {	# recheck_fixture OWNER -- 3000 expired rows, retention, projection p
	psql_run "DROP TABLE IF EXISTS t;"
	psql_run "CREATE TABLE t (id int, ts timestamptz) USING pgcolumnar;"
	psql_run "INSERT INTO t SELECT g, now() - interval '10 days' FROM generate_series(1, $ROWS2472) g;"
	# a superuser declares the retention, as before #2477 its owner could not
	psql_run "SELECT pgcolumnar.set_options('t', ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
	psql_run "SELECT pgcolumnar.add_projection('t', 'p', ARRAY['id']);" >/dev/null
	psql_run "ALTER TABLE t OWNER TO $1;"
}
call_as_owner() {	# call_as_owner CALL FILE -- the call as OWNER2472, output into FILE
	psql_script "$2" "SET ROLE $OWNER2472;
SELECT $1;"
}
verb_name() { local v="${1%%(*}"; echo "${v##*.}"; }

for call in "${RECHECK_VERBS[@]}"; do
	fn="$(verb_name "$call")"
	recheck_fixture "$OWNER2472"
	psql_run "TRUNCATE race_go;"
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2472_holder psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" >"$OUT/$fn.holder2472" 2>&1 <<<"BEGIN;
ALTER TABLE t OWNER TO $HEIR2472;
DO \$\$ BEGIN FOR i IN 1..3000 LOOP EXIT WHEN EXISTS (SELECT 1 FROM race_go);
  PERFORM pg_sleep(0.1); END LOOP; END \$\$;
COMMIT;" &
	holder=$!
	for _i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		        WHERE a.application_name = 'pgc2472_holder' AND l.granted
		          AND l.mode = 'AccessExclusiveLock' AND l.relation = 't'::regclass;")" = 1 ] && break
		sleep 0.05
	done
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2472_caller psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -v VERBOSITY=verbose >"$OUT/$fn.race2472" 2>&1 <<<"SET ROLE $OWNER2472;
SELECT $call;" &
	worker=$!
	queued=False
	for _i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		        WHERE a.application_name = 'pgc2472_caller' AND l.locktype = 'relation'
		          AND l.relation = 't'::regclass AND NOT l.granted AND a.wait_event_type = 'Lock';")" = 1 ] \
			&& { queued=True; break; }
		kill -0 "$worker" 2>/dev/null || break
		sleep 0.05
	done
	psql_run "INSERT INTO race_go VALUES (1);"	# commit the ALTER whatever the poll saw
	finished=False
	for _i in $(seq 1 300); do
		kill -0 "$worker" 2>/dev/null || { finished=True; break; }
		sleep 0.05
	done
	[ "$finished" = True ] || kill "$worker" 2>/dev/null
	wait "$worker"; wait "$holder"
	check_text "premise: $fn passed the pre-lock check and queued on t's lock" "$queued" "True"
	check_text "premise: $fn finished after the table passed to the heir" "$finished" "True"
	[ "$fn" = expire ] && check_num "expire: the heir's $ROWS2472 rows are kept after the refused call" \
		"$(q "SELECT count(*) FROM t;")" "$ROWS2472"
	check_text "$fn: a former owner who waited for the lock is refused (42501)" \
		"$(first_sqlstate "$OUT/$fn.race2472")" "42501"
done

for call in "${RECHECK_VERBS[@]}"; do	# the control: the heir owns t from the start
	fn="$(verb_name "$call")"
	recheck_fixture "$HEIR2472"
	call_as_owner "$call" "$OUT/$fn.nonowner2472"
	check_text "$fn: a non-owner is refused (42501) with no ownership change" \
		"$(first_sqlstate "$OUT/$fn.nonowner2472")" "42501"
	[ "$fn" = expire ] && check_num "expire: a non-owner's refused call keeps the $ROWS2472 rows" \
		"$(q "SELECT count(*) FROM t;")" "$ROWS2472"
done

for call in "${RECHECK_VERBS[@]}"; do	# the other control: the owner owns t throughout
	fn="$(verb_name "$call")"
	recheck_fixture "$OWNER2472"
	call_as_owner "$call" "$OUT/$fn.owner2472"
	check_text "$fn: the owner's own call succeeds" "$(first_sqlstate "$OUT/$fn.owner2472")" "none"
	[ "$fn" = expire ] && check_num "expire: the owner's own call removes the $ROWS2472 expired rows" \
		"$(q "SELECT count(*) FROM t;")" "0"
done

pgc_summary
