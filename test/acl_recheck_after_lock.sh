#!/usr/bin/env bash
#
# Table privileges and row-level security are judged after the table lock (#2476).
#
# Several SQL-callable functions checked SELECT or INSERT on the relation, and
# whether row-level security applies to the caller, BEFORE they took the relation
# lock, and never again after it. Taking a lock can wait, and the wait ends with
# the invalidations that committed during it. A REVOKE, or ENABLE ROW LEVEL
# SECURITY plus a policy, that committed while the call waited was therefore
# never seen: the call read or wrote the table as if it had not happened. Core
# rechecks at execution, so the same race against SELECT, COPY or INSERT on a
# heap is refused. This is the privilege version of #2472.
#
# The entry points: column_extent, get_storage_id, read_projection,
# reconstruct_via_projection, export_parquet, export_arrow,
# parallel_export_parquet and the report functions stats, sort_status,
# rollup_source_groups and rollup_source_retired, which call
# require_caller_select (it took no lock) and then wait in get_storage_id, all
# checked SELECT; import_parquet and import_arrow checked INSERT. Every one of
# them except get_storage_id and the report functions also refuses a caller
# under row-level security (PgColumnarRequireNoRowSecurity).
#
# Made deterministic with locks, as in #2472. A superuser session holds the
# change uncommitted (REVOKE plus LOCK TABLE ... ACCESS EXCLUSIVE, or ALTER TABLE
# ... ENABLE ROW LEVEL SECURITY and CREATE POLICY, which take ACCESS EXCLUSIVE
# themselves) until the reader's call is seen waiting for the table's lock in
# pg_locks, and only then commits. The call must refuse: 42501 after a REVOKE,
# 0A000 after a policy, with no file written and no row inserted. Three
# controls per entry point: the reader holding the privilege is served, and with
# no race a REVOKE or a policy committed before the call is refused. The core
# controls race SELECT, COPY TO, INSERT and COPY FROM on a heap the same way.
#
# The reader is a real login, not SET ROLE: a failed SET ROLE would leave the
# session as the superuser and a refusal arm would pass for the wrong reason.
#
# export_parquet checked USAGE on its server before the lock as well: a REVOKE
# USAGE ON SERVER that committed during the wait is raced the same way.
#
# Three more waits came after the checks (review of #2482). parallel_copy checks
# INSERT and row-level security under ACCESS SHARE, lets that lock go, and later
# waits for ROW EXCLUSIVE: a holder of SHARE, which lets ACCESS SHARE through,
# commits a REVOKE, or upgrades to ACCESS EXCLUSIVE and commits a policy, while
# it waits. parallel_export_parquet and the rollup report functions
# (rollup_source_groups, rollup_source_retired and the leaf list
# rollup_source_leaves under them) lock and check only a partitioned source, and
# then wait for each partition's lock: a holder of one partition's lock commits
# a REVOKE on the parent. Core's COPY FROM under the same SHARE lock, and core's
# SELECT on the parent under the same partition lock, are raced as controls. A
# policy on the parent cannot race the partition wait: ENABLE ROW LEVEL
# SECURITY takes ACCESS EXCLUSIVE on the parent, which the call holds ACCESS
# SHARE on throughout.
#
# The pytest twin is test/pytest/test_acl_recheck_after_lock.py, with the same
# check names.
#
# Usage:  test/acl_recheck_after_lock.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# parallel_copy prepares one transaction per loader.
export PGC_EXTRA_CONF=$'max_worker_processes=8\nmax_prepared_transactions=8'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

READER=pgc_r2476
ROWS=1000
OUT="$PGC_WORKDIR/arl"
mkdir -p "$OUT"
chmod 777 "$OUT"

# Every entry point, in the order the arms run. The SELECT-checked ones first.
SELECT_FNS=(column_extent get_storage_id read_projection reconstruct_via_projection
	export_parquet export_arrow parallel_export_parquet
	stats sort_status rollup_source_groups rollup_source_retired)
INSERT_FNS=(import_parquet import_arrow parallel_copy)
ALL_FNS=("${SELECT_FNS[@]}" "${INSERT_FNS[@]}")
# The ones that refuse a caller under row-level security.
RLS_FNS=(column_extent read_projection reconstruct_via_projection
	export_parquet export_arrow parallel_export_parquet import_parquet import_arrow
	parallel_copy)
# The ones that wait for a partition's lock after checking a partitioned source.
PART_FNS=(parallel_export_parquet rollup_source_groups rollup_source_retired rollup_source_leaves)

psql_run "DO \$\$ BEGIN CREATE ROLE $READER NOSUPERUSER LOGIN;
          EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;"
psql_run "GRANT USAGE ON SCHEMA pgcolumnar TO $READER;"
psql_run "GRANT pg_read_server_files, pg_write_server_files TO $READER;"
psql_run "GRANT EXECUTE ON FUNCTION pgcolumnar.read_projection(regclass, text),
          pgcolumnar.reconstruct_via_projection(regclass, text) TO $READER;"
psql_run "DROP TABLE IF EXISTS race_go; CREATE TABLE race_go (x int);"
# export_parquet's third argument names a pgcolumnar_parquet server, whose USAGE
# it checks too. A local path keeps the arms off the object store: the check is
# the same for either.
SERVER=arl_srv
psql_run "DROP SERVER IF EXISTS $SERVER; CREATE SERVER $SERVER FOREIGN DATA WRAPPER pgcolumnar_parquet;"

# The files the import arms read: five rows (g, -g), so a row that lands is
# told apart from the fixture's by its sign. five.csv is core COPY FROM's.
psql_run "CREATE TABLE src5 (id int, secret int) USING pgcolumnar;"
psql_run "INSERT INTO src5 SELECT g, -g FROM generate_series(1, 5) g;"
psql_run "SELECT pgcolumnar.export_parquet('src5', '$OUT/five.parquet');" >/dev/null
psql_run "SELECT pgcolumnar.export_arrow('src5', '$OUT/five.arrow');" >/dev/null
psql_run "COPY (SELECT g, -g FROM generate_series(1, 5) g) TO '$OUT/five.csv' WITH (FORMAT csv);"

fixture() {	# fixture TABLE AM -- 1000 rows (g, g*10), projection p1 on t, reader granted
	psql_run "DROP TABLE IF EXISTS $1 CASCADE;"
	psql_run "CREATE TABLE $1 (id int, secret int) USING $2;"
	psql_run "INSERT INTO $1 SELECT g, g * 10 FROM generate_series(1, $ROWS) g;"
	[ "$2" = pgcolumnar ] &&
		psql_run "SELECT pgcolumnar.add_projection('$1', 'p1', ARRAY['secret']);" >/dev/null
	psql_run "GRANT SELECT, INSERT ON $1 TO $READER;"
}
# rollup_source_retired reports only retired groups, and with none it never
# reaches get_storage_id: its t has a ts column and an expired first group.
fixture_for() {	# fixture_for FN -- t as FN's arms need it
	if [ "$1" != rollup_source_retired ]; then fixture t pgcolumnar; return 0; fi
	psql_run "DROP TABLE IF EXISTS t CASCADE;"
	psql_run "CREATE TABLE t (id int, secret int, ts timestamptz) USING pgcolumnar;"
	psql_run "INSERT INTO t SELECT g, g * 10, now() - interval '10 days' FROM generate_series(1, $ROWS) g;"
	psql_run "INSERT INTO t SELECT g, g * 10, now() FROM generate_series($ROWS + 1, 2 * $ROWS) g;"
	psql_run "SELECT pgcolumnar.set_options('t', ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
	psql_run "SELECT pgcolumnar.expire('t');" >/dev/null
	psql_run "GRANT SELECT, INSERT ON t TO $READER;"
}
policy_sql() {	# policy_sql TABLE -- the reader may see and write only id = 1
	echo "ALTER TABLE $1 ENABLE ROW LEVEL SECURITY;
CREATE POLICY only1 ON $1 TO $READER USING (id = 1) WITH CHECK (id = 1);"
}
privilege_of() { case "$1" in import_* | parallel_copy) echo INSERT ;; *) echo SELECT ;; esac; }
is_export() { case "$1" in export_parquet | export_arrow | parallel_export_parquet) return 0 ;; esac; return 1; }
is_import() { case "$1" in import_parquet | import_arrow | parallel_copy) return 0 ;; esac; return 1; }
# parallel_copy checks under ACCESS SHARE and lets it go before it waits for ROW
# EXCLUSIVE, so its race holds SHARE, which lets the checks through and makes the
# ROW EXCLUSIVE wait. Every other entry point's race holds ACCESS EXCLUSIVE.
hold_mode_of() { case "$1" in parallel_copy) echo SHARE ;; *) echo "ACCESS EXCLUSIVE" ;; esac; }
granted_mode_of() { case "$1" in parallel_copy) echo ShareLock ;; *) echo AccessExclusiveLock ;; esac; }

target_of() {	# target_of FN ARM -> the path an export writes
	case "$1" in
		export_parquet) echo "$OUT/$1.$2.parquet" ;;
		export_arrow) echo "$OUT/$1.$2.arrow" ;;
		parallel_export_parquet) echo "$OUT/$1.$2.d" ;;
	esac
}
call_of() {	# call_of FN ARM -> the reader's statement
	local p
	p="$(target_of "$1" "$2")"
	case "$1" in
		column_extent) echo "SELECT minimum || '..' || maximum FROM pgcolumnar.column_extent('t', 'secret');" ;;
		get_storage_id) echo "SELECT pgcolumnar.get_storage_id('t') > 0;" ;;
		read_projection) echo "SELECT count(*) FROM pgcolumnar.read_projection('t', 'p1');" ;;
		reconstruct_via_projection) echo "SELECT count(*) FROM pgcolumnar.reconstruct_via_projection('t', 'p1');" ;;
		export_parquet) echo "SELECT pgcolumnar.export_parquet('t', '$p');" ;;
		export_arrow) echo "SELECT pgcolumnar.export_arrow('t', '$p');" ;;
		parallel_export_parquet) echo "SELECT pgcolumnar.parallel_export_parquet('t', '$p', 2);" ;;
		stats) echo "SELECT sum(rowcount) FROM pgcolumnar.stats('t');" ;;
		sort_status) echo "SELECT total_groups FROM pgcolumnar.sort_status('t');" ;;
		rollup_source_groups) echo "SELECT sum(row_count) FROM pgcolumnar.rollup_source_groups('t');" ;;
		rollup_source_retired) echo "SELECT count(*) FROM pgcolumnar.rollup_source_retired('t');" ;;
		import_parquet) echo "SELECT pgcolumnar.import_parquet('t', '$OUT/five.parquet');" ;;
		import_arrow) echo "SELECT pgcolumnar.import_arrow('t', '$OUT/five.arrow');" ;;
		parallel_copy) echo "SELECT pgcolumnar.parallel_copy('t', '$OUT/five.csv', 1, format => 'csv');" ;;
	esac
}

files_at() {	# files_at PATH -> how many regular files PATH is or holds, 0 if absent
	if [ -e "$1" ]; then find "$1" -type f | wc -l | tr -d ' '; else echo 0; fi
}
negative_rows() { q "SELECT count(*) FROM $1 WHERE secret < 0;"; }
first_sqlstate() {	# first_sqlstate FILE -> the SQLSTATE of the first ERROR, or "none"
	local s
	s="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): .*/\1/p' "$1" | head -1)"
	echo "${s:-none}"
}
line() { sed -n "s/^$1=//p" "$2" | head -1; }	# line KEY FILE -> the value of KEY=...

as_reader() {	# as_reader SQL FILE -- SQL on a login as the reader, output into FILE
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2476_reader psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U "$READER" -d "$PGC_DB" -v VERBOSITY=verbose >"$2" 2>&1 <<<"$1"
}

# race TABLE HOLDER_SQL CALL FILE [AFTER_SQL [MODE]] -- the holder runs
# HOLDER_SQL, which leaves it holding MODE (default AccessExclusiveLock) on
# TABLE, and stays open until the reader's CALL is seen waiting for TABLE's lock;
# then it runs AFTER_SQL, if any, and commits. Sets QUEUED and FINISHED. Every
# wait is bounded, and the holder commits whatever the poll saw.
race() {
	local tbl="$1" hsql="$2" call="$3" f="$4" after="${5:-}" mode="${6:-AccessExclusiveLock}"
	local relid holder worker _i
	relid="$(q "SELECT '$tbl'::regclass::oid;")"
	psql_run "TRUNCATE race_go;"
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2476_holder psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" >"$f.holder" 2>&1 <<<"BEGIN;
$hsql
DO \$\$ BEGIN FOR i IN 1..3000 LOOP EXIT WHEN EXISTS (SELECT 1 FROM race_go);
  PERFORM pg_sleep(0.1); END LOOP; END \$\$;
$after
COMMIT;" &
	holder=$!
	for _i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		        WHERE a.application_name = 'pgc2476_holder' AND l.granted
		          AND l.mode = '$mode' AND l.relation = $relid;")" = 1 ] && break
		sleep 0.05
	done
	as_reader "$call" "$f" &
	worker=$!
	QUEUED=False
	for _i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		        WHERE a.application_name = 'pgc2476_reader' AND l.locktype = 'relation'
		          AND l.relation = $relid AND NOT l.granted AND a.wait_event_type = 'Lock';")" = 1 ] \
			&& { QUEUED=True; break; }
		kill -0 "$worker" 2>/dev/null || break
		sleep 0.05
	done
	psql_run "INSERT INTO race_go VALUES (1);"	# commit the holder whatever the poll saw
	FINISHED=False
	for _i in $(seq 1 600); do
		kill -0 "$worker" 2>/dev/null || { FINISHED=True; break; }
		sleep 0.05
	done
	[ "$FINISHED" = True ] || kill "$worker" 2>/dev/null
	wait "$worker"; wait "$holder"
}

# ---- a REVOKE that commits during the lock wait ----------------------------------
for fn in "${ALL_FNS[@]}"; do
	priv="$(privilege_of "$fn")"
	fixture_for "$fn"
	f="$OUT/$fn.revoke"
	race t "REVOKE $priv ON t FROM $READER;
LOCK TABLE t IN $(hold_mode_of "$fn") MODE;" "$(call_of "$fn" revoke)" "$f" "" "$(granted_mode_of "$fn")"
	check_text "premise: $fn queued on t's lock behind the uncommitted REVOKE" "$QUEUED" "True"
	check_text "premise: $fn finished after the REVOKE committed" "$FINISHED" "True"
	[ "$fn" = rollup_source_retired ] &&
		check_num "premise: rollup_source_retired has a retired group to report" \
			"$(q "SELECT count(*) FROM pgcolumnar.rollup_source_retired('t');")" "1"
	is_export "$fn" && check_num "$fn: no file is written after a REVOKE during the lock wait" \
		"$(files_at "$(target_of "$fn" revoke)")" "0"
	is_import "$fn" && check_num "$fn: no row lands after a REVOKE during the lock wait" \
		"$(negative_rows t)" "0"
	check_text "$fn: a REVOKE that commits while the call waits for the lock is enforced (42501)" \
		"$(first_sqlstate "$f")" "42501"
done

# ---- row-level security that commits during the lock wait ------------------------
for fn in "${RLS_FNS[@]}"; do
	fixture_for "$fn"
	f="$OUT/$fn.policy"
	if [ "$(hold_mode_of "$fn")" = SHARE ]; then
		# SHARE first; the policy upgrades it to ACCESS EXCLUSIVE once the call
		# waits, which the call, holding nothing on t then, does not block
		race t "LOCK TABLE t IN SHARE MODE;" "$(call_of "$fn" policy)" "$f" "$(policy_sql t)" ShareLock
	else
		race t "$(policy_sql t)" "$(call_of "$fn" policy)" "$f"
	fi
	check_text "premise: $fn queued on t's lock behind the uncommitted policy" "$QUEUED" "True"
	check_text "premise: $fn finished after the policy committed" "$FINISHED" "True"
	is_export "$fn" && check_num "$fn: no file is written after a policy during the lock wait" \
		"$(files_at "$(target_of "$fn" policy)")" "0"
	is_import "$fn" && check_num "$fn: no row lands after a policy during the lock wait" \
		"$(negative_rows t)" "0"
	check_text "$fn: a policy that commits while the call waits for the lock is enforced (0A000)" \
		"$(first_sqlstate "$f")" "0A000"
done

# ---- export_parquet's server: a REVOKE USAGE that commits during the lock wait ----
# The server's USAGE was checked before the table lock too. Core has no server
# check on COPY TO to race; the comparison is core's order, every privilege of a
# statement judged after its relation locks, which the core COPY TO arm shows.
srv_call() { echo "SELECT pgcolumnar.export_parquet('t', '$OUT/server.$1.parquet', '$SERVER');"; }
fixture t pgcolumnar
psql_run "GRANT USAGE ON FOREIGN SERVER $SERVER TO $READER;"
f="$OUT/server.revoke"
race t "REVOKE USAGE ON FOREIGN SERVER $SERVER FROM $READER;
LOCK TABLE t IN ACCESS EXCLUSIVE MODE;" "$(srv_call revoke)" "$f"
check_text "premise: export_parquet to a server queued on t's lock behind the uncommitted REVOKE USAGE" "$QUEUED" "True"
check_text "premise: export_parquet to a server finished after the REVOKE USAGE committed" "$FINISHED" "True"
check_num "export_parquet: no file is written after a REVOKE USAGE ON SERVER during the lock wait" \
	"$(files_at "$OUT/server.revoke.parquet")" "0"
check_text "export_parquet: a REVOKE USAGE ON SERVER that commits while the call waits for the lock is enforced (42501)" \
	"$(first_sqlstate "$f")" "42501"

fixture t pgcolumnar
psql_run "GRANT USAGE ON FOREIGN SERVER $SERVER TO $READER;"
f="$OUT/server.granted"
as_reader "$(srv_call granted)" "$f"
check_text "export_parquet: a reader who holds USAGE on the server is served" "$(first_sqlstate "$f")" "none"
check_num "export_parquet: the served call to a server writes its file" "$(files_at "$OUT/server.granted.parquet")" "1"
psql_run "REVOKE USAGE ON FOREIGN SERVER $SERVER FROM $READER;"
f="$OUT/server.revoked"
as_reader "$(srv_call revoked)" "$f"
check_text "export_parquet: a reader whose USAGE on the server was revoked before the call is refused (42501)" \
	"$(first_sqlstate "$f")" "42501"

# ---- the controls: served when granted, refused when the change came first --------
for fn in "${ALL_FNS[@]}"; do
	fixture_for "$fn"
	f="$OUT/$fn.granted"
	as_reader "$(call_of "$fn" granted)" "$f"
	check_text "$fn: a reader who holds the privilege is served" "$(first_sqlstate "$f")" "none"
	if is_export "$fn"; then
		n="$(files_at "$(target_of "$fn" granted)")"
		check_text "$fn: the served call writes its file" \
			"$(pgc_is_number "$n" && [ "$n" -ge 1 ] && echo yes || echo "no [$n]")" "yes"
	fi
	is_import "$fn" && check_num "$fn: the served call lands its 5 rows" "$(negative_rows t)" "5"
done

for fn in "${ALL_FNS[@]}"; do
	priv="$(privilege_of "$fn")"
	fixture_for "$fn"
	psql_run "REVOKE $priv ON t FROM $READER;"
	f="$OUT/$fn.revoked"
	as_reader "$(call_of "$fn" revoked)" "$f"
	check_text "$fn: a reader whose privilege was revoked before the call is refused (42501)" \
		"$(first_sqlstate "$f")" "42501"
done

for fn in "${RLS_FNS[@]}"; do
	fixture_for "$fn"
	psql_run "$(policy_sql t)"
	f="$OUT/$fn.policied"
	as_reader "$(call_of "$fn" policied)" "$f"
	check_text "$fn: a reader under a policy committed before the call is refused (0A000)" \
		"$(first_sqlstate "$f")" "0A000"
done

# ---- core, raced the same way on a heap ------------------------------------------
CORE_ARMS=("core SELECT" "core COPY TO" "core INSERT" "core COPY FROM")
core_call() {
	case "$1" in
		"core SELECT") echo "SELECT max(secret) FROM h;" ;;
		"core COPY TO") echo "COPY h TO '$OUT/core.copyto.csv' WITH (FORMAT csv);" ;;
		"core INSERT") echo "INSERT INTO h SELECT g, -g FROM generate_series(1, 5) g;" ;;
		"core COPY FROM") echo "COPY h FROM '$OUT/five.csv' WITH (FORMAT csv);" ;;
		"core SELECT under a policy") echo "SELECT 'extent=' || min(secret) || '..' || max(secret) FROM h;" ;;
		"core INSERT under a policy") echo "INSERT INTO h SELECT g, -g FROM generate_series(1, 5) g;" ;;
	esac
}
for arm in "${CORE_ARMS[@]}"; do
	priv=SELECT; case "$arm" in "core INSERT" | "core COPY FROM") priv=INSERT ;; esac
	fixture h heap
	f="$OUT/${arm// /_}.core"
	race h "REVOKE $priv ON h FROM $READER;
LOCK TABLE h IN ACCESS EXCLUSIVE MODE;" "$(core_call "$arm")" "$f"
	check_text "premise: $arm queued on h's lock behind the uncommitted REVOKE" "$QUEUED" "True"
	check_text "premise: $arm finished after the REVOKE committed" "$FINISHED" "True"
	[ "$arm" = "core COPY TO" ] && check_num "core COPY TO: no file is written after a REVOKE during the lock wait" \
		"$(files_at "$OUT/core.copyto.csv")" "0"
	[ "$priv" = INSERT ] && check_num "$arm: no row lands after a REVOKE during the lock wait" \
		"$(negative_rows h)" "0"
	check_text "$arm: a REVOKE that commits while the statement waits for the lock is enforced (42501)" \
		"$(first_sqlstate "$f")" "42501"
done

fixture h heap
f="$OUT/core_select.policy"
race h "$(policy_sql h)" "$(core_call "core SELECT under a policy")" "$f"
check_text "premise: core SELECT under a policy queued on h's lock behind the uncommitted policy" "$QUEUED" "True"
check_text "premise: core SELECT under a policy finished after the policy committed" "$FINISHED" "True"
check_text "core SELECT: a policy that commits during the lock wait filters the rows" "$(line extent "$f")" "10..10"

fixture h heap
f="$OUT/core_insert.policy"
race h "$(policy_sql h)" "$(core_call "core INSERT under a policy")" "$f"
check_text "premise: core INSERT under a policy queued on h's lock behind the uncommitted policy" "$QUEUED" "True"
check_text "premise: core INSERT under a policy finished after the policy committed" "$FINISHED" "True"
check_num "core INSERT: no row lands after a policy during the lock wait" "$(negative_rows h)" "0"
check_text "core INSERT: a policy that commits during the lock wait refuses the rows (42501)" \
	"$(first_sqlstate "$f")" "42501"

# ---- core COPY FROM behind a SHARE lock: parallel_copy's race, on a heap ----------
fixture h heap
f="$OUT/core_copy_from_share.revoke"
race h "REVOKE INSERT ON h FROM $READER;
LOCK TABLE h IN SHARE MODE;" "$(core_call "core COPY FROM")" "$f" "" ShareLock
check_text "premise: core COPY FROM behind a SHARE lock queued on h's lock behind the uncommitted REVOKE" "$QUEUED" "True"
check_text "premise: core COPY FROM behind a SHARE lock finished after the REVOKE committed" "$FINISHED" "True"
check_num "core COPY FROM behind a SHARE lock: no row lands after a REVOKE during the lock wait" \
	"$(negative_rows h)" "0"
check_text "core COPY FROM behind a SHARE lock: a REVOKE that commits while the statement waits for the lock is enforced (42501)" \
	"$(first_sqlstate "$f")" "42501"

fixture h heap
f="$OUT/core_copy_from_share.policy"
race h "LOCK TABLE h IN SHARE MODE;" "$(core_call "core COPY FROM")" "$f" "$(policy_sql h)" ShareLock
check_text "premise: core COPY FROM behind a SHARE lock queued on h's lock behind the uncommitted policy" "$QUEUED" "True"
check_text "premise: core COPY FROM behind a SHARE lock finished after the policy committed" "$FINISHED" "True"
check_num "core COPY FROM behind a SHARE lock: no row lands after a policy during the lock wait" \
	"$(negative_rows h)" "0"
check_text "core COPY FROM behind a SHARE lock: a policy that commits while the statement waits for the lock is enforced (0A000)" \
	"$(first_sqlstate "$f")" "0A000"

# ---- a partitioned source: a REVOKE on the parent during a partition's lock wait --
# The reader holds SELECT on the parent p only, as core's SELECT on p needs. The
# holder locks the partition p_1, not p, so the call locks and checks p and then
# waits for p_1.
# As for t, rollup_source_retired with no retired group never lists the leaves
# (its join with an empty retired_group ends first): p_1 holds an expired group.
part_fixture() {	# p, two columnar partitions, p_1 with an expired group; the reader granted p
	psql_run "DROP TABLE IF EXISTS p CASCADE;"
	psql_run "CREATE TABLE p (id int, secret int, ts timestamptz) PARTITION BY RANGE (id);"
	psql_run "CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (1) TO ($ROWS + 1) USING pgcolumnar;"
	psql_run "CREATE TABLE p_2 PARTITION OF p FOR VALUES FROM ($ROWS + 1) TO (2 * $ROWS + 1) USING pgcolumnar;"
	psql_run "INSERT INTO p SELECT g, g * 10, now() - interval '10 days' FROM generate_series(1, $ROWS) g;"
	psql_run "INSERT INTO p SELECT g, g * 10, now() FROM generate_series(1, 2 * $ROWS) g;"
	psql_run "SELECT pgcolumnar.set_options('p_1', ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
	psql_run "SELECT pgcolumnar.expire('p_1');" >/dev/null
	psql_run "GRANT SELECT ON p TO $READER;"
}
part_target_of() { echo "$OUT/part.$1.$2.d"; }	# part_target_of FN ARM
part_call_of() {	# part_call_of FN ARM -> the reader's statement on p
	case "$1" in
		parallel_export_parquet) echo "SELECT pgcolumnar.parallel_export_parquet('p', '$(part_target_of "$1" "$2")', 2);" ;;
		rollup_source_groups) echo "SELECT sum(row_count) FROM pgcolumnar.rollup_source_groups('p');" ;;
		rollup_source_retired) echo "SELECT count(*) FROM pgcolumnar.rollup_source_retired('p');" ;;
		rollup_source_leaves) echo "SELECT count(*) FROM pgcolumnar.rollup_source_leaves('p');" ;;
		"core SELECT") echo "SELECT count(*) FROM p;" ;;
	esac
}
for fn in "${PART_FNS[@]}" "core SELECT"; do
	part_fixture
	f="$OUT/part.${fn// /_}.revoke"
	race p_1 "REVOKE SELECT ON p FROM $READER;
LOCK TABLE p_1 IN ACCESS EXCLUSIVE MODE;" "$(part_call_of "$fn" revoke)" "$f"
	check_text "premise: $fn on a partitioned table queued on a partition's lock behind the uncommitted REVOKE" "$QUEUED" "True"
	check_text "premise: $fn on a partitioned table finished after the REVOKE committed" "$FINISHED" "True"
	[ "$fn" = rollup_source_retired ] &&
		check_num "premise: rollup_source_retired on a partitioned table has a retired group to report" \
			"$(q "SELECT count(*) FROM pgcolumnar.rollup_source_retired('p');")" "1"
	is_export "$fn" && check_num "$fn on a partitioned table: no file is written after a REVOKE during a partition's lock wait" \
		"$(files_at "$(part_target_of "$fn" revoke)")" "0"
	check_text "$fn on a partitioned table: a REVOKE on the parent that commits while the call waits for a partition's lock is enforced (42501)" \
		"$(first_sqlstate "$f")" "42501"
done

for fn in "${PART_FNS[@]}"; do
	part_fixture
	f="$OUT/part.$fn.granted"
	as_reader "$(part_call_of "$fn" granted)" "$f"
	check_text "$fn on a partitioned table: a reader who holds SELECT on the parent is served" "$(first_sqlstate "$f")" "none"
	is_export "$fn" && check_num "$fn on a partitioned table: the served call writes a file per partition" \
		"$(find "$(part_target_of "$fn" granted)" -name '*.parquet' 2>/dev/null | wc -l | tr -d ' ')" "2"
	psql_run "REVOKE SELECT ON p FROM $READER;"
	f="$OUT/part.$fn.revoked"
	as_reader "$(part_call_of "$fn" revoked)" "$f"
	check_text "$fn on a partitioned table: a reader whose SELECT on the parent was revoked before the call is refused (42501)" \
		"$(first_sqlstate "$f")" "42501"
done

pgc_summary
