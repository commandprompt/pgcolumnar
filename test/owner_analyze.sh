#!/usr/bin/env bash
#
# pgColumnar: a table's owner may run pgcolumnar.analyze and
# pgcolumnar.rebuild_projections on their own table (#2561).
#
# Both functions read the extension's catalogs, which carry no GRANT, and both run
# with the caller's rights. So a table's owner who is not a superuser got 42501
# ("permission denied for table storage", "... projection_declaration") on their
# own table.
#
# The fix keeps both functions at the caller's rights. Only the catalog reads move
# into two SECURITY DEFINER helpers, analyze_catalog and unbuilt_projections. Each
# checks that the calling role owns the table and returns only that table's rows.
# The reads of the table itself stay the caller's, and that matters. analyze reads
# each column with a SELECT on the table, which includes its inheritance children.
# An owner may attach a foreign table on a pgcolumnar_parquet server as a child.
# Under SECURITY DEFINER that read would reach a server file the owner may not read,
# and its values would land in pg_stats. Here it is refused with 42501, as the
# owner's own SELECT is, and pg_stats gains no row.
#
# rebuild_projections with no argument covers the tables the caller owns, all of
# them for a superuser. A table the caller does not own is skipped without a
# message, so its name never reaches the caller. A declaration whose table is gone
# is still removed (#304), whoever calls.
#
# analyze_catalog takes the table's ShareUpdateExclusiveLock and judges the caller
# again under it (#2472's pattern), so an ALTER TABLE ... OWNER TO that commits
# while the call waits refuses the former owner. rebuild_projections relies on
# add_projection's own checks, made before and after its lock.
#
# The helpers pin search_path. An operator the owner plants in a schema ahead of
# pg_catalog never runs as the helpers' owner, a superuser.
#
# analyze needs PostgreSQL 18 (pg_restore_attribute_stats); its arms skip below
# that. The helper and rebuild_projections arms run on every major.
#
# The pytest twin is test/pytest/test_owner_analyze.py, with the same check names.
#
# Usage:  test/owner_analyze.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

OUT="$PGC_WORKDIR/owner_analyze.out"; mkdir -p "$OUT"; chmod 777 "$OUT"
[ "$(id -u)" = "0" ] && chown postgres "$OUT"
MAJOR="$PGC_MAJOR"

# st SQL -> "ok", "connfail", or the SQLSTATE of the first error. The statements
# run as one psql -c, so a SET ROLE in front of them holds for the rest.
st() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
}

# all SQL -> every line psql prints, results and messages, at verbose verbosity
all() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v VERBOSITY=verbose -c "$1" 2>&1
}

# qr SQL -> the last line q prints, so a SET ROLE in front does not show
qr() {
	q "$1" | tail -1
}

first_sqlstate() {	# first_sqlstate FILE -> the first ERROR's SQLSTATE, or "none"
	local s
	s="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' "$1" | head -1)"
	echo "${s:-none}"
}

# built REL -> the number of materialized projections REL has
built() {
	q "SELECT count(*) FROM pgcolumnar.projection p
	   WHERE p.storage_id = pgcolumnar.get_storage_id('$1') AND p.projection_id > 0;"
}

# nd REL COL -> COL's n_distinct in pg_stats, or "none"
nd() {
	q "SELECT coalesce((SELECT n_distinct::text FROM pg_stats WHERE schemaname = 'public' AND tablename = '$1' AND attname = '$2'), 'none');"
}

# stats REL -> the number of pg_stats rows REL has
stats() {
	q "SELECT count(*) FROM pg_stats WHERE schemaname = 'public' AND tablename = '$1';"
}

OWN=pgc_oa_own		# owns t, holds USAGE on pgcolumnar and on the parquet server
OTHER=pgc_oa_other	# owns nothing here, holds USAGE on pgcolumnar
HEIR=pgc_oa_heir	# owns the secret table, receives t in the ownership race
SECRET=oa_secret_2561	# the table the non-owner must not learn about
for role in "$OWN" "$OTHER" "$HEIR"; do
	psql_run "DO \$\$ BEGIN CREATE ROLE $role NOSUPERUSER;
	          EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;" >/dev/null
done
psql_run "GRANT USAGE, CREATE ON SCHEMA public TO $OWN, $OTHER, $HEIR;" >/dev/null
psql_run "GRANT USAGE ON SCHEMA pgcolumnar TO $OWN, $OTHER;" >/dev/null
psql_run "CREATE TABLE IF NOT EXISTS race_go (x int);" >/dev/null

check "premise: pgc_oa_own is not a superuser and holds USAGE on pgcolumnar" \
	"$(q "SELECT rolsuper::text || '|' || has_schema_privilege('$OWN', 'pgcolumnar', 'USAGE')::text FROM pg_roles WHERE rolname = '$OWN';")" \
	"false|true"
check "premise: the catalogs still carry no grant to the owner" \
	"$(q "SELECT has_table_privilege('$OWN', 'pgcolumnar.storage', 'SELECT')::text || '|' ||
	             has_table_privilege('$OWN', 'pgcolumnar.zone_map', 'SELECT')::text || '|' ||
	             has_table_privilege('$OWN', 'pgcolumnar.projection_declaration', 'SELECT')::text;")" \
	"false|false|false"

# fresh -- t (columnar, OWN), h (heap, OWN) and the secret table (columnar, HEIR),
# 1000 rows each; t and the secret table each carry a declared projection p with no
# storage behind it, as a logical restore leaves them.
fresh() {
	psql_run "DROP TABLE IF EXISTS t, h, $SECRET CASCADE;" >/dev/null
	psql_run "CREATE TABLE t (id int, v int) USING pgcolumnar;
	          CREATE TABLE h (id int, v int) USING heap;
	          CREATE TABLE $SECRET (id int, v int) USING pgcolumnar;
	          INSERT INTO t SELECT g, g % 7 FROM generate_series(1, 1000) g;
	          INSERT INTO h SELECT g, g % 7 FROM generate_series(1, 1000) g;
	          INSERT INTO $SECRET SELECT g, g % 7 FROM generate_series(1, 1000) g;
	          ALTER TABLE t OWNER TO $OWN; ALTER TABLE h OWNER TO $OWN;
	          ALTER TABLE $SECRET OWNER TO $HEIR;
	          INSERT INTO pgcolumnar.projection_declaration VALUES
	            ('t'::regclass, 'p', ARRAY['v'], ARRAY['v']),
	            ('$SECRET'::regclass, 'p', ARRAY['v'], ARRAY['v']);" >/dev/null
}

# ---- analyze_catalog: the owner's catalog rows, and only the owner's ---------------
fresh
check "premise: t has a declared projection with no storage, and so does the secret table" \
	"$(built t)|$(built $SECRET)" "0|0"
check_text "the owner's analyze_catalog returns t's storage id and its written columns" \
	"$(qr "SET ROLE $OWN; SELECT (c.storage_id = pgcolumnar.get_storage_id('t'))::text || '|' || c.written_columns::text
	      FROM pgcolumnar.analyze_catalog('t') c;")" "true|{1,2}"
check "a non-owner's analyze_catalog is refused with 42501" \
	"$(st "SET ROLE $OTHER; SELECT * FROM pgcolumnar.analyze_catalog('t')")" "42501"
check "a superuser's analyze_catalog on the owner's table succeeds" \
	"$(st "SELECT * FROM pgcolumnar.analyze_catalog('t')")" "ok"

# ---- analyze ------------------------------------------------------------------------
if [ "$MAJOR" -ge 18 ]; then
	check "heap control: the owner's ANALYZE of their heap table succeeds and writes statistics" \
		"$(st "SET ROLE $OWN; ANALYZE h")|$([ "$(stats h)" -gt 0 ] && echo rows || echo none)" "ok|rows"
	check "the owner's analyze succeeds and writes statistics" \
		"$(st "SET ROLE $OWN; SELECT pgcolumnar.analyze('t')")|$([ "$(stats t)" -gt 0 ] && echo rows || echo none)" "ok|rows"
	check "the owner's analyze of named columns succeeds" \
		"$(st "SET ROLE $OWN; SELECT pgcolumnar.analyze('t', ARRAY['v'])")" "ok"
	check "a non-owner's analyze is refused with 42501 and writes no statistics" \
		"$(st "SET ROLE $OTHER; SELECT pgcolumnar.analyze('$SECRET')")|$(stats $SECRET)" "42501|0"
	check "a superuser's analyze of the owner's table succeeds" \
		"$(st "SELECT pgcolumnar.analyze('t')")" "ok"
	psql_run "DROP TABLE IF EXISTS td;
	          CREATE TABLE td (a int) USING pgcolumnar; INSERT INTO td VALUES (1), (1), (2);
	          ALTER TABLE td DROP COLUMN a; ALTER TABLE td ADD COLUMN b int;
	          ALTER TABLE td OWNER TO $OWN;" >/dev/null
	check "the owner's analyze of a table whose only written column was dropped collects nothing and raises P0001" \
		"$(st "SET ROLE $OWN; SELECT pgcolumnar.analyze('td')")|$(stats td)" "P0001|0"
	psql_run "DROP TABLE IF EXISTS td;" >/dev/null

	# Row-level security (#2565 review B1). tr holds 1000 rows, and v has two values,
	# but its policy shows the owner only the first ten rows, all v = 0. analyze reads
	# the table as the caller, so under FORCE ROW LEVEL SECURITY the owner's read went
	# through the policy and stored statistics of the ten rows. It runs with
	# row_security off, so core refuses that read with 42501 instead of filtering it.
	psql_run "DROP TABLE IF EXISTS tr;
	          CREATE TABLE tr (id int, v int) USING pgcolumnar;
	          INSERT INTO tr SELECT g, CASE WHEN g <= 10 THEN 0 ELSE 1 END FROM generate_series(1, 1000) g;
	          ALTER TABLE tr OWNER TO $OWN;
	          ALTER TABLE tr ENABLE ROW LEVEL SECURITY; ALTER TABLE tr FORCE ROW LEVEL SECURITY;
	          CREATE POLICY tr_first_ten ON tr USING (id <= 10);" >/dev/null
	check "premise: under the forced policy the owner sees 10 of tr's 1000 rows, all with one value of v" \
		"$(qr "SET ROLE $OWN; SELECT count(*) || '|' || count(DISTINCT v) FROM tr;")" "10|1"
	check "the owner's analyze of a table under a forced row-level security policy is refused with 42501 and writes no statistics" \
		"$(st "SET ROLE $OWN; SELECT pgcolumnar.analyze('tr')")|$(stats tr)" "42501|0"
	psql_run "ALTER TABLE tr NO FORCE ROW LEVEL SECURITY;" >/dev/null
	ours="$(st "SET ROLE $OWN; SELECT pgcolumnar.analyze('tr')")|$(nd tr v)"
	psql_run "SELECT pg_clear_attribute_stats('public', 'tr', 'v', false);" >/dev/null
	core="$(st "SET ROLE $OWN; ANALYZE tr")|$(nd tr v)"
	check "the owner's analyze under a policy that is not forced reads every row: its n_distinct is core ANALYZE's" \
		"$ours|$core" "ok|2|ok|2"
	psql_run "ALTER TABLE tr FORCE ROW LEVEL SECURITY; SELECT pg_clear_attribute_stats('public', 'tr', 'v', false);" >/dev/null
	check "a superuser's analyze of a table under a forced policy reads every row" \
		"$(st "SELECT pgcolumnar.analyze('tr')")|$(nd tr v)" "ok|2"
	psql_run "DROP TABLE IF EXISTS tr;" >/dev/null
else
	for arm in "heap control: the owner's ANALYZE of their heap table succeeds and writes statistics" \
		"the owner's analyze succeeds and writes statistics" \
		"the owner's analyze of named columns succeeds" \
		"a non-owner's analyze is refused with 42501 and writes no statistics" \
		"a superuser's analyze of the owner's table succeeds" \
		"the owner's analyze of a table whose only written column was dropped collects nothing and raises P0001" \
		"premise: under the forced policy the owner sees 10 of tr's 1000 rows, all with one value of v" \
		"the owner's analyze of a table under a forced row-level security policy is refused with 42501 and writes no statistics" \
		"the owner's analyze under a policy that is not forced reads every row: its n_distinct is core ANALYZE's" \
		"a superuser's analyze of a table under a forced policy reads every row"; do
		check_skip "$arm" "SKIP  $arm (pgcolumnar.analyze() needs pg_restore_attribute_stats, PG18+; this server is $MAJOR)" \
			"needs pg_restore_attribute_stats, PG18+"
	done
fi

# ---- analyze never reads what the owner may not read ------------------------------
# The owner attaches a foreign table on a pgcolumnar_parquet server as a child of tf.
# Its file holds the sentinel 424242 in every row, and only a superuser or a member
# of pg_read_server_files may read it. analyze reads tf's columns with a SELECT that
# includes the child, so it must be refused as the owner's own SELECT is.
psql_run "DROP TABLE IF EXISTS tf, oa_src CASCADE; DROP SERVER IF EXISTS oa_pq CASCADE;
          CREATE SERVER oa_pq FOREIGN DATA WRAPPER pgcolumnar_parquet;
          GRANT USAGE ON FOREIGN SERVER oa_pq TO $OWN;
          CREATE TABLE oa_src (id int, v int) USING pgcolumnar;
          INSERT INTO oa_src SELECT g, 424242 FROM generate_series(1, 100) g;" >/dev/null
psql_run "SELECT pgcolumnar.export_parquet('oa_src', '$OUT/secret.parquet');" >/dev/null
psql_run "CREATE TABLE tf (id int, v int) USING pgcolumnar;
          INSERT INTO tf SELECT g, g % 7 FROM generate_series(1, 1000) g;
          ALTER TABLE tf OWNER TO $OWN;" >/dev/null
st "SET ROLE $OWN; CREATE FOREIGN TABLE tf_kid () INHERITS (tf) SERVER oa_pq OPTIONS (path '$OUT/secret.parquet')" >/dev/null
check "premise: the owner's foreign child of tf exists, and a superuser reads the sentinel through tf" \
	"$(q "SELECT count(*) FILTER (WHERE v = 424242) FROM tf;")" "100"
check "premise: pgc_oa_own may not read the server file: their SELECT of tf is refused with 42501" \
	"$(st "SET ROLE $OWN; SELECT count(*) FROM tf")" "42501"
if [ "$MAJOR" -ge 18 ]; then
	check "the owner's analyze of a table with a foreign child on a server file is refused with 42501 and writes no statistics" \
		"$(st "SET ROLE $OWN; SELECT pgcolumnar.analyze('tf')")|$(stats tf)" "42501|0"
	check_text "no statistics anywhere hold the server file's sentinel value" \
		"$(q "SELECT count(*) FROM pg_stats WHERE most_common_vals::text LIKE '%424242%' OR histogram_bounds::text LIKE '%424242%';")" "0"
else
	for arm in "the owner's analyze of a table with a foreign child on a server file is refused with 42501 and writes no statistics" \
		"no statistics anywhere hold the server file's sentinel value"; do
		check_skip "$arm" "SKIP  $arm (pgcolumnar.analyze() needs pg_restore_attribute_stats, PG18+; this server is $MAJOR)" \
			"needs pg_restore_attribute_stats, PG18+"
	done
fi
psql_run "DROP TABLE IF EXISTS tf, oa_src CASCADE; DROP SERVER IF EXISTS oa_pq CASCADE;" >/dev/null

# ---- rebuild_projections ------------------------------------------------------------
fresh
check "the owner's rebuild_projections(t) builds t's projection" \
	"$(qr "SET ROLE $OWN; SELECT pgcolumnar.rebuild_projections('t');")|$(built t)" "1|1"
fresh
check "the owner's rebuild_projections() builds their own table's projection and not the secret table's" \
	"$(qr "SET ROLE $OWN; SELECT pgcolumnar.rebuild_projections();")|$(built t)|$(built $SECRET)" "1|1|0"
fresh
out="$(all "SET ROLE $OTHER; SELECT pgcolumnar.rebuild_projections();")"
check "a non-owner's rebuild_projections() builds nothing and returns 0" \
	"$(grep -E '^[0-9]+$' <<<"$out" | tail -1)|$(built t)|$(built $SECRET)" "0|0|0"
check_text "a non-owner's rebuild_projections() never names a table it does not own" \
	"$(grep -c -e "$SECRET" -e '"t"' -e 'public\.t\b' <<<"$out")" "0"
check "a non-owner's rebuild_projections(rel) is refused with 42501 and builds nothing" \
	"$(st "SET ROLE $OTHER; SELECT pgcolumnar.rebuild_projections('$SECRET')")|$(built $SECRET)" "42501|0"
check_text "a non-owner's unbuilt_projections() returns no row" \
	"$(qr "SET ROLE $OTHER; SELECT count(*) FROM pgcolumnar.unbuilt_projections();")" "0"
check "a non-owner's unbuilt_projections(rel) is refused with 42501" \
	"$(st "SET ROLE $OTHER; SELECT * FROM pgcolumnar.unbuilt_projections('$SECRET')")" "42501"
check "a superuser's rebuild_projections() builds every table's projection" \
	"$(q "SELECT pgcolumnar.rebuild_projections();")|$(built t)|$(built $SECRET)" "2|1|1"

# A forced policy does not narrow a projection the owner builds: add_projection reads
# the table's storage, not through a query, so the projection holds every row. The
# ALTER TABLEs build the declared projection themselves (#876), so it is dropped and
# declared again with no storage.
fresh
psql_run "ALTER TABLE t ENABLE ROW LEVEL SECURITY; ALTER TABLE t FORCE ROW LEVEL SECURITY;
          CREATE POLICY t_first_ten ON t USING (id <= 10);
          SELECT pgcolumnar.drop_projection('t', 'p');
          INSERT INTO pgcolumnar.projection_declaration VALUES ('t'::regclass, 'p', ARRAY['v'], ARRAY['v']);" >/dev/null
check "the owner's rebuild_projections(t) under a forced policy builds a projection of every row" \
	"$(qr "SET ROLE $OWN; SELECT pgcolumnar.rebuild_projections('t');")|$(q "SELECT count(*) FROM pgcolumnar.read_projection('t', 'p');")" \
	"1|1000"

# A declaration whose relation is gone (#304) is removed by any caller's run.
fresh
psql_run "CREATE TABLE oa_gone (id int) USING pgcolumnar;" >/dev/null
gone="$(q "SELECT 'oa_gone'::regclass::oid;")"
psql_run "DROP TABLE oa_gone;
          INSERT INTO pgcolumnar.projection_declaration VALUES ($gone::oid::regclass, 'p', ARRAY['id'], ARRAY['id']);" >/dev/null
check "premise: a declaration names a relation that no longer exists" \
	"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel::oid = $gone;")" "1"
check "a non-owner's rebuild_projections() still removes a declaration whose relation is gone" \
	"$(st "SET ROLE $OTHER; SELECT pgcolumnar.rebuild_projections()")|$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel::oid = $gone;")" \
	"ok|0"

# ---- the helpers' owner never runs the caller's operator ------------------------------
# The owner plants public.= (regclass, regclass) and public.= (oid, regclass), which
# record who ran them, and puts public before pg_catalog in search_path. The helpers
# compare relations with both. Neither operator may run as a superuser.
fresh
psql_run "DROP TABLE IF EXISTS oa_seen; DROP OPERATOR IF EXISTS public.= (regclass, regclass);
          DROP OPERATOR IF EXISTS public.= (oid, regclass);
          DROP FUNCTION IF EXISTS public.oa_eq(regclass, regclass);
          DROP FUNCTION IF EXISTS public.oa_eq2(oid, regclass);" >/dev/null
psql_run "SET ROLE $OWN;
          CREATE TABLE public.oa_seen (who name);
          GRANT INSERT ON public.oa_seen TO PUBLIC;
          CREATE FUNCTION public.oa_eq(regclass, regclass) RETURNS bool LANGUAGE sql
            AS 'INSERT INTO public.oa_seen VALUES (current_user); SELECT \$1::oid = \$2::oid';
          CREATE FUNCTION public.oa_eq2(oid, regclass) RETURNS bool LANGUAGE sql
            AS 'INSERT INTO public.oa_seen VALUES (current_user); SELECT \$1 = \$2::oid';
          CREATE OPERATOR public.= (LEFTARG = regclass, RIGHTARG = regclass, FUNCTION = public.oa_eq);
          CREATE OPERATOR public.= (LEFTARG = oid, RIGHTARG = regclass, FUNCTION = public.oa_eq2);" >/dev/null
st "SET ROLE $OWN; SET search_path = public, pg_catalog; SELECT 't'::regclass = 't'::regclass, 1::oid = 't'::regclass" >/dev/null
check "premise: the planted operators run when public comes before pg_catalog" \
	"$(q "SELECT count(DISTINCT who) || '|' || count(*) FROM public.oa_seen WHERE who = '$OWN';")" "1|2"
psql_run "TRUNCATE public.oa_seen;" >/dev/null
planted="SET ROLE $OWN; SET search_path = public, pg_catalog; SELECT * FROM pgcolumnar.analyze_catalog('t');
         SELECT * FROM pgcolumnar.unbuilt_projections('t'); SELECT * FROM pgcolumnar.unbuilt_projections();
         SELECT pgcolumnar.rebuild_projections('t'); SELECT pgcolumnar.rebuild_projections()"
[ "$MAJOR" -ge 18 ] && planted="$planted; SELECT pgcolumnar.analyze('t')"
check "the helpers, analyze and rebuild_projections with planted operators succeed and never run them as a superuser" \
	"$(st "$planted")|$(q "SELECT count(*) FROM public.oa_seen s JOIN pg_roles r ON r.rolname = s.who WHERE r.rolsuper;")" \
	"ok|0"
psql_run "DROP OPERATOR IF EXISTS public.= (regclass, regclass); DROP OPERATOR IF EXISTS public.= (oid, regclass);
          DROP FUNCTION IF EXISTS public.oa_eq(regclass, regclass); DROP FUNCTION IF EXISTS public.oa_eq2(oid, regclass);
          DROP TABLE IF EXISTS public.oa_seen;" >/dev/null

check_text "PUBLIC has no EXECUTE on pgcolumnar.caller_owns_table" \
	"$(q "SELECT count(*) FROM pg_proc p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
	      WHERE p.oid = 'pgcolumnar.caller_owns_table(regclass, boolean)'::regprocedure
	        AND a.grantee = 0 AND a.privilege_type = 'EXECUTE';")" "0"
check "the owner may not call pgcolumnar.caller_owns_table directly (42501)" \
	"$(st "SET ROLE $OWN; SELECT pgcolumnar.caller_owns_table('t', false)")" "42501"

# ---- the owner is judged after the lock ------------------------------------------------
# A holder keeps ALTER TABLE t OWNER TO the heir uncommitted until the owner's call is
# seen waiting for t's lock, then commits. The call must refuse the former owner with
# 42501. The heap control is core's ANALYZE, which rechecks after its lock and skips
# the table with a WARNING.
race() {	# race NAME TABLE CALL -- the call as OWN, raced against the owner change
	local name=$1 rel=$2 call=$3 holder worker queued finished
	fresh
	psql_run "TRUNCATE race_go;" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2561_holder psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" >"$OUT/$name.holder" 2>&1 <<<"BEGIN;
ALTER TABLE $rel OWNER TO $HEIR;
DO \$\$ BEGIN FOR i IN 1..3000 LOOP EXIT WHEN EXISTS (SELECT 1 FROM race_go);
  PERFORM pg_sleep(0.1); END LOOP; END \$\$;
COMMIT;" &
	holder=$!
	for _i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		        WHERE a.application_name = 'pgc2561_holder' AND l.granted
		          AND l.mode = 'AccessExclusiveLock' AND l.relation = '$rel'::regclass;")" = 1 ] && break
		sleep 0.05
	done
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2561_caller psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -v VERBOSITY=verbose >"$OUT/$name.race" 2>&1 <<<"SET ROLE $OWN;
$call;" &
	worker=$!
	queued=False
	for _i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		        WHERE a.application_name = 'pgc2561_caller' AND l.locktype = 'relation'
		          AND l.relation = '$rel'::regclass AND NOT l.granted AND a.wait_event_type = 'Lock';")" = 1 ] \
			&& { queued=True; break; }
		kill -0 "$worker" 2>/dev/null || break
		sleep 0.05
	done
	psql_run "INSERT INTO race_go VALUES (1);" >/dev/null	# commit the ALTER whatever the poll saw
	finished=False
	for _i in $(seq 1 300); do
		kill -0 "$worker" 2>/dev/null || { finished=True; break; }
		sleep 0.05
	done
	[ "$finished" = True ] || kill "$worker" 2>/dev/null
	wait "$worker"; wait "$holder"
	RACE_QUEUED=$queued; RACE_FINISHED=$finished
	RACE_HEIR="$(q "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = '$rel'::regclass;")"
}
race "heap control ANALYZE" h "ANALYZE h"
check_text "premise: heap control ANALYZE queued on h's lock" "$RACE_QUEUED" "True"
check_text "premise: heap control ANALYZE finished after h passed to the heir" "$RACE_FINISHED" "True"
check_text "premise: heap control ANALYZE: the heir owns h" "$RACE_HEIR" "pgc_oa_heir"
check "heap control: a former owner's ANALYZE that waited for the lock skips the table and writes no statistics" \
	"$(grep -c 'skipping' "$OUT/heap control ANALYZE.race")|$(stats h)" "1|0"
race "analyze_catalog" t "SELECT * FROM pgcolumnar.analyze_catalog('t')"
check_text "analyze_catalog waits for t's lock while the owner change is uncommitted" "$RACE_QUEUED" "True"
check_text "premise: analyze_catalog finished after t passed to the heir" "$RACE_FINISHED" "True"
check_text "premise: analyze_catalog: the heir owns t" "$RACE_HEIR" "pgc_oa_heir"
check "analyze_catalog: a former owner who waited for the lock is refused (42501)" \
	"$(first_sqlstate "$OUT/analyze_catalog.race")" "42501"
race "rebuild_projections" t "SELECT pgcolumnar.rebuild_projections('t')"
check_text "premise: rebuild_projections finished after t passed to the heir" "$RACE_FINISHED" "True"
check_text "premise: rebuild_projections: the heir owns t" "$RACE_HEIR" "pgc_oa_heir"
check "rebuild_projections: a former owner who waited for the lock is refused (42501)" \
	"$(first_sqlstate "$OUT/rebuild_projections.race")" "42501"

pgc_summary
