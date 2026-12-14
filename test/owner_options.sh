#!/usr/bin/env bash
#
# pgColumnar: a table's owner may set and reset its own pgcolumnar options (#2477).
#
# pgcolumnar.options carries no GRANT, and set_options / reset_options ran with
# the caller's rights. So every route that writes a table's options refused a
# non-superuser owner on their own table with 42501 "permission denied for table
# options": ALTER TABLE ... SET and RESET, CREATE TABLE ... WITH,
# pgcolumnar.set_options and reset_options, and CREATE TABLE ... PARTITION OF a
# parent whose options a superuser had set. Only a superuser could set options,
# on any table.
#
# The owner is now allowed through every route, a non-owner is still refused
# with 42501, and a superuser is still allowed. set_options and reset_options
# check ownership again after they hold the table's lock (#2472's pattern), so an
# ALTER TABLE ... OWNER TO that commits while the call waits refuses the former
# owner, as core's ALTER TABLE ... SET does. Each group has a heap control:
# the same role doing the same thing to a heap table through core.
#
# The DDL routes are core statements. Core already decided who may run them, so
# they must not also need USAGE on the pgcolumnar schema, which PUBLIC lacks by
# design. A role that owns a table but has no USAGE on the schema is allowed
# through them too. The two functions still need it, like every pgcolumnar
# function.
#
# Usage:  test/owner_options.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

OUT="$PGC_WORKDIR/owner_options.out"; mkdir -p "$OUT"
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

# opt REL COLS -> the options row's columns joined by "|", NULL as "null", or
# "no row"
opt() {
	local cols="" c
	for c in ${2//,/ }; do cols="$cols${cols:+ || '|' || }coalesce(o.$c::text, 'null')"; done
	q "SELECT coalesce((SELECT $cols FROM pgcolumnar.options o WHERE o.regclass = '$1'::regclass), 'no row');"
}

# fillfactor REL -> the heap control's fillfactor reloption, or "null"
fillfactor() {
	q "SELECT coalesce((SELECT split_part(r, '=', 2) FROM pg_class c, unnest(c.reloptions) r
	                     WHERE c.oid = '$1'::regclass AND r LIKE 'fillfactor=%'), 'null');"
}

first_sqlstate() {	# first_sqlstate FILE -> the first ERROR's SQLSTATE, or "none"
	local s
	s="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' "$1" | head -1)"
	echo "${s:-none}"
}

OWN=pgc_oo_own		# owns the tables, holds USAGE on pgcolumnar
PLAIN=pgc_oo_plain	# owns a table, has no USAGE on pgcolumnar
OTHER=pgc_oo_other	# owns nothing, holds USAGE on pgcolumnar
HEIR=pgc_oo_heir	# receives the table in the ownership race
for role in "$OWN" "$PLAIN" "$OTHER" "$HEIR"; do
	psql_run "DO \$\$ BEGIN CREATE ROLE $role NOSUPERUSER;
	          EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;" >/dev/null
done
psql_run "GRANT USAGE, CREATE ON SCHEMA public TO $OWN, $PLAIN, $OTHER, $HEIR;" >/dev/null
psql_run "GRANT USAGE ON SCHEMA pgcolumnar TO $OWN, $OTHER;" >/dev/null
psql_run "CREATE TABLE IF NOT EXISTS race_go (x int);" >/dev/null

check "premise: pgc_oo_own is not a superuser and holds USAGE on pgcolumnar" \
	"$(q "SELECT rolsuper::text || '|' || has_schema_privilege('$OWN', 'pgcolumnar', 'USAGE')::text FROM pg_roles WHERE rolname = '$OWN';")" \
	"false|true"
check "premise: pgc_oo_plain has no USAGE on pgcolumnar" \
	"$(q "SELECT has_schema_privilege('$PLAIN', 'pgcolumnar', 'USAGE')::text;")" "false"
check "premise: pgcolumnar.options still carries no grant to PUBLIC or the owner" \
	"$(q "SELECT has_table_privilege('$OWN', 'pgcolumnar.options', 'INSERT')::text || '|' ||
	             has_table_privilege('$OWN', 'pgcolumnar.options', 'SELECT')::text;")" "false|false"

fresh() {	# fresh OWNER -- t (columnar) and h (heap), both owned by OWNER, no options
	psql_run "DROP TABLE IF EXISTS t, h;" >/dev/null
	psql_run "CREATE TABLE t (id int, ts timestamptz) USING pgcolumnar;
	          CREATE TABLE h (id int, ts timestamptz) USING heap;
	          ALTER TABLE t OWNER TO $1; ALTER TABLE h OWNER TO $1;" >/dev/null
}

# ---- the owner, through every route -----------------------------------------------
fresh "$OWN"
check "heap control: the owner's ALTER TABLE ... SET (fillfactor) on a heap table succeeds" \
	"$(st "SET ROLE $OWN; ALTER TABLE h SET (fillfactor = 50)")|$(fillfactor h)" "ok|50"
check "the owner's ALTER TABLE ... SET (compression) succeeds and records the option" \
	"$(st "SET ROLE $OWN; ALTER TABLE t SET (compression = 'zstd')")|$(opt t compression)" "ok|zstd"
check "the owner's ALTER TABLE ... RESET (compression) succeeds and clears the option" \
	"$(st "SET ROLE $OWN; ALTER TABLE t RESET (compression)")|$(opt t compression)" "ok|null"
check "the owner's set_options succeeds and records the option" \
	"$(st "SET ROLE $OWN; SELECT pgcolumnar.set_options('t', compression => 'lz4')")|$(opt t compression)" "ok|lz4"
check "the owner's set_options of the retention options succeeds" \
	"$(st "SET ROLE $OWN; SELECT pgcolumnar.set_options('t', ttl_column => 'ts', ttl_interval => '1 day')")|$(opt t ttl_column,ttl_interval)" \
	"ok|ts|1 day"
check "the owner's reset_options succeeds and clears the option" \
	"$(st "SET ROLE $OWN; SELECT pgcolumnar.reset_options('t', compression => true)")|$(opt t compression)" "ok|null"
psql_run "DROP TABLE IF EXISTS t2;" >/dev/null
check "the owner's CREATE TABLE ... USING pgcolumnar WITH (...) succeeds and records the option" \
	"$(st "SET ROLE $OWN; CREATE TABLE t2 (id int) USING pgcolumnar WITH (stripe_row_limit = 2000)")|$(opt t2 stripe_row_limit)" \
	"ok|2000"
check "the owner's DROP TABLE of a table with options succeeds and clears its row" \
	"$(st "SET ROLE $OWN; DROP TABLE t2")|$(q "SELECT count(*) FROM pgcolumnar.options o JOIN pg_class c ON c.oid = o.regclass WHERE c.relname = 't2';")" \
	"ok|0"

if [ "$MAJOR" -ge 17 ]; then
	psql_run "DROP TABLE IF EXISTS pp;" >/dev/null
	psql_run "CREATE TABLE pp (id int) PARTITION BY RANGE (id) USING pgcolumnar;
	          ALTER TABLE pp OWNER TO $OWN;
	          SELECT pgcolumnar.set_options('pp', compression => 'none');" >/dev/null
	check "premise: a superuser gave the owner's partitioned parent options" "$(opt pp compression)" "none"
	check "the owner's CREATE TABLE ... PARTITION OF their own parent succeeds and copies its options" \
		"$(st "SET ROLE $OWN; CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (100)")|$(opt pp1 compression)" \
		"ok|none"
else
	for arm in "premise: a superuser gave the owner's partitioned parent options" \
		"the owner's CREATE TABLE ... PARTITION OF their own parent succeeds and copies its options"; do
		check_skip "$arm" \
			"SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $PGC_MAJOR)" \
			"partitioned relam needs PG17+"
	done
fi

# ATTACH PARTITION copies the parent's options to the table core attached, and only to
# it (#2477 review). The partition key calls a function that changes search_path, and
# the validation scan calls it during the ATTACH. A second lookup of the child by name
# after the statement would then land on another role's table of the same name, and
# the copy runs as the catalog's owner.
if [ "$MAJOR" -ge 17 ]; then
	psql_run "DROP SCHEMA IF EXISTS att CASCADE; DROP TABLE IF EXISTS public.ac, public.hc;
	          CREATE SCHEMA att AUTHORIZATION $OWN;
	          CREATE TABLE public.ac (id int) USING pgcolumnar; INSERT INTO public.ac SELECT generate_series(1, 10);
	          CREATE TABLE public.hc (id int) USING heap; INSERT INTO public.hc SELECT generate_series(1, 10);
	          ALTER TABLE public.ac OWNER TO $HEIR; ALTER TABLE public.hc OWNER TO $HEIR;
	          CREATE FUNCTION att.k(int) RETURNS int LANGUAGE plpgsql IMMUTABLE
	            AS \$\$ BEGIN PERFORM set_config('search_path', 'public, att', false); RETURN \$1; END \$\$;
	          ALTER FUNCTION att.k(int) OWNER TO $OWN;
	          CREATE TABLE att.ap (id int) PARTITION BY RANGE (att.k(id)) USING pgcolumnar;
	          CREATE TABLE att.ac (id int) USING pgcolumnar; INSERT INTO att.ac VALUES (1);
	          CREATE TABLE att.hp (id int) PARTITION BY RANGE (att.k(id)) USING heap;
	          CREATE TABLE att.hc (id int) USING heap; INSERT INTO att.hc VALUES (1);
	          ALTER TABLE att.ap OWNER TO $OWN; ALTER TABLE att.ac OWNER TO $OWN;
	          ALTER TABLE att.hp OWNER TO $OWN; ALTER TABLE att.hc OWNER TO $OWN;
	          SELECT pgcolumnar.set_options('att.ap', compression => 'zstd');" >/dev/null
	check_text "premise: the partition key function changes search_path when it runs" \
		"$(q "SET search_path = att, public; SELECT att.k(1); SELECT current_setting('search_path');" | tail -1)" "public, att"
	check "heap control: core's ATTACH, with the partition key changing search_path, attaches the table it checked" \
		"$(st "SET ROLE $OWN; SET search_path = att, public; ALTER TABLE hp ATTACH PARTITION hc FOR VALUES FROM (0) TO (100000)")|$(q "SELECT inhparent::regclass FROM pg_inherits WHERE inhrelid = 'att.hc'::regclass;")" \
		"ok|att.hp"
	check "ATTACH PARTITION copies the parent's options to the table core attached" \
		"$(st "SET ROLE $OWN; SET search_path = att, public; ALTER TABLE ap ATTACH PARTITION ac FOR VALUES FROM (0) TO (100000)")|$(opt att.ac compression)" \
		"ok|zstd"
	check_text "ATTACH PARTITION never copies them to another role's table that the changed search_path finds by the same name" "$(opt public.ac compression)" "no row"
	psql_run "DROP SCHEMA att CASCADE; DROP TABLE public.ac, public.hc;" >/dev/null
else
	for arm in "premise: the partition key function changes search_path when it runs" \
		"heap control: core's ATTACH, with the partition key changing search_path, attaches the table it checked" \
		"ATTACH PARTITION copies the parent's options to the table core attached" \
		"ATTACH PARTITION never copies them to another role's table that the changed search_path finds by the same name"; do
		check_skip "$arm" \
			"SKIP  $arm (a partitioned table cannot carry an access method before PG17; this server is $PGC_MAJOR)" \
			"partitioned relam needs PG17+"
	done
fi

# ---- an owner without USAGE on pgcolumnar, through the DDL routes ---------------------
fresh "$PLAIN"
check "heap control: an owner without USAGE on pgcolumnar sets fillfactor on their heap table" \
	"$(st "SET ROLE $PLAIN; ALTER TABLE h SET (fillfactor = 60)")|$(fillfactor h)" "ok|60"
check "an owner without USAGE on pgcolumnar: ALTER TABLE ... SET (compression) succeeds" \
	"$(st "SET ROLE $PLAIN; ALTER TABLE t SET (compression = 'zstd')")|$(opt t compression)" "ok|zstd"
check "an owner without USAGE on pgcolumnar: ALTER TABLE ... RESET (compression) succeeds" \
	"$(st "SET ROLE $PLAIN; ALTER TABLE t RESET (compression)")|$(opt t compression)" "ok|null"
psql_run "DROP TABLE IF EXISTS t3;" >/dev/null
check "an owner without USAGE on pgcolumnar: CREATE TABLE ... WITH (...) succeeds" \
	"$(st "SET ROLE $PLAIN; CREATE TABLE t3 (id int) USING pgcolumnar WITH (stripe_row_limit = 3000)")|$(opt t3 stripe_row_limit)" \
	"ok|3000"
psql_run "DROP TABLE IF EXISTS t3;" >/dev/null
psql_run "SELECT pgcolumnar.set_options('t', compression => 'zstd');" >/dev/null
check "an owner without USAGE on pgcolumnar still cannot call set_options (42501)" \
	"$(st "SET ROLE $PLAIN; SELECT pgcolumnar.set_options('t', compression => 'lz4')")|$(opt t compression)" "42501|zstd"

# ---- a non-owner is refused, and a superuser is allowed -------------------------------
fresh "$OWN"
psql_run "SELECT pgcolumnar.set_options('t', compression => 'zstd');" >/dev/null
check "heap control: a non-owner's ALTER TABLE ... SET (fillfactor) is refused with 42501" \
	"$(st "SET ROLE $OTHER; ALTER TABLE h SET (fillfactor = 70)")|$(fillfactor h)" "42501|null"
check "a non-owner's ALTER TABLE ... SET (compression) is refused with 42501 and changes nothing" \
	"$(st "SET ROLE $OTHER; ALTER TABLE t SET (compression = 'none')")|$(opt t compression)" "42501|zstd"
check "a non-owner's set_options is refused with 42501 and changes nothing" \
	"$(st "SET ROLE $OTHER; SELECT pgcolumnar.set_options('t', compression => 'none')")|$(opt t compression)" "42501|zstd"
check "a non-owner's reset_options is refused with 42501 and changes nothing" \
	"$(st "SET ROLE $OTHER; SELECT pgcolumnar.reset_options('t', compression => true)")|$(opt t compression)" "42501|zstd"
check "a non-owner's set_options on a heap table is refused with 42501" \
	"$(st "SET ROLE $OTHER; SELECT pgcolumnar.set_options('h', compression => 'none')")" "42501"
check "a superuser's set_options on the owner's table succeeds" \
	"$(st "SELECT pgcolumnar.set_options('t', compression => 'lz4')")|$(opt t compression)" "ok|lz4"
check "a superuser's reset_options on the owner's table succeeds" \
	"$(st "SELECT pgcolumnar.reset_options('t', compression => true)")|$(opt t compression)" "ok|null"

# An owner's SECURITY DEFINER function runs ALTER TABLE ... SET, and another role calls
# it. Core judges the role the statement runs as, the function's owner, so it allows
# it; pgcolumnar must not judge the outer role instead.
psql_run "CREATE OR REPLACE FUNCTION oo_set_t() RETURNS void LANGUAGE plpgsql SECURITY DEFINER
            SET search_path = public, pg_catalog
            AS \$\$ BEGIN ALTER TABLE public.t SET (compression = 'none'); END \$\$;
          CREATE OR REPLACE FUNCTION oo_set_h() RETURNS void LANGUAGE plpgsql SECURITY DEFINER
            SET search_path = public, pg_catalog
            AS \$\$ BEGIN ALTER TABLE public.h SET (fillfactor = 90); END \$\$;
          ALTER FUNCTION oo_set_t() OWNER TO $OWN; ALTER FUNCTION oo_set_h() OWNER TO $OWN;" >/dev/null
check "heap control: another role calling the owner's SECURITY DEFINER function that sets fillfactor succeeds" \
	"$(st "SET ROLE $OTHER; SELECT oo_set_h()")|$(fillfactor h)" "ok|90"
check "another role calling the owner's SECURITY DEFINER function that runs ALTER TABLE ... SET succeeds" \
	"$(st "SET ROLE $OTHER; SELECT oo_set_t()")|$(opt t compression)" "ok|none"

# The relation core authorized must not outlive its write when that write fails
# (#2477 review B1). The owner's function catches an error raised inside the option
# write; then, in the same transaction, another role calls set_options directly. If
# the authorized relation were cleared only on success, the owner check would be
# skipped for that call.
psql_run "CREATE OR REPLACE FUNCTION oo_bogus_t() RETURNS text LANGUAGE plpgsql SECURITY DEFINER
            SET search_path = public, pg_catalog
            AS \$\$ BEGIN ALTER TABLE public.t SET (compression = 'bogus'); RETURN 'no error';
                   EXCEPTION WHEN others THEN RETURN SQLSTATE; END \$\$;
          CREATE OR REPLACE FUNCTION oo_bogus_h() RETURNS text LANGUAGE plpgsql SECURITY DEFINER
            SET search_path = public, pg_catalog
            AS \$\$ BEGIN ALTER TABLE public.h SET (fillfactor = 5); RETURN 'no error';
                   EXCEPTION WHEN others THEN RETURN SQLSTATE; END \$\$;
          ALTER FUNCTION oo_bogus_t() OWNER TO $OWN; ALTER FUNCTION oo_bogus_h() OWNER TO $OWN;
          SELECT pgcolumnar.set_options('t', compression => 'zstd');" >/dev/null
check_text "premise: the owner's function catches the error its ALTER TABLE ... SET (compression = 'bogus') raises" \
	"$(q "SELECT oo_bogus_t()")" "22023"
check "heap control: after the owner's function catches a refused ALTER TABLE ... SET, another role's ALTER TABLE ... SET in the same transaction is refused (42501)" \
	"$(st "SET ROLE $OTHER; SELECT oo_bogus_h(); ALTER TABLE h SET (fillfactor = 50)")|$(fillfactor h)" "42501|90"
check "after the owner's function catches an error inside its option write, another role's set_options in the same transaction is refused (42501) and changes nothing" \
	"$(st "SET ROLE $OTHER; SELECT oo_bogus_t(); SELECT pgcolumnar.set_options('t', compression => 'lz4')")|$(opt t compression)" "42501|zstd"

# The authorized relation is the relation core checked, and no other (#2477 review). A
# superuser's trigger on pgcolumnar.options runs inside the owner's write, while t is
# authorized, and calls set_options on the table oo_trig_target names. For the owner's
# own t3 that is allowed; for another role's tv it is refused, so the authorization
# never reaches a relation core did not check.
psql_run "DROP TABLE IF EXISTS t3, tv, oo_trig_target;
          CREATE TABLE t3 (id int) USING pgcolumnar; ALTER TABLE t3 OWNER TO $OWN;
          CREATE TABLE tv (id int) USING pgcolumnar; ALTER TABLE tv OWNER TO $HEIR;
          CREATE TABLE oo_trig_target (rel regclass);
          CREATE OR REPLACE FUNCTION oo_trig() RETURNS trigger LANGUAGE plpgsql
            SET search_path = pg_catalog, pg_temp
            AS \$\$ DECLARE r regclass; BEGIN
                 SELECT rel INTO r FROM public.oo_trig_target;
                 IF r IS NOT NULL AND NEW.regclass <> r THEN
                   PERFORM pgcolumnar.set_options(r, compression => 'lz4');
                 END IF;
                 RETURN NEW; END \$\$;
          CREATE TRIGGER oo_trig BEFORE INSERT OR UPDATE ON pgcolumnar.options
            FOR EACH ROW EXECUTE FUNCTION oo_trig();" >/dev/null
psql_run "INSERT INTO oo_trig_target VALUES ('t3');" >/dev/null
check "a superuser's trigger on pgcolumnar.options may set the owner's other table during the owner's write" \
	"$(st "SET ROLE $OWN; ALTER TABLE t SET (compression = 'none')")|$(opt t3 compression)" "ok|lz4"
psql_run "TRUNCATE oo_trig_target; INSERT INTO oo_trig_target VALUES ('tv');" >/dev/null
check "a superuser's trigger on pgcolumnar.options cannot set another role's table during the owner's write (42501)" \
	"$(st "SET ROLE $OWN; ALTER TABLE t SET (compression = 'lz4')")|$(opt tv compression)" "42501|no row"
psql_run "DROP TRIGGER oo_trig ON pgcolumnar.options; DROP FUNCTION oo_trig(); DROP TABLE oo_trig_target, t3, tv;" >/dev/null
check_text "PUBLIC has no EXECUTE on pgcolumnar.require_options_owner" \
	"$(q "SELECT count(*) FROM pg_proc p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a
	      WHERE p.oid = 'pgcolumnar.require_options_owner(regclass)'::regprocedure
	        AND a.grantee = 0 AND a.privilege_type = 'EXECUTE';")" "0"

# ---- a role that owns nothing does not queue for the lock (#568) --------------------
# A holder keeps t and h locked. A non-owner is refused at once, before any lock wait,
# so it never waits in line ahead of the table's readers; lock_timeout would turn a wait
# into 55P03. Core's ALTER TABLE ... SET checks ownership before its lock too.
lock_both() {	# lock_both -- a holder keeps t and h in ACCESS EXCLUSIVE until race_go
	psql_run "TRUNCATE race_go;" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2477_locker psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" >"$OUT/locker" 2>&1 <<<"BEGIN;
LOCK TABLE t, h IN ACCESS EXCLUSIVE MODE;
DO \$\$ BEGIN FOR i IN 1..3000 LOOP EXIT WHEN EXISTS (SELECT 1 FROM race_go);
  PERFORM pg_sleep(0.1); END LOOP; END \$\$;
COMMIT;" &
	LOCKER=$!
	for _i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		        WHERE a.application_name = 'pgc2477_locker' AND l.granted
		          AND l.mode = 'AccessExclusiveLock' AND l.relation IN ('t'::regclass, 'h'::regclass);")" = 2 ] && return
		sleep 0.05
	done
}
fresh "$OWN"
lock_both
check "premise: a holder keeps t and h locked" \
	"$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
	      WHERE a.application_name = 'pgc2477_locker' AND l.granted AND l.mode = 'AccessExclusiveLock';")" "2"
check "heap control: a non-owner's ALTER TABLE ... SET on a locked heap table is refused at once (42501)" \
	"$(st "SET ROLE $OTHER; SET lock_timeout = '3s'; ALTER TABLE h SET (fillfactor = 70)")" "42501"
check "a non-owner's set_options on a locked table is refused at once (42501), not queued" \
	"$(st "SET ROLE $OTHER; SET lock_timeout = '3s'; SELECT pgcolumnar.set_options('t', compression => 'none')")" "42501"
check "a non-owner's reset_options on a locked table is refused at once (42501), not queued" \
	"$(st "SET ROLE $OTHER; SET lock_timeout = '3s'; SELECT pgcolumnar.reset_options('t', compression => true)")" "42501"
psql_run "INSERT INTO race_go VALUES (1);" >/dev/null
wait "$LOCKER"

# ---- the catalog's owner never runs the caller's operator --------------------------
# The DDL routes write pgcolumnar.options as the catalog's owner, a superuser. The owner
# here plants public.= (regclass, regclass), which records who ran it, and puts public
# before pg_catalog in search_path. ALTER TABLE ... RESET writes the catalog with a
# regclass comparison. The planted operator must never run as a superuser.
fresh "$OWN"
psql_run "DROP TABLE IF EXISTS oo_seen; DROP OPERATOR IF EXISTS public.= (regclass, regclass);
          DROP FUNCTION IF EXISTS public.oo_eq(regclass, regclass);" >/dev/null
psql_run "SET ROLE $OWN;
          CREATE TABLE public.oo_seen (who name);
          CREATE FUNCTION public.oo_eq(regclass, regclass) RETURNS bool LANGUAGE sql
            AS 'INSERT INTO public.oo_seen VALUES (current_user); SELECT \$1::oid = \$2::oid';
          CREATE OPERATOR public.= (LEFTARG = regclass, RIGHTARG = regclass, FUNCTION = public.oo_eq);" >/dev/null
st "SET ROLE $OWN; SET search_path = public, pg_catalog; SELECT 't'::regclass = 't'::regclass" >/dev/null
check "premise: the planted operator runs when public comes before pg_catalog" \
	"$(q "SELECT (count(*) > 0)::text FROM public.oo_seen WHERE who = '$OWN';")" "true"
psql_run "TRUNCATE public.oo_seen;" >/dev/null
check "ALTER TABLE ... SET and RESET with a planted operator succeed and never run it as a superuser" \
	"$(st "SET ROLE $OWN; SET search_path = public, pg_catalog; ALTER TABLE t SET (compression = 'zstd'); ALTER TABLE t RESET (compression)")|$(q "SELECT count(*) FROM public.oo_seen s JOIN pg_roles r ON r.rolname = s.who WHERE r.rolsuper;")" \
	"ok|0"
psql_run "DROP OPERATOR IF EXISTS public.= (regclass, regclass); DROP FUNCTION IF EXISTS public.oo_eq(regclass, regclass);
          DROP TABLE IF EXISTS public.oo_seen;" >/dev/null

# ---- the owner is judged after the lock ------------------------------------------------
# A holder keeps ALTER TABLE x OWNER TO the heir uncommitted until the owner's call is
# seen waiting for x's lock, then commits. The call must refuse the former owner with
# 42501 and leave the options as they were. The heap control is core's ALTER TABLE ...
# SET (fillfactor), which rechecks after its lock.
race() {	# race NAME TABLE CALL -- the call as OWN, raced against the owner change
	local name=$1 rel=$2 call=$3 holder worker queued finished
	fresh "$OWN"
	psql_run "SELECT pgcolumnar.set_options('t', compression => 'zstd');" >/dev/null
	psql_run "TRUNCATE race_go;" >/dev/null
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2477_holder psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" >"$OUT/$name.holder" 2>&1 <<<"BEGIN;
ALTER TABLE $rel OWNER TO $HEIR;
DO \$\$ BEGIN FOR i IN 1..3000 LOOP EXIT WHEN EXISTS (SELECT 1 FROM race_go);
  PERFORM pg_sleep(0.1); END LOOP; END \$\$;
COMMIT;" &
	holder=$!
	for _i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		        WHERE a.application_name = 'pgc2477_holder' AND l.granted
		          AND l.mode = 'AccessExclusiveLock' AND l.relation = '$rel'::regclass;")" = 1 ] && break
		sleep 0.05
	done
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2477_caller psql -X -At -h 127.0.0.1 -p "$PGC_PORT" \
		-U postgres -d "$PGC_DB" -v VERBOSITY=verbose >"$OUT/$name.race" 2>&1 <<<"SET ROLE $OWN;
$call;" &
	worker=$!
	queued=False
	for _i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
		        WHERE a.application_name = 'pgc2477_caller' AND l.locktype = 'relation'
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
race "heap control ALTER TABLE SET" h "ALTER TABLE h SET (fillfactor = 80)"
check_text "premise: heap control ALTER TABLE SET passed any pre-lock check and queued on h's lock" "$RACE_QUEUED" "True"
check_text "premise: heap control ALTER TABLE SET finished after h passed to the heir" "$RACE_FINISHED" "True"
check_text "premise: heap control ALTER TABLE SET: the heir owns h" "$RACE_HEIR" "pgc_oo_heir"
check "heap control: a former owner's ALTER TABLE ... SET that waited for the lock is refused (42501)" \
	"$(first_sqlstate "$OUT/heap control ALTER TABLE SET.race")|$(fillfactor h)" "42501|null"
race "set_options" t "SELECT pgcolumnar.set_options('t', compression => 'none')"
check_text "set_options waits for t's lock while the owner change is uncommitted" "$RACE_QUEUED" "True"
check_text "premise: set_options finished after t passed to the heir" "$RACE_FINISHED" "True"
check_text "premise: set_options: the heir owns t" "$RACE_HEIR" "pgc_oo_heir"
check "set_options: a former owner who waited for the lock is refused (42501) and changes nothing" \
	"$(first_sqlstate "$OUT/set_options.race")|$(opt t compression)" "42501|zstd"
race "reset_options" t "SELECT pgcolumnar.reset_options('t', compression => true)"
check_text "reset_options waits for t's lock while the owner change is uncommitted" "$RACE_QUEUED" "True"
check_text "premise: reset_options finished after t passed to the heir" "$RACE_FINISHED" "True"
check_text "premise: reset_options: the heir owns t" "$RACE_HEIR" "pgc_oo_heir"
check "reset_options: a former owner who waited for the lock is refused (42501) and changes nothing" \
	"$(first_sqlstate "$OUT/reset_options.race")|$(opt t compression)" "42501|zstd"

pgc_summary
