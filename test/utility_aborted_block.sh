#!/usr/bin/env bash
#
# pgColumnar: a COMMIT, ROLLBACK or PREPARE TRANSACTION that ends an aborted
# transaction block passes through the utility hook without a catalog lookup
# (#2358).
#
# In an aborted transaction block PostgreSQL still runs the statements that end
# it -- COMMIT, END, ROLLBACK, ABORT, PREPARE TRANSACTION and ROLLBACK TO
# SAVEPOINT -- and they reach ProcessUtility while IsTransactionState() is false.
# #2115 put PgColumnarOptionsBefore at the top of pgcolumnar_process_utility,
# and its first act was PgColumnarAmOid(), which looks the access method up in
# the catalog whenever its cache is empty. On an assert-enabled server that
# lookup aborted the backend with
#
#     TRAP: failed Assert("IsTransactionState()"), File: "relcache.c"
#
# and the postmaster restarted every backend through crash recovery. The cache
# is empty in a database where the extension is not created (every statement
# there looks it up again) and after a DROP EXTENSION earlier in the same
# transaction, or after another session changed pg_am while the block was
# open (the invalidation reaches this backend when the failing statement
# takes its first lock). A release build read pg_am in the aborted
# transaction and carried on; no wrong answer was seen there.
#
# Each scenario is one session ending an aborted block one way, then a
# statement that shows the session is still alive. Three databases:
#   noext   -- the library is preloaded and the extension is not created;
#   ext     -- the extension is created and its oid is cached; each
#              scenario is a fresh backend, whose BEGIN caches the oid. Then
#              the same with another session changing pg_am inside the block,
#              which empties the cache;
#   drop    -- the extension is created and dropped inside the block, so the
#              cache is empty when the block ends.
# PREPARE TRANSACTION runs with max_prepared_transactions above zero.
# Then controls that the hook still does its work inside a transaction block
# and after an aborted one: a pgcolumnar option in CREATE TABLE ... WITH and
# ALTER TABLE ... SET is stored. Last, no backend terminated by signal and no
# failed assertion in the server log.
#
# Twin: test/pytest/test_utility_aborted_block.py, every check by this name.
#
# Usage:  test/utility_aborted_block.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
PGC_EXTRA_CONF="max_prepared_transactions=8"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# logcount PATTERN -> how many server-log lines match PATTERN (grep -c prints 0
# itself when nothing matches, and then exits 1)
logcount() {
	pgc_pg "grep -c '$1' '$PGC_LOGFILE'" 2>/dev/null || true
}
crashes_before="$(logcount 'terminated by signal')"
traps_before="$(logcount 'TRAP: failed Assert')"

# steps DB STEP... -> every step's output on one connection to DB, each step its
# own simple query, lines joined by spaces. A step that fails prints
# "ERROR:<sqlstate>" and the later steps still run (no ON_ERROR_STOP). A lost
# connection prints psql's own words, which no expected value holds.
steps() {
	local db=$1 args=() s
	shift
	for s in "$@"; do args+=(-c "$s"); done
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$db" \
		-X -q -At -v VERBOSITY=sqlstate "${args[@]}" 2>&1 \
		| sed 's/^ERROR: */ERROR:/' | tr '\n' ' ' | sed 's/ *$//'
}

# up -> wait, bounded, until the server takes connections again, so a crash in
# one scenario costs that scenario and not the ones after it
up() {
	local i
	for i in $(seq 1 120); do
		[ "$(q 'SELECT 1')" = 1 ] && return 0
		sleep 0.5
	done
}

# other DB -> a step that has ANOTHER session change pg_am in DB: psql's \!
# runs a second psql, whose CREATE ACCESS METHOD sends a pg_am invalidation
psql_other() {
	echo "\\! psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $1 -X -q -c 'SET client_min_messages = warning' -c 'DROP ACCESS METHOD IF EXISTS uab_am' -c 'CREATE ACCESS METHOD uab_am TYPE TABLE HANDLER heap_tableam_handler'"
}

psql_admin "DROP DATABASE IF EXISTS uab_noext;" >/dev/null 2>&1
psql_admin "DROP DATABASE IF EXISTS uab_ext;" >/dev/null 2>&1
psql_admin "DROP DATABASE IF EXISTS uab_drop;" >/dev/null 2>&1
psql_admin "CREATE DATABASE uab_noext;"
psql_admin "CREATE DATABASE uab_ext;"
psql_admin "CREATE DATABASE uab_drop;"
steps uab_ext "CREATE EXTENSION pgcolumnar" >/dev/null
steps uab_drop "CREATE EXTENSION pgcolumnar" >/dev/null

check "premise: steps reports a clean step" "$(steps uab_noext 'SELECT 1')" "1"
check "premise: steps reports a failed step's SQLSTATE and runs the next" \
	"$(steps uab_noext 'SELECT 1/0' 'SELECT 2')" "ERROR:22012 2"
check "premise: the library is preloaded" \
	"$(steps uab_noext "SELECT 'pgcolumnar' = ANY (string_to_array(current_setting('shared_preload_libraries'), ','))")" "t"
check "premise: uab_noext has no pgcolumnar access method, uab_ext and uab_drop have one" \
	"$(steps uab_noext "SELECT count(*) FROM pg_am WHERE amname = 'pgcolumnar'")|$(steps uab_ext "SELECT count(*) FROM pg_am WHERE amname = 'pgcolumnar'")|$(steps uab_drop "SELECT count(*) FROM pg_am WHERE amname = 'pgcolumnar'")" \
	"0|1|1"
check "premise: max_prepared_transactions is above zero" \
	"$(steps uab_noext "SELECT current_setting('max_prepared_transactions')::int > 0")" "t"

# The statements that end an aborted block. NAME|STATEMENT; ROLLBACK TO SAVEPOINT
# is its own case below, since the block goes on after it.
ENDERS=(
	"COMMIT|COMMIT"
	"END|END"
	"ROLLBACK|ROLLBACK"
	"ABORT|ABORT"
	"PREPARE TRANSACTION|PREPARE TRANSACTION 'uab'"
)

# noext and ext: the block fails on a relation that does not exist (42P01).
for db in noext ext; do
	for entry in "${ENDERS[@]}"; do
		IFS='|' read -r name stmt <<<"$entry"
		check "in uab_$db, $name ends an aborted block and the session goes on" \
			"$(steps "uab_$db" "BEGIN" "INSERT INTO uab_nosuch VALUES (1)" "$stmt" "SELECT 'alive'")" \
			"ERROR:42P01 alive"
		up
	done
	check "in uab_$db, ROLLBACK TO SAVEPOINT ends an aborted subtransaction and the block goes on" \
		"$(steps "uab_$db" "BEGIN" "SAVEPOINT s" "INSERT INTO uab_nosuch VALUES (1)" \
		         "ROLLBACK TO SAVEPOINT s" "SELECT 'alive'" "COMMIT")" \
		"ERROR:42P01 alive"
	up
done

# ext, with another session changing pg_am after BEGIN cached the oid: the
# failing statement's lock takes the invalidation, which empties the cache.
for entry in "${ENDERS[@]}"; do
	IFS='|' read -r name stmt <<<"$entry"
	check "in uab_ext, $name ends a block aborted after another session changed pg_am, and the session goes on" \
		"$(steps uab_ext "BEGIN" "$(psql_other uab_ext)" "INSERT INTO uab_nosuch VALUES (1)" "$stmt" "SELECT 'alive'")" \
		"ERROR:42P01 alive"
	up
done
check "in uab_ext, ROLLBACK TO SAVEPOINT ends a subtransaction aborted after another session changed pg_am, and the block goes on" \
	"$(steps uab_ext "BEGIN" "SAVEPOINT s" "$(psql_other uab_ext)" "INSERT INTO uab_nosuch VALUES (1)" \
	         "ROLLBACK TO SAVEPOINT s" "SELECT 'alive'" "COMMIT")" \
	"ERROR:42P01 alive"
up

# drop: DROP EXTENSION succeeds inside the block, which empties the cached oid,
# then the block fails on a division by zero (22012). The block's end rolls the
# drop back, so the access method is still there afterwards. A DROP that had
# failed would show its own SQLSTATE in place of 22012.
for entry in "${ENDERS[@]}"; do
	IFS='|' read -r name stmt <<<"$entry"
	check "in uab_drop, $name ends a block aborted after DROP EXTENSION, and the drop is rolled back" \
		"$(steps uab_drop "BEGIN" "DROP EXTENSION pgcolumnar" "SELECT 1/0" "$stmt" \
		         "SELECT count(*) FROM pg_am WHERE amname = 'pgcolumnar'")" \
		"ERROR:22012 1"
	up
done
check "in uab_drop, ROLLBACK TO SAVEPOINT ends a subtransaction aborted after DROP EXTENSION, and the drop is rolled back" \
	"$(steps uab_drop "BEGIN" "SAVEPOINT s" "DROP EXTENSION pgcolumnar" "SELECT 1/0" \
	         "ROLLBACK TO SAVEPOINT s" "SELECT count(*) FROM pg_am WHERE amname = 'pgcolumnar'" "COMMIT")" \
	"ERROR:22012 1"
up

# Controls: the hook still strips and stores pgcolumnar's options inside a
# transaction block, after an aborted block ended in the same session, and after
# ROLLBACK TO SAVEPOINT in the same block. A hook that passed every statement in
# a block straight through would leave core to refuse the name (22023).
opt_of() { steps uab_ext "SELECT stripe_row_limit FROM pgcolumnar.options WHERE regclass = '$1'::regclass"; }
check "inside a transaction block, CREATE TABLE ... WITH (stripe_row_limit) stores the option" \
	"$(steps uab_ext "BEGIN" "CREATE TABLE uab_w (a int) USING pgcolumnar WITH (stripe_row_limit = 1000)" \
	         "COMMIT")|$(opt_of uab_w)" "|1000"
check "after an aborted block ends, CREATE TABLE ... WITH (stripe_row_limit) in the same session stores the option" \
	"$(steps uab_ext "BEGIN" "INSERT INTO uab_nosuch VALUES (1)" "ROLLBACK" \
	         "CREATE TABLE uab_w2 (a int) USING pgcolumnar WITH (stripe_row_limit = 2000)")|$(opt_of uab_w2)" \
	"ERROR:42P01|2000"
check "after ROLLBACK TO SAVEPOINT, ALTER TABLE ... SET (stripe_row_limit) in the same block stores the option" \
	"$(steps uab_ext "BEGIN" "SAVEPOINT s" "INSERT INTO uab_nosuch VALUES (1)" "ROLLBACK TO SAVEPOINT s" \
	         "ALTER TABLE uab_w SET (stripe_row_limit = 3000)" "COMMIT")|$(opt_of uab_w)" \
	"ERROR:42P01|3000"

check "no backend terminated by signal during the scenarios" \
	"$(( $(logcount 'terminated by signal') - crashes_before ))" "0"
check "no failed assertion in the server log during the scenarios" \
	"$(( $(logcount 'TRAP: failed Assert') - traps_before ))" "0"

psql_admin "DROP DATABASE IF EXISTS uab_noext;" >/dev/null 2>&1
psql_admin "DROP DATABASE IF EXISTS uab_ext;" >/dev/null 2>&1
psql_admin "DROP DATABASE IF EXISTS uab_drop;" >/dev/null 2>&1

pgc_summary
