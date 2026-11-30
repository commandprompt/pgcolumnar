#!/usr/bin/env bash
#
# pgColumnar: a whole-table rewrite refuses a table with pending trigger
# events (#2288).
#
# pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert give every row a
# new row number. A deferred AFTER trigger event queued earlier in the same
# transaction still holds the row's old item pointer, so at COMMIT the trigger
# could not fetch its row and the transaction failed with XX000 "failed to fetch
# tuple1 for AFTER trigger". PostgreSQL's CLUSTER and VACUUM FULL refuse such a
# table with 55006 (CheckTableNotInUse). The rewrites now refuse it the same way,
# before they change anything.
#
# An open cursor on the table is not refused: it reads the old storage under its
# own snapshot and returns every row, so refusing it would take away something
# that works. The online rewrites (compact_rewrite, recluster) keep pending
# triggers working and are not changed.
#
# Usage:  test/rewrite_pending_triggers.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# sqlstate_of SQL -> "ok", or the SQLSTATE of the first error
sqlstate_of() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
}

check "premise: sqlstate_of reports a clean call" "$(sqlstate_of 'SELECT 1')" "ok"
check "premise: sqlstate_of reports an error's SQLSTATE" "$(sqlstate_of 'SELECT 1/0')" "22012"

# build: 1000 rows, and a deferred constraint trigger that logs each row it
# fetches into a heap table.
build() {
	psql_run "DROP TABLE IF EXISTS rp CASCADE;"
	psql_run "DROP TABLE IF EXISTS rp_log;"
	psql_run "CREATE TABLE rp_log (id int);"
	psql_run "CREATE TABLE rp (id int, v text) USING pgcolumnar;"
	psql_run "INSERT INTO rp SELECT g, 'v' || g FROM generate_series(1, 1000) g;"
	psql_run "CREATE OR REPLACE FUNCTION rp_f() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN INSERT INTO rp_log VALUES (NEW.id); RETURN NULL; END \$\$;"
	psql_run "CREATE CONSTRAINT TRIGGER rp_t AFTER INSERT ON rp DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION rp_f();"
}

build
check "premise: a deferred trigger fires for each inserted row at COMMIT" \
	"$(sqlstate_of "BEGIN; INSERT INTO rp SELECT g, 'n' FROM generate_series(1001, 1010) g; COMMIT;")|$(q "SELECT count(*) FROM rp_log;")" \
	"ok|10"

for verb in "vacuum('rp')" "vacuum_sorted('rp', 'id')" "cluster('rp', 'id')" "cluster_hilbert('rp', 'id')"; do
	build
	check "pgcolumnar.$verb refuses a table with a pending deferred trigger event, with 55006" \
		"$(sqlstate_of "BEGIN; INSERT INTO rp SELECT g, 'n' FROM generate_series(1001, 1010) g; SELECT pgcolumnar.$verb; COMMIT;")" \
		"55006"
	check "pgcolumnar.$verb succeeds after SET CONSTRAINTS ALL IMMEDIATE fires the pending events, and the trigger saw every row" \
		"$(sqlstate_of "BEGIN; INSERT INTO rp SELECT g, 'n' FROM generate_series(1001, 1010) g; SET CONSTRAINTS ALL IMMEDIATE; SELECT pgcolumnar.$verb; COMMIT;")|$(q "SELECT count(*) || '|' || count(*) FILTER (WHERE id > 1000) FROM rp_log;")|$(q "SELECT count(*) FROM rp;")" \
		"ok|10|10|1010"
done

# A deferred foreign key queues the same kind of event.
psql_run "DROP TABLE IF EXISTS rp_child; DROP TABLE IF EXISTS rp_parent;"
psql_run "CREATE TABLE rp_parent (id int PRIMARY KEY);"
psql_run "INSERT INTO rp_parent SELECT generate_series(1, 100);"
psql_run "CREATE TABLE rp_child (id int, pid int REFERENCES rp_parent DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar;"
psql_run "INSERT INTO rp_child SELECT g, g FROM generate_series(1, 100) g;"
check "pgcolumnar.vacuum refuses a table with a pending deferred foreign-key check, with 55006" \
	"$(sqlstate_of "BEGIN; INSERT INTO rp_child VALUES (101, 7); SELECT pgcolumnar.vacuum('rp_child'); COMMIT;")|$(q "SELECT count(*) FROM rp_child;")" \
	"55006|100"

# Control: an open cursor on the table does not block the rewrite, and it still
# reads every row it should.
build
check "an open cursor does not block pgcolumnar.vacuum, and it reads the rest of its rows" \
	"$(q "BEGIN; DECLARE c CURSOR FOR SELECT id FROM rp ORDER BY id; FETCH 2 FROM c; SELECT pgcolumnar.vacuum('rp'); MOVE FORWARD ALL IN c; COMMIT;" | tr '\n' ' ' | sed 's/ *$//')" \
	"BEGIN DECLARE CURSOR 1 2  MOVE 998 COMMIT"

pgc_summary
