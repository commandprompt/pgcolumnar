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
# An open cursor on the table is refused too, with 55006 (#2319). This suite's
# control for it said the opposite, and it could not see the defect: its cursor
# had an ORDER BY, whose sort reads every row at the first FETCH, so nothing was
# read after the rewrite. A Seq Scan cursor that does read on died with XX001.
# test/cursor_rewrite_in_use.sh covers every rewrite under each cursor shape. The
# online rewrites (compact_rewrite, recluster, recluster_hilbert) refuse pending
# triggers as well, in the last section below.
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

# An open cursor on the table blocks the rewrite as well (#2319), even one whose
# sort has already read every row.
build
check "an open cursor blocks pgcolumnar.vacuum with 55006, and the table keeps its rows" \
	"$(sqlstate_of "BEGIN; DECLARE c CURSOR FOR SELECT id FROM rp ORDER BY id; FETCH 2 FROM c; SELECT pgcolumnar.vacuum('rp'); COMMIT;")|$(q "SELECT count(*) FROM rp;")" \
	"55006|1000"

# ---- the online rewrites (OffgridwithJD, review of #2297) --------------------------
#
# recluster, recluster_hilbert and compact_rewrite also give the rows they move
# new row numbers, and mark the old versions deleted by this transaction. A
# pending deferred check then fetches the old version, sees it deleted by its own
# transaction, and skips the check: COMMIT succeeds with an orphan row or a
# duplicate key stored. Each must be refused with 55006 as well. Each arm has a
# control whose events SET CONSTRAINTS ALL IMMEDIATE has fired, showing the
# operation moves the row (its ctid changes), so the arm reaches the move.
psql_run "DROP TABLE IF EXISTS on_ch; DROP TABLE IF EXISTS on_pa; DROP TABLE IF EXISTS on_du;"
psql_run "CREATE TABLE on_pa (id int PRIMARY KEY); INSERT INTO on_pa SELECT generate_series(1, 100);"
on_build() {	# on_ch: 5000 rows under a deferred FK, k scattered so recluster moves rows
	psql_run "DROP TABLE IF EXISTS on_ch;
	          CREATE TABLE on_ch (id int, k int, pid int REFERENCES on_pa DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar;"
	psql_run "SELECT pgcolumnar.set_options('on_ch', stripe_row_limit => 1000, chunk_group_row_limit => 500);"
	psql_run "INSERT INTO on_ch SELECT g, (g * 7919) % 5000, 1 + g % 100 FROM generate_series(1, 5000) g;"
}
for verb in "recluster('on_ch', 'k')" "recluster_hilbert('on_ch', 'k')"; do
	on_build
	check "premise: pgcolumnar.$verb moves a row it is given: its ctid changes" \
		"$(q "BEGIN; INSERT INTO on_ch VALUES (9001, 1, 7); SET CONSTRAINTS ALL IMMEDIATE; CREATE TEMP TABLE b ON COMMIT DROP AS SELECT ctid AS t FROM on_ch WHERE id = 9001;
		      SELECT pgcolumnar.$verb; SELECT (SELECT t FROM b) <> (SELECT ctid FROM on_ch WHERE id = 9001); COMMIT;" | grep -E '^(t|f)$' | tail -1)" "t"
	on_build
	check "pgcolumnar.$verb refuses a table with a pending deferred foreign-key check, with 55006, and stores no orphan" \
		"$(sqlstate_of "BEGIN; INSERT INTO on_ch VALUES (9002, 1, 999); SELECT pgcolumnar.$verb; COMMIT;")|$(q "SELECT count(*) FROM on_ch WHERE pid = 999;")" \
		"55006|0"
done
psql_run "CREATE TABLE on_du (id int, k int, CONSTRAINT on_du_u UNIQUE (id) DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('on_du', stripe_row_limit => 1000, chunk_group_row_limit => 500);"
psql_run "INSERT INTO on_du SELECT g, (g * 7919) % 5000 FROM generate_series(1, 5000) g;"
check "pgcolumnar.recluster refuses a table with a pending deferred unique check, with 55006, and stores no duplicate" \
	"$(sqlstate_of "BEGIN; INSERT INTO on_du VALUES (5, 1); SELECT pgcolumnar.recluster('on_du', 'k'); COMMIT;")|$(q "SELECT count(*) FROM on_du WHERE id = 5;")" \
	"55006|1"
# compact_rewrite moves only the rows of groups with enough deleted rows. The row
# goes in with 499 others as a group of its own, then 490 of the others are
# deleted, so compact_rewrite at a low fraction rewrites that group.
on_build
check "premise: pgcolumnar.compact_rewrite moves a row of a group it rewrites: its ctid changes" \
	"$(q "BEGIN; INSERT INTO on_ch SELECT 10000 + g, 1, 7 FROM generate_series(1, 500) g;
	      DELETE FROM on_ch WHERE id BETWEEN 10011 AND 10500; SET CONSTRAINTS ALL IMMEDIATE;
	      CREATE TEMP TABLE b ON COMMIT DROP AS SELECT ctid AS t FROM on_ch WHERE id = 10001;
	      SELECT pgcolumnar.compact_rewrite('on_ch', 0.1, 0);
	      SELECT (SELECT t FROM b) <> (SELECT ctid FROM on_ch WHERE id = 10001); COMMIT;" | grep -E '^(t|f)$' | tail -1)" "t"
on_build
check "pgcolumnar.compact_rewrite refuses a table with a pending deferred foreign-key check, with 55006, and stores no orphan" \
	"$(sqlstate_of "BEGIN; INSERT INTO on_ch SELECT 10000 + g, 1, CASE WHEN g = 1 THEN 999 ELSE 7 END FROM generate_series(1, 500) g;
	      DELETE FROM on_ch WHERE id BETWEEN 10011 AND 10500; SELECT pgcolumnar.compact_rewrite('on_ch', 0.1, 0); COMMIT;")|$(q "SELECT count(*) FROM on_ch WHERE pid = 999;")" \
	"55006|0"

pgc_summary
