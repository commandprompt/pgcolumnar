#!/usr/bin/env bash
#
# pgColumnar: the whole-table rewrites check unique indexes when they rebuild
# them (#2181).
#
# pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert give every row a
# new row number, so they rebuild each index with reindex_relation. Without
# REINDEX_REL_CHECK_CONSTRAINTS, PostgreSQL builds a unique index as if it were
# not unique. A table that already held a duplicate key then came out with a
# valid unique index that held the duplicate, and only a later REINDEX failed.
# The row-number wrap of #2073 let such duplicates in under older versions, and
# pgcolumnar.vacuum is the documented remedy for a table that wrapped.
#
# The fixture makes that state directly: a plain index over a table with one
# duplicate key, then pg_index.indisunique set to true. REINDEX refuses it with
# 23505, as it refuses the wrapped table of #2181. Each rewrite must refuse it
# too, with 23505 naming the key, and leave the table as it was. The remedy
# docs/limitations.md gives must work: drop the index, vacuum, delete the extra
# row, create the unique index again.
#
# Usage:  test/vacuum_unique_recheck.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# sqlstate_of SQL -> "ok", or the SQLSTATE and the DETAIL line of the error
sqlstate_of() {
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail ;;
		*ERROR:*) printf '%s|%s\n' \
			"$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)" \
			"$(sed -n 's/^DETAIL: *//p' <<<"$out" | head -1)" ;;
		*) echo ok ;;
	esac
}

check "premise: sqlstate_of reports a clean call" "$(sqlstate_of 'SELECT 1')" "ok"
check "premise: sqlstate_of reports an error's SQLSTATE" "$(sqlstate_of 'SELECT 1/0' | cut -d'|' -f1)" "22012"

# build_dup: 1000 rows and a second row with id 500, under an index on id that
# pg_index then calls unique.
build_dup() {
	psql_run "DROP TABLE IF EXISTS vu;"
	psql_run "CREATE TABLE vu (id int, v text) USING pgcolumnar;"
	psql_run "INSERT INTO vu SELECT g, 'v' || g FROM generate_series(1, 1000) g;"
	psql_run "INSERT INTO vu VALUES (500, 'dup');"
	psql_run "CREATE INDEX vu_id ON vu (id);"
	psql_run "UPDATE pg_index SET indisunique = true WHERE indexrelid = 'vu_id'::regclass;"
}
state_of() {	# rows, rows with id 500, the storage id, and the index's flags
	q "SELECT (SELECT count(*) FROM vu) || '|' || (SELECT count(*) FROM vu WHERE id = 500) || '|'
	          || pgcolumnar.get_storage_id('vu') || '|'
	          || (SELECT indisunique::text || indisvalid::text FROM pg_index WHERE indexrelid = 'vu_id'::regclass);"
}
DUP_DETAIL="Key (id)=(500) is duplicated."

build_dup
check "premise: the table holds a duplicate key under an index pg_index calls unique" \
	"$(q "SELECT count(*) FROM vu WHERE id = 500;")|$(q "SELECT indisunique FROM pg_index WHERE indexrelid = 'vu_id'::regclass;")" "2|t"
check "premise: REINDEX refuses the table with 23505, naming the key" \
	"$(sqlstate_of "REINDEX TABLE vu")" "23505|$DUP_DETAIL"

# One arm per rewrite: the refusal, then the table as it was before the call.
for verb in "vacuum('vu')" "vacuum_sorted('vu', 'id')" "cluster('vu', 'id')" "cluster_hilbert('vu', 'id')"; do
	build_dup
	before="$(state_of)"
	check "pgcolumnar.$verb refuses a table whose unique index has a duplicate key, with 23505 naming the key" \
		"$(sqlstate_of "SELECT pgcolumnar.$verb")" "23505|$DUP_DETAIL"
	check "after the refused pgcolumnar.$verb the table, its storage and its index are as before" \
		"$(state_of)" "$before"
done

# A deferrable unique index is checked too: the same fixture with
# pg_index.indimmediate false, as a DEFERRABLE constraint's index has it.
build_dup
psql_run "UPDATE pg_index SET indimmediate = false WHERE indexrelid = 'vu_id'::regclass;"
before="$(state_of)"
check "pgcolumnar.vacuum refuses a duplicate key under a deferrable unique index, with 23505 naming the key, and changes nothing" \
	"$(sqlstate_of "SELECT pgcolumnar.vacuum('vu')")|$([ "$(state_of)" = "$before" ] && echo unchanged || echo "changed: $(state_of)")" \
	"23505|$DUP_DETAIL|unchanged"

# A duplicate inserted earlier in the same transaction under a DEFERRABLE
# INITIALLY DEFERRED constraint, so its check is still pending. Before #2181 the
# vacuum succeeded and COMMIT failed with XX000 "failed to fetch tuple1 for AFTER
# trigger", because the pending check held the row's old item pointer. #2181 made
# the rebuilt index refuse it with 23505; since #2288 a rewrite refuses a table
# with a pending trigger event first, with 55006, and the deferred constraint's
# check is one.
psql_run "DROP TABLE IF EXISTS vd;"
psql_run "CREATE TABLE vd (id int, v text) USING pgcolumnar;"
psql_run "INSERT INTO vd SELECT g, 'v' || g FROM generate_series(1, 100) g;"
psql_run "ALTER TABLE vd ADD CONSTRAINT vd_u UNIQUE (id) DEFERRABLE INITIALLY DEFERRED;"
check "pgcolumnar.vacuum refuses a duplicate key still pending under a deferred unique constraint: the pending check refuses it first, with 55006 (#2288)" \
	"$(sqlstate_of "BEGIN; INSERT INTO vd VALUES (5, 'dup'); SELECT pgcolumnar.vacuum('vd'); COMMIT;")|$(q "SELECT count(*) FROM vd;")" \
	"55006||100"

# The remedy docs/limitations.md gives for such a table: drop the unique index,
# vacuum, delete the extra row, and create the index again.
build_dup
check "the documented remedy works: drop the index, vacuum, delete the extra row, create the unique index again" \
	"$(sqlstate_of "DROP INDEX vu_id")|$(sqlstate_of "SELECT pgcolumnar.vacuum('vu')")|$(sqlstate_of "DELETE FROM vu WHERE id = 500 AND v = 'dup'")|$(sqlstate_of "CREATE UNIQUE INDEX vu_id ON vu (id)")|$(q "SELECT count(*) FROM vu;")|$(sqlstate_of "REINDEX TABLE vu")" \
	"ok|ok|ok|ok|1000|ok"

# Control: a table with no duplicate key. Each rewrite still succeeds, and the
# rebuilt unique index still refuses a duplicate.
psql_run "DROP TABLE IF EXISTS vc;"
psql_run "CREATE TABLE vc (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "INSERT INTO vc SELECT g, 'v' || g FROM generate_series(1, 1000) g;"
for verb in "vacuum('vc')" "vacuum_sorted('vc', 'id')" "cluster('vc', 'id')" "cluster_hilbert('vc', 'id')"; do
	check "pgcolumnar.$verb of a table with no duplicate key succeeds, and its primary key still refuses a duplicate" \
		"$(sqlstate_of "SELECT pgcolumnar.$verb")|$(sqlstate_of "INSERT INTO vc VALUES (7, 'dup')" | cut -d'|' -f1)|$(q "SELECT count(*) FROM vc;")" \
		"ok|23505|1000"
done

pgc_summary
