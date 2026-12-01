#!/usr/bin/env bash
#
# REPACK on a columnar table (issues #399, #2103). PostgreSQL 19 and later only.
#
# REPACK replaces CLUSTER and VACUUM FULL in 19. It is not a new table-AM
# callback: it reuses the CLUSTER machinery, which dispatches a rewrite through
# relation_copy_for_cluster. design/PG18_19_OPPORTUNITIES.md concluded from that
# dispatch that REPACK "should work" on a columnar table, because pgColumnar
# registers that callback.
#
# Until #2103 it did not: the callback was a stub that raised, so the reasoning was
# true of the symbol and false of the behaviour. This suite pinned that refusal, and
# said these checks should be rewritten to assert success once the callback was
# implemented. #2103 implemented it, so they now assert what REPACK does: it rewrites
# the table into new storage, drops the deleted rows, keeps every live row, the
# options and the access method, and REPACK ... USING INDEX stores the rows in the
# index's order. test/vacuum_full.sh covers CLUSTER and VACUUM FULL in depth.
#
# The heap control is not decoration. Without it, "REPACK fails here" cannot be
# told apart from "REPACK does not work on this build at all".
#
# REPACK (CONCURRENTLY) needs two fixtures, and the first version of this suite
# got it wrong. Without an identity index both access methods are refused before
# the AM is reached, so asserting that failure alone passes for a reason that has
# nothing to do with us. With a primary key and wal_level=logical, heap succeeds
# and a columnar table is refused: by core's heap-only check from 19beta4, which is
# what 19 ships, and by our callback before that.
#
# Usage:  test/native_repack.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# REPACK (CONCURRENTLY) needs logical decoding of the relation's changes, so the
# cluster must be able to provide it. Without this the concurrent form fails for a
# reason that has nothing to do with the access method.
PGC_EXTRA_CONF="wal_level=logical
max_locks_per_transaction=1024
max_wal_senders=10
max_replication_slots=10"
pgc_setup "${1:-/usr/local/pg19/bin/pg_config}"

# Version gate, and it must be VISIBLE. A suite that silently passes on 15 to 18
# is the failure mode this project keeps finding.
srv="$(q 'SHOW server_version_num')"
# An empty answer is a cluster that stopped talking, not PostgreSQL 18. ${srv:-0}
# made those identical, so a dead postmaster reported SKIPPED and the major passed.
#
# The failure is raised only when it happens, rather than as a check that always
# runs: a passing check would put PGC_CHECKS at 1, and this suite's whole verdict
# on an older major depends on it being 0. Asserting the premise must not destroy
# the skip it guards.
if ! pgc_is_number "$srv"; then
	pgc_fail "the server did not answer 'SHOW server_version_num'" "got [$srv]"
	pgc_summary
fi
if [ "$srv" -lt 190000 ]; then
	check_skip "REPACK" "SKIP  REPACK requires PostgreSQL 19 (server_version_num=$srv)" "requires PostgreSQL 19"
	pgc_summary
fi

ROWS=${PGC_REPACK_ROWS:-20000}

psql_run "CREATE TABLE rp (id int, v text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('rp', stripe_row_limit => 5000, compression => 'zstd');
	INSERT INTO rp SELECT g, 'x'||g FROM generate_series(1,$ROWS) g;
	DELETE FROM rp WHERE id % 3 = 0;
	CREATE INDEX rp_id ON rp (id);
	CREATE INDEX rp_v ON rp (v);
	CREATE TABLE rp_heap (id int, v text);
	INSERT INTO rp_heap SELECT g, 'x'||g FROM generate_series(1,$ROWS) g;
	CREATE INDEX rp_heap_id ON rp_heap (id);"

live=$(q "SELECT count(*) FROM rp")
hash_before=$(q "SELECT md5(string_agg(id::text||':'||v, ',' ORDER BY id)) FROM rp")
opts_before=$(q "SELECT stripe_row_limit || '/' || compression FROM pgcolumnar.options o
	JOIN pg_class c ON c.oid = o.regclass WHERE c.relname = 'rp'")

dead_sql="SELECT coalesce(sum(deleted_count), 0) FROM pgcolumnar.delete_vector WHERE storage_id = pgcolumnar.get_storage_id('rp')"
check "premise: the table holds deleted rows for REPACK to reclaim" \
	"$(q "$dead_sql")" "$(( ROWS / 3 ))"

err_of() { psql_run "$1" 2>&1 | grep -oE 'ERROR:.*' | head -1; }
sid_of() { q "SELECT pgcolumnar.get_storage_id('rp')"; }
HASH="SELECT md5(string_agg(id::text||':'||v, ',' ORDER BY id)) FROM rp"
INV_V="SELECT count(*) FROM (SELECT v, lag(v) OVER (ORDER BY ctid) AS p FROM rp) s WHERE p > v"

# ---- REPACK rewrites the table (#2103) ---------------------------------------
check "premise: the rows are not stored in v order before REPACK USING INDEX" \
	"$([ "$(q "$INV_V")" -gt 0 ] && echo unordered || echo "ordered:$(q "$INV_V")")" "unordered"
sid0="$(sid_of)"
e="$(err_of 'REPACK rp;')"
check "REPACK on a columnar table rewrites it into new storage, keeps every live row and drops the deleted ones (#2103)" \
	"${e:-ok}|$([ "$(sid_of)" != "$sid0" ] && echo new || echo "same:$sid0")|$(q "$dead_sql")|$(q 'SELECT count(*) FROM rp')|$(q "$HASH")" \
	"ok|new|0|$live|$hash_before"
check "and keeps the table's storage options and access method" \
	"$(q "SELECT stripe_row_limit || '/' || compression FROM pgcolumnar.options o
	      JOIN pg_class c ON c.oid = o.regclass WHERE c.relname = 'rp'")|$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('rp')")|$(q "SELECT amname FROM pg_am a JOIN pg_class c ON c.relam = a.oid WHERE c.relname = 'rp'")" \
	"$opts_before|$(( (live + 4999) / 5000 ))|pgcolumnar"
e="$(err_of 'REPACK rp USING INDEX rp_v;')"
check "REPACK ... USING INDEX stores the rows in the index's order (#2103)" \
	"${e:-ok}|$(q "$INV_V")|$(q "$HASH")" "ok|0|$hash_before"
sid0="$(sid_of)"
e="$(err_of 'REPACK (VERBOSE) rp;')"
check "REPACK (VERBOSE) rewrites it too" \
	"${e:-ok}|$([ "$(sid_of)" != "$sid0" ] && echo new || echo "same:$sid0")|$(q "$HASH")" "ok|new|$hash_before"
e1="$(err_of 'CLUSTER rp USING rp_id;')"; e2="$(err_of 'VACUUM FULL rp;')"
check "CLUSTER and VACUUM FULL, the spellings REPACK replaces, rewrite it too" \
	"${e1:-ok}|${e2:-ok}|$(q "$HASH")" "ok|ok|$hash_before"

# ---- REPACK (CONCURRENTLY), which needs two fixtures to mean anything ---------
# "REPACK CONCURRENTLY" without parentheses is not syntax; it is an option.
#
# The concurrent form has a precondition: the relation needs an identity index. On
# a table without one BOTH access methods fail, and the failure says so. Asserting
# only that is a trap, because the assertion passes for the wrong reason and would
# keep passing if the columnar behaviour changed. It is kept below, labelled as
# what it is, and paired with a fixture that MEETS the precondition.
# The distinction is the assertion: without an identity index the error is
# PostgreSQL's own precondition ("cannot execute REPACK (CONCURRENTLY) on
# relation"), raised before the access method is consulted. With one, below, the
# error is ours. Two different failures that a single "it errors" check would
# conflate.
nopk="$(err_of 'REPACK (CONCURRENTLY) rp;')"
check "without an identity index it is refused by PostgreSQL, not by us" \
	"$(case "$nopk" in
		*"not supported"*)          echo "no (ours: $nopk)" ;;
		*"cannot execute REPACK"*)  echo yes ;;
		*)                          echo "no ($nopk)" ;;
	esac)" \
	"yes"

psql_run "CREATE TABLE rp_pk (id int PRIMARY KEY, v text) USING pgcolumnar;
	INSERT INTO rp_pk SELECT g, 'x'||g FROM generate_series(1,$ROWS) g;
	CREATE TABLE rp_pk_heap (id int PRIMARY KEY, v text);
	INSERT INTO rp_pk_heap SELECT g, 'x'||g FROM generate_series(1,$ROWS) g;"
pk_rows="$(q 'SELECT count(*) FROM rp_pk')"
pk_hash="$(q "SELECT md5(string_agg(id::text||':'||v, ',' ORDER BY id)) FROM rp_pk")"

# With the precondition met, heap succeeds. So the concurrent form IS reachable on
# this build, and a columnar failure is not a missing primary key.
check "control: with an identity index, REPACK (CONCURRENTLY) succeeds on heap" \
	"$(psql_run 'REPACK (CONCURRENTLY) rp_pk_heap;' 2>&1 | grep -c 'ERROR' || true)" "0"

# WHO REFUSES CHANGED IN POSTGRESQL 19beta4 (#1337). From 19beta4, core restricts
# REPACK (CONCURRENTLY) to the heap access method (repack.c: "This operation is only
# supported for the "heap" access method.", 0A000), before the access method is
# consulted. Earlier 19 betas reach our refusal instead. Either is a refusal of the
# concurrent form on a columnar table, for a stated reason; anything else -- a
# success, or another error -- is not. The cause is read from the DETAIL, because
# both of core's REPACK refusals share one ERROR line.
c_pk="$(psql_run 'REPACK (CONCURRENTLY) rp_pk;' 2>&1 | grep -oE '(ERROR|DETAIL):.*' | tr '\n' ' ')"
check "and on a columnar table it is refused: by core's heap-only check from 19beta4, else by ours" \
	"$(case "$c_pk" in
		*"REPACK (CONCURRENTLY) is not supported"*)              echo yes ;;
		*'only supported for the "heap" access method'*)         echo yes ;;
		*)                                                       echo "no (${c_pk:-succeeded})" ;;
	esac)" "yes"

# A half-finished concurrent rewrite would be the bad outcome. It does not happen.
check "the columnar table is undamaged after the refused concurrent repack: rows" \
	"$(q 'SELECT count(*) FROM rp_pk')" "$pk_rows"
check "the columnar table is undamaged after the refused concurrent repack: content" \
	"$(q "SELECT md5(string_agg(id::text||':'||v, ',' ORDER BY id)) FROM rp_pk")" "$pk_hash"

# ---- the control: the same command works on heap -----------------------------
check "control: REPACK works on a heap table on this build" \
	"$(psql_run 'REPACK rp_heap;' 2>&1 | grep -c ERROR || true)" "0"

pgc_summary
