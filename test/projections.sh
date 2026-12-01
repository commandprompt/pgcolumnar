#!/usr/bin/env bash
#
# pgColumnar multiple-projections DDL/catalog coverage (gap 26, phase 1).
#
# Phase 1 adds the pgcolumnar.projection catalog and the add_projection /
# drop_projection DDL; no data is written to a projection's storage yet, so this
# suite checks catalog shape and DDL semantics only: base projection recorded
# lazily, column/sort-key resolution and validation, name uniqueness, storage-id
# allocation, and drop. Later phases add differential read/write coverage.
#
# Usage:  test/projections.sh [PG_CONFIG]
#
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail

. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# parallel_copy needs prepared transactions and worker slots for the #2273
# section, set before the cluster starts, as test/parallel_copy.sh sets them and
# as the pytest cluster always has them.
export PGC_EXTRA_CONF=$'max_prepared_transactions=8\nmax_worker_processes=16'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# Run a statement expected to FAIL; PASS the check when it errors out.
expect_fail() {
	local name="$1" sql="$2"
	# pgc_pass/pgc_fail rather than touching PGC_CHECKS: the counters are lib.sh's
	# invariant and pgc_summary reconciles them. This helper counted ten checks
	# per run and recorded no outcome for any of them.
	if psql_run "$sql" >/dev/null 2>&1; then
		pgc_fail "$name" "statement unexpectedly succeeded"
	else
		pgc_pass "$name"
	fi
}

proj_q() { q "SELECT $1 FROM pgcolumnar.projection WHERE storage_id = $SID $2;"; }

echo "-- setup"
psql_run "CREATE TABLE p (a int, b text, c int) USING pgcolumnar;"
psql_run "INSERT INTO p SELECT g, 'r'||g, g*2 FROM generate_series(1,100) g;"
check "table populated" "$(q 'SELECT count(*) FROM p;')" "100"
SID="$(q "SELECT pgcolumnar.get_storage_id('p');")"
check "storage id resolves" "$([ -n "$SID" ] && echo ok)" "ok"

# Base projection is recorded lazily, so before any add there are no rows.
check "no projection rows before first add" "$(proj_q 'count(*)' '')" "0"

echo "-- add_projection records base lazily and the new projection"
psql_run "SELECT pgcolumnar.add_projection('p', 'p1', ARRAY['a','c'], ARRAY['c']);"
check "two rows after first add (base + p1)" "$(proj_q 'count(*)' '')" "2"
check "base id 0 columns are all attrs" "$(proj_q 'columns' 'AND projection_id = 0')" "{1,2,3}"
check "base id 0 sort_key empty"         "$(proj_q 'sort_key' 'AND projection_id = 0')" "{}"
check "base id 0 name"                    "$(proj_q 'name' 'AND projection_id = 0')" "base"
check "base proj_storage_id == base"      "$(proj_q 'proj_storage_id = storage_id' 'AND projection_id = 0')" "t"
check "p1 id is 1"                         "$(proj_q 'projection_id' "AND name = 'p1'")" "1"
check "p1 columns"                         "$(proj_q 'columns' "AND name = 'p1'")" "{1,3}"
check "p1 sort_key"                        "$(proj_q 'sort_key' "AND name = 'p1'")" "{3}"
check "p1 has its own storage id"          "$(proj_q 'proj_storage_id <> storage_id' "AND name = 'p1'")" "t"

echo "-- a second projection with no sort key"
psql_run "SELECT pgcolumnar.add_projection('p', 'p2', ARRAY['b']);"
check "p2 id is 2"        "$(proj_q 'projection_id' "AND name = 'p2'")" "2"
check "p2 columns"        "$(proj_q 'columns' "AND name = 'p2'")" "{2}"
check "p2 sort_key empty" "$(proj_q 'sort_key' "AND name = 'p2'")" "{}"
check "distinct storage ids" \
	"$(q "SELECT count(DISTINCT proj_storage_id) FROM pgcolumnar.projection WHERE storage_id = $SID;")" "3"

echo "-- validation errors"
expect_fail "duplicate name rejected"       "SELECT pgcolumnar.add_projection('p', 'p1', ARRAY['a']);"
expect_fail "unknown column rejected"       "SELECT pgcolumnar.add_projection('p', 'px', ARRAY['zzz']);"
expect_fail "empty columns rejected"        "SELECT pgcolumnar.add_projection('p', 'pe', ARRAY[]::text[]);"
expect_fail "duplicate column rejected"     "SELECT pgcolumnar.add_projection('p', 'pd', ARRAY['a','a']);"
expect_fail "sort key not in columns"       "SELECT pgcolumnar.add_projection('p', 'ps', ARRAY['a'], ARRAY['b']);"
expect_fail "add on heap table rejected"    "CREATE TABLE h (x int); SELECT pgcolumnar.add_projection('h', 'ph', ARRAY['x']);"
expect_fail "drop base rejected"            "SELECT pgcolumnar.drop_projection('p', 'base');"
expect_fail "drop unknown rejected"         "SELECT pgcolumnar.drop_projection('p', 'nope');"

echo "-- drop_projection"
psql_run "SELECT pgcolumnar.drop_projection('p', 'p1');"
check "p1 gone after drop"  "$(proj_q 'count(*)' "AND name = 'p1'")" "0"
check "base + p2 remain"    "$(proj_q 'count(*)' '')" "2"
check "table still readable after DDL" "$(q 'SELECT count(*) FROM p;')" "100"

# add_projection back-fills from existing rows (gap 26 phase 6): p2 was added
# after p already had 100 rows, so its storage is populated with those rows.
check "back-fill: p2 populated from existing rows" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_projection('p', 'p2');")" "100"
check "back-fill: p2 matches base (b column)" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('p','p2')")" \
	"$(pgc_set_hash "SELECT b FROM p")"

# ---------------------------------------------------------------------------
# Phase 2: write fan-out. Projections declared before load are populated by
# INSERT; read_projection reproduces the base's live rows for the projection's
# columns (deletes come from the base delete_vector). Values are rendered by their
# output functions and joined by '|' on both sides for an exact multiset match.
# ---------------------------------------------------------------------------
echo "-- phase 2: write fan-out populates projections"
psql_run "CREATE TABLE fo (a int, b text, c int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.add_projection('fo', 'fp', ARRAY['a','c'], ARRAY['c']);"
psql_run "SELECT pgcolumnar.add_projection('fo', 'fq', ARRAY['b']);"
psql_run "INSERT INTO fo SELECT g, 'r'||g, (g*7)%100 FROM generate_series(1,5000) g;"

check "fp fan-out matches base (a,c)" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('fo','fp')")" \
	"$(pgc_set_hash "SELECT a::text || '|' || c::text FROM fo")"
check "fq fan-out matches base (b)" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('fo','fq')")" \
	"$(pgc_set_hash "SELECT b FROM fo")"
check "fp row count matches base" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_projection('fo','fp');")" \
	"$(q 'SELECT count(*) FROM fo;')"

# Phase 4a: projection chunks carry per-chunk min/max skip metadata, so a sorted
# projection gives tight ranges the planner can use (gap 26). Native projections
# carry the same skip metadata in the zone map (D6e).
fp_sid="(SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = pgcolumnar.get_storage_id('fo') AND name='fp')"
# EVERY zone map, not one (#1339). "-ge 1" held for a projection whose chunks
# carried min/max in one zone map and not in the rest.
fp_minmax="$(q "SELECT count(*) FILTER (WHERE minimum IS NOT NULL) || '/' || count(*) FROM pgcolumnar.zone_map WHERE storage_id = $fp_sid;")"
check "fp chunks carry min/max skip metadata" \
	"$([ "${fp_minmax%/*}" = "${fp_minmax#*/}" ] && [ "${fp_minmax#*/}" -ge 2 ] && echo yes || echo "no ($fp_minmax zone maps carry min/max)")" "yes"

echo "-- phase 2: deletes reflected via the base delete_vector"
psql_run "DELETE FROM fo WHERE a BETWEEN 1000 AND 2000;"
check "fp reflects deletes (a,c)" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('fo','fp')")" \
	"$(pgc_set_hash "SELECT a::text || '|' || c::text FROM fo")"
check "fp count after delete matches base" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_projection('fo','fp');")" \
	"$(q 'SELECT count(*) FROM fo;')"

echo "-- phase 2: multi-stripe fan-out (exceed the stripe row limit)"
psql_run "SELECT pgcolumnar.set_options('fo', stripe_row_limit => 2000);"
psql_run "CREATE TABLE fo2 (a int, c int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('fo2', stripe_row_limit => 2000);"
psql_run "SELECT pgcolumnar.add_projection('fo2', 'fp2', ARRAY['a','c'], ARRAY['c']);"
psql_run "INSERT INTO fo2 SELECT g, (g*13)%1000 FROM generate_series(1,7000) g;"
check "fp2 multi-stripe fan-out matches base" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('fo2','fp2')")" \
	"$(pgc_set_hash "SELECT a::text || '|' || c::text FROM fo2")"
fp2_sid="(SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = pgcolumnar.get_storage_id('fo2') AND name='fp2')"
fp2_stripes="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = $fp2_sid;")"
check "fp2 spans multiple projection row groups" \
	"$([ "$fp2_stripes" -ge 2 ] && echo yes || echo no)" "yes"

echo "-- phase 2: reading the base projection by name is rejected"
expect_fail "read_projection base rejected" "SELECT pgcolumnar.read_projection('fo', 'base');"

# ---------------------------------------------------------------------------
# Phase 3: row-number reconstruction. A projection on a subset of columns is
# read, and the columns it does not store are fetched from the base by the
# projection's stored row number. The reconstructed full rows must match the
# base exactly (this also proves the projection<->base row-number linkage).
# ---------------------------------------------------------------------------
echo "-- phase 3: reconstruct non-covered columns from the base by row number"
psql_run "CREATE TABLE rc (a int, b text, c int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.add_projection('rc', 'rp', ARRAY['a','c'], ARRAY['c']);"
psql_run "INSERT INTO rc SELECT g, 'r'||g, (g*7)%100 FROM generate_series(1,5000) g;"

# rp stores only (a,c); reconstruct must pull b from the base by row number.
check "reconstruct full row matches base" \
	"$(pgc_set_hash "SELECT pgcolumnar.reconstruct_via_projection('rc','rp')")" \
	"$(pgc_set_hash "SELECT a::text || '|' || b || '|' || c::text FROM rc")"

echo "-- phase 3: reconstruction reflects deletes and NULLs"
psql_run "INSERT INTO rc VALUES (99991, NULL, NULL), (99992, 'x', NULL);"
psql_run "DELETE FROM rc WHERE a BETWEEN 2000 AND 3000;"
check "reconstruct matches base after delete + NULLs" \
	"$(pgc_set_hash "SELECT pgcolumnar.reconstruct_via_projection('rc','rp')")" \
	"$(pgc_set_hash "SELECT coalesce(a::text,'\\N') || '|' || coalesce(b,'\\N') || '|' || coalesce(c::text,'\\N') FROM rc")"
check "reconstruct row count matches base" \
	"$(q "SELECT count(*) FROM pgcolumnar.reconstruct_via_projection('rc','rp');")" \
	"$(q 'SELECT count(*) FROM rc;')"

# ---------------------------------------------------------------------------
# Phase 4b: the planner scans a covering projection when its sort key is
# restricted, and the executor returns correct rows from the projection storage
# (deletes filtered by the base delete_vector). pgcolumnar.enable_projection_scan gates
# it; a query referencing a non-covered column falls back to the base.
# ---------------------------------------------------------------------------
echo "-- phase 4b: planner selects a covering projection for a sort-key predicate"
psql_run "CREATE TABLE ps (a int, b text, c int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('ps', stripe_row_limit => 1000, chunk_group_row_limit => 500);"
psql_run "SELECT pgcolumnar.add_projection('ps', 'pc', ARRAY['a','c'], ARRAY['c']);"
psql_run "INSERT INTO ps SELECT g, 'r'||g, (g*7)%1000 FROM generate_series(1,20000) g;"
psql_run "ANALYZE ps;"
psql_run "CREATE TABLE ps_h (a int, b text, c int) USING heap;"
psql_run "INSERT INTO ps_h SELECT g, 'r'||g, (g*7)%1000 FROM generate_series(1,20000) g;"

# The plan checks below need no older transaction running (#2291).
pgc_wait_older_xacts
check "projection chosen for covering + sort-key query" \
	"$(q "EXPLAIN (COSTS OFF) SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200;" | grep -c 'Columnar Projection: pc')" "1"
check "projection-scan results match heap oracle" \
	"$(pgc_set_hash "SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200")" \
	"$(pgc_set_hash "SELECT a, c FROM ps_h WHERE c BETWEEN 100 AND 200")"
check "aggregate over projection scan matches oracle" \
	"$(q "SELECT count(*), sum(a) FROM ps WHERE c BETWEEN 100 AND 200;")" \
	"$(q "SELECT count(*), sum(a) FROM ps_h WHERE c BETWEEN 100 AND 200;")"
# THE EXECUTOR, NOT THE PLANNER (#1339). The first arm reads the name from
# EXPLAIN, which takes it before the executor decides what to open, and the two
# oracle arms pass whichever storage is read. So a scan that EXPLAINs as `pc` and
# reads the base passed all three. Executed, the sorted projection lets the
# reader skip the vectors outside 100..200 and the filter sees only part of the
# table; the base, unsorted on c, sends every row to the filter.
pj_removed="$(q "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200;" |
	grep -m1 'Rows Removed by Filter:' | grep -oE '[0-9.]+$')"
pj_outside="$(q "SELECT count(*) FROM ps_h WHERE NOT (c BETWEEN 100 AND 200);")"
check "executing it reads the projection, so the filter sees fewer rows than the base holds" \
	"$(if pgc_is_number "$pj_removed" && pgc_is_number "$pj_outside"; then
		awk -v r="$pj_removed" -v o="$pj_outside" 'BEGIN { print (r + 0 < o + 0 ? "fewer" : "all " r " of " o) }'
	else echo "unread: [$pj_removed] [$pj_outside]"; fi)" "fewer"

check "GUC off: no projection scan" \
	"$(q "SET pgcolumnar.enable_projection_scan=off; EXPLAIN (COSTS OFF) SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200;" | grep -c 'Columnar Projection')" "0"
check "non-covering query (references b) uses the base" \
	"$(q "EXPLAIN (COSTS OFF) SELECT a, b, c FROM ps WHERE c BETWEEN 100 AND 200;" | grep -c 'Columnar Projection')" "0"

echo "-- phase 4b: projection scan reflects deletes (base delete_vector)"
psql_run "DELETE FROM ps   WHERE a BETWEEN 5000 AND 6000;"
psql_run "DELETE FROM ps_h WHERE a BETWEEN 5000 AND 6000;"
check "projection scan matches oracle after delete" \
	"$(pgc_set_hash "SELECT a, c FROM ps WHERE c BETWEEN 100 AND 200")" \
	"$(pgc_set_hash "SELECT a, c FROM ps_h WHERE c BETWEEN 100 AND 200")"
# WHAT THE UNRESTRICTED QUERY READS (#1339). Named "full-range projection scan", it
# read the base: a projection is considered only when its first sort-key column is
# restricted, and even c BETWEEN 0 AND 999 plans the base because nothing prunes.
# The arm above reads the projection after the delete; this one is named for what
# it reads, with the plan asserted so the name cannot drift from it again.
check "an unrestricted query reads the base, not the projection" \
	"$(q "EXPLAIN (COSTS OFF) SELECT a, c FROM ps;" | grep -c 'Columnar Projection')" "0"
check "an unrestricted base scan matches oracle after delete" \
	"$(pgc_set_hash "SELECT a, c FROM ps")" \
	"$(pgc_set_hash "SELECT a, c FROM ps_h")"

# ---------------------------------------------------------------------------
# Phase 5: pgcolumnar.vacuum compacts the base into fresh storage with new row
# numbers, so it must rebuild every projection aligned to the compacted base.
# After vacuum the projection must still exist, still be chosen by the planner,
# and still match the heap oracle.
# ---------------------------------------------------------------------------
echo "-- phase 5: pgcolumnar.vacuum rebuilds projections aligned to the compacted base"
psql_run "CREATE TABLE pv (a int, b text, c int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('pv', stripe_row_limit => 1000, chunk_group_row_limit => 500);"
psql_run "SELECT pgcolumnar.add_projection('pv', 'pvp', ARRAY['a','c'], ARRAY['c']);"
psql_run "INSERT INTO pv SELECT g, 'r'||g, (g*7)%1000 FROM generate_series(1,20000) g;"
psql_run "ANALYZE pv;"
psql_run "DELETE FROM pv WHERE a BETWEEN 5000 AND 8000;"
psql_run "CREATE TABLE pv_h (a int, b text, c int) USING heap;"
psql_run "INSERT INTO pv_h SELECT g, 'r'||g, (g*7)%1000 FROM generate_series(1,20000) g WHERE g NOT BETWEEN 5000 AND 8000;"

psql_run "SELECT pgcolumnar.vacuum('pv');"
check "projection survives vacuum" \
	"$(q "SELECT count(*) FROM pgcolumnar.projection WHERE storage_id = pgcolumnar.get_storage_id('pv') AND name='pvp';")" "1"
check "read_projection matches base after vacuum" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('pv','pvp')")" \
	"$(pgc_set_hash "SELECT a::text || '|' || c::text FROM pv_h")"
pgc_wait_older_xacts
check "planner still uses projection after vacuum" \
	"$(q "EXPLAIN (COSTS OFF) SELECT a, c FROM pv WHERE c BETWEEN 100 AND 200;" | grep -c 'Columnar Projection: pvp')" "1"
check "projection-scan matches oracle after vacuum" \
	"$(pgc_set_hash "SELECT a, c FROM pv WHERE c BETWEEN 100 AND 200")" \
	"$(pgc_set_hash "SELECT a, c FROM pv_h WHERE c BETWEEN 100 AND 200")"
check "reconstruct (a,b,c) matches base after vacuum" \
	"$(pgc_set_hash "SELECT pgcolumnar.reconstruct_via_projection('pv','pvp')")" \
	"$(pgc_set_hash "SELECT a::text||'|'||b||'|'||c::text FROM pv_h")"

echo "-- phase 5: a second vacuum stays correct (fresh row numbers again)"
psql_run "DELETE FROM pv   WHERE a BETWEEN 100 AND 200;"
psql_run "DELETE FROM pv_h WHERE a BETWEEN 100 AND 200;"
psql_run "SELECT pgcolumnar.vacuum('pv');"
check "projection matches base after second vacuum" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('pv','pvp')")" \
	"$(pgc_set_hash "SELECT a::text || '|' || c::text FROM pv_h")"

# ---------------------------------------------------------------------------
# Phase 6: MVCC. An old REPEATABLE READ snapshot must not see rows committed by
# another session after it, even through a projection scan -- the projection
# stripe list and the base liveness check both use the query snapshot.
# ---------------------------------------------------------------------------
echo "-- phase 6: old snapshot never sees post-snapshot rows via a projection scan"
psql_run "CREATE TABLE pm (a int, c int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.add_projection('pm', 'pmp', ARRAY['a','c'], ARRAY['c']);"
psql_run "INSERT INTO pm SELECT g, g FROM generate_series(1,10000) g;"   # batch 1

# THE PLAN THE ARMS BELOW NAME (#1339). Four of them say "via projection" or
# "projection scan", and nothing asked how this count plans. Planned on the base,
# every one of them passes whatever the projection scan does with the snapshot.
pgc_wait_older_xacts
check "the old-snapshot count is planned as a projection scan" \
	"$(q "SET pgcolumnar.enable_projection_scan = on; EXPLAIN (COSTS OFF) SELECT count(a) FROM pm WHERE c BETWEEN 1 AND 20000;" | grep -c 'Columnar Projection: pmp')" "1"

A_IN="$PGC_WORKDIR/pmA.in"; A_OUT="$PGC_WORKDIR/pmA.out"
mkfifo "$A_IN"; : > "$A_OUT"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -At -f "$A_IN" >> "$A_OUT" 2>&1 &
A_PID=$!
exec 9> "$A_IN"
pa_send() { printf '%s\n' "$*" >&9; }
# The token must carry a count. An ERROR echoes the statement, token included
# ("LINE 1: SELECT 'PMA_' || ..."), so matching the bare token read a failed
# query as an answer and the timeout arms below could not fire on it (#1339).
pa_wait() { local t="$1" i; for i in $(seq 1 200); do grep -qE "${t}[0-9]+" "$A_OUT" && return 0; sleep 0.1; done; return 1; }

# A opens a snapshot that sees batch 1, using a projection scan.
pa_send "SET pgcolumnar.enable_projection_scan = on;"
pa_send "BEGIN ISOLATION LEVEL REPEATABLE READ;"
pa_send "SELECT 'PMA_' || count(a) FROM pm WHERE c BETWEEN 1 AND 20000;"
if pa_wait "PMA_"; then
	snap="$(grep -o 'PMA_[0-9]*' "$A_OUT" | tail -1 | sed 's/PMA_//')"
	check "session A baseline via projection sees batch 1" "$snap" "10000"

	psql_run "INSERT INTO pm SELECT g, g FROM generate_series(10001,20000) g;"  # batch 2 commits

	pa_send "SELECT 'PMB_' || count(a) FROM pm WHERE c BETWEEN 1 AND 20000;"
	if pa_wait "PMB_"; then
		see="$(grep -o 'PMB_[0-9]*' "$A_OUT" | tail -1 | sed 's/PMB_//')"
		check "old snapshot projection scan does not see post-snapshot rows" "$see" "10000"
	else
		check "session A responded post-commit" "timeout" "ok"
	fi
	pa_send "COMMIT;"
else
	check "session A opened snapshot" "timeout" "ok"
fi
pa_send "SELECT 'PMF_' || count(a) FROM pm WHERE c BETWEEN 1 AND 20000;"
pa_wait "PMF_" || true
final="$(grep -o 'PMF_[0-9]*' "$A_OUT" | tail -1 | sed 's/PMF_//')"
check "new snapshot projection scan sees both batches" "$final" "20000"
exec 9>&-
wait "$A_PID" 2>/dev/null || true

# ---- a snapshot older than a projection's storage does not plan it (#2291) ----
#
# The planner reads pgcolumnar.projection with a catalog snapshot, so a
# transaction whose snapshot predates add_projection still found the new
# projection and planned it. The projection's row groups were written by the
# add_projection transaction, which that snapshot cannot see, so the scan
# returned no rows and no error, while the base answered. The same holds for
# every other path that writes a projection's storage anew: rebuild_projections,
# the ALTER TABLE that materializes a declared projection, and the vacuum
# rewrites. The planner now skips a projection whose catalog row's xmin does not
# precede TransactionXmin, as heap does for an index with indcheckxmin.
#
# Each arm compares the answer with projection scans on against the answer with
# them off, in the same snapshot, by count and md5 over the sorted rows. Every
# table also carries an older projection on b, so its base projection row
# predates the snapshot under test and cannot stand in for the new one.
echo "-- a snapshot older than a projection's storage does not plan it (#2291)"
# osn_q TOKEN TABLE -> the answer query, labelled so a session's output can be
# matched to it
osn_q() {
	printf "SELECT '%s=' || count(*) || ':' || coalesce(md5(string_agg(a || '|' || c, ',' ORDER BY a, c)), '-') FROM %s WHERE c BETWEEN 100 AND 200" "$1" "$2"
}
osn_mk() {
	psql_run "CREATE TABLE $1 (a int, b text, c int) USING pgcolumnar;
		SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000, chunk_group_row_limit => 500);
		SELECT pgcolumnar.add_projection('$1', '$1_b', ARRAY['b']);
		INSERT INTO $1 SELECT g, repeat('r', 200) || g, (g * 7) % 1000 FROM generate_series(1, 20000) g;
		ANALYZE $1;" >/dev/null
}
osn_addp() { psql_run "SELECT pgcolumnar.add_projection('$1', 'p', ARRAY['a','c'], ARRAY['c']);" >/dev/null; }
# osn_plan(statement) -> the projection the statement's plan scans, or none.
# osn_probe(t) -> "<projection scans on> / <off>", two answers in one call and so
# in one snapshot. STABLE, so a call runs under its caller's snapshot: inside a
# cursor or a long statement, that snapshot is older than the planning.
# set_config, because a STABLE function may not run SET. osn_gate(g, t) waits on
# advisory lock 2291 at g = 2, then probes.
psql_run "$(cat <<'SQL'
CREATE FUNCTION osn_plan(stmt text) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE l text; r text := 'none';
BEGIN
	FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || stmt LOOP
		IF l ~ 'Columnar Projection: ' THEN r := substring(l from 'Columnar Projection: (\S+)'); END IF;
	END LOOP;
	RETURN r;
END $f$;
CREATE FUNCTION osn_state(stmt text) RETURNS text LANGUAGE plpgsql AS $f$
BEGIN
	EXECUTE stmt;
	RETURN 'ok';
EXCEPTION WHEN OTHERS THEN
	RETURN SQLSTATE;
END $f$;
CREATE FUNCTION osn_probe(t regclass) RETURNS text STABLE LANGUAGE plpgsql AS $f$
DECLARE
	q text := format('SELECT count(*) || '':'' || coalesce(md5(string_agg(a || ''|'' || c, '','' ORDER BY a, c)), ''-'') FROM %s WHERE c BETWEEN 100 AND 200', t);
	r_on text; r_off text;
BEGIN
	PERFORM set_config('pgcolumnar.enable_projection_scan', 'on', true);
	EXECUTE q INTO r_on;
	PERFORM set_config('pgcolumnar.enable_projection_scan', 'off', true);
	EXECUTE q INTO r_off;
	PERFORM set_config('pgcolumnar.enable_projection_scan', 'on', true);
	RETURN r_on || ' / ' || r_off;
END $f$;
CREATE FUNCTION osn_gate(g int, t regclass) RETURNS text STABLE LANGUAGE plpgsql AS $f$
BEGIN
	IF g = 1 THEN RETURN ''; END IF;
	PERFORM pg_advisory_lock(2291);
	PERFORM pg_advisory_unlock(2291);
	RETURN osn_probe(t);
END $f$;
SQL
)" >/dev/null
# osn_open NAME: a psql session fed through a fifo, killed after 120s whatever
# happens, each statement under a 20s statement_timeout
osn_open() {
	mkfifo "$PGC_WORKDIR/osn_$1.in"; : > "$PGC_WORKDIR/osn_$1.out"
	timeout -s KILL 120 env PATH="$PGC_BINDIR:$PATH" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -f "$PGC_WORKDIR/osn_$1.in" >> "$PGC_WORKDIR/osn_$1.out" 2>&1 &
	eval "osn_pid_$1=\$!"
	eval "exec {osn_fd_$1}>\"\$PGC_WORKDIR/osn_$1.in\""
	osn_send "$1" "SET statement_timeout = '20s';"
}
osn_send() { local fd; eval "fd=\$osn_fd_$1"; printf '%s\n' "$2" >&"$fd"; }
osn_close() { local fd; eval "fd=\$osn_fd_$1"; exec {fd}>&-; eval "wait \$osn_pid_$1" 2>/dev/null; }
# osn_ask NAME TOKEN SQL -> the value SQL printed as TOKEN=value, waiting up to
# 20s; "no answer (TOKEN)" otherwise, so two failures never compare equal.
# Anchored at the line start: an ERROR echoes the statement, token included.
osn_ask() {
	osn_send "$1" "$3;"
	osn_wait "$1" "$2"
}
# osn_wait NAME TOKEN -> as osn_ask, for a statement already sent
osn_wait() {
	local i
	for i in $(seq 1 400); do
		if grep -q "^$2=" "$PGC_WORKDIR/osn_$1.out"; then
			sed -n "s/^$2=//p" "$PGC_WORKDIR/osn_$1.out" | tail -1
			return
		fi
		sleep 0.05
	done
	echo "no answer ($2)"
}
# osn_answers NAME TABLE PFX -> "plan|on|off" from an open transaction in NAME
osn_answers() {
	local plan on off
	plan="$(osn_ask "$1" "${3}PLAN" "SELECT '${3}PLAN=' || osn_plan(\$\$$(osn_q X "$2")\$\$)")"
	on="$(osn_ask "$1" "${3}ON" "$(osn_q "${3}ON" "$2")")"
	osn_send "$1" "SET LOCAL pgcolumnar.enable_projection_scan = off;"
	off="$(osn_ask "$1" "${3}OFF" "$(osn_q "${3}OFF" "$2")")"
	osn_send "$1" "SET LOCAL pgcolumnar.enable_projection_scan = on;"
	printf '%s|%s|%s\n' "$plan" "$on" "$off"
}
osn_fresh() {
	pgc_wait_older_xacts
	printf '%s|%s\n' "$(q "SELECT osn_plan(\$\$$(osn_q X "$1")\$\$)")" \
		"$(q "$(osn_q F "$1")" | sed 's/^F=//')"
}

# REPEATABLE READ, the issue's shape. The prepared statement is planned while
# the projection is skipped; after COMMIT the next transaction must replan it
# rather than keep the plan without the projection.
osn_mk osn_rr
osn_open rr
osn_send rr "BEGIN ISOLATION LEVEL REPEATABLE READ;"
osn_rr_base="$(osn_ask rr RRBASE "$(osn_q RRBASE osn_rr)")"
osn_addp osn_rr
IFS='|' read -r osn_rr_plan osn_rr_on osn_rr_off <<<"$(osn_answers rr osn_rr RR)"
osn_send rr "PREPARE osn_prep AS $(osn_q X osn_rr);"
osn_rr_prep_in="$(osn_ask rr RRPREPIN "SELECT 'RRPREPIN=' || osn_plan('EXECUTE osn_prep')")"
osn_send rr "COMMIT;"
pgc_wait_older_xacts
osn_rr_prep_after="$(osn_ask rr RRPREPAFTER "SELECT 'RRPREPAFTER=' || osn_plan('EXECUTE osn_prep')")"
osn_close rr
IFS='|' read -r osn_rr_fplan osn_rr_fon <<<"$(osn_fresh osn_rr)"
check "#2291 premise: with projection scans off, a REPEATABLE READ snapshot taken before add_projection gives the 2020 rows it gave before" \
	"${osn_rr_base%%:*}|$osn_rr_off" "2020|$osn_rr_base"
check "a REPEATABLE READ snapshot older than add_projection does not plan the new projection (#2291)" \
	"$osn_rr_plan" "none"
check "a REPEATABLE READ snapshot older than add_projection answers as with projection scans off (#2291)" \
	"$osn_rr_on" "$osn_rr_off"
check "control: a session that starts after add_projection plans Columnar Projection: p (#2291)" \
	"$osn_rr_fplan" "p"
check "control: and its projection scan answers as the old snapshot did with projection scans off (#2291)" \
	"$osn_rr_fon" "$osn_rr_off"
check "a statement prepared in that old snapshot is planned without the projection (#2291)" \
	"$osn_rr_prep_in" "none"
check "a plan made while the projection was skipped is replanned in the next transaction (#2291)" \
	"$osn_rr_prep_after" "p"

# A cursor declared before add_projection whose query plans the table only at
# FETCH: osn_probe runs under the cursor's snapshot and plans its query then.
osn_mk osn_cur
osn_open cur
osn_send cur "BEGIN;"
osn_send cur "DECLARE osn_c CURSOR FOR SELECT 'CUR=' || osn_probe('osn_cur');"
osn_addp osn_cur
osn_cur_got="$(osn_ask cur CUR "FETCH ALL FROM osn_c")"
osn_send cur "COMMIT;"
osn_close cur
check "#2291 premise: with projection scans off, a cursor declared before add_projection sees 2020 rows at FETCH" \
	"$(sed 's/.* \/ \([0-9]*\):.*/\1/' <<<"$osn_cur_got")" "2020"
check "a cursor declared before add_projection, planning the table at FETCH, answers as with projection scans off (#2291)" \
	"${osn_cur_got%% / *}" "${osn_cur_got##* / }"

# A long-running statement: its snapshot is taken at the start, and it plans the
# table at its second row, after add_projection has committed. The advisory
# lock holds it at that row until then.
osn_mk osn_long
osn_open hold
osn_send hold "SELECT pg_advisory_lock(2291);"
osn_hold_got="$(osn_ask hold HOLD "SELECT 'HOLD=' || count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2291 AND granted AND pid = pg_backend_pid()")"
osn_open long
osn_send long "SELECT 'LONG=' || string_agg(osn_gate(g, 'osn_long'), '') FROM generate_series(1, 2) g;"
osn_long_wait="no"
for _i in $(seq 1 200); do
	[ "$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2291 AND NOT granted")" = 1 ] \
		&& { osn_long_wait="yes"; break; }
	sleep 0.05
done
osn_addp osn_long
osn_send hold "SELECT pg_advisory_unlock(2291);"
osn_long_got="$(osn_wait long LONG)"
osn_close long
osn_close hold
check "#2291 premise: the long statement waited at its gate while add_projection ran, and with projection scans off sees 2020 rows" \
	"$osn_hold_got|$osn_long_wait|$(sed 's/.* \/ \([0-9]*\):.*/\1/' <<<"$osn_long_got")" "1|yes|2020"
check "a statement that started before add_projection, planning the table after it, answers as with projection scans off (#2291)" \
	"${osn_long_got%% / *}" "${osn_long_got##* / }"

# The boundary: a snapshot taken while add_projection's transaction was still
# open, so its xmin IS that transaction's xid. Equal is not visible.
osn_mk osn_bnd
osn_open bndw
osn_send bndw "BEGIN;"
osn_send bndw "SELECT pgcolumnar.add_projection('osn_bnd', 'p', ARRAY['a','c'], ARRAY['c']);"
osn_bnd_xid="$(osn_ask bndw XID "SELECT 'XID=' || pg_current_xact_id()")"
# Every transaction older than add_projection's must be gone before the snapshot,
# or it, not add_projection, is the snapshot's xmin.
case "$osn_bnd_xid" in ''|*[!0-9]*) ;; *) pgc_wait_older_xacts "$((osn_bnd_xid % 4294967296))" ;; esac
osn_open bnd
osn_send bnd "BEGIN ISOLATION LEVEL REPEATABLE READ;"
osn_bnd_xmin="$(osn_ask bnd XMIN "SELECT 'XMIN=' || pg_snapshot_xmin(pg_current_snapshot())")"
osn_send bndw "COMMIT;"
osn_bnd_done="$(osn_ask bndw BNDDONE "SELECT 'BNDDONE=' || count(*) FROM pgcolumnar.projection WHERE name = 'p' AND storage_id = pgcolumnar.get_storage_id('osn_bnd')")"
IFS='|' read -r osn_bnd_plan osn_bnd_on osn_bnd_off <<<"$(osn_answers bnd osn_bnd BND)"
osn_send bnd "COMMIT;"
osn_close bnd
osn_close bndw
check "#2291 premise: the snapshot's xmin is add_projection's own xid, and with projection scans off it sees 2020 rows" \
	"$osn_bnd_xmin|$osn_bnd_done|${osn_bnd_off%%:*}" "$osn_bnd_xid|1|2020"
check "a snapshot whose xmin is add_projection's own xid answers as with projection scans off (#2291)" \
	"$osn_bnd_on" "$osn_bnd_off"

# A plan cached by a newer statement, run under an older snapshot in the same
# transaction. osn_cached's query is static SQL, so plpgsql keeps its plan. The
# cursor is declared first; the SELECT after add_projection plans and caches;
# the FETCH then runs that cached plan under the cursor's older snapshot. This is
# why the test is against TransactionXmin and not the current snapshot.
osn_mk osn_cache
psql_run "$(cat <<'SQL'
CREATE FUNCTION osn_cached() RETURNS text STABLE LANGUAGE plpgsql AS $f$
BEGIN
	RETURN (SELECT count(*) || ':' || coalesce(md5(string_agg(a || '|' || c, ',' ORDER BY a, c)), '-')
	          FROM osn_cache WHERE c BETWEEN 100 AND 200);
END $f$;
SQL
)" >/dev/null
osn_open cache
osn_send cache "BEGIN;"
osn_send cache "DECLARE osn_cc CURSOR FOR SELECT 'CC=' || osn_cached();"
osn_addp osn_cache
osn_cache_new="$(osn_ask cache NEW "SELECT 'NEW=' || osn_cached()")"
osn_cache_old="$(osn_ask cache CC "FETCH ALL FROM osn_cc")"
osn_send cache "COMMIT;"
osn_close cache
check "#2291 premise: a statement after add_projection, in the cursor's transaction, sees 2020 rows" \
	"${osn_cache_new%%:*}" "2020"
check "a plan cached by a newer statement does not read the projection under an older cursor's snapshot (#2291)" \
	"$osn_cache_old" "$osn_cache_new"

# The transaction that adds the projection. Its later statements see the
# projection's storage, so they plan it (#2273 measured that such a scan answers
# as the base does). A cursor it declared before add_projection does not see that
# storage, so when the cursor plans the table at FETCH it must plan the base.
osn_mk osn_own
osn_open own
osn_send own "BEGIN;"
osn_send own "DECLARE osn_oc CURSOR FOR SELECT 'OWNCUR=' || osn_probe('osn_own');"
osn_send own "SELECT pgcolumnar.add_projection('osn_own', 'p', ARRAY['a','c'], ARRAY['c']);"
osn_own_plan="$(osn_ask own OWNPLAN "SELECT 'OWNPLAN=' || osn_plan(\$\$$(osn_q X osn_own)\$\$)")"
osn_own_cur="$(osn_ask own OWNCUR "FETCH ALL FROM osn_oc")"
osn_send own "COMMIT;"
osn_close own
check "the transaction that added a projection plans it in its next statement (#2291)" \
	"$osn_own_plan" "p"
check "#2291 premise: with projection scans off, a cursor declared before add_projection in the same transaction sees 2020 rows at FETCH" \
	"$(sed 's/.* \/ \([0-9]*\):.*/\1/' <<<"$osn_own_cur")" "2020"
check "a cursor declared before add_projection in the same transaction, planning the table at FETCH, answers as with projection scans off (#2291)" \
	"${osn_own_cur%% / *}" "${osn_own_cur##* / }"

# rebuild_projections materializes a declaration that has no storage.
osn_mk osn_reb
psql_run "INSERT INTO pgcolumnar.projection_declaration VALUES ('osn_reb'::regclass, 'p', ARRAY['a','c'], ARRAY['c']);" >/dev/null
osn_open reb
osn_send reb "BEGIN ISOLATION LEVEL REPEATABLE READ;"
osn_reb_base="$(osn_ask reb REBBASE "$(osn_q REBBASE osn_reb)")"
psql_run "SELECT pgcolumnar.rebuild_projections('osn_reb');" >/dev/null
IFS='|' read -r osn_reb_plan osn_reb_on osn_reb_off <<<"$(osn_answers reb osn_reb REB)"
osn_send reb "COMMIT;"
osn_close reb
check "#2291 premise: with projection scans off, a REPEATABLE READ snapshot taken before rebuild_projections gives the 2020 rows it gave before" \
	"${osn_reb_base%%:*}|$osn_reb_off" "2020|$osn_reb_base"
check "control: after rebuild_projections a new session plans Columnar Projection: p (#2291)" \
	"$(osn_fresh osn_reb | cut -d'|' -f1)" "p"
check "a REPEATABLE READ snapshot older than rebuild_projections answers as with projection scans off (#2291)" \
	"$osn_reb_on" "$osn_reb_off"

# A metadata-only ALTER TABLE on a table whose declared projection has no
# storage materializes it (PgColumnarRerecordProjectionsAfterRewrite).
osn_mk osn_alt
psql_run "INSERT INTO pgcolumnar.projection_declaration VALUES ('osn_alt'::regclass, 'p', ARRAY['a','c'], ARRAY['c']);" >/dev/null
osn_open alt
osn_send alt "BEGIN ISOLATION LEVEL REPEATABLE READ;"
osn_alt_base="$(osn_ask alt ALTBASE "$(osn_q ALTBASE osn_alt)")"
psql_run "ALTER TABLE osn_alt ALTER COLUMN a SET STATISTICS 200;" >/dev/null
IFS='|' read -r osn_alt_plan osn_alt_on osn_alt_off <<<"$(osn_answers alt osn_alt ALT)"
osn_send alt "COMMIT;"
osn_close alt
check "#2291 premise: with projection scans off, a REPEATABLE READ snapshot taken before the ALTER TABLE gives the 2020 rows it gave before" \
	"${osn_alt_base%%:*}|$osn_alt_off" "2020|$osn_alt_base"
check "control: after the ALTER TABLE a new session plans Columnar Projection: p (#2291)" \
	"$(osn_fresh osn_alt | cut -d'|' -f1)" "p"
check "a REPEATABLE READ snapshot older than an ALTER TABLE that materialized a declared projection answers as with projection scans off (#2291)" \
	"$osn_alt_on" "$osn_alt_off"

# pgcolumnar.vacuum rewrites the base and every projection under new storage
# ids. It takes ACCESS EXCLUSIVE, so the old snapshot is taken without touching
# the table. The base rewrite is not visible to that snapshot either, so since
# #2298 a read of the table from it is refused with 40001 rather than answered
# with no rows, with projection scans on or off. The planner arm is #2291's; the
# refusal is #2298's (test/rewrite_snapshot.sh covers its other paths).
osn_mk osn_vac
osn_addp osn_vac
psql_run "DELETE FROM osn_vac WHERE a <= 3000;" >/dev/null
osn_open vac
osn_send vac "BEGIN ISOLATION LEVEL REPEATABLE READ;"
osn_vac_snap="$(osn_ask vac VACSNAP "SELECT 'VACSNAP=' || 1")"
psql_run "SELECT pgcolumnar.vacuum('osn_vac');" >/dev/null
osn_vac_plan="$(osn_ask vac VACPLAN "SELECT 'VACPLAN=' || osn_plan(\$\$$(osn_q X osn_vac)\$\$)")"
osn_vac_on="$(osn_ask vac VACON "SELECT 'VACON=' || osn_state(\$\$$(osn_q X osn_vac)\$\$)")"
osn_send vac "SET LOCAL pgcolumnar.enable_projection_scan = off;"
osn_vac_off="$(osn_ask vac VACOFF "SELECT 'VACOFF=' || osn_state(\$\$$(osn_q X osn_vac)\$\$)")"
osn_send vac "SET LOCAL pgcolumnar.enable_projection_scan = on;"
osn_send vac "COMMIT;"
osn_close vac
check "#2291 premise: the old snapshot was open before pgcolumnar.vacuum" \
	"$osn_vac_snap" "1"
check "control: after pgcolumnar.vacuum a new session plans Columnar Projection: p (#2291)" \
	"$(osn_fresh osn_vac | cut -d'|' -f1)" "p"
check "a snapshot older than pgcolumnar.vacuum does not plan the projection the vacuum rewrote (#2291)" \
	"$osn_vac_plan" "none"
check "a snapshot older than pgcolumnar.vacuum is refused with 40001, with projection scans on and off (#2291, #2298)" \
	"$osn_vac_on|$osn_vac_off" "40001|40001"

# --- DROP TABLE must not orphan a declaration (#304) -------------------------
#
# pgcolumnar.projection_declaration is keyed by regclass and dumped, so a row
# left behind by a dropped table holds a regclass that no longer resolves. That
# is not confined to the dropped table: rebuild_projections() resolves pd.rel for
# every declaration, and resolving a dropped relation raises, so one orphan used
# to abort the rebuild for every other table in the database.

psql_run "DROP TABLE IF EXISTS od1; DROP TABLE IF EXISTS od2;" >/dev/null 2>&1
for t in od1 od2; do
	psql_run "CREATE TABLE $t (id int, v text) USING pgcolumnar;
		INSERT INTO $t SELECT g, md5(g::text) FROM generate_series(1,500) g;
		SELECT pgcolumnar.add_projection('$t','${t}_p',ARRAY['id','v'],ARRAY['id']);" >/dev/null 2>&1
done
decl="SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel::text IN ('od1','od2')"
check "two declared projections to start" "$(q "$decl;")" "2"

psql_run "DROP TABLE od1;" >/dev/null 2>&1
check "DROP TABLE removes its declaration (#304)" "$(q "$decl;")" "1"
check "and leaves the other table's declaration alone" \
	"$(q "SELECT name FROM pgcolumnar.projection_declaration WHERE rel::text = 'od2';")" "od2_p"
check "so a rebuild still works for the rest of the database" \
	"$(q 'SELECT pgcolumnar.rebuild_projections();')" "0"

# A database created by the build that shipped without the drop hook already
# holds orphans, so the rebuild repairs them rather than aborting on them.
psql_run "INSERT INTO pgcolumnar.projection_declaration
	VALUES (2147483647::oid::regclass, 'ghost', ARRAY['id'], ARRAY['id']);" >/dev/null 2>&1
check "an orphan left by an older build is present" \
	"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE name = 'ghost';")" "1"
check "the rebuild does not abort on it" \
	"$(q 'SELECT pgcolumnar.rebuild_projections();')" "0"
check "and it removed the orphan" \
	"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE name = 'ghost';")" "0"
psql_run "DROP TABLE IF EXISTS od2;" >/dev/null 2>&1

# ---------------------------------------------------------------------------
# A projection created mid-transaction must receive the writes that follow it
# (#875).
#
# PgColumnarProjectionFanoutRow builds the write state's projection-writer list
# on first use and latches it -- INCLUDING when the list comes back empty. So a
# write before add_projection() latches an empty list, add_projection() then
# back-fills the rows that already existed, and every later write in that
# transaction skips the projection with no error. The rows are in the base table
# and absent from the projection, and a covering projection scan answers as if
# they were never inserted.
#
# The leading write is the whole trigger, so the control is the same transaction
# without it: that path already worked, and an arm that only ran the broken
# shape could not tell a fix from a change that broke both.
# ---------------------------------------------------------------------------
echo "-- a projection added mid-transaction receives later writes (#875)"

# This suite had no SQLSTATE helper; same form as test/export_sink.sh's. Assert
# the code, not the message: "does not exist" is also what a typo in the table
# name produces.
proj_sqlstate() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF | sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\).*/\1/p' | head -1
\\set VERBOSITY sqlstate
$1;
SQLEOF
}

psql_run "CREATE TABLE nt (a int, c int) USING pgcolumnar;
	  INSERT INTO nt SELECT g, g FROM generate_series(1, 100) g;"
psql_run "BEGIN;
	  INSERT INTO nt SELECT g, g FROM generate_series(101, 105) g;
	  SELECT pgcolumnar.add_projection('nt', 'np', ARRAY['a','c'], ARRAY['c']);
	  INSERT INTO nt SELECT g, g FROM generate_series(200, 210) g;
	  COMMIT;"

check "premise: the base table holds every committed row" \
	"$(q "SELECT count(*) FROM nt;")" "116"
check "a projection added after a write in the same transaction gets the later rows" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_projection('nt','np');")" "116"

# Not just the count. A count alone is satisfied by a projection holding 116 of
# the WRONG rows, so compare the sets: read_projection renders its columns
# joined by '|', which is the idiom the phase-2 arms above use.
check "and they are the right rows, not merely the right number" \
	"$(pgc_set_hash "SELECT pgcolumnar.read_projection('nt','np')")" \
	"$(pgc_set_hash "SELECT a::text||'|'||c::text FROM nt")"

# The control: the same transaction with no leading write. This path was already
# correct, and it must stay correct.
psql_run "CREATE TABLE ct (a int, c int) USING pgcolumnar;
	  INSERT INTO ct SELECT g, g FROM generate_series(1, 100) g;"
psql_run "BEGIN;
	  SELECT pgcolumnar.add_projection('ct', 'cp', ARRAY['a','c'], ARRAY['c']);
	  INSERT INTO ct SELECT g, g FROM generate_series(200, 210) g;
	  COMMIT;"
check "control: with no write before add_projection the projection was always right" \
	"$(q "SELECT count(*) FROM pgcolumnar.read_projection('ct','cp');")" "111"

# The same latch in the other direction: a projection dropped mid-transaction
# must stop receiving writes. Same cache, opposite sign.
psql_run "CREATE TABLE dt (a int, c int) USING pgcolumnar;
	  SELECT pgcolumnar.add_projection('dt', 'dp', ARRAY['a','c'], ARRAY['c']);
	  INSERT INTO dt SELECT g, g FROM generate_series(1, 50) g;"
psql_run "BEGIN;
	  INSERT INTO dt SELECT g, g FROM generate_series(51, 55) g;
	  SELECT pgcolumnar.drop_projection('dt', 'dp');
	  INSERT INTO dt SELECT g, g FROM generate_series(200, 210) g;
	  COMMIT;"
check "the drop really removed the projection" \
	"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE name = 'dp';")" "0"
check "and the base table still took every row" \
	"$(q "SELECT count(*) FROM dt;")" "66"
# The arm: reading a dropped projection must fail as undefined, not return rows
# written to a writer the cache was still holding.
check "a projection dropped mid-transaction is gone, not still being written" \
	"$(proj_sqlstate "SELECT pgcolumnar.read_projection('dt','dp')")" "42704"

# The arm above only proves the DECLARATION went. The writes are the other half:
# a writer cached before the drop keeps taking rows, which land in a projection
# storage whose catalog rows are already deleted and commit as an orphan. Count
# row-group storage ids that no projection row names.
#
# Do NOT also exclude ids present in pgcolumnar.storage: a projection's storage
# is registered there too, so that filter hides exactly the row this arm is for.
# It cost me a "cannot reproduce" before the control below showed otherwise.
# Scoped to ONE relation. A database-wide count is not independent: the first
# arm's orphan is still there when the control runs, so the control would fail
# for the previous arm's reason and read as if it had caught its own.
proj_orphans() {
	q "SELECT count(*) FROM (SELECT DISTINCT rg.storage_id
	                         FROM pgcolumnar.row_group rg
	                         JOIN pgcolumnar.storage s ON s.storage_id = rg.storage_id
	                         WHERE s.relation_oid = '$1'::regclass) x
	   WHERE NOT EXISTS (SELECT 1 FROM pgcolumnar.projection p
	                     WHERE p.proj_storage_id = x.storage_id);"
}
check "a mid-transaction drop leaves no orphan projection storage" \
	"$(proj_orphans dt)" "0"

# The control that pins it to the CACHE rather than to drop_projection's own
# cleanup: the same drop with the transaction to itself was always 0.
psql_run "CREATE TABLE dt2 (a int, c int) USING pgcolumnar;
	  SELECT pgcolumnar.add_projection('dt2', 'dp2', ARRAY['a','c'], ARRAY['c']);
	  INSERT INTO dt2 SELECT g, g FROM generate_series(1, 50) g;"
psql_run "SELECT pgcolumnar.drop_projection('dt2', 'dp2');"
psql_run "INSERT INTO dt2 SELECT g, g FROM generate_series(200, 300) g;"
check "control: a drop in its own transaction never left one" \
	"$(proj_orphans dt2)" "0"

# ---- projection DDL holds its lock to transaction end (#2215) ----------------
#
# add_projection opened the table with SHARE and released it at the end of the
# function, before its transaction committed. A writer in another session then
# went ahead at once, could not see the uncommitted projection, and its rows never
# reached it: once add_projection committed, a projection scan answered without
# them. drop_projection took SHARE UPDATE EXCLUSIVE, which no writer waits for, so
# a writer during an open drop still saw the projection and wrote row groups into
# the storage being dropped, which nothing named after the drop committed. A
# metadata-only ALTER TABLE that materializes a declared projection
# (PgColumnarRerecordProjectionsAfterRewrite) released its SHARE the same way.
# Each now keeps its lock until its transaction ends.
#
# Each case holds the DDL's transaction open in a background session until this
# script releases it, and runs the other session's statement with a 1s
# lock_timeout: 55P03 means it waited on a lock, "ok" means it went ahead. The
# holder waits for its release row under a 30s statement_timeout, and every psql
# under a 60s kill, so nothing here can hang the suite.
psql_run "CREATE TABLE pjl_go (name text);" >/dev/null
# pjl_mk NAME -> a table of ids 1..1000, stored out of id order (389 is prime to
# 1000, so g*389 mod 1000 visits each residue once), so a projection sorted on id
# is what plans for an id range
pjl_mk() {
	psql_run "CREATE TABLE $1 (id int, txt text) USING pgcolumnar;
		SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000, chunk_group_row_limit => 500);
		INSERT INTO $1 SELECT (g * 389) % 1000 + 1, 'r'||g FROM generate_series(0, 999) g;" >/dev/null
}
pjl_psql() { timeout -s KILL 60 env PATH="$PGC_BINDIR:$PATH" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qtA "$@"; }
# pjl_hold NAME SQL: run SQL in an open transaction in the background, as
# application_name pjl_NAME, until pjl_release NAME
pjl_hold() {
	pjl_psql -c "SET application_name = 'pjl_$1'" -c "SET statement_timeout = '30s'" -c "BEGIN" -c "$2" \
		-c "DO \$\$ BEGIN WHILE NOT EXISTS (SELECT 1 FROM pjl_go WHERE name = '$1') LOOP PERFORM pg_sleep(0.05); END LOOP; END \$\$" \
		-c "COMMIT" >"$PGC_WORKDIR/pjl_$1.out" 2>&1 &
	eval "pjl_pid_$1=$!"
}
# pjl_open NAME -> "yes" once pjl_NAME is in its open transaction, past the DDL
# (it has an xid and runs the release poll), polled for up to 10s, else "no".
# Deliberately not the lock it holds: that is what the arms measure, and a
# premise that read it would go red with them.
pjl_open() {
	local i
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'pjl_$1'
		         AND backend_xid IS NOT NULL AND query LIKE 'DO %'")" = 1 ] && { echo yes; return; }
		sleep 0.05
	done
	echo no
}
pjl_release() { psql_run "INSERT INTO pjl_go VALUES ('$1');" >/dev/null; eval "wait \$pjl_pid_$1"; }
# pjl_try SQL -> the SQLSTATE SQL failed with under a 1s lock_timeout, or "ok N"
# with its last output line
pjl_try() {
	local out
	out="$(pjl_psql -v ON_ERROR_STOP=1 -c "SET lock_timeout = '1s'" -c '\set VERBOSITY verbose' -c "$1" 2>&1)"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*$/\1/p' <<<"$out" | head -1
	else
		echo "ok $(tail -1 <<<"$out")"
	fi
}
# pjl_answers TABLE -> "table N|projection N|plan P|on N|off N" for ids 951..1100,
# which spans the stored-out-of-order rows, so the projection plans for it
pjl_answers() {
	psql_run "ANALYZE $1;" >/dev/null
	pgc_wait_older_xacts
	local qy="SELECT count(*) FROM $1 WHERE id BETWEEN 951 AND 1100"
	printf 'table %s|projection %s|plan %s|on %s|off %s\n' "$(q "SELECT count(*) FROM $1")" \
		"$(q "SELECT count(*) FROM pgcolumnar.read_projection('$1', 'p')")" \
		"$(q "SET pgcolumnar.enable_projection_scan = on; EXPLAIN (COSTS OFF) $qy" | grep -c 'Columnar Projection: p$')" \
		"$(q "SET pgcolumnar.enable_projection_scan = on; $qy" | tail -1)" \
		"$(q "SET pgcolumnar.enable_projection_scan = off; $qy" | tail -1)"
}
PJL_INS="INSERT INTO %s SELECT g, 'n'||g FROM generate_series(1001, 1100) g"

# add_projection open; another session SELECTs, then INSERTs; then, after the
# commit, the same INSERT again. Before the fix the first INSERT went in and missed the
# projection, so the table held 1200 rows and the projection 1100.
pjl_mk pjl_a
pjl_hold a "SELECT pgcolumnar.add_projection('pjl_a', 'p', columns => ARRAY['id'], sort_key => ARRAY['id'])"
pjl_a_open="$(pjl_open a)"
pjl_a_sel="$(pjl_try "SELECT count(*) FROM pjl_a")"
pjl_a_ins="$(pjl_try "$(printf "$PJL_INS" pjl_a)")"
pjl_a_open="$pjl_a_open $(pjl_open a)"
pjl_release a
psql_run "$(printf "$PJL_INS" pjl_a);" >/dev/null
# drop_projection open; another session INSERTs. Before the fix it went in, into
# the projection's storage, which the drop then left behind.
pjl_mk pjl_d
psql_run "SELECT pgcolumnar.add_projection('pjl_d', 'p', columns => ARRAY['id'], sort_key => ARRAY['id']);" >/dev/null
pjl_d_ps="$(q "SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = pgcolumnar.get_storage_id('pjl_d') AND name = 'p'")"
pjl_hold d "SELECT pgcolumnar.drop_projection('pjl_d', 'p')"
pjl_d_open="$(pjl_open d)"
pjl_d_ins="$(pjl_try "$(printf "$PJL_INS" pjl_d)")"
pjl_d_open="$pjl_d_open $(pjl_open d)"
pjl_release d
# A metadata-only ALTER TABLE (SET STATISTICS takes SHARE UPDATE EXCLUSIVE, which
# a writer does not wait for) on a table whose declared projection has no storage
# materializes it under SHARE; another session INSERTs.
pjl_mk pjl_r
psql_run "INSERT INTO pgcolumnar.projection_declaration VALUES ('pjl_r'::regclass, 'p', ARRAY['id'], ARRAY['id']);" >/dev/null
pjl_hold r "ALTER TABLE pjl_r ALTER COLUMN id SET STATISTICS 200"
pjl_r_open="$(pjl_open r)"
pjl_r_ins="$(pjl_try "$(printf "$PJL_INS" pjl_r)")"
pjl_r_open="$pjl_r_open $(pjl_open r)"
pjl_release r
psql_run "$(printf "$PJL_INS" pjl_r);" >/dev/null
# The other direction, which was already right: a writer's open transaction makes
# add_projection wait.
pjl_mk pjl_w
pjl_hold w "$(printf "$PJL_INS" pjl_w)"
pjl_w_open="$(pjl_open w)"
pjl_w_add="$(pjl_try "SELECT pgcolumnar.add_projection('pjl_w', 'p', columns => ARRAY['id'], sort_key => ARRAY['id'])")"
pjl_w_open="$pjl_w_open $(pjl_open w)"
pjl_release w

check "#2215 premise: add_projection's session had its transaction open before and after the other session's statements" \
	"$pjl_a_open" "yes yes"
check "a SELECT from another session still runs while add_projection's transaction is open (#2215)" \
	"$pjl_a_sel" "ok 1000"
check "an INSERT from another session waits for add_projection's transaction to end, not written past the uncommitted projection (#2215)" \
	"$pjl_a_ins" "55P03"
check "after add_projection commits, the projection holds every row and answers as the table does with projection scans on and off (#2215)" \
	"$(pjl_answers pjl_a)" "table 1100|projection 1100|plan 1|on 150|off 150"
check "#2215 premise: drop_projection's session had its transaction open before and after the other session's INSERT" \
	"$pjl_d_open" "yes yes"
check "an INSERT from another session waits for drop_projection's transaction to end, not written into the storage being dropped (#2215)" \
	"$pjl_d_ins" "55P03"
check "after drop_projection commits, no row group is left in the dropped projection's storage (#2215)" \
	"$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ${pjl_d_ps:-0}") row groups, $(q "SELECT count(*) FROM pjl_d") rows" \
	"0 row groups, 1000 rows"
check "#2215 premise: the ALTER TABLE's session had its transaction open before and after the other session's INSERT" \
	"$pjl_r_open" "yes yes"
check "an INSERT from another session waits for an ALTER TABLE that materialized a declared projection, until its transaction ends (#2215)" \
	"$pjl_r_ins" "55P03"
check "after that ALTER TABLE commits, the projection holds every row and answers as the table does with projection scans on and off (#2215)" \
	"$(pjl_answers pjl_r)" "table 1100|projection 1100|plan 1|on 150|off 150"
check "#2215 premise: the writer's session had its transaction open before and after add_projection" \
	"$pjl_w_open" "yes yes"
check "add_projection waits for a writer's open transaction in another session (#2215)" \
	"$pjl_w_add" "55P03"

# ---- add_projection's back-fill sees the write it waited for (#2273) --------
#
# add_projection waits for its SHARE lock when another session's write is open.
# The back-fill read the table with the statement's snapshot, taken before that
# wait, so it missed every row the write committed while add_projection waited:
# the projection held fewer rows than the table, and a projection scan answered
# without them. Each case holds a write (session A) open, starts add_projection
# (session B), waits until B is waiting on a lock, then ends A.
#
# B's snapshot must predate A's end, or the case tests nothing. At READ
# COMMITTED B counts the table in the same statement as add_projection, so the
# count is read with that statement's snapshot. At REPEATABLE READ B counts it
# before add_projection, which fixes the transaction's snapshot. The premise
# wants 1000, the rows from before A, in every case.
#
# parallel_copy's loaders commit inside the call, before A's statement ends. So
# for parallel_copy the gate is a CHECK constraint whose function holds the
# loader that reaches id 1500 until this script releases it.
#
# At REPEATABLE READ, B's transaction also answers the query itself after
# add_projection: the projection scan must agree with the plain scan as B's
# snapshot sees the table, including for the rows A deleted (UPDATE, DELETE).
BFW_F="$PGC_WORKDIR/bfw.txt"
seq 1001 2000 | awk '{ print $1 "\t" $1 % 10 }' >"$BFW_F"
chmod 644 "$BFW_F"
psql_run "CREATE TABLE bfw_go (name text);
	CREATE FUNCTION bfw_gate(t text, id int) RETURNS bool LANGUAGE plpgsql AS \$\$
	BEGIN
		IF id = 1500 THEN
			WHILE NOT EXISTS (SELECT 1 FROM public.bfw_go WHERE name = t) LOOP
				PERFORM pg_sleep(0.05);
			END LOOP;
		END IF;
		RETURN true;
	END \$\$;" >/dev/null
# bfw_mk TABLE [gate] -> ids 1..1000, c = id % 10; with "gate", the CHECK gate
bfw_mk() {
	local chk=""
	[ "${2:-}" = gate ] && chk="CHECK (public.bfw_gate('$1', id))"
	psql_run "CREATE TABLE $1 (id int, c int $chk) USING pgcolumnar;
		INSERT INTO $1 SELECT g, g % 10 FROM generate_series(1, 1000) g;" >/dev/null
}
# bfw_write KIND TABLE -> session A's write
bfw_write() {
	case $1 in
	insert|abort) echo "INSERT INTO $2 SELECT g, g % 10 FROM generate_series(1001, 2000) g" ;;
	copy) echo "COPY $2 FROM '$BFW_F'" ;;
	pcopy) echo "SELECT pgcolumnar.parallel_copy('$2', '$BFW_F', 2)" ;;
	update) echo "UPDATE $2 SET c = 3 WHERE id <= 100" ;;
	delete) echo "DELETE FROM $2 WHERE id <= 500" ;;
	esac
}
# bfw_hold KIND TABLE: start session A in the background and wait until its
# write is open: for parallel_copy, until a loader waits at the gate
bfw_hold() {
	local i end=COMMIT
	[ "$1" = abort ] && end=ROLLBACK
	if [ "$1" = pcopy ]; then
		pjl_psql -c "SET statement_timeout = '30s'" -c "$(bfw_write "$1" "$2")" \
			>"$PGC_WORKDIR/bfw_a_$2.out" 2>&1 &
	else
		pjl_psql -c "SET application_name = 'bfw_a_$2'" -c "SET statement_timeout = '30s'" -c BEGIN \
			-c "$(bfw_write "$1" "$2")" \
			-c "DO \$\$ BEGIN WHILE NOT EXISTS (SELECT 1 FROM bfw_go WHERE name = '$2') LOOP PERFORM pg_sleep(0.05); END LOOP; END \$\$" \
			-c "$end" >"$PGC_WORKDIR/bfw_a_$2.out" 2>&1 &
	fi
	eval "bfw_apid_$2=$!"
	for i in $(seq 1 200); do
		if [ "$1" = pcopy ]; then
			[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pgcolumnar parallel_copy loader' AND wait_event = 'PgSleep'")" = 1 ] && return
		else
			[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'bfw_a_$2' AND backend_xid IS NOT NULL AND query LIKE 'DO %'")" = 1 ] && return
		fi
		sleep 0.05
	done
}
# bfw_b TABLE PSQL-ARGS...: start session B in the background
bfw_b() {
	local t="$1"
	shift
	pjl_psql -c "SET application_name = 'bfw_b_$t'" -c "SET statement_timeout = '30s'" "$@" \
		>"$PGC_WORKDIR/bfw_b_$t.out" 2>&1 &
	eval "bfw_bpid_$t=$!"
}
# bfw_end TABLE: set bfw_waited to "yes" when B was seen waiting on a lock
# (polled for up to 10s), else "no"; then release A and wait for both sessions.
# Not called in $(...): a subshell cannot wait for this shell's children.
bfw_end() {
	local i
	bfw_waited=no
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'bfw_b_$1' AND wait_event_type = 'Lock'")" = 1 ] && { bfw_waited=yes; break; }
		sleep 0.05
	done
	psql_run "INSERT INTO bfw_go VALUES ('$1');" >/dev/null
	eval "wait \$bfw_apid_$1 \$bfw_bpid_$1"
}
# bfw_in TABLE -> "plan P on N off N" from B's REPEATABLE READ transaction, with
# any ERROR it raised
bfw_in() {
	local f="$PGC_WORKDIR/bfw_b_$1.out"
	echo "plan $(grep -c 'Columnar Projection: p$' "$f") $(grep -E '^(on|off) |ERROR' "$f" | tr '\n' ' ' | sed 's/ $//')"
}
# bfw_answers TABLE -> "table N|projection N|plan P|on N|off N" for c = 3
bfw_answers() {
	psql_run "ANALYZE $1;" >/dev/null
	pgc_wait_older_xacts
	local qy="SELECT count(*) FROM $1 WHERE c = 3"
	printf 'table %s|projection %s|plan %s|on %s|off %s\n' "$(q "SELECT count(*) FROM $1")" \
		"$(q "SELECT count(*) FROM pgcolumnar.read_projection('$1', 'p')")" \
		"$(q "SET pgcolumnar.enable_projection_scan = on; EXPLAIN (COSTS OFF) $qy" | grep -c 'Columnar Projection: p$')" \
		"$(q "SET pgcolumnar.enable_projection_scan = on; $qy" | tail -1)" \
		"$(q "SET pgcolumnar.enable_projection_scan = off; $qy" | tail -1)"
}
BFW_ADD="pgcolumnar.add_projection('%s', 'p', ARRAY['c','id'], ARRAY['c'])"
bfw_premise_rc="" bfw_premise_rr="" bfw_in_rr=""
for bfw_kind in insert copy pcopy update delete abort; do
	# READ COMMITTED
	t="bfw_${bfw_kind}_rc"
	bfw_mk "$t" "$([ $bfw_kind = pcopy ] && echo gate)"
	bfw_hold "$bfw_kind" "$t"
	bfw_b "$t" -c "SELECT (SELECT count(*) FROM $t), $(printf "$BFW_ADD" "$t")"
	bfw_end "$t"
	bfw_premise_rc="${bfw_premise_rc:+$bfw_premise_rc, }$bfw_kind $bfw_waited $(head -1 "$PGC_WORKDIR/bfw_b_$t.out" | cut -d'|' -f1)"
	eval "bfw_got_rc_$bfw_kind=\"\$(bfw_answers $t)\""
	# REPEATABLE READ
	t="bfw_${bfw_kind}_rr"
	bfw_mk "$t" "$([ $bfw_kind = pcopy ] && echo gate)"
	bfw_hold "$bfw_kind" "$t"
	bfw_b "$t" -c "BEGIN ISOLATION LEVEL REPEATABLE READ" -c "SELECT 'before ' || count(*) FROM $t" \
		-c "SELECT $(printf "$BFW_ADD" "$t")" -c "ANALYZE $t" \
		-c "SET pgcolumnar.enable_projection_scan = on" \
		-c "EXPLAIN (COSTS OFF) SELECT count(*) FROM $t WHERE c = 3" \
		-c "SELECT 'on ' || count(*) FROM $t WHERE c = 3" \
		-c "SET pgcolumnar.enable_projection_scan = off" -c "SELECT 'off ' || count(*) FROM $t WHERE c = 3" -c COMMIT
	bfw_end "$t"
	bfw_premise_rr="${bfw_premise_rr:+$bfw_premise_rr, }$bfw_kind $bfw_waited $(sed -n 's/^before //p' "$PGC_WORKDIR/bfw_b_$t.out")"
	bfw_in_rr="${bfw_in_rr:+$bfw_in_rr, }$bfw_kind $(bfw_in "$t")"
	eval "bfw_got_rr_$bfw_kind=\"\$(bfw_answers $t)\""
done
# rebuild_projections materializes a declaration through add_projection, and an
# ALTER TABLE that materializes one (#2215) runs the same back-fill; each waits
# for an open INSERT. drop_projection waits for one too: the rows that INSERT
# wrote into the projection's storage must go with it.
bfw_mk bfw_rb
psql_run "INSERT INTO pgcolumnar.projection_declaration VALUES ('bfw_rb'::regclass, 'p', ARRAY['c','id'], ARRAY['c']);" >/dev/null
bfw_hold insert bfw_rb
bfw_b bfw_rb -c "SELECT (SELECT count(*) FROM bfw_rb), pgcolumnar.rebuild_projections('bfw_rb')"
bfw_end bfw_rb
bfw_rb_premise="$bfw_waited $(head -1 "$PGC_WORKDIR/bfw_b_bfw_rb.out")"
bfw_mk bfw_at
psql_run "INSERT INTO pgcolumnar.projection_declaration VALUES ('bfw_at'::regclass, 'p', ARRAY['c','id'], ARRAY['c']);" >/dev/null
bfw_hold insert bfw_at
bfw_b bfw_at -c "ALTER TABLE bfw_at ALTER COLUMN id SET STATISTICS 200"
bfw_end bfw_at
bfw_at_premise="$bfw_waited"
bfw_mk bfw_dp
psql_run "SELECT $(printf "$BFW_ADD" bfw_dp);" >/dev/null
bfw_dp_ps="$(q "SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = pgcolumnar.get_storage_id('bfw_dp') AND name = 'p'")"
bfw_hold insert bfw_dp
bfw_b bfw_dp -c "SELECT pgcolumnar.drop_projection('bfw_dp', 'p')"
bfw_end bfw_dp
bfw_dp_premise="$bfw_waited"

check "#2273 premise: at READ COMMITTED add_projection waited on a lock for each write, with a snapshot from before the write ended" \
	"$bfw_premise_rc" "insert yes 1000, copy yes 1000, pcopy yes 1000, update yes 1000, delete yes 1000, abort yes 1000"
check "after add_projection waited for an INSERT at READ COMMITTED, the projection holds the INSERT's rows and answers as the table does (#2273)" \
	"$bfw_got_rc_insert" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after add_projection waited for a COPY at READ COMMITTED, the projection holds the COPY's rows and answers as the table does (#2273)" \
	"$bfw_got_rc_copy" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after add_projection waited for a 2-worker parallel_copy at READ COMMITTED, the projection holds the loaded rows and answers as the table does (#2273)" \
	"$bfw_got_rc_pcopy" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after add_projection waited for an UPDATE at READ COMMITTED, the projection holds the new row versions and answers as the table does (#2273)" \
	"$bfw_got_rc_update" "table 1000|projection 1000|plan 1|on 190|off 190"
check "after add_projection waited for a DELETE at READ COMMITTED, the projection answers as the table does (#2273)" \
	"$bfw_got_rc_delete" "table 500|projection 500|plan 1|on 50|off 50"
check "after add_projection waited for an INSERT that rolled back at READ COMMITTED, the projection answers as the table does (#2273)" \
	"$bfw_got_rc_abort" "table 1000|projection 1000|plan 1|on 100|off 100"
check "#2273 premise: at REPEATABLE READ add_projection waited on a lock for each write, with a snapshot from before the write ended" \
	"$bfw_premise_rr" "insert yes 1000, copy yes 1000, pcopy yes 1000, update yes 1000, delete yes 1000, abort yes 1000"
check "inside the REPEATABLE READ transaction that added it, the projection scan answers as the plain scan does for that transaction's snapshot, after each write (#2273)" \
	"$bfw_in_rr" "insert plan 1 on 100 off 100, copy plan 1 on 100 off 100, pcopy plan 1 on 100 off 100, update plan 1 on 100 off 100, delete plan 1 on 100 off 100, abort plan 1 on 100 off 100"
check "after add_projection waited for an INSERT at REPEATABLE READ, the projection holds the INSERT's rows and answers as the table does (#2273)" \
	"$bfw_got_rr_insert" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after add_projection waited for a COPY at REPEATABLE READ, the projection holds the COPY's rows and answers as the table does (#2273)" \
	"$bfw_got_rr_copy" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after add_projection waited for a 2-worker parallel_copy at REPEATABLE READ, the projection holds the loaded rows and answers as the table does (#2273)" \
	"$bfw_got_rr_pcopy" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after add_projection waited for an UPDATE at REPEATABLE READ, the projection holds the new row versions and answers as the table does (#2273)" \
	"$bfw_got_rr_update" "table 1000|projection 1000|plan 1|on 190|off 190"
check "after add_projection waited for a DELETE at REPEATABLE READ, the projection answers as the table does (#2273)" \
	"$bfw_got_rr_delete" "table 500|projection 500|plan 1|on 50|off 50"
check "after add_projection waited for an INSERT that rolled back at REPEATABLE READ, the projection answers as the table does (#2273)" \
	"$bfw_got_rr_abort" "table 1000|projection 1000|plan 1|on 100|off 100"
check "#2273 premise: rebuild_projections, the ALTER TABLE and drop_projection each waited on a lock for an INSERT" \
	"$bfw_rb_premise | $bfw_at_premise | $bfw_dp_premise" "yes 1000|1 | yes | yes"
check "after rebuild_projections waited for an INSERT, the projection it materialized holds the INSERT's rows (#2273)" \
	"$(bfw_answers bfw_rb)" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after an ALTER TABLE that materialized a declared projection waited for an INSERT, the projection holds the INSERT's rows (#2273)" \
	"$(bfw_answers bfw_at)" "table 2000|projection 2000|plan 1|on 200|off 200"
check "after drop_projection waited for an INSERT, no row group is left in the dropped projection's storage (#2273)" \
	"$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ${bfw_dp_ps:-0}") row groups, $(q "SELECT count(*) FROM bfw_dp") rows" \
	"0 row groups, 2000 rows"

# ---- a sort key with no ordering is refused (#1341) --------------------------
#
# add_projection does not check the sort column's type. The writer does, when it
# is built: json has no btree comparison, so the back-fill over existing rows
# must refuse with 0A000 rather than sort by a comparison function that does not
# exist. Last in the suite, because without the check that sort crashes the
# backend (measured).
psql_run "CREATE TABLE pjs (id int, j json) USING pgcolumnar;
	  INSERT INTO pjs SELECT g, json_build_object('k', g) FROM generate_series(1, 500) g;"
check "a projection sorted on a type with no ordering (json) is refused (0A000)" \
	"$(proj_sqlstate "SELECT pgcolumnar.add_projection('pjs', 'pjp', ARRAY['id','j'], ARRAY['j'])")" "0A000"
# On a server that accepts connections again: without the check the sort crashes
# its backend (measured), and this arm must answer for the catalog, not for that.
for _i in $(seq 1 60); do [ "$(q 'SELECT 1' 2>/dev/null)" = 1 ] && break; sleep 0.5; done
check "and nothing of it is declared" \
	"$(q "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE name = 'pjp';")" "0"

pgc_summary
