#!/usr/bin/env bash
#
# A scan must cost what the PROJECTION is, not what the RELATION is (#2478).
#
# column_projection.sh establishes that a projected scan reads the right bytes
# and returns the right answers. It cannot see this defect, and did not: the
# producer decoded exactly the projected columns and then walked all the others
# anyway, writing an explicit NULL into each one. Correct answers, correct
# buffer counts, and a per-row cost proportional to the width of the table.
#
# Measured before the fix, 1,000,000 rows, one projected column:
#
#     width         100     400     800    1600
#     heap        54 ms   56 ms   63 ms   73 ms     <- 0.01 ns/column/row
#     pgcolumnar 202 ms  614 ms 1174 ms 2268 ms     <- 1.38 ns/column/row
#
# so adding columns to a table slowed down queries that never named them, and a
# 1,600-column table cost 31x the heap holding the same data. After the fix the
# columnar arm is 47/53/66/89 ms: 0.03 ns/column/row, flat like the heap.
#
# WHY A TIMING RATIO AND NOT A COUNTER. This suite asserts a cost, which the
# project prefers not to do. There is no alternative instrument: the waste is
# CPU in the producer's own loop, it touches no extra buffer, allocates nothing,
# and no EXPLAIN counter reports it -- which is exactly why #338 shipped with it
# and nothing went red. The arms are therefore built in the shape lib.sh
# documents as safe on a shared runner: tables measured IN TURN in the same
# run, compared by MINIMUM over repeated executions, asserted as a ratio rather
# than against an absolute. Both arms move together under load, so check_ratio
# is correct here and check_ratio_needs_quiet_machine is not; see the argument
# in lib.sh above that helper.
#
# The bound is 4x against a defect that measures ~9x at this fixture's size and
# a fix that measures ~1x. It is deliberately nowhere near either: this arm
# exists to catch the per-row walk coming back, not to police a few percent.
#
# Usage:  test/wide_table_projection.sh [PG_CONFIG]
# Written fresh for pgColumnar.
set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

ROWS=500000
WIDE=400
NARROW=4
NOPAR="SET max_parallel_workers_per_gather=0"

# ---------------------------------------------------------------------------
# Fixture: three tables holding IDENTICAL data in c0002..c0004, which are the
# only columns any query below reads.
#
#   n  columnar, $NARROW columns
#   w  columnar, $WIDE columns, of which all but the first three are NULL --
#      the shape a table has after accumulating columns nobody backfilled
#   h  heap, $WIDE columns, the oracle
#
# w and n differ only in how many columns sit behind the one being read, which
# is the one variable this suite is about. h is the control for what PostgreSQL
# itself charges for width: same executor, same $WIDE-attribute slot, and it is
# flat in width because a heap deforms only as far as the highest attribute the
# plan asks for.
#
# The heap is built from the generator and the columnar tables are built from the
# heap, never the other way round: a columnar table copied into the heap would
# make every columnar==heap check compare the reader with itself, which is the
# trap #1581 found in column_projection.sh.
# ---------------------------------------------------------------------------
echo "-- building the fixture: $ROWS rows, $NARROW and $WIDE columns"

defs() {	# defs N -> "c0002 text, c0003 text, ..." for columns 2..N
	seq 2 "$1" | awk '{ printf "%sc%04d text", (NR > 1 ? ", " : ""), $1 }'
}

psql_run "DROP TABLE IF EXISTS h; DROP TABLE IF EXISTS n; DROP TABLE IF EXISTS w;"
psql_run "CREATE TABLE h (id int, $(defs $WIDE));"
psql_run "INSERT INTO h (id, c0002, c0003, c0004)
          SELECT g, 'a' || (g % 97), 'b' || (g % 89), 'c' || (g % 83)
          FROM generate_series(1, $ROWS) g;"

psql_run "CREATE TABLE n (id int, $(defs $NARROW)) USING pgcolumnar;"
psql_run "INSERT INTO n SELECT id, c0002, c0003, c0004 FROM h;"

psql_run "CREATE TABLE w (id int, $(defs $WIDE)) USING pgcolumnar;"
psql_run "INSERT INTO w (id, c0002, c0003, c0004) SELECT id, c0002, c0003, c0004 FROM h;"
psql_run "ANALYZE h; ANALYZE n; ANALYZE w;"

# Minimum wall time in ms of each query over `runs` rounds, timed server-side so the
# client round trip is not in the number. MINIMUM, not mean or median: it is the reading
# least disturbed by anything else running on the machine, which is what makes a
# same-run ratio safe on a shared runner.
#
# EACH ROUND RUNS EVERY QUERY ONCE (#2678). Before, one table had all its runs and then
# the next one, so a burst of load over one table's runs went straight into the ratio:
# one full run read 4.56x where the ratio is about 2x.
psql_run "CREATE OR REPLACE FUNCTION wtp_best_ms(qs text[], runs int DEFAULT 10)
          RETURNS double precision[] LANGUAGE plpgsql AS \$f\$
          DECLARE t0 timestamptz; best double precision[];
          BEGIN
            FOR i IN 1..runs LOOP
              FOR k IN 1..cardinality(qs) LOOP
                t0 := clock_timestamp();
                EXECUTE qs[k];
                best[k] := least(best[k], round(extract(epoch FROM clock_timestamp() - t0)::numeric * 1000, 3));
              END LOOP;
            END LOOP;
            RETURN best;
          END \$f\$;"

# The SQL below carries % (LIKE patterns, modulus), so the table name goes in by
# substitution and NOT through printf. printf ate exactly those characters and
# silently produced queries that parsed to something else.
for_table() { echo "${2//@T@/$1}"; }

# One statement per -c, and -q, so what comes back is the VALUE and nothing
# else. lib.sh's q() takes a single string, and "SET ...; SELECT ..." through it
# returns the SET command tag on its own line in front of the number -- which
# check_ratio refused as not a measurement, correctly. This is the shape
# column_projection.sh uses, for the same reason.
psql_at() {	# psql_at -c STMT [-c STMT ...] -> the last statement's output
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -Atq "$@" 2>&1
}

best_ms() {	# best_ms <sql-with-@T@> <table>... -> each table's minimum ms, or empty
	local sql="$1" t qs=""
	shift
	for t in "$@"; do qs+="${qs:+, }\$q\$$(for_table "$t" "$sql")\$q\$"; done
	psql_at -c "$NOPAR" -c "SELECT array_to_string(wtp_best_ms(ARRAY[$qs]), ' ')"
}

# ---------------------------------------------------------------------------
# 1. The cost arm: the thing no other suite can see.
# ---------------------------------------------------------------------------
PROBE='SELECT sum(length(c0002)) FROM @T@'

read -r N_MS W_MS H_MS <<<"$(best_ms "$PROBE" n w h)"

echo "-- one projected column: narrow($NARROW) ${N_MS}ms  wide($WIDE) ${W_MS}ms  heap($WIDE) ${H_MS}ms"

# Premises first, so a ratio is never formed out of a reading nobody took.
check_num "premise: the narrow scan was measured" \
	"$(awk -v x="${N_MS:-0}" 'BEGIN { print (x > 0) ? 1 : 0 }')" "1"
check_num "premise: the wide scan was measured" \
	"$(awk -v x="${W_MS:-0}" 'BEGIN { print (x > 0) ? 1 : 0 }')" "1"
check_num "premise: the heap scan was measured" \
	"$(awk -v x="${H_MS:-0}" 'BEGIN { print (x > 0) ? 1 : 0 }')" "1"

check_ratio "reading one column of a $WIDE-column table costs about what it costs in a $NARROW-column one" \
	"${W_MS:-0}" "${N_MS:-0}" 4
check_ratio "and about what the heap of the same width costs for the same data" \
	"${W_MS:-0}" "${H_MS:-0}" 4

# ---------------------------------------------------------------------------
# 2. Faithfulness on a wide relation.
#
# Every one of these passes before the fix as well as after -- that is the point.
# They are here so the next change to the producer's bound cannot buy speed by
# dropping a column's value, and they cover each path the bound appears on: the
# single-pass producer, the deleted-row skip, and the two late-materialization
# passes (a qual on a column the target list never selects).
# ---------------------------------------------------------------------------
GUC=pgcolumnar.enable_column_projection

val() {	# val <on|off> <table> <sql-with-@T@>
	psql_at -c "$NOPAR" -c "SET $GUC=$1" -c "$(for_table "$2" "$3")"
}

agree() {
	if [ -z "$1" ] || [ -z "$2" ] || grep -q 'ERROR' <<<"$1$2"; then echo "no reading: [$1] and [$2]"
	elif [ "$1" = "$2" ]; then echo same
	else echo "differ: [$1] and [$2]"; fi
}

ab()     { agree "$(val on w "$1")"  "$(val off w "$1")"; }	# projection on against off
oracle() { agree "$(val on w "$1")"  "$(val on h "$1")"; }	# columnar against heap

run_case() {	# run_case <label> <sql-with-@T@>
	check "$1 :: on==off" "$(ab "$2")" same
	check "$1 :: columnar==heap" "$(oracle "$2")" same
}

run_case "one column, aggregated" \
	'SELECT sum(length(c0002)) FROM @T@'
run_case "one column, hashed in order" \
	"SELECT md5(string_agg(c0002, ',' ORDER BY id)) FROM @T@"
run_case "two of the three populated columns" \
	'SELECT sum(length(c0002)) + sum(length(c0003)) FROM @T@'
run_case "qual on a column the target list never selects" \
	"SELECT count(*), sum(id) FROM @T@ WHERE c0003 = 'b7'"
run_case "qual on one column, a different one selected" \
	"SELECT md5(string_agg(c0002, ',' ORDER BY id)) FROM @T@ WHERE c0004 = 'c11'"
run_case "an unprunable qual, so the filter runs per row" \
	"SELECT count(*) FROM @T@ WHERE c0002 LIKE '%a1%'"
run_case "a column past the populated ones, entirely NULL" \
	'SELECT count(c0200), count(*) FROM @T@'
run_case "ordered by a projected column" \
	"SELECT md5(string_agg(id::text, ',' ORDER BY c0002, id)) FROM @T@ WHERE id <= 5000"
run_case "every populated column at once" \
	"SELECT md5(string_agg(c0002 || c0003 || c0004, ',' ORDER BY id)) FROM @T@ WHERE id <= 20000"

# A whole-row reference reports NO projection, which routes the producer down the
# all-columns loop this change leaves verbatim. Asserted so the untouched branch
# is covered by something rather than merely believed to be untouched.
check "whole-row reference, which forces the all-columns path :: columnar==heap" \
	"$(agree "$(val on w 'SELECT count(*) FROM @T@ t WHERE t IS NOT NULL')" \
	         "$(val on h 'SELECT count(*) FROM @T@ t WHERE t IS NOT NULL')")" same

# ---------------------------------------------------------------------------
# 3. The two things a bulk fill could plausibly break.
# ---------------------------------------------------------------------------

# A deleted row still has to advance the value cursors of the columns that ARE
# being read, or every row after it decodes from the wrong offset. This is the
# arm that fails loudly if the skip path's bound is narrowed without keeping the
# cursor walk, and it is checked on the hash of every surviving value rather than
# on a count, because a count survives a decode that has slipped by one row.
psql_run "DELETE FROM w WHERE id % 7 = 0;"
psql_run "DELETE FROM h WHERE id % 7 = 0;"
run_case "after deleting every seventh row, the survivors still decode" \
	"SELECT md5(string_agg(c0002, ',' ORDER BY id)), count(*) FROM @T@"

# AND THE SAME THING ON THE FILTERED PATH, which is a DIFFERENT cursor walk from
# the one above and was covered by no arm of this suite (@jdatcmd, reviewing
# #2479). The arm above runs without a qual, so it takes the single-pass
# producer; a deleted row on the late-materialization path advances its cursors
# in the filtered loop instead. Measured: a mutant that removes the filtered
# path's skip for a deleted row passes every other check here and is caught only
# by column_projection.sh, which is the suite this one exists not to lean on.
#
# The qual is on c0003, which the target list never selects, so the row is
# decoded in two passes with the delete sitting between them; the answer is a
# hash of every surviving value rather than a count, because a count survives a
# decode that has slipped by one row.
run_case "after the delete, a qual on a column the target list never selects" \
	"SELECT md5(string_agg(c0002, ',' ORDER BY id)), count(*) FROM @T@ WHERE c0003 = 'b7'"

# ADD COLUMN with a constant default is served from the attribute's missing value
# rather than from the group, because the groups already on disk have no chunk for
# it. A bulk NULL fill written over the top of that would turn the default into a
# NULL, silently, for exactly the rows written before the ALTER.
psql_run "ALTER TABLE w ADD COLUMN added text DEFAULT 'dflt';"
psql_run "ALTER TABLE h ADD COLUMN added text DEFAULT 'dflt';"
run_case "an ADD COLUMN default survives the bulk fill" \
	'SELECT added, count(*) FROM @T@ GROUP BY added ORDER BY added'
# And it must still be there when the projection is JUST that column, so the fill
# is the only thing that could have written it.
run_case "the added column alone, projected by itself" \
	'SELECT count(added), min(added) FROM @T@'

pgc_summary
