#!/usr/bin/env bash
#
# Fetching from a row group larger than the fetch-cache cap (#433).
#
# The fetch cache keyed on (storageId, groupNumber) works, and below the cap a
# second fetch into the same group is nearly free. Above it the hit rate was zero
# BY CONSTRUCTION: the entry was populated, used once, and dropped whole, because
# the group's raw bytes alone exceeded the cap and groupBuffer could not be
# released while any baseline column pointed into it. Every fetched row therefore
# re-read and re-decoded the whole group. Measured on a 60,909,712-byte group in
# perfect key order: +7,476 shared buffers per row.
#
# test/native_fetch_cache.sh could not see this. Its widest fixture is
# repeat('a',150) text, which compresses far below the cap, so the whole-entry
# branch never executed anywhere in the suite. That is why this survived #143,
# #157 and #359, each of which moved the cliff rather than removing it.
#
# The measurement here is BUFFERS, not wall clock. The defect is "the group is
# re-read once per row", which is a count, and a count does not need a quiet
# machine to be true. Nothing in this suite is timing-sensitive, so none of it is
# subject to PGC_SKIP_TIMING.
#
# A single column wider than the cap used to be released after every fetch and
# decoded again by the next one (#359's per-column overflow). #2179 holds it while
# fetches stay in its group. An UPDATE re-fetches every old row by number, so an
# UPDATE of every row of such a group decoded the wide column once per row: 40,000
# rows of 8 KB did not finish in ten minutes. The arms below count buffers for an
# index fetch, for a fetch that leaves a group and comes back, and for that UPDATE,
# and they count the held columns, so that only one group holds one at a time.
#
# Usage:  test/native_fetch_bigcap.sh [PG_CONFIG]
# Written fresh for pgColumnar.
set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

CAP=$((32 * 1024 * 1024))	# COLUMNAR_FETCH_CACHE_MAX_BYTES, src/columnar.h

# This suite is about what an index fetch COSTS TO EXECUTE, not about whether the
# planner picks one. Left alone the planner picks the custom scan here, correctly
# by its own model, and then nothing measures the fetch path at all. So the index
# path is forced, and every measured query asserts it got one. Whether the
# planner should choose it is #434, and that is a separate suite.
#
# pgcolumnar.enable_custom_scan=off as well: enable_seqscan alone does not turn
# the columnar custom scan off (#1339). Every measured query asserts its plan, so
# a planner change cannot quietly take the arms off the fetch path.
FORCE_INDEX="SET max_parallel_workers_per_gather=0; SET enable_seqscan=off;
             SET enable_bitmapscan=off; SET pgcolumnar.enable_index_fetch_penalty=off;
             SET pgcolumnar.enable_custom_scan=off;"

# A second key whose order leaves the first group for one row of the second and
# comes back: ids 1..10 are 10..100, id 10001 is 105, ids 11..20 are 110..200.
# The stripe_row_limit below puts ids 1..10000 in one group and 10001.. in the next.
KEXPR="(CASE WHEN id = 10001 THEN 105 ELSE id * 10 END)"

# ---------------------------------------------------------------------------
# The fixture, whose premise is its ON-DISK SIZE.
#
# #433 records two earlier attempts at this fixture that silently compressed 17x
# and 25x and would have been green while measuring nothing: repeat(md5(...), 32)
# repeats ONE string, and an uncorrelated scalar subquery is evaluated once for
# all rows. Both produce a table that never crosses the cap.
#
# So the payload is per-row distinct hex, built from a subquery correlated on g,
# and the block codec is off so the stored size is the encoded size and not a
# codec's opinion of it. Neither of those is trusted: the size is read back from
# pgcolumnar.row_group and asserted before any measurement is taken.
# ---------------------------------------------------------------------------
psql_run "DROP TABLE IF EXISTS bigcap;
	CREATE TABLE bigcap (id int, tag int, m1 text, m2 text, m3 text, payload text)
	    USING pgcolumnar;
	SELECT pgcolumnar.set_options('bigcap', stripe_row_limit => 10000,
	                              compression => 'none');
	INSERT INTO bigcap
	SELECT g, g % 97,
	       md5((g * 7)::text), md5((g * 11)::text), md5((g * 13)::text),
	       (SELECT string_agg(md5((g * 300 + s)::text), '')
	          FROM generate_series(1, 256) s)
	  FROM generate_series(1, 20000) g;
	CREATE INDEX bigcap_id ON bigcap (id);
	CREATE INDEX bigcap_k ON bigcap ($KEXPR);
	ANALYZE bigcap;" >/dev/null 2>&1

MAXG=$(q "SELECT max(byte_length) FROM pgcolumnar.row_group
          WHERE storage_id = pgcolumnar.get_storage_id('bigcap')")
echo "-- largest row group: ${MAXG:-?} bytes, cap ${CAP}"
check_num "premise: the fixture really has a row group above the cap" \
	"$([ -n "$MAXG" ] && [ "$MAXG" -gt "$CAP" ] && echo 1 || echo 0)" "1"
check_num "premise: the table loaded every row" \
	"$(q 'SELECT count(*) FROM bigcap')" "20000"

# ---------------------------------------------------------------------------
# Buffers touched by an index scan fetching N rows from ONE group.
#
# The rows are consecutive ids, so they are in one group and arrive in key order,
# which is the friendliest pattern the cache can be given. Run once to warm, then
# measure, so the figure is buffer TOUCHES and not first-read I/O.
# ---------------------------------------------------------------------------
bufs() {	# $1 = number of rows to fetch, starting at id 1
	local sql="$FORCE_INDEX
	           EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT)
	           SELECT sum(length(payload)) FROM bigcap WHERE id BETWEEN 1 AND $1;"
	psql_run "$sql" >/dev/null 2>&1
	psql_run "$sql" 2>/dev/null |
		awk '/Buffers:/ { for (i = 1; i <= NF; i++) {
			if ($i ~ /^(shared|read|hit)/) { gsub(/[^0-9]/, "", $i); if ($i != "") t += $i }
		} } END { print t + 0 }'
}

plan_of() {	# $1 = number of rows
	psql_run "$FORCE_INDEX
	          EXPLAIN (COSTS OFF)
	          SELECT sum(length(payload)) FROM bigcap WHERE id BETWEEN 1 AND $1;" 2>/dev/null |
		grep -c 'Index Scan'
}

q_bufs() {	# $1 = a query; the buffers its plan reports, warmed first, as bufs() sums them
	local sql="$FORCE_INDEX
	           EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT) $1;"
	psql_run "$sql" >/dev/null 2>&1
	psql_run "$sql" 2>/dev/null |
		awk '/Buffers:/ { for (i = 1; i <= NF; i++) {
			if ($i ~ /^(shared|read|hit)/) { gsub(/[^0-9]/, "", $i); if ($i != "") t += $i }
		} } END { print t + 0 }'
}

q_last() {	# $1 = statements run as ONE transaction; the last line they print
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -Atq -c "$1" 2>/dev/null)" || true
	printf '%s\n' "${out##*$'\n'}"
}

check_num "premise: one row is fetched through an index scan" "$(plan_of 1)" "1"
check_num "premise: ten rows are fetched through an index scan" "$(plan_of 10)" "1"

B1=$(bufs 1)
B10=$(bufs 10)
echo "-- buffers: 1 row = ${B1}, 10 rows = ${B10}"

# Both sides must be a measurement before they are compared (#418). A down
# cluster, a failed EXPLAIN and a changed BUFFERS format all give 0 here, and 0
# would otherwise satisfy any ratio bound.
check_num "premise: fetching one row touched a measurable number of buffers" \
	"$([ "${B1:-0}" -gt 100 ] && echo 1 || echo 0)" "1"
check_num "premise: fetching ten rows touched a measurable number of buffers" \
	"$([ "${B10:-0}" -gt 100 ] && echo 1 || echo 0)" "1"

# The assertion. Ten rows from one group must not cost ten group re-reads.
#
# `payload` decodes to ~8 KB x 10,000 rows = ~82 MB, more than the 32 MB cap
# by itself. Until #2179 it was released after every fetch and decoded again by
# the next, so this ratio was ~10 (measured 9.38 on PG18). It is now held while
# fetches stay in its group, so the group's bytes are touched once and the ratio
# is near 1 (1.01). A bound of 3 sits well clear of both.
check_ratio "a column wider than the cap is decoded once while fetches stay in its group (#2179)" \
	"$B10" "$B1" "3"

# ---------------------------------------------------------------------------
# Leaving the group and coming back (#2179).
#
# The wide column is held only while fetches stay in its group: a fetch into
# another group releases it, so no two groups hold one at once. This order
# visits the first group for ten rows, the second for one, and the first for ten
# more, so the payload is decoded three times. Measured on PG18: 2.90x one
# fetch. Before #2179 every row decoded it, 21 times (19.64x). A fix that did
# not decode it again on the way back, or did not hold it again once it had,
# decodes it twelve times (one plus one plus ten). A bound of 5 separates all three.
# ---------------------------------------------------------------------------
INTERLEAVED="SELECT sum(length(payload)) FROM bigcap WHERE $KEXPR BETWEEN 10 AND 200"
check_num "premise: the interleaved fetch is an index scan on the second key" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "$INTERLEAVED" | grep -c yes)" "1"
check "premise: the interleaved fetch leaves the first group for one row and comes back" \
	"$(q_last "$FORCE_INDEX SELECT string_agg(id::text, ' ') FROM (SELECT id FROM bigcap WHERE $KEXPR BETWEEN 10 AND 200) s")" \
	"1 2 3 4 5 6 7 8 9 10 10001 11 12 13 14 15 16 17 18 19 20"
BI=$(q_bufs "$INTERLEAVED")
echo "-- interleaved fetch buffers: ${BI}, one row ${B1}"
check_ratio "a group left and then revisited decodes its wide column once per visit (#2179)" \
	"$BI" "$B1" "5"

# How many columns wider than the cap the fetch cache holds once that fetch is
# done, read inside the same statement: HELDQ is an InitPlan of the aggregate's
# output, so it runs after the scan has fed the aggregate every row. The cache is
# released when the top-level statement ends, so a later statement would read 0
# whatever the fetch held. 1 is the payload of the first group, which the fetch
# ended in. Before #2179 it was 0, since the column was released after each
# fetch. A fix that never released the second group's would hold 2.
HELDQ="(SELECT count(*) FROM pg_backend_memory_contexts
         WHERE name = 'columnar fetch column' AND total_bytes > $CAP)"
INTERLEAVED_HELD="SELECT $HELDQ, sum(length(payload)) FROM bigcap WHERE $KEXPR BETWEEN 10 AND 200"
check_num "premise: the interleaved fetch read inside one statement is an index scan on the second key" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "$INTERLEAVED_HELD" | grep -c yes)" "1"
HELD=$(q_last "$FORCE_INDEX $INTERLEAVED_HELD")
check_num "only the group being fetched holds a column wider than the cap (#2179)" \
	"${HELD%%|*}" "1"

# ---------------------------------------------------------------------------
# A narrow projection over a wide group.
#
# The dropped-entry test used the group's RAW STORED bytes, so selecting one
# small column from a wide table tripped it just the same: the projection was
# never what the cap measured. This reads only `tag`, an int, whose whole column
# is a rounding error against the cap.
# ---------------------------------------------------------------------------
nbufs() {	# $1 = number of rows, projecting one narrow column
	local sql="$FORCE_INDEX
	           EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT)
	           SELECT sum(tag) FROM bigcap WHERE id BETWEEN 1 AND $1;"
	psql_run "$sql" >/dev/null 2>&1
	psql_run "$sql" 2>/dev/null |
		awk '/Buffers:/ { for (i = 1; i <= NF; i++) {
			if ($i ~ /^(shared|read|hit)/) { gsub(/[^0-9]/, "", $i); if ($i != "") t += $i }
		} } END { print t + 0 }'
}

# The narrow and medium projections had no plan premise of their own; only the
# payload query's plan was asserted (#1339). They plan as Index Scans today, and
# these keep a planner change from turning their ratios into scan-against-scan.
check_num "premise: the narrow projection is fetched through an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "SELECT sum(tag) FROM bigcap WHERE id BETWEEN 1 AND 10" | grep -c yes)" "1"
N1=$(nbufs 1)
N10=$(nbufs 10)
echo "-- narrow projection buffers: 1 row = ${N1}, 10 rows = ${N10}"
check_num "premise: the narrow projection touched a measurable number of buffers" \
	"$([ "${N1:-0}" -gt 0 ] && echo 1 || echo 0)" "1"
check_ratio "a narrow projection over a wide group is cached too (#433)" \
	"$N10" "$N1" "3"

# ---------------------------------------------------------------------------
# The arm that isolates #433 from #359: a group well above the cap, projecting
# only columns that individually fit.
#
# This is precisely what the old whole-entry drop destroyed. It tested the
# group's RAW STORED size, so it fired here regardless of what the query
# projected, and three 32-byte text columns were re-read and re-decoded per row
# because a sixth column they never touched was large.
# ---------------------------------------------------------------------------
mbufs() {	# $1 = number of rows, projecting three medium columns
	local sql="$FORCE_INDEX
	           EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT)
	           SELECT count(m1 || m2 || m3) FROM bigcap WHERE id BETWEEN 1 AND $1;"
	psql_run "$sql" >/dev/null 2>&1
	psql_run "$sql" 2>/dev/null |
		awk '/Buffers:/ { for (i = 1; i <= NF; i++) {
			if ($i ~ /^(shared|read|hit)/) { gsub(/[^0-9]/, "", $i); if ($i != "") t += $i }
		} } END { print t + 0 }'
}

check_num "premise: the medium projection is fetched through an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "SELECT count(m1 || m2 || m3) FROM bigcap WHERE id BETWEEN 1 AND 10" | grep -c yes)" "1"
M1=$(mbufs 1)
M10=$(mbufs 10)
echo "-- three medium columns from an oversized group: 1 row = ${M1}, 10 rows = ${M10}"
check_num "premise: the medium projection touched a measurable number of buffers" \
	"$([ "${M1:-0}" -gt 0 ] && echo 1 || echo 0)" "1"
check_ratio "columns that fit are cached even when their group does not (#433)" \
	"$M10" "$M1" "3"

# ---------------------------------------------------------------------------
# Correctness, which no amount of caching may change.
# ---------------------------------------------------------------------------
check_text "the fetched rows are the right rows" \
	"$(q "SELECT md5(string_agg(id || ':' || tag || ':' || m1 || m2 || m3 || ':' || md5(payload), ',' ORDER BY id))
	        FROM bigcap WHERE id BETWEEN 1 AND 10")" \
	"$(q "SELECT md5(string_agg(id || ':' || tag || ':' || m1 || m2 || m3 || ':' || md5(payload), ',' ORDER BY id))
	        FROM (SELECT * FROM bigcap ORDER BY id LIMIT 10) s")"
check_num "every payload survived the round trip at full length" \
	"$(q 'SELECT count(*) FROM bigcap WHERE length(payload) <> 8192')" "0"

# ---------------------------------------------------------------------------
# An UPDATE of every row in groups wider than the cap (#2179).
#
# An UPDATE fetches each old row by number to build the new one, in row order.
# With the wide column released after every fetch, each row decoded the whole of
# it again, so the statement was quadratic in the group: 40,000 rows of 8 KB did
# not finish in ten minutes on PG18. This fixture is small enough to finish on
# the old code too, under its statement_timeout: three groups of 140, 140 and 60
# rows of 256 KB, so two decode past the cap and the last does not.
#
# The measure is the UPDATE's own buffers against the table's pages. Each old
# row is read by the scan and once more by the fetch of its group, and each new
# row is written: 2.15x measured. Before #2179 it was 116.6x, every row reading
# its group again. A bound of 4 sits well clear of both.
# ---------------------------------------------------------------------------
WIDE="(SELECT string_agg(md5((g * 10000 + s)::text), '') FROM generate_series(1, 8192) s)"
psql_run "DROP TABLE IF EXISTS bigupd, bigupd_h;
	CREATE TABLE bigupd (id int, v text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('bigupd', compression => 'none');
	CREATE TABLE bigupd_h (id int, v text);
	INSERT INTO bigupd_h SELECT g, $WIDE FROM generate_series(1, 340) g;" >/dev/null 2>&1
# One INSERT per group: a statement's rows flush when it ends.
psql_run "INSERT INTO bigupd SELECT * FROM bigupd_h WHERE id <= 140;" >/dev/null 2>&1
psql_run "INSERT INTO bigupd SELECT * FROM bigupd_h WHERE id > 140 AND id <= 280;" >/dev/null 2>&1
psql_run "INSERT INTO bigupd SELECT * FROM bigupd_h WHERE id > 280;" >/dev/null 2>&1

check "premise: the UPDATE fixture is three groups, two of them wider than the cap" \
	"$(q "SELECT count(*) || ',' || count(*) FILTER (WHERE row_count * 262144 > $CAP)
	        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('bigupd')")" "3,2"
check "premise: every value of the UPDATE fixture is 256 KB, in both tables" \
	"$(q "SELECT (SELECT count(*) FROM bigupd WHERE length(v) = 262144) || ',' ||
	             (SELECT count(*) FROM bigupd_h WHERE length(v) = 262144)")" "340,340"
# check_ratio refuses a side that is zero or not a number, so a failed read of
# either the pages or the buffers cannot pass the arm below.
UPAGES=$(q "SELECT pg_relation_size('bigupd') / 8192")

# The ModifyTable node's line is the first Buffers line, and it is inclusive.
UBUFS=$(psql_run "SET statement_timeout = '300s';
	EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, FORMAT TEXT)
	UPDATE bigupd SET id = id + 1000;" 2>/dev/null |
	awk '/Buffers:/ && !done { for (i = 1; i <= NF; i++) {
		if ($i ~ /^(shared|read|hit)/) { gsub(/[^0-9]/, "", $i); if ($i != "") t += $i }
	} done = 1 } END { print t + 0 }')
psql_run "UPDATE bigupd_h SET id = id + 1000;" >/dev/null 2>&1
echo "-- UPDATE of every row: ${UBUFS} buffers, ${UPAGES} pages"
check_ratio "an UPDATE of every row reads each group wider than the cap a bounded number of times (#2179)" \
	"$UBUFS" "$UPAGES" "4"

# Correctness, against heap given the same rows and the same UPDATE. The groups
# cross the cap and back, so this covers a held column, its release when the
# fetch moves on, and a group that fits.
check_text "an UPDATE across groups wider than the cap leaves heap's rows, by hash (#2179)" \
	"$(pgc_set_hash "SELECT id, md5(v) FROM bigupd")" \
	"$(pgc_set_hash "SELECT id, md5(v) FROM bigupd_h")"
check "an UPDATE across groups wider than the cap leaves each row once, updated (#2179)" \
	"$(q "SELECT count(*) || ',' || count(DISTINCT id) || ',' || min(id) || ',' || max(id) FROM bigupd")" \
	"340,340,1001,1340"

# ---------------------------------------------------------------------------
# Two columns past the cap, and a fetch that ends in a new group (#2179).
#
# The arm above ends on a return to the first group, a cache hit. This one ends
# on the first fetch into the second group, a miss, and its rows hold two
# columns that each decode past the cap, so the release has two to drop. After
# ids 1001, 1002 (the first group) and 1141 (the second) the cache holds the
# second group's two columns and nothing of the first: 2. A release that ran on
# a hit but not on a miss holds 4, and one that dropped only the first column it
# found holds 3. The rows are the UPDATE fixture's, so ids start at 1001.
# ---------------------------------------------------------------------------
psql_run "DROP TABLE IF EXISTS twowide;
	CREATE TABLE twowide (id int, v text, w text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('twowide', compression => 'none');" >/dev/null 2>&1
psql_run "INSERT INTO twowide SELECT id, v, v FROM bigupd_h WHERE id <= 1140;" >/dev/null 2>&1
psql_run "INSERT INTO twowide SELECT id, v, v FROM bigupd_h WHERE id > 1140 AND id <= 1280;" >/dev/null 2>&1
psql_run "CREATE INDEX twowide_id ON twowide (id); ANALYZE twowide;" >/dev/null 2>&1
TWOWIDE="SELECT sum(length(v) + length(w)) FROM twowide WHERE id IN (1001, 1002, 1141)"
check "premise: the two-column fixture is two groups whose two columns each decode past the cap" \
	"$(q "SELECT count(*) || ',' || count(*) FILTER (WHERE row_count * 262144 > $CAP)
	        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('twowide')")" "2,2"
check_num "premise: the two-column fetch is an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "$TWOWIDE" | grep -c yes)" "1"
check "premise: the two-column fetch reads three full rows" \
	"$(q_last "$FORCE_INDEX $TWOWIDE")" "$((3 * 2 * 262144))"
# Read inside the statement, as HELD above is.
TWOWIDE_HELD="SELECT $HELDQ, sum(length(v) + length(w)) FROM twowide WHERE id IN (1001, 1002, 1141)"
check_num "premise: the two-column fetch read inside one statement is an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "$TWOWIDE_HELD" | grep -c yes)" "1"
TWOHELD=$(q_last "$FORCE_INDEX $TWOWIDE_HELD")
check_num "a fetch into a new group drops every column the last group held past the cap (#2179)" \
	"${TWOHELD%%|*}" "2"

# ---------------------------------------------------------------------------
# The fetch cache's memory ends with its top-level statement (#2179 review).
#
# ExecutorEnd used to clear only the cache's descriptors. Its contexts hang off
# TopTransactionContext, so they stayed allocated, unreachable, until the
# transaction ended. Before #2179 that stranded little, since a column past the
# cap was released after each fetch. Holding it made it a whole decoded column
# per statement: six one-row fetches from a 175 MB column held 1,050 MB until
# COMMIT on PG17. This table is one group of 140 rows of 256 KB, so its value
# column decodes to 36 MB, past the cap.
#
# Each of six statements in one transaction fetches one row by index, and reads
# the largest fetch-cache column while it runs (an InitPlan of its aggregate, so
# after the fetch). That is the premise: each of them decoded the column past
# the cap. Afterwards, still in the transaction, the fetch cache's contexts must
# add up to at most one such column (on #2179's first head, six), and none may
# remain (its statement has ended). The first bound allows 1.5 columns, so that
# one held column and its small neighbours pass and two columns do not: a cache
# kept until the next statement's fetch resets it holds one column plus 8 KB.
# ---------------------------------------------------------------------------
psql_run "DROP TABLE IF EXISTS stmtcap;
	CREATE TABLE stmtcap (id int, v text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('stmtcap', compression => 'none');
	INSERT INTO stmtcap SELECT id, v FROM bigupd_h WHERE id <= 1140;
	CREATE INDEX stmtcap_id ON stmtcap (id); ANALYZE stmtcap;" >/dev/null 2>&1
check "premise: the statement-scope fixture is one group of 140 rows that decodes past the cap" \
	"$(q "SELECT count(*) || ',' || sum(row_count) || ',' || count(*) FILTER (WHERE row_count * 262144 > $CAP)
	        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('stmtcap')")" "1,140,1"
COLQ="(SELECT coalesce(max(total_bytes), 0) FROM pg_backend_memory_contexts
        WHERE name = 'columnar fetch column')"
check_num "premise: a one-row fetch from the statement-scope fixture is an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "SELECT $COLQ, max(length(v)) FROM stmtcap WHERE id = 1001" | grep -c yes)" "1"
STMTS=""
for k in 1001 1002 1003 1004 1005 1006; do
	STMTS="$STMTS SELECT $COLQ, max(length(v)) FROM stmtcap WHERE id = $k;"
done
# With pgcolumnar.fetch_cache_keep at 0, as before #2595, nothing is kept past a
# statement, so the release itself is what is measured. The default keeps what fits
# under the setting; the column past the cap is never among it, held below.
SIXOUT="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -Atq -c "$FORCE_INDEX SET pgcolumnar.fetch_cache_keep = 0; BEGIN; $STMTS
	SELECT 'after', count(*), coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts
	 WHERE name = 'columnar fetch column'; COMMIT;" 2>/dev/null)" || true
# one column: the smallest of the six largest-column readings
ONECOL=$(awk -F'|' '$2 == 262144 { if (m == "" || $1 < m) m = $1 } END { print m + 0 }' <<<"$SIXOUT")
DECODED=$(awk -F'|' -v cap="$CAP" '$2 == 262144 && $1 > cap { n++ } END { print n + 0 }' <<<"$SIXOUT")
AFTERN=$(awk -F'|' '$1 == "after" { print $2 }' <<<"$SIXOUT")
AFTERB=$(awk -F'|' '$1 == "after" { print $3 }' <<<"$SIXOUT")
echo "-- six one-row statements: one column ${ONECOL} bytes; after them ${AFTERN:-?} contexts, ${AFTERB:-?} bytes"
check_num "premise: each of six statements in one transaction decoded a column past the cap" \
	"$DECODED" "6"
check "six statements in one transaction leave at most one column past the cap allocated (#2179)" \
	"$(awk -v a="${AFTERB:-x}" -v c="$ONECOL" 'BEGIN {
		if (a !~ /^[0-9]+$/ || c <= 0) print "not measured: after=[" a "] one column=[" c "]";
		else if (a + 0 <= 1.5 * c) print "within";
		else printf "%d bytes, %.2f columns of %d\n", a, a / c, c }')" "within"
check_num "the fetch cache's memory is released when its top-level statement ends (#2179)" \
	"${AFTERN:-x}" "0"
PASTCAP="(SELECT count(*) FROM pg_backend_memory_contexts
           WHERE name = 'columnar fetch column' AND total_bytes > $CAP)"
KEPTOUT="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -Atq -c "$FORCE_INDEX BEGIN; SELECT $PASTCAP, max(length(v)) FROM stmtcap WHERE id = 1001;
	SELECT 'after', $PASTCAP; COMMIT;" 2>/dev/null)" || true
echo "-- under the default, past the cap inside the statement and after it: $(echo $KEPTOUT)"
check "premise: under the default, the fetch decoded a column past the cap" \
	"$(awk -F'|' '$1 != "after" && $2 == 262144 { print $1 }' <<<"$KEPTOUT")" "1"
check_num "a column past the cap is not kept past its top-level statement (#2595)" \
	"$(awk -F'|' '$1 == "after" { print $2 }' <<<"$KEPTOUT")" "0"

# A DO block is a utility statement: the queries it runs end one level down,
# inside it, and leave the cache to it. When it returns, the cache goes. The
# premise reads the cache inside the DO block's own fetch, as the six above do,
# and hands it out through a setting.
DOOUT=$(q_last "$FORCE_INDEX SET pgcolumnar.fetch_cache_keep = 0; BEGIN;
	DO \$\$ DECLARE n bigint; l int;
	BEGIN
		SELECT $HELDQ, max(length(v)) INTO n, l FROM stmtcap WHERE id = 1001;
		PERFORM set_config('pgc.do_held', n || ',' || l, false);
	END \$\$;
	SELECT current_setting('pgc.do_held') || ';' || count(*) FROM pg_backend_memory_contexts
	 WHERE name = 'columnar fetch column'; COMMIT;")
echo "-- DO block: held inside it, value length; contexts after it: ${DOOUT:-?}"
check "premise: the DO block's fetch decoded a column past the cap" "${DOOUT%%;*}" "1,262144"
check_num "a DO block's fetches are released when the DO block ends (#2179)" "${DOOUT#*;}" "0"
# Under the default the DO block's narrow columns may be kept; its column past the cap is not.
DOKEPT=$(q_last "$FORCE_INDEX BEGIN;
	DO \$\$ DECLARE n bigint; l int;
	BEGIN
		SELECT $HELDQ, max(length(v)) INTO n, l FROM stmtcap WHERE id = 1001;
		PERFORM set_config('pgc.do_held', n || ',' || l, false);
	END \$\$;
	SELECT current_setting('pgc.do_held') || ';' || $PASTCAP; COMMIT;")
echo "-- DO block under the default: held inside it, value length; past the cap after it: ${DOKEPT:-?}"
check "premise: under the default, the DO block's fetch decoded a column past the cap" "${DOKEPT%%;*}" "1,262144"
check_num "a DO block's column past the cap is not kept past the DO block (#2595)" "${DOKEPT#*;}" "0"

# ---------------------------------------------------------------------------
# A function that runs a query per row, inside a statement that fetches past
# the cap (#2179 review).
#
# Each query the function runs ends inside the outer statement. Its end must not
# delete the cache under the outer statement, nor clear only the descriptors,
# which stranded a column per call: 20 rows held 734 MB within one statement on
# PG17 at #2179's first head. A deleted cache cannot corrupt the outer values,
# since a fetch copies what it returns, so the correctness arm is backed by a
# memory arm and a buffers arm.
#
# fetchwide() fetches one row of twowide by index, whose v decodes past the cap;
# the outer statement fetches stmtcap's wide values by index and calls it per row.
# The values must be heap's, no backend may die, and the cache, read inside the
# statement after its last row, may hold at most one column past the cap.
# ---------------------------------------------------------------------------
psql_run "CREATE OR REPLACE FUNCTION fetchwide(i int) RETURNS text LANGUAGE plpgsql AS \$\$
	DECLARE r text;
	BEGIN SELECT md5(v) INTO r FROM twowide WHERE id = i; RETURN r; END \$\$;
	CREATE OR REPLACE FUNCTION catlookup(i int) RETURNS int LANGUAGE plpgsql AS \$\$
	DECLARE r int;
	BEGIN SELECT count(*) INTO r FROM pg_class WHERE oid = i; RETURN r; END \$\$;" >/dev/null 2>&1
CRASH0=$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)
NESTED="SELECT $HELDQ, md5(string_agg(id || ':' || md5(v) || ':' || fetchwide(id), ',' ORDER BY id))
          FROM stmtcap WHERE id BETWEEN 1001 AND 1006"
check_num "premise: the outer statement of the per-row function is an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "$NESTED" | grep -c yes)" "1"
check_num "premise: the per-row function's query is an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "SELECT md5(v) FROM twowide WHERE id = 1001" | grep -c yes)" "1"
NESTOUT=$(q_last "$FORCE_INDEX $NESTED")
CRASH1=$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)
echo "-- per-row function: held past the cap ${NESTOUT%%|*}, crashes ${CRASH0:-?} -> ${CRASH1:-?}"
check_text "a function that fetches per row leaves the outer statement's wide values intact (#2179)" \
	"${NESTOUT#*|}" \
	"$(q "SELECT md5(string_agg(id || ':' || md5(v) || ':' || md5(v), ',' ORDER BY id))
	        FROM bigupd_h WHERE id BETWEEN 1001 AND 1006")"
check_num "no backend died running a function that fetches per row (#2179)" \
	"$(( ${CRASH1:-0} - ${CRASH0:-0} ))" "0"
check "a function that fetches per row strands no column past the cap (#2179)" \
	"$(awk -v n="${NESTOUT%%|*}" 'BEGIN {
		if (n !~ /^[0-9]+$/) print "not measured: [" n "]";
		else if (n + 0 <= 1) print "within";
		else print n " columns past the cap held" }')" "within"

# And the cache survives such a call. catlookup() runs a catalog query per row and
# fetches nothing columnar. When its end cleared or deleted the cache, the outer
# statement decoded its wide column again on every row: ten rows cost ten times
# one. Kept, they cost about one. A bound of 3 sits well clear of both.
PERROW="SELECT sum(length(v) + catlookup(id)) FROM stmtcap WHERE id BETWEEN 1001 AND"
check_num "premise: the outer statement of the per-row catalog query is an index scan" \
	"$(pgc_uses_row_fetch "$FORCE_INDEX" "$PERROW 1010" | grep -c yes)" "1"
P1=$(q_bufs "$PERROW 1001")
P10=$(q_bufs "$PERROW 1010")
echo "-- per-row catalog query buffers: 1 row = ${P1}, 10 rows = ${P10}"
check_num "premise: one row with a per-row catalog query touched a measurable number of buffers" \
	"$([ "${P1:-0}" -gt 100 ] && echo 1 || echo "no (${P1:-none} buffers)")" "1"
check_ratio "a function that runs a query per row leaves the outer statement's wide column cached (#2179)" \
	"$P10" "$P1" "3"

pgc_summary
