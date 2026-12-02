#!/usr/bin/env bash
#
# pgColumnar: VACUUM bounds the visibility-map fork by the table's rows, not by
# its highest row number (#2313).
#
# The VM holds two bits per SYNTHETIC block (row number / 291), and a bit for
# block B lives on VM page B / 32672. Before #2313 lazy VACUUM set a bit for every
# block an all-visible row group covers, so the fork reached the highest such
# block: 1300 rows with one row group past a gap of row numbers gave a 529 MB fork.
# Now VACUUM sets bits only below a bound of max(1, ceil(64 * (ceil(rows / 291) + 1)
# / 32672)) VM pages, and truncates a fork already past it (WAL-logged, under a
# conditional AccessExclusiveLock, skipped by VACUUM (TRUNCATE false)).
#
# A MISSING BIT IS SAFE, A WRONG BIT IS NOT. An index-only scan answers from the
# index only where the bit is set, and fetches the row elsewhere, a block past
# the fork's end included. So the arms are five kinds:
#
#   size     the issue's fixture: the fork after VACUUM is one page;
#   answers  index-only scans equal a sequential scan, by md5, on that table;
#   kept     the bound does not switch the VM off: dense blocks still give
#            0 heap fetches (the over-application mutant, bound 0, is red here);
#   shrink   a fork already past the bound shrinks to it, and keeps its low bits;
#   no wrong bit  a delete and an insert committed after VACUUM, from another
#            session, leave index-only scans equal to a sequential scan.
#
# NOT HERE: that the truncation is WAL-logged. It needs a crash restart, which
# this harness's cluster does not do; the PR for #2313 measured it by hand (an
# immediate stop after the truncating VACUUM, and the fork came back at 8 kB;
# without the record it came back at 3061 pages).
#
# THE GAP IS MADE BY #2299's TEST HOOK, pgcolumnar.reserve_row_numbers_test,
# not by the issue's single-row commits. Since #2299 a writer gives back the row
# numbers it did not use, so neither 300 single-row commits nor 300 inserts rolled
# back to a savepoint leave a gap any more (the second was this suite's first
# fixture; measured on #2299's merge, its highest block was 310). Gaps still
# happen (writers whose row groups overlap in time), but not on demand, so the
# hook moves the next row number to block 2,200,000,000 directly. The premise
# below reads the highest ctid, so a change to that is a named premise failure
# rather than an arm that silently measures a small table.
#
# VACUUM IS RETRIED UNTIL THE MEASURED BLOCKS ARE ALL-VISIBLE (#1875), as in
# vm_clear_on_renumber.sh: a session in this database with an older snapshot
# holds back the horizon VACUUM marks against. Those three checks are arms, not
# premises: they read the bits, so a bound that sets none (0 pages) reddens them.
#
# Usage:  test/vacuum_vm_size.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# premise: the arithmetic is for 8 kB blocks (291 row numbers per synthetic
# block, 32672 blocks per VM page).
PGC_BLOCK_SIZE="$(q "SELECT current_setting('block_size');")"
if [ "$PGC_BLOCK_SIZE" != "8192" ]; then
	echo "PREMISE FAILED: block_size is [$PGC_BLOCK_SIZE]; these arms are written for 8192" >&2
	exit 1
fi
SPAN=291
blk_of() { echo $(( $1 / SPAN )); }
vis() { q "SELECT pgcolumnar.vm_is_visible('$1', $2);"; }
vm_bytes() { q "SELECT pg_relation_size('$1', 'vm');"; }

# qi SQL: a scalar with an index-only scan forced, and the columnar custom
# scan, which would otherwise take the table, off. qh SQL: the same with every
# index path off, so the answer comes from the table itself.
qi() {
	env PGOPTIONS="-c enable_seqscan=off -c enable_bitmapscan=off -c enable_indexscan=off -c pgcolumnar.enable_custom_scan=off" \
		PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>/dev/null || true
}
qh() {
	env PGOPTIONS="-c enable_indexscan=off -c enable_indexonlyscan=off -c enable_bitmapscan=off" \
		PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -c "$1" 2>/dev/null || true
}

# The ids of REL in [LO, HI], hashed. ios_md5 reads them through an index-only
# scan, heap_md5 through the table.
ids_sql() { echo "SELECT md5(coalesce(string_agg(id::text, ',' ORDER BY id), '')) FROM (SELECT id FROM $1 WHERE id BETWEEN $2 AND $3 ORDER BY id) s"; }
ios_md5() { qi "$(ids_sql "$1" "$2" "$3");"; }
heap_md5() { qh "$(ids_sql "$1" "$2" "$3");"; }

# plan_of REL LO HI -> "ios" when the ids query above runs as an Index Only Scan
# on REL, else the plan's first node line.
plan_of() {
	local p
	p="$(qi "EXPLAIN (COSTS OFF) $(ids_sql "$1" "$2" "$3");")"
	if grep -q "Index Only Scan using .* on $1\b" <<<"$p"; then echo "ios"; else echo "${p%%$'\n'*}"; fi
}

# fetches REL LO HI -> the Heap Fetches of an index-only scan of ids in [LO, HI],
# or the plan when there is no such line.
fetches() {
	local p
	p="$(qi "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(id) FROM $1 WHERE id BETWEEN $2 AND $3;")"
	if [[ "$p" =~ Heap\ Fetches:\ ([0-9]+) ]]; then echo "${BASH_REMATCH[1]}"; else echo "no heap fetches line: ${p//$'\n'/ | }"; fi
}

VAC_TRIES=100
vacuum_until_visible() {
	local rel=$1 n=0 b miss
	shift
	while [ "$n" -lt "$VAC_TRIES" ]; do
		[ "$n" -gt 0 ] && sleep 0.2
		psql_run "VACUUM $rel;" >&2
		n=$(( n + 1 ))
		miss=""
		for b in "$@"; do
			[ "$(vis "$rel" "$b")" = "t" ] || miss="$miss $b"
		done
		[ -z "$miss" ] && { echo "yes"; return; }
	done
	echo "no (after $n VACUUMs of $rel, blocks [${miss# }] of [$*] still not all-visible; xmin holders in this database: $(q "SELECT coalesce(string_agg(backend_type || ' pid ' || pid || ' xmin ' || backend_xmin, ', '), 'none') FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND backend_xmin IS NOT NULL;"))"
}

# ---------------------------------------------------------------------------
# Part 1: the issue's table. 2000 dense rows, a gap past block 2 billion, then
# one row group of 1000 rows. 3000 rows bound the fork at one page.
# ---------------------------------------------------------------------------

psql_run "CREATE TABLE gv (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "INSERT INTO gv SELECT g, 'low' FROM generate_series(1, 2000) g;"
psql_run "SELECT pgcolumnar.reserve_row_numbers_test('gv', 291 * 2200000000::bigint);"
psql_run "INSERT INTO gv SELECT g, 'high' FROM generate_series(100001, 101000) g;"

check "premise: the gapped table holds 3000 rows" "$(q "SELECT count(*) FROM gv;")" "3000"
GV_TOP_BLK="$(q "SELECT max((ctid::text::point)[0])::bigint FROM gv;")"
check "premise: the gapped table's highest row lies past synthetic block 1000000000" \
	"$([ "${GV_TOP_BLK:-0}" -gt 1000000000 ] 2>/dev/null && echo yes || echo "no [$GV_TOP_BLK]")" "yes"

# Blocks 1..5 hold row numbers 291..1745, all in the low row group.
check "a VACUUM of gv set its low blocks all-visible within the retry budget" \
	"$(vacuum_until_visible gv 1 5)" "yes"

# THE ISSUE. On main this fork is about 530 MB (two bits per block up to block
# 2.2 billion). The bound for 3000 rows is one VM page.
check_num "VACUUM leaves the gapped table's VM fork at one page" "$(vm_bytes gv)" "8192"

check "premise: the gapped table's reads use an Index Only Scan" \
	"$(plan_of gv 1 200000)" "ios"
GV_HEAP0="$(heap_md5 gv 1 200000)"
check_text "an index-only scan of the gapped table returns what a sequential scan returns" \
	"$(ios_md5 gv 1 200000)" "$GV_HEAP0"

# The cost of the bound, pinned rather than hidden: every row past it is fetched.
# On main this reads 127, the two partly covered end blocks.
check_num "the gapped table's rows past the bound are fetched, one heap fetch per row" \
	"$(fetches gv 100001 101000)" "1000"

# The bound keeps the bits below it, in the same table.
check_num "the gapped table's low blocks keep their bits: 0 heap fetches" \
	"$(fetches gv 300 1700)" "0"

# ---------------------------------------------------------------------------
# Part 2: a dense table keeps its VM. The over-application control.
# ---------------------------------------------------------------------------

psql_run "CREATE TABLE dv (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "INSERT INTO dv SELECT g, 'd' FROM generate_series(1, 30000) g;"
check "a VACUUM of dv set its blocks all-visible within the retry budget" \
	"$(vacuum_until_visible dv "$(blk_of 1000)" "$(blk_of 29000)")" "yes"
check "premise: the dense table's reads use an Index Only Scan" \
	"$(plan_of dv 1 40000)" "ios"
check_num "a dense table's index-only scan makes 0 heap fetches after VACUUM" \
	"$(fetches dv 1000 29000)" "0"

# ---------------------------------------------------------------------------
# Part 3: a fork already past the bound shrinks, and keeps its low bits.
# ---------------------------------------------------------------------------
#
# pgcolumnar.vm_selftest sets one bit at block 100,000,000, which extends the
# fork to page 3060, the shape a VACUUM before #2313 left (no row is there, so no
# scan reads that bit).

psql_run "CREATE TABLE sv (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "INSERT INTO sv SELECT g, 's' FROM generate_series(1, 30000) g;"
check "a VACUUM of sv set its blocks all-visible within the retry budget" \
	"$(vacuum_until_visible sv "$(blk_of 1000)" "$(blk_of 29000)")" "yes"
SV_SET="$(q "SELECT pgcolumnar.vm_selftest('sv', 100000000);")"
check "premise: a bit set at block 100000000 grew sv's VM fork to 3061 pages" \
	"$SV_SET $(vm_bytes sv)" "t $(( 3061 * 8192 ))"

psql_run "VACUUM (TRUNCATE false) sv;"
check_num "VACUUM (TRUNCATE false) leaves the oversized fork alone" "$(vm_bytes sv)" "$(( 3061 * 8192 ))"

# The shrinking VACUUM takes AccessExclusiveLock, which at wal_level >= replica is
# WAL-logged for standbys and assigns an xid. Taken while the backend still
# carried PROC_IN_VACUUM, that tripped pgcolumnar_leave_lazy_vacuum's assert and
# aborted the server on every --enable-cassert build (jdatcmd's review of #2316).
# A release build has no assert, so the crash count is what a cassert CI leg
# reads; the premise pins the wal_level that makes the lock logged.
crashes() {
	# grep -c prints 0 itself when nothing matches, and then exits 1
	pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true
}
check "premise: the server runs at wal_level replica or above, so the shrink's lock is WAL-logged" \
	"$(q "SELECT current_setting('wal_level') IN ('replica', 'logical');")" "t"
crashes_before_shrink="$(crashes)"
psql_run "VACUUM sv;"
check "no backend was terminated by a signal during the shrinking VACUUM" \
	"$(( $(crashes) - crashes_before_shrink ))|$(q "SELECT 1;")" "0|1"
check_num "VACUUM shrinks the oversized fork to one page" "$(vm_bytes sv)" "8192"
check "the shrunk fork no longer reports block 100000000 all-visible" "$(vis sv 100000000)" "f"
check "premise: the shrunk table's reads use an Index Only Scan" \
	"$(plan_of sv 1 40000)" "ios"
check_num "the shrunk table's index-only scan still makes 0 heap fetches" \
	"$(fetches sv 1000 29000)" "0"

# ---------------------------------------------------------------------------
# Part 4: no wrong bit. A delete and an insert committed after VACUUM, each from
# its own session, then index-only scans against a sequential scan. Every delete
# below hits blocks whose bits are set (gv's ids 600..650 are in block 2), so a
# writer that stopped clearing bits would leave the deleted ids in the
# index-only answer; the high ids of gv are past the bound and have no bit.
# ---------------------------------------------------------------------------

psql_run "DELETE FROM dv WHERE id BETWEEN 2000 AND 2100;"
psql_run "INSERT INTO dv SELECT g, 'n' FROM generate_series(30001, 30500) g;"
psql_run "DELETE FROM gv WHERE id BETWEEN 600 AND 650 OR id BETWEEN 100001 AND 100100;"
psql_run "INSERT INTO gv SELECT g, 'n' FROM generate_series(101001, 101300) g;"
psql_run "DELETE FROM sv WHERE id BETWEEN 5000 AND 5050;"
psql_run "INSERT INTO sv SELECT g, 'n' FROM generate_series(30001, 30500) g;"

check "premise: the writes after VACUUM changed the three tables" \
	"$(q "SELECT (SELECT count(*) FROM dv) || ' ' || (SELECT count(*) FROM gv) || ' ' || (SELECT count(*) FROM sv);")" \
	"30399 3149 30449"
check_text "after a delete and an insert, the dense table's index-only scan returns what a sequential scan returns" \
	"$(ios_md5 dv 1 40000)" "$(heap_md5 dv 1 40000)"
check_text "after a delete and an insert, the gapped table's index-only scan returns what a sequential scan returns" \
	"$(ios_md5 gv 1 200000)" "$(heap_md5 gv 1 200000)"
check_text "after a delete and an insert, the shrunk table's index-only scan returns what a sequential scan returns" \
	"$(ios_md5 sv 1 40000)" "$(heap_md5 sv 1 40000)"


# ---------------------------------------------------------------------------
# Part 5 (jdatcmd's review): the bound holds without the truncation, and the
# truncation never waits.
#
# W13, the setter with no bound, still passed every arm above: a plain VACUUM
# set the high bits and then cut the fork back. VACUUM (TRUNCATE false), the
# vacuum_truncate reloption, or a VACUUM whose conditional lock is busy keeps
# them. tv: 1000 dense rows, a gap past one VM page, then 500 rows, so its
# high group covers a block past the bound.
# ---------------------------------------------------------------------------

vacuum_nt_until_visible() {	# vacuum_nt_until_visible REL BLOCK...: as vacuum_until_visible, VACUUM (TRUNCATE false)
	local rel=$1 n=0 b miss
	shift
	while [ "$n" -lt "$VAC_TRIES" ]; do
		[ "$n" -gt 0 ] && sleep 0.2
		psql_run "VACUUM (TRUNCATE false) $rel;" >&2
		n=$(( n + 1 ))
		miss=""
		for b in "$@"; do
			[ "$(vis "$rel" "$b")" = "t" ] || miss="$miss $b"
		done
		[ -z "$miss" ] && { echo "yes"; return; }
	done
	echo "no (after $n VACUUMs of $rel, blocks [${miss# }] still not all-visible)"
}
psql_run "CREATE TABLE tv (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "INSERT INTO tv SELECT g, 'low' FROM generate_series(1, 1000) g;"
psql_run "SELECT pgcolumnar.reserve_row_numbers_test('tv', 20000000);"
psql_run "INSERT INTO tv SELECT g, 'high' FROM generate_series(100001, 100500) g;"
TV_TOP_BLK="$(q "SELECT max((ctid::text::point)[0])::bigint FROM tv;")"
check "premise: tv's high rows lie past one VM page of blocks (32672)" \
	"$([ "${TV_TOP_BLK:-0}" -gt 32672 ] 2>/dev/null && echo yes || echo "no [$TV_TOP_BLK]")" "yes"
check "premise: VACUUM (TRUNCATE false) sets tv's low blocks all-visible within the retry budget" \
	"$(vacuum_nt_until_visible tv 1 2)" "yes"
check_num "VACUUM (TRUNCATE false) keeps tv's VM fork within the bound, one page" "$(vm_bytes tv)" "8192"

# W2, an unconditional lock before the truncation, waited behind any reader.
# A REPEATABLE READ session holds wv open while VACUUM runs on its oversized
# fork: VACUUM returns at once and leaves the fork; once the reader is gone the
# next VACUUM shrinks it.
psql_run "CREATE TABLE wv (id int PRIMARY KEY, v text) USING pgcolumnar;"
psql_run "INSERT INTO wv SELECT g, 'w' FROM generate_series(1, 30000) g;"
check "premise: a VACUUM of wv set its blocks all-visible within the retry budget" \
	"$(vacuum_until_visible wv 1 100)" "yes"
psql_run "SELECT pgcolumnar.vm_selftest('wv', 100000000);" >/dev/null
check_num "premise: a bit set at block 100000000 grew wv's VM fork to 3061 pages" "$(vm_bytes wv)" "$(( 3061 * 8192 ))"
( env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-c "BEGIN ISOLATION LEVEL REPEATABLE READ; SET application_name = 'vvs_reader'; SELECT count(*) FROM wv; SELECT pg_sleep(60); COMMIT;" \
	>/dev/null 2>&1 ) &
reader=$!
for _w in $(seq 1 100); do
	[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE a.application_name = 'vvs_reader' AND l.relation = 'wv'::regclass AND l.granted;")" = "1" ] && break
	sleep 0.1
done
check "premise: a REPEATABLE READ reader holds wv open" \
	"$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE a.application_name = 'vvs_reader' AND l.relation = 'wv'::regclass AND l.granted;")" "1"
wv_vac="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "SET statement_timeout = '10s';" -c "VACUUM wv;" 2>&1 \
	| grep -oE 'ERROR: +[0-9A-Z]{5}' | grep -oE '[0-9A-Z]{5}$' || true)"
check "with a reader holding wv open, VACUUM returns without waiting and leaves the fork" \
	"${wv_vac:-ok}|$(vm_bytes wv)" "ok|$(( 3061 * 8192 ))"
q "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'vvs_reader';" >/dev/null
wait "$reader" 2>/dev/null
psql_run "VACUUM wv;"
check_num "once the reader is gone, the next VACUUM shrinks wv's fork to one page" "$(vm_bytes wv)" "8192"

pgc_summary
