#!/usr/bin/env bash
#
# The index access methods docs/features.md CLAIMS must actually work.
#
# The page said "builds btree and hash indexes over a columnar table" for as long
# as it has existed. GiST and SP-GiST build and answer queries too, and a reader
# of that sentence concluded the opposite -- which is how this suite came to be
# written. A range column's overlap and containment queries have no other fast
# path: those operators never prune chunk groups on a scan (see
# docs/limitations.md, "Which predicates prune"), so an index is the whole story.
#
# IT READS THE DOCUMENT RATHER THAN CARRYING A LIST. A suite with its own copy of
# the list cannot see the page drift away from it, which is the defect this
# exists about. The precedent is doc_parallel_premise.sh, which extracts the
# published query from limitations.md for the same reason. The access methods are
# extracted from the backticked names in the sentence on features.md, and every
# name found is exercised here.
#
# SO ADDING A METHOD TO THE PAGE WITHOUT EVIDENCE TURNS THIS SUITE RED. A name
# with no probe below fails rather than being skipped: the claim would otherwise
# be published and untested, which is the state the page was already in.
#
# WHAT IS NOT CLAIMED. GIN and BRIN also BUILD on a columnar table. They are
# deliberately absent from the page and from this suite, because building is not
# the same as being usable and nobody has measured a plan that chooses them.
# Tracked separately; adding either to the page without a probe reddens this.
#
# AND THE HOLE THIS SUITE CANNOT CLOSE, NAMED RATHER THAN LEFT IMPLICIT. It reads
# ONE bullet. An exclusion written in a NEIGHBOURING bullet -- "spgist is not
# supported", stated on its own -- contradicts the claim and nothing here sees
# it. Widening the window is not the answer: every unrelated edit to the section
# would become a refusal. The refusal message asks the author to split the claim
# and the exclusion into separate sentences, and that instruction followed
# exactly produces the one arrangement this suite is blind to -- so the page says
# where an exclusion belongs instead. Reported by @OffgridwithJD, who noticed that
# the message was steering authors into the blind spot.
#
# Usage:  test/index_am_support.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

SRCROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FEATURES="$SRCROOT/docs/features.md"

ROWS="${PGC_INDEX_AM_ROWS:-20000}"

# The bullet the CREATE INDEX sentence lives in, as ONE normalised line.
claim_line() {
	awk '
		/CREATE INDEX. builds/ { grab = 1 }
		grab && NR > 1 && (/^$/ || (/^- / && !/CREATE INDEX. builds/)) { exit }
		grab { line = line " " $0 }
		END { gsub(/[ \t]+/, " ", line); sub(/^ /, "", line); print line }
	' "$FEATURES"
}

# THE CLAIM IS WHITELISTED, NOT SCREENED FOR NEGATIONS. The first version of this
# suite refused a window containing `not|never|except|...`, which @OffgridwithJD
# broke twice: once with the edit it was written for, and then with
#
#     ...and `gist` but NOT `spgist` indexes            refused, correctly
#     ...though `spgist` cannot be chosen               PASSED
#
# because `\bnot\b` has no word boundary before the `not` inside `cannot`. The
# fix is not another token. @OffgridwithJD's own correction is the reason: a
# denylist of negations is the losing game they had told me to avoid, one round
# at a time -- `isn'"'"'t`, `no longer`, `save for`, and finally a sentence that
# inverts the claim with no negation token in it at all.
#
# So the bullet has exactly ONE legitimate form and anything else is refused:
#
#     - `CREATE INDEX` builds `a`, `b` and `c` indexes over a columnar table.
#
# A page edit adding legitimate prose to that bullet is refused too, and that is
# the point: the refusal asks for its own sentence, which the page now gives it.
CLAIM_FORM='^- `CREATE INDEX` builds (`[a-z_]+`(, `[a-z_]+`)*( and `[a-z_]+`)?) indexes over a columnar table\.$'

# MATCHED WITH [[ =~ ]], NOT THROUGH A PIPE INTO `grep -q`. selftest/080 refuses
# that shape (#486): `grep -q` exits as soon as it has its answer, the writer
# takes EPIPE, and under `pipefail` the pipeline reports the pattern ABSENT
# whatever the string held -- always in the direction that sends someone looking
# for a defect that is not there. This file's own header cites that rule, and the
# first version of these two functions broke it twice anyway. harness_selftest
# caught it, which is the answer to why the rule is a suite and not a convention.
claim_matches() {	# 0 when the bullet is the one form this suite can read
	[[ "$(claim_line)" =~ $CLAIM_FORM ]]
}

claimed_ams() {
	claim_matches || return 0
	# `grep -o` reads to EOF and its OUTPUT is the answer rather than its exit
	# status, so it is not the shape above. Left as a pipeline deliberately.
	claim_line | grep -oE '`[a-z_]+`' | tr -d '`' | grep -v '^CREATE$'
}

AMS="$(claimed_ams | sort -u | tr '\n' ' ')"
AMS="${AMS% }"
echo "-- docs/features.md claims: ${AMS:-<nothing>}"

# THE EXTRACTOR IS A CLAIM TOO. An awk pattern that matches nothing prints
# nothing, and a loop over nothing passes every arm under it. Assert it found
# something before believing any result below.
# THE BULLET MUST HOLD THE CLAIM AND NOTHING ELSE, asserted FIRST because it is
# the premise that explains the other: a bullet this suite cannot read yields no
# names, so the names check below fails as a CONSEQUENCE. The pytest twin stops
# at its first failing assertion and would otherwise report only that. Everything below reads
# names and nothing reads prose, so a qualification written into the same bullet
# inverts the page'"'"'s meaning while every arm passes on the names it found.
CLAIM="$(claim_line)"
if claim_matches; then
	FORM="the claim and nothing else"
else
	FORM="unreadable"
	echo "-- refusing the claim bullet; it is not the one form this suite reads:"
	echo "--   $CLAIM"
	echo "-- expected: - \`CREATE INDEX\` builds \`a\`, \`b\` and \`c\` indexes over a columnar table."
	echo "-- this suite reads NAMES and cannot read prose. A method that does NOT work"
	echo "-- belongs in docs/limitations.md with its evidence, not in a bullet here:"
	echo "-- an exclusion outside the claim bullet is checked against nothing."
fi
check "the claim bullet holds the claim and nothing else" \
	"$FORM" "the claim and nothing else"

check "the features page names at least one index access method" \
	"$(awk -v n="$(claimed_ams | wc -l)" 'BEGIN { print (n + 0 > 0) ? "named" : "named-nothing" }')" \
	"named"


psql_run "DROP TABLE IF EXISTS iam;"
psql_run "CREATE TABLE iam (id int, txt text, span tstzrange) USING pgcolumnar;"
psql_run "INSERT INTO iam
	SELECT g, 'v' || g,
	       tstzrange(timestamptz '2020-01-01' + (g || ' minutes')::interval,
	                 timestamptz '2020-01-01' + ((g + 60) || ' minutes')::interval)
	FROM generate_series(1, $ROWS) g;"

check "premise: the fixture holds every row" \
	"$(q "SELECT count(*) FROM iam;" | tail -1)" "$ROWS"

# Each method's column, its operator, and the probe value. A method the page names
# and this table does not cover falls through to the failure below.
am_column()  { case "$1" in btree|hash) echo "id";; gist|spgist) echo "span";; *) echo "";; esac; }
am_predicate() {
	case "$1" in
		btree)  echo "id = 4242";;
		hash)   echo "id = 4242";;
		gist)   echo "span && tstzrange('2020-01-01 02:00','2020-01-01 03:00')";;
		spgist) echo "span @> timestamptz '2020-01-01 02:30'";;
		*)      echo "";;
	esac
}

# The scan path's answer, taken with no index in play, is the oracle. Comparing an
# index answer against a literal would pin today's fixture instead of the
# property, and the property is that the two paths agree.
for am in $AMS; do
	col="$(am_column "$am")"
	pred="$(am_predicate "$am")"

	check "premise: $am, which the page claims, has a probe in this suite" \
		"$([ -n "$col" ] && [ -n "$pred" ] && echo probed || echo "no probe")" \
		"probed"
	[ -n "$col" ] && [ -n "$pred" ] || continue

	psql_run "DROP INDEX IF EXISTS iam_probe;"
	built="$(q "CREATE INDEX iam_probe ON iam USING $am ($col); SELECT 'built';" | tail -1)"
	check "$am builds an index over a columnar table" "$built" "built"

	# THE ROWS, NOT THEIR NUMBER (#1339): an index that returned the wrong rows in the
	# right number agreed on count(*). Each side is md5(ids):count.
	want="$(q "SET enable_indexscan = off; SET enable_indexonlyscan = off;
		SET enable_bitmapscan = off;
		SELECT md5(string_agg(id::text, ',' ORDER BY id)) || ':' || count(*) FROM iam WHERE $pred;" | tail -1)"
	got="$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off;
		SELECT md5(string_agg(id::text, ',' ORDER BY id)) || ':' || count(*) FROM iam WHERE $pred;" | tail -1)"

	# THE ANSWER MUST BE NON-EMPTY as well as equal. Two paths that both return
	# nothing agree, and a predicate matching no row would satisfy the arm below
	# while exercising neither path.
	check "premise: the $am predicate matches rows at all" \
		"$(awk -v n="${want##*:}" 'BEGIN { print (n + 0 > 0) ? "matches" : "matches-nothing" }')" \
		"matches"

	check_text "$am answers its operator with the same rows the scan returns" "$got" "$want"
	# AND THE ANSWER CAME THROUGH THE INDEX (#1339). enable_seqscan = off is a price,
	# not a ban: a method the planner cannot use for this predicate leaves the table
	# scanned on both sides, and the two scans agree.
	check "$am answers through the index it built" \
		"$(n="$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off;
			EXPLAIN (COSTS OFF) SELECT id FROM iam WHERE $pred;" | grep -c 'iam_probe')"
		   [ "${n:-0}" -gt 0 ] && echo yes || echo no)" "yes"
done

psql_run "DROP INDEX IF EXISTS iam_probe;"

# THE OTHER HALF OF THE PAGE'S CLAIM, and the reason the range methods are on it.
# An overlap query has no scan-side pruning, so the index is not an optimisation
# here, it is the only fast path. This asserts the plan rather than the timing.
# Since #2108 the planner may reach it through a bitmap scan of the same index.
check "an overlap query reaches the row through a GiST index" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off;
		DROP INDEX IF EXISTS iam_probe;
		CREATE INDEX iam_probe ON iam USING gist (span);
		EXPLAIN (COSTS OFF) SELECT count(*) FROM iam
		 WHERE span && tstzrange('2020-01-01 02:00','2020-01-01 03:00');" |
		grep -cE 'Index (Only )?Scan using iam_probe|Bitmap Index Scan on iam_probe')" \
	"1"

# ---- a row that the index asks to check again (#2648) -----------------------------------
#
# A hash index, and a bitmap scan of one, ask the executor to check the key again on the
# row itself. The key is decoded for that check, in memory that is freed right after it.
# The row's other output expressions then reuse that memory. So each query below builds a
# new string first and reads the key after it. An error counts as the answer. No query
# reads a column behind the key: that decodes the whole row again, and hides the defect.
rchk() {	# rchk SETTINGS QUERY -> the last line of its output, or its error
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -AtqX \
		-c "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; $1" -c "$2" 2>&1 | grep -v '^$' | tail -n 1
}
psql_run "CREATE TABLE rck (id int, k text) USING pgcolumnar;
	INSERT INTO rck SELECT g, 'key-number-' || g FROM generate_series(1, 3000) g;
	CREATE INDEX rck_k ON rck USING hash (k); ANALYZE rck;
	CREATE TABLE rck_copy (x text, k text);"
BY_INDEX="SET enable_bitmapscan = off;"
BY_BITMAP="SET enable_indexscan = off;"
LOOK="SELECT repeat('Z', 11) || id, k FROM rck WHERE k = 'key-number-26'"
check "premise: the lookup of a text key uses the hash index, by an index scan and by a bitmap scan" \
	"$(for s in "$BY_INDEX" "$BY_BITMAP"; do
		env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -AtqX \
			-c "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; $s" -c "EXPLAIN (COSTS OFF) $LOOK" |
			grep -oE 'Index Scan using rck_k|Bitmap Index Scan on rck_k'
	   done | tr '\n' ',')" "Index Scan using rck_k,Bitmap Index Scan on rck_k,"
check "a text key read through a hash index is the stored text" \
	"$(rchk "$BY_INDEX" "$LOOK")" "ZZZZZZZZZZZ26|key-number-26"
check "a text key read through a bitmap scan that checks each row again is the stored text" \
	"$(rchk "$BY_BITMAP" "$LOOK")" "ZZZZZZZZZZZ26|key-number-26"
check "a text key that INSERT ... SELECT reads through a hash index is stored unchanged" \
	"$(rchk "$BY_INDEX" "INSERT INTO rck_copy SELECT repeat('Z', 11) || id, k FROM rck WHERE k = 'key-number-26' RETURNING x || '|' || k")" \
	"ZZZZZZZZZZZ26|key-number-26"
check "3000 text keys looked up in turn through a hash index all come back as stored" \
	"$(rchk "$BY_INDEX SET enable_hashjoin = off; SET enable_mergejoin = off;" \
		"SELECT count(*) || ':' || count(*) FILTER (WHERE s.x = 'ZZZZZZZZZZZ' || g AND s.k = 'key-number-' || g)
		   FROM generate_series(1, 3000) g, LATERAL (SELECT repeat('Z', 11) || id AS x, k FROM rck WHERE k = 'key-number-' || g OFFSET 0) s")" \
	"3000:3000"

# The slot keeps a row's decoded values until its next row, and no longer. One session reads
# 3000 rows of 1000 bytes and then asks what its open scan still holds.
psql_run "CREATE TABLE rcw (id int, w text) USING pgcolumnar;
	INSERT INTO rcw SELECT g, repeat(md5(g::text), 32) FROM generate_series(1, 3000) g;
	CREATE INDEX rcw_id ON rcw (id); ANALYZE rcw;"
RCW="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -AtqX 2>&1 <<-'SQL' | tail -n 1
	SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	BEGIN;
	DECLARE c NO SCROLL CURSOR FOR SELECT length(w) FROM rcw WHERE id > 0;
	MOVE 2999 IN c;
	SELECT CASE WHEN count(*) = 0 THEN 'no such memory' WHEN sum(total_bytes) < 65536 THEN 'less than 64 kB'
	            ELSE sum(total_bytes)::text END
	  FROM pg_backend_memory_contexts WHERE name = 'columnar slot values';
SQL
)"
check "an index scan that has read 3000 rows holds the decoded values of one row" "$RCW" "less than 64 kB"

# A slot that is dropped takes its values with it. An exclusion constraint makes and drops
# one for each conflicting row, inside one statement. A trigger that runs before the
# statement ends counts what is left. The table's rows show that every row did conflict.
psql_run "CREATE TABLE rcx (id int, k text, EXCLUDE USING hash (k WITH =)) USING pgcolumnar;
	INSERT INTO rcx SELECT g, 'key-number-' || g FROM generate_series(1, 2000) g;
	CREATE TABLE rcx_seen (n int);
	CREATE FUNCTION rcx_count() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN
		INSERT INTO rcx_seen SELECT count(*) FROM pg_backend_memory_contexts WHERE name = 'columnar slot values';
		RETURN NULL; END \$\$;
	CREATE TRIGGER rcx_after AFTER INSERT ON rcx FOR EACH STATEMENT EXECUTE FUNCTION rcx_count();
	INSERT INTO rcx SELECT g, 'key-number-' || g FROM generate_series(1, 2000) g ON CONFLICT DO NOTHING;"
check "premise: every one of the 2000 rows conflicted, so the insert wrote none" "$(q "SELECT count(*) || ' rows, highest ' || max(id) || ', ids ' || count(DISTINCT id) FROM rcx")" \
	"2000 rows, highest 2000, ids 2000"
check "after 2000 rows conflicted with an exclusion constraint, their slots hold no decoded values" \
	"$(q "SELECT (SELECT count(*) FROM rcx) || ' rows, ' || CASE WHEN n < 10 THEN 'fewer than 10 left' ELSE n || ' left' END FROM rcx_seen")" \
	"2000 rows, fewer than 10 left"

pgc_summary
