#!/usr/bin/env bash
#
# pgColumnar #2487: the maintenance daemon reclusters on exactly the declared key,
# whatever characters its column names hold.
#
# The daemon read a table's key as array_to_string(sort_key, ',') and handed it to
# recluster as VARIADIC string_to_array(<that>, ',')::name[]. A column whose name
# holds a comma did not survive the round trip: a table keyed on the one column
# "c,d" was reclustered on the two other columns c and d, and recorded as sorted on
# {c,d}. Measured on PG 18 at 3268934d. The daemon now passes the array's own text
# form, quoted as a literal and cast back to name[], so no name is re-split.
#
# Four arms, each a pair of twins built and decayed identically:
#
#   comma     key ("c,d"), the issue's case. Beside it are plain columns c and d,
#             which are what the split named.
#   quote     key ("q""x"). The split never broke this one; an array text form
#             handed over without its quoting does, so it guards the fix.
#   multi     key ("c,d", a): a comma name mixed with a plain one.
#   hilbert   the same key on the Hilbert curve, so the recluster_hilbert dispatch
#             carries the key the same way.
#
# av_<arm> is left decayed for the daemon. ref_<arm> is the CONTROL: reclustered
# by hand with the same key, by an explicit pgcolumnar.recluster (or
# recluster_hilbert) call, while the daemon is still off. Each arm then asserts
# that the daemon folded av_<arm>'s tail, kept its declared key, and laid it out
# row for row as the hand recluster laid out ref_<arm>. ref_<arm> has no tail, so
# the daemon has no reason to touch it, and its layout is asserted unchanged
# across the window: a daemon that reclustered both on the wrong key would make
# them agree.
#
# max_parallel_workers_per_gather=0: the scan-order digest is a claim about the
# physical layout, and a parallel plan interleaves workers' output.
#
# Usage:  test/autovacuum_sort_key.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
export PGC_EXTRA_CONF="pgcolumnar.autovacuum_naptime=2
pgcolumnar.autovacuum_compact_threshold=0.2
pgcolumnar.autovacuum_recluster_threshold=0.05
max_parallel_workers_per_gather=0"
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# stripe_row_limit decides the group count: 20,000 rows at 1,000 a stripe is 20
# groups, and the 5,000-row tail is 5 more.
SR=1000
CG=500
POLL=20   # polls of 2 s for the daemon, several naptimes

skey()     { q "SELECT coalesce(sort_key::text, '<NULL>') FROM pgcolumnar.sort_status('$1');"; }
skind()    { q "SELECT coalesce(sorted_kind, '<NULL>') FROM pgcolumnar.sort_status('$1');"; }
appended() { q "SELECT appended_groups FROM pgcolumnar.sort_status('$1');"; }
scanorder(){ pgc_seq_hash "SELECT * FROM $1"; }

# A digest is a measurement only when it is not one of lib.sh's sentinels: two
# failed reads must not compare equal, nor differ.
measured() { case "$1" in '' | QUERY_ERROR.* | EMPTY) return 1 ;; esac; return 0; }
same() {	# same A B -> same | DIFFERENT | UNMEASURED[...]
	measured "$1" || { printf 'UNMEASURED[a=%s]\n' "$1"; return; }
	measured "$2" || { printf 'UNMEASURED[b=%s]\n' "$2"; return; }
	if [ "$1" = "$2" ]; then echo same; else echo DIFFERENT; fi
}

# The SQLSTATE a statement raises, or "noerror".
sqlstate() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -q -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1 >/dev/null)"
	if [ -z "$out" ]; then echo noerror; return; fi
	sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1
}

mk() {	# mk TABLE -- 20 groups of the same rows in every table
	psql_run "CREATE TABLE $1 (id int, a int, \"c,d\" int, c int, d int, \"q\"\"x\" int) USING pgcolumnar;"
	psql_run "SELECT pgcolumnar.set_options('$1', stripe_row_limit => $SR, chunk_group_row_limit => $CG);"
	psql_run "INSERT INTO $1 SELECT g, g % 13, (g * 2654435761)::bigint % 1000, g % 97,
	          (g * 7) % 101, (g * 40503)::bigint % 1000 FROM generate_series(1, 20000) g;"
}
decay() {	# decay TABLE -- the 25% appended tail
	psql_run "INSERT INTO $1 SELECT g, g % 13, (g * 2654435761)::bigint % 1000, g % 97,
	          (g * 7) % 101, (g * 40503)::bigint % 1000 FROM generate_series(20001, 25000) g;"
}

ARMS="comma quote multi hilbert"
declare -A ARGS KEY CURVE
ARGS[comma]="'c,d'";            KEY[comma]='{"c,d"}';         CURVE[comma]=zorder
ARGS[quote]="'q\"x'";           KEY[quote]='{"q\"x"}';        CURVE[quote]=zorder
ARGS[multi]="'c,d', 'a'";       KEY[multi]='{"c,d",a}';       CURVE[multi]=zorder
ARGS[hilbert]="'c,d', 'a'";     KEY[hilbert]='{"c,d",a}';     CURVE[hilbert]=hilbert
verb() { [ "${CURVE[$1]}" = hilbert ] && echo "pgcolumnar.$2_hilbert" || echo "pgcolumnar.$2"; }

# The premise behind every scan-order comparison below: the digest must be able
# to fail on row order. Without it the layout arms could pass by construction.
pgc_check_ordered_oracle

check "premise: the maintenance launcher is running" \
	"$(q "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'pgcolumnar autovacuum launcher';")" "1"
check "premise: the daemon is off while the fixtures are built" "$(q "SHOW pgcolumnar.autovacuum;")" "off"

declare -A REF_SEQ PRE
for arm in $ARMS; do
	mk "av_$arm"; mk "ref_$arm"
	psql_run "SELECT $(verb "$arm" cluster)('av_$arm', ${ARGS[$arm]});"
	psql_run "SELECT $(verb "$arm" cluster)('ref_$arm', ${ARGS[$arm]});"
	decay "av_$arm"; decay "ref_$arm"

	check "premise: $arm: av_$arm records its declared key and curve" \
		"$(skey "av_$arm") $(skind "av_$arm")" "${KEY[$arm]} ${CURVE[$arm]}"
	check "premise: $arm: the daemon will find av_$arm due a recluster and not a compaction" \
		"$(q "SELECT recluster_due::text || '/' || compact_rewrite_due::text FROM pgcolumnar.maintenance_due('av_$arm', 0.2, 0.05);")" \
		"true/false"

	# THE CONTROL: an explicit call with the same key, before the daemon runs.
	check "control: $arm: an explicit recluster on the same key runs" \
		"$(sqlstate "SELECT $(verb "$arm" recluster)('ref_$arm', ${ARGS[$arm]});")" "noerror"
	check_num "control: $arm: the explicit recluster folded ref_$arm's tail" "$(appended "ref_$arm")" "0"
	check "control: $arm: the explicit recluster kept the declared key and curve" \
		"$(skey "ref_$arm") $(skind "ref_$arm")" "${KEY[$arm]} ${CURVE[$arm]}"

	REF_SEQ[$arm]="$(scanorder "ref_$arm")"
	PRE[$arm]="$(same "$(scanorder "av_$arm")" "${REF_SEQ[$arm]}")"
	check "premise: $arm: av_$arm is not laid out as ref_$arm before the daemon runs" \
		"${PRE[$arm]}" "DIFFERENT"
done

psql_run "ALTER SYSTEM SET pgcolumnar.autovacuum = on;"
q "SELECT pg_reload_conf();" >/dev/null
check "the daemon is now on" "$(q "SHOW pgcolumnar.autovacuum;")" "on"

for _ in $(seq 1 "$POLL"); do
	sleep 2
	left="$(q "SELECT sum(appended_groups) FROM unnest(ARRAY['av_comma','av_quote','av_multi','av_hilbert']) t,
	           pgcolumnar.sort_status(t::regclass);")"
	[ "$left" = "0" ] && break
done
psql_run "ALTER SYSTEM SET pgcolumnar.autovacuum = off;"
q "SELECT pg_reload_conf();" >/dev/null
sleep 3   # a pass already under way finishes

for arm in $ARMS; do
	check_num "$arm: the daemon reclustered av_$arm (its appended tail folded to 0)" \
		"$(appended "av_$arm")" "0"
	check "$arm: the daemon kept av_$arm's declared key and curve" \
		"$(skey "av_$arm") $(skind "av_$arm")" "${KEY[$arm]} ${CURVE[$arm]}"
	if [ "${PRE[$arm]}" = "DIFFERENT" ]; then
		check "$arm: the daemon laid av_$arm out row for row as the explicit recluster laid out ref_$arm" \
			"$(same "$(scanorder "av_$arm")" "${REF_SEQ[$arm]}")" "same"
	else
		check_unrunnable "$arm: the daemon laid av_$arm out row for row as the explicit recluster laid out ref_$arm" \
			UNMET_PRECONDITION "av_$arm already compared [${PRE[$arm]}] with ref_$arm before the daemon ran"
	fi
	check "control: $arm: the daemon left ref_$arm alone" \
		"$(same "$(scanorder "ref_$arm")" "${REF_SEQ[$arm]}")" "same"
done

pgc_summary
