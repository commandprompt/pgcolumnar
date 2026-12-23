#!/usr/bin/env bash
#
# pgColumnar #2434: what a hostile Iceberg table, or a hostile REST catalog, can
# make one backend hold or do is bounded by what the scan reads, not by how
# often the metadata repeats itself.
#
# Measured on main before the fix, from KB to MB of input:
#  1. a manifest list naming one manifest K times held K times its decoded
#     entries for the whole walk (0.88 GB a listing of a 5.5 MB manifest);
#  2. every deletion vector was decoded and kept, to the 16M-position cap,
#     whether or not its data file was scanned and whatever that file's row
#     count: 125 KB of vectors held 4.2 GB;
#  3. each deletion vector re-read and re-parsed its whole Puffin file, so K
#     vectors in one file cost K times the file (4000 took 60 s);
#  4. metadata.json and a REST loadTable reply, capped at 64 MiB of text,
#     inflated about 88 times as jsonb with no check for interrupts: 22M empty
#     arrays peaked at 5.6 GB, and 60 MB of zeros raised XX000;
#  5. a delete file listed K times was read and kept K times.
#
# The tables are generated here, at test time, by
# test/fixtures/iceberg/gen_hostile_metadata.py; its header is the oracle. The
# memory arms read VmHWM from /proc for a backend opened for that one statement,
# before and after it, as iceberg_pos_delete_memory does: VmHWM is monotone, so
# the peak cannot be missed. Each claim is relative to a control that reads the
# same data file, so the subtraction or the ratio leaves what the hostile part
# costs. The DEBUG1 lines the scan prints count what it read, which no amount of
# memory noise moves.
#
# Usage:  test/iceberg_hostile_metadata.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null ||
	pgc_skip pyarrow "pyarrow not available; the hostile-metadata suite builds its tables with it"

q() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -XAt -c "$1" 2>&1
}
q1() { q "$1" | tail -1; }

SRV_PID=""
hm_teardown() {
	[ -n "$SRV_PID" ] && kill "$SRV_PID" 2>/dev/null
	pgc_teardown
}
trap hm_teardown EXIT INT TERM

DEST="$PGC_WORKDIR/hostile"; rm -rf "$DEST"; mkdir -p "$DEST"; chmod 755 "$DEST"
declare -A FACT
while IFS=$'\t' read -r _k _v; do FACT[$_k]="$_v"; done \
	< <(python3 "$PGC_SRCDIR/test/fixtures/iceberg/gen_hostile_metadata.py" "$DEST" 2>"$PGC_WORKDIR/hostile.err")
chmod -R a+rX "$DEST"
MDIR="$DEST/db/t/metadata"
COLS="AS t(id bigint)"

scan_sql() { echo "SELECT count(*) FROM pgcolumnar.iceberg_scan('$MDIR/$1.metadata.json') $COLS"; }
ids() { q1 "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM pgcolumnar.iceberg_scan('$MDIR/$1.metadata.json') $COLS"; }

# refusal SQL PHRASE -> the SQLSTATE when SQL is refused with PHRASE in its
# message; "SQLSTATE (another refusal: MESSAGE)" when something else refused it;
# "no error (FIRST LINE)" when it ran
refusal() {
	local out st msg
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
\\set VERBOSITY verbose
$1;
SQLEOF
)"
	st="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): .*/\1/p' <<<"$out" | head -1)"
	msg="$(sed -n 's/^ERROR:  [0-9A-Z]\{5\}: //p' <<<"$out" | head -1)"
	if [ -z "$st" ]; then echo "no error ($(head -1 <<<"$out"))"
	else case "$msg" in *"$2"*) echo "$st" ;; *) echo "$st (another refusal: $msg)" ;; esac
	fi
}

# debug_line SQL PATTERN -> the first DEBUG1 line holding PATTERN, from "PATTERN"
# on, or "(no line)" when the statement printed none
debug_line() {
	local l
	l="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XAt \
		-c "SET client_min_messages = debug1" -c "$1" 2>&1 | grep -F "$2" | head -1)"
	if [ -z "$l" ]; then echo "(no line)"; else echo "${l#*"$2"}" | sed 's/^ *//'; fi
}
# field LINE KEY -> KEY=VALUE from a DEBUG1 line of key=value words, or KEY=
field() { awk -v k="$2" '{ for (i = 1; i <= NF; i++) { split($i, kv, "="); if (kv[1] == k) { printf "%s=%s", k, kv[2]; exit } } printf "%s=", k }' <<<"$1"; }

# ---- premises and arms over the rows: no fix may change what a scan returns ----
check "premise: the generator wrote the tables" \
	"${FACT[rep_entries]:-none}|${FACT[fake_dvs]:-none}|${FACT[pd_rows]:-none}" "150000|16|2000000"
check "premise: the control table returns its five rows" "$(ids base)" "1,2,3,4,5"
check "a data file listed twice still returns its rows twice" "$(ids datatwice)" "1,1,2,2,3,3,4,4,5,5"
check "premise: a manifest of removed entries listed once or eight times adds no row" \
	"$(ids rep1)|$(ids rep8)" "1,2,3,4,5|1,2,3,4,5"
check "a deletion vector on the scanned data file drops the rows it names" "$(ids dvctl)" "1,3,4"
check "a deletion vector naming every row of its data file drops them all" "$(ids dvall)" "none"
check "deletion vectors naming data files the snapshot lacks drop no row" "$(ids dvfake)" "1,3,4"
check "a deletion vector naming positions past its data file's rows drops the rows it names" \
	"$(ids dvpast)" "1,3,4"
check "a deletion vector repeating a position more often than its file has rows is refused (XX001)" \
	"$(refusal "$(scan_sql dvrepeat)" "repeats a position")" "XX001"
check "three hundred deletion vectors in one Puffin file each drop their own data file's row" \
	"$(ids dvmany)" "1,2,3,4,5"
check "a position-delete file listed once or four times drops the same row" \
	"$(ids pd1)|$(ids pd4)" "1,3,4,5|1,3,4,5"
check "a delete file listed at two sequence numbers applies where its newer listing does" \
	"$(ids pdseq)" "1,3,4,5"
check "an equality-delete file listed four times drops the rows it matches" "$(ids eq4)" "1,2,4,5"

# ---- what the scan read, from its DEBUG1 lines ------------------------------------
check "deletion vectors naming no data file in the scan are not decoded, and their Puffin file is read once (#2434)" \
	"$(debug_line "$(scan_sql dvfake)" "deletion vectors:")" "read=1 skipped=16 puffin_reads=1"
check "three hundred deletion vectors in one Puffin file read it once (#2434)" \
	"$(debug_line "$(scan_sql dvmany)" "deletion vectors:")" "read=300 skipped=0 puffin_reads=1"
_pd4="$(debug_line "$(scan_sql pd4)" "position-delete index:")"
check "a position-delete file listed four times is read once (#2434)" \
	"$(field "$_pd4" rows) $(field "$_pd4" kept)" "rows=2000000 kept=2000000"
_eq4="$(debug_line "$(scan_sql eq4)" "equality-delete probe:")"
check "an equality-delete file listed four times is probed once (#2434)" \
	"$(field "$_eq4" delete_files) $(field "$_eq4" delete_rows)" "delete_files=1 delete_rows=1"

# ---- JSON documents that inflate ---------------------------------------------------
check "a metadata file holding more than 1000000 JSON arrays is refused before it is built (54000)" \
	"$(refusal "$(scan_sql jsonmany)" "holds more than 1000000 JSON objects and arrays")" "54000"
check "a metadata file of 30000000 zeros is refused before it is built (54000, not XX000)" \
	"$(refusal "$(scan_sql jsonzeros)" "holds more than 8000000 JSON values")" "54000"
check "a metadata file holding 990000 JSON arrays still reads" "$(ids jsonnear)" "1,2,3,4,5"

# The two limits are settings a superuser raises for a table whose history is
# longer than the defaults allow (#2434, jdatcmd's review): each refusal's hint
# names the setting that lifts it, and with it raised the same file reads.
MAXC=pgcolumnar.iceberg_json_max_containers
MAXV=pgcolumnar.iceberg_json_max_values
# hint_of SQL -> the HINT of the error SQL raised, "(no hint)" when it raised one
# without a hint, or "no error (FIRST LINE)" when it ran
hint_of() {
	local out h
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -qtA 2>&1 <<SQLEOF
$1;
SQLEOF
)"
	if ! grep -q '^ERROR:' <<<"$out"; then echo "no error ($(head -1 <<<"$out"))"; return; fi
	h="$(sed -n 's/^HINT:  //p' <<<"$out" | head -1)"
	echo "${h:-(no hint)}"
}
check "a metadata file holding 8000100 JSON nulls is refused at the default value limit (54000)" \
	"$(refusal "$(scan_sql jsonvalues)" "holds more than 8000000 JSON values")" "54000"
check "a metadata file holding more than 1000000 JSON arrays reads with iceberg_json_max_containers raised to 2000000 (#2434)" \
	"$(q1 "SET $MAXC = 2000000; SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM pgcolumnar.iceberg_scan('$MDIR/jsonmany.metadata.json') $COLS")" \
	"1,2,3,4,5"
check "a metadata file holding 8000100 JSON nulls reads with iceberg_json_max_values raised to 9000000 (#2434)" \
	"$(q1 "SET $MAXV = 9000000; SELECT coalesce(string_agg(id::text, ',' ORDER BY id), 'none') FROM pgcolumnar.iceberg_scan('$MDIR/jsonvalues.metadata.json') $COLS")" \
	"1,2,3,4,5"
check "each JSON refusal's hint names the setting that raises its limit (#2434)" \
	"$(hint_of "$(scan_sql jsonmany)")|$(hint_of "$(scan_sql jsonvalues)")" \
	"A superuser can raise $MAXC to read it.|A superuser can raise $MAXV to read it."
q "CREATE ROLE pgc_hm_nosuper" >/dev/null
check "a role that is not a superuser cannot raise iceberg_json_max_containers or iceberg_json_max_values (42501)" \
	"$(refusal "SET ROLE pgc_hm_nosuper; SET $MAXC = 2000000" "permission denied to set parameter")|$(refusal "SET ROLE pgc_hm_nosuper; SET $MAXV = 9000000" "permission denied to set parameter")" \
	"42501|42501"

MODDIR="$("$PGC_PG_CONFIG" --pkglibdir)"
REST_NAME="a REST loadTable reply holding more than 1000000 JSON arrays is refused before it is built (54000)"
if [ ! -f "$MODDIR/pgcolumnar_objstore.so" ]; then
	check_unrunnable "premise: the REST fixture resolves an ordinary table" UNMET_PRECONDITION \
		"the object-store module is not installed"
	check_unrunnable "$REST_NAME" UNMET_PRECONDITION "the object-store module is not installed"
else
	REST_PORT="$(pgc_pick_free_port "$PGC_AUX_PORT_LO" "$PGC_AUX_PORT_HI")"
	python3 "$PGC_SRCDIR/test/iceberg_rest_server.py" --port "$REST_PORT" --log "$PGC_WORKDIR/rest.log" \
		--namespace db --table events --metadata-location "file://$MDIR/base.metadata.json" \
		> "$PGC_WORKDIR/rest_server.out" 2>&1 &
	SRV_PID=$!
	for _ in $(seq 1 50); do grep -q READY "$PGC_WORKDIR/rest_server.out" 2>/dev/null && break; sleep 0.1; done
	CAT="http://127.0.0.1:$REST_PORT"
	ALLOW="SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1';"
	check "premise: the REST fixture resolves an ordinary table" \
		"$(q1 "$ALLOW SELECT pgcolumnar.iceberg_rest_table_location('$CAT', 'db', 'events')")" \
		"file://$MDIR/base.metadata.json"
	check "$REST_NAME" \
		"$(refusal "$ALLOW SELECT pgcolumnar.iceberg_rest_table_location('$CAT', 'db', 'hugejson')" \
			"REST catalog's table reply holds more than 1000000 JSON objects and arrays")" "54000"
	kill "$SRV_PID" 2>/dev/null; wait "$SRV_PID" 2>/dev/null; SRV_PID=""
fi

# ---- memory ------------------------------------------------------------------------
# peak QUERY -> kB the backend's VmHWM rose by over QUERY, in a backend of its
# own; empty when it could not be read or the statement errored. work_mem is the
# minimum, 64kB, so the tuplestores reading each Parquet file spill early.
peak() {
	local fifo pid="" n=0 base pk errored cpid
	fifo="$PGC_WORKDIR/hm.$RANDOM.$RANDOM"; rm -f "$fifo"; mkfifo "$fifo"
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc2434 \
		psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XAt \
		< "$fifo" > "$fifo.out" 2>&1 &
	cpid=$!
	exec 9> "$fifo"
	echo "SET work_mem = '64kB'; SELECT 1;" >&9
	while [ -z "$pid" ] && [ $n -lt 200 ]; do
		pid="$(q1 "SELECT pid FROM pg_stat_activity WHERE application_name = 'pgc2434' AND state = 'idle' LIMIT 1;")"
		n=$((n+1)); [ -z "$pid" ] && sleep 0.1
	done
	if [ -z "$pid" ]; then exec 9>&-; wait "$cpid" 2>/dev/null; rm -f "$fifo" "$fifo.out"; echo ""; return 1; fi
	base=$(awk '/VmHWM/{print $2}' "/proc/$pid/status" 2>/dev/null)
	echo "$1;" >&9
	echo "SELECT 'hm-done';" >&9
	n=0
	while ! grep -q '^hm-done$' "$fifo.out" 2>/dev/null && [ $n -lt 6000 ]; do
		n=$((n+1)); sleep 0.1
	done
	pk=$(awk '/VmHWM/{print $2}' "/proc/$pid/status" 2>/dev/null)
	exec 9>&-; wait "$cpid" 2>/dev/null
	errored="$(grep -c '^ERROR' "$fifo.out" 2>/dev/null)"
	rm -f "$fifo" "$fifo.out"
	[ "${errored:-1}" = 0 ] && [ -n "$base" ] && [ -n "$pk" ] && echo $(( pk - base )) || echo ""
}

P_BASE="$(peak "$(scan_sql base)")"
P_REP1="$(peak "$(scan_sql rep1)")"
P_REP8="$(peak "$(scan_sql rep8)")"
P_DVCTL="$(peak "$(scan_sql dvctl)")"
P_DVFAKE="$(peak "$(scan_sql dvfake)")"
P_DVPAST="$(peak "$(scan_sql dvpast)")"
P_PD1="$(peak "$(scan_sql pd1)")"
P_PD4="$(peak "$(scan_sql pd4)")"
echo "      VmHWM rise, kB: base=$P_BASE rep1=$P_REP1 rep8=$P_REP8 dvctl=$P_DVCTL dvfake=$P_DVFAKE dvpast=$P_DVPAST pd1=$P_PD1 pd4=$P_PD4"
_all=1
for _v in "$P_BASE" "$P_REP1" "$P_REP8" "$P_DVCTL" "$P_DVFAKE" "$P_DVPAST" "$P_PD1" "$P_PD4"; do
	pgc_is_number "$_v" || _all=0
done
check_text "premise: the eight memory arms each produced a reading" \
	"$([ "$_all" = 1 ] && echo 1 || echo "0 (readings [$P_BASE] [$P_REP1] [$P_REP8] [$P_DVCTL] [$P_DVFAKE] [$P_DVPAST] [$P_PD1] [$P_PD4])")" 1

# memory_check NAME CONTROL ARM VERDICT-COMMAND: an arm whose peak is well below the
# data file's own control is not a measurement (it reads the same file and more,
# #2199). The verdicts compare the arm with its nearer control, which a fixed
# reader can match to within noise in either direction, so that pair is not
# held to an order.
#
# NOISE_KB (#2564): the past-rows arm costs what the data file's control costs, so it
# lands on either side of it; one CI run read it 4 kB, one page, below. The margin
# is over the noise and under the control itself, 1992 kB at the least, so an arm
# that read nothing is still refused.
NOISE_KB=1024
unmeasured() { [ $(( $2 + NOISE_KB )) -lt "$1" ]; }
memory_check() {
	local name="$1" ctl="$2" arm="$3"; shift 3
	if [ "$_all" != 1 ] || unmeasured "$ctl" "$arm"; then
		check_unrunnable "$name" UNMET_PRECONDITION \
			"an arm's peak over $NOISE_KB kB below its control's is not a measurement, from readings [$ctl] [$arm]"
	else
		check_text "$name" "$("$@")" 1
	fi
}
rule() { unmeasured "$1" "$2" && echo refused || echo measured; }
check_text "the measurement rule takes an arm one page below its control, and refuses one that read nothing (#2564)" \
	"$(rule 2412 2408) $(rule 2412 0) $(rule 1992 0)" "measured refused refused"
v_rep() { [ "$P_REP8" -lt $(( 2 * P_REP1 )) ] && echo 1 || echo "0 (one listing [$P_REP1] kB, eight [$P_REP8] kB)"; }
v_fake() { [ $(( P_DVFAKE - P_DVCTL )) -lt 16384 ] && echo 1 || echo "0 ($(( P_DVFAKE - P_DVCTL )) kB above the control)"; }
v_past() { [ $(( P_DVPAST - P_DVCTL )) -lt 8192 ] && echo 1 || echo "0 ($(( P_DVPAST - P_DVCTL )) kB above the control)"; }
v_pd() { [ $(( 2 * (P_PD4 - P_BASE) )) -lt $(( 3 * (P_PD1 - P_BASE) )) ] && echo 1 ||
	echo "0 (one listing [$(( P_PD1 - P_BASE ))] kB, four [$(( P_PD4 - P_BASE ))] kB above the delete-free control)"; }

# Measured before the fix: 26 MB for one listing, 199 MB for eight.
memory_check "a manifest listed eight times costs under twice one listing (#2434)" "$P_BASE" "$P_REP8" v_rep
# Measured before the fix: 140 MB above the control; after it, about 0.
memory_check "16 deletion vectors naming data files the snapshot lacks cost under 16 MB above the control (#2434)" \
	"$P_BASE" "$P_DVFAKE" v_fake
# Measured before the fix: 66 MB above the control; after it, about 0.
memory_check "a deletion vector naming 4194304 positions past its file's rows costs under 8 MB above the control (#2434)" \
	"$P_BASE" "$P_DVPAST" v_past
# Measured before the fix: 35 MB for one listing, 127 MB for four, above the control.
memory_check "a position-delete file listed four times costs under 1.5 times one listing (#2434)" \
	"$P_BASE" "$P_PD4" v_pd

pgc_summary
