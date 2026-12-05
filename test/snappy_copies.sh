#!/usr/bin/env bash
#
# The raw snappy decoder: copies at memcpy speed, a cancel that lands, and the
# same bytes out (#2386). One decoder, snappy_raw_uncompress, reads Parquet
# SNAPPY pages and Avro snappy blocks (#2384). It copied every copy element one
# byte at a time through appendBinaryStringInfo, which took 2.9 s for a 256 MiB
# page, and it never checked for interrupts, so a cancel waited for the whole
# block.
#
# Every stream comes from test/gen_snappy_copies.py, which the twin calls the
# same way. It builds each stream element by element, applies the elements one
# byte at a time to get the output, and stops unless pyarrow's snappy decoder,
# an independent implementation, decodes the stream to the same bytes. Each
# stream is written as a Parquet page (one BYTE_ARRAY value, so read_parquet
# returns every decoded byte) and as an Avro block (whose CRC32 covers every
# decoded byte).
#
# What decides each check:
#   - output: the md5 of the Parquet value equals the generator's, and the Avro
#     block passes its CRC, for overlapping copies (offset 1, offset length - 1,
#     and every offset near the length), copies straddling each MiB boundary
#     (the interrupt check runs every 4 MiB), an output of exactly 8 MiB, 4-byte
#     offsets and seeded random streams;
#   - refusals: a copy from offset 0 or from before the output, and a copy past
#     the stream's own length, are each XX001, as pyarrow refuses them; a stream
#     whose copies run 255 MiB past its 1 MiB length stops at the length, by
#     peak memory;
#   - cancel: pg_cancel_backend on a backend decoding 256 MiB of copies returns
#     57014 within 500 ms, the best of three. main waited out the block: 2.3 s.
#     The offset-1 block decodes for over a second even after the fix, so only
#     an interrupt check inside the copy loop meets the bound there;
#   - speed, as same-run ratios, the minimum of three runs each: a 256 MiB page
#     of non-overlapping copies against the same bytes as one literal (main
#     3.9x, fixed 0.9x, bound 2), and a 256 MiB Avro block of them against the
#     same bytes as one deflate block (main 22x, fixed 2x, bound 6). The
#     reader's 256 MiB file limit leaves no room for an Avro literal of 256 MiB.
#     Under PGC_SKIP_TIMING=1 both are skipped, and not measured.
#
# Usage:  test/snappy_copies.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

TESTDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
python3 -c 'import pyarrow' 2>/dev/null || pgc_skip pyarrow "pyarrow checks every snappy stream the generator writes"

# Backends killed by a signal, from the server log: a number, or nothing when the
# log can't be read.
crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
CRASHES_BEFORE="$(crashes)"

# err_of SQL -> "SQLSTATE message" of the statement's error, or "ok" when it ran.
err_of() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose \
		-c "SET statement_timeout = '120s'" -c "$1" 2>&1)" && { echo ok; return; }
	sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1
}
# value SQL -> its one value, or the error, marked so it never equals a value.
value() {
	local e
	e="$(err_of "$1")"
	if [ "$e" = ok ]; then q "$1"; else echo "QUERY_ERROR ($e)"; fi
}
# refusal SQL STATE WORD -> "STATE|words:yes" when the error has that SQLSTATE
# and its message holds WORD, else what it got.
refusal() {
	local e
	e="$(err_of "$1")"
	if [ "${e%% *}" = "$2" ] && [[ "$e" == *"$3"* ]]; then echo "$2|words:yes"; else echo "got [$e]"; fi
}

W="$PGC_WORKDIR/snc"
rm -rf "$W"; mkdir -p "$W"
GEN="$(python3 "$TESTDIR/gen_snappy_copies.py" "$W" 2>&1 | tail -1)"
fact() {	# fact NAME FIELD -> the field's value from the generator's facts line
	awk -v n="$1" -v f="$2" '$1 == n { for (i = 2; i <= NF; i++) if (index($i, f "=") == 1) print substr($i, length(f) + 2) }' "$W/facts.txt" 2>/dev/null
}
pq() { echo "pgcolumnar.read_parquet('$W/$1.parquet') AS t(v bytea)"; }
av() { echo "pgcolumnar.read_avro_manifest('$W/$1.avro')"; }

check "premise: the generator wrote every stream, and pyarrow decoded each to the generator's own output" \
	"$GEN" "wrote 10 streams, each decoded the same by pyarrow, and 6 to refuse"
check "premise: fastcopy holds only non-overlapping copies, slowrun only overlapping ones, and fastlit is fastcopy's bytes as one literal" \
	"$(fact fastcopy copies)/$(fact fastcopy overlapping) $(fact slowrun copies)/$(fact slowrun overlapping) $(fact fastlit copies) $([ -n "$(fact fastlit md5)" ] && [ "$(fact fastlit md5)" = "$(fact fastcopy md5)" ] && echo same)" \
	"4194240/0 4194304/4194304 0 same"
check "premise: every copy in run1 and lenm1 overlaps, span is 12 MiB and 7 bytes, and exact is 8 MiB" \
	"$(fact run1 overlapping) $(fact lenm1 overlapping) $(fact span bytes) $(fact exact bytes)" \
	"16450 134 12582935 8388608"
REF=""
for r in offset0 before1 beforefar pastclaim pastclaimov pastclaimbig; do REF+="$(fact "$r" pyarrow) "; done
check "premise: pyarrow refuses each of the six streams the reader must refuse" "$REF" "$(printf 'refuses %.0s' 1 2 3 4 5 6)"

# ---- output ---------------------------------------------------------------------
same() {	# same NAME WHAT
	check "a Parquet SNAPPY page of $2 decodes to the bytes pyarrow decodes" \
		"$(value "SELECT md5(v) FROM $(pq "$1")")" "$(fact "$1" md5)"
	check "an Avro snappy block of $2 decodes to the bytes pyarrow decodes, by its CRC" \
		"$(value "SELECT count(*) FROM $(av "$1")")" "0"
}
same run1 "copies from offset 1, in every copy encoding"
same lenm1 "copies whose offset is the length less one"
same mixed "copies from offsets below, at and past their length, ending on a copy"
same span "copies straddling every MiB boundary, and a literal straddling three"
same exact "exactly 8 MiB, ending on a copy at its last byte"
same far "copies with 4-byte offsets, up to 3 MiB back"
same random "seeded random elements of every type"
same fastcopy "256 MiB of non-overlapping copies"
same slowrun "256 MiB of copies from offset 1"

# ---- refusals ---------------------------------------------------------------------
bad() {	# bad NAME WHAT
	check "a Parquet SNAPPY page with $2 is refused XX001" \
		"$(refusal "SELECT md5(v) FROM $(pq "$1")" XX001 "could not decode")" "XX001|words:yes"
	check "an Avro snappy block with $2 is refused XX001" \
		"$(refusal "SELECT count(*) FROM $(av "$1")" XX001 "corrupt Avro snappy block")" "XX001|words:yes"
}
bad offset0 "a copy from offset 0"
bad before1 "a copy from one byte before its output"
bad beforefar "a copy from 2 GiB before its output"
bad pastclaim "a copy one byte past the stream's length"
bad pastclaimov "an overlapping copy one byte past the stream's length"

# PEAK MEMORY: copies that would write 256 MiB under a 1 MiB length stop at it.
peak() {	# peak FROM-CLAUSE MB -> "<sqlstate> peak under MB MB", or the growth
	local hwm out base err pk
	hwm="SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v VERBOSITY=verbose -c "$hwm" -c "SELECT count(*) FROM $1" -c "$hwm" 2>&1)"
	base="$(sed -n 1p <<<"$out")"; pk="$(tail -1 <<<"$out")"
	err="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	if pgc_is_number "$base" && pgc_is_number "$pk"; then
		if [ $((pk - base)) -lt $(($2 * 1024)) ]; then echo "${err:-ok} peak under $2 MB"
		else echo "${err:-ok} peak rose $((pk - base)) kB"; fi
	else
		echo "(no reading: $(tr '\n' ' ' <<<"$out"))"
	fi
}
check "a Parquet SNAPPY page whose copies run 255 MiB past its 1 MiB length is refused XX001 with peak memory under 64 MB" \
	"$(peak "$(pq pastclaimbig)" 64)" "XX001 peak under 64 MB"
check "an Avro snappy block whose copies run 255 MiB past its 1 MiB length is refused XX001 with peak memory under 64 MB" \
	"$(peak "$(av pastclaimbig)" 64)" "XX001 peak under 64 MB"

# ---- cancel -------------------------------------------------------------------------
# cancel_once SQL -> milliseconds from pg_cancel_backend to the statement's end,
# or what happened instead. The statement reads the file 50 times, each a fresh
# decode, so it is still running when the cancel arrives 150 ms after it started.
CANCELLED="ERROR:  57014: canceling statement due to user request"
cancel_once() {
	local out pid bg i t0 t1
	out="$W/cancel.out"
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc_snappy_cancel psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -qAt -v VERBOSITY=verbose -c "$1" >"$out" 2>&1 &
	bg=$!
	pid=""
	for i in $(seq 1 1000); do
		pid="$(q "SELECT pid FROM pg_stat_activity WHERE application_name = 'pgc_snappy_cancel' AND state = 'active'")"
		[ -n "$pid" ] && break
		sleep 0.01
	done
	if [ -z "$pid" ]; then wait "$bg"; echo "never active: $(head -1 "$out")"; return; fi
	sleep 0.15
	t0=$(date +%s%N)
	q "SELECT pg_cancel_backend($pid)" >/dev/null
	wait "$bg"
	t1=$(date +%s%N)
	if grep -qxF "$CANCELLED" "$out"; then echo $(( (t1 - t0) / 1000000 ))
	else echo "not cancelled: $(head -1 "$out")"; fi
}
# cancel_ms SQL -> the best of three, or the first reading that was not a number.
# Scheduling noise only adds latency, so the minimum is the cleanest reading.
cancel_ms() {
	local best="" ms i
	for i in 1 2 3; do
		ms="$(cancel_once "$1")"
		[[ "$ms" =~ ^[0-9]+$ ]] || { echo "$ms"; return; }
		[ -z "$best" ] || [ "$ms" -lt "$best" ] && best="$ms"
	done
	echo "$best"
}
under() {	# under MS BOUND -> yes, or the reading
	if [[ "$1" =~ ^[0-9]+$ ]] && [ "$1" -lt "$2" ]; then echo yes; else echo "no ($1 ms)"; fi
}
rep_pq() { echo "SELECT sum(octet_length(v)) FROM generate_series(1, 50) g, LATERAL pgcolumnar.read_parquet(CASE WHEN g > 0 THEN '$W/$1.parquet' END) AS t(v bytea)"; }
rep_av() { echo "SELECT count(*) FROM generate_series(1, 50) g, LATERAL pgcolumnar.read_avro_manifest(CASE WHEN g > 0 THEN '$W/$1.avro' END) t"; }

# The premise that makes the offset-1 arms mean something: one read of that block
# outlasts the bound, so a cancel that waited for the decoder could not meet it.
t0=$(date +%s%N); RUN="$(value "SELECT count(*) FROM $(av slowrun)")"; t1=$(date +%s%N)
SLOW=$(( (t1 - t0) / 1000000 ))
echo "-- one uncancelled read of the 256 MiB offset-1 Avro block: ${SLOW} ms ($RUN)"
check "premise: one read of the 256 MiB offset-1 Avro block outlasts the 500 ms bound" \
	"$([ "$RUN" = 0 ] && [ "$SLOW" -gt 500 ] && echo yes || echo "no ($SLOW ms, $RUN)")" "yes"

C1="$(cancel_ms "$(rep_av fastcopy)")"
C2="$(cancel_ms "$(rep_av slowrun)")"
C3="$(cancel_ms "$(rep_pq slowrun)")"
echo "-- cancel latency, best of three: Avro copies ${C1} ms, Avro offset-1 ${C2} ms, Parquet offset-1 ${C3} ms"
check "a backend decoding a 256 MiB Avro snappy block of non-overlapping copies is cancelled 57014 within 500 ms" \
	"$(under "$C1" 500)" "yes"
check "a backend decoding a 256 MiB Avro snappy block of offset-1 copies is cancelled 57014 within 500 ms" \
	"$(under "$C2" 500)" "yes"
check "a backend decoding a 256 MiB Parquet SNAPPY page of offset-1 copies is cancelled 57014 within 500 ms" \
	"$(under "$C3" 500)" "yes"

# ---- speed --------------------------------------------------------------------------
ms_of() {	# ms_of SQL -> the minimum of three timed runs, or the error
	local best="" i t0 t1 e ms
	for i in 1 2 3; do
		t0=$(date +%s%N); e="$(err_of "$1")"; t1=$(date +%s%N)
		[ "$e" = ok ] || { echo "error: $e"; return; }
		ms=$(( (t1 - t0) / 1000000 ))
		[ -z "$best" ] || [ "$ms" -lt "$best" ] && best="$ms"
	done
	echo "$best"
}
if [ "${PGC_SKIP_TIMING:-0}" = 1 ]; then
	PC=skipped PL=skipped AC=skipped AD=skipped
else
	PC="$(ms_of "SELECT octet_length(v) FROM $(pq fastcopy)")"
	PL="$(ms_of "SELECT octet_length(v) FROM $(pq fastlit)")"
	AC="$(ms_of "SELECT count(*) FROM $(av fastcopy)")"
	AD="$(ms_of "SELECT count(*) FROM $(av fastdeflate)")"
	echo "-- 256 MiB, minimum of three: Parquet copies ${PC} ms, literal ${PL} ms; Avro snappy copies ${AC} ms, deflate ${AD} ms"
fi
check_ratio_needs_quiet_machine "a 256 MiB Parquet SNAPPY page of non-overlapping copies decodes in at most twice the time of the same bytes as one literal" \
	"$PC" "$PL" 2
check_ratio_needs_quiet_machine "a 256 MiB Avro snappy block of non-overlapping copies decodes in at most 6 times the time of the same bytes as one deflate block" \
	"$AC" "$AD" 6

# ---- survival -----------------------------------------------------------------------
NOW="$(crashes)"
if [[ "$CRASHES_BEFORE" =~ ^[0-9]+$ && "$NOW" =~ ^[0-9]+$ ]]; then
	check "no backend died on any of these streams" "$(q 'SELECT 1')|$(( NOW - CRASHES_BEFORE ))" "1|0"
else
	check "no backend died on any of these streams" "crash count unreadable" "1|0"
fi

rm -rf "$W"
pgc_summary
