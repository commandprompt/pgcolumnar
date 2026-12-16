#!/usr/bin/env bash
#
# The Avro deflate codec: errors that name the file, a cancel that lands, and no
# leak when a block fails mid-stream (#2400). av_inflate inflates an Avro
# "deflate" block, the usual codec of Iceberg manifests. It set its z_stream up
# with zlib's own malloc allocator, so an ERROR raised while the stream was open
# (repalloc out of memory as the buffer grew towards 256 MiB) never ran
# inflateEnd, and zlib's state and window, about 40 kB, leaked for the life of the
# backend. It never checked for interrupts, so a cancel waited for the whole
# block. And its three errors named no file.
#
# Every file comes from test/gen_avro_deflate.py, which the twin calls the same
# way. Each is an Avro container with an empty record schema whose blocks hold no
# object, so the reader inflates every block and decodes nothing from it; the
# generator states what Python's own zlib says of each block.
#
# What decides each check:
#   - the file's name: a corrupt block, a truncated block and a block one MiB past
#     AV_MAX_BLOCK are each refused with their SQLSTATE and a message naming the
#     file, read whole. main named none of them;
#   - cancel: a statement_timeout of seven tenths of one uncancelled read of a
#     200 MiB block ends the statement 57014 within an eighth of that read's
#     time past the timeout, the best of three. Main waited out the block:
#     measured on PG 18, one read about 400 ms, so the statement ended about
#     120 ms past the timeout against a bound of 50; fixed, 5 ms. The block's
#     buffer doubles from 104 MiB to 209 MiB over the second half of the read,
#     and the timeout lands well inside that step, so only an interrupt check
#     between bounded inflate calls meets the bound: a check once per doubling
#     does not. The read itself must run to its end and take 80 ms or more
#     (#2507). The fix ends a flat 3 ms or so past the timeout, on any machine;
#     a check once per doubling ends about 0.23 of a read past it, and one that
#     waits out the block about 0.29. The bound is 0.125 of a read, so both
#     fail at any read time, and the minimum only keeps two margins: the bound
#     well above the fix's 3 ms, and 0.23 of a read well above the bound. At
#     80 ms they are 10 ms against 3, and about 18 ms against 10. CI's runners
#     have read the block in 174 ms and in 119 ms; 120 ms failed on the second;
#   - the leak: one backend, held under an address-space limit 170 MiB above its
#     own size, reads the 200 MiB block 200 times, and each read fails 53200 when
#     repalloc grows the buffer past the limit with the stream open. Its resident
#     memory grows by less than 2 MiB more than the same backend's 200 reads of a
#     file refused before zlib starts. Main grew by 8 MiB (200 x 40 kB), the
#     control by 0.5 MiB; fixed, 0.5 MiB. The limit is set from outside with
#     prlimit(2) through Python's resource module;
#   - zfree: a file of 4000 deflate blocks of 64 KiB each reads with the backend's peak memory
#     under 64 MB, so zlib's state goes back with each block, not with the
#     statement. An allocator that never frees grows 4000 x 40 kB: each block
#     writes all of zlib's 32 KiB window, so the pages are resident;
#   - a 200 MiB block, and the 4000 blocks, still read as no entries.
#
# EVERY ARM RUNS IN BOTH KINDS OF BUILD, as zlib_optional's do. Without zlib
# (make PGC_WITHOUT_ZLIB=1) every read of a deflate file is refused 0A000 naming
# the codec and the file, before any inflating, and each check expects that
# instead (the leak arm's control is refused 0A000 too, at its header); the
# leak arm still holds. Whether the module links zlib is read from
# the installed .so, never from the code under test.
#
# The pytest twin is test/pytest/test_avro_deflate.py, by the same names.
#
# Usage:  test/avro_deflate.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

TESTDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# Backends killed by a signal, from the server log: a number, or nothing when the
# log can't be read.
crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
CRASHES_BEFORE="$(crashes)"

SO="$("$PGC_PG_CONFIG" --pkglibdir)/pgcolumnar.so"
UNDEF="$(nm -D --undefined-only "$SO" 2>/dev/null | awk '{ print $NF }')"
if grep -qE '^(inflate|deflate|crc32|adler32)' <<<"$UNDEF"; then ZLIB=yes; else ZLIB=no; fi
zlib() { if [ "$ZLIB" = yes ]; then echo "$1"; else echo "$2"; fi; }
echo "-- the installed module links zlib: $ZLIB"

PSQL=(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X)

# err_of SQL -> "SQLSTATE message" of the statement's error, or "ok" when it ran.
err_of() {
	local out
	out="$("${PSQL[@]}" -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose \
		-c "SET statement_timeout = '120s'" -c "$1" 2>&1)" && { echo ok; return; }
	sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1
}
# value SQL -> its one value, or the error, marked so it never equals a value.
value() {
	local e
	e="$(err_of "$1")"
	if [ "$e" = ok ]; then q "$1"; else echo "QUERY_ERROR ($e)"; fi
}

W="$PGC_WORKDIR/avd"
rm -rf "$W"; mkdir -p "$W"; chmod 755 "$W"
GEN="$(python3 "$TESTDIR/gen_avro_deflate.py" "$W" 2>&1 | tail -1)"
chmod 644 "$W"/*.avro 2>/dev/null
fact() {	# fact NAME FIELD -> the field's value from the generator's facts line
	awk -v n="$1" -v f="$2" '$1 == n { for (i = 2; i <= NF; i++) if (index($i, f "=") == 1) print substr($i, length(f) + 2) }' "$W/facts.txt" 2>/dev/null
}
av() { echo "pgcolumnar.read_avro_manifest('$W/$1.avro')"; }
nozlib() { echo "0A000 columnar: Avro file \"$W/$1.avro\" uses codec \"deflate\", which this build cannot decode"; }

check "premise: the generator wrote every file" "$GEN" "wrote 6 files"
check "premise: Python's zlib refuses the corrupt block, finds the truncated one short, and inflates the rest to their stated sizes" \
	"$(fact corrupt zlib) $(fact truncated zlib) $(fact over zlib) $(fact big zlib) $(fact many zlib) $(fact many blocks)" \
	"error:Error_-3_while_decompressing_data truncated:523845 ok:269484032 ok:209715200 ok:65536 4000"

# ---- the file's name ------------------------------------------------------------------
check "a corrupt Avro deflate block is refused XX001 naming the file" \
	"$(err_of "SELECT count(*) FROM $(av corrupt)")" \
	"$(zlib "XX001 columnar: corrupt Avro deflate block in \"$W/corrupt.avro\"" "$(nozlib corrupt)")"
check "a truncated Avro deflate block is refused XX001 naming the file" \
	"$(err_of "SELECT count(*) FROM $(av truncated)")" \
	"$(zlib "XX001 columnar: truncated Avro deflate block in \"$W/truncated.avro\"" "$(nozlib truncated)")"
check "an Avro deflate block one MiB past the 256 MiB block limit is refused 54000 naming the file" \
	"$(err_of "SELECT count(*) FROM $(av over)")" \
	"$(zlib "54000 columnar: Avro block in \"$W/over.avro\" exceeds 268435456 bytes" "$(nozlib over)")"

# ---- still reads -----------------------------------------------------------------------
check "a 200 MiB Avro deflate block reads as no entries (refused 0A000 without zlib)" \
	"$(value "SELECT count(*) FROM $(av big)")" "$(zlib 0 "QUERY_ERROR ($(nozlib big))")"

# PEAK MEMORY over 4000 blocks: each one's zlib state goes back as the block ends.
peak() {	# peak FROM-CLAUSE MB -> "<sqlstate> peak under MB MB", or the growth
	local hwm out base err pk
	hwm="SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
	out="$("${PSQL[@]}" -At -v VERBOSITY=verbose -c "$hwm" -c "SELECT count(*) FROM $1" -c "$hwm" 2>&1)"
	base="$(sed -n 1p <<<"$out")"; pk="$(tail -1 <<<"$out")"
	err="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	if pgc_is_number "$base" && pgc_is_number "$pk"; then
		if [ $((pk - base)) -lt $(($2 * 1024)) ]; then echo "${err:-ok} peak under $2 MB"
		else echo "${err:-ok} peak rose $((pk - base)) kB"; fi
	else
		echo "(no reading: $(tr '\n' ' ' <<<"$out"))"
	fi
}
check "a file of 4000 Avro deflate blocks of 64 KiB each reads with peak memory under 64 MB, so each block's zlib state is freed with it (refused 0A000 without zlib)" \
	"$(peak "$(av many)" 64)" "$(zlib "ok peak under 64 MB" "0A000 peak under 64 MB")"
check "a file of 4000 Avro deflate blocks of 64 KiB each reads as no entries (refused 0A000 without zlib)" \
	"$(value "SELECT count(*) FROM $(av many)")" "$(zlib 0 "QUERY_ERROR ($(nozlib many))")"

# ---- cancel ----------------------------------------------------------------------------
# timed SQL [TIMEOUT_MS] -> "STATE MS": the statement's SQLSTATE ("ok" when it
# ran, "57014-other" for a cancel that was not the timeout) and its time by
# psql's \timing, which starts once the session is connected.
timed() {
	local out st ms
	out="$("${PSQL[@]}" -qAt -v VERBOSITY=verbose -c "SET statement_timeout = ${2:-120000}" \
		-c '\timing on' -c "$1" 2>&1)"
	st="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	ms="$(sed -n 's/^Time: \([0-9]*\)\.[0-9]* ms.*/\1/p' <<<"$out" | tail -1)"
	if [ "$st" = 57014 ] && ! grep -q '^ERROR: *57014: canceling statement due to statement timeout$' <<<"$out"; then
		st="57014-other"
	fi
	echo "${st:-ok} ${ms:-?}"
}
BIGREAD="SELECT count(*) FROM $(av big)"
T=""
for i in 1 2 3; do
	r="$(timed "$BIGREAD")"
	if [ "${r%% *}" != ok ]; then T="(read refused ${r%% *})"; break; fi
	if ! pgc_is_number "${r#* }"; then T="(no reading: $r)"; break; fi
	[ -z "$T" ] || [ "${r#* }" -lt "$T" ] && T="${r#* }"
done
echo "-- one uncancelled read of the 200 MiB block, best of three: $T ms"
if pgc_is_number "$T"; then
	TO=$((T * 7 / 10)); BOUND=$((T / 8))
	LAT=""
	for i in 1 2 3; do
		r="$(timed "$BIGREAD" "$TO")"
		if [ "${r%% *}" != 57014 ] || ! pgc_is_number "${r#* }"; then LAT="(read: $r)"; break; fi
		l=$(( ${r#* } - TO ))
		[ -z "$LAT" ] || [ "$l" -lt "$LAT" ] && LAT="$l"
	done
	echo "-- statement_timeout ${TO} ms: ended ${LAT} ms past it, best of three; bound ${BOUND} ms"
	if pgc_is_number "$LAT" && [ "$LAT" -lt "$BOUND" ]; then CANCEL=yes
	else CANCEL="no ($LAT ms past a ${TO} ms timeout, bound ${BOUND})"; fi
	PREM="$([ "$T" -ge 80 ] && echo yes || echo "no ($T ms)")"
else
	CANCEL="$T" PREM="$T"
fi
check "one uncancelled read of the 200 MiB Avro deflate block runs to its end and takes at least 80 ms (refused 0A000 without zlib)" \
	"$PREM" "$(zlib yes "(read refused 0A000)")"
check "a statement_timeout mid-inflate of a 200 MiB Avro deflate block ends the statement 57014 within an eighth of one read's time (refused 0A000 without zlib)" \
	"$CANCEL" "$(zlib yes "(read refused 0A000)")"

# ---- the leak --------------------------------------------------------------------------
# One backend: it waits for an address-space limit to arrive from outside, fails
# once to warm up, then reads FILE N times, each read in its own subtransaction,
# and returns "<the SQLSTATEs seen> <VmRSS growth in kB>".
q "CREATE OR REPLACE FUNCTION pgc_deflate_fail_loop(f text, n int) RETURNS text LANGUAGE plpgsql AS \$\$
DECLARE r0 bigint; r1 bigint; st text; states text := ''; lim text; i int;
BEGIN
  FOR i IN 1..500 LOOP
    lim := substring(pg_read_file('/proc/self/limits') from 'Max address space +(\S+)');
    EXIT WHEN lim <> 'unlimited';
    PERFORM pg_sleep(0.01);
  END LOOP;
  IF lim = 'unlimited' THEN RETURN 'no address-space limit arrived'; END IF;
  BEGIN PERFORM count(*) FROM pgcolumnar.read_avro_manifest(f); EXCEPTION WHEN others THEN NULL; END;
  r0 := substring(pg_read_file('/proc/self/status') from 'VmRSS:\s*(\d+)')::bigint;
  FOR i IN 1..n LOOP
    BEGIN
      PERFORM count(*) FROM pgcolumnar.read_avro_manifest(f);
      st := 'ok';
    EXCEPTION WHEN others THEN
      GET STACKED DIAGNOSTICS st = RETURNED_SQLSTATE;
    END;
    IF position(st IN states) = 0 THEN states := ltrim(states || ',' || st, ','); END IF;
  END LOOP;
  r1 := substring(pg_read_file('/proc/self/status') from 'VmRSS:\s*(\d+)')::bigint;
  RETURN states || ' ' || (r1 - r0);
END \$\$" >/dev/null

# fail_loop NAME -> "<states> <kB>" from one backend held 170 MiB above its size.
fail_loop() {
	local out="$W/leak.out" bg pid i vm
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc_deflate_leak psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -qAt -v VERBOSITY=verbose -c "SET statement_timeout = '300s'" \
		-c "SELECT pgc_deflate_fail_loop('$W/$1.avro', 200)" >"$out" 2>&1 &
	bg=$!
	pid=""
	for i in $(seq 1 1000); do
		pid="$(q "SELECT pid FROM pg_stat_activity WHERE application_name = 'pgc_deflate_leak' AND state = 'active'")"
		[ -n "$pid" ] && break
		sleep 0.01
	done
	if [ -z "$pid" ]; then wait "$bg"; echo "never active: $(head -1 "$out")"; return; fi
	vm="$(awk '/^VmSize:/ { print $2 }' "/proc/$pid/status" 2>/dev/null)"
	if ! pgc_is_number "$vm" || ! python3 -c 'import resource, sys
p, lim = int(sys.argv[1]), int(sys.argv[2])
resource.prlimit(p, resource.RLIMIT_AS, (lim, resource.prlimit(p, resource.RLIMIT_AS)[1]))' \
		"$pid" "$(( vm * 1024 + 170 * 1024 * 1024 ))" 2>"$W/prlimit.err"; then
		wait "$bg"; echo "no limit set: vm=[$vm] $(head -1 "$W/prlimit.err")"; return
	fi
	wait "$bg"
	tail -1 "$out"
}
LEAK="$(fail_loop big)"
CTRL="$(fail_loop malformed)"
echo "-- 200 failed reads in one backend: mid-inflate [$LEAK], refused before zlib [$CTRL] (states, VmRSS growth kB)"
check "premise: each of 200 reads of the 200 MiB block under the address-space limit fails 53200, out of memory mid-inflate (0A000 without zlib)" \
	"${LEAK% *}" "$(zlib 53200 0A000)"
check "premise: each of 200 reads of the control file fails XX001, refused before zlib starts (0A000 without zlib)" \
	"${CTRL% *}" "$(zlib XX001 0A000)"
if pgc_is_number "${LEAK##* }" && pgc_is_number "${CTRL##* }"; then
	D=$(( ${LEAK##* } - ${CTRL##* } ))
	if [ "$D" -lt 2048 ]; then LEAKV=yes; else LEAKV="no (grew $D kB more than the control)"; fi
else
	LEAKV="no reading: [$LEAK] [$CTRL]"
fi
check "200 Avro deflate reads that fail out of memory mid-inflate grow one backend by under 2 MiB more than 200 refused before zlib starts" \
	"$LEAKV" "yes"

# ---- survival --------------------------------------------------------------------------
NOW="$(crashes)"
if [[ "$CRASHES_BEFORE" =~ ^[0-9]+$ && "$NOW" =~ ^[0-9]+$ ]]; then
	check "no backend died on any of these files" "$(q 'SELECT 1')|$(( NOW - CRASHES_BEFORE ))" "1|0"
else
	check "no backend died on any of these files" "crash count unreadable" "1|0"
fi

rm -rf "$W"
pgc_summary
