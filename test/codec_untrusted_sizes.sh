#!/usr/bin/env bash
#
# Sizes the file states, and decodes nobody could cancel, in the Parquet codecs
# and the Avro reader (#2433). Six defects, each measured on main:
#   1. a GZIP page set zlib up with zlib's own malloc and then enlarged its
#      output buffer; when the enlargement failed, inflateEnd never ran and
#      zlib's state leaked for the life of the backend;
#   2. a SNAPPY page sized its buffer from the stream's own length varint before
#      comparing it with the page header's usize: 110 bytes claiming 0x3FFFFFF0
#      bought a 1 GB VmPeak, 0x7FFFFFFF gave 54000 and 0xFFFFFFFF gave XX000
#      "invalid string enlargement request size: -1";
#   3. the size guard let usize == MaxAllocSize through, and enlargeStringInfo
#      then refused it 54000, where one byte less gives the decode error;
#   4. GZIP, BROTLI and ZSTD decoded a page in one call: 1.6 KB of BROTLI bought
#      2.5 s of decoding that no cancel could stop;
#   5. an Avro block's object count sized and zeroed the entry array before any
#      entry decoded: a 144-byte manifest claiming 6,000,000 entries reached a
#      1 GB VmHWM, 6,500,000 gave XX000, and 112 bytes of an empty-record schema
#      returned 6,000,000 rows;
#   6. that array grew by exactly the block's count, block by block.
#
# Every file comes from test/gen_codec_untrusted_sizes.py, which the twin calls
# the same way, and which says what each file is.
#
# What decides each check:
#   - SQLSTATE AND MESSAGE: each refusal is read whole, so a 54000 or an XX000
#     from the allocator never passes as the decoder's XX001;
#   - VmPeak: a fresh backend reads its peak address-space size, reads the page
#     and reads it again. An enlargement to the varint's claim moves it by the
#     claim (rounded up to a power of two) even when no byte of it is touched;
#   - VmHWM for the Avro arrays, which are zeroed, so resident;
#   - THE LEAK: one backend, held under an address-space limit 170 MiB above its
#     own size, reads a page of usize 0x3FFFFFFE 4000 times, each read in its own
#     subtransaction, and each fails 53200 when the output buffer cannot be
#     allocated with the decoder's state already set up. Its resident memory
#     grows by under 2 MiB more than the same backend's 4000 reads of an
#     LZ4_RAW page of the same usize, which fail 53200 at the same buffer but
#     hold no decoder state (LZ4_decompress_safe keeps none): the control fails
#     the same way, so whatever an out-of-memory ERROR itself costs a backend
#     cancels out. That cost is not zero everywhere: on CI's PG 17 and 18,
#     GZIP, ZSTD and BROTLI alike grew about 20 MB over 4000 such reads more
#     than over 4000 reads that succeed. For GZIP, ZSTD and BROTLI,
#     since each now sets up its state before the buffer, and each must free it
#     on that ERROR (palloc for zlib and brotli, PG_FINALLY for zstd's context).
#     The limit is set from outside with prlimit(2) through Python;
#   - CANCEL: a statement_timeout of three tenths of one uncancelled read of a
#     page of 0x3FFFFFFE zeros ends the statement 57014 within an eighth of that
#     read's time past the timeout. Both readings are taken back to back in this
#     run and compared with each other, the shape lib.sh's check_ratio notes is
#     safe on a loaded runner, so PGC_SKIP_TIMING does not apply, as it does not
#     in avro_deflate or snappy_copies. The uncancelled read must take 120 ms or
#     more, so a decode that cannot be cancelled (it ends about seven tenths of
#     the read past the timeout) misses the bound. Three tenths, not more: a
#     statement ends a fixed cost past the timeout as well as its step, and at
#     seven tenths CI's runners measured 40 to 113 ms even for GZIP and BROTLI,
#     which check every 4 MiB, against an eighth of ZSTD's 650 ms read. An
#     earlier timeout leaves less of the 1 GiB buffer touched to free, and
#     more of the read for an uncancellable decode to overrun. LZ4_RAW has no
#     such arm: its format expands at most 255 to 1, so a page of 1 GiB needs
#     4 MiB of file and decodes in about half a second, and the reader's check
#     before every page bounds the wait at one such page. A raw LZ4 block cannot be decoded in
#     steps short of decoding it again from its start;
#   - THE AVRO COUNT: a block may not claim more entries than it has bytes left.
#     This holds for every schema, the empty record too: Avro lets an entry of a
#     schema with no fields, or only null fields, take no bytes, but such an
#     entry holds nothing the manifest readers project, and accepting it let 112
#     bytes demand a 1 GB array. The array grows by doubling as entries decode,
#     and a manifest of more entries than a 1 GiB array holds is refused 54000
#     before any is decoded;
#   - THE GROWTH: the reader's DEBUG1 line at the end of a file reports how many
#     times the array grew. 4096 blocks of one entry each grow it at most 16
#     times; growth by each block's count grows it 4096 times.
#
# EVERY ARM RUNS IN EVERY KIND OF BUILD. A build without zlib, libzstd, liblz4
# or libbrotlidec (make PGC_WITHOUT_ZLIB=1 and so on) refuses that codec's pages
# 0A000 naming the codec and the file, and each check expects that instead;
# whether the module links each library is read from the installed .so.
#
# The pytest twin is test/pytest/test_codec_untrusted_sizes.py, by the same names.
#
# Usage:  test/codec_untrusted_sizes.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; this suite needs it to write the files"
fi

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
refs() { if grep -qE "$1" <<<"$UNDEF"; then echo yes; else echo no; fi; }
declare -A LINKED=([none]=yes [snappy]=yes [gzip]="$(refs '^inflate')" [zstd]="$(refs '^ZSTD_')"
	[lz4_raw]="$(refs '^LZ4_')" [brotli]="$(refs '^Brotli')")
declare -A NAME=([gzip]=GZIP [zstd]=ZSTD [lz4_raw]=LZ4_RAW [brotli]=BROTLI [snappy]=SNAPPY [none]=UNCOMPRESSED)
echo "-- the installed module links: gzip ${LINKED[gzip]} zstd ${LINKED[zstd]} lz4_raw ${LINKED[lz4_raw]} brotli ${LINKED[brotli]}"

PSQL=(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X)

W="$PGC_WORKDIR/cus"
rm -rf "$W"; mkdir -p "$W"; chmod 755 "$W"
GEN="$(python3 "$TESTDIR/gen_codec_untrusted_sizes.py" "$W" 2>&1 | tail -1)"
fact() {	# fact NAME FIELD -> the field's value from the generator's facts line
	awk -v n="$1" -v f="$2" '$1 == n { for (i = 2; i <= NF; i++) if (index($i, f "=") == 1) print substr($i, length(f) + 2) }' "$W/facts.txt" 2>/dev/null
}
rp() { echo "SELECT count(*) || '|' || sum(c) FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t(c int)"; }
av() { echo "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/$1.avro')"; }
DECODE="XX001 could not decode Parquet column 0 in row group 0"
# want FILE CODEC WANT -> WANT when the build decodes CODEC, else its 0A000 refusal
want() {
	if [ "${LINKED[$2]}" = yes ]; then echo "$3"
	else echo "0A000 Parquet file \"$W/$1.parquet\" column \"c\" is compressed with ${NAME[$2]}, which this build cannot decode"; fi
}

# err_of SQL -> "SQLSTATE message" of the statement's error, or "ok VALUE".
err_of() {
	local out
	out="$("${PSQL[@]}" -qtA -v ON_ERROR_STOP=1 -v VERBOSITY=verbose \
		-c "SET statement_timeout = '120s'" -c "$1" 2>&1)" && { echo "ok $(tail -1 <<<"$out")"; return; }
	sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1
}
# peak FIELD SQL MB -> "<err_of> | under MB MB", or the growth: FIELD is VmPeak or
# VmHWM, read by the backend itself before and after SQL.
peak() {
	local st out base pk err
	st="SELECT substring(pg_read_file('/proc/self/status') from '$1:\s*(\d+)')"
	out="$("${PSQL[@]}" -At -v VERBOSITY=verbose -c "SET statement_timeout = '120s'" \
		-c "$st" -c "$2" -c "$st" 2>&1)"
	base="$(sed -n 2p <<<"$out")"; pk="$(tail -1 <<<"$out")"
	err="$(sed -n 's/^ERROR:  \([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1)"
	[ -n "$err" ] || err="ok $(sed -n 3p <<<"$out")"
	if pgc_is_number "$base" && pgc_is_number "$pk"; then
		if [ $((pk - base)) -lt $(($3 * 1024)) ]; then echo "$err | under $3 MB"
		else echo "$err | rose $((pk - base)) kB"; fi
	else
		echo "(no reading: $(tr '\n' ' ' <<<"$out"))"
	fi
}

check "premise: the generator wrote every file" "$GEN" "wrote 31 files"
check "premise: pyarrow reads every honest page as 0, 7, 14, 21" \
	"$(for c in none snappy gzip zstd lz4_raw brotli; do printf '%s:%s ' "$c" "$(fact ok_$c pyarrow)"; done)" \
	"none:0,7,14,21 snappy:0,7,14,21 gzip:0,7,14,21 zstd:0,7,14,21 lz4_raw:0,7,14,21 brotli:0,7,14,21 "
check "premise: Python's zlib inflates the GZIP bomb to 1073741822 bytes" "$(fact bomb_gzip zlib)" "ok:1073741822"

# ---- still reads -------------------------------------------------------------------
for c in none snappy gzip zstd lz4_raw brotli; do
	check "an honest ${NAME[$c]} page reads as four values summing to 42" \
		"$(err_of "$(rp ok_$c)")" "$(want ok_$c $c "ok 4|42")"
done

# ---- the ZSTD window (#2433's review, B1) -------------------------------------------
# One frame of the 16 bytes in one raw block, three headers. Decoded into the page's
# own buffer, none allocates a window; a decoder that keeps its own allocates the
# window the frame names, 128 MiB for zstd_win27.
check "premise: pyarrow reads the three hand-built ZSTD frames as 0, 7, 14, 21" \
	"$(for f in zstd_size zstd_win10 zstd_win27; do printf '%s:%s ' "$f" "$(fact $f pyarrow)"; done)" \
	"zstd_size:0,7,14,21 zstd_win10:0,7,14,21 zstd_win27:0,7,14,21 "
check "a ZSTD page whose frame states its content size reads as four values summing to 42 without a 16 MB VmPeak" \
	"$(peak VmPeak "$(rp zstd_size)" 16)" "$(want zstd_size zstd "ok 4|42") | under 16 MB"
check "a ZSTD page whose frame states no content size and a 2^10 window reads as four values summing to 42 without a 16 MB VmPeak" \
	"$(peak VmPeak "$(rp zstd_win10)" 16)" "$(want zstd_win10 zstd "ok 4|42") | under 16 MB"
check "a ZSTD page whose frame states no content size and a 2^27 window reads as four values summing to 42 without a 16 MB VmPeak" \
	"$(peak VmPeak "$(rp zstd_win27)" 16)" "$(want zstd_win27 zstd "ok 4|42") | under 16 MB"

# ---- 2. SNAPPY's length varint ----------------------------------------------------
for h in 3ffffff0 7fffffff ffffffff; do
	check "a SNAPPY page whose stream claims 0x$h bytes against a usize of 16 is refused XX001 without a 256 MB VmPeak" \
		"$(peak VmPeak "$(rp snappy_claim_$h)" 256)" "$DECODE | under 256 MB"
done
check "a SNAPPY page whose usize and stream agree on 0x3FFFFFF0 bytes from 17 is refused XX001 without a 256 MB VmPeak" \
	"$(peak VmPeak "$(rp snappy_bound)" 256)" "$DECODE | under 256 MB"
check "a SNAPPY page whose stream claims 128 MiB within the 64/3 bound against a usize of 16 is refused XX001 without a 96 MB VmPeak" \
	"$(peak VmPeak "$(rp snappy_mismatch)" 96)" "$DECODE | under 96 MB"

# ---- 3. the size guard -------------------------------------------------------------
for c in gzip zstd lz4_raw brotli; do
	check "a ${NAME[$c]} page with usize 0x3FFFFFFF, MaxAllocSize, is refused XX001" \
		"$(err_of "$(rp max_$c)")" "$(want max_$c $c "$DECODE")"
	check "a ${NAME[$c]} page with usize 0x3FFFFFFE is refused XX001" \
		"$(err_of "$(rp maxm1_$c)")" "$(want maxm1_$c $c "$DECODE")"
done

# ---- 5 and 6. the Avro entry array -------------------------------------------------
check "an Avro block claiming 6000000 empty-record entries in 0 bytes is refused XX001" \
	"$(err_of "$(av avro_empty_6m)")" \
	"XX001 columnar: Avro data block in \"$W/avro_empty_6m.avro\" claims 6000000 entries in 0 bytes"
check "an Avro block claiming 6000000 entries in 1 byte is refused XX001 without a 256 MB VmHWM" \
	"$(peak VmHWM "$(av avro_int_6m)" 256)" \
	"XX001 columnar: Avro data block in \"$W/avro_int_6m.avro\" claims 6000000 entries in 1 byte | under 256 MB"
check "an Avro block claiming 6500000 entries in 1 byte is refused XX001, not XX000" \
	"$(err_of "$(av avro_int_6m5)")" \
	"XX001 columnar: Avro data block in \"$W/avro_int_6m5.avro\" claims 6500000 entries in 1 byte"
check "an Avro manifest of 6500000 one-byte entries, more than a 1 GiB array holds, is refused 54000, not XX000" \
	"$(err_of "$(av avro_int_6m5_full)" | sed 's/exceeds [0-9]* entries/exceeds N entries/')" \
	"54000 columnar: Avro manifest exceeds N entries"
check "an Avro block of 6000000 bytes claiming 6000000 entries, the second corrupt, is refused XX001 without a 256 MB VmHWM" \
	"$(peak VmHWM "$(av avro_int_6m_bad)" 256)" "XX001 columnar: corrupt Avro manifest entry | under 256 MB"
GROW="$("${PSQL[@]}" -qtA -c "SET client_min_messages = debug1" -c "$(av avro_blocks_4096)" 2>&1)"
check "4096 Avro blocks of one entry each read as 4096 entries" "$(grep -E '^[0-9]+$' <<<"$GROW")" "4096"
N="$(sed -n 's/.*pgcolumnar avro: entries=4096 blocks=4096 array_grows=\([0-9]*\)$/\1/p' <<<"$GROW")"
if pgc_is_number "$N"; then
	if [ "$N" -le 16 ]; then G=yes; else G="no (grew $N times)"; fi
else
	G="no DEBUG1 line ($(grep -m1 -i 'avro' <<<"$GROW"))"
fi
check "4096 Avro blocks of one entry each grow the entry array at most 16 times" "$G" "yes"

# ---- 1. the decoder state on a failed allocation ------------------------------------
# One backend: it waits for an address-space limit to arrive from outside, fails
# once to warm up, then reads FILE N times, each read in its own subtransaction,
# and returns "<the SQLSTATEs seen> <VmRSS growth in kB>".
q "CREATE OR REPLACE FUNCTION pgc_cus_fail_loop(f text, n int) RETURNS text LANGUAGE plpgsql AS \$\$
DECLARE r0 bigint; r1 bigint; st text; states text := ''; lim text; i int;
BEGIN
  FOR i IN 1..500 LOOP
    lim := substring(pg_read_file('/proc/self/limits') from 'Max address space +(\S+)');
    EXIT WHEN lim <> 'unlimited';
    PERFORM pg_sleep(0.01);
  END LOOP;
  IF lim = 'unlimited' THEN RETURN 'no address-space limit arrived'; END IF;
  BEGIN PERFORM count(*) FROM pgcolumnar.read_parquet(f) AS t(c int); EXCEPTION WHEN others THEN NULL; END;
  r0 := substring(pg_read_file('/proc/self/status') from 'VmRSS:\s*(\d+)')::bigint;
  FOR i IN 1..n LOOP
    BEGIN
      PERFORM count(*) FROM pgcolumnar.read_parquet(f) AS t(c int);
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
	env PATH="$PGC_BINDIR:$PATH" PGAPPNAME=pgc_cus_leak psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -qAt -v VERBOSITY=verbose -c "SET statement_timeout = '300s'" \
		-c "SELECT pgc_cus_fail_loop('$W/$1.parquet', 4000)" >"$out" 2>&1 &
	bg=$!
	pid=""
	for i in $(seq 1 1000); do
		pid="$(q "SELECT pid FROM pg_stat_activity WHERE application_name = 'pgc_cus_leak' AND state = 'active'")"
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
CTRL="$(fail_loop maxm1_lz4_raw)"
echo "-- 4000 reads of maxm1_lz4_raw, the control, under the limit: [$CTRL] (states, VmRSS growth kB)"
check "premise: each of 4000 reads of a LZ4_RAW page of usize 0x3FFFFFFE, which holds no decoder state, under the address-space limit fails 53200" \
	"${CTRL% *}" "$(if [ "${LINKED[lz4_raw]}" = yes ]; then echo 53200; else echo 0A000; fi)"
for c in gzip zstd brotli; do
	LEAK="$(fail_loop maxm1_$c)"
	echo "-- 4000 reads of maxm1_$c under the limit: [$LEAK]"
	check "each of 4000 reads of a ${NAME[$c]} page of usize 0x3FFFFFFE under the address-space limit fails 53200" \
		"${LEAK% *}" "$(if [ "${LINKED[$c]}" = yes ]; then echo 53200; else echo 0A000; fi)"
	if pgc_is_number "${LEAK##* }" && pgc_is_number "${CTRL##* }"; then
		D=$(( ${LEAK##* } - ${CTRL##* } ))
		if [ "$D" -lt 2048 ]; then LEAKV=yes; else LEAKV="no (grew $D kB more than the control)"; fi
	else
		LEAKV="no reading: [$LEAK] [$CTRL]"
	fi
	check "4000 ${NAME[$c]} reads whose output buffer cannot be allocated grow one backend by under 2 MiB more than 4000 LZ4_RAW reads that fail the same way" \
		"$LEAKV" "yes"
done

# ---- 4. cancel ---------------------------------------------------------------------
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
for c in gzip zstd brotli; do
	SQL="$(rp bomb_$c)"
	T=""
	for i in 1 2; do
		r="$(timed "$SQL")"
		if [ "${r%% *}" != ok ]; then T="(read refused ${r%% *})"; break; fi
		if ! pgc_is_number "${r#* }"; then T="(no reading: $r)"; break; fi
		[ -z "$T" ] || [ "${r#* }" -lt "$T" ] && T="${r#* }"
	done
	echo "-- one uncancelled read of bomb_$c, best of two: $T ms"
	if pgc_is_number "$T"; then
		TO=$((T * 3 / 10)); BOUND=$((T / 8))
		LAT=""
		for i in 1 2 3; do
			r="$(timed "$SQL" "$TO")"
			if [ "${r%% *}" != 57014 ] || ! pgc_is_number "${r#* }"; then LAT="(read: $r)"; break; fi
			l=$(( ${r#* } - TO ))
			[ -z "$LAT" ] || [ "$l" -lt "$LAT" ] && LAT="$l"
			[ "$LAT" -lt "$BOUND" ] && break
		done
		echo "-- statement_timeout ${TO} ms: ended ${LAT} ms past it, best of up to three; bound ${BOUND} ms"
		if pgc_is_number "$LAT" && [ "$LAT" -lt "$BOUND" ]; then CANCEL=yes
		else CANCEL="no ($LAT ms past a ${TO} ms timeout, bound ${BOUND})"; fi
		PREM="$([ "$T" -ge 120 ] && echo yes || echo "no ($T ms)")"
	else
		CANCEL="$T" PREM="$T"
	fi
	NOLIB="$(if [ "${LINKED[$c]}" = yes ]; then echo yes; else echo "(read refused 0A000)"; fi)"
	check "premise: one uncancelled read of a ${NAME[$c]} page of 0x3FFFFFFE zeros runs to its end and takes at least 120 ms" \
		"$PREM" "$NOLIB"
	check "a statement_timeout mid-decode of a ${NAME[$c]} page of 0x3FFFFFFE zeros ends the statement 57014 within an eighth of one read's time" \
		"$CANCEL" "$NOLIB"
done

# ---- survival ----------------------------------------------------------------------
NOW="$(crashes)"
if [[ "$CRASHES_BEFORE" =~ ^[0-9]+$ && "$NOW" =~ ^[0-9]+$ ]]; then
	check "no backend died on any of these files" "$(q 'SELECT 1')|$(( NOW - CRASHES_BEFORE ))" "1|0"
else
	check "no backend died on any of these files" "crash count unreadable" "1|0"
fi

rm -rf "$W"
pgc_summary
