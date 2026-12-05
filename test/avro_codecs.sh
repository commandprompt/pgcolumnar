#!/usr/bin/env bash
#
# Avro codecs in Iceberg manifests and manifest lists (#2124). Iceberg writers
# compress manifests with the Avro codec the table names in
# write.avro.compression-codec: Java Iceberg's default is gzip (Avro "deflate"),
# and it also writes zstd ("zstandard") and snappy. pyiceberg also writes bzip2.
# The reader decoded only "null" and "deflate" and refused the rest with 0A000,
# so a table written with zstd or snappy manifests could not be read at all.
#
# Every fixture comes from test/gen_avro_codec.py, which the twin calls the same
# way. It re-encodes the committed real manifest (pyiceberg's, the oracle of
# test/avro_manifest.sh) block by block, keeping its schema, metadata, sync marker
# and object counts, and checks each file it writes by decoding it back with an
# independent decoder. The hostile files are built by hand from the formats' own
# rules, so no library decides their shape.
#
# What decides each check:
#   - decoding: the rows of the re-encoded file equal the committed file's rows,
#     by md5 over every column, for read_avro_manifest, read_manifest_list and a
#     whole table through iceberg_scan;
#   - snappy's CRC: Avro follows each snappy block with the big-endian CRC32 of
#     the UNCOMPRESSED bytes. A flipped CRC, the right CRC little-endian, and a
#     CRC of the compressed bytes are each XX001;
#   - bounds: no allocation is sized from a claim the bytes cannot back. A snappy
#     length header past the format's 64/3 expansion bound is refused before
#     decoding; a zstd frame stating more than AV_MAX_BLOCK is refused before
#     decoding (54000, not palloc's XX000); a frame stating no size grows to
#     AV_MAX_BLOCK and stops (54000); blocks holding no object still count
#     toward AV_MAX_TOTAL (54000);
#   - refusals: bzip2 stays refused with 0A000, naming the codec and the file.
#     A build without libzstd refuses zstandard the same way. Whether this build
#     has libzstd is read from the installed module, and a premise ties that to
#     how it reads a ZSTD Parquet page (#2384 review, B1).
#
# Usage:  test/avro_codecs.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

TESTDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
FX="$TESTDIR/fixtures/iceberg"
GEN="$TESTDIR/gen_avro_codec.py"
[ -f "$FX/manifest-0.avro" ] || pgc_skip fixture "iceberg manifest fixtures are missing"
python3 -c 'import pyarrow' 2>/dev/null || pgc_skip pyarrow "pyarrow writes the snappy and zstd fixtures"

# Backends killed by a signal, from the server log: a number, or nothing when the
# log can't be read. A fresh connection answers again after crash recovery, so
# the survival check also requires that this count has not moved.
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
# refusal SQL STATE WORD... -> "STATE|words:yes" when the error has that SQLSTATE
# and its message holds every WORD, else what it got.
refusal() {
	local sql="$1" want="$2" e w ok=yes
	shift 2
	e="$(err_of "$sql")"
	[ "${e%% *}" = "$want" ] || ok=no
	for w in "$@"; do case "$e" in *"$w"*) ;; *) ok=no ;; esac; done
	if [ "$ok" = yes ]; then echo "$want|words:yes"; else echo "got [$e]"; fi
}

W="$PGC_WORKDIR/avc"
rm -rf "$W"; mkdir -p "$W"
gen() {	# gen OUT ARGS... -> runs the generator, echoes its last line
	python3 "$GEN" "$@" 2>&1 | tail -1
}

# ---- does this build have libzstd? -------------------------------------------
# From the installed module: a build with libzstd references ZSTD_decompress,
# which columnar's own zstd codec calls. A columnar table cannot tell: its writer
# falls back to a built-in codec without libzstd (#2384 review, B1).
SO="$("$PGC_PG_CONFIG" --pkglibdir)/pgcolumnar.so"
if [ ! -r "$SO" ]; then ZSTD="unread: $SO"
elif grep -q ZSTD_decompress "$SO"; then ZSTD=yes
else ZSTD=no; fi
echo "-- this build has libzstd: $ZSTD"

# ---- the source and its controls ---------------------------------------------
cp "$FX/manifest-0.avro" "$W/m.avro"
cp "$FX/manifest-list.avro" "$W/l.avro"
# rows SQL -> its one value, or, when it fails, lib.sh's QUERY_ERROR.N with the
# error: unique to this failure, so two failed reads never compare equal.
rows() {
	local e seq
	e="$(err_of "$1")"
	if [ "$e" = ok ]; then q "$1"; return; fi
	seq=$(( $(cat "$PGC_WORKDIR/.query_error_seq" 2>/dev/null || echo 0) + 1 ))
	echo "$seq" > "$PGC_WORKDIR/.query_error_seq"
	echo "QUERY_ERROR.$seq ($e)"
}
rows_m() { rows "SELECT count(*) || '|' || md5(string_agg(t::text, ';' ORDER BY t::text)) FROM pgcolumnar.read_avro_manifest('$1') t"; }
rows_l() { rows "SELECT count(*) || '|' || md5(string_agg(t::text, ';' ORDER BY t::text)) FROM pgcolumnar.read_manifest_list('$1') t"; }
ORACLE_M="$(rows_m "$W/m.avro")"
ORACLE_L="$(rows_l "$W/l.avro")"
EXP_N="$(python3 -c "import json;print(len(json.load(open('$FX/expected.json'))['entries']))")"
check "premise: the committed deflate manifest decodes to the oracle's entry count" \
	"${ORACLE_M%%|*}" "$EXP_N"

GENOK=""
for c in null deflate snappy zstandard bzip2; do
	GENOK+="$c:$(gen transcode "$W/m.avro" "$c" "$W/m-$c.avro") "
	gen transcode "$W/l.avro" "$c" "$W/l-$c.avro" >/dev/null
done
for v in "snappy badcrc" "snappy crcle" "snappy crccomp" "zstandard frames" "zstandard nosize" "zstandard window27" "zstandard window28"; do
	set -- $v
	GENOK+="$1-$2:$(gen transcode "$W/m.avro" "$1" "$W/m-$1-$2.avro" "$2") "
done
check "premise: the generator wrote every re-encoded manifest and decoded each back to the source blocks" \
	"$GENOK" "null:roundtrip ok 2 deflate:roundtrip ok 2 snappy:roundtrip ok 2 zstandard:roundtrip ok 2 bzip2:roundtrip ok 2 snappy-badcrc:roundtrip ok 2 snappy-crcle:roundtrip ok 2 snappy-crccomp:roundtrip ok 2 zstandard-frames:roundtrip ok 2 zstandard-nosize:roundtrip ok 2 zstandard-window27:roundtrip ok 2 zstandard-window28:roundtrip ok 2 "
check "premise: the re-encoded null and deflate copies read as the committed manifest, so re-encoding keeps the content" \
	"$(rows_m "$W/m-null.avro") $(rows_m "$W/m-deflate.avro")" "$ORACLE_M $ORACLE_M"

# ---- decoding ----------------------------------------------------------------
check "a snappy manifest reads as the deflate one" "$(rows_m "$W/m-snappy.avro")" "$ORACLE_M"
check "a snappy manifest list reads as the deflate one" "$(rows_l "$W/l-snappy.avro")" "$ORACLE_L"
zstd_case() {	# zstd_case NAME PATH ORACLE ROWS_FN
	if [ "$ZSTD" = yes ]; then
		check "$1" "$($4 "$2")" "$3"
	else
		check "$1" "$(refusal "SELECT count(*) FROM pgcolumnar.$5('$2')" 0A000 zstandard "$2")" "0A000|words:yes"
	fi
}
zstd_case "a zstandard manifest reads as the deflate one (refused 0A000 naming the codec and file without libzstd)" \
	"$W/m-zstandard.avro" "$ORACLE_M" rows_m read_avro_manifest
zstd_case "a zstandard manifest list reads as the deflate one (refused 0A000 naming the codec and file without libzstd)" \
	"$W/l-zstandard.avro" "$ORACLE_L" rows_l read_manifest_list
zstd_case "a zstandard block of two concatenated frames reads as one block (refused without libzstd)" \
	"$W/m-zstandard-frames.avro" "$ORACLE_M" rows_m read_avro_manifest
zstd_case "a zstandard frame that states no content size reads as the deflate one (refused without libzstd)" \
	"$W/m-zstandard-nosize.avro" "$ORACLE_M" rows_m read_avro_manifest
# libzstd streaming with no stated size, as Java's zstd-jni does, names a 2^27
# window at level 22 (2^25 and 2^26 at 20 and 21): a lower window cap would refuse
# real files (#2384 review, B2).
zstd_case "a zstandard frame naming a 2^27-byte window, as libzstd's level 22 writes, reads as the deflate one (refused without libzstd)" \
	"$W/m-zstandard-window27.avro" "$ORACLE_M" rows_m read_avro_manifest

# A whole table: warehouse_day's manifest list and manifest, both re-encoded.
table_rows() { rows "SELECT count(*) || '|' || md5(string_agg(t::text, ';' ORDER BY t::text))
                  FROM pgcolumnar.iceberg_scan('$1') AS t(id bigint, dt date)"; }
for c in deflate snappy zstandard; do
	rm -rf "$W/wh-$c"; mkdir -p "$W/wh-$c"
	cp -r "$FX/warehouse_day/db" "$W/wh-$c/db"; chmod -R u+rwX "$W/wh-$c"
	for f in "$W/wh-$c"/db/byday/metadata/*.avro; do
		gen transcode "$f" "$c" "$f.new" >/dev/null && mv "$f.new" "$f"
	done
done
md_of() { ls "$W/wh-$1"/db/byday/metadata/*.metadata.json | sort | tail -1; }
# The committed table's data files are ZSTD Parquet: a build with libzstd reads
# them, and one without refuses them 0A000 naming ZSTD. That must agree with the
# module probe above.
rm -rf "$W/wh-orig"; mkdir -p "$W/wh-orig"
cp -r "$FX/warehouse_day/db" "$W/wh-orig/db"; chmod -R u+rwX "$W/wh-orig"
PQZ="$(err_of "SELECT count(*) FROM pgcolumnar.iceberg_scan('$(md_of orig)') AS t(id bigint, dt date)")"
case "$PQZ" in ok) PQZ=yes ;; "0A000 "*ZSTD*) PQZ=no ;; esac
check "premise: the module references libzstd exactly when it reads a ZSTD Parquet page" "$ZSTD" "$PQZ"
# So that a build without libzstd reads them, each table's data files are
# rewritten uncompressed (#2384 review, B1). The manifests stay as encoded above.
PLAIN=""
for c in deflate snappy zstandard; do PLAIN+="$(gen plain-parquet "$W/wh-$c/db") "; done
check "premise: the generator rewrote each table's data files uncompressed and read them back" \
	"$PLAIN" "plain 3 rows=3 codecs=UNCOMPRESSED plain 3 rows=3 codecs=UNCOMPRESSED plain 3 rows=3 codecs=UNCOMPRESSED "
ORACLE_T="$(table_rows "$(md_of deflate)")"
check "premise: the deflate table reads its 3 rows through iceberg_scan" "${ORACLE_T%%|*}" "3"
check "a table whose manifest list and manifest are snappy reads as the deflate table" \
	"$(table_rows "$(md_of snappy)")" "$ORACLE_T"
if [ "$ZSTD" = yes ]; then
	check "a table whose manifest list and manifest are zstandard reads as the deflate table (refused without libzstd)" \
		"$(table_rows "$(md_of zstandard)")" "$ORACLE_T"
else
	check "a table whose manifest list and manifest are zstandard reads as the deflate table (refused without libzstd)" \
		"$(refusal "SELECT count(*) FROM pgcolumnar.iceberg_scan('$(md_of zstandard)') AS t(id bigint, dt date)" 0A000 zstandard .avro)" "0A000|words:yes"
fi

# ---- Java Iceberg's own manifests ---------------------------------------------
# Written by Java Iceberg 1.12 with write.manifest.compression-codec (#2124 review,
# B2; test/fixtures/java_avro_codecs/README.md). Java states no zstd content size,
# so these take the streamed path real files take. Each is judged against its own
# null re-encoding, which the generator's independent decoder wrote, so no codec
# path of the reader under test decides the oracle.
JX="$TESTDIR/fixtures/java_avro_codecs"
JAVA="snappy-manifest-700entries-3blocks snappy-manifest-1entry-1block zstd-manifest-700entries-3blocks zstd-manifest-1entry-1block"
JFACTS=""; JCOUNT=""
for j in $JAVA; do
	cp "$JX/java-$j.avro" "$W/j-$j.avro"
	gen transcode "$W/j-$j.avro" null "$W/j-$j-null.avro" >/dev/null
	JFACTS+="$(gen facts "$W/j-$j.avro"); "
	JCOUNT+="$(rows_m "$W/j-$j-null.avro" | cut -d'|' -f1) "
done
check "premise: Java's manifests re-encode to null with 700, 1, 700 and 1 entries" "$JCOUNT" "700 1 700 1 "
check "premise: Java's snappy CRCs are big-endian over the decoded bytes, and its zstd blocks are one frame each stating no content size" \
	"$JFACTS" "snappy blocks=3 crc=be length=decoded; snappy blocks=1 crc=be length=decoded; zstandard blocks=3 frames=1 fcs=none; zstandard blocks=1 frames=1 fcs=none; "
check "Java Iceberg's 700-entry snappy manifest reads as its null re-encoding" \
	"$(rows_m "$W/j-snappy-manifest-700entries-3blocks.avro")" "$(rows_m "$W/j-snappy-manifest-700entries-3blocks-null.avro")"
check "Java Iceberg's 1-entry snappy manifest reads as its null re-encoding" \
	"$(rows_m "$W/j-snappy-manifest-1entry-1block.avro")" "$(rows_m "$W/j-snappy-manifest-1entry-1block-null.avro")"
zstd_case "Java Iceberg's 700-entry zstandard manifest reads as its null re-encoding (refused without libzstd)" \
	"$W/j-zstd-manifest-700entries-3blocks.avro" "$(rows_m "$W/j-zstd-manifest-700entries-3blocks-null.avro")" rows_m read_avro_manifest
zstd_case "Java Iceberg's 1-entry zstandard manifest reads as its null re-encoding (refused without libzstd)" \
	"$W/j-zstd-manifest-1entry-1block.avro" "$(rows_m "$W/j-zstd-manifest-1entry-1block-null.avro")" rows_m read_avro_manifest

# ---- snappy's CRC -------------------------------------------------------------
check "a snappy block whose CRC is flipped is refused XX001" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/m-snappy-badcrc.avro')" XX001 CRC)" "XX001|words:yes"
check "a snappy block whose CRC is written little-endian is refused XX001" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/m-snappy-crcle.avro')" XX001 CRC)" "XX001|words:yes"
check "a snappy block whose CRC covers the compressed bytes is refused XX001" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/m-snappy-crccomp.avro')" XX001 CRC)" "XX001|words:yes"

# ---- bounds -------------------------------------------------------------------
for b in snappy-claim snappy-total snappy-window snappy-long snappy-longlit snappy-max zstd-fcs-huge zstd-fcs-short zstd-fcs-window zstd-over zstd-over-w27 zstd-max zstd-total zstd-trunc; do
	gen bomb "$b" "$W/bomb-$b.avro" >/dev/null
done
# One byte past ceil(9 * 64 / 3), so a loosened bound passes it (#2384 review, N2).
check "a snappy length header claiming more than 64/3 of its compressed bytes is refused XX001 before decoding" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/bomb-snappy-claim.avro')" XX001 snappy claims)" "XX001|words:yes"
check "snappy blocks holding no object still count toward the 1 GiB total and are refused 54000" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/bomb-snappy-total.avro')" 54000 "decompresses past")" "54000|words:yes"
zstd_bound() {	# zstd_bound NAME FILE STATE WORD
	if [ "$ZSTD" = yes ]; then
		check "$1" "$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$2')" "$3" "$4")" "$3|words:yes"
	else
		check "$1" "$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$2')" 0A000 zstandard "$2")" "0A000|words:yes"
	fi
}
zstd_bound "a zstd frame stating 1 TiB is refused 54000 before decoding, not sized from the frame (0A000 without libzstd)" \
	"$W/bomb-zstd-fcs-huge.avro" 54000 states
zstd_bound "a zstd frame stating 100 bytes and holding 50 is refused XX001 (0A000 without libzstd)" \
	"$W/bomb-zstd-fcs-short.avro" XX001 zstd
# A frame that states no size and ends before its last block. A streaming decoder
# would wait for more input; the reader's walk over the frame's block headers
# refuses it before decoding.
zstd_bound "a zstd frame stating no size that ends before its last block is refused XX001 (0A000 without libzstd)" \
	"$W/bomb-zstd-trunc.avro" XX001 zstd
zstd_bound "a zstd frame stating no size that expands past AV_MAX_BLOCK is refused 54000 (0A000 without libzstd)" \
	"$W/bomb-zstd-over.avro" 54000 "exceeds"
zstd_bound "zstd blocks holding no object still count toward the 1 GiB total and are refused 54000 (0A000 without libzstd)" \
	"$W/bomb-zstd-total.avro" 54000 "decompresses past"
# A frame naming a window past AV_ZSTD_WINDOW_LOG (2^27) is refused before libzstd
# allocates it: the real manifest, in raw blocks, under a 2^28 window.
zstd_bound "a zstandard frame naming a 2^28-byte window, past the 2^27 limit, is refused XX001 (0A000 without libzstd)" \
	"$W/m-zstandard-window28.avro" XX001 "zstd"

# EXACTLY AV_MAX_BLOCK is allowed, in each codec (#2384 review, N1): one empty
# block of 256 MiB reads, holding no entry.
check "a snappy block of exactly AV_MAX_BLOCK bytes decodes" \
	"$(rows "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/bomb-snappy-max.avro')")" "0"
if [ "$ZSTD" = yes ]; then
	check "a zstd block of exactly AV_MAX_BLOCK bytes decodes (refused 0A000 without libzstd)" \
		"$(rows "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/bomb-zstd-max.avro')")" "0"
else
	check "a zstd block of exactly AV_MAX_BLOCK bytes decodes (refused 0A000 without libzstd)" \
		"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/bomb-zstd-max.avro')" 0A000 zstandard "$W/bomb-zstd-max.avro")" "0A000|words:yes"
fi

# THE WINDOW BETWEEN AV_MAX_BLOCK (256 MiB) AND palloc's MaxAllocSize (1 GiB). A
# claim past 1 GiB is refused by palloc itself, so only a claim inside the window
# shows that our bound refuses it (#2124 review). Without the bound, palloc grants
# 512 MiB untouched and the short output fails later, as XX001.
check "a snappy length header claiming 512 MiB, inside the 64/3 bound, is refused 54000 by the block limit" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/bomb-snappy-window.avro')" 54000 exceeds)" "54000|words:yes"
zstd_bound "a zstd frame stating 512 MiB, inside palloc's limit, is refused 54000 before decoding (0A000 without libzstd)" \
	"$W/bomb-zstd-fcs-window.avro" 54000 states

# PEAK MEMORY, where the decoder writes real output before it refuses. One session
# reads the backend's peak resident memory, reads FILE, and reads it again:
# "<sqlstate> peak under MB MB", or the growth, or why it could not be read.
peak() {	# peak FILE MB
	local hwm out base err pk
	hwm="SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v VERBOSITY=verbose -c "$hwm" \
		-c "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$1')" -c "$hwm" 2>&1)"
	base="$(sed -n 1p <<<"$out")"; pk="$(tail -1 <<<"$out")"
	err="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	if pgc_is_number "$base" && pgc_is_number "$pk"; then
		if [ $((pk - base)) -lt $(($2 * 1024)) ]; then echo "${err:-ok} peak under $2 MB"
		else echo "${err:-ok} peak rose $((pk - base)) kB"; fi
	else
		echo "(no reading: $(tr '\n' ' ' <<<"$out"))"
	fi
}
# A stream that writes past its own length header stops there: decoding on to the
# end would write 200 MiB.
check "a snappy stream that writes past its length header is refused XX001 with peak memory under 64 MB" \
	"$(peak "$W/bomb-snappy-long.avro" 64)" "XX001 peak under 64 MB"
# One 100 MiB literal under a 1 MiB claim (#2384 review, B3). Reading the file
# costs its 100 MiB; copying the literal past the claim would cost another 128.
check "a snappy literal that runs past its length header is refused XX001 with peak memory under 170 MB" \
	"$(peak "$W/bomb-snappy-longlit.avro" 170)" "XX001 peak under 170 MB"
# 9 empty blocks of 128 MiB: one block's buffer and the file at a time, under
# AV_MAX_BLOCK (measured: 182 MB snappy, 130 MB zstd). Keeping every block would
# pass 1 GiB, and a snappy buffer rounded up to 256 MiB, 310 MB.
check "refusing 9 empty snappy blocks of 128 MiB keeps peak memory under 256 MB" \
	"$(peak "$W/bomb-snappy-total.avro" 256)" "54000 peak under 256 MB"
if [ "$ZSTD" = yes ]; then ZW=54000; else ZW=0A000; fi
# The frame fills one whole block before it is refused: AV_MAX_BLOCK + 64 MiB
# (measured: 257 MB).
check "refusing a zstd frame that grows past AV_MAX_BLOCK keeps peak memory under 320 MB (0A000 without libzstd)" \
	"$(peak "$W/bomb-zstd-over.avro" 320)" "$ZW peak under 320 MB"
check "refusing 9 empty zstd blocks of 128 MiB keeps peak memory under 256 MB (0A000 without libzstd)" \
	"$(peak "$W/bomb-zstd-total.avro" 256)" "$ZW peak under 256 MB"
# The same frame naming a 2^27 window: libzstd's window, outside palloc, is
# resident once the output passes it. AV_MAX_BLOCK + 128 MiB + 64 MiB (#2384
# review, B2).
check "refusing a zstd frame naming a 2^27-byte window that grows past AV_MAX_BLOCK keeps peak memory under 448 MB (0A000 without libzstd)" \
	"$(peak "$W/bomb-zstd-over-w27.avro" 448)" "$ZW peak under 448 MB"

# ---- refusals -----------------------------------------------------------------
check "a bzip2 manifest is refused 0A000, naming the codec and the file" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/m-bzip2.avro')" 0A000 bzip2 "$W/m-bzip2.avro")" "0A000|words:yes"
check "a bzip2 manifest list is refused 0A000, naming the codec and the file" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_manifest_list('$W/l-bzip2.avro')" 0A000 bzip2 "$W/l-bzip2.avro")" "0A000|words:yes"

# ---- survival -----------------------------------------------------------------
NOW="$(crashes)"
if [[ "$CRASHES_BEFORE" =~ ^[0-9]+$ && "$NOW" =~ ^[0-9]+$ ]]; then
	check "no backend died on any of these files" "$(q 'SELECT 1')|$(( NOW - CRASHES_BEFORE ))" "1|0"
else
	check "no backend died on any of these files" "crash count unreadable" "1|0"
fi

rm -rf "$W"
pgc_summary
