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
#     A build without libzstd refuses zstandard the same way.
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
# A columnar table compressed with zstd takes a row only when the library is
# built in; otherwise the write is refused with "compiled without zstd".
q "CREATE TABLE avc_zprobe (a int) USING pgcolumnar WITH (compression = 'zstd')" >/dev/null
if [ "$(err_of "INSERT INTO avc_zprobe VALUES (1)")" = ok ]; then ZSTD=yes; else ZSTD=no; fi
echo "-- this build has libzstd: $ZSTD"

# ---- the source and its controls ---------------------------------------------
cp "$FX/manifest-0.avro" "$W/m.avro"
cp "$FX/manifest-list.avro" "$W/l.avro"
# rows SQL -> its one value, or "error: SQLSTATE message" when it fails.
rows() { local e; e="$(err_of "$1")"; if [ "$e" = ok ]; then q "$1"; else echo "error: $e"; fi; }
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
for v in "snappy badcrc" "snappy crcle" "snappy crccomp" "zstandard frames" "zstandard nosize"; do
	set -- $v
	GENOK+="$1-$2:$(gen transcode "$W/m.avro" "$1" "$W/m-$1-$2.avro" "$2") "
done
check "premise: the generator wrote every re-encoded manifest and decoded each back to the source blocks" \
	"$GENOK" "null:roundtrip ok 2 deflate:roundtrip ok 2 snappy:roundtrip ok 2 zstandard:roundtrip ok 2 bzip2:roundtrip ok 2 snappy-badcrc:roundtrip ok 2 snappy-crcle:roundtrip ok 2 snappy-crccomp:roundtrip ok 2 zstandard-frames:roundtrip ok 2 zstandard-nosize:roundtrip ok 2 "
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

# ---- snappy's CRC -------------------------------------------------------------
check "a snappy block whose CRC is flipped is refused XX001" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/m-snappy-badcrc.avro')" XX001 CRC)" "XX001|words:yes"
check "a snappy block whose CRC is written little-endian is refused XX001" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/m-snappy-crcle.avro')" XX001 CRC)" "XX001|words:yes"
check "a snappy block whose CRC covers the compressed bytes is refused XX001" \
	"$(refusal "SELECT count(*) FROM pgcolumnar.read_avro_manifest('$W/m-snappy-crccomp.avro')" XX001 CRC)" "XX001|words:yes"

# ---- bounds -------------------------------------------------------------------
for b in snappy-claim snappy-total zstd-fcs-huge zstd-fcs-short zstd-over zstd-total; do
	gen bomb "$b" "$W/bomb-$b.avro" >/dev/null
done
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
zstd_bound "a zstd frame stating no size that expands past AV_MAX_BLOCK is refused 54000 (0A000 without libzstd)" \
	"$W/bomb-zstd-over.avro" 54000 "exceeds"
zstd_bound "zstd blocks holding no object still count toward the 1 GiB total and are refused 54000 (0A000 without libzstd)" \
	"$W/bomb-zstd-total.avro" 54000 "decompresses past"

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
