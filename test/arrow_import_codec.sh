#!/usr/bin/env bash
#
# pgcolumnar.import_arrow reads compressed and dictionary-encoded Arrow IPC
# files (#2117).
#
# It refused both with 0A000: a record batch whose body was compressed with
# LZ4_FRAME or ZSTD, and any DictionaryBatch. pyarrow.feather.write_feather
# compresses with LZ4_FRAME by default, and pandas, polars and R write a
# categorical or factor column as a dictionary, so the default output of each
# could not be imported.
#
# The files come from test/arrow_codec_fixtures.py. pyarrow writes each
# well-formed one, and the generator patches pyarrow's output for the shapes
# pyarrow does not write: buffers stored uncompressed behind a length of -1
# inside a compressed body, a ZSTD frame that states no content size, and the
# malformed variants. Each well-formed import
# is compared by md5 with pyarrow's own reading of the same file, every row
# rendered as text in file order. Each malformed file must be refused with
# XX001, store no row, and leave the server up: the suite counts "terminated by
# signal" in the server log over those imports.
#
# The pytest twin is test/pytest/test_arrow_import_codec.py, with the same
# check names.
#
# Usage:  test/arrow_import_codec.sh [PG_CONFIG]
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null ||
	pgc_skip pyarrow "pyarrow not available; the Arrow codec and dictionary suite builds its files with it"

FX="$PGC_WORKDIR/codec"
mkdir -p "$FX" && chmod 755 "$FX"
declare -A F_PATH F_COLS F_ROWS F_MD5 F_FACTS
while IFS=$'\t' read -r _n _p _c _r _m _f; do
	F_PATH[$_n]="$_p"
	F_COLS[$_n]="$_c"
	F_ROWS[$_n]="$_r"
	F_MD5[$_n]="$_m"
	F_FACTS[$_n]="$_f"
done < <(python3 "$PGC_SRCDIR/test/arrow_codec_fixtures.py" "$FX" 2>"$PGC_WORKDIR/codec_fixtures.err")
check "premise: the fixture generator wrote all 46 files" "${#F_PATH[@]}" "46"

# fact NAME KEY -> the value of KEY in the facts the generator read from the file
fact() {
	local kv
	for kv in ${F_FACTS[$1]:-}; do
		case "$kv" in "$2="*) echo "${kv#*=}"; return;; esac
	done
	echo "(no $2 for $1)"
}

# ci_outcome SQL -> what the statement printed, or "SQLSTATE message" of its error
ci_outcome() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1;;
		*) printf '%s\n' "$out";;
	esac
}

# ci_import FIXTURE -> "<rows imported>|<md5 of the table>" after a successful
# import, or "<SQLSTATE message>|<rows stored>" after a refused one. The md5
# renders each row as the generator does: the columns in order, NULL as \N,
# joined by "|", the rows in rid order joined by newlines.
ci_import() {
	local t="ci_$1" cols="${F_COLS[$1]:-}" out expr part
	if [ -z "$cols" ]; then
		echo "(no fixture $1)"
		return
	fi
	# a crash in an earlier import must not fail this one too: wait out the
	# recovery, at most 60 s, so each refusal arm reports on its own file
	for _i in $(seq 1 60); do [ "$(q 'SELECT 1;')" = 1 ] && break; sleep 1; done
	psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t ($cols) USING pgcolumnar;"
	out="$(ci_outcome "SELECT pgcolumnar.import_arrow('$t', '${F_PATH[$1]}')")"
	case "$out" in
		'' | *[!0-9]*)
			echo "$out|$(q "SELECT count(*) FROM $t;")"
			return;;
	esac
	expr=""
	while IFS= read -r part; do
		part="${part# }"
		expr="$expr${expr:+, }coalesce(${part%% *}::text, '\\N')"
	done < <(tr ',' '\n' <<<"$cols")
	echo "$out|$(q "SELECT md5(string_agg(concat_ws('|', $expr), E'\n' ORDER BY rid)) FROM $t;")"
}

# ci_arm NAME FIXTURE: the import reads every row, with pyarrow's md5
ci_arm() {
	check_text "$1" "$(ci_import "$2")" "${F_ROWS[$2]:-?}|${F_MD5[$2]:-?}"
}

# A date renders in ISO form on every connection, as the generator renders it.
psql_run "ALTER DATABASE \"$PGC_DB\" SET datestyle TO ISO;"

# ---- premises: each fixture has the shape its arm is about -------------------
check "premise: the LZ4 stream and file are LZ4_FRAME-compressed in every buffer" \
	"$(fact lz4_stream codec) $(fact lz4_stream raw) / $(fact lz4_file format) $(fact lz4_file codec) $(fact lz4_file raw)" \
	"LZ4_FRAME 0 / file LZ4_FRAME 0"
check "premise: the ZSTD stream and file are ZSTD-compressed in every buffer" \
	"$(fact zstd_stream codec) $(fact zstd_stream raw) / $(fact zstd_file format) $(fact zstd_file codec) $(fact zstd_file raw)" \
	"ZSTD 0 / file ZSTD 0"
check "premise: the mixed bodies store 12 buffers behind a length of -1 and 12 compressed" \
	"$(fact lz4_mixed codec) $(fact lz4_mixed raw)/$(fact lz4_mixed compressed) $(fact zstd_mixed codec) $(fact zstd_mixed raw)/$(fact zstd_mixed compressed)" \
	"LZ4_FRAME 12/12 ZSTD 12/12"
check "premise: pyarrow's default Feather output is an LZ4_FRAME IPC file with a dictionary batch" \
	"$(fact feather_default format) $(fact feather_default codec) $(fact feather_default dicts)" \
	"file LZ4_FRAME 1"
check "premise: the dictionary stream carries 3 dictionary batches and 2 record batches" \
	"$(fact dict_stream dicts) $(fact dict_stream batches) $(fact dict_zstd codec)" \
	"3 2 ZSTD"
check "premise: the delta stream carries one delta and one replacement dictionary, the delta file one delta" \
	"$(fact delta_stream dicts)/$(fact delta_stream deltas) $(fact delta_file dicts)/$(fact delta_file deltas) $(fact delta_lz4 codec)" \
	"3/1 2/1 LZ4_FRAME"
check "premise: the nested file carries 3 dictionary batches, the no-content-size file 1 ZSTD frame without one" \
	"$(fact dict_nested dicts) $(fact zstd_nofcs codec) $(fact zstd_nofcs nofcs) $(fact bad_ratio_zstd nofcs)" \
	"3 ZSTD 1 1"

# ---- compressed bodies ---------------------------------------------------------
ci_arm "an LZ4_FRAME-compressed IPC stream imports every row with pyarrow's md5 (#2117)" lz4_stream
ci_arm "a ZSTD-compressed IPC stream imports every row with pyarrow's md5 (#2117)" zstd_stream
ci_arm "an LZ4_FRAME-compressed IPC file imports every row with pyarrow's md5 (#2117)" lz4_file
ci_arm "a ZSTD-compressed IPC file imports every row with pyarrow's md5 (#2117)" zstd_file
ci_arm "an LZ4_FRAME body with buffers stored uncompressed behind a length of -1 imports every row (#2117)" lz4_mixed
ci_arm "a ZSTD body with buffers stored uncompressed behind a length of -1 imports every row (#2117)" zstd_mixed
ci_arm "pyarrow's default Feather v2 output imports every row with pyarrow's md5 (#2117)" feather_default
ci_arm "a ZSTD frame that states no content size imports every row (#2117)" zstd_nofcs

# ---- dictionaries ----------------------------------------------------------------
ci_arm "dictionary-encoded strings, int64s and dates with NULLs import from a stream (#2117)" dict_stream
ci_arm "dictionary-encoded strings, int64s and dates with NULLs import from an IPC file (#2117)" dict_file
ci_arm "a ZSTD-compressed stream with dictionary batches imports every row (#2117)" dict_zstd
ci_arm "a dictionary with int8 indices imports every row (#2117)" index_int8
ci_arm "a dictionary with int16 indices imports every row (#2117)" index_int16
ci_arm "a dictionary with int32 indices imports every row (#2117)" index_int32
ci_arm "a dictionary with int64 indices imports every row (#2117)" index_int64
ci_arm "a dictionary with uint8 indices up to 255 imports every row (#2117)" index_uint8
ci_arm "a dictionary with uint16 indices up to 39999 imports every row (#2117)" index_uint16
ci_arm "a dictionary with uint32 indices imports every row (#2117)" index_uint32
ci_arm "a dictionary with uint64 indices imports every row (#2117)" index_uint64
ci_arm "a stream with a delta dictionary and then a replacement dictionary imports every row (#2117)" delta_stream
ci_arm "an IPC file with a delta dictionary imports every row (#2117)" delta_file
ci_arm "an LZ4_FRAME stream with a delta and a replacement dictionary imports every row (#2117)" delta_lz4
ci_arm "a list of dictionary-encoded strings, and a dictionary of such lists, import every row (#2117)" dict_nested

# ---- padding ---------------------------------------------------------------------
ci_arm "a ZSTD body whose every buffer is padded to a multiple of 64 bytes imports every row" padded64

# ---- a buffer no field reads -------------------------------------------------------
# ci_peak FIXTURE -> "<rows> rows, peak under 64 MB" when the import's backend
# grew its peak resident memory (VmHWM) by less than 64 MB over the import, or
# the rows and the growth in kB, or the error. One session reads the peak,
# imports, and reads it again.
ci_peak() {
	local t="cp_$1" out hwm
	hwm="SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
	psql_run "DROP TABLE IF EXISTS $t; CREATE TABLE $t (${F_COLS[$1]:-x int}) USING pgcolumnar;"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -c "$hwm" -c "SELECT pgcolumnar.import_arrow('$t', '${F_PATH[$1]:-}')" \
		-c "$hwm" 2>&1)"
	local base rows peak
	{ read -r base; read -r rows; read -r peak; } <<<"$out"
	if pgc_is_number "$base" && pgc_is_number "$rows" && pgc_is_number "$peak"; then
		if [ $((peak - base)) -lt 65536 ]; then echo "$rows rows, peak under 64 MB"
		else echo "$rows rows, peak rose $((peak - base)) kB"; fi
	else
		echo "(no reading: $(tr '\n' ' ' <<<"$out"))"
	fi
}
check "premise: extra_buffer's batch holds 5 buffers, the fifth a ZSTD frame that states no content size" \
	"$(fact extra_buffer buffers) $(fact extra_buffer codec) $(fact extra_buffer nofcs)" "5 ZSTD 1"
ci_arm "a batch with a fifth buffer that no field reads, claiming 2^28 bytes, imports its 4 rows" extra_buffer
check "importing that batch raises the backend's peak memory by less than 64 MB: the unread buffer is not decompressed" \
	"$(ci_peak extra_buffer)" "4 rows, peak under 64 MB"

# ---- malformed files: XX001, no row stored, no crash ------------------------------
ci_crashes() {	# a number, or why the log could not be read
	local n
	n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}
CRASH0="$(ci_crashes)"
M="columnar: malformed Arrow IPC file:"

check "a compressed buffer that claims 3 bytes more than it holds is refused with XX001 (#2117)" \
	"$(ci_import bad_claim_long)" "XX001 $M compressed buffer 2 does not decompress to the 128 bytes it claims|0"
check "a compressed buffer that claims one byte less than it holds is refused with XX001 (#2117)" \
	"$(ci_import bad_claim_short)" "XX001 $M compressed buffer 1 does not decompress to the 7999 bytes it claims|0"
check "a compressed buffer that claims 2^40 uncompressed bytes is refused with XX001 (#2117)" \
	"$(ci_import bad_claim_huge)" "XX001 $M compressed buffer 1 claims an uncompressed length of 1099511627776 bytes|0"
check "a compressed buffer that claims an uncompressed length of -2 is refused with XX001 (#2117)" \
	"$(ci_import bad_claim_neg)" "XX001 $M compressed buffer 1 claims an uncompressed length of -2 bytes|0"
check "an LZ4_FRAME buffer that claims 2^29 bytes, beyond what its bytes can expand to, is refused with XX001 (#2117)" \
	"$(ci_import bad_ratio_lz4)" "XX001 $M compressed buffer 1 is too short to decompress to the 536870912 bytes it claims|0"
check "a ZSTD buffer without a content size that claims 2^29 bytes is refused with XX001 (#2117)" \
	"$(ci_import bad_ratio_zstd)" "XX001 $M compressed buffer 3 is too short to decompress to the 536870912 bytes it claims|0"
check "an LZ4_FRAME buffer cut to half its length is refused with XX001 (#2117)" \
	"$(ci_import bad_trunc_lz4)" "XX001 $M compressed buffer 1 does not decompress to the 8000 bytes it claims|0"
check "a ZSTD buffer cut to half its length is refused with XX001 (#2117)" \
	"$(ci_import bad_trunc_zstd)" "XX001 $M compressed buffer 1 does not decompress to the 8000 bytes it claims|0"
check "a compressed buffer shorter than its 8-byte length prefix is refused with XX001 (#2117)" \
	"$(ci_import bad_short)" "XX001 $M compressed buffer 1 is 5 bytes, too short for its 8-byte length prefix|0"
check "an unknown body compression codec is refused with XX001 (#2117)" \
	"$(ci_import bad_codec)" "XX001 $M unknown body compression codec 9|0"
check "a DictionaryBatch for an id that no field uses is refused with XX001 (#2117)" \
	"$(ci_import bad_dict_id)" "XX001 $M DictionaryBatch for dictionary id 77, which no field of the schema uses|0"
check "a compressed DictionaryBatch buffer that claims a wrong length is refused with XX001 (#2117)" \
	"$(ci_import bad_dict_claim)" "XX001 $M compressed buffer 0 does not decompress to the 4 bytes it claims|0"
check "a dictionary index one past the end of its dictionary is refused with XX001 (#2117)" \
	"$(ci_import bad_index_past)" "XX001 $M dictionary index 5 is out of range for dictionary id 0 of 5 values|0"
check "a negative int8 dictionary index is refused with XX001, not read as unsigned (#2117)" \
	"$(ci_import bad_index_neg)" "XX001 $M dictionary index -1 is out of range for dictionary id 0 of 256 values|0"

# Each over_* buffer claims 2^28 bytes behind a ZSTD frame of RLE blocks: under
# the 1 GB limit and within what the frame can expand to, so only what its
# field can read bounds it. The batch declares 4 rows.
OVER="claims an uncompressed length of 268435456 bytes, more than its field can use"
check "premise: the over_* files are ZSTD frames that state no content size, 16 of them in the 8-column one" \
	"$(fact over_int64 codec) $(fact over_int64 nofcs) $(fact over_wide nofcs) $(fact over_utf8 nofcs) $(fact over_list nofcs) $(fact over_dict nofcs)/$(fact over_dict dicts)" \
	"ZSTD 1 16 1 1 1/1"
check "a 4-row int64 column whose data buffer claims 2^28 bytes is refused with XX001 before it is decompressed" \
	"$(ci_import over_int64)" "XX001 $M compressed buffer 3 $OVER|0"
check "a 4-row batch of 8 int64 columns whose 16 buffers each claim 2^28 bytes is refused with XX001 at its first buffer" \
	"$(ci_import over_wide)" "XX001 $M compressed buffer 0 $OVER|0"
check "a 4-row string column whose data buffer claims 2^28 bytes, past its last offset, is refused with XX001" \
	"$(ci_import over_utf8)" "XX001 $M compressed buffer 4 $OVER|0"
check "a list column of 4 elements whose element buffer claims 2^28 bytes is refused with XX001" \
	"$(ci_import over_list)" "XX001 $M compressed buffer 5 $OVER|0"
check "a DictionaryBatch whose string data buffer claims 2^28 bytes for 2 values is refused with XX001" \
	"$(ci_import over_dict)" "XX001 $M compressed buffer 2 $OVER|0"
# The same over-claims under LZ4_FRAME: each buffer claims 2^20 bytes behind a
# frame of about 4 KB, inside the 256x ratio bound (#2340 review).
OVER20="claims an uncompressed length of 1048576 bytes, more than its field can use"
check "premise: the over_lz4_* files are LZ4_FRAME, with 16 compressed buffers in the 8-column one" \
	"$(fact over_lz4_int64 codec) $(fact over_lz4_wide codec) $(fact over_lz4_wide compressed)" "LZ4_FRAME LZ4_FRAME 16"
check "an LZ4_FRAME 4-row int64 column whose data buffer claims 2^20 bytes, within the ratio bound, is refused with XX001" \
	"$(ci_import over_lz4_int64)" "XX001 $M compressed buffer 3 $OVER20|0"
check "a 4-row LZ4_FRAME batch of 8 int64 columns whose 16 buffers each claim 2^20 bytes is refused with XX001 at its first buffer" \
	"$(ci_import over_lz4_wide)" "XX001 $M compressed buffer 0 $OVER20|0"
CRASH1="$(ci_crashes)"
check "no malformed compressed or dictionary file crashed the server (#2117)" \
	"$(pgc_is_number "$CRASH0" && pgc_is_number "$CRASH1" && echo "$((CRASH1 - CRASH0)) crashes, $(q 'SELECT 1;')" || echo "$CRASH0 / $CRASH1")" \
	"0 crashes, 1"

pgc_summary
