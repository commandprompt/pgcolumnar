#!/usr/bin/env bash
#
# pgColumnar Parquet value encodings: DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY,
# DELTA_BYTE_ARRAY and BYTE_STREAM_SPLIT (#2125).
#
# The reader decoded only PLAIN, the dictionary encodings and RLE booleans. A valid
# file in any of these four, which DuckDB writes by default with parquet_version
# 'v2' and pyarrow writes when asked, was refused as "could not decode Parquet
# column 0 in row group 0" (XX001): the reader called a file it could not read
# corrupt, and named nothing.
#
# THE ORACLE IS PYARROW, NOT THE READER. test/craft_parquet_encodings.py writes each
# file, reads it back with pyarrow and writes what pyarrow read as COPY text. The
# suite loads that text into a heap table, so the expected side goes through
# pyarrow's decoder and PostgreSQL's input functions only, and compares the two by
# an md5 over every row (pgc_set_hash). Each encoding is read for every physical
# type it applies to, with DATA_PAGE and with DATA_PAGE_V2 pages, through
# read_parquet; a file with one column of each kind is read through import_parquet
# and the foreign table as well; DuckDB's own v2 file is read when the duckdb
# module is there, and those checks skip by name when it is not.
#
# EACH FILE'S ENCODING IS READ, NOT ASSUMED. The premises read every column chunk's
# encodings from the file's metadata and walk its page headers, so no arm passes on
# a file pyarrow wrote PLAIN, with the other page version, or in one page.
#
# MALFORMED PAGES. Each m_* file is a valid uncompressed file with its one data page
# damaged in place: a bit width wider than the type, a miniblock count past the
# page, a value count past the page, a header varint that never ends, sizes cut in
# half, a length or a prefix past the data. Each must be refused as corrupt (XX001)
# and no backend may die. A hand-built VALID stream spliced the same way must read,
# so a refusal is the stream's fault and not the splice's. An encoding the reader
# does not decode must be refused as not supported (0A000), by name.
#
# Usage:  test/parquet_encodings.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; the encodings suite needs it to write and read the files"
fi

W="$PGC_WORKDIR/enc"
mkdir -p "$W"
chmod 777 "$W"
python3 "$(dirname "${BASH_SOURCE[0]}")/craft_parquet_encodings.py" "$W"
chmod 644 "$W"/* 2>/dev/null

psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
# pgc_state(q) -> the SQLSTATE q raises, or NO ERROR; pgc_try(q) -> "SQLSTATE: message"
psql_run "CREATE FUNCTION pgc_state(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE; END \$\$;"
psql_run "CREATE FUNCTION pgc_try(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE || ': ' || SQLERRM; END \$\$;"

# Backends killed by a signal, from the server log: a number, or nothing when the log
# can't be read. A fresh connection answers again after crash recovery, so "SELECT 1"
# alone passes with a backend killed before it; survival also requires this count not
# to have moved.
crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
survived() {	# survived BEFORE -> "1" when the server answers and no backend died since
	local _up _now
	_up="$(q 'SELECT 1')"; _now="$(crashes)"
	if ! [[ "$1" =~ ^[0-9]+$ && "$_now" =~ ^[0-9]+$ ]]; then echo "no (crash count unreadable)"
	elif [ "$_up" = 1 ] && [ "$_now" = "$1" ]; then echo 1
	else echo "no ([$_up], $(( _now - $1 )) backend crashes)"; fi
}
CRASHES_START="$(crashes)"

# ---- premises: each file is what it claims ---------------------------------
# manifest.txt: "<file> <encoding> <has-it> <version wanted> <versions found> <data pages>"
case_ok="$(awk '$1 !~ /^wide/ && $3 == "yes" && $4 == $5 && $6 > 1 { n++ } END { print n + 0 }' "$W/manifest.txt" 2>/dev/null)"
case_all="$(awk '$1 !~ /^wide/ { n++ } END { print n + 0 }' "$W/manifest.txt" 2>/dev/null)"
check "premise: every case file carries its encoding, its page version and several data pages" \
	"$case_ok/$case_all" "26/26"
wide_ok="$(awk '$1 ~ /^wide/ && $3 == "yes" && $4 == $5 { n++ } END { print n + 0 }' "$W/manifest.txt" 2>/dev/null)"
check "premise: every column of the wide file carries its encoding and DATA_PAGE_V2 pages" "$wide_ok" "8"

# ---- the oracle: what pyarrow read, in a heap table ------------------------
cols_of() { awk -v c="$1" '$1 == c { sub(/^[^ ]* /, ""); print }' "$W/cases.txt"; }
WIDE_COLS="id bigint, i int, s text, p text, f float8, r real, u uuid, d numeric(20,2)"
loaded=0
for f in "$W"/*_v[12].tsv; do
	b="$(basename "$f" .tsv)"
	case "$b" in wide_v2) cols="$WIDE_COLS" ;; duck_v2) continue ;;	# loaded below
		*) cols="$(cols_of "${b%_v[12]}")" ;; esac
	psql_run "CREATE TABLE o_$b ($cols); COPY o_$b FROM '$f';" >/dev/null 2>&1 &&
		[ "$(q "SELECT count(*) FROM o_$b")" = 3000 ] && loaded=$((loaded + 1))
done
check "premise: every oracle table holds the 3000 rows pyarrow read" "$loaded" "27"

ora() { pgc_set_hash "SELECT * FROM o_$1"; }
rp() { pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t($(cols_of "${1%_v[12]}"))"; }

# ---- every encoding x physical type x page version, through read_parquet ---
check "dbp_int32 v1 reads as pyarrow reads it" "$(rp dbp_int32_v1)" "$(ora dbp_int32_v1)"
check "dbp_int32 v2 reads as pyarrow reads it" "$(rp dbp_int32_v2)" "$(ora dbp_int32_v2)"
check "dbp_int64 v1 reads as pyarrow reads it" "$(rp dbp_int64_v1)" "$(ora dbp_int64_v1)"
check "dbp_int64 v2 reads as pyarrow reads it" "$(rp dbp_int64_v2)" "$(ora dbp_int64_v2)"
check "dbp_date v1 reads as pyarrow reads it" "$(rp dbp_date_v1)" "$(ora dbp_date_v1)"
check "dbp_date v2 reads as pyarrow reads it" "$(rp dbp_date_v2)" "$(ora dbp_date_v2)"
check "dbp_list v1 reads as pyarrow reads it" "$(rp dbp_list_v1)" "$(ora dbp_list_v1)"
check "dbp_list v2 reads as pyarrow reads it" "$(rp dbp_list_v2)" "$(ora dbp_list_v2)"
check "dlba_text v1 reads as pyarrow reads it" "$(rp dlba_text_v1)" "$(ora dlba_text_v1)"
check "dlba_text v2 reads as pyarrow reads it" "$(rp dlba_text_v2)" "$(ora dlba_text_v2)"
check "dba_text v1 reads as pyarrow reads it" "$(rp dba_text_v1)" "$(ora dba_text_v1)"
check "dba_text v2 reads as pyarrow reads it" "$(rp dba_text_v2)" "$(ora dba_text_v2)"
check "dba_uuid v1 reads as pyarrow reads it" "$(rp dba_uuid_v1)" "$(ora dba_uuid_v1)"
check "dba_uuid v2 reads as pyarrow reads it" "$(rp dba_uuid_v2)" "$(ora dba_uuid_v2)"
check "dba_decimal v1 reads as pyarrow reads it" "$(rp dba_decimal_v1)" "$(ora dba_decimal_v1)"
check "dba_decimal v2 reads as pyarrow reads it" "$(rp dba_decimal_v2)" "$(ora dba_decimal_v2)"
check "bss_float v1 reads as pyarrow reads it" "$(rp bss_float_v1)" "$(ora bss_float_v1)"
check "bss_float v2 reads as pyarrow reads it" "$(rp bss_float_v2)" "$(ora bss_float_v2)"
check "bss_double v1 reads as pyarrow reads it" "$(rp bss_double_v1)" "$(ora bss_double_v1)"
check "bss_double v2 reads as pyarrow reads it" "$(rp bss_double_v2)" "$(ora bss_double_v2)"
check "bss_int32 v1 reads as pyarrow reads it" "$(rp bss_int32_v1)" "$(ora bss_int32_v1)"
check "bss_int32 v2 reads as pyarrow reads it" "$(rp bss_int32_v2)" "$(ora bss_int32_v2)"
check "bss_int64 v1 reads as pyarrow reads it" "$(rp bss_int64_v1)" "$(ora bss_int64_v1)"
check "bss_int64 v2 reads as pyarrow reads it" "$(rp bss_int64_v2)" "$(ora bss_int64_v2)"
check "bss_decimal v1 reads as pyarrow reads it" "$(rp bss_decimal_v1)" "$(ora bss_decimal_v1)"
check "bss_decimal v2 reads as pyarrow reads it" "$(rp bss_decimal_v2)" "$(ora bss_decimal_v2)"

# ---- the other surfaces: import_parquet and the foreign table --------------
WIDE="$W/wide_v2.parquet"
check "read_parquet reads the wide v2 file as pyarrow reads it" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$WIDE') AS t($WIDE_COLS)")" "$(ora wide_v2)"
psql_run "CREATE TABLE imp_wide ($WIDE_COLS) USING pgcolumnar;"
imported="$(q "SELECT pgcolumnar.import_parquet('imp_wide', '$WIDE')")"
check "import_parquet loads the wide v2 file as pyarrow reads it" \
	"$imported $(pgc_set_hash "SELECT * FROM imp_wide")" "3000 $(ora wide_v2)"
psql_run "CREATE FOREIGN TABLE f_wide ($WIDE_COLS) SERVER pq OPTIONS (path '$WIDE');"
check "the foreign table reads the wide v2 file as pyarrow reads it" \
	"$(pgc_set_hash "SELECT * FROM f_wide")" "$(ora wide_v2)"

# ---- DuckDB's own parquet_version 'v2' output ------------------------------
if grep -qx "duckdb yes" "$W/duck.txt" 2>/dev/null; then
	check "premise: DuckDB wrote DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT and DELTA_LENGTH_BYTE_ARRAY" \
		"$(grep '^encodings ' "$W/duck.txt")" \
		"encodings id=DELTA_BINARY_PACKED f=BYTE_STREAM_SPLIT s=DELTA_LENGTH_BYTE_ARRAY"
	DUCK_COLS="id bigint, f float8, s text"
	psql_run "CREATE TABLE o_duck_v2 ($DUCK_COLS); COPY o_duck_v2 FROM '$W/duck_v2.tsv';"
	check "the DuckDB v2 file reads as pyarrow reads it" \
		"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$W/duck_v2.parquet') AS t($DUCK_COLS)")" \
		"$(pgc_set_hash "SELECT * FROM o_duck_v2")"
	check "the DuckDB v2 file's count and sum are DuckDB's" \
		"answer $(q "SELECT count(*) || '|' || sum(id) FROM pgcolumnar.read_parquet('$W/duck_v2.parquet') AS t($DUCK_COLS)")" \
		"$(grep '^answer ' "$W/duck.txt")"
	psql_run "CREATE TABLE imp_duck ($DUCK_COLS) USING pgcolumnar;"
	dimp="$(q "SELECT pgcolumnar.import_parquet('imp_duck', '$W/duck_v2.parquet')")"
	check "import_parquet loads the DuckDB v2 file as pyarrow reads it" \
		"$dimp $(pgc_set_hash "SELECT * FROM imp_duck")" "1000 $(pgc_set_hash "SELECT * FROM o_duck_v2")"
else
	for n in "premise: DuckDB wrote DELTA_BINARY_PACKED, BYTE_STREAM_SPLIT and DELTA_LENGTH_BYTE_ARRAY" \
		"the DuckDB v2 file reads as pyarrow reads it" \
		"the DuckDB v2 file's count and sum are DuckDB's" \
		"import_parquet loads the DuckDB v2 file as pyarrow reads it"; do
		check_skip "$n" "SKIP  $n (the duckdb module is not installed)" "duckdb module not installed"
	done
fi

# ---- malformed pages: refused as corrupt, and nobody dies ------------------
# Every value is read (string_agg), so a projection cannot skip the damaged column.
mstate() { q "SELECT pgc_state(\$q\$SELECT md5(string_agg(c::text, ',')) FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t(c $2)\$q\$)"; }
CRASHES_BEFORE="$(crashes)"
psql_run "CREATE TABLE o_m_dba_ok (c text); COPY o_m_dba_ok FROM '$W/m_dba_ok.tsv';"
check "a hand-built DELTA_BYTE_ARRAY page reads the values it encodes" \
	"$(pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$W/m_dba_ok.parquet') AS t(c text)")" \
	"$(pgc_set_hash "SELECT * FROM o_m_dba_ok")"
check "a miniblock bit width wider than INT64 is refused as corrupt (XX001)" "$(mstate m_dbp_bitwidth bigint)" "XX001"
check "a miniblock count past the page is refused as corrupt (XX001)" "$(mstate m_dbp_mbcount bigint)" "XX001"
check "a DELTA_BINARY_PACKED value count past the page is refused as corrupt (XX001)" "$(mstate m_dbp_total bigint)" "XX001"
check "a DELTA_BINARY_PACKED block size that is not a multiple of 128 is refused as corrupt (XX001)" "$(mstate m_dbp_blocksize bigint)" "XX001"
check "a DELTA_BINARY_PACKED header varint that never ends is refused as corrupt (XX001)" "$(mstate m_dbp_varint bigint)" "XX001"
check "a truncated DELTA_BINARY_PACKED page is refused as corrupt (XX001)" "$(mstate m_dbp_truncated bigint)" "XX001"
check "a truncated DELTA_LENGTH_BYTE_ARRAY page is refused as corrupt (XX001)" "$(mstate m_dlba_truncated text)" "XX001"
check "a DELTA_LENGTH_BYTE_ARRAY length past the page is refused as corrupt (XX001)" "$(mstate m_dlba_length text)" "XX001"
check "a DELTA_BYTE_ARRAY prefix longer than the previous value is refused as corrupt (XX001)" "$(mstate m_dba_prefix text)" "XX001"
check "a DELTA_BYTE_ARRAY value of the wrong FIXED_LEN_BYTE_ARRAY width is refused as corrupt (XX001)" "$(mstate m_dba_width uuid)" "XX001"
check "a truncated BYTE_STREAM_SPLIT page is refused as corrupt (XX001)" "$(mstate m_bss_truncated float8)" "XX001"

# An encoding the reader does not decode is not corruption: 0A000, by name.
unsup="$(q "SELECT pgc_try(\$q\$SELECT md5(string_agg(c::text, ',')) FROM pgcolumnar.read_parquet('$W/m_unsupported.parquet') AS t(c bigint)\$q\$)")"
case "$unsup" in
	"0A000: "*BIT_PACKED*) unsup_verdict="0A000 naming BIT_PACKED" ;;
	*) unsup_verdict="${unsup:-no answer}" ;;
esac
check "a page in an encoding the reader does not decode is refused as not supported (0A000), by name" \
	"$unsup_verdict" "0A000 naming BIT_PACKED"
check "no malformed page crashed the backend" "$(survived "$CRASHES_BEFORE")" "1"
check "no read in this suite crashed the backend" "$(survived "$CRASHES_START")" "1"

pgc_summary
