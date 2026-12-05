#!/usr/bin/env bash
#
# pgColumnar: BROTLI-compressed Parquet pages decode with libbrotlidec (#2124, part 3).
#
# libbrotlidec is optional, as lz4 and zstd are: the Makefile links it when pkg-config
# finds it, and `make PGC_WITHOUT_BROTLI=1` builds without it. A build without it
# refuses a BROTLI column by name with 0A000 (#2124, part 2).
#
# EVERY ARM RUNS IN BOTH KINDS OF BUILD. Whether the module links libbrotlidec is read
# from the installed .so itself (does it reference BrotliDecoderDecompress?), never from
# the reader. Each arm then expects the decoded answer from a build that links it, and
# the 0A000 refusal from one that does not. A premise pins which kind this build must
# be: it links libbrotlidec unless PGC_WITHOUT_BROTLI=1, the variable CI's leg without
# the optional libraries sets. So neither kind of build can pass in place of the other.
#
# THE DECODE RULE (OffgridwithJD on #2124): the page header's uncompressed_page_size is
# bounded before any allocation, the stream is decompressed in one shot into exactly
# that many bytes, and any other output is refused with XX001. The hand-built pages
# below claim one byte more and one byte less than their stream decodes to, and one
# expands to 256 MiB while claiming 12 bytes; its arm also bounds the backend's peak
# memory, so a decoder sized from the stream rather than the claim is caught.
#
# The pytest twin is test/pytest/test_parquet_brotli.py, by the same names.
#
# Usage:  test/parquet_brotli.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; brotli suite needs it to write the files"
fi

W="$PGC_WORKDIR"
python3 "$(dirname "${BASH_SOURCE[0]}")/craft_parquet_brotli.py" "$W"
fact() { awk -v f="$1" '$1 == f { $1 = ""; sub(/^ /, ""); print }' "$W/facts.txt" 2>/dev/null; }

SO="$("$PGC_PG_CONFIG" --pkglibdir)/pgcolumnar.so"
if grep -q BrotliDecoderDecompress "$SO" 2>/dev/null; then LINKED=yes; else LINKED=no; fi
if [ "${PGC_WITHOUT_BROTLI:-}" = 1 ]; then WANT_LINKED=no; else WANT_LINKED=yes; fi

# outcome SQL -> "<sqlstate>|<primary message>" when SQL fails, "ok|<first value>" when not
outcome() {
	local _out _line _state
	_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	_line="$(grep -m1 '^ERROR:' <<<"$_out")"
	if [ -z "$_line" ]; then echo "ok|$(head -1 <<<"$_out")"; return; fi
	_state="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): *\(.*\)$/\1/p' <<<"$_line")"
	echo "${_state:-?}|$(sed -n 's/^ERROR: *[0-9A-Z]\{5\}: *//p' <<<"$_line")"
}
# either WHEN-LINKED FILE COLUMN -> what a build that links libbrotlidec answers, or
# the part-2 refusal of FILE's COLUMN from one that does not
either() {
	if [ "$LINKED" = yes ]; then echo "$1"
	else echo "0A000|Parquet file \"$2\" column \"$3\" is compressed with BROTLI, which this build cannot decode"; fi
}

check "premise: brotli.parquet stores every column as BROTLI" "$(fact brotli_codecs)" "BROTLI,BROTLI,BROTLI,BROTLI"
check "premise: rows.parquet holds the same 20000 rows uncompressed" \
	"$(fact rows_codecs) $(fact rows_count)" "UNCOMPRESSED,UNCOMPRESSED,UNCOMPRESSED,UNCOMPRESSED 20000"
check "premise: pyarrow reads the hand-built BROTLI page as 1,2,3" "$(fact hb_ok_values)" "1,2,3"
check "premise: allnull.parquet's s is BROTLI with a dictionary page" "$(fact allnull)" "BROTLI dict"
check "premise: the bomb page's stream expands to 268435456 bytes and its header states 12" "$(fact bomb)" "268435456 12"
check "premise: the cut page lost only its stream's final empty meta-block byte (03), and pyarrow refuses it" \
	"$(fact trunc)" "03 refused"
check "premise: v2.parquet's first data pages are DATA_PAGE_V2 and s holds 1667 NULLs" "$(fact v2)" "3,3 1667"
check "premise: the module links libbrotlidec unless PGC_WITHOUT_BROTLI=1" "$LINKED" "$WANT_LINKED"

COLS="id int, grp int, val float8, s text"
digest() { echo "SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM $1"; }
rp() { echo "pgcolumnar.read_parquet('$W/$1.parquet') AS t($COLS)"; }
WANT="ok|$(q "$(digest "$(rp rows)")")"

check "read_parquet decodes a BROTLI file to its uncompressed copy's rows, or refuses it by name without libbrotlidec" \
	"$(outcome "$(digest "$(rp brotli)")")" "$(either "$WANT" "$W/brotli.parquet" id)"

psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE FOREIGN TABLE f_brotli ($COLS) SERVER pq OPTIONS (path '$W/brotli.parquet');"
check "the foreign table decodes the BROTLI file to the same rows, or refuses it by name without libbrotlidec" \
	"$(outcome "$(digest "f_brotli t")")" "$(either "$WANT" "$W/brotli.parquet" id)"

psql_run "CREATE TABLE ip ($COLS) USING pgcolumnar;"
imp="$(outcome "SELECT pgcolumnar.import_parquet('ip', '$W/brotli.parquet')")"
case "$imp" in ok\|*) imp="$(outcome "$(digest "ip t")")";; esac
check "import_parquet stores the BROTLI file's rows, or refuses it by name without libbrotlidec" \
	"$imp" "$(either "$WANT" "$W/brotli.parquet" id)"

check "an all-NULL BROTLI column reads as 3 rows, none non-NULL" \
	"$(outcome "SELECT count(*) || '|' || count(s) FROM pgcolumnar.read_parquet('$W/allnull.parquet') AS t(id bigint, s text)")" \
	"$(either "ok|3|0" "$W/allnull.parquet" id)"

V2COLS="id int, s text"
v2d() { echo "SELECT md5(string_agg(t::text, '|' ORDER BY id)) FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t($V2COLS)"; }
check "read_parquet decodes a BROTLI data page v2 file to its uncompressed copy's rows" \
	"$(outcome "$(v2d v2)")" "$(either "ok|$(q "$(v2d v2_plain)")" "$W/v2.parquet" id)"

hb() { echo "SELECT string_agg(a::text, ',' ORDER BY a) FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t(a int)"; }
BAD="XX001|could not decode Parquet column 0 in row group 0"
check "the hand-built BROTLI page reads as 1,2,3" "$(outcome "$(hb hb_ok)")" "$(either "ok|1,2,3" "$W/hb_ok.parquet" a)"
check "a BROTLI page whose header states one byte more than its stream holds is refused with XX001" \
	"$(outcome "$(hb hb_long)")" "$(either "$BAD" "$W/hb_long.parquet" a)"
check "a BROTLI page whose header states one byte less than its stream holds is refused with XX001" \
	"$(outcome "$(hb hb_short)")" "$(either "$BAD" "$W/hb_short.parquet" a)"

# One session reads the backend's peak resident memory, reads the bomb, and reads the
# peak again: "<sqlstate> peak under 64 MB", or the growth, or why it could not be read.
bomb_peak() {
	local hwm out base err peak
	hwm="SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v VERBOSITY=verbose -c "$hwm" -c "$(hb hb_bomb)" -c "$hwm" 2>&1)"
	base="$(sed -n 1p <<<"$out")"; peak="$(tail -1 <<<"$out")"
	err="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$out" | head -1)"
	if pgc_is_number "$base" && pgc_is_number "$peak"; then
		if [ $((peak - base)) -lt 65536 ]; then echo "${err:-ok} peak under 64 MB"
		else echo "${err:-ok} peak rose $((peak - base)) kB"; fi
	else
		echo "(no reading: $(tr '\n' ' ' <<<"$out"))"
	fi
}
# The decoder has written all 12 bytes when the cut stream runs out, so only its
# result refuses it: a streaming decode that accepted NEEDS_MORE_INPUT would read it.
check "a BROTLI page cut before its final empty meta-block byte is refused with XX001" \
	"$(outcome "$(hb hb_trunc)")" "$(either "$BAD" "$W/hb_trunc.parquet" a)"
check "a BROTLI page that expands to 256 MiB while its header states 12 bytes is refused with XX001" \
	"$(outcome "$(hb hb_bomb)")" "$(either "$BAD" "$W/hb_bomb.parquet" a)"
if [ "$LINKED" = yes ]; then BOMB_WANT="XX001 peak under 64 MB"; else BOMB_WANT="0A000 peak under 64 MB"; fi
check "refusing that page raises the backend's peak memory by less than 64 MB" "$(bomb_peak)" "$BOMB_WANT"

check "no backend was terminated by a signal" \
	"$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)" "0"

pgc_summary
