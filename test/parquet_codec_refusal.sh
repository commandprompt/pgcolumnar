#!/usr/bin/env bash
#
# pgColumnar: a Parquet codec this build cannot decode is refused by name (#2124, part 2).
#
# The reader decodes UNCOMPRESSED, SNAPPY, GZIP, ZSTD and LZ4_RAW pages, the last three
# only when the build carries their library. Any other codec -- BROTLI, LZO, the
# Hadoop-framed LZ4 (codec 5), or a number parquet.thrift does not define -- used to
# reach the generic page decoder and fail as XX001 "could not decode Parquet column 0
# in row group 0", which names neither the codec nor the file. The user could not tell
# that the codec was the cause. It is now refused with 0A000, and the message names the
# file, the column and the codec.
#
# THE CHECK IS ON THE COLUMNS THE QUERY READS. A file whose BROTLI column is projected
# out still reads: the control below reads only `id`, through the foreign table, from a
# file whose `s` is BROTLI.
# A second control reads a SNAPPY file, so a refusal of every codec is caught too.
#
# EACH FILE'S CODEC IS READ FROM ITS OWN FOOTER. The crafter writes codecs.txt with the
# codec number of every column chunk, read back by its own Thrift walker, never by the
# reader under test; the premises below assert those numbers.
#
# Three surfaces share the decoder, and each is asserted: read_parquet, the
# pgcolumnar_parquet foreign table, and import_parquet into a columnar table.
#
# The pytest twin is test/pytest/test_parquet_codec_refusal.py, by the same names.
#
# Usage:  test/parquet_codec_refusal.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; codec refusal suite needs it to write the files"
fi

W="$PGC_WORKDIR"
python3 "$(dirname "${BASH_SOURCE[0]}")/craft_parquet_codec_refusal.py" "$W"
codec_of() { awk -v f="$1" '$1 == f { print $2 }' "$W/codecs.txt" 2>/dev/null; }

# refusal SQL FILE COLUMN CODEC -> "<sqlstate>|yes" when SQL fails and its message names
# the file, the column and the codec as the reader words it; "<sqlstate>|no (<line>)"
# when the message says something else; "ran" when SQL succeeds.
refusal() {
	local _out _line _state _names
	_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1 >/dev/null)"
	_line="$(grep -m1 '^ERROR:' <<<"$_out")"
	[ -z "$_line" ] && { echo ran; return; }
	_state="$(sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\):.*/\1/p' <<<"$_line")"
	case "$_line" in
		*"Parquet file \"$2\" column \"$3\" is compressed with $4, which this build cannot decode"*)
			_names=yes ;;
		*) _names="no ($_line)" ;;
	esac
	echo "${_state:-?}|$_names"
}

check "premise: col_brotli.parquet stores id uncompressed and s as BROTLI" "$(codec_of col_brotli)" "0,4"
check "premise: all_brotli.parquet stores every column as BROTLI" "$(codec_of all_brotli)" "4,4"
check "premise: snappy.parquet stores every column as SNAPPY" "$(codec_of snappy)" "1,1"
check "premise: lzo.parquet's footer names LZO for every column" "$(codec_of lzo)" "3,3"
check "premise: lz4h.parquet's footer names the Hadoop-framed LZ4 for every column" "$(codec_of lz4h)" "5,5"
check "premise: codec8.parquet's footer names codec 8 for every column" "$(codec_of codec8)" "8,8"
check "premise: codecneg.parquet's footer names codec -1 for every column" "$(codec_of codecneg)" "-1,-1"
check "premise: rg2.parquet has two row groups and only row group 1's s is BROTLI" "$(codec_of rg2)" "0,0,0,4"

rp() { echo "SELECT count(*) || '|' || $2 FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t(id int, s text)"; }

# read_parquet returns every column of its row type, so only the foreign table can
# leave a column unread: it decodes the leaves the query names and no others.
psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE FOREIGN TABLE f_brotli (id int, s text) SERVER pq OPTIONS (path '$W/col_brotli.parquet');"
check "a query that reads only id from a file whose s is BROTLI reads every row" \
	"$(q "SELECT count(*) || '|' || sum(id) FROM f_brotli")" "3|6"
check "a SNAPPY file reads every row" "$(q "$(rp snappy "string_agg(s, ',' ORDER BY id)")")" "3|a,b,c"

check "reading the BROTLI column is refused with 0A000 naming BROTLI, the file and the column" \
	"$(refusal "$(rp col_brotli "string_agg(s, ',')")" "$W/col_brotli.parquet" s BROTLI)" "0A000|yes"
check "a file that is BROTLI throughout is refused at its first column" \
	"$(refusal "$(rp all_brotli 'sum(id)')" "$W/all_brotli.parquet" id BROTLI)" "0A000|yes"
check "an LZO file is refused with 0A000 naming LZO" \
	"$(refusal "$(rp lzo 'sum(id)')" "$W/lzo.parquet" id LZO)" "0A000|yes"
check "a Hadoop-framed LZ4 file is refused with 0A000 naming LZ4" \
	"$(refusal "$(rp lz4h 'sum(id)')" "$W/lz4h.parquet" id LZ4)" "0A000|yes"
check "a codec parquet.thrift does not define is refused with 0A000 naming its number" \
	"$(refusal "$(rp codec8 'sum(id)')" "$W/codec8.parquet" id "codec 8")" "0A000|yes"
check "a negative codec from a corrupt footer is refused with 0A000 naming its number" \
	"$(refusal "$(rp codecneg 'sum(id)')" "$W/codecneg.parquet" id "codec -1")" "0A000|yes"

# The codec is per column chunk: rg2's first row group is uncompressed throughout and
# only its second row group's s is BROTLI. A check made once per column, or on the
# first row group's codec, passes row group 0 and fails later as XX001.
check "a BROTLI chunk in the second row group is refused by name" \
	"$(refusal "$(rp rg2 "string_agg(s, ',')")" "$W/rg2.parquet" s BROTLI)" "0A000|yes"

check "the foreign table refuses the BROTLI column the same way" \
	"$(refusal "SELECT string_agg(s, ',') FROM f_brotli" "$W/col_brotli.parquet" s BROTLI)" "0A000|yes"

# The column named is the file's leaf, not the table's attribute: bound by position,
# the table's b reads the file's s, and the message names s.
psql_run "CREATE FOREIGN TABLE fpos (a int, b text) SERVER pq OPTIONS (path '$W/col_brotli.parquet', match_by 'position');"
check "a table bound by position is refused naming the file's column, not the table's" \
	"$(refusal "SELECT string_agg(b, ',') FROM fpos" "$W/col_brotli.parquet" s BROTLI)" "0A000|yes"

psql_run "CREATE TABLE ip (id int, s text) USING pgcolumnar;"
check "import_parquet refuses the BROTLI file the same way" \
	"$(refusal "SELECT pgcolumnar.import_parquet('ip', '$W/col_brotli.parquet')" "$W/col_brotli.parquet" s BROTLI)" "0A000|yes"
check "import_parquet refuses a BROTLI chunk in the second row group" \
	"$(refusal "SELECT pgcolumnar.import_parquet('ip', '$W/rg2.parquet')" "$W/rg2.parquet" s BROTLI)" "0A000|yes"

pgc_summary
