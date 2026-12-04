#!/usr/bin/env bash
#
# pgcolumnar.import_arrow reads the large, view and run-end encoded Arrow
# layouts (#2119).
#
# It read only the 32-bit offset layouts. large_string, large_binary and
# large_list (64-bit offsets, which polars writes by default), string_view and
# binary_view (16-byte views over variadic buffers, which recent pyarrow and
# DuckDB write) and run-end encoded columns were refused with 42804 (#2097
# made that refusal clean, it had been wrong data or XX001).
#
# The files come from test/arrow_layout_fixtures.py. Each layout file has a
# baseline, the same values in the matching 32-bit layout, and an arm passes
# when the layout file imports to the same rows, by md5, as its baseline. A
# premise shows that each baseline imports with the md5 of pyarrow's own
# reading. Every file has NULLs and three record batches, and each family is
# read from a stream and from an IPC file. Each malformed file must be refused
# with XX001 naming its problem, store no row, and leave the server up: the
# suite counts "terminated by signal" in the server log over those imports.
# list_view and large_list_view are still not read and stay refused with 42804.
#
# The pytest twin is test/pytest/test_arrow_import_layouts.py, with the same
# check names.
#
# Usage:  test/arrow_import_layouts.sh [PG_CONFIG]
# Written fresh for pgColumnar; it does not reuse any upstream test file.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

python3 -c 'import pyarrow' 2>/dev/null ||
	pgc_skip pyarrow "pyarrow not available; the Arrow layout suite builds its files with it"

FX="$PGC_WORKDIR/layouts"
mkdir -p "$FX" && chmod 755 "$FX"
declare -A F_PATH F_COLS F_ROWS F_MD5 F_FACTS
while IFS=$'\t' read -r _n _p _c _r _m _f; do
	F_PATH[$_n]="$_p"
	F_COLS[$_n]="$_c"
	F_ROWS[$_n]="$_r"
	F_MD5[$_n]="$_m"
	F_FACTS[$_n]="$_f"
done < <(python3 "$PGC_SRCDIR/test/arrow_layout_fixtures.py" "$FX" 2>"$PGC_WORKDIR/layout_fixtures.err")
check "premise: the fixture generator wrote all 50 files" "${#F_PATH[@]}" "50"

# fact NAME KEY -> the value of KEY in the facts the generator read from the file
fact() {
	local kv
	for kv in ${F_FACTS[$1]:-}; do
		case "$kv" in "$2="*) echo "${kv#*=}"; return;; esac
	done
	echo "(no $2 for $1)"
}

# ai_outcome SQL -> what the statement printed, or "SQLSTATE message" of its error
ai_outcome() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)"
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1 \2/p' <<<"$out" | head -1;;
		*) printf '%s\n' "$out";;
	esac
}

# ai_load FIXTURE -> the import's row count, or "SQLSTATE message" when refused,
# into the fresh table ai_FIXTURE
ai_load() {
	# a crash in an earlier import must not fail this one too: wait out the
	# recovery, at most 60 s, so each arm reports on its own file
	for _i in $(seq 1 60); do [ "$(q 'SELECT 1;')" = 1 ] && break; sleep 1; done
	psql_run "DROP TABLE IF EXISTS ai_$1; CREATE TABLE ai_$1 (${F_COLS[$1]}) USING pgcolumnar;"
	ai_outcome "SELECT pgcolumnar.import_arrow('ai_$1', '${F_PATH[$1]}')"
}

# ai_import FIXTURE -> "<rows imported>|<md5 of the table>" after a successful
# import, or "<SQLSTATE message>|<rows stored>" after a refused one. The md5
# renders each row as the generator does: the columns in order, NULL as \N,
# joined by "|", the rows in rid order joined by newlines.
ai_import() {
	local cols="${F_COLS[$1]:-}" out expr part
	if [ -z "$cols" ]; then
		echo "(no fixture $1)"
		return
	fi
	out="$(ai_load "$1")"
	case "$out" in
		'' | *[!0-9]*)
			echo "$out|$(q "SELECT count(*) FROM ai_$1;")"
			return;;
	esac
	expr=""
	while IFS= read -r part; do
		part="${part# }"
		expr="$expr${expr:+, }coalesce(${part%% *}::text, '\\N')"
	done < <(tr ',' '\n' <<<"$cols")
	echo "$out|$(q "SELECT md5(string_agg(concat_ws('|', $expr), E'\n' ORDER BY rid)) FROM ai_$1;")"
}

# ai_values FIXTURE COLUMN -> "<rows imported>|<the column's values in rid order, comma-joined>"
ai_values() {
	local out
	if [ -z "${F_COLS[$1]:-}" ]; then
		echo "(no fixture $1)"
		return
	fi
	out="$(ai_load "$1")"
	echo "$out|$(q "SELECT string_agg($2::text, ',' ORDER BY rid) FROM ai_$1;")"
}

# ai_arm NAME FIXTURE: the layout file imports what its baseline imports
ai_arm() {
	local base
	base="$(fact "$2" base)"
	check_text "$1" "$(ai_import "$2")" "$(ai_import "$base")"
}

psql_run "DROP TYPE IF EXISTS ail_pair CASCADE; CREATE TYPE ail_pair AS (x int, y text);"

# ---- premises: each fixture has the shape its arm is about -------------------
BASELINES="strings hand_strings lists ree_plain pair_plain"
LAYOUTS="large_strings large_strings_file views views_file hand_views large_lists large_lists_file ree ree_file ree_struct"
ok=""
for b in $BASELINES; do
	[ "$(ai_import "$b")" = "${F_ROWS[$b]:-?}|${F_MD5[$b]:-?}" ] && ok="$ok${ok:+ }$b"
done
check "premise: each 32-bit baseline imports with the md5 of pyarrow's reading" "$ok" "$BASELINES"
ok=""
for l in $LAYOUTS; do
	b="$(fact "$l" base)"
	[ -n "${F_MD5[$l]:-}" ] && [ "${F_MD5[$l]}" = "${F_MD5[$b]:-}" ] && ok="$ok${ok:+ }$l"
done
check "premise: pyarrow reads each layout file as the same rows as its baseline" "$ok" "$LAYOUTS"
check "premise: the view columns span several variadic buffers per batch" \
	"$(fact views variadic) $(fact views_file variadic) $(fact hand_views variadic) $(fact large_lists variadic)" \
	"2,2 2,2 3 4"
check "premise: the run-end encoded files have int16, int32 and int64 run ends, and a struct of them" \
	"$(fact ree type.r16) $(fact ree type.r32) $(fact ree type.r64) $(fact ree_file format) $(fact ree_struct type.p)" \
	"run_end_encoded<run_ends:int16,values:int32> run_end_encoded<run_ends:int32,values:string> run_end_encoded<run_ends:int64,values:int64> file struct<x:run_end_encoded<run_ends:int32,values:int32>,y:run_end_encoded<run_ends:int16,values:string>>"
check "premise: the layout files are large_string, large_binary, string_view, binary_view and large_list" \
	"$(fact large_strings type.s) $(fact large_strings type.b) $(fact views type.s) $(fact views type.b) $(fact large_lists type.a) $(fact large_lists type.t) $(fact large_lists type.u)" \
	"large_string large_binary string_view binary_view large_list<item:int32> list<item:large_string> large_list<item:string_view>"

# ---- large layouts: 64-bit offsets --------------------------------------------
ai_arm "large_string and large_binary columns import as their 32-bit baseline does, from a stream (#2119)" large_strings
ai_arm "large_string and large_binary columns import as their 32-bit baseline does, from an IPC file (#2119)" large_strings_file
check "a large_string ['hi','there'] imports as hi and there (#2119)" \
	"$(ai_values spec_large_string s)" "2|hi,there"

# ---- views ------------------------------------------------------------------------
ai_arm "string_view and binary_view columns, inline and out of line over several buffers, import as their baseline does, from a stream (#2119)" views
ai_arm "string_view and binary_view columns, inline and out of line over several buffers, import as their baseline does, from an IPC file (#2119)" views_file
ai_arm "string views laid out by hand, out of order over three buffers, import as their baseline does (#2119)" hand_views

# ---- lists --------------------------------------------------------------------------
ai_arm "large_list<int32>, list<large_string> and large_list<string_view> import as their list baseline does, from a stream (#2119)" large_lists
ai_arm "large_list<int32>, list<large_string> and large_list<string_view> import as their list baseline does, from an IPC file (#2119)" large_lists_file

# ---- run-end encoded ------------------------------------------------------------------
ai_arm "run-end encoded columns with int16, int32 and int64 run ends and NULL values import as their plain baseline does, from a stream (#2119)" ree
ai_arm "run-end encoded columns with int16, int32 and int64 run ends and NULL values import as their plain baseline does, from an IPC file (#2119)" ree_file
ai_arm "a struct whose fields are run-end encoded imports as its plain baseline does (#2119)" ree_struct
check "a run-end encoded [1,1,2] imports as three rows 1, 1 and 2 (#2119)" \
	"$(ai_values spec_ree r)" "3|1,1,2"

# ---- compressed bodies (#2342 after #2340's field bound) -----------------------------------
# #2340 bounds each compressed buffer by what its field reads before anything is
# decompressed. These layouts read their buffers differently: 64-bit offsets, a
# view per value plus variadic data buffers, run ends and values as children.
# Each file, compressed with ZSTD and with LZ4_FRAME, imports as its baseline does.
ai_arm2() {	# ai_arm2 NAME ZSTD_FIXTURE LZ4_FIXTURE
	local base
	base="$(fact "$2" base)"
	check_text "$1" "zstd $(ai_import "$2") lz4 $(ai_import "$3")" "zstd $(ai_import "$base") lz4 $(ai_import "$base")"
}
codecs=""
for f in large_strings views large_lists ree; do
	codecs="$codecs${codecs:+ }$(fact "${f}_zstd" codec) $(fact "${f}_lz4" codec)"
done
check "premise: the compressed layout files are ZSTD and LZ4_FRAME, one of each per layout" \
	"$codecs" "ZSTD LZ4_FRAME ZSTD LZ4_FRAME ZSTD LZ4_FRAME ZSTD LZ4_FRAME"
ai_arm2 "large_string and large_binary columns with a ZSTD or LZ4_FRAME body import as their 32-bit baseline does (#2342)" large_strings_zstd large_strings_lz4
ai_arm2 "string_view and binary_view columns with a ZSTD or LZ4_FRAME body import as their baseline does (#2342)" views_zstd views_lz4
ai_arm2 "large_list<int32>, list<large_string> and large_list<string_view> with a ZSTD or LZ4_FRAME body import as their list baseline does (#2342)" large_lists_zstd large_lists_lz4
ai_arm2 "run-end encoded columns with a ZSTD or LZ4_FRAME body import as their plain baseline does (#2342)" ree_zstd ree_lz4

# ---- layouts still not read: 42804 naming the type ---------------------------------------
check "premise: a list_view column is still refused with 42804 naming the type" \
	"$(ai_import list_view)" \
	"42804 Arrow column \"a\" holds a list view, which pgcolumnar.import_arrow cannot read into type integer[]|0"
check "premise: a large_list_view column is still refused with 42804 naming the type" \
	"$(ai_import large_list_view)" \
	"42804 Arrow column \"a\" holds a large list view, which pgcolumnar.import_arrow cannot read into type integer[]|0"

# ---- malformed files: XX001, no row stored, no crash ------------------------------
ai_crashes() {	# a number, or why the log could not be read
	local n
	n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}
CRASH0="$(ai_crashes)"
M="columnar: malformed Arrow IPC file:"

# A compressed buffer that claims more than its field reads, under each codec:
# 2^28 bytes behind a ZSTD frame of RLE blocks, 2^20 behind an LZ4 frame of one
# repeated byte, each within its codec's ratio bound (#2342, after #2340).
ai_over() {	# ai_over LAYOUT BUFFER -> both codecs' outcomes
	echo "zstd $(ai_import "over_$1_zstd") lz4 $(ai_import "over_$1_lz4")"
}
ai_over_want() {	# ai_over_want BUFFER
	echo "zstd XX001 $M compressed buffer $1 claims an uncompressed length of 268435456 bytes, more than its field can use|0 lz4 XX001 $M compressed buffer $1 claims an uncompressed length of 1048576 bytes, more than its field can use|0"
}
check "a 4-row large_string column whose data buffer claims more than its last int64 offset is refused with XX001, under ZSTD and LZ4_FRAME (#2342)" \
	"$(ai_over large)" "$(ai_over_want 4)"
check "a 4-row string_view column whose variadic data buffer claims more than its views reach is refused with XX001, under ZSTD and LZ4_FRAME (#2342)" \
	"$(ai_over view)" "$(ai_over_want 4)"
check "a 4-row large_list column whose element buffer claims more than its last int64 offset is refused with XX001, under ZSTD and LZ4_FRAME (#2342)" \
	"$(ai_over large_list)" "$(ai_over_want 5)"
check "a run-end encoded column whose values buffer claims more than its runs is refused with XX001, under ZSTD and LZ4_FRAME (#2342)" \
	"$(ai_over ree)" "$(ai_over_want 5)"
check "a large_string offset of 2^40, past its data buffer, is refused with XX001 (#2119)" \
	"$(ai_import bad_large_past)" "XX001 $M string/binary data runs past its buffer|0"
check "decreasing large_string offsets are refused with XX001 (#2119)" \
	"$(ai_import bad_large_decreasing)" "XX001 $M offsets are not non-negative and non-decreasing|0"
check "a large_list offset of 2^62, past its child array, is refused with XX001 (#2119)" \
	"$(ai_import bad_large_list_past)" "XX001 $M value buffer too small for the row count|0"
check "a string view naming a data buffer out of range is refused with XX001 (#2119)" \
	"$(ai_import bad_view_index)" "XX001 $M view 2 names data buffer 5, but its column has 1|0"
check "a string view reading past the end of its data buffer is refused with XX001 (#2119)" \
	"$(ai_import bad_view_past)" "XX001 $M view 2 reads 20 bytes at offset 2146435072, past the end of its 20-byte data buffer|0"
check "an inline string view whose length is raised to 13 is read as out of line and refused with XX001 (#2119)" \
	"$(ai_import bad_view_inline13)" "XX001 $M view 1 names data buffer 830041204, but its column has 1|0"
check "a string view with a negative length is refused with XX001 (#2119)" \
	"$(ai_import bad_view_negative)" "XX001 $M view 2 has a negative length -1|0"
check "a string view whose prefix does not match its data is refused with XX001 (#2119)" \
	"$(ai_import bad_view_prefix)" "XX001 $M view 2 has a prefix that does not match its data|0"
check "a negative variadic buffer count is refused with XX001 (#2119)" \
	"$(ai_import bad_view_count)" "XX001 $M variadic buffer count -1 is out of range|0"
check "run ends that repeat a value are refused with XX001 (#2119)" \
	"$(ai_import bad_ree_repeat)" "XX001 $M run 1 ends at 2, not after 2: run ends must be positive and strictly increasing|0"
check "a last run end below the array length is refused with XX001 (#2119)" \
	"$(ai_import bad_ree_short)" "XX001 $M the last run end 5 is below the array length 6|0"
check "a run end of 0 is refused with XX001 (#2119)" \
	"$(ai_import bad_ree_zero)" "XX001 $M run 0 ends at 0, not after 0: run ends must be positive and strictly increasing|0"
check "a negative run end is refused with XX001 (#2119)" \
	"$(ai_import bad_ree_negative)" "XX001 $M run 0 ends at -5, not after 0: run ends must be positive and strictly increasing|0"
check "2^40 run ends in a 6-byte buffer are refused with XX001 (#2119)" \
	"$(ai_import bad_ree_runs)" "XX001 $M run end buffer too small for the run count|0"
check "a run-end encoded array longer than its batch is refused with XX001 (#2119)" \
	"$(ai_import bad_ree_length)" "XX001 $M a run-end encoded array of 1099511627776 values where its parent holds 6|0"
CRASH1="$(ai_crashes)"
check "no malformed large, view or run-end encoded file crashed the server (#2119)" \
	"$(pgc_is_number "$CRASH0" && pgc_is_number "$CRASH1" && echo "$((CRASH1 - CRASH0)) crashes, $(q 'SELECT 1;')" || echo "$CRASH0 / $CRASH1")" \
	"0 crashes, 1"

pgc_summary
