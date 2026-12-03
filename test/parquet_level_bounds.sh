#!/usr/bin/env bash
#
# pgColumnar #2332: a Parquet definition or repetition level above the column's
# maximum is refused as corrupt (XX001), on every read path.
#
# The level decoder never compared a decoded level with the column's maximum. A
# definition level above it failed the "== max_def" test that marks a value present,
# so the entry read as NULL, or for a list as a list of whatever the page held; a
# repetition level above it read as a continuation. The file read without error and
# gave wrong rows, where pyarrow refuses it ("Malformed levels ... out of range").
#
# THE FILES. test/craft_parquet_level_bounds.py writes each malformed file as a valid
# pyarrow file with ONE run of its levels rewritten in place, so every size and
# offset stays as pyarrow wrote it. Every rewrite but the Iceberg one keeps the count
# of entries at the maximum, so the page's values still match the levels in number
# and the only fault is the level: main read each of them without error. The cases
# are a flat optional column's RLE run (a bit-packed run of a 1-bit column cannot
# hold a level above 1), and a list column's RLE and bit-packed definition runs and
# two RLE repetition runs, one at a record's start and one inside a list. Each
# comes in DATA_PAGE and DATA_PAGE_V2 pages, whose levels are decoded by different
# calls. The premises read each file's level runs back with the crafter's own
# decoder, so no arm passes on a file that is not the case it names.
#
# THE ORACLE IS PYARROW. The intact files read as pyarrow reads them, compared by an
# md5 over every row with a heap table loaded from what pyarrow decoded. Those
# files hold levels exactly AT the maximum, so a bound one too tight (">=") refuses
# them, and these arms catch it.
#
# A REQUIRED column (maximum level 0) has a 0-bit level width, which holds no level
# but 0. Its DATA_PAGE_V2 page with a level section nonetheless (an RLE run at level
# 1, as a writer that took the column for optional would write it) is read by
# pyarrow, which skips the section; the reader reads it the same way, and the arm
# pins that, as it pins the hand-built control with no section.
#
# EVERY READ PATH: read_parquet, import_parquet, the foreign table and iceberg_scan.
# Each refusal is asserted as its SQLSTATE, the row group, the target column, and the
# level and maximum the detail names, and no backend may die: the server log's
# "terminated by signal" count must not move.
#
# Usage:  test/parquet_level_bounds.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; the level-bounds suite needs it to write and read the files"
fi

W="$PGC_WORKDIR/lvl"
mkdir -p "$W"
chmod 777 "$W"
python3 "$(dirname "${BASH_SOURCE[0]}")/craft_parquet_level_bounds.py" "$W" \
	"$(dirname "${BASH_SOURCE[0]}")/fixtures/iceberg/warehouse"
chmod -R a+rX "$W"

psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
# pgc_refusal(q) -> "SQLSTATE | row group N | Column "c" <the level the detail names>",
# or NO ERROR. Each part falls back to the whole message or detail when its pattern
# does not match, so a different refusal shows what it said.
psql_run "CREATE FUNCTION pgc_refusal(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          DECLARE st text; m text; d text;
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS st = RETURNED_SQLSTATE, m = MESSAGE_TEXT, d = PG_EXCEPTION_DETAIL;
            RETURN st || ' | ' || coalesce(substring(m from 'row group [0-9]+'), m) || ' | '
                   || coalesce(substring(d from '^Column \"[^\"]*\"'), '') || ' '
                   || coalesce(substring(d from 'DATA_PAGE(?:_V2)? page holds [a-z]+ level [0-9]+, above the column''s maximum [a-z]+ level of [0-9]+'),
                               coalesce(d, ''));
          END \$\$;"

crashes() {	# backends killed by a signal, from the server log; nothing when unreadable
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

# ---- premises: each file is the case it claims ------------------------------
# manifest.txt, malformed: "<file> <versions> <max_def> <max_rep> <stream> <kind> <old> <new>"
bad_ok="$(awk '$1 ~ /^bad_(flat|list)_/ {
		want = ($1 ~ /_v1$/) ? "v1" : "v2"; mx = ($5 == "rep") ? $4 : $3
		kind = ($1 ~ /_bp_/) ? "bp" : "rle"; strm = ($1 ~ /_rep_/) ? "rep" : "def"
		if ($2 == want && $5 == strm && $6 == kind && $8 > mx && $8 == mx + 1) n++ }
	END { print n + 0 }' "$W/manifest.txt" 2>/dev/null)"
check "premise: each malformed file holds a level one above its maximum, in the run kind and page version it names" \
	"$bad_ok" "10"
check "premise: the malformed Iceberg data file holds definition level 2 where the maximum is 1" \
	"$(awk '$1 == "ice_bad" { print $2, $3, $5, $6, $8 }' "$W/manifest.txt" 2>/dev/null)" "v1 1 def rle 2"
# intact: "<file> <versions> <max_def> <max_rep> <stream> <kinds> max_seen=M at_max=K"
check "premise: every intact level stream reaches its maximum and nothing above it" \
	"$(awk '$1 ~ /^(flat|list)_v[12]$|^ice$/ {
		mx = ($5 == "rep") ? $4 : $3; split($7, s, "="); split($8, a, "=")
		if (s[2] == mx && a[2] > 0) n++ } END { print n + 0 }' "$W/manifest.txt" 2>/dev/null)" "7"
check "premise: the list file's definition levels hold both RLE and bit-packed runs" \
	"$(awk '$1 ~ /^list_v[12]$/ && $5 == "def" { print $6 }' "$W/manifest.txt" 2>/dev/null | sort -u)" "rle+bp"
check "premise: the REQUIRED page carries 3 level bytes, and its control none" \
	"$(awk '$1 ~ /req_v2$/ { printf "%s %s %s;", $1, $6, $7 }' "$W/manifest.txt" 2>/dev/null)" \
	"req_v2 0 required=1;bad_req_v2 3 required=1;"

# ---- the oracle: what pyarrow read, in heap tables ---------------------------
loaded=0
for t in "flat_v1 a bigint" "flat_v2 a bigint" "list_v1 l bigint[]" "list_v2 l bigint[]" "req_v2 a bigint"; do
	f="${t%% *}"
	psql_run "CREATE TABLE o_$f (${t#* }); COPY o_$f FROM '$W/$f.tsv';" >/dev/null 2>&1 &&
		[ "$(q "SELECT count(*) FROM o_$f")" = 200 ] && loaded=$((loaded + 1))
done
check "premise: every oracle table holds the 200 rows pyarrow read" "$loaded" "5"

ora() { pgc_set_hash "SELECT * FROM o_$1"; }
rp() { pgc_set_hash "SELECT * FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t($2)"; }
ref() { q "SELECT pgc_refusal(\$q\$SELECT md5(string_agg(t::text, ',')) FROM pgcolumnar.read_parquet('$W/$1.parquet') AS t($2)\$q\$)"; }

# ---- the intact files read as pyarrow reads them: levels AT the maximum -------
check "the intact flat v1 file reads as pyarrow reads it" "$(rp flat_v1 'a bigint')" "$(ora flat_v1)"
check "the intact flat v2 file reads as pyarrow reads it" "$(rp flat_v2 'a bigint')" "$(ora flat_v2)"
check "the intact list v1 file reads as pyarrow reads it" "$(rp list_v1 'l bigint[]')" "$(ora list_v1)"
check "the intact list v2 file reads as pyarrow reads it" "$(rp list_v2 'l bigint[]')" "$(ora list_v2)"
check "the hand-built REQUIRED v2 file reads as pyarrow reads it" "$(rp req_v2 'a bigint')" "$(ora req_v2)"
check "a REQUIRED column's v2 page with a level section reads as pyarrow reads it" \
	"$(rp bad_req_v2 'a bigint')" "$(ora req_v2)"

# ---- each level above the maximum is refused, through read_parquet -----------
BEFORE="$(crashes)"
DEF2='Column "a" DATA_PAGE page holds definition level 2, above the column'"'"'s maximum definition level of 1'
check "a definition level above the maximum in a flat column's RLE run, DATA_PAGE, is refused as corrupt (XX001)" \
	"$(ref bad_flat_rle_v1 'a bigint')" "XX001 | row group 0 | $DEF2"
check "a definition level above the maximum in a flat column's RLE run, DATA_PAGE_V2, is refused as corrupt (XX001)" \
	"$(ref bad_flat_rle_v2 'a bigint')" "XX001 | row group 0 | ${DEF2/DATA_PAGE/DATA_PAGE_V2}"
LD='Column "l" DATA_PAGE page holds definition level 3, above the column'"'"'s maximum definition level of 2'
LR='Column "l" DATA_PAGE page holds repetition level 2, above the column'"'"'s maximum repetition level of 1'
check "a definition level above the maximum in a list column's RLE run, DATA_PAGE, is refused as corrupt (XX001)" \
	"$(ref bad_list_def_rle_v1 'l bigint[]')" "XX001 | row group 0 | $LD"
check "a definition level above the maximum in a list column's RLE run, DATA_PAGE_V2, is refused as corrupt (XX001)" \
	"$(ref bad_list_def_rle_v2 'l bigint[]')" "XX001 | row group 0 | ${LD/DATA_PAGE/DATA_PAGE_V2}"
check "a definition level above the maximum in a bit-packed run, DATA_PAGE, is refused as corrupt (XX001)" \
	"$(ref bad_list_def_bp_v1 'l bigint[]')" "XX001 | row group 0 | $LD"
check "a definition level above the maximum in a bit-packed run, DATA_PAGE_V2, is refused as corrupt (XX001)" \
	"$(ref bad_list_def_bp_v2 'l bigint[]')" "XX001 | row group 0 | ${LD/DATA_PAGE/DATA_PAGE_V2}"
check "a repetition level above the maximum at a record's start, DATA_PAGE, is refused as corrupt (XX001)" \
	"$(ref bad_list_rep_rle_v1 'l bigint[]')" "XX001 | row group 0 | $LR"
check "a repetition level above the maximum at a record's start, DATA_PAGE_V2, is refused as corrupt (XX001)" \
	"$(ref bad_list_rep_rle_v2 'l bigint[]')" "XX001 | row group 0 | ${LR/DATA_PAGE/DATA_PAGE_V2}"
check "a repetition level above the maximum inside a list, DATA_PAGE, is refused as corrupt (XX001)" \
	"$(ref bad_list_rep_cont_v1 'l bigint[]')" "XX001 | row group 0 | $LR"
check "a repetition level above the maximum inside a list, DATA_PAGE_V2, is refused as corrupt (XX001)" \
	"$(ref bad_list_rep_cont_v2 'l bigint[]')" "XX001 | row group 0 | ${LR/DATA_PAGE/DATA_PAGE_V2}"

# ---- the other read paths ----------------------------------------------------
psql_run "CREATE TABLE imp_ok (a bigint) USING pgcolumnar; CREATE TABLE imp_bad (a bigint) USING pgcolumnar;
          CREATE TABLE imp_lbad (l bigint[]) USING pgcolumnar;
          CREATE FOREIGN TABLE f_ok (l bigint[]) SERVER pq OPTIONS (path '$W/list_v2.parquet');
          CREATE FOREIGN TABLE f_bad (a bigint) SERVER pq OPTIONS (path '$W/bad_flat_rle_v2.parquet');
          CREATE FOREIGN TABLE f_lbad (l bigint[]) SERVER pq OPTIONS (path '$W/bad_list_rep_cont_v1.parquet');" >/dev/null
check "import_parquet loads the intact flat file as pyarrow reads it" \
	"$(q "SELECT pgcolumnar.import_parquet('imp_ok', '$W/flat_v1.parquet')") $(pgc_set_hash 'SELECT * FROM imp_ok')" \
	"200 $(ora flat_v1)"
check "import_parquet refuses a definition level above the maximum (XX001), and loads no row" \
	"$(q "SELECT pgc_refusal(\$q\$SELECT pgcolumnar.import_parquet('imp_bad', '$W/bad_flat_rle_v1.parquet')\$q\$)") | rows $(q 'SELECT count(*) FROM imp_bad')" \
	"XX001 | row group 0 | $DEF2 | rows 0"
check "import_parquet refuses a repetition level above the maximum (XX001), and loads no row" \
	"$(q "SELECT pgc_refusal(\$q\$SELECT pgcolumnar.import_parquet('imp_lbad', '$W/bad_list_rep_cont_v2.parquet')\$q\$)") | rows $(q 'SELECT count(*) FROM imp_lbad')" \
	"XX001 | row group 0 | ${LR/DATA_PAGE/DATA_PAGE_V2} | rows 0"
check "the foreign table reads the intact list file as pyarrow reads it" \
	"$(pgc_set_hash 'SELECT * FROM f_ok')" "$(ora list_v2)"
check "the foreign table refuses a definition level above the maximum (XX001)" \
	"$(q "SELECT pgc_refusal(\$q\$SELECT md5(string_agg(a::text, ',')) FROM f_bad\$q\$)")" \
	"XX001 | row group 0 | ${DEF2/DATA_PAGE/DATA_PAGE_V2}"
check "the foreign table refuses a repetition level above the maximum (XX001)" \
	"$(q "SELECT pgc_refusal(\$q\$SELECT md5(string_agg(l::text, ',')) FROM f_lbad\$q\$)")" \
	"XX001 | row group 0 | $LR"

MD_OK="$(ls "$W"/ice/db/events/metadata/*.metadata.json 2>/dev/null | sort | tail -1)"
MD_BAD="$(ls "$W"/ice_bad/db/events/metadata/*.metadata.json 2>/dev/null | sort | tail -1)"
check "iceberg_scan reads the table with its data file rewritten uncompressed" \
	"$(q "SELECT string_agg(id || '/' || region || '/' || amount, ',' ORDER BY id)
	      FROM pgcolumnar.iceberg_scan('$MD_OK') AS t(id bigint, region text, amount int)")" \
	"1/eu/10,2/eu/20,3/us/30,4/us/40,5/us/50"
check "iceberg_scan refuses a data file with a definition level above the maximum (XX001)" \
	"$(q "SELECT pgc_refusal(\$q\$SELECT md5(string_agg(t::text, ',')) FROM pgcolumnar.iceberg_scan('$MD_BAD') AS t(id bigint, region text, amount int)\$q\$)")" \
	"XX001 | row group 0 | ${DEF2/\"a\"/\"id\"}"

check "no backend died reading the malformed files" "$(survived "$BEFORE")" "1"
check "no backend died in the whole suite" "$(survived "$CRASHES_START")" "1"

pgc_summary
