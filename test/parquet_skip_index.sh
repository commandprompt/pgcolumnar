#!/usr/bin/env bash
#
# The Parquet foreign table skips by text statistics, bloom filters and the page
# index (#2120).
#
# The reader skipped row groups only by the min/max of INT32, INT64, FLOAT and
# DOUBLE columns. It read no bloom filter and no page index, so a point lookup
# decoded every row group and every page: `s = 'k05000'` on a text column read
# all 10 row groups of a file whose bloom filters each said the key was absent,
# and `id = 5` read all 100000 rows of a file whose page index bounded each page.
#
# Now, for a pushable clause (col op const, col IN (...), col IS [NOT] NULL):
#   - text, varchar and bytea skip by min_value/max_value as bytes. Equality
#     needs a deterministic collation; an ordering needs the C collation (or
#     text_pattern_ops), because under any other collation 'a' < 'B' while the
#     bytes say 'B' < 'a'. The deprecated min/max, a bound flagged inexact, and
#     a file with no column_orders are not used.
#   - IS NULL and IS NOT NULL skip by the null count;
#   - an equality or IN list skips a row group whose split-block bloom filter
#     holds none of its values (xxHash64 of the PLAIN encoding);
#   - a column index and offset index skip the pages whose bounds exclude the
#     clause, in every decoded flat column.
# EXPLAIN (ANALYZE) reports the bloom part of Row Groups Skipped and the pages.
#
# Correctness first: every predicate shape returns, by md5, exactly the rows a
# heap copy (made by a full scan, which skips nothing) returns. The counters are
# EXPLAIN's own deterministic counts, never timing. Malformed indexes must read
# as if absent or refuse with XX001, and no backend may die.
#
# pyarrow 23 writes the page index but no bloom filter, so
# test/craft_parquet_skip_index.py adds the filters to the specification.
# Where DuckDB is installed its own reader (parquet_bloom_probe) cross-checks
# those filters, and a file DuckDB writes with its own filters is read too.
#
# Usage:  test/parquet_skip_index.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	pgc_skip pyarrow "pyarrow not available; Parquet skip-index suite needs it"
fi

W="$PGC_WORKDIR"
FACTS="$(python3 "$(dirname "${BASH_SOURCE[0]}")/craft_parquet_skip_index.py" "$W" 2>&1)"
fact() { grep -oE "(^| )$1=[0-9]+" <<<"$FACTS" | grep -oE '[0-9]+$' || echo "no fact $1: $(tail -1 <<<"$FACTS")"; }
chmod 644 "$W"/*.parquet 2>/dev/null

HAVE_DUCKDB=0
python3 -c 'import duckdb' 2>/dev/null && HAVE_DUCKDB=1
# skip_duckdb NAME -- without the duckdb module, record the DuckDB check NAME as skipped
skip_duckdb() {
	check_skip "$1" "SKIP  $1 (the duckdb module is not installed)" "duckdb module not installed"
}

crashes() {	# a number, or nothing when the log can't be read
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
CRASHES0="$(crashes)"

PI_COLS="id int8, s text COLLATE \"C\", n int8, f float8, d date, ts timestamp, u int4, pad text"
BL_COLS="s text COLLATE \"C\", id int8, i4 int4, d date, ts timestamp, b bytea"
psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;
          CREATE FOREIGN TABLE bl ($BL_COLS) SERVER pq OPTIONS (path '$W/bl.parquet');
          CREATE FOREIGN TABLE blu (s text COLLATE \"C\", id int8) SERVER pq OPTIONS (path '$W/blu.parquet');
          CREATE FOREIGN TABLE pi ($PI_COLS) SERVER pq OPTIONS (path '$W/pi.parquet');
          CREATE FOREIGN TABLE pi2 ($PI_COLS) SERVER pq OPTIONS (path '$W/pi2.parquet');
          CREATE FOREIGN TABLE pib (id int8, s text COLLATE \"C\", pad text) SERVER pq OPTIONS (path '$W/pib.parquet');
          CREATE FOREIGN TABLE col (s text, id int8) SERVER pq OPTIONS (path '$W/col.parquet');
          CREATE FOREIGN TABLE trunc (s text COLLATE \"C\") SERVER pq OPTIONS (path '$W/trunc.parquet');
          CREATE FOREIGN TABLE depr (s text COLLATE \"C\") SERVER pq OPTIONS (path '$W/depr.parquet');
          CREATE FOREIGN TABLE noorder (s text COLLATE \"C\") SERVER pq OPTIONS (path '$W/noorder.parquet');
          CREATE FOREIGN TABLE u32 (u int8) SERVER pq OPTIONS (path '$W/u32.parquet');
          CREATE FOREIGN TABLE pil (id int8, tags int4[]) SERVER pq OPTIONS (path '$W/pil.parquet');
          CREATE FOREIGN TABLE na (s text COLLATE \"C\", id int8) SERVER pq OPTIONS (path '$W/na.parquet');
          CREATE TABLE blh AS SELECT * FROM bl;
          CREATE TABLE bluh AS SELECT * FROM blu;
          CREATE TABLE pih AS SELECT * FROM pi;
          CREATE TABLE pibh AS SELECT * FROM pib;
          CREATE TABLE colh AS SELECT * FROM col;
          CREATE TABLE trh AS SELECT * FROM trunc;
          CREATE TABLE u32h AS SELECT * FROM u32;
          CREATE TABLE pilh AS SELECT * FROM pil;
          CREATE TABLE nah AS SELECT * FROM na;" >/dev/null
q "CREATE COLLATION IF NOT EXISTS ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)" >/dev/null

EXA="EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)"
# reading LABEL QUERY -> the number EXPLAIN (ANALYZE) prints after "LABEL: ", or "none"
# A query that fails reads "QUERY_ERROR: <its first ERROR line>", never "none":
# with q's stderr discarded, a failed EXPLAIN printed nothing, read as "none",
# and passed every check that wants "none" (no page selection) or, through
# removed, "0" (#2355 review, B1). The twin reads QUERY_ERROR the same way.
reading() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -At -v ON_ERROR_STOP=1 -c "$EXA $2" 2>&1)" \
		|| { printf 'QUERY_ERROR: %s\n' "$(grep -m1 'ERROR:' <<<"$out")"; return; }
	grep -oE "$1: [0-9]+" <<<"$out" | head -1 | grep -oE '[0-9]+$' || echo "none"
}
skips() { reading "Row Groups Skipped" "$1"; }
bloom() { reading "Row Groups Skipped by Bloom Filter" "$1"; }
pages() { reading "Pages Skipped" "$1"; }
# removed QUERY -> Rows Removed by Filter (absent means 0)
removed() { local r; r="$(reading "Rows Removed by Filter" "$1")"; [ "$r" = none ] && echo 0 || echo "$r"; }
# rows TABLE PREDICATE -> "md5 count" of the rows, in a fixed order, or the error
rows() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-c "SELECT md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) || ' ' || count(*) FROM $1 t WHERE $2" 2>&1)"
	echo "$out"
}
# positive NUMBER -> "yes" when it is a number above 0, else what it was
positive() { case "$1" in '' | *[!0-9]*) echo "$1" ;; *) [ "$1" -gt 0 ] && echo yes || echo "$1" ;; esac; }
# below NUMBER LIMIT -> "yes" when it is a number below LIMIT
below() { case "$1" in '' | *[!0-9]*) echo "$1" ;; *) [ "$1" -lt "$2" ] && echo yes || echo "$1" ;; esac; }

# ---- premises ----------------------------------------------------------------
check_text "premise: the crafter wrote 10 row groups with a bloom filter on each of their 6 columns" \
	"$(fact bl_groups) $(fact bl_filters)" "10 60"
check_text "premise: the crafter's own probe finds k05000 in none of the 10 filters and k05001 in exactly one" \
	"$(fact bl_absent_k05000) $(fact bl_absent_k05001)" "10 9"
check_num "premise: in the unsorted file every row group's min and max span k05000, so statistics alone cannot skip" \
	"$(fact blu_minmax_spans_k05000)" "10"
check_num "premise: pyarrow reports a column index and an offset index on every column chunk of the page-index file" \
	"$(fact pi_has_index)" "1"
check_text "premise: the page-index file holds 2 row groups of more than one page per column" \
	"$(fact pi_groups) $(positive "$(( $(fact pi_id_pages_g0) - 1 ))")" "2 yes"
check_text "premise: the heap copies hold every row (100000, 10000, 10000, 1000)" \
	"$(q "SELECT (SELECT count(*) FROM pih) || ' ' || (SELECT count(*) FROM blh) || ' ' || (SELECT count(*) FROM bluh) || ' ' || (SELECT count(*) FROM colh)")" \
	"100000 10000 10000 1000"
check_num "premise: the ICU collations und-x-icu and a nondeterministic ci exist" \
	"$(q "SELECT count(*) FROM pg_collation WHERE collname IN ('und-x-icu', 'ci')")" "2"

# ---- DuckDB, an independent writer and reader of bloom filters ----------------
if [ "$HAVE_DUCKDB" = 1 ]; then
	DUCK="$(python3 - "$W" <<'PY' 2>&1
import sys, duckdb
w = sys.argv[1]
c = duckdb.connect()
ex = lambda f, col, v: c.execute(
    f"SELECT list(bloom_filter_excludes ORDER BY row_group_id) FROM parquet_bloom_probe('{w}/{f}', '{col}', {v})").fetchone()[0]
a = ex("bl.parquet", "s", "'k05000'")
b = ex("blu.parquet", "s", "'k05001'")
# 1000 keys, each 100 times (dictionary encoded, which is when DuckDB writes a
# filter), shuffled so that every row group's min and max span every key
c.execute(f"""COPY (SELECT 'k' || lpad((2 * (i // 100) + 1)::varchar, 5, '0') AS s FROM range(100000) t(i)
              ORDER BY hash(i)) TO '{w}/dd.parquet' (FORMAT parquet, ROW_GROUP_SIZE 10000)""")
g = c.execute(f"SELECT count(DISTINCT row_group_id) FROM parquet_metadata('{w}/dd.parquet')").fetchone()[0]
f = c.execute(f"SELECT count(*) FROM parquet_metadata('{w}/dd.parquet') WHERE bloom_filter_offset IS NOT NULL").fetchone()[0]
print(sum(a), len(a), sum(b), len(b), g, f)
PY
)"
	chmod 644 "$W/dd.parquet" 2>/dev/null
	read -r DA DAN DB DBN DG DF <<<"$DUCK"
	check_text "the crafted filters, read by DuckDB's parquet_bloom_probe, exclude k05000 from all 10 row groups" "$DA of $DAN" "10 of 10"
	check_text "DuckDB's parquet_bloom_probe keeps exactly one row group of the unsorted file for k05001" "$DB of $DBN" "9 of 10"
	psql_run "CREATE FOREIGN TABLE dd (s text COLLATE \"C\") SERVER pq OPTIONS (path '$W/dd.parquet');
	          CREATE TABLE ddh AS SELECT * FROM dd;" >/dev/null
	check_text "a file DuckDB wrote with its own bloom filters: an absent key is skipped in every row group by bloom filter" "$(bloom "SELECT * FROM dd WHERE s = 'k00500'") of ${DG:-?} (filters: ${DF:-?})" \
		"${DG:-?} of ${DG:-?} (filters: ${DG:-?})"
	check_text "a file DuckDB wrote with its own bloom filters: a present key returns the full scan's rows" "$(rows dd "s = 'k00501'")" "$(rows ddh "s = 'k00501'")"
else
	skip_duckdb "the crafted filters, read by DuckDB's parquet_bloom_probe, exclude k05000 from all 10 row groups"
	skip_duckdb "DuckDB's parquet_bloom_probe keeps exactly one row group of the unsorted file for k05001"
	skip_duckdb "a file DuckDB wrote with its own bloom filters: an absent key is skipped in every row group by bloom filter"
	skip_duckdb "a file DuckDB wrote with its own bloom filters: a present key returns the full scan's rows"
fi

# ---- bloom filters: what they skip ---------------------------------------------
check_num "bloom: s = 'k05000' skips all 10 row groups" "$(skips "SELECT * FROM bl WHERE s = 'k05000'")" "10"
check_num "bloom: the bloom filter skips the row group whose min and max hold k05000" \
	"$(bloom "SELECT * FROM bl WHERE s = 'k05000'")" "1"
check_num "bloom: s IN ('k05000', 'k07000') skips all 10 row groups" \
	"$(skips "SELECT * FROM bl WHERE s IN ('k05000', 'k07000')")" "10"
check_num "bloom: in the unsorted file, s = 'k05000' is skipped in all 10 row groups by bloom filter" \
	"$(bloom "SELECT * FROM blu WHERE s = 'k05000'")" "10"
check_num "bloom: in the unsorted file, id = 5001 skips the 9 row groups whose filters lack it" \
	"$(bloom "SELECT * FROM blu WHERE id = 5001")" "9"
check_num "bloom: an int4 on INT32 (i4 = 5000) is skipped by the filter of the row group its statistics keep" \
	"$(bloom "SELECT * FROM bl WHERE i4 = 5000")" "1"
check_num "bloom: a date (d = 2000-01-01 + 5000) is skipped by the filter of the row group its statistics keep" \
	"$(bloom "SELECT * FROM bl WHERE d = DATE '2000-01-01' + 5000")" "1"
check_num "bloom: a timestamp (ts = 2020-01-01 + 5000 s) is skipped by the filter of the row group its statistics keep" \
	"$(bloom "SELECT * FROM bl WHERE ts = '2020-01-01 01:23:20'::timestamp")" "1"
check_num "bloom: a bytea (b = 'k05000') is skipped by the filter of the row group its statistics keep" \
	"$(bloom "SELECT * FROM bl WHERE b = 'k05000'::bytea")" "1"

# ---- bloom filters: the rows -----------------------------------------------------
check_text "bloom: s = 'k05001' returns the full scan's rows" "$(rows bl "s = 'k05001'")" "$(rows blh "s = 'k05001'")"
check_text "bloom: s IN ('k05000', 'k07001') returns the full scan's rows" \
	"$(rows bl "s IN ('k05000', 'k07001')")" "$(rows blh "s IN ('k05000', 'k07001')")"
check_text "bloom: in the unsorted file, s = 'k05001' returns the full scan's rows" \
	"$(rows blu "s = 'k05001'")" "$(rows bluh "s = 'k05001'")"
check_text "bloom: in the unsorted file, id = 5001 returns the full scan's rows" \
	"$(rows blu "id = 5001")" "$(rows bluh "id = 5001")"
check_text "bloom: in the unsorted file, id IN (5001, 2, 40001) returns the full scan's rows" \
	"$(rows blu "id IN (5001, 2, 40001)")" "$(rows bluh "id IN (5001, 2, 40001)")"
check_text "bloom: i4 = 5001 returns the full scan's rows" "$(rows bl "i4 = 5001")" "$(rows blh "i4 = 5001")"
check_text "bloom: an int8 constant beyond int4, i4 = 5000000001, returns the full scan's rows" \
	"$(rows bl "i4 = 5000000001")" "$(rows blh "i4 = 5000000001")"
check_text "bloom: d = 2000-01-01 + 5001 returns the full scan's rows" \
	"$(rows bl "d = DATE '2000-01-01' + 5001")" "$(rows blh "d = DATE '2000-01-01' + 5001")"
check_text "bloom: ts = 2020-01-01 + 5001 s returns the full scan's rows" \
	"$(rows bl "ts = '2020-01-01 01:23:21'::timestamp")" "$(rows blh "ts = '2020-01-01 01:23:21'::timestamp")"
check_text "bloom: b = 'k05001' returns the full scan's rows" \
	"$(rows bl "b = 'k05001'::bytea")" "$(rows blh "b = 'k05001'::bytea")"
check_text "bloom: with the page index too, s = 'k050001' returns the full scan's rows" \
	"$(rows pib "s = 'k050001'")" "$(rows pibh "s = 'k050001'")"

# ---- text statistics -------------------------------------------------------------
check_num "text statistics: s = 'k050000' skips 1 of the 2 row groups" "$(skips "SELECT * FROM pi WHERE s = 'k050000'")" "1"
check_num "text statistics: s < 'k000100' under the C collation skips 1 of the 2 row groups" \
	"$(skips "SELECT * FROM pi WHERE s < 'k000100'")" "1"
check_num "text statistics: under a non-C collation, s < 'k000100' skips no row group" \
	"$(skips "SELECT * FROM pi WHERE s < 'k000100' COLLATE \"und-x-icu\"")" "0"
check_num "text statistics: without column_orders, s = 'k00050' skips no row group" \
	"$(skips "SELECT * FROM noorder WHERE s = 'k00050'")" "0"
check_num "text statistics: the deprecated min and max alone skip no row group" \
	"$(skips "SELECT * FROM depr WHERE s = 'k00050'")" "0"
check_text "text statistics: a max_value flagged inexact is not a bound: s = 'k00150' returns the full scan's rows" \
	"$(rows trunc "s = 'k00150'")" "$(rows trh "s = 'k00150'")"
check_text "text statistics: deprecated signed min and max: s > 'k00190' returns the full scan's rows" \
	"$(rows depr "s > 'k00190'")" "$(rows trh "s > 'k00190'")"
check_num "IS NULL on a column with no NULLs skips both row groups" "$(skips "SELECT * FROM pi WHERE id IS NULL")" "2"

# ---- text bounds on both sides of 0x80 (jdatcmd's review of #2334) ----------------
# Parquet orders BYTE_ARRAY bounds as unsigned bytes. Read as signed, the middle
# group's bounds (UTF-8 0xC3 ...) fall below every ASCII key: s >= 'z' would skip
# it and s < 'é' would skip the ASCII groups, and their rows would vanish.
check_text "premise: the non-ASCII file holds 3 row groups, only the middle one's bounds at or above 0x80" \
	"$(fact na_groups) $(fact na_middle_high)" "3 1"
check_text "non-ASCII text: s >= 'z' under C returns the full scan's rows" \
	"$(rows na "s >= 'z' COLLATE \"C\"")" "$(rows nah "s >= 'z' COLLATE \"C\"")"
check_text "non-ASCII text: s < 'é' under C returns the full scan's rows" \
	"$(rows na "s < 'é' COLLATE \"C\"")" "$(rows nah "s < 'é' COLLATE \"C\"")"
check_text "non-ASCII text: s = 'ö007' returns the full scan's rows" \
	"$(rows na "s = 'ö007'")" "$(rows nah "s = 'ö007'")"
check_num "non-ASCII text: s >= 'z' skips the 2 ASCII row groups" \
	"$(skips "SELECT * FROM na WHERE s >= 'z' COLLATE \"C\"")" "2"
check_num "non-ASCII text: an absent 'ñ000' is skipped by the bloom filter of the row group its statistics keep" \
	"$(bloom "SELECT * FROM na WHERE s = 'ñ000'")" "1"

# ---- collation ---------------------------------------------------------------------
check_text "collation: s < 'C' under und-x-icu returns the full scan's rows" \
	"$(rows col "s < 'C' COLLATE \"und-x-icu\"")" "$(rows colh "s < 'C' COLLATE \"und-x-icu\"")"
check_text "collation: s = 'A001' under a case-insensitive collation returns the full scan's rows" \
	"$(rows col "s = 'A001' COLLATE ci")" "$(rows colh "s = 'A001' COLLATE ci")"
check_text "collation: s IN ('A001', 'b002') under the case-insensitive collation returns the full scan's rows" \
	"$(rows col "s COLLATE ci IN ('A001', 'b002')")" "$(rows colh "s COLLATE ci IN ('A001', 'b002')")"
check_text "collation: s ~<~ 'C' (text_pattern_ops) returns the full scan's rows" \
	"$(rows col "s ~<~ 'C'")" "$(rows colh "s ~<~ 'C'")"
check_num "collation: s = 'a001' under C skips the uppercase row group" \
	"$(skips "SELECT * FROM col WHERE s = 'a001' COLLATE \"C\"")" "1"
check_num "collation: s ~<~ 'C' compares bytes and skips the lowercase row group" \
	"$(skips "SELECT * FROM col WHERE s ~<~ 'C'")" "1"

# ---- the page index: what it skips -----------------------------------------------
check_text "page index: id = 5 skips pages" "$(positive "$(pages "SELECT * FROM pi WHERE id = 5")")" "yes"
check_text "page index: id = 5 removes fewer than 5000 rows by filter, not the row group's 49999" \
	"$(below "$(removed "SELECT * FROM pi WHERE id = 5")" 5000)" "yes"
check_text "page index: s = 'k050000' skips pages" "$(positive "$(pages "SELECT * FROM pi WHERE s = 'k050000'")")" "yes"
check_text "page index: n IS NULL AND id BETWEEN 10000 AND 11999 skips pages" \
	"$(positive "$(pages "SELECT * FROM pi WHERE n IS NULL AND id BETWEEN 10000 AND 11999")")" "yes"
check_text "page index: on version 2 data pages compressed with zstd, id = 5 skips pages" \
	"$(positive "$(pages "SELECT * FROM pi2 WHERE id = 5")")" "yes"
check_text "page index: with a list column in the projection, no page selection is made" \
	"$(pages "SELECT * FROM pil WHERE id = 5")" "none"
check_text "page index: without the list column, id = 5 skips pages" \
	"$(positive "$(pages "SELECT id FROM pil WHERE id = 5")")" "yes"

# ---- the page index: the rows, version 1 pages (snappy) --------------------------
check_text "page index: id = 5 returns the full scan's rows" "$(rows pi "id = 5")" "$(rows pih "id = 5")"
check_text "page index: id IN (5, 77777, 50000) returns the full scan's rows" \
	"$(rows pi "id IN (5, 77777, 50000)")" "$(rows pih "id IN (5, 77777, 50000)")"
check_text "page index: id < 1500 returns the full scan's rows" "$(rows pi "id < 1500")" "$(rows pih "id < 1500")"
check_text "page index: id > 98000 returns the full scan's rows" "$(rows pi "id > 98000")" "$(rows pih "id > 98000")"
check_text "page index: id BETWEEN 49990 AND 50010 returns the full scan's rows" \
	"$(rows pi "id BETWEEN 49990 AND 50010")" "$(rows pih "id BETWEEN 49990 AND 50010")"
check_text "page index: n IS NULL returns the full scan's rows" "$(rows pi "n IS NULL")" "$(rows pih "n IS NULL")"
check_text "page index: n IS NOT NULL returns the full scan's rows" "$(rows pi "n IS NOT NULL")" "$(rows pih "n IS NOT NULL")"
check_text "page index: n IS NULL AND id < 13000 returns the full scan's rows" \
	"$(rows pi "n IS NULL AND id < 13000")" "$(rows pih "n IS NULL AND id < 13000")"
check_text "page index: n = 20001 returns the full scan's rows" "$(rows pi "n = 20001")" "$(rows pih "n = 20001")"
check_text "page index: s = 'k050000' returns the full scan's rows" "$(rows pi "s = 'k050000'")" "$(rows pih "s = 'k050000'")"
check_text "page index: s < 'k000100' returns the full scan's rows" "$(rows pi "s < 'k000100'")" "$(rows pih "s < 'k000100'")"
check_text "page index: f = 'NaN' returns the full scan's rows" "$(rows pi "f = 'NaN'")" "$(rows pih "f = 'NaN'")"
check_text "page index: f > 99990 returns the full scan's rows" "$(rows pi "f > 99990")" "$(rows pih "f > 99990")"
check_text "page index: f < 3 returns the full scan's rows" "$(rows pi "f < 3")" "$(rows pih "f < 3")"
check_text "page index: d = 2001-01-01 returns the full scan's rows" \
	"$(rows pi "d = DATE '2001-01-01'")" "$(rows pih "d = DATE '2001-01-01'")"
check_text "page index: d BETWEEN 2002-01-01 AND 2002-01-03 returns the full scan's rows" \
	"$(rows pi "d BETWEEN DATE '2002-01-01' AND DATE '2002-01-03'")" "$(rows pih "d BETWEEN DATE '2002-01-01' AND DATE '2002-01-03'")"
check_text "page index: ts >= 2020-01-02 03:00 returns the full scan's rows" \
	"$(rows pi "ts >= '2020-01-02 03:00'::timestamp")" "$(rows pih "ts >= '2020-01-02 03:00'::timestamp")"
check_text "page index: u = 77 on an unsorted column returns the full scan's rows" "$(rows pi "u = 77")" "$(rows pih "u = 77")"
check_text "page index: u IN (1, 2, 3) returns the full scan's rows" "$(rows pi "u IN (1, 2, 3)")" "$(rows pih "u IN (1, 2, 3)")"
check_text "page index: pad = 'p5' AND id < 3000 returns the full scan's rows" \
	"$(rows pi "pad = 'p5' AND id < 3000")" "$(rows pih "pad = 'p5' AND id < 3000")"
check_text "page index: a list column beside the predicate, id IN (5, 6), returns the full scan's rows" \
	"$(rows pil "id IN (5, 6)")" "$(rows pilh "id IN (5, 6)")"

# ---- the page index under a projection past a dropped column (#2353) ------------
# The rows above select t::text, a whole-row reference that decodes every column.
# Here the query names n and u, behind a dropped column, so the projection mask
# is partial and the bound targets stop lining up with attribute numbers after
# "gone". The page selection and the skipped-row walk must look each target up
# by its attribute; looked up by target position they pick the wrong columns.
psql_run "CREATE FOREIGN TABLE pid (id int8, gone int4, s text COLLATE \"C\", n int8, f float8, d date,
                                    ts timestamp, u int4, pad text) SERVER pq OPTIONS (path '$W/pi.parquet');
          ALTER FOREIGN TABLE pid DROP COLUMN gone;" >/dev/null
PID_SEL="string_agg(id || ':' || coalesce(n::text, '-') || ':' || u, ',' ORDER BY id)"
check_text "page index, dropped column before the projection: id BETWEEN 49990 AND 50010 skips pages" \
	"$(positive "$(pages "SELECT n, u FROM pid WHERE id BETWEEN 49990 AND 50010")")" "yes"
check_text "page index, dropped column before the projection: id BETWEEN 49990 AND 50010 reads n and u as the full scan does" \
	"$(q "SELECT $PID_SEL FROM pid WHERE id BETWEEN 49990 AND 50010")" \
	"$(q "SELECT $PID_SEL FROM pih WHERE id BETWEEN 49990 AND 50010")"
# A page selection is made only when every decoded column is a flat scalar, and
# that test too must find the list column by its attribute, past the dropped one.
psql_run "CREATE FOREIGN TABLE pild (id int8, gone int4, tags int4[]) SERVER pq OPTIONS (path '$W/pil.parquet');
          ALTER FOREIGN TABLE pild DROP COLUMN gone;" >/dev/null
PILD_SEL="string_agg(id || ':' || coalesce(tags::text, '-'), ',' ORDER BY id)"
check_text "page index, dropped column before a list column: with the list in the projection, no page selection is made" \
	"$(pages "SELECT id, tags FROM pild WHERE id IN (5, 6)")" "none"
check_text "page index, dropped column before a list column: id IN (5, 6) reads the list as the full scan does" \
	"$(q "SELECT $PILD_SEL FROM pild WHERE id IN (5, 6)")" "$(q "SELECT $PILD_SEL FROM pilh WHERE id IN (5, 6)")"
check_text "unsigned 32-bit read as bigint: u > 3000000000 returns the full scan's rows" \
	"$(rows u32 "u > 3000000000")" "$(rows u32h "u > 3000000000")"

# ---- the page index: the rows, version 2 pages (zstd) -----------------------------
check_text "page index, version 2 pages: id = 5 returns the full scan's rows" "$(rows pi2 "id = 5")" "$(rows pih "id = 5")"
check_text "page index, version 2 pages: n IS NULL AND id < 13000 returns the full scan's rows" \
	"$(rows pi2 "n IS NULL AND id < 13000")" "$(rows pih "n IS NULL AND id < 13000")"
check_text "page index, version 2 pages: s = 'k050000' returns the full scan's rows" \
	"$(rows pi2 "s = 'k050000'")" "$(rows pih "s = 'k050000'")"
check_text "page index, version 2 pages: f = 'NaN' returns the full scan's rows" "$(rows pi2 "f = 'NaN'")" "$(rows pih "f = 'NaN'")"
check_text "page index, version 2 pages: u = 77 returns the full scan's rows" "$(rows pi2 "u = 77")" "$(rows pih "u = 77")"

# ---- malformed indexes: read as if absent, or refused with XX001 -------------------
# outcome FILE COLUMNS HEAP PREDICATE -> "full scan's rows", "XX001", or what it got
outcome() {
	local t="m_$RANDOM$RANDOM" out want
	psql_run "CREATE FOREIGN TABLE $t ($2) SERVER pq OPTIONS (path '$W/$1.parquet')" >/dev/null 2>&1
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At \
		-v VERBOSITY=sqlstate \
		-c "SELECT md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) || ' ' || count(*) FROM $t t WHERE $4" 2>&1)"
	want="$(rows "$3" "$4")"
	if [ "$out" = "$want" ]; then echo "full scan's rows"
	elif grep -q 'XX001' <<<"$out"; then echo "XX001"
	else echo "got: $out"; fi
}
MPI="id IN (5, $(fact pi_fr5), 77777)"
MBL="s IN ('k05001', 'k05000')"
check_text "malformed offset index: every page offset shifted by 7 bytes" "$(outcome m_oi_shift "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed offset index: a first row index of 10^12" "$(outcome m_oi_rows "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed offset index: two pages' first rows swapped" "$(outcome m_oi_swap "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed offset index: a negative page offset" "$(outcome m_oi_neg "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed offset index: its offset past the end of the file" "$(outcome m_oi_eof "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed offset index: one page's first row one too far, which only the page walk can see" \
	"$(outcome m_oi_fr "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed offset index: one page's offset one byte too far" "$(outcome m_oi_off "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed column index: its length 3 bytes short" "$(outcome m_ci_trunc "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed column index: one null_pages entry missing" "$(outcome m_ci_short "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed column index: a length of 2^31 - 1" "$(outcome m_ci_len "$PI_COLS" pih "$MPI")" "full scan's rows"
check_text "malformed bloom filter: its offset past the end of the file" "$(outcome m_bloom_eof "$BL_COLS" blh "$MBL")" "full scan's rows"
check_text "malformed bloom filter: a negative offset" "$(outcome m_bloom_neg "$BL_COLS" blh "$MBL")" "full scan's rows"
check_text "malformed bloom filter: an offset at the file's leading magic" "$(outcome m_bloom_magic "$BL_COLS" blh "$MBL")" "full scan's rows"
check_text "malformed bloom filter: a length of 2^31 - 1" "$(outcome m_bloom_len "$BL_COLS" blh "$MBL")" "full scan's rows"
check_text "malformed bloom filter: numBytes not a multiple of 32" "$(outcome m_bloom_nbytes "$BL_COLS" blh "$MBL")" "full scan's rows"
check_text "malformed bloom filter: numBytes far past the file" "$(outcome m_bloom_huge "$BL_COLS" blh "$MBL")" "full scan's rows"
check_text "malformed bloom filter: an algorithm other than BLOCK" "$(outcome m_bloom_algo "$BL_COLS" blh "$MBL")" "full scan's rows"
psql_run "CREATE FOREIGN TABLE m_oi_fr_t ($PI_COLS) SERVER pq OPTIONS (path '$W/m_oi_fr.parquet')" >/dev/null
check_num "page index: a first row index the pages disagree with falls back to a whole decode, skipping no page" \
	"$(pages "SELECT * FROM m_oi_fr_t WHERE id = $(fact pi_fr5)")" "0"

check_num "no backend was terminated by a signal" "$(( $(crashes) - ${CRASHES0:-0} ))" "0"

pgc_summary
