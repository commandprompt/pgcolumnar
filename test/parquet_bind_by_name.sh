#!/usr/bin/env bash
#
# pgColumnar: read_parquet and the Parquet foreign table bind declared columns to
# file columns by NAME (#2109).
#
# Before #2109 both readers bound by position: every leaf column had to be
# declared, in file order. A subset failed, another order failed when the types
# differed, and when the types were the same the values came back swapped with no
# error, so `AS t(last_name text, first_name text)` over (first_name, last_name)
# returned each person's first name as their last name.
#
# Now each declared column binds the file column of the same name, so a query
# declares any subset in any order and the other columns are never decoded:
#
#   - a name is matched case-sensitively, as PostgreSQL spells it: an unquoted
#     name is folded to lower case, so a mixed-case file column needs quotes, or
#     match_by 'name_ci' (ASCII case folding);
#   - a name matches a top-level column, or a nested leaf by the dotted path
#     parquet_schema lists ("s.name"); a name matching two of them raises 42702;
#   - a name the file lacks raises 42703, naming it;
#   - a composite binds a struct by its name, and each of its fields must carry
#     the struct field's name;
#   - match_by 'position' keeps the old positional binding, and import_parquet
#     still binds by position.
#
# Every arm's answer is an md5 of its rows against the SOURCE table (or, for a
# file pyarrow writes, the VALUES it was written from), which never went through
# the reader. The pyarrow arms (duplicate names, a list of lists, field ids, a
# dotted top-level name) are skipped by name without pyarrow (#1215); the rest
# still runs.
#
# Usage:  test/parquet_bind_by_name.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is
# test/pytest/test_parquet_bind_by_name.py, with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

W="$PGC_WORKDIR/pqbind"
mkdir -p "$W" "$W/dir"; chmod 777 "$W" "$W/dir"
if [ "$(id -u)" = "0" ]; then chown postgres "$W" "$W/dir"; fi

psql_run "CREATE FUNCTION pgc_try(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE; END \$\$;"
psql_run "CREATE FUNCTION pgc_try_msg(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN RETURN SQLERRM; END \$\$;"
sqlstate() { q "SELECT pgc_try(\$q\$$1\$q\$);"; }
errmsg() { q "SELECT pgc_try_msg(\$q\$$1\$q\$);"; }
same() {	# same NAME READ_QUERY SOURCE_QUERY: md5 of the rows on both sides
	check "$1" "$(pgc_set_hash "$2")" "$(pgc_set_hash "$3")"
}

# ---- the source ------------------------------------------------------------
# 500 rows, a NULL in each column on some rows, and first_name never equal to
# last_name, so a swap of the two shows in every row.
psql_run "CREATE TABLE src (id bigint, ts timestamptz, region text, amount int,
	first_name text, last_name text) USING pgcolumnar;"
psql_run "INSERT INTO src SELECT g, '2026-01-01 00:00+00'::timestamptz + g * interval '7 minutes',
	CASE WHEN g % 17 = 0 THEN NULL ELSE (ARRAY['eu','us','ap'])[1 + g % 3] END,
	CASE WHEN g % 19 = 0 THEN NULL ELSE g * 3 % 101 END,
	'first' || g, CASE WHEN g % 23 = 0 THEN NULL ELSE 'last' || (g * 7 % 500) END
	FROM generate_series(1, 500) g;"
check "premise: export_parquet writes every source row" \
	"$(q "SELECT pgcolumnar.export_parquet('src', '$W/src.parquet')")" "500"
check "premise: parquet_schema lists the source's six columns in table order" \
	"$(q "SELECT string_agg(column_name, ',') FROM pgcolumnar.parquet_schema('$W/src.parquet')")" \
	"id,ts,region,amount,first_name,last_name"
check "premise: first_name differs from last_name on every source row" \
	"$(q "SELECT count(*) FROM src WHERE first_name IS DISTINCT FROM last_name")" "500"

# names.parquet holds just (first_name, last_name), so position reads it whole.
psql_run "CREATE TABLE nm USING pgcolumnar AS SELECT first_name, last_name FROM src;"
check "premise: export_parquet writes the two-column names file" \
	"$(q "SELECT pgcolumnar.export_parquet('nm', '$W/names.parquet')")" "500"

RP="pgcolumnar.read_parquet('$W/src.parquet')"

# ---- read_parquet by name ----------------------------------------------------
# The headline: the two text columns declared in the other order. By position
# this returned each row's first_name as last_name, with no error.
same "read_parquet binds swapped same-type names by name" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/names.parquet') AS t(last_name text, first_name text)" \
	"SELECT last_name, first_name FROM src"
same "read_parquet reads a subset of the columns" \
	"SELECT * FROM $RP AS t(region text, amount int)" \
	"SELECT region, amount FROM src"
same "read_parquet reads every column in another order" \
	"SELECT * FROM $RP AS t(amount int, last_name text, region text, id bigint, first_name text, ts timestamptz)" \
	"SELECT amount, last_name, region, id, first_name, ts FROM src"
same "match_by => 'name' binds as the default does" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/src.parquet', match_by => 'name') AS t(last_name text, first_name text)" \
	"SELECT last_name, first_name FROM src"
check "a declared column missing from the file raises 42703" \
	"$(sqlstate "SELECT * FROM $RP AS t(id bigint, nosuch int)")" "42703"
check "the missing-column error names the column" \
	"$(errmsg "SELECT * FROM $RP AS t(id bigint, nosuch int)")" \
	'column "nosuch" is not in the Parquet file'
# The behaviour change: names the file lacks, which position used to read.
check "the default refuses names the file lacks, which position would have read (42703)" \
	"$(sqlstate "SELECT * FROM $RP AS t(a bigint, b timestamptz, c text, d int, e text, f text)")" "42703"
same "match_by => 'position' keeps the positional binding" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/src.parquet', match_by => 'position') AS t(a bigint, b timestamptz, c text, d int, e text, f text)" \
	"SELECT * FROM src"
check "an unknown match_by value raises 22023" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/src.parquet', match_by => 'bogus') AS t(id bigint)")" "22023"
# An untyped literal second argument resolves to the text overload, so a field-id
# list written as '{1,2}' is a match_by value now. It must be refused, not read.
check "an untyped field-id literal is refused as a match_by value" \
	"$(errmsg "SELECT * FROM pgcolumnar.read_parquet('$W/src.parquet', '{1,2}') AS t(id bigint)")" \
	'invalid match_by value "{1,2}"'

# ---- case -------------------------------------------------------------------
psql_run "CREATE TABLE cs (id int, \"Region\" text, \"AMOUNT\" int) USING pgcolumnar;"
psql_run "INSERT INTO cs SELECT g, 'r' || g % 5, g * 11 FROM generate_series(1, 40) g;"
psql_run "SELECT pgcolumnar.export_parquet('cs', '$W/cs.parquet');" >/dev/null
psql_run "CREATE TABLE ci2 (a int, \"A\" int) USING pgcolumnar;"
psql_run "INSERT INTO ci2 SELECT g, -g FROM generate_series(1, 30) g;"
psql_run "SELECT pgcolumnar.export_parquet('ci2', '$W/ci2.parquet');" >/dev/null
check "an unquoted name does not bind a mixed-case file column (42703)" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/cs.parquet') AS t(id int, region text)")" "42703"
same "a quoted name binds the mixed-case file column" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/cs.parquet') AS t(\"Region\" text, id int)" \
	"SELECT \"Region\", id FROM cs"
same "match_by => 'name_ci' binds an unquoted name to the mixed-case column" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/cs.parquet', match_by => 'name_ci') AS t(amount int, region text)" \
	"SELECT \"AMOUNT\", \"Region\" FROM cs"
same "case-sensitive binding tells apart two columns that differ only in case" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/ci2.parquet') AS t(\"A\" int, a int)" \
	"SELECT \"A\", a FROM ci2"
check "name_ci refuses a name two file columns share apart from case (42702)" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/ci2.parquet', match_by => 'name_ci') AS t(a int)")" "42702"
check "two declared columns that bind one file column raise 42701" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/src.parquet', match_by => 'name_ci') AS t(region text, \"REGION\" text)")" "42701"

# ---- nested names ------------------------------------------------------------
# s is a struct with a field named id, beside a top-level id; ab is a struct of
# two int fields, so a composite with its fields swapped would read swapped.
psql_run "CREATE TYPE pgc_pair AS (id int, name text);"
psql_run "CREATE TYPE pgc_ab AS (a int, b int);"
psql_run "CREATE TYPE pgc_ba AS (b int, a int);"
psql_run "CREATE TABLE nst (s pgc_pair, id int, tags text[], ab pgc_ab) USING pgcolumnar;"
psql_run "INSERT INTO nst SELECT ROW(g * 10, 'n' || g)::pgc_pair, g,
	ARRAY['t' || g, 'u' || g], ROW(g, -g)::pgc_ab FROM generate_series(1, 60) g;"
psql_run "SELECT pgcolumnar.export_parquet('nst', '$W/nst.parquet');" >/dev/null
check "premise: parquet_schema lists the struct, the top-level id, the list and the second struct" \
	"$(q "SELECT string_agg(column_name || '=' || data_type, ';') FROM pgcolumnar.parquet_schema('$W/nst.parquet')")" \
	"s=composite (id integer, name text);id=integer;tags=text[];ab=composite (a integer, b integer)"
NP="pgcolumnar.read_parquet('$W/nst.parquet')"
same "a top-level name binds the top-level column, not a struct field of that name" \
	"SELECT * FROM $NP AS t(id int)" "SELECT id FROM nst"
same "a composite and a list bind by name in another order" \
	"SELECT * FROM $NP AS t(tags text[], s pgc_pair)" "SELECT tags, s FROM nst"
same "a dotted path binds one struct field as a scalar" \
	"SELECT * FROM $NP AS t(\"s.name\" text, id int)" "SELECT (s).name, id FROM nst"
# ab.parquet holds the struct alone, so position binds it and reads it swapped.
psql_run "CREATE TABLE nab USING pgcolumnar AS SELECT ab FROM nst;"
psql_run "SELECT pgcolumnar.export_parquet('nab', '$W/ab.parquet');" >/dev/null
check "a composite whose field names differ from the struct's raises 42804" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/ab.parquet') AS t(ab pgc_ba)")" "42804"
check "a composite and a dotted path that bind one leaf raise 42701" \
	"$(sqlstate "SELECT * FROM $NP AS t(s pgc_pair, \"s.id\" int)")" "42701"

# ---- a directory whose files add a column ------------------------------------
psql_run "CREATE TABLE ta (id bigint, amount int) USING pgcolumnar;"
psql_run "INSERT INTO ta SELECT g, g * 2 FROM generate_series(1, 50) g;"
psql_run "CREATE TABLE tb (id bigint, region text, amount int) USING pgcolumnar;"
psql_run "INSERT INTO tb SELECT g, 'r' || g, g * 5 FROM generate_series(51, 90) g;"
psql_run "SELECT pgcolumnar.export_parquet('ta', '$W/dir/a.parquet');" >/dev/null
psql_run "SELECT pgcolumnar.export_parquet('tb', '$W/dir/b.parquet');" >/dev/null
same "a directory whose files add a column reads the shared columns by name" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/dir') AS t(amount int, id bigint)" \
	"SELECT amount, id FROM ta UNION ALL SELECT amount, id FROM tb"
check "a directory read declaring the added column raises 42703 on the file that lacks it" \
	"$(errmsg "SELECT * FROM pgcolumnar.read_parquet('$W/dir') AS t(id bigint, region text)" | grep -c '^column "region" is not in the Parquet file$')" "1"

# ---- the foreign table ---------------------------------------------------------
psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE FOREIGN TABLE f_swap (last_name text, first_name text) SERVER pq OPTIONS (path '$W/names.parquet');"
psql_run "CREATE FOREIGN TABLE f_sub (amount int, region text) SERVER pq OPTIONS (path '$W/src.parquet');" 2>/dev/null
psql_run "CREATE FOREIGN TABLE f_pos (a bigint, b timestamptz, c text, d int, e text, f text) SERVER pq
	OPTIONS (path '$W/src.parquet', match_by 'position');" 2>/dev/null
same "a foreign table binds swapped same-type names by name" \
	"SELECT * FROM f_swap" "SELECT last_name, first_name FROM src"
same "a foreign table reads a subset in another order" \
	"SELECT * FROM f_sub" "SELECT amount, region FROM src"
same "a predicate on a foreign table's by-name column returns the source's rows" \
	"SELECT * FROM f_sub WHERE amount < 30" "SELECT amount, region FROM src WHERE amount < 30"
check "EXPLAIN reads one of a subset foreign table's two columns" \
	"$(q "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT sum(amount) FROM f_sub" | grep -E 'Columns (Read|Total)' | tr -d ' ' | paste -sd,)" \
	"ColumnsRead:1,ColumnsTotal:2"
same "a foreign table with match_by 'position' binds by position" \
	"SELECT * FROM f_pos" "SELECT * FROM src"
check "an unknown match_by option value is refused (HV024)" \
	"$(sqlstate "CREATE FOREIGN TABLE f_bad (id bigint) SERVER pq OPTIONS (path '$W/src.parquet', match_by 'bogus')")" "HV024"

# ---- import_parquet is unchanged ---------------------------------------------
psql_run "CREATE TABLE imp (a bigint, b timestamptz, c text, d int, e text, f text) USING pgcolumnar;"
check "import_parquet still binds by position into differently named columns" \
	"$(q "SELECT pgcolumnar.import_parquet('imp', '$W/src.parquet')")|$(pgc_set_hash "SELECT * FROM imp")" \
	"500|$(pgc_set_hash "SELECT * FROM src")"

# ---- files pyarrow writes ------------------------------------------------------
PA_CHECKS=(
	"premise: pyarrow wrote the duplicate name, the list of lists, the field ids and the dotted name"
	"a declared name two file columns share raises 42702"
	"a file with a duplicate name still reads its other columns"
	"an undeclared list of lists does not stop the other columns being read"
	"a declared list of lists is still refused (42804)"
	"by-name binding ignores field ids that disagree with the names"
	"read_parquet by field id still binds by id"
	"a foreign table binds by name on a file with field ids"
	"a top-level name and a nested path that spell the same raise 42702"
)
if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	for c in "${PA_CHECKS[@]}"; do
		check_skip "$c" "SKIP  $c (pyarrow is optional on a developer box, see #1215)" \
			"pyarrow is optional on a developer box, see #1215"
	done
	pgc_summary
fi

python3 - "$W" <<'PY'
import sys, pyarrow as pa, pyarrow.parquet as pq
W = sys.argv[1]
# two columns named a, then b
pq.write_table(pa.Table.from_arrays(
    [pa.array([1, 2, 3], pa.int32()), pa.array([4, 5, 6], pa.int32()),
     pa.array([10, 20, 30], pa.int32())], names=["a", "a", "b"]), f"{W}/dup.parquet")
# a list of lists (#1917) between two readable columns
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3], pa.int32()),
    "ll": pa.array([[[1], [2, 3]], None, [[]]], pa.list_(pa.list_(pa.int32()))),
    "v": pa.array(["x", None, "z"], pa.string())}), f"{W}/ll.parquet")
# field ids that run against the names: a carries id 2, b carries id 1
sch = pa.schema([pa.field("a", pa.int32(), metadata={b"PARQUET:field_id": b"2"}),
                 pa.field("b", pa.int32(), metadata={b"PARQUET:field_id": b"1"})])
pq.write_table(pa.table({"a": pa.array([1, 2, 3], pa.int32()),
                         "b": pa.array([10, 20, 30], pa.int32())}, schema=sch), f"{W}/fid.parquet")
# a top-level column literally named "s.id" beside a struct s with a field id
pq.write_table(pa.table({
    "s.id": pa.array([7, 8], pa.int32()),
    "s": pa.array([{"id": 1}, {"id": 2}], pa.struct([("id", pa.int32())]))}), f"{W}/dotted.parquet")
PY
chmod 644 "$W"/*.parquet

check "premise: pyarrow wrote the duplicate name, the list of lists, the field ids and the dotted name" \
	"$(python3 - "$W" <<'PY'
import sys, pyarrow.parquet as pq
W = sys.argv[1]
dup = ",".join(pq.ParquetFile(f"{W}/dup.parquet").schema_arrow.names)
ll = str(pq.ParquetFile(f"{W}/ll.parquet").schema_arrow.field("ll").type)
fid = ",".join(f"{c.name}:{c.metadata[b'PARQUET:field_id'].decode()}"
               for c in pq.ParquetFile(f"{W}/fid.parquet").schema_arrow)
dot = ",".join(pq.ParquetFile(f"{W}/dotted.parquet").schema.column(i).path for i in range(2))
print(f"{dup}|{ll}|{fid}|{dot}")
PY
)" "a,a,b|list<element: list<element: int32>>|a:2,b:1|s.id,s.id"

check "a declared name two file columns share raises 42702" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/dup.parquet') AS t(a int)")" "42702"
same "a file with a duplicate name still reads its other columns" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/dup.parquet') AS t(b int)" \
	"SELECT * FROM (VALUES (10), (20), (30)) v(b)"
same "an undeclared list of lists does not stop the other columns being read" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/ll.parquet') AS t(v text, id int)" \
	"SELECT * FROM (VALUES ('x', 1), (NULL, 2), ('z', 3)) v(v, id)"
check "a declared list of lists is still refused (42804)" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/ll.parquet') AS t(id int, ll int[])")" "42804"
same "by-name binding ignores field ids that disagree with the names" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/fid.parquet') AS t(b int, a int)" \
	"SELECT * FROM (VALUES (10, 1), (20, 2), (30, 3)) v(b, a)"
same "read_parquet by field id still binds by id" \
	"SELECT * FROM pgcolumnar.read_parquet('$W/fid.parquet', ARRAY[2, 1]) AS t(x int, y int)" \
	"SELECT * FROM (VALUES (1, 10), (2, 20), (3, 30)) v(x, y)"
psql_run "CREATE FOREIGN TABLE f_fid (b int, a int) SERVER pq OPTIONS (path '$W/fid.parquet');"
same "a foreign table binds by name on a file with field ids" \
	"SELECT * FROM f_fid" "SELECT * FROM (VALUES (10, 1), (20, 2), (30, 3)) v(b, a)"
check "a top-level name and a nested path that spell the same raise 42702" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/dotted.parquet') AS t(\"s.id\" int)")" "42702"

pgc_summary
