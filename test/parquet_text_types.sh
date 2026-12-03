#!/usr/bin/env bash
#
# pgColumnar Parquet round trip of numeric, json and jsonb held as text (#2114).
#
# export_parquet writes an unconstrained numeric, a numeric(p,s) with p above 38,
# json and jsonb as UTF8 strings: a Parquet DECIMAL has no NaN, no infinity and at
# most 38 digits, and Parquet has no type for jsonb. Before #2114 the reader had
# no rule that read a string into those types, so import_parquet and read_parquet
# refused the file export_parquet had just written, with 42804, and a round trip
# of the PostgreSQL default numeric failed at the import step.
#
# The reader now parses such a string with the target type's input function, as
# a cast from text does, and applies a declared typmod afterwards as it does for
# every other value. So:
#
#   - an unconstrained numeric comes back exactly: NaN, both infinities, a
#     300-digit scale, 40-digit integers, trailing zeros (1.50 is not 1.5);
#   - json keeps its text exactly, whitespace and duplicate keys included;
#   - jsonb comes back equal (its text is canonical, so equal text is equal jsonb);
#   - a numeric[] whose elements are text comes back too (the array bind site).
#
# Each comparison is an md5 of (id, column) rows against the SOURCE table, which
# never went through the reader. The pyarrow arms check the interop both ways: a
# file pyarrow writes with DECIMAL(38,10), a string tagged JSON or a plain string
# imports into numeric, jsonb and json; and pyarrow reads the exported columns as
# strings equal to the source's text. Without pyarrow those arms are skipped by
# name (#1215), and the rest still runs.
#
# Usage:  test/parquet_text_types.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is
# test/pytest/test_parquet_text_types.py, with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

W="$PGC_WORKDIR/pqtext"
mkdir -p "$W"; chmod 777 "$W"
if [ "$(id -u)" = "0" ]; then chown postgres "$W"; fi

psql_run "CREATE FUNCTION pgc_try(q text) RETURNS text LANGUAGE plpgsql AS \$\$
          BEGIN EXECUTE q; RETURN 'NO ERROR';
          EXCEPTION WHEN OTHERS THEN RETURN SQLSTATE; END \$\$;"
sqlstate() { q "SELECT pgc_try(\$q\$$1\$q\$);"; }

# ---- the source table ------------------------------------------------------
# Ten hand-picked rows, then 3000 generated ones (more than one data page), with
# every column NULL on each 13th. json carries text a reparse would change:
# duplicate keys, tabs, newlines, spaces around the value, and the JSON null
# beside the SQL NULL.
psql_run "CREATE TABLE src (id int, n numeric, nw numeric(50,20), np numeric(12,4),
	j json, jb jsonb, na numeric[]) USING pgcolumnar;"
psql_block "$(cat <<'SQL'
INSERT INTO src VALUES
 (1, 'NaN', NULL, NULL, '{"a":1,  "a":2}', '{"a":1, "a":2}', '{NaN,Infinity,-Infinity}'),
 (2, 'Infinity', 999999999999999999999999999999.99999999999999999999, 99999999.9999,
     E'\t[ 1 ,\n 2 ]  ', '[1, 2]', '{0}'),
 (3, '-Infinity', -999999999999999999999999999999.99999999999999999999, -99999999.9999,
     '"x"', '"x"', '{}'),
 (4, 0, 0, 0, 'null', 'null', NULL),
 (5, 1e-300, 1e-20, 0.0001, '{ }', '{}', '{1e-300}'),
 (6, 1234567890123456789012345678901234567890, 1.5, 1.5, E'{"k" : "\\u00e9 \\"q\\""}',
     E'{"k": "\\u00e9"}', '{1234567890123456789012345678901234567890}'),
 (7, -1234567890123456789012345678901234567890, -1.5, -1.5, '[]', '[]', '{-1.5,NULL}'),
 (8, 1.50, 1.50000000000000000000, 1.5000, ' {"b":2,"a":1} ', '{"b":2,"a":1}', '{1.50}'),
 (9, -0.000, 0.1, 0.1, '1e400', '1.0', '{-0.000}'),
 (10, NULL, NULL, NULL, NULL, NULL, NULL);
INSERT INTO src
SELECT g,
       CASE g % 4 WHEN 0 THEN (g * 7919 - 4000000)::numeric / 10::numeric ^ (g % 40)
                  WHEN 1 THEN g::numeric ^ 7 * 10::numeric ^ (g % 20)
                  WHEN 2 THEN round(1 / g::numeric, g % 60)
                  ELSE -(g::numeric * 1e-30) END,
       (g * 123456789.123456789)::numeric * 10::numeric ^ (g % 18),
       g * 1.2345,
       format(E'{"k" : %s,  "k":%s,\n "s":"%s"}', g, g + 1, repeat(' ', g % 5))::json,
       jsonb_build_object('g', g, 'arr', jsonb_build_array(g, 'x' || g, NULL), 'f', g / 7.0),
       ARRAY[g::numeric / 7, CASE WHEN g % 3 = 0 THEN 'NaN'::numeric END]
  FROM generate_series(1000, 3999) g;
UPDATE src SET n = NULL, nw = NULL, np = NULL, j = NULL, jb = NULL, na = NULL
 WHERE id >= 1000 AND id % 13 = 0;
SQL
)" >/dev/null

check "premise: the source holds NaN, both infinities, a 300-digit scale, 40-digit integers and NULLs" \
	"$(q "SELECT count(*) FILTER (WHERE n = 'NaN') || ',' || count(*) FILTER (WHERE n = 'Infinity')
		|| ',' || count(*) FILTER (WHERE n = '-Infinity') || ',' || count(*) FILTER (WHERE scale(n) = 300)
		|| ',' || count(*) FILTER (WHERE abs(n) = 1234567890123456789012345678901234567890)
		|| ',' || count(*) FILTER (WHERE n IS NULL) || ',' || count(*) FROM src")" \
	"1,1,1,1,2,232,3010"

check "premise: export_parquet writes every source row" \
	"$(q "SELECT pgcolumnar.export_parquet('src', '$W/src.parquet')")" "3010"
# The premise that makes the arms below about TEXT: the exporter wrote these four
# columns as strings, and np (the control) as a DECIMAL.
check "premise: parquet_schema reports the unconstrained numeric, numeric(50,20), json and jsonb columns as text" \
	"$(q "SELECT string_agg(column_name || '=' || data_type, ',')
		FROM pgcolumnar.parquet_schema('$W/src.parquet')")" \
	"id=integer,n=text,nw=text,np=numeric(12,4),j=text,jb=text,na=text[]"

# ---- import_parquet into (LIKE src) ----------------------------------------
psql_run "CREATE TABLE dst (LIKE src) USING pgcolumnar;"
check "import_parquet into (LIKE source) returns every row" \
	"$(q "SELECT pgcolumnar.import_parquet('dst', '$W/src.parquet')")" "3010"
# per column, by md5 of its (id, value) rows against the source
same_col() {	# same_col NAME TABLE_OR_SUBQUERY COLUMN
	check "$1" "$(pgc_set_hash "SELECT id, $3 FROM $2")" "$(pgc_set_hash "SELECT id, $3 FROM src")"
}
same_col "import_parquet: unconstrained numeric equals the source" dst n
same_col "import_parquet: numeric(50,20) equals the source" dst nw
same_col "import_parquet: numeric(12,4) equals the source" dst np
same_col "import_parquet: json keeps its text, whitespace and duplicate keys" dst j
same_col "import_parquet: jsonb equals the source" dst jb
same_col "import_parquet: numeric[] equals the source" dst na
# a literal oracle too, for the three values a DECIMAL cannot hold
check "import_parquet: NaN and both infinities come back as themselves" \
	"$(q "SELECT string_agg(n::text, ',' ORDER BY id) FROM dst WHERE id IN (1, 2, 3)")" \
	"NaN,Infinity,-Infinity"

# ---- read_parquet AS t(...) ------------------------------------------------
RP="(SELECT * FROM pgcolumnar.read_parquet('$W/src.parquet') AS t(id int, n numeric,
	nw numeric(50,20), np numeric(12,4), j json, jb jsonb, na numeric[])) r"
same_col "read_parquet: unconstrained numeric equals the source" "$RP" n
same_col "read_parquet: numeric(50,20) equals the source" "$RP" nw
same_col "read_parquet: numeric(12,4) equals the source" "$RP" np
same_col "read_parquet: json keeps its text, whitespace and duplicate keys" "$RP" j
same_col "read_parquet: jsonb equals the source" "$RP" jb
same_col "read_parquet: numeric[] equals the source" "$RP" na
check "read_parquet: NaN and both infinities come back as themselves" \
	"$(q "SELECT string_agg(n::text, ',' ORDER BY id) FROM $RP WHERE id IN (1, 2, 3)")" \
	"NaN,Infinity,-Infinity"

# ---- the foreign table reads through the same binder -----------------------
psql_run "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet;"
psql_run "CREATE FOREIGN TABLE fsrc (id int, n numeric, nw numeric(50,20), np numeric(12,4),
	j json, jb jsonb, na numeric[]) SERVER pq OPTIONS (path '$W/src.parquet');"
check "a foreign table over the export reads the same rows as the source" \
	"$(pgc_set_hash "SELECT * FROM fsrc")" "$(pgc_set_hash "SELECT * FROM src")"

# ---- a declared typmod, and text that is not a value of the type -----------
# n holds numbers as text; t holds text that is neither a number nor JSON.
psql_run "CREATE TABLE tx (id int, n numeric, t text) USING pgcolumnar;"
psql_run "INSERT INTO tx VALUES (1, 1.005, 'abc'), (2, 2.5, '{'), (3, 123.45, '1');"
psql_run "SELECT pgcolumnar.export_parquet('tx', '$W/tx.parquet');" >/dev/null
check "read_parquet rounds a text-held numeric to a declared numeric(6,2)" \
	"$(q "SELECT string_agg(n::text, ',' ORDER BY id)
		FROM pgcolumnar.read_parquet('$W/tx.parquet') AS t(id int, n numeric(6,2), t text)")" \
	"1.01,2.50,123.45"
check "a text-held numeric too wide for a declared numeric(3,1) raises 22003" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/tx.parquet') AS t(id int, n numeric(3,1), t text)")" \
	"22003"
check "text that is not a number raises 22P02 when read into numeric" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/tx.parquet') AS t(id int, n text, t numeric)")" \
	"22P02"
check "text that is not JSON raises 22P02 when read into jsonb" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/tx.parquet') AS t(id int, n text, t jsonb)")" \
	"22P02"
check "text that is not JSON raises 22P02 when read into json" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/tx.parquet') AS t(id int, n text, t json)")" \
	"22P02"
# Only those three types parse text. Another type is still refused at the bind.
check "a text column is still refused for an integer target with 42804" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/tx.parquet') AS t(id int, n text, t int)")" \
	"42804"

# ---- interop with pyarrow ----------------------------------------------------
PA_CHECKS=(
	"premise: pyarrow tagged the JSON column JSON and the decimal column DECIMAL(38,10)"
	"a pyarrow DECIMAL(38,10) column imports into unconstrained numeric"
	"a pyarrow string column tagged JSON imports into jsonb"
	"a pyarrow string column tagged JSON reads into json with its text unchanged"
	"a pyarrow string column imports into unconstrained numeric"
	"premise: the NUL and invalid UTF-8 cells each raise 22021 when read into text"
	"a cell with an embedded NUL raises 22021 when read into numeric"
	"a cell with an embedded NUL raises 22021 when read into jsonb"
	"a cell with an invalid UTF-8 sequence raises 22021 when read into numeric"
	"a cell with an invalid UTF-8 sequence raises 22021 when read into jsonb"
	"premise: the pyarrow string file has two row groups with min and max statistics"
	"a predicate on a text-held numeric returns every matching row"
	"pyarrow reads the exported numeric, json and jsonb columns as strings"
	"pyarrow reads the exported unconstrained numeric as the source's text"
	"pyarrow reads the exported json as the source's exact text"
)
if ! python3 -c 'import pyarrow.parquet' 2>/dev/null; then
	for c in "${PA_CHECKS[@]}"; do
		check_skip "$c" "SKIP  $c (pyarrow is optional on a developer box, see #1215)" \
			"pyarrow is optional on a developer box, see #1215"
	done
	pgc_summary
fi

python3 - "$W" <<'PY'
import sys, decimal, pyarrow as pa, pyarrow.parquet as pq
W = sys.argv[1]
D = decimal.Decimal
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3, 4], pa.int32()),
    "v": pa.array([D("1234567890123456789012345678.0123456789"), D("-0.0000000001"), D("0"), None],
                  pa.decimal128(38, 10))}), f"{W}/dec.parquet")
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3], pa.int32()),
    "j": pa.array(['{"b": [true, null], "a": 1}', ' {"z":1,  "z":2} ', None], pa.json_(pa.string()))}),
    f"{W}/jsontag.parquet")
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3, 4, 5], pa.int32()),
    "s": pa.array(["1.5", "NaN", "-Infinity", "1e-5", None], pa.string())}), f"{W}/strnum.parquet")
# two row groups whose string min and max ("1".."2", "3".."4") would, read as
# numbers, wrongly bound the first group below 15
pq.write_table(pa.table({
    "id": pa.array([1, 2, 3, 4, 5], pa.int32()),
    "n": pa.array(["1", "15", "2", "3", "4"], pa.string())}), f"{W}/groups.parquet", row_group_size=3)
# bytes no text value can hold: an embedded NUL after a valid prefix (a reader that
# stopped at the NUL would see the number 12, or the JSON 12), and an invalid UTF-8
# byte. Unannotated BYTE_ARRAY, which binds to text, numeric and jsonb alike.
pq.write_table(pa.table({"v": pa.array([b"12\x00junk"], pa.binary())}), f"{W}/nul.parquet")
pq.write_table(pa.table({"v": pa.array([b"1\xff2"], pa.binary())}), f"{W}/badutf8.parquet")
PY
chmod 644 "$W"/*.parquet

check "premise: pyarrow tagged the JSON column JSON and the decimal column DECIMAL(38,10)" \
	"$(python3 - "$W" <<'PY'
import sys, pyarrow.parquet as pq
W = sys.argv[1]
j = pq.ParquetFile(f"{W}/jsontag.parquet").schema.column(1)
d = pq.ParquetFile(f"{W}/dec.parquet").schema.column(1)
print(f"{j.converted_type}|{d.converted_type}({d.precision},{d.scale})")
PY
)" "JSON|DECIMAL(38,10)"

psql_run "CREATE TABLE pdec (id int, v numeric) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.import_parquet('pdec', '$W/dec.parquet');" >/dev/null 2>&1
check "a pyarrow DECIMAL(38,10) column imports into unconstrained numeric" \
	"$(q "SELECT string_agg(coalesce(v::text, 'null'), ',' ORDER BY id) FROM pdec")" \
	"1234567890123456789012345678.0123456789,-0.0000000001,0.0000000000,null"

psql_run "CREATE TABLE pjb (id int, j jsonb) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.import_parquet('pjb', '$W/jsontag.parquet');" >/dev/null 2>&1
check "a pyarrow string column tagged JSON imports into jsonb" \
	"$(q "SELECT string_agg(coalesce(j::text, 'null'), '|' ORDER BY id) FROM pjb")" \
	'{"a": 1, "b": [true, null]}|{"z": 2}|null'
check "a pyarrow string column tagged JSON reads into json with its text unchanged" \
	"$(q "SELECT string_agg(coalesce(j::text, 'null'), '|' ORDER BY id)
		FROM pgcolumnar.read_parquet('$W/jsontag.parquet') AS t(id int, j json)")" \
	'{"b": [true, null], "a": 1}| {"z":1,  "z":2} |null'

psql_run "CREATE TABLE pnum (id int, s numeric) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.import_parquet('pnum', '$W/strnum.parquet');" >/dev/null 2>&1
check "a pyarrow string column imports into unconstrained numeric" \
	"$(q "SELECT string_agg(coalesce(s::text, 'null'), ',' ORDER BY id) FROM pnum")" \
	"1.5,NaN,-Infinity,0.00001,null"

# The encoding check (#1821) runs before the input function, so these raise what
# the same bytes raise in a text column, 22021. They are never handed to numeric_in
# or jsonb_in, which would read the NUL cell as 12.
check "premise: the NUL and invalid UTF-8 cells each raise 22021 when read into text" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/nul.parquet') AS t(v text)"),$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/badutf8.parquet') AS t(v text)")" \
	"22021,22021"
check "a cell with an embedded NUL raises 22021 when read into numeric" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/nul.parquet') AS t(v numeric)")" "22021"
check "a cell with an embedded NUL raises 22021 when read into jsonb" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/nul.parquet') AS t(v jsonb)")" "22021"
check "a cell with an invalid UTF-8 sequence raises 22021 when read into numeric" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/badutf8.parquet') AS t(v numeric)")" "22021"
check "a cell with an invalid UTF-8 sequence raises 22021 when read into jsonb" \
	"$(sqlstate "SELECT * FROM pgcolumnar.read_parquet('$W/badutf8.parquet') AS t(v jsonb)")" "22021"

check "premise: the pyarrow string file has two row groups with min and max statistics" \
	"$(python3 - "$W/groups.parquet" <<'PY'
import sys, pyarrow.parquet as pq
md = pq.ParquetFile(sys.argv[1]).metadata
print(f"{md.num_row_groups}:" + ",".join(str(md.row_group(i).column(1).statistics.has_min_max)
                                          for i in range(md.num_row_groups)))
PY
)" "2:True,True"
psql_run "CREATE FOREIGN TABLE fgroups (id int, n numeric) SERVER pq OPTIONS (path '$W/groups.parquet');"
check "a predicate on a text-held numeric returns every matching row" \
	"$(q "SELECT string_agg(n::text, ',' ORDER BY id) FROM fgroups WHERE n > 10")" "15"

check "pyarrow reads the exported numeric, json and jsonb columns as strings" \
	"$(python3 - "$W/src.parquet" <<'PY'
import sys, pyarrow.parquet as pq
s = pq.read_table(sys.argv[1]).schema
print(",".join(str(s.field(c).type) for c in ("n", "nw", "j", "jb")))
PY
)" "string,string,string,string"
# md5 of the column's values in id order, NULL as the word, on both sides
pa_col_md5() {	# pa_col_md5 COLUMN
	python3 - "$W/src.parquet" "$1" <<'PY'
import sys, hashlib, pyarrow.parquet as pq
t = pq.read_table(sys.argv[1]).sort_by("id")
vals = ["NULL" if v is None else v for v in t.column(sys.argv[2]).to_pylist()]
print(hashlib.md5("\n".join(vals).encode()).hexdigest())
PY
}
src_col_md5() {	# src_col_md5 COLUMN
	q "SELECT md5(string_agg(coalesce($1::text, 'NULL'), chr(10) ORDER BY id)) FROM src"
}
check_text "pyarrow reads the exported unconstrained numeric as the source's text" \
	"$(pa_col_md5 n)" "$(src_col_md5 n)"
check_text "pyarrow reads the exported json as the source's exact text" \
	"$(pa_col_md5 j)" "$(src_col_md5 j)"

pgc_summary
