#!/usr/bin/env bash
#
# pgColumnar ALTER TABLE ... ALTER COLUMN TYPE (issue #178).
#
# Phase 2 of ATRewriteTable updates pg_attribute before phase 3 scans the old
# relation, so RelationGetDescr() describes the new types while the bytes on disk
# are still the old ones. Core builds the scan's slot from tab->oldDesc for
# exactly that reason. The scan decoded against the relation instead, so every
# conversion that moved a column across a width boundary read the stored bytes as
# the wrong shape:
#
#   int -> bigint      ERROR: corrupt encoded chunk (raw length does not match value count)
#   int -> text        ERROR: corrupt encoded chunk (fixed-width encoding on a non-fixed-width column)
#   bool -> int        ERROR: corrupt encoded chunk (bit width out of range)
#   text -> int        SIGSEGV -- an integer read out of the stream and then
#                      dereferenced as a text pointer, in the USING expression
#
# Varlena-to-varlena conversions were unaffected, which is why this looked like a
# type-specific problem rather than a descriptor problem.
#
# heap is the oracle for the values. Comparing against a heap table converted the
# same way is stronger than comparing to constants written here: it is the
# property that has to hold, whatever the data.
#
# The crash case is worth keeping even though it is now just another conversion:
# it is the one where nothing between the misread and the dereference could
# notice, so it is the one that regresses silently.
#
# Usage:  test/alter_column_type.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

ROWS=${PGC_ALTERTYPE_ROWS:-20000}

# Convert one column in a columnar table and in a heap table of the same shape,
# then compare every row. The two tables are built and altered through separate
# psql_run calls: sharing one would let a failure on the columnar side stop the
# script before the heap side ran, and the comparison would then find nothing
# against nothing and pass.
conv() {  # label, column type, value expression, alter clause
	local c="at_c" h="at_h"

	psql_run "DROP TABLE IF EXISTS $c;
		CREATE TABLE $c (id int, v $2) USING pgcolumnar;
		INSERT INTO $c SELECT g, $3 FROM generate_series(1, $ROWS) g;" >/dev/null 2>&1
	psql_run "DROP TABLE IF EXISTS $h;
		CREATE TABLE $h (id int, v $2);
		INSERT INTO $h SELECT g, $3 FROM generate_series(1, $ROWS) g;" >/dev/null 2>&1

	local err
	err="$(psql_run "ALTER TABLE $c ALTER COLUMN v TYPE $4;" 2>&1 || true)"
	psql_run "ALTER TABLE $h ALTER COLUMN v TYPE $4;" >/dev/null 2>&1

	if grep -qiE "corrupt encoded chunk|server closed|terminated" <<<"$err"; then
		check "$1" "failed: $(echo "$err" | grep -oiE 'corrupt encoded chunk[^\"]*|server closed' | head -1)" "ok"
		return
	fi

	# every row must match heap, and the row count must be right: a conversion
	# that silently dropped rows would otherwise pass a value comparison over
	# whatever survived
	local mismatch count ctype want
	mismatch="$(q "SELECT count(*) FROM $c a JOIN $h b USING (id)
		WHERE a.v IS DISTINCT FROM b.v;" | tail -1)"
	count="$(q "SELECT count(*) FROM $c;" | tail -1)"
	# and the column must have the new type: an ALTER that failed with any other
	# error rolled back, and a widening such as int -> bigint compares equal to
	# heap's converted values unconverted, so nine of these passed with no ALTER
	ctype="$(q "SELECT atttypid::regtype::text FROM pg_attribute
		WHERE attrelid = '$c'::regclass AND attname = 'v';" | tail -1)"
	want="$(q "SELECT '${4%% USING*}'::regtype::text;" | tail -1)"
	check "$1" "${mismatch:-x}/${count:-x}/${ctype:-x}" "0/$ROWS/${want:-the target type}"
}

# --- fixed width to fixed width, the width-boundary cases --------------------

conv "int to bigint"            int      "g"                          "bigint"
conv "bigint to int"            bigint   "g"                          "int"
conv "smallint to int"          smallint "(g % 1000)::smallint"       "int"
conv "int to smallint"          int      "(g % 1000)"                 "smallint"
conv "float4 to float8"         float4   "(g * 1.5)::float4"          "float8"
conv "float8 to float4"         float8   "(g % 512)::float8"          "float4"
conv "date to timestamp"        date     "date '2024-01-01' + g"      "timestamp"
conv "int to numeric"           int      "g"                          "numeric"

# --- across the fixed/varlena boundary, both directions ----------------------

conv "int to text"              int      "g"                          "text"
conv "bool to int"              bool     "(g % 2 = 0)"                "int USING v::int"

conv "numeric to text"          numeric  "g"                          "text"

# --- varlena to varlena, which always worked and must keep working -----------

conv "text to varchar(64)"      text     "'s' || g"                   "varchar(64)"
conv "text to bytea"            text     "'s' || g"                   "bytea USING v::bytea"
conv "text rewritten by USING"  text     "'s' || g"                   "text USING upper(v)"

# --- the shape must survive too ---------------------------------------------

# A conversion is a rewrite, so the row groups are rebuilt. Check the table is
# still readable through an index and still answers an aggregate, not just that
# a sequential comparison matched.
# The ALTER is its own call. psql runs a multi-statement -c in one implicit
# transaction, so putting it with the CREATE means a failed ALTER rolls the table
# away too, and the checks below then fail because nothing exists rather than
# because the rewrite was wrong.
psql_run "DROP TABLE IF EXISTS at_ix;
	CREATE TABLE at_ix (id int, v int) USING pgcolumnar;
	INSERT INTO at_ix SELECT g, g * 2 FROM generate_series(1, $ROWS) g;
	CREATE INDEX at_ix_i ON at_ix (id);" >/dev/null 2>&1
psql_run "ALTER TABLE at_ix ALTER COLUMN v TYPE bigint;" >/dev/null 2>&1

# Assert the conversion actually happened. Every value check below compares
# numbers that are equal whether or not the column changed type, so without this
# they are all satisfied by an ALTER that failed and rolled back.
check "the column really is bigint now" \
	"$(q "SELECT atttypid::regtype::text FROM pg_attribute
		WHERE attrelid = 'at_ix'::regclass AND attname = 'v';" | tail -1)" \
	"bigint"

# via_index SQL -> "<answer> via at_ix_i", or "<answer> via no index". enable_seqscan
# = off only prices a seq scan up: with no index at all the planner still takes one,
# and both checks below read the table's own rows as "found through the index".
via_index() {
	local set="SET enable_seqscan = off; SET pgcolumnar.enable_custom_scan = off;" plan
	plan="$(q "$set EXPLAIN (COSTS OFF) $1")"
	case "$plan" in
	*"Index Scan using at_ix_i"*|*"Index Only Scan using at_ix_i"*|*"Bitmap Index Scan on at_ix_i"*)
		echo "$(q "$set $1" | tail -1) via at_ix_i" ;;
	*) echo "$(q "$set $1" | tail -1) via no index" ;;
	esac
}

check "an index scan still finds a row after the rewrite" \
	"$(via_index "SELECT v FROM at_ix WHERE id = $((ROWS / 2));")" \
	"$((ROWS)) via at_ix_i"

# every row through the index, not one: an index rebuilt with every other row left
# out still found row ROWS/2, which is one it kept
check "an index scan finds every row after the rewrite" \
	"$(via_index "SELECT count(*) FROM at_ix WHERE id BETWEEN 1 AND $ROWS;")" \
	"$ROWS via at_ix_i"

check_num "the aggregate over the converted column is right" \
	"$(q "SELECT sum(v) FROM at_ix;" | tail -1)" \
	"$(q "SELECT sum(g * 2)::bigint FROM generate_series(1, $ROWS) g;" | tail -1)"

check "every row survived the rewrite" \
	"$(q "SELECT count(*) FROM at_ix;" | tail -1)" "$ROWS"

# A column with nulls: the validity bitmap is rebuilt by the rewrite, and an
# off-by-one there moves values onto the wrong rows rather than losing them.
psql_run "DROP TABLE IF EXISTS at_n; DROP TABLE IF EXISTS at_nh;
	CREATE TABLE at_n (id int, v int) USING pgcolumnar;
	INSERT INTO at_n SELECT g, CASE WHEN g % 3 = 0 THEN NULL ELSE g END
		FROM generate_series(1, $ROWS) g;" >/dev/null 2>&1
psql_run "CREATE TABLE at_nh (id int, v int);
	INSERT INTO at_nh SELECT g, CASE WHEN g % 3 = 0 THEN NULL ELSE g END
		FROM generate_series(1, $ROWS) g;" >/dev/null 2>&1
psql_run "ALTER TABLE at_n ALTER COLUMN v TYPE bigint;" >/dev/null 2>&1
psql_run "ALTER TABLE at_nh ALTER COLUMN v TYPE bigint;" >/dev/null 2>&1

check "the nullable column really is bigint now" \
	"$(q "SELECT atttypid::regtype::text FROM pg_attribute
		WHERE attrelid = 'at_n'::regclass AND attname = 'v';" | tail -1)" \
	"bigint"

# the mismatches over the join, and at_n's own rows: rows lost by the rewrite join
# nothing, so with every null row gone the mismatch count alone still read 0
check "nulls stay on the same rows through a conversion" \
	"$(q "SELECT count(*) FROM at_n a JOIN at_nh b USING (id)
		WHERE a.v IS DISTINCT FROM b.v;" | tail -1)/$(q "SELECT count(*) FROM at_n;" | tail -1)" "0/$ROWS"

# --- an INSERT after the rewrite, in the same transaction (#2067) -------------
#
# The write state for a table is cached for the transaction. A rewrite gives the
# table new storage and, for a type change, new column types, but keeps the
# column count. The cache was checked by column count alone, so an INSERT after
# the rewrite reused the old state: its rows went to the retired storage and
# COMMIT lost them without an error. Each transaction below inserts 100 rows,
# rewrites, and inserts 100 more; all 200 must be there after COMMIT.
same_xact() {  # label, the statements between the two inserts
	psql_run "DROP TABLE IF EXISTS at_x;
		CREATE TABLE at_x (id int, v int8) USING pgcolumnar;" >/dev/null 2>&1
	psql_run "BEGIN;
		INSERT INTO at_x SELECT g, g FROM generate_series(1, 100) g;
		$2
		INSERT INTO at_x SELECT g, g FROM generate_series(101, 200) g;
		COMMIT;" >/dev/null 2>&1
	check "$1" "$(q "SELECT count(*) || '|' || min(id) || '|' || max(id) FROM at_x;" | tail -1)" "200|1|200"
}

same_xact "rows inserted after a type change in the same transaction survive COMMIT" \
	"ALTER TABLE at_x ALTER COLUMN v TYPE numeric;"
same_xact "rows inserted after a same-type rewrite in the same transaction survive COMMIT" \
	"ALTER TABLE at_x ALTER COLUMN v TYPE int8 USING v + 0;"
same_xact "rows inserted after a rewrite released from a savepoint survive COMMIT" \
	"SAVEPOINT s; ALTER TABLE at_x ALTER COLUMN v TYPE numeric; RELEASE SAVEPOINT s;"
same_xact "rows inserted after a rewrite rolled back to a savepoint survive COMMIT" \
	"SAVEPOINT s; ALTER TABLE at_x ALTER COLUMN v TYPE numeric; ROLLBACK TO SAVEPOINT s;"

# A type or collation change that needs no rewrite keeps the relfilenode but
# changes the descriptor. The reused write state kept the old descriptor, so the
# chunk min and max of the rows inserted after the ALTER were computed under the
# old ordering, and a filtered read pruned the chunk that holds the match
# (#2067). A heap table altered the same way in the same transaction is the
# oracle and must agree with the answer written here. same_desc prints
# "<relfilenode unchanged>|<columnar>|<heap>": if the relfilenode changed, the
# check no longer tests a change without a rewrite. The check names stay literal
# at the call sites, so selftest 480 can match the unrunnable record (#1040).
# The last argument puts v first or last. The oid case alters the first column
# and the collation case the last, so the descriptor comparison is pinned at
# both ends of its loop.
same_desc() {  # old type, first value, alter clause, new values, filter, read, first|last
	local cols="id int, v $1" row0="(0, $2)"
	if [ "$7" = first ]; then cols="v $1, id int"; row0="($2, 0)"; fi
	psql_run "DROP TABLE IF EXISTS at_d, at_dh;
		CREATE TABLE at_d ($cols) USING pgcolumnar;
		CREATE TABLE at_dh ($cols);" >/dev/null 2>&1
	local before
	before="$(q "SELECT relfilenode FROM pg_class WHERE relname = 'at_d';" | tail -1)"
	psql_run "BEGIN;
		INSERT INTO at_d VALUES $row0;  INSERT INTO at_dh VALUES $row0;
		ALTER TABLE at_d ALTER COLUMN v TYPE $3;  ALTER TABLE at_dh ALTER COLUMN v TYPE $3;
		INSERT INTO at_d VALUES $4;  INSERT INTO at_dh VALUES $4;
		COMMIT;" >/dev/null 2>&1
	q "SELECT (relfilenode = '$before') || '|' ||
			coalesce((SELECT $6 FROM at_d WHERE $5), '') || '|' ||
			coalesce((SELECT $6 FROM at_dh WHERE $5), '')
		FROM pg_class WHERE relname = 'at_d';" | tail -1
}

check "a filtered read finds a row inserted after int4 becomes oid in the same transaction" \
	"$(same_desc int4 1 "oid" "(4294967295, 1), (5, 2)" "v = 4294967295" "count(*)::text" first)" "true|1|1"
if [ "$(q "SELECT count(*) FROM pg_collation WHERE collname = 'und-x-icu';" | tail -1)" = 1 ]; then
	check "a filtered read finds a row inserted after a collation change in the same transaction" \
		"$(same_desc "text COLLATE \"C\"" "'m'" "text COLLATE \"und-x-icu\"" "(1, 'a'), (2, 'B')" \
			"v > 'A' AND v < 'Z' AND v <> 'm'" "string_agg(v, ',' ORDER BY v)" last)" "true|B|B"
else
	check_unrunnable "a filtered read finds a row inserted after a collation change in the same transaction" \
		MISSING_DEPENDENCY "this server has no ICU collation und-x-icu"
fi

# --- a composite type that changes under its columns (#2631) ------------------
#
# ALTER TYPE ... ADD or DROP ATTRIBUTE rewrites no table, but it changes how
# PostgreSQL hashes and orders the records already stored. Bloom filters, zone
# maps, the sorted mark and sketches were made with the type as it was, and the
# scan trusted them: rows were missed without an error.
#
# Every z from 0 to 5999 is in one row of at_kc, and a runs the other way. So
# each count below is known from the data, and heap must agree with it.
psql_run "DROP TABLE IF EXISTS at_kc, at_kh, at_ks, at_kk, at_kd, at_oc, at_oh, at_o CASCADE;
	DROP TYPE IF EXISTS at_ct, at_ca, at_ck CASCADE;
	SET pgcolumnar.stripe_row_limit = 1000;
	SET pgcolumnar.chunk_group_row_limit = 1000;
	CREATE TYPE at_ct AS (a int, z int);
	CREATE DOMAIN at_cd AS at_ct;
	CREATE TYPE at_cn AS (i at_ct, j int);
	CREATE TYPE at_cr AS RANGE (subtype = at_ct);
	CREATE TYPE at_ca AS (a int, b text);
	CREATE TYPE at_ck AS (a int, b text);
	CREATE TABLE at_o (a int, b text);
	CREATE TABLE at_kh (id int, c at_ct, d at_cd, n at_cn, l at_ct[], r at_cr, m at_cr_multirange, e at_ca, o at_o, p int[]);
	CREATE TABLE at_kc (LIKE at_kh) USING pgcolumnar;
	INSERT INTO at_kh SELECT g, v, v, ROW(v, 0)::at_cn, ARRAY[v], at_cr(v, NULL), at_cr_multirange(at_cr(v, NULL)),
			ROW(g, 'b' || g)::at_ca, ROW(g, 'b' || g)::at_o, ARRAY[g]
		FROM (SELECT g, ROW(-g, (g * 7919) % 6000)::at_ct AS v FROM generate_series(1, 6000) g) s;
	INSERT INTO at_kc SELECT * FROM at_kh;
	CREATE TABLE at_ks (c at_ct) USING pgcolumnar;
	INSERT INTO at_ks SELECT c FROM at_kh;
	CREATE TABLE at_kk (c at_ck) USING pgcolumnar;" >/dev/null 2>&1
psql_run "SELECT pgcolumnar.vacuum_sorted('at_ks', 'c');" >/dev/null 2>&1
psql_run "SELECT pgcolumnar.set_options('at_kk', sketch_columns => '{c}');" >/dev/null 2>&1
psql_run "INSERT INTO at_kk SELECT ROW(g % 500, 'x')::at_ck FROM generate_series(1, 3000) g;" >/dev/null 2>&1
psql_run "ALTER TYPE at_ct DROP ATTRIBUTE a CASCADE;" >/dev/null 2>&1
psql_run "ALTER TYPE at_ca ADD ATTRIBUTE n int;" >/dev/null 2>&1
psql_run "ALTER TYPE at_ck ADD ATTRIBUTE n int;" >/dev/null 2>&1
psql_run "ALTER TABLE at_o ADD COLUMN n int;" >/dev/null 2>&1
psql_run "INSERT INTO at_kk SELECT ROW(g % 500, 'x', NULL)::at_ck FROM generate_series(1, 3000) g;
	CREATE TABLE at_kd AS SELECT ROW(g)::at_ct AS c, g AS x FROM generate_series(1, 14) g;
	CREATE FUNCTION at_boom(int) RETURNS at_ct LANGUAGE plpgsql STABLE AS
		'BEGIN RAISE EXCEPTION ''at_boom was called''; END';
	ANALYZE at_kc; ANALYZE at_kh; ANALYZE at_ks; ANALYZE at_kd;" >/dev/null 2>&1

# both SQL -> "<columnar>|<heap>": TBL stands for the table
both() {
	echo "$(q "${1//TBL/at_kc}" | tail -1)|$(q "${1//TBL/at_kh}" | tail -1)"
}

check "an equality search finds its row after an attribute is added to a composite type" \
	"$(both "SELECT count(*) FROM TBL WHERE e = ROW(5, 'b5', NULL)::at_ca;")" "1|1"
check "an equality search finds its row after a column is added to the table whose row type it is" \
	"$(both "SELECT count(*) FROM TBL WHERE o = ROW(5, 'b5', NULL)::at_o;")" "1|1"
check "a range search finds its rows after an attribute is dropped from a composite type" \
	"$(both "SELECT count(*) FROM TBL WHERE c < ROW(10)::at_ct;")" "10|10"
check "a DELETE finds its row after an attribute is added to a composite type" \
	"$(both "BEGIN; DELETE FROM TBL WHERE e = ROW(7, 'b7', NULL)::at_ca; SELECT count(*) FROM TBL;")" "5999|5999"
check "a domain over a changed composite type finds its row" \
	"$(both "SELECT count(*) FROM TBL WHERE d = ROW(10)::at_ct;")" "1|1"
check "a composite that contains a changed composite type finds its row" \
	"$(both "SELECT count(*) FROM TBL WHERE n = ROW(ROW(10)::at_ct, 0)::at_cn;")" "1|1"
check "an array of a changed composite type finds its row" \
	"$(both "SELECT count(*) FROM TBL WHERE l = ARRAY[ROW(10)::at_ct];")" "1|1"
check "a range over a changed composite type finds its rows" \
	"$(both "SELECT count(*) FROM TBL WHERE r @> ROW(10)::at_ct;")" "11|11"
check "a multirange over a changed composite type finds its row" \
	"$(both "SELECT count(*) FROM TBL WHERE m = at_cr_multirange(at_cr(ROW(10)::at_ct, NULL));")" "1|1"
check "an = ANY list finds its rows after an attribute is dropped from a composite type" \
	"$(both "SELECT count(*) FROM TBL WHERE c = ANY (ARRAY[ROW(5), ROW(7)]);")" "2|2"
check "min and max are right after an attribute is dropped from a composite type" \
	"$(both "SELECT min(l)::text || max(l)::text FROM TBL;")" "{(0)}{(5999)}|{(0)}{(5999)}"
check "ORDER BY on a table sorted before an attribute was dropped gives the first rows" \
	"$(q "SELECT string_agg(s.c::text, '') FROM (SELECT c FROM at_ks ORDER BY at_ks.c LIMIT 3) s;" | tail -1)" "(0)(1)(2)"
check "approx_count_distinct does not count a value twice after an attribute is added to its type" \
	"$(q "SELECT pgcolumnar.approx_count_distinct(c) BETWEEN 450 AND 550 FROM at_kk;" | tail -1)" "t"
check "a join finds its rows after an attribute is dropped from a composite type" \
	"$(both "SELECT count(*) FROM TBL JOIN at_kd USING (c) WHERE at_kd.x < 15;")" "14|14"
check "column_extent gives no bound for a composite column, and still gives one for an integer" \
	"$(q "SELECT (SELECT count(*) FROM pgcolumnar.column_extent('at_kc', 'c')) || '|' ||
		(SELECT minimum || '-' || maximum FROM pgcolumnar.column_extent('at_kc', 'id'));" | tail -1)" "0|1-6000"
check "a filter that raises an error is not run early when no row reaches it" \
	"$(both "SET plan_cache_mode = force_generic_plan; PREPARE p (int) AS SELECT count(*) FROM TBL WHERE id < 0 AND c = at_boom(\$1); EXECUTE p (1);")" "0|0"
check "a filter on an array without a composite is still pushed down" \
	"$(q "EXPLAIN (COSTS OFF) SELECT id FROM at_kc WHERE p = ARRAY[5];" | grep -c 'Pushed-Down Filters: 1')" "1"

# --- the crash, deliberately last ---------------------------------------------
#
# The stored bytes are varlena, the new type is fixed width, and against the
# unfixed build the USING expression dereferences an integer read out of the
# value stream as a text pointer. It runs last because it takes the whole
# cluster down with it: every check after it in the file reports empty results
# and fails for a reason that has nothing to do with what it tests, which makes
# a run against a broken build unreadable. Ordering it here keeps the controls
# above meaningful.
conv "text to int (the crash)"  text     "g::text"                    "int USING v::int"

# The same stale write state, when the type change crosses from by-reference to
# by-value: the new int8 Datum was encoded under the old text descriptor and
# dereferenced as a pointer, and the backend died with SIGSEGV (#2067). After the
# other crash for the same reason: it takes the cluster down.
psql_run "DROP TABLE IF EXISTS at_s;
	CREATE TABLE at_s (id int, v text) USING pgcolumnar;" >/dev/null 2>&1
psql_run "BEGIN;
	INSERT INTO at_s VALUES (1, '5');
	ALTER TABLE at_s ALTER COLUMN v TYPE int8 USING v::int8;
	INSERT INTO at_s VALUES (2, 7);
	COMMIT;" >/dev/null 2>&1
check "a by-value row inserted after text becomes int8 in the same transaction is kept" \
	"$(q "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM at_s;" | tail -1)" "1:5,2:7"

pgc_summary
