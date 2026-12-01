#!/usr/bin/env bash
#
# pgColumnar: a sequential scan does not see its own command's writes, or a
# later command's (#2267, #2247 part B).
#
# A cursor's scan runs under the snapshot taken when it was declared, and a
# query inside a writing statement runs under that statement's snapshot. Neither
# may see rows or delete marks a command at or after its snapshot's command id
# wrote. Heap never does. #2247 taught the fetch paths to ask its registry of
# writer command ids; the sequential paths -- the table AM scan, the custom scan
# and the vector aggregate -- still read every flushed row and delete mark. On
# main a cursor declared before a DELETE returned the rows the DELETE removed
# (900 of 1000), and a STABLE function's query inside an UPDATE saw the UPDATE's
# own delete marks (2572,2571,... against heap's 2572 x5).
#
# Every answer is compared with the same statements on a heap copy. Shapes 2 and
# 3 of #2267 (a writable CTE's outer query; a nested loop rescanning a table the
# same statement flushes) already answer as heap does on main; they are kept as
# regression arms.
#
# Usage:  test/scan_self_visibility.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

SET="SET pgcolumnar.stripe_row_limit = 1000; SET statement_timeout = '60s';"
answer() {	# answer SQL -> the last line psql prints, or its ERROR line if the query failed
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-v ON_ERROR_STOP=1 -qAt -c "$1" 2>&1)" || { grep -m1 ERROR <<<"$out"; return; }
	tail -1 <<<"$out"
}
same() {	# same SQL -> "same" when both tables answer alike, else both answers.
	# Two identical errors are not "same": a statement that fails on both tables
	# compares nothing.
	local c h
	c="$(answer "$SET ${1//%t/ssv_pgcolumnar}")"; h="$(answer "$SET ${1//%t/ssv_heap}")"
	if [ "$c" = "$h" ] && [[ "$c" != *ERROR* ]]; then echo same; else echo "columnar=$c heap=$h"; fi
}
fresh() {	# fresh N: both tables made again, (id, v) holding v = id for 1..N
	local am
	for am in pgcolumnar heap; do
		psql_run "$SET DROP TABLE IF EXISTS ssv_$am CASCADE; CREATE TABLE ssv_$am (id int, v int) USING $am;
		          INSERT INTO ssv_$am SELECT g, g FROM generate_series(1, $1) g; ANALYZE ssv_$am;"
	done
}
plan_of() {	# plan_of SETTINGS SQL -> the columnar plan, one line
	q "$1 EXPLAIN (COSTS OFF) ${2//%t/ssv_pgcolumnar};" | tr '\n' ' '
}

# ---- shape 1: a cursor declared before a write, fetched after ------------------

psql_run "CREATE OR REPLACE FUNCTION rows_of(c refcursor) RETURNS text LANGUAGE plpgsql AS \$\$
          DECLARE r record; acc text := ''; BEGIN LOOP FETCH c INTO r; EXIT WHEN NOT FOUND;
          acc := acc || r.id || ':' || r.v || ','; END LOOP; RETURN md5(acc) || '/' || length(acc); END \$\$;"

for cs in on off; do
	CS="SET pgcolumnar.enable_custom_scan = $cs; SET max_parallel_workers_per_gather = 0;"
	fresh 3000
	case $cs in
	on) want_node="Custom Scan (PgColumnarScan)" ;;
	off) want_node="Seq Scan on ssv_pgcolumnar" ;;
	esac
	check "premise: with the custom scan $cs, the cursor's row query plans $want_node" \
		"$(plan_of "$CS" "SELECT id, v FROM %t" | grep -c "$want_node")" "1"
	check "a cursor declared before a DELETE reads the rows as they were at DECLARE, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t;
		         DELETE FROM %t WHERE id <= 100; FETCH ALL FROM k; ROLLBACK;")" "same"
	check "a cursor declared before an INSERT does not read the inserted rows, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t;
		         INSERT INTO %t SELECT g, g FROM generate_series(5001, 7500) g; FETCH ALL FROM k; ROLLBACK;")" "same"
	check "a cursor declared before an UPDATE reads the old versions only, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t;
		         UPDATE %t SET v = v + 1000000 WHERE id % 3 = 0; FETCH ALL FROM k; ROLLBACK;")" "same"
	check "a cursor of rows declared before a DELETE returns the deleted rows too, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS DECLARE k CURSOR FOR SELECT id, v FROM %t ORDER BY id;
		         DELETE FROM %t WHERE id % 10 = 0; SELECT rows_of('k'); ROLLBACK;")" "same"
	check "a cursor declared between two INSERTs reads the first and not the second, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS INSERT INTO %t SELECT g, g FROM generate_series(10001, 12500) g;
		         DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t;
		         INSERT INTO %t SELECT g, g FROM generate_series(20001, 22500) g; FETCH ALL FROM k; ROLLBACK;")" "same"
	check "control: a cursor declared before a DELETE rolled back to a savepoint reads every row, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t;
		         SAVEPOINT s; DELETE FROM %t WHERE id <= 100; ROLLBACK TO s; FETCH ALL FROM k; ROLLBACK;")" "same"
done

# ---- a row group that holds rows of two commands -----------------------------------
#
# A VOLATILE function that writes the table runs its INSERT as a nested statement;
# its end flushes the outer statement's buffered rows with its own, so one group
# holds rows of a command the cursor sees and of one it does not. The whole-group
# skip cannot answer for it; the mask's per-row hiding must.
psql_run "CREATE OR REPLACE FUNCTION side_ins(t regclass, g int) RETURNS bigint VOLATILE LANGUAGE plpgsql AS \$\$
          DECLARE n bigint; BEGIN EXECUTE format('INSERT INTO %s VALUES (%s, 0)', t, -g);
          EXECUTE format('SELECT count(*) FROM %s', t) INTO n; RETURN n; END \$\$;"
for cs in on off; do
	CS="SET pgcolumnar.enable_custom_scan = $cs; SET max_parallel_workers_per_gather = 0;"
	fresh 3000
	check "a cursor between two INSERTs whose function also writes the table reads as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS INSERT INTO %t SELECT 10000 + g, side_ins('%t', g) FROM generate_series(1, 1500) g;
		         DECLARE k CURSOR FOR SELECT count(*) || ':' || sum(v) FROM %t;
		         INSERT INTO %t SELECT 20000 + g, side_ins('%t', g) FROM generate_series(1, 1500) g;
		         FETCH ALL FROM k; ROLLBACK;")" "same"
done

# ---- shape 1 through a projection scan -------------------------------------------
#
# A projection scan reads the projection's storage and asks the base table's
# liveness, built once per scan, whether each row is still live. A cursor's scan
# builds it at DECLARE, before the write, so these answer as heap does on main
# too: they are regression arms.
fresh_proj() {
	local am
	for am in pgcolumnar heap; do
		psql_run "$SET DROP TABLE IF EXISTS ssv_$am CASCADE; CREATE TABLE ssv_$am (id int, v int, c int) USING $am;
		          INSERT INTO ssv_$am SELECT g, g, g % 500 FROM generate_series(1, 3000) g;"
	done
	psql_run "SELECT pgcolumnar.add_projection('ssv_pgcolumnar', 'p', ARRAY['v', 'c'], ARRAY['c']);"
	psql_run "ANALYZE ssv_pgcolumnar; ANALYZE ssv_heap;"
}
fresh_proj
PJ="SET pgcolumnar.enable_custom_scan = on; SET max_parallel_workers_per_gather = 0;"
check "premise: the cursor's range query plans the projection p" \
	"$(plan_of "$PJ" "SELECT count(*) FROM %t WHERE c BETWEEN 100 AND 200" | grep -c 'Columnar Projection: p')" "1"
check "a cursor through a projection scan declared before a DELETE reads the rows as they were at DECLARE, as heap does" \
	"$(same "BEGIN; $PJ DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t WHERE c BETWEEN 100 AND 200;
	         DELETE FROM %t WHERE id <= 600; FETCH ALL FROM k; ROLLBACK;")" "same"
check "a cursor through a projection scan declared before an INSERT does not read the inserted rows, as heap does" \
	"$(same "BEGIN; $PJ DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t WHERE c BETWEEN 100 AND 200;
	         INSERT INTO %t SELECT g, g, g % 500 FROM generate_series(5001, 7000) g; FETCH ALL FROM k; ROLLBACK;")" "same"

# ---- a STABLE function's query through a projection, inside a long write -------
#
# OffgridwithJD, review of #2309: a write of more than one stripe flushes groups
# mid-statement, so a projection scan the statement's function starts afterwards
# reads them, through the projection's storage and the base table's liveness.
# 2500 rows are two and a half stripes.
for am in pgcolumnar heap; do
	psql_run "$SET DROP TABLE IF EXISTS ssv_$am CASCADE; CREATE TABLE ssv_$am (id int, v int, c int) USING $am;
	          INSERT INTO ssv_$am SELECT g, g, g % 500 FROM generate_series(1, 10000) g;"
done
psql_run "SELECT pgcolumnar.add_projection('ssv_pgcolumnar', 'p', ARRAY['v', 'c'], ARRAY['c']);"
psql_run "ANALYZE ssv_pgcolumnar; ANALYZE ssv_heap;"
psql_run "CREATE OR REPLACE FUNCTION sum_rng(t regclass) RETURNS text STABLE LANGUAGE plpgsql AS \$\$
          DECLARE n text; BEGIN EXECUTE format('SELECT count(*) || '':'' || sum(v) FROM %s WHERE c BETWEEN 100 AND 200', t)
          INTO n; RETURN n; END \$\$;"
PJ="SET pgcolumnar.enable_custom_scan = on; SET max_parallel_workers_per_gather = 0;"
check "premise: the function's range query plans the projection p" \
	"$(plan_of "$PJ" "SELECT count(*) || ':' || sum(v) FROM %t WHERE c BETWEEN 100 AND 200" | grep -c 'Columnar Projection: p')" "1"
check "a STABLE function's query through a projection scan inside a DELETE of 2500 rows does not see the DELETE, as heap does" \
	"$(same "BEGIN; $PJ WITH d AS (DELETE FROM %t WHERE id <= 2500 RETURNING sum_rng('%t') AS n)
	         SELECT count(DISTINCT n) || '|' || min(n) || '|' || max(n) FROM d; ROLLBACK;")" "same"
check "a STABLE function's query through a projection scan inside an INSERT of 2500 rows does not see the INSERT, as heap does" \
	"$(same "BEGIN; $PJ WITH i AS (INSERT INTO %t SELECT g, g, g % 500 FROM generate_series(50001, 52500) g RETURNING sum_rng('%t') AS n)
	         SELECT count(DISTINCT n) || '|' || min(n) || '|' || max(n) FROM i; ROLLBACK;")" "same"

# ---- shape 4: a STABLE function's sequential query inside a writing statement ---

psql_run "CREATE OR REPLACE FUNCTION cnt_seq(t regclass) RETURNS bigint STABLE LANGUAGE plpgsql AS \$\$
          DECLARE n bigint; BEGIN EXECUTE format('SELECT count(*) FROM %s WHERE v %% 7 <> 3', t) INTO n; RETURN n; END \$\$;"
for setting in serially "in parallel"; do
	case "$setting" in
	serially) S="SET max_parallel_workers_per_gather = 0;" ;;
	*) S="SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0;
	      SET min_parallel_table_scan_size = 0;" ;;
	esac
	for cs in on off; do
		CS="SET pgcolumnar.enable_custom_scan = $cs; $S"
		fresh 40000
		check "a STABLE function's sequential query inside an UPDATE does not see the UPDATE, as heap does (custom scan $cs, $setting)" \
			"$(same "BEGIN; $CS UPDATE %t SET v = cnt_seq('%t') WHERE id <= 5;
			         SELECT string_agg(v::text, ',' ORDER BY id) FROM %t WHERE id <= 5; ROLLBACK;")" "same"
		check "a STABLE function's sequential query inside a DELETE in a WITH clause does not see the DELETE, as heap does (custom scan $cs, $setting)" \
			"$(same "BEGIN; $CS WITH d AS (DELETE FROM %t WHERE id <= 5 RETURNING cnt_seq('%t') AS n)
			         SELECT count(*) || '|' || min(n) || '|' || max(n) FROM d; ROLLBACK;")" "same"
	done
done
fresh 40000
check "premise: in parallel, the function's query plans a Parallel Seq Scan with the custom scan off" \
	"$(plan_of "SET pgcolumnar.enable_custom_scan = off; SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0;
	            SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0;" \
	           "SELECT count(*) FROM %t WHERE v % 7 <> 3" | grep -c 'Parallel Seq Scan')" "1"

# ---- shapes 2 and 3: regression arms, as heap on main too -----------------------

fresh 30000
for cs in on off; do
	CS="SET pgcolumnar.enable_custom_scan = $cs; SET max_parallel_workers_per_gather = 0;"
	check "a writable CTE's DELETE across groups is not seen by the outer query, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS WITH d AS (DELETE FROM %t WHERE id % 2 = 0 RETURNING 1)
		         SELECT (SELECT count(*) FROM d) || '|' || count(*) || '|' || sum(v) FROM %t; ROLLBACK;")" "same"
	check "a writable CTE's UPDATE across groups is not seen by the outer query, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS WITH u AS (UPDATE %t SET v = v + 10000000 WHERE id % 2 = 1 RETURNING 1)
		         SELECT (SELECT count(*) FROM u) || '|' || count(*) || '|' || max(v) FROM %t; ROLLBACK;")" "same"
done
# The form #2064 reported: the outer query reads the table in a scalar subquery.
# Unlike the two arms above, it is wrong on main (750 rows of 1000 after deleting
# 250 in the CTE).
fresh 1000
for cs in on off; do
	CS="SET pgcolumnar.enable_custom_scan = $cs; SET max_parallel_workers_per_gather = 0;"
	check "a scalar subquery of a writable CTE's outer query does not see the CTE's DELETE, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS WITH d AS (DELETE FROM %t WHERE id % 4 = 0 RETURNING 1)
		         SELECT (SELECT count(*) FROM d) || '|' || (SELECT count(*) FROM %t); ROLLBACK;")" "same"
	check "a scalar subquery of a writable CTE's outer query does not see the CTE's UPDATE, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS WITH u AS (UPDATE %t SET v = v + 1000000 WHERE id % 4 = 0 RETURNING 1)
		         SELECT (SELECT count(*) FROM u) || '|' || (SELECT count(*) || ':' || sum(v) FROM %t); ROLLBACK;")" "same"
done
for am in pgcolumnar heap; do
	psql_run "DROP TABLE IF EXISTS ssv_src_$am; CREATE TABLE ssv_src_$am (id int);
	          INSERT INTO ssv_src_$am SELECT generate_series(1, 3000); ANALYZE ssv_src_$am;"
done
fresh 3000
NL="SET pgcolumnar.enable_custom_scan = off; SET enable_hashjoin = off; SET enable_mergejoin = off;
    SET enable_material = off; SET max_parallel_workers_per_gather = 0;"
check "premise: the UPDATE's nested loop rescans the sequential scan of the table it updates" \
	"$(q "$NL EXPLAIN (COSTS OFF) UPDATE ssv_pgcolumnar SET v = ssv_pgcolumnar.v + 10000000 FROM ssv_src_pgcolumnar s
	       WHERE s.id = ssv_pgcolumnar.id;" | tr '\n' ' ' | grep -c 'Nested Loop.*Seq Scan on ssv_src_pgcolumnar.*Seq Scan on ssv_pgcolumnar')" "1"
check "a nested loop rescanning a table the same UPDATE flushes groups into updates each row once, as heap does" \
	"$(same "BEGIN; $NL UPDATE %t SET v = %t.v + 10000000 FROM ssv_src_heap s WHERE s.id = %t.id;
	         SELECT count(*) FILTER (WHERE v > 20000000) || '|' || min(v) || '|' || max(v) || '|' || count(*) FROM %t; ROLLBACK;")" "same"

pgc_summary
