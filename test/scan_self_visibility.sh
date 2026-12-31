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

SET="SET pgcolumnar.stripe_row_limit = 1000; SET statement_timeout = '120s';"
answer() {	# answer SQL -> the last line psql prints, or its ERROR line if the query failed
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-v ON_ERROR_STOP=1 -qAt -c "$1" 2>&1)" || { grep -m1 ERROR <<<"$out"; return; }
	tail -1 <<<"$out"
}
sqlstate_of() {	# sqlstate_of SQL -> "ok", or the SQLSTATE of the first error
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate -c "$1" 2>&1)
	case "$out" in
		*ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\).*/\1/p' <<<"$out" | head -1 ;;
		*) echo ok ;;
	esac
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

# ---- another table's later write -------------------------------------------------------
#
# Row numbers are per storage, so two tables share them. A cursor on one table
# must not lose rows to a later write into another: under a whole-group skip that
# ignored the storage, a cursor on 3000 rows read 1000.
for cs in on off; do
	CS="SET pgcolumnar.enable_custom_scan = $cs; SET max_parallel_workers_per_gather = 0;"
	fresh 3000
	psql_run "$SET DROP TABLE IF EXISTS ssv_other; CREATE TABLE ssv_other (id int, v int) USING pgcolumnar;"
	check "a cursor on one table does not lose rows to another table's later INSERT, as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS DECLARE k CURSOR FOR SELECT count(*) || '|' || sum(v) FROM %t;
		         INSERT INTO ssv_other SELECT g, g FROM generate_series(1, 2500) g; FETCH ALL FROM k; ROLLBACK;")" "same"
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
	# 200 calls per statement already create 200 mixed groups before and after the
	# cursor while staying well clear of statement_timeout under CI load (#2581).
	check "a cursor between two INSERTs whose function also writes the table reads as heap does (custom scan $cs)" \
		"$(same "BEGIN; $CS INSERT INTO %t SELECT 10000 + g, side_ins('%t', g) FROM generate_series(1, 200) g;
		         DECLARE k CURSOR FOR SELECT count(*) || ':' || sum(v) FROM %t;
		         INSERT INTO %t SELECT 20000 + g, side_ins('%t', g) FROM generate_series(1, 200) g;
		         FETCH ALL FROM k; ROLLBACK;")" "same"
done

# The first rows of such a group are visible to a cursor that the function itself
# opens, and later ones are not. A count from the group's metadata must look at
# every command that wrote into the group: looking at the first one only answered
# 40 for heap's 24 (jdatcmd, review of #2713).
psql_run "CREATE OR REPLACE FUNCTION open_then_ins(t regclass, g int) RETURNS int VOLATILE LANGUAGE plpgsql AS \$\$
          DECLARE k refcursor := 'kk'; BEGIN
          IF g = 5 THEN OPEN k FOR EXECUTE format('SELECT count(*) || '':'' || min(v) || '':'' || max(v) FROM %s', t); END IF;
          EXECUTE format('INSERT INTO %s VALUES (%s, %s)', t, -g, -g); RETURN g; END \$\$;"
fresh 0
check "a cursor that a function opens while an INSERT writes, before the function's own INSERTs, counts the rows it sees only, as heap does" \
	"$(same "BEGIN; SET pgcolumnar.enable_custom_scan = on; SET max_parallel_workers_per_gather = 0;
	         INSERT INTO %t SELECT g, open_then_ins('%t', g) FROM generate_series(1, 20) g;
	         FETCH ALL FROM kk; ROLLBACK;")" "same"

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
# The DELETE takes 2500 rows, two and a half stripes; the INSERT 1500, which
# flushes a full 1000-row stripe mid-statement. Both sample sum_rng across the
# write rather than calling it on every row (#2581).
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
# Sample sum_rng across the write rather than on every single row (#2581):
# DELETE still removes 2500 rows (2.5 stripes) and probes every 50 rows;
# INSERT still writes 1500 rows, probes at row 1, flushes a full 1000-row
# stripe mid-statement, and probes every 50 rows afterwards.
check "a STABLE function's query through a projection scan inside a DELETE of 2500 rows does not see the DELETE, as heap does" \
	"$(same "BEGIN; $PJ WITH d AS (DELETE FROM %t WHERE id <= 2500 RETURNING CASE WHEN id % 50 = 0 THEN sum_rng('%t') END AS n)
	         SELECT count(DISTINCT n) || '|' || min(n) || '|' || max(n) FROM d WHERE n IS NOT NULL; ROLLBACK;")" "same"
check "a STABLE function's query through a projection scan inside an INSERT of 1500 rows does not see the INSERT, as heap does" \
	"$(same "BEGIN; $PJ WITH i AS (INSERT INTO %t SELECT g, g, g % 500 FROM generate_series(50001, 51500) g RETURNING CASE WHEN id = 50001 OR (id >= 51050 AND id % 50 = 0) THEN sum_rng('%t') END AS n)
	         SELECT count(DISTINCT n) || '|' || min(n) || '|' || max(n) FROM i WHERE n IS NOT NULL; ROLLBACK;")" "same"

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

# ---- the cost of a writing statement whose function scans the table ----------------
#
# Each call of the function starts a scan, which flushes the statement's buffered
# rows into a new small group first. A scan reads every group, so without skipping
# the groups a later command wrote whole, the k-th call read k-1 such groups, and
# the statement was quadratic in its own writes (OffgridwithJD, review of #2309).
# Measured as the table's buffer fetches inside the transaction, against 300 plain
# scans of the same table: about 2.4x with the custom scan on and 1.1x with it
# off; without the skips about 32x and 4.7x.
psql_run "CREATE OR REPLACE FUNCTION ct_sum(t regclass) RETURNS text STABLE LANGUAGE plpgsql AS \$\$
          DECLARE n text; BEGIN EXECUTE format('SELECT count(*) || '':'' || sum(v) FROM %s', t) INTO n; RETURN n; END \$\$;"
for pair in "on:8" "off:2"; do
	cs=${pair%%:*}; bound=${pair#*:}
	psql_run "$SET DROP TABLE IF EXISTS ct CASCADE; CREATE TABLE ct (id int, v int) USING pgcolumnar;
	          INSERT INTO ct SELECT g, g FROM generate_series(1, 40000) g; ANALYZE ct;"
	got="$(q "$SET SET pgcolumnar.enable_custom_scan = $cs; SET max_parallel_workers_per_gather = 0;
	          BEGIN;
	          CREATE TEMP TABLE ctb (k text, b bigint) ON COMMIT DROP;
	          INSERT INTO ctb VALUES ('b0', pg_stat_get_xact_blocks_fetched('ct'::regclass));
	          SELECT count(*) || ':' || sum(v) FROM ct;
	          INSERT INTO ctb VALUES ('b1', pg_stat_get_xact_blocks_fetched('ct'::regclass));
	          WITH u AS (UPDATE ct SET v = v + 1 WHERE id <= 300 RETURNING ct_sum('ct') AS x) SELECT count(DISTINCT x) FROM u;
	          INSERT INTO ctb VALUES ('b2', pg_stat_get_xact_blocks_fetched('ct'::regclass));
	          SELECT CASE WHEN (b2 - b1) <= $bound * 300 * (b1 - b0) THEN 'within'
	                      ELSE round((b2 - b1)::numeric / (300 * (b1 - b0)), 2) || 'x' END
	          FROM (SELECT max(b) FILTER (WHERE k = 'b0') b0, max(b) FILTER (WHERE k = 'b1') b1,
	                       max(b) FILTER (WHERE k = 'b2') b2 FROM ctb) s;
	          ROLLBACK;" | grep -E '^(within|[0-9.]+x)$' | tail -1)"
	check "an UPDATE of 300 rows whose function scans the table fetches at most ${bound}x the buffers of 300 plain scans (custom scan $cs)" \
		"$got" "within"
done

# The projection scan's base liveness cache is built once per call. Without
# skipping the groups the statement wrote whole, each call read the delete marks
# of every one of them: about 10.6x the delete_vector index scans of 300 plain
# projection queries, against about 3.4x with the skip.
psql_run "$SET DROP TABLE IF EXISTS lc CASCADE; CREATE TABLE lc (id int, v int, c int) USING pgcolumnar;
          INSERT INTO lc SELECT g, g, g % 500 FROM generate_series(1, 10000) g;"
psql_run "SELECT pgcolumnar.add_projection('lc', 'p', ARRAY['v', 'c'], ARRAY['c']);"
psql_run "ANALYZE lc;"
got="$(q "$SET SET pgcolumnar.enable_custom_scan = on; SET max_parallel_workers_per_gather = 0;
          BEGIN;
          CREATE TEMP TABLE lcb (k text, s bigint) ON COMMIT DROP;
          INSERT INTO lcb VALUES ('s0', pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass));
          SELECT sum_rng('lc');
          INSERT INTO lcb VALUES ('s1', pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass));
          WITH i AS (INSERT INTO lc SELECT g, g, g % 500 FROM generate_series(50001, 50300) g RETURNING sum_rng('lc') AS n)
            SELECT count(DISTINCT n) FROM i;
          INSERT INTO lcb VALUES ('s2', pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass));
          SELECT CASE WHEN (s2 - s1) <= 6 * 300 * (s1 - s0) THEN 'within'
                      ELSE round((s2 - s1)::numeric / (300 * (s1 - s0)), 2) || 'x' END
          FROM (SELECT max(s) FILTER (WHERE k = 's0') s0, max(s) FILTER (WHERE k = 's1') s1,
                       max(s) FILTER (WHERE k = 's2') s2 FROM lcb) x;
          ROLLBACK;" | grep -E '^(within|[0-9.]+x)$' | tail -1)"
check "an INSERT of 300 rows whose function reads a projection reads at most 6x the delete marks of 300 plain projection queries" \
	"$got" "within"

# ---- an index rebuilt inside a rewriting command ------------------------------------
#
# ALTER COLUMN ... TYPE and SET ACCESS METHOD write the table anew and rebuild its
# indexes in the same command. The rows that command wrote are hidden from its own
# snapshot, but the index build must still index them: it indexes every row not
# dead to every transaction. A reader that skipped those groups unread left every
# index empty, and a unique index stopped refusing duplicates (OffgridwithJD,
# review of #2309).
RW="SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
    SET pgcolumnar.enable_index_fetch_penalty = off;"
psql_run "$SET DROP TABLE IF EXISTS rw CASCADE; CREATE TABLE rw (id int, v int) USING pgcolumnar;
          INSERT INTO rw SELECT g, g FROM generate_series(1, 20000) g; CREATE INDEX rw_id ON rw (id);"
psql_run "$SET ALTER TABLE rw ALTER COLUMN v TYPE bigint;"
check "after ALTER COLUMN ... TYPE, an index scan finds every row" \
	"$(q "$RW SELECT count(*) FROM rw WHERE id > 0;" | tail -1)" "20000"
psql_run "$SET DROP TABLE IF EXISTS rh CASCADE; CREATE TABLE rh (id int, v int);
          INSERT INTO rh SELECT g, g FROM generate_series(1, 20000) g; CREATE INDEX rh_id ON rh (id);"
psql_run "$SET ALTER TABLE rh SET ACCESS METHOD pgcolumnar;"
check "after SET ACCESS METHOD pgcolumnar, an index scan finds every row" \
	"$(q "$RW SELECT count(*) FROM rh WHERE id > 0;" | tail -1)" "20000"
psql_run "$SET DROP TABLE IF EXISTS ru CASCADE; CREATE TABLE ru (id int, v int) USING pgcolumnar;
          INSERT INTO ru SELECT g, g FROM generate_series(1, 20000) g; CREATE UNIQUE INDEX ru_id ON ru (id);"
psql_run "$SET ALTER TABLE ru ALTER COLUMN v TYPE bigint;"
check "after ALTER COLUMN ... TYPE, a unique index still refuses a duplicate key (23505)" \
	"$(sqlstate_of "INSERT INTO ru VALUES (5, 5);")" "23505"

# A unique constraint added in the same ALTER TABLE as the rewrite checks the rows
# that rewrite wrote. Heap refuses the duplicates; marking those rows "recently
# dead" in the build's reader let the constraint pass over 100 distinct values in
# 5000 rows.
psql_run "$SET DROP TABLE IF EXISTS rd CASCADE; CREATE TABLE rd (id int, v int) USING pgcolumnar;
          INSERT INTO rd SELECT g, g % 100 FROM generate_series(1, 5000) g;"
check "a UNIQUE constraint added with ALTER COLUMN ... TYPE refuses the duplicate values the rewrite wrote (23505)" \
	"$(sqlstate_of "ALTER TABLE rd ALTER COLUMN v TYPE bigint, ADD CONSTRAINT rd_u UNIQUE (v);")" "23505"

pgc_summary
