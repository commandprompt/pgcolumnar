#!/usr/bin/env bash
#
# A statement does not see the rows it writes, even after it has flushed some of
# them into row groups part-way through (#1341). A scan reads its row-group list
# once, when it starts; groups the same statement flushes later are not in it. A
# reader that picked them up would make INSERT INTO t SELECT FROM t feed on its own
# output and UPDATE t reach a row twice -- the Halloween problem.
#
# Each shape runs on a columnar table and on heap, and heap is the answer. The
# columnar table writes row groups of 1000 rows, so every statement below crosses
# several flushes. Every statement runs under a statement_timeout: a scan that fed
# on its own output would otherwise never end.
#
# Usage:  test/statement_self_visibility.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

SET="SET pgcolumnar.stripe_row_limit = 1000; SET statement_timeout = '60s';"
groups() {	# groups TABLE -> how many row groups the table has
	q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$1')"
}
run() {	# run SQL: on both tables, with %t standing for the table; -> ok or the errors
	# Both tables, always: stopping at a columnar error would leave heap unchanged
	# too, and the "as heap does" arms after it would compare two untouched tables.
	local am out t errs=""
	for am in pgcolumnar heap; do
		t="sv_$am"
		out="$(psql_run "$SET ${1//%t/$t}" 2>&1)" || errs="$errs$am: $(grep -m1 ERROR <<<"$out") "
	done
	echo "${errs:-ok}"
}
answer() {	# answer SQL -> the last line psql prints, or its ERROR line if the query failed
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-v ON_ERROR_STOP=1 -qAt -c "$1" 2>&1)" || { grep -m1 ERROR <<<"$out"; return; }
	tail -1 <<<"$out"
}
same() {	# same SQL -> "same" when both tables answer alike, else both answers
	local c h
	c="$(answer "$SET ${1//%t/sv_pgcolumnar}")"; h="$(answer "$SET ${1//%t/sv_heap}")"
	[ "$c" = "$h" ] && echo same || echo "columnar=$c heap=$h"
}
fresh() {	# both tables made again, holding rows 1..5000. Every shape starts here,
	# so a shape that goes wrong cannot fail the ones after it (OffgridwithJD,
	# review of #1416).
	local am
	for am in pgcolumnar heap; do
		psql_run "$SET DROP TABLE IF EXISTS sv_$am; CREATE TABLE sv_$am (id int, v int) USING $am;
		          INSERT INTO sv_$am SELECT g, 0 FROM generate_series(1, 5000) g;"
	done
}

fresh
before="$(groups sv_pgcolumnar)"

# ---- INSERT INTO t SELECT FROM t ------------------------------------------------
check "INSERT INTO t SELECT FROM t runs to completion" "$(run "INSERT INTO %t SELECT id + 5000, v FROM %t;")" "ok"
after="$(groups sv_pgcolumnar)"
check "the INSERT flushed row groups while its scan was still reading" \
	"$([ "$((after - before))" -ge 2 ] && echo yes || echo "no ($before groups before, $after after)")" "yes"
check "and it read only the rows that were there when it started, as heap does" \
	"$(same "SELECT count(*) || '|' || count(DISTINCT id) || '|' || max(id) FROM %t")" "same"

# ---- UPDATE of every row --------------------------------------------------------
fresh
check "UPDATE of every row runs to completion" "$(run "UPDATE %t SET v = v + 1;")" "ok"
check "and it changed each row exactly once, as heap does" \
	"$(same "SELECT count(*) || '|' || min(v) || '|' || max(v) FROM %t")" "same"

# ---- both again, in one transaction after an earlier write ----------------------
fresh
check "in one transaction, an INSERT, an UPDATE of every row and an INSERT SELECT run to completion" \
	"$(run "BEGIN; INSERT INTO %t SELECT g, 0 FROM generate_series(20001, 23000) g;
	        UPDATE %t SET v = v + 1; INSERT INTO %t SELECT id + 100000, v FROM %t; COMMIT;")" "ok"
check "and each statement saw the earlier ones but not itself, as heap does" \
	"$(same "SELECT count(*) || '|' || count(DISTINCT id) || '|' || min(v) || '|' || max(v) || '|' || sum(v) FROM %t")" "same"

# ---- a data-modifying CTE --------------------------------------------------------
# No WHERE on the scan: every row the INSERT writes would pass it, so a scan that fed
# on its own output would meet those rows (OffgridwithJD, review of #1416).
fresh
check "an INSERT in a WITH clause reading its own table returns the rows it inserted, as heap does" \
	"$(same "WITH w AS (INSERT INTO %t SELECT id + 1000000, v FROM %t RETURNING 1)
	         SELECT count(*) FROM w")" "same"
check "and the table holds them once, as heap does" "$(same "SELECT count(*) FROM %t")" "same"

# ---- a statement reading through an index the rows it wrote (#2247) ------------
# A self-join UPDATE, DELETE or INSERT SELECT reads its own table on the inner side
# of a join, or in a subquery, while it writes. Heap's inner scan sees the table as
# it was when the statement started. A columnar index fetch used to see the
# statement's own new row versions, from the write buffer or from row groups the
# statement flushed, and to lose the old versions it had marked deleted. Heap is
# the answer. Each shape ends in ROLLBACK, so the tables stay as fresh_pk made them.
# The tables hold 40000 rows with a primary key and a covering index; the suite's
# SET writes row groups of 1000 rows, so a statement that writes more than that
# flushes part-way through.
fresh_pk() {	# both tables, (id PRIMARY KEY, pad) holding pad = id for 1..40000
	local am
	for am in pgcolumnar heap; do
		psql_run "$SET DROP TABLE IF EXISTS sv_$am CASCADE; DROP FUNCTION IF EXISTS seen_sv_$am();
		          CREATE TABLE sv_$am (id int PRIMARY KEY, pad bigint) USING $am;
		          INSERT INTO sv_$am SELECT g, g FROM generate_series(1, 40000) g;
		          CREATE UNIQUE INDEX sv_${am}_cover ON sv_$am (id) INCLUDE (pad);
		          CREATE FUNCTION seen_sv_$am() RETURNS bigint VOLATILE LANGUAGE sql
		            AS 'SELECT count(*) FROM sv_$am WHERE id > 100000';
		          DROP FUNCTION IF EXISTS sib_sv_$am();
		          CREATE FUNCTION sib_sv_$am() RETURNS trigger LANGUAGE plpgsql AS \$\$
		            BEGIN
		              INSERT INTO sv_$am VALUES (-NEW.id,
		                (SELECT count(*) FROM sv_$am WHERE id > 100000) * 1000
		                + (SELECT count(*) FROM sv_$am WHERE id < 0));
		              RETURN NEW;
		            END \$\$;"
		psql_run "VACUUM ANALYZE sv_$am;"
		# the review of #2269: u for ON CONFLICT, r with a plain index for R4 and R5
		psql_run "DROP TABLE IF EXISTS sv_${am}_u, sv_${am}_r CASCADE;
		          CREATE TABLE sv_${am}_u (id int PRIMARY KEY) USING $am;
		          CREATE TABLE sv_${am}_r (id int, pad int) USING $am;
		          INSERT INTO sv_${am}_r SELECT g, g FROM generate_series(1, 3000) g;
		          CREATE INDEX ON sv_${am}_r (id);
		          CREATE OR REPLACE FUNCTION hr_sv_${am}_r() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN
		            SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off;
		            INSERT INTO sv_${am}_r SELECT id + 3000, 0 FROM sv_${am}_r WHERE id BETWEEN 1 AND 20000; RETURN NEW; END \$\$;"
		psql_run "VACUUM ANALYZE sv_${am}_r;"
	done
	psql_run "CREATE OR REPLACE FUNCTION sv_try(q text) RETURNS text LANGUAGE plpgsql AS \$\$
	          BEGIN EXECUTE q; RETURN 'ok';
	          EXCEPTION WHEN unique_violation THEN RETURN 'unique_violation'; END \$\$;
	          CREATE OR REPLACE FUNCTION cnt_idx(t regclass) RETURNS bigint STABLE LANGUAGE plpgsql AS \$\$
	          DECLARE n bigint; BEGIN EXECUTE format('SELECT count(pad) FROM %s WHERE id BETWEEN 1 AND 30000', t) INTO n; RETURN n; END \$\$;
	          CREATE OR REPLACE FUNCTION cnt_seq(t regclass, c text) RETURNS bigint STABLE LANGUAGE plpgsql AS \$\$
	          DECLARE n bigint; BEGIN EXECUTE format('SELECT count(*) FROM %s WHERE %I %% 7 <> 3', t, c) INTO n; RETURN n; END \$\$;"
}
plan_has() {	# plan_has SQL PATTERN -> yes when the columnar plan of SQL matches PATTERN
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAt -c "$SET ${1//%t/sv_pgcolumnar}" 2>&1)"
	grep -qE "$2" <<<"$out" && echo yes || echo "no: $(tr '\n' ' ' <<<"$out" | cut -c1-300)"
}
NL="SET LOCAL enable_hashjoin = off; SET LOCAL enable_mergejoin = off;"
IDX="SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;"
CSOFF="SET LOCAL pgcolumnar.enable_custom_scan = off;"
UPD="UPDATE %t SET pad = t2.pad + 1000000 FROM %t t2 WHERE t2.id = %t.id - 1 AND %t.id <= 10;"
SHOW="SELECT string_agg(id || ':' || pad, ' ' ORDER BY id) FROM %t WHERE id <= 11;"
BIG="UPDATE %t SET pad = t2.pad + 1000000 FROM %t t2 WHERE t2.id = %t.id - 1 AND %t.id <= 3000;
     SELECT count(*) FILTER (WHERE pad <> id + 999999) || '|' || min(pad) || '|' || max(pad) FROM %t WHERE id BETWEEN 2 AND 3000;"
SUBQ="UPDATE %t SET pad = (SELECT t2.pad FROM %t t2 WHERE t2.id = %t.id - 1) + 1000000 WHERE %t.id BETWEEN 2 AND 10;"
fresh_pk
for cs in off on; do
	check "premise: the self-join UPDATE runs as a nested loop over index scans (custom scan $cs)" \
		"$(plan_has "BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = $cs; $NL $IDX EXPLAIN (COSTS OFF) $UPD ROLLBACK;" \
			'Nested Loop')" "yes"
	check "a self-join UPDATE through index scans reads each row's old value, as heap does (custom scan $cs)" \
		"$(same "BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = $cs; $NL $IDX $UPD $SHOW ROLLBACK;")" "same"
done
check "premise: the self-join UPDATE runs as a merge join" \
	"$(plan_has "BEGIN; $CSOFF SET LOCAL enable_hashjoin = off; SET LOCAL enable_nestloop = off; EXPLAIN (COSTS OFF) $UPD ROLLBACK;" \
		'Merge Join')" "yes"
check "a self-join UPDATE through a merge join reads each row's old value, as heap does" \
	"$(same "BEGIN; $CSOFF SET LOCAL enable_hashjoin = off; SET LOCAL enable_nestloop = off; $UPD $SHOW ROLLBACK;")" "same"
check "a self-join DELETE through index scans deletes the rows heap deletes" \
	"$(same "BEGIN; $CSOFF $NL $IDX DELETE FROM %t USING %t t2 WHERE t2.id = %t.id - 1 AND %t.id <= 10;
	         SELECT count(*) || '|' || string_agg(id::text, ',' ORDER BY id) FROM %t WHERE id <= 11; ROLLBACK;")" "same"
# Bounded by id < 200000, so a scan that fed on its own output stops after one more
# pass instead of running until the statement_timeout.
for limit in 150000 1000; do
	check "an INSERT SELECT from its own table through an index range scan inserts each row once, as heap does (stripe_row_limit $limit)" \
		"$(same "BEGIN; SET LOCAL statement_timeout = '20s'; SET LOCAL pgcolumnar.stripe_row_limit = $limit; $CSOFF $IDX
		         INSERT INTO %t SELECT id + 100000, pad FROM %t WHERE id > 30000 AND id < 200000;
		         SELECT count(*) || '|' || max(id) FROM %t; ROLLBACK;")" "same"
done
check "an UPDATE with a correlated subquery through an index scan reads the old value, as heap does" \
	"$(same "BEGIN; $CSOFF $IDX SET LOCAL enable_indexonlyscan = off; $SUBQ $SHOW ROLLBACK;")" "same"
check "premise: the correlated subquery runs as an index-only scan" \
	"$(plan_has "BEGIN; $CSOFF $IDX EXPLAIN (COSTS OFF) $SUBQ ROLLBACK;" 'Index Only Scan')" "yes"
check "an UPDATE with a correlated subquery through an index-only scan reads the old value, as heap does" \
	"$(same "BEGIN; $CSOFF $IDX $SUBQ $SHOW ROLLBACK;")" "same"
check "a self-join UPDATE chained across row groups reads each row's old value, as heap does" \
	"$(same "BEGIN; $CSOFF $NL $IDX UPDATE %t SET pad = t2.pad + 1000000 FROM %t t2 WHERE t2.id = %t.id - 10000 AND %t.id % 10000 = 5;
	         SELECT string_agg(id || ':' || pad, ' ' ORDER BY id) FROM %t WHERE id % 10000 = 5; ROLLBACK;")" "same"
check "a 3000-row self-join UPDATE through index scans reads each row's old value, with row groups flushed part-way, as heap does" \
	"$(same "BEGIN; $CSOFF $NL $IDX $BIG ROLLBACK;")" "same"
check "a 3000-row self-join UPDATE through index scans reads each row's old value, with every new row still buffered, as heap does" \
	"$(same "BEGIN; SET LOCAL pgcolumnar.stripe_row_limit = 150000; $CSOFF $NL $IDX $BIG ROLLBACK;")" "same"
check "after an earlier UPDATE in the same transaction, a self-join UPDATE sees that UPDATE but not its own rows, as heap does" \
	"$(same "BEGIN; $CSOFF $NL $IDX UPDATE %t SET pad = pad + 7 WHERE id <= 10; $UPD $SHOW ROLLBACK;")" "same"
check "an UPDATE that joins the same target row twice through an index changes it once, as heap does" \
	"$(same "BEGIN; $CSOFF $NL $IDX UPDATE %t SET pad = pad + 1 FROM (VALUES (1), (1), (2)) v(x) WHERE %t.id = v.x;
	         SELECT string_agg(id || ':' || pad, ' ' ORDER BY id) FROM %t WHERE id <= 3; ROLLBACK;")" "same"
check "a cursor fetched after a later UPDATE reads the old values through an index scan, as heap does" \
	"$(same "BEGIN; $CSOFF $IDX DECLARE c CURSOR FOR SELECT sum(pad) FROM %t WHERE id <= 10;
	         UPDATE %t SET pad = 0 WHERE id <= 10; FETCH ALL FROM c; ROLLBACK;")" "same"

# A function that reads the table runs a statement of its own, and that statement
# writes the outer statement's buffered rows and delete marks to the catalog. The
# outer statement's index fetches must still not see them.
check "a self-join UPDATE that calls a function reading the table still reads each row's old value, as heap does" \
	"$(same "BEGIN; $CSOFF $NL $IDX UPDATE %t SET pad = t2.pad + 1000000 + 0 * seen_%t() FROM %t t2 WHERE t2.id = %t.id - 1 AND %t.id <= 10;
	         $SHOW ROLLBACK;")" "same"

# A BEFORE ROW trigger that inserts into its own table writes under a new command
# for each outer row, so the write buffer holds runs of rows from different
# commands. Each trigger call must see the outer rows and its own earlier rows,
# but not the row it is writing.
check "a BEFORE ROW trigger inserting into its own table sees the statement's earlier rows and its own earlier rows, as heap does" \
	"$(same "BEGIN; $CSOFF $IDX CREATE TRIGGER sib BEFORE INSERT ON %t FOR EACH ROW WHEN (NEW.id > 0) EXECUTE FUNCTION sib_%t();
	         INSERT INTO %t SELECT 100000 + g, 0 FROM generate_series(1, 5) g;
	         SELECT string_agg(pad::text, ',' ORDER BY id DESC) FROM %t WHERE id < 0; ROLLBACK;")" "same"

# ---- the review of #2269: savepoints, ON CONFLICT, run boundaries ---------------
# Each probe is the reviewer's SQL, on this suite's tables: t is the main table, r
# a table with a plain index holding 1..3000, u an empty table with a primary key.
PROBE="SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off;"
check "a delete mark made under a savepoint that rolled back is forgotten, as heap does" \
	"$(same "BEGIN; $PROBE SAVEPOINT a; DELETE FROM %t WHERE id = 5; ROLLBACK TO a;
	         DECLARE c CURSOR FOR SELECT id || '|' || pad FROM %t WHERE id = 5;
	         DELETE FROM %t WHERE id = 5; FETCH c; ROLLBACK;")" "same"
check "a delete mark made under a released savepoint goes with its parent's rollback, as heap does" \
	"$(same "BEGIN; $PROBE SAVEPOINT o; SAVEPOINT i; DELETE FROM %t WHERE id = 5; RELEASE i; ROLLBACK TO o;
	         DECLARE c CURSOR FOR SELECT id || '|' || pad FROM %t WHERE id = 5;
	         DELETE FROM %t WHERE id = 5; FETCH c; ROLLBACK;")" "same"
# A delete-mark flush merges the marks other transactions committed earlier into
# this command's chunk, so the command's registration of its own marks must come
# before that merge (delete_vector_register_chunk before
# PgColumnarUpsertDeleteVector). Registered after it, another transaction's
# committed mark took this command's id, and a cursor opened before this command
# brought that deleted row back: 20:210 for heap's 19:195 (OffgridwithJD, review
# of #2269 at 5d60df62, mutant MM2b).
for am in pgcolumnar heap; do
	psql_run "DROP TABLE IF EXISTS sv_${am}_mm; CREATE TABLE sv_${am}_mm (id int PRIMARY KEY, pad int) USING $am;
	          INSERT INTO sv_${am}_mm SELECT g, g FROM generate_series(1, 3000) g;"
	psql_run "VACUUM ANALYZE sv_${am}_mm;"
	psql_run "DELETE FROM sv_${am}_mm WHERE id = 15;"
done
MM_CURSOR="BEGIN; $PROBE DECLARE c1 CURSOR FOR SELECT count(*) || ':' || sum(pad) FROM %t_mm WHERE id <= 20;
	DELETE FROM %t_mm WHERE id <= 10; FETCH c1; ROLLBACK;"
check "premise: on heap, a cursor opened before the DELETE counts the 19 rows another transaction left, 19:195" \
	"$(answer "${MM_CURSOR//%t/sv_heap}")" "19:195"
check "a cursor opened before a DELETE does not bring back a row another transaction deleted earlier, as heap does" \
	"$(same "$MM_CURSOR")" "same"

# The TRUNCATE runs on its own: in one psql -c string it would take the snapshot,
# and the isolation level could no longer be set.
for iso in "REPEATABLE READ" "SERIALIZABLE"; do
	psql_run "TRUNCATE sv_pgcolumnar_u, sv_heap_u;"
	check "ON CONFLICT DO NOTHING with a duplicate in one statement keeps one row at $iso, as heap does" \
		"$(same "BEGIN ISOLATION LEVEL $iso; INSERT INTO %t_u VALUES (1), (1) ON CONFLICT DO NOTHING;
		         SELECT count(*) FROM %t_u; COMMIT;")" "same"
done
check "the first row a statement flushes, just after an earlier statement's run, is hidden from it, as heap does" \
	"$(same "BEGIN; $PROBE SET LOCAL pgcolumnar.stripe_row_limit = 1000;
	         INSERT INTO %t_r SELECT -g, 0 FROM generate_series(1, 1000) g;
	         INSERT INTO %t_r SELECT id + 3000, 0 FROM %t_r WHERE id BETWEEN -5000 AND 100000;
	         SELECT count(*) || '|' || max(id) FROM %t_r; ROLLBACK;")" "same"
check "a trigger's INSERT does not read rows it wrote into the outer statement's buffer, as heap does" \
	"$(same "BEGIN; $PROBE CREATE TRIGGER hr BEFORE INSERT ON %t_r FOR EACH ROW WHEN (NEW.id = 100002) EXECUTE FUNCTION hr_%t_r();
	         INSERT INTO %t_r VALUES (100001, 0), (100002, 0);
	         SELECT count(*) || '|' || max(id) FROM %t_r WHERE id < 100000; ROLLBACK;")" "same"

# ---- a STABLE function's parallel query inside a writing statement (#2269 review) -
# The function's query runs under the caller's snapshot and may get a parallel
# plan, so the workers must hide the caller's writes as the leader does. Through
# an index the answer is heap's. Through a sequential scan the answer is still
# wrong (#2267), but it must be the same in parallel as serially, and no error.
PARIDX="$CSOFF SET LOCAL max_parallel_workers_per_gather = 2; SET LOCAL parallel_setup_cost = 0; SET LOCAL parallel_tuple_cost = 0;
        SET LOCAL min_parallel_index_scan_size = 0; SET LOCAL min_parallel_table_scan_size = 0;
        SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL enable_indexonlyscan = off;"
check "premise: the function's index query runs in parallel workers" \
	"$(plan_has "BEGIN; $PARIDX EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(pad) FROM %t WHERE id BETWEEN 1 AND 30000; ROLLBACK;" \
		'Workers Launched: [1-9]')" "yes"
check "a STABLE function's parallel index scan inside an UPDATE sees the rows as they were, as heap does" \
	"$(same "BEGIN; $PARIDX UPDATE %t SET id = id + 1000000, pad = cnt_idx('%t') WHERE id % 1000 = 1;
	         SELECT count(*) || '|' || min(pad) || '|' || max(pad) FROM %t WHERE id > 1000000; ROLLBACK;")" "same"
check "a STABLE function's parallel index scan inside a DELETE in a WITH clause sees the rows as they were, as heap does" \
	"$(same "BEGIN; $PARIDX WITH d AS (DELETE FROM %t WHERE id % 1000 = 1 AND cnt_idx('%t') > 0 RETURNING cnt_idx('%t') AS n)
	         SELECT count(*) || '|' || min(n) || '|' || max(n) FROM d; ROLLBACK;")" "same"
check "a STABLE function's parallel index scan in a cursor does not see a later DELETE, as heap does" \
	"$(same "BEGIN; $PARIDX DECLARE c CURSOR FOR SELECT cnt_idx('%t'); DELETE FROM %t WHERE id % 30 = 0;
	         FETCH ALL FROM c; ROLLBACK;")" "same"
par_vs_serial() {	# par_vs_serial TABLE SETTINGS SQL -> "same" when the columnar answer is the same with and without workers
	local a b
	a="$(answer "$SET BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = on; $2 ${3//%t/$1} ROLLBACK;")"
	b="$(answer "$SET BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = on; SET LOCAL max_parallel_workers_per_gather = 0; ${3//%t/$1} ROLLBACK;")"
	[ "$a" = "$b" ] && echo same || echo "parallel=$a serial=$b"
}
psql_run "DROP TABLE IF EXISTS sv_big; CREATE TABLE sv_big (id int, v int) USING pgcolumnar;
          INSERT INTO sv_big SELECT g, g FROM generate_series(1, 3000000) g;"
psql_run "ANALYZE sv_big;"
# The harness cluster sets no workers per Gather, so each variant asks for
# PostgreSQL's default of 2.
PAR0="SET LOCAL max_parallel_workers_per_gather = 2; SET LOCAL parallel_setup_cost = 0; SET LOCAL parallel_tuple_cost = 0;
      SET LOCAL min_parallel_table_scan_size = 0;"
PARDEF="SET LOCAL max_parallel_workers_per_gather = 2;"
for setting in "parallel costs at 0" "default parallel settings"; do
	if [ "$setting" = "default parallel settings" ]; then T=sv_big; S="$PARDEF"; C=v; else T=sv_pgcolumnar; S="$PAR0"; C=pad; fi
	check "premise: the function's sequential query runs in parallel workers ($setting)" \
		"$(plan_has "BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = on; $S EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM $T WHERE $C % 7 <> 3; ROLLBACK;" \
			'Workers Launched: [1-9]')" "yes"
	check "a STABLE function's parallel sequential scan inside an UPDATE answers as it does serially ($setting)" \
		"$(par_vs_serial "$T" "$S" "UPDATE %t SET $C = cnt_seq('%t', '$C') WHERE id <= 3;
		                          SELECT string_agg($C::text, ',' ORDER BY id) FROM %t WHERE id <= 3;")" "same"
	check "a STABLE function's parallel sequential scan inside a DELETE in a WITH clause answers as it does serially ($setting)" \
		"$(par_vs_serial "$T" "$S" "WITH d AS (DELETE FROM %t WHERE id <= 5 AND cnt_seq('%t', '$C') > 0 RETURNING cnt_seq('%t', '$C') AS n)
		                          SELECT count(*) || '|' || min(n) || '|' || max(n) FROM d;")" "same"
	check "a STABLE function's parallel sequential scan in a cursor answers as it does serially ($setting)" \
		"$(par_vs_serial "$T" "$S" "DECLARE c CURSOR FOR SELECT cnt_seq('%t', '$C'); DELETE FROM %t WHERE id <= 1000; FETCH ALL FROM c;")" "same"
done

# #2272: with the custom scan off the function's query is a table-AM Parallel
# Seq Scan. Its scan_begin flushed the outer UPDATE's buffered rows after
# parallel mode began, and the flush's storage-row check called
# GetLatestSnapshot: "cannot update SecondarySnapshot during a parallel
# operation", from the second row on. #2269 removed that flush from the parallel
# path. The answer is compared with the serial one, not with heap: both still
# see the statement's own writes through a sequential scan (#2267).
par_vs_serial_off() {	# as par_vs_serial, with the custom scan off
	local a b
	a="$(answer "$SET BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = off; $2 ${3//%t/$1} ROLLBACK;")"
	b="$(answer "$SET BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = off; SET LOCAL max_parallel_workers_per_gather = 0; ${3//%t/$1} ROLLBACK;")"
	[ "$a" = "$b" ] && echo same || echo "parallel=$a serial=$b"
}
check "premise: with the custom scan off, the function's sequential query is a Parallel Seq Scan in workers (#2272)" \
	"$(PS="BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = off; $PAR0 EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*) FROM sv_pgcolumnar WHERE pad % 7 <> 3; ROLLBACK;"
	   echo "$(plan_has "$PS" 'Parallel Seq Scan on sv_pgcolumnar')|$(plan_has "$PS" 'Workers Launched: [1-9]')")" "yes|yes"
check "with the custom scan off, a STABLE function's Parallel Seq Scan inside an UPDATE runs and answers as it does serially (#2272)" \
	"$(par_vs_serial_off sv_pgcolumnar "$PAR0" "UPDATE %t SET pad = cnt_seq('%t', 'pad') WHERE id <= 5;
	                          SELECT string_agg(pad::text, ',' ORDER BY id) FROM %t WHERE id <= 5;")" "same"

# ---- shapes that must keep working (#2247 guards) ------------------------------
# A plan that reads the inner side once, a nested read of earlier rows, and a
# parallel scan after this transaction's flushed writes. All match heap before the
# fix; the fix must not break them.
check "a VOLATILE function that reads the table inside an INSERT on it sees the statement's earlier rows, as heap does" \
	"$(same "BEGIN; $CSOFF INSERT INTO %t SELECT g, seen_%t() FROM generate_series(100001, 100005) g;
	         SELECT string_agg(pad::text, ',' ORDER BY id) FROM %t WHERE id > 100000; ROLLBACK;")" "same"
check "a self-join UPDATE through a hash join reads each row's old value, as heap does" \
	"$(same "BEGIN; $CSOFF SET LOCAL enable_mergejoin = off; SET LOCAL enable_nestloop = off; $UPD $SHOW ROLLBACK;")" "same"
check "a self-join UPDATE through a materialized sequential inner scan reads each row's old value, as heap does" \
	"$(same "BEGIN; $CSOFF $NL SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off; SET LOCAL enable_bitmapscan = off;
	         $UPD $SHOW ROLLBACK;")" "same"
check "an INSERT SELECT from its own table through a sequential scan inserts each row once, as heap does" \
	"$(same "BEGIN; $CSOFF INSERT INTO %t SELECT id + 100000, pad FROM %t; SELECT count(*) || '|' || max(id) FROM %t; ROLLBACK;")" "same"
# Snapshots that are not MVCC see every write: the unique check's dirty snapshot
# (#212) and the AFTER trigger's re-fetch under SnapshotAny (#179).
check "a duplicate key inserted twice in one statement is still refused, as heap does" \
	"$(same "BEGIN; $CSOFF SELECT sv_try('INSERT INTO %t VALUES (900001, 1), (900001, 2)'); ROLLBACK;")" "same"
check "an AFTER ROW trigger of a self-join UPDATE still reads OLD and NEW, as heap does" \
	"$(same "BEGIN; $CSOFF $NL $IDX CREATE TEMP TABLE trig_log (o bigint, n bigint);
	         CREATE FUNCTION pg_temp.trig_note() RETURNS trigger LANGUAGE plpgsql AS \$\$
	           BEGIN INSERT INTO trig_log VALUES (OLD.pad, NEW.pad); RETURN NULL; END \$\$;
	         CREATE TRIGGER au AFTER UPDATE ON %t FOR EACH ROW EXECUTE FUNCTION pg_temp.trig_note();
	         $UPD SELECT count(*) || '|' || sum(o) || '|' || sum(n) FROM trig_log; ROLLBACK;")" "same"
PAR="SET LOCAL max_parallel_workers_per_gather = 2; SET LOCAL parallel_setup_cost = 0; SET LOCAL parallel_tuple_cost = 0;
     SET LOCAL min_parallel_table_scan_size = 0; SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off;
     SET LOCAL enable_bitmapscan = off;"
PARW="UPDATE %t SET pad = pad + 1 WHERE id % 3 = 0; INSERT INTO %t SELECT g, g FROM generate_series(40001, 50000) g;"
for cs in off on; do
	check "premise: the count after this transaction's writes runs in parallel workers (custom scan $cs)" \
		"$(plan_has "BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = $cs; $PARW $PAR
		             EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) SELECT count(*), sum(pad) FROM %t; ROLLBACK;" \
			'Workers Launched: [1-9]')" "yes"
	check "a parallel scan after this transaction's flushed writes sees them, as heap does (custom scan $cs)" \
		"$(same "BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = $cs; $PARW $PAR
		         SELECT count(*) || '|' || sum(pad) FROM %t; ROLLBACK;")" "same"
done

# ---- one registry copy per parallel query (second review of #2269) --------------
# After a write, every parallel query publishes a copy of the registry for its
# workers. A copy that is never detached piles up until the server's shared
# memory segments run out, and is reported as a leak. These run many parallel
# queries after a write, and read the server's warnings, which the comparisons
# above do not see. The loop and the rescan run 1,000 parallel queries on heap
# too, and under a loaded runner heap's side can pass the session's 60 s, so
# these two get 300 s.
psql_run "CREATE OR REPLACE FUNCTION loop_cnt(t regclass, n int) RETURNS bigint LANGUAGE plpgsql AS \$\$
          DECLARE c bigint; total bigint := 0;
          BEGIN FOR i IN 1..n LOOP
            EXECUTE format('SELECT count(*) FROM %s WHERE pad %% 7 <> 3', t) INTO c; total := total + c;
          END LOOP; RETURN total; END \$\$;"
check "a loop of 1,000 parallel queries after a write in the same transaction completes, with heap's count" \
	"$(same "BEGIN; SET LOCAL statement_timeout = '300s'; SET LOCAL pgcolumnar.enable_custom_scan = on; $PAR0 INSERT INTO %t VALUES (-1, -1);
	         SELECT loop_cnt('%t', 1000); ROLLBACK;")" "same"
RESCAN="SELECT sum((SELECT count(*) FROM %t WHERE pad % 7 <> 3 HAVING count(*) > g)) FROM generate_series(1, 1000) g;"
check "premise: the rescanned subquery runs a Gather" \
	"$(plan_has "BEGIN; $CSOFF $PAR0 EXPLAIN (COSTS OFF) $RESCAN ROLLBACK;" 'Gather')" "yes"
check "a Gather rescanned 1,000 times after a write in the same transaction completes, with heap's sum" \
	"$(same "BEGIN; SET LOCAL statement_timeout = '300s'; $CSOFF $PAR0 INSERT INTO %t VALUES (-1, -1); $RESCAN ROLLBACK;")" "same"
# The warnings of a committed transaction: a copy never detached is reported at
# the latest when the transaction's resource owner is released. PostgreSQL 17
# and later word it "resource was not closed", 15 and 16 "dynamic shared memory
# leak".
leak_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-c "$SET BEGIN; SET LOCAL pgcolumnar.enable_custom_scan = on; $PAR0 INSERT INTO sv_pgcolumnar VALUES (-2, -2);
	    SELECT count(*) FROM sv_pgcolumnar WHERE pad % 7 <> 3; SELECT count(*) FROM sv_pgcolumnar WHERE pad % 5 <> 3;
	    COMMIT;" 2>&1)"
psql_run "DELETE FROM sv_pgcolumnar WHERE id = -2;"
check "premise: the write and the parallel queries ran and committed" \
	"$(grep -c '^[0-9][0-9]*$' <<<"$leak_out")" "2"
check "a write followed by a parallel query in the same transaction prints no resource-leak warning" \
	"$(grep -cE 'resource was not closed|dynamic shared memory leak' <<<"$leak_out") warnings" "0 warnings"

# ---- the copy's lifetime (third review of #2269) --------------------------------
# One copy per parallel query rests on four rules, and the checks above pass with
# any one of them removed (OffgridwithJD, third review of #2269):
# - each query detaches its copy at ExecutorEnd. A copy left attached is reused
#   by the next query while the registry is unchanged, so only a registry that
#   changes before every query runs the slots out: W writes before each query;
# - the leader writes its buffered rows before it publishes, so the workers see
#   the statement's earlier rows: V, a VOLATILE function's parallel index-only
#   scan inside the INSERT that wrote them (main answers this wrongly too);
# - a subtransaction abort detaches the copies its queries left. Each ROLLBACK TO
#   changes the registry, so the next query makes a new copy: E fails 2,000
#   parallel queries inside an EXCEPTION block;
# - the transaction's end detaches what is left. Without it the resource owner
#   frees the segment and the next transaction uses it after it was freed: A, a
#   failed parallel query at top level and in a savepoint, then a new
#   transaction, with the server log read for a crash.
PARLIFE="SET LOCAL statement_timeout = '300s'; SET LOCAL pgcolumnar.enable_custom_scan = on; $PAR0"
psql_run "CREATE OR REPLACE FUNCTION ins_cnt(t regclass, n int) RETURNS bigint LANGUAGE plpgsql AS \$\$
          DECLARE c bigint; total bigint := 0;
          BEGIN FOR i IN 1..n LOOP
            EXECUTE format('INSERT INTO %s VALUES (%s, %s)', t, -1000000 - i, -i);
            EXECUTE format('SELECT count(*) FROM %s WHERE pad %% 7 <> 3', t) INTO c; total := total + c;
          END LOOP; RETURN total; END \$\$;
          CREATE OR REPLACE FUNCTION exc_loop(t regclass, n int) RETURNS text LANGUAGE plpgsql AS \$\$
          DECLARE c bigint; ok int := 0;
          BEGIN FOR i IN 1..n LOOP
            BEGIN EXECUTE format('SELECT count(*) FROM %s WHERE 1 / (pad - 100) > -5', t) INTO c;
            EXCEPTION WHEN division_by_zero THEN ok := ok + 1; END;
          END LOOP;
          EXECUTE format('SELECT count(*) FROM %s WHERE pad %% 7 <> 3', t) INTO c;
          RETURN ok || '|' || c; END \$\$;
          CREATE OR REPLACE FUNCTION fv(t regclass) RETURNS bigint VOLATILE LANGUAGE plpgsql AS \$\$
          DECLARE n bigint; BEGIN
            EXECUTE format('SELECT count(*) FROM %s WHERE id BETWEEN 1000001 AND 2000000 OR id BETWEEN 1 AND 25000', t) INTO n;
            RETURN n; END \$\$;"
check "premise: the lifetime checks' queries run a Gather" \
	"$(plan_has "BEGIN; $PARLIFE EXPLAIN (COSTS OFF) SELECT count(*) FROM %t WHERE pad % 7 <> 3; ROLLBACK;" 'Gather') $(plan_has "BEGIN; $PARLIFE EXPLAIN (COSTS OFF) SELECT count(*) FROM %t WHERE 1 / (pad - 100) > -5; ROLLBACK;" 'Gather')" "yes yes"
check "a loop of 2,000 writes, each followed by a parallel query, completes with heap's count" \
	"$(same "BEGIN; $PARLIFE SELECT ins_cnt('%t', 2000); ROLLBACK;")" "same"
check "2,000 parallel queries that fail inside an EXCEPTION block after a write all fail cleanly, and a parallel query then answers as heap does" \
	"$(same "BEGIN; $PARLIFE INSERT INTO %t VALUES (-3, -3); SELECT exc_loop('%t', 2000); ROLLBACK;")" "same"
PARIOS="$CSOFF SET LOCAL max_parallel_workers_per_gather = 2; SET LOCAL parallel_setup_cost = 0; SET LOCAL parallel_tuple_cost = 0;
        SET LOCAL min_parallel_index_scan_size = 0; SET LOCAL min_parallel_table_scan_size = 0;
        SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;"
VQ="SELECT count(*) FROM %t WHERE id BETWEEN 1000001 AND 2000000 OR id BETWEEN 1 AND 25000;"
check "premise: the VOLATILE function's query is a parallel index-only scan that launches workers" \
	"$(plan_has "BEGIN; $PARIOS EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) $VQ ROLLBACK;" 'Parallel Index Only Scan') $(plan_has "BEGIN; $PARIOS EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) $VQ ROLLBACK;" 'Workers Launched: [1-9]')" "yes yes"
check "a VOLATILE function's parallel index-only scan inside an INSERT sees the statement's earlier rows, as heap does" \
	"$(same "BEGIN; $PARIOS INSERT INTO %t SELECT 1000000 + g, fv('%t') FROM generate_series(1, 5) g;
	         SELECT string_agg(pad::text, ',' ORDER BY id) FROM %t WHERE id > 1000000; ROLLBACK;")" "same"
crash_before="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
a_out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt 2>&1 <<SQL
$SET SET pgcolumnar.enable_custom_scan = on; SET max_parallel_workers_per_gather = 2; SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0; SET min_parallel_table_scan_size = 0;
BEGIN; INSERT INTO sv_pgcolumnar VALUES (-1, -1); SELECT count(*) FROM sv_pgcolumnar WHERE 1 / (pad - 100) > -5; ROLLBACK;
BEGIN; INSERT INTO sv_pgcolumnar VALUES (-2, -2); SAVEPOINT a;
SELECT count(*) FROM sv_pgcolumnar WHERE 1 / (pad - 100) > -5; ROLLBACK TO a;
SELECT count(*) FROM sv_pgcolumnar WHERE pad % 7 <> 3; ROLLBACK;
BEGIN; INSERT INTO sv_pgcolumnar VALUES (-3, -3); SELECT count(*) FROM sv_pgcolumnar WHERE pad % 7 <> 3; ROLLBACK;
SELECT 'end';
SQL
)"
crash_after="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
check "both parallel queries failed with division by zero, and both later counts ran" \
	"$(grep -c 'division by zero' <<<"$a_out") $(grep -c '^[0-9][0-9]*$' <<<"$a_out")" "2 2"
check "after a parallel query fails at top level and in a savepoint, the next transaction's write and parallel query run, and no backend crashes" \
	"$( { [ -n "$crash_before" ] && [ -n "$crash_after" ]; } && echo "$((crash_after - crash_before)) crashes" || echo "the server log could not be read") $(tail -1 <<<"$a_out")" "0 crashes end"

# ---- without shared_preload_libraries (review of #2269) --------------------------
# The workers' copy of the registry lives in shared memory that exists only when
# pgcolumnar is preloaded. Without the library preloaded, no session can load it:
# it defines settings fixed at server start (unique_lock_buckets,
# row_lock_buckets), and PostgreSQL refuses those after startup with a FATAL. So a
# parallel plan cannot give a wrong answer for want of the copy: the session
# ends first. If that ever changes, columnar_cid_registry.c refuses the plan
# with SQLSTATE 0A000 instead. Last in the suite: the cluster is restarted
# without the library preloaded.
pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m fast -w" >/dev/null 2>&1
pgc_pg "echo \"shared_preload_libraries=''\" >> '$PGC_PGDATA/postgresql.conf'" >/dev/null 2>&1
pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1
for _ in $(seq 1 30); do [ -n "$(q 'SELECT 1')" ] && break; sleep 0.5; done
check "premise: the server now runs without pgcolumnar in shared_preload_libraries" \
	"$(q "SELECT current_setting('shared_preload_libraries') = ''")" "t"
np_out() {	# np_out SQL -> everything psql prints for SQL, errors included, on one line
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAt -c "$SET $1" 2>&1 | tr '\n' ' '
}
NOPRELOAD_LOAD="cannot create PGC_POSTMASTER variables after startup"
NOPRELOAD_REFUSAL="columnar: a parallel plan cannot read this transaction's own writes when pgcolumnar is not preloaded"
np_c="$(np_out "BEGIN; $PARIDX UPDATE sv_pgcolumnar SET id = id + 1000000, pad = cnt_idx('sv_pgcolumnar') WHERE id % 1000 = 1;
                SELECT count(*) || '|' || min(pad) || '|' || max(pad) FROM sv_pgcolumnar WHERE id > 1000000; ROLLBACK;")"
np_h="$(np_out "BEGIN; $PARIDX UPDATE sv_heap SET id = id + 1000000, pad = cnt_idx('sv_heap') WHERE id % 1000 = 1;
                SELECT count(*) || '|' || min(pad) || '|' || max(pad) FROM sv_heap WHERE id > 1000000; ROLLBACK;")"
check "without shared_preload_libraries, the library refuses to load rather than run a columnar query" \
	"$(grep -q "$NOPRELOAD_LOAD" <<<"$np_c" && echo refused || echo "not refused: $np_c")" "refused"
check "without shared_preload_libraries, a STABLE function's parallel index scan inside an UPDATE is refused or answers as heap does" \
	"$( { [ "$np_c" = "$np_h" ] || grep -qE "$NOPRELOAD_LOAD|$NOPRELOAD_REFUSAL" <<<"$np_c"; } && echo ok || echo "wrong: columnar=$np_c heap=$np_h")" "ok"

pgc_summary
