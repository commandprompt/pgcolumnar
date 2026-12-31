#!/usr/bin/env bash
#
# A row trigger whose body writes must not make its statement quadratic (#2369).
#
# An AFTER row trigger re-fetches its row by number when it fires, through the
# decoded-group fetch cache. That cache was scoped to the command, and a nested
# statement that writes advances the command id, so with a writing trigger body
# every firing missed and decoded the row's whole group again: O(rows in the
# group) per row. An AFTER INSERT trigger logging each row to a heap table took
# 1,075 ms for 16,000 rows against 133 ms for 4,000 on release PG 18, while heap,
# and a trigger body that does not write, stayed linear. UPDATE and DELETE
# triggers over rows already on disk went the same way. The cache is now scoped
# to the top-level statement, and a wipe of a storage's metadata is what retires
# it early.
#
# MEASURED BY BLOCKS, NOT BY TIME. Each miss re-reads the group's column chunks
# through the buffer manager, and pg_stat_get_xact_blocks_fetched counts those
# reads for the table in the current transaction. The count is deterministic for
# a given plan, so a suite run in parallel with others reads the same number: no
# timing bound to widen against a loaded runner. The column is md5 text, which
# does not compress away, so a chunk spans pages and a re-decode costs blocks in
# proportion to the group. Measured on PG 18 at 8,000 rows before the fix: the
# writing body fetched 151,986 blocks against 8,022 for an empty body, 18.9 times
# (8.2 for UPDATE, 7.0 for DELETE). After it, the same count as the empty body.
# The bound below is 2 times.
#
# THE BASELINE IS AN EMPTY BODY, and not a body that runs a read. A read such as
# PERFORM 1 is a nested statement too, so a cache that a nested statement wrongly
# retired would make the baseline as quadratic as the writing body, and the ratio
# would stay 1. An empty body runs no statement at all; the AFTER trigger still
# fetches its row. A body that runs a nested read is held to the same bound.
#
# Usage:  test/nested_write_fetch_cache.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

LOG_FROM=$(wc -c <"$PGC_LOGFILE" 2>/dev/null || echo 0)
N=8000

WRITES="INSERT INTO nw_ev VALUES (NEW.id, NEW.s);"
WRITES_OLD="INSERT INTO nw_ev VALUES (OLD.id, OLD.s);"
EMPTY=""
NESTED_READ="PERFORM 1;"

# fresh EVENT BODY [PRELOAD] -> nw_t and nw_ev empty, PRELOAD rows committed in
# nw_t, and an AFTER EVENT row trigger on nw_t running BODY
fresh() {
	psql_run "DROP TABLE IF EXISTS nw_t, nw_ev;
		CREATE TABLE nw_ev (e int, s text);
		CREATE TABLE nw_t (id int, s text) USING pgcolumnar;
		INSERT INTO nw_t SELECT g, md5(g::text) FROM generate_series(1, ${3:-0}) g;
		CREATE OR REPLACE FUNCTION nw_f() RETURNS trigger LANGUAGE plpgsql AS \$f\$
		BEGIN $2 RETURN NULL; END \$f\$;
		CREATE TRIGGER nw_trg AFTER $1 ON nw_t FOR EACH ROW EXECUTE FUNCTION nw_f();" >/dev/null
}

# blocks STMT -> blocks of nw_t fetched by STMT, in its own transaction
blocks() {
	q "BEGIN; $1; SELECT pg_stat_get_xact_blocks_fetched('nw_t'::regclass); COMMIT;" | grep -E '^[0-9]+$'
}

# within2 BODY EMPTY -> "within 2x", or both numbers
within2() {
	awk -v a="$1" -v b="$2" 'BEGIN {
		if (a !~ /^[0-9]+$/ || b !~ /^[0-9]+$/ || b == 0) print "no reading: body=[" a "] empty=[" b "]";
		else if (a <= 2 * b) print "within 2x";
		else printf "body %d blocks, %.1fx the empty body %d\n", a, a / b, b }'
}

# logged -> rows the trigger logged / of them, rows whose value is their own row's
logged() {
	q "SELECT count(*) || '/' || count(*) FILTER (WHERE s = md5(e::text)) FROM nw_ev"
}

INS="INSERT INTO nw_t SELECT g, md5(g::text) FROM generate_series(1, $N) g"

# ---- AFTER INSERT ------------------------------------------------------------
fresh INSERT "$EMPTY"
ins_read="$(blocks "$INS")"
fresh INSERT "$WRITES"
ins_write="$(blocks "$INS")"
check "premise: the writing AFTER INSERT trigger logged every row, each with its own values" \
	"$(logged)" "$N/$N"
check "premise: the inserted rows are one row group" \
	"$(q "SELECT count(*) || '/' || sum(row_count) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('nw_t')")" \
	"1/$N"
check "an AFTER INSERT trigger that writes fetches no more than twice the blocks of an empty trigger body" \
	"$(within2 "$ins_write" "$ins_read")" "within 2x"
fresh INSERT "$NESTED_READ"
ins_nested="$(blocks "$INS")"
check "an AFTER INSERT trigger that runs a nested read fetches no more than twice the blocks of an empty trigger body" \
	"$(within2 "$ins_nested" "$ins_read")" "within 2x"

# ---- COPY, the same trigger ----------------------------------------------------
COPYFILE="$(q "SHOW data_directory")/nw_copy.tsv"
psql_run "COPY (SELECT g, md5(g::text) FROM generate_series(1, $N) g) TO '$COPYFILE'" >/dev/null
fresh INSERT "$EMPTY"
copy_read="$(blocks "COPY nw_t FROM '$COPYFILE'")"
fresh INSERT "$WRITES"
copy_write="$(blocks "COPY nw_t FROM '$COPYFILE'")"
check "premise: the writing trigger logged every row COPY loaded, each with its own values" \
	"$(logged)" "$N/$N"
check "a COPY whose AFTER INSERT trigger writes fetches no more than twice the blocks of an empty trigger body" \
	"$(within2 "$copy_write" "$copy_read")" "within 2x"

# ---- AFTER UPDATE and AFTER DELETE, over rows already on disk -------------------
fresh UPDATE "$EMPTY" "$N"
upd_read="$(blocks "UPDATE nw_t SET id = id")"
fresh UPDATE "$WRITES" "$N"
upd_write="$(blocks "UPDATE nw_t SET id = id")"
check "premise: the writing AFTER UPDATE trigger logged every row, each with its own values" \
	"$(logged)" "$N/$N"
check "an AFTER UPDATE trigger that writes fetches no more than twice the blocks of an empty trigger body" \
	"$(within2 "$upd_write" "$upd_read")" "within 2x"

fresh DELETE "$EMPTY" "$N"
del_read="$(blocks "DELETE FROM nw_t")"
fresh DELETE "$WRITES_OLD" "$N"
del_write="$(blocks "DELETE FROM nw_t")"
check "premise: the writing AFTER DELETE trigger logged every row, each with its own values" \
	"$(logged)" "$N/$N"
check "an AFTER DELETE trigger that writes fetches no more than twice the blocks of an empty trigger body" \
	"$(within2 "$del_write" "$del_read")" "within 2x"

echo "blocks: insert $ins_write/$ins_read nested read $ins_nested/$ins_read copy $copy_write/$copy_read update $upd_write/$upd_read delete $del_write/$del_read (body/empty body)"

# ---- a TRUNCATE inside the statement retires the cache ---------------------------
# A table created in the transaction truncates non-transactionally: its metadata is
# wiped and its metapage reset, so the next insert gets the same group number, row
# numbers and offset again. Both fetches run inside ONE top-level statement, nw_g(),
# so only the wipe's own invalidation keeps the second from reading the first's
# decoded group. The values are the same length, so the two groups' shapes match.
# The fetches are Tid Scans, the by-number fetch path, with the sequential and
# custom scans turned off; the row's ctid is read once and used for both.
TID="SET enable_seqscan = off; SET pgcolumnar.enable_custom_scan = off;"
FN="CREATE FUNCTION nw_g() RETURNS text LANGUAGE plpgsql AS \$f\$
DECLARE a text; b text; ga text; gb text; t1 tid;
BEGIN
	INSERT INTO nw_tt VALUES (1, 'old-1'), (2, 'old-2');
	SELECT group_number || ':' || first_row_number || ':' || file_offset || ':' || row_count INTO ga
		FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('nw_tt');
	SELECT ctid INTO t1 FROM nw_tt WHERE id = 1;
	SELECT s INTO a FROM nw_tt WHERE ctid = t1;
	-- past half of the row numbers a TRUNCATE in place starts them again at 1 (#2714)
	PERFORM pgcolumnar.reserve_row_numbers_test('nw_tt', 624917741424);
	TRUNCATE nw_tt;
	INSERT INTO nw_tt VALUES (1, 'new-1'), (2, 'new-2');
	SELECT group_number || ':' || first_row_number || ':' || file_offset || ':' || row_count INTO gb
		FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('nw_tt');
	SELECT s INTO b FROM nw_tt WHERE ctid = t1;
	RETURN (ga = gb) || ' ' || a || ' ' || b;
END \$f\$;"
psql_run "DROP FUNCTION IF EXISTS nw_g(); DROP TABLE IF EXISTS nw_tt;
	CREATE TABLE nw_tt (id int, s text) USING pgcolumnar; INSERT INTO nw_tt VALUES (1, 'x');" >/dev/null
check "premise: a ctid equality on a columnar table plans a Tid Scan" \
	"$(q "$TID EXPLAIN (COSTS OFF) SELECT s FROM nw_tt WHERE ctid = '(0,1)'" | grep -m1 -oE 'Tid Scan|Seq Scan|Custom Scan')" "Tid Scan"
truncated="$(q "$TID BEGIN; DROP TABLE nw_tt; CREATE TABLE nw_tt (id int, s text) USING pgcolumnar; $FN SELECT nw_g(); ROLLBACK;" | grep -m1 -E "^(true|false) ")"
check "premise: after the TRUNCATE the new group has the old group's number, rows and offset" \
	"${truncated%% *}" "true"
check "a row fetched after a TRUNCATE in the same statement is the new row, not the old one" \
	"${truncated#* }" "old-1 new-1"

# ---- every other way a group number could come back inside one statement --------
# The command id no longer separates a nested statement's fetches from the outer
# one's, so each event below happens between two fetches of ONE top-level
# statement, a function, and the second fetch has to read what is there now. Each
# function returns "premise|result". The premise asserts the shape that makes a
# stale hit possible: the same group number, row numbers, offset and item pointer
# on both sides wherever the event allows it. Measured on PG 18 by removing guards
# (#2369): without the generation and without the storage id in the key, the
# transactional TRUNCATE, ALTER TABLE, DROP and vacuum_sorted arms return the old
# row; without the natts re-check, ADD COLUMN kills the backend.
#
# arm SETUP FUNCTION_BODY -> SETUP committed, then "premise|result" of nw_arm()
# run with BODY in a transaction of its own, rolled back
# A backend killed by one arm restarts the server, so each arm ends by waiting for
# it: the arms after it still report under their own names, and the crash count at
# the end sees the kill.
arm() {
	psql_run "DROP FUNCTION IF EXISTS nw_arm(); $1" >/dev/null
	local out i
	out="$(q "$TID BEGIN; CREATE FUNCTION nw_arm() RETURNS text LANGUAGE plpgsql AS \$f\$ $2 \$f\$;
		SELECT nw_arm(); ROLLBACK;" | grep -m1 -F '|')"
	if [ -z "$out" ]; then
		# give the postmaster time to notice the dead backend before asking it
		sleep 2
		for i in $(seq 1 120); do
			[ "$(q "SELECT 1")" = "1" ] && break
			sleep 0.5
		done
	fi
	echo "$out"
}
psql_run "CREATE OR REPLACE FUNCTION nw_geom(r regclass) RETURNS text LANGUAGE sql AS \$\$
	SELECT string_agg(group_number || ':' || first_row_number || ':' || file_offset || ':' || row_count,
		',' ORDER BY group_number)
	FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id(r) \$\$" >/dev/null

# A transactional TRUNCATE: the table is from an earlier transaction, so it gets a
# new relfilenode, whose fresh metapage hands out group 1 at the same offset again.
r="$(arm "DROP TABLE IF EXISTS nw_hb; CREATE TABLE nw_hb (id int, s text) USING pgcolumnar;" "
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid;
BEGIN
	INSERT INTO nw_hb VALUES (1, 'old-1'), (2, 'old-2');
	ga := nw_geom('nw_hb'); sa := pgcolumnar.get_storage_id('nw_hb');
	SELECT ctid INTO t1 FROM nw_hb WHERE id = 1;
	SELECT s INTO a FROM nw_hb WHERE ctid = t1;
	TRUNCATE nw_hb;
	INSERT INTO nw_hb VALUES (1, 'new-1'), (2, 'new-2');
	gb := nw_geom('nw_hb'); sb := pgcolumnar.get_storage_id('nw_hb');
	SELECT s INTO b FROM nw_hb WHERE ctid = t1;
	RETURN (sa <> sb) || ' ' || (ga = gb) || '|' || a || ' ' || coalesce(b, 'none');
END")"
check "premise: a transactional TRUNCATE gives a new storage id whose group has the old number, rows and offset" \
	"${r%%|*}" "true true"
check "a row fetched after a transactional TRUNCATE in the same statement is the new row" \
	"${r#*|}" "old-1 new-1"

# A subtransaction rolled back after its insert flushed a group. The metapage's
# reservation is not transactional, so the next insert takes the next number.
r="$(arm "DROP TABLE IF EXISTS nw_hc; CREATE TABLE nw_hc (id int, s text) USING pgcolumnar;" "
DECLARE a text; b text; c text; ga text; gb text; t1 tid; t2 tid;
BEGIN
	BEGIN
		INSERT INTO nw_hc VALUES (1, 'old-1'), (2, 'old-2');
		ga := nw_geom('nw_hc');
		SELECT ctid INTO t1 FROM nw_hc WHERE id = 1;
		SELECT s INTO a FROM nw_hc WHERE ctid = t1;
		RAISE EXCEPTION 'roll the block back';
	EXCEPTION WHEN raise_exception THEN NULL;
	END;
	INSERT INTO nw_hc VALUES (1, 'new-1'), (2, 'new-2');
	gb := nw_geom('nw_hc');
	SELECT ctid INTO t2 FROM nw_hc WHERE id = 1;
	SELECT s INTO b FROM nw_hc WHERE ctid = t2;
	SELECT s INTO c FROM nw_hc WHERE ctid = t1;
	RETURN (ga IS NOT NULL AND gb NOT LIKE '%,%' AND split_part(ga, ':', 1) <> split_part(gb, ':', 1))
		|| '|' || a || ' ' || b || ' ' || coalesce(c, 'none');
END")"
check "premise: the group a rolled-back block flushed keeps its number, and the next insert takes another" \
	"${r%%|*}" "true"
check "after a rolled-back block in the same statement the new row is read and the rolled-back row is gone" \
	"${r#*|}" "old-1 new-1 none"

# pgcolumnar.compact_rewrite, called from the statement, retires a group the
# statement has already fetched from and writes its live rows elsewhere.
r="$(arm "DROP TABLE IF EXISTS nw_hd; CREATE TABLE nw_hd (id int, s text) USING pgcolumnar;
	INSERT INTO nw_hd SELECT g, 'v' || g FROM generate_series(1, 10) g; DELETE FROM nw_hd WHERE id <= 5;" "
DECLARE a text; b text; c text; ga text; gb text; t1 tid; t2 tid; n bigint; allv text;
BEGIN
	ga := nw_geom('nw_hd');
	SELECT ctid INTO t1 FROM nw_hd WHERE id = 8;
	SELECT s INTO a FROM nw_hd WHERE ctid = t1;
	n := pgcolumnar.compact_rewrite('nw_hd', 0.2);
	gb := nw_geom('nw_hd');
	SELECT ctid INTO t2 FROM nw_hd WHERE id = 8;
	SELECT s INTO b FROM nw_hd WHERE ctid = t2;
	SELECT s INTO c FROM nw_hd WHERE ctid = t1;
	SELECT string_agg(x.s, ',' ORDER BY x.id) INTO allv
		FROM nw_hd h CROSS JOIN LATERAL (SELECT id, s FROM nw_hd WHERE ctid = h.ctid) x;
	RETURN (n > 0 AND ga <> gb) || '|' || a || ' ' || b || ' ' || coalesce(c, 'none') || ' ' || allv;
END")"
check "premise: compact_rewrite inside the statement rewrote the group it had fetched from" \
	"${r%%|*}" "true"
check "rows fetched after compact_rewrite in the same statement are the live rows" \
	"${r#*|}" "v8 v8 none v6,v7,v8,v9,v10"

# An ALTER TABLE that rewrites: a new storage id whose group has the old group's
# number, rows and offset, and the row keeps its item pointer.
r="$(arm "DROP TABLE IF EXISTS nw_he; CREATE TABLE nw_he (id int, s text) USING pgcolumnar;" "
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid; t2 tid;
BEGIN
	INSERT INTO nw_he VALUES (1, 'old-1'), (2, 'old-2');
	ga := nw_geom('nw_he'); sa := pgcolumnar.get_storage_id('nw_he');
	SELECT ctid INTO t1 FROM nw_he WHERE id = 1;
	SELECT s INTO a FROM nw_he WHERE ctid = t1;
	ALTER TABLE nw_he ALTER COLUMN s TYPE varchar(20) USING upper(s);
	gb := nw_geom('nw_he'); sb := pgcolumnar.get_storage_id('nw_he');
	SELECT ctid INTO t2 FROM nw_he WHERE id = 1;
	SELECT s INTO b FROM nw_he WHERE ctid = t1;
	RETURN (sa <> sb) || ' ' || (ga = gb) || ' ' || (t1 = t2) || '|' || a || ' ' || coalesce(b, 'none');
END")"
check "premise: an ALTER TABLE rewrite gives a new storage id with the old group's number, rows, offset and item pointer" \
	"${r%%|*}" "true true true"
check "a row fetched after an ALTER TABLE rewrite in the same statement has the rewritten value" \
	"${r#*|}" "old-1 OLD-1"

# ADD COLUMN does not rewrite: the same storage and group, now read with more
# columns than the entry was filled with. Only the natts re-check tells them apart,
# and without it the second fetch kills the backend, so the premise is read by a
# function of its own that fetches nothing.
r="$(arm "DROP TABLE IF EXISTS nw_hf; CREATE TABLE nw_hf (id int, s text) USING pgcolumnar;" "
DECLARE sa bigint; sb bigint;
BEGIN
	INSERT INTO nw_hf VALUES (1, 'old-1'), (2, 'old-2');
	sa := pgcolumnar.get_storage_id('nw_hf');
	ALTER TABLE nw_hf ADD COLUMN c int DEFAULT 7;
	ALTER TABLE nw_hf ADD COLUMN d text DEFAULT 'dd';
	sb := pgcolumnar.get_storage_id('nw_hf');
	RETURN (sa = sb) || '|-';
END")"
check "premise: ADD COLUMN keeps the storage id" "${r%%|*}" "true"
r="$(arm "DROP TABLE IF EXISTS nw_hf; CREATE TABLE nw_hf (id int, s text) USING pgcolumnar;" "
DECLARE a text; b text; t1 tid;
BEGIN
	INSERT INTO nw_hf VALUES (1, 'old-1'), (2, 'old-2');
	SELECT ctid INTO t1 FROM nw_hf WHERE id = 1;
	SELECT s INTO a FROM nw_hf WHERE ctid = t1;
	ALTER TABLE nw_hf ADD COLUMN c int DEFAULT 7;
	ALTER TABLE nw_hf ADD COLUMN d text DEFAULT 'dd';
	EXECUTE 'SELECT s || '':'' || c || '':'' || d FROM nw_hf WHERE ctid = \$1' INTO b USING t1;
	RETURN '-|' || a || ' ' || coalesce(b, 'none');
END")"
check "a row fetched after ADD COLUMN in the same statement carries the new columns' defaults" \
	"${r#*|}" "old-1 old-1:7:dd"

# Write buffers flushed between the fetches, and an UPDATE and a DELETE of rows
# already fetched: visibility is read per fetch, never from the cache.
r="$(arm "DROP TABLE IF EXISTS nw_hg; CREATE TABLE nw_hg (id int, s text) USING pgcolumnar;" "
DECLARE a text; b text; c text; d text; e text; g text; t2 tid; t5 tid; t2n tid;
BEGIN
	INSERT INTO nw_hg VALUES (1, 'v1'), (2, 'v2'), (3, 'v3');
	SELECT ctid INTO t2 FROM nw_hg WHERE id = 2;
	SELECT s INTO a FROM nw_hg WHERE ctid = t2;
	INSERT INTO nw_hg VALUES (4, 'v4'), (5, 'v5'), (6, 'v6');
	SELECT ctid INTO t5 FROM nw_hg WHERE id = 5;
	SELECT s INTO b FROM nw_hg WHERE ctid = t2;
	SELECT s INTO c FROM nw_hg WHERE ctid = t5;
	UPDATE nw_hg SET s = s || 'u' WHERE id = 2;
	SELECT ctid INTO t2n FROM nw_hg WHERE id = 2;
	SELECT s INTO d FROM nw_hg WHERE ctid = t2n;
	SELECT s INTO e FROM nw_hg WHERE ctid = t2;
	DELETE FROM nw_hg WHERE id = 5;
	SELECT s INTO g FROM nw_hg WHERE ctid = t5;
	RETURN (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('nw_hg'))
		|| '|' || a || ' ' || b || ' ' || c || ' ' || d || ' ' || coalesce(e, 'none') || ' ' || coalesce(g, 'none');
END")"
check "premise: each insert and the UPDATE flushed a row group of its own inside the statement" "${r%%|*}" "3"
check "rows fetched across mid-statement flushes, an UPDATE and a DELETE are the current rows" \
	"${r#*|}" "v2 v2 v5 v2u none none"

# DROP TABLE and CREATE TABLE again: the storage id comes from a sequence, so the
# new table's group 1 is under another id.
r="$(arm "DROP TABLE IF EXISTS nw_hh; CREATE TABLE nw_hh (id int, s text) USING pgcolumnar;" "
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid;
BEGIN
	INSERT INTO nw_hh VALUES (1, 'old-1'), (2, 'old-2');
	ga := nw_geom('nw_hh'); sa := pgcolumnar.get_storage_id('nw_hh');
	SELECT ctid INTO t1 FROM nw_hh WHERE id = 1;
	EXECUTE 'SELECT s FROM nw_hh WHERE ctid = \$1' INTO a USING t1;
	DROP TABLE nw_hh;
	CREATE TABLE nw_hh (id int, s text) USING pgcolumnar;
	INSERT INTO nw_hh VALUES (1, 'new-1'), (2, 'new-2');
	gb := nw_geom('nw_hh'); sb := pgcolumnar.get_storage_id('nw_hh');
	EXECUTE 'SELECT s FROM nw_hh WHERE ctid = \$1' INTO b USING t1;
	RETURN (sb > sa) || ' ' || (ga = gb) || '|' || a || ' ' || coalesce(b, 'none');
END")"
check "premise: a re-created table gets a new storage id whose group has the old number, rows and offset" \
	"${r%%|*}" "true true"
check "a row fetched after DROP and CREATE in the same statement is the new table's row" \
	"${r#*|}" "old-1 new-1"

# pgcolumnar.vacuum_sorted, called from the statement, writes the rows back in
# key order: the same group geometry under a new storage id, and the two rows
# trade item pointers.
r="$(arm "DROP TABLE IF EXISTS nw_hv; CREATE TABLE nw_hv (id int, s text) USING pgcolumnar;
	INSERT INTO nw_hv VALUES (2, 'x-2'), (1, 'x-1');" "
DECLARE a text; b text; ga text; gb text; sa bigint; sb bigint; t1 tid; t2 tid;
BEGIN
	ga := nw_geom('nw_hv'); sa := pgcolumnar.get_storage_id('nw_hv');
	SELECT ctid INTO t1 FROM nw_hv WHERE id = 2;
	SELECT s INTO a FROM nw_hv WHERE ctid = t1;
	PERFORM pgcolumnar.vacuum_sorted('nw_hv', 'id');
	gb := nw_geom('nw_hv'); sb := pgcolumnar.get_storage_id('nw_hv');
	SELECT ctid INTO t2 FROM nw_hv WHERE id = 1;
	SELECT s INTO b FROM nw_hv WHERE ctid = t1;
	RETURN (sa <> sb) || ' ' || (ga = gb) || ' ' || (t1 = t2) || '|' || a || ' ' || coalesce(b, 'none');
END")"
check "premise: vacuum_sorted gives a new storage id with the old geometry, and the rows trade item pointers" \
	"${r%%|*}" "true true true"
check "a row fetched after vacuum_sorted in the same statement is the row now at that item pointer" \
	"${r#*|}" "x-2 x-1"

check_num "no backend crashed" \
	"$(tail -c +"$((LOG_FROM + 1))" "$PGC_LOGFILE" | grep -c 'terminated by signal')" 0

pgc_summary
