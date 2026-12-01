#!/usr/bin/env bash
#
# pgColumnar: a transaction that writes few rows gives back the row numbers it
# reserved and did not use (#2180).
#
# The writer reserves a whole stripe_row_limit of row numbers when a stripe's
# first row is buffered. A flush that ends the reservation early left the unused
# tail as a gap, so every single-row transaction used up stripe_row_limit row
# numbers, and the finite space (#2073) ran out after 582 single-row
# transactions at the largest stripe_row_limit. The flush now hands the tail back
# when no other reservation has been made since.
#
# A row number that was ever handed out as an item pointer must never be handed
# out again, since an index may still hold it: rows rolled back to a savepoint,
# rows of an aborted transaction, and the rows of concurrent writers each keep
# their numbers. A crash after a give-back must not undo the rows' numbers.
#
# Usage:  test/row_number_giveback.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# the row number an item pointer maps to: row r is (r / 291, r % 291 + 1)
RN="((ctid::text::point)[0]::bigint * 291 + (ctid::text::point)[1]::bigint - 1)"
RT="((t::text::point)[0]::bigint * 291 + (t::text::point)[1]::bigint - 1)"	# the same, over a column t
settle_horizon() {	# wait until no other session holds a snapshot older than now (as #2293)
	local x i old="SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
	x="$(q "SELECT txid_current() % 4294967296;")"
	old="$old AND (age(backend_xmin) > age('$x'::xid) OR age(backend_xid) > age('$x'::xid))"
	for i in $(seq 1 600); do [ "$(q "$old;")" = "0" ] && return 0; sleep 0.1; done
	echo "NOTE  settle_horizon: a session still holds a snapshot older than xid $x"
}

check "premise: the row-number formula inverts row_tid" \
	"$(q "SELECT string_agg(((t::text::point)[0]::bigint * 291 + (t::text::point)[1]::bigint - 1)::text, ',' ORDER BY r)
	      FROM (SELECT r, pgcolumnar.row_tid(r) AS t FROM unnest(ARRAY[1, 290, 291, 150001, 1249835482844]) r) s;")" \
	"1,290,291,150001,1249835482844"

# ---- single-row transactions ---------------------------------------------------

psql_run "CREATE TABLE gb (id int, v text) USING pgcolumnar;"
psql_run "CREATE INDEX gb_id ON gb (id);"
psql_run "DO \$\$ BEGIN FOR i IN 1..1000 LOOP INSERT INTO gb VALUES (i, 'x'); COMMIT; END LOOP; END \$\$;"
check "premise: 1000 single-row transactions wrote 1000 rows" "$(q "SELECT count(*) FROM gb;")" "1000"
# Each transaction gives back the rest of its reservation from the next block
# boundary on, so the next one starts in a fresh block: transaction 0 takes row 1
# and transaction k takes row 291 k, one block each.
check "1000 single-row transactions use one block of row numbers each, not stripe_row_limit each" \
	"$(q "SELECT min($RN) || '..' || max($RN) || '|' || count(DISTINCT (ctid::text::point)[0]) FROM gb;")" "1..290709|1000"
check "an index scan finds every one of the 1000 rows" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	      SET pgcolumnar.enable_index_fetch_penalty = off; SELECT count(*) FROM gb WHERE id > 0;" | tail -1)" "1000"

# ---- the block edges -----------------------------------------------------------------

# A statement whose rows end exactly on a block edge gives back from that edge:
# rows 1..290 fill block 0 (row 0 is never used), so the next row is 291, the
# first of block 1, and not one block further on.
psql_run "DROP TABLE IF EXISTS eg; CREATE TABLE eg (id int) USING pgcolumnar;"
psql_run "INSERT INTO eg SELECT generate_series(1, 290);"
check "a statement whose rows end exactly on a block edge gives back from that edge: after rows 1..290 the next row is 291" \
	"$(q "SELECT max($RN) FROM eg;")|$(q "INSERT INTO eg VALUES (291) RETURNING $RN;" | head -1)" "290|291"

# VACUUM sets a block's bit only when every row number in it belongs to a run of
# all-visible row groups, so a block holding a free row number stays unset. That
# rule, not the rounding, is what keeps a new row out of an all-visible block
# today; the rounding stands in for it. Rows 1..1000: block 0 holds the unused
# row 0, block 3 ends at row 1000 with free numbers after it.
psql_run "DROP TABLE IF EXISTS fb; CREATE TABLE fb (id int, pad int) USING pgcolumnar;"
psql_run "CREATE INDEX fb_id ON fb (id);"
psql_run "INSERT INTO fb SELECT g, g FROM generate_series(1, 1000) g;"
settle_horizon; psql_run "VACUUM fb;"
check "VACUUM leaves a block with a free row number unset: after rows 1..1000, blocks 1 and 2 are all-visible and blocks 0 and 3 are not" \
	"$(q "SELECT string_agg(b || ':' || pgcolumnar.vm_is_visible('fb', b), ' ' ORDER BY b) FROM generate_series(0, 3) b;")" \
	"0:false 1:true 2:true 3:false"
# The next writer lands in the block after the given-back range, block 4, which
# held no row and is not all-visible.
psql_run "INSERT INTO fb VALUES (1001, 0);"
check "the next writer's row lands in the block after the given-back range, and that block is not all-visible" \
	"$(q "SELECT (ctid::text::point)[0]::int || ':' || pgcolumnar.vm_is_visible('fb', (ctid::text::point)[0]::int) FROM fb WHERE id = 1001;")" \
	"4:false"

# ---- a savepoint rollback keeps its rows' numbers --------------------------------

psql_run "DROP TABLE IF EXISTS sp; CREATE TABLE sp (id int, v text) USING pgcolumnar;"
psql_run "CREATE INDEX sp_id ON sp (id);"
psql_run "DROP TABLE IF EXISTS sp_gone; CREATE TABLE sp_gone (rn bigint);"
# The rolled-back rows' numbers are read inside the savepoint, from a temporary
# table filled by INSERT ... RETURNING, before the rollback removes both.
SP_OUT="$(q "BEGIN;
	INSERT INTO sp VALUES (1, 'kept');
	SAVEPOINT s;
	CREATE TEMP TABLE gone ON COMMIT DROP AS WITH ins AS (INSERT INTO sp SELECT g, 'gone' FROM generate_series(100, 109) g RETURNING ctid AS t) SELECT * FROM ins;
	SELECT string_agg($RT::text, ',' ORDER BY t) FROM gone;
	ROLLBACK TO s;
	INSERT INTO sp VALUES (2, 'kept');
	COMMIT;" | grep -E '^[0-9,]+$' | tail -1)"
check "premise: the rolled-back rows took row numbers" "$([ -n "$SP_OUT" ] && echo yes || echo none)" "yes"
psql_run "DO \$\$ BEGIN FOR i IN 1..20 LOOP INSERT INTO sp VALUES (1000 + i, 'later'); COMMIT; END LOOP; END \$\$;"
check "no later row takes a row number a row rolled back to a savepoint took" \
	"$(q "SELECT count(*) FROM sp WHERE $RN = ANY ('{$SP_OUT}'::bigint[]);")" "0"
check "an index scan finds none of the rolled-back keys" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	      SET pgcolumnar.enable_index_fetch_penalty = off; SELECT count(*) FROM sp WHERE id BETWEEN 100 AND 109;" | tail -1)" "0"

# ---- an aborted transaction keeps its rows' numbers ------------------------------

AB_OUT="$(q "BEGIN;
	CREATE TEMP TABLE ab ON COMMIT DROP AS WITH ins AS (INSERT INTO sp SELECT g, 'aborted' FROM generate_series(200, 204) g RETURNING ctid AS t) SELECT * FROM ins;
	SELECT string_agg($RT::text, ',' ORDER BY t) FROM ab;
	ROLLBACK;" | grep -E '^[0-9,]+$' | tail -1)"
psql_run "DO \$\$ BEGIN FOR i IN 1..20 LOOP INSERT INTO sp VALUES (2000 + i, 'after abort'); COMMIT; END LOOP; END \$\$;"
check "no later row takes a row number a row of an aborted transaction took" \
	"$( [ -n "$AB_OUT" ] && q "SELECT count(*) FROM sp WHERE $RN = ANY ('{$AB_OUT}'::bigint[]);" || echo "no numbers recorded")" "0"

# ---- a kept buffer gives back nothing ------------------------------------------------
#
# A read inside a subtransaction below a statement that is still writing writes
# that statement's buffer and keeps it, reservation and all (#1360): a plpgsql
# EXCEPTION block that reads the table. If the block raises, the statement goes
# on: its next row takes the next number of the same reservation, and the flush
# after that row ends the reservation. Had the kept flush given back the tail, a
# writer in another session could take that number: two rows with one item
# pointer. The give-back rounds up to a block, so the collision shows only when
# the kept flush ends exactly on a block boundary: f(292) reads the table in a
# block that raises, with rows 1 to 291 buffered from a block-aligned reservation;
# f(293) waits on an advisory lock while another session writes five single-row
# transactions.
psql_run "DROP TABLE IF EXISTS kb; CREATE TABLE kb (id int, w text) USING pgcolumnar;"
psql_run "CREATE INDEX kb_id ON kb (id);"
psql_run "INSERT INTO kb VALUES (0, 'seed');"
psql_run "CREATE OR REPLACE FUNCTION kb_f(g int) RETURNS int LANGUAGE plpgsql AS \$\$
	BEGIN
		IF g = 292 THEN
			BEGIN PERFORM count(*) FROM kb; RAISE EXCEPTION 'kb'; EXCEPTION WHEN OTHERS THEN NULL; END;
		END IF;
		IF g = 293 THEN PERFORM pg_advisory_lock(2180); PERFORM pg_advisory_unlock(2180); END IF;
		RETURN g;
	END \$\$;"
KB_FIFO="$PGC_WORKDIR/kb.in"; mkfifo "$KB_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq < "$KB_FIFO" > /dev/null 2>&1 &
KB_HOLDER=$!
exec 7> "$KB_FIFO"
echo "SELECT pg_advisory_lock(2180);" >&7
for i in $(seq 1 100); do [ "$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2180 AND granted;")" = "1" ] && break; sleep 0.1; done
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq \
	-c "INSERT INTO kb SELECT kb_f(g), 'outer' FROM generate_series(1, 600) g;" > /dev/null 2>&1 &
KB_WRITER=$!
for i in $(seq 1 100); do [ "$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2180 AND NOT granted;")" = "1" ] && break; sleep 0.1; done
check "premise: the statement waits at f(293), after its kept flush" \
	"$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2180 AND NOT granted;")" "1"
psql_run "DO \$\$ BEGIN FOR i IN 1..5 LOOP INSERT INTO kb VALUES (1000 + i, 'other'); COMMIT; END LOOP; END \$\$;"
echo "SELECT pg_advisory_unlock(2180);" >&7
exec 7>&-
wait $KB_WRITER; wait $KB_HOLDER
check "premise: the statement committed its 600 rows" "$(q "SELECT count(*) FROM kb WHERE w = 'outer';")" "600"
check "a buffer kept after a flush under a savepoint gives back nothing: every row has its own item pointer" \
	"$(q "SELECT count(*) || '|' || count(DISTINCT ctid) FROM kb;")" "606|606"

# ---- a writer that flushes after another has reserved gives back nothing ----------------
#
# Writer A buffers a row and is held, by an AFTER ROW trigger waiting on an
# advisory lock, between its reservation and its flush. Writer B reserves after
# A and commits. When A flushes, B's reservation lies past A's, so A must give
# back nothing: had it moved the next row number back below B's reservation, the
# next writer's rows would run into B's row. stripe_row_limit 1000, the smallest,
# and a next writer of 1000 rows make that collision certain, not a race.
psql_run "DROP TABLE IF EXISTS rs; CREATE TABLE rs (id int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.set_options('rs', stripe_row_limit => 1000);"
psql_run "CREATE INDEX rs_id ON rs (id);"
psql_run "CREATE OR REPLACE FUNCTION rs_hold() RETURNS trigger LANGUAGE plpgsql AS \$\$
	BEGIN IF NEW.id = -1 THEN PERFORM pg_advisory_lock(2182); PERFORM pg_advisory_unlock(2182); END IF; RETURN NULL; END \$\$;"
psql_run "CREATE TRIGGER rs_hold AFTER INSERT ON rs FOR EACH ROW EXECUTE FUNCTION rs_hold();"
RS_FIFO="$PGC_WORKDIR/rs.in"; mkfifo "$RS_FIFO"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq < "$RS_FIFO" > /dev/null 2>&1 &
RS_HOLDER=$!
exec 8> "$RS_FIFO"
echo "SELECT pg_advisory_lock(2182);" >&8
for i in $(seq 1 100); do [ "$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2182 AND granted;")" = "1" ] && break; sleep 0.1; done
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq -c "INSERT INTO rs VALUES (-1);" > /dev/null 2>&1 &
RS_A=$!
for i in $(seq 1 100); do [ "$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2182 AND NOT granted;")" = "1" ] && break; sleep 0.1; done
check "premise: writer A waits between its reservation and its flush" \
	"$(q "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2182 AND NOT granted;")" "1"
psql_run "INSERT INTO rs VALUES (2);"
echo "SELECT pg_advisory_unlock(2182);" >&8
exec 8>&-
wait $RS_A; wait $RS_HOLDER
psql_run "INSERT INTO rs SELECT g FROM generate_series(1000, 1999) g;"
check "a writer whose flush comes after another writer's reservation gives back nothing: every row has its own item pointer" \
	"$(q "SELECT count(*) || '|' || count(DISTINCT ctid) FROM rs;")" "1002|1002"

# ---- concurrent writers ------------------------------------------------------------

psql_run "DROP TABLE IF EXISTS cw; CREATE TABLE cw (id int, w int) USING pgcolumnar;"
psql_run "CREATE INDEX cw_id ON cw (id);"
for w in 1 2 3; do
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq \
		-c "DO \$\$ BEGIN FOR i IN 1..300 LOOP INSERT INTO cw VALUES ($w * 100000 + i, $w); COMMIT; END LOOP; END \$\$;" &
done
wait
check "premise: three concurrent writers wrote 900 rows" "$(q "SELECT count(*) FROM cw;")" "900"
check "three concurrent single-row writers give every row its own item pointer" \
	"$(q "SELECT count(DISTINCT ctid) FROM cw;")" "900"
check "and an index scan returns exactly the rows a sequential scan does" \
	"$(q "SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
	      SET pgcolumnar.enable_index_fetch_penalty = off; SELECT count(*) || '|' || sum(id) FROM cw WHERE id > 0;" | tail -1)" \
	"$(q "SELECT count(*) || '|' || sum(id) FROM cw;")"

# ---- a new row never lands in an all-visible block ---------------------------------
#
# VACUUM marks a block all-visible only when every row number in it belongs to a
# committed row group, and an index-only scan then counts an index entry in such
# a block without reading the row. The table AM's insert paths clear the block's
# bit; the online rewrites (compact_rewrite, recluster) do not clear the blocks
# their new rows land in. A reservation starts at a free row number, which no
# all-visible block holds, and a give-back also rounds up to the next block, so
# the next writer's rows always start in a block that held no row. Each arm: a
# group with deletes (rows 1..1000), a clean group VACUUM marks all-visible, then
# a writer whose transaction stays open while a third session counts through an
# index-only scan. The count must be the committed rows only.

IOS="SET pgcolumnar.enable_custom_scan = off; SET enable_seqscan = off; SET enable_bitmapscan = off;
     SET pgcolumnar.enable_index_fetch_penalty = off;"
EXPORT_FILE="$PGC_WORKDIR/vt_src.parquet"

vm_arm() {	# vm_arm NAME WRITER_SQL
	local name=$1 writer=$2 last blk before got
	psql_run "DROP TABLE IF EXISTS vt; CREATE TABLE vt (id int, pad int) USING pgcolumnar;"
	psql_run "CREATE INDEX vt_id ON vt (id);"
	psql_run "INSERT INTO vt SELECT g, g FROM generate_series(1, 1000) g;"
	psql_run "DELETE FROM vt WHERE id % 2 = 0;"
	psql_run "INSERT INTO vt SELECT g, g FROM generate_series(2001, 3000) g;"
	settle_horizon; psql_run "VACUUM vt;"
	check "premise ($name): VACUUM marked blocks of the clean group all-visible" \
		"$(q "SELECT count(*) > 0 FROM (SELECT DISTINCT (ctid::text::point)[0]::int AS b FROM vt WHERE id > 2000) s
		      WHERE pgcolumnar.vm_is_visible('vt', b);")" "t"
	check "premise ($name): the count runs as an index-only scan" \
		"$(q "$IOS EXPLAIN (COSTS OFF) SELECT count(*) FROM vt WHERE id > 0;" | grep -c 'Index Only Scan')" "1"
	before="$(q "SELECT count(*) FROM vt;")"
	# In its own transaction the writer sees its own new rows: the ids it added, or
	# the rows whose item pointer it changed. It reports how many there are and how
	# many lie in a block marked all-visible.
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq -At -v ON_ERROR_STOP=1 \
		-c "BEGIN; CREATE TEMP TABLE vm_before ON COMMIT DROP AS SELECT id, ctid AS t FROM vt; $writer;
		    SELECT 'VMNEW ' || count(*) || ' ' || count(*) FILTER (WHERE pgcolumnar.vm_is_visible('vt', (n.ctid::text::point)[0]::int))
		      FROM vt n LEFT JOIN vm_before b USING (id) WHERE b.t IS DISTINCT FROM n.ctid;
		    SELECT pg_sleep(6) AS vm_arm_hold; COMMIT;" > "$PGC_WORKDIR/vm_arm.out" 2>&1 &
	local wpid=$!
	for i in $(seq 1 100); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%vm_arm_hold%' AND state = 'active' AND pid <> pg_backend_pid();")" = "1" ] && break
		sleep 0.1
	done
	got="$(q "$IOS SELECT count(*) FROM vt WHERE id > 0;" | tail -1)"
	wait $wpid; local wrc=$?
	check "premise ($name): the writer's transaction committed without an error" "$wrc" "0"
	check "$name with its transaction open: another session's index-only scan counts only the committed rows" "$got" "$before"
	vmnew="$(sed -n 's/^VMNEW \([0-9]*\) \([0-9]*\)$/\1 \2/p' "$PGC_WORKDIR/vm_arm.out")"
	check "premise ($name): the writer wrote new rows" \
		"$([ "${vmnew%% *}" -gt 0 ] 2>/dev/null && echo yes || echo "new rows: ${vmnew:-none}")" "yes"
	check "$name with its transaction open: none of the writer's new rows lies in a block marked all-visible" \
		"${vmnew#* }" "0"
}
psql_run "DROP TABLE IF EXISTS vt_src; CREATE TABLE vt_src (id int, pad int) USING pgcolumnar;"
psql_run "INSERT INTO vt_src SELECT g, g FROM generate_series(5001, 5100) g;"
psql_run "SELECT pgcolumnar.export_parquet('vt_src', '$EXPORT_FILE');"
vm_arm "an INSERT" "INSERT INTO vt SELECT g, g FROM generate_series(3001, 3100) g"
vm_arm "a COPY" "COPY vt FROM PROGRAM 'seq -f %g,0 4001 4100' WITH (FORMAT csv)"
vm_arm "an import_parquet" "SELECT pgcolumnar.import_parquet('vt', '$EXPORT_FILE')"
vm_arm "a compact_rewrite" "SELECT pgcolumnar.compact_rewrite('vt', 0.1, 0)"
vm_arm "a recluster" "SELECT pgcolumnar.recluster('vt', 'id')"

# ---- the test hook's limits ---------------------------------------------------------

psql_run "DROP TABLE IF EXISTS hk; CREATE TABLE hk (id int) USING pgcolumnar;"
psql_run "DROP TABLE IF EXISTS hk_heap; CREATE TABLE hk_heap (id int);"
psql_run "DROP ROLE IF EXISTS rn_nosu; CREATE ROLE rn_nosu;"
psql_run "GRANT USAGE ON SCHEMA pgcolumnar TO rn_nosu; GRANT EXECUTE ON FUNCTION pgcolumnar.reserve_row_numbers_test(regclass, bigint) TO rn_nosu;"
hook_err() {	# hook_err SQL -> "ok" or "SQLSTATE: message"
	local out
	out=$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -c "$1" 2>&1)
	case "$out" in *ERROR:*) sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): \(.*\)$/\1: \2/p' <<<"$out" | head -1 ;; *) echo ok ;; esac
}
check "the test hook refuses a role that is not superuser even with EXECUTE granted (42501)" \
	"$(hook_err "SET ROLE rn_nosu; SELECT pgcolumnar.reserve_row_numbers_test('hk', 5000);")" \
	"42501: pgcolumnar.reserve_row_numbers_test is a test hook and requires superuser"
check "the test hook moves the next row number forward, and the next row lands there" \
	"$(hook_err "SELECT pgcolumnar.reserve_row_numbers_test('hk', 5000);")|$(q "INSERT INTO hk VALUES (1) RETURNING $RN;" | head -1)" "ok|5000"
check "the test hook refuses to move the next row number backward (22023)" \
	"$(hook_err "SELECT pgcolumnar.reserve_row_numbers_test('hk', 100);" | cut -d: -f1)" "22023"
check "the test hook refuses a table that is not columnar (42809)" \
	"$(hook_err "SELECT pgcolumnar.reserve_row_numbers_test('hk_heap', 5000);" | cut -d: -f1)" "42809"
check "the test hook refuses a next row number past the end of the row-number space (22003)" \
	"$(hook_err "SELECT pgcolumnar.reserve_row_numbers_test('hk', 1249835482846);" | cut -d: -f1)" "22003"

# ---- a crash after a give-back ----------------------------------------------------

psql_run "DROP TABLE IF EXISTS cr; CREATE TABLE cr (id int) USING pgcolumnar;"
psql_run "CREATE INDEX cr_id ON cr (id);"
psql_run "DO \$\$ BEGIN FOR i IN 1..10 LOOP INSERT INTO cr VALUES (i); COMMIT; END LOOP; END \$\$;"
CR_BEFORE="$(q "SELECT string_agg($RN::text, ',' ORDER BY id) FROM cr;")"
pm="$(head -1 "$PGC_PGDATA/postmaster.pid" 2>/dev/null || true)"
[ -n "$pm" ] && { kill -9 -"$pm" 2>/dev/null || kill -9 "$pm" 2>/dev/null || true; }
for i in $(seq 1 100); do { [ -n "$pm" ] && kill -0 "$pm" 2>/dev/null; } || break; sleep 0.1; done
sleep 1
for attempt in 1 2 3 4 5 6; do
	pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1 && break
	sleep 2
done
check "premise: the server came back after the crash" "$(q "SELECT 1;")" "1"
check "after the crash the committed rows keep their row numbers" \
	"$(q "SELECT string_agg($RN::text, ',' ORDER BY id) FROM cr;")" "$CR_BEFORE"
psql_run "INSERT INTO cr VALUES (11);"
check "the first row after the crash lands where the committed give-backs left the next row number, 2910" \
	"$(q "SELECT $RN FROM cr WHERE id = 11;")" "2910"
psql_run "DO \$\$ BEGIN FOR i IN 12..20 LOOP INSERT INTO cr VALUES (i); COMMIT; END LOOP; END \$\$;"
check "and rows written after the crash take new item pointers, none a committed row's" \
	"$(q "SELECT count(*) || '|' || count(DISTINCT ctid) FROM cr;")" "20|20"

# A transaction whose statement flushed and gave back, killed before COMMIT: the
# row numbers it handed out (its index entries are dead, not gone) must not be
# handed out again after recovery.
psql_run "DROP TABLE IF EXISTS ca; CREATE TABLE ca (id int) USING pgcolumnar;"
psql_run "CREATE INDEX ca_id ON ca (id);"
psql_run "INSERT INTO ca VALUES (1);"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Xq \
	-c "BEGIN; INSERT INTO ca SELECT g FROM generate_series(100, 104) g; SELECT pg_sleep(60) AS ca_hold; COMMIT;" >/dev/null 2>&1 &
for i in $(seq 1 100); do
	[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%ca_hold%' AND state = 'active' AND pid <> pg_backend_pid();")" = "1" ] && break
	sleep 0.1
done
psql_run "CHECKPOINT;"
pm="$(head -1 "$PGC_PGDATA/postmaster.pid" 2>/dev/null || true)"
[ -n "$pm" ] && { kill -9 -"$pm" 2>/dev/null || kill -9 "$pm" 2>/dev/null || true; }
for i in $(seq 1 100); do { [ -n "$pm" ] && kill -0 "$pm" 2>/dev/null; } || break; sleep 0.1; done
wait 2>/dev/null
sleep 1
for attempt in 1 2 3 4 5 6; do
	pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1 && break
	sleep 2
done
check "premise: the server came back after the crash that killed an open writer" "$(q "SELECT 1;")" "1"
psql_run "DO \$\$ BEGIN FOR i IN 200..230 LOOP INSERT INTO ca VALUES (i); COMMIT; END LOOP; END \$\$;"
check "after the crash, rows written later take item pointers no other row has" \
	"$(q "SELECT count(*) || '|' || count(DISTINCT ctid) FROM ca;")" "32|32"
check "and every index entry leads to at most one live row: the index finds 32 rows and none of the killed writer's keys" \
	"$(q "$IOS SELECT count(*) || '|' || count(*) FILTER (WHERE id BETWEEN 100 AND 104) FROM ca WHERE id > 0;" | tail -1)" "32|0"

# The test hook's move survives a crash right after it: the calling transaction
# has no xid, so its commit flushes no WAL, and the hook flushes its own.
psql_run "DROP TABLE IF EXISTS hc; CREATE TABLE hc (id int) USING pgcolumnar;"
psql_run "SELECT pgcolumnar.reserve_row_numbers_test('hc', 5000);"
pm="$(head -1 "$PGC_PGDATA/postmaster.pid" 2>/dev/null || true)"
[ -n "$pm" ] && { kill -9 -"$pm" 2>/dev/null || kill -9 "$pm" 2>/dev/null || true; }
for i in $(seq 1 100); do { [ -n "$pm" ] && kill -0 "$pm" 2>/dev/null; } || break; sleep 0.1; done
sleep 1
for attempt in 1 2 3 4 5 6; do
	pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1 && break
	sleep 2
done
check "premise: the server came back after the crash right after the test hook" "$(q "SELECT 1;")" "1"
check "the test hook's move survives a crash right after it: the next row lands at 5000" \
	"$(q "INSERT INTO hc VALUES (1) RETURNING $RN;" | head -1)" "5000"

pgc_summary
