#!/usr/bin/env bash
#
# pgColumnar: VACUUM FULL and CLUSTER rewrite a columnar table (#2103).
#
# The table access method's relation_copy_for_cluster callback raised
# "columnar: CLUSTER and VACUUM FULL are not supported yet" (REPACK too, on 19).
# So `vacuumdb --full` stopped at the first columnar table it reached and left
# every relation after it unvacuumed, and `clusterdb` failed once a columnar
# table had a clustered index.
#
# Core does the outside of the job for every access method: it makes an empty
# transient (make_new_heap, a fresh storage id for a columnar table), asks the
# callback to copy the live rows into it, in an index's order for CLUSTER, swaps
# the two relations' files, rebuilds the indexes and drops the transient, which
# then holds the old file. The callback now copies the rows the way
# pgcolumnar.vacuum rewrites them. These arms assert, from the outside:
#
#   - VACUUM FULL keeps the rows (md5 against a heap copy with the same history),
#     drops the deleted ones, shrinks the file, reports the counts core prints,
#     and lays out the row groups pgcolumnar.vacuum lays out;
#   - CLUSTER stores the rows in the index's order, so a range query on the key
#     reads fewer row groups, for a btree index ascending or descending and for
#     a GiST index;
#   - the indexes and a projection work after both, and a UNIQUE index refuses;
#   - vacuumdb --full and clusterdb finish on a database holding both kinds;
#   - a CLUSTER inside a transaction rolls back cleanly, and a VACUUM FULL or
#     CLUSTER that fails part way leaves the table as it was;
#   - a REPEATABLE READ snapshot older than the rewrite raises 40001, where heap
#     keeps serving the old rows. A row group has one xmin for all its rows, so
#     heap's answer cannot be matched; this is pgcolumnar.vacuum's answer (#2298);
#   - an immediate stop after the rewrite loses nothing.
#
# REPACK, on 19, is test/native_repack.sh.
#
# The pytest twin is test/pytest/test_vacuum_full.py, with the same check names.
#
# Usage:  test/vacuum_full.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

VF_OPTS="-c statement_timeout=60s -c lock_timeout=30s"

# "ok", or the SQLSTATE the statement failed with. $2: PGOPTIONS for the session.
state() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="${2:-}" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -X -At -v VERBOSITY=sqlstate -v ON_ERROR_STOP=1 -c "$1" 2>&1)" && { echo ok; return; }
	sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
}

# a multi-statement script in one session, values only, errors shown
qx() {
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -q -At -v ON_ERROR_STOP=1 -c "$1" 2>&1
}

md5_sql() { echo "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM $1 t"; }
md5_of() { q "$(md5_sql "$1")"; }
sid_of() { q "SELECT pgcolumnar.get_storage_id('$1')"; }
rfn_of() { q "SELECT relfilenode FROM pg_class WHERE oid = '$1'::regclass"; }
groups_of() { q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = $1"; }
deleted_of() { q "SELECT coalesce(sum(deleted_count), 0) FROM pgcolumnar.delete_vector WHERE storage_id = $1"; }
# rows whose key is lower than the row stored before them, in storage (ctid) order
inversions() { q "SELECT count(*) FROM (SELECT $2 AS k, lag($2) OVER (ORDER BY ctid) AS p FROM $1) s WHERE p > k"; }
# "read/total" chunk groups of a filtered count, from EXPLAIN ANALYZE
groups_read() {
	local plan
	plan="$(qx "SET enable_indexscan = off; SET enable_bitmapscan = off; EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) $1")"
	echo "$(sed -n 's/^.*Columnar Chunk Groups Read: \([0-9]*\).*$/\1/p' <<<"$plan" | head -1)/$(sed -n 's/^.*Columnar Chunk Groups Total: \([0-9]*\).*$/\1/p' <<<"$plan" | head -1)"
}
# "yes" when the plan of $1, with sequential and custom scans off, reads an index
index_used() {
	local plan
	plan="$(qx "SET enable_seqscan = off; SET pgcolumnar.enable_custom_scan = off; EXPLAIN (COSTS OFF) $1")"
	grep -qE 'Index (Only )?Scan|Bitmap Index Scan' <<<"$plan" && echo yes || echo "no: $(tr '\n' ' ' <<<"$plan")"
}
by_index() { qx "SET enable_seqscan = off; SET pgcolumnar.enable_custom_scan = off; $1"; }

# --- 1. VACUUM FULL on a multi-group table with deletes and updates ----------
#
# 12000 rows at stripe_row_limit 1000, a column dropped, every third row deleted
# and every fifth of the rest updated: 8000 live rows, 5600 dead versions. The
# heap copy and the pgcolumnar.vacuum copy get the same history.

for t in vf_t vf_h vf_v; do
	am=pgcolumnar; [ "$t" = vf_h ] && am=heap
	psql_run "CREATE TABLE $t (id int, x int, junk text, v text) USING $am;" >/dev/null
	[ "$am" = pgcolumnar ] && psql_run "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO $t SELECT g, (g * 7919) % 12000, 'j', 'v' || g FROM generate_series(1, 12000) g;
		ALTER TABLE $t DROP COLUMN junk;
		DELETE FROM $t WHERE id % 3 = 0;
		UPDATE $t SET v = v || '-u' WHERE id % 5 = 0;
		CREATE UNIQUE INDEX ${t}_id ON $t (id);
		CREATE INDEX ${t}_x ON $t (x);" >/dev/null
done

sid0="$(sid_of vf_t)"
check "premise: the table spans 14 row groups holding 5600 dead row versions, and 8000 live rows" \
	"$(groups_of "$sid0")|$(deleted_of "$sid0")|$(q "SELECT count(*) FROM vf_t")" "14|5600|8000"
check "premise: the heap copy holds the same rows" "$(md5_of vf_h)" "$(md5_of vf_t)"

size0="$(q "SELECT pg_relation_size('vf_t')")"
rfn0="$(rfn_of vf_t)"
vout="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
	-X -At -v ON_ERROR_STOP=1 -c "VACUUM (FULL, VERBOSE) vf_t" 2>&1)"
vrc=$?
sed 's/^/  -- /' <<<"$vout"
check "VACUUM FULL on a columnar table succeeds and reads the same rows as its heap copy" \
	"$([ "$vrc" = 0 ] && echo ok || echo "rc=$vrc")|$(md5_of vf_t)" "ok|$(md5_of vf_h)"
sid1="$(sid_of vf_t)"
check "VACUUM FULL gives the table a new file and a new storage id, and its storage row names the table" \
	"$([ "$(rfn_of vf_t)" != "$rfn0" ] && echo new || echo "same:$rfn0")|$([ -n "$sid1" ] && [ "$sid1" != "$sid0" ] && echo new || echo "same:$sid0->$sid1")|$(q "SELECT (relation_oid = 'vf_t'::regclass)::int FROM pgcolumnar.storage WHERE storage_id = $sid1")" \
	"new|new|1"
check "VACUUM FULL leaves no dead row version and keeps the table's stripe_row_limit" \
	"$(deleted_of "$sid1")|$(groups_of "$sid1")|$(q "SELECT coalesce(sum(row_count), 0) FROM pgcolumnar.row_group WHERE storage_id = $sid1")" \
	"0|8|8000"
size1="$(q "SELECT pg_relation_size('vf_t')")"
check "VACUUM FULL shrinks the table's file" \
	"$([ -n "$size1" ] && [ -n "$size0" ] && [ "$size1" -lt "$size0" ] && echo smaller || echo "not smaller: $size0 -> $size1 bytes")" "smaller"
check "VACUUM FULL VERBOSE reports the 5600 dead versions as removable and the 8000 live rows, and reltuples is 8000" \
	"$(sed -n 's/^.*found \([0-9]*\) removable, \([0-9]*\) nonremovable.*$/\1|\2/p' <<<"$vout" | head -1)|$(q "SELECT reltuples::bigint FROM pg_class WHERE oid = 'vf_t'::regclass")" \
	"5600|8000|8000"
check "VACUUM FULL drops the old storage's catalog rows at commit" \
	"$(groups_of "$sid0")|$(deleted_of "$sid0")|$(q "SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = $sid0")" "0|0|0"
check "VACUUM FULL leaves relfrozenxid at 0, as pgcolumnar.vacuum does" \
	"$(q "SELECT relfrozenxid FROM pg_class WHERE oid = 'vf_t'::regclass")" "0"
psql_run "SELECT pgcolumnar.vacuum('vf_v');" >/dev/null
LAYOUT="SELECT string_agg(row_count::text, ',' ORDER BY group_number) FROM pgcolumnar.row_group WHERE storage_id = %s"
check "VACUUM FULL lays out the same row groups and rows as pgcolumnar.vacuum" \
	"$(q "$(printf "$LAYOUT" "$(sid_of vf_t)")")|$(md5_of vf_t)" "$(q "$(printf "$LAYOUT" "$(sid_of vf_v)")")|$(md5_of vf_v)"

# --- 2. CLUSTER USING an index -----------------------------------------------

RANGE_X="SELECT count(*) FROM vf_t WHERE x BETWEEN 3000 AND 3499"
check "premise: before CLUSTER the rows are not in x order, and a range query on x reads every row group" \
	"$([ "$(inversions vf_t x)" -gt 0 ] && echo unordered || echo "ordered:$(inversions vf_t x)")|$(awk -F/ '{ print ($1 != "" && $1 == $2) ? "every" : "read " $0 }' <<<"$(groups_read "$RANGE_X")")" \
	"unordered|every"
rfn1="$(rfn_of vf_t)"
check "CLUSTER USING an index succeeds and reads the same rows as the heap copy" \
	"$(state "CLUSTER vf_t USING vf_t_x")|$([ "$(rfn_of vf_t)" != "$rfn1" ] && echo rewritten || echo "not rewritten")|$(md5_of vf_t)" \
	"ok|rewritten|$(md5_of vf_h)"
check "after CLUSTER the rows are stored in the index's order" "$(inversions vf_t x)" "0"
gr="$(groups_read "$RANGE_X")"
check "after CLUSTER the zone maps prune a range query on the key: it reads at most 2 of 8 row groups" \
	"$(awk -F/ '{ print ($1 != "" && $1 <= 2 && $2 == 8) ? "pruned" : "read " $0 }' <<<"$gr")" "pruned"
check "CLUSTER marks the index clustered" \
	"$(q "SELECT string_agg(c.relname || '=' || i.indisclustered, ',' ORDER BY c.relname) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = 'vf_t'::regclass")" \
	"vf_t_id=false,vf_t_x=true"

psql_run "CREATE INDEX vf_t_xd ON vf_t (x DESC);" >/dev/null
check "CLUSTER USING a descending index stores the rows in descending order" \
	"$(state "CLUSTER vf_t USING vf_t_xd")|$(inversions vf_t "(-x)")|$(md5_of vf_t)" "ok|0|$(md5_of vf_h)"
check "ALTER TABLE ... CLUSTER ON then a bare CLUSTER uses the marked index" \
	"$(state "ALTER TABLE vf_t CLUSTER ON vf_t_x")|$(state "CLUSTER vf_t")|$(inversions vf_t x)|$(md5_of vf_t)" "ok|ok|0|$(md5_of vf_h)"
psql_run "DROP INDEX vf_t_xd;" >/dev/null

psql_run "CREATE TABLE vf_g (p point, a int) USING pgcolumnar;
	INSERT INTO vf_g SELECT point(g % 97, g % 89), g FROM generate_series(1, 3000) g;
	DELETE FROM vf_g WHERE a % 4 = 0;
	CREATE INDEX vf_g_p ON vf_g USING gist (p);" >/dev/null
g_md5="$(q "SELECT md5(string_agg(a::text, ',' ORDER BY a)) FROM vf_g")"
check "CLUSTER USING a GiST index succeeds and keeps the rows" \
	"$(state "CLUSTER vf_g USING vf_g_p")|$(q "SELECT count(*) FROM vf_g")|$(q "SELECT md5(string_agg(a::text, ',' ORDER BY a)) FROM vf_g")" \
	"ok|2250|$g_md5"

# --- 3. indexes after both ---------------------------------------------------

RANGE="SELECT count(*) || '|' || sum(id) FROM %s WHERE x BETWEEN 1000 AND 1500"
check "after VACUUM FULL and CLUSTER every index is valid, and an index scan finds the rows heap finds" \
	"$(q "SELECT bool_and(indisvalid AND indisready)::text FROM pg_index WHERE indrelid = 'vf_t'::regclass")|$(index_used "$(printf "$RANGE" vf_t)")|$(by_index "$(printf "$RANGE" vf_t)")" \
	"true|yes|$(q "$(printf "$RANGE" vf_h)")"
check "the UNIQUE index still refuses a duplicate key, and takes a new one" \
	"$(state "INSERT INTO vf_t (id, x, v) VALUES (1, -1, 'dup')")|$(state "INSERT INTO vf_t (id, x, v) VALUES (12001, -1, 'new')")|$(q "SELECT count(*) FROM vf_t WHERE id IN (1, 12001)")" \
	"23505|ok|2"
psql_run "DELETE FROM vf_t WHERE id = 12001;" >/dev/null

# --- 4. a projection ---------------------------------------------------------

PROJ_MD5="SELECT md5(string_agg(x::text, '' ORDER BY x::text)) FROM pgcolumnar.read_projection('vf_p', 'vf_pp') x"
PROJ_N="SELECT count(*) FROM pgcolumnar.read_projection('vf_p', 'vf_pp')"
OLD_ROWS="SELECT (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id IN (%s, %s))
	+ (SELECT count(*) FROM pgcolumnar.projection WHERE storage_id = %s)"
psql_run "CREATE TABLE vf_p (id int, a int, b text) USING pgcolumnar;
	SELECT pgcolumnar.add_projection('vf_p', 'vf_pp', ARRAY['a', 'b'], ARRAY['a']);
	INSERT INTO vf_p SELECT g, g % 50, 'b' || g FROM generate_series(1, 20000) g;
	DELETE FROM vf_p WHERE id % 4 = 0;
	CREATE INDEX vf_p_id ON vf_p (id);" >/dev/null
proj_md5="$(q "$PROJ_MD5")"
p_sid="$(sid_of vf_p)"
p_psid="$(q "SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = $p_sid AND name = 'vf_pp'")"
check "premise: the projection reads the table's 15000 live rows" \
	"$(q "$PROJ_N")|$([ ${#proj_md5} = 32 ] && echo hashed || echo "no md5: $proj_md5")|$([ -n "$p_psid" ] && echo recorded || echo unrecorded)" \
	"15000|hashed|recorded"
check "a projection reads the same rows after VACUUM FULL" \
	"$(state "VACUUM FULL vf_p")|$(q "$PROJ_N")|$(q "$PROJ_MD5")" "ok|15000|$proj_md5"
check "VACUUM FULL drops the old storage and projection catalog rows at commit" \
	"$(q "$(printf "$OLD_ROWS" "$p_sid" "$p_psid" "$p_sid")")" "0"
check "a projection reads the same rows after CLUSTER" \
	"$(state "CLUSTER vf_p USING vf_p_id")|$(q "$PROJ_N")|$(q "$PROJ_MD5")" "ok|15000|$proj_md5"
psql_run "INSERT INTO vf_p SELECT g, g % 50, 'b' || g FROM generate_series(20001, 20100) g;" >/dev/null
check "and the projection takes rows written after the rewrite" \
	"$(q "$PROJ_N")|$(q "SELECT count(*) FROM vf_p")" "15100|15100"

# --- 5. vacuumdb --full and clusterdb ----------------------------------------

psql_admin "CREATE DATABASE vf_tools;" >/dev/null
tq() { env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d vf_tools -X -At -c "$1" 2>/dev/null || true; }
tq "CREATE EXTENSION pgcolumnar;
	CREATE TABLE a_heap (id int, v text);
	INSERT INTO a_heap SELECT g, 'h' || g FROM generate_series(1, 3000) g;
	DELETE FROM a_heap WHERE id % 2 = 0;
	CREATE TABLE b_col (id int, v text) USING pgcolumnar;
	INSERT INTO b_col SELECT g, 'c' || g FROM generate_series(1, 3000) g;
	DELETE FROM b_col WHERE id % 2 = 0;
	CREATE TABLE c_heap (id int);
	INSERT INTO c_heap SELECT generate_series(1, 1000);
	DELETE FROM c_heap WHERE id % 2 = 0;
	CREATE TABLE d_col (id int, k int) USING pgcolumnar;
	INSERT INTO d_col SELECT g, (g * 37) % 3000 FROM generate_series(1, 3000) g;
	CREATE INDEX d_col_k ON d_col (k);" >/dev/null
TRFN="SELECT string_agg(relname || '=' || relfilenode, ',' ORDER BY relname) FROM pg_class WHERE relname IN ('a_heap', 'b_col', 'c_heap', 'd_col')"
before="$(tq "$TRFN")"
vout="$(env PATH="$PGC_BINDIR:$PATH" vacuumdb -h 127.0.0.1 -p "$PGC_PORT" -U postgres --full -d vf_tools 2>&1)"
vrc=$?
sed 's/^/  -- /' <<<"$vout"
after="$(tq "$TRFN")"
changed="$(for r in a_heap b_col c_heap d_col; do b="$(tr ',' '\n' <<<"$before" | grep "^$r=")"; a="$(tr ',' '\n' <<<"$after" | grep "^$r=")"; [ -n "$a" ] && [ "$a" != "$b" ] && printf '%s ' "$r"; done)"
check "vacuumdb --full completes on a database holding columnar and heap tables, and rewrites every one" \
	"rc=$vrc|$changed|$(tq "SELECT count(*) || '/' || sum(id) FROM b_col")" "rc=0|a_heap b_col c_heap d_col |1500/2250000"

tq "ALTER TABLE d_col CLUSTER ON d_col_k;" >/dev/null
d_rfn="$(tq "SELECT relfilenode FROM pg_class WHERE relname = 'd_col'")"
cout="$(env PATH="$PGC_BINDIR:$PATH" clusterdb -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d vf_tools 2>&1)"
crc=$?
sed 's/^/  -- /' <<<"$cout"
check "clusterdb completes on a database holding a columnar table with a clustered index, and orders it" \
	"rc=$crc|$([ "$(tq "SELECT relfilenode FROM pg_class WHERE relname = 'd_col'")" != "$d_rfn" ] && echo rewritten || echo "not rewritten")|$(tq "SELECT count(*) FROM (SELECT k, lag(k) OVER (ORDER BY ctid) AS p FROM d_col) s WHERE p > k")|$(tq "SELECT count(*) || '/' || sum(id) FROM d_col")" \
	"rc=0|rewritten|0|3000/4501500"

# --- 6. transactions, rollback and failures part way -------------------------

psql_run "CREATE TABLE vf_r (id int, k int) USING pgcolumnar;
	SELECT pgcolumnar.set_options('vf_r', stripe_row_limit => 1000);
	INSERT INTO vf_r SELECT g, (g * 31) % 5000 FROM generate_series(1, 5000) g;
	DELETE FROM vf_r WHERE id % 5 = 0;
	CREATE INDEX vf_r_k ON vf_r (k);
	CREATE FUNCTION vf_fail(int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$\$
	BEGIN
		IF current_setting('vf.fail', true) = 'on' THEN RAISE EXCEPTION 'vf: injected failure'; END IF;
		RETURN \$1;
	END \$\$;
	CREATE INDEX vf_r_f ON vf_r (vf_fail(id));" >/dev/null
# "storage id|row groups|dead versions|catalog storage rows|md5" of vf_r
r_state() { local s; s="$(sid_of vf_r)"; echo "$s|$(groups_of "$s")|$(deleted_of "$s")|$(q "SELECT count(*) FROM pgcolumnar.storage")|$(md5_of vf_r)"; }
r0="$(r_state)"
r_sid0="$(sid_of vf_r)"
check "control: VACUUM FULL inside a transaction block is refused with 25001, as on heap" \
	"$(state "BEGIN; VACUUM FULL vf_r; COMMIT;")|$(r_state)" "25001|$r0"
inside="$(qx "BEGIN; CLUSTER vf_r USING vf_r_k; SELECT (pgcolumnar.get_storage_id('vf_r') <> $r_sid0)::int || '/' || count(*) FROM vf_r; ROLLBACK;")"
check "CLUSTER of one table runs inside a transaction block, and ROLLBACK restores its storage, catalog rows and rows" \
	"$inside|$(r_state)" "1/4000|$r0"
check "a VACUUM FULL that fails after the swap, in the index rebuild, leaves the table as it was" \
	"$(state "VACUUM FULL vf_r" "-c vf.fail=on")|$(r_state)" "P0001|$r0"
psql_run "DROP INDEX vf_r_f; CREATE INDEX vf_r_f ON vf_r (vf_fail(k));" >/dev/null
r0="$(r_state)"
check "a CLUSTER that fails part way through its sort leaves the table as it was" \
	"$(state "CLUSTER vf_r USING vf_r_f" "-c vf.fail=on")|$(r_state)" "P0001|$r0"
# 5000 stored rows with 1000 deleted, then 80 more deleted and 500 inserted in the
# CLUSTER's own transaction. The DELETE reads the table, which writes out what was
# buffered before it, so the INSERT goes last: its rows are still buffered when
# CLUSTER starts. 5500 stored, 4420 live.
cout="$(qx "BEGIN; DELETE FROM vf_r WHERE id BETWEEN 1 AND 100;
	INSERT INTO vf_r SELECT g, g FROM generate_series(5001, 5500) g;
	CLUSTER (VERBOSE) vf_r USING vf_r_k; COMMIT;")"
sed 's/^/  -- /' <<<"$cout"
check "CLUSTER keeps the rows its own transaction inserted and deleted before it, and counts them" \
	"$(q "SELECT count(*) || '/' || sum(id) FROM vf_r")|$(inversions vf_r k)|$(sed -n 's/^.*found \([0-9]*\) removable, \([0-9]*\) nonremovable.*$/\1|\2/p' <<<"$cout" | head -1)" \
	"$(q "SELECT count(*) || '/' || sum(g) FROM generate_series(101, 5500) g WHERE g > 5000 OR g % 5 <> 0")|0|1080|4420"
psql_run "CREATE FUNCTION vf_noop() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN RETURN NULL; END \$\$;
	CREATE CONSTRAINT TRIGGER vf_r_deferred AFTER INSERT ON vf_r DEFERRABLE INITIALLY DEFERRED
		FOR EACH ROW EXECUTE FUNCTION vf_noop();" >/dev/null
check "control: CLUSTER with a deferred trigger event pending on the table is refused with 55006, as on heap" \
	"$(state "BEGIN; INSERT INTO vf_r VALUES (-1, -1); CLUSTER vf_r USING vf_r_k; COMMIT;")" "55006"

# --- 7. snapshots older than the rewrite -------------------------------------
#
# Session A takes a REPEATABLE READ snapshot touching only vf_other, the rewrite
# commits in another session, then A reads the table. Heap keeps the rows A saw.

VF_MSG='could not read table "%s": it was rewritten after this transaction'"'"'s snapshot'
psql_run "CREATE TABLE vf_other (x int);" >/dev/null
os_open() {
	rm -f "$PGC_WORKDIR/os_$1.in"; mkfifo "$PGC_WORKDIR/os_$1.in"; : > "$PGC_WORKDIR/os_$1.out"
	(
		for v in ${!os_fd_@}; do n="${!v}"; exec {n}>&-; done 2>/dev/null
		exec timeout -s KILL 120 env PATH="$PGC_BINDIR:$PATH" PGOPTIONS="$VF_OPTS" psql -X -h 127.0.0.1 \
			-p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq -v VERBOSITY=verbose -f "$PGC_WORKDIR/os_$1.in" \
			>> "$PGC_WORKDIR/os_$1.out" 2>&1
	) &
	eval "os_pid_$1=\$!"
	eval "exec {os_fd_$1}>\"\$PGC_WORKDIR/os_$1.in\""
}
os_send() { local fd; eval "fd=\$os_fd_$1"; printf '%s\n' "$2" >&"$fd"; }
os_close() { local fd; eval "fd=\$os_fd_$1"; exec {fd}>&-; unset "os_fd_$1"; eval "wait \$os_pid_$1" 2>/dev/null; }
os_ask() {	# os_ask NAME TOKEN SQL -> "ok|<value>" or "<SQLSTATE>|<message>"
	local out="$PGC_WORKDIR/os_$1.out" n i line
	n="$(wc -l < "$out")"
	os_send "$1" "$3;"
	for i in $(seq 1 400); do
		line="$(tail -n +"$((n + 1))" "$out" | sed 's/^psql:[^ ]*: //' | grep -E "^($2=|ERROR:)" | head -1)"
		if [ -n "$line" ]; then
			case "$line" in
				ERROR:*) sed 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\):[[:space:]]*/\1|/' <<<"$line" ;;
				*) echo "ok|${line#"$2="}" ;;
			esac
			return
		fi
		sleep 0.05
	done
	echo "no answer ($2)"
}
os_snap() {
	os_open "$1"
	os_send "$1" "BEGIN ISOLATION LEVEL REPEATABLE READ;"
	os_ask "$1" S "SELECT 'S=' || count(*) FROM vf_other" > /dev/null
}
os_rows() { echo "SELECT count(*) || '|' || coalesce(md5(string_agg(a || ':' || c, ',' ORDER BY a)), '-') FROM $1"; }
os_mk() {	# os_mk TBL AM
	psql_run "CREATE TABLE $1 (a int, c int) USING $2;
		INSERT INTO $1 SELECT g, g % 100 FROM generate_series(1, 3000) g;
		CREATE INDEX ${1}_a ON $1 (a);
		DELETE FROM $1 WHERE a % 3 = 0;" >/dev/null
}
# os_arm TBL VERB -> what A's snapshot reads of TBL after VERB committed elsewhere
os_arm() {
	local got
	os_snap a
	PGOPTIONS="$VF_OPTS" psql_run "$2" >/dev/null
	got="$(os_ask a R "SELECT 'R=' || ($(os_rows "$1"))")"
	os_send a "ROLLBACK;"
	os_close a
	echo "$got"
}

os_mk vf_os_h heap; os_h="$(q "$(os_rows vf_os_h)")"
check "heap control: a REPEATABLE READ snapshot taken before VACUUM FULL still reads the rows it saw" \
	"$(os_arm vf_os_h "VACUUM FULL vf_os_h")" "ok|$os_h"
os_mk vf_os_v pgcolumnar
check "a REPEATABLE READ snapshot taken before VACUUM FULL raises 40001 instead of reading the rewritten table" \
	"$(os_arm vf_os_v "VACUUM FULL vf_os_v")" "40001|$(printf "$VF_MSG" vf_os_v)"
check "a snapshot taken after VACUUM FULL commits reads every row" "$(q "$(os_rows vf_os_v)")" "$os_h"
os_mk vf_os_c pgcolumnar
check "a REPEATABLE READ snapshot taken before CLUSTER raises 40001 instead of reading the rewritten table" \
	"$(os_arm vf_os_c "CLUSTER vf_os_c USING vf_os_c_a")" "40001|$(printf "$VF_MSG" vf_os_c)"
check "a snapshot taken after CLUSTER commits reads every row" "$(q "$(os_rows vf_os_c)")" "$os_h"

# CLUSTER run by a REPEATABLE READ transaction after another session inserted:
# the rewrite would show the transaction a row its snapshot does not see (#2167).
os_mk vf_os_rr pgcolumnar
os_snap a
psql_run "INSERT INTO vf_os_rr VALUES (5000, 1);" >/dev/null
rr="$(os_ask a R "CLUSTER vf_os_rr USING vf_os_rr_a; SELECT 'R=' || count(*) FROM vf_os_rr")"
os_send a "ROLLBACK;"
os_close a
check "CLUSTER in a REPEATABLE READ transaction whose snapshot predates another session's insert raises 40001" \
	"$(cut -d'|' -f1 <<<"$rr")|$(q "SELECT count(*) FROM vf_os_rr")" "40001|2001"

# --- 8. an immediate stop after the rewrite ----------------------------------

psql_run "CREATE TABLE vf_c (id int, k int, v text) USING pgcolumnar;
	SELECT pgcolumnar.set_options('vf_c', stripe_row_limit => 2000);
	INSERT INTO vf_c SELECT g, (g * 13) % 10000, 'c' || g FROM generate_series(1, 10000) g;
	DELETE FROM vf_c WHERE id % 4 = 0;
	CREATE INDEX vf_c_k ON vf_c (k);" >/dev/null
c_md5="$(md5_of vf_c)"
redo_count() { pgc_pg "grep -c 'database system was not properly shut down' '$PGC_LOGFILE'" 2>/dev/null || true; }
redo_before="$(redo_count)"
done_vf="$(state "VACUUM FULL vf_c")|$(state "CLUSTER vf_c USING vf_c_k")"
pgc_pg "pg_ctl -D '$PGC_PGDATA' stop -m immediate -w" >/dev/null 2>&1
for _a in 1 2 3 4 5 6; do
	pgc_pg "pg_ctl -D '$PGC_PGDATA' -l '$PGC_LOGFILE' start -w" >/dev/null 2>&1 && break
	sleep 2
done
check "premise: the restart ran crash recovery" \
	"$([ "$(redo_count)" -gt "${redo_before:-0}" ] && echo recovered || echo "no recovery: $redo_before -> $(redo_count)")" \
	"recovered"
CRANGE="SELECT count(*) || '|' || sum(id) FROM vf_c WHERE k BETWEEN 100 AND 900"
check "after an immediate stop and restart the table VACUUM FULL and CLUSTER rewrote reads the same rows, by index too" \
	"$done_vf|$(md5_of vf_c)|$(inversions vf_c k)|$(by_index "$CRANGE")" \
	"ok|ok|$c_md5|0|$(q "SELECT count(*) || '|' || sum(g) FROM generate_series(1, 10000) g WHERE g % 4 <> 0 AND (g * 13) % 10000 BETWEEN 100 AND 900")"

pgc_summary
