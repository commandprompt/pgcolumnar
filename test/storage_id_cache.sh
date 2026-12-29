#!/usr/bin/env bash
#
# Each backend caches a table's storage id (#2518). PgColumnarStorageId read the
# metapage through the buffer manager on every call, and a DELETE called it
# several times a row. The cache lives in rd_amcache, which a relcache
# invalidation frees, and it is keyed on the table's file as well. These arms
# hold one session open, so its cache is warm, while the table gets a new
# storage: a rewrite in the same session, a rewrite in another session, and a
# TRUNCATE rolled back to a savepoint. The session's next statement must reach
# the table's storage as it is now. Each arm has a heap control. The last arm
# shows the cache itself: a 1000-row DELETE reads the table's buffers far fewer
# than 1000 times.
#
# Usage:  test/storage_id_cache.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/lib/postgresql/18/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

# ---- one session over a fifo ---------------------------------------------------------
W="$PGC_WORKDIR/sic"
mkdir -p "$W" && chmod 777 "$W"
mkfifo "$W/a.in"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
	-qAtX -v VERBOSITY=sqlstate <"$W/a.in" >"$W/a.out" 2>&1 &
APID=$!
exec {AFD}>"$W/a.in"
send() { printf '%s\n' "$1" >&"$AFD"; }
send "SET application_name = 'sic_a'; SET statement_timeout = '60s';"
# sync TAG: wait until the session has run everything sent so far -> yes|timeout
sync() {
	local i
	send "\\echo <<$1>>"
	for i in $(seq 1 600); do
		grep -q "^<<$1>>\$" "$W/a.out" 2>/dev/null && { echo yes; return; }
		sleep 0.1
	done
	echo timeout
}
# errors TAG0 TAG1: the session's error SQLSTATEs between two tags, or none
errors() {
	local e
	e="$(sed -n "/^<<$1>>\$/,/^<<$2>>\$/p" "$W/a.out" | sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' | tr '\n' ',')"
	echo "${e:-none}"
}

fresh() {	# fresh TABLE AM: 100 rows, ids 1 to 100
	q "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int, v int) USING $2;
	   INSERT INTO $1 SELECT g, g FROM generate_series(1, 100) g;" >/dev/null
}
rows() {	# rows TABLE: the row count and the missing ids below 11
	q "SELECT count(*) || '|' || coalesce((SELECT string_agg(g::text, ',' ORDER BY g)
	   FROM generate_series(1, 10) g WHERE NOT EXISTS (SELECT 1 FROM $1 WHERE id = g)), '')
	   FROM $1"
}
sid() { q "SELECT pgcolumnar.get_storage_id('$1')"; }

# ---- 1. a rewrite in the same session ------------------------------------------------
# The session deletes a row, so its cache holds the storage id; VACUUM FULL moves
# the table to a new storage; the next DELETE must mark the row there.
same() {	# same AM -> "<errors>|<rows>"
	local t="sic_same_${1:0:1}"
	fresh "$t" "$1"
	N="$t"; [ "$(sync "s$N")" = yes ] || echo "note: session not ready" >&2
	send "DELETE FROM $t WHERE id = 1;"
	send "VACUUM FULL $t;"
	send "DELETE FROM $t WHERE id = 2;"
	[ "$(sync "e$N")" = yes ] || echo "note: session timed out" >&2
	echo "$(errors "s$N" "e$N")|$(rows "$t")"
}
check "heap control: a DELETE after VACUUM FULL in the same session deletes the row" "$(same heap)" "none|98|1,2"
b="$(q "DROP TABLE IF EXISTS sic_probe; CREATE TABLE sic_probe (id int) USING pgcolumnar;
        INSERT INTO sic_probe VALUES (1); SELECT pgcolumnar.get_storage_id('sic_probe');")"
q "VACUUM FULL sic_probe" >/dev/null
check "premise: VACUUM FULL gives a columnar table a new storage id" \
	"$([ -n "$b" ] && [ "$(sid sic_probe)" != "$b" ] && echo new || echo "same: $b")" "new"
check "a DELETE after VACUUM FULL in the same session deletes the row from the new storage" "$(same pgcolumnar)" "none|98|1,2"

# ---- 2. a rewrite in another session -------------------------------------------------
other() {	# other AM -> "<errors>|<rows>"
	local t="sic_other_${1:0:1}"
	fresh "$t" "$1"
	N="$t"; [ "$(sync "s$N")" = yes ] || echo "note: session not ready" >&2
	send "DELETE FROM $t WHERE id = 3;"
	[ "$(sync "m$N")" = yes ] || echo "note: session timed out" >&2
	q "VACUUM FULL $t" >/dev/null
	send "DELETE FROM $t WHERE id = 4;"
	[ "$(sync "e$N")" = yes ] || echo "note: session timed out" >&2
	echo "$(errors "s$N" "e$N")|$(rows "$t")"
}
check "heap control: a DELETE after another session's VACUUM FULL deletes the row" "$(other heap)" "none|98|3,4"
check "a DELETE after another session's VACUUM FULL deletes the row from the new storage" "$(other pgcolumnar)" "none|98|3,4"

# ---- 3. a TRUNCATE rolled back to a savepoint ----------------------------------------
# TRUNCATE gives the table a new storage inside the transaction; ROLLBACK TO
# SAVEPOINT gives it the old one back. The DELETE after must mark the old storage.
savepoint() {	# savepoint AM -> "<errors>|<rows>"
	local t="sic_sp_${1:0:1}"
	fresh "$t" "$1"
	N="$t"; [ "$(sync "s$N")" = yes ] || echo "note: session not ready" >&2
	send "BEGIN;"
	send "DELETE FROM $t WHERE id = 5;"
	send "SAVEPOINT s;"
	send "TRUNCATE $t;"
	send "ROLLBACK TO SAVEPOINT s;"
	send "DELETE FROM $t WHERE id = 6;"
	send "COMMIT;"
	[ "$(sync "e$N")" = yes ] || echo "note: session timed out" >&2
	echo "$(errors "s$N" "e$N")|$(rows "$t")"
}
check "heap control: a DELETE after a TRUNCATE rolled back to a savepoint deletes the row" "$(savepoint heap)" "none|98|5,6"
check "a DELETE after a TRUNCATE rolled back to a savepoint deletes the row from the old storage" "$(savepoint pgcolumnar)" "none|98|5,6"

# 3b. The session's first use of the table is inside the savepoint, after the
# TRUNCATE: its INSERT reads the new storage's id. A cache that kept that id past
# ROLLBACK TO SAVEPOINT would hand it to the DELETE after (#2521 review).
savepoint_first() {	# savepoint_first AM -> "<errors>|<rows>"
	local t="sic_sf_${1:0:1}"
	fresh "$t" "$1"
	N="$t"; [ "$(sync "s$N")" = yes ] || echo "note: session not ready" >&2
	send "BEGIN;"
	send "SAVEPOINT s;"
	send "TRUNCATE $t;"
	send "INSERT INTO $t VALUES (1000, 1000);"
	send "ROLLBACK TO SAVEPOINT s;"
	send "DELETE FROM $t WHERE id IN (5, 6);"
	send "COMMIT;"
	[ "$(sync "e$N")" = yes ] || echo "note: session timed out" >&2
	echo "$(errors "s$N" "e$N")|$(rows "$t")"
}
check "heap control: a DELETE after a savepoint rollback of the session's first TRUNCATE and INSERT deletes the rows" "$(savepoint_first heap)" "none|98|5,6"
check "a DELETE after a savepoint rollback of the session's first TRUNCATE and INSERT deletes the rows from the old storage" "$(savepoint_first pgcolumnar)" "none|98|5,6"

# ---- 4. a read after another session's TRUNCATE --------------------------------------
reread() {	# reread AM -> "<errors>|<count before>|<count after>"
	local t="sic_read_${1:0:1}" before after
	fresh "$t" "$1"
	N="$t"; [ "$(sync "s$N")" = yes ] || echo "note: session not ready" >&2
	send "\\echo <<c$N>>"
	send "SELECT count(*) FROM $t;"
	[ "$(sync "m$N")" = yes ] || echo "note: session timed out" >&2
	q "TRUNCATE $t; INSERT INTO $t SELECT g, g FROM generate_series(1, 7) g;" >/dev/null
	send "\\echo <<d$N>>"
	send "SELECT count(*) FROM $t;"
	[ "$(sync "e$N")" = yes ] || echo "note: session timed out" >&2
	before="$(sed -n "/^<<c$N>>\$/{n;p;}" "$W/a.out")"
	after="$(sed -n "/^<<d$N>>\$/{n;p;}" "$W/a.out")"
	echo "$(errors "s$N" "e$N")|$before|$after"
}
check "heap control: a read after another session's TRUNCATE and INSERT sees the new rows" "$(reread heap)" "none|100|7"
check "a read after another session's TRUNCATE and INSERT sees the new storage's rows" "$(reread pgcolumnar)" "none|100|7"

# ---- 5. the cache itself -------------------------------------------------------------
# pg_stat_get_xact_blocks_fetched counts this transaction's buffer reads of the
# table. Without the cache, each deleted row read the metapage several times.
q "DROP TABLE IF EXISTS sic_reads; CREATE TABLE sic_reads (id int, v int) USING pgcolumnar;
   INSERT INTO sic_reads SELECT g, g FROM generate_series(1, 2000) g;" >/dev/null
reads="$(q "BEGIN; DELETE FROM sic_reads WHERE id <= 1000;
            SELECT pg_stat_get_xact_blocks_fetched('sic_reads'::regclass); COMMIT;" | grep -E '^[0-9]+$' | tail -n 1)"
check "premise: the 1000-row DELETE deleted 1000 rows" "$(q "SELECT count(*) FROM sic_reads")" "1000"
echo "-- buffer reads for a 1000-row DELETE: $reads"
check "a 1000-row DELETE reads the table's buffers fewer than 200 times, as the storage id is cached" \
	"$([ -n "$reads" ] && [ "$reads" -lt 200 ] && echo under || echo "reads: ${reads:-none}")" "under"

# ---- 6. an UPDATE with a unique index reads no catalog per row (#2589) ---------------
# Two questions were asked of the catalog for every row. After the row's lock: is the
# row still live? The write path's memo answers it. In the unique check: is the old
# version, which has the same key, gone? This transaction's own mark answers it. The
# two took about 3000 scans for 1000 rows.
q "DROP TABLE IF EXISTS sic_pk; CREATE TABLE sic_pk (id int PRIMARY KEY, v int) USING pgcolumnar;
   INSERT INTO sic_pk SELECT g, 0 FROM generate_series(1, 2000) g;" >/dev/null
scans="$(q "BEGIN; UPDATE sic_pk SET v = 1 WHERE id <= 1000;
            SELECT pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass)
                 + pg_stat_get_xact_numscans('pgcolumnar.row_group_pkey'::regclass); COMMIT;" | grep -E '^[0-9]+$' | tail -n 1)"
echo "-- row-group and delete record index scans for a 1000-row UPDATE: $scans"
check "a 1000-row UPDATE of a table with a primary key scans the row-group and delete record indexes fewer than 100 times" \
	"$(q "SELECT count(*) FROM sic_pk WHERE v = 1")|$([ -n "$scans" ] && [ "$scans" -gt 0 ] && [ "$scans" -lt 100 ] && echo under || echo "scans: ${scans:-none}")" "1000|under"

# ---- 7. a one-row UPDATE reads one group's delete record, not every group's (#2599) ---
# The flush tests its rows against the marks other transactions committed. It read the
# record of every group first, so each one-row UPDATE cost more as the table got more
# groups. The premise is the group count.
q "DROP TABLE IF EXISTS sic_groups; CREATE TABLE sic_groups (id int PRIMARY KEY, v int) USING pgcolumnar;
   SELECT pgcolumnar.set_options('sic_groups', stripe_row_limit => 1000);
   INSERT INTO sic_groups SELECT g, 0 FROM generate_series(1, 100000) g;" >/dev/null
groups="$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('sic_groups')")"
scans="$(q "BEGIN; SET LOCAL enable_seqscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off;
            UPDATE sic_groups SET v = 1 WHERE id = 500;
            SELECT pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass); COMMIT;" | grep -E '^[0-9]+$' | tail -n 1)"
echo "-- delete record index scans for a one-row UPDATE of $groups groups: $scans"
check "a one-row UPDATE of a table with 100 row groups scans the delete record index fewer than 20 times" \
	"$groups|$(q "SELECT count(*) FROM sic_groups WHERE v = 1")|$([ -n "$scans" ] && [ "$scans" -gt 0 ] && [ "$scans" -lt 20 ] && echo under || echo "scans: ${scans:-none}")" "100|1|under"

# ---- 8. an index scan reads a group's delete record once, not twice a row -------------
# Every row an index scan fetched read its group's record for the row's liveness and again
# for its values. The rows deleted first give the record something to hide.
q "DROP TABLE IF EXISTS sic_range; CREATE TABLE sic_range (id int PRIMARY KEY, v int) USING pgcolumnar;
   INSERT INTO sic_range SELECT g, 1 FROM generate_series(1, 5000) g; DELETE FROM sic_range WHERE id <= 100;" >/dev/null
range="$(q "BEGIN; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off;
            SELECT 'sum ' || sum(v) FROM sic_range WHERE id <= 1000;
            SELECT pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass);
            SELECT 'fetched ' || pg_stat_get_xact_numscans('sic_range_pkey'::regclass); COMMIT;")"
scans="$(grep -E '^[0-9]+$' <<<"$range" | tail -n 1)"
echo "-- delete record index scans for a 1000-row index range: $scans"
check "a 1000-row index range in one row group scans the delete record index fewer than 20 times" \
	"$(grep -oE 'sum [0-9]+' <<<"$range")|$(grep -oE 'fetched [0-9]+' <<<"$range")|$([ -n "$scans" ] && [ "$scans" -gt 0 ] && [ "$scans" -lt 20 ] && echo under || echo "scans: ${scans:-none}")" "sum 900|fetched 1|under"

# ---- 9. the kept record follows the running statement's own deletes (#2606 review) ----
# The DELETE calls a function for each row. The call for row 5 looks up row 6, which keeps
# the group's record. Row 5 is then deleted. The call for row 6 looks up row 5: it must read
# the record again, because the lookup has the snapshot and command of the first one.
own_delete() {	# own_delete AM -> what each call saw, "key=value", -1 for no row
	q "DROP TABLE IF EXISTS sic_own, sic_seen; CREATE TABLE sic_own (id int, v int) USING $1;
	   INSERT INTO sic_own SELECT g, g FROM generate_series(1, 20000) g;
	   CREATE INDEX sic_own_id ON sic_own (id); ANALYZE sic_own;
	   CREATE TABLE sic_seen (k int, v int);
	   CREATE OR REPLACE FUNCTION sic_look(k int) RETURNS bool LANGUAGE plpgsql AS \$\$
	   BEGIN INSERT INTO sic_seen SELECT k, coalesce((SELECT v FROM sic_own WHERE id = k), -1);
	   RETURN true; END \$\$;" >/dev/null
	q "BEGIN; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
	   SET LOCAL pgcolumnar.enable_custom_scan = off;
	   DELETE FROM sic_own WHERE id IN (5, 6) AND sic_look(11 - id);
	   SELECT string_agg(k || '=' || v, ' ' ORDER BY k) FROM sic_seen; COMMIT;" | grep "=" | tail -n 1
}
check "heap control: a lookup made by a function called per row of a DELETE does not find a row that DELETE already removed" \
	"$(own_delete heap)" "5=-1 6=6"
check "a lookup made by a function called per row of a DELETE does not find a row that DELETE already removed" \
	"$(own_delete pgcolumnar)" "5=-1 6=6"

send "\\q"
exec {AFD}>&-
wait "$APID" 2>/dev/null
check "no backend was terminated by a signal" \
	"$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
