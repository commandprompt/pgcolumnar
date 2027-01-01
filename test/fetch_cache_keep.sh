#!/usr/bin/env bash
#
# Decoded row groups outlive the statement that decoded them (#2595).
#
# A lookup by key decodes a whole column chunk for each column it needs. Until
# #2595 the decoded chunks were dropped when the statement ended, so the next
# statement on the same group decoded all of it again: 9.6 ms a statement for one
# row of a 400,000-row table, against 0.4 ms with the chunks kept. Now up to
# pgcolumnar.fetch_cache_keep of them is kept past the statement, and past the
# transaction when it commits.
#
# A kept entry must never return bytes that are not the group's. The arms below
# are the ways a key can come back with other bytes, each driven from a session
# whose cache holds the old entry:
#
#   - the extension is dropped and created again, by another session and by the
#     same one: storage ids start again, so the new table has the old storage id,
#     group number and shape (jdatcmd, #2595). The table's file is in the key;
#   - a column is added with a default, which keeps the storage and the file, so
#     an entry sized for the old column count meets one more column;
#   - a table created in the transaction is truncated, which keeps the storage id
#     and the file and hands out the same group numbers again;
#   - a transaction that read its own new group rolls back.
#
# Then the bound: what is kept never passes the setting, nothing is kept after an
# abort, and a setting of 0 keeps nothing past the statement, as before.
#
# Usage:  test/fetch_cache_keep.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/lib/postgresql/18/bin/pg_config}"

crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

# Storage ids start again only when the extension is new, so start from a new one:
# the first table made after it gets the first storage id.
q "DROP EXTENSION IF EXISTS pgcolumnar CASCADE;" >/dev/null
q "CREATE EXTENSION pgcolumnar;" >/dev/null

# ---- one session over a fifo, whose cache the arms warm -------------------------------
W="$PGC_WORKDIR/fck"
mkdir -p "$W" && chmod 777 "$W"
# A backend that crashes ends the session. A write to it then raised SIGPIPE and killed
# the suite before it reported; ignored, the write fails. Each arm then starts with
# ensure_session, which opens a new session if the last one is gone, so a crash shows
# in the arm that caused it and the crash count, not in every arm after it.
trap '' PIPE
send() { printf '%s\n' "$1" 1>&"$AFD" 2>/dev/null; }
server_ready() {	# the server restarts every backend after one crashes
	local i
	for i in $(seq 1 300); do
		q "SELECT 1;" >/dev/null 2>&1 && return
		sleep 0.1
	done
}
open_session() {
	server_ready
	rm -f "$W/a.in"; mkfifo "$W/a.in"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate <"$W/a.in" >>"$W/a.out" 2>&1 &
	APID=$!
	exec {AFD}>"$W/a.in"
	send "SET application_name = 'fck_a'; SET statement_timeout = '60s';
	      SET enable_seqscan = off; SET enable_bitmapscan = off; SET pgcolumnar.enable_custom_scan = off;"
}
ensure_session() {
	local try
	server_ready
	kill -0 "$APID" 2>/dev/null && return
	echo "-- the session was gone; a new one is opened"
	# A session opened while the server is still ending its backends after a crash
	# is ended with them, so it is opened again until one answers.
	for try in 1 2 3 4 5; do
		exec {AFD}>&-
		wait "$APID" 2>/dev/null
		sleep 1
		open_session
		[ "$(ask "SELECT 'up';")" = "up" ] && return
	done
}
open_session
echo 0 >"$W/n"
# ask SQL: run SQL in the session, print what it printed (errors as their SQLSTATE).
# Callers take its output with $(...), a subshell, so the tag counter is a file.
ask() {
	local i N
	N=$(( $(cat "$W/n") + 1 )); echo "$N" >"$W/n"
	send "\\echo @@s$N@@"
	send "$1"
	send "\\echo @@e$N@@"
	for i in $(seq 1 600); do
		grep -q "^@@e$N@@\$" "$W/a.out" 2>/dev/null && break
		kill -0 "$APID" 2>/dev/null || break	# the session is gone
		sleep 0.1
	done
	sed -n "/^@@s$N@@\$/,/^@@e$N@@\$/p" "$W/a.out" | sed '1d;$d' |
		sed 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/ERROR \1/' | paste -sd ' ' -
}
# the decoded groups this backend keeps, in bytes: each group's context and its columns'
KEPT="SELECT coalesce(sum(total_bytes), 0) FROM pg_backend_memory_contexts
      WHERE name IN ('columnar fetch group', 'columnar fetch column');"

# a 20,000-row table in one row group, looked up by its key
mk() {	# mk TABLE VALUE-PREFIX
	q "SET pgcolumnar.stripe_row_limit = 20000; SET pgcolumnar.chunk_group_row_limit = 20000;
	   DROP TABLE IF EXISTS $1; CREATE TABLE $1 (a int PRIMARY KEY, b int, c text) USING pgcolumnar;
	   INSERT INTO $1 SELECT g, g, '$2' || g FROM generate_series(1, 20000) g;" >/dev/null
}
geometry() {	# geometry TABLE: storage id and the first group's shape
	q "SELECT storage_id || '/' || group_number || '/' || first_row_number || '/' || row_count
	   FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$1')
	   ORDER BY group_number LIMIT 1"
}

# ---- 1. the extension dropped and created again by another session -------------------
mk fck_x old
before="$(geometry fck_x)"
check_text "premise: a lookup by key plans an index scan" \
	"$(ask "EXPLAIN (COSTS OFF) SELECT c FROM fck_x WHERE a = 5;" | grep -o 'Index Scan' | head -n 1)" "Index Scan"
check_text "premise: the session reads row 5 of the first table" "$(ask "SELECT c FROM fck_x WHERE a = 5;")" "old5"
q "DROP EXTENSION pgcolumnar CASCADE;" >/dev/null
q "CREATE EXTENSION pgcolumnar;" >/dev/null
mk fck_x new
check_text "premise: the table made after the extension was created again has the dropped table's storage id, group and shape" \
	"$(geometry fck_x)" "$before"
check_text "after another session drops and creates the extension and the table again, a lookup returns the new table's row" \
	"$(ask "SELECT c FROM fck_x WHERE a = 5;")" "new5"

# ---- 2. the same, in the session that holds the entry ---------------------------------
ensure_session
check_text "a second lookup after another session drops and creates the extension and the table again returns the new table's row" "$(ask "SELECT c FROM fck_x WHERE a = 6;")" "new6"
ask "SET client_min_messages = warning; DROP EXTENSION pgcolumnar CASCADE; CREATE EXTENSION pgcolumnar;
     SET pgcolumnar.stripe_row_limit = 20000; SET pgcolumnar.chunk_group_row_limit = 20000;
     CREATE TABLE fck_x (a int PRIMARY KEY, b int, c text) USING pgcolumnar;
     INSERT INTO fck_x SELECT g, g, 'third' || g FROM generate_series(1, 20000) g;
     RESET pgcolumnar.stripe_row_limit; RESET pgcolumnar.chunk_group_row_limit;" >/dev/null
check_text "premise: the third table has the same storage id, group and shape again" "$(geometry fck_x)" "$before"
check_text "after the same session drops and creates the extension and the table again, a lookup returns the new table's row" \
	"$(ask "SELECT c FROM fck_x WHERE a = 6;")" "third6"

# ---- 3. a column added with a default ------------------------------------------------
ensure_session
mk fck_add v
check_text "premise: the session reads every column of row 7" "$(ask "SELECT a, b, c FROM fck_add WHERE a = 7;")" "7|7|v7"
# Five columns, not one: an entry's arrays are sized for the old count, and one
# more slot can fall in the allocator's padding and pass unnoticed.
q "ALTER TABLE fck_add ADD COLUMN d int DEFAULT 42, ADD COLUMN e int DEFAULT 43, ADD COLUMN f text DEFAULT 'f',
   ADD COLUMN g int DEFAULT 45, ADD COLUMN h text DEFAULT 'h';" >/dev/null
check_text "premise: adding a column with a default keeps the table's storage" \
	"$(geometry fck_add | cut -d/ -f1)" "$(q "SELECT pgcolumnar.get_storage_id('fck_add')")"
check_text "after a column is added with a default, a lookup of an old row returns every column and the default" \
	"$(ask "SELECT a, b, c, d, e, f, g, h FROM fck_add WHERE a = 7;")" "7|7|v7|42|43|f|45|h"

# ---- 4. a table truncated in the transaction that created it -------------------------
ensure_session
check_text "after a table made in the transaction is truncated and filled again, a lookup returns the new row" \
	"$(ask "BEGIN;
	        CREATE TABLE fck_t (a int PRIMARY KEY, c text) USING pgcolumnar;
	        INSERT INTO fck_t SELECT g, 'old' || g FROM generate_series(1, 1000) g;
	        SELECT c FROM fck_t WHERE a = 8;
	        -- past half of the row numbers a TRUNCATE in place starts them again at 1 (#2714)
	        DO \$\$ BEGIN PERFORM pgcolumnar.reserve_row_numbers_test('fck_t', 624917741424); END \$\$;
	        TRUNCATE fck_t;
	        INSERT INTO fck_t SELECT g, 'new' || g FROM generate_series(1, 1000) g;
	        SELECT c FROM fck_t WHERE a = 8;
	        COMMIT;")" "old8 new8"

# ---- 5. an abort --------------------------------------------------------------------
ensure_session
# The rows go in as a full 1000-row group, so they are written and the lookup decodes
# a group rather than reading the write buffer.
mk fck_ab kept
abort="$(ask "SET pgcolumnar.stripe_row_limit = 1000; SET pgcolumnar.chunk_group_row_limit = 1000;
	        BEGIN;
	        INSERT INTO fck_ab SELECT g, g, 'aborted' || g FROM generate_series(30001, 31000) g;
	        SELECT c FROM fck_ab WHERE a = 30005;
	        SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('fck_ab');
	        $KEPT
	        ROLLBACK;
	        $KEPT
	        INSERT INTO fck_ab SELECT g, g, 'later' || g FROM generate_series(30001, 31000) g;
	        SELECT c FROM fck_ab WHERE a = 30005;
	        RESET pgcolumnar.stripe_row_limit; RESET pgcolumnar.chunk_group_row_limit;")"
echo "-- abort arm: $abort"
check "before the rollback, its rows are a row group of their own and the session keeps a decoded group" \
	"$(set -- $abort; [ "$#" -eq 5 ] && [ "$2" = 2 ] && [ "$3" -gt 0 ] 2>/dev/null && echo yes || echo "got: $abort")" "yes"
check_text "a lookup of a row a rolled-back transaction wrote and read finds the row written after it, and nothing is kept across the rollback" \
	"$(set -- $abort; echo "$1 $4 $5")" "aborted30005 0 later30005"

# A rolled-back savepoint keeps the cache (#2595 review), so its write must not be
# found again: the rows written in its place, in the same transaction, are.
mk fck_sp kept
sp="$(ask "SET pgcolumnar.stripe_row_limit = 1000; SET pgcolumnar.chunk_group_row_limit = 1000;
	     BEGIN;
	     SAVEPOINT s;
	     INSERT INTO fck_sp SELECT g, g, 'rolled' || g FROM generate_series(30001, 31000) g;
	     SELECT c FROM fck_sp WHERE a = 30005;
	     ROLLBACK TO SAVEPOINT s;
	     INSERT INTO fck_sp SELECT g, g, 'after' || g FROM generate_series(30001, 31000) g;
	     SELECT c FROM fck_sp WHERE a = 30005;
	     COMMIT;
	     SELECT c FROM fck_sp WHERE a = 30005;
	     RESET pgcolumnar.stripe_row_limit; RESET pgcolumnar.chunk_group_row_limit;")"
echo "-- savepoint arm: $sp"
check_text "after a savepoint's write is rolled back, a lookup returns the row written in its place, in the transaction and after it" \
	"$sp" "rolled30005 after30005 after30005"

# ---- 6. kept past the statement, and what it saves ----------------------------------
ensure_session
# The same lookup twice in the session, each after the row was looked up in an
# earlier transaction: once with nothing kept past the statement (the setting at
# 0, as before #2595), once with the default. The count is this table's buffers,
# read before and after the lookup in its own transaction: the session's count
# runs on across transactions until its statistics are sent. A new connection
# would also read the metapage, which the session caches either way.
mk fck_k k
BUF="SELECT pg_stat_get_xact_blocks_fetched('fck_k'::regclass);"
LOOK="BEGIN; $BUF SELECT c FROM fck_k WHERE a = 9; $BUF COMMIT;"
delta() { set -- $1; [ "$#" -ge 3 ] && echo $(( $3 - $1 )) || echo "none: $*"; }	# "B k9 A" -> A-B
ask "SET pgcolumnar.fetch_cache_keep = 0;" >/dev/null
ask "SELECT c FROM fck_k WHERE a = 9;" >/dev/null
zkept="$(ask "$KEPT")"
base="$(delta "$(ask "$LOOK")")"
ask "RESET pgcolumnar.fetch_cache_keep;" >/dev/null
ask "SELECT c FROM fck_k WHERE a = 9;" >/dev/null
kept="$(ask "$KEPT")"
warm="$(delta "$(ask "$LOOK")")"
echo "-- table buffers for one lookup: nothing kept $base (kept bytes $zkept), group kept $warm (kept bytes $kept)"
check "premise: with nothing kept, a lookup in a later transaction reads the table's buffers" \
	"$([ "$base" -gt 0 ] 2>/dev/null && echo yes || echo "nothing kept: $base")" "yes"
check "with pgcolumnar.fetch_cache_keep at 0, nothing is kept past the statement" "$zkept" "0"
check "a lookup leaves its decoded group kept past the statement" \
	"$([ "$kept" -gt 0 ] 2>/dev/null && echo kept || echo "kept: ${kept:-none}")" "kept"
check "a lookup in a later transaction reads fewer of the table's buffers when its group was kept" \
	"$([ "$warm" -lt "$base" ] 2>/dev/null && echo fewer || echo "kept $warm, nothing kept $base")" "fewer"

# A function that catches an error aborts a subtransaction each time (#2595 review).
# Called per row of an outer scan, it must not cost the scan its decoded group: the
# outer scan's lookups read the table's buffers as they do with a function that
# catches nothing. Each lookup is a subquery of the same statement, not SPI.
q "CREATE FUNCTION fck_catch(x int) RETURNS int LANGUAGE plpgsql AS
     \$\$ BEGIN PERFORM 1 / (x - x); RETURN 1; EXCEPTION WHEN division_by_zero THEN RETURN 0; END \$\$;
   CREATE FUNCTION fck_plain(x int) RETURNS int LANGUAGE plpgsql AS
     \$\$ BEGIN RETURN 0; END \$\$;" >/dev/null
scan() {	# scan FUNCTION -> the table's buffers read by 32 lookups through it
	delta "$(ask "BEGIN; $BUF
	              SELECT sum($1(x) + length((SELECT c FROM fck_k WHERE a = x))) FROM generate_series(9, 40) x;
	              $BUF COMMIT;")"
}
plain="$(scan fck_plain)"
catch="$(scan fck_catch)"
echo "-- table buffers for 32 lookups: through a plain function $plain, through one that catches an error $catch"
check "premise: 32 lookups through a function read the table's buffers" \
	"$([ "$plain" -gt 0 ] 2>/dev/null && echo yes || echo "plain: $plain")" "yes"
check "a function that catches an error per row costs an outer scan's lookups no more of the table's buffers" \
	"$([ "$catch" -le "$plain" ] 2>/dev/null && echo "no more" || echo "catching $catch, plain $plain")" "no more"

# ---- 7. the bound -------------------------------------------------------------------
ensure_session
# A lookup of all three columns under the default keeps the whole group. Under a setting
# of half that, what is kept stays within it, and the columns that fit are still kept:
# the trim is by column, so one wide column does not cost the narrow ones.
full="$(ask "SELECT a, b, c FROM fck_k WHERE a = 10; $KEPT")"
fullb="${full##* }"; case "$fullb" in ''|*[!0-9]*) fullb=0 ;; esac	# empty if the session is gone
half=$(( fullb / 2048 ))
bound="$(ask "SET pgcolumnar.fetch_cache_keep = '${half}kB';
              SELECT a, b, c FROM fck_k WHERE a = 11;
              $KEPT
              RESET pgcolumnar.fetch_cache_keep;")"
echo "-- the whole group: $full; under ${half} kB: $bound"
check "a lookup of every column keeps the whole group by default, and it is over 64 kB" \
	"$(set -- $full; [ "$#" -eq 2 ] && [ "$1" = "10|10|k10" ] && [ "$2" -gt 65536 ] 2>/dev/null && echo yes || echo "got: $full")" "yes"
check "what is kept past the statement stays within pgcolumnar.fetch_cache_keep" \
	"$(set -- $bound; [ "$#" -eq 2 ] && [ "$1" = "11|11|k11" ] && [ "$2" -le $(( half * 1024 )) ] 2>/dev/null && echo within || echo "got: $bound")" "within"
check "under a setting smaller than the whole group, the columns that fit are still kept" \
	"$(set -- $bound; [ "$#" -eq 2 ] && [ "$2" -gt 0 ] 2>/dev/null && echo kept || echo "got: $bound")" "kept"

# ---- 7b. a kept column takes no more than its values (#2749) --------------------------
ensure_session
# Each column holds 8 bytes a row, 160,000 in the one row group. The decoder of evenly
# spaced values (a, b and e) left its work array in the column's memory, which doubled it.
# The other two columns take other decoders. Under 400 kB the key and b fit together
# only when each takes its own size. Each lookup starts with nothing kept.
q "CREATE TABLE fck_eight (a bigint, b bigint, e timestamptz, r bigint, f float8) USING pgcolumnar;
   INSERT INTO fck_eight SELECT g, g, timestamptz '2026-01-01' + g * interval '1 s',
          hashint8(g)::bigint * 4294967296, (g * 7919 % 20000) * 0.01
     FROM generate_series(1, 20000) g;
   CREATE INDEX ON fck_eight (a); ANALYZE fck_eight;" >/dev/null
COLS="FROM pg_backend_memory_contexts WHERE name = 'columnar fetch column'"
nothing_kept() { ask "SET pgcolumnar.fetch_cache_keep = 0; SELECT 1;" >/dev/null; }
nothing_kept
each="$(ask "SET pgcolumnar.fetch_cache_keep = '16MB'; SELECT a, b, r, f FROM fck_eight WHERE a = 9 AND e IS NOT NULL;
             SELECT count(*), max(total_bytes) $COLS;")"
nothing_kept
both="$(ask "SET pgcolumnar.fetch_cache_keep = '400kB'; SELECT b FROM fck_eight WHERE a = 9;
             SELECT count(*) $COLS; RESET pgcolumnar.fetch_cache_keep;")"
echo "-- columns kept and the largest: $each; kept under 400 kB: $both"
check "premise: a lookup of five columns of 8 bytes keeps all five" \
	"$(n="${each##* }"; n="${n%%|*}"; [ "$n" = 5 ] && echo yes || echo "got: $each")" "yes"
check "a kept column of 160,000 bytes of values takes at most 200,000 bytes, whatever its encoding" \
	"$([ "${each##*|}" -le 200000 ] 2>/dev/null && echo yes || echo "got: $each")" "yes"
check_text "two columns of 160,000 bytes are both kept under a setting of 400 kB" "$both" "9 2"

# ---- 8. more than four groups, in turn (#2611) ---------------------------------------
ensure_session
# Eight groups of 2,000 rows, and a key whose consecutive values lie in consecutive
# groups: a range of 80 keys visits each group ten times. The other index is in row
# order, so 80 of its keys lie in one group. With the setting at 0 each statement
# starts with nothing decoded. Every fetch reads the metapage, in one group or in
# eight, so what the 80 in turn may add to the 80 in one group is each group's
# decode once, which one visit to each group bounds. The sum reads both columns, so
# neither index answers it alone.
q "SET pgcolumnar.stripe_row_limit = 2000; SET pgcolumnar.chunk_group_row_limit = 2000;
   CREATE TABLE fck_m (a int, b int) USING pgcolumnar;
   INSERT INTO fck_m SELECT (p % 2000) * 8 + p / 2000, p FROM generate_series(0, 15999) p ORDER BY p;
   CREATE INDEX ON fck_m (a); CREATE INDEX ON fck_m (b);" >/dev/null
check "premise: the table has eight row groups" \
	"$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('fck_m')")" "8"
MBUF="SELECT pg_stat_get_xact_blocks_fetched('fck_m'::regclass);"
turns() {	# turns CONDITION -> the table's buffers, then the sum
	set -- $(ask "BEGIN; $MBUF SELECT sum(a + b) FROM fck_m WHERE $1; $MBUF COMMIT;")
	[ "$#" -eq 3 ] && echo "$(( $3 - $1 )) $2" || echo "none $*"
}
ask "SET pgcolumnar.fetch_cache_keep = 0; SELECT sum(a + b) FROM fck_m WHERE a < 8;" >/dev/null
once="$(turns "a < 8")"; tens="$(turns "a < 80")"; row="$(turns "b < 80")"
ask "RESET pgcolumnar.fetch_cache_keep;" >/dev/null
echo "-- eight groups in turn, table buffers and sum: one visit each $once, ten visits each $tens; 80 rows of one group $row"
check "premise: one visit to each of eight groups reads the table's buffers" \
	"$([ "${once%% *}" -gt 0 ] 2>/dev/null && echo yes || echo "got: $once")" "yes"
check "premise: 80 index fetches in one group read the table's buffers" \
	"$([ "${row%% *}" -gt 0 ] 2>/dev/null && echo yes || echo "got: $row")" "yes"
check "80 index fetches in turn from eight groups read no more of the table's buffers than 80 in one group and a visit to each" \
	"$([ "${tens%% *}" -le "$(( ${row%% *} + ${once%% *} ))" ] 2>/dev/null && echo "no more" || echo "in turn ${tens%% *}, in one group ${row%% *}, a visit to each ${once%% *}")" "no more"
check_text "index fetches in turn from eight groups return the same sum as a scan" \
	"${tens#* }" "$(q "SELECT sum(a + b) FROM fck_m WHERE a < 80")"

# The memory of all of them together. 24 groups that decode to about 8 MB each are
# 192 MB. The limit is 128 MB, what four full groups could always take. The setting
# is raised so that the end of the statement keeps what the statement held.
ensure_session
q "SET pgcolumnar.stripe_row_limit = 2000; SET pgcolumnar.chunk_group_row_limit = 2000;
   CREATE TABLE fck_w (a int, c text) USING pgcolumnar;
   ALTER TABLE fck_w ALTER COLUMN c SET STORAGE PLAIN;
   INSERT INTO fck_w SELECT (p % 2000) * 24 + p / 2000, repeat(chr(97 + p % 26), 4000)
     FROM generate_series(0, 47999) p ORDER BY p;
   CREATE INDEX ON fck_w (a);" >/dev/null
held="$(ask "SET pgcolumnar.fetch_cache_keep = '1GB';
             SELECT sum(length(c)) FROM fck_w WHERE a < 48;
             SELECT count(*) FROM pg_backend_memory_contexts WHERE name = 'columnar fetch group';
             $KEPT
             RESET pgcolumnar.fetch_cache_keep; SELECT 1;")"
echo "-- 24 groups of about 8 MB in turn: sum, groups held, bytes held: $held"
check "more than four groups are held at once while they fit" \
	"$(set -- $held; [ "$#" -eq 4 ] && [ "$1" = 192000 ] && [ "$2" -gt 4 ] 2>/dev/null && echo yes || echo "got: $held")" "yes"
check "the groups held at once stay within 128 MB together" \
	"$(set -- $held; [ "$#" -eq 4 ] && [ "$3" -gt 0 ] && [ "$3" -le 134217728 ] 2>/dev/null && echo within || echo "got: $held")" "within"

# The groups used last are the ones held. After one visit to each of the 24 in turn,
# reading the last four must cost less than with nothing held.
WBUF="SELECT pg_stat_get_xact_blocks_fetched('fck_w'::regclass);"
last() {	# the table's buffers to read a row of each of the last four groups
	set -- $(ask "BEGIN; $WBUF SELECT sum(length(c)) FROM fck_w WHERE a BETWEEN 20 AND 23; $WBUF COMMIT;")
	[ "$#" -eq 3 ] && [ "$2" = 16000 ] && echo $(( $3 - $1 )) || echo "none $*"
}
ask "SET pgcolumnar.fetch_cache_keep = 0; SELECT 1;" >/dev/null
cold="$(last)"
ask "SET pgcolumnar.fetch_cache_keep = '1GB'; SELECT sum(length(c)) FROM fck_w WHERE a < 24;" >/dev/null
warmed="$(last)"
echo "-- the last four of 24 groups, table buffers: nothing held $cold, after the 24 in turn $warmed"
check "premise: reading the last four groups with nothing held reads the table's buffers" \
	"$([ "$cold" -gt 0 ] 2>/dev/null && echo yes || echo "got: $cold")" "yes"
check "after a visit to each of 24 groups in turn, the last four are still held" \
	"$([ "$warmed" -lt "$cold" ] 2>/dev/null && echo held || echo "after the 24 $warmed, nothing held $cold")" "held"

# Four groups are always held, as before, whatever their size. The wide column comes
# just under the 32 MB one group may hold. The offsets of the 40 short columns after
# it are kept past that, so four such groups take more than 128 MB.
ensure_session
cols=""; vals=""; sum="length(c)"
for i in $(seq 1 40); do cols="$cols, t$i text"; vals="$vals, 'v' || p % 7"; sum="$sum + length(t$i)"; done
q "SET pgcolumnar.stripe_row_limit = 20000; SET pgcolumnar.chunk_group_row_limit = 20000;
   CREATE TABLE fck_f (a int, c text$cols) USING pgcolumnar;
   ALTER TABLE fck_f ALTER COLUMN c SET STORAGE PLAIN;
   INSERT INTO fck_f SELECT (p % 20000) * 4 + p / 20000, repeat(chr(97 + p % 26), 1600)$vals
     FROM generate_series(0, 79999) p ORDER BY p;
   CREATE INDEX ON fck_f (a);" >/dev/null
four="$(ask "SET pgcolumnar.fetch_cache_keep = '1GB';
             SELECT sum($sum) FROM fck_f WHERE a < 8;
             SELECT count(*) FROM pg_backend_memory_contexts WHERE name = 'columnar fetch group';
             $KEPT
             RESET pgcolumnar.fetch_cache_keep; SELECT 1;")"
echo "-- four groups of over 32 MB in turn: sum, groups held, bytes held: $four"
check "four groups are held at once even when they take more than 128 MB together" \
	"$(set -- $four; [ "$#" -eq 4 ] && [ "$1" = 13440 ] && [ "$2" -eq 4 ] && [ "$3" -gt 134217728 ] 2>/dev/null && echo yes || echo "got: $four")" "yes"

send "\\q"
exec {AFD}>&-
wait "$APID" 2>/dev/null
check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
