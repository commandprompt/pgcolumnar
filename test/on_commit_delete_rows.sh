#!/usr/bin/env bash
#
# pgColumnar: a temp table ON COMMIT DELETE ROWS empties at every commit, as a
# heap one does (#2496).
#
# Core empties such a table in PreCommit_on_commit_actions, by heap_truncate.
# That calls our nontransactional truncate, which deletes the table's
# pgcolumnar catalog rows. Our XACT_EVENT_PRE_COMMIT callback runs just before
# it and writes catalog rows of its own: the column_extent rows, which it may
# also delete and re-insert. With no CommandCounterIncrement in between, the
# truncate's scan still saw the rows that callback had deleted in the current
# command, and its delete of them failed: XX000 "tuple already updated by self".
# So every COMMIT after a write to the table failed, and took the transaction's
# other writes with it.
#
# Each arm runs in one session, on a pgcolumnar table and on a heap twin, and
# reports the rows it read and the SQLSTATE of every error. Both must give the
# same answer, which is also written out. The columnar arms then count the
# table's catalog rows across commits, so a truncate that skips rows it cannot
# see shows up as a leak. The server log must show no backend terminated by
# signal, no TRAP and no "resource was not closed" warning.
#
# The pytest twin is test/pytest/test_on_commit_delete_rows.py, every check by
# the same name.
#
# Usage:  test/on_commit_delete_rows.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# The crash and assertion lines in the server log, as one number.
ocd_crashes() {
	local n
	n="$(pgc_pg "grep -c -e 'terminated by signal' -e 'TRAP:' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}

# The resource-leak warnings in the server log (#2501 review). A snapshot
# registered and never unregistered warns "resource was not closed" at the
# resource owner's release, and kills nothing, so the crash count misses it.
ocd_leaks() {
	local n
	n="$(pgc_pg "grep -c -e 'resource was not closed' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$n" in '' | *[!0-9]*) echo "(server log unreadable)";; *) echo "$n";; esac
}

# sess AM SQL -> what one session printed, then " err=" and the SQLSTATE of
# every error, or "none". SQL holds one statement per line, with no semicolon;
# a line that starts with a tab continues the statement above it.
# @AM@ stands for the access method. psql goes on after an error, as the pytest
# twin does, so a failed COMMIT shows in the rows read after it.
sess() {
	local sql out err
	sql="$(sed "s/@AM@/$1/g" <<<"$2" | awk 'NF == 0 { next }
		/^\t/ { sub(/^\t+/, ""); buf = buf " " $0; next }
		{ if (buf != "") print buf ";"; buf = $0 }
		END { if (buf != "") print buf ";" }')"
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -q -v VERBOSITY=sqlstate 2>"$PGC_WORKDIR/ocd.err" <<<"$sql")"
	err="$(grep -o 'ERROR: *[0-9A-Z]\{5\}' "$PGC_WORKDIR/ocd.err" | sed 's/ERROR: *//' | paste -sd, -)"
	# a backend that died, or a server still recovering, is an error too
	if grep -q -e 'server closed the connection' -e 'FATAL:' -e 'connection to server' "$PGC_WORKDIR/ocd.err"; then
		err="${err:+$err,}connlost"
	fi
	ocd_await_server
	echo "$(paste -sd, - <<<"$out") err=${err:-none}"
}

# After a crash the server restarts: wait, bounded, until it answers again.
ocd_await_server() {
	local _i
	for _i in $(seq 1 100); do
		[ "$(q 'SELECT 1')" = 1 ] && return 0
		sleep 0.3
	done
}

# both NAME WANT SQL -- one check per access method, heap first.
both() {
	local name="$1" want="$2" sql="$3"
	check "heap control: $name" "$(sess heap "$sql")" "$want"
	check "$name" "$(sess pgcolumnar "$sql")" "$want"
}

# pgc_meta(sid) -> the rows every pgcolumnar catalog with a storage_id column
# holds for that storage; NULL counts every row.
psql_run "CREATE OR REPLACE FUNCTION public.pgc_meta(sid bigint) RETURNS bigint LANGUAGE plpgsql AS \$f\$
DECLARE r record; n bigint := 0; c bigint;
BEGIN
	FOR r IN SELECT k.relname FROM pg_attribute a JOIN pg_class k ON k.oid = a.attrelid
	         WHERE k.relnamespace = 'pgcolumnar'::regnamespace AND k.relkind = 'r'
	           AND a.attname = 'storage_id' AND NOT a.attisdropped LOOP
		EXECUTE format('SELECT count(*) FROM pgcolumnar.%I WHERE \$1 IS NULL OR storage_id = \$1', r.relname)
			INTO c USING sid;
		n := n + c;
	END LOOP;
	RETURN n;
END \$f\$;" >/dev/null

CRASH0="$(ocd_crashes)"
LEAK0="$(ocd_leaks)"

KEEP_TT="SELECT (SELECT count(*) FROM keep)::text || '/' || (SELECT count(*) FROM tt)::text"

# ---- an autocommit INSERT -----------------------------------------------------------
both "an autocommit INSERT commits and leaves the table empty" "0 err=none" "
CREATE TEMP TABLE tt (id int) USING @AM@ ON COMMIT DELETE ROWS
INSERT INTO tt VALUES (1)
SELECT count(*)::text FROM tt"

# ---- a transaction that also writes another table ----------------------------------
both "a COMMIT keeps the other table's row and empties this one" "1,1/0 err=none" "
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int) USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt VALUES (1)
SELECT count(*)::text FROM tt
COMMIT
$KEEP_TT"

# ---- with a unique index ------------------------------------------------------------
# The index is emptied too: a later insert of the same key succeeds and an index
# scan finds only the new row.
both "with a unique index: a COMMIT empties the table and its index" "1/0,1,0,1 err=none" "
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int, v text) USING @AM@ ON COMMIT DELETE ROWS
CREATE UNIQUE INDEX tt_id ON tt (id)
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt SELECT g, 'v' || g FROM generate_series(1, 100) g
COMMIT
$KEEP_TT
SET enable_seqscan = off
SET enable_bitmapscan = off
BEGIN
INSERT INTO tt VALUES (5, 'again')
SELECT count(*)::text FROM tt WHERE id = 5
COMMIT
SELECT count(*)::text FROM tt WHERE id = 5
INSERT INTO tt VALUES (5, 'third')
BEGIN
INSERT INTO tt VALUES (6, 'x')
SELECT count(*)::text FROM tt WHERE id IN (5, 6)
ROLLBACK"

# ---- savepoints ---------------------------------------------------------------------
both "with a savepoint rolled back and one released, a COMMIT empties the table" \
	"1:3:4,1/0,0 err=none" "
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int) USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt VALUES (1)
SAVEPOINT s
INSERT INTO tt VALUES (2)
ROLLBACK TO SAVEPOINT s
INSERT INTO tt VALUES (3)
SAVEPOINT s2
INSERT INTO tt VALUES (4)
RELEASE SAVEPOINT s2
SELECT string_agg(id::text, ':' ORDER BY id) FROM tt
COMMIT
$KEEP_TT
BEGIN
SAVEPOINT s
INSERT INTO tt VALUES (7)
ROLLBACK TO SAVEPOINT s
COMMIT
SELECT count(*)::text FROM tt"

# ---- many rows, several types -------------------------------------------------------
# Five row groups of 1000 rows. int, text, timestamptz, numeric and bool have a
# btree opclass, so they get extent rows; point and json do not.
both "5000 rows in five row groups over seven types: a COMMIT empties the table" \
	"5000,1/0,0 err=none" "
SET pgcolumnar.stripe_row_limit = 1000
SET pgcolumnar.chunk_group_row_limit = 100
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int, t text, ts timestamptz, n numeric, p point, j json, b bool)
	USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt SELECT g, 't' || g, '2026-01-01'::timestamptz + g * interval '1 minute', g / 7.0,
	point(g, g), json_build_object('g', g), g % 2 = 0 FROM generate_series(1, 5000) g
SELECT count(*)::text FROM tt
COMMIT
$KEEP_TT
INSERT INTO tt SELECT g, 't' || g, now(), g, point(g, g), '{}', true FROM generate_series(1, 3000) g
SELECT count(*)::text FROM tt"

# ---- UPDATE and DELETE before the commit ---------------------------------------------
both "an UPDATE and a DELETE before the COMMIT: it commits and empties the table" \
	"90/10,1/0 err=none" "
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int, v text) USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt SELECT g, 'v' || g FROM generate_series(1, 100) g
UPDATE tt SET v = 'u' WHERE id <= 10
DELETE FROM tt WHERE id > 90
SELECT count(*)::text || '/' || (count(*) FILTER (WHERE v = 'u'))::text FROM tt
COMMIT
$KEEP_TT"

# ---- one table across several transactions -------------------------------------------
both "three transactions in turn each commit and leave the table empty" \
	"2000,0,2000,0,2000,0 err=none" "
SET pgcolumnar.stripe_row_limit = 1000
CREATE TEMP TABLE tt (id int, t text) USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO tt SELECT g, 't' || g FROM generate_series(1, 2000) g
SELECT count(*)::text FROM tt
COMMIT
SELECT count(*)::text FROM tt
BEGIN
INSERT INTO tt SELECT g, 't' || g FROM generate_series(1, 2000) g
SELECT count(*)::text FROM tt
COMMIT
SELECT count(*)::text FROM tt
BEGIN
INSERT INTO tt SELECT g, 't' || g FROM generate_series(1, 2000) g
SELECT count(*)::text FROM tt
COMMIT
SELECT count(*)::text FROM tt"

# The same on pgcolumnar alone, counting the table's catalog rows: inside each
# transaction (a premise: the count can see them), after each commit (none may
# be left), and every pgcolumnar catalog row before and after.
#
# The session before this one may still be exiting: its backend drops its temp
# tables after the client has gone, and until then the first count would include
# their catalog rows (#2620). A backend leaves pg_stat_activity after that drop, so
# wait, bounded, until no other client is in the database.
for _ in $(seq 300); do
	[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()
	        AND backend_type = 'client backend' AND pid <> pg_backend_pid()")" = 0 ] && break
	sleep 0.1
done
SID="pgcolumnar.get_storage_id('tt')"
META="$(sess pgcolumnar "
SET pgcolumnar.stripe_row_limit = 1000
SELECT pgc_meta(NULL)::text
CREATE TEMP TABLE tt (id int, t text, p point) USING pgcolumnar ON COMMIT DELETE ROWS
BEGIN
INSERT INTO tt SELECT g, 't' || g, point(g, g) FROM generate_series(1, 2000) g
DELETE FROM tt WHERE id % 10 = 0
SELECT (pgc_meta($SID) > 0)::text
COMMIT
SELECT pgc_meta($SID)::text
BEGIN
INSERT INTO tt SELECT g, 't' || g, point(g, g) FROM generate_series(1, 2000) g
SELECT (pgc_meta($SID) > 0)::text
COMMIT
SELECT pgc_meta($SID)::text
BEGIN
INSERT INTO tt SELECT g, 't' || g, point(g, g) FROM generate_series(1, 2000) g
SELECT (pgc_meta($SID) > 0)::text
COMMIT
SELECT pgc_meta($SID)::text
SELECT pgc_meta(NULL)::text")"
IFS=, read -r M_ALL0 M_IN1 M_AFTER1 M_IN2 M_AFTER2 M_IN3 M_AFTER3 M_ALL1 <<<"${META% err=*}"
check "premise: inside each transaction the table has pgcolumnar catalog rows" \
	"$M_IN1,$M_IN2,$M_IN3" "true,true,true"
check "after each of three commits the table has no pgcolumnar catalog rows left" \
	"$M_AFTER1,$M_AFTER2,$M_AFTER3 err=${META##* err=}" "0,0,0 err=none"
check_num "three commits leave no more pgcolumnar catalog rows in the database than before" \
	"${M_ALL1:-x}" "${M_ALL0:-y}"

# ---- controls: ON COMMIT DROP and a plain temp table -----------------------------------
both "an ON COMMIT DROP table is dropped at COMMIT, and the other row kept" \
	"1,true err=none" "
CREATE TEMP TABLE keep (id int)
BEGIN
CREATE TEMP TABLE td (id int) USING @AM@ ON COMMIT DROP
INSERT INTO keep VALUES (42)
INSERT INTO td SELECT g FROM generate_series(1, 100) g
COMMIT
SELECT count(*)::text FROM keep
SELECT (to_regclass('pg_temp.td') IS NULL)::text"
both "a plain temp table keeps its rows across commits" "150 err=none" "
CREATE TEMP TABLE tp (id int) USING @AM@
INSERT INTO tp SELECT g FROM generate_series(1, 100) g
BEGIN
INSERT INTO tp SELECT g FROM generate_series(1, 50) g
COMMIT
SELECT count(*)::text FROM tp"

# ---- an emptied table does not hand out a row number twice (#2714) ----------------------
# An UPDATE reads the old row again under SnapshotAny, which also sees the catalog rows from
# before the table was emptied. The row numbers and group numbers started again at 1, so one
# row number was in two row groups. The UPDATE took the dead one: XX001 "fixed-length value
# runs past the value stream end", or XX000 "failed to fetch tuple being updated".
both "after a second TRUNCATE in a transaction, an UPDATE reads each row from its new row group" "1530/8625225 err=none" "
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 6499) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"
both "after an UPDATE and a second TRUNCATE in a transaction, an UPDATE finds the new rows" "3/10003 err=none" "
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
UPDATE tt SET v = v + 1 WHERE id = 1
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 5001) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"

# An upsert reads the row that it met under SnapshotAny too (#2712).
both "after a second TRUNCATE in a transaction, an upsert reads each row from its new row group" "6499/8625746 err=none" "
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int PRIMARY KEY, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 6499) g
INSERT INTO tt SELECT g, 0 FROM generate_series(1, 6000) g ON CONFLICT (id) DO UPDATE SET v = tt.v + 1
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"
# This one also fails if only the group numbers start again.
both "after an UPDATE of two rows and a second TRUNCATE, an UPDATE finds the rows of a new row group" "30/475 err=none" "
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 2) g
UPDATE tt SET v = v + 1 WHERE id = 1
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"

# At a COMMIT the dead catalog rows go from sight, unless another session has a snapshot
# from before it. That session is held open here, by its backend's sleep.
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -X -q \
	-c "SET application_name = 'ocd_holder'; BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM pg_class; SELECT pg_sleep(600);" >/dev/null 2>&1 &
HOLDER=$!
HELD="SELECT count(*) FROM pg_stat_activity WHERE application_name = 'ocd_holder' AND wait_event = 'PgSleep' AND backend_xmin IS NOT NULL"
for _ in $(seq 1 100); do [ "$(q "$HELD")" = 1 ] && break; sleep 0.1; done
check "premise: another session holds an older snapshot" "$(q "$HELD")" "1"
both "while another session holds an older snapshot, an UPDATE after a COMMIT emptied the table reads each row from its new row group" "1530/8625225 err=none" "
CREATE TEMP TABLE tt (id int, v int) USING @AM@ ON COMMIT DELETE ROWS
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
BEGIN
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 6499) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT"
q "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'ocd_holder'" >/dev/null
wait "$HOLDER" 2>/dev/null

check "after a COMMIT empties the table, a new row does not get the row number of an old one" "$(sess pgcolumnar "
CREATE TEMP TABLE tt (id int) USING pgcolumnar ON COMMIT DELETE ROWS
BEGIN
INSERT INTO tt VALUES (1)
COMMIT
BEGIN
INSERT INTO tt VALUES (2)
SELECT (ctid = pgcolumnar.row_tid(1))::text FROM tt
COMMIT")" "false err=none"
check "past half of the row numbers, a COMMIT that empties the table starts them again at 1" "$(sess pgcolumnar "
CREATE TEMP TABLE tt (id int) USING pgcolumnar ON COMMIT DELETE ROWS
BEGIN
INSERT INTO tt VALUES (1)
SELECT 'moved' FROM (SELECT pgcolumnar.reserve_row_numbers_test('tt', 624917741424)) x
COMMIT
BEGIN
INSERT INTO tt VALUES (2)
SELECT (ctid = pgcolumnar.row_tid(1))::text FROM tt
COMMIT")" "moved,true err=none"

CRASH1="$(ocd_crashes)"
if [ -n "${CRASH0//[0-9]/}" ] || [ -n "${CRASH1//[0-9]/}" ]; then
	check "no backend terminated by signal and no TRAP" "$CRASH0 $CRASH1" "0"
else
	check "no backend terminated by signal and no TRAP" "$((CRASH1 - CRASH0))" "0"
fi
LEAK1="$(ocd_leaks)"
if [ -n "${LEAK0//[0-9]/}" ] || [ -n "${LEAK1//[0-9]/}" ]; then
	check "the server log has no 'resource was not closed' warning" "$LEAK0 $LEAK1" "0"
else
	check "the server log has no 'resource was not closed' warning" "$((LEAK1 - LEAK0))" "0"
fi

pgc_summary
