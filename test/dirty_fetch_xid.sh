#!/usr/bin/env bash
#
# The unique check's dirty fetch reports the xids of the row it fetched, not of the
# table (#2390).
#
# _bt_check_unique fetches each existing row with an equal key under its own
# SnapshotDirty, and waits on the xmin or xmax that the fetch leaves in that snapshot.
# pgcolumnar_index_fetch_tuple answered with whatever xid HeapTupleSatisfiesDirty had
# left behind on the LAST catalog tuple it judged. That tuple was the highest row_group
# row of the storage (or a delete_vector version of the covering group), whoever wrote
# it. So when a transaction b wrote ANY row group of the table and stayed open, an
# UPDATE of an unrelated key in another session waited on b's transaction id until b
# ended. Heap doesn't wait. A duplicate of a committed key waited too, and only then
# failed with 23505. The same leak also went the other way: when b's in-progress group
# was not the last one scanned, the field came back Invalid. Then, with the per-key
# insert lock off, a same-key insert did not wait for b and failed with 23505 at once.
# After b rolled back, the key existed nowhere.
#
# Each scenario runs on heap as the control and on pgcolumnar, with the same SQL. b
# runs its statements and stays open. a then runs one statement, and the suite reads
# a's ungranted lock from pg_locks while b is open: "none" means a finished while b
# was still open. Then b commits or rolls back, and the check reads a's outcome and
# the row it touched. A lock is printed as its locktype, and an advisory lock as
# advisory:<class> (101 delete vector, 103 unique key, 104 row identity). Every wait is
# bounded: a gives up after 30 s with statement_timeout, which prints 57014, so main
# cannot hang the suite.
#
# Fixture: 3000 rows, id 1..3000, in row groups of 1000 (stripe_row_limit). Key 7 and
# key 8 share group 1; 2500 is in group 3.
#
# Usage:  test/dirty_fetch_xid.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_dirty_fetch_xid.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# dfx_move(t): b's open transaction that moves the live rows of row group 1. On
# pgcolumnar that is compact_rewrite, which deletes the group's row_group row and
# writes its live rows to a new group, in b's transaction. On heap, the control, an
# UPDATE of the same rows.
psql_run "CREATE OR REPLACE FUNCTION dfx_move(t regclass) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
		EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t);
		RETURN 1;
	END IF;
	RETURN pgcolumnar.compact_rewrite(t, 0.0);
END \$\$;" >/dev/null

# fresh NAME AM [INDEX]: 3000 rows; INDEX "plain" swaps the primary key for a plain index
fresh() {
	local key="PRIMARY KEY" opt=""
	[ "${3:-}" = plain ] && key=""
	[ "$2" = pgcolumnar ] && opt="SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000);"
	psql_run "DROP TABLE IF EXISTS $1; CREATE TABLE $1 (id int $key, v int) USING $2; $opt
	          INSERT INTO $1 SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	[ "${3:-}" = plain ] && psql_run "CREATE INDEX ON $1 (id);" >/dev/null
	return 0
}

# ---- sessions over fifos ------------------------------------------------------------
W="$PGC_WORKDIR/dfx"
mkdir -p "$W" && chmod 777 "$W"
declare -A SFD SPID
sess_open() {
	mkfifo "$W/$1.in"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate <"$W/$1.in" >"$W/$1.out" 2>&1 &
	SPID[$1]=$!
	local fd
	exec {fd}>"$W/$1.in"
	SFD[$1]=$fd
	printf '%s\n' "SET application_name = 'dfx_$1'; SET statement_timeout = '30s';" >&"$fd"
}
send() { printf '%s\n' "$2" >&"${SFD[$1]}"; }
seen() { grep -q "^<<$2>>\$" "$W/$1.out" 2>/dev/null; }
# sess_sync NAME TAG: wait until NAME has run everything sent so far -> yes|timeout
sess_sync() {
	local i
	send "$1" "\\echo <<$2>>"
	for i in $(seq 1 600); do
		seen "$1" "$2" && { echo yes; return; }
		sleep 0.1
	done
	echo timeout
}
# since NAME TAG: NAME's output after <<TAG>>, as the first ERROR's SQLSTATE, or ok
since() {
	local out
	out="$(sed -n "/^<<$2>>\$/,\$p" "$W/$1.out" | grep -v '^<<')"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
	else
		echo ok
	fi
}
# observe TAG: a's ungranted lock while its statement runs, or none once a printed <<TAG>>
observe() {
	local i got=""
	for i in $(seq 1 400); do
		seen a "$1" && { echo none; return; }
		got="$(q "SELECT string_agg(CASE WHEN l.locktype = 'advisory' THEN 'advisory:' || l.objsubid ELSE l.locktype END, ',')
		            FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'dfx_a' AND NOT l.granted")"
		[ -n "$got" ] && { echo "$got"; return; }
		sleep 0.05
	done
	echo timeout
}
sess_open a
sess_open b
sess_open c

N=0
# scen AM BSQL BEND ASQL [APRE] [APOST] [ROW] [CSQL] [INDEX] [AMID]
#   -> "<a's wait while b is open>|<a's outcome>|<ROW after both>"
#   APRE runs in a before b's statements (a REPEATABLE READ snapshot, a SET);
#   CSQL runs in c and commits, after b's statements and before a's.
#   AMID runs in a after b's statements, before ASQL; its outcome is not read.
#   ROW is read with %s for the table; it defaults to key 7's count:value.
scen() {
	local am="$1" bsql="$2" bend="$3" asql="$4" apre="${5:-}" apost="${6:-}"
	local row="${7:-SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 7}" csql="${8:-}"
	local t w out
	t="s${N}_${am:0:1}"
	fresh "$t" "$am" "${9:-}"
	[ -n "$apre" ] && send a "${apre//%s/$t}"
	sess_sync a "p$N" >/dev/null
	send b "\\echo <<b$N>>"
	send b "BEGIN; ${bsql//%s/$t}"
	sess_sync b "bd$N" >/dev/null
	[ -n "$csql" ] && { send c "${csql//%s/$t}"; sess_sync c "c$N" >/dev/null; }
	[ -n "${10:-}" ] && { send a "${10//%s/$t}"; sess_sync a "m$N" >/dev/null; }
	send a "\\echo <<a$N>>"
	send a "${asql//%s/$t}"
	send a "\\echo <<ad$N>>"
	w="$(observe "ad$N")"
	send b "$bend;"
	sess_sync b "be$N" >/dev/null
	[ -n "$apost" ] && send a "$apost"
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "a$N")"
	[ "$(since b "b$N")" = ok ] || out="$out,b failed: $(since b "b$N")"
	echo "$w|$out|$(q "$(printf "$row" "$t")")"
}
# both NAME EXPECT-HEAP EXPECT-COLUMNAR ARGS...: one check per access method
both() {
	local name="$1" eh="$2" ec="$3"
	shift 3
	N=$((N + 1))	# here, not in scen: scen runs in a command substitution's subshell
	check "heap control: $name" "$(scen heap "$@")" "$eh"
	N=$((N + 1))
	check "$name" "$(scen pgcolumnar "$@")" "$ec"
}

# ---- premises ------------------------------------------------------------------------
fresh pre pgcolumnar
check "premise: the fixture holds 3000 rows in three row groups of 1000" \
	"$(q "SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number)
	        FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre')")" "3:1000,1000,1000"
# A row's item pointer encodes its row number as block * 291 + offset - 1.
check "premise: keys 7 and 8 are in the first row group and 2500 in the third, by row number" \
	"$(q "SELECT string_agg(id || '@' || (SELECT group_number FROM pgcolumnar.row_group g
	                                      WHERE g.storage_id = pgcolumnar.get_storage_id('pre')
	                                        AND ((p.ctid::text::point)[0] * 291 + (p.ctid::text::point)[1] - 1)::bigint
	                                            BETWEEN g.first_row_number AND g.first_row_number + g.row_count - 1),
	                        ',' ORDER BY id) FROM pre p WHERE id IN (7, 8, 2500)")" \
	"7@1,8@1,2500@3"

# ---- the wait #2390 reports: a different key, nothing shared ---------------------------
U7="UPDATE %s SET v = 2 WHERE id = 7;"
I7="INSERT INTO %s VALUES (7, 9);"
both "an UPDATE of key 7 does not wait for an open UPDATE of a key in another row group" \
	"none|ok|1:2" "none|ok|1:2" "UPDATE %s SET v = 1 WHERE id = 2500;" ROLLBACK "$U7"
both "an UPDATE of key 7 does not wait for an open INSERT of a new key" \
	"none|ok|1:2" "none|ok|1:2" "INSERT INTO %s VALUES (5000, 1);" ROLLBACK "$U7"
both "an UPDATE of key 7 does not wait for an open transaction that inserted, updated and deleted in other row groups" \
	"none|ok|1:2" "none|ok|1:2" "INSERT INTO %s VALUES (5000, 1); UPDATE %s SET v = 1 WHERE id = 2500; DELETE FROM %s WHERE id = 2600;" COMMIT "$U7"
both "an INSERT of a duplicate of committed key 7 fails with 23505 at once, without waiting for an open INSERT of another key" \
	"none|23505|1:0" "none|23505|1:0" "INSERT INTO %s VALUES (5000, 1);" ROLLBACK "INSERT INTO %s VALUES (7, 9);"
both "ON CONFLICT DO NOTHING on committed key 7 does not wait for an open INSERT of another key" \
	"none|ok|1:0" "none|ok|1:0" "INSERT INTO %s VALUES (5000, 1);" ROLLBACK "INSERT INTO %s VALUES (7, 9) ON CONFLICT DO NOTHING;"
both "REPEATABLE READ: an UPDATE of key 7 does not wait for an open UPDATE in another row group" \
	"none|ok|1:2" "none|ok|1:2" "UPDATE %s SET v = 1 WHERE id = 2500;" ROLLBACK "$U7" \
	"BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;" "COMMIT;"
both "SERIALIZABLE: an UPDATE of key 7 does not wait for an open UPDATE in another row group" \
	"none|ok|1:2" "none|ok|1:2" "UPDATE %s SET v = 1 WHERE id = 2500;" ROLLBACK "$U7" \
	"BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM %s WHERE id = 7;" "COMMIT;"
both "an UPDATE of key 7 does not wait for an open transaction whose released savepoint inserted a key" \
	"none|ok|1:2" "none|ok|1:2" "SAVEPOINT s; INSERT INTO %s VALUES (5000, 1); RELEASE s;" ROLLBACK "$U7"
both "an UPDATE of key 7 does not wait for an open transaction whose rolled-back savepoint updated another row group" \
	"none|ok|1:2" "none|ok|1:2" "SAVEPOINT s; UPDATE %s SET v = 1 WHERE id = 2500; ROLLBACK TO s;" ROLLBACK "$U7"
both "an UPDATE of key 7 does not wait for an INSERT that already rolled back" \
	"none|ok|1:2" "none|ok|1:2" "INSERT INTO %s VALUES (5000, 1); ROLLBACK; BEGIN;" ROLLBACK "$U7"
# Key 7's delete committed before b ran. b's DELETE of key 8 rewrites the group's
# delete_vector row, and its version carries key 7's mark too: that mark is not b's.
both "an INSERT of key 7, deleted and committed, does not wait for an open DELETE of key 8 in the same row group" \
	"none|ok|1:9" "none|ok|1:9" "DELETE FROM %s WHERE id = 8;" ROLLBACK "$I7" "DELETE FROM %s WHERE id = 7;"
# Already green on main: no unique check, or no in-progress catalog row a reads.
both "control: an UPDATE of key 7 on a table with a plain index does not wait for an open UPDATE in another row group" \
	"none|ok|1:2" "none|ok|1:2" "UPDATE %s SET v = 1 WHERE id = 2500;" ROLLBACK "$U7" "" "" "" "" plain
both "control: an UPDATE of key 7 does not wait for an open DELETE in another row group" \
	"none|ok|1:2" "none|ok|1:2" "DELETE FROM %s WHERE id = 2500;" ROLLBACK "$U7"

# ---- the same row group: pinned, the documented delete granularity ----------------------
# Deleters of one row group take turns on its delete-vector lock (class 101) until the
# first commits (docs/limitations.md, Concurrency). a's UPDATE deletes row 7, so it
# waits there at its statement-end flush. Before #2390 it waited earlier, in the unique
# check, on b's transaction id.
both "pinned: an UPDATE of key 7 waits for an open UPDATE of key 8 in the same row group on the delete-vector lock, not on b's transaction" \
	"none|ok|1:2" "advisory:101|ok|1:2" "UPDATE %s SET v = 1 WHERE id = 8; SAVEPOINT f;" ROLLBACK "$U7"
both "pinned: an UPDATE of key 7 waits for an open DELETE of key 8 in the same row group on the delete-vector lock, not on b's transaction" \
	"none|ok|1:2" "advisory:101|ok|1:2" "DELETE FROM %s WHERE id = 8; SAVEPOINT f;" ROLLBACK "$U7"

# ---- the same key: a must still wait for b, then end as heap does -----------------------
both "an INSERT of key 7 waits for an open DELETE of key 7 and succeeds when it commits" \
	"transactionid|ok|1:9" "transactionid|ok|1:9" "DELETE FROM %s WHERE id = 7;" COMMIT "$I7"
both "an INSERT of key 7 waits for an open DELETE of key 7 and fails with 23505 when it rolls back" \
	"transactionid|23505|1:0" "transactionid|23505|1:0" "DELETE FROM %s WHERE id = 7;" ROLLBACK "$I7"
both "an INSERT of key 7 waits for an open DELETE and re-INSERT of key 7 and fails with 23505 when it commits" \
	"transactionid|23505|1:5" "advisory:103|23505|1:5" "DELETE FROM %s WHERE id = 7; INSERT INTO %s VALUES (7, 5);" COMMIT "$I7"
both "an INSERT of key 7 waits for an open DELETE of key 7 in a savepoint and succeeds when it commits" \
	"transactionid|ok|1:9" "transactionid|ok|1:9" "SAVEPOINT s; DELETE FROM %s WHERE id = 7;" COMMIT "$I7"
both "an INSERT of key 7 waits for an open DELETE of key 7 in a savepoint and fails with 23505 when it rolls back" \
	"transactionid|23505|1:0" "transactionid|23505|1:0" "SAVEPOINT s; DELETE FROM %s WHERE id = 7;" ROLLBACK "$I7"
both "an INSERT of key 7 fails with 23505 at once when b's DELETE of key 7 was rolled back to a savepoint" \
	"none|23505|1:0" "none|23505|1:0" "SAVEPOINT s; DELETE FROM %s WHERE id = 7; ROLLBACK TO s;" COMMIT "$I7"
both "an INSERT of key 7 fails with 23505 at once when a DELETE of key 7 already rolled back" \
	"none|23505|1:0" "none|23505|1:0" "DELETE FROM %s WHERE id = 7; ROLLBACK; BEGIN;" COMMIT "$I7"
both "an INSERT of key 5000 does not wait for an INSERT of it that already rolled back" \
	"none|ok|1" "none|ok|1" "INSERT INTO %s VALUES (5000, 1); ROLLBACK; BEGIN;" COMMIT "INSERT INTO %s VALUES (5000, 9);" \
	"SET pgcolumnar.enable_unique_insert_lock = off;" "RESET pgcolumnar.enable_unique_insert_lock;" "SELECT count(*) FROM %s WHERE id = 5000"
both "ON CONFLICT DO NOTHING on key 7 waits for an open DELETE of key 7 and inserts when it commits" \
	"transactionid|ok|1:9" "transactionid|ok|1:9" "DELETE FROM %s WHERE id = 7;" COMMIT "INSERT INTO %s VALUES (7, 9) ON CONFLICT DO NOTHING;"
both "ON CONFLICT DO NOTHING on key 7 waits for an open DELETE of key 7 and does nothing when it rolls back" \
	"transactionid|ok|1:0" "transactionid|ok|1:0" "DELETE FROM %s WHERE id = 7;" ROLLBACK "INSERT INTO %s VALUES (7, 9) ON CONFLICT DO NOTHING;"
# Same-row UPDATEs: since #2425 the second writer waits for the first's transaction
# before it writes, as heap does, and then serializes on the row identity (class 104).
# At READ COMMITTED it re-applies its update on the new version, as heap does.
both "an UPDATE of key 7 waits for an open UPDATE of key 7 and updates the new version when it commits" \
	"transactionid|ok|1:2" "transactionid|ok|1:2" "UPDATE %s SET v = 1 WHERE id = 7;" COMMIT "$U7"
both "an UPDATE of key 7 waits for an open UPDATE of key 7 and succeeds when it rolls back" \
	"transactionid|ok|1:2" "transactionid|ok|1:2" "UPDATE %s SET v = 1 WHERE id = 7;" ROLLBACK "$U7"
both "REPEATABLE READ: an UPDATE of key 7 waits for an open UPDATE of key 7 and fails with 40001 when it commits" \
	"transactionid|40001|1:1" "transactionid|40001|1:1" "UPDATE %s SET v = 1 WHERE id = 7;" COMMIT "$U7" \
	"BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM %s;" "COMMIT;"
both "SERIALIZABLE: an UPDATE of key 7 waits for an open UPDATE of key 7 and fails with 40001 when it commits" \
	"transactionid|40001|1:1" "transactionid|40001|1:1" "UPDATE %s SET v = 1 WHERE id = 7;" COMMIT "$U7" \
	"BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM %s WHERE id = 7;" "COMMIT;"

# ---- the dirty fetch alone guards a same-key insert --------------------------------------
# With pgcolumnar.enable_unique_insert_lock off in a, nothing but the dirty fetch makes a
# wait for b's uncommitted key 5000. c commits a row after b's, so b's row group is not
# the last one the catalog scan reads. On main the snapshot then came back Invalid, a
# failed with 23505 at once, and after b's ROLLBACK key 5000 existed nowhere.
NOLOCK="SET pgcolumnar.enable_unique_insert_lock = off;"
K5="SELECT count(*) FROM %s WHERE id = 5000"
both "unique insert lock off: an INSERT of key 5000 waits for an open INSERT of it and succeeds when it rolls back" \
	"transactionid|ok|1" "transactionid|ok|1" "INSERT INTO %s VALUES (5000, 1);" ROLLBACK "INSERT INTO %s VALUES (5000, 9);" \
	"$NOLOCK" "RESET pgcolumnar.enable_unique_insert_lock;" "$K5"
both "unique insert lock off: an INSERT of key 5000 waits for an open INSERT of it, behind a later committed row group, and succeeds when it rolls back" \
	"transactionid|ok|1" "transactionid|ok|1" "INSERT INTO %s VALUES (5000, 1);" ROLLBACK "INSERT INTO %s VALUES (5000, 9);" \
	"$NOLOCK" "RESET pgcolumnar.enable_unique_insert_lock;" "$K5" "INSERT INTO %s VALUES (5001, 1);"
both "unique insert lock off: an INSERT of key 5000 waits for an open INSERT of it, behind a later committed row group, and fails with 23505 when it commits" \
	"transactionid|23505|1" "transactionid|23505|1" "INSERT INTO %s VALUES (5000, 1);" COMMIT "INSERT INTO %s VALUES (5000, 9);" \
	"$NOLOCK" "RESET pgcolumnar.enable_unique_insert_lock;" "$K5" "INSERT INTO %s VALUES (5001, 1);"

# ---- the group's in-progress deleter, the one case it is the row's (#2391 review, A1) ---
# b runs compact_rewrite on row group 1 and stays open. That deletes the group's row_group
# row in b's transaction and moves its live rows, so a live row's in-progress deleter is
# b, and an INSERT of its key waits for b and then fails with 23505, as on heap when b
# updates the row. Key 7 is deleted and committed first, so the group qualifies.
K8="SELECT count(*) || ':' || coalesce(min(v), -1) FROM %s WHERE id = 8"
D7="DELETE FROM %s WHERE id = 7;"
fresh prw pgcolumnar
check "premise: compact_rewrite in an open transaction rewrites row group 1 once key 7 is deleted, and moves key 8 to a new row" \
	"$(printf '%s\n' "DELETE FROM prw WHERE id = 7;" "CREATE TEMP TABLE prw_before AS SELECT ctid::text AS c FROM prw WHERE id = 8;" \
	      "BEGIN;" "SELECT dfx_move('prw');" "SELECT ((SELECT c FROM prw_before) <> (SELECT ctid::text FROM prw WHERE id = 8))::text;" "ROLLBACK;" |
	   env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At -q 2>&1 | paste -sd '|')" \
	"1|true"
both "an INSERT of live key 8 waits for an open transaction that moves its row, and fails with 23505 when it commits" \
	"transactionid|23505|1:0" "transactionid|23505|1:0" "SELECT dfx_move('%s');" COMMIT "INSERT INTO %s VALUES (8, 9);" "$D7" "" "$K8"
both "an INSERT of live key 8 waits for an open transaction that moves its row, and fails with 23505 when it rolls back" \
	"transactionid|23505|1:0" "transactionid|23505|1:0" "SELECT dfx_move('%s');" ROLLBACK "INSERT INTO %s VALUES (8, 9);" "$D7" "" "$K8"

# ---- the same waits, with the row's group found through the row group hint (#2634) --------
# Above, each table is new to a, so a's unique check reads the whole row-group list. Here a
# has read the list before, and finds the group with one catalog row, which must carry the
# same two transactions. To know b's open row group, a first gives up its wait for another
# key of b's (KNOW). The insert lock is off, as above.
KNOW="SET lock_timeout = '100ms'; INSERT INTO %s VALUES (5001, 9); RESET lock_timeout;"
both "row group hint: an INSERT of live key 8 waits for an open transaction that moves its row, and fails with 23505 when it rolls back" \
	"transactionid|23505|1:0" "transactionid|23505|1:0" "SELECT dfx_move('%s');" ROLLBACK "INSERT INTO %s VALUES (8, 9);" \
	"$D7 SELECT count(*) FROM %s;" "" "$K8"
both "row group hint: an INSERT of key 5000 waits for an open INSERT of it whose row group it already knows, and succeeds when it rolls back" \
	"transactionid|ok|1" "transactionid|ok|1" "INSERT INTO %s VALUES (5000, 1), (5001, 1);" ROLLBACK "INSERT INTO %s VALUES (5000, 9);" \
	"$NOLOCK" "RESET pgcolumnar.enable_unique_insert_lock;" "$K5" "" "" "$KNOW"
both "row group hint: an INSERT of key 5000 waits for an open INSERT of it whose row group it already knows, and fails with 23505 when it commits" \
	"transactionid|23505|1" "transactionid|23505|1" "INSERT INTO %s VALUES (5000, 1), (5001, 1);" COMMIT "INSERT INTO %s VALUES (5000, 9);" \
	"$NOLOCK" "RESET pgcolumnar.enable_unique_insert_lock;" "$K5" "" "" "$KNOW"

# Two row groups that cover one row are damage, and the unique check says so rather than
# report the writers of one of them (#2391). Knowing the ranges must not hide it.
fresh dmg pgcolumnar
psql_run "INSERT INTO pgcolumnar.row_group SELECT (jsonb_populate_record(g, '{\"group_number\": 900}')).*
            FROM pgcolumnar.row_group g WHERE storage_id = pgcolumnar.get_storage_id('dmg') AND group_number = 1;" >/dev/null
check "a unique check of a row that two row groups cover reports the damage, after a read of the list and again" \
	"$(printf '%s\n' "INSERT INTO dmg VALUES (7, 1);" "INSERT INTO dmg VALUES (7, 1);" |
	   env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -At -q 2>&1 |
	   sed -n 's/^ERROR: .*is covered by row groups \(.*\) under a dirty snapshot.*/\1/p' | paste -sd '|')" \
	"1 and 900|1 and 900"

# ---- the marks of a writer that rolls back while they are read (#2753) ---------------------
# b's version of a row group's marks is in TOAST here. When b rolls back, no snapshot keeps
# that TOAST, and the version itself can outlive it. So a reader that saw b as open can find
# chunks missing, and that is no damage. To get there every time, c's VACUUM FULL of the
# TOAST table queues behind b, and a's read of it queues behind c: a has looked at b, and
# reads b's marks only after they are gone. a's wait has to be "relation", or the check
# tests nothing. Heap keeps no such marks, and gives the same outcomes.
TOAST="$(q "SELECT reltoastrelid::regclass FROM pg_class WHERE oid = 'pgcolumnar.delete_vector'::regclass")"
# vanish BSQL ASQL [APRE] [CSQL] [APOST] [stays] -> as scen, and b rolls back. With "stays",
# c does nothing, a reads b's marks while b is open, and b commits.
vanish() {
	local t="v$N" w out i
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING pgcolumnar; CREATE TABLE ${t}o (x int);
	          INSERT INTO $t SELECT g, 0 FROM generate_series(1, 24000) g; ANALYZE $t;" >/dev/null
	[ -n "${3:-}" ] && send a "${3//%s/$t}"
	sess_sync a "p$N" >/dev/null
	[ -n "${4:-}" ] && { send c "${4//%s/$t}"; sess_sync c "c$N" >/dev/null; }
	send b "\\echo <<b$N>>"
	w="${1//%s/$t}"
	send b "BEGIN; ${w//;/; SAVEPOINT f;}"	# each savepoint writes the marks to the catalog (#2760)
	sess_sync b "bd$N" >/dev/null
	send c "\\echo <<cv$N>>"
	[ -n "${6:-}" ] || send c "VACUUM FULL $TOAST;"
	for i in $(seq 1 200); do
		[ -n "${6:-}" ] && break
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'dfx_c' AND NOT l.granted")" = 1 ] && break
		sleep 0.05
	done
	send a "\\echo <<a$N>>"
	send a "${2//%s/$t}"
	send a "\\echo <<ad$N>>"
	w="$(observe "ad$N")"
	if [ -n "${6:-}" ]; then send b "COMMIT;"; else send b "ROLLBACK;"; fi
	sess_sync b "be$N" >/dev/null
	sess_sync c "ce$N" >/dev/null
	[ -n "${5:-}" ] && send a "${5//%s/$t}"
	[ "$(sess_sync a "ae$N")" = yes ] || w="$w,a never finished"
	out="$(since a "a$N")"
	[ "$(since b "b$N")" = ok ] || out="$out,b failed: $(since b "b$N")"
	[ "$(since c "cv$N")" = ok ] || out="$out,c failed: $(since c "cv$N")"
	echo "$w|$out|$(q "SELECT count(*) || ':' || coalesce(min(v), -1) FROM $t WHERE id = 7")"
}
HALF="DELETE FROM %s WHERE id = 7 OR (id > 10 AND hashint4(id) % 2 = 0);"
N=$((N + 1))
check "an INSERT of key 7 that reads the marks of an open DELETE of it fails with 23505 when that rolls back and their TOAST is gone (#2753)" \
	"$(vanish "$HALF" "$I7")" "relation|23505|1:0"
N=$((N + 1))
check "an INSERT of key 7, deleted and committed before, that reads the marks of an open DELETE succeeds when that rolls back and their TOAST is gone (#2753)" \
	"$(vanish "DELETE FROM %s WHERE id > 10 AND hashint4(id) % 2 = 0;" "$I7" "" "DELETE FROM %s WHERE id = 7;")" "relation|ok|1:9"
# b updates every row, and gives half of them a new key. So the bitmap of the marks is all
# ones and stays out of TOAST, and only the mask of the changed keys is there.
N=$((N + 1))
check "a FOR KEY SHARE of key 7 that reads how an open UPDATE marked it succeeds when that rolls back and the TOAST of it is gone (#2753)" \
	"$(vanish "UPDATE %s SET v = 1, id = CASE WHEN id > 10 AND hashint4(id) % 2 = 0 THEN -id ELSE id END;" \
		"SELECT v FROM %s WHERE id = 7 FOR KEY SHARE;")" "relation|ok|1:0"
# b leaves three versions, and c's committed one before them names the writer of key 7. A
# read that returns v asks for the marks twice, and the second time hides a fault here.
N=$((N + 1))
check "SERIALIZABLE: a read by key of a row that another transaction deleted fails with 40001 when a later writer of the row group rolls back and the TOAST of its three versions is gone (#2753)" \
	"$(vanish "DELETE FROM %s WHERE id > 10 AND hashint4(id) % 4 = 0; DELETE FROM %s WHERE id > 10 AND hashint4(id) % 4 = 1; DELETE FROM %s WHERE id > 10 AND hashint4(id) % 4 = 2;" \
		"SELECT 1 FROM %s WHERE id = 7;" \
		"BEGIN ISOLATION LEVEL SERIALIZABLE; SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; SET LOCAL pgcolumnar.enable_custom_scan = off; SELECT count(*) FROM pg_am;" \
		"BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM %so; DELETE FROM %s WHERE id = 7; COMMIT;" \
		"INSERT INTO %so VALUES (1); COMMIT;")" "relation|40001|0:-1"

# The same read of TOAST, when the writer stays open: key 23999 is in the last of two chunks.
N=$((N + 1))
check "an INSERT of key 23999 reads the marks of an open DELETE of it from TOAST, waits for it and succeeds when it commits (#2753)" \
	"$(vanish "DELETE FROM %s WHERE id = 23999 OR (id > 10 AND hashint4(id) % 2 = 0);" "INSERT INTO %s VALUES (23999, 9);" "" "" "" stays)" "transactionid|ok|1:0"
N=$((N + 1))
check "the same when the marks are compressed in TOAST (#2753)" \
	"$(vanish "DELETE FROM %s WHERE id = 23999 OR (id > 6000 AND hashint4(id) % 2 = 0);" "INSERT INTO %s VALUES (23999, 9);" "" "" "" stays)" "transactionid|ok|1:0"

# The planner looks up the end of an index for a range that reaches past the histogram. It
# reads every version of the marks that a vacuum could not remove yet, so also one that a
# later DELETE replaced. b's old snapshot keeps that version, and a looks at it. Then b ends,
# and c's queued VACUUM FULL removes its TOAST before a reads it.
N=$((N + 1))
psql_run "CREATE TABLE v$N (id int PRIMARY KEY, v int) USING pgcolumnar; CREATE TABLE v${N}b (LIKE v$N INCLUDING ALL) USING pgcolumnar;
          INSERT INTO v$N SELECT g, 0 FROM generate_series(1, 24000) g; INSERT INTO v${N}b SELECT * FROM v$N; ANALYZE v$N;
          DELETE FROM v$N WHERE id > 23990 OR (id > 10 AND hashint4(id) % 4 = 0);" >/dev/null
send b "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1 FROM v$N WHERE id = 1;"
sess_sync b "bo$N" >/dev/null
psql_run "DELETE FROM v$N WHERE id > 10 AND hashint4(id) % 4 = 1;" >/dev/null
send b "DELETE FROM v${N}b WHERE id > 10 AND hashint4(id) % 2 = 0; SAVEPOINT f;"
sess_sync b "bd$N" >/dev/null
send c "\\echo <<cv$N>>"
send c "VACUUM FULL $TOAST;"
for i in $(seq 1 200); do
	[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'dfx_c' AND NOT l.granted")" = 1 ] && break
	sleep 0.05
done
send a "\\echo <<a$N>>"
send a "SELECT count(*) FROM v$N WHERE id > 23980 AND id < 24100;"
send a "\\echo <<ad$N>>"
w="$(observe "ad$N")"
send b "COMMIT;"
sess_sync b "be$N" >/dev/null
sess_sync c "ce$N" >/dev/null
sess_sync a "ae$N" >/dev/null
check "a SELECT whose planning looks up the end of the index succeeds when the marks of a replaced version lose their TOAST before it reads them (#2759)" \
	"$w|$(since a "a$N")|$(since c "cv$N")" "relation|ok|ok"

sess_close() { send "$1" "\\q"; exec {SFD[$1]}>&-; wait "${SPID[$1]}" 2>/dev/null; }
sess_close a
sess_close b
sess_close c
check "no backend was terminated by a signal" \
	"$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)" "0"

pgc_summary
