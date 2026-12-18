#!/usr/bin/env bash
#
# A bulk DELETE or UPDATE over many columnar partitions must not fill the shared lock
# table with row-identity locks (#2371).
#
# Each flush took one row-identity bucket (advisory class 104) per flushed row and
# held it to commit, up to pgcolumnar.row_lock_buckets (1024) per storage. The bound
# was per storage, so a statement over P partitions held up to 1024 x P of them: with
# default settings 14 partitions ran the server out of shared memory, and a heap table
# with the same rows held none. A transaction now takes at most row_lock_buckets
# buckets in all. Past that, it takes one storage lock (class 112) in each storage it
# writes instead: a concurrent UPDATE of that storage with a unique index waits on it,
# as it would have waited on the row's bucket.
#
# THE CLUSTER RUNS max_locks_per_transaction = 24, so a fixture of ten partitions of
# 3000 rows is enough to fill the lock table: about 9600 buckets per-storage against
# 3265 (PG 19) to 6241 (PG 18) locks. Not lower: a PK UPDATE over ten partitions also
# takes 128 unique-key buckets per partition (the documented insert multiplier), which
# PG 19's table, sized without spare shared memory, cannot hold at 10. The table's
# capacity is MEASURED here (advisory locks one idle session can take) rather than
# assumed, because it depends on the major's background slots and on spare shared
# memory, and each premise is stated against that measurement.
#
# The second half covers a second UPDATE of a row that a transaction past the bound
# wrote (on a table with a primary key, the only kind that waits during the
# statement, #1421). Since #2425 the second writer first waits for that transaction,
# as heap does, and at READ COMMITTED then updates the new version, never a 23505
# for a duplicate the user never wrote. Before, it waited on the storage lock (class
# 112) or the row's bucket (class 104) and failed with 40001. The storage lock still
# covers a writer whose mark the check before the write cannot see yet; I7 and I8
# read it. Each arm reads which lock the second session waited on from pg_locks.
#
# Usage:  test/row_lock_table.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_row_lock_table.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF=$'max_locks_per_transaction=24\nmax_prepared_transactions=8'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

PARTS=10
ROWS=3000

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# p: columnar, no index. pk: columnar, primary key. h, hpk: the heap controls.
for t in p pk h hpk; do
	case "$t" in
		p) cols="id int, v int"; am="USING pgcolumnar" ;;
		pk) cols="id int PRIMARY KEY, v int"; am="USING pgcolumnar" ;;
		h) cols="id int, v int"; am="" ;;
		hpk) cols="id int PRIMARY KEY, v int"; am="" ;;
	esac
	psql_run "CREATE TABLE $t ($cols) PARTITION BY RANGE (id);
	          DO \$\$ BEGIN FOR i IN 0..$((PARTS - 1)) LOOP
	            EXECUTE format('CREATE TABLE ${t}_%s PARTITION OF $t FOR VALUES FROM (%s) TO (%s) $am',
	                           i, i * $ROWS, (i + 1) * $ROWS);
	          END LOOP; END \$\$;
	          INSERT INTO $t SELECT g, g FROM generate_series(0, $((PARTS * ROWS - 1))) g;" >/dev/null
done

# sql SQL -> the last line psql printed, or ERROR:SQLSTATE. One -c string is one
# session; BEGIN ... ROLLBACK inside it keeps the fixture unchanged.
sql() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAt -v VERBOSITY=sqlstate -c "$1" 2>&1)"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/ERROR:\1/p' <<<"$out" | head -1
	else
		tail -1 <<<"$out"
	fi
}
# the row-identity buckets and storage locks this session holds, as "104|112"
HELD="SELECT count(*) FILTER (WHERE objsubid = 104) || '|' || count(*) FILTER (WHERE objsubid = 112)
        FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'"

# ---- premises ----------------------------------------------------------------
check "premise: the cluster runs max_locks_per_transaction 24 and the default row_lock_buckets 1024" \
	"$(q "SELECT current_setting('max_locks_per_transaction') || '|' || current_setting('pgcolumnar.row_lock_buckets')")" \
	"24|1024"
# CAP: the advisory locks one idle session can take before the table is full.
CAP="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-c "DO \$\$ DECLARE i int := 0; BEGIN
	      LOOP i := i + 1; PERFORM pg_advisory_xact_lock(i); END LOOP;
	    EXCEPTION WHEN out_of_memory THEN RAISE NOTICE 'cap %', i - 1; END \$\$;" 2>&1 |
	sed -n 's/^NOTICE:  cap \([0-9]*\)$/\1/p')"
# ONE partition's DELETE, well inside the bound: the buckets it takes per partition.
ONE="$(sql "BEGIN; DELETE FROM p WHERE id < $ROWS; $HELD; ROLLBACK;")"
ONE="${ONE%%|*}"
check "premise: ten partitions of one DELETE's row buckets exceed the lock table, which has room for row_lock_buckets plus 512" \
	"$(if ! pgc_is_number "${CAP:-x}" || ! pgc_is_number "${ONE:-x}"; then echo "unmeasured: cap=[$CAP] one=[$ONE]"
	   elif [ $((ONE * PARTS)) -le "$CAP" ]; then echo "fits: $ONE x $PARTS <= $CAP"
	   elif [ "$CAP" -le 1536 ]; then echo "no room: cap $CAP"
	   else echo "exceeds, with room"; fi)" "exceeds, with room"

# ---- the heap controls ------------------------------------------------------------
TOTAL=$((PARTS * ROWS))
check "control: a DELETE over ten heap partitions succeeds" \
	"$(sql "BEGIN; WITH d AS (DELETE FROM h RETURNING 1) SELECT count(*) FROM d; ROLLBACK;")" "$TOTAL"
check "control: an UPDATE over ten heap partitions with a primary key succeeds" \
	"$(sql "BEGIN; WITH u AS (UPDATE hpk SET v = v + 1 RETURNING 1) SELECT count(*) FROM u; ROLLBACK;")" "$TOTAL"

# ---- the bulk statements -------------------------------------------------------
check "a DELETE over ten columnar partitions succeeds" \
	"$(sql "BEGIN; WITH d AS (DELETE FROM p RETURNING 1) SELECT count(*) FROM d; ROLLBACK;")" "$TOTAL"
check "an UPDATE over ten columnar partitions succeeds" \
	"$(sql "BEGIN; WITH u AS (UPDATE p SET v = v + 1 RETURNING 1) SELECT count(*) FROM u; ROLLBACK;")" "$TOTAL"
check "a DELETE over ten columnar partitions with a primary key succeeds" \
	"$(sql "BEGIN; WITH d AS (DELETE FROM pk RETURNING 1) SELECT count(*) FROM d; ROLLBACK;")" "$TOTAL"
check "an UPDATE over ten columnar partitions with a primary key succeeds" \
	"$(sql "BEGIN; WITH u AS (UPDATE pk SET v = v + 1 RETURNING 1) SELECT count(*) FROM u; ROLLBACK;")" "$TOTAL"

# The bound itself. The first partition takes fewer buckets than the bound (premise
# above), the second crosses it, and from there each partition costs one storage
# lock: nine of them. Exactly row_lock_buckets buckets, not one more.
check "the bulk DELETE holds row_lock_buckets row buckets and one storage lock in each of the nine partitions past them" \
	"$(sql "BEGIN; DELETE FROM p; $HELD; ROLLBACK;")" "1024|9"
check "the bulk UPDATE with a primary key, which takes its buckets row by row, holds the same" \
	"$(sql "BEGIN; UPDATE pk SET v = v + 1; $HELD; ROLLBACK;")" "1024|9"
check "the next transaction in the same session gets the whole bound again" \
	"$(sql "BEGIN; DELETE FROM p; ROLLBACK; BEGIN; DELETE FROM p WHERE id < $((2 * ROWS)); $HELD; ROLLBACK;")" "1024|1"
psql_run "UPDATE p SET v = v + 1; UPDATE pk SET v = v + 1;" >/dev/null 2>&1
check "and committed, the bulk UPDATEs changed every row once" \
	"$(q "SELECT (SELECT count(*) || ':' || sum(v - id) FROM p) || '|' || (SELECT count(*) || ':' || sum(v - id) FROM pk)")" \
	"$TOTAL:$TOTAL|$TOTAL:$TOTAL"

# ---- sessions that stay open -------------------------------------------------------
# sess_open NAME: a psql reading statements from a fifo, its output in $W/NAME.out.
W="$PGC_WORKDIR/rlt"
mkdir -p "$W" && chmod 777 "$W"
declare -A SFD SPID
sess_open() {
	mkfifo "$W/$1.in"
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAt -v VERBOSITY=sqlstate <"$W/$1.in" >"$W/$1.out" 2>&1 &
	SPID[$1]=$!
	local fd
	exec {fd}>"$W/$1.in"
	SFD[$1]=$fd
	printf '%s\n' "SET application_name = 'rlt_$1';" >&"$fd"
}
send() { printf '%s\n' "$2" >&"${SFD[$1]}"; }
# sess_sync NAME TAG: wait until NAME has run everything sent so far -> yes|timeout
sess_sync() {
	local i
	send "$1" "\\echo <<$2>>"
	for i in $(seq 1 600); do
		grep -q "^<<$2>>\$" "$W/$1.out" 2>/dev/null && { echo yes; return; }
		sleep 0.1
	done
	echo timeout
}
# since NAME TAG: NAME's output after the line <<TAG>>, as the first ERROR's SQLSTATE or ok
since() {
	local out
	out="$(sed -n "/^<<$2>>\$/,\$p" "$W/$1.out" | grep -v '^<<')"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
	else
		echo ok
	fi
}
# waited NAME -> the class (objsubid) of the advisory lock NAME waits on, or what else
waited() {
	local i got=""
	for i in $(seq 1 200); do
		got="$(q "SELECT coalesce(string_agg(CASE WHEN l.locktype = 'advisory' THEN l.objsubid::text ELSE l.locktype END, ','), '')
		            FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		           WHERE a.application_name = 'rlt_$1' AND NOT l.granted")"
		[ -n "$got" ] && break
		sleep 0.1
	done
	echo "waited:${got:-nothing}"
}
sess_close() {
	send "$1" "\\q"
	exec {SFD[$1]}>&-
	wait "${SPID[$1]}" 2>/dev/null
}
sess_open a
sess_open b
sess_open c

# ---- the rest of the server, while a bulk transaction is open -------------------------
# a's DELETE over two partitions fits either way. A second session then asks for all
# of the measured table but 1536 locks. With buckets per storage, a holds two
# partitions' worth and that does not fit.
send a "\\echo <<c1>>"
send a "BEGIN; DELETE FROM p WHERE id < $((2 * ROWS));"
_a="$(sess_sync a c1d)"
send a "$HELD;"
_a="$_a|$(sess_sync a c1h)"
check "premise: the DELETE over two columnar partitions is open" \
	"$_a|$(since a c1)" "yes|yes|ok"
check "while a DELETE over two columnar partitions is open, another session can still take all but 1536 of the lock table" \
	"$(sql "DO \$\$ BEGIN FOR i IN 1..$(( ${CAP:-0} - 1536 )) LOOP PERFORM pg_advisory_xact_lock(i); END LOOP; END \$\$; SELECT 'ok';")" "ok"
send a "ROLLBACK;"
sess_sync a c1e >/dev/null

# ---- the storage lock does the bucket's job ---------------------------------------------
# PAST: the statement that spends the bound, in partitions 0 to 2. Rows of partition 9
# (27000 and up) are untouched by it, so partition 9 is locked whole by the first
# write there that comes after it.
PAST="UPDATE pk SET v = v + 1 WHERE id < $((3 * ROWS));"

# I1: a, past the bound, updates row 27001. b's UPDATE of it waits on a's storage lock.
send a "\\echo <<i1>>"
send a "BEGIN; $PAST UPDATE pk SET v = -1 WHERE id = 27001;"
sess_sync a i1d >/dev/null
send b "\\echo <<i1>>"
send b "UPDATE pk SET v = -2 WHERE id = 27001;"
_w="$(waited b)"
send a "COMMIT;"
sess_sync a i1c >/dev/null
sess_sync b i1e >/dev/null
check "an UPDATE of a row that a transaction past the bound updated waits for that transaction, then updates the new version" \
	"$_w|$(since a i1)|$(since b i1)" "waited:transactionid|ok|ok"

# I2: the same for a DELETE, whose rows are serialized at the flush: a deletes row
# 27002 and inserts its key again, so b, without the wait, reaches a's key first.
send a "\\echo <<i2>>"
send a "BEGIN; $PAST DELETE FROM pk WHERE id = 27002; INSERT INTO pk VALUES (27002, -3);"
sess_sync a i2d >/dev/null
send b "\\echo <<i2>>"
send b "UPDATE pk SET v = -4 WHERE id = 27002;"
_w="$(waited b)"
send a "COMMIT;"
sess_sync a i2c >/dev/null
sess_sync b i2e >/dev/null
check "an UPDATE of a row that a transaction past the bound deleted and re-inserted waits for that transaction, then updates nothing and never fails with 23505" \
	"$_w|$(since a i2)|$(since b i2)" "waited:transactionid|ok|ok"

# I3: a, inside the bound, updates row 27003 and holds its bucket. b spends the bound
# and then updates the row: it still waits on the bucket.
send a "\\echo <<i3>>"
send a "BEGIN; UPDATE pk SET v = -5 WHERE id = 27003;"
sess_sync a i3d >/dev/null
send b "\\echo <<i3>>"
send b "BEGIN; $PAST UPDATE pk SET v = -6 WHERE id = 27003;"
_w="$(waited b)"
send a "COMMIT;"
sess_sync a i3c >/dev/null
sess_sync b i3e >/dev/null
check "a transaction past the bound waits for another transaction that updated the row, then updates the new version" \
	"$_w|$(since a i3)|$(since b i3)" "waited:transactionid|ok|ok"
send b "ROLLBACK;"
sess_sync b i3r >/dev/null

# I4: a rolled-back savepoint releases the storage locks taken under it. a's later
# UPDATE of row 27004 must take partition 9's again.
send a "\\echo <<i4>>"
send a "BEGIN; SAVEPOINT s; $PAST UPDATE pk SET v = v + 1 WHERE id >= 27000; ROLLBACK TO SAVEPOINT s; UPDATE pk SET v = -7 WHERE id = 27004;"
sess_sync a i4d >/dev/null
send b "\\echo <<i4>>"
send b "UPDATE pk SET v = -8 WHERE id = 27004;"
_w="$(waited b)"
send a "COMMIT;"
sess_sync a i4c >/dev/null
sess_sync b i4e >/dev/null
check "after a rolled-back savepoint, an UPDATE of a row updated past the bound waits for that transaction, then updates the new version" \
	"$_w|$(since a i4)|$(since b i4)" "waited:transactionid|ok|ok"

# I5: PREPARE TRANSACTION carries the storage lock into the prepared transaction, as
# it carries the buckets. b waits until COMMIT PREPARED.
send a "\\echo <<i5>>"
send a "BEGIN; $PAST UPDATE pk SET v = -9 WHERE id = 27005; PREPARE TRANSACTION 'rlt_i5';"
sess_sync a i5d >/dev/null
send b "\\echo <<i5>>"
send b "UPDATE pk SET v = -10 WHERE id = 27005;"
_w="$(waited b)"
send a "COMMIT PREPARED 'rlt_i5';"
sess_sync a i5c >/dev/null
sess_sync b i5e >/dev/null
check "an UPDATE of a row a prepared transaction past the bound updated waits until COMMIT PREPARED, then updates the new version" \
	"$_w|$(since a i5)|$(since b i5)" "waited:transactionid|ok|ok"

# I6: the probe's own storage lock is what covers a row between the probe and the
# flush, because past the bound step 3 gives the row's bucket back. a spends the
# bound and updates rows 27006 and 27007 in one statement. The CASE calls rlt_wait()
# for 27007, which waits on an advisory lock c holds, so a has probed and updated
# 27006 and is parked before its statement flushes. b's UPDATE of 27006 must wait on
# the storage lock a's probe took. Without it, b reaches a's unique key first and
# fails with 23505.
psql_run "CREATE FUNCTION rlt_wait() RETURNS int LANGUAGE plpgsql VOLATILE AS \$\$
BEGIN PERFORM pg_advisory_lock(424242); RETURN -1; END\$\$;" >/dev/null
# parked NAME -> parked once NAME waits on advisory lock 424242, else not parked
parked() {
	local i
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		         WHERE a.application_name = 'rlt_$1' AND NOT l.granted
		           AND l.locktype = 'advisory' AND l.objid = 424242")" = 1 ] && { echo parked; return; }
		sleep 0.1
	done
	echo "not parked"
}
send c "SELECT pg_advisory_lock(424242);"
sess_sync c i6l >/dev/null
send a "\\echo <<i6>>"
send a "BEGIN; $PAST UPDATE pk SET v = CASE WHEN id = 27007 THEN rlt_wait() ELSE -1 END WHERE id IN (27006, 27007);"
_p="$(parked a)"
send b "\\echo <<i6>>"
send b "UPDATE pk SET v = -2 WHERE id = 27006;"
_w="$(waited b)"
send c "SELECT pg_advisory_unlock(424242);"
sess_sync c i6u >/dev/null
sess_sync a i6d >/dev/null
send a "COMMIT;"
sess_sync a i6c >/dev/null
sess_sync b i6e >/dev/null
check "an UPDATE of a row that a transaction past the bound updated, while that statement is still running, waits for that transaction, then updates the new version" \
	"$_p|$_w|$(since a i6)|$(since b i6)|$(q "SELECT v FROM pk WHERE id = 27006")" "parked|waited:transactionid|ok|ok|-2"

# I7: the order of the probe's first two steps. pgcolumnar.row_lock_hold_ms pauses b's
# probe of row 27008 between them, and a, past the bound, updates the row in the pause.
# Bucket first: b holds the row's bucket in the pause, so a waits on it, and when b
# goes on to the storage lock a now holds, the two deadlock. a waits with a long
# deadlock_timeout, so b is the one that detects it and fails with 40P01; a then wins.
# Storage lock first: b passes the storage lock before a takes it, a takes the bucket
# and gives it back, and b takes it after: neither waits for the other, and b reaches
# a's unique key and fails with 23505.
send a "\\echo <<i7>>"
send a "BEGIN; SET LOCAL deadlock_timeout = '10min'; $PAST"
sess_sync a i7p >/dev/null
send b "\\echo <<i7>>"
send b "SET pgcolumnar.row_lock_hold_ms = 5000;"
send b "UPDATE pk SET v = -2 WHERE id = 27008;"
send b "RESET pgcolumnar.row_lock_hold_ms;"
_h="$(for i in $(seq 1 200); do
	[ "$(q "SELECT wait_event_type FROM pg_stat_activity WHERE application_name = 'rlt_b' AND state = 'active'")" = Extension ] && { echo held; break; }
	sleep 0.1; done)"
send a "UPDATE pk SET v = -1 WHERE id = 27008;"
_wa="$(waited a)"
_wb="$(waited b)"
send a "COMMIT;"
sess_sync a i7c >/dev/null
sess_sync b i7c >/dev/null
check "a probe takes the row's bucket before the storage lock: a transaction past the bound that updates the row between them waits on the bucket, and the probe then deadlocks with it and fails with 40P01" \
	"${_h:-not held}|a:$_wa|b:$_wb|$(since a i7)|$(since b i7)|$(q "SELECT v FROM pk WHERE id = 27008")" \
	"held|a:waited:104|b:waited:112|ok|40P01|-1"

# I8: the price of the storage lock, pinned. b updates row 27008 and stays open. a
# spends the bound and updates row 27007 in the same partition, which takes that
# partition's storage lock. a does not wait for b: the unique check's dirty fetch of
# key 27007 reports only that row's own writers (#2390). Before that it reported b,
# a waited, and b's next UPDATE closed a deadlock (40P01, #2376). b updates row 27012,
# which a never touched: it waits on a's storage lock, which is the price that remains,
# and goes on once a commits.
send b "\\echo <<i8>>"
send b "BEGIN; UPDATE pk SET v = -3 WHERE id = 27008;"
sess_sync b i8p >/dev/null
send a "\\echo <<i8>>"
send a "BEGIN; SET LOCAL deadlock_timeout = '10min'; $PAST UPDATE pk SET v = -4 WHERE id = 27007;"
_wa="$(waited a)"
send b "UPDATE pk SET v = -5 WHERE id = 27012;"
_wb="$(waited b)"
send a "COMMIT;"
sess_sync a i8c >/dev/null
send b "ROLLBACK;"
sess_sync b i8r >/dev/null
check "pinned: a transaction past the bound does not wait at the unique index for another open writer of the partition (#2390), so that writer's next UPDATE there, even of a row it never touched, waits on its storage lock until it commits, and neither fails" \
	"a:$_wa|b:$_wb|$(since a i8)|$(since b i8)|$(q "SELECT string_agg(id || ':' || CASE WHEN v < 0 THEN v::text ELSE 'unchanged' END, ',' ORDER BY id) FROM pk WHERE id IN (27007, 27008, 27012)")" \
	"a:waited:nothing|b:waited:112|ok|ok|27007:-4,27008:-1,27012:unchanged"

sess_close a
sess_close b
sess_close c
check "each contested row has one version: the second writer's where it followed the first's UPDATE, the first's where the first deleted the row or the second rolled back" \
	"$(q "SELECT (SELECT count(*) - count(DISTINCT id) FROM pk) || '|' ||
	             (SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM pk WHERE id BETWEEN 27001 AND 27005)")" \
	"0|27001:-2,27002:-3,27003:-5,27004:-8,27005:-10"
check "no backend was terminated by a signal" \
	"$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)" "0"

pgc_summary
