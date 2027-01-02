#!/usr/bin/env bash
#
# A bulk DELETE or UPDATE over many columnar partitions must not fill the shared lock
# table with row-identity locks (#2371).
#
# Each flush took one row-identity bucket (advisory class 104) per flushed row and
# held it to commit, up to pgcolumnar.row_lock_buckets (1024) per storage: with default
# settings 14 partitions ran the server out of shared memory, and a heap table with the
# same rows held none. #2371 bounded that to row_lock_buckets in all, and one lock per
# storage past it (class 112). Since #2760 a transaction holds neither: unrelated rows
# share a bucket, so transactions that held some and then waited deadlocked. A writer
# of a table with a unique index takes the row's bucket for the moment between its
# check of the row and its mark of it, and the mark is what a second writer waits for.
#
# THE CLUSTER RUNS max_locks_per_transaction = 24, so one lock a row over ten
# partitions of 3000 rows is far more than the lock table holds: 3265 (PG 19) to 6241
# (PG 18). The table's capacity is MEASURED here (advisory locks one idle session can
# take) rather than assumed, because it depends on the major's background slots and on
# spare shared memory, and the premise is stated against that measurement.
#
# The second half covers a second UPDATE of a row that a transaction wrote after it
# had updated more than row_lock_buckets rows ("past the bound", where #2371 changed to
# the storage lock). Since #2425 the second writer waits for that transaction, as heap
# does, and at READ COMMITTED then updates the new version, never a 23505 for a
# duplicate the user never wrote. Each arm reads which lock the second session waited
# on from pg_locks. I7 reads the bucket in the moment it is held. I8 and I9 update
# unrelated rows, and there nobody may wait (#2760).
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
check "premise: one lock a row over ten partitions exceeds the lock table, which has room for more than 1536 locks" \
	"$(if ! pgc_is_number "${CAP:-x}"; then echo "unmeasured: cap=[$CAP]"
	   elif [ $((ROWS * PARTS)) -le "$CAP" ]; then echo "fits: $ROWS x $PARTS <= $CAP"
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

# What they hold once the statement is over: nothing that grows with the rows or the
# partitions.
check "the bulk DELETE over ten partitions holds no row bucket and no storage lock" \
	"$(sql "BEGIN; DELETE FROM p; $HELD; ROLLBACK;")" "0|0"
check "the bulk UPDATE with a primary key, which takes a bucket for each row it checks, gives each one back" \
	"$(sql "BEGIN; UPDATE pk SET v = v + 1; $HELD; ROLLBACK;")" "0|0"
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
# of the measured table but 1536 locks. With a held bucket per row and per storage, a
# held two partitions' worth and that did not fit.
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

# ---- a second writer of the row ---------------------------------------------------------
# PAST: the statement that updates more than row_lock_buckets rows, in partitions 0 to
# 2. Rows of partition 9 (27000 and up) are untouched by it.
PAST="UPDATE pk SET v = v + 1 WHERE id < $((3 * ROWS));"

# I1: a, past the bound, updates row 27001. b's UPDATE of it waits for a.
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

# I2: the same for a DELETE: a deletes row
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

# I3: a, inside the bound, updates row 27003. b goes past the bound and then updates
# the row: it waits for a.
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

# I4: a rolled-back savepoint withdraws the marks made under it. a's later UPDATE of
# row 27004 must be marked again.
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

# I5: PREPARE TRANSACTION keeps the row's mark with the prepared transaction. b waits
# until COMMIT PREPARED.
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

# I6: what covers a row between its update and the flush is the published mark. a goes
# past the bound and updates rows 27006 and 27007 in one statement. The CASE calls
# rlt_wait() for 27007, which waits on an advisory lock c holds, so a has updated 27006
# and is parked before its statement flushes. b's UPDATE of 27006 must wait for a.
# Otherwise b reaches a's unique key first and fails with 23505.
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

# I7: the moment between the check and the mark. pgcolumnar.row_lock_hold_ms pauses b
# there, holding the bucket of row 27008, with nothing published. a's UPDATE of the row
# finds no mark, so the bucket is what it waits on. b then marks the row, gives the
# bucket back and commits, and a goes on to b's version.
send b "\\echo <<i7>>"
send b "SET pgcolumnar.row_lock_hold_ms = 5000;"
send b "UPDATE pk SET v = -2 WHERE id = 27008;"
send b "RESET pgcolumnar.row_lock_hold_ms;"
_h="$(for i in $(seq 1 200); do
	[ "$(q "SELECT wait_event_type FROM pg_stat_activity WHERE application_name = 'rlt_b' AND state = 'active'")" = Extension ] && { echo held; break; }
	sleep 0.1; done)"
send a "\\echo <<i7>>"
send a "UPDATE pk SET v = v - 1 WHERE id = 27008;"
_wa="$(waited a)"
sess_sync a i7c >/dev/null
sess_sync b i7c >/dev/null
check "a writer that has checked a row and not yet marked it holds the row's bucket: a second UPDATE of the row waits on the bucket, then updates the new version" \
	"${_h:-not held}|$_wa|$(since a i7)|$(since b i7)|$(q "SELECT v FROM pk WHERE id = 27008")" \
	"held|waited:104|ok|ok|-3"

# I8: b updates row 27008 and stays open. a goes past the bound and updates row 27007 in
# the same partition, then b updates row 27012, which a never touched. Past the bound a
# held a lock on the whole storage, and b waited on it until a ended (#2376).
send b "\\echo <<i8>>"
send b "BEGIN; SET LOCAL lock_timeout = '5s'; UPDATE pk SET v = -3 WHERE id = 27008;"
sess_sync b i8p >/dev/null
send a "\\echo <<i8>>"
send a "BEGIN; SET LOCAL lock_timeout = '5s'; $PAST UPDATE pk SET v = -4 WHERE id = 27007;"
sess_sync a i8a >/dev/null
send b "UPDATE pk SET v = -5 WHERE id = 27012;"
sess_sync b i8b >/dev/null
send a "COMMIT;"
sess_sync a i8c >/dev/null
send b "COMMIT;"
sess_sync b i8r >/dev/null
check "an UPDATE does not wait for an open transaction that updated thousands of other rows of the table, and neither fails (#2760)" \
	"$(since a i8)|$(since b i8)|$(q "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM pk WHERE id IN (27007, 27008, 27012)")" \
	"ok|ok|27007:-4,27008:-3,27012:-5"

# I9: the same inside the bound, in a table of two row groups, one for each transaction
# (two writers of one group still wait for the group's lock). 300 rows of each share
# buckets with the other's for certain, of 1024 for the rows and of 128 for the keys. a
# held its buckets to commit, so b waited at once, and a's second UPDATE could then wait
# for b: a deadlock between unrelated rows.
psql_run "CREATE TABLE two (id int PRIMARY KEY, v int) USING pgcolumnar;" >/dev/null
psql_run "INSERT INTO two SELECT g, 0 FROM generate_series(1, 1000) g;" >/dev/null
psql_run "INSERT INTO two SELECT g, 0 FROM generate_series(1001, 2000) g;" >/dev/null
send a "\\echo <<i9>>"
send b "\\echo <<i9>>"
send a "BEGIN; SET LOCAL lock_timeout = '5s'; UPDATE two SET v = -6 WHERE id BETWEEN 1 AND 300;"
sess_sync a i9a >/dev/null
send b "BEGIN; SET LOCAL lock_timeout = '5s'; UPDATE two SET v = -7 WHERE id BETWEEN 1001 AND 1300;"
sess_sync b i9b >/dev/null
send a "UPDATE two SET v = -6 WHERE id BETWEEN 301 AND 600;"
sess_sync a i9c >/dev/null
send b "UPDATE two SET v = -7 WHERE id BETWEEN 1301 AND 1600;"
sess_sync b i9d >/dev/null
send a "COMMIT;"
send b "COMMIT;"
sess_sync a i9e >/dev/null
sess_sync b i9f >/dev/null
check "two open transactions that each update hundreds of rows of their own, twice, in separate row groups of one table, do not wait for each other (#2760)" \
	"$(since a i9)|$(since b i9)|$(q "SELECT count(*) FILTER (WHERE v = -6) || ':' || count(*) FILTER (WHERE v = -7) FROM two")" \
	"ok|ok|600:600"

# I10: a pauses while it holds row 27009's bucket, and b, which has checked the row too,
# waits on the bucket. a then marks the row, gives the bucket back and stays open. b gets
# the bucket, finds a's mark and waits for a. Had b kept the bucket in that wait, a could
# not have updated another row that shares it: a deadlock.
send a "\\echo <<i10>>"
send a "BEGIN; SET LOCAL pgcolumnar.row_lock_hold_ms = 3000; UPDATE pk SET v = -8 WHERE id = 27009;"
_h="$(for i in $(seq 1 200); do
	[ "$(q "SELECT wait_event_type FROM pg_stat_activity WHERE application_name = 'rlt_a' AND state = 'active'")" = Extension ] && { echo held; break; }
	sleep 0.1; done)"
send b "\\echo <<i10>>"
send b "UPDATE pk SET v = v - 1 WHERE id = 27009;"
_w="$(waited b)"
sess_sync a i10a >/dev/null
_w2="$(for i in $(seq 1 200); do
	_g="$(q "SELECT (SELECT count(*) FROM pg_locks x WHERE x.pid = a.pid AND x.objsubid = 104 AND x.granted)
	           FROM pg_locks l JOIN pg_stat_activity a USING (pid)
	          WHERE a.application_name = 'rlt_b' AND NOT l.granted AND l.locktype = 'transactionid'")"
	[ -n "$_g" ] && { echo "then transactionid, holding $_g"; break; }
	sleep 0.1; done)"
send a "COMMIT;"
sess_sync a i10c >/dev/null
sess_sync b i10e >/dev/null
check "a second writer that lost the race to mark a row waits for the first one's transaction and holds no row bucket meanwhile, then updates the new version (#2760)" \
	"${_h:-not held}|$_w|${_w2:-never waited for a}|$(since a i10)|$(since b i10)|$(q "SELECT v FROM pk WHERE id = 27009")" \
	"held|waited:104|then transactionid, holding 0|ok|ok|-9"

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
