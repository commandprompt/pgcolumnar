#!/usr/bin/env bash
#
# A bulk INSERT or UPDATE over many columnar partitions with a unique index must not
# fill the shared lock table with unique-key locks (#2377).
#
# An UPDATE that keeps its keys takes none of these locks since #2760: the row's old
# version, which is in the index, guards the key.
#
# Each insert into a table with a unique index takes the key's bucket (advisory class
# 103) and holds it to commit, up to pgcolumnar.unique_lock_buckets (128) per index.
# The bound was per index, so a statement over P partitions with a primary key held up
# to 128 x P of them: at default settings 105 partitions ran PG 18 out of shared memory
# on an UPDATE, and a heap table with the same rows held none. A transaction now takes
# at most a budget of buckets in all, the larger of row_lock_buckets and
# unique_lock_buckets (1024 here). Past that, its insert into any further index holds
# that index's lock (class 113) in ExclusiveLock to commit, and only probes the key's
# bucket (takes it, waiting if it must, and releases it). Inside the budget an insert
# holds the bucket and probes the index lock in RowShareLock. Holding one lock before
# probing the other is what orders two inserters of one key across the two paths.
#
# THE CLUSTER RUNS max_locks_per_transaction = 24, so 64 partitions of 2000 rows are
# enough to fill the lock table: 128 buckets per partition, 8192 in all, against 3265
# (PG 19) to 6241 (PG 18) locks. 2000 rows fill all 128 buckets of each partition's
# index, so the budget ends exactly at a partition boundary, after eight, and the
# counts below are exact. The table's capacity is MEASURED here (advisory locks one
# idle session can take) rather than assumed, and each premise is stated against that
# measurement.
#
# The second half proves the index lock does the bucket's job. A transaction past its
# budget holds no bucket for a key it inserts into an index it locked whole, so a
# second inserter of that key must wait on the index lock and then fail with 23505.
# Without the wait the second insert's btree check cannot see the first's row, which
# is still in its private buffer, and both commit. Each arm reads which lock the
# second session waited on, by class, from pg_locks. pada and padb spend the budget:
# 4000 rows into eight unique indexes, 1024 buckets. X1, X2 and C1 prove the budget
# costs no deadlock base did not have between those arms' writers of disjoint keys,
# and holds when another transaction is inserting into the same partitions.
#
# Z2 was pinned as a regression (#2396): a transaction past its budget kept its index
# lock while it waited on a bucket, so the bucket's holder, inserting any other key
# into that index, waited for it, and the two deadlocked. Now such a transaction holds
# the buckets of the keys its index lock covered, gives the lock back, and only then
# waits. Z2 must commit both, as its heap control does. F, S and P prove the covered
# keys stay locked across the wait, in a savepoint and through PREPARE, and that the
# index flips back to its lock; C2 that only the index where it waited adds buckets.
#
# Usage:  test/unique_lock_table.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_unique_lock_table.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
export PGC_EXTRA_CONF=$'max_locks_per_transaction=24\nmax_prepared_transactions=8'
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

PARTS=64
ROWS=2000
TOTAL=$((PARTS * ROWS))

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# No wait in this suite may hang it: a lock wait gives up after two minutes (55P03).
psql_run "ALTER DATABASE $PGC_DB SET lock_timeout = '120s';" >/dev/null
# pk, ki: columnar with a primary key, filled and empty. hpk, hki: the heap controls.
for t in pk ki hpk hki; do
	case "$t" in
		pk | ki) am="USING pgcolumnar" ;;
		*) am="" ;;
	esac
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
	          DO \$\$ BEGIN FOR i IN 0..$((PARTS - 1)) LOOP
	            EXECUTE format('CREATE TABLE ${t}_%s PARTITION OF $t FOR VALUES FROM (%s) TO (%s) $am',
	                           i, i * $ROWS, (i + 1) * $ROWS);
	          END LOOP; END \$\$;" >/dev/null
done
# eight partitions per transaction, so the fixture also loads where the bug is present
for i in $(seq 0 8 $((PARTS - 1))); do
	psql_run "INSERT INTO pk SELECT g, g FROM generate_series($((i * ROWS)), $(((i + 8) * ROWS - 1))) g;" >/dev/null
done
psql_run "INSERT INTO hpk SELECT g, g FROM generate_series(0, $((TOTAL - 1))) g;" >/dev/null
# the budget spenders, one per session, and the contested tables. Each contested
# table holds a row already: the first insert into a storage takes its storage-row lock
# (class 102) to commit, which a second inserter would wait on first.
psql_run "CREATE TABLE pada (c1 int UNIQUE, c2 int UNIQUE, c3 int UNIQUE, c4 int UNIQUE,
                             c5 int UNIQUE, c6 int UNIQUE, c7 int UNIQUE, c8 int UNIQUE) USING pgcolumnar;
          CREATE TABLE padb (LIKE pada INCLUDING ALL) USING pgcolumnar;
          CREATE TABLE ku (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku VALUES (70, 0);
          CREATE TABLE kd (id int UNIQUE DEFERRABLE INITIALLY DEFERRED, v int) USING pgcolumnar;
          INSERT INTO kd VALUES (60, 0);
          CREATE TABLE kn (id int UNIQUE, v int) USING pgcolumnar;
          INSERT INTO kn VALUES (0, 0);
          CREATE TABLE ku2 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku2 VALUES (0, 0);
          CREATE TABLE ku3 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku3 VALUES (0, 0);
          CREATE TABLE ku4 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku4 VALUES (0, 0);
          CREATE TABLE ku5 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku5 VALUES (0, 0);
          CREATE TABLE ku6 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku6 VALUES (0, 0);
          CREATE TABLE ku7 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku7 VALUES (0, 0);
          CREATE TABLE ku8 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku8 VALUES (0, 0);
          CREATE TABLE ku9 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku9 VALUES (0, 0);
          CREATE TABLE ku10 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku10 VALUES (0, 0);
          CREATE TABLE ku11 (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO ku11 VALUES (0, 0);
          CREATE TABLE kd2 (id int UNIQUE DEFERRABLE INITIALLY DEFERRED, v int) USING pgcolumnar;
          INSERT INTO kd2 VALUES (0, 0);
          CREATE TABLE hku7 (id int PRIMARY KEY, v int);
          INSERT INTO hku7 VALUES (0, 0);
          CREATE TABLE kprobe (id int PRIMARY KEY) USING pgcolumnar;
          INSERT INTO kprobe VALUES (-1);
          CREATE TABLE kch (id int PRIMARY KEY, v int) USING pgcolumnar;
          INSERT INTO kch SELECT g, 0 FROM generate_series(1, 2000) g;
          CREATE TABLE kpart (k int, v int) USING pgcolumnar;
          CREATE UNIQUE INDEX ON kpart (k) WHERE v > 0;
          INSERT INTO kpart VALUES (1, 0);
          CREATE TABLE kexpr (k int, v int) USING pgcolumnar;
          CREATE UNIQUE INDEX ON kexpr ((k + v));
          INSERT INTO kexpr VALUES (1, 0);
          CREATE TABLE kexcl (r int4range, v int, EXCLUDE USING gist (r WITH &&)) USING pgcolumnar;
          INSERT INTO kexcl VALUES ('[1,2)', 0);
          CREATE TABLE kc (k int, v int) USING pgcolumnar;
          INSERT INTO kc SELECT g, 0 FROM generate_series(1, 200) g;
          CREATE FUNCTION ult_gate(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS \$f\$
          BEGIN
            IF current_setting('ult.gate', true) = 'on' THEN
              PERFORM pg_advisory_lock_shared(2377);
              PERFORM pg_advisory_unlock_shared(2377);
            END IF;
            RETURN x;
          END \$f\$;
          CREATE FUNCTION ult_bucket(k int) RETURNS int LANGUAGE plpgsql AS \$f\$
          DECLARE b int;
          BEGIN
            BEGIN
              INSERT INTO kprobe VALUES (k);
              SELECT objid INTO b FROM pg_locks
               WHERE pid = pg_backend_pid() AND locktype = 'advisory' AND objsubid = 103
                 AND classid = 'kprobe_pkey'::regclass::oid;
              RAISE EXCEPTION 'undo';
            EXCEPTION WHEN raise_exception THEN RETURN b;
            END;
          END \$f\$;
          CREATE FUNCTION ult_hold(x int) RETURNS int LANGUAGE plpgsql VOLATILE AS \$f\$
          BEGIN
            PERFORM pg_advisory_lock_shared(2378);
            PERFORM pg_advisory_unlock_shared(2378);
            RETURN x;
          END \$f\$;" >/dev/null

# past TABLE N: the statement that spends the budget, keys N*10000 and up
past() { echo "INSERT INTO $1 SELECT g, g, g, g, g, g, g, g FROM generate_series($(($2 * 10000)), $(($2 * 10000 + 3999))) g;"; }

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
# this session's unique-key buckets, index locks past the budget, and index locks
# inside it, as "103|113 exclusive|113 row exclusive"
HELD="SELECT count(*) FILTER (WHERE objsubid = 103) || '|' ||
             count(*) FILTER (WHERE objsubid = 113 AND mode = 'ExclusiveLock') || '|' ||
             count(*) FILTER (WHERE objsubid = 113 AND mode <> 'ExclusiveLock')
        FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'"

# kbk: the buckets of the keys the arms below pick from, probed with ult_bucket. Each
# probe is granted a bucket, which a transaction counts against its budget even when
# the probe rolls back, so at most 900 probes run in one transaction.
psql_run "CREATE TABLE kbk (k int PRIMARY KEY, b int);
          CREATE FUNCTION kb(int) RETURNS int LANGUAGE sql STABLE AS 'SELECT b FROM kbk WHERE k = \$1';
          CREATE FUNCTION kother(lo int, VARIADIC ks int[]) RETURNS int LANGUAGE sql STABLE AS
            'SELECT min(k) FROM kbk WHERE k > \$1 AND b <> ALL (SELECT kb(x) FROM unnest(\$2) x)';
          CREATE FUNCTION ksame(k0 int) RETURNS int LANGUAGE sql STABLE AS
            'SELECT min(k) FROM kbk WHERE k > \$1 AND b = kb(\$1)';" >/dev/null
fill_buckets() { # KEYS_SQL: a query of keys
	local n
	n="$(q "SELECT count(*) FROM ($1) s(k)")"
	for ((o = 0; o < n; o += 900)); do
		psql_run "INSERT INTO kbk SELECT k, ult_bucket(k)
		          FROM (SELECT k FROM ($1) s(k) ORDER BY k OFFSET $o LIMIT 900) t ON CONFLICT DO NOTHING;" >/dev/null
	done
}
fill_buckets "SELECT p * $ROWS + g FROM generate_series(0, $((PARTS - 1))) p, generate_series(0, 139) g"
for r in 1000 2000 3000 100000 200000; do fill_buckets "SELECT generate_series($r, $((r + 400)))"; done

# ---- premises ----------------------------------------------------------------
check "premise: the cluster runs max_locks_per_transaction 24 and the default bucket counts 128 and 1024" \
	"$(q "SELECT current_setting('max_locks_per_transaction') || '|' || current_setting('pgcolumnar.unique_lock_buckets')
	         || '|' || current_setting('pgcolumnar.row_lock_buckets')")" \
	"24|128|1024"
# CAP: the advisory locks one idle session can take before the table is full.
CAP="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAt \
	-c "DO \$\$ DECLARE i int := 0; BEGIN
	      LOOP i := i + 1; PERFORM pg_advisory_xact_lock(i); END LOOP;
	    EXCEPTION WHEN out_of_memory THEN RAISE NOTICE 'cap %', i - 1; END \$\$;" 2>&1 |
	sed -n 's/^NOTICE:  cap \([0-9]*\)$/\1/p')"
check "premise: every key the arms pick from has its bucket, and those buckets are all 128" \
	"$(q "SELECT count(*) - count(b) || '|' || count(DISTINCT b) FROM kbk")" "0|128"
# ONE partition's INSERT, inside the budget: the buckets it takes per partition.
ONE="$(sql "BEGIN; INSERT INTO ki SELECT g, g FROM generate_series(0, $((ROWS - 1))) g; $HELD; ROLLBACK;")"
ONE="${ONE%%|*}"
check "premise: one partition's INSERT fills all 128 buckets of its index" "$ONE" "128"
check "premise: 64 partitions of those buckets exceed the lock table, which has room for twice 1024 plus 512" \
	"$(if ! pgc_is_number "${CAP:-x}" || ! pgc_is_number "${ONE:-x}"; then echo "unmeasured: cap=[$CAP] one=[$ONE]"
	   elif [ $((ONE * PARTS)) -le "$CAP" ]; then echo "fits: $ONE x $PARTS <= $CAP"
	   elif [ "$CAP" -le 2560 ]; then echo "no room: cap $CAP"
	   else echo "exceeds, with room"; fi)" "exceeds, with room"
check "premise: one pass over a budget spender takes 1024 buckets" \
	"$(sql "BEGIN; $(past pada 1) $HELD; ROLLBACK;" | cut -d'|' -f1)" "1024"

# ---- the heap controls ------------------------------------------------------------
check "control: an INSERT over 64 heap partitions with a primary key succeeds" \
	"$(sql "BEGIN; WITH i AS (INSERT INTO hki SELECT g, g FROM generate_series(0, $((TOTAL - 1))) g RETURNING 1)
	        SELECT count(*) FROM i; ROLLBACK;")" "$TOTAL"
check "control: an UPDATE over 64 heap partitions with a primary key succeeds" \
	"$(sql "BEGIN; WITH u AS (UPDATE hpk SET v = v + 1 RETURNING 1) SELECT count(*) FROM u; ROLLBACK;")" "$TOTAL"

# ---- the bulk statements -------------------------------------------------------
check "an INSERT over 64 columnar partitions with a primary key succeeds" \
	"$(sql "BEGIN; WITH i AS (INSERT INTO ki SELECT g, g FROM generate_series(0, $((TOTAL - 1))) g RETURNING 1)
	        SELECT count(*) FROM i; ROLLBACK;")" "$TOTAL"
check "an UPDATE over 64 columnar partitions with a primary key succeeds" \
	"$(sql "BEGIN; WITH u AS (UPDATE pk SET v = v + 1 RETURNING 1) SELECT count(*) FROM u; ROLLBACK;")" "$TOTAL"

# The budget itself. Eight partitions fill it exactly, and from there each partition
# costs one index lock: 56 of them. No index lock is held in another mode. Exactly 1024
# buckets, not one more.
check "the bulk INSERT holds 1024 buckets, an index lock in each of the 56 partitions past them, and nothing else" \
	"$(sql "BEGIN; INSERT INTO ki SELECT g, g FROM generate_series(0, $((TOTAL - 1))) g; $HELD; ROLLBACK;")" "1024|56|0"
check "the bulk UPDATE, which keeps every key, takes no bucket and no index lock (#2760)" \
	"$(sql "BEGIN; UPDATE pk SET v = v + 1; $HELD; ROLLBACK;")" "0|0|0"
check "an UPDATE that changes the key takes the new keys' buckets, as an INSERT does" \
	"$(sql "BEGIN; UPDATE kch SET id = id + 100000; $HELD; ROLLBACK;")" "128|0|0"
# What "keeps its keys" compares is the plain unique indexes' columns. A partial index,
# one on an expression and an exclusion constraint are not among them, so an UPDATE of
# another column takes their locks as before.
check "an UPDATE that changes only the column a partial unique index tests takes that index's key lock, for the row can enter the index" \
	"$(sql "BEGIN; UPDATE kpart SET v = 1; $HELD; ROLLBACK;")" "1|0|0"
check "an UPDATE that changes only a column inside a unique index's expression takes that index's key lock" \
	"$(sql "BEGIN; UPDATE kexpr SET v = 1; $HELD; ROLLBACK;")" "1|0|0"
check "an UPDATE of any column takes the lock of an exclusion constraint" \
	"$(sql "BEGIN; UPDATE kexcl SET v = 1; $HELD; ROLLBACK;")" "1|0|0"
check "the next transaction in the same session gets the whole budget again" \
	"$(sql "BEGIN; INSERT INTO ki SELECT g, g FROM generate_series(0, $((TOTAL - 1))) g; ROLLBACK;
	        BEGIN; INSERT INTO ki SELECT g, g FROM generate_series(0, $((9 * ROWS - 1))) g; $HELD; ROLLBACK;")" "1024|1|0"
check "past the budget, an insert whose bucket the transaction holds takes no index lock" \
	"$(sql "BEGIN; $(past pada 2) INSERT INTO pada SELECT g, g, g, g, g, g, g, g FROM generate_series(30000, 33999) g;
	        $HELD; ROLLBACK;")" "1024|0|0"
psql_run "INSERT INTO ki SELECT g, g FROM generate_series(0, $((TOTAL - 1))) g; UPDATE pk SET v = v + 1;" >/dev/null 2>&1
check "and committed, the bulk INSERT and UPDATE wrote every row once" \
	"$(q "SELECT (SELECT count(*) || ':' || count(DISTINCT id) || ':' || sum(v - id) FROM ki) || '|' ||
	             (SELECT count(*) || ':' || count(DISTINCT id) || ':' || sum(v - id) FROM pk)")" \
	"$TOTAL:$TOTAL:0|$TOTAL:$TOTAL:$TOTAL"

# ---- sessions that stay open -------------------------------------------------------
# sess_open NAME: a psql reading statements from a fifo, its output in $W/NAME.out.
W="$PGC_WORKDIR/ult"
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
	printf '%s\n' "SET application_name = 'ult_$1';" >&"$fd"
}
send() { printf '%s\n' "$2" >&"${SFD[$1]}"; }
# sess_sync NAME TAG: wait until NAME has run everything sent so far -> yes|timeout
sess_sync() {
	local i
	send "$1" "\\echo <<$2>>"
	for i in $(seq 1 1500); do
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
# waited NAME [TRIES] -> the class (objsubid) of the advisory lock NAME waits on, or
# what else; the gate and hold locks of the validate arm (2377, 2378) are not counted
waited() {
	local i got=""
	for i in $(seq 1 "${2:-200}"); do
		got="$(q "SELECT coalesce(string_agg(CASE WHEN l.locktype = 'advisory' THEN l.objsubid::text ELSE l.locktype END, ','), '')
		            FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		           WHERE a.application_name = 'ult_$1' AND NOT l.granted
		             AND NOT (l.locktype = 'advisory' AND l.objid IN (2377, 2378))")"
		[ -n "$got" ] && break
		sleep 0.1
	done
	echo "waited:${got:-nothing}"
}
# holding NAME OBJID -> yes once NAME waits on advisory lock OBJID, else no
holding() {
	local i
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
		         WHERE a.application_name = 'ult_$1' AND NOT l.granted
		           AND l.locktype = 'advisory' AND l.objid = $2")" = 1 ] && { echo yes; return; }
		sleep 0.1
	done
	echo no
}
sess_close() {
	send "$1" "\\q"
	exec {SFD[$1]}>&-
	wait "${SPID[$1]}" 2>/dev/null
}
# contest TAG A_SQL B_SQL [FINISH] [B_AFTER]: a runs A_SQL and stays open; b runs
# B_SQL; once b waits, a runs FINISH (COMMIT). -> waited:<class>|<a>|<b>
contest() {
	local w
	send a "\\echo <<$1>>"
	send a "$2"
	sess_sync a "$1d" >/dev/null
	send b "\\echo <<$1>>"
	send b "$3"
	w="$(waited b)"
	send a "${4:-COMMIT;}"
	sess_sync a "$1c" >/dev/null
	sess_sync b "$1e" >/dev/null
	echo "$w|$(since a "$1")|$(since b "$1")"
	if [ -n "${5:-}" ]; then
		send b "$5"
		sess_sync b "$1r" >/dev/null
	fi
}
sess_open a
sess_open b

# ---- the index lock does the bucket's job ---------------------------------------------
check "an insert of a key that a transaction past its budget inserted waits on its index lock, then fails with 23505" \
	"$(contest j1 "BEGIN; $(past pada 3) INSERT INTO ku VALUES (1, -1);" "INSERT INTO ku VALUES (1, -2);")" \
	"waited:113|ok|23505"
check "a transaction past its budget inserting a key that another transaction past its budget inserted waits on the index lock, then fails with 23505" \
	"$(contest j2 "BEGIN; $(past pada 4) INSERT INTO ku VALUES (2, -1);" \
		"BEGIN; $(past padb 4) INSERT INTO ku VALUES (2, -2);" "COMMIT;" "ROLLBACK;")" \
	"waited:113|ok|23505"
# J3, J11: the other transaction holds the key's bucket, so the transaction past its
# budget, its index lock just taken, gives that back and waits on the bucket.
check "a transaction past its budget inserting a key that another transaction inserted inside its budget takes the bucket and waits on it, then fails with 23505" \
	"$(contest j3 "BEGIN; INSERT INTO ku VALUES (3, -1);" \
		"BEGIN; $(past padb 5) INSERT INTO ku VALUES (3, -2);" "COMMIT;" "ROLLBACK;")" \
	"waited:103|ok|23505"
check "after a rolled-back savepoint, an insert of a key inserted past the budget still waits on the index lock, then fails with 23505" \
	"$(contest j4 "BEGIN; SAVEPOINT s; $(past pada 6) INSERT INTO ku VALUES (40, 0); ROLLBACK TO SAVEPOINT s; INSERT INTO ku VALUES (4, -1);" \
		"INSERT INTO ku VALUES (4, -2);")" \
	"waited:113|ok|23505"
check "a prepared transaction past its budget keeps its index lock: an insert of its key waits until COMMIT PREPARED, then fails with 23505" \
	"$(contest j5 "BEGIN; $(past pada 7) INSERT INTO ku VALUES (5, -1); PREPARE TRANSACTION 'ult_j5';" \
		"INSERT INTO ku VALUES (5, -2);" "COMMIT PREPARED 'ult_j5';")" \
	"waited:113|ok|23505"
check "on a deferrable unique index, an insert of a key inserted past the budget waits on the index lock, then fails with 23505" \
	"$(contest j6 "BEGIN; $(past pada 8) INSERT INTO kd VALUES (6, -1);" "INSERT INTO kd VALUES (6, -2);")" \
	"waited:113|ok|23505"
check "an insert of a key that a transaction past its budget updated a row to waits on the index lock, then fails with 23505" \
	"$(contest j7 "BEGIN; $(past pada 9) UPDATE ku SET id = 7, v = -1 WHERE id = 70;" "INSERT INTO ku VALUES (7, -2);")" \
	"waited:113|ok|23505"

# J10, J11: the first inserter is held mid-statement by ult_hold (2378), so its row is
# still in its private buffer, where the second insert's btree check cannot see it.
# Only the locks order the two here; without them both commit.
# held_contest TAG A_SQL B_SQL [B_AFTER] -> waited:<class>|<a>|<b>
held_contest() {
	local w
	send h "SELECT pg_advisory_lock(2378);"
	sess_sync h "$1h1" >/dev/null
	send a "\\echo <<$1>>"
	send a "$2"
	holding a 2378 >/dev/null
	send b "\\echo <<$1>>"
	send b "$3"
	w="$(waited b)"
	send h "SELECT pg_advisory_unlock(2378);"
	sess_sync h "$1h2" >/dev/null
	send a "COMMIT;"
	sess_sync a "$1c" >/dev/null
	sess_sync b "$1e" >/dev/null
	echo "$w|$(since a "$1")|$(since b "$1")"
	if [ -n "${4:-}" ]; then
		send b "$4"
		sess_sync b "$1r" >/dev/null
	fi
}
sess_open h
check "an insert of a key that a transaction past its budget holds mid-statement waits on its index lock, then fails with 23505" \
	"$(held_contest j10 "BEGIN; $(past pada 12) INSERT INTO ku VALUES (8, -1), (80, ult_hold(-1));" \
		"INSERT INTO ku VALUES (8, -2);")" \
	"waited:113|ok|23505"
check "a transaction past its budget inserting a key that another transaction holds mid-statement inside its budget takes the bucket and waits on it, then fails with 23505" \
	"$(held_contest j11 "BEGIN; INSERT INTO ku VALUES (9, -1), (90, ult_hold(-1));" \
		"BEGIN; $(past padb 13) INSERT INTO ku VALUES (9, -2);" "ROLLBACK;")" \
	"waited:103|ok|23505"

# R1, R2: the order of an insert's two steps. pgcolumnar.unique_lock_hold_ms pauses an
# insert between the lock it holds and the one it probes, and the other transaction
# inserts the same key during the pause. pausing NAME -> yes once NAME is in the pause.
pausing() {
	local i
	for i in $(seq 1 300); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity
		         WHERE application_name = 'ult_$1' AND wait_event_type = 'Extension'")" = 1 ] && { echo yes; return; }
		sleep 0.1
	done
	echo no
}
# R1: a, past its budget, holds the index lock and pauses before it probes the bucket.
send a "\\echo <<r1>>"
send a "BEGIN; $(past pada 17) SET LOCAL pgcolumnar.unique_lock_hold_ms = 3000; INSERT INTO ku VALUES (15, -1);"
_p="$(pausing a)"
send b "\\echo <<r1>>"
send b "INSERT INTO ku VALUES (15, -2);"
_w="$(waited b)"
sess_sync a r1d >/dev/null
send a "COMMIT;"
sess_sync a r1c >/dev/null
sess_sync b r1e >/dev/null
check "an insert of a key that a transaction past its budget is inserting, paused after taking the index lock, waits on the index lock, then fails with 23505" \
	"$_p|$_w|$(since a r1)|$(since b r1)|$(q "SELECT count(*) FROM ku WHERE id = 15")" "yes|waited:113|ok|23505|1"
# R2: a, inside its budget, holds the bucket and pauses before it probes the index
# lock; b, past its budget, inserts the key and then stays mid-statement.
send h "SELECT pg_advisory_lock(2378);"
sess_sync h r2h1 >/dev/null
send a "\\echo <<r2>>"
send a "BEGIN; SET LOCAL pgcolumnar.unique_lock_hold_ms = 3000; INSERT INTO ku VALUES (16, -1);"
_p="$(pausing a)"
send b "\\echo <<r2>>"
send b "BEGIN; $(past padb 17) INSERT INTO ku VALUES (16, -2), (160, ult_hold(-2));"
_w="$(waited b)"
sess_sync a r2d >/dev/null
send a "COMMIT;"
sess_sync a r2c >/dev/null
send h "SELECT pg_advisory_unlock(2378);"
sess_sync h r2h2 >/dev/null
sess_sync b r2e >/dev/null
send b "COMMIT;"
sess_sync b r2f >/dev/null
check "a transaction past its budget inserting a key that an insert inside its budget holds the bucket of, paused before probing the index lock, waits on the bucket, then fails with 23505" \
	"$_p|$_w|$(since a r2)|$(since b r2)|$(q "SELECT count(*) FROM ku WHERE id = 16")" "yes|waited:103|ok|23505|1"

# X1, X2: no deadlock between writers of DISJOINT keys once a transaction passes its
# budget in an index it already inserted into. The keys are picked by their buckets,
# read with ult_bucket (an insert into kprobe in a rolled-back subtransaction; the
# bucket depends on the key alone, not on the index). Before the budget existed these
# writers only waited on buckets and never deadlocked.
# X1: a (L) inserts keys 1..20 into ku2 and then spends its budget. b (T) inserts kt,
# a disjoint key whose bucket a holds, and waits on that bucket. a then inserts kl, a
# key whose bucket nobody holds, past its budget. Both must commit.
read -r KT KL <<<"$(q "WITH s AS (SELECT DISTINCT kb(g) AS b FROM generate_series(1, 20) g)
	SELECT (SELECT min(k) FROM generate_series(100000, 100400) k WHERE kb(k) IN (SELECT b FROM s)) || ' ' ||
	       (SELECT min(k) FROM generate_series(200000, 200400) k WHERE kb(k) NOT IN (SELECT b FROM s))")"
send a "\\echo <<x1>>"
send a "BEGIN; INSERT INTO ku2 SELECT g, 0 FROM generate_series(1, 20) g; $(past pada 14)"
sess_sync a x1d >/dev/null
send b "\\echo <<x1>>"
send b "INSERT INTO ku2 VALUES (${KT:-0}, -2);"
_w="$(waited b)"
send a "INSERT INTO ku2 VALUES (${KL:-0}, -1);"
sess_sync a x1i >/dev/null
send a "COMMIT;"
sess_sync a x1c >/dev/null
sess_sync b x1e >/dev/null
check "a single-key insert waiting on a bucket of a transaction that then passes its budget in that index is not deadlocked by it: both commit" \
	"$_w|$(since a x1)|$(since b x1)|$(q "SELECT count(*) FROM ku2 WHERE id IN (${KT:-0}, ${KL:-0})")" "waited:103|ok|ok|2"
# X2: a and b both insert five keys into ku3, with no bucket in common, then both
# spend their budgets, then each inserts one more key whose bucket nobody holds.
_ka="$(q "SELECT string_agg(g::text, ',') FROM generate_series(1, 5) g")"
_kb="$(q "WITH a AS (SELECT DISTINCT kb(g) AS b FROM generate_series(1, 5) g),
	          c AS (SELECT k FROM generate_series(1000, 1400) k WHERE kb(k) NOT IN (SELECT b FROM a) ORDER BY k LIMIT 5)
	     SELECT string_agg(k::text, ',') FROM c")"
read -r KA KB <<<"$(q "WITH u AS (SELECT DISTINCT kb(k) AS b FROM unnest('{$_ka,$_kb}'::int[]) k),
	                       ka AS (SELECT min(k) AS k FROM generate_series(2000, 2400) k WHERE kb(k) NOT IN (SELECT b FROM u))
	     SELECT (SELECT k FROM ka) || ' ' ||
	            (SELECT min(k) FROM generate_series(3000, 3400) k
	              WHERE kb(k) NOT IN (SELECT b FROM u) AND kb(k) <> kb((SELECT k FROM ka)))")"
send a "\\echo <<x2>>"
send b "\\echo <<x2>>"
send a "BEGIN; INSERT INTO ku3 SELECT k, -1 FROM unnest('{$_ka}'::int[]) k;"
sess_sync a x2a1 >/dev/null
send b "BEGIN; INSERT INTO ku3 SELECT k, -2 FROM unnest('{$_kb}'::int[]) k;"
sess_sync b x2b1 >/dev/null
send a "$(past pada 15)"
sess_sync a x2a2 >/dev/null
send b "$(past padb 15)"
sess_sync b x2b2 >/dev/null
# b's insert may wait for a (an index lock a holds), so a commits before b is synced
send a "INSERT INTO ku3 VALUES (${KA:-0}, -1);"
send a "\\echo <<x2a3>>"
for _i in $(seq 1 150); do
	grep -q '^<<x2a3>>$' "$W/a.out" && break
	[ "$(waited a 1)" != "waited:nothing" ] && break
done
send b "INSERT INTO ku3 VALUES (${KB:-0}, -2);"
sess_sync a x2a4 >/dev/null
send a "COMMIT;"
sess_sync a x2c >/dev/null
sess_sync b x2b3 >/dev/null
send b "COMMIT;"
sess_sync b x2c >/dev/null
check "two transactions that inserted into one index inside their budgets and then pass them there do not deadlock: both commit" \
	"$(since a x2)|$(since b x2)|$(q "SELECT count(*) FROM ku3 WHERE id > 0")" "ok|ok|12"

# X3: a, past its budget, holds ku4's index lock. b, inside its budget, inserts key 2
# and waits for that lock, without its bucket. a then inserts kx, another key in key
# 2's bucket, which b must not be holding. Once a commits, b holds key 2's bucket.
read -r KX <<<"$(q "SELECT min(k) FROM kbk WHERE b = kb(2) AND k > 2")"
send a "\\echo <<x3>>"
send a "BEGIN; $(past pada 18) INSERT INTO ku4 VALUES (1, -1);"
sess_sync a x3d >/dev/null
send b "\\echo <<x3>>"
send b "BEGIN; INSERT INTO ku4 VALUES (2, -2);"
_w="$(waited b)"
send a "INSERT INTO ku4 VALUES (${KX:-0}, -1);"
sess_sync a x3i >/dev/null
send a "COMMIT;"
sess_sync a x3c >/dev/null
sess_sync b x3e >/dev/null
send b "SELECT 'held ' || count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'
	AND objsubid = 103 AND classid = 'ku4_pkey'::regclass::oid;"
send b "COMMIT;"
sess_sync b x3f >/dev/null
check "an insert past its budget into the bucket of an inserter waiting for its index lock is not deadlocked by it, and the waiter then holds its bucket: both commit" \
	"$_w|$(since a x3)|$(since b x3)|$(sed -n 's/^held //p' "$W/b.out" | tail -1)|$(q "SELECT count(*) FROM ku4 WHERE id > 0")" \
	"waited:113|ok|ok|1|3"
# X4: a, inside its budget, inserts key 1 into ku5 and stays open. b, past its
# budget, inserts kz, another key in key 1's bucket, and waits on that bucket. a then
# inserts k2, a key in a bucket nobody holds. Both must commit.
read -r KZ K2 <<<"$(q "SELECT (SELECT min(k) FROM kbk WHERE b = kb(1) AND k > 1) || ' ' ||
	                       (SELECT min(k) FROM kbk WHERE b <> kb(1) AND k > 1)")"
send a "\\echo <<x4>>"
send a "BEGIN; INSERT INTO ku5 VALUES (1, -1);"
sess_sync a x4d >/dev/null
send b "\\echo <<x4>>"
send b "BEGIN; $(past padb 18) INSERT INTO ku5 VALUES (${KZ:-0}, -2);"
_w="$(waited b)"
send a "INSERT INTO ku5 VALUES (${K2:-0}, -1);"
sess_sync a x4i >/dev/null
send a "COMMIT;"
sess_sync a x4c >/dev/null
sess_sync b x4e >/dev/null
send b "COMMIT;"
sess_sync b x4f >/dev/null
check "an insert past its budget waiting on the bucket of a transaction that then inserts another key into that index does not deadlock it: both commit" \
	"$_w|$(since a x4)|$(since b x4)|$(q "SELECT count(*) FROM ku5 WHERE id > 0")" "waited:103|ok|ok|3"

# Z1, Z2: b (T) inserts key 2 and stays open. a (L), past its budget, inserts k1, which
# takes ku6's (ku7's) index lock, then kx, another key in key 2's bucket, and waits on
# that bucket. b then inserts k2.
# Z1: k2 is in k1's bucket. Before the budget, a held that bucket for k1, so this was
# already a deadlock there: the same as base, a false deadlock the buckets always had.
# PINNED: it ends in 40P01, one of the two aborted, and the other's two rows committed.
# Z2: k2 is in a bucket a never took. Before the budget nothing waited on a and both
# committed. With the budget a held the index lock, which covers k2's bucket too, so b
# waited for a and the two deadlocked (#2396). Now, before a waits on a bucket, it takes
# the buckets its index lock covered (k1's) as held locks and gives the index lock back,
# so b's k2 does not wait: both commit, as on heap.
zarm() { # TAG TABLE K1 KX K2 PAST_N [TRIES] -> waited:<class a waited on>|<outcome>|<rows>
	local w
	send b "\\echo <<$1>>"
	send b "BEGIN; INSERT INTO $2 VALUES (2, -2);"
	sess_sync b "$1d" >/dev/null
	send a "\\echo <<$1>>"
	send a "BEGIN; $(past pada "$6") INSERT INTO $2 VALUES (${3:-0}, -1); INSERT INTO $2 VALUES (${4:-0}, -1);"
	w="$(waited a "${7:-200}")"
	send b "INSERT INTO $2 VALUES (${5:-0}, -2);"
	sess_sync b "$1i" >/dev/null
	send b "COMMIT;"
	sess_sync b "$1c" >/dev/null
	sess_sync a "$1e" >/dev/null
	send a "COMMIT;"
	sess_sync a "$1f" >/dev/null
	local ra rb
	ra="$(since a "$1")"
	rb="$(since b "$1")"
	echo -n "$w|"
	if [ "$ra" = 40P01 ] || [ "$rb" = 40P01 ]; then echo -n 40P01; else echo -n "$ra,$rb"; fi
	echo "|$(q "SELECT count(*) FROM $2 WHERE id > 0")"
}
read -r ZK1 ZKX ZK2A ZK2B <<<"$(q "WITH k AS (SELECT min(k) AS k1 FROM kbk WHERE b <> kb(2) AND k > 2)
	SELECT k1 || ' ' || (SELECT min(k) FROM kbk WHERE b = kb(2) AND k > 2) || ' ' ||
	       (SELECT min(k) FROM kbk WHERE b = kb(k1) AND k > k1) || ' ' ||
	       (SELECT min(k) FROM kbk WHERE b <> kb(2) AND b <> kb(k1) AND k > k1) FROM k")"
_z="$(zarm z1 ku6 "$ZK1" "$ZKX" "$ZK2A" 19)"
check "pinned, same as base (a false deadlock the buckets always had): an insert past its budget waiting on a bucket deadlocks with that bucket's holder inserting a key in the bucket of the waiter's earlier key" \
	"${_z#*|}" "40P01|2"
check "an insert past its budget, holding its index lock since an earlier key and waiting on a bucket, does not deadlock with that bucket's holder inserting another key into the index: both commit, all four rows" \
	"$(zarm z2 ku7 "$ZK1" "$ZKX" "$ZK2B" 20)" "waited:103|ok,ok|4"
check "control: on heap, the same four inserts both commit, all four rows" \
	"$(zarm z2h hku7 "$ZK1" "$ZKX" "$ZK2B" 25 30)" "waited:nothing|ok,ok|4"
check "on a deferrable unique index, the same four inserts both commit, all four rows" \
	"$(zarm z2d kd2 "$ZK1" "$ZKX" "$ZK2B" 24)" "waited:103|ok,ok|4"

# F: what the index lock protected stays protected across the waits, and the index
# flips back to its lock. d holds k4's bucket, b key 2's. a, past its budget, inserts
# f1 and then fx, in key 2's bucket, in ONE statement, so f1's row is still in a's
# private buffer, where another inserter's btree check cannot see it. fx waits on b.
# c inserts f1 meanwhile: it must wait, on f1's bucket, which a took before it gave
# the index lock back. Once b commits, a inserts f3 and must hold the index lock again
# and no bucket but f1's. Then a inserts f6 and f5, in k4's bucket, in one statement:
# f5 waits on d, and e, inserting f6 meanwhile, must wait on f6's bucket too, though
# a took the index lock again after its first wait. Every key is in its own bucket.
for s in c d e; do sess_open "$s"; done
read -r F1 FX F3 F4 F6 F5 <<<"$(q "WITH a AS (SELECT kother(2, 2) AS f1, ksame(2) AS fx),
	b AS (SELECT *, kother(f1, 2, f1) AS f3 FROM a), c AS (SELECT *, kother(f3, 2, f1, f3) AS f4 FROM b),
	d AS (SELECT *, kother(f4, 2, f1, f3, f4) AS f6 FROM c)
	SELECT f1 || ' ' || fx || ' ' || f3 || ' ' || f4 || ' ' || f6 || ' ' || ksame(f4) FROM d")"
ONIDX="SELECT count(*) FILTER (WHERE objsubid = 103) || '|' ||
              count(*) FILTER (WHERE objsubid = 113 AND mode = 'ExclusiveLock')
         FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'"
for s in a b c d e; do send "$s" "\\echo <<f>>"; done
send b "BEGIN; INSERT INTO ku8 VALUES (2, -2);"
sess_sync b fb1 >/dev/null
send d "BEGIN; INSERT INTO ku8 VALUES (${F4:-0}, -4);"
sess_sync d fd1 >/dev/null
send a "BEGIN; $(past pada 21) INSERT INTO ku8 VALUES (${F1:-0}, -1), (${FX:-0}, -1);"
_fa="$(waited a)"
send c "INSERT INTO ku8 VALUES (${F1:-0}, -3);"
_fc="$(waited c)"
send b "COMMIT;"
sess_sync b fb2 >/dev/null
sess_sync a fa1 >/dev/null
send a "INSERT INTO ku8 VALUES (${F3:-0}, -1);"
send a "SELECT 'held ' || ($ONIDX AND classid = 'ku8_pkey'::regclass::oid);"
sess_sync a fa2 >/dev/null
_ff="$(sed -n "/^<<f>>\$/,\$p" "$W/a.out" | sed -n 's/^held //p' | tail -1)"
send a "INSERT INTO ku8 VALUES (${F6:-0}, -1), (${F5:-0}, -1);"
_fa2="$(waited a)"
send e "INSERT INTO ku8 VALUES (${F6:-0}, -5);"
_fe="$(waited e)"
send d "COMMIT;"
sess_sync d fd2 >/dev/null
sess_sync a fa3 >/dev/null
send a "COMMIT;"
send a "SELECT 'after ' || count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory';"
sess_sync a fa4 >/dev/null
sess_sync c fc >/dev/null
sess_sync e fe >/dev/null
check "while an insert past its budget waits on a bucket, an insert of its earlier key, still in its buffer, waits on that key's bucket, then fails with 23505" \
	"$_fa|$_fc|$(since c f)" "waited:103|waited:103|23505"
check "after that wait, the next key past the budget takes the index lock again, and the transaction holds no bucket there but its earlier key's" \
	"$_ff" "1|1"
check "a second wait in that index protects the keys inserted under the retaken index lock: an insert of one waits on its bucket, then fails with 23505" \
	"$_fa2|$_fe|$(since e f)" "waited:103|waited:103|23505"
_fafter="$(sed -n "/^<<f>>\$/,\$p" "$W/a.out" | sed -n 's/^after //p' | tail -1)"
check "and all three writers commit, each key once, and after COMMIT the waiter holds no advisory lock" \
	"$(since a f)|$(since b f)|$(since d f)|$_fafter|$(q "SELECT count(*) || ':' || count(DISTINCT id) FROM ku8 WHERE id > 0")" \
	"ok|ok|ok|0|7:7"

# S: Z2 with the wait in a savepoint. a inserts s1 (taking ku9's index lock), then in a
# savepoint sx, in key 2's bucket, and waits on b; b then inserts s2, in a third
# bucket, and must not wait. After ROLLBACK TO the savepoint, s1's bucket, which a took
# before its wait, and the index lock, taken again for sx, are both still held.
read -r S1 SX S2 <<<"$(q "SELECT kother(2, 2) || ' ' || ksame(2) || ' ' || kother(kother(2, 2), 2, kother(2, 2))")"
for s in a b; do send "$s" "\\echo <<s>>"; done
send b "BEGIN; INSERT INTO ku9 VALUES (2, -2);"
sess_sync b sb1 >/dev/null
send a "BEGIN; $(past pada 22) INSERT INTO ku9 VALUES (${S1:-0}, -1); SAVEPOINT s; INSERT INTO ku9 VALUES (${SX:-0}, -1);"
_sa="$(waited a)"
# queued behind a's wait, so if a is the one aborted it lets go of what b waits on
send b "INSERT INTO ku9 VALUES (${S2:-0}, -2);"
send b "COMMIT;"
send a "ROLLBACK TO SAVEPOINT s;"
send a "SELECT 'held ' || ($ONIDX AND classid = 'ku9_pkey'::regclass::oid);"
send a "COMMIT;"
sess_sync b sb3 >/dev/null
sess_sync a sa2 >/dev/null
_sheld="$(sed -n "/^<<s>>\$/,\$p" "$W/a.out" | sed -n 's/^held //p' | tail -1)"
check "in a savepoint, an insert past its budget waiting on a bucket does not deadlock with its holder inserting another key, and after ROLLBACK TO the earlier key's bucket and the index lock are still held" \
	"$_sa|$(since a s)|$(since b s)|$_sheld|$(q "SELECT count(*) FROM ku9 WHERE id > 0")" \
	"waited:103|ok|ok|1|1|3"

# P: after such a wait, a prepares. Its earlier key's bucket passes to the prepared
# transaction: c's insert of p1 waits on it until COMMIT PREPARED, then fails with 23505.
read -r P1 PX <<<"$(q "SELECT kother(2, 2) || ' ' || ksame(2)")"
for s in a b c; do send "$s" "\\echo <<p>>"; done
send b "BEGIN; INSERT INTO ku10 VALUES (2, -2);"
sess_sync b pb1 >/dev/null
send a "BEGIN; $(past pada 23) INSERT INTO ku10 VALUES (${P1:-0}, -1), (${PX:-0}, -1);"
_pa="$(waited a)"
send b "COMMIT;"
sess_sync b pb2 >/dev/null
send a "PREPARE TRANSACTION 'ult_p';"
sess_sync a pa1 >/dev/null
send c "SET lock_timeout = '20s'; INSERT INTO ku10 VALUES (${P1:-0}, -3);"
_pc="$(waited c)"
psql_run "COMMIT PREPARED 'ult_p';" >/dev/null 2>&1
sess_sync c pc >/dev/null
send c "RESET lock_timeout;"
check "a prepared transaction that waited past its budget keeps its earlier key's bucket: an insert of that key waits on it until COMMIT PREPARED, then fails with 23505" \
	"$_pa|$(since a p)|$_pc|$(since c p)|$(q "SELECT count(*) FROM ku10 WHERE id = ${P1:-0}")" \
	"waited:103|ok|waited:103|23505|1"

# W: taking a covered bucket must WAIT for an inserter passing through it (#2399
# review). a, past its budget, inserts wk under ku11's index lock and is then held
# mid-statement by ult_hold (2378), wk still in its private buffer. c, inside its
# budget and paused by pgcolumnar.unique_lock_hold_ms, takes wk's bucket and sits
# before its probe of the index lock. d holds wm's bucket with another key of it. Released, a inserts wm, finds
# its bucket busy and converts: it must wait on wk's bucket until c's probe fails and c
# gives it back. Had it skipped that bucket, c's probe would find the index lock free and
# c would commit a second wk.
read -r WK WH WM <<<"$(q "SELECT kother(2, 2) || ' ' || kother(kother(2, 2), 2, kother(2, 2)) || ' ' ||
	kother(kother(kother(2, 2), 2, kother(2, 2)), 2, kother(2, 2), kother(kother(2, 2), 2, kother(2, 2)))")"
WKB="$(q "SELECT kb(${WK:-0})")"
WY="$(q "SELECT ksame(${WM:-0})")"
for s in a c d; do send "$s" "\\echo <<w>>"; done
send d "BEGIN; INSERT INTO ku11 VALUES (${WY:-0}, -4);"
sess_sync d wd1 >/dev/null
send h "SELECT pg_advisory_lock(2378);"
sess_sync h wh1 >/dev/null
send a "BEGIN; $(past pada 27) INSERT INTO ku11 VALUES (${WK:-0}, -1), (${WH:-0}, ult_hold(-1)), (${WM:-0}, -1);"
_wh="$(holding a 2378)"
send c "SET pgcolumnar.unique_lock_hold_ms = 6000; INSERT INTO ku11 VALUES (${WK:-0}, -3);"
_wp="$(pausing c)"
send h "SELECT pg_advisory_unlock(2378);"
sess_sync h wh2 >/dev/null
_wk="no"
for _i in $(seq 1 100); do
	if [ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
	          WHERE a.application_name = 'ult_a' AND NOT l.granted AND l.locktype = 'advisory'
	            AND l.objsubid = 103 AND l.objid = ${WKB:-0}")" = 1 ]; then _wk=yes; break; fi
	sleep 0.05
done
# c, its probe failed, must now wait on wk's bucket, which a holds. Had a skipped
# that bucket, c's probe would pass. Its unique check would then find a's index entry
# for wk and wait on a's transaction (#2390), not on the bucket.
_wc="hung"
for _i in $(seq 1 300); do
	_wc="$(q "SELECT CASE WHEN a.state = 'idle' THEN 'done'
	                  WHEN EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND NOT l.granted
	                                 AND l.locktype = 'advisory' AND l.objsubid = 103
	                                 AND l.objid = ${WKB:-0}) THEN 'waited:103'
	                  WHEN EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND NOT l.granted
	                                 AND l.locktype = 'transactionid') THEN 'waited:xid' ELSE 'hung' END
	          FROM pg_stat_activity a WHERE a.application_name = 'ult_c'")"
	[ "$_wc" = hung ] || break
	sleep 0.05
done
send d "COMMIT;"
sess_sync d wd2 >/dev/null
sess_sync a wa1 >/dev/null
send a "COMMIT;"
sess_sync a wa2 >/dev/null
sess_sync c wc2 >/dev/null
send c "RESET pgcolumnar.unique_lock_hold_ms;"
check "premise: the inserter past its budget was held mid-statement, and the inserter inside its budget paused holding the earlier key's bucket" \
	"$_wh|$_wp" "yes|yes"
check "converting before a wait, an insert past its budget waits on a covered bucket that an inserter inside its budget holds before its probe, whose probe then fails, and that inserter waits on the bucket and fails with 23505: one row of the key" \
	"$_wk|$_wc|$(since a w)|$(since c w)|$(q "SELECT count(*) FROM ku11 WHERE id = ${WK:-0}")" "yes|waited:103|ok|23505|1"

# C1: the budget holds under concurrency. b inserts one key into each of the 64
# partitions of kci (empty, partitioned as ki), inside its budget, and stays open. a spends its budget, then inserts
# 139 keys into each partition, none in the bucket of b's key there: the buckets a would
# take there, 64 x 127 on top of its 1024, overflow the lock table. Each must succeed.
psql_run "CREATE TABLE kci (id int PRIMARY KEY, v int) PARTITION BY RANGE (id);
          DO \$\$ BEGIN FOR i IN 0..$((PARTS - 1)) LOOP
            EXECUTE format('CREATE TABLE kci_%s PARTITION OF kci FOR VALUES FROM (%s) TO (%s) USING pgcolumnar',
                           i, i * $ROWS, (i + 1) * $ROWS);
          END LOOP; END \$\$;
          INSERT INTO kci SELECT p * $ROWS + $ROWS - 1, 0 FROM generate_series(0, $((PARTS - 1))) p;" >/dev/null
send a "\\echo <<c1>>"
send b "\\echo <<c1>>"
send b "BEGIN; INSERT INTO kci SELECT p * $ROWS, -2 FROM generate_series(0, $((PARTS - 1))) p;"
sess_sync b c1b >/dev/null
send a "BEGIN; $(past pada 16) INSERT INTO kci SELECT k, -1 FROM kbk x
	WHERE k < $TOTAL AND k % $ROWS BETWEEN 1 AND 139 AND b <> kb((k / $ROWS) * $ROWS);"
sess_sync a c1a >/dev/null
_c1="$(since a c1)|$(since b c1)"
send a "ROLLBACK;"
send b "ROLLBACK;"
sess_sync a c1e >/dev/null
sess_sync b c1e >/dev/null
check "an insert past its budget into 64 primary-key partitions that another open transaction inserted into stays within the lock table" \
	"$_c1" "ok|ok"

# C2: the buckets a wait adds are bounded too. b again holds a key in each partition of
# kci. a spends its budget and inserts the same keys as C1, all of partition 0's last,
# then kw, a key in b's bucket there, and waits on b. Only partition 0's index lock is
# given back for that wait, so only the N0 buckets it covered there are taken, N0 read
# from kbk. Taking them in every partition a holds the index lock of would take each
# partition's buckets.
N0="$(q "SELECT count(DISTINCT b) FROM kbk WHERE k < $ROWS AND k % $ROWS BETWEEN 1 AND 139 AND b <> kb(0)")"
check "premise: C1's keys in partition 0 cover between 1 and 127 buckets, and partition 0 has another key in the open transaction's key's bucket" \
	"$(q "SELECT CASE WHEN ${N0:-0} BETWEEN 1 AND 127 THEN 'yes' ELSE 'no: ${N0:-0}' END || '|' ||
	             CASE WHEN EXISTS (SELECT FROM kbk WHERE k > 0 AND k < $ROWS AND b = kb(0) AND k % $ROWS NOT BETWEEN 1 AND 139)
	                  THEN 'yes' ELSE 'no' END")" "yes|yes"
KW="$(q "SELECT min(k) FROM kbk WHERE k > 0 AND k < $ROWS AND b = kb(0) AND k % $ROWS NOT BETWEEN 1 AND 139")"
send a "\\echo <<c2>>"
send b "\\echo <<c2>>"
send b "BEGIN; INSERT INTO kci SELECT p * $ROWS, -2 FROM generate_series(0, $((PARTS - 1))) p;"
sess_sync b c2b >/dev/null
send a "BEGIN; $(past pada 26) INSERT INTO kci SELECT k, -1 FROM (
	SELECT k, (k < $ROWS)::int AS o FROM kbk
	 WHERE k < $TOTAL AND k % $ROWS BETWEEN 1 AND 139 AND b <> kb((k / $ROWS) * $ROWS)
	UNION ALL SELECT ${KW:-0}, 2) s ORDER BY o, k;"
_cw="$(waited a)"
send b "COMMIT;"
sess_sync b c2c >/dev/null
send a "SELECT 'held ' || ($HELD) || '|' || (SELECT count(*) FILTER (WHERE l.classid = 'kci_0_pkey'::regclass::oid) || '|' ||
	                                         count(*) FILTER (WHERE l.classid <> 'kci_0_pkey'::regclass::oid)
	   FROM pg_locks l JOIN pg_index i ON i.indexrelid = l.classid
	  WHERE l.pid = pg_backend_pid() AND l.locktype = 'advisory' AND l.objsubid = 103
	    AND i.indrelid::regclass::text LIKE 'kci\\_%');"
send a "ROLLBACK;"
sess_sync a c2a >/dev/null
_cheld="$(sed -n "/^<<c2>>\$/,\$p" "$W/a.out" | sed -n 's/^held //p' | tail -1)"
check "an insert past its budget into 64 partitions that waits in the last one holds, beyond its 1024 buckets, only those its index lock there covered, and one index lock per partition" \
	"$_cw|$(since a c2)|$_cheld" \
	"waited:103|ok|$((1024 + ${N0:-0}))|64|0|${N0:-0}|0"

# J8: a NULL key takes no lock, past the budget or not, so a second NULL never waits.
send a "\\echo <<j8>>"
send a "BEGIN; $(past pada 10) INSERT INTO kn VALUES (NULL, -1);"
send a "SELECT 'n=' || count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory'
          AND objsubid IN (103, 113) AND classid = 'kn_id_key'::regclass::oid;"
sess_sync a j8d >/dev/null
_n="$(sed -n "/^<<j8>>\$/,\$p" "$W/a.out" | sed -n 's/^n=//p' | head -1)"
_b="$(sql "SET lock_timeout = '5s'; INSERT INTO kn VALUES (NULL, -2); SELECT 'ok';")"
send a "COMMIT;"
sess_sync a j8c >/dev/null
check "past the budget, a NULL key takes no lock on its index, and a second NULL key does not wait" \
	"$_n|$_b|$(q "SELECT count(*) FROM kn WHERE id IS NULL")" "0|ok|2"

# J9: CREATE UNIQUE INDEX CONCURRENTLY's validate scan waits out an inserter past its
# budget. The index is on (k, ult_gate(k)); the gate (2377) stops the DDL in its build
# and again in validate. Key 9001 is committed during the build, so validate must
# insert it. t, past its budget, puts 9001 in the ready index and is held mid-statement
# by ult_hold (2378), so its row is still in its private buffer and it holds the
# index lock, not a bucket. Released, validate must wait on that lock and fail with
# 23505 once t commits. Without the wait it misses t's row and the index goes valid
# over two rows with key 9001.
sess_open g
sess_open x
sess_open w
sess_open t
send g "SELECT pg_advisory_lock(2377);"
sess_sync g j9g1 >/dev/null
send x "\\echo <<j9>>"
send x "SET ult.gate = 'on'; CREATE UNIQUE INDEX CONCURRENTLY kc_u ON kc (k, (ult_gate(k)));"
_h="$(holding x 2377)"
send w "BEGIN; INSERT INTO kc VALUES (9500, 0);"
sess_sync w j9w1 >/dev/null
psql_run "INSERT INTO kc VALUES (9001, 0);" >/dev/null
send g "SELECT pg_advisory_unlock(2377);"
sess_sync g j9g2 >/dev/null
# the build is done and core waits for w; close the gate before validate reaches it
_v="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
          WHERE a.application_name = 'ult_x' AND NOT l.granted AND l.locktype = 'virtualxid'")"
for _i in $(seq 1 300); do
	[ "$_v" = 1 ] && break
	sleep 0.1
	_v="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
	          WHERE a.application_name = 'ult_x' AND NOT l.granted AND l.locktype = 'virtualxid'")"
done
send g "SELECT pg_advisory_lock(2377);"
sess_sync g j9g3 >/dev/null
send w "COMMIT;"
sess_sync w j9w2 >/dev/null
_h="$_h|$(holding x 2377)"
send w "SELECT pg_advisory_lock(2378);"
sess_sync w j9w3 >/dev/null
send t "\\echo <<j9>>"
send t "BEGIN; $(past padb 11) INSERT INTO kc VALUES (9001, 1), (9002, ult_hold(2)); COMMIT;"
_h="$_h|$(holding t 2378)"
send g "SELECT pg_advisory_unlock(2377);"
sess_sync g j9g4 >/dev/null
_w="$(waited x 100)"
send w "SELECT pg_advisory_unlock(2378);"
sess_sync w j9w4 >/dev/null
sess_sync t j9t >/dev/null
sess_sync x j9x >/dev/null
check "premise: the concurrent build stopped at the gate twice, and the inserter past its budget mid-statement" \
	"$_h|$_v" "yes|yes|yes|1"
check "CREATE UNIQUE INDEX CONCURRENTLY validating a key that an inserter past its budget holds mid-statement waits on its index lock, then fails with 23505" \
	"$_w|$(since x j9)|$(since t j9)|$(q "SELECT indisvalid FROM pg_index WHERE indexrelid = 'kc_u'::regclass")|$(q "SELECT count(*) FROM kc WHERE k = 9001")" \
	"waited:113|23505|ok|f|2"

for s in a b c d e h g x w t; do sess_close "$s"; done
check "each contested key has one row, the first inserter's" \
	"$(q "SELECT (SELECT count(*) - count(DISTINCT id) FROM ku) || '|' || (SELECT count(*) - count(DISTINCT id) FROM kd)
	             || '|' || (SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM ku WHERE id < 10)
	             || '|' || (SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM kd WHERE id < 10)")" \
	"0|0|1:-1,2:-1,3:-1,4:-1,5:-1,7:-1,8:-1,9:-1|6:-1"
check "no backend was terminated by a signal" \
	"$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)" "0"

pgc_summary
