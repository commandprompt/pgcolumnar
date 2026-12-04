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
# The second half proves the storage lock does the bucket's job. A transaction past
# the bound holds no bucket for a row it updates in a storage it locked whole, so a
# second UPDATE of that row (on a table with a primary key, the only kind that waits
# during the statement, #1421) must wait on the storage lock and then fail with
# 40001. Without that wait it reaches the winner's unique key first and fails with
# 23505, a duplicate the user never wrote. Each arm reads which lock the second
# session waited on, by class, from pg_locks.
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
check "an UPDATE of a row that a transaction past the bound updated waits on its storage lock, then fails with 40001" \
	"$_w|$(since a i1)|$(since b i1)" "waited:112|ok|40001"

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
check "an UPDATE of a row that a transaction past the bound deleted and re-inserted waits on its storage lock, then fails with 40001" \
	"$_w|$(since a i2)|$(since b i2)" "waited:112|ok|40001"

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
check "a transaction past the bound still waits on the bucket of a row another transaction updated, then fails with 40001" \
	"$_w|$(since a i3)|$(since b i3)" "waited:104|ok|40001"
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
check "after a rolled-back savepoint, an UPDATE of a row updated past the bound still waits on its storage lock, then fails with 40001" \
	"$_w|$(since a i4)|$(since b i4)" "waited:112|ok|40001"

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
check "a prepared transaction past the bound keeps its storage lock: an UPDATE of its row waits until COMMIT PREPARED, then fails with 40001" \
	"$_w|$(since a i5)|$(since b i5)" "waited:112|ok|40001"

sess_close a
sess_close b
sess_close c
check "each contested row has one version, the first writer's" \
	"$(q "SELECT (SELECT count(*) - count(DISTINCT id) FROM pk) || '|' ||
	             (SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM pk WHERE id BETWEEN 27001 AND 27005)")" \
	"0|27001:-1,27002:-3,27003:-5,27004:-7,27005:-9"
check "no backend was terminated by a signal" \
	"$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null || true)" "0"

pgc_summary
