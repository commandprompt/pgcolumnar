#!/usr/bin/env bash
#
# A unique index insert never waits on a pgcolumnar catalog lock while it holds
# the btree leaf's LWLock (#2447).
#
# _bt_check_unique calls our index fetch with the leaf page locked exclusively,
# and the fetch reads pgcolumnar.row_group and pgcolumnar.delete_vector through
# their primary keys. Every catalog read released its lock at close, so the fetch
# asked the lock manager again. A LOCK, VACUUM FULL or REINDEX of one of those
# catalogs or indexes, holding AccessExclusiveLock or queued for it, made the
# fetch sleep under the LWLock. Interrupts are held off there, so lock_timeout,
# statement_timeout and a cancel did nothing until the DDL ended, and every other
# inserter on that leaf queued behind it.
#
# Now a write locks the four relations (AccessShareLock, to transaction end) when
# it makes its write state, before its first index insert, and the validation
# scan of CREATE INDEX CONCURRENTLY does the same before it inserts. A wait
# behind the DDL happens there, as an ordinary lock wait.
#
# HOW AN ARM TELLS THE TWO APART. The inserting session W runs with
# lock_timeout = 2s. Where its wait is an ordinary lock wait, it ends with 55P03
# after two seconds. Where it waits under the leaf lock, lock_timeout is never
# serviced, and W is still waiting eight seconds later: the arm reads which lock
# W waits on and reports it, then ends the DDL so W can finish. Every wait here is
# bounded, and every session is ended by the arm that opened it.
#
# L1, L2: D holds LOCK ... ACCESS EXCLUSIVE on delete_vector, row_group; W's
#   duplicate INSERT is its transaction's first statement.
# L3: the issue's shape. W reads the table first, then D takes the lock, then W
#   inserts the duplicate.
# L4: W's transaction inserted a row first, then D asks for the lock. W holds
#   the four locks from that first write, so D waits and gives up, and W's
#   duplicate fails at once.
# Q1: a reader holds delete_vector, D's VACUUM FULL of it is queued behind the
#   reader, and W inserts. A queued AccessExclusiveLock is enough.
# R1, R2: a reader holds the index, D's REINDEX INDEX of delete_vector_pkey,
#   row_group_pkey is queued behind it, and W inserts. The index lock is a
#   separate lock from the table's.
# C1: CREATE UNIQUE INDEX CONCURRENTLY is held, by an advisory lock its index
#   expression takes, in its validation scan right before it inserts a key whose
#   old version is in the index. D then locks row_group, and the scan goes on.
# S1: W rolls a write back to a savepoint, which releases that write's locks,
#   then inserts a duplicate held in its index expression. D asks for the lock
#   meanwhile: the new write took the locks again, so D gives up and W fails at
#   once.
#
# Removal proof: in TESTS.md.
#
# Usage:  test/unique_check_catalog_lock.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is
# test/pytest/test_unique_check_catalog_lock.py, with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

CRASHES_BEFORE="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
CRASHES_BEFORE="${CRASHES_BEFORE:-0}"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
psql_run "CREATE TABLE u (k int, v text) USING pgcolumnar;
          CREATE UNIQUE INDEX u_k ON u (k);
          INSERT INTO u SELECT g, 'v' || g FROM generate_series(1, 1000) g;
          DELETE FROM u WHERE k = 1000;" >/dev/null
# C1's table and gate: the expression waits on advisory lock 41 for the row marked
# 'pause' and on 42 for the row marked 'gate', and returns k.
psql_run "CREATE FUNCTION ucl_gate(k int, v text) RETURNS int IMMUTABLE LANGUAGE plpgsql AS \$f\$
          BEGIN
            IF v = 'pause' THEN PERFORM pg_advisory_lock_shared(41); PERFORM pg_advisory_unlock_shared(41); END IF;
            IF v = 'gate' THEN PERFORM pg_advisory_lock_shared(42); PERFORM pg_advisory_unlock_shared(42); END IF;
            RETURN k;
          END \$f\$;
          CREATE TABLE uc (k int, v text) USING pgcolumnar;
          INSERT INTO uc SELECT g, CASE WHEN g = 500 THEN 'pause' ELSE 'v' END
            FROM generate_series(1, 1000) g;" >/dev/null
# S1's table: its unique index runs the gate, so a row marked 'gate' waits on
# advisory lock 42 after the write state is made and before the unique check.
psql_run "CREATE TABLE us (k int, v text) USING pgcolumnar;
          CREATE UNIQUE INDEX us_g ON us (ucl_gate(k, v));
          INSERT INTO us SELECT g, 'v' FROM generate_series(1, 10) g;" >/dev/null

# ---------------------------------------------------------------------------
# Sessions. Each is a psql reading a fifo, so the suite can send it one statement
# at a time and leave its transaction open between them. \echo markers say when
# a statement has returned; VERBOSITY sqlstate makes an error line "ERROR:  CODE".
# ---------------------------------------------------------------------------
SDIR="$PGC_WORKDIR/sessions"
mkdir -p "$SDIR"
declare -A S_FD S_PSQL S_BACKEND

s_open() {	# s_open NAME
	local n="$1" fd
	rm -f "$SDIR/$n.in" "$SDIR/$n.out"
	mkfifo "$SDIR/$n.in"
	env PATH="$PGC_BINDIR:$PATH" psql -X -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-At <"$SDIR/$n.in" >"$SDIR/$n.out" 2>&1 &
	S_PSQL[$n]=$!
	exec {fd}>"$SDIR/$n.in"
	S_FD[$n]=$fd
	s_send "$n" '\set VERBOSITY sqlstate'
	s_send "$n" "SELECT 'pid=' || pg_backend_pid();"
	s_send "$n" '\echo @@open'
	s_wait "$n" open 20 || true
	S_BACKEND[$n]="$(sed -n 's/^pid=//p' "$SDIR/$n.out" | head -1)"
}

s_send() {	# s_send NAME TEXT
	printf '%s\n' "$2" >&"${S_FD[$1]}"
}

s_wait() {	# s_wait NAME TAG SECONDS -> 0 once the session has echoed @@TAG
	local i
	for i in $(seq 1 $(($3 * 10))); do
		grep -qx "@@$2" "$SDIR/$1.out" && return 0
		sleep 0.1
	done
	return 1
}

s_step() {	# s_step NAME TAG SQL: send SQL between two markers; do not wait
	s_send "$1" "\\echo @@$2-start"
	s_send "$1" "$3"
	s_send "$1" "\\echo @@$2"
}

s_result() {	# s_result NAME TAG -> the step's first SQLSTATE, else its last output line
	local body
	body="$(sed -n "/^@@$2-start\$/,/^@@$2\$/p" "$SDIR/$1.out" | grep -v '^@@')"
	if grep -q '^ERROR:  ' <<<"$body"; then
		grep -m1 '^ERROR:  ' <<<"$body" | sed 's/^ERROR:  //'
	else
		tail -1 <<<"$body"
	fi
}

s_close() {	# s_close NAME: end the session, its backend too, within 20 seconds
	local n="$1" i
	s_send "$n" '\q' 2>/dev/null
	exec {S_FD[$n]}>&-
	for i in $(seq 1 100); do
		kill -0 "${S_PSQL[$n]}" 2>/dev/null || break
		sleep 0.2
	done
	if kill -0 "${S_PSQL[$n]}" 2>/dev/null; then
		q "SELECT pg_terminate_backend(${S_BACKEND[$n]:-0})" >/dev/null
		kill "${S_PSQL[$n]}" 2>/dev/null
	fi
	wait "${S_PSQL[$n]}" 2>/dev/null
}

# waits_on PID -> the relations (or lock types) PID waits for, with the mode
waits_on() {
	q "SELECT coalesce(string_agg(coalesce(relation::regclass::text, locktype) || ' ' || mode, ', '), 'no lock')
	     FROM pg_locks WHERE pid = ${1:-0} AND NOT granted"
}

# until_waiting PID REL SECONDS -> granted|queued: whether PID waits for a lock on REL
until_waiting() {
	local i
	for i in $(seq 1 $(($3 * 10))); do
		if [ "$(q "SELECT count(*) FROM pg_locks WHERE pid = ${1:-0} AND NOT granted
		             AND relation = '$2'::regclass")" = 1 ]; then
			echo queued
			return
		fi
		sleep 0.1
	done
	echo "not queued (waits on: $(waits_on "$1"))"
}

# w_verdict TAG: W's step TAG ended by itself within 8 seconds -> its SQLSTATE;
# else W is still waiting with lock_timeout = 2s unserviced -> what it waits on
w_verdict() {
	if s_wait W "$1" 8; then
		s_result W "$1"
	else
		echo "stuck past lock_timeout, waiting on: $(waits_on "${S_BACKEND[W]}")"
	fi
}

INSERT_DUP="INSERT INTO u VALUES (5, 'dup');"

# ---------------------------------------------------------------------------
# L1, L2, L3: D holds the catalog lock, W inserts a duplicate key.
# ---------------------------------------------------------------------------
lock_arm() {	# lock_arm CATALOG FIRST: what W's transaction did first (none|read|write)
	local cat="$1" first="$2" got w
	s_open W
	s_send W "SET lock_timeout = '2s';"
	case "$first" in
		read) s_step W first "BEGIN; SELECT count(*) FROM u;" ;;
		write) s_step W first "BEGIN; INSERT INTO u VALUES (2001, 'w');" ;;
	esac
	[ "$first" = none ] || s_wait W first 20 || true
	s_open D
	s_step D lock "BEGIN; SET lock_timeout = '3s'; LOCK pgcolumnar.$cat IN ACCESS EXCLUSIVE MODE; SELECT 'granted';"
	s_wait D lock 15 || true
	got="$(s_result D lock)"
	s_step W ins "$INSERT_DUP"
	w="$(w_verdict ins)"
	s_send D "ROLLBACK;"
	s_wait W ins 30 || true
	[ "$first" = none ] || s_send W "ROLLBACK;"
	s_close W
	s_close D
	ARM_LOCK="$got"
	ARM_W="$w"
}

lock_arm delete_vector none
check "L1 premise: D holds ACCESS EXCLUSIVE on pgcolumnar.delete_vector" "$ARM_LOCK" "granted"
check "L1: a duplicate INSERT, its transaction's first statement, behind D's lock on pgcolumnar.delete_vector, is ended by lock_timeout (55P03)" \
	"$ARM_W" "55P03"

lock_arm row_group none
check "L2 premise: D holds ACCESS EXCLUSIVE on pgcolumnar.row_group" "$ARM_LOCK" "granted"
check "L2: a duplicate INSERT, its transaction's first statement, behind D's lock on pgcolumnar.row_group, is ended by lock_timeout (55P03)" \
	"$ARM_W" "55P03"

lock_arm delete_vector read
check "L3 premise: after W read the table, D holds ACCESS EXCLUSIVE on pgcolumnar.delete_vector" "$ARM_LOCK" "granted"
check "L3: a duplicate INSERT after its transaction read the table, behind D's lock on pgcolumnar.delete_vector, is ended by lock_timeout (55P03)" \
	"$ARM_W" "55P03"

# L4: W's transaction wrote the table first, so it holds the locks its write took.
# D's LOCK must wait for them and give up, and W's duplicate fails at once: the
# locks are held to the fetch, not only taken and let go at the write's start.
lock_arm delete_vector write
check "L4: after W's transaction wrote the table, D's LOCK of pgcolumnar.delete_vector is ended by lock_timeout (55P03)" \
	"$ARM_LOCK" "55P03"
check "L4: W's duplicate INSERT then fails at once (23505)" "$ARM_W" "23505"

# ---------------------------------------------------------------------------
# Q1, R1, R2: a reader holds the catalog; D's DDL is queued behind it.
# ---------------------------------------------------------------------------
queued_arm() {	# queued_arm CATALOG WAITREL DDL
	local cat="$1" rel="$2" ddl="$3" queued w done
	s_open R
	s_step R read "BEGIN; SELECT count(*) FROM pgcolumnar.$cat;"
	s_wait R read 20 || true
	s_open D
	s_send D "SET lock_timeout = '60s';"
	s_step D ddl "$ddl"
	queued="$(until_waiting "${S_BACKEND[D]}" "$rel" 15)"
	s_open W
	s_send W "SET lock_timeout = '2s';"
	s_step W ins "$INSERT_DUP"
	w="$(w_verdict ins)"
	s_send R "ROLLBACK;"
	if s_wait D ddl 60; then done="$(s_result D ddl)"; else done="not done after 60s (waits on: $(waits_on "${S_BACKEND[D]}"))"; fi
	s_wait W ins 30 || true
	s_close W
	s_close D
	s_close R
	ARM_QUEUED="$queued"
	ARM_W="$w"
	ARM_DONE="$done"
}

queued_arm delete_vector pgcolumnar.delete_vector "VACUUM FULL pgcolumnar.delete_vector;"
check "Q1 premise: VACUUM FULL of pgcolumnar.delete_vector is queued behind a reader" "$ARM_QUEUED" "queued"
check "Q1: a duplicate INSERT while VACUUM FULL of pgcolumnar.delete_vector is queued is ended by lock_timeout (55P03)" \
	"$ARM_W" "55P03"
check "Q1: VACUUM FULL of pgcolumnar.delete_vector completes once the reader ends" "$ARM_DONE" "VACUUM"

queued_arm delete_vector pgcolumnar.delete_vector_pkey "REINDEX INDEX pgcolumnar.delete_vector_pkey;"
check "R1 premise: REINDEX of pgcolumnar.delete_vector_pkey is queued behind a reader" "$ARM_QUEUED" "queued"
check "R1: a duplicate INSERT while REINDEX of pgcolumnar.delete_vector_pkey is queued is ended by lock_timeout (55P03)" \
	"$ARM_W" "55P03"
check "R1: REINDEX of pgcolumnar.delete_vector_pkey completes once the reader ends" "$ARM_DONE" "REINDEX"

queued_arm row_group pgcolumnar.row_group_pkey "REINDEX INDEX pgcolumnar.row_group_pkey;"
check "R2 premise: REINDEX of pgcolumnar.row_group_pkey is queued behind a reader" "$ARM_QUEUED" "queued"
check "R2: a duplicate INSERT while REINDEX of pgcolumnar.row_group_pkey is queued is ended by lock_timeout (55P03)" \
	"$ARM_W" "55P03"
check "R2: REINDEX of pgcolumnar.row_group_pkey completes once the reader ends" "$ARM_DONE" "REINDEX"

# ---------------------------------------------------------------------------
# C1: CREATE UNIQUE INDEX CONCURRENTLY's validation scan.
# ---------------------------------------------------------------------------
# advisory_wait PID OBJID SECONDS -> yes once PID waits on advisory lock OBJID
advisory_wait() {
	local i
	for i in $(seq 1 $(($3 * 10))); do
		[ "$(q "SELECT count(*) FROM pg_locks WHERE pid = ${1:-0} AND locktype = 'advisory'
		          AND NOT granted AND objid = $2")" = 1 ] && { echo yes; return; }
		sleep 0.1
	done
	echo "no (waits on: $(waits_on "$1"))"
}

s_open T
s_step T hold "SELECT pg_advisory_lock(41), pg_advisory_lock(42);"
s_wait T hold 20 || true
s_open C
s_step C cic "CREATE UNIQUE INDEX CONCURRENTLY uc_g ON uc (ucl_gate(k, v));"
c_build="$(advisory_wait "${S_BACKEND[C]}" 41 30)"
# the moved key: an UPDATE gives k = 7 a new row the build did not see, and the
# validation scan inserts it next to the old version's entry
psql_run "UPDATE uc SET v = 'gate' WHERE k = 7;" >/dev/null
s_step T rel41 "SELECT pg_advisory_unlock(41);"
c_gate="$(advisory_wait "${S_BACKEND[C]}" 42 30)"
c_phase="$(q "SELECT phase FROM pg_stat_progress_create_index WHERE pid = ${S_BACKEND[C]:-0}")"
check "C1 premise: CREATE UNIQUE INDEX CONCURRENTLY is held in its validation scan, before it inserts the moved key" \
	"$c_build|$c_gate|$c_phase" "yes|yes|index validation: scanning table"

s_open D
s_step D lock "BEGIN; SET lock_timeout = '20s'; LOCK pgcolumnar.row_group IN ACCESS EXCLUSIVE MODE; SELECT 'granted';"
sleep 1
s_step T rel42 "SELECT pg_advisory_unlock(42);"
c_scan=""
for _i in $(seq 1 60); do
	c_phase="$(q "SELECT phase FROM pg_stat_progress_create_index WHERE pid = ${S_BACKEND[C]:-0}")"
	if [ "$c_phase" != "index validation: scanning table" ]; then
		c_scan="past the validation scan"
		break
	fi
	sleep 0.1
done
[ -n "$c_scan" ] || c_scan="stuck in the validation scan, waiting on: $(waits_on "${S_BACKEND[C]}")"
check "C1: the validation scan's unique check does not wait on pgcolumnar.row_group, which D locks" \
	"$c_scan" "past the validation scan"
s_wait D lock 30 || true
s_send D "ROLLBACK;"
s_wait C cic 60 || true
check "C1: CREATE UNIQUE INDEX CONCURRENTLY completes, and the index is valid" \
	"$(s_result C cic)|$(q "SELECT indisvalid FROM pg_index WHERE indexrelid = 'uc_g'::regclass")" "CREATE INDEX|t"
s_close C
s_close D
s_close T

# ---------------------------------------------------------------------------
# S1: a write after a rolled-back savepoint. ROLLBACK TO releases the locks the
# savepoint's write took, so the next write must take them again (#2447 review).
# W's duplicate is held in its index expression, after its write state and before
# its unique check; D then asks for the lock, and W is released.
# ---------------------------------------------------------------------------
s_open T
s_step T hold "SELECT pg_advisory_lock(42);"
s_wait T hold 20 || true
s_open W
s_send W "SET lock_timeout = '30s';"
s_step W sp "BEGIN; SAVEPOINT s; INSERT INTO us VALUES (100, 'v'); ROLLBACK TO s;"
s_wait W sp 20 || true
s_step W ins "INSERT INTO us VALUES (5, 'gate');"
s1_held="$(advisory_wait "${S_BACKEND[W]}" 42 30)"
check "S1 premise: W's INSERT after ROLLBACK TO SAVEPOINT is held in its index expression, past its write state" \
	"$s1_held" "yes"
s_open D
s_step D lock "BEGIN; SET lock_timeout = '3s'; LOCK pgcolumnar.delete_vector IN ACCESS EXCLUSIVE MODE; SELECT 'granted';"
s_wait D lock 15 || true
check "S1: after a write rolled back to a savepoint, D's LOCK of pgcolumnar.delete_vector is ended by lock_timeout (55P03)" \
	"$(s_result D lock)" "55P03"
s_step T rel "SELECT pg_advisory_unlock(42);"
check "S1: W's duplicate INSERT, once released, fails at once (23505)" "$(w_verdict ins)" "23505"
s_send D "ROLLBACK;"
s_wait W ins 30 || true
s_send W "ROLLBACK;"
s_close W
s_close D
s_close T

check "no backend died in this suite" \
	"$(( $(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null) - CRASHES_BEFORE ))" "0"

pgc_summary
