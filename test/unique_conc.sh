#!/usr/bin/env bash
#
# pgColumnar concurrent unique-key insert test (tracking issue #5).
#
# A columnar row's DATA is invisible to other backends until its stripe is
# flushed at statement end, but its btree index entry (with the eagerly reserved
# synthetic TID) is written immediately. So while transaction T1's inserting
# statement is still in flight (row buffered, not flushed), a second transaction
# T2 inserting the SAME key finds T1's index entry but cannot resolve the row:
# pgcolumnar_index_fetch_tuple returns false for a row still in T1's private write
# buffer. The btree dirty-snapshot uniqueness check then treats the entry as dead
# and T2 inserts a duplicate -- two live rows with the same unique key.
#
# The fix serializes inserters of the same unique key with a transaction-scoped
# advisory lock taken inside the table AM insert path (columnar_unique.c), before
# the executor's btree uniqueness check runs. The second inserter blocks until
# the first commits (and has therefore flushed its row), at which point the
# ordinary btree check sees the committed duplicate and raises unique_violation.
#
# Making the race deterministic
# ------------------------------
# The bug only manifests while T1's row is UNFLUSHED. A completed INSERT
# statement flushes at executor-end, so a plain "T1 inserts, then T2 inserts"
# would let T2 see T1's flushed-but-uncommitted stripe via the dirty snapshot and
# block on T1's xid even without the fix. To hold T1 mid-statement -- key row
# buffered and indexed, but statement not yet ended, so not yet flushed -- T1
# runs a two-row INSERT whose SECOND row calls a function that blocks on an
# advisory lock held by a separate "holder" session. The first row (the real
# key) is inserted and indexed; the second row's evaluation blocks. While T1
# hangs there:
#   * lock DISABLED (pgcolumnar.enable_unique_insert_lock=off in T2): T2 does NOT
#     block, inserts a duplicate -> final count 2. This reproduces the bug.
#   * lock ENABLED (default): T2 blocks on the key lock T1 holds -> after T1
#     commits, T2 gets a unique_violation -> final count 1. This is the fix.
# The barrier that makes it deterministic is a poll on pg_stat_activity for a
# real heavyweight-lock wait, never a sleep.
#
# Scenarios: same-key (fails-before/passes-after via the GUC), opclass-equal-but-
# byte-different keys (numeric 1.0 vs 1.00, and citext case when available) to
# prove opclass-safe hashing, different keys not blocking (preserved
# concurrency), multi-column unique index, partial unique index (inside and
# outside the predicate), NULLS DISTINCT (no false conflict) and NULLS NOT
# DISTINCT (PG15+), a same-statement duplicate, an aborted first inserter, and
# (#2063) exclusion constraints (gist && and btree =, plain and DEFERRABLE)
# and a DEFERRABLE unique constraint. (#2192) The lock's scope from the other
# side: a NULL range on an exclusion constraint, a different key on a DEFERRABLE
# unique constraint, a row outside a partial exclusion constraint's predicate,
# and a non-unique index must not wait.
#
# Written fresh for pgColumnar; it reuses no upstream test file or expected
# output. Derived from the format/interface spec, the issue #5 design analysis,
# and the public PostgreSQL API.
#
# Usage:
#   test/unique_conc.sh [PG_CONFIG]
#
# PG_CONFIG defaults to /usr/local/pg17/bin/pg_config. Run as a user that may
# "runuser -u postgres" (e.g. root) when the current user is not postgres.


# Own harness rather than lib.sh; portlib carries the port band.
# lib.sh for the check vocabulary (#965). It sources portlib.sh itself
# (lib.sh:110), so this is a superset of what was here, and its top level is
# assignments and function definitions only, so sourcing it starts nothing.
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

# A TIMEOUT IS A CHECK RESULT (#965). These paths printed `FAIL  timeout waiting
# for ...`, set the suite-local `fail` and returned -- touching neither PGC_CHECKS
# nor the record stream. A failing run then reconciled as `N passed + 0 failed =
# N`: an aggregate that BALANCES while asserting zero failures on a run that
# failed. That is worse than invisibility, because a missing number can be noticed
# and a balancing one cannot. Induced and measured rather than argued.
#
# THE NAME IS FIXED PER WAIT KIND, with the session and sentinel in pgc_fail's
# DETAIL. The ledger is keyed on (suite, part, name), so interpolating
# "$name/$label" into the name would mint rows nobody can enumerate and therefore
# nobody can seed.
#
# NO GREEN RUN EXECUTES THIS. It records only on the timeout path, so a passing
# suite emits nothing here and the record stream is unchanged.
#
# lib.sh's pgc_fail, not a direct pgc_record (#1341): the pytest twin's grading
# reads names through lib.sh's recorders, and a suite that records on its own is
# one the twin check cannot read.
wait_timeout() {	# wait_timeout FIXED-NAME DETAIL
	pgc_fail "$1" "timed out waiting for $2"
}


set -uo pipefail

PG_CONFIG="${1:-/usr/local/pg17/bin/pg_config}"
BINDIR="$("$PG_CONFIG" --bindir)"

# EVERY RECORD THIS SUITE EMITS CARRIED `major=unknown` (#965). `pgc_record` reads
# `${PGC_MAJOR:-unknown}`, and PGC_MAJOR is set by `pgc_setup` -- which this suite
# does not call, because it carries its own harness. So all of its rows named a
# major that is not a major, and a ledger keyed on (suite, part, name, majors)
# cannot seed them: the row would claim to hold on "unknown" and match no run.
# Measured before the fix, on a green run: 7 of 7 records said `unknown`.
PGC_MAJOR="$(pgc_major_of "$PG_CONFIG")"

SRCDIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PG_MAJOR="$("$PG_CONFIG" --version | sed -E 's/^[^0-9]*([0-9]+).*/\1/')"

WORKDIR="$(mktemp -d /tmp/pgcolumnar-uconc.XXXXXX)"
PGDATA="$WORKDIR/data"
LOGFILE="$WORKDIR/server.log"

port_is_free() {
	if command -v ss >/dev/null 2>&1; then
		# grep -c on a captured value, not a pipe into grep -q. A spurious
		# EPIPE here answers "nothing is listening" for a port that IS taken,
		# and the suite then starts a cluster on an occupied port.
		_pif="$(ss -Htln "sport = :$1" 2>/dev/null || true)"
		[ "$(grep -c ":$1" <<<"$_pif" || true)" -eq 0 ]
	else
		! (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null
	fi
}
# This cluster listens on a unix socket only (listen_addresses='' below), so the
# number never binds a TCP port and the ephemeral race cannot reach it. Drawn from
# portlib's band regardless: a port picker that is safe by accident, in a file
# that says nothing about why, is one edit away from being unsafe.
pick_port() {
	local p i
	for i in $(seq 1 100); do
		p=$(( PGC_PORT_LO + RANDOM % (PGC_PORT_HI - PGC_PORT_LO) ))
		if port_is_free "$p"; then echo "$p"; return 0; fi
	done
	echo $(( PGC_PORT_LO + RANDOM % (PGC_PORT_HI - PGC_PORT_LO) ))
}
PORT="${PGC_PORT:-$(pick_port)}"

echo "== pgColumnar concurrent unique-key insert test (issue #5) =="
echo "PG_CONFIG=$PG_CONFIG (major $PG_MAJOR)"
echo "workdir=$WORKDIR"
echo "port=$PORT (private unix socket in workdir; TCP disabled)"

# The matrix runner installs the extension once per version and sets
# PGC_SKIP_BUILD; skip the redundant per-suite build+install then, which also
# avoids racing a concurrent suite's install into the same lib dir.
if [ -z "${PGC_SKIP_BUILD:-}" ]; then
	# THE HARNESS BUILDER, NOT A HAND-ROLLED make (#1220). Three guarantees come
	# with it and none of them were here: it asks the OBJECTS which major built
	# them (#1219), it keeps the build stamp (#536), and it refuses to run when
	# the build or the install failed instead of reporting checks against the
	# previously installed .so -- which the two discarded exit statuses below it
	# used to do silently.
	pgc_build_and_install "$SRCDIR" "$PG_CONFIG" "$PGC_MAJOR" || exit 1
fi

if [ "$(id -u)" = "0" ]; then
	RUNPG=(runuser -u postgres --)
	chown -R postgres "$WORKDIR"
else
	RUNPG=(env)
fi
run_pg() { "${RUNPG[@]}" env PATH="$BINDIR:$PATH" bash -lc "$1"; }

SESS_PIDS=()
cleanup() {
	for p in "${SESS_PIDS[@]:-}"; do kill "$p" >/dev/null 2>&1 || true; done
	run_pg "pg_ctl -D '$PGDATA' stop -m immediate -w" >/dev/null 2>&1 || true
	if [ -f "$PGDATA/postmaster.pid" ]; then
		pmpid="$(head -n1 "$PGDATA/postmaster.pid" 2>/dev/null)"
		if [ -n "${pmpid:-}" ] && [ "$pmpid" -gt 1 ] 2>/dev/null; then
			kill -9 "$pmpid" >/dev/null 2>&1 || true
		fi
	fi
	if command -v pkill >/dev/null 2>&1; then
		pkill -9 -f "$WORKDIR" >/dev/null 2>&1 || true
	fi
	rm -rf "$WORKDIR"
}
trap cleanup EXIT

echo "-- initdb"
run_pg "initdb -D '$PGDATA' -A trust" >/dev/null 2>&1
run_pg "echo \"port=$PORT\" >> '$PGDATA/postgresql.conf'"
run_pg "echo \"shared_preload_libraries='pgcolumnar'\" >> '$PGDATA/postgresql.conf'"
run_pg "echo \"listen_addresses=''\" >> '$PGDATA/postgresql.conf'"
run_pg "echo \"unix_socket_directories='$WORKDIR'\" >> '$PGDATA/postgresql.conf'"
# Cap any real hang so a bug cannot masquerade as a pass by blocking forever.
run_pg "echo \"lock_timeout=60000\" >> '$PGDATA/postgresql.conf'"
# The bucket count is part of the advisory lock tag, so it is fixed at server
# start rather than set per session: two backends that disagreed would hash the
# same key to different buckets and not serialize at all. A large prime keeps
# unrelated keys out of the same bucket, so a serialization this suite observes
# is the real guarantee and not two keys colliding into one lock.
run_pg "echo \"pgcolumnar.unique_lock_buckets=100003\" >> '$PGDATA/postgresql.conf'"
echo "-- start"
run_pg "pg_ctl -D '$PGDATA' -l '$LOGFILE' start -w" >/dev/null
run_pg "createdb -h '$WORKDIR' -p $PORT uconc"

PSQL="psql -h '$WORKDIR' -p $PORT -d uconc -qAtX -v ON_ERROR_STOP=1"
SPSQL="psql -h '$WORKDIR' -p $PORT -d uconc -qAtX"
ctl_q() { run_pg "$PSQL -c \"$1\""; }
# Same, but keeps going on error and captures the message, for checks whose
# subject is the error itself.
ctl_qe() { run_pg "$SPSQL -c \"$1\" 2>&1"; }

# lib.sh's `check` records every result (#965), and since #1341 this suite uses
# it rather than a local wrapper around pgc_record. The local one printed the
# measured value on a PASS too. lib.sh's prints it on a FAIL, which is when it is
# read, and the twin check can read the names, which it could not before.
# pgc_summary at the end prints the accounting line the matrix reconciles.

# --- persistent interactive sessions over FIFOs (as in test/concurrency.sh) ---
start_session() {  # name
	local name="$1"
	local infile="$WORKDIR/$name.in"
	local outfile="$WORKDIR/$name.out"
	run_pg "mkfifo '$infile'; touch '$outfile'"
	run_pg "$SPSQL >'$outfile' 2>&1 <'$infile'" &
	SESS_PIDS+=("$!")
	exec {fd}<>"$infile"
	eval "FD_$name=$fd"
}
send() {  # name sql...
	local name="$1"; shift
	local fd; eval "fd=\$FD_$name"
	printf '%s\n' "$*" >&"$fd"
}
send_wait() {  # name label sql...
	local name="$1" label="$2"; shift 2
	local fd outfile="$WORKDIR/$name.out" i=0
	eval "fd=\$FD_$name"
	printf '%s\n' "$*" >&"$fd"
	printf '\\echo <<%s>>\n' "$label" >&"$fd"
	while ! grep -q "<<$label>>" "$outfile" 2>/dev/null; do
		sleep 0.05; i=$((i + 1))
		if [ "$i" -ge 1200 ]; then
			wait_timeout "a bounded wait for a command's sentinel completed" "$name/$label"; return 1
		fi
	done
	return 0
}
wait_sentinel() {  # name label
	local name="$1" label="$2" outfile i=0
	outfile="$WORKDIR/$name.out"
	while ! grep -q "<<$label>>" "$outfile" 2>/dev/null; do
		sleep 0.05; i=$((i + 1))
		if [ "$i" -ge 1200 ]; then
			wait_timeout "a bounded wait for a standalone sentinel completed" "$name/$label"; return 1
		fi
	done
	return 0
}
# wait_blocked APP [asserted]: with "asserted", the caller's next check counts the
# waiter itself, so a wait that runs out is that check's failure and is not
# recorded twice (#1341: a mutant that took no key lock recorded a second, fixed-
# name failure per arm, which no green run emits and so no ledger row can hold).
# It also gives up after 10s, as a waiter that is going to block does so at once.
wait_blocked() {
	local app="$1" i=0 n limit=1200
	[ "${2:-}" = asserted ] && limit=200
	while :; do
		n="$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='$app' AND wait_event_type='Lock';")"
		[ "$n" = "1" ] && return 0
		sleep 0.05; i=$((i + 1))
		if [ "$i" -ge "$limit" ]; then
			[ "${2:-}" = asserted ] && return 1
			wait_timeout "a bounded wait for a session to block completed" "$app"; return 1
		fi
	done
}
wait_idle_intx() {  # application_name
	local app="$1" i=0 st
	while :; do
		st="$(ctl_q "SELECT state FROM pg_stat_activity WHERE application_name='$app';")"
		[ "$st" = "idle in transaction" ] && return 0
		sleep 0.05; i=$((i + 1))
		if [ "$i" -ge 1200 ]; then
			wait_timeout "a bounded wait for a session to reach idle-in-transaction completed" "$app"; return 1
		fi
	done
}
# does session $1's cumulative output contain the substring $2?
out_has() { grep -qF -- "$2" "$WORKDIR/$1.out" 2>/dev/null; }
# returned SESSION LABEL -> "returned" when the session's INSERT came back inside a
# live transaction, which the SELECT of LABEL after it shows, else "refused". The
# no-wait arms give T2 a 5s lock_timeout, so an INSERT that waits is refused well
# inside the 60s bounded wait. Without it, the server's 60s lock_timeout and the
# wait ran out together, T2 was no longer waiting when the count was read, and
# these arms could not fail (#1341, measured with a mutant that hashes only a key's
# first column: 33/33).
returned() {
	out_has "$1" "$2" && echo returned || echo refused
}
# violated SESSION INDEX -> yes when the session's output holds a 23505 naming the
# index. Its psql runs with VERBOSITY verbose, so the SQLSTATE is printed: the
# index name alone would also match another error that named it (#1341).
violated() {
	out_has "$1" "ERROR:  23505: duplicate key value violates unique constraint \"$2\"" && echo yes || echo no
}

# t2_no_wait TAG SQL: with T1 already paused, T2 runs SQL under a 5s lock_timeout
# and commits. Sets T2_SEEN to "<sessions waiting once T2's INSERT returned>|returned",
# or "...|refused" when the INSERT waited and was refused (#2192). It sets a variable
# rather than printing, because a bounded wait that runs out records its failure, and
# a $(...) subshell would lose that record.
t2_no_wait() {
	local tag="$1" sql="$2"
	send_wait s2 "${tag}_beg" "BEGIN;"
	send s2 "SET LOCAL lock_timeout = '5s';"
	send_wait s2 "${tag}_ins" "$sql"
	send_wait s2 "${tag}_ok" "SELECT 'returned_${tag}';"
	[ "$(returned s2 "returned_${tag}")" = returned ] && wait_idle_intx cc_s2
	T2_SEEN="$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")|$(returned s2 "returned_${tag}")"
	send_wait s2 "${tag}_com" "COMMIT;"
}

ctl_q "CREATE EXTENSION pgcolumnar;" >/dev/null
# A row whose second value blocks on a holder-session advisory lock, holding T1
# mid-INSERT (its first, real-key row already buffered and indexed but the
# statement not yet ended, hence not yet flushed). plpgsql so it is never
# inlined or constant-folded; anyelement so one function serves every key type.
# The body is single-quoted rather than dollar-quoted on purpose: this command
# passes through two bash layers (ctl_q -> run_pg -> bash -lc), and a $$ tag
# would be expanded to a PID by the inner shell. The body contains no single
# quotes, so single-quoting is safe.
ctl_q "CREATE FUNCTION cq_block(k bigint, v anyelement) RETURNS anyelement LANGUAGE plpgsql VOLATILE AS 'BEGIN PERFORM pg_advisory_xact_lock(k); RETURN v; END;';" >/dev/null

# Fail fast if the helper is not usable (e.g. a quoting regression), rather than
# letting every lock-wait barrier time out.
if [ "$(ctl_q "SELECT cq_block(1::bigint, 42);")" != "42" ]; then
	echo "FATAL: cq_block helper is not callable"
	exit 1
fi

CITEXT=0
if run_pg "$SPSQL -c \"CREATE EXTENSION IF NOT EXISTS citext;\"" >/dev/null 2>&1; then
	CITEXT=1
fi

start_session s1
start_session s2
start_session sh   # holder of the mid-statement pause lock
send s1 "SET application_name='cc_s1';"
send s2 "SET application_name='cc_s2';"
send s2 "\\set VERBOSITY verbose"
# This suite's cluster is started with the large prime above. Pin both halves of
# what that buys: a session cannot change the count out from under the advisory
# lock tag, and the cluster really is running the count the suite needs.
# The output is captured before it is matched: piping ctl_qe straight into
# grep -q makes grep exit on the first match, the psql upstream take SIGPIPE,
# and the pipeline report failure under `set -o pipefail` even though the
# message was there, which turns this into a check that can never pass.
bucket_set_err="$(ctl_qe 'SET pgcolumnar.unique_lock_buckets = 1;')"
check "the bucket count cannot be changed per session" \
	"$(grep -qE 'ERROR:.*cannot be changed' <<<"$bucket_set_err" && echo OK || echo "NO ERROR")" "OK"
check "the cluster runs the bucket count the suite needs" \
	"$(ctl_q 'SHOW pgcolumnar.unique_lock_buckets;')" "100003"

HKEY=1000   # holder advisory-lock key, unique per pause

# pause_s1 <insert-sql-using-cq_block(HKEY,...)>
# Leaves T1 blocked mid-INSERT with its real-key row buffered+indexed, unflushed.
pause_s1() {
	send_wait sh "lk_$HKEY" "SELECT pg_advisory_lock($HKEY);"
	send_wait s1 "bg_$HKEY" "BEGIN;"
	send s1 "$1"
	send s1 "\\echo <<s1done_$HKEY>>"
	wait_blocked cc_s1
}
# release the pause and let T1's INSERT finish (flush at executor-end)
release_s1() {
	send_wait sh "ul_$HKEY" "SELECT pg_advisory_unlock($HKEY);"
	wait_sentinel s1 "s1done_$HKEY"
}

# ===========================================================================
# Scenario 1: same key. Fails-before (lock disabled) and passes-after (default).
# ===========================================================================
ctl_q "CREATE TABLE s_int (k int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_int_uidx ON s_int (k);" >/dev/null

# --- 1a: lock DISABLED reproduces the bug (T2 does not block; duplicate) ------
HKEY=1001
pause_s1 "INSERT INTO s_int SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 1 END FROM generate_series(1,2) g;"
send_wait s2 "s2off_beg" "BEGIN;"
send s2 "SET LOCAL pgcolumnar.enable_unique_insert_lock = off;"
send s2 "SET LOCAL lock_timeout = '5s';"
# T1 holds key 1 unflushed. With the lock off, T2 must NOT block; it inserts a
# duplicate and commits. (With the fix on, it would block here instead.)
send_wait s2 "s2off_ins" "INSERT INTO s_int VALUES (1);"
send_wait s2 "s2off_com" "COMMIT;"
release_s1
send_wait s1 "s1_com_1a" "COMMIT;"
check "1a pre-fix: lock disabled lets both same-key inserts commit (bug)" \
	"$(ctl_q "SELECT count(*) FROM s_int WHERE k = 1;")" "2"

# --- 1b: lock ENABLED (default) serializes and raises unique_violation --------
ctl_q "TRUNCATE s_int;" >/dev/null
HKEY=1002
pause_s1 "INSERT INTO s_int SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 1 END FROM generate_series(1,2) g;"
send_wait s2 "s2on_beg" "BEGIN;"
send s2 "INSERT INTO s_int VALUES (1);"
send s2 "\\echo <<s2on_ins>>"
wait_blocked cc_s2 asserted
check "1b post-fix: same-key second inserter blocks" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
release_s1
send_wait s1 "s1_com_1b" "COMMIT;"   # releases the key lock; T2 unblocks
wait_sentinel s2 s2on_ins             # T2's INSERT completed (with an error)
check "1b post-fix: blocked inserter got a unique_violation" \
	"$(violated s2 s_int_uidx)" "yes"
send_wait s2 "s2on_rb" "ROLLBACK;"
check "1b post-fix: exactly one row with key 1" \
	"$(ctl_q "SELECT count(*) FROM s_int WHERE k = 1;")" "1"

# ===========================================================================
# Scenario 2: opclass-equal but byte-different keys must serialize.
# numeric 1.0 vs 1.00 are equal under numeric equality; a raw-byte hash would
# split them and miss the conflict. The fix hashes with the numeric hash proc.
# ===========================================================================
ctl_q "CREATE TABLE s_num (v numeric) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_num_uidx ON s_num (v);" >/dev/null

# pre-fix contrast: byte-different equal keys both commit when the lock is off
HKEY=1003
pause_s1 "INSERT INTO s_num SELECT CASE WHEN g=2 THEN cq_block($HKEY, (-1)::numeric) ELSE 1.0 END FROM generate_series(1,2) g;"
send_wait s2 "n_off_beg" "BEGIN;"
send s2 "SET LOCAL pgcolumnar.enable_unique_insert_lock = off;"
send s2 "SET LOCAL lock_timeout = '5s';"
send_wait s2 "n_off_ins" "INSERT INTO s_num VALUES (1.00);"
send_wait s2 "n_off_com" "COMMIT;"
release_s1
send_wait s1 "s1_com_2a" "COMMIT;"
check "2a pre-fix: numeric 1.0 and 1.00 both commit with lock off (bug)" \
	"$(ctl_q "SELECT count(*) FROM s_num WHERE v = 1.0;")" "2"

ctl_q "TRUNCATE s_num;" >/dev/null
HKEY=1004
pause_s1 "INSERT INTO s_num SELECT CASE WHEN g=2 THEN cq_block($HKEY, (-1)::numeric) ELSE 1.0 END FROM generate_series(1,2) g;"
send_wait s2 "n_on_beg" "BEGIN;"
send s2 "INSERT INTO s_num VALUES (1.00);"   # byte-different, opclass-equal to 1.0
send s2 "\\echo <<n_on_ins>>"
wait_blocked cc_s2 asserted
check "2b post-fix: numeric 1.00 serializes behind 1.0 (opclass-safe hash)" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
release_s1
send_wait s1 "s1_com_2b" "COMMIT;"
wait_sentinel s2 n_on_ins
check "2b post-fix: numeric equal-but-different-bytes got unique_violation" \
	"$(violated s2 s_num_uidx)" "yes"
send_wait s2 "n_on_rb" "ROLLBACK;"
check "2b post-fix: exactly one row equal to 1.0" \
	"$(ctl_q "SELECT count(*) FROM s_num WHERE v = 1.0;")" "1"

# citext case difference, when the extension is available
if [ "$CITEXT" = 1 ]; then
	ctl_q "CREATE TABLE s_ci (v citext) USING pgcolumnar;" >/dev/null
	ctl_q "CREATE UNIQUE INDEX s_ci_uidx ON s_ci (v);" >/dev/null
	HKEY=1005
	pause_s1 "INSERT INTO s_ci SELECT CASE WHEN g=2 THEN cq_block($HKEY, 'zzz'::citext) ELSE 'ABC'::citext END FROM generate_series(1,2) g;"
	send_wait s2 "ci_beg" "BEGIN;"
	send s2 "INSERT INTO s_ci VALUES ('abc');"   # equals 'ABC' under citext
	send s2 "\\echo <<ci_ins>>"
	wait_blocked cc_s2 asserted
	check "2c post-fix: citext 'abc' serializes behind 'ABC' (case-folded hash)" \
		"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
	release_s1
	send_wait s1 "s1_com_2c" "COMMIT;"
	wait_sentinel s2 ci_ins
	check "2c post-fix: citext case-insensitive duplicate got unique_violation" \
		"$(violated s2 s_ci_uidx)" "yes"
	send_wait s2 "ci_rb" "ROLLBACK;"
	check "2c post-fix: exactly one row equal to 'abc'" \
		"$(ctl_q "SELECT count(*) FROM s_ci WHERE v = 'abc';")" "1"
else
	check_skip "the 2c citext case" "SKIP  2c citext case test (citext extension not available)" "citext extension not available"
fi

# ===========================================================================
# Scenario 3: different keys must NOT block each other (preserved concurrency).
# ===========================================================================
ctl_q "CREATE TABLE s_diff (k int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_diff_uidx ON s_diff (k);" >/dev/null
HKEY=1006
pause_s1 "INSERT INTO s_diff SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 10 END FROM generate_series(1,2) g;"
send_wait s2 "d_beg" "BEGIN;"
send s2 "SET LOCAL lock_timeout = '5s';"
send_wait s2 "d_ins" "INSERT INTO s_diff VALUES (20);"
send_wait s2 "d_ok" "SELECT 'returned_d';"
[ "$(returned s2 returned_d)" = returned ] && wait_idle_intx cc_s2
check "3 different keys do not block each other" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")|$(returned s2 returned_d)" "0|returned"
send_wait s2 "d_com" "COMMIT;"
release_s1
send_wait s1 "s1_com_3" "COMMIT;"
check "3 both distinct keys present" \
	"$(ctl_q "SELECT string_agg(k::text, ',' ORDER BY k) FROM s_diff WHERE k IN (10,20);")" "10,20"

# ===========================================================================
# Scenario 4: multi-column unique index.
# ===========================================================================
ctl_q "CREATE TABLE s_mc (a int, b int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_mc_uidx ON s_mc (a, b);" >/dev/null
# equal composite key (1,2) must serialize and conflict
HKEY=1007
pause_s1 "INSERT INTO s_mc SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 1 END, 2 FROM generate_series(1,2) g;"
send_wait s2 "mc_beg" "BEGIN;"
send s2 "INSERT INTO s_mc VALUES (1, 2);"
send s2 "\\echo <<mc_ins>>"
wait_blocked cc_s2 asserted
check "4 multi-column equal key serializes" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
release_s1
send_wait s1 "s1_com_4a" "COMMIT;"
wait_sentinel s2 mc_ins
check "4 multi-column duplicate got unique_violation" \
	"$(violated s2 s_mc_uidx)" "yes"
send_wait s2 "mc_rb" "ROLLBACK;"
check "4 exactly one (1,2) row" \
	"$(ctl_q "SELECT count(*) FROM s_mc WHERE a=1 AND b=2;")" "1"
# a composite key differing in one column must NOT block
HKEY=1008
pause_s1 "INSERT INTO s_mc SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 5 END, 6 FROM generate_series(1,2) g;"
send_wait s2 "mc2_beg" "BEGIN;"
send s2 "SET LOCAL lock_timeout = '5s';"
send_wait s2 "mc2_ins" "INSERT INTO s_mc VALUES (5, 7);"
send_wait s2 "mc2_ok" "SELECT 'returned_mc2';"
[ "$(returned s2 returned_mc2)" = returned ] && wait_idle_intx cc_s2
check "4 multi-column differing key does not block" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")|$(returned s2 returned_mc2)" "0|returned"
send_wait s2 "mc2_com" "COMMIT;"
release_s1
send_wait s1 "s1_com_4b" "COMMIT;"

# ===========================================================================
# Scenario 5: partial unique index (uniqueness only where active).
# ===========================================================================
ctl_q "CREATE TABLE s_part (k int, active boolean) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_part_uidx ON s_part (k) WHERE active;" >/dev/null
# inside the predicate: (1,true) vs (1,true) must serialize and conflict
HKEY=1009
pause_s1 "INSERT INTO s_part SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 1 END, true FROM generate_series(1,2) g;"
send_wait s2 "pt_beg" "BEGIN;"
send s2 "INSERT INTO s_part VALUES (1, true);"
send s2 "\\echo <<pt_ins>>"
wait_blocked cc_s2 asserted
check "5 partial index, row inside predicate serializes" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
release_s1
send_wait s1 "s1_com_5a" "COMMIT;"
wait_sentinel s2 pt_ins
check "5 partial index in-predicate duplicate got unique_violation" \
	"$(violated s2 s_part_uidx)" "yes"
send_wait s2 "pt_rb" "ROLLBACK;"
check "5 exactly one active row with k=1" \
	"$(ctl_q "SELECT count(*) FROM s_part WHERE k=1 AND active;")" "1"
# outside the predicate: (2,false) held by T1, T2 inserts (2,false); the index
# does not cover these rows, so T2 must NOT block and both rows are kept.
HKEY=1010
pause_s1 "INSERT INTO s_part SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 2 END, false FROM generate_series(1,2) g;"
send_wait s2 "pt2_beg" "BEGIN;"
send s2 "SET LOCAL lock_timeout = '5s';"
send_wait s2 "pt2_ins" "INSERT INTO s_part VALUES (2, false);"
send_wait s2 "pt2_ok" "SELECT 'returned_pt2';"
[ "$(returned s2 returned_pt2)" = returned ] && wait_idle_intx cc_s2
check "5 partial index, rows outside predicate do not serialize" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")|$(returned s2 returned_pt2)" "0|returned"
send_wait s2 "pt2_com" "COMMIT;"
release_s1
send_wait s1 "s1_com_5b" "COMMIT;"
check "5 both inactive k=2 rows kept (predicate not enforced)" \
	"$(ctl_q "SELECT count(*) FROM s_part WHERE k=2 AND NOT active;")" "2"

# ===========================================================================
# Scenario 6: NULL handling.
# ===========================================================================
# NULLS DISTINCT (default): two NULL keys never conflict -> no block, both kept.
ctl_q "CREATE TABLE s_nd (k int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_nd_uidx ON s_nd (k);" >/dev/null
HKEY=1011
pause_s1 "INSERT INTO s_nd SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE NULL END FROM generate_series(1,2) g;"
send_wait s2 "nd_beg" "BEGIN;"
send s2 "SET LOCAL lock_timeout = '5s';"
send_wait s2 "nd_ins" "INSERT INTO s_nd VALUES (NULL);"
send_wait s2 "nd_ok" "SELECT 'returned_nd';"
[ "$(returned s2 returned_nd)" = returned ] && wait_idle_intx cc_s2
check "6 NULLS DISTINCT: two NULL keys do not block" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")|$(returned s2 returned_nd)" "0|returned"
send_wait s2 "nd_com" "COMMIT;"
release_s1
send_wait s1 "s1_com_6a" "COMMIT;"
check "6 NULLS DISTINCT: both NULL rows kept" \
	"$(ctl_q "SELECT count(*) FROM s_nd WHERE k IS NULL;")" "2"

# NULLS NOT DISTINCT: NULL keys DO conflict -> serialize and violate. It is
# PG15's, the oldest major this tree builds, so the PG < 15 skip that stood here
# was a branch no run could take (#1341).
ctl_q "CREATE TABLE s_nn (k int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_nn_uidx ON s_nn (k) NULLS NOT DISTINCT;" >/dev/null
HKEY=1012
pause_s1 "INSERT INTO s_nn SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE NULL END FROM generate_series(1,2) g;"
send_wait s2 "nn_beg" "BEGIN;"
send s2 "INSERT INTO s_nn VALUES (NULL);"
send s2 "\\echo <<nn_ins>>"
wait_blocked cc_s2 asserted
check "6 NULLS NOT DISTINCT: second NULL key serializes" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
release_s1
send_wait s1 "s1_com_6b" "COMMIT;"
wait_sentinel s2 nn_ins
check "6 NULLS NOT DISTINCT: second NULL got unique_violation" \
	"$(violated s2 s_nn_uidx)" "yes"
send_wait s2 "nn_rb" "ROLLBACK;"
check "6 NULLS NOT DISTINCT: exactly one NULL row" \
	"$(ctl_q "SELECT count(*) FROM s_nn WHERE k IS NULL;")" "1"

# ===========================================================================
# Scenario 7: same-statement duplicate is still caught (no regression).
# ===========================================================================
ctl_q "CREATE TABLE s_ss (k int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_ss_uidx ON s_ss (k);" >/dev/null
ss_err="$(run_pg "$SPSQL -v VERBOSITY=verbose -c \"INSERT INTO s_ss SELECT 7 FROM generate_series(1,2);\" 2>&1" )"
check "7 same-statement duplicate raises unique_violation" \
	"$(grep -qF 'ERROR:  23505: duplicate key value violates unique constraint "s_ss_uidx"' <<<"$ss_err" && echo yes || echo no)" "yes"
check "7 same-statement duplicate inserted no rows" \
	"$(ctl_q "SELECT count(*) FROM s_ss;")" "0"

# ===========================================================================
# Scenario 8: aborted first inserter -> second inserter succeeds.
# Here T1's INSERT completes and flushes (uncommitted) and holds the key lock;
# T2 blocks on that lock; T1 ROLLBACK releases it and discards the stripe, so
# T2's re-check finds no committed row and the insert succeeds.
# ===========================================================================
ctl_q "CREATE TABLE s_ab (k int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE UNIQUE INDEX s_ab_uidx ON s_ab (k);" >/dev/null
send_wait s1 "ab_beg" "BEGIN;"
send_wait s1 "ab_ins" "INSERT INTO s_ab VALUES (1);"   # completes, flushes, holds lock
send_wait s2 "ab_beg2" "BEGIN;"
send s2 "INSERT INTO s_ab VALUES (1);"
send s2 "\\echo <<ab_ins2>>"
wait_blocked cc_s2 asserted
check "8 second inserter blocks behind uncommitted first" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
send_wait s1 "ab_rb" "ROLLBACK;"   # first inserter aborts; row never committed
wait_sentinel s2 ab_ins2           # T2's INSERT now completes (should succeed)
send_wait s2 "ab_com" "COMMIT;"
check "8 after first aborts, second insert succeeds; one row" \
	"$(ctl_q "SELECT count(*) FROM s_ab WHERE k=1;")" "1"

# ===========================================================================
# Scenarios 9-12 (#2063): exclusion constraints and a DEFERRABLE unique
# constraint. Before #2063 the key lock covered only unique, immediate indexes,
# so T2 found T1's index entry, could not resolve T1's buffered row, and both
# rows committed. T2's COMMIT is queued behind its INSERT before T1 is released.
# A T2 that did not wait therefore commits first and keeps its row, and the count
# shows it. A T2 that rolled back, or committed after T1, would hide it: T1's
# flush waits for T2's transaction, and the server's lock_timeout then cancels T1.
# ===========================================================================
# 9: an exclusion constraint over ranges, with no equality key to hash.
ctl_q "CREATE TABLE s_ex (r int4range, CONSTRAINT s_ex_excl EXCLUDE USING gist (r WITH &&)) USING pgcolumnar;" >/dev/null
HKEY=1013
pause_s1 "INSERT INTO s_ex SELECT CASE WHEN g=2 THEN cq_block($HKEY, int4range(100,101)) ELSE int4range(1,10) END FROM generate_series(1,2) g;"
send_wait s2 "ex_beg" "BEGIN;"
send s2 "INSERT INTO s_ex VALUES (int4range(5,15));"
send s2 "\\echo <<ex_ins>>"
wait_blocked cc_s2 asserted
check "9 exclusion constraint: an overlapping inserter blocks" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
send s2 "COMMIT;"
send s2 "\\echo <<ex_com>>"
release_s1
send_wait s1 "s1_com_9" "COMMIT;"
wait_sentinel s2 ex_ins
wait_sentinel s2 ex_com
check "9 exclusion constraint: the overlapping inserter got an exclusion_violation" \
	"$(out_has s2 'ERROR:  23P01: conflicting key value violates exclusion constraint "s_ex_excl"' && echo yes || echo no)" "yes"
check "9 exclusion constraint: exactly one row overlaps [5,15)" \
	"$(ctl_q "SELECT count(*) FROM s_ex WHERE r && int4range(5,15);")" "1"

# 9, NULL (#2192): a NULL range overlaps nothing, so it takes no lock even on a
# coarse index, and T2 must not wait behind T1. T1 stays paused, because once T1's
# statement ends any second insert into the table waits for T1's transaction.
# T1's pausing row differs from scenario 9's, or T1 would conflict with it.
HKEY=1019
pause_s1 "INSERT INTO s_ex SELECT CASE WHEN g=2 THEN cq_block($HKEY, int4range(200,201)) ELSE int4range(20,30) END FROM generate_series(1,2) g;"
t2_no_wait exn "INSERT INTO s_ex VALUES (NULL);"
check "9 exclusion constraint: a NULL range does not wait behind T1" "$T2_SEEN" "0|returned"
release_s1
send_wait s1 "s1_com_9n" "COMMIT;"
check "9 exclusion constraint: the NULL range and T1's row are both kept" \
	"$(ctl_q "SELECT count(*) FILTER (WHERE r IS NULL) || ',' || count(*) FILTER (WHERE r = int4range(20,30)) FROM s_ex;")" "1,1"

# 10, 11: a DEFERRABLE unique constraint, checked at statement end (10) and at
# commit (11). Both must wait for T1 and then fail with 23505.
for dd in "10 di IMMEDIATE" "11 dd DEFERRED"; do
	read -r num tag mode <<<"$dd"
	ctl_q "CREATE TABLE s_$tag (k int, CONSTRAINT s_${tag}_u UNIQUE (k) DEFERRABLE INITIALLY $mode) USING pgcolumnar;" >/dev/null
	HKEY=$((1004 + num))
	pause_s1 "INSERT INTO s_$tag SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 1 END FROM generate_series(1,2) g;"
	send_wait s2 "${tag}_beg" "BEGIN;"
	send s2 "INSERT INTO s_$tag VALUES (1);"
	send s2 "\\echo <<${tag}_ins>>"
	wait_blocked cc_s2 asserted
	check "$num deferrable initially $mode unique: a same-key inserter blocks" \
		"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
	send s2 "COMMIT;"
	send s2 "\\echo <<${tag}_com>>"
	release_s1
	send_wait s1 "s1_com_$num" "COMMIT;"
	wait_sentinel s2 "${tag}_ins"
	wait_sentinel s2 "${tag}_com"
	check "$num deferrable initially $mode unique: the same-key inserter got a unique_violation" \
		"$(violated s2 "s_${tag}_u")" "yes"
	check "$num deferrable initially $mode unique: exactly one row with key 1" \
		"$(ctl_q "SELECT count(*) FROM s_$tag WHERE k = 1;")" "1"
	# A different key hashes to its own bucket, so T2 must not wait (#2192). A
	# deferrable index locked as one bucket made this T2 wait for T1.
	HKEY=$((1020 + num))
	pause_s1 "INSERT INTO s_$tag SELECT CASE WHEN g=2 THEN cq_block($HKEY, -2) ELSE 2 END FROM generate_series(1,2) g;"
	t2_no_wait "${tag}_k3" "INSERT INTO s_$tag VALUES (3);"
	check "$num deferrable initially $mode unique: a different-key inserter does not wait" "$T2_SEEN" "0|returned"
	release_s1
	send_wait s1 "s1_com_${num}k" "COMMIT;"
	check "$num deferrable initially $mode unique: both different keys are kept" \
		"$(ctl_q "SELECT string_agg(k::text, ',' ORDER BY k) FROM s_$tag WHERE k IN (2, 3);")" "2,3"
done

# 12: a btree exclusion constraint with equality, (id WITH =), the second form
# the issue names. It behaves as a unique index but is checked as an exclusion
# constraint, so it must wait for T1 and fail with 23P01.
ctl_q "CREATE TABLE s_eb (id int, CONSTRAINT s_eb_excl EXCLUDE USING btree (id WITH =)) USING pgcolumnar;" >/dev/null
HKEY=1016
pause_s1 "INSERT INTO s_eb SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 1 END FROM generate_series(1,2) g;"
send_wait s2 "eb_beg" "BEGIN;"
send s2 "INSERT INTO s_eb VALUES (1);"
send s2 "\\echo <<eb_ins>>"
wait_blocked cc_s2 asserted
check "12 btree exclusion constraint: a same-key inserter blocks" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
send s2 "COMMIT;"
send s2 "\\echo <<eb_com>>"
release_s1
send_wait s1 "s1_com_12" "COMMIT;"
wait_sentinel s2 eb_ins
wait_sentinel s2 eb_com
check "12 btree exclusion constraint: the same-key inserter got an exclusion_violation" \
	"$(out_has s2 'ERROR:  23P01: conflicting key value violates exclusion constraint "s_eb_excl"' && echo yes || echo no)" "yes"
check "12 btree exclusion constraint: exactly one row with id 1" \
	"$(ctl_q "SELECT count(*) FROM s_eb WHERE id = 1;")" "1"

# 13: a DEFERRABLE exclusion constraint, in two forms: gist && checked at commit,
# and btree = checked at statement end. PostgreSQL checks a deferrable exclusion
# at insert without waiting and queues a recheck only if it sees a conflict. T1's
# row is still in T1's buffer, so without the lock T2 sees none, queues no
# recheck, and both rows commit. Each form must wait for T1 and fail with 23P01.
for xf in "xg|DEFERRED|gist|int4range|r WITH &&|int4range(1,10)|int4range(100,101)|int4range(5,15)|r && int4range(5,15)" \
	"xb|IMMEDIATE|btree|int|r WITH =|1|-1|1|r = 1"; do
	IFS='|' read -r tag mode am typ op key blk val hit <<<"$xf"
	xname="13 deferrable initially $mode $am exclusion"
	ctl_q "CREATE TABLE s_$tag (r $typ, CONSTRAINT s_${tag}_excl EXCLUDE USING $am ($op) DEFERRABLE INITIALLY $mode) USING pgcolumnar;" >/dev/null
	if [ "$tag" = xg ]; then HKEY=1017; else HKEY=1018; fi
	pause_s1 "INSERT INTO s_$tag SELECT CASE WHEN g=2 THEN cq_block($HKEY, $blk) ELSE $key END FROM generate_series(1,2) g;"
	send_wait s2 "${tag}_beg" "BEGIN;"
	send s2 "INSERT INTO s_$tag VALUES ($val);"
	send s2 "\\echo <<${tag}_ins>>"
	wait_blocked cc_s2 asserted
	check "$xname: a conflicting inserter blocks" \
		"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
	send s2 "COMMIT;"
	send s2 "\\echo <<${tag}_com>>"
	release_s1
	send_wait s1 "s1_com_13$tag" "COMMIT;"
	wait_sentinel s2 "${tag}_ins"
	wait_sentinel s2 "${tag}_com"
	check "$xname: the conflicting inserter got an exclusion_violation" \
		"$(out_has s2 "ERROR:  23P01: conflicting key value violates exclusion constraint \"s_${tag}_excl\"" && echo yes || echo no)" "yes"
	check "$xname: exactly one conflicting row" \
		"$(ctl_q "SELECT count(*) FROM s_$tag WHERE $hit;")" "1"
done

# ===========================================================================
# Scenarios 14-15 (#2192): the scope of the key lock, pinned from both sides.
# ===========================================================================
# 14: a partial exclusion constraint. A row inside its WHERE takes the index's
# one lock, so an overlapping T2 waits and gets 23P01. A row outside it is not
# covered, so T2 must not wait, even though the index is locked as one bucket.
ctl_q "CREATE TABLE s_xp (r int4range, active boolean, CONSTRAINT s_xp_excl EXCLUDE USING gist (r WITH &&) WHERE (active)) USING pgcolumnar;" >/dev/null
HKEY=1033
pause_s1 "INSERT INTO s_xp SELECT CASE WHEN g=2 THEN cq_block($HKEY, int4range(100,101)) ELSE int4range(1,10) END, true FROM generate_series(1,2) g;"
send_wait s2 "xp_beg" "BEGIN;"
send s2 "INSERT INTO s_xp VALUES (int4range(5,15), true);"
send s2 "\\echo <<xp_ins>>"
wait_blocked cc_s2 asserted
check "14 partial exclusion constraint: an overlapping row inside the predicate blocks" \
	"$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND wait_event_type='Lock';")" "1"
send s2 "COMMIT;"
send s2 "\\echo <<xp_com>>"
release_s1
send_wait s1 "s1_com_14a" "COMMIT;"
wait_sentinel s2 xp_ins
wait_sentinel s2 xp_com
check "14 partial exclusion constraint: the inside overlapping row got an exclusion_violation" \
	"$(out_has s2 'ERROR:  23P01: conflicting key value violates exclusion constraint "s_xp_excl"' && echo yes || echo no)" "yes"
check "14 partial exclusion constraint: exactly one active row overlaps [5,15)" \
	"$(ctl_q "SELECT count(*) FROM s_xp WHERE active AND r && int4range(5,15);")" "1"
HKEY=1034
pause_s1 "INSERT INTO s_xp SELECT CASE WHEN g=2 THEN cq_block($HKEY, int4range(200,201)) ELSE int4range(40,50) END, true FROM generate_series(1,2) g;"
t2_no_wait xpo "INSERT INTO s_xp VALUES (int4range(45,55), false);"
check "14 partial exclusion constraint: an overlapping row outside the predicate does not wait" "$T2_SEEN" "0|returned"
release_s1
send_wait s1 "s1_com_14b" "COMMIT;"
check "14 partial exclusion constraint: the inactive overlapping row and T1's row are both kept" \
	"$(ctl_q "SELECT count(*) FILTER (WHERE NOT active AND r && int4range(40,50)) || ',' || count(*) FILTER (WHERE active AND r = int4range(40,50)) FROM s_xp;")" "1,1"

# 15: a table whose only index on k is not unique. No constraint is checked, so
# no key lock is taken, and a same-key T2 must not wait while T1's statement runs.
ctl_q "CREATE TABLE s_nu (k int) USING pgcolumnar;" >/dev/null
ctl_q "CREATE INDEX s_nu_idx ON s_nu (k);" >/dev/null
HKEY=1035
pause_s1 "INSERT INTO s_nu SELECT CASE WHEN g=2 THEN cq_block($HKEY, -1) ELSE 1 END FROM generate_series(1,2) g;"
t2_no_wait nu "INSERT INTO s_nu VALUES (1);"
check "15 non-unique index: a same-key inserter does not wait" "$T2_SEEN" "0|returned"
release_s1
send_wait s1 "s1_com_15" "COMMIT;"
check "15 non-unique index: both same-key rows are kept" \
	"$(ctl_q "SELECT count(*) FROM s_nu WHERE k = 1;")" "2"

# ===========================================================================
# Scenarios 16-18 (#2721): the check reads a row's group and then its delete marks,
# each as committed at that moment. VACUUM or compact can retire the group between
# the two, and its marks go with it. pgcolumnar.row_lock_count_hold = 'marks' pauses
# T2 there. A row a rewrite moved is still live, and its new index entry may be on a
# page the check has passed, so 18 pins that one too.
# ===========================================================================
# retired N TABLE DEFINITION KEEP MAINTENANCE INSERT: fills TABLE with the keys 1 to 10,
# deletes all but KEEP, and runs MAINTENANCE while T2's INSERT of key 7 is paused.
# HOLD names the hold point, 'marks' by default.
# Sets RT_SEEN to "<T2 paused before it>,<and after it>,<the first group is gone>".
retired() {
	local n="$1" t="$2" def="$3" keep="$4" maint="$5" ins="$6" g
	ctl_q "CREATE TABLE $t (k int4range, $def) USING pgcolumnar;" >/dev/null
	ctl_q "INSERT INTO $t SELECT int4range(g, g + 1) FROM generate_series(1,10) g;" >/dev/null
	ctl_q "DELETE FROM $t WHERE lower(k) <> $keep;" >/dev/null
	g="SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$t') AND group_number = $(ctl_q "SELECT min(group_number) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$t');");"
	send s2 "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = '${HOLD:-marks}';"
	send s2 "$ins"
	send s2 "\\echo <<rt_$n>>"
	RT_SEEN="$(t2_held)"
	ctl_q "$maint" >/dev/null
	RT_SEEN="$RT_SEEN,$(t2_held),$([ "$(ctl_q "$g")" = 0 ] && echo yes || echo no)"
	wait_sentinel s2 "rt_$n"
	send_wait s2 "rt_reset_$n" "RESET pgcolumnar.row_lock_count_hold; RESET pgcolumnar.row_lock_hold_ms;"
}
# t2_held -> yes once T2 waits at the hold point, or no when it does not within 2 s
t2_held() {
	local i
	for i in $(seq 40); do
		[ "$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name='cc_s2' AND state = 'active' AND wait_event = 'Extension';")" = 1 ] && { echo yes; return; }
		sleep 0.05
	done
	echo no
}
retired 16 s_rv "CONSTRAINT s_rv_u UNIQUE (k)" 0 "VACUUM s_rv;" "INSERT INTO s_rv VALUES (int4range(7,8)) ON CONFLICT DO NOTHING;"
check "premise: 16 VACUUM retires the group of a deleted row while T2's unique check has yet to read its delete marks" "$RT_SEEN" "yes,yes,yes"
check "16 ON CONFLICT DO NOTHING keeps its row when VACUUM retires the group of a deleted row with the same key" \
	"$(ctl_q "SELECT count(*) FROM s_rv WHERE lower(k) = 7;")" "1"
retired 17 s_rc "CONSTRAINT s_rc_u UNIQUE (k)" 0 "SELECT pgcolumnar.compact('s_rc');" "INSERT INTO s_rc VALUES (int4range(7,8));"
check "premise: 17 compact retires the group of a deleted row while T2's unique check has yet to read its delete marks" "$RT_SEEN" "yes,yes,yes"
check "17 an INSERT gets no false unique_violation when compact retires the group of a deleted row with the same key" \
	"$(violated s2 s_rc_u)|$(ctl_q "SELECT count(*) FROM s_rc WHERE lower(k) = 7;")" "no|1"
retired 18 s_rx "CONSTRAINT s_rx_x EXCLUDE USING gist (k WITH &&)" 7 "SELECT pgcolumnar.compact_rewrite('s_rx', 0.0, 0);" "INSERT INTO s_rx VALUES (int4range(7,8));"
check "premise: 18 compact_rewrite moves a live row while T2's exclusion check has yet to read its delete marks" "$RT_SEEN" "yes,yes,yes"
check "18 an exclusion constraint still refuses an overlapping row when compact_rewrite moves the live one" \
	"$(out_has s2 'ERROR:  23P01: conflicting key value violates exclusion constraint "s_rx_x"' && echo yes || echo no)|$(ctl_q "SELECT count(*) FROM s_rx WHERE lower(k) = 7;")" "yes|1"

# 19: the group stays, and ordinary DELETEs of other rows replace its marks row until a new
# version is on another page, with an index entry of its own. T2 is paused at 'markrow',
# with the old entry in hand: it finds a dead version there and nothing else.
ctl_q "CREATE TABLE s_rm (k int, CONSTRAINT s_rm_u UNIQUE (k)) USING pgcolumnar;" >/dev/null
ctl_q "INSERT INTO s_rm SELECT generate_series(1,1000);" >/dev/null
ctl_q "DELETE FROM s_rm WHERE k = 7;" >/dev/null
RM_PAGE="SELECT split_part(ctid::text, ',', 1) FROM pgcolumnar.delete_vector WHERE storage_id = pgcolumnar.get_storage_id('s_rm')"
rm_before="$(ctl_q "$RM_PAGE;")"
send s2 "SET pgcolumnar.row_lock_hold_ms = 5000; SET pgcolumnar.row_lock_count_hold = 'markrow';"
send s2 "INSERT INTO s_rm VALUES (7) ON CONFLICT DO NOTHING;"
send s2 "\\echo <<rm_ins>>"
RM_SEEN="$(t2_held)"
ctl_q "DO 'DECLARE p text; BEGIN $(sed "s/'/''/g" <<<"$RM_PAGE") INTO p; FOR i IN 101..900 LOOP DELETE FROM s_rm WHERE k = i; COMMIT; EXIT WHEN ($(sed "s/'/''/g" <<<"$RM_PAGE")) <> p; END LOOP; END';" >/dev/null
RM_SEEN="$RM_SEEN,$(t2_held),$([ -n "$rm_before" ] && [ "$(ctl_q "$RM_PAGE;")" != "$rm_before" ] && echo yes || echo no)"
wait_sentinel s2 rm_ins
send_wait s2 rm_reset "RESET pgcolumnar.row_lock_count_hold; RESET pgcolumnar.row_lock_hold_ms;"
check "premise: 19 a DELETE puts the group's marks on another page while T2's unique check holds their old index entry" "$RM_SEEN" "yes,yes,yes"
check "19 ON CONFLICT DO NOTHING keeps its row when a DELETE of another row moves the marks of a deleted row with the same key" \
	"$(ctl_q "SELECT count(*) FROM s_rm WHERE k = 7;")" "1"

# 20, 21 (#2723): compact_rewrite moves the live row after T2's exclusion check has copied
# the index page with the row's old entry, and before it looks the row up. The new entry is
# not in that copy, so the check has to follow the rewrite's map to the row's new place. In
# 21 the row is deleted there before the check gets to it, so "moved" is not enough.
HOLD=entry retired 20 s_rf "CONSTRAINT s_rf_x EXCLUDE USING gist (k WITH &&)" 7 "SELECT pgcolumnar.compact_rewrite('s_rf', 0.0, 0);" "INSERT INTO s_rf VALUES (int4range(7,8));"
check "premise: 20 compact_rewrite moves a live row while T2's exclusion check holds its old index entry" "$RT_SEEN" "yes,yes,yes"
check "20 an exclusion constraint refuses an overlapping row when compact_rewrite moves the live one before the check looks it up" \
	"$(out_has s2 'ERROR:  23P01: conflicting key value violates exclusion constraint "s_rf_x"' && echo yes || echo no)|$(ctl_q "SELECT count(*) FROM s_rf WHERE lower(k) = 7;")" "yes|1"
HOLD=entry retired 21 s_rd "CONSTRAINT s_rd_x EXCLUDE USING gist (k WITH &&)" 7 "SELECT pgcolumnar.compact_rewrite('s_rd', 0.0, 0); DELETE FROM s_rd;" "INSERT INTO s_rd VALUES (int4range(7,8));"
check "premise: 21 compact_rewrite moves a row that is then deleted while T2's exclusion check holds its old index entry" "$RT_SEEN" "yes,yes,yes"
check "21 an exclusion constraint accepts a row when the overlapping one was moved by compact_rewrite and then deleted" \
	"$(out_has s2 'violates exclusion constraint "s_rd_x"' && echo refused || echo no)|$(ctl_q "SELECT count(*) FROM s_rd WHERE lower(k) = 7;")" "no|1"

# 22, 23 (#2727): T1's conflicting row rolls back after T2's exclusion check has found it
# and before the check reads its value, and a VACUUM removes the group's catalog rows.
# circle_ops asks for a recheck, so the check uses the value: it read a null pointer and the
# server crashed. In 23 only the group's column chunks are vacuumed away.
# rolledback N TABLE CATALOG: sets RB_SEEN to "<T2 paused before>,<and after>,<no row left>"
rolledback() {
	local n="$1" t="$2" cat="$3" g
	ctl_q "CREATE TABLE $t (k circle, CONSTRAINT ${t}_x EXCLUDE USING gist (k WITH &&)) USING pgcolumnar;" >/dev/null
	send_wait s1 "rb1_$n" "BEGIN; INSERT INTO $t VALUES ('<(0,0),5>'); SELECT count(*) FROM $t;"
	g="SELECT count(*) FROM pgcolumnar.$cat WHERE storage_id = pgcolumnar.get_storage_id('$t');"
	send s2 "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'decode';"
	send s2 "INSERT INTO $t VALUES ('<(1,1),2>') ON CONFLICT DO NOTHING;"
	send s2 "\\echo <<rb2_$n>>"
	RB_SEEN="$(t2_held)"
	send_wait s1 "rb3_$n" "ROLLBACK;"
	ctl_q "VACUUM pgcolumnar.$cat;" >/dev/null
	RB_SEEN="$RB_SEEN,$(t2_held),$([ "$(ctl_q "$g")" = 0 ] && echo yes || echo no)"
	wait_sentinel s2 "rb2_$n"
	send_wait s2 "rb_reset_$n" "RESET pgcolumnar.row_lock_count_hold; RESET pgcolumnar.row_lock_hold_ms;"
}
rolledback 22 s_ra row_group
check "premise: 22 the conflicting row's INSERT rolls back and its row group is vacuumed away while T2's exclusion check has yet to read the row" "$RB_SEEN" "yes,yes,yes"
check "22 an exclusion check accepts a row when the conflicting INSERT rolls back before the check reads its value" \
	"$(ctl_q "SELECT count(*) || ':' || coalesce(min(k::text), '-') FROM s_ra;")" "1:<(1,1),2>"
rolledback 23 s_rb column_chunk
check "premise: 23 the conflicting row's INSERT rolls back and its column chunks are vacuumed away while T2's exclusion check has yet to read the row" "$RB_SEEN" "yes,yes,yes"
check "23 an exclusion check accepts a row when the column chunks of a rolled back conflicting row are gone" \
	"$(ctl_q "SELECT count(*) || ':' || coalesce(min(k::text), '-') FROM s_rb;")" "1:<(1,1),2>"

# 24 (#2721, review of #2725): a new library on an older installed SQL has no row_forward, so
# a rewrite leaves no map. That a row is in no map then does not say that it was deleted.
ctl_q "ALTER TABLE pgcolumnar.row_forward RENAME TO row_forward_hidden;" >/dev/null
retired 24 s_nm "CONSTRAINT s_nm_x EXCLUDE USING gist (k WITH &&)" 7 "SELECT pgcolumnar.compact_rewrite('s_nm', 0.0, 0);" "INSERT INTO s_nm VALUES (int4range(7,8));"
ctl_q "ALTER TABLE pgcolumnar.row_forward_hidden RENAME TO row_forward;" >/dev/null
check "premise: 24 compact_rewrite moves a live row without a map while T2's exclusion check has yet to read its delete marks" "$RT_SEEN" "yes,yes,yes"
check "24 an exclusion constraint still refuses an overlapping row when compact_rewrite moves the live one and there is no map" \
	"$(out_has s2 'ERROR:  23P01: conflicting key value violates exclusion constraint "s_nm_x"' && echo yes || echo no)|$(ctl_q "SELECT count(*) FROM s_nm WHERE lower(k) = 7;")" "yes|1"

# 25 (#2736): T2's upsert misses the live row, because an UPDATE replaces it between the index
# entry and the row, so T2 tries its insert and takes the key's lock. T1 then updates the row
# and needs that lock for the new version. T2's insert meets the conflict and is withdrawn, and
# T2 goes to lock the row that T1 holds. T2 kept the key's lock: each waited for the other.
# key_locked -> yes once T2 holds a unique key's lock (class 103), or no after 10 s
key_locked() {
	local i
	for i in $(seq 200); do
		[ "$(ctl_q "SELECT count(*) > 0 FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE a.application_name = 'cc_s2' AND l.locktype = 'advisory' AND l.objsubid = 103 AND l.granted;")" = t ] && { echo yes; return; }
		sleep 0.05
	done
	echo no
}
ctl_q "CREATE TABLE s_up (k int, n int, CONSTRAINT s_up_u UNIQUE (k)) USING pgcolumnar;" >/dev/null
ctl_q "INSERT INTO s_up VALUES (1, 0);" >/dev/null
send s2 "SET pgcolumnar.row_lock_hold_ms = 1500; SET pgcolumnar.row_lock_count_hold = 'entry'; SET pgcolumnar.unique_lock_hold_ms = 1500;"
send s2 "INSERT INTO s_up VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = s_up.n + 1;"
send s2 "\\echo <<up2>>"
UP_SEEN="$(t2_held)"
ctl_q "UPDATE s_up SET n = 1 WHERE k = 1;" >/dev/null
UP_SEEN="$UP_SEEN,$(key_locked)"
send_wait s1 "up1" "UPDATE s_up SET n = n + 1 WHERE k = 1;"
wait_sentinel s2 "up2"
send_wait s2 "up_reset" "RESET pgcolumnar.row_lock_count_hold; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.unique_lock_hold_ms;"
check "premise: 25 T2's upsert takes the key's lock for its insert although the row is there" "$UP_SEEN" "yes,yes"
check "25 an upsert whose insert is withdrawn does not deadlock with an UPDATE of the same row" \
	"$(ctl_q "SELECT count(*) || ':' || max(n) FROM s_up;")" "1:3"

# 26 (#2736): the same withdrawal under DO NOTHING, in an open transaction. T2 then holds no
# lock of the withdrawn row: not the key's (class 103), not the row's own (class 104). Nobody
# waits for that row either: once the live row is gone, another session can insert the key.
# locks2 CLASS -> the locks of that class that T2 holds
locks2() { ctl_q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE a.application_name = 'cc_s2' AND l.locktype = 'advisory' AND l.objsubid = $1 AND l.granted;"; }
ctl_q "CREATE TABLE s_wd (k int, n int, CONSTRAINT s_wd_u UNIQUE (k)) USING pgcolumnar;" >/dev/null
ctl_q "INSERT INTO s_wd VALUES (1, 0);" >/dev/null
send s2 "SET pgcolumnar.row_lock_hold_ms = 1500; SET pgcolumnar.row_lock_count_hold = 'entry';"
send s2 "BEGIN; INSERT INTO s_wd VALUES (1, 1) ON CONFLICT DO NOTHING;"
send s2 "\\echo <<wd2>>"
WD_SEEN="$(t2_held)"
ctl_q "UPDATE s_wd SET n = 5 WHERE k = 1;" >/dev/null
wait_sentinel s2 "wd2"
check "premise: 26 T2's insert was withdrawn: its transaction has an id, and only the updated row is there" \
	"$WD_SEEN,$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cc_s2' AND backend_xid IS NOT NULL;"),$(ctl_q "SELECT string_agg(n::text, ',') FROM s_wd;")" "yes,1,5"
check "26 a transaction holds no key lock and no row lock for an insert that ON CONFLICT withdrew" "$(locks2 103)|$(locks2 104)" "0|0"
ctl_q "DELETE FROM s_wd WHERE k = 1;" >/dev/null
ctl_qe "SET statement_timeout = '5s'; INSERT INTO s_wd VALUES (1, 9);" >/dev/null
check "26 another session inserts the key without waiting for the transaction whose insert was withdrawn" \
	"$(ctl_q "SELECT string_agg(n::text, ',') FROM s_wd;")" "9"
send_wait s2 "wd_reset" "ROLLBACK; RESET pgcolumnar.row_lock_count_hold; RESET pgcolumnar.row_lock_hold_ms;"

# 27 (#2736): an index expression can insert rows into another table while the attempt runs.
# Those rows stay, so the locks of their keys must stay when the attempt is withdrawn.
ctl_q "CREATE TABLE s_log (id int, CONSTRAINT s_log_u UNIQUE (id)) USING pgcolumnar; CREATE SEQUENCE s_seq;" >/dev/null
ctl_q "CREATE FUNCTION nx_w(x int) RETURNS int LANGUAGE plpgsql VOLATILE AS 'BEGIN IF current_setting(''nx.go'', true) = ''1'' THEN INSERT INTO s_log VALUES (nextval(''s_seq'')); END IF; RETURN x; END';" >/dev/null
ctl_q "CREATE FUNCTION nx_i(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS 'BEGIN RETURN nx_w(x); END';" >/dev/null
ctl_q "CREATE TABLE s_nx (k int, n int) USING pgcolumnar; CREATE UNIQUE INDEX s_nx_u ON s_nx (nx_i(k)); INSERT INTO s_nx VALUES (1, 0);" >/dev/null
send s2 "SET nx.go = '1'; SET pgcolumnar.row_lock_hold_ms = 1500; SET pgcolumnar.row_lock_count_hold = 'entry';"
send s2 "BEGIN; INSERT INTO s_nx VALUES (1, 1) ON CONFLICT DO NOTHING;"
send s2 "\\echo <<nx2>>"
NX_SEEN="$(t2_held)"
ctl_q "UPDATE s_nx SET n = 5 WHERE k = 1;" >/dev/null
wait_sentinel s2 "nx2"
NX_LOCKS="$(ctl_q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE a.application_name = 'cc_s2' AND l.locktype = 'advisory' AND l.objsubid = 103 AND l.classid = 's_log_u'::regclass AND l.granted;")"
send_wait s2 "nx_commit" "COMMIT; RESET nx.go; RESET pgcolumnar.row_lock_count_hold; RESET pgcolumnar.row_lock_hold_ms;"
NX_ROWS="$(ctl_q "SELECT count(*) FROM s_log;")"
check "premise: 27 the index expression inserted rows of its own while T2's insert was tried and withdrawn" \
	"$NX_SEEN,$([ "$NX_ROWS" -gt 1 ] && echo yes || echo "no ($NX_ROWS)"),$(ctl_q "SELECT string_agg(n::text, ',') FROM s_nx;")" "yes,yes,5"
check "27 a withdrawn insert gives back no key lock of the rows that its index expression inserted" "$NX_LOCKS" "$NX_ROWS"

# 28 (#2736, review of #2738): a mark that a later subtransaction made can roll back alone, so a
# row that T1 inserted and then deleted under a savepoint is not gone yet: T2 has to wait. The
# key's lock is off in both sessions, because it makes T2 wait anyway. The count writes the mark.
ctl_q "CREATE TABLE s_sp (k int, n int, CONSTRAINT s_sp_u UNIQUE (k)) USING pgcolumnar;" >/dev/null
send_wait s1 "sp1" "SET pgcolumnar.enable_unique_insert_lock = off; BEGIN; INSERT INTO s_sp VALUES (1, 1); SAVEPOINT s; DELETE FROM s_sp WHERE k = 1; SELECT count(*) FROM s_sp;"
send s2 "SET pgcolumnar.enable_unique_insert_lock = off;"
send s2 "INSERT INTO s_sp VALUES (1, 99);"
send s2 "\\echo <<sp2>>"
wait_blocked cc_s2 asserted
SP_WAITS="$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cc_s2' AND wait_event_type = 'Lock';")"
send_wait s1 "sp3" "ROLLBACK TO s; COMMIT; RESET pgcolumnar.enable_unique_insert_lock;"
wait_sentinel s2 "sp2"
send_wait s2 "sp_reset" "RESET pgcolumnar.enable_unique_insert_lock;"
check "28 an INSERT waits for a transaction that deleted its own row under a savepoint, and is refused when only the delete rolls back" \
	"$SP_WAITS|$(violated s2 s_sp_u)|$(ctl_q "SELECT string_agg(n::text, ',' ORDER BY n) FROM s_sp;")" "1|yes|1"

# 29 (#2760, review of #2771): an UPDATE that keeps a row's key takes no lock of the key, and
# while its statement runs, its mark of the old version is in the shared table only. T2's
# INSERT of the key must wait for T1, as on heap, for T1 may still delete the row. Without the
# wait it failed with 23505 although T1 then left no row with the key.
# kept N AM END [ON_CONFLICT] [CONSTRAINT_OPTIONS] -> "<sessions waiting>|<T2 refused>|<rows left>": T1's UPDATE has changed row 1
# and pauses at row 2 when T2 inserts key 1; then T1 runs END and commits
kept() {
	local t="s_kk_$1_$2" am="$2" end="$3" conflict="${4:-}" opts="${5:-}" waits
	ctl_q "CREATE TABLE $t (k int, n int, CONSTRAINT ${t}_u UNIQUE (k) $opts) USING $am;" >/dev/null
	ctl_q "INSERT INTO $t VALUES (1, 0), (2, 0);" >/dev/null
	send_wait sh "kk_l_$t" "SELECT pg_advisory_lock(2900);"
	send s1 "BEGIN; UPDATE $t SET n = CASE k WHEN 2 THEN cq_block(2900, 1) ELSE 1 END;"
	send s1 "\\echo <<kk1_$t>>"
	wait_blocked cc_s1
	send s2 "INSERT INTO $t VALUES (1, 9) $conflict;"
	send s2 "\\echo <<kk2_$t>>"
	wait_blocked cc_s2 asserted
	waits="$(ctl_q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cc_s2' AND wait_event_type = 'Lock';")"
	send_wait sh "kk_u_$t" "SELECT pg_advisory_unlock(2900);"
	wait_sentinel s1 "kk1_$t"
	send_wait s1 "kk3_$t" "$end COMMIT;"
	wait_sentinel s2 "kk2_$t"
	KK_SEEN="$waits|$(violated s2 "${t}_u")|$(ctl_q "SELECT string_agg(k || ':' || n, ',' ORDER BY k, n) FROM $t;")"
}
KK_ALL=""
for am in pgcolumnar heap; do
	kept 1 "$am" "DELETE FROM s_kk_1_$am WHERE k = 1;"; KK_ALL="$KK_ALL$KK_SEEN  "
done
check "29 an INSERT waits for an UPDATE statement that kept the key, and succeeds when that transaction then deletes the row, as on heap (#2760)" \
	"$KK_ALL" "1|no|1:9,2:1  1|no|1:9,2:1  "
KK_ALL=""
for am in pgcolumnar heap; do
	kept 2 "$am" ""; KK_ALL="$KK_ALL$KK_SEEN  "
done
check "29 and it fails with 23505 only when that transaction commits with the key, as on heap (#2760)" \
	"$KK_ALL" "1|yes|1:1,2:1  1|yes|1:1,2:1  "
# ON CONFLICT DO NOTHING skipped its row at once, and with T1's row deleted the key was lost.
KK_ALL=""
for am in pgcolumnar heap; do
	kept 3 "$am" "DELETE FROM s_kk_3_$am WHERE k = 1;" "ON CONFLICT DO NOTHING"; KK_ALL="$KK_ALL$KK_SEEN  "
done
check "29 ON CONFLICT DO NOTHING waits for an UPDATE statement that kept the key, and inserts its row when that transaction then deletes the other, as on heap (#2760)" \
	"$KK_ALL" "1|no|1:9,2:1  1|no|1:9,2:1  "

# 30 (#2760, review of #2771): an INSERT under a deferrable constraint enters its key before it
# waits. So an UPDATE that keeps the key still takes the key's lock there: without it, T1's next
# UPDATE of the row met T2's entry and waited for T2 at commit, while T2 waited for T1 (40P01).
KK_ALL=""
for am in pgcolumnar heap; do
	kept 4 "$am" "UPDATE s_kk_4_$am SET n = n + 1 WHERE k = 1;" "" "DEFERRABLE INITIALLY DEFERRED"; KK_ALL="$KK_ALL$KK_SEEN  "
done
check "30 under a deferrable constraint, a transaction that updates a row twice and keeps its key does not deadlock with an INSERT of the key, which fails with 23505, as on heap (#2760)" \
	"$KK_ALL" "1|yes|1:2,2:1  1|yes|1:2,2:1  "

send s1 "\\q"
send s2 "\\q"
send sh "\\q"

pgc_summary
