#!/usr/bin/env bash
#
# FOR KEY SHARE at REPEATABLE READ and SERIALIZABLE, on a row another session
# changed after the snapshot with a committed non-key UPDATE (#2526). A key
# share lock does not conflict with a non-key UPDATE, so heap locks the version
# the snapshot sees, returns it, and carries the lock to the row's new version
# (heap_lock_updated_tuple). A foreign-key check of a child INSERT takes the
# same lock and succeeds. Columnar raised 40001 for both until #2526.
#
# Session a holds the snapshot and takes the lock. The change commits from a
# third connection. Session b then runs a DELETE or UPDATE against the new
# version while a is still open. Heap makes b's DELETE and key UPDATE wait for
# a, and lets b's non-key UPDATE through. After a's child INSERT, b's DELETE of
# the parent fails 23503, whether b starts before or after a commits.
#
# Controls that raise 40001 on both: the concurrent change was a key UPDATE or
# a DELETE, or the lock is FOR SHARE. READ COMMITTED controls lock the new
# version on both. Every expected value was measured on heap first.
#
# Usage:  test/rr_key_share.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/lib/postgresql/18/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

# ---- two sessions over fifos ---------------------------------------------------------
W="$PGC_WORKDIR/rks"
mkdir -p "$W" && chmod 777 "$W"
mkfifo "$W/a.in" "$W/b.in"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
	-qAtX -v VERBOSITY=sqlstate <"$W/a.in" >"$W/a.out" 2>&1 &
APID=$!
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
	-qAtX -v VERBOSITY=sqlstate <"$W/b.in" >"$W/b.out" 2>&1 &
BPID=$!
exec {AFD}>"$W/a.in"
exec {BFD}>"$W/b.in"
send() {	# send a|b SQL
	if [ "$1" = a ]; then printf '%s\n' "$2" >&"$AFD"; else printf '%s\n' "$2" >&"$BFD"; fi
}
send a "SET application_name = 'rks_a'; SET statement_timeout = '60s';"
send b "SET application_name = 'rks_b'; SET statement_timeout = '60s';"
# seen S TAG: the session has printed the tag -> 0
seen() { grep -q "^<<$2>>\$" "$W/$1.out" 2>/dev/null; }
# sync S TAG: wait until session S has run everything sent so far -> yes|timeout
sync() {
	local i
	send "$1" "\\echo <<$2>>"
	for i in $(seq 1 600); do
		seen "$1" "$2" && { echo yes; return; }
		sleep 0.1
	done
	echo timeout
}
# errors S TAG0 TAG1: session S's error SQLSTATEs between two tags, or none
errors() {
	local e
	e="$(sed -n "/^<<$2>>\$/,/^<<$3>>\$/p" "$W/$1.out" | sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' | tr '\n' ',' | sed 's/,$//')"
	echo "${e:-none}"
}
# rowsout S TAG0 TAG1: session S's non-error output lines between two tags
rowsout() {
	sed -n "/^<<$2>>\$/,/^<<$3>>\$/p" "$W/$1.out" | grep -v '^<<' | grep -v '^ERROR:' | tr '\n' ',' | sed 's/,$//'
}
# waiting: does session b wait on a lock? Bounded; stops early when b finished.
waiting() {	# waiting TAG -> waits|nowait
	local i
	for i in $(seq 1 100); do
		[ "$(q "SELECT wait_event_type FROM pg_stat_activity WHERE application_name = 'rks_b'")" = Lock ] && { echo waits; return; }
		seen b "$1" && { echo nowait; return; }
		sleep 0.1
	done
	echo nowait
}

# Each scenario runs in a command substitution, a subshell, so its tag counter
# lives in a file: a variable would restart at every scenario and repeat tags.
echo 0 >"$W/n"
fresh() {	# fresh AM: parent rks_p (id key, v) with ids 1 to 10, child rks_c
	q "DROP TABLE IF EXISTS rks_c; DROP TABLE IF EXISTS rks_p;
	   CREATE TABLE rks_p (id int PRIMARY KEY, v int) USING $1;
	   INSERT INTO rks_p SELECT g, g FROM generate_series(1, 10) g;
	   CREATE TABLE rks_c (pid int REFERENCES rks_p (id));" >/dev/null
}
# begin AM ISO CHANGE STMT: session a takes its snapshot, CHANGE commits, a runs
# STMT. Sets T (this scenario's tag), AOUT (a's rows) and AERR (a's SQLSTATEs).
begin() {
	local n; n=$(( $(cat "$W/n") + 1 )); echo "$n" >"$W/n"; T="t$n"
	fresh "$1"
	[ "$(sync a "s$T")" = yes ] || echo "note: session a not ready" >&2
	send a "BEGIN ISOLATION LEVEL $2;"
	send a "SELECT count(*) FROM rks_p \\g /dev/null"
	[ "$(sync a "m$T")" = yes ] || echo "note: session a timed out" >&2
	q "$3" >/dev/null
	send a "$4"
	[ "$(sync a "x$T")" = yes ] || echo "note: session a timed out" >&2
	AOUT="$(rowsout a "m$T" "x$T")"
	AERR="$(errors a "m$T" "x$T")"
}
NK="UPDATE rks_p SET v = v + 100 WHERE id = 1"
KEYUPD="UPDATE rks_p SET id = 11 WHERE id = 1"
DEL="DELETE FROM rks_p WHERE id = 1"
KS="SELECT v FROM rks_p WHERE id = 1 FOR KEY SHARE;"
SH="SELECT v FROM rks_p WHERE id = 1 FOR SHARE;"
CI="INSERT INTO rks_c VALUES (1);"

# lock AM ISO CHANGE STMT -> "<a's rows>|<a's errors, through COMMIT>"
lock() {
	begin "$@"
	send a "COMMIT;"
	[ "$(sync a "e$T")" = yes ] || echo "note: session a timed out" >&2
	echo "$AOUT|$(errors a "m$T" "e$T")"
}
# child AM ISO CHANGE -> "<a's errors, through COMMIT>|<child rows after>"
child() {
	begin "$1" "$2" "$3" "$CI"
	send a "COMMIT;"
	[ "$(sync a "e$T")" = yes ] || echo "note: session a timed out" >&2
	echo "$(errors a "m$T" "e$T")|$(q "SELECT count(*) FROM rks_c")"
}
# carry AM ISO ASTMT BSTMT: a locks (or inserts a child) after the non-key UPDATE
# and stays open; b runs BSTMT; a commits.
#   -> "<a's errors>|<b waited>|<b's errors>|<ids 1 and 11 left>"
# When a's own statement fails, b is not run and the rest reads "-".
carry() {
	begin "$1" "$2" "$NK" "$3"
	if [ "$AERR" != none ]; then
		send a "ROLLBACK;"
		[ "$(sync a "e$T")" = yes ] || echo "note: session a timed out" >&2
		echo "$AERR|-|-|-"; return
	fi
	send b "\\echo <<b$T>>"
	send b "$4"
	send b "\\echo <<y$T>>"
	local w; w="$(waiting "y$T")"
	send a "COMMIT;"
	[ "$(sync a "e$T")" = yes ] || echo "note: session a timed out" >&2
	[ "$(sync b "z$T")" = yes ] || echo "note: session b timed out" >&2
	echo "$(errors a "m$T" "e$T")|$w|$(errors b "b$T" "z$T")|$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '') FROM rks_p WHERE id IN (1, 11)")"
}
# after AM ISO: a inserts a child after the non-key UPDATE and commits; then b
# deletes the parent. -> "<a's errors>|<b's errors>|<ids 1 and 11 left>"
after() {
	begin "$1" "$2" "$NK" "$CI"
	send a "COMMIT;"
	[ "$(sync a "e$T")" = yes ] || echo "note: session a timed out" >&2
	local ae; ae="$(errors a "m$T" "e$T")"
	[ "$ae" != none ] && { echo "$ae|-|-"; return; }
	send b "\\echo <<b$T>>"
	send b "$DEL;"
	[ "$(sync b "z$T")" = yes ] || echo "note: session b timed out" >&2
	echo "$ae|$(errors b "b$T" "z$T")|$(q "SELECT coalesce(string_agg(id::text, ',' ORDER BY id), '') FROM rks_p WHERE id IN (1, 11)")"
}

for ISO in "REPEATABLE READ" "SERIALIZABLE"; do
	for AM in heap pgcolumnar; do
		if [ "$AM" = heap ]; then H="heap control: "; C="heap control: "; else H=""; C="control: "; fi

		# ---- 1. FOR KEY SHARE returns the version the snapshot sees -----------------
		check "${H}at $ISO, FOR KEY SHARE after another session's committed non-key UPDATE returns the old row" \
			"$(lock "$AM" "$ISO" "$NK" "$KS")" "1|none"

		# ---- 2. the foreign-key check of a child INSERT ------------------------------
		check "${H}at $ISO, a child INSERT after another session's committed non-key UPDATE of the parent commits" \
			"$(child "$AM" "$ISO" "$NK")" "none|1"

		# ---- 3. the lock is carried to the new version -------------------------------
		check "${H}at $ISO, after that FOR KEY SHARE, another session's DELETE of the row waits for the locker and then deletes it" \
			"$(carry "$AM" "$ISO" "$KS" "$DEL;")" "none|waits|none|"
		check "${H}at $ISO, after that FOR KEY SHARE, another session's key UPDATE of the row waits for the locker and then updates it" \
			"$(carry "$AM" "$ISO" "$KS" "$KEYUPD;")" "none|waits|none|11"
		check "${H}at $ISO, after that FOR KEY SHARE, another session's non-key UPDATE of the row does not wait" \
			"$(carry "$AM" "$ISO" "$KS" "UPDATE rks_p SET v = 0 WHERE id = 1;")" "none|nowait|none|1"

		# ---- 4. the child row protects its parent ------------------------------------
		check "${H}at $ISO, after that child INSERT commits, another session's DELETE of the parent fails 23503" \
			"$(after "$AM" "$ISO")" "none|23503|1"
		check "${H}at $ISO, a DELETE of the parent started before that child INSERT commits waits, then fails 23503" \
			"$(carry "$AM" "$ISO" "$CI" "$DEL;")" "none|waits|23503|1"

		# ---- 5. controls: these conflict with the lock on heap too -------------------
		check "${C}at $ISO, FOR KEY SHARE after another session's committed key UPDATE raises 40001" \
			"$(lock "$AM" "$ISO" "$KEYUPD" "$KS")" "|40001"
		check "${C}at $ISO, FOR KEY SHARE after another session's committed DELETE raises 40001" \
			"$(lock "$AM" "$ISO" "$DEL" "$KS")" "|40001"
		check "${C}at $ISO, FOR SHARE after another session's committed non-key UPDATE raises 40001" \
			"$(lock "$AM" "$ISO" "$NK" "$SH")" "|40001"
		check "${C}at $ISO, a child INSERT after another session's committed key UPDATE of the parent raises 40001" \
			"$(child "$AM" "$ISO" "$KEYUPD")" "40001|0"
	done
done

# ---- 6. READ COMMITTED: the lock takes the new version, on both --------------------
for AM in heap pgcolumnar; do
	if [ "$AM" = heap ]; then H="heap control: "; C="heap control: "; else H=""; C="control: "; fi
	check "${C}at READ COMMITTED, FOR KEY SHARE after another session's committed non-key UPDATE returns the new row" \
		"$(lock "$AM" "READ COMMITTED" "$NK" "$KS")" "101|none"
	check "${C}at READ COMMITTED, a child INSERT after another session's committed non-key UPDATE of the parent commits" \
		"$(child "$AM" "READ COMMITTED" "$NK")" "none|1"
done

send a "\\q"
send b "\\q"
exec {AFD}>&-
exec {BFD}>&-
wait "$APID" "$BPID" 2>/dev/null
check "no backend was terminated by a signal" \
	"$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
