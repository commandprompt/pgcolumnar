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
# Section 7 (#2523): the change is an online rewrite (compact_rewrite, recluster,
# merge_small_groups) that moved the row after a's snapshot. A rewrite is not a
# change to the row. Heap's control is a non-key UPDATE of the same live rows,
# so the same arms give heap's results there. Columnar raised 40001 until #2523.
# The chains run a non-key UPDATE before the rewrite, which moves both versions,
# or after it, or two non-key UPDATEs before a recluster, or UPDATE, recluster,
# UPDATE, recluster. A premise per rewrite shows it gave row 1 a new row number
# while a's snapshot was open.
#
# Usage:  test/rr_key_share.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/lib/postgresql/18/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
# rks_move(t, fn): on pgcolumnar the online rewrite fn; on heap, the control, a
# non-key UPDATE that gives every live row a new version
q "CREATE OR REPLACE FUNCTION rks_move(t regclass, fn text) RETURNS bigint LANGUAGE plpgsql AS \$\$
BEGIN
	IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
		EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 10', t);
		RETURN 0;
	END IF;
	IF fn = 'compact_rewrite' THEN RETURN pgcolumnar.compact_rewrite(t, 0.0); END IF;
	IF fn = 'recluster' THEN RETURN pgcolumnar.recluster(t, 'id'); END IF;
	RETURN pgcolumnar.merge_small_groups(t, 0.008);
END \$\$;" >/dev/null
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
# merge_small_groups leaves a group that some running snapshot does not see. Another
# session's, such as autovacuum's ANALYZE, can be older than the rows just inserted:
# wait until none is, for at most about 60 s (#2649).
older_snapshots_gone() {
	local x
	x="$(q "SELECT pg_current_xact_id()::xid;")"
	for _ in $(seq 1 600); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()
			AND pid <> pg_backend_pid()
			AND greatest(age(backend_xmin), age(backend_xid)) >= age('$x'::xid);")" = 0 ] && return
		sleep 0.1
	done
}
fresh() {	# fresh AM: parent rks_p (id key, v) with ids 1 to 10, child rks_c
	q "DROP TABLE IF EXISTS rks_c; DROP TABLE IF EXISTS rks_p;
	   CREATE TABLE rks_p (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	if [ "${FRESH:-}" = small ]; then
		# three small row groups, all-visible, for merge_small_groups
		[ "$1" = pgcolumnar ] && q "SELECT pgcolumnar.set_options('rks_p', stripe_row_limit => 1000);" >/dev/null
		q "INSERT INTO rks_p SELECT g, g FROM generate_series(1, 3) g;" >/dev/null
		q "INSERT INTO rks_p SELECT g, g FROM generate_series(4, 7) g;" >/dev/null
		q "INSERT INTO rks_p SELECT g, g FROM generate_series(8, 10) g;" >/dev/null
		q "VACUUM rks_p;" >/dev/null
		older_snapshots_gone
	else
		q "INSERT INTO rks_p SELECT g, g FROM generate_series(1, 10) g;" >/dev/null
	fi
	q "CREATE TABLE rks_c (pid int REFERENCES rks_p (id));" >/dev/null
}
# change SQL: each statement of SQL in its own transaction, as an online rewrite runs
change() {
	local st
	while IFS= read -r -d ';' st; do
		[ -n "${st//[[:space:]]/}" ] && q "$st" >/dev/null
	done <<<"$1;"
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
	change "$3"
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
# (or the change CHG names) and stays open; b runs BSTMT; a commits.
#   -> "<a's errors>|<b waited>|<b's errors>|<ids 1 and 11 left>"
# When a's own statement fails, b is not run and the rest reads "-".
carry() {
	begin "$1" "$2" "${CHG:-$NK}" "$3"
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
# after AM ISO: a inserts a child after the non-key UPDATE (or CHG) and commits;
# then b deletes the parent. -> "<a's errors>|<b's errors>|<ids 1 and 11 left>"
after() {
	begin "$1" "$2" "${CHG:-$NK}" "$CI"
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

# ---- 7. through an online rewrite (#2523) ------------------------------------------
# moved AM BEFORE MOVE: a holds a snapshot; BEFORE, then MOVE, commit -> moved if
# MOVE gave row 1 a new ctid, as the rewrite gives it a new row number
moved() {
	local n; n=$(( $(cat "$W/n") + 1 )); echo "$n" >"$W/n"; T="t$n"
	local c0 c1
	fresh "$1"
	[ "$(sync a "s$T")" = yes ] || echo "note: session a not ready" >&2
	send a "BEGIN ISOLATION LEVEL REPEATABLE READ;"
	send a "SELECT count(*) FROM rks_p \\g /dev/null"
	[ "$(sync a "m$T")" = yes ] || echo "note: session a timed out" >&2
	change "$2"
	c0="$(q "SELECT ctid FROM rks_p WHERE id = 1")"
	change "$3"
	c1="$(q "SELECT ctid FROM rks_p WHERE id = 1")"
	send a "ROLLBACK;"
	[ "$(sync a "e$T")" = yes ] || echo "note: session a timed out" >&2
	if [ -n "$c0" ] && [ -n "$c1" ] && [ "$c0" != "$c1" ]; then echo moved; else echo "not moved: $c0 $c1"; fi
}
GONE="DELETE FROM rks_p WHERE id BETWEEN 5 AND 10"
RW="$GONE; SELECT rks_move('rks_p', 'compact_rewrite')"
RC="$GONE; SELECT rks_move('rks_p', 'recluster')"
MG="SELECT rks_move('rks_p', 'merge_small_groups')"
UPD2="UPDATE rks_p SET v = v + 100 WHERE id IN (1, 2)"
UR="$UPD2; DELETE FROM rks_p WHERE id = 2 OR id BETWEEN 5 AND 10; SELECT rks_move('rks_p', 'compact_rewrite')"
RN="$RW; $NK"
# two non-key UPDATEs of row 1, then recluster: the follow passes a version
# whose fate is the second UPDATE's NOKEY (compact_rewrite does not reach it)
UUR="$NK; $NK; $GONE; SELECT rks_move('rks_p', 'recluster')"
# a non-key UPDATE, a recluster, a non-key UPDATE, a recluster (compact_rewrite
# leaves these rows where they are)
URUR="$NK; $RC; $NK; SELECT rks_move('rks_p', 'recluster')"

check "premise: with a's snapshot open, compact_rewrite gave row 1 a new row number" \
	"$(moved pgcolumnar "$GONE" "SELECT rks_move('rks_p', 'compact_rewrite')")" "moved"
check "premise: with a's snapshot open, recluster gave row 1 a new row number" \
	"$(moved pgcolumnar "$GONE" "SELECT rks_move('rks_p', 'recluster')")" "moved"
check "premise: with a's snapshot open, merge_small_groups gave row 1 a new row number" \
	"$(FRESH=small moved pgcolumnar "" "$MG")" "moved"
check "premise: with a's snapshot open, compact_rewrite after a non-key UPDATE moved the UPDATE's new version of row 1 too" \
	"$(moved pgcolumnar "$UPD2" "DELETE FROM rks_p WHERE id = 2 OR id BETWEEN 5 AND 10; SELECT rks_move('rks_p', 'compact_rewrite')")" "moved"

for ISO in "REPEATABLE READ" "SERIALIZABLE"; do
	for AM in heap pgcolumnar; do
		if [ "$AM" = heap ]; then H="heap control: "; C="heap control: "; else H=""; C="control: "; fi

		check "${H}at $ISO, FOR KEY SHARE of a row another session's committed compact_rewrite moved returns the row" \
			"$(lock "$AM" "$ISO" "$RW" "$KS")" "1|none"
		check "${H}at $ISO, FOR KEY SHARE of a row another session's committed recluster moved returns the row" \
			"$(lock "$AM" "$ISO" "$RC" "$KS")" "1|none"
		check "${H}at $ISO, FOR KEY SHARE of a row another session's committed merge_small_groups moved returns the row" \
			"$(FRESH=small lock "$AM" "$ISO" "$MG" "$KS")" "1|none"
		check "${H}at $ISO, a child INSERT after another session's committed compact_rewrite moved the parent row commits" \
			"$(child "$AM" "$ISO" "$RW")" "none|1"
		check "${H}at $ISO, after FOR KEY SHARE of a row a committed compact_rewrite moved, another session's DELETE of the row waits for the locker and then deletes it" \
			"$(CHG="$RW" carry "$AM" "$ISO" "$KS" "$DEL;")" "none|waits|none|"
		check "${H}at $ISO, after FOR KEY SHARE of a row a committed compact_rewrite moved, another session's key UPDATE of the row waits for the locker and then updates it" \
			"$(CHG="$RW" carry "$AM" "$ISO" "$KS" "$KEYUPD;")" "none|waits|none|11"
		check "${H}at $ISO, after FOR KEY SHARE of a row a committed compact_rewrite moved, another session's non-key UPDATE of the row does not wait" \
			"$(CHG="$RW" carry "$AM" "$ISO" "$KS" "UPDATE rks_p SET v = 0 WHERE id = 1;")" "none|nowait|none|1"
		check "${H}at $ISO, after a child INSERT past a committed compact_rewrite of the parent commits, another session's DELETE of the parent fails 23503" \
			"$(CHG="$RW" after "$AM" "$ISO")" "none|23503|1"
		check "${H}at $ISO, a DELETE of the parent started before a child INSERT past a committed compact_rewrite of it commits waits, then fails 23503" \
			"$(CHG="$RW" carry "$AM" "$ISO" "$CI" "$DEL;")" "none|waits|23503|1"

		# the chains: a non-key UPDATE, then a rewrite that moves both versions; a
		# rewrite, then a non-key UPDATE of the moved row
		check "${H}at $ISO, FOR KEY SHARE after a committed non-key UPDATE and then a compact_rewrite that moved both versions returns the old row" \
			"$(lock "$AM" "$ISO" "$UR" "$KS")" "1|none"
		check "${H}at $ISO, after FOR KEY SHARE past a non-key UPDATE and then a compact_rewrite, another session's DELETE of the row waits for the locker" \
			"$(CHG="$UR" carry "$AM" "$ISO" "$KS" "$DEL;")" "none|waits|none|"
		check "${H}at $ISO, FOR KEY SHARE after a committed compact_rewrite and then a non-key UPDATE of the moved row returns the old row" \
			"$(lock "$AM" "$ISO" "$RN" "$KS")" "1|none"
		check "${H}at $ISO, after FOR KEY SHARE past a compact_rewrite and then a non-key UPDATE, another session's DELETE of the row waits for the locker" \
			"$(CHG="$RN" carry "$AM" "$ISO" "$KS" "$DEL;")" "none|waits|none|"
		check "${H}at $ISO, FOR KEY SHARE after two committed non-key UPDATEs and then a recluster returns the old row" \
			"$(lock "$AM" "$ISO" "$UUR" "$KS")" "1|none"
		check "${H}at $ISO, after FOR KEY SHARE past two non-key UPDATEs and then a recluster, another session's DELETE of the row waits for the locker" \
			"$(CHG="$UUR" carry "$AM" "$ISO" "$KS" "$DEL;")" "none|waits|none|"
		check "${H}at $ISO, FOR KEY SHARE after a non-key UPDATE, a recluster, a non-key UPDATE and a recluster returns the old row" \
			"$(lock "$AM" "$ISO" "$URUR" "$KS")" "1|none"

		# controls: these conflict with the lock on heap too
		check "${C}at $ISO, FOR SHARE of a row another session's committed compact_rewrite moved raises 40001" \
			"$(lock "$AM" "$ISO" "$RW" "$SH")" "|40001"
		check "${C}at $ISO, FOR KEY SHARE after a committed compact_rewrite and then a key UPDATE of the moved row raises 40001" \
			"$(lock "$AM" "$ISO" "$RW; $KEYUPD" "$KS")" "|40001"
		check "${C}at $ISO, FOR KEY SHARE after a committed compact_rewrite and then a DELETE of the moved row raises 40001" \
			"$(lock "$AM" "$ISO" "$RW; $DEL" "$KS")" "|40001"
	done
done

send a "\\q"
send b "\\q"
exec {AFD}>&-
exec {BFD}>&-
wait "$APID" "$BPID" 2>/dev/null
check "no backend was terminated by a signal" \
	"$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
