#!/usr/bin/env bash
#
# Online rewrites and row locks (#2095 step 5, design/ISSUE_2095_ROW_LOCKING.md
# section 7, "Step 5: pins and the carried record"). A rewrite must not move a row
# that a running transaction holds a row lock on, nor a row whose carried record
# still names a running KeyShare holder. merge_small_groups and expire skip such a
# group; compact_rewrite skips a group whose moved row has a live record. Lazy VACUUM
# takes no pin, and an arm checks why it needs none.
#
# compact_rewrite's and recluster's own pin arms, and the escalated storage's, are in
# test/row_locking.sh and test/row_locking_conc.sh.
#
# Usage:  test/row_lock_pin.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_row_lock_pin.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

# small3 NAME: three row groups of 300 rows, one INSERT each, under a stripe row limit of
# 1000, so each is below merge_small_groups' half and any two of them reach it. Rows
# 1..600 are ten days old and rows 601..900 are new, with a retention of one day on ts.
small3() {
	local t="$1"
	psql_run "DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000, ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
	psql_run "INSERT INTO $t SELECT g, 0, now() - interval '10 days' FROM generate_series(1, 300) g;" >/dev/null
	psql_run "INSERT INTO $t SELECT g, 0, now() - interval '10 days' FROM generate_series(301, 600) g;" >/dev/null
	psql_run "INSERT INTO $t SELECT g, 0, now() FROM generate_series(601, 900) g;" >/dev/null
	psql_run "VACUUM $t;" >/dev/null
	return 0
}
# fresh NAME [AM]: 3000 rows, a primary key on id; under pgcolumnar (the default), row
# groups of 1000
fresh() {
	local t="$1" am="${2:-pgcolumnar}"
	psql_run "DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $t (id int PRIMARY KEY, v int) USING $am;" >/dev/null
	[ "$am" = pgcolumnar ] && psql_run "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO $t SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	return 0
}
# qt SQL -> q with a 10 s statement_timeout, so a verb that waited for a held lock fails
# with 57014 rather than hanging the suite
qt() {
	env PGOPTIONS='-c statement_timeout=10s' PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate -c "$1" 2>&1 | sed 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/'
}
groups() { q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('$1')"; }
ctid() { q "SELECT ctid FROM $1 WHERE id = $2"; }
# q_state SQL -> SQL in a transaction with a 2 s lock_timeout, rolled back: its SQLSTATE, or ok
q_state() {
	local out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-qAtX -v VERBOSITY=sqlstate -c "BEGIN; SET LOCAL lock_timeout = '2s'; $1; ROLLBACK;" 2>&1)"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
	else
		echo ok
	fi
}
# ---- sessions over fifos ------------------------------------------------------------
W="$PGC_WORKDIR/rp"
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
	printf '%s\n' "SET application_name = 'rp_$1'; SET statement_timeout = '30s';" >&"$fd"
}
send() { printf '%s\n' "$2" >&"${SFD[$1]}"; }
seen() { grep -q "^<<$2>>\$" "$W/$1.out" 2>/dev/null; }
sess_sync() {
	local i
	send "$1" "\\echo <<$2>>"
	for i in $(seq 1 600); do
		seen "$1" "$2" && { echo yes; return; }
		sleep 0.1
	done
	echo timeout
}
since() {
	local out last
	out="$(sed -n "/^<<$2>>\$/,\$p" "$W/$1.out" | grep -v '^<<')"
	if grep -q '^ERROR:' <<<"$out"; then
		sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' <<<"$out" | head -1
	else
		last="$(grep -v '^$' <<<"$out" | tail -1)"
		if [ -n "$last" ]; then echo "ok:$last"; else echo ok; fi
	fi
}
observe() {
	local i got=""
	for i in $(seq 1 400); do
		seen "$1" "$2" && { echo none; return; }
		got="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rp_$1' AND NOT l.granted")"
		[ "${got:-0}" -gt 0 ] && { echo waits; return; }
		sleep 0.05
	done
	echo timeout
}
sess_open a
sess_open b
sess_open c
N=0

# ---- premises: each verb does its work when no row is locked ---------------------------
small3 pm
check "premise: merge_small_groups merges the three small groups when no row is locked" \
	"$(q "SELECT pgcolumnar.merge_small_groups('pm')")" "3"
small3 pe
check "premise: expire retires the two old groups when no row is locked" \
	"$(q "SELECT pgcolumnar.expire('pe')")" "2"

# ---- merge_small_groups and expire skip a locked row's group ---------------------------
# a holds FOR SHARE on row 1 while merge_small_groups runs (NOGROUPPIN).
# -> "<groups retired>|<row 1 kept or moved>|<row 601 kept or moved>"
mergelock() {
	local t="ms" c1 c2 r
	small3 "$t"
	c1="$(ctid $t 1)"; c2="$(ctid $t 601)"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR SHARE;"
	sess_sync a "msa" >/dev/null
	r="$(qt "SELECT pgcolumnar.merge_small_groups('$t')" 2>&1)"
	send a "ROLLBACK;"
	sess_sync a "msb" >/dev/null
	[ "$(ctid $t 1)" = "$c1" ] && c1=kept || c1=moved
	[ "$(ctid $t 601)" = "$c2" ] && c2=kept || c2=moved
	echo "$r|$c1|$c2"
}
check "merge_small_groups skips the row group of a row held FOR SHARE, and merges the others" \
	"$(mergelock)" "2|kept|moved"

# a holds FOR SHARE on row 301, in the middle group. Dropping that group splits the run
# into two single groups, each too small to merge alone, so nothing is merged (NOREPLAN).
# -> "<groups retired>|<row 1 kept or moved>|<row 601 kept or moved>"
mergesplit() {
	local t="mx" c1 c2 r
	small3 "$t"
	c1="$(ctid $t 1)"; c2="$(ctid $t 601)"
	send a "BEGIN; SELECT v FROM $t WHERE id = 301 FOR SHARE;"
	sess_sync a "mxa" >/dev/null
	r="$(qt "SELECT pgcolumnar.merge_small_groups('$t')" 2>&1)"
	send a "ROLLBACK;"
	sess_sync a "mxb" >/dev/null
	[ "$(ctid $t 1)" = "$c1" ] && c1=kept || c1=moved
	[ "$(ctid $t 601)" = "$c2" ] && c2=kept || c2=moved
	echo "$r|$c1|$c2"
}
check "merge_small_groups merges nothing when the locked row's group splits its run into two groups each too small alone" \
	"$(mergesplit)" "0|kept|kept"

# a holds FOR KEY SHARE on row 1 while expire runs (NOEXPIREPIN).
# -> "<groups retired>|<rows with id 1>|<rows with id 301>"
expirelock() {
	local t="el" r
	small3 "$t"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "ela" >/dev/null
	r="$(qt "SELECT pgcolumnar.expire('$t')" 2>&1)"
	send a "ROLLBACK;"
	sess_sync a "elb" >/dev/null
	echo "$r|$(q "SELECT count(*) FROM $t WHERE id = 1")|$(q "SELECT count(*) FROM $t WHERE id = 301")"
}
check "expire keeps the row group of a row held FOR KEY SHARE past its retention, and retires the other old group" \
	"$(expirelock)" "1|1|0"

# The other order: the expire is open when the locker comes. A row lock tells from the
# group's lock that no writer is open (#2712), and expire takes no such lock. Its pin
# is what the locker meets (LOCKERNOPIN).
# -> "held:<NOWAIT> skip:<rows SKIP LOCKED returned> young:<NOWAIT> after:<NOWAIT>"
expireopen() {
	local t="eo" h s y
	small3 "$t"
	send a "BEGIN; SELECT pgcolumnar.expire('$t');"
	sess_sync a "eoa" >/dev/null
	h="$(q_state "SELECT v FROM $t WHERE id = 1 FOR UPDATE NOWAIT")"
	s="$(q "SELECT count(*) FROM (SELECT v FROM $t WHERE id = 1 FOR UPDATE SKIP LOCKED) x")"
	y="$(q_state "SELECT v FROM $t WHERE id = 601 FOR UPDATE NOWAIT")"
	send a "ROLLBACK;"
	sess_sync a "eob" >/dev/null
	echo "held:$h skip:$s young:$y after:$(q_state "SELECT v FROM $t WHERE id = 1 FOR UPDATE NOWAIT")"
}
check "while an expire is still open, FOR UPDATE NOWAIT of a row in a group it retired fails and SKIP LOCKED skips the row, a row in the young group can be locked, and so can the first once the expire rolls back" \
	"$(expireopen)" "held:55P03 skip:0 young:ok after:ok"

# ---- a moved row's carried record (finding 10) -----------------------------------------
# a holds FOR KEY SHARE on row 1. A non-key UPDATE of rows 1 and 2 commits, so row 1's
# new version carries a's lock in its record, in a new group with row 2's new version.
# Row 2 is deleted, so compact_rewrite would rewrite that group and move row 1. It
# must skip it while a runs (NORECORDSKIP), and a DELETE of row 1 waits for a. Once a
# has ended, the record pins nothing and the rewrite moves row 1 (RECORDPINSFOREVER).
# -> "live:<row 1 kept or moved>|del:<DELETE> ended:<row 1 kept or moved>"
record() {
	local t="rr" c l d e
	fresh "$t"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "rra" >/dev/null
	q "UPDATE $t SET v = 5 WHERE id IN (1, 2)" >/dev/null
	q "DELETE FROM $t WHERE id = 2" >/dev/null
	c="$(ctid $t 1)"
	qt "SELECT pgcolumnar.compact_rewrite('$t', 0.0)" >/dev/null 2>&1
	[ "$(ctid $t 1)" = "$c" ] && l=kept || l=moved
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "COMMIT;"
	sess_sync a "rrb" >/dev/null
	c="$(ctid $t 1)"
	q "SELECT pgcolumnar.compact_rewrite('$t', 0.0)" >/dev/null 2>&1
	[ "$(ctid $t 1)" = "$c" ] && e=kept || e=moved
	echo "live:$l|del:$d ended:$e"
}
check "compact_rewrite skips the row group of a row whose carried record names a running FOR KEY SHARE, a DELETE of that row waits for it, and once it ends the rewrite moves the row" \
	"$(record)" "live:kept|del:55P03 ended:moved"

# ---- a follow pins the new version's group (step 5 review, B1) --------------------------
# b's non-key UPDATE of rows 1..10 is open when a takes FOR KEY SHARE on row 1, so a
# follows the pointer to row 1's new version (K2). b commits. Rows 2..10 are deleted, so
# compact_rewrite would rewrite the new version's group. a's lock on the new version must
# stand: a DELETE of row 1 waits for a (FOLLOWNOPIN).
# -> "a:<a's lock> del:<DELETE>"
followpin() {
	local t="fp" ao rw d
	fresh "$t"
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id BETWEEN 1 AND 10;"
	sess_sync b "fpb" >/dev/null
	send a "\\echo <<fpa>>"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "fpa2" >/dev/null
	ao="$(since a "fpa")"
	send b "COMMIT;"
	sess_sync b "fpb2" >/dev/null
	q "DELETE FROM $t WHERE id BETWEEN 2 AND 10 OR id BETWEEN 2001 AND 2900" >/dev/null
	rw="$(qt "SELECT pgcolumnar.compact_rewrite('$t', 0.0)")"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "fpa3" >/dev/null
	echo "a:$ao rw:$rw del:$d"
}
check "a FOR KEY SHARE that followed an open non-key UPDATE pins only the new version's group: once the UPDATE commits, compact_rewrite rewrites another group, and a DELETE of the new version waits" \
	"$(followpin)" "a:ok:0 rw:1 del:55P03"

# poll until the session holds N row tags (class 114) and waits in a hold point
in_hold_tags() {
	local i got
	for i in $(seq 1 200); do
		got="$(q "SELECT count(*) FROM pg_stat_activity a WHERE a.application_name = 'rp_$1' AND a.wait_event_type = 'Extension' AND (SELECT count(*) FROM pg_locks l WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 114) = $2")"
		[ "${got:-0}" -gt 0 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}

# poll until the session waits in a hold point (an Extension wait)
in_hold() {
	local i got
	for i in $(seq 1 200); do
		got="$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rp_$1' AND wait_event_type = 'Extension'")"
		[ "${got:-0}" -gt 0 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}

# The same while b's new versions are still in b's buffer, so no snapshot shows their
# group: c holds FOR KEY SHARE on row 3000, so b's UPDATE captures holders, and b pauses
# for pgcolumnar.row_lock_hold_ms in the capture, after its pointer. a follows the
# pointer to row 1's buffered new version and takes the storage pin. The table has no
# index, so b pauses nowhere else (NOFALLBACK). When a's lock returns, a holds the
# storage pin (class 117) and b is still in its hold (review N2).
# -> "hold:<b paused> a:<a's lock> spin:<a's storage pins> bstill:<b in its hold>
#     rw:<groups rewritten> del:<DELETE>"
followbuf() {
	local t="fb" h ao sp bh rw d
	psql_run "DROP TABLE IF EXISTS $t CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $t (id int, v int) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('$t', stripe_row_limit => 1000); INSERT INTO $t SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	send c "BEGIN; SELECT v FROM $t WHERE id = 3000 FOR KEY SHARE;"
	sess_sync c "fbc" >/dev/null
	send b "SET pgcolumnar.row_lock_hold_ms = 3000; BEGIN; UPDATE $t SET v = 5 WHERE id IN (1, 2);"
	h="$(in_hold b)"
	send a "\\echo <<fba>>"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "fba2" >/dev/null
	ao="$(since a "fba")"
	sp="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_a' AND l.locktype = 'advisory' AND l.objsubid = 117")"
	bh="$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rp_b' AND wait_event_type = 'Extension'")"
	sess_sync b "fbb" >/dev/null
	send b "COMMIT; RESET pgcolumnar.row_lock_hold_ms;"
	sess_sync b "fbb2" >/dev/null
	send c "ROLLBACK;"
	sess_sync c "fbc2" >/dev/null
	q "DELETE FROM $t WHERE id = 2" >/dev/null
	rw="$(qt "SELECT pgcolumnar.compact_rewrite('$t', 0.0)")"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "fba3" >/dev/null
	echo "hold:$h a:$ao spin:$sp bstill:$bh rw:$rw del:$d"
}
check "a FOR KEY SHARE that followed a non-key UPDATE's new version while it was still buffered keeps a rewrite off it, and a DELETE of it waits" \
	"$(followbuf)" "hold:yes a:ok:0 spin:1 bstill:1 rw:0 del:55P03"

# ---- the follow pins, then checks (step 5 review, B2; #2522) ------------------------------
# b's non-key UPDATE of rows 1..10 is open. a locks row 1 FOR KEY SHARE, or a child
# INSERT's foreign-key check does, and pauses at the pin hold twice: before row 1's pin,
# then before the follow's pin on row 1's new version. The premise picks the second: a
# holds both tags. Meanwhile b commits, rows 2..10 are deleted, and an online rewrite,
# compact_rewrite or recluster, moves the new version. merge_small_groups cannot: it
# moves only a group committed before every running snapshot, and a's statement took its
# snapshot before b committed. a must not keep a lock on the row number the rewrite
# retired (FOLLOWNOCHECK). Since #2522 it follows the rewrite's map to the moved
# version, as heap's chain walk locks the version in place, and is granted: a DELETE of
# row 1 then waits for a (FOLLOWMAP40001). Heap's control is a non-key UPDATE of row 1 in
# the rewrite's place, which moves the row to a new version too. Heap has no hold point,
# so its "hold" is "-", and b commits once a's statement has returned.
# a gives back what it took on the retired row number, a storage pin (class 117) since no
# group holds that number, so a holds none once granted (FOLLOWMAPKEEPSPIN), and the
# fresh row tag it took on that number (FOLLOWMAPKEEPTAG): a holds two row tags (class
# 114), row 1's and the moved row's, where keeping the retired one makes three. Heap
# takes no advisory locks, so its counts are 0.
# -> "hold:<a in the follow's hold, or - on heap> rw:<row 1 moved|stayed> a:<a's outcome>
#     spin:<a's storage pins> tags:<a's row tags> del:<DELETE> [orphans:<child rows without a parent>]"
followcheck() {
	local t="$1" am="$2" verb="$3" fk="${4:-}" iso="${5:-}" chg="${6:-}" h="-" rw ao sp tg d c0 o="" beg="BEGIN;"
	local cur=""
	[ "$iso" = rr ] && beg="BEGIN ISOLATION LEVEL REPEATABLE READ;"
	{ [ "$am:$iso" = heap:rr ] && [ "$fk" != fk ]; } && cur=y
	[ "$am:$chg" = heap:nokey ] && cur=y
	fresh "$t" "$am"
	[ "$fk" = fk ] && psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id));" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id BETWEEN 1 AND 10;"
	sess_sync b "${t}b" >/dev/null
	send a "\\echo <<${t}a>>"
	if [ -n "$cur" ] && [ "$fk" = fk ]; then
		send a "$beg DECLARE ${t}k CURSOR FOR SELECT 1 FROM ONLY $t x WHERE id = 1 FOR KEY SHARE OF x;"
	elif [ "$fk" = fk ]; then
		send a "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'pin'; $beg INSERT INTO ${t}_c VALUES (1);"
	elif [ -n "$cur" ]; then
		send a "$beg DECLARE ${t}k CURSOR FOR SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	else
		send a "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'pin'; $beg SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	fi
	if [ "$am" = pgcolumnar ]; then h="$(in_hold_tags a 2)"; else sess_sync a "${t}a1" >/dev/null; fi
	send b "COMMIT;"
	sess_sync b "${t}b2" >/dev/null
	if [ "$chg" = nokey ]; then
		q "DELETE FROM $t WHERE id BETWEEN 2 AND 9" >/dev/null
		q "UPDATE $t SET v = 7 WHERE id = 1" >/dev/null
		c0="$(ctid $t 10)"
	else
		q "DELETE FROM $t WHERE id BETWEEN 2 AND 10" >/dev/null
		c0="$(ctid $t 1)"
	fi
	case "$am:$verb:$chg" in
		heap:*:nokey) ;;
		heap:*) q "UPDATE $t SET v = v WHERE id = 1" >/dev/null ;;
		*:compact_rewrite:*) qt "SELECT pgcolumnar.compact_rewrite('$t', 0.0)" >/dev/null ;;
		*:recluster:*) qt "SELECT pgcolumnar.recluster('$t', 'v', 'id')" >/dev/null ;;
	esac
	if [ "$am:$chg" = heap:nokey ]; then
		rw=-
	elif [ "$chg" = nokey ]; then
		[ "$(ctid $t 10)" = "$c0" ] && rw=stayed || rw=moved
	else
		[ "$(ctid $t 1)" = "$c0" ] && rw=stayed || rw=moved
	fi
	if [ -n "$cur" ] && [ "$fk" = fk ]; then
		send a "FETCH ${t}k \\g /dev/null"
		send a "INSERT INTO ${t}_c VALUES (1);"
	elif [ -n "$cur" ]; then
		send a "FETCH ${t}k;"
	fi
	sess_sync a "${t}a2" >/dev/null
	ao="$(since a "${t}a")"
	sp="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_a' AND l.locktype = 'advisory' AND l.objsubid = 117")"
	tg="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_a' AND l.locktype = 'advisory' AND l.objsubid = 114")"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "${t}a3" >/dev/null
	[ "$fk" = fk ] && o=" orphans:$(q "SELECT count(*) FROM ${t}_c c WHERE NOT EXISTS (SELECT 1 FROM $t p WHERE p.id = c.pid)")"
	echo "hold:$h rw:$rw a:$ao spin:$sp tags:$tg del:$d$o"
}
check "heap control: a FOR KEY SHARE that followed an open non-key UPDATE is granted, and a DELETE waits after the UPDATE commits and another non-key UPDATE moves the new version" \
	"$(followcheck fch heap -)" "hold:- rw:moved a:ok:0 spin:0 tags:0 del:55P03"
check "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version follows the rewrite's map and is granted at READ COMMITTED, and a DELETE waits" \
	"$(followcheck fc pgcolumnar compact_rewrite)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits and recluster moves the new version follows the rewrite's map and is granted at READ COMMITTED, and a DELETE waits" \
	"$(followcheck fcr pgcolumnar recluster)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "heap control: a child INSERT whose foreign-key check followed an open non-key UPDATE succeeds, and a DELETE of the parent waits after the UPDATE commits and another non-key UPDATE moves the new version" \
	"$(followcheck fchk heap - fk)" "hold:- rw:moved a:ok spin:0 tags:0 del:55P03 orphans:0"
check "a child INSERT whose foreign-key check paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version succeeds at READ COMMITTED, and a DELETE of the parent waits" \
	"$(followcheck fck pgcolumnar compact_rewrite fk)" "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0"

# The same at REPEATABLE READ (#2550 review, #2523): the lock has no FIND_LAST_VERSION.
# A rewrite is not a change to the row, so the follow goes on through the rewrite's map
# as at READ COMMITTED (FOLLOWMAPFLAG). Heap has no hold point, so its control declares
# a cursor for the lock in a's REPEATABLE READ transaction while b is open and fetches
# it after b commits and a non-key UPDATE, the rewrite's stand-in, moves the new version:
# heap locks the version a's snapshot sees and follows the chain past both UPDATEs.
# Heap's child INSERT takes its check's lock at once, as at READ COMMITTED.
check "heap control: a FOR KEY SHARE at REPEATABLE READ, from a cursor declared while a non-key UPDATE is open and fetched after it commits and another non-key UPDATE moves the new version, is granted, and a DELETE waits" \
	"$(followcheck fchrr heap - - rr)" "hold:- rw:moved a:ok:0 spin:0 tags:0 del:55P03"
check "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version follows the rewrite's map and is granted, and a DELETE waits" \
	"$(followcheck fcrr pgcolumnar compact_rewrite - rr)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits and recluster moves the new version follows the rewrite's map and is granted, and a DELETE waits" \
	"$(followcheck fcrrr pgcolumnar recluster - rr)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "heap control: a child INSERT at REPEATABLE READ whose foreign-key check followed an open non-key UPDATE succeeds, and a DELETE of the parent waits after the UPDATE commits and another non-key UPDATE moves the new version" \
	"$(followcheck fchkrr heap - fk rr)" "hold:- rw:moved a:ok spin:0 tags:0 del:55P03 orphans:0"
check "a child INSERT at REPEATABLE READ whose foreign-key check paused between the follow's tag and its pin while the writer commits and compact_rewrite moves the new version succeeds, and a DELETE of the parent waits" \
	"$(followcheck fckrr pgcolumnar compact_rewrite fk rr)" "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0"

# #2553: the same, but a committed non-key UPDATE of row 1 replaces the version a
# reached before the rewrite runs. Rows 2..9 are deleted and row 10 stays live, so the
# group is partly dead and compact_rewrite or recluster retires it ("rw" is row 10's
# position). The retired version's fate is then the UPDATE's pointer, not the rewrite's
# map. Heap's chain walk goes on along it and locks the newest version, so a must too,
# at both levels, giving back what it took on the retired number: it holds the first
# row's tag and the newest version's, and no storage pin (NOKEYFOLLOW40001,
# NOKEYKEEPTAG, NOKEYKEEPSPIN). Heap has no hold point and no rewrite, so its "hold" and
# "rw" are "-". Its control takes the lock from a cursor declared while b is open and
# fetched after the non-key UPDATE commits. The child INSERT's control fetches the
# foreign-key check's own query that way, then inserts.
check "heap control: a FOR KEY SHARE from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version is granted, and a DELETE waits" \
	"$(followcheck fnh heap - - - nokey)" "hold:- rw:- a:ok:0 spin:0 tags:0 del:55P03"
check "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group follows the UPDATE's pointer and is granted at READ COMMITTED, and a DELETE waits" \
	"$(followcheck fn pgcolumnar compact_rewrite - - nokey)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "a FOR KEY SHARE paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and recluster retires its group follows the UPDATE's pointer and is granted at READ COMMITTED, and a DELETE waits" \
	"$(followcheck fnr pgcolumnar recluster - - nokey)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "heap control: a foreign-key check's query from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version, then the child INSERT, succeeds, and a DELETE of the parent waits" \
	"$(followcheck fnhk heap - fk - nokey)" "hold:- rw:- a:ok spin:0 tags:0 del:55P03 orphans:0"
check "a child INSERT whose foreign-key check paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group succeeds at READ COMMITTED, and a DELETE of the parent waits" \
	"$(followcheck fnk pgcolumnar compact_rewrite fk - nokey)" "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0"
check "heap control: a FOR KEY SHARE at REPEATABLE READ from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version is granted, and a DELETE waits" \
	"$(followcheck fnhrr heap - - rr nokey)" "hold:- rw:- a:ok:0 spin:0 tags:0 del:55P03"
check "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group follows the UPDATE's pointer and is granted, and a DELETE waits" \
	"$(followcheck fnrr pgcolumnar compact_rewrite - rr nokey)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "a FOR KEY SHARE at REPEATABLE READ paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and recluster retires its group follows the UPDATE's pointer and is granted, and a DELETE waits" \
	"$(followcheck fnrrr pgcolumnar recluster - rr nokey)" "hold:yes rw:moved a:ok:0 spin:0 tags:2 del:55P03"
check "heap control: a foreign-key check's query at REPEATABLE READ from a cursor declared while a non-key UPDATE is open and fetched after it commits and a second non-key UPDATE replaces the new version, then the child INSERT, succeeds, and a DELETE of the parent waits" \
	"$(followcheck fnhkrr heap - fk rr nokey)" "hold:- rw:- a:ok spin:0 tags:0 del:55P03 orphans:0"
check "a child INSERT at REPEATABLE READ whose foreign-key check paused between the follow's tag and its pin while the writer commits, a non-key UPDATE replaces the new version and compact_rewrite retires its group succeeds, and a DELETE of the parent waits" \
	"$(followcheck fnkrr pgcolumnar compact_rewrite fk rr nokey)" "hold:yes rw:moved a:ok spin:0 tags:2 del:55P03 orphans:0"

# Two hops. b's non-key UPDATE of row 1 is open, and a pauses at the follow's pin on the
# new version. b commits, and c updates that version's non-key column and stays open, so
# c's version is still in c's buffer. a resumes, follows to c's version, and is granted:
# the check after each pin asks the writer of that version, c, not b (NOWRITERHOP).
# -> "hold:<a in the follow's hold> a:<a's outcome>"
followtwo() {
	local t="ft" h ao
	fresh "$t"
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1;"
	sess_sync b "ftb" >/dev/null
	send a "\\echo <<fta>>"
	send a "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'pin'; BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	h="$(in_hold_tags a 2)"
	send b "COMMIT;"
	sess_sync b "ftb2" >/dev/null
	send c "BEGIN; UPDATE $t SET v = 6 WHERE id = 1;"
	sess_sync c "ftc" >/dev/null
	sess_sync a "fta2" >/dev/null
	ao="$(since a "fta")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "fta3" >/dev/null
	send c "ROLLBACK;"
	sess_sync c "ftc2" >/dev/null
	echo "hold:$h a:$ao"
}
check "a FOR KEY SHARE that follows two non-key UPDATEs, the first committed during its hold and the second still open, is granted" \
	"$(followtwo)" "hold:yes a:ok:0"

# ---- the follow checks the version is still live (step 5 review, D2) -------------------
# poll until the session holds N row tags (class 114) and M group pins (class 116) and
# waits in a hold point. With one tag and one pin, a locker is at the follow's catalog
# read (forward == 0), past its first row's pin and before it tags the new version.
in_hold_pins() {
	local i got
	for i in $(seq 1 300); do
		got="$(q "SELECT count(*) FROM pg_stat_activity a WHERE a.application_name = 'rp_$1' AND a.wait_event_type = 'Extension' AND (SELECT count(*) FROM pg_locks l WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 114) = $2 AND (SELECT count(*) FROM pg_locks l WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 116) = $3")"
		[ "${got:-0}" -gt 0 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}

# b's non-key UPDATE of rows 1..10 is open, and a read inside b flushes its marks, so the
# follow finds row 1's new version through the catalog. a locks row 1 (FOR KEY SHARE, or
# a child INSERT's foreign-key check) and pauses at the follow's catalog read, before it
# tags the new version. b commits. Another session then deletes the new version, or
# changes its key, and commits. a must not be granted a row a committed statement removed
# (FOLLOWNOLIVE). Heap cannot reach this order: its locker locks the new version at once,
# so the DELETE waits. The values are heap's once the row is gone: no row for FOR KEY
# SHARE, 23503 for the child. A changed key is followed too, since #2425 B recorded a key
# UPDATE's pointer: the new key fails the check's WHERE, so the child gets 23503 as well.
# -> "hold:<a at the follow's catalog read> x:<the other statement> a:<a's outcome>
#     [orphans:<child rows without a parent>]"
followgone() {
	local t="$1" fk="$2" xsql="$3" del="${4:-}" h x ao o=""
	fresh "$t"
	[ "$fk" = fk ] && psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id));" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id BETWEEN 1 AND 10; SELECT count(*) FROM $t;"
	sess_sync b "${t}b" >/dev/null
	send a "\\echo <<${t}a>>"
	if [ "$fk" = fk ]; then
		send a "SET pgcolumnar.row_lock_hold_ms = 4000; INSERT INTO ${t}_c VALUES (1);"
	else
		send a "SET pgcolumnar.row_lock_hold_ms = 4000; BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	fi
	h="$(in_hold_pins a 1 1)"
	send b "COMMIT;"
	sess_sync b "${t}b2" >/dev/null
	x="$(qt "$(printf "$xsql" "$t")")"
	sess_sync a "${t}a2" >/dev/null
	ao="$(since a "${t}a")"
	[ -n "$del" ] && o=" del:$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms;"
	sess_sync a "${t}a3" >/dev/null
	[ "$fk" = fk ] && o="$o orphans:$(q "SELECT count(*) FROM ${t}_c c WHERE NOT EXISTS (SELECT 1 FROM $t p WHERE p.id = c.pid)")"
	echo "hold:$h x:$x a:$ao$o"
}
check "a FOR KEY SHARE paused before the follow tags the new version returns no row when a committed DELETE removed that version meanwhile" \
	"$(followgone fgd plain "DELETE FROM %s WHERE id = 1 RETURNING 'ok'")" "hold:yes x:ok a:ok"
check "a child INSERT whose foreign-key check paused before the follow tags the new version fails with 23503 when a committed DELETE removed that version meanwhile" \
	"$(followgone fgf fk "DELETE FROM %s WHERE id = 1 RETURNING 'ok'")" "hold:yes x:ok a:23503 orphans:0"
check "a child INSERT whose foreign-key check paused before the follow tags the new version fails with 23503 when a committed UPDATE changed that version's key meanwhile" \
	"$(followgone fgk fk "UPDATE %s SET id = -1 WHERE id = 1 RETURNING 'ok'")" "hold:yes x:ok a:23503 orphans:0"
# DEF-2 (step 5 review of 15fe279d): a committed non-key UPDATE of the new version moves
# the follow on to the version after it, as heap's chain walk does, and locks that one:
# a DELETE of row 1 then waits for a (FOLLOWNOKEY40001).
check "a FOR KEY SHARE paused before the follow tags the new version is granted, and locks the newest version, when a committed non-key UPDATE replaced that version meanwhile" \
	"$(followgone fgn plain "UPDATE %s SET v = 6 WHERE id = 1 RETURNING 'ok'" del)" "hold:yes x:ok a:ok:0 del:55P03"
check "a child INSERT whose foreign-key check paused before the follow tags the new version succeeds when a committed non-key UPDATE replaced that version meanwhile" \
	"$(followgone fgm fk "UPDATE %s SET v = 6 WHERE id = 1 RETURNING 'ok'")" "hold:yes x:ok a:ok orphans:0"

# ---- a writer between its clog commit and leaving the procarray (step 5 review, D1) -----
# With synchronous_standby_names naming a standby that never connects, b's COMMIT of a
# non-key UPDATE of rows 1..10 waits for it. Its commit is in the clog, but the latest
# snapshot still counts b as running. a locks row 1 (FOR KEY SHARE, or a child INSERT's
# foreign-key check) and follows to b's new version: b is still in progress, so the
# version is in place, and a is granted, as on heap (INPROGRESSLAST). Every other
# session commits locally, and the settings are reset before the arm ends.
# -> "sync:<b waits for the standby> a:<a's outcome>"
syncwait() {
	local t="$1" fk="$2" i w ao
	fresh "$t"
	[ "$fk" = fk ] && psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id));" >/dev/null
	q "ALTER SYSTEM SET synchronous_commit = 'local'" >/dev/null
	q "ALTER SYSTEM SET synchronous_standby_names = 'pgc_nosuch'" >/dev/null
	q "SELECT pg_reload_conf()" >/dev/null
	for i in $(seq 1 100); do
		[ "$(q "SHOW synchronous_standby_names")" = pgc_nosuch ] && break
		sleep 0.05
	done
	send b "SET synchronous_commit = on; BEGIN; UPDATE $t SET v = 5 WHERE id BETWEEN 1 AND 10; COMMIT;"
	w=timeout
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_stat_activity WHERE application_name = 'rp_b' AND wait_event = 'SyncRep'")" = 1 ] && { w=yes; break; }
		sleep 0.05
	done
	send a "\\echo <<${t}a>>"
	if [ "$fk" = fk ]; then
		send a "SET synchronous_commit = local; INSERT INTO ${t}_c VALUES (1);"
	else
		send a "SET synchronous_commit = local; BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	fi
	sess_sync a "${t}a2" >/dev/null
	ao="$(since a "${t}a")"
	send a "ROLLBACK; RESET synchronous_commit;"
	sess_sync a "${t}a3" >/dev/null
	q "ALTER SYSTEM RESET synchronous_standby_names" >/dev/null
	q "ALTER SYSTEM RESET synchronous_commit" >/dev/null
	q "SELECT pg_reload_conf()" >/dev/null
	sess_sync b "${t}b" >/dev/null
	send b "RESET synchronous_commit;"
	sess_sync b "${t}b2" >/dev/null
	echo "sync:$w a:$ao"
}
check "a FOR KEY SHARE that follows a non-key UPDATE whose COMMIT waits for a synchronous standby is granted, as on heap" \
	"$(syncwait swp plain)" "sync:yes a:ok:0"
check "a child INSERT whose foreign-key check follows a non-key UPDATE whose COMMIT waits for a synchronous standby succeeds, as on heap" \
	"$(syncwait swf fk)" "sync:yes a:ok"

# ---- lazy VACUUM needs no pin ----------------------------------------------------------
# Rows 1..1000 are deleted and committed before a takes FOR KEY SHARE on row 2901.
# VACUUM retires the fully deleted group, and a's lock still makes a DELETE wait.
# -> "groups:<before>-><after>|del:<DELETE>"
vacuumclaim() {
	local t="vc" g0 g1 d
	fresh "$t"
	q "DELETE FROM $t WHERE id <= 1000" >/dev/null
	send a "BEGIN; SELECT v FROM $t WHERE id = 2901 FOR KEY SHARE;"
	sess_sync a "vca" >/dev/null
	g0="$(groups $t)"
	q "VACUUM $t" >/dev/null 2>&1
	g1="$(groups $t)"
	d="$(q_state "DELETE FROM $t WHERE id = 2901")"
	send a "ROLLBACK;"
	sess_sync a "vcb" >/dev/null
	echo "groups:$g0->$g1|del:$d"
}
check "lazy VACUUM retires a fully deleted row group while a FOR KEY SHARE is held in another, and the lock still makes a DELETE wait" \
	"$(vacuumclaim)" "groups:3->2|del:55P03"

# ---- the rewrite tries its pins only after its group locks (review P1) ----------------
# b updates row 5 and stays open, so it holds row group 1's lock. c's compact_rewrite
# waits for that lock. b then takes FOR UPDATE on row 7 of the same group. Pins taken
# before the group locks would make b wait for c while c waits for b (PINBEFORELOCKS).
# -> "c:<c's wait> b:<b's FOR UPDATE> c:<c's outcome>"
pinorder() {
	local t="po" w bo co
	fresh "$t"
	q "DELETE FROM $t WHERE id BETWEEN 100 AND 900" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 1 WHERE id = 5;"
	sess_sync b "pob" >/dev/null
	send c "\\echo <<poc>>"
	send c "SET pgcolumnar.rewrite_lock_timeout = '20s'; SELECT pgcolumnar.compact_rewrite('$t', 0.0) > 0;"
	send c "\\echo <<pocd>>"
	w="$(observe c "pocd")"
	send b "\\echo <<pob2>>"
	send b "SET LOCAL lock_timeout = '5s'; SELECT v FROM $t WHERE id = 7 FOR UPDATE;"
	sess_sync b "pob3" >/dev/null
	bo="$(since b "pob2")"
	send b "COMMIT;"
	sess_sync b "pob4" >/dev/null
	[ "$(sess_sync c "poce")" = yes ] || co="c never finished"
	co="${co:-$(since c "poc")}"
	# COMMIT frees b's locks in steps, so c can wake while b's pin is still held. It then
	# skips the group and returns 0, as documented. b is done now: call it once more (#2640).
	[ "$co" = "ok:f" ] && co="ok:$(qt "SELECT pgcolumnar.compact_rewrite('$t', 0.0) > 0" 2>&1)"
	echo "c:$w b:$bo c:$co"
}
check "a FOR UPDATE by a writer that a waiting compact_rewrite waits for goes through at once, and the rewrite then finishes" \
	"$(pinorder)" "c:waits b:ok:0 c:ok:t"

# ---- pin first, then check (D2) ----------------------------------------------------------
# a takes FOR UPDATE on row 1 and pauses for pgcolumnar.row_lock_hold_ms after its tag,
# before its pin. A compact_rewrite of row 1's group runs then, and commits: a holds no
# pin yet. a then pins and reads the row at the latest snapshot, finds its group
# retired, and follows the rewrite's map to the moved row at READ COMMITTED (#2425 M).
# A locker that read the row before its pin
# would return it as locked though the rewrite moved it (CHECKBEFOREPIN).
# -> "hold:<a paused> rw:<groups rewritten> a:<a's outcome>"
pinfirst() {
	local t="pf" h r o
	fresh "$t"
	q "DELETE FROM $t WHERE id BETWEEN 2 AND 900" >/dev/null
	send a "\\echo <<pfa>>"
	send a "SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'pin'; BEGIN; SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	h="$(in_hold a)"
	r="$(qt "SELECT pgcolumnar.compact_rewrite('$t', 0.0)" 2>&1)"
	sess_sync a "pfb" >/dev/null
	o="$(since a "pfa")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "pfc" >/dev/null
	echo "hold:$h rw:$r a:$o"
}
check "a FOR UPDATE paused between its tag and its group pin while compact_rewrite moves the row returns the moved row at READ COMMITTED" \
	"$(pinfirst)" "hold:yes rw:1 a:ok:0"

# ---- a locker that waits for a rewrite holds no tag a writer waits on (#2461) ----------
# blocked_by NAME: poll, for at most 20 s, until session NAME waits in the lock manager,
# then name the sessions it waits for: L for a, W for b, R for c
blocked_by() {
	local i got
	for i in $(seq 1 400); do
		got="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid)
		           WHERE s.application_name = 'rp_$1' AND NOT l.granted")"
		if [ "${got:-0}" -gt 0 ]; then
			q "SELECT coalesce(string_agg(n, ',' ORDER BY n), '-') FROM (
			     SELECT DISTINCT CASE b.application_name WHEN 'rp_a' THEN 'L' WHEN 'rp_b' THEN 'W'
			            WHEN 'rp_c' THEN 'R' ELSE '?' END AS n
			       FROM pg_stat_activity s, unnest(pg_blocking_pids(s.pid)) AS bp(pid)
			       LEFT JOIN pg_stat_activity b ON b.pid = bp.pid
			      WHERE s.application_name = 'rp_$1') x"
			return
		fi
		sleep 0.05
	done
	echo timeout
}

# R (c) runs compact_rewrite of row 950's group and stays open. L (a) takes a row lock on
# row 950 and waits for R's group pin. Only then W (b) writes row 950: it waits for
# deadlock_timeout at the rewrite's turnstile, goes on with the old row, finds R's mark
# and waits for R in the lock manager (on R's transaction id). Then R commits. If L kept
# the tag it took fresh across its pin wait, W waits on that tag, and once R commits L
# reads W's mark and waits on W: one of them gets 40P01 (KEEPTAG). Given back before
# the wait, W waits for R only. Once R commits, the row's group is retired, and L and W
# both follow the rewrite's map to the moved row (#2425 M); W does not fail with 40001
# as it did before the map. Nothing orders the two: when W, an autocommit UPDATE or
# DELETE, reached the moved row first, it wrote it and committed, L locked W's version,
# and W never waited for L (jdatcmd measured that on the #2516 review). So W pauses at
# the 'rewritten' hold, once it has read that the row moved and before it goes on, and
# the arm reads W in that hold, holding no row tag, when L's lock has returned: L locked
# the moved row first. W then goes on and waits for L, as on heap, until L ends.
# -> "rw:<groups rewritten> l:<whom L waits for> w:<whom W waits for> L:<L>
#     held:<W paused before the moved row when L's lock returned>
#     then:<whom W waits for once L has its row> W:<W>"
pinwait() {
	local t="$1" lmode="$2" wsql="$3" r l w lo wo th hd
	fresh "$t"
	q "DELETE FROM $t WHERE id BETWEEN 100 AND 900" >/dev/null
	send c "\\echo <<pwc$t>>"
	send c "BEGIN; SELECT pgcolumnar.compact_rewrite('$t', 0.0);"
	sess_sync c "pwc2$t" >/dev/null
	r="$(since c "pwc$t")"
	send a "\\echo <<pwa$t>>"
	send a "BEGIN; SELECT id FROM $t WHERE id = 950 $lmode;"
	l="$(blocked_by a)"
	send b "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'rewritten';"
	send b "\\echo <<pwb$t>>"
	send b "$wsql;"
	w="$(blocked_by b)"
	send c "COMMIT;"
	sess_sync c "pwc3$t" >/dev/null
	sess_sync a "pwa2$t" >/dev/null
	lo="$(since a "pwa$t")"
	hd="$(in_hold_tags b 0)"
	th="$(blocked_by b)"
	send a "ROLLBACK;"
	sess_sync a "pwa3$t" >/dev/null
	sess_sync b "pwb2$t" >/dev/null
	wo="$(since b "pwb$t")"
	send b "RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync b "pwb4$t" >/dev/null
	echo "rw:$r l:$l w:$w L:$lo held:$hd then:$th W:$wo"
}
check "a FOR UPDATE waiting for an open compact_rewrite's pin holds no tag a DELETE of the row waits on: no 40P01, and once the rewrite commits it locks the moved row and the writer waits for it" \
	"$(pinwait pwd "FOR UPDATE" "DELETE FROM pwd WHERE id = 950")" "rw:ok:1 l:R w:R L:ok:950 held:yes then:L W:ok"
check "a FOR KEY SHARE waiting for an open compact_rewrite's pin holds no tag a DELETE of the row waits on: no 40P01, and once the rewrite commits it locks the moved row and the writer waits for it" \
	"$(pinwait pwk "FOR KEY SHARE" "DELETE FROM pwk WHERE id = 950")" "rw:ok:1 l:R w:R L:ok:950 held:yes then:L W:ok"
check "a FOR UPDATE waiting for an open compact_rewrite's pin holds no tag an UPDATE of the row waits on: no 40P01, and once the rewrite commits it locks the moved row and the writer waits for it" \
	"$(pinwait pwu "FOR UPDATE" "UPDATE pwu SET v = 7 WHERE id = 950")" "rw:ok:1 l:R w:R L:ok:950 held:yes then:L W:ok"

# The same with the writer first. a holds FOR KEY SHARE on row 2000, so a writer tests
# the row's tag (step 4d). b deletes row 950 and pauses at the test hold, its mark
# published and its tag test still to come. Until #2543 c's compact_rewrite then
# rewrote row 950's group and stayed open, a locked row 950 FOR UPDATE and waited for
# c's pin, and b's pause ended waiting for c, not for a (KEEPTAGPIN), then failed with
# 40001 once c committed. Since #2543 b pins the group before its mark and holds the
# pin to commit, so c skips the group and holds no pin there, and that state cannot
# arise. a waits for b, as on heap, and finds the row deleted; b commits.
# -> "hold:<b paused> rw:<c's rewrite> l:<whom a waits for> L:<a> W:<b>"
pinwaitfirst() {
	local t="pwf" h r l lo wo
	fresh "$t"
	q "DELETE FROM $t WHERE id BETWEEN 100 AND 900" >/dev/null
	send a "BEGIN; SELECT v FROM $t WHERE id = 2000 FOR KEY SHARE;"
	sess_sync a "pwfa0" >/dev/null
	send b "\\echo <<pwfb>>"
	send b "SET pgcolumnar.row_lock_hold_ms = 6000; SET pgcolumnar.row_lock_count_hold = 'test'; DELETE FROM $t WHERE id = 950;"
	h="$(in_hold b)"
	send c "\\echo <<pwfc>>"
	send c "BEGIN; SELECT pgcolumnar.compact_rewrite('$t', 0.0);"
	sess_sync c "pwfc2" >/dev/null
	r="$(since c "pwfc")"
	send a "\\echo <<pwfa>>"
	send a "SELECT id FROM $t WHERE id = 950 FOR UPDATE;"
	l="$(blocked_by a)"
	send c "COMMIT;"
	sess_sync c "pwfc3" >/dev/null
	sess_sync b "pwfb2" >/dev/null
	sess_sync a "pwfa2" >/dev/null
	lo="$(since a "pwfa")"
	wo="$(since b "pwfb")"
	send a "ROLLBACK;"
	sess_sync a "pwfa3" >/dev/null
	send b "RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync b "pwfb3" >/dev/null
	echo "hold:$h rw:$r l:$l L:$lo W:$wo"
}
check "a writer paused between its publish and its tag test keeps its row group's pin: the rewrite beside it skips the group, and a FOR UPDATE that came later waits for the writer and finds the row deleted, with no 40P01" \
	"$(pinwaitfirst)" "hold:yes rw:ok:0 l:W L:ok W:ok"

# ---- a locker that waits on a writer's xid holds no tag the writer waits on (#2461) ----
# a holds FOR KEY SHARE on row 2, so a writer of the table tests the row's tag (step 4d).
# b deletes row 1 and pauses for pgcolumnar.row_lock_hold_ms at the test hold: its mark is
# published and its tag test is still to come. a locks row 1 FOR UPDATE: it takes the tag
# fresh, reads b's mark and waits on b's xid. Then b's pause ends. If a kept the tag
# across that wait, b's tag test waits on a: 40P01 (KEEPTAGXID). Given back, b's DELETE
# goes through and commits, and a finds row 1 deleted: no row, as on heap.
# -> "hold:<b paused> l:<whom a waits for> L:<a> W:<b>"
xidwait() {
	local t="xw" h l lo wo
	fresh "$t"
	send a "BEGIN; SELECT v FROM $t WHERE id = 2 FOR KEY SHARE;"
	sess_sync a "xwa0" >/dev/null
	send b "\\echo <<xwb>>"
	send b "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'test'; DELETE FROM $t WHERE id = 1;"
	h="$(in_hold b)"
	send a "\\echo <<xwa>>"
	send a "SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	l="$(blocked_by a)"
	sess_sync b "xwb2" >/dev/null
	sess_sync a "xwa2" >/dev/null
	lo="$(since a "xwa")"
	wo="$(since b "xwb")"
	send a "ROLLBACK;"
	sess_sync a "xwa3" >/dev/null
	send b "RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync b "xwb3" >/dev/null
	echo "hold:$h l:$l L:$lo W:$wo"
}
check "a FOR UPDATE waiting on an open DELETE's xid holds no tag the DELETE's tag test waits on: no 40P01, the DELETE commits and the lock finds no row" \
	"$(xidwait)" "hold:yes l:W L:ok W:ok"

# The same in the follow. a holds FOR KEY SHARE on row 3000. b's non-key UPDATE of row 1
# is open, then b deletes the new version and pauses at the test hold. a locks row 1 FOR
# KEY SHARE, follows the pointer to the new version (K2), takes its tag fresh, reads b's
# open delete and waits on b's xid. If a kept that tag across the wait, b's tag test
# waits on a: 40P01 (KEEPTAGFOLLOW). Given back, b's DELETE goes through and b commits,
# and the follow finds the new version deleted: TM_Deleted, so no row.
# -> "hold:<b paused> l:<whom a waits for> L:<a> W:<b>"
followxid() {
	local t="fx" h l lo wo
	fresh "$t"
	send a "BEGIN; SELECT v FROM $t WHERE id = 3000 FOR KEY SHARE;"
	sess_sync a "fxa0" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1;"
	sess_sync b "fxb0" >/dev/null
	send b "\\echo <<fxb>>"
	send b "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'test'; DELETE FROM $t WHERE id = 1;"
	h="$(in_hold b)"
	send b "COMMIT;"
	send a "\\echo <<fxa>>"
	send a "SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	l="$(blocked_by a)"
	sess_sync b "fxb2" >/dev/null
	sess_sync a "fxa2" >/dev/null
	lo="$(since a "fxa")"
	wo="$(since b "fxb")"
	send a "ROLLBACK;"
	sess_sync a "fxa3" >/dev/null
	send b "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync b "fxb3" >/dev/null
	echo "hold:$h l:$l L:$lo W:$wo"
}
check "a FOR KEY SHARE whose follow waits on an open DELETE of the new version holds no tag of it the DELETE's tag test waits on: no 40P01, the follow finds the version deleted" \
	"$(followxid)" "hold:yes l:W L:ok W:ok"

# The follow reads the marks again after the writer it waited for aborts. a holds FOR KEY
# SHARE on row 3000. b's non-key UPDATE of row 1 is open, and b deletes the new version in
# savepoint s. a locks row 1 FOR KEY SHARE and pauses for pgcolumnar.row_lock_hold_ms
# after each tag it takes fresh (the locker hold): row 1's, the new version's, then the
# new version's again after its wait. It follows the pointer and waits on s's xid. b rolls
# back to s, so a takes the new version's tag again and pauses holding it (row 3000's,
# row 1's and the new version's: three tags, read before b goes on, so b cannot slip in
# between a's wake-up and its retake), and b deletes the new version again: b's tag test
# waits on a. b's test is refused by a's tag, so b takes its mark back and waits holding
# none (#2471 review, B3), as heap's writer waits for a locker before it sets xmax: a's
# re-read finds no mark, a is granted and returns the row, and b waits for a until a
# ends. Before that b kept its mark up while it waited, a's re-read found it, a gave
# the tag back and waited on b. The re-read is still needed for a writer whose test
# passed before a took the tag again, which this arm no longer reaches: followpassed()
# below pauses a before its retake to reach it.
# -> "l:<whom a waits for> hold:<a paused after its retake> w:<whom b waits for> L:<a>
#     bwait:<b still waits for a when a returns> W:<b>"
followreread() {
	local t="fr" h l w lo bw wo
	fresh "$t"
	send a "BEGIN; SELECT v FROM $t WHERE id = 3000 FOR KEY SHARE;"
	sess_sync a "fra0" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SAVEPOINT s; DELETE FROM $t WHERE id = 1;"
	sess_sync b "frb0" >/dev/null
	send a "\\echo <<fra>>"
	send a "SET pgcolumnar.row_lock_hold_ms = 2000; SET pgcolumnar.row_lock_count_hold = 'locker'; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	l="$(blocked_by a)"
	send b "ROLLBACK TO s;"
	sess_sync b "frb1" >/dev/null
	h="$(in_hold_tags a 3)"
	send b "\\echo <<frb>>"
	send b "DELETE FROM $t WHERE id = 1;"
	w="$(blocked_by b)"
	send b "COMMIT;"
	sess_sync a "fra2" >/dev/null
	bw="$(q "SELECT count(*) FROM pg_stat_activity s WHERE s.application_name = 'rp_b'
	          AND EXISTS (SELECT 1 FROM unnest(pg_blocking_pids(s.pid)) bp(pid)
	                      JOIN pg_stat_activity x ON x.pid = bp.pid WHERE x.application_name = 'rp_a')")"
	lo="$(since a "fra")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "fra3" >/dev/null
	sess_sync b "frb2" >/dev/null
	wo="$(since b "frb")"
	echo "l:$l hold:$h w:$w L:$lo bwait:$bw W:$wo"
}
check "a FOR KEY SHARE whose follow waited on a writer that aborted takes the new version's tag again ahead of the next writer, which takes its mark back and waits for it" \
	"$(followreread)" "l:W hold:yes w:L L:ok:0 bwait:1 W:ok"

# The re-read again, in the order the arm above no longer reaches (NOREREAD). b's
# non-key UPDATE of row 1 is open, and b deletes the new version in savepoint s. a locks
# row 1 FOR KEY SHARE, follows the pointer and waits on s's xid, holding no tag of the
# new version. b rolls back to s, and a pauses at the 'retake' hold, after its wait and
# before it takes the new version's tag again. b then deletes the new version again: a
# holds nothing of it, so b's tag test passes and b's mark stays. a then takes the tag
# again and must read the marks again: it finds b's open DELETE and waits for b. Once b
# commits, a finds the version deleted and returns no row. Without the re-read a is
# granted at once, on a version an open DELETE that never waited for a has removed.
# -> "l:<whom a waits for> hold:<a paused before its retake> W:<b's DELETE, done in the
#     hold> then:<whom a waits for after the hold> L:<a>"
followpassed() {
	local t="fq" l h wo w lo
	fresh "$t"
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SAVEPOINT s; DELETE FROM $t WHERE id = 1;"
	sess_sync b "fqb0" >/dev/null
	send a "\\echo <<fqa>>"
	send a "SET pgcolumnar.row_lock_hold_ms = 3000; SET pgcolumnar.row_lock_count_hold = 'retake'; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	l="$(blocked_by a)"
	send b "ROLLBACK TO s;"
	sess_sync b "fqb1" >/dev/null
	h="$(in_hold a)"
	send b "\\echo <<fqb>>"
	send b "DELETE FROM $t WHERE id = 1;"
	sess_sync b "fqb2" >/dev/null
	wo="$(since b "fqb")"
	w="$(blocked_by a)"
	send b "COMMIT;"
	sess_sync b "fqb3" >/dev/null
	sess_sync a "fqa2" >/dev/null
	lo="$(since a "fqa")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "fqa3" >/dev/null
	echo "l:$l hold:$h W:$wo then:$w L:$lo"
}
check "a FOR KEY SHARE whose follow waited on a writer that aborted reads the new version's marks again after taking its tag again, so it waits for a DELETE that passed its tag test before the retake" \
	"$(followpassed)" "l:W hold:yes W:ok then:W L:ok"

# ---- a lock granted after its wait holds the caller's mode (#2461 review B1) -------------
# Each wait above gives the fresh tag back and takes it again. These arms end with the
# lock granted, so the tag taken again is what keeps writers off the row: a writer must
# then wait on it, as heap's writer waits on the locker's xmax. Each runs on heap first.

# c holds row 950's group pin (compact_rewrite, open), a locks row 950 FOR UPDATE and
# waits for the pin, and c rolls back. a is granted, so a non-key UPDATE of row 950 must
# wait for a: 55P03 under lock_timeout. Without the tag taken again after the pin wait
# (NORETAKEPIN), or with it taken in KEY SHARE (RETAKEKS), the UPDATE goes through.
# Heap has no group pin: its control waits on a table lock (EXCLUSIVE) that rolls back.
# -> "l:<whom a waits for> L:<a> upd:<a non-key UPDATE of row 950>"
probepin() {
	local t="$1" am="$2" csql="$3" l lo w
	fresh "$t" "$am"
	q "DELETE FROM $t WHERE id BETWEEN 100 AND 900" >/dev/null
	send c "BEGIN; $(printf "$csql" "$t")"
	sess_sync c "${t}c" >/dev/null
	send a "\\echo <<${t}a>>"
	send a "BEGIN; SELECT id FROM $t WHERE id = 950 FOR UPDATE;"
	l="$(blocked_by a)"
	send c "ROLLBACK;"
	sess_sync c "${t}c2" >/dev/null
	sess_sync a "${t}a2" >/dev/null
	lo="$(since a "${t}a")"
	w="$(q_state "UPDATE $t SET v = 7 WHERE id = 950")"
	send a "ROLLBACK;"
	sess_sync a "${t}a3" >/dev/null
	echo "l:$l L:$lo upd:$w"
}
check "heap control: a FOR UPDATE that waited on a table lock that then rolled back is granted, and a non-key UPDATE of the row waits for it" \
	"$(probepin pph heap "LOCK TABLE %s IN EXCLUSIVE MODE;")" "l:R L:ok:950 upd:55P03"
check "a FOR UPDATE that waited for an open compact_rewrite's pin that then rolled back is granted, and a non-key UPDATE of the row waits for it" \
	"$(probepin ppr pgcolumnar "SELECT pgcolumnar.compact_rewrite('%s', 0.0);")" "l:R L:ok:950 upd:55P03"

# b's DELETE of row 1 is open, a locks row 1 FOR UPDATE and waits on b's xid, and b rolls
# back. a is granted, so a non-key UPDATE of row 1 must wait for a: 55P03. With the tag
# taken again in KEY SHARE after the xid wait (XIDRETAKEKS), the UPDATE goes through.
# -> "l:<whom a waits for> L:<a> upd:<a non-key UPDATE of row 1>"
probexid() {
	local t="$1" am="$2" l lo w
	fresh "$t" "$am"
	send b "BEGIN; DELETE FROM $t WHERE id = 1;"
	sess_sync b "${t}b" >/dev/null
	send a "\\echo <<${t}a>>"
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR UPDATE;"
	l="$(blocked_by a)"
	send b "ROLLBACK;"
	sess_sync b "${t}b2" >/dev/null
	sess_sync a "${t}a2" >/dev/null
	lo="$(since a "${t}a")"
	w="$(q_state "UPDATE $t SET v = 7 WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "${t}a3" >/dev/null
	echo "l:$l L:$lo upd:$w"
}
check "heap control: a FOR UPDATE that waited on an open DELETE that then rolled back is granted, and a non-key UPDATE of the row waits for it" \
	"$(probexid pxh heap)" "l:W L:ok:0 upd:55P03"
check "a FOR UPDATE that waited on an open DELETE that then rolled back is granted, and a non-key UPDATE of the row waits for it" \
	"$(probexid pxr pgcolumnar)" "l:W L:ok:0 upd:55P03"

# The follow's retake. a holds FOR KEY SHARE on row 3000, so writers test the tag. b's
# non-key UPDATE of row 1 is open and b deletes the new version in savepoint s. a locks
# row 1 FOR KEY SHARE, follows to the new version and waits on s. b rolls back to s and
# commits, so the new version is the row. a is granted, and holds the new version in KEY
# SHARE, as heap's chain walk locks it: a key UPDATE or a DELETE of it waits for a
# (55P03), and a non-key UPDATE does not. Taken again in another mode (FOLLOWRETAKEX,
# exclusive), the non-key UPDATE waits too; not taken again (FOLLOWNORETAKE), the key
# UPDATE and the DELETE go through.
# -> "l:<whom a waits for> L:<a> key:<key UPDATE> del:<DELETE> nokey:<non-key UPDATE>"
followretake() {
	local t="$1" am="$2" l lo k d n
	fresh "$t" "$am"
	send a "BEGIN; SELECT v FROM $t WHERE id = 3000 FOR KEY SHARE;"
	sess_sync a "${t}a0" >/dev/null
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1; SAVEPOINT s; DELETE FROM $t WHERE id = 1;"
	sess_sync b "${t}b0" >/dev/null
	send a "\\echo <<${t}a>>"
	send a "SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	l="$(blocked_by a)"
	send b "ROLLBACK TO s; COMMIT;"
	sess_sync b "${t}b2" >/dev/null
	sess_sync a "${t}a2" >/dev/null
	lo="$(since a "${t}a")"
	k="$(q_state "UPDATE $t SET id = -1 WHERE id = 1")"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	n="$(q_state "UPDATE $t SET v = 7 WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "${t}a3" >/dev/null
	echo "l:$l L:$lo key:$k del:$d nokey:$n"
}
check "heap control: a FOR KEY SHARE whose chain walk waited on a savepoint's DELETE of the new version that then rolled back is granted, and holds the new version in KEY SHARE" \
	"$(followretake frh heap)" "l:W L:ok:0 key:55P03 del:55P03 nokey:ok"
check "a FOR KEY SHARE whose follow waited on a savepoint's DELETE of the new version that then rolled back is granted, and holds the new version in KEY SHARE" \
	"$(followretake frt pgcolumnar)" "l:W L:ok:0 key:55P03 del:55P03 nokey:ok"

# Review N2: an earlier version whose tag the follow keeps across its wait can carry a
# committed non-key mark, once DEF-2 moves the follow on past it. b's non-key UPDATE of
# rows 1..10 is open and flushed, and a locks row 1 FOR KEY SHARE and pauses at the
# follow's catalog read. b commits and opens a REPEATABLE READ snapshot that sees the new
# version (v=5). Another session updates that version again (v=6) and commits, and c
# deletes the newest version and stays open. a moves on to the newest version, keeping
# the tag of the one b's snapshot sees, and waits on c. b then deletes row 1: its version
# was updated by a committed transaction. Heap fails b with 40001 at once, and so does
# columnar since #2425: b's check before it writes finds the row not live and returns
# TM_Updated, so b never reaches the tag test. Before, b waited on a's kept tag (class
# 114) until a's wait ended, then failed with 40001.
# -> "hold:<a paused> x:<the second UPDATE> l:<whom a waits for>
#     bwait:<b's DELETE waits, for whom, on which lock> B:<b> L:<a once c rolls back>"
followheld() {
	local t="fh" h x l bw bo lo
	fresh "$t"
	send b "BEGIN; UPDATE $t SET v = 5 WHERE id BETWEEN 1 AND 10; SELECT count(*) FROM $t;"
	sess_sync b "fhb0" >/dev/null
	send a "\\echo <<fha>>"
	send a "SET pgcolumnar.row_lock_hold_ms = 3000; BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	h="$(in_hold_pins a 1 1)"
	send b "COMMIT; BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM $t;"
	sess_sync b "fhb1" >/dev/null
	x="$(qt "UPDATE $t SET v = 6 WHERE id = 1 RETURNING 'ok'")"
	send c "BEGIN; DELETE FROM $t WHERE id = 1;"
	sess_sync c "fhc" >/dev/null
	l="$(blocked_by a)"
	send b "\\echo <<fhb>>"
	send b "DELETE FROM $t WHERE id = 1;"
	send b "\\echo <<fhb2>>"
	bw="$(observe b "fhb2")"
	[ "$bw" = waits ] && bw="waits:$(blocked_by b) lk:$(q "SELECT string_agg(l.locktype || ':' || l.objsubid, ',') FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_b' AND NOT l.granted")"
	send c "ROLLBACK;"
	sess_sync c "fhc2" >/dev/null
	sess_sync a "fha2" >/dev/null
	lo="$(since a "fha")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms;"
	sess_sync a "fha3" >/dev/null
	sess_sync b "fhb3" >/dev/null
	bo="$(sed -n '/^<<fhb>>$/,/^<<fhb2>>$/p' "$W/b.out" | grep -v '^<<' | sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' | head -1)"
	send b "ROLLBACK;"
	sess_sync b "fhb4" >/dev/null
	echo "hold:$h x:$x l:$l bwait:$bw B:${bo:-ok} L:$lo"
}
check "a REPEATABLE READ writer of a version the follow moved on past, still holding its tag, fails with 40001 at once, as on heap" \
	"$(followheld)" "hold:yes x:ok l:R bwait:none B:40001 L:ok:0"

# Step 5b (agreed, no pointer yet): the same window for a foreign-key check. The
# child's INSERT locks parent row 1 FOR KEY SHARE and pauses before its pin; the
# rewrite moves row 1 and commits. Heap's FK checks do not fail here, and since #2425
# phase M this one follows the rewrite's map to the moved row and passes too.
# -> "hold:<a paused> rw:<groups rewritten> a:<a's outcome>"
fkpin() {
	local t="fk5" h r o
	fresh "$t"
	psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id));" >/dev/null
	q "DELETE FROM $t WHERE id BETWEEN 2 AND 900" >/dev/null
	send a "\\echo <<fka>>"
	send a "SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'pin'; BEGIN; INSERT INTO ${t}_c VALUES (1);"
	h="$(in_hold a)"
	r="$(qt "SELECT pgcolumnar.compact_rewrite('$t', 0.0)" 2>&1)"
	sess_sync a "fkb" >/dev/null
	o="$(since a "fka")"
	send a "ROLLBACK; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "fkc" >/dev/null
	echo "hold:$h rw:$r a:$o"
}
check "a child INSERT whose foreign-key check pauses between its tag and its pin while compact_rewrite moves the parent row succeeds at READ COMMITTED, as on heap" \
	"$(fkpin)" "hold:yes rw:1 a:ok"

# ---- READ COMMITTED: a locker whose xmin moves on (review, choice 2) --------------------
# a takes FOR KEY SHARE on row 1 at READ COMMITTED. A non-key UPDATE of row 1 carries a
# onto the new version and commits, and a runs another statement. Rows 2..1000 are
# deleted. VACUUM may then retire row 1's old group, and a DELETE of the new version
# must still wait for a.
# -> "groups:<before>-><after>|del:<DELETE>"
rcvacuum() {
	local t="rv" g0 g1 d
	fresh "$t"
	q "DELETE FROM $t WHERE id BETWEEN 2 AND 1000" >/dev/null
	send a "BEGIN; SELECT v FROM $t WHERE id = 1 FOR KEY SHARE;"
	sess_sync a "rva" >/dev/null
	q "UPDATE $t SET v = 5 WHERE id = 1" >/dev/null
	send a "SELECT 1;"
	sess_sync a "rvb" >/dev/null
	g0="$(groups $t)"
	q "VACUUM $t" >/dev/null 2>&1
	g1="$(groups $t)"
	d="$(q_state "DELETE FROM $t WHERE id = 1")"
	send a "ROLLBACK;"
	sess_sync a "rvc" >/dev/null
	echo "groups:$g0->$g1|del:$d"
}
check "a FOR KEY SHARE at READ COMMITTED carried onto a row's new version still makes a DELETE of it wait after VACUUM" \
	"$(rcvacuum)" "groups:4->4|del:55P03"

# ---- a writer passing the gate is not a row lock (#2095 gate review) -----------------
# a holds FOR KEY SHARE on row 2000, so a writer of the table tests the row's tag and the
# gate (step 4d). c deletes row 5 and pauses at the gate hold, holding the gate for an
# instant made long. Row 1 is locked by nobody, so on heap a FOR UPDATE NOWAIT of it and a
# FOR UPDATE SKIP LOCKED over rows 1 to 3 both get row 1. A NOWAIT or SKIP LOCKED locker
# that reads a passing writer's gate as a lock gets 55P03, or skips every free row
# (ONEGATE).
# in_hold_gate SESSION -> yes once the session waits in a hold point holding the gate
in_hold_gate() {
	local i got
	for i in $(seq 1 200); do
		got="$(q "SELECT count(*) FROM pg_stat_activity a WHERE a.application_name = 'rp_$1' AND a.wait_event_type = 'Extension' AND EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 115 AND l.granted)")"
		[ "${got:-0}" -gt 0 ] && { echo yes; return; }
		sleep 0.05
	done
	echo timeout
}
# gatepass AM -> "hold:<c paused holding the gate, or - on heap> nowait:<a> skip:<a> del:<c>"
gatepass() {
	local t="gp${1:0:1}" h=- nw sk d
	fresh "$t" "$1"
	send a "BEGIN; SELECT v FROM $t WHERE id = 2000 FOR KEY SHARE;"
	sess_sync a "gpa$t" >/dev/null
	send c "\\echo <<gpc$t>>"
	send c "SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'gate'; DELETE FROM $t WHERE id = 5;"
	[ "$1" = pgcolumnar ] && h="$(in_hold_gate c)"
	nw="$(qt "BEGIN; SELECT id FROM $t WHERE id = 1 FOR UPDATE NOWAIT; ROLLBACK;")"
	sk="$(qt "BEGIN; SELECT id FROM $t WHERE id BETWEEN 1 AND 3 ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED; ROLLBACK;")"
	sess_sync c "gpc2$t" >/dev/null
	d="$(since c "gpc$t")"
	send c "RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync c "gpc3$t" >/dev/null
	send a "ROLLBACK;"
	sess_sync a "gpa2$t" >/dev/null
	echo "hold:$h nowait:${nw:-none} skip:${sk:-none} del:$d"
}
check "heap control: a FOR UPDATE NOWAIT and a FOR UPDATE SKIP LOCKED of a free row both get it while another session deletes a different row" \
	"$(gatepass heap)" "hold:- nowait:1 skip:1 del:ok"
check "a FOR UPDATE NOWAIT and a FOR UPDATE SKIP LOCKED of a free row both get it while a writer of a different row holds the gate in its tag test" \
	"$(gatepass pgcolumnar)" "hold:yes nowait:1 skip:1 del:ok"

# ---- two escalators meet as heap's row-lock matrix says (#2095 gate review, B1) -----------
# fresh4 NAME [AM]: fresh, with rows 3001 to 4000 added
fresh4() { fresh "$1" "${2:-pgcolumnar}"; psql_run "INSERT INTO $1 SELECT g, 0 FROM generate_series(3001, 4000) g;" >/dev/null; }
# budget SESSION -> "<row tags and group pins the session holds>,<gate locks it holds>"
budget() { q "SELECT count(*) FILTER (WHERE l.objsubid IN (114, 116)) || ',' || count(*) FILTER (WHERE l.objsubid = 115) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_$1' AND l.locktype = 'advisory' AND l.granted"; }
# Two transactions can both escalate only if each reaches the budget before either
# escalates: a lock taken below the budget passes the gates, and meets an escalator
# there. So a locks rows 1 to 1022 in mode M1 and b rows 2001 to 3022 in mode M2: 1022
# tags and 2 group pins each, the 1024 the budget allows, and no gate held (the premise).
# Then a locks rows 1023 to 1100, its first lock past the budget, and b rows 3023 to 3100
# and row 1050, which a holds. Both lock past the budget at once. On heap b waits at row
# 1050 exactly when M1 and M2 conflict, and here it must wait then and only then. An
# escalator that held only its own mode's gate in a shared mode lets two conflicting
# escalators both through (ESCSHAREONLY).
# escpair AM M1 M2 I -> "pre:<a's budget>/<b's budget, or - on heap> b:<waits|none>"; I
# numbers the pair, so each call's table and session markers are its own
escpair() {
	local t="ep${1:0:1}$4" o pre=-
	fresh4 "$t" "$1"
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id <= 1022 ORDER BY id $2) s;"
	sess_sync a "epa$t" >/dev/null
	send b "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 2001 AND 3022 ORDER BY id $3) s;"
	sess_sync b "epb$t" >/dev/null
	[ "$1" = pgcolumnar ] && pre="$(budget a)/$(budget b)"
	send a "SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 1023 AND 1100 ORDER BY id $2) s;"
	sess_sync a "epa2$t" >/dev/null
	send b "SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 3023 AND 3100 OR id = 1050 ORDER BY id DESC $3) s;"
	send b "\\echo <<epb2$t>>"
	o="$(observe b "epb2$t")"
	send a "ROLLBACK;"
	sess_sync a "epa3$t" >/dev/null
	sess_sync b "epb3$t" >/dev/null
	send b "ROLLBACK;"
	sess_sync b "epb4$t" >/dev/null
	echo "pre:$pre b:$o"
}
check "heap control: past the budget, b's FOR UPDATE of a row a holds FOR UPDATE waits for a" \
	"$(escpair heap "FOR UPDATE" "FOR UPDATE" 1)" "pre:- b:waits"
check "two escalated lockers: b's FOR UPDATE of a row escalated a holds FOR UPDATE waits for a" \
	"$(escpair pgcolumnar "FOR UPDATE" "FOR UPDATE" 1)" "pre:1024,0/1024,0 b:waits"
check "heap control: past the budget, b's FOR NO KEY UPDATE of a row a holds FOR SHARE waits for a" \
	"$(escpair heap "FOR SHARE" "FOR NO KEY UPDATE" 2)" "pre:- b:waits"
check "two escalated lockers: b's FOR NO KEY UPDATE of a row escalated a holds FOR SHARE waits for a" \
	"$(escpair pgcolumnar "FOR SHARE" "FOR NO KEY UPDATE" 2)" "pre:1024,0/1024,0 b:waits"
check "heap control: past the budget, b's FOR SHARE of a row a holds FOR KEY SHARE does not wait for a" \
	"$(escpair heap "FOR KEY SHARE" "FOR SHARE" 3)" "pre:- b:none"
check "two escalated lockers: b's FOR SHARE of a row escalated a holds FOR KEY SHARE does not wait for a" \
	"$(escpair pgcolumnar "FOR KEY SHARE" "FOR SHARE" 3)" "pre:1024,0/1024,0 b:none"
check "heap control: past the budget, b's FOR SHARE of a row a holds FOR SHARE does not wait for a" \
	"$(escpair heap "FOR SHARE" "FOR SHARE" 4)" "pre:- b:none"
check "two escalated lockers: b's FOR SHARE of a row escalated a holds FOR SHARE does not wait for a" \
	"$(escpair pgcolumnar "FOR SHARE" "FOR SHARE" 4)" "pre:1024,0/1024,0 b:none"

# ---- a passer meets an escalator of another mode (#2095 gate review) ----------------------
# a locks rows 1 to 1500 FOR KEY SHARE and escalates past row 1022: from there each row's
# tag is taken and given back, and the escalator's gate alone stands for the row. A FOR
# UPDATE NOWAIT of row 1400 conflicts with FOR KEY SHARE, so on heap it gets 55P03. A passer
# that tested only its own mode's gate would miss the escalated FOR KEY SHARE and get the
# row (NOCROSS).
# crosspass AM -> "<the NOWAIT's row or SQLSTATE>"
crosspass() {
	local t="cp${1:0:1}" r
	fresh4 "$t" "$1"
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id <= 1500 ORDER BY id FOR KEY SHARE) s;"
	sess_sync a "cpa$t" >/dev/null
	r="$(qt "SELECT id FROM $t WHERE id = 1400 FOR UPDATE NOWAIT")"
	send a "ROLLBACK;"
	sess_sync a "cpa2$t" >/dev/null
	echo "${r:-none}"
}
check "heap control: a FOR UPDATE NOWAIT of a row a 1500-row FOR KEY SHARE holds gets 55P03" "$(crosspass heap)" "55P03"
check "a FOR UPDATE NOWAIT of a row an escalated FOR KEY SHARE holds past its budget gets 55P03" "$(crosspass pgcolumnar)" "55P03"

# ---- an escalator does not queue behind a passing writer (#2095 gate review, B2) ---------
# a holds FOR KEY SHARE on row 3900, so writers test the gate. c deletes row 3500 and
# pauses holding the gate. b locks rows 1 to 1500 FOR UPDATE and escalates past row 1024: it must
# wait for c's pass without entering the gate's queue. A FOR UPDATE NOWAIT of row 2000,
# which nobody holds, then gets the row, as on heap. A queued escalator makes the lock
# manager refuse that NOWAIT, which does not wait (QUEUEESC). Once c goes on, b escalates
# and gets its 1500 rows.
# gatequeue AM -> "hold:<c paused holding the gate, or - on heap> nowait:<row 2000> esc:<b> del:<c>"
gatequeue() {
	local t="gq${1:0:1}" h=- nw e d
	fresh4 "$t" "$1"
	send a "BEGIN; SELECT v FROM $t WHERE id = 3900 FOR KEY SHARE;"
	sess_sync a "gqa$t" >/dev/null
	send c "\\echo <<gqc0$t>>"
	send c "SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'gate'; DELETE FROM $t WHERE id = 3500;"
	[ "$1" = pgcolumnar ] && h="$(in_hold_gate c)"
	send b "\\echo <<gqb$t>>"
	send b "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id <= 1500 ORDER BY id FOR UPDATE) s;"
	sleep 1
	nw="$(qt "SELECT id FROM $t WHERE id = 2000 FOR UPDATE NOWAIT")"
	sess_sync c "gqc$t" >/dev/null
	d="$(since c "gqc0$t")"
	send c "RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync c "gqc2$t" >/dev/null
	sess_sync b "gqb2$t" >/dev/null
	e="$(since b "gqb$t")"
	send b "ROLLBACK;"
	sess_sync b "gqb3$t" >/dev/null
	send a "ROLLBACK;"
	sess_sync a "gqa2$t" >/dev/null
	echo "hold:$h nowait:${nw:-none} esc:$e del:$d"
}
check "heap control: a FOR UPDATE NOWAIT of a free row gets it while a 1500-row FOR UPDATE runs beside a writer of a different row" \
	"$(gatequeue heap)" "hold:- nowait:2000 esc:ok:1500 del:ok"
check "a FOR UPDATE NOWAIT of a free row gets it while an escalating FOR UPDATE waits for a writer that holds the gate in its tag test" \
	"$(gatequeue pgcolumnar)" "hold:yes nowait:2000 esc:ok:1500 del:ok"

# ---- an escalator refused by the gate's queue alone waits in it (#2095 gate review) ------
# a escalates FOR SHARE over rows 1 to 1500, so it holds the FOR SHARE gate. b locks rows
# 2001 to 3022 FOR SHARE, the 1024 the budget allows. c locks row 3900 FOR UPDATE: a passer,
# it waits at the FOR SHARE gate for a (the documented false wait past the budget). a then
# updates row 2500, which b holds FOR SHARE, and waits for b. b locks rows 3023 to 3100 FOR
# SHARE, past the budget: its ShareLock on the FOR SHARE gate goes with a's, and only c's
# place in the queue refuses it. Waiting in the queue, b is seen by the deadlock detector,
# which puts it ahead of c, and b gets its rows, as on heap. An escalator that kept trying
# outside the queue would wait for c, which waits for a, which waits for b: until b's
# statement timeout (SPINFOREVER). a's and c's timeouts are 120 s, so neither can end the
# wait first.
# queuecycle AM -> "pre:<b's budget, or - on heap> c:<waits|none> a:<waits|none> b:<b's rows>"
queuecycle() {
	local t="qc${1:0:1}" pre=- co ao bo
	fresh4 "$t" "$1"
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id <= 1500 ORDER BY id FOR SHARE) s;"
	sess_sync a "qca$t" >/dev/null
	send b "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 2001 AND 3022 ORDER BY id FOR SHARE) s;"
	sess_sync b "qcb$t" >/dev/null
	[ "$1" = pgcolumnar ] && pre="$(budget b)"
	send c "SET statement_timeout = '120s'; BEGIN; SELECT id FROM $t WHERE id = 3900 FOR UPDATE;"
	send c "\\echo <<qcc$t>>"
	co="$(observe c "qcc$t")"
	send a "SET statement_timeout = '120s'; UPDATE $t SET v = 7 WHERE id = 2500;"
	send a "\\echo <<qca2$t>>"
	ao="$(observe a "qca2$t")"
	send b "\\echo <<qcb2$t>>"
	send b "SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 3023 AND 3100 ORDER BY id FOR SHARE) s;"
	sess_sync b "qcb3$t" >/dev/null
	bo="$(since b "qcb2$t")"
	send b "ROLLBACK;"
	sess_sync b "qcb4$t" >/dev/null
	send a "ROLLBACK; SET statement_timeout = '30s';"
	sess_sync a "qca3$t" >/dev/null
	send c "ROLLBACK; SET statement_timeout = '30s';"
	sess_sync c "qcc2$t" >/dev/null
	echo "pre:$pre c:$co a:$ao b:$bo"
}
check "heap control: a 78-row FOR SHARE goes on beside a FOR SHARE holder that waits for it and a FOR UPDATE of another row" \
	"$(queuecycle heap)" "pre:- c:none a:waits b:ok:78"
check "an escalating FOR SHARE refused only by a passer queued at its gate waits in the queue, and the deadlock detector lets it on" \
	"$(queuecycle pgcolumnar)" "pre:1024,0 c:waits a:waits b:ok:78"

# ---- a passer waiting at one gate holds no other (#2095 gate review) ---------------------
# a escalates FOR SHARE over rows 1 to 1500. c locks row 3900 FOR UPDATE: a passer, it needs
# the FOR KEY SHARE gate and the FOR SHARE gate, and waits at the FOR SHARE gate for a. b
# locks rows 2001 to 3022 FOR KEY SHARE, the 1024 the budget allows, then rows 3023 to 3100,
# past the budget: it needs the FOR KEY SHARE gate in ShareLock. Nothing b locks conflicts
# with a's or c's rows, so on heap b gets them at once. A passer that kept the FOR KEY SHARE
# gate while it waited at the FOR SHARE gate would hold b until a ends: here until b's 30 s
# statement timeout (PASSWAITHOLD). c's timeout is 120 s, so it cannot end the wait first.
# waitholds AM -> "pre:<b's budget, or - on heap> c:<waits|none> b:<b's rows>"
waitholds() {
	local t="wh${1:0:1}" pre=- co bo
	fresh4 "$t" "$1"
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id <= 1500 ORDER BY id FOR SHARE) s;"
	sess_sync a "wha$t" >/dev/null
	send b "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 2001 AND 3022 ORDER BY id FOR KEY SHARE) s;"
	sess_sync b "whb$t" >/dev/null
	[ "$1" = pgcolumnar ] && pre="$(budget b)"
	send c "SET statement_timeout = '120s'; BEGIN; SELECT id FROM $t WHERE id = 3900 FOR UPDATE;"
	send c "\\echo <<whc$t>>"
	co="$(observe c "whc$t")"
	send b "\\echo <<whb2$t>>"
	send b "SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 3023 AND 3100 ORDER BY id FOR KEY SHARE) s;"
	sess_sync b "whb3$t" >/dev/null
	bo="$(since b "whb2$t")"
	send b "ROLLBACK;"
	sess_sync b "whb4$t" >/dev/null
	send a "ROLLBACK;"
	sess_sync a "wha2$t" >/dev/null
	send c "ROLLBACK; SET statement_timeout = '30s';"
	sess_sync c "whc2$t" >/dev/null
	echo "pre:$pre c:$co b:$bo"
}
check "heap control: a 78-row FOR KEY SHARE goes on beside a 1500-row FOR SHARE and a FOR UPDATE of another row" \
	"$(waitholds heap)" "pre:- c:none b:ok:78"
check "an escalating FOR KEY SHARE goes on while a FOR UPDATE passer waits at another mode's gate: the waiting passer holds no gate" \
	"$(waitholds pgcolumnar)" "pre:1024,0 c:waits b:ok:78"

# ---- a cycle through an escalator's gate is a deadlock, not a hang (#2095 gate review) ------
# b locks row 9 and rows 2001 to 3020 FOR UPDATE: 1021 tags and 3 group pins, the 1024 the
# budget allows, and no gate (the premise). a locks rows 100 to 1200 FOR UPDATE and
# escalates, then locks row 9 and waits for b. b locks rows 3021 to 3100 and row 150, which
# a holds. Its first lock is past the budget, so it asks for the escalators' gate, which a
# holds: on heap b waits at row 150 instead, and the cycle is the same. Waiting in the lock
# manager, b is seen by the deadlock detector, and one of the two gets 40P01. An escalator
# that waited for that gate outside the lock manager would hide the cycle, and a would wait
# until its 30 s statement timeout (ESCSPINH).
# esccycle AM -> "pre:<b's budget, or - on heap> dl:<how many of a and b got 40P01>"
esccycle() {
	local t="ec${1:0:1}" ao bo pre=-
	fresh4 "$t" "$1"
	send b "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id = 9 OR id BETWEEN 2001 AND 3020 ORDER BY id FOR UPDATE) s;"
	sess_sync b "ecb$t" >/dev/null
	[ "$1" = pgcolumnar ] && pre="$(budget b)"
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 100 AND 1200 ORDER BY id FOR UPDATE) s;"
	sess_sync a "eca$t" >/dev/null
	send a "\\echo <<eca2$t>>"
	send a "SELECT id FROM $t WHERE id = 9 FOR UPDATE;"
	observe a "eca9$t" >/dev/null	# no such marker: this waits until a waits for b
	send b "\\echo <<ecb2$t>>"
	send b "SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 3021 AND 3100 OR id = 150 ORDER BY id DESC FOR UPDATE) s;"
	sess_sync a "eca3$t" >/dev/null
	sess_sync b "ecb3$t" >/dev/null
	ao="$(since a "eca2$t")"
	bo="$(since b "ecb2$t")"
	send a "ROLLBACK;"
	send b "ROLLBACK;"
	sess_sync a "eca4$t" >/dev/null
	sess_sync b "ecb4$t" >/dev/null
	echo "pre:$pre dl:$(( $([ "$ao" = 40P01 ] && echo 1 || echo 0) + $([ "$bo" = 40P01 ] && echo 1 || echo 0) ))"
}
check "heap control: two lockers that each wait for a row the other holds deadlock: one gets 40P01" "$(esccycle heap)" "pre:- dl:1"
check "an escalator waiting at its gate for a locker that waits on it is a deadlock: one gets 40P01, and neither hangs" "$(esccycle pgcolumnar)" "pre:1024,0 dl:1"

# ---- #2474 review: ON CONFLICT DO UPDATE reads carried records at latest snapshot --------
# a inserts a child row (FOR KEY SHARE on parent row 1). b runs a non-key UPDATE of row 1
# (creating row 2 with a carried record naming a) and stays open. c runs a key-changing
# ON CONFLICT DO UPDATE (statement snapshot predates b's commit) and waits for b. Once b
# commits, c must still wait for a's carried record and fail with 23503, leaving 0 orphans.
upsert_carried_key() {
	local tp="uck${1:0:1}" tc w2 u2 orphans
	tc="${tp}_c"
	psql_run "DROP TABLE IF EXISTS $tc, $tp CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $tp (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	psql_run "CREATE TABLE $tc (pid int REFERENCES $tp(id));" >/dev/null
	psql_run "INSERT INTO $tp VALUES (1, 1);" >/dev/null
	send a "BEGIN; INSERT INTO $tc VALUES (1);"
	sess_sync a "ucka$tp" >/dev/null
	send b "BEGIN; UPDATE $tp SET v = 2 WHERE id = 1;"
	sess_sync b "uckb$tp" >/dev/null
	send c "\\echo <<uckc0$tp>>"
	send c "BEGIN; INSERT INTO $tp VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET id = 2, v = 99;"
	send c "\\echo <<uckc1$tp>>"
	observe c "uckc1$tp" >/dev/null
	send b "COMMIT;"
	sess_sync b "uckb2$tp" >/dev/null
	w2="$(observe c "uckc1$tp")"
	send a "COMMIT;"
	sess_sync a "ucka2$tp" >/dev/null
	sess_sync c "uckc2$tp" >/dev/null
	u2="$(since c "uckc0$tp")"
	if [ "$u2" = ok ]; then
		send c "COMMIT;"
	else
		send c "ROLLBACK;"
	fi
	sess_sync c "uckc3$tp" >/dev/null
	orphans="$(q "SELECT count(*) FROM $tc WHERE NOT EXISTS (SELECT 1 FROM $tp WHERE $tp.id = $tc.pid)")"
	echo "w:$w2 u2:$u2 orphans:$orphans"
}
check "heap control: a key-changing ON CONFLICT DO UPDATE that waited for a non-key UPDATE still waits for an open child INSERT's FOR KEY SHARE and leaves no orphan" \
	"$(upsert_carried_key heap)" "w:waits u2:23503 orphans:0"
check "a key-changing ON CONFLICT DO UPDATE that waited for a non-key UPDATE still waits for an open child INSERT's carried FOR KEY SHARE and leaves no orphan" \
	"$(upsert_carried_key pgcolumnar)" "w:waits u2:23503 orphans:0"

# Same setup, with a non-key ON CONFLICT DO UPDATE: c must carry a's FOR KEY SHARE forward
# onto its new version so a DELETE while a is still open waits (55P03 under lock_timeout).
upsert_carried_nokey() {
	local tp="ucn${1:0:1}" tc u2 d orphans
	tc="${tp}_c"
	psql_run "DROP TABLE IF EXISTS $tc, $tp CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $tp (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	psql_run "CREATE TABLE $tc (pid int REFERENCES $tp(id));" >/dev/null
	psql_run "INSERT INTO $tp VALUES (1, 1);" >/dev/null
	send a "BEGIN; INSERT INTO $tc VALUES (1);"
	sess_sync a "ucna$tp" >/dev/null
	send b "BEGIN; UPDATE $tp SET v = 2 WHERE id = 1;"
	sess_sync b "ucnb$tp" >/dev/null
	send c "\\echo <<ucnc0$tp>>"
	send c "BEGIN; INSERT INTO $tp VALUES (1, 99) ON CONFLICT (id) DO UPDATE SET v = 99;"
	send c "\\echo <<ucnc1$tp>>"
	observe c "ucnc1$tp" >/dev/null
	send b "COMMIT;"
	sess_sync b "ucnb2$tp" >/dev/null
	sess_sync c "ucnc2$tp" >/dev/null
	u2="$(since c "ucnc0$tp")"
	if [ "$u2" = ok ]; then
		send c "COMMIT;"
	else
		send c "ROLLBACK;"
	fi
	sess_sync c "ucnc3$tp" >/dev/null
	d="$(q_state "DELETE FROM $tp WHERE id = 1")"
	send a "COMMIT;"
	sess_sync a "ucna2$tp" >/dev/null
	orphans="$(q "SELECT count(*) FROM $tc WHERE NOT EXISTS (SELECT 1 FROM $tp WHERE $tp.id = $tc.pid)")"
	echo "u2:$u2 del:$d orphans:$orphans"
}
check "heap control: a non-key ON CONFLICT DO UPDATE that waited for a non-key UPDATE keeps an open child INSERT's FOR KEY SHARE so a DELETE waits and leaves no orphan" \
	"$(upsert_carried_nokey heap)" "u2:ok del:55P03 orphans:0"
check "a non-key ON CONFLICT DO UPDATE that waited for a non-key UPDATE carries an open child INSERT's FOR KEY SHARE forward so a DELETE waits and leaves no orphan" \
	"$(upsert_carried_nokey pgcolumnar)" "u2:ok del:55P03 orphans:0"

# ---- #2474 review: expire skips a group holding a live carried record --------------------
expire_carried() {
	local tp="ecp" tc="ecc" live orphans ended
	psql_run "DROP TABLE IF EXISTS $tc, $tp CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $tp (id int PRIMARY KEY, ts timestamptz NOT NULL, v int) USING pgcolumnar;" >/dev/null
	psql_run "SELECT pgcolumnar.set_options('$tp', ttl_column => 'ts', ttl_interval => '1 day');" >/dev/null
	psql_run "CREATE TABLE $tc (pid int REFERENCES $tp(id));" >/dev/null
	psql_run "INSERT INTO $tp VALUES (1, now() - interval '10 days', 1);" >/dev/null
	send a "BEGIN; INSERT INTO $tc VALUES (1);"
	sess_sync a "ecpa" >/dev/null
	psql_run "UPDATE $tp SET v = 2 WHERE id = 1;" >/dev/null
	live="$(qt "SELECT pgcolumnar.expire('$tp')")"
	send a "COMMIT;"
	sess_sync a "ecpb" >/dev/null
	orphans="$(q "SELECT count(*) FROM $tc WHERE NOT EXISTS (SELECT 1 FROM $tp WHERE $tp.id = $tc.pid)")"
	psql_run "DELETE FROM $tc;" >/dev/null
	ended="$(qt "SELECT pgcolumnar.expire('$tp')")"
	echo "live:$live|orphans:$orphans ended:$ended"
}
check "expire keeps the row group of a moved row whose carried record names an open child INSERT's FOR KEY SHARE, and retires it once the holder commits" \
	"$(expire_carried)" "live:0|orphans:0 ended:2"

# ---- #2474 review: escalated SKIP LOCKED releases newly taken gates when skipping --------
esc_skip_no_leak() {
	local ta="esa${1:0:1}" tb="esb${1:0:1}" pre=- skip1 free1 skip2 free2
	psql_run "DROP TABLE IF EXISTS $ta, $tb CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $ta (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	psql_run "CREATE TABLE $tb (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	[ "$1" = pgcolumnar ] && psql_run "SELECT pgcolumnar.set_options('$ta', stripe_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO $ta SELECT g, 0 FROM generate_series(1, 1022) g;" >/dev/null
	psql_run "INSERT INTO $tb VALUES (1, 0), (2, 0), (3, 0);" >/dev/null
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $ta ORDER BY id FOR KEY SHARE) s;"
	sess_sync a "esaa$ta" >/dev/null
	[ "$1" = pgcolumnar ] && pre="$(budget a)"
	send b "BEGIN; SELECT id FROM $tb WHERE id = 1 FOR UPDATE;"
	sess_sync b "esab1$ta" >/dev/null
	send a "\\echo <<esaa1$ta>>"
	send a "SELECT count(*) FROM (SELECT id FROM $tb WHERE id = 1 FOR UPDATE SKIP LOCKED) s;"
	sess_sync a "esaa2$ta" >/dev/null
	skip1="$(since a "esaa1$ta")"; skip1="${skip1#ok:}"
	free1="$(qt "SELECT 'ok:' || id FROM $tb WHERE id = 3 FOR UPDATE NOWAIT")"
	send b "ROLLBACK;"
	sess_sync b "esab2$ta" >/dev/null
	send b "BEGIN; DELETE FROM $tb WHERE id = 2;"
	sess_sync b "esab3$ta" >/dev/null
	send a "\\echo <<esaa3$ta>>"
	send a "SELECT count(*) FROM (SELECT id FROM $tb WHERE id = 2 FOR UPDATE SKIP LOCKED) s;"
	sess_sync a "esaa4$ta" >/dev/null
	skip2="$(since a "esaa3$ta")"; skip2="${skip2#ok:}"
	free2="$(qt "SELECT 'ok:' || id FROM $tb WHERE id = 3 FOR UPDATE NOWAIT")"
	send b "ROLLBACK;"
	sess_sync b "esab4$ta" >/dev/null
	send a "ROLLBACK;"
	sess_sync a "esaa5$ta" >/dev/null
	echo "pre:$pre skip1:$skip1 free1:$free1 skip2:$skip2 free2:$free2"
}
check "heap control: a SKIP LOCKED that skips a busy row after 1022 locks on another table leaves a free row on that table lockable NOWAIT" \
	"$(esc_skip_no_leak heap)" "pre:- skip1:0 free1:ok:3 skip2:0 free2:ok:3"
check "an escalated SKIP LOCKED that skips a busy row on another table releases its newly taken gates so a free row on that table stays lockable NOWAIT" \
	"$(esc_skip_no_leak pgcolumnar)" "pre:1024,0 skip1:0 free1:ok:3 skip2:0 free2:ok:3"

# ---- #2474 review: escalated SKIP LOCKED following an update-then-delete chain ----------
# a reaches the budget on ta (0 gates on tb). b runs a non-key UPDATE then a DELETE on tb
# row 1 in one open transaction. a runs FOR KEY SHARE SKIP LOCKED on tb row 1, follows to
# the new version (taking the gates a second time, ALREADY_HELD), and skips. Both gate
# acquisitions must be released so a holds 0 gates on tb and another session can lock free
# row 3 FOR UPDATE NOWAIT. On heap, SKIP LOCKED waits in the update chain (hitting
# lock_timeout inside a savepoint), and free row 3 still stays lockable NOWAIT.
esc_skip_follow_no_leak() {
	local ta="esfa${1:0:1}" tb="esfb${1:0:1}" pre=- skip gates free
	psql_run "DROP TABLE IF EXISTS $ta, $tb CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $ta (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	psql_run "CREATE TABLE $tb (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	[ "$1" = pgcolumnar ] && psql_run "SELECT pgcolumnar.set_options('$ta', stripe_row_limit => 1000);" >/dev/null
	psql_run "INSERT INTO $ta SELECT g, 0 FROM generate_series(1, 1022) g;" >/dev/null
	psql_run "INSERT INTO $tb VALUES (1, 0), (2, 0), (3, 0);" >/dev/null
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $ta ORDER BY id FOR KEY SHARE) s;"
	sess_sync a "esfaa$ta" >/dev/null
	[ "$1" = pgcolumnar ] && pre="$(budget a)"
	send b "BEGIN; UPDATE $tb SET v = 1 WHERE id = 1; DELETE FROM $tb WHERE id = 1;"
	sess_sync b "esfab1$ta" >/dev/null
	send a "SAVEPOINT sp;"
	send a "\\echo <<esfaa1$ta>>"
	send a "SET LOCAL lock_timeout = '2s'; SELECT count(*) FROM (SELECT id FROM $tb WHERE id = 1 FOR KEY SHARE SKIP LOCKED) s;"
	sess_sync a "esfaa2$ta" >/dev/null
	skip="$(since a "esfaa1$ta")"; skip="${skip#ok:}"
	if [ "$skip" != 0 ]; then
		send a "ROLLBACK TO SAVEPOINT sp;"
		sess_sync a "esfaa3$ta" >/dev/null
	fi
	if [ "$1" = pgcolumnar ]; then
		gates="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_a' AND l.locktype = 'advisory' AND l.objsubid = 115 AND l.granted")"
	fi
	free="$(qt "SELECT 'ok:' || id FROM $tb WHERE id = 3 FOR UPDATE NOWAIT")"
	send b "ROLLBACK;"
	sess_sync b "esfab2$ta" >/dev/null
	send a "ROLLBACK;"
	sess_sync a "esfaa4$ta" >/dev/null
	if [ "$1" = pgcolumnar ]; then
		echo "pre:$pre skip:$skip gates:$gates free:$free"
	else
		echo "pre:$pre free:$free"
	fi
}
check "heap control: after FOR KEY SHARE SKIP LOCKED meets an open update-then-delete on row 1, free row 3 stays lockable NOWAIT" \
	"$(esc_skip_follow_no_leak heap)" "pre:- free:ok:3"
check "an escalated FOR KEY SHARE SKIP LOCKED that follows an open update-then-delete chain releases every gate count it took so a free row stays lockable NOWAIT" \
	"$(esc_skip_follow_no_leak pgcolumnar)" "pre:1024,0 skip:0 gates:0 free:ok:3"

# ---- #2474 review: escalated SKIP LOCKED refused by the gate queue alone ----------------
# E1 (a) holds escalated FOR KEY SHARE on tb; P (b) queues FOR UPDATE behind E1 on tb's
# mode gate. E2 (c), escalated on ta, tries FOR KEY SHARE SKIP LOCKED on free row 1200 of
# tb: E2 takes ROW_GATE_ESCALATORS, is refused by the queue alone on the mode gate, and
# must release ROW_GATE_ESCALATORS. Once E1 and P commit, a later escalated FOR UPDATE
# NOWAIT on row 1300 must succeed (ok:1300), not 55P03.
esc_skip_queue_no_leak() {
	local ta="esqa${1:0:1}" tb="esqb${1:0:1}" pre=- w skip gates free
	psql_run "DROP TABLE IF EXISTS $ta, $tb CASCADE;" >/dev/null 2>&1
	psql_run "CREATE TABLE $ta (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	psql_run "CREATE TABLE $tb (id int PRIMARY KEY, v int) USING $1;" >/dev/null
	if [ "$1" = pgcolumnar ]; then
		psql_run "SELECT pgcolumnar.set_options('$ta', stripe_row_limit => 1000);" >/dev/null
		psql_run "SELECT pgcolumnar.set_options('$tb', stripe_row_limit => 1000);" >/dev/null
	fi
	psql_run "INSERT INTO $ta SELECT g, 0 FROM generate_series(1, 1022) g;" >/dev/null
	psql_run "INSERT INTO $tb SELECT g, 0 FROM generate_series(1, 1500) g;" >/dev/null
	send a "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $tb WHERE id <= 1100 ORDER BY id FOR KEY SHARE) s;"
	sess_sync a "esqa1$ta" >/dev/null
	send b "BEGIN; SELECT id FROM $tb WHERE id = 1 FOR UPDATE;"
	send b "\\echo <<esqb1$ta>>"
	w="$(observe b "esqb1$ta")"
	send c "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $ta ORDER BY id FOR KEY SHARE) s;"
	sess_sync c "esqc1$ta" >/dev/null
	[ "$1" = pgcolumnar ] && pre="$(budget c)"
	send c "\\echo <<esqc2$ta>>"
	send c "SELECT count(*) FROM (SELECT id FROM $tb WHERE id = 1200 FOR KEY SHARE SKIP LOCKED) s;"
	sess_sync c "esqc3$ta" >/dev/null
	skip="$(since c "esqc2$ta")"; skip="${skip#ok:}"
	send a "COMMIT;"
	sess_sync a "esqa2$ta" >/dev/null
	sess_sync b "esqb2$ta" >/dev/null
	send b "COMMIT;"
	sess_sync b "esqb3$ta" >/dev/null
	if [ "$1" = pgcolumnar ]; then
		gates="$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_c' AND l.locktype = 'advisory' AND l.objsubid = 115 AND l.granted")"
	fi
	free="$(qt "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $ta ORDER BY id FOR KEY SHARE) s; SELECT 'ok:' || id FROM $tb WHERE id = 1300 FOR UPDATE NOWAIT; ROLLBACK;" | tail -1)"
	send c "ROLLBACK;"
	sess_sync c "esqc4$ta" >/dev/null
	if [ "$1" = pgcolumnar ]; then
		echo "pre:$pre w:$w skip:$skip gates:$gates free:$free"
	else
		echo "pre:$pre w:$w free:$free"
	fi
}
check "heap control: after FOR KEY SHARE SKIP LOCKED runs beside a queued FOR UPDATE, a later FOR UPDATE NOWAIT on another free row succeeds" \
	"$(esc_skip_queue_no_leak heap)" "pre:- w:waits free:ok:1300"
check "an escalated FOR KEY SHARE SKIP LOCKED refused by the gate queue alone releases its escalators gate so a later escalated FOR UPDATE NOWAIT succeeds" \
	"$(esc_skip_queue_no_leak pgcolumnar)" "pre:1024,0 w:waits skip:0 gates:0 free:ok:1300"

# ---- #2474 review: re-locking own FOR UPDATE row in weaker mode beside an escalator ------
relock_weaker_vs_esc() {
	local t="rwv${1:0:1}" ao
	fresh4 "$t" "$1"
	send a "BEGIN; SELECT id FROM $t WHERE id = 1 FOR UPDATE;"
	sess_sync a "rwva1$t" >/dev/null
	send b "BEGIN; SELECT count(*) FROM (SELECT 1 FROM $t WHERE id BETWEEN 2 AND 1501 ORDER BY id FOR UPDATE) s;"
	sess_sync b "rwvb1$t" >/dev/null
	send a "\\echo <<rwva2$t>>"
	send a "SELECT id FROM $t WHERE id = 1 FOR KEY SHARE NOWAIT;"
	sess_sync a "rwva3$t" >/dev/null
	ao="$(since a "rwva2$t")"
	send a "ROLLBACK;"
	send b "ROLLBACK;"
	sess_sync a "rwva4$t" >/dev/null
	sess_sync b "rwvb2$t" >/dev/null
	echo "$ao"
}
check "heap control: a session holding FOR UPDATE on row 1 can re-lock row 1 FOR KEY SHARE NOWAIT while another session locks 1500 other rows FOR UPDATE" \
	"$(relock_weaker_vs_esc heap)" "ok:1"
check "a session holding FOR UPDATE on row 1 can re-lock row 1 FOR KEY SHARE NOWAIT while an escalator holds FOR UPDATE on other rows of the same table" \
	"$(relock_weaker_vs_esc pgcolumnar)" "ok:1"

# ---- #2557: a writer waits for a carried holder with its mark taken back -----------------
# A KeyShare lock that a's transaction holds is carried to the row's new version by a
# committed non-key UPDATE, c's. d's DELETE or key UPDATE of that version waits for a. It
# must wait as heap does, before its mark can be seen. With the mark up, a's next lock of
# the row, or a's follow to that version, waits for d: 40P01 (MARKUPDEL, MARKUPUPD).
# carrywait KIND T AM ISO FIRST DSQL [SECOND]
#   twice: a runs FIRST, c commits, d waits, a runs SECOND. No hold point.
#     -> "d:<waits|none> a:<a's SECOND> D:<d's outcome>"
#   follow: a's FIRST pauses at the follow's pin on the version b wrote, holding two row
#     tags; b and c commit, d waits, and a goes on. Heap has no hold point, so there a's
#     FIRST ends before c starts, and "hold" and "paused" are "-".
#     -> "hold:<a in the hold> d:<waits|none> paused:<a still in it then> a:<> D:<>"
carrywait() {
	local kind="$1" t="$2" am="$3" iso="$4" f="${5//@/$2}" dq="${6//@/$2}" s="${7:-}" beg="BEGIN;" i h="-" p="-" dw=none ao dp dd
	s="${s//@/$t}"
	[ "$iso" = rr ] && beg="BEGIN ISOLATION LEVEL REPEATABLE READ;"
	fresh "$t" "$am"
	psql_run "CREATE TABLE ${t}_c (pid int REFERENCES $t (id));" >/dev/null
	if [ "$kind" = twice ]; then
		send a "$beg $f;"
		sess_sync a "${t}a0" >/dev/null
	else
		send b "BEGIN; UPDATE $t SET v = 5 WHERE id = 1;"
		sess_sync b "${t}b" >/dev/null
		send a "\\echo <<${t}a>>"
		send a "SET pgcolumnar.row_lock_hold_ms = 4000; SET pgcolumnar.row_lock_count_hold = 'pin'; $beg $f;"
		if [ "$am" = pgcolumnar ]; then h="$(in_hold_tags a 2)"; else sess_sync a "${t}a1" >/dev/null; fi
		send b "COMMIT;"
		sess_sync b "${t}b2" >/dev/null
	fi
	q "UPDATE $t SET v = 6 WHERE id = 1" >/dev/null
	env PGAPPNAME=rp_d PGOPTIONS='-c statement_timeout=30s' PATH="$PGC_BINDIR:$PATH" \
		psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate \
		-c "$dq" >"$W/cw_$t.out" 2>&1 &
	dp=$!
	for i in $(seq 1 200); do
		[ "$(q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity s USING (pid) WHERE s.application_name = 'rp_d' AND NOT l.granted")" -gt 0 ] 2>/dev/null && { dw=waits; break; }
		kill -0 $dp 2>/dev/null || break
		sleep 0.05
	done
	if [ "$kind" = twice ]; then
		send a "\\echo <<${t}a>>"
		send a "$s;"
	elif [ "$am" = pgcolumnar ]; then
		p="$(q "SELECT CASE count(*) WHEN 1 THEN 'yes' ELSE 'no' END FROM pg_stat_activity WHERE application_name = 'rp_a' AND wait_event_type = 'Extension'")"
	fi
	sess_sync a "${t}a2" >/dev/null
	ao="$(since a "${t}a")"
	send a "COMMIT; RESET pgcolumnar.row_lock_hold_ms; RESET pgcolumnar.row_lock_count_hold;"
	sess_sync a "${t}a3" >/dev/null
	wait $dp
	dd="$(sed -n 's/^ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$W/cw_$t.out" | head -1)"
	if [ "$kind" = twice ]; then echo "d:$dw a:$ao D:${dd:-ok}"; else echo "hold:$h d:$dw paused:$p a:$ao D:${dd:-ok}"; fi
}
check "heap control: at READ COMMITTED, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_cicirc heap rc "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1" "INSERT INTO @_c VALUES (1)")" "d:waits a:ok D:23503"
check "at READ COMMITTED, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_cicirc pgcolumnar rc "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1" "INSERT INTO @_c VALUES (1)")" "d:waits a:ok D:23503"
check "heap control: at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_ksksrc heap rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:6 D:ok"
check "at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_ksksrc pgcolumnar rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:6 D:ok"
check "heap control: at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_kuksrc heap rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "UPDATE @ SET id = 9001 WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:6 D:ok"
check "at READ COMMITTED, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_kuksrc pgcolumnar rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "UPDATE @ SET id = 9001 WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:6 D:ok"
check "heap control: at REPEATABLE READ, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_cicirr heap rr "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1" "INSERT INTO @_c VALUES (1)")" "d:waits a:ok D:23503"
check "at REPEATABLE READ, a second child INSERT does not deadlock with a DELETE of the parent that waits for the first one's lock, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_cicirr pgcolumnar rr "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1" "INSERT INTO @_c VALUES (1)")" "d:waits a:ok D:23503"
check "heap control: at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_ksksrr heap rr "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:0 D:ok"
check "at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a DELETE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_ksksrr pgcolumnar rr "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:0 D:ok"
check "heap control: at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_kuksrr heap rr "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "UPDATE @ SET id = 9001 WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:0 D:ok"
check "at REPEATABLE READ, a second FOR KEY SHARE does not deadlock with a key UPDATE that waits for the first one, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_kuksrr pgcolumnar rr "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "UPDATE @ SET id = 9001 WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE")" "d:waits a:ok:0 D:ok"
check "heap control: at READ COMMITTED, a FOR UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_furc heap rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR UPDATE")" "d:waits a:ok:6 D:ok"
check "at READ COMMITTED, a FOR UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_furc pgcolumnar rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "SELECT v FROM @ WHERE id = 1 FOR UPDATE")" "d:waits a:ok:6 D:ok"
check "heap control: at READ COMMITTED, an UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwh_uprc heap rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "UPDATE @ SET v = 8 WHERE id = 1 RETURNING v")" "d:waits a:ok:8 D:ok"
check "at READ COMMITTED, an UPDATE does not deadlock with a DELETE that waits for the same transaction's FOR KEY SHARE, carried by a committed non-key UPDATE" \
	"$(carrywait twice cwc_uprc pgcolumnar rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1" "UPDATE @ SET v = 8 WHERE id = 1 RETURNING v")" "d:waits a:ok:8 D:ok"
check "heap control: at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwh_fksrc heap rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1")" "hold:- d:waits paused:- a:ok:0 D:ok"
check "at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwc_fksrc pgcolumnar rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1")" "hold:yes d:waits paused:yes a:ok:0 D:ok"
check "heap control: at READ COMMITTED, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwh_fcirc heap rc "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1")" "hold:- d:waits paused:- a:ok D:23503"
check "at READ COMMITTED, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwc_fcirc pgcolumnar rc "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1")" "hold:yes d:waits paused:yes a:ok D:23503"
check "heap control: at REPEATABLE READ, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwh_fksrr heap rr "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1")" "hold:- d:waits paused:- a:ok:0 D:ok"
check "at REPEATABLE READ, a FOR KEY SHARE part-way along the versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwc_fksrr pgcolumnar rr "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "DELETE FROM @ WHERE id = 1")" "hold:yes d:waits paused:yes a:ok:0 D:ok"
check "heap control: at REPEATABLE READ, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwh_fcirr heap rr "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1")" "hold:- d:waits paused:- a:ok D:23503"
check "at REPEATABLE READ, a child INSERT whose check is part-way along the parent's versions does not deadlock with a DELETE of the newest one that waits for it" \
	"$(carrywait follow cwc_fcirr pgcolumnar rr "INSERT INTO @_c VALUES (1)" "DELETE FROM @ WHERE id = 1")" "hold:yes d:waits paused:yes a:ok D:23503"
check "heap control: at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a key UPDATE of the newest one that waits for it" \
	"$(carrywait follow cwh_fkurc heap rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "UPDATE @ SET id = 9001 WHERE id = 1")" "hold:- d:waits paused:- a:ok:0 D:ok"
check "at READ COMMITTED, a FOR KEY SHARE part-way along the versions does not deadlock with a key UPDATE of the newest one that waits for it" \
	"$(carrywait follow cwc_fkurc pgcolumnar rc "SELECT v FROM @ WHERE id = 1 FOR KEY SHARE" "UPDATE @ SET id = 9001 WHERE id = 1")" "hold:yes d:waits paused:yes a:ok:0 D:ok"

# carryown T AM SQL (#2558 review): a's own KeyShare lock is carried to the row's new
# version, and a then writes that version. It must not wait for itself (SELFCARRIED: an
# assertion failure ends the backend). One psql runs a, and \! runs the other session, so
# a lost backend cannot break a fifo. -> "<a's outcome>|<rows with key 1>"
carryown() {
	local t="$1" am="$2" dq="${3//@/$1}" out i
	# an arm before may have lost the server: each arm must fail on its own result
	for i in $(seq 1 150); do [ "$(q "SELECT 1" 2>/dev/null)" = 1 ] && break; sleep 0.2; done
	fresh "$t" "$am"
	out="$(env PGOPTIONS='-c statement_timeout=30s' PATH="$PGC_BINDIR:$PATH" \
		psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -qAtX -v VERBOSITY=sqlstate -v ON_ERROR_STOP=1 2>&1 <<-SQL
			BEGIN;
			SELECT 'locked' FROM $t WHERE id = 1 FOR KEY SHARE;
			\! psql -h 127.0.0.1 -p $PGC_PORT -U postgres -d $PGC_DB -qAtX -c "UPDATE $t SET v = 6 WHERE id = 1 RETURNING 'updated'"
			$dq;
			COMMIT;
			SELECT 'done';
		SQL
	)"
	echo "$(tr '\n' ' ' <<<"$out" | sed 's/ *$//')|$(q "SELECT count(*) FROM $t WHERE id = 1")"
}
check "heap control: at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can DELETE the row" \
	"$(carryown coh_del heap "DELETE FROM @ WHERE id = 1")" "locked updated done|0"
check "at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can DELETE the row" \
	"$(carryown cop_del pgcolumnar "DELETE FROM @ WHERE id = 1")" "locked updated done|0"
check "heap control: at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can change the row's key" \
	"$(carryown coh_key heap "UPDATE @ SET id = 9001 WHERE id = 1")" "locked updated done|0"
check "at READ COMMITTED, a transaction whose own FOR KEY SHARE a committed non-key UPDATE carried to the row's new version can change the row's key" \
	"$(carryown cop_key pgcolumnar "UPDATE @ SET id = 9001 WHERE id = 1")" "locked updated done|0"

check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"

pgc_summary
