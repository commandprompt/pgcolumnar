#!/usr/bin/env bash
#
# pgColumnar: a foreign-key action at REPEATABLE READ or SERIALIZABLE does not
# change a columnar child row the transaction's snapshot never saw (#2462).
#
# A referential action (ON DELETE CASCADE, ON DELETE SET NULL, ON UPDATE CASCADE)
# runs its DELETE or UPDATE of the child at the latest snapshot, so that it finds
# every referencing row, and passes the transaction snapshot as the crosscheck
# (ri_PerformCheck with detectNewRows). core does this only at REPEATABLE READ and
# SERIALIZABLE. A row the action reaches that the crosscheck cannot see was
# committed after the transaction began: heap_delete and heap_update return
# TM_Updated for it and the executor raises 40001. pgcolumnar's tuple_delete and
# tuple_update ignored the crosscheck, so the action deleted or changed that row
# and the transaction committed.
#
# The shape, for every case: a heap parent with rows 1 and 2, a child with row
# (10, 1). T begins, reads the child (its snapshot), and waits at a gate. Another
# session inserts (11, 1) and commits. T then deletes or rekeys parent 1 and
# commits. Each check runs the identical steps on a heap child and on a columnar
# child, and its expected value names both: the heap half is the answer.
#
# Foreign keys that reference a columnar table are refused at DDL (fk_referencing),
# so the parent is heap here.
#
# The partitioned child is the cross-partition move: ON UPDATE CASCADE moves both
# rows to another partition, which core runs as a delete (with changingPart) and an
# insert, so the delete path's crosscheck is the one that decides.
#
# The last two arms continue T after the 40001 (psql's ON_ERROR_ROLLBACK) and
# commit it, then read and change the rows from another session: a refused action
# must leave nothing behind.
#
# Usage:  test/fk_crosscheck.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

wait_for_app() {	# wait_for_app APPLICATION_NAME -> its pid, once it has named itself
	local i pid=""
	for i in $(seq 1 300); do
		pid="$(q "SELECT pid FROM pg_stat_activity WHERE application_name = '$1'")"
		[ -n "$pid" ] && break
		sleep 0.1
	done
	echo "$pid"
}

# race CHILD ISOLATION RACER_SQL [continue]
#   T begins at ISOLATION, reads CHILD (its snapshot), and waits on an advisory lock
#   a gate session holds. Meanwhile another session inserts (11, 1) into CHILD, or
#   the row NEWROW names, and commits. With BETWEEN set, the function it names runs
#   there instead, given CHILD. Then the gate is released and T runs RACER_SQL and commits.
#   Prints the SQLSTATE of T's first error, else T's last output line, else "ok".
#   With "continue", T runs with ON_ERROR_ROLLBACK, so it goes on past an error and
#   commits; then it prints "<first SQLSTATE or ok>|<last output line>".
race() {
	local child="$1" iso="$2" racer_sql="$3" mode="${4:-}" key=2462 out="$PGC_WORKDIR/race_$1.out"
	local gate gate_pid snap_pid racer rc got last vars
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		-c "SELECT pg_advisory_lock($key); SET application_name = 'xc_gate'; SELECT pg_sleep(600);" >/dev/null 2>&1 &
	gate=$!
	gate_pid="$(wait_for_app xc_gate)"
	if [ "$mode" = continue ]; then vars="-v ON_ERROR_ROLLBACK=on"; else vars="-v ON_ERROR_STOP=1"; fi
	# shellcheck disable=SC2086
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -Atq \
		$vars -v VERBOSITY=sqlstate >"$out" 2>&1 <<SQL &
BEGIN ISOLATION LEVEL $iso;
SELECT count(*) FROM $child \\g /dev/null
SET application_name = 'xc_snap';
SELECT pg_advisory_lock_shared($key) \\g /dev/null
$racer_sql;
COMMIT;
SQL
	racer=$!
	snap_pid="$(wait_for_app xc_snap)"
	if [ -n "${BETWEEN:-}" ]; then
		"$BETWEEN" "$child"
	else
		psql_run "INSERT INTO $child VALUES (${NEWROW:-11, 1}, 0)" >/dev/null
	fi
	q "SELECT pg_terminate_backend(${gate_pid:-0})" >/dev/null
	wait "$gate" 2>/dev/null
	wait "$racer"; rc=$?
	if [ -z "$gate_pid" ] || [ -z "$snap_pid" ]; then
		echo "no session (gate ${gate_pid:-none}, racer ${snap_pid:-none})"
		return
	fi
	got="$(sed -n 's/^.*ERROR:[[:space:]]*\([0-9A-Z]\{5\}\).*$/\1/p' "$out" | head -1)"
	[ -z "$got" ] && [ "$rc" -ne 0 ] && got="psql rc=$rc"	# a crash prints no SQLSTATE
	last="$(grep -v -e 'ERROR:' -e '^\(BEGIN\|COMMIT\|ROLLBACK\|SET\|INSERT 0 [0-9]*\|UPDATE [0-9]*\|DELETE [0-9]*\)$' "$out" | tail -1)"
	if [ "$mode" = continue ]; then
		echo "${got:-ok}|${last}"
	else
		[ -z "$got" ] && got="$last"
		echo "${got:-ok}"
	fi
}

# fresh NAME AM CASE: the parent NAME_p (1, 2) and the child NAME holding (10, 1).
#   CASE del_cascade | del_setnull | upd_cascade | move (a child partitioned on pid,
#   ON UPDATE CASCADE, so rekeying parent 1 to 150 moves the rows to p2).
fresh() {
	local t="$1" am="$2" c="$3" fk
	case "$c" in
		del_cascade) fk="ON DELETE CASCADE" ;;
		del_setnull) fk="ON DELETE SET NULL" ;;
		upd_cascade|move) fk="ON UPDATE CASCADE" ;;
	esac
	psql_run "DROP TABLE IF EXISTS $t; DROP TABLE IF EXISTS ${t}_p;
		CREATE TABLE ${t}_p (id int PRIMARY KEY);
		INSERT INTO ${t}_p VALUES (1), (2), (150);" >/dev/null
	if [ "$c" = move ]; then
		psql_run "CREATE TABLE $t (id int, pid int REFERENCES ${t}_p $fk, v int) PARTITION BY RANGE (pid);
			CREATE TABLE ${t}_1 PARTITION OF $t FOR VALUES FROM (0) TO (100) USING $am;
			CREATE TABLE ${t}_2 PARTITION OF $t FOR VALUES FROM (100) TO (200) USING $am;
			INSERT INTO $t VALUES (10, 1, 0);" >/dev/null
	else
		psql_run "CREATE TABLE $t (id int PRIMARY KEY, pid int REFERENCES ${t}_p $fk, v int) USING $am;
			INSERT INTO $t VALUES (10, 1, 0);" >/dev/null
	fi
}

action_of() {	# action_of CASE NAME -> T's statement on the parent
	case "$1" in
		del_*) echo "DELETE FROM ${2}_p WHERE id = 1" ;;
		upd_cascade) echo "UPDATE ${2}_p SET id = 3 WHERE id = 1" ;;
		move) echo "UPDATE ${2}_p SET id = 151 WHERE id = 1" ;;
	esac
}

# rows NAME -> "child id:pid,... / parent ids"
rows() {
	q "SELECT coalesce((SELECT string_agg(id || ':' || coalesce(pid::text, 'null'), ',' ORDER BY id) FROM $1), 'none')
		|| '/' || (SELECT string_agg(id::text, ',' ORDER BY id) FROM ${1}_p)"
}

# both CASE ISOLATION -> "heap=<outcome>|<rows> columnar=<outcome>|<rows>"
both() {
	local am t out=""
	for am in heap pgcolumnar; do
		t="xc_${1}_${2%% *}_${am:0:1}"; t="${t,,}"
		fresh "$t" "$am" "$1"
		out="$out ${am/pgcolumnar/columnar}=$(race "$t" "$2" "$(action_of "$1" "$t")")|$(rows "$t")"
	done
	echo "${out# }"
}

# ---- premise: the new child row is committed, and T's snapshot cannot see it -------------

for iso in "REPEATABLE READ" SERIALIZABLE "READ COMMITTED"; do
	tag="${iso%% *}"; tag="${tag,,}"
	out=""
	for am in heap pgcolumnar; do
		t="xc_pre_${tag}_${am:0:1}"
		fresh "$t" "$am" del_cascade
		out="$out ${am/pgcolumnar/columnar}=$(race "$t" "$iso" "SELECT count(*) FROM $t")|$(q "SELECT count(*) FROM $t")"
	done
	if [ "$iso" = "READ COMMITTED" ]; then
		check "premise (READ COMMITTED): row 11 is committed, and T's snapshot sees it" "${out# }" "heap=2|2 columnar=2|2"
	else
		check "premise ($iso): row 11 is committed, and T's snapshot does not see it" "${out# }" "heap=1|2 columnar=1|2"
	fi
done

# ---- REPEATABLE READ and SERIALIZABLE: 40001, and the child is unchanged ----------------

for iso in "REPEATABLE READ" SERIALIZABLE; do
	check "$iso: ON DELETE CASCADE into a columnar child fails with 40001 on a row T never saw, as heap" \
		"$(both del_cascade "$iso")" \
		"heap=40001|10:1,11:1/1,2,150 columnar=40001|10:1,11:1/1,2,150"
	check "$iso: ON DELETE SET NULL into a columnar child fails with 40001 on a row T never saw, as heap" \
		"$(both del_setnull "$iso")" \
		"heap=40001|10:1,11:1/1,2,150 columnar=40001|10:1,11:1/1,2,150"
	check "$iso: ON UPDATE CASCADE into a columnar child fails with 40001 on a row T never saw, as heap" \
		"$(both upd_cascade "$iso")" \
		"heap=40001|10:1,11:1/1,2,150 columnar=40001|10:1,11:1/1,2,150"
	check "$iso: ON UPDATE CASCADE that moves a columnar partition's rows fails with 40001 on a row T never saw, as heap" \
		"$(both move "$iso")" \
		"heap=40001|10:1,11:1/1,2,150 columnar=40001|10:1,11:1/1,2,150"
done

# ---- the controls: rows T can see are still changed --------------------------------------
#
# The concurrent row (11, 2) references the other parent, so the action reaches only
# rows T's snapshot holds: (10, 1), and (12, 1), which T inserted itself just before
# the action. The action must change both and commit. A check against the wrong
# snapshot, or one that reads the row after marking it deleted, refuses them.
seen() {	# seen ISOLATION -> per case and table, "<outcome>|<rows>"
	local c am t out=""
	for c in del_cascade del_setnull upd_cascade move; do
		for am in heap pgcolumnar; do
			t="xc_seen_${c}_${1%% *}_${am:0:1}"; t="${t,,}"
			fresh "$t" "$am" "$c"
			out="$out $c:${am/pgcolumnar/columnar}=$(NEWROW="11, 2" race "$t" "$1" "INSERT INTO $t VALUES (12, 1, 0);
$(action_of "$c" "$t")")|$(rows "$t")"
		done
	done
	echo "${out# }"
}
SEEN="del_cascade:heap=ok|11:2/2,150 del_cascade:columnar=ok|11:2/2,150"
SEEN="$SEEN del_setnull:heap=ok|10:null,11:2,12:null/2,150 del_setnull:columnar=ok|10:null,11:2,12:null/2,150"
SEEN="$SEEN upd_cascade:heap=ok|10:3,11:2,12:3/2,3,150 upd_cascade:columnar=ok|10:3,11:2,12:3/2,3,150"
SEEN="$SEEN move:heap=ok|10:151,11:2,12:151/2,150,151 move:columnar=ok|10:151,11:2,12:151/2,150,151"
for iso in "REPEATABLE READ" SERIALIZABLE; do
	check "$iso: every action still changes the columnar rows T saw and the row T inserted, beside a concurrent row of another parent, as heap" \
		"$(seen "$iso")" "$SEEN"
done

# ---- READ COMMITTED: no crosscheck, so the action reaches the new row too ---------------

check "READ COMMITTED: ON DELETE CASCADE deletes the row committed after T began too, as heap" \
	"$(both del_cascade "READ COMMITTED")" "heap=ok|none/2,150 columnar=ok|none/2,150"
check "READ COMMITTED: ON DELETE SET NULL nulls the row committed after T began too, as heap" \
	"$(both del_setnull "READ COMMITTED")" "heap=ok|10:null,11:null/2,150 columnar=ok|10:null,11:null/2,150"
check "READ COMMITTED: ON UPDATE CASCADE rekeys the row committed after T began too, as heap" \
	"$(both upd_cascade "READ COMMITTED")" "heap=ok|10:3,11:3/2,3,150 columnar=ok|10:3,11:3/2,3,150"
check "READ COMMITTED: ON UPDATE CASCADE moves the row committed after T began to the other partition too, as heap" \
	"$(both move "READ COMMITTED")" "heap=ok|10:151,11:151/2,150,151 columnar=ok|10:151,11:151/2,150,151"

# ---- a refused action leaves nothing behind --------------------------------------------
#
# T goes on past the 40001 and commits a change of its own to row 10. Then another
# session reads the rows and updates row 11, which T's action reached and was refused:
# a delete mark, a new version or a lock the refused action left would show as a wrong
# row there or as an error.
after() {	# after CASE -> "heap=<T's error>|<T's re-read>|<other session>|<rows> columnar=..."
	local am t out="" other
	for am in heap pgcolumnar; do
		t="xc_after_${1}_${am:0:1}"
		fresh "$t" "$am" "$1"
		out="$out ${am/pgcolumnar/columnar}=$(race "$t" "REPEATABLE READ" "$(action_of "$1" "$t");
UPDATE $t SET v = 1 WHERE id = 10;
SELECT string_agg(id || ':' || pid || ':' || v, ',' ORDER BY id) FROM $t" continue)"
		other="$(psql_block "UPDATE $t SET v = 2 WHERE id = 11")"
		out="$out|$other|$(q "SELECT string_agg(id || ':' || pid || ':' || v, ',' ORDER BY id) FROM $t")"
	done
	echo "${out# }"
}
check "REPEATABLE READ: after a refused ON DELETE CASCADE, T and then another session change both rows, as heap" \
	"$(after del_cascade)" \
	"heap=40001|10:1:1|ok|10:1:1,11:1:2 columnar=40001|10:1:1|ok|10:1:1,11:1:2"
check "REPEATABLE READ: after a refused ON UPDATE CASCADE, T and then another session change both rows, as heap" \
	"$(after upd_cascade)" \
	"heap=40001|10:1:1|ok|10:1:1,11:1:2 columnar=40001|10:1:1|ok|10:1:1,11:1:2"

# ---- a row an online rewrite moved is one T saw (#2463 review) -------------------------
#
# compact_rewrite copies live rows to new row numbers, in a row group its own
# transaction writes, so the crosscheck cannot see that group. The copied rows are
# still the rows T saw: the group records their source xmin, and
# pgcolumnar_row_satisfies_snapshot answers "visible" from it, as
# tuple_satisfies_snapshot does for ON CONFLICT (#2166). Without that branch, the
# action refused every moved row with 40001. jdatcmd's probe: 3000 rows, ids 1 to 10
# under parent 1, ids 11 to 900 deleted, so the one row group is a third dead and the
# rewrite moves T's ten rows. The heap control runs VACUUM there, which moves nothing.
moved_fresh() {	# moved_fresh NAME AM
	psql_run "DROP TABLE IF EXISTS $1; DROP TABLE IF EXISTS ${1}_p; DROP TABLE IF EXISTS ${1}_before;
		CREATE TABLE ${1}_p (id int PRIMARY KEY);
		INSERT INTO ${1}_p VALUES (1), (2);
		CREATE TABLE $1 (id int, pid int REFERENCES ${1}_p ON DELETE CASCADE, v int) USING $2;
		INSERT INTO $1 SELECT g, CASE WHEN g <= 10 THEN 1 ELSE 2 END, 0 FROM generate_series(1, 3000) g;
		DELETE FROM $1 WHERE id BETWEEN 11 AND 900;
		CREATE TABLE ${1}_before AS SELECT ctid AS t FROM $1 WHERE pid = 1;" >/dev/null
}
moved_between() {	# moved_between CHILD: rewrite it (VACUUM for heap), note what moved
	local rewrote
	case "$1" in
		*_h) psql_run "VACUUM $1" >/dev/null; rewrote=vacuum ;;
		*) rewrote="$(q "SELECT pgcolumnar.compact_rewrite('$1', 0.2)")" ;;
	esac
	echo "rewrote=${rewrote:-none} moved=$(q "SELECT count(*) FROM $1 WHERE pid = 1
		AND ctid NOT IN (SELECT t FROM ${1}_before)")/$(q "SELECT count(*) FROM $1 WHERE pid = 1")" \
		> "$PGC_WORKDIR/moved_$1.out"
}
mv_out=""
mv_note=()
for am in heap pgcolumnar; do
	t="xc_moved_${am:0:1}"
	moved_fresh "$t" "$am"
	got="$(BETWEEN=moved_between race "$t" "REPEATABLE READ" "DELETE FROM ${t}_p WHERE id = 1")"
	mv_out="$mv_out ${am/pgcolumnar/columnar}=$got|$(q "SELECT count(*) FROM $t WHERE pid = 1")"
	mv_note[${#mv_note[@]}]="$(cat "$PGC_WORKDIR/moved_$t.out" 2>/dev/null || echo "rewrite did not run")"
done
check "premise: compact_rewrite rewrote one group and moved all ten rows of parent 1 to new row numbers, and VACUUM moved none of heap's" \
	"heap: ${mv_note[0]} columnar: ${mv_note[1]}" \
	"heap: rewrote=vacuum moved=0/10 columnar: rewrote=1 moved=10/10"
# The arm carries the move count, so it cannot pass on a rewrite that moved nothing.
check "REPEATABLE READ: ON DELETE CASCADE deletes the columnar rows T saw that a concurrent compact_rewrite moved, as heap" \
	"${mv_out# } (${mv_note[1]##* })" \
	"heap=ok|0 columnar=ok|0 (moved=10/10)"

pgc_summary
