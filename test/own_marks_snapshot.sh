#!/usr/bin/env bash
#
# A transaction's own DELETE or UPDATE does not change which other transactions'
# deletes it sees (#2609).
#
# A row group's delete marks are one delete_vector row. A flush writes this
# transaction's version of it, with the marks already stored ORed in, and those
# can be marks of a transaction that committed after this one's snapshot. Before
# #2609, at REPEATABLE READ and SERIALIZABLE, the transaction then saw that other
# transaction's deletes. Or, when the group already had a committed delete, it saw
# the older version and no longer its own delete.
#
# Session A is a psql held open on a fifo; session B is q, which autocommits. In
# each arm:
#   A: BEGIN ISOLATION LEVEL ...; a read that takes the snapshot
#   B: deletes or updates a row of the group, and commits
#   A: deletes or updates another row of the same group
#   A: which of rows 205, 206, 207, 300, 476 and 900 it sees, and row 300's value
# The table has one row group, so every write is in the same group. Each arm runs
# on a heap table too, and heap's answer is the one expected.
#
# Usage:  test/own_marks_snapshot.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/lib/postgresql/18/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

W="$PGC_WORKDIR/oms"
mkdir -p "$W" && chmod 777 "$W"
mkfifo "$W/a.in"
env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
	-qAtX -v VERBOSITY=sqlstate <"$W/a.in" >"$W/a.out" 2>&1 &
APID=$!
exec {AFD}>"$W/a.in"
send() { printf '%s\n' "$1" >&"$AFD"; }
send "SET application_name = 'oms_a'; SET statement_timeout = '60s';"
sync() {	# sync: echo a new mark, MARK, and wait until A has answered up to it. Each
	# arm runs in a subshell, so a counter would repeat: the mark is made unique.
	local i
	MARK="${BASHPID}_${RANDOM}${RANDOM}"
	send "\\echo <<$MARK>>"
	for i in $(seq 1 600); do
		grep -q "^<<$MARK>>\$" "$W/a.out" 2>/dev/null && return 0
		sleep 0.1
	done
	echo "timeout waiting for session A" >&2
	return 1
}
since() {	# since MARK -> A's output after <<MARK>>, up to the next mark
	sed -n "/^<<$1>>\$/,\$p" "$W/a.out" | sed '1d' | sed '/^<<[0-9_]*>>$/,$d'
}

SEEN="SELECT coalesce(string_agg(id || CASE WHEN id = 300 THEN '=' || v ELSE '' END, ',' ORDER BY id), 'none')
      FROM oms WHERE id IN (205, 206, 207, 300, 476, 900);"

# arm AM ISO PRE B_SQL A_SQL [SECOND] -> what A sees after its own write, and, with
# SECOND, what a further statement of A sees, after "|"
arm() {
	local am=$1 iso=$2 pre=$3 bsql=$4 asql=$5 second=${6:-} m out
	q "DROP TABLE IF EXISTS oms; CREATE TABLE oms (id int, v int) USING $am;
	   INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g; $pre" >/dev/null
	send "BEGIN ISOLATION LEVEL $iso; SELECT count(*) > 0 FROM pg_class \\g /dev/null"
	sync || return
	m=$MARK
	q "$bsql" >/dev/null
	send "$asql;"
	send "$SEEN"
	[ -n "$second" ] && send "$SEEN"
	send "COMMIT;"
	sync || return
	out="$(since "$m" | grep -v '^$' | grep -vE '^(BEGIN|COMMIT|DELETE|UPDATE)' | tr '\n' '|' | sed 's/|$//')"
	echo "$out"
}

B_DEL="DELETE FROM oms WHERE id BETWEEN 205 AND 207"
A_DEL="DELETE FROM oms WHERE id = 476"

declare -A R
for am in heap pgcolumnar; do
	# 1. B deletes rows 205-207 and commits after A's snapshot; A deletes row 476
	R[rr $am]="$(arm $am "REPEATABLE READ" "" "$B_DEL" "$A_DEL")"
	R[ser $am]="$(arm $am SERIALIZABLE "" "$B_DEL" "$A_DEL")"
	# 2. row 900 was deleted before A began: the group has a committed delete_vector row
	R[pre $am]="$(arm $am "REPEATABLE READ" "DELETE FROM oms WHERE id = 900" "$B_DEL" "$A_DEL")"
	# 3. A's own write is an UPDATE
	R[update $am]="$(arm $am "REPEATABLE READ" "" "$B_DEL" "UPDATE oms SET v = v + 1 WHERE id = 476")"
	# 4. B updates row 300: A keeps seeing the version its snapshot has
	R[other $am]="$(arm $am "REPEATABLE READ" "" "UPDATE oms SET v = v + 1000 WHERE id = 300" "$A_DEL")"
	# 5. READ COMMITTED: B commits before A's DELETE, so A's DELETE and its next
	#    statement see B's deletes. A's version is built on B's, and a later
	#    statement must still count B's marks in it
	R[rc $am]="$(arm $am "READ COMMITTED" "DELETE FROM oms WHERE id = 900" "$B_DEL" "$A_DEL" second)"
	# 6. after COMMIT, every delete is stored
	R[after $am]="$(arm $am "REPEATABLE READ" "" "$B_DEL" "$A_DEL" >/dev/null; q "$SEEN")"
done

check "heap control: at REPEATABLE READ a transaction's own DELETE does not show it a delete committed after its snapshot" \
	"${R[rr heap]}" "205,206,207,300=300,900"
check "at REPEATABLE READ a transaction's own DELETE does not show it a delete committed after its snapshot" \
	"${R[rr pgcolumnar]}" "205,206,207,300=300,900"
check "heap control: at SERIALIZABLE a transaction's own DELETE does not show it a delete committed after its snapshot" \
	"${R[ser heap]}" "205,206,207,300=300,900"
check "at SERIALIZABLE a transaction's own DELETE does not show it a delete committed after its snapshot" \
	"${R[ser pgcolumnar]}" "205,206,207,300=300,900"
check "heap control: at REPEATABLE READ a transaction sees its own DELETE in a row group that already had a committed delete" \
	"${R[pre heap]}" "205,206,207,300=300"
check "at REPEATABLE READ a transaction sees its own DELETE in a row group that already had a committed delete" \
	"${R[pre pgcolumnar]}" "205,206,207,300=300"
check "heap control: at REPEATABLE READ a transaction's own UPDATE does not show it a delete committed after its snapshot" \
	"${R[update heap]}" "205,206,207,300=300,476,900"
check "at REPEATABLE READ a transaction's own UPDATE does not show it a delete committed after its snapshot" \
	"${R[update pgcolumnar]}" "205,206,207,300=300,476,900"
check "heap control: at REPEATABLE READ a transaction's own DELETE does not hide a row another transaction updated after its snapshot" \
	"${R[other heap]}" "205,206,207,300=300,900"
check "at REPEATABLE READ a transaction's own DELETE does not hide a row another transaction updated after its snapshot" \
	"${R[other pgcolumnar]}" "205,206,207,300=300,900"
check "heap control: at READ COMMITTED a statement after a transaction's own DELETE sees a delete committed before it" \
	"${R[rc heap]}" "300=300|300=300"
check "at READ COMMITTED a statement after a transaction's own DELETE sees a delete committed before it" \
	"${R[rc pgcolumnar]}" "300=300|300=300"
check "heap control: after COMMIT another session sees both transactions' deletes" \
	"${R[after heap]}" "300=300,900"
check "after COMMIT another session sees both transactions' deletes" \
	"${R[after pgcolumnar]}" "300=300,900"

# 7. compact_rewrite adds up the marks a group has. 400 of its 4000 rows are deleted
#    and committed, and this transaction deletes 200 more: 15% of the group. Counting
#    the committed marks a second time, in this transaction's version, gives 25%.
check "compact_rewrite counts the committed deletes and the transaction's own once each" \
	"$(q "DROP TABLE IF EXISTS oms; CREATE TABLE oms (id int, v int) USING pgcolumnar;
	INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g; DELETE FROM oms WHERE id <= 400;" >/dev/null
	q "BEGIN; DELETE FROM oms WHERE id BETWEEN 401 AND 600;
	SELECT 'at 20%: ' || pgcolumnar.compact_rewrite('oms', 0.20);
	SELECT 'at 12%: ' || pgcolumnar.compact_rewrite('oms', 0.12); COMMIT;" | grep '^at' | tr '\n' '|')" \
	"at 20%: 0|at 12%: 1|"

# 8. SERIALIZABLE write skew. A takes its snapshot. B reads oms, deletes from oms2
#    and commits. A then reads oms2 and deletes from oms. Each read what the other
#    changed, so A must fail. Its read of oms2 has to notice that B wrote marks it
#    does not see. Three other reads would notice that and hide one that does not:
#    the planner's, so A's statements are prepared and already planned; an
#    aggregate's, so A reads a row; and one made before A has a transaction id, so A
#    takes its id first.
skew() {	# skew AM PRE -> what became of A: "40001", or "committed"
	local m
	q "DROP TABLE IF EXISTS oms, oms2; CREATE TABLE oms (id int, v int) USING $1; CREATE TABLE oms2 (id int, v int) USING $1;
	   INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g; INSERT INTO oms2 SELECT g, g FROM generate_series(1, 4000) g; $2" >/dev/null
	send "SET plan_cache_mode = force_generic_plan; PREPARE d(int) AS DELETE FROM oms WHERE id = \$1;"
	send "PREPARE r AS SELECT id FROM oms2 WHERE v = 300; EXECUTE d(-1); EXECUTE r;"
	send "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT pg_current_xact_id() \\g /dev/null"
	sync || return
	q "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT id FROM oms WHERE v = 476; DELETE FROM oms2 WHERE id = 300; COMMIT;" >/dev/null
	m=$MARK
	send "EXECUTE r; EXECUTE d(476); COMMIT; DEALLOCATE d; DEALLOCATE r;"
	sync || return
	since "$m" | grep -o 40001 || echo committed
}
# 9. The same in one table, where A's own write is an INSERT. B counts the rows,
#    deletes one and commits. A inserts a row, which B did not count, and reads a
#    range that B's delete is in.
insert_skew() {	# insert_skew AM -> what became of A: "40001", or "committed"
	local m
	q "DROP TABLE IF EXISTS oms; CREATE TABLE oms (id int, v int) USING $1; INSERT INTO oms SELECT g, 1 FROM generate_series(1, 4000) g;" >/dev/null
	send "PREPARE r AS SELECT sum(v) FROM oms WHERE id BETWEEN 1 AND 50; EXECUTE r;"
	send "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) > 0 FROM pg_class \\g /dev/null"
	sync || return
	q "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT count(*) FROM oms; DELETE FROM oms WHERE id = 5; COMMIT;" >/dev/null
	m=$MARK
	send "INSERT INTO oms VALUES (9999, 1); EXECUTE r; COMMIT; DEALLOCATE r;"
	sync || return
	since "$m" | grep -o 40001 || echo committed
}
check "heap control: at SERIALIZABLE a write skew over two tables fails with 40001" \
	"$(skew heap "")" "40001"
check "heap control: at SERIALIZABLE a write skew fails with 40001 when the table read already had a committed delete" \
	"$(skew heap "DELETE FROM oms2 WHERE id = 900")" "40001"
check "heap control: at SERIALIZABLE a transaction that inserted fails with 40001 when it reads rows another transaction deleted after its snapshot" \
	"$(insert_skew heap)" "40001"
check "at SERIALIZABLE a write skew over two tables fails with 40001" \
	"$(skew pgcolumnar "")" "40001"
check "at SERIALIZABLE a write skew fails with 40001 when the table read already had a committed delete" \
	"$(skew pgcolumnar "DELETE FROM oms2 WHERE id = 900")" "40001"
check "at SERIALIZABLE a transaction that inserted fails with 40001 when it reads rows another transaction deleted after its snapshot" \
	"$(insert_skew pgcolumnar)" "40001"

# 10. many one-row DELETEs in one transaction (#2651). Each writes a new version of the
#     group's delete_vector row, and a search of its index passes over all of them. The
#     transaction knows where its newest version is, so it does not search.
many() {	# many AM -> "rows a cursor from before sees, rows left", and SCANS
	local m
	q "DROP TABLE IF EXISTS oms; CREATE TABLE oms (id int PRIMARY KEY, v int) USING $1; INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g;" >/dev/null
	sync || return
	m=$MARK
	send "BEGIN; DECLARE c CURSOR FOR SELECT id FROM oms;"
	send "DO \$\$ BEGIN FOR i IN 1..200 LOOP DELETE FROM oms WHERE id = i; END LOOP; END \$\$;"
	send "SELECT 'scans=' || pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass);"
	send "DO \$\$ BEGIN FOR i IN 201..300 LOOP DELETE FROM oms WHERE id = i; END LOOP; END \$\$;"
	send "SELECT 'scans=' || pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass);"
	send "FETCH ALL FROM c \\g | awk 'END { print \"old=\" NR }'"
	send "SELECT 'left=' || count(v) FROM oms; COMMIT;"
	sync || return
	since "$m" | grep -E '^(old|left|scans)=[0-9]+$' | tr '\n' ' '
}
# 11. A deletes under a savepoint and rolls it back. B then deletes and commits, so A's
#     next DELETE is built on B's version, which A's snapshot does not see
undone() {	# undone AM -> what A sees
	local m
	q "DROP TABLE IF EXISTS oms; CREATE TABLE oms (id int, v int) USING $1; INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g;" >/dev/null
	send "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) > 0 FROM pg_class \\g /dev/null"
	send "SAVEPOINT s; $A_DEL; ROLLBACK TO s;"
	sync || return
	m=$MARK
	q "$B_DEL" >/dev/null
	send "$A_DEL;"
	send "$SEEN"
	send "COMMIT;"
	sync || return
	since "$m" | grep -v '^$' | grep -vE '^(BEGIN|COMMIT|DELETE|ROLLBACK|SAVEPOINT)' | tr '\n' '|' | sed 's/|$//'
}
rows() { grep -oE '(old|left)=[0-9]+' <<<"$1" | tr '\n' ' '; }
check "heap control: after 300 one-row DELETEs a transaction sees all of them, and a cursor older than them sees none" "$(rows "$(many heap)")" "old=4000 left=3700 "
MANY="$(many pgcolumnar)"
echo "-- many one-row DELETEs: $MANY"
check "after 300 one-row DELETEs a transaction sees all of them, and a cursor older than them sees none" "$(rows "$MANY")" "old=4000 left=3700 "
SCANS="$(grep -oE 'scans=[0-9]+' <<<"$MANY" | cut -d= -f2 | tr '\n' ' ' | awk 'NF == 2 { print $2 - $1 }')"
check "the last 100 of 300 one-row DELETEs in a transaction search the index of the delete marks fewer than 100 times" \
	"$([ -n "$SCANS" ] && [ "$SCANS" -lt 100 ] && echo yes || echo "no (${SCANS:-none})")" "yes"
check "heap control: after ROLLBACK TO SAVEPOINT a transaction's next DELETE does not show it a delete committed after its snapshot" \
	"$(undone heap)" "205,206,207,300=300,900"
check "after ROLLBACK TO SAVEPOINT a transaction's next DELETE does not show it a delete committed after its snapshot" \
	"$(undone pgcolumnar)" "205,206,207,300=300,900"
# 12. In the transaction that created a table, TRUNCATE empties it in place: the storage
#     stays, and past half of the row numbers they start again (#2659, #2714). The
#     transaction's marks of the old rows must not count for the new ones. Each write has a
#     transaction of its own.
past_half() {	# past_half AM TABLE -> the SQL that moves a columnar table's next row number past half
	# of all of them, where a TRUNCATE in place starts the numbers again at 1 (#2714)
	[ "$1" = heap ] || echo "DO \$\$ BEGIN PERFORM pgcolumnar.reserve_row_numbers_test('$2', 624917741424); END \$\$;"
}
refilled() {	# refilled AM -> how many rows each write of row 5 found, or its error
	local w name sql got out=""
	for w in "update:UPDATE omt SET v = v + 1 WHERE id = 5" "delete:DELETE FROM omt WHERE id = 5" \
		"upsert:INSERT INTO omt VALUES (5, 1) ON CONFLICT (id) DO UPDATE SET v = 99" "lock:SELECT id FROM omt WHERE id = 5 FOR UPDATE"; do
		name=${w%%:*} sql=${w#*:}
		case $name in lock) ;; *) sql="$sql RETURNING id" ;; esac
		got="$(q "BEGIN; CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1; INSERT INTO omt SELECT g, 0 FROM generate_series(1, 20) g;
			UPDATE omt SET v = 1 WHERE id = 4; DELETE FROM omt WHERE id = 5; $(past_half "$1" omt) TRUNCATE omt;
			INSERT INTO omt SELECT g, 7 FROM generate_series(1, 20) g; $sql; ROLLBACK;" 2>&1)"
		out="$out${out:+, }$name $(grep -cx 5 <<<"$got")"
	done
	echo "$out"
}
check "heap control: after TRUNCATE in the transaction that created the table, the new rows can be updated, deleted, upserted and locked" \
	"$(refilled heap)" "update 1, delete 1, upsert 1, lock 1"
check "after TRUNCATE in the transaction that created the table, the new rows can be updated, deleted, upserted and locked" \
	"$(refilled pgcolumnar)" "update 1, delete 1, upsert 1, lock 1"
# What TRUNCATE forgets is one table's. A cursor on another table was opened before that
# table's rows were deleted, or others inserted, and still needs to know which.
other_table() {	# other_table AM -> the rows the cursor sees, for each change
	local change out=""
	for change in "DELETE FROM omu WHERE id <= 5" "INSERT INTO omu SELECT g, 0 FROM generate_series(21, 40) g"; do
		out="$out${out:+ }$(q "BEGIN; CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1; CREATE TABLE omu (id int PRIMARY KEY, v int) USING $1;
			INSERT INTO omt SELECT g, 0 FROM generate_series(1, 20) g; INSERT INTO omu SELECT g, 0 FROM generate_series(1, 20) g;
			DECLARE omc CURSOR FOR SELECT id FROM omu; $change; TRUNCATE omt; FETCH ALL FROM omc; ROLLBACK;" 2>&1 | grep -cxE '[0-9]+')"
	done
	echo "$out"
}
# The rows that the transaction inserted before the TRUNCATE must be forgotten too. The
# upsert has to meet a row that its own command has flushed, so the row groups are small.
twice() {	# twice AM -> the error, or "none"
	local got
	# not q, which drops the errors
	got="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" -XAt -v VERBOSITY=sqlstate \
		-c "SET pgcolumnar.stripe_row_limit = 1000; BEGIN; CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1;
			INSERT INTO omt SELECT g, 0 FROM generate_series(1, 6000) g; $(past_half "$1" omt) TRUNCATE omt;
			INSERT INTO omt SELECT 1 + (g - 1) % 2500, g FROM generate_series(1, 5000) g ON CONFLICT (id) DO UPDATE SET v = excluded.v; ROLLBACK;" 2>&1 |
		sed -n 's/^ERROR: *//p')"
	echo "${got:-none}"
}
check "heap control: after TRUNCATE in the transaction that created a table, a cursor on another table still sees the rows of its snapshot and no others" \
	"$(other_table heap)" "20 20"
check "after TRUNCATE in the transaction that created a table, a cursor on another table still sees the rows of its snapshot and no others" \
	"$(other_table pgcolumnar)" "20 20"
check "heap control: after TRUNCATE in the transaction that created the table, an upsert that proposes one key twice fails with 21000" \
	"$(twice heap)" "21000"
check "after TRUNCATE in the transaction that created the table, an upsert that proposes one key twice fails with 21000" \
	"$(twice pgcolumnar)" "21000"
# 13. DROP and CREATE EXTENSION start the storage ids again (#2669). A new table must not
#     get an id that the transaction has marks under. It creates the extension twice, so
#     that both tables would get the first id. All of it is rolled back.
omx() {	# omx DATABASE SQL -> output and errors. "postgres" stands for the test's database
	env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$([ "$1" = postgres ] && echo "$PGC_DB" || echo "$1")" \
		-XqAt -v VERBOSITY=sqlstate -f - <<<"$2" 2>&1
}
changed() {	# changed AM -> the SQL that makes a table and changes it
	echo "CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1; INSERT INTO omt SELECT g, 0 FROM generate_series(1, 3000) g;
		UPDATE omt SET v = 1 WHERE id = 4; DELETE FROM omt WHERE id BETWEEN 5 AND 20;"
}
again() {	# again AM -> the SQL that drops the table and lets the storage ids start again
	[ "$1" = heap ] && echo "DROP TABLE IF EXISTS omt;" || echo "DROP EXTENSION pgcolumnar CASCADE; CREATE EXTENSION pgcolumnar;"
}
recreated() {	# recreated AM -> how many rows each write of row 5 found, or its error
	local w name sql got out=""
	for w in "update:UPDATE omt SET v = v + 1 WHERE id = 5 RETURNING id" "delete:DELETE FROM omt WHERE id = 5 RETURNING id" \
		"upsert:INSERT INTO omt VALUES (5, 1) ON CONFLICT (id) DO UPDATE SET v = 99 RETURNING id" "lock:SELECT id FROM omt WHERE id = 5 FOR UPDATE"; do
		name=${w%%:*} sql=${w#*:}
		got="$(q "BEGIN; $(again "$1") $(changed "$1") $(again "$1") CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1;
			INSERT INTO omt SELECT g, 7 FROM generate_series(1, 30) g; $sql; ROLLBACK;" 2>&1)"
		out="$out${out:+, }$name $(grep -cx 5 <<<"$got")"
	done
	# the first table has only inserted rows, and an upsert proposes one key twice
	got="$(omx postgres "SET pgcolumnar.stripe_row_limit = 1000; BEGIN; $(again "$1") CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1;
		INSERT INTO omt SELECT g, 0 FROM generate_series(1, 6000) g; $(again "$1") CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1;
		INSERT INTO omt SELECT 1 + (g - 1) % 2500, g FROM generate_series(1, 5000) g ON CONFLICT (id) DO UPDATE SET v = excluded.v; ROLLBACK;")"
	out="$out, twice $(sed -n 's/^.*ERROR: *//p' <<<"$got")"
	# the first table was filled by an earlier transaction, so this one has only deleted rows
	omx postgres "DROP DATABASE IF EXISTS omx WITH (FORCE);" >/dev/null
	omx postgres "CREATE DATABASE omx;" >/dev/null
	omx omx "CREATE EXTENSION pgcolumnar; CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1; INSERT INTO omt SELECT g, 0 FROM generate_series(1, 30) g;" >/dev/null
	got="$(omx omx "BEGIN; DELETE FROM omt WHERE id = 5; $(again "$1") CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1;
		INSERT INTO omt SELECT g, 7 FROM generate_series(1, 30) g; UPDATE omt SET v = 1 WHERE id = 5 RETURNING id; ROLLBACK;")"
	omx postgres "DROP DATABASE omx WITH (FORCE);" >/dev/null
	echo "$out, filled before $(grep -cx 5 <<<"$got")"
}
undropped() {	# undropped AM -> the rows and the changed rows of the first table
	q "BEGIN; $(again "$1") $(changed "$1") SAVEPOINT s; $(again "$1") CREATE TABLE omt (id int PRIMARY KEY, v int) USING $1;
		INSERT INTO omt SELECT g, 7 FROM generate_series(1, 30) g; DELETE FROM omt WHERE id > 25; ROLLBACK TO s;
		SELECT 'rows=' || count(*) || ' changed=' || sum(v) FROM omt; ROLLBACK;" 2>&1 | grep '^rows='
}
check "heap control: after DROP and CREATE EXTENSION in a transaction that changed a table, the rows of a new table can be updated, deleted, upserted and locked" \
	"$(recreated heap)" "update 1, delete 1, upsert 1, lock 1, twice 21000, filled before 1"
check "after DROP and CREATE EXTENSION in a transaction that changed a table, the rows of a new table can be updated, deleted, upserted and locked" \
	"$(recreated pgcolumnar)" "update 1, delete 1, upsert 1, lock 1, twice 21000, filled before 1"
check "heap control: after a transaction undoes DROP and CREATE EXTENSION, the table it changed before them still has its changes" \
	"$(undropped heap)" "rows=2984 changed=1"
check "after a transaction undoes DROP and CREATE EXTENSION, the table it changed before them still has its changes" \
	"$(undropped pgcolumnar)" "rows=2984 changed=1"

# A top-level UPDATE or DELETE in a transaction block keeps its marks in memory (#2760). A
# command that is not one of these writes them first, or it would work on the old rows.
ORPHANS="SELECT count(*) FROM pgcolumnar.delete_vector d WHERE NOT EXISTS
	(SELECT 1 FROM pgcolumnar.row_group r WHERE r.storage_id = d.storage_id AND r.group_number = d.group_number)"
kept() {	# kept SQL -> what it returns, after a DELETE and an UPDATE in its transaction
	q "DROP TABLE IF EXISTS omk; CREATE TABLE omk (id int PRIMARY KEY, v int${KEPT_CHECK:-}) USING ${KEPT_AM:-pgcolumnar};
	   INSERT INTO omk SELECT g, 0 FROM generate_series(1, 3000) g;" >/dev/null
	q "BEGIN; ${KEPT_FIRST:-} DELETE FROM omk WHERE id = 3000; UPDATE omk SET v = 1 WHERE id = 2999; $1" 2>&1 | grep -E '^got |ERROR' | sed 's/^got //' | paste -sd' '
}
check "a CLUSTER after a DELETE and an UPDATE in its transaction keeps each row once" \
	"$(kept "CLUSTER omk USING omk_pkey; COMMIT; SELECT 'got ' || count(*) || ' ' || sum(v) FROM omk;")" "2999 1"
# Kept marks take places in the shared table of marks. One transaction that kept it full made
# a DELETE of another session 250 times slower. So a transaction keeps a few. Once the marks
# are in the catalog, it holds the delete lock of their row group.
dlocks() { q "SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE a.application_name = 'oms_a' AND l.locktype = 'advisory' AND l.objsubid = 101"; }
kept "COMMIT;" >/dev/null	# a new omk, in one row group
send "BEGIN; DELETE FROM omk WHERE id = 1; UPDATE omk SET v = 2 WHERE id = 2;"
sync; few="$(dlocks)"
send "DELETE FROM omk WHERE id BETWEEN 11 AND 2510;"
sync; many="$(dlocks)"
send "COMMIT;"; sync
check "a transaction keeps the delete marks of 2 rows in memory, and has written them when it has deleted 2500 more" \
	"$few $many $(q "SELECT count(*) || ' ' || sum(v) FROM omk")" "0 1 498 3"
# An UPDATE that calls a function, or whose table has a trigger, can run any code. So it
# writes the marks of the statements before it, and that code finds them in the catalog.
q "CREATE TABLE omu (id int, n text); CREATE FUNCTION omu_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN
	NEW.n := (SELECT sum(deletedrows) FROM pgcolumnar.stats('omk')) || ' ' || pgcolumnar.compact_rewrite('omk', 0.0, 0); RETURN NEW; END \$\$;" >/dev/null
calls() {	# calls SET -> what an UPDATE ... SET, after kept marks, put in omu
	kept "UPDATE omu SET $1; COMMIT; SELECT 'got ' || n || ' ' || (SELECT count(*) FROM omk) FROM omu;"
}
q "INSERT INTO omu VALUES (1, '');" >/dev/null
check "an UPDATE that calls stats and compact_rewrite after a DELETE and an UPDATE in its transaction counts their rows and rewrites their group" \
	"$(calls "n = (SELECT sum(deletedrows) FROM pgcolumnar.stats('omk')) || ' ' || pgcolumnar.compact_rewrite('omk', 0.0, 0)")" "2 1 2999"
q "CREATE TRIGGER omu_b BEFORE UPDATE ON omu FOR EACH ROW EXECUTE FUNCTION omu_t();" >/dev/null
check "an UPDATE whose trigger calls them does the same" "$(calls "id = 1")" "2 1 2999"
# The UPDATE cannot know of this trigger, so it keeps the marks, and the CLUSTER writes them.
q "CREATE TABLE omp (p int) PARTITION BY LIST (p); CREATE TABLE omp1 PARTITION OF omp FOR VALUES IN (1); CREATE TABLE omp2 PARTITION OF omp FOR VALUES IN (2);
	INSERT INTO omp VALUES (1); CREATE FUNCTION omp_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN CLUSTER omk USING omk_pkey; RETURN NEW; END \$\$;
	CREATE TRIGGER omp_b BEFORE INSERT ON omp2 FOR EACH ROW EXECUTE FUNCTION omp_t();" >/dev/null
check "a CLUSTER in a trigger that only the partition has to which an UPDATE moves a row keeps each row once" \
	"$(kept "UPDATE omp SET p = 2; COMMIT; SELECT 'got ' || count(*) || ' ' || sum(v) || ' ' || (SELECT p FROM omp) FROM omk;")" "2999 1 2"
# Other code also runs in an UPDATE that keeps the marks of the statements before it: by a CHECK,
# an index expression, a generated column, a partition key, a trigger of one partition, a
# built-in function that runs a query, and a deferred trigger at commit. Whatever it starts
# writes the marks first. At its first red, TRUNCATE failed with 40001 and the others saw 0 rows.
q "CREATE TABLE omr_log (n bigint);
CREATE FUNCTION omr_do() RETURNS int LANGUAGE plpgsql AS \$\$
DECLARE a text := current_setting('oms.act', true); n bigint := 0;
BEGIN
	IF a = 'truncate' THEN TRUNCATE omk;
	ELSIF a = 'caught' THEN
		BEGIN TRUNCATE omk; RAISE division_by_zero; EXCEPTION WHEN division_by_zero THEN n := 0; END;
	ELSIF a = 'stats' THEN SELECT sum(deletedrows) INTO n FROM pgcolumnar.stats('omk');
	ELSIF a = 'rewrite' THEN n := pgcolumnar.compact_rewrite('omk', 0.0, 0);
	ELSIF a = 'parquet' THEN n := pgcolumnar.export_parquet('omk', current_setting('data_directory') || '/omk.parquet');
	ELSIF a = 'arrow' THEN n := pgcolumnar.export_arrow('omk', current_setting('data_directory') || '/omk.arrow');
	END IF;
	IF a <> '' THEN INSERT INTO omr_log VALUES (n); END IF;
	RETURN 0;
END \$\$;
CREATE FUNCTION omr_fx(i int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS \$\$ BEGIN RETURN i + omr_do(); END \$\$;
CREATE FUNCTION omr_t() RETURNS trigger LANGUAGE plpgsql AS \$\$ BEGIN NEW.v := NEW.v + omr_do(); RETURN NEW; END \$\$;
CREATE TABLE omr_check (v int CHECK (omr_fx(v) < 100));
CREATE TABLE omr_index (v int);
CREATE INDEX ON omr_index (omr_fx(v));
CREATE TABLE omr_gen (v int, g int GENERATED ALWAYS AS (omr_fx(v)) STORED);
CREATE TABLE omr_key (v int) PARTITION BY RANGE (omr_fx(v));
CREATE TABLE omr_key1 PARTITION OF omr_key FOR VALUES FROM (0) TO (100);
CREATE TABLE omr_part (v int) PARTITION BY RANGE (v);
CREATE TABLE omr_part1 PARTITION OF omr_part FOR VALUES FROM (0) TO (10);
CREATE TABLE omr_part2 PARTITION OF omr_part FOR VALUES FROM (10) TO (100);
CREATE TRIGGER omr_part_b BEFORE INSERT ON omr_part2 FOR EACH ROW EXECUTE FUNCTION omr_t();
CREATE TABLE omr_query (v int);
CREATE TABLE omr_late (v int);
CREATE CONSTRAINT TRIGGER omr_late_a AFTER UPDATE ON omr_late DEFERRABLE INITIALLY DEFERRED
	FOR EACH ROW EXECUTE FUNCTION omr_t();
" >/dev/null
# routes ACT -> for each route: what the code got, and the rows and sum left in omk. ACT is set
# before the transaction, because a SET in it would write the marks.
routes() {
	local r cond upd first out=""
	for r in check index gen key part query late; do
		cond="v = 1"
		[ "$r" = query ] && cond="(SELECT count(*) FROM ts_stat('SELECT to_tsvector(omr_do()::text)')) > 0"
		upd="UPDATE omr_$r SET v = 20 WHERE $cond;"; first=""
		# the deferred trigger is queued before the marks are made
		[ "$r" = late ] && { first="$upd"; upd=""; }
		q "TRUNCATE omr_log, omr_$r; INSERT INTO omr_$r VALUES (1);" >/dev/null
		out="$out$(PGOPTIONS="-c oms.act=$1" KEPT_FIRST="$first" kept "$upd COMMIT;
			SELECT 'got ' || (SELECT max(n) FROM omr_log) || ' ' || count(*) || ' ' || coalesce(sum(v)::text, '_') FROM omk;"),"
	done
	echo "$out"
}
seven() { printf "$1,%.0s" 1 2 3 4 5 6 7; }
check "heap control: code that an UPDATE of another table runs by seven routes, after a DELETE and an UPDATE, truncates the table, also in a block that fails" \
	"$(KEPT_AM=heap routes truncate) $(KEPT_AM=heap routes caught)" "$(seven "0 0 _") $(seven "0 2999 1")"
check "code that an UPDATE of another table runs by seven routes, after a DELETE and an UPDATE, truncates the table" \
	"$(routes truncate)" "$(seven "0 0 _")"
check "the same code truncates the table in a block that fails, and the rows are as before" \
	"$(routes caught)" "$(seven "0 2999 1")"
check "the same code finds the deleted rows in pgcolumnar.stats" \
	"$(routes stats)" "$(seven "2 2999 1")"
check "the same code rewrites the group of the deleted rows with compact_rewrite" \
	"$(routes rewrite)" "$(seven "1 2999 1")"
check "the same code exports the table with export_parquet, without the deleted rows and the old versions" \
	"$(routes parquet)" "$(seven "2999 2999 1")"
check "the same code exports the table with export_arrow, without the deleted rows and the old versions" \
	"$(routes arrow)" "$(seven "2999 2999 1")"
# The export is before the count, which writes all that it needs. The result goes to a setting,
# because an INSERT would write the marks too. An export that saw the delete marks of the
# UPDATE and not its new versions had 2998 rows for the second row.
q "CREATE FUNCTION omr_e(i int) RETURNS int LANGUAGE plpgsql AS \$\$ DECLARE n bigint; m bigint; t text; BEGIN
	IF i = 2 THEN
		BEGIN n := pgcolumnar.export_parquet('omk', current_setting('data_directory') || '/omk.parquet');
			m := (SELECT count(*) FROM omk); RAISE division_by_zero;
		EXCEPTION WHEN division_by_zero THEN
			t := set_config('oms.log', current_setting('oms.log', true) || n || '=' || m || ' ', false);
		END;
	END IF;
	RETURN i;
END \$\$;" >/dev/null
each() {	# each SQL -> the exported rows and the count, for each row that SQL changes
	PGOPTIONS="-c oms.log=" KEPT_CHECK=", CHECK (omr_e(v) >= 0)" kept "$1; COMMIT; SELECT 'got ' || current_setting('oms.log');"
}
check "an export that an UPDATE or DELETE of the same table runs for each row, in a block that fails, sees what a count there sees" \
	"$(each "UPDATE omk SET v = 2 WHERE id IN (7, 8, 9)")/ $(each "DELETE FROM omk WHERE id IN (7, 8, 9) AND omr_e(2) = 2")" \
	"2999=2999 2999=2999 2999=2999 / 2999=2999 2998=2998 2997=2997 "
# A query of an IMMUTABLE function shares the snapshot of the UPDATE around it. It writes the
# marks too, but must not move that snapshot on, or the UPDATE would find its own new rows.
q "CREATE FUNCTION omr_q(i int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS \$\$ BEGIN RETURN i + (SELECT count(*) FROM omr_log WHERE n < 0); END \$\$;
	CREATE TABLE omr_same (v int CHECK (omr_q(v) < 100)); INSERT INTO omr_same SELECT 1 FROM generate_series(1, 2000);" >/dev/null
check "an UPDATE whose CHECK runs a query under the same snapshot, after a DELETE and an UPDATE, changes each row once" \
	"$(kept "UPDATE omr_same SET v = v + 1; COMMIT; SELECT 'got ' || count(*) || ' ' || min(v) || ' ' || max(v) FROM omr_same;")" "2000 2 2"
# The statement that writes the kept marks has to see them in the catalog itself.
STATS="SELECT 'got ' || sum(deletedrows) FROM pgcolumnar.stats('omk')"
check "pgcolumnar.stats counts the rows that a DELETE and an UPDATE just before it in the transaction marked, in a SELECT and in an EXECUTE" \
	"$(kept "$STATS; COMMIT;") $(kept "PREPARE oms_st AS $STATS; DELETE FROM omk WHERE id = 1; EXECUTE oms_st; COMMIT;")" "2 3"
orphans="$(q "$ORPHANS")"
check "a TRUNCATE after a DELETE and an UPDATE in its transaction leaves no delete mark of the old rows" \
	"$(kept "TRUNCATE omk; COMMIT; SELECT 'got ' || (($ORPHANS) - $orphans);")" "0"
check "in a DO block after a DELETE in its transaction, a compact_rewrite takes the group that the block deleted from" \
	"$(kept "CREATE TEMP TABLE omn (n int); DO \$\$ BEGIN DELETE FROM omk WHERE id <= 2000;
		INSERT INTO omn SELECT pgcolumnar.compact_rewrite('omk', 0.5, 0); END \$\$; COMMIT;
		SELECT 'got ' || n || ' ' || (SELECT count(*) FROM omk) FROM omn;")" "1 999"

send "\\q"
exec {AFD}>&-
wait "$APID" 2>/dev/null

check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"
pgc_summary
