#!/usr/bin/env bash
#
# pgColumnar: a foreign-key check asks whether its row is live under
# SnapshotSelf, and the answer is memoized (#2168).
#
# RI_FKey_check calls pgcolumnar_tuple_satisfies_snapshot under SnapshotSelf for
# every row it checks. Since #2131 that is a real liveness lookup. SnapshotSelf
# is not MVCC, so the row-group memo of #709 never served it: every check read
# the storage's whole row-group list and the row's delete_vector rows. 20000
# FK-checked rows into a child of 2002 row groups took 9.4 s against 5.1 s
# before #2131. The SnapshotSelf memo keeps the list and the last group's
# delete marks until this backend writes row_group or delete_vector again, or a
# subtransaction aborts.
#
# The cost is measured as work done, not time: pg_stat_get_xact_numscans on
# row_group_pkey and delete_vector_pkey, as a delta inside the one transaction
# that runs the measured INSERT. Each row also costs one row_group read that is
# not the FK check's: the AFTER trigger re-fetches its row under SnapshotAny,
# and that path is not memoized. So the bound is rows + 20 for row_group, and 20
# for delete_vector. On main both are about one more per row.
#
# The correctness arms are the memo's invalidation, each with a removal proof:
#  - a group flushed after the memo was built (SET CONSTRAINTS ... IMMEDIATE
#    builds it mid-transaction) must be seen by the deferred check at COMMIT,
#    or an orphan commits;
#  - a delete mark flushed after the memo was built must be seen, or the
#    deferred check refuses a row the transaction already deleted;
#  - two child tables share row numbers, so a memo that ignored the storage
#    would answer for one from the other's groups;
#  - a deferrable unique constraint's recheck asks under SnapshotSelf too, so a
#    group flushed after the FK checks filled the memo must be seen by it, or a
#    duplicate key commits.
# Controls: immediate and deferred refusals, a parent inserted in the same
# transaction or the same statement, and a self-referencing foreign key,
# accepted since row locks (#2095).
#
# Usage:  test/fk_self_liveness.sh [PG_CONFIG]

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

q "CREATE EXTENSION IF NOT EXISTS pgcolumnar;" >/dev/null

# xact SQL -> "ok", "connfail", or "<SQLSTATE>|<message>" of the first error.
# Script mode, so every statement runs as a statement of its own, as a client
# sends them; psql's exit status is the verdict when no ERROR line is printed.
xact() {
	local out rc
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -X -q -At -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -v VERBOSITY=verbose 2>&1 >/dev/null <<<"$1")"
	rc=$?
	case "$out" in
		*"psql: error"*|*"could not connect"*) echo connfail; return ;;
	esac
	if grep -q '^ERROR: ' <<<"$out"; then
		sed -n 's/^ERROR: *\([0-9A-Z]\{5\}\): *\(.*\)$/\1|\2/p' <<<"$out" | head -1
	elif [ "$rc" = 0 ]; then
		echo ok
	else
		echo "psql rc=$rc: $(grep -m1 . <<<"$out")"
	fi
}

# session SQL -> every row the script prints, -At, in one session
session() {
	env PATH="$PGC_BINDIR:$PATH" psql -X -q -At -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" 2>&1 <<<"$1"
}

crashes() {
	local _n
	_n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null)"
	case "$_n" in '' | *[!0-9]*) ;; *) echo "$_n" ;; esac
}
CRASHES_BEFORE="$(crashes)"

check "premise: xact reports a clean transaction" "$(xact 'BEGIN; SELECT 1; COMMIT;')" "ok"
check "premise: xact reports an error's SQLSTATE and message" "$(xact 'SELECT 1/0;')" "22012|division by zero"

# The parent is heap: pgcolumnar refuses a foreign key that references a
# columnar table. Every child takes 1000-row stripes, so a few thousand rows
# span several flushed row groups.
psql_run "CREATE TABLE p (id int PRIMARY KEY);
	INSERT INTO p SELECT generate_series(1, 1000);"

# child NAME: an empty child with two deferred foreign keys, a and b.
child() {
	psql_run "DROP TABLE IF EXISTS $1;
		CREATE TABLE $1 (id int, a int, b int) USING pgcolumnar;
		SELECT pgcolumnar.set_options('$1', stripe_row_limit => 1000);
		ALTER TABLE $1 ADD CONSTRAINT $1_fk_a FOREIGN KEY (a) REFERENCES p DEFERRABLE INITIALLY DEFERRED;
		ALTER TABLE $1 ADD CONSTRAINT $1_fk_b FOREIGN KEY (b) REFERENCES p DEFERRABLE INITIALLY DEFERRED;" >/dev/null
}

# ---- the cost: no catalog read per checked row -------------------------------
psql_run "CREATE TABLE cf (id int, pid int) USING pgcolumnar;
	SELECT pgcolumnar.set_options('cf', stripe_row_limit => 1000);
	INSERT INTO cf SELECT g, 1 + g % 1000 FROM generate_series(1, 40000) g;
	ALTER TABLE cf ADD FOREIGN KEY (pid) REFERENCES p;" >/dev/null
check "premise: the measured child holds 40 flushed row groups" \
	"$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('cf');")" "40"

# One transaction: the counters before, the INSERT, the counters after. The
# counters are pending stats of this backend, so they must be read in it.
COUNTERS="pg_stat_get_xact_numscans('pgcolumnar.row_group_pkey'::regclass) || '|'
	|| pg_stat_get_xact_numscans('pgcolumnar.row_group'::regclass) || '|'
	|| pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass)"
measured="$(session "BEGIN;
	SELECT 'BASE|' || $COUNTERS;
	INSERT INTO cf SELECT 100000 + g, 1 + g % 1000 FROM generate_series(1, 2000) g;
	SELECT 'AFTER|' || $COUNTERS;
	COMMIT;" | grep -E '^(BASE|AFTER)\|')"
field() { awk -F'|' -v k="$1" -v i="$2" '$1==k {print $i}' <<<"$measured"; }
rg0="$(field BASE 2)"; rg1="$(field AFTER 2)"
seq0="$(field BASE 3)"; seq1="$(field AFTER 3)"
dv0="$(field BASE 4)"; dv1="$(field AFTER 4)"
echo "  (row_group_pkey scans $rg0 -> $rg1, row_group seq scans $seq0 -> $seq1, delete_vector_pkey scans $dv0 -> $dv1)"

check "premise: the measured INSERT committed its 2000 FK-checked rows" "$(q "SELECT count(*) FROM cf;")" "42000"
# Read, and through the index: an empty or a heap-scan reading would make the
# bounds below pass on nothing.
check "premise: row_group was read through its index in the measured window, never heap-scanned" \
	"$( [[ "$rg0$rg1$seq0$seq1" =~ ^[0-9]+$ ]] && [ "$rg1" -gt "$rg0" ] && [ "$seq1" = "$seq0" ] && echo yes || echo "no ($rg0 -> $rg1, seq $seq0 -> $seq1)")" "yes"
check "2000 FK-checked rows add no row_group read per row (row_group_pkey scans <= rows + 20)" \
	"$( [[ "$rg0$rg1" =~ ^[0-9]+$ ]] && [ $((rg1 - rg0)) -le 2020 ] && echo bounded || echo "unbounded ($rg0 -> $rg1)")" "bounded"
check "2000 FK-checked rows read delete_vector per row group, not per row (delete_vector_pkey scans <= 20)" \
	"$( [[ "$dv0$dv1" =~ ^[0-9]+$ ]] && [ $((dv1 - dv0)) -le 20 ] && echo bounded || echo "unbounded ($dv0 -> $dv1)")" "bounded"

# ---- controls: the FK is enforced ---------------------------------------------
check "an immediate FK refuses an orphan in a multi-group INSERT with 23503, and nothing is added" \
	"$(xact "INSERT INTO cf SELECT 200000 + g, CASE WHEN g = 1500 THEN 5000 ELSE 1 END FROM generate_series(1, 1500) g;")|$(q "SELECT count(*) FROM cf;")" \
	'23503|insert or update on table "cf" violates foreign key constraint "cf_pid_fkey"|42000'
check "an immediate FK sees a parent inserted earlier in the same transaction, across row group flushes" \
	"$(xact "BEGIN; INSERT INTO p VALUES (6000); INSERT INTO cf SELECT 300000 + g, 6000 FROM generate_series(1, 1500) g; COMMIT;")|$(q "SELECT count(*) FROM cf WHERE pid = 6000;")" \
	"ok|1500"
check "an immediate FK sees a parent inserted in the same statement" \
	"$(xact "WITH np AS (INSERT INTO p VALUES (7000) RETURNING id) INSERT INTO cf SELECT 400000 + g, np.id FROM np, generate_series(1, 1500) g;")|$(q "SELECT count(*) FROM cf WHERE pid = 7000;")" \
	"ok|1500"

child c
check "a deferred FK refuses an orphan at COMMIT with 23503, and nothing is added" \
	"$(xact "BEGIN; INSERT INTO c SELECT g, 1, CASE WHEN g = 1500 THEN 5000 ELSE 1 END FROM generate_series(1, 1500) g; COMMIT;")|$(q "SELECT count(*) FROM c;")" \
	'23503|insert or update on table "c" violates foreign key constraint "c_fk_b"|0'
check "a deferred FK accepts an orphan whose parent is inserted later in the same transaction" \
	"$(xact "BEGIN; INSERT INTO c SELECT g, 1, CASE WHEN g = 1500 THEN 8000 ELSE 1 END FROM generate_series(1, 1500) g; INSERT INTO p VALUES (8000); COMMIT;")|$(q "SELECT count(*) FROM c;")" \
	"ok|1500"

# ---- invalidation: a group flushed after the memo was built --------------------
# SET CONSTRAINTS c_fk_a IMMEDIATE fires the first 500 rows' fk_a checks, which
# fill the memo with the one group flushed so far. The second INSERT flushes a
# group holding an orphan in b. COMMIT runs every fk_b check, and the orphan's
# must find its group. A memo still holding only the first group answers "no
# such row", the check is skipped, and the orphan commits.
child c
check "a deferred FK refuses an orphan flushed after the memo was built, with 23503 at COMMIT" \
	"$(xact "BEGIN;
		INSERT INTO c SELECT g, 1, 1 FROM generate_series(1, 500) g;
		SET CONSTRAINTS c_fk_a IMMEDIATE;
		INSERT INTO c SELECT 1000 + g, 1, CASE WHEN g = 250 THEN 5000 ELSE 1 END FROM generate_series(1, 500) g;
		COMMIT;")|$(q "SELECT count(*) FROM c;")" \
	'23503|insert or update on table "c" violates foreign key constraint "c_fk_b"|0'

# ---- invalidation: a delete mark flushed after the memo was built --------------
# The memo is filled, with the group's delete marks, by the fk_a checks. The
# DELETE flushes a mark for the orphan. COMMIT's fk_b check of that row must
# see it deleted and skip it. A memo holding the old marks finds the row live
# and refuses an orphan the transaction already deleted.
child c
check "a deferred FK skips a row deleted after the memo was built, and COMMIT succeeds" \
	"$(xact "BEGIN;
		INSERT INTO c SELECT g, 1, CASE WHEN g = 250 THEN 5000 ELSE 1 END FROM generate_series(1, 500) g;
		SET CONSTRAINTS c_fk_a IMMEDIATE;
		DELETE FROM c WHERE id = 250;
		COMMIT;")|$(q "SELECT count(*) FROM c;")" \
	"ok|499"

# The memo keeps one group's marks at a time. COMMIT checks the first group's
# 1000 rows, then the second group's 500, where the deleted orphan is: the
# marks must be the second group's by then, not the first's still.
child c
check "a deferred FK skips a row deleted in the second of two row groups, and COMMIT succeeds" \
	"$(xact "BEGIN;
		INSERT INTO c SELECT g, 1, CASE WHEN g = 1250 THEN 5000 ELSE 1 END FROM generate_series(1, 1500) g;
		DELETE FROM c WHERE id = 1250;
		COMMIT;")|$(q "SELECT count(*) FROM c;")|$(q "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('c');")" \
	"ok|1499|2"

# ---- the memo is per storage --------------------------------------------------
# c2 and c3 number their rows alike, so row 250 of c3 sits where row 250 of c2
# does. c3's orphan is deleted, then c2's memo is filled last. COMMIT checks
# c3's rows first, in queue order; answered from c2's groups and marks, c3's
# deleted orphan reads live and is refused.
child c2
child c3
check "premise: two children number their rows alike" \
	"$(session "BEGIN; INSERT INTO c2 VALUES (1, 1, 1); INSERT INTO c3 VALUES (1, 1, 1);
		SELECT 'same=' || ((SELECT ctid FROM c2) = (SELECT ctid FROM c3)); ROLLBACK;" | grep '^same=')" "same=true"
check "a deferred FK on one child is answered from that child's memo, not another's" \
	"$(xact "BEGIN;
		INSERT INTO c3 SELECT g, 1, CASE WHEN g = 250 THEN 5000 ELSE 1 END FROM generate_series(1, 500) g;
		DELETE FROM c3 WHERE id = 250;
		INSERT INTO c2 SELECT g, 1, 1 FROM generate_series(1, 500) g;
		SET CONSTRAINTS c2_fk_a IMMEDIATE;
		COMMIT;")|$(q "SELECT count(*) FROM c2;")|$(q "SELECT count(*) FROM c3;")" \
	"ok|500|499"

# ---- the memo also answers the deferrable unique recheck -----------------------
# Two more SnapshotSelf callers in core ask about the row being inserted, and both
# reach the memo through pgcolumnar_index_fetch_tuple: unique_key_recheck fetches
# the row it rechecks, and _bt_check_unique asks whether that row is still live
# before it reports the conflict. A deferrable unique constraint queues a recheck
# only for a row whose insert found a possible duplicate, here the last of 3500.
# The FK on the same table checks every row, and those checks fill the memo before
# the group holding the last row is flushed. A memo that missed that flush answers
# "not live" for the last row, the recheck skips it, and a second key 1 commits.
# The premise INSERT is the same statement without the duplicate, rolled back.
psql_run "CREATE TABLE u5 (k int, p int REFERENCES p,
		CONSTRAINT u5_k UNIQUE (k) DEFERRABLE INITIALLY IMMEDIATE) USING pgcolumnar;
	SELECT pgcolumnar.set_options('u5', stripe_row_limit => 1000);" >/dev/null
check "premise: the unique-recheck INSERT spans 4 row groups" \
	"$(session "BEGIN;
		INSERT INTO u5 SELECT g, 1 + g % 100 FROM generate_series(1, 3500) g;
		SELECT 'groups=' || count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('u5');
		ROLLBACK;" | grep '^groups=')" "groups=4"
check "a deferrable unique constraint refuses a duplicate in the last row group of an FK-checked INSERT with 23505, and nothing is added" \
	"$(xact "INSERT INTO u5 SELECT CASE WHEN g = 3500 THEN 1 ELSE g END, 1 + g % 100 FROM generate_series(1, 3500) g;")|$(q "SELECT count(*) FROM u5;")" \
	'23505|duplicate key value violates unique constraint "u5_k"|0'

# ---- a self-referencing foreign key -------------------------------------------
# With row locks (#2095) a columnar table may reference itself. A parent and
# its child in one INSERT pass the check, which reads the parent under
# SnapshotSelf; an orphan fails.
psql_run "CREATE TABLE sr (id int PRIMARY KEY, parent int) USING pgcolumnar;" >/dev/null
check "a self-referencing foreign key on a pgcolumnar table can be created, accepts a parent and child in one INSERT, and refuses an orphan with 23503" \
	"$(xact "ALTER TABLE sr ADD FOREIGN KEY (parent) REFERENCES sr (id);")|$(xact "INSERT INTO sr VALUES (1, NULL), (2, 1);")|$(xact "INSERT INTO sr VALUES (3, 99);" | cut -d'|' -f1)" \
	"ok|ok|23503"

# ---- the memo is SnapshotSelf's alone ------------------------------------------
# The unique check reads under a dirty snapshot, which must see another
# session's group as soon as it is flushed. Session A's INSERT probes key 5
# first: the index entry of a deleted row, so the fetch reads the row groups.
# Then it waits, inside the same statement, until session B has flushed a
# one-row group holding key 1001 and sleeps before committing it. A's second
# row is key 1001: the unique check must find B's row, wait for B, and refuse
# the duplicate with 23505. A memo built by the first probe would not hold B's
# group, and A would commit a second 1001. Both sessions turn off the unique
# insert lock, whose per-key buckets would otherwise make B wait for A when
# key 5 and key 1001 share a bucket: the dirty snapshot alone finds B's row.
psql_run "CREATE TABLE u (id int, v int) USING pgcolumnar;
	SELECT pgcolumnar.set_options('u', stripe_row_limit => 1000);
	CREATE UNIQUE INDEX u_id ON u (id);
	INSERT INTO u SELECT g, 0 FROM generate_series(1, 10) g;
	DELETE FROM u WHERE id = 5;" >/dev/null
psql_run "CREATE FUNCTION after_b_flushed(k int) RETURNS int LANGUAGE plpgsql AS \$\$
	BEGIN
		PERFORM set_config('application_name', 'fk_self_a_probed', false);
		FOR i IN 1 .. 300 LOOP
			IF EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'fk_self_b'
			           AND state = 'active' AND query LIKE 'SELECT pg_sleep%') THEN
				RETURN k;
			END IF;
			PERFORM pg_sleep(0.1);
			PERFORM pg_stat_clear_snapshot();
		END LOOP;
		RAISE EXCEPTION 'session B did not flush within 30 s';
	END \$\$;" >/dev/null
B_SQL="DO \$\$ BEGIN
	FOR i IN 1 .. 300 LOOP
		EXIT WHEN EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'fk_self_a_probed');
		PERFORM pg_sleep(0.1);
		PERFORM pg_stat_clear_snapshot();
	END LOOP; END \$\$;
SET pgcolumnar.enable_unique_insert_lock = off;
BEGIN;
INSERT INTO u VALUES (1001, 0);
SELECT pg_sleep(2);
COMMIT;"
env PGAPPNAME=fk_self_b PATH="$PGC_BINDIR:$PATH" psql -X -q -At -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
	-d "$PGC_DB" -v ON_ERROR_STOP=1 <<<"$B_SQL" >/dev/null 2>&1 &
b_pid=$!
a_out="$(xact "SET lock_timeout = '20s'; SET pgcolumnar.enable_unique_insert_lock = off;
	INSERT INTO u SELECT CASE WHEN g = 1 THEN 5 ELSE after_b_flushed(1001) END, 0 FROM generate_series(1, 2) g;")"
wait "$b_pid"; b_rc=$?
check "the unique check still sees another session's group flushed after an earlier probe in the statement (23505)" \
	"$a_out|b_rc=$b_rc|$(q "SELECT count(*) FROM u;")|$(q "SELECT count(*) FROM u WHERE id = 1001;")" \
	'23505|duplicate key value violates unique constraint "u_id"|b_rc=0|10|1'

check "no backend was terminated by a signal" "$(crashes)" "$CRASHES_BEFORE"

pgc_summary
