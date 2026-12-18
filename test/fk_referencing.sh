#!/usr/bin/env bash
#
# pgColumnar foreign keys that reference a columnar table.
#
# Referential integrity reads the referenced row with FOR KEY SHARE, to hold the
# parent key still until the referencing transaction ends. Until row locks
# (#2095) columnar tables could not take that lock, so a foreign key to one was
# refused at DDL (#1341), by both routes into it: creating the constraint, and
# converting a referenced table to columnar.
#
# With row locks the constraint is created and enforced. Sections 1, 2, 5 and 7
# check each route: the constraint is accepted, a child row with a parent row is
# accepted, an orphan fails with 23503, and a DELETE of a referenced parent row
# fails with 23503. The controls kept from the refusal check that nothing else
# about SET ACCESS METHOD changed, and that a columnar table may still refer to
# a heap table (section 3). The waits between parent and child writers are in
# test/row_locking.sh.
#
# Section 8 is the referencing side's UPDATE (#2450): on PG 17 and later every
# UPDATE of a columnar table with a foreign key failed with 0A000, and each arm
# there is measured against a heap child in the same session.
#
# Usage:  test/fk_referencing.sh [PG_CONFIG]
# Written fresh for pgColumnar.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"

# --- 1. a foreign key may refer to a columnar table (#2095) ----------------------

# Referential integrity reads the referenced row with FOR KEY SHARE. Until row
# locks (#2095) this was refused at DDL (#1341). Now the constraint is created
# and enforced on both sides.
psql_run "DROP TABLE IF EXISTS fk_child; DROP TABLE IF EXISTS fk_parent;
	CREATE TABLE fk_parent (id int PRIMARY KEY) USING pgcolumnar;
	INSERT INTO fk_parent VALUES (1), (2);" >/dev/null

err="$(psql_run "CREATE TABLE fk_child (id int REFERENCES fk_parent(id));" 2>&1 || true)"
check "a foreign key can refer to a columnar table" \
	"$(case "$err" in *ERROR*) echo "no ($err)" ;; *) echo yes ;; esac)" \
	"yes"

ins="$(psql_run "INSERT INTO fk_child VALUES (1);" 2>&1 || true)"
check "a child row whose parent row exists is accepted" \
	"$(case "$ins" in *ERROR*) echo "no ($ins)" ;; *) echo yes ;; esac)" \
	"yes"

orphan="$(psql_run "INSERT INTO fk_child VALUES (9);" 2>&1 || true)"
check "a child row with no parent row fails with 23503" \
	"$(case "$orphan" in *"violates foreign key constraint"*) echo yes ;; *) echo "no ($orphan)" ;; esac)" \
	"yes"

pdel="$(psql_run "DELETE FROM fk_parent WHERE id = 1;" 2>&1 || true)"
check "a DELETE of a parent row a child refers to fails with 23503" \
	"$(case "$pdel" in *"violates foreign key constraint"*) echo yes ;; *) echo "no ($pdel)" ;; esac)" \
	"yes"

# --- 2. ALTER TABLE ADD CONSTRAINT validates the rows already there -------------

# Same constraint by a different route: the validation scan of the child reads
# the columnar parent.
psql_run "DROP TABLE IF EXISTS fk_child2;
	CREATE TABLE fk_child2 (id int);
	INSERT INTO fk_child2 VALUES (2), (7);" >/dev/null

err2="$(psql_run "ALTER TABLE fk_child2 ADD CONSTRAINT fk_c2
	FOREIGN KEY (id) REFERENCES fk_parent(id);" 2>&1 || true)"
check "ALTER TABLE ADD CONSTRAINT referring to a columnar table refuses an existing orphan row" \
	"$(case "$err2" in *"violates foreign key constraint"*) echo yes ;; *) echo "no ($err2)" ;; esac)" \
	"yes"

err2b="$(psql_run "DELETE FROM fk_child2 WHERE id = 7;
	ALTER TABLE fk_child2 ADD CONSTRAINT fk_c2 FOREIGN KEY (id) REFERENCES fk_parent(id);" 2>&1 || true)"
check "and once the orphan is gone the constraint is added" \
	"$(case "$err2b" in *ERROR*) echo "no ($err2b)" ;; *) echo yes ;; esac)" \
	"yes"

# --- 3. the other direction still works ----------------------------------------

# This is the check that fails if the fix is too broad, and it is the one worth
# keeping if either is ever dropped: a columnar table on the REFERENCING side
# reads a heap parent, which locks fine, and writes its own rows through the
# ordinary insert path. That combination worked before and must still.

psql_run "DROP TABLE IF EXISTS fk_c_child; DROP TABLE IF EXISTS fk_h_parent;
	CREATE TABLE fk_h_parent (id int PRIMARY KEY);
	INSERT INTO fk_h_parent VALUES (1), (2), (3);" >/dev/null

err3="$(psql_run "CREATE TABLE fk_c_child (id int REFERENCES fk_h_parent(id), v text)
	USING pgcolumnar;" 2>&1 || true)"

check "a columnar table may reference a heap table" \
	"$(case "$err3" in *ERROR*) echo "no ($err3)" ;; *) echo yes ;; esac)" \
	"yes"

psql_run "INSERT INTO fk_c_child VALUES (1, 'a'), (2, 'b');" >/dev/null 2>&1

check "and rows that satisfy it are accepted" \
	"$(q "SELECT count(*) FROM fk_c_child;")" "2"

# and the constraint is still enforced in that direction
bad="$(psql_run "INSERT INTO fk_c_child VALUES (99, 'nope');" 2>&1 || true)"
check "a row that violates it is still rejected" \
	"$(case "$bad" in *"violates foreign key constraint"*) echo yes ;; *) echo "no ($bad)" ;; esac)" \
	"yes"

# A deferred foreign key checks each referencing row at commit, and core first asks
# the access method whether the row is still live under SnapshotSelf
# (RI_FKey_check). A row deleted before commit is not, so heap skips its check and
# commits. pgcolumnar answered "live" without looking until #2060, so the same
# transaction failed with 23503 on a row that no longer existed. The check above is
# the control: a row that stays must still be rejected.
psql_run "DROP TABLE IF EXISTS fk_dc_child;
	CREATE TABLE fk_dc_child (id int, pid int REFERENCES fk_h_parent(id)
		DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar;" >/dev/null
dc="$(psql_run "BEGIN; INSERT INTO fk_dc_child VALUES (3, 99999);
	DELETE FROM fk_dc_child WHERE id = 3; COMMIT;" 2>&1 || true)"
check "a deferred foreign key does not check a referencing row deleted before commit, as heap" \
	"$(case "$dc" in *ERROR*) echo "no ($dc)" ;; *) echo ok ;; esac)|$(q "SELECT count(*) FROM fk_dc_child;")" \
	"ok|0"

# --- 4. constraints that do not need a row lock are unaffected -----------------

# The rule keys on the constraint being FOREIGN and on the referenced side being
# columnar. Everything else must be untouched, or this fix has taken away far
# more than the trap it removes.

psql_run "DROP TABLE IF EXISTS fk_other;" >/dev/null
err4="$(psql_run "CREATE TABLE fk_other (
		id int PRIMARY KEY,
		k  int UNIQUE,
		v  int CHECK (v > 0),
		w  int NOT NULL
	) USING pgcolumnar;" 2>&1 || true)"

check "primary key, unique, check and not-null on a columnar table are unaffected" \
	"$(case "$err4" in *ERROR*) echo "no ($err4)" ;; *) echo yes ;; esac)" \
	"yes"

psql_run "INSERT INTO fk_other VALUES (1, 10, 5, 7);" >/dev/null 2>&1
check "and they still work" "$(q "SELECT count(*) FROM fk_other;")" "1"

viol="$(psql_run "INSERT INTO fk_other VALUES (1, 11, 5, 7);" 2>&1 || true)"
check "the primary key is still enforced" \
	"$(case "$viol" in *"duplicate key"*) echo yes ;; *) echo "no ($viol)" ;; esac)" \
	"yes"

# a foreign key between two heap tables must be entirely unaffected
psql_run "DROP TABLE IF EXISTS fk_hh_child; DROP TABLE IF EXISTS fk_hh_parent;
	CREATE TABLE fk_hh_parent (id int PRIMARY KEY);" >/dev/null
err5="$(psql_run "CREATE TABLE fk_hh_child (id int REFERENCES fk_hh_parent(id));" 2>&1 || true)"

check "a foreign key between two heap tables is unaffected" \
	"$(case "$err5" in *ERROR*) echo "no ($err5)" ;; *) echo yes ;; esac)" \
	"yes"

# --- 5. converting a referenced table to columnar ------------------------------

# Until row locks this was refused too, since the converted parent could not
# serve the constraint. Now the conversion goes through and the constraint
# still holds on both sides.
psql_run "DROP TABLE IF EXISTS fk_conv_child; DROP TABLE IF EXISTS fk_conv_parent;
	CREATE TABLE fk_conv_parent (id int PRIMARY KEY);
	CREATE TABLE fk_conv_child (id int REFERENCES fk_conv_parent(id));
	INSERT INTO fk_conv_parent VALUES (1);
	INSERT INTO fk_conv_child VALUES (1);" >/dev/null

conv="$(psql_run "ALTER TABLE fk_conv_parent SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"
check "an FK-referenced table converts to columnar" \
	"$(case "$conv" in *ERROR*) echo "no ($conv)" ;; *) echo yes ;; esac)" \
	"yes"

check "and the parent is columnar" \
	"$(q "SELECT am.amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam
		WHERE c.relname = 'fk_conv_parent';" | tail -1)" "pgcolumnar"

psql_run "INSERT INTO fk_conv_parent VALUES (2);" >/dev/null 2>&1
ins="$(psql_run "INSERT INTO fk_conv_child VALUES (2);" 2>&1 || true)"
check "the child is still writable afterwards" \
	"$(case "$ins" in *ERROR*) echo "no ($ins)" ;; *) echo yes ;; esac)" \
	"yes"

corphan="$(psql_run "INSERT INTO fk_conv_child VALUES (9);" 2>&1 || true)"
check "and a child row with no parent row still fails with 23503 after the conversion" \
	"$(case "$corphan" in *"violates foreign key constraint"*) echo yes ;; *) echo "no ($corphan)" ;; esac)" \
	"yes"

# The extension's own helper runs the same statement.
psql_run "DROP TABLE IF EXISTS fk_hconv_child; DROP TABLE IF EXISTS fk_hconv_parent;
	CREATE TABLE fk_hconv_parent (id int PRIMARY KEY);
	CREATE TABLE fk_hconv_child (id int REFERENCES fk_hconv_parent(id));" >/dev/null
helper="$(psql_run "SELECT pgcolumnar.alter_table_set_access_method('fk_hconv_parent', 'pgcolumnar');" 2>&1 || true)"
check "the conversion helper converts an FK-referenced table too" \
	"$(case "$helper" in *ERROR*) echo "no ($helper)" ;; *) echo yes ;; esac)/$(q "SELECT am.amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam WHERE c.relname = 'fk_hconv_parent';" | tail -1)" \
	"yes/pgcolumnar"

# --- 6. and nothing else about SET ACCESS METHOD changes -----------------------

# Controls kept from the refusal (#1341): conversions of an unreferenced table,
# of the referencing side, back to heap, and an unrelated ALTER TABLE.

psql_run "DROP TABLE IF EXISTS fk_conv_plain;
	CREATE TABLE fk_conv_plain (id int PRIMARY KEY);
	INSERT INTO fk_conv_plain VALUES (1);" >/dev/null
plain="$(psql_run "ALTER TABLE fk_conv_plain SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"
check "a table with no foreign key still converts" \
	"$(case "$plain" in *ERROR*) echo "no ($plain)" ;; *) echo yes ;; esac)" \
	"yes"

# Converting the referencing side.
childconv="$(psql_run "ALTER TABLE fk_conv_child SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"
check "converting the referencing side is still allowed" \
	"$(case "$childconv" in *ERROR*) echo "no ($childconv)" ;; *) echo yes ;; esac)" \
	"yes"

# An unrelated ALTER TABLE on an FK-referenced table, now columnar.
other="$(psql_run "ALTER TABLE fk_conv_parent ADD COLUMN note text;" 2>&1 || true)"
check "an unrelated ALTER TABLE on a referenced table is unaffected" \
	"$(case "$other" in *ERROR*) echo "no ($other)" ;; *) echo yes ;; esac)" \
	"yes"

back="$(psql_run "ALTER TABLE fk_conv_plain SET ACCESS METHOD heap;" 2>&1 || true)"
check "converting back to heap is unaffected" \
	"$(case "$back" in *ERROR*) echo "no ($back)" ;; *) echo yes ;; esac)" \
	"yes"

# And the referenced table itself, back to a row store (#1341).
refheap="$(psql_run "ALTER TABLE fk_conv_parent SET ACCESS METHOD heap;" 2>&1 || true)"
check "an FK-referenced table may still be set to a row store" \
	"$(case "$refheap" in *ERROR*) echo "no ($refheap)" ;; *) echo yes ;; esac)" \
	"yes"

# --- 7. a partitioned referenced parent (#201) --------------------------------

# Core clones a foreign key to each new partition. Until row locks, a columnar
# partition of a referenced parent, and setting the parent's access method,
# were refused (#201). Now both go through, and the constraint holds.
psql_run "DROP TABLE IF EXISTS fk_pc; DROP TABLE IF EXISTS fk_pp;
	CREATE TABLE fk_pp (id int PRIMARY KEY) PARTITION BY RANGE (id);
	CREATE TABLE fk_pp1 PARTITION OF fk_pp FOR VALUES FROM (1) TO (100);
	CREATE TABLE fk_pc (id int REFERENCES fk_pp(id));" >/dev/null

perr="$(psql_run "CREATE TABLE fk_pp2 PARTITION OF fk_pp
	FOR VALUES FROM (100) TO (200) USING pgcolumnar;" 2>&1 || true)"
check "a columnar partition of an FK-referenced parent can be created" \
	"$(case "$perr" in *ERROR*) echo "no ($perr)" ;; *) echo yes ;; esac)" \
	"yes"

psql_run "INSERT INTO fk_pp VALUES (150);" >/dev/null 2>&1
pok="$(psql_run "INSERT INTO fk_pc VALUES (150);" 2>&1 || true)"
pbad="$(psql_run "INSERT INTO fk_pc VALUES (160);" 2>&1 || true)"
check "a child row referring to a row in the columnar partition is accepted, and one with no parent row fails with 23503" \
	"$(case "$pok" in *ERROR*) echo "no ($pok)" ;; *) echo ok ;; esac)|$(case "$pbad" in *"violates foreign key constraint"*) echo 23503 ;; *) echo "no ($pbad)" ;; esac)" \
	"ok|23503"

if [ "$PGC_MAJOR" -ge 17 ]; then
	aerr="$(psql_run "ALTER TABLE fk_pp SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"
	check "setting the access method of an FK-referenced partitioned parent to columnar is accepted" \
		"$(case "$aerr" in *ERROR*) echo "no ($aerr)" ;; *) echo yes ;; esac)/$(q "SELECT count(*) FROM pg_class c JOIN pg_am a ON a.oid = c.relam
			WHERE c.relname = 'fk_pp' AND a.amname = 'pgcolumnar';")" \
		"yes/1"
fi

check "and a partition can still be created the ordinary way" \
	"$(psql_run "CREATE TABLE fk_pp3 PARTITION OF fk_pp
		FOR VALUES FROM (200) TO (300);" 2>&1 | grep -c ERROR)" \
	"0"

# The control, and the one that fails if the rule is keyed on the wrong thing: a
# partitioned table nobody references converts fine, and its partitions inherit.
#
# Core accepts SET ACCESS METHOD on a partitioned table only from PostgreSQL 17.
# Before that it refuses every such ALTER whether or not a foreign key is
# involved, so the control cannot be expressed there and these two checks fail on
# a correct build. They did: added by #206 for issue #201 and gated on 18 and 19
# only, they went in red on 15 and 16 and stayed red until the next full matrix
# found them.
#
# The older majors get the inverse assertion rather than a silent skip, so the
# suite still says something on them: the refusal must be core's, by core's
# message. If this extension ever starts refusing first, or core lifts the
# restriction, that check fails and this branch gets revisited.
psql_run "DROP TABLE IF EXISTS fk_free;
	CREATE TABLE fk_free (id int) PARTITION BY RANGE (id);" >/dev/null

if [ "$PGC_MAJOR" -ge 17 ]; then
	check "a partitioned table with no foreign key still converts" \
		"$(psql_run "ALTER TABLE fk_free SET ACCESS METHOD pgcolumnar;" 2>&1 | grep -c ERROR)" \
		"0"

	check "and its partitions inherit the columnar access method" \
		"$(psql_run "CREATE TABLE fk_free1 PARTITION OF fk_free FOR VALUES FROM (1) TO (100);" >/dev/null 2>&1;
		   q "SELECT amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam
			WHERE c.relname = 'fk_free1';")" \
		"pgcolumnar"
else
	ferr="$(psql_run "ALTER TABLE fk_free SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"

	check "before 17, core refuses this for every partitioned table" \
		"$(case "$ferr" in *"cannot change access method of a partitioned table"*) echo yes ;;
			*) echo "no ($ferr)" ;; esac)" \
		"yes"
fi

# --- 8. updating a columnar row that references a heap parent (#2450) ----------

# On an UPDATE of a referencing row, core decides whether to queue the foreign-key
# check by asking whether this transaction inserted the OLD row
# (RI_FKey_fk_upd_check_required). A row of its own is checked even when its key
# is unchanged, because the UPDATE makes the INSERT's own check skip that row; a
# row another transaction inserted is checked only when its key changes. 17 and
# later ask the slot (slot_is_current_xact_tuple), and the columnar slot inherited
# the virtual slot's answer, which is an error: every UPDATE of a columnar table
# with a foreign key failed with 0A000 there, even one that left the key alone. 15
# and 16 read xmin through getsysattr instead, which the columnar slot answers.
#
# Every arm runs twice in one session, against a heap child and a columnar child,
# each with a heap parent of its own, and the expected value names both. The heap
# half is the premise: it says the observable distinguishes something on this
# major. "Was the check queued" is read as how many times this transaction scanned
# the parent during the UPDATE: the check is a query against the parent, and
# nothing else in these transactions reads it.

RI_SCANS="(SELECT seq_scan + coalesce(idx_scan, 0) FROM pg_stat_xact_user_tables
	WHERE relid = '@P@'::regclass)"

# ri_run AM SQL -> SQL with its placeholders named for AM (@P@ the parent, @C@ the
# child, @D@ a deferred child, @K@ a cascading child, @N@ a set-null child, @T@ a
# partitioned child, @G@ a deferred child whose AFTER INSERT trigger updates the
# new row), run as one script: its last output line, or the first
# error's SQLSTATE. A server that died is reported as itself, not as a SQLSTATE.
ri_run() {
	local sql out rc k
	sql="$2"
	for k in P C D K N T G; do sql="${sql//@$k@/ri_${k,,}_$1}"; done
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -X -At -q -h 127.0.0.1 -p "$PGC_PORT" -U postgres \
		-d "$PGC_DB" -v ON_ERROR_STOP=1 -v VERBOSITY=sqlstate 2>&1 <<<"$sql")"
	rc=$?
	if [ "$rc" = 0 ]; then
		tail -n1 <<<"$out"
	elif [[ "$out" =~ ERROR:\ +([0-9A-Z]{5}) ]]; then
		echo "${BASH_REMATCH[1]}"
	else
		echo "psql rc=$rc: $(grep -m1 . <<<"$out")"
	fi
}

# ri_both SQL -> "heap=X columnar=Y"
ri_both() {
	echo "heap=$(ri_run heap "$1") columnar=$(ri_run pgcolumnar "$1")"
}

# ri_scans SETUP UPDATE -> "heap=ok:N columnar=ok:N": in one transaction SETUP, then
# UPDATE, N being the scans of the parent the UPDATE caused; the SQLSTATE in place
# of ok:N when the transaction fails.
ri_scans() {
	ri_both "BEGIN;
$1;
SELECT $RI_SCANS AS before \\gset
$2;
SELECT 'ok:' || ($RI_SCANS - :before);
COMMIT;"
}

for am in heap pgcolumnar; do
	psql_run "DROP TABLE IF EXISTS ri_g_$am, ri_t_$am, ri_n_$am, ri_k_$am, ri_d_$am, ri_c_$am, ri_p_$am;
		CREATE TABLE ri_p_$am (pid int PRIMARY KEY);
		INSERT INTO ri_p_$am VALUES (1), (2), (5), (6), (7), (8);
		CREATE TABLE ri_c_$am (id int, pid int REFERENCES ri_p_$am, v int) USING $am;
		CREATE INDEX ON ri_c_$am (id);
		INSERT INTO ri_c_$am VALUES (1, 1, 0), (2, 1, 0), (3, 1, 0);
		CREATE TABLE ri_d_$am (id int, pid int REFERENCES ri_p_$am
			DEFERRABLE INITIALLY DEFERRED, v int) USING $am;
		CREATE TABLE ri_k_$am (id int, pid int REFERENCES ri_p_$am
			ON UPDATE CASCADE ON DELETE CASCADE, v int) USING $am;
		CREATE TABLE ri_n_$am (id int, pid int REFERENCES ri_p_$am
			ON UPDATE SET NULL ON DELETE SET NULL, v int) USING $am;
		INSERT INTO ri_k_$am VALUES (1, 5, 0), (2, 6, 0);
		INSERT INTO ri_n_$am VALUES (1, 7, 0), (2, 8, 0);
		CREATE TABLE ri_t_$am (id int, pid int REFERENCES ri_p_$am, v int)
			PARTITION BY RANGE (id);
		CREATE TABLE ri_t_${am}_1 PARTITION OF ri_t_$am FOR VALUES FROM (0) TO (100) USING $am;
		INSERT INTO ri_t_$am VALUES (1, 1, 0), (2, 1, 0);
		CREATE TABLE ri_g_$am (id int, pid int REFERENCES ri_p_$am
			DEFERRABLE INITIALLY DEFERRED, v int) USING $am;
		CREATE INDEX ON ri_g_$am (id);
		CREATE OR REPLACE FUNCTION ri_g_bump_$am() RETURNS trigger LANGUAGE plpgsql
			SET enable_seqscan = off SET enable_bitmapscan = off
			AS \$\$ BEGIN UPDATE ri_g_$am SET v = 1 WHERE id = NEW.id; RETURN NULL; END \$\$;
		CREATE TRIGGER ri_g_bump AFTER INSERT ON ri_g_$am
			FOR EACH ROW EXECUTE FUNCTION ri_g_bump_$am();" >/dev/null
done

check "an UPDATE of a non-key column of a committed columnar row runs no foreign-key check, as heap" \
	"$(ri_scans "SELECT 1" "UPDATE @C@ SET v = v + 1 WHERE id = 1")" "heap=ok:0 columnar=ok:0"

check "an UPDATE of the key column to a present parent runs the check and succeeds, as heap" \
	"$(ri_scans "SELECT 1" "UPDATE @C@ SET pid = 2 WHERE id = 2")" "heap=ok:1 columnar=ok:1"

check "an UPDATE of the key column to a missing parent fails with 23503, as heap" \
	"$(ri_scans "SELECT 1" "UPDATE @C@ SET pid = 99 WHERE id = 3")" "heap=23503 columnar=23503"

# The arms the answer decides. The key is unchanged in every one, so only "did this
# transaction insert the old row" queues the check.
check "a row this transaction inserted is checked again when updated with its key unchanged, as heap" \
	"$(ri_scans "INSERT INTO @C@ VALUES (10, 1, 0)" "UPDATE @C@ SET v = v + 1 WHERE id = 10")" \
	"heap=ok:1 columnar=ok:1"

check "a row an open subtransaction inserted is checked again when updated with its key unchanged, as heap" \
	"$(ri_scans "SAVEPOINT s; INSERT INTO @C@ VALUES (11, 1, 0)" "UPDATE @C@ SET v = v + 1 WHERE id = 11")" \
	"heap=ok:1 columnar=ok:1"

check "a row a released subtransaction inserted is checked again when updated in a later one, as heap" \
	"$(ri_scans "SAVEPOINT s; INSERT INTO @C@ VALUES (12, 1, 0); RELEASE s; SAVEPOINT t" \
		"UPDATE @C@ SET v = v + 1 WHERE id = 12")" \
	"heap=ok:1 columnar=ok:1"

# Through an index scan the UPDATE finds the old row by a fetch by row number,
# which can read it from this transaction's write buffer: the scan does not flush
# the buffer before it reads.
check "a row this transaction inserted, updated through an index scan, is checked again, as heap" \
	"$(ri_scans "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off;
		INSERT INTO @C@ VALUES (13, 1, 0)" "UPDATE @C@ SET v = v + 1 WHERE id = 13")" \
	"heap=ok:1 columnar=ok:1"

check "a committed row updated through an index scan with its key unchanged is not checked, as heap" \
	"$(ri_scans "SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off" \
		"UPDATE @C@ SET v = v + 1 WHERE id = 1")" \
	"heap=ok:0 columnar=ok:0"

# What a wrong "no" costs, seen without a counter. A deferred key's INSERT check
# skips a row the transaction has since updated, so the UPDATE's check is the only
# one left; without it the orphan commits.
check "a deferred key rejects at commit an orphan this transaction inserted then updated, as heap" \
	"$(ri_both "BEGIN; INSERT INTO @D@ VALUES (1, 99, 0); UPDATE @D@ SET v = 1; COMMIT;")|$(
		q "SELECT count(*) FROM ri_d_heap")|$(q "SELECT count(*) FROM ri_d_pgcolumnar")" \
	"heap=23503 columnar=23503|0|0"

check "a deferred key rejects at commit an orphan a subtransaction inserted then updated, as heap" \
	"$(ri_both "BEGIN; SAVEPOINT s; INSERT INTO @D@ VALUES (2, 99, 0); UPDATE @D@ SET v = 1;
		RELEASE s; COMMIT;")|$(
		q "SELECT count(*) FROM ri_d_heap")|$(q "SELECT count(*) FROM ri_d_pgcolumnar")" \
	"heap=23503 columnar=23503|0|0"

# The row an AFTER INSERT trigger updates is still in its statement's write buffer
# when the trigger's index scan fetches it (#2451 review): the statement flushes at
# its end, after its row triggers. The UPDATE flushes it before core fetches the
# old row for the foreign-key question, so the answer comes from the row's group.
check "a deferred key rejects at commit an orphan its own AFTER INSERT trigger updated through an index scan, as heap" \
	"$(ri_both "BEGIN; INSERT INTO @G@ VALUES (1, 99, 0); COMMIT;")|$(
		q "SELECT count(*) FROM ri_g_heap")|$(q "SELECT count(*) FROM ri_g_pgcolumnar")" \
	"heap=23503 columnar=23503|0|0"

# Actions from the heap parent write the columnar child. A cascaded UPDATE is an
# UPDATE of the child and asks the same question; SET NULL and DELETE do not reach
# it (a null key needs no check), so they are the controls. Each arm reads only the
# row its own action touched, so one arm's failure cannot redden the next.
RI_ROW="SELECT id || ':' || coalesce(pid::text, 'null')"
check "ON UPDATE CASCADE from a heap parent rewrites the columnar child's key, as heap" \
	"$(ri_both "UPDATE @P@ SET pid = 50 WHERE pid = 5; $RI_ROW FROM @K@ WHERE id = 1;")" \
	"heap=1:50 columnar=1:50"

check "ON DELETE CASCADE from a heap parent deletes the columnar child's row, as heap" \
	"$(ri_both "DELETE FROM @P@ WHERE pid = 6; SELECT count(*) FROM @K@ WHERE id = 2;")" \
	"heap=0 columnar=0"

check "ON UPDATE SET NULL from a heap parent nulls the columnar child's key, as heap" \
	"$(ri_both "UPDATE @P@ SET pid = 70 WHERE pid = 7; $RI_ROW FROM @N@ WHERE id = 1;")" \
	"heap=1:null columnar=1:null"

check "ON DELETE SET NULL from a heap parent nulls the columnar child's key, as heap" \
	"$(ri_both "DELETE FROM @P@ WHERE pid = 8; $RI_ROW FROM @N@ WHERE id = 2;")" \
	"heap=2:null columnar=2:null"

# NO ACTION: the parent's check locks the child's rows FOR KEY SHARE (ri_restrict).
# On main that lock was refused with 0A000 (#2463 review, found by OffgridwithJD).
check "a DELETE of a heap parent row a columnar child references fails with 23503 (NO ACTION), as heap" \
	"$(ri_both "DELETE FROM @P@ WHERE pid = 1;")" "heap=23503 columnar=23503"
check "an UPDATE of the key of a heap parent row a columnar child references fails with 23503 (NO ACTION), as heap" \
	"$(ri_both "UPDATE @P@ SET pid = 10 WHERE pid = 1;")" "heap=23503 columnar=23503"
check "a DELETE of a heap parent row no columnar child references succeeds, as heap" \
	"$(ri_both "INSERT INTO @P@ VALUES (30); DELETE FROM @P@ WHERE pid = 30; SELECT count(*) FROM @P@ WHERE pid = 30;")" \
	"heap=0 columnar=0"

# A partitioned child: the check is the partition's, and the partition is columnar.
check "a non-key UPDATE of a committed row in a columnar partition runs no check, as heap" \
	"$(ri_scans "SELECT 1" "UPDATE @T@ SET v = v + 1 WHERE id = 1")" "heap=ok:0 columnar=ok:0"

check "a row this transaction inserted into a columnar partition is checked again, as heap" \
	"$(ri_scans "INSERT INTO @T@ VALUES (10, 1, 0)" "UPDATE @T@ SET v = v + 1 WHERE id = 10")" \
	"heap=ok:1 columnar=ok:1"

check "an UPDATE of a columnar partition's key to a missing parent fails with 23503, as heap" \
	"$(ri_scans "SELECT 1" "UPDATE @T@ SET pid = 99 WHERE id = 2")" "heap=23503 columnar=23503"

pgc_summary
