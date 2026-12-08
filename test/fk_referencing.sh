#!/usr/bin/env bash
#
# pgColumnar foreign keys that reference a columnar table.
#
# Referential integrity reads the referenced row with FOR KEY SHARE, to hold the
# parent key still until the referencing transaction ends. Row locking is not
# implemented for columnar tables, so that read raises.
#
# Before this was refused at DDL, the constraint was accepted and then every
# insert into the referencing table failed, including inserts that satisfied it:
#
#     CREATE TABLE parent (id int PRIMARY KEY) USING pgcolumnar;
#     INSERT INTO parent VALUES (1);
#     CREATE TABLE child (id int REFERENCES parent(id));   -- accepted
#     INSERT INTO child VALUES (1);                        -- parent row exists
#     ERROR:  columnar: row locking is not supported yet
#
# A table that can never be written to is worse than a constraint that is
# refused, and the refusal belongs where the configuration is chosen. Core does
# the same for an unlogged table under a foreign key: it fails at CREATE TABLE
# rather than at every INSERT.
#
# The direction matters and is the reason this file is not one check. Only the
# REFERENCED side is refused. Columnar on the REFERENCING side reads a heap
# parent and writes its own rows through the ordinary insert path, so it works
# and must keep working -- a fix that rejected both directions would take away
# something that does.
#
# There are two ways into that configuration and the file covers both. Creating
# the constraint against a columnar table is one; making an already-referenced
# table columnar is the other, and it reaches the identical dead end from the
# opposite side (sections 5 and 6). The second is refused at
# ALTER TABLE ... SET ACCESS METHOD, so the controls there are about not
# over-reaching: an unrelated ALTER TABLE on a referenced table, a conversion of
# the referencing side, and a conversion of a table with no foreign key at all
# must all still work.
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

# --- 1. the referenced side is refused, at DDL ---------------------------------

psql_run "DROP TABLE IF EXISTS fk_child; DROP TABLE IF EXISTS fk_parent;
	CREATE TABLE fk_parent (id int PRIMARY KEY) USING pgcolumnar;
	INSERT INTO fk_parent VALUES (1), (2);" >/dev/null

err="$(psql_run "CREATE TABLE fk_child (id int REFERENCES fk_parent(id));" 2>&1 || true)"

check "a foreign key referencing a columnar table is refused" \
	"$(case "$err" in *"cannot create a foreign key referencing columnar table"*) echo yes ;;
		*) echo "no ($err)" ;; esac)" \
	"yes"

# The message has to name the reason, because the person reading it chose a
# perfectly ordinary schema and needs to know which half to change.
check "and the error says why" \
	"$(case "$err" in *"row locking is not supported"*) echo yes ;; *) echo "no ($err)" ;; esac)" \
	"yes"

check "the refused table was not left behind" \
	"$(q "SELECT count(*) FROM pg_class WHERE relname = 'fk_child';")" "0"

# --- 2. ALTER TABLE ADD CONSTRAINT is refused too ------------------------------

# Same constraint by a different route. A check on CREATE TABLE alone would let
# this one through, and the trap would be identical.
psql_run "DROP TABLE IF EXISTS fk_child2;
	CREATE TABLE fk_child2 (id int);" >/dev/null

err2="$(psql_run "ALTER TABLE fk_child2 ADD CONSTRAINT fk_c2
	FOREIGN KEY (id) REFERENCES fk_parent(id);" 2>&1 || true)"

check "ALTER TABLE ADD CONSTRAINT is refused by the same rule" \
	"$(case "$err2" in *"cannot create a foreign key referencing columnar table"*) echo yes ;;
		*) echo "no ($err2)" ;; esac)" \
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

# --- 5. the same configuration reached by converting the parent ----------------

# Refusing the constraint closes the door where the constraint is created. The
# same unusable state is reachable from the other end: create both tables as
# heap, then make the referenced one columnar. The constraint remains, the
# parent is columnar, and every later insert into the child fails.
psql_run "DROP TABLE IF EXISTS fk_conv_child; DROP TABLE IF EXISTS fk_conv_parent;
	CREATE TABLE fk_conv_parent (id int PRIMARY KEY);
	CREATE TABLE fk_conv_child (id int REFERENCES fk_conv_parent(id));
	INSERT INTO fk_conv_parent VALUES (1);
	INSERT INTO fk_conv_child VALUES (1);" >/dev/null

conv="$(psql_run "ALTER TABLE fk_conv_parent SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"

check "converting an FK-referenced table to columnar is refused" \
	"$(case "$conv" in *"referenced by a foreign key"*) echo yes ;; *) echo "no ($conv)" ;; esac)" \
	"yes"

check "and the error names the constraint" \
	"$(case "$conv" in *"row locking is not supported"*) echo yes ;; *) echo "no ($conv)" ;; esac)" \
	"yes"

# The refusal has to leave the table alone, not half-convert it.
check "the parent is still a row store" \
	"$(q "SELECT am.amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam
		WHERE c.relname = 'fk_conv_parent';" | tail -1)" "heap"

# The trap this exists to prevent: the child stays writable.
psql_run "INSERT INTO fk_conv_parent VALUES (2);" >/dev/null 2>&1
ins="$(psql_run "INSERT INTO fk_conv_child VALUES (2);" 2>&1 || true)"
check "the child is still writable afterwards" \
	"$(case "$ins" in *ERROR*) echo "no ($ins)" ;; *) echo yes ;; esac)" \
	"yes"

# The extension's own helper runs the same statement, so it must be refused the
# same way rather than becoming a way around the check.
helper="$(psql_run "SELECT pgcolumnar.alter_table_set_access_method('fk_conv_parent', 'pgcolumnar');" 2>&1 || true)"
check "the conversion helper is refused identically" \
	"$(case "$helper" in *"referenced by a foreign key"*) echo yes ;; *) echo "no ($helper)" ;; esac)" \
	"yes"

# --- 6. and nothing else about SET ACCESS METHOD changes -----------------------

# The over-rejection controls. A rule keyed on the wrong side, or one that fired
# for any ALTER TABLE rather than this one, passes every check above and fails
# these.

psql_run "DROP TABLE IF EXISTS fk_conv_plain;
	CREATE TABLE fk_conv_plain (id int PRIMARY KEY);
	INSERT INTO fk_conv_plain VALUES (1);" >/dev/null
plain="$(psql_run "ALTER TABLE fk_conv_plain SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"
check "a table with no foreign key still converts" \
	"$(case "$plain" in *ERROR*) echo "no ($plain)" ;; *) echo yes ;; esac)" \
	"yes"

# The referencing side is the direction that works, so converting the CHILD must
# still be allowed -- this is the mirror of check 3 above.
childconv="$(psql_run "ALTER TABLE fk_conv_child SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"
check "converting the referencing side is still allowed" \
	"$(case "$childconv" in *ERROR*) echo "no ($childconv)" ;; *) echo yes ;; esac)" \
	"yes"

# An unrelated ALTER TABLE on an FK-referenced table must be untouched. Checking
# the command rather than the post-alter state is what keeps this true: a rule
# that fired whenever a referenced table was columnar would reject this.
other="$(psql_run "ALTER TABLE fk_conv_parent ADD COLUMN note text;" 2>&1 || true)"
check "an unrelated ALTER TABLE on a referenced table is unaffected" \
	"$(case "$other" in *ERROR*) echo "no ($other)" ;; *) echo yes ;; esac)" \
	"yes"

# Converting away from columnar is not this rule's business.
back="$(psql_run "ALTER TABLE fk_conv_plain SET ACCESS METHOD heap;" 2>&1 || true)"
check "converting back to heap is unaffected" \
	"$(case "$back" in *ERROR*) echo "no ($back)" ;; *) echo yes ;; esac)" \
	"yes"

# AND ON THE REFERENCED TABLE ITSELF (#1341). The control above converts a table
# with no foreign key, so it cannot see a rule that refuses every SET ACCESS METHOD
# on a referenced table whatever the target: with the guard's columnar-target test
# removed, this file stayed 26/26. Only a columnar target needs the row lock the
# constraint cannot get.
refheap="$(psql_run "ALTER TABLE fk_conv_parent SET ACCESS METHOD heap;" 2>&1 || true)"
check "an FK-referenced table may still be set to a row store" \
	"$(case "$refheap" in *ERROR*) echo "no ($refheap)" ;; *) echo yes ;; esac)" \
	"yes"

# --- 7. a partitioned parent is refused too (#201) -----------------------------

# A partitioned table has no storage, so setting its access method breaks nothing
# at the time. It chooses what every later partition inherits, and core clones a
# foreign key to each new partition, so with the constraint in place every
# ordinary partition creation is then refused -- by an error naming the partition
# the user just wrote, saying nothing about the ALTER that caused it.
#
# The routes that were already covered are asserted first, because they are what
# makes this a small gap rather than a trap: the constraint-side check fires on
# the cloned constraint, so a columnar partition is refused however it arrives.

psql_run "DROP TABLE IF EXISTS fk_pc; DROP TABLE IF EXISTS fk_pp;
	CREATE TABLE fk_pp (id int PRIMARY KEY) PARTITION BY RANGE (id);
	CREATE TABLE fk_pp1 PARTITION OF fk_pp FOR VALUES FROM (1) TO (100);
	CREATE TABLE fk_pc (id int REFERENCES fk_pp(id));" >/dev/null

perr="$(psql_run "CREATE TABLE fk_pp2 PARTITION OF fk_pp
	FOR VALUES FROM (100) TO (200) USING pgcolumnar;" 2>&1 || true)"

check "a columnar partition of an FK-referenced parent is refused" \
	"$(case "$perr" in *"cannot create a foreign key referencing columnar table"*) echo yes ;;
		*) echo "no ($perr)" ;; esac)" \
	"yes"

aerr="$(psql_run "ALTER TABLE fk_pp SET ACCESS METHOD pgcolumnar;" 2>&1 || true)"

check "and setting the parent's access method is refused as well" \
	"$(case "$aerr" in *"cannot convert table"*) echo yes ;; *) echo "no ($aerr)" ;; esac)" \
	"yes"

# The consequence that made it worth refusing: without this, the parent keeps a
# columnar access method and the next ordinary partition creation fails.
# Asked as "did it become columnar", not "is it heap": a partitioned table that
# has never been given an access method has relam = 0, so a join against pg_am
# returns nothing and an equality test against 'heap' fails on a correct build.
# It did, on the first run of this check.
check "so the parent did not become columnar" \
	"$(q "SELECT count(*) FROM pg_class c JOIN pg_am a ON a.oid = c.relam
		WHERE c.relname = 'fk_pp' AND a.amname = 'pgcolumnar';")" \
	"0"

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

# A partitioned child: the check is the partition's, and the partition is columnar.
check "a non-key UPDATE of a committed row in a columnar partition runs no check, as heap" \
	"$(ri_scans "SELECT 1" "UPDATE @T@ SET v = v + 1 WHERE id = 1")" "heap=ok:0 columnar=ok:0"

check "a row this transaction inserted into a columnar partition is checked again, as heap" \
	"$(ri_scans "INSERT INTO @T@ VALUES (10, 1, 0)" "UPDATE @T@ SET v = v + 1 WHERE id = 10")" \
	"heap=ok:1 columnar=ok:1"

check "an UPDATE of a columnar partition's key to a missing parent fails with 23503, as heap" \
	"$(ri_scans "SELECT 1" "UPDATE @T@ SET pid = 99 WHERE id = 2")" "heap=23503 columnar=23503"

pgc_summary
