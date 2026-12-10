#!/usr/bin/env bash
#
# Foreign keys that refer to a columnar table give heap's results (#2096).
#
# Until row locks (#2095) a foreign key could not refer to a columnar table: the
# referential-integrity check reads the parent row with FOR KEY SHARE, and
# pgcolumnar_tuple_lock refused every lock with 0A000. So the constraint was refused at
# DDL, by ADD CONSTRAINT and by SET ACCESS METHOD. fk_referencing covers the basic
# routes and row_locking the waits and races between parent and child writers. This
# suite covers the rest of the constraint's life on a columnar parent: conversion and a
# round trip back to heap, ADD CONSTRAINT and NOT VALID / VALIDATE over clean and bad
# rows, each referential action, DEFERRABLE, a composite MATCH FULL key, a UNIQUE key
# that is not the primary key, a self-reference, a columnar child, key updates in a
# 3000-row parent, and TRUNCATE.
#
# Each arm runs twice with the same SQL: in schema fp_heap with every parent table heap,
# the control, and in schema fp_pgcolumnar with every parent table columnar (@AM@ in
# the SQL). The child tables are heap in both, except where an arm says otherwise. One
# psql runs the arm's statements in order and goes on past an error, as a script would.
# The arm's result is each statement's output line, or the SQLSTATE of its error, joined
# with '|'; a statement with no output adds nothing. Both runs must give the same
# result, which is heap's.
#
# Usage:  test/fk_columnar_parent.sh [PG_CONFIG]
# Written fresh for pgColumnar. The pytest twin is test/pytest/test_fk_columnar_parent.py,
# with the same check names.

set -uo pipefail
. "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
pgc_setup "${1:-/usr/local/pg17/bin/pg_config}"
crashes() { local n; n="$(pgc_pg "grep -c 'terminated by signal' '$PGC_LOGFILE'" 2>/dev/null | head -1)"; echo "${n:-0}"; }
CRASHES_BEFORE="$(crashes)"

psql_run "CREATE EXTENSION IF NOT EXISTS pgcolumnar;
DROP SCHEMA IF EXISTS fp_heap CASCADE; CREATE SCHEMA fp_heap;
DROP SCHEMA IF EXISTS fp_pgcolumnar CASCADE; CREATE SCHEMA fp_pgcolumnar;" >/dev/null 2>&1

# arm AM SQL -> the arm's result, run in schema fp_AM with @AM@ replaced by AM
arm() {
	local am="$1" out
	out="$(env PATH="$PGC_BINDIR:$PATH" psql -h 127.0.0.1 -p "$PGC_PORT" -U postgres -d "$PGC_DB" \
		-X -At -q -v VERBOSITY=sqlstate 2>&1 <<SQL
SET client_min_messages = warning;
SET search_path = fp_$am;
${2//@AM@/$am}
SQL
)"
	sed -E 's/^.*ERROR:  ([0-9A-Z]{5}).*$/\1/' <<<"$out" | paste -sd'|' -
}

# both NAME WANT SQL: the heap control and the columnar run must each give WANT
both() {
	local name="$1"
	check "heap control: $name" "$(arm heap "$3")" "$2"
	check "$name" "$(arm pgcolumnar "$3")" "$2"
}

# ---- conversion -----------------------------------------------------------------------
both "SET ACCESS METHOD to the access method on a heap table a foreign key refers to succeeds, and the key is still enforced" \
	"true|23503|23503|9:2" "
CREATE TABLE sa (id int PRIMARY KEY, v int) USING heap;
CREATE TABLE sa_c (pid int REFERENCES sa (id));
INSERT INTO sa SELECT g, 0 FROM generate_series(1, 10) g;
INSERT INTO sa_c VALUES (3);
ALTER TABLE sa SET ACCESS METHOD @AM@;
SELECT (a.amname = '@AM@')::text FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'sa'::regclass;
INSERT INTO sa_c VALUES (99);
DELETE FROM sa WHERE id = 3;
INSERT INTO sa_c VALUES (4);
DELETE FROM sa WHERE id = 10;
SELECT count(*) || ':' || (SELECT count(*) FROM sa_c) FROM sa;"
both "a referenced 3000-row table converted to heap and back keeps its rows, and the key is enforced after each conversion" \
	"heap|23503|true|3000|23503|23503|2999:2" "
CREATE TABLE rt (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO rt SELECT g, 0 FROM generate_series(1, 3000) g;
CREATE TABLE rt_c (pid int REFERENCES rt (id));
INSERT INTO rt_c VALUES (1500);
ALTER TABLE rt SET ACCESS METHOD heap;
SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'rt'::regclass;
INSERT INTO rt_c VALUES (99999);
ALTER TABLE rt SET ACCESS METHOD @AM@;
SELECT (a.amname = '@AM@')::text FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = 'rt'::regclass;
SELECT count(*)::text FROM rt;
INSERT INTO rt_c VALUES (1);
INSERT INTO rt_c VALUES (99999);
DELETE FROM rt WHERE id = 1500;
DELETE FROM rt WHERE id = 2;
SELECT count(*) || ':' || (SELECT count(*) FROM rt_c) FROM rt;"

# ---- ADD CONSTRAINT, NOT VALID and VALIDATE -------------------------------------------
both "ADD CONSTRAINT FOREIGN KEY over clean rows is added validated and then enforced" \
	"true|23503|23503" "
CREATE TABLE ac (id int PRIMARY KEY) USING @AM@;
INSERT INTO ac SELECT generate_series(1, 10);
CREATE TABLE ac_c (pid int);
INSERT INTO ac_c VALUES (1), (2);
ALTER TABLE ac_c ADD CONSTRAINT ac_f FOREIGN KEY (pid) REFERENCES ac (id);
SELECT convalidated::text FROM pg_constraint WHERE conrelid = 'ac_c'::regclass AND contype = 'f';
INSERT INTO ac_c VALUES (50);
DELETE FROM ac WHERE id = 1;"
both "ADD CONSTRAINT FOREIGN KEY over a row with no parent fails with 23503 and adds no constraint" \
	"23503|0" "
CREATE TABLE ab (id int PRIMARY KEY) USING @AM@;
INSERT INTO ab SELECT generate_series(1, 10);
CREATE TABLE ab_c (pid int);
INSERT INTO ab_c VALUES (1), (50);
ALTER TABLE ab_c ADD CONSTRAINT ab_f FOREIGN KEY (pid) REFERENCES ab (id);
SELECT count(*)::text FROM pg_constraint WHERE conrelid = 'ab_c'::regclass AND contype = 'f';"
both "NOT VALID over a row with no parent is added unvalidated, checks new rows, and VALIDATE CONSTRAINT then fails with 23503" \
	"false|23503|23503|false" "
CREATE TABLE nv (id int PRIMARY KEY) USING @AM@;
INSERT INTO nv SELECT generate_series(1, 10);
CREATE TABLE nv_c (pid int);
INSERT INTO nv_c VALUES (1), (50);
ALTER TABLE nv_c ADD CONSTRAINT nv_f FOREIGN KEY (pid) REFERENCES nv (id) NOT VALID;
SELECT convalidated::text FROM pg_constraint WHERE conrelid = 'nv_c'::regclass AND contype = 'f';
INSERT INTO nv_c VALUES (60);
ALTER TABLE nv_c VALIDATE CONSTRAINT nv_f;
SELECT convalidated::text FROM pg_constraint WHERE conrelid = 'nv_c'::regclass AND contype = 'f';"
both "NOT VALID, then VALIDATE CONSTRAINT once the row with no parent is gone, validates the key" \
	"false|true|23503" "
CREATE TABLE nw (id int PRIMARY KEY) USING @AM@;
INSERT INTO nw SELECT generate_series(1, 10);
CREATE TABLE nw_c (pid int);
INSERT INTO nw_c VALUES (1), (50);
ALTER TABLE nw_c ADD CONSTRAINT nw_f FOREIGN KEY (pid) REFERENCES nw (id) NOT VALID;
SELECT convalidated::text FROM pg_constraint WHERE conrelid = 'nw_c'::regclass AND contype = 'f';
DELETE FROM nw_c WHERE pid = 50;
ALTER TABLE nw_c VALIDATE CONSTRAINT nw_f;
SELECT convalidated::text FROM pg_constraint WHERE conrelid = 'nw_c'::regclass AND contype = 'f';
DELETE FROM nw WHERE id = 1;"

# ---- referential actions --------------------------------------------------------------
both "ON UPDATE CASCADE rewrites the child's key when the parent's key changes" \
	"{3,20}|{1,3,4,5,20}" "
CREATE TABLE uc (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO uc SELECT g, 0 FROM generate_series(1, 5) g;
CREATE TABLE uc_c (pid int REFERENCES uc (id) ON UPDATE CASCADE);
INSERT INTO uc_c VALUES (2), (3);
UPDATE uc SET id = 20 WHERE id = 2;
SELECT array_agg(pid ORDER BY pid)::text FROM uc_c;
SELECT array_agg(id ORDER BY id)::text FROM uc;"
both "ON DELETE SET NULL nulls the key of every child row of a deleted parent row" \
	"2,null,null|1,2,4,5" "
CREATE TABLE sn (id int PRIMARY KEY) USING @AM@;
INSERT INTO sn SELECT generate_series(1, 5);
CREATE TABLE sn_c (pid int REFERENCES sn (id) ON DELETE SET NULL);
INSERT INTO sn_c VALUES (2), (3), (3);
DELETE FROM sn WHERE id = 3;
SELECT string_agg(coalesce(pid::text, 'null'), ',' ORDER BY pid NULLS LAST) FROM sn_c;
SELECT string_agg(id::text, ',' ORDER BY id) FROM sn;"
both "ON DELETE SET DEFAULT sets the child's key to its default, and fails with 23503 once the default's parent row is deleted" \
	"1,5|23503|1,2,3,5" "
CREATE TABLE sd (id int PRIMARY KEY) USING @AM@;
INSERT INTO sd SELECT generate_series(1, 5);
CREATE TABLE sd_c (pid int DEFAULT 1 REFERENCES sd (id) ON DELETE SET DEFAULT);
INSERT INTO sd_c VALUES (4), (5);
DELETE FROM sd WHERE id = 4;
SELECT string_agg(pid::text, ',' ORDER BY pid) FROM sd_c;
DELETE FROM sd WHERE id = 1;
SELECT string_agg(id::text, ',' ORDER BY id) FROM sd;"
# PG 18 gave RESTRICT its own SQLSTATE, 23001; before 18 it is 23503, as NO ACTION.
RESTRICT=23503
[ "$PGC_MAJOR" -ge 18 ] && RESTRICT=23001
both "ON DELETE RESTRICT and ON UPDATE RESTRICT refuse a referenced parent row with heap's SQLSTATE (23001 from PG 18, 23503 before) and leave unreferenced rows free" \
	"$RESTRICT|$RESTRICT|1,2,3,5" "
CREATE TABLE rs (id int PRIMARY KEY) USING @AM@;
INSERT INTO rs SELECT generate_series(1, 5);
CREATE TABLE rs_c (pid int REFERENCES rs (id) ON DELETE RESTRICT ON UPDATE RESTRICT);
INSERT INTO rs_c VALUES (5);
DELETE FROM rs WHERE id = 5;
UPDATE rs SET id = 50 WHERE id = 5;
DELETE FROM rs WHERE id = 4;
SELECT string_agg(id::text, ',' ORDER BY id) FROM rs;"
both "a NO ACTION key update of a referenced parent row fails with 23503, and of an unreferenced row succeeds" \
	"23503|1,2,3,5,40" "
CREATE TABLE na (id int PRIMARY KEY) USING @AM@;
INSERT INTO na SELECT generate_series(1, 5);
CREATE TABLE na_c (pid int REFERENCES na (id));
INSERT INTO na_c VALUES (5);
UPDATE na SET id = 50 WHERE id = 5;
UPDATE na SET id = 40 WHERE id = 4;
SELECT string_agg(id::text, ',' ORDER BY id) FROM na;"

# ---- DEFERRABLE INITIALLY DEFERRED ----------------------------------------------------
both "DEFERRABLE INITIALLY DEFERRED accepts a child row inserted before its parent row in the same transaction" \
	"1" "
CREATE TABLE df (id int PRIMARY KEY) USING @AM@;
CREATE TABLE df_c (pid int REFERENCES df (id) DEFERRABLE INITIALLY DEFERRED);
BEGIN;
INSERT INTO df_c VALUES (7);
INSERT INTO df VALUES (7);
COMMIT;
SELECT count(*)::text FROM df_c;"
both "DEFERRABLE INITIALLY DEFERRED fails with 23503 at COMMIT for an orphan child row, and for a deleted referenced parent row" \
	"23503|0|23503|1" "
CREATE TABLE dg (id int PRIMARY KEY) USING @AM@;
INSERT INTO dg VALUES (7);
CREATE TABLE dg_c (pid int REFERENCES dg (id) DEFERRABLE INITIALLY DEFERRED);
INSERT INTO dg_c VALUES (7);
BEGIN;
INSERT INTO dg_c VALUES (8);
COMMIT;
SELECT count(*)::text FROM dg_c WHERE pid = 8;
BEGIN;
DELETE FROM dg WHERE id = 7;
COMMIT;
SELECT count(*)::text FROM dg;"

# ---- composite, UNIQUE and self-referencing keys --------------------------------------
both "a composite MATCH FULL key accepts a match and an all-NULL key, and fails with 23503 on a mismatch, a partial NULL and a referenced parent's DELETE" \
	"23503|23503|23503|2" "
CREATE TABLE mf (a int, b int, PRIMARY KEY (a, b)) USING @AM@;
INSERT INTO mf VALUES (1, 1), (1, 2);
CREATE TABLE mf_c (a int, b int, FOREIGN KEY (a, b) REFERENCES mf (a, b) MATCH FULL);
INSERT INTO mf_c VALUES (1, 2);
INSERT INTO mf_c VALUES (1, 3);
INSERT INTO mf_c VALUES (1, NULL);
INSERT INTO mf_c VALUES (NULL, NULL);
DELETE FROM mf WHERE b = 2;
DELETE FROM mf WHERE b = 1;
SELECT count(*)::text FROM mf_c;"
both "a key that refers to a UNIQUE column that is not the primary key is enforced on insert, delete and update" \
	"23503|23503|23503|1:10,2:21" "
CREATE TABLE uq (id int PRIMARY KEY, u int UNIQUE) USING @AM@;
INSERT INTO uq VALUES (1, 10), (2, 20), (3, 30);
CREATE TABLE uq_c (u int REFERENCES uq (u));
INSERT INTO uq_c VALUES (10);
INSERT INTO uq_c VALUES (99);
DELETE FROM uq WHERE u = 10;
UPDATE uq SET u = 11 WHERE u = 10;
UPDATE uq SET u = 21 WHERE u = 20;
DELETE FROM uq WHERE id = 3;
SELECT string_agg(id || ':' || u, ',' ORDER BY id) FROM uq;"
both "a self-referencing table accepts rows that refer to rows of the same statement or to themselves, and refuses an orphan and a referenced row's DELETE with 23503" \
	"23503|23503|1:-,2:1,4:4,5:6,6:-" "
CREATE TABLE sr (id int PRIMARY KEY, parent int REFERENCES sr (id)) USING @AM@;
INSERT INTO sr VALUES (1, NULL), (2, 1);
INSERT INTO sr VALUES (3, 9);
INSERT INTO sr VALUES (3, 2);
INSERT INTO sr VALUES (4, 4);
INSERT INTO sr VALUES (5, 6), (6, NULL);
DELETE FROM sr WHERE id = 1;
DELETE FROM sr WHERE id = 3;
SELECT string_agg(id || ':' || coalesce(parent::text, '-'), ',' ORDER BY id) FROM sr;"
both "a child table of the same access method with ON DELETE CASCADE loses the rows of a deleted parent row" \
	"23503|3|0" "
CREATE TABLE cc (id int PRIMARY KEY) USING @AM@;
INSERT INTO cc SELECT generate_series(1, 5);
CREATE TABLE cc_c (pid int REFERENCES cc (id) ON DELETE CASCADE) USING @AM@;
INSERT INTO cc_c VALUES (2), (2), (3);
INSERT INTO cc_c VALUES (9);
DELETE FROM cc WHERE id = 2;
SELECT string_agg(pid::text, ',' ORDER BY pid) FROM cc_c;
DELETE FROM cc WHERE id IN (3, 4);
SELECT count(*)::text FROM cc_c;"

# ---- key and non-key updates in a 3000-row parent -------------------------------------
both "a key update of a referenced row in a 3000-row parent fails with 23503 and leaves the row" \
	"23503|1500" "
CREATE TABLE bk (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO bk SELECT g, 0 FROM generate_series(1, 3000) g;
CREATE TABLE bk_c (pid int REFERENCES bk (id));
INSERT INTO bk_c VALUES (1500);
UPDATE bk SET id = 9000 WHERE id = 1500;
SELECT string_agg(id::text, ',') FROM bk WHERE id IN (1500, 9000);"
both "a non-key update of a referenced row in a 3000-row parent succeeds, and the row is still a parent" \
	"1|2" "
CREATE TABLE bn (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO bn SELECT g, 0 FROM generate_series(1, 3000) g;
CREATE TABLE bn_c (pid int REFERENCES bn (id));
INSERT INTO bn_c VALUES (1500);
UPDATE bn SET v = 1 WHERE id = 1500;
SELECT v::text FROM bn WHERE id = 1500;
INSERT INTO bn_c VALUES (1500);
SELECT count(*)::text FROM bn_c;"
both "a 1000-row bulk key update of unreferenced rows succeeds, and one that reaches a referenced row fails with 23503 and changes nothing" \
	"1000|23503|1000:3000" "
CREATE TABLE bb (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO bb SELECT g, 0 FROM generate_series(1, 3000) g;
CREATE TABLE bb_c (pid int REFERENCES bb (id));
INSERT INTO bb_c VALUES (1500);
UPDATE bb SET id = id + 10000 WHERE id <= 1000;
SELECT count(*)::text FROM bb WHERE id > 10000;
UPDATE bb SET id = id + 20000 WHERE id BETWEEN 1001 AND 2000;
SELECT count(*) FILTER (WHERE id BETWEEN 1001 AND 2000) || ':' || count(*) FROM bb;"
both "an insert, a child row and a key update of the new parent row in one transaction fail with 23503 at the update, and the transaction leaves nothing" \
	"23503|0:0" "
CREATE TABLE bt (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO bt SELECT g, 0 FROM generate_series(1, 3000) g;
CREATE TABLE bt_c (pid int REFERENCES bt (id));
BEGIN;
INSERT INTO bt VALUES (5000, 0);
INSERT INTO bt_c VALUES (5000);
UPDATE bt SET id = 5001 WHERE id = 5000;
COMMIT;
SELECT (SELECT count(*) FROM bt WHERE id IN (5000, 5001)) || ':' || (SELECT count(*) FROM bt_c);"

# ---- TRUNCATE ---------------------------------------------------------------------------
both "TRUNCATE of a referenced table without CASCADE fails with 0A000 and leaves its rows" \
	"0A000|5" "
CREATE TABLE tr (id int PRIMARY KEY) USING @AM@;
INSERT INTO tr SELECT generate_series(1, 5);
CREATE TABLE tr_c (pid int REFERENCES tr (id));
INSERT INTO tr_c VALUES (1);
TRUNCATE tr;
SELECT count(*)::text FROM tr;"
both "TRUNCATE ... CASCADE of a referenced table empties it and its child tables, and the key is still enforced" \
	"0:0:0|23503|1" "
CREATE TABLE tc (id int PRIMARY KEY) USING @AM@;
INSERT INTO tc SELECT generate_series(1, 5);
CREATE TABLE tc_c (pid int REFERENCES tc (id));
CREATE TABLE tc_d (pid int REFERENCES tc (id));
INSERT INTO tc_c VALUES (1);
INSERT INTO tc_d VALUES (2);
TRUNCATE tc CASCADE;
SELECT (SELECT count(*) FROM tc) || ':' || (SELECT count(*) FROM tc_c) || ':' || (SELECT count(*) FROM tc_d);
INSERT INTO tc_c VALUES (1);
INSERT INTO tc VALUES (1);
INSERT INTO tc_c VALUES (1);
SELECT count(*)::text FROM tc_c;"

# Every referenced table is of the run's access method, so the two runs differ in that
# alone: "<referenced tables>:<those of another access method>".
REFD="SELECT count(DISTINCT k.confrelid) || ':' || count(DISTINCT k.confrelid) FILTER (WHERE a.amname <> '%s')
	FROM pg_constraint k JOIN pg_class c ON c.oid = k.confrelid JOIN pg_am a ON a.oid = c.relam
	WHERE k.contype = 'f' AND c.relnamespace = 'fp_%s'::regnamespace"
check "premise: in the heap control every referenced table is heap" "$(q "$(printf "$REFD" heap heap)")" "22:0"
check "in the columnar run every referenced table is columnar" "$(q "$(printf "$REFD" pgcolumnar pgcolumnar)")" "22:0"

check "no backend was terminated by a signal" "$(( $(crashes) - CRASHES_BEFORE ))" "0"
psql_run "DROP SCHEMA fp_heap CASCADE; DROP SCHEMA fp_pgcolumnar CASCADE;" >/dev/null 2>&1
pgc_summary
