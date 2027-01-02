"""READ COMMITTED follows the update chain (#2425): acceptance arms. The pytest twin of
`test/rc_follow.sh`, every check by the shell's name.

At READ COMMITTED, heap's UPDATE, DELETE and SELECT ... FOR <mode> that waited for a
writer which then committed an UPDATE of the row follow the update chain to its last
version, recheck the WHERE against it (EvalPlanQual) and act on it. Every check here
expects HEAP'S value and runs a heap control on the same steps. #2425's first phase
follows a user's non-key UPDATE, and its phase B a key UPDATE too; the arms behind an
online rewrite stay red by design until its later phases. The guards (REPEATABLE
READ, SERIALIZABLE, a move to another partition, a WHERE the new version no longer
matches, ON CONFLICT DO UPDATE) must keep passing.

b opens a transaction and writes the row; c, when an arm has one, starts its own write
and waits for b; a's statement runs on a thread while the main thread reads whether a
has an ungranted lock ("waits") or finished first ("none"). b commits, c commits once
its statement finished, and the check reads a's outcome and the row. An outcome is the
SQLSTATE, ok:<command tag> for a write, or ok:<last row> / ok for a SELECT. An error's
message is printed on a "note:" line and not compared. Statements give up after 30 s
(57014). Fixture: 3000 rows in row groups of 1000. ON A PRIVATE DATABASE.
"""
import re
import threading
import time

import psycopg
import pytest

DB = "pgc_rc_follow"
ROW1 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 1"
ROW5000 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 5000"
PROW = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id IN (1, 9001)"
RWROW = ("SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM {t}_ct) = 2 "
         "THEN 'moved' ELSE 'stayed' END FROM {t} WHERE id = KEY")
LOCKS = "SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted"
U1 = "UPDATE {t} SET v = 1 WHERE id = 1"
AU = "UPDATE {t} SET v = v + 10 WHERE id = 1"
AD = "DELETE FROM {t} WHERE id = 1"
LK = "SELECT v FROM {t} WHERE id = 1"
RR = ["BEGIN ISOLATION LEVEL REPEATABLE READ", "SELECT count(*) FROM {t}"]
SR = ["BEGIN ISOLATION LEVEL SERIALIZABLE", "SELECT count(*) FROM {t}"]
MOVE = "UPDATE {t} SET id = 9001 WHERE id = 1"
AUG = "UPDATE {t} SET v = v + 10 WHERE id = 1 AND rf_gate()"
LKG = "SELECT v FROM {t} WHERE id = 1 AND rf_gate() FOR UPDATE"
FUNCS = """
CREATE OR REPLACE FUNCTION rf_isheap(t regclass) RETURNS boolean LANGUAGE sql AS
    $$ SELECT a.amname = 'heap' FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t $$;
CREATE OR REPLACE FUNCTION rf_rewrite(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t); RETURN 0; END IF;
    RETURN pgcolumnar.compact_rewrite(t, 0.0);
END $$;
CREATE OR REPLACE FUNCTION rf_recluster(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t); RETURN 0; END IF;
    RETURN pgcolumnar.recluster(t, 'v', 'id');
END $$;
CREATE OR REPLACE FUNCTION rf_merge(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF rf_isheap(t) THEN EXECUTE format('UPDATE %s SET v = v WHERE id >= 5000', t); RETURN 0; END IF;
    RETURN pgcolumnar.merge_small_groups(t);
END $$;
CREATE OR REPLACE FUNCTION rf_settle() RETURNS void LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    cut xid := pg_snapshot_xmax(pg_current_snapshot())::xid;
    stop timestamptz := clock_timestamp() + interval '20 seconds';
BEGIN
    LOOP
        PERFORM pg_stat_clear_snapshot();
        EXIT WHEN clock_timestamp() > stop OR NOT EXISTS (
            SELECT 1 FROM pg_stat_activity WHERE pid <> pg_backend_pid()
            AND (age(backend_xmin) > age(cut) OR age(backend_xid) > age(cut)));
        PERFORM pg_sleep(0.05);
    END LOOP;
END $$;
CREATE OR REPLACE FUNCTION rf_gate() RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(4242);
    RETURN true;
END $$;
CREATE OR REPLACE FUNCTION rf_pass() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION rf_bump(t regclass, i int) RETURNS int LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    EXECUTE format('UPDATE %s SET v = v + 100 WHERE id = %s', t, i);
    RETURN 7;
END $$;
CREATE OR REPLACE FUNCTION rf_bumped(t regclass, i int) RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    RETURN rf_bump(t, i) = 7;
END $$;
CREATE OR REPLACE FUNCTION rf_bumptrig() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF pg_trigger_depth() < 2 THEN
        EXECUTE format('UPDATE %s SET v = v + 100 WHERE id = %s', TG_RELID::regclass, NEW.id);
    END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION rf_pause() RETURNS int LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(4243);
    RETURN 0;
END $$;
CREATE OR REPLACE FUNCTION rf_try(sql text) RETURNS text LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    EXECUTE sql;
    RETURN 'free';
EXCEPTION WHEN OTHERS THEN
    RETURN SQLSTATE;
END $$;
CREATE OR REPLACE FUNCTION rf_hold(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF current_setting('rf.pause', true) = 'on' THEN
        PERFORM pg_advisory_lock_shared(4244);
        PERFORM pg_advisory_unlock_shared(4244);
    END IF;
    RETURN x;
END $$;
CREATE OR REPLACE FUNCTION rf_peek() RETURNS int LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_advisory_lock_shared(4245);
    PERFORM pg_advisory_unlock_shared(4245);
    RETURN 0;
END $$;"""

# (name, expected = heap's value, kind, b's SQL, a's SQL, options)
# options: pre (a, before b), post (a, after), row, c (waits for b, commits after it)
ARMS = [
    # 1. a waiter behind a committed UPDATE gets the new version
    ("READ COMMITTED UPDATE waiting for an UPDATE that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "", U1, AU, {}),
    ("READ COMMITTED DELETE waiting for an UPDATE that commits deletes the new version",
     "waits|ok:DELETE 1|0:-1", "", U1, AD, {}),
    ("READ COMMITTED FOR UPDATE waiting for an UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", U1, f"{LK} FOR UPDATE", {}),
    ("READ COMMITTED FOR NO KEY UPDATE waiting for an UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", U1, f"{LK} FOR NO KEY UPDATE", {}),
    ("READ COMMITTED FOR SHARE waiting for an UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", U1, f"{LK} FOR SHARE", {}),
    # FOR KEY SHARE does not wait for a non-key UPDATE, so b changes the key away and back
    ("READ COMMITTED FOR KEY SHARE waiting for a key UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", ["UPDATE {t} SET id = 9000, v = 1 WHERE id = 1", "UPDATE {t} SET id = 1 WHERE id = 9000"],
     f"{LK} FOR KEY SHARE", {}),
    ("READ COMMITTED UPDATE through a partitioned table waiting for an UPDATE within the partition that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "part", U1, AU, {}),
    ("READ COMMITTED UPDATE of a row in a one-row group waiting for an UPDATE that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "", "UPDATE {t} SET v = 1 WHERE id = 5000", "UPDATE {t} SET v = v + 10 WHERE id = 5000",
     {"pre": "INSERT INTO {t} VALUES (5000, 0)", "row": ROW5000}),
    # 2. a chain of two committed updates: the last version. a's snapshot predates b's
    # commit (rf_gate, see _scenario); c updates b's version and stays open, a waits for c.
    ("READ COMMITTED UPDATE behind a chain of two committed UPDATEs updates the last version",
     "waits|ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111", "", U1, AUG, {"c": "UPDATE {t} SET v = v + 100 WHERE id = 1"}),
    ("READ COMMITTED FOR UPDATE behind a chain of two committed UPDATEs returns the last version",
     "waits|ok:101|c:waits,ok:UPDATE 1|1:101", "", U1, LKG, {"c": "UPDATE {t} SET v = v + 100 WHERE id = 1"}),
    # 3. a chain that ends in a committed DELETE: no row, no error
    ("READ COMMITTED UPDATE behind an UPDATE and then a DELETE, both committed, updates nothing",
     "waits|ok:UPDATE 0|c:waits,ok:DELETE 1|0:-1", "", U1, AUG, {"c": AD}),
    ("READ COMMITTED FOR UPDATE behind an UPDATE and then a DELETE, both committed, returns nothing",
     "waits|ok|c:waits,ok:DELETE 1|0:-1", "", U1, LKG, {"c": AD}),
    ("READ COMMITTED UPDATE waiting for a transaction that updated the row and then deleted it updates nothing",
     "waits|ok:UPDATE 0|0:-1", "", [U1, AD], AU, {}),
    # 4. the new version no longer matches the WHERE: skipped
    ("READ COMMITTED UPDATE waiting for an UPDATE that commits skips the new version its WHERE no longer matches",
     "waits|ok:UPDATE 0|1:1", "", U1, "UPDATE {t} SET v = v + 10 WHERE id = 1 AND v = 0", {}),
    ("READ COMMITTED DELETE waiting for an UPDATE that commits skips the new version its WHERE no longer matches",
     "waits|ok:DELETE 0|1:1", "", U1, "DELETE FROM {t} WHERE id = 1 AND v = 0", {}),
    ("READ COMMITTED FOR UPDATE waiting for an UPDATE that commits skips the new version its WHERE no longer matches",
     "waits|ok|1:1", "", U1, "SELECT v FROM {t} WHERE id = 1 AND v = 0 FOR UPDATE", {}),
    # 5. a move to another partition: 40001, as on heap
    ("READ COMMITTED UPDATE waiting for an UPDATE that moved the row to another partition fails with 40001",
     "waits|40001|1:0", "part", MOVE, AU, {"row": PROW}),
    ("READ COMMITTED DELETE waiting for an UPDATE that moved the row to another partition fails with 40001",
     "waits|40001|1:0", "part", MOVE, AD, {"row": PROW}),
    ("READ COMMITTED FOR UPDATE waiting for an UPDATE that moved the row to another partition fails with 40001",
     "waits|40001|1:0", "part", MOVE, f"{LK} FOR UPDATE", {"row": PROW}),
    # 6. guards: REPEATABLE READ, SERIALIZABLE, and a waited-for DELETE
    ("REPEATABLE READ UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AU, {"pre": RR, "post": "ROLLBACK"}),
    ("REPEATABLE READ DELETE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AD, {"pre": RR, "post": "ROLLBACK"}),
    ("REPEATABLE READ FOR UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, f"{LK} FOR UPDATE", {"pre": RR, "post": "ROLLBACK"}),
    ("SERIALIZABLE UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AU, {"pre": SR, "post": "ROLLBACK"}),
    ("SERIALIZABLE DELETE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, AD, {"pre": SR, "post": "ROLLBACK"}),
    ("SERIALIZABLE FOR UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", U1, f"{LK} FOR UPDATE", {"pre": SR, "post": "ROLLBACK"}),
    ("REPEATABLE READ UPDATE waiting for a DELETE that commits fails with 40001",
     "waits|40001|0:-1", "", AD, AU, {"pre": RR, "post": "ROLLBACK"}),
    ("READ COMMITTED UPDATE waiting for a DELETE that commits updates nothing",
     "waits|ok:UPDATE 0|0:-1", "", AD, AU, {}),
    ("READ COMMITTED DELETE waiting for a DELETE that commits deletes nothing",
     "waits|ok:DELETE 0|0:-1", "", AD, AD, {}),
    ("READ COMMITTED FOR UPDATE waiting for a DELETE that commits returns nothing",
     "waits|ok|0:-1", "", AD, f"{LK} FOR UPDATE", {}),
]

# 7. a row an online rewrite moved (jdatcmd, #2425, 2026-12-09). b runs the rewrite and
# stays open, so a's statement takes its snapshot before the rewrite commits. {t}_ct
# holds the row's ctid before the rewrite and inside b after it; "moved" says the
# rewrite gave it a new ctid. Heap's control is a non-key UPDATE of the same rows.
# merge_small_groups takes only groups committed before every running snapshot, so its
# setup ends in rf_settle(): it waits for every older transaction and snapshot, such as
# an automatic ANALYZE's, to end (#2568).
RWPRE = ["DELETE FROM {t} WHERE id BETWEEN 2 AND 900", "CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 1"]
MGPRE = ["INSERT INTO {t} SELECT g, 0 FROM generate_series(5000, 5299) g",
         "INSERT INTO {t} SELECT g, 0 FROM generate_series(5300, 5599) g",
         "INSERT INTO {t} SELECT g, 0 FROM generate_series(5600, 5899) g",
         "VACUUM {t}", "CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 5000", "SELECT rf_settle()"]
for _fn, _verb, _key, _pre in (("rewrite", "compact_rewrite", 1, RWPRE), ("recluster", "recluster", 1, RWPRE),
                                ("merge", "merge_small_groups", 5000, MGPRE)):
    _bs = [f"SELECT rf_{_fn}('{{t}}') >= 0", f"INSERT INTO {{t}}_ct SELECT ctid FROM {{t}} WHERE id = {_key}"]
    _opt = {"pre": _pre, "row": RWROW.replace("KEY", str(_key))}
    ARMS += [
        (f"READ COMMITTED FOR UPDATE waiting for a {_verb} that moved the row returns the moved row once it commits",
         "waits|ok:0|1:0:moved", "", _bs, f"SELECT v FROM {{t}} WHERE id = {_key} FOR UPDATE", _opt),
        (f"READ COMMITTED UPDATE waiting for a {_verb} that moved the row updates the moved row once it commits",
         "waits|ok:UPDATE 1|1:10:moved", "", _bs, f"UPDATE {{t}} SET v = v + 10 WHERE id = {_key}", _opt),
        (f"READ COMMITTED DELETE waiting for a {_verb} that moved the row deletes the moved row once it commits",
         "waits|ok:DELETE 1|0:-1:moved", "", _bs, f"DELETE FROM {{t}} WHERE id = {_key}", _opt),
    ]

ARMS += [
    # 8. a BEFORE ROW trigger: EvalPlanQual through GetTupleForTrigger
    ("READ COMMITTED UPDATE of a table with a BEFORE ROW UPDATE trigger, waiting for an UPDATE that commits, updates the new version",
     "waits|ok:UPDATE 1|1:11", "trig", U1, AU, {}),
    ("READ COMMITTED DELETE from a table with a BEFORE ROW DELETE trigger, waiting for an UPDATE that commits, deletes the new version",
     "waits|ok:DELETE 1|0:-1", "trig", U1, AD, {}),
    # 9. ON CONFLICT DO UPDATE; SET reads the target's v, so old (0 + 10) and new (1 + 10) differ
    ("READ COMMITTED ON CONFLICT DO UPDATE waiting for an UPDATE of the conflicting row that commits updates the new version",
     "waits|ok:INSERT 0 1|1:11", "", U1, "INSERT INTO {t} AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v", {}),
]

# 12. behind a key UPDATE (#2425 phase B). heap sets t_ctid on every UPDATE, so a waiter
# follows a key UPDATE as it follows any other. b moves row 1's key to 0 and back (KU2),
# so a's WHERE id = 1 still matches the last version, or to 0 only (KU1). Key 0 is free
# and lies in the first partition, so on a partitioned table KU2 stays inside it.
KU1 = "UPDATE {t} SET id = 0, v = 1 WHERE id = 1"
KU2 = ["UPDATE {t} SET id = 0, v = 1 WHERE id = 1", "UPDATE {t} SET id = 1 WHERE id = 0"]
KROW = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id IN (0, 1)"
RTAGS = ("(SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND locktype = 'advisory' "
         "AND objsubid IN (114, 115))")
ARMS += [
    ("READ COMMITTED UPDATE waiting for a key UPDATE that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "", KU2, AU, {}),
    ("READ COMMITTED DELETE waiting for a key UPDATE that commits deletes the new version",
     "waits|ok:DELETE 1|0:-1", "", KU2, AD, {}),
    ("READ COMMITTED FOR UPDATE waiting for a key UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", KU2, f"{LK} FOR UPDATE", {}),
    ("READ COMMITTED FOR NO KEY UPDATE waiting for a key UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", KU2, f"{LK} FOR NO KEY UPDATE", {}),
    ("READ COMMITTED FOR SHARE waiting for a key UPDATE that commits returns the new version",
     "waits|ok:1|1:1", "", KU2, f"{LK} FOR SHARE", {}),
    ("READ COMMITTED UPDATE whose WHERE matches both keys, waiting for a key UPDATE that commits, updates the new version",
     "waits|ok:UPDATE 1|1:11", "", KU1, "UPDATE {t} SET v = v + 10 WHERE id IN (0, 1)", {"row": KROW}),
    ("READ COMMITTED UPDATE waiting for a key UPDATE that commits skips the new version whose key its WHERE no longer matches",
     "waits|ok:UPDATE 0|1:1", "", KU1, AU, {"row": KROW}),
    ("READ COMMITTED FOR KEY SHARE waiting for a key UPDATE that commits skips the new version whose key its WHERE no longer matches",
     "waits|ok|1:1", "", KU1, f"{LK} FOR KEY SHARE", {"row": KROW}),
    ("READ COMMITTED UPDATE through a partitioned table waiting for a key UPDATE within the partition that commits updates the new version",
     "waits|ok:UPDATE 1|1:11", "part", KU2, AU, {}),
    ("READ COMMITTED UPDATE of a table with a BEFORE ROW UPDATE trigger, waiting for a key UPDATE that commits, updates the new version",
     "waits|ok:UPDATE 1|1:11", "trig", KU2, AU, {}),
    # b's non-key UPDATE first: FOR KEY SHARE does not wait for it and follows its
    # pointer, then waits on b's key UPDATE of the new version, and follows on once b commits
    ("READ COMMITTED FOR KEY SHARE waiting for a transaction that updated the row's non-key column and then its key away and back returns the new version",
     "waits|ok:1|1:1", "", [U1, "UPDATE {t} SET id = 0 WHERE id = 1", "UPDATE {t} SET id = 1 WHERE id = 0"],
     f"{LK} FOR KEY SHARE", {}),
    # The same follow, in a transaction: once its lock returns, a holds the row tags and
    # gates (ROW_TAG 114, ROW_GATE 115) one FOR KEY SHARE of an unchanged row takes, read
    # in pre, so none on the version b's non-key UPDATE wrote and its key UPDATE replaced.
    # Heap holds nothing on the versions its chain walk fails on, and no advisory lock at all.
    ("READ COMMITTED FOR KEY SHARE that followed a non-key UPDATE and then waited for a key UPDATE that commits holds row tags on the new version only",
     "waits|ok:1:as one row|1:1", "", [U1, "UPDATE {t} SET id = 0 WHERE id = 1", "UPDATE {t} SET id = 1 WHERE id = 0"],
     [f"{LK} FOR KEY SHARE",
      f"SELECT v || ':' || CASE WHEN {RTAGS} = current_setting('rf.base')::bigint THEN 'as one row' "
      f"ELSE {RTAGS} || ' tags, ' || current_setting('rf.base') || ' for one row' END FROM {{t}} WHERE id = 1"],
     {"pre": ["BEGIN", f"{LK} FOR KEY SHARE", f"SELECT set_config('rf.base', {RTAGS}::text, false)", "COMMIT", "BEGIN"],
      "post": "COMMIT"}),
    # a chain: c's key UPDATE waits for b's and follows it; a waits for c and follows both
    ("READ COMMITTED UPDATE behind a chain of two committed key UPDATEs updates the last version",
     "waits|ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111", "", KU2, AUG,
     {"c": ["UPDATE {t} SET id = 2000000 WHERE id = 1", "UPDATE {t} SET id = 1, v = v + 100 WHERE id = 2000000"]}),
    # guards: REPEATABLE READ and SERIALIZABLE still fail, FOR KEY SHARE included, and a
    # FOR KEY SHARE at REPEATABLE READ beside a non-key UPDATE still gets the old version
    ("REPEATABLE READ UPDATE waiting for a key UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", KU2, AU, {"pre": RR, "post": "ROLLBACK"}),
    ("REPEATABLE READ FOR KEY SHARE waiting for a key UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", KU2, f"{LK} FOR KEY SHARE", {"pre": RR, "post": "ROLLBACK"}),
    ("SERIALIZABLE FOR KEY SHARE waiting for a key UPDATE that commits fails with 40001",
     "waits|40001|1:1", "", KU2, f"{LK} FOR KEY SHARE", {"pre": SR, "post": "ROLLBACK"}),
    ("REPEATABLE READ FOR KEY SHARE beside an open non-key UPDATE returns the old version",
     "none|ok:0|1:1", "", U1, f"{LK} FOR KEY SHARE", {"pre": RR, "post": "ROLLBACK"}),
]

# 14. the rewrite map (#2425 phase M). An online rewrite records where each row of a
# group it retires went, and the kind of mark of each row it did not move (G2), in
# row_forward, found by row number; a retirement keeps the group's rows there, and lazy
# VACUUM prunes them once no snapshot can need them. b writes and rewrites in one
# transaction and stays open; a waits for b and follows the chain once b commits. {t}_ct
# holds what each rewrite returned, so "rewrote" says the rewrite retired row 1's group;
# heap's control has no group and runs a non-key UPDATE of the same rows instead.
MPRE = ["DELETE FROM {t} WHERE id BETWEEN 2 AND 900", "CREATE TABLE {t}_ct (c bigint)"]
MROW = ("SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || (SELECT CASE WHEN rf_isheap('RWT') OR bool_and(c > 0) "
        "THEN 'rewrote' ELSE 'not rewritten' END FROM {t}_ct) FROM {t} WHERE id IN (1, 9001)")
RW2ROW = ("SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM {t}_ct) = 3 "
          "THEN 'moved twice' ELSE (SELECT count(DISTINCT c) FROM {t}_ct) || ' places' END FROM {t} WHERE id = 1")
RW2 = ["SELECT rf_rewrite('{t}') >= 0", "INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1",
       "DELETE FROM {t} WHERE id BETWEEN 901 AND 950", "SELECT rf_rewrite('{t}') >= 0",
       "INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1"]
RWBS = ["SELECT rf_rewrite('{t}') >= 0", "INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1"]
ARMS += [
    # G2: a row deleted and then compacted is gone, as on heap: no row, no error
    ("READ COMMITTED UPDATE waiting for a transaction that deleted the row and then compacted its group updates nothing",
     "waits|ok:UPDATE 0|0:-1:rewrote", "", [AD, "INSERT INTO {t}_ct SELECT rf_rewrite('{t}')"], AU,
     {"pre": MPRE, "row": MROW.replace("RWT", "{t}")}),
    ("READ COMMITTED FOR UPDATE waiting for a transaction that deleted the row and then compacted its group returns nothing",
     "waits|ok|0:-1:rewrote", "", [AD, "INSERT INTO {t}_ct SELECT rf_rewrite('{t}')"], f"{LK} FOR UPDATE",
     {"pre": MPRE, "row": MROW.replace("RWT", "{t}")}),
    # the map keeps a mark's kind: a row moved to another partition still gets heap's 40001
    ("READ COMMITTED UPDATE waiting for a transaction that moved the row to another partition and then compacted the old partition fails with 40001",
     "waits|40001|1:0:rewrote", "part", [MOVE, "INSERT INTO {t}_ct SELECT rf_rewrite('{t}_1')"], AU,
     {"pre": MPRE, "row": MROW.replace("RWT", "{t}_1")}),
    # chains through a retired group: a user's pointer out of it (M3), and into a rewrite's map
    ("READ COMMITTED UPDATE waiting for a transaction that updated the row, ran compact_rewrite and updated it again updates the last version",
     "waits|ok:UPDATE 1|1:111:rewrote", "",
     [U1, "INSERT INTO {t}_ct SELECT rf_rewrite('{t}')", "UPDATE {t} SET v = v + 100 WHERE id = 1"], AU,
     {"pre": MPRE, "row": MROW.replace("RWT", "{t}")}),
    ("READ COMMITTED UPDATE waiting for a transaction that updated the row, ran recluster and updated it again updates the last version",
     "waits|ok:UPDATE 1|1:111:rewrote", "",
     [U1, "INSERT INTO {t}_ct SELECT rf_recluster('{t}')", "UPDATE {t} SET v = v + 100 WHERE id = 1"], AU,
     {"pre": MPRE, "row": MROW.replace("RWT", "{t}")}),
    # a rewrite of a rewrite: two maps in a row
    ("READ COMMITTED FOR UPDATE waiting for a transaction whose two compact_rewrites moved the row twice returns the twice-moved row",
     "waits|ok:0|1:0:moved twice", "", RW2, f"{LK} FOR UPDATE", {"pre": RWPRE, "row": RW2ROW}),
    # guards: REPEATABLE READ still fails behind a rewrite, as heap fails behind an UPDATE
    ("REPEATABLE READ FOR UPDATE waiting for a compact_rewrite that moved the row fails with 40001",
     "waits|40001|1:0:moved", "", RWBS, f"{LK} FOR UPDATE",
     {"pre": RWPRE + RR, "post": "ROLLBACK", "row": RWROW.replace("KEY", "1")}),
    ("REPEATABLE READ UPDATE waiting for a compact_rewrite that moved the row fails with 40001",
     "waits|40001|1:0:moved", "", RWBS, AU,
     {"pre": RWPRE + RR, "post": "ROLLBACK", "row": RWROW.replace("KEY", "1")}),
    # a run of the map that starts mid-group: rows 901 and 950 are the first and the 50th
    # of the run after the deleted rows 2..900
    ("READ COMMITTED UPDATE waiting for a compact_rewrite that moved rows after a run of deleted rows updates both moved rows once it commits",
     "waits|ok:UPDATE 2|2:20:moved", "",
     ["SELECT rf_rewrite('{t}') >= 0", "INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 901"],
     "UPDATE {t} SET v = v + 10 WHERE id IN (901, 950)",
     {"pre": ["DELETE FROM {t} WHERE id BETWEEN 2 AND 900", "CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 901"],
      "row": ("SELECT count(*) || ':' || coalesce(sum(v), -1) || ':' || CASE WHEN (SELECT count(DISTINCT c) FROM {t}_ct) = 2 "
              "THEN 'moved' ELSE 'stayed' END FROM {t} WHERE id IN (901, 950)")}),
]

# G2, seen through the locks: a's FOR UPDATE of a row deleted and then compacted finds it
# gone and locks no other row, so another session's FOR UPDATE NOWAIT of row 901, whose
# copy follows row 1's place in the map, is free while a is still open. EvalPlanQual would
# hide a follow to the wrong row from a's own result.
G2LOCK = ("READ COMMITTED FOR UPDATE waiting for a transaction that deleted the row and then compacted its group "
          "locks no other row")

# M3: lazy VACUUM keeps a map while a snapshot that predates the rewrite is open. a's FOR
# UPDATE takes its snapshot and stops at the gate (rf_gate); b's rewrite commits and b
# runs VACUUM; then a goes on, reaches row 1 through its retired group and follows the map.
PRUNE_NAME = ("READ COMMITTED FOR UPDATE whose snapshot predates a committed compact_rewrite and a lazy VACUUM "
              "returns the moved row")
MAPROWS = ("SELECT count(*) FROM pgcolumnar.row_forward WHERE map_row_count IS NOT NULL "
           "AND storage_id = pgcolumnar.get_storage_id('{t}')")


# 10. a row this transaction's own later command changed (#2425 G1). One session: a
# volatile function in the statement, or a BEFORE ROW trigger, updates row 1 in a later
# command, then the statement writes row 1. Heap reports TM_SelfModified with cmax the
# later command, and the executor raises 27000. The last two are the other side of the
# same comparison (#2471 review, B2): nodeModifyTable.c compares tmfd.cmax with the
# statement's own command id, and equal means a row this command already changed, which
# the executor skips in silence. A join reaches row 1 twice, and its filter runs a nested
# command (rf_bumped updates row 3000) before each visit, so the command counter has moved
# on when the second visit finds the statement's own mark: cmax must still be the
# statement's command. One write of row 1, and row 3000 bumped twice (0 + 100 + 100).
# (name, expected, kind, a's SQL, the row read after)
SELFROW = ("SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || (SELECT v FROM {t} WHERE id = 3000) "
           "FROM {t} WHERE id = 1")
SELF_ARMS = [
    ("READ COMMITTED UPDATE of a row a function in its SET updated in a later command fails with 27000",
     "27000|1:0", "", "UPDATE {t} SET v = rf_bump('{t}', id) WHERE id = 1", ROW1),
    ("READ COMMITTED DELETE of a row a function in its WHERE updated in a later command fails with 27000",
     "27000|1:0", "", "DELETE FROM {t} WHERE id = 1 AND rf_bumped('{t}', id)", ROW1),
    ("READ COMMITTED UPDATE of a row its BEFORE ROW trigger updated in a later command fails with 27000",
     "27000|1:0", "bump", "UPDATE {t} SET v = 5 WHERE id = 1", ROW1),
    ("READ COMMITTED UPDATE that reaches its own command's change of a row again, after a nested command, skips it",
     "ok:UPDATE 1|1:1:200", "",
     "UPDATE {t} SET v = v + 1 FROM (VALUES (1), (2)) x(k) WHERE {t}.id = 1 AND rf_bumped('{t}', 3000)", SELFROW),
    ("READ COMMITTED DELETE that reaches its own command's deletion of a row again, after a nested command, skips it",
     "ok:DELETE 1|0:-1:200", "",
     "DELETE FROM {t} USING (VALUES (1), (2)) x(k) WHERE {t}.id = 1 AND rf_bumped('{t}', 3000)", SELFROW),
]

# 11. a writer that commits after the precheck (#2425 E4). On pgcolumnar the 'publish'
# hold pauses a after its precheck found row 1 live, before it publishes its mark; on
# heap rf_pause() in a's SET waits for g's advisory lock 4243, after a read row 1 and
# before heap_update. Then b writes row 1 and commits, and a acts on b's version.
RACE_WAIT = ("READ COMMITTED UPDATE that finds b's committed mark after its precheck, with a third writer waiting "
             "on it, updates b's version, and the third updates the last")
RACE_PUBLISH = ("READ COMMITTED UPDATE that finds b's open mark in the shared table after its precheck updates b's "
                "version once b commits")
HOLDA = ["SET pgcolumnar.row_lock_hold_ms = 3000", "SET pgcolumnar.row_lock_count_hold = 'publish'"]
UNHOLD = ["RESET pgcolumnar.row_lock_hold_ms", "RESET pgcolumnar.row_lock_count_hold"]
AUP = "UPDATE {t} SET v = v + 10 + rf_pause() WHERE id = 1"
PAUSED = ("SELECT count(*) FROM pg_stat_activity s WHERE s.pid = %s AND (s.wait_event_type = 'Extension' "
          "OR EXISTS (SELECT 1 FROM pg_locks l WHERE l.pid = s.pid AND l.locktype = 'advisory' AND NOT l.granted))")
ONXID = "SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'transactionid' AND NOT granted"


def _list(sql):
    return sql if isinstance(sql, list) else [sql]


def _one(dsn, sql):
    with psycopg.connect(dsn, autocommit=True) as conn:
        cur = conn.execute(sql)
        row = cur.fetchone() if cur.description else None
        return "" if row is None or row[0] is None else str(row[0])


def _read(dsn, sql):
    """_one, or empty when the read fails, as the shell's q()."""
    try:
        return _one(dsn, sql)
    except psycopg.Error:
        return ""


def _quiet(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error:
        pass


def _fresh(dsn, t, am, kind=""):
    """3000 rows; kind part (partitioned at 2000), trig, bump or nopk, as the shell's fresh()."""
    _quiet(dsn, f"DROP TABLE IF EXISTS {t}_ct")
    _quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    with psycopg.connect(dsn, autocommit=True) as conn:
        if kind == "part":
            conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)")
            conn.execute(f"CREATE TABLE {t}_1 PARTITION OF {t} FOR VALUES FROM (0) TO (2000) USING {am}")
            conn.execute(f"CREATE TABLE {t}_2 PARTITION OF {t} FOR VALUES FROM (2000) TO (20000) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}_1', stripe_row_limit => 1000)")
                conn.execute(f"SELECT pgcolumnar.set_options('{t}_2', stripe_row_limit => 1000)")
        else:
            pk = "" if kind == "nopk" else " PRIMARY KEY"
            conn.execute(f"CREATE TABLE {t} (id int{pk}, v int) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
        if kind == "trig":
            conn.execute(f"CREATE TRIGGER {t}_t BEFORE UPDATE OR DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION rf_pass()")
        if kind == "bump":
            conn.execute(f"CREATE TRIGGER {t}_t BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION rf_bumptrig()")


def _outcome(cur):
    """ok:<command tag> for a write, ok:<last row> or ok for a SELECT, as the shell's span()."""
    if cur.description:
        rows = cur.fetchall()
        if rows and rows[-1][0] is not None and str(rows[-1][0]) != "":
            return f"ok:{rows[-1][0]}"
        return "ok"
    return f"ok:{cur.statusmessage}"


def _err(exc):
    return exc.sqlstate or type(exc).__name__


def _note(who, exc):
    print(f"note: {who}: {_err(exc)} {exc.diag.message_primary}")


def _watch(watch, pid, th, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if not th.is_alive():
            return "none"
        if watch.execute(LOCKS, (pid,)).fetchone()[0] > 0:
            return "waits"
        time.sleep(0.05)
    return "timeout"


def _start(conn, stmts, got, key, who):
    def go():
        try:
            cur = None
            for st in stmts:
                cur = conn.execute(st)
            got[key] = _outcome(cur)
        except psycopg.Error as exc:
            _note(who, exc)
            got[key] = _err(exc)
    th = threading.Thread(target=go, daemon=True)
    th.start()
    return th


def _scenario(dsn, t, am, kind, bsql, asql, opt):
    """-> "<a's wait>|<a's outcome>[|c:<c's wait>,<c's outcome>]|<row after all>"

    With opt["c"], a chain, as the shell's scen(): g holds advisory lock 4242 and a's
    statement calls rf_gate(), so it takes its snapshot while b is open and stops before
    the row. c waits for b; b commits; c's statement finishes and c stays open; g lets
    a go; the wait is read with c open; then c commits. Without the gate, heap's a and c
    race for b's new version once b commits."""
    _fresh(dsn, t, am, kind)
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    c = psycopg.connect(dsn, autocommit=True)
    g = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    ta = tc = threading.Thread(target=lambda: None)
    fmt = lambda sql: [s.format(t=t) for s in _list(sql)]  # noqa: E731
    chain = bool(opt.get("c"))
    try:
        for conn in (a, b, c, g):
            conn.execute("SET statement_timeout = '30s'")
        for st in fmt(opt.get("pre", [])):
            try:
                a.execute(st)
            except psycopg.Error:
                pass
        if chain:
            g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4242)")
        extra = ""
        try:
            b.execute("BEGIN")
            for st in fmt(bsql):
                b.execute(st)
        except psycopg.Error as exc:
            extra = f",b failed: {_err(exc)}"
        got = {}
        cw = ""
        ta = _start(a, fmt(asql), got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        if chain:
            c.execute("BEGIN")
            tc = _start(c, fmt(opt["c"]), got, "c", f"{am} c")
            cw = _watch(watch, c.info.backend_pid, tc)
        try:
            b.execute("COMMIT")
        except psycopg.Error as exc:
            extra = extra or f",b failed: {_err(exc)}"
        if chain:
            tc.join(60)
            if tc.is_alive():
                cw += ",c never finished"
            if wait != "waits":
                wait += ",a was not held by the gate"
            g.execute("COMMIT")
            wait = _watch(watch, a.info.backend_pid, ta)
            if not tc.is_alive():
                c.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome{extra}|not read"
        out = got.get("a", "no outcome")
        for st in _list(opt.get("post", [])):
            try:
                a.execute(st)
            except psycopg.Error:
                pass
        if chain:
            extra += f"|c:{cw},{got.get('c', 'no outcome')}"
        return f"{wait}|{out}{extra}|{_read(dsn, opt.get('row', ROW1).format(t=t))}"
    finally:
        for conn, th in ((a, ta), (c, tc), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


def _self(dsn, t, am, kind, asql, row):
    """-> "<a's outcome>|<row>", one session."""
    _fresh(dsn, t, am, kind)
    with psycopg.connect(dsn, autocommit=True) as a:
        a.execute("SET statement_timeout = '30s'")
        try:
            out = _outcome(a.execute(asql.format(t=t)))
        except psycopg.Error as exc:
            _note(f"{am} a", exc)
            out = _err(exc)
    return f"{out}|{_read(dsn, row.format(t=t))}"


def _poll(watch, sql, pid, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if watch.execute(sql, (pid,)).fetchone()[0] > 0:
            return "yes"
        time.sleep(0.05)
    return "timeout"


def _race(dsn, t, am, publish):
    """racewait (publish False) -> "a:<paused>,<a waits on a transaction>,<a>|c:<c's wait>,<c>|<row 1>"
    racepublish (publish True) -> "a:<paused>,<a waits on a transaction>,<a>|<row 1>"

    racewait: b's UPDATE ends, so its mark is in the catalog: a publishes, then waits for
    b; c's UPDATE then waits too, on pgcolumnar for a, whose shared mark it sees; b
    commits; a withdraws its mark and follows to b's version; c, once a commits, reads
    row 1 again and follows to a's. racepublish: g holds FOR KEY SHARE on row 3000, so
    b's UPDATE tests row 1's tag and, on pgcolumnar, pauses at the 'test' hold with its
    mark still in the shared table; a's pause ends inside b's, so a's publish finds b's
    mark and waits for b. No primary key: with one, a's unique serialization holds the
    row's identity lock from before its publish, and b's UPDATE waits for a instead."""
    _fresh(dsn, t, am, "nopk")
    a, b, c, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(5))
    ta = tb = tc = threading.Thread(target=lambda: None)
    tc.start()
    try:
        for conn in (a, b, c, g):
            conn.execute("SET statement_timeout = '30s'")
        if publish:
            g.execute("BEGIN")
            g.execute(f"SELECT v FROM {t} WHERE id = 3000 FOR KEY SHARE")
        if am == "heap":
            if not publish:
                g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4243)")
        else:
            for st in HOLDA:
                a.execute(st)
        got = {}
        ta = _start(a, [AUP.format(t=t)], got, "a", f"{am} a")
        pa = _poll(watch, PAUSED, a.info.backend_pid, 10)
        if publish and am == "pgcolumnar":
            b.execute("SET pgcolumnar.row_lock_hold_ms = 6000")
            b.execute("SET pgcolumnar.row_lock_count_hold = 'test'")
        b.execute("BEGIN")
        tb = _start(b, [U1.format(t=t)], got, "b", f"{am} b")
        if am == "heap":
            tb.join(30)
            g.execute("COMMIT")
        elif publish:
            if _poll(watch, PAUSED, b.info.backend_pid, 10) != "yes":
                pa += ",b never paused"
        else:
            tb.join(30)
        xa = _poll(watch, ONXID, a.info.backend_pid, 15)
        cw = ""
        if not publish:
            tc = _start(c, [f"UPDATE {t} SET v = v + 100 WHERE id = 1"], got, "c", f"{am} c")
            cw = _watch(watch, c.info.backend_pid, tc)
        tb.join(30)
        b.execute("COMMIT")
        ta.join(60)
        tc.join(60)
        if ta.is_alive() or tc.is_alive():
            return f"a:{pa},{xa},never finished|not read"
        for st in UNHOLD:
            a.execute(st)
            b.execute(st)
        if publish and am == "pgcolumnar":
            g.execute("COMMIT")
        row = _read(dsn, ROW1.format(t=t))
        if publish:
            return f"a:{pa},{xa},{got.get('a', 'no outcome')}|{row}"
        return f"a:{pa},{xa},{got.get('a', 'no outcome')}|c:{cw},{got.get('c', 'no outcome')}|{row}"
    finally:
        for conn, th in ((a, ta), (b, tb), (c, tc), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


def _prune(dsn, t, am):
    """prunearm -> ("<a's wait>|<a's outcome>|<row>", "<map rows after b's VACUUM>,<after a VACUUM once a is done>"),
    the map rows read on pgcolumnar only ("-" on heap)."""
    _fresh(dsn, t, am)
    a, b, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = threading.Thread(target=lambda: None)
    k1 = k2 = "-"
    try:
        for conn in (a, b, g):
            conn.execute("SET statement_timeout = '30s'")
        for st in RWPRE:
            a.execute(st.format(t=t))
        g.execute("BEGIN")
        g.execute("SELECT pg_advisory_xact_lock(4242)")
        got = {}
        ta = _start(a, [f"SELECT v FROM {t} WHERE id = 1 AND rf_gate() FOR UPDATE"], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        b.execute(f"SELECT rf_rewrite('{t}') >= 0")
        b.execute(f"INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1")
        b.execute(f"VACUUM {t}")
        if am == "pgcolumnar":
            k1 = _read(dsn, MAPROWS.format(t=t))
        g.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome|not read", f"{k1},{k2}"
        if am == "pgcolumnar":
            b.execute(f"VACUUM {t}")
            k2 = _read(dsn, MAPROWS.format(t=t))
        return (f"{wait}|{got.get('a', 'no outcome')}|{_read(dsn, RWROW.replace('KEY', '1').format(t=t))}",
                f"{k1},{k2}")
    finally:
        for conn, th in ((a, ta), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


def _g2lock(dsn, t, am):
    """g2lock -> "<a's wait>|<a's outcome>|<another session's FOR UPDATE NOWAIT of row 901 while a is open>"."""
    _fresh(dsn, t, am)
    a, b, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(3))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b):
            conn.execute("SET statement_timeout = '30s'")
        for st in MPRE:
            a.execute(st.format(t=t))
        b.execute("BEGIN")
        b.execute(f"DELETE FROM {t} WHERE id = 1")
        b.execute(f"INSERT INTO {t}_ct SELECT rf_rewrite('{t}')")
        a.execute("BEGIN")
        got = {}
        ta = _start(a, [f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE"], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        b.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome|not read"
        tried = _read(dsn, f"SELECT rf_try('SELECT 1 FROM {t} WHERE id = 901 FOR UPDATE NOWAIT')")
        a.execute("COMMIT")
        return f"{wait}|{got.get('a', 'no outcome')}|{tried}"
    finally:
        for conn, th in ((a, ta), (b, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


# A map answers only for its own group's rows (map_row_count). Group 1 (rows 1..1000)
# loses row 2 and compact_rewrite retires it, which leaves a map for rows 1..1000. Group
# 2 (rows 1001..2000) is ten days old under a one-day retention. a's FOR UPDATE of row
# 1001 takes its snapshot and stops at the gate; expire then retires group 2 and writes
# no map. The map found for row 1001 by row number is group 1's, which ends at row 1000,
# so no fate is known: 40001. Read past its end (MAPRANGE), group 1's last run carries
# row 1001 on past the rows it moved: 54000, or a lock on some other row. Heap has no
# retention, so no control; a premise reads the maps and the groups expire dropped.
def _maprange(dsn, t):
    """maprange -> ("<a's wait>|<a's outcome>", "<maps, first_row:map_row_count>|<groups expire dropped>")."""
    _quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar")
        conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000, "
                     "ttl_column => 'ts', ttl_interval => '1 day')")
        conn.execute(f"INSERT INTO {t} SELECT g, 0, now() FROM generate_series(1, 1000) g")
        conn.execute(f"INSERT INTO {t} SELECT g, 0, now() - interval '10 days' FROM generate_series(1001, 2000) g")
        conn.execute(f"INSERT INTO {t} SELECT g, 0, now() FROM generate_series(2001, 3000) g")
        conn.execute(f"DELETE FROM {t} WHERE id = 2")
        conn.execute(f"SELECT pgcolumnar.compact_rewrite('{t}', 0.0)")
    a, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(3))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, g):
            conn.execute("SET statement_timeout = '30s'")
        g.execute("BEGIN")
        g.execute("SELECT pg_advisory_xact_lock(4242)")
        got = {}
        ta = _start(a, [f"SELECT v FROM {t} WHERE id = 1001 AND rf_gate() FOR UPDATE"], got, "a", "pgcolumnar a")
        wait = _watch(watch, a.info.backend_pid, ta)
        expired = _read(dsn, f"SELECT pgcolumnar.expire('{t}')")
        maps = _read(dsn, "SELECT coalesce(string_agg(first_row || ':' || map_row_count, ',' ORDER BY first_row), 'none') "
                          "FROM pgcolumnar.row_forward WHERE map_row_count IS NOT NULL "
                          f"AND storage_id = pgcolumnar.get_storage_id('{t}')")
        g.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome", f"{maps}|{expired}"
        return f"{wait}|{got.get('a', 'no outcome')}", f"{maps}|{expired}"
    finally:
        for conn, th in ((a, ta), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


def _kept(maps):
    k1, k2 = maps.split(",")
    first = "kept" if k1.isdigit() and int(k1) > 0 else f"pruned: {k1}"
    second = "pruned" if k2 == "0" else f"kept: {k2}"
    return f"{first},{second}"


# 12. a followed lock holds nothing on the dead version (#2471 review, B1). b's non-key
# UPDATE of row 1 commits while a's READ COMMITTED FOR UPDATE waits for it, so a's lock
# follows to the new version. Heap holds nothing on the version it passed, and neither may
# columnar: a gives back the row tag (class 114, objid the row number) and the group pin
# (class 116, objid the group number) it took on the dead version. With a still open:
# dead, a's locks on the dead version in pg_locks (heap: tuple locks on the old ctid;
# pgcolumnar: the row tag on its row number and the group pin on its group, classid the
# storage id's low 32 bits); nowait, a third session's FOR UPDATE NOWAIT of row 1; then
# the rewrite: on pgcolumnar compact_rewrite(t, 0.0), which takes a group's pin only if it
# is free and skips a busy group, and the dead version's group must be gone from the
# catalog; on heap VACUUM (VERBOSE), whose report must say it removed the dead version:
# "tuples: 1 removed", or, when a read already pruned it to a dead item, "1 dead item
# identifiers" ("had ... removed", or "have ..." when VACUUM bypassed the index scan). A
# row's item pointer encodes its row number as block * 291 + offset - 1.
FH_LOCKS = ("READ COMMITTED FOR UPDATE that followed an UPDATE to its new version holds no lock on the dead "
            "version, and holds the new one")
FH_RETIRE = ("READ COMMITTED FOR UPDATE that followed an UPDATE to its new version leaves the dead version for a "
             "rewrite to retire while it is still open")
OLDPOS = ("SELECT ((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint, "
          "(ctid::text::point)[0]::bigint, (ctid::text::point)[1]::bigint FROM {t} WHERE id = 1")
DEAD_COLUMNAR = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' "
                 "AND classid::bigint = %s %% 4294967296 "
                 "AND ((objsubid = 114 AND objid::bigint = %s) OR (objsubid = 116 AND objid::bigint = %s))")
DEAD_HEAP = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'tuple' "
             "AND relation = %s::regclass AND page = %s AND tuple = %s")


def _followheld(dsn, t, am):
    """-> ("<a's wait>|<a>|dead:<n>|nowait:<c>", "<rewrite>|<row 1>")"""
    _fresh(dsn, t, am)
    a, b, c, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b, c):
            conn.execute("SET statement_timeout = '30s'")
        orow, opage, otup = watch.execute(OLDPOS.format(t=t)).fetchone()
        sid = ogrp = None
        if am == "pgcolumnar":
            sid = watch.execute("SELECT pgcolumnar.get_storage_id(%s)", (t,)).fetchone()[0]
            got = watch.execute("SELECT group_number FROM pgcolumnar.row_group WHERE storage_id = %s "
                                "AND %s >= first_row_number AND %s < first_row_number + row_count",
                                (sid, orow, orow)).fetchone()
            ogrp = got[0] if got else None
        b.execute("BEGIN")
        b.execute(U1.format(t=t))
        a.execute("BEGIN")
        got = {}
        ta = _start(a, [f"{LK.format(t=t)} FOR UPDATE"], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        b.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|not read", "not read"
        if am == "pgcolumnar":
            dead = watch.execute(DEAD_COLUMNAR, (a.info.backend_pid, sid, orow,
                                                 -1 if ogrp is None else ogrp)).fetchone()[0]
        else:
            dead = watch.execute(DEAD_HEAP, (a.info.backend_pid, t, opage, otup)).fetchone()[0]
        try:
            c.execute(f"{LK.format(t=t)} FOR UPDATE NOWAIT")
            nowait = "ok"
        except psycopg.Error as exc:
            nowait = _err(exc)
        if am == "pgcolumnar":
            c.execute("SELECT pgcolumnar.compact_rewrite(%s, 0.0)", (t,))
            left = watch.execute("SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = %s "
                                 "AND group_number = %s", (sid, -1 if ogrp is None else ogrp)).fetchone()[0]
            ret = "no group" if ogrp is None else ("retired" if left == 0 else "kept")
        else:
            msgs = []
            c.add_notice_handler(lambda d: msgs.append(d.message_primary or ""))
            c.execute(f"VACUUM (VERBOSE) {t}")
            ret = "retired" if any(re.search(r"tuples: 1 removed|have 1 dead item identifiers|"
                                             r"had 1 dead item identifiers removed", m) for m in msgs) else "kept"
        a.execute("COMMIT")
        locks = f"{wait}|{got.get('a', 'no outcome')}|dead:{dead}|nowait:{nowait}"
        return locks, f"{ret}|{_read(dsn, ROW1.format(t=t))}"
    finally:
        for conn, th in ((a, ta), (b, None), (c, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()



# 13. a lock that followed a key UPDATE holds nothing on the dead versions (#2515,
# jdatcmd: give the pins back, as B1 asks of phase 1). The same reads as section 12,
# behind b's key UPDATE away and back (KU2), so the chain has two dead versions, the old
# row and the version with id 0, each in its own row group. "dead" counts a's locks on
# every version but the live one: on pgcolumnar a's row tags (114) on any row but the new
# version's and its group pins (116) on any group but the new version's group; on heap
# a's tuple locks on any ctid but the new one. The rewrite must retire the old row's
# group, as in section 12. The groups b's UPDATEs wrote hold one row each, so the dead
# versions there leave a group fully deleted: compact_rewrite leaves such a group to
# pgcolumnar.compact, which takes no pin, so there only "dead" can see a pin a kept. Two
# shapes: FOR UPDATE waits for b's key UPDATE and follows its pointer
# (PgColumnarTupleLockLive); FOR KEY SHARE skips b's non-key UPDATE, follows its pointer,
# waits for b's key UPDATE of that version, and is handed back to follow on
# (pgcolumnar_follow_forward, #2425 B): a hand-back must give back the group pins the
# follow took, not only the tags.
FK_LOCKS = ("READ COMMITTED FOR UPDATE that followed a key UPDATE to its new version holds no lock on the dead "
            "versions, and holds the new one")
FK_RETIRE = ("READ COMMITTED FOR UPDATE that followed a key UPDATE to its new version leaves the dead versions for a "
             "rewrite to retire while it is still open")
FKH_LOCKS = ("READ COMMITTED FOR KEY SHARE that followed a non-key UPDATE and then a key UPDATE to the new version "
             "holds no lock on the dead versions, and holds the new one")
FKH_RETIRE = ("READ COMMITTED FOR KEY SHARE that followed a non-key UPDATE and then a key UPDATE to the new version "
              "leaves the dead versions for a rewrite to retire while it is still open")
FKH2_LOCKS = ("READ COMMITTED FOR KEY SHARE that followed two non-key UPDATEs and then a key UPDATE to the new "
              "version holds no lock on the dead versions, and holds the new one")
FKH2_RETIRE = ("READ COMMITTED FOR KEY SHARE that followed two non-key UPDATEs and then a key UPDATE to the new "
               "version leaves the dead versions for a rewrite to retire while it is still open")
# handback2: the hand-back passes two versions, so it holds two pins to give back; a
# give-back of only the first leaves one (#2515 review, B1, HBPINONE).
FK_ARMS = [
    (FK_LOCKS, FK_RETIRE, KU2, "UPDATE"),
    (FKH_LOCKS, FKH_RETIRE, [U1, "UPDATE {t} SET id = 0 WHERE id = 1", "UPDATE {t} SET id = 1 WHERE id = 0"], "KEY SHARE"),
    (FKH2_LOCKS, FKH2_RETIRE,
     [U1, U1, "UPDATE {t} SET id = 0 WHERE id = 1", "UPDATE {t} SET id = 1 WHERE id = 0"], "KEY SHARE"),
]
GROUP_OF = ("SELECT group_number FROM pgcolumnar.row_group WHERE storage_id = %s "
            "AND %s >= first_row_number AND %s < first_row_number + row_count")
DEAD_COLUMNAR_ALL = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' "
                     "AND classid::bigint = %s %% 4294967296 "
                     "AND ((objsubid = 114 AND objid::bigint <> %s) OR (objsubid = 116 AND objid::bigint <> %s))")
DEAD_HEAP_ALL = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'tuple' "
                 "AND relation = %s::regclass AND NOT (page = %s AND tuple = %s)")


def _followkey(dsn, t, am, bsql, mode):
    """-> ("<a's wait>|<a>|dead:<n>|nowait:<c>", "<rewrite>|<row 1>")"""
    _fresh(dsn, t, am)
    a, b, c, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b, c):
            conn.execute("SET statement_timeout = '30s'")
        orow = watch.execute(OLDPOS.format(t=t)).fetchone()[0]
        sid = ogrp = None
        if am == "pgcolumnar":
            sid = watch.execute("SELECT pgcolumnar.get_storage_id(%s)", (t,)).fetchone()[0]
            grp = watch.execute(GROUP_OF, (sid, orow, orow)).fetchone()
            ogrp = grp[0] if grp else None
        b.execute("BEGIN")
        for st in _list(bsql):
            b.execute(st.format(t=t))
        a.execute("BEGIN")
        got = {}
        ta = _start(a, [f"{LK.format(t=t)} FOR {mode}"], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        b.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|not read", "not read"
        nrow, npage, ntup = watch.execute(OLDPOS.format(t=t)).fetchone()
        ngrp = None
        if am == "pgcolumnar":
            grp = watch.execute(GROUP_OF, (sid, nrow, nrow)).fetchone()
            ngrp = grp[0] if grp else None
            dead = watch.execute(DEAD_COLUMNAR_ALL, (a.info.backend_pid, sid, nrow,
                                                     -1 if ngrp is None else ngrp)).fetchone()[0]
        else:
            dead = watch.execute(DEAD_HEAP_ALL, (a.info.backend_pid, t, npage, ntup)).fetchone()[0]
        try:
            c.execute(f"{LK.format(t=t)} FOR UPDATE NOWAIT")
            nowait = "ok"
        except psycopg.Error as exc:
            nowait = _err(exc)
        if am == "pgcolumnar":
            c.execute("SELECT pgcolumnar.compact_rewrite(%s, 0.0)", (t,))
            left = watch.execute("SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = %s "
                                 "AND group_number = %s", (sid, -1 if ogrp is None else ogrp)).fetchone()[0]
            ret = "no group" if ogrp is None or ogrp == ngrp else ("retired" if left == 0 else "kept")
        else:
            msgs = []
            c.add_notice_handler(lambda d: msgs.append(d.message_primary or ""))
            c.execute(f"VACUUM (VERBOSE) {t}")
            ret = "retired" if any(re.search(r"tuples: [1-9][0-9]* removed|have [1-9][0-9]* dead item identifiers|"
                                             r"had [1-9][0-9]* dead item identifiers removed", m) for m in msgs) else "kept"
        a.execute("COMMIT")
        locks = f"{wait}|{got.get('a', 'no outcome')}|dead:{dead}|nowait:{nowait}"
        return locks, f"{ret}|{_read(dsn, ROW1.format(t=t))}"
    finally:
        for conn, th in ((a, ta), (b, None), (c, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()

# 15. a writer inside a rewrite's pin window (#2425 E2, #2471 review). compact_rewrite
# takes its groups' pins (class 116) in pin_rewrite_groups, holding the storage-row lock
# and every group lock, and keeps all of them to commit. It retires the old group only
# after it has written the moved rows and their index entries. A writer that reaches row
# 1 in between meets no mark and no deleted catalog row: its flushed-mark check (E1)
# reads the row dirty and finds no xmax, so only its pass through the group's pin (E2, in
# pgcolumnar_write_live) waits for the rewrite. Without the pass it marks the row, then
# waits for the storage-row or group lock the rewrite holds, and its flush finds the
# group retired: 40001, where heap follows the moved row. b's rewrite stops in that
# window: the table has an index on rf_hold(v), which, with rf.pause set in b only, waits
# for g's advisory lock 4244, so b stops in its index entry for the first row it moves.
# Heap's control is the non-key UPDATE of the same rows, which may stop in the same index
# or finish; either way a waits for b. paused: on pgcolumnar, b waits for lock 4244 and
# holds row 1's group pin in AccessExclusive, and has not yet retired the group: its
# row_group row has no xmax of b's (a premise). class: on pgcolumnar, the lock
# a waits for; 116 is the group pin.
PW_U = ("READ COMMITTED UPDATE of a row whose group an open compact_rewrite has pinned but not yet retired "
        "updates the moved row once it commits")
PW_D = ("READ COMMITTED DELETE of a row whose group an open compact_rewrite has pinned but not yet retired "
        "deletes the moved row once it commits")
PW_PREMISE = ("premise (pin window): compact_rewrite, stopped in its index entry for the first row it moves, "
              "holds row 1's group pin, and its row_group row is not yet deleted")
PW_CLASS = ("a READ COMMITTED UPDATE and a DELETE of a row whose group an open compact_rewrite has pinned but not "
            "yet retired wait for the group's pin")
PW_ARMS = [(PW_U, "UPDATE {t} SET v = v + 10 WHERE id = 1", "waits|ok:UPDATE 1|1:10:moved"),
           (PW_D, "DELETE FROM {t} WHERE id = 1", "waits|ok:DELETE 1|0:-1:moved")]
PWPRE = RWPRE + ["CREATE INDEX {t}_h ON {t} (rf_hold(v))"]
B_STOPPED = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' AND NOT granted "
             "AND objid = 4244 AND objsubid = 1")
B_PINNED = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' AND granted "
            "AND objsubid = 116 AND mode = 'AccessExclusiveLock' "
            "AND classid::bigint = %s %% 4294967296 AND objid::bigint = %s")
B_UNRETIRED = ("SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = %s AND group_number = %s "
               "AND xmax <> (SELECT backend_xid FROM pg_stat_activity WHERE pid = %s)")
A_CLASS = ("SELECT coalesce(string_agg(CASE WHEN locktype = 'advisory' THEN objsubid::text ELSE locktype END, ','), "
           "'none') FROM pg_locks WHERE pid = %s AND NOT granted")


def _pinwin(dsn, t, am, asql):
    """pinwin -> ("<a's wait>|<a's outcome>|<row 1>", "<paused>", "<class>"), the last two "-" on heap."""
    _fresh(dsn, t, am)
    a, b, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = tb = threading.Thread(target=lambda: None)
    paused = cls = "-"
    try:
        for conn in (a, b, g):
            conn.execute("SET statement_timeout = '30s'")
        for st in PWPRE:
            a.execute(st.format(t=t))
        sid = grp = None
        if am == "pgcolumnar":
            sid = watch.execute("SELECT pgcolumnar.get_storage_id(%s)", (t,)).fetchone()[0]
            orow = watch.execute(OLDPOS.format(t=t)).fetchone()[0]
            got = watch.execute(GROUP_OF, (sid, orow, orow)).fetchone()
            grp = got[0] if got else -1
        g.execute("BEGIN")
        g.execute("SELECT pg_advisory_xact_lock(4244)")
        b.execute("SET rf.pause = 'on'")
        b.execute("BEGIN")
        got = {}
        tb = _start(b, [f"SELECT rf_rewrite('{t}') >= 0", f"INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1"],
                    got, "b", f"{am} b")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and tb.is_alive():
            if watch.execute(B_STOPPED, (b.info.backend_pid,)).fetchone()[0] > 0:
                break
            time.sleep(0.05)
        if am == "pgcolumnar":
            stopped = watch.execute(B_STOPPED, (b.info.backend_pid,)).fetchone()[0] > 0
            pinned = watch.execute(B_PINNED, (b.info.backend_pid, sid, grp)).fetchone()[0] > 0
            unretired = watch.execute(B_UNRETIRED, (sid, grp, b.info.backend_pid)).fetchone()[0] > 0
            paused = "yes" if stopped and pinned and unretired else "no"
        ta = _start(a, [asql.format(t=t)], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        if am == "pgcolumnar":
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                cls = watch.execute(A_CLASS, (a.info.backend_pid,)).fetchone()[0]
                if cls == "116":
                    break
                time.sleep(0.05)
        g.execute("COMMIT")
        tb.join(60)
        if tb.is_alive():
            wait += ",b never finished"
        else:
            b.execute("COMMIT")
            b.execute("RESET rf.pause")
            if not str(got.get("b", "")).startswith("ok"):
                wait += f",b failed: {got.get('b', 'no outcome')}"
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome|not read", paused, cls
        return (f"{wait}|{got.get('a', 'no outcome')}|{_read(dsn, RWROW.replace('KEY', '1').format(t=t))}",
                paused, cls)
    finally:
        for conn, th in ((a, ta), (b, tb), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


# Section 16: the same pin window behind a warm liveness memo (#2471 review, B2), as the
# shell's pinwarm(). pgcolumnar_write_live keeps the merged marks of the last group it
# read while the xact completion count stands, and answers from them without the pin
# pass (E2); an open rewrite's pins do not move that count. a's first statement waits
# for c's DELETE of row 1 and, once c commits, deletes nothing, having read row 1's
# group; b's rewrite then takes the group's pin and stops in its index entry (rf_hold),
# and a's second statement, in the same transaction, writes row 950 of the same group.
# g lets b go, b commits, and a acts on the moved row. Heap's b, the non-key UPDATE,
# does not stop, so it holds row 950 when a reaches it. first: a's first statement;
# paused: as section 15's, for row 950's group; same: a's two statements ran in one
# transaction (xact_start), and on pgcolumnar rows 1 and 950 share a group (premises);
# class: the lock a's second statement waits for.
PWW_U = ("READ COMMITTED UPDATE, in a transaction whose earlier statement read the row's group, of a row whose "
         "group an open compact_rewrite has pinned but not yet retired updates the moved row once it commits")
PWW_D = ("READ COMMITTED DELETE, in a transaction whose earlier statement read the row's group, of a row whose "
         "group an open compact_rewrite has pinned but not yet retired deletes the moved row once it commits")
PWW_PREMISE = ("premise (warm pin window): the transaction's first statement waited for a committed DELETE of row 1 "
               "of the group and changed nothing, both statements ran in one transaction on one group, and "
               "compact_rewrite, stopped in its index entry, holds the group's pin")
PWW_CLASS = ("a READ COMMITTED UPDATE and a DELETE, in a transaction whose earlier statement read the row's group, "
             "of a row whose group an open compact_rewrite has pinned wait for the group's pin and hold no "
             "identity bucket meanwhile")
PWW_ARMS = [(PWW_U, "UPDATE {t} SET v = v + 10 WHERE id = 1", "UPDATE {t} SET v = v + 10 WHERE id = 950",
             "waits|ok:UPDATE 0", "waits|ok:UPDATE 1|1:10:moved"),
            (PWW_D, "DELETE FROM {t} WHERE id = 1", "DELETE FROM {t} WHERE id = 950",
             "waits|ok:DELETE 0", "waits|ok:DELETE 1|0:-1:moved")]
PWWPRE = ["DELETE FROM {t} WHERE id BETWEEN 2 AND 900", "CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 950",
          "CREATE INDEX {t}_h ON {t} (rf_hold(v))"]
POS_OF = ("SELECT ((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint FROM {t} WHERE id = %s")
XACT_START = "SELECT xact_start::text FROM pg_stat_activity WHERE pid = %s"


def _pinwarm(dsn, t, am, s1, s2):
    """pinwarm -> ("<first>", "<a's wait>|<a's outcome>|<row 950>", "<paused>", "<class>", "<same>")."""
    _fresh(dsn, t, am)
    a, b, c, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(5))
    ta = tb = threading.Thread(target=lambda: None)
    paused = cls = "-"
    try:
        for conn in (a, b, c, g):
            conn.execute("SET statement_timeout = '30s'")
        for st in PWWPRE:
            a.execute(st.format(t=t))
        sid = grp = g1 = None
        if am == "pgcolumnar":
            sid = watch.execute("SELECT pgcolumnar.get_storage_id(%s)", (t,)).fetchone()[0]
            for key in (950, 1):
                pos = watch.execute(POS_OF.format(t=t), (key,)).fetchone()[0]
                got = watch.execute(GROUP_OF, (sid, pos, pos)).fetchone()
                if key == 950:
                    grp = got[0] if got else -1
                else:
                    g1 = got[0] if got else -2
        c.execute("BEGIN")
        c.execute(f"DELETE FROM {t} WHERE id = 1")
        a.execute("BEGIN")
        got = {}
        ta = _start(a, [s1.format(t=t)], got, "a1", f"{am} a")
        w1 = _watch(watch, a.info.backend_pid, ta)
        x1 = watch.execute(XACT_START, (a.info.backend_pid,)).fetchone()[0]
        c.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{w1},a never finished|no outcome", "not run", paused, cls, "no"
        first = f"{w1}|{got.get('a1', 'no outcome')}"
        g.execute("BEGIN")
        g.execute("SELECT pg_advisory_xact_lock(4244)")
        if am == "pgcolumnar":
            b.execute("SET rf.pause = 'on'")
        b.execute("BEGIN")
        tb = _start(b, [f"SELECT rf_rewrite('{t}') >= 0", f"INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 950"],
                    got, "b", f"{am} b")
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and tb.is_alive():
            if watch.execute(B_STOPPED, (b.info.backend_pid,)).fetchone()[0] > 0:
                break
            time.sleep(0.05)
        if am == "pgcolumnar":
            stopped = watch.execute(B_STOPPED, (b.info.backend_pid,)).fetchone()[0] > 0
            pinned = watch.execute(B_PINNED, (b.info.backend_pid, sid, grp)).fetchone()[0] > 0
            unretired = watch.execute(B_UNRETIRED, (sid, grp, b.info.backend_pid)).fetchone()[0] > 0
            paused = "yes" if stopped and pinned and unretired else "no"
        ta = _start(a, [s2.format(t=t)], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        x2 = watch.execute(XACT_START, (a.info.backend_pid,)).fetchone()[0]
        if am == "pgcolumnar":
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                cls = watch.execute(A_CLASS, (a.info.backend_pid,)).fetchone()[0]
                if cls == "116":
                    cls += f"/{watch.execute(HELD, (a.info.backend_pid,)).fetchone()[0]}"
                    break
                time.sleep(0.05)
        g.execute("COMMIT")
        tb.join(60)
        if tb.is_alive():
            wait += ",b never finished"
        else:
            b.execute("COMMIT")
            b.execute("RESET rf.pause")
            if not str(got.get("b", "")).startswith("ok"):
                wait += f",b failed: {got.get('b', 'no outcome')}"
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return first, f"{wait},a never finished|no outcome|not read", paused, cls, "no"
        try:
            a.execute("COMMIT")
        except psycopg.Error as exc:
            _note(f"{am} a commit", exc)
        same = "yes" if x1 is not None and x1 == x2 and (am == "heap" or (grp is not None and grp == g1)) else "no"
        return (first, f"{wait}|{got.get('a', 'no outcome')}|{_read(dsn, RWROW.replace('KEY', '950').format(t=t))}",
                paused, cls, same)
    finally:
        for conn, th in ((a, ta), (b, tb), (c, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


# 17. a writer inside its unique serialization (#2471 review B1), as the shell's serwin
# and serrw. With a unique index an UPDATE, and a DELETE that moves a row to another
# partition, take the old row's identity bucket (class 104, PgColumnarSerializeRowNow)
# after the precheck and before the publish; pgcolumnar.row_lock_hold_ms pauses the
# writer there. serwin: b pauses there, a passes its precheck and waits on b's bucket,
# b commits, and a must follow to b's version. serrw: a pauses before its pin of the
# group while b's compact_rewrite moves the row and commits, and a must follow the map. held: a's
# identity buckets once its statement ends, its transaction open.
SW_U = "READ COMMITTED UPDATE waiting in its unique serialization for an UPDATE that commits updates the new version"
SW_M = ("READ COMMITTED UPDATE that moves the row to another partition, waiting in its unique serialization for an "
        "UPDATE that commits, moves the new version")
SW_PREMISE = ("premise (unique window): a waits for b's identity bucket (class 104) while b pauses in its unique "
              "serialization, before its publish")
SW_HELD = ("a READ COMMITTED UPDATE and a partition move that followed out of their unique serialization hold no "
           "identity bucket, neither the dead version's nor the new one's (#2760)")
SWROW = "SELECT count(*) || ':' || coalesce(min(v), -1) || ':' || coalesce(min(id), -1) FROM {t} WHERE id IN (1, 4001)"
SW_ARMS = [(SW_U, "", AU, ROW1, "waits|ok:UPDATE 1|1:11"),
           (SW_M, "part", "UPDATE {t} SET id = id + 4000 WHERE id = 1", SWROW, "waits|ok:UPDATE 1|1:1:4001")]
HELD = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' AND objsubid = 104 AND granted")
SR_U = ("READ COMMITTED UPDATE of a table with a primary key, paused after its check of the row and before it pins "
        "the row's group while a compact_rewrite moves the row and commits, updates the moved row")


def _serwin(dsn, t, am, kind, asql, row):
    """serwin -> ("<a's wait>|<a's outcome>|<row>", "<class>", "<held>"), the last two "-" on heap."""
    _fresh(dsn, t, am, kind)
    a, b, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(3))
    ta = tb = threading.Thread(target=lambda: None)
    cls = held = "-"
    try:
        for conn in (a, b):
            conn.execute("SET statement_timeout = '30s'")
        extra = ""
        got = {}
        if am == "pgcolumnar":
            b.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
        b.execute("BEGIN")
        tb = _start(b, [U1.format(t=t)], got, "b", f"{am} b")
        if am == "pgcolumnar":
            if _poll(watch, PAUSED, b.info.backend_pid, 10) != "yes":
                extra = ",b never paused"
        else:
            tb.join(30)
        a.execute("BEGIN")
        ta = _start(a, [asql.format(t=t)], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta) + extra
        if am == "pgcolumnar":
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                cls = watch.execute(A_CLASS, (a.info.backend_pid,)).fetchone()[0]
                if cls == "104":
                    break
                time.sleep(0.05)
        tb.join(30)
        if tb.is_alive():
            wait += ",b never finished"
        else:
            b.execute("COMMIT")
            b.execute("RESET pgcolumnar.row_lock_hold_ms")
            if not str(got.get("b", "")).startswith("ok"):
                wait += f",b failed: {got.get('b', 'no outcome')}"
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome|not read", cls, held
        if am == "pgcolumnar":
            held = str(watch.execute(HELD, (a.info.backend_pid,)).fetchone()[0])
        try:
            a.execute("COMMIT")
        except psycopg.Error:
            pass
        return f"{wait}|{got.get('a', 'no outcome')}|{_read(dsn, row.format(t=t))}", cls, held
    finally:
        for conn, th in ((a, ta), (b, tb), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


def _serrw(dsn, t, am):
    """serrw -> "a:<paused>,<b finished inside a's pause>|<a's outcome>|<RWROW>"."""
    _fresh(dsn, t, am)
    a, b, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b, g):
            conn.execute("SET statement_timeout = '30s'")
        for st in RWPRE:
            a.execute(st.format(t=t))
        got = {}
        if am == "heap":
            g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4243)")
            ta = _start(a, [AUP.format(t=t)], got, "a", f"{am} a")
        else:
            a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'premark'")
            ta = _start(a, [AU.format(t=t)], got, "a", f"{am} a")
        pa = _poll(watch, PAUSED, a.info.backend_pid, 10)
        b.execute(f"SELECT rf_rewrite('{t}') >= 0")
        b.execute(f"INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1")
        inside = "yes" if ta.is_alive() else "no"
        if am == "heap":
            g.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"a:{pa},{inside},a never finished|no outcome|not read"
        a.execute("RESET pgcolumnar.row_lock_hold_ms")
        a.execute("RESET pgcolumnar.row_lock_count_hold")
        return (f"a:{pa},{inside}|{got.get('a', 'no outcome')}|"
                f"{_read(dsn, RWROW.replace('KEY', '1').format(t=t))}")
    finally:
        for conn, th in ((a, ta), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


# 18. a row lock's holder writes the row another writer waits on (#2471, B3), as the
# shell's lockwrite. A writer publishes its mark and then tests the row's tag; when the
# holder of that tag then writes the row it met the mark and waited for the writer (and,
# with a unique index, for the writer's identity bucket) while the writer waited for its
# lock: 40P01. Heap's locker updates the row and the writer then follows. lock: a locks
# row 1 FOR UPDATE, c's UPDATE waits on it, a updates row 1. follow: a's UPDATE follows
# b's to the new version and locks it, then stops in its recheck (rf_peek() waits for
# g); c's UPDATE of b's version waits on a's lock; g lets a go. test: as lock, but on
# pgcolumnar c pauses at the 'test' hold, after its publish and before its tag test.
LW_LOCK = ("READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, while another UPDATE waits on that "
           "lock, updates it, and the other then updates the new version")
LW_FOLLOW = ("READ COMMITTED UPDATE that followed an UPDATE to its new version and locked it, while a third UPDATE "
             "waits on that lock, updates it, and the third then updates the last version")
LW_TEST = ("READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, while another UPDATE has published "
           "its mark and not yet tested the lock, updates it, and the other then updates the new version")
LW_ARMS = [(name + sfx, shape, kind, f"{cw}|a:ok:UPDATE 1|c:ok:UPDATE 1|{row}")
           for shape, name, cw, row in (("lock", LW_LOCK, "yes", "1:20"), ("follow", LW_FOLLOW, "yes,yes", "1:21"),
                                        ("test", LW_TEST, "yes", "1:20"))
           for kind, sfx in (("", ""), ("nopk", " (no primary key)"))]
# testdel: as test, but c DELETEs the row: a's UPDATE takes c's mark over, and c, once a
# commits, must see the mark is no longer its own and follow to delete the new version.
LW_TESTDEL = ("READ COMMITTED DELETE of a row another transaction locked FOR UPDATE, published and not yet "
              "tested when that transaction updates the row, then deletes the new version")
LW_ARMS += [(LW_TESTDEL + sfx, "testdel", kind, "yes|a:ok:UPDATE 1|c:ok:DELETE 1|0:-1")
            for kind, sfx in (("", ""), ("nopk", " (no primary key)"))]


def _lockwrite(dsn, t, am, kind, shape):
    """lockwrite -> "<c waits or paused>|a:<a's outcome>|c:<c's outcome>|<row 1>"."""
    _fresh(dsn, t, am, kind)
    a, b, c, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(5))
    ta = tc = threading.Thread(target=lambda: None)
    tc.start()
    try:
        for conn in (a, b, c, g):
            conn.execute("SET statement_timeout = '30s'")
        got = {}
        cw = []
        if shape == "follow":
            b.execute("BEGIN")
            b.execute(U1.format(t=t))
            ta = _start(a, [f"UPDATE {t} SET v = v + 10 + rf_peek() WHERE id = 1"], got, "a", f"{am} a")
            cw.append("yes" if _watch(watch, a.info.backend_pid, ta) == "waits" else "no")
            g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4245)")
            b.execute("COMMIT")
            if _poll(watch, PAUSED, a.info.backend_pid, 10) != "yes":
                cw[-1] += ",a never stopped in its recheck"
        else:
            a.execute("BEGIN")
            mode = "KEY SHARE" if shape == "refusedks" else "UPDATE"
            a.execute(f"SELECT v FROM {t} WHERE id = 1 FOR {mode}")
        refused = shape.startswith("refused") and am == "pgcolumnar"
        hold = (shape in ("test", "testdel") and am == "pgcolumnar") or refused
        if hold:
            c.execute("SET pgcolumnar.row_lock_hold_ms = 4000")
            c.execute("SET pgcolumnar.row_lock_count_hold = 'test'")
        dels = ("testdel", "refuseddel", "refusedks")
        cstmt = f"DELETE FROM {t} WHERE id = 1" if shape in dels else AU.format(t=t)
        tc = _start(c, [cstmt], got, "c", f"{am} c")
        if hold:
            cw.append("yes" if _poll(watch, PAUSED, c.info.backend_pid, 10) == "yes" else "no")
        else:
            cw.append("yes" if _watch(watch, c.info.backend_pid, tc) == "waits" else "no")
        if shape == "follow":
            g.execute("COMMIT")
        else:
            if refused:
                a.execute("SET pgcolumnar.row_lock_hold_ms = 6000")
                a.execute("SET pgcolumnar.row_lock_count_hold = 'refused'")
            ta = _start(a, [AU.format(t=t)], got, "a", f"{am} a")
            if refused and _poll(watch, PAUSED, a.info.backend_pid, 10) != "yes":
                cw.append("a never paused")
        ta.join(60)
        if ta.is_alive():
            cw.append("a never finished")
        elif shape != "follow":
            try:
                a.execute("COMMIT")
            except psycopg.Error:
                pass
        tc.join(60)
        if tc.is_alive():
            cw.append("c never finished")
            return f"{','.join(cw)}|a:{got.get('a', 'no outcome')}|c:no outcome|not read"
        for st in UNHOLD:
            c.execute(st)
            a.execute(st)
        return f"{','.join(cw)}|a:{got.get('a', 'no outcome')}|c:{got.get('c', 'no outcome')}|{_read(dsn, ROW1.format(t=t))}"
    finally:
        for conn, th in ((a, ta), (c, tc), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()



# 19. the writer whose mark refused the holder's publish takes it back (#2471, B5), as
# the shell's lockwrite: as test, but on pgcolumnar a pauses at the 'refused' hold,
# after c's published mark refused a's publish and before a looks that mark up. c's own
# pause ends inside a's, so c takes its mark back and waits for a's lock, and a's lookup
# finds no mark: waiting for c's transaction would close a cycle (40P01). No primary
# key: with one, a waits for c's identity bucket before it publishes. refused: a locks
# FOR UPDATE, c UPDATEs; refuseddel: c DELETEs; refusedks: a locks FOR KEY SHARE, which
# a DELETE's test meets, c DELETEs, and a's UPDATE of v is a non-key UPDATE.
LW_REFUSED = ("READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, whose publish another UPDATE's "
              "mark refused and which that UPDATE then took back, updates it, and the other then updates the new "
              "version (no primary key)")
LW_REFUSEDDEL = ("READ COMMITTED UPDATE of a row this transaction locked FOR UPDATE, whose publish a DELETE's mark "
                 "refused and which that DELETE then took back, updates it, and the DELETE then deletes the new "
                 "version (no primary key)")
LW_REFUSEDKS = ("READ COMMITTED UPDATE of a row this transaction locked FOR KEY SHARE, whose publish a DELETE's "
                "mark refused and which that DELETE then took back, updates it, and the DELETE then deletes the "
                "new version (no primary key)")
RF_ARMS = [(LW_REFUSED, "refused", "nopk", "yes|a:ok:UPDATE 1|c:ok:UPDATE 1|1:20"),
           (LW_REFUSEDDEL, "refuseddel", "nopk", "yes|a:ok:UPDATE 1|c:ok:DELETE 1|0:-1"),
           (LW_REFUSEDKS, "refusedks", "nopk", "yes|a:ok:UPDATE 1|c:ok:DELETE 1|0:-1")]

# 20. a writer that commits between the precheck and the publish (#2471, B6), as the
# shell's commitwin: on pgcolumnar the 'publish' hold pauses a after its precheck found
# row 1 live and before it publishes, on heap rf_pause() waits for g's advisory lock.
# b's UPDATE commits inside that pause, so a's publish finds no open mark and no open
# writer in the catalog; heap's a follows to b's version. With a primary key b's UPDATE
# waits for the identity bucket a's UPDATE holds: that arm is a control.
CW_DEL = "READ COMMITTED DELETE that passed its precheck before another UPDATE of the row committed deletes the new version"
CW_UPD = "READ COMMITTED UPDATE that passed its precheck before another UPDATE of the row committed updates the new version"
CW_ARMS = [(name + sfx, kind, asql, want)
           for name, asql, want in ((CW_DEL, "DELETE FROM {t} WHERE id = 1 AND rf_pause() = 0", "a:yes|ok:DELETE 1|0:-1"),
                                    (CW_UPD, AUP, "a:yes|ok:UPDATE 1|1:11"))
           for kind, sfx in (("nopk", " (no primary key)"), ("", " (primary key)"))]


def _commitwin(dsn, t, am, kind, asql):
    """commitwin -> "a:<paused>|<a's outcome>|<row 1>"."""
    _fresh(dsn, t, am, kind)
    a, b, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b, g):
            conn.execute("SET statement_timeout = '30s'")
        if am == "heap":
            g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4243)")
        else:
            for st in HOLDA:
                a.execute(st)
        got = {}
        ta = _start(a, [asql.format(t=t)], got, "a", f"{am} a")
        pa = _poll(watch, PAUSED, a.info.backend_pid, 10)
        try:
            b.execute(f"UPDATE {t} SET v = v + 1 WHERE id = 1")
        except psycopg.Error as exc:
            _note(f"{am} b", exc)
        if am == "heap":
            g.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            return f"a:{pa},a never finished|no outcome|not read"
        for st in UNHOLD:
            a.execute(st)
        return f"a:{pa}|{got.get('a', 'no outcome')}|{_read(dsn, ROW1.format(t=t))}"
    finally:
        for conn, th in ((a, ta), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


# 21. a writer that meets a committed DELETE after its precheck gives its bucket back
# (#2471 review, E4NOBUCKET), as the shell's bucketback. A table with a unique index:
# an UPDATE takes the row's identity bucket (class 104) before it publishes, and so does
# a DELETE that moves the row to another partition. a pauses after its precheck, b's
# DELETE publishes and stays open, a's publish waits for b, b commits, and a reports the
# row deleted (UPDATE 0). With a's transaction open it must hold no lock on the deleted
# row: no identity bucket on pgcolumnar, no tuple lock on heap. upd: a updates v; move:
# a moves row 1 to the other partition (id 9001).
BB_UPD = ("READ COMMITTED UPDATE on a table with a primary key that met a committed DELETE after its precheck "
          "holds no lock on the deleted row")
BB_MOVE = ("READ COMMITTED UPDATE that moves a row to another partition and met a committed DELETE after its "
           "precheck holds no lock on the deleted row")
BB_ARMS = [(BB_UPD, "upd"), (BB_MOVE, "move")]
BB_LOCKS = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND (locktype = 'tuple' "
            "OR (locktype = 'advisory' AND objsubid = 104))")


def _bucketback(dsn, t, am, shape):
    """bucketback -> "a:<paused>,<a waits on a transaction>|<a's outcome>|locks:<n>|<rows 1 and 9001>"."""
    kind, asql = "", "UPDATE {t} SET v = v + 10 + rf_pause() WHERE id = 1"
    if shape == "move":
        kind, asql = "part", "UPDATE {t} SET id = 9001 + rf_pause() WHERE id = 1"
    _fresh(dsn, t, am, kind)
    a, b, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b, g):
            conn.execute("SET statement_timeout = '30s'")
        if am == "heap":
            g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4243)")
        else:
            for st in HOLDA:
                a.execute(st)
        a.execute("BEGIN")
        got = {}
        ta = _start(a, [asql.format(t=t)], got, "a", f"{am} a")
        pa = _poll(watch, PAUSED, a.info.backend_pid, 10)
        b.execute("BEGIN")
        b.execute(f"DELETE FROM {t} WHERE id = 1")
        if am == "heap":
            g.execute("COMMIT")
        xa = _poll(watch, ONXID, a.info.backend_pid, 15)
        b.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            return f"a:{pa},{xa},a never finished|no outcome|not read"
        n = watch.execute(BB_LOCKS, (a.info.backend_pid,)).fetchone()[0]
        a.execute("COMMIT")
        for st in UNHOLD:
            a.execute(st)
        return f"a:{pa},{xa}|{got.get('a', 'no outcome')}|locks:{n}|{_read(dsn, PROW.format(t=t))}"
    finally:
        for conn, th in ((a, ta), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()




# 22. a lock that finds its row deleted holds nothing on it (#2520). A READ COMMITTED FOR
# UPDATE that finds its row deleted returns no row, as heap does, and heap holds no tuple
# lock on it afterwards. Nor may columnar: a gives back the row tag (class 114, objid the
# row number) and the group pin (class 116, objid the group number; class 117, the
# storage's pin, when the row has no group) it took on the deleted version. The table
# loses ids 2..900 first, so a compact_rewrite moves row 1's group (101 live rows) to a
# new group. Four shapes: delete, a's FOR UPDATE takes its snapshot and stops at the gate
# (rf_gate), b's DELETE of row 1 commits, g lets a go, and a finds the row deleted;
# update, the same behind b's committed non-key UPDATE and then its DELETE, so a follows
# the UPDATE to the new version and finds that deleted (#2425 phase 1); rewrite, the same
# behind b's rf_rewrite (compact_rewrite(t, 0.0); on heap the control's UPDATE of rows
# 1..1000) and then its DELETE, so a follows the move (#2425 M); keyshare, no gate: b
# opens, updates row 1's v and deletes the new version, a's FOR KEY SHARE skips the
# non-key UPDATE, follows it to the new version, waits for b's DELETE of it, and b
# commits (pgcolumnar_follow_forward). With a still open, "held" counts a's locks on the
# table, read from pg_locks: on heap its tuple locks; on pgcolumnar its row tags and pins
# (classes 114, 116, 117, classid the storage id's low 32 bits). The premise reads b's
# moves and the row: "moved" when row 1 had another item pointer before its DELETE, and
# the count of row 1 after.
DH_DELETE = ("READ COMMITTED FOR UPDATE that finds its row deleted by a committed DELETE returns no row and holds "
             "no lock on it")
DH_UPDATE = ("READ COMMITTED FOR UPDATE that follows a committed UPDATE to a version a committed DELETE removed "
             "returns no row and holds no lock on it")
DH_REWRITE = ("READ COMMITTED FOR UPDATE that follows a committed compact_rewrite's move to a version a committed "
              "DELETE removed returns no row and holds no lock on it")
DH_KEYSHARE = ("READ COMMITTED FOR KEY SHARE that follows an open non-key UPDATE to a version the same transaction "
               "deletes returns no row and holds no lock on it once that commits")
DH_ARMS = [("delete", "stayed", DH_DELETE), ("update", "moved", DH_UPDATE),
           ("rewrite", "moved", DH_REWRITE), ("keyshare", "moved", DH_KEYSHARE)]
HELD_COLUMNAR = ("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' "
                 "AND classid::bigint = %s %% 4294967296 AND objsubid IN (114, 116, 117)")
HELD_HEAP = "SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'tuple' AND relation = %s::regclass"


def _delheld(dsn, t, am, shape):
    """delheld -> ("<a's wait>|<a>|held:<n>", "<moved>|gone:<n>")"""
    _fresh(dsn, t, am)
    _one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 900")
    a, b, g, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(4))
    ta = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b, g):
            conn.execute("SET statement_timeout = '30s'")
        sid = None
        if am == "pgcolumnar":
            sid = watch.execute("SELECT pgcolumnar.get_storage_id(%s)", (t,)).fetchone()[0]
        orow = _read(dsn, f"SELECT ctid FROM {t} WHERE id = 1")
        nrow = orow
        got = {}
        if shape == "keyshare":
            b.execute("BEGIN")
            b.execute(U1.format(t=t))
            nrow = str(b.execute(f"SELECT ctid FROM {t} WHERE id = 1").fetchone()[0])
            b.execute(AD.format(t=t))
            a.execute("BEGIN")
            ta = _start(a, [f"{LK.format(t=t)} FOR KEY SHARE"], got, "a", f"{am} a")
            wait = _watch(watch, a.info.backend_pid, ta)
            b.execute("COMMIT")
        else:
            g.execute("BEGIN")
            g.execute("SELECT pg_advisory_xact_lock(4242)")
            a.execute("BEGIN")
            ta = _start(a, [f"{LK.format(t=t)} AND rf_gate() FOR UPDATE"], got, "a", f"{am} a")
            wait = _watch(watch, a.info.backend_pid, ta)
            if shape == "update":
                b.execute(U1.format(t=t))
            elif shape == "rewrite":
                b.execute(f"SELECT rf_rewrite('{t}')")
            nrow = _read(dsn, f"SELECT ctid FROM {t} WHERE id = 1")
            b.execute(AD.format(t=t))
            g.execute("COMMIT")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|not read", "not read"
        if am == "pgcolumnar":
            held = watch.execute(HELD_COLUMNAR, (a.info.backend_pid, sid)).fetchone()[0]
        else:
            held = watch.execute(HELD_HEAP, (a.info.backend_pid, t)).fetchone()[0]
        a.execute("COMMIT")
        moved = "not read" if nrow == "" else ("stayed" if nrow == orow else "moved")
        return (f"{wait}|{got.get('a', 'no outcome')}|held:{held}",
                f"{moved}|gone:{_read(dsn, f'SELECT count(*) FROM {t} WHERE id = 1')}")
    finally:
        for conn, th in ((a, ta), (b, None), (g, None), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()



# The lock without FIND_LAST_VERSION: ON CONFLICT DO UPDATE locks the conflicting row with
# flags 0 and, on TM_Deleted, starts again and inserts. On pgcolumnar
# pgcolumnar.row_lock_count_hold = 'pretag' pauses a's lock before it takes row 1's tag;
# b's DELETE of row 1 then commits, and a finds the row deleted. ('pin', after the tag,
# no longer opens this window: since #2471 a writer that meets a locker's tag takes its
# mark back and waits, so a sees no mark and updates the row.) Heap has no
# pause there, so its control is the same conflict met earlier: b's DELETE is open when
# a's INSERT comes, a waits for it, and b commits. Either way a inserts, and with a still
# open "held" counts its locks on the table, as above.
DH_ONCONF = ("READ COMMITTED INSERT ... ON CONFLICT DO UPDATE whose lock finds the conflicting row deleted inserts "
             "the row and holds no lock on the deleted one")
ONCONF = "INSERT INTO {t} VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET v = 5"


def _onconf(dsn, t, am):
    """onconf -> ("<a>|held:<n>|<row 1>", "<a paused or waited>")"""
    _fresh(dsn, t, am)
    a, b, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(3))
    ta = tb = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b):
            conn.execute("SET statement_timeout = '30s'")
        sid = None
        got = {}
        if am == "pgcolumnar":
            sid = watch.execute("SELECT pgcolumnar.get_storage_id(%s)", (t,)).fetchone()[0]
            a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'pretag'")
        else:
            b.execute("BEGIN")
            b.execute(AD.format(t=t))
        a.execute("BEGIN")
        ta = _start(a, [ONCONF.format(t=t)], got, "a", f"{am} a")
        if am == "pgcolumnar":
            pa = _poll(watch, PAUSED, a.info.backend_pid, 10)
            tb = _start(b, [AD.format(t=t)], got, "b", f"{am} b")
            tb.join(60)
        else:
            pa = _watch(watch, a.info.backend_pid, ta)
            b.execute("COMMIT")
        ta.join(60)
        if ta.is_alive() or tb.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            watch.execute("SELECT pg_cancel_backend(%s)", (b.info.backend_pid,))
            return "a or b never finished|not read", pa
        if am == "pgcolumnar":
            held = watch.execute(HELD_COLUMNAR, (a.info.backend_pid, sid)).fetchone()[0]
        else:
            held = watch.execute(HELD_HEAP, (a.info.backend_pid, t)).fetchone()[0]
        a.execute("COMMIT")
        for st in UNHOLD:
            a.execute(st)
        return f"{got.get('a', 'no outcome')}|held:{held}|{_read(dsn, ROW1.format(t=t))}", pa
    finally:
        for conn, th in ((a, ta), (b, tb), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


# 22b. a row lock reads the row as it was when it found it live (#2719). a waits for b's
# key UPDATE of row 1 and follows it to the new version, which a's own snapshot does not
# see. a's FOR KEY SHARE does not conflict with an UPDATE that changes no key column, so b
# can commit one while a, holding its lock, has yet to read the row's columns.
# pgcolumnar.row_lock_count_hold = 'live' pauses a there. Heap takes the lock and reads the
# row under one buffer lock, so in its control a is done before b's second UPDATE.
KEYLIVE = ("READ COMMITTED FOR KEY SHARE that followed a key UPDATE returns the version it locked, when an UPDATE "
           "that changes no key column commits before it reads that version's columns")


def _keylive(dsn, t, am):
    """keylive -> ("<a's wait>|<a>|<b's second UPDATE>|<count>:<v>", "<a paused before and after it>")"""
    _fresh(dsn, t, am)
    a, b, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(3))
    ta = tb = threading.Thread(target=lambda: None)
    try:
        for conn in (a, b):
            conn.execute("SET statement_timeout = '30s'")
        b.execute(f"UPDATE {t} SET v = 7 WHERE id = 1")
        b.execute("BEGIN")
        b.execute(f"UPDATE {t} SET id = 5001 WHERE id = 1")
        if am == "pgcolumnar":
            a.execute("SET pgcolumnar.row_lock_hold_ms = 3000")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'live'")
        got = {}
        ta = _start(a, [f"SELECT id || ':' || v FROM {t} WHERE v = 7 FOR KEY SHARE"], got, "a", f"{am} a")
        wait = _watch(watch, a.info.backend_pid, ta)
        b.execute("COMMIT")
        pa = ""
        if am == "pgcolumnar":
            pa = _poll(watch, PAUSED, a.info.backend_pid, 10)
        else:
            ta.join(60)
        tb = _start(b, [f"UPDATE {t} SET v = v + 100 WHERE id = 5001"], got, "b", f"{am} b")
        tb.join(60)
        if am == "pgcolumnar":
            pa += "," + _poll(watch, PAUSED, a.info.backend_pid, 10)
        ta.join(60)
        if ta.is_alive() or tb.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            watch.execute("SELECT pg_cancel_backend(%s)", (b.info.backend_pid,))
            return f"{wait}|a or b never finished", pa
        row = _read(dsn, f"SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 5001")
        return f"{wait}|{got.get('a', 'no outcome')}|{got.get('b', 'no outcome')}|{row}", pa
    finally:
        for conn, th in ((a, ta), (b, tb), (watch, None)):
            if th is None or not th.is_alive():
                conn.close()


# 23. the map of a recluster whose rows are sparse (#2547 review). rewrite_map_sort places
# each pair at its old row's slot when the old rows fill at least a quarter of their
# range, and sorts them with qsort otherwise. Every group of 1000 keeps one row in eight,
# so recluster's 1250 pairs span about 10000 old rows and take the qsort branch; k, a
# permutation of id, makes recluster add them shuffled. Each group's map must still cover
# the group in runs whose offsets ascend from 0, and send each kept row's old row number
# to the row that now holds its id. {t}_old holds each id's row number before the
# recluster (a ctid's block x 291 + offset - 1).
RNUM = "((ctid::text::point)[0] * 291 + (ctid::text::point)[1] - 1)::bigint"
SPRUNS = ("WITH r AS (SELECT f.first_row, u.o, u.r, u.i, lead(u.o, 1, f.map_row_count::int) "
          "OVER (PARTITION BY f.first_row ORDER BY u.i) AS e "
          "FROM pgcolumnar.row_forward f, unnest(f.offsets, f.rows) WITH ORDINALITY u(o, r, i) "
          "WHERE f.map_row_count IS NOT NULL AND f.storage_id = pgcolumnar.get_storage_id('{t}'))")
SPSHAPE = (SPRUNS + " SELECT count(DISTINCT first_row) || '|' || CASE WHEN bool_and(e > o AND (i > 1 OR o = 0)) "
           "THEN 'ascend from 0' ELSE 'out of order' END || '|' || coalesce(sum(e - o) FILTER (WHERE r >= 0), 0) FROM r")
SPRIGHT = (SPRUNS + f", n AS (SELECT id, {RNUM} AS rn FROM {{t}}) "
           "SELECT count(*) FILTER (WHERE r.r >= 0 AND r.r + (o.rn - r.first_row - r.o) = n.rn) || '/' || count(*) "
           "FROM {t}_old o JOIN n USING (id) LEFT JOIN r ON o.rn >= r.first_row + r.o AND o.rn < r.first_row + r.e")


def _sparsemap(dsn, t):
    """sparsemap -> ("<recluster>|<maps>|<offsets>|<moved rows>", "<rows mapped right>/<rows kept>")."""
    _quiet(dsn, f"DROP TABLE IF EXISTS {t}, {t}_old CASCADE")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int, k int, v int) USING pgcolumnar")
        conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        conn.execute(f"INSERT INTO {t} SELECT g, (g * 7919) % 10007, 0 FROM generate_series(1, 10000) g")
        conn.execute(f"DELETE FROM {t} WHERE id % 8 <> 0")
        conn.execute(f"CREATE TABLE {t}_old AS SELECT id, {RNUM} AS rn FROM {t}")
    x = _read(dsn, f"SELECT pgcolumnar.recluster('{t}', 'k')")
    return f"{x}|{_read(dsn, SPSHAPE.format(t=t))}", _read(dsn, SPRIGHT.format(t=t))



# 24. a row lock and an UPDATE that rolls back under it (#2722). b's open UPDATE changes no key
# column and its new version is flushed, by the count b runs. a's FOR KEY SHARE does not wait
# for it, but follows it, to lock that version too. pgcolumnar.row_lock_count_hold = 'marks'
# pauses a in each read of who marked a row: first in those of row 1's old version, then in
# that of the new one, once a holds its tag and its group's pin as well. b rolls back there,
# and the new version's group is gone.
ROLLEDBACK = ("FOR KEY SHARE that follows another session's open non-key UPDATE returns the row when that UPDATE "
              "rolls back while the lock reads who marked the new version")
ONNEW = ("SELECT count(*) FROM pg_stat_activity s WHERE s.pid = %s AND s.wait_event_type = 'Extension' "
         "AND (SELECT count(*) FROM pg_locks l WHERE l.pid = s.pid AND l.locktype = 'advisory' AND l.granted) >= 4")


def _rolledback(dsn, t, am):
    """rolledback -> ("<a>|<count>:<v> of the row", "<a paused in the new version's read>")"""
    _fresh(dsn, t, am)
    a, b, watch = (psycopg.connect(dsn, autocommit=True) for _ in range(3))
    ta = None
    try:
        for conn in (a, b):
            conn.execute("SET statement_timeout = '30s'")
        b.execute("BEGIN")
        b.execute(f"UPDATE {t} SET v = v + 1 WHERE id = 1")
        b.execute(f"SELECT count(*) FROM {t}")
        if am == "pgcolumnar":
            a.execute("SET pgcolumnar.row_lock_hold_ms = 2000")
            a.execute("SET pgcolumnar.row_lock_count_hold = 'marks'")
        got = {}
        ta = _start(a, [f"SELECT id || ':' || v FROM {t} WHERE id = 1 FOR KEY SHARE"], got, "a", f"{am} a")
        pa = ""
        if am == "pgcolumnar":
            pa = _poll(watch, ONNEW, a.info.backend_pid, 20)
        else:
            ta.join(60)
        b.execute("ROLLBACK")
        ta.join(60)
        if ta.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return "a never finished", pa
        row = _read(dsn, f"SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 1")
        return f"{got.get('a', 'no outcome')}|{row}", pa
    finally:
        for conn in (b, watch):
            conn.close()
        if ta is None or not ta.is_alive():
            a.close()


@pytest.fixture(scope="module")
def rf(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _one(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(FUNCS)
        r = {}
        _fresh(dsn, "pre", "pgcolumnar")
        groups = ("SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number) "
                  "FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre')")
        r["groups"] = _one(dsn, groups)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("BEGIN")
            conn.execute("INSERT INTO pre VALUES (5000, 0)")
            r["buffered"] = str(conn.execute(groups).fetchone()[0])
            conn.execute("ROLLBACK")
        for i, (name, _want, kind, bsql, asql, opt) in enumerate(ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _scenario(dsn, f"rf{i}_{am[0]}", am, kind, bsql, asql, opt)
        n = len(ARMS)
        for i, (name, _want, kind, asql, row) in enumerate(SELF_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _self(dsn, f"rf{n + i}_{am[0]}", am, kind, asql, row)
        n += len(SELF_ARMS)
        for i, (name, publish) in enumerate(((RACE_WAIT, False), (RACE_PUBLISH, True))):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _race(dsn, f"rf{n + i}_{am[0]}", am, publish)
        n += 2
        for am in ("heap", "pgcolumnar"):
            r[(FH_LOCKS, am)], r[(FH_RETIRE, am)] = _followheld(dsn, f"rf{n}_{am[0]}", am)
        n += 1
        for i, (locks, retire, bsql, mode) in enumerate(FK_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(locks, am)], r[(retire, am)] = _followkey(dsn, f"rf{n + i}_{am[0]}", am, bsql, mode)
        n += len(FK_ARMS)
        for i, (shape, _moved, name) in enumerate(DH_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)], r[(name, am, "premise")] = _delheld(dsn, f"rf{n + i}_{am[0]}", am, shape)
        n += len(DH_ARMS)
        for am in ("heap", "pgcolumnar"):
            r[("onconf", am)] = _onconf(dsn, f"rf{n}_{am[0]}", am)
        n += 1
        for am in ("heap", "pgcolumnar"):
            r[("keylive", am)] = _keylive(dsn, f"rf{n}_{am[0]}", am)
        n += 1
        for am in ("heap", "pgcolumnar"):
            r[("prune", am)] = _prune(dsn, f"rf{n}_{am[0]}", am)
        n += 1
        for am in ("heap", "pgcolumnar"):
            r[("g2lock", am)] = _g2lock(dsn, f"rf{n}_{am[0]}", am)
        n += 1
        r["maprange"] = _maprange(dsn, f"rf{n}_p")
        r["mapshape"] = _read(dsn, "SELECT string_agg(offsets::text || '|' || array_lower(rows, 1) || ':' || cardinality(rows), ',') "
                                   "FROM pgcolumnar.row_forward WHERE map_row_count IS NOT NULL "
                                   f"AND storage_id = pgcolumnar.get_storage_id('rf{n}_p')")
        n += 1
        for i, (name, asql, _want) in enumerate(PW_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _pinwin(dsn, f"rf{n + i}_{am[0]}", am, asql)
        n += len(PW_ARMS)
        for i, (name, s1, s2, _first, _want) in enumerate(PWW_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _pinwarm(dsn, f"rf{n + i}_{am[0]}", am, s1, s2)
        n += len(PW_ARMS)
        for i, (name, kind, asql, row, _want) in enumerate(SW_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _serwin(dsn, f"rf{n + i}_{am[0]}", am, kind, asql, row)
        n += len(SW_ARMS)
        for am in ("heap", "pgcolumnar"):
            r[(SR_U, am)] = _serrw(dsn, f"rf{n}_{am[0]}", am)
        n += 1
        for i, (name, shape, kind, _want) in enumerate(LW_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _lockwrite(dsn, f"rf{n + i}_{am[0]}", am, kind, shape)
        n += len(LW_ARMS)
        for i, (name, shape, kind, _want) in enumerate(RF_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _lockwrite(dsn, f"rf{n + i}_{am[0]}", am, kind, shape)
        n += len(RF_ARMS)
        for i, (name, kind, asql, _want) in enumerate(CW_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _commitwin(dsn, f"rf{n + i}_{am[0]}", am, kind, asql)
        n += len(CW_ARMS)
        for i, (name, shape) in enumerate(BB_ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _bucketback(dsn, f"rf{n + i}_{am[0]}", am, shape)
        n += len(BB_ARMS)
        r["sparsemap"] = _sparsemap(dsn, f"rf{n}_p")
        n += 1
        for am in ("heap", "pgcolumnar"):
            r[("rolledback", am)] = _rolledback(dsn, f"rf{n}_{am[0]}", am)
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            try:
                conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            except psycopg.Error as exc:
                print(f"-- {DB} left behind: {str(exc).splitlines()[0]}")


def test_rc_follow_premise_groups(rf, expect):
    expect.text(rf["groups"], "3:1000,1000,1000", "premise: the fixture holds 3000 rows in three row groups of 1000")


def test_rc_follow_premise_no_buffered_row(rf, expect):
    expect.text(rf["buffered"], "4:1000,1000,1000,1",
                "premise: an INSERT writes its row group when its statement ends, so no other session can wait on a still-buffered row")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_rc_follow_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], arm[1], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_rc_follow_pgcolumnar(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], arm[1], arm[0])


@pytest.mark.parametrize("arm", SELF_ARMS, ids=[f"self{i}" for i in range(len(SELF_ARMS))])
def test_rc_follow_self_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], arm[1], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", SELF_ARMS, ids=[f"self{i}" for i in range(len(SELF_ARMS))])
def test_rc_follow_self_pgcolumnar(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], arm[1], arm[0])


def test_rc_follow_race_wait_heap_control(rf, expect):
    expect.text(rf[(RACE_WAIT, "heap")], "a:yes,yes,ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111",
                "heap control: READ COMMITTED UPDATE that finds b's committed mark after its precheck, with a third writer waiting on it, updates b's version, and the third updates the last")


def test_rc_follow_race_wait(rf, expect):
    expect.text(rf[(RACE_WAIT, "pgcolumnar")], "a:yes,yes,ok:UPDATE 1|c:waits,ok:UPDATE 1|1:111",
                "READ COMMITTED UPDATE that finds b's committed mark after its precheck, with a third writer waiting on it, updates b's version, and the third updates the last")


def test_rc_follow_race_publish_heap_control(rf, expect):
    expect.text(rf[(RACE_PUBLISH, "heap")], "a:yes,yes,ok:UPDATE 1|1:11",
                "heap control: READ COMMITTED UPDATE that finds b's open mark in the shared table after its precheck updates b's version once b commits")


def test_rc_follow_race_publish(rf, expect):
    expect.text(rf[(RACE_PUBLISH, "pgcolumnar")], "a:yes,yes,ok:UPDATE 1|1:11",
                "READ COMMITTED UPDATE that finds b's open mark in the shared table after its precheck updates b's version once b commits")


def test_rc_follow_g2_lock_heap_control(rf, expect):
    expect.text(rf[("g2lock", "heap")], "waits|ok|free", f"heap control: {G2LOCK}")


def test_rc_follow_g2_lock(rf, expect):
    expect.text(rf[("g2lock", "pgcolumnar")], "waits|ok|free", G2LOCK)


def test_rc_follow_prune_heap_control(rf, expect):
    expect.text(rf[("prune", "heap")][0], "waits|ok:0|1:0:moved", f"heap control: {PRUNE_NAME}")


def test_rc_follow_prune(rf, expect):
    expect.text(rf[("prune", "pgcolumnar")][0], "waits|ok:0|1:0:moved", PRUNE_NAME)


def test_rc_follow_prune_keeps_map(rf, expect):
    expect.text(_kept(rf[("prune", "pgcolumnar")][1]), "kept,pruned",
                "lazy VACUUM keeps a rewrite's map while a snapshot that predates the rewrite is open, and prunes it once none is")


def test_rc_follow_map_range_premise(rf, expect):
    expect.text(rf["maprange"][1], "1:1000|1",
                "premise (map range): compact_rewrite left one map, for group 1's 1000 rows, and expire retired group 2 with none")


def test_rc_follow_map_range(rf, expect):
    expect.text(rf["maprange"][0], "waits|40001",
                "READ COMMITTED FOR UPDATE whose snapshot predates an expire that retired the row's group fails with 40001, not reading an earlier group's map past its rows")


# The map's arrays are written in place (#2524), not by construct_array: they must be
# what SQL builds, one dimension from 1. Group 1's map is three runs: row 1 moved, row 2
# deleted, rows 3..1000 moved on from row 1's new number.
def test_rc_follow_map_shape(rf, expect):
    expect.text(rf["mapshape"], "{0,1,2}|1:3",
                "compact_rewrite's map of a group that lost one row is three runs, its offsets and rows arrays from 1 as SQL builds them")


def test_rc_follow_followed_lock_heap_control(rf, expect):
    expect.text(rf[(FH_LOCKS, "heap")], "waits|ok:1|dead:0|nowait:55P03", f"heap control: {FH_LOCKS}")


def test_rc_follow_followed_lock(rf, expect):
    expect.text(rf[(FH_LOCKS, "pgcolumnar")], "waits|ok:1|dead:0|nowait:55P03", FH_LOCKS)


def test_rc_follow_followed_retire_heap_control(rf, expect):
    expect.text(rf[(FH_RETIRE, "heap")], "retired|1:1", f"heap control: {FH_RETIRE}")


def test_rc_follow_followed_retire(rf, expect):
    expect.text(rf[(FH_RETIRE, "pgcolumnar")], "retired|1:1", FH_RETIRE)



@pytest.mark.parametrize("arm", FK_ARMS, ids=["key", "handback", "handback2"])
def test_rc_follow_key_followed_lock_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], "waits|ok:1|dead:0|nowait:55P03", f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", FK_ARMS, ids=["key", "handback", "handback2"])
def test_rc_follow_key_followed_lock(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], "waits|ok:1|dead:0|nowait:55P03", arm[0])


@pytest.mark.parametrize("arm", FK_ARMS, ids=["key", "handback", "handback2"])
def test_rc_follow_key_followed_retire_heap_control(rf, expect, arm):
    expect.text(rf[(arm[1], "heap")], "retired|1:1", f"heap control: {arm[1]}")


@pytest.mark.parametrize("arm", FK_ARMS, ids=["key", "handback", "handback2"])
def test_rc_follow_key_followed_retire(rf, expect, arm):
    expect.text(rf[(arm[1], "pgcolumnar")], "retired|1:1", arm[1])

@pytest.mark.parametrize("arm", PW_ARMS, ids=["update", "delete"])
def test_rc_follow_pin_window_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")][0], arm[2], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", PW_ARMS, ids=["update", "delete"])
def test_rc_follow_pin_window(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")][0], arm[2], arm[0])


def test_rc_follow_pin_window_premise(rf, expect):
    expect.text(",".join(rf[(name, "pgcolumnar")][1] for name, _a, _w in PW_ARMS), "yes,yes", PW_PREMISE)


def test_rc_follow_pin_window_class(rf, expect):
    expect.text(",".join(rf[(name, "pgcolumnar")][2] for name, _a, _w in PW_ARMS), "116,116", PW_CLASS)


@pytest.mark.parametrize("arm", PWW_ARMS, ids=["update", "delete"])
def test_rc_follow_pin_window_warm_heap_control(rf, expect, arm):
    got = rf[(arm[0], "heap")]
    expect.text(f"{got[0]}#{got[1]}", f"{arm[3]}#{arm[4]}", f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", PWW_ARMS, ids=["update", "delete"])
def test_rc_follow_pin_window_warm(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")][1], arm[4], arm[0])


def test_rc_follow_pin_window_warm_premise(rf, expect):
    got = "/".join(f"{r[0]},{r[2]}|{r[4]}" for r in (rf[(name, "pgcolumnar")] for name, *_x in PWW_ARMS))
    expect.text(got, "waits|ok:UPDATE 0,yes|yes/waits|ok:DELETE 0,yes|yes", PWW_PREMISE)


def test_rc_follow_pin_window_warm_class(rf, expect):
    expect.text(",".join(rf[(name, "pgcolumnar")][3] for name, *_x in PWW_ARMS), "116/0,116/0", PWW_CLASS)


@pytest.mark.parametrize("arm", SW_ARMS, ids=["update", "move"])
def test_rc_follow_unique_window_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")][0], arm[4], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", SW_ARMS, ids=["update", "move"])
def test_rc_follow_unique_window(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")][0], arm[4], arm[0])


def test_rc_follow_unique_window_premise(rf, expect):
    expect.text(",".join(rf[(a[0], "pgcolumnar")][1] for a in SW_ARMS), "104,104", SW_PREMISE)


def test_rc_follow_unique_window_held(rf, expect):
    expect.text(",".join(rf[(a[0], "pgcolumnar")][2] for a in SW_ARMS), "0,0", SW_HELD)


def test_rc_follow_unique_window_rewrite_heap_control(rf, expect):
    expect.text(rf[(SR_U, "heap")], "a:yes,yes|ok:UPDATE 1|1:10:moved", f"heap control: {SR_U}")


def test_rc_follow_unique_window_rewrite(rf, expect):
    expect.text(rf[(SR_U, "pgcolumnar")], "a:yes,yes|ok:UPDATE 1|1:10:moved", SR_U)


@pytest.mark.parametrize("arm", LW_ARMS, ids=[f"{a[1]}{'_nopk' if a[2] else ''}" for a in LW_ARMS])
def test_rc_follow_holder_writes_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], arm[3], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", LW_ARMS, ids=[f"{a[1]}{'_nopk' if a[2] else ''}" for a in LW_ARMS])
def test_rc_follow_holder_writes(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], arm[3], arm[0])


@pytest.mark.parametrize("arm", RF_ARMS, ids=[a[1] for a in RF_ARMS])
def test_rc_follow_refused_holder_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], arm[3], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", RF_ARMS, ids=[a[1] for a in RF_ARMS])
def test_rc_follow_refused_holder(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], arm[3], arm[0])


@pytest.mark.parametrize("arm", CW_ARMS, ids=["del_nopk", "del_pk", "upd_nopk", "upd_pk"])
def test_rc_follow_commit_window_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], arm[3], f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", CW_ARMS, ids=["del_nopk", "del_pk", "upd_nopk", "upd_pk"])
def test_rc_follow_commit_window(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], arm[3], arm[0])


@pytest.mark.parametrize("arm", BB_ARMS, ids=[a[1] for a in BB_ARMS])
def test_rc_follow_bucket_back_heap_control(rf, expect, arm):
    expect.text(rf[(arm[0], "heap")], "a:yes,yes|ok:UPDATE 0|locks:0|0:-1", f"heap control: {arm[0]}")


@pytest.mark.parametrize("arm", BB_ARMS, ids=[a[1] for a in BB_ARMS])
def test_rc_follow_bucket_back(rf, expect, arm):
    expect.text(rf[(arm[0], "pgcolumnar")], "a:yes,yes|ok:UPDATE 0|locks:0|0:-1", arm[0])


def test_rc_follow_sparse_map_shape(rf, expect):
    expect.text(rf["sparsemap"][0], "10|10|ascend from 0|1250",
                "recluster of a table that keeps one row in eight writes a map for each of its 10 groups, offsets ascending from 0, holding the 1250 rows it moved")


def test_rc_follow_sparse_map_rows(rf, expect):
    expect.text(rf["sparsemap"][1], "1250/1250",
                "recluster's map of a table that keeps one row in eight sends each kept row's old row number to the row that now holds its id")


def test_rc_follow_no_crash(rf, expect):
    expect.text(str(rf["crashes"]), "0", "no backend was terminated by a signal")


@pytest.mark.parametrize("arm", DH_ARMS, ids=[a[0] for a in DH_ARMS])
def test_rc_follow_deleted_lock_heap_control(rf, expect, arm):
    expect.text(rf[(arm[2], "heap")], "waits|ok|held:0", f"heap control: {arm[2]}")


@pytest.mark.parametrize("arm", DH_ARMS, ids=[a[0] for a in DH_ARMS])
def test_rc_follow_deleted_lock_premise(rf, expect, arm):
    expect.text(rf[(arm[2], "pgcolumnar", "premise")], f"{arm[1]}|gone:0",
                f"premise: b's steps left row 1 {arm[1]} and deleted it ({arm[0]})")


@pytest.mark.parametrize("arm", DH_ARMS, ids=[a[0] for a in DH_ARMS])
def test_rc_follow_deleted_lock(rf, expect, arm):
    expect.text(rf[(arm[2], "pgcolumnar")], "waits|ok|held:0", arm[2])


def test_rc_follow_deleted_lock_on_conflict_heap_control(rf, expect):
    expect.text(rf[("onconf", "heap")][0], "ok:INSERT 0 1|held:0|1:5", f"heap control: {DH_ONCONF}")


def test_rc_follow_deleted_lock_on_conflict_heap_premise(rf, expect):
    expect.text(rf[("onconf", "heap")][1], "waits",
                "premise: heap control: a's INSERT waits for b's open DELETE of the conflicting row")


def test_rc_follow_deleted_lock_on_conflict_premise(rf, expect):
    expect.text(rf[("onconf", "pgcolumnar")][1], "yes",
                "premise: a's ON CONFLICT lock pauses before it takes the conflicting row's tag, and b's DELETE commits inside the pause")


def test_rc_follow_deleted_lock_on_conflict(rf, expect):
    expect.text(rf[("onconf", "pgcolumnar")][0], "ok:INSERT 0 1|held:0|1:5", DH_ONCONF)


def test_rc_follow_rolled_back_heap_control(rf, expect):
    expect.text(rf[("rolledback", "heap")][0], "ok:1:0|1:0", f"heap control: {ROLLEDBACK}")


def test_rc_follow_rolled_back_premise(rf, expect):
    expect.text(rf[("rolledback", "pgcolumnar")][1], "yes",
                "premise: a's FOR KEY SHARE pauses in its read of who marked the new version, and b rolls back inside the pause")


def test_rc_follow_rolled_back(rf, expect):
    expect.text(rf[("rolledback", "pgcolumnar")][0], "ok:1:0|1:0", ROLLEDBACK)


def test_rc_follow_key_share_live_heap_control(rf, expect):
    expect.text(rf[("keylive", "heap")][0], "waits|ok:5001:7|ok:UPDATE 1|1:107", f"heap control: {KEYLIVE}")


def test_rc_follow_key_share_live_premise(rf, expect):
    expect.text(rf[("keylive", "pgcolumnar")][1], "yes,yes",
                "premise: a's FOR KEY SHARE pauses once it found the followed version live, and b's UPDATE of it commits inside the pause")


def test_rc_follow_key_share_live(rf, expect):
    expect.text(rf[("keylive", "pgcolumnar")][0], "waits|ok:5001:7|ok:UPDATE 1|1:107", KEYLIVE)
