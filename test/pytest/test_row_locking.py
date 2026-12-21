"""Row locks on a columnar table give heap's results (#2095, with #2094, #2096 and #2098).
The pytest twin of `test/row_locking.sh`, every check by the shell's name.

pgcolumnar_tuple_lock refused every call with 0A000 "row locking is not supported yet",
so SELECT ... FOR UPDATE and its three weaker modes, ON CONFLICT DO UPDATE on a
conflict, a foreign key that refers to a columnar table, and a BEFORE ROW UPDATE or
DELETE trigger all failed.

Each scenario runs on heap as the control and on pgcolumnar, with the same SQL. b runs
its statements and stays open; c, when a scenario has one, runs and commits after b. a's
statement then runs on a thread, while the main thread reads whether a has an ungranted
lock: "waits", or "none" if a finished first. Then b ends, and the check reads a's
outcome (SQLSTATE, ok, or ok:<a's last row>) and the row a touched. "documented" arms
expect the agreed design's result where it differs from heap; a committed user UPDATE,
and a row an online rewrite moved, are followed to the new place as on heap since #2425,
and a REPEATABLE READ FOR KEY SHARE of a row a committed rewrite moved succeeds since
#2523. a gives up after 30 s (statement_timeout, 57014). Fixture: 3000 rows in
row groups of 1000. ON A PRIVATE DATABASE.
"""
import threading
import time

import psycopg
import pytest

DB = "pgc_row_locking"
ROW1 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 1"
ROW2 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 2"
ROW5000 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 5000"
ROW7000 = "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 7000"
LK = "SELECT v FROM {t} WHERE id = 1"
U1 = "UPDATE {t} SET v = 5 WHERE id = 1;"
UPS = "INSERT INTO {t} VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;"
RR = "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM {t};"
NOP = "SELECT 1;"
SKIP3 = "SELECT string_agg(id::text, ',' ORDER BY id) FROM (SELECT id FROM {t} WHERE id IN (1, 2, 3) FOR UPDATE SKIP LOCKED) s;"
LOCKS = "SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted"
FUNCS = """
CREATE OR REPLACE FUNCTION rl_rewrite(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
        EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t);
        RETURN 0;
    END IF;
    RETURN pgcolumnar.compact_rewrite(t, 0.0);
END $$;
CREATE OR REPLACE FUNCTION rl_recluster(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
        EXECUTE format('UPDATE %s SET v = v WHERE id BETWEEN 1 AND 1000', t);
        RETURN 0;
    END IF;
    RETURN pgcolumnar.recluster(t, 'id');
END $$;
CREATE OR REPLACE FUNCTION rl_moved(t regclass) RETURNS text LANGUAGE plpgsql AS $$
DECLARE r text; m text;
BEGIN
    EXECUTE format('SELECT count(*) || '':'' || coalesce(min(v), -1) FROM %s WHERE id = 1', t) INTO r;
    EXECUTE format('SELECT CASE count(DISTINCT c) WHEN 2 THEN ''moved'' ELSE ''not moved'' END FROM %s', t::text || '_ct') INTO m;
    RETURN r || ':' || m;
END $$;
CREATE OR REPLACE FUNCTION rl_keytrig() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.v = 42 THEN NEW.id := NEW.id + 10000; END IF;
    RETURN NEW;
END $$;
CREATE OR REPLACE FUNCTION rl_vtrig() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    NEW.v := NEW.v + 100;
    RETURN NEW;
END $$;"""

# #2094: rl_merge(t): on pgcolumnar, merge_small_groups; on heap, an UPDATE that moves the
# same rows to new versions. rl_agree(t, k): whether the row with key k has two ctids in
# t_ct (saved before and after the rewrite), then its count and v read by an index scan
# and by a sequential scan, each named by its plan.
FUNCS_2094 = """
CREATE OR REPLACE FUNCTION rl_merge(t regclass) RETURNS bigint LANGUAGE plpgsql AS $$
BEGIN
    IF (SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam WHERE c.oid = t) = 'heap' THEN
        EXECUTE format('UPDATE %s SET v = v WHERE id >= 5000', t);
        RETURN 0;
    END IF;
    RETURN pgcolumnar.merge_small_groups(t);
END $$;
CREATE OR REPLACE FUNCTION rl_by_index(t regclass, k int) RETURNS text LANGUAGE plpgsql
    SET enable_seqscan = off SET enable_bitmapscan = off SET pgcolumnar.enable_custom_scan = off AS $$
DECLARE p text := ''; l text; r text;
BEGIN
    FOR l IN EXECUTE format('EXPLAIN (COSTS OFF) SELECT count(*), min(v) FROM %s WHERE id = %s', t, k) LOOP p := p || l || ' '; END LOOP;
    EXECUTE format('SELECT count(*) || '':'' || coalesce(min(v), -1) FROM %s WHERE id = %s', t, k) INTO r;
    RETURN CASE WHEN p LIKE '%Index Scan%' THEN 'index' ELSE 'not an index scan' END || ':' || r;
END $$;
CREATE OR REPLACE FUNCTION rl_by_seq(t regclass, k int) RETURNS text LANGUAGE plpgsql
    SET enable_indexscan = off SET enable_indexonlyscan = off SET enable_bitmapscan = off AS $$
DECLARE p text := ''; l text; r text;
BEGIN
    FOR l IN EXECUTE format('EXPLAIN (COSTS OFF) SELECT count(*), min(v) FROM %s WHERE id = %s', t, k) LOOP p := p || l || ' '; END LOOP;
    EXECUTE format('SELECT count(*) || '':'' || coalesce(min(v), -1) FROM %s WHERE id = %s', t, k) INTO r;
    RETURN CASE WHEN p NOT LIKE '%Index%' THEN 'seq' ELSE 'not a seq scan' END || ':' || r;
END $$;
CREATE OR REPLACE FUNCTION rl_agree(t regclass, k int) RETURNS text LANGUAGE plpgsql AS $$
DECLARE m text;
BEGIN
    EXECUTE format('SELECT CASE count(DISTINCT c) WHEN 2 THEN ''moved'' ELSE ''not moved'' END FROM %s', t::text || '_ct') INTO m;
    RETURN m || '|' || rl_by_index(t, k) || '|' || rl_by_seq(t, k);
END $$;"""
PART2 = "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FILTER (WHERE id IN (1, 2500)) || '|' || count(*) FROM {t}"
PART0 = "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FILTER (WHERE id IN (0, 5000)) || '|' || count(*) FROM {t}"
UPSR = "WITH r AS (INSERT INTO {t} VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;"
UPS5000 = "WITH r AS (INSERT INTO {t} AS x VALUES (5000, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;"
MRG = "MERGE INTO {t} x USING (VALUES (1, 5)) s(id, v) ON x.id = s.id WHEN MATCHED THEN UPDATE SET v = x.v + s.v"
UPS2 = "WITH r AS (INSERT INTO {t} VALUES (1, 10), (2500, 25) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r;"
UPS0 = "WITH r AS (INSERT INTO {t} VALUES (0, 5), (5000, 50) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r;"
LT3 = "BEGIN; SET LOCAL lock_timeout = '3s';"
RWMOVE = ["CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 1", "DELETE FROM {t} WHERE id BETWEEN 2 AND 900",
          "SELECT rl_rewrite('{t}')", "INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1"]

MODES = ["KEY_SHARE", "SHARE", "NO_KEY_UPDATE", "UPDATE"]
MX_HEAP = ("KEY_SHARE/KEY_SHARE:ok,KEY_SHARE/SHARE:ok,KEY_SHARE/NO_KEY_UPDATE:ok,KEY_SHARE/UPDATE:55P03,"
           "SHARE/KEY_SHARE:ok,SHARE/SHARE:ok,SHARE/NO_KEY_UPDATE:55P03,SHARE/UPDATE:55P03,"
           "NO_KEY_UPDATE/KEY_SHARE:ok,NO_KEY_UPDATE/SHARE:55P03,NO_KEY_UPDATE/NO_KEY_UPDATE:55P03,"
           "NO_KEY_UPDATE/UPDATE:55P03,UPDATE/KEY_SHARE:55P03,UPDATE/SHARE:55P03,UPDATE/NO_KEY_UPDATE:55P03,"
           "UPDATE/UPDATE:55P03;row2:ok")

# (name, heap expects, pgcolumnar expects, kind, b's SQL, b's end, a's SQL, options)
# options: pre (a, before b), post (a, after b ends), row, c (commits after b)
ARMS = [
    ("FOR UPDATE of row 1 waits for an open FOR UPDATE of row 1 and is granted when it rolls back",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "", f"{LK} FOR UPDATE;", "ROLLBACK", f"{LK} FOR UPDATE;", {}),
    ("FOR UPDATE of row 2 does not wait for an open FOR UPDATE of row 1 in the same row group",
     "none|ok:0|1:0", "none|ok:0|1:0", "", f"{LK} FOR UPDATE;", "ROLLBACK",
     "SELECT v FROM {t} WHERE id = 2 FOR UPDATE;", {}),
    ("FOR UPDATE NOWAIT of a row another session holds fails at once with 55P03",
     "none|55P03|1:0", "none|55P03|1:0", "", f"{LK} FOR UPDATE;", "ROLLBACK", f"{LK} FOR UPDATE NOWAIT;", {}),
    ("FOR UPDATE SKIP LOCKED skips the row another session holds and returns the others",
     "none|ok:2,3|1:0", "none|ok:2,3|1:0", "", f"{LK} FOR UPDATE;", "ROLLBACK",
     "SELECT string_agg(id::text, ',' ORDER BY id) FROM (SELECT id FROM {t} WHERE id IN (1, 2, 3) FOR UPDATE SKIP LOCKED) s;",
     {}),
    ("FOR UPDATE SKIP LOCKED returns all 2500 rows another session does not hold, while it holds 500 others",
     "none|ok:2500|1:0", "none|ok:2500|1:0", "", "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id <= 500 FOR UPDATE) s;", "ROLLBACK",
     "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id > 500 FOR UPDATE SKIP LOCKED) s;", {}),
    ("FOR KEY SHARE does not wait for an open FOR NO KEY UPDATE",
     "none|ok:0|1:0", "none|ok:0|1:0", "", f"{LK} FOR NO KEY UPDATE;", "ROLLBACK", f"{LK} FOR KEY SHARE;", {}),
    ("FOR UPDATE waits for an open DELETE of the row and returns nothing once it commits",
     "waits|ok|0:-1", "waits|ok|0:-1", "", "DELETE FROM {t} WHERE id = 1;", "COMMIT", f"{LK} FOR UPDATE;", {}),
    ("FOR UPDATE waits for an open UPDATE of the row and, once it rolls back, returns the old row",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "", U1, "ROLLBACK", f"{LK} FOR UPDATE;", {}),
    ("READ COMMITTED FOR UPDATE waiting for an UPDATE that commits gets the new row, as on heap",
     "waits|ok:5|1:5", "waits|ok:5|1:5", "", U1, "COMMIT", f"{LK} FOR UPDATE;", {}),
    # the second statement's flush must keep the first one's UPDATE kind (#2095, step 3);
    # since #2425 the READ COMMITTED lock follows the UPDATE to the new version
    ("FOR UPDATE waiting for a transaction that updated the row, then deleted another row of its group, gets the new row, as on heap",
     "waits|ok:5|1:5", "waits|ok:5|1:5", "", [U1, "DELETE FROM {t} WHERE id = 2;"], "COMMIT", f"{LK} FOR UPDATE;", {}),
    ("REPEATABLE READ FOR UPDATE waiting for an UPDATE that commits fails with 40001",
     "waits|40001|1:5", "waits|40001|1:5", "", U1, "COMMIT", f"{LK} FOR UPDATE;",
     {"pre": RR, "post": "ROLLBACK;"}),
    ("pg_advisory_unlock_all() leaves a row lock held",
     "none|55P03|1:0", "none|55P03|1:0", "", f"{LK} FOR UPDATE; SELECT pg_advisory_unlock_all();", "ROLLBACK",
     f"{LK} FOR UPDATE NOWAIT;", {}),
    # savepoints
    ("a row lock taken in a savepoint that rolled back is released",
     "none|ok:0|1:0", "none|ok:0|1:0", "", f"SAVEPOINT s; {LK} FOR UPDATE; ROLLBACK TO s;", "ROLLBACK",
     f"{LK} FOR UPDATE NOWAIT;", {}),
    ("FOR SHARE does not wait for an UPDATE rolled back to a savepoint in a transaction still open",
     "none|ok:0|1:0", "none|ok:0|1:0", "", f"SAVEPOINT s; {U1} ROLLBACK TO s;", "COMMIT", f"{LK} FOR SHARE;", {}),
    ("FOR SHARE waits for an UPDATE in a released savepoint until its transaction rolls back",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "", f"SAVEPOINT s; {U1} RELEASE s;", "ROLLBACK", f"{LK} FOR SHARE;", {}),
    ("FOR SHARE waiting for an UPDATE in a released savepoint gets the new row once it commits, as on heap",
     "waits|ok:5|1:5", "waits|ok:5|1:5", "", f"SAVEPOINT s; {U1} RELEASE s;", "COMMIT", f"{LK} FOR SHARE;", {}),
    # key and non-key updates
    ("FOR KEY SHARE does not wait for an open UPDATE that sets the key to itself",
     "none|ok:0|1:0", "none|ok:0|1:0", "", "UPDATE {t} SET id = id WHERE id = 1;", "ROLLBACK",
     f"{LK} FOR KEY SHARE;", {}),
    ("FOR KEY SHARE does not wait for an open UPDATE of a non-key column",
     "none|ok:0|1:0", "none|ok:0|1:0", "", U1, "ROLLBACK", f"{LK} FOR KEY SHARE;", {}),
    ("FOR KEY SHARE waits for an open UPDATE of the key",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "", "UPDATE {t} SET id = 9000 WHERE id = 1;", "ROLLBACK",
     f"{LK} FOR KEY SHARE;", {}),
    ("FOR KEY SHARE waits for an open UPDATE whose BEFORE trigger changes the key",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "keytrig", "UPDATE {t} SET v = 42 WHERE id = 1;", "ROLLBACK",
     f"{LK} FOR KEY SHARE;", {}),
    # b's backend fetches row 1 of the first storage, truncates and reloads, so the same
    # row number now holds key 2, then changes that row's key to 1, the old row's key
    ("FOR KEY SHARE waits for an open key UPDATE after TRUNCATE and a reload in the same backend",
     "waits|ok:1|1:0", "waits|ok:1|1:0", "",
     # one execute per statement, as psql sends them: TRUNCATE and the reload commit
     # before the key UPDATE's transaction opens
     ["UPDATE {t} SET v = v WHERE id = 1;", "COMMIT", "TRUNCATE {t}", "INSERT INTO {t} SELECT g, 0 FROM generate_series(2, 3001) g",
      "BEGIN", "UPDATE {t} SET id = 1 WHERE id = 2;"],
     "ROLLBACK", "SELECT count(*) FROM (SELECT 1 FROM {t} WHERE id = 2 FOR KEY SHARE) s;", {"row": ROW2}),
    # ON CONFLICT DO UPDATE
    ("ON CONFLICT DO UPDATE updates the conflicting row",
     "none|ok|1:10", "none|ok|1:10", "", NOP, "COMMIT", UPS, {}),
    ("ON CONFLICT DO UPDATE with the same key twice in one command fails with 21000, the row still buffered",
     "none|21000|0:-1", "none|21000|0:-1", "", NOP, "COMMIT",
     "INSERT INTO {t} VALUES (5000, 1), (5000, 2) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;", {"row": ROW5000}),
    ("ON CONFLICT DO UPDATE with the same key twice in one command fails with 21000, the row already flushed",
     "none|21000|0:-1", "none|21000|0:-1", "", NOP, "COMMIT",
     "INSERT INTO {t} SELECT * FROM (SELECT g, 0 FROM generate_series(5000, 5999) g UNION ALL SELECT 5000, 1) s ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;",
     {"row": ROW5000}),
    ("an AFTER ROW trigger's ON CONFLICT DO UPDATE updates a row its outer statement inserted",
     "none|ok|1:77", "none|ok|1:77", "afterins", NOP, "COMMIT", "INSERT INTO {t} VALUES (7000, 0), (7001, 0);",
     {"row": ROW7000}),
    # the trigger's statement scans the table first, which flushes the outer rows into a
    # group created under the trigger command's cid (M1's cmin mutant)
    ("an AFTER ROW trigger whose statement scans the table first, then updates with ON CONFLICT a row its outer statement inserted",
     "none|ok|1:77", "none|ok|1:77", "afterscan", NOP, "COMMIT", "INSERT INTO {t} VALUES (7000, 0), (7001, 0);",
     {"row": ROW7000}),
    # B3. On main, a already waits here, on b's xid through the speculative insert's
    # index check, and then fails with 0A000. So only "ok|1:10" tests the design.
    ("ON CONFLICT DO UPDATE waits for an open UPDATE of the conflicting row and applies its values once it commits",
     "waits|ok|1:10", "waits|ok|1:10", "", U1, "COMMIT", UPS, {}),
    # step 6 review G2 and G3, and item 5 (section 6a)
    ("at REPEATABLE READ, ON CONFLICT DO UPDATE that waits for an open UPDATE of the conflicting row fails with 40001 once it commits",
     "waits|40001|1:5", "waits|40001|1:5", "", U1, "COMMIT", UPS, {"pre": "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM {t};", "post": "ROLLBACK"}),
    ("at REPEATABLE READ, ON CONFLICT DO UPDATE that waits for an open INSERT of the conflicting key fails with 40001 once it commits",
     "waits|40001|1:7", "waits|40001|1:7", "", "INSERT INTO {t} VALUES (5000, 7);", "COMMIT",
     "INSERT INTO {t} VALUES (5000, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v;",
     {"pre": "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM {t};", "post": "ROLLBACK", "row": ROW5000}),
    ("at REPEATABLE READ, ON CONFLICT DO NOTHING that waits for an open UPDATE of the conflicting row fails with 40001 once it commits",
     "waits|40001|1:5", "waits|40001|1:5", "", U1, "COMMIT", "INSERT INTO {t} VALUES (1, 10) ON CONFLICT (id) DO NOTHING;", {"pre": "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM {t};", "post": "ROLLBACK"}),
    ("ON CONFLICT DO UPDATE RETURNING (xmax = 0) reports an updated row as not inserted and a new row as inserted",
     "none|ok:1:false,5000:true|1:10", "none|ok:1:false,5000:true|1:10", "", "SELECT 1;", "COMMIT", "WITH r AS (INSERT INTO {t} VALUES (1, 10), (5000, 1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, (xmax = 0) AS ins) SELECT string_agg(id || ':' || ins, ',' ORDER BY id) FROM r;", {}),
    ("an UPDATE after FOR UPDATE of the same row in the same transaction returns its new version with a nonzero xmax",
     "none|ok:false|1:7", "none|ok:false|1:7", "", "SELECT 1;", "COMMIT", "WITH r AS (UPDATE {t} SET v = 7 WHERE id = 1 RETURNING (xmax = 0) AS z) SELECT string_agg(z::text, ',') FROM r;", {"pre": "BEGIN; SELECT v FROM {t} WHERE id = 1 FOR UPDATE", "post": "COMMIT"}),
    ("a plain UPDATE returns its new version with xmax 0",
     "none|ok:true|1:7", "none|ok:true|1:7", "", "SELECT 1;", "COMMIT", "WITH r AS (UPDATE {t} SET v = 7 WHERE id = 1 RETURNING (xmax = 0) AS z) SELECT string_agg(z::text, ',') FROM r;", {}),
    # step 6 item 3: BEFORE ROW triggers
    ("a self-join UPDATE ... FROM that reaches a row twice, on a table with a BEFORE ROW UPDATE trigger, updates it once",
     "none|ok|1:101", "none|ok|1:101", "trig", "SELECT 1;", "COMMIT", "UPDATE {t} t SET v = t.v + 1 FROM (VALUES (1), (1)) s(x) WHERE t.id = s.x;", {}),
    ("a self-join UPDATE ... FROM whose BEFORE ROW trigger writes a log row updates the row once, though the trigger advanced the command",
     "none|ok|1:1", "none|ok|1:1", "triglog", "SELECT 1;", "COMMIT", "UPDATE {t} t SET v = t.v + 1 FROM (VALUES (1), (1)) s(x) WHERE t.id = s.x;", {}),
    ("an UPDATE whose BEFORE ROW trigger updated a later row of the same statement fails with 27000 when it reaches that row",
     "none|27000|1:0,2:0", "none|27000|1:0,2:0", "trigupd", "SELECT 1;", "COMMIT", "UPDATE {t} SET v = v + 1 WHERE id IN (1, 2);",
     {"row": "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM {t} WHERE id IN (1, 2)"}),
    # DEF-1: the follow's writer aborts (step 5 review of 15fe279d)
    ("DEF-1: a FOR KEY SHARE that follows to a new version whose writer rolls back is granted the row, as heap",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "", "UPDATE {t} SET v = 5 WHERE id = 1; SELECT v FROM {t} WHERE id = 1 FOR UPDATE;", "ROLLBACK",
     "SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE;", {"pre": "BEGIN", "post": "ROLLBACK"}),
    ("DEF-1: a FOR KEY SHARE that follows to a new version whose writer rolls back to a savepoint is granted the row, as heap",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "", "SAVEPOINT s; UPDATE {t} SET v = 5 WHERE id = 1; SELECT v FROM {t} WHERE id = 1 FOR UPDATE;", "ROLLBACK TO s; SELECT pg_sleep(1); COMMIT",
     "SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE;", {"pre": "BEGIN", "post": "ROLLBACK"}),
    ("DEF-1: a child INSERT whose foreign-key check follows to a new version whose writer rolls back succeeds, as heap",
     "waits|ok|1", "waits|ok|1", "fk", "UPDATE {t} SET v = 5 WHERE id = 1; SELECT v FROM {t} WHERE id = 1 FOR UPDATE;", "ROLLBACK",
     "INSERT INTO {t}_c VALUES (1);", {"row": "SELECT count(*)::text FROM {t}_c"}),
    ("DEF-1: a child INSERT whose foreign-key check follows to a new version whose writer rolls back to a savepoint succeeds, as heap",
     "waits|ok|1", "waits|ok|1", "fk", "SAVEPOINT s; UPDATE {t} SET v = 5 WHERE id = 1; SELECT v FROM {t} WHERE id = 1 FOR UPDATE;", "ROLLBACK TO s; SELECT pg_sleep(1); COMMIT",
     "INSERT INTO {t}_c VALUES (1);", {"row": "SELECT count(*)::text FROM {t}_c"}),
    # G1: the cascade's crosscheck, with both sides columnar (#2462, #2463)
    ("G1: at REPEATABLE READ, ON DELETE CASCADE from a columnar parent fails with 40001 on a columnar child row committed after the snapshot, as heap",
     "none|40001|2", "none|40001|2", "fkcasc", "SELECT 1;", "COMMIT", "DELETE FROM {t} WHERE id = 1;",
     {"pre": "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT count(*) FROM {t}_c;", "post": "ROLLBACK", "row": "SELECT count(*)::text FROM {t}_c WHERE pid = 1",
      "c": "INSERT INTO {t}_c VALUES (1);"}),
    # NOWAIT and SKIP LOCKED against an in-progress writer
    ("FOR UPDATE NOWAIT of a row an open UPDATE changed fails with 55P03",
     "none|55P03|1:0", "none|55P03|1:0", "", U1, "ROLLBACK", f"{LK} FOR UPDATE NOWAIT;", {}),
    ("FOR UPDATE SKIP LOCKED skips a row an open UPDATE changed",
     "none|ok:2,3|1:0", "none|ok:2,3|1:0", "", U1, "ROLLBACK", SKIP3, {}),
    ("FOR KEY SHARE NOWAIT of a row an open non-key UPDATE changed is granted",
     "none|ok:0|1:0", "none|ok:0|1:0", "", U1, "ROLLBACK", f"{LK} FOR KEY SHARE NOWAIT;", {}),
    ("FOR UPDATE NOWAIT of a row an open DELETE removed fails with 55P03",
     "none|55P03|1:0", "none|55P03|1:0", "", "DELETE FROM {t} WHERE id = 1;", "ROLLBACK", f"{LK} FOR UPDATE NOWAIT;", {}),
    ("FOR UPDATE SKIP LOCKED skips a row an open DELETE removed",
     "none|ok:2,3|1:0", "none|ok:2,3|1:0", "", "DELETE FROM {t} WHERE id = 1;", "ROLLBACK", SKIP3, {}),
    ("FOR KEY SHARE NOWAIT of a row an open DELETE removed fails with 55P03",
     "none|55P03|1:0", "none|55P03|1:0", "", "DELETE FROM {t} WHERE id = 1;", "ROLLBACK", f"{LK} FOR KEY SHARE NOWAIT;", {}),
    # B2: a job an open UPDATE moves to another partition is skipped, and survives
    ("FOR UPDATE SKIP LOCKED skips a job an open UPDATE is moving to another partition, and the job survives the move",
     "none|ok:2|1:0", "none|ok:2|1:0", "part", "UPDATE {t} SET id = 9001 WHERE id = 1;", "COMMIT",
     "SELECT string_agg(id::text, ',' ORDER BY id) FROM (SELECT id FROM {t} WHERE id IN (1, 2, 9001) FOR UPDATE SKIP LOCKED) s;",
     {"row": "SELECT count(*) || ':' || coalesce(min(v), -1) FROM {t} WHERE id = 9001"}),
    # BEFORE ROW triggers (#2098)
    ("an UPDATE of a table with a BEFORE ROW UPDATE trigger runs the trigger",
     "none|ok|1:103", "none|ok|1:103", "trig", NOP, "COMMIT", "UPDATE {t} SET v = 3 WHERE id = 1;", {}),
    ("a DELETE from a table with a BEFORE ROW DELETE trigger deletes the row",
     "none|ok|0:-1", "none|ok|0:-1", "trig", NOP, "COMMIT", "DELETE FROM {t} WHERE id = 1;", {}),
    # foreign keys that refer to a columnar table (#2096)
    ("a foreign key can refer to the table",
     "none|ok|1:0", "none|ok|1:0", "", NOP, "COMMIT", "CREATE TABLE {t}_x (pid int REFERENCES {t} (id));", {}),
    ("a child row that refers to no parent row fails with 23503",
     "none|23503|1:0", "none|23503|1:0", "fk", NOP, "COMMIT", "INSERT INTO {t}_c VALUES (99999);", {}),
    ("a DELETE of a parent row that a child refers to fails with 23503",
     "none|23503|1:0", "none|23503|1:0", "fk", NOP, "COMMIT", "DELETE FROM {t} WHERE id = 1;",
     {"pre": "INSERT INTO {t}_c VALUES (1);"}),
    ("a DELETE of a parent row waits for an open child insert and succeeds when it rolls back",
     "waits|ok|0:-1", "waits|ok|0:-1", "fk", "INSERT INTO {t}_c VALUES (1);", "ROLLBACK",
     "DELETE FROM {t} WHERE id = 1;", {}),
    ("a DELETE of a parent row waits for an open child insert and fails with 23503 when it commits",
     "waits|23503|1:0", "waits|23503|1:0", "fk", "INSERT INTO {t}_c VALUES (1);", "COMMIT",
     "DELETE FROM {t} WHERE id = 1;", {}),
    ("a child insert waits for an open DELETE of its parent and fails with 23503 when it commits",
     "waits|23503|0:-1", "waits|23503|0:-1", "fk", "DELETE FROM {t} WHERE id = 1;", "COMMIT",
     "INSERT INTO {t}_c VALUES (1);", {}),
    ("a child insert does not wait for an open non-key UPDATE of its parent",
     "none|ok|1:5", "none|ok|1:5", "fk", U1, "COMMIT", "INSERT INTO {t}_c VALUES (1);", {}),
    ("a child insert waits for an open key UPDATE of its parent and succeeds when it rolls back",
     "waits|ok|1:0", "waits|ok|1:0", "fk", "UPDATE {t} SET id = 9000 WHERE id = 1;", "ROLLBACK",
     "INSERT INTO {t}_c VALUES (1);", {}),
    # K1: b inserts a child and stays open; c updates a non-key column of row 1 and
    # commits; a deletes the parent's new version
    ("a DELETE of a parent's new version waits for a child insert that locked the old one, and fails with 23503 when it commits",
     "waits|23503|1:5", "waits|23503|1:5", "fk", "INSERT INTO {t}_c VALUES (1);", "COMMIT",
     "DELETE FROM {t} WHERE id = 1;", {"c": U1}),
    ("a DELETE of a parent's version two updates on waits for a child insert that locked the first, and fails with 23503 when it commits",
     "waits|23503|1:6", "waits|23503|1:6", "fk", "INSERT INTO {t}_c VALUES (1);", "COMMIT",
     "DELETE FROM {t} WHERE id = 1;", {"c": [U1, "UPDATE {t} SET v = 6 WHERE id = 1;"]}),
    # K1 with a lock-only locker: b's FOR KEY SHARE gets it an xid; c's non-key UPDATE
    # commits; a's DELETE or key UPDATE of the new version waits for b
    ("a DELETE of a row's new version waits for a FOR KEY SHARE on the old one, and deletes it when that rolls back",
     "waits|ok|0:-1", "waits|ok|0:-1", "", f"{LK} FOR KEY SHARE;", "ROLLBACK", "DELETE FROM {t} WHERE id = 1;", {"c": U1}),
    ("a key UPDATE of a row's new version waits for a FOR KEY SHARE on the old one, and moves it when that rolls back",
     "waits|ok|0:-1", "waits|ok|0:-1", "", f"{LK} FOR KEY SHARE;", "ROLLBACK", "UPDATE {t} SET id = 9001 WHERE id = 1;",
     {"c": U1}),
    # the second UPDATE carries the record the first one wrote (section 6)
    ("a DELETE of a row's version two committed updates on waits for a FOR KEY SHARE on the first, and deletes it when that rolls back",
     "waits|ok|0:-1", "waits|ok|0:-1", "", f"{LK} FOR KEY SHARE;", "ROLLBACK", "DELETE FROM {t} WHERE id = 1;",
     {"c": [U1, "UPDATE {t} SET v = 6 WHERE id = 1;"]}),
    # K1 is per row
    ("a DELETE of another parent row does not wait for an open child insert",
     "none|ok|0:-1", "none|ok|0:-1", "fk", "INSERT INTO {t}_c VALUES (1);", "ROLLBACK", "DELETE FROM {t} WHERE id = 2;",
     {"row": ROW2}),
    ("a DELETE of another parent row does not wait for an open child insert after its parent was updated",
     "none|ok|0:-1", "none|ok|0:-1", "fk", "INSERT INTO {t}_c VALUES (1);", "ROLLBACK", "DELETE FROM {t} WHERE id = 2;",
     {"row": ROW2, "c": U1}),
    # a row moved to another partition (B2)
    ("FOR UPDATE waiting for an UPDATE that moves the row to another partition fails with 40001 once it commits",
     "waits|40001|0:-1", "waits|40001|0:-1", "part", "UPDATE {t} SET id = 9001 WHERE id = 1;", "COMMIT",
     f"{LK} FOR UPDATE;", {}),
    ("a child insert waiting for an UPDATE that moves its parent to another partition fails with 40001, not 23503",
     "waits|40001|0:-1", "waits|40001|0:-1", "part", "UPDATE {t} SET id = 9001 WHERE id = 1;", "COMMIT",
     "INSERT INTO {t}_c VALUES (1);", {}),
    # G5: a foreign key to a partitioned parent with columnar partitions
    ("G5: a child insert referencing a row of a partitioned parent with columnar partitions succeeds",
     "none|ok|1", "none|ok|1", "part", "SELECT 1;", "COMMIT",
     "INSERT INTO {t}_c VALUES (2500);", {"row": "SELECT count(*)::text FROM {t}_c WHERE pid = 2500"}),
    ("G5: a child insert waits for an open DELETE of its parent row in a columnar partition and fails with 23503 once it commits",
     "waits|23503|0", "waits|23503|0", "part", "DELETE FROM {t} WHERE id = 2500;", "COMMIT",
     "INSERT INTO {t}_c VALUES (2500);", {"row": "SELECT count(*)::text FROM {t}_c WHERE pid = 2500"}),
    ("G5: a child insert waits for an open DELETE of its parent row in a columnar partition and succeeds once it rolls back",
     "waits|ok|1", "waits|ok|1", "part", "DELETE FROM {t} WHERE id = 2500;", "ROLLBACK",
     "INSERT INTO {t}_c VALUES (2500);", {"row": "SELECT count(*)::text FROM {t}_c WHERE pid = 2500"}),
    ("G5: DETACH PARTITION of a columnar partition holding a referenced row fails with 23503",
     "none|23503|1", "none|23503|1", "part", "SELECT 1;", "COMMIT",
     "ALTER TABLE {t} DETACH PARTITION {t}_2;", {"pre": "INSERT INTO {t}_c VALUES (2500);", "row": "SELECT count(*)::text FROM {t}_c WHERE pid = 2500"}),
    # an online rewrite that moved the row (B1's second face). A REPEATABLE READ or
    # SERIALIZABLE FOR KEY SHARE, and so a foreign-key check, follows the rewrite's map
    # and returns the row a's snapshot sees, as heap's control behind a non-key UPDATE
    # (#2523). rl_moved's "moved": t_ct holds row 1's ctid before and after the rewrite.
] + [
    arm
    for iso in ("REPEATABLE READ", "SERIALIZABLE")
    for arm in (
        (f"at {iso}, a child INSERT after a committed rewrite moved its parent row succeeds, as heap's control, a committed non-key UPDATE, does",
         "none|ok|1:0:moved", "none|ok|1:0:moved", "fk", "SELECT 1;", "COMMIT", "INSERT INTO {t}_c VALUES (1);",
         {"pre": f"BEGIN ISOLATION LEVEL {iso}; SELECT count(*) FROM {{t}};", "post": "ROLLBACK", "row": "SELECT rl_moved('{t}')", "c": RWMOVE}),
        (f"at {iso}, FOR KEY SHARE of a row a committed rewrite moved returns the row, as heap's control, a committed non-key UPDATE, does",
         "none|ok:0|1:0:moved", "none|ok:0|1:0:moved", "", "SELECT 1;", "COMMIT", f"{LK} FOR KEY SHARE;",
         {"pre": f"BEGIN ISOLATION LEVEL {iso}; SELECT count(*) FROM {{t}};", "post": "ROLLBACK", "row": "SELECT rl_moved('{t}')", "c": RWMOVE}),
    )
] + [
    ("FOR UPDATE waiting for an open rewrite that moved the row gets the moved row once it commits, as on heap",
     "waits|ok:0|1:0", "waits|ok:0|1:0", "", "DELETE FROM {t} WHERE id BETWEEN 2 AND 900; SELECT rl_rewrite('{t}');",
     "COMMIT", f"{LK} FOR UPDATE;", {}),
    # #2094: INSERT ... ON CONFLICT DO UPDATE, the acceptance arms. A count from
    # RETURNING stands for the command tag: 1 for INSERT 0 1, 0 for INSERT 0 0.
    # 1. partitions
    ("#2094: ON CONFLICT DO UPDATE through a partitioned table updates the conflicting row in each columnar partition",
     "none|ok:1:10,2500:25|1:10,2500:25|3000", "none|ok:1:10,2500:25|1:10,2500:25|3000", "part", NOP, "COMMIT", UPS2,
     {"row": PART2}),
    ("#2094: ON CONFLICT DO UPDATE through a partitioned table inserts the rows that conflict with nothing, in each columnar partition",
     "none|ok:0:5,5000:50|0:5,5000:50|3002", "none|ok:0:5,5000:50|0:5,5000:50|3002", "part", NOP, "COMMIT", UPS0,
     {"row": PART0}),
    ("#2094: ON CONFLICT DO UPDATE through a table with a heap and a columnar partition updates the conflicting row in each",
     "none|ok:1:10,2500:25|1:10,2500:25|3000", "none|ok:1:10,2500:25|1:10,2500:25|3000", "mixpart", NOP, "COMMIT", UPS2,
     {"row": PART2}),
    ("#2094: ON CONFLICT DO UPDATE through a table with a heap and a columnar partition inserts the rows that conflict with nothing, in each",
     "none|ok:0:5,5000:50|0:5,5000:50|3002", "none|ok:0:5,5000:50|0:5,5000:50|3002", "mixpart", NOP, "COMMIT", UPS0,
     {"row": PART0}),
    # 2. DO UPDATE ... WHERE
    ("#2094: ON CONFLICT DO UPDATE ... WHERE, true for the conflicting row, updates it from EXCLUDED and the row's own columns",
     "none|ok:1:11|1:11", "none|ok:1:11|1:11", "", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v + x.v + 1 WHERE EXCLUDED.v > x.v AND x.id = 1 RETURNING v) SELECT count(*) || ':' || coalesce(min(v), -1) FROM r;",
     {}),
    ("#2094: ON CONFLICT DO UPDATE ... WHERE, false for the conflicting row, inserts nothing and leaves the row unchanged",
     "none|ok:0:-1|1:0", "none|ok:0:-1|1:0", "", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v WHERE x.v > EXCLUDED.v AND x.id = 1 RETURNING v) SELECT count(*) || ':' || coalesce(min(v), -1) FROM r;",
     {}),
    # 3. the arbiter named by its constraint, by an expression index, by a partial index
    ("#2094: ON CONFLICT ON CONSTRAINT the primary key DO UPDATE updates the conflicting row",
     "none|ok:1:10|1:10", "none|ok:1:10|1:10", "", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} VALUES (1, 10) ON CONFLICT ON CONSTRAINT {t}_pkey DO UPDATE SET v = EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;",
     {}),
    ("#2094: ON CONFLICT ((lower(k))) DO UPDATE on a unique expression index updates the row whose key differs only in case",
     "none|ok:1:1:10|1:1:10:k1", "none|ok:1:1:10|1:1:10:k1", "lowerk", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} VALUES (9001, 10, 'k1') ON CONFLICT ((lower(k))) DO UPDATE SET v = EXCLUDED.v, k = EXCLUDED.k RETURNING id, v) SELECT count(*) || ':' || min(id) || ':' || min(v) FROM r;",
     {"row": "SELECT count(*) || ':' || min(id) || ':' || min(v) || ':' || min(k) FROM {t} WHERE lower(k) = 'k1'"}),
    ("#2094: ON CONFLICT (k) WHERE <the partial unique index's predicate> DO UPDATE updates the conflicting row",
     "none|ok:1:1:10|1:1:10", "none|ok:1:1:10|1:1:10", "partk", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} VALUES (9001, 10, 'K1') ON CONFLICT (k) WHERE v >= 0 DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT count(*) || ':' || min(id) || ':' || min(v) FROM r;",
     {"row": "SELECT count(*) || ':' || min(id) || ':' || min(v) FROM {t} WHERE k = 'K1'"}),
    ("#2094: ON CONFLICT (k) WHERE <the partial unique index's predicate> inserts a row outside the predicate beside the row with its key",
     "none|ok:1:9002:-1|2:2:-1", "none|ok:1:9002:-1|2:2:-1", "partk", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} VALUES (9002, -1, 'K2') ON CONFLICT (k) WHERE v >= 0 DO UPDATE SET v = EXCLUDED.v RETURNING id, v) SELECT count(*) || ':' || min(id) || ':' || min(v) FROM r;",
     {"row": "SELECT count(*) || ':' || min(id) || ':' || min(v) FROM {t} WHERE k = 'K2'"}),
    # 4. a conflicting row a committed online rewrite moved (c rewrites and commits before a)
    ("#2094: ON CONFLICT DO UPDATE of a row a committed compact_rewrite moved updates it once, and an index scan and a sequential scan agree",
     "none|ok:1:10|moved|index:1:10|seq:1:10", "none|ok:1:10|moved|index:1:10|seq:1:10", "", NOP, "COMMIT", UPSR,
     {"row": "SELECT rl_agree('{t}', 1)",
      "c": ["CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 1", "DELETE FROM {t} WHERE id BETWEEN 2 AND 900",
            "SELECT rl_rewrite('{t}')", "INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 1"]}),
    ("#2094: ON CONFLICT DO UPDATE of a row a committed merge_small_groups moved updates it once, and an index scan and a sequential scan agree",
     "none|ok:1:10|moved|index:1:10|seq:1:10", "none|ok:1:10|moved|index:1:10|seq:1:10", "", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} VALUES (5000, 10) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;",
     {"row": "SELECT rl_agree('{t}', 5000)",
      "c": ["INSERT INTO {t} SELECT g, 0 FROM generate_series(5000, 5299) g", "INSERT INTO {t} SELECT g, 0 FROM generate_series(5300, 5599) g",
            "INSERT INTO {t} SELECT g, 0 FROM generate_series(5600, 5899) g", "CREATE TABLE {t}_ct AS SELECT ctid AS c FROM {t} WHERE id = 5000",
            "VACUUM {t}", "SELECT rl_merge('{t}')", "INSERT INTO {t}_ct SELECT ctid FROM {t} WHERE id = 5000"]}),
    # 5. the conflicting row buffered, or flushed: an INSERT writes its row group when
    # its statement ends (the premise below), so only the writable CTE meets a buffered row
    ("#2094: ON CONFLICT DO UPDATE meeting the row a writable CTE of the same statement inserted, still buffered, fails with 21000",
     "none|21000|0:-1", "none|21000|0:-1", "", NOP, "COMMIT",
     "WITH i AS (INSERT INTO {t} VALUES (5000, 1) RETURNING id) INSERT INTO {t} AS x SELECT id, 10 FROM i ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v;",
     {"row": ROW5000}),
    ("#2094: ON CONFLICT DO UPDATE of the row an earlier statement of the same transaction inserted updates it",
     "none|ok:1:11|1:11", "none|ok:1:11|1:11", "", NOP, "COMMIT", UPS5000,
     {"pre": "BEGIN; INSERT INTO {t} VALUES (5000, 1);", "post": "COMMIT;", "row": ROW5000}),
    ("#2094: ON CONFLICT DO UPDATE of the transaction's own row after a read of the table updates it",
     "none|ok:1:11|1:11", "none|ok:1:11|1:11", "", NOP, "COMMIT", UPS5000,
     {"pre": "BEGIN; INSERT INTO {t} VALUES (5000, 1); SELECT count(*) FROM {t};", "post": "COMMIT;", "row": ROW5000}),
    ("#2094: ON CONFLICT DO UPDATE of a row another transaction inserted and committed updates it",
     "none|ok:1:11|1:11", "none|ok:1:11|1:11", "", NOP, "COMMIT", UPS5000,
     {"row": ROW5000, "c": "INSERT INTO {t} VALUES (5000, 1);"}),
    # 6. MERGE and an upsert on the same row in one transaction
    ("#2094: MERGE ... WHEN MATCHED UPDATE, then ON CONFLICT DO UPDATE of the same row in the same transaction, applies both",
     "none|ok:1:15|1:15", "none|ok:1:15|1:15", "", NOP, "COMMIT",
     "WITH r AS (INSERT INTO {t} AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v RETURNING v) SELECT count(*) || ':' || min(v) FROM r;",
     {"pre": f"BEGIN; {MRG};", "post": "COMMIT;"}),
    ("#2094: ON CONFLICT DO UPDATE, then MERGE ... WHEN MATCHED UPDATE of the same row in the same transaction, applies both",
     "none|ok|1:15", "none|ok|1:15", "", NOP, "COMMIT", f"{MRG} WHEN NOT MATCHED THEN INSERT VALUES (s.id, s.v);",
     {"pre": "BEGIN; INSERT INTO {t} AS x VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET v = x.v + EXCLUDED.v;", "post": "COMMIT;"}),
    # 7. a non-key upsert beside a FOR KEY SHARE. a also sets lock_timeout = 3 s, so an
    # upsert that blocked fails within 3 s with 55P03, besides showing as "waits".
    ("#2094: ON CONFLICT DO UPDATE of a non-key column does not wait for an open FOR KEY SHARE of the row",
     "none|ok|1:10", "none|ok|1:10", "", f"{LK} FOR KEY SHARE;", "ROLLBACK", UPS, {"pre": LT3, "post": "COMMIT;"}),
    ("#2094: ON CONFLICT DO UPDATE of a non-key column does not wait for an open child insert's foreign-key check",
     "none|ok|1:10", "none|ok|1:10", "fk", "INSERT INTO {t}_c VALUES (1);", "COMMIT", UPS, {"pre": LT3, "post": "COMMIT;"}),
    ("#2094: ON CONFLICT DO UPDATE of the key waits for an open FOR KEY SHARE of the row, and moves the row once it rolls back",
     "waits|ok|0:-1", "waits|ok|0:-1", "", f"{LK} FOR KEY SHARE;", "ROLLBACK",
     "INSERT INTO {t} VALUES (1, 10) ON CONFLICT (id) DO UPDATE SET id = EXCLUDED.id + 9000;", {"pre": LT3, "post": "COMMIT;"}),
]
K1LATE = [
    ("idle", "a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and sits idle in its transaction"),
    ("prepared", "a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and is prepared"),
]
K1LATE_EXPECT = "none|waits|23503|1:5|1"
# K1' without a foreign key (step 4c): (end, updates, name)
K1KS = [
    ("idle", 1, "a DELETE of a row's new version waits for a FOR KEY SHARE taken on the old one while the update was open"),
    ("prepared", 1, "a DELETE of a row's new version waits for a prepared FOR KEY SHARE taken on the old one while the update was open"),
    ("idle", 2, "a DELETE of a row's version two updates on waits for a FOR KEY SHARE taken on the first while the updates were open"),
]
K1KS_EXPECT = "none|waits|ok|0:-1"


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
    """3000 rows; kind fk, fkcasc, trig, keytrig, triglog, trigupd, afterins, afterscan, part,
    mixpart, lowerk or partk, as the shell's fresh()."""
    _quiet(dsn, f"DROP TABLE IF EXISTS {t}_c")
    _quiet(dsn, f"DROP TABLE IF EXISTS {t} CASCADE")
    with psycopg.connect(dsn, autocommit=True) as conn:
        if kind in ("part", "mixpart"):
            # mixpart: the first partition is always heap (#2094)
            conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) PARTITION BY RANGE (id)")
            conn.execute(f"CREATE TABLE {t}_1 PARTITION OF {t} FOR VALUES FROM (0) TO (2000) USING {'heap' if kind == 'mixpart' else am}")
            conn.execute(f"CREATE TABLE {t}_2 PARTITION OF {t} FOR VALUES FROM (2000) TO (20000) USING {am}")
        elif kind in ("lowerk", "partk"):
            # a text column k = 'K' || id, with a unique index on lower(k), or a partial one on k (#2094)
            conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int, k text) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
            conn.execute(f"INSERT INTO {t} SELECT g, 0, 'K' || g FROM generate_series(1, 3000) g")
            if kind == "lowerk":
                conn.execute(f"CREATE UNIQUE INDEX {t}_lk ON {t} ((lower(k)))")
            else:
                conn.execute(f"CREATE UNIQUE INDEX {t}_pk ON {t} (k) WHERE v >= 0")
            return
        elif kind == "nokey":
            conn.execute(f"CREATE TABLE {t} (id int, v int) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        else:
            conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
            if am == "pgcolumnar":
                conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
        if kind == "trig":
            conn.execute(f"CREATE TRIGGER {t}_t BEFORE UPDATE OR DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION rl_vtrig()")
        elif kind == "keytrig":
            conn.execute(f"CREATE TRIGGER {t}_t BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION rl_keytrig()")
        elif kind == "triglog":
            conn.execute(f"DROP TABLE IF EXISTS {t}_log")
            conn.execute(f"CREATE TABLE {t}_log (id int)")
            conn.execute(f"""CREATE FUNCTION {t}_tl() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO {t}_log VALUES (NEW.id); RETURN NEW; END $$""")
            conn.execute(f"CREATE TRIGGER {t}_t BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION {t}_tl()")
        elif kind == "fkcasc":
            # main refuses the foreign key (#2096); the shell's fresh() goes on, and so
            # does this, so one arm's fixture cannot error every test in the module
            try:
                conn.execute(f"CREATE TABLE {t}_c (pid int REFERENCES {t} (id) ON DELETE CASCADE) USING {am}")
                conn.execute(f"INSERT INTO {t}_c VALUES (1)")
            except psycopg.Error:
                pass
        elif kind == "trigupd":
            conn.execute(f"""CREATE FUNCTION {t}_tu() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN IF NEW.id = 1 THEN UPDATE {t} SET v = v + 1000 WHERE id = 2; END IF; RETURN NEW; END $$""")
            conn.execute(f"CREATE TRIGGER {t}_t BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION {t}_tu()")
        elif kind == "afterins":
            conn.execute(f"""CREATE FUNCTION {t}_ai() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO {t} VALUES (7000, 77) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v; RETURN NULL; END $$""")
            conn.execute(f"CREATE TRIGGER {t}_t AFTER INSERT ON {t} FOR EACH ROW WHEN (NEW.id = 7001) EXECUTE FUNCTION {t}_ai()")
        elif kind == "afterscan":
            conn.execute(f"""CREATE FUNCTION {t}_ai() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO {t} SELECT 7000, 77 WHERE (SELECT count(*) FROM {t}) > 0
                      ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v; RETURN NULL; END $$""")
            conn.execute(f"CREATE TRIGGER {t}_t AFTER INSERT ON {t} FOR EACH ROW WHEN (NEW.id = 7001) EXECUTE FUNCTION {t}_ai()")
    if kind in ("fk", "part"):
        _quiet(dsn, f"CREATE TABLE {t}_c (pid int REFERENCES {t} (id))")


def _err(exc):
    return exc.sqlstate or type(exc).__name__


def _outcome(cur):
    """ok, or ok:<the last row's first value>, as the shell's since()."""
    rows = cur.fetchall() if cur.description else []
    if rows and rows[-1][0] is not None and str(rows[-1][0]) != "":
        return f"ok:{rows[-1][0]}"
    return "ok"


def _watch(watch, pid, th, seconds=20):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if not th.is_alive():
            return "none"
        if watch.execute(LOCKS, (pid,)).fetchone()[0] > 0:
            return "waits"
        time.sleep(0.05)
    return "timeout"


def _run_a(a, sql, got):
    def go():
        try:
            got["a"] = _outcome(a.execute(sql))
        except psycopg.Error as exc:
            got["a"] = _err(exc)
    th = threading.Thread(target=go, daemon=True)
    th.start()
    return th


def _scenario(dsn, t, am, kind, bsql, bend, asql, opt):
    """-> "<a's wait while b is open>|<a's outcome>|<row after both>" """
    _fresh(dsn, t, am, kind)
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    th = threading.Thread(target=lambda: None)
    try:
        a.execute("SET statement_timeout = '30s'")
        b.execute("SET statement_timeout = '30s'")
        if opt.get("pre"):
            try:
                a.execute(opt["pre"].format(t=t))
            except psycopg.Error:
                pass
        bfail = ""
        try:
            b.execute("BEGIN")
            for st in (bsql if isinstance(bsql, list) else [bsql]):
                b.execute(st.format(t=t))
        except psycopg.Error as exc:
            bfail = f",b failed: {_err(exc)}"
        if opt.get("c"):
            try:
                with psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=30s") as c:
                    for st in (opt["c"] if isinstance(opt["c"], list) else [opt["c"]]):
                        c.execute(st.format(t=t))
            except psycopg.Error as exc:
                bfail += f",c failed: {_err(exc)}"
        got = {}
        th = _run_a(a, asql.format(t=t), got)
        wait = _watch(watch, a.info.backend_pid, th)
        try:
            b.execute(bend)
        except psycopg.Error as exc:
            bfail = bfail or f",b failed: {_err(exc)}"
        th.join(60)
        if th.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            return f"{wait},a never finished|no outcome{bfail}|not read"
        out = got.get("a", "no outcome")
        if opt.get("post"):
            try:
                a.execute(opt["post"])
            except psycopg.Error:
                pass
        return f"{wait}|{out}{bfail}|{_read(dsn, opt.get('row', ROW1).format(t=t))}"
    finally:
        for conn in ((a, b, watch) if not th.is_alive() else (b, watch)):
            conn.close()


def _matrix(dsn, am):
    t = f"mx_{am[0]}"
    _fresh(dsn, t, am)
    res, r2 = [], []
    with psycopg.connect(dsn, autocommit=True) as a, psycopg.connect(dsn, autocommit=True) as b:
        for h in MODES:
            for k in MODES:
                try:
                    b.execute("BEGIN")
                    b.execute(f"SELECT v FROM {t} WHERE id = 1 FOR {h.replace('_', ' ')}")
                except psycopg.Error:
                    pass
                for row, sink, mode in ((1, None, k), (2, r2, "UPDATE")):
                    try:
                        a.execute("BEGIN")
                        a.execute(f"SELECT v FROM {t} WHERE id = {row} FOR {mode.replace('_', ' ')} NOWAIT")
                        o = "ok"
                    except psycopg.Error as exc:
                        o = _err(exc)
                    a.execute("ROLLBACK")
                    if sink is None:
                        res.append(f"{h}/{k}:{o}")
                    elif o != "ok":
                        sink.append(f"{h}:{o}")
                b.execute("ROLLBACK")
    return ",".join(res) + ";row2:" + (",".join(r2) or "ok")


def _k1late(dsn, t, am, end):
    """-> "<L's wait>|<T's wait>|<T's outcome>|<row 1>|<children>" """
    _fresh(dsn, t, am, "fk")
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    c = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    th = threading.Thread(target=lambda: None)
    try:
        for s in (a, b, c):
            s.execute("SET statement_timeout = '30s'")
        c.execute("BEGIN")
        c.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        b.execute("BEGIN")
        gotb = {}
        thb = _run_a(b, f"INSERT INTO {t}_c VALUES (1)", gotb)
        lw = _watch(watch, b.info.backend_pid, thb)
        c.execute("COMMIT")
        thb.join(60)
        if end == "prepared":
            try:
                b.execute(f"PREPARE TRANSACTION 'rl_{t}'")
            except psycopg.Error:
                pass
        got = {}
        th = _run_a(a, f"DELETE FROM {t} WHERE id = 1", got)
        w = _watch(watch, a.info.backend_pid, th)
        try:
            b.execute(f"COMMIT PREPARED 'rl_{t}'" if end == "prepared" else "COMMIT")
        except psycopg.Error:
            pass
        th.join(60)
        if th.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            w += ",a never finished"
        return (f"{lw}|{w}|{got.get('a', 'no outcome')}|{_read(dsn, ROW1.format(t=t))}|"
                f"{_read(dsn, f'SELECT count(*) FROM {t}_c')}")
    finally:
        for conn in ((a, b, c, watch) if not th.is_alive() else (b, c, watch)):
            conn.close()


def _k1ks(dsn, t, am, end, ups):
    """K1' without a foreign key (step 4c) -> "<b's wait>|<a's wait>|<a's outcome>|<row 1>" """
    _fresh(dsn, t, am)
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    c = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    th = threading.Thread(target=lambda: None)
    try:
        for s in (a, b, c):
            s.execute("SET statement_timeout = '30s'")
        c.execute("BEGIN")
        c.execute(f"UPDATE {t} SET v = 5 WHERE id = 1")
        if ups == 2:
            c.execute(f"UPDATE {t} SET v = 6 WHERE id = 1")
        b.execute("BEGIN")
        gotb = {}
        thb = _run_a(b, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", gotb)
        lw = _watch(watch, b.info.backend_pid, thb)
        c.execute("COMMIT")
        thb.join(60)
        if end == "prepared":
            try:
                b.execute(f"PREPARE TRANSACTION 'rq_{t}'")
            except psycopg.Error:
                pass
        got = {}
        th = _run_a(a, f"DELETE FROM {t} WHERE id = 1", got)
        w = _watch(watch, a.info.backend_pid, th)
        try:
            b.execute(f"COMMIT PREPARED 'rq_{t}'" if end == "prepared" else "COMMIT")
        except psycopg.Error:
            pass
        th.join(60)
        if th.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            w += ",a never finished"
        return f"{lw}|{w}|{got.get('a', 'no outcome')}|{_read(dsn, ROW1.format(t=t))}"
    finally:
        for conn in ((a, b, c, watch) if not th.is_alive() else (b, c, watch)):
            conn.close()


def _k1mid(dsn, t, am):
    """K1' while the updating statement still runs (step 4c), as the shell's k1mid
    -> "<b's wait>|<a's wait>|<a's outcome>|<row 1>" """
    _fresh(dsn, t, am)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("""CREATE OR REPLACE FUNCTION rl_gate77() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_lock_shared(77); PERFORM pg_advisory_unlock_shared(77); RETURN NULL; END $$""")
        conn.execute(f"CREATE TRIGGER {t}_g AFTER UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION rl_gate77()")
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    c = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    th = threading.Thread(target=lambda: None)
    try:
        for s in (a, b, c):
            s.execute("SET statement_timeout = '30s'")
        a.execute("SELECT pg_advisory_lock(77)")
        c.execute("BEGIN")
        gotc = {}
        thc = _run_a(c, f"UPDATE {t} SET v = 5 WHERE id = 1", gotc)
        for _ in range(200):
            if watch.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND locktype = 'advisory' AND NOT granted",
                             (c.info.backend_pid,)).fetchone()[0] == 1:
                break
            time.sleep(0.05)
        b.execute("BEGIN")
        gotb = {}
        thb = _run_a(b, f"SELECT v FROM {t} WHERE id = 1 FOR KEY SHARE", gotb)
        lw = _watch(watch, b.info.backend_pid, thb)
        a.execute("SELECT pg_advisory_unlock(77)")
        thc.join(60)
        thb.join(60)
        c.execute("COMMIT")
        got = {}
        th = _run_a(a, f"DELETE FROM {t} WHERE id = 1", got)
        w = _watch(watch, a.info.backend_pid, th)
        b.execute("COMMIT")
        th.join(60)
        if th.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            w += ",a never finished"
        return f"{lw}|{w}|{got.get('a', 'no outcome')}|{_read(dsn, ROW1.format(t=t))}"
    finally:
        for conn in ((a, b, c, watch) if not th.is_alive() else (b, c, watch)):
            conn.close()


def _rw(dsn, t, am, fn="rl_rewrite"):
    """-> "<groups the rewrite did, or its SQLSTATE>|<a's wait>|<a's outcome>|<row 1>"; with rl_recluster
    the first part reads "skipped" when it returned and row 1 kept its row number"""
    _fresh(dsn, t, am)
    # rows 2001..2900 too, so the rewrite has a group it must rewrite (#2095 review B15)
    _one(dsn, f"DELETE FROM {t} WHERE id BETWEEN 2 AND 900 OR id BETWEEN 2001 AND 2900")
    c0 = _read(dsn, f"SELECT ctid FROM {t} WHERE id = 1")
    c2 = _read(dsn, f"SELECT ctid FROM {t} WHERE id = 2901")
    a = psycopg.connect(dsn, autocommit=True)
    b = psycopg.connect(dsn, autocommit=True)
    watch = psycopg.connect(dsn, autocommit=True)
    th = threading.Thread(target=lambda: None)
    try:
        a.execute("SET statement_timeout = '30s'")
        bf = ""
        b.execute("BEGIN")
        try:
            b.execute(f"SELECT v FROM {t} WHERE id = 1 FOR UPDATE")
        except psycopg.Error as exc:
            bf = f",b failed: {_err(exc)}"
        gerr = False
        try:
            with psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=10s") as c:
                g = str(c.execute(f"SELECT {fn}('{t}')").fetchone()[0])
        except psycopg.Error as exc:
            g, gerr = _err(exc), True
        if fn == "rl_recluster" and not gerr:
            g = "skipped" if _read(dsn, f"SELECT ctid FROM {t} WHERE id = 1") == c0 else "moved row 1"
            g += ",2901 stayed" if _read(dsn, f"SELECT ctid FROM {t} WHERE id = 2901") == c2 else ",2901 moved"
        got = {}
        th = _run_a(a, f"UPDATE {t} SET v = 7 WHERE id = 1", got)
        w = _watch(watch, a.info.backend_pid, th)
        b.execute("ROLLBACK")
        th.join(60)
        if th.is_alive():
            watch.execute("SELECT pg_cancel_backend(%s)", (a.info.backend_pid,))
            w += ",a never finished"
        return f"{g}|{w}|{got.get('a', 'no outcome')}{bf}|{_read(dsn, ROW1.format(t=t))}"
    except psycopg.Error as exc:
        return _err(exc)
    finally:
        for conn in ((a, b, watch) if not th.is_alive() else (b, watch)):
            conn.close()


def _queue(dsn, am):
    """-> "<jobs logged>|<distinct jobs>|<jobs left>|<workers done>|<most left when idle>".
    The other seven hold at most one job each, so more than 7 left when a worker found
    none means it skipped a job nobody held."""
    t = f"qu_{am[0]}"
    _quiet(dsn, f"DROP TABLE IF EXISTS {t}, {t}_log, {t}_idle, {t}_done")
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 1000) g")
        conn.execute(f"CREATE TABLE {t}_log (id int, w int)")
        conn.execute(f"CREATE TABLE {t}_idle (w int, left_n int)")
        conn.execute(f"CREATE TABLE {t}_done (w int)")
        conn.execute(f"""CREATE OR REPLACE PROCEDURE {t}_work(w int) LANGUAGE plpgsql AS $$
            DECLARE j int; idle int := 0;
            BEGIN
              LOOP
                SELECT id INTO j FROM {t} ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED;
                IF NOT FOUND THEN
                  INSERT INTO {t}_idle SELECT w, count(*) FROM {t};
                  COMMIT;
                  EXIT WHEN NOT EXISTS (SELECT 1 FROM {t}) OR idle > 200;
                  idle := idle + 1; PERFORM pg_sleep(0.01); CONTINUE;
                END IF;
                DELETE FROM {t} WHERE id = j;
                INSERT INTO {t}_log VALUES (j, w);
                COMMIT;
              END LOOP;
              INSERT INTO {t}_done VALUES (w);
            END $$""")

    def work(i):
        try:
            with psycopg.connect(dsn, autocommit=True, options="-c statement_timeout=120s") as c:
                c.execute(f"CALL {t}_work({i})")
        except psycopg.Error:
            pass
    ths = [threading.Thread(target=work, args=(i,), daemon=True) for i in range(1, 9)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(180)
    return _one(dsn, f"SELECT (SELECT count(*) FROM {t}_log) || '|' || (SELECT count(DISTINCT id) FROM {t}_log) "
                     f"|| '|' || (SELECT count(*) FROM {t}) || '|' || (SELECT count(*) FROM {t}_done) || '|' || "
                     f"CASE WHEN (SELECT coalesce(max(left_n), 0) FROM {t}_idle) <= 7 THEN 'at most 7' "
                     f"ELSE (SELECT max(left_n) FROM {t}_idle)::text END")


@pytest.fixture(scope="module")
def rl(pgc_cluster):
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
            conn.execute(FUNCS_2094)
        r = {"prepared": _one(dsn, "SHOW max_prepared_transactions")}
        _fresh(dsn, "fl", "pgcolumnar")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("BEGIN")
            conn.execute("INSERT INTO fl VALUES (5000, 1)")
            r["flush"] = str(conn.execute("SELECT count(*) FROM pgcolumnar.row_group "
                                          "WHERE storage_id = pgcolumnar.get_storage_id('fl')").fetchone()[0])
            conn.execute("ROLLBACK")
        _fresh(dsn, "pre", "pgcolumnar")
        r["groups"] = _one(dsn, "SELECT count(*) || ':' || string_agg(row_count::text, ',' ORDER BY group_number) "
                                "FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('pre')")
        for am in ("heap", "pgcolumnar"):
            r[("matrix", am)] = _matrix(dsn, am)
        for i, (name, _eh, _ec, kind, bsql, bend, asql, opt) in enumerate(ARMS):
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _scenario(dsn, f"s{i}_{am[0]}", am, kind, bsql, bend, asql, opt)
        for i, (end, _name) in enumerate(K1LATE):
            for am in ("heap", "pgcolumnar"):
                r[("k1late", end, am)] = _k1late(dsn, f"k{i}_{am[0]}", am, end)
        for i, (end, ups, _name) in enumerate(K1KS):
            for am in ("heap", "pgcolumnar"):
                r[("k1ks", i, am)] = _k1ks(dsn, f"q{i}_{am[0]}", am, end, ups)
        for am in ("heap", "pgcolumnar"):
            r[("k1mid", am)] = _k1mid(dsn, f"m_{am[0]}", am)
        for am in ("heap", "pgcolumnar"):
            r[("rw", am)] = _rw(dsn, f"rw_{am[0]}", am)
            r[("rc", am)] = _rw(dsn, f"rc_{am[0]}", am, "rl_recluster")
            r[("queue", am)] = _queue(dsn, am)
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            for gid in conn.execute("SELECT gid FROM pg_prepared_xacts WHERE database = %s", (DB,)).fetchall():
                _quiet(pgc_cluster.dsn(dbname=DB), f"ROLLBACK PREPARED '{gid[0]}'")
            try:
                conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            except psycopg.Error as exc:
                print(f"-- {DB} left behind: {str(exc).splitlines()[0]}")


def test_row_locking_premise_groups(rl, expect):
    expect.text(rl["groups"], "3:1000,1000,1000", "premise: the fixture holds 3000 rows in three row groups of 1000")


def test_row_locking_premise_statement_flush(rl, expect):
    # #2094: so an upsert in a later statement of the same transaction meets a flushed row
    expect.text(rl["flush"], "4",
                "premise: #2094: on pgcolumnar, an INSERT in an open transaction writes its row group when the statement ends, before any read")


def test_matrix_heap_control(rl, expect):
    expect.text(rl[("matrix", "heap")], MX_HEAP,
                "heap control: each row-lock mode against each, with NOWAIT, gives heap's 4x4 conflicts, and none on the neighbouring row")


def test_matrix(rl, expect):
    expect.text(rl[("matrix", "pgcolumnar")], MX_HEAP,
                "each row-lock mode against each, with NOWAIT, gives heap's 4x4 conflicts, and none on the neighbouring row")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_row_locking_heap_control(rl, expect, arm):
    name, eh = arm[0], arm[1]
    expect.text(rl[(name, "heap")], eh, f"heap control: {name}")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_row_locking_pgcolumnar(rl, expect, arm):
    name, ec = arm[0], arm[2]
    expect.text(rl[(name, "pgcolumnar")], ec, name)


@pytest.mark.parametrize("i", range(3), ids=["idle", "prepared", "two_updates"])
def test_k1_ks_heap_control(rl, expect, i):
    expect.text(rl[("k1ks", i, "heap")], K1KS_EXPECT, "heap control: " + K1KS[i][2])


@pytest.mark.parametrize("i", range(3), ids=["idle", "prepared", "two_updates"])
def test_k1_ks(rl, expect, i):
    expect.text(rl[("k1ks", i, "pgcolumnar")], K1KS_EXPECT, K1KS[i][2])


def test_k1_mid_heap_control(rl, expect):
    expect.text(rl[("k1mid", "heap")], K1KS_EXPECT,
                "heap control: a DELETE of a row's new version waits for a FOR KEY SHARE taken on the old one while the updating statement still ran")


def test_k1_mid(rl, expect):
    expect.text(rl[("k1mid", "pgcolumnar")], K1KS_EXPECT,
                "a DELETE of a row's new version waits for a FOR KEY SHARE taken on the old one while the updating statement still ran")


def test_k1_late_idle_heap_control(rl, expect):
    expect.text(rl[("k1late", "idle", "heap")], K1LATE_EXPECT,
                "heap control: a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and sits idle in its transaction")


def test_k1_late_idle(rl, expect):
    expect.text(rl[("k1late", "idle", "pgcolumnar")], K1LATE_EXPECT,
                "a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and sits idle in its transaction")


def test_k1_late_prepared_heap_control(rl, expect):
    expect.text(rl[("k1late", "prepared", "heap")], K1LATE_EXPECT,
                "heap control: a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and is prepared")


def test_k1_late_prepared(rl, expect):
    expect.text(rl[("k1late", "prepared", "pgcolumnar")], K1LATE_EXPECT,
                "a DELETE of a parent's new version waits for a child that locked the old one while the update was open, and is prepared")


def test_rewrite_heap_control(rl, expect):
    expect.text(rl[("rw", "heap")], "57014|waits|ok|1:7",
                "heap control: an UPDATE of a row held FOR UPDATE waits for the holder")


def test_rewrite_skips_a_locked_group(rl, expect):
    expect.text(rl[("rw", "pgcolumnar")], "1|waits|ok|1:7",
                "compact_rewrite skips the row group of a row held FOR UPDATE, and an UPDATE of that row waits for the holder")


def test_recluster_heap_control(rl, expect):
    expect.text(rl[("rc", "heap")], "57014|waits|ok|1:7",
                "heap control: an UPDATE of a row held FOR UPDATE waits for the holder, beside a recluster")


def test_recluster_skips_a_locked_group(rl, expect):
    expect.text(rl[("rc", "pgcolumnar")], "skipped,2901 moved|waits|ok|1:7",
                "recluster skips the row group of a row held FOR UPDATE, and an UPDATE of that row waits for the holder")


def test_queue_heap_control(rl, expect):
    expect.text(rl[("queue", "heap")], "1000|1000|0|8|at most 7",
                "heap control: eight workers draining 1000 jobs with FOR UPDATE SKIP LOCKED process each job exactly once, all finish, and none skips a job nobody holds")


def test_queue(rl, expect):
    expect.text(rl[("queue", "pgcolumnar")], "1000|1000|0|8|at most 7",
                "eight workers draining 1000 jobs with FOR UPDATE SKIP LOCKED process each job exactly once, all finish, and none skips a job nobody holds")


def test_row_locking_no_crash(rl, expect):
    expect.text(str(rl["crashes"]), "0", "no backend was terminated by a signal")
