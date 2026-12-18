"""BEFORE ROW UPDATE and DELETE triggers on a columnar table give heap's results (#2098).
The pytest twin of `test/before_row_triggers.sh`, every check by the shell's name.

Before core runs a BEFORE ROW UPDATE or DELETE trigger it locks the row and reads its
latest version (GetTupleForTrigger calls table_tuple_lock). Until row locks (#2095)
pgcolumnar_tuple_lock refused every call with 0A000, so every UPDATE or DELETE of a
table with such a trigger failed. These arms cover the ordinary shapes: the issue's
repro, BEFORE DELETE alone, RETURN NULL, WHEN and UPDATE OF, a trigger that moves the
primary key or moves a row to another partition, a transition table beside the trigger,
and 20000 rows.

Each arm runs twice with the same SQL: in schema bt_heap with every table heap, the
control, and in bt_pgcolumnar with every table columnar (@AM@). The statements run one
by one and go on past an error; the result is each statement's output, or its error's
SQLSTATE, joined with '|'. Both runs must give heap's result. bt_by_index and bt_by_seq
run a count with the planner held to an index or a sequential scan and name the scan.

The concurrent arm: b updates row 7 and stays open, a's UPDATE of row 7 waits (an
ungranted lock in pg_locks, polled), b commits. Heap re-reads the row (EvalPlanQual);
the columnar design raises 40001 (#2425), so that arm is "documented (#2425)".
ON A PRIVATE DATABASE.
"""
import threading
import time

import psycopg
import pytest

DB = "pgc_before_row_triggers"
FUNCS = """
CREATE OR REPLACE FUNCTION public.bt_by_index(q text) RETURNS text LANGUAGE plpgsql
    SET enable_seqscan = off SET enable_bitmapscan = off SET pgcolumnar.enable_custom_scan = off AS $$
DECLARE p text := ''; l text; r text;
BEGIN
    FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP p := p || l || ' '; END LOOP;
    EXECUTE q INTO r;
    RETURN CASE WHEN p LIKE '%Index%Scan%' THEN 'index' ELSE 'not an index scan' END || ':' || r;
END $$;
CREATE OR REPLACE FUNCTION public.bt_by_seq(q text) RETURNS text LANGUAGE plpgsql
    SET enable_indexscan = off SET enable_indexonlyscan = off SET enable_bitmapscan = off AS $$
DECLARE p text := ''; l text; r text;
BEGIN
    FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || q LOOP p := p || l || ' '; END LOOP;
    EXECUTE q INTO r;
    RETURN CASE WHEN p NOT LIKE '%Index%' THEN 'seq' ELSE 'not a seq scan' END || ':' || r;
END $$;
"""


def _statements(sql):
    """Split sql at each ';' outside a quoted string or a $$ body, as psql does."""
    out, cur, i, quote = [], [], 0, None
    while i < len(sql):
        if quote is None and sql.startswith("$$", i):
            quote = "$$"
            cur.append("$$")
            i += 2
            continue
        if quote == "$$" and sql.startswith("$$", i):
            quote = None
            cur.append("$$")
            i += 2
            continue
        ch = sql[i]
        if quote is None and ch == "'":
            quote = "'"
        elif quote == "'" and ch == "'":
            quote = None
        if quote is None and ch == ";":
            if "".join(cur).strip():
                out.append("".join(cur).strip())
            cur = []
        else:
            cur.append(ch)
        i += 1
    if "".join(cur).strip():
        out.append("".join(cur).strip())
    return out


def _arm(dsn, schema, am, sql):
    """Run each statement of sql in schema, going on past an error. -> each statement's
    output line, or the SQLSTATE of its error, joined with '|'."""
    got = []
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("SET client_min_messages = warning")
        c.execute(f"SET search_path = {schema}, public")
        for s in _statements(sql.replace("@AM@", am)):
            try:
                cur = c.execute(s)
                if cur.description is not None:
                    got += ["" if r[0] is None else str(r[0]) for r in cur.fetchall()]
            except psycopg.Error as e:
                got.append(e.sqlstate or "no sqlstate")
    return "|".join(got)


def _waited(dsn, am):
    """-> "<waits|none>|<a's outcome: ok or its SQLSTATE>|<row 7's v>". b updates row 7
    by 1 and stays open; a updates it by 10 on a thread; once pg_locks shows a's
    ungranted lock, b commits."""
    t = f"bt_{am}.cz"
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        c.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 10) g")
        c.execute(f"CREATE FUNCTION bt_{am}.cz_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$")
        c.execute(f"CREATE TRIGGER cz_b BEFORE UPDATE ON {t} FOR EACH ROW EXECUTE FUNCTION bt_{am}.cz_t()")
    got, w = {}, "none"
    with psycopg.connect(dsn) as b, psycopg.connect(dsn, autocommit=True) as a,             psycopg.connect(dsn, autocommit=True) as watch:
        try:
            b.execute(f"UPDATE {t} SET v = v + 1 WHERE id = 7")
        except psycopg.Error as e:
            return f"b failed with {e.sqlstate}"
        a.execute("SET statement_timeout = '30s'")
        apid = a.info.backend_pid

        def go():
            try:
                a.execute(f"UPDATE {t} SET v = v + 10 WHERE id = 7")
                got["a"] = "ok"
            except psycopg.Error as e:
                got["a"] = e.sqlstate or "no sqlstate"

        th = threading.Thread(target=go)
        th.start()
        for _ in range(300):
            if watch.execute("SELECT count(*) FROM pg_locks WHERE pid = %s AND NOT granted", (apid,)).fetchone()[0] > 0:
                w = "waits"
                break
            if not th.is_alive():
                break
            time.sleep(0.1)
        b.commit()
        th.join(60)
        v = watch.execute(f"SELECT v FROM {t} WHERE id = 7").fetchone()[0]
    return f"{w}|{got.get('a', 'never finished')}|{v}"


ARMS = [
    ("the issue's repro: a BEFORE UPDATE OR DELETE trigger that changes NEW runs on each row, and the UPDATE and the DELETE apply",
     '1:x!|BEFORE DELETE ROW 2,BEFORE UPDATE ROW 1',
     """
CREATE TABLE r1 (id int, v text) USING @AM@;
INSERT INTO r1 VALUES (1, 'a'), (2, 'b');
CREATE TABLE r1_log (e text);
CREATE FUNCTION r1_t() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	INSERT INTO r1_log VALUES (TG_WHEN || ' ' || TG_OP || ' ' || TG_LEVEL || ' ' || OLD.id);
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	NEW.v := NEW.v || '!';
	RETURN NEW;
END $$;
CREATE TRIGGER r1_b BEFORE UPDATE OR DELETE ON r1 FOR EACH ROW EXECUTE FUNCTION r1_t();
UPDATE r1 SET v = 'x' WHERE id = 1;
DELETE FROM r1 WHERE id = 2;
SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r1;
SELECT string_agg(e, ',' ORDER BY e) FROM r1_log;
"""),

    ("a BEFORE DELETE trigger alone sees each deleted row's OLD, and an UPDATE of the table does not run it",
     '1,3|2,4,5,6|1,3|2:7',
     """
CREATE TABLE r2 (id int, v int) USING @AM@;
INSERT INTO r2 SELECT g, 0 FROM generate_series(1, 6) g;
CREATE TABLE r2_log (id int);
CREATE FUNCTION r2_t() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO r2_log VALUES (OLD.id); RETURN OLD; END $$;
CREATE TRIGGER r2_d BEFORE DELETE ON r2 FOR EACH ROW EXECUTE FUNCTION r2_t();
WITH d AS (DELETE FROM r2 WHERE id IN (1, 3) RETURNING id) SELECT string_agg(id::text, ',' ORDER BY id) FROM d;
SELECT string_agg(id::text, ',' ORDER BY id) FROM r2;
UPDATE r2 SET v = 7 WHERE id = 2;
SELECT string_agg(id::text, ',' ORDER BY id) FROM r2_log;
SELECT id || ':' || v FROM r2 WHERE id = 2;
"""),

    ('a BEFORE DELETE trigger that returns NULL skips its rows: they stay, and only the others are deleted',
     '1,3|2,4,5,6',
     """
CREATE TABLE r3 (id int, v int) USING @AM@;
INSERT INTO r3 SELECT g, 0 FROM generate_series(1, 6) g;
CREATE FUNCTION r3_t() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF OLD.id % 2 = 0 THEN RETURN NULL; END IF; RETURN OLD; END $$;
CREATE TRIGGER r3_d BEFORE DELETE ON r3 FOR EACH ROW EXECUTE FUNCTION r3_t();
WITH d AS (DELETE FROM r3 WHERE id <= 4 RETURNING id) SELECT string_agg(id::text, ',' ORDER BY id) FROM d;
SELECT string_agg(id::text, ',' ORDER BY id) FROM r3;
"""),

    ('a BEFORE UPDATE trigger that returns NULL skips its rows: they keep their values, and only the others change',
     '1,3,5|1:9,2:0,3:9,4:0,5:9,6:0',
     """
CREATE TABLE r4 (id int, v int) USING @AM@;
INSERT INTO r4 SELECT g, 0 FROM generate_series(1, 6) g;
CREATE FUNCTION r4_t() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF OLD.id % 2 = 0 THEN RETURN NULL; END IF; RETURN NEW; END $$;
CREATE TRIGGER r4_u BEFORE UPDATE ON r4 FOR EACH ROW EXECUTE FUNCTION r4_t();
WITH u AS (UPDATE r4 SET v = 9 RETURNING id) SELECT string_agg(id::text, ',' ORDER BY id) FROM u;
SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r4;
"""),

    ('a BEFORE UPDATE trigger with WHEN (OLD.id > 2) runs only on the rows its condition holds for',
     '1:1,2:1,3:101,4:101',
     """
CREATE TABLE r5 (id int, a int, b int) USING @AM@;
INSERT INTO r5 SELECT g, 0, 0 FROM generate_series(1, 4) g;
CREATE FUNCTION r5_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.b := NEW.b + 100; RETURN NEW; END $$;
CREATE TRIGGER r5_w BEFORE UPDATE ON r5 FOR EACH ROW WHEN (OLD.id > 2) EXECUTE FUNCTION r5_t();
UPDATE r5 SET b = b + 1;
SELECT string_agg(id || ':' || b, ',' ORDER BY id) FROM r5;
"""),

    ('a BEFORE UPDATE OF a trigger does not run for an UPDATE of another column, and runs for one that sets a',
     '1:1,2:1,3:1,4:1|1:101,2:1,3:101,4:1',
     """
CREATE TABLE r6 (id int, a int, b int) USING @AM@;
INSERT INTO r6 SELECT g, 0, 0 FROM generate_series(1, 4) g;
CREATE FUNCTION r6_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.b := NEW.b + 100; RETURN NEW; END $$;
CREATE TRIGGER r6_o BEFORE UPDATE OF a ON r6 FOR EACH ROW EXECUTE FUNCTION r6_t();
UPDATE r6 SET b = b + 1;
SELECT string_agg(id || ':' || b, ',' ORDER BY id) FROM r6;
UPDATE r6 SET a = 1 WHERE id IN (1, 3);
SELECT string_agg(id || ':' || b, ',' ORDER BY id) FROM r6;
"""),

    ('a BEFORE UPDATE trigger that moves the primary key: RETURNING shows the new key, and an index scan and a sequential scan find the row once, under it',
     '11500:1|index:1|index:0|seq:1|3000',
     """
CREATE TABLE r7 (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO r7 SELECT g, 0 FROM generate_series(1, 3000) g;
CREATE FUNCTION r7_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.id := NEW.id + 10000; RETURN NEW; END $$;
CREATE TRIGGER r7_k BEFORE UPDATE ON r7 FOR EACH ROW EXECUTE FUNCTION r7_t();
UPDATE r7 SET v = 1 WHERE id = 1500 RETURNING id || ':' || v;
SELECT bt_by_index('SELECT count(*)::text FROM r7 WHERE id = 11500');
SELECT bt_by_index('SELECT count(*)::text FROM r7 WHERE id = 1500');
SELECT bt_by_seq('SELECT count(*)::text FROM r7 WHERE id IN (1500, 11500)');
SELECT count(*)::text FROM r7;
"""),

    ('a BEFORE UPDATE trigger that moves the primary key onto an existing key fails with 23505 and changes neither row',
     '23505|2:0,3:0',
     """
CREATE TABLE r8 (id int PRIMARY KEY, v int) USING @AM@;
INSERT INTO r8 SELECT g, 0 FROM generate_series(1, 10) g;
CREATE FUNCTION r8_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.id := 2; RETURN NEW; END $$;
CREATE TRIGGER r8_k BEFORE UPDATE ON r8 FOR EACH ROW EXECUTE FUNCTION r8_t();
UPDATE r8 SET v = 2 WHERE id = 3;
SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM r8 WHERE id IN (2, 3);
"""),

    ("a BEFORE UPDATE trigger whose NEW changes the partition key moves the row to the other partition, running the trigger for the move's DELETE from the source, and a later DELETE of it runs the trigger there",
     'r9b:104:42|r9b:104|9:1|r9a UPDATE 4,r9a DELETE 4|r9b DELETE 104|9:0',
     """
CREATE TABLE r9 (id int, v int) PARTITION BY RANGE (id);
CREATE TABLE r9a PARTITION OF r9 FOR VALUES FROM (0) TO (100) USING @AM@;
CREATE TABLE r9b PARTITION OF r9 FOR VALUES FROM (100) TO (200) USING @AM@;
INSERT INTO r9 SELECT g, 0 FROM generate_series(1, 10) g;
CREATE TABLE r9_log (n serial, e text);
CREATE FUNCTION r9_t() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	INSERT INTO r9_log (e) VALUES (TG_TABLE_NAME || ' ' || TG_OP || ' ' || OLD.id);
	IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
	IF NEW.v = 42 THEN NEW.id := NEW.id + 100; END IF;
	RETURN NEW;
END $$;
CREATE TRIGGER r9_b BEFORE UPDATE OR DELETE ON r9 FOR EACH ROW EXECUTE FUNCTION r9_t();
UPDATE r9 SET v = 42 WHERE id = 4 RETURNING tableoid::regclass::text || ':' || id || ':' || v;
SELECT string_agg(tableoid::regclass::text || ':' || id, ',' ORDER BY id) FROM r9 WHERE id IN (4, 104);
SELECT count(*) || ':' || (SELECT count(*) FROM r9b) FROM r9a;
SELECT string_agg(e, ',' ORDER BY n) FROM r9_log;
DELETE FROM r9 WHERE id = 104;
SELECT e FROM r9_log ORDER BY n DESC LIMIT 1;
SELECT count(*) || ':' || (SELECT count(*) FROM r9b) FROM r9a;
"""),

    ('a BEFORE ROW UPDATE trigger beside an AFTER statement trigger with OLD and NEW transition tables: the tables hold the rows before and after the BEFORE trigger',
     '3:0:3:18',
     """
CREATE TABLE r10 (id int, v int) USING @AM@;
INSERT INTO r10 SELECT g, 0 FROM generate_series(1, 5) g;
CREATE TABLE r10_log (e text);
CREATE FUNCTION r10_tt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	INSERT INTO r10_log SELECT (SELECT count(*) || ':' || sum(v) FROM oldt) || ':' || (SELECT count(*) || ':' || sum(v) FROM newt);
	RETURN NULL;
END $$;
CREATE FUNCTION r10_b() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + 1; RETURN NEW; END $$;
CREATE TRIGGER r10_a AFTER UPDATE ON r10 REFERENCING OLD TABLE AS oldt NEW TABLE AS newt FOR EACH STATEMENT EXECUTE FUNCTION r10_tt();
CREATE TRIGGER r10_r BEFORE UPDATE ON r10 FOR EACH ROW EXECUTE FUNCTION r10_b();
UPDATE r10 SET v = 5 WHERE id <= 3;
SELECT e FROM r10_log;
"""),

    ('a BEFORE UPDATE OR DELETE trigger over 20000 rows: UPDATE of every third row and DELETE of every seventh, and an index scan and a sequential scan agree',
     '17143:11428|index:5714|seq:5714|index:0',
     """
CREATE TABLE r11 (id int PRIMARY KEY, v int) USING @AM@;
DO $$ BEGIN IF '@AM@' = 'pgcolumnar' THEN PERFORM pgcolumnar.set_options('r11', stripe_row_limit => 5000); END IF; END $$;
INSERT INTO r11 SELECT g, 0 FROM generate_series(1, 20000) g;
CREATE FUNCTION r11_t() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; NEW.v := NEW.v + 1; RETURN NEW; END $$;
CREATE TRIGGER r11_b BEFORE UPDATE OR DELETE ON r11 FOR EACH ROW EXECUTE FUNCTION r11_t();
UPDATE r11 SET v = v + 1 WHERE id % 3 = 0;
DELETE FROM r11 WHERE id % 7 = 0;
SELECT count(*) || ':' || sum(v) FROM r11;
SELECT bt_by_index('SELECT count(*)::text FROM r11 WHERE id BETWEEN 1 AND 20000 AND v = 2');
SELECT bt_by_seq('SELECT count(*)::text FROM r11 WHERE v = 2');
SELECT bt_by_index('SELECT count(*)::text FROM r11 WHERE id = 21');
"""),

]


@pytest.fixture(scope="module")
def bt(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute(FUNCS)
            for am in ("heap", "pgcolumnar"):
                c.execute(f"CREATE SCHEMA bt_{am}")
        r = {}
        for name, _want, sql in ARMS:
            for am in ("heap", "pgcolumnar"):
                r[(name, am)] = _arm(dsn, f"bt_{am}", am, sql)
        with psycopg.connect(dsn, autocommit=True) as c:
            r["groups"] = c.execute("SELECT (count(*) >= 4)::text FROM pgcolumnar.row_group "
                                    "WHERE storage_id = pgcolumnar.get_storage_id('bt_pgcolumnar.r11')").fetchone()[0]
        for am in ("heap", "pgcolumnar"):
            r[("waited", am)] = _waited(dsn, am)
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_before_row_triggers_heap_control(bt, expect, arm):
    name, want = arm[0], arm[1]
    expect.text(bt[(name, "heap")], want, f"heap control: {name}")


@pytest.mark.parametrize("arm", ARMS, ids=[f"arm{i:02d}" for i in range(len(ARMS))])
def test_before_row_triggers_pgcolumnar(bt, expect, arm):
    name, want = arm[0], arm[1]
    expect.text(bt[(name, "pgcolumnar")], want, name)


def test_before_row_triggers_premise_groups(bt, expect):
    expect.text(bt["groups"], "true",
                "premise: on columnar, the 20000-row table spans at least four row groups (stripe_row_limit 5000)")


def test_waited_heap_control(bt, expect):
    expect.text(bt[("waited", "heap")], "waits|ok|11",
                "heap control: at READ COMMITTED, an UPDATE of a table with a BEFORE ROW UPDATE trigger that waited for a committed UPDATE of the same row applies on the new version")


def test_waited_documented_2425(bt, expect):
    expect.text(bt[("waited", "pgcolumnar")], "waits|40001|1",
                "documented (#2425): at READ COMMITTED, an UPDATE of a table with a BEFORE ROW UPDATE trigger that waited for a committed UPDATE of the same row fails with 40001, where heap applies on the new version")


def test_before_row_triggers_no_crash(bt, expect):
    expect.num(bt["crashes"], 0, "no backend was terminated by a signal")
