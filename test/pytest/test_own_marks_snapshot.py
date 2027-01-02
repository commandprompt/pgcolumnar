"""A transaction's own DELETE or UPDATE does not change which other transactions'
deletes it sees (#2609).

A row group's delete marks are one delete_vector row. A flush writes this
transaction's version of it, with the marks already stored ORed in, and those can be
marks of a transaction that committed after this one's snapshot. Before #2609, at
REPEATABLE READ and SERIALIZABLE, the transaction then saw that transaction's
deletes; or, when the group already had a committed delete, it saw the older
version and no longer its own delete.

Connection a holds the transaction; connection b, autocommit, writes in between:
  a: BEGIN at the level, and a read that takes the snapshot
  b: deletes or updates a row of the table's one row group
  a: deletes or updates another row of it
  a: which of rows 205, 206, 207, 300, 476 and 900 it sees, and row 300's value
Each arm runs on heap too, and heap's answer is the one expected.

Independent of test/own_marks_snapshot.sh: same public seam (what one transaction
sees of its own and another's writes), own database, its own connections in place
of the shell's fifo.
"""

import psycopg
import pytest

DB = "pgc_oms"
SEEN = ("SELECT coalesce(string_agg(id || CASE WHEN id = 300 THEN '=' || v ELSE '' END, ',' "
        "ORDER BY id), 'none') FROM oms WHERE id IN (205, 206, 207, 300, 476, 900)")
B_DEL = "DELETE FROM oms WHERE id BETWEEN 205 AND 207"
A_DEL = "DELETE FROM oms WHERE id = 476"


def _one(conn, sql):
    row = conn.execute(sql).fetchone()
    return row[0] if row else None


def _arm(a, b, am, iso, pre, bsql, asql, second=False):
    """-> what a sees after its own write, and, with second, what its next statement sees"""
    a.execute("DROP TABLE IF EXISTS oms")
    a.execute(f"CREATE TABLE oms (id int, v int) USING {am}")
    a.execute("INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g")
    if pre:
        a.execute(pre)
    a.execute(f"BEGIN ISOLATION LEVEL {iso}")
    try:
        a.execute("SELECT count(*) > 0 FROM pg_class")
        b.execute(bsql)
        a.execute(asql)
        got = [_one(a, SEEN)]
        if second:
            got.append(_one(a, SEEN))
        a.execute("COMMIT")
    except psycopg.Error as e:
        a.execute("ROLLBACK")
        return f"ERROR {e.sqlstate}"
    return "|".join(got)


def _skew(a, b, am, pre):
    """-> what became of a: "40001", or "committed". a takes its snapshot; b reads oms,
    deletes from oms2 and commits; a reads oms2 and deletes from oms. Each read what the
    other changed, and a's read has to notice that b wrote marks it does not see.

    Three other reads would notice that and hide one that does not: the planner's, so
    a's statements are prepared and already planned; an aggregate's, so a reads a row;
    and one made before a has a transaction id, so a takes its id first."""
    for t in ("oms", "oms2"):
        a.execute(f"DROP TABLE IF EXISTS {t}")
        a.execute(f"CREATE TABLE {t} (id int, v int) USING {am}")
        a.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 4000) g")
    if pre:
        a.execute(pre)
    a.execute("SET plan_cache_mode = force_generic_plan")
    a.execute("PREPARE d(int) AS DELETE FROM oms WHERE id = $1")
    a.execute("PREPARE r AS SELECT id FROM oms2 WHERE v = 300")
    a.execute("EXECUTE d(-1)")
    a.execute("EXECUTE r")
    a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
    a.execute("SELECT pg_current_xact_id()")
    b.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
    b.execute("SELECT id FROM oms WHERE v = 476")
    b.execute("DELETE FROM oms2 WHERE id = 300")
    b.execute("COMMIT")
    try:
        a.execute("EXECUTE r")
        a.execute("EXECUTE d(476)")
        a.execute("COMMIT")
        got = "committed"
    except psycopg.Error as e:
        got = e.sqlstate
        a.execute("ROLLBACK")
    a.execute("DEALLOCATE d")
    a.execute("DEALLOCATE r")
    return got


def _insert_skew(a, b, am):
    """-> what became of a: "40001", or "committed". One table, and a's own write is an
    INSERT: b counts the rows, deletes one and commits; a inserts a row, which b did
    not count, and reads a range that b's delete is in."""
    a.execute("DROP TABLE IF EXISTS oms")
    a.execute(f"CREATE TABLE oms (id int, v int) USING {am}")
    a.execute("INSERT INTO oms SELECT g, 1 FROM generate_series(1, 4000) g")
    a.execute("SET plan_cache_mode = force_generic_plan")
    a.execute("PREPARE r AS SELECT sum(v) FROM oms WHERE id BETWEEN 1 AND 50")
    a.execute("EXECUTE r")
    a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
    a.execute("SELECT count(*) > 0 FROM pg_class")
    b.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
    b.execute("SELECT count(*) FROM oms")
    b.execute("DELETE FROM oms WHERE id = 5")
    b.execute("COMMIT")
    try:
        a.execute("INSERT INTO oms VALUES (9999, 1)")
        a.execute("EXECUTE r")
        a.execute("COMMIT")
        got = "committed"
    except psycopg.Error as e:
        got = e.sqlstate
        a.execute("ROLLBACK")
    a.execute("DEALLOCATE r")
    return got


def _many(a, am):
    """300 one-row DELETEs in one transaction (#2651). Each writes a new version of the
    group's delete_vector row, and a search of its index passes over all of them. The
    transaction knows where its newest version is, so it does not search.
    -> (what a cursor from before and a new read see, index searches of the last 100)."""
    a.execute("DROP TABLE IF EXISTS oms")
    a.execute(f"CREATE TABLE oms (id int PRIMARY KEY, v int) USING {am}")
    a.execute("INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g")
    scans = "SELECT pg_stat_get_xact_numscans('pgcolumnar.delete_vector_pkey'::regclass)"
    with a.transaction():
        a.execute("DECLARE c CURSOR FOR SELECT id FROM oms")
        a.execute("DO $$ BEGIN FOR i IN 1..200 LOOP DELETE FROM oms WHERE id = i; END LOOP; END $$")
        first = _one(a, scans)
        a.execute("DO $$ BEGIN FOR i IN 201..300 LOOP DELETE FROM oms WHERE id = i; END LOOP; END $$")
        last = _one(a, scans)
        old = len(a.execute("FETCH ALL FROM c").fetchall())
        left = _one(a, "SELECT count(v) FROM oms")
    return f"old={old} left={left}", last - first


def _undone(a, b, am):
    """a deletes under a savepoint and rolls it back. b then deletes and commits, so a's
    next DELETE is built on b's version, which a's snapshot does not see.
    -> what a sees."""
    a.execute("DROP TABLE IF EXISTS oms")
    a.execute(f"CREATE TABLE oms (id int, v int) USING {am}")
    a.execute("INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g")
    a.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
    a.execute("SELECT count(*) > 0 FROM pg_class")
    a.execute("SAVEPOINT s")
    a.execute(A_DEL)
    a.execute("ROLLBACK TO s")
    b.execute(B_DEL)
    a.execute(A_DEL)
    got = _one(a, SEEN)
    a.execute("COMMIT")
    return got


def _past_half(c, am, table):
    """Move a columnar table's next row number past half of all of them, where a TRUNCATE
    in place starts the numbers again at 1 (#2714)."""
    if am != "heap":
        c.execute(f"SELECT pgcolumnar.reserve_row_numbers_test('{table}', 624917741424)")


def _refilled(a, am):
    """-> how many rows each write of row 5 found, or its error. In the transaction that
    created a table, TRUNCATE empties it in place: the storage stays, and past half of the
    row numbers they start again (#2659, #2714). The marks of the old rows must not count
    for the new ones."""
    got = []
    for name, sql in (("update", "UPDATE omt SET v = v + 1 WHERE id = 5 RETURNING id"),
                      ("delete", "DELETE FROM omt WHERE id = 5 RETURNING id"),
                      ("upsert", "INSERT INTO omt VALUES (5, 1) ON CONFLICT (id) DO UPDATE SET v = 99 RETURNING id"),
                      ("lock", "SELECT id FROM omt WHERE id = 5 FOR UPDATE")):
        with a.transaction(force_rollback=True):
            a.execute(f"CREATE TABLE omt (id int PRIMARY KEY, v int) USING {am}")
            a.execute("INSERT INTO omt SELECT g, 0 FROM generate_series(1, 20) g")
            a.execute("UPDATE omt SET v = 1 WHERE id = 4")
            a.execute("DELETE FROM omt WHERE id = 5")
            _past_half(a, am, "omt")
            a.execute("TRUNCATE omt")
            a.execute("INSERT INTO omt SELECT g, 7 FROM generate_series(1, 20) g")
            try:
                with a.transaction():
                    got.append(f"{name} {len(a.execute(sql).fetchall())}")
            except psycopg.Error as e:
                got.append(f"{name} {e.sqlstate}")
    return ", ".join(got)


def _other_table(a, am):
    """-> the rows that a cursor on another table sees, after a DELETE and after an INSERT
    there. What TRUNCATE forgets is one table's, and the cursor still needs the other's."""
    got = []
    for change in ("DELETE FROM omu WHERE id <= 5",
                   "INSERT INTO omu SELECT g, 0 FROM generate_series(21, 40) g"):
        with a.transaction(force_rollback=True):
            for t in ("omt", "omu"):
                a.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
                a.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 20) g")
            a.execute("DECLARE omc CURSOR FOR SELECT id FROM omu")
            a.execute(change)
            a.execute("TRUNCATE omt")
            got.append(str(len(a.execute("FETCH ALL FROM omc").fetchall())))
    return " ".join(got)


def _twice(a, am):
    """-> the error of an upsert that proposes one key twice, or "none". It has to meet a
    row that its own command has flushed, so the row groups are small. The rows inserted
    before the TRUNCATE must be forgotten too."""
    with a.transaction(force_rollback=True):
        a.execute("SET LOCAL pgcolumnar.stripe_row_limit = 1000")
        a.execute(f"CREATE TABLE omt (id int PRIMARY KEY, v int) USING {am}")
        a.execute("INSERT INTO omt SELECT g, 0 FROM generate_series(1, 6000) g")
        _past_half(a, am, "omt")
        a.execute("TRUNCATE omt")
        try:
            with a.transaction():
                a.execute("INSERT INTO omt SELECT 1 + (g - 1) % 2500, g FROM generate_series(1, 5000) g "
                          "ON CONFLICT (id) DO UPDATE SET v = excluded.v")
            return "none"
        except psycopg.Error as e:
            return e.sqlstate


def _changed(am):
    return [f"CREATE TABLE omt (id int PRIMARY KEY, v int) USING {am}",
            "INSERT INTO omt SELECT g, 0 FROM generate_series(1, 3000) g",
            "UPDATE omt SET v = 1 WHERE id = 4", "DELETE FROM omt WHERE id BETWEEN 5 AND 20"]


def _again(am):
    """Drop the table, and let the storage ids start again."""
    return (["DROP TABLE IF EXISTS omt"] if am == "heap"
            else ["DROP EXTENSION pgcolumnar CASCADE", "CREATE EXTENSION pgcolumnar"])


def _new(am, rows):
    return [f"CREATE TABLE omt (id int PRIMARY KEY, v int) USING {am}",
            f"INSERT INTO omt SELECT g, 7 FROM generate_series(1, {rows}) g"]


def _recreated(a, dsn, am):
    """-> how many rows each write of row 5 found, or its error. DROP and CREATE EXTENSION
    start the storage ids again (#2669). A new table must not get an id that the transaction
    has marks under. The extension is created twice, so both tables would get the first id."""
    out = []
    for name, sql in (("update", "UPDATE omt SET v = v + 1 WHERE id = 5 RETURNING id"),
                      ("delete", "DELETE FROM omt WHERE id = 5 RETURNING id"),
                      ("upsert", "INSERT INTO omt VALUES (5, 1) ON CONFLICT (id) DO UPDATE SET v = 99 RETURNING id"),
                      ("lock", "SELECT id FROM omt WHERE id = 5 FOR UPDATE")):
        a.execute("BEGIN")
        try:
            for s in _again(am) + _changed(am) + _again(am) + _new(am, 30):
                a.execute(s)
            out.append(f"{name} {len(a.execute(sql).fetchall())}")
        except psycopg.Error as exc:
            out.append(f"{name} {exc.sqlstate}")
        a.execute("ROLLBACK")
    # the first table has only inserted rows, and an upsert proposes one key twice
    a.execute("BEGIN")
    try:
        a.execute("SET LOCAL pgcolumnar.stripe_row_limit = 1000")
        for s in _again(am) + _new(am, 6000) + _again(am) + _new(am, 0):
            a.execute(s)
        a.execute("INSERT INTO omt SELECT 1 + (g - 1) % 2500, g FROM generate_series(1, 5000) g "
                  "ON CONFLICT (id) DO UPDATE SET v = excluded.v")
        out.append("twice none")
    except psycopg.Error as exc:
        out.append(f"twice {exc.sqlstate}")
    a.execute("ROLLBACK")
    # the first table was filled by an earlier transaction, so this one has only deleted rows
    a.execute("DROP DATABASE IF EXISTS omx_py WITH (FORCE)")
    a.execute("CREATE DATABASE omx_py")
    with psycopg.connect(dsn, dbname="omx_py", autocommit=True, prepare_threshold=None) as c:
        for s in ["CREATE EXTENSION pgcolumnar"] + _new(am, 30) + ["BEGIN", "DELETE FROM omt WHERE id = 5"]:
            c.execute(s)
        try:
            for s in _again(am) + _new(am, 30):
                c.execute(s)
            out.append(f"filled before {len(c.execute('UPDATE omt SET v = 1 WHERE id = 5 RETURNING id').fetchall())}")
        except psycopg.Error as exc:
            out.append(f"filled before {exc.sqlstate}")
        c.execute("ROLLBACK")
    a.execute("DROP DATABASE omx_py WITH (FORCE)")
    return ", ".join(out)


def _undropped(a, am):
    """-> the rows and the changed rows of the first table, after ROLLBACK TO SAVEPOINT."""
    a.execute("BEGIN")
    try:
        for s in (_again(am) + _changed(am) + ["SAVEPOINT s"] + _again(am) + _new(am, 30)
                  + ["DELETE FROM omt WHERE id > 25", "ROLLBACK TO s"]):
            a.execute(s)
        return "rows={} changed={}".format(*a.execute("SELECT count(*), sum(v) FROM omt").fetchone())
    except psycopg.Error as exc:
        return exc.sqlstate
    finally:
        a.execute("ROLLBACK")


ORPHANS = ("SELECT count(*) FROM pgcolumnar.delete_vector d WHERE NOT EXISTS (SELECT 1 FROM pgcolumnar.row_group r "
           "WHERE r.storage_id = d.storage_id AND r.group_number = d.group_number)")


def _kept(a, *sqls, am="pgcolumnar", first=(), check=""):
    """Run sqls after a DELETE and an UPDATE in their transaction, which keep their marks in
    memory (#2760); -> None, or the error."""
    a.execute("DROP TABLE IF EXISTS omk")
    a.execute(f"CREATE TABLE omk (id int PRIMARY KEY, v int{check}) USING {am}")
    a.execute("INSERT INTO omk SELECT g, 0 FROM generate_series(1, 3000) g")
    a.execute("BEGIN")
    try:
        for sql in (*first, "DELETE FROM omk WHERE id = 3000",
                    "UPDATE omk SET v = 1 WHERE id = 2999", *sqls):
            a.execute(sql)
        a.execute("COMMIT")
    except psycopg.Error as e:
        a.execute("ROLLBACK")
        return f"ERROR {e.sqlstate}"
    return None


def _kept_few(a, b):
    """-> the delete locks that a holds after 2 rows, and after 2500 more; the rows left"""
    _kept(a)
    locks = ("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 101 "
             f"AND pid = {a.info.backend_pid}")
    a.execute("BEGIN")
    a.execute("DELETE FROM omk WHERE id = 1")
    a.execute("UPDATE omk SET v = 2 WHERE id = 2")
    few = _one(b, locks)
    a.execute("DELETE FROM omk WHERE id BETWEEN 11 AND 2510")
    many = _one(b, locks)
    a.execute("COMMIT")
    return f"{few} {many} " + _one(b, "SELECT count(*) || ' ' || sum(v) FROM omk")


def _kept_stats(a):
    """-> what stats counts just after kept marks, in a SELECT and in an EXECUTE"""
    stats = "SELECT sum(deletedrows) FROM pgcolumnar.stats('omk')"
    got = []
    for prepared in (False, True):
        _kept(a)
        a.execute("BEGIN")
        if prepared:
            a.execute(f"PREPARE oms_st AS {stats}")
        a.execute("DELETE FROM omk WHERE id = 1")
        a.execute("UPDATE omk SET v = 2 WHERE id = 2")
        got.append(str(_one(a, "EXECUTE oms_st" if prepared else stats)))
        a.execute("COMMIT")
    return " ".join(got)


def _kept_calls(a):
    """-> what stats and compact_rewrite say in an UPDATE's SET list, and in its trigger"""
    both = ("(SELECT sum(deletedrows) FROM pgcolumnar.stats('omk')) || ' ' || "
            "pgcolumnar.compact_rewrite('omk', 0.0, 0)")
    a.execute("CREATE TABLE omu (id int, n text)")
    a.execute("INSERT INTO omu VALUES (1, '')")
    a.execute("CREATE FUNCTION omu_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
              f"NEW.n := {both}; RETURN NEW; END $$")
    left = "SELECT n || ' ' || (SELECT count(*) FROM omk) FROM omu"
    in_set = _kept(a, f"UPDATE omu SET n = {both}") or _one(a, left)
    a.execute("CREATE TRIGGER omu_b BEFORE UPDATE ON omu FOR EACH ROW EXECUTE FUNCTION omu_t()")
    return in_set, _kept(a, "UPDATE omu SET id = 1") or _one(a, left)


def _kept_partition(a):
    """-> the rows left by a CLUSTER in a trigger that the UPDATE cannot know of"""
    a.execute("CREATE TABLE omp (p int) PARTITION BY LIST (p)")
    for p in (1, 2):
        a.execute(f"CREATE TABLE omp{p} PARTITION OF omp FOR VALUES IN ({p})")
    a.execute("INSERT INTO omp VALUES (1)")
    a.execute("CREATE FUNCTION omp_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
              "CLUSTER omk USING omk_pkey; RETURN NEW; END $$")
    a.execute("CREATE TRIGGER omp_b BEFORE INSERT ON omp2 FOR EACH ROW EXECUTE FUNCTION omp_t()")
    return (_kept(a, "UPDATE omp SET p = 2")
            or _one(a, "SELECT count(*) || ' ' || sum(v) || ' ' || (SELECT p FROM omp) FROM omk"))


# Code that an UPDATE runs without a function or trigger that it could know of (#2760)
ROUTES = """
CREATE TABLE omr_log (n bigint);
CREATE FUNCTION omr_do() RETURNS int LANGUAGE plpgsql AS $$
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
END $$;
CREATE FUNCTION omr_fx(i int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS $$ BEGIN RETURN i + omr_do(); END $$;
CREATE FUNCTION omr_t() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v + omr_do(); RETURN NEW; END $$;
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
"""


def _kept_routes(a, act, am="pgcolumnar"):
    """-> for each route: what the code got, and the rows and the sum left in omk"""
    out = []
    for r in ("check", "index", "gen", "key", "part", "query", "late"):
        cond = "v = 1"
        if r == "query":
            cond = "(SELECT count(*) FROM ts_stat('SELECT to_tsvector(omr_do()::text)')) > 0"
        a.execute(f"TRUNCATE omr_log, omr_{r}")
        a.execute(f"INSERT INTO omr_{r} VALUES (1)")
        a.execute(f"SET oms.act = '{act}'")     # a SET in the transaction would write the marks
        upd = (f"UPDATE omr_{r} SET v = 20 WHERE {cond}",)
        # the deferred trigger is queued before the marks are made
        out.append((_kept(a, am=am, first=upd) if r == "late" else _kept(a, *upd, am=am))
                   or _one(a, "SELECT (SELECT max(n) FROM omr_log) || ' ' || count(*) || ' ' || "
                              "coalesce(sum(v)::text, '_') FROM omk"))
        a.execute("RESET oms.act")
    return out


def _kept_export(a):
    """-> for each row of an UPDATE and of a DELETE: the exported rows and the count there"""
    a.execute("""
CREATE FUNCTION omr_e(i int) RETURNS int LANGUAGE plpgsql AS $$ DECLARE n bigint; m bigint; t text; BEGIN
	IF i = 2 THEN
		BEGIN n := pgcolumnar.export_parquet('omk', current_setting('data_directory') || '/omk.parquet');
			m := (SELECT count(*) FROM omk); RAISE division_by_zero;
		EXCEPTION WHEN division_by_zero THEN
			t := set_config('oms.log', current_setting('oms.log', true) || n || '=' || m || ' ', false);
		END;
	END IF;
	RETURN i;
END $$;""")
    out = []
    for sql in ("UPDATE omk SET v = 2 WHERE id IN (7, 8, 9)",
                "DELETE FROM omk WHERE id IN (7, 8, 9) AND omr_e(2) = 2"):
        a.execute("SET oms.log = ''")       # an INSERT for the result would write the marks
        out.append(_kept(a, sql, check=", CHECK (omr_e(v) >= 0)")
                   or _one(a, "SELECT current_setting('oms.log')"))
    return "/ ".join(out)


def _kept_marks(a, b):
    r = {"few": _kept_few(a, b), "stats": _kept_stats(a), "calls": _kept_calls(a),
         "partition": _kept_partition(a)}
    a.execute(ROUTES)
    r["routes"] = {act: _kept_routes(a, act)
                   for act in ("truncate", "caught", "stats", "rewrite", "parquet", "arrow")}
    r["routes"]["heap"] = _kept_routes(a, "truncate", "heap") + _kept_routes(a, "caught", "heap")
    r["export"] = _kept_export(a)
    # a query of an IMMUTABLE function shares the snapshot of the UPDATE around it
    a.execute("CREATE FUNCTION omr_q(i int) RETURNS int IMMUTABLE LANGUAGE plpgsql AS $$ BEGIN "
              "RETURN i + (SELECT count(*) FROM omr_log WHERE n < 0); END $$")
    a.execute("CREATE TABLE omr_same (v int CHECK (omr_q(v) < 100))")
    a.execute("INSERT INTO omr_same SELECT 1 FROM generate_series(1, 2000)")
    r["same"] = (_kept(a, "UPDATE omr_same SET v = v + 1")
                 or _one(a, "SELECT count(*) || ' ' || min(v) || ' ' || max(v) FROM omr_same"))
    r["cluster"] = (_kept(a, "CLUSTER omk USING omk_pkey")
                    or _one(a, "SELECT count(*) || ' ' || sum(v) FROM omk"))
    before = _one(a, ORPHANS)
    r["truncate"] = _kept(a, "TRUNCATE omk") or str(_one(a, ORPHANS) - before)
    r["do"] = (_kept(a, "CREATE TEMP TABLE omn (n int)",
                     "DO $$ BEGIN DELETE FROM omk WHERE id <= 2000; "
                     "INSERT INTO omn SELECT pgcolumnar.compact_rewrite('omk', 0.5, 0); END $$")
               or _one(a, "SELECT n || ' ' || (SELECT count(*) FROM omk) FROM omn"))
    return r


@pytest.fixture(scope="module")
def oms(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
        conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        conn.execute(f"CREATE DATABASE {DB}")
    log = pgc_cluster.datadir / "server.log"
    crashes = log.read_text(errors="replace").count("terminated by signal")
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        with psycopg.connect(dsn, autocommit=True) as a, psycopg.connect(dsn, autocommit=True) as b:
            a.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for am in ("heap", "pgcolumnar"):
                r[f"rr {am}"] = _arm(a, b, am, "REPEATABLE READ", None, B_DEL, A_DEL)
                r[f"ser {am}"] = _arm(a, b, am, "SERIALIZABLE", None, B_DEL, A_DEL)
                r[f"pre {am}"] = _arm(a, b, am, "REPEATABLE READ",
                                      "DELETE FROM oms WHERE id = 900", B_DEL, A_DEL)
                r[f"update {am}"] = _arm(a, b, am, "REPEATABLE READ", None, B_DEL,
                                         "UPDATE oms SET v = v + 1 WHERE id = 476")
                r[f"other update {am}"] = _arm(a, b, am, "REPEATABLE READ", None,
                                               "UPDATE oms SET v = v + 1000 WHERE id = 300", A_DEL)
                r[f"rc {am}"] = _arm(a, b, am, "READ COMMITTED",
                                     "DELETE FROM oms WHERE id = 900", B_DEL, A_DEL, second=True)
                _arm(a, b, am, "REPEATABLE READ", None, B_DEL, A_DEL)
                r[f"after {am}"] = _one(b, SEEN)
                r[f"skew {am}"] = _skew(a, b, am, None)
                r[f"skew marked {am}"] = _skew(a, b, am, "DELETE FROM oms2 WHERE id = 900")
                r[f"insert skew {am}"] = _insert_skew(a, b, am)
                r[f"many {am}"], r[f"scans {am}"] = _many(a, am)
                r[f"undone {am}"] = _undone(a, b, am)
                r[f"refilled {am}"] = _refilled(a, am)
                r[f"other table {am}"] = _other_table(a, am)
                r[f"twice {am}"] = _twice(a, am)
                r[f"recreated {am}"] = _recreated(a, pgc_cluster.dsn(), am)
                r[f"undropped {am}"] = _undropped(a, am)
            # 400 of 4000 rows deleted and committed, 200 more by this transaction: 15%.
            # Counting the committed marks again in its own version would give 25%.
            a.execute("DROP TABLE oms")
            a.execute("CREATE TABLE oms (id int, v int) USING pgcolumnar")
            a.execute("INSERT INTO oms SELECT g, g FROM generate_series(1, 4000) g")
            a.execute("DELETE FROM oms WHERE id <= 400")
            a.execute("BEGIN")
            a.execute("DELETE FROM oms WHERE id BETWEEN 401 AND 600")
            r["rewritten"] = tuple(_one(a, f"SELECT pgcolumnar.compact_rewrite('oms', {f})")
                                   for f in (0.20, 0.12))
            a.execute("COMMIT")
            r["kept"] = _kept_marks(a, b)
        r["crashes"] = log.read_text(errors="replace").count("terminated by signal") - crashes
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


CASES = [
    ("rr", "205,206,207,300=300,900",
     "at REPEATABLE READ a transaction's own DELETE does not show it a delete committed after its snapshot"),
    ("ser", "205,206,207,300=300,900",
     "at SERIALIZABLE a transaction's own DELETE does not show it a delete committed after its snapshot"),
    ("pre", "205,206,207,300=300",
     "at REPEATABLE READ a transaction sees its own DELETE in a row group that already had a committed delete"),
    ("update", "205,206,207,300=300,476,900",
     "at REPEATABLE READ a transaction's own UPDATE does not show it a delete committed after its snapshot"),
    ("other update", "205,206,207,300=300,900",
     "at REPEATABLE READ a transaction's own DELETE does not hide a row another transaction updated after its snapshot"),
    ("rc", "300=300|300=300",
     "at READ COMMITTED a statement after a transaction's own DELETE sees a delete committed before it"),
    ("after", "300=300,900",
     "after COMMIT another session sees both transactions' deletes"),
    ("skew", "40001",
     "at SERIALIZABLE a write skew over two tables fails with 40001"),
    ("skew marked", "40001",
     "at SERIALIZABLE a write skew fails with 40001 when the table read already had a committed delete"),
    ("insert skew", "40001",
     "at SERIALIZABLE a transaction that inserted fails with 40001 when it reads rows another transaction deleted after its snapshot"),
    ("many", "old=4000 left=3700",
     "after 300 one-row DELETEs a transaction sees all of them, and a cursor older than them sees none"),
    ("undone", "205,206,207,300=300,900",
     "after ROLLBACK TO SAVEPOINT a transaction's next DELETE does not show it a delete committed after its snapshot"),
    ("refilled", "update 1, delete 1, upsert 1, lock 1",
     "after TRUNCATE in the transaction that created the table, the new rows can be updated, deleted, upserted and locked"),
    ("other table", "20 20",
     "after TRUNCATE in the transaction that created a table, a cursor on another table still sees the rows of its snapshot and no others"),
    ("twice", "21000",
     "after TRUNCATE in the transaction that created the table, an upsert that proposes one key twice fails with 21000"),
    ("recreated", "update 1, delete 1, upsert 1, lock 1, twice 21000, filled before 1",
     "after DROP and CREATE EXTENSION in a transaction that changed a table, the rows of a new table can be updated, deleted, upserted and locked"),
    ("undropped", "rows=2984 changed=1",
     "after a transaction undoes DROP and CREATE EXTENSION, the table it changed before them still has its changes"),
]

HEAP_CASES = [
    ("rr", "205,206,207,300=300,900",
     "heap control: at REPEATABLE READ a transaction's own DELETE does not show it a delete committed after its snapshot"),
    ("ser", "205,206,207,300=300,900",
     "heap control: at SERIALIZABLE a transaction's own DELETE does not show it a delete committed after its snapshot"),
    ("pre", "205,206,207,300=300",
     "heap control: at REPEATABLE READ a transaction sees its own DELETE in a row group that already had a committed delete"),
    ("update", "205,206,207,300=300,476,900",
     "heap control: at REPEATABLE READ a transaction's own UPDATE does not show it a delete committed after its snapshot"),
    ("other update", "205,206,207,300=300,900",
     "heap control: at REPEATABLE READ a transaction's own DELETE does not hide a row another transaction updated after its snapshot"),
    ("rc", "300=300|300=300",
     "heap control: at READ COMMITTED a statement after a transaction's own DELETE sees a delete committed before it"),
    ("after", "300=300,900",
     "heap control: after COMMIT another session sees both transactions' deletes"),
    ("skew", "40001",
     "heap control: at SERIALIZABLE a write skew over two tables fails with 40001"),
    ("skew marked", "40001",
     "heap control: at SERIALIZABLE a write skew fails with 40001 when the table read already had a committed delete"),
    ("insert skew", "40001",
     "heap control: at SERIALIZABLE a transaction that inserted fails with 40001 when it reads rows another transaction deleted after its snapshot"),
    ("many", "old=4000 left=3700",
     "heap control: after 300 one-row DELETEs a transaction sees all of them, and a cursor older than them sees none"),
    ("undone", "205,206,207,300=300,900",
     "heap control: after ROLLBACK TO SAVEPOINT a transaction's next DELETE does not show it a delete committed after its snapshot"),
    ("refilled", "update 1, delete 1, upsert 1, lock 1",
     "heap control: after TRUNCATE in the transaction that created the table, the new rows can be updated, deleted, upserted and locked"),
    ("other table", "20 20",
     "heap control: after TRUNCATE in the transaction that created a table, a cursor on another table still sees the rows of its snapshot and no others"),
    ("twice", "21000",
     "heap control: after TRUNCATE in the transaction that created the table, an upsert that proposes one key twice fails with 21000"),
    ("recreated", "update 1, delete 1, upsert 1, lock 1, twice 21000, filled before 1",
     "heap control: after DROP and CREATE EXTENSION in a transaction that changed a table, the rows of a new table can be updated, deleted, upserted and locked"),
    ("undropped", "rows=2984 changed=1",
     "heap control: after a transaction undoes DROP and CREATE EXTENSION, the table it changed before them still has its changes"),
]


@pytest.mark.parametrize("key,want,name", HEAP_CASES, ids=[c[0].replace(" ", "_") for c in HEAP_CASES])
def test_own_marks_heap(oms, expect, key, want, name):
    expect.text(oms[f"{key} heap"], want, name)


@pytest.mark.parametrize("key,want,name", CASES, ids=[c[0].replace(" ", "_") for c in CASES])
def test_own_marks(oms, expect, key, want, name):
    expect.text(oms[f"{key} pgcolumnar"], want, name)


def test_many_own_deletes_search(oms, expect):
    n = oms["scans pgcolumnar"]
    expect.text("yes" if n < 100 else f"no ({n})", "yes",
                "the last 100 of 300 one-row DELETEs in a transaction search the index of the delete marks fewer than 100 times")


def test_own_marks_compact_rewrite_count(oms, expect):
    expect.text("at 20%: {}|at 12%: {}|".format(*oms["rewritten"]), "at 20%: 0|at 12%: 1|",
                "compact_rewrite counts the committed deletes and the transaction's own once each")


def test_own_marks_before_a_cluster(oms, expect):
    expect.text(oms["kept"]["cluster"], "2999 1",
                "a CLUSTER after a DELETE and an UPDATE in its transaction keeps each row once")


def test_own_marks_kept_are_few(oms, expect):
    """One transaction that kept the shared table full made a DELETE of another session 250 times slower."""
    expect.text(oms["kept"]["few"], "0 1 498 3",
                "a transaction keeps the delete marks of 2 rows in memory, and has written them when it has deleted 2500 more")


def test_own_marks_kept_and_stats(oms, expect):
    """The two rows committed before are marked too, so a count of 2 more makes 4."""
    expect.text(oms["kept"]["stats"], "4 4",
                "pgcolumnar.stats counts the rows that a DELETE and an UPDATE just before it in the transaction marked, in a SELECT and in an EXECUTE")


def test_own_marks_and_a_function_in_an_update(oms, expect):
    expect.text(oms["kept"]["calls"][0], "2 1 2999",
                "an UPDATE that calls stats and compact_rewrite after a DELETE and an UPDATE in its transaction counts their rows and rewrites their group")


def test_own_marks_and_a_trigger_of_an_update(oms, expect):
    expect.text(oms["kept"]["calls"][1], "2 1 2999", "an UPDATE whose trigger calls them does the same")


def test_own_marks_and_a_trigger_of_one_partition(oms, expect):
    expect.text(oms["kept"]["partition"], "2999 1 2",
                "a CLUSTER in a trigger that only the partition has to which an UPDATE moves a row keeps each row once")


def test_own_marks_routes_heap_control(oms, expect):
    expect.text(", ".join(oms["kept"]["routes"]["heap"]), ", ".join(["0 0 _"] * 7 + ["0 2999 1"] * 7),
                 "heap control: code that an UPDATE of another table runs by seven routes, after a DELETE and an UPDATE, truncates the table, also in a block that fails")


def test_own_marks_routes_truncate(oms, expect):
    expect.text(", ".join(oms["kept"]["routes"]["truncate"]), ", ".join(["0 0 _"] * 7),
                 "code that an UPDATE of another table runs by seven routes, after a DELETE and an UPDATE, truncates the table")


def test_own_marks_routes_caught(oms, expect):
    expect.text(", ".join(oms["kept"]["routes"]["caught"]), ", ".join(["0 2999 1"] * 7),
                 "the same code truncates the table in a block that fails, and the rows are as before")


def test_own_marks_routes_stats(oms, expect):
    expect.text(", ".join(oms["kept"]["routes"]["stats"]), ", ".join(["2 2999 1"] * 7),
                 "the same code finds the deleted rows in pgcolumnar.stats")


def test_own_marks_routes_rewrite(oms, expect):
    expect.text(", ".join(oms["kept"]["routes"]["rewrite"]), ", ".join(["1 2999 1"] * 7),
                 "the same code rewrites the group of the deleted rows with compact_rewrite")


def test_own_marks_routes_parquet(oms, expect):
    expect.text(", ".join(oms["kept"]["routes"]["parquet"]), ", ".join(["2999 2999 1"] * 7),
                "the same code exports the table with export_parquet, without the deleted rows and the old versions")


def test_own_marks_routes_arrow(oms, expect):
    expect.text(", ".join(oms["kept"]["routes"]["arrow"]), ", ".join(["2999 2999 1"] * 7),
                "the same code exports the table with export_arrow, without the deleted rows and the old versions")


def test_own_marks_and_an_export_for_each_row(oms, expect):
    expect.text(oms["kept"]["export"],
                "2999=2999 2999=2999 2999=2999 / 2999=2999 2998=2998 2997=2997 ",
                "an export that an UPDATE or DELETE of the same table runs for each row, in a block that fails, sees what a count there sees")


def test_own_marks_and_a_query_under_one_snapshot(oms, expect):
    expect.text(oms["kept"]["same"], "2000 2 2",
                "an UPDATE whose CHECK runs a query under the same snapshot, after a DELETE and an UPDATE, changes each row once")


def test_own_marks_before_a_truncate(oms, expect):
    expect.text(oms["kept"]["truncate"], "0",
                "a TRUNCATE after a DELETE and an UPDATE in its transaction leaves no delete mark of the old rows")


def test_own_marks_and_a_rewrite_in_a_do_block(oms, expect):
    expect.text(oms["kept"]["do"], "1 999",
                "in a DO block after a DELETE in its transaction, a compact_rewrite takes the group that the block deleted from")


def test_own_marks_no_crash(oms, expect):
    expect.num(oms["crashes"], 0, "no backend was terminated by a signal")
