"""import_arrow and import_parquet fire the triggers and check the foreign keys a COPY
FROM fires and checks (#2367): the pytest twin of `test/import_triggers.sh`, with the
same check names.

The importers called ExecARInsertTriggers only from their index maintenance, so with no
index on the target no foreign key was checked and no AFTER ROW trigger fired: a row an
INSERT refuses with 23503 was stored. Nothing called ExecBRInsertTriggers,
ExecBSInsertTriggers or ExecASInsertTriggers, so BEFORE ROW and statement triggers never
fired, index or not. And with an index and a row trigger, the transaction ended with a
WARNING that a TupleDesc was not released. Each row now goes through what CopyFrom does
with it, in its order, between the statement triggers and inside an after-trigger query
level of the import's own.

The oracle for each behaviour is COPY FROM of the same rows into a heap table of the
same shape with the same triggers: the events the triggers log, in order, the rows
stored and the count. A refusal is compared with an ordinary INSERT of the refused row
into the same table: same SQLSTATE, message and DETAIL, nothing stored. Each oracle is
asserted as a premise first.

The file holds four rows, (1,10) (2,20) (3,30) (4,40). The BEFORE ROW trigger skips id 2
and multiplies v by 100 for id 3, so a correct load stores three rows, 1=10 3=3000 4=40,
and returns 3. A second file adds a text column, for a BEFORE trigger that rewrites it:
the rewritten value must be what is stored. A partition's own BEFORE trigger that moves a
row outside the bound must be refused, as INSERT refuses it, since the partition
constraint is checked on the row it returned.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each test
asserts one reading. The files live in `server_dir`, because the backend writes and
reads them.
"""
import os

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_import_triggers"
IMPORTERS = ["arrow", "parquet"]
REPLICA = "SET session_replication_role = replica"
EVENTS = "SELECT coalesce(string_agg(e, ',' ORDER BY seq), '') FROM ev"
COUNTS = ("SELECT count(*) FILTER (WHERE e = 's_bs') || ' ' || count(*) FILTER (WHERE e LIKE 'r_br:%') "
          "|| ' ' || count(*) FILTER (WHERE e LIKE 'r_ar:%') || ' ' || count(*) FILTER (WHERE e = 's_as') "
          "|| ' ' || string_agg(e, '') FILTER (WHERE e LIKE 's_nt:%') FROM ev")
GROWS = "SELECT string_agg(id || '=' || v || '=' || g, ',' ORDER BY id) FROM {}"
TROWS = "SELECT string_agg(id || '=' || s, ',' ORDER BY id) FROM {}"

ALL_TRIGGERS = """
CREATE TRIGGER s_bs BEFORE INSERT ON {t} FOR EACH STATEMENT EXECUTE FUNCTION it_log();
CREATE TRIGGER r_br BEFORE INSERT ON {t} FOR EACH ROW EXECUTE FUNCTION it_br();
CREATE TRIGGER r_ar AFTER INSERT ON {t} FOR EACH ROW EXECUTE FUNCTION it_log();
CREATE TRIGGER s_as AFTER INSERT ON {t} FOR EACH STATEMENT EXECUTE FUNCTION it_log();
CREATE TRIGGER s_nt AFTER INSERT ON {t} REFERENCING NEW TABLE AS nt FOR EACH STATEMENT EXECUTE FUNCTION it_nt();
"""
FUNCTIONS = """
CREATE TABLE ev (seq serial, e text);
CREATE FUNCTION it_log() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_LEVEL = 'ROW' THEN
        INSERT INTO ev (e) VALUES (TG_NAME || ':' || NEW.id || '=' || NEW.v);
    ELSE
        INSERT INTO ev (e) VALUES (TG_NAME);
    END IF;
    RETURN NEW;
END $$;
CREATE FUNCTION it_br() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO ev (e) VALUES (TG_NAME || ':' || NEW.id || '=' || NEW.v);
    IF NEW.id = 2 THEN RETURN NULL; END IF;
    IF NEW.id = 3 THEN NEW.v := NEW.v * 100; END IF;
    RETURN NEW;
END $$;
CREATE FUNCTION it_txt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.s := upper(NEW.s) || '-' || repeat(NEW.s, 3) || NEW.id;
    RETURN NEW;
END $$;
CREATE FUNCTION it_mv() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.id = 3 THEN NEW.id := NEW.id * 100; END IF;
    RETURN NEW;
END $$;
CREATE FUNCTION it_nt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO ev (e) SELECT TG_NAME || ':' || count(*) || '/' || coalesce(sum(v), 0) FROM nt;
    RETURN NULL;
END $$;
"""


def _scalar(c, sql):
    return c.execute(sql).fetchone()[0]


@pytest.fixture(scope="module")
def it(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        d = server_dir
        os.makedirs(d / "it_two", exist_ok=True)
        os.chmod(d / "it_two", 0o777)
        log = pgc_cluster.datadir / "server.log"

        def imp(i, t, f="it_src"):
            return f"SELECT pgcolumnar.import_{i}('{t}', '{d}/{f}.{i}')"

        def copy(t, f="it_src"):
            return f"COPY {t} FROM '{d}/{f}.csv' CSV"

        with psycopg.connect(dsn, autocommit=True) as c:
            def run(*stmts):
                """Run the statements on one session, as one psql -c does: a failure
                stops the rest and is raised."""
                last = None
                with psycopg.connect(dsn, autocommit=True) as s:
                    for st in stmts:
                        cur = s.execute(st)
                        last = cur.fetchone() if cur.description else None
                return last

            def load(t, sql, pre=None):
                """-> N|events|rows: t and ev emptied, then pre and sql on one session. N
                is what sql returned (an import's count) or, when it returned nothing (a
                COPY), the rows t holds."""
                c.execute(f"TRUNCATE {t}")
                c.execute("TRUNCATE ev")
                try:
                    got = run(*([pre] if pre else []), sql)
                except psycopg.Error as e:
                    # unique per failure, so two failed loads never compare equal
                    return query_error(f"{e.sqlstate} {e.diag.message_primary}")
                n = got[0] if got else _scalar(c, f"SELECT count(*) FROM {t}")
                rows = _scalar(c, f"SELECT coalesce(string_agg(id || '=' || v, ',' ORDER BY id), '') FROM {t}")
                return f"{n}|{_scalar(c, EVENTS)}|{rows}"

            def outcome(sql, t):
                """-> SQLSTATE|message|DETAIL|rows=N, N the rows of t after sql; or
                ok|rows=N when sql ran. t is emptied first; sql is a list of statements
                run on one session."""
                c.execute(f"TRUNCATE {t}")
                try:
                    run(*sql)
                    head = "ok"
                except psycopg.Error as e:
                    dg = e.diag
                    head = f"{e.sqlstate or 'none'}|{dg.message_primary or ''}|{dg.message_detail or ''}"
                return f"{head}|rows={_scalar(c, f'SELECT count(*) FROM {t}')}"

            for sql in [
                "CREATE EXTENSION IF NOT EXISTS pgcolumnar",
                "CREATE TABLE src (id int, v int) USING pgcolumnar",
                "INSERT INTO src VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
                "CREATE TABLE src0 (id int, v int) USING pgcolumnar",
                "CREATE TABLE src3 (id int, v int, g int) USING pgcolumnar",
                "INSERT INTO src3 SELECT id, v, 0 FROM src",
                "CREATE TABLE srct (id int, v int, s text) USING pgcolumnar",
                "INSERT INTO srct VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c'), (4, 40, 'd')",
                f"SELECT pgcolumnar.export_arrow('src', '{d}/it_src.arrow')",
                f"SELECT pgcolumnar.export_parquet('src', '{d}/it_src.parquet')",
                f"SELECT pgcolumnar.export_parquet('src', '{d}/it_two/a.parquet')",
                f"SELECT pgcolumnar.export_parquet('src', '{d}/it_two/b.parquet')",
                f"SELECT pgcolumnar.export_arrow('src0', '{d}/it_empty.arrow')",
                f"SELECT pgcolumnar.export_parquet('src0', '{d}/it_empty.parquet')",
                f"SELECT pgcolumnar.export_arrow('src3', '{d}/it_src3.arrow')",
                f"SELECT pgcolumnar.export_parquet('src3', '{d}/it_src3.parquet')",
                f"SELECT pgcolumnar.export_arrow('srct', '{d}/it_srct.arrow')",
                f"SELECT pgcolumnar.export_parquet('srct', '{d}/it_srct.parquet')",
                f"COPY (SELECT * FROM src ORDER BY id) TO '{d}/it_src.csv' CSV",
                f"COPY src0 TO '{d}/it_empty.csv' CSV",
                f"COPY (SELECT * FROM srct ORDER BY id) TO '{d}/it_srct.csv' CSV",
                FUNCTIONS,
                "CREATE TABLE ip (p int PRIMARY KEY)",
                "INSERT INTO ip VALUES (10), (20), (30)",
                "CREATE TABLE ip4 (p int PRIMARY KEY)",
                "INSERT INTO ip4 VALUES (10), (20), (30), (40)",
                # every trigger kind: at with no index, ati with one, ht the heap oracle
                "CREATE TABLE at (id int, v int) USING pgcolumnar",
                "CREATE TABLE ati (id int PRIMARY KEY, v int) USING pgcolumnar",
                "CREATE TABLE ht (id int, v int)",
                ALL_TRIGGERS.format(t="at"), ALL_TRIGGERS.format(t="ati"), ALL_TRIGGERS.format(t="ht"),
                # foreign keys
                "CREATE TABLE fk (id int, v int REFERENCES ip) USING pgcolumnar",
                "CREATE TABLE fki (id int PRIMARY KEY, v int REFERENCES ip) USING pgcolumnar",
                "CREATE TABLE fkd (id int, v int REFERENCES ip DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar",
                "CREATE TABLE fk4 (id int, v int REFERENCES ip4) USING pgcolumnar",
                "CREATE TABLE hfk (id int, v int REFERENCES ip)",
                "CREATE TABLE hfkd (id int, v int REFERENCES ip DEFERRABLE INITIALLY DEFERRED)",
            ]:
                c.execute(sql)
            # a BEFORE trigger and a CHECK, and a generated column
            for t, cols in [("ckb", "(id int, v int CHECK (v < 1000))"),
                            ("cks", "(id int, v int CHECK (v <> 20))"),
                            ("gb", "(id int, v int, g int GENERATED ALWAYS AS (v + 1) STORED)")]:
                for name, am in [(t, " USING pgcolumnar"), ("h" + t, "")]:
                    c.execute(f"CREATE TABLE {name} {cols}{am}")
                    c.execute(f"CREATE TRIGGER r_br BEFORE INSERT ON {name} FOR EACH ROW EXECUTE FUNCTION it_br()")
            # a BEFORE trigger that rewrites a text column: the new value lives in the
            # trigger's memory until the row is written
            for t, am in [("tb", " USING pgcolumnar"), ("htb", "")]:
                c.execute(f"CREATE TABLE {t} (id int, v int, s text){am}")
                c.execute(f"CREATE TRIGGER r_bt BEFORE INSERT ON {t} FOR EACH ROW EXECUTE FUNCTION it_txt()")
            # a partition whose own BEFORE trigger moves id 3 outside its bound
            for p, am in [("pm", " USING pgcolumnar"), ("hpm", "")]:
                c.execute(f"CREATE TABLE {p} (id int, v int) PARTITION BY RANGE (id)")
                c.execute(f"CREATE TABLE {p}1 PARTITION OF {p} FOR VALUES FROM (0) TO (100){am}")
                c.execute(f"CREATE TRIGGER r_mv BEFORE INSERT ON {p}1 FOR EACH ROW EXECUTE FUNCTION it_mv()")
            # a partition
            for p, am in [("pp", " USING pgcolumnar"), ("hpp", "")]:
                c.execute(f"CREATE TABLE {p} (id int, v int) PARTITION BY RANGE (id)")
                c.execute(f"CREATE TABLE {p}1 PARTITION OF {p} FOR VALUES FROM (0) TO (100){am}")
                c.execute(f"CREATE TRIGGER s_bs BEFORE INSERT ON {p} FOR EACH STATEMENT EXECUTE FUNCTION it_log()")
                c.execute(f"CREATE TRIGGER r_br BEFORE INSERT ON {p} FOR EACH ROW EXECUTE FUNCTION it_br()")
                c.execute(f"CREATE TRIGGER r_ar AFTER INSERT ON {p} FOR EACH ROW EXECUTE FUNCTION it_log()")
                c.execute(f"CREATE TRIGGER p_bs BEFORE INSERT ON {p}1 FOR EACH STATEMENT EXECUTE FUNCTION it_log()")
            # WHEN conditions; triggers disabled, ALWAYS and REPLICA
            for t, am in [("wt", " USING pgcolumnar"), ("hwt", ""), ("dt", " USING pgcolumnar"), ("hdt", "")]:
                c.execute(f"CREATE TABLE {t} (id int, v int){am}")
            for t in ["wt", "hwt"]:
                c.execute(f"CREATE TRIGGER r_bw BEFORE INSERT ON {t} FOR EACH ROW WHEN (NEW.id % 2 = 0) "
                          "EXECUTE FUNCTION it_log()")
                c.execute(f"CREATE TRIGGER r_aw AFTER INSERT ON {t} FOR EACH ROW WHEN (NEW.v > 15) "
                          "EXECUTE FUNCTION it_log()")
            for t in ["dt", "hdt"]:
                for g in ["t_a", "t_d", "t_o", "t_r"]:
                    c.execute(f"CREATE TRIGGER {g} AFTER INSERT ON {t} FOR EACH ROW EXECUTE FUNCTION it_log()")
                c.execute(f"ALTER TABLE {t} DISABLE TRIGGER t_d")
                c.execute(f"ALTER TABLE {t} ENABLE ALWAYS TRIGGER t_a")
                c.execute(f"ALTER TABLE {t} ENABLE REPLICA TRIGGER t_r")
            # an index and a row trigger
            c.execute("CREATE TABLE li (id int PRIMARY KEY, v int) USING pgcolumnar")
            c.execute("CREATE TRIGGER r_ar AFTER INSERT ON li FOR EACH ROW EXECUTE FUNCTION it_log()")

            # every trigger kind, index or not
            r["ht"] = load("ht", copy("ht"))
            for i in IMPORTERS:
                r[("at", i)] = load("at", imp(i, "at"))
                r[("ati", i)] = load("ati", imp(i, "ati"))
            r["ht0"] = load("ht", copy("ht", "it_empty"))
            for i in IMPORTERS:
                r[("empty", i)] = load("at", imp(i, "at", "it_empty"))
            c.execute("TRUNCATE ht")
            c.execute("TRUNCATE ev")
            c.execute("INSERT INTO ht SELECT * FROM src UNION ALL SELECT * FROM src")
            r["ht2"] = _scalar(c, COUNTS)
            c.execute("TRUNCATE at")
            c.execute("TRUNCATE ev")
            try:
                n = _scalar(c, f"SELECT pgcolumnar.import_parquet('at', '{d}/it_two')")
            except psycopg.Error as e:
                n = e.sqlstate
            r["two"] = f"{n}|{_scalar(c, COUNTS)}"

            # foreign keys
            r["hfk"] = "|".join(outcome([copy("hfk")], "hfk").split("|")[i] for i in (0, 3))
            for i in IMPORTERS:
                for t in ["fk", "fki"]:
                    r[("fk", i, t)] = (outcome([imp(i, t)], t), outcome([f"INSERT INTO {t} VALUES (4, 40)"], t))
                r[("fk4", i)] = outcome([imp(i, "fk4")], "fk4")
            o = outcome(["BEGIN", copy("hfkd"), "COMMIT"], "hfkd").split("|")
            r["hfkd"] = f"{o[0]}|{o[3]} " + outcome(["BEGIN", copy("hfkd"), "INSERT INTO ip VALUES (40)", "COMMIT"],
                                                    "hfkd")
            c.execute("TRUNCATE hfkd")
            c.execute("DELETE FROM ip WHERE p = 40")
            for i in IMPORTERS:
                r[("fkd", i)] = (outcome(["BEGIN", imp(i, "fkd"), "COMMIT"], "fkd"),
                                 outcome(["BEGIN", "INSERT INTO fkd VALUES (4, 40)", "COMMIT"], "fkd"))
                r[("fkd late", i)] = outcome(["BEGIN", imp(i, "fkd"), "INSERT INTO ip VALUES (40)", "COMMIT"], "fkd")
                c.execute("TRUNCATE fkd")
                c.execute("DELETE FROM ip WHERE p = 40")

            # a BEFORE trigger runs before the generated columns and the constraints
            o = outcome([copy("hckb")], "hckb").split("|")
            r["hckb"] = f"{o[0]}|{o[2]}|{o[3]}"
            r["hcks"] = outcome([copy("hcks")], "hcks")
            c.execute("TRUNCATE hgb")
            c.execute(f"COPY hgb (id, v) FROM '{d}/it_src.csv' CSV")
            r["hgb"] = _scalar(c, GROWS.format("hgb"))
            for i in IMPORTERS:
                r[("ckb", i)] = (outcome([imp(i, "ckb")], "ckb"), outcome(["INSERT INTO ckb VALUES (3, 30)"], "ckb"))
                r[("cks", i)] = outcome([imp(i, "cks")], "cks")
                c.execute("TRUNCATE gb")
                try:
                    n = _scalar(c, imp(i, "gb", "it_src3"))
                except psycopg.Error as e:
                    n = e.sqlstate
                r[("gb", i)] = f"{n}|{_scalar(c, GROWS.format('gb'))}"

            c.execute("TRUNCATE htb")
            c.execute(copy("htb", "it_srct"))
            r["htb"] = _scalar(c, TROWS.format("htb"))
            for i in IMPORTERS:
                c.execute("TRUNCATE tb")
                try:
                    n = _scalar(c, imp(i, "tb", "it_srct"))
                except psycopg.Error as e:
                    n = e.sqlstate
                r[("tb", i)] = f"{n}|{_scalar(c, TROWS.format('tb'))}"

            # a partition, named directly
            r["hpp"] = load("hpp1", copy("hpp1"))
            for i in IMPORTERS:
                r[("pp", i)] = load("pp1", imp(i, "pp1"))
            o = outcome([copy("hpm1")], "hpm1").split("|")
            r["hpm"] = f"{o[0]}|{o[2]}|{o[3]}"
            for i in IMPORTERS:
                r[("pm", i)] = (outcome([imp(i, "pm1")], "pm1"), outcome(["INSERT INTO pm1 VALUES (3, 30)"], "pm1"))

            # WHEN, DISABLE TRIGGER, ENABLE ALWAYS and REPLICA, session_replication_role
            r["hwt"] = load("hwt", copy("hwt"))
            r["hdt"] = load("hdt", copy("hdt"))
            r["hdtr"] = load("hdt", copy("hdt"), REPLICA)
            r["hfk replica"] = outcome([REPLICA, copy("hfk")], "hfk")
            for i in IMPORTERS:
                r[("wt", i)] = load("wt", imp(i, "wt"))
                r[("dt", i)] = load("dt", imp(i, "dt"))
                r[("dtr", i)] = load("dt", imp(i, "dt"), REPLICA)
                r[("fk replica", i)] = outcome([REPLICA, imp(i, "fk")], "fk")

            # an index and a row trigger leave nothing pinned
            for i in IMPORTERS:
                off = log.stat().st_size
                c.execute("TRUNCATE li")
                warned = []
                with psycopg.connect(dsn, autocommit=True) as s:
                    s.add_notice_handler(
                        lambda dg: warned.append(dg.message_primary) if dg.severity_nonlocalized == "WARNING" else None)
                    try:
                        n = s.execute(imp(i, "li")).fetchone()[0]
                    except psycopg.Error as e:
                        n = e.sqlstate
                with open(log, "rb") as f:
                    f.seek(off)
                    in_log = f.read().decode(errors="replace").count("WARNING")
                r[("leak", i)] = f"{n}|client={len(warned)}|log={in_log}"
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- every trigger kind, index or not
def test_copy_into_a_heap_table_fires_every_trigger(it, expect):
    expect.text(it["ht"], "3|s_bs,r_br:1=10,r_br:2=20,r_br:3=30,r_br:4=40,r_ar:1=10,r_ar:3=3000,r_ar:4=40,"
                          "s_as,s_nt:3/3050|1=10,3=3000,4=40",
                "premise: COPY FROM into a heap table fires the statement, row and transition-table triggers, "
                "skipping row 2 and storing row 3 as the trigger changed it")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_without_an_index_fires_every_trigger(it, expect, i):
    expect.text(it[("at", i)], it["ht"],
                f"import_{i} into at, with no index, fires every trigger as COPY FROM does and returns the rows it stored")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_with_an_index_fires_every_trigger_once(it, expect, i):
    expect.text(it[("ati", i)], it["ht"],
                f"import_{i} into ati, with an index, fires every trigger as COPY FROM does, each AFTER ROW trigger once")


def test_copy_of_an_empty_file_fires_the_statement_triggers(it, expect):
    expect.text(it["ht0"], "0|s_bs,s_as,s_nt:0/0|",
                "premise: COPY FROM an empty file into a heap table fires each statement trigger once")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_of_an_empty_file_fires_the_statement_triggers(it, expect, i):
    expect.text(it[("empty", i)], it["ht0"],
                f"import_{i} of an empty file fires each statement trigger once, as COPY FROM does")


def test_insert_select_fires_each_statement_trigger_once(it, expect):
    expect.text(it["ht2"], "1 8 6 1 s_nt:6/6100",
                "premise: an INSERT ... SELECT of two copies of the rows into a heap table fires each statement "
                "trigger once and each row trigger per row")


def test_import_parquet_of_a_directory_is_one_statement(it, expect):
    expect.text(it["two"], f"6|{it['ht2']}",
                "import_parquet of a directory of two files fires each statement trigger once, as one INSERT does")


# ---- foreign keys
def test_copy_into_a_heap_table_checks_the_foreign_key(it, expect):
    expect.text(it["hfk"], "23503|rows=0",
                "premise: COPY FROM into a heap table refuses the row whose key is not in the referenced table")


@pytest.mark.parametrize("i", IMPORTERS)
@pytest.mark.parametrize("t", ["fk", "fki"])
def test_import_checks_the_foreign_key(it, expect, i, t):
    got, want = it[("fk", i, t)]
    expect.text(got, want, f"import_{i} into {t} refuses the row with no referenced key as an INSERT does, "
                           "and stores nothing")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_stores_rows_that_satisfy_the_foreign_key(it, expect, i):
    expect.text(it[("fk4", i)], "ok|rows=4",
                f"import_{i} into fk4, whose foreign key every row satisfies, stores every row")


def test_copy_into_a_heap_table_defers_the_foreign_key(it, expect):
    expect.text(it["hfkd"], "23503|rows=0 ok|rows=4",
                "premise: a heap table's deferred foreign key refuses COPY FROM at COMMIT, and not when the key "
                "arrives before it")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_defers_the_foreign_key_to_commit(it, expect, i):
    got, want = it[("fkd", i)]
    expect.text(got, want, f"import_{i} into fkd, whose foreign key is deferred, is refused at COMMIT as an INSERT is")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_commits_when_the_key_arrives_before_commit(it, expect, i):
    expect.text(it[("fkd late", i)], "ok|rows=4",
                f"import_{i} into fkd commits when the missing key is inserted before COMMIT")


# ---- a BEFORE trigger runs before the generated columns and the constraints
def test_copy_refuses_the_row_the_before_trigger_broke(it, expect):
    expect.text(it["hckb"], "23514|Failing row contains (3, 3000).|rows=0",
                "premise: COPY FROM into a heap table refuses the row its BEFORE trigger raised past the CHECK")


def test_copy_stores_the_file_when_the_before_trigger_skips_the_bad_row(it, expect):
    expect.text(it["hcks"], "ok|rows=3",
                "premise: COPY FROM into a heap table stores the file when its BEFORE trigger skips the one row the "
                "CHECK refuses")


def test_copy_computes_the_generated_column_after_the_before_trigger(it, expect):
    expect.text(it["hgb"], "1=10=11,3=3000=3001,4=40=41",
                "premise: COPY FROM into a heap table computes the generated column from the row the BEFORE "
                "trigger returned")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_refuses_the_row_the_before_trigger_broke(it, expect, i):
    got, want = it[("ckb", i)]
    expect.text(got, want, f"import_{i} into ckb refuses the row its BEFORE trigger raised past the CHECK, "
                           "as an INSERT does")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_checks_after_the_before_trigger_skips(it, expect, i):
    expect.text(it[("cks", i)], "ok|rows=3",
                f"import_{i} into cks stores the file, its BEFORE trigger skipping the one row the CHECK refuses")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_computes_the_generated_column_after_the_before_trigger(it, expect, i):
    expect.text(it[("gb", i)], f"3|{it['hgb']}",
                f"import_{i} into gb computes the generated column from the row the BEFORE trigger returned, "
                "as COPY FROM does")


def test_copy_stores_the_text_the_before_trigger_rewrote(it, expect):
    expect.text(it["htb"], "1=A-aaa1,2=B-bbb2,3=C-ccc3,4=D-ddd4",
                "premise: COPY FROM into a heap table stores the text its BEFORE trigger rewrote")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_stores_the_text_the_before_trigger_rewrote(it, expect, i):
    expect.text(it[("tb", i)], f"4|{it['htb']}",
                f"import_{i} into tb stores the text its BEFORE trigger rewrote, as COPY FROM does")


# ---- a partition, named directly
def test_copy_into_a_partition_fires_its_triggers(it, expect):
    expect.text(it["hpp"], "3|p_bs,r_br:1=10,r_br:2=20,r_br:3=30,r_br:4=40,r_ar:1=10,r_ar:3=3000,r_ar:4=40|"
                           "1=10,3=3000,4=40",
                "premise: COPY FROM into a heap partition fires its own statement trigger and the row triggers it "
                "inherited, and not its parent's statement trigger")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_into_a_partition_fires_its_triggers(it, expect, i):
    expect.text(it[("pp", i)], it["hpp"],
                f"import_{i} into the partition pp1 fires the triggers COPY FROM into it fires")


def test_copy_refuses_the_row_the_before_trigger_moved_out_of_the_partition(it, expect):
    expect.text(it["hpm"], "23514|Failing row contains (300, 30).|rows=0",
                "premise: COPY FROM into a heap partition refuses the row its BEFORE trigger moved outside the bound "
                "of the partition")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_refuses_the_row_the_before_trigger_moved_out_of_the_partition(it, expect, i):
    got, want = it[("pm", i)]
    expect.text(got, want, f"import_{i} into the partition pm1 refuses the row its BEFORE trigger moved outside the "
                           "bound, as an INSERT does")


# ---- WHEN, DISABLE TRIGGER, ENABLE ALWAYS and REPLICA, session_replication_role
def test_copy_honours_when(it, expect):
    expect.text(it["hwt"], "4|r_bw:2=20,r_bw:4=40,r_aw:2=20,r_aw:3=30,r_aw:4=40|1=10,2=20,3=30,4=40",
                "premise: COPY FROM into a heap table fires a row trigger only for the rows its WHEN condition "
                "holds for")


def test_copy_skips_disabled_and_replica_triggers(it, expect):
    expect.text(it["hdt"], "4|t_a:1=10,t_o:1=10,t_a:2=20,t_o:2=20,t_a:3=30,t_o:3=30,t_a:4=40,t_o:4=40|"
                           "1=10,2=20,3=30,4=40",
                "premise: COPY FROM into a heap table fires neither the disabled trigger nor the REPLICA one")


def test_copy_under_replica_fires_always_and_replica_triggers(it, expect):
    expect.text(it["hdtr"], "4|t_a:1=10,t_r:1=10,t_a:2=20,t_r:2=20,t_a:3=30,t_r:3=30,t_a:4=40,t_r:4=40|"
                            "1=10,2=20,3=30,4=40",
                "premise: COPY FROM into a heap table under session_replication_role replica fires the ALWAYS and "
                "REPLICA triggers only")


def test_copy_under_replica_skips_the_foreign_key(it, expect):
    expect.text(it["hfk replica"], "ok|rows=4",
                "premise: COPY FROM into a heap table under session_replication_role replica does not check the "
                "foreign key")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_honours_when(it, expect, i):
    expect.text(it[("wt", i)], it["hwt"],
                f"import_{i} into wt fires a row trigger only where its WHEN condition holds, as COPY FROM does")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_skips_disabled_and_replica_triggers(it, expect, i):
    expect.text(it[("dt", i)], it["hdt"],
                f"import_{i} into dt fires neither the disabled trigger nor the REPLICA one, as COPY FROM does")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_under_replica_fires_what_copy_fires(it, expect, i):
    expect.text(it[("dtr", i)], it["hdtr"],
                f"import_{i} into dt under session_replication_role replica fires the triggers COPY FROM fires")


@pytest.mark.parametrize("i", IMPORTERS)
def test_import_under_replica_skips_the_foreign_key(it, expect, i):
    expect.text(it[("fk replica", i)], "ok|rows=4",
                f"import_{i} into fk under session_replication_role replica does not check the foreign key, "
                "as COPY FROM does not")


# ---- an index and a row trigger leave nothing pinned
@pytest.mark.parametrize("i", IMPORTERS)
def test_import_leaves_no_resource_unclosed(it, expect, i):
    expect.text(it[("leak", i)], "4|client=0|log=0",
                f"import_{i} into a table with an index and a row trigger raises no WARNING, to the client or in "
                "the server log")
