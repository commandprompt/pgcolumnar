"""import_arrow and import_parquet apply NOT NULL, CHECK and the partition constraint,
as an ordinary INSERT does (#2364): the pytest twin of `test/import_constraints.sh`,
with the same check names.

Both importers wrote each row with table_tuple_insert and nothing before it, so a row
an INSERT refuses with 23502 or 23514 was stored: a NULL in a NOT NULL column, a value
outside a CHECK, a row outside the bound of the partition it was imported into, where
queries through the parent then prune it. A stored generated column kept the file's
value instead of its expression's. Each row now goes through the executor's own checks
first, the way COPY FROM does.

The file holds two rows. The first satisfies every constraint here and the second
breaks each one, so a check that looked at the first row only would pass it, and a
refused import that kept the first row would show it. For each kind the oracle is an
ordinary INSERT of the second row into the same table: the import must fail with the
same SQLSTATE, message and DETAIL, and leave the table as it was. A file whose rows all
satisfy the constraints then imports into every table, and the rows imported into a
partition are visible through its parent. A NOT ENFORCED CHECK (PostgreSQL 18) is not
applied, as INSERT does not apply it.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each test
asserts one reading. The files live in `server_dir`, because the backend writes and
reads them.
"""
import psycopg
import pytest

DB = "pgc_import_constraints"
ROLE = "ic_ins_py"
BADROW = "(1, NULL, 0)"
TABLES = ["nn", "ck", "mc", "nv", "ni", "b1", "s11"]
IMPORTERS = ["arrow", "parquet"]
PRE18 = "NOT ENFORCED and NOT NULL NOT VALID need PostgreSQL 18; this server is {}"
ROWS_SQL = ("SELECT string_agg(id || ':' || coalesce(v::text, 'null') || ':' || w, ',' "
            "ORDER BY id DESC) FROM {}")


def _scalar(c, sql):
    return c.execute(sql).fetchone()[0]


def _outcome(dsn, admin, sql, table):
    """-> SQLSTATE|message|DETAIL|rows=N, N the rows of table after sql; or ok|rows=N
    when sql ran. The message and DETAIL are the server's own text."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        head = "ok"
    except psycopg.Error as e:
        d = e.diag
        head = f"{e.sqlstate or 'none'}|{d.message_primary or ''}|{d.message_detail or ''}"
    return f"{head}|rows={_scalar(admin, f'SELECT count(*) FROM {table}')}"


@pytest.fixture(scope="module")
def ic(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
        a.execute(f"DROP ROLE IF EXISTS {ROLE}")
        a.execute(f"CREATE ROLE {ROLE} LOGIN")
        a.execute(f"GRANT pg_read_server_files TO {ROLE}")
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        ins = f"host=127.0.0.1 port={pgc_cluster.port} user={ROLE} dbname={DB}"
        d = server_dir
        with psycopg.connect(dsn, autocommit=True) as c:
            major = int(_scalar(c, "SHOW server_version_num")) // 10000
            r["major"] = major
            for sql in [
                "CREATE EXTENSION IF NOT EXISTS pgcolumnar",
                "CREATE TABLE src_bad (id int, v int, w int) USING pgcolumnar",
                "INSERT INTO src_bad VALUES (150, 1, 200), (1, NULL, 0)",
                "CREATE TABLE src_good (id int, v int, w int) USING pgcolumnar",
                "INSERT INTO src_good VALUES (150, 1, 200), (160, 2, 300)",
                f"SELECT pgcolumnar.export_arrow('src_bad', '{d}/ic_bad.arrow')",
                f"SELECT pgcolumnar.export_parquet('src_bad', '{d}/ic_bad.parquet')",
                f"SELECT pgcolumnar.export_arrow('src_good', '{d}/ic_good.arrow')",
                f"SELECT pgcolumnar.export_parquet('src_good', '{d}/ic_good.parquet')",
                "CREATE TABLE nn (id int, v int NOT NULL, w int) USING pgcolumnar",
                "CREATE TABLE ck (id int CHECK (id > 100), v int, w int) USING pgcolumnar",
                "CREATE TABLE mc (id int, v int, w int, CHECK (w > id)) USING pgcolumnar",
                "CREATE TABLE nv (id int, v int, w int) USING pgcolumnar",
                "INSERT INTO nv VALUES (5, 5, 5)",
                "ALTER TABLE nv ADD CONSTRAINT nv_id CHECK (id > 100) NOT VALID",
                "CREATE TABLE ni (id int, v int, w int, CONSTRAINT ni_id CHECK (id > 100) NO INHERIT) USING pgcolumnar",
                "CREATE TABLE b (id int, v int, w int) PARTITION BY RANGE (id)",
                "CREATE TABLE b1 PARTITION OF b FOR VALUES FROM (100) TO (200) USING pgcolumnar",
                "CREATE TABLE s (id int, v int, w int) PARTITION BY RANGE (id)",
                "CREATE TABLE s1 PARTITION OF s FOR VALUES FROM (100) TO (200) PARTITION BY RANGE (w)",
                "CREATE TABLE s11 PARTITION OF s1 FOR VALUES FROM (MINVALUE) TO (MAXVALUE) USING pgcolumnar",
                "CREATE TABLE hp (id int CHECK (id > 100), v int, w int)",
                "CREATE TABLE g (id int, v int, w int GENERATED ALWAYS AS (id - 100) STORED CHECK (w < 100)) USING pgcolumnar",
                "CREATE TABLE gh (id int, v int, w int GENERATED ALWAYS AS (id - 100) STORED CHECK (w < 100))",
                "CREATE DOMAIN ic_pos AS int CHECK (VALUE > 100)",
                "CREATE TABLE dm (id ic_pos, v int, w int) USING pgcolumnar",
                f"GRANT USAGE ON SCHEMA pgcolumnar TO {ROLE}",
                f"GRANT INSERT ON nn TO {ROLE}",
            ]:
                c.execute(sql)
            if major >= 18:
                c.execute("CREATE TABLE ne (id int, v int, w int, CONSTRAINT ne_id CHECK (id > 100) NOT ENFORCED) USING pgcolumnar")
                c.execute("CREATE TABLE nnv (id int, v int, w int) USING pgcolumnar")
                c.execute("ALTER TABLE nnv ADD CONSTRAINT nnv_v NOT NULL v NOT VALID")

            def out(sql, table, who=dsn):
                return _outcome(who, c, sql, table)

            # premises
            r["bad rows"] = _scalar(c, ROWS_SQL.format("src_bad"))
            r["nv"] = _scalar(c, "SELECT count(*) || '|' || (SELECT convalidated FROM pg_constraint "
                                 "WHERE conname = 'nv_id') FROM nv")
            r["ni"] = "t" if _scalar(c, "SELECT connoinherit FROM pg_constraint WHERE conname = 'ni_id'") else "f"
            for t in TABLES + ["hp"]:
                r[("insert premise", t)] = out(f"INSERT INTO {t} VALUES {BADROW}", t).split("|")[0]
            r["s11 parent"] = out(f"INSERT INTO s11 VALUES {BADROW}", "s11").split("|")[1]

            # each constraint, each importer
            for imp in IMPORTERS:
                for t in TABLES:
                    r[("import", imp, t)] = (out(f"SELECT pgcolumnar.import_{imp}('{t}', '{d}/ic_bad.{imp}')", t),
                                             out(f"INSERT INTO {t} VALUES {BADROW}", t))
            r["hp"] = (out(f"SELECT pgcolumnar.import_parquet('hp', '{d}/ic_bad.parquet')", "hp"),
                       out(f"INSERT INTO hp VALUES {BADROW}", "hp"))

            # the DETAIL for a role that may insert and not read
            r["role insert"] = out(f"INSERT INTO nn VALUES {BADROW}", "nn", ins).split("|")[2]
            for imp in IMPORTERS:
                r[("role", imp)] = (out(f"SELECT pgcolumnar.import_{imp}('nn', '{d}/ic_bad.{imp}')", "nn", ins),
                                    out(f"INSERT INTO nn VALUES {BADROW}", "nn", ins))

            # domains
            for imp in IMPORTERS:
                o = out(f"SELECT pgcolumnar.import_{imp}('dm', '{d}/ic_bad.{imp}')", "dm").split("|")
                r[("domain", imp)] = f"{o[0]}|{o[-1]}"

            # PostgreSQL 18
            if major >= 18:
                r["ne premise"] = out(f"INSERT INTO ne VALUES {BADROW}", "ne")
                r["nnv premise"] = out(f"INSERT INTO nnv VALUES {BADROW}", "nnv").split("|")[0]
                for imp in IMPORTERS:
                    r[("ne", imp)] = out(f"SELECT pgcolumnar.import_{imp}('ne', '{d}/ic_bad.{imp}')", "ne")
                    r[("nnv", imp)] = (out(f"SELECT pgcolumnar.import_{imp}('nnv', '{d}/ic_bad.{imp}')", "nnv"),
                                       out(f"INSERT INTO nnv VALUES {BADROW}", "nnv"))

            # stored generated
            c.execute("INSERT INTO gh (id, v) SELECT id, v FROM src_bad")
            r["gh"] = _scalar(c, ROWS_SQL.format("gh"))
            for imp in IMPORTERS:
                c.execute("TRUNCATE g")
                try:
                    n = _scalar(c, f"SELECT pgcolumnar.import_{imp}('g', '{d}/ic_bad.{imp}')")
                except psycopg.Error as e:
                    n = e.sqlstate
                r[("g", imp)] = f"{n}|{_scalar(c, ROWS_SQL.format('g'))}"

            # rows that satisfy the constraints
            for imp in IMPORTERS:
                got = []
                for t in TABLES:
                    try:
                        sql = f"SELECT pgcolumnar.import_{imp}('{t}', '{d}/ic_good.{imp}')"
                        got.append(f"{t}={_scalar(c, sql)}")
                    except psycopg.Error as e:
                        got.append(f"{t}={e.sqlstate}")
                r[("good", imp)] = " ".join(got)
                r[("parent", imp)] = _scalar(c, "SELECT (SELECT count(*) FROM b WHERE id IN (150, 160)) || '|' || "
                                                "(SELECT count(*) FROM s WHERE id IN (150, 160))")
            try:
                r["hp good"] = _scalar(c, f"SELECT pgcolumnar.import_parquet('hp', '{d}/ic_good.parquet')")
            except psycopg.Error as e:
                r["hp good"] = e.sqlstate
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            a.execute(f"DROP ROLE IF EXISTS {ROLE}")


# ---- premises
def test_the_bad_file_rows(ic, expect):
    expect.text(ic["bad rows"], "150:1:200,1:null:0",
                "premise: the bad file's first row satisfies every constraint and its second breaks them")


def test_nv_holds_a_row_its_constraint_does_not(ic, expect):
    expect.text(ic["nv"], "1|false",
                "premise: nv holds a row its NOT VALID constraint does not hold for, and the constraint is not validated")


def test_ni_is_no_inherit(ic, expect):
    expect.text(ic["ni"], "t", "premise: ni's constraint is NO INHERIT")


@pytest.mark.parametrize("t", TABLES + ["hp"])
def test_an_insert_of_the_bad_row_is_refused(ic, expect, t):
    expect.text(ic[("insert premise", t)], "23502" if t == "nn" else "23514",
                f"premise: an ordinary INSERT of the bad row into {t} is refused")


def test_s11_is_refused_by_its_parents_bound(ic, expect):
    expect.text(ic["s11 parent"], 'new row for relation "s11" violates partition constraint',
                "premise: an ordinary INSERT into s11 is refused by the bound of its parent s1, not its own")


# ---- each constraint, each importer
@pytest.mark.parametrize("imp", IMPORTERS)
@pytest.mark.parametrize("t", TABLES)
def test_import_refuses_the_bad_row_as_insert_does(ic, expect, imp, t):
    got, want = ic[("import", imp, t)]
    expect.text(got, want, f"import_{imp} into {t} refuses the bad row as an INSERT does, and stores nothing")


def test_import_parquet_into_a_heap_table_refuses_the_bad_row(ic, expect):
    got, want = ic["hp"]
    expect.text(got, want, "import_parquet into a heap table refuses the bad row as an INSERT does, and stores nothing")


def test_an_insert_by_an_insert_only_role_shows_the_row(ic, expect):
    expect.text(ic["role insert"], "Failing row contains (id, v, w) = (1, null, 0).",
                "premise: an INSERT by a role that may insert into nn and not read it shows the failing row")


@pytest.mark.parametrize("imp", IMPORTERS)
def test_import_by_an_insert_only_role_shows_the_same_detail(ic, expect, imp):
    got, want = ic[("role", imp)]
    expect.text(got, want, f"import_{imp} by that role refuses the bad row with the same DETAIL as its INSERT")


# ---- a domain-typed column is refused, so no domain CHECK is bypassed
@pytest.mark.parametrize("imp", IMPORTERS)
def test_a_domain_typed_column_is_refused(ic, expect, imp):
    expect.text(ic[("domain", imp)], "0A000|rows=0" if imp == "arrow" else "42804|rows=0",
                f"import_{imp} refuses a domain-typed column before reading a row")


# ---- PostgreSQL 18: NOT ENFORCED is not applied, NOT NULL NOT VALID is
def test_an_insert_into_a_not_enforced_check_succeeds(ic, expect):
    if ic["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", PRE18.format(ic["major"]),
                          name="premise: an ordinary INSERT of the bad row into ne, whose CHECK is NOT ENFORCED, succeeds")
        return
    expect.text(ic["ne premise"], "ok|rows=1",
                "premise: an ordinary INSERT of the bad row into ne, whose CHECK is NOT ENFORCED, succeeds")


def test_an_insert_into_a_not_valid_not_null_is_refused(ic, expect):
    if ic["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", PRE18.format(ic["major"]),
                          name="premise: an ordinary INSERT of the bad row into nnv, whose NOT NULL is NOT VALID, is refused")
        return
    expect.text(ic["nnv premise"], "23502",
                "premise: an ordinary INSERT of the bad row into nnv, whose NOT NULL is NOT VALID, is refused")


@pytest.mark.parametrize("imp", IMPORTERS)
def test_import_into_a_not_enforced_check_stores_both_rows(ic, expect, imp):
    if ic["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", PRE18.format(ic["major"]),
                          name=f"import_{imp} into ne stores both rows, as its CHECK is NOT ENFORCED")
        return
    expect.text(ic[("ne", imp)], "ok|rows=3" if imp == "arrow" else "ok|rows=5",
                f"import_{imp} into ne stores both rows, as its CHECK is NOT ENFORCED")


@pytest.mark.parametrize("imp", IMPORTERS)
def test_import_into_a_not_valid_not_null_refuses_the_bad_row(ic, expect, imp):
    if ic["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", PRE18.format(ic["major"]),
                          name=f"import_{imp} into nnv refuses the bad row as an INSERT does, and stores nothing")
        return
    got, want = ic[("nnv", imp)]
    expect.text(got, want, f"import_{imp} into nnv refuses the bad row as an INSERT does, and stores nothing")


# ---- a stored generated column is computed, and its CHECK applied to that value.
# The file's w is 200 and 0; the expression gives 50 and -99. CHECK (w < 100) holds
# for the computed values and not for the file's 200.
def test_an_insert_computes_the_generated_column(ic, expect):
    expect.text(ic["gh"], "150:1:50,1:null:-99",
                "premise: an ordinary INSERT of the bad file's rows into gh computes w as 50 and -99")


@pytest.mark.parametrize("imp", IMPORTERS)
def test_import_computes_the_generated_column(ic, expect, imp):
    expect.text(ic[("g", imp)], f"2|{ic['gh']}",
                f"import_{imp} into g computes the stored generated column, as INSERT does")


# ---- rows that satisfy the constraints import, and a partition's show in its parent
@pytest.mark.parametrize("imp", IMPORTERS)
def test_the_good_file_imports_into_every_table(ic, expect, imp):
    expect.text(ic[("good", imp)], "nn=2 ck=2 mc=2 nv=2 ni=2 b1=2 s11=2",
                f"import_{imp} of the good file stores both rows in every constrained table")


@pytest.mark.parametrize("imp", IMPORTERS)
def test_the_partition_rows_are_visible_through_the_parents(ic, expect, imp):
    n = 2 if imp == "arrow" else 4
    expect.text(ic[("parent", imp)], f"{n}|{n}",
                f"the rows import_{imp} stored in b1 and s11 are visible through their parents b and s")


def test_the_good_file_imports_into_a_heap_table(ic, expect):
    expect.num(ic["hp good"], 2, "import_parquet of the good file into a heap table with a CHECK stores both rows")
