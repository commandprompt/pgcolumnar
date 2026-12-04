"""Entry points that need a columnar table refuse a partitioned one clearly (#2337):
the pytest twin of `test/partitioned_entry_points.sh`, with the same check names.

A partitioned table has no storage of its own. pgcolumnar.stats, sort_status,
maintenance_due and analyze reach its storage id from inside a PL/pgSQL body and
failed there with 42809 and no hint. pgcolumnar.expire looked for a retention first
and failed with 55000 "has no declared retention", whose hint sends the caller to
set_options, which refuses a partitioned table in its turn. Each now refuses with
42809, says the relation is a partitioned table, and hints to call it on each
partition, which pg_partition_tree lists. The privilege checks still run first, so
a role that may not read the table is refused for that, as before.
pgcolumnar.analyze needs PostgreSQL 18 and refuses older servers before it looks at
the table, so its two checks run from 18.
"""
import psycopg
import pytest

DB = "pep_py"
PEON = "pep_peon_py"
WRITER = "pep_writer_py"
READER = "pep_reader_py"
NOT_BEFORE_17 = "a partitioned table cannot carry an access method before PostgreSQL 17; this server is {}"


def _hint(dsn, sql):
    """-> the HINT of sql's error, as the user reads it ("" when it ran)."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return ""
    except psycopg.Error as e:
        return e.diag.message_hint or ""


def _not_columnar(dsn, sql, rel):
    """-> SQLSTATE|not-columnar:yes/no|partition-hint:yes/no, or "ok" when sql ran.
    not-columnar: the message is the old 'relation "REL" is not a columnar table'.
    partition-hint: any HINT naming pg_partition_tree."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return "ok"
    except psycopg.Error as e:
        nc = "yes" if (e.diag.message_primary or "") == f'relation "{rel}" is not a columnar table' else "no"
        ph = "yes" if "pg_partition_tree" in (e.diag.message_hint or "") else "no"
        return f"{e.sqlstate or 'none'}|not-columnar:{nc}|partition-hint:{ph}"


def _refusal(dsn, sql, rel="p"):
    """-> SQLSTATE|partitioned:yes/no|hint:yes/no, or "ok" when sql ran.
    partitioned: the message says the relation is a partitioned table.
    hint: the HINT says to call it on each partition and names pg_partition_tree
    over the table, schema-qualified."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return "ok"
    except psycopg.Error as e:
        msg = e.diag.message_primary or ""
        hint = e.diag.message_hint or ""
        part = "yes" if msg == f'relation "{rel}" is a partitioned table' else "no"
        hinted = "yes" if ("each partition" in hint and f"pg_partition_tree('public.{rel}')" in hint) else "no"
        return f"{e.sqlstate or 'none'}|partitioned:{part}|hint:{hinted}"


@pytest.fixture(scope="module")
def pep(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
        a.execute(f"DROP ROLE IF EXISTS {PEON}")
        a.execute(f"CREATE ROLE {PEON} LOGIN")
        a.execute(f"DROP ROLE IF EXISTS {WRITER}")
        a.execute(f"CREATE ROLE {WRITER} LOGIN")
        a.execute(f"GRANT pg_write_server_files TO {WRITER}")
        a.execute(f"DROP ROLE IF EXISTS {READER}")
        a.execute(f"CREATE ROLE {READER} LOGIN")
        a.execute(f"GRANT pg_read_server_files TO {READER}")
    r = {}
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        peon = f"host=127.0.0.1 port={pgc_cluster.port} user={PEON} dbname={DB}"
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute("CREATE TABLE p (ts timestamptz, v int) PARTITION BY RANGE (ts)")
            c.execute("CREATE TABLE p1 PARTITION OF p FOR VALUES FROM ('2026-01-01') TO ('2026-02-01') USING pgcolumnar")
            c.execute("INSERT INTO p SELECT '2026-01-01'::timestamptz + g * interval '1 minute', g "
                      "FROM generate_series(1, 1000) g")
            c.execute("SELECT pgcolumnar.set_options('p1', ttl_column => 'ts', ttl_interval => '1 day')")
            c.execute("CREATE INDEX p_v ON p (v)")
            c.execute("CREATE VIEW vv AS SELECT 1 AS x")
            c.execute(f"GRANT USAGE ON SCHEMA pgcolumnar TO {PEON}")
            r["rows"] = c.execute("SELECT count(*) FROM p1").fetchone()[0]
            vals = c.execute("SELECT (SELECT count(*) > 0 FROM pgcolumnar.stats('p1')),"
                             " (SELECT total_groups > 0 FROM pgcolumnar.sort_status('p1')),"
                             " (SELECT total_rows = 1000 FROM pgcolumnar.maintenance_due('p1'))").fetchone()
            r["leaf runs"] = "|".join("t" if v else "f" for v in vals)
            vnum = c.execute("SHOW server_version_num").fetchone()[0]
            r["major"] = int(vnum) // 10000
            if r["major"] >= 18:
                r["leaf analyze"] = _refusal(dsn, "SELECT pgcolumnar.analyze('p1')")
                r["analyze"] = _refusal(dsn, "SELECT pgcolumnar.analyze('p')")
            r["peon runs"] = _refusal(peon, "SELECT 1")

            r["stats"] = _refusal(dsn, "SELECT * FROM pgcolumnar.stats('p')")
            r["sort_status"] = _refusal(dsn, "SELECT * FROM pgcolumnar.sort_status('p')")
            r["maintenance_due"] = _refusal(dsn, "SELECT * FROM pgcolumnar.maintenance_due('p')")
            r["maintenance_due hint"] = _hint(dsn, "SELECT * FROM pgcolumnar.maintenance_due('p')")
            r["expire"] = _refusal(dsn, "SELECT pgcolumnar.expire('p')")

            r["peon stats"] = _refusal(peon, "SELECT * FROM pgcolumnar.stats('p')")
            r["peon storage id"] = _refusal(peon, "SELECT pgcolumnar.get_storage_id('p')")
            r["peon expire"] = _refusal(peon, "SELECT pgcolumnar.expire('p')")
            r["no storage kinds"] = c.execute(
                "SELECT string_agg(relname || ':' || relkind::text, ',' ORDER BY relname) FROM pg_class"
                " WHERE relname IN ('p_v', 'vv')").fetchone()[0]
            r["index storage id"] = _not_columnar(dsn, "SELECT pgcolumnar.get_storage_id('p_v')", "p_v")
            r["view stats"] = _not_columnar(dsn, "SELECT * FROM pgcolumnar.stats('vv')", "vv")
            r["p1 kept"] = c.execute("SELECT count(*) FROM p1").fetchone()[0]
            r["leaf expire"] = (_refusal(dsn, "SELECT pgcolumnar.expire('p1')") + "|"
                                + str(c.execute("SELECT count(*) FROM p1").fetchone()[0]))

            if r["major"] >= 17:
                c.execute("CREATE TABLE pu (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar")
                c.execute("SELECT pgcolumnar.set_options('pu', ttl_column => 'ts', ttl_interval => '1 day')")
                c.execute("CREATE TABLE pu1 PARTITION OF pu FOR VALUES FROM ('2000-01-01') TO ('2000-02-01')")
                c.execute("INSERT INTO pu SELECT '2000-01-01'::timestamptz + g * interval '1 minute', g "
                          "FROM generate_series(1, 500) g")
                r["pu default"] = c.execute(
                    "SELECT string_agg(c.relname || ':' || coalesce(o.ttl_column, '-'), ',' ORDER BY c.relname)"
                    " FROM pg_class c LEFT JOIN pgcolumnar.options o ON o.regclass = c.oid"
                    " WHERE c.relname IN ('pu', 'pu1')").fetchone()[0]
                r["pu expire"] = _refusal(dsn, "SELECT pgcolumnar.expire('pu')", rel="pu")
                r["pu1 rows"] = c.execute("SELECT count(*) FROM pu1").fetchone()[0]

                c.execute("CREATE TABLE pn (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar")
                c.execute("CREATE TABLE pn1 PARTITION OF pn FOR VALUES FROM ('2000-01-01') TO ('2000-02-01')")
                c.execute("SELECT pgcolumnar.set_options('pn1', ttl_column => 'ts', ttl_interval => '1 day')")
                c.execute("INSERT INTO pn SELECT '2000-01-01'::timestamptz + g * interval '1 minute', g "
                          "FROM generate_series(1, 500) g")
                r["pn default"] = c.execute(
                    "SELECT string_agg(c.relname || ':' || coalesce(o.ttl_column, '-'), ',' ORDER BY c.relname)"
                    " FROM pg_class c LEFT JOIN pgcolumnar.options o ON o.regclass = c.oid"
                    " WHERE c.relname IN ('pn', 'pn1')").fetchone()[0]
                r["pn expire"] = _refusal(dsn, "SELECT pgcolumnar.expire('pn')", rel="pn")
                r["pn1 rows"] = c.execute("SELECT count(*) FROM pn1").fetchone()[0]
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            a.execute(f"DROP ROLE IF EXISTS {PEON}")
            a.execute(f"DROP ROLE IF EXISTS {WRITER}")
            a.execute(f"DROP ROLE IF EXISTS {READER}")


REFUSED = "42809|partitioned:yes|hint:yes"


# ---- premises: the leaf is a columnar table these functions accept
def test_the_partition_holds_rows(pep, expect):
    expect.num(pep["rows"], 1000, "premise: the columnar partition p1 holds 1000 rows")


def test_the_functions_run_on_the_partition(pep, expect):
    expect.text(pep["leaf runs"], "t|t|t",
                "premise: on the partition, stats, sort_status and maintenance_due run")


def test_the_peon_runs_its_own_statements(pep, expect):
    expect.text(pep["peon runs"], "ok", "premise: the peon role runs its own statements")


# ---- the refusals
def test_stats_refuses_a_partitioned_table(pep, expect):
    expect.text(pep["stats"], REFUSED,
                "stats on a partitioned table is refused with 42809, naming it partitioned, "
                "with a hint to call it on each partition")


def test_sort_status_refuses_a_partitioned_table(pep, expect):
    expect.text(pep["sort_status"], REFUSED, "sort_status on a partitioned table is refused the same way")


def test_maintenance_due_refuses_a_partitioned_table(pep, expect):
    expect.text(pep["maintenance_due"], REFUSED, "maintenance_due on a partitioned table is refused the same way")


def test_analyze_runs_on_the_partition(pep, expect):
    if pep["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", f"pgcolumnar.analyze needs PostgreSQL 18; this server is {pep['major']}",
                          name="premise: on the partition, analyze runs (PostgreSQL 18 and later)")
        return
    expect.text(pep["leaf analyze"], "ok", "premise: on the partition, analyze runs (PostgreSQL 18 and later)")


def test_analyze_refuses_a_partitioned_table(pep, expect):
    if pep["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", f"pgcolumnar.analyze needs PostgreSQL 18; this server is {pep['major']}",
                          name="analyze on a partitioned table is refused the same way")
        return
    expect.text(pep["analyze"], REFUSED, "analyze on a partitioned table is refused the same way")


def test_expire_refuses_a_partitioned_table(pep, expect):
    expect.text(pep["expire"], REFUSED,
                "expire on a partitioned table is refused the same way, not as a table with no declared retention")


def test_the_maintenance_due_hint_names_no_function(pep, expect):
    """maintenance_due reaches get_storage_id through a nested pgcolumnar.stats, so a
    hint that named a function would name stats. The hint names none."""
    expect.text(pep["maintenance_due hint"], "Call it on each partition; pg_partition_tree('public.p') lists them.",
                "the hint of the maintenance_due refusal names no function, only the partitions")


# ---- the privilege checks still come first
def test_stats_privilege_comes_first(pep, expect):
    expect.text(pep["peon stats"], "42501|partitioned:no|hint:no",
                "a role that may not read the partitioned table gets 42501 from stats, not the partition hint")


def test_get_storage_id_privilege_comes_first(pep, expect):
    expect.text(pep["peon storage id"], "42501|partitioned:no|hint:no",
                "a role that may not read the partitioned table gets 42501 from get_storage_id itself, "
                "not the partition hint")


def test_expire_privilege_comes_first(pep, expect):
    expect.text(pep["peon expire"], "42501|partitioned:no|hint:no",
                "a role that does not own the partitioned table gets 42501 from expire, not the partition hint")


# ---- only a partitioned table is called one: a partitioned index and a view
# have no storage of their own either, and keep the old refusal with no hint
def test_the_no_storage_relations_are_an_index_and_a_view(pep, expect):
    expect.text(pep["no storage kinds"], "p_v:I,vv:v", "premise: p_v is a partitioned index and vv a view")


def test_a_partitioned_index_is_not_called_a_partitioned_table(pep, expect):
    expect.text(pep["index storage id"], "42809|not-columnar:yes|partition-hint:no",
                "a partitioned index keeps get_storage_id's 42809 refusal as not a columnar table, with no partition hint")


def test_a_view_is_not_called_a_partitioned_table(pep, expect):
    expect.text(pep["view stats"], "42809|not-columnar:yes|partition-hint:no",
                "a view keeps the 42809 refusal of stats as not a columnar table, with no partition hint")


# ---- the partition's rows are all past its retention of 1 day, so a refusal that
# came after the work would have dropped them
def test_the_partition_keeps_its_expired_rows(pep, expect):
    expect.num(pep["p1 kept"], 1000, "after the refusals of expire on p, its partition still holds its 1000 expired rows")


def test_expire_runs_on_the_partition(pep, expect):
    expect.text(pep["leaf expire"], "ok|0",
                "premise: on the partition, expire runs its declared retention and drops its 1000 expired rows")


# ---- a parent USING pgcolumnar holds option defaults, a retention among them
def test_the_parent_holds_a_retention_default(pep, expect):
    if pep["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(pep["major"]),
                          name="premise: the parent USING pgcolumnar holds a retention default, and its partition inherited it")
        return
    expect.text(pep["pu default"], "pu:ts,pu1:ts", "premise: the parent USING pgcolumnar holds a retention default, and its partition inherited it")


def test_expire_refuses_a_parent_with_a_retention_default(pep, expect):
    if pep["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(pep["major"]),
                          name="expire on a parent USING pgcolumnar with a retention default is refused too, not run as a retention")
        return
    expect.text(pep["pu expire"], REFUSED, "expire on a parent USING pgcolumnar with a retention default is refused too, not run as a retention")


def test_the_partition_keeps_its_rows(pep, expect):
    if pep["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(pep["major"]),
                          name="and its partition, whose rows are all past that retention, keeps every row")
        return
    expect.num(pep["pu1 rows"], 500, "and its partition, whose rows are all past that retention, keeps every row")


def test_the_parent_holds_no_retention_default(pep, expect):
    if pep["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(pep["major"]),
                          name="premise: the parent USING pgcolumnar holds no retention default, and its partition holds its own")
        return
    expect.text(pep["pn default"], "pn:-,pn1:ts", "premise: the parent USING pgcolumnar holds no retention default, and its partition holds its own")


def test_expire_refuses_a_parent_with_no_retention_default(pep, expect):
    if pep["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(pep["major"]),
                          name="expire on a parent USING pgcolumnar with no retention default is refused the same way, not as a table with no declared retention")
        return
    expect.text(pep["pn expire"], REFUSED, "expire on a parent USING pgcolumnar with no retention default is refused the same way, not as a table with no declared retention")


def test_that_partition_keeps_its_rows(pep, expect):
    if pep["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(pep["major"]),
                          name="and its partition, whose rows are all past its own retention, keeps every row")
        return
    expect.num(pep["pn1 rows"], 500, "and its partition, whose rows are all past its own retention, keeps every row")


# ---- the 14 verbs and exports of #2348
# They refused a partitioned table with 42809 "is not a columnar table" and no hint.
# Each now says the relation is a partitioned table and hints at its partitions, for a
# heap parent and for a parent USING pgcolumnar, and each still runs its own privilege
# or ownership check first. Their own table, so the rows above stay as they are.
# drop_projection, the sibling of add_projection, joined them in #2348's review: it
# checks ownership first and then refuses a partitioned table the same way.
# read_projection and reconstruct_via_projection joined them in #2352. They checked
# the relation's type before SELECT, so a partitioned table never reached the hint;
# SELECT comes first now. Their EXECUTE is revoked from PUBLIC, so PEON is granted
# it: its refusal is then the SELECT check, not the function's own.
VERBS = [
    ("compact", "SELECT pgcolumnar.compact('{r}')"),
    ("compact_rewrite", "SELECT pgcolumnar.compact_rewrite('{r}')"),
    ("merge_small_groups", "SELECT pgcolumnar.merge_small_groups('{r}')"),
    ("vacuum", "SELECT pgcolumnar.vacuum('{r}')"),
    ("vacuum_sorted", "SELECT pgcolumnar.vacuum_sorted('{r}', 'v')"),
    ("cluster", "SELECT pgcolumnar.cluster('{r}', 'v')"),
    ("cluster_hilbert", "SELECT pgcolumnar.cluster_hilbert('{r}', 'v', 'w')"),
    ("recluster", "SELECT pgcolumnar.recluster('{r}', 'v')"),
    ("recluster_hilbert", "SELECT pgcolumnar.recluster_hilbert('{r}', 'v', 'w')"),
    ("truncate", "SELECT pgcolumnar.truncate('{r}')"),
    ("export_parquet", "SELECT pgcolumnar.export_parquet('{r}', '{d}/q_{r}.parquet')"),
    ("export_arrow", "SELECT pgcolumnar.export_arrow('{r}', '{d}/q_{r}.arrow')"),
    ("add_projection", "SELECT pgcolumnar.add_projection('{r}', 'pj_{r}', ARRAY['v'])"),
    ("drop_projection", "SELECT pgcolumnar.drop_projection('{r}', 'pj_{r}')"),
    ("column_extent", "SELECT * FROM pgcolumnar.column_extent('{r}', 'v')"),
    ("read_projection", "SELECT * FROM pgcolumnar.read_projection('{r}', 'pj_{r}')"),
    ("reconstruct_via_projection", "SELECT * FROM pgcolumnar.reconstruct_via_projection('{r}', 'pj_{r}')"),
]


@pytest.fixture(scope="module")
def verbs(pep, pgc_cluster, server_dir):
    dsn = pgc_cluster.dsn(dbname=DB)
    peon = f"host=127.0.0.1 port={pgc_cluster.port} user={PEON} dbname={DB}"
    # The exports check pg_write_server_files before they look at the table, so a
    # role without it never reaches their SELECT check. WRITER may write server files
    # and may not read q: its refusal is the SELECT check, which must come first.
    writer = f"host=127.0.0.1 port={pgc_cluster.port} user={WRITER} dbname={DB}"
    r = {}
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"GRANT USAGE ON SCHEMA pgcolumnar TO {WRITER}")
        c.execute(f"GRANT EXECUTE ON FUNCTION pgcolumnar.read_projection(regclass, text) TO {PEON}")
        c.execute(f"GRANT EXECUTE ON FUNCTION pgcolumnar.reconstruct_via_projection(regclass, text) TO {PEON}")
        c.execute("CREATE TABLE q (ts timestamptz, v int, w int) PARTITION BY RANGE (ts)")
        c.execute("CREATE TABLE q1 PARTITION OF q FOR VALUES FROM ('2026-01-01') TO ('2026-02-01') USING pgcolumnar")
        c.execute("INSERT INTO q SELECT '2026-01-01'::timestamptz + g * interval '1 minute', g, g % 7 "
                  "FROM generate_series(1, 1000) g")
        for verb, sql in VERBS:
            r[("heap", verb)] = _refusal(dsn, sql.format(r="q", d=server_dir), rel="q")
        for verb, sql in VERBS:
            who = writer if verb.startswith("export_") else peon
            r[("peon", verb)] = _refusal(who, sql.format(r="q", d=server_dir), rel="q")
        # A plain heap table has storage and is no partitioned table: every verb keeps
        # its old refusal, 42809 with no partition hint. The projection verbs and
        # column_extent word theirs differently, so the message is not compared.
        c.execute("CREATE TABLE h (ts timestamptz, v int, w int)")
        for verb, sql in VERBS:
            out = _not_columnar(dsn, sql.format(r="h", d=server_dir), "h").split("|")
            r[("plain", verb)] = f"{out[0]}|{out[-1]}"
        if pep["major"] >= 17:
            c.execute("CREATE TABLE qu (ts timestamptz, v int, w int) PARTITION BY RANGE (ts) USING pgcolumnar")
            c.execute("CREATE TABLE qu1 PARTITION OF qu FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')")
            c.execute("INSERT INTO qu SELECT '2026-01-01'::timestamptz + g * interval '1 minute', g, g % 7 "
                      "FROM generate_series(1, 500) g")
            for verb, sql in VERBS:
                r[("relam", verb)] = _refusal(dsn, sql.format(r="qu", d=server_dir), rel="qu")
    r["major"] = pep["major"]
    return r


@pytest.mark.parametrize("verb", [v for v, _ in VERBS])
def test_verb_refuses_a_partitioned_table(verbs, expect, verb):
    expect.text(verbs[("heap", verb)], REFUSED,
                f"{verb} on a partitioned table is refused with 42809, naming it partitioned, with a hint to call it on each partition")


@pytest.mark.parametrize("verb", [v for v, _ in VERBS])
def test_verb_privilege_comes_first(verbs, expect, verb):
    if verb.startswith("export_"):
        expect.text(verbs[("peon", verb)], "42501|partitioned:no|hint:no",
                    f"a role that may write server files but not read the partitioned table gets 42501 from {verb}, not the partition hint")
    else:
        expect.text(verbs[("peon", verb)], "42501|partitioned:no|hint:no",
                    f"a role that may not use the partitioned table gets 42501 from {verb}, not the partition hint")


@pytest.mark.parametrize("verb", [v for v, _ in VERBS])
def test_verb_keeps_its_refusal_of_a_plain_heap_table(verbs, expect, verb):
    expect.text(verbs[("plain", verb)], "42809|partition-hint:no",
                f"{verb} on a plain heap table keeps its 42809 refusal, with no partition hint")


@pytest.mark.parametrize("verb", [v for v, _ in VERBS])
def test_verb_refuses_a_parent_using_pgcolumnar(verbs, expect, verb):
    if verbs["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(verbs["major"]),
                          name=f"{verb} on a parent USING pgcolumnar is refused the same way")
        return
    expect.text(verbs[("relam", verb)], REFUSED, f"{verb} on a parent USING pgcolumnar is refused the same way")


# ---- import_arrow (#2352)
# import_arrow called a partitioned table "not a columnar table". It now refuses it as
# import_parquet does, 42809 "cannot import into relation" with the detail that it has
# no storage of its own, and hints at its partitions and at the INSERT from read_arrow
# that routes each row to its partition. It checks pg_read_server_files and then INSERT
# first: READER holds the role and may not insert into q, so its refusal is the INSERT
# check, which must come before the hint.
IMPORT_REFUSED = "42809|cannot-import:yes|no-storage:yes|hint:yes"


def _import_refusal(dsn, sql, rel):
    """-> SQLSTATE|cannot-import:yes/no|no-storage:yes/no|hint:yes/no, or "ok" when sql ran.
    cannot-import: the message is import_parquet's 'cannot import into relation "REL"'.
    no-storage: the DETAIL is import_parquet's "It has no storage of its own."
    hint: the HINT says to import into each partition, names pg_partition_tree over the
    table, schema-qualified, and names pgcolumnar.read_arrow."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return "ok"
    except psycopg.Error as e:
        ci = "yes" if (e.diag.message_primary or "") == f'cannot import into relation "{rel}"' else "no"
        ns = "yes" if (e.diag.message_detail or "") == "It has no storage of its own." else "no"
        hint = e.diag.message_hint or ""
        i = hint.find("each partition")
        j = hint.find(f"pg_partition_tree('public.{rel}')", i + 1) if i >= 0 else -1
        k = hint.find("pgcolumnar.read_arrow", j + 1) if j >= 0 else -1
        hinted = "yes" if k >= 0 else "no"
        return f"{e.sqlstate or 'none'}|cannot-import:{ci}|no-storage:{ns}|hint:{hinted}"


@pytest.fixture(scope="module")
def imports(verbs, pgc_cluster, server_dir):
    dsn = pgc_cluster.dsn(dbname=DB)
    reader = f"host=127.0.0.1 port={pgc_cluster.port} user={READER} dbname={DB}"
    arrow = f"{server_dir}/q1.arrow"
    sql = "SELECT pgcolumnar.import_arrow('{r}', '" + arrow + "')"
    r = {}
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(f"GRANT USAGE ON SCHEMA pgcolumnar TO {READER}")
        c.execute(f"SELECT pgcolumnar.export_arrow('q1', '{arrow}')")
        c.execute("CREATE TABLE qa (ts timestamptz, v int, w int) USING pgcolumnar")
        r["leaf"] = c.execute(sql.format(r="qa")).fetchone()[0]
        r["heap"] = _import_refusal(dsn, sql.format(r="q"), "q")
        r["peon"] = _import_refusal(reader, sql.format(r="q"), "q")
        r["plain"] = _not_columnar(dsn, sql.format(r="h"), "h")
        c.execute(f"INSERT INTO q SELECT * FROM pgcolumnar.read_arrow('{arrow}') AS t(ts timestamptz, v int, w int)")
        r["routed"] = c.execute("SELECT count(*) FROM q1").fetchone()[0]
        if verbs["major"] >= 17:
            r["relam"] = _import_refusal(dsn, sql.format(r="qu"), "qu")
    r["major"] = verbs["major"]
    return r


def test_import_arrow_reads_the_partition_file(imports, expect):
    expect.num(imports["leaf"], 1000,
               "premise: the Arrow file of the partition q1 imports its 1000 rows into a columnar table")


def test_import_arrow_refuses_a_partitioned_table(imports, expect):
    expect.text(imports["heap"], IMPORT_REFUSED,
                "import_arrow on a partitioned table is refused as import_parquet refuses it, 42809 with no storage of its own, with a hint at its partitions and read_arrow")


def test_import_arrow_privilege_comes_first(imports, expect):
    expect.text(imports["peon"], "42501|cannot-import:no|no-storage:no|hint:no",
                "a role that may read server files but not insert into the partitioned table gets 42501 from import_arrow, not the partition hint")


def test_import_arrow_keeps_its_refusal_of_a_plain_heap_table(imports, expect):
    expect.text(imports["plain"], "42809|not-columnar:yes|partition-hint:no",
                "import_arrow on a plain heap table keeps its 42809 refusal as not a columnar table, with no partition hint")


def test_read_arrow_routes_the_rows(imports, expect):
    expect.num(imports["routed"], 2000,
               "premise: read_arrow routes the file's rows to the partition of q, as the hint says")


def test_import_arrow_refuses_a_parent_using_pgcolumnar(imports, expect):
    if imports["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR", NOT_BEFORE_17.format(imports["major"]),
                          name="import_arrow on a parent USING pgcolumnar is refused the same way")
        return
    expect.text(imports["relam"], IMPORT_REFUSED, "import_arrow on a parent USING pgcolumnar is refused the same way")
