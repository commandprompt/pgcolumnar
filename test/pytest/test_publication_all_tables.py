"""pgColumnar under a FOR ALL TABLES publication (#2563). The pytest twin of
`test/publication_all_tables.sh`, every check by the shell's name.

A FOR ALL TABLES publication covers the extension's own catalog tables. Core refuses an
UPDATE or DELETE statement on a published table that has no replica identity (55000).
pgcolumnar.options had none, so set_options, reset_options, ALTER TABLE ... SET and
RESET, CREATE TABLE ... WITH and a partition of a parent with options all failed once
the publication existed. pgcolumnar.rebuild_projections deletes from
pgcolumnar.projection_declaration and failed the same way.

Core checks the replica identity in the executor only, so the catalog writes the C code
makes with simple_heap_update and simple_heap_delete kept working: DML, VACUUM, the
online rewrites, expire, TRUNCATE and DROP. They are measured too, so a fix cannot break
them.

Every catalog with a unique index on NOT NULL columns now uses that index as its replica
identity. row_forward, column_extent and load_fingerprint have no such index and keep the
default: no SQL statement in the extension updates or deletes from them, and REPLICA
IDENTITY FULL would make every delete from them write the whole old row to the WAL under
wal_level = logical.

ON A PRIVATE DATABASE, built by a module fixture, because a publication is per database
and FOR ALL TABLES would cover every other test's tables. Each measurement runs on a
connection of its own. A refusal reads as its SQLSTATE, a success as "ok".
"""
import psycopg
import pytest

DB = "pgc_publication_all_tables"
ROWS1 = "('2026-01-01 00:10+00', 1, 10), ('2026-01-01 00:20+00', 1, 20), ('2026-01-01 01:10+00', 2, 5)"


class Db:
    """The private database, read the way the shell's helpers read it."""

    def __init__(self, cluster):
        self.dsn = cluster.dsn(dbname=DB)

    def st(self, sql):
        """-> "ok", "connfail", or the SQLSTATE of the first error; one simple query."""
        try:
            conn = psycopg.connect(self.dsn, autocommit=True, connect_timeout=5)
        except psycopg.OperationalError:
            return "connfail"
        with conn:
            try:
                conn.execute(sql.encode(), prepare=False)
            except psycopg.Error as exc:
                return exc.sqlstate
        return "ok"

    def q(self, sql):
        """-> the first column of the last row as text, "" for none or an error. A
        boolean reads as psql -At prints it."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
                cur = conn.execute(sql.encode(), prepare=False)
                rows = cur.fetchall() if cur.description else []
        except psycopg.Error:
            return ""
        if not rows or rows[-1][0] is None:
            return ""
        v = rows[-1][0]
        return ("t" if v else "f") if isinstance(v, bool) else str(v)

    def run(self, sql):
        """A setup step. A failure is not raised, as the shell's psql_run does not stop
        the suite: the checks that read what the step made report it instead."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
                conn.execute(sql.encode(), prepare=False)
        except psycopg.Error:
            pass

    def opt(self, rel, cols):
        expr = " || '|' || ".join(f"coalesce(o.{c}::text, 'null')" for c in cols)
        return self.q(f"SELECT coalesce((SELECT {expr} FROM pgcolumnar.options o "
                      f"WHERE o.regclass = '{rel}'::regclass), 'no row')")

    def rollup(self, rel):
        """-> the rollup's rows as bucket/dev/count/sum, in order, or "empty"."""
        return self.q("SELECT coalesce(string_agg(format('%s/%s/%s/%s', to_char(bucket AT TIME ZONE 'UTC', "
                      "'HH24:MI'), dev, count, sum_v), ' ' ORDER BY bucket, dev), 'empty') FROM " + rel)

    def sorted(self):
        return self.q("SELECT coalesce((SELECT coalesce(s.sorted_by::text, 'null') || '|' || "
                      "coalesce(s.sorted_kind, 'null') FROM pgcolumnar.storage s "
                      "WHERE s.relation_oid = 'sk'::regclass), 'no row')")


def _admin(cluster, sql):
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute(sql)


# SQL_WRITTEN: the catalogs whose name follows UPDATE or DELETE FROM in the body of an
# extension function. HAS_ID: a replica identity core accepts for an UPDATE or DELETE,
# which DEFAULT is only with a primary key.
CAT = "FROM pg_class c WHERE c.relnamespace = 'pgcolumnar'::regnamespace AND c.relkind = 'r'"
SQL_WRITTEN = ("EXISTS (SELECT 1 FROM pg_proc p WHERE p.pronamespace = 'pgcolumnar'::regnamespace "
               r"AND p.prosrc ~* ('(update|delete\s+from)\s+(only\s+)?pgcolumnar\.' || c.relname || '\M'))")
HAS_ID = ("(c.relreplident = 'f' OR (c.relreplident = 'i' AND EXISTS "
          "(SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisreplident)) OR "
          "(c.relreplident = 'd' AND EXISTS "
          "(SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)))")
SUITABLE = ("EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisunique AND i.indimmediate "
            "AND i.indpred IS NULL AND i.indexprs IS NULL AND NOT EXISTS (SELECT 1 FROM unnest(i.indkey::int2[]) k "
            "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k WHERE NOT a.attnotnull))")


def _names(d, where):
    return d.q(f"SELECT coalesce(string_agg(c.relname, ',' ORDER BY c.relname), 'none') {CAT} AND {where}")


def _measure(d):
    r = {"major": int(d.q("SELECT current_setting('server_version_num')") or 0) // 10000}

    # The tables whose options the C writes change get them before the publication
    # exists, so those arms measure the C writes alone.
    d.run("CREATE TABLE sk (a int, b int, ts timestamptz) USING pgcolumnar; "
          "SELECT pgcolumnar.set_options('sk', sort_by => ARRAY['a','b']::name[], "
          "ttl_column => 'ts', ttl_interval => '1 day'); "
          "INSERT INTO sk SELECT g, g, now() FROM generate_series(1, 1000) g; "
          "SELECT pgcolumnar.vacuum_sorted('sk'); "
          "CREATE TABLE td (a int) USING pgcolumnar WITH (compression = 'zstd'); "
          "CREATE TABLE e (id int, ts timestamptz) USING pgcolumnar; "
          "INSERT INTO e SELECT g, now() - interval '2 days' FROM generate_series(1, 1000) g; "
          "SELECT pgcolumnar.set_options('e', ttl_column => 'ts', ttl_interval => '1 day')")
    # rb: a rollup made and filled before the publication, over its own source. Three
    # rows: two in bucket 00:00 for dev 1 (10 and 20), one in 01:00 for dev 2.
    # Each source has replica identity FULL, so the publication lets the arms delete from it.
    d.run(f"CREATE TABLE rsb (ts timestamptz, dev int, v int) USING pgcolumnar; "
          "ALTER TABLE rsb REPLICA IDENTITY FULL; "
          f"INSERT INTO rsb VALUES {ROWS1}; "
          "SELECT pgcolumnar.create_rollup('rb', 'rsb', 'ts', '1 hour', '2026-01-01 00:00+00', "
          "'{dev}', '{count,sum}', '{*,v}'); "
          "SELECT pgcolumnar.refresh_rollup('rb')")
    td_oid = d.q("SELECT 'td'::regclass::oid")
    r["fixtures"] = (f"{d.opt('sk', ['sort_by', 'ttl_column'])}|{d.opt('td', ['compression'])}|"
                     f"{d.opt('e', ['ttl_column'])}|{d.sorted()}")
    r["rollup before"] = d.rollup("rb")
    d.run("SET client_min_messages = error; CREATE PUBLICATION pgc_pub_all FOR ALL TABLES")
    r["publication"] = d.q(
        "SELECT count(*) || '|' || bool_and(p.pubupdate) || '|' || bool_and(p.pubdelete) "
        "FROM pg_publication p JOIN pg_publication_tables t ON t.pubname = p.pubname "
        "WHERE p.pubname = 'pgc_pub_all' AND t.schemaname = 'pgcolumnar' AND t.tablename = 'options'")

    # ---- the option writes
    d.run("CREATE TABLE t (a int, b int, ts timestamptz) USING pgcolumnar")
    s = d.st("SELECT pgcolumnar.set_options('t', compression => 'lz4')")
    r["set new"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st("SELECT pgcolumnar.set_options('t', compression => 'zstd')")
    r["set again"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st("SELECT pgcolumnar.reset_options('t', compression => true)")
    r["reset"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st("ALTER TABLE t SET (compression = 'none')")
    r["alter set"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st("ALTER TABLE t RESET (compression)")
    r["alter reset"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st("CREATE TABLE tw (a int) USING pgcolumnar WITH (compression = 'zstd', stripe_row_limit = 2000)")
    r["with"] = f"{s}|{d.opt('tw', ['compression', 'stripe_row_limit'])}"
    d.run("CREATE TABLE hp (a int) PARTITION BY RANGE (a)")
    s = d.st("CREATE TABLE hp1 PARTITION OF hp FOR VALUES FROM (0) TO (100) USING pgcolumnar "
             "WITH (compression = 'zstd')")
    r["heap parent"] = f"{s}|{d.opt('hp1', ['compression'])}"
    if r["major"] >= 17:
        s1 = d.st("CREATE TABLE cp (a int) PARTITION BY RANGE (a) USING pgcolumnar WITH (compression = 'zstd')")
        s2 = d.st("CREATE TABLE cp1 PARTITION OF cp FOR VALUES FROM (0) TO (100)")
        r["columnar parent"] = f"{s1}|{s2}|{d.opt('cp1', ['compression'])}"

    # ---- the C writes of the options row
    s = d.st("ALTER TABLE sk DROP COLUMN b")
    r["drop sort column"] = f"{s}|{d.sorted()}"
    s = d.st("ALTER TABLE sk DROP COLUMN ts")
    r["drop ttl column"] = f"{s}|{d.opt('sk', ['ttl_column', 'ttl_interval'])}"

    # ---- projections
    s1 = d.st("SELECT pgcolumnar.add_projection('t', 'p1', ARRAY['a'], ARRAY['a'])")
    n1 = d.q("SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel = 't'::regclass")
    s2 = d.st("SELECT pgcolumnar.drop_projection('t', 'p1')")
    n2 = d.q("SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel = 't'::regclass")
    r["projection"] = f"{s1}|{n1}|{s2}|{n2}"
    s = d.st("SELECT pgcolumnar.rebuild_projections()")
    r["rebuild"] = f"{s}|{d.q('SELECT pgcolumnar.rebuild_projections()')}"

    # ---- DML and maintenance on a columnar table with a primary key. 6000 rows in
    # groups of 1000; every third row updated, then every even row deleted: 3000 rows
    # stay, the odd ids, with 1 added to the 1000 that are multiples of 3.
    d.run("CREATE TABLE k (id int PRIMARY KEY, v int) USING pgcolumnar")
    s1 = d.st("SET pgcolumnar.stripe_row_limit = 1000; INSERT INTO k SELECT g, g FROM generate_series(1, 6000) g")
    s2 = d.st("UPDATE k SET v = v + 1 WHERE id % 3 = 0")
    s3 = d.st("DELETE FROM k WHERE id % 2 = 0")
    r["dml"] = f"{s1}|{s2}|{s3}|{d.q('SELECT count(*) || chr(124) || sum(v) FROM k')}"
    r["compact"] = d.q("SELECT pgcolumnar.compact_rewrite('k', 0.2) > 0")
    r["merge"] = d.st("SELECT pgcolumnar.merge_small_groups('k')")
    r["recluster"] = d.st("SELECT pgcolumnar.recluster('k', 'v')")
    r["vacuum"] = d.st("VACUUM k")
    r["pgc vacuum"] = d.st("SELECT pgcolumnar.vacuum('k')")
    r["intact"] = d.q("SELECT count(*) || '|' || sum(v) || '|' || count(DISTINCT id) FROM k")
    s1 = d.st("ALTER TABLE k RENAME COLUMN v TO v2")
    s2 = d.st("ALTER TABLE k RENAME COLUMN v2 TO v")
    r["rename"] = f"{s1}|{s2}|{d.q('SELECT sum(v) FROM k')}"
    s1 = d.st("ALTER TABLE k ADD COLUMN w int DEFAULT 7")
    s2 = d.st("ALTER TABLE k DROP COLUMN w")
    r["columns"] = f"{s1}|{s2}"
    s = d.st("TRUNCATE k")
    r["truncate"] = f"{s}|{d.q('SELECT count(*) FROM k')}"

    # ---- retention and DROP TABLE
    s = d.st("SELECT pgcolumnar.expire('e')")
    r["expire"] = f"{s}|{d.q('SELECT count(*) FROM e')}"
    s = d.st("SELECT pgcolumnar.set_options('e', ttl_interval => '2 days')")
    r["set ttl"] = f"{s}|{d.opt('e', ['ttl_column', 'ttl_interval'])}"
    s = d.st("ALTER TABLE e RENAME COLUMN ts TO ts2")
    r["rename ttl"] = f"{s}|{d.opt('e', ['ttl_column'])}"
    s = d.st("DROP TABLE td")
    r["drop table"] = f"{s}|{d.q(f'SELECT count(*) FROM pgcolumnar.options WHERE regclass::oid = {td_oid}')}"

    # ---- rollups. ra is made under the publication. Both then take a fourth row in
    # bucket 00:00 (an append, a new row group), and then lose the row with v = 20.
    s1 = d.st(f"CREATE TABLE rsa (ts timestamptz, dev int, v int) USING pgcolumnar; "
              f"ALTER TABLE rsa REPLICA IDENTITY FULL; INSERT INTO rsa VALUES {ROWS1}")
    s2 = d.st("SELECT pgcolumnar.create_rollup('ra', 'rsa', 'ts', '1 hour', '2026-01-01 00:00+00', "
              "'{dev}', '{count,sum}', '{*,v}')")
    r["create rollup"] = f"{s1}|{s2}"
    s = d.st("SELECT pgcolumnar.refresh_rollup('ra')")
    r["refresh first"] = f"{s}|{d.rollup('ra')}"
    for rel, src in (("rb", "rsb"), ("ra", "rsa")):
        s1 = d.st(f"INSERT INTO {src} VALUES ('2026-01-01 00:30+00', 1, 1)")
        s2 = d.st(f"SELECT pgcolumnar.refresh_rollup('{rel}')")
        r[f"refresh append {rel}"] = f"{s1}|{s2}|{d.rollup(rel)}"
        s1 = d.st(f"DELETE FROM {src} WHERE v = 20")
        s2 = d.st(f"SELECT pgcolumnar.refresh_rollup('{rel}')")
        r[f"refresh delete {rel}"] = f"{s1}|{s2}|{d.rollup(rel)}"
    r["partials identity"] = d.q(
        "SELECT string_agg(c.relname || '=' || c.relreplident::text, ',' ORDER BY c.relname) FROM pg_class c "
        "WHERE c.relname IN ('ra__partials', 'rb__partials')")
    s = d.st("SELECT pgcolumnar.rebase_rollup('rb')")
    r["rebase"] = f"{s}|{d.rollup('rb')}"

    # ---- heap controls
    r["heap pk"] = d.st("CREATE TABLE h (id int PRIMARY KEY, v int); INSERT INTO h VALUES (1, 1); "
                        "UPDATE h SET v = 2; DELETE FROM h")
    r["heap none"] = d.st("CREATE TABLE hn (v int); INSERT INTO hn VALUES (1); UPDATE hn SET v = 2")

    # ---- the catalog
    r["sql written"] = _names(d, SQL_WRITTEN)
    r["sql written no id"] = _names(d, f"{SQL_WRITTEN} AND NOT {HAS_ID}")
    r["suitable no id"] = _names(d, f"{SUITABLE} AND NOT {HAS_ID}")
    r["no id"] = _names(d, f"NOT {HAS_ID}")
    d.run("DROP PUBLICATION pgc_pub_all")
    return r


@pytest.fixture(scope="module")
def pat(pgc_cluster):
    _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    _admin(pgc_cluster, f"CREATE DATABASE {DB}")
    try:
        d = Db(pgc_cluster)
        with psycopg.connect(d.dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        yield _measure(d)
    finally:
        _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ONE TEST PER CHECK, so a build without the fix reports every red by name, as the shell
# does. Each row is the shell's check name, the measurement's key, and the want.
CHECKS = [
    ("premise: the tables for the C writes have their options, and sk is ordered on a and b",
     "fixtures", "{a,b}|ts|zstd|ts|{a,b}|lexicographic"),
    ("premise: the rollup made before the publication holds its first rows", "rollup before",
     "00:00/1/2/30 01:00/2/1/5"),
    ("premise: the publication covers pgcolumnar.options and publishes updates and deletes",
     "publication", "1|true|true"),
    ("set_options on a table with no options row succeeds and records the option", "set new", "ok|lz4"),
    ("set_options on a table that has an options row succeeds and records the option", "set again", "ok|zstd"),
    ("reset_options succeeds and clears the option", "reset", "ok|null"),
    ("ALTER TABLE ... SET (compression) succeeds and records the option", "alter set", "ok|none"),
    ("ALTER TABLE ... RESET (compression) succeeds and clears the option", "alter reset", "ok|null"),
    ("CREATE TABLE ... USING pgcolumnar WITH (...) succeeds and records the options", "with", "ok|zstd|2000"),
    ("a columnar partition of a heap parent created WITH (...) succeeds and records the option",
     "heap parent", "ok|zstd"),
    ("DROP COLUMN of a column the table is ordered on succeeds and clears the ordering mark",
     "drop sort column", "ok|null|null"),
    ("DROP COLUMN of the retention column succeeds and clears the retention", "drop ttl column", "ok|null|null"),
    ("add_projection and drop_projection succeed and drop_projection removes the declaration",
     "projection", "ok|1|ok|0"),
    ("rebuild_projections() with nothing to rebuild succeeds and builds nothing", "rebuild", "ok|0"),
    ("INSERT, UPDATE and DELETE on a columnar table with a primary key succeed", "dml", "ok|ok|ok|3000|9001000"),
    ("compact_rewrite succeeds and rewrites the partly deleted groups", "compact", "t"),
    ("merge_small_groups succeeds", "merge", "ok"),
    ("recluster succeeds", "recluster", "ok"),
    ("VACUUM succeeds", "vacuum", "ok"),
    ("pgcolumnar.vacuum succeeds", "pgc vacuum", "ok"),
    ("the rows are intact after every maintenance verb", "intact", "3000|9001000|3000"),
    ("ALTER TABLE ... RENAME COLUMN succeeds", "rename", "ok|ok|9001000"),
    ("ALTER TABLE ... ADD COLUMN and DROP COLUMN succeed", "columns", "ok|ok"),
    ("TRUNCATE succeeds and empties the table", "truncate", "ok|0"),
    ("expire retires the expired rows of a table with a declared retention", "expire", "ok|0"),
    ("set_options of the retention succeeds and records it", "set ttl", "ok|ts|2 days"),
    ("RENAME COLUMN of the retention column succeeds and the retention follows it", "rename ttl", "ok|ts2"),
    ("DROP TABLE of a table with options succeeds and removes its options row", "drop table", "ok|0"),
    ("create_rollup succeeds under the publication", "create rollup", "ok|ok"),
    ("the first refresh_rollup of a rollup made under the publication succeeds and fills it", "refresh first",
     "ok|00:00/1/2/30 01:00/2/1/5"),
    ("refresh_rollup after an append, rollup made before the publication, succeeds and folds the new row",
     "refresh append rb", "ok|ok|00:00/1/3/31 01:00/2/1/5"),
    ("refresh_rollup after a delete, rollup made before the publication, succeeds and recomputes the bucket",
     "refresh delete rb", "ok|ok|00:00/1/2/11 01:00/2/1/5"),
    ("refresh_rollup after an append, rollup made under the publication, succeeds and folds the new row",
     "refresh append ra", "ok|ok|00:00/1/3/31 01:00/2/1/5"),
    ("refresh_rollup after a delete, rollup made under the publication, succeeds and recomputes the bucket",
     "refresh delete ra", "ok|ok|00:00/1/2/11 01:00/2/1/5"),
    ("each rollup's partials table has a replica identity, so its refresh can delete from it",
     "partials identity", "ra__partials=f,rb__partials=f"),
    ("rebase_rollup succeeds and keeps the rollup's rows", "rebase", "ok|00:00/1/2/11 01:00/2/1/5"),
    ("heap control: under the same publication a heap table with a primary key takes UPDATE and DELETE",
     "heap pk", "ok"),
    ("heap control: under the same publication an UPDATE of a heap table without a replica identity "
     "is refused (55000)", "heap none", "55000"),
    ("premise: the catalogs the extension's SQL updates or deletes from are found",
     "sql written", "options,projection_declaration,rollup,rollup_group,rollup_leaf"),
    ("every catalog the extension's SQL updates or deletes from has a replica identity",
     "sql written no id", "none"),
    ("every catalog with a unique index on NOT NULL columns has a replica identity", "suitable no id", "none"),
    ("the catalogs left without a replica identity are exactly those with no unique index",
     "no id", "column_extent,load_fingerprint,row_forward"),
]

PARENT = ("a partition of a pgcolumnar parent with options succeeds and takes the parent's options",
          "columnar parent", "ok|ok|zstd")


@pytest.mark.parametrize("name,key,want", CHECKS, ids=[k.replace(" ", "_") for _n, k, _w in CHECKS])
def test_under_a_for_all_tables_publication(pat, expect, name, key, want):
    expect.text(pat[key], want, name)


def test_a_partition_of_a_pgcolumnar_parent(pat, expect):
    name, key, want = PARENT
    if pat["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"a partitioned table cannot carry an access method before PostgreSQL 17; "
                          f"this server is {pat['major']}", name=name)
        return
    expect.text(pat[key], want, name)
