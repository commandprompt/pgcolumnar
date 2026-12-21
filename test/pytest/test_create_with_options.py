"""Storage options in CREATE TABLE ... WITH, ALTER TABLE ... SET and RESET, and a
partitioned parent's defaults for its new partitions (#2115). The pytest twin of
`test/create_with_options.sh`, every check by the shell's name (#1341).

The per-table options (chunk_group_row_limit, stripe_row_limit, compression,
compression_level, encode_effort, sort_by, ttl_column, ttl_interval, sketch_columns)
live in pgcolumnar.options and were reachable only through pgcolumnar.set_options after
the table existed. Core validates WITH (...) and ALTER TABLE ... SET (...) against
heap's reloptions for every table access method, on PostgreSQL 15 through 19, so each
of them failed with 22023 "unrecognized parameter", and a partitioned parent could hold
no options at all.

pgcolumnar's utility hook now takes its own option names out of the statement before
core sees it and stores them through set_options: one validator, one catalog.
pg_class.reloptions never holds them, because pg_dump already carries pgcolumnar.options
(#248) and a WITH clause in the dump as well would restore each row twice.

Every option arm asserts the EFFECT on the next write beside a control table with no
options, not only the stored row. A partitioned table can carry an access method only
from PostgreSQL 17, so the parent-defaults test declines on 15 and 16.

ON A PRIVATE DATABASE, built by a module fixture, each measurement on a connection of
its own unless it needs a session. A refusal reads as its SQLSTATE, a success as "ok".
"""
import pathlib
import subprocess
import tempfile

import psycopg
import pytest

DB = "pgc_create_with_options"
RESTORE = "pgc_create_with_options_restore"

ALL = ["chunk_group_row_limit", "stripe_row_limit", "compression", "compression_level", "encode_effort",
       "sort_by", "ttl_column", "ttl_interval", "sketch_columns"]
PDEF = ["stripe_row_limit", "compression", "ttl_column", "ttl_interval", "sort_by", "sketch_columns"]

# option, value in WITH / SET, value for set_options, the SQLSTATE all three must give
BAD = [("chunk_group_row_limit", "10", "10", "22023"),
       ("stripe_row_limit", "10", "10", "22023"),
       ("compression", "'brotli'", "'brotli'", "22023"),
       ("compression_level", "99", "99", "22023"),
       ("encode_effort", "'slow'", "'slow'", "22023"),
       ("ttl_interval", "'-1 day'", "'-1 day'", "22023"),
       ("sort_by", "'nosuch'", "ARRAY['nosuch']::name[]", "P0001"),
       ("sketch_columns", "'nosuch'", "ARRAY['nosuch']::name[]", "42703")]


class Db:
    """One database of the cluster, read the way the shell's helpers read it."""

    def __init__(self, cluster, dbname):
        self.dsn = cluster.dsn(dbname=dbname)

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
        """-> the first column of the last row as text, "" for none or an error."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
                cur = conn.execute(sql.encode(), prepare=False)
                rows = cur.fetchall() if cur.description else []
                while cur.nextset():	# the last statement's rows, as psql -At prints last
                    rows = cur.fetchall() if cur.description else []
        except psycopg.Error:
            return ""
        if not rows or rows[-1][0] is None:
            return ""
        v = rows[-1][0]
        return ("t" if v else "f") if isinstance(v, bool) else str(v)

    def run(self, sql):
        """A setup step. A failure is not raised, as the shell's psql_run does not stop the
        suite: the checks that read what the step should have made report it instead, by
        name, which is what a red on a build without the feature has to look like."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
                conn.execute(sql.encode(), prepare=False)
        except psycopg.Error:
            pass

    def opt(self, rel, cols):
        expr = " || '|' || ".join(f"coalesce(o.{c}::text, 'null')" for c in cols)
        return self.q(f"SELECT coalesce((SELECT {expr} FROM pgcolumnar.options o "
                      f"WHERE o.regclass = '{rel}'::regclass), 'no row')")

    def groups(self, rel):
        return self.q(f"SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('{rel}')")

    def codecs(self, rel, col):
        return self.q(f"SELECT string_agg(DISTINCT block_codec::text, ',') FROM pgcolumnar.column_chunk "
                      f"WHERE storage_id = pgcolumnar.get_storage_id('{rel}') AND column_index = {col}")

    def vectors(self, rel):
        return self.q(f"SELECT count(*) FROM pgcolumnar.zone_map WHERE storage_id = pgcolumnar.get_storage_id('{rel}') "
                      "AND vector_index >= 0 AND column_index = 0")

    def stored(self, rel):
        return self.q(f"SELECT coalesce(sum(page_length), 0) FROM pgcolumnar.column_chunk "
                      f"WHERE storage_id = pgcolumnar.get_storage_id('{rel}')")

    def fill(self, rel, n=5000):
        self.run(f"INSERT INTO {rel} SELECT g, repeat('x', 200) FROM generate_series(1, {n}) g")

    def reloptions(self, rel):
        return self.q(f"SELECT coalesce(array_to_string(reloptions, ','), 'null') FROM pg_class WHERE oid = '{rel}'::regclass")


def _more(a, b):
    """-> "yes" when the positive number a is greater than the positive number b."""
    if a.isdigit() and b.isdigit() and int(b) > 0 and int(a) > int(b):
        return "yes"
    return f"no ({a} vs {b})"


def _tool(cluster, name, *args):
    return subprocess.run([str(pathlib.Path(cluster.bindir) / name), "-h", "127.0.0.1", "-p", str(cluster.port),
                           "-U", "postgres", *args], capture_output=True, text=True).returncode


def _admin(cluster, sql):
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute(sql)


def _measure(cluster, d):
    r = {"clean": d.st("SELECT 1"), "error": d.st("SELECT 1/0")}
    d.run(f"ALTER DATABASE {DB} SET pgcolumnar.fsst_min_gain_percent = 0")

    # ---- CREATE TABLE ... WITH: each option, and its effect on the next write
    d.run("CREATE TABLE cw_ctl (a int, b text) USING pgcolumnar")
    d.fill("cw_ctl")
    r["ctl groups"], r["ctl vectors"], r["ctl codecs"] = d.groups("cw_ctl"), d.vectors("cw_ctl"), d.codecs("cw_ctl", 1)

    r["stripe"] = d.st("CREATE TABLE cw_stripe (a int, b text) USING pgcolumnar WITH (stripe_row_limit = 1000)")
    d.fill("cw_stripe")
    r["stripe groups"] = d.groups("cw_stripe")
    r["chunk"] = d.st("CREATE TABLE cw_chunk (a int, b text) USING pgcolumnar WITH (chunk_group_row_limit = 1000)")
    d.fill("cw_chunk")
    r["chunk vectors"] = d.vectors("cw_chunk")
    r["none"] = d.st("CREATE TABLE cw_none (a int, b text) USING pgcolumnar WITH (compression = 'none')")
    d.fill("cw_none")
    r["none codecs"] = d.codecs("cw_none", 1)
    r["pglz"] = d.st("CREATE TABLE cw_pglz (a int, b text) USING pgcolumnar WITH (compression = 'pglz')")
    d.fill("cw_pglz")
    r["pglz codecs"] = d.codecs("cw_pglz", 1)

    r["l19"] = d.st("CREATE TABLE cw_l19 (a int, b text) USING pgcolumnar "
                    "WITH (compression = 'zstd', compression_level = 19)")
    d.run("CREATE TABLE cw_l1 (a int, b text) USING pgcolumnar WITH (compression = 'zstd', compression_level = 1)")
    for t in ("cw_l1", "cw_l19"):
        d.run(f"INSERT INTO {t} SELECT g, md5((g % 5000)::text) || md5(g::text) FROM generate_series(1, 20000) g")
    r["level"] = _more(d.stored("cw_l1"), d.stored("cw_l19"))

    r["fast"] = d.st("CREATE TABLE cw_fast (v text) USING pgcolumnar WITH (encode_effort = 'fast')")
    d.run("CREATE TABLE cw_full (v text) USING pgcolumnar")
    for t in ("cw_fast", "cw_full"):
        d.run(f"INSERT INTO {t} SELECT md5(g::text) FROM generate_series(1, 20000) g")
    r["effort"] = _more(d.stored("cw_fast"), d.stored("cw_full"))

    r["sort"] = d.st("CREATE TABLE cw_sort (a int, b text) USING pgcolumnar WITH (sort_by = 'b')")
    d.fill("cw_sort", 100)
    d.fill("cw_ctl", 100)
    r["sorted"] = d.st("SELECT pgcolumnar.vacuum_sorted('cw_sort')")
    r["sort key"] = d.q("SELECT sort_key::text FROM pgcolumnar.sort_status('cw_sort')")
    r["unsorted"] = d.st("SELECT pgcolumnar.vacuum_sorted('cw_ctl')")

    r["ttl"] = d.st("CREATE TABLE cw_ttl (ts timestamptz, v int) USING pgcolumnar "
                    "WITH (ttl_column = 'ts', ttl_interval = '1 day')")
    d.run("INSERT INTO cw_ttl SELECT now() - interval '10 days', g FROM generate_series(1, 100) g")
    d.run("INSERT INTO cw_ttl SELECT now(), g FROM generate_series(1, 50) g")
    r["expired"] = d.q("SELECT pgcolumnar.expire('cw_ttl')")
    r["kept"] = d.q("SELECT count(*) FROM cw_ttl")
    r["no ttl"] = d.st("SELECT pgcolumnar.expire('cw_ctl')")

    r["sk"] = d.st("CREATE TABLE cw_sk (a int, v int) USING pgcolumnar WITH (sketch_columns = 'v')")
    d.run("CREATE TABLE cw_nosk (a int, v int) USING pgcolumnar")
    for t in ("cw_sk", "cw_nosk"):
        d.run(f"INSERT INTO {t} SELECT g, g % 7 FROM generate_series(1, 1000) g")
    for t in ("cw_sk", "cw_nosk"):
        r[f"{t} sketches"] = d.q(f"SELECT count(*) FROM pgcolumnar.sketch WHERE storage_id = pgcolumnar.get_storage_id('{t}')")

    # ---- the row WITH writes is set_options' row
    r["all"] = d.st("CREATE TABLE cw_all (ts timestamptz, a int, \"B\" int) USING pgcolumnar WITH ("
                    "chunk_group_row_limit = 500, stripe_row_limit = 2000, compression = 'lz4', "
                    "compression_level = 3, encode_effort = 'fast', sort_by = 'a, \"B\"', "
                    "ttl_column = 'ts', ttl_interval = '3 days', sketch_columns = 'a')")
    d.run("CREATE TABLE cw_so (ts timestamptz, a int, \"B\" int) USING pgcolumnar; "
          "SELECT pgcolumnar.set_options('cw_so', chunk_group_row_limit => 500, stripe_row_limit => 2000, "
          "compression => 'lz4', compression_level => 3, encode_effort => 'fast', "
          "sort_by => ARRAY['a', 'B']::name[], ttl_column => 'ts', ttl_interval => '3 days', "
          "sketch_columns => ARRAY['a']::name[])")
    r["so row"], r["all row"] = d.opt("cw_so", ALL), d.opt("cw_all", ALL)
    r["all reloptions"] = d.reloptions("cw_all")
    r["mix"] = "|".join([d.st("CREATE TABLE cw_mix (a int) USING pgcolumnar WITH (fillfactor = 70, compression = 'none')"),
                         d.reloptions("cw_mix"), d.opt("cw_mix", ["compression"])])
    r["dflt"] = "|".join([d.st("SET default_table_access_method = pgcolumnar; "
                               "CREATE TABLE cw_dflt (a int) WITH (stripe_row_limit = 1000)"),
                          d.opt("cw_dflt", ["stripe_row_limit"])])
    r["tmp"] = d.q("CREATE TEMP TABLE cw_tmp (a int) USING pgcolumnar WITH (stripe_row_limit = 3000); "
                   "SELECT stripe_row_limit FROM pgcolumnar.options WHERE regclass = 'cw_tmp'::regclass")
    r["ifne"] = "|".join([d.st("CREATE TABLE IF NOT EXISTS cw_stripe (a int) USING pgcolumnar "
                               "WITH (stripe_row_limit = 5000)"), d.opt("cw_stripe", ["stripe_row_limit"])])
    r["ctas"] = d.st("CREATE TABLE cw_ctas USING pgcolumnar WITH (compression = 'none') AS SELECT 1 AS a")

    # ---- refusals
    r["heap"] = d.st("CREATE TABLE cw_heap (a int) USING heap WITH (compression = 'none')")
    r["heap made"] = d.q("SELECT count(*) FROM pg_class WHERE relname = 'cw_heap'")
    r["typo"] = d.st("CREATE TABLE cw_typo (a int) USING pgcolumnar WITH (compresion = 'none')")
    r["twice"] = d.st("CREATE TABLE cw_twice (a int) USING pgcolumnar WITH (compression = 'none', compression = 'lz4')")
    r["nan"] = d.st("CREATE TABLE cw_nan (a int) USING pgcolumnar WITH (stripe_row_limit = 'many')")
    r["noval"] = d.st("CREATE TABLE cw_noval (a int) USING pgcolumnar WITH (compression)")
    r["left"] = "|".join([d.q("SELECT count(*) FROM pg_class WHERE relname IN ('cw_typo', 'cw_twice', 'cw_nan', 'cw_noval')"),
                          d.q("SELECT count(*) FROM pgcolumnar.options o "
                              "WHERE NOT EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = o.regclass)")])
    d.run("CREATE TABLE cw_bad (ts timestamptz, a int) USING pgcolumnar")
    for name, wval, sval, _want in BAD:
        r[("bad", name)] = "|".join([
            d.st(f"CREATE TABLE cw_bad2 (ts timestamptz, a int) USING pgcolumnar WITH ({name} = {wval})"),
            d.st(f"ALTER TABLE cw_bad SET ({name} = {wval})"),
            d.st(f"SELECT pgcolumnar.set_options('cw_bad', {name} => {sval})")])
    r["bad row"] = d.opt("cw_bad", ALL)

    # ---- ALTER TABLE ... SET and RESET
    d.run("CREATE TABLE ca (a int, b text, ts timestamptz) USING pgcolumnar")
    r["alter stripe"] = d.st("ALTER TABLE ca SET (stripe_row_limit = 1000)")
    d.fill("ca")
    r["alter groups"] = d.groups("ca")
    r["reset stripe"] = "|".join([d.st("ALTER TABLE ca RESET (stripe_row_limit)"), d.opt("ca", ["stripe_row_limit"])])
    d.fill("ca")
    r["reset groups"] = d.groups("ca")
    r["set ttl"] = "|".join([d.st("ALTER TABLE ca SET (ttl_column = 'ts', ttl_interval = '7 days')"),
                             d.opt("ca", ["ttl_column", "ttl_interval"])])
    r["reset ttl"] = "|".join([d.st("ALTER TABLE ca RESET (ttl_column, ttl_interval)"),
                               d.opt("ca", ["ttl_column", "ttl_interval"])])
    r["alter mix"] = "|".join([d.st("ALTER TABLE ca SET (fillfactor = 60, compression = 'pglz')"),
                               d.reloptions("ca"), d.opt("ca", ["compression"])])
    r["reset mix"] = "|".join([d.st("ALTER TABLE ca RESET (fillfactor, compression)"),
                               d.reloptions("ca"), d.opt("ca", ["compression"])])
    r["one row set"] = "|".join([d.st("SELECT pgcolumnar.set_options('ca', compression => 'lz4'); "
                                      "ALTER TABLE ca SET (compression_level = 5)"),
                                 d.opt("ca", ["compression", "compression_level"])])
    r["one row reset"] = "|".join([d.st("SELECT pgcolumnar.reset_options('ca', compression => true); "
                                        "ALTER TABLE ca RESET (compression_level)"),
                                   d.opt("ca", ["compression", "compression_level"])])
    r["reset value"] = d.st("ALTER TABLE ca RESET (compression = 'none')")
    d.run("DROP ROLE IF EXISTS cw_other")
    d.run("CREATE ROLE cw_other")
    r["not owner"] = "|".join([d.st("SET ROLE cw_other; ALTER TABLE ca SET (compression = 'none')"),
                               d.opt("ca", ["compression"])])
    r["if exists"] = d.st("ALTER TABLE IF EXISTS cw_missing SET (compression = 'none')")
    d.run("CREATE TABLE ca_heap (a int)")
    r["alter heap"] = d.st("ALTER TABLE ca_heap SET (compression = 'none')")
    d.run("CREATE MATERIALIZED VIEW ca_mv USING pgcolumnar AS SELECT g AS a FROM generate_series(1, 10) g")
    r["matview"] = "|".join([d.st("ALTER MATERIALIZED VIEW ca_mv SET (stripe_row_limit = 1000)"),
                             d.opt("ca_mv", ["stripe_row_limit"])])

    # ---- subcommand order across multiple SET / RESET clauses (#2536)
    d.run("CREATE TABLE ca_ord_heap (a int) WITH (fillfactor = 70)")
    r["ord heap reset set"] = "|".join([
        d.st("ALTER TABLE ca_ord_heap RESET (fillfactor), SET (fillfactor = 80)"),
        d.reloptions("ca_ord_heap")])
    r["ord heap set set"] = "|".join([
        d.st("ALTER TABLE ca_ord_heap SET (fillfactor = 60), SET (fillfactor = 90)"),
        d.reloptions("ca_ord_heap")])
    d.run("CREATE TABLE ca_ord (a int, b text) USING pgcolumnar WITH (stripe_row_limit = 5000)")
    r["ord reset set"] = "|".join([
        d.st("ALTER TABLE ca_ord RESET (stripe_row_limit), SET (stripe_row_limit = 1000)"),
        d.opt("ca_ord", ["stripe_row_limit"])])
    d.fill("ca_ord")
    r["ord reset set groups"] = d.groups("ca_ord")
    r["ord set set"] = "|".join([
        d.st("ALTER TABLE ca_ord SET (stripe_row_limit = 2000), SET (stripe_row_limit = 3000)"),
        d.opt("ca_ord", ["stripe_row_limit"])])
    r["ord set reset set"] = "|".join([
        d.st("ALTER TABLE ca_ord SET (stripe_row_limit = 2000), RESET (stripe_row_limit), SET (stripe_row_limit = 4000)"),
        d.opt("ca_ord", ["stripe_row_limit"])])
    r["ord set reset"] = "|".join([
        d.st("ALTER TABLE ca_ord SET (stripe_row_limit = 2000), RESET (stripe_row_limit)"),
        d.opt("ca_ord", ["stripe_row_limit"])])
    r["ord dup in one set"] = "|".join([
        d.st("ALTER TABLE ca_ord SET (stripe_row_limit = 2000, stripe_row_limit = 3000)"),
        d.opt("ca_ord", ["stripe_row_limit"])])
    d.run("ALTER TABLE ca_ord SET (stripe_row_limit = 2000)")
    r["ord rollback"] = "|".join([
        d.st("ALTER TABLE ca_ord RESET (stripe_row_limit), SET (stripe_row_limit = 50)"),
        d.opt("ca_ord", ["stripe_row_limit"])])
    r["ord matview"] = "|".join([
        d.st("ALTER MATERIALIZED VIEW ca_mv RESET (stripe_row_limit), SET (stripe_row_limit = 2000)"),
        d.opt("ca_mv", ["stripe_row_limit"])])

    # ---- partitioned parents
    r["plain parent"] = d.st("CREATE TABLE cp_plain (a int) PARTITION BY RANGE (a); "
                             "SELECT pgcolumnar.set_options('cp_plain', compression => 'none')")
    r["plain parent with"] = d.st("CREATE TABLE cp_plain2 (a int) PARTITION BY RANGE (a) WITH (compression = 'none')")
    # core's answer differs by major (22023 on 15, 42809 from 16): the want is its answer for an unknown name
    core = d.st("CREATE TABLE cp_plain3 (a int) PARTITION BY RANGE (a) WITH (no_such_parameter = 1)")
    r["core says"] = "core accepted an unknown name" if core == "ok" else core
    vnum = d.q("SHOW server_version_num")
    r["major"] = int(vnum) // 10000 if vnum.isdigit() else vnum
    if isinstance(r["major"], int) and r["major"] >= 17:
        _parents(d, r)
        d.run("CREATE TABLE cd_p (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar "
              "WITH (stripe_row_limit = 1000, compression = 'none'); "
              "CREATE TABLE cd_p1 PARTITION OF cd_p FOR VALUES FROM ('2020-01-01') TO ('2021-01-01')")

    # ---- event triggers: an options-only ALTER TABLE never reaches core's
    d.run("CREATE TABLE cw_evt_log (obj text); CREATE FUNCTION cw_evt() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO public.cw_evt_log VALUES (tg_tag); END $$; CREATE EVENT TRIGGER cw_evt ON ddl_command_end WHEN TAG IN ('ALTER TABLE') EXECUTE FUNCTION cw_evt(); CREATE TABLE cw_evh (a int) USING heap; CREATE TABLE cw_evc (a int) USING pgcolumnar")
    d.run("TRUNCATE cw_evt_log")
    s = d.st("ALTER TABLE cw_evh SET (fillfactor = 80)")
    r["evt heap"] = f"{s}|" + d.q("SELECT count(*) FROM cw_evt_log")
    d.run("TRUNCATE cw_evt_log")
    s = d.st("ALTER TABLE cw_evc SET (compression = 'none', parallel_workers = 2)")
    r["evt mixed"] = f"{s}|" + d.q("SELECT count(*) FROM cw_evt_log")
    d.run("TRUNCATE cw_evt_log")
    s = d.st("ALTER TABLE cw_evc SET (compression = 'lz4')")
    r["evt ours"] = f"{s}|" + d.q("SELECT count(*) FROM cw_evt_log")
    d.run("DROP EVENT TRIGGER cw_evt; DROP FUNCTION cw_evt(); DROP TABLE cw_evt_log, cw_evh, cw_evc")

    # ---- pg_dump
    rows_sql = ("SELECT string_agg(o.regclass::text || '=' || concat_ws('/', "
                + ", ".join(f"o.{c}" for c in ALL) + "), ' ' ORDER BY o.regclass::text) FROM pgcolumnar.options o")
    n = d.q("SELECT count(*) FROM pgcolumnar.options")
    r["rows to carry"] = "yes" if n.isdigit() and int(n) >= 1 else f"no [{n}]"
    with tempfile.TemporaryDirectory() as tmp:
        path = str(pathlib.Path(tmp) / "create_with_options.sql")
        r["dump rc"] = str(_tool(cluster, "pg_dump", "-d", DB, "-f", path))
        text = pathlib.Path(path).read_text() if pathlib.Path(path).exists() else ""
        r["dump with"] = str(sum(1 for line in text.splitlines()
                             if line.lstrip().startswith("WITH (") and any(
                                 o in line for o in ("stripe_row_limit", "compression", "sort_by",
                                                     "ttl_column", "sketch_columns"))))
        _admin(cluster, f"DROP DATABASE IF EXISTS {RESTORE}")
        _admin(cluster, f"CREATE DATABASE {RESTORE}")
        try:
            r["restore rc"] = str(_tool(cluster, "psql", "-d", RESTORE, "-X", "-q", "-v", "ON_ERROR_STOP=1", "-f", path))
            rd = Db(cluster, RESTORE)
            r["src rows"] = d.q(rows_sql) or "the source read nothing"
            r["restored rows"] = rd.q(rows_sql)
            g0 = rd.groups("cw_stripe")
            rd.run("INSERT INTO cw_stripe SELECT g, repeat('x', 200) FROM generate_series(1, 5000) g")
            g1 = rd.groups("cw_stripe")
            r["restored groups"] = str(int(g1) - int(g0)) if g0.isdigit() and g1.isdigit() else f"no reading [{g0}] [{g1}]"
        finally:
            _admin(cluster, f"DROP DATABASE IF EXISTS {RESTORE} WITH (FORCE)")
    return r


def _parents(d, r):
    p = {}
    # the premise on its own table, so it does not depend on WITH
    d.run("CREATE TABLE cp_am (a int) PARTITION BY RANGE (a) USING pgcolumnar")
    p["parent_am"] = d.q("SELECT c.relkind::text || a.amname::text FROM pg_class c JOIN pg_am a ON a.oid = c.relam "
                         "WHERE c.oid = 'cp_am'::regclass")
    p["parent_with"] = d.st("CREATE TABLE cp (ts timestamptz, at timestamptz, v int, b text) PARTITION BY RANGE (ts) "
                            "USING pgcolumnar WITH (stripe_row_limit = 1000, compression = 'none', ttl_column = 'at', "
                            "ttl_interval = '7 days', sort_by = 'v', sketch_columns = 'v')")
    p["parent_row"] = d.opt("cp", PDEF)
    d.run("CREATE TABLE cp1 PARTITION OF cp FOR VALUES FROM ('2020-01-01') TO ('2020-02-01')")
    p["cp1_row"] = d.opt("cp1", PDEF)
    d.run("INSERT INTO cp SELECT '2020-01-02', now(), g, repeat('x', 200) FROM generate_series(1, 5000) g")
    p["cp1_effect"] = f"{d.groups('cp1')}|{d.codecs('cp1', 3)}"
    d.run("CREATE TABLE cp2 PARTITION OF cp FOR VALUES FROM ('2020-02-01') TO ('2020-03-01') WITH (compression = 'pglz')")
    p["cp2_row"] = d.opt("cp2", ["stripe_row_limit", "compression", "ttl_column"])
    d.run("CREATE TABLE cpa (ts timestamptz, at timestamptz, v int, b text) USING pgcolumnar WITH (compression = 'lz4'); "
          "ALTER TABLE cp ATTACH PARTITION cpa FOR VALUES FROM ('2020-03-01') TO ('2020-04-01')")
    p["cpa_row"] = d.opt("cpa", ["stripe_row_limit", "compression", "sort_by"])
    # defaults by set_options, the parent made without them, so the premise does not depend on WITH
    d.run("CREATE TABLE cq (ts timestamptz, v int) PARTITION BY RANGE (ts) USING pgcolumnar")
    d.run("SELECT pgcolumnar.set_options('cq', stripe_row_limit => 1500, compression => 'pglz')")
    made = d.q("SELECT pgcolumnar.partition_create_ahead('cq', '1 day', 2)")
    p["made"] = "yes" if made.isdigit() and int(made) >= 1 else f"no [{made}]"
    p["made_want"] = made or "none made"
    p["made_rows"] = d.q("SELECT count(*) FROM pg_inherits i JOIN pgcolumnar.options o ON o.regclass = i.inhrelid "
                         "WHERE i.inhparent = 'cq'::regclass AND o.stripe_row_limit = 1500 AND o.compression = 'pglz'")
    d.run("CREATE TABLE cph PARTITION OF cp FOR VALUES FROM ('2020-04-01') TO ('2020-05-01') USING heap")
    p["heap_part"] = d.opt("cph", ["compression"])
    p["set_parent"] = "|".join([d.st("SELECT pgcolumnar.set_options('cp', encode_effort => 'fast')"),
                                d.opt("cp", ["encode_effort"])])
    p["alter_parent"] = "|".join([d.st("ALTER TABLE cp SET (stripe_row_limit = 2000)"),
                                  d.opt("cp", ["stripe_row_limit"]), d.opt("cp1", ["stripe_row_limit"])])
    p["reset_parent"] = "|".join([d.st("ALTER TABLE cp RESET (sketch_columns)"), d.opt("cp", ["sketch_columns"])])
    p["reset_options_parent"] = "|".join([d.st("SELECT pgcolumnar.reset_options('cp', encode_effort => true)"),
                                          d.opt("cp", ["encode_effort"])])
    p["rename"] = "|".join([d.st("ALTER TABLE cp RENAME COLUMN at TO at2"),
                            d.opt("cp", ["ttl_column"]), d.opt("cp1", ["ttl_column"])])
    p["drop_col"] = "|".join([d.st("ALTER TABLE cp DROP COLUMN at2"), d.opt("cp", ["ttl_column", "ttl_interval"])])
    d.run("CREATE TABLE cps PARTITION OF cp FOR VALUES FROM ('2021-01-01') TO ('2022-01-01') PARTITION BY RANGE (ts); "
          "CREATE TABLE cps1 PARTITION OF cps FOR VALUES FROM ('2021-01-01') TO ('2021-02-01')")
    p["sub"] = f"{d.opt('cps', ['stripe_row_limit', 'compression'])}|{d.opt('cps1', ['stripe_row_limit', 'compression'])}"
    oids = d.q("SELECT string_agg(relid::oid::text, ',') FROM pg_partition_tree('cp')") or "0"
    p["drop"] = "|".join([d.st("DROP TABLE cp"),
                          d.q(f"SELECT count(*) FROM pgcolumnar.options WHERE regclass::oid IN ({oids})")])
    r["parents"] = p


@pytest.fixture(scope="module")
def cw(pgc_cluster):
    _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    _admin(pgc_cluster, f"CREATE DATABASE {DB}")
    try:
        d = Db(pgc_cluster, DB)
        with psycopg.connect(d.dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        yield _measure(pgc_cluster, d)
    finally:
        _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        _admin(pgc_cluster, "DROP ROLE IF EXISTS cw_other")


# ---- the checks ------------------------------------------------------------------------
#
# ONE TEST PER CHECK, so a build without the feature reports every red by name, as the
# shell does, instead of the first one per function. Each row is the shell's check name,
# the measurement's key, and the want: a literal, or "@key" for another measurement.

CHECKS = [
    ("premise: st reports a clean statement", "clean", "ok"),
    ("premise: st reports an error's SQLSTATE", "error", "22012"),
    # CREATE TABLE ... WITH, each option and its effect on the next write
    ("control: 5000 rows into a table with no options make 1 row group", "ctl groups", "1"),
    ("control: and 1 chunk group", "ctl vectors", "1"),
    ("control: and every chunk of the text column is zstd (block codec 3)", "ctl codecs", "3"),
    ("CREATE TABLE ... WITH (stripe_row_limit = 1000) is accepted", "stripe", "ok"),
    ("stripe_row_limit from WITH cuts 5000 rows into 5 row groups", "stripe groups", "5"),
    ("CREATE TABLE ... WITH (chunk_group_row_limit = 1000) is accepted", "chunk", "ok"),
    ("chunk_group_row_limit from WITH gives 5000 rows 5 chunk groups", "chunk vectors", "5"),
    ("CREATE TABLE ... WITH (compression = 'none') is accepted", "none", "ok"),
    ("compression = 'none' from WITH stores every chunk of the text column uncompressed (block codec 0)",
     "none codecs", "0"),
    ("CREATE TABLE ... WITH (compression = 'pglz') is accepted", "pglz", "ok"),
    ("compression = 'pglz' from WITH stores every chunk of the text column with pglz (block codec 1)",
     "pglz codecs", "1"),
    ("CREATE TABLE ... WITH (compression = 'zstd', compression_level = 19) is accepted", "l19", "ok"),
    ("compression_level = 19 from WITH stores fewer bytes than level 1 from WITH", "level", "yes"),
    ("CREATE TABLE ... WITH (encode_effort = 'fast') is accepted", "fast", "ok"),
    ("encode_effort = 'fast' from WITH stores more bytes of md5 text than the default", "effort", "yes"),
    ("CREATE TABLE ... WITH (sort_by = 'b') is accepted", "sort", "ok"),
    ("vacuum_sorted() with no columns applies the sort_by WITH declared", "sorted", "ok"),
    ("and sort_status reports the declared key", "sort key", "{b}"),
    ("control: vacuum_sorted() with no columns on a table with no sort_by is refused with 22023", "unsorted", "22023"),
    ("CREATE TABLE ... WITH (ttl_column = 'ts', ttl_interval = '1 day') is accepted", "ttl", "ok"),
    ("expire() retires the old row group under the retention WITH declared", "expired", "1"),
    ("and keeps the 50 rows inside it", "kept", "50"),
    ("control: expire() on a table with no retention is refused with 55000", "no ttl", "55000"),
    ("CREATE TABLE ... WITH (sketch_columns = 'v') is accepted", "sk", "ok"),
    ("sketch_columns from WITH gives the row group a sketch", "cw_sk sketches", "1"),
    ("control: a table with no sketch_columns has no sketch", "cw_nosk sketches", "0"),
    # the row WITH writes is set_options' row
    ("CREATE TABLE ... WITH every option at once is accepted", "all", "ok"),
    ("premise: set_options recorded every value", "so row", "500|2000|lz4|3|fast|{a,B}|ts|3 days|{a}"),
    ("the options row WITH records is the row set_options records for the same values", "all row", "@so row"),
    ("pgcolumnar options are not written to pg_class.reloptions", "all reloptions", "null"),
    ("a core option in the same WITH still reaches pg_class.reloptions", "mix", "ok|fillfactor=70|none"),
    ("with default_table_access_method = pgcolumnar, WITH needs no USING", "dflt", "ok|1000"),
    ("a temporary table takes WITH options too", "tmp", "3000"),
    ("CREATE TABLE IF NOT EXISTS on an existing table leaves its options alone", "ifne", "ok|1000"),
    ("CREATE TABLE AS ... WITH a pgcolumnar option is still refused with 22023 (out of scope)", "ctas", "22023"),
    # refusals
    ("a pgcolumnar option in WITH on a heap table is still refused with 22023", "heap", "22023"),
    ("and the heap table is not created", "heap made", "0"),
    ("a misspelt option is still refused with 22023", "typo", "22023"),
    ("an option given twice is refused with 22023", "twice", "22023"),
    ("an integer option that is not a number is refused with 22023", "nan", "22023"),
    ("an option with no value is refused with 22023", "noval", "22023"),
    ("a refused CREATE leaves neither a table nor an options row", "left", "0|0"),
    ("and none of the refused values was stored", "bad row", "no row"),
    # ALTER TABLE ... SET and RESET
    ("ALTER TABLE ... SET (stripe_row_limit = 1000) is accepted", "alter stripe", "ok"),
    ("stripe_row_limit from ALTER TABLE ... SET cuts the next 5000 rows into 5 row groups", "alter groups", "5"),
    ("ALTER TABLE ... RESET (stripe_row_limit) clears it", "reset stripe", "ok|null"),
    ("and the next 5000 rows go into 1 row group", "reset groups", "6"),
    ("ALTER TABLE ... SET (ttl_column, ttl_interval) records the retention", "set ttl", "ok|ts|7 days"),
    ("ALTER TABLE ... RESET (ttl_column, ttl_interval) clears the retention, which reset_options cannot",
     "reset ttl", "ok|null|null"),
    ("a core option in the same ALTER TABLE ... SET still reaches pg_class.reloptions", "alter mix",
     "ok|fillfactor=60|pglz"),
    ("ALTER TABLE ... RESET of a core and a pgcolumnar option clears both", "reset mix", "ok|null|null"),
    ("set_options and ALTER TABLE ... SET edit one row", "one row set", "ok|lz4|5"),
    ("reset_options and ALTER TABLE ... RESET edit one row", "one row reset", "ok|null|null"),
    ("RESET with a value is refused with 42601", "reset value", "42601"),
    ("ALTER TABLE ... SET by a role that does not own the table is refused with 42501", "not owner", "42501|null"),
    ("ALTER TABLE IF EXISTS ... SET on a missing table is not an error", "if exists", "ok"),
    ("ALTER TABLE ... SET (compression) on a heap table is still refused with 22023", "alter heap", "22023"),
    ("ALTER MATERIALIZED VIEW ... SET records the option for a columnar matview", "matview", "ok|1000"),
    # subcommand order across multiple SET / RESET clauses (#2536)
    ("heap control: ALTER TABLE ... RESET (fillfactor), SET (fillfactor = 80) leaves fillfactor = 80",
     "ord heap reset set", "ok|fillfactor=80"),
    ("heap control: sequential ALTER TABLE ... SET (fillfactor) subcommands keep the last value",
     "ord heap set set", "ok|fillfactor=90"),
    ("ALTER TABLE ... RESET (stripe_row_limit), SET (stripe_row_limit = 1000) keeps the later SET",
     "ord reset set", "ok|1000"),
    ("and that stripe_row_limit = 1000 takes effect: 5000 rows make 5 row groups",
     "ord reset set groups", "5"),
    ("sequential ALTER TABLE ... SET (stripe_row_limit) subcommands keep the last value",
     "ord set set", "ok|3000"),
    ("ALTER TABLE ... SET, RESET, SET leaves the final SET value",
     "ord set reset set", "ok|4000"),
    ("ALTER TABLE ... SET (stripe_row_limit = 2000), RESET (stripe_row_limit) leaves null",
     "ord set reset", "ok|null"),
    ("duplicate option inside a single ALTER TABLE ... SET clause is still refused with 22023",
     "ord dup in one set", "22023|null"),
    ("error in a later SET subcommand rolls back an earlier RESET in the same ALTER TABLE",
     "ord rollback", "22023|2000"),
    ("ALTER MATERIALIZED VIEW ... RESET (stripe_row_limit), SET (stripe_row_limit = 2000) keeps the later SET",
     "ord matview", "ok|2000"),
    # partitioned parents, every major
    ("a partitioned parent without the pgcolumnar access method is still refused by set_options with 42809",
     "plain parent", "42809"),
    ("WITH (compression) on a partitioned parent without the pgcolumnar access method is refused as core "
     "refuses an unknown name there", "plain parent with", "@core says"),
    # event triggers
    ("heap control: ALTER TABLE ... SET (fillfactor) on a heap table fires a ddl_command_end event trigger",
     "evt heap", "ok|1"),
    ("an ALTER TABLE ... SET that also sets a core option fires the event trigger",
     "evt mixed", "ok|1"),
    ("an ALTER TABLE ... SET made only of pgcolumnar options fires no event trigger (a documented limit)",
     "evt ours", "ok|0"),
    # pg_dump
    ("premise: the source holds options rows to carry", "rows to carry", "yes"),
    ("pg_dump exited 0", "dump rc", "0"),
    ("the dump carries no pgcolumnar option in a WITH clause", "dump with", "0"),
    ("restoring the dump into a new database exited 0 (ON_ERROR_STOP)", "restore rc", "0"),
    ("every options row survives the round trip", "restored rows", "@src rows"),
    ("after the restore a WITH-created table still writes with its options: 5000 more rows make 5 more row groups",
     "restored groups", "5"),
]

# The PostgreSQL 17 arms: a pgcolumnar partitioned parent's defaults. The id is the key,
# so expected_unrunnable.txt can name each one on 15 and 16.
PARENT_CHECKS = [
    ("premise: a partitioned table can carry the pgcolumnar access method", "parent_am", "ppgcolumnar"),
    ("CREATE TABLE ... PARTITION BY ... USING pgcolumnar WITH (...) is accepted", "parent_with", "ok"),
    ("the parent records the defaults WITH gave it", "parent_row", "1000|none|at|7 days|{v}|{v}"),
    ("CREATE TABLE ... PARTITION OF takes the parent's defaults", "cp1_row", "1000|none|at|7 days|{v}|{v}"),
    ("and they take effect: 5000 rows into the new partition make 5 uncompressed row groups", "cp1_effect", "5|0"),
    ("a partition's own WITH beats the parent's default, and the rest still come from the parent", "cp2_row",
     "1000|pglz|at"),
    ("ATTACH PARTITION fills in only what the table did not set", "cpa_row", "1000|lz4|{v}"),
    ("premise: partition_create_ahead created at least one partition", "made", "yes"),
    ("every partition partition_create_ahead made takes the parent's defaults", "made_rows", "@made_want"),
    ("a heap partition of a pgcolumnar parent gets no options row", "heap_part", "no row"),
    ("set_options on a pgcolumnar partitioned parent is accepted", "set_parent", "ok|fast"),
    ("ALTER TABLE ... SET on the parent changes its defaults, not its existing partitions", "alter_parent",
     "ok|2000|1000"),
    ("ALTER TABLE ... RESET on the parent clears a default", "reset_parent", "ok|null"),
    ("reset_options on a pgcolumnar partitioned parent is accepted", "reset_options_parent", "ok|null"),
    ("a column rename on the parent follows into its declared retention", "rename", "ok|at2|at2"),
    ("a column drop on the parent clears its declared retention", "drop_col", "ok|null|null"),
    ("a sub-partitioned parent takes the defaults and passes them on", "sub", "2000|none|2000|none"),
    ("DROP TABLE on the parent removes its options row and its partitions' rows", "drop", "ok|0"),
]


def _want(values, want):
    return values.get(want[1:], "") if want.startswith("@") else want


@pytest.mark.parametrize("name,key,want", CHECKS, ids=[k.replace(" ", "_") for _n, k, _w in CHECKS])
def test_check(cw, expect, name, key, want):
    expect.text(cw[key], _want(cw, want), name)


@pytest.mark.parametrize("opt,wval,sval,want", BAD, ids=[b[0] for b in BAD])
def test_every_door_refuses_a_bad_value_as_set_options_does(cw, expect, opt, wval, sval, want):
    expect.text(cw[("bad", opt)], f"{want}|{want}|{want}",
                f"invalid {opt}: CREATE ... WITH, ALTER TABLE ... SET and set_options all refuse it with {want}")


def test_the_server_major_is_known(cw, expect):
    major = cw["major"]
    expect.text("a number" if isinstance(major, int) else f"not a number: {major!r}", "a number",
                "premise: the server major is known, so the PG17 floor can be applied")


@pytest.mark.parametrize("name,key,want", PARENT_CHECKS, ids=[k for _n, k, _w in PARENT_CHECKS])
def test_a_pgcolumnar_parents_defaults(cw, expect, name, key, want):
    major = cw["major"]
    if not isinstance(major, int) or major < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"a partitioned table cannot carry an access method before PostgreSQL 17; this server is {major}",
                          name=name)
        return
    p = cw["parents"]
    expect.text(p[key], _want(p, want), name)
