"""Every extension function, and the SQL the extension runs from C, resolves names
under search_path pg_catalog, pg_temp, never through a schema on the caller's
search_path. The pytest twin of `test/extension_function_search_path.sh`, every check
by the shell's name.

PostgreSQL recommends that the functions of an extension script pin search_path.
Every SQL-callable function in the extension carries SET search_path = pg_catalog,
pg_temp, and so does the SQL that ALTER TABLE ... SET, ALTER TABLE ... RESET and
CREATE TABLE ... PARTITION OF run through SPI, and the maintenance daemon's worker.

THE PROBES. An ordinary role, r_plain, owns a schema `probe` on the database's
search_path, holding exact-match operators and functions for argument types where
pg_catalog has only an inexact match. Each INSERTs its name into probe.probe_log and
returns exactly what pg_catalog returns, so nothing behaves differently. A body that
resolved a name through the caller's search_path leaves a row in probe_log.

Each arm empties probe_log, runs one operation and asserts probe_log is still empty,
beside a check that the operation did its normal work. The catalog arm: every
function the extension owns, other than an aggregate, the ones typed internal or as a
handler and the three row loaders, has search_path = pg_catalog, pg_temp in proconfig.
The row loaders (import_arrow, import_parquet, parallel_copy) store rows as COPY FROM
does and fire the target's triggers, whose bodies resolve names through the caller's
search_path as under COPY; one arm holds that. analyze needs
PostgreSQL 18 and a partitioned table carries an access method only from 17, so
those arms decline below.

ON A PRIVATE DATABASE, built by a module fixture: the database's search_path names
probe, and the daemon's worker reads it from there. The daemon is turned on by ALTER
SYSTEM for one pass and the settings are reset at teardown, as test_autovacuum.py
does on the shared cluster.
"""
import time

import psycopg
import pytest

from pgc_vacuity import QUERY_ERROR, query_error

DB = "pgc_ext_fn_search_path"
TOUCHED = ("pgcolumnar.autovacuum", "pgcolumnar.autovacuum_naptime",
           "pgcolumnar.autovacuum_compact_threshold")
ALL_PROBES = ("*(numeric,double precision),=(oid,regclass),=(regclass,oid),=(regclass,regclass),"
              ">(real,integer),format(text,text,text),pg_sleep(real),quote_ident(name)")

PROBES = r"""
SET ROLE r_plain;
CREATE TABLE probe.probe_log (fn text, who text);
CREATE FUNCTION probe.note(fn text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN INSERT INTO probe.probe_log VALUES (fn, current_user::text); END $$;
CREATE FUNCTION probe.gt_real_int(real, integer) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('>(real,integer)'); RETURN $1 OPERATOR(pg_catalog.>) $2::real; END $$;
CREATE OPERATOR probe.> (LEFTARG = real, RIGHTARG = integer, FUNCTION = probe.gt_real_int);
CREATE FUNCTION probe.eq_oid_regclass(oid, regclass) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('=(oid,regclass)'); RETURN $1 OPERATOR(pg_catalog.=) $2::oid; END $$;
CREATE OPERATOR probe.= (LEFTARG = oid, RIGHTARG = regclass, FUNCTION = probe.eq_oid_regclass);
CREATE FUNCTION probe.eq_regclass_oid(regclass, oid) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('=(regclass,oid)'); RETURN $1::oid OPERATOR(pg_catalog.=) $2; END $$;
CREATE OPERATOR probe.= (LEFTARG = regclass, RIGHTARG = oid, FUNCTION = probe.eq_regclass_oid);
CREATE FUNCTION probe.eq_regclass_regclass(regclass, regclass) RETURNS bool LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('=(regclass,regclass)'); RETURN $1::oid OPERATOR(pg_catalog.=) $2::oid; END $$;
CREATE OPERATOR probe.= (LEFTARG = regclass, RIGHTARG = regclass, FUNCTION = probe.eq_regclass_regclass);
CREATE FUNCTION probe.mul_numeric_float8(numeric, double precision) RETURNS double precision LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('*(numeric,double precision)'); RETURN $1::double precision OPERATOR(pg_catalog.*) $2; END $$;
CREATE OPERATOR probe.* (LEFTARG = numeric, RIGHTARG = double precision, FUNCTION = probe.mul_numeric_float8);
CREATE FUNCTION probe.format(text, text, text) RETURNS text LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('format(text,text,text)'); RETURN pg_catalog.format($1, $2, $3); END $$;
CREATE FUNCTION probe.pg_sleep(real) RETURNS void LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('pg_sleep(real)'); PERFORM pg_catalog.pg_sleep($1); END $$;
CREATE FUNCTION probe.quote_ident(name) RETURNS text LANGUAGE plpgsql AS $$
BEGIN PERFORM probe.note('quote_ident(name)'); RETURN pg_catalog.quote_ident($1::text); END $$;
RESET ROLE;
"""

CATALOG_FNS = """FROM pg_depend d JOIN pg_proc p ON p.oid = d.objid
 WHERE d.classid = 'pg_proc'::regclass AND d.refclassid = 'pg_extension'::regclass
   AND d.refobjid = (SELECT oid FROM pg_extension WHERE extname = 'pgcolumnar')
   AND d.deptype = 'e' AND p.prokind <> 'a'
   AND NOT (p.prorettype::regtype::text IN ('internal', 'fdw_handler', 'table_am_handler',
                                            'index_am_handler', 'tsm_handler', 'language_handler'))
   AND NOT ('internal'::regtype = ANY (p.proargtypes::oid[]))
   AND p.proname NOT IN ('import_arrow', 'import_parquet', 'parallel_copy')"""

LOGGED = ("SELECT coalesce(string_agg(DISTINCT fn COLLATE \"C\", ',' ORDER BY fn COLLATE \"C\"), 'none') "
          "FROM probe.probe_log")


def _sweep(d):
    """(name, SQL), in the shell's order: the exports write the files the readers read."""
    return [
        ("column_extent", "SELECT pgcolumnar.column_extent('sw', 'id')"),
        ("check_sketch_column", "SELECT pgcolumnar.check_sketch_column('sw', 'id')"),
        ("get_storage_id", "SELECT pgcolumnar.get_storage_id('sw')"),
        ("add_projection", "SELECT pgcolumnar.add_projection('sw', 'swp', ARRAY['v'], ARRAY['v'])"),
        ("read_projection", "SELECT count(*) FROM pgcolumnar.read_projection('sw', 'swp')"),
        ("reconstruct_via_projection", "SELECT count(*) FROM pgcolumnar.reconstruct_via_projection('sw', 'swp')"),
        ("drop_projection", "SELECT pgcolumnar.drop_projection('sw', 'swp')"),
        ("require_caller_select", "SELECT pgcolumnar.require_caller_select('sw')"),
        ("stats", "SELECT count(*) FROM pgcolumnar.stats('sw')"),
        ("sort_status", "SELECT total_groups FROM pgcolumnar.sort_status('sw')"),
        ("maintenance_due", "SELECT recommendation FROM pgcolumnar.maintenance_due('sw')"),
        ("expire", "SELECT pgcolumnar.expire('sw_ttl')"),
        ("vacuum", "SELECT pgcolumnar.vacuum('sw')"),
        ("vacuum_sorted", "SELECT pgcolumnar.vacuum_sorted('sw', 'id')"),
        ("cluster", "SELECT pgcolumnar.cluster('sw', 'id')"),
        ("cluster_hilbert", "SELECT pgcolumnar.cluster_hilbert('sw', 'id', 'v')"),
        ("compact", "SELECT pgcolumnar.compact('sw')"),
        ("compact_rewrite", "SELECT pgcolumnar.compact_rewrite('sw', 0.0)"),
        ("recluster", "SELECT pgcolumnar.recluster('sw', 'id')"),
        ("recluster_hilbert", "SELECT pgcolumnar.recluster_hilbert('sw', 'id', 'v')"),
        ("merge_small_groups", "SELECT pgcolumnar.merge_small_groups('sw')"),
        ("vm_selftest", "SELECT pgcolumnar.vm_selftest('sw', 0)"),
        ("vm_is_visible", "SELECT pgcolumnar.vm_is_visible('sw', 0)"),
        ("row_tid", "SELECT pgcolumnar.row_tid(1)"),
        ("path_glob_matches", "SELECT pgcolumnar.path_glob_matches('*.parquet', 'a.parquet')"),
        ("export_parquet", f"SELECT pgcolumnar.export_parquet('sw', '{d}/sw.parquet')"),
        ("parallel_export_parquet", f"SELECT pgcolumnar.parallel_export_parquet('sw', '{d}/swp', 2)"),
        ("parquet_schema", f"SELECT count(*) FROM pgcolumnar.parquet_schema('{d}/sw.parquet')"),
        ("read_parquet", f"SELECT count(*) FROM pgcolumnar.read_parquet('{d}/sw.parquet') AS t(id int, v int)"),
        ("import_parquet", f"SELECT pgcolumnar.import_parquet('sw_in', '{d}/sw.parquet')"),
        ("export_arrow", f"SELECT pgcolumnar.export_arrow('sw', '{d}/sw.arrow', 'file')"),
        ("read_arrow", f"SELECT count(*) FROM pgcolumnar.read_arrow('{d}/sw.arrow') AS t(id int, v int)"),
        ("import_arrow", f"SELECT pgcolumnar.import_arrow('sw_in', '{d}/sw.arrow')"),
        ("file_split_offsets", f"SELECT count(*) FROM pgcolumnar.file_split_offsets('{d}/sw.csv', 2)"),
        ("parallel_copy", f"SELECT pgcolumnar.parallel_copy('sw_in', '{d}/sw.csv', 2, format => 'csv')"),
        ("create_rollup", "SELECT pgcolumnar.create_rollup('sw_r', 'sw_src', 'ts', '1 hour', '2024-01-01', "
                          "'{dev}', '{sum}', '{v}')"),
        ("refresh_rollup", "SELECT pgcolumnar.refresh_rollup('sw_r')"),
        ("rebase_rollup", "SELECT pgcolumnar.rebase_rollup('sw_r')"),
        ("rollup_source_groups", "SELECT count(*) FROM pgcolumnar.rollup_source_groups('sw_src')"),
        ("rollup_source_leaves", "SELECT count(*) FROM pgcolumnar.rollup_source_leaves('sw_src')"),
        ("rollup_source_retired", "SELECT count(*) FROM pgcolumnar.rollup_source_retired('sw_src')"),
        ("partition_create_ahead", "SELECT pgcolumnar.partition_create_ahead('sw_pt', '1 day', 2)"),
        ("partition_drop_candidates", "SELECT count(*) FROM pgcolumnar.partition_drop_candidates('sw_pt', 'timestamptz')"),
        ("partition_drop_plan", "SELECT count(*) FROM pgcolumnar.partition_drop_plan('sw_pt', now())"),
        ("tier_partition", f"SELECT pgcolumnar.tier_partition('sw_pt_old', 'sw_srv', '{d}/sw_pt_old.parquet')"),
        ("truncate", "SELECT pgcolumnar.truncate('sw_in')"),
    ]


class Db:
    def __init__(self, dsn):
        self.conn = psycopg.connect(dsn, autocommit=True)

    def qe(self, sql):
        """-> the first value as text, '' for no row or NULL, or a query_error()."""
        try:
            cur = self.conn.execute(sql)
            row = cur.fetchone() if cur.description else None
        except psycopg.Error as exc:
            return query_error(str(exc).splitlines()[0])
        return "" if row is None or row[0] is None else str(row[0])

    def run(self, sql):
        self.conn.execute(sql)

    def logged(self):
        return self.qe(LOGGED)

    def clear(self):
        self.conn.execute("TRUNCATE probe.probe_log")

    def dead(self, rel):
        return self.qe(f"SELECT coalesce(sum(deletedrows), 0) FROM pgcolumnar.stats('{rel}')")


@pytest.fixture(scope="module")
def sp(pgc_cluster, server_dir):
    admin = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    admin.execute(f'DROP DATABASE IF EXISTS "{DB}"')
    admin.execute(f'CREATE DATABASE "{DB}"')
    setup = psycopg.connect(pgc_cluster.dsn(dbname=DB), autocommit=True)
    r = {}
    try:
        setup.execute("CREATE EXTENSION pgcolumnar")
        setup.execute("DO $$ BEGIN CREATE ROLE r_plain; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        setup.execute("CREATE SCHEMA probe AUTHORIZATION r_plain")
        setup.execute(PROBES)
        setup.execute(f'ALTER DATABASE "{DB}" SET search_path = "$user", public, probe')
        setup.close()
        db = Db(pgc_cluster.dsn(dbname=DB))       # a new session: it starts with that search_path
        r["major"] = int(db.qe("SELECT current_setting('server_version_num')")) // 10000

        db.clear()
        r["probe answers"] = db.qe(
            "SELECT concat_ws('|', 1::real > 0, 0::oid = 'pg_class'::regclass, 'pg_class'::regclass = 0::oid, "
            "'pg_class'::regclass = 'pg_class'::regclass, 2::numeric * 1.5::float8, "
            "format('%s-%s'::text, 'a'::text, 'b'::text), quote_ident('A'::name), pg_sleep(0::real)::text)")
        r["probe logged"] = db.logged()

        r["catalog n"] = db.qe(f"SELECT count(*) {CATALOG_FNS}")
        r["catalog unpinned"] = db.qe(
            f"SELECT coalesce(string_agg(p.oid::regprocedure::text, ', ' ORDER BY 1), 'none') {CATALOG_FNS} "
            "AND NOT ('search_path=pg_catalog, pg_temp' = ANY (coalesce(p.proconfig, '{}')))")

        db.run("CREATE SCHEMA vf")
        db.run("CREATE TABLE vf.t (id int, v int) USING pgcolumnar")
        db.run("INSERT INTO vf.t SELECT g, g FROM generate_series(1, 3000) g")
        db.run("DELETE FROM vf.t WHERE id % 3 = 0")
        db.clear()
        db.qe("SELECT pgcolumnar.vacuum_full('vf', 0.01)")
        r["vacuum_full"] = db.logged()
        r["vacuum_full dead"] = db.dead("vf.t")

        db.run("CREATE TABLE so (id int, v text) USING pgcolumnar")
        db.clear()
        db.qe("SELECT pgcolumnar.set_options('so', compression => 'lz4')")
        r["set_options"] = db.logged()
        r["set_options row"] = db.qe("SELECT coalesce((SELECT compression::text FROM pgcolumnar.options "
                                     "WHERE regclass = 'so'::regclass), 'no row')")
        db.clear()
        db.qe("SELECT pgcolumnar.reset_options('so', compression => true)")
        r["reset_options"] = db.logged()
        r["reset_options row"] = db.qe("SELECT coalesce((SELECT coalesce(compression::text, 'null') FROM "
                                       "pgcolumnar.options WHERE regclass = 'so'::regclass), 'no row')")

        db.run("CREATE TABLE an (id int, v int) USING pgcolumnar")
        db.run("INSERT INTO an SELECT g, g % 10 FROM generate_series(1, 2000) g")
        if r["major"] >= 18:
            db.clear()
            db.qe("SELECT pgcolumnar.analyze('an')")
            r["analyze"] = db.logged()
            r["analyze stats"] = db.qe("SELECT count(*) FROM pg_stats WHERE schemaname = 'public' "
                                       "AND tablename = 'an'")

        db.run("CREATE TABLE rp (id int, v int) USING pgcolumnar")
        db.run("INSERT INTO rp SELECT g, g FROM generate_series(1, 1000) g")
        db.run("SELECT pgcolumnar.add_projection('rp', 'rp_v', ARRAY['v'], ARRAY['v'])")
        db.clear()
        rebuilt = db.qe("SELECT pgcolumnar.rebuild_projections('rp')")
        r["rebuild_projections"] = db.logged()
        r["rebuild_projections result"] = (
            rebuilt + "|" + db.qe("SELECT count(*) FROM pgcolumnar.read_projection('rp', 'rp_v')"))

        am = ("SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam "
              "WHERE c.oid = 'public.conv'::regclass")
        db.run("CREATE TABLE conv (id int, v text)")
        db.run("INSERT INTO conv SELECT g, g::text FROM generate_series(1, 500) g")
        db.clear()
        db.qe("SELECT pgcolumnar.alter_table_set_access_method('conv', 'pgcolumnar')")
        r["atsam"] = db.logged()
        r["atsam result"] = db.qe(am) + "|" + db.qe("SELECT count(*) FROM conv")
        conv_text = db.qe("SELECT pgcolumnar.alter_table_set_access_method('conv'::text, 'heap')")
        r["atsam text"] = conv_text if conv_text.startswith(QUERY_ERROR) else db.qe(am)

        opt = ("SELECT coalesce((SELECT coalesce(compression::text, 'null') FROM pgcolumnar.options "
               "WHERE regclass = '{}'::regclass), 'no row')")
        db.run("CREATE TABLE at (id int, v text) USING pgcolumnar")
        db.clear()
        db.qe("ALTER TABLE at SET (compression = 'zstd')")
        r["at set"] = db.logged()
        r["at set row"] = db.qe(opt.format("at"))
        db.clear()
        db.qe("ALTER TABLE at RESET (compression)")
        r["at reset"] = db.logged()
        r["at reset row"] = db.qe(opt.format("at"))

        if r["major"] >= 17:
            db.run("CREATE TABLE pp (k int, v int) PARTITION BY RANGE (k) USING pgcolumnar")
            db.run("SELECT pgcolumnar.set_options('pp', compression => 'lz4')")
            db.clear()
            db.qe("CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (10)")
            r["partition of"] = db.logged()
            r["partition of row"] = db.qe(opt.format("pp1"))

        d = str(server_dir)
        for sql in ("CREATE TABLE sw (id int, v int) USING pgcolumnar",
                    "INSERT INTO sw SELECT g, g % 50 FROM generate_series(1, 3000) g",
                    "DELETE FROM sw WHERE id % 7 = 0",
                    "CREATE TABLE sw_in (id int, v int) USING pgcolumnar",
                    f"COPY (SELECT g, g FROM generate_series(1, 500) g) TO '{d}/sw.csv' WITH (FORMAT csv)",
                    "CREATE TABLE sw_ttl (ts timestamptz, v int) USING pgcolumnar",
                    "INSERT INTO sw_ttl SELECT now() - g * interval '1 hour', g FROM generate_series(1, 100) g",
                    "SELECT pgcolumnar.set_options('sw_ttl', ttl_column => 'ts', ttl_interval => '1 day')",
                    "CREATE TABLE sw_src (ts timestamptz, dev int, v int) USING pgcolumnar",
                    "INSERT INTO sw_src SELECT '2024-01-01'::timestamptz + g * interval '1 minute', g % 4, g "
                    "FROM generate_series(1, 600) g",
                    "CREATE TABLE sw_pt (ts timestamptz, v int) PARTITION BY RANGE (ts)",
                    "CREATE TABLE sw_pt_old PARTITION OF sw_pt FOR VALUES FROM ('2020-01-01') TO ('2020-01-02') "
                    "USING pgcolumnar",
                    "INSERT INTO sw_pt VALUES ('2020-01-01 12:00', 1)",
                    "DO $$BEGIN EXECUTE format('CREATE TABLE sw_pt_now PARTITION OF sw_pt FOR VALUES FROM (%L) "
                    "TO (%L) USING pgcolumnar', date_trunc('day', now()), date_trunc('day', now()) + "
                    "interval '1 day'); END$$",
                    "CREATE SERVER sw_srv FOREIGN DATA WRAPPER pgcolumnar_parquet"):
            db.run(sql)
        bad = []
        for fn, sql in _sweep(d):
            db.clear()
            out = db.qe(sql)
            if out.startswith(QUERY_ERROR):
                bad.append(f"{fn} failed: {out}")
                continue
            used = db.logged()
            if used != "none":
                bad.append(f"{fn} used {used}")
        r["sweep"] = "; ".join(bad) or "none"

        db.run("CREATE TABLE lt (id int, v int) USING pgcolumnar")
        db.run("CREATE TABLE lt_log (id int)")
        db.run("CREATE FUNCTION lt_note() RETURNS trigger LANGUAGE plpgsql AS $$ "
               "BEGIN INSERT INTO lt_log VALUES (NEW.id); RETURN NEW; END $$")
        db.run("CREATE TRIGGER lt_note AFTER INSERT ON lt FOR EACH ROW EXECUTE FUNCTION lt_note()")
        loaded = db.qe(f"SELECT pgcolumnar.import_parquet('lt', '{d}/sw.parquet')")
        r["loader"] = ("yes" if loaded.isdigit() and int(loaded) > 0
                       and db.qe("SELECT count(*) FROM lt_log") == loaded else f"no [{loaded}]")

        db.run("CREATE TABLE core_h (id int, v int)")
        db.run("INSERT INTO core_h SELECT g, g FROM generate_series(1, 100) g")
        db.clear()
        db.qe("VACUUM FULL core_h")
        db.qe("ALTER TABLE core_h SET (fillfactor = 50)")
        db.qe("ANALYZE core_h")
        r["core"] = db.logged()

        # CREATE and ALTER PUBLICATION: the utility hook reads a publication's
        # members through SPI to warn about the pgcolumnar tables it brings in. That
        # SQL compares relam with an integer literal, so its probe is =(oid,integer),
        # made for this arm only and dropped after it.
        db.run("SET ROLE r_plain")
        db.run("CREATE FUNCTION probe.eq_oid_int(oid, integer) RETURNS bool LANGUAGE plpgsql AS $$ "
               "BEGIN PERFORM probe.note('=(oid,integer)'); RETURN $1 OPERATOR(pg_catalog.=) $2::oid; END $$")
        db.run("CREATE OPERATOR probe.= (LEFTARG = oid, RIGHTARG = integer, FUNCTION = probe.eq_oid_int)")
        db.run("RESET ROLE")
        db.clear()
        r["pub probe"] = (db.qe("SELECT (0::oid = 0)::text || '|' || (0::oid = 1)::text")
                          + "|" + db.logged())
        notes = []
        db.conn.add_notice_handler(lambda d: notes.append(d.message_primary or ""))
        db.clear()
        db.qe("CREATE PUBLICATION pub_all FOR ALL TABLES")
        r["pub create warned"] = ("yes" if any("covers pgcolumnar tables" in n for n in notes)
                                  else f"no [{notes}]")
        r["pub create"] = db.logged()
        # pub_s starts with a member, so the read of its members before the ALTER
        # has a row to compare.
        db.run("CREATE SCHEMA pubs")
        db.run("CREATE TABLE pubs.h (id int)")
        db.run("CREATE PUBLICATION pub_s FOR TABLES IN SCHEMA pubs")
        notes.clear()
        db.clear()
        db.qe("ALTER PUBLICATION pub_s ADD TABLES IN SCHEMA public")
        r["pub alter warned"] = ("yes" if any("covers pgcolumnar tables" in n for n in notes)
                                 else f"no [{notes}]")
        r["pub alter"] = db.logged()
        db.run("DROP PUBLICATION pub_all, pub_s")
        db.run("DROP SCHEMA pubs CASCADE")
        db.run("DROP OPERATOR probe.= (oid, integer)")
        db.run("DROP FUNCTION probe.eq_oid_int(oid, integer)")

        db.run("CREATE TABLE av (id int, v int, pad text) USING pgcolumnar")
        db.run("SELECT pgcolumnar.set_options('av', chunk_group_row_limit => 1000)")
        db.run("INSERT INTO av SELECT g, g % 100, md5(g::text) FROM generate_series(1, 20000) g")
        db.run("DELETE FROM av WHERE (id * 2654435761)::bigint % 100 < 40")
        before = db.dead("av")
        db.clear()
        for k, v in (("pgcolumnar.autovacuum_naptime", "1"),
                     ("pgcolumnar.autovacuum_compact_threshold", "0.1"),
                     ("pgcolumnar.autovacuum", "on")):
            admin.execute(f"ALTER SYSTEM SET {k} = {v}")
        admin.execute("SELECT pg_reload_conf()")
        after = before
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            time.sleep(1)
            after = db.dead("av")
            if after == "0":
                break
        admin.execute("ALTER SYSTEM SET pgcolumnar.autovacuum = off")
        admin.execute("SELECT pg_reload_conf()")
        r["daemon compacted"] = ("yes" if before.isdigit() and int(before) > 4000 and after == "0"
                                 else f"no [{before} -> {after}]")
        r["daemon"] = db.logged()
        db.conn.close()
        yield r
    finally:
        for g in TOUCHED:
            try:
                admin.execute(f"ALTER SYSTEM RESET {g}")
            except psycopg.Error:
                pass
        admin.execute("SELECT pg_reload_conf()")
        admin.execute(f'DROP DATABASE IF EXISTS "{DB}" WITH (FORCE)')
        admin.close()


def test_each_probe_answers_as_pg_catalog_would(sp, expect):
    expect.text(sp["probe answers"], 't|f|f|t|3|a-b|"A"|', "premise: each probe answers as pg_catalog would")


def test_each_probe_records_itself(sp, expect):
    expect.text(sp["probe logged"], ALL_PROBES,
                "premise: each probe, called under the caller's search_path, records itself")


def test_the_catalog_arm_reads_the_extensions_functions(sp, expect):
    n = sp["catalog n"]
    expect.text("yes" if n.isdigit() and int(n) >= 85 else f"no [{n}]", "yes",
                "premise: the catalog arm reads at least 85 of the extension's functions")


def test_every_extension_function_pins_search_path(sp, expect):
    expect.text(sp["catalog unpinned"], "none",
                "every extension function but the row loaders and those typed internal or as a handler pins search_path to pg_catalog, pg_temp")


ARMS = [
    ("vacuum_full", "none", "vacuum_full: nothing in the caller's search_path is used"),
    ("vacuum_full dead", "0", "vacuum_full: the schema's table has no deleted rows left"),
    ("set_options", "none", "set_options: nothing in the caller's search_path is used"),
    ("set_options row", "lz4", "set_options: the option is stored"),
    ("reset_options", "none", "reset_options: nothing in the caller's search_path is used"),
    ("reset_options row", "null", "reset_options: the option is cleared"),
    ("rebuild_projections", "none", "rebuild_projections: nothing in the caller's search_path is used"),
    ("rebuild_projections result", "0|1000",
     "rebuild_projections: a present projection is counted as not rebuilt and still reads"),
    ("atsam", "none", "alter_table_set_access_method: nothing in the caller's search_path is used"),
    ("atsam result", "pgcolumnar|500", "alter_table_set_access_method: an unqualified name is converted, rows kept"),
    ("atsam text", "heap", "alter_table_set_access_method: a text argument still resolves"),
    ("at set", "none", "ALTER TABLE SET: nothing in the caller's search_path is used"),
    ("at set row", "zstd", "ALTER TABLE SET: the option is stored"),
    ("at reset", "none", "ALTER TABLE RESET: nothing in the caller's search_path is used"),
    ("at reset row", "null", "ALTER TABLE RESET: the option is cleared"),
    ("sweep", "none", "every other function, called on real data, uses nothing in the caller's search_path"),
    ("loader", "yes", "row loaders: import_parquet fires the table's trigger under the caller's search_path"),
    ("core", "none",
     "control: core VACUUM FULL, ALTER TABLE SET and ANALYZE use nothing in the caller's search_path"),
    ("pub probe", "true|false|=(oid,integer)",
     "premise: the =(oid,integer) probe answers as pg_catalog would and records itself"),
    ("pub create warned", "yes",
     "premise: CREATE PUBLICATION ran the member check, which warns about the pgcolumnar tables"),
    ("pub create", "none", "CREATE PUBLICATION: nothing in the caller's search_path is used"),
    ("pub alter warned", "yes",
     "premise: ALTER PUBLICATION ran the member check, which warns about the pgcolumnar tables"),
    ("pub alter", "none", "ALTER PUBLICATION: nothing in the caller's search_path is used"),
    ("daemon compacted", "yes", "maintenance daemon: the pass compacted the table"),
    ("daemon", "none", "maintenance daemon: nothing in the database's search_path is used"),
]


@pytest.mark.parametrize("key,want,name", ARMS, ids=[k.replace(" ", "_") for k, _w, _n in ARMS])
def test_an_operation_uses_nothing_in_the_callers_search_path(sp, expect, key, want, name):
    expect.text(sp[key], want, name)


@pytest.mark.parametrize("key,want,name", [
    ("analyze", "none", "analyze: nothing in the caller's search_path is used"),
    ("analyze stats", "2", "analyze: statistics are written for every column"),
], ids=["analyze", "analyze_stats"])
def test_analyze_uses_nothing_in_the_callers_search_path(sp, expect, key, want, name):
    if sp["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"pgcolumnar.analyze() needs pg_restore_attribute_stats, PG18+; this server is {sp['major']}",
                          name=name)
        return
    expect.text(sp[key], want, name)


@pytest.mark.parametrize("key,want,name", [
    ("partition of", "none", "PARTITION OF: nothing in the caller's search_path is used"),
    ("partition of row", "lz4", "PARTITION OF: the partition takes the parent's options"),
], ids=["partition_of", "partition_of_row"])
def test_partition_of_uses_nothing_in_the_callers_search_path(sp, expect, key, want, name):
    if sp["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"a partitioned table cannot carry an access method before PostgreSQL 17; "
                          f"this server is {sp['major']}",
                          name=name)
        return
    expect.text(sp[key], want, name)
