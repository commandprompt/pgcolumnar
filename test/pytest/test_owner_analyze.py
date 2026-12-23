"""A table's owner may run pgcolumnar.analyze and pgcolumnar.rebuild_projections on
their own table (#2561). The pytest twin of `test/owner_analyze.sh`, every check by the
shell's name (#1341).

Both functions read the extension's catalogs, which carry no GRANT, and both run with
the caller's rights. So a table's owner who is not a superuser got 42501 on their own
table.

The fix keeps both functions at the caller's rights. Only the catalog reads move into
two SECURITY DEFINER helpers, analyze_catalog and unbuilt_projections. Each checks that
the calling role owns the table and returns only that table's rows. The reads of the
table itself stay the caller's. analyze reads each column with a SELECT that includes
the table's inheritance children, and an owner may attach a foreign table on a
pgcolumnar_parquet server as a child. That read is refused with 42501, as the owner's
own SELECT is, and pg_stats gains no row.

rebuild_projections with no argument covers the tables the caller owns, all of them for
a superuser. Another role's table is skipped without a message. A declaration whose
table is gone is still removed (#304), whoever calls. analyze_catalog judges the caller
again under the table's lock (#2472's pattern). The helpers pin search_path, so an
operator the owner plants ahead of pg_catalog never runs as a superuser.

analyze needs PostgreSQL 18; its arms cannot run below that. ON A PRIVATE DATABASE,
built by a module fixture, each measurement on a connection of its own.
"""
import os
import shutil
import tempfile
import threading
import time

import psycopg
import pytest

DB = "pgc_owner_analyze"
OWN = "pgc_oa_own"  # owns t, holds USAGE on pgcolumnar and on the parquet server
OTHER = "pgc_oa_other"  # owns nothing here, holds USAGE on pgcolumnar
HEIR = "pgc_oa_heir"  # owns the secret table, receives t in the ownership race
SECRET = "oa_secret_2561"  # the table the non-owner must not learn about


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

    def all(self, sql):
        """-> (the last result's first column as text, every notice's text and the
        error's text joined), as psql at verbose verbosity prints them."""
        msgs = []
        last = ""
        try:
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
                conn.add_notice_handler(lambda d: msgs.append(
                    " ".join(str(x) for x in (d.message_primary, d.message_detail, d.message_hint,
                                               d.context) if x)))
                try:
                    cur = conn.execute(sql.encode(), prepare=False)
                    rows = cur.fetchall() if cur.description else []
                    while cur.nextset():
                        rows = cur.fetchall() if cur.description else []
                    if rows and rows[-1][0] is not None:
                        last = str(rows[-1][0])
                except psycopg.Error as exc:
                    d = exc.diag
                    msgs.append(" ".join(str(x) for x in (d.message_primary, d.message_detail,
                                                           d.message_hint, d.context) if x))
        except psycopg.OperationalError as exc:
            msgs.append(str(exc))
        return last, "\n".join(msgs)

    def q(self, sql):
        """-> the first column of the last row as text, "" for none or an error."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
                cur = conn.execute(sql.encode(), prepare=False)
                rows = cur.fetchall() if cur.description else []
                while cur.nextset():
                    rows = cur.fetchall() if cur.description else []
        except psycopg.Error:
            return ""
        if not rows or rows[-1][0] is None:
            return ""
        v = rows[-1][0]
        return ("true" if v else "false") if isinstance(v, bool) else str(v)

    def run(self, sql):
        """A setup step. A failure is not raised, as the shell's psql_run does not stop
        the suite: the checks that read what the step made report it instead."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, connect_timeout=5) as conn:
                conn.execute(sql.encode(), prepare=False)
        except psycopg.Error:
            pass

    def built(self, rel):
        return self.q("SELECT count(*) FROM pgcolumnar.projection p "
                      f"WHERE p.storage_id = pgcolumnar.get_storage_id('{rel}') AND p.projection_id > 0")

    def nd(self, rel, col):
        return self.q("SELECT coalesce((SELECT n_distinct::text FROM pg_stats WHERE schemaname = 'public' "
                      f"AND tablename = '{rel}' AND attname = '{col}'), 'none')")

    def stats(self, rel):
        return self.q(f"SELECT count(*) FROM pg_stats WHERE schemaname = 'public' AND tablename = '{rel}'")

    def fresh(self):
        """t (columnar, OWN), h (heap, OWN) and the secret table (columnar, HEIR), each
        with 1000 rows; t and the secret table carry a declared projection p with no
        storage behind it, as a logical restore leaves them."""
        self.run(f"DROP TABLE IF EXISTS t, h, {SECRET} CASCADE")
        self.run("CREATE TABLE t (id int, v int) USING pgcolumnar; "
                 "CREATE TABLE h (id int, v int) USING heap; "
                 f"CREATE TABLE {SECRET} (id int, v int) USING pgcolumnar; "
                 "INSERT INTO t SELECT g, g % 7 FROM generate_series(1, 1000) g; "
                 "INSERT INTO h SELECT g, g % 7 FROM generate_series(1, 1000) g; "
                 f"INSERT INTO {SECRET} SELECT g, g % 7 FROM generate_series(1, 1000) g; "
                 f"ALTER TABLE t OWNER TO {OWN}; ALTER TABLE h OWNER TO {OWN}; "
                 f"ALTER TABLE {SECRET} OWNER TO {HEIR}; "
                 "INSERT INTO pgcolumnar.projection_declaration VALUES "
                 "('t'::regclass, 'p', ARRAY['v'], ARRAY['v']), "
                 f"('{SECRET}'::regclass, 'p', ARRAY['v'], ARRAY['v'])")


def _admin(cluster, sql):
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute(sql)


def _race(d, r, name, rel, call):
    """The call as OWN, raced against ALTER TABLE rel OWNER TO the heir.

    A holder keeps the ALTER uncommitted until the call is seen waiting for rel's lock,
    then commits. Records the premises, the call's SQLSTATE and its notices under name.
    """
    d.fresh()
    relid = d.q(f"SELECT '{rel}'::regclass::oid")
    holder = caller = None
    caught = []
    notices = []
    queued = False
    finished = False
    try:
        holder = psycopg.connect(d.dsn, autocommit=True)
        holder.execute("BEGIN")
        holder.execute(f"ALTER TABLE {rel} OWNER TO {HEIR}")
        caller = psycopg.connect(d.dsn, autocommit=True)
        caller.add_notice_handler(lambda diag: notices.append(diag.message_primary or ""))
        caller.execute(f"SET ROLE {OWN}")
        pid = caller.execute("SELECT pg_backend_pid()").fetchone()[0]

        def go():
            try:
                caller.execute(call)
            except psycopg.Error as exc:
                caught.append(exc)

        worker = threading.Thread(target=go)
        worker.start()
        with psycopg.connect(d.dsn, autocommit=True) as watch:
            for _ in range(200):
                if watch.execute(
                        "SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid "
                        "WHERE l.pid = %s AND l.locktype = 'relation' AND l.relation = %s::oid "
                        "AND NOT l.granted AND a.wait_event_type = 'Lock'", (pid, relid)).fetchone():
                    queued = True
                    break
                if not worker.is_alive():
                    break
                time.sleep(0.05)
        holder.execute("COMMIT")  # commit the ALTER whatever the poll saw
        worker.join(timeout=15)
        finished = not worker.is_alive()
    finally:
        if caller is not None and finished:
            caller.close()
        if holder is not None:
            holder.close()
    r[f"{name} queued"] = repr(queued)
    r[f"{name} finished"] = repr(finished)
    r[f"{name} heir"] = d.q(f"SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = '{rel}'::regclass")
    r[f"{name} state"] = (caught[0].sqlstate or "no sqlstate") if caught else "none"
    r[f"{name} skipping"] = str(sum(1 for n in notices if "skipping" in n))


def _measure(d, workdir):
    r = {"major": int(d.q("SELECT current_setting('server_version_num')") or 0) // 10000}
    major = r["major"]
    for role in (OWN, OTHER, HEIR):
        d.run(f"DO $$ BEGIN CREATE ROLE {role} NOSUPERUSER; "
              "EXCEPTION WHEN duplicate_object THEN NULL; END $$")
    d.run(f"GRANT USAGE, CREATE ON SCHEMA public TO {OWN}, {OTHER}, {HEIR}")
    d.run(f"GRANT USAGE ON SCHEMA pgcolumnar TO {OWN}, {OTHER}")
    d.run("CREATE TABLE IF NOT EXISTS race_go (x int)")

    r["own role"] = d.q(f"SELECT rolsuper::text || '|' || has_schema_privilege('{OWN}', 'pgcolumnar', 'USAGE')::text "
                        f"FROM pg_roles WHERE rolname = '{OWN}'")
    r["no grant"] = d.q(f"SELECT has_table_privilege('{OWN}', 'pgcolumnar.storage', 'SELECT')::text || '|' || "
                        f"has_table_privilege('{OWN}', 'pgcolumnar.zone_map', 'SELECT')::text || '|' || "
                        f"has_table_privilege('{OWN}', 'pgcolumnar.projection_declaration', 'SELECT')::text")

    # ---- analyze_catalog
    d.fresh()
    r["declared"] = f"{d.built('t')}|{d.built(SECRET)}"
    r["catalog own"] = d.q(f"SET ROLE {OWN}; SELECT (c.storage_id = pgcolumnar.get_storage_id('t'))::text "
                           "|| '|' || c.written_columns::text FROM pgcolumnar.analyze_catalog('t') c")
    r["catalog other"] = d.st(f"SET ROLE {OTHER}; SELECT * FROM pgcolumnar.analyze_catalog('t')")
    r["catalog su"] = d.st("SELECT * FROM pgcolumnar.analyze_catalog('t')")

    # ---- analyze
    if major >= 18:
        s = d.st(f"SET ROLE {OWN}; ANALYZE h")
        r["analyze heap"] = f"{s}|{'rows' if int(d.stats('h') or 0) > 0 else 'none'}"
        s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.analyze('t')")
        r["analyze own"] = f"{s}|{'rows' if int(d.stats('t') or 0) > 0 else 'none'}"
        r["analyze cols"] = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.analyze('t', ARRAY['v'])")
        s = d.st(f"SET ROLE {OTHER}; SELECT pgcolumnar.analyze('{SECRET}')")
        r["analyze other"] = f"{s}|{d.stats(SECRET)}"
        r["analyze su"] = d.st("SELECT pgcolumnar.analyze('t')")
        d.run("DROP TABLE IF EXISTS td; "
              "CREATE TABLE td (a int) USING pgcolumnar; INSERT INTO td VALUES (1), (1), (2); "
              "ALTER TABLE td DROP COLUMN a; ALTER TABLE td ADD COLUMN b int; "
              f"ALTER TABLE td OWNER TO {OWN}")
        s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.analyze('td')")
        r["analyze dropped"] = f"{s}|{d.stats('td')}"
        d.run("DROP TABLE IF EXISTS td")
        # row-level security (#2565 review B1)
        d.run("DROP TABLE IF EXISTS tr; "
              "CREATE TABLE tr (id int, v int) USING pgcolumnar; "
              "INSERT INTO tr SELECT g, CASE WHEN g <= 10 THEN 0 ELSE 1 END FROM generate_series(1, 1000) g; "
              f"ALTER TABLE tr OWNER TO {OWN}; "
              "ALTER TABLE tr ENABLE ROW LEVEL SECURITY; ALTER TABLE tr FORCE ROW LEVEL SECURITY; "
              "CREATE POLICY tr_first_ten ON tr USING (id <= 10)")
        r["rls premise"] = d.q(f"SET ROLE {OWN}; SELECT count(*) || '|' || count(DISTINCT v) FROM tr")
        s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.analyze('tr')")
        r["rls forced"] = f"{s}|{d.stats('tr')}"
        d.run("ALTER TABLE tr NO FORCE ROW LEVEL SECURITY")
        s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.analyze('tr')")
        ours = f"{s}|{d.nd('tr', 'v')}"
        d.run("SELECT pg_clear_attribute_stats('public', 'tr', 'v', false)")
        s = d.st(f"SET ROLE {OWN}; ANALYZE tr")
        core = f"{s}|{d.nd('tr', 'v')}"
        r["rls not forced"] = f"{ours}|{core}"
        d.run("ALTER TABLE tr FORCE ROW LEVEL SECURITY; SELECT pg_clear_attribute_stats('public', 'tr', 'v', false)")
        s = d.st("SELECT pgcolumnar.analyze('tr')")
        r["rls su"] = f"{s}|{d.nd('tr', 'v')}"
        d.run("DROP TABLE IF EXISTS tr")

    # ---- analyze never reads what the owner may not read
    path = os.path.join(workdir, "secret.parquet")
    d.run("DROP TABLE IF EXISTS tf, oa_src CASCADE; DROP SERVER IF EXISTS oa_pq CASCADE; "
          "CREATE SERVER oa_pq FOREIGN DATA WRAPPER pgcolumnar_parquet; "
          f"GRANT USAGE ON FOREIGN SERVER oa_pq TO {OWN}; "
          "CREATE TABLE oa_src (id int, v int) USING pgcolumnar; "
          "INSERT INTO oa_src SELECT g, 424242 FROM generate_series(1, 100) g")
    d.run(f"SELECT pgcolumnar.export_parquet('oa_src', '{path}')")
    d.run("CREATE TABLE tf (id int, v int) USING pgcolumnar; "
          "INSERT INTO tf SELECT g, g % 7 FROM generate_series(1, 1000) g; "
          f"ALTER TABLE tf OWNER TO {OWN}")
    d.st(f"SET ROLE {OWN}; CREATE FOREIGN TABLE tf_kid () INHERITS (tf) SERVER oa_pq OPTIONS (path '{path}')")
    r["kid premise"] = d.q("SELECT count(*) FILTER (WHERE v = 424242) FROM tf")
    r["kid select"] = d.st(f"SET ROLE {OWN}; SELECT count(*) FROM tf")
    if major >= 18:
        s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.analyze('tf')")
        r["kid analyze"] = f"{s}|{d.stats('tf')}"
        r["kid sentinel"] = d.q("SELECT count(*) FROM pg_stats WHERE most_common_vals::text LIKE '%424242%' "
                                "OR histogram_bounds::text LIKE '%424242%'")
    d.run("DROP TABLE IF EXISTS tf, oa_src CASCADE; DROP SERVER IF EXISTS oa_pq CASCADE")

    # ---- rebuild_projections
    d.fresh()
    r["rebuild own rel"] = d.q(f"SET ROLE {OWN}; SELECT pgcolumnar.rebuild_projections('t')") + f"|{d.built('t')}"
    d.fresh()
    r["rebuild own all"] = (d.q(f"SET ROLE {OWN}; SELECT pgcolumnar.rebuild_projections()")
                            + f"|{d.built('t')}|{d.built(SECRET)}")
    d.fresh()
    last, msgs = d.all(f"SET ROLE {OTHER}; SELECT pgcolumnar.rebuild_projections()")
    r["rebuild other all"] = f"{last}|{d.built('t')}|{d.built(SECRET)}"
    r["rebuild other names"] = str(sum(1 for line in msgs.splitlines()
                                       if SECRET in line or '"t"' in line or "public.t" in line))
    s = d.st(f"SET ROLE {OTHER}; SELECT pgcolumnar.rebuild_projections('{SECRET}')")
    r["rebuild other rel"] = f"{s}|{d.built(SECRET)}"
    r["unbuilt other all"] = d.q(f"SET ROLE {OTHER}; SELECT count(*) FROM pgcolumnar.unbuilt_projections()")
    r["unbuilt other rel"] = d.st(f"SET ROLE {OTHER}; SELECT * FROM pgcolumnar.unbuilt_projections('{SECRET}')")
    r["rebuild su all"] = (d.q("SELECT pgcolumnar.rebuild_projections()")
                           + f"|{d.built('t')}|{d.built(SECRET)}")

    # a forced policy does not narrow a projection the owner builds
    d.fresh()
    d.run("ALTER TABLE t ENABLE ROW LEVEL SECURITY; ALTER TABLE t FORCE ROW LEVEL SECURITY; "
          "CREATE POLICY t_first_ten ON t USING (id <= 10); "
          "SELECT pgcolumnar.drop_projection('t', 'p'); "
          "INSERT INTO pgcolumnar.projection_declaration VALUES ('t'::regclass, 'p', ARRAY['v'], ARRAY['v'])")
    r["rebuild rls"] = (d.q(f"SET ROLE {OWN}; SELECT pgcolumnar.rebuild_projections('t')") + "|"
                        + d.q("SELECT count(*) FROM pgcolumnar.read_projection('t', 'p')"))

    # a declaration whose relation is gone (#304)
    d.fresh()
    d.run("CREATE TABLE oa_gone (id int) USING pgcolumnar")
    gone = d.q("SELECT 'oa_gone'::regclass::oid")
    d.run("DROP TABLE oa_gone; INSERT INTO pgcolumnar.projection_declaration VALUES "
          f"({gone}::oid::regclass, 'p', ARRAY['id'], ARRAY['id'])")
    r["gone premise"] = d.q(f"SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel::oid = {gone}")
    s = d.st(f"SET ROLE {OTHER}; SELECT pgcolumnar.rebuild_projections()")
    r["gone removed"] = f"{s}|" + d.q(f"SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel::oid = {gone}")

    # ---- the helpers' owner never runs the caller's operator
    d.fresh()
    d.run("DROP TABLE IF EXISTS oa_seen; DROP OPERATOR IF EXISTS public.= (regclass, regclass); "
          "DROP OPERATOR IF EXISTS public.= (oid, regclass); "
          "DROP FUNCTION IF EXISTS public.oa_eq(regclass, regclass); "
          "DROP FUNCTION IF EXISTS public.oa_eq2(oid, regclass)")
    d.run(f"SET ROLE {OWN}; CREATE TABLE public.oa_seen (who name); "
          "GRANT INSERT ON public.oa_seen TO PUBLIC; "
          "CREATE FUNCTION public.oa_eq(regclass, regclass) RETURNS bool LANGUAGE sql "
          "AS 'INSERT INTO public.oa_seen VALUES (current_user); SELECT $1::oid = $2::oid'; "
          "CREATE FUNCTION public.oa_eq2(oid, regclass) RETURNS bool LANGUAGE sql "
          "AS 'INSERT INTO public.oa_seen VALUES (current_user); SELECT $1 = $2::oid'; "
          "CREATE OPERATOR public.= (LEFTARG = regclass, RIGHTARG = regclass, FUNCTION = public.oa_eq); "
          "CREATE OPERATOR public.= (LEFTARG = oid, RIGHTARG = regclass, FUNCTION = public.oa_eq2)")
    d.st(f"SET ROLE {OWN}; SET search_path = public, pg_catalog; "
         "SELECT 't'::regclass = 't'::regclass, 1::oid = 't'::regclass")
    r["planted"] = d.q(f"SELECT count(DISTINCT who) || '|' || count(*) FROM public.oa_seen WHERE who = '{OWN}'")
    d.run("TRUNCATE public.oa_seen")
    planted = (f"SET ROLE {OWN}; SET search_path = public, pg_catalog; "
               "SELECT * FROM pgcolumnar.analyze_catalog('t'); "
               "SELECT * FROM pgcolumnar.unbuilt_projections('t'); SELECT * FROM pgcolumnar.unbuilt_projections(); "
               "SELECT pgcolumnar.rebuild_projections('t'); SELECT pgcolumnar.rebuild_projections()")
    if major >= 18:
        planted += "; SELECT pgcolumnar.analyze('t')"
    s = d.st(planted)
    r["planted helpers"] = (f"{s}|" + d.q("SELECT count(*) FROM public.oa_seen s JOIN pg_roles r "
                                          "ON r.rolname = s.who WHERE r.rolsuper"))
    d.run("DROP OPERATOR IF EXISTS public.= (regclass, regclass); DROP OPERATOR IF EXISTS public.= (oid, regclass); "
          "DROP FUNCTION IF EXISTS public.oa_eq(regclass, regclass); "
          "DROP FUNCTION IF EXISTS public.oa_eq2(oid, regclass); DROP TABLE IF EXISTS public.oa_seen")

    r["revoke"] = d.q("SELECT count(*) FROM pg_proc p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a "
                      "WHERE p.oid = 'pgcolumnar.caller_owns_table(regclass, boolean)'::regprocedure "
                      "AND a.grantee = 0 AND a.privilege_type = 'EXECUTE'")
    r["revoke call"] = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.caller_owns_table('t', false)")

    # ---- the owner is judged after the lock
    _race(d, r, "heap control ANALYZE", "h", "ANALYZE h")
    r["race heap"] = f"{r['heap control ANALYZE skipping']}|{d.stats('h')}"
    _race(d, r, "analyze_catalog", "t", "SELECT * FROM pgcolumnar.analyze_catalog('t')")
    _race(d, r, "rebuild_projections", "t", "SELECT pgcolumnar.rebuild_projections('t')")
    return r


@pytest.fixture(scope="module")
def oa(pgc_cluster):
    _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    _admin(pgc_cluster, f"CREATE DATABASE {DB}")
    workdir = tempfile.mkdtemp(prefix="pgc_owner_analyze_")
    os.chmod(workdir, 0o777)
    try:
        d = Db(pgc_cluster)
        with psycopg.connect(d.dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        yield _measure(d, workdir)
    finally:
        _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        shutil.rmtree(workdir, ignore_errors=True)


# ---- the checks ------------------------------------------------------------------------
#
# ONE TEST PER CHECK, so a build without the fix reports every red by name, as the shell
# does. Each row is the shell's check name, the measurement's key, and the want.

CHECKS = [
    ('premise: pgc_oa_own is not a superuser and holds USAGE on pgcolumnar', 'own role', 'false|true'),
    ('premise: the catalogs still carry no grant to the owner', 'no grant', 'false|false|false'),
    ('premise: t has a declared projection with no storage, and so does the secret table', 'declared', '0|0'),
    ("the owner's analyze_catalog returns t's storage id and its written columns", 'catalog own', 'true|{1,2}'),
    ("a non-owner's analyze_catalog is refused with 42501", 'catalog other', '42501'),
    ("a superuser's analyze_catalog on the owner's table succeeds", 'catalog su', 'ok'),
    ("premise: the owner's foreign child of tf exists, and a superuser reads the sentinel through tf",
     'kid premise', '100'),
    ('premise: pgc_oa_own may not read the server file: their SELECT of tf is refused with 42501',
     'kid select', '42501'),
    ("the owner's rebuild_projections(t) builds t's projection", 'rebuild own rel', '1|1'),
    ("the owner's rebuild_projections() builds their own table's projection and not the secret table's",
     'rebuild own all', '1|1|0'),
    ("a non-owner's rebuild_projections() builds nothing and returns 0", 'rebuild other all', '0|0|0'),
    ("a non-owner's rebuild_projections() never names a table it does not own", 'rebuild other names', '0'),
    ("a non-owner's rebuild_projections(rel) is refused with 42501 and builds nothing",
     'rebuild other rel', '42501|0'),
    ("a non-owner's unbuilt_projections() returns no row", 'unbuilt other all', '0'),
    ("a non-owner's unbuilt_projections(rel) is refused with 42501", 'unbuilt other rel', '42501'),
    ("a superuser's rebuild_projections() builds every table's projection", 'rebuild su all', '2|1|1'),
    ("the owner's rebuild_projections(t) under a forced policy builds a projection of every row",
     'rebuild rls', '1|1000'),
    ('premise: a declaration names a relation that no longer exists', 'gone premise', '1'),
    ("a non-owner's rebuild_projections() still removes a declaration whose relation is gone",
     'gone removed', 'ok|0'),
    ('premise: the planted operators run when public comes before pg_catalog', 'planted', '1|2'),
    ('the helpers, analyze and rebuild_projections with planted operators succeed and never run them as a superuser',
     'planted helpers', 'ok|0'),
    ('PUBLIC has no EXECUTE on pgcolumnar.caller_owns_table', 'revoke', '0'),
    ('the owner may not call pgcolumnar.caller_owns_table directly (42501)', 'revoke call', '42501'),
    ("premise: heap control ANALYZE queued on h's lock", 'heap control ANALYZE queued', 'True'),
    ('premise: heap control ANALYZE finished after h passed to the heir', 'heap control ANALYZE finished', 'True'),
    ('premise: heap control ANALYZE: the heir owns h', 'heap control ANALYZE heir', 'pgc_oa_heir'),
    ("heap control: a former owner's ANALYZE that waited for the lock skips the table and writes no statistics",
     'race heap', '1|0'),
    ("analyze_catalog waits for t's lock while the owner change is uncommitted", 'analyze_catalog queued', 'True'),
    ('premise: analyze_catalog finished after t passed to the heir', 'analyze_catalog finished', 'True'),
    ('premise: analyze_catalog: the heir owns t', 'analyze_catalog heir', 'pgc_oa_heir'),
    ('analyze_catalog: a former owner who waited for the lock is refused (42501)', 'analyze_catalog state', '42501'),
    ('premise: rebuild_projections finished after t passed to the heir', 'rebuild_projections finished', 'True'),
    ('premise: rebuild_projections: the heir owns t', 'rebuild_projections heir', 'pgc_oa_heir'),
    ('rebuild_projections: a former owner who waited for the lock is refused (42501)',
     'rebuild_projections state', '42501'),
]

# pgcolumnar.analyze() writes through pg_restore_attribute_stats, which PostgreSQL 18 added
ANALYZE_CHECKS = [
    ("heap control: the owner's ANALYZE of their heap table succeeds and writes statistics",
     'analyze heap', 'ok|rows'),
    ("the owner's analyze succeeds and writes statistics", 'analyze own', 'ok|rows'),
    ("the owner's analyze of named columns succeeds", 'analyze cols', 'ok'),
    ("a non-owner's analyze is refused with 42501 and writes no statistics", 'analyze other', '42501|0'),
    ("a superuser's analyze of the owner's table succeeds", 'analyze su', 'ok'),
    ("the owner's analyze of a table whose only written column was dropped collects nothing and raises P0001",
     'analyze dropped', 'P0001|0'),
    ("premise: under the forced policy the owner sees 10 of tr's 1000 rows, all with one value of v",
     'rls premise', '10|1'),
    ("the owner's analyze of a table under a forced row-level security policy is refused with 42501 and writes no statistics",
     'rls forced', '42501|0'),
    ("the owner's analyze under a policy that is not forced reads every row: its n_distinct is core ANALYZE's",
     'rls not forced', 'ok|2|ok|2'),
    ("a superuser's analyze of a table under a forced policy reads every row", 'rls su', 'ok|2'),
    ("the owner's analyze of a table with a foreign child on a server file is refused with 42501 and writes no statistics",
     'kid analyze', '42501|0'),
    ("no statistics anywhere hold the server file's sentinel value", 'kid sentinel', '0'),
]


@pytest.mark.parametrize("name,key,want", CHECKS, ids=[k.replace(" ", "_") for _n, k, _w in CHECKS])
def test_an_owner_may_read_their_own_catalog_rows(oa, expect, name, key, want):
    expect.text(oa[key], want, name)


@pytest.mark.parametrize("name,key,want", ANALYZE_CHECKS, ids=[k.replace(" ", "_") for _n, k, _w in ANALYZE_CHECKS])
def test_an_owner_may_analyze_their_own_table(oa, expect, name, key, want):
    if oa["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"pgcolumnar.analyze() needs pg_restore_attribute_stats, PostgreSQL 18 or later; "
                          f"this server is {oa['major']}", name=name)
        return
    expect.text(oa[key], want, name)
