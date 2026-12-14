"""A table's owner may set and reset its own pgcolumnar options (#2477). The pytest
twin of `test/owner_options.sh`, every check by the shell's name (#1341).

pgcolumnar.options carries no GRANT, and set_options / reset_options ran with the
caller's rights. So every route that writes a table's options refused a non-superuser
owner on their own table with 42501 "permission denied for table options": ALTER TABLE
... SET and RESET, CREATE TABLE ... WITH, pgcolumnar.set_options and reset_options, and
CREATE TABLE ... PARTITION OF a parent whose options a superuser had set. Only a
superuser could set options, on any table.

The owner is now allowed through every route, a non-owner is still refused with 42501,
and a superuser is still allowed. set_options and reset_options check ownership again
after they hold the table's lock (#2472's pattern), so an ALTER TABLE ... OWNER TO that
commits while the call waits refuses the former owner, as core's ALTER TABLE ... SET
does. Each group has a heap control: the same role doing the same thing to a heap table
through core.

The DDL routes are core statements. Core already decided who may run them, so they must
not also need USAGE on the pgcolumnar schema, which PUBLIC lacks by design. A role that
owns a table but has no USAGE on the schema is allowed through them too. The two
functions still need it, like every pgcolumnar function.

ON A PRIVATE DATABASE, built by a module fixture, each measurement on a connection of
its own. A refusal reads as its SQLSTATE, a success as "ok". The roles are
cluster-global and this module's own, so they are created idempotently and never
dropped.
"""
import threading
import time

import psycopg
import pytest

DB = "pgc_owner_options"
OWN = "pgc_oo_own"  # owns the tables, holds USAGE on pgcolumnar
PLAIN = "pgc_oo_plain"  # owns a table, has no USAGE on pgcolumnar
OTHER = "pgc_oo_other"  # owns nothing, holds USAGE on pgcolumnar
HEIR = "pgc_oo_heir"  # receives the table in the ownership race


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

    def opt(self, rel, cols):
        expr = " || '|' || ".join(f"coalesce(o.{c}::text, 'null')" for c in cols)
        return self.q(f"SELECT coalesce((SELECT {expr} FROM pgcolumnar.options o "
                      f"WHERE o.regclass = '{rel}'::regclass), 'no row')")

    def fillfactor(self, rel):
        return self.q("SELECT coalesce((SELECT split_part(r, '=', 2) FROM pg_class c, unnest(c.reloptions) r "
                      f"WHERE c.oid = '{rel}'::regclass AND r LIKE 'fillfactor=%'), 'null')")

    def fresh(self, owner):
        """t (columnar) and h (heap), both owned by owner, no options."""
        self.run("DROP TABLE IF EXISTS t, h")
        self.run("CREATE TABLE t (id int, ts timestamptz) USING pgcolumnar; "
                 "CREATE TABLE h (id int, ts timestamptz) USING heap; "
                 f"ALTER TABLE t OWNER TO {owner}; ALTER TABLE h OWNER TO {owner}")


def _admin(cluster, sql):
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute(sql)


def _race(d, r, name, rel, call):
    """The call as OWN, raced against ALTER TABLE rel OWNER TO the heir.

    A holder keeps the ALTER uncommitted until the call is seen waiting for rel's lock,
    then commits. Records the three premises and the call's SQLSTATE under name.
    """
    d.fresh(OWN)
    d.run("SELECT pgcolumnar.set_options('t', compression => 'zstd')")
    relid = d.q(f"SELECT '{rel}'::regclass::oid")
    holder = caller = None
    caught = []
    queued = False
    finished = False
    try:
        holder = psycopg.connect(d.dsn, autocommit=True)
        holder.execute("BEGIN")
        holder.execute(f"ALTER TABLE {rel} OWNER TO {HEIR}")
        caller = psycopg.connect(d.dsn, autocommit=True)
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


def _measure(d):
    r = {"major": int(d.q("SELECT current_setting('server_version_num')") or 0) // 10000}
    for role in (OWN, PLAIN, OTHER, HEIR):
        d.run(f"DO $$ BEGIN CREATE ROLE {role} NOSUPERUSER; "
              "EXCEPTION WHEN duplicate_object THEN NULL; END $$")
    d.run(f"GRANT USAGE, CREATE ON SCHEMA public TO {OWN}, {PLAIN}, {OTHER}, {HEIR}")
    d.run(f"GRANT USAGE ON SCHEMA pgcolumnar TO {OWN}, {OTHER}")

    r["own role"] = d.q(f"SELECT rolsuper::text || '|' || has_schema_privilege('{OWN}', 'pgcolumnar', 'USAGE')::text "
                        f"FROM pg_roles WHERE rolname = '{OWN}'")
    r["plain usage"] = d.q(f"SELECT has_schema_privilege('{PLAIN}', 'pgcolumnar', 'USAGE')::text")
    r["no grant"] = d.q(f"SELECT has_table_privilege('{OWN}', 'pgcolumnar.options', 'INSERT')::text || '|' || "
                        f"has_table_privilege('{OWN}', 'pgcolumnar.options', 'SELECT')::text")

    # ---- the owner, through every route
    d.fresh(OWN)
    r["own heap"] = f"{d.st(f'SET ROLE {OWN}; ALTER TABLE h SET (fillfactor = 50)')}|{d.fillfactor('h')}"
    s = d.st(f"SET ROLE {OWN}; ALTER TABLE t SET (compression = 'zstd')")
    r["own set"] = f"{s}|{d.opt('t', ['compression'])}"
    r["own reset"] = f"{d.st(f'SET ROLE {OWN}; ALTER TABLE t RESET (compression)')}|{d.opt('t', ['compression'])}"
    s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.set_options('t', compression => 'lz4')")
    r["own set_options"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.set_options('t', ttl_column => 'ts', ttl_interval => '1 day')")
    r["own ttl"] = f"{s}|{d.opt('t', ['ttl_column', 'ttl_interval'])}"
    s = d.st(f"SET ROLE {OWN}; SELECT pgcolumnar.reset_options('t', compression => true)")
    r["own reset_options"] = f"{s}|{d.opt('t', ['compression'])}"
    d.run("DROP TABLE IF EXISTS t2")
    s = d.st(f"SET ROLE {OWN}; CREATE TABLE t2 (id int) USING pgcolumnar WITH (stripe_row_limit = 2000)")
    r["own with"] = f"{s}|{d.opt('t2', ['stripe_row_limit'])}"
    s = d.st(f"SET ROLE {OWN}; DROP TABLE t2")
    r["own drop"] = (f"{s}|" + d.q("SELECT count(*) FROM pgcolumnar.options o JOIN pg_class c ON c.oid = o.regclass "
                                   "WHERE c.relname = 't2'"))
    if r["major"] >= 17:
        d.run("DROP TABLE IF EXISTS pp")
        d.run(f"CREATE TABLE pp (id int) PARTITION BY RANGE (id) USING pgcolumnar; ALTER TABLE pp OWNER TO {OWN}; "
              "SELECT pgcolumnar.set_options('pp', compression => 'none')")
        r["pp premise"] = d.opt("pp", ["compression"])
        s = d.st(f"SET ROLE {OWN}; CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (0) TO (100)")
        r["pp child"] = f"{s}|{d.opt('pp1', ['compression'])}"
        # ATTACH copies to the table core attached, and only to it (#2477 review)
        d.run(f"DROP SCHEMA IF EXISTS att CASCADE; DROP TABLE IF EXISTS public.ac, public.hc; "
              f"CREATE SCHEMA att AUTHORIZATION {OWN}; "
              "CREATE TABLE public.ac (id int) USING pgcolumnar; INSERT INTO public.ac SELECT generate_series(1, 10); "
              "CREATE TABLE public.hc (id int) USING heap; INSERT INTO public.hc SELECT generate_series(1, 10); "
              f"ALTER TABLE public.ac OWNER TO {HEIR}; ALTER TABLE public.hc OWNER TO {HEIR}; "
              "CREATE FUNCTION att.k(int) RETURNS int LANGUAGE plpgsql IMMUTABLE "
              "AS $$ BEGIN PERFORM set_config('search_path', 'public, att', false); RETURN $1; END $$; "
              f"ALTER FUNCTION att.k(int) OWNER TO {OWN}; "
              "CREATE TABLE att.ap (id int) PARTITION BY RANGE (att.k(id)) USING pgcolumnar; "
              "CREATE TABLE att.ac (id int) USING pgcolumnar; INSERT INTO att.ac VALUES (1); "
              "CREATE TABLE att.hp (id int) PARTITION BY RANGE (att.k(id)) USING heap; "
              "CREATE TABLE att.hc (id int) USING heap; INSERT INTO att.hc VALUES (1); "
              f"ALTER TABLE att.ap OWNER TO {OWN}; ALTER TABLE att.ac OWNER TO {OWN}; "
              f"ALTER TABLE att.hp OWNER TO {OWN}; ALTER TABLE att.hc OWNER TO {OWN}; "
              "SELECT pgcolumnar.set_options('att.ap', compression => 'zstd')")
        r["attach premise"] = d.q("SET search_path = att, public; SELECT att.k(1); "
                                  "SELECT current_setting('search_path')")
        s = d.st(f"SET ROLE {OWN}; SET search_path = att, public; "
                 "ALTER TABLE hp ATTACH PARTITION hc FOR VALUES FROM (0) TO (100000)")
        r["attach heap"] = f"{s}|" + d.q("SELECT inhparent::regclass FROM pg_inherits WHERE inhrelid = 'att.hc'::regclass")
        s = d.st(f"SET ROLE {OWN}; SET search_path = att, public; "
                 "ALTER TABLE ap ATTACH PARTITION ac FOR VALUES FROM (0) TO (100000)")
        r["attach child"] = f"{s}|{d.opt('att.ac', ['compression'])}"
        r["attach victim"] = d.opt("public.ac", ["compression"])
        d.run("DROP SCHEMA att CASCADE; DROP TABLE public.ac, public.hc")

    # ---- an owner without USAGE on pgcolumnar, through the DDL routes
    d.fresh(PLAIN)
    r["plain heap"] = f"{d.st(f'SET ROLE {PLAIN}; ALTER TABLE h SET (fillfactor = 60)')}|{d.fillfactor('h')}"
    s = d.st(f"SET ROLE {PLAIN}; ALTER TABLE t SET (compression = 'zstd')")
    r["plain set"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st(f"SET ROLE {PLAIN}; ALTER TABLE t RESET (compression)")
    r["plain reset"] = f"{s}|{d.opt('t', ['compression'])}"
    d.run("DROP TABLE IF EXISTS t3")
    s = d.st(f"SET ROLE {PLAIN}; CREATE TABLE t3 (id int) USING pgcolumnar WITH (stripe_row_limit = 3000)")
    r["plain with"] = f"{s}|{d.opt('t3', ['stripe_row_limit'])}"
    d.run("DROP TABLE IF EXISTS t3")
    d.run("SELECT pgcolumnar.set_options('t', compression => 'zstd')")
    s = d.st(f"SET ROLE {PLAIN}; SELECT pgcolumnar.set_options('t', compression => 'lz4')")
    r["plain set_options"] = f"{s}|{d.opt('t', ['compression'])}"

    # ---- a non-owner is refused, and a superuser is allowed
    d.fresh(OWN)
    d.run("SELECT pgcolumnar.set_options('t', compression => 'zstd')")
    r["other heap"] = f"{d.st(f'SET ROLE {OTHER}; ALTER TABLE h SET (fillfactor = 70)')}|{d.fillfactor('h')}"
    s = d.st(f"SET ROLE {OTHER}; ALTER TABLE t SET (compression = 'none')")
    r["other set"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st(f"SET ROLE {OTHER}; SELECT pgcolumnar.set_options('t', compression => 'none')")
    r["other set_options"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st(f"SET ROLE {OTHER}; SELECT pgcolumnar.reset_options('t', compression => true)")
    r["other reset_options"] = f"{s}|{d.opt('t', ['compression'])}"
    r["other heap set_options"] = d.st(f"SET ROLE {OTHER}; SELECT pgcolumnar.set_options('h', compression => 'none')")
    s = d.st("SELECT pgcolumnar.set_options('t', compression => 'lz4')")
    r["su set_options"] = f"{s}|{d.opt('t', ['compression'])}"
    s = d.st("SELECT pgcolumnar.reset_options('t', compression => true)")
    r["su reset_options"] = f"{s}|{d.opt('t', ['compression'])}"

    # an owner's SECURITY DEFINER function, called by another role
    d.run("CREATE OR REPLACE FUNCTION oo_set_t() RETURNS void LANGUAGE plpgsql SECURITY DEFINER "
          "SET search_path = public, pg_catalog "
          "AS $$ BEGIN ALTER TABLE public.t SET (compression = 'none'); END $$; "
          "CREATE OR REPLACE FUNCTION oo_set_h() RETURNS void LANGUAGE plpgsql SECURITY DEFINER "
          "SET search_path = public, pg_catalog "
          "AS $$ BEGIN ALTER TABLE public.h SET (fillfactor = 90); END $$; "
          f"ALTER FUNCTION oo_set_t() OWNER TO {OWN}; ALTER FUNCTION oo_set_h() OWNER TO {OWN}")
    r["definer heap"] = f"{d.st(f'SET ROLE {OTHER}; SELECT oo_set_h()')}|{d.fillfactor('h')}"
    r["definer set"] = f"{d.st(f'SET ROLE {OTHER}; SELECT oo_set_t()')}|{d.opt('t', ['compression'])}"
    # #2477 review B1: the authorized relation must not outlive a failed write.
    d.run("CREATE OR REPLACE FUNCTION oo_bogus_t() RETURNS text LANGUAGE plpgsql SECURITY DEFINER "
          "SET search_path = public, pg_catalog "
          "AS $$ BEGIN ALTER TABLE public.t SET (compression = 'bogus'); RETURN 'no error'; "
          "EXCEPTION WHEN others THEN RETURN SQLSTATE; END $$; "
          "CREATE OR REPLACE FUNCTION oo_bogus_h() RETURNS text LANGUAGE plpgsql SECURITY DEFINER "
          "SET search_path = public, pg_catalog "
          "AS $$ BEGIN ALTER TABLE public.h SET (fillfactor = 5); RETURN 'no error'; "
          "EXCEPTION WHEN others THEN RETURN SQLSTATE; END $$; "
          f"ALTER FUNCTION oo_bogus_t() OWNER TO {OWN}; ALTER FUNCTION oo_bogus_h() OWNER TO {OWN}; "
          "SELECT pgcolumnar.set_options('t', compression => 'zstd')")
    r["bogus caught"] = d.q("SELECT oo_bogus_t()")
    bogus_heap = f"SET ROLE {OTHER}; SELECT oo_bogus_h(); ALTER TABLE h SET (fillfactor = 50)"
    r["bogus heap"] = f"{d.st(bogus_heap)}|{d.fillfactor('h')}"
    bogus_set = (f"SET ROLE {OTHER}; SELECT oo_bogus_t(); "
                 "SELECT pgcolumnar.set_options('t', compression => 'lz4')")
    r["bogus set"] = f"{d.st(bogus_set)}|{d.opt('t', ['compression'])}"
    # the authorized relation is the relation core checked, and no other (#2477 review)
    d.run("DROP TABLE IF EXISTS t3, tv, oo_trig_target; "
          f"CREATE TABLE t3 (id int) USING pgcolumnar; ALTER TABLE t3 OWNER TO {OWN}; "
          f"CREATE TABLE tv (id int) USING pgcolumnar; ALTER TABLE tv OWNER TO {HEIR}; "
          "CREATE TABLE oo_trig_target (rel regclass); "
          "CREATE OR REPLACE FUNCTION oo_trig() RETURNS trigger LANGUAGE plpgsql "
          "SET search_path = pg_catalog, pg_temp "
          "AS $$ DECLARE r regclass; BEGIN "
          "SELECT rel INTO r FROM public.oo_trig_target; "
          "IF r IS NOT NULL AND NEW.regclass <> r THEN "
          "PERFORM pgcolumnar.set_options(r, compression => 'lz4'); "
          "END IF; RETURN NEW; END $$; "
          "CREATE TRIGGER oo_trig BEFORE INSERT OR UPDATE ON pgcolumnar.options "
          "FOR EACH ROW EXECUTE FUNCTION oo_trig()")
    d.run("INSERT INTO oo_trig_target VALUES ('t3')")
    s = d.st(f"SET ROLE {OWN}; ALTER TABLE t SET (compression = 'none')")
    r["trig own"] = f"{s}|{d.opt('t3', ['compression'])}"
    d.run("TRUNCATE oo_trig_target; INSERT INTO oo_trig_target VALUES ('tv')")
    s = d.st(f"SET ROLE {OWN}; ALTER TABLE t SET (compression = 'lz4')")
    r["trig other"] = f"{s}|{d.opt('tv', ['compression'])}"
    d.run("DROP TRIGGER oo_trig ON pgcolumnar.options; DROP FUNCTION oo_trig(); DROP TABLE oo_trig_target, t3, tv")
    r["revoke"] = d.q("SELECT count(*) FROM pg_proc p, aclexplode(coalesce(p.proacl, acldefault('f', p.proowner))) a "
                      "WHERE p.oid = 'pgcolumnar.require_options_owner(regclass)'::regprocedure "
                      "AND a.grantee = 0 AND a.privilege_type = 'EXECUTE'")

    # ---- a role that owns nothing does not queue for the lock (#568)
    d.fresh(OWN)
    with psycopg.connect(d.dsn, autocommit=True) as locker:
        locker.execute("BEGIN")
        locker.execute("LOCK TABLE t, h IN ACCESS EXCLUSIVE MODE")
        pid = locker.execute("SELECT pg_backend_pid()").fetchone()[0]
        r["locked"] = d.q(f"SELECT count(*) FROM pg_locks WHERE pid = {pid} AND granted "
                          "AND mode = 'AccessExclusiveLock' AND relation IN ('t'::regclass, 'h'::regclass)")
        r["queue heap"] = d.st(f"SET ROLE {OTHER}; SET lock_timeout = '3s'; ALTER TABLE h SET (fillfactor = 70)")
        r["queue set_options"] = d.st(f"SET ROLE {OTHER}; SET lock_timeout = '3s'; "
                                      "SELECT pgcolumnar.set_options('t', compression => 'none')")
        r["queue reset_options"] = d.st(f"SET ROLE {OTHER}; SET lock_timeout = '3s'; "
                                        "SELECT pgcolumnar.reset_options('t', compression => true)")
        locker.execute("COMMIT")

    # ---- the catalog's owner never runs the caller's operator
    d.fresh(OWN)
    d.run("DROP TABLE IF EXISTS oo_seen; DROP OPERATOR IF EXISTS public.= (regclass, regclass); "
          "DROP FUNCTION IF EXISTS public.oo_eq(regclass, regclass)")
    d.run(f"SET ROLE {OWN}; CREATE TABLE public.oo_seen (who name); "
          "CREATE FUNCTION public.oo_eq(regclass, regclass) RETURNS bool LANGUAGE sql "
          "AS 'INSERT INTO public.oo_seen VALUES (current_user); SELECT $1::oid = $2::oid'; "
          "CREATE OPERATOR public.= (LEFTARG = regclass, RIGHTARG = regclass, FUNCTION = public.oo_eq)")
    d.st(f"SET ROLE {OWN}; SET search_path = public, pg_catalog; SELECT 't'::regclass = 't'::regclass")
    r["planted"] = d.q(f"SELECT (count(*) > 0)::text FROM public.oo_seen WHERE who = '{OWN}'")
    d.run("TRUNCATE public.oo_seen")
    s = d.st(f"SET ROLE {OWN}; SET search_path = public, pg_catalog; "
             "ALTER TABLE t SET (compression = 'zstd'); ALTER TABLE t RESET (compression)")
    r["planted reset"] = (f"{s}|" + d.q("SELECT count(*) FROM public.oo_seen s JOIN pg_roles r "
                                        "ON r.rolname = s.who WHERE r.rolsuper"))
    d.run("DROP OPERATOR IF EXISTS public.= (regclass, regclass); "
          "DROP FUNCTION IF EXISTS public.oo_eq(regclass, regclass); DROP TABLE IF EXISTS public.oo_seen")

    # ---- the owner is judged after the lock
    _race(d, r, "heap control ALTER TABLE SET", "h", "ALTER TABLE h SET (fillfactor = 80)")
    r["race heap"] = f"{r['heap control ALTER TABLE SET state']}|{d.fillfactor('h')}"
    _race(d, r, "set_options", "t", "SELECT pgcolumnar.set_options('t', compression => 'none')")
    r["race set_options"] = f"{r['set_options state']}|{d.opt('t', ['compression'])}"
    _race(d, r, "reset_options", "t", "SELECT pgcolumnar.reset_options('t', compression => true)")
    r["race reset_options"] = f"{r['reset_options state']}|{d.opt('t', ['compression'])}"
    return r


@pytest.fixture(scope="module")
def oo(pgc_cluster):
    _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
    _admin(pgc_cluster, f"CREATE DATABASE {DB}")
    try:
        d = Db(pgc_cluster)
        with psycopg.connect(d.dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        yield _measure(d)
    finally:
        _admin(pgc_cluster, f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the checks ------------------------------------------------------------------------
#
# ONE TEST PER CHECK, so a build without the fix reports every red by name, as the shell
# does. Each row is the shell's check name, the measurement's key, and the want.

CHECKS = [
    ('premise: pgc_oo_own is not a superuser and holds USAGE on pgcolumnar', 'own role', 'false|true'),
    ('premise: pgc_oo_plain has no USAGE on pgcolumnar', 'plain usage', 'false'),
    ('premise: pgcolumnar.options still carries no grant to PUBLIC or the owner', 'no grant', 'false|false'),
    ("heap control: the owner's ALTER TABLE ... SET (fillfactor) on a heap table succeeds", 'own heap', 'ok|50'),
    ("the owner's ALTER TABLE ... SET (compression) succeeds and records the option", 'own set', 'ok|zstd'),
    ("the owner's ALTER TABLE ... RESET (compression) succeeds and clears the option", 'own reset', 'ok|null'),
    ("the owner's set_options succeeds and records the option", 'own set_options', 'ok|lz4'),
    ("the owner's set_options of the retention options succeeds", 'own ttl', 'ok|ts|1 day'),
    ("the owner's reset_options succeeds and clears the option", 'own reset_options', 'ok|null'),
    ("the owner's CREATE TABLE ... USING pgcolumnar WITH (...) succeeds and records the option",
     'own with', 'ok|2000'),
    ("the owner's DROP TABLE of a table with options succeeds and clears its row", 'own drop', 'ok|0'),
    ('heap control: an owner without USAGE on pgcolumnar sets fillfactor on their heap table',
     'plain heap', 'ok|60'),
    ('an owner without USAGE on pgcolumnar: ALTER TABLE ... SET (compression) succeeds', 'plain set', 'ok|zstd'),
    ('an owner without USAGE on pgcolumnar: ALTER TABLE ... RESET (compression) succeeds', 'plain reset', 'ok|null'),
    ('an owner without USAGE on pgcolumnar: CREATE TABLE ... WITH (...) succeeds', 'plain with', 'ok|3000'),
    ('an owner without USAGE on pgcolumnar still cannot call set_options (42501)',
     'plain set_options', '42501|zstd'),
    ("heap control: a non-owner's ALTER TABLE ... SET (fillfactor) is refused with 42501",
     'other heap', '42501|null'),
    ("a non-owner's ALTER TABLE ... SET (compression) is refused with 42501 and changes nothing",
     'other set', '42501|zstd'),
    ("a non-owner's set_options is refused with 42501 and changes nothing", 'other set_options', '42501|zstd'),
    ("a non-owner's reset_options is refused with 42501 and changes nothing", 'other reset_options', '42501|zstd'),
    ("a non-owner's set_options on a heap table is refused with 42501", 'other heap set_options', '42501'),
    ("a superuser's set_options on the owner's table succeeds", 'su set_options', 'ok|lz4'),
    ("a superuser's reset_options on the owner's table succeeds", 'su reset_options', 'ok|null'),
    ("heap control: another role calling the owner's SECURITY DEFINER function that sets fillfactor succeeds",
     'definer heap', 'ok|90'),
    ("another role calling the owner's SECURITY DEFINER function that runs ALTER TABLE ... SET succeeds",
     'definer set', 'ok|none'),
    ("premise: the owner's function catches the error its ALTER TABLE ... SET (compression = 'bogus') raises",
     'bogus caught', '22023'),
    ("heap control: after the owner's function catches a refused ALTER TABLE ... SET, another role's ALTER TABLE ... SET in the same transaction is refused (42501)",
     'bogus heap', '42501|90'),
    ("after the owner's function catches an error inside its option write, another role's set_options in the same transaction is refused (42501) and changes nothing",
     'bogus set', '42501|zstd'),
    ("a superuser's trigger on pgcolumnar.options may set the owner's other table during the owner's write",
     'trig own', 'ok|lz4'),
    ("a superuser's trigger on pgcolumnar.options cannot set another role's table during the owner's write (42501)",
     'trig other', '42501|no row'),
    ('PUBLIC has no EXECUTE on pgcolumnar.require_options_owner', 'revoke', '0'),
    ('premise: a holder keeps t and h locked', 'locked', '2'),
    ("heap control: a non-owner's ALTER TABLE ... SET on a locked heap table is refused at once (42501)",
     'queue heap', '42501'),
    ("a non-owner's set_options on a locked table is refused at once (42501), not queued",
     'queue set_options', '42501'),
    ("a non-owner's reset_options on a locked table is refused at once (42501), not queued",
     'queue reset_options', '42501'),
    ('premise: the planted operator runs when public comes before pg_catalog', 'planted', 'true'),
    ('ALTER TABLE ... SET and RESET with a planted operator succeed and never run it as a superuser',
     'planted reset', 'ok|0'),
    ("premise: heap control ALTER TABLE SET passed any pre-lock check and queued on h's lock",
     'heap control ALTER TABLE SET queued', 'True'),
    ('premise: heap control ALTER TABLE SET finished after h passed to the heir',
     'heap control ALTER TABLE SET finished', 'True'),
    ('premise: heap control ALTER TABLE SET: the heir owns h', 'heap control ALTER TABLE SET heir', 'pgc_oo_heir'),
    ("set_options waits for t's lock while the owner change is uncommitted", 'set_options queued', 'True'),
    ('premise: set_options finished after t passed to the heir', 'set_options finished', 'True'),
    ('premise: set_options: the heir owns t', 'set_options heir', 'pgc_oo_heir'),
    ("reset_options waits for t's lock while the owner change is uncommitted", 'reset_options queued', 'True'),
    ('premise: reset_options finished after t passed to the heir', 'reset_options finished', 'True'),
    ('premise: reset_options: the heir owns t', 'reset_options heir', 'pgc_oo_heir'),
    ("heap control: a former owner's ALTER TABLE ... SET that waited for the lock is refused (42501)",
     'race heap', '42501|null'),
    ('set_options: a former owner who waited for the lock is refused (42501) and changes nothing',
     'race set_options', '42501|zstd'),
    ('reset_options: a former owner who waited for the lock is refused (42501) and changes nothing',
     'race reset_options', '42501|zstd'),
]

PARENT_CHECKS = [
    ("premise: a superuser gave the owner's partitioned parent options", "pp premise", "none"),
    ("the owner's CREATE TABLE ... PARTITION OF their own parent succeeds and copies its options", "pp child",
     "ok|none"),
]


ATTACH_CHECKS = [
    ("premise: the partition key function changes search_path when it runs", "attach premise", "public, att"),
    ("heap control: core's ATTACH, with the partition key changing search_path, attaches the table it checked",
     "attach heap", "ok|att.hp"),
    ("ATTACH PARTITION copies the parent's options to the table core attached", "attach child", "ok|zstd"),
    ("ATTACH PARTITION never copies them to another role's table that the changed search_path finds by the same name",
     "attach victim", "no row"),
]


@pytest.mark.parametrize("name,key,want", CHECKS, ids=[k.replace(" ", "_") for _n, k, _w in CHECKS])
def test_an_owner_may_set_their_own_options(oo, expect, name, key, want):
    expect.text(oo[key], want, name)


@pytest.mark.parametrize("name,key,want", PARENT_CHECKS, ids=[k.replace(" ", "_") for _n, k, _w in PARENT_CHECKS])
def test_a_partition_of_the_owners_parent(oo, expect, name, key, want):
    if oo["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"a partitioned table cannot carry an access method before PostgreSQL 17; "
                          f"this server is {oo['major']}", name=name)
        return
    expect.text(oo[key], want, name)


@pytest.mark.parametrize("name,key,want", ATTACH_CHECKS, ids=[k.replace(" ", "_") for _n, k, _w in ATTACH_CHECKS])
def test_attach_partition_copies_only_to_the_attached_table(oo, expect, name, key, want):
    if oo["major"] < 17:
        expect.cannot_run("UNSUPPORTED_MAJOR",
                          f"a partitioned table cannot carry an access method before PostgreSQL 17; "
                          f"this server is {oo['major']}", name=name)
        return
    expect.text(oo[key], want, name)
