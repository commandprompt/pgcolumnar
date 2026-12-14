"""Table privileges and row-level security are judged after the table lock (#2476).

The pytest twin of `test/acl_recheck_after_lock.sh`, with the same check names.

Several SQL-callable functions checked SELECT or INSERT on the relation, and
whether row-level security applies to the caller, BEFORE they took the relation
lock, and never again after it. Taking a lock can wait, and the wait ends with
the invalidations that committed during it. A REVOKE, or ENABLE ROW LEVEL
SECURITY plus a policy, that committed while the call waited was never seen:
the call read or wrote the table as if it had not happened. Core rechecks at
execution, so the same race against SELECT, COPY or INSERT on a heap is
refused. This is the privilege version of #2472.

The entry points: column_extent, get_storage_id, read_projection,
reconstruct_via_projection, export_parquet, export_arrow,
parallel_export_parquet and the report functions stats, sort_status,
rollup_source_groups and rollup_source_retired (they call
require_caller_select, which took no lock, and then wait in get_storage_id) all
checked SELECT; import_parquet and import_arrow checked INSERT. All but
get_storage_id and the report functions also refuse a caller under row-level
security.

The race is made with locks, never with sleeps for ordering, as in #2472: a
superuser holds the change uncommitted (REVOKE plus LOCK TABLE ... ACCESS
EXCLUSIVE, or ALTER TABLE ... ENABLE ROW LEVEL SECURITY and CREATE POLICY, which
take ACCESS EXCLUSIVE themselves) until the reader's call is seen waiting for
the table's lock in pg_locks, and only then commits. The call must refuse,
42501 after a REVOKE and 0A000 after a policy, with no file written and no row
inserted. Three controls per entry point: a reader holding the privilege is
served, and with no race a REVOKE or a policy committed first is refused. The
core controls race SELECT, COPY TO, INSERT and COPY FROM on a heap the same way.

export_parquet checked USAGE on its server before the lock as well: a REVOKE
USAGE ON SERVER that committed during the wait is raced the same way.

The reader is a real login, not SET ROLE: a failed SET ROLE would leave the
session as the superuser, and a refusal would then pass for the wrong reason.
"""

import os
import threading
import time

import psycopg
import pytest

READER = "pgc_r2476"
ROWS = 1000

SELECT_FNS = [
    "column_extent", "get_storage_id", "read_projection", "reconstruct_via_projection",
    "export_parquet", "export_arrow", "parallel_export_parquet",
    "stats", "sort_status", "rollup_source_groups", "rollup_source_retired",
]
INSERT_FNS = ["import_parquet", "import_arrow"]
ALL_FNS = SELECT_FNS + INSERT_FNS
RLS_FNS = [
    "column_extent", "read_projection", "reconstruct_via_projection",
    "export_parquet", "export_arrow", "parallel_export_parquet",
    "import_parquet", "import_arrow",
]
EXPORTS = {"export_parquet", "export_arrow", "parallel_export_parquet"}
IMPORTS = set(INSERT_FNS)


def _privilege(fn):
    return "INSERT" if fn in IMPORTS else "SELECT"


def _target(d, fn, arm):
    """The path an export writes."""
    ext = {"export_parquet": "parquet", "export_arrow": "arrow",
           "parallel_export_parquet": "d"}[fn]
    return os.path.join(str(d), f"{fn}.{arm}.{ext}")


def _call(d, fn, arm):
    """The reader's statement."""
    p = _target(d, fn, arm) if fn in EXPORTS else None
    return {
        "column_extent": "SELECT minimum || '..' || maximum FROM pgcolumnar.column_extent('t', 'secret')",
        "get_storage_id": "SELECT pgcolumnar.get_storage_id('t') > 0",
        "read_projection": "SELECT count(*) FROM pgcolumnar.read_projection('t', 'p1')",
        "reconstruct_via_projection":
            "SELECT count(*) FROM pgcolumnar.reconstruct_via_projection('t', 'p1')",
        "export_parquet": f"SELECT pgcolumnar.export_parquet('t', '{p}')",
        "export_arrow": f"SELECT pgcolumnar.export_arrow('t', '{p}')",
        "parallel_export_parquet": f"SELECT pgcolumnar.parallel_export_parquet('t', '{p}', 2)",
        "stats": "SELECT sum(rowcount) FROM pgcolumnar.stats('t')",
        "sort_status": "SELECT total_groups FROM pgcolumnar.sort_status('t')",
        "rollup_source_groups": "SELECT sum(row_count) FROM pgcolumnar.rollup_source_groups('t')",
        "rollup_source_retired": "SELECT count(*) FROM pgcolumnar.rollup_source_retired('t')",
        "import_parquet": f"SELECT pgcolumnar.import_parquet('t', '{os.path.join(str(d), 'five.parquet')}')",
        "import_arrow": f"SELECT pgcolumnar.import_arrow('t', '{os.path.join(str(d), 'five.arrow')}')",
    }[fn]


def _files_at(path):
    """How many regular files `path` is or holds, 0 if absent."""
    if os.path.isfile(path):
        return 1
    n = 0
    for _root, _dirs, files in os.walk(path):
        n += len(files)
    return n


def _one(conn, sql):
    return conn.execute(sql).fetchone()[0]


def _roles(conn):
    """The reader: a login with every layer but the table grant (cluster-global, so
    created idempotently and never dropped; no other test grants it anything)."""
    if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (READER,)).fetchone() is None:
        conn.execute(f"CREATE ROLE {READER} NOSUPERUSER LOGIN")
    schema = _one(conn, "SELECT current_schema()")
    conn.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO {READER}')
    conn.execute(f"GRANT USAGE ON SCHEMA pgcolumnar TO {READER}")
    conn.execute(f"GRANT pg_read_server_files, pg_write_server_files TO {READER}")
    conn.execute("GRANT EXECUTE ON FUNCTION pgcolumnar.read_projection(regclass, text),"
                 f" pgcolumnar.reconstruct_via_projection(regclass, text) TO {READER}")
    return schema


def _files(conn, d):
    """The five rows (g, -g) the imports read, so a row that lands is told apart by
    its sign. five.csv is core COPY FROM's."""
    conn.execute("CREATE TABLE src5 (id int, secret int) USING pgcolumnar")
    conn.execute("INSERT INTO src5 SELECT g, -g FROM generate_series(1, 5) g")
    conn.execute(f"SELECT pgcolumnar.export_parquet('src5', '{os.path.join(str(d), 'five.parquet')}')")
    conn.execute(f"SELECT pgcolumnar.export_arrow('src5', '{os.path.join(str(d), 'five.arrow')}')")
    conn.execute("COPY (SELECT g, -g FROM generate_series(1, 5) g)"
                 f" TO '{os.path.join(str(d), 'five.csv')}' WITH (FORMAT csv)")


def _fixture(conn, table, am):
    """1000 rows (g, g*10), projection p1 on a columnar table, the reader granted."""
    conn.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
    conn.execute(f"CREATE TABLE {table} (id int, secret int) USING {am}")
    conn.execute(f"INSERT INTO {table} SELECT g, g * 10 FROM generate_series(1, {ROWS}) g")
    if am == "pgcolumnar":
        conn.execute(f"SELECT pgcolumnar.add_projection('{table}', 'p1', ARRAY['secret'])")
    conn.execute(f"GRANT SELECT, INSERT ON {table} TO {READER}")


def _fixture_for(conn, fn):
    """t as fn's arms need it. rollup_source_retired reports only retired groups,
    and with none it never reaches get_storage_id: its t has a ts column and an
    expired first group."""
    if fn != "rollup_source_retired":
        _fixture(conn, "t", "pgcolumnar")
        return
    conn.execute("DROP TABLE IF EXISTS t CASCADE")
    conn.execute("CREATE TABLE t (id int, secret int, ts timestamptz) USING pgcolumnar")
    conn.execute("INSERT INTO t SELECT g, g * 10, now() - interval '10 days'"
                 f" FROM generate_series(1, {ROWS}) g")
    conn.execute("INSERT INTO t SELECT g, g * 10, now()"
                 f" FROM generate_series({ROWS} + 1, 2 * {ROWS}) g")
    conn.execute("SELECT pgcolumnar.set_options('t', ttl_column => 'ts', ttl_interval => '1 day')")
    conn.execute("SELECT pgcolumnar.expire('t')")
    conn.execute(f"GRANT SELECT, INSERT ON t TO {READER}")


def _policy(table):
    """The reader may see and write only id = 1."""
    return [f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY",
            f"CREATE POLICY only1 ON {table} TO {READER} USING (id = 1) WITH CHECK (id = 1)"]


def _reader(cluster, schema):
    conn = psycopg.connect(cluster.dsn(), user=READER, autocommit=True)
    conn.execute(f'SET search_path TO "{schema}", public')
    return conn


def _as_reader(cluster, schema, sql):
    """-> (SQLSTATE or "none", first column of the first row)."""
    conn = _reader(cluster, schema)
    try:
        try:
            cur = conn.execute(sql)
            row = cur.fetchone() if cur.description else None
            return "none", (row[0] if row else None)
        except psycopg.Error as exc:
            return exc.sqlstate or "no sqlstate", None
    finally:
        conn.close()


def _race(cluster, admin, schema, table, holder_sql, sql):
    """The holder runs holder_sql and stays open until the reader's sql is seen
    waiting for table's lock, then commits whatever the poll saw.
    -> (queued, finished, SQLSTATE or "none", first column)."""
    relid = _one(admin, f"SELECT '{table}'::regclass::oid")
    holder = reader = None
    out = {}
    try:
        holder = psycopg.connect(cluster.dsn(), autocommit=True)
        holder.execute(f'SET search_path TO "{schema}", public')
        holder.execute("BEGIN")
        for s in holder_sql:
            holder.execute(s)
        reader = _reader(cluster, schema)
        pid = _one(reader, "SELECT pg_backend_pid()")

        def run():
            try:
                cur = reader.execute(sql)
                row = cur.fetchone() if cur.description else None
                out["r"] = ("none", row[0] if row else None)
            except psycopg.Error as exc:
                out["r"] = (exc.sqlstate or "no sqlstate", None)

        worker = threading.Thread(target=run)
        worker.start()
        queued = False
        for _ in range(200):
            if admin.execute(
                "SELECT 1 FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid"
                " WHERE l.pid = %s AND l.locktype = 'relation' AND l.relation = %s"
                " AND NOT l.granted AND a.wait_event_type = 'Lock'", (pid, relid),
            ).fetchone() is not None:
                queued = True
                break
            if not worker.is_alive():
                break
            time.sleep(0.05)
        holder.execute("COMMIT")
        worker.join(timeout=30)
        finished = not worker.is_alive()
        state, value = out.get("r", ("none", None))
        return queued, finished, state, value
    finally:
        if reader is not None:
            reader.close()
        if holder is not None:
            holder.close()


@pytest.fixture
def arl(pgc_conn, server_dir):
    """The reader's grants and the import files. -> (schema, directory)."""
    d = server_dir / f"arl_{os.getpid()}_{time.monotonic_ns()}"
    d.mkdir()
    os.chmod(d, 0o777)
    schema = _roles(pgc_conn)
    _files(pgc_conn, d)
    return schema, d


@pytest.mark.parametrize("fn", ALL_FNS)
def test_a_revoke_during_the_lock_wait_is_enforced(pgc_cluster, pgc_conn, arl, expect, fn):
    """The holder keeps REVOKE plus LOCK TABLE t open until the call waits for t."""
    schema, d = arl
    priv = _privilege(fn)
    _fixture_for(pgc_conn, fn)
    queued, finished, state, _ = _race(
        pgc_cluster, pgc_conn, schema, "t",
        [f"REVOKE {priv} ON t FROM {READER}", "LOCK TABLE t IN ACCESS EXCLUSIVE MODE"],
        _call(d, fn, "revoke"))
    expect.text(repr(queued), "True", f"premise: {fn} queued on t's lock behind the uncommitted REVOKE")
    expect.text(repr(finished), "True", f"premise: {fn} finished after the REVOKE committed")
    if fn == "rollup_source_retired":
        expect.num(_one(pgc_conn, "SELECT count(*) FROM pgcolumnar.rollup_source_retired('t')"), 1,
                   "premise: rollup_source_retired has a retired group to report")
    if fn in EXPORTS:
        expect.num(_files_at(_target(d, fn, "revoke")), 0,
                   f"{fn}: no file is written after a REVOKE during the lock wait")
    if fn in IMPORTS:
        expect.num(_one(pgc_conn, "SELECT count(*) FROM t WHERE secret < 0"), 0,
                   f"{fn}: no row lands after a REVOKE during the lock wait")
    expect.text(state, "42501",
                f"{fn}: a REVOKE that commits while the call waits for the lock is enforced (42501)")


@pytest.mark.parametrize("fn", RLS_FNS)
def test_a_policy_during_the_lock_wait_is_enforced(pgc_cluster, pgc_conn, arl, expect, fn):
    """The holder keeps ENABLE ROW LEVEL SECURITY and a policy open until the call waits."""
    schema, d = arl
    _fixture_for(pgc_conn, fn)
    queued, finished, state, _ = _race(pgc_cluster, pgc_conn, schema, "t", _policy("t"),
                                       _call(d, fn, "policy"))
    expect.text(repr(queued), "True", f"premise: {fn} queued on t's lock behind the uncommitted policy")
    expect.text(repr(finished), "True", f"premise: {fn} finished after the policy committed")
    if fn in EXPORTS:
        expect.num(_files_at(_target(d, fn, "policy")), 0,
                   f"{fn}: no file is written after a policy during the lock wait")
    if fn in IMPORTS:
        expect.num(_one(pgc_conn, "SELECT count(*) FROM t WHERE secret < 0"), 0,
                   f"{fn}: no row lands after a policy during the lock wait")
    expect.text(state, "0A000",
                f"{fn}: a policy that commits while the call waits for the lock is enforced (0A000)")


@pytest.mark.parametrize("fn", ALL_FNS)
def test_a_reader_who_holds_the_privilege_is_served(pgc_cluster, pgc_conn, arl, expect, fn):
    """The control: no race, the reader granted, and the call goes through."""
    schema, d = arl
    _fixture_for(pgc_conn, fn)
    state, _ = _as_reader(pgc_cluster, schema, _call(d, fn, "granted"))
    expect.text(state, "none", f"{fn}: a reader who holds the privilege is served")
    if fn in EXPORTS:
        expect.at_least(_files_at(_target(d, fn, "granted")), 1, f"{fn}: the served call writes its file")
    if fn in IMPORTS:
        expect.num(_one(pgc_conn, "SELECT count(*) FROM t WHERE secret < 0"), 5,
                   f"{fn}: the served call lands its 5 rows")


@pytest.mark.parametrize("fn", ALL_FNS)
def test_a_reader_whose_privilege_was_revoked_is_refused(pgc_cluster, pgc_conn, arl, expect, fn):
    """The control: the REVOKE committed before the call, with no race."""
    schema, d = arl
    _fixture_for(pgc_conn, fn)
    pgc_conn.execute(f"REVOKE {_privilege(fn)} ON t FROM {READER}")
    state, _ = _as_reader(pgc_cluster, schema, _call(d, fn, "revoked"))
    expect.text(state, "42501",
                f"{fn}: a reader whose privilege was revoked before the call is refused (42501)")


@pytest.mark.parametrize("fn", RLS_FNS)
def test_a_reader_under_a_committed_policy_is_refused(pgc_cluster, pgc_conn, arl, expect, fn):
    """The control: the policy committed before the call, with no race."""
    schema, d = arl
    _fixture_for(pgc_conn, fn)
    for s in _policy("t"):
        pgc_conn.execute(s)
    state, _ = _as_reader(pgc_cluster, schema, _call(d, fn, "policied"))
    expect.text(state, "0A000",
                f"{fn}: a reader under a policy committed before the call is refused (0A000)")


@pytest.fixture
def arl_server(pgc_conn, arl):
    """A pgcolumnar_parquet server for export_parquet's third argument, the reader
    granted USAGE. A local path keeps the arms off the object store: the check is
    the same for either. -> (schema, directory, server name)."""
    schema, d = arl
    name = f"arl_srv_{os.getpid()}_{time.monotonic_ns()}"
    pgc_conn.execute(f"CREATE SERVER {name} FOREIGN DATA WRAPPER pgcolumnar_parquet")
    pgc_conn.execute(f"GRANT USAGE ON FOREIGN SERVER {name} TO {READER}")
    try:
        yield schema, d, name
    finally:
        pgc_conn.execute(f"DROP SERVER IF EXISTS {name} CASCADE")


def _server_target(d, arm):
    return os.path.join(str(d), f"server.{arm}.parquet")


def _server_call(d, server, arm):
    return f"SELECT pgcolumnar.export_parquet('t', '{_server_target(d, arm)}', '{server}')"


def test_a_server_usage_revoke_during_the_lock_wait_is_enforced(pgc_cluster, pgc_conn, arl_server,
                                                                 expect):
    """export_parquet checked its server's USAGE before the table lock too. Core has
    no server check on COPY TO to race; the comparison is core's order, every
    privilege of a statement judged after its relation locks, which the core COPY
    TO arm shows."""
    schema, d, server = arl_server
    _fixture(pgc_conn, "t", "pgcolumnar")
    queued, finished, state, _ = _race(
        pgc_cluster, pgc_conn, schema, "t",
        [f"REVOKE USAGE ON FOREIGN SERVER {server} FROM {READER}",
         "LOCK TABLE t IN ACCESS EXCLUSIVE MODE"],
        _server_call(d, server, "revoke"))
    expect.text(repr(queued), "True",
                "premise: export_parquet to a server queued on t's lock behind the uncommitted REVOKE USAGE")
    expect.text(repr(finished), "True",
                "premise: export_parquet to a server finished after the REVOKE USAGE committed")
    expect.num(_files_at(_server_target(d, "revoke")), 0,
               "export_parquet: no file is written after a REVOKE USAGE ON SERVER during the lock wait")
    expect.text(state, "42501",
                "export_parquet: a REVOKE USAGE ON SERVER that commits while the call waits for the lock"
                " is enforced (42501)")


def test_a_server_usage_holder_is_served_and_a_revoked_one_refused(pgc_cluster, pgc_conn, arl_server,
                                                                     expect):
    """The controls: no race, USAGE held, then revoked before the call."""
    schema, d, server = arl_server
    _fixture(pgc_conn, "t", "pgcolumnar")
    state, _ = _as_reader(pgc_cluster, schema, _server_call(d, server, "granted"))
    expect.text(state, "none", "export_parquet: a reader who holds USAGE on the server is served")
    expect.num(_files_at(_server_target(d, "granted")), 1,
               "export_parquet: the served call to a server writes its file")
    pgc_conn.execute(f"REVOKE USAGE ON FOREIGN SERVER {server} FROM {READER}")
    state, _ = _as_reader(pgc_cluster, schema, _server_call(d, server, "revoked"))
    expect.text(state, "42501",
                "export_parquet: a reader whose USAGE on the server was revoked before the call is refused (42501)")


CORE_ARMS = ["core SELECT", "core COPY TO", "core INSERT", "core COPY FROM"]


def _core_call(d, arm):
    return {
        "core SELECT": "SELECT max(secret) FROM h",
        "core COPY TO": f"COPY h TO '{os.path.join(str(d), 'core.copyto.csv')}' WITH (FORMAT csv)",
        "core INSERT": "INSERT INTO h SELECT g, -g FROM generate_series(1, 5) g",
        "core COPY FROM": f"COPY h FROM '{os.path.join(str(d), 'five.csv')}' WITH (FORMAT csv)",
    }[arm]


@pytest.mark.parametrize("arm", CORE_ARMS, ids=lambda a: a.replace(" ", "_"))
def test_core_enforces_a_revoke_during_the_lock_wait(pgc_cluster, pgc_conn, arl, expect, arm):
    """The heap control: core judges the privilege after the lock."""
    schema, d = arl
    priv = "INSERT" if arm in ("core INSERT", "core COPY FROM") else "SELECT"
    _fixture(pgc_conn, "h", "heap")
    queued, finished, state, _ = _race(
        pgc_cluster, pgc_conn, schema, "h",
        [f"REVOKE {priv} ON h FROM {READER}", "LOCK TABLE h IN ACCESS EXCLUSIVE MODE"],
        _core_call(d, arm))
    expect.text(repr(queued), "True", f"premise: {arm} queued on h's lock behind the uncommitted REVOKE")
    expect.text(repr(finished), "True", f"premise: {arm} finished after the REVOKE committed")
    if arm == "core COPY TO":
        expect.num(_files_at(os.path.join(str(d), "core.copyto.csv")), 0,
                   "core COPY TO: no file is written after a REVOKE during the lock wait")
    if priv == "INSERT":
        expect.num(_one(pgc_conn, "SELECT count(*) FROM h WHERE secret < 0"), 0,
                   f"{arm}: no row lands after a REVOKE during the lock wait")
    expect.text(state, "42501",
                f"{arm}: a REVOKE that commits while the statement waits for the lock is enforced (42501)")


def test_core_select_applies_a_policy_committed_during_the_lock_wait(pgc_cluster, pgc_conn, arl, expect):
    """The heap control: core's SELECT applies a policy that committed during its wait."""
    schema, _d = arl
    _fixture(pgc_conn, "h", "heap")
    queued, finished, state, value = _race(
        pgc_cluster, pgc_conn, schema, "h", _policy("h"),
        "SELECT min(secret) || '..' || max(secret) FROM h")
    expect.text(repr(queued), "True",
                "premise: core SELECT under a policy queued on h's lock behind the uncommitted policy")
    expect.text(repr(finished), "True",
                "premise: core SELECT under a policy finished after the policy committed")
    expect.text(f"{value}" if state == "none" else state, "10..10",
                "core SELECT: a policy that commits during the lock wait filters the rows")


def test_core_insert_applies_a_policy_committed_during_the_lock_wait(pgc_cluster, pgc_conn, arl, expect):
    """The heap control: core's INSERT applies a WITH CHECK that committed during its wait."""
    schema, _d = arl
    _fixture(pgc_conn, "h", "heap")
    queued, finished, state, _ = _race(
        pgc_cluster, pgc_conn, schema, "h", _policy("h"),
        "INSERT INTO h SELECT g, -g FROM generate_series(1, 5) g")
    expect.text(repr(queued), "True",
                "premise: core INSERT under a policy queued on h's lock behind the uncommitted policy")
    expect.text(repr(finished), "True",
                "premise: core INSERT under a policy finished after the policy committed")
    expect.num(_one(pgc_conn, "SELECT count(*) FROM h WHERE secret < 0"), 0,
               "core INSERT: no row lands after a policy during the lock wait")
    expect.text(state, "42501",
                "core INSERT: a policy that commits during the lock wait refuses the rows (42501)")
