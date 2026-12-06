"""A remote export refused while its target is resolved leaves nothing behind in
TopMemoryContext (#2414): the pytest twin of `test/objstore_sink_refusal_leak.sh`,
every check by the shell's name.

objstore_sink_create allocated the sink in TopMemoryContext (the struct, two
StringInfo buffers, and a copy of the config with its endpoint, region, access key
id, secret and token) and only then resolved the write handle. A refusal there raised
with nothing pointing at the sink, so about 4 kB stayed for the life of the session,
credentials included.

Each arm runs one kind of refused export 1000 times on ONE connection, after 50
warm-up calls, and reads TopMemoryContext's used_bytes from
pg_backend_memory_contexts before and after. used_bytes, not total_bytes: the context
grows in doubling blocks, so once an earlier arm has grown a big block, a later arm's
leak fits in its free space and total_bytes stands still (measured: with total_bytes,
three of the six leaking arms passed on main when they ran after the others). It reports the SQLSTATE of the last
refusal, so the arm proves it measured the refusal it names, and whether the growth
stayed under 16 kB, which is 16 bytes a call. The leak grew it by about 2.2 MB,
and the fixed code by 0 bytes. The control is the endpoint
allow-list (42501), which refuses after the handle is resolved and never leaked.

No object-store server is needed: every refusal here fires before any network I/O.
The allow-list is set per session (it is superuser-settable). The server and its user
mapping are database-wide, so their names carry the issue number and are dropped at
the end. The liveness check is that the one measuring connection is still the same
backend at the end: a backend crash anywhere restarts every backend, this one too.
Nothing here reads anything under `test/*.sh`.
"""
import pytest

SERVER = "pgc_2414_s0"
LIMIT = 16384

LOOP = """
CREATE FUNCTION pg_temp.loop(call text, n int) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE st text := 'none';
BEGIN
    FOR i IN 1..n LOOP
        BEGIN EXECUTE 'SELECT ' || call;
        EXCEPTION WHEN OTHERS THEN st := SQLSTATE; END;
    END LOOP;
    RETURN st;
END $f$
"""

TOP = "SELECT used_bytes FROM pg_backend_memory_contexts WHERE name = 'TopMemoryContext'"


CHECKS = [
    ("l1", "1000 export_parquet calls refused for userinfo grow TopMemoryContext by less than 16 kB (22023)",
     "pgcolumnar.export_parquet('ex', 'http://u@127.0.0.1:9/a/x.parquet')", "22023 yes"),
    ("l2", "1000 export_parquet calls refused for no object path grow TopMemoryContext by less than 16 kB (22023)",
     "pgcolumnar.export_parquet('ex', 'http://127.0.0.1:9')", "22023 yes"),
    ("l3", "1000 export_parquet calls refused for port 0 grow TopMemoryContext by less than 16 kB (22023)",
     "pgcolumnar.export_parquet('ex', 'http://127.0.0.1:0/a/x.parquet')", "22023 yes"),
    ("l4", "1000 export_parquet calls to s3:// refused for no region or endpoint grow TopMemoryContext by less than 16 kB (28000)",
     "pgcolumnar.export_parquet('ex', 's3://b/k.parquet')", "28000 yes"),
    ("l5", "1000 export_parquet calls through a server with credentials, refused for its port 0, grow TopMemoryContext by less than 16 kB (22023)",
     "pgcolumnar.export_parquet('ex', 's3://b/k.parquet', 'pgc_2414_s0')", "22023 yes"),
    ("l6", "1000 export_arrow calls refused for userinfo grow TopMemoryContext by less than 16 kB (22023)",
     "pgcolumnar.export_arrow('ex', 'http://u@127.0.0.1:9/a/x.arrow')", "22023 yes"),
    ("c1", "control: 1000 export_parquet calls refused by the allow-list, after the handle is resolved, grow TopMemoryContext by less than 16 kB (42501)",
     "pgcolumnar.export_parquet('ex', 'http://10.255.255.1:9/a/x.parquet')", "42501 yes"),
]


@pytest.fixture(scope="module")
def leak(pgc_cluster):
    """Every arm on one connection, measured in order -> {key: value}."""
    import psycopg

    conn = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    r = {}
    try:
        cur = conn.cursor()
        cur.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        cur.execute("SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'")
        cur.execute("DROP SCHEMA IF EXISTS pgc_2414 CASCADE")
        cur.execute("CREATE SCHEMA pgc_2414")
        cur.execute("SET search_path TO pgc_2414, public")
        cur.execute("CREATE TABLE ex (id int, v text) USING pgcolumnar")
        cur.execute("INSERT INTO ex SELECT g, 'v'||g FROM generate_series(1,10) g")
        cur.execute(f"DROP SERVER IF EXISTS {SERVER} CASCADE")
        # The FDW validator refuses port 0 at CREATE (#2412), so the port is stored by a
        # catalog UPDATE, as an endpoint stored before that check existed would be.
        cur.execute(f"CREATE SERVER {SERVER} FOREIGN DATA WRAPPER pgcolumnar_parquet "
                    "OPTIONS (endpoint 'http://127.0.0.1:9', region 'us-east-1')")
        cur.execute(f"CREATE USER MAPPING FOR CURRENT_USER SERVER {SERVER} "
                    "OPTIONS (access_key_id 'PGCTESTKEYID', secret_access_key 'pgctest-secret-shhh')")
        cur.execute("UPDATE pg_foreign_server SET srvoptions = "
                    "ARRAY['endpoint=http://127.0.0.1:0', 'region=us-east-1'] "
                    f"WHERE srvname = '{SERVER}'")
        cur.execute(LOOP)
        cur.execute("SELECT pg_backend_pid()")
        pid = cur.fetchone()[0]
        for key, _name, call, _want in CHECKS:
            cur.execute("SELECT pg_temp.loop(%s, 50)", (call,))
            cur.execute(TOP)
            before = cur.fetchone()[0]
            cur.execute("SELECT pg_temp.loop(%s, 1000)", (call,))
            st = cur.fetchone()[0]
            cur.execute(TOP)
            grew = cur.fetchone()[0] - before
            r[key] = f"{st} " + ("yes" if grew < LIMIT else f"no (grew [{grew}] bytes)")
        cur.execute("SELECT pg_backend_pid()")
        r["survived"] = "0" if cur.fetchone()[0] == pid else "1"
    except psycopg.OperationalError as exc:
        r.setdefault("survived", f"1 (connection lost: {exc})")
    finally:
        if not conn.closed and not conn.broken:
            conn.execute(f"DROP SERVER IF EXISTS {SERVER} CASCADE")
            conn.execute("DROP SCHEMA IF EXISTS pgc_2414 CASCADE")
        conn.close()
    return r


@pytest.mark.parametrize("key,name,call,want", CHECKS, ids=[c[0] for c in CHECKS])
def test_a_refused_remote_export_leaves_nothing_behind(leak, expect, key, name, call, want):
    expect.text(leak.get(key, "not measured"), want, name)


def test_the_measuring_backend_survived_the_refused_exports(leak, expect):
    expect.text(leak.get("survived", "not measured"), "0", "no backend died in this suite")
