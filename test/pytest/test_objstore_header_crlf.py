"""A CR or LF in a region, access key id, session token or endpoint never reaches an
S3 request header (#2410): the pytest twin of `test/objstore_header_crlf.sh`, every
check by the shell's name.

The S3 signer writes the region, the access key id and the session token into the
Authorization and x-amz-security-token headers, and a value carrying CR/LF split the
header. Every source of those values refuses CR and LF, naming the source and never
the value: the catalog's vended config (s3.region or client.region, s3.session-token,
s3.access-key-id, s3.endpoint), the FDW validator (server region and endpoint;
user mapping access_key_id, secret_access_key and session_token, at CREATE and ALTER)
and the postmaster's AWS_* environment. The signer refuses them too, for options
already in the catalog: a superuser's UPDATE of pg_foreign_server or pg_user_mapping
stands in for an option stored before the validator refused it, on the read signer
and on the write signer.

The endpoint is a capture, not a store: test/header_capture_server.py logs the head of
every request and answers 403. Each arm reads a path of its own and its bad value
carries a marker of its own, "X-Injected: [<arm>]", so a refusal passes only with the
source's SQLSTATE and message, no request head for its path, no marker on the wire,
and no marker anywhere in the error (message, detail, hint or context). Controls:
ordinary vended, FDW and environment values reach the endpoint, and a refused ALTER
leaves the ordinary value in place. A bare CR and a bare LF each have an arm in every
layer.

A PRIVATE CLUSTER, because the environment arms restart the postmaster with AWS_* set,
which the shared cluster cannot do. Every AWS_* variable of this process is removed
before each start.
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

import psycopg
import pytest

from pgc_vacuity import query_error

TEST = pathlib.Path(__file__).resolve().parents[1]
BUCKET = "pgc-bucket"
DENIED = "was denied (HTTP 403"


def _mk(arm):
    return f"X-Injected: [{arm}]"


def _pg_ctl(cluster, args, extra_env):
    """pg_ctl with every AWS_* of this process removed, then `extra_env` added. Dropped
    to postgres when running as root, as the harness does."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("AWS_")}
    env.update(extra_env)
    cmd = [os.path.join(cluster.bindir, "pg_ctl")] + args
    if os.geteuid() == 0:
        cmd = ["runuser", "-u", "postgres", "--", "env"] + \
              [f"{k}={v}" for k, v in extra_env.items()] + cmd
    return subprocess.run(cmd, capture_output=True, text=True, env=env)


def _crashes(log):
    try:
        return pathlib.Path(log).read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _full_error(exc):
    d = exc.diag
    return "\n".join(x or "" for x in (str(exc), d.message_primary, d.message_detail,
                                        d.message_hint, d.context))


def _refusal(dsn, sql, phrase, arm):
    """-> the SQLSTATE when `sql` is refused with `phrase` in its message and the arm's
    marker nowhere in the error; "SQLSTATE (echoes the value)"; "SQLSTATE (another
    refusal: MESSAGE)"; or "no error"."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            for stmt in sql if isinstance(sql, (list, tuple)) else [sql]:
                cur = conn.execute(stmt)
                if cur.description is not None:
                    cur.fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
        if f"[{arm}]" in _full_error(exc):
            return f"{exc.sqlstate} (echoes the value)"
        msg = exc.diag.message_primary or ""
        return exc.sqlstate if phrase in msg else f"{exc.sqlstate} (another refusal: {msg})"
    return "no error"


def _quiet(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            cur = conn.execute(sql)
            if cur.description is not None:
                cur.fetchall()
    except psycopg.Error:
        pass


def _scalar(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return query_error(f"no value from {sql}") if row is None or row[0] is None else str(row[0])


def _module_installed(pg_config):
    try:
        lib = subprocess.run([pg_config, "--pkglibdir"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return False
    return (pathlib.Path(lib) / "pgcolumnar_objstore.so").is_file()


def _lit(text):
    """An E'' literal for `text`, CR and LF written as escapes."""
    return "E'" + text.replace("\\", "\\\\").replace("'", "''").replace("\r", "\\r") \
        .replace("\n", "\\n") + "'"


@pytest.fixture(scope="module")
def hc(pgc_cluster):
    if not _module_installed(pgc_cluster.pg_config):
        yield "objstore"
        return
    from pgc_cluster import Cluster, await_ready, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-hdrcrlf-"))
    os.chmod(work, 0o777)
    caplog = work / "capture.log"
    procs = []

    def start(argv, out, what):
        procs.append(subprocess.Popen(argv, stdout=open(out, "w"), stderr=subprocess.STDOUT))
        await_ready(out, procs[-1], what)

    cap_port = pick_port(33)
    start([sys.executable, str(TEST / "header_capture_server.py"), "--port", str(cap_port),
           "--log", str(caplog)], work / "capture.out", f"capture endpoint on port {cap_port}")
    ep = f"http://127.0.0.1:{cap_port}"

    def cap():
        try:
            return caplog.read_bytes().decode("latin-1")
        except OSError:
            return ""

    def wire(arm):
        text = cap()
        reqs = sum(1 for line in text.split("\n")
                   if re.match(rf"(GET|HEAD|PUT|POST|DELETE) [^ ]*/{arm}/", line))
        return f"{'reached' if reqs else 'requests=0'} marker={text.count(_mk(arm))}"

    def start_rest(arm, *extra):
        port = pick_port(34)
        start([sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(port),
               "--log", str(work / f"rest_{port}.log"), "--namespace", "db", "--table", "t",
               "--metadata-location", f"s3://{BUCKET}/{arm}/metadata.json", *extra],
              work / f"rest_{port}.out", f"REST catalog fixture on port {port}")
        return f"SELECT * FROM pgcolumnar.iceberg_rest_scan('http://127.0.0.1:{port}','db','t') AS t(id bigint)"

    datadir = work / "data"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "hdrcrlf", datadir, pick_port(35))
    r = {}
    try:
        cluster.initdb()
        with open(datadir / "postgresql.auto.conf", "a") as f:
            f.write("pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'\n")

        def restart(env):
            _pg_ctl(cluster, ["-D", str(datadir), "-m", "fast", "-w", "stop"], {})
            st = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], env)
            if st.returncode != 0:
                raise RuntimeError(f"the private cluster did not start: {st.stderr}")

        restart({})
        dsn = cluster.dsn()
        _quiet(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        before = _crashes(log)

        # ---- the catalog's vended config ----
        sql = start_rest("v0", "--vend-key", "VKEY0", "--vend-secret", "vsecret0",
                         "--vend-region", "us-east-1", "--vend-token", "VTOK0", "--vend-endpoint", ep)
        v0 = _refusal(dsn, sql, DENIED, "v0")
        cred = len(re.findall(r"Credential=VKEY0/\d{8}/us-east-1/s3/aws4_request", cap()))
        tok = cap().count("x-amz-security-token: VTOK0")
        signed = "yes" if cred and tok else f"no (credential lines {cred}, token lines {tok})"
        r["v0"] = f"{v0}; {wire('v0')}; signed={signed}"
        ok = ["--vend-key", "VKEY", "--vend-secret", "vsecret", "--vend-region", "us-east-1",
              "--vend-endpoint", ep]

        def vend(arm, key, args):
            sql = start_rest(arm, *args)
            r[arm] = f"{_refusal(dsn, sql, f'vended \"{key}\" may not contain CR or LF', arm)}; {wire(arm)}"

        def with_(args, flag, value):
            out = list(args)
            out[out.index(flag) + 1] = value
            return out

        vend("v1", "s3.region", with_(ok, "--vend-region", "us-east-1\r\n" + _mk("v1")))
        vend("v2", "s3.session-token", ok + ["--vend-token", "VTOK\r\n" + _mk("v2")])
        vend("v3", "s3.access-key-id", with_(ok, "--vend-key", "VKEY\r\n" + _mk("v3")))
        vend("v4", "s3.endpoint", with_(ok, "--vend-endpoint", ep + "\r\n" + _mk("v4")))
        vend("v5", "s3.region", with_(ok, "--vend-region", "us-east-1\r" + _mk("v5")))
        vend("v6", "s3.session-token", ok + ["--vend-token", "VTOK\n" + _mk("v6")])
        # client.region, read when the catalog vends no s3.region
        vend("v7", "client.region", ok + ["--vend-client-region", "us-east-1\r\n" + _mk("v7")])

        # ---- the FDW validator ----
        def srv(name, region="'us-east-1'", endpoint=None):
            return (f"CREATE SERVER {name} FOREIGN DATA WRAPPER pgcolumnar_parquet "
                    f"OPTIONS (endpoint {endpoint or repr(ep)}, region {region})")

        def um(server, akid="'FKEY'", secret="'fsecret'", token=None):
            tok = f", session_token {token}" if token else ""
            return (f"CREATE USER MAPPING FOR postgres SERVER {server} OPTIONS "
                    f"(access_key_id {akid}, secret_access_key {secret}{tok})")

        def ftread(server, arm):
            _quiet(dsn, f"CREATE FOREIGN TABLE {arm}_t (v int) SERVER {server} "
                        f"OPTIONS (path 's3://{BUCKET}/{arm}/x.parquet')")
            _quiet(dsn, f"SELECT * FROM {arm}_t")

        def bad(value, arm, sep="\r\n"):
            return _lit(value + sep + _mk(arm))

        def phrase(opt):
            return f'"{opt}" option may not contain CR or LF'

        _quiet(dsn, srv("f0"))
        _quiet(dsn, um("f0", "'FKEY0'", "'fsecret0'", "'FTOK0'"))
        r["f0"] = _refusal(dsn, [f"CREATE FOREIGN TABLE f0_t (v int) SERVER f0 OPTIONS "
                                 f"(path 's3://{BUCKET}/f0/x.parquet')", "SELECT * FROM f0_t"],
                           DENIED, "f0") + "; " + wire("f0")

        def create(arm, opt, server, sql, is_server=False):
            got = _refusal(dsn, sql, phrase(opt), arm)
            if is_server:  # an accepted server is read with an ordinary mapping
                _quiet(dsn, um(server))
            ftread(server, arm)
            r[arm] = f"{got}; {wire(arm)}"

        create("f1", "region", "f1", srv("f1", bad("us-east-1", "f1")), True)
        create("f2", "endpoint", "f2", srv("f2", endpoint=bad(ep, "f2")), True)
        create("f3", "region", "f3", srv("f3", bad("us-east-1", "f3", "\r")), True)
        for s in ("f4", "f5", "f6", "f7"):
            _quiet(dsn, srv(s))
        create("f4", "access_key_id", "f4", um("f4", bad("FKEY", "f4")))
        create("f5", "secret_access_key", "f5", um("f5", secret=bad("fsecret", "f5")))
        create("f6", "session_token", "f6", um("f6", token=bad("FTOK", "f6")))
        create("f7", "session_token", "f7", um("f7", token=bad("FTOK", "f7", "\n")))

        for s in ("f8", "f9", "f10", "f11", "f12"):
            _quiet(dsn, srv(s))
            _quiet(dsn, um(s))

        def alter(arm, opt, sql):
            got = _refusal(dsn, sql, phrase(opt), arm)
            ftread(arm, arm)
            r[arm] = f"{got}; {wire(arm)}"

        alter("f8", "region", f"ALTER SERVER f8 OPTIONS (SET region {bad('us-east-1', 'f8')})")
        alter("f9", "endpoint", f"ALTER SERVER f9 OPTIONS (SET endpoint {bad(ep, 'f9')})")
        alter("f10", "access_key_id",
              f"ALTER USER MAPPING FOR postgres SERVER f10 OPTIONS (SET access_key_id {bad('FKEY', 'f10')})")
        alter("f11", "secret_access_key",
              f"ALTER USER MAPPING FOR postgres SERVER f11 OPTIONS (SET secret_access_key {bad('fsecret', 'f11')})")
        alter("f12", "session_token",
              f"ALTER USER MAPPING FOR postgres SERVER f12 OPTIONS (ADD session_token {bad('FTOK', 'f12')})")

        # ---- the signer, for options already in the catalog ----
        for s in ("g1", "g2", "g3"):
            _quiet(dsn, srv(s))
            _quiet(dsn, um(s))
        _quiet(dsn, f"UPDATE pg_foreign_server SET srvoptions = ARRAY['endpoint={ep}', "
                    f"{_lit('region=us-east-1' + chr(13) + chr(10) + _mk('g1'))}] WHERE srvname = 'g1'")
        _quiet(dsn, f"UPDATE pg_user_mapping SET umoptions = ARRAY[{_lit('access_key_id=GKEY' + chr(13) + _mk('g2'))}, "
                    "'secret_access_key=gsecret'] "
                    "WHERE umserver = (SELECT oid FROM pg_foreign_server WHERE srvname = 'g2')")
        _quiet(dsn, "UPDATE pg_user_mapping SET umoptions = ARRAY['access_key_id=GKEY', "
                    f"'secret_access_key=gsecret', {_lit('session_token=GTOK' + chr(10) + _mk('g3'))}] "
                    "WHERE umserver = (SELECT oid FROM pg_foreign_server WHERE srvname = 'g3')")
        a = _scalar(dsn, "SELECT count(*) FROM pg_options_to_table((SELECT srvoptions FROM "
                         "pg_foreign_server WHERE srvname = 'g1')) WHERE option_value ~ E'[\\r\\n]'")
        b = _scalar(dsn, "SELECT count(*) FROM pg_user_mappings WHERE srvname IN ('g2','g3') "
                         "AND array_to_string(umoptions, ',') ~ E'[\\r\\n]'")
        r["g rows"] = f"{a}{b}"
        _quiet(dsn, f"CREATE FOREIGN TABLE g1_t (v int) SERVER g1 OPTIONS (path 's3://{BUCKET}/g1/x.parquet')")
        _quiet(dsn, f"CREATE FOREIGN TABLE g2_t (v int) SERVER g2 OPTIONS (path 's3://{BUCKET}/g2/x.parquet')")
        _quiet(dsn, "CREATE TABLE g3_src (v int) USING pgcolumnar")
        _quiet(dsn, "INSERT INTO g3_src VALUES (1)")
        r["g1"] = _refusal(dsn, "SELECT * FROM g1_t", "the S3 signing region may not contain CR or LF",
                           "g1") + "; " + wire("g1")
        r["g2"] = _refusal(dsn, "SELECT * FROM g2_t", "the S3 access key id may not contain CR or LF",
                           "g2") + "; " + wire("g2")
        r["g3"] = _refusal(dsn, f"SELECT pgcolumnar.export_parquet('g3_src', 's3://{BUCKET}/g3/x.parquet', 'g3')",
                           "the S3 session token may not contain CR or LF", "g3") + "; " + wire("g3")

        # ---- the postmaster environment ----
        envok = {"AWS_ENDPOINT_URL": ep, "AWS_ACCESS_KEY_ID": "EKEY",
                 "AWS_SECRET_ACCESS_KEY": "esecret", "AWS_REGION": "us-east-1",
                 "AWS_SESSION_TOKEN": "ETOK"}

        def rp(arm):
            return f"SELECT * FROM pgcolumnar.read_parquet('s3://{BUCKET}/{arm}/x.parquet') AS t(v int)"

        restart(envok)
        r["e0"] = f"{_refusal(dsn, rp('e0'), DENIED, 'e0')}; {wire('e0')}"

        def envarm(arm, var, env):
            restart(env)
            r[arm] = (f"{_refusal(dsn, rp(arm), f'{var} in the server environment may not contain CR or LF', arm)}"
                      f"; {wire(arm)}")

        envarm("e1", "AWS_REGION", dict(envok, AWS_REGION="us-east-1\r\n" + _mk("e1")))
        noreg = {k: v for k, v in envok.items() if k not in ("AWS_REGION", "AWS_SESSION_TOKEN")}
        envarm("e2", "AWS_DEFAULT_REGION", dict(noreg, AWS_DEFAULT_REGION="us-east-1\r" + _mk("e2")))
        envarm("e3", "AWS_ACCESS_KEY_ID", dict(envok, AWS_ACCESS_KEY_ID="EKEY\r\n" + _mk("e3")))
        envarm("e4", "AWS_SESSION_TOKEN", dict(envok, AWS_SESSION_TOKEN="ETOK\n" + _mk("e4")))
        envarm("e5", "AWS_ENDPOINT_URL", dict(envok, AWS_ENDPOINT_URL=ep + "\r\n" + _mk("e5")))

        r["none"] = str(cap().count("X-Injected"))
        now = _crashes(log)
        up = _scalar(dsn, "SELECT 1")
        r["survived"] = "yes" if up == "1" and isinstance(now, int) and now == before \
            else f"no (crashes {before} -> {now})"
        yield r
    finally:
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        for p in procs:
            p.kill()
            p.wait()
        shutil.rmtree(work, ignore_errors=True)


CHECKS = [
    ("v0", "an ordinary vended region, token and key reach the endpoint and sign the request",
     "28000; reached marker=0; signed=yes"),
    ("v1", "a vended s3.region with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("v2", "a vended s3.session-token with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("v3", "a vended s3.access-key-id with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("v4", "a vended s3.endpoint with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("v5", "a vended s3.region with a bare CR is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("v6", "a vended s3.session-token with a bare LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("v7", "a vended client.region with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("f0", "an ordinary server and user mapping are accepted and their read reaches the endpoint",
     "28000; reached marker=0"),
    ("f1", "a server region with CR LF is refused at CREATE (22023)", "22023; requests=0 marker=0"),
    ("f2", "a server endpoint with CR LF is refused at CREATE (22023)", "22023; requests=0 marker=0"),
    ("f3", "a server region with a bare CR is refused at CREATE (22023)", "22023; requests=0 marker=0"),
    ("f4", "a user mapping access_key_id with CR LF is refused at CREATE (22023)", "22023; requests=0 marker=0"),
    ("f5", "a user mapping secret_access_key with CR LF is refused at CREATE (22023)", "22023; requests=0 marker=0"),
    ("f6", "a user mapping session_token with CR LF is refused at CREATE (22023)", "22023; requests=0 marker=0"),
    ("f7", "a user mapping session_token with a bare LF is refused at CREATE (22023)", "22023; requests=0 marker=0"),
    ("f8", "a server region with CR LF is refused at ALTER (22023)", "22023; reached marker=0"),
    ("f9", "a server endpoint with CR LF is refused at ALTER (22023)", "22023; reached marker=0"),
    ("f10", "a user mapping access_key_id with CR LF is refused at ALTER (22023)", "22023; reached marker=0"),
    ("f11", "a user mapping secret_access_key with CR LF is refused at ALTER (22023)", "22023; reached marker=0"),
    ("f12", "a user mapping session_token with CR LF is refused at ALTER (22023)", "22023; reached marker=0"),
    ("g1", "the read signer refuses a stored region with CR LF (22023)", "22023; requests=0 marker=0"),
    ("g2", "the read signer refuses a stored access key id with a bare CR (22023)", "22023; requests=0 marker=0"),
    ("g3", "the write signer refuses a stored session token with a bare LF (22023)", "22023; requests=0 marker=0"),
    ("e0", "an ordinary environment reaches the endpoint", "28000; reached marker=0"),
    ("e1", "AWS_REGION with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("e2", "AWS_DEFAULT_REGION with a bare CR is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("e3", "AWS_ACCESS_KEY_ID with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("e4", "AWS_SESSION_TOKEN with a bare LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("e5", "AWS_ENDPOINT_URL with CR LF is refused before any request (22023)", "22023; requests=0 marker=0"),
    ("none", "no injected header line reached the endpoint in any arm", "0"),
    ("survived", "backend still up and no backend died during the arms", "yes"),
]


@pytest.mark.parametrize("key,name,want", CHECKS, ids=[c[0] for c in CHECKS])
def test_header_crlf_never_reaches_the_wire(hc, expect, key, name, want):
    if hc == "objstore":
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not in the pkglibdir",
                          name=name)
        return
    expect.text(hc[key], want, name)


def test_header_crlf_suite_can_run_here(hc, expect):
    """The shell skips the whole suite under the first name; otherwise its premise."""
    if hc == "objstore":
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not in the pkglibdir",
                          name="the object-store module is not installed")
        return
    expect.text(hc["g rows"], "12", "premise: the three catalog rows carry their CR or LF")
