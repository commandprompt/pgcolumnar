"""An endpoint or URL port with trailing junk is refused, not truncated to its leading
digits (#2412): the pytest twin of `test/objstore_endpoint_port.sh`, every check by the
shell's name.

The object-store module read every port with a bare atoi, so `http://host:9000x`
connected to 9000 and `http://host:8O` (a letter O) to port 8. One parser now reads
every port: a decimal number from 1 to 65535 that runs to the next "/" or the end of
the authority. Each source refuses a bad port with 22023, naming the source and never
echoing a credential: the FDW validator (a server's "endpoint", at CREATE and ALTER),
the read-time parse (a server endpoint already in the catalog, the catalog's vended
"s3.endpoint", AWS_ENDPOINT_URL), and the URL authorities (read_parquet,
export_parquet, an Iceberg REST catalog URI).

The endpoint is a capture, not a store: test/header_capture_server.py logs the head of
every request and answers 403. Each arm reads a path of its own. A junk port whose
leading digits are the capture's own port is the sharp case: before the fix it reached
the capture. A refusal passes only with 22023, the source's message, no request for its
path, and no credential anywhere in the error. Controls: the capture's own port, with
and without a trailing "/", reaches it; ports 443 and 65535, and no port, are read as
exactly that port, which the allow-list refusal names for a host outside the list.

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
AKID = "AKIDPORT2412"
SECRET = "SECRETPORT2412"
OPT = '"endpoint" option has an invalid port'
URLP = "has an invalid port"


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


def _run(dsn, sql):
    with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
        for stmt in sql if isinstance(sql, (list, tuple)) else [sql]:
            cur = conn.execute(stmt)
            if cur.description is not None:
                cur.fetchall()


def _refusal(dsn, sql, phrase):
    """-> the SQLSTATE when `sql` is refused with `phrase` in its message and no
    credential anywhere in the error; "SQLSTATE (echoes a credential)"; "SQLSTATE
    (another refusal: MESSAGE)"; or "no error"."""
    try:
        _run(dsn, sql)
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)
        if "PORT2412" in _full_error(exc):
            return f"{exc.sqlstate} (echoes a credential)"
        msg = exc.diag.message_primary or ""
        return exc.sqlstate if phrase in msg else f"{exc.sqlstate} (another refusal: {msg})"
    return "no error"


def _seen(dsn, sql):
    """-> the host:port the allow-list refusal names, or what happened instead."""
    try:
        _run(dsn, sql)
    except psycopg.Error as exc:
        m = re.search(r'endpoint "([^"]*)" is not in pgcolumnar\.objstore_allowed_endpoints',
                      exc.diag.message_primary or "")
        return m.group(1) if m else f"another error: {exc.diag.message_primary}"
    return "no error"


def _quiet(dsn, sql):
    try:
        _run(dsn, sql)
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


@pytest.fixture(scope="module")
def epp(pgc_cluster):
    if not _module_installed(pgc_cluster.pg_config):
        yield "objstore"
        return
    from pgc_cluster import Cluster, await_ready, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-epport-"))
    os.chmod(work, 0o777)
    caplog = work / "capture.log"
    procs = []

    def start(argv, out, what):
        procs.append(subprocess.Popen(argv, stdout=open(out, "w"), stderr=subprocess.STDOUT))
        await_ready(out, procs[-1], what)

    cap_port = pick_port(36)
    start([sys.executable, str(TEST / "header_capture_server.py"), "--port", str(cap_port),
           "--log", str(caplog)], work / "capture.out", f"capture endpoint on port {cap_port}")
    h = "127.0.0.1"
    ep = f"http://{h}:{cap_port}"

    def wire(arm):
        try:
            text = caplog.read_bytes().decode("latin-1")
        except OSError:
            text = ""
        reqs = sum(1 for line in text.split("\n")
                   if re.match(rf"(GET|HEAD|PUT|POST|DELETE) [^ ]*/{arm}/", line))
        return "reached" if reqs else "requests=0"

    def start_rest(arm, *extra):
        port = pick_port(37)
        start([sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(port),
               "--log", str(work / f"rest_{port}.log"), "--namespace", "db", "--table", "t",
               "--metadata-location", f"s3://{BUCKET}/{arm}/metadata.json", *extra],
              work / f"rest_{port}.out", f"REST catalog fixture on port {port}")
        return f"http://127.0.0.1:{port}"

    def scan(uri):
        return f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{uri}','db','t') AS t(id bigint)"

    def rp(url):
        return f"SELECT * FROM pgcolumnar.read_parquet('{url}') AS t(v int)"

    datadir = work / "data"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "epport", datadir, pick_port(38))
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
        r["allow"] = _scalar(dsn, "SELECT current_setting('pgcolumnar.objstore_allowed_endpoints')")

        # ---- the FDW validator ----
        def srv(name, endpoint):
            return (f"CREATE SERVER {name} FOREIGN DATA WRAPPER pgcolumnar_parquet "
                    f"OPTIONS (endpoint '{endpoint}', region 'us-east-1')")

        def um(server):
            return (f"CREATE USER MAPPING FOR postgres SERVER {server} OPTIONS "
                    f"(access_key_id '{AKID}', secret_access_key '{SECRET}')")

        def ft(server, arm):
            return (f"CREATE FOREIGN TABLE {arm}_t (v int) SERVER {server} "
                    f"OPTIONS (path 's3://{BUCKET}/{arm}/x.parquet')")

        def ftread(server, arm):
            _quiet(dsn, ft(server, arm))
            _quiet(dsn, f"SELECT * FROM {arm}_t")

        for arm, endpoint in (("k0", ep), ("k1", ep + "/")):
            _quiet(dsn, srv(arm, endpoint))
            _quiet(dsn, um(arm))
            r[arm] = f"{_refusal(dsn, [ft(arm, arm), f'SELECT * FROM {arm}_t'], DENIED)}; {wire(arm)}"

        def ctl(arm, endpoint):
            c = _refusal(dsn, srv(arm, endpoint), "-")
            _quiet(dsn, um(arm))
            _quiet(dsn, ft(arm, arm))
            r[arm] = f"{'accepted' if c == 'no error' else c}; {_seen(dsn, f'SELECT * FROM {arm}_t')}"

        ctl("k2", "http://ctl.invalid:443")
        ctl("k3", "http://ctl.invalid:65535/")
        ctl("k4", "http://ctl.invalid")
        # #2407's endpoint derived from the region has no port: read at 443.
        _quiet(dsn, "CREATE SERVER k5 FOREIGN DATA WRAPPER pgcolumnar_parquet "
                    "OPTIONS (region 'us-east-1')")
        _quiet(dsn, um("k5"))
        _quiet(dsn, ft("k5", "k5"))
        r["k5"] = _seen(dsn, "SELECT * FROM k5_t")
        # A leading zero is decimal: :010 is port 10, never octal 8.
        ctl("k6", "http://ctl.invalid:010")

        def create(arm, endpoint):
            got = _refusal(dsn, srv(arm, endpoint), OPT)
            _quiet(dsn, um(arm))
            ftread(arm, arm)
            r[arm] = f"{got}; {wire(arm)}"

        create("c1", ep + "junk")
        create("c2", f"http://{h}:8O")
        create("c3", f"http://{h}:0")
        create("c4", f"http://{h}:65536")
        create("c5", f"http://{h}:+{cap_port}")
        create("c6", ep + ".0/")
        create("c7", f"http://{h}:/")
        # An '@' only in the path does not switch the validator's port check off.
        create("c8", ep + "junk/a@b")
        # Hex is not a port: base 10 only.
        hexcap = f"0x{cap_port:x}"
        create("c9", f"http://{h}:{hexcap}")

        def alter(arm, endpoint):
            _quiet(dsn, srv(arm, ep))
            _quiet(dsn, um(arm))
            got = _refusal(dsn, f"ALTER SERVER {arm} OPTIONS (SET endpoint '{endpoint}')", OPT)
            ftread(arm, arm)
            r[arm] = f"{got}; {wire(arm)}"

        alter("a1", ep + "junk")
        alter("a2", f"http://{h}:8O")
        alter("a3", f"http://{h}:0")

        # ---- a server endpoint already in the catalog ----
        _quiet(dsn, srv("g1", ep))
        _quiet(dsn, um("g1"))
        _quiet(dsn, f"UPDATE pg_foreign_server SET srvoptions = ARRAY['endpoint={ep}junk', "
                    "'region=us-east-1'] WHERE srvname = 'g1'")
        _quiet(dsn, ft("g1", "g1"))
        r["g1"] = (f"{_refusal(dsn, 'SELECT * FROM g1_t', 'the server' + chr(39) + 's \"endpoint\" option has an invalid port')}"
                   f"; {wire('g1')}")

        # ---- the catalog's vended s3.endpoint ----
        vend = ["--vend-key", AKID, "--vend-secret", SECRET, "--vend-region", "us-east-1"]
        cat = start_rest("vd0", *vend, "--vend-endpoint", ep)
        r["vd0"] = f"{_refusal(dsn, scan(cat), DENIED)}; {wire('vd0')}"
        for arm, endpoint in (("vd1", ep + "junk"), ("vd2", f"http://{h}:8O"),
                              ("vd3", f"http://{h}:0")):
            cat = start_rest(arm, *vend, "--vend-endpoint", endpoint)
            r[arm] = (f"{_refusal(dsn, scan(cat), 'the catalog' + chr(39) + 's vended \"s3.endpoint\" has an invalid port')}"
                      f"; {wire(arm)}")

        # ---- the URL authorities ----
        _quiet(dsn, "CREATE TABLE src (v int) USING pgcolumnar")
        _quiet(dsn, "INSERT INTO src VALUES (1)")

        def xp(url):
            return f"SELECT pgcolumnar.export_parquet('src', '{url}')"

        r["u0"] = f"{_refusal(dsn, rp(ep + '/u0/x.parquet'), DENIED)}; {wire('u0')}"
        r["x0"] = f"{_refusal(dsn, xp(ep + '/x0/x.parquet'), DENIED)}; {wire('x0')}"
        r["r0"] = f"{_refusal(dsn, scan(ep + '/r0'), 'the REST catalog refused the request')}; {wire('r0')}"
        for arm, sql in (("u1", rp(f"{ep}junk/u1/x.parquet")),
                         ("u2", rp(f"http://{h}:65536/u2/x.parquet")),
                         ("u3", rp(f"http://{h}:0/u3/x.parquet")),
                         ("u4", rp(f"http://{h}:{hexcap}/u4/x.parquet")),
                         ("x1", xp(f"{ep}junk/x1/x.parquet")),
                         ("x2", xp(f"http://{h}:8O/x2/x.parquet")),
                         ("r1", scan(f"{ep}junk/r1")),
                         ("r2", scan(f"http://{h}:0/r2"))):
            r[arm] = f"{_refusal(dsn, sql, URLP)}; {wire(arm)}"

        # ---- the postmaster environment ----
        envc = {"AWS_ACCESS_KEY_ID": AKID, "AWS_SECRET_ACCESS_KEY": SECRET,
                "AWS_REGION": "us-east-1"}

        def s3(arm):
            return rp(f"s3://{BUCKET}/{arm}/x.parquet")

        restart(dict(envc, AWS_ENDPOINT_URL=ep))
        r["e0"] = f"{_refusal(dsn, s3('e0'), DENIED)}; {wire('e0')}"
        for arm, endpoint in (("e1", ep + "junk"), ("e2", f"http://{h}:8O"),
                              ("e3", f"http://{h}:0"), ("e4", f"http://{h}:65536/")):
            restart(dict(envc, AWS_ENDPOINT_URL=endpoint))
            r[arm] = (f"{_refusal(dsn, s3(arm), 'AWS_ENDPOINT_URL in the server environment has an invalid port')}"
                      f"; {wire(arm)}")
        # The port is refused before the region and credentials: none is set here.
        restart({"AWS_ENDPOINT_URL": ep + "junk"})
        r["e6"] = (f"{_refusal(dsn, s3('e6'), 'AWS_ENDPOINT_URL in the server environment has an invalid port')}"
                   f"; {wire('e6')}")
        # IPv6 literals are not supported (#1785): refused at read before and after.
        restart(dict(envc, AWS_ENDPOINT_URL=f"http://[::1]:{cap_port}"))
        r["e5"] = f"{_refusal(dsn, s3('e5'), 'invalid')}; {wire('e5')}"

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
    ("k0", "an endpoint at the capture's port reaches it", "28000; reached"),
    ("k1", "an endpoint with a trailing / reaches it", "28000; reached"),
    ("k2", "an endpoint at port 443 is accepted and read at port 443", "accepted; ctl.invalid:443"),
    ("k3", "an endpoint at port 65535 is accepted and read at port 65535", "accepted; ctl.invalid:65535"),
    ("k4", "an http endpoint with no port is accepted and read at port 80", "accepted; ctl.invalid:80"),
    ("k5", "an endpoint derived from the region has no port and is read at port 443",
     "s3.us-east-1.amazonaws.com:443"),
    ("k6", "an endpoint port with a leading zero is read in decimal", "accepted; ctl.invalid:10"),
    ("c1", "a server endpoint port with trailing junk is refused at CREATE (22023)", "22023; requests=0"),
    ("c2", "a server endpoint port with a letter O for a zero is refused at CREATE (22023)", "22023; requests=0"),
    ("c3", "a server endpoint port 0 is refused at CREATE (22023)", "22023; requests=0"),
    ("c4", "a server endpoint port 65536 is refused at CREATE (22023)", "22023; requests=0"),
    ("c5", "a server endpoint port with a sign is refused at CREATE (22023)", "22023; requests=0"),
    ("c6", "a server endpoint port with a non-letter tail is refused at CREATE (22023)", "22023; requests=0"),
    ("c7", "a server endpoint with an empty port is refused at CREATE (22023)", "22023; requests=0"),
    ("c8", "a server endpoint port with trailing junk and an @ only in its path is refused at CREATE (22023)",
     "22023; requests=0"),
    ("c9", "a server endpoint port written in hex is refused at CREATE (22023)", "22023; requests=0"),
    ("a1", "a server endpoint port with trailing junk is refused at ALTER (22023)", "22023; reached"),
    ("a2", "a server endpoint port with a letter O for a zero is refused at ALTER (22023)", "22023; reached"),
    ("a3", "a server endpoint port 0 is refused at ALTER (22023)", "22023; reached"),
    ("g1", "a stored server endpoint port with trailing junk is refused at read (22023)", "22023; requests=0"),
    ("vd0", "a vended s3.endpoint at the capture's port reaches it", "28000; reached"),
    ("vd1", "a vended s3.endpoint port with trailing junk is refused at read (22023)", "22023; requests=0"),
    ("vd2", "a vended s3.endpoint port with a letter O for a zero is refused at read (22023)", "22023; requests=0"),
    ("vd3", "a vended s3.endpoint port 0 is refused at read (22023)", "22023; requests=0"),
    ("u0", "a read_parquet URL at the capture's port reaches it", "28000; reached"),
    ("x0", "an export_parquet URL at the capture's port reaches it", "28000; reached"),
    ("r0", "an Iceberg REST catalog URI at the capture's port reaches it", "28000; reached"),
    ("u1", "a read_parquet URL port with trailing junk is refused (22023)", "22023; requests=0"),
    ("u2", "a read_parquet URL port 65536 is refused (22023)", "22023; requests=0"),
    ("u3", "a read_parquet URL port 0 is refused (22023)", "22023; requests=0"),
    ("u4", "a read_parquet URL port written in hex is refused (22023)", "22023; requests=0"),
    ("x1", "an export_parquet URL port with trailing junk is refused (22023)", "22023; requests=0"),
    ("x2", "an export_parquet URL port with a letter O for a zero is refused (22023)", "22023; requests=0"),
    ("r1", "an Iceberg REST catalog URI port with trailing junk is refused (22023)", "22023; requests=0"),
    ("r2", "an Iceberg REST catalog URI port 0 is refused (22023)", "22023; requests=0"),
    ("e0", "an AWS_ENDPOINT_URL at the capture's port reaches it", "28000; reached"),
    ("e1", "an AWS_ENDPOINT_URL port with trailing junk is refused at read (22023)", "22023; requests=0"),
    ("e2", "an AWS_ENDPOINT_URL port with a letter O for a zero is refused at read (22023)", "22023; requests=0"),
    ("e3", "an AWS_ENDPOINT_URL port 0 is refused at read (22023)", "22023; requests=0"),
    ("e4", "an AWS_ENDPOINT_URL port 65536 is refused at read (22023)", "22023; requests=0"),
    ("e6", "an AWS_ENDPOINT_URL port with trailing junk is refused before the missing region and credentials (22023)",
     "22023; requests=0"),
    ("e5", "an IPv6 literal AWS_ENDPOINT_URL is still refused before any request (22023)", "22023; requests=0"),
    ("survived", "backend still up and no backend died during the arms", "yes"),
]


@pytest.mark.parametrize("key,name,want", CHECKS, ids=[c[0] for c in CHECKS])
def test_endpoint_port_is_parsed_whole_by_every_source(epp, expect, key, name, want):
    if epp == "objstore":
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not in the pkglibdir",
                          name=name)
        return
    expect.text(epp[key], want, name)


def test_endpoint_port_suite_can_run_here(epp, expect):
    """The shell skips the whole suite under the first name; otherwise its premise."""
    if epp == "objstore":
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not in the pkglibdir",
                          name="the object-store module is not installed")
        return
    expect.text(epp["allow"], "127.0.0.1", "premise: the allow-list names 127.0.0.1 alone")
