"""S3 endpoint derived from the region (#2123 Part 1): the pytest twin of
`test/objstore_region_endpoint.sh`, every check by the shell's name (#1341).

A server with a region and no endpoint (no `endpoint` option, no AWS_ENDPOINT_URL)
reads from https://s3.<region>.amazonaws.com, or .amazonaws.com.cn for cn-*. Only the
aws, aws-cn and aws-us-gov partitions are derived; a region of another partition is
refused by name (0A000), and a string that is not a region is refused before any host
is built (22023).

The derived host cannot be reached from a test, so the developer option
pgcolumnar.objstore_debug_connect_to = 'HOST:PORT=ADDR:PORT' changes the address
dialled and nothing else. The shell's fixture server (test/objstore_http_server.py)
serves a test-CA certificate for the derived names, accepts a signature for any region
(--sigv4-region ANY), and logs per signed request the Host header, the SNI name and the
scope's region (--hostlog), so each arm reads back what the client actually sent.

Every SET and the read run on one connection, and a failing SET ends the arm there, as
the shell's ON_ERROR_STOP does: no arm can fall through to the real host the hook was
meant to redirect. The no-match arms use an endpoint under .invalid, which never
resolves (RFC 2606).

A PRIVATE CLUSTER, because the postmaster is restarted with SSL_CERT_FILE and AWS_* in
its environment (the A4 precedence phases), which the shared cluster cannot do. It
starts with every AWS_* and SSL_CERT_* variable of this process removed.
"""
import os
import pathlib
import shutil
import subprocess
import sys
import time

import psycopg
import pytest

from pgc_vacuity import query_error

TEST = pathlib.Path(__file__).resolve().parents[1]
AKID, SECRET, BUCKET = "PGCTESTKEYID", "pgctest-secret-shhh", "pgc-bucket"
H_USE1 = "s3.us-east-1.amazonaws.com"
H_CNN1 = "s3.cn-north-1.amazonaws.com.cn"
H_GOV = "s3.us-gov-west-1.amazonaws.com"
H_EUW1 = "s3.eu-west-1.amazonaws.com"
LONG35 = "us-" + "a" * 30 + "-1"  # grammatical, so only the 32-character cap refuses it
LONG33 = "us-" + "a" * 28 + "-1"  # the cap's boundary: 33 characters refused (#2407)
LONG32 = "us-" + "a" * 27 + "-1"  # and 32 accepted
OTHER_PARTITIONS = [("iso", "us-iso-east-1"), ("isob", "us-isob-east-1"), ("isof", "us-isof-south-1"),
                    ("isoe", "eu-isoe-west-1"), ("eusc", "eusc-de-east-1")]
BAD_REGIONS = [("bad_host", "x.evil.example/"), ("bad_dot", "us-east-1.evil"), ("bad_upper", "US-EAST-1"),
               ("bad_space", "us-east-1 "), ("bad_az", "us-east-1a"), ("bad_long", LONG35), ("bad_long33", LONG33),
               ("bad_d3", "us-east-123"), ("bad_f1", "u-east-1"), ("bad_f5", "abcde-east-1"), ("bad_n1", "us-1")]
NOMATCH = ["pgc-nowhere.invalid:4430", "PGC-NOWHERE.INVALID:443", "pgc-nowhere.inval:443"]
BAD_HOOKS = ["a:1", "a=b:1", "a:1=b", "a:1=b:1,c:2=d:2", "a:x=b:1", "a:1=b:1 ", "a:70000=b:1"]
ALLOWED = "pgcolumnar.objstore_allowed_endpoints"
HOOK = "pgcolumnar.objstore_debug_connect_to"
CRASH = "terminated by signal"
HINT_NONE = ("To read from AWS S3, set the server's region option, or AWS_REGION or AWS_DEFAULT_REGION in the "
             "server environment. For any other S3 service, set its endpoint option, or AWS_ENDPOINT_URL.")
SERVERS = [  # table, server options, path (default s3://BUCKET/f.parquet)
    ("use1", "region 'us-east-1'", None),
    ("cnn1", "region 'cn-north-1'", None),
    ("gov", "region 'us-gov-west-1'", None),
    ("nowhere", "region 'us-east-1', endpoint 'https://pgc-nowhere.invalid'", None),
    ("cfgep", "region 'us-east-1', endpoint 'https://127.0.0.1:{A}'", None),
    ("scope", "region 'eu-west-1', endpoint 'https://s3.us-east-1.amazonaws.com'", None),
    ("dotted", "region 'us-east-1'", "s3://my.bucket/f.parquet"),
    ("dotcfg", "region 'us-east-1', endpoint 'https://s3.us-east-1.amazonaws.com'", "s3://my.bucket/f.parquet"),
    ("ok_long32", f"region '{LONG32}'", None),
    ("ok_d2", "region 'us-east-12'", None),
] + [(t, f"region '{r}'", None) for t, r in OTHER_PARTITIONS + BAD_REGIONS]


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _run(dsn, sets, sql):
    """The shell's run + outcome: `sets` then `sql` on one connection, stopping at the
    first error -> "<SQLSTATE> <message>", or "rows:<first column>"."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            for s in sets:
                conn.execute(s)
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(_message(exc))
        _run.hint = exc.diag.message_hint or ""
        return f"{exc.sqlstate} {exc.diag.message_primary}"
    return f"rows:{rows[0][0] if rows else ''}"


def _one(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return rows[0][0] if rows else query_error(f"no row from {sql}")


def _wait_up(dsn):
    for _ in range(30):
        if _one(dsn, "SELECT 1") == 1:
            return
        time.sleep(0.5)


def _lines(path, prefix):
    try:
        lines = pathlib.Path(path).read_text(errors="replace").splitlines()
    except OSError:
        return []
    return [l for l in lines if (prefix in l if prefix == CRASH else l.startswith(prefix))]


def _leak(dsn):
    """TopMemoryContext's growth over 5000 refused dotted-bucket reads, after 50 to
    warm the caches, in one session, as the shell's heredoc measures it."""
    loop = ("DO $$ BEGIN FOR i IN 1..{n} LOOP BEGIN PERFORM sum(a) FROM dotted; "
            "EXCEPTION WHEN invalid_parameter_value THEN NULL; END; END LOOP; END $$")
    top = "SELECT total_bytes FROM pg_backend_memory_contexts WHERE name = 'TopMemoryContext'"
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute("SET pgcolumnar.objstore_s3_addressing = 'virtual'")
            conn.execute(f"SET {ALLOWED} = '{H_USE1}'")
            conn.execute(loop.format(n=50))
            before = conn.execute(top).fetchone()[0]
            conn.execute(loop.format(n=5000))
            return conn.execute(top).fetchone()[0] - before
    except psycopg.Error as exc:
        return query_error(_message(exc))


def _echoes(dsn):
    """1 when the refused read's whole error (message, detail, hint, context) holds
    the marker, else 0, as the shell's grep over psql's verbose output."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(f"SET {ALLOWED} = '127.0.0.1'")
            conn.execute("SELECT sum(a) FROM envtab")
    except psycopg.Error as exc:
        d = exc.diag
        text = " ".join(x or "" for x in (str(exc), d.message_detail, d.message_hint, d.context))
        return 1 if "X-Injected" in text else 0
    return 0


def _secret(dsn, sets, sql):
    """-> (outcome, 1 when any part of the error holds the endpoint's password)."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            for s in sets:
                conn.execute(s)
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        d = exc.diag
        text = " ".join(x or "" for x in (str(exc), d.message_detail, d.message_hint, d.context))
        return f"{exc.sqlstate} {d.message_primary}", 1 if "secretpw" in text else 0
    return f"rows:{rows[0][0] if rows else ''}", 0


def allow(v):
    return f"SET {ALLOWED} = '{v}'"


def hook(v):
    return f"SET {HOOK} = '{v}'"


def _openssl(*args):
    return subprocess.run(["openssl"] + [str(a) for a in args], capture_output=True, text=True)


def _pki(pki):
    """The shell's PKI: one CA; "aws" names every derived host and 127.0.0.1, "nosan"
    names 127.0.0.1 only."""
    pki.mkdir()
    _openssl("genrsa", "-out", pki / "ca.key", "2048")
    _openssl("req", "-x509", "-new", "-key", pki / "ca.key", "-subj", "/CN=pgc-test-region-ca",
             "-days", "30", "-out", pki / "ca.pem")
    for name, san in [
            ("aws", f"DNS:{H_USE1},DNS:{H_EUW1},DNS:{H_CNN1},DNS:{H_GOV},DNS:{BUCKET}.{H_USE1},IP:127.0.0.1"),
            ("nosan", "IP:127.0.0.1")]:
        _openssl("genrsa", "-out", pki / f"{name}.key", "2048")
        _openssl("req", "-new", "-key", pki / f"{name}.key", "-subj", f"/CN={name}", "-out", pki / f"{name}.csr")
        (pki / f"{name}.ext").write_text(f"subjectAltName={san}\n")
        _openssl("x509", "-req", "-in", pki / f"{name}.csr", "-CA", pki / "ca.pem", "-CAkey", pki / "ca.key",
                 "-CAcreateserial", "-days", "30", "-extfile", pki / f"{name}.ext", "-out", pki / f"{name}.pem")
    for f in ("ca", "aws", "nosan"):
        if not (pki / f"{f}.pem").is_file() or (pki / f"{f}.pem").stat().st_size == 0:
            raise RuntimeError(f"PKI generation failed for {f}")

    def sans(name):
        return _openssl("x509", "-in", pki / f"{name}.pem", "-noout", "-ext", "subjectAltName").stdout
    # lines that name the host, as the shell's grep -c counts them
    return f"{sum(1 for l in sans('aws').splitlines() if H_USE1 in l)} " \
           f"{sum(1 for l in sans('nosan').splitlines() if 'amazonaws' in l)}"


def _write_parquet(path):
    w = subprocess.run(
        [sys.executable, "-c",
         "import sys, pyarrow as pa, pyarrow.parquet as pq\n"
         "pq.write_table(pa.table({'a': pa.array([1, 2, 3], pa.int64())}), sys.argv[1])", str(path)],
        capture_output=True, text=True)
    if w.returncode == 0:
        return None
    if "No module named 'pyarrow" in w.stderr:
        return ("MISSING_DEPENDENCY", "pyarrow is not installed")
    raise RuntimeError(f"writing {path} failed: {w.stderr.strip()}")


def _pg_ctl(cluster, args, extra_env):
    unset = [a for k in os.environ if k.startswith(("AWS_", "SSL_CERT_")) for a in ("-u", k)]
    cmd = ["env"] + unset + [f"{k}={v}" for k, v in extra_env.items()] + \
          [os.path.join(cluster.bindir, "pg_ctl")] + args
    if os.geteuid() == 0:
        cmd = ["runuser", "-u", "postgres", "--"] + cmd
    return subprocess.run(cmd, capture_output=True, text=True)


@pytest.fixture(scope="module")
def ore(pgc_cluster, server_dir):
    if shutil.which("openssl") is None:
        yield {"absent": ("MISSING_DEPENDENCY", "the openssl CLI is not installed"), "openssl": False}
        return
    work = server_dir
    (work / BUCKET).mkdir()
    wrote = _write_parquet(work / BUCKET / "f.parquet")
    if wrote is not None:
        yield {"absent": wrote, "openssl": True}
        return
    (work / "my.bucket").mkdir()
    shutil.copy(work / BUCKET / "f.parquet", work / "my.bucket" / "f.parquet")
    from pgc_cluster import Cluster, pick_port

    pki, reqlog, hostlog = work / "pki", str(work / "req.log"), work / "host.log"
    r = {"absent": None, "openssl": True, "pki premise": _pki(pki)}

    srvs, port = [], {}
    for slot, (name, extra) in enumerate([("aws", ["--virtual-host-base", H_USE1]), ("nosan", [])]):
        port[name] = pick_port(40 + slot)
        out = work / f"srv_{name}.out"
        srvs.append(subprocess.Popen(
            [sys.executable, str(TEST / "objstore_http_server.py"), "--dir", str(work),
             "--port", str(port[name]), "--log", reqlog,
             "--tls-cert", str(pki / f"{name}.pem"), "--tls-key", str(pki / f"{name}.key"),
             "--sigv4-key", AKID, "--sigv4-secret", SECRET, "--sigv4-region", "ANY",
             "--hostlog", str(hostlog)] + extra,
            stdout=open(out, "w"), stderr=subprocess.STDOUT))
        for _ in range(50):
            if out.is_file() and "READY" in out.read_text(errors="replace"):
                break
            time.sleep(0.1)
    r["servers up"] = sum(1 for n in port if "READY" in (work / f"srv_{n}.out").read_text(errors="replace"))
    A, N = port["aws"], port["nosan"]

    datadir = work / "data"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "ore", datadir, pick_port(39))
    dsn = cluster.dsn()

    def env_restart(**env):
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "fast", "-w", "stop"], {})
        started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], dict(
            {"SSL_CERT_FILE": str(pki / "ca.pem"), "AWS_ACCESS_KEY_ID": AKID, "AWS_SECRET_ACCESS_KEY": SECRET},
            **env))
        for _ in range(30):
            if started.returncode == 0 and _one(dsn, "SELECT 1") == 1:
                return
            time.sleep(0.5)
        raise RuntimeError(f"cluster did not come back after env restart: {started.stderr.strip()}")

    def arm(sets, tbl):
        """-> (outcome, handshakes during the arm, the host log's last line)."""
        hostlog.write_text("")
        hs0 = len(_lines(reqlog, "HANDSHAKE"))
        out = _run(dsn, sets, f"SELECT sum(a) FROM {tbl}")
        _wait_up(dsn)
        hosts = _lines(hostlog, "HOST ")
        return out, len(_lines(reqlog, "HANDSHAKE")) - hs0, hosts[-1] if hosts else ""

    def to_aws(host):
        return f"{host}:443=127.0.0.1:{A}"

    try:
        cluster.initdb()
        started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], {})
        if started.returncode != 0:
            raise RuntimeError(f"the private cluster did not start: {started.stderr}")
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        env_restart()
        crashes_before = len(_lines(log, CRASH))
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE SERVER s_none FOREIGN DATA WRAPPER pgcolumnar_parquet")
            for tbl, opts, path in SERVERS:
                c.execute(f"CREATE SERVER s_{tbl} FOREIGN DATA WRAPPER pgcolumnar_parquet "
                          f"OPTIONS ({opts.format(A=A)})")
                c.execute(f"CREATE FOREIGN TABLE {tbl} (a int8) SERVER s_{tbl} "
                          f"OPTIONS (path '{path or f's3://{BUCKET}/f.parquet'}')")
            c.execute(f"CREATE FOREIGN TABLE envtab (a int8) SERVER s_none "
                      f"OPTIONS (path 's3://{BUCKET}/f.parquet')")

        r["A1"] = arm([allow("127.0.0.1")], "use1")
        r["H1"] = arm([allow("127.0.0.1"), hook(to_aws(H_USE1))], "use1")
        r["A5 long32"] = arm([allow("127.0.0.1")], "ok_long32")
        r["A5 d2"] = arm([allow("127.0.0.1")], "ok_d2")
        r["A2"] = arm([allow(H_USE1), hook(to_aws(H_USE1))], "use1")
        r["A3 cn"] = arm([allow(H_CNN1), hook(to_aws(H_CNN1))], "cnn1")
        r["A3 gov"] = arm([allow(H_GOV), hook(to_aws(H_GOV))], "gov")
        for tbl, region in OTHER_PARTITIONS:
            r[f"A3 {region}"] = arm([allow("127.0.0.1")], tbl)
        for tbl, region in BAD_REGIONS:
            r[f"A5 {region}"] = arm([allow("127.0.0.1")], tbl)
        virt = "SET pgcolumnar.objstore_s3_addressing = 'virtual'"
        r["A6"] = arm([virt, allow(H_USE1), hook(to_aws(f"{BUCKET}.{H_USE1}"))], "use1")
        r["A6 dotted"] = arm([virt, allow(H_USE1), hook(to_aws(f"my.bucket.{H_USE1}"))], "dotted")
        r["A6 dotted path"] = arm(["SET pgcolumnar.objstore_s3_addressing = 'path'", allow(H_USE1),
                                   hook(to_aws(H_USE1))], "dotted")
        r["A6 dotted configured"] = arm([virt, allow(H_USE1), hook(to_aws(f"my.bucket.{H_USE1}"))], "dotcfg")
        r["A6 leak"] = _leak(dsn)
        r["A7"] = arm([allow(H_USE1), hook(to_aws(H_USE1))], "scope")
        r["H2"] = arm([allow(H_USE1), hook(f"{H_USE1}:443=127.0.0.1:{N}")], "use1")
        r["H3 control"] = arm([allow("pgc-nowhere.invalid"), hook(f"pgc-nowhere.invalid:443=127.0.0.1:{A}")],
                              "nowhere")
        for v in NOMATCH:
            r[f"H3 {v}"] = arm([allow("pgc-nowhere.invalid"), hook(f"{v}=127.0.0.1:{A}")], "nowhere")
        for v in BAD_HOOKS:
            r[f"H3 value {v}"] = _run(dsn, [], f"SET {HOOK} = '{v}'")
        r["H5 hidden"] = _one(dsn, f"SELECT current_setting('{HOOK}') = '' AND NOT EXISTS "
                                   f"(SELECT FROM pg_settings WHERE name = '{HOOK}')")
        _run(dsn, [], "CREATE ROLE region_plain LOGIN")
        r["H5 plain"] = _run(dsn.replace("user=postgres", "user=region_plain"), [], f"SET {HOOK} = 'a:1=b:2'")

        r["A4 server endpoint"] = arm([allow("127.0.0.1")], "cfgep")
        env_restart(AWS_ENDPOINT_URL=f"https://127.0.0.1:{A}", AWS_REGION="us-east-1")
        r["A4 env endpoint"] = arm([allow("127.0.0.1"), hook(to_aws(H_USE1))], "envtab")
        env_restart(AWS_REGION="eu-west-1", AWS_DEFAULT_REGION="us-gov-west-1")
        r["A4 server region"] = arm([allow(H_USE1), hook(to_aws(H_USE1))], "use1")
        r["A4 AWS_REGION"] = arm([allow(H_EUW1), hook(to_aws(H_EUW1))], "envtab")
        env_restart(AWS_DEFAULT_REGION="us-gov-west-1")
        r["A4 AWS_DEFAULT_REGION"] = arm([allow(H_GOV), hook(to_aws(H_GOV))], "envtab")
        env_restart()
        _run.hint = ""
        r["A4 none"] = arm([allow("127.0.0.1")], "envtab")
        r["A4 none hint"] = _run.hint
        env_restart(AWS_REGION="us-east-1\r\nX-Injected: [d1]")
        r["A4 ctl region"] = arm([allow("127.0.0.1")], "envtab") + (_echoes(dsn),)
        env_restart(AWS_DEFAULT_REGION="us-east-1\rX-Injected: [d2]")
        r["A4 ctl default"] = arm([allow("127.0.0.1")], "envtab") + (_echoes(dsn),)
        with psycopg.connect(dsn, autocommit=True) as c:
            for s in ("CREATE ROLE ep_reader", "GRANT USAGE ON FOREIGN SERVER s_none TO ep_reader",
                      "GRANT SELECT ON envtab TO ep_reader", "GRANT pg_read_server_files TO ep_reader",
                      "CREATE SERVER s_cfgui FOREIGN DATA WRAPPER pgcolumnar_parquet "
                      "OPTIONS (endpoint 'http://u:secretpw@127.0.0.1:1')",
                      f"CREATE FOREIGN TABLE cfgui (a int8) SERVER s_cfgui OPTIONS (path 's3://{BUCKET}/f.parquet')"):
                c.execute(s)
        env_restart(AWS_ENDPOINT_URL="http://u:secretpw@127.0.0.1:1", AWS_REGION="us-east-1")
        r["A4 userinfo env"] = _secret(dsn, ["SET ROLE ep_reader"], "SELECT sum(a) FROM envtab")
        r["A4 userinfo option"] = _secret(dsn, [], "SELECT sum(a) FROM cfgui")
        r["A4 userinfo log"] = pathlib.Path(log).read_text(errors="replace").count("secretpw")
        env_restart()
        r["A"], r["N"] = A, N
        r["crashes"] = len(_lines(log, CRASH)) - crashes_before
        yield r
    finally:
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        for s in srvs:
            s.terminate()
            s.wait()


def _declined(ore, expect):
    # PYARROW DECLINES, BY THE SHELL'S SKIP NAME, BEFORE ANYTHING ELSE (#2417). Its
    # absence used to reach cannot_run below, so every test recorded UNRUN and the run
    # ended INCOMPLETE on a box without pyarrow, where the shell skips the suite whole
    # and the run stays green. capability_sweep.sh's twins half found it.
    if expect.require_module("pyarrow", name="pyarrow is required to write the fixture") is None:
        return True
    if ore["absent"] is None:
        return False
    expect.cannot_run(*ore["absent"])
    return True


def _state(outcome):
    return outcome.split(" ", 1)[0]


def test_the_certificates_name_what_the_arms_need(ore, expect):
    """The shell skips the whole suite without pyarrow or the openssl CLI, under these
    names."""
    if expect.require_module("pyarrow", name="pyarrow is required to write the fixture") is None:
        return
    if not ore["openssl"]:
        expect.cannot_run(*ore["absent"], name="openssl CLI is required to generate the fixture PKI")
        return
    expect.text(ore["pki premise"], "1 0",
                "premise: the aws certificate names the derived hosts and the nosan one does not")


def test_both_tls_servers_are_up(ore, expect):
    if _declined(ore, expect):
        return
    expect.num(ore["servers up"], 2, "premise: both TLS servers are up")


def test_a_region_alone_names_the_derived_endpoint(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(ore["A1"][0], f'42501 columnar: endpoint "{H_USE1}:443" is not in {ALLOWED}',
                "A1: a server with only region 'us-east-1' is refused by the allow-list, "
                "naming s3.us-east-1.amazonaws.com:443")


def test_the_allow_list_runs_on_the_derived_host_before_the_hook(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _ = ore["H1"]
    expect.text(f"{out} hs:{hs}", f'42501 columnar: endpoint "{H_USE1}:443" is not in {ALLOWED} hs:0',
                "H1: with the hook set and the derived host not listed, the refusal still names the derived "
                "host, and nothing is dialled")


def test_a_listed_derived_endpoint_reads_the_rows(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(ore["A2"][0], "rows:6", "A2: listed and redirected, the read returns the rows")


def test_the_fixture_saw_the_derived_host_and_region(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(ore["A2"][2], f"HOST {H_USE1}:443 SNI {H_USE1} SCOPE us-east-1",
                "A2: the fixture saw Host s3.us-east-1.amazonaws.com, SNI s3.us-east-1.amazonaws.com and a "
                "scope signed for us-east-1")


def test_cn_north_1_reads_from_amazonaws_com_cn(ore, expect):
    if _declined(ore, expect):
        return
    out, _, host = ore["A3 cn"]
    expect.text(f"{out} {host}", f"rows:6 HOST {H_CNN1}:443 SNI {H_CNN1} SCOPE cn-north-1",
                "A3: cn-north-1 reads from s3.cn-north-1.amazonaws.com.cn, signed for cn-north-1")


def test_us_gov_west_1_reads_from_amazonaws_com(ore, expect):
    if _declined(ore, expect):
        return
    out, _, host = ore["A3 gov"]
    expect.text(f"{out} {host}", f"rows:6 HOST {H_GOV}:443 SNI {H_GOV} SCOPE us-gov-west-1",
                "A3: us-gov-west-1 reads from s3.us-gov-west-1.amazonaws.com, signed for us-gov-west-1")


@pytest.mark.parametrize("region", [r for _, r in OTHER_PARTITIONS])
def test_another_partition_is_refused_by_name(ore, expect, region):
    if _declined(ore, expect):
        return
    out, hs, _ = ore[f"A3 {region}"]
    expect.text(f"{out} hs:{hs}", f'0A000 columnar: no S3 endpoint can be derived for region "{region}" hs:0',
                f"A3: region {region}, of a partition with no derived endpoint, is refused 0A000 by name, "
                "and nothing is dialled")


@pytest.mark.parametrize("region", [r for _, r in BAD_REGIONS])
def test_a_string_that_is_not_a_region_builds_no_host(ore, expect, region):
    if _declined(ore, expect):
        return
    out, hs, _ = ore[f"A5 {region}"]
    expect.text(f"{out} hs:{hs}", f'22023 columnar: "{region}" is not an AWS region hs:0',
                f"A5: region '{region}' is refused 22023 before any host is built")


def test_a_32_character_region_passes_the_grammar(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _ = ore["A5 long32"]
    expect.text(f"{out} hs:{hs}",
                f'42501 columnar: endpoint "s3.{LONG32}.amazonaws.com:443" is not in {ALLOWED} hs:0',
                "A5: a 32-character region passes the grammar: the allow-list refuses s3.<it>.amazonaws.com:443")


def test_a_two_digit_region_number_passes_the_grammar(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _ = ore["A5 d2"]
    expect.text(f"{out} hs:{hs}",
                f'42501 columnar: endpoint "s3.us-east-12.amazonaws.com:443" is not in {ALLOWED} hs:0',
                "A5: a two-digit region number passes the grammar: the allow-list refuses "
                "s3.us-east-12.amazonaws.com:443")


def test_virtual_host_addressing_on_a_derived_endpoint(ore, expect):
    if _declined(ore, expect):
        return
    out, _, host = ore["A6"]
    expect.text(f"{out} {host}", f"rows:6 HOST {BUCKET}.{H_USE1}:443 SNI {BUCKET}.{H_USE1} SCOPE us-east-1",
                "A6: virtual-host addressing on the derived endpoint matches the allow-list entry "
                "s3.us-east-1.amazonaws.com and reads the rows from pgc-bucket.s3.us-east-1.amazonaws.com")


def test_a_dotted_bucket_is_refused_under_virtual_on_a_derived_endpoint(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _ = ore["A6 dotted"]
    expect.text(f"{out} hs:{hs}",
                '22023 columnar: bucket "my.bucket" has a dot, which virtual-host addressing on a derived '
                "endpoint cannot verify over TLS hs:0",
                "A6: under virtual-host addressing a bucket with a dot is refused 22023 on a derived endpoint, "
                "and nothing is dialled")


def test_a_dotted_bucket_reads_under_path_on_a_derived_endpoint(ore, expect):
    if _declined(ore, expect):
        return
    out, _, host = ore["A6 dotted path"]
    expect.text(f"{out} {host}", f"rows:6 HOST {H_USE1}:443 SNI {H_USE1} SCOPE us-east-1",
                "A6: under path addressing a bucket with a dot reads on a derived endpoint")


def test_a_dotted_bucket_on_a_configured_endpoint_is_not_refused(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _ = ore["A6 dotted configured"]
    expect.text(f"{_state(out)} hs:{hs}", "08006 hs:1",
                "A6: under virtual-host addressing a bucket with a dot on a configured endpoint is not refused: "
                "it goes on to TLS, which the fixture's certificate fails")


def test_the_dotted_bucket_refusal_does_not_leak(ore, expect):
    if _declined(ore, expect):
        return
    g = ore["A6 leak"]
    expect.text("yes" if isinstance(g, int) and g < 65536 else f"no (grew [{g}] bytes)", "yes",
                "A6: 5000 refused dotted-bucket reads grow TopMemoryContext by less than 64 kB")


def test_the_scope_region_is_the_region_whatever_the_host(ore, expect):
    if _declined(ore, expect):
        return
    out, _, host = ore["A7"]
    expect.text(f"{out} {host}", f"rows:6 HOST {H_USE1}:443 SNI {H_USE1} SCOPE eu-west-1",
                "A7: endpoint s3.us-east-1.amazonaws.com with region eu-west-1 is signed for eu-west-1")


def test_tls_verifies_the_derived_name_not_the_address(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _ = ore["H2"]
    expect.text(f"{_state(out)} hs:{hs}", "08006 hs:1",
                "H2: redirected to a certificate that names 127.0.0.1 but not the derived host, the read "
                "fails verification")


def test_the_hook_that_matches_redirects(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _ = ore["H3 control"]
    expect.text(f"{_state(out)} hs:{hs}", "08006 hs:1",
                "H3: control: the hook 'pgc-nowhere.invalid:443' matches and redirects the read, which fails "
                "verification there")


@pytest.mark.parametrize("v", NOMATCH)
def test_a_hook_that_does_not_match_exactly_does_not_redirect(ore, expect, v):
    if _declined(ore, expect):
        return
    out, hs, _ = ore[f"H3 {v}"]
    cut = out.split('": ', 1)[0] + '"' if '": ' in out else out
    expect.text(f"{cut} hs:{hs}", '08006 columnar: could not resolve "pgc-nowhere.invalid" hs:0',
                f"H3: hook '{v}' does not match pgc-nowhere.invalid:443, so the read is not redirected and "
                "fails to resolve")


@pytest.mark.parametrize("v", BAD_HOOKS)
def test_a_malformed_hook_value_is_refused(ore, expect, v):
    if _declined(ore, expect):
        return
    expect.text(ore[f"H3 value {v}"], f'22023 invalid value for parameter "{HOOK}": "{v}"',
                f"H3: the hook value '{v}' is refused 22023")


def test_the_hook_is_empty_by_default_and_hidden(ore, expect):
    if _declined(ore, expect):
        return
    v = ore["H5 hidden"]
    expect.text({True: "t", False: "f"}.get(v, v) if isinstance(v, bool) else v, "t", "H5: the hook is empty by default and hidden from SHOW ALL")


def test_a_role_that_is_not_a_superuser_cannot_set_the_hook(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(_state(ore["H5 plain"]), "42501", "H5: a role that is not a superuser cannot set the hook")


def _precedence(ore, key):
    out, _, host = ore[key]
    return f"{out} {host}"


def test_a_server_endpoint_wins_over_the_derived_one(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(_precedence(ore, "A4 server endpoint"), f"rows:6 HOST 127.0.0.1:{ore['A']} SNI - SCOPE us-east-1",
                "A4: a server endpoint wins over the derived one")


def test_aws_endpoint_url_wins_over_the_derived_endpoint(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(_precedence(ore, "A4 env endpoint"), f"rows:6 HOST 127.0.0.1:{ore['A']} SNI - SCOPE us-east-1",
                "A4: AWS_ENDPOINT_URL wins over the derived endpoint")


def test_the_server_region_wins_over_aws_region(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(_precedence(ore, "A4 server region"), f"rows:6 HOST {H_USE1}:443 SNI {H_USE1} SCOPE us-east-1",
                "A4: the server's region wins over AWS_REGION")


def test_aws_region_wins_over_aws_default_region(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(_precedence(ore, "A4 AWS_REGION"), f"rows:6 HOST {H_EUW1}:443 SNI {H_EUW1} SCOPE eu-west-1",
                "A4: AWS_REGION wins over AWS_DEFAULT_REGION")


def test_aws_default_region_alone_derives_the_endpoint(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(_precedence(ore, "A4 AWS_DEFAULT_REGION"), f"rows:6 HOST {H_GOV}:443 SNI {H_GOV} SCOPE us-gov-west-1",
                "A4: AWS_DEFAULT_REGION alone derives the endpoint")


def test_a_cr_or_lf_in_aws_region_is_refused_by_name(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _, echo = ore["A4 ctl region"]
    expect.text(f"{out} hs:{hs} echo:{echo}",
                "22023 columnar: AWS_REGION in the server environment may not contain CR or LF hs:0 echo:0",
                "A4: AWS_REGION with CR LF on a derived endpoint is refused by name before any host is built, and its value is not echoed")


def test_a_bare_cr_in_aws_default_region_is_refused_by_name(ore, expect):
    if _declined(ore, expect):
        return
    out, hs, _, echo = ore["A4 ctl default"]
    expect.text(f"{out} hs:{hs} echo:{echo}",
                "22023 columnar: AWS_DEFAULT_REGION in the server environment may not contain CR or LF hs:0 echo:0",
                "A4: AWS_DEFAULT_REGION with a bare CR on a derived endpoint is refused by name before any host is built, and its value is not echoed")


def test_endpoint_userinfo_is_refused_by_its_source_and_never_echoed(ore, expect):
    if _declined(ore, expect):
        return
    env, env_echo = ore["A4 userinfo env"]
    opt, opt_echo = ore["A4 userinfo option"]
    expect.text(env, "22023 columnar: the object-store endpoint from AWS_ENDPOINT_URL in the server environment "
                "carries userinfo, which is not supported",
                "A4: userinfo in AWS_ENDPOINT_URL is refused naming the variable, to a role that is not a superuser")
    expect.text(opt, '22023 columnar: the object-store endpoint from the server\'s "endpoint" option carries '
                "userinfo, which is not supported",
                "A4: userinfo in the server's endpoint option is refused naming the option")
    expect.text(f"client:{env_echo + opt_echo} log:{ore['A4 userinfo log']}", "client:0 log:0",
                "A4: and the endpoint's password is in no part of either error, nor in the server log")


def test_no_endpoint_and_no_region_is_refused_asking_for_either(ore, expect):
    if _declined(ore, expect):
        return
    expect.text(ore["A4 none"][0], f'28000 columnar: reading "s3://{BUCKET}/f.parquet" requires a region or '
                "an endpoint", "A4: with no endpoint and no region, the read is refused 28000 asking for either")
    expect.text(ore["A4 none hint"], HINT_NONE, "A4: and its hint names the region option, AWS_REGION, "
                "AWS_DEFAULT_REGION, the endpoint option and AWS_ENDPOINT_URL")


def test_no_backend_died_in_the_region_suite(ore, expect):
    if _declined(ore, expect):
        return
    expect.num(ore["crashes"], 0, "no backend died in this suite")
