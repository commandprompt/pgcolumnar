"""S3 credentials from a web identity token through STS (#2123 Part 2): the pytest
twin of `test/objstore_web_identity.sh`, every check by the shell's name.

With no static keys, an s3:// read may take its credentials from
AssumeRoleWithWebIdentity: the postmaster's AWS_WEB_IDENTITY_TOKEN_FILE and
AWS_ROLE_ARN, or a role_arn a superuser wrote into a user mapping. The rules, each
with an arm:

- The token travels only in a POST body, never in a URL, and appears in no error
  and nowhere in the server log, even at log_min_messages debug5.
- STS is HTTPS only, goes through pgcolumnar.objstore_allowed_endpoints, and
  defaults to sts.<region>.amazonaws.com (.amazonaws.com.cn for cn-*).
  AWS_STS_ENDPOINT and the token file come only from the environment.
- The reply is read by a size-capped extractor: an error reply, a 500, an
  oversized reply, a missing element and an entity reference are each refused,
  and a stalled STS can be cancelled.
- Credentials are cached per backend. A reply with no Expiration, or one already
  inside the 10-minute margin, is used once and not cached.
- Order: a mapping's role_arn, then the environment's static keys, then the
  environment's web identity. A mapping cannot carry both keys and role_arn.
- Only a superuser writes role_arn into a user mapping, and it is honoured only
  where the environment's identity may be used at all (allow_ambient). That check
  runs on every resolve, before the cache is consulted.

The STS endpoint is test/sts_stub_server.py over HTTPS with a test CA, trusted by
the postmaster through SSL_CERT_FILE. It logs every request it answers, token
included, so an arm counts requests and reads what was sent. The S3 endpoint is
test/objstore_http_server.py in SigV4 mode, accepting only the stub's keys with
its session token signed.

A PRIVATE CLUSTER, because the arms restart the postmaster with different AWS_*
environments. Every AWS_* variable of this process is removed before each start.
"""
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

TEST = pathlib.Path(__file__).resolve().parents[1]
BUCKET = "pgc-bucket"
STS_AKID = "ASIASTSSTUBKEY"
STS_SECRET = "sts-stub-secret"
STS_TOKEN = "pgc-sts-session-SENTINEL-2123"
ROLE_ENV = "arn:aws:iam::123456789012:role/pgc-env"
ROLE_ALICE = "arn:aws:iam::123456789012:role/pgc-alice"
RP = f"SELECT count(*) FROM pgcolumnar.read_parquet('s3://{BUCKET}/web/x.parquet') AS t(id int)"
CLEARED = ("SSL_CERT_FILE",)


def _pg_ctl(cluster, args, extra_env):
    """pg_ctl with every AWS_* (and SSL_CERT_FILE) of this process removed, then
    `extra_env` added. Dropped to postgres when running as root, as the harness does."""
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("AWS_") and k not in CLEARED}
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


def _module_installed(pg_config):
    try:
        lib = subprocess.run([pg_config, "--pkglibdir"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return False
    return (pathlib.Path(lib) / "pgcolumnar_objstore.so").is_file()


class _Res:
    """One statement's outcome: rows ("rows=N") or the SQLSTATE, with the whole
    error text kept for the arms that grep it."""

    def __init__(self, state, text, rows=None):
        self.state, self.text, self.rows = state, text, rows

    def __str__(self):
        return f"rows={self.rows}" if self.state is None else f"{self.state} {self.text.splitlines()[0]}"


def _run(dsn, stmts, role=None):
    """Runs `stmts` (all but the last for effect) in one session, after SET ROLE
    `role` when given. -> _Res of the last statement, or of the first refusal."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            if role:
                conn.execute(f"SET ROLE {role}")
            cur = None
            for st in stmts:
                cur = conn.execute(st)
            row = cur.fetchone() if cur is not None and cur.description is not None else None
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return _Res(query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__), "")
        return _Res(exc.sqlstate, _full_error(exc))
    return _Res(None, "", None if row is None else row[0])


def _quiet(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql)
    except psycopg.Error:
        pass


def _scalar(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return query_error(f"no value from {sql}") if row is None or row[0] is None else str(row[0])


@pytest.fixture(scope="module")
def wi(pgc_cluster):
    if not _module_installed(pgc_cluster.pg_config):
        yield "objstore"
        return
    if shutil.which("openssl") is None:
        yield "openssl"
        return
    from pgc_cluster import Cluster, await_ready, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-webid-"))
    os.chmod(work, 0o777)
    webid = f"pgc-webid-SENTINEL-2123-{os.getpid()}"
    procs = []

    def start(argv, out, what):
        procs.append(subprocess.Popen(argv, stdout=open(out, "w"), stderr=subprocess.STDOUT))
        await_ready(out, procs[-1], what)

    # ---- PKI: one CA, one leaf for 127.0.0.1 ----
    pki = work / "pki"
    pki.mkdir()

    def ossl(*a):
        subprocess.run(["openssl", *a], capture_output=True, check=True)

    ossl("genrsa", "-out", str(pki / "ca.key"), "2048")
    ossl("req", "-x509", "-new", "-key", str(pki / "ca.key"), "-subj", "/CN=pgc-test-sts-ca",
         "-days", "30", "-out", str(pki / "ca.pem"))
    ossl("genrsa", "-out", str(pki / "sts.key"), "2048")
    ossl("req", "-new", "-key", str(pki / "sts.key"), "-subj", "/CN=127.0.0.1",
         "-out", str(pki / "sts.csr"))
    (pki / "sts.ext").write_text("subjectAltName=IP:127.0.0.1,DNS:localhost,"
                                  "DNS:sts.us-east-1.amazonaws.com,DNS:sts.cn-north-1.amazonaws.com.cn\n")
    ossl("x509", "-req", "-in", str(pki / "sts.csr"), "-CA", str(pki / "ca.pem"),
         "-CAkey", str(pki / "ca.key"), "-CAcreateserial", "-days", "30",
         "-extfile", str(pki / "sts.ext"), "-out", str(pki / "sts.pem"))
    for f in pki.iterdir():
        f.chmod(0o644)
    pki.chmod(0o755)
    ca = str(pki / "ca.pem")

    # ---- the object, the S3 fixture and the token files ----
    # the object itself is written by the cluster, below, with export_parquet
    (work / "data" / BUCKET / "web").mkdir(parents=True)
    for d in (work / "data", work / "data" / BUCKET, work / "data" / BUCKET / "web"):
        d.chmod(0o777)
    obj = work / "data" / BUCKET / "web" / "x.parquet"
    s3log = work / "s3.log"
    s3port = pick_port(3)
    start([sys.executable, str(TEST / "objstore_http_server.py"), "--dir", str(work / "data"),
           "--port", str(s3port), "--log", str(s3log), "--sigv4-key", STS_AKID,
           "--sigv4-secret", STS_SECRET, "--sigv4-region", "us-east-1",
           "--sigv4-token", STS_TOKEN], work / "s3.out", f"S3 fixture on port {s3port}")
    s3ep = f"http://127.0.0.1:{s3port}"
    tokfile = work / "webid.token"
    tokfile.write_text(webid + "\n")
    (work / "empty.token").write_text("")
    for f in (tokfile, work / "empty.token"):
        f.chmod(0o644)

    stubs = {}
    port_slot = [4]

    def start_sts(name, *flags):
        port = pick_port(port_slot[0])
        port_slot[0] += 1
        log = work / f"sts_{name}.log"
        start([sys.executable, str(TEST / "sts_stub_server.py"), "--port", str(port),
               "--log", str(log), "--tls-cert", str(pki / "sts.pem"), "--tls-key", str(pki / "sts.key"),
               "--akid", STS_AKID, "--secret", STS_SECRET, "--token", STS_TOKEN, *flags],
              work / f"sts_{name}.out", f"STS stub {name} on port {port}")
        log.write_text("")
        log.chmod(0o666)
        stubs[name] = log
        return f"https://127.0.0.1:{port}"

    def calls(name):
        try:
            return sum(1 for ln in stubs[name].read_text().splitlines() if ln.strip())
        except OSError as exc:
            return query_error(f"the stub log is unreadable: {exc}")

    def first_req(name):
        try:
            line = stubs[name].read_text().splitlines()
        except OSError as exc:
            return query_error(f"the stub log is unreadable: {exc}")
        return json.loads(line[0]) if line else None

    def s3reqs():
        try:
            return sum(1 for ln in s3log.read_text().splitlines() if ln.strip())
        except OSError:
            return 0

    def leak(res):
        return int(webid in res.text or STS_TOKEN in res.text or STS_SECRET in res.text)

    datadir = work / "pgdata"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "webid", datadir, pick_port(2))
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

        def base(**extra):
            env = {"SSL_CERT_FILE": ca, "AWS_ENDPOINT_URL": s3ep, "AWS_REGION": "us-east-1",
                   "AWS_WEB_IDENTITY_TOKEN_FILE": str(tokfile), "AWS_ROLE_ARN": ROLE_ENV}
            env.update(extra)
            return {k: v for k, v in env.items() if v is not None}

        def webid_env(sts, **extra):
            restart(base(AWS_STS_ENDPOINT=sts, **extra))

        restart({})
        dsn = cluster.dsn()
        _quiet(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        _quiet(dsn, "CREATE TABLE wi_src (id int) USING pgcolumnar")
        _quiet(dsn, "INSERT INTO wi_src VALUES (1), (2), (3)")
        _quiet(dsn, f"SELECT pgcolumnar.export_parquet('wi_src', '{obj}')")
        r["object"] = _scalar(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{obj}') AS t(id int)")
        before = _crashes(log)

        # ---- the environment's web identity ----
        ok = start_sts("ok")
        webid_env(ok)
        res = _run(dsn, ["SET log_min_messages = debug5", RP])
        first = str(res.rows) if res.state is None else str(res)
        r["env"] = f"{first} sts={calls('ok')} s3={'reached' if s3reqs() > 0 else 'none'}"
        b = calls("ok")
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                two = " ".join(str(conn.execute(RP).fetchone()[0]) for _ in range(2))
        except psycopg.Error as exc:
            two = f"{exc.sqlstate} {str(exc).splitlines()[0]}"
        r["cached"] = f"{two}  new={calls('ok') - b}"
        req = first_req("ok")
        if req is None:
            r["post"] = "no-sts-call"
        else:
            sess = req.get("RoleSessionName", "")
            tok = req.get("WebIdentityToken")
            r["post"] = " ".join(str(x) for x in (
                req["method"], req["path"], req["content_type"], req.get("Action"),
                req.get("Version"), req.get("RoleArn"),
                "session=" + ("pgcolumnar-N" if re.fullmatch(r"pgcolumnar-[0-9]+", sess) else repr(sess)),
                "token=" + ("file" if tok == webid else repr(tok))))

        sess = start_sts("sess")
        webid_env(sess, AWS_ROLE_SESSION_NAME="pgc-sess-1")
        res = _run(dsn, [RP])
        req = first_req("sess")
        r["sess"] = f"{res} {req.get('RoleSessionName') if req else 'no-sts-call'}"
        bad = start_sts("badsess")
        webid_env(bad, AWS_ROLE_SESSION_NAME="bad name!")
        r["badsess"] = f"{_run(dsn, [RP]).state} sts={calls('badsess')}"

        plain = start_sts("plain")
        webid_env(plain.replace("https:", "http:"))
        res = _run(dsn, [RP])
        r["http"] = f"{res.state} {int('AWS_STS_ENDPOINT' in res.text)} sts={calls('plain')}"
        off = start_sts("offlist")
        webid_env(off.replace("127.0.0.1", "localhost"))
        r["offlist"] = f"{_run(dsn, [RP]).state} sts={calls('offlist')}"

        # whitespace or a control character would reach the request line, and a
        # userinfo refusal must name the variable, never echo the password (#2420)
        ep = start_sts("ep")
        ws = []
        for label, url in (("space", f"{ep}/a b"), ("tab", f"{ep}/a\tb"), ("del", f"{ep}/a\x7fb")):
            webid_env(url)
            res = _run(dsn, [RP])
            ws.append(f"{label}={res.state} {int('AWS_STS_ENDPOINT' in res.text)}")
        r["epws"] = f"{' '.join(ws)} sts={calls('ep')}"
        webid_env(ep.replace("127.0.0.1", "u:secretpw@127.0.0.1") + "/")
        res = _run(dsn, ["SET log_min_messages = debug5", RP])
        try:
            logn = sum(1 for ln in pathlib.Path(log).read_text(errors="replace").splitlines() if "secretpw" in ln)
        except OSError as exc:
            logn = query_error(f"the server log is unreadable: {exc}")
        r["epuser"] = (f"{res.state} {int('AWS_STS_ENDPOINT' in res.text)} err={int('secretpw' in res.text)} "
                       f"log={logn} sts={calls('ep')}")
        # an '@' in the path is not userinfo: only the authority can carry it (#2423 review)
        webid_env(f"{ep}/a@b")
        res = _run(dsn, [RP])
        r["epath"] = f"{f'rows={res.rows}' if res.state is None else res.state} sts={calls('ep')}"

        def default_host():
            res = _run(dsn, [RP])
            m = re.search(r"sts\.[a-z0-9.-]*:443", res.text)
            return f"{res.state} {m.group(0) if m else ''}"

        restart(base())
        r["default"] = default_host()
        restart(base(AWS_REGION="cn-north-1"))
        r["cn"] = default_host()

        # the default STS host end to end, and the STS endpoint in the cache key
        part = start_sts("part")
        restart(base(AWS_ENDPOINT_URL=None, AWS_REGION=None))
        pport = part.rsplit(":", 1)[1]
        for s in (f"CREATE SERVER sus FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '{s3ep}', region 'us-east-1')",
                  f"CREATE SERVER scn FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '{s3ep}', region 'cn-north-1')",
                  f"CREATE FOREIGN TABLE fus (id int) SERVER sus OPTIONS (path 's3://{BUCKET}/web/x.parquet')",
                  f"CREATE FOREIGN TABLE fcn (id int) SERVER scn OPTIONS (path 's3://{BUCKET}/web/x.parquet')"):
            _quiet(dsn, s)
        out = []
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                conn.execute("SET pgcolumnar.objstore_allowed_endpoints = "
                             "'127.0.0.1,sts.us-east-1.amazonaws.com,sts.cn-north-1.amazonaws.com.cn'")
                for host, table in (("sts.us-east-1.amazonaws.com", "fus"),
                                    ("sts.cn-north-1.amazonaws.com.cn", "fcn")):
                    conn.execute(f"SET pgcolumnar.objstore_debug_connect_to = '{host}:443=127.0.0.1:{pport}'")
                    try:
                        out.append(str(conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]))
                    except psycopg.Error as exc:
                        out.append(f"ERROR:  {exc.sqlstate}")
        except psycopg.Error as exc:
            out.append(query_error(str(exc).splitlines()[0]))
        r["part"] = f"{' '.join(out)} sts={calls('part')}"
        _quiet(dsn, f"CREATE SERVER sevil FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '{s3ep}', region 'evil.example/')")
        _quiet(dsn, f"CREATE FOREIGN TABLE fevil (id int) SERVER sevil OPTIONS (path 's3://{BUCKET}/web/x.parquet')")
        res = _run(dsn, ["SELECT count(*) FROM fevil"])
        r["region"] = f"{res.state} {int(bool(re.search(r'(?m)^HINT: .*AWS_STS_ENDPOINT', res.text)))}"

        dbg = ["SET log_min_messages = debug5", RP]
        err = start_sts("err", "--error",
                        "AccessDenied:Not authorized to perform sts:AssumeRoleWithWebIdentity")
        webid_env(err)
        res = _run(dsn, dbg)
        r["err"] = (f"{res.state} {'AccessDenied' if 'AccessDenied' in res.text else ''} "
                    f"sts={calls('err')} leak={leak(res)}")
        s500 = start_sts("s500", "--status500")
        webid_env(s500)
        res = _run(dsn, dbg)
        r["s500"] = f"{res.state} sts={calls('s500')} leak={leak(res)}"
        big = start_sts("big", "--oversize", "300000")
        webid_env(big)
        res = _run(dsn, dbg)
        r["big"] = f"{res.state} sts={calls('big')} leak={leak(res)}"
        nosess = start_sts("nosess", "--missing", "SessionToken")
        webid_env(nosess)
        r["nosess"] = f"{_run(dsn, [RP]).state} sts={calls('nosess')}"
        ent = start_sts("ent", "--entity")
        webid_env(ent)
        s3b = s3reqs()
        st = _run(dsn, [RP]).state
        r["ent"] = f"{st} sts={calls('ent')} s3={s3reqs() - s3b}"

        # ---- the extractor: one Credentials element, outside comments, CDATA
        # and Error (#2420). One stub serves a hand-written reply per arm, re-read
        # on every request. No reply carries an Expiration, so none is cached and
        # each read asks STS. The SigV4 fixture accepts only the real key.
        dyn_body = work / "dyn.body"
        dyn_status = work / "dyn.status"
        dyn_body.write_text("")
        dyn_body.chmod(0o644)
        dyn = start_sts("dyn", "--body-file", str(dyn_body), "--status-file", str(dyn_status))

        def creds(akid, secret, token):
            return (f"<Credentials><AccessKeyId>{akid}</AccessKeyId><SecretAccessKey>{secret}"
                    f"</SecretAccessKey><SessionToken>{token}</SessionToken></Credentials>")

        real = creds(STS_AKID, STS_SECRET, STS_TOKEN)
        decoy = creds("ASIADECOYKEY", "decoy-secret", "decoy-session")
        last_dyn = {}

        def dyn_read(inner, status=None):
            dyn_body.write_text('<?xml version="1.0" encoding="UTF-8"?><AssumeRoleWithWebIdentityResponse '
                                'xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleWithWebIdentityResult>'
                                f"{inner}</AssumeRoleWithWebIdentityResult><ResponseMetadata><RequestId>pgc-stub"
                                "</RequestId></ResponseMetadata></AssumeRoleWithWebIdentityResponse>")
            if status is None:
                dyn_status.unlink(missing_ok=True)
            else:
                dyn_status.write_text(f"{status}\n")
            s3b = s3reqs()
            res = _run(dsn, [RP])
            last_dyn["res"] = res
            return f"{res.rows if res.state is None else res.state} s3={s3reqs() - s3b}"

        webid_env(dyn)
        d = [dyn_read(x).split()[0] for x in (f"<!-- {decoy} -->{real}", f"<![CDATA[{decoy}]]>{real}",
                                               f"<Error><Code>Decoy</Code><Message>{decoy}</Message></Error>{real}")]
        r["decoys"] = f"comment={d[0]} cdata={d[1]} error={d[2]} sts={calls('dyn')}"
        r["emptycreds"] = dyn_read(f"<Credentials></Credentials><AccessKeyId>{STS_AKID}</AccessKeyId>"
                                   f"<SecretAccessKey>{STS_SECRET}</SecretAccessKey><SessionToken>{STS_TOKEN}</SessionToken>")
        r["dupelem"] = dyn_read(f"<Credentials><AccessKeyId>{STS_AKID}</AccessKeyId><AccessKeyId>ASIADECOYKEY</AccessKeyId>"
                                f"<SecretAccessKey>{STS_SECRET}</SecretAccessKey><SessionToken>{STS_TOKEN}</SessionToken></Credentials>")
        r["twocreds"] = dyn_read(real + decoy)
        r["openc"] = dyn_read(f"<!-- {decoy}")
        r["extra"] = dyn_read(f"<Credentials><AccessKeyId>{STS_AKID}</AccessKeyId><SecretAccessKey>{STS_SECRET}"
                              f"</SecretAccessKey><SessionToken>{STS_TOKEN}</SessionToken><Extra>x</Extra>"
                              "</Credentials>").split()[0]
        r["prefix"] = dyn_read(f"<CredentialsInfo>x</CredentialsInfo>{real}").split()[0]
        r["amp"] = dyn_read(creds("ASIASTS&amp;STUBKEY", STS_SECRET, STS_TOKEN))
        st = []
        for code in (204, 302):
            v = dyn_read(real, code).split()
            st.append(f"{code}={v[0]} {int(f'HTTP {code}' in last_dyn['res'].text)} {v[1]}")
        r["status"] = " ".join(st)

        def two_reads(name):
            try:
                with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                    out = [str(conn.execute(RP).fetchone()[0]) for _ in range(2)]
            except psycopg.Error as exc:
                return f"{exc.sqlstate} {str(exc).splitlines()[0]} sts={calls(name)}"
            return f"{out[0]} {out[1]}  sts={calls(name)}"

        noexp = start_sts("noexp", "--missing", "Expiration")
        webid_env(noexp)
        r["noexp"] = two_reads("noexp")
        short = start_sts("short", "--expires-in", "300")
        webid_env(short)
        r["short"] = two_reads("short")

        tok = start_sts("tok")
        for key, path in (("empty", work / "empty.token"), ("nofile", work / "no-such.token")):
            restart(base(AWS_WEB_IDENTITY_TOKEN_FILE=str(path), AWS_STS_ENDPOINT=tok))
            b = calls("tok")
            res = _run(dsn, [RP])
            r[key] = f"{res.state} {int('AWS_WEB_IDENTITY_TOKEN_FILE' in res.text)} sts={calls('tok') - b}"
        # A FIFO with no writer would block open(2) for good, past statement_timeout
        # and pg_terminate_backend. The read runs in a thread with a 15-second bound,
        # and the FIFO is then opened for writing so a wedged backend is freed.
        fifo = work / "fifo.token"
        os.mkfifo(fifo)
        os.chmod(fifo, 0o666)
        restart(base(AWS_WEB_IDENTITY_TOKEN_FILE=str(fifo), AWS_STS_ENDPOINT=tok))
        b = calls("tok")
        got = []
        th = threading.Thread(target=lambda: got.append(_run(dsn, [RP])), daemon=True)
        t0 = time.monotonic()
        th.start()
        th.join(15)
        ms = int((time.monotonic() - t0) * 1000)
        for _ in range(30):
            try:
                os.close(os.open(fifo, os.O_WRONLY | os.O_NONBLOCK))
            except OSError:
                pass
            if not th.is_alive():
                break
            th.join(0.1)
        fifo_v = "hung" if not got or ms >= 15000 else str(int("not a regular file" in got[0].text.split("\nDETAIL")[0]))
        restart(base(AWS_WEB_IDENTITY_TOKEN_FILE=str(work), AWS_STS_ENDPOINT=tok))
        res = _run(dsn, [RP])
        r["notreg"] = (f"fifo={fifo_v} {'fast' if ms < 10000 else f'{ms}ms'} dir={res.state} "
                       f"{int('not a regular file' in res.text)} sts={calls('tok') - b}")
        (work / "big.token").write_text("a" * 16385)
        (work / "edge.token").write_text("a" * 16384 + "\n")
        for f in ("big.token", "edge.token"):
            os.chmod(work / f, 0o644)
        restart(base(AWS_WEB_IDENTITY_TOKEN_FILE=str(work / "big.token"), AWS_STS_ENDPOINT=tok))
        b = calls("tok")
        big_v = f"{_run(dsn, [RP]).state} sts={calls('tok') - b}"
        restart(base(AWS_WEB_IDENTITY_TOKEN_FILE=str(work / "edge.token"), AWS_STS_ENDPOINT=tok))
        r["tokcap"] = f"{big_v} edge={_run(dsn, [RP])}"
        (work / "nul.token").write_bytes(b"pgc-webid\0tail\n")
        os.chmod(work / "nul.token", 0o644)
        restart(base(AWS_WEB_IDENTITY_TOKEN_FILE=str(work / "nul.token"), AWS_STS_ENDPOINT=tok))
        b = calls("tok")
        res = _run(dsn, [RP])
        first_line = res.text.split("\n")[0]
        r["nul"] = (f"{res.state} nul={int('NUL' in first_line)} empty={int('is empty' in first_line)} "
                    f"sts={calls('tok') - b}")
        restart(base(AWS_WEB_IDENTITY_TOKEN_FILE=None, AWS_STS_ENDPOINT=tok))
        b = calls("tok")
        r["noweb"] = f"{_run(dsn, [RP]).state} sts={calls('tok') - b}"
        webid_env(tok, AWS_ACCESS_KEY_ID="ENVSTATICKEY", AWS_SECRET_ACCESS_KEY="envstaticsecret")
        b = calls("tok")
        res = _run(dsn, [RP])
        r["static"] = f"{res.state} {int('was denied' in res.text)} sts={calls('tok') - b}"

        stall = start_sts("stall", "--stall", "30")
        webid_env(stall)
        t0 = time.monotonic()
        st = _run(dsn, ["SET statement_timeout = '2s'", RP]).state
        ms = int((time.monotonic() - t0) * 1000)
        r["stall"] = f"{st} {'under 10 s' if ms < 10000 else f'{ms} ms'}"

        # ---- user mappings ----
        mp = start_sts("map")
        webid_env(mp, AWS_ACCESS_KEY_ID="ENVSTATICKEY", AWS_SECRET_ACCESS_KEY="envstaticsecret")
        # one statement per call, so a refused role_arn leaves the rest in place
        for s in ("CREATE SERVER wis FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (region 'us-east-1')",
                  f"CREATE FOREIGN TABLE wft (id int) SERVER wis OPTIONS (path 's3://{BUCKET}/web/x.parquet')",
                  "CREATE ROLE alice", "CREATE ROLE bob", "CREATE ROLE carol", "CREATE ROLE dave",
                  "GRANT USAGE ON FOREIGN SERVER wis TO alice, bob, carol, dave",
                  "GRANT SELECT ON wft TO alice, bob, carol, dave",
                  "GRANT pg_read_server_files TO alice, bob, carol, dave",
                  f"CREATE USER MAPPING FOR alice SERVER wis OPTIONS (role_arn '{ROLE_ALICE}', credentials_required 'false')",
                  f"CREATE USER MAPPING FOR bob SERVER wis OPTIONS (role_arn '{ROLE_ALICE}')",
                  "CREATE USER MAPPING FOR dave SERVER wis"):
            _quiet(dsn, s)
        r["setup"] = _scalar(dsn, "SELECT (SELECT count(*) FROM pg_foreign_server WHERE srvname = 'wis') || ' ' || "
                                  "(SELECT count(*) FROM pg_class WHERE relname = 'wft') || ' ' || "
                                  "(SELECT count(*) FROM pg_roles WHERE rolname IN ('alice','bob','carol','dave'))")
        r["suwrite"] = _scalar(dsn, "SELECT count(*) FROM pg_user_mappings WHERE srvname = 'wis' "
                                    "AND umoptions::text LIKE '%role_arn%'")
        names_role = 'superuser may set "role_arn"'
        res = _run(dsn, [f"CREATE USER MAPPING FOR carol SERVER wis OPTIONS (role_arn '{ROLE_ALICE}')"], "carol")
        r["nscreate"] = f"{res.state} {int(names_role in res.text)}"
        # the premise owns its state: drop whatever carol's CREATE above left
        _quiet(dsn, "DROP USER MAPPING IF EXISTS FOR carol SERVER wis")
        _quiet(dsn, "CREATE USER MAPPING FOR carol SERVER wis OPTIONS (credentials_required 'false')")
        res = _run(dsn, ["ALTER USER MAPPING FOR carol SERVER wis OPTIONS (ADD region 'us-east-1')"], "carol")
        r["crfalse"] = f"{res.state} {int('credentials_required' in res.text)}"
        _quiet(dsn, "DROP USER MAPPING FOR carol SERVER wis")
        _quiet(dsn, "CREATE USER MAPPING FOR carol SERVER wis")
        res = _run(dsn, [f"ALTER USER MAPPING FOR carol SERVER wis OPTIONS (ADD role_arn '{ROLE_ALICE}')"], "carol")
        r["nsalter"] = f"{res.state} {int(names_role in res.text)}"
        _quiet(dsn, "DROP USER MAPPING FOR carol SERVER wis")
        r["bothc"] = str(_run(dsn, [f"CREATE USER MAPPING FOR carol SERVER wis OPTIONS (access_key_id 'K', "
                                    f"secret_access_key 'S', role_arn '{ROLE_ALICE}')"]).state)
        _quiet(dsn, "CREATE USER MAPPING FOR carol SERVER wis OPTIONS (access_key_id 'K', secret_access_key 'S')")
        r["botha"] = str(_run(dsn, [f"ALTER USER MAPPING FOR carol SERVER wis OPTIONS (ADD role_arn '{ROLE_ALICE}')"]).state)
        _quiet(dsn, "DROP USER MAPPING FOR carol SERVER wis")

        b = calls("map")
        res = _run(dsn, ["SELECT count(*) FROM wft"], "alice")
        lines = stubs["map"].read_text().splitlines()
        last = json.loads(lines[-1]).get("RoleArn") if len(lines) > b else None
        r["alice"] = f"{res} sts={calls('map') - b} {last}"
        b = calls("map")
        res = _run(dsn, ["SELECT count(*) FROM wft"], "bob")
        bobmap = _scalar(dsn, "SELECT count(*) FROM pg_user_mappings WHERE usename = 'bob' "
                              "AND array_to_string(umoptions, ',') LIKE '%role_arn=%'")
        r["bob"] = (f"{res.state} {int('credentials_required' in res.text)} "
                    f"sts={calls('map') - b} mapping={bobmap}")
        b = calls("map")
        out = []
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                for role in ("alice", "bob"):
                    conn.execute("RESET ROLE")
                    conn.execute(f"SET ROLE {role}")
                    try:
                        out.append(str(conn.execute("SELECT count(*) FROM wft").fetchone()[0]))
                    except psycopg.Error as exc:
                        out.append(f"ERROR:  {exc.sqlstate}")
        except psycopg.Error as exc:
            out.append(query_error(str(exc).splitlines()[0]))
        r["setrole"] = f"{' '.join(out)} sts={calls('map') - b}"

        # a superuser's UPDATE of pg_user_mapping bypasses the validator; the reader
        # refuses keys with role_arn at read time (#2420)
        for s in ("CREATE ROLE erin", "GRANT USAGE ON FOREIGN SERVER wis TO erin", "GRANT SELECT ON wft TO erin",
                  "GRANT pg_read_server_files TO erin",
                  f"CREATE USER MAPPING FOR erin SERVER wis OPTIONS (role_arn '{ROLE_ALICE}', credentials_required 'false')",
                  "UPDATE pg_user_mapping SET umoptions = umoptions || ARRAY['access_key_id=ERINKEY', "
                  "'secret_access_key=erinsecret'] WHERE umuser = 'erin'::regrole AND umserver = "
                  "(SELECT oid FROM pg_foreign_server WHERE srvname = 'wis')"):
            _quiet(dsn, s)
        b = calls("map")
        res = _run(dsn, ["SELECT count(*) FROM wft"], "erin")
        erinmap = _scalar(dsn, "SELECT count(*) FROM pg_user_mappings WHERE usename = 'erin' "
                               "AND umoptions::text LIKE '%access_key_id=%' AND umoptions::text LIKE '%role_arn=%'")
        r["umupdate"] = (f"{res.state} {int('sets both' in res.text.split(chr(10))[0])} "
                         f"sts={calls('map') - b} mapping={erinmap}")

        webid_env(mp)
        for key, role in (("su", None), ("nomap", "carol"), ("nokeys", "dave")):
            b = calls("map")
            res = _run(dsn, ["SELECT count(*) FROM wft"], role)
            r[key] = f"{res if role is None else res.state} sts={calls('map') - b}"
            if key == "su":
                b = calls("map")
                out = []
                try:
                    with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                        for role_sql in ("SET ROLE alice", "RESET ROLE"):
                            conn.execute(role_sql)
                            try:
                                out.append(str(conn.execute("SELECT count(*) FROM wft").fetchone()[0]))
                            except psycopg.Error as exc:
                                out.append(f"ERROR:  {exc.sqlstate}")
                except psycopg.Error as exc:
                    out.append(query_error(str(exc).splitlines()[0]))
                arns = ",".join(json.loads(ln)["RoleArn"]
                                for ln in stubs["map"].read_text().splitlines()[b:] if ln.strip())
                r["rolekey"] = f"{' '.join(out)} sts={calls('map') - b} {arns}"

        n = 0
        for opt in ("sts_endpoint", "web_identity_token_file", "token_file"):
            for sql in (f"CREATE SERVER x_{opt} FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS ({opt} 'v')",
                        f"CREATE USER MAPPING FOR carol SERVER wis OPTIONS ({opt} 'v')",
                        f"CREATE FOREIGN TABLE x_{opt} (id int) SERVER wis OPTIONS "
                        f"(path 's3://{BUCKET}/web/x.parquet', {opt} 'v')"):
                n += _run(dsn, [sql]).state == "HV00D"
        r["opts"] = f"refused={n}"

        try:
            text = pathlib.Path(log).read_text(errors="replace")
            r["log"] = str(int(webid in text) + int(STS_TOKEN in text) + int(STS_SECRET in text))
        except OSError as exc:
            r["log"] = query_error(f"the server log is unreadable: {exc}")
        after = _crashes(log)
        r["died"] = str(after - before) if isinstance(after, int) and isinstance(before, int) else str(after)
        yield r
    finally:
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        for p in procs:
            p.kill()
        shutil.rmtree(work, ignore_errors=True)


CHECKS = [
    ("object", "premise: the cluster wrote the three-row object the S3 fixture serves", "3"),
    ("env", "web identity from the environment reads the object, signed with the stub's keys and session token", "3 sts=1 s3=reached"),
    ("cached", "a second read in the same backend uses the cached credentials", "3 3  new=1"),
    ("post", "the STS request is a POST of AssumeRoleWithWebIdentity with the role, a pgcolumnar session name and the token in the body",
     "POST / application/x-www-form-urlencoded AssumeRoleWithWebIdentity 2011-06-15 arn:aws:iam::123456789012:role/pgc-env session=pgcolumnar-N token=file"),
    ("sess", "AWS_ROLE_SESSION_NAME names the session", "rows=3 pgc-sess-1"),
    ("badsess", "an AWS_ROLE_SESSION_NAME outside STS's pattern is refused before any STS call (22023)", "22023 sts=0"),
    ("http", "an http:// AWS_STS_ENDPOINT is refused, naming it, before any STS call (28000)", "28000 1 sts=0"),
    ("offlist", "an AWS_STS_ENDPOINT off the allow-list is refused before any STS call (42501)", "42501 sts=0"),
    ("epws", "whitespace or a control character in AWS_STS_ENDPOINT is refused, naming it, before any STS call (22023)",
     "space=22023 1 tab=22023 1 del=22023 1 sts=0"),
    ("epuser", "userinfo in AWS_STS_ENDPOINT is refused, naming the variable, and its password appears in no error and no server-log line (22023)",
     "22023 1 err=0 log=0 sts=0"),
    ("epath", "an @ in AWS_STS_ENDPOINT's path is not userinfo: the endpoint is used, and STS is asked", "rows=3 sts=1"),
    ("default", "with no AWS_STS_ENDPOINT, STS is sts.<region>.amazonaws.com, and the allow-list refuses it by name (42501)",
     "42501 sts.us-east-1.amazonaws.com:443"),
    ("cn", "for a cn- region the default STS host is under amazonaws.com.cn (42501)", "42501 sts.cn-north-1.amazonaws.com.cn:443"),
    ("part", "the default STS host is used, and the STS endpoint is part of the cache key: a cn- server in the same backend asks STS again",
     "3 ERROR:  28000 sts=2"),
    ("region", "a server region outside the AWS grammar is refused before the default STS host is built, and the hint names AWS_STS_ENDPOINT (22023)",
     "22023 1"),
    ("err", "an STS error reply is refused with its code and message, and the token appears in no error (28000)",
     "28000 AccessDenied sts=1 leak=0"),
    ("s500", "an STS 500 is refused, and the token appears in no error (28000)", "28000 sts=1 leak=0"),
    ("big", "an oversized STS reply is refused by the size cap, and the token appears in no error (54000)", "54000 sts=1 leak=0"),
    ("nosess", "a reply missing its SessionToken is refused (28000)", "28000 sts=1"),
    ("ent", "a reply whose access key id is an entity reference is not expanded: refused after asking STS, and nothing reaches S3 (28000)",
     "28000 sts=1 s3=0"),
    ("decoys", "a decoy Credentials block in a comment, in CDATA or inside an Error element, ahead of the real one, is passed over and the real one is used",
     "comment=3 cdata=3 error=3 sts=3"),
    ("emptycreds", "elements after an empty Credentials element are refused, and nothing reaches S3 (28000)", "28000 s3=0"),
    ("dupelem", "a Credentials element holding one element twice is refused, and nothing reaches S3 (28000)", "28000 s3=0"),
    ("twocreds", "a reply with two Credentials elements is refused, and nothing reaches S3 (28000)", "28000 s3=0"),
    ("openc", "a comment left open runs to the end of the reply, so a decoy inside it is never used, and nothing reaches S3 (28000)",
     "28000 s3=0"),
    ("extra", "an element STS may add inside the real Credentials element is ignored, and the read succeeds", "3"),
    ("prefix", "a longer element name that starts with Credentials is not the Credentials element, and the read succeeds", "3"),
    ("amp", "a reply value holding an escaped ampersand is refused, not decoded, and nothing reaches S3 (28000)", "28000 s3=0"),
    ("status", "an STS reply with a 2xx or 3xx status other than 200 is refused, naming the status, and nothing reaches S3 (28000)",
     "204=28000 1 s3=0 302=28000 1 s3=0"),
    ("noexp", "a reply with no Expiration is used and not cached: two reads ask STS twice", "3 3  sts=2"),
    ("short", "a reply already inside the 10-minute margin is used once per read, with no loop: two reads ask STS twice", "3 3  sts=2"),
    ("empty", "an empty token file is refused, naming AWS_WEB_IDENTITY_TOKEN_FILE, before any STS call (28000)", "28000 1 sts=0"),
    ("nofile", "a missing token file is refused, naming AWS_WEB_IDENTITY_TOKEN_FILE, before any STS call (28000)", "28000 1 sts=0"),
    ("nul", "a token file with an embedded NUL is refused with its own message, not as empty, before any STS call (28000)",
     "28000 nul=1 empty=0 sts=0"),
    ("noweb", "control: AWS_ROLE_ARN without a token file is not web identity, and the read is refused for lack of credentials (28000)",
     "28000 sts=0"),
    ("static", "control: the environment's static keys win over its web identity, so the fixture refuses them and STS is not asked",
     "28000 1 sts=0"),
    ("notreg", "a token file that is not a regular file, a FIFO or a directory, is refused at once, before any STS call (28000)",
     "fifo=1 fast dir=28000 1 sts=0"),
    ("tokcap", "a token over 16 kB is refused before any STS call (28000), and a 16 kB token with a trailing newline is read",
     "28000 sts=0 edge=rows=3"),
    ("stall", "a stalled STS is cancelled by statement_timeout long before the 30-second stall ends (57014, under 10 s)",
     "57014 under 10 s"),
    ("suwrite", "a superuser can write role_arn into a user mapping", "2"),
    ("nscreate", "a non-superuser cannot write role_arn into a user mapping at CREATE (42501, naming role_arn)", "42501 1"),
    ("crfalse", "premise: a non-superuser cannot alter a mapping a superuser marked credentials_required false at all (42501)", "42501 1"),
    ("nsalter", "a non-superuser cannot ADD role_arn to their own mapping (42501, naming role_arn)", "42501 1"),
    ("bothc", "a user mapping with both keys and role_arn is refused at CREATE (22023)", "22023"),
    ("botha", "a user mapping with both keys and role_arn is refused at ALTER (22023)", "22023"),
    ("alice", "a superuser-written role_arn with credentials_required false is used, and wins over the environment's static keys",
     "rows=3 sts=1 arn:aws:iam::123456789012:role/pgc-alice"),
    ("bob", "a superuser-written role_arn without credentials_required false is refused, naming credentials_required, before any STS call (28000)",
     "28000 1 sts=0 mapping=1"),
    ("setrole", "a role whose mapping may not use the environment's identity cannot use a role's cached credentials (28000)",
     "3 ERROR:  28000 sts=1"),
    ("umupdate", "a user mapping a catalog UPDATE gave both keys and role_arn is refused at read time, before any STS call (22023)",
     "22023 1 sts=0 mapping=1"),
    ("su", "the superuser with no mapping gets the environment's web identity", "rows=3 sts=1"),
    ("rolekey", "the role is part of the cache key: after a mapping's role_arn, the superuser in the same backend asks STS for the environment's role",
     "3 3 sts=2 arn:aws:iam::123456789012:role/pgc-alice,arn:aws:iam::123456789012:role/pgc-env"),
    ("nomap", "control: a non-superuser with USAGE and no mapping gets no web identity (28000)", "28000 sts=0"),
    ("nokeys", "control: a non-superuser whose mapping has no keys gets no web identity (28000)", "28000 sts=0"),
    ("opts", "control: sts_endpoint, web_identity_token_file and token_file are refused as server, mapping and table options", "refused=9"),
    ("log", "neither the web identity token, the session token nor the secret key appears in the server log, at debug5", "0"),
    ("died", "no backend died in this suite", "0"),
]

SKIPS = {
    "objstore": "the object-store module is not installed",
    "openssl": "openssl CLI is required to generate the fixture PKI",
}


@pytest.mark.parametrize("key,name,want", CHECKS, ids=[c[0] for c in CHECKS])
def test_web_identity_credentials_through_sts(wi, expect, key, name, want):
    if isinstance(wi, str):
        expect.cannot_run("MISSING_DEPENDENCY", SKIPS[wi], name=name)
        return
    expect.text(wi[key], want, name)


def test_web_identity_suite_can_run_here(wi, expect):
    """The shell skips the whole suite under one of these names."""
    if wi == "objstore":
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not in the pkglibdir",
                          name="the object-store module is not installed")
        return
    if wi == "openssl":
        expect.cannot_run("MISSING_DEPENDENCY", "the openssl CLI is not installed",
                          name="openssl CLI is required to generate the fixture PKI")
        return
    expect.text(wi["setup"], "1 1 4", "premise: the server, the table and the four roles exist")
