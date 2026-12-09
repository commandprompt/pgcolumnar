"""Web identity credentials renewed at signing time (#2123 Part 3): the pytest twin
of `test/objstore_sts_renewal.sh`, every check by the shell's name.

Part 2 resolved credentials once per object. Here they are checked before every
signed request, so a read or a write that outlives its credentials renews them
partway through. The design was agreed on #2123 (12-06):

- Inside the 10-minute margin, a request first tries to renew. A failed renewal
  before the real expiry warns and signs with the current credentials, trying
  again no sooner than 30 seconds later. At or past the real expiry, renewal is
  mandatory, and a failure is 28000.
- A request that has started is never re-signed, and the cached signing key is
  dropped when the secret changes.
- A multipart abort signs with the current credentials and never renews.
- A handle keeps the allow_ambient answer from when it was opened.

The STS stub issues a new credential on every call and writes it, with its real
expiry, to a file the S3 fixture reads. The S3 fixture refuses a key past its
expiry with 403 ExpiredToken, logs which key signed each request, and sleeps
before each answer so a read outlasts a credential.

A PRIVATE CLUSTER, because the arms restart the postmaster with different AWS_*
environments. Every AWS_* variable of this process is removed before each start.
"""
import re
import json
import os
import pathlib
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
STS_AKID = "ASIARENEW"
STS_SECRET = "sts-renew-secret"
STS_TOKEN = "pgc-sts-renew-SENTINEL-2123"
ROLE_ENV = "arn:aws:iam::123456789012:role/pgc-env"
NROWS = 400000
RP = f"SELECT count(*) FROM pgcolumnar.read_parquet('s3://{BUCKET}/web/x.parquet') AS t(id int, v text)"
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


def _module_installed(pg_config):
    try:
        lib = subprocess.run([pg_config, "--pkglibdir"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return False
    return (pathlib.Path(lib) / "pgcolumnar_objstore.so").is_file()


class _Res:
    """One statement's outcome: rows ("rows=N") or the SQLSTATE and its whole text,
    with the notices the session received."""

    def __init__(self, state, text, rows=None, notices=()):
        self.state, self.text, self.rows, self.notices = state, text, rows, list(notices)

    def __str__(self):
        return f"rows={self.rows}" if self.state is None else f"{self.state} {self.text.splitlines()[0]}"


def _run(dsn, stmts):
    notices = []
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.add_notice_handler(lambda d: notices.append(f"{d.severity}: {d.message_primary}"))
            cur = None
            for st in stmts:
                cur = conn.execute(st)
            row = cur.fetchone() if cur is not None and cur.description is not None else None
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return _Res(query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__), "")
        d = exc.diag
        text = "\n".join(x or "" for x in (str(exc), d.message_primary, d.message_detail, d.message_hint))
        return _Res(exc.sqlstate, text, notices=notices)
    return _Res(None, "", None if row is None else row[0], notices)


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


def _lines(path):
    try:
        return [ln for ln in pathlib.Path(path).read_text().splitlines() if ln.strip()]
    except OSError:
        return []


@pytest.fixture(scope="module")
def sr(pgc_cluster):
    if not _module_installed(pgc_cluster.pg_config):
        yield "objstore"
        return
    if shutil.which("openssl") is None:
        yield "openssl"
        return
    from pgc_cluster import Cluster, await_ready, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-stsrenew-"))
    os.chmod(work, 0o777)
    webid = f"pgc-webid-renew-SENTINEL-2123-{os.getpid()}"
    procs = []
    slot = [3]

    def port():
        slot[0] += 1
        return pick_port(slot[0])

    def start(argv, out, what):
        procs.append(subprocess.Popen(argv, stdout=open(out, "w"), stderr=subprocess.STDOUT))
        await_ready(out, procs[-1], what)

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
    (pki / "sts.ext").write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\n")
    ossl("x509", "-req", "-in", str(pki / "sts.csr"), "-CA", str(pki / "ca.pem"),
         "-CAkey", str(pki / "ca.key"), "-CAcreateserial", "-days", "30",
         "-extfile", str(pki / "sts.ext"), "-out", str(pki / "sts.pem"))
    for f in pki.iterdir():
        f.chmod(0o644)
    pki.chmod(0o755)
    ca = str(pki / "ca.pem")

    data = work / "s3data"
    (data / BUCKET / "web").mkdir(parents=True)
    for d in (data, data / BUCKET, data / BUCKET / "web"):
        d.chmod(0o777)
    obj = data / BUCKET / "web" / "x.parquet"
    tokfile = work / "webid.token"
    tokfile.write_text(webid + "\n")
    tokfile.chmod(0o644)

    def start_s3(name, delay):
        # Every arm starts here. The previous arm's fixtures are done, so they
        # are stopped and their port slots reused: 27 arms of two fixtures each
        # do not fit in a worker's block of ports.
        while procs:
            old = procs.pop()
            old.kill()
            old.wait()
        slot[0] = 3
        creds, keys = work / f"creds_{name}", work / f"keys_{name}"
        for f in (creds, keys):
            f.write_text("")
            f.chmod(0o666)
        p = port()
        start([sys.executable, str(TEST / "objstore_http_server.py"), "--dir", str(data),
               "--port", str(p), "--log", str(work / f"s3_{name}.log"), "--sigv4-region", "us-east-1",
               "--sigv4-creds-file", str(creds), "--keylog", str(keys), "--delay-ms", str(delay)],
              work / f"s3_{name}.out", f"S3 fixture {name} on port {p}")
        return f"http://127.0.0.1:{p}"

    def start_sts(name, *flags):
        p = port()
        log = work / f"sts_{name}.log"
        start([sys.executable, str(TEST / "sts_stub_server.py"), "--port", str(p), "--log", str(log),
               "--tls-cert", str(pki / "sts.pem"), "--tls-key", str(pki / "sts.key"),
               "--akid", STS_AKID, "--secret", STS_SECRET, "--token", STS_TOKEN,
               "--creds-file", str(work / f"creds_{name}"), *flags],
              work / f"sts_{name}.out", f"STS stub {name} on port {p}")
        log.write_text("")
        log.chmod(0o666)
        return f"https://127.0.0.1:{p}"

    def calls(name):
        return len(_lines(work / f"sts_{name}.log"))

    def reqs(name):
        return len(_lines(work / f"keys_{name}"))

    def keys(name):
        seen = []
        for ln in _lines(work / f"keys_{name}"):
            k = ln.split("\t")[0]
            if k not in seen:
                seen.append(k)
        return ",".join(seen)

    def ok_or(res):
        return "ok" if res.state is None else str(res)

    datadir = work / "pgdata"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "stsrenew", datadir, pick_port(2))
    r = {}
    k1, k2 = f"{STS_AKID}1", f"{STS_AKID}2"
    try:
        cluster.initdb()
        with open(datadir / "postgresql.auto.conf", "a") as f:
            f.write("pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'\n")

        def restart(env):
            _pg_ctl(cluster, ["-D", str(datadir), "-m", "fast", "-w", "stop"], {})
            st = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], env)
            if st.returncode != 0:
                raise RuntimeError(f"the private cluster did not start: {st.stderr}")

        def webid_env(s3, sts, **extra):
            env = {"SSL_CERT_FILE": ca, "AWS_ENDPOINT_URL": s3, "AWS_REGION": "us-east-1",
                   "AWS_WEB_IDENTITY_TOKEN_FILE": str(tokfile), "AWS_ROLE_ARN": ROLE_ENV,
                   "AWS_STS_ENDPOINT": sts}
            env.update(extra)
            restart(env)

        restart({})
        dsn = cluster.dsn()
        before = _crashes(log)
        _quiet(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        _quiet(dsn, "CREATE TABLE sr_src (id int, v text) USING pgcolumnar")
        _quiet(dsn, f"INSERT INTO sr_src SELECT g, md5(g::text) FROM generate_series(1, {NROWS}) g")
        _quiet(dsn, f"SELECT pgcolumnar.export_parquet('sr_src', '{obj}')")
        r["object"] = _scalar(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{obj}') AS t(id int, v text)")

        # ---- the request count a read makes, with no delay ----
        s3, sts = start_s3("base", 0), start_sts("base")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        n = reqs("base")
        print(f"note: one read of the object is {n} signed requests")
        r["base"] = (f"{res} {'at least 4' if n >= 4 else n} "
                     f"keys={len([k for k in keys('base').split(',') if k])} sts={calls('base')}")

        # ---- renewed mid-object ----
        s3, sts = start_s3("renew", 500), start_sts("renew", "--expires-in", "602", "--stop-after", "3",
                                                    "--later-expires-in", "3600")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        r["renew"] = f"{res} sts={calls('renew')} keys={keys('renew')}"

        # ---- the token file is read again at renewal ----
        s3, sts = start_s3("rot", 500), start_sts("rot", "--expires-in", "602", "--stop-after", "3",
                                                  "--later-expires-in", "3600")
        webid_env(s3, sts)

        def rotate():
            for _ in range(100):
                if calls("rot") >= 1:
                    break
                time.sleep(0.1)
            tokfile.write_text(webid + "-rotated\n")

        th = threading.Thread(target=rotate)
        th.start()
        res = _run(dsn, [RP])
        th.join()
        sent = ",".join("rotated" if json.loads(ln).get("WebIdentityToken", "").endswith("-rotated")
                        else "first" for ln in _lines(work / "sts_rot.log"))
        r["rot"] = f"{res} {sent}"
        tokfile.write_text(webid + "\n")

        # ---- a failed renewal before the real expiry: warn and keep signing ----
        s3, sts = start_s3("adv", 500), start_sts("adv", "--expires-in", "602", "--stop-after", "602",
                                                  "--fail-after", "1")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        warns = sum(1 for m in res.notices if m.startswith("WARNING") and "AccessDenied" in m)
        r["adv"] = f"{res} warnings={warns} sts={calls('adv')} keys={keys('adv')}"

        # ---- a failed renewal at the real expiry is a refusal ----
        s3, sts = start_s3("mand", 500), start_sts("mand", "--expires-in", "4", "--stop-after", "4",
                                                   "--fail-after", "1")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        nreq = reqs("mand")
        r["mand"] = (f"{res.state} {int('AccessDenied' in res.text)} sts={calls('mand')} "
                     f"{'read first' if nreq >= 4 else f'only {nreq} requests first'}")

        # ---- a renewal at the real expiry that cannot reach STS ----
        s3, sts = start_s3("mandgone", 500), start_sts("mandgone", "--expires-in", "4", "--stop-after", "3600")
        webid_env(s3, sts)
        mg_stub = procs[-1]

        def stop_mg():
            for _ in range(100):
                if calls("mandgone") >= 1:
                    break
                time.sleep(0.1)
            mg_stub.kill()

        th = threading.Thread(target=stop_mg)
        th.start()
        res = _run(dsn, [RP])
        th.join()
        nreq = reqs("mandgone")
        r["mandgone"] = (f"{res.state} sts={calls('mandgone')} "
                         f"{'read first' if nreq >= 4 else f'only {nreq} requests first'}")

        # ---- static keys never ask STS ----
        s3 = start_s3("stat", 500)
        (work / "creds_stat").write_text(f"ENVSTATICKEY\tenvstaticsecret\t\t{int(time.time()) + 3600}\n")
        sts = start_sts("stat")
        webid_env(s3, sts, AWS_ACCESS_KEY_ID="ENVSTATICKEY", AWS_SECRET_ACCESS_KEY="envstaticsecret")
        res = _run(dsn, [RP])
        r["stat"] = f"{res} sts={calls('stat')} keys={keys('stat')}"

        # ---- an expiry already past is used once, not renewed on every request ----
        s3, sts = start_s3("past", 500), start_sts("past", "--expires-in", "-60", "--stop-after", "3600")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        r["past"] = f"{res} sts={calls('past')} keys={keys('past')}"

        # ---- an expiry thousands of years away is capped at 12 hours ----
        s3, sts = start_s3("cap", 0), start_sts("cap", "--expires-in", "249000000000", "--stop-after", "3600")
        webid_env(s3, sts)
        res = _run(dsn, ["SET client_min_messages = debug1", RP])
        lives = [int(m.group(1)) for n in res.notices
                 for m in [re.search(r"web identity credentials for role .* expire in (\d+) s", n)] if m]
        life = lives[0] if lives else None
        capped = life is not None and 43100 <= life <= 43200
        r["cap"] = (f"{'at most 12 hours' if capped else 'lifetime ' + (str(life) if life is not None else 'not reported')}"
                    f" sts={calls('cap')}")

        # ---- an abort never renews ----
        # The first part is held 9 s and the export cancelled at 8 s. The margin
        # crosses 4 s after the credential is issued, so the abort's DELETE comes
        # after the crossing, which the check reports from the fixture's logs.
        s3, sts = start_s3("abort", 0), start_sts("abort", "--expires-in", "604", "--stop-after", "604")
        webid_env(s3, sts)
        (data / "__part_delay__").write_text("9\n")
        res = _run(dsn, ["SET pgcolumnar.objstore_part_size = 1048576", "SET statement_timeout = '8s'",
                         f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/abort.parquet')"])
        time.sleep(10)
        (data / "__part_delay__").unlink(missing_ok=True)
        creds = _lines(work / "creds_abort")
        reqlines = _lines(work / "keys_abort")
        if creds and reqlines:
            issued = float(creds[0].split("\t")[3]) - 604
            late = "after the crossing" if float(reqlines[-1].split("\t")[1]) - issued > 4 else "before the crossing"
        else:
            late = "no requests"
        opened = len(_lines(data / "__open_uploads__"))
        deletes = sum(1 for ln in _lines(work / "s3_abort.log") if ln.startswith("DELETE "))
        r["abort"] = f"{res.state} {late} sts={calls('abort')} keys={keys('abort')} open={opened} delete={deletes}"

        # ---- an abort before the upload id arrives never renews either ----
        # The upload is created at once and its answer held 9 s, so the export is
        # cancelled at 8 s with no upload id; its cleanup lists and aborts through
        # handles it opens then, which must use the cached credential.
        s3, sts = start_s3("unans", 0), start_sts("unans", "--expires-in", "604", "--stop-after", "604")
        webid_env(s3, sts)
        (data / "__uploads_delay__").write_text("9\n")
        res = _run(dsn, ["SET pgcolumnar.objstore_part_size = 1048576", "SET statement_timeout = '8s'",
                         f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/unans.parquet')"])
        time.sleep(10)
        (data / "__uploads_delay__").unlink(missing_ok=True)
        creds = _lines(work / "creds_unans")
        reqlines = _lines(work / "keys_unans")
        if creds and reqlines:
            issued = float(creds[0].split("\t")[3]) - 604
            late = "after the crossing" if float(reqlines[-1].split("\t")[1]) - issued > 4 else "before the crossing"
        else:
            late = "no requests"
        opened = len(_lines(data / "__open_uploads__"))
        deletes = sum(1 for ln in _lines(work / "s3_unans.log") if ln.startswith("DELETE "))
        r["unans"] = f"{res.state} {late} sts={calls('unans')} keys={keys('unans')} open={opened} delete={deletes}"

        # ---- a multipart export renews partway through ----
        s3, sts = start_s3("mp", 0), start_sts("mp", "--expires-in", "602", "--stop-after", "3",
                                               "--later-expires-in", "3600")
        webid_env(s3, sts)
        (data / "__part_delay__").write_text("1\n")
        res = _run(dsn, ["SET pgcolumnar.objstore_part_size = 1048576",
                         f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/mp.parquet')"])
        (data / "__part_delay__").unlink(missing_ok=True)
        parts = sum(1 for ln in _lines(work / "s3_mp.log") if "partNumber=" in ln)
        back = _scalar(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{data / BUCKET / 'out' / 'mp.parquet'}') AS t(id int, v text)")
        r["mp"] = f"{ok_or(res)} sts={calls('mp')} keys={keys('mp')} parts={'at least 4' if parts >= 4 else parts} {back}"

        # ---- a handle keeps the allow_ambient answer it opened with (P3) ----
        s3, sts = start_s3("curs", 500), start_sts("curs", "--expires-in", "606", "--stop-after", "8",
                                                   "--later-expires-in", "3600")
        webid_env(s3, sts)
        for sql in ("DROP SERVER IF EXISTS srs CASCADE", "DROP ROLE IF EXISTS alice", "CREATE ROLE alice LOGIN",
                    f"CREATE SERVER srs FOREIGN DATA WRAPPER pgcolumnar_parquet OPTIONS (endpoint '{s3}', region 'us-east-1')",
                    "CREATE USER MAPPING FOR PUBLIC SERVER srs",
                    f"CREATE FOREIGN TABLE srft (id int, v text) SERVER srs OPTIONS (path 's3://{BUCKET}/web/x.parquet')",
                    "GRANT SELECT ON srft TO alice", "GRANT USAGE ON FOREIGN SERVER srs TO alice",
                    "GRANT pg_read_server_files TO alice"):
            _quiet(dsn, sql)
        r["alice"] = str(_run(dsn, ["SET ROLE alice", "SELECT count(*) FROM srft"]).state)
        (work / "keys_curs").write_text("")
        (work / "sts_curs.log").write_text("")
        try:
            with psycopg.connect(dsn, connect_timeout=10) as conn:
                with conn.cursor() as cur:
                    cur.execute("DECLARE c CURSOR FOR SELECT id FROM srft")
                    cur.execute("FETCH 1 FROM c")
                    got = len(cur.fetchall())
                    cur.execute("SELECT pg_sleep(5)")
                    cur.execute("SET LOCAL ROLE alice")
                    cur.execute("FETCH ALL FROM c")
                    got += len(cur.fetchall())
                conn.commit()
            errs = 0
        except psycopg.Error:
            errs, got = 1, 0
        r["curs"] = f"{errs} {got} sts={calls('curs')} keys={keys('curs')}"
        (work / "sts_curs.log").write_text("")
        r["curs2"] = f"{_run(dsn, ['SET ROLE alice', 'SELECT count(*) FROM srft']).state} sts={calls('curs')}"

        def opened():
            return len(_lines(data / "__open_uploads__"))

        def deletes(name):
            return sum(1 for ln in _lines(work / f"s3_{name}.log") if ln.startswith("DELETE "))

        # ---- a cancel during an advisory renewal is not swallowed ----
        s3, sts = start_s3("tmo", 500), start_sts("tmo", "--expires-in", "602", "--stop-after", "3600",
                                                  "--stall", "30", "--stall-after", "1")
        webid_env(s3, sts)
        t0 = time.monotonic()
        res = _run(dsn, ["SET statement_timeout = '6s'", RP])
        el = time.monotonic() - t0
        leaked = sum(1 for m in res.notices if "leaked to commit" in m)
        r["tmo"] = f"{res.state} {'within 12 s' if el <= 12 else f'{int(el)} s'} leaked={leaked}"

        # ---- an advisory renewal that cannot connect frees its handle ----
        s3, sts = start_s3("gone", 500), start_sts("gone", "--expires-in", "602", "--stop-after", "3600")
        webid_env(s3, sts)
        stub = procs[-1]

        def stop_stub():
            for _ in range(100):
                if calls("gone") >= 1:
                    break
                time.sleep(0.1)
            stub.kill()

        th = threading.Thread(target=stop_stub)
        th.start()
        res = _run(dsn, [RP])
        th.join()
        warns = sum(1 for m in res.notices if m.startswith("WARNING") and "could not renew" in m)
        leaked = sum(1 for m in res.notices if "leaked to commit" in m)
        r["gone"] = f"{res} warnings={warns} leaked={leaked}"

        # ---- an advisory renewal whose reply is over the size limit warns ----
        s3, sts = start_s3("big", 500), start_sts("big", "--expires-in", "602", "--stop-after", "602",
                                                  "--oversize", "70000", "--oversize-after", "1")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        warns = sum(1 for m in res.notices if m.startswith("WARNING") and "could not renew" in m)
        r["big"] = f"{res} warnings={warns} sts={calls('big')} keys={keys('big')}"

        # ---- an advisory failure is tried again after 30 s ----
        s3, sts = start_s3("retry", 2500), start_sts("retry", "--expires-in", "602", "--stop-after", "602",
                                                     "--fail-after", "1")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        warns = sum(1 for m in res.notices if m.startswith("WARNING") and "AccessDenied" in m)
        r["retry"] = f"{res} warnings={warns} sts={calls('retry')}"

        # ---- a credential renewed inside the margin waits 30 s before the next try ----
        s3, sts = start_s3("short", 500), start_sts("short", "--expires-in", "4", "--stop-after", "4")
        webid_env(s3, sts)
        res = _run(dsn, [RP])
        n = calls("short")
        r["short"] = f"{res} {'at most 4 STS calls' if n <= 4 else f'sts={n}'}"

        # ---- the cancelled export's abort past the real expiry ----
        s3, sts = start_s3("abp", 0), start_sts("abp", "--expires-in", "4", "--stop-after", "3600")
        webid_env(s3, sts)
        (data / "__part_delay__").write_text("9\n")
        res = _run(dsn, ["SET pgcolumnar.objstore_part_size = 1048576", "SET statement_timeout = '8s'",
                         f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/abp.parquet')"])
        time.sleep(10)
        (data / "__part_delay__").unlink(missing_ok=True)
        r["abp"] = f"{res.state} sts={calls('abp')} keys={keys('abp')} delete={deletes('abp')}"

        # ---- cleanup before the upload id, with an uncached credential ----
        s3, sts = start_s3("unc", 0), start_sts("unc", "--expires-in", "30", "--stop-after", "3600")
        webid_env(s3, sts)
        (data / "__uploads_delay__").write_text("9\n")
        res = _run(dsn, ["SET pgcolumnar.objstore_part_size = 1048576", "SET statement_timeout = '8s'",
                         f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/unc.parquet')"])
        time.sleep(10)
        (data / "__uploads_delay__").unlink(missing_ok=True)
        r["unc"] = f"{res.state} sts={calls('unc')} keys={keys('unc')} open={opened()} delete={deletes('unc')}"

        # ---- that cleanup is bounded even when STS stalls ----
        s3, sts = start_s3("stl", 0), start_sts("stl", "--expires-in", "30", "--stop-after", "3600",
                                                "--stall", "40", "--stall-after", "1")
        webid_env(s3, sts)
        (data / "__uploads_delay__").write_text("9\n")
        t0 = time.monotonic()
        res = _run(dsn, ["SET pgcolumnar.objstore_part_size = 1048576", "SET statement_timeout = '8s'",
                         f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/stl.parquet')"])
        el = time.monotonic() - t0
        time.sleep(3)
        (data / "__uploads_delay__").unlink(missing_ok=True)
        r["stl"] = f"{res.state} {'within 20 s' if el <= 20 else f'{int(el)} s'} sts={calls('stl')} open={opened()}"

        # ---- renewal comes back on after a cleanup ----
        s3, sts = start_s3("depth", 0), start_sts("depth", "--expires-in", "604", "--stop-after", "3600",
                                                  "--later-expires-in", "3600")
        webid_env(s3, sts)
        (data / "__uploads_delay__").write_text("9\n")
        cancels, rows = 0, None
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                conn.execute("SET pgcolumnar.objstore_part_size = 1048576")
                conn.execute("SET statement_timeout = '8s'")
                try:
                    conn.execute(f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/depth.parquet')")
                except psycopg.Error as exc:
                    cancels = int(exc.sqlstate == "57014")
                conn.execute("RESET statement_timeout")
                conn.execute("SELECT pg_sleep(3)")
                rows = conn.execute(RP).fetchone()[0]
        except psycopg.Error as exc:
            rows = exc.sqlstate
        (data / "__uploads_delay__").unlink(missing_ok=True)
        r["depth"] = f"{cancels} {rows} sts={calls('depth')}"

        # ---- a backend terminated mid-upload aborts it at exit, without STS ----
        s3, sts = start_s3("term", 0), start_sts("term", "--expires-in", "604", "--stop-after", "3600")
        webid_env(s3, sts)
        (data / "__part_delay__").write_text("9\n")

        def doomed():
            _run(dsn, ["SET application_name = 'sr_term'", "SET pgcolumnar.objstore_part_size = 1048576",
                       f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/term.parquet')"])

        th = threading.Thread(target=doomed)
        th.start()
        time.sleep(6)
        killed = _scalar(dsn, "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
                              "WHERE application_name = 'sr_term'")
        th.join(60)
        time.sleep(5)
        (data / "__part_delay__").unlink(missing_ok=True)
        r["term"] = (f"killed={killed} sts={calls('term')} keys={keys('term')} open={opened()} "
                     f"delete={deletes('term')}")

        # ---- a parallel export calls STS once per backend ----
        s3, sts = start_s3("par", 0), start_sts("par", "--expires-in", "3600", "--stop-after", "3600")
        webid_env(s3, sts)
        res = _run(dsn, [f"SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://{BUCKET}/out/par', 4)"])
        pardir = data / BUCKET / "out" / "par"
        files = len(list(pardir.glob("*.parquet"))) if pardir.is_dir() else 0
        n = calls("par")
        r["par"] = f"{res} {'one call per backend' if n == files + 1 else f'sts={n} files={files}'}"

        # ---- a cancelled parallel export's upload listing asks STS nothing ----
        s3, sts = start_s3("parc", 0), start_sts("parc", "--expires-in", "30", "--stop-after", "3600")
        webid_env(s3, sts)
        (data / "__put_delay__").write_text("30\n")
        got = {}

        def parc():
            got["res"] = _run(dsn, ["SET statement_timeout = '7s'",
                                    f"SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://{BUCKET}/out/parc', 4)"])

        th = threading.Thread(target=parc)
        th.start()
        time.sleep(5)
        n1 = calls("parc")
        th.join(120)
        n2 = calls("parc")
        s3log = _lines(work / "s3_parc.log")
        dels = sum(1 for ln in s3log if ln.startswith("DELETE "))
        lists = sum(1 for ln in s3log if ln.startswith("GET ") and "uploads" in ln)
        time.sleep(25)
        (data / "__put_delay__").unlink(missing_ok=True)
        r["parc"] = (f"{got['res'].state if 'res' in got else 'no result'} "
                     f"STS calls beyond the DELETEs={n2 - n1 - dels} listings={lists}")

        # ---- a later cleanup in the same session never reuses a freed sink handle ----
        s3, sts = start_s3("sticky", 0), start_sts("sticky", "--expires-in", "30", "--stop-after", "3600")
        webid_env(s3, sts)
        (data / "__uploads_delay__").write_text("9\n")
        states, first_done = [], threading.Event()

        def sticky():
            try:
                with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                    conn.execute("SET pgcolumnar.objstore_part_size = 1048576")
                    for timeout, sql in (
                            ("8s", f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/sticky1.parquet')"),
                            ("30s", "SELECT pg_sleep(6)"),
                            ("7s", f"SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://{BUCKET}/out/sticky2', 4)")):
                        if timeout == "7s":     # one PUT per worker, held by the fixture
                            conn.execute("RESET pgcolumnar.objstore_part_size")
                        conn.execute(f"SET statement_timeout = '{timeout}'")
                        try:
                            conn.execute(sql)
                        except psycopg.Error as exc:
                            states.append(exc.sqlstate or type(exc).__name__)
                        first_done.set()
            except psycopg.Error as exc:
                states.append(exc.sqlstate or type(exc).__name__)
            first_done.set()

        def listings():
            return sum(1 for ln in _lines(work / "s3_sticky.log") if ln.startswith("GET ") and "uploads" in ln)

        th = threading.Thread(target=sticky)
        th.start()
        first_done.wait(30)
        (data / "__uploads_delay__").unlink(missing_ok=True)
        l1 = listings()
        (data / "__put_delay__").write_text("30\n")
        th.join(120)
        l2 = listings()
        time.sleep(25)
        (data / "__put_delay__").unlink(missing_ok=True)
        r["sticky"] = f"{' '.join(states)} listings in the second={l2 - l1}"

        # ---- a cleanup listing that fails still clears its source (#2436) ----
        s3, sts = start_s3("srcerr", 0), start_sts("srcerr", "--expires-in", "30", "--stop-after", "3600")
        webid_env(s3, sts)
        (data / "__uploads_delay__").write_text("9\n")
        (data / "__list_uploads_status__").write_text("500\n")
        states, first_done = [], threading.Event()

        def srcerr():
            try:
                with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
                    conn.execute("SET pgcolumnar.objstore_part_size = 1048576")
                    for timeout, sql in (
                            ("8s", f"SELECT pgcolumnar.export_parquet('sr_src', 's3://{BUCKET}/out/srcerr1.parquet')"),
                            ("30s", "SELECT pg_sleep(6)"),
                            ("7s", f"SELECT pgcolumnar.parallel_export_parquet('sr_src', 's3://{BUCKET}/out/srcerr2', 4)")):
                        if timeout == "7s":     # one PUT per worker, held by the fixture
                            conn.execute("RESET pgcolumnar.objstore_part_size")
                        conn.execute(f"SET statement_timeout = '{timeout}'")
                        try:
                            conn.execute(sql)
                        except psycopg.Error as exc:
                            states.append(exc.sqlstate or type(exc).__name__)
                        first_done.set()
            except psycopg.Error as exc:
                states.append(exc.sqlstate or type(exc).__name__)
            first_done.set()

        def err_listings():
            return sum(1 for ln in _lines(work / "s3_srcerr.log") if ln.startswith("GET ") and "uploads" in ln)

        th = threading.Thread(target=srcerr)
        th.start()
        first_done.wait(30)
        (data / "__uploads_delay__").unlink(missing_ok=True)
        (data / "__list_uploads_status__").unlink(missing_ok=True)
        l1 = err_listings()
        (data / "__put_delay__").write_text("30\n")
        th.join(120)
        l2 = err_listings()
        time.sleep(25)
        (data / "__put_delay__").unlink(missing_ok=True)
        r["srcerr"] = f"{' '.join(states)} first listings={l1} listings in the second={l2 - l1}"

        after = _crashes(log)
        r["died"] = str(after - before) if isinstance(after, int) and isinstance(before, int) else str(after)
        yield r
    finally:
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        for p in procs:
            p.kill()
        shutil.rmtree(work, ignore_errors=True)


CHECKS = [
    ("object", "premise: the cluster wrote the object the S3 fixture serves", "400000"),
    ("base", "premise: a read of the object signs at least 4 requests with one credential",
     "rows=400000 at least 4 keys=1 sts=1"),
    ("renew", "a read that outlasts its credential renews it partway through, and every request signs with an accepted key",
     "rows=400000 sts=2 keys=ASIARENEW1,ASIARENEW2"),
    ("rot", "a token rotated during a read is the one the renewal sends", "rows=400000 first,rotated"),
    ("adv", "a renewal that fails while the credential is still valid warns, keeps signing with it, and does not retry within 30 s",
     "rows=400000 warnings=1 sts=2 keys=ASIARENEW1"),
    ("mand", "a renewal that fails at the real expiry refuses the read with the STS code, after its first requests (28000)",
     "28000 1 sts=2 read first"),
    ("stat", "control: a slow read with static keys asks STS nothing", "rows=400000 sts=0 keys=ENVSTATICKEY"),
    ("past", "a credential STS issues already past its expiry signs the read, and STS is not asked again for each request",
     "rows=400000 sts=1 keys=ASIARENEW1"),
    ("cap", "a credential STS says expires thousands of years away is trusted for at most 12 hours",
     "at most 12 hours sts=1"),
    ("abort", "a cancelled export's abort signs with the current credential past the margin and asks STS nothing",
     "57014 after the crossing sts=1 keys=ASIARENEW1 open=0 delete=1"),
    ("unans", "an export cancelled before its upload id arrives cleans up with the cached credential past the margin and asks STS nothing",
     "57014 after the crossing sts=1 keys=ASIARENEW1 open=0 delete=1"),
    ("mp", "a multipart export that outlasts its credential renews it between parts, and the object is whole",
     "ok sts=2 keys=ASIARENEW1,ASIARENEW2 parts=at least 4 400000"),
    ("alice", "premise: alice, with pg_read_server_files, may not use the server's identity on her own (28000)", "28000"),
    ("curs", "a cursor's handle renews for the role it opened with after SET ROLE, and its FETCHes complete",
     "0 400000 sts=2 keys=ASIARENEW1,ASIARENEW2"),
    ("curs2", "after the cursor closes, alice's own read is still refused, with no STS call (28000)", "28000 sts=0"),
    ("tmo", "a statement_timeout during an advisory renewal ends the read with 57014, and leaks no handle",
     "57014 within 12 s leaked=0"),
    ("mandgone", "a renewal at the real expiry that cannot reach STS refuses the read with a connection failure, after its first requests (08006)",
     "08006 sts=1 read first"),
    ("gone", "an advisory renewal that cannot reach STS warns, the read completes, and its handle is not leaked",
     "rows=400000 warnings=1 leaked=0"),
    ("big", "a renewal whose reply is over the size limit warns, and the read completes with the credential it has",
     "rows=400000 warnings=1 sts=2 keys=ASIARENEW1"),
    ("retry", "a renewal that fails while the credential is valid is tried again after 30 s, and warns again",
     "rows=400000 warnings=2 sts=3"),
    ("short", "a renewal that returns a credential inside the margin is not tried again before that credential expires",
     "rows=400000 at most 4 STS calls"),
    ("abp", "a cancelled export's abort after the real expiry of an uncached credential signs with it and asks STS nothing",
     "57014 sts=1 keys=ASIARENEW1 delete=1"),
    ("unc", "an export cancelled before its upload id cleans up with the sink's own uncached credential and asks STS nothing",
     "57014 sts=1 keys=ASIARENEW1 open=0 delete=1"),
    ("stl", "with STS stalled, that cleanup ends within 8 s plus its own 10 s bound, and removes the upload",
     "57014 within 20 s sts=1 open=0"),
    ("depth", "a read after a cancelled export's cleanup, in the same session, renews its credential", "1 400000 sts=2"),
    ("term", "a backend terminated mid-upload aborts the upload at exit with the current credential and asks STS nothing",
     "killed=1 sts=1 keys=ASIARENEW1 open=0 delete=1"),
    ("par", "a parallel export calls STS once in the dispatcher and once in each worker",
     "rows=400000 one call per backend"),
    ("sticky", "a later cancelled parallel export in the same session lists no uploads: the first cleanup's sink credential is not reused",
     "57014 57014 listings in the second=0"),
    ("parc", "a cancelled parallel export's upload listing asks STS nothing",
     "57014 STS calls beyond the DELETEs=0 listings=0"),
    ("srcerr", "after a cleanup whose listing failed, a later cancelled parallel export in the same session lists no uploads",
     "57014 57014 first listings=1 listings in the second=0"),
    ("died", "no backend died in this suite", "0"),
]

SKIPS = {
    "objstore": "the object-store module is not installed",
    "openssl": "openssl CLI is required to generate the fixture PKI",
}


@pytest.mark.parametrize("key,name,want", CHECKS, ids=[c[0] for c in CHECKS])
def test_sts_renewal_at_signing_time(sr, expect, key, name, want):
    if isinstance(sr, str):
        expect.cannot_run("MISSING_DEPENDENCY", SKIPS[sr], name=name)
        return
    expect.text(sr[key], want, name)


def test_sts_renewal_suite_can_run_here(sr, expect):
    """The shell skips the whole suite under one of these names."""
    if sr == "objstore":
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not in the pkglibdir",
                          name="the object-store module is not installed")
        return
    if sr == "openssl":
        expect.cannot_run("MISSING_DEPENDENCY", "the openssl CLI is not installed",
                          name="openssl CLI is required to generate the fixture PKI")
        return
    expect.text(sr["object"], "400000", "premise: the cluster wrote the object the S3 fixture serves")
