"""import_arrow and read_arrow read Arrow files from object storage (#2121). The pytest
twin of `test/arrow_remote.sh`, every check by the shell's name, one test per check.

import_arrow refused every URL with 0A000 (#1886, #1918). Both functions now take
s3://, gs:// and http(s):// URLs, and s3a:// and s3n:// as s3://, through the
object-store module with the Parquet readers' rules: the endpoint and credentials come
from the server's environment, the endpoint must be on
pgcolumnar.objstore_allowed_endpoints, and a missing module is 0A000 with read_parquet's
message. An object is fetched whole, and one larger than a palloc holds (1 GB) is
refused 54000 before any GET.

The store is the shell's fixture server, test/objstore_http_server.py, in SigV4 mode,
which refuses a request whose signature its stdlib verifier does not reproduce. Its
/hugelen/ path answers HEAD with a length of 2^30. Reads are compared with the local
files they were copied from: the table export by row set, the pyarrow-written files of
`test/arrow_codec_fixtures.py` by the md5 of pyarrow's own reading, computed here.

A PRIVATE CLUSTER, because the postmaster is restarted with AWS_* in its environment.
It starts with every AWS_* variable of this process removed. The module-absent test
moves pgcolumnar_objstore.so aside for two reads and puts it back, recovering a stash
an interrupted run left. The shell skips whole without pyarrow, so every test declines
by the shell's skip name first.
"""
import datetime
import hashlib
import os
import pathlib
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

TEST = pathlib.Path(__file__).resolve().parents[1]
GENERATOR = TEST / "arrow_codec_fixtures.py"
SKIP = "pyarrow not available; the remote Arrow suite builds its files with it"
AKID, SECRET, REGION, TOKEN, BUCKET = ("PGCTESTKEYID", "pgctest-secret-shhh", "pgc-test-1",
                                       "pgctest-session-token", "pgc-bucket")
RM_COLS = "id int, s text, a int[]"
OB = "overbkt"  # #2340's over-claims, in a bucket of their own
ALLOW = "is not in pgcolumnar.objstore_allowed_endpoints"


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _wait_up(dsn):
    for _ in range(30):
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as conn:
                conn.execute("SELECT 1")
            return
        except psycopg.Error:
            time.sleep(0.5)


def _value(dsn, sql):
    """-> the first column of the first row as text, or the failure as a query_error()."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "" if row is None or row[0] is None else str(row[0])


def _set_hash(dsn, sql):
    return _value(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                       f"FROM (SELECT _row::text AS t FROM ({sql}) _row) _s")


def _refusal(dsn, sqls, phrase, label):
    """-> "<SQLSTATE><label>" when the last of `sqls` raised with `phrase` in its
    message, the bare SQLSTATE without it, or "no error (<first value>)"."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            for sql in sqls[:-1]:
                conn.execute(sql)
            row = conn.execute(sqls[-1]).fetchone()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        return exc.sqlstate + (label if phrase and phrase in str(exc) else "")
    return f"no error ({row[0] if row else ''})"


def _peak(dsn, sql):
    """The shell's peak_of: "peak under 64 MB" when the backend that ran `sql` grew its
    peak resident memory (VmHWM) by less than 64 MB, the growth in kB otherwise."""
    hwm = "SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\\s*(\\d+)')"
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            base = int(conn.execute(hwm).fetchone()[0])
            try:
                conn.execute(sql)
            except psycopg.Error:
                pass
            peak = int(conn.execute(hwm).fetchone()[0])
    except (psycopg.Error, TypeError, ValueError) as exc:
        return f"(no VmHWM: {exc})"
    return "peak under 64 MB" if peak - base < 65536 else f"peak rose {peak - base} kB"


OVC = "claims an uncompressed length of"


def _over_readings(dsn, ob, prefix=""):
    """The over-claim arms of #2340 on the remote path: bucket path `ob` (and an
    integration prefix). -> {"zstd": ..., "lz4": ..., "file": ...}"""
    base = f"s3://{ob}/{prefix}"
    o = {}
    _value(dsn, "TRUNCATE rm_over")
    imp = f"SELECT pgcolumnar.import_arrow('rm_over', '{base}over_wide.arrows')"
    o["zstd"] = (_refusal(dsn, [imp], f"compressed buffer 0 {OVC} 268435456 bytes, more than its field can use",
                          " at buffer 0")
                 + f"|rows {_value(dsn, 'SELECT count(*) FROM rm_over')}|{_peak(dsn, imp)}")
    o["lz4"] = (_refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_over', '{base}over_lz4_wide.arrows')"],
                         f"compressed buffer 0 {OVC} 1048576 bytes, more than its field can use", " at buffer 0")
                + f"|rows {_value(dsn, 'SELECT count(*) FROM rm_over')}")
    o["file"] = _refusal(dsn, [f"SELECT count(*) FROM pgcolumnar.read_arrow('{base}over_file_lz4.arrow') "
                               "AS t(rid bigint, x bigint)"],
                         f"compressed buffer 3 {OVC} 1048576 bytes, more than its field can use", " at buffer 3")
    xb = f"SELECT pgcolumnar.import_arrow('rm_xb', '{base}extra_buffer.arrows')"
    o["extra"] = _refusal(dsn, [xb], "", "") + "|" + _peak(dsn, xb)
    return o


def _error(dsn, sql):
    """-> "SQLSTATE: message" of the error `sql` raised, or "no error (...)"."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        return f"{exc.sqlstate}: {exc.diag.message_primary}"
    return f"no error ({row[0] if row else ''})"


def _crashes(log):
    try:
        return pathlib.Path(log).read_text(errors="replace").count("terminated by signal")
    except OSError:
        return None


def _log_count(log, method, prefix, suffix=None):
    try:
        lines = pathlib.Path(log).read_text(errors="replace").splitlines()
    except OSError as exc:
        return query_error(f"request log unreadable: {exc}")
    n = 0
    for line in lines:
        f = line.split()
        if len(f) >= 4 and f[0] == method and f[1].startswith(prefix) and (suffix is None or f[3] == suffix):
            n += 1
    return n


def _render(v):
    if v is None:
        return "\\N"
    if isinstance(v, bool):
        return "t" if v else "f"
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, list):
        return "{" + ",".join("NULL" if e is None else str(e) for e in v) + "}"
    return str(v)


def _oracle(pa, path):
    """-> "<rows>|<md5>" of pyarrow's own reading of the file, in rid order."""
    with open(path, "rb") as f:
        head = f.read(6)
    table = (pa.ipc.open_file(str(path)) if head == b"ARROW1" else pa.ipc.open_stream(str(path))).read_all()
    cols = [c.to_pylist() for c in table.columns]
    rid = table.column_names.index("rid")
    lines = sorted((cols[rid][r], "|".join(_render(c[r]) for c in cols)) for r in range(table.num_rows))
    return f"{table.num_rows}|{hashlib.md5(chr(10).join(l for _, l in lines).encode()).hexdigest()}"


def _md5_sql(source, cols):
    names = [c.strip().split()[0] for c in cols.split(",")]
    expr = ", ".join(f"coalesce({c}::text, '\\N')" for c in names)
    return f"SELECT count(*) || '|' || md5(string_agg(concat_ws('|', {expr}), E'\\n' ORDER BY rid)) FROM {source}"


def _rows_in(pa_module, path, how):
    try:
        r = pa_module.ipc.open_file(str(path)) if how == "file" else pa_module.ipc.open_stream(str(path))
        return str(r.read_all().num_rows)
    except (pa_module.ArrowException, OSError) as exc:
        return f"{type(exc).__name__}: {exc}"


def _valid(mod):
    """Is `mod` the object-store module: does it define its entry point?"""
    try:
        out = subprocess.run(["nm", "-D", "--defined-only", str(mod)], capture_output=True, text=True).stdout
    except OSError:
        return False
    return " T pgcolumnar_objstore_init" in out


def _pg_ctl(cluster, args, extra_env):
    """pg_ctl with every AWS_* of this process removed and `extra_env` added; dropped
    to postgres when running as root, as the harness does."""
    unset = [a for k in os.environ if k.startswith("AWS_") for a in ("-u", k)]
    cmd = ["env"] + unset + [f"{k}={v}" for k, v in extra_env.items()] + \
          [os.path.join(cluster.bindir, "pg_ctl")] + args
    if os.geteuid() == 0:
        cmd = ["runuser", "-u", "postgres", "--"] + cmd
    return subprocess.run(cmd, capture_output=True, text=True)


def _restart(cluster, datadir, log, env):
    _wait_up(cluster.dsn())
    _pg_ctl(cluster, ["-D", str(datadir), "-m", "fast", "-w", "stop"], {})
    started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], env)
    for _ in range(30):
        if started.returncode == 0 and _value(cluster.dsn(), "SELECT 1") == "1":
            return
        time.sleep(0.5)
    raise RuntimeError(f"cluster did not come back after env restart: {started.stderr.strip()}")


def _resolves(host):
    try:
        socket.getaddrinfo(host, None)
        return True
    except OSError:
        return False


def _integration(cluster, datadir, log, dsn, work, lz4_cols):
    """The shell's real-S3 arms: the same files under a per-run prefix of
    PGC_S3_INTEGRATION_BUCKET, uploaded and fetched with curl's own SigV4, read
    through the same calls. -> readings by key; the virtual-host pair is absent
    unless PGC_S3_INTEGRATION_VHOST_ENDPOINT is set and its bucket subdomain resolves."""
    ep = os.environ["PGC_S3_INTEGRATION_ENDPOINT"].rstrip("/")
    ib = os.environ.get("PGC_S3_INTEGRATION_BUCKET", "pgcolumnar-test")
    ir = os.environ.get("PGC_S3_INTEGRATION_REGION", "garage")
    key, secret = os.environ.get("PGC_S3_INTEGRATION_KEY", ""), os.environ.get("PGC_S3_INTEGRATION_SECRET", "")
    host = ep.split("://", 1)[-1].split("/")[0].split(":")[0]
    prefix = f"pgc-arrow-remote-{os.getpid()}-{random.randrange(1 << 30)}"
    bucket = work / BUCKET

    def curl(*args):
        return subprocess.run(["curl", "-sS", "--aws-sigv4", f"aws:amz:{ir}:s3", "--user", f"{key}:{secret}", *args],
                              capture_output=True, text=True)

    def put(src, name):
        res = curl("-o", "/dev/null", "-w", "%{http_code}", "-T", str(src), f"{ep}/{ib}/{prefix}/{name}")
        return res.stdout.strip() or res.stderr.strip()

    i = {"upload": f"{put(bucket / 'rm.arrows', 'rm.arrows')} {put(bucket / 'lz4.arrow', 'lz4.arrow')}",
         "over upload": f"{put(work / OB / 'over_wide.arrows', 'over_wide.arrows')} "
                        f"{put(work / OB / 'over_file_lz4.arrow', 'over_file_lz4.arrow')} "
                        f"{put(work / OB / 'extra_buffer.arrows', 'extra_buffer.arrows')}"}
    with open(datadir / "postgresql.conf", "a") as fh:
        fh.write(f"\npgcolumnar.objstore_allowed_endpoints='127.0.0.1,{host}'\n")
    env = {"AWS_ENDPOINT_URL": ep, "AWS_ACCESS_KEY_ID": key, "AWS_SECRET_ACCESS_KEY": secret, "AWS_REGION": ir}
    try:
        _restart(cluster, datadir, log, env)
        i["restart"] = "yes"
    except RuntimeError:
        i["restart"] = "no (the cluster did not answer SELECT 1 within 15 s of the restart)"
    _value(dsn, "TRUNCATE rm_back")
    _value(dsn, "TRUNCATE rm_lz4")
    i["import"] = (_refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_back', 's3://{ib}/{prefix}/rm.arrows')"], "", "")
                   + "|" + _set_hash(dsn, "SELECT * FROM rm_back"),
                   "no error (3001)|" + _set_hash(dsn, "SELECT * FROM rm_src"))
    i["lz4"] = (_refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_lz4', 's3://{ib}/{prefix}/lz4.arrow')"], "", "")
                + "|" + _value(dsn, _md5_sql("rm_lz4", lz4_cols)))
    _value(dsn, f"SELECT pgcolumnar.export_arrow('rm_src', 's3://{ib}/{prefix}/out.arrow', 'file')")
    fetched = work / "int_out.arrow"
    curl("-o", str(fetched), f"{ep}/{ib}/{prefix}/out.arrow")
    local = work / "local_out.arrow"
    i["export"] = "identical" if fetched.is_file() and local.is_file() and fetched.read_bytes() == local.read_bytes() \
        else f"differs ({fetched.stat().st_size if fetched.is_file() else 'missing'})"
    ov = _over_readings(dsn, ib, f"{prefix}/")
    i["over zstd"], i["over file"], i["over extra"] = ov["zstd"], ov["file"], ov["extra"]
    _value(dsn, "TRUNCATE rm_back")
    i["missing"] = (_refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_back', 's3://{ib}/{prefix}/no_such.arrows')"],
                             "does not exist (HTTP 404)", " as a 404")
                    + f", rows {_value(dsn, 'SELECT count(*) FROM rm_back')}")
    vep = os.environ.get("PGC_S3_INTEGRATION_VHOST_ENDPOINT", "")
    vhost = vep.split("://", 1)[-1].split("/")[0].split(":")[0]
    if vep and _resolves(f"{ib}.{vhost}"):
        with open(datadir / "postgresql.conf", "a") as fh:
            fh.write(f"\npgcolumnar.objstore_allowed_endpoints='127.0.0.1,{host},{vhost}'\n")
        try:
            _restart(cluster, datadir, log, dict(env, AWS_ENDPOINT_URL=vep))
            i["vrestart"] = "yes"
        except RuntimeError:
            i["vrestart"] = "no (the cluster did not answer SELECT 1 within 15 s of the restart)"
        vsql = f"SELECT count(*) || ' ' || sum(id) FROM pgcolumnar.read_arrow('s3://{ib}/{prefix}/rm.arrows') AS t({RM_COLS})"
        i["vhost"] = tuple(_refusal_free(dsn, f"SET pgcolumnar.objstore_s3_addressing = '{m}'", vsql)
                           for m in ("virtual", "path"))
    for name in ("rm.arrows", "lz4.arrow", "out.arrow", "over_wide.arrows", "over_file_lz4.arrow",
                 "extra_buffer.arrows"):
        curl("-o", "/dev/null", "-X", "DELETE", f"{ep}/{ib}/{prefix}/{name}")
    return i


def _refusal_free(dsn, setting, sql):
    """-> the value `sql` returns after `setting` on one connection, or the error."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(setting)
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "" if row is None or row[0] is None else str(row[0])


@pytest.fixture(scope="module")
def rmt(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-arrowremote-"))
    os.chmod(work, 0o777)
    bucket = work / BUCKET
    bucket.mkdir()
    bucket.chmod(0o777)
    mod = pathlib.Path(pgc_cluster.libdir) / "pgcolumnar_objstore.so"
    away = mod.with_name(mod.name + ".away")
    if away.exists():
        if _valid(mod):
            away.unlink()
        else:
            mod.unlink(missing_ok=True)
            away.rename(mod)
    r = {}
    srv = cluster = None
    datadir = work / "data"
    try:
        fx = work / "codec"
        fx.mkdir()
        fx.chmod(0o755)
        res = subprocess.run([sys.executable, str(GENERATOR), str(fx)], capture_output=True, text=True,
                             timeout=300)
        fixtures = {p[0]: (p[1], p[2]) for p in (l.split("\t") for l in res.stdout.splitlines()) if len(p) == 6}
        r["fixtures"] = fixtures
        for name, dest in (("lz4_file", "lz4.arrow"), ("dict_stream", "dict.arrows")):
            if name in fixtures:
                shutil.copyfile(fixtures[name][0], bucket / dest)
                (bucket / dest).chmod(0o666)
        r["bucket"] = " ".join(sorted(p.name for p in bucket.iterdir())) + " "
        obd = work / OB
        obd.mkdir()
        obd.chmod(0o777)
        for name, dest in (("over_wide", "over_wide.arrows"), ("over_lz4_wide", "over_lz4_wide.arrows"),
                           ("over_file_lz4", "over_file_lz4.arrow"), ("extra_buffer", "extra_buffer.arrows")):
            if name in fixtures:
                shutil.copyfile(fixtures[name][0], obd / dest)
                (obd / dest).chmod(0o666)
        r["over bucket"] = " ".join(sorted(p.name for p in obd.iterdir())) + " "

        s3_port = pick_port(46)
        out = work / "s3_server.out"
        s3log = str(work / "s3.log")
        srv = subprocess.Popen([sys.executable, str(TEST / "objstore_http_server.py"), "--dir", str(work),
                                "--port", str(s3_port), "--log", s3log,
                                "--sigv4-key", AKID, "--sigv4-secret", SECRET, "--sigv4-region", REGION,
                                "--sigv4-token", TOKEN, "--tamper-bucket", "tamperbkt"],
                               stdout=open(out, "w"), stderr=subprocess.STDOUT)
        for _ in range(50):
            if out.is_file() and "READY" in out.read_text(errors="replace"):
                break
            time.sleep(0.1)
        r["server up"] = str(out.read_text(errors="replace").count("READY") if out.is_file() else 0)

        datadir.mkdir()
        log = str(work / "server.log")
        cluster = Cluster(pgc_cluster.pg_config, "arrowremote", datadir, pick_port(43))
        cluster.initdb()
        with open(datadir / "postgresql.conf", "a") as fh:
            fh.write("\npgcolumnar.objstore_allowed_endpoints='127.0.0.1'\n")
        started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], {})
        if started.returncode != 0:
            raise RuntimeError(f"the private cluster did not start: {started.stderr}")
        dsn = cluster.dsn()
        r["crash0"] = _crashes(log)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute("ALTER DATABASE postgres SET datestyle TO ISO")
            c.execute("CREATE TABLE rm_src (id int, s text, a int[]) USING pgcolumnar")
            c.execute("INSERT INTO rm_src SELECT g, 's' || g, ARRAY[g, NULL] FROM generate_series(1, 3000) g")
            c.execute("INSERT INTO rm_src (id) VALUES (NULL)")
            c.execute(f"SELECT pgcolumnar.export_arrow('rm_src', '{bucket / 'rm.arrows'}')")
            c.execute("CREATE TABLE rm_back (LIKE rm_src) USING pgcolumnar")
            c.execute(f"CREATE TABLE rm_lz4 ({fixtures.get('lz4_file', ('', 'rid bigint'))[1]}) USING pgcolumnar")
            c.execute(f"CREATE TABLE rm_over ({fixtures.get('over_wide', ('', 'rid bigint'))[1]}) USING pgcolumnar")
            c.execute(f"CREATE TABLE rm_xb ({fixtures.get('extra_buffer', ('', 'rid bigint'))[1]}) USING pgcolumnar")
        r["export rows"] = bucket / "rm.arrows"

        # phase 1: no AWS environment
        r["no env import"] = _refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_back', 's3://{BUCKET}/rm.arrows')"],
                                      "requires a region or an endpoint",
                                      " asking for a region or an endpoint")
        r["no env read"] = _refusal(dsn, [f"SELECT count(*) FROM pgcolumnar.read_arrow('s3://{BUCKET}/rm.arrows') "
                                          f"AS t({RM_COLS})"],
                                    "requires a region or an endpoint", " asking for a region or an endpoint")

        # phase 2: the fixture's endpoint and credentials
        _restart(cluster, datadir, log, {"AWS_ENDPOINT_URL": f"http://127.0.0.1:{s3_port}", "AWS_ACCESS_KEY_ID": AKID,
                                         "AWS_SECRET_ACCESS_KEY": SECRET, "AWS_REGION": REGION,
                                         "AWS_SESSION_TOKEN": TOKEN})
        open(s3log, "w").close()
        r["import"] = (_refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_back', 's3://{BUCKET}/rm.arrows')"], "", "")
                       + "|" + _set_hash(dsn, "SELECT * FROM rm_back"),
                       "no error (3001)|" + _set_hash(dsn, "SELECT * FROM rm_src"))
        size = (bucket / "rm.arrows").stat().st_size if (bucket / "rm.arrows").is_file() else 0
        r["requests"] = (f"HEAD={_log_count(s3log, 'HEAD', '/pgc-bucket/rm.arrows')} "
                         f"GET={_log_count(s3log, 'GET', '/pgc-bucket/rm.arrows')} "
                         f"whole={_log_count(s3log, 'GET', '/pgc-bucket/rm.arrows', f'bytes=0-{size - 1}')}")
        lz4 = fixtures.get("lz4_file", ("", "rid bigint"))
        r["lz4"] = (_refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_lz4', 's3://{BUCKET}/lz4.arrow')"], "", "")
                    + "|" + _value(dsn, _md5_sql("rm_lz4", lz4[1])), lz4[0])
        r["read"] = (_set_hash(dsn, f"SELECT * FROM pgcolumnar.read_arrow('s3://{BUCKET}/rm.arrows') AS t({RM_COLS})"),
                     _set_hash(dsn, "SELECT * FROM rm_src"))
        dct = fixtures.get("dict_stream", ("", "rid bigint"))
        r["dict"] = (_value(dsn, _md5_sql(f"pgcolumnar.read_arrow('s3://{BUCKET}/dict.arrows') AS t({dct[1]})", dct[1])),
                     dct[0])
        r["s3a"] = _value(dsn, f"SELECT count(*) FROM pgcolumnar.read_arrow('s3a://{BUCKET}/rm.arrows') AS t({RM_COLS})")
        _value(dsn, "TRUNCATE rm_back")
        r["s3n"] = _refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_back', 'S3N://{BUCKET}/rm.arrows')"], "", "")
        r["gs"] = _value(dsn, f"SELECT count(*) FROM pgcolumnar.read_arrow('gs://{BUCKET}/rm.arrows') AS t({RM_COLS})")
        r["over"] = _over_readings(dsn, OB)

        _value(dsn, f"SELECT pgcolumnar.export_arrow('rm_src', 's3://{BUCKET}/out.arrow', 'file')")
        _value(dsn, f"SELECT pgcolumnar.export_arrow('rm_src', '{work / 'local_out.arrow'}', 'file')")
        r["out"] = bucket / "out.arrow"
        r["local out"] = work / "local_out.arrow"
        r["read out"] = (_set_hash(dsn, f"SELECT * FROM pgcolumnar.read_arrow('s3://{BUCKET}/out.arrow') AS t({RM_COLS})"),
                         _set_hash(dsn, "SELECT * FROM rm_src"))

        _value(dsn, "TRUNCATE rm_back")
        r["missing"] = (f"import {_refusal(dsn, [f'''SELECT pgcolumnar.import_arrow('rm_back', 's3://{BUCKET}/no_such.arrows')'''], 'does not exist (HTTP 404)', ' as a 404')}, "
                        f"rows {_value(dsn, 'SELECT count(*) FROM rm_back')}; "
                        f"read {_refusal(dsn, [f'''SELECT count(*) FROM pgcolumnar.read_arrow('s3://{BUCKET}/no_such.arrows') AS t({RM_COLS})'''], 'does not exist (HTTP 404)', ' as a 404')}")
        r["403"] = _refusal(dsn, [f"SELECT count(*) FROM pgcolumnar.read_arrow('s3://tamperbkt/rm.arrows') AS t({RM_COLS})"],
                            "was denied (HTTP 403", " as a 403")
        deny = "SET pgcolumnar.objstore_allowed_endpoints = '192.0.2.1'"
        r["allow"] = (f"import {_refusal(dsn, [deny, f'''SELECT pgcolumnar.import_arrow('rm_back', 's3://{BUCKET}/rm.arrows')'''], ALLOW, ' by the allow-list')}; "
                      f"read {_refusal(dsn, [deny, f'''SELECT count(*) FROM pgcolumnar.read_arrow('s3://{BUCKET}/rm.arrows') AS t({RM_COLS})'''], ALLOW, ' by the allow-list')}")
        open(s3log, "w").close()
        r["huge"] = (_refusal(dsn, [f"SELECT count(*) FROM pgcolumnar.read_arrow('s3://hugelen/{BUCKET}/rm.arrows') "
                                    f"AS t({RM_COLS})"],
                              "is 1073741824 bytes, more than the 1073741823 bytes", " naming the size")
                     + f"|HEAD={_log_count(s3log, 'HEAD', '/hugelen/')} GET={_log_count(s3log, 'GET', '/hugelen/')}")
        r["az"] = _refusal(dsn, [f"SELECT pgcolumnar.import_arrow('rm_back', 'az://{BUCKET}/rm.arrows')"],
                           "is not supported", " as not supported")

        # the module absent: read_parquet's refusal is the reference
        r["absent state"] = "not moved"
        if _valid(mod):
            try:
                mod.rename(away)
                r["absent state"] = "present" if mod.exists() else "absent"
                r["abs pq"] = _error(dsn, f"SELECT * FROM pgcolumnar.read_parquet('s3://{BUCKET}/x.parquet') AS t(a int)")
                r["abs rd"] = _error(dsn, f"SELECT * FROM pgcolumnar.read_arrow('s3://{BUCKET}/x.parquet') AS t(a int)")
                r["abs im"] = _error(dsn, f"SELECT pgcolumnar.import_arrow('rm_back', 's3://{BUCKET}/x.parquet')")
            finally:
                if away.exists():
                    mod.unlink(missing_ok=True)
                    away.rename(mod)
        r["back"] = "back" if _valid(mod) else "missing"

        # optional: a real S3 implementation (Garage), as the shell does
        r["int"] = _integration(cluster, datadir, log, dsn, work, lz4[1]) \
            if os.environ.get("PGC_S3_INTEGRATION_ENDPOINT") else None

        _wait_up(dsn)
        r["crash1"] = _crashes(log)
        r["alive"] = _value(dsn, "SELECT 1")
        yield r
    finally:
        if cluster is not None:
            _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        if srv is not None:
            srv.kill()
            srv.wait()
        shutil.rmtree(work, ignore_errors=True)


def _readings(request, expect):
    """-> the fixture's readings, or None after declining as the shell skips."""
    if expect.require_module("pyarrow", name="pyarrow not available; the remote Arrow suite builds its files with it") is None:
        return None
    return request.getfixturevalue("rmt")


def test_premise_bucket(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["bucket"], "dict.arrows lz4.arrow ", "premise: the pyarrow-written files are in the bucket")


def test_premise_over_bucket(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["over bucket"], "extra_buffer.arrows over_file_lz4.arrow over_lz4_wide.arrows over_wide.arrows ",
                    "premise: the over-claim files are in their own bucket")


def test_premise_export(request, expect):
    r = _readings(request, expect)
    if r is not None:
        pa = expect.require_module("pyarrow", name=SKIP)
        expect.text(_rows_in(pa, r["export rows"], "stream"), "3001",
                    "premise: the table export is in the bucket with its 3001 rows")


def test_premise_server(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["server up"], "1", "premise: sigv4 fixture server is up")


def test_no_env_import(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["no env import"], "28000 asking for a region or an endpoint",
                    "import_arrow from s3:// with no AWS environment is refused 28000 asking for a region or an endpoint (#2121)")


def test_no_env_read(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["no env read"], "28000 asking for a region or an endpoint",
                    "read_arrow from s3:// with no AWS environment is refused 28000 asking for a region or an endpoint (#2121)")


def test_import_s3(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["import"][0], r["import"][1],
                    "import_arrow reads an s3:// stream into the table with the exported rows (#2121)")


def test_one_head_one_get(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["requests"], "HEAD=1 GET=1 whole=1",
                    "a remote Arrow read is one HEAD and one GET of the whole object (#2121)")


def test_import_lz4(request, expect):
    r = _readings(request, expect)
    if r is not None:
        got, path = r["lz4"]
        want = _oracle(expect.require_module("pyarrow", name=SKIP), path) if path else "(no lz4_file fixture)"
        expect.text(got, f"no error ({want.split('|')[0]})|{want}",
                    "import_arrow reads pyarrow's LZ4_FRAME IPC file from s3:// with pyarrow's md5 (#2121)")


def test_read_s3(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["read"][0], r["read"][1], "read_arrow reads an s3:// stream with the exported rows (#2121)")


def test_read_dict(request, expect):
    r = _readings(request, expect)
    if r is not None:
        got, path = r["dict"]
        expect.text(got, _oracle(expect.require_module("pyarrow", name=SKIP), path) if path
                    else "(no dict_stream fixture)",
                    "read_arrow reads a dictionary-encoded stream from s3:// with pyarrow's md5 (#2121)")


def test_s3a(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["s3a"], "3001", "read_arrow reads an s3a:// URL as s3:// (#2121)")


def test_s3n(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["s3n"], "no error (3001)", "import_arrow reads an S3N:// URL as s3:// (#2121)")


def test_gs(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["gs"], "3001", "read_arrow reads a gs:// URL through the configured endpoint (#2121)")


def test_over_zstd_s3(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["over"]["zstd"], "XX001 at buffer 0|rows 0|peak under 64 MB",
                    "import_arrow from s3:// refuses a ZSTD stream whose 16 buffers each claim 2^28 bytes with XX001"
                    " before allocating, and loads no row (#2340)")


def test_over_lz4_s3(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["over"]["lz4"], "XX001 at buffer 0|rows 0",
                    "import_arrow from s3:// refuses an LZ4_FRAME stream whose 16 buffers each claim 2^20 bytes with"
                    " XX001 at its first buffer (#2340)")


def test_over_file_s3(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["over"]["file"], "XX001 at buffer 3",
                    "read_arrow from s3:// refuses an LZ4_FRAME IPC file whose 4-row int64 column claims 2^20 bytes"
                    " with XX001 (#2340)")


def test_over_extra_s3(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["over"]["extra"], "no error (4)|peak under 64 MB",
                    "import_arrow from s3:// of a batch carrying a 2^28-byte buffer no field reads loads its 4 rows,"
                    " its backend's peak memory rising by less than 64 MB (#2340)")


def test_export_file_to_s3(request, expect):
    r = _readings(request, expect)
    if r is not None:
        pa = expect.require_module("pyarrow", name=SKIP)
        out, local = r["out"], r["local out"]
        same = "identical" if out.is_file() and local.is_file() and out.read_bytes() == local.read_bytes() \
            else f"differs ({out.stat().st_size if out.is_file() else 'missing'})"
        expect.text(f"{same}|{_rows_in(pa, out, 'file')}", "identical|3001",
                    "export_arrow writes an IPC file to s3:// that is the local file export, byte for byte (#2121)")


def test_read_back_export(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["read out"][0], r["read out"][1],
                    "read_arrow reads back the IPC file export_arrow wrote to s3:// (#2121)")


def test_missing_object(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["missing"], "import 58P01 as a 404, rows 0; read 58P01 as a 404",
                    "a missing object is refused 58P01 naming the HTTP 404, and imports no row (#2121)")


def test_403(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["403"], "28000 as a 403", "a signed request the store refuses is 28000 naming the HTTP 403 (#2121)")


def test_allow_list(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["allow"], "import 42501 by the allow-list; read 42501 by the allow-list",
                    "an endpoint not on objstore_allowed_endpoints is refused 42501 by the allow-list (#2121)")


def test_size_bound(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["huge"], "54000 naming the size|HEAD=1 GET=0",
                    "an object larger than 1 GB is refused 54000 before any GET (#2121)")


def test_az(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["az"], "0A000 as not supported",
                    "an az:// URL, which the module does not handle, is refused 0A000 (#2121)")


def test_premise_module_moved(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(f"{r['absent state']}, {r['back']}", "absent, back",
                    "premise: the module was absent for those reads and is back")


def test_module_absent(request, expect):
    r = _readings(request, expect)
    if r is not None:
        pq = r.get("abs pq", "?")
        expect.text(f"read_arrow {r.get('abs rd', '?')}; import_arrow {r.get('abs im', '?')}",
                    f"read_arrow {pq}; import_arrow {pq}",
                    "with the object-store module absent, read_arrow and import_arrow refuse a URL 0A000"
                    " as read_parquet does (#2121)")


def test_premise_read_parquet_absent(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r.get("abs pq", "?"),
                    f'0A000: columnar: reading "s3://{BUCKET}/x.parquet" requires the object-store module',
                    "premise: read_parquet names the missing module")


_NO_REAL_S3 = ("PGC_S3_INTEGRATION_ENDPOINT names no real S3 implementation, so the shell "
               "records nothing for these arms either")
_NO_VHOST = ("PGC_S3_INTEGRATION_VHOST_ENDPOINT is unset, or the bucket's subdomain of it does not "
             "resolve, so the shell records nothing for the virtual-host arms either")


def _real_s3(request, expect, key, name, absent):
    """-> the integration reading `key`, or None after declining (as the shell skips,
    or as it records nothing without the real store)."""
    r = _readings(request, expect)
    if r is None:
        return None
    if r["int"] is None or key not in r["int"]:
        expect.cannot_run("UNMET_PRECONDITION", absent, name=name)
        return None
    return r["int"][key]


def test_integration_the_fixtures_upload_to_a_real_s3_implementation(request, expect):
    got = _real_s3(request, expect, "upload",
                   "integration: the fixtures upload to the real S3 implementation", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "200 200",
                    "integration: the fixtures upload to the real S3 implementation")


def test_integration_the_arrow_cluster_restarts_with_the_real_s3_credentials(request, expect):
    got = _real_s3(request, expect, "restart",
                   "integration: the cluster restarts with the real S3 credentials", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "yes",
                    "integration: the cluster restarts with the real S3 credentials")


def test_integration_import_arrow_reads_a_stream_from_a_real_s3_implementation(request, expect):
    got = _real_s3(request, expect, "import",
                   "integration: import_arrow reads an s3:// stream from a real S3 implementation with the exported rows", _NO_REAL_S3)
    if got is not None:
        expect.text(got[0], got[1],
                    "integration: import_arrow reads an s3:// stream from a real S3 implementation with the exported rows")


def test_integration_import_arrow_reads_the_lz4_file_from_a_real_s3_implementation(request, expect):
    got = _real_s3(request, expect, "lz4",
                   "integration: import_arrow reads pyarrow's LZ4_FRAME IPC file from a real S3 implementation with pyarrow's md5", _NO_REAL_S3)
    if got is not None:
        r = request.getfixturevalue("rmt")
        path = r["lz4"][1]
        want = _oracle(expect.require_module("pyarrow", name=SKIP), path) if path else "(no lz4_file fixture)"
        expect.text(got, f"no error ({want.split('|')[0]})|{want}",
                    "integration: import_arrow reads pyarrow's LZ4_FRAME IPC file from a real S3 implementation with pyarrow's md5")


def test_integration_export_arrow_to_a_real_s3_implementation_is_the_local_export(request, expect):
    got = _real_s3(request, expect, "export",
                   "integration: export_arrow writes an IPC file to a real S3 implementation that is the local file export," " byte for byte", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "identical",
                    "integration: export_arrow writes an IPC file to a real S3 implementation that is the local file export," " byte for byte")


def test_integration_the_over_claim_files_upload(request, expect):
    got = _real_s3(request, expect, "over upload",
                   "integration: the over-claim files upload to the real S3 implementation", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "200 200 200", 
                    "integration: the over-claim files upload to the real S3 implementation")


def test_integration_import_arrow_refuses_the_zstd_over_claim(request, expect):
    got = _real_s3(request, expect, "over zstd",
                   "integration: import_arrow from a real S3 implementation refuses the ZSTD stream whose 16 buffers each" " claim 2^28 bytes with XX001 before allocating, and loads no row", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "XX001 at buffer 0|rows 0|peak under 64 MB", 
                    "integration: import_arrow from a real S3 implementation refuses the ZSTD stream whose 16 buffers each" " claim 2^28 bytes with XX001 before allocating, and loads no row")


def test_integration_read_arrow_refuses_the_lz4_file_over_claim(request, expect):
    got = _real_s3(request, expect, "over file",
                   "integration: read_arrow from a real S3 implementation refuses the LZ4_FRAME IPC file whose 4-row int64" " column claims 2^20 bytes with XX001", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "XX001 at buffer 3", 
                    "integration: read_arrow from a real S3 implementation refuses the LZ4_FRAME IPC file whose 4-row int64" " column claims 2^20 bytes with XX001")


def test_integration_import_arrow_skips_the_unread_buffer(request, expect):
    got = _real_s3(request, expect, "over extra",
                   "integration: import_arrow from a real S3 implementation of a batch carrying a 2^28-byte buffer no field" " reads loads its 4 rows, its backend's peak memory rising by less than 64 MB", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "no error (4)|peak under 64 MB",
                    "integration: import_arrow from a real S3 implementation of a batch carrying a 2^28-byte buffer no field" " reads loads its 4 rows, its backend's peak memory rising by less than 64 MB")


def test_integration_a_missing_object_on_a_real_s3_implementation_is_a_404(request, expect):
    got = _real_s3(request, expect, "missing",
                   "integration: a missing object on a real S3 implementation is refused 58P01 naming the HTTP 404," " and imports no row", _NO_REAL_S3)
    if got is not None:
        expect.text(got, "58P01 as a 404, rows 0",
                    "integration: a missing object on a real S3 implementation is refused 58P01 naming the HTTP 404," " and imports no row")


def test_integration_the_arrow_cluster_restarts_with_the_virtual_host_endpoint(request, expect):
    got = _real_s3(request, expect, "vrestart",
                   "integration: the cluster restarts with the virtual-host endpoint", _NO_VHOST)
    if got is not None:
        expect.text(got, "yes",
                    "integration: the cluster restarts with the virtual-host endpoint")


def test_integration_read_arrow_virtual_host_equals_path_style(request, expect):
    got = _real_s3(request, expect, "vhost",
                   "integration: read_arrow reads the same rows from a real S3 implementation with virtual-host addressing" " as with path-style", _NO_VHOST)
    if got is not None:
        expect.text(got[0], got[1],
                    "integration: read_arrow reads the same rows from a real S3 implementation with virtual-host addressing" " as with path-style")


def test_remote_no_crash(request, expect):
    r = _readings(request, expect)
    if r is not None:
        b, a = r["crash0"], r["crash1"]
        got = f"{a - b} crashes, {r['alive']}" if b is not None and a is not None else f"{b} / {a}"
        expect.text(got, "0 crashes, 1", "no remote Arrow read crashed the server (#2121)")
