"""Iceberg REST catalog read and listing, 7b (#388 phase 7): the pytest twin of
`test/iceberg_rest_scan.sh`, every check by the shell's name (#1341).

iceberg_rest_scan(catalog, ns, table) must return the very rows iceberg_scan returns
for the metadata location the catalog reports: the catalog changes how a table is
NAMED, never its rows. The shell's own REST fixture (test/iceberg_rest_server.py),
which verifies the Authorization: Bearer header, points loadTable at the committed
warehouse, relocated into a work directory. Projection by field id flows through the
REST path, a table promoted int -> long, float -> double and decimal(10,2) ->
decimal(20,2) reads its old and new files as the promoted types (#1789, from a second
fixture server), namespaces and tables list, and an unknown table is the catalog's own 404
(42P01, read by its message).

A BACKEND THAT DIED DOES NOT PASS AS ONE THAT SURVIVED: survival also reads the
private cluster's server log for killed backends, and an unreadable log fails it.

A PRIVATE CLUSTER, because the postmaster is restarted with the bearer token in its
environment (PGCOLUMNAR_ICEBERG_REST_TOKEN), which the shared cluster cannot do.
Without the object-store module or the committed warehouse, the first test declines
under the shell's pgc_skip message and the rest decline.
"""
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

TEST = pathlib.Path(__file__).resolve().parents[1]
WH = TEST / "fixtures" / "iceberg" / "warehouse"
WHP = TEST / "fixtures" / "iceberg" / "warehouse_promo"
TOKEN = "rest-scan-token-shh"
TOKEN_ENV = "PGCOLUMNAR_ICEBERG_REST_TOKEN"


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _wait_up(dsn, seconds=30):
    """Wait, bounded, for the server to answer, so a crash in one arm fails only that
    arm and the survival check, not every reading taken during crash recovery."""
    for _ in range(seconds * 2):
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as conn:
                conn.execute("SELECT 1")
            return
        except psycopg.Error:
            time.sleep(0.5)


def _rows(dsn, sql):
    """-> every row's first column joined by newlines, as the shell's q prints them, or
    the failure as a query_error()."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "\n".join("" if r[0] is None else str(r[0]) for r in rows)


def _refusal(dsn, sql, phrase, label):
    """-> "<SQLSTATE><label>" when `sql` raised with `phrase` in its message, the bare
    SQLSTATE when the message lacks it, or what happened instead."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        return exc.sqlstate + (label if phrase in str(exc) else "")
    return "no error"


def _detail_refusal(dsn, sql, phrase, label):
    """-> "<SQLSTATE><label>" when `sql` raised with `phrase` in its DETAIL, else
    "<SQLSTATE> (detail: ...)" so a failure shows what the detail held."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        detail = exc.diag.message_detail or ""
        return exc.sqlstate + (label if phrase in detail else f" (detail: {detail!r})")
    return "no error"


def _hint_refusal(dsn, sql, phrase, label):
    """-> "<SQLSTATE><label>" when `sql` raised with `phrase` in its HINT, else
    "<SQLSTATE> (hint: ...)" so a failure shows what the hint held."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        hint = exc.diag.message_hint or ""
        return exc.sqlstate + (label if phrase in hint else f" (hint: {hint!r})")
    return "no error"


def _crashes(log):
    try:
        return pathlib.Path(log).read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _survived(dsn, log, before):
    up, now = _rows(dsn, "SELECT 1"), _crashes(log)
    if not isinstance(before, int) or not isinstance(now, int):
        return query_error(f"crash count unreadable: {before} / {now}")
    return "1" if up == "1" and now == before else f"no ([{up}], {now - before} backend crashes)"


def _pg_ctl(cluster, args, extra_env):
    """pg_ctl with an explicit environment: this process's token variable removed, then
    `extra_env` added. Dropped to postgres when running as root, as the harness does."""
    unset = ["-u", TOKEN_ENV] if TOKEN_ENV in os.environ else []
    cmd = ["env"] + unset + [f"{k}={v}" for k, v in extra_env.items()] + \
          [os.path.join(cluster.bindir, "pg_ctl")] + args
    if os.geteuid() == 0:
        cmd = ["runuser", "-u", "postgres", "--"] + cmd
    return subprocess.run(cmd, capture_output=True, text=True)


def _restart(cluster, datadir, log, env):
    """Restart with `env`; a start that fails is retried, as a transient port or lock
    clash on a busy host should not read as every later arm failing. A start that never
    succeeds leaves the readings to fail by name (connection refused)."""
    _pg_ctl(cluster, ["-D", str(datadir), "-m", "fast", "-w", "stop"], {})
    for _ in range(5):
        if _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], env).returncode == 0:
            return True
        time.sleep(1)
    return False


def _objstore_installed(pg_config):
    try:
        lib = subprocess.run([pg_config, "--pkglibdir"], capture_output=True, text=True).stdout.strip()
    except OSError:
        return False
    return bool(lib) and (pathlib.Path(lib) / "pgcolumnar_objstore.so").is_file()


def _warehouse_present():
    return any((WH / "db" / "events" / "data").glob("*/*.parquet"))


@pytest.fixture(scope="module")
def irs(pgc_cluster):
    if not _objstore_installed(pgc_cluster.pg_config):
        yield "objstore"
        return
    if not _warehouse_present():
        yield "fixture"
        return
    from pgc_cluster import Cluster, await_ready, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-icerestscan-"))
    os.chmod(work, 0o777)
    dest = work / "wh"
    shutil.copytree(WH / "db", dest / "db")
    for p in [dest, *dest.rglob("*")]:
        p.chmod(0o777 if p.is_dir() else 0o666)
    md = sorted((dest / "db" / "events" / "metadata").glob("*.metadata.json"))[-1]
    mdloc = f"file://{md}"
    pdest = work / "promo"
    shutil.copytree(WHP / "db", pdest / "db")
    for p in [pdest, *pdest.rglob("*")]:
        p.chmod(0o777 if p.is_dir() else 0o666)

    rest_port = pick_port(34)
    out = work / "rest_server.out"
    srv = subprocess.Popen([sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(rest_port),
                            "--log", str(work / "rest.log"), "--token", TOKEN, "--namespace", "db",
                            "--table", "events", "--metadata-location", mdloc],
                           stdout=open(out, "w"), stderr=subprocess.STDOUT)
    for _ in range(50):
        if out.is_file() and "READY" in out.read_text(errors="replace"):
            break
        time.sleep(0.1)
    cat = f"http://127.0.0.1:{rest_port}"
    # a second fixture server names warehouse_promo's mixed snapshot db.promo (#1789)
    promo_port = pick_port(38)
    promo_out = work / "rest_promo.out"
    promo_srv = subprocess.Popen([sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(promo_port),
                                  "--log", str(work / "rest_promo.log"), "--token", TOKEN, "--namespace", "db",
                                  "--table", "promo", "--metadata-location",
                                  f"file://{pdest}/db/t/metadata/mixed.metadata.json"],
                                 stdout=open(promo_out, "w"), stderr=subprocess.STDOUT)
    for _ in range(50):
        if promo_out.is_file() and "READY" in promo_out.read_text(errors="replace"):
            break
        time.sleep(0.1)

    datadir = work / "data"
    datadir.mkdir()
    log = str(work / "server.log")
    cluster = Cluster(pgc_cluster.pg_config, "icerestscan", datadir, pick_port(35))
    fx_srvs = []
    r = {"server up": out.read_text(errors="replace").count("READY") if out.is_file() else 0, "mdloc": mdloc,
         "promo server up": promo_out.read_text(errors="replace").count("READY") if promo_out.is_file() else 0}
    try:
        cluster.initdb()
        with open(datadir / "postgresql.conf", "a") as fh:
            # this catalog serves local tables, a test setup, so it needs the opt-in (#2435)
            fh.write("\npgcolumnar.objstore_allowed_endpoints='127.0.0.1'\n"
                     "pgcolumnar.iceberg_rest_allow_local_metadata=on\n")
        started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], {})
        if started.returncode != 0:
            raise RuntimeError(f"the private cluster did not start: {started.stderr}")
        dsn = cluster.dsn()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        before = _crashes(log)
        _restart(cluster, datadir, log, {TOKEN_ENV: TOKEN})

        cols = "AS t(id bigint, region text, amount int)"
        r["location"] = _rows(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{cat}','db','events')")
        r["direct"] = _rows(dsn, f"SELECT id || '|' || region || '|' || amount FROM pgcolumnar.iceberg_scan('{md}') "
                                 f"{cols} ORDER BY id")
        r["via rest"] = _rows(dsn, f"SELECT id || '|' || region || '|' || amount FROM "
                                   f"pgcolumnar.iceberg_rest_scan('{cat}','db','events') {cols} ORDER BY id")
        r["projected"] = _rows(dsn, f"SELECT amount || '|' || id FROM pgcolumnar.iceberg_rest_scan('{cat}','db','events') "
                                    f"AS t(amount int, id bigint) ORDER BY id")
        r["promo"] = _rows(dsn, "SELECT id || '|' || k || '|' || f || '|' || d FROM "
                                f"pgcolumnar.iceberg_rest_scan('http://127.0.0.1:{promo_port}','db','promo') "
                                "AS t(id bigint, k bigint, f double precision, d numeric(20,2)) ORDER BY id")
        r["namespaces"] = _rows(dsn, f"SELECT string_agg(ns, ',' ORDER BY ns) "
                                     f"FROM pgcolumnar.iceberg_rest_namespaces('{cat}') AS ns")
        r["tables"] = _rows(dsn, f"SELECT string_agg(t, ',' ORDER BY t) "
                                 f"FROM pgcolumnar.iceberg_rest_tables('{cat}','db') AS t")
        r["unknown"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','db','nosuch') AS t(id bigint)",
                                "the REST catalog has no such table", " by the catalog's 404")
        # #2435: the opt-in is on for this cluster; off for one session, the catalog's
        # file:// location is refused, and a role that is not a superuser cannot turn it on.
        # `off` swallows the error a build without the setting raises, so there the
        # scan itself runs and shows the file it reads.
        off = ("DO $$BEGIN PERFORM set_config('pgcolumnar.iceberg_rest_allow_local_metadata', 'off', false); "
               "EXCEPTION WHEN OTHERS THEN NULL; END$$; ")
        r["local file"] = _refusal(dsn, off + f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','db','events') "
                                              f"AS t(id bigint)",
                                   "named a local metadata-location", " naming the local location")
        _rows(dsn, "CREATE ROLE pgc_rest_local")
        r["local optin role"] = _refusal(dsn, "SET ROLE pgc_rest_local; "
                                              "SET pgcolumnar.iceberg_rest_allow_local_metadata = on",
                                         "iceberg_rest_allow_local_metadata", " naming the setting")
        # The catalog serves only "db": a namespace it does not have must reach it as
        # that namespace and come back as its 404, so a client that ignored its
        # namespace argument can no longer pass.
        # the catalog's 404 says NoSuchNamespaceException: the error names a namespace (#1820)
        r["list other ns"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{cat}','nosuchns')",
                                      "the REST catalog has no such namespace", " by the catalog's 404")
        r["scan other ns"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','nosuchns','events') "
                                           f"AS t(id bigint)",
                                      "the REST catalog has no such namespace", " by the catalog's 404")
        r["detail"] = _detail_refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','db','nosuch') "
                                           f"AS t(id bigint)",
                                      "The catalog said: no such table db.nosuch", " with the catalog's message")
        # every non-200 branch puts the catalog's message in the detail (#1820)
        r["ns detail"] = _detail_refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{cat}','nosuchns')",
                                         "The catalog said: no such namespace nosuchns", " with the catalog's message")
        r["403 detail"] = _detail_refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','db','forbidden') "
                                               f"AS t(id bigint)",
                                          "The catalog said: no read access to db.forbidden", " with the catalog's message")
        r["500 detail"] = _detail_refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','db','failing') "
                                               f"AS t(id bigint)",
                                          "The catalog said: catalog backend unavailable", " with the catalog's message")
        # a body nested too deep to parse is a stack error, not a malformed body
        r["deep"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','db','deepjson') AS t(id bigint)",
                             "stack depth limit exceeded", " by the parser")
        # a body that starts with "{" and is cut off is not JSON: the parse error is
        # dropped and the status reported
        r["bad json"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{cat}','db','badjson') AS t(id bigint)",
                                 "the REST catalog returned HTTP 500 for the table", " with the status")
        # #1793: one fixture per catalog behaviour, as the shell starts them.
        def start_fx(name, *args):
            port = pick_port(39 + len(fx_srvs) % 9)  # slots 39-47; pick_port walks past a busy port
            fout = work / f"{name}.out"
            fx_srvs.append(subprocess.Popen(
                [sys.executable, str(TEST / "iceberg_rest_server.py"), "--port", str(port),
                 "--log", str(work / f"{name}.log"), "--token", TOKEN,
                 "--metadata-location", mdloc, *args],
                stdout=open(fout, "w"), stderr=subprocess.STDOUT))
            # Up to 30 s, less when the fixture exits; a fixture that never says READY
            # stops the run (#2165), as the shell's pgc_await_ready does, rather than
            # leaving its arms to read whatever answers on the port. test_runshape.py
            # tests await_ready itself.
            await_ready(fout, fx_srvs[-1], f"REST catalog fixture {name} on port {port}")
            return f"http://127.0.0.1:{port}"

        def nslist(c):
            return _rows(dsn, f"SELECT string_agg(ns, ',' ORDER BY ns) FROM pgcolumnar.iceberg_rest_namespaces('{c}') AS ns")

        def tlist(c, ns):
            return _rows(dsn, f"SELECT string_agg(t, ',' ORDER BY t) FROM pgcolumnar.iceberg_rest_tables('{c}','{ns}') AS t")

        def scan(c, ns):
            return _rows(dsn, f"SELECT id || '|' || region || '|' || amount FROM "
                              f"pgcolumnar.iceberg_rest_scan('{c}','{ns}','events') {cols} ORDER BY id")

        def location(c):
            return _rows(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{c}','db','events')")

        # #2435: a schemeless metadata-location is a local path too
        bcat = start_fx("bare", "--namespace", "db", "--table", "events", "--metadata-location", str(md))
        r["local bare"] = _refusal(dsn, off + f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{bcat}','db','events') "
                                              f"AS t(id bigint)",
                                   "named a local metadata-location", " naming the local location")
        r["local bare optin"] = scan(bcat, "db")
        # An s3a:// location is remote: the reader maps it to s3://, so the local check
        # must too. With the opt-in off it must reach the object-store path, where the
        # vended endpoint is outside the allow-list (42501), never the local refusal (22023).
        s3acat = start_fx("s3a", "--namespace", "db", "--table", "events", "--metadata-location",
                          "s3a://pgc-rest-s3a/warehouse/events/metadata/v1.metadata.json",
                          "--vend-key", "AKIDS3A", "--vend-secret", "s3asecret",
                          "--vend-region", "us-east-1", "--vend-endpoint", "http://192.0.2.1:9000")
        r["local s3a"] = _refusal(dsn, off + f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{s3acat}','db','events') "
                                             f"AS t(id bigint)",
                                  "is not in pgcolumnar.objstore_allowed_endpoints", " by the endpoint allow-list")
        ncat = start_fx("nested", "--namespace", "db.x", "--table", "events", "--extra-table", "more",
                        "--extra-namespace", "db.x.y", "--extra-namespace", "aa",
                        "--namespace-separator", "%2E", "--page-size", "1")
        r["nested namespaces"] = nslist(ncat)
        r["nested tables"] = tlist(ncat, "db.x")
        r["nested scan"] = scan(ncat, "db.x")
        scat = start_fx("slashpfx", "--namespace", "db", "--table", "events", "--prefix", "catalogs/main")
        r["slash location"] = location(scat)
        r["slash scan"] = scan(scat, "db")
        r["slash namespaces"] = nslist(scat)
        r["slash tables"] = tlist(scat, "db")
        dcat = start_fx("defpfx", "--namespace", "db", "--table", "events", "--prefix", "wh1",
                        "--prefix-in-defaults")
        r["defaults location"] = location(dcat)
        r["defaults tables"] = tlist(dcat, "db")
        wcat = start_fx("whcat", "--namespace", "db", "--table", "events", "--prefix", "whp",
                        "--warehouse", "wh1")
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"CREATE SERVER irs_wh FOREIGN DATA WRAPPER pgcolumnar_iceberg_catalog "
                      f"OPTIONS (catalog_uri '{wcat}', warehouse 'wh1')")
            c.execute(f"CREATE USER MAPPING FOR CURRENT_USER SERVER irs_wh OPTIONS (token '{TOKEN}')")
        r["warehouse namespaces"] = nslist("irs_wh")
        r["warehouse tables"] = tlist("irs_wh", "db")
        # #1859 review: catalogs that bend the spec, and the defensive refusals.
        r["flat namespaces"] = nslist(start_fx("flat", "--namespace", "a.b", "--table", "events",
                                               "--extra-namespace", "c", "--top-level-all"))
        r["flat ignore parent"] = nslist(start_fx("flatig", "--namespace", "a.b", "--table", "events",
                                                  "--extra-namespace", "c", "--top-level-all",
                                                  "--ignore-parent"))
        c = start_fx("parent400", "--namespace", "a", "--table", "events", "--parent-status", "400")
        r["parent 400"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_namespaces('{c}')",
                                   "the REST catalog returned HTTP 400 for the namespaces",
                                   " with the catalog's 400")
        r["prec3 location"] = location(start_fx(
            "prec3", "--namespace", "db", "--table", "events", "--prefix", "ovr", "--config-json",
            '{"defaults":{"prefix":"dft"},"prefix":"top","overrides":{"prefix":"ovr"}}'))
        r["prec2 location"] = location(start_fx(
            "prec2", "--namespace", "db", "--table", "events", "--prefix", "top", "--config-json",
            '{"defaults":{"prefix":"dft"},"prefix":"top","overrides":{}}'))
        c = start_fx("badsep", "--namespace", "db", "--table", "events", "--config-json",
                     '{"defaults":{},"overrides":{"namespace-separator":"%G1"}}')
        r["bad separator"] = _refusal(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{c}','db','events')",
                                      'advertised an invalid namespace-separator "%G1"', " invalid separator")
        c = start_fx("badpfx", "--namespace", "db", "--table", "events", "--config-json",
                     '{"defaults":{},"overrides":{"prefix":"a/../b"}}')
        r["bad prefix"] = _refusal(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{c}','db','events')",
                                   'advertised an invalid prefix "a/../b"', " invalid prefix")
        deep64 = ".".join(f"l{i}" for i in range(1, 65))
        c = start_fx("deep64", "--namespace", "db", "--table", "events", "--extra-namespace", deep64)
        r["depth 64"] = _rows(dsn, f"SELECT max(length(ns) - length(replace(ns, '.', '')) + 1) "
                                   f"FROM pgcolumnar.iceberg_rest_namespaces('{c}') AS ns")
        c = start_fx("deep65", "--namespace", "db", "--table", "events", "--extra-namespace", deep64 + ".l65")
        r["depth 65"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_namespaces('{c}')",
                                 "nests namespaces deeper than 64 levels", " deeper than 64")
        for mode in ("same", "cycle"):
            c = start_fx(f"{mode}page", "--namespace", "db", "--table", "events", "--bad-page-token", mode)
            r[f"{mode} token"] = _refusal(
                dsn, f"SET statement_timeout = '30s'; SELECT * FROM pgcolumnar.iceberg_rest_tables('{c}','db')",
                "returned the same page token twice for the table list", " repeated token")
        # Every page's document stays in memory until the list is built, so the pages
        # together get the one-response cap: 15 pages of 4 MiB list, 17 are refused.
        padded = {n: start_fx(f"pad{n}", "--namespace", "db", "--table", "events",
                              "--padded-pages", f"{n}:{4 * 1024 * 1024}") for n in (15, 17)}
        r["padded 15"] = _rows(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{padded[15]}','db')")
        r["padded 17"] = _refusal(
            dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{padded[17]}','db')",
            "the REST catalog table list is larger than 64 MiB across its pages", " over the cap")

        # #1865: a namespace level that holds a dot. This catalog (separator %1F)
        # keeps its table in the one level "db.x" and also has the two levels db, x.
        dcat2 = start_fx("dotlevel", "--namespace-levels", '["db.x"]', "--table", "events",
                         "--extra-namespace", "db.x")
        r["dot levels"] = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text, ' ' "
                                     "ORDER BY array_to_json(ns)::text COLLATE \"C\") "
                                     f"FROM pgcolumnar.iceberg_rest_namespace_levels('{dcat2}') AS ns")
        r["dot names"] = _rows(dsn, "SELECT string_agg(ns, ' ' ORDER BY ns COLLATE \"C\") "
                                    f"FROM pgcolumnar.iceberg_rest_namespaces('{dcat2}') AS ns")
        r["dot tables"] = _rows(dsn, "SELECT string_agg(t, ',' ORDER BY t) "
                                     f"FROM pgcolumnar.iceberg_rest_tables('{dcat2}', ARRAY['db.x']) AS t")
        r["dot location"] = _rows(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{dcat2}', ARRAY['db.x'], 'events')")
        r["dot scan"] = _rows(dsn, f"SELECT id || '|' || region || '|' || amount FROM "
                                   f"pgcolumnar.iceberg_rest_scan('{dcat2}', ARRAY['db.x'], 'events') {cols} ORDER BY id")
        r["dot roundtrip"] = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text || '=' || t, ' ' ORDER BY t) "
                                        f"FROM pgcolumnar.iceberg_rest_namespace_levels('{dcat2}') AS ns, "
                                        f"LATERAL pgcolumnar.iceberg_rest_tables('{dcat2}', ns) AS t "
                                        "WHERE ns = ARRAY['db.x']")
        r["dot text form"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}','db.x')",
                                      "no such namespace", " for db, x")
        r["array same ns"] = _rows(dsn, "SELECT string_agg(t, ',' ORDER BY t) "
                                        f"FROM pgcolumnar.iceberg_rest_tables('{ncat}', ARRAY['db','x']) AS t")
        r["array sep level"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{ncat}', ARRAY['db.x'])",
                                        'the namespace level "db.x" contains the catalog\'s namespace separator',
                                        " with the level named")
        c = start_fx("dotsep", "--namespace-levels", '["db.x"]', "--table", "events",
                     "--namespace-separator", "%2E")
        r["dotsep listed"] = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text, ' ') "
                                        f"FROM pgcolumnar.iceberg_rest_namespace_levels('{c}') AS ns")
        r["doc unfiltered"] = _refusal(dsn, f"SELECT ns, t FROM pgcolumnar.iceberg_rest_namespace_levels('{c}') AS ns, "
                                            f"LATERAL pgcolumnar.iceberg_rest_tables('{c}', ns) AS t",
                                            'the namespace level "db.x" contains the catalog\'s namespace separator',
                                            " on the dotted level")
        r["doc filter"] = _rows(dsn, "SELECT coalesce(string_agg(array_to_json(ns)::text || '=' || t, ' '), 'no rows') "
                                     f"FROM pgcolumnar.iceberg_rest_namespace_levels('{c}') AS ns, "
                                     f"LATERAL pgcolumnar.iceberg_rest_tables('{c}', ns) AS t "
                                     "WHERE NOT EXISTS (SELECT FROM unnest(ns) AS level WHERE level LIKE '%.%')")
        c = start_fx("uslevel", "--namespace-levels", '["db\\u001fx"]', "--table", "events")
        r["doc filter default"] = _rows(dsn, "SELECT coalesce(string_agg(array_to_json(ns)::text || '=' || t, ' '), 'no rows') "
                                             f"FROM pgcolumnar.iceberg_rest_namespace_levels('{c}') AS ns, "
                                             f"LATERAL pgcolumnar.iceberg_rest_tables('{c}', ns) AS t "
                                             "WHERE NOT EXISTS (SELECT FROM unnest(ns) AS level WHERE strpos(level, chr(31)) > 0)")
        r["sep escaped"] = _sep_level_shown(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}', E'db\\x1fx')")
        c = start_fx("hisep", "--namespace-levels", '["\\u00e9"]', "--table", "events",
                     "--namespace-separator", "%C3")
        r["sep high byte"] = _rows(dsn, "SELECT string_agg(t, ',' ORDER BY t) "
                                        f"FROM pgcolumnar.iceberg_rest_tables('{c}', ARRAY[E'\\xc3\\xa9']) AS t")
        # A level is text in the database encoding. In a LATIN1 database "é" is the
        # one byte E9, so the dot after it is a whole character: refused.
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE DATABASE latin1db ENCODING 'LATIN1' LOCALE 'C' TEMPLATE template0")
        l1dsn = cluster.dsn(dbname="latin1db") + " client_encoding=UTF8"
        with psycopg.connect(l1dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION pgcolumnar")
        r["latin1 sep"] = _refusal(l1dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{ncat}', ARRAY[E'\\xe9.x'])",
                                   "contains the catalog's namespace separator", " with the level named")
        r["sep newline"] = _sep_level_shown(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}', E'db\\x1f\\nx')")
        r["array empty"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}', ARRAY[]::text[])",
                                    "a namespace array must hold at least one level", " as empty")
        r["array null"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}', ARRAY['db',NULL])",
                                   "a namespace level must not be NULL", " as NULL")
        r["array 2d"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}', ARRAY[['db'],['x']])",
                                 "a namespace array must have one dimension", " as 2-D")
        # #1891: an empty namespace level is sent as given. A catalog 404 for a
        # namespace with an empty level carries a hint that names the level.
        for key, sql, phrase, label in (
            ("empty text doubled", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}','db..x')",
             "Level 2 of 3 of the namespace is empty", " hint level 2"),
            ("empty text trailing", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}','db.')",
             "Level 2 of 2 of the namespace is empty", " hint level 2"),
            ("empty text whole", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}','')",
             "Level 1 of 1 of the namespace is empty", " hint level 1"),
            ("empty array level", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}', ARRAY['db',''])",
             "Level 2 of 2 of the namespace is empty", " hint level 2"),
            ("empty array scan", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{dcat2}', ARRAY[''], 'events') AS t(id bigint)",
             "Level 1 of 1 of the namespace is empty", " hint level 1"),
            ("empty text location", f"SELECT pgcolumnar.iceberg_rest_table_location('{dcat2}', '.db', 'events')",
             "Level 1 of 2 of the namespace is empty", " hint level 1"),
            ("empty no hint", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dcat2}','db.y')",
             "of the namespace is empty", " with the hint"),
        ):
            r[key] = _refusal(dsn, sql, phrase, label)
        # This catalog keeps its table in the namespace db, '' (an empty level).
        # It also serves db, '', x, a child of db, '' (#1939), and db, '', x, y
        # below it, so the walk must name an empty level between two others.
        ecat = start_fx("emptylevel", "--namespace-levels", '["db",""]', "--table", "events",
                        "--extra-namespace", "db..x.y")
        r["empty listed"] = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text, ' ' "
                                       "ORDER BY array_to_json(ns)::text COLLATE \"C\") "
                                       f"FROM pgcolumnar.iceberg_rest_namespace_levels('{ecat}') AS ns")
        r["empty child"] = _rows(dsn, "SELECT count(*) FILTER (WHERE ns = ARRAY['db','','x']) || ' of ' || count(*) "
                                      f"FROM pgcolumnar.iceberg_rest_namespace_levels('{ecat}') AS ns")
        r["empty grandchild"] = _rows(dsn, "SELECT count(*) FILTER (WHERE ns = ARRAY['db','','x','y']) "
                                           "|| ' of ' || count(*) "
                                           f"FROM pgcolumnar.iceberg_rest_namespace_levels('{ecat}') AS ns")
        r["empty text listed"] = _rows(dsn, "SELECT string_agg(ns, ',' ORDER BY ns COLLATE \"C\") "
                                            f"FROM pgcolumnar.iceberg_rest_namespaces('{ecat}') AS ns")
        r["empty tables"] = _rows(dsn, "SELECT string_agg(t, ',' ORDER BY t) "
                                       f"FROM pgcolumnar.iceberg_rest_tables('{ecat}', ARRAY['db','']) AS t")
        r["empty text tables"] = _rows(dsn, "SELECT string_agg(t, ',' ORDER BY t) "
                                            f"FROM pgcolumnar.iceberg_rest_tables('{ecat}', 'db.') AS t")
        r["empty location"] = _rows(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{ecat}', ARRAY['db',''], 'events')")
        r["empty scan"] = _rows(dsn, f"SELECT id || '|' || region || '|' || amount FROM "
                                     f"pgcolumnar.iceberg_rest_scan('{ecat}', ARRAY['db',''], 'events') {cols} ORDER BY id")
        r["empty roundtrip"] = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text || '=' || t, ' ' ORDER BY t) "
                                          f"FROM pgcolumnar.iceberg_rest_namespace_levels('{ecat}') AS ns, "
                                          f"LATERAL pgcolumnar.iceberg_rest_tables('{ecat}', ns) AS t "
                                          "WHERE ns = ARRAY['db','']")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE SERVER irs_empty FOREIGN DATA WRAPPER pgcolumnar_iceberg_catalog "
                         f"OPTIONS (catalog_uri '{ecat}')")
            conn.execute(f"CREATE USER MAPPING FOR postgres SERVER irs_empty OPTIONS (token '{TOKEN}')")
        r["empty server"] = _rows(dsn, "SELECT string_agg(t, ',' ORDER BY t) "
                                       "FROM pgcolumnar.iceberg_rest_tables('irs_empty', ARRAY['db','']) AS t")
        # The other 404 (42P01, no such table) carries the same hint.
        r["empty missing table"] = _refusal(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{ecat}', ARRAY['db',''], 'nosuch')",
                                            "Level 2 of 2 of the namespace is empty", " hint level 2")
        # #1922: a namespace whose only level is empty is refused (22023) before
        # any request names it. This fixture serves [""] and answers "//".
        ocat = start_fx("emptyonly", "--namespace-levels", '[""]', "--table", "events")
        olog = work / "emptyonly.log"
        listed = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text, ' ') "
                            f"FROM pgcolumnar.iceberg_rest_namespace_levels('{ocat}') AS ns")
        # An empty ?parent= is a query value, not a path segment, so the walk
        # still asks for the children of ARRAY[''].
        empty_parent = sum(1 for ln in olog.read_text().splitlines() if "?parent= " in ln)
        r["only listed"] = f"{listed} empty parent requests={empty_parent}"
        r["only tables"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{ocat}', ARRAY[''])",
                                    "Level 1 of 1 of the namespace is empty", " hint level 1")
        r["only location"] = _refusal(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{ocat}', '', 'events')",
                                      "Level 1 of 1 of the namespace is empty", " hint level 1")
        r["only scan"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{ocat}', '', 'events') AS t(id bigint)",
                                  "Level 1 of 1 of the namespace is empty", " hint level 1")
        r["only filter"] = _rows(dsn, "SELECT coalesce(string_agg(array_to_json(ns)::text || '=' || t, ' '), 'no rows') "
                                      f"FROM pgcolumnar.iceberg_rest_namespace_levels('{ocat}') AS ns, "
                                      f"LATERAL pgcolumnar.iceberg_rest_tables('{ocat}', ns) AS t "
                                      "WHERE NOT EXISTS (SELECT FROM unnest(ns) AS level WHERE strpos(level, chr(31)) > 0) "
                                      "AND ns <> ARRAY['']")
        # The Apache Iceberg REST catalog reads an empty ?parent= as ARRAY[''].
        # This fixture does too, and serves ARRAY['','x'].
        kcat = start_fx("emptykids", "--namespace-levels", '["","x"]', "--table", "events",
                        "--honour-empty-parent")
        klog = work / "emptykids.log"
        r["kids levels"] = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text, ' ' ORDER BY ns) "
                                      f"FROM pgcolumnar.iceberg_rest_namespace_levels('{kcat}') AS ns")
        r["kids text"] = _rows(dsn, "SELECT string_agg(quote_literal(ns), ' ' ORDER BY ns COLLATE \"C\") "
                                    f"FROM pgcolumnar.iceberg_rest_namespaces('{kcat}') AS ns")
        r["kids filter"] = _rows(dsn, "SELECT coalesce(string_agg(array_to_json(ns)::text || '=' || t, ' '), 'no rows') "
                                      f"FROM pgcolumnar.iceberg_rest_namespace_levels('{kcat}') AS ns, "
                                      f"LATERAL pgcolumnar.iceberg_rest_tables('{kcat}', ns) AS t "
                                      "WHERE NOT EXISTS (SELECT FROM unnest(ns) AS level WHERE strpos(level, chr(31)) > 0) "
                                      "AND ns <> ARRAY['']")
        # The refusal needs no catalog, so it comes before any request.
        r["only down location"] = _refusal(dsn, "SELECT pgcolumnar.iceberg_rest_table_location('http://127.0.0.1:1', '', 'events')",
                                           "Level 1 of 1 of the namespace is empty", " hint level 1")
        r["only down tables"] = _refusal(dsn, "SELECT * FROM pgcolumnar.iceberg_rest_tables('http://127.0.0.1:1', ARRAY[''])",
                                         "Level 1 of 1 of the namespace is empty", " hint level 1")
        # The OAuth server form fetches a token (a POST carrying the client
        # secret) before it reads the namespace; the refusal must come first.
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE SERVER irs_down FOREIGN DATA WRAPPER pgcolumnar_iceberg_catalog "
                         "OPTIONS (catalog_uri 'http://127.0.0.1:1')")
            conn.execute("CREATE USER MAPPING FOR CURRENT_USER SERVER irs_down "
                         "OPTIONS (oauth_client_id 'a', oauth_client_secret 'b')")
        r["only down oauth location"] = _refusal(dsn, "SELECT pgcolumnar.iceberg_rest_table_location('irs_down', '', 'events')",
                                                 "Level 1 of 1 of the namespace is empty", " hint level 1")
        r["only down oauth scan"] = _refusal(dsn, "SELECT * FROM pgcolumnar.iceberg_rest_scan('irs_down', '', 'events') AS t(id bigint)",
                                             "Level 1 of 1 of the namespace is empty", " hint level 1")
        r["only empty segment"] = str(sum(1 for ln in (olog.read_text() + klog.read_text()).splitlines()
                                          if re.match(r"GET [^ ?]*//", ln)))
        # #1931: an empty table name makes the path /v1/namespaces/db/tables/.
        # It is refused (22023) before any request, including the token request.
        tcat = start_fx("emptytable", "--table", "events")
        tlog = work / "emptytable.log"
        for key, sql in (
            ("table empty location", f"SELECT pgcolumnar.iceberg_rest_table_location('{tcat}', 'db', '')"),
            ("table empty scan", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{tcat}', 'db', '') AS t(id bigint)"),
            ("table empty array location", f"SELECT pgcolumnar.iceberg_rest_table_location('{tcat}', ARRAY['db'], '')"),
            ("table empty array scan", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{tcat}', ARRAY['db'], '') AS t(id bigint)"),
            ("table empty down location", "SELECT pgcolumnar.iceberg_rest_table_location('http://127.0.0.1:1', 'db', '')"),
            ("table empty oauth location", "SELECT pgcolumnar.iceberg_rest_table_location('irs_down', 'db', '')"),
            ("table empty oauth scan", "SELECT * FROM pgcolumnar.iceberg_rest_scan('irs_down', 'db', '') AS t(id bigint)"),
        ):
            r[key] = _refusal(dsn, sql, "the table name is empty", " as empty")
        # The control proves the fixture's log records requests.
        r["table empty control"] = _rows(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{tcat}', 'db', 'events')")
        tlines = tlog.read_text().splitlines() if tlog.is_file() else []
        r["table empty segment"] = (
            f"loadTable events={sum(1 for ln in tlines if re.match(r'GET [^ ?]*/tables/events ', ln))} "
            f"empty table segment={sum(1 for ln in tlines if re.match(r'GET [^ ?]*/tables/ ', ln))}")
        # #1948: a table name, or a namespace whose path segment is '.' or '..',
        # makes a dot segment, which a normalising server or proxy removes. It is
        # refused (22023) before any request, including the token request.
        # dottable serves a table named '..', dotns the namespace ARRAY['..'].
        dot_hint = {"T": ('A table named "." or ".." cannot be sent in a request path.', " hint table"),
                    "N": ('A namespace whose levels, joined with the catalog\'s separator, read "." or ".." cannot be sent in a request path.', " hint namespace")}
        dtcat = start_fx("dottable", "--table", "..")
        dtlog = work / "dottable.log"
        dncat = start_fx("dotns", "--namespace-levels", '[".."]', "--table", "events")
        dnlog = work / "dotns.log"
        for key, kind, sql in (
            ('dot table location dd', "T", f"SELECT pgcolumnar.iceberg_rest_table_location('{dtcat}', 'db', '..')"),
            ('dot table location d', "T", f"SELECT pgcolumnar.iceberg_rest_table_location('{dtcat}', 'db', '.')"),
            ('dot table scan dd', "T", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{dtcat}', 'db', '..') AS t(id bigint)"),
            ('dot table scan d', "T", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{dtcat}', 'db', '.') AS t(id bigint)"),
            ('dot table array location', "T", f"SELECT pgcolumnar.iceberg_rest_table_location('{dtcat}', ARRAY['db'], '..')"),
            ('dot table array scan', "T", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{dtcat}', ARRAY['db'], '.') AS t(id bigint)"),
            ('dot table down location', "T", "SELECT pgcolumnar.iceberg_rest_table_location('http://127.0.0.1:1', 'db', '..')"),
            ('dot table oauth location', "T", "SELECT pgcolumnar.iceberg_rest_table_location('irs_down', 'db', '..')"),
            ('dot table oauth scan', "T", "SELECT * FROM pgcolumnar.iceberg_rest_scan('irs_down', 'db', '.') AS t(id bigint)"),
            ('dot ns tables dd', "N", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dncat}', ARRAY['..'])"),
            ('dot ns tables d', "N", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dncat}', ARRAY['.'])"),
            ('dot ns location d', "N", f"SELECT pgcolumnar.iceberg_rest_table_location('{dncat}', ARRAY['.'], 'events')"),
            ('dot ns scan dd', "N", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{dncat}', ARRAY['..'], 'events') AS t(id bigint)"),
            ('dot ns down tables', "N", "SELECT * FROM pgcolumnar.iceberg_rest_tables('http://127.0.0.1:1', ARRAY['..'])"),
            ('dot ns oauth tables', "N", "SELECT * FROM pgcolumnar.iceberg_rest_tables('irs_down', ARRAY['..'])"),
            ('dot ns oauth location', "N", "SELECT pgcolumnar.iceberg_rest_table_location('irs_down', ARRAY['.'], 'events')"),
            ('dot ns oauth scan', "N", "SELECT * FROM pgcolumnar.iceberg_rest_scan('irs_down', ARRAY['..'], 'events') AS t(id bigint)"),
        ):
            r[key] = _hint_refusal(dsn, sql, *dot_hint[kind])
        # The walk asks for the children of ARRAY['..'] with ?parent=.., a query
        # value, which RFC 3986 dot-segment removal does not touch: it walks on.
        dlisted = _rows(dsn, "SELECT string_agg(array_to_json(ns)::text, ' ') "
                             f"FROM pgcolumnar.iceberg_rest_namespace_levels('{dncat}') AS ns")
        r["dot walk levels"] = f"{dlisted} parent requests={dnlog.read_text().count('?parent=.. ')}"
        dtext = _rows(dsn, f"SELECT string_agg(ns, ' ') FROM pgcolumnar.iceberg_rest_namespaces('{dncat}') AS ns")
        r["dot walk text"] = f"{dtext} parent requests={dnlog.read_text().count('?parent=.. ')}"
        # With the separator %2E, ['',''] makes the segment %2E, which a
        # normaliser may decode to '.'. Refused after /v1/config names the separator.
        dscat = start_fx("dotjoin", "--namespace-separator", "%2E", "--namespace-levels", '["",""]',
                         "--table", "events")
        dslog = work / "dotjoin.log"
        for key, kind, sql in (
            ('dot sep tables', "N", f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dscat}', '.')"),
            ('dot sep location', "N", f"SELECT pgcolumnar.iceberg_rest_table_location('{dscat}', '..', 'events')"),
            ('dot sep scan', "N", f"SELECT * FROM pgcolumnar.iceberg_rest_scan('{dscat}', ARRAY['',''], 'events') AS t(id bigint)"),
        ):
            r[key] = _hint_refusal(dsn, sql, *dot_hint[kind])
        # Controls: a name that only contains dots is not a dot segment.
        docat = start_fx("dotok", "--namespace-levels", '["..."]', "--table", ".hidden",
                         "--extra-table", "a.b")
        dolog = work / "dotok.log"
        r["dot ok tables"] = _rows(dsn, "SELECT string_agg(t, ',' ORDER BY t COLLATE \"C\") "
                                        f"FROM pgcolumnar.iceberg_rest_tables('{docat}', ARRAY['...']) AS t")
        r["dot ok location"] = _rows(dsn, f"SELECT pgcolumnar.iceberg_rest_table_location('{docat}', ARRAY['...'], '.hidden')")
        r["dot ok multi"] = _refusal(dsn, f"SELECT * FROM pgcolumnar.iceberg_rest_tables('{dncat}', ARRAY['db','..'])",
                                     "the REST catalog has no such namespace", " by the catalog's 404")
        dlines = []
        for lg in (dtlog, dnlog, dslog, dolog):
            dlines += lg.read_text().splitlines() if lg.is_file() else []
        hidden_loads = sum(1 for ln in dlines if re.match(r"GET [^ ?]*/tables/\.hidden ", ln))
        dot_segments = sum(1 for ln in dlines if re.match(r"GET [^ ?]*/(\.|%2[Ee]){1,2}[/? ]", ln))
        r["dot segment requests"] = f"loadTable .hidden={hidden_loads} dot segment={dot_segments}"
        r["array strict"] = _rows(dsn, f"SELECT count(*) FROM pgcolumnar.iceberg_rest_tables('{dcat2}', NULL::text[])")

        r["survived"] = _survived(dsn, log, before)
        yield r
    finally:
        _pg_ctl(cluster, ["-D", str(datadir), "-m", "immediate", "-w", "stop"], {})
        srv.kill()
        srv.wait()
        promo_srv.kill()
        promo_srv.wait()
        for fx in fx_srvs:
            fx.kill()
            fx.wait()
        shutil.rmtree(work, ignore_errors=True)


def _sep_level_shown(dsn, sql):
    """-> the level as the separator refusal names it, with a control byte shown
    as ^X (as cat -v does), or the whole outcome when the message differs."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as conn:
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        msg = "".join("^" + chr(ord(ch) + 64) if ord(ch) < 32 else ch
                      for ch in (exc.diag.message_primary or str(exc)))
        m = re.search(r'the namespace level "(.*)" contains', msg)
        return m.group(1) if m else msg
    return "no error"


def _declined(irs, expect):
    if isinstance(irs, dict):
        return False
    expect.cannot_run("MISSING_DEPENDENCY" if irs == "objstore" else "ABSENT_FIXTURE",
                      "the object-store module is not installed" if irs == "objstore"
                      else "iceberg warehouse data files are missing")
    return True


def test_the_rest_scan_fixture_server_is_up(irs, expect):
    """The shell skips the whole suite without python3, the object-store module or the
    committed warehouse, under these names."""
    expect.require_module("json", name="python3 is needed")
    if irs == "objstore":
        expect.cannot_run("MISSING_DEPENDENCY", "pgcolumnar_objstore.so is not in the pkglibdir",
                          name="the object-store module is not installed")
        return
    if irs == "fixture":
        expect.cannot_run("ABSENT_FIXTURE", "the committed iceberg warehouse is not in this tree",
                          name="iceberg warehouse data files are missing")
        return
    expect.text(str(irs["server up"]), "1", "premise: rest fixture server is up")


def test_the_catalog_reports_the_relocated_metadata_location(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["location"], irs["mdloc"], "the catalog reports the relocated metadata location")


def test_iceberg_rest_scan_returns_the_five_current_snapshot_rows(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["via rest"], "1|eu|10\n2|eu|20\n3|us|30\n4|us|40\n5|us|50",
                "iceberg_rest_scan returns the five current-snapshot rows")


def test_iceberg_rest_scan_matches_iceberg_scan_of_the_same_table(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["via rest"], irs["direct"],
                "iceberg_rest_scan matches iceberg_scan of the same table (same oracle)")


def test_iceberg_rest_scan_projects_and_reorders_by_field_id(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["projected"], "10|1\n20|2\n30|3\n40|4\n50|5",
                "iceberg_rest_scan projects and reorders by field id (amount, id)")


def test_the_promoted_table_rest_server_is_up(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(str(irs["promo server up"]), "1", "premise: the promoted-table rest fixture server is up")


def test_iceberg_rest_scan_reads_a_promoted_tables_old_and_new_files(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["promo"],
                "1|-2147483648|1.5|1.25\n2|-1|-2.25|-3.50\n3|0|0.5|0.00\n4|2|1024.75|99999999.99\n"
                "5|2147483647|3.4028234663852886e+38|-0.01\n6|7|-0.125|10.10\n7|2|2|2.00\n"
                "8|5000000000|3.25|123456789012345678.90\n9|2|0.1|-1.00",
                "iceberg_rest_scan reads a promoted table's old and new files as the promoted types")


def test_iceberg_rest_namespaces_lists_the_catalogs_namespaces(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["namespaces"], "db", "iceberg_rest_namespaces lists the catalog's namespaces")


def test_iceberg_rest_tables_lists_a_namespaces_tables(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["tables"], "events", "iceberg_rest_tables lists a namespace's tables")


def test_iceberg_rest_scan_of_an_unknown_table_is_a_clean_not_found(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["unknown"], "42P01 by the catalog's 404",
                "iceberg_rest_scan of an unknown table is a clean not-found (42P01)")



def test_a_rest_catalogs_file_metadata_location_is_refused_without_the_opt_in(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["local file"], "22023 naming the local location",
                "a REST catalog's file:// metadata-location is refused without the opt-in (22023, #2435)")


def test_a_non_superuser_cannot_turn_the_local_metadata_opt_in_on(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["local optin role"], "42501 naming the setting",
                "a role that is not a superuser cannot turn the local metadata opt-in on (42501, #2435)")


def test_iceberg_rest_tables_of_an_absent_namespace_is_the_catalogs_404(irs, expect):
    expect.text(irs["list other ns"], "3F000 by the catalog's 404",
                "iceberg_rest_tables of a namespace the catalog does not have is the catalog's 404")


def test_iceberg_rest_scan_in_an_absent_namespace_is_the_catalogs_404(irs, expect):
    expect.text(irs["scan other ns"], "3F000 by the catalog's 404",
                "iceberg_rest_scan of a table in a namespace the catalog does not have is the catalog's 404")

def test_the_catalogs_404_message_reaches_the_error_detail(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["detail"], "42P01 with the catalog's message",
                "the catalog's 404 message reaches the error detail")


def test_the_catalogs_namespace_404_message_reaches_the_error_detail(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["ns detail"], "3F000 with the catalog's message",
                "the catalog's namespace 404 message reaches the error detail")


def test_the_catalogs_403_message_reaches_the_error_detail(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["403 detail"], "28000 with the catalog's message",
                "the catalog's 403 message reaches the error detail")


def test_the_catalogs_500_message_reaches_the_error_detail(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["500 detail"], "08P01 with the catalog's message",
                "the catalog's 500 message reaches the error detail")


def test_a_catalog_error_body_too_deep_to_parse_raises_its_stack_error(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["deep"], "54001 by the parser",
                "a catalog error body too deep to parse raises its stack error (54001)")


def test_a_malformed_catalog_error_body_still_reports_the_status(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["bad json"], "08P01 with the status",
                "a malformed catalog error body still reports the status (08P01)")


def test_the_backend_is_still_up_after_the_rest_read(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["survived"], "1", "backend still up after the REST read")


ROWS5 = "1|eu|10\n2|eu|20\n3|us|30\n4|us|40\n5|us|50"


def test_a_rest_catalogs_schemeless_metadata_location_is_refused_without_the_opt_in(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["local bare"], "22023 naming the local location",
                "a REST catalog's schemeless metadata-location is refused without the opt-in (22023, #2435)")


def test_with_the_opt_in_a_schemeless_metadata_location_returns_the_five_rows(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["local bare optin"], ROWS5,
                "control: with the opt-in, a schemeless metadata-location returns the five rows (#2435)")


def test_a_rest_catalogs_s3a_metadata_location_reaches_the_endpoint_allow_list(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["local s3a"], "42501 by the endpoint allow-list",
                "a REST catalog's s3a:// metadata-location reaches the endpoint allow-list, "
                "not the local refusal (42501, #2435)")


def test_nested_namespaces_iceberg_rest_namespaces_lists_every_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["nested namespaces"], "aa,db,db.x,db.x.y",
                "nested namespaces: iceberg_rest_namespaces lists every level, page by page")


def test_nested_namespaces_iceberg_rest_tables_lists_both_pages(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["nested tables"], "events,more",
                "nested namespaces: iceberg_rest_tables of db.x lists both pages")


def test_nested_namespaces_iceberg_rest_scan_returns_the_five_rows(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["nested scan"], ROWS5,
                "nested namespaces: iceberg_rest_scan of db.x.events returns the five rows")


def test_multi_segment_prefix_iceberg_rest_table_location_resolves(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["slash location"], irs["mdloc"],
                "multi-segment prefix: iceberg_rest_table_location resolves the table")


def test_multi_segment_prefix_iceberg_rest_scan_returns_the_five_rows(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["slash scan"], ROWS5, "multi-segment prefix: iceberg_rest_scan returns the five rows")


def test_multi_segment_prefix_iceberg_rest_namespaces_lists(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["slash namespaces"], "db",
                "multi-segment prefix: iceberg_rest_namespaces lists the namespaces")


def test_multi_segment_prefix_iceberg_rest_tables_lists(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["slash tables"], "events", "multi-segment prefix: iceberg_rest_tables lists the tables")


def test_prefix_in_config_defaults_iceberg_rest_table_location_resolves(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["defaults location"], irs["mdloc"],
                "prefix in config defaults: iceberg_rest_table_location resolves the table")


def test_prefix_in_config_defaults_iceberg_rest_tables_lists(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["defaults tables"], "events",
                "prefix in config defaults: iceberg_rest_tables lists the tables")


def test_warehouse_server_iceberg_rest_namespaces_sends_the_warehouse(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["warehouse namespaces"], "db",
                "warehouse server: iceberg_rest_namespaces sends the warehouse and lists")


def test_warehouse_server_iceberg_rest_tables_sends_the_warehouse(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["warehouse tables"], "events",
                "warehouse server: iceberg_rest_tables sends the warehouse and lists")


def test_top_level_lists_nested_namespaces_iceberg_rest_namespaces_lists_each_once(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["flat namespaces"], "a,a.b,c",
                "top level lists nested namespaces: iceberg_rest_namespaces lists each once")


def test_catalog_ignores_parent_iceberg_rest_namespaces_lists_each_once(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["flat ignore parent"], "a,a.b,c",
                "catalog ignores ?parent=: iceberg_rest_namespaces lists each once")


def test_catalog_refuses_parent_iceberg_rest_namespaces_fails_with_its_http_400(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["parent 400"], "08P01 with the catalog's 400",
                "catalog refuses ?parent=: iceberg_rest_namespaces fails with its HTTP 400")


def test_config_precedence_a_prefix_in_overrides_wins(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["prec3 location"], irs["mdloc"],
                "config precedence: a prefix in overrides wins over the top-level key and defaults")


def test_config_precedence_a_top_level_prefix_wins_over_defaults(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["prec2 location"], irs["mdloc"],
                "config precedence: a top-level prefix wins over defaults")


def test_an_invalid_namespace_separator_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["bad separator"], "XX001 invalid separator",
                "an invalid namespace-separator %G1 is refused")


def test_an_invalid_prefix_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["bad prefix"], "XX001 invalid prefix", "an invalid prefix a/../b is refused")


def test_namespace_depth_a_namespace_64_levels_deep_is_listed(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["depth 64"], "64", "namespace depth: a namespace 64 levels deep is listed")


def test_namespace_depth_a_namespace_65_levels_deep_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["depth 65"], "54000 deeper than 64",
                "namespace depth: a namespace 65 levels deep is refused")


def test_paging_a_page_token_repeated_at_once_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["same token"], "08P01 repeated token", "paging: a page token repeated at once is refused")


def test_paging_a_page_token_cycle_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["cycle token"], "08P01 repeated token", "paging: a page token cycle A, B, A is refused")


def test_paging_pages_within_the_response_cap_together_still_list(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["padded 15"], "events",
                "paging: 15 pages of 4 MiB (60 MiB in all) still list the namespace's table")


def test_paging_pages_over_the_response_cap_together_are_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["padded 17"], "54000 over the cap",
                "paging: 17 pages of 4 MiB (68 MiB in all) are refused with 54000, not held in memory")


def test_dotted_level_iceberg_rest_namespace_levels_lists_the_level_apart(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dot levels"], '["db","x"] ["db"] ["db.x"]',
                "dotted level: iceberg_rest_namespace_levels lists the level db.x apart from db, x")


def test_dotted_level_iceberg_rest_namespaces_still_dot_joins_the_levels(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dot names"], "db db.x db.x",
                "dotted level: iceberg_rest_namespaces still dot-joins the levels")


def test_dotted_level_iceberg_rest_tables_of_an_array_lists_its_tables(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dot tables"], "events",
                "dotted level: iceberg_rest_tables of ARRAY['db.x'] lists its tables")


def test_dotted_level_iceberg_rest_table_location_of_an_array_resolves(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dot location"], irs["mdloc"],
                "dotted level: iceberg_rest_table_location of ARRAY['db.x'] resolves the table")


def test_dotted_level_iceberg_rest_scan_of_an_array_returns_the_five_rows(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dot scan"], ROWS5,
                "dotted level: iceberg_rest_scan of ARRAY['db.x'] returns the five rows")


def test_dotted_level_a_listed_level_array_passes_back(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dot roundtrip"], '["db.x"]=events',
                "dotted level: a listed level array passes back to iceberg_rest_tables")


def test_dotted_level_the_text_form_still_names_two_levels(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dot text form"], "3F000 for db, x",
                "dotted level: the text form 'db.x' still names the two levels db, x")


def test_text_array_form_names_the_same_namespace_as_the_dotted_text(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["array same ns"], "events,more",
                "text[] form: ARRAY['db','x'] names the same namespace as 'db.x'")


def test_text_array_form_a_level_holding_the_separator_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["array sep level"], "22023 with the level named",
                "text[] form: a level that holds the catalog's separator is refused")


def test_text_array_form_a_listed_level_holding_the_separator_is_not_walked(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["dotsep listed"], '["db.x"]',
                "text[] form: a listed level that holds the separator is listed, not walked")


def test_text_array_form_the_unfiltered_lateral_example_fails_on_a_dotted_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["doc unfiltered"], "22023 on the dotted level",
                "text[] form: the unfiltered LATERAL example fails on a dot-separator catalog")


def test_text_array_form_the_documented_filter_keeps_the_lateral_example_running(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["doc filter"], "no rows",
                "text[] form: the documented filter keeps the LATERAL example running on a dot-separator catalog")


def test_text_array_form_the_documented_filter_keeps_the_lateral_example_running_by_default(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["doc filter default"], "no rows",
                "text[] form: the documented filter keeps the LATERAL example running on a default-separator catalog")


def test_separator_refusal_escapes_a_control_byte_in_the_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["sep escaped"], "db\\x1Fx",
                "separator refusal: a control byte in the refused level is escaped in the message")


def test_separator_refusal_does_not_match_inside_a_utf8_character(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["sep high byte"], "events",
                "separator refusal: a separator byte above 0x7F does not match inside a UTF-8 character")


def test_separator_refusal_in_a_latin1_database_refuses_the_dot_after_e9(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["latin1 sep"], "22023 with the level named",
                "separator refusal: in a LATIN1 database the dot after the byte E9 is refused")


def test_separator_refusal_escapes_a_newline_in_the_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["sep newline"], "db\\x1F\\x0Ax",
                "separator refusal: a newline in the refused level is escaped in the message")


def test_text_array_form_a_null_namespace_array_returns_no_rows(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["array strict"], "0",
                "text[] form: iceberg_rest_tables of a NULL namespace array returns no rows")


def test_text_array_form_an_empty_namespace_array_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["array empty"], "22023 as empty", "text[] form: an empty namespace array is refused")


def test_text_array_form_a_null_level_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["array null"], "22004 as NULL", "text[] form: a NULL level is refused")


def test_text_array_form_a_two_dimensional_namespace_array_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["array 2d"], "22023 as 2-D", "text[] form: a two-dimensional namespace array is refused")



def test_empty_level_a_missing_doubled_dot_gets_a_hint_naming_level_2(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty text doubled"], "3F000 hint level 2",
                "empty level: a missing 'db..x' gets a hint naming level 2")


def test_empty_level_a_missing_trailing_dot_gets_a_hint_naming_level_2(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty text trailing"], "3F000 hint level 2",
                "empty level: a missing 'db.' gets a hint naming level 2")


def test_empty_level_a_missing_empty_text_gets_a_hint_naming_level_1(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty text whole"], "22023 hint level 1",
                "empty level: a missing '' gets a hint naming level 1")


def test_empty_level_a_missing_empty_array_element_gets_a_hint_naming_level_2(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty array level"], "3F000 hint level 2",
                "empty level: a missing ARRAY['db',''] gets a hint naming level 2")


def test_empty_level_iceberg_rest_scan_of_a_missing_empty_element_gets_a_hint(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty array scan"], "22023 hint level 1",
                "empty level: iceberg_rest_scan of a missing ARRAY[''] gets a hint naming level 1")


def test_empty_level_iceberg_rest_table_location_of_a_missing_leading_dot_gets_a_hint(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty text location"], "3F000 hint level 1",
                "empty level: iceberg_rest_table_location of a missing '.db' gets a hint naming level 1")


def test_empty_level_a_missing_namespace_with_no_empty_level_gets_no_hint(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty no hint"], "3F000",
                "empty level: a missing namespace with no empty level gets no empty-level hint")


def test_empty_level_iceberg_rest_namespace_levels_lists_the_empty_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty listed"], '["db","","x","y"] ["db","","x"] ["db",""] ["db"]',
                "empty level: iceberg_rest_namespace_levels lists the namespace db, ''")


def test_empty_level_iceberg_rest_namespace_levels_lists_the_child_of_the_empty_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty child"], "1 of 4",
                "empty level: iceberg_rest_namespace_levels lists the child db, '', x of db, ''")


def test_empty_level_iceberg_rest_namespace_levels_lists_the_child_of_the_middle_empty_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty grandchild"], "1 of 4",
                "empty level: iceberg_rest_namespace_levels lists the child db, '', x, y of db, '', x")


def test_empty_level_iceberg_rest_namespaces_lists_the_text_form_of_each_namespace(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty text listed"], "db,db.,db..x,db..x.y",
                "empty level: iceberg_rest_namespaces lists db, db., db..x and db..x.y")


def test_empty_level_iceberg_rest_tables_of_the_array_form_lists_its_tables(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty tables"], "events",
                "empty level: iceberg_rest_tables of ARRAY['db',''] lists its tables")


def test_empty_level_iceberg_rest_tables_of_the_text_form_lists_its_tables(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty text tables"], "events",
                "empty level: iceberg_rest_tables of the text form 'db.' lists its tables")


def test_empty_level_iceberg_rest_table_location_resolves_the_table(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty location"], irs["mdloc"],
                "empty level: iceberg_rest_table_location of ARRAY['db',''] resolves the table")


def test_empty_level_iceberg_rest_scan_returns_the_five_rows(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty scan"], ROWS5,
                "empty level: iceberg_rest_scan of ARRAY['db',''] returns the five rows")


def test_empty_level_a_listed_level_array_with_an_empty_level_passes_back(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty roundtrip"], '["db",""]=events',
                "empty level: a listed level array with an empty level passes back to iceberg_rest_tables")


def test_empty_level_the_server_form_reaches_the_empty_level(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty server"], "events",
                "empty level: the server form of iceberg_rest_tables reaches ARRAY['db','']")


def test_empty_level_a_missing_table_in_an_empty_level_namespace_gets_a_hint(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["empty missing table"], "42P01 hint level 2",
                "empty level: iceberg_rest_table_location of a missing table in ARRAY['db',''] gets a hint naming level 2")


def test_empty_only_level_iceberg_rest_namespace_levels_asks_for_its_children(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only listed"], '[""] empty parent requests=1',
                "empty only level: iceberg_rest_namespace_levels lists ARRAY[''] and asks for its children with an empty parent")


def test_empty_only_level_iceberg_rest_tables_of_the_array_form_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only tables"], "22023 hint level 1",
                "empty only level: iceberg_rest_tables of ARRAY[''] is refused naming level 1")


def test_empty_only_level_iceberg_rest_table_location_of_the_text_form_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only location"], "22023 hint level 1",
                "empty only level: iceberg_rest_table_location of '' is refused naming level 1")


def test_empty_only_level_iceberg_rest_scan_of_the_text_form_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only scan"], "22023 hint level 1",
                "empty only level: iceberg_rest_scan of '' is refused naming level 1")


def test_empty_only_level_the_documented_filter_keeps_the_lateral_example_running(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only filter"], "no rows",
                "empty only level: the documented filter keeps the LATERAL example running")


def test_empty_only_level_iceberg_rest_namespace_levels_lists_the_child(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["kids levels"], '[""] ["","x"]',
                "empty only level: iceberg_rest_namespace_levels lists the child of ARRAY[''] when the catalog reads an empty parent as ARRAY['']")


def test_empty_only_level_iceberg_rest_namespaces_lists_the_child(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["kids text"], "'' '.x'",
                "empty only level: iceberg_rest_namespaces lists '' and its child '.x'")


def test_empty_only_level_the_documented_filter_reaches_the_child(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["kids filter"], '["","x"]=events',
                "empty only level: the documented filter lets the LATERAL example reach the child of ARRAY['']")


def test_empty_only_level_location_is_refused_when_the_catalog_cannot_be_reached(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only down location"], "22023 hint level 1",
                "empty only level: iceberg_rest_table_location of '' is refused when the catalog cannot be reached")


def test_empty_only_level_tables_is_refused_when_the_catalog_cannot_be_reached(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only down tables"], "22023 hint level 1",
                "empty only level: iceberg_rest_tables of ARRAY[''] is refused when the catalog cannot be reached")


def test_empty_only_level_oauth_server_location_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only down oauth location"], "22023 hint level 1",
                "empty only level: the OAuth server form of iceberg_rest_table_location of '' is refused before the token request")


def test_empty_only_level_oauth_server_scan_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only down oauth scan"], "22023 hint level 1",
                "empty only level: the OAuth server form of iceberg_rest_scan of '' is refused before the token request")


def test_empty_only_level_no_request_has_an_empty_path_segment(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["only empty segment"], "0",
                "empty only level: no request reaches the catalog with an empty path segment")


def test_empty_table_name_location_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty location"], "22023 as empty",
                "empty table name: iceberg_rest_table_location of '' is refused")


def test_empty_table_name_scan_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty scan"], "22023 as empty",
                "empty table name: iceberg_rest_scan of '' is refused")


def test_empty_table_name_array_form_location_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty array location"], "22023 as empty",
                "empty table name: the text[] form of iceberg_rest_table_location of '' is refused")


def test_empty_table_name_array_form_scan_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty array scan"], "22023 as empty",
                "empty table name: the text[] form of iceberg_rest_scan of '' is refused")


def test_empty_table_name_location_is_refused_when_the_catalog_cannot_be_reached(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty down location"], "22023 as empty",
                "empty table name: iceberg_rest_table_location of '' is refused when the catalog cannot be reached")


def test_empty_table_name_oauth_server_location_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty oauth location"], "22023 as empty",
                "empty table name: the OAuth server form of iceberg_rest_table_location of '' is refused before the token request")


def test_empty_table_name_oauth_server_scan_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty oauth scan"], "22023 as empty",
                "empty table name: the OAuth server form of iceberg_rest_scan of '' is refused before the token request")


def test_empty_table_name_the_same_catalog_still_resolves_the_table(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty control"], irs["mdloc"],
                "empty table name: the same catalog still resolves db.events")


def test_empty_table_name_no_request_has_an_empty_table_segment(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs["table empty segment"], "loadTable events=1 empty table segment=0",
                "empty table name: no request reaches the catalog with an empty table segment")


def test_dot_segment_location_of_table_dotdot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table location dd'], "22023 hint table",
                "dot segment: iceberg_rest_table_location of table '..' is refused")


def test_dot_segment_location_of_table_dot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table location d'], "22023 hint table",
                "dot segment: iceberg_rest_table_location of table '.' is refused")


def test_dot_segment_scan_of_table_dotdot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table scan dd'], "22023 hint table",
                "dot segment: iceberg_rest_scan of table '..' is refused")


def test_dot_segment_scan_of_table_dot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table scan d'], "22023 hint table",
                "dot segment: iceberg_rest_scan of table '.' is refused")


def test_dot_segment_array_form_location_of_table_dotdot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table array location'], "22023 hint table",
                "dot segment: the text[] form of iceberg_rest_table_location of table '..' is refused")


def test_dot_segment_array_form_scan_of_table_dot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table array scan'], "22023 hint table",
                "dot segment: the text[] form of iceberg_rest_scan of table '.' is refused")


def test_dot_segment_location_of_table_dotdot_is_refused_when_the_catalog_cannot_be_reached(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table down location'], "22023 hint table",
                "dot segment: iceberg_rest_table_location of table '..' is refused when the catalog cannot be reached")


def test_dot_segment_oauth_server_location_of_table_dotdot_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table oauth location'], "22023 hint table",
                "dot segment: the OAuth server form of iceberg_rest_table_location of table '..' is refused before the token request")


def test_dot_segment_oauth_server_scan_of_table_dot_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot table oauth scan'], "22023 hint table",
                "dot segment: the OAuth server form of iceberg_rest_scan of table '.' is refused before the token request")


def test_dot_segment_tables_of_namespace_dotdot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns tables dd'], "22023 hint namespace",
                "dot segment: iceberg_rest_tables of ARRAY['..'] is refused")


def test_dot_segment_tables_of_namespace_dot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns tables d'], "22023 hint namespace",
                "dot segment: iceberg_rest_tables of ARRAY['.'] is refused")


def test_dot_segment_location_in_namespace_dot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns location d'], "22023 hint namespace",
                "dot segment: iceberg_rest_table_location of ARRAY['.'] is refused")


def test_dot_segment_scan_in_namespace_dotdot_is_refused(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns scan dd'], "22023 hint namespace",
                "dot segment: iceberg_rest_scan of ARRAY['..'] is refused")


def test_dot_segment_tables_of_namespace_dotdot_is_refused_when_the_catalog_cannot_be_reached(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns down tables'], "22023 hint namespace",
                "dot segment: iceberg_rest_tables of ARRAY['..'] is refused when the catalog cannot be reached")


def test_dot_segment_oauth_server_tables_of_namespace_dotdot_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns oauth tables'], "22023 hint namespace",
                "dot segment: the OAuth server form of iceberg_rest_tables of ARRAY['..'] is refused before the token request")


def test_dot_segment_oauth_server_location_in_namespace_dot_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns oauth location'], "22023 hint namespace",
                "dot segment: the OAuth server form of iceberg_rest_table_location of ARRAY['.'] is refused before the token request")


def test_dot_segment_oauth_server_scan_in_namespace_dotdot_is_refused_before_the_token_request(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ns oauth scan'], "22023 hint namespace",
                "dot segment: the OAuth server form of iceberg_rest_scan of ARRAY['..'] is refused before the token request")


def test_dot_segment_tables_of_text_dot_is_refused_when_the_separator_is_2e(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot sep tables'], "22023 hint namespace",
                "dot segment: iceberg_rest_tables of '.' is refused when the catalog's separator is %2E")


def test_dot_segment_location_in_text_dotdot_is_refused_when_the_separator_is_2e(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot sep location'], "22023 hint namespace",
                "dot segment: iceberg_rest_table_location of '..' is refused when the catalog's separator is %2E")


def test_dot_segment_scan_in_two_empty_levels_is_refused_when_the_separator_is_2e(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot sep scan'], "22023 hint namespace",
                "dot segment: iceberg_rest_scan of ARRAY['',''] is refused when the catalog's separator is %2E")


def test_dot_segment_namespace_levels_walks_into_dotdot_by_query_value(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot walk levels'], '[".."] parent requests=1',
                "dot segment: iceberg_rest_namespace_levels lists ARRAY['..'] and asks for its children in a query value")


def test_dot_segment_namespaces_walks_into_dotdot_by_query_value(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot walk text'], ".. parent requests=2",
                "dot segment: iceberg_rest_namespaces lists '..' and asks for its children in a query value")


def test_dot_segment_tables_of_a_dotted_namespace_reaches_the_catalog(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ok tables'], ".hidden,a.b",
                "dot segment: iceberg_rest_tables of ARRAY['...'] reaches the catalog and lists .hidden and a.b")


def test_dot_segment_location_of_a_dotted_table_resolves(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ok location'], irs["mdloc"],
                "dot segment: iceberg_rest_table_location of .hidden in ARRAY['...'] resolves")


def test_dot_segment_a_dotdot_level_among_others_reaches_the_catalogs_404(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot ok multi'], "3F000 by the catalog's 404",
                "dot segment: iceberg_rest_tables of ARRAY['db','..'] reaches the catalog's 404")


def test_dot_segment_no_request_has_a_dot_segment(irs, expect):
    if _declined(irs, expect):
        return
    expect.text(irs['dot segment requests'], "loadTable .hidden=1 dot segment=0",
                "dot segment: no request reaches the catalog with a dot segment")
