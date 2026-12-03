"""Hive-style partition columns inferred from the path (#2107), for read_parquet and
the Parquet foreign table. The pytest twin of `test/parquet_hive_partitioning.sh`,
every check by the shell's name.

A tree written as year=2024/region=eu/d=2024-03-01/part-0.parquet carries three column
values in its directory names; the files hold only the other columns. Asserted:
hive_partitioning is opt-in (read_parquet(path, hive_partitioning => true) and the
foreign table option), and off, the refusal of a declared partition column names the
Hive key and the option; on, the values are percent-decoded, __HIVE_DEFAULT_PARTITION__
is NULL, and the text is cast to the declared type, a bad cast naming the file; a file
missing a key, or holding a column of a key's name, is refused; a predicate on an
inferred column prunes whole files on the foreign table, read from EXPLAIN's Files and
Files Pruned counters. Under #2109's binding (match_by name, name_ci or position) every
binding skips a partition column, and under name_ci a file column whose name differs
from a key only in case clashes. Every md5 is compared with pyarrow's own dataset read
of the tree (partitioning="hive"), which never went through this reader.

A PRIVATE CLUSTER, as test_objstore_listing.py runs: the object-store arms restart it
with AWS_* in its environment, pointing at the local SigV4 fixture server
(test/objstore_http_server.py, a fixture both harnesses start). The trees are written by
a subprocess, so this module imports no pyarrow; without pyarrow every test declines
under the shell's skip name.
"""
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

TEST = pathlib.Path(__file__).resolve().parents[1]
AKID, SECRET, REGION, BUCKET = "PGCTESTKEYID", "pgctest-secret-shhh", "pgc-test-1", "pgc-bucket"

# the same writer the shell runs
WRITER = r'''
import datetime, hashlib, os, shutil, sys
import pyarrow as pa, pyarrow.dataset as ds, pyarrow.parquet as pq
W, B = sys.argv[1], sys.argv[2]
n = 480
regions = ["eu", "us/west", "a b%c", None]
t = pa.table({
    "id": pa.array(range(n), pa.int64()),
    "amount": pa.array([(i * 7) % 13 for i in range(n)], pa.int32()),
    "year": pa.array([2023 + i % 2 for i in range(n)], pa.int32()),
    "region": pa.array([regions[(i // 2) % 4] for i in range(n)], pa.string()),
    "d": pa.array([datetime.date(2024, 3, 1 + (i // 8) % 2) for i in range(n)], pa.date32()),
})
ds.write_dataset(t, os.path.join(W, "t"), format="parquet",
                 partitioning=["year", "region", "d"], partitioning_flavor="hive")
back = ds.dataset(os.path.join(W, "t"), format="parquet", partitioning="hive").to_table()
def md5(rows):
    rows = sorted(rows, key=lambda r: r["id"])
    s = "\n".join("%d|%d|%d|%s|%s" % (r["id"], r["amount"], r["year"],
                  "NULL" if r["region"] is None else r["region"], r["d"]) for r in rows)
    return hashlib.md5(s.encode()).hexdigest()
rows = back.to_pylist()
print("all", md5(rows))
print("y2023", md5([r for r in rows if r["year"] == 2023]))
print("nullregion", md5([r for r in rows if r["region"] is None]))
def one(path, cols):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    pq.write_table(pa.table(cols), path)
ids = lambda a, b: {"id": pa.array(range(a, b), pa.int64())}
one(os.path.join(W, "bad/year=2024/a.parquet"), ids(0, 3))
one(os.path.join(W, "bad/year=20x4/b.parquet"), ids(3, 6))
one(os.path.join(W, "col/region=eu/a.parquet"),
    {"id": pa.array([1, 2], pa.int64()), "region": pa.array(["us", "us"])})
one(os.path.join(W, "mix/year=2024/region=eu/a.parquet"), ids(0, 3))
one(os.path.join(W, "mix/year=2024/b.parquet"), ids(3, 6))
one(os.path.join(W, "top/region=zz/sub/a.parquet"), ids(0, 3))
one(os.path.join(W, "ci/year=2024/region=eu/a.parquet"),
    {"ID": pa.array([10, 11, 12], pa.int64()), "Amount": pa.array([5, 6, 7], pa.int32())})
one(os.path.join(W, "cicol/region=eu/a.parquet"),
    {"id": pa.array([1, 2], pa.int64()), "Region": pa.array(["us", "us"])})
shutil.copytree(os.path.join(W, "t"), os.path.join(B, "t"))
'''

COLS = "id bigint, amount int, year int, region text, d date"
MD5 = ("md5(string_agg(format('%s|%s|%s|%s|%s', id, amount, year, coalesce(region, 'NULL'), "
       "to_char(d, 'YYYY-MM-DD')), E'\\n' ORDER BY id))")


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


def _row(dsn, sql):
    """-> the rows as psql -qtA prints them, or the failure as a query_error()."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "\n".join("|".join("" if v is None else str(v) for v in r) for r in rows)


def _set_hash(dsn, sql):
    """-> md5 of the query's rows as text, sorted (the shell's pgc_set_hash)."""
    return _row(dsn, f"SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                     f"FROM (SELECT _row::text AS t FROM ({sql}) _row) _s")


def _err(dsn, sql):
    """-> "STATE | message | context" for an error, "NO ERROR" otherwise (the shell's
    pgc_err, whose context also carries its own PL/pgSQL line)."""
    _wait_up(dsn)
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return "no error state: the connection was lost"
        ctx = (exc.diag.context or "").replace("\n", " / ")
        return f"{exc.sqlstate} | {exc.diag.message_primary or ''} | {ctx}"
    return "NO ERROR"


def _sqlstate(dsn, sql):
    return _err(dsn, sql).split(" | ")[0]


def _has(text, needle):
    return "yes" if needle in text else (text or "<empty>")


def _refused(dsn, sql, *states):
    e = _err(dsn, sql)
    return "refused" if e.split(" | ")[0] in states else e


def _counter(dsn, where, name, table="hv"):
    """-> EXPLAIN's counter `name`, "no reading" without a Files line; Files Pruned
    prints only above 0, so its absence is 0 only after a Files line."""
    plan = _row(dsn, f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
                     f"SELECT count(*) FROM {table} WHERE {where}")
    lines = [ln.strip() for ln in plan.splitlines()]
    if not any(ln.startswith("Files:") for ln in lines):
        return "no reading (no Files line)"
    for ln in lines:
        if ln.startswith(name + ":"):
            return ln.split(":", 1)[1].strip()
    return "0"


def _pg_ctl(cluster, args, extra_env):
    """pg_ctl with every AWS_* of this process removed, then `extra_env` added; dropped
    to postgres when running as root, as the harness does."""
    unset = [a for k in os.environ if k.startswith("AWS_") for a in ("-u", k)]
    cmd = ["env"] + unset + [f"{k}={v}" for k, v in extra_env.items()] + \
          [os.path.join(cluster.bindir, "pg_ctl")] + args
    if os.geteuid() == 0:
        cmd = ["runuser", "-u", "postgres", "--"] + cmd
    return subprocess.run(cmd, capture_output=True, text=True)


def _restart(cluster, datadir, log, env):
    """-> "1" once the cluster answers again with env, else why not."""
    _wait_up(cluster.dsn())
    _pg_ctl(cluster, ["-D", str(datadir), "-m", "fast", "-w", "stop"], {})
    _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], env)
    for _ in range(30):
        try:
            with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as conn:
                if conn.execute("SELECT 1").fetchone() == (1,):
                    return "1"
        except psycopg.Error:
            pass
        time.sleep(0.5)
    return "no (the cluster did not answer SELECT 1 within 15 s of the restart)"


@pytest.fixture(scope="module")
def hive(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-hive-"))
    os.chmod(work, 0o777)
    w = work / "hive"
    w.mkdir()
    r = {}
    srv = None
    cluster = None
    datadir = work / "data"
    try:
        made = subprocess.run([sys.executable, "-c", WRITER, str(w), str(w / BUCKET)],
                              capture_output=True, text=True)
        if made.returncode != 0:
            raise RuntimeError(f"the Hive trees were not written: {made.stderr.strip()}")
        exp = dict(line.split() for line in made.stdout.splitlines() if line.strip())
        for p in [w, *w.rglob("*")]:
            p.chmod(0o777 if p.is_dir() else 0o666)
        t = w / "t"
        glob = f"{t}/*/*/*/*.parquet"
        r["exp"] = exp
        r["files"] = str(len([p for p in t.rglob("*.parquet") if len(p.relative_to(t).parts) == 4]))
        r["listing"] = "".join(p.name + " " for p in sorted((t / "year=2023").iterdir()))
        r["md5 ok"] = "1" if len(exp.get("all", "")) == 32 else "0"

        datadir.mkdir()
        log = str(work / "server.log")
        cluster = Cluster(pgc_cluster.pg_config, "hivepart", datadir, pick_port(30))
        cluster.initdb()
        with open(datadir / "postgresql.conf", "a") as fh:
            fh.write("\npgcolumnar.objstore_allowed_endpoints='127.0.0.1'\n")
        started = _pg_ctl(cluster, ["-D", str(datadir), "-l", log, "-w", "start"], {})
        if started.returncode != 0:
            raise RuntimeError(f"the private cluster did not start: {started.stderr}")
        dsn = cluster.dsn()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")

        r["schema"] = _row(dsn, f"SELECT string_agg(column_name, ',') FROM pgcolumnar.parquet_schema("
                                f"'{t}/year=2023/region=eu/d=2024-03-01/part-0.parquet')")
        rph = f"pgcolumnar.read_parquet('{glob}', hive_partitioning => true) AS t({COLS})"

        # ---- read_parquet
        r["rp md5"] = _row(dsn, f"SELECT {MD5} FROM {rph}")
        r["rp dir"] = _row(dsn, f"SELECT {MD5} FROM pgcolumnar.read_parquet('{t}', hive_partitioning => true) "
                                f"AS t({COLS})")
        r["int"] = _row(dsn, f"SELECT count(*) FROM {rph} WHERE year = 2023")
        r["date"] = _row(dsn, f"SELECT count(*) FROM {rph} WHERE d = DATE '2024-03-02'")
        r["decoded"] = _row(dsn, f"SELECT string_agg(DISTINCT region, ',' ORDER BY region) FROM {rph} "
                                 f"WHERE region IS NOT NULL")
        r["null"] = _row(dsn, f"SELECT count(*) FILTER (WHERE region IS NULL) || ' ' || "
                              f"count(*) FILTER (WHERE region LIKE '\\_\\_HIVE%') FROM {rph}")
        r["nested"] = _row(dsn, f"SELECT year || ' ' || region || ' ' || d FROM {rph} WHERE id = 11")
        r["anywhere"] = _row(dsn, f"SELECT {MD5} FROM pgcolumnar.read_parquet('{glob}', hive_partitioning => true) "
                                  f"AS t(d date, id bigint, region text, amount int, year int)")
        r["false"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{glob}', hive_partitioning => false) "
                                    f"AS t(id bigint, amount int)")
        r["one arg"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{glob}') AS t(id bigint, amount int)")
        r["off refused"] = _refused(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{glob}') AS t({COLS})",
                                    "42804", "42703")
        r["off hint"] = _has(_err(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{glob}') "
                                       f"AS t(id bigint, amount int, region text)"),
                             '"region" is a Hive partition key in the path; read it with hive_partitioning => true')

        # ---- what the tree may not do
        bad = f"SELECT count(*) FROM pgcolumnar.read_parquet('{w}/bad', hive_partitioning => true) " \
              f"AS t(id bigint, year int)"
        r["bad state"] = _sqlstate(dsn, bad)
        r["bad names"] = _has(_err(dsn, bad),
                              f'partition column "year" value "20x4" in file "{w}/bad/year=20x4/b.parquet"')
        col = f"SELECT count(*) FROM pgcolumnar.read_parquet('{w}/col', hive_partitioning => true) " \
              f"AS t(id bigint, region text)"
        r["col state"] = _sqlstate(dsn, col)
        r["col names"] = _has(_err(dsn, col), f'column "region" is both a Hive partition key and a column of '
                                              f'Parquet file "{w}/col/region=eu/a.parquet"')
        r["mix"] = _has(_err(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{w}/mix', hive_partitioning => true) "
                                  f"AS t(id bigint, year int, region text)"),
                        f'HV004 | file "{w}/mix/year=2024/b.parquet" has no "region=" directory component')
        r["nosuch"] = _refused(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{glob}', hive_partitioning => true) "
                                    f"AS t({COLS}, nosuch int)", "42804", "42703")
        r["above root"] = _refused(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet("
                                        f"'{w}/top/region=zz/sub/*.parquet', hive_partitioning => true) "
                                        f"AS t(id bigint, region text)", "42804", "42703")
        r["above escaped root"] = _refused(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet("
                                                f"'{w}/top/region=zz/s\\ub/*.parquet', hive_partitioning => true) "
                                                f"AS t(id bigint, region text)", "42804", "42703")

        # ---- the foreign table
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute("CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
                c.execute(f"CREATE FOREIGN TABLE hvnone ({COLS}) SERVER pq OPTIONS (path '{t}')")
                c.execute(f"CREATE FOREIGN TABLE hv ({COLS}) SERVER pq OPTIONS (path '{t}', hive_partitioning 'true')")
                c.execute(f"CREATE FOREIGN TABLE hvg ({COLS}) SERVER pq "
                          f"OPTIONS (path '{glob}', hive_partitioning 'true')")
                c.execute(f"CREATE FOREIGN TABLE hvoff (id bigint, amount int) SERVER pq "
                          f"OPTIONS (path '{t}', hive_partitioning 'false')")
        except psycopg.Error as exc:
            r["fdw setup"] = query_error(_message(exc))
        r["fdw md5"] = _row(dsn, f"SELECT {MD5} FROM hv")
        r["fdw glob"] = _row(dsn, f"SELECT {MD5} FROM hvg")
        r["fdw false"] = _row(dsn, "SELECT count(*) || ' ' || sum(id) FROM hvoff")
        r["fdw none"] = _refused(dsn, "SELECT count(*) FROM hvnone", "42804", "42703")
        r["fdw bool"] = _sqlstate(dsn, f"CREATE FOREIGN TABLE hvbad (id bigint) SERVER pq "
                                       f"OPTIONS (path '{t}', hive_partitioning 'maybe')")
        r["fdw both"] = _sqlstate(dsn, f"CREATE FOREIGN TABLE hvboth ({COLS}) SERVER pq "
                                       f"OPTIONS (path '{t}', hive_partitioning 'true', partition_columns 'year')")

        # ---- pruning on the inferred columns
        r["no pred"] = f"{_counter(dsn, 'amount >= 0', 'Files')} {_counter(dsn, 'amount >= 0', 'Files Pruned')}"
        r["point"] = f"{_counter(dsn, 'year = 2023', 'Files')} {_counter(dsn, 'year = 2023', 'Files Pruned')}"
        r["point rows"] = _row(dsn, f"SELECT {MD5} FROM hv WHERE year = 2023")
        r["three"] = _counter(dsn, "year = 2024 AND region = 'us/west' AND d = DATE '2024-03-02'", "Files")
        r["in"] = _counter(dsn, "region IN ('eu', 'us/west')", "Files")
        r["range"] = _counter(dsn, "d > DATE '2024-03-01'", "Files")
        r["is null"] = _counter(dsn, "region IS NULL", "Files")
        r["null rows"] = _row(dsn, f"SELECT {MD5} FROM hv WHERE region IS NULL")
        # ---- with #2109's binding: every binding skips a partition column
        r["by name order"] = _row(dsn, f"SELECT {MD5} FROM pgcolumnar.read_parquet('{glob}', hive_partitioning => true) "
                                       f"AS t(amount int, region text, id bigint, d date, year int)")
        r["name_ci"] = _row(dsn, f"SELECT sum(id) || ' ' || sum(amount) || ' ' || min(year) || ' ' || min(region) "
                                 f"FROM pgcolumnar.read_parquet('{w}/ci', match_by => 'name_ci', hive_partitioning => true) "
                                 f"AS t(amount int, region text, id bigint, year int)")
        r["position"] = _row(dsn, f"SELECT {MD5} FROM (SELECT k AS id, v AS amount, year, region, d "
                                  f"FROM pgcolumnar.read_parquet('{glob}', match_by => 'position', hive_partitioning => true) "
                                  f"AS t(year int, k bigint, region text, v int, d date)) s")
        r["case no clash"] = _row(dsn, f"SELECT string_agg(id || ' ' || region, ',' ORDER BY id) "
                                       f"FROM pgcolumnar.read_parquet('{w}/cicol', hive_partitioning => true) "
                                       f"AS t(id bigint, region text)")
        r["case clash"] = _sqlstate(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{w}/cicol', match_by => 'name_ci', "
                                         f"hive_partitioning => true) AS t(id bigint, region text)")
        r["clash alone"] = _sqlstate(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet('{w}/col', hive_partitioning => true) "
                                          f"AS t(region text)")
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(f"CREATE FOREIGN TABLE hvord (amount int, year int, id bigint, d date, region text) "
                          f"SERVER pq OPTIONS (path '{t}', hive_partitioning 'true')")
                c.execute(f"CREATE FOREIGN TABLE hvci (amount int, region text, id bigint, year int) "
                          f"SERVER pq OPTIONS (path '{w}/ci', match_by 'name_ci', hive_partitioning 'true')")
                c.execute(f"CREATE FOREIGN TABLE hvpos (year int, k bigint, region text, v int, d date) "
                          f"SERVER pq OPTIONS (path '{t}', match_by 'position', hive_partitioning 'true')")
                c.execute(f"CREATE FOREIGN TABLE hvcol (region text, id bigint) "
                          f"SERVER pq OPTIONS (path '{w}/col', hive_partitioning 'true')")
        except psycopg.Error as exc:
            r["bind setup"] = query_error(_message(exc))
        r["fdw order"] = _row(dsn, f"SELECT {MD5} FROM hvord")
        r["fdw name_ci"] = _row(dsn, "SELECT sum(id) || ' ' || sum(amount) || ' ' || min(year) || ' ' || min(region) "
                                     "FROM hvci")
        r["fdw position"] = _row(dsn, f"SELECT {MD5} FROM (SELECT k AS id, v AS amount, year, region, d FROM hvpos) s")
        r["fdw clash"] = _sqlstate(dsn, "SELECT count(*) FROM hvcol")

        # ---- the same tree in object storage
        s3_port = pick_port(31)
        out = work / "s3_server.out"
        srv = subprocess.Popen([sys.executable, str(TEST / "objstore_http_server.py"), "--dir", str(w),
                                "--port", str(s3_port), "--log", str(work / "s3.log"),
                                "--sigv4-key", AKID, "--sigv4-secret", SECRET, "--sigv4-region", REGION],
                               stdout=open(out, "w"), stderr=subprocess.STDOUT)
        for _ in range(50):
            if out.is_file() and "READY" in out.read_text(errors="replace"):
                break
            time.sleep(0.1)
        r["s3 up"] = str(out.read_text(errors="replace").count("READY") if out.is_file() else 0)
        r["restart"] = _restart(cluster, datadir, log, {"AWS_ENDPOINT_URL": f"http://127.0.0.1:{s3_port}",
                                                        "AWS_ACCESS_KEY_ID": AKID, "AWS_SECRET_ACCESS_KEY": SECRET,
                                                        "AWS_REGION": REGION})
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute("CREATE SERVER s3srv FOREIGN DATA WRAPPER pgcolumnar_parquet")
                c.execute(f"CREATE FOREIGN TABLE hvs ({COLS}) SERVER s3srv "
                          f"OPTIONS (path 's3://{BUCKET}/t/', hive_partitioning 'true')")
        except psycopg.Error as exc:
            r["s3 setup"] = query_error(_message(exc))
        r["s3 prefix"] = _row(dsn, f"SELECT {MD5} FROM pgcolumnar.read_parquet('s3://{BUCKET}/t/', "
                                   f"hive_partitioning => true) AS t({COLS})")
        r["s3 glob"] = _row(dsn, f"SELECT {MD5} FROM pgcolumnar.read_parquet('s3://{BUCKET}/t/*/*/*/*.parquet', "
                                 f"hive_partitioning => true) AS t({COLS})")
        r["s3 prune"] = f"{_counter(dsn, 'year = 2023', 'Files', 'hvs')} " \
                        f"{_counter(dsn, 'year = 2023', 'Files Pruned', 'hvs')}"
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
    if expect.require_module("pyarrow.dataset", name="pyarrow is required to write the Hive trees") is None:
        return None
    return request.getfixturevalue("hive")


def test_premise_pyarrow_wrote_sixteen_files(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["files"], "16", "premise: pyarrow wrote 16 files three directory levels deep")


def test_premise_the_tree_holds_an_encoded_value_and_the_null_marker(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["listing"], "region=__HIVE_DEFAULT_PARTITION__ region=a%20b%25c region=eu region=us%2Fwest ",
                    "premise: the tree holds an encoded value and the null marker")


def test_premise_the_files_hold_only_id_and_amount(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["schema"], "id,amount", "premise: the files themselves hold only id and amount")


def test_premise_pyarrow_gave_an_md5(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["md5 ok"], "1", "premise: pyarrow's dataset read gave an md5 for the whole tree")


def test_read_parquet_over_a_hive_glob_matches_pyarrow(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["rp md5"], r["exp"]["all"],
                    "read_parquet over a hive glob with hive_partitioning => true matches pyarrow's dataset read")


def test_read_parquet_over_the_directory_reads_the_same_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["rp dir"], r["exp"]["all"], "read_parquet over the tree's directory reads the same rows")


def test_an_int_partition_column_is_typed(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["int"], "240", "an int partition column is typed: year = 2023 counts 240 rows")


def test_a_date_partition_column_compares_as_a_date(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["date"], "240", "a date partition column compares as a date")


def test_a_percent_encoded_value_reads_decoded(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["decoded"], "a b%c,eu,us/west",
                    "a percent-encoded value reads decoded: us%2Fwest is us/west, a%20b%25c is a b%c")


def test_the_default_partition_reads_as_null(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["null"], "120 0", "__HIVE_DEFAULT_PARTITION__ reads as NULL, not as text")


def test_nested_levels_come_from_their_own_directories(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["nested"], "2024 us/west 2024-03-02",
                    "nested levels: each row's year, region and d come from its own directories")


def test_the_partition_columns_may_sit_anywhere(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["anywhere"], r["exp"]["all"], "the partition columns may sit anywhere in the column list")


def test_hive_partitioning_false_reads_as_the_one_argument_form(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["false"], r["one arg"], "hive_partitioning => false reads as the one-argument form")


def test_without_hive_partitioning_a_partition_column_is_still_refused(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["off refused"], "refused", "without hive_partitioning a partition column is still refused")


def test_the_refusal_names_the_hive_key_and_the_option(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["off hint"], "yes",
                    "the refusal says region is a Hive key of the path and names hive_partitioning")


def test_a_partition_value_that_does_not_cast_raises_22p02(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["bad state"], "22P02",
                    "a partition value that does not cast raises the type's own error (22P02)")


def test_the_bad_cast_error_names_the_file_and_the_column(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["bad names"], "yes", "the bad-cast error names the file and the column")


def test_a_file_column_named_like_a_partition_key_is_refused(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["col state"], "42702", "a file column named like a partition key is refused (42702)")


def test_the_name_collision_error_names_the_column_and_the_file(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["col names"], "yes", "the name-collision error names the column and the file")


def test_a_file_missing_a_partition_level_is_refused_naming_it(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["mix"], "yes", "a file missing a partition level the others carry is refused naming it")


def test_a_column_neither_in_the_file_nor_a_key_gets_the_existing_error(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["nosuch"], "refused",
                    "a declared column neither in the file nor a partition key gets the existing error")


def test_a_key_above_the_globs_root_is_not_a_partition_value(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["above root"], "refused", "a key=value component above the glob's root is not a partition value")


def test_a_key_above_an_escaped_globs_root_is_not_a_partition_value(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["above escaped root"], "refused",
                    "a key=value component above a glob's root is not a partition value when the root has a backslash escape")


def test_a_foreign_table_with_hive_partitioning_matches_pyarrow(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw md5"], r["exp"]["all"],
                    "a foreign table with hive_partitioning 'true' matches pyarrow's dataset read")


def test_a_foreign_table_over_the_glob_reads_the_same_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw glob"], r["exp"]["all"], "a foreign table over the glob reads the same rows")


def test_hive_partitioning_false_reads_the_file_columns(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw false"], "480 114960", "hive_partitioning 'false' reads the file columns as with no option")


def test_a_foreign_table_without_the_option_still_refuses(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw none"], "refused", "a foreign table without the option still refuses the partition column")


def test_hive_partitioning_takes_a_boolean(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw bool"], "HV024", "hive_partitioning takes a boolean (HV024)")


def test_hive_partitioning_with_partition_columns_is_refused(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw both"], "HV021", "hive_partitioning with partition_columns is refused (HV021)")


def test_with_no_partition_predicate_every_file_opens(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["no pred"], "16 0", "with no partition predicate every file opens (Files 16, Files Pruned 0)")


def test_a_point_predicate_opens_only_the_matching_files(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["point"], "8 8", "a point predicate year = 2023 opens only the 8 matching files")


def test_the_pruned_scan_returns_pyarrows_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["point rows"], r["exp"]["y2023"], "the pruned scan returns exactly pyarrow's year = 2023 rows")


def test_a_three_column_point_predicate_opens_one_file(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["three"], "1", "a three-column point predicate opens one file")


def test_an_in_list_on_the_decoded_value_prunes(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["in"], "8", "an IN list on the decoded value prunes to its 8 files")


def test_a_range_on_the_date_column_prunes(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["range"], "8", "a range on the date column prunes to its 8 files")


def test_region_is_null_opens_only_the_default_partition_files(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["is null"], "4", "region IS NULL opens only the 4 default-partition files")


def test_and_returns_pyarrows_null_region_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["null rows"], r["exp"]["nullregion"], "and returns exactly pyarrow's NULL-region rows")


def test_hive_partitioning_under_name_binding_reads_another_order(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["by name order"], r["exp"]["all"],
                    "hive_partitioning under name binding reads a column list in another order than the file")


def test_match_by_name_ci_with_hive_partitioning(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["name_ci"], "33 18 2024 eu",
                    "match_by name_ci with hive_partitioning binds file columns that differ in case")


def test_match_by_position_with_hive_partitioning(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["position"], r["exp"]["all"],
                    "match_by position with hive_partitioning leaves the partition columns out of the positional count")


def test_under_name_binding_region_does_not_clash_with_the_key(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["case no clash"], "1 eu,2 eu",
                    "under name binding a file column Region does not clash with the key region")


def test_match_by_name_ci_refuses_region_named_like_the_key(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["case clash"], "42702",
                    "match_by name_ci refuses a file column Region named like the key region (42702)")


def test_under_name_binding_a_key_named_file_column_is_refused_alone(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["clash alone"], "42702",
                    "under name binding a file column named like a key is refused even as the only declared column (42702)")


def test_a_foreign_table_with_hive_partitioning_binds_another_order(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw order"], r["exp"]["all"],
                    "a foreign table with hive_partitioning binds a column list in another order than the file by name")


def test_a_foreign_table_with_match_by_name_ci_and_hive_partitioning(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw name_ci"], "33 18 2024 eu",
                    "a foreign table with match_by 'name_ci' and hive_partitioning 'true' reads both")


def test_a_foreign_table_with_match_by_position_and_hive_partitioning(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw position"], r["exp"]["all"],
                    "a foreign table with match_by 'position' and hive_partitioning 'true' binds the file columns by position")


def test_a_foreign_table_with_hive_partitioning_refuses_a_key_named_file_column(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["fdw clash"], "42702",
                    "a foreign table with hive_partitioning refuses a file column named like a key under name binding (42702)")


def test_premise_the_object_store_fixture_server_is_up(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["s3 up"], "1", "premise: the object-store fixture server is up")


def test_premise_the_cluster_answers_after_the_restart(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["restart"], "1", "premise: the cluster answers after the restart with the S3 environment")


def test_read_parquet_over_an_s3_prefix_matches_pyarrow(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["s3 prefix"], r["exp"]["all"],
                    "read_parquet over an s3:// prefix with hive_partitioning matches pyarrow's dataset read")


def test_read_parquet_over_an_s3_glob_matches_pyarrow(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["s3 glob"], r["exp"]["all"],
                    "read_parquet over an s3:// glob with hive_partitioning matches pyarrow's dataset read")


def test_a_remote_foreign_table_prunes_by_an_inferred_column(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["s3 prune"], "8 8",
                    "a remote foreign table prunes by an inferred column (Files 8, Files Pruned 8)")
