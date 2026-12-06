"""The HTTP ranged byte source (#393 M1): the pytest twin of
`test/objstore_http_read.sh`, every check by the shell's name (#1341).

Reads go through the shell's own fixture server (test/objstore_http_server.py), which
logs one line per request: `METHOD path query range`. That log is the seam.

A  a foreign table over http://127.0.0.1 returns what the byte-identical local file
   returns.
B  the request count, ASSERTED: buffered == 4 + G * width (1 HEAD and 3 ranged GETs to
   open, one GET per needed chunk), unbuffered >= 10x that, and every GET carried a
   Range header.
C  A REFUSAL IS NOT ANY ERROR. Many guards share 08006 and 08P01, so each refusal must
   carry its own guard's SQLSTATE AND message: an unreachable port, a 404, a server
   that ignores Range, a short 206 body, EOF mid-body, and a fresh connection the
   server hangs up on (asked once, never retried). A keep-alive connection the server
   dropped is the one failure that is retried, and the read equals the local one; so
   is a reset before any byte of an answer on a kept-alive connection, once, while a
   reset after part of an answer is refused (#2198). An
   object overwritten between two ranged GETs is refused, and a weak ETag is never
   sent as If-Match (#1805). Two reads of one object in one statement read one
   version (#1894); one s3 key on two endpoints is two objects; the pin lasts one
   statement start time; a write drops it; with a weak ETag only the length is
   compared (#1907 review).
D  statement_timeout cancels a transfer the server wedged mid-body, within 10 s.
E  only an s3:// key is a pattern (#1785): a query string on an http URL reaches the
   server, and a bracketed IPv6 host is refused by name.
F  a read error caught in a subtransaction frees its handle when the subtransaction
   aborts (#2089): no "leaked to commit" WARNING, and a loop of 1200 caught 404s does
   not run out of external FDs. The same for a caught REST request and a caught
   s3:// export (#2158 review). A scan's own handle, also inside an outer
   EXCEPTION block, and a cursor's survive a subtransaction abort inside them.
G  interim 1xx answers (#2090): a server that sends 100 Continue or 103 Early Hints
   ahead of each final answer is read as if it sent none, on a read's HEAD and ranged
   GETs, on an s3 glob's ListObjectsV2, and on the Iceberg REST catalog's requests.
   The stdlib server cannot send them, so this file runs its own raw-socket server
   in a thread, with its own fixture. 101 Switching Protocols is refused, not passed
   over: the client never asks to switch.
Survival: the server answers and the server log's "terminated by signal" count has
not moved -- waited for first, since a crashed server comes back.

Every statement runs on its own connection, as the shell's psql calls do, so each
read opens the object afresh and the request counts are the shell's.

The parquet fixture is written by a python3 child, as the shell's heredoc writes it.
"""
import pathlib
import re
import shutil
import subprocess
import sys
import socket
import tempfile
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

TEST = pathlib.Path(__file__).resolve().parents[1]
G, NCOLS, ROWS_PER_GROUP = 3, 8, 8000
COLDEFS = ", ".join(f"c{i} int8" for i in range(NCOLS))
# pgc_reads (#2198): count(*), sum(c3) and sum(c7) of the fixture, c3 = 4v and c7 = 8v for row v
_N = G * ROWS_PER_GROUP
READS_WANT = f"{_N} {4 * _N * (_N - 1) // 2} {8 * _N * (_N - 1) // 2}"
SUM_ALL = " + ".join(f"sum(c{i})" for i in range(NCOLS))
K_FULL, K_PROJ = 4 + G * NCOLS, 4 + G * 2
ALLOW = "SET pgcolumnar.objstore_allowed_endpoints = '127.0.0.1'"
SCHEMA = "pgc_objstore_http_read"

WRITER = """
import sys
import pyarrow as pa, pyarrow.parquet as pq
G, NCOLS, RPG = %d, %d, %d
n = G * RPG
cols = {("c%%d" %% i): pa.array([(i + 1) * v for v in range(n)], pa.int64())
        for i in range(NCOLS)}
pq.write_table(pa.table(cols), sys.argv[1], row_group_size=RPG, data_page_size=1024,
               compression="NONE", use_dictionary=False)
assert pq.ParquetFile(sys.argv[1]).metadata.num_row_groups == G
""" % (G, NCOLS, ROWS_PER_GROUP)

# The overwrite pair (#1805), as the shell writes it: one layout and byte length,
# c0 >= 0 in every row of the first and c0 < 0 in every row of the second.
SWAP_WRITER = """
import os, sys
import pyarrow as pa, pyarrow.parquet as pq
G, RPG = %d, %d
for first in sys.argv[1:]:
    for path, sign in ((first, 1), (first + ".next", -1)):
        c0 = pa.array([sign * v - (sign < 0) for v in range(G * RPG)], pa.int64())
        pq.write_table(pa.table({"c0": c0}), path, row_group_size=RPG,
                       compression="NONE", use_dictionary=False, write_statistics=False)
    assert os.path.getsize(first) == os.path.getsize(first + ".next")
""" % (G, ROWS_PER_GROUP)
SWAP_SQL = ("SELECT 'old=' || count(*) FILTER (WHERE c0 >= 0) || ' new=' || "
            "count(*) FILTER (WHERE c0 < 0) FROM fswap")
SWAP79_SQL = SWAP_SQL.replace("fswap", "fswap79")

# The length-change pairs (#1867), as the shell writes them: .next has one more row
# group, so it is longer, and its first G groups sit at the first file's offsets.
LENSWAP_WRITER = """
import os, sys
import pyarrow as pa, pyarrow.parquet as pq
G, RPG = %d, %d
for first in sys.argv[1:]:
    for path, sign, groups in ((first, 1, G), (first + ".next", -1, G + 1)):
        c0 = pa.array([sign * v - (sign < 0) for v in range(groups * RPG)], pa.int64())
        pq.write_table(pa.table({"c0": c0}), path, row_group_size=RPG,
                       compression="NONE", use_dictionary=False, write_statistics=False)
""" % (G, ROWS_PER_GROUP)
# The shrink pair (#1888 review): the .next file holds one row, so it is shorter
# than the offset of every chunk after the swap, and those GETs get 416.
SHRINK_WRITER = """
import sys
import pyarrow as pa, pyarrow.parquet as pq
G, RPG = %d, %d
first = sys.argv[1]
for path, rows in ((first, list(range(G * RPG))), (first + ".next", [-1])):
    pq.write_table(pa.table({"c0": pa.array(rows, pa.int64())}), path, row_group_size=RPG,
                   compression="NONE", use_dictionary=False, write_statistics=False)
""" % (G, ROWS_PER_GROUP)
NOPIN = "SET pgcolumnar.objstore_pin_reads = off"
# Two reads of one object in one statement (#1894), as the shell's TWO_READS.
TWO_READS = ("SELECT 'old=' || count(*) FILTER (WHERE c0 >= 0) || ' new=' || "
             "count(*) FILTER (WHERE c0 < 0) FROM (SELECT c0 FROM %s UNION ALL SELECT c0 FROM %s) _u")
ONE_READ = ("SELECT 'old=' || count(*) FILTER (WHERE c0 >= 0) || ' new=' || "
            "count(*) FILTER (WHERE c0 < 0) FROM %s")
HASH_SQL = ("SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') FROM "
            "(SELECT _r::text AS t FROM (SELECT c3, c7 FROM %s) _r) _s")


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _connect(dsn):
    conn = psycopg.connect(dsn, autocommit=True, connect_timeout=10)
    conn.execute(ALLOW)
    conn.execute(f"SET search_path = {SCHEMA}, public")
    return conn


def _value(dsn, sql):
    """-> the first row's columns joined by a space, or a query_error()."""
    try:
        with _connect(dsn) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    if row is None or any(v is None for v in row):
        return query_error(f"no value from {sql}")
    return " ".join(str(v) for v in row)


def _set_hash(dsn, sql):
    """The shell's pgc_set_hash: md5 of the rows' text, sorted; EMPTY for no rows."""
    return _value(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), $e$EMPTY$e$) "
                       f"FROM (SELECT _row::text AS t FROM ( {sql} ) _row) _s")


def _await_server(dsn):
    """The shell's await_server: wait up to 30 s for SELECT 1 -> what it last returned.
    A crash restarts the server, so every reading after one waits for it: otherwise
    the next reading fails on recovery instead of measuring its own guard."""
    up = None
    for _ in range(60):
        up = _value(dsn, "SELECT 1")
        if up == "1":
            break
        time.sleep(0.5)
    return up


def _refusal(dsn, sql, phrase):
    """The shell's refusal_of: -> "SQLSTATE: phrase" when `sql` failed with `phrase` in
    its primary message, else the SQLSTATE and the message it did give, or what came
    back instead of an error."""
    _await_server(dsn)
    try:
        with _connect(dsn) as conn:
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        primary = exc.diag.message_primary or ""
        return f"{exc.sqlstate}: " + (phrase if phrase in primary else primary)
    out = " ".join(" ".join(str(v) for v in row) for row in rows)
    return f"no error: {out[:200]}"


def _nopin(dsn, sql, phrase):
    """`sql` in a session with pgcolumnar.objstore_pin_reads off, read as the shell's
    refusal_of reads "$NOPIN; sql": a failed SET is the reading too."""
    _await_server(dsn)
    try:
        with _connect(dsn) as conn:
            conn.execute(NOPIN)
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        primary = exc.diag.message_primary or ""
        return f"{exc.sqlstate}: " + (phrase if phrase in primary else primary)
    out = " ".join(" ".join(str(v) for v in row) for row in rows)
    return f"no error: {out[:200]}"


def _session(dsn, sqls, phrase):
    """The shell's refusal_of over several statements, each its own message on one
    connection: -> "no error: " and every row in turn, or the first refusal."""
    _await_server(dsn)
    out = []
    try:
        with _connect(dsn) as conn:
            for sql in sqls:
                cur = conn.execute(sql)
                if cur.description is not None:
                    out.extend(" ".join(str(v) for v in row) for row in cur.fetchall())
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        primary = exc.diag.message_primary or ""
        return f"{exc.sqlstate}: " + (phrase if phrase in primary else primary)
    return f"no error: {' '.join(out)[:200]}"


def _one_message(dsn, sql, phrase):
    """The shell's refusal_of_message: `sql`, several statements sent in one
    simple-query message as psql -c sends them, read as _refusal reads one."""
    _await_server(dsn)
    try:
        with _connect(dsn) as conn:
            cur = conn.execute(sql)
            out = []
            while True:
                if cur.description is not None:
                    out.extend(" ".join(str(v) for v in row) for row in cur.fetchall())
                if not cur.nextset():
                    break
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        primary = exc.diag.message_primary or ""
        return f"{exc.sqlstate}: " + (phrase if phrase in primary else primary)
    return f"no error: {' '.join(out)[:200]}"


def _detail(dsn, sql):
    """The shell's detail_of: -> the DETAIL of `sql`'s error with each quoted ETag
    masked as "E", "no DETAIL", or what came back instead of an error."""
    _await_server(dsn)
    try:
        with _connect(dsn) as conn:
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        return re.sub(r'"[^"]*"', '"E"', exc.diag.message_detail or "no DETAIL")
    return f"no error: {' '.join(' '.join(str(v) for v in row) for row in rows)[:200]}"


def _leaks(dsn, sqls):
    """The shell's leaks_of: run `sqls` in turn on one connection, letting a
    statement fail, -> "rows=<last row> leaked=<n>". The last row any statement
    returned, or the first error's SQLSTATE and message when none returned a row
    (the shell shows its ERROR line there), and how many
    "leaked to commit" WARNINGs the server sent (#2089)."""
    _await_server(dsn)
    notes, last, first_err = [], None, None
    try:
        with _connect(dsn) as conn:
            conn.add_notice_handler(lambda d: notes.append(d.message_primary or ""))
            for sql in sqls:
                try:
                    cur = conn.execute(sql)
                except psycopg.Error as exc:
                    if first_err is None:
                        first_err = f"{exc.sqlstate}: {exc.diag.message_primary or _message(exc)}"
                    continue
                if cur.description is not None:
                    for row in cur.fetchall():
                        last = " ".join(str(v) for v in row)
    except psycopg.Error as exc:
        return query_error(_message(exc))
    shown = last if last is not None else (first_err or "")
    return f"rows={shown} leaked={sum('leaked to commit' in n for n in notes)}"


def _requests(log):
    """-> the request log's lines split into fields, or a query_error()."""
    try:
        return [l.split() for l in pathlib.Path(log).read_text(errors="replace").splitlines()]
    except OSError as exc:
        return query_error(f"request log unreadable: {exc}")


def _count(log, keep=lambda f: True):
    lines = _requests(log)
    return lines if not isinstance(lines, list) else sum(1 for f in lines if keep(f))


def _crashes(log):
    try:
        return pathlib.Path(log).read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _write_fixture(path):
    """-> None, or the decline when pyarrow is absent. Any other failure raises."""
    w = subprocess.run([sys.executable, "-c", WRITER, str(path)], capture_output=True, text=True)
    if w.returncode == 0:
        return None
    if "No module named 'pyarrow" in w.stderr:
        return ("MISSING_DEPENDENCY", "pyarrow is not installed")
    raise RuntimeError(f"writing {path} failed: {w.stderr.strip()}")


@pytest.fixture(scope="module")
def ohr(pgc_cluster):
    from pgc_cluster import pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-ohr-"))
    work.chmod(0o755)
    fixture = work / "fixture.parquet"
    wrote = _write_fixture(fixture)
    if wrote is not None:
        shutil.rmtree(work, ignore_errors=True)
        yield {"absent": wrote}
        return
    fixture.chmod(0o644)
    swap, swap79 = work / "swap.parquet", work / "swap79.parquet"
    swapoff, vswap = work / "swapoff.parquet", work / "vswap.parquet"
    hswap, vhswap = work / "hswap.parquet", work / "vhswap.parquet"
    # #1907 review: two more /hswap/ pairs, the weak-ETag pair, the pair split
    # over servers A and B, and the object a statement overwrites, as the shell's
    hswaptx, whswap = work / "hswaptx.parquet", work / "whswap.parquet"
    xpair, rw, hswapmsg = work / "xpair.parquet", work / "rw.parquet", work / "hswapmsg.parquet"
    # #1907 second review: the versioned one-message pair, the DETAIL pair and
    # the function pair, as the shell's
    vhswapmsg, hswapdet = work / "vhswapmsg.parquet", work / "hswapdet.parquet"
    hswapfn, hswapdo, hswapdo2 = work / "hswapfn.parquet", work / "hswapdo.parquet", work / "hswapdo2.parquet"
    vswapq = work / "vswapq.parquet"
    subprocess.run([sys.executable, "-c", SWAP_WRITER, str(swap), str(swap79), str(swapoff), str(vswap),
                    str(hswap), str(vhswap), str(hswaptx), str(whswap), str(xpair), str(rw),
                    str(hswapmsg), str(vhswapmsg), str(hswapdet), str(hswapfn),
                    str(hswapdo), str(hswapdo2), str(vswapq)],
                   check=True, capture_output=True, text=True)
    (work / "bkt").mkdir()
    (work / "b" / "bkt").mkdir(parents=True)
    shutil.copyfile(xpair, work / "bkt" / "x.parquet")
    shutil.copyfile(xpair.with_name("xpair.parquet.next"), work / "b" / "bkt" / "x.parquet")
    (work / "b").chmod(0o755)
    for d in (work / "bkt", work / "b" / "bkt"):
        d.chmod(0o755)
        (d / "x.parquet").chmod(0o644)
    swap_sizes = (swap.with_name("swap.parquet.next").stat().st_size, swap.stat().st_size)
    lenswap, lenswapoff = work / "lenswap.parquet", work / "lenswapoff.parquet"
    # #1907 second review: length-change pairs for /vhswap/ and /whswap/
    vhlen, whlen = work / "vhlen.parquet", work / "whlen.parquet"
    subprocess.run([sys.executable, "-c", LENSWAP_WRITER, str(lenswap), str(lenswapoff),
                    str(vhlen), str(whlen)],
                   check=True, capture_output=True, text=True)
    lenswap_grew = (lenswap.with_name("lenswap.parquet.next").stat().st_size
                    - lenswap.stat().st_size > 0)
    lenshrink = work / "lenshrink.parquet"
    subprocess.run([sys.executable, "-c", SHRINK_WRITER, str(lenshrink)],
                   check=True, capture_output=True, text=True)
    shrank = (lenshrink.stat().st_size
              - lenshrink.with_name("lenshrink.parquet.next").stat().st_size > 60000)
    for f in (swap, swap79, swapoff, vswap, hswap, vhswap, hswaptx, whswap, xpair, rw, hswapmsg,
              vhswapmsg, hswapdet, hswapfn, hswapdo, hswapdo2, vswapq, lenswap, lenswapoff, lenshrink, vhlen, whlen):
        f.chmod(0o644)
        f.with_name(f.name + ".next").chmod(0o644)

    port = pick_port(31)
    out, hlog = work / "http_server.out", str(work / "http.log")
    srv = subprocess.Popen([sys.executable, str(TEST / "objstore_http_server.py"), "--dir", str(work),
                            "--port", str(port), "--log", hlog],
                           stdout=open(out, "w"), stderr=subprocess.STDOUT)
    for _ in range(50):
        if out.is_file() and "READY" in out.read_text(errors="replace"):
            break
        time.sleep(0.1)
    # server B (#1907 review): the same s3 key as server A, other bytes
    port_b = pick_port(35)
    out_b, hlog_b = work / "http_server_b.out", str(work / "http_b.log")
    srv_b = subprocess.Popen([sys.executable, str(TEST / "objstore_http_server.py"), "--dir",
                              str(work / "b"), "--port", str(port_b), "--log", hlog_b],
                             stdout=open(out_b, "w"), stderr=subprocess.STDOUT)
    for _ in range(50):
        if out_b.is_file() and "READY" in out_b.read_text(errors="replace"):
            break
        time.sleep(0.1)

    dsn, plog = pgc_cluster.dsn(), pgc_cluster.datadir / "server.log"
    base = f"http://127.0.0.1:{port}"
    r = {"absent": None, "fixture": "yes" if fixture.stat().st_size > 0 else "no",
         "server up": out.read_text(errors="replace").count("READY") if out.is_file() else 0,
         "server b up": out_b.read_text(errors="replace").count("READY") if out_b.is_file() else 0,
         "swap sizes": swap_sizes, "lenswap grew": "1" if lenswap_grew else "0",
         "shrank": "1" if shrank else "0"}

    def logged(sql):
        """Truncate the request log, run `sql`, -> how many requests it logged."""
        pathlib.Path(hlog).write_text("")
        _value(dsn, sql)
        return _count(hlog)

    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
            c.execute("DROP SERVER IF EXISTS ohr_srv CASCADE")
            c.execute("DROP SERVER IF EXISTS ohr_sa CASCADE")
            c.execute("DROP SERVER IF EXISTS ohr_sb CASCADE")
            c.execute(f"CREATE SCHEMA {SCHEMA}")
            c.execute("CREATE SERVER ohr_srv FOREIGN DATA WRAPPER pgcolumnar_parquet")
            dead = pick_port(33)
            for name, path in (("flocal", str(fixture)), ("fhttp", f"{base}/fixture.parquet"),
                               ("fdead", f"http://127.0.0.1:{dead}/fixture.parquet"),
                               ("f404", f"{base}/no_such.parquet"),
                               ("fnorange", f"{base}/norange/fixture.parquet"),
                               ("fshort", f"{base}/short/fixture.parquet"),
                               ("ftrunc", f"{base}/trunc/fixture.parquet"),
                               ("fdropka", f"{base}/dropka/fixture.parquet"),
                               ("fhangup", f"{base}/hangup/fixture.parquet"),
                               ("fstall", f"{base}/stall/fixture.parquet"),
                               ("fweak", f"{base}/weak/fixture.parquet"),
                               ("fetag79", f"{base}/etag79/fixture.parquet"),
                               ("flongetag", f"{base}/longetag/fixture.parquet"),
                               ("ffickle", f"{base}/fickle/fixture.parquet"),
                               ("fvswapoff", f"{base}/vswap/fixture.parquet"),
                               ("fvnull", f"{base}/vnull/fixture.parquet"),
                               ("fvlong", f"{base}/vlong/fixture.parquet"),
                               ("fvdeny", f"{base}/vdeny/fixture.parquet")):
                c.execute(f"CREATE FOREIGN TABLE {SCHEMA}.{name} ({COLDEFS}) SERVER ohr_srv "
                          f"OPTIONS (path '{path}')")
            c.execute(f"CREATE FOREIGN TABLE {SCHEMA}.fswap (c0 int8) SERVER ohr_srv "
                      f"OPTIONS (path '{base}/swap/swap.parquet')")
            c.execute(f"CREATE FOREIGN TABLE {SCHEMA}.fswap79 (c0 int8) SERVER ohr_srv "
                      f"OPTIONS (path '{base}/swap79/swap79.parquet')")
            for name, path in (("fswapoff", "swap/swapoff.parquet"), ("fvswap", "vswap/vswap.parquet"),
                               ("flenswap", "lenswap/lenswap.parquet"),
                               ("flenswapoff", "lenswap/lenswapoff.parquet"),
                               ("flenshrink", "lenswap/lenshrink.parquet"),
                               ("fhswap", "hswap/hswap.parquet"),
                               ("fvhswap", "vhswap/vhswap.parquet"),
                               ("fhswaptx", "hswap/hswaptx.parquet"),
                               ("fhswapmsg", "hswap/hswapmsg.parquet"),
                               ("fwhswap", "whswap/whswap.parquet"),
                               ("fvhswapmsg", "vhswap/vhswapmsg.parquet"),
                               ("fhswapdet", "hswap/hswapdet.parquet"),
                               ("fhswapfn", "hswap/hswapfn.parquet"),
                               ("fhswapdo", "hswap/hswapdo.parquet"),
                               ("fhswapdo2", "hswap/hswapdo2.parquet"),
                               ("fvhlen", "vhswap/vhlen.parquet"),
                               ("fwhlen", "whswap/whlen.parquet"),
                               ("frw", "rw.parquet")):
                c.execute(f"CREATE FOREIGN TABLE {SCHEMA}.{name} (c0 int8) SERVER ohr_srv "
                          f"OPTIONS (path '{base}/{path}')")
            # one s3 key on two endpoints (#1907 review), as the shell's sa and sb
            for s_, p_ in (("a", port), ("b", port_b)):
                c.execute(f"CREATE SERVER ohr_s{s_} FOREIGN DATA WRAPPER pgcolumnar_parquet "
                          f"OPTIONS (endpoint 'http://127.0.0.1:{p_}', region 'us-east-1')")
                c.execute(f"CREATE USER MAPPING FOR CURRENT_USER SERVER ohr_s{s_} "
                          "OPTIONS (access_key_id 'pgc', secret_access_key 'pgc')")
                c.execute(f"CREATE FOREIGN TABLE {SCHEMA}.fx{s_} (c0 int8) SERVER ohr_s{s_} "
                          "OPTIONS (path 's3://bkt/x.parquet')")
                c.execute(f"CREATE FOREIGN TABLE {SCHEMA}.fvx{s_} (c0 int8) SERVER ohr_s{s_} "
                          "OPTIONS (path 's3://vswap/bkt/x.parquet')")
            c.execute(f"CREATE TABLE {SCHEMA}.rwneg USING pgcolumnar AS SELECT (-1 - g)::int8 AS c0 "
                      f"FROM generate_series(0, {G * ROWS_PER_GROUP - 1}) g")
            # pgc_rw(), as the shell's: read frw, overwrite it with rwneg, read it again
            sel = ("SELECT 'old=' || count(*) FILTER (WHERE c0 >= 0) || ' new=' || "
                   "count(*) FILTER (WHERE c0 < 0) INTO %s FROM frw;")
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_rw() RETURNS text LANGUAGE plpgsql AS $f$ "
                      f"DECLARE a text; b text; BEGIN {sel % 'a'} "
                      f"PERFORM pgcolumnar.export_parquet('rwneg', '{base}/rw.parquet'); "
                      f"{sel % 'b'} RETURN a || ' | ' || b; END $f$")
            # pgc_two(), as the shell's: read fhswapfn twice in one call
            sel2 = sel.replace("FROM frw", "FROM fhswapfn")
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_two() RETURNS text LANGUAGE plpgsql AS $f$ "
                      f"DECLARE a text; b text; BEGIN {sel2 % 'a'} {sel2 % 'b'} "
                      "RETURN a || ' | ' || b; END $f$")
            # pgc_try404() and pgc_catch404(n), as the shell's (#2089): a 404
            # read caught in an EXCEPTION block, and a loop of n of them
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_try404() RETURNS int LANGUAGE plpgsql AS $f$ "
                      f"BEGIN PERFORM count(*) FROM {SCHEMA}.f404; RETURN 1; "
                      "EXCEPTION WHEN undefined_file THEN RETURN 0; END $f$")
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_catch404(n int) RETURNS int LANGUAGE plpgsql AS $f$ "
                      "DECLARE caught int := 0; BEGIN FOR i IN 1..n LOOP "
                      f"caught := caught + 1 - {SCHEMA}.pgc_try404(); END LOOP; "
                      "RETURN caught; END $f$")
            # pgc_cursor_sum(), as the shell's: a cursor opened before an
            # EXCEPTION block, first fetched inside it, then read to the end
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_cursor_sum() RETURNS int8 LANGUAGE plpgsql AS $f$ "
                      "DECLARE c refcursor; x int8; s int8 := 0; BEGIN "
                      f"OPEN c FOR SELECT c0 FROM {SCHEMA}.fhttp; "
                      "BEGIN FETCH c INTO x; s := s + x; PERFORM 1 / 0; "
                      "EXCEPTION WHEN division_by_zero THEN NULL; END; "
                      "LOOP FETCH c INTO x; EXIT WHEN NOT FOUND; s := s + x; END LOOP; "
                      "CLOSE c; RETURN s; END $f$")
            # pgc_reads(url, n), as the shell's (#2198): read url n times, each
            # in its own EXCEPTION block, and count the reads with every row and the right column sums
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_reads(url text, n int) RETURNS text "
                      "LANGUAGE plpgsql AS $f$ "
                      "DECLARE ok int := 0; bad int := 0; c text; last text := ''; BEGIN "
                      "FOR i IN 1..n LOOP BEGIN "
                      "EXECUTE format('SELECT count(*) || '' '' || sum(c3) || '' '' || sum(c7) FROM pgcolumnar.read_parquet(%L) "
                      f"AS t({COLDEFS})', url) INTO c; "
                      f"IF c = '{READS_WANT}' THEN ok := ok + 1; "
                      "ELSE bad := bad + 1; last := 'rows sum(c3) sum(c7)=' || c; END IF; "
                      "EXCEPTION WHEN others THEN bad := bad + 1; "
                      "last := SQLSTATE || ': ' || SQLERRM; END; END LOOP; "
                      "RETURN 'ok=' || ok || ' failed=' || bad || "
                      "CASE WHEN bad > 0 THEN ' last=' || last ELSE '' END; END $f$")
            # pgc_catch_state(stmt, state, n), as the shell's (#2158 review):
            # run stmt n times, each in its own EXCEPTION block, and count the
            # errors whose SQLSTATE is state
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_catch_state(stmt text, state text, n int) "
                      "RETURNS int LANGUAGE plpgsql AS $f$ "
                      "DECLARE caught int := 0; BEGIN FOR i IN 1..n LOOP "
                      "BEGIN EXECUTE stmt; EXCEPTION WHEN OTHERS THEN "
                      "IF SQLSTATE = state THEN caught := caught + 1; END IF; END; "
                      "END LOOP; RETURN caught; END $f$")
            # pgc_nested_scan(), as the shell's: the scan of fhttp inside an
            # outer EXCEPTION block, so its handle belongs to the parent of each
            # subtransaction pgc_try404() aborts. It returns only the SQLSTATE
            # it catches: a read of freed memory puts arbitrary bytes into
            # SQLERRM, which psycopg cannot decode (#2158 second review)
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_nested_scan() RETURNS text LANGUAGE plpgsql AS $f$ "
                      "DECLARE r text; BEGIN BEGIN "
                      f"SELECT sum(c0) || ' aborts=' || sum(CASE WHEN c0 % {ROWS_PER_GROUP} = 0 "
                      f"THEN 1 - {SCHEMA}.pgc_try404() ELSE 0 END) INTO r FROM {SCHEMA}.fhttp; "
                      "EXCEPTION WHEN OTHERS THEN r := 'outer caught ' || SQLSTATE; "
                      "END; RETURN r; END $f$")
            # pgc_fetch_sum(c, n) and pgc_cursor_commit_sum(), as the shell's
            # (#2158 second review): sum up to n rows of cursor c (all when n is
            # NULL); and a cursor read on after an inner block commits and its
            # outer block aborts
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_fetch_sum(c refcursor, n int) RETURNS int8 "
                      "LANGUAGE plpgsql AS $f$ DECLARE x int8; s int8 := 0; i int := 0; BEGIN "
                      "LOOP EXIT WHEN n IS NOT NULL AND i >= n; FETCH c INTO x; EXIT WHEN NOT FOUND; "
                      "s := s + x; i := i + 1; END LOOP; RETURN s; END $f$")
            c.execute(f"CREATE FUNCTION {SCHEMA}.pgc_cursor_commit_sum() RETURNS int8 LANGUAGE plpgsql AS $f$ "
                      "DECLARE c refcursor; x int8; s int8 := 0; BEGIN "
                      f"OPEN c FOR SELECT c0 FROM {SCHEMA}.fhttp; FETCH c INTO x; s := x; "
                      "BEGIN BEGIN NULL; EXCEPTION WHEN OTHERS THEN NULL; END; PERFORM 1 / 0; "
                      "EXCEPTION WHEN division_by_zero THEN NULL; END; "
                      "LOOP FETCH c INTO x; EXIT WHEN NOT FOUND; s := s + x; END LOOP; "
                      "CLOSE c; RETURN s; END $f$")
            c.execute(f"CREATE TABLE {SCHEMA}.pgc_pe (id int8) USING pgcolumnar")
            c.execute(f"INSERT INTO {SCHEMA}.pgc_pe SELECT generate_series(1, 10)")
        r["crashes0"] = _crashes(plog)

        r["A full"] = (_set_hash(dsn, "SELECT * FROM fhttp"), _set_hash(dsn, "SELECT * FROM flocal"))
        r["A proj"] = (_set_hash(dsn, "SELECT c1, c6 FROM fhttp"),
                       _set_hash(dsn, "SELECT c1, c6 FROM flocal"))
        r["A count"] = _value(dsn, "SELECT count(*) FROM fhttp")

        r["full buf"] = logged(f"SELECT {SUM_ALL} FROM fhttp")
        r["proj buf"] = logged("SELECT sum(c1) + sum(c6) FROM fhttp")
        pathlib.Path(hlog).write_text("")
        try:
            with _connect(dsn) as conn:
                conn.execute("SET pgcolumnar.objstore_buffered = off")
                conn.execute(f"SELECT {SUM_ALL} FROM fhttp").fetchall()
        except psycopg.Error:
            pass                     # the count below is the reading, as in the shell
        r["full unbuf"] = _count(hlog)

        pathlib.Path(hlog).write_text("")
        _value(dsn, "SELECT sum(c0) FROM fhttp")
        r["gets"] = _count(hlog, lambda f: f[0] == "GET")
        r["norange"] = _count(hlog, lambda f: f[0] == "GET" and len(f) > 3 and f[3] == "-")

        r["C dead"] = _refusal(dsn, "SELECT count(*) FROM fdead", "could not connect to")
        r["C 404"] = _refusal(dsn, "SELECT count(*) FROM f404", "does not exist (HTTP 404)")
        r["C norange"] = _refusal(dsn, "SELECT count(*) FROM fnorange", "ignored a Range request")
        r["C short"] = _refusal(dsn, "SELECT count(*) FROM fshort", "requested bytes")
        r["C trunc"] = _refusal(dsn, "SELECT count(*) FROM ftrunc", "closed mid-body")
        _await_server(dsn)
        r["C dropka"] = (_set_hash(dsn, "SELECT c2, c5 FROM fdropka"),
                         _set_hash(dsn, "SELECT c2, c5 FROM flocal"))
        pathlib.Path(hlog).write_text("")
        r["C hangup"] = _refusal(dsn, "SELECT count(*) FROM fhangup", "failed before a response")
        r["C hangup asked"] = _count(hlog)
        # #2198: a reset on a kept-alive connection, as the shell's
        reads = "SET statement_timeout = '60s'; SELECT pgc_reads('%s', 30)"
        one = ("SET statement_timeout = '20s'; SELECT count(*) FROM "
               f"pgcolumnar.read_parquet('%s') AS t({COLDEFS})")
        r["C rstka"] = _one_message(dsn, reads % f"{base}/rstka/fixture.parquet", "@@")
        r["C closeka"] = _one_message(dsn, reads % f"{base}/closeka/fixture.parquet", "@@")
        r["C rsthead"] = _one_message(dsn, one % f"{base}/rsthead/fixture.parquet",
                                      "Connection reset by peer")
        r["C rstbody"] = _one_message(dsn, one % f"{base}/rstbody/fixture.parquet",
                                      "Connection reset by peer")
        pathlib.Path(hlog).write_text("")
        r["C rstall"] = _one_message(dsn, one % f"{base}/rstall/fixture.parquet",
                                     "failed before a response")
        r["C rstall gets"] = _count(hlog, lambda f: f[0] == "GET")
        # #2258: an EOF after a whole 103 interim head, and the control that
        # one response's interim head does not carry over to the next
        pathlib.Path(hlog).write_text("")
        r["C fin103 url"] = f"{base}/fin103/fixture.parquet"
        r["C fin103"] = _one_message(dsn, one % r["C fin103 url"], "@@")
        r["C fin103 gets"] = _count(hlog, lambda f: f[0] == "GET")
        pathlib.Path(hlog).write_text("")
        r["C hint103 finka"] = _one_message(
            dsn, f"SET statement_timeout = '60s'; SELECT pgc_reads('{base}/hint103/fixture.parquet', 3) "
                 f"|| ' then ' || pgc_reads('{base}/finka/fixture.parquet', 3)", "@@")
        r["C hint103 finka closes"] = _count(hlog, lambda f: f[:1] == ["FINKA"])
        _await_server(dsn)
        r["C swap"] = _refusal(dsn, SWAP_SQL, "changed while it was being read")
        _await_server(dsn)
        r["C weak"] = (_set_hash(dsn, "SELECT c3, c7 FROM fweak"),
                       _set_hash(dsn, "SELECT c3, c7 FROM flocal"))
        r["C swap79"] = _refusal(dsn, SWAP79_SQL, "changed while it was being read")
        _await_server(dsn)
        r["C etag79"] = (_set_hash(dsn, "SELECT c3, c7 FROM fetag79"),
                         _set_hash(dsn, "SELECT c3, c7 FROM flocal"))
        r["C longetag"] = _refusal(dsn, "SELECT 'rows=' || count(*) FROM flongetag",
                                   "changed while it was being read")
        r["C fickle"] = _refusal(dsn, "SELECT 'rows=' || count(*) FROM ffickle",
                                 "changed while it was being read")

        # #1866: the pin turned off, in the session that reads
        changed = "changed while it was being read"
        r["C nopin fickle"] = (
            _nopin(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') FROM "
                        "(SELECT _r::text AS t FROM (SELECT c3, c7 FROM ffickle) _r) _s", changed),
            "no error: " + str(_set_hash(dsn, "SELECT c3, c7 FROM flocal")))
        r["C nopin swap"] = _nopin(dsn, SWAP_SQL.replace("fswap", "fswapoff"), changed)
        # #1867: a versioned read, then a length change shown by Content-Range
        _await_server(dsn)
        pathlib.Path(hlog).write_text("")
        r["C vswap"] = _refusal(dsn, SWAP_SQL.replace("fswap", "fvswap"), changed)
        lines = _requests(hlog)
        if isinstance(lines, list):
            vgets = [f for f in lines if len(f) > 2 and f[0] == "GET" and "vswap" in f[1]]
            r["C vswap gets"] = len(vgets)
            r["C vswap no id"] = sum(1 for f in vgets if not f[2].startswith("versionId=3HL4%2Bkq%2F"))
        else:
            r["C vswap gets"] = r["C vswap no id"] = lines
        _await_server(dsn)
        r["C lenswap"] = _refusal(dsn, SWAP_SQL.replace("fswap", "flenswap"), changed)
        _await_server(dsn)
        r["C nopin lenswap"] = _nopin(dsn, SWAP_SQL.replace("fswap", "flenswapoff"), changed)
        # #1888 review: a shrink below a later GET's offset gets 416
        _await_server(dsn)
        r["C lenshrink"] = _refusal(dsn, "SELECT 'sum=' || sum(c0) FROM flenshrink", changed)

        def vnamed(part):
            lines = _requests(hlog)
            if not isinstance(lines, list):
                return lines
            return sum(1 for f in lines if len(f) > 2 and f[0] == "GET" and part in f[1]
                       and re.search(r"(^|&)versionId=", f[2]))

        local_c3c7 = _set_hash(dsn, "SELECT c3, c7 FROM flocal")
        for key, table, part, reader, phrase in (
                ("C nopin vswap", "fvswapoff", "/vswap/fixture", _nopin, changed),
                ("C vnull", "fvnull", "/vnull/fixture", _refusal, changed),
                ("C vlong", "fvlong", "/vlong/fixture", _refusal, changed),
                ("C vdeny", "fvdeny", "/vdeny/fixture", _refusal, "AccessDenied")):
            _await_server(dsn)
            pathlib.Path(hlog).write_text("")
            got = reader(dsn, HASH_SQL % table, phrase)
            r[key] = (f"{got}; GETs naming a version: {vnamed(part)}", local_c3c7)

        # #1894: two reads of one object in one statement, overwritten between
        # them; each reading is the result, then how many HEADs the object got
        def heads(part):
            return _count(hlog, lambda f: len(f) > 1 and f[0] == "HEAD" and part in f[1])

        _await_server(dsn)
        pathlib.Path(hlog).write_text("")
        got = _refusal(dsn, TWO_READS % ("fhswap", "fhswap"), changed)
        r["C hswap"] = f"{got}; HEADs: {heads('/hswap/hswap')}"
        _await_server(dsn)
        r["C hswap next"] = _refusal(dsn, TWO_READS % ("fhswap", "fhswap"), changed)
        _await_server(dsn)
        pathlib.Path(hlog).write_text("")
        got = _refusal(dsn, TWO_READS % ("fvhswap", "fvhswap"), changed)
        r["C vhswap"] = f"{got}; HEADs: {heads('/vhswap/vhswap')}"

        # #1907 review: the pin is per store, per statement start time, and a
        # write drops it; with a weak ETag only the length is compared
        r["C xab"] = _refusal(dsn, TWO_READS % ("fxa", "fxb"), changed)
        r["C vxab"] = _refusal(dsn, TWO_READS % ("fvxa", "fvxb"), changed)
        r["C tx"] = _session(dsn, ["BEGIN", ONE_READ % "fhswaptx", ONE_READ % "fhswaptx", "COMMIT"],
                             changed)
        r["C msg"] = _one_message(dsn, f"{ONE_READ % 'fhswapmsg'}; {ONE_READ % 'fhswapmsg'}", changed)
        r["C rw"] = _refusal(dsn, "SELECT pgc_rw()", changed)
        r["C whswap"] = _refusal(dsn, TWO_READS % ("fwhswap", "fwhswap"), changed)

        # #1907 second review: the pin ends with the top-level statement, the
        # DETAIL names the statement's earlier read, and a length change shows
        r["C vmsg"] = _one_message(dsn, f"{ONE_READ % 'fvhswapmsg'}; {ONE_READ % 'fvhswapmsg'}",
                                   changed)
        r["C fn"] = _refusal(dsn, "SELECT pgc_two()", changed)
        r["C do"] = _refusal(dsn, "DO $$ BEGIN PERFORM count(*) FROM fhswapdo; "
                                  "PERFORM count(*) FROM fhswapdo; END $$", changed)
        r["C do next"] = _one_message(dsn, "DO $$ BEGIN PERFORM count(*) FROM fhswapdo2; END $$; "
                                           f"{ONE_READ % 'fhswapdo2'}", changed)
        r["C detail"] = (_detail(dsn, TWO_READS % ("fhswapdet", "fhswapdet")), hswapdet.stat().st_size)
        # #2231: the errno of the last attempt that failed before a response,
        # as the shell's RST_ONE arms
        rst_one = ("SET statement_timeout = '20s'; SELECT count(*) FROM "
                   f"pgcolumnar.read_parquet('%s') AS t({COLDEFS})")
        r["C rstall detail"] = _detail(dsn, rst_one % f"{base}/rstall/fixture.parquet")
        r["C hangup detail"] = _detail(dsn, "SELECT count(*) FROM fhangup")
        pathlib.Path(hlog).write_text("")
        r["C rstfin"] = _one_message(dsn, rst_one % f"{base}/rstfin/fixture.parquet",
                                     "failed before a response")
        r["C rstfin gets"] = _count(hlog, lambda f: f[0] == "GET")
        r["C rstfin detail"] = _detail(dsn, rst_one % f"{base}/rstfin/fixture.parquet")
        r["C vhlen"] = _refusal(dsn, TWO_READS % ("fvhlen", "fvhlen"), changed)
        r["C whlen"] = _refusal(dsn, TWO_READS % ("fwhlen", "fwhlen"), changed)

        _await_server(dsn)
        t0 = time.monotonic()
        try:
            with _connect(dsn) as conn:
                conn.execute("SET statement_timeout = '2s'")
                conn.execute("SELECT count(*) FROM fstall").fetchall()
            r["D state"] = "no error"
        except psycopg.Error as exc:
            r["D state"] = exc.sqlstate or query_error(_message(exc))
        r["D elapsed"] = time.monotonic() - t0

        # E (#1785): only an s3:// key is a pattern
        pathlib.Path(hlog).write_text("")
        r["E query"] = _value(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet("
                                   f"'{base}/fixture.parquet?raw=true') AS t({COLDEFS})")
        r["E headq"] = _count(hlog, lambda f: f[:3] == ["HEAD", "/fixture.parquet", "raw=true"])
        r["E reqs"] = _count(hlog)
        # #1904: the version pin joins the URL's own query with '&'
        _await_server(dsn)
        pathlib.Path(hlog).write_text("")
        got = _refusal(dsn, "SELECT 'old=' || count(*) FILTER (WHERE c0 >= 0) || ' new=' || "
                            "count(*) FILTER (WHERE c0 < 0) FROM pgcolumnar.read_parquet("
                            f"'{base}/vswap/vswapq.parquet?raw=true') AS t(c0 int8)", changed)
        lines = _requests(hlog)
        if isinstance(lines, list):
            qgets = [f for f in lines if len(f) > 2 and f[:2] == ["GET", "/vswap/vswapq.parquet"]]
            nots = [f[2] for f in qgets if not f[2].startswith("raw=true&versionId=3HL4%2Bkq%2F")]
            bad = f"{len(nots)} (first: {nots[0]})" if nots else 0
            r["E vquery"] = (f"{got}; GETs without raw=true&versionId=: {bad} of {len(qgets)}", len(qgets))
        else:
            r["E vquery"] = (f"{got}; GETs unreadable: {lines}", lines)
        r["E ipv6"] = _refusal(dsn, f"SELECT count(*) FROM pgcolumnar.read_parquet("
                                    f"'http://[::1]:{port}/fixture.parquet') AS t({COLDEFS})",
                               "IPv6 literal hosts are not supported")

        r["F fn"] = _leaks(dsn, ["SELECT pgc_catch404(3)"])
        r["F savepoint"] = _leaks(dsn, ["BEGIN"]
                                  + ["SAVEPOINT s", "SELECT count(*) FROM f404", "ROLLBACK TO s"] * 3
                                  + ["SELECT 'done'", "COMMIT"])
        r["F loop"] = _leaks(dsn, ["SELECT pgc_catch404(1200)"])
        r["F local"] = _value(dsn, "SELECT sum(c0) FROM flocal")
        r["F scan"] = _leaks(dsn, [f"SELECT sum(c0) || ' ' || sum(CASE WHEN c0 % {ROWS_PER_GROUP} = 0 "
                                   "THEN 1 - pgc_try404() ELSE 0 END) FROM fhttp"])
        r["F cursor"] = _leaks(dsn, ["SELECT pgc_cursor_sum()"])
        r["F nested scan"] = _leaks(dsn, ["SELECT pgc_nested_scan()"])
        first = "SELECT set_config('pgc.first', pgc_fetch_sum('c', 1)::text, true)"
        rest = "SELECT current_setting('pgc.first')::int8 + pgc_fetch_sum('c', NULL)"
        declare = ["BEGIN", "DECLARE c CURSOR FOR SELECT c0 FROM fhttp", first]
        r["F commit fn"] = _leaks(dsn, ["SELECT pgc_cursor_commit_sum()"])
        r["F release rollback"] = _leaks(dsn, declare + ["SAVEPOINT s1", "SAVEPOINT s2", "RELEASE s2",
                                                         "ROLLBACK TO s1", "SELECT count(*) FROM (SELECT 1) z",
                                                         rest, "COMMIT"])
        r["F release"] = _leaks(dsn, declare + ["SAVEPOINT s", "RELEASE s", rest, "COMMIT"])
        r["F rest"] = _leaks(dsn, ["SELECT pgc_catch_state('SELECT * FROM pgcolumnar.iceberg_rest_namespaces("
                                   f"''http://127.0.0.1:{dead}/v1'')', '08006', 3)"])
        r["F export"] = _leaks(dsn, ["SELECT pgc_catch_state('SELECT pgcolumnar.parallel_export_parquet("
                                     f"''{SCHEMA}.pgc_pe''::regclass, ''s3://bkt/pre/'', 2)', '28000', 3)"])

        r["up"] = _await_server(dsn)
        r["crashes1"] = _crashes(plog)
        yield r
    finally:
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
                c.execute("DROP SERVER IF EXISTS ohr_srv CASCADE")
                c.execute("DROP SERVER IF EXISTS ohr_sa CASCADE")
                c.execute("DROP SERVER IF EXISTS ohr_sb CASCADE")
        except psycopg.Error:
            pass
        srv.kill()
        srv.wait()
        srv_b.kill()
        srv_b.wait()
        shutil.rmtree(work, ignore_errors=True)


def _declined(ohr, expect):
    # PYARROW DECLINES, BY THE SHELL'S SKIP NAME, BEFORE ANYTHING ELSE (#2417). Its
    # absence used to reach cannot_run below, so every test recorded UNRUN and the run
    # ended INCOMPLETE on a box without pyarrow, where the shell skips the suite whole
    # and the run stays green. capability_sweep.sh's twins half found it.
    if expect.require_module("pyarrow", name="pyarrow is required to write the fixture") is None:
        return True
    if ohr["absent"] is None:
        return False
    expect.cannot_run(*ohr["absent"])
    return True


def _positive(n):
    return "yes" if isinstance(n, int) and n > 0 else f"no ({n})"


def test_the_http_read_fixture_is_written(ohr, expect):
    """The shell skips the whole suite without pyarrow, under this name."""
    if expect.require_module("pyarrow", name="pyarrow is required to write the fixture") is None:
        return
    if _declined(ohr, expect):
        return
    expect.text(ohr["fixture"], "yes", "premise: fixture written")


def test_the_http_read_fixture_server_is_up(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["server up"], 1, "premise: fixture server is up")


def test_the_http_read_fixture_server_b_is_up(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["server b up"], 1, "premise: fixture server B is up")


def test_a_full_scan_over_http_equals_the_local_file(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.hash(*ohr["A full"], "A: full scan http == local")


def test_a_projection_over_http_equals_the_local_file(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.hash(*ohr["A proj"], "A: projection http == local")


def test_count_over_http(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["A count"], str(G * ROWS_PER_GROUP), "A: count(*) over http")


def test_the_buffered_run_logged_requests(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(_positive(ohr["full buf"]), "yes", "premise: buffered run logged requests")


def test_the_unbuffered_run_logged_requests(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(_positive(ohr["full unbuf"]), "yes", "premise: unbuffered run logged requests")


def test_buffered_full_width_requests(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["full buf"], K_FULL, "B: buffered full-width requests (K = 4 + G*NCOLS)")


def test_buffered_two_column_requests(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["proj buf"], K_PROJ, "B: buffered 2-col requests (K = 4 + G*2)")


def test_unbuffered_is_at_least_ten_times_k(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.at_least(ohr["full unbuf"], 10 * K_FULL, "B: unbuffered >= 10x K")


def test_the_buffered_to_unbuffered_request_ratio(ohr, expect):
    """The shell's check_ratio: a / b rounded to two places, within 0.1x; a zero side
    measured nothing."""
    if _declined(ohr, expect):
        return
    a, b = ohr["full buf"], ohr["full unbuf"]
    if not isinstance(a, int) or not isinstance(b, int) or a == 0 or b == 0:
        got = f"nothing measured: a=[{a}] b=[{b}]"
    else:
        ratio = float(f"{a / b:.2f}")
        got = "within the 0.1x bound" if ratio <= 0.1 else f"{ratio}x (a={a} b={b})"
    expect.text(got, "within the 0.1x bound", "B: buffered/unbuffered request ratio")


def test_the_range_audit_phase_logged_gets(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(_positive(ohr["gets"]), "yes", "premise: the range-audit phase logged GETs")


def test_every_get_carried_a_range_header(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["norange"], 0, "B: every GET carried a Range header")


def test_an_unreachable_endpoint_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C dead"], "08006: could not connect to", "C: unreachable endpoint SQLSTATE")


def test_a_404_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C 404"], "58P01: does not exist (HTTP 404)", "C: http 404 SQLSTATE")


def test_a_range_ignoring_server_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C norange"], "08P01: ignored a Range request", "C: range-ignoring server SQLSTATE")


def test_a_short_206_body_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C short"], "08P01: requested bytes", "C: a short 206 body is refused")


def test_eof_mid_body_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C trunc"], "08006: closed mid-body", "C: EOF mid-body is refused")


def test_a_dropped_keep_alive_connection_is_retried(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.hash(*ohr["C dropka"], "C: a dropped keep-alive connection is retried (http == local)")


def test_a_server_that_hangs_up_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C hangup"], "08006: failed before a response",
                "C: a server that hangs up on a fresh connection is refused")


def test_a_fresh_connection_is_not_retried(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["C hangup asked"], 1, "C: and that fresh connection is not retried (one request logged)")


def test_reads_from_a_server_that_resets_each_kept_alive_connection_all_succeed(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C rstka"], "no error: ok=30 failed=0",
                "C: 30 reads from a server that resets each kept-alive connection all succeed")


def test_reads_from_a_server_that_closes_at_once_after_each_answer_all_succeed(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C closeka"], "no error: ok=30 failed=0",
                "C: 30 reads from a server that closes at once after each answer all succeed")


def test_a_reset_after_part_of_a_status_line_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C rsthead"], "08006: Connection reset by peer",
                "C: a reset after part of a status line is refused")


def test_a_reset_after_part_of_a_body_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C rstbody"], "08006: Connection reset by peer",
                "C: a reset after part of a body is refused")


def test_a_server_that_resets_every_get_is_refused_after_one_retry(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C rstall"], "08006: failed before a response",
                "C: a server that resets every GET is refused after one retry")


def test_the_get_a_server_resets_every_time_is_sent_twice(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["C rstall gets"], 2, "C: and that GET was sent twice")


def test_an_eof_after_a_103_interim_head_on_a_kept_alive_connection_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C fin103"], f'08006: columnar: connection to "{ohr["C fin103 url"]}" closed mid-response',
                "C: an EOF after a 103 interim head on a kept-alive connection is refused")


def test_the_get_after_a_103_interim_head_is_sent_once(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["C fin103 gets"], 1, "C: and that GET after a 103 interim head was sent once")


def test_after_reads_answered_103_first_a_closed_kept_alive_connection_is_still_retried(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C hint103 finka"], "no error: ok=3 failed=0 then ok=3 failed=0",
                "C: after reads answered 103 Early Hints first, reads from a server that closes each "
                "kept-alive connection unanswered all succeed")


def test_the_server_closed_a_kept_alive_connection_unanswered_on_each_of_those_reads(ohr, expect):
    if _declined(ohr, expect):
        return
    n = ohr["C hint103 finka closes"]
    got = "yes" if isinstance(n, int) and n >= 3 else f"no ({n} closes)"
    expect.text(got, "yes", "C: the server closed a kept-alive connection unanswered on each of those 3 reads")


def test_the_overwrite_pair_has_one_byte_length(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(*(str(n) for n in ohr["swap sizes"]), "premise: the overwrite pair has one byte length")


def test_an_object_overwritten_mid_read_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C swap"], "55000: changed while it was being read",
                "C: an object overwritten mid-read is refused")


def test_a_weak_etag_is_not_sent_as_if_match(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.hash(*ohr["C weak"], "C: a weak ETag is not sent as If-Match (http == local)")


def test_a_79_character_etag_still_pins_the_read(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C swap79"], "55000: changed while it was being read",
                "C: a 79-character ETag still pins the read")


def test_a_79_character_etag_reads_an_unchanged_object_whole(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.hash(*ohr["C etag79"],
                "C: a 79-character ETag reads an unchanged object whole (http == local)")


def test_an_80_character_etag_is_not_sent_cut_short(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C longetag"], f"no error: rows={G * ROWS_PER_GROUP}",
                "C: an 80-character ETag is not sent cut short as If-Match")


def test_a_server_whose_etag_changes_on_every_request_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C fickle"], "55000: changed while it was being read",
                "C: a server whose ETag changes on every request is refused")


def test_the_length_change_pair_differs_in_length(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["lenswap grew"], "1", "premise: the length-change pair differs in length")


def test_with_the_pin_off_a_fickle_etag_server_is_read_whole(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(*ohr["C nopin fickle"],
                "C: with pgcolumnar.objstore_pin_reads off, a server whose ETag changes on every "
                "request is read whole (http == local)")


def test_with_the_pin_off_an_overwrite_mid_read_is_read_unpinned(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C nopin swap"], f"no error: old={ROWS_PER_GROUP} new={(G - 1) * ROWS_PER_GROUP}",
                "C: with pgcolumnar.objstore_pin_reads off, an object overwritten mid-read is read unpinned")


def test_a_versioned_object_overwritten_mid_read_is_read_from_its_version(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C vswap"], f"no error: old={G * ROWS_PER_GROUP} new=0",
                "C: a versioned object overwritten mid-read is read whole from the version the read opened")


def test_the_versioned_read_logged_gets(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(_positive(ohr["C vswap gets"]), "yes", "premise: the versioned read logged GETs")


def test_every_ranged_get_of_a_versioned_read_names_the_version(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["C vswap no id"], 0, "C: every ranged GET of a versioned read names the version")


def test_an_object_whose_length_changes_mid_read_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C lenswap"], "55000: changed while it was being read",
                "C: an object whose length changes mid-read is refused (Content-Range total)")


def test_with_the_pin_off_a_length_change_is_still_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C nopin lenswap"], "55000: changed while it was being read",
                "C: with pgcolumnar.objstore_pin_reads off, an object whose length changes mid-read "
                "is still refused")


def test_the_shrink_pairs_new_file_is_shorter_than_its_old_one(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["shrank"], "1",
                "premise: the shrink pair's new file is shorter than its old one (bytes old-new)")


def test_an_object_that_shrinks_below_a_later_gets_offset_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C lenshrink"], "55000: changed while it was being read",
                "C: an object that shrinks mid-read below a later GET's offset is refused (HTTP 416)")


def _versioned(ohr, key, named):
    got, local = ohr[key]
    return got, f"no error: {local}; GETs naming a version: {named}"


def test_with_the_pin_off_no_get_names_the_version(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(*_versioned(ohr, "C nopin vswap", 0),
                "C: with pgcolumnar.objstore_pin_reads off, no ranged GET of a versioned object "
                "names the version")


def test_a_version_id_of_null_is_not_sent_as_a_pin(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(*_versioned(ohr, "C vnull", 0), "C: a version id of null is not sent as a pin")


def test_a_version_id_longer_than_1024_bytes_is_not_sent_cut_short(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(*_versioned(ohr, "C vlong", 0),
                "C: a version id longer than 1024 bytes is not sent cut short")


def test_a_versioned_get_answered_403_is_sent_again_without_the_version(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(*_versioned(ohr, "C vdeny", 1),
                "C: a versioned GET answered 403 is sent again without the version, and the read "
                "finishes")


def test_an_object_overwritten_between_two_reads_of_one_statement_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C hswap"], "55000: changed while it was being read; HEADs: 2",
                "C: an object overwritten between two reads of one statement is refused")


def test_the_statement_after_that_reads_the_new_object(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C hswap next"], f"no error: old=0 new={2 * G * ROWS_PER_GROUP}",
                "C: the statement after that reads the new object")


def test_two_reads_of_one_versioned_object_read_the_version_the_first_opened(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C vhswap"], f"no error: old={2 * G * ROWS_PER_GROUP} new=0; HEADs: 2",
                "C: two reads of one versioned object in one statement, overwritten between them, "
                "read the version the first opened")


def test_one_s3_key_on_two_endpoints_reads_each_endpoints_own_object(ohr, expect):
    if _declined(ohr, expect):
        return
    n = G * ROWS_PER_GROUP
    expect.text(ohr["C xab"], f"no error: old={n} new={n}",
                "C: one s3 key on two endpoints, read in one statement, reads each endpoint's own object")


def test_one_versioned_s3_key_on_two_endpoints_reads_each_endpoints_own_version(ohr, expect):
    if _declined(ohr, expect):
        return
    n = G * ROWS_PER_GROUP
    expect.text(ohr["C vxab"], f"no error: old={n} new={n}",
                "C: one versioned s3 key on two endpoints, read in one statement, reads each "
                "endpoint's own version")


def test_in_one_transaction_the_next_statement_reads_the_new_object(ohr, expect):
    if _declined(ohr, expect):
        return
    n = G * ROWS_PER_GROUP
    expect.text(ohr["C tx"], f"no error: old={n} new=0 old=0 new={n}",
                "C: in one transaction, the next statement reads the new object")


def test_two_statements_sent_in_one_query_string_each_read_the_current_object(ohr, expect):
    if _declined(ohr, expect):
        return
    n = G * ROWS_PER_GROUP
    expect.text(ohr["C msg"], f"no error: old={n} new=0 old=0 new={n}",
                "C: two statements sent in one query string each read the current object")


def test_two_statements_sent_in_one_query_string_to_a_versioned_store_each_read_the_current_version(
        ohr, expect):
    if _declined(ohr, expect):
        return
    n = G * ROWS_PER_GROUP
    expect.text(ohr["C vmsg"], f"no error: old={n} new=0 old=0 new={n}",
                "C: two statements sent in one query string to a versioned store each read the "
                "current version")


def test_two_reads_of_one_object_in_one_function_call_are_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C fn"], "55000: changed while it was being read",
                "C: two reads of one object in one function call, overwritten between them, are refused")


def test_two_reads_of_one_object_in_one_do_block_are_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C do"], "55000: changed while it was being read",
                "C: two reads of one object in one DO block, overwritten between them, are refused")


def test_the_statement_after_a_do_block_in_one_query_string_reads_the_new_object(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C do next"], f"no error: old=0 new={G * ROWS_PER_GROUP}",
                "C: the statement after a DO block in one query string reads the new object")


def test_the_refusal_names_the_earlier_read_of_the_statement_in_its_detail(ohr, expect):
    if _declined(ohr, expect):
        return
    got, size = ohr["C detail"]
    expect.text(got, f'An earlier read of the object in this statement saw ETag "E" and {size} bytes; '
                f'this read sees ETag "E" and {size} bytes.',
                "C: the refusal of an overwrite between two reads names the earlier read of the "
                "statement in its DETAIL")


def test_the_refusal_after_a_reset_on_the_retry_names_the_errno(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C rstall detail"], "The connection failed: Connection reset by peer.",
                "C: the refusal after a reset on the retry names the errno in its DETAIL")


def test_a_server_that_hangs_up_gives_no_errno(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C hangup detail"], "no DETAIL",
                "C: a server that hangs up on a fresh connection gives no errno in the DETAIL")


def test_a_reset_and_then_a_clean_close_on_the_retry_are_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C rstfin"], "08006: failed before a response",
                "C: a reset and then a clean close on the retry are refused")


def test_the_get_after_the_reset_is_sent_twice(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.num(ohr["C rstfin gets"], 2, "C: and that GET after the reset was sent twice")


def test_a_reset_and_then_a_clean_close_name_no_errno_of_the_earlier_attempt(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C rstfin detail"], "no DETAIL",
                "C: a reset and then a clean close on the retry name no errno of the earlier "
                "attempt")


def test_a_versioned_overwrite_by_a_longer_object_reads_the_version_the_first_opened(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C vhlen"], f"no error: old={2 * G * ROWS_PER_GROUP} new=0",
                "C: two reads of one versioned object in one statement, overwritten between them by a "
                "longer object, read the version the first opened")


def test_with_a_weak_etag_an_overwrite_that_changes_the_length_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["C whlen"], "55000: changed while it was being read",
                "C: with a weak ETag, an overwrite that changes the length between two reads of one "
                "statement is refused")


def test_a_statement_that_overwrites_an_object_and_reads_it_again_reads_the_new_object(ohr, expect):
    if _declined(ohr, expect):
        return
    n = G * ROWS_PER_GROUP
    expect.text(ohr["C rw"], f"no error: old={n} new=0 | old=0 new={n}",
                "C: a statement that overwrites an object and reads it again reads the new object")


def test_with_a_weak_etag_a_same_length_overwrite_between_two_reads_is_not_caught(ohr, expect):
    if _declined(ohr, expect):
        return
    n = G * ROWS_PER_GROUP
    expect.text(ohr["C whswap"], f"no error: old={n} new={n}",
                "C: with a weak ETag, a same-length overwrite between two reads of one statement is "
                "not caught")


def test_a_stalled_transfer_is_cancelled(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["D state"], "57014", "D: stalled transfer cancelled with query_canceled")


def test_the_http_read_cancel_latency_is_bounded(ohr, expect):
    if _declined(ohr, expect):
        return
    s = ohr["D elapsed"]
    expect.text("within 10s" if s <= 10 else f"{s:.1f}s", "within 10s", "D: cancel latency bounded (<=10s)")


def test_an_http_url_with_a_query_string_reads_the_object(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["E query"], str(G * ROWS_PER_GROUP),
                "E: an http URL with a query string (?raw=true) reads the object, not a listing")


def test_the_query_string_reached_the_server(ohr, expect):
    if _declined(ohr, expect):
        return
    n = ohr["E headq"]
    got = "carried" if isinstance(n, int) and n >= 1 else \
        f"not carried ({n} HEADs of /fixture.parquet?raw=true in {ohr['E reqs']} requests)"
    expect.text(got, "carried", "E: and its HEAD carried the query string to the server")


def test_a_versioned_read_of_an_http_url_with_a_query_string_adds_the_version_with_an_ampersand(ohr, expect):
    if _declined(ohr, expect):
        return
    got, n = ohr["E vquery"]
    expect.text(got, f"no error: old={G * ROWS_PER_GROUP} new=0; GETs without raw=true&versionId=: 0 of {n}",
                "E: a versioned read of an http URL with a query string adds the version with '&' and "
                "reads the version it opened")


def test_an_ipv6_literal_http_host_is_refused(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["E ipv6"], "0A000: IPv6 literal hosts are not supported",
                "E: an IPv6 literal http host is refused as IPv6, not as a listing")


def test_404s_caught_in_exception_blocks_leak_no_handle_to_commit(ohr, expect):
    """#2089: a read that raises in a subtransaction frees its handle when the
    subtransaction aborts, so the commit reports no handle leaked."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F fn"], "rows=3 leaked=0",
                "F: three 404s caught in a function's EXCEPTION blocks leak no handle to commit")


def test_404s_rolled_back_to_a_savepoint_leak_no_handle_to_commit(ohr, expect):
    if _declined(ohr, expect):
        return
    expect.text(ohr["F savepoint"], "rows=done leaked=0",
                "F: three 404s each rolled back to a SAVEPOINT leak no handle to commit")


def test_a_loop_that_catches_1200_404s_finishes(ohr, expect):
    """More caught errors than the backend has external FDs: each leaked handle
    kept one, so the loop used to run out of them."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F loop"], "rows=1200 leaked=0", "F: a loop that catches 1200 404s finishes")


def test_a_subtransaction_abort_inside_a_scan_leaves_the_scans_handle_open(ohr, expect):
    """Control: a subtransaction abort frees only that subtransaction's handles.
    The streaming scan of fhttp (#620) reads its next row group through its own
    handle after the function aborts a subtransaction."""
    if _declined(ohr, expect):
        return
    scan = ohr["F scan"]
    got = scan.split(" leaked=")[0] if isinstance(scan, str) else scan
    expect.text(got, f"rows={ohr['F local']} {G}",
                "F: a subtransaction abort inside a scan leaves the scan's own handle open (http == local)")


def test_a_cursor_first_fetched_in_an_aborted_subtransaction_reads_on(ohr, expect):
    """Control: a cursor opened before a subtransaction holds its handle through
    the cursor, so the subtransaction's abort leaves it open."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F cursor"], f"rows={ohr['F local']} leaked=0",
                "F: a cursor first fetched in a subtransaction that aborts reads on to the end (http == local)")


def test_a_scan_inside_an_outer_exception_block_reads_on_after_each_inner_abort(ohr, expect):
    """Control (#2158 review): the scan's handle belongs to the outer block's
    subtransaction, the parent of each one that aborts. Freeing the parent's
    handles too would make the next row group read freed memory."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F nested scan"], f"rows={ohr['F local']} aborts={G} leaked=0",
                "F: a scan inside an outer EXCEPTION block reads on after each inner abort (http == local)")


def test_a_cursor_reads_on_after_an_inner_commit_and_an_outer_abort(ohr, expect):
    """Control (#2158 second review): a subtransaction commit hands only its
    own handles to its parent, so the cursor's handle is still open when the
    enclosing block aborts."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F commit fn"], f"rows={ohr['F local']} leaked=0",
                "F: a cursor reads on after an inner block commits and its outer block aborts (http == local)")


def test_a_cursor_reads_on_after_release_and_rollback_to_an_outer_savepoint(ohr, expect):
    """Control (#2158 second review): RELEASE of an inner SAVEPOINT, then
    ROLLBACK TO the outer one, leaves the cursor's handle open."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F release rollback"], f"rows={ohr['F local']} leaked=0",
                "F: a cursor reads on after RELEASE of an inner SAVEPOINT and ROLLBACK TO the outer one "
                "(http == local)")


def test_a_cursor_reads_on_after_savepoint_and_release(ohr, expect):
    """Control (#2158 second review): a commit below the top level frees no
    handle, so a plain SAVEPOINT and RELEASE leave the cursor's handle open."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F release"], f"rows={ohr['F local']} leaked=0",
                "F: a cursor reads on after SAVEPOINT and RELEASE (http == local)")


def test_caught_rest_requests_to_a_closed_port_leak_no_handle_to_commit(ohr, expect):
    """#2158 review: a handle opened by objstore_http_request belongs to its
    subtransaction too."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F rest"], "rows=3 leaked=0",
                "F: three caught REST requests to a closed port (08006) leak no handle to commit")


def test_caught_s3_exports_with_no_endpoint_leak_no_handle_to_commit(ohr, expect):
    """#2158 review: a handle opened by os_write_handle_as belongs to its
    subtransaction too."""
    if _declined(ohr, expect):
        return
    expect.text(ohr["F export"], "rows=3 leaked=0",
                "F: three caught s3:// exports with no endpoint (28000) leak no handle to commit")


def test_the_server_survives(ohr, expect):
    if _declined(ohr, expect):
        return
    c0, c1, up = ohr["crashes0"], ohr["crashes1"], ohr["up"]
    if not isinstance(c0, int) or not isinstance(c1, int):
        got = "no (crash count unreadable)"
    elif up == "1" and c1 == c0:
        got = "1"
    else:
        got = f"no ([{up}], {c1 - c0} backend crashes)"
    expect.text(got, "1", "survival: the server answers and no backend crashed")


# ---- G: interim 1xx answers before the final one (#2090) -------------------------
# RFC 9110 section 15.2: a client must accept one or more 1xx answers before the
# final answer, even unasked. The read path took the first 1xx as the final answer.
# The first path segment picks what goes ahead of every answer: inone nothing (the
# control), i100 100 Continue, i103 103 Early Hints with a Link header, iboth both,
# i199 an unregistered 199, i102 102 Processing. i103c sends 103 and closes the
# connection after each answer, so every request after the first on a kept-alive
# connection takes the stale retry.
# i101 sends 101 Switching Protocols and then the normal answer, so a client that
# passed over the 101 would read every row: the client never sends Upgrade, so a 101
# is refused, as issue #2090 asks. i103x101 sends 103 and then 101, so the 101 is
# not the first head on the wire.
# Under it the server answers a ranged object, an s3 ListObjectsV2 of its bucket
# (the segment is the bucket), the REST catalog paths iceberg_rest_namespaces asks,
# and an export's PUT. With Expect, the PUT gets the interim answer as the early
# answer to its headers; 101 there is refused too (#2156 review).
INTERIM_SCHEMA = "pgc_objstore_http_interim"
_CONT = b"HTTP/1.1 100 Continue\r\n\r\n"
_EARLY = b"HTTP/1.1 103 Early Hints\r\nLink: </x>; rel=preload\r\n\r\n"
_SWITCH = b"HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: h2c\r\n\r\n"
_ODD = b"HTTP/1.1 199 Whatever\r\n\r\n"
_PROC = b"HTTP/1.1 102 Processing\r\n\r\n"
INTERIM_AHEAD = {"inone": b"", "i100": _CONT, "i103": _EARLY, "iboth": _CONT + _EARLY,
                 "i101": _SWITCH, "i199": _ODD, "i102": _PROC, "i103x101": _EARLY + _SWITCH,
                 "i103c": _EARLY}
INTERIM_CLOSE = {"i103c"}
# A 1xx read as a final answer with Connection: close waited for a body that never
# ended, so every reading is bounded.
INTERIM_TIMEOUT = "SET statement_timeout = '20s'"
SWITCH_REFUSAL = "switched protocols with HTTP 101"


def _interim_serve(conn, root, puts, puts_lock):
    def reply(mode, status, body, extra=b"", head=False):
        conn.sendall(INTERIM_AHEAD[mode] + b"HTTP/1.1 " + status + b"\r\nContent-Length: "
                     + str(len(body)).encode() + b"\r\n" + extra + b"\r\n"
                     + (b"" if head else body))

    rf = conn.makefile("rb")
    try:
        while True:
            line = rf.readline()
            if not line:
                break
            hdr = {}
            while True:
                h = rf.readline()
                if h in (b"\r\n", b""):
                    break
                k, _, v = h.decode().partition(":")
                hdr[k.strip().lower()] = v.strip()
            meth, target = line.decode().split()[:2]
            path, _, query = target.partition("?")
            mode, _, rest = path.lstrip("/").partition("/")
            if mode not in INTERIM_AHEAD:
                conn.sendall(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
            elif rest.startswith("v1/"):
                if rest == "v1/config":
                    body = b'{"defaults":{},"overrides":{}}'
                elif rest == "v1/namespaces" and "parent=" not in query:
                    body = b'{"namespaces":[["interim_ns"]]}'
                else:
                    body = b'{"namespaces":[]}'
                reply(mode, b"200 OK", body, b"Content-Type: application/json\r\n")
            elif "list-type=2" in query:
                keys = sorted(p.name for p in root.glob("*.parquet"))
                items = "".join(f"<Contents><Key>{k}</Key><Size>{(root / k).stat().st_size}"
                                "</Size></Contents>" for k in keys)
                body = ('<?xml version="1.0"?><ListBucketResult><IsTruncated>false</IsTruncated>'
                        f"<KeyCount>{len(keys)}</KeyCount>{items}</ListBucketResult>").encode()
                reply(mode, b"200 OK", body, b"Content-Type: application/xml\r\n")
            elif meth == "PUT":
                # An export. With Expect, the interim answer is the early answer to
                # the headers, and the final 200 follows the body with nothing ahead.
                early = hdr.get("expect", "").lower() == "100-continue"
                with puts_lock:
                    puts.append(f"PUT /{mode}/{rest} expect={int(early)}")
                if early:
                    conn.sendall(INTERIM_AHEAD[mode])
                n = int(hdr.get("content-length", "0"))
                while n > 0:
                    got = rf.read(min(n, 65536))
                    if not got:
                        break
                    n -= len(got)
                if n > 0:
                    break
                if early:
                    conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                else:
                    reply(mode, b"200 OK", b"")
            else:
                data = (root / pathlib.PurePosixPath(rest).name).read_bytes()
                if meth == "HEAD":
                    reply(mode, b"200 OK", data, head=True)
                else:
                    lo, hi = map(int, re.match(r"bytes=(\d+)-(\d+)", hdr["range"]).groups())
                    reply(mode, b"206 Partial Content", data[lo:hi + 1],
                          b"Content-Range: bytes %d-%d/%d\r\n" % (lo, hi, len(data)))
                if mode in INTERIM_CLOSE:
                    # Half-close, then take the next request before closing, so the
                    # client reads a clean EOF, not a reset, and retries.
                    conn.shutdown(socket.SHUT_WR)
                    while rf.read(65536):
                        pass
                    break
    except OSError:
        pass
    finally:
        conn.close()


def _interim_read(dsn, sql, needle=None):
    """`sql` after INTERIM_TIMEOUT on one connection -> "no error: <rows>", or the
    SQLSTATE and primary message it failed with. A message that holds `needle` is
    cut to it, as the shell's refusal_of does, so the URL's port does not matter."""
    try:
        with _connect(dsn) as conn:
            conn.execute(INTERIM_TIMEOUT)
            rows = conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        msg = exc.diag.message_primary or ""
        if needle is not None and needle in msg:
            msg = needle
        return f"{exc.sqlstate}: {msg}"
    return "no error: " + " ".join(" ".join(str(v) for v in row) for row in rows)[:200]


@pytest.fixture(scope="module")
def interim(pgc_cluster):
    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-ohr-interim-"))
    wrote = _write_fixture(work / "fixture.parquet")
    if wrote is not None:
        shutil.rmtree(work, ignore_errors=True)
        yield {"absent": wrote}
        return
    lsock = socket.socket()
    lsock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    lsock.bind(("127.0.0.1", 0))
    lsock.listen(16)
    stop = threading.Event()
    puts, puts_lock = [], threading.Lock()

    def accept_loop():
        while not stop.is_set():
            try:
                conn, _ = lsock.accept()
            except OSError:
                return
            threading.Thread(target=_interim_serve, args=(conn, work, puts, puts_lock),
                             daemon=True).start()

    threading.Thread(target=accept_loop, daemon=True).start()
    base = f"http://127.0.0.1:{lsock.getsockname()[1]}"
    dsn = pgc_cluster.dsn()
    rows = f"SELECT count(*) FROM pgcolumnar.read_parquet('{base}/%s/fixture.parquet') AS t({COLDEFS})"
    rest = "SELECT * FROM pgcolumnar.iceberg_rest_namespaces('" + base + "/%s')"
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"DROP SCHEMA IF EXISTS {INTERIM_SCHEMA} CASCADE")
            c.execute("DROP SERVER IF EXISTS ohr_isrv CASCADE")
            c.execute(f"CREATE SCHEMA {INTERIM_SCHEMA}")
            c.execute("CREATE SERVER ohr_isrv FOREIGN DATA WRAPPER pgcolumnar_parquet "
                      f"OPTIONS (endpoint '{base}', region 'us-east-1')")
            c.execute("CREATE USER MAPPING FOR CURRENT_USER SERVER ohr_isrv "
                      "OPTIONS (access_key_id 'pgc', secret_access_key 'pgc')")
            for m in INTERIM_AHEAD:
                c.execute(f"CREATE FOREIGN TABLE {INTERIM_SCHEMA}.glob_{m} ({COLDEFS}) "
                          f"SERVER ohr_isrv OPTIONS (path 's3://{m}/*.parquet')")
        glob = f"SELECT count(*) FROM {INTERIM_SCHEMA}.glob_%s"
        try:
            with socket.create_connection(lsock.getsockname(), timeout=5):
                up = 1
        except OSError:
            up = 0
        r = {"absent": None, "server up": up}
        for m in ("inone", "i100", "i103", "iboth"):
            r[("read", m)] = _interim_read(dsn, rows % m)
        for m in ("inone", "i103", "iboth"):
            r[("glob", m)] = _interim_read(dsn, glob % m)
            r[("rest", m)] = _interim_read(dsn, rest % m)
        r[("read", "i101")] = _interim_read(dsn, rows % "i101", SWITCH_REFUSAL)
        r[("glob", "i101")] = _interim_read(dsn, glob % "i101", SWITCH_REFUSAL)
        r[("rest", "i101")] = _interim_read(dsn, rest % "i101", SWITCH_REFUSAL)
        r[("read", "i103x101")] = _interim_read(dsn, rows % "i103x101", SWITCH_REFUSAL)
        r[("rest", "i103x101")] = _interim_read(dsn, rest % "i103x101", SWITCH_REFUSAL)
        r[("read", "i199")] = _interim_read(dsn, rows % "i199")
        r[("read", "i102")] = _interim_read(dsn, rows % "i102")
        r[("read", "i103c")] = _interim_read(dsn, rows % "i103c")
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(f"CREATE TABLE {INTERIM_SCHEMA}.f_big (id int8, pad text) USING pgcolumnar")
            c.execute(f"INSERT INTO {INTERIM_SCHEMA}.f_big SELECT g, md5(g::text)||md5((g+1)::text) "
                      "FROM generate_series(1,40000) g")
            c.execute(f"CREATE TABLE {INTERIM_SCHEMA}.f_small (id int) USING pgcolumnar")
            c.execute(f"INSERT INTO {INTERIM_SCHEMA}.f_small SELECT generate_series(1,10)")
        export = ("SELECT pgcolumnar.export_parquet('" + INTERIM_SCHEMA + ".%s', '"
                  + base + "/%s/%s.parquet')")
        r[("export big", "i100")] = _interim_read(dsn, export % ("f_big", "i100", "big"))
        with puts_lock:
            r["big expect"] = puts.count("PUT /i100/big.parquet expect=1")
        r[("export big", "i103")] = _interim_read(dsn, export % ("f_big", "i103", "big"))
        r[("export big", "i101")] = _interim_read(dsn, export % ("f_big", "i101", "big"),
                                                  SWITCH_REFUSAL)
        r[("export small", "i101")] = _interim_read(dsn, export % ("f_small", "i101", "small"),
                                                    SWITCH_REFUSAL)
        yield r
    finally:
        try:
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(f"DROP SCHEMA IF EXISTS {INTERIM_SCHEMA} CASCADE")
                c.execute("DROP SERVER IF EXISTS ohr_isrv CASCADE")
        except psycopg.Error:
            pass
        stop.set()
        lsock.close()
        shutil.rmtree(work, ignore_errors=True)


INTERIM_ROWS = f"no error: {G * ROWS_PER_GROUP}"


def test_the_interim_answer_server_is_up(interim, expect):
    if _declined(interim, expect):
        return
    expect.num(interim["server up"], 1, "premise: the interim-answer server is up")


def test_a_read_from_the_interim_answer_server_that_sends_none_reads_every_row(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "inone")], INTERIM_ROWS,
                "G: control: a read from the interim-answer server that sends none reads every row")


def test_a_read_answered_100_continue_first_reads_every_row(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "i100")], INTERIM_ROWS,
                "G: a read whose HEAD and GETs are each answered 100 Continue first reads every row")


def test_a_read_answered_103_early_hints_first_reads_every_row(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "i103")], INTERIM_ROWS,
                "G: a read whose HEAD and GETs are each answered 103 Early Hints first reads every row")


def test_a_read_answered_100_and_then_103_first_reads_every_row(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "iboth")], INTERIM_ROWS,
                "G: a read answered 100 Continue and then 103 Early Hints first reads every row")


def test_an_s3_glob_from_the_server_that_sends_no_interim_answer_reads_every_row(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("glob", "inone")], INTERIM_ROWS,
                "G: control: an s3 glob listed and read from the server that sends no interim answer reads every row")


def test_an_s3_glob_answered_103_early_hints_first_reads_every_row(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("glob", "i103")], INTERIM_ROWS,
                "G: an s3 glob whose LIST and reads are each answered 103 Early Hints first reads every row")


def test_an_s3_glob_answered_100_and_103_first_reads_every_row(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("glob", "iboth")], INTERIM_ROWS,
                "G: an s3 glob whose LIST and reads are each answered 100 Continue and 103 Early Hints first reads every row")


def test_the_rest_catalog_that_sends_no_interim_answer_lists_its_namespace(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("rest", "inone")], "no error: interim_ns",
                "G: control: the REST catalog that sends no interim answer lists its namespace")


def test_a_rest_catalog_answering_after_103_early_hints_lists_its_namespace(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("rest", "i103")], "no error: interim_ns",
                "G: a REST catalog whose answers each follow 103 Early Hints lists its namespace")


def test_a_rest_catalog_answering_after_100_and_103_lists_its_namespace(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("rest", "iboth")], "no error: interim_ns",
                "G: a REST catalog whose answers each follow 100 Continue and 103 Early Hints lists its namespace")


def test_a_read_answered_101_switching_protocols_first_is_refused(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "i101")], f"08P01: {SWITCH_REFUSAL}",
                "G: a read whose HEAD is answered 101 Switching Protocols first is refused")


def test_an_s3_glob_answered_101_switching_protocols_first_is_refused(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("glob", "i101")], f"08P01: {SWITCH_REFUSAL}",
                "G: an s3 glob whose LIST is answered 101 Switching Protocols first is refused")


def test_a_rest_catalog_answering_after_101_switching_protocols_is_refused(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("rest", "i101")], f"08P01: {SWITCH_REFUSAL}",
                "G: a REST catalog whose answer follows 101 Switching Protocols is refused")


def test_a_read_answered_103_and_then_101_is_refused(interim, expect):
    # Each head is checked for 101, not only the first (#2156 review).
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "i103x101")], f"08P01: {SWITCH_REFUSAL}",
                "G: a read whose HEAD is answered 103 Early Hints and then 101 Switching Protocols is refused")


def test_a_rest_catalog_answering_after_103_and_then_101_is_refused(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("rest", "i103x101")], f"08P01: {SWITCH_REFUSAL}",
                "G: a REST catalog whose answer follows 103 Early Hints and then 101 Switching Protocols is refused")


def test_a_read_answered_199_an_unregistered_1xx_first_reads_every_row(interim, expect):
    # 199 pins the top of the 1xx range: a loop that stops at 104 reads it as final.
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "i199")], INTERIM_ROWS,
                "G: a read whose HEAD and GETs are each answered 199, an unregistered 1xx, first reads every row")


def test_a_read_answered_102_processing_first_reads_every_row(interim, expect):
    # 102 is passed over like any other 1xx but 101: only 101 is refused.
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "i102")], INTERIM_ROWS,
                "G: a read whose HEAD and GETs are each answered 102 Processing first reads every row")


def test_a_read_from_a_server_that_sends_103_and_closes_reads_every_row(interim, expect):
    # Each request after the first takes the stale keep-alive retry, which passes
    # over the 1xx as the first attempt does (#2156 review).
    if _declined(interim, expect):
        return
    expect.text(interim[("read", "i103c")], INTERIM_ROWS,
                "G: a read from a server that sends 103 Early Hints and closes after each answer reads every row")


def test_a_large_export_whose_expect_is_answered_100_continue_is_written(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("export big", "i100")], "no error: 40000",
                "G: control: a large export whose Expect is answered 100 Continue is written")


def test_the_large_export_was_sent_with_expect(interim, expect):
    if _declined(interim, expect):
        return
    expect.num(interim["big expect"], 1,
               "premise: the large export was sent with Expect: 100-continue")


def test_a_large_export_whose_expect_is_answered_103_early_hints_is_written(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("export big", "i103")], "no error: 40000",
                "G: a large export whose Expect is answered 103 Early Hints is written")


def test_a_large_export_whose_expect_is_answered_101_is_refused(interim, expect):
    # The early answer during the Expect wait refuses 101 too (#2156 review).
    if _declined(interim, expect):
        return
    expect.text(interim[("export big", "i101")], f"08P01: {SWITCH_REFUSAL}",
                "G: a large export whose Expect is answered 101 Switching Protocols is refused")


def test_a_small_export_answered_101_first_is_refused(interim, expect):
    if _declined(interim, expect):
        return
    expect.text(interim[("export small", "i101")], f"08P01: {SWITCH_REFUSAL}",
                "G: a small export answered 101 Switching Protocols first is refused")
