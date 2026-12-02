"""REPACK on a columnar table rewrites it (#399, #2103). The pytest twin of
`test/native_repack.sh`, every check by the shell's name. PostgreSQL 19 and later only.

REPACK replaces CLUSTER and VACUUM FULL in 19 and dispatches through
relation_copy_for_cluster. Until #2103 pgColumnar registered that callback as a stub
that raised, and these checks pinned the refusal; they now assert what REPACK does: it
rewrites the table into new storage, drops the deleted rows, keeps every live row, the
options and the access method, and REPACK ... USING INDEX stores the rows in the
index's order. REPACK (CONCURRENTLY) needs two fixtures: without an identity index core
refuses it before the access method is reached, and with one heap succeeds while a
columnar table is refused (by core's heap-only check from 19beta4, by ours before).

A PRIVATE CLUSTER at wal_level=logical, which the concurrent form needs and the session
cluster does not have.
"""
import pathlib
import shutil
import tempfile

import psycopg

ROWS = 20000
HASH = "SELECT md5(string_agg(id::text||':'||v, ',' ORDER BY id)) FROM {}"
OPTS = ("SELECT stripe_row_limit || '/' || compression FROM pgcolumnar.options o "
        "JOIN pg_class c ON c.oid = o.regclass WHERE c.relname = 'rp'")
DEAD = ("SELECT coalesce(sum(deleted_count), 0) FROM pgcolumnar.delete_vector "
        "WHERE storage_id = pgcolumnar.get_storage_id('rp')")
SID = "SELECT pgcolumnar.get_storage_id('rp')"
GROUPS = "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('rp')"
INV_V = "SELECT count(*) FROM (SELECT v, lag(v) OVER (ORDER BY ctid) AS p FROM rp) s WHERE p > v"


def _one(conn, sql):
    return conn.execute(sql).fetchone()[0]


def _err(conn, sql):
    """-> the error's primary message and detail, or '' when the statement succeeded."""
    try:
        conn.execute(sql)
        return ""
    except psycopg.Error as exc:
        return f"{exc.diag.message_primary} {exc.diag.message_detail or ''}"


def test_repack_on_a_columnar_table(pgc_cluster, expect):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-repack-"))
    work.chmod(0o777)
    (work / "data").mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "repack", work / "data", pick_port(23))
    try:
        cluster.initdb()
        with open(cluster.datadir / "postgresql.conf", "a") as fh:
            fh.write("wal_level=logical\nmax_locks_per_transaction=1024\nmax_wal_senders=10\n"
                     "max_replication_slots=10\n")
        cluster.start()
        with psycopg.connect(cluster.dsn(), autocommit=True) as conn:
            srv = str(_one(conn, "SHOW server_version_num"))
            if not srv.isdigit():
                # a cluster that stopped talking, not an older major (the shell's pgc_fail)
                expect.text(srv, "a server_version_num", "the server did not answer 'SHOW server_version_num'")
            major = int(srv) // 10000
            if major < 19:
                expect.cannot_run("UNSUPPORTED_MAJOR", f"REPACK arrived in PostgreSQL 19; this server is {major}",
                                  name="REPACK")
                return
            for sql in ("CREATE EXTENSION pgcolumnar",
                        "CREATE TABLE rp (id int, v text) USING pgcolumnar",
                        "SELECT pgcolumnar.set_options('rp', stripe_row_limit => 5000, compression => 'zstd')",
                        f"INSERT INTO rp SELECT g, 'x'||g FROM generate_series(1,{ROWS}) g",
                        "DELETE FROM rp WHERE id % 3 = 0",
                        "CREATE INDEX rp_id ON rp (id)",
                        "CREATE INDEX rp_v ON rp (v)",
                        "CREATE TABLE rp_heap (id int, v text)",
                        f"INSERT INTO rp_heap SELECT g, 'x'||g FROM generate_series(1,{ROWS}) g",
                        "CREATE INDEX rp_heap_id ON rp_heap (id)"):
                conn.execute(sql)
            live, hash_before, opts_before = _one(conn, "SELECT count(*) FROM rp"), _one(conn, HASH.format("rp")), \
                _one(conn, OPTS)
            # asserted here, before any REPACK can touch the table
            expect.num(_one(conn, DEAD), ROWS // 3, "premise: the table holds deleted rows for REPACK to reclaim")
            inv0 = _one(conn, INV_V)
            expect.text("unordered" if inv0 > 0 else f"ordered:{inv0}", "unordered",
                        "premise: the rows are not stored in v order before REPACK USING INDEX")

            # REPACK rewrites the table (#2103)
            sid0 = _one(conn, SID)
            e = _err(conn, "REPACK rp") or "ok"
            sid1 = _one(conn, SID)
            expect.text(f"{e}|{'new' if sid1 != sid0 else f'same:{sid0}'}|{_one(conn, DEAD)}|"
                        f"{_one(conn, 'SELECT count(*) FROM rp')}|{_one(conn, HASH.format('rp'))}",
                        f"ok|new|0|{live}|{hash_before}",
                        "REPACK on a columnar table rewrites it into new storage, keeps every live row and drops the "
                        "deleted ones (#2103)")
            expect.text(f"{_one(conn, OPTS)}|{_one(conn, GROUPS)}|"
                        f"{_one(conn, 'SELECT amname::text FROM pg_am a JOIN pg_class c ON c.relam = a.oid WHERE c.relname = ' + repr('rp'))}",
                        f"{opts_before}|{(live + 4999) // 5000}|pgcolumnar",
                        "and keeps the table's storage options and access method")
            e = _err(conn, "REPACK rp USING INDEX rp_v") or "ok"
            expect.text(f"{e}|{_one(conn, INV_V)}|{_one(conn, HASH.format('rp'))}", f"ok|0|{hash_before}",
                        "REPACK ... USING INDEX stores the rows in the index's order (#2103)")
            sid0 = _one(conn, SID)
            e = _err(conn, "REPACK (VERBOSE) rp") or "ok"
            sid1 = _one(conn, SID)
            expect.text(f"{e}|{'new' if sid1 != sid0 else f'same:{sid0}'}|{_one(conn, HASH.format('rp'))}",
                        f"ok|new|{hash_before}", "REPACK (VERBOSE) rewrites it too")
            e1 = _err(conn, "CLUSTER rp USING rp_id") or "ok"
            e2 = _err(conn, "VACUUM FULL rp") or "ok"
            expect.text(f"{e1}|{e2}|{_one(conn, HASH.format('rp'))}", f"ok|ok|{hash_before}",
                        "CLUSTER and VACUUM FULL, the spellings REPACK replaces, rewrite it too")

            # REPACK (CONCURRENTLY): without an identity index core refuses it first
            nopk = _err(conn, "REPACK (CONCURRENTLY) rp")
            expect.text("no (ours: %s)" % nopk if "not supported" in nopk
                        else "yes" if "cannot execute REPACK" in nopk else f"no ({nopk})", "yes",
                        "without an identity index it is refused by PostgreSQL, not by us")
            for sql in ("CREATE TABLE rp_pk (id int PRIMARY KEY, v text) USING pgcolumnar",
                        f"INSERT INTO rp_pk SELECT g, 'x'||g FROM generate_series(1,{ROWS}) g",
                        "CREATE TABLE rp_pk_heap (id int PRIMARY KEY, v text)",
                        f"INSERT INTO rp_pk_heap SELECT g, 'x'||g FROM generate_series(1,{ROWS}) g"):
                conn.execute(sql)
            pk_rows, pk_hash = _one(conn, "SELECT count(*) FROM rp_pk"), _one(conn, HASH.format("rp_pk"))
            expect.text(_err(conn, "REPACK (CONCURRENTLY) rp_pk_heap") or "succeeded", "succeeded",
                        "control: with an identity index, REPACK (CONCURRENTLY) succeeds on heap")
            # from 19beta4 core refuses a non-heap AM first (#1337); earlier betas reach ours
            c_pk = _err(conn, "REPACK (CONCURRENTLY) rp_pk")
            expect.text("yes" if ("REPACK (CONCURRENTLY) is not supported" in c_pk
                                  or 'only supported for the "heap" access method' in c_pk)
                        else f"no ({c_pk or 'succeeded'})", "yes",
                        "and on a columnar table it is refused: by core's heap-only check from 19beta4, else by ours")
            expect.num(_one(conn, "SELECT count(*) FROM rp_pk"), pk_rows,
                       "the columnar table is undamaged after the refused concurrent repack: rows")
            expect.text(_one(conn, HASH.format("rp_pk")), pk_hash,
                        "the columnar table is undamaged after the refused concurrent repack: content")

            expect.text(_err(conn, "REPACK rp_heap") or "succeeded", "succeeded",
                        "control: REPACK works on a heap table on this build")

    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)
