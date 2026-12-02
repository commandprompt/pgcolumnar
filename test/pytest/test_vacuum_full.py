"""VACUUM FULL and CLUSTER rewrite a columnar table (#2103). The pytest twin of
`test/vacuum_full.sh`, every check by the shell's name.

The table access method's relation_copy_for_cluster callback raised "columnar: CLUSTER
and VACUUM FULL are not supported yet" (REPACK too, on 19), so `vacuumdb --full` stopped
at the first columnar table and `clusterdb` failed once a columnar table had a clustered
index. Core makes an empty transient with a fresh storage id, asks the callback to copy
the live rows into it (in an index's order for CLUSTER), swaps the files, rebuilds the
indexes and drops the transient, which then holds the old file. The callback now copies
the rows the way pgcolumnar.vacuum rewrites them.

These arms assert the rows (md5 against a heap copy with the same history), the dead
versions dropped, the file shrinking, the counts core prints, the layout pgcolumnar.vacuum
gives, index order and zone-map pruning after CLUSTER (btree ascending and descending,
and GiST), the indexes, a UNIQUE index and a projection after both, vacuumdb --full and
clusterdb, a rollback and failures part way, snapshots older than the rewrite (40001,
where heap keeps the old rows: a row group has one xmin for all its rows), and an
immediate stop.

PRIVATE CLUSTER: the immediate stop needs a server of this module's own.
"""
import pathlib
import shutil
import subprocess
import tempfile

import psycopg
import pytest

from pgc_vacuity import query_error

MD5_SQL = "SELECT md5(string_agg(t::text, '' ORDER BY t::text)) FROM {} t"
INV_SQL = "SELECT count(*) FROM (SELECT {k} AS k, lag({k}) OVER (ORDER BY ctid) AS p FROM {t}) s WHERE p > k"
GROUPS_SQL = "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = {}"
DELETED_SQL = "SELECT coalesce(sum(deleted_count), 0) FROM pgcolumnar.delete_vector WHERE storage_id = {}"
LAYOUT_SQL = ("SELECT string_agg(row_count::text, ',' ORDER BY group_number) "
              "FROM pgcolumnar.row_group WHERE storage_id = {}")
RANGE_X = "SELECT count(*) FROM vf_t WHERE x BETWEEN 3000 AND 3499"
RANGE = "SELECT count(*) || '|' || sum(id) FROM {} WHERE x BETWEEN 1000 AND 1500"
NO_SEQ = ("SET enable_seqscan = off", "SET pgcolumnar.enable_custom_scan = off")
PROJ_MD5 = ("SELECT md5(string_agg(x::text, '' ORDER BY x::text)) "
            "FROM pgcolumnar.read_projection('vf_p', 'vf_pp') x")
PROJ_N = "SELECT count(*) FROM pgcolumnar.read_projection('vf_p', 'vf_pp')"
OS_ROWS = "SELECT count(*) || '|' || coalesce(md5(string_agg(a || ':' || c, ',' ORDER BY a)), '-') FROM {}"
VF_MSG = 'could not read table "{}": it was rewritten after this transaction\'s snapshot'
VF_OPTS = "-c statement_timeout=60s -c lock_timeout=30s"
RECOVERY_LINE = "database system was not properly shut down"
FAIL_FN = """CREATE FUNCTION vf_fail(int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF current_setting('vf.fail', true) = 'on' THEN RAISE EXCEPTION 'vf: injected failure'; END IF;
    RETURN $1;
END $$"""


def _q(cluster, sql, db="postgres"):
    """-> the first column of the first row as text, or a distinct failure sentinel."""
    try:
        with psycopg.connect(cluster.dsn(db), autocommit=True, connect_timeout=5) as c:
            row = c.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return query_error(f"no value from {sql}") if row is None or row[0] is None else str(row[0])


def _state(cluster, sql, options=None):
    """-> "ok", or the SQLSTATE the statement failed with."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5,
                             **({"options": options} if options else {})) as c:
            c.execute(sql)
        return "ok"
    except psycopg.Error as exc:
        return exc.sqlstate or "?"


def _session(cluster, *sqls):
    """Run the statements in one session; -> the values the ones that return rows
    gave, joined with |, or the first error."""
    out = []
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            for sql in sqls:
                cur = c.execute(sql)
                if cur.description is not None:
                    out.append(str(cur.fetchone()[0]))
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return "|".join(out)


def _run_tx(cluster, *sqls, db="postgres"):
    """All statements in ONE transaction, as the shell's multi-statement psql_run is
    (psql -c runs them as one): a delete or update in the batch is not yet committed
    when a later CREATE INDEX in it builds, which is the shape that tests the build's
    snapshot filter (jdatcmd's review of #2315: the GiST arm passed a scan that ignores
    the snapshot when each statement committed on its own). A failure rolls the whole
    batch back, as psql's does, and is printed; the reading after it is what fails."""
    with psycopg.connect(cluster.dsn(db), autocommit=False) as c:
        try:
            for sql in sqls:
                c.execute(sql)
            c.commit()
        except psycopg.Error as exc:
            c.rollback()
            print(f"-- batch failed at {sql[:60]}: {str(exc).splitlines()[0]}")


def _run(cluster, *sqls, db="postgres"):
    """Each statement on its own, as the shell's psql_run calls are; a failure is
    printed and the scenario goes on, so the reading after it is what fails."""
    with psycopg.connect(cluster.dsn(db), autocommit=True) as c:
        for sql in sqls:
            try:
                c.execute(sql)
            except psycopg.Error as exc:
                print(f"-- {sql[:60]}: {str(exc).splitlines()[0]}")


def _groups_read(cluster, sql):
    """-> (read, total) chunk groups of a filtered count, from EXPLAIN ANALYZE."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            c.execute("SET enable_indexscan = off")
            c.execute("SET enable_bitmapscan = off")
            plan = [r[0] for r in c.execute(
                f"EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) {sql}").fetchall()]
    except psycopg.Error as exc:
        return (query_error(str(exc).splitlines()[0]), "")

    def field(label):
        for line in plan:
            if label in line:
                return line.split(label)[1].strip()
        return ""
    return field("Columnar Chunk Groups Read:"), field("Columnar Chunk Groups Total:")


def _index_used(cluster, sql):
    """-> "yes" when the plan, with sequential and custom scans off, reads an index."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            for s in NO_SEQ:
                c.execute(s)
            plan = " ".join(r[0] for r in c.execute(f"EXPLAIN (COSTS OFF) {sql}").fetchall())
    except psycopg.Error as exc:
        return f"no: {str(exc).splitlines()[0]}"
    return "yes" if ("Index Scan" in plan or "Index Only Scan" in plan) else f"no: {plan}"


def _by_index(cluster, sql):
    return _session(cluster, *NO_SEQ, sql)


def _recoveries(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count(RECOVERY_LINE)
    except OSError:
        return 0


def _found(notices):
    """-> "removable|nonremovable" from VACUUM FULL or CLUSTER VERBOSE's INFO, or ""."""
    for n in notices:
        if " removable, " in n and "found " in n:
            part = n.split("found ", 1)[1]
            removable = part.split(" removable, ")[0]
            nonremovable = part.split(" removable, ")[1].split(" nonremovable")[0]
            return f"{removable}|{nonremovable}"
    return ""


def _old_snapshot(cluster, table, verb):
    """A REPEATABLE READ snapshot touching only vf_other; VERB commits in another
    session; -> what the snapshot reads of TABLE: "ok|<rows>" or "<SQLSTATE>|<message>"."""
    a = psycopg.connect(cluster.dsn(), autocommit=False, options=VF_OPTS)
    try:
        a.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        a.execute("SELECT count(*) FROM vf_other").fetchone()
        try:
            with psycopg.connect(cluster.dsn(), autocommit=True, options=VF_OPTS) as b:
                b.execute(verb)
        except psycopg.Error as exc:
            print(f"-- {verb}: {str(exc).splitlines()[0]}")
        try:
            return "ok|" + str(a.execute(OS_ROWS.format(table)).fetchone()[0])
        except psycopg.Error as exc:
            return f"{exc.sqlstate}|{exc.diag.message_primary}"
    finally:
        a.rollback()
        a.close()


@pytest.fixture(scope="module")
def vf(pgc_cluster):
    """Every reading the arms assert, in the shell's order."""
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-vacfull-"))
    work.chmod(0o777)
    (work / "primary").mkdir()
    pri = Cluster(pgc_cluster.pg_config, "vacfull", work / "primary", pick_port(12))
    r = {}
    try:
        pri.initdb()
        pri.start()
        _run(pri, "CREATE EXTENSION pgcolumnar")
        md5_of = lambda t: _q(pri, MD5_SQL.format(t))
        sid_of = lambda t: _q(pri, f"SELECT pgcolumnar.get_storage_id('{t}')")
        rfn_of = lambda t: _q(pri, f"SELECT relfilenode FROM pg_class WHERE oid = '{t}'::regclass")
        inv = lambda t, k: _q(pri, INV_SQL.format(t=t, k=k))
        groups = lambda s: _q(pri, GROUPS_SQL.format(s))
        deleted = lambda s: _q(pri, DELETED_SQL.format(s))

        # 1. VACUUM FULL on a multi-group table with deletes and updates
        for t, am in (("vf_t", "pgcolumnar"), ("vf_h", "heap"), ("vf_v", "pgcolumnar")):
            _run(pri, f"CREATE TABLE {t} (id int, x int, junk text, v text) USING {am}")
            if am == "pgcolumnar":
                _run(pri, f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
            _run_tx(pri, f"INSERT INTO {t} SELECT g, (g * 7919) % 12000, 'j', 'v' || g FROM generate_series(1, 12000) g",
                 f"ALTER TABLE {t} DROP COLUMN junk",
                 f"DELETE FROM {t} WHERE id % 3 = 0",
                 f"UPDATE {t} SET v = v || '-u' WHERE id % 5 = 0",
                 f"CREATE UNIQUE INDEX {t}_id ON {t} (id)",
                 f"CREATE INDEX {t}_x ON {t} (x)")
        sid0 = sid_of("vf_t")
        r["premise"] = f"{groups(sid0)}|{deleted(sid0)}|{_q(pri, 'SELECT count(*) FROM vf_t')}"
        r["heap copy"] = (md5_of("vf_h"), md5_of("vf_t"))

        size0 = _q(pri, "SELECT pg_relation_size('vf_t')")
        rfn0 = rfn_of("vf_t")
        notices = []
        try:
            with psycopg.connect(pri.dsn(), autocommit=True) as c:
                c.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
                c.execute("VACUUM (FULL, VERBOSE) vf_t")
            vac = "ok"
        except psycopg.Error as exc:
            vac = exc.sqlstate or "?"
        r["vacuum full"] = (f"{vac}|{md5_of('vf_t')}", f"ok|{md5_of('vf_h')}")
        sid1 = sid_of("vf_t")
        r["new storage"] = ("new" if rfn_of("vf_t") != rfn0 else f"same:{rfn0}") + "|" + \
            ("new" if sid1 != sid0 else f"same:{sid0}->{sid1}") + "|" + \
            _q(pri, f"SELECT (relation_oid = 'vf_t'::regclass)::int FROM pgcolumnar.storage WHERE storage_id = {sid1}")
        r["no dead"] = (f"{deleted(sid1)}|{groups(sid1)}|"
                        f"{_q(pri, f'SELECT coalesce(sum(row_count), 0) FROM pgcolumnar.row_group WHERE storage_id = {sid1}')}")
        size1 = _q(pri, "SELECT pg_relation_size('vf_t')")
        try:
            r["shrinks"] = "smaller" if int(size1) < int(size0) else f"not smaller: {size0} -> {size1} bytes"
        except ValueError:
            r["shrinks"] = f"not smaller: {size0} -> {size1} bytes"
        r["counts"] = f"{_found(notices)}|{_q(pri, 'SELECT reltuples::bigint FROM pg_class WHERE oid = ' + repr('vf_t') + '::regclass')}"
        r["old rows"] = (f"{groups(sid0)}|{deleted(sid0)}|"
                         f"{_q(pri, f'SELECT count(*) FROM pgcolumnar.storage WHERE storage_id = {sid0}')}")
        r["frozenxid"] = _q(pri, "SELECT relfrozenxid FROM pg_class WHERE oid = 'vf_t'::regclass")
        _run(pri, "SELECT pgcolumnar.vacuum('vf_v')")
        r["layout"] = (f"{_q(pri, LAYOUT_SQL.format(sid_of('vf_t')))}|{md5_of('vf_t')}",
                       f"{_q(pri, LAYOUT_SQL.format(sid_of('vf_v')))}|{md5_of('vf_v')}")

        # 2. CLUSTER USING an index
        inv0 = inv("vf_t", "x")
        read, total = _groups_read(pri, RANGE_X)
        r["cluster premise"] = (("unordered" if inv0.isdigit() and int(inv0) > 0 else f"ordered:{inv0}") + "|" +
                                ("every" if read != "" and read == total else f"read {read}/{total}"))
        rfn1 = rfn_of("vf_t")
        st = _state(pri, "CLUSTER vf_t USING vf_t_x")
        r["cluster"] = (f"{st}|{'rewritten' if rfn_of('vf_t') != rfn1 else 'not rewritten'}|{md5_of('vf_t')}",
                        f"ok|rewritten|{md5_of('vf_h')}")
        r["order"] = inv("vf_t", "x")
        read, total = _groups_read(pri, RANGE_X)
        r["pruned"] = ("pruned" if read.isdigit() and int(read) <= 2 and total == "8"
                       else f"read {read}/{total}")
        r["clustered"] = _q(pri, "SELECT string_agg(c.relname || '=' || i.indisclustered, ',' ORDER BY c.relname) "
                                 "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                                 "WHERE i.indrelid = 'vf_t'::regclass")
        _run(pri, "CREATE INDEX vf_t_xd ON vf_t (x DESC)")
        st = _state(pri, "CLUSTER vf_t USING vf_t_xd")
        r["desc"] = (f"{st}|{inv('vf_t', '(-x)')}|{md5_of('vf_t')}", f"ok|0|{md5_of('vf_h')}")
        st1 = _state(pri, "ALTER TABLE vf_t CLUSTER ON vf_t_x")
        st2 = _state(pri, "CLUSTER vf_t")
        r["bare"] = (f"{st1}|{st2}|{inv('vf_t', 'x')}|{md5_of('vf_t')}", f"ok|ok|0|{md5_of('vf_h')}")
        _run(pri, "DROP INDEX vf_t_xd")

        _run_tx(pri, "CREATE TABLE vf_g (p point, a int) USING pgcolumnar",
             "INSERT INTO vf_g SELECT point(g % 97, g % 89), g FROM generate_series(1, 3000) g",
             "DELETE FROM vf_g WHERE a % 4 = 0",
             "CREATE INDEX vf_g_p ON vf_g USING gist (p)")
        g_sql = "SELECT md5(string_agg(a::text, ',' ORDER BY a)) FROM vf_g"
        g_md5 = _q(pri, g_sql)
        st = _state(pri, "CLUSTER vf_g USING vf_g_p")
        r["gist"] = (f"{st}|{_q(pri, 'SELECT count(*) FROM vf_g')}|{_q(pri, g_sql)}", f"ok|2250|{g_md5}")

        # 3. indexes after both
        r["indexes"] = (f"{_q(pri, 'SELECT bool_and(indisvalid AND indisready)::text FROM pg_index WHERE indrelid = ' + repr('vf_t') + '::regclass')}|"
                        f"{_index_used(pri, RANGE.format('vf_t'))}|{_by_index(pri, RANGE.format('vf_t'))}",
                        f"true|yes|{_q(pri, RANGE.format('vf_h'))}")
        dup = _state(pri, "INSERT INTO vf_t (id, x, v) VALUES (1, -1, 'dup')")
        new = _state(pri, "INSERT INTO vf_t (id, x, v) VALUES (12001, -1, 'new')")
        r["unique"] = f"{dup}|{new}|{_q(pri, 'SELECT count(*) FROM vf_t WHERE id IN (1, 12001)')}"
        _run(pri, "DELETE FROM vf_t WHERE id = 12001")

        # 4. a projection
        _run_tx(pri, "CREATE TABLE vf_p (id int, a int, b text) USING pgcolumnar",
             "SELECT pgcolumnar.add_projection('vf_p', 'vf_pp', ARRAY['a', 'b'], ARRAY['a'])",
             "INSERT INTO vf_p SELECT g, g % 50, 'b' || g FROM generate_series(1, 20000) g",
             "DELETE FROM vf_p WHERE id % 4 = 0",
             "CREATE INDEX vf_p_id ON vf_p (id)")
        proj_md5 = _q(pri, PROJ_MD5)
        p_sid = sid_of("vf_p")
        p_psid = _q(pri, f"SELECT proj_storage_id FROM pgcolumnar.projection WHERE storage_id = {p_sid} AND name = 'vf_pp'")
        r["proj premise"] = (f"{_q(pri, PROJ_N)}|{'hashed' if len(proj_md5) == 32 else 'no md5: ' + proj_md5}|"
                             f"{'recorded' if p_psid.isdigit() else 'unrecorded'}")
        st = _state(pri, "VACUUM FULL vf_p")
        r["proj vf"] = (f"{st}|{_q(pri, PROJ_N)}|{_q(pri, PROJ_MD5)}", f"ok|15000|{proj_md5}")
        r["proj old rows"] = _q(pri, f"SELECT (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id IN ({p_sid}, {p_psid})) "
                                     f"+ (SELECT count(*) FROM pgcolumnar.projection WHERE storage_id = {p_sid})")
        st = _state(pri, "CLUSTER vf_p USING vf_p_id")
        r["proj cluster"] = (f"{st}|{_q(pri, PROJ_N)}|{_q(pri, PROJ_MD5)}", f"ok|15000|{proj_md5}")
        _run(pri, "INSERT INTO vf_p SELECT g, g % 50, 'b' || g FROM generate_series(20001, 20100) g")
        r["proj after"] = f"{_q(pri, PROJ_N)}|{_q(pri, 'SELECT count(*) FROM vf_p')}"

        # 5. vacuumdb --full and clusterdb
        _run(pri, "CREATE DATABASE vf_tools")
        _run(pri, "CREATE EXTENSION pgcolumnar",
             "CREATE TABLE a_heap (id int, v text)",
             "INSERT INTO a_heap SELECT g, 'h' || g FROM generate_series(1, 3000) g",
             "DELETE FROM a_heap WHERE id % 2 = 0",
             "CREATE TABLE b_col (id int, v text) USING pgcolumnar",
             "INSERT INTO b_col SELECT g, 'c' || g FROM generate_series(1, 3000) g",
             "DELETE FROM b_col WHERE id % 2 = 0",
             "CREATE TABLE c_heap (id int)",
             "INSERT INTO c_heap SELECT generate_series(1, 1000)",
             "DELETE FROM c_heap WHERE id % 2 = 0",
             "CREATE TABLE d_col (id int, k int) USING pgcolumnar",
             "INSERT INTO d_col SELECT g, (g * 37) % 3000 FROM generate_series(1, 3000) g",
             "CREATE INDEX d_col_k ON d_col (k)", db="vf_tools")
        rels = ("a_heap", "b_col", "c_heap", "d_col")
        rfns = lambda: {n: _q(pri, f"SELECT relfilenode FROM pg_class WHERE relname = '{n}'", "vf_tools") for n in rels}
        before = rfns()
        conn = ["-h", "127.0.0.1", "-p", str(pri.port), "-U", "postgres"]
        vdb = subprocess.run([str(pathlib.Path(pri.bindir) / "vacuumdb"), *conn, "--full", "-d", "vf_tools"],
                             capture_output=True, text=True)
        print("-- vacuumdb:", vdb.stdout, vdb.stderr)
        after = rfns()
        changed = "".join(f"{n} " for n in rels if after[n] != before[n] and after[n].isdigit())
        r["vacuumdb"] = f"rc={vdb.returncode}|{changed}|{_q(pri, 'SELECT count(*) || ' + repr('/') + ' || sum(id) FROM b_col', 'vf_tools')}"
        _run(pri, "ALTER TABLE d_col CLUSTER ON d_col_k", db="vf_tools")
        d_rfn = _q(pri, "SELECT relfilenode FROM pg_class WHERE relname = 'd_col'", "vf_tools")
        cdb = subprocess.run([str(pathlib.Path(pri.bindir) / "clusterdb"), *conn, "-d", "vf_tools"],
                             capture_output=True, text=True)
        print("-- clusterdb:", cdb.stdout, cdb.stderr)
        rew = "rewritten" if _q(pri, "SELECT relfilenode FROM pg_class WHERE relname = 'd_col'", "vf_tools") != d_rfn \
            else "not rewritten"
        r["clusterdb"] = (f"rc={cdb.returncode}|{rew}|"
                          f"{_q(pri, INV_SQL.format(t='d_col', k='k'), 'vf_tools')}|"
                          f"{_q(pri, 'SELECT count(*) || ' + repr('/') + ' || sum(id) FROM d_col', 'vf_tools')}")

        # 6. transactions, rollback and failures part way
        _run_tx(pri, "CREATE TABLE vf_r (id int, k int) USING pgcolumnar",
             "SELECT pgcolumnar.set_options('vf_r', stripe_row_limit => 1000)",
             "INSERT INTO vf_r SELECT g, (g * 31) % 5000 FROM generate_series(1, 5000) g",
             "DELETE FROM vf_r WHERE id % 5 = 0",
             "CREATE INDEX vf_r_k ON vf_r (k)",
             FAIL_FN,
             "CREATE INDEX vf_r_f ON vf_r (vf_fail(id))")

        def r_state():
            s = sid_of("vf_r")
            return (f"{s}|{groups(s)}|{deleted(s)}|{_q(pri, 'SELECT count(*) FROM pgcolumnar.storage')}|"
                    f"{md5_of('vf_r')}")
        r0 = r_state()
        r_sid0 = sid_of("vf_r")
        r["xact block"] = (f"{_state(pri, 'BEGIN; VACUUM FULL vf_r; COMMIT;')}|{r_state()}", f"25001|{r0}")
        inside = _session(pri, "BEGIN", "CLUSTER vf_r USING vf_r_k",
                          f"SELECT (pgcolumnar.get_storage_id('vf_r') <> {r_sid0})::int || '/' || count(*) FROM vf_r",
                          "ROLLBACK")
        r["rollback"] = (f"{inside}|{r_state()}", f"1/4000|{r0}")
        st = _state(pri, "VACUUM FULL vf_r", options="-c vf.fail=on")
        r["fail swap"] = (f"{st}|{r_state()}", f"P0001|{r0}")
        _run(pri, "DROP INDEX vf_r_f", "CREATE INDEX vf_r_f ON vf_r (vf_fail(k))")
        r0 = r_state()
        st = _state(pri, "CLUSTER vf_r USING vf_r_f", options="-c vf.fail=on")
        r["fail sort"] = (f"{st}|{r_state()}", f"P0001|{r0}")
        # 5000 stored rows with 1000 deleted, then 80 more deleted and 500 inserted in the
        # CLUSTER's own transaction. The DELETE reads the table, which writes out what was
        # buffered before it, so the INSERT goes last: its rows are still buffered when
        # CLUSTER starts. 5500 stored, 4420 live.
        own_notices = []
        try:
            with psycopg.connect(pri.dsn(), autocommit=True) as c:
                c.add_notice_handler(lambda d: own_notices.append(d.message_primary or ""))
                for sql in ("BEGIN", "DELETE FROM vf_r WHERE id BETWEEN 1 AND 100",
                            "INSERT INTO vf_r SELECT g, g FROM generate_series(5001, 5500) g",
                            "CLUSTER (VERBOSE) vf_r USING vf_r_k", "COMMIT"):
                    c.execute(sql)
        except psycopg.Error as exc:
            print(f"-- own rows: {str(exc).splitlines()[0]}")
        r["own rows"] = (f"{_q(pri, 'SELECT count(*) || ' + repr('/') + ' || sum(id) FROM vf_r')}|{inv('vf_r', 'k')}|"
                         f"{_found(own_notices)}",
                         _q(pri, "SELECT count(*) || '/' || sum(g) FROM generate_series(101, 5500) g "
                                 "WHERE g > 5000 OR g % 5 <> 0") + "|0|1080|4420")
        _run(pri, "CREATE FUNCTION vf_noop() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$",
             "CREATE CONSTRAINT TRIGGER vf_r_deferred AFTER INSERT ON vf_r DEFERRABLE INITIALLY DEFERRED "
             "FOR EACH ROW EXECUTE FUNCTION vf_noop()")
        r["pending"] = _state(pri, "BEGIN; INSERT INTO vf_r VALUES (-1, -1); CLUSTER vf_r USING vf_r_k; COMMIT;")

        # 7. snapshots older than the rewrite
        _run(pri, "CREATE TABLE vf_other (x int)")

        def os_mk(t, am):
            _run_tx(pri, f"CREATE TABLE {t} (a int, c int) USING {am}",
                 f"INSERT INTO {t} SELECT g, g % 100 FROM generate_series(1, 3000) g",
                 f"CREATE INDEX {t}_a ON {t} (a)",
                 f"DELETE FROM {t} WHERE a % 3 = 0")
        os_mk("vf_os_h", "heap")
        os_h = _q(pri, OS_ROWS.format("vf_os_h"))
        r["os heap"] = (_old_snapshot(pri, "vf_os_h", "VACUUM FULL vf_os_h"), f"ok|{os_h}")
        os_mk("vf_os_v", "pgcolumnar")
        r["os vf"] = _old_snapshot(pri, "vf_os_v", "VACUUM FULL vf_os_v")
        r["os vf after"] = (_q(pri, OS_ROWS.format("vf_os_v")), os_h)
        os_mk("vf_os_c", "pgcolumnar")
        r["os cluster"] = _old_snapshot(pri, "vf_os_c", "CLUSTER vf_os_c USING vf_os_c_a")
        r["os cluster after"] = (_q(pri, OS_ROWS.format("vf_os_c")), os_h)

        os_mk("vf_os_rr", "pgcolumnar")
        a = psycopg.connect(pri.dsn(), autocommit=False, options=VF_OPTS)
        try:
            a.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
            a.execute("SELECT count(*) FROM vf_other").fetchone()
            _run(pri, "INSERT INTO vf_os_rr VALUES (5000, 1)")
            try:
                a.execute("CLUSTER vf_os_rr USING vf_os_rr_a")
                rr = "ok"
            except psycopg.Error as exc:
                rr = exc.sqlstate or "?"
        finally:
            a.rollback()
            a.close()
        r["rr"] = f"{rr}|{_q(pri, 'SELECT count(*) FROM vf_os_rr')}"

        # 8. an immediate stop after the rewrite
        _run_tx(pri, "CREATE TABLE vf_c (id int, k int, v text) USING pgcolumnar",
             "SELECT pgcolumnar.set_options('vf_c', stripe_row_limit => 2000)",
             "INSERT INTO vf_c SELECT g, (g * 13) % 10000, 'c' || g FROM generate_series(1, 10000) g",
             "DELETE FROM vf_c WHERE id % 4 = 0",
             "CREATE INDEX vf_c_k ON vf_c (k)")
        c_md5 = md5_of("vf_c")
        redo_before = _recoveries(pri)
        done = f"{_state(pri, 'VACUUM FULL vf_c')}|{_state(pri, 'CLUSTER vf_c USING vf_c_k')}"
        pri.stop()      # pg_ctl stop -m immediate
        pri.start()
        redo_after = _recoveries(pri)
        r["recovered"] = "recovered" if redo_after > redo_before else f"no recovery: {redo_before} -> {redo_after}"
        crange = "SELECT count(*) || '|' || sum(id) FROM vf_c WHERE k BETWEEN 100 AND 900"
        r["crash"] = (f"{done}|{md5_of('vf_c')}|{inv('vf_c', 'k')}|{_by_index(pri, crange)}",
                      f"ok|ok|{c_md5}|0|" + _q(pri, "SELECT count(*) || '|' || sum(g) FROM generate_series(1, 10000) g "
                                                   "WHERE g % 4 <> 0 AND (g * 13) % 10000 BETWEEN 100 AND 900"))
        yield r
    finally:
        pri.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_premise_the_table_spans_row_groups_with_dead_versions(vf, expect):
    expect.text(vf["premise"], "14|5600|8000",
                "premise: the table spans 14 row groups holding 5600 dead row versions, and 8000 live rows")


def test_premise_the_vacuum_full_heap_copy(vf, expect):
    expect.hash(vf["heap copy"][0], vf["heap copy"][1], "premise: the heap copy holds the same rows")


def test_vacuum_full_keeps_the_rows(vf, expect):
    expect.text(vf["vacuum full"][0], vf["vacuum full"][1],
                "VACUUM FULL on a columnar table succeeds and reads the same rows as its heap copy")


def test_vacuum_full_gives_new_storage(vf, expect):
    expect.text(vf["new storage"], "new|new|1",
                "VACUUM FULL gives the table a new file and a new storage id, and its storage row names the table")


def test_vacuum_full_leaves_no_dead_version(vf, expect):
    expect.text(vf["no dead"], "0|8|8000",
                "VACUUM FULL leaves no dead row version and keeps the table's stripe_row_limit")


def test_vacuum_full_shrinks_the_file(vf, expect):
    expect.text(vf["shrinks"], "smaller", "VACUUM FULL shrinks the table's file")


def test_vacuum_full_reports_the_counts(vf, expect):
    expect.text(vf["counts"], "5600|8000|8000",
                "VACUUM FULL VERBOSE reports the 5600 dead versions as removable and the 8000 live rows, "
                "and reltuples is 8000")


def test_vacuum_full_drops_the_old_catalog_rows(vf, expect):
    expect.text(vf["old rows"], "0|0|0", "VACUUM FULL drops the old storage's catalog rows at commit")


def test_vacuum_full_leaves_relfrozenxid_zero(vf, expect):
    expect.text(vf["frozenxid"], "0", "VACUUM FULL leaves relfrozenxid at 0, as pgcolumnar.vacuum does")


def test_vacuum_full_lays_out_what_pgcolumnar_vacuum_does(vf, expect):
    expect.text(vf["layout"][0], vf["layout"][1],
                "VACUUM FULL lays out the same row groups and rows as pgcolumnar.vacuum")


def test_premise_before_cluster(vf, expect):
    expect.text(vf["cluster premise"], "unordered|every",
                "premise: before CLUSTER the rows are not in x order, and a range query on x reads every row group")


def test_cluster_keeps_the_rows(vf, expect):
    expect.text(vf["cluster"][0], vf["cluster"][1],
                "CLUSTER USING an index succeeds and reads the same rows as the heap copy")


def test_cluster_stores_index_order(vf, expect):
    expect.text(vf["order"], "0", "after CLUSTER the rows are stored in the index's order")


def test_cluster_lets_the_zone_maps_prune(vf, expect):
    expect.text(vf["pruned"], "pruned",
                "after CLUSTER the zone maps prune a range query on the key: it reads at most 2 of 8 row groups")


def test_cluster_marks_the_index(vf, expect):
    expect.text(vf["clustered"], "vf_t_id=false,vf_t_x=true", "CLUSTER marks the index clustered")


def test_cluster_using_a_descending_index(vf, expect):
    expect.text(vf["desc"][0], vf["desc"][1], "CLUSTER USING a descending index stores the rows in descending order")


def test_a_bare_cluster_uses_the_marked_index(vf, expect):
    expect.text(vf["bare"][0], vf["bare"][1], "ALTER TABLE ... CLUSTER ON then a bare CLUSTER uses the marked index")


def test_cluster_using_a_gist_index(vf, expect):
    expect.text(vf["gist"][0], vf["gist"][1], "CLUSTER USING a GiST index succeeds and keeps the rows")


def test_the_indexes_after_both(vf, expect):
    expect.text(vf["indexes"][0], vf["indexes"][1],
                "after VACUUM FULL and CLUSTER every index is valid, and an index scan finds the rows heap finds")


def test_the_unique_index_still_refuses(vf, expect):
    expect.text(vf["unique"], "23505|ok|2", "the UNIQUE index still refuses a duplicate key, and takes a new one")


def test_premise_the_projection(vf, expect):
    expect.text(vf["proj premise"], "15000|hashed|recorded", "premise: the projection reads the table's 15000 live rows")


def test_a_projection_after_vacuum_full(vf, expect):
    expect.text(vf["proj vf"][0], vf["proj vf"][1], "a projection reads the same rows after VACUUM FULL")


def test_vacuum_full_drops_the_old_projection_rows(vf, expect):
    expect.text(vf["proj old rows"], "0", "VACUUM FULL drops the old storage and projection catalog rows at commit")


def test_a_projection_after_cluster(vf, expect):
    expect.text(vf["proj cluster"][0], vf["proj cluster"][1], "a projection reads the same rows after CLUSTER")


def test_the_projection_takes_new_rows(vf, expect):
    expect.text(vf["proj after"], "15100|15100", "and the projection takes rows written after the rewrite")


def test_vacuumdb_full(vf, expect):
    expect.text(vf["vacuumdb"], "rc=0|a_heap b_col c_heap d_col |1500/2250000",
                "vacuumdb --full completes on a database holding columnar and heap tables, and rewrites every one")


def test_clusterdb(vf, expect):
    expect.text(vf["clusterdb"], "rc=0|rewritten|0|3000/4501500",
                "clusterdb completes on a database holding a columnar table with a clustered index, and orders it")


def test_vacuum_full_in_a_transaction_block(vf, expect):
    expect.text(vf["xact block"][0], vf["xact block"][1],
                "control: VACUUM FULL inside a transaction block is refused with 25001, as on heap")


def test_cluster_rolls_back(vf, expect):
    expect.text(vf["rollback"][0], vf["rollback"][1],
                "CLUSTER of one table runs inside a transaction block, and ROLLBACK restores its storage, "
                "catalog rows and rows")


def test_a_vacuum_full_failing_after_the_swap(vf, expect):
    expect.text(vf["fail swap"][0], vf["fail swap"][1],
                "a VACUUM FULL that fails after the swap, in the index rebuild, leaves the table as it was")


def test_a_cluster_failing_in_its_sort(vf, expect):
    expect.text(vf["fail sort"][0], vf["fail sort"][1],
                "a CLUSTER that fails part way through its sort leaves the table as it was")


def test_cluster_keeps_its_own_transactions_rows(vf, expect):
    expect.text(vf["own rows"][0], vf["own rows"][1],
                "CLUSTER keeps the rows its own transaction inserted and deleted before it, and counts them")


def test_cluster_with_a_pending_deferred_trigger(vf, expect):
    expect.text(vf["pending"], "55006",
                "control: CLUSTER with a deferred trigger event pending on the table is refused with 55006, as on heap")


def test_heap_control_old_snapshot(vf, expect):
    expect.text(vf["os heap"][0], vf["os heap"][1],
                "heap control: a REPEATABLE READ snapshot taken before VACUUM FULL still reads the rows it saw")


def test_an_old_snapshot_after_vacuum_full(vf, expect):
    expect.text(vf["os vf"], "40001|" + VF_MSG.format("vf_os_v"),
                "a REPEATABLE READ snapshot taken before VACUUM FULL raises 40001 instead of reading the rewritten table")


def test_a_new_snapshot_after_vacuum_full(vf, expect):
    expect.text(vf["os vf after"][0], vf["os vf after"][1], "a snapshot taken after VACUUM FULL commits reads every row")


def test_an_old_snapshot_after_cluster(vf, expect):
    expect.text(vf["os cluster"], "40001|" + VF_MSG.format("vf_os_c"),
                "a REPEATABLE READ snapshot taken before CLUSTER raises 40001 instead of reading the rewritten table")


def test_a_new_snapshot_after_cluster(vf, expect):
    expect.text(vf["os cluster after"][0], vf["os cluster after"][1],
                "a snapshot taken after CLUSTER commits reads every row")


def test_cluster_at_repeatable_read_after_a_concurrent_insert(vf, expect):
    expect.text(vf["rr"], "40001|2001",
                "CLUSTER in a REPEATABLE READ transaction whose snapshot predates another session's insert raises 40001")


def test_premise_the_vacuum_full_restart_recovered(vf, expect):
    expect.text(vf["recovered"], "recovered", "premise: the restart ran crash recovery")


def test_the_rewrite_survives_an_immediate_stop(vf, expect):
    expect.text(vf["crash"][0], vf["crash"][1],
                "after an immediate stop and restart the table VACUUM FULL and CLUSTER rewrote reads the same rows, "
                "by index too")
