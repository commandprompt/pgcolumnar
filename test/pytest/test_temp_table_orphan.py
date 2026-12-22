"""Another backend's columnar temp table can be dropped (#2497). The pytest twin of
`test/temp_table_orphan.sh`, every check by the shell's name.

The drop hook read the relation's metapage for the storage id that keys its pgcolumnar.*
rows. PostgreSQL refuses to read another backend's temp relation through the buffer
manager, so the drop failed with "cannot access temporary tables of other sessions". An
orphan a crash left then failed autovacuum every naptime, before it reached any other
table of the database. A superuser's DROP TABLE or DROP SCHEMA failed the same way, for an
orphan and for a live session's table, and so did the next backend given that temp
namespace, which empties it before its first temp table.

The hook now finds such a relation's storage ids in pgcolumnar.storage by relation_oid.
Each arm checks that the drop succeeds, as heap's does, and that no catalog row is left for
the table's storage ids or its oid. The tables carry an index, six row groups, deleted rows
and an options row. The orphan autovacuum drops has a projection too, so the drop must
delete two storage ids.

A PRIVATE CLUSTER, crashed twice with pg_ctl -m immediate, with autovacuum on a one-second
naptime for one phase. The holding sessions are open connections, which is all a temp
table needs to outlive its statement.
"""
import pathlib
import shutil
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

META_LEFT = r"""CREATE FUNCTION tto_meta_left(ids bigint[], rel oid) RETURNS text LANGUAGE plpgsql AS $f$
DECLARE r record; n bigint; acc text := '';
BEGIN
  FOR r IN SELECT c.relname, a.attname, a.atttypid FROM pg_attribute a
      JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace s ON s.oid = c.relnamespace
      WHERE s.nspname = 'pgcolumnar' AND c.relkind = 'r' AND a.attnum > 0 AND NOT a.attisdropped
        AND ((a.attname IN ('storage_id', 'proj_storage_id') AND a.atttypid = 'int8'::regtype)
          OR (a.attname = 'relation_oid' AND a.atttypid = 'oid'::regtype)
          OR (a.attname IN ('regclass', 'rel') AND a.atttypid = 'regclass'::regtype))
      ORDER BY 1, 2
  LOOP
    IF r.atttypid = 'int8'::regtype THEN
      EXECUTE format('SELECT count(*) FROM pgcolumnar.%I WHERE %I = ANY($1)', r.relname, r.attname) INTO n USING ids;
    ELSE
      EXECUTE format('SELECT count(*) FROM pgcolumnar.%I WHERE %I::oid = $1', r.relname, r.attname) INTO n USING rel;
    END IF;
    IF n > 0 THEN acc := acc || r.relname || '.' || r.attname || '=' || n || ' '; END IF;
  END LOOP;
  RETURN coalesce(nullif(rtrim(acc), ''), 'none');
END $f$"""


def _rich(name):
    """-> the statements that build a columnar temp table with real metadata."""
    return [f"CREATE TEMP TABLE {name} (id int, v text) USING pgcolumnar",
            f"SELECT pgcolumnar.set_options('{name}', stripe_row_limit => 1000, chunk_group_row_limit => 1000)",
            f"INSERT INTO {name} SELECT g, md5(g::text) FROM generate_series(1, 6000) g",
            f"CREATE INDEX ON {name} (id)",
            f"DELETE FROM {name} WHERE id % 7 = 0"]


def _one(dsn, sql):
    """-> the first column of the first row as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as c:
            row = c.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return query_error(f"no value from {sql}") if row is None or row[0] is None else str(row[0])


def _try(dsn, sql):
    """-> "ok", or "failed: " and the statement's first error line."""
    try:
        with psycopg.connect(dsn, autocommit=True, connect_timeout=10) as c:
            c.execute(sql)
    except psycopg.Error as exc:
        return f"failed: {str(exc).splitlines()[0]}"
    return "ok"


def _hold(dsn, sqls):
    """-> an open connection that ran sqls, holding its temp tables."""
    c = psycopg.connect(dsn, autocommit=True)
    for sql in sqls:
        c.execute(sql)
    return c


def _relid(dsn, name):
    return _one(dsn, f"SELECT oid FROM pg_class WHERE relname = '{name}' AND relpersistence = 't'")


def _nsp(dsn, name):
    return _one(dsn, f"SELECT relnamespace::regnamespace FROM pg_class WHERE relname = '{name}' AND relpersistence = 't'")


def _ids(dsn, oid):
    return _one(dsn, "SELECT coalesce(array_agg(storage_id ORDER BY storage_id), '{}')::text "
                     f"FROM pgcolumnar.storage WHERE relation_oid = {oid}")


def _left(dsn, ids, oid):
    return _one(dsn, f"SELECT tto_meta_left('{ids}', {oid})")


def _gone(dsn, oid):
    return _one(dsn, f"SELECT CASE WHEN count(*) = 0 THEN 'gone' ELSE 'still there' END FROM pg_class WHERE oid = {oid}")


def _num(v):
    return v if isinstance(v, str) and v.isdigit() else "0"


def _scenario(pgc_cluster, r):
    from pgc_cluster import Cluster, pick_port, _asroot

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-temp-orphan-"))
    work.chmod(0o777)
    c = None
    held = []
    try:
        try:
            port = pick_port(46)
        except RuntimeError as exc:
            r["skip"] = f"no free port for the private cluster ({exc})"
            return
        (work / "d").mkdir()
        c = Cluster(pgc_cluster.pg_config, "temporphan", work / "d", port)
        c.initdb()
        with open(work / "d" / "postgresql.conf", "a") as fh:
            fh.write("\nmax_connections=30\nautovacuum=off\nautovacuum_naptime=1\n")

        def crash():
            # the holders are closed only after the crash: a clean exit drops their temp tables
            _asroot(["pg_ctl", "-D", str(c.datadir), "-m", "immediate", "-w", "stop"], c.bindir, c.datadir)
            for h in held:
                h.close()
            held.clear()
            c._started = False
            c.start()

        def restart():
            _asroot(["pg_ctl", "-D", str(c.datadir), "-m", "fast", "-w", "stop"], c.bindir, c.datadir)
            c._started = False
            c.start()

        c.start()
        dsn = c.dsn()
        with psycopg.connect(dsn, autocommit=True) as a:
            a.execute("CREATE EXTENSION pgcolumnar")
            a.execute(META_LEFT)
        # phases 4 and 5 each run in a database of their own, copied from this one: an
        # orphan is confined to its database, so the earlier phases' cannot decide them
        with psycopg.connect(c.dsn("template1"), autocommit=True) as a:
            a.execute("CREATE DATABASE tto_av TEMPLATE postgres")
            a.execute("CREATE DATABASE tto_live TEMPLATE postgres")

        # 1. two sessions hold columnar temp tables, and the server crashes
        held.append(_hold(dsn, _rich("a1") + ["CREATE TEMP TABLE a2 (id int) USING pgcolumnar",
                                              "CREATE TEMP TABLE h1 (id int)"]))
        held.append(_hold(dsn, _rich("b1") + ["CREATE TEMP TABLE h2 (id int)"]))
        a1, a2, b1 = _relid(dsn, "a1"), _relid(dsn, "a2"), _relid(dsn, "b1")
        n1, n2 = _nsp(dsn, "a1"), _nsp(dsn, "b1")
        a1_ids, b1_ids = _ids(dsn, a1), _ids(dsn, b1)
        a1_idx = _one(dsn, f"SELECT indexrelid FROM pg_index WHERE indrelid = {_num(a1)}")
        r["two nsp"] = "yes" if n1 and n2 and n1 != n2 and "ERROR" not in n1 + n2 else f"no ({n1}, {n2})"
        r["a1 rich"] = _one(dsn, f"SELECT (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ANY('{a1_ids}'))"
                                 f" || '|' || (SELECT count(*) > 0 FROM pgcolumnar.delete_vector WHERE storage_id = ANY('{a1_ids}'))"
                                 f" || '|' || (SELECT count(*) FROM pgcolumnar.options WHERE regclass::oid = {_num(a1)})")
        r["a1 index"] = "yes" if _num(a1_idx) != "0" else "no"
        crash()
        r["left behind"] = _one(dsn, f"SELECT count(*) FROM pg_class WHERE oid IN ({_num(a1)}, {_num(a2)}, {_num(b1)})")

        # 2. a superuser drops the orphans by hand
        r["drop heap"] = _try(dsn, f"DROP TABLE {n1}.h1")
        r["drop a1"] = _try(dsn, f"DROP TABLE {n1}.a1")
        r["a1 gone"] = f"{_gone(dsn, _num(a1))}|{_gone(dsn, _num(a1_idx))}"
        r["a1 left"] = _left(dsn, a1_ids, _num(a1))
        r["drop schema"] = _try(dsn, f"DROP SCHEMA {n2} CASCADE")
        r["b1 left"] = _left(dsn, b1_ids, _num(b1))

        # 3. hold open probe sessions until one is given a2's namespace, then close
        # them all (#2533). On PG 15 and 16 a new session takes the lowest free
        # backend id, so holding each session open occupies lower free ids until one
        # reaches n1; on PG 17+ a freed slot goes to the back of the max_connections
        # (30) free list, so two rounds of up to 25 held sessions visit every regular
        # backend slot while keeping 5 slots spare.
        errs, got, last = 0, "no", []
        for _ in range(2):
            reuse_held = []
            try:
                for _ in range(25):
                    s = None
                    try:
                        s = psycopg.connect(dsn, autocommit=True, connect_timeout=10)
                        s.execute("CREATE TEMP TABLE z (i int)")
                        out = "schema " + s.execute(
                            "SELECT pg_my_temp_schema()::regnamespace::text"
                        ).fetchone()[0]
                    except psycopg.Error as exc:
                        out = f"failed: {str(exc).splitlines()[0]}"
                        errs += 1
                        if s is not None:
                            s.close()
                            s = None
                    else:
                        reuse_held.append(s)
                    last = (last + [out])[-3:]
                    if out == f"schema {n1}":
                        got = "yes"
                        break
                    if errs >= 3:
                        break
            finally:
                for s in reuse_held:
                    s.close()
            if got == "yes" or errs >= 3:
                break
        r["reuse errors"] = str(errs)
        r["reuse got"] = got if got == "yes" else f"no: {n1} not reached; last: {' '.join(last)}"
        r["a2 gone"] = f"{_gone(dsn, _num(a2))}|{_left(dsn, '{}', _num(a2))}"

        # 4. autovacuum drops the orphan, and goes on to the rest of the database
        _try(dsn, "ALTER SYSTEM SET autovacuum = on")
        restart()
        dsn = c.dsn("tto_av")
        _try(dsn, "CREATE TABLE bloat (id int) WITH (autovacuum_vacuum_threshold = 0, autovacuum_vacuum_scale_factor = 0)")
        # c1 has a projection too, so its rows hang off two storage ids, and the drop must
        # delete both: the lookup returns them in no fixed order (#2497 review)
        rc = _rich("c1")
        rc = rc[:2] + ["SELECT pgcolumnar.add_projection('c1', 'c1_by_v', ARRAY['v', 'id'], ARRAY['v'])"] + rc[2:]
        held.append(_hold(dsn, rc + ["CREATE TEMP TABLE hc (id int)"]))
        c1, hc = _num(_relid(dsn, "c1")), _num(_relid(dsn, "hc"))
        c1_ids = _ids(dsn, c1)
        r["c1 rich"] = _one(dsn, f"SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ANY('{c1_ids}')"
                                 " AND storage_id NOT IN (SELECT proj_storage_id FROM pgcolumnar.projection WHERE proj_storage_id <> storage_id)")
        r["c1 proj"] = _one(dsn, f"SELECT (SELECT count(*) FROM pgcolumnar.storage WHERE relation_oid = {c1}) || '|' ||"
                                 " (SELECT count(*) > 1 FROM pgcolumnar.row_group WHERE storage_id IN"
                                 " (SELECT proj_storage_id FROM pgcolumnar.projection"
                                 f" WHERE storage_id = ANY('{c1_ids}') AND proj_storage_id <> storage_id))")
        crash()
        _try(dsn, "INSERT INTO bloat SELECT generate_series(1, 10000)")
        _try(dsn, "DELETE FROM bloat")
        for _ in range(120):
            if (_gone(dsn, c1) + _gone(dsn, hc) == "gonegone" and
                    _one(dsn, "SELECT coalesce(autovacuum_count, 0) > 0 FROM pg_stat_user_tables "
                              "WHERE relname = 'bloat'") == "True"):
                break
            time.sleep(0.5)
        r["av heap"] = _gone(dsn, hc)
        r["av c1"] = _gone(dsn, c1)
        r["c1 left"] = _left(dsn, c1_ids, c1)
        r["bloat"] = _one(dsn, "SELECT (coalesce(autovacuum_count, 0) > 0) || '|' || n_dead_tup "
                               "FROM pg_stat_user_tables WHERE relname = 'bloat'")

        # 5. a superuser drops a live session's columnar temp table
        dsn = c.dsn("tto_live")
        live = _hold(dsn, _rich("d1") + ["CREATE TEMP TABLE hd (id int)"])
        held.append(live)
        d1 = _num(_relid(dsn, "d1"))
        n4 = _nsp(dsn, "d1")
        d1_ids = _ids(dsn, d1)
        r["d1 rich"] = _one(dsn, f"SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = ANY('{d1_ids}')")
        r["live heap"] = _try(dsn, f"DROP TABLE {n4}.hd")
        r["live d1"] = _try(dsn, f"DROP TABLE {n4}.d1")
        r["d1 left"] = _left(dsn, d1_ids, d1)
        for h in held:
            h.close()
        held.clear()

        # 6. the server log
        log = (work / "d" / "server.log").read_text(errors="replace")
        r["log access"] = str(log.count("cannot access temporary tables of other sessions"))
        r["log signals"] = str(sum(1 for line in log.splitlines()
                                   if "TRAP:" in line or "terminated by signal" in line))
    finally:
        for h in held:
            h.close()
        if c is not None:
            c.stop()
        shutil.rmtree(work, ignore_errors=True)


@pytest.fixture(scope="module")
def tto(pgc_cluster):
    r = {}
    _scenario(pgc_cluster, r)
    return r


def _runnable(tto, expect):
    if "skip" in tto:
        expect.cannot_run("UNAVAILABLE_ENDPOINT", tto["skip"], name="another backend's columnar temp table")
        return False
    return True


def test_the_crash_leaves_orphans_with_real_metadata(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["two nsp"], "yes",
                    "premise: the two sessions hold their temp tables in two temp namespaces")
        expect.text(tto["a1 rich"], "6|true|1", "premise: a1 has six row groups, deleted rows and an options row")
        expect.text(tto["a1 index"], "yes", "premise: a1 has an index")
        expect.text(tto["left behind"], "3", "premise: the crash left the columnar temp tables behind")


def test_drop_table_of_an_orphaned_heap_temp_table(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["drop heap"], "ok", "control: DROP TABLE of an orphaned heap temp table succeeds")


def test_drop_table_of_an_orphaned_columnar_temp_table(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["drop a1"], "ok", "DROP TABLE of an orphaned columnar temp table succeeds")
        expect.text(tto["a1 gone"], "gone|gone", "the dropped orphan is gone, with its index")


def test_the_dropped_orphan_leaves_no_catalog_row(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["a1 left"], "none", "the dropped orphan leaves no pgcolumnar catalog row")


def test_drop_schema_of_an_orphaned_temp_namespace(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["drop schema"], "ok",
                    "DROP SCHEMA of an orphaned temp namespace with a columnar table succeeds")


def test_the_orphan_dropped_with_its_schema_leaves_no_catalog_row(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["b1 left"], "none", "the orphan dropped with its schema leaves no pgcolumnar catalog row")


def test_a_later_backend_given_the_orphans_namespace(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["reuse errors"], "0", "every new session creates its temp table")
        expect.text(tto["reuse got"], "yes", "one of them was given the orphan's namespace")
        expect.text(tto["a2 gone"], "gone|none", "the orphan in that namespace is gone, and left no catalog row")


def test_autovacuum_drops_the_orphans(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["c1 rich"], "6", "premise: c1 has six row groups")
        expect.text(tto["c1 proj"], "2|true",
                    "premise: c1 has a projection with row groups, so pgcolumnar.storage holds two rows for it")
        expect.text(tto["av heap"], "gone", "control: autovacuum drops an orphaned heap temp table")
        expect.text(tto["av c1"], "gone", "autovacuum drops an orphaned columnar temp table")


def test_the_orphan_autovacuum_dropped_leaves_no_catalog_row(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["c1 left"], "none", "the orphan autovacuum dropped leaves no pgcolumnar catalog row")


def test_autovacuum_goes_on_to_the_other_tables(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["bloat"], "true|0", "autovacuum goes on to vacuum the database's other tables")


def test_a_superuser_drops_a_live_sessions_temp_tables(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["d1 rich"], "6", "premise: d1 has six row groups")
        expect.text(tto["live heap"], "ok", "control: a superuser drops a live session's heap temp table")
        expect.text(tto["live d1"], "ok", "a superuser drops a live session's columnar temp table")


def test_the_live_sessions_dropped_table_leaves_no_catalog_row(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["d1 left"], "none",
                    "the live session's dropped table leaves no pgcolumnar catalog row")


def test_the_server_log(tto, expect):
    if _runnable(tto, expect):
        expect.text(tto["log access"], "0",
                    "the log has no 'cannot access temporary tables of other sessions'")
        expect.text(tto["log signals"], "0",
                    "the log has no failed assertion and no backend killed by a signal")
