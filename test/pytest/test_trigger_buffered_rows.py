"""A row trigger deletes or updates a row its own statement inserted, as heap does
(#2356). The pytest twin of `test/trigger_buffered_rows.sh`, every check by the
shell's name.

Row triggers fire in ExecutorFinish, and the inserting statement flushes its write
buffer in ExecutorEnd, after them, so the trigger's statement runs while NEW is
still buffered. An Index Scan fetched the row from the buffer, and the delete then
looked for the row group covering it, which a buffered row does not have yet:
XX000 "columnar: cannot delete row N: no row group covers it". A seq, bitmap or
custom scan flushes the buffer when it begins, so they never hit this. Delete and
update now flush first when their row is still buffered.

Each shape runs on a columnar table and on heap, and heap is the answer: the
statement's outcome, then rows, sum of ids, sum of values, and how many inserted
rows (id < 1000) an Index Scan still finds. A shape counts only when heap's
statement succeeded, so two failures on two untouched tables cannot agree.

ON A PRIVATE DATABASE, built by a module fixture in the shell's order.
"""
import psycopg
import pytest

DB = "pgc_trigger_buffered_rows"

SCANS = {
    "index": dict(enable_seqscan="off", enable_bitmapscan="off", enable_indexscan="on",
                  **{"pgcolumnar.enable_custom_scan": "off"}),
    "bitmap": dict(enable_seqscan="off", enable_bitmapscan="on", enable_indexscan="off",
                   **{"pgcolumnar.enable_custom_scan": "off"}),
    "seq": dict(enable_seqscan="on", enable_bitmapscan="off", enable_indexscan="off",
                **{"pgcolumnar.enable_custom_scan": "off"}),
    "custom": dict(enable_seqscan="on", enable_bitmapscan="off", enable_indexscan="off",
                   **{"pgcolumnar.enable_custom_scan": "on"}),
    "default": {},
}

DEL = "EXECUTE format('DELETE FROM %I WHERE id = $1', TG_TABLE_NAME) USING NEW.id;"
UPD = "EXECUTE format('UPDATE %I SET v = v + 1000 WHERE id = $1', TG_TABLE_NAME) USING NEW.id;"
DEL_PREV = "EXECUTE format('DELETE FROM %I WHERE id = $1', TG_TABLE_NAME) USING NEW.id - 1;"


class _Db:
    def __init__(self, dsn):
        self.dsn = dsn

    def _conn(self, scan):
        conn = psycopg.connect(self.dsn, autocommit=True)
        for k, v in SCANS[scan].items():
            conn.execute(f"SET {k} = {v}")
        return conn

    def statement(self, sql, scan="default"):
        """-> "ok", or the SQLSTATE and first line of the error the statement raised."""
        try:
            with self._conn(scan) as conn:
                conn.execute(sql)
        except psycopg.Error as exc:
            return f"{exc.sqlstate}: {str(exc).splitlines()[0]}"
        return "ok"

    def value(self, sql, scan="default"):
        with self._conn(scan) as conn:
            return conn.execute(sql).fetchone()[0]

    def holds(self, table):
        with self._conn("default") as conn:
            rows, ids, vs = conn.execute(f"SELECT count(*), coalesce(sum(id), 0), coalesce(sum(v), 0) "
                                         f"FROM {table}").fetchone()
        idx = self.value(f"SELECT count(*) FROM {table} WHERE id < 1000", "index")
        return f"{rows}/{ids}/{vs}/{idx}"

    def fresh(self, table, am, timing, body):
        ret = "NEW" if timing.startswith("BEFORE") else "NULL"
        with self._conn("default") as conn:
            conn.execute(f"DROP TABLE IF EXISTS {table}")
            conn.execute(f"CREATE TABLE {table} (id int PRIMARY KEY, v int) USING {am}")
            conn.execute(f"INSERT INTO {table} SELECT g, g FROM generate_series(1000, 1100) g")
            conn.execute(f"CREATE OR REPLACE FUNCTION {table}_f() RETURNS trigger LANGUAGE plpgsql "
                         f"AS $f$ BEGIN {body} RETURN {ret}; END $f$")
            conn.execute(f"CREATE TRIGGER {table}_t {timing} ON {table} FOR EACH ROW "
                         f"EXECUTE FUNCTION {table}_f()")

    def shape(self, scan, timing, body, stmt):
        """-> "same", or both outcomes. %t stands for the table in `stmt`."""
        out = {}
        for table, am in (("tb_c", "pgcolumnar"), ("tb_h", "heap")):
            self.fresh(table, am, timing, body)
            out[am] = (self.statement(stmt.replace("%t", table), scan), self.holds(table))
        if out["heap"][0] != "ok":
            return f"no reading: heap failed: {out['heap']}"
        return "same" if out["pgcolumnar"] == out["heap"] else f"columnar {out['pgcolumnar']} heap {out['heap']}"

    def plan(self, scan, stmt):
        with self._conn(scan) as conn:
            lines = [r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF) {stmt}").fetchall()]
        # the first scan node from the top, as a "Bitmap Index Scan" line sits below
        # its "Bitmap Heap Scan" and must not read as an Index Scan
        for line in lines:
            for node in ("Bitmap Heap Scan", "Custom Scan (PgColumnarScan)", "Seq Scan", "Index Scan"):
                if node in line:
                    return node
        return " | ".join(lines)

    def groups(self, table):
        return self.value("SELECT count(*) FROM pgcolumnar.row_group "
                          f"WHERE storage_id = pgcolumnar.get_storage_id('{table}')")


def _log_size(cluster):
    return (cluster.datadir / "server.log").stat().st_size


@pytest.fixture(scope="module")
def tb(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    log_from = _log_size(pgc_cluster)
    try:
        d = _Db(pgc_cluster.dsn(dbname=DB))
        d.statement("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        probe = "DELETE FROM tb_c WHERE id = 1"
        d.fresh("tb_c", "pgcolumnar", "AFTER INSERT", "NULL;")
        for scan in ("index", "bitmap", "seq", "custom"):
            r[f"plan {scan}"] = d.plan(scan, probe)

        d.fresh("tb_h", "heap", "AFTER INSERT", DEL)
        d.statement("INSERT INTO tb_h VALUES (1, 1)")
        r["heap premise"] = d.holds("tb_h")

        r["del"] = d.shape("index", "AFTER INSERT", DEL, "INSERT INTO %t VALUES (1, 1)")
        r["upd"] = d.shape("index", "AFTER INSERT", UPD, "INSERT INTO %t VALUES (1, 1)")
        r["del multi"] = d.shape("index", "AFTER INSERT", DEL, "INSERT INTO %t VALUES (1, 1), (2, 2), (3, 3)")
        r["upd multi"] = d.shape("index", "AFTER INSERT", UPD, "INSERT INTO %t VALUES (1, 1), (2, 2), (3, 3)")
        r["del select"] = d.shape("index", "AFTER INSERT", DEL,
                                  "INSERT INTO %t SELECT g, g FROM generate_series(1, 50) g")
        r["del copy"] = d.shape("index", "AFTER INSERT", DEL,
                                "COPY %t FROM PROGRAM 'printf \"1,7\\n2,7\\n3,7\\n4,7\\n5,7\\n\"' WITH (FORMAT csv)")
        r["before prev"] = d.shape("index", "BEFORE INSERT", DEL_PREV,
                                   "INSERT INTO %t VALUES (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)")
        r["two inserts"] = d.shape("index", "AFTER INSERT", DEL,
                                   "BEGIN; INSERT INTO %t VALUES (1, 1); INSERT INTO %t VALUES (2, 2); COMMIT;")
        r["after update"] = d.shape("index", "AFTER UPDATE", f"IF pg_trigger_depth() = 1 THEN {UPD} END IF;",
                                    "UPDATE %t SET v = -1 WHERE id = 1005")

        r["block"] = d.shape("index", "AFTER INSERT", f"BEGIN {DEL} EXCEPTION WHEN raise_exception THEN NULL; END;",
                             "INSERT INTO %t VALUES (1, 1), (2, 2)")
        r["block raises"] = d.shape("index", "AFTER INSERT",
                                    f"BEGIN {DEL} RAISE EXCEPTION 'undo'; EXCEPTION WHEN raise_exception THEN NULL; END;",
                                    "INSERT INTO %t VALUES (1, 1), (2, 2)")
        r["before block"] = d.shape("index", "BEFORE INSERT",
                                    f"BEGIN {DEL_PREV} EXCEPTION WHEN raise_exception THEN NULL; END;",
                                    "INSERT INTO %t SELECT g, g FROM generate_series(1, 6) g")
        r["before block raises"] = d.shape(
            "index", "BEFORE INSERT",
            f"BEGIN {DEL_PREV} RAISE EXCEPTION 'undo'; EXCEPTION WHEN raise_exception THEN NULL; END;",
            "INSERT INTO %t SELECT g, g FROM generate_series(1, 6) g")

        r["bitmap"] = d.shape("bitmap", "AFTER INSERT", DEL, "INSERT INTO %t VALUES (1, 1), (2, 2)")
        r["seq"] = d.shape("seq", "AFTER INSERT", DEL, "INSERT INTO %t VALUES (1, 1), (2, 2)")
        r["custom"] = d.shape("custom", "AFTER INSERT", UPD, "INSERT INTO %t VALUES (1, 1), (2, 2)")

        r["cte"] = d.shape("index", "AFTER INSERT", "NULL;",
                           "WITH i AS (INSERT INTO %t VALUES (1, 1), (2, 2) RETURNING id) "
                           "DELETE FROM %t USING i WHERE %t.id = i.id")
        r["txn"] = d.shape("index", "AFTER INSERT", "NULL;",
                           "BEGIN; INSERT INTO %t VALUES (1, 1), (2, 2); DELETE FROM %t WHERE id = 1; COMMIT;")

        d.statement("DROP TABLE IF EXISTS tb_u")
        d.statement("CREATE TABLE tb_u (id int PRIMARY KEY, v int) USING pgcolumnar")
        d.statement("INSERT INTO tb_u SELECT g, g FROM generate_series(1, 2000) g")
        before = d.groups("tb_u")
        d.statement("UPDATE tb_u SET v = v + 1 WHERE id BETWEEN 1 AND 2000", "index")
        r["update groups"] = d.groups("tb_u") - before

        d.statement("DROP TABLE IF EXISTS tb_n")
        d.statement("CREATE TABLE tb_n (id int PRIMARY KEY, v int) USING pgcolumnar")
        d.statement("INSERT INTO tb_n SELECT g, g FROM generate_series(1, 150000) g")
        d.statement("ANALYZE tb_n")
        d.statement("CREATE OR REPLACE FUNCTION tb_n_f() RETURNS trigger LANGUAGE plpgsql AS "
                    "$f$ BEGIN DELETE FROM tb_n WHERE id = NEW.id; RETURN NULL; END $f$")
        d.statement("CREATE TRIGGER tb_n_t AFTER INSERT ON tb_n FOR EACH ROW EXECUTE FUNCTION tb_n_f()")
        r["plan default"] = d.plan("default", "DELETE FROM tb_n WHERE id = 1")
        outcome = d.statement("INSERT INTO tb_n VALUES (200001, 1)")
        r["default"] = f"{outcome} {d.value('SELECT count(*) FROM tb_n WHERE id = 200001')}"

        with open(pgc_cluster.datadir / "server.log", "rb") as f:
            f.seek(log_from)
            r["crashes"] = f.read().decode(errors="replace").count("terminated by signal")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_premise_index_settings(tb, expect):
    expect.text(tb["plan index"], "Index Scan", "premise: the index settings plan an Index Scan")


def test_premise_bitmap_settings(tb, expect):
    expect.text(tb["plan bitmap"], "Bitmap Heap Scan", "premise: the bitmap settings plan a Bitmap Heap Scan")


def test_premise_seq_settings(tb, expect):
    expect.text(tb["plan seq"], "Seq Scan", "premise: the seq settings plan a Seq Scan")


def test_premise_custom_settings(tb, expect):
    expect.text(tb["plan custom"], "Custom Scan (PgColumnarScan)",
                "premise: the custom settings plan the custom scan")


def test_premise_heap_deletes_new(tb, expect):
    expect.text(tb["heap premise"], "101/106050/106050/0",
                "premise: on heap the trigger deletes the row it was fired for")


def test_delete_new_index(tb, expect):
    expect.text(tb["del"], "same", "after insert, delete NEW through an Index Scan")


def test_update_new_index(tb, expect):
    expect.text(tb["upd"], "same", "after insert, update NEW through an Index Scan")


def test_delete_new_multi(tb, expect):
    expect.text(tb["del multi"], "same", "after insert, delete NEW of a multi-row VALUES through an Index Scan")


def test_update_new_multi(tb, expect):
    expect.text(tb["upd multi"], "same", "after insert, update NEW of a multi-row VALUES through an Index Scan")


def test_delete_new_insert_select(tb, expect):
    expect.text(tb["del select"], "same", "after insert, delete NEW of an INSERT SELECT through an Index Scan")


def test_delete_new_copy(tb, expect):
    expect.text(tb["del copy"], "same", "after insert, delete NEW of a COPY through an Index Scan")


def test_before_delete_previous(tb, expect):
    expect.text(tb["before prev"], "same",
                "before insert, delete the previous row of the same INSERT through an Index Scan")


def test_two_inserts_one_transaction(tb, expect):
    expect.text(tb["two inserts"], "same", "after insert, delete NEW in each of two INSERTs of one transaction")


def test_after_update_updates_new(tb, expect):
    expect.text(tb["after update"], "same", "after update, update NEW once through an Index Scan")


def test_block_deletes_new(tb, expect):
    expect.text(tb["block"], "same", "after insert, delete NEW inside an EXCEPTION block")


def test_block_raises_keeps_row(tb, expect):
    expect.text(tb["block raises"], "same", "a block that deletes NEW and then raises keeps the row")


def test_before_block_then_more_rows(tb, expect):
    expect.text(tb["before block"], "same",
                "before insert, a block that deletes the previous row, then more rows of the INSERT")


def test_before_block_raises_then_more_rows(tb, expect):
    expect.text(tb["before block raises"], "same",
                "before insert, a block that deletes the previous row and raises, then more rows")


def test_bitmap_scan(tb, expect):
    expect.text(tb["bitmap"], "same", "after insert, delete NEW through a Bitmap Heap Scan")


def test_seq_scan(tb, expect):
    expect.text(tb["seq"], "same", "after insert, delete NEW through a Seq Scan")


def test_custom_scan(tb, expect):
    expect.text(tb["custom"], "same", "after insert, update NEW through the custom scan")


def test_writable_cte(tb, expect):
    expect.text(tb["cte"], "same", "a writable CTE's DELETE does not see the CTE's inserted rows")


def test_insert_then_delete_one_transaction(tb, expect):
    expect.text(tb["txn"], "same", "an INSERT then a DELETE in one transaction")


def test_update_adds_one_row_group(tb, expect):
    expect.num(tb["update groups"], 1, "an UPDATE of 2000 rows through an Index Scan adds one row group")


def test_premise_default_plan(tb, expect):
    expect.text(tb["plan default"], "Index Scan",
                "premise: the default plan of the trigger's DELETE is an Index Scan")


def test_default_plan_deletes_new(tb, expect):
    expect.text(tb["default"], "ok 0", "at the default plan, an after-insert trigger deletes NEW")


def test_no_backend_crashed_over_the_trigger_shapes(tb, expect):
    expect.num(tb["crashes"], 0, "no backend crashed")
