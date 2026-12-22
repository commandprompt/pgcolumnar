"""An index fetch decodes the columns its scan reads, not every column before the
last of them (#2057). The pytest twin of `test/index_fetch_needed_columns.sh`, every
check by the shell's name.

The deferred index-fetch slot (#157) decodes when the executor asks, and the executor
asks through slot_getsomeattrs for a PREFIX: the highest attribute it needs. A query
reading column 41 of 41 therefore decoded all 41. The fix gives an indexed columnar
table's scans an exact target list (tableoid recorded as needed by the relation
itself), and at executor start records in each projecting index scan's slot the
columns of its target list, filter, original index conditions and original ORDER BY
operators. A fetch decodes only those; a whole-row reference leaves the scan alone.

What is risked is wrong data: a column left out reads as null and nothing raises. So
most checks read every column, of every type and position, back through each way an
index scan is reached, and compare with a heap copy by md5. The deterministic measure
of the speed-up is the DEBUG2 line each deferred decode logs, "decodes N of M
columns", collected here from the connection's notices.

Not here: a bitmap heap scan, which since #2108 fetches through the same deferred slot
and is narrowed the same way (test_bitmap_scan.py covers it). Not reachable on a
columnar table: an EvalPlanQual recheck. Row locks work since #2095, but a concurrent
writer of the same row gets 40001 rather than a recheck.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order. Each query
runs on a connection of its own with the plan settings in its startup options.
"""
import re
import threading
import time
from collections import Counter

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_index_fetch_needed_columns"
IDX = ("-c max_parallel_workers_per_gather=0 -c enable_seqscan=off -c enable_bitmapscan=off "
       "-c enable_hashjoin=off -c enable_mergejoin=off -c pgcolumnar.enable_custom_scan=off")
MJ = ("-c max_parallel_workers_per_gather=0 -c enable_seqscan=off -c enable_bitmapscan=off "
      "-c enable_hashjoin=off -c enable_nestloop=off -c pgcolumnar.enable_custom_scan=off")
PAR = ("-c max_parallel_workers_per_gather=2 -c parallel_setup_cost=0 -c parallel_tuple_cost=0 "
       "-c min_parallel_index_scan_size=0 -c min_parallel_table_scan_size=0 -c enable_seqscan=off "
       "-c enable_bitmapscan=off -c pgcolumnar.enable_custom_scan=off")
NOIDX_HASH = ("-c max_parallel_workers_per_gather=0 -c pgcolumnar.enable_custom_scan=off "
              "-c enable_nestloop=off -c enable_mergejoin=off")
OFF = " -c pgcolumnar.enable_column_projection=off"

TYPED = ("b bool, i2 int2, i4 int4, i8 int8, f4 float4, f8 float8, nm numeric(12,3), t text, "
         "vc varchar(20), ch char(5), d date, ts timestamp, tz timestamptz, iv interval, u uuid, "
         "by bytea, j jsonb, ar int[], ip inet, tm time, pt point")
TYPED_VALS = ("CASE WHEN g % 11 = 0 THEN NULL ELSE g % 2 = 0 END, (g % 30000)::int2, g * 7, "
              "g::int8 * 1000003, (g / 7.0)::float4, g / 3.0, (g * 1.5)::numeric(12,3), "
              "CASE WHEN g % 13 = 0 THEN NULL ELSE 't' || g END, ('v' || g)::varchar(20), "
              "lpad((g % 999)::text, 5, '0')::char(5), date '2020-01-01' + g, "
              "timestamp '2020-01-01' + g * interval '37 minutes', "
              "timestamptz '2020-01-01 00:00+00' + g * interval '61 seconds', "
              "make_interval(days => g % 40, secs => g % 60), md5(g::text)::uuid, "
              "decode(md5(g::text), 'hex'), jsonb_build_object('g', g, 'h', 'x' || g), "
              "ARRAY[g, g + 1, NULL], ('10.0.' || (g % 256) || '.' || (g % 200))::inet, "
              "time '00:00' + g * interval '1 second', point(g, -g)")
PADS = "".join(f", p{i} text" for i in range(1, 17))
PAD_VALS = "".join(f", 'p{i}-' || repeat('x', 20) || g" for i in range(1, 17))
LAST_VAL = "CASE WHEN g % 17 = 0 THEN NULL ELSE 'last' || g END"
MD5 = re.compile(r"^[0-9a-f]{32}$")


def _value(dsn, sql, options=""):
    """The first column of the last row, as text; a failure is a distinct query_error."""
    try:
        with psycopg.connect(dsn, autocommit=True, options=options) as conn:
            cur = conn.execute(sql)
            row = None
            while True:
                if cur.description is not None:
                    row = cur.fetchone()
                if not cur.nextset():
                    break
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, sqls, options=""):
    """Each statement on one connection; a failure is printed and the rest still run,
    as the shell's psql_run calls do. A connection that cannot be made (a crashed
    server in recovery) skips the batch rather than erroring the module, so the
    checks after it record what they find."""
    try:
        conn = psycopg.connect(dsn, autocommit=True, options=options)
    except psycopg.Error as exc:
        print(f"-- batch skipped, no connection: {str(exc).splitlines()[0] if str(exc) else exc}")
        return
    with conn:
        for sql in sqls:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                print(f"-- step failed: {str(exc).splitlines()[0] if str(exc) else exc}")


def _plan(dsn, sql, options):
    try:
        with psycopg.connect(dsn, autocommit=True, options=options) as conn:
            return [r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF, VERBOSE) {sql}").fetchall()]
    except psycopg.Error as exc:
        return [query_error(str(exc).splitlines()[0])]


def _found(plan_lines, pattern):
    """Every match of pattern in the plan, in order, joined as the shell joins grep -o's lines."""
    return "".join(m + "|" for line in plan_lines for m in re.findall(pattern, line))


def _output_of(plan_lines, node):
    """The Output: of the first plan node whose line contains `node`."""
    seen = False
    for line in plan_lines:
        if seen and "Output:" in line:
            return line.split("Output: ", 1)[1].strip()
        if node in line:
            seen = True
    return ""


def _ncols(output):
    return str(len([c for c in output.split(",") if c.strip()]))


def _decodes(dsn, sql, options):
    """The deferred decodes the statement logged, as "COUNTx N of M, ..." ordered by N then M."""
    seen = Counter()

    def keep(diag):
        m = re.search(r"deferred fetch decodes (\d+) of (\d+) columns", diag.message_primary or "")
        if m:
            seen[(int(m.group(1)), int(m.group(2)))] += 1
    try:
        with psycopg.connect(dsn, autocommit=True, options=options + " -c client_min_messages=debug2") as conn:
            conn.add_notice_handler(keep)
            for stmt in ([sql] if isinstance(sql, str) else sql):
                conn.execute(stmt)
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    if not seen:
        return "no decode lines"
    return ", ".join(f"{seen[k]}x {k[0]} of {k[1]}" for k in sorted(seen))


def _both(dsn, template, options=IDX):
    a = _value(dsn, template.replace("TBL", "nf"), options)
    b = _value(dsn, template.replace("TBL", "nfh"), options)
    return "same" if MD5.match(a) and a == b else f"nf=[{a}] nfh=[{b}]"


AGREE = re.compile(r"^([0-9]+\|)?[0-9a-f]{32}$|^[0-9]+:z[0-9]+(,[0-9]+:z[0-9]+)+$")


def _agree(a, b):
    """"same" when the two equal and look like a measurement, so two failed or empty queries cannot agree."""
    return "same" if a and a == b and AGREE.match(a) else f"a=[{a}] b=[{b}]"


def _sqlstate(dsn, sql, options=IDX):
    try:
        with psycopg.connect(dsn, autocommit=True, options=options, connect_timeout=5) as conn:
            conn.execute(sql)
    except psycopg.OperationalError as exc:
        if exc.sqlstate is None:
            return "connfail"
        return exc.sqlstate
    except psycopg.Error as exc:
        return exc.sqlstate or "no sqlstate"
    return "ok"


def _crashes(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _fixture_sql(table, am):
    return [f"DROP TABLE IF EXISTS {table}",
            f"CREATE TABLE {table} (id int, {TYPED}{PADS}, gone text, last text) USING {am}",
            f"INSERT INTO {table} SELECT g, {TYPED_VALS}{PAD_VALS}, 'gone' || g, {LAST_VAL} "
            f"FROM generate_series(1, 4000) g",
            f"ALTER TABLE {table} DROP COLUMN gone",
            f"ALTER TABLE {table} ADD COLUMN added int DEFAULT 42",
            f"INSERT INTO {table} SELECT g, {TYPED_VALS}{PAD_VALS}, {LAST_VAL}, g FROM generate_series(4001, 5000) g",
            f"CREATE INDEX {table}_id ON {table} (id)"]


def _concurrent_update(dsn):
    """-> (held, loser SQLSTATE): the holder updates row 60 and commits once another
    backend waits on a lock (or after 15 s); the loser has a 20 s lock_timeout."""
    result = {}
    try:
        holder = psycopg.connect(dsn, options=IDX)
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else "holder could not connect"), "not run"
    try:
        holder.execute("UPDATE nf SET last = 'winner', p2 = 'w2' WHERE id = 60")
        held = "yes"

        def lose():
            result["loser"] = _sqlstate(dsn, "SET lock_timeout = '20s'; SET statement_timeout = '30s'; "
                                             "UPDATE nf SET last = nf.last || '-loser', p2 = nf.p16 WHERE id = 60")
        t = threading.Thread(target=lose)
        t.start()
        holder_pid = holder.info.backend_pid
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            waiting = _value(dsn, "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                                  f"AND pid <> {holder_pid} AND datname = current_database()")
            if waiting not in ("", "0"):
                break
            time.sleep(0.05)
        holder.commit()
        t.join(40)
        if t.is_alive():
            result["loser"] = "loser still running after 40 s"
    except psycopg.Error as exc:
        held = query_error(str(exc).splitlines()[0])
    finally:
        holder.close()
    return held, result.get("loser", "loser did not report")


@pytest.fixture(scope="module")
def nfc(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        crashes_before = _crashes(pgc_cluster)
        r = {}
        _run(dsn, ["CREATE EXTENSION IF NOT EXISTS pgcolumnar"])
        _run(dsn, _fixture_sql("nf", "pgcolumnar"))
        _run(dsn, _fixture_sql("nfh", "heap"))
        _run(dsn, ["DROP TABLE IF EXISTS k",
                   "CREATE TABLE k AS SELECT g AS id FROM generate_series(3, 5000, 37) g", "ANALYZE"])
        cols = _value(dsn, "SELECT string_agg(attname, ' ' ORDER BY attnum) FROM pg_attribute "
                           "WHERE attrelid = 'nf'::regclass AND attnum > 0 AND NOT attisdropped").split()
        rowlist = ", ".join(f"TBL.{c}" for c in cols)
        r["fixture"] = "|".join([_value(dsn, "SELECT count(*) FROM nf"), _value(dsn, "SELECT count(*) FROM nfh"),
                                 str(len(cols)),
                                 _value(dsn, "SELECT count(*) FROM pg_attribute WHERE attrelid = 'nf'::regclass "
                                             "AND attisdropped"),
                                 _value(dsn, "SELECT count(*) FROM k")])
        nl = ("SELECT md5(string_agg(TBL.id || ':' || coalesce(TBL.COL::text, '<null>'), ',' ORDER BY TBL.id)) "
              "FROM k JOIN TBL ON TBL.id = k.id")
        r["nl plan"] = _found(_plan(dsn, nl.replace("COL", "last").replace("TBL", "nf"), IDX),
                              r"Nested Loop|Index Scan using nf_id on public\.nf")
        differ = [f"{c}:{res}" for c in cols for res in [_both(dsn, nl.replace("COL", c))] if res != "same"]
        r["each column"] = " ".join(differ) if differ else f"none of {len(cols)} differ"
        r["all columns"] = _both(dsn, f"SELECT md5(string_agg(ROW({rowlist})::text, ',' ORDER BY TBL.id)) "
                                      "FROM k JOIN TBL ON TBL.id = k.id")
        r["distant"] = _both(dsn, "SELECT md5(string_agg(ROW(TBL.b, TBL.last)::text || ROW(TBL.i2, TBL.p8, "
                                  "TBL.added)::text || ROW(TBL.u, TBL.ar)::text, ',' ORDER BY TBL.id)) "
                                  "FROM k JOIN TBL ON TBL.id = k.id")
        r["in list"] = _both(dsn, "SELECT md5(string_agg(ROW(TBL.last, TBL.t, TBL.j, TBL.added)::text, ',' "
                                  "ORDER BY TBL.id)) FROM TBL WHERE TBL.id IN (5, 777, 3999, 4500)")
        flt = ("SELECT md5(string_agg(TBL.id::text, ',' ORDER BY TBL.id)) FROM TBL "
               "WHERE TBL.id BETWEEN 50 AND 4800 AND TBL.p16 LIKE '%7'")
        r["filter plan"] = _found(_plan(dsn, flt.replace("TBL", "nf"), IDX),
                                  r"Index Scan using nf_id on public\.nf|Filter: \(nf\.p16")
        r["filter"] = _both(dsn, flt)
        r["order by"] = _both(dsn, "SELECT md5(string_agg(ROW(s.id, s.last, s.ar)::text, ',')) FROM (SELECT "
                                   "TBL.id, TBL.last, TBL.ar FROM TBL WHERE TBL.id > 100 ORDER BY TBL.id LIMIT 300) s")
        r["backward"] = _both(dsn, "SELECT md5(string_agg(ROW(s.id, s.added, s.tz)::text, ',')) FROM (SELECT "
                                   "TBL.id, TBL.added, TBL.tz FROM TBL WHERE TBL.id < 4900 ORDER BY TBL.id DESC "
                                   "LIMIT 300) s")
        r["whole row"] = _both(dsn, "SELECT md5(string_agg(TBL::text, ',' ORDER BY TBL.id)) "
                                    "FROM k JOIN TBL ON TBL.id = k.id")
        r["row_to_json"] = _both(dsn, "SELECT md5(string_agg(row_to_json(TBL)::text, ',' ORDER BY TBL.id)) "
                                      "FROM k JOIN TBL ON TBL.id = k.id")
        nn_nf = _value(dsn, "SELECT count(*) FROM k JOIN nf ON nf.id = k.id WHERE nf IS NOT NULL", IDX)
        nn_heap = _value(dsn, "SELECT count(*) FROM k JOIN nfh ON nfh.id = k.id WHERE nfh IS NOT NULL", IDX)
        r["is not null"] = ("same" if re.match(r"^[1-9][0-9]*$", nn_heap) and nn_nf == nn_heap
                            else f"nf=[{nn_nf}] nfh=[{nn_heap}]")
        r["subquery"] = _both(dsn, "SELECT md5(string_agg(k.id || ':' || coalesce((SELECT TBL.last), '<null>'), "
                                   "',' ORDER BY k.id)) FROM k JOIN TBL ON TBL.id = k.id")
        mjq = ("SELECT md5(string_agg(TBL.id || ':' || coalesce(TBL.last, '<null>') || ':' || TBL.added, ',' "
               "ORDER BY TBL.id)) FROM (SELECT id FROM k UNION ALL SELECT id FROM k) kk JOIN TBL ON TBL.id = kk.id")
        r["merge plan"] = _found(_plan(dsn, mjq.replace("TBL", "nf"), MJ),
                                 r"Merge Join|Index Scan using nf_id on public\.nf")
        r["merge"] = _both(dsn, mjq, MJ)
        _run(dsn, ["CREATE INDEX nf_t_h ON nf USING hash (t)", "CREATE INDEX nfh_t_h ON nfh USING hash (t)"])
        hq = "SELECT md5(string_agg(TBL.id || ':' || TBL.i4, ',' ORDER BY TBL.id)) FROM TBL WHERE TBL.t = 't777'"
        r["hash plan"] = _found(_plan(dsn, hq.replace("TBL", "nf"), IDX), r"Index Scan using nf_t_h on public\.nf")
        r["hash"] = _both(dsn, hq)
        pq = ("SELECT md5(count(*) || ':' || sum(hashtext(TBL.id || ':' || coalesce(TBL.last, '<null>') || ':' "
              "|| TBL.p12 || ':' || TBL.added)::bigint)) FROM TBL WHERE TBL.id < 4500")
        r["parallel plan"] = _found(_plan(dsn, pq.replace("TBL", "nf"), PAR),
                                    r"Parallel Index Scan using nf_id on public\.nf")
        r["parallel"] = _both(dsn, pq, PAR)
        letters = "abcdefgh"
        _run(dsn, ["DROP TABLE IF EXISTS pp, pph",
                   "CREATE TABLE pp (id int, " + ", ".join(f"{c} text" for c in letters)
                   + ", last text) PARTITION BY RANGE (id)",
                   "CREATE TABLE pp1 PARTITION OF pp FOR VALUES FROM (1) TO (2501) USING pgcolumnar",
                   "CREATE TABLE pp2 PARTITION OF pp FOR VALUES FROM (2501) TO (5001) USING pgcolumnar",
                   "CREATE TABLE pph (LIKE pp) PARTITION BY RANGE (id)",
                   "CREATE TABLE pph1 PARTITION OF pph FOR VALUES FROM (1) TO (2501)",
                   "CREATE TABLE pph2 PARTITION OF pph FOR VALUES FROM (2501) TO (5001)",
                   "INSERT INTO pp SELECT g, " + ", ".join(f"'{c}'||g" for c in letters)
                   + ", 'last'||g FROM generate_series(1, 5000) g",
                   "INSERT INTO pph SELECT * FROM pp",
                   "CREATE INDEX ON pp (id)", "CREATE INDEX ON pph (id)", "ANALYZE pp, pph"])
        r["partitions"] = _agree(
            _value(dsn, "SELECT md5(string_agg(pp.id || ':' || pp.last, ',' ORDER BY pp.id)) "
                        "FROM k JOIN pp ON pp.id = k.id", IDX),
            _value(dsn, "SELECT md5(string_agg(pph.id || ':' || pph.last, ',' ORDER BY pph.id)) "
                        "FROM k JOIN pph ON pph.id = k.id", IDX))
        intx = ("BEGIN; INSERT INTO TBL (id, last, added, p16) VALUES (9001, 'b1', 1, 'q1'), (9002, NULL, 2, 'q2'); "
                "SELECT md5(string_agg(ROW(TBL.id, TBL.last, TBL.added, TBL.p16, TBL.t)::text, ',' ORDER BY TBL.id)) "
                "FROM TBL WHERE TBL.id > 8999; ROLLBACK;")
        r["same transaction"] = _agree(_in_transaction(dsn, intx.replace("TBL", "nf")),
                                       _in_transaction(dsn, intx.replace("TBL", "nfh")))

        # the counter, on the reported shape
        wcols = "".join(f", c{i} text" for i in range(1, 41))
        wvals = "".join(", repeat('x', 40)" for _ in range(1, 41))
        _run(dsn, ["DROP TABLE IF EXISTS w, wh, wn, kw",
                   f"CREATE TABLE w (id int{wcols}) USING pgcolumnar",
                   f"INSERT INTO w SELECT g{wvals} FROM generate_series(1, 3000) g",
                   "CREATE INDEX w_id ON w (id)",
                   "CREATE TABLE wh AS SELECT * FROM w", "CREATE INDEX wh_id ON wh (id)",
                   f"CREATE TABLE wn (id int{wcols}) USING pgcolumnar", "INSERT INTO wn SELECT * FROM w",
                   "CREATE TABLE kw AS SELECT g AS id FROM generate_series(1, 3000, 100) g",
                   "ANALYZE w, wh, wn, kw"])
        wj = "FROM kw JOIN w ON w.id = kw.id"
        r["w plan"] = _found(_plan(dsn, f"SELECT count(w.c40) {wj}", IDX),
                             r"Nested Loop|Index Scan using w_id on public\.w")
        r["c40"] = _decodes(dsn, f"SELECT count(w.c40) {wj}", IDX)
        r["c20 c40"] = _decodes(dsn, f"SELECT count(w.c20 || w.c40) {wj}", IDX)
        r["filter c40"] = _decodes(dsn, f"SELECT count(w.c1) {wj} WHERE w.c40 <> 'z'", IDX)
        r["c1"] = _decodes(dsn, f"SELECT count(w.c1) {wj}", IDX)
        r["whole row decodes"] = _decodes(dsn, f"SELECT count(w.*::text) {wj}", IDX)
        r["guc off decodes"] = _decodes(dsn, f"SELECT count(w.c40) {wj}", IDX + OFF)
        r["cached plan guc off"] = _decodes(dsn, [f"PREPARE p AS SELECT count(w.c40) {wj}", "EXECUTE p",
                                                  "SET pgcolumnar.enable_column_projection = off", "EXECUTE p"],
                                            IDX + " -c plan_cache_mode=force_generic_plan")
        r["w output"] = _output_of(_plan(dsn, f"SELECT count(w.c40) {wj}", IDX), "Index Scan using w_id")
        r["wh output"] = _ncols(_output_of(_plan(dsn, "SELECT count(wh.c40) FROM kw JOIN wh ON wh.id = kw.id", IDX),
                                           "Index Scan using wh_id"))
        r["wn output"] = _ncols(_output_of(_plan(dsn, "SELECT count(wn.c40) FROM wn JOIN kw ON wn.id = kw.id",
                                                 NOIDX_HASH), "Seq Scan on public.wn"))
        r["guc off output"] = _ncols(_output_of(_plan(dsn, f"SELECT count(w.c40) {wj}", IDX + OFF),
                                                "Index Scan using w_id"))

        _run(dsn, ["DROP TABLE IF EXISTS g, gh",
                   "CREATE TABLE g (id int, a text, z text, c circle) USING pgcolumnar",
                   "INSERT INTO g SELECT i, 'a' || i, 'z' || i, circle(point(i, (i * i) % 1009), 0.5) "
                   "FROM generate_series(1, 2000) i",
                   "CREATE TABLE gh AS SELECT * FROM g",
                   "CREATE INDEX g_c ON g USING gist (c)", "CREATE INDEX gh_c ON gh USING gist (c)",
                   "ANALYZE g, gh"])
        gq = ("SELECT string_agg(s.id || ':' || s.z, ',') FROM (SELECT TBL.id, TBL.z FROM TBL "
              "ORDER BY TBL.c <-> point(0, 0) LIMIT 20) s")
        r["gist plan"] = _found(_plan(dsn, gq.replace("TBL", "g"), IDX),
                                r"Index Scan using g_c on public\.g|Order By: \(g\.c <->")
        r["distinct distances"] = _value(dsn, "SELECT count(DISTINCT dd) FROM (SELECT c <-> point(0, 0) AS dd "
                                              "FROM gh ORDER BY 1 LIMIT 21) s")
        r["gist"] = _agree(_value(dsn, gq.replace("TBL", "g"), IDX), _value(dsn, gq.replace("TBL", "gh"), IDX))
        knn = _decodes(dsn, gq.replace("TBL", "g"), IDX)
        r["reorder copy"] = "4 of 4" if re.search(r"(^|, )\d+x 4 of 4(,|$)", knn) else knn

        # writes through the index
        r["update returning"] = _both(dsn, "WITH r AS (UPDATE TBL SET last = coalesce(TBL.last, '') || '-u', "
                                           "i4 = TBL.i4 + 1 WHERE TBL.id IN (10, 20, 4010, 4991) RETURNING "
                                           f"ROW({rowlist})::text AS x) SELECT md5(string_agg(x, ',' ORDER BY x)) "
                                           "FROM r")
        r["delete returning"] = _both(dsn, "WITH r AS (DELETE FROM TBL WHERE TBL.id IN (15, 4015) RETURNING "
                                           "TBL.last, TBL.added, TBL.p16, TBL.ts) SELECT md5(string_agg(ROW(r.*)::text, "
                                           "',' ORDER BY r.ts)) FROM r")
        for t in ("nf", "nfh"):
            _run(dsn, [f"UPDATE {t} SET p1 = coalesce(last, '<n>') || added::text WHERE id BETWEEN 100 AND 140"], IDX)
        r["update set"] = _both(dsn, f"SELECT md5(string_agg(ROW({rowlist})::text, ',' ORDER BY TBL.id)) FROM TBL "
                                     "WHERE TBL.id BETWEEN 90 AND 150")
        _run(dsn, ["DROP TABLE IF EXISTS tlog",
                   "CREATE TABLE tlog (tab text, n serial, x text)",
                   "CREATE FUNCTION tlogf() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                   "INSERT INTO tlog (tab, x) VALUES (TG_TABLE_NAME, TG_OP || ' old=' || coalesce(OLD::text, '-') "
                   "|| ' new=' || coalesce(NEW::text, '-') || ' last=' || coalesce(OLD.last, '-') || '/' "
                   "|| coalesce(NEW.last, '-')); RETURN NULL; END $$"]
             + [f"CREATE TRIGGER {n} AFTER {op} ON {t} FOR EACH ROW EXECUTE FUNCTION tlogf()"
                for t in ("nf", "nfh") for n, op in (("au", "UPDATE"), ("ad", "DELETE"))])
        for t in ("nf", "nfh"):
            _run(dsn, [f"UPDATE {t} SET p3 = 'trig' WHERE id IN (30, 4030)",
                       f"DELETE FROM {t} WHERE id IN (40, 4040)"], IDX)
        r["triggers"] = _agree(*[_value(dsn, "SELECT count(*) || '|' || md5(string_agg(x, ',' ORDER BY n)) "
                                             f"FROM tlog WHERE tab = '{t}'") for t in ("nf", "nfh")])
        r["for update"] = _sqlstate(dsn, "SELECT id FROM nf WHERE id = 50 FOR UPDATE")
        held, loser = _concurrent_update(dsn)
        r["concurrent"] = f"{held}|{loser}"
        _run(dsn, ["UPDATE nfh SET last = 'winner', p2 = 'w2' WHERE id = 60",
                   "UPDATE nfh SET last = nfh.last || '-loser', p2 = nfh.p16 WHERE id = 60"], IDX)
        r["winner row"] = _both(dsn, f"SELECT md5(string_agg(ROW({rowlist})::text, ',' ORDER BY TBL.id)) FROM TBL "
                                     "WHERE TBL.id BETWEEN 55 AND 65")
        after = _crashes(pgc_cluster)
        r["crashes"] = (str(after - crashes_before) if isinstance(after, int) and isinstance(crashes_before, int)
                        else f"unreadable: {crashes_before} {after}")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _in_transaction(dsn, sql):
    """The md5 line among the results of a BEGIN ... ROLLBACK script, as the shell greps it."""
    try:
        with psycopg.connect(dsn, autocommit=True, options=IDX) as conn:
            cur = conn.execute(sql)
            found = ""
            while True:
                if cur.description is not None:
                    for row in cur.fetchall():
                        if row[0] is not None and MD5.match(str(row[0])):
                            found = str(row[0])
                if not cur.nextset():
                    break
            return found
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])


# ---- the fixture and the plans ---------------------------------------------

def test_needed_cols_fixture(nfc, expect):
    expect.text(nfc["fixture"], "5000|5000|40|1|136",
                "premise: both tables hold 5000 rows of 40 live columns, a dropped one among them, and 136 keys")


def test_needed_cols_nested_loop_plan(nfc, expect):
    expect.text(nfc["nl plan"], "Nested Loop|Index Scan using nf_id on public.nf|",
                "premise: the join reads nf through a nested loop of index scans on nf_id")


# ---- correctness against heap ----------------------------------------------

def test_needed_cols_each_column(nfc, expect):
    expect.text(nfc["each column"], "none of 40 differ",
                "every column read alone through a nested-loop index join matches heap, by md5")


def test_needed_cols_all_columns(nfc, expect):
    expect.text(nfc["all columns"], "same", "all columns read together by name through the nested loop match heap")


def test_needed_cols_distant_columns(nfc, expect):
    expect.text(nfc["distant"], "same",
                "distant column sets (b and last; i2, p8 and added; u and ar) through the nested loop match heap")


def test_needed_cols_in_list(nfc, expect):
    expect.text(nfc["in list"], "same", "a point lookup by IN through the index returns the late columns of heap")


def test_needed_cols_filter_plan(nfc, expect):
    expect.text(nfc["filter plan"], "Index Scan using nf_id on public.nf|Filter: (nf.p16|",
                "premise: the late-column filter runs on an index scan of nf_id")


def test_needed_cols_filter(nfc, expect):
    expect.text(nfc["filter"], "same", "a filter on a late column the scan does not return matches heap")


def test_needed_cols_order_by(nfc, expect):
    expect.text(nfc["order by"], "same", "an ORDER BY through the index returning late columns matches heap")


def test_needed_cols_backward(nfc, expect):
    expect.text(nfc["backward"], "same", "a backward index scan returning late columns matches heap")


def test_needed_cols_whole_row(nfc, expect):
    expect.text(nfc["whole row"], "same", "a whole-row reference to each fetched row matches heap")


def test_needed_cols_row_to_json(nfc, expect):
    expect.text(nfc["row_to_json"], "same", "row_to_json of each fetched row matches heap")


def test_needed_cols_row_is_not_null(nfc, expect):
    expect.text(nfc["is not null"], "same", "a whole-row test in the filter (ROW IS NOT NULL) counts the rows heap counts")


def test_needed_cols_correlated_subquery(nfc, expect):
    expect.text(nfc["subquery"], "same", "a correlated subquery reading a late column of the fetched row matches heap")


def test_needed_cols_merge_plan(nfc, expect):
    expect.text(nfc["merge plan"], "Merge Join|Index Scan using nf_id on public.nf|",
                "premise: the merge join reads nf through an index scan on nf_id")


def test_needed_cols_merge_join(nfc, expect):
    expect.text(nfc["merge"], "same",
                "a merge join over the index scan, with every key twice on the outer side, matches heap")


def test_needed_cols_hash_plan(nfc, expect):
    expect.text(nfc["hash plan"], "Index Scan using nf_t_h on public.nf|", "premise: the lookup on t uses the hash index")


def test_needed_cols_hash_recheck(nfc, expect):
    expect.text(nfc["hash"], "same", "a hash index lookup, rechecked on a column not returned, matches heap")


def test_needed_cols_parallel_plan(nfc, expect):
    expect.text(nfc["parallel plan"], "Parallel Index Scan using nf_id on public.nf|",
                "premise: the range query runs as a parallel index scan on nf_id")


def test_needed_cols_parallel(nfc, expect):
    expect.text(nfc["parallel"], "same", "a parallel index scan returning late columns matches heap")


def test_needed_cols_partitions(nfc, expect):
    expect.text(nfc["partitions"], "same", "a nested loop into a partitioned table's index scans returns the last column of heap")


def test_needed_cols_same_transaction(nfc, expect):
    expect.text(nfc["same transaction"], "same", "rows written earlier in the same transaction read back through the index as on heap")


# ---- the counter -------------------------------------------------------------

def test_needed_cols_reported_plan(nfc, expect):
    expect.text(nfc["w plan"], "Nested Loop|Index Scan using w_id on public.w|",
                "premise: the reported join is a nested loop of index scans on w_id")


def test_needed_cols_last_column_decodes_two(nfc, expect):
    expect.text(nfc["c40"], "30x 2 of 41",
                "an index fetch for the last of 40 columns decodes 2 of 41 columns, the key and that column")


def test_needed_cols_two_late_columns_decode_three(nfc, expect):
    expect.text(nfc["c20 c40"], "30x 3 of 41", "an index fetch for two late columns decodes 3 of 41 columns")


def test_needed_cols_filter_on_last_column_decodes_three(nfc, expect):
    expect.text(nfc["filter c40"], "30x 3 of 41",
                "a filter on the last column with the first returned decodes 3 of 41 columns")


def test_needed_cols_first_column_control(nfc, expect):
    expect.text(nfc["c1"], "30x 2 of 2", "control: an index fetch for the first column decodes 2 of 2 columns")


def test_needed_cols_whole_row_decodes_all(nfc, expect):
    expect.text(nfc["whole row decodes"], "30x 1 of 1, 30x 41 of 41",
                "a whole-row fetch decodes all 41 columns (after 1 of 1 for the join key the scan also returns)")


def test_needed_cols_guc_off_decodes_prefix(nfc, expect):
    expect.text(nfc["guc off decodes"], "30x 41 of 41",
                "with pgcolumnar.enable_column_projection off the fetch decodes the whole prefix, 41 of 41")


def test_needed_cols_cached_plan_guc_off(nfc, expect):
    expect.text(nfc["cached plan guc off"], "30x 2 of 41, 30x 41 of 41",
                "a cached plan made with pgcolumnar.enable_column_projection on decodes the whole prefix once it is off")


def test_needed_cols_index_scan_output(nfc, expect):
    expect.text(nfc["w output"], "w.c40, w.id",
                "the index scan under the nested loop outputs only the columns it reads, c40 and the join key")


def test_needed_cols_heap_keeps_physical_tlist(nfc, expect):
    expect.text(nfc["wh output"], "41", "a heap table's index scan keeps its physical target list of 41 columns")


def test_needed_cols_unindexed_keeps_physical_tlist(nfc, expect):
    expect.text(nfc["wn output"], "41", "a columnar table with no index keeps its physical target list of 41 columns")


def test_needed_cols_guc_off_keeps_physical_tlist(nfc, expect):
    expect.text(nfc["guc off output"], "41",
                "with pgcolumnar.enable_column_projection off the index scan keeps its physical target list of 41 columns")


def test_needed_cols_gist_plan(nfc, expect):
    expect.text(nfc["gist plan"], "Index Scan using g_c on public.g|Order By: (g.c <->|",
                "premise: the nearest-circle query is an ordered index scan on g_c")


def test_needed_cols_distinct_distances(nfc, expect):
    expect.text(nfc["distinct distances"], "21", "premise: the 21 smallest distances are distinct, so the order is defined")


def test_needed_cols_gist_reorder(nfc, expect):
    expect.text(nfc["gist"], "same", "a reordering GiST scan returns the rows heap returns, in its order")


def test_needed_cols_reorder_copy_decoded_whole(nfc, expect):
    expect.text(nfc["reorder copy"], "4 of 4", "a row the reorder queue copies is decoded whole (4 of 4 columns)")


# ---- writes through the index ----------------------------------------------

def test_needed_cols_update_returning(nfc, expect):
    expect.text(nfc["update returning"], "same", "an UPDATE through the index returns, by RETURNING, the rows heap returns")


def test_needed_cols_delete_returning(nfc, expect):
    expect.text(nfc["delete returning"], "same", "a DELETE through the index returns, by RETURNING, the rows heap returns")


def test_needed_cols_update_set_reads_late_columns(nfc, expect):
    expect.text(nfc["update set"], "same",
                "an UPDATE through the index whose SET reads late columns leaves the rows heap leaves")


def test_needed_cols_triggers(nfc, expect):
    expect.text(nfc["triggers"], "same", "AFTER UPDATE and AFTER DELETE triggers read the OLD and NEW rows heap's triggers read")


def test_needed_cols_for_update_granted(nfc, expect):
    expect.text(nfc["for update"], "ok",
                "premise: SELECT FOR UPDATE through the index is granted, now that row locks work (#2095)")


def test_needed_cols_concurrent_update(nfc, expect):
    expect.text(nfc["concurrent"], "yes|ok",
                "a concurrent UPDATE through the index of a row another session changed waits, then updates the new version, as on heap")


def test_needed_cols_winner_row(nfc, expect):
    expect.text(nfc["winner row"], "same",
                "after the second UPDATE the row holds the winner's values with the second writer's change on top, in every column, as on heap")


def test_needed_cols_no_crash(nfc, expect):
    expect.text(nfc["crashes"], "0", "no backend terminated by signal during the suite")
