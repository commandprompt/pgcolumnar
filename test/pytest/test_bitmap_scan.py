"""Bitmap heap scans on a columnar table (#2108). The pytest twin of
`test/bitmap_scan.sh`, every check by the shell's name.

The access method used to set no bitmap-scan callback, so the planner never built a
Bitmap Heap Scan on a columnar table: GIN and BRIN indexes were built and maintained
but no plan could read them, and btree conditions joined by OR or AND could not be
combined with BitmapOr or BitmapAnd. The callbacks are now set for every major.

A bitmap names synthetic blocks of 291 row numbers. The scan settles which rows of a
block the snapshot sees in one pass over the block, then fetches each live row
through the deferred slot, which decodes from the statement's fetch cache, so a
group's columns are decoded once while the scan is in it. BRIN is told the synthetic
block count rather than the size of the compressed file, and through PG 17 the
executor's prefetch of bitmap blocks as file pages is turned off.

Every answer is compared with a heap copy by md5, every plan the comparison relies on
is asserted first, and the buffer arms count buffers, never time.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order. Each query
runs on a connection of its own with the plan settings in its startup options.
"""
import re
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_bitmap_scan"
BM = ("-c enable_seqscan=off -c enable_indexscan=off -c enable_indexonlyscan=off "
      "-c pgcolumnar.enable_custom_scan=off -c max_parallel_workers_per_gather=0")
PAR = ("-c enable_seqscan=off -c enable_indexscan=off -c enable_indexonlyscan=off "
       "-c pgcolumnar.enable_custom_scan=off -c max_parallel_workers_per_gather=2 -c parallel_setup_cost=0 "
       "-c parallel_tuple_cost=0 -c min_parallel_table_scan_size=0 -c min_parallel_index_scan_size=0")
NL = BM + " -c enable_hashjoin=off -c enable_mergejoin=off -c enable_material=off"
LOSSY = BM + " -c work_mem=64kB"
ISOLATIONS = ("READ COMMITTED", "REPEATABLE READ", "SERIALIZABLE")

FILL = ("timestamptz '2026-01-01 00:00+00' + g * interval '1 minute', g % 101, g % 103, "
        "ARRAY['t' || g % 50, 'u' || g % 7], to_tsvector('simple', 'w' || g % 40 || ' z' || g % 9), 'p' || g")
ROWS = ("count(*) || '|' || md5(coalesce(string_agg(id || ':' || a || ':' || b || ':' || coalesce(pad, '-') "
        "|| ':' || array_to_string(tags, ','), ',' ORDER BY id), ''))")
BRIN_Q = (f"SELECT {ROWS} FROM TBL WHERE ts >= timestamptz '2026-01-01 00:00+00' + LO * interval '1 minute' "
          "AND ts < timestamptz '2026-01-01 00:00+00' + HI * interval '1 minute'")
OWN_W = (f"INSERT INTO TBL SELECT g, {FILL} FROM generate_series(70001, 70300) g; "
         "UPDATE TBL SET pad = 'own' || id WHERE b = 7 AND id < 20000; "
         "DELETE FROM TBL WHERE b = 7 AND id BETWEEN 20000 AND 40000;")
OWN_R = f"SELECT {ROWS} FROM TBL WHERE b = 7"
IV_R = "SELECT count(*) || '|' || md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM TBL WHERE k = 3 OR k = 5"
IV_W = ("DELETE FROM TBL WHERE k = 3 AND id % 2 = 0; UPDATE TBL SET v = v + 1000 WHERE k = 5 AND id % 3 = 0; "
        "UPDATE TBL SET k = 3 WHERE k = 8 AND id % 5 = 0;")
LZ_Q = ("SELECT count(*) || '|' || md5(string_agg(id || ':' || a || ':' || pad, ',' ORDER BY id)) "
        "FROM TBL WHERE b < 40")
PF_Q = "SELECT count(*) || '|' || md5(string_agg(id::text, ',' ORDER BY id)) FROM TBL WHERE b = 3"
# the prefetch arm again, in a subplan: the executor-start walk reaches those only through
# planstate_tree_walker's initPlan and subPlan lists (jdatcmd's B1)
PF_SUB = "SELECT (SELECT count(*) || '|' || md5(string_agg(id::text, ',' ORDER BY id)) FROM TBL WHERE b = 3)"
PF_CTE = ("WITH m AS MATERIALIZED (SELECT id FROM TBL WHERE b = 3) "
          "SELECT count(*) || '|' || md5(string_agg(id::text, ',' ORDER BY id)) FROM m")
BW_Q = "SELECT count(*), md5(string_agg(payload, ',' ORDER BY id)) FROM bw"
ONE_BLOCK = (BW_Q + " WHERE ts >= timestamptz '2026-01-01 00:00+00' + 116400 * interval '1 second' "
             "AND ts <= timestamptz '2026-01-01 00:00+00' + 116690 * interval '1 second'")
ONE_ROW = BW_Q + " WHERE ts = timestamptz '2026-01-01 00:00+00' + 116500 * interval '1 second'"
# block 687, the last, holds row numbers 199,917 to 200,207 and rows only to 200,000
LAST_BLOCK = BW_Q + " WHERE ts >= timestamptz '2026-01-01 00:00+00' + 199917 * interval '1 second'"
ANSWER = re.compile(r"^[0-9]+\|[0-9a-f]{32}$")


def _err(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _rows(dsn, sql, options=""):
    """Every row of the last result set, each as a tuple of text; a failure is a query_error."""
    try:
        with psycopg.connect(dsn, autocommit=True, options=options) as conn:
            cur = conn.execute(sql)
            rows = []
            while True:
                if cur.description is not None:
                    rows = [tuple("" if v is None else str(v) for v in r) for r in cur.fetchall()]
                if not cur.nextset():
                    break
            return rows
    except psycopg.Error as exc:
        return _err(exc)


def _value(dsn, sql, options=""):
    rows = _rows(dsn, sql, options)
    if isinstance(rows, str):
        return rows
    return rows[-1][0] if rows else ""


def _in_xact(dsn, statements, options=""):
    """Run statements on one connection inside a transaction that is rolled back; ->
    the first column of the last row any statement returned."""
    try:
        with psycopg.connect(dsn, options=options) as conn:
            last = ""
            for sql in statements:
                cur = conn.execute(sql)
                if cur.description is not None:
                    got = cur.fetchall()
                    if got:
                        last = "" if got[-1][0] is None else str(got[-1][0])
            conn.rollback()
            return last
    except psycopg.Error as exc:
        return _err(exc)


def _run(dsn, sqls, options=""):
    try:
        conn = psycopg.connect(dsn, autocommit=True, options=options)
    except psycopg.Error as exc:
        print(f"-- batch skipped, no connection: {exc}")
        return
    with conn:
        for sql in sqls:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                print(f"-- step failed: {str(exc).splitlines()[0] if str(exc) else exc}")


def _plan(dsn, sql, options, analyze=False):
    what = "ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF" if analyze else "COSTS OFF"
    rows = _rows(dsn, f"EXPLAIN ({what}) {sql}", options)
    return [rows] if isinstance(rows, str) else [r[0] for r in rows]


def _found(lines, pattern):
    return "".join(m + "|" for line in lines for m in re.findall(pattern, line))


def _top_buffers(lines):
    for line in lines:
        m = re.search(r"Buffers: shared((?:(?!, local )[^|])*)", line)
        if m:
            hit = re.search(r"hit=(\d+)", m.group(1))
            read = re.search(r"read=(\d+)", m.group(1))
            return (int(hit.group(1)) if hit else 0) + (int(read.group(1)) if read else 0)
    return None


# A cursor opened inside the INSERT that writes the table, read a part at a time while the
# INSERT goes on. The outer rows are visible to it, those too that are written later. The
# first read is late, because the bitmap ends at the row numbers reserved then, and through
# PG 16 there are fewer of them when the cursor opens.
GC_F = """CREATE OR REPLACE FUNCTION gc_f(g int) RETURNS int VOLATILE LANGUAGE plpgsql AS $$
DECLARE k refcursor := 'gck'; i int; a int[]; BEGIN
IF g = 1500 THEN OPEN k FOR SELECT id FROM gc WHERE id > 0; END IF;
IF g >= 3100 AND (g - 3100) % 200 = 0 THEN
    FOR n IN 1..700 LOOP FETCH k INTO i; EXIT WHEN NOT FOUND; a := a || i; END LOOP; INSERT INTO gclog VALUES (a);
END IF; RETURN g; END $$"""


def _emptied(dsn, used):
    """(EXPLAIN ANALYZE's lines, the rows, the rows of three rescans) of a BRIN query on 10,000
    rows of a table that was emptied in place after `used` row numbers; no lines when the plan
    is not a bitmap scan."""
    q = "SELECT count(*) FROM br WHERE id < 50"
    try:
        with psycopg.connect(dsn, autocommit=True, options=BM) as conn:
            conn.execute("CREATE TEMP TABLE br (id int, v int) USING pgcolumnar ON COMMIT DELETE ROWS")
            conn.execute("CREATE INDEX ON br USING brin (id)")
            conn.execute("BEGIN")
            conn.execute("INSERT INTO br VALUES (1, 1)")
            if used:
                conn.execute(f"SELECT pgcolumnar.reserve_row_numbers_test('br', {used})")
            conn.execute("COMMIT")
            conn.execute("BEGIN")
            conn.execute("INSERT INTO br SELECT g, g FROM generate_series(1, 10000) g")
            found = str(conn.execute(q).fetchone()[0])
            lines = [r[0] for r in conn.execute(
                f"EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF) {q}").fetchall()]
            conn.execute("SET LOCAL enable_material = off")
            conn.execute("SET LOCAL enable_memoize = off")
            again = str(conn.execute(
                "SELECT array_agg((SELECT count(*) FROM br WHERE id > 0 AND id < o * 100))::text "
                "FROM generate_series(1, 3) o").fetchone()[0])
            conn.execute("ROLLBACK")
    except psycopg.Error as exc:
        return [], _err(exc), _err(exc)
    return (lines if any("Bitmap Heap Scan on br" in line for line in lines) else []), found, again


def _both(dsn, options, template, col="bm", heap="bmh"):
    a = _value(dsn, template.replace("TBL", col), options)
    b = _value(dsn, template.replace("TBL", heap), options)
    return "same" if ANSWER.match(a) and a == b else f"columnar=[{a}] heap=[{b}]"


def _brin(lo, hi):
    return BRIN_Q.replace("LO", str(lo)).replace("HI", str(hi))


def _decodes(dsn, sql, options):
    seen = {}

    def keep(diag):
        m = re.search(r"deferred fetch decodes (\d+) of (\d+) columns", diag.message_primary or "")
        if m:
            k = (int(m.group(1)), int(m.group(2)))
            seen[k] = seen.get(k, 0) + 1
    try:
        with psycopg.connect(dsn, autocommit=True, options=options + " -c client_min_messages=debug2") as conn:
            conn.add_notice_handler(keep)
            conn.execute(sql).fetchall()
    except psycopg.Error as exc:
        return _err(exc)
    if not seen:
        return "no decode lines"
    return ", ".join(f"{seen[k]}x {k[0]} of {k[1]}" for k in sorted(seen))


def _crashes(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _three_reads(dsn, table, iso):
    """Session A reads in a transaction at `iso`, another session deletes and updates
    and commits, A reads again and commits, a new transaction reads a third time."""
    out = []
    try:
        with psycopg.connect(dsn, options=BM) as a:
            a.execute(f"BEGIN ISOLATION LEVEL {iso}")
            out.append(str(a.execute(IV_R.replace("TBL", table)).fetchone()[0]))
            with psycopg.connect(dsn, autocommit=True) as b:
                b.execute(IV_W.replace("TBL", table))
            out.append(str(a.execute(IV_R.replace("TBL", table)).fetchone()[0]))
            a.commit()
        with psycopg.connect(dsn, options=BM) as c:
            c.execute(f"BEGIN ISOLATION LEVEL {iso}")
            out.append(str(c.execute(IV_R.replace("TBL", table)).fetchone()[0]))
            c.commit()
    except psycopg.Error as exc:
        out.append(_err(exc))
    while len(out) < 3:
        out.append("none")
    return out


@pytest.fixture(scope="module")
def bmc(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    dsn = pgc_cluster.dsn(dbname=DB)
    crashes_before = _crashes(pgc_cluster)
    r = {}
    _run(dsn, ["CREATE EXTENSION IF NOT EXISTS pgcolumnar"])
    for t, am in (("bm", "pgcolumnar"), ("bmh", "heap")):
        _run(dsn, ["SET pgcolumnar.stripe_row_limit = 10000",
                   f"DROP TABLE IF EXISTS {t}",
                   f"CREATE TABLE {t} (id int, ts timestamptz, a int, b int, tags text[], doc tsvector, pad text) "
                   f"USING {am}",
                   f"INSERT INTO {t} SELECT g, {FILL} FROM generate_series(1, 60000) g",
                   f"CREATE INDEX {t}_ts ON {t} USING brin (ts) WITH (pages_per_range = 4)",
                   f"CREATE INDEX {t}_tags ON {t} USING gin (tags)",
                   f"CREATE INDEX {t}_doc ON {t} USING gin (doc)",
                   f"CREATE INDEX {t}_a ON {t} (a)",
                   f"CREATE INDEX {t}_b ON {t} (b)",
                   f"INSERT INTO {t} SELECT g, {FILL} FROM generate_series(60001, 63000) g",
                   f"DELETE FROM {t} WHERE id % 17 = 0",
                   f"UPDATE {t} SET pad = 'upd' || id, a = a + 1 WHERE id % 23 = 0",
                   f"ANALYZE {t}"])
    _run(dsn, ["DROP TABLE IF EXISTS k", "CREATE TABLE k AS SELECT x FROM generate_series(1, 9) x", "ANALYZE k",
               "DROP TABLE IF EXISTS k2",
               "CREATE TABLE k2 AS SELECT x FROM generate_series(1, 9) x UNION ALL VALUES (500), (501)",
               "ANALYZE k2"])

    groups = "SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('bm')"
    r["fixture"] = "|".join([_value(dsn, "SELECT count(*) FROM bm"), _value(dsn, "SELECT count(*) FROM bmh"),
                             _value(dsn, groups)])
    r["boundary"] = _value(dsn, "SELECT CASE WHEN count(*) > 0 THEN 't' ELSE 'f' END FROM pgcolumnar.row_group "
                                "WHERE storage_id = pgcolumnar.get_storage_id('bm') AND first_row_number > 1 "
                                "AND first_row_number % 291 <> 0")
    r["file pages"] = _value(dsn, "SELECT CASE WHEN (pg_relation_size('bm') / current_setting('block_size')::int) < "
                                  "max((ctid::text::point)[0]) THEN 't' ELSE 'f' END FROM bm")

    # BRIN
    r["brin plan"] = _found(_plan(dsn, _brin(9800, 10400).replace("TBL", "bm"), BM),
                            r"Bitmap Heap Scan on bm|Bitmap Index Scan on bm_ts")
    differ = [f"[{lo} {hi}] {res}" for lo, hi in ((100, 400), (9800, 10400), (29000, 31000), (55000, 56000))
              for res in [_both(dsn, BM, _brin(lo, hi))] if res != "same"]
    r["brin"] = " ".join(differ) if differ else "same"
    r["brin new"] = _both(dsn, BM, _brin(60500, 62500))
    r["brin last column"] = _both(dsn, BM, "SELECT count(*) || '|' || md5(string_agg(pad, ',' ORDER BY pad)) "
                                           "FROM TBL WHERE ts >= timestamptz '2026-01-01 00:00+00' + 20000 * "
                                           "interval '1 minute' AND ts < timestamptz '2026-01-01 00:00+00' + "
                                           "20500 * interval '1 minute'")
    # GIN
    r["gin plan"] = _found(_plan(dsn, "SELECT count(*) FROM bm WHERE tags @> ARRAY['t3']", BM),
                           r"Bitmap Heap Scan on bm|Bitmap Index Scan on bm_tags")
    r["gin"] = _both(dsn, BM, f"SELECT {ROWS} FROM TBL WHERE tags @> ARRAY['t3', 'u2']")
    r["gin pending"] = _both(dsn, BM, f"SELECT {ROWS} FROM TBL WHERE tags @> ARRAY['t7'] AND id > 60000")
    r["fts plan"] = _found(_plan(dsn, "SELECT count(*) FROM bm WHERE doc @@ to_tsquery('simple', 'w3 & z4')", BM),
                           r"Bitmap Heap Scan on bm|Bitmap Index Scan on bm_doc")
    r["fts"] = _both(dsn, BM, f"SELECT {ROWS} FROM TBL WHERE doc @@ to_tsquery('simple', 'w3 & z4')")
    # BitmapOr, BitmapAnd
    r["or plan"] = "".join(m + "|" for m in sorted(re.findall(
        r"BitmapOr|Bitmap Index Scan on bm_[ab]",
        "\n".join(_plan(dsn, "SELECT count(*) FROM bm WHERE a = 1 OR b = 2", BM)))))
    r["or"] = _both(dsn, BM, f"SELECT {ROWS} FROM TBL WHERE a = 1 OR b = 2")
    r["and plan"] = "".join(m + "|" for m in sorted(re.findall(
        r"BitmapAnd|Bitmap Index Scan on bm_[ab]",
        "\n".join(_plan(dsn, "SELECT count(*) FROM bm WHERE a = 5 AND b = 7", BM)))))
    r["and"] = _both(dsn, BM, f"SELECT {ROWS} FROM TBL WHERE (a = 5 AND b = 7) OR (a < 3 AND b < 3)")
    # decodes, exact block count
    r["decodes"] = _decodes(dsn, "SELECT pad FROM bm WHERE b = 7", BM)
    r["decodes want"] = _value(dsn, "SELECT count(*) FROM bmh WHERE b = 7") + "x 2 of 7"
    blocks = re.findall(r"Heap Blocks: [a-z=0-9 ]*", "\n".join(_plan(dsn, "SELECT count(*) FROM bm WHERE b = 7",
                                                                     BM, analyze=True)))
    r["exact"] = blocks[0].rstrip() if blocks else "no Heap Blocks line"
    r["exact want"] = "Heap Blocks: exact=" + _value(dsn, "SELECT count(DISTINCT (ctid::text::point)[0]) FROM bm "
                                                          "WHERE b = 7")
    # lossy
    for t, am in (("lz", "pgcolumnar"), ("lzh", "heap")):
        _run(dsn, [f"DROP TABLE IF EXISTS {t}", f"CREATE TABLE {t} (id int, b int, a int, pad text) USING {am}",
                   f"INSERT INTO {t} SELECT g, g % 103, g % 101, 'z' || g FROM generate_series(1, 900000) g",
                   f"CREATE INDEX {t}_b ON {t} (b)", f"DELETE FROM {t} WHERE id % 13 = 0", f"ANALYZE {t}"])
    lzplan = "\n".join(_plan(dsn, LZ_Q.replace("TBL", "lz"), LOSSY, analyze=True))
    r["lossy premise"] = "lossy" if re.search(r"lossy=[1-9]", lzplan) else \
        "not lossy: " + "".join(m + "|" for m in re.findall(r"Heap Blocks: [a-z=0-9 ]*", lzplan))
    r["lossy"] = _both(dsn, LOSSY, LZ_Q, "lz", "lzh")
    nums = [int(n) for line in re.findall(r"Heap Blocks: [a-z=0-9 ]*", lzplan) for n in re.findall(r"\d+", line)]
    r["lossy sum"] = str(sum(nums)) if nums else "no Heap Blocks line"
    r["lossy sum want"] = _value(dsn, "SELECT count(DISTINCT (ctid::text::point)[0]) FROM lz WHERE b < 40")
    # rescan, parallel
    r["nl plan"] = _found(_plan(dsn, "SELECT count(*) FROM k JOIN bm ON bm.a = k.x", NL),
                          r"Nested Loop|Bitmap Heap Scan on bm")
    r["nl"] = _both(dsn, NL, "SELECT count(*) || '|' || md5(string_agg(k.x || ':' || TBL.id || ':' || TBL.pad, "
                             "',' ORDER BY k.x, TBL.id)) FROM k JOIN TBL ON TBL.a = k.x")
    semi = ("SELECT count(*) || ':' || string_agg(x::text, ',' ORDER BY x) FROM k2 WHERE EXISTS "
            "(SELECT 1 FROM TBL WHERE TBL.a = k2.x)")
    r["semi plan"] = _found(_plan(dsn, semi.replace("TBL", "bm"), NL), r"Nested Loop Semi Join|Bitmap Heap Scan on bm")
    sa, sb = _value(dsn, semi.replace("TBL", "bm"), NL), _value(dsn, semi.replace("TBL", "bmh"), NL)
    r["semi"] = "same" if sa == sb == "9:1,2,3,4,5,6,7,8,9" else f"columnar=[{sa}] heap=[{sb}]"
    parplan = _plan(dsn, "SELECT count(*) FROM bm WHERE b < 50 OR tags @> ARRAY['u3']", PAR, analyze=True)
    r["par plan"] = re.sub(r"Launched: [1-9]", "Launched: N",
                           _found(parplan, r"Parallel Bitmap Heap Scan on bm|Workers Launched: [1-9]"))
    r["par"] = _both(dsn, PAR, f"SELECT {ROWS} FROM TBL WHERE b < 50 OR tags @> ARRAY['u3']")
    # prefetch
    for t, am in (("pf", "pgcolumnar"), ("pfh", "heap")):
        _run(dsn, [f"DROP TABLE IF EXISTS {t}", f"CREATE TABLE {t} (id int, b int) USING {am}",
                   f"INSERT INTO {t} SELECT g, g % 10 FROM generate_series(1, 3000) g"])
        if am == "pgcolumnar":
            _run(dsn, ["SELECT pgcolumnar.reserve_row_numbers_test('pf', 45000000)"])
        _run(dsn, [f"INSERT INTO {t} SELECT g, g % 10 FROM generate_series(3001, 6000) g",
                   f"CREATE INDEX {t}_b ON {t} (b)", f"ANALYZE {t}"])
    r["pf premise"] = _value(dsn, "SELECT count(*) FILTER (WHERE (ctid::text::point)[0] > 131072) FROM pf")
    r["pf 64"] = _both(dsn, BM + " -c effective_io_concurrency=64", PF_Q, "pf", "pfh")
    r["pf 0"] = _both(dsn, BM + " -c effective_io_concurrency=0", PF_Q, "pf", "pfh")
    r["pf sub"] = _both(dsn, BM + " -c effective_io_concurrency=64", PF_SUB, "pf", "pfh")
    r["pf cte"] = _both(dsn, BM + " -c effective_io_concurrency=64", PF_CTE, "pf", "pfh")
    # writes in the same transaction
    own = []
    for t in ("bm", "bmh"):
        own.append(_in_xact(dsn, [s.strip() + ";" for s in OWN_W.replace("TBL", t).split(";") if s.strip()]
                            + [OWN_R.replace("TBL", t)], BM))
    r["own"] = "same" if ANSWER.match(own[0]) and own[0] == own[1] else f"columnar=[{own[0]}] heap=[{own[1]}]"
    cur = []
    for t in ("bm", "bmh"):
        cur.append(_in_xact(dsn, [f"DECLARE c CURSOR FOR {OWN_R.replace('TBL', t)}"]
                            + [s.strip() for s in OWN_W.replace("TBL", t).split(";") if s.strip()]
                            + ["FETCH ALL FROM c"], BM))
    r["cursor plan"] = _found(_plan(dsn, OWN_R.replace("TBL", "bm"), BM), r"Bitmap Heap Scan on bm")
    r["cursor"] = "same" if ANSWER.match(cur[0]) and cur[0] == cur[1] else f"columnar=[{cur[0]}] heap=[{cur[1]}]"
    r["cursor differs"] = "differs" if cur[1] != own[1] else "same as after"
    # isolation levels
    for iso in ISOLATIONS:
        for t, am in (("iv", "pgcolumnar"), ("ivh", "heap")):
            _run(dsn, [f"DROP TABLE IF EXISTS {t}", f"CREATE TABLE {t} (id int, k int, v int) USING {am}",
                       f"INSERT INTO {t} SELECT g, g % 200, g FROM generate_series(1, 40000) g",
                       f"CREATE INDEX {t}_k ON {t} (k)", f"ANALYZE {t}"])
        if iso == "READ COMMITTED":
            r["iv plan"] = _found(_plan(dsn, IV_R.replace("TBL", "iv"), BM), r"Bitmap Heap Scan on iv")
        rc = _three_reads(dsn, "iv", iso)
        rh = _three_reads(dsn, "ivh", iso)
        if iso == "READ COMMITTED":
            r[f"iso premise {iso}"] = ("differs" if rh[0] != rh[1] and rh[1] == rh[2] else f"heap: {rh}", "differs")
        else:
            r[f"iso premise {iso}"] = ("holds" if rh[0] == rh[1] and rh[1] != rh[2] else f"heap: {rh}", "holds")
        r[f"iso {iso}"] = "same" if all(ANSWER.match(x) for x in rc) and rc == rh else \
            f"columnar=[{' '.join(rc)}] heap=[{' '.join(rh)}]"
    # buffers
    _run(dsn, ["SET pgcolumnar.stripe_row_limit = 10000", "DROP TABLE IF EXISTS bw",
               "CREATE TABLE bw (id int, ts timestamptz, payload text) USING pgcolumnar",
               "INSERT INTO bw SELECT g, timestamptz '2026-01-01 00:00+00' + g * interval '1 second', "
               "md5(g::text) || md5((g * 7)::text) FROM generate_series(1, 200000) g",
               "CREATE INDEX bw_ts ON bw USING brin (ts) WITH (pages_per_range = 1)", "ANALYZE bw"])
    p_block = _plan(dsn, ONE_BLOCK, BM, analyze=True)
    p_row = _plan(dsn, ONE_ROW, BM, analyze=True)
    p_full = _plan(dsn, BW_Q, "-c max_parallel_workers_per_gather=0", analyze=True)
    p_last = _plan(dsn, LAST_BLOCK, BM, analyze=True)
    b_block, b_row, b_full = _top_buffers(p_block), _top_buffers(p_row), _top_buffers(p_full)
    b_last = _top_buffers(p_last)
    print(f"buffers: 291 rows of one block={b_block}, one row={b_row}, last block={b_last}, full scan={b_full}")

    def shape(lines):
        return "".join(re.sub(r"\(actual rows=(\d+)(\.00)?", r"\1", m) + "|"
                       for line in lines for m in re.findall(r"Bitmap Heap Scan on bw \(actual rows=\d+(?:\.00)?|"
                                                             r"lossy=\d+", line))
    r["bw premise"] = shape(p_block) + shape(p_row)
    r["last shape"] = shape(p_last)
    r["last"] = "yes" if b_last is not None and b_block is not None and b_last <= 2 * b_block else \
        f"no: last block=[{b_last}] full block=[{b_block}]"
    r["full"] = "yes" if b_full is not None and b_full > 400 else f"no: [{b_full}]"
    r["selective"] = "yes" if b_block is not None and b_full is not None and b_block * 10 < b_full else \
        f"no: bitmap=[{b_block}] full=[{b_full}]"
    r["per group"] = "yes" if b_block is not None and b_row is not None and b_block <= 2 * b_row else \
        f"no: 291 rows=[{b_block}] one row=[{b_row}]"
    # blocks without rows (#2717)
    p_used, r["emptied rows"], r["emptied rescan"] = _emptied(dsn, 3000000)
    b_none, b_used = _top_buffers(_emptied(dsn, 0)[0]), _top_buffers(p_used)
    print(f"buffers: no row numbers used before={b_none}, 3,000,000 used={b_used}")
    r["emptied"] = "yes" if b_none is not None and b_used is not None and b_used <= 2 * b_none else \
        f"no: used=[{b_used}] none=[{b_none}]"
    _run(dsn, ["DROP TABLE IF EXISTS gc, gclog", "CREATE TABLE gc (id int, v int) USING pgcolumnar",
               "CREATE INDEX ON gc USING brin (id)", "CREATE TABLE gclog (ids int[])", GC_F])
    r["gap cursor"] = _in_xact(dsn, [
        "SET pgcolumnar.stripe_row_limit = 3000", "INSERT INTO gc SELECT g, gc_f(g) FROM generate_series(1, 9000) g",
        "SELECT count(DISTINCT i) || ' of ' || count(i) || ' up to ' || max(i) FROM gclog, unnest(ids) i"], BM)
    after = _crashes(pgc_cluster)
    r["crashes"] = str(after - crashes_before) if isinstance(after, int) and isinstance(crashes_before, int) \
        else query_error(f"crash count unreadable: {after}")
    yield r
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the fixture ---------------------------------------------------------------

def test_bitmap_fixture(bmc, expect):
    expect.text(bmc["fixture"], "59295|59295|8",
                "premise: both tables hold 59,295 live rows, the columnar one in 8 row groups")


def test_bitmap_group_boundary_in_block(bmc, expect):
    expect.text(bmc["boundary"], "t", "premise: a row group boundary falls inside a bitmap block")


def test_bitmap_file_smaller_than_blocks(bmc, expect):
    expect.text(bmc["file pages"], "t",
                "premise: the columnar table's file has fewer pages than its row numbers fill blocks")


# ---- BRIN ------------------------------------------------------------------------

def test_bitmap_brin_plan(bmc, expect):
    expect.text(bmc["brin plan"], "Bitmap Heap Scan on bm|Bitmap Index Scan on bm_ts|",
                "the BRIN range query plans a Bitmap Heap Scan over a Bitmap Index Scan on the BRIN index")


def test_bitmap_brin(bmc, expect):
    expect.text(bmc["brin"], "same",
                "a BRIN range query returns the rows heap returns, at the start, across a group boundary and past "
                "the file's last page")


def test_bitmap_brin_unsummarised(bmc, expect):
    expect.text(bmc["brin new"], "same",
                "a BRIN range query finds rows written after the index was built, in a range never summarised, "
                "as heap does")


def test_bitmap_brin_last_column(bmc, expect):
    expect.text(bmc["brin last column"], "same",
                "a BRIN query reading only the last column rechecks its range and returns heap's rows")


# ---- GIN -------------------------------------------------------------------------

def test_bitmap_gin_plan(bmc, expect):
    expect.text(bmc["gin plan"], "Bitmap Heap Scan on bm|Bitmap Index Scan on bm_tags|",
                "the GIN array query plans a Bitmap Heap Scan over a Bitmap Index Scan on the GIN index")


def test_bitmap_gin(bmc, expect):
    expect.text(bmc["gin"], "same", "a GIN array containment query returns the rows heap returns")


def test_bitmap_gin_pending(bmc, expect):
    expect.text(bmc["gin pending"], "same",
                "a GIN array query finds rows written after the index was built (its pending list), as heap does")


def test_bitmap_fts_plan(bmc, expect):
    expect.text(bmc["fts plan"], "Bitmap Heap Scan on bm|Bitmap Index Scan on bm_doc|",
                "the full-text query plans a Bitmap Index Scan on the tsvector GIN index")


def test_bitmap_fts(bmc, expect):
    expect.text(bmc["fts"], "same", "a GIN full-text query returns the rows heap returns")


# ---- BitmapOr, BitmapAnd -----------------------------------------------------------

def test_bitmap_or_plan(bmc, expect):
    expect.text(bmc["or plan"], "Bitmap Index Scan on bm_a|Bitmap Index Scan on bm_b|BitmapOr|",
                "a = 1 OR b = 2 plans a BitmapOr of Bitmap Index Scans on both btree indexes")


def test_bitmap_or(bmc, expect):
    expect.text(bmc["or"], "same", "a = 1 OR b = 2 through BitmapOr returns the rows heap returns")


def test_bitmap_and_plan(bmc, expect):
    expect.text(bmc["and plan"], "Bitmap Index Scan on bm_a|Bitmap Index Scan on bm_b|BitmapAnd|",
                "a = 5 AND b = 7 plans a BitmapAnd of Bitmap Index Scans on both btree indexes")


def test_bitmap_and(bmc, expect):
    expect.text(bmc["and"], "same", "a = 5 AND b = 7, or a < 3 AND b < 3, through BitmapAnd returns the rows heap returns")


# ---- decodes and block counts --------------------------------------------------------

def test_bitmap_decodes(bmc, expect):
    expect.text(bmc["decodes"], bmc["decodes want"],
                "a bitmap scan reading the last column decodes 2 of 7 columns per row: the recheck column and the "
                "one read")


def test_bitmap_exact_blocks(bmc, expect):
    expect.text(bmc["exact"], bmc["exact want"],
                "EXPLAIN ANALYZE counts one exact block for each block the matching rows lie in")


# ---- lossy -------------------------------------------------------------------------

def test_bitmap_goes_lossy(bmc, expect):
    expect.text(bmc["lossy premise"], "lossy", "with work_mem at 64kB the bitmap on lz goes lossy")


def test_bitmap_lossy(bmc, expect):
    expect.text(bmc["lossy"], "same", "a lossy bitmap returns the rows heap returns, each lossy block's rows rechecked")


def test_bitmap_lossy_block_sum(bmc, expect):
    expect.text(bmc["lossy sum"], bmc["lossy sum want"],
                "EXPLAIN ANALYZE's exact and lossy blocks add up to the blocks the matching rows lie in")


# ---- rescan, parallel ----------------------------------------------------------------

def test_bitmap_nl_plan(bmc, expect):
    expect.text(bmc["nl plan"], "Nested Loop|Bitmap Heap Scan on bm|",
                "the join rescans a parameterized Bitmap Heap Scan on bm in a nested loop")


def test_bitmap_nl(bmc, expect):
    expect.text(bmc["nl"], "same", "a bitmap heap scan rescanned in a nested loop returns the rows heap returns")


def test_bitmap_semi_plan(bmc, expect):
    expect.text(bmc["semi plan"], "Nested Loop Semi Join|Bitmap Heap Scan on bm|",
                "the semi-join rescans a parameterized Bitmap Heap Scan on bm that stops at the first match")


def test_bitmap_semi_rescan(bmc, expect):
    expect.text(bmc["semi"], "same",
                "a bitmap heap scan stopped part-way through a block and rescanned matches only its own rows, as "
                "heap's does")


def test_bitmap_parallel_plan(bmc, expect):
    expect.text(bmc["par plan"], "Workers Launched: N|Parallel Bitmap Heap Scan on bm|",
                "with parallel costs at 0 the plan is a Parallel Bitmap Heap Scan and workers are launched")


def test_bitmap_parallel(bmc, expect):
    expect.text(bmc["par"], "same", "a parallel bitmap heap scan returns the rows heap returns")


# ---- prefetch ------------------------------------------------------------------------

def test_bitmap_prefetch_premise(bmc, expect):
    expect.text(bmc["pf premise"], "3000", "premise: half of pf's rows lie past block 131072")


def test_bitmap_prefetch_on(bmc, expect):
    expect.text(bmc["pf 64"], "same",
                "with effective_io_concurrency at 64, a bitmap scan over rows past the first segment's blocks "
                "returns heap's rows")


def test_bitmap_prefetch_off(bmc, expect):
    expect.text(bmc["pf 0"], "same", "with effective_io_concurrency at 0, the same scan returns heap's rows")


def test_bitmap_prefetch_in_a_scalar_subquery(bmc, expect):
    expect.text(bmc["pf sub"], "same",
                "with effective_io_concurrency at 64, the same bitmap scan inside a scalar subquery returns heap's rows")


def test_bitmap_prefetch_in_a_materialized_cte(bmc, expect):
    expect.text(bmc["pf cte"], "same",
                "with effective_io_concurrency at 64, the same bitmap scan inside a MATERIALIZED CTE returns heap's rows")


# ---- writes in the same transaction ------------------------------------------------------

def test_bitmap_own_writes(bmc, expect):
    expect.text(bmc["own"], "same",
                "in one transaction, a bitmap scan sees the transaction's earlier INSERT, UPDATE and DELETE, "
                "as heap does")


def test_bitmap_cursor_plan(bmc, expect):
    expect.text(bmc["cursor plan"], "Bitmap Heap Scan on bm|", "the cursor's query plans a Bitmap Heap Scan")


def test_bitmap_cursor(bmc, expect):
    expect.text(bmc["cursor"], "same",
                "a bitmap cursor declared before the transaction's INSERT, UPDATE and DELETE does not see them, "
                "as heap does")


def test_bitmap_cursor_differs(bmc, expect):
    expect.text(bmc["cursor differs"], "differs",
                "premise: the cursor read differs from the read after the writes, so the cursor arm can tell them "
                "apart")


# ---- isolation levels ----------------------------------------------------------------------

def test_bitmap_iso_plan(bmc, expect):
    expect.text(bmc["iv plan"], "Bitmap Heap Scan on iv|",
                "the isolation arm's read plans a Bitmap Heap Scan on iv")


@pytest.mark.parametrize("iso", ISOLATIONS)
def test_bitmap_iso_premise(bmc, expect, iso):
    got, want = bmc[f"iso premise {iso}"]
    expect.text(got, want,
                f"premise: at {iso} heap's second read sees the other transaction's commit exactly when that "
                "level allows")


@pytest.mark.parametrize("iso", ISOLATIONS)
def test_bitmap_iso(bmc, expect, iso):
    expect.text(bmc[f"iso {iso}"], "same",
                f"at {iso}, deleted and updated rows are absent from a bitmap scan exactly when they are absent "
                "on heap")


# ---- buffers ---------------------------------------------------------------------------------

def test_bitmap_buffers_plan(bmc, expect):
    expect.text(bmc["bw premise"], "Bitmap Heap Scan on bw 291|lossy=1|Bitmap Heap Scan on bw 1|lossy=1|",
                "the 291-row and the one-row queries are Bitmap Heap Scans of one lossy block, returning "
                "291 and 1 rows")


def test_bitmap_full_scan_buffers(bmc, expect):
    expect.text(bmc["full"], "yes", "premise: the full scan reads more than 400 buffers")


def test_bitmap_selective_buffers(bmc, expect):
    expect.text(bmc["selective"], "yes",
                "a selective BRIN query reads fewer than a tenth of the buffers a full scan reads")


def test_bitmap_last_block_plan(bmc, expect):
    expect.text(bmc["last shape"], "Bitmap Heap Scan on bw 84|lossy=1|",
                "the last block, partly past the last row number, is one lossy block of 84 rows")


def test_bitmap_last_block_buffers(bmc, expect):
    expect.text(bmc["last"], "yes",
                "the last block reads at most twice the buffers of a full block: row numbers no group holds are "
                "not looked up one by one")


def test_bitmap_per_group_buffers(bmc, expect):
    expect.text(bmc["per group"], "yes",
                "291 rows of one row group read at most twice the buffers one row of it reads")


def test_bitmap_emptied_buffers(bmc, expect):
    expect.text(bmc["emptied"], "yes",
                "a BRIN scan of a table emptied in place after 3,000,000 row numbers reads at most twice the buffers "
                "of a table that used none")


def test_bitmap_emptied_rows(bmc, expect):
    expect.text(bmc["emptied rows"], "49",
                "a BRIN scan of a table emptied in place finds its 49 rows, though its first row group starts inside a block")


def test_bitmap_emptied_rescan(bmc, expect):
    expect.text(bmc["emptied rescan"], "{99,199,299}",
                "a BRIN scan of a table emptied in place finds the rows again at each rescan")


def test_bitmap_cursor_inside_an_insert(bmc, expect):
    expect.text(bmc["gap cursor"], "4099 of 4099 up to 4099",
                "a bitmap cursor that a function opens inside an INSERT still finds the rows that the INSERT writes "
                "behind those it has read")


def test_bitmap_no_crash(bmc, expect):
    expect.text(bmc["crashes"], "0", "no backend terminated by signal during the suite")
