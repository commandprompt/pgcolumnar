"""The Parquet foreign table skips by text statistics, bloom filters and the page index
(#2120). The pytest twin of `test/parquet_skip_index.sh`, every check by the shell's name.

The reader skipped row groups only by the min/max of INT32, INT64, FLOAT and DOUBLE
columns, and read no bloom filter and no page index: a point lookup decoded every row
group and every page. Now a pushable clause (col op const, col IN (...), col IS [NOT]
NULL) also skips by the byte order of text and bytea min_value/max_value (equality under a
deterministic collation, ordering under C or text_pattern_ops only), by null counts, by
split-block bloom filters (xxHash64 of the PLAIN encoding), and by the column index and
offset index, page by page, in every decoded flat column.

Correctness first: every predicate shape returns, by md5, exactly the rows of a heap copy
made by a full scan. The effectiveness arms read EXPLAIN (ANALYZE)'s own counters (Row
Groups Skipped, Row Groups Skipped by Bloom Filter, Pages Skipped, Rows Removed by
Filter), never timing. Malformed indexes must read as if absent, and no backend may die.

The fixtures come from `test/craft_parquet_skip_index.py`, run with this interpreter; it
writes the page index with pyarrow and adds the bloom filters to the specification. DuckDB
(required in CI) cross-checks those filters with its own reader, `parquet_bloom_probe`,
and writes a file with its own filters. ON A PRIVATE DATABASE.
"""
import pathlib
import re
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_skip_index"
CRAFTER = pathlib.Path(__file__).resolve().parents[1] / "craft_parquet_skip_index.py"
EXA = "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF)"
PI_COLS = 'id int8, s text COLLATE "C", n int8, f float8, d date, ts timestamp, u int4, pad text'
BL_COLS = 's text COLLATE "C", id int8, i4 int4, d date, ts timestamp, b bytea'

TABLES = (
    ("bl", BL_COLS, "bl"),
    ("blu", 's text COLLATE "C", id int8', "blu"),
    ("pi", PI_COLS, "pi"),
    ("pi2", PI_COLS, "pi2"),
    ("pib", 'id int8, s text COLLATE "C", pad text', "pib"),
    ("col", "s text, id int8", "col"),
    ("trunc", 's text COLLATE "C"', "trunc"),
    ("depr", 's text COLLATE "C"', "depr"),
    ("noorder", 's text COLLATE "C"', "noorder"),
    ("u32", "u int8", "u32"),
    ("pil", "id int8, tags int4[]", "pil"),
    ("m_oi_fr_t", PI_COLS, "m_oi_fr"),
    ("na", 's text COLLATE "C", id int8', "na"),
)
HEAPS = (("blh", "bl"), ("bluh", "blu"), ("pih", "pi"), ("pibh", "pib"), ("colh", "col"),
         ("trh", "trunc"), ("u32h", "u32"), ("pilh", "pil"),
         ("nah", "na"))

# (foreign table, heap copy, predicate, the shell's check name)
ROWS = (
    ("bl", "blh", "s = 'k05001'", "bloom: s = 'k05001' returns the full scan's rows"),
    ("bl", "blh", "s IN ('k05000', 'k07001')", "bloom: s IN ('k05000', 'k07001') returns the full scan's rows"),
    ("blu", "bluh", "s = 'k05001'", "bloom: in the unsorted file, s = 'k05001' returns the full scan's rows"),
    ("blu", "bluh", "id = 5001", "bloom: in the unsorted file, id = 5001 returns the full scan's rows"),
    ("blu", "bluh", "id IN (5001, 2, 40001)",
     "bloom: in the unsorted file, id IN (5001, 2, 40001) returns the full scan's rows"),
    ("bl", "blh", "i4 = 5001", "bloom: i4 = 5001 returns the full scan's rows"),
    ("bl", "blh", "i4 = 5000000001",
     "bloom: an int8 constant beyond int4, i4 = 5000000001, returns the full scan's rows"),
    ("bl", "blh", "d = DATE '2000-01-01' + 5001", "bloom: d = 2000-01-01 + 5001 returns the full scan's rows"),
    ("bl", "blh", "ts = '2020-01-01 01:23:21'::timestamp",
     "bloom: ts = 2020-01-01 + 5001 s returns the full scan's rows"),
    ("bl", "blh", "b = 'k05001'::bytea", "bloom: b = 'k05001' returns the full scan's rows"),
    ("pib", "pibh", "s = 'k050001'", "bloom: with the page index too, s = 'k050001' returns the full scan's rows"),
    ("trunc", "trh", "s = 'k00150'",
     "text statistics: a max_value flagged inexact is not a bound: s = 'k00150' returns the full scan's rows"),
    ("depr", "trh", "s > 'k00190'",
     "text statistics: deprecated signed min and max: s > 'k00190' returns the full scan's rows"),
    ("na", "nah", "s >= 'z' COLLATE \"C\"", "non-ASCII text: s >= 'z' under C returns the full scan's rows"),
    ("na", "nah", "s < 'é' COLLATE \"C\"", "non-ASCII text: s < 'é' under C returns the full scan's rows"),
    ("na", "nah", "s = 'ö007'", "non-ASCII text: s = 'ö007' returns the full scan's rows"),
    ("col", "colh", "s < 'C' COLLATE \"und-x-icu\"",
     "collation: s < 'C' under und-x-icu returns the full scan's rows"),
    ("col", "colh", "s = 'A001' COLLATE ci",
     "collation: s = 'A001' under a case-insensitive collation returns the full scan's rows"),
    ("col", "colh", "s COLLATE ci IN ('A001', 'b002')",
     "collation: s IN ('A001', 'b002') under the case-insensitive collation returns the full scan's rows"),
    ("col", "colh", "s ~<~ 'C'", "collation: s ~<~ 'C' (text_pattern_ops) returns the full scan's rows"),
    ("pi", "pih", "id = 5", "page index: id = 5 returns the full scan's rows"),
    ("pi", "pih", "id IN (5, 77777, 50000)", "page index: id IN (5, 77777, 50000) returns the full scan's rows"),
    ("pi", "pih", "id < 1500", "page index: id < 1500 returns the full scan's rows"),
    ("pi", "pih", "id > 98000", "page index: id > 98000 returns the full scan's rows"),
    ("pi", "pih", "id BETWEEN 49990 AND 50010", "page index: id BETWEEN 49990 AND 50010 returns the full scan's rows"),
    ("pi", "pih", "n IS NULL", "page index: n IS NULL returns the full scan's rows"),
    ("pi", "pih", "n IS NOT NULL", "page index: n IS NOT NULL returns the full scan's rows"),
    ("pi", "pih", "n IS NULL AND id < 13000", "page index: n IS NULL AND id < 13000 returns the full scan's rows"),
    ("pi", "pih", "n = 20001", "page index: n = 20001 returns the full scan's rows"),
    ("pi", "pih", "s = 'k050000'", "page index: s = 'k050000' returns the full scan's rows"),
    ("pi", "pih", "s < 'k000100'", "page index: s < 'k000100' returns the full scan's rows"),
    ("pi", "pih", "f = 'NaN'", "page index: f = 'NaN' returns the full scan's rows"),
    ("pi", "pih", "f > 99990", "page index: f > 99990 returns the full scan's rows"),
    ("pi", "pih", "f < 3", "page index: f < 3 returns the full scan's rows"),
    ("pi", "pih", "d = DATE '2001-01-01'", "page index: d = 2001-01-01 returns the full scan's rows"),
    ("pi", "pih", "d BETWEEN DATE '2002-01-01' AND DATE '2002-01-03'",
     "page index: d BETWEEN 2002-01-01 AND 2002-01-03 returns the full scan's rows"),
    ("pi", "pih", "ts >= '2020-01-02 03:00'::timestamp",
     "page index: ts >= 2020-01-02 03:00 returns the full scan's rows"),
    ("pi", "pih", "u = 77", "page index: u = 77 on an unsorted column returns the full scan's rows"),
    ("pi", "pih", "u IN (1, 2, 3)", "page index: u IN (1, 2, 3) returns the full scan's rows"),
    ("pi", "pih", "pad = 'p5' AND id < 3000", "page index: pad = 'p5' AND id < 3000 returns the full scan's rows"),
    ("pil", "pilh", "id IN (5, 6)",
     "page index: a list column beside the predicate, id IN (5, 6), returns the full scan's rows"),
    ("u32", "u32h", "u > 3000000000",
     "unsigned 32-bit read as bigint: u > 3000000000 returns the full scan's rows"),
    ("pi2", "pih", "id = 5", "page index, version 2 pages: id = 5 returns the full scan's rows"),
    ("pi2", "pih", "n IS NULL AND id < 13000",
     "page index, version 2 pages: n IS NULL AND id < 13000 returns the full scan's rows"),
    ("pi2", "pih", "s = 'k050000'", "page index, version 2 pages: s = 'k050000' returns the full scan's rows"),
    ("pi2", "pih", "f = 'NaN'", "page index, version 2 pages: f = 'NaN' returns the full scan's rows"),
    ("pi2", "pih", "u = 77", "page index, version 2 pages: u = 77 returns the full scan's rows"),
)

# (EXPLAIN label, query, the count it must print, the shell's check name)
COUNTS = (
    ("Row Groups Skipped", "SELECT * FROM bl WHERE s = 'k05000'", 10, "bloom: s = 'k05000' skips all 10 row groups"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM bl WHERE s = 'k05000'", 1,
     "bloom: the bloom filter skips the row group whose min and max hold k05000"),
    ("Row Groups Skipped", "SELECT * FROM bl WHERE s IN ('k05000', 'k07000')", 10,
     "bloom: s IN ('k05000', 'k07000') skips all 10 row groups"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM blu WHERE s = 'k05000'", 10,
     "bloom: in the unsorted file, s = 'k05000' is skipped in all 10 row groups by bloom filter"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM blu WHERE id = 5001", 9,
     "bloom: in the unsorted file, id = 5001 skips the 9 row groups whose filters lack it"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM bl WHERE i4 = 5000", 1,
     "bloom: an int4 on INT32 (i4 = 5000) is skipped by the filter of the row group its statistics keep"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM bl WHERE d = DATE '2000-01-01' + 5000", 1,
     "bloom: a date (d = 2000-01-01 + 5000) is skipped by the filter of the row group its statistics keep"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM bl WHERE ts = '2020-01-01 01:23:20'::timestamp", 1,
     "bloom: a timestamp (ts = 2020-01-01 + 5000 s) is skipped by the filter of the row group its statistics keep"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM bl WHERE b = 'k05000'::bytea", 1,
     "bloom: a bytea (b = 'k05000') is skipped by the filter of the row group its statistics keep"),
    ("Row Groups Skipped", "SELECT * FROM pi WHERE s = 'k050000'", 1,
     "text statistics: s = 'k050000' skips 1 of the 2 row groups"),
    ("Row Groups Skipped", "SELECT * FROM pi WHERE s < 'k000100'", 1,
     "text statistics: s < 'k000100' under the C collation skips 1 of the 2 row groups"),
    ("Row Groups Skipped", "SELECT * FROM pi WHERE s < 'k000100' COLLATE \"und-x-icu\"", 0,
     "text statistics: under a non-C collation, s < 'k000100' skips no row group"),
    ("Row Groups Skipped", "SELECT * FROM noorder WHERE s = 'k00050'", 0,
     "text statistics: without column_orders, s = 'k00050' skips no row group"),
    ("Row Groups Skipped", "SELECT * FROM depr WHERE s = 'k00050'", 0,
     "text statistics: the deprecated min and max alone skip no row group"),
    ("Row Groups Skipped", "SELECT * FROM pi WHERE id IS NULL", 2,
     "IS NULL on a column with no NULLs skips both row groups"),
    ("Row Groups Skipped", "SELECT * FROM na WHERE s >= 'z' COLLATE \"C\"", 2,
     "non-ASCII text: s >= 'z' skips the 2 ASCII row groups"),
    ("Row Groups Skipped by Bloom Filter", "SELECT * FROM na WHERE s = 'ñ000'", 1,
     "non-ASCII text: an absent 'ñ000' is skipped by the bloom filter of the row group its statistics keep"),
    ("Row Groups Skipped", "SELECT * FROM col WHERE s = 'a001' COLLATE \"C\"", 1,
     "collation: s = 'a001' under C skips the uppercase row group"),
    ("Row Groups Skipped", "SELECT * FROM col WHERE s ~<~ 'C'", 1,
     "collation: s ~<~ 'C' compares bytes and skips the lowercase row group"),
    ("Pages Skipped", "SELECT * FROM m_oi_fr_t WHERE id = {fr5}", 0,
     "page index: a first row index the pages disagree with falls back to a whole decode, skipping no page"),
)

# (query, the shell's check name): Pages Skipped must be a number above 0
PAGES = (
    ("SELECT * FROM pi WHERE id = 5", "page index: id = 5 skips pages"),
    ("SELECT * FROM pi WHERE s = 'k050000'", "page index: s = 'k050000' skips pages"),
    ("SELECT * FROM pi WHERE n IS NULL AND id BETWEEN 10000 AND 11999",
     "page index: n IS NULL AND id BETWEEN 10000 AND 11999 skips pages"),
    ("SELECT * FROM pi2 WHERE id = 5", "page index: on version 2 data pages compressed with zstd, id = 5 skips pages"),
    ("SELECT id FROM pil WHERE id = 5", "page index: without the list column, id = 5 skips pages"),
    ("SELECT n, u FROM pid WHERE id BETWEEN 49990 AND 50010",
     "page index, dropped column before the projection: id BETWEEN 49990 AND 50010 skips pages"),
)

# the columns, the heap copy and the predicate each broken file is read with
BROKEN = {"pi": (PI_COLS, "pih", "id IN (5, {fr5}, 77777)"),
          "bl": (BL_COLS, "blh", "s IN ('k05001', 'k05000')")}
# (file, which file it breaks: pi or bl, the shell's check name)
MALFORMED = (
    ("m_oi_shift", "pi", "malformed offset index: every page offset shifted by 7 bytes"),
    ("m_oi_rows", "pi", "malformed offset index: a first row index of 10^12"),
    ("m_oi_swap", "pi", "malformed offset index: two pages' first rows swapped"),
    ("m_oi_neg", "pi", "malformed offset index: a negative page offset"),
    ("m_oi_eof", "pi", "malformed offset index: its offset past the end of the file"),
    ("m_oi_fr", "pi",
     "malformed offset index: one page's first row one too far, which only the page walk can see"),
    ("m_oi_off", "pi", "malformed offset index: one page's offset one byte too far"),
    ("m_ci_trunc", "pi", "malformed column index: its length 3 bytes short"),
    ("m_ci_short", "pi", "malformed column index: one null_pages entry missing"),
    ("m_ci_len", "pi", "malformed column index: a length of 2^31 - 1"),
    ("m_bloom_eof", "bl", "malformed bloom filter: its offset past the end of the file"),
    ("m_bloom_neg", "bl", "malformed bloom filter: a negative offset"),
    ("m_bloom_magic", "bl", "malformed bloom filter: an offset at the file's leading magic"),
    ("m_bloom_len", "bl", "malformed bloom filter: a length of 2^31 - 1"),
    ("m_bloom_nbytes", "bl", "malformed bloom filter: numBytes not a multiple of 32"),
    ("m_bloom_huge", "bl", "malformed bloom filter: numBytes far past the file"),
    ("m_bloom_algo", "bl", "malformed bloom filter: an algorithm other than BLOCK"),
)


# A projection past a dropped column (#2353): the rows above select t::text, a
# whole-row reference that decodes every column, so these name the columns, and the
# page selection and the skipped-row walk must find each by its attribute.
PID_SEL = "string_agg(id || ':' || coalesce(n::text, '-') || ':' || u, ',' ORDER BY id)"
PILD_SEL = "string_agg(id || ':' || coalesce(tags::text, '-'), ',' ORDER BY id)"

MD5 = "SELECT md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) || ' ' || count(*) FROM {} t WHERE {}"


def _failed(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return _failed(exc)
    return None if row is None else row[0]


def _run(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return _failed(exc)
    return None


def _explain(dsn, query, label):
    """-> the integer EXPLAIN (ANALYZE) prints after `label:`, None when it prints no such
    line, or query_error() when the query failed."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            plan = "\n".join(r[0] for r in conn.execute(f"{EXA} {query}").fetchall())
    except psycopg.Error as exc:
        return _failed(exc)
    m = re.search(re.escape(label) + r": (\d+)(?:\n|$)", plan)
    return int(m.group(1)) if m else None


def _outcome(dsn, path, cols, heap, pred):
    """-> "full scan's rows", "XX001", or what the malformed file gave instead."""
    t = "mf_" + path.stem
    _run(dsn, f"CREATE FOREIGN TABLE {t} ({cols}) SERVER pq OPTIONS (path '{path}')")
    want = _value(dsn, MD5.format(heap, pred))
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            got = conn.execute(MD5.format(t, pred)).fetchone()[0]
    except psycopg.Error as exc:
        return "XX001" if exc.sqlstate == "XX001" else f"got: {exc.sqlstate} {str(exc).splitlines()[0]}"
    return "full scan's rows" if got == want else f"got: {got} want {want}"


def _crashes(pgc_cluster):
    return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")


# DuckDB's readings, by a subprocess as the shell takes them: this file imports no
# optional module itself, and each DuckDB test declines through require_module.
DUCK_SCRIPT = r'''
import sys, duckdb
w = sys.argv[1]
c = duckdb.connect()
ex = lambda f, col, v: c.execute(
    "SELECT list(bloom_filter_excludes ORDER BY row_group_id) "
    f"FROM parquet_bloom_probe('{w}/{f}', '{col}', {v})").fetchone()[0]
a = ex("bl.parquet", "s", "'k05000'")
b = ex("blu.parquet", "s", "'k05001'")
c.execute(f"""COPY (SELECT 'k' || lpad((2 * (i // 100) + 1)::varchar, 5, '0') AS s FROM range(100000) t(i)
              ORDER BY hash(i)) TO '{w}/dd.parquet' (FORMAT parquet, ROW_GROUP_SIZE 10000)""")
g = c.execute(f"SELECT count(DISTINCT row_group_id) FROM parquet_metadata('{w}/dd.parquet')").fetchone()[0]
f = c.execute(f"SELECT count(*) FROM parquet_metadata('{w}/dd.parquet') "
              "WHERE bloom_filter_offset IS NOT NULL").fetchone()[0]
print(sum(a), len(a), sum(b), len(b), g, f)
'''


def _duckdb(w):
    """-> DuckDB's readings, None when DuckDB is not installed, or query_error()."""
    got = subprocess.run([sys.executable, "-c", DUCK_SCRIPT, str(w)], capture_output=True, text=True)
    if got.returncode != 0:
        if "ModuleNotFoundError" in got.stderr and "duckdb" in got.stderr:
            return None
        failed = query_error(f"the DuckDB script failed: {got.stderr.strip().splitlines()[-1:]}")
        return {"absent": failed, "present": failed, "groups": failed, "filters": failed}
    if (w / "dd.parquet").exists():
        (w / "dd.parquet").chmod(0o644)
    a, an, b, bn, g, f = got.stdout.split()
    return {"absent": f"{a} of {an}", "present": f"{b} of {bn}", "groups": int(g), "filters": int(f)}


@pytest.fixture(scope="module")
def psi(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir
        crashes0 = _crashes(pgc_cluster)
        wrote = subprocess.run([sys.executable, str(CRAFTER), str(w)], capture_output=True, text=True)
        for f in w.glob("*.parquet"):
            f.chmod(0o644)
        facts = dict(kv.split("=", 1) for kv in wrote.stdout.split() if "=" in kv)
        r = {"facts": {k: int(v) for k, v in facts.items() if v.isdigit()}}
        if wrote.returncode != 0:
            r["facts"] = {}
            r["crafter"] = query_error(f"the crafter failed: {wrote.stderr.strip().splitlines()[-1:]}")
        fr5 = r["facts"].get("pi_fr5", -1)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        _run(dsn, "CREATE SERVER pq FOREIGN DATA WRAPPER pgcolumnar_parquet")
        for name, cols, f in TABLES:
            _run(dsn, f"CREATE FOREIGN TABLE {name} ({cols}) SERVER pq OPTIONS (path '{w}/{f}.parquet')")
        _run(dsn, f"CREATE FOREIGN TABLE pid (id int8, gone int4, s text COLLATE \"C\", n int8, f float8, "
                  f"d date, ts timestamp, u int4, pad text) SERVER pq OPTIONS (path '{w}/pi.parquet')")
        _run(dsn, "ALTER FOREIGN TABLE pid DROP COLUMN gone")
        _run(dsn, f"CREATE FOREIGN TABLE pild (id int8, gone int4, tags int4[]) "
                  f"SERVER pq OPTIONS (path '{w}/pil.parquet')")
        _run(dsn, "ALTER FOREIGN TABLE pild DROP COLUMN gone")
        for heap, src in HEAPS:
            _run(dsn, f"CREATE TABLE {heap} AS SELECT * FROM {src}")
        _run(dsn, "CREATE COLLATION IF NOT EXISTS ci (provider = icu, locale = 'und-u-ks-level2', "
                  "deterministic = false)")
        r["heaps"] = _value(dsn, "SELECT (SELECT count(*) FROM pih) || ' ' || (SELECT count(*) FROM blh) || ' ' || "
                                 "(SELECT count(*) FROM bluh) || ' ' || (SELECT count(*) FROM colh)")
        r["collations"] = _value(dsn, "SELECT count(*) FROM pg_collation WHERE collname IN ('und-x-icu', 'ci')")

        duck = _duckdb(w)
        if duck is not None:
            _run(dsn, f"CREATE FOREIGN TABLE dd (s text COLLATE \"C\") SERVER pq OPTIONS (path '{w}/dd.parquet')")
            _run(dsn, "CREATE TABLE ddh AS SELECT * FROM dd")
            skipped = _explain(dsn, "SELECT * FROM dd WHERE s = 'k00500'", "Row Groups Skipped by Bloom Filter")
            duck["skip"] = f"{'none' if skipped is None else skipped} of {duck['groups']} (filters: {duck['filters']})"
            duck["skip want"] = f"{duck['groups']} of {duck['groups']} (filters: {duck['groups']})"
            duck["rows"] = (_value(dsn, MD5.format("dd", "s = 'k00501'")),
                            _value(dsn, MD5.format("ddh", "s = 'k00501'")))
        r["duck"] = duck

        r["rows"] = {name: (_value(dsn, MD5.format(ft, pred)), _value(dsn, MD5.format(heap, pred)))
                     for ft, heap, pred, name in ROWS}
        r["counts"] = {name: _explain(dsn, q.format(fr5=fr5), label) for label, q, _, name in COUNTS}
        r["pages"] = {name: _explain(dsn, q, "Pages Skipped") for q, name in PAGES}
        r["list pages"] = _explain(dsn, "SELECT * FROM pil WHERE id = 5", "Pages Skipped")
        r["dropped list pages"] = _explain(dsn, "SELECT id, tags FROM pild WHERE id IN (5, 6)", "Pages Skipped")
        r["dropped rows"] = (_value(dsn, f"SELECT {PID_SEL} FROM pid WHERE id BETWEEN 49990 AND 50010"),
                             _value(dsn, f"SELECT {PID_SEL} FROM pih WHERE id BETWEEN 49990 AND 50010"))
        r["dropped list rows"] = (_value(dsn, f"SELECT {PILD_SEL} FROM pild WHERE id IN (5, 6)"),
                                  _value(dsn, f"SELECT {PILD_SEL} FROM pilh WHERE id IN (5, 6)"))
        r["removed"] = _explain(dsn, "SELECT * FROM pi WHERE id = 5", "Rows Removed by Filter")
        r["malformed"] = {name: _outcome(dsn, w / f"{f}.parquet", BROKEN[kind][0], BROKEN[kind][1],
                                         BROKEN[kind][2].format(fr5=fr5))
                          for f, kind, name in MALFORMED}
        r["crashes"] = _crashes(pgc_cluster) - crashes0
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _readings(request, expect):
    """Decline by the shell's skip name first; only then build the fixture."""
    if expect.require_module("pyarrow.parquet",
                             name="pyarrow not available; Parquet skip-index suite needs it") is None:
        return None
    return request.getfixturevalue("psi")


def _fact(r, key):
    return r.get("crafter") or r["facts"].get(key, query_error(f"the crafter printed no {key}"))


# ---- premises ---------------------------------------------------------------------

def test_psi_premise_bloom_file(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(f"{_fact(r, 'bl_groups')} {_fact(r, 'bl_filters')}", "10 60",
                    "premise: the crafter wrote 10 row groups with a bloom filter on each of their 6 columns")


def test_psi_premise_crafter_probe(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(f"{_fact(r, 'bl_absent_k05000')} {_fact(r, 'bl_absent_k05001')}", "10 9",
                    "premise: the crafter's own probe finds k05000 in none of the 10 filters and k05001 in exactly one")


def test_psi_premise_unsorted_minmax(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.num(_fact(r, "blu_minmax_spans_k05000"), 10,
                   "premise: in the unsorted file every row group's min and max span k05000, "
                   "so statistics alone cannot skip")


def test_psi_premise_page_index_present(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.num(_fact(r, "pi_has_index"), 1,
                   "premise: pyarrow reports a column index and an offset index on every column chunk "
                   "of the page-index file")


def test_psi_premise_page_index_shape(request, expect):
    r = _readings(request, expect)
    if r is not None:
        pages = _fact(r, "pi_id_pages_g0")
        many = "yes" if isinstance(pages, int) and pages > 1 else pages
        expect.text(f"{_fact(r, 'pi_groups')} {many}", "2 yes",
                    "premise: the page-index file holds 2 row groups of more than one page per column")


def test_psi_premise_heaps(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["heaps"], "100000 10000 10000 1000",
                    "premise: the heap copies hold every row (100000, 10000, 10000, 1000)")


def test_psi_premise_non_ascii_file(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(f"{_fact(r, 'na_groups')} {_fact(r, 'na_middle_high')}", "3 1",
                    "premise: the non-ASCII file holds 3 row groups, only the middle one's bounds at or above 0x80")


def test_psi_premise_collations(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.num(r["collations"], 2, "premise: the ICU collations und-x-icu and a nondeterministic ci exist")


# ---- DuckDB ---------------------------------------------------------------------

def _duck(request, expect, name):
    r = _readings(request, expect)
    if r is None:
        return None
    if expect.require_module("duckdb", name=name) is None:  # the caller's literal name
        return None
    return r["duck"]


def test_psi_duckdb_reads_the_crafted_filters_absent(request, expect):
    d = _duck(request, expect, "the crafted filters, read by DuckDB's parquet_bloom_probe, "
                               "exclude k05000 from all 10 row groups")
    if d is not None:
        expect.text(d["absent"], "10 of 10", "the crafted filters, read by DuckDB's parquet_bloom_probe, "
                                             "exclude k05000 from all 10 row groups")


def test_psi_duckdb_reads_the_crafted_filters_present(request, expect):
    d = _duck(request, expect, "DuckDB's parquet_bloom_probe keeps exactly one row group of "
                               "the unsorted file for k05001")
    if d is not None:
        expect.text(d["present"], "9 of 10", "DuckDB's parquet_bloom_probe keeps exactly one row group of "
                                             "the unsorted file for k05001")


def test_psi_duckdb_written_filters_skip(request, expect):
    d = _duck(request, expect, "a file DuckDB wrote with its own bloom filters: an absent "
                               "key is skipped in every row group by bloom filter")
    if d is not None:
        expect.text(d["skip"], d["skip want"], "a file DuckDB wrote with its own bloom filters: an absent "
                                               "key is skipped in every row group by bloom filter")


def test_psi_duckdb_written_filters_rows(request, expect):
    d = _duck(request, expect, "a file DuckDB wrote with its own bloom filters: a present "
                               "key returns the full scan's rows")
    if d is not None:
        foreign, heap = d["rows"]
        expect.text(foreign, heap, "a file DuckDB wrote with its own bloom filters: a present "
                                   "key returns the full scan's rows")


# ---- the counters ---------------------------------------------------------------

@pytest.mark.parametrize("label,query,want,name", COUNTS, ids=[c[3][:60] for c in COUNTS])
def test_psi_counts(request, expect, label, query, want, name):
    r = _readings(request, expect)
    if r is not None:
        got = r["counts"][name]
        if got is None:
            # no such line: a failure that says so, as the shell's "none" does
            expect.text(f"EXPLAIN printed no {label}", f"{label}: {want}", name)
        else:
            expect.num(got, want, name)


@pytest.mark.parametrize("query,name", PAGES, ids=[p[1] for p in PAGES])
def test_psi_pages_skipped(request, expect, query, name):
    r = _readings(request, expect)
    if r is not None:
        got = r["pages"][name]
        expect.text("yes" if isinstance(got, int) and got > 0 else str(got), "yes", name)


def test_psi_list_column_no_selection(request, expect):
    r = _readings(request, expect)
    if r is not None:
        got = r["list pages"]
        expect.text("none" if got is None else str(got), "none",
                    "page index: with a list column in the projection, no page selection is made")


def _taken(v):
    return query_error("the query returned no value") if v is None else str(v)


def test_psi_dropped_column_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        foreign, heap = r["dropped rows"]
        expect.text(_taken(foreign), _taken(heap),
                    "page index, dropped column before the projection: id BETWEEN 49990 AND 50010 "
                    "reads n and u as the full scan does")


def test_psi_dropped_column_list_no_selection(request, expect):
    r = _readings(request, expect)
    if r is not None:
        got = r["dropped list pages"]
        expect.text("none" if got is None else str(got), "none",
                    "page index, dropped column before a list column: with the list in the projection, "
                    "no page selection is made")


def test_psi_dropped_column_list_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        foreign, heap = r["dropped list rows"]
        expect.text(_taken(foreign), _taken(heap),
                    "page index, dropped column before a list column: id IN (5, 6) reads the list "
                    "as the full scan does")


def test_psi_page_index_removes_fewer_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        got = 0 if r["removed"] is None else r["removed"]
        expect.text("yes" if isinstance(got, int) and got < 5000 else str(got), "yes",
                    "page index: id = 5 removes fewer than 5000 rows by filter, not the row group's 49999")


# ---- the rows -------------------------------------------------------------------

@pytest.mark.parametrize("ft,heap,pred,name", ROWS, ids=[r_[3][:60] for r_ in ROWS])
def test_psi_rows(request, expect, ft, heap, pred, name):
    r = _readings(request, expect)
    if r is not None:
        foreign, full = r["rows"][name]
        expect.text(foreign, full, name)


# ---- malformed indexes ------------------------------------------------------------

@pytest.mark.parametrize("f,kind,name", MALFORMED, ids=[m[0] for m in MALFORMED])
def test_psi_malformed(request, expect, f, kind, name):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["malformed"][name], "full scan's rows", name)


def test_psi_no_crash(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.num(r["crashes"], 0, "no backend was terminated by a signal")
