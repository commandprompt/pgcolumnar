"""ALTER TABLE ... ALTER COLUMN TYPE on a columnar table converts every value (#178). The
pytest twin of `test/alter_column_type.sh`, every check by the shell's name (#1341).

Phase 2 of ATRewriteTable updates pg_attribute before phase 3 scans the old relation,
so the relation's descriptor describes the new types while the bytes on disk are
still the old ones; core hands the scan a slot built from tab->oldDesc, and the scan
must decode against that. Each conversion is applied to a columnar table and to a heap
table of the same shape, and every row must match heap, every row must survive, and
the column must have the new type: an ALTER that failed and rolled back leaves a
widening such as int -> bigint equal to heap's converted values. The rewrite must also
leave the table readable through an index and an aggregate, and keep nulls on their
rows, and every row must still be reachable through the index, not one probe alone;
each index reading carries the access path, since enable_seqscan=off only prices a
seq scan up and with no index the planner still takes one.
The conversion that crashed the backend runs last, as in the shell.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each test
asserts one reading, so one red cannot stop the next (#1339). Each statement has a
connection of its own, as the shell's psql calls do. A failed query is a
`query_error()`.
"""
import re

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_alter_column_type"
ROWS = 20000
# label, column type, value expression, alter clause: the shell's conv() calls, in order
CONV = [("int to bigint", "int", "g", "bigint"),
        ("bigint to int", "bigint", "g", "int"),
        ("smallint to int", "smallint", "(g % 1000)::smallint", "int"),
        ("int to smallint", "int", "(g % 1000)", "smallint"),
        ("float4 to float8", "float4", "(g * 1.5)::float4", "float8"),
        ("float8 to float4", "float8", "(g % 512)::float8", "float4"),
        ("date to timestamp", "date", "date '2024-01-01' + g", "timestamp"),
        ("int to numeric", "int", "g", "numeric"),
        ("int to text", "int", "g", "text"),
        ("bool to int", "bool", "(g % 2 = 0)", "int USING v::int"),
        ("numeric to text", "numeric", "g", "text"),
        ("text to varchar(64)", "text", "'s' || g", "varchar(64)"),
        ("text to bytea", "text", "'s' || g", "bytea USING v::bytea"),
        ("text rewritten by USING", "text", "'s' || g", "text USING upper(v)")]
CRASH = ("text to int (the crash)", "text", "g::text", "int USING v::int")
BROKEN = re.compile(r"corrupt encoded chunk[^\"]*|server closed|terminated", re.I)


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _value(dsn, sql, options=""):
    """-> the first column of the first row as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True, options=options) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "" if row is None or row[0] is None else str(row[0])


INDEX_OPTS = "-c enable_seqscan=off -c pgcolumnar.enable_custom_scan=off"
INDEX_PATH = re.compile(r"Index Scan using at_ix_i|Index Only Scan using at_ix_i|Bitmap Index Scan on at_ix_i")


def _via_index(dsn, sql):
    """-> "<answer> via at_ix_i", or "<answer> via no index": enable_seqscan=off only
    prices a seq scan up, and with no index the planner still takes one."""
    try:
        with psycopg.connect(dsn, autocommit=True, options=INDEX_OPTS) as conn:
            plan = "\n".join(r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF) {sql}"))
    except psycopg.Error as exc:
        plan = query_error(_message(exc))
    path = "at_ix_i" if INDEX_PATH.search(plan) else "no index"
    return f"{_value(dsn, sql, options=INDEX_OPTS)} via {path}"


def _num(dsn, sql, options=""):
    v = _value(dsn, sql, options)
    return int(v) if v.lstrip("-").isdigit() else v if v else query_error(f"no value from {sql}")


def _run(dsn, sql):
    """-> the statement's error text, or "" when it ran: the shell's psql_run, whose
    failures show up in the readings after it."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode())  # simple protocol: one implicit transaction, as psql -c
    except psycopg.Error as exc:
        return str(exc)
    return ""


def _part(v):
    """One part of a composite reading: the value, or "x" when it was not read."""
    return "x" if not isinstance(v, int) or isinstance(v, bool) else str(v)


def _text(v):
    return v if v and not v.startswith("QUERY_ERROR") else ""


def _conv(dsn, typ, expr, clause):
    """The shell's conv(): -> "mismatch/count/type", or "failed: ..." when the columnar
    ALTER reported a corrupt chunk or lost the backend."""
    _run(dsn, f"DROP TABLE IF EXISTS at_c; CREATE TABLE at_c (id int, v {typ}) USING pgcolumnar; "
              f"INSERT INTO at_c SELECT g, {expr} FROM generate_series(1, {ROWS}) g;")
    _run(dsn, f"DROP TABLE IF EXISTS at_h; CREATE TABLE at_h (id int, v {typ}); "
              f"INSERT INTO at_h SELECT g, {expr} FROM generate_series(1, {ROWS}) g;")
    err = _run(dsn, f"ALTER TABLE at_c ALTER COLUMN v TYPE {clause};")
    _run(dsn, f"ALTER TABLE at_h ALTER COLUMN v TYPE {clause};")
    m = BROKEN.search(err)
    if m:
        return f"failed: {m.group(0)}"
    mismatch = _num(dsn, "SELECT count(*) FROM at_c a JOIN at_h b USING (id) WHERE a.v IS DISTINCT FROM b.v")
    count = _num(dsn, "SELECT count(*) FROM at_c")
    ctype = _text(_value(dsn, "SELECT atttypid::regtype::text FROM pg_attribute "
                              "WHERE attrelid = 'at_c'::regclass AND attname = 'v'"))
    return f"{_part(mismatch)}/{_part(count)}/{ctype or 'x'}"


def _want(dsn, clause):
    target = _text(_value(dsn, f"SELECT '{clause.split(' USING')[0]}'::regtype::text"))
    return f"0/{ROWS}/{target or 'the target type'}"


# #2067: label, the statements between two 100-row inserts in one transaction. The
# write state is cached for the transaction; a rewrite gives the table new storage
# but keeps the column count, and the cache was checked by column count alone, so
# the second insert went to the retired storage and COMMIT lost it.
SAME_XACT = [
    ("rows inserted after a type change in the same transaction survive COMMIT",
     "ALTER TABLE at_x ALTER COLUMN v TYPE numeric;"),
    ("rows inserted after a same-type rewrite in the same transaction survive COMMIT",
     "ALTER TABLE at_x ALTER COLUMN v TYPE int8 USING v + 0;"),
    ("rows inserted after a rewrite released from a savepoint survive COMMIT",
     "SAVEPOINT s; ALTER TABLE at_x ALTER COLUMN v TYPE numeric; RELEASE SAVEPOINT s;"),
    ("rows inserted after a rewrite rolled back to a savepoint survive COMMIT",
     "SAVEPOINT s; ALTER TABLE at_x ALTER COLUMN v TYPE numeric; ROLLBACK TO SAVEPOINT s;"),
]


def _same_xact(dsn, between):
    """-> "count|min|max" of at_x after one transaction inserts ids 1-100, runs
    `between`, inserts ids 101-200 and commits."""
    _run(dsn, "DROP TABLE IF EXISTS at_x; CREATE TABLE at_x (id int, v int8) USING pgcolumnar;")
    _run(dsn, "BEGIN; INSERT INTO at_x SELECT g, g FROM generate_series(1, 100) g; "
              f"{between} INSERT INTO at_x SELECT g, g FROM generate_series(101, 200) g; COMMIT;")
    return _value(dsn, "SELECT count(*) || '|' || min(id) || '|' || max(id) FROM at_x")


# #2067: a type or collation change that needs no rewrite keeps the relfilenode
# but changes the descriptor. The reused write state kept the old descriptor, so
# the chunk min and max of the rows inserted after the ALTER were computed under
# the old ordering, and a filtered read pruned the chunk holding the match. A heap
# table altered the same way in the same transaction is the oracle. label, old
# type, first value, alter clause, new values, filter, read, where v goes, want:
# the shell's same_desc() calls, in order. The oid case alters the first column
# and the collation case the last, so both ends of the comparison loop are pinned.
OID_CASE = ("a filtered read finds a row inserted after int4 becomes oid in the same transaction",
            "int4", "1", "oid", "(4294967295, 1), (5, 2)", "v = 4294967295", "count(*)::text", "first", "1")
COLL_CASE = ("a filtered read finds a row inserted after a collation change in the same transaction",
             'text COLLATE "C"', "'m'", 'text COLLATE "und-x-icu"', "(1, 'a'), (2, 'B')",
             "v > 'A' AND v < 'Z' AND v <> 'm'", "string_agg(v, ',' ORDER BY v)", "last", "B")


def _same_desc(dsn, old, first, clause, rows, where, read, place):
    """The shell's same_desc(): -> "<relfilenode unchanged>|<columnar>|<heap>"."""
    cols, row0 = (f"v {old}, id int", f"({first}, 0)") if place == "first" else (f"id int, v {old}", f"(0, {first})")
    _run(dsn, f"DROP TABLE IF EXISTS at_d, at_dh; CREATE TABLE at_d ({cols}) USING pgcolumnar; "
              f"CREATE TABLE at_dh ({cols});")
    before = _value(dsn, "SELECT relfilenode FROM pg_class WHERE relname = 'at_d'")
    _run(dsn, f"BEGIN; INSERT INTO at_d VALUES {row0}; INSERT INTO at_dh VALUES {row0}; "
              f"ALTER TABLE at_d ALTER COLUMN v TYPE {clause}; ALTER TABLE at_dh ALTER COLUMN v TYPE {clause}; "
              f"INSERT INTO at_d VALUES {rows}; INSERT INTO at_dh VALUES {rows}; COMMIT;")
    return _value(dsn, f"SELECT (relfilenode = '{before}') || '|' || "
                       f"coalesce((SELECT {read} FROM at_d WHERE {where}), '') || '|' || "
                       f"coalesce((SELECT {read} FROM at_dh WHERE {where}), '') "
                       "FROM pg_class WHERE relname = 'at_d'")


# #2631: ALTER TYPE ... ADD or DROP ATTRIBUTE rewrites no table, but it changes how
# PostgreSQL hashes and orders the records already stored, and the scan trusted Bloom
# filters, zone maps, the sorted mark and sketches made with the type as it was. The
# shell's statements, in order. Every z from 0 to 5999 is in one row of at_kc, and a
# runs the other way, so each count is known from the data, and heap must agree.
COMPOSITE_SETUP = [
    'DROP TABLE IF EXISTS at_kc, at_kh, at_ks, at_kk, at_kd, at_oc, at_oh, at_o CASCADE; DROP '
    'TYPE IF EXISTS at_ct, at_ca, at_ck CASCADE; SET pgcolumnar.stripe_row_limit = 1000; SET '
    'pgcolumnar.chunk_group_row_limit = 1000; CREATE TYPE at_ct AS (a int, z int); CREATE DOMAIN '
    'at_cd AS at_ct; CREATE TYPE at_cn AS (i at_ct, j int); CREATE TYPE at_cr AS RANGE (subtype ='
    ' at_ct); CREATE TYPE at_ca AS (a int, b text); CREATE TYPE at_ck AS (a int, b text); CREATE '
    'TABLE at_o (a int, b text); CREATE TABLE at_kh (id int, c at_ct, d at_cd, n at_cn, l '
    'at_ct[], r at_cr, m at_cr_multirange, e at_ca, o at_o, p int[]); CREATE TABLE at_kc (LIKE at_kh) USING '
    'pgcolumnar; INSERT INTO at_kh SELECT g, v, v, ROW(v, 0)::at_cn, ARRAY[v], at_cr(v, NULL), at_cr_multirange(at_cr(v, NULL)), '
    "ROW(g, 'b' || g)::at_ca, ROW(g, 'b' || g)::at_o, ARRAY[g] FROM (SELECT g, ROW(-g, (g * 7919)"
    ' % 6000)::at_ct AS v FROM generate_series(1, 6000) g) s; INSERT INTO at_kc SELECT * FROM '
    'at_kh; CREATE TABLE at_ks (c at_ct) USING pgcolumnar; INSERT INTO at_ks SELECT c FROM at_kh;'
    ' CREATE TABLE at_kk (c at_ck) USING pgcolumnar;',
    "SELECT pgcolumnar.vacuum_sorted('at_ks', 'c');",
    "SELECT pgcolumnar.set_options('at_kk', sketch_columns => '{c}');",
    "INSERT INTO at_kk SELECT ROW(g % 500, 'x')::at_ck FROM generate_series(1, 3000) g;",
    'ALTER TYPE at_ct DROP ATTRIBUTE a CASCADE;',
    'ALTER TYPE at_ca ADD ATTRIBUTE n int;',
    'ALTER TYPE at_ck ADD ATTRIBUTE n int;',
    'ALTER TABLE at_o ADD COLUMN n int;',
    "INSERT INTO at_kk SELECT ROW(g % 500, 'x', NULL)::at_ck FROM generate_series(1, 3000) g; "
    'CREATE TABLE at_kd AS SELECT ROW(g)::at_ct AS c, g AS x FROM generate_series(1, 14) g; '
    "CREATE FUNCTION at_boom(int) RETURNS at_ct LANGUAGE plpgsql STABLE AS 'BEGIN RAISE EXCEPTION"
    " ''at_boom was called''; END'; ANALYZE at_kc; ANALYZE at_kh; ANALYZE at_ks; ANALYZE at_kd;",
]
# label, query (TBL stands for the table), "<columnar>|<heap>": the shell's both() calls
COMPOSITE_BOTH = [
    ('an equality search finds its row after an attribute is added to a composite type',
     "SELECT count(*) FROM TBL WHERE e = ROW(5, 'b5', NULL)::at_ca;",
     '1|1'),
    ('an equality search finds its row after a column is added to the table whose row type it is',
     "SELECT count(*) FROM TBL WHERE o = ROW(5, 'b5', NULL)::at_o;",
     '1|1'),
    ('a range search finds its rows after an attribute is dropped from a composite type',
     'SELECT count(*) FROM TBL WHERE c < ROW(10)::at_ct;',
     '10|10'),
    ('a DELETE finds its row after an attribute is added to a composite type',
     "BEGIN; DELETE FROM TBL WHERE e = ROW(7, 'b7', NULL)::at_ca; SELECT count(*) FROM TBL;",
     '5999|5999'),
    ('a domain over a changed composite type finds its row',
     'SELECT count(*) FROM TBL WHERE d = ROW(10)::at_ct;',
     '1|1'),
    ('a composite that contains a changed composite type finds its row',
     'SELECT count(*) FROM TBL WHERE n = ROW(ROW(10)::at_ct, 0)::at_cn;',
     '1|1'),
    ('an array of a changed composite type finds its row',
     'SELECT count(*) FROM TBL WHERE l = ARRAY[ROW(10)::at_ct];',
     '1|1'),
    ('a range over a changed composite type finds its rows',
     'SELECT count(*) FROM TBL WHERE r @> ROW(10)::at_ct;',
     '11|11'),
    ('a multirange over a changed composite type finds its row',
     'SELECT count(*) FROM TBL WHERE m = at_cr_multirange(at_cr(ROW(10)::at_ct, NULL));',
     '1|1'),
    ('an = ANY list finds its rows after an attribute is dropped from a composite type',
     'SELECT count(*) FROM TBL WHERE c = ANY (ARRAY[ROW(5), ROW(7)]);',
     '2|2'),
    ('min and max are right after an attribute is dropped from a composite type',
     'SELECT min(l)::text || max(l)::text FROM TBL;',
     '{(0)}{(5999)}|{(0)}{(5999)}'),
    ('a join finds its rows after an attribute is dropped from a composite type',
     'SELECT count(*) FROM TBL JOIN at_kd USING (c) WHERE at_kd.x < 15;',
     '14|14'),
    ('a filter that raises an error is not run early when no row reaches it',
     'SET plan_cache_mode = force_generic_plan; PREPARE p (int) AS SELECT count(*) FROM TBL WHERE'
     ' id < 0 AND c = at_boom($1); EXECUTE p (1);',
     '0|0'),
]
# label, query, the answer
COMPOSITE_ONE = [
    ('ORDER BY on a table sorted before an attribute was dropped gives the first rows',
     "SELECT string_agg(s.c::text, '') FROM (SELECT c FROM at_ks ORDER BY at_ks.c LIMIT 3) s;",
     '(0)(1)(2)'),
    ('approx_count_distinct does not count a value twice after an attribute is added to its type',
     'SELECT pgcolumnar.approx_count_distinct(c) BETWEEN 450 AND 550 FROM at_kk;',
     'True'),
    ('column_extent gives no bound for a composite column, and still gives one for an integer',
     "SELECT (SELECT count(*) FROM pgcolumnar.column_extent('at_kc', 'c')) || '|' || (SELECT "
     "minimum || '-' || maximum FROM pgcolumnar.column_extent('at_kc', 'id'));",
     '0|1-6000'),
]
ARRAY_PUSHDOWN = "a filter on an array without a composite is still pushed down"


def _last(dsn, sql):
    """The last statement's answer of several run on one connection, as psql -c prints it."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            cur = conn.execute(sql.encode())
            while cur.nextset():
                pass
            row = cur.fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return "" if row is None or row[0] is None else str(row[0])


def _plan(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            return "\n".join(r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF) {sql}"))
    except psycopg.Error as exc:
        return query_error(_message(exc))


@pytest.fixture(scope="module")
def act(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {label: (_conv(dsn, typ, expr, clause), _want(dsn, clause))
             for label, typ, expr, clause in CONV}

        # the shape must survive too
        _run(dsn, f"DROP TABLE IF EXISTS at_ix; CREATE TABLE at_ix (id int, v int) USING pgcolumnar; "
                  f"INSERT INTO at_ix SELECT g, g * 2 FROM generate_series(1, {ROWS}) g; "
                  "CREATE INDEX at_ix_i ON at_ix (id);")
        _run(dsn, "ALTER TABLE at_ix ALTER COLUMN v TYPE bigint;")
        r["ix type"] = _value(dsn, "SELECT atttypid::regtype::text FROM pg_attribute "
                                   "WHERE attrelid = 'at_ix'::regclass AND attname = 'v'")
        r["ix probe"] = _via_index(dsn, f"SELECT v FROM at_ix WHERE id = {ROWS // 2}")
        r["ix every"] = _via_index(dsn, f"SELECT count(*) FROM at_ix WHERE id BETWEEN 1 AND {ROWS}")
        r["ix sum"] = _num(dsn, "SELECT sum(v) FROM at_ix")
        r["ix want"] = _num(dsn, f"SELECT sum(g * 2)::bigint FROM generate_series(1, {ROWS}) g")
        r["ix count"] = _value(dsn, "SELECT count(*) FROM at_ix")

        # a column with nulls
        _run(dsn, "DROP TABLE IF EXISTS at_n; DROP TABLE IF EXISTS at_nh; "
                  "CREATE TABLE at_n (id int, v int) USING pgcolumnar; "
                  "INSERT INTO at_n SELECT g, CASE WHEN g % 3 = 0 THEN NULL ELSE g END "
                  f"FROM generate_series(1, {ROWS}) g;")
        _run(dsn, "CREATE TABLE at_nh (id int, v int); "
                  "INSERT INTO at_nh SELECT g, CASE WHEN g % 3 = 0 THEN NULL ELSE g END "
                  f"FROM generate_series(1, {ROWS}) g;")
        _run(dsn, "ALTER TABLE at_n ALTER COLUMN v TYPE bigint;")
        _run(dsn, "ALTER TABLE at_nh ALTER COLUMN v TYPE bigint;")
        r["n type"] = _value(dsn, "SELECT atttypid::regtype::text FROM pg_attribute "
                                  "WHERE attrelid = 'at_n'::regclass AND attname = 'v'")
        mismatch = _num(dsn, "SELECT count(*) FROM at_n a JOIN at_nh b USING (id) WHERE a.v IS DISTINCT FROM b.v")
        r["n rows"] = f"{_part(mismatch)}/{_part(_num(dsn, 'SELECT count(*) FROM at_n'))}"

        # an INSERT after the rewrite, in the same transaction (#2067)
        for label, between in SAME_XACT:
            r[label] = _same_xact(dsn, between)

        # a type or collation change without a rewrite, in the same transaction (#2067)
        r[OID_CASE[0]] = _same_desc(dsn, *OID_CASE[1:8])
        icu = _value(dsn, "SELECT count(*) FROM pg_collation WHERE collname = 'und-x-icu'")
        r[COLL_CASE[0]] = _same_desc(dsn, *COLL_CASE[1:8]) if icu == "1" else None

        # a composite type that changes under its columns (#2631)
        for sql in COMPOSITE_SETUP:
            _run(dsn, sql)
        for label, sql, _ in COMPOSITE_BOTH:
            r[label] = f"{_last(dsn, sql.replace('TBL', 'at_kc'))}|{_last(dsn, sql.replace('TBL', 'at_kh'))}"
        for label, sql, _ in COMPOSITE_ONE:
            r[label] = _last(dsn, sql)
        r[ARRAY_PUSHDOWN] = _plan(dsn, "SELECT id FROM at_kc WHERE p = ARRAY[5]")

        # the crash, deliberately last
        label, typ, expr, clause = CRASH
        r[label] = (_conv(dsn, typ, expr, clause), _want(dsn, clause))

        # the by-reference to by-value crash of #2067, after the other crash for
        # the same reason: it takes the cluster down
        _run(dsn, "DROP TABLE IF EXISTS at_s; CREATE TABLE at_s (id int, v text) USING pgcolumnar;")
        _run(dsn, "BEGIN; INSERT INTO at_s VALUES (1, '5'); "
                  "ALTER TABLE at_s ALTER COLUMN v TYPE int8 USING v::int8; "
                  "INSERT INTO at_s VALUES (2, 7); COMMIT;")
        r["by-value after text"] = _value(
            dsn, "SELECT string_agg(id || ':' || v, ',' ORDER BY id) FROM at_s")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_int_to_bigint(act, expect):
    expect.text(*act["int to bigint"], "int to bigint")


def test_bigint_to_int(act, expect):
    expect.text(*act["bigint to int"], "bigint to int")


def test_smallint_to_int(act, expect):
    expect.text(*act["smallint to int"], "smallint to int")


def test_int_to_smallint(act, expect):
    expect.text(*act["int to smallint"], "int to smallint")


def test_float4_to_float8(act, expect):
    expect.text(*act["float4 to float8"], "float4 to float8")


def test_float8_to_float4(act, expect):
    expect.text(*act["float8 to float4"], "float8 to float4")


def test_date_to_timestamp(act, expect):
    expect.text(*act["date to timestamp"], "date to timestamp")


def test_int_to_numeric(act, expect):
    expect.text(*act["int to numeric"], "int to numeric")


def test_int_to_text(act, expect):
    expect.text(*act["int to text"], "int to text")


def test_bool_to_int(act, expect):
    expect.text(*act["bool to int"], "bool to int")


def test_numeric_to_text(act, expect):
    expect.text(*act["numeric to text"], "numeric to text")


def test_text_to_varchar_64(act, expect):
    expect.text(*act["text to varchar(64)"], "text to varchar(64)")


def test_text_to_bytea(act, expect):
    expect.text(*act["text to bytea"], "text to bytea")


def test_text_rewritten_by_using(act, expect):
    expect.text(*act["text rewritten by USING"], "text rewritten by USING")


def test_the_column_really_is_bigint_now(act, expect):
    expect.text(act["ix type"], "bigint", "the column really is bigint now")


def test_an_index_scan_still_finds_a_row_after_the_rewrite(act, expect):
    expect.text(act["ix probe"], f"{ROWS} via at_ix_i", "an index scan still finds a row after the rewrite")


def test_an_index_scan_finds_every_row_after_the_rewrite(act, expect):
    expect.text(act["ix every"], f"{ROWS} via at_ix_i", "an index scan finds every row after the rewrite")


def test_the_aggregate_over_the_converted_column_is_right(act, expect):
    expect.num(act["ix sum"], act["ix want"], "the aggregate over the converted column is right")


def test_every_row_survived_the_rewrite(act, expect):
    expect.text(act["ix count"], str(ROWS), "every row survived the rewrite")


def test_the_nullable_column_really_is_bigint_now(act, expect):
    expect.text(act["n type"], "bigint", "the nullable column really is bigint now")


def test_nulls_stay_on_the_same_rows_through_a_conversion(act, expect):
    expect.text(act["n rows"], f"0/{ROWS}", "nulls stay on the same rows through a conversion")


def test_text_to_int_the_crash(act, expect):
    expect.text(*act["text to int (the crash)"], "text to int (the crash)")


def test_rows_inserted_after_a_type_change_in_the_same_transaction_survive_commit(act, expect):
    expect.text(act["rows inserted after a type change in the same transaction survive COMMIT"], "200|1|200",
                "rows inserted after a type change in the same transaction survive COMMIT")


def test_rows_inserted_after_a_same_type_rewrite_in_the_same_transaction_survive_commit(act, expect):
    expect.text(act["rows inserted after a same-type rewrite in the same transaction survive COMMIT"], "200|1|200",
                "rows inserted after a same-type rewrite in the same transaction survive COMMIT")


def test_rows_inserted_after_a_rewrite_released_from_a_savepoint_survive_commit(act, expect):
    expect.text(act["rows inserted after a rewrite released from a savepoint survive COMMIT"], "200|1|200",
                "rows inserted after a rewrite released from a savepoint survive COMMIT")


def test_rows_inserted_after_a_rewrite_rolled_back_to_a_savepoint_survive_commit(act, expect):
    expect.text(act["rows inserted after a rewrite rolled back to a savepoint survive COMMIT"], "200|1|200",
                "rows inserted after a rewrite rolled back to a savepoint survive COMMIT")


def test_a_by_value_row_inserted_after_text_becomes_int8_in_the_same_transaction_is_kept(act, expect):
    expect.text(act["by-value after text"], "1:5,2:7",
                "a by-value row inserted after text becomes int8 in the same transaction is kept")


def test_a_filtered_read_finds_a_row_inserted_after_int4_becomes_oid_in_the_same_transaction(act, expect):
    expect.text(act["a filtered read finds a row inserted after int4 becomes oid in the same transaction"],
                "true|1|1",
                "a filtered read finds a row inserted after int4 becomes oid in the same transaction")


def test_a_filtered_read_finds_a_row_inserted_after_a_collation_change_in_the_same_transaction(act, expect):
    got = act["a filtered read finds a row inserted after a collation change in the same transaction"]
    if got is None:
        expect.cannot_run("MISSING_DEPENDENCY", "this server has no ICU collation und-x-icu",
                          name="a filtered read finds a row inserted after a collation change in the same transaction")
        return
    expect.text(got, "true|B|B",
                "a filtered read finds a row inserted after a collation change in the same transaction")


def test_an_equality_search_finds_its_row_after_an_attribute_is_added_to_a_composite_type(act, expect):
    expect.text(act["an equality search finds its row after an attribute is added to a composite type"],
                "1|1",
                "an equality search finds its row after an attribute is added to a composite type")


def test_an_equality_search_finds_its_row_after_a_column_is_added_to_the_table_whose_row_type_it_is(act, expect):
    expect.text(act["an equality search finds its row after a column is added to the table whose row type it is"],
                "1|1",
                "an equality search finds its row after a column is added to the table whose row type it is")


def test_a_range_search_finds_its_rows_after_an_attribute_is_dropped_from_a_composite_type(act, expect):
    expect.text(act["a range search finds its rows after an attribute is dropped from a composite type"],
                "10|10",
                "a range search finds its rows after an attribute is dropped from a composite type")


def test_a_delete_finds_its_row_after_an_attribute_is_added_to_a_composite_type(act, expect):
    expect.text(act["a DELETE finds its row after an attribute is added to a composite type"],
                "5999|5999",
                "a DELETE finds its row after an attribute is added to a composite type")


def test_a_domain_over_a_changed_composite_type_finds_its_row(act, expect):
    expect.text(act["a domain over a changed composite type finds its row"],
                "1|1",
                "a domain over a changed composite type finds its row")


def test_a_composite_that_contains_a_changed_composite_type_finds_its_row(act, expect):
    expect.text(act["a composite that contains a changed composite type finds its row"],
                "1|1",
                "a composite that contains a changed composite type finds its row")


def test_an_array_of_a_changed_composite_type_finds_its_row(act, expect):
    expect.text(act["an array of a changed composite type finds its row"],
                "1|1",
                "an array of a changed composite type finds its row")


def test_a_range_over_a_changed_composite_type_finds_its_rows(act, expect):
    expect.text(act["a range over a changed composite type finds its rows"],
                "11|11",
                "a range over a changed composite type finds its rows")


def test_a_multirange_over_a_changed_composite_type_finds_its_row(act, expect):
    expect.text(act["a multirange over a changed composite type finds its row"],
                "1|1",
                "a multirange over a changed composite type finds its row")


def test_an_any_list_finds_its_rows_after_an_attribute_is_dropped_from_a_composite_type(act, expect):
    expect.text(act["an = ANY list finds its rows after an attribute is dropped from a composite type"],
                "2|2",
                "an = ANY list finds its rows after an attribute is dropped from a composite type")


def test_min_and_max_are_right_after_an_attribute_is_dropped_from_a_composite_type(act, expect):
    expect.text(act["min and max are right after an attribute is dropped from a composite type"],
                "{(0)}{(5999)}|{(0)}{(5999)}",
                "min and max are right after an attribute is dropped from a composite type")


def test_a_join_finds_its_rows_after_an_attribute_is_dropped_from_a_composite_type(act, expect):
    expect.text(act["a join finds its rows after an attribute is dropped from a composite type"],
                "14|14",
                "a join finds its rows after an attribute is dropped from a composite type")


def test_a_filter_that_raises_an_error_is_not_run_early_when_no_row_reaches_it(act, expect):
    expect.text(act["a filter that raises an error is not run early when no row reaches it"],
                "0|0",
                "a filter that raises an error is not run early when no row reaches it")


def test_order_by_on_a_table_sorted_before_an_attribute_was_dropped_gives_the_first_rows(act, expect):
    expect.text(act["ORDER BY on a table sorted before an attribute was dropped gives the first rows"],
                "(0)(1)(2)",
                "ORDER BY on a table sorted before an attribute was dropped gives the first rows")


def test_approx_count_distinct_does_not_count_a_value_twice_after_an_attribute_is_added_to_its_type(act, expect):
    expect.text(act["approx_count_distinct does not count a value twice after an attribute is added to its type"],
                "True",
                "approx_count_distinct does not count a value twice after an attribute is added to its type")


def test_column_extent_gives_no_bound_for_a_composite_column_and_still_gives_one_for_an_integer(act, expect):
    expect.text(act["column_extent gives no bound for a composite column, and still gives one for an integer"],
                "0|1-6000",
                "column_extent gives no bound for a composite column, and still gives one for an integer")


def test_a_filter_on_an_array_without_a_composite_is_still_pushed_down(act, expect):
    expect.text(str("Pushed-Down Filters: 1" in act[ARRAY_PUSHDOWN]), "True",
                "a filter on an array without a composite is still pushed down")
