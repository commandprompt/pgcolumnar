"""A column type whose hash or comparison function runs a query (#2486). The pytest
twin of `test/hash_fn_query.sh`, every check by the shell's name.

The writer calls the column type's own support functions while it buffers a row:
the hash proc for the per-chunk bloom, the btree comparison proc for the chunk's
min/max, and the flush calls the comparison too. One that runs a query ends a nested
statement, whose ExecutorEnd flushed the buffer the row was half-way into: a release
build died with signal 11, an assert build spun and ignored cancel, and a comparison
proc made the nested flush write the row group twice (duplicate column_chunk_pkey).

Heap is the oracle, indexed with the same opclass so that it calls the SAME function
at the same point of its insert. Each arm runs on the columnar table and on its heap
twin; both statements must succeed, the rows must match, and the server log must show
no backend terminated by signal and no TRAP. Five types: perform (plpgsql PERFORM 1),
subq (a SQL function with a subquery), self (reads the very columnar table being
written), exc (catches an error in an EXCEPTION block, a subtransaction aborted inside
the write, then runs PERFORM 1) and cmp (a btree comparison proc running PERFORM 1); and wait, whose hash
sleeps, for the cancellation arm.

An unfixed assert build spins inside the write and ignores cancel, so every statement
runs under a watchdog that SIGKILLs its backend after HQ_WAIT seconds and waits for
the crash restart: a red run reports instead of hanging.
"""
import os
import signal
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

HQ_WAIT = 30
TYPES = ["perform", "subq", "self", "exc", "cmp"]
HASH_BODIES = {
    "perform": "CREATE FUNCTION perform_h(perform_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS "
               "$$BEGIN PERFORM 1; RETURN hashint4($1.a); END$$",
    "subq": "CREATE FUNCTION subq_h(subq_t) RETURNS int LANGUAGE sql IMMUTABLE AS "
            "$$SELECT hashint4((SELECT $1.a))$$",
    # the count is read and dropped: the hash must stay a function of the value.
    # Schema-qualified: VACUUM FULL runs an index's support functions under a
    # search_path of pg_catalog alone.
    "self": "CREATE FUNCTION self_h(self_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS "
            "$$BEGIN PERFORM count(*) FROM public.self_c; RETURN hashint4($1.a); END$$",
    # aborts a subtransaction of its own inside the write, then runs a query in the
    # write's: the buffer must still count as mid-row after the inner abort
    "exc": "CREATE FUNCTION exc_h(exc_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS "
           "$$BEGIN BEGIN PERFORM 1 / 0; EXCEPTION WHEN division_by_zero THEN NULL; END; "
           "PERFORM 1; RETURN hashint4($1.a); END$$",
    "wait": "CREATE FUNCTION wait_h(wait_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS "
            "$$BEGIN PERFORM pg_sleep(0.05); RETURN hashint4($1.a); END$$",
}
COPYROWS = "".join(f"({i})\t{i}\n" for i in range(3001, 3041))

# (arm, statements); %T is the table, %Y the type. The maintenance verbs run on the
# columnar table only and divide by zero unless they rewrote a row group.
ARMS = [
    ("a single-row INSERT", ["INSERT INTO %T VALUES (ROW(1), 1)"]),
    ("a second single-row INSERT", ["INSERT INTO %T VALUES (ROW(2), 2)"]),
    ("a 20-row INSERT", ["INSERT INTO %T SELECT ROW(g)::%Y, g FROM generate_series(3, 22) g"]),
    # the three groups so far hold 1, 1 and 20 rows: under the table's 1000-row limit
    # a min_fill of 0.021 makes each a candidate and their 22 rows a run
    ("merge_small_groups",
     ["SELECT CASE WHEN '%T' LIKE '%_c' THEN 1 / (pgcolumnar.merge_small_groups('%T', 0.021) > 0)::int END"]),
    # 100-row chunk groups and 1000-row row groups: 25 chunk groups, two row-group
    # flushes from inside the statement
    ("an INSERT crossing chunk-group and row-group flushes",
     ["SET pgcolumnar.chunk_group_row_limit = 100", "SET pgcolumnar.stripe_row_limit = 1000",
      "INSERT INTO %T SELECT ROW(g)::%Y, g FROM generate_series(101, 2600) g"]),
    ("COPY", ["COPY %T FROM STDIN"]),
    ("UPDATE", ["UPDATE %T SET id = id + 100000 WHERE id % 7 = 0"]),
    ("a DELETE then compact_rewrite",
     ["DELETE FROM %T WHERE id % 3 = 0",
      "SELECT CASE WHEN '%T' LIKE '%_c' THEN 1 / (pgcolumnar.compact_rewrite('%T', 0.0) > 0)::int END"]),
    ("VACUUM FULL", ["VACUUM FULL %T"]),
    ("a read back by equality", ["SELECT count(*) FROM %T WHERE k = ROW(17)::%Y"]),
]
ROWS = ("SELECT count(*) || ':' || md5(coalesce(string_agg((k).a || '/' || id, ',' "
        "ORDER BY id, (k).a), '')) FROM {}")

# A comparison function that changes tables while a flush calls it. The flush at a
# statement's end, and at commit, has no executor that holds the table open. fl_cmp
# runs fl.act1 at the first comparison after the trigger set the step to 1, and
# fl.act2 at the first after a 2. The step is set by an assignment: the end of a
# nested query would flush the other buffers first. The statement's end leaves nothing
# for the commit to flush, so fl.act2 must not run.
FLUSH_SETUP = r"""
CREATE TYPE fl_t AS (v int);
CREATE FUNCTION fl_cmp(fl_t, fl_t) RETURNS int LANGUAGE plpgsql AS $$
DECLARE s text := current_setting('fl.step', true); act text;
BEGIN
	IF s IN ('1', '2') THEN
		s := set_config('fl.step', CASE s WHEN '1' THEN 'wait' ELSE 'done' END, false);
		act := current_setting(CASE s WHEN 'wait' THEN 'fl.act1' ELSE 'fl.act2' END);
		IF act <> '' THEN EXECUTE act; END IF;
	END IF;
	RETURN btint4cmp(($1).v, ($2).v);
END $$;
CREATE FUNCTION fl_lt(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT ($1).v < ($2).v';
CREATE FUNCTION fl_le(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT ($1).v <= ($2).v';
CREATE FUNCTION fl_eq(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT ($1).v = ($2).v';
CREATE FUNCTION fl_ge(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT ($1).v >= ($2).v';
CREATE FUNCTION fl_gt(fl_t, fl_t) RETURNS bool LANGUAGE sql AS 'SELECT ($1).v > ($2).v';
CREATE OPERATOR <<< (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_lt);
CREATE OPERATOR <<= (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_le);
CREATE OPERATOR === (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_eq);
CREATE OPERATOR >>= (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_ge);
CREATE OPERATOR >>> (LEFTARG = fl_t, RIGHTARG = fl_t, FUNCTION = fl_gt);
CREATE OPERATOR CLASS fl_btree DEFAULT FOR TYPE fl_t USING btree AS OPERATOR 1 <<<, OPERATOR 2 <<=, OPERATOR 3 ===, OPERATOR 4 >>=, OPERATOR 5 >>>, FUNCTION 1 fl_cmp(fl_t, fl_t);
CREATE FUNCTION fl_arm() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE s text; BEGIN s := set_config('fl.step', '1', false); RETURN NULL; END $$;
CREATE TABLE fl_u (i int) USING pgcolumnar;
CREATE TABLE fl_s1 (i int) USING pgcolumnar;
CREATE TABLE fl_s2 (i int) USING pgcolumnar;
CREATE TABLE fl_c (k int, c fl_t) PARTITION BY LIST (k);
CREATE TABLE fl_c1 PARTITION OF fl_c FOR VALUES IN (1) USING pgcolumnar;
CREATE TABLE fl_c2 PARTITION OF fl_c FOR VALUES IN (2) USING pgcolumnar;
CREATE TABLE fl_c3 PARTITION OF fl_c FOR VALUES IN (3) USING pgcolumnar;
SELECT pgcolumnar.set_options('fl_c1', chunk_group_row_limit => 1000);
SELECT pgcolumnar.set_options('fl_c2', chunk_group_row_limit => 1000);
SELECT pgcolumnar.set_options('fl_c3', chunk_group_row_limit => 1000);
CREATE TRIGGER fl_arm AFTER INSERT ON fl_c FOR EACH STATEMENT EXECUTE FUNCTION fl_arm();
CREATE TABLE fl_h (k int, c fl_t) PARTITION BY LIST (k);
CREATE TABLE fl_h1 PARTITION OF fl_h FOR VALUES IN (1);
CREATE TABLE fl_h2 PARTITION OF fl_h FOR VALUES IN (2);
CREATE TABLE fl_h3 PARTITION OF fl_h FOR VALUES IN (3);
CREATE INDEX ON fl_h USING btree (c);
"""
FLUSH_INSERT = "INSERT INTO fl_%s SELECT g %% 3 + 1, ROW(g)::fl_t FROM generate_series(1, 9000) g"
FLUSH_ROWS = ("SELECT concat_ws(',', (SELECT count(*) FROM fl_{0}1), (SELECT count(*) FROM fl_{0}2), "
              "(SELECT count(*) FROM fl_{0}3))")


def _await_server(dsn):
    """After a crash the server restarts: wait until it accepts a query again."""
    for _ in range(100):
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as c:
                c.execute("SELECT 1")
                return
        except psycopg.Error:
            time.sleep(0.3)


def _run(dsn, stmts, copy_data=None):
    """-> "ok", or "SQLSTATE message" of the first error, or "(timed out)"."""
    out = "ok"
    timer = None
    killed = []
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            pid = c.info.backend_pid

            def _kill():
                killed.append(pid)
                try:
                    os.kill(pid, signal.SIGKILL)
                except OSError:
                    pass
            timer = threading.Timer(HQ_WAIT, _kill)
            timer.start()
            for s in stmts:
                if s.startswith("COPY"):
                    with c.cursor().copy(s) as cp:
                        cp.write(copy_data)
                else:
                    c.execute(s)
    except psycopg.Error as exc:
        out = f"{exc.sqlstate} {exc.diag.message_primary}" if exc.sqlstate else \
            f"(connection lost) {str(exc).strip().splitlines()[0] if str(exc).strip() else ''}"
    finally:
        if timer is not None:
            timer.cancel()
    _await_server(dsn)
    return "(timed out)" if killed else out


def _one(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            return str(c.execute(sql).fetchone()[0])
    except psycopg.Error as exc:
        return query_error(exc.diag.message_primary)


def _flush_bytes(dsn, n):
    """-> (failures, bytes in write buffers) after n blocks whose flush fails, in one transaction.
    The abort unwinds a flush that has begun: its buffer was still marked busy, and a busy
    buffer keeps its memory. 25 such blocks kept 69 MB (#2700 review)."""
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("CREATE TABLE fl_m (id int, c fl_t) USING pgcolumnar")
        c.execute("SELECT pgcolumnar.set_options('fl_m', chunk_group_row_limit => 1000)")
        c.execute("SELECT pgcolumnar.add_projection('fl_m', 'p1', ARRAY['id'], ARRAY['id'])")
        c.execute("CREATE TRIGGER fl_arm AFTER INSERT ON fl_m FOR EACH STATEMENT EXECUTE FUNCTION fl_arm()")
        c.execute("SET fl.act1 = 'SELECT 1/0'")
        with c.transaction(force_rollback=True):
            c.execute(f"""DO $$ DECLARE f int := 0; BEGIN FOR i IN 1..{n} LOOP
                    BEGIN INSERT INTO fl_m SELECT g, ROW(g)::fl_t FROM generate_series(1, 3000) g;
                    EXCEPTION WHEN division_by_zero THEN f := f + 1; END;
                END LOOP; PERFORM set_config('fl.failed', f::text, false); END $$""")
            got = c.execute("SELECT current_setting('fl.failed')::int, sum(total_bytes)::bigint "
                            "FROM pg_backend_memory_contexts WHERE name ~ '^columnar (write|stripe|proj)'").fetchone()
        c.execute("DROP TABLE fl_m")
    return got


@pytest.fixture(scope="module")
def hq(pgc_cluster):
    db = "pgc_hash_fn_query"
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {db}")
    dsn = pgc_cluster.dsn(dbname=db)
    log = pgc_cluster.datadir / "server.log"

    def crashes():
        try:
            t = log.read_text(errors="replace")
        except OSError:
            return "(server log unreadable)"
        return t.count("terminated by signal") + t.count("TRAP:")

    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION pgcolumnar")
            for t in ["perform", "subq", "self", "exc", "wait"]:
                c.execute(f"CREATE TYPE {t}_t AS (a int)")
                c.execute(f"CREATE FUNCTION {t}_eq({t}_t, {t}_t) RETURNS bool LANGUAGE sql IMMUTABLE "
                          f"AS $$SELECT $1.a = $2.a$$")
                c.execute(f"CREATE OPERATOR === (leftarg = {t}_t, rightarg = {t}_t, function = {t}_eq)")
                c.execute(HASH_BODIES[t])
                c.execute(f"CREATE OPERATOR CLASS {t}_hash DEFAULT FOR TYPE {t}_t USING hash AS "
                          f"OPERATOR 1 ===, FUNCTION 1 {t}_h({t}_t)")
            # cmp: a btree opclass whose comparison proc runs a query
            c.execute("CREATE TYPE cmp_t AS (a int)")
            c.execute("CREATE FUNCTION cmp_c(cmp_t, cmp_t) RETURNS int LANGUAGE plpgsql IMMUTABLE AS "
                      "$$BEGIN PERFORM 1; RETURN btint4cmp($1.a, $2.a); END$$")
            for fn, op in [("lt", "<"), ("le", "<="), ("eq", "="), ("ge", ">="), ("gt", ">")]:
                c.execute(f"CREATE FUNCTION cmp_{fn}(cmp_t, cmp_t) RETURNS bool LANGUAGE sql IMMUTABLE "
                          f"AS $$SELECT $1.a {op} $2.a$$")
            for sym, fn in [("<<<", "lt"), ("<<=", "le"), ("===", "eq"), (">>=", "ge"), (">>>", "gt")]:
                c.execute(f"CREATE OPERATOR {sym} (leftarg = cmp_t, rightarg = cmp_t, function = cmp_{fn})")
            c.execute("CREATE OPERATOR CLASS cmp_btree DEFAULT FOR TYPE cmp_t USING btree AS "
                      "OPERATOR 1 <<<, OPERATOR 2 <<=, OPERATOR 3 ===, OPERATOR 4 >>=, OPERATOR 5 >>>, "
                      "FUNCTION 1 cmp_c(cmp_t, cmp_t)")
            for t in TYPES + ["wait"]:
                c.execute(f"CREATE TABLE {t}_c (k {t}_t, id int) USING pgcolumnar")
                c.execute(f"SELECT pgcolumnar.set_options('{t}_c', stripe_row_limit => 1000)")
                c.execute(f"CREATE TABLE {t}_h (k {t}_t, id int)")
                c.execute(f"CREATE INDEX ON {t}_h USING {'btree' if t == 'cmp' else 'hash'} (k)")

        # Every arm in the shell's order, since each builds on the rows before it.
        results = {}
        crash0 = crashes()
        for t in TYPES:
            for arm, stmts in ARMS:
                sides = []
                for tbl in (f"{t}_c", f"{t}_h"):
                    sql = [s.replace("%Y", f"{t}_t").replace("%T", tbl) for s in stmts]
                    sides.append(_run(dsn, sql, COPYROWS))
                now = crashes()
                delta = now - crash0 if isinstance(now, int) and isinstance(crash0, int) else now
                crash0 = now
                results[(t, arm)] = {
                    "outcome": f"{sides[0]} / {sides[1]}",
                    "rows": (_one(dsn, ROWS.format(f"{t}_c")), _one(dsn, ROWS.format(f"{t}_h"))),
                    "crashes": delta,
                }
        bloom = {t: _one(dsn, "SELECT count(*) > 0 FROM pgcolumnar.bloom WHERE storage_id = "
                              f"pgcolumnar.get_storage_id('{t}_c') AND column_index = 0")
                 for t in ["perform", "subq", "self", "exc"]}

        # a support function that writes to its own table (see the shell twin)
        for w in ("ww", "wx"):
            ins = (f"EXECUTE format('INSERT INTO public.{w}_%s VALUES (ROW(%s, ''n'')::{w}_t, %s)', "
                   "($1).am, -($1).a, -($1).a);")
            if w == "wx":
                ins = f"BEGIN {ins} EXCEPTION WHEN division_by_zero THEN NULL; END;"
            _run(dsn, [
                f"CREATE TYPE {w}_t AS (a int, am text)",
                f"CREATE FUNCTION {w}_eq({w}_t, {w}_t) RETURNS bool LANGUAGE sql IMMUTABLE AS $$SELECT $1.a = $2.a$$",
                f"CREATE OPERATOR === (LEFTARG = {w}_t, RIGHTARG = {w}_t, FUNCTION = {w}_eq)",
                f"CREATE FUNCTION {w}_h({w}_t) RETURNS int LANGUAGE plpgsql VOLATILE AS $$BEGIN "
                f"IF ($1).am IN ('c', 'h') THEN {ins} END IF; RETURN hashint4(($1).a); END$$",
                f"CREATE OPERATOR CLASS {w}_hash_ops DEFAULT FOR TYPE {w}_t USING hash AS "
                f"OPERATOR 1 ===, FUNCTION 1 {w}_h({w}_t)",
                f"CREATE TABLE {w}_c (k {w}_t, id int) USING pgcolumnar",
                f"CREATE TABLE {w}_h (k {w}_t, id int)",
                f"CREATE INDEX ON {w}_h USING hash (k)",
            ])
        write = {}
        for w in ("ww", "wx"):
            for side in ("c", "h"):
                write[f"{w}_{side}"] = _run(dsn, [f"INSERT INTO {w}_{side} SELECT ROW(g, '{side}')::{w}_t, g "
                                                   "FROM generate_series(1, 3) g"])
        write["volatile"] = _one(dsn, "SELECT string_agg(proname || '=' || provolatile::text, ',' ORDER BY proname) "
                                      "FROM pg_proc WHERE proname IN ('ww_h', 'wx_h')")
        write["ww_c rows"] = _one(dsn, "SELECT count(*) FROM ww_c")
        write["ww_h rows"] = _one(dsn, "SELECT count(*) FROM ww_h")
        write["wx_c ids"] = _one(dsn, "SELECT string_agg(id::text, ',' ORDER BY id) FROM wx_c")
        write["wx_h ids"] = _one(dsn, "SELECT string_agg(id::text, ',' ORDER BY id) FROM wx_h")
        now = crashes()
        write["crashes"] = now - crash0 if isinstance(now, int) and isinstance(crash0, int) else now
        crash0 = now

        # what a read inside the write sees: a documented limit (see the shell twin)
        _run(dsn, [
            "CREATE TABLE seen_log (am text, id int, n bigint)",
            "CREATE TYPE seen_t AS (a int, am text)",
            "CREATE FUNCTION seen_eq(seen_t, seen_t) RETURNS bool LANGUAGE sql IMMUTABLE AS $$SELECT $1.a = $2.a$$",
            "CREATE OPERATOR === (LEFTARG = seen_t, RIGHTARG = seen_t, FUNCTION = seen_eq)",
            "CREATE FUNCTION seen_h(seen_t) RETURNS int LANGUAGE plpgsql AS $$ "
            "DECLARE n bigint; BEGIN "
            "IF ($1).am = 'c' THEN SELECT count(*) INTO n FROM public.seen_c; "
            "ELSE SELECT count(*) INTO n FROM public.seen_h; END IF; "
            "INSERT INTO public.seen_log VALUES (($1).am, ($1).a, n); "
            "RETURN hashint4(($1).a); END $$",
            "CREATE OPERATOR CLASS seen_hash_ops DEFAULT FOR TYPE seen_t USING hash AS "
            "OPERATOR 1 ===, FUNCTION 1 seen_h(seen_t)",
            "CREATE TABLE seen_c (k seen_t, id int) USING pgcolumnar",
            "CREATE TABLE seen_h (k seen_t, id int)",
            "CREATE INDEX ON seen_h USING hash (k)",
        ])
        seen_c = _run(dsn, ["INSERT INTO seen_c SELECT ROW(g, 'c')::seen_t, g FROM generate_series(1, 6) g"])
        seen_h = _run(dsn, ["INSERT INTO seen_h SELECT ROW(g, 'h')::seen_t, g FROM generate_series(1, 6) g"])
        seen_ran = _one(dsn, "SELECT count(*) FILTER (WHERE am = 'c') || '|' || "
                             "count(*) FILTER (WHERE am = 'h') FROM seen_log")
        seen = {"premise": f"{seen_c}/{seen_h}/{seen_ran}",
                "seen": _one(dsn, "SELECT 'c=' || string_agg(n::text, ',' ORDER BY id) FILTER (WHERE am = 'c') "
                                  "|| ' h=' || string_agg(n::text, ',' ORDER BY id) FILTER (WHERE am = 'h') "
                                  "FROM seen_log")}

        # cancellation: 200 rows at 50 ms a row is 10 s; the timeout ends it in about one
        # ---- a comparison function that changes tables while a flush calls it
        flush = {}
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(FLUSH_SETUP)
        flush["two"] = _run(dsn, [
            "SET fl.act1 = 'TRUNCATE fl_s1, fl_s2'", "SET fl.act2 = 'TRUNCATE fl_u'", "BEGIN",
            "INSERT INTO fl_u VALUES (1)", "INSERT INTO fl_s1 VALUES (1)", "INSERT INTO fl_s2 VALUES (1)",
            FLUSH_INSERT % "c", "SET fl.step = '2'", "COMMIT"])
        flush["two rows"] = _one(dsn, FLUSH_ROWS.format("c")) + "/" + _one(
            dsn, "SELECT concat_ws(',', (SELECT count(*) FROM fl_s1), (SELECT count(*) FROM fl_u))")
        # the trigger arms the columnar side for the flush; heap compares in the insert
        arm = {"c": [], "h": ["SET fl.step = '1'"]}
        for side in "ch":
            got = []
            for act in ("TRUNCATE fl_%2", "ALTER TABLE fl_% ADD COLUMN z float8 DEFAULT random()",
                        "DROP TABLE fl_%2"):
                _run(dsn, [f"TRUNCATE fl_{side}"])
                got.append(_run(dsn, ["SET fl.act1 = '" + act.replace("%", side) + "'", *arm[side],
                                      FLUSH_INSERT % side]).split(" ")[0])
            flush[f"refused {side}"] = " ".join(got)
        # columnar only: heap calls the function under a page lock, where an EXCEPTION
        # block is not allowed, and an assertion build ends there
        _run(dsn, ["TRUNCATE fl_c"])
        flush["caught"] = _run(dsn, [
            "SET fl.act1 = 'DO $z$ BEGIN TRUNCATE fl_c2; EXCEPTION WHEN object_in_use THEN NULL; END $z$'",
            FLUSH_INSERT % "c"]) + " " + _one(dsn, FLUSH_ROWS.format("c"))
        flush["few"], flush["many"] = _flush_bytes(dsn, 5), _flush_bytes(dsn, 25)
        now = crashes()
        flush["crashes"] = now - crash0 if isinstance(now, int) and isinstance(crash0, int) else now
        crash0 = now

        started = time.monotonic()
        cancel = _run(dsn, ["SET statement_timeout = '1s'",
                            "INSERT INTO wait_c SELECT ROW(g)::wait_t, g FROM generate_series(1, 200) g"])
        elapsed = time.monotonic() - started
        after = _run(dsn, ["INSERT INTO wait_c VALUES (ROW(1), 1)"]) + "/" + \
            _one(dsn, "SELECT count(*) FROM wait_c")
        now = crashes()
        wait_crashes = now - crash0 if isinstance(now, int) and isinstance(crash0, int) else now
        yield {"results": results, "bloom": bloom, "cancel": cancel, "elapsed": elapsed,
               "after": after, "wait_crashes": wait_crashes, "seen": seen, "write": write,
               "flush": flush}
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


@pytest.mark.parametrize("t", TYPES)
@pytest.mark.parametrize("arm", [a for a, _ in ARMS])
def test_arm_matches_heap(hq, expect, t, arm):
    r = hq["results"][(t, arm)]
    expect.text(r["outcome"], "ok / ok", f"{t}: {arm}: the statement succeeds, as heap's does")
    expect.text(r["rows"][0], r["rows"][1], f"{t}: {arm}: the rows match heap's")
    expect.text(str(r["crashes"]), "0", f"{t}: {arm}: no backend terminated by signal and no TRAP")


@pytest.mark.parametrize("t", ["perform", "subq", "self", "exc"])
def test_the_column_carries_bloom_filters(hq, expect, t):
    expect.text(hq["bloom"][t], "True",
                f"premise: {t}: the columnar table's column carries bloom filters")


def test_a_statement_timeout_cancels_the_write(hq, expect):
    expect.text(hq["cancel"], "57014 canceling statement due to statement timeout",
                "wait: a statement_timeout cancels a write whose hash function runs a query")
    # the bound is at least the time taken: an upper bound on elapsed, in the layer's
    # one inequality, rather than a comparison collapsed into 0/1
    expect.at_least(10, round(hq["elapsed"], 3), "wait: the cancel lands within 10 seconds")
    expect.text(hq["after"], "ok/1", "wait: the table is writable and readable after the cancel")
    expect.text(str(hq["wait_crashes"]), "0", "wait: no backend terminated by signal and no TRAP")


def test_a_read_inside_the_write_misses_the_buffered_rows(hq, expect):
    expect.text(hq["seen"]["premise"], "ok/ok/6|6",
                "premise: seen: both inserts succeed and the hash function ran once a row on each side")
    expect.text(hq["seen"]["seen"], "c=0,0,0,0,0,0 h=1,2,3,4,5,6",
                "seen: a read inside a hash function sees none of its statement's buffered rows, "
                "where heap sees every row so far (documented limit)")


def test_a_support_function_that_writes_to_its_own_table(hq, expect):
    w = hq["write"]
    expect.text(w["volatile"], "ww_h=v,wx_h=v", "premise: write: both hash functions are VOLATILE")
    expect.text(w["ww_c"], '55000 cannot write to table "ww_c" from a function called while a row of it '
                           'is being written',
                "write: a hash function that inserts into its own columnar table is refused with 55000")
    expect.text(w["ww_c rows"], "0", "write: the refused statement leaves the columnar table empty")
    expect.text(f'{w["ww_h"]}/{w["ww_h rows"]}', "ok/6", "write: heap takes the same write through its hash index")
    expect.text(f'{w["wx_c"]}/{w["wx_h"]}', "ok/ok",
                "write: inside an EXCEPTION block the same write succeeds on columnar, as on heap")
    expect.text(w["wx_c ids"], w["wx_h ids"], "write: inside an EXCEPTION block the columnar rows match heap's")
    expect.text(str(w["crashes"]), "0", "write: no backend terminated by signal and no TRAP")


def test_a_failed_flush_keeps_no_memory(hq, expect):
    (failed_few, few), (failed_many, many) = hq["flush"]["few"], hq["flush"]["many"]
    assert failed_few == 5 and few > 0, f"no reading after 5 blocks: {failed_few} failed, {few} bytes"
    expect.text(f"{failed_many} {many}", f"25 {few}",
                "flush: 25 blocks whose flush fails keep as many bytes of write"
                " buffers as 5, on a table with a projection")


def test_a_comparison_function_that_changes_tables_during_the_flush(hq, expect):
    f = hq["flush"]
    expect.text(f'{f["two"]}/{f["two rows"]}', "ok/3000,3000,3000/0,1",
                "flush: a comparison function that truncates other tables during the fl"
                "ushes loses no row of the tables being written")
    expect.text(f'{f["refused c"]}/{f["refused h"]}', "55006 55006 55006/55006 55006 55006",
                "flush: TRUNCATE, ALTER TABLE and DROP TABLE of the table being flushed"
                " are refused with 55006, as in heap's write")
    expect.text(f["caught"], "ok 3000,3000,3000",
                "flush: where the function catches that refusal, every row is kept")
    expect.text(str(f["crashes"]), "0", "flush: no backend terminated by signal and no TRAP")
