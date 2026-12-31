"""A temp table ON COMMIT DELETE ROWS empties at every commit, as a heap one does
(#2496). The pytest twin of `test/on_commit_delete_rows.sh`, every check by the
shell's name.

Core empties such a table in PreCommit_on_commit_actions, by heap_truncate, which
calls our nontransactional truncate. Our XACT_EVENT_PRE_COMMIT callback runs just
before it and deletes and re-inserts column_extent rows, with no
CommandCounterIncrement after them. The truncate's scan still saw the rows that
callback had deleted, and deleting them again failed with XX000 "tuple already
updated by self". Every COMMIT after a write failed and took the transaction's
other writes with it. With that fixed, the rebuild of the table's indexes then
read under an unregistered snapshot, which an assert build trapped on.

Each arm runs in one session, on a pgcolumnar table and on a heap twin, and reports
the rows it read and the SQLSTATE of every error. Both must give the same answer,
which is also written out. The columnar arms then count the table's catalog rows
across commits, so a truncate that skips rows it cannot see shows up as a leak.
The server log must show no backend terminated by signal, no TRAP and no
"resource was not closed" warning.
"""
import time

import psycopg
import pytest

KEEP_TT = "SELECT (SELECT count(*) FROM keep)::text || '/' || (SELECT count(*) FROM tt)::text"
SID = "pgcolumnar.get_storage_id('tt')"

PGC_META = """CREATE OR REPLACE FUNCTION public.pgc_meta(sid bigint) RETURNS bigint LANGUAGE plpgsql AS $f$
DECLARE r record; n bigint := 0; c bigint;
BEGIN
    FOR r IN SELECT k.relname FROM pg_attribute a JOIN pg_class k ON k.oid = a.attrelid
             WHERE k.relnamespace = 'pgcolumnar'::regnamespace AND k.relkind = 'r'
               AND a.attname = 'storage_id' AND NOT a.attisdropped LOOP
        EXECUTE format('SELECT count(*) FROM pgcolumnar.%I WHERE $1 IS NULL OR storage_id = $1', r.relname)
            INTO c USING sid;
        n := n + c;
    END LOOP;
    RETURN n;
END $f$"""

# (name, want, script): one statement per line, a tab-led line continues the one
# above it, and @AM@ is the access method -- the shell's own form.
ARMS = [
    ("an autocommit INSERT commits and leaves the table empty", "0 err=none", """
CREATE TEMP TABLE tt (id int) USING @AM@ ON COMMIT DELETE ROWS
INSERT INTO tt VALUES (1)
SELECT count(*)::text FROM tt"""),
    ("a COMMIT keeps the other table's row and empties this one", "1,1/0 err=none", f"""
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int) USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt VALUES (1)
SELECT count(*)::text FROM tt
COMMIT
{KEEP_TT}"""),
    ("with a unique index: a COMMIT empties the table and its index", "1/0,1,0,1 err=none", f"""
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int, v text) USING @AM@ ON COMMIT DELETE ROWS
CREATE UNIQUE INDEX tt_id ON tt (id)
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt SELECT g, 'v' || g FROM generate_series(1, 100) g
COMMIT
{KEEP_TT}
SET enable_seqscan = off
SET enable_bitmapscan = off
BEGIN
INSERT INTO tt VALUES (5, 'again')
SELECT count(*)::text FROM tt WHERE id = 5
COMMIT
SELECT count(*)::text FROM tt WHERE id = 5
INSERT INTO tt VALUES (5, 'third')
BEGIN
INSERT INTO tt VALUES (6, 'x')
SELECT count(*)::text FROM tt WHERE id IN (5, 6)
ROLLBACK"""),
    ("with a savepoint rolled back and one released, a COMMIT empties the table",
     "1:3:4,1/0,0 err=none", f"""
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int) USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt VALUES (1)
SAVEPOINT s
INSERT INTO tt VALUES (2)
ROLLBACK TO SAVEPOINT s
INSERT INTO tt VALUES (3)
SAVEPOINT s2
INSERT INTO tt VALUES (4)
RELEASE SAVEPOINT s2
SELECT string_agg(id::text, ':' ORDER BY id) FROM tt
COMMIT
{KEEP_TT}
BEGIN
SAVEPOINT s
INSERT INTO tt VALUES (7)
ROLLBACK TO SAVEPOINT s
COMMIT
SELECT count(*)::text FROM tt"""),
    ("5000 rows in five row groups over seven types: a COMMIT empties the table",
     "5000,1/0,0 err=none", f"""
SET pgcolumnar.stripe_row_limit = 1000
SET pgcolumnar.chunk_group_row_limit = 100
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int, t text, ts timestamptz, n numeric, p point, j json, b bool)
\tUSING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt SELECT g, 't' || g, '2026-01-01'::timestamptz + g * interval '1 minute', g / 7.0,
\tpoint(g, g), json_build_object('g', g), g % 2 = 0 FROM generate_series(1, 5000) g
SELECT count(*)::text FROM tt
COMMIT
{KEEP_TT}
INSERT INTO tt SELECT g, 't' || g, now(), g, point(g, g), '{{}}', true FROM generate_series(1, 3000) g
SELECT count(*)::text FROM tt"""),
    ("an UPDATE and a DELETE before the COMMIT: it commits and empties the table",
     "90/10,1/0 err=none", f"""
CREATE TEMP TABLE keep (id int)
CREATE TEMP TABLE tt (id int, v text) USING @AM@ ON COMMIT DELETE ROWS
BEGIN
INSERT INTO keep VALUES (42)
INSERT INTO tt SELECT g, 'v' || g FROM generate_series(1, 100) g
UPDATE tt SET v = 'u' WHERE id <= 10
DELETE FROM tt WHERE id > 90
SELECT count(*)::text || '/' || (count(*) FILTER (WHERE v = 'u'))::text FROM tt
COMMIT
{KEEP_TT}"""),
    ("three transactions in turn each commit and leave the table empty",
     "2000,0,2000,0,2000,0 err=none", """
SET pgcolumnar.stripe_row_limit = 1000
CREATE TEMP TABLE tt (id int, t text) USING @AM@ ON COMMIT DELETE ROWS
""" + """BEGIN
INSERT INTO tt SELECT g, 't' || g FROM generate_series(1, 2000) g
SELECT count(*)::text FROM tt
COMMIT
SELECT count(*)::text FROM tt
""" * 3),
    ("an ON COMMIT DROP table is dropped at COMMIT, and the other row kept", "1,true err=none", """
CREATE TEMP TABLE keep (id int)
BEGIN
CREATE TEMP TABLE td (id int) USING @AM@ ON COMMIT DROP
INSERT INTO keep VALUES (42)
INSERT INTO td SELECT g FROM generate_series(1, 100) g
COMMIT
SELECT count(*)::text FROM keep
SELECT (to_regclass('pg_temp.td') IS NULL)::text"""),
    ("a plain temp table keeps its rows across commits", "150 err=none", """
CREATE TEMP TABLE tp (id int) USING @AM@
INSERT INTO tp SELECT g FROM generate_series(1, 100) g
BEGIN
INSERT INTO tp SELECT g FROM generate_series(1, 50) g
COMMIT
SELECT count(*)::text FROM tp"""),
]

# An emptied table does not hand out a row number twice (#2714). See the shell twin.
ARMS += [
    ("after a second TRUNCATE in a transaction, an UPDATE reads each row from its new row group",
     "1530/8625225 err=none", """
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 6499) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"""),
    ("after an UPDATE and a second TRUNCATE in a transaction, an UPDATE finds the new rows",
     "3/10003 err=none", """
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
UPDATE tt SET v = v + 1 WHERE id = 1
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 5001) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"""),
]
# an upsert reads the row that it met under SnapshotAny too (#2712)
ARMS.append(
    ("after a second TRUNCATE in a transaction, an upsert reads each row from its new row group",
     "6499/8625746 err=none", """
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int PRIMARY KEY, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 6499) g
INSERT INTO tt SELECT g, 0 FROM generate_series(1, 6000) g ON CONFLICT (id) DO UPDATE SET v = tt.v + 1
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"""))
# this one also fails if only the group numbers start again
ARMS.append(
    ("after an UPDATE of two rows and a second TRUNCATE, an UPDATE finds the rows of a new row group",
     "30/475 err=none", """
DROP TABLE IF EXISTS tt
CREATE TABLE tt (id int, v int) USING @AM@
BEGIN
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 2) g
UPDATE tt SET v = v + 1 WHERE id = 1
TRUNCATE tt
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT
DROP TABLE tt"""))
# run while another session holds a snapshot from before the COMMIT
HELD_ARM = ("while another session holds an older snapshot, an UPDATE after a COMMIT emptied the table reads each row from its new row group",
            "1530/8625225 err=none", """
CREATE TEMP TABLE tt (id int, v int) USING @AM@ ON COMMIT DELETE ROWS
INSERT INTO tt SELECT g, g FROM generate_series(1, 1500) g
BEGIN
INSERT INTO tt SELECT g, g FROM generate_series(1, 30) g
INSERT INTO tt SELECT g, g FROM generate_series(5000, 6499) g
UPDATE tt SET v = v + 1 WHERE id % 3 = 0
SELECT count(*)::text || '/' || sum(v)::text FROM tt
COMMIT""")
# pgcolumnar alone -> whether the new row has the first row number
NUMBERS = """
CREATE TEMP TABLE tt (id int) USING pgcolumnar ON COMMIT DELETE ROWS
BEGIN
INSERT INTO tt VALUES (1)
@MOVE@COMMIT
BEGIN
INSERT INTO tt VALUES (2)
SELECT (ctid = pgcolumnar.row_tid(1))::text FROM tt
COMMIT"""
MOVE = "SELECT 'moved' FROM (SELECT pgcolumnar.reserve_row_numbers_test('tt', 624917741424)) x\n"

# pgcolumnar alone, counting the table's catalog rows (the shell's META session)
META = f"""
SET pgcolumnar.stripe_row_limit = 1000
SELECT pgc_meta(NULL)::text
CREATE TEMP TABLE tt (id int, t text, p point) USING pgcolumnar ON COMMIT DELETE ROWS
BEGIN
INSERT INTO tt SELECT g, 't' || g, point(g, g) FROM generate_series(1, 2000) g
DELETE FROM tt WHERE id % 10 = 0
SELECT (pgc_meta({SID}) > 0)::text
COMMIT
SELECT pgc_meta({SID})::text
""" + f"""BEGIN
INSERT INTO tt SELECT g, 't' || g, point(g, g) FROM generate_series(1, 2000) g
SELECT (pgc_meta({SID}) > 0)::text
COMMIT
SELECT pgc_meta({SID})::text
""" * 2 + "SELECT pgc_meta(NULL)::text"


def _statements(script, am):
    """The shell's split: one statement per line, a tab-led line continues it."""
    out = []
    for line in script.replace("@AM@", am).split("\n"):
        if not line.strip():
            continue
        if line.startswith("\t") and out:
            out[-1] += " " + line.lstrip("\t")
        else:
            out.append(line)
    return out


def _await_server(dsn):
    """After a crash the server restarts: wait, bounded, until it answers again."""
    for _ in range(100):
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as c:
                c.execute("SELECT 1")
                return
        except psycopg.Error:
            time.sleep(0.3)


def _await_other_sessions(dsn):
    """Wait, bounded, until no other client is in the database. A session's backend
    drops its temp tables after the client has gone, and only then leaves
    pg_stat_activity, so a count of every catalog row made earlier can include
    theirs (#2620)."""
    with psycopg.connect(dsn, autocommit=True) as c:
        for _ in range(300):
            n = c.execute("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                          "AND backend_type = 'client backend' AND pid <> pg_backend_pid()").fetchone()[0]
            if n == 0:
                return
            time.sleep(0.1)


def _session(dsn, script, am):
    """-> what one session read, then " err=" and every error's SQLSTATE, or
    "none". Like psql without ON_ERROR_STOP, it goes on after an error. A lost
    connection is "connlost", as in the shell, and ends the session."""
    rows, errs = [], []
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            for s in _statements(script, am):
                try:
                    cur = c.execute(s)
                    if cur.description is not None:
                        rows += ["|".join("" if v is None else str(v) for v in r) for r in cur.fetchall()]
                except psycopg.Error as exc:
                    if c.broken or c.closed:
                        errs.append("connlost")
                        break
                    errs.append(exc.sqlstate or "(no sqlstate)")
    except psycopg.OperationalError:
        errs.append("connlost")
    _await_server(dsn)
    return f"{','.join(rows)} err={','.join(errs) or 'none'}"


@pytest.fixture(scope="module")
def ocd(pgc_cluster):
    db = "pgc_on_commit_delete_rows"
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

    # The resource-leak warnings (#2501 review): a snapshot registered and
    # never unregistered warns "resource was not closed" and kills nothing.
    def leaks():
        try:
            t = log.read_text(errors="replace")
        except OSError:
            return "(server log unreadable)"
        return t.count("resource was not closed")

    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION pgcolumnar")
            c.execute(PGC_META)
        crash0 = crashes()
        leak0 = leaks()
        arms = {name: (_session(dsn, script, "heap"), _session(dsn, script, "pgcolumnar"))
                for name, _want, script in ARMS}
        _await_other_sessions(dsn)
        meta_out = _session(dsn, META, "pgcolumnar")
        vals, err = meta_out.rsplit(" err=", 1)
        meta = vals.split(",") + [""] * 8
        with psycopg.connect(dsn) as holder:
            holder.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            holder.execute("SELECT count(*) FROM pg_class")
            with psycopg.connect(dsn, autocommit=True) as c:
                held = c.execute("SELECT count(*) FROM pg_stat_activity WHERE pid = %s AND backend_xmin IS NOT NULL",
                                 (holder.info.backend_pid,)).fetchone()[0]
            held_out = (_session(dsn, HELD_ARM[2], "heap"), _session(dsn, HELD_ARM[2], "pgcolumnar"))
            holder.rollback()
        again = _session(dsn, NUMBERS.replace("@MOVE@", ""), "pgcolumnar")
        wrapped = _session(dsn, NUMBERS.replace("@MOVE@", MOVE), "pgcolumnar")
        crash1 = crashes()
        crash = crash1 - crash0 if isinstance(crash0, int) and isinstance(crash1, int) \
            else f"{crash0} {crash1}"
        leak1 = leaks()
        leak = leak1 - leak0 if isinstance(leak0, int) and isinstance(leak1, int) \
            else f"{leak0} {leak1}"
        yield {"arms": arms, "meta": meta, "meta_err": err, "crashes": crash, "leaks": leak,
               "held": held, "held_out": held_out, "again": again, "wrapped": wrapped}
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


@pytest.mark.parametrize("arm", [a[0] for a in ARMS])
def test_on_commit_arm_matches_heap(ocd, expect, arm):
    want = next(w for n, w, _ in ARMS if n == arm)
    heap, col = ocd["arms"][arm]
    expect.text(heap, want, f"heap control: {arm}")
    expect.text(col, want, arm)


def test_catalog_rows_exist_inside_each_transaction(ocd, expect):
    m = ocd["meta"]
    expect.text(f"{m[1]},{m[3]},{m[5]}", "true,true,true",
                "premise: inside each transaction the table has pgcolumnar catalog rows")


def test_no_catalog_rows_left_after_each_commit(ocd, expect):
    m = ocd["meta"]
    expect.text(f"{m[2]},{m[4]},{m[6]} err={ocd['meta_err']}", "0,0,0 err=none",
                "after each of three commits the table has no pgcolumnar catalog rows left")


def test_no_catalog_rows_leak_into_the_database(ocd, expect):
    m = ocd["meta"]
    expect.num(int(m[7]) if m[7].isdigit() else m[7], int(m[0]) if m[0].isdigit() else m[0],
               "three commits leave no more pgcolumnar catalog rows in the database than before")


def test_premise_older_snapshot(ocd, expect):
    expect.num(ocd["held"], 1, "premise: another session holds an older snapshot")


def test_update_with_an_older_snapshot_elsewhere(ocd, expect):
    name, want, _ = HELD_ARM
    expect.text(ocd["held_out"][0], want, f"heap control: {name}")
    expect.text(ocd["held_out"][1], want, name)


def test_a_row_number_is_not_used_again(ocd, expect):
    expect.text(ocd["again"], "false err=none",
                "after a COMMIT empties the table, a new row does not get the row number of an old one")


def test_row_numbers_start_again_past_half(ocd, expect):
    expect.text(ocd["wrapped"], "moved,true err=none",
                "past half of the row numbers, a COMMIT that empties the table starts them again at 1")


def test_on_commit_no_crash(ocd, expect):
    expect.num(ocd["crashes"], 0, "no backend terminated by signal and no TRAP")


def test_on_commit_no_resource_leak(ocd, expect):
    expect.num(ocd["leaks"], 0, "the server log has no 'resource was not closed' warning")
