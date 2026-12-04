"""A COMMIT, ROLLBACK or PREPARE TRANSACTION that ends an aborted transaction block passes
through the utility hook without a catalog lookup (#2358). The pytest twin of
`test/utility_aborted_block.sh`, every check by the shell's name.

In an aborted transaction block PostgreSQL still runs the statements that end it -- COMMIT,
END, ROLLBACK, ABORT, PREPARE TRANSACTION and ROLLBACK TO SAVEPOINT -- and they reach
ProcessUtility while IsTransactionState() is false. #2115 put PgColumnarOptionsBefore at the
top of pgcolumnar_process_utility, and its first act was PgColumnarAmOid(), which looks the
access method up in the catalog whenever its cache is empty. On an assert-enabled server
that aborted the backend (TRAP: failed Assert("IsTransactionState()"), relcache.c) and the
postmaster restarted every backend through crash recovery. The cache is empty in a database
where the extension is not created, after a DROP EXTENSION earlier in the same
transaction, and after another session changed pg_am while the block was open. A release
build read pg_am in the aborted transaction and carried on.

Each scenario is one session ending an aborted block one way, then a statement that shows
the session is still alive, in three databases: noext (library preloaded, extension not
created), ext (extension created; each scenario a fresh backend whose BEGIN caches the oid,
then the same with another session changing pg_am inside the block) and drop (extension
dropped inside the block, so the cache is empty when the block ends). PREPARE TRANSACTION
runs with max_prepared_transactions above zero (pgc_cluster sets 8). Then controls that the hook still stores a
pgcolumnar option in CREATE TABLE ... WITH and ALTER TABLE ... SET inside a transaction block
and after an aborted one. Last, no backend terminated by signal and no failed assertion in
the server log.

A scenario is a list of statements on one connection, each its own simple query; its output
is every row's value, and "ERROR:<sqlstate>" for a statement that fails, joined by spaces, as
the shell's `steps` prints it. A lost connection prints "ERROR:None", which no expected value
holds.
"""
import time

import psycopg
import pytest

DBS = ("uab_noext", "uab_ext", "uab_drop")

# name, statement. ROLLBACK TO SAVEPOINT is its own case, since the block goes on after it.
ENDERS = [
    ("COMMIT", "COMMIT"),
    ("END", "END"),
    ("ROLLBACK", "ROLLBACK"),
    ("ABORT", "ABORT"),
    ("PREPARE TRANSACTION", "PREPARE TRANSACTION 'uab'"),
]
ENDER_IDS = [e[0].replace(" ", "_") for e in ENDERS]
AM_COUNT = "SELECT count(*) FROM pg_am WHERE amname = 'pgcolumnar'"


def _value(v):
    if v is True:
        return "t"
    if v is False:
        return "f"
    return str(v)


def _steps(dsn, steps):
    """-> the output of every step on one connection, as the shell's steps prints it."""
    out = []
    with psycopg.connect(dsn, autocommit=True) as conn:
        for st in steps:
            if callable(st):
                st()
                continue
            try:
                cur = conn.execute(st.encode(), prepare=False)
                while True:
                    if cur.description is not None:
                        out.extend("|".join(_value(c) for c in row) for row in cur.fetchall())
                    if not cur.nextset():
                        break
            except psycopg.Error as exc:
                out.append(f"ERROR:{exc.sqlstate}")
    return " ".join(out)


def _other(dsn):
    """-> a step that has ANOTHER session change pg_am, which sends a pg_am invalidation."""
    def step():
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET client_min_messages = warning")
            conn.execute("DROP ACCESS METHOD IF EXISTS uab_am")
            conn.execute("CREATE ACCESS METHOD uab_am TYPE TABLE HANDLER heap_tableam_handler")
    return step


def _up(pgc_cluster):
    """Wait, bounded, until the server takes connections again, so a crash in one scenario
    costs that scenario and not the ones after it."""
    for _ in range(120):
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
                conn.execute("SELECT 1")
            return
        except psycopg.Error:
            time.sleep(0.5)


def _logcount(pgc_cluster, needle):
    return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count(needle)


def _drop_dbs(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        for db in DBS:
            a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


@pytest.fixture(scope="module")
def uab(pgc_cluster):
    _drop_dbs(pgc_cluster)
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        for db in DBS:
            a.execute(f"CREATE DATABASE {db}")
    try:
        dsn = {db: pgc_cluster.dsn(dbname=db) for db in DBS}
        crashes = _logcount(pgc_cluster, "terminated by signal")
        traps = _logcount(pgc_cluster, "TRAP: failed Assert")
        _steps(dsn["uab_ext"], ["CREATE EXTENSION pgcolumnar"])
        _steps(dsn["uab_drop"], ["CREATE EXTENSION pgcolumnar"])
        r = {
            "clean": _steps(dsn["uab_noext"], ["SELECT 1"]),
            "error": _steps(dsn["uab_noext"], ["SELECT 1/0", "SELECT 2"]),
            "preload": _steps(dsn["uab_noext"], [
                "SELECT 'pgcolumnar' = ANY (string_to_array(current_setting('shared_preload_libraries'), ','))"]),
            "am": "|".join(_steps(dsn[db], [AM_COUNT]) for db in DBS),
            "prepared": _steps(dsn["uab_noext"], ["SELECT current_setting('max_prepared_transactions')::int > 0"]),
        }
        for db in ("noext", "ext"):
            for name, stmt in ENDERS:
                r[(db, name)] = _steps(dsn[f"uab_{db}"], [
                    "BEGIN", "INSERT INTO uab_nosuch VALUES (1)", stmt, "SELECT 'alive'"])
                _up(pgc_cluster)
            r[(db, "savepoint")] = _steps(dsn[f"uab_{db}"], [
                "BEGIN", "SAVEPOINT s", "INSERT INTO uab_nosuch VALUES (1)", "ROLLBACK TO SAVEPOINT s",
                "SELECT 'alive'", "COMMIT"])
            _up(pgc_cluster)
        for name, stmt in ENDERS:
            r[("other", name)] = _steps(dsn["uab_ext"], [
                "BEGIN", _other(dsn["uab_ext"]), "INSERT INTO uab_nosuch VALUES (1)", stmt, "SELECT 'alive'"])
            _up(pgc_cluster)
        r[("other", "savepoint")] = _steps(dsn["uab_ext"], [
            "BEGIN", "SAVEPOINT s", _other(dsn["uab_ext"]), "INSERT INTO uab_nosuch VALUES (1)",
            "ROLLBACK TO SAVEPOINT s", "SELECT 'alive'", "COMMIT"])
        _up(pgc_cluster)
        for name, stmt in ENDERS:
            r[("drop", name)] = _steps(dsn["uab_drop"], [
                "BEGIN", "DROP EXTENSION pgcolumnar", "SELECT 1/0", stmt, AM_COUNT])
            _up(pgc_cluster)
        r[("drop", "savepoint")] = _steps(dsn["uab_drop"], [
            "BEGIN", "SAVEPOINT s", "DROP EXTENSION pgcolumnar", "SELECT 1/0", "ROLLBACK TO SAVEPOINT s",
            AM_COUNT, "COMMIT"])
        _up(pgc_cluster)

        def opt(rel):
            return _steps(dsn["uab_ext"], [
                f"SELECT stripe_row_limit FROM pgcolumnar.options WHERE regclass = '{rel}'::regclass"])

        r["in_block"] = _steps(dsn["uab_ext"], [
            "BEGIN", "CREATE TABLE uab_w (a int) USING pgcolumnar WITH (stripe_row_limit = 1000)",
            "COMMIT"]) + "|" + opt("uab_w")
        r["after_abort"] = _steps(dsn["uab_ext"], [
            "BEGIN", "INSERT INTO uab_nosuch VALUES (1)", "ROLLBACK",
            "CREATE TABLE uab_w2 (a int) USING pgcolumnar WITH (stripe_row_limit = 2000)"]) + "|" + opt("uab_w2")
        r["after_savepoint"] = _steps(dsn["uab_ext"], [
            "BEGIN", "SAVEPOINT s", "INSERT INTO uab_nosuch VALUES (1)", "ROLLBACK TO SAVEPOINT s",
            "ALTER TABLE uab_w SET (stripe_row_limit = 3000)", "COMMIT"]) + "|" + opt("uab_w")
        r["crashes"] = _logcount(pgc_cluster, "terminated by signal") - crashes
        r["traps"] = _logcount(pgc_cluster, "TRAP: failed Assert") - traps
        yield r
    finally:
        _up(pgc_cluster)
        _drop_dbs(pgc_cluster)


def test_the_aborted_block_reader_reports_a_clean_step(uab, expect):
    expect.text(uab["clean"], "1", "premise: steps reports a clean step")


def test_the_aborted_block_reader_reports_a_failed_steps_sqlstate(uab, expect):
    expect.text(uab["error"], "ERROR:22012 2", "premise: steps reports a failed step's SQLSTATE and runs the next")


def test_the_library_is_preloaded(uab, expect):
    expect.text(uab["preload"], "t", "premise: the library is preloaded")


def test_only_the_extension_databases_have_the_access_method(uab, expect):
    expect.text(uab["am"], "0|1|1",
                "premise: uab_noext has no pgcolumnar access method, uab_ext and uab_drop have one")


def test_max_prepared_transactions_is_above_zero(uab, expect):
    expect.text(uab["prepared"], "t", "premise: max_prepared_transactions is above zero")


@pytest.mark.parametrize("db", ["noext", "ext"])
@pytest.mark.parametrize("ender", ENDERS, ids=ENDER_IDS)
def test_the_statement_ends_an_aborted_block_and_the_session_goes_on(uab, expect, db, ender):
    expect.text(uab[(db, ender[0])], "ERROR:42P01 alive",
                f"in uab_{db}, {ender[0]} ends an aborted block and the session goes on")


@pytest.mark.parametrize("db", ["noext", "ext"])
def test_rollback_to_savepoint_ends_an_aborted_subtransaction(uab, expect, db):
    expect.text(uab[(db, "savepoint")], "ERROR:42P01 alive",
                f"in uab_{db}, ROLLBACK TO SAVEPOINT ends an aborted subtransaction and the block goes on")


@pytest.mark.parametrize("ender", ENDERS, ids=ENDER_IDS)
def test_the_statement_ends_a_block_aborted_after_another_session_changed_pg_am(uab, expect, ender):
    expect.text(uab[("other", ender[0])], "ERROR:42P01 alive",
                f"in uab_ext, {ender[0]} ends a block aborted after another session changed pg_am, "
                f"and the session goes on")


def test_rollback_to_savepoint_ends_a_subtransaction_aborted_after_another_session_changed_pg_am(uab, expect):
    expect.text(uab[("other", "savepoint")], "ERROR:42P01 alive",
                "in uab_ext, ROLLBACK TO SAVEPOINT ends a subtransaction aborted after another session changed "
                "pg_am, and the block goes on")


@pytest.mark.parametrize("ender", ENDERS, ids=ENDER_IDS)
def test_the_statement_ends_a_block_aborted_after_drop_extension(uab, expect, ender):
    expect.text(uab[("drop", ender[0])], "ERROR:22012 1",
                f"in uab_drop, {ender[0]} ends a block aborted after DROP EXTENSION, and the drop is rolled back")


def test_rollback_to_savepoint_ends_a_subtransaction_aborted_after_drop_extension(uab, expect):
    expect.text(uab[("drop", "savepoint")], "ERROR:22012 1",
                "in uab_drop, ROLLBACK TO SAVEPOINT ends a subtransaction aborted after DROP EXTENSION, "
                "and the drop is rolled back")


def test_create_with_options_inside_a_transaction_block(uab, expect):
    expect.text(uab["in_block"], "|1000",
                "inside a transaction block, CREATE TABLE ... WITH (stripe_row_limit) stores the option")


def test_create_with_options_after_an_aborted_block(uab, expect):
    expect.text(uab["after_abort"], "ERROR:42P01|2000",
                "after an aborted block ends, CREATE TABLE ... WITH (stripe_row_limit) in the same session "
                "stores the option")


def test_alter_set_after_rollback_to_savepoint(uab, expect):
    expect.text(uab["after_savepoint"], "ERROR:42P01|3000",
                "after ROLLBACK TO SAVEPOINT, ALTER TABLE ... SET (stripe_row_limit) in the same block "
                "stores the option")


def test_no_backend_crashed_ending_aborted_blocks(uab, expect):
    expect.num(uab["crashes"], 0, "no backend terminated by signal during the scenarios")


def test_no_failed_assertion_ending_aborted_blocks(uab, expect):
    expect.num(uab["traps"], 0, "no failed assertion in the server log during the scenarios")
