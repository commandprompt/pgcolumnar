"""The whole-table rewrites check unique indexes when they rebuild them (#2181). The
pytest twin of `test/vacuum_unique_recheck.sh`, every check by the shell's name (#1341).

pgcolumnar.vacuum, vacuum_sorted, cluster and cluster_hilbert give every row a new row
number, so they rebuild each index with reindex_relation. Without
REINDEX_REL_CHECK_CONSTRAINTS, PostgreSQL builds a unique index as if it were not
unique. A table that already held a duplicate key then came out with a valid unique
index that held the duplicate, and only a later REINDEX failed. The row-number wrap of
#2073 let such duplicates in under older versions, and pgcolumnar.vacuum is the
documented remedy for a table that wrapped.

The fixture makes that state directly: a plain index over a table with one duplicate
key, then pg_index.indisunique set to true. REINDEX refuses it with 23505. Each rewrite
must refuse it too, with 23505 naming the key, and leave the table, its storage and its
index as they were. The remedy docs/limitations.md gives works: drop the index, vacuum,
delete the extra row, create the unique index again. A control table with a primary key and no duplicate: each rewrite
succeeds, and the rebuilt key still refuses a duplicate.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order, each call on
a connection of its own. A call reads "ok", "connfail", or "<SQLSTATE>|<DETAIL>".
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_vacuum_unique_recheck"
DUP_DETAIL = "Key (id)=(500) is duplicated."
IDS = ["vacuum", "vacuum_sorted", "cluster", "cluster_hilbert"]
VERBS = ["vacuum('{t}')", "vacuum_sorted('{t}', 'id')", "cluster('{t}', 'id')", "cluster_hilbert('{t}', 'id')"]


def _state(dsn, sql, **conn_kw):
    """-> "ok", "connfail", or the error as "<SQLSTATE>|<DETAIL>", as the shell's sqlstate_of."""
    try:
        conn = psycopg.connect(dsn, autocommit=True, connect_timeout=5, **conn_kw)
    except psycopg.OperationalError:
        return "connfail"
    with conn:
        try:
            conn.execute(sql)
        except psycopg.Error as exc:
            return f"{exc.sqlstate}|{exc.diag.message_detail or ''}"
    return "ok"


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
            return None if row is None else row[0]
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                print(f"-- step failed: {str(exc).splitlines()[0]}")


def _build_dup(dsn):
    _run(dsn, ["DROP TABLE IF EXISTS vu",
               "CREATE TABLE vu (id int, v text) USING pgcolumnar",
               "INSERT INTO vu SELECT g, 'v' || g FROM generate_series(1, 1000) g",
               "INSERT INTO vu VALUES (500, 'dup')",
               "CREATE INDEX vu_id ON vu (id)",
               "UPDATE pg_index SET indisunique = true WHERE indexrelid = 'vu_id'::regclass"])


def _table_state(dsn):
    return _value(dsn, "SELECT (SELECT count(*) FROM vu) || '|' || (SELECT count(*) FROM vu WHERE id = 500) || '|'"
                       " || pgcolumnar.get_storage_id('vu') || '|'"
                       " || (SELECT indisunique::text || indisvalid::text FROM pg_index"
                       "     WHERE indexrelid = 'vu_id'::regclass)")


@pytest.fixture(scope="module")
def vu(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _state(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {"clean": _state(dsn, "SELECT 1"),
             "error": _state(dsn, "SELECT 1/0").split("|")[0]}
        _build_dup(dsn)
        dups = _value(dsn, "SELECT count(*) FROM vu WHERE id = 500")
        unique = _value(dsn, "SELECT indisunique FROM pg_index WHERE indexrelid = 'vu_id'::regclass")
        r["premise dup"] = f"{dups}|{'t' if unique is True else unique}"
        r["premise reindex"] = _state(dsn, "REINDEX TABLE vu")
        for verb in VERBS:
            v = verb.format(t="vu")
            _build_dup(dsn)
            before = _table_state(dsn)
            r[("refusal", v)] = _state(dsn, f"SELECT pgcolumnar.{v}")
            r[("unchanged", v)] = (_table_state(dsn), before)
        _build_dup(dsn)
        _run(dsn, ["UPDATE pg_index SET indimmediate = false WHERE indexrelid = 'vu_id'::regclass"])
        before = _table_state(dsn)
        refusal = _state(dsn, "SELECT pgcolumnar.vacuum('vu')")
        after = _table_state(dsn)
        r["deferrable"] = f"{refusal}|{'unchanged' if after == before else 'changed: ' + str(after)}"
        _run(dsn, ["DROP TABLE IF EXISTS vd",
                   "CREATE TABLE vd (id int, v text) USING pgcolumnar",
                   "INSERT INTO vd SELECT g, 'v' || g FROM generate_series(1, 100) g",
                   "ALTER TABLE vd ADD CONSTRAINT vd_u UNIQUE (id) DEFERRABLE INITIALLY DEFERRED"])
        pending = _state(dsn, "BEGIN; INSERT INTO vd VALUES (5, 'dup'); SELECT pgcolumnar.vacuum('vd'); COMMIT;")
        r["pending"] = f"{pending}|{_value(dsn, 'SELECT count(*) FROM vd')}"
        _build_dup(dsn)
        r["remedy"] = "|".join([_state(dsn, "DROP INDEX vu_id"),
                                _state(dsn, "SELECT pgcolumnar.vacuum('vu')"),
                                _state(dsn, "DELETE FROM vu WHERE id = 500 AND v = 'dup'"),
                                _state(dsn, "CREATE UNIQUE INDEX vu_id ON vu (id)"),
                                str(_value(dsn, "SELECT count(*) FROM vu")),
                                _state(dsn, "REINDEX TABLE vu")])
        _run(dsn, ["DROP TABLE IF EXISTS vc",
                   "CREATE TABLE vc (id int PRIMARY KEY, v text) USING pgcolumnar",
                   "INSERT INTO vc SELECT g, 'v' || g FROM generate_series(1, 1000) g"])
        for verb in VERBS:
            v = verb.format(t="vc")
            rewrite = _state(dsn, f"SELECT pgcolumnar.{v}")
            insert = _state(dsn, "INSERT INTO vc VALUES (7, 'dup')").split("|")[0]
            r[("control", v)] = f"{rewrite}|{insert}|{_value(dsn, 'SELECT count(*) FROM vc')}"
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- the error reader, and the fixture --------------------------------------

def test_sqlstate_of_reports_a_clean_call(vu, expect):
    expect.text(vu["clean"], "ok", "premise: sqlstate_of reports a clean call")


def test_sqlstate_of_reports_an_errors_sqlstate(vu, expect):
    expect.text(vu["error"], "22012", "premise: sqlstate_of reports an error's SQLSTATE")


def test_the_table_holds_a_duplicate_key_under_a_unique_index(vu, expect):
    expect.text(vu["premise dup"], "2|t",
                "premise: the table holds a duplicate key under an index pg_index calls unique")


def test_reindex_refuses_the_table(vu, expect):
    expect.text(vu["premise reindex"], f"23505|{DUP_DETAIL}",
                "premise: REINDEX refuses the table with 23505, naming the key")


# ---- each rewrite refuses, and changes nothing ------------------------------

@pytest.mark.parametrize("verb", [v.format(t="vu") for v in VERBS], ids=IDS)
def test_the_rewrite_refuses_a_duplicate_key(vu, expect, verb):
    expect.text(vu[("refusal", verb)], f"23505|{DUP_DETAIL}",
                f"pgcolumnar.{verb} refuses a table whose unique index has a duplicate key, with 23505 naming the key")


@pytest.mark.parametrize("verb", [v.format(t="vu") for v in VERBS], ids=IDS)
def test_the_refused_rewrite_changes_nothing(vu, expect, verb):
    got, before = vu[("unchanged", verb)]
    expect.text(got, before,
                f"after the refused pgcolumnar.{verb} the table, its storage and its index are as before")


# ---- deferrable and deferred unique constraints -----------------------------

def test_a_deferrable_unique_index_is_checked(vu, expect):
    expect.text(vu["deferrable"], f"23505|{DUP_DETAIL}|unchanged",
                "pgcolumnar.vacuum refuses a duplicate key under a deferrable unique index, with 23505 naming the key, "
                "and changes nothing")


def test_a_pending_deferred_duplicate_is_refused(vu, expect):
    expect.text(vu["pending"], "55006||100",
                "pgcolumnar.vacuum refuses a duplicate key still pending under a deferred unique constraint: "
                "the pending check refuses it first, with 55006 (#2288)")


# ---- the documented remedy -------------------------------------------------

def test_the_documented_remedy_works(vu, expect):
    expect.text(vu["remedy"], "ok|ok|ok|ok|1000|ok",
                "the documented remedy works: drop the index, vacuum, delete the extra row, create the unique index again")


# ---- control: no duplicate key ----------------------------------------------

@pytest.mark.parametrize("verb", [v.format(t="vc") for v in VERBS], ids=IDS)
def test_the_rewrite_of_a_clean_table_succeeds(vu, expect, verb):
    expect.text(vu[("control", verb)], "ok|23505|1000",
                f"pgcolumnar.{verb} of a table with no duplicate key succeeds, and its primary key still refuses a duplicate")
