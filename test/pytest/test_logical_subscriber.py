"""Columnar as a logical replication APPLY TARGET (#435, #1341). The pytest twin of
`test/logical_subscriber.sh`, every check by the shell's name.

A heap table on a publisher, a columnar mirror on a subscriber. Two facts are pinned:
an INSERT-only publication works end to end (initial sync and streamed INSERTs take no
tuple lock), and a publication that carries UPDATE and DELETE applies them, now that
row locks work (#2095). An ordinary SELECT ... FOR UPDATE / SHARE / NO KEY UPDATE on a
columnar table returns the row.

HOW THE READINGS ARE MADE FAIL-CLOSED, as in the shell:
- an INSERT committed after the insert-only UPDATE must arrive before "skipped by design"
  and "no apply errors" are read, so a subscription that applied nothing cannot pass them;
- the UPDATE and DELETE read "publisher -> subscriber", so a change never sent cannot pass;
- "no row-locking or apply refusal" is read only once both applied.

PRIVATE CLUSTERS, two of them: the publisher at wal_level=logical, and a subscriber whose
server log holds the apply worker's error, which never reaches a client.
"""
import pathlib
import shutil
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

ROUND_TRIP = "the logical subscriber round trip"
REPL_ERR = "logical replication cannot apply UPDATE or DELETE"
GENERIC = "row locking is not supported"


def _q(cluster, sql):
    """-> the first column of the last statement's first row, as text; or query_error()."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            cur = None
            for stmt in [s for s in sql.split(";") if s.strip()]:
                cur = c.execute(stmt)
            row = cur.fetchone() if cur is not None and cur.description else None
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(cluster, *sqls):
    """Setup statements, as the shell runs them with their output dropped. A failure is
    left for the readings after it to report by name."""
    try:
        with psycopg.connect(cluster.dsn(), autocommit=True, connect_timeout=5) as c:
            for sql in sqls:
                c.execute(sql)
    except psycopg.Error:
        pass


def _lines(text, needle):
    return sum(1 for line in text.splitlines() if needle in line)


def _log_has(log, needle):
    """-> how many lines of the subscriber's log hold `needle`, or query_error()."""
    try:
        return _lines(log.read_text(errors="replace"), needle)
    except OSError as exc:
        return query_error(f"subscriber log unreadable: {exc}")


def _wait(cluster, sql, want, tries=30):
    for _ in range(tries):
        if _q(cluster, sql) == want:
            break
        time.sleep(1)
    return _q(cluster, sql)


def _conf(datadir, *lines):
    with open(datadir / "postgresql.conf", "a") as fh:
        fh.write("\n" + "\n".join(lines) + "\n")


@pytest.fixture(scope="module")
def ls(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-lsub-"))
    work.chmod(0o777)
    pub = sub = None
    r = {}
    try:
        try:
            pub_port, sub_port = pick_port(26), pick_port(27)
        except RuntimeError as exc:
            yield {"no port": f"no free port for the subscriber cluster ({exc})"}
            return
        (work / "pub").mkdir()
        (work / "sub").mkdir()
        pub = Cluster(pgc_cluster.pg_config, "lsub-pub", work / "pub", pub_port)
        pub.initdb()
        _conf(work / "pub", "wal_level=logical", "max_wal_senders=10", "max_replication_slots=10",
              "max_locks_per_transaction=256")
        pub.start()
        sub = Cluster(pgc_cluster.pg_config, "lsub-sub", work / "sub", sub_port)
        sub.initdb()
        _conf(work / "sub", "wal_level=logical", "max_locks_per_transaction=256")
        try:
            sub.start()
        except RuntimeError:
            pass        # the premise below reports it by name
        log = work / "sub" / "server.log"
        conninfo = f"host=127.0.0.1 port={pub.port} user=postgres dbname=postgres"

        r["wal_level"] = _q(pub, "SHOW wal_level")
        r["sub answers"] = _q(sub, "SELECT 1")
        r["sub loaded"] = _q(sub, "CREATE EXTENSION IF NOT EXISTS pgcolumnar; "
                                  "SELECT count(*) FROM pg_extension WHERE extname='pgcolumnar'")
        _run(pub, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")

        # ---- 1. the working pattern: publish inserts only ----
        _run(pub, "CREATE TABLE src (id int PRIMARY KEY, v text)",
             "INSERT INTO src SELECT g, 'v'||g FROM generate_series(1,10) g",
             "CREATE PUBLICATION p_ins FOR TABLE src WITH (publish = 'insert')")
        _run(sub, "CREATE TABLE src (id int PRIMARY KEY, v text) USING pgcolumnar")
        _run(sub, f"CREATE SUBSCRIPTION s_ins CONNECTION '{conninfo}' PUBLICATION p_ins")
        r["initial sync"] = _wait(sub, "SELECT count(*) FROM src", "10")
        _run(pub, "INSERT INTO src SELECT g, 'v'||g FROM generate_series(11,15) g")
        r["streamed"] = _wait(sub, "SELECT count(*) FROM src", "15")
        # the INSERT after the UPDATE proves the UPDATE before it was processed
        _run(pub, "UPDATE src SET v = 'changed' WHERE id = 1")
        _run(pub, "INSERT INTO src VALUES (16, 'after the update')")
        sentinel = _wait(sub, "SELECT count(*) FROM src WHERE id = 16", "1")

        def after_sentinel(reading):
            return reading if sentinel == "1" else \
                f"no reading (the INSERT after the UPDATE never arrived: [{sentinel}]; reading [{reading}])"
        r["skipped"] = after_sentinel(_q(sub, "SELECT v FROM src WHERE id = 1"))
        r["apply errors"] = after_sentinel(
            _q(sub, "SELECT coalesce(sum(apply_error_count),0)::text FROM pg_stat_subscription_stats"))

        # ---- 1b. the apply worker's xmin (#2101): xh heap, xc columnar on the subscriber ----
        _run(pub, "CREATE TABLE xh (id int PRIMARY KEY, v text)",
             "CREATE TABLE xc (id int PRIMARY KEY, v text)",
             "CREATE PUBLICATION p_x FOR TABLE xh, xc WITH (publish = 'insert')")
        _run(sub, "CREATE TABLE xh (id int PRIMARY KEY, v text)",
             "CREATE TABLE xc (id int PRIMARY KEY, v text) USING pgcolumnar")
        _run(sub, f"CREATE SUBSCRIPTION s_x CONNECTION '{conninfo}' PUBLICATION p_x")
        _wait(sub, "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'", "0")
        _run(pub, "BEGIN; INSERT INTO xh VALUES (1, 'a'), (2, 'b'); INSERT INTO xc VALUES (1, 'a'), (2, 'b'); COMMIT")
        _run(pub, "BEGIN; INSERT INTO xh VALUES (3, 'c'); INSERT INTO xc VALUES (3, 'c'); COMMIT")
        _wait(sub, "SELECT count(*) FROM xc", "3")
        _wait(sub, "SELECT count(*) FROM xh", "3")
        r["x heap"] = _q(sub, "SELECT count(*) || '|' || count(DISTINCT xmin::text) || '|' || "
                              "(count(DISTINCT xmin::text) FILTER (WHERE id <= 2) = 1) FROM xh")
        r["x columnar"] = _q(sub, "SELECT string_agg(c.id || ':' || (c.xmin::text = h.xmin::text), ',' ORDER BY c.id) "
                                  "FROM xc c JOIN xh h USING (id)")
        _run(sub, "DROP SUBSCRIPTION s_x")

        # ---- 2. a publication carrying UPDATE and DELETE ----
        _run(pub, "CREATE TABLE upd (id int PRIMARY KEY, v text)",
             "INSERT INTO upd SELECT g, 'v'||g FROM generate_series(1,5) g",
             "CREATE PUBLICATION p_all FOR TABLE upd")
        _run(sub, "CREATE TABLE upd (id int PRIMARY KEY, v text) USING pgcolumnar")
        _run(sub, f"CREATE SUBSCRIPTION s_all CONNECTION '{conninfo}' PUBLICATION p_all")
        r["second synced"] = _wait(sub, "SELECT count(*) FROM upd", "5")
        _run(pub, "UPDATE upd SET v = 'changed' WHERE id = 1")
        _wait(sub, "SELECT v FROM upd WHERE id = 1", "changed")
        r["update"] = f"{_q(pub, 'SELECT v FROM upd WHERE id = 1')} -> {_q(sub, 'SELECT v FROM upd WHERE id = 1')}"
        _run(pub, "DELETE FROM upd WHERE id = 2")
        _wait(sub, "SELECT count(*) FROM upd", "4")
        r["delete"] = f"{_q(pub, 'SELECT count(*) FROM upd')} -> {_q(sub, 'SELECT count(*) FROM upd')}"
        if _q(sub, "SELECT count(*) FILTER (WHERE v = 'changed') || ':' || count(*) FROM upd") != "1:4":
            r["no refusal"] = "no reading (the UPDATE and DELETE did not both apply)"
        else:
            r["no refusal"] = f"{_log_has(log, GENERIC)}:{_log_has(log, REPL_ERR)}"

        # ---- 3. an ordinary row lock ----
        _run(pub, "CREATE TABLE lk (id int primary key, v text) USING pgcolumnar",
             "INSERT INTO lk VALUES (1, 'a')")
        r["lk am"] = _q(pub, "SELECT amname FROM pg_class c JOIN pg_am a ON a.oid=c.relam WHERE c.relname='lk'")
        for mode in ("FOR UPDATE", "FOR SHARE", "FOR NO KEY UPDATE"):
            r[mode] = _q(pub, f"SELECT id || '|' || v FROM lk WHERE id = 1 {mode}")

        _run(sub, "DROP SUBSCRIPTION s_ins")
        _run(sub, "DROP SUBSCRIPTION s_all")
        yield r
    finally:
        for c in (sub, pub):
            if c is not None:
                c.stop()
        shutil.rmtree(work, ignore_errors=True)


def _runnable(ls, expect):
    if "no port" in ls:
        expect.cannot_run("UNAVAILABLE_ENDPOINT", ls["no port"], name="the logical subscriber round trip")
        return False
    return True


def test_the_publisher_has_logical_decoding_on(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["wal_level"], "logical", "premise: the publisher has logical decoding on")


def test_the_subscriber_cluster_answers(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["sub answers"], "1", "premise: the subscriber cluster answers")


def test_the_subscriber_loaded_pgcolumnar(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["sub loaded"], "1", "premise: the subscriber loaded pgcolumnar")


def test_insert_only_initial_sync_copied_every_row(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["initial sync"], "10", "insert-only: initial sync copied every row")


def test_insert_only_streamed_inserts_applied(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["streamed"], "15", "insert-only: streamed INSERTs applied")


def test_insert_only_the_update_is_skipped_by_design(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["skipped"], "v1", "insert-only: the UPDATE is skipped by design, not applied")


def test_insert_only_no_apply_errors(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["apply errors"], "0", "insert-only: no apply errors")


def test_the_subscribers_heap_rows_carry_one_xmin_per_remote_transaction(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["x heap"], "3|2|true",
                    "premise: on the subscriber, heap rows from two remote transactions carry two xmins, one per transaction")


def test_an_applied_columnar_row_carries_the_xmin_of_its_heap_twin(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["x columnar"], "1:true,2:true,3:true",
                    "on the subscriber, a columnar row applied by logical replication carries the xmin of the heap row applied with it")


def test_the_second_subscription_synced_before_the_update(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["second synced"], "5", "the second subscription synced before the UPDATE")


def test_an_update_applies_on_the_subscriber(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["update"], "changed -> changed",
                    "an UPDATE carried by the publication applies on the columnar subscriber")


def test_a_delete_applies_on_the_subscriber(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["delete"], "4 -> 4", "a DELETE carried by the publication applies on the columnar subscriber")


def test_the_subscriber_log_holds_no_refusal(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["no refusal"], "0:0", "the subscriber's log holds no row-locking or apply refusal")


def test_the_lock_fixture_is_columnar(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["lk am"], "pgcolumnar", "premise: the lock fixture really is columnar")


def test_select_for_update_returns_the_row(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["FOR UPDATE"], "1|a", "an ordinary SELECT ... FOR UPDATE on a columnar table returns the row")


def test_select_for_share_returns_the_row(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["FOR SHARE"], "1|a", "an ordinary SELECT ... FOR SHARE on a columnar table returns the row")


def test_select_for_no_key_update_returns_the_row(ls, expect):
    if _runnable(ls, expect):
        expect.text(ls["FOR NO KEY UPDATE"], "1|a",
                    "an ordinary SELECT ... FOR NO KEY UPDATE on a columnar table returns the row")
