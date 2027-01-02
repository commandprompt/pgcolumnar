"""Concurrent inserters of one unique key serialize on a columnar table (issue #5,
#1341). The pytest twin of `test/unique_conc.sh`, every check by the shell's name.

A columnar row's data is invisible to other backends until its stripe is flushed at
statement end, but its btree entry is written at once. So while T1's INSERT is still
running, T2 inserting the same key finds T1's index entry and cannot resolve the row,
and the btree check would let a duplicate through. The table AM takes a
transaction-scoped advisory lock per unique key (columnar_unique.c) before the btree
check runs: T2 waits for T1 to commit, then gets 23505.

HOLDING T1 MID-STATEMENT. T1 runs a two-row INSERT whose second row calls `cq_block`,
which waits on an advisory lock a third session (the holder) has taken. The first
row, the real key, is inserted and indexed, and the statement has not ended, so it is
not flushed. T2 then inserts while T1 waits there. Every barrier is a poll of
pg_stat_activity for a real lock wait, never a sleep.

A PRIVATE CLUSTER, because `pgcolumnar.unique_lock_buckets` is fixed at server start.
It runs at 100003 buckets, as the shell's does, so two unrelated keys do not share a
bucket and a serialization observed here is the guarantee, not a collision.
"""
import pathlib
import shutil
import tempfile
import threading
import time

import psycopg
import pytest

BUCKETS = "100003"
WAIT = 60  # seconds a bounded wait allows, as the shell's 1200 polls of 0.05s


@pytest.fixture(scope="module")
def uc(pgc_cluster):
    """-> the dsn of a private cluster at BUCKETS buckets, with cq_block defined."""
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-uconc-"))
    work.chmod(0o777)
    datadir = work / "data"
    datadir.mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "uconc", datadir, pick_port(15))
    try:
        cluster.initdb()
        with open(datadir / "postgresql.conf", "a") as fh:
            # lock_timeout caps a real hang, so a bug cannot pass by blocking forever.
            fh.write(f"\nlock_timeout=60000\npgcolumnar.unique_lock_buckets={BUCKETS}\n")
        cluster.start()
        dsn = cluster.dsn()
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            # plpgsql so it is never inlined; anyelement so one function serves every key type.
            c.execute("CREATE FUNCTION cq_block(k bigint, v anyelement) RETURNS anyelement LANGUAGE plpgsql "
                      "VOLATILE AS $$ BEGIN PERFORM pg_advisory_xact_lock(k); RETURN v; END $$")
        yield dsn
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


class _Session:
    """One connection, whose statements run in a thread so the test can watch it wait."""

    def __init__(self, dsn, app):
        self.conn = psycopg.connect(dsn, autocommit=True, application_name=app)
        self.thread = None
        self.error = None

    def start(self, sql):
        self.error = None

        def go():
            try:
                self.conn.execute(sql)
            except psycopg.Error as exc:
                self.error = exc
        self.thread = threading.Thread(target=go, daemon=True)
        self.thread.start()

    def finished(self):
        self.thread.join(WAIT)
        return not self.thread.is_alive()


class _Race:
    """The three sessions of one scenario, and the waits the shell bounds. Each wait
    that runs out records its failure under the shell's fixed name for that kind."""

    def __init__(self, dsn, expect):
        self.expect = expect
        self.watch = psycopg.connect(dsn, autocommit=True)
        self.s1 = _Session(dsn, "cc_s1")
        self.s2 = _Session(dsn, "cc_s2")
        self.sh = _Session(dsn, "cc_sh")

    def close(self):
        """Settle T1 and T2, then close (#2192). Closing a connection whose statement
        still runs in its thread left that backend waiting, and the next test's
        count of `cc_s2` lock waiters read it too, so a mutant's red leaked into a
        later test as a bounded-wait failure. The holder goes first, which frees a
        paused T1; a statement still running is cancelled and its thread joined;
        and the watch connection waits until no session of this race is left."""
        self.sh.conn.close()
        for sess in (self.s2, self.s1):
            if sess.thread is not None and sess.thread.is_alive():
                cancel = getattr(sess.conn, "cancel_safe", None) or sess.conn.cancel
                cancel()
                sess.thread.join(WAIT)
            sess.conn.close()
        deadline = time.monotonic() + WAIT
        while self.one("SELECT count(*) FROM pg_stat_activity "
                       "WHERE application_name IN ('cc_s1', 'cc_s2', 'cc_sh')") != 0:
            if time.monotonic() > deadline:
                break
            time.sleep(0.05)
        self.watch.close()

    def one(self, sql):
        return self.watch.execute(sql).fetchone()[0]

    def run(self, sess, sql):
        """sql on sess, which must complete within the bound. -> its error, or None."""
        expect = self.expect
        sess.start(sql)
        if not sess.finished():
            expect.text(f"timed out on {sql}", "completed", "a bounded wait for a command's sentinel completed")
        return sess.error

    def finish(self, sess):
        """Wait for sess's statement, already running. -> its error, or None."""
        expect = self.expect
        if not sess.finished():
            expect.text("timed out", "completed", "a bounded wait for a standalone sentinel completed")
        return sess.error

    def waiting(self, app):
        return self.one(f"SELECT count(*) FROM pg_stat_activity WHERE application_name = '{app}' "
                        "AND wait_event_type = 'Lock'")

    def wait_blocked(self, app, asserted=False):
        """Wait for app to wait on a lock. `asserted`: the caller's next check counts
        the waiter itself, so running out returns and is that check's failure, after
        10s, rather than a second failure under the wait's own name, as the shell does."""
        expect = self.expect
        deadline = time.monotonic() + (10 if asserted else WAIT)
        while self.waiting(app) != 1:
            if time.monotonic() > deadline:
                if asserted:
                    return
                expect.text(f"{app} never waited", "completed", "a bounded wait for a session to block completed")
            time.sleep(0.05)

    def wait_idle_intx(self, app):
        expect = self.expect
        deadline = time.monotonic() + WAIT
        while self.one(f"SELECT state FROM pg_stat_activity WHERE application_name = '{app}'") \
                != "idle in transaction":
            if time.monotonic() > deadline:
                expect.text(f"{app} never went idle in transaction", "completed",
                            "a bounded wait for a session to reach idle-in-transaction completed")
            time.sleep(0.05)

    def pause_s1(self, hkey, insert):
        """T1 left waiting mid-INSERT: its real-key row buffered and indexed, unflushed."""
        self.run(self.sh, f"SELECT pg_advisory_lock({hkey})")
        self.run(self.s1, "BEGIN")
        self.s1.start(insert)
        self.wait_blocked("cc_s1")

    def release_s1(self, hkey):
        """The pause released: T1's INSERT finishes, which flushes it."""
        self.run(self.sh, f"SELECT pg_advisory_unlock({hkey})")
        return self.finish(self.s1)

    def conflict(self, hkey, table, first, second):
        """T1 holds `first` unflushed; T2 inserts `second` and should wait for it.
        -> how many sessions wait, read while T1 still holds the key. The test
        asserts it before `settle` releases T1, so a T2 that did not wait is that
        check's red, not a later wait's (#1341: with no key lock, T1 then stalled
        behind T2 and the first red was a bounded wait)."""
        self.pause_s1(hkey, f"INSERT INTO {table} {first}")
        self.run(self.s2, "BEGIN")
        self.s2.start(f"INSERT INTO {table} {second}")
        self.wait_blocked("cc_s2", asserted=True)
        return self.waiting("cc_s2")

    def settle(self, hkey, index):
        """After `conflict`: T1 finishes and commits, and T2 should get 23505.
        -> _violated's answer."""
        self.release_s1(hkey)
        self.run(self.s1, "COMMIT")
        violated = _violated(self.finish(self.s2), index)
        self.run(self.s2, "ROLLBACK")
        return violated

    def no_conflict(self, hkey, table, first, second):
        """T1 holds `first` unflushed; T2's `second` must not wait for it.
        -> '<sessions waiting once T2's INSERT returned>|returned', or '|refused
        <sqlstate>' when the INSERT was refused. T2 runs with a 5s lock_timeout, so
        an INSERT that waits is refused well inside the 60s bound. Under the server's
        60s lock_timeout the two ran out together, T2 had stopped waiting by the time
        the count was read, and these arms could not fail (#1341)."""
        self.pause_s1(hkey, f"INSERT INTO {table} {first}")
        self.run(self.s2, "BEGIN")
        self.run(self.s2, "SET LOCAL lock_timeout = '5s'")
        err = self.run(self.s2, f"INSERT INTO {table} {second}")
        if err is None:
            self.wait_idle_intx("cc_s2")
        waiting = f"{self.waiting('cc_s2')}|{'returned' if err is None else f'refused {err.sqlstate}'}"
        self.run(self.s2, "COMMIT")
        self.release_s1(hkey)
        self.run(self.s1, "COMMIT")
        return waiting

    def duplicate_with_the_lock_off(self, hkey, table, first, second):
        """T1 holds `first` unflushed; T2, with the lock off for itself, inserts `second`
        and commits without waiting. The bug the lock fixes."""
        self.pause_s1(hkey, f"INSERT INTO {table} {first}")
        self.run(self.s2, "BEGIN")
        self.run(self.s2, "SET LOCAL pgcolumnar.enable_unique_insert_lock = off")
        self.run(self.s2, "SET LOCAL lock_timeout = '5s'")
        self.run(self.s2, f"INSERT INTO {table} {second}")
        self.run(self.s2, "COMMIT")
        self.release_s1(hkey)
        self.run(self.s1, "COMMIT")


def _violated(err, index):
    """'yes' when err is a 23505 naming index, else what arrived."""
    if err is not None and err.sqlstate == "23505" and f'"{index}"' in str(err):
        return "yes"
    return f"no ({err.sqlstate}: {str(err).splitlines()[0]})" if err is not None else "no (no error)"


def _paused(key_sql, block_sql, rest=""):
    """The two-row SELECT whose second row waits in cq_block: `key_sql` is the real key."""
    return f"SELECT CASE WHEN g = 2 THEN {block_sql} ELSE {key_sql} END{rest} FROM generate_series(1, 2) g"


@pytest.fixture
def race(uc, expect):
    r = _Race(uc, expect)
    try:
        yield r
    finally:
        r.close()


def test_the_bucket_count_is_fixed_at_server_start(race, expect):
    # 55P02 cant_change_runtime_param: a PGC_POSTMASTER setting, refused in a session
    with pytest.raises(psycopg.errors.CantChangeRuntimeParam) as exc:
        race.s2.conn.execute("SET pgcolumnar.unique_lock_buckets = 1")
    expect.sqlstate(exc.value, "55P02", "the bucket count cannot be changed per session")
    expect.text(race.one("SHOW pgcolumnar.unique_lock_buckets"), BUCKETS,
                "the cluster runs the bucket count the suite needs")


def test_one_key_serializes_and_the_lock_is_what_does_it(race, expect):
    race.run(race.s1, "CREATE TABLE s_int (k int) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_int_uidx ON s_int (k)")
    race.duplicate_with_the_lock_off(1001, "s_int", _paused("1", "cq_block(1001, -1)"), "VALUES (1)")
    expect.num(race.one("SELECT count(*) FROM s_int WHERE k = 1"), 2,
               "1a pre-fix: lock disabled lets both same-key inserts commit (bug)")

    race.run(race.s1, "TRUNCATE s_int")
    expect.num(race.conflict(1002, "s_int", _paused("1", "cq_block(1002, -1)"), "VALUES (1)"), 1,
               "1b post-fix: same-key second inserter blocks")
    violated = race.settle(1002, "s_int_uidx")
    expect.text(violated, "yes", "1b post-fix: blocked inserter got a unique_violation")
    expect.num(race.one("SELECT count(*) FROM s_int WHERE k = 1"), 1, "1b post-fix: exactly one row with key 1")


def test_keys_equal_under_the_opclass_serialize(race, expect):
    """numeric 1.0 and 1.00 are equal and differ in bytes; a raw-byte hash would split them."""
    race.run(race.s1, "CREATE TABLE s_num (v numeric) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_num_uidx ON s_num (v)")
    race.duplicate_with_the_lock_off(1003, "s_num", _paused("1.0", "cq_block(1003, (-1)::numeric)"),
                                     "VALUES (1.00)")
    expect.num(race.one("SELECT count(*) FROM s_num WHERE v = 1.0"), 2,
               "2a pre-fix: numeric 1.0 and 1.00 both commit with lock off (bug)")

    race.run(race.s1, "TRUNCATE s_num")
    expect.num(race.conflict(1004, "s_num", _paused("1.0", "cq_block(1004, (-1)::numeric)"), "VALUES (1.00)"), 1,
               "2b post-fix: numeric 1.00 serializes behind 1.0 (opclass-safe hash)")
    violated = race.settle(1004, "s_num_uidx")
    expect.text(violated, "yes", "2b post-fix: numeric equal-but-different-bytes got unique_violation")
    expect.num(race.one("SELECT count(*) FROM s_num WHERE v = 1.0"), 1, "2b post-fix: exactly one row equal to 1.0")


def test_citext_keys_equal_by_case_serialize(race, expect):
    try:
        race.watch.execute("CREATE EXTENSION IF NOT EXISTS citext")
    except psycopg.Error as exc:
        expect.cannot_run("MISSING_DEPENDENCY", f"citext extension not available: {exc}",
                          name="the 2c citext case")
        return
    race.run(race.s1, "CREATE TABLE s_ci (v citext) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_ci_uidx ON s_ci (v)")
    expect.num(race.conflict(1005, "s_ci", _paused("'ABC'::citext", "cq_block(1005, 'zzz'::citext)"), "VALUES ('abc')"), 1,
               "2c post-fix: citext 'abc' serializes behind 'ABC' (case-folded hash)")
    violated = race.settle(1005, "s_ci_uidx")
    expect.text(violated, "yes", "2c post-fix: citext case-insensitive duplicate got unique_violation")
    expect.num(race.one("SELECT count(*) FROM s_ci WHERE v = 'abc'"), 1, "2c post-fix: exactly one row equal to 'abc'")


def test_different_keys_do_not_block_each_other(race, expect):
    race.run(race.s1, "CREATE TABLE s_diff (k int) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_diff_uidx ON s_diff (k)")
    expect.text(race.no_conflict(1006, "s_diff", _paused("10", "cq_block(1006, -1)"), "VALUES (20)"), "0|returned",
               "3 different keys do not block each other")
    expect.text(race.one("SELECT string_agg(k::text, ',' ORDER BY k) FROM s_diff WHERE k IN (10, 20)"), "10,20",
                "3 both distinct keys present")


def test_a_multi_column_key(race, expect):
    race.run(race.s1, "CREATE TABLE s_mc (a int, b int) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_mc_uidx ON s_mc (a, b)")
    expect.num(race.conflict(1007, "s_mc", _paused("1", "cq_block(1007, -1)", ", 2"), "VALUES (1, 2)"), 1,
               "4 multi-column equal key serializes")
    violated = race.settle(1007, "s_mc_uidx")
    expect.text(violated, "yes", "4 multi-column duplicate got unique_violation")
    expect.num(race.one("SELECT count(*) FROM s_mc WHERE a = 1 AND b = 2"), 1, "4 exactly one (1,2) row")
    # (5,7) differs from (5,6) only in its second column
    expect.text(race.no_conflict(1008, "s_mc", _paused("5", "cq_block(1008, -1)", ", 6"), "VALUES (5, 7)"), "0|returned",
               "4 multi-column differing key does not block")


def test_a_partial_unique_index(race, expect):
    race.run(race.s1, "CREATE TABLE s_part (k int, active boolean) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_part_uidx ON s_part (k) WHERE active")
    expect.num(race.conflict(1009, "s_part", _paused("1", "cq_block(1009, -1)", ", true"), "VALUES (1, true)"), 1,
               "5 partial index, row inside predicate serializes")
    violated = race.settle(1009, "s_part_uidx")
    expect.text(violated, "yes", "5 partial index in-predicate duplicate got unique_violation")
    expect.num(race.one("SELECT count(*) FROM s_part WHERE k = 1 AND active"), 1, "5 exactly one active row with k=1")
    # Outside the predicate the index covers neither row, so nothing serializes.
    expect.text(race.no_conflict(1010, "s_part", _paused("2", "cq_block(1010, -1)", ", false"), "VALUES (2, false)"),
               "0|returned", "5 partial index, rows outside predicate do not serialize")
    expect.num(race.one("SELECT count(*) FROM s_part WHERE k = 2 AND NOT active"), 2,
               "5 both inactive k=2 rows kept (predicate not enforced)")


def test_null_keys(race, expect):
    race.run(race.s1, "CREATE TABLE s_nd (k int) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_nd_uidx ON s_nd (k)")
    expect.text(race.no_conflict(1011, "s_nd", _paused("NULL", "cq_block(1011, -1)"), "VALUES (NULL)"), "0|returned",
               "6 NULLS DISTINCT: two NULL keys do not block")
    expect.num(race.one("SELECT count(*) FROM s_nd WHERE k IS NULL"), 2, "6 NULLS DISTINCT: both NULL rows kept")

    # NULLS NOT DISTINCT is PG15's, the oldest major this tree supports.
    race.run(race.s1, "CREATE TABLE s_nn (k int) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_nn_uidx ON s_nn (k) NULLS NOT DISTINCT")
    expect.num(race.conflict(1012, "s_nn", _paused("NULL", "cq_block(1012, -1)"), "VALUES (NULL)"), 1,
               "6 NULLS NOT DISTINCT: second NULL key serializes")
    violated = race.settle(1012, "s_nn_uidx")
    expect.text(violated, "yes", "6 NULLS NOT DISTINCT: second NULL got unique_violation")
    expect.num(race.one("SELECT count(*) FROM s_nn WHERE k IS NULL"), 1, "6 NULLS NOT DISTINCT: exactly one NULL row")


def test_a_duplicate_within_one_statement(race, expect):
    race.run(race.s1, "CREATE TABLE s_ss (k int) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_ss_uidx ON s_ss (k)")
    expect.text(_violated(race.run(race.s2, "INSERT INTO s_ss SELECT 7 FROM generate_series(1, 2)"), "s_ss_uidx"),
                "yes", "7 same-statement duplicate raises unique_violation")
    expect.num(race.one("SELECT count(*) FROM s_ss"), 0, "7 same-statement duplicate inserted no rows")


def test_an_aborted_first_inserter(race, expect):
    """T1's INSERT has completed and flushed, uncommitted, and holds the key lock."""
    race.run(race.s1, "CREATE TABLE s_ab (k int) USING pgcolumnar")
    race.run(race.s1, "CREATE UNIQUE INDEX s_ab_uidx ON s_ab (k)")
    race.run(race.s1, "BEGIN")
    race.run(race.s1, "INSERT INTO s_ab VALUES (1)")
    race.run(race.s2, "BEGIN")
    race.s2.start("INSERT INTO s_ab VALUES (1)")
    race.wait_blocked("cc_s2", asserted=True)
    expect.num(race.waiting("cc_s2"), 1, "8 second inserter blocks behind uncommitted first")
    race.run(race.s1, "ROLLBACK")
    err = race.finish(race.s2)
    race.run(race.s2, "COMMIT")
    expect.text(f"{race.one('SELECT count(*) FROM s_ab WHERE k = 1')}|{err.sqlstate if err else 'no error'}",
                "1|no error", "8 after first aborts, second insert succeeds; one row")


def _refused(err, sqlstate, constraint):
    """'yes' when err carries sqlstate and names constraint, else what arrived."""
    if err is not None and err.sqlstate == sqlstate and f'"{constraint}"' in str(err):
        return "yes"
    return f"no ({err.sqlstate}: {str(err).splitlines()[0]})" if err is not None else "no (no error)"


def _settle_by_commit(race, hkey):
    """After `conflict`: T2 commits as soon as its INSERT returns, and T1 finishes
    and commits. A T2 that did not wait commits before T1 is released and keeps its
    row for the count to find (#2063). Rolled back, or committed after T1, it would
    hide the row: T1's flush waits for T2's transaction, and lock_timeout cancels T1.
    -> T2's error from its INSERT or, for a deferred check, from its COMMIT."""
    if not race.s2.thread.is_alive():
        err = race.s2.error
        commit_err = race.run(race.s2, "COMMIT")
        race.release_s1(hkey)
        race.run(race.s1, "COMMIT")
    else:
        race.release_s1(hkey)
        race.run(race.s1, "COMMIT")
        err = race.finish(race.s2)
        commit_err = race.run(race.s2, "COMMIT")
    return err or commit_err


def test_an_exclusion_constraint(race, expect):
    """#2063: the key lock covered only unique indexes. An exclusion constraint has
    no equality key to hash, so an overlapping inserter must still wait for T1."""
    race.run(race.s1, "CREATE TABLE s_ex (r int4range, "
                      "CONSTRAINT s_ex_excl EXCLUDE USING gist (r WITH &&)) USING pgcolumnar")
    expect.num(race.conflict(1013, "s_ex", _paused("int4range(1, 10)", "cq_block(1013, int4range(100, 101))"),
                             "VALUES (int4range(5, 15))"), 1,
               "9 exclusion constraint: an overlapping inserter blocks")
    err = _settle_by_commit(race, 1013)
    expect.text(_refused(err, "23P01", "s_ex_excl"), "yes",
                "9 exclusion constraint: the overlapping inserter got an exclusion_violation")
    expect.num(race.one("SELECT count(*) FROM s_ex WHERE r && int4range(5, 15)"), 1,
               "9 exclusion constraint: exactly one row overlaps [5,15)")
    # #2192: a NULL range overlaps nothing, so it takes no lock even on a coarse
    # index. T1 stays paused: once its statement ends, any insert waits for it.
    expect.text(race.no_conflict(1019, "s_ex", _paused("int4range(20, 30)", "cq_block(1019, int4range(200, 201))"),
                                 "VALUES (NULL)"), "0|returned",
                "9 exclusion constraint: a NULL range does not wait behind T1")
    expect.text(race.one("SELECT count(*) FILTER (WHERE r IS NULL) || ',' || "
                         "count(*) FILTER (WHERE r = int4range(20, 30)) FROM s_ex"), "1,1",
                "9 exclusion constraint: the NULL range and T1's row are both kept")


@pytest.mark.parametrize("num, tag, mode", [(10, "di", "IMMEDIATE"), (11, "dd", "DEFERRED")])
def test_a_deferrable_unique_constraint(race, expect, num, tag, mode):
    """#2063: the key lock skipped a DEFERRABLE unique index (indimmediate false).
    Checked at statement end or at commit, a same-key inserter must wait for T1."""
    hkey = 1004 + num
    race.run(race.s1, f"CREATE TABLE s_{tag} (k int, CONSTRAINT s_{tag}_u UNIQUE (k) "
                      f"DEFERRABLE INITIALLY {mode}) USING pgcolumnar")
    expect.num(race.conflict(hkey, f"s_{tag}", _paused("1", f"cq_block({hkey}, -1)"), "VALUES (1)"), 1,
               f"{num} deferrable initially {mode} unique: a same-key inserter blocks")
    err = _settle_by_commit(race, hkey)
    expect.text(_refused(err, "23505", f"s_{tag}_u"), "yes",
                f"{num} deferrable initially {mode} unique: the same-key inserter got a unique_violation")
    expect.num(race.one(f"SELECT count(*) FROM s_{tag} WHERE k = 1"), 1,
               f"{num} deferrable initially {mode} unique: exactly one row with key 1")
    # #2192: a different key hashes to its own bucket, so T2 must not wait.
    hkey = 1020 + num
    expect.text(race.no_conflict(hkey, f"s_{tag}", _paused("2", f"cq_block({hkey}, -2)"), "VALUES (3)"),
                "0|returned", f"{num} deferrable initially {mode} unique: a different-key inserter does not wait")
    expect.text(race.one(f"SELECT string_agg(k::text, ',' ORDER BY k) FROM s_{tag} WHERE k IN (2, 3)"), "2,3",
                f"{num} deferrable initially {mode} unique: both different keys are kept")


def test_a_btree_exclusion_constraint(race, expect):
    """#2063: the issue's second exclusion form, EXCLUDE USING btree (id WITH =).
    An equal key must wait for T1 and fail as an exclusion constraint."""
    race.run(race.s1, "CREATE TABLE s_eb (id int, "
                      "CONSTRAINT s_eb_excl EXCLUDE USING btree (id WITH =)) USING pgcolumnar")
    expect.num(race.conflict(1016, "s_eb", _paused("1", "cq_block(1016, -1)"), "VALUES (1)"), 1,
               "12 btree exclusion constraint: a same-key inserter blocks")
    err = _settle_by_commit(race, 1016)
    expect.text(_refused(err, "23P01", "s_eb_excl"), "yes",
                "12 btree exclusion constraint: the same-key inserter got an exclusion_violation")
    expect.num(race.one("SELECT count(*) FROM s_eb WHERE id = 1"), 1,
               "12 btree exclusion constraint: exactly one row with id 1")


@pytest.mark.parametrize("tag, mode, am, typ, op, key, blk, val, hit, hkey", [
    ("xg", "DEFERRED", "gist", "int4range", "r WITH &&", "int4range(1, 10)", "int4range(100, 101)",
     "int4range(5, 15)", "r && int4range(5, 15)", 1017),
    ("xb", "IMMEDIATE", "btree", "int", "r WITH =", "1", "-1", "1", "r = 1", 1018),
], ids=["xg-DEFERRED", "xb-IMMEDIATE"])
def test_a_deferrable_exclusion_constraint(race, expect, tag, mode, am, typ, op, key, blk, val, hit, hkey):
    """#2063: a DEFERRABLE exclusion constraint is checked at insert without waiting,
    and a recheck is queued only for a conflict seen then. T1's row is still in its
    buffer, so without the lock T2 sees none and both rows commit. A conflicting
    inserter must wait for T1 and fail with 23P01, at statement end or at commit."""
    name = f"13 deferrable initially {mode} {am} exclusion"
    race.run(race.s1, f"CREATE TABLE s_{tag} (r {typ}, CONSTRAINT s_{tag}_excl EXCLUDE USING {am} ({op}) "
                      f"DEFERRABLE INITIALLY {mode}) USING pgcolumnar")
    expect.num(race.conflict(hkey, f"s_{tag}", _paused(key, f"cq_block({hkey}, {blk})"), f"VALUES ({val})"), 1,
               f"{name}: a conflicting inserter blocks")
    err = _settle_by_commit(race, hkey)
    expect.text(_refused(err, "23P01", f"s_{tag}_excl"), "yes",
                f"{name}: the conflicting inserter got an exclusion_violation")
    expect.num(race.one(f"SELECT count(*) FROM s_{tag} WHERE {hit}"), 1,
               f"{name}: exactly one conflicting row")


def test_a_partial_exclusion_constraint(race, expect):
    """#2192: a row inside the WHERE of a partial exclusion constraint takes the
    index's one lock; a row outside it is not covered and must not wait."""
    race.run(race.s1, "CREATE TABLE s_xp (r int4range, active boolean, CONSTRAINT s_xp_excl "
                      "EXCLUDE USING gist (r WITH &&) WHERE (active)) USING pgcolumnar")
    expect.num(race.conflict(1033, "s_xp", _paused("int4range(1, 10)", "cq_block(1033, int4range(100, 101))", ", true"),
                             "VALUES (int4range(5, 15), true)"), 1,
               "14 partial exclusion constraint: an overlapping row inside the predicate blocks")
    err = _settle_by_commit(race, 1033)
    expect.text(_refused(err, "23P01", "s_xp_excl"), "yes",
                "14 partial exclusion constraint: the inside overlapping row got an exclusion_violation")
    expect.num(race.one("SELECT count(*) FROM s_xp WHERE active AND r && int4range(5, 15)"), 1,
               "14 partial exclusion constraint: exactly one active row overlaps [5,15)")
    expect.text(race.no_conflict(1034, "s_xp", _paused("int4range(40, 50)", "cq_block(1034, int4range(200, 201))", ", true"),
                                 "VALUES (int4range(45, 55), false)"), "0|returned",
                "14 partial exclusion constraint: an overlapping row outside the predicate does not wait")
    expect.text(race.one("SELECT count(*) FILTER (WHERE NOT active AND r && int4range(40, 50)) || ',' || "
                         "count(*) FILTER (WHERE active AND r = int4range(40, 50)) FROM s_xp"), "1,1",
                "14 partial exclusion constraint: the inactive overlapping row and T1's row are both kept")


def test_a_non_unique_index(race, expect):
    """#2192: a non-unique index checks no constraint, so it takes no key lock,
    and a same-key T2 must not wait while T1's statement runs."""
    race.run(race.s1, "CREATE TABLE s_nu (k int) USING pgcolumnar")
    race.run(race.s1, "CREATE INDEX s_nu_idx ON s_nu (k)")
    expect.text(race.no_conflict(1035, "s_nu", _paused("1", "cq_block(1035, -1)"), "VALUES (1)"), "0|returned",
                "15 non-unique index: a same-key inserter does not wait")
    expect.num(race.one("SELECT count(*) FROM s_nu WHERE k = 1"), 2,
               "15 non-unique index: both same-key rows are kept")


def _held(race):
    """yes once T2 waits at the hold point, or no when it does not within 2 s."""
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        if race.one("SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cc_s2' "
                    "AND state = 'active' AND wait_event = 'Extension'") == 1:
            return "yes"
        time.sleep(0.05)
    return "no"


def _retired(race, t, definition, keep, maint, insert, hold="marks"):
    """Fill t with the keys 1 to 10, delete all but keep, and run maint while T2's insert of
    key 7 is paused at hold: by default between a row's group and its delete marks.
    -> ("<paused before>,<and after>,<the first group is gone>", T2's error or None)"""
    race.watch.execute(f"CREATE TABLE {t} (k int4range, {definition}) USING pgcolumnar")
    race.watch.execute(f"INSERT INTO {t} SELECT int4range(g, g + 1) FROM generate_series(1,10) g")
    race.watch.execute(f"DELETE FROM {t} WHERE lower(k) <> {keep}")
    groups = f"FROM pgcolumnar.row_group WHERE storage_id = pgcolumnar.get_storage_id('{t}')"
    first = race.one(f"SELECT min(group_number) {groups}")
    race.run(race.s2, "SET pgcolumnar.row_lock_hold_ms = 3000")
    race.run(race.s2, f"SET pgcolumnar.row_lock_count_hold = '{hold}'")
    race.s2.start(insert)
    seen = _held(race)
    race.watch.execute(maint)
    gone = "yes" if race.one(f"SELECT count(*) {groups} AND group_number = {first}") == 0 else "no"
    seen = f"{seen},{_held(race)},{gone}"
    return seen, race.finish(race.s2)


def test_a_vacuum_retires_a_deleted_rows_group(race, expect):
    """#2721: the unique check reads a row's group and then its delete marks, each as
    committed at that moment. VACUUM retired the group between the two, its marks went
    with it, and the deleted row looked live: ON CONFLICT DO NOTHING lost the new row."""
    seen, _ = _retired(race, "s_rv", "CONSTRAINT s_rv_u UNIQUE (k)", 0, "VACUUM s_rv",
                       "INSERT INTO s_rv VALUES (int4range(7,8)) ON CONFLICT DO NOTHING")
    expect.text(seen, "yes,yes,yes",
                "premise: 16 VACUUM retires the group of a deleted row while T2's unique check has yet to read its delete marks")
    expect.num(race.one("SELECT count(*) FROM s_rv WHERE lower(k) = 7"), 1,
               "16 ON CONFLICT DO NOTHING keeps its row when VACUUM retires the group of a deleted row with the same key")


def test_a_compact_retires_a_deleted_rows_group(race, expect):
    """#2721: the same beside compact. A plain INSERT failed with a false 23505."""
    seen, err = _retired(race, "s_rc", "CONSTRAINT s_rc_u UNIQUE (k)", 0, "SELECT pgcolumnar.compact('s_rc')",
                         "INSERT INTO s_rc VALUES (int4range(7,8))")
    expect.text(seen, "yes,yes,yes",
                "premise: 17 compact retires the group of a deleted row while T2's unique check has yet to read its delete marks")
    expect.text(f"{err.sqlstate if err else 'no'}|{race.one('SELECT count(*) FROM s_rc WHERE lower(k) = 7')}", "no|1",
                "17 an INSERT gets no false unique_violation when compact retires the group of a deleted row with the same key")


def test_a_rewrite_moves_the_conflicting_row(race, expect):
    """#2721: a row that compact_rewrite moved is not deleted. Its new index entry may be on
    a page the check has passed, so to call the old one gone would let both rows in."""
    seen, err = _retired(race, "s_rx", "CONSTRAINT s_rx_x EXCLUDE USING gist (k WITH &&)", 7,
                         "SELECT pgcolumnar.compact_rewrite('s_rx', 0.0, 0)", "INSERT INTO s_rx VALUES (int4range(7,8))")
    expect.text(seen, "yes,yes,yes",
                "premise: 18 compact_rewrite moves a live row while T2's exclusion check has yet to read its delete marks")
    expect.text(f"{_refused(err, '23P01', 's_rx_x')}|{race.one('SELECT count(*) FROM s_rx WHERE lower(k) = 7')}", "yes|1",
                "18 an exclusion constraint still refuses an overlapping row when compact_rewrite moves the live one")


def test_a_delete_moves_the_marks_of_a_deleted_row(race, expect):
    """#2721: the group stays, and ordinary DELETEs of other rows replace its marks row until a
    new version is on another page, with an index entry of its own. T2 is paused with the old
    entry in hand: it finds a dead version there and nothing else, so the deleted row looked live."""
    race.watch.execute("CREATE TABLE s_rm (k int, CONSTRAINT s_rm_u UNIQUE (k)) USING pgcolumnar")
    race.watch.execute("INSERT INTO s_rm SELECT generate_series(1,1000)")
    race.watch.execute("DELETE FROM s_rm WHERE k = 7")
    page = ("SELECT split_part(ctid::text, ',', 1) FROM pgcolumnar.delete_vector "
            "WHERE storage_id = pgcolumnar.get_storage_id('s_rm')")
    before = race.one(page)
    race.run(race.s2, "SET pgcolumnar.row_lock_hold_ms = 5000")
    race.run(race.s2, "SET pgcolumnar.row_lock_count_hold = 'markrow'")
    race.s2.start("INSERT INTO s_rm VALUES (7) ON CONFLICT DO NOTHING")
    seen = _held(race)
    for k in range(101, 901):
        race.watch.execute(f"DELETE FROM s_rm WHERE k = {k}")
        if race.one(page) != before:
            break
    seen = f"{seen},{_held(race)},{'yes' if race.one(page) != before else 'no'}"
    race.finish(race.s2)
    expect.text(seen, "yes,yes,yes",
                "premise: 19 a DELETE puts the group's marks on another page while T2's unique check holds their old index entry")
    expect.num(race.one("SELECT count(*) FROM s_rm WHERE k = 7"), 1,
               "19 ON CONFLICT DO NOTHING keeps its row when a DELETE of another row moves the marks of a deleted row with the same key")


def test_a_rewrite_moves_the_row_before_the_check_looks_it_up(race, expect):
    """#2723: compact_rewrite moves the live row after T2's check has copied the index page with
    the row's old entry. The new entry is not in that copy, so both rows got in."""
    seen, err = _retired(race, "s_rf", "CONSTRAINT s_rf_x EXCLUDE USING gist (k WITH &&)", 7,
                         "SELECT pgcolumnar.compact_rewrite('s_rf', 0.0, 0)", "INSERT INTO s_rf VALUES (int4range(7,8))",
                         hold="entry")
    expect.text(seen, "yes,yes,yes",
                "premise: 20 compact_rewrite moves a live row while T2's exclusion check holds its old index entry")
    expect.text(f"{_refused(err, '23P01', 's_rf_x')}|{race.one('SELECT count(*) FROM s_rf WHERE lower(k) = 7')}", "yes|1",
                "20 an exclusion constraint refuses an overlapping row when compact_rewrite moves the live one before the check looks it up")


def test_a_moved_row_is_deleted_before_the_check_looks_it_up(race, expect):
    """#2723: the same, but the row is deleted in its new place. That it was moved is not enough."""
    seen, err = _retired(race, "s_rd", "CONSTRAINT s_rd_x EXCLUDE USING gist (k WITH &&)", 7,
                         "SELECT pgcolumnar.compact_rewrite('s_rd', 0.0, 0); DELETE FROM s_rd",
                         "INSERT INTO s_rd VALUES (int4range(7,8))", hold="entry")
    expect.text(seen, "yes,yes,yes",
                "premise: 21 compact_rewrite moves a row that is then deleted while T2's exclusion check holds its old index entry")
    expect.text(f"{err.sqlstate if err else 'no'}|{race.one('SELECT count(*) FROM s_rd WHERE lower(k) = 7')}", "no|1",
                "21 an exclusion constraint accepts a row when the overlapping one was moved by compact_rewrite and then deleted")


def _rolledback(race, t, catalog):
    """T1's conflicting row rolls back after T2's exclusion check has found it and before the
    check reads its value, and a VACUUM removes the group's rows of catalog. circle_ops asks
    for a recheck, so the check uses the value.
    -> ("<paused before>,<and after>,<no catalog row left>", "<count>:<row>" or the error)"""
    race.watch.execute(f"CREATE TABLE {t} (k circle, CONSTRAINT {t}_x EXCLUDE USING gist (k WITH &&)) USING pgcolumnar")
    race.run(race.s1, "BEGIN")
    race.run(race.s1, f"INSERT INTO {t} VALUES ('<(0,0),5>')")
    race.run(race.s1, f"SELECT count(*) FROM {t}")
    race.run(race.s2, "SET pgcolumnar.row_lock_hold_ms = 3000")
    race.run(race.s2, "SET pgcolumnar.row_lock_count_hold = 'decode'")
    race.s2.start(f"INSERT INTO {t} VALUES ('<(1,1),2>') ON CONFLICT DO NOTHING")
    seen = _held(race)
    race.run(race.s1, "ROLLBACK")
    race.watch.execute(f"VACUUM pgcolumnar.{catalog}")
    left = race.one(f"SELECT count(*) FROM pgcolumnar.{catalog} WHERE storage_id = pgcolumnar.get_storage_id('{t}')")
    seen = f"{seen},{_held(race)},{'yes' if left == 0 else 'no'}"
    err = race.finish(race.s2)
    if err:
        return seen, err.sqlstate or "lost connection"
    return seen, race.one(f"SELECT count(*) || ':' || coalesce(min(k::text), '-') FROM {t}")


def test_a_conflicting_insert_rolls_back_before_the_check_reads_it(race, expect):
    """#2727: the decode found no row and said nothing, so the check used a null pointer and
    the server crashed."""
    seen, got = _rolledback(race, "s_ra", "row_group")
    expect.text(seen, "yes,yes,yes",
                "premise: 22 the conflicting row's INSERT rolls back and its row group is vacuumed away while T2's exclusion check has yet to read the row")
    expect.text(got, "1:<(1,1),2>",
                "22 an exclusion check accepts a row when the conflicting INSERT rolls back before the check reads its value")


def test_a_rolled_back_rows_chunks_are_gone_before_the_check_reads_it(race, expect):
    """#2727: the same, but only the group's column chunks are vacuumed away: the check failed
    with XX001."""
    seen, got = _rolledback(race, "s_rb", "column_chunk")
    expect.text(seen, "yes,yes,yes",
                "premise: 23 the conflicting row's INSERT rolls back and its column chunks are vacuumed away while T2's exclusion check has yet to read the row")
    expect.text(got, "1:<(1,1),2>",
                "23 an exclusion check accepts a row when the column chunks of a rolled back conflicting row are gone")


def test_without_a_map_a_moved_row_stays_live(race, expect):
    """#2721, review of #2725: with a new library on an older installed SQL there is no
    row_forward, so a rewrite leaves no map. That a row is in no map then does not say it was
    deleted: to call it gone would let both rows in."""
    race.watch.execute("ALTER TABLE pgcolumnar.row_forward RENAME TO row_forward_hidden")
    try:
        seen, err = _retired(race, "s_nm", "CONSTRAINT s_nm_x EXCLUDE USING gist (k WITH &&)", 7,
                             "SELECT pgcolumnar.compact_rewrite('s_nm', 0.0, 0)", "INSERT INTO s_nm VALUES (int4range(7,8))")
    finally:
        race.watch.execute("ALTER TABLE pgcolumnar.row_forward_hidden RENAME TO row_forward")
    expect.text(seen, "yes,yes,yes",
                "premise: 24 compact_rewrite moves a live row without a map while T2's exclusion check has yet to read its delete marks")
    expect.text(f"{_refused(err, '23P01', 's_nm_x')}|{race.one('SELECT count(*) FROM s_nm WHERE lower(k) = 7')}", "yes|1",
                "24 an exclusion constraint still refuses an overlapping row when compact_rewrite moves the live one and there is no map")


def test_a_withdrawn_upsert_gives_the_keys_lock_back(race, expect):
    """#2736: T2's upsert misses the live row, because an UPDATE replaces it between the index
    entry and the row, so T2 tries its insert and takes the key's lock. T1 then updates the row
    and needs that lock for the new version. T2's insert meets the conflict and is withdrawn,
    and T2 goes to lock the row that T1 holds. T2 kept the key's lock: each waited for the other."""
    race.watch.execute("CREATE TABLE s_up (k int, n int, CONSTRAINT s_up_u UNIQUE (k)) USING pgcolumnar")
    race.watch.execute("INSERT INTO s_up VALUES (1, 0)")
    race.run(race.s2, "SET pgcolumnar.row_lock_hold_ms = 1500")
    race.run(race.s2, "SET pgcolumnar.row_lock_count_hold = 'entry'")
    race.run(race.s2, "SET pgcolumnar.unique_lock_hold_ms = 1500")
    race.s2.start("INSERT INTO s_up VALUES (1, 1) ON CONFLICT (k) DO UPDATE SET n = s_up.n + 1")
    seen = _held(race)
    race.watch.execute("UPDATE s_up SET n = 1 WHERE k = 1")
    locked = "no"
    for _ in range(200):
        if race.one("SELECT count(*) FROM pg_locks WHERE pid = %d AND locktype = 'advisory' AND objsubid = 103 AND granted"
                    % race.s2.conn.info.backend_pid):
            locked = "yes"
            break
        time.sleep(0.05)
    race.s1.start("UPDATE s_up SET n = n + 1 WHERE k = 1")
    errs = [race.finish(race.s1), race.finish(race.s2)]
    expect.text(f"{seen},{locked}", "yes,yes",
                "premise: 25 T2's upsert takes the key's lock for its insert although the row is there")
    expect.text(",".join(e.sqlstate for e in errs if e) or race.one("SELECT count(*) || ':' || max(n) FROM s_up"), "1:3",
                "25 an upsert whose insert is withdrawn does not deadlock with an UPDATE of the same row")


def _withdrawn(race, t, insert):
    """T2 opens a transaction whose ON CONFLICT DO NOTHING misses the live row of t, because an
    UPDATE replaces it between the index entry and the row. T2's insert is then withdrawn.
    -> whether T2 was paused at the index entry"""
    race.run(race.s2, "SET pgcolumnar.row_lock_hold_ms = 1500")
    race.run(race.s2, "SET pgcolumnar.row_lock_count_hold = 'entry'")
    race.run(race.s2, "BEGIN")
    race.s2.start(insert)
    seen = _held(race)
    race.watch.execute(f"UPDATE {t} SET n = 5 WHERE k = 1")
    race.finish(race.s2)
    return seen


def _advisory(race, cls, more=""):
    return race.one("SELECT count(*) FROM pg_locks WHERE pid = %d AND locktype = 'advisory' AND objsubid = %d AND granted %s"
                    % (race.s2.conn.info.backend_pid, cls, more))


def test_a_withdrawn_insert_leaves_no_lock_and_no_wait(race, expect):
    """#2736: the withdrawn row is dead whichever way T2 ends. So T2 holds neither the key's
    lock (class 103) nor the row's own (class 104), and nobody waits for the row."""
    race.watch.execute("CREATE TABLE s_wd (k int, n int, CONSTRAINT s_wd_u UNIQUE (k)) USING pgcolumnar")
    race.watch.execute("INSERT INTO s_wd VALUES (1, 0)")
    seen = _withdrawn(race, "s_wd", "INSERT INTO s_wd VALUES (1, 1) ON CONFLICT DO NOTHING")
    xid = race.one("SELECT count(*) FROM pg_stat_activity WHERE pid = %d AND backend_xid IS NOT NULL"
                   % race.s2.conn.info.backend_pid)
    rows = "SELECT string_agg(n::text, ',') FROM s_wd"
    expect.text(f"{seen},{xid},{race.one(rows)}", "yes,1,5",
                "premise: 26 T2's insert was withdrawn: its transaction has an id, and only the updated row is there")
    expect.text(f"{_advisory(race, 103)}|{_advisory(race, 104)}", "0|0",
                "26 a transaction holds no key lock and no row lock for an insert that ON CONFLICT withdrew")
    race.watch.execute("DELETE FROM s_wd WHERE k = 1")
    race.watch.execute("SET statement_timeout = '5s'")
    try:
        race.watch.execute("INSERT INTO s_wd VALUES (1, 9)")
    except psycopg.errors.QueryCanceled:
        pass    # the row count below is the check
    race.watch.execute("RESET statement_timeout")
    expect.text(race.one(rows) or "none", "9",
                "26 another session inserts the key without waiting for the transaction whose insert was withdrawn")
    race.run(race.s2, "ROLLBACK")


def test_a_withdrawn_insert_keeps_the_locks_of_nested_rows(race, expect):
    """#2736: an index expression can insert rows into another table while the attempt runs.
    Those rows stay, so the locks of their keys must stay when the attempt is withdrawn."""
    w = race.watch
    w.execute("CREATE TABLE s_log (id int, CONSTRAINT s_log_u UNIQUE (id)) USING pgcolumnar")
    w.execute("CREATE SEQUENCE s_seq")
    w.execute("CREATE FUNCTION nx_w(x int) RETURNS int LANGUAGE plpgsql VOLATILE AS $f$BEGIN "
              "IF current_setting('nx.go', true) = '1' THEN INSERT INTO s_log VALUES (nextval('s_seq')); END IF; "
              "RETURN x; END$f$")
    w.execute("CREATE FUNCTION nx_i(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $f$BEGIN RETURN nx_w(x); END$f$")
    w.execute("CREATE TABLE s_nx (k int, n int) USING pgcolumnar")
    w.execute("CREATE UNIQUE INDEX s_nx_u ON s_nx (nx_i(k))")
    w.execute("INSERT INTO s_nx VALUES (1, 0)")
    race.run(race.s2, "SET nx.go = '1'")
    seen = _withdrawn(race, "s_nx", "INSERT INTO s_nx VALUES (1, 1) ON CONFLICT DO NOTHING")
    locks = _advisory(race, 103, "AND classid = 's_log_u'::regclass")
    race.run(race.s2, "COMMIT")
    rows = race.one("SELECT count(*) FROM s_log")
    left = race.one("SELECT string_agg(n::text, ',') FROM s_nx")
    expect.text(f"{seen},{'yes' if rows > 1 else rows},{left}", "yes,yes,5",
                "premise: 27 the index expression inserted rows of its own while T2's insert was tried and withdrawn")
    expect.num(locks, rows, "27 a withdrawn insert gives back no key lock of the rows that its index expression inserted")


def test_a_delete_under_a_savepoint_can_roll_back_alone(race, expect):
    """#2736, review of #2738: a mark that a later subtransaction made can roll back alone, so a
    row that T1 inserted and then deleted under a savepoint is not gone yet: T2 has to wait. The
    key's lock is off in both sessions, because it makes T2 wait anyway."""
    race.watch.execute("CREATE TABLE s_sp (k int, n int, CONSTRAINT s_sp_u UNIQUE (k)) USING pgcolumnar")
    for s in (race.s1, race.s2):
        race.run(s, "SET pgcolumnar.enable_unique_insert_lock = off")
    for sql in ("BEGIN", "INSERT INTO s_sp VALUES (1, 1)", "SAVEPOINT s", "DELETE FROM s_sp WHERE k = 1",
                "SELECT count(*) FROM s_sp"):    # the count writes the mark
        race.run(race.s1, sql)
    race.s2.start("INSERT INTO s_sp VALUES (1, 99)")
    race.wait_blocked("cc_s2", asserted=True)
    waits = race.waiting("cc_s2")
    race.run(race.s1, "ROLLBACK TO s")
    race.run(race.s1, "COMMIT")
    err = race.finish(race.s2)
    left = race.one("SELECT string_agg(n::text, ',' ORDER BY n) FROM s_sp")
    expect.text(f"{waits}|{_refused(err, '23505', 's_sp_u')}|{left}", "1|yes|1",
                "28 an INSERT waits for a transaction that deleted its own row under a savepoint, and is refused when "
                "only the delete rolls back")


def _kept(race, t, am, end, conflict="", opts=""):
    """T1's UPDATE, which keeps every key, has changed row 1 and pauses at row 2 when T2 inserts
    key 1. Then T1 runs `end` and commits.
    -> "<sessions waiting>|<whether T2 got 23505>|<rows left>", as text."""
    race.watch.execute(f"CREATE TABLE {t} (k int, n int, CONSTRAINT {t}_u UNIQUE (k) {opts}) USING {am}")
    race.watch.execute(f"INSERT INTO {t} VALUES (1, 0), (2, 0)")
    race.pause_s1(2900, f"UPDATE {t} SET n = CASE k WHEN 2 THEN cq_block(2900, 1) ELSE 1 END")
    race.s2.start(f"INSERT INTO {t} VALUES (1, 9) {conflict}")
    race.wait_blocked("cc_s2", asserted=True)
    waits = race.waiting("cc_s2")
    race.release_s1(2900)
    for sql in end:
        race.run(race.s1, sql)
    race.run(race.s1, "COMMIT")
    err = race.finish(race.s2)
    left = race.one(f"SELECT string_agg(k || ':' || n, ',' ORDER BY k, n) FROM {t}")
    return f"{waits}|{_violated(err, t + '_u').split(' ')[0]}|{left}"


def test_an_insert_waits_for_an_update_that_kept_the_key(race, expect):
    """#2760, review of #2771: an UPDATE that keeps a row's key takes no lock of the key, and while
    its statement runs, its mark of the old version is in the shared table only. An INSERT of the
    key must wait for it, for the transaction may still delete the row. It failed at once."""
    seen = [_kept(race, f"s_kk_1_{am}", am, [f"DELETE FROM s_kk_1_{am} WHERE k = 1"])
            for am in ("pgcolumnar", "heap")]
    expect.text("  ".join(seen), "1|no|1:9,2:1  1|no|1:9,2:1",
                "29 an INSERT waits for an UPDATE statement that kept the key, and succeeds when that transaction "
                "then deletes the row, as on heap (#2760)")
    seen = [_kept(race, f"s_kk_2_{am}", am, []) for am in ("pgcolumnar", "heap")]
    expect.text("  ".join(seen), "1|yes|1:1,2:1  1|yes|1:1,2:1",
                "29 and it fails with 23505 only when that transaction commits with the key, as on heap (#2760)")
    # ON CONFLICT DO NOTHING skipped its row at once, and with T1's row deleted the key was lost
    seen = [_kept(race, f"s_kk_3_{am}", am, [f"DELETE FROM s_kk_3_{am} WHERE k = 1"], "ON CONFLICT DO NOTHING")
            for am in ("pgcolumnar", "heap")]
    expect.text("  ".join(seen), "1|no|1:9,2:1  1|no|1:9,2:1",
                "29 ON CONFLICT DO NOTHING waits for an UPDATE statement that kept the key, and inserts its row when "
                "that transaction then deletes the other, as on heap (#2760)")


def test_a_deferrable_constraint_keeps_the_lock_of_a_kept_key(race, expect):
    """#2760, review of #2771: an INSERT under a deferrable constraint enters its key before it
    waits. So an UPDATE that keeps the key still takes the key's lock there: without it, T1's next
    UPDATE of the row met T2's entry and waited for T2 at commit, while T2 waited for T1 (40P01)."""
    seen = [_kept(race, f"s_kk_4_{am}", am, [f"UPDATE s_kk_4_{am} SET n = n + 1 WHERE k = 1"], "",
                  "DEFERRABLE INITIALLY DEFERRED") for am in ("pgcolumnar", "heap")]
    expect.text("  ".join(seen), "1|yes|1:2,2:1  1|yes|1:2,2:1",
                "30 under a deferrable constraint, a transaction that updates a row twice and keeps its key does not "
                "deadlock with an INSERT of the key, which fails with 23505, as on heap (#2760)")
