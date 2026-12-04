"""pgcolumnar splits a text file into record-aligned ranges and loads it in parallel,
atomically. The pytest twin of `test/parallel_copy.sh`, every check by the shell's
name (#1341).

`pgcolumnar.file_split_offsets` must cut a file into ranges that start right after a
newline, cover the file, and, on a file with far more records than workers, are all
non-empty; loading the ranges one by one must give back the rows the file was written
from. `pgcolumnar.parallel_copy` must load a partitioned or a single columnar target
with the rows a single COPY gives, leave no prepared transaction behind, roll every
worker back when one fails, and refuse what it cannot load: a text partition key, an
unsorted file, a DEFAULT partition, more workers than prepared-transaction slots, a
missing file, a heap target, and a FIFO, which it must refuse rather than hang on.
Both functions read local files only, so both refuse an object-storage URL with
0A000, naming themselves and the URL (#1886). parallel_copy refuses after its INSERT
check and before it checks the target's kind, so a heap target gets 0A000. The
refusal covers s3a:// and s3n:// too, in any case (#1918). parallel_copy refuses more
than one worker for a single table with a unique index, which used to hang or fail
with a deadlock error (#2080). Each loader checks again under its own lock. On
PostgreSQL 18 and later that covers a temporal primary key, whose one index is both
unique and exclusion (#2200); the test declines before 18, which has no WITHOUT OVERLAPS.
Into a partitioned target, the key parser reads the fields up to the key with COPY's
text escapes, so files whose key or earlier fields hold escapes give heap COPY's outcome
and rows with 2 and 4 workers (#2202).

#2187. A CREATE INDEX that queues between the loaders' locks on the table must not
hang the load: pgcolumnar.parallel_copy_open_hold_ms holds every loader but the first
before it opens the table, so the index queues in that gap every run, and the load
must finish with the index built after it. A loader that exits before it opens the
table fails the load rather than hanging it. A cancelled load returns only once its
prepared transactions are gone, so the caller's next statement sees none. A single
table with an enabled user trigger on INSERT is refused with more than one worker,
by the calling backend and by each loader, and a loader's refusal carries its HINT.

THE DOCUMENTED WORKER COUNTS FIT A DEFAULT SERVER (#2093). Each load takes one
background worker slot per loader plus one for its coordinator, and the docs asked
for 8 workers, which failed at the default max_worker_processes of 8. Every explicit
worker count in a page's parallel_copy calls is read with this file's own regex and
loaded with, on the session cluster, which keeps that setting at its default.

THREE FIXES THE SHELL SHARES. The per-range loads are compared with the generator
that wrote the file, not with a single columnar COPY of it, which shares every defect
of the COPY path. A failed load must carry the loader's own message, not any message
with "failed" in it. And a backend that died does not pass as one that survived: a
fresh connection answers after crash recovery, so survival also reads the server log's
count of killed backends.

EVERY RANGE KEEPS THE FILE'S NEWLINE STYLE (#2189). COPY FROM takes LF or CRLF from
the file's first line and refuses a later line ending, or a \\.\\r\\n marker in an LF
file, whose style differs (22P04). A load whose range starts where the style changes
is refused with heap COPY's SQLSTATE and message too, and loads nothing.

A LOADER THAT FAILS CLOSES ITS FILE ONCE (#2083). The server log must carry no
"CloseTransientFile was not obtained" WARNING from the failed loads.

ON A PRIVATE DATABASE, built in the shell's order by a module fixture. Prepared
transactions are counted in that database only, so another file's leftover cannot
redden this one.
"""
import datetime
import os
import pathlib
import random
import re
import shutil
import tempfile
import threading
import time

import psycopg
import pytest

from pgc_cluster import Cluster, pick_port
from pgc_vacuity import query_error
from pgc_horizon import wait_older_xacts

DB = "pgc_parallel_copy"
DB_UTF8 = "pgc_parallel_copy_utf8"
GEN_F = "SELECT g AS id, 'host_'||(g%97)||'_x'||g AS txt FROM generate_series(1, {n}) g"
GEN_BIG = "SELECT g AS id, 'h'||g||'_'||repeat('x', 70000) AS txt FROM generate_series(1, 20) g"
GEN_NONL = "SELECT g AS id, 'r'||g AS txt FROM generate_series(1,1000) g"
LEAK = "SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()"
DK_RETRY_WANT = "retry 40P01 | after ROLLBACK 5000 | 5000 rows | 0 prepared | under 10 s"
LOADER = "backend_type = 'pgcolumnar parallel_copy loader'"
ROW_WAIT = f"SELECT count(*) FROM pg_stat_activity WHERE {LOADER} AND wait_event = 'transactionid'"
REMOTE_S3 = "s3://pgc-test/f1886/data.txt"
REMOTE_HTTP = "http://127.0.0.1:9/f1886/data.txt"
REMOTE_OTHER = ("https://127.0.0.1:9/f1886/data.txt", "gs://pgc-test/f1886/data.txt",
                "az://pgc-test/f1886/data.txt", "S3://pgc-test/f1886/data.txt")
HADOOP = ("s3a://pgc-test/f1918/data.txt", "s3n://pgc-test/f1918/data.txt")
HADOOP_CASE = ("S3A://pgc-test/f1918/data.txt", "S3n://pgc-test/f1918/data.txt")

# (reading key, the shell's check name)
STRUCTURE = (
    ("5000/1", "5000 rows / 1: offsets well-formed and newline-aligned"),
    ("5000/2", "5000 rows / 2: offsets well-formed and newline-aligned"),
    ("5000/3", "5000 rows / 3: offsets well-formed and newline-aligned"),
    ("5000/8", "5000 rows / 8: offsets well-formed and newline-aligned"),
    ("5000/16", "5000 rows / 16: offsets well-formed and newline-aligned"),
    ("big/4", "long lines >64kB / 4 workers: offsets well-formed and newline-aligned"),
    ("tiny/8", "5 rows / 8 workers: offsets well-formed and newline-aligned"),
    ("one/4", "1 row / 4 workers (edge smoke): offsets well-formed and newline-aligned"),
    ("nonl/4", "no trailing newline / 4 workers: offsets well-formed and newline-aligned"),
)
RECONSTRUCT = (
    ("5000/1", "5000 rows / 1: per-range loads reconstruct the whole file"),
    ("5000/2", "5000 rows / 2: per-range loads reconstruct the whole file"),
    ("5000/3", "5000 rows / 3: per-range loads reconstruct the whole file"),
    ("5000/8", "5000 rows / 8: per-range loads reconstruct the whole file"),
    ("5000/16", "5000 rows / 16: per-range loads reconstruct the whole file"),
    ("big/4", "long lines >64kB / 4 workers: per-range loads reconstruct the whole file"),
    ("tiny/8", "5 rows / 8 workers (empty ranges): per-range loads reconstruct the whole file"),
    ("one/4", "1 row / 4 workers (edge smoke): per-range loads reconstruct the whole file"),
    ("nonl/4", "no trailing newline / 4 workers: per-range loads reconstruct the whole file"),
)
SPLIT_REAL = (
    ("5000/2", "5000 rows / 2: split is real (interior offsets distinct, ranges non-empty)"),
    ("5000/3", "5000 rows / 3: split is real (interior offsets distinct, ranges non-empty)"),
    ("5000/8", "5000 rows / 8: split is real (interior offsets distinct, ranges non-empty)"),
    ("5000/16", "5000 rows / 16: split is real (interior offsets distinct, ranges non-empty)"),
    ("big/4", "long lines >64kB / 4 workers: split is real (interior offsets distinct, ranges non-empty)"),
)
LOAD_ROWS = (
    ("partitioned/1", "parallel_copy(partitioned, 1 workers): rows returned = 5000"),
    ("partitioned/2", "parallel_copy(partitioned, 2 workers): rows returned = 5000"),
    ("partitioned/4", "parallel_copy(partitioned, 4 workers): rows returned = 5000"),
    ("single/1", "parallel_copy(single table, 1 workers): rows returned = 5000"),
    ("single/2", "parallel_copy(single table, 2 workers): rows returned = 5000"),
    ("single/4", "parallel_copy(single table, 4 workers): rows returned = 5000"),
)
LOAD_ORACLE = (
    ("partitioned/1", "parallel_copy(partitioned, 1 workers): result == single-COPY oracle"),
    ("partitioned/2", "parallel_copy(partitioned, 2 workers): result == single-COPY oracle"),
    ("partitioned/4", "parallel_copy(partitioned, 4 workers): result == single-COPY oracle"),
    ("single/1", "parallel_copy(single table, 1 workers): result == single-COPY oracle"),
    ("single/2", "parallel_copy(single table, 2 workers): result == single-COPY oracle"),
    ("single/4", "parallel_copy(single table, 4 workers): result == single-COPY oracle"),
)
LOAD_LEAK = (
    ("partitioned/1", "parallel_copy(partitioned, 1 workers): no prepared-transaction leak"),
    ("partitioned/2", "parallel_copy(partitioned, 2 workers): no prepared-transaction leak"),
    ("partitioned/4", "parallel_copy(partitioned, 4 workers): no prepared-transaction leak"),
    ("single/1", "parallel_copy(single table, 1 workers): no prepared-transaction leak"),
    ("single/2", "parallel_copy(single table, 2 workers): no prepared-transaction leak"),
    ("single/4", "parallel_copy(single table, 4 workers): no prepared-transaction leak"),
)


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _want_refusal(fn, url):
    """The refusal #1886 promises for `fn` given `url`."""
    return f'0A000 columnar: {fn} does not read "{url}" | {fn} reads local files only. Use a local filesystem path.'


def _timeout(timeout):
    """-> connect() keywords that set statement_timeout to `timeout`, or none."""
    return {"options": f"-c statement_timeout={timeout}"} if timeout else {}


def _want_trigger(table, trigger):
    """The refusal #2187 promises for a single table with a trigger on INSERT."""
    return (f'0A000 pgcolumnar.parallel_copy cannot load "{table}" with more than one worker, '
            f'because it has trigger "{trigger}" on INSERT | Load it with workers => 1, or with COPY.')


def _want_unique(table):
    """The refusal #2080 promises for a single table with a unique index."""
    return (f'0A000 pgcolumnar.parallel_copy cannot load "{table}" with more than one worker, '
            'because it has a unique or exclusion index | Load it with workers => 1, or with COPY.')


class _Db:
    def __init__(self, dsn):
        self.dsn = dsn

    def run(self, sql):
        """A setup step. A failure is printed; the readings that need the step fail."""
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(sql)
        except psycopg.Error as exc:
            print(f"-- step failed: {_message(exc)}")

    def value(self, sql, timeout=None):
        """-> the first column of the first row, or the failure as a query_error().
        `timeout` is a statement_timeout, so a hang ends as an error."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, **_timeout(timeout)) as conn:
                row = conn.execute(sql).fetchone()
        except psycopg.Error as exc:
            return query_error(_message(exc))
        if row is None or row[0] is None:
            return query_error(f"no value from {sql}")
        return row[0]

    def set_hash(self, sql):
        """lib.sh's pgc_set_hash: md5 over the sorted rendered rows, EMPTY for none."""
        return self.value("SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                          f"FROM (SELECT _row::text AS t FROM ( {sql} ) _row) _s")

    def refused(self, sql, phrase, *alternatives):
        """-> "refused: <phrase>" when `sql` raised with `phrase`, or one of the
        alternatives, in its message (any case); the message when it has none of them;
        "noerror" when it did not raise; a query_error() when the server never answered."""
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(sql).fetchall()
        except psycopg.Error as exc:
            if not exc.sqlstate:
                return query_error(_message(exc))
            said = str(exc).lower()
            hit = any(p.lower() in said for p in (phrase,) + alternatives)
            return f"refused: {phrase}" if hit else str(exc)
        return "noerror"

    def bad_names(self, sql):
        """-> the distinct bad_* words in the error `sql` raised, sorted and space-joined;
        "noerror" when it did not raise; a query_error() when the server never answered."""
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(sql).fetchall()
        except psycopg.Error as exc:
            if not exc.sqlstate:
                return query_error(_message(exc))
            return " ".join(sorted(set(re.findall(r"bad_[a-z]+", str(exc)))))
        return "noerror"

    def remote_refusal(self, sql, timeout=None, options=""):
        """-> "SQLSTATE message | hint" of the error `sql` raised, or "no error (...)".
        `timeout` is a statement_timeout, so a hang ends as an error. `options`
        adds more "-c name=value" settings."""
        kw = _timeout(timeout)
        if options:
            kw["options"] = f"{kw.get('options', '')} {options}".strip()
        try:
            with psycopg.connect(self.dsn, autocommit=True, **kw) as conn:
                row = conn.execute(sql).fetchone()
        except psycopg.Error as exc:
            if not exc.sqlstate:
                return query_error(_message(exc))
            return f"{exc.sqlstate} {exc.diag.message_primary} | {exc.diag.message_hint or 'no hint'}"
        return f"no error ({row[0] if row else None})"

    def unique_index_after_check(self, path, table="t_ur", workers=2, ddl=None, reader=None):
        """-> remote_refusal() of a `workers`-worker parallel_copy into `table`
        (which must exist) that gains a unique index after the calling backend's
        check, with "worker N" for the worker number, which varies. `ddl` is a list
        of statements to run there instead of creating the index."""
        out = {}
        try:
            with psycopg.connect(self.dsn, autocommit=True) as lk:
                lk.execute("BEGIN")
                lk.execute(f"LOCK TABLE {table} IN SHARE MODE")
                read = reader or self.remote_refusal
                load = threading.Thread(target=lambda: out.setdefault("got", read(
                    f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', {workers})",
                    timeout="20s")))
                load.start()
                lk.execute("DO $$ BEGIN FOR i IN 1..200 LOOP "
                           "EXIT WHEN EXISTS (SELECT 1 FROM pg_locks "
                           f"WHERE relation = '{table}'::regclass AND NOT granted); "
                           "PERFORM pg_sleep(0.05); END LOOP; END $$")
                for stmt in ddl or [f"CREATE UNIQUE INDEX {table}_id ON {table} (id)"]:
                    lk.execute(stmt)
                lk.execute("COMMIT")
                load.join()
        except psycopg.Error as exc:
            return query_error(_message(exc))
        return re.sub(r"worker \d+ failed", "worker N failed", out.get("got", "no result"))

    def ddl_outcome(self, sql, timeout=None, options=""):
        """-> "no error (<command tag>)" when `sql` ran, else remote_refusal()'s "SQLSTATE message | hint".
        `options` adds "-c name=value" settings."""
        kw = _timeout(timeout)
        if options:
            kw["options"] = f"{kw.get('options', '')} {options}".strip()
        try:
            with psycopg.connect(self.dsn, autocommit=True, **kw) as conn:
                cur = conn.execute(sql)
        except psycopg.Error as exc:
            if not exc.sqlstate:
                return query_error(_message(exc))
            return f"{exc.sqlstate} {exc.diag.message_primary} | {exc.diag.message_hint or 'no hint'}"
        return f"no error ({cur.statusmessage})"

    def _hold(self, ms):
        """Hold every loader but the first `ms` ms before it opens its table, or reset."""
        if ms:
            self.run(f"ALTER DATABASE {DB} SET pgcolumnar.parallel_copy_open_hold_ms = {ms}")
        else:
            self.run(f"ALTER DATABASE {DB} RESET pgcolumnar.parallel_copy_open_hold_ms")

    def _poll(self, sql, done, tries=100):
        """-> the last value of `sql`, read every 50 ms until done(value) or `tries` reads."""
        got = None
        for _ in range(tries):
            got = self.value(sql)
            if done(got):
                break
            time.sleep(0.05)
        return got

    def _loaders_on(self, table):
        """-> "H held, W waiting": the loaders' locks on `table`. A loader that has
        prepared holds its lock with no process (pid is null)."""
        return self.value("SELECT count(*) FILTER (WHERE l.granted) || ' held, ' || "
                          "count(*) FILTER (WHERE NOT l.granted) || ' waiting' "
                          f"FROM pg_locks l LEFT JOIN pg_stat_activity a USING (pid) "
                          f"WHERE l.relation = '{table}'::regclass AND (l.pid IS NULL OR a.{LOADER})")

    def index_mid_open(self, path, table, workers, ddl):
        """-> (what the loaders held when `ddl` queued, "load | ddl | rows | valid | leak").
        Every loader but the first is held 4 s before it opens `table`; `ddl` runs once
        the first holds its lock, so it queues between the loaders' requests (#2187)."""
        out = {}
        self._hold(4000)
        try:
            load = threading.Thread(target=lambda: out.setdefault("load", self.remote_refusal(
                f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', {workers})", timeout="15s")))
            load.start()
            got = None
            for _ in range(100):
                got = self._loaders_on(table)
                if isinstance(got, str) and not got.startswith("0 held"):
                    break
                time.sleep(0.05)
            ddl_t = threading.Thread(target=lambda: out.setdefault("ddl", self.ddl_outcome(ddl, timeout="15s")))
            ddl_t.start()
            waiting = f"SELECT count(*) FROM pg_locks WHERE relation = '{table}'::regclass AND mode = 'ShareLock' AND NOT granted"
            self._poll(waiting, lambda g: g == 1)
            seen = f"loaders {self._loaders_on(table)}, index {self.value(waiting)} waiting"
            load.join()
            ddl_t.join()
        finally:
            self._hold(0)
        rows = self.value(f"SELECT count(*) FROM {table}")
        valid = self.value(f"SELECT indisvalid::text FROM pg_index WHERE indexrelid = '{table}_id'::regclass")
        valid = {"true": "t", "false": "f"}.get(valid, valid)
        return seen, (f"{out.get('load', 'no result')} | {out.get('ddl', 'no result')} | {rows} | "
                      f"valid {valid} | leak {self.value(LEAK)}")

    def gone_load(self, path, table):
        """-> "load | rows | leak" of a 2-worker load whose second loader is terminated
        while it is held before opening `table` (#2187)."""
        out = {}
        self._hold(4000)
        try:
            load = threading.Thread(target=lambda: out.setdefault("load", self.remote_refusal(
                f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2)", timeout="15s")))
            load.start()
            victim = None
            for _ in range(100):
                held = self._loaders_on(table)
                if isinstance(held, str) and held.startswith("1 held"):
                    victim = self.value(f"SELECT pid FROM pg_stat_activity WHERE {LOADER} AND pid NOT IN "
                                        f"(SELECT pid FROM pg_locks WHERE relation = '{table}'::regclass AND pid IS NOT NULL)")
                    if isinstance(victim, int):
                        break
                time.sleep(0.05)
            self.value(f"SELECT pg_terminate_backend({victim})")
            load.join()
        finally:
            self._hold(0)
        return (f"{out.get('load', 'no result')} | {self.value(f'SELECT count(*) FROM {table}')} | "
                f"leak {self.value(LEAK)}")

    def cancelled_load(self, path, table, ref):
        """-> (what was seen before the cancel, "error | prepared seen by the same session").
        Another session locks row 1 of `ref`, which the first loader's foreign-key check
        needs; the second loader prepares; statement_timeout cancels the load (#2187).
        `<table>_load` catches the 57014 in plpgsql and counts the prepared transactions
        in the caller's backend at once, so the reading does not race the client."""
        seen = None
        try:
            with psycopg.connect(self.dsn, autocommit=True) as lk:
                lk.execute("BEGIN")
                lk.execute(f"SELECT id FROM {ref} WHERE id = 1 FOR UPDATE")
                out = {}

                def go():
                    try:
                        with psycopg.connect(self.dsn, autocommit=True, **_timeout("6s")) as conn:
                            out["got"] = conn.execute(f"SELECT {table}_load('{path}')").fetchone()[0]
                    except psycopg.Error as exc:
                        out["err"] = query_error(_message(exc))

                load = threading.Thread(target=go)
                load.start()
                for _ in range(100):
                    seen = f"prepared {self.value(LEAK)}, loaders waiting on a row {self.value(ROW_WAIT)}"
                    if seen == "prepared 1, loaders waiting on a row 1":
                        break
                    time.sleep(0.05)
                load.join()
                lk.execute("COMMIT")
        except psycopg.Error as exc:
            return seen, query_error(_message(exc))
        return seen, out.get("got", out.get("err", "no result"))

    def remote_detail(self, sql, timeout=None):
        """-> "SQLSTATE | DETAIL" of the error `sql` raised, or "no error (...)"."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, **_timeout(timeout)) as conn:
                row = conn.execute(sql).fetchone()
        except psycopg.Error as exc:
            if not exc.sqlstate:
                return query_error(_message(exc))
            return f"{exc.sqlstate} | {exc.diag.message_detail or ''}"
        return f"no error ({row[0] if row else None})"

    def _no_coordinator(self):
        self._poll("SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE 'pgcolumnar parallel_copy%'",
                   lambda g: g == 0, tries=300)

    def dedup_lock_probe(self, path, table):
        """-> "error | time | rows | prepared": a dedup load under the caller's ACCESS
        EXCLUSIVE lock on pgcolumnar.load_fingerprint and a 4 s statement_timeout. A
        watchdog cancels the caller again at 12 s, so the old hang reads as an error."""
        out = {}
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                pid = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
                dog = threading.Timer(12, lambda: self.value(f"SELECT pg_cancel_backend({pid})"))
                dog.start()
                conn.execute("BEGIN")
                conn.execute("LOCK pgcolumnar.load_fingerprint IN ACCESS EXCLUSIVE MODE")
                conn.execute("SET statement_timeout = '4s'")
                t0 = time.monotonic()
                try:
                    conn.execute(f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2, dedup => true)")
                    out["err"] = "no error"
                except psycopg.Error as exc:
                    out["err"] = f"{exc.sqlstate} {exc.diag.message_primary}"
                took = time.monotonic() - t0
                dog.cancel()
                conn.execute("ROLLBACK")
        except psycopg.Error as exc:
            return query_error(_message(exc))
        self._no_coordinator()
        when = "under 10 s" if took < 10 else f"took {int(took * 1000)} ms"
        return f"{out['err']} | {when} | {self.value(f'SELECT count(*) FROM {table}')} rows | {self.value(LEAK)} prepared"

    def share_wait_probe(self, path, table):
        """-> "error | time | prepared": another session holds SHARE on `table` for 8 s,
        from its own thread so it lets go whatever the load does, while a load runs
        under a 2 s statement_timeout."""
        held = threading.Event()

        def hold():
            try:
                with psycopg.connect(self.dsn, autocommit=True) as lk:
                    lk.execute("BEGIN")
                    lk.execute(f"LOCK TABLE {table} IN SHARE MODE")
                    held.set()
                    lk.execute("SELECT pg_sleep(8)")
                    lk.execute("COMMIT")
            except psycopg.Error:
                held.set()

        holder = threading.Thread(target=hold)
        holder.start()
        held.wait(10)
        t0 = time.monotonic()
        got = self.remote_refusal(f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2)", timeout="2s")
        took = time.monotonic() - t0
        holder.join()
        when = "under 5 s" if took < 5 else f"took {int(took * 1000)} ms"
        return f"{str(got).split(' | ')[0]} | {when} | {self.value(LEAK)} prepared"

    def lost_one_of_three(self, path, table):
        """-> "load | ddl | rows | leak": 3 workers held 4 s, the second terminated
        before it opens `table`, then CREATE INDEX queues (#2219 review)."""
        out = {}
        self._hold(4000)
        try:
            load = threading.Thread(target=lambda: out.setdefault("load", self.remote_refusal(
                f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 3)", timeout="15s")))
            load.start()
            victim = None
            for _ in range(100):
                held = self._loaders_on(table)
                if (isinstance(held, str) and held.startswith("1 held")
                        and self.value(f"SELECT count(*) FROM pg_stat_activity WHERE {LOADER}") == 3):
                    victim = self.value(f"SELECT pid FROM pg_stat_activity WHERE {LOADER} AND pid NOT IN "
                                        f"(SELECT pid FROM pg_locks WHERE relation = '{table}'::regclass "
                                        "AND pid IS NOT NULL) ORDER BY pid LIMIT 1")
                    if isinstance(victim, int):
                        break
                time.sleep(0.05)
            self.value(f"SELECT pg_terminate_backend({victim})")
            ddl = threading.Thread(target=lambda: out.setdefault("ddl", self.ddl_outcome(
                f"CREATE INDEX {table}_id ON {table} (id)", timeout="15s")))
            ddl.start()
            load.join()
            ddl.join()
        finally:
            self._hold(0)
        got = re.sub(r"worker \d+ failed", "worker N failed", str(out.get("load", "no result")))
        return (f"{got} | {out.get('ddl', 'no result')} | {self.value(f'SELECT count(*) FROM {table}')} | "
                f"leak {self.value(LEAK)}")

    def dedup_retry_probe(self, path, table):
        """-> "first error | retry | rows | prepared": another session holds EXCLUSIVE on
        pgcolumnar.load_fingerprint for 8 s while a dedup load runs under a 3 s
        statement_timeout; then the same file is loaded again with dedup (#2219)."""
        held = threading.Event()

        def hold():
            try:
                with psycopg.connect(self.dsn, autocommit=True) as lk:
                    lk.execute("BEGIN")
                    lk.execute("LOCK pgcolumnar.load_fingerprint IN EXCLUSIVE MODE")
                    held.set()
                    lk.execute("SELECT pg_sleep(8)")
                    lk.execute("COMMIT")
            except psycopg.Error:
                held.set()

        holder = threading.Thread(target=hold)
        holder.start()
        held.wait(10)
        first = self.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2, dedup => true)", timeout="3s")
        holder.join()
        self._no_coordinator()
        notices = []
        try:
            with psycopg.connect(self.dsn, autocommit=True, **_timeout("30s")) as conn:
                conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
                retry = conn.execute(
                    f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2, dedup => true)").fetchone()[0]
        except psycopg.Error as exc:
            retry = query_error(_message(exc))
        skip = any(f'skipped a load already applied to "{table}"' in n for n in notices)
        return (f"first {str(first).split(' ')[0]} | retry {retry} "
                f"{'with' if skip else 'without'} the skip NOTICE | "
                f"{self.value(f'SELECT count(*) FROM {table}')} rows | {self.value(LEAK)} prepared")

    def _fp_rows(self, table):
        return self.value(f"SELECT count(*) FROM pgcolumnar.load_fingerprint WHERE relation_oid = '{table}'::regclass")

    def caller_lock_record_probe(self, path, table):
        """-> "error | time | rows | fingerprints | prepared": the caller holds SHARE on
        pgcolumnar.load_fingerprint during a dedup load under a 3 s timeout, then rolls
        back. A watchdog cancels the caller again at 25 s (#2219, third review)."""
        out = {}
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                pid = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
                dog = threading.Timer(25, lambda: self.value(f"SELECT pg_cancel_backend({pid})"))
                dog.start()
                conn.execute("BEGIN")
                conn.execute("LOCK pgcolumnar.load_fingerprint IN SHARE MODE")
                conn.execute("SET statement_timeout = '3s'")
                t0 = time.monotonic()
                try:
                    conn.execute(f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2, dedup => true)")
                    out["err"] = "no error"
                except psycopg.Error as exc:
                    out["err"] = f"{exc.sqlstate} {exc.diag.message_primary}"
                took = time.monotonic() - t0
                dog.cancel()
                conn.execute("ROLLBACK")
        except psycopg.Error as exc:
            return query_error(_message(exc))
        self._no_coordinator()
        when = "under 8 s" if took < 8 else f"took {int(took * 1000)} ms"
        return (f"{out['err']} | {when} | {self.value(f'SELECT count(*) FROM {table}')} rows | "
                f"{self._fp_rows(table)} fingerprint | {self.value(LEAK)} prepared")

    def other_lock_record_probe(self, path, table):
        """-> "error | time | fingerprints | retry | rows": another session holds EXCLUSIVE
        on pgcolumnar.load_fingerprint for 16 s during a dedup load under a 2 s timeout;
        then the same file is loaded again with dedup (#2219, third review)."""
        held = threading.Event()

        def hold():
            try:
                with psycopg.connect(self.dsn, autocommit=True) as lk:
                    lk.execute("BEGIN")
                    lk.execute("LOCK pgcolumnar.load_fingerprint IN EXCLUSIVE MODE")
                    held.set()
                    lk.execute("SELECT pg_sleep(16)")
                    lk.execute("COMMIT")
            except psycopg.Error:
                held.set()

        holder = threading.Thread(target=hold)
        holder.start()
        held.wait(10)
        t0 = time.monotonic()
        first = self.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2, dedup => true)", timeout="2s")
        took = time.monotonic() - t0
        holder.join()
        self._no_coordinator()
        notices = []
        try:
            with psycopg.connect(self.dsn, autocommit=True, **_timeout("30s")) as conn:
                conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
                again = conn.execute(
                    f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2, dedup => true)").fetchone()[0]
        except psycopg.Error as exc:
            again = query_error(_message(exc))
        skip = any(f'skipped a load already applied to "{table}"' in n for n in notices)
        when = "under 6 s" if took < 6 else f"took {int(took * 1000)} ms"
        return (f"{str(first).split(' | ')[0]} | {when} | {self._fp_rows(table)} fingerprint | "
                f"retry {'skipped' if skip else f'not skipped ({again})'} | "
                f"{self.value(f'SELECT count(*) FROM {table}')} rows")

    # ---- #2229: the caller takes the workers' lock, and waits in the lock manager ----

    def _session(self, app, stmts):
        """Run `stmts` in order on one connection named `app`, as psql -c does: an error
        is recorded and the rest still run, so a failed transaction rolls back at its
        COMMIT. -> ("SQLSTATE message" of the first error or "", the last value read)."""
        err, last = "", None
        try:
            with psycopg.connect(self.dsn, autocommit=True, application_name=app) as conn:
                for stmt in stmts:
                    try:
                        cur = conn.execute(stmt)
                        if cur.description:
                            row = cur.fetchone()
                            last = row[0] if row else None
                    except psycopg.Error as exc:
                        if not exc.sqlstate:
                            return query_error(_message(exc)), last
                        err = err or f"{exc.sqlstate} {exc.diag.message_primary}"
        except psycopg.Error as exc:
            return query_error(_message(exc)), last
        return err, last

    def _wait_lock(self, app, table, mode):
        """Return once the session named `app` holds `mode` on `table` (up to 5 s)."""
        self._poll("SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) "
                   f"WHERE a.application_name = '{app}' AND l.relation = '{table}'::regclass "
                   f"AND l.mode = '{mode}' AND l.granted", lambda g: g == 1)

    def _holder(self, table, seconds):
        """-> a started thread in which another session holds SHARE on `table` for
        `seconds`; returns once it holds it."""
        t = threading.Thread(target=lambda: self._session("pcopy_dk_h", [
            "BEGIN", f"LOCK TABLE {table} IN SHARE MODE", f"SELECT pg_sleep({seconds})", "COMMIT"]))
        t.start()
        self._wait_lock("pcopy_dk_h", table, "ShareLock")
        return t

    @staticmethod
    def _under(took, limit):
        return f"under {limit} s" if took < limit else f"took {int(took * 1000)} ms"

    @staticmethod
    def _queued(table, mode=None):
        """A DO block that returns once a lock request on `table` (in `mode`) queues."""
        cond = f" AND mode = '{mode}'" if mode else ""
        return ("DO $$ BEGIN FOR i IN 1..400 LOOP EXIT WHEN EXISTS (SELECT 1 FROM pg_locks "
                f"WHERE relation = '{table}'::regclass{cond} AND NOT granted); "
                "PERFORM pg_sleep(0.02); END LOOP; END $$")

    def dk_cycle(self, path, hold, index):
        """-> "outcome | time | consistency | prepared": A runs `hold` on t_dk, waits until
        a lock request on t_dk queues, then asks for SHARE on t_dk4, which B wrote before
        its parallel_copy into t_dk. `index` is true when `hold` builds an index."""
        self.run("DROP TABLE IF EXISTS t_dk, t_dk4; CREATE TABLE t_dk (id int, txt text) USING pgcolumnar; "
                 "CREATE TABLE t_dk4 (id int, txt text) USING pgcolumnar; INSERT INTO t_dk4 VALUES (1, 'a')")
        out = {}
        a = threading.Thread(target=lambda: out.setdefault("a", self._session("pcopy_dk_a", [
            "SET statement_timeout = '20s'", "BEGIN", hold, self._queued("t_dk"),
            "LOCK TABLE t_dk4 IN SHARE MODE", "COMMIT"])))
        a.start()
        self._wait_lock("pcopy_dk_a", "t_dk", "ShareLock")
        t0 = time.monotonic()
        out["b"] = self._session("pcopy_dk_b", [
            "BEGIN", "INSERT INTO t_dk4 VALUES (2, 'b')", "SET statement_timeout = '10s'",
            f"SELECT pgcolumnar.parallel_copy('t_dk'::regclass, '{path}', 2)", "COMMIT"])
        a.join()
        took = time.monotonic() - t0
        ea, eb = (str(out[k][0]).split(" ")[0] for k in ("a", "b"))
        if (ea == "40P01" and not eb) or (eb == "40P01" and not ea):
            outcome = "one side 40P01, the other committed"
        else:
            outcome = f"A {ea or 'committed'}, B {eb or 'committed'}"
        got = (self.value("SELECT count(*) FROM t_dk"), self.value("SELECT count(*) FROM t_dk4"),
               self.value("SELECT count(*) FROM pg_index WHERE indrelid = 't_dk'::regclass AND indisvalid"))
        want = ((5000, 2) if not eb else (0, 1)) + ((1,) if index and not ea else (0,))
        same = "consistent" if got == want else f"rows {got[0]}, t_dk4 {got[1]}, index {got[2]}; want {want}"
        return f"{outcome} | {self._under(took, 5)} | {same} | {self.value(LEAK)} prepared"

    def dk_lock_timeout(self, path, target, locked):
        """-> "error | time | rows | prepared": another session holds SHARE on `locked`
        for 6 s; the caller's lock_timeout is 1 s."""
        holder = self._holder(locked, 6)
        t0 = time.monotonic()
        got = self.remote_refusal(f"SELECT pgcolumnar.parallel_copy('{target}'::regclass, '{path}', 2)",
                                  timeout="10s", options="-c lock_timeout=1s")
        took = time.monotonic() - t0
        holder.join()
        return (f"{str(got).split(' | ')[0]} | {self._under(took, 4)} | "
                f"{self.value(f'SELECT count(*) FROM {target}')} rows | {self.value(LEAK)} prepared")

    def dk_early(self, path, target, locked):
        """-> (what the caller waited on, "load | rows | prepared"): another session holds
        SHARE on `locked` for 6 s, with no cycle; the caller has no lock_timeout. The
        reading must hold for a second after it is first seen."""
        self.run(f"TRUNCATE {target}")
        holder = self._holder(locked, 6)
        out = {}

        def load():
            try:
                with psycopg.connect(self.dsn, autocommit=True, application_name="pcopy_dk_e",
                                     **_timeout("15s")) as conn:
                    sql = f"SELECT pgcolumnar.parallel_copy('{target}'::regclass, '{path}', 2)"
                    out["load"] = f"no error ({conn.execute(sql).fetchone()[0]})"
            except psycopg.Error as exc:
                out["load"] = (f"{exc.sqlstate} {exc.diag.message_primary} | {exc.diag.message_hint or 'no hint'}"
                               if exc.sqlstate else query_error(_message(exc)))

        def sample():
            return self.value(
                "SELECT 'caller ' || coalesce((SELECT coalesce(wait_event_type, '') || ':' || coalesce(wait_event, '') "
                "FROM pg_stat_activity WHERE application_name = 'pcopy_dk_e'), '') || ', workers ' || "
                "(SELECT count(*) FROM pg_stat_activity WHERE backend_type LIKE 'pgcolumnar parallel_copy%')")

        t = threading.Thread(target=load)
        t.start()
        want = "caller Lock:relation, workers 0"
        seen = None
        for _ in range(40):
            seen = sample()
            if seen == want:
                break
            time.sleep(0.05)
        if seen == want:
            t1 = time.monotonic()
            while time.monotonic() - t1 < 1.0:
                now = sample()
                if now != seen:
                    seen = f"then {now}"
                    break
                time.sleep(0.05)
        t.join()
        holder.join()
        return seen, (f"{out.get('load', 'no result')} | {self.value(f'SELECT count(*) FROM {target}')} rows | "
                      f"{self.value(LEAK)} prepared")

    def dk_refusal(self, path, setup, target, locked):
        """-> "error | time": the caller runs `setup`, then parallel_copy into `target`,
        while another session holds SHARE on `locked` for 5 s."""
        holder = self._holder(locked, 5)
        t0 = time.monotonic()
        err, _ = self._session("pcopy_dk_r", [
            "BEGIN", setup, "SET statement_timeout = '10s'",
            f"SELECT pgcolumnar.parallel_copy('{target}'::regclass, '{path}', 2)", "ROLLBACK"])
        took = time.monotonic() - t0
        holder.join()
        return f"{err} | {self._under(took, 3)}"

    def dk_queue(self, path):
        """-> "load | ddl | rows | index valid | prepared | time": the caller holds ROW
        EXCLUSIVE on t_dq and waits until CREATE INDEX queues behind it, then loads."""
        self.run("DROP TABLE IF EXISTS t_dq; CREATE TABLE t_dq (id int, txt text) USING pgcolumnar")
        out = {}
        t0 = time.monotonic()
        b = threading.Thread(target=lambda: out.setdefault("b", self._session("pcopy_dk_q", [
            "BEGIN", "LOCK TABLE t_dq IN ROW EXCLUSIVE MODE", self._queued("t_dq", "ShareLock"),
            "SET statement_timeout = '10s'", f"SELECT pgcolumnar.parallel_copy('t_dq'::regclass, '{path}', 2)",
            "COMMIT"])))
        b.start()
        self._wait_lock("pcopy_dk_q", "t_dq", "RowExclusiveLock")
        ddl = self.ddl_outcome("CREATE INDEX t_dq_id ON t_dq (id)", timeout="20s")
        b.join()
        took = time.monotonic() - t0
        err, last = out["b"]
        valid = self.value("SELECT indisvalid::text FROM pg_index WHERE indexrelid = 't_dq_id'::regclass")
        valid = {"true": "t", "false": "f"}.get(valid, valid)
        return (f"{err or f'no error ({last})'} | {ddl} | {self.value('SELECT count(*) FROM t_dq')} | "
                f"valid {valid} | {self.value(LEAK)} prepared | {self._under(took, 8)}")

    def dk_part_index(self, path):
        """-> "load | ddl | rows | index valid | prepared": the second loader is held 3 s;
        once the first has the parent, CREATE INDEX on the second partition runs."""
        out = {}
        self._hold(3000)
        try:
            load = threading.Thread(target=lambda: out.setdefault("load", self.remote_refusal(
                f"SELECT pgcolumnar.parallel_copy('t_dpi'::regclass, '{path}', 2)", timeout="15s")))
            load.start()
            for _ in range(100):
                got = self._loaders_on("t_dpi")
                if isinstance(got, str) and not got.startswith("0 held"):
                    break
                time.sleep(0.05)
            ddl = self.ddl_outcome("CREATE INDEX t_dpi_2_id ON t_dpi_2 (id)", timeout="20s")
            load.join()
        finally:
            self._hold(0)
        valid = self.value("SELECT indisvalid::text FROM pg_index WHERE indexrelid = 't_dpi_2_id'::regclass")
        valid = {"true": "t", "false": "f"}.get(valid, valid)
        return (f"{out.get('load', 'no result')} | {ddl} | {self.value('SELECT count(*) FROM t_dpi')} | "
                f"valid {valid} | {self.value(LEAK)} prepared")

    def dk_own(self, path, setup, table, workers):
        """-> "SQLSTATE | time | rows | prepared": the caller runs `setup`, then
        parallel_copy into `table` under a 10 s statement_timeout (#2216)."""
        t0 = time.monotonic()
        err, _ = self._session("pcopy_dk_o", [
            "BEGIN", setup, "SET statement_timeout = '10s'",
            f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', {workers})", "ROLLBACK"])
        took = time.monotonic() - t0
        return (f"{str(err).split(' ')[0]} | {self._under(took, 5)} | "
                f"{self.value(f'SELECT count(*) FROM {table}')} rows | {self.value(LEAK)} prepared")

    def _lock_named(self, detail, reached):
        """-> "MODE on TABLE": the first lock in a deadlock DETAIL that is not a run
        lock (class 107). A relation by its name; a storage-row lock (class 102) as
        "the storage of `reached`" when its key is `reached`'s storage id (#2216)."""
        for m in re.finditer(r"waits for (\w+) on (?:relation (\d+)|advisory lock \[(\d+),(\d+),(\d+),(\d+)\])",
                             detail or ""):
            mode, rel, _db, hi, lo, cls = m.groups()
            if rel:
                name = self.value(f"SELECT coalesce((SELECT relname::text FROM pg_class WHERE oid = {rel}),"
                                  f" 'relation {rel}')")
                return f"{mode} on {name}"
            if cls == "107":
                continue
            if cls == "102":
                key = int(hi) * 4294967296 + int(lo)
                sid = self.value(f"SELECT pgcolumnar.get_storage_id('{reached}')")
                return f"{mode} on " + (f"the storage of {reached}" if sid == key else f"storage {key}")
            return f"{mode} on advisory lock [{_db},{hi},{lo},{cls}]"
        return "no lock named"

    def dk_retry(self, path, setup, table, workers, reached, deadlock_timeout):
        """-> ("names LOCK | first SQLSTATE", first message, "retry SQLSTATE | after ROLLBACK result |
        rows | prepared | time"): in one transaction the caller runs `setup`, then
        parallel_copy into `table` with its deadlock_timeout at `deadlock_timeout` (3 s
        makes a lone loader, at 1 s, the victim, so the caller relays its DETAIL; with 2
        workers at 1 s the caller is the victim), then again after ROLLBACK TO SAVEPOINT
        with the default; after ROLLBACK it loads once more. Each load
        under a 10 s statement_timeout (#2216)."""
        load = f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', {workers})"
        got = []    # per load: (SQLSTATE, message, DETAIL) or ("", value, "")
        t0 = time.monotonic()
        try:
            with psycopg.connect(self.dsn, autocommit=True, application_name="pcopy_dk_t") as conn:
                for stmt in ["SET statement_timeout = '10s'", "BEGIN", setup, f"SET deadlock_timeout = '{deadlock_timeout}'",
                             "SAVEPOINT s", load, "ROLLBACK TO SAVEPOINT s", "RESET deadlock_timeout", load,
                             "ROLLBACK", load]:
                    try:
                        cur = conn.execute(stmt)
                        if stmt == load:
                            row = cur.fetchone()
                            got.append(("", row[0] if row else None, ""))
                    except psycopg.Error as exc:
                        if not exc.sqlstate:
                            raise
                        if stmt == load:
                            got.append((exc.sqlstate, exc.diag.message_primary, exc.diag.message_detail))
        except psycopg.Error as exc:
            return query_error(_message(exc)), "", query_error(_message(exc))
        took = time.monotonic() - t0
        if len(got) != 3:
            return f"{len(got)} loads ran", "", f"{len(got)} loads ran"
        (s1, _m1, d1), (s2, _m2, _d2), (s3, m3, _d3) = got
        after = f"{s3} {m3}" if s3 else m3
        msg = re.sub(r"worker \d+ failed", "worker N failed", str(_m1))
        return (f"names {self._lock_named(d1, reached)} | {s1}", msg,
                f"retry {s2} | after ROLLBACK {after} | {self.value(f'SELECT count(*) FROM {table}')} rows | "
                f"{self.value(LEAK)} prepared | {self._under(took, 10)}")

    def dk_fresh(self, path, caller_deadlock_timeout):
        """-> "B's error | A's error | time | consistency | prepared": A inserts into the
        fresh t_df3, waits until a storage-row lock request (class 102) queues, then
        asks for SHARE on t_df4, which B wrote before its 2-worker load into t_df3."""
        self.run("DROP TABLE IF EXISTS t_df3, t_df4; CREATE TABLE t_df3 (id int, txt text) USING pgcolumnar; "
                 "CREATE TABLE t_df4 (id int, txt text) USING pgcolumnar; INSERT INTO t_df4 VALUES (1, 'a')")
        out = {}
        a = threading.Thread(target=lambda: out.setdefault("a", self._session("pcopy_dk_f", [
            "SET statement_timeout = '20s'", f"SET deadlock_timeout = '{caller_deadlock_timeout}'", "BEGIN",
            "INSERT INTO t_df3 VALUES (0, 'a')",
            "DO $$ BEGIN FOR i IN 1..400 LOOP EXIT WHEN EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' "
            "AND objsubid = 102 AND NOT granted); PERFORM pg_sleep(0.02); END LOOP; END $$",
            "LOCK TABLE t_df4 IN SHARE MODE", "COMMIT"])))
        a.start()
        self._poll("SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) "
                   "WHERE a.application_name = 'pcopy_dk_f' AND l.locktype = 'advisory' AND l.objsubid = 102 "
                   "AND l.granted", lambda g: isinstance(g, int) and g >= 1)
        t0 = time.monotonic()
        out["b"] = self._session("pcopy_dk_g", [
            "BEGIN", "INSERT INTO t_df4 VALUES (2, 'b')", f"SET deadlock_timeout = '{caller_deadlock_timeout}'",
            "SET statement_timeout = '10s'", f"SELECT pgcolumnar.parallel_copy('t_df3'::regclass, '{path}', 2)",
            "COMMIT"])
        a.join()
        took = time.monotonic() - t0
        ea, eb = str(out["a"][0]), str(out["b"][0])
        got = (self.value("SELECT count(*) FROM t_df3"), self.value("SELECT count(*) FROM t_df4"))
        same = "consistent" if got == ((5000, 2) if not eb else (1, 1)) else f"t_df3 {got[0]}, t_df4 {got[1]}"
        return f"B {eb or 'committed'} | A {ea or 'committed'} | {self._under(took, 5)} | {same} | {self.value(LEAK)} prepared"

    def dk_fresh_runs(self, path):
        """-> one word per run of dk_fresh at the default deadlock_timeout: ok, or what it read."""
        res = []
        for _ in range(3):
            got = self.dk_fresh(path, "1s")
            ok = (got == "B committed | A 40P01 deadlock detected | under 5 s | consistent | 0 prepared"
                  or (got.startswith("B 40P01 ") and got.endswith(" | A committed | under 5 s | consistent | 0 prepared")))
            res.append("ok" if ok else f"[{got}]")
        return " ".join(res)

    def copy_in(self, table, data):
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                with conn.cursor().copy(f"COPY {table} FROM STDIN WITH (FORMAT text)") as cp:
                    cp.write(data)
        except psycopg.Error as exc:
            print(f"-- copy into {table} failed: {_message(exc)}")

    def sqlstate(self, sql):
        """-> the SQLSTATE `sql` raised under a 30 s statement_timeout, or "noerror (value)"."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, options="-c statement_timeout=30s") as conn:
                row = conn.execute(sql).fetchone()
        except psycopg.Error as exc:
            return exc.sqlstate or query_error(_message(exc))
        return f"noerror ({row[0] if row else None})"

    def outcome(self, sql, table):
        """-> "N rows" (N = `table`'s count) when `sql` ran under a 30 s statement_timeout,
        or the SQLSTATE it raised; a query_error() when the server never answered."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, options="-c statement_timeout=30s") as conn:
                conn.execute(sql)
        except psycopg.Error as exc:
            return exc.sqlstate or query_error(_message(exc))
        n = self.value(f"SELECT count(*) FROM {table}")
        return f"{n} rows" if isinstance(n, int) else n

    def nl_outcome(self, sql, table):
        """-> "SQLSTATE|message|N rows|P prepared" when `sql` failed under a 60 s
        statement_timeout, else "loaded|N rows|P prepared" (N = `table`'s count)."""
        try:
            with psycopg.connect(self.dsn, autocommit=True, options="-c statement_timeout=60s") as conn:
                conn.execute(sql)
            head = "loaded"
        except psycopg.Error as exc:
            if not exc.sqlstate:
                return query_error(_message(exc))
            head = f"{exc.sqlstate}|{exc.diag.message_primary}"
        return f"{head}|{self.value(f'SELECT count(*) FROM {table}')} rows|{self.value(LEAK)} prepared"

    def offsets(self, path, workers):
        return self.value(f"SELECT pgcolumnar.file_split_offsets('{path}', {workers})")

    def sqlstate_or_hang(self, sql, fifo):
        """-> the SQLSTATE `sql` raised, "HANG" when it did not return in 5 s, or
        "noerror". A hang is released by opening the FIFO for writing, as the shell does."""
        out = {}

        def go():
            try:
                with psycopg.connect(self.dsn, autocommit=True) as conn:
                    conn.execute(sql).fetchall()
                out["r"] = "noerror"
            except psycopg.Error as exc:
                out["r"] = exc.sqlstate or query_error(_message(exc))

        t = threading.Thread(target=go, daemon=True)
        t.start()
        t.join(5)
        if t.is_alive():
            try:
                fd = os.open(fifo, os.O_RDWR | os.O_NONBLOCK)
                os.close(fd)
            except OSError:
                pass
            t.join(10)
            return "HANG"
        return out["r"]


def _crashes(cluster):
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError as exc:
        return query_error(f"crash count unreadable: {exc}")


def _double_closes(cluster):
    """-> how many times the server log says a file was closed twice (#2083)."""
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count(
            "CloseTransientFile was not obtained")
    except OSError as exc:
        return query_error(f"server log unreadable: {exc}")


def _lock_waits_logged(cluster):
    """-> how many times the server log says a process still waits for SHARE on an
    advisory lock, which is what a logged wait on a run lock reads (#2229)."""
    try:
        return (cluster.datadir / "server.log").read_text(errors="replace").count(
            "still waiting for ShareLock on advisory lock")
    except OSError as exc:
        return query_error(f"server log unreadable: {exc}")


def _survived(db, cluster, before):
    up, now = db.value("SELECT 1"), _crashes(cluster)
    if not isinstance(before, int) or not isinstance(now, int):
        return query_error(f"crash count unreadable: {before} / {now}")
    return "1" if up == 1 and now == before else f"no ([{up}], {now - before} backend crashes)"


def _structure(data, offs, w):
    """-> 1 when the offsets are w+1, start at 0, end at the size, never decrease, and
    every interior one sits right after a newline; else 0 or what was read."""
    if not isinstance(offs, list):
        return offs
    if len(offs) != w + 1:
        return f"got {len(offs)} offsets, want {w + 1}"
    size = len(data)
    ok = offs[0] == 0 and offs[w] == size
    for i in range(1, w + 1):
        ok = ok and offs[i] >= offs[i - 1]
    for i in range(1, w):
        if 0 < offs[i] < size and data[offs[i] - 1] != 0x0a:
            ok = False
    return 1 if ok else 0


def _split_real(data, offs, w):
    """-> 1 when the w-1 interior offsets strictly increase inside (0, size)."""
    if not isinstance(offs, list):
        return offs
    if len(offs) != w + 1:
        return f"got {len(offs)} offsets, want {w + 1}"
    prev, ok = 0, True
    for i in range(1, w):
        ok = ok and prev < offs[i] < len(data)
        prev = offs[i]
    return 1 if ok else 0


def _split_load_hash(db, data, offs, w):
    """Load each range into a fresh columnar t_split -> the set hash of t_split."""
    if not isinstance(offs, list):
        return offs
    db.run("DROP TABLE IF EXISTS t_split; CREATE TABLE t_split (id int, txt text) USING pgcolumnar")
    for i in range(w):
        lo = offs[i] if i < len(offs) else 0
        hi = offs[i + 1] if i + 1 < len(offs) else 0
        if hi - lo > 0:
            db.copy_in("t_split", data[lo:hi])
    return db.set_hash("SELECT * FROM t_split")


def _mkpart(db, name, n):
    """A RANGE-partitioned columnar table over id in [1,5000], n partitions."""
    step = (5000 + n) // n
    ddl = f"DROP TABLE IF EXISTS {name} CASCADE; CREATE TABLE {name} (id int, txt text) PARTITION BY RANGE (id);"
    for i in range(n):
        lo = "MINVALUE" if i == 0 else str(i * step)
        hi = "MAXVALUE" if i == n - 1 else str((i + 1) * step)
        ddl += f" CREATE TABLE {name}_p{i} PARTITION OF {name} FOR VALUES FROM ({lo}) TO ({hi}) USING pgcolumnar;"
    db.run(ddl)


def _server_file(db, d, name, sql):
    """The server writes `sql`'s rows to d/name -> the path."""
    path = d / name
    db.run(f"COPY ({sql}) TO '{path}' WITH (FORMAT text)")
    return path


def _even_run_cuts(data, offs):
    """-> how many interior offsets rise, stay inside the file and follow a newline
    that comes after an even, non-empty backslash run."""
    n = 0
    for k in range(1, len(offs) - 1):
        o = offs[k]
        if not (offs[k - 1] < o < len(data)) or data[o - 1] != 0x0A:
            continue
        run = 0
        while o - 2 - run >= 0 and data[o - 2 - run] == 0x5C:
            run += 1
        if run and run % 2 == 0:
            n += 1
    return n


def _odd_run(i):
    """A run of 3 backslashes for odd i, of 1 for even i: both escape a newline."""
    return b"\\\\\\" if i % 2 else b"\\"


def _long_rec(i):
    """One bsnl64k.txt record of two lines: 17 bytes for odd i, 15 for even i."""
    return b"a%05d%s\nb%05d\n" % (i, _odd_run(i), i)


def _read(path):
    try:
        return path.read_bytes()
    except OSError as exc:
        return query_error(f"cannot read {path}: {exc}")


def _split_readings(r, db, key, path, w, gen, *, real=False):
    data = _read(path)
    offs = db.offsets(path, w)
    if not isinstance(data, bytes):
        offs = data
    r["structure " + key] = _structure(data, offs, w)
    r["reconstruct " + key] = _split_load_hash(db, data, offs, w)
    r["reconstruct want " + key] = db.set_hash(gen)
    if real:
        r["split real " + key] = _split_real(data, offs, w)


def _projection_load(db, path, workers, preload):
    """-> 'wWORKERS:returned/rows/projection rows' for a parallel_copy into a fresh table
    with an options row and a projection, which holds `preload` rows first.

    The load runs under a statement_timeout, so a regression cannot hang the module. A
    projection that holds no rows yet is #2161's case, read by _empty_projection_load."""
    t = f"t_proj_w{workers}"
    db.run(f"CREATE TABLE {t} (id int, txt text) USING pgcolumnar")
    db.run(f"SELECT pgcolumnar.set_options('{t}', compression => 'zstd')")
    if preload:
        db.run(f"INSERT INTO {t} SELECT g, 'pre'||g FROM generate_series(1, {preload}) g")
    db.run(f"SELECT pgcolumnar.add_projection('{t}', 'p', columns => ARRAY['txt','id'], sort_key => ARRAY['id'])")
    try:
        with psycopg.connect(db.dsn, autocommit=True, options="-c statement_timeout=60s") as conn:
            got = conn.execute(f"SELECT pgcolumnar.parallel_copy('{t}'::regclass, '{path}', {workers})").fetchone()[0]
    except psycopg.Error as exc:
        got = _message(exc)
    rows = db.value(f"SELECT count(*) FROM {t}")
    prows = db.value(f"SELECT count(*) FROM pgcolumnar.read_projection('{t}', 'p')")
    return f"w{workers}:{got}/{rows}/{prows}"


def _empty_projection_load(db, table, path, workers, preload, projection):
    """-> "returned|table rows|projection rows|projection = table" (or
    "returned|table rows|no projection") for a parallel_copy into a fresh table with
    stripe_row_limit 1000 that holds `preload` rows, and a projection when `projection`
    is set (#2161). The load runs under a 10 s statement_timeout, so the old wait reads
    "57014|<message>"; any other error reads "SQLSTATE|message"."""
    db.run(f"CREATE TABLE {table} (id int, txt text) USING pgcolumnar")
    db.run(f"SELECT pgcolumnar.set_options('{table}', stripe_row_limit => 1000)")
    if preload:
        db.run(f"INSERT INTO {table} SELECT g, 'pre'||g FROM generate_series(1, {preload}) g")
    if projection:
        db.run(f"SELECT pgcolumnar.add_projection('{table}', 'p', columns => ARRAY['txt','id'],"
               " sort_key => ARRAY['id'])")
    try:
        with psycopg.connect(db.dsn, autocommit=True, options="-c statement_timeout=10s") as conn:
            got = conn.execute(f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', {workers})"
                               ).fetchone()[0]
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(_message(exc))
        return f"{exc.sqlstate}|{exc.diag.message_primary or ''}"
    rows = db.value(f"SELECT count(*) FROM {table}")
    if not projection:
        return f"{got}|{rows}|no projection"
    prows = db.value(f"SELECT count(*) FROM pgcolumnar.read_projection('{table}', 'p')")
    proj = db.value(f"SELECT md5(string_agg(x, chr(10) ORDER BY x)) FROM pgcolumnar.read_projection('{table}', 'p') x")
    base = db.value(f"SELECT md5(string_agg(txt||'|'||id, chr(10) ORDER BY txt||'|'||id)) FROM {table}")
    same = "projection = table" if isinstance(proj, str) and proj == base else "projection != table"
    return f"{got}|{rows}|{prows}|{same}"


def _projection_storage(db, table, w1_table):
    """-> "own table|rgl N|format as 1 worker" for the storage row of `table`'s
    projection p: whose row it is, its row group limit, and whether its format version
    and vector length are those of `w1_table`'s projection row (#2161). "no storage row"
    when it has none."""
    def row(t):
        return db.value(
            "SELECT array[s.relation_oid::bigint, s.row_group_limit, s.format_version, s.vector_length]"
            " FROM pgcolumnar.storage s JOIN pgcolumnar.projection p ON p.proj_storage_id = s.storage_id"
            f" WHERE p.storage_id = pgcolumnar.get_storage_id('{t}') AND p.name = 'p'")
    mine, ref = row(table), row(w1_table)
    if not isinstance(mine, list):
        return "no storage row"
    oid = db.value(f"SELECT '{table}'::regclass::oid::bigint")
    who = "own table" if mine[0] == oid else f"relation {mine[0]}"
    fmt = "format as 1 worker" if isinstance(ref, list) and mine[2:] == ref[2:] else "format differs"
    return f"{who}|rgl {mine[1]}|{fmt}"


def _three_projection_load(db, path):
    """-> "returned|table rows|pa N/own pb N/own pc N/own" for a 2-worker parallel_copy into
    a fresh table with three empty projections: each projection's rows and whose storage
    row it has (#2161, #2213 review: a `break;` after the first projection passed every
    one-projection check)."""
    db.run("CREATE TABLE t_ep3 (id int, txt text) USING pgcolumnar")
    db.run("SELECT pgcolumnar.set_options('t_ep3', stripe_row_limit => 1000)")
    for name, cols, key in (("pa", "'txt','id'", "'id'"), ("pb", "'id'", "'id'"), ("pc", "'txt'", "'txt'")):
        db.run(f"SELECT pgcolumnar.add_projection('t_ep3', '{name}', columns => ARRAY[{cols}], sort_key => ARRAY[{key}])")
    try:
        with psycopg.connect(db.dsn, autocommit=True, options="-c statement_timeout=10s") as conn:
            got = conn.execute(f"SELECT pgcolumnar.parallel_copy('t_ep3'::regclass, '{path}', 2)").fetchone()[0]
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(_message(exc))
        got = f"{exc.sqlstate}|{exc.diag.message_primary or ''}"
    parts = []
    for name in ("pa", "pb", "pc"):
        n = db.value(f"SELECT count(*) FROM pgcolumnar.read_projection('t_ep3', '{name}')")
        who = db.value(
            "SELECT coalesce((SELECT CASE WHEN s.relation_oid = 't_ep3'::regclass THEN 'own' ELSE 'other' END"
            " FROM pgcolumnar.storage s WHERE s.storage_id = p.proj_storage_id), 'none')"
            " FROM pgcolumnar.projection p"
            f" WHERE p.storage_id = pgcolumnar.get_storage_id('t_ep3') AND p.name = '{name}'")
        parts.append(f"{name} {n}/{who}")
    return f"{got}|{db.value('SELECT count(*) FROM t_ep3')}|{' '.join(parts)}"


def _wait_count(db, where, want, tries=200):
    """-> "yes" once pg_stat_activity has `want` rows matching `where`, else "no"."""
    for _ in range(tries):
        if db.value(f"SELECT count(*) FROM pg_stat_activity WHERE {where}") == want:
            return "yes"
        time.sleep(0.05)
    return "no"


def _projection_rows(db, table):
    """-> "pa N/own pb N/own": each of `table`'s projections (but the base), its rows,
    and whose storage row it has ("none" when it has none)."""
    return db.value(
        f"SELECT string_agg(p.name || ' ' || (SELECT count(*) FROM pgcolumnar.read_projection('{table}', p.name))"
        f" || '/' || coalesce((SELECT CASE WHEN s.relation_oid = '{table}'::regclass THEN 'own' ELSE 'other' END"
        " FROM pgcolumnar.storage s WHERE s.storage_id = p.proj_storage_id), 'none'), ' ' ORDER BY p.name)"
        f" FROM pgcolumnar.projection p WHERE p.storage_id = pgcolumnar.get_storage_id('{table}')"
        " AND p.projection_id <> 0")


def _truncated_projections_load(db, path):
    """-> (premise, outcome) for a 2-worker parallel_copy after TRUNCATE of a table whose
    two projections held rows (#2161). TRUNCATE gives the table new storage and records
    each projection again under a new storage id, with no row until something is written
    to it, so the coordinator must create both rows again. The premise is "before ... |
    after ..." around the TRUNCATE; the outcome "returned|table rows|pa N/own pb N/own"."""
    db.run("CREATE TABLE t_eptt (id int, txt text) USING pgcolumnar")
    db.run("SELECT pgcolumnar.set_options('t_eptt', stripe_row_limit => 1000)")
    for name, cols in (("pa", "'txt','id'"), ("pb", "'id'")):
        db.run(f"SELECT pgcolumnar.add_projection('t_eptt', '{name}', columns => ARRAY[{cols}], sort_key => ARRAY['id'])")
    db.run("INSERT INTO t_eptt SELECT g, 'pre'||g FROM generate_series(1, 100) g")
    before = _projection_rows(db, "t_eptt")
    db.run("TRUNCATE t_eptt")
    premise = f"before {before} | after {_projection_rows(db, 't_eptt')}"
    try:
        with psycopg.connect(db.dsn, autocommit=True, options="-c statement_timeout=10s") as conn:
            got = conn.execute(f"SELECT pgcolumnar.parallel_copy('t_eptt'::regclass, '{path}', 2)").fetchone()[0]
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return premise, query_error(_message(exc))
        got = f"{exc.sqlstate}|{exc.diag.message_primary or ''}"
    return premise, f"{got}|{db.value('SELECT count(*) FROM t_eptt')}|{_projection_rows(db, 't_eptt')}"


def _storage_row_gone_during_load(db, path):
    """-> (premise, outcome) for a 2-worker parallel_copy whose loaders reach a storage row
    of the target that is gone (#2161, #2213 review). The coordinator creates every such
    row before the loaders start, and since #2215 and #2229 no DDL can add one during the
    load, so the row is deleted from the catalog: a CHECK constraint holds both loaders on
    an advisory lock after the pre-create, the projection's storage row is deleted and
    committed, and then they insert, which is when a loader lists the projections. (A
    BEFORE INSERT trigger did this until #2187 refused an INSERT trigger with more than
    one worker.) The premise is "held yes|no"; the outcome "deleted N | SQLSTATE|message |
    rows N | prepared N", with the worker number and storage id replaced by N. The deleted
    count is in the outcome, not the premise: the row exists only if the coordinator
    pre-created it, which is the fix."""
    db.run("CREATE FUNCTION epr_gate(int) RETURNS boolean LANGUAGE plpgsql "
           "AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared(2161); RETURN true; END $$")
    db.run("CREATE TABLE t_epr (id int CONSTRAINT epr_gate CHECK (epr_gate(id)), txt text) USING pgcolumnar")
    db.run("SELECT pgcolumnar.add_projection('t_epr', 'p', columns => ARRAY['txt','id'], sort_key => ARRAY['id'])")
    out = {}

    def load():
        sql = f"SELECT pgcolumnar.parallel_copy('t_epr'::regclass, '{path}', 2)"
        try:
            with psycopg.connect(db.dsn, autocommit=True, options="-c statement_timeout=10s") as conn:
                out["r"] = f"none|{conn.execute(sql).fetchone()[0]}"
        except psycopg.Error as exc:
            out["r"] = f"{exc.sqlstate}|{exc.diag.message_primary or ''}"

    try:
        with psycopg.connect(db.dsn, autocommit=True) as gate, \
                psycopg.connect(db.dsn, autocommit=True, options="-c lock_timeout=5s") as side:
            gate.execute("SELECT pg_advisory_lock(2161)")
            th = threading.Thread(target=load)
            th.start()
            held = _wait_count(db, "backend_type = 'pgcolumnar parallel_copy loader' AND wait_event = 'advisory'", 2)
            try:
                deleted = side.execute(
                    "WITH d AS (DELETE FROM pgcolumnar.storage WHERE storage_id ="
                    " (SELECT proj_storage_id FROM pgcolumnar.projection"
                    "   WHERE storage_id = pgcolumnar.get_storage_id('t_epr') AND name = 'p')"
                    " RETURNING 1) SELECT count(*) FROM d").fetchone()[0]
            except psycopg.Error as exc:
                deleted = f"{exc.sqlstate}"
            gate.execute("SELECT pg_advisory_unlock(2161)")
            th.join(60)
    except psycopg.Error as exc:
        return f"setup failed: {_message(exc)}", query_error(_message(exc))
    got = re.sub(r"storage [0-9]+ of", "storage N of", re.sub(r"worker [0-9]+ failed", "worker N failed", out.get("r", "no reading")))
    return (f"held {held}",
            f"deleted {deleted} | {got} | rows {db.value('SELECT count(*) FROM t_epr')} | prepared {db.value(LEAK)}")


def _trigger_side_load(db, path):
    """-> "returned|target rows|side rows" for a 1-worker parallel_copy into a table whose
    AFTER INSERT trigger writes another, empty, columnar table (#2161): a loader refuses
    an absent storage row of its target only, and nobody pre-created the other table's."""
    db.run("CREATE TABLE t_ept (id int, txt text) USING pgcolumnar; "
           "CREATE TABLE t_ept_side (id int, txt text) USING pgcolumnar; "
           "CREATE FUNCTION t_ept_copy() RETURNS trigger LANGUAGE plpgsql "
           "AS $$ BEGIN INSERT INTO t_ept_side VALUES (NEW.id, NEW.txt); RETURN NEW; END $$; "
           "CREATE TRIGGER t_ept_copy AFTER INSERT ON t_ept FOR EACH ROW EXECUTE FUNCTION t_ept_copy()")
    try:
        with psycopg.connect(db.dsn, autocommit=True, options="-c statement_timeout=10s") as conn:
            got = conn.execute(f"SELECT pgcolumnar.parallel_copy('t_ept'::regclass, '{path}', 1)").fetchone()[0]
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(_message(exc))
        got = f"{exc.sqlstate}|{exc.diag.message_primary or ''}"
    return f"{got}|{db.value('SELECT count(*) FROM t_ept')}|{db.value('SELECT count(*) FROM t_ept_side')}"


def _self_lock_copy(dsn, setup, table, path, workers=2):
    """-> "SQLSTATE|message" of the error, or "none|<rows returned>", for BEGIN; setup;
    parallel_copy of path into table with `workers`; COMMIT in one session under a 5 s
    statement_timeout (#2183, #2211). The timeout makes the old wait a 57014 rather
    than a hang. A failure that never reached the server is a query_error()."""
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute("SET statement_timeout = '5s'")
            conn.execute(setup)
            row = conn.execute(
                f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', {workers})").fetchone()
            conn.commit()
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(_message(exc))
        return f"{exc.sqlstate}|{exc.diag.message_primary or ''}"
    return f"none|{row[0] if row else None}"


def _own_write_copy(dsn, setup, table, path):
    """-> "SQLSTATE|message|DETAIL" of the error for BEGIN; setup; a 2-worker parallel_copy
    of path into table, under a 5 s statement_timeout (#2211), or what _self_lock_copy
    returns when there is no server error."""
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute("SET statement_timeout = '5s'")
            conn.execute(setup)
            row = conn.execute(f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2)").fetchone()
            conn.commit()
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(_message(exc))
        return f"{exc.sqlstate}|{exc.diag.message_primary or ''}|{exc.diag.message_detail or ''}"
    return f"none|{row[0] if row else None}"


def _apx_table(db, t, preload=0):
    """#2215: a table with stripe_row_limit 1000, so a projection on id plans for a
    narrow id range, holding `preload` committed rows."""
    db.run(f"DROP TABLE IF EXISTS {t}; CREATE TABLE {t} (id int, txt text) USING pgcolumnar; "
           f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000, chunk_group_row_limit => 500)")
    if preload:
        db.run(f"INSERT INTO {t} SELECT g, 'pre'||g FROM generate_series(1, {preload}) g")


def _apx_add(t):
    return f"SELECT pgcolumnar.add_projection('{t}', 'p', columns => ARRAY['id'], sort_key => ARRAY['id'])"


def _apx_answers(db, t):
    """-> "plan P|table N|projection N|on N|off N": whether the id-range count plans as
    a scan of projection p, the table's and the projection's row counts, and that
    count with projection scans on and off."""
    qy = f"SELECT count(*) FROM {t} WHERE id BETWEEN 1000 AND 1499"
    try:
        with psycopg.connect(db.dsn, autocommit=True) as conn:
            conn.execute(f"ANALYZE {t}")
            wait_older_xacts(conn)  # a plan scans a new projection only past older xids (#2291)
            conn.execute("SET pgcolumnar.enable_projection_scan = on")
            plan = [r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF) {qy}").fetchall()]
            on = conn.execute(qy).fetchone()[0]
            conn.execute("SET pgcolumnar.enable_projection_scan = off")
            off = conn.execute(qy).fetchone()[0]
    except psycopg.Error as exc:
        return query_error(_message(exc))
    proj = db.value(f"SELECT count(*) FROM pgcolumnar.read_projection('{t}', 'p')")
    return (f"plan {sum(1 for ln in plan if re.search(r'Columnar Projection: p$', ln))}"
            f"|table {db.value(f'SELECT count(*) FROM {t}')}|projection {proj}|on {on}|off {off}")


def _apx_hint(dsn, setup, table, path):
    """-> the HINT of the error BEGIN; setup; a 2-worker parallel_copy raised, under a
    5 s statement_timeout (#2215), or "no error"."""
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute("SET statement_timeout = '5s'")
            conn.execute(setup)
            conn.execute(f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2)").fetchone()
            conn.commit()
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return query_error(_message(exc))
        return exc.diag.message_hint or "no hint"
    return "no error"


def _apx_sequence(dsn, table, path):
    """-> the SQLSTATE parallel_copy raised, or "loaded N", for #2215's own sequence:
    BEGIN; add_projection; SAVEPOINT; a 2-worker parallel_copy; ROLLBACK TO the
    savepoint; COPY of the same file; COMMIT."""
    try:
        with psycopg.connect(dsn) as conn:
            conn.execute("SET statement_timeout = '5s'")
            conn.execute(_apx_add(table))
            conn.execute("SAVEPOINT s")
            try:
                row = conn.execute(f"SELECT pgcolumnar.parallel_copy('{table}'::regclass, '{path}', 2)").fetchone()
                head = f"loaded {row[0]}"
            except psycopg.Error as exc:
                head = exc.sqlstate or query_error(_message(exc))
            conn.execute("ROLLBACK TO s")
            conn.execute(f"COPY {table} FROM '{path}'")
            conn.commit()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return head
def _esc_reading(db, sql, table, msg=False):
    """-> "outcome | rows per partition bound | hash of the rows with their bound" once
    `sql` has loaded the RANGE-partitioned `table` (#2202). The outcome is db.outcome()'s:
    "N rows", or the SQLSTATE `sql` raised. With `msg`, an error's outcome is
    "SQLSTATE: primary message"."""
    if msg:
        try:
            with psycopg.connect(db.dsn, autocommit=True, options="-c statement_timeout=30s") as conn:
                conn.execute(sql)
            n = db.value(f"SELECT count(*) FROM {table}")
            outcome = f"{n} rows" if isinstance(n, int) else n
        except psycopg.Error as exc:
            outcome = (f"{exc.sqlstate}: {exc.diag.message_primary}" if exc.sqlstate
                       else query_error(_message(exc)))
    else:
        outcome = db.outcome(sql, table)
    placed = db.value("SELECT coalesce(string_agg(b || '=' || n, ', ' ORDER BY b), 'no rows') "
                      "FROM (SELECT pg_get_expr(c.relpartbound, c.oid) AS b, count(*) AS n "
                      f"FROM {table} x JOIN pg_class c ON c.oid = x.tableoid GROUP BY 1) s")
    rows = db.set_hash(f"SELECT pg_get_expr(c.relpartbound, c.oid) AS b, x.* FROM {table} x "
                       "JOIN pg_class c ON c.oid = x.tableoid")
    return f"{outcome} | {placed} | {rows}"


def _nl_bytes(kind, n, s):
    """Rows 1..n of "%04d\\tx" with `kind`'s event at row s (#2189): mark and crmark put
    \\.\\r\\n before row s and midmark \\.\\n; lfcr ends rows from s on in CRLF, crlf the
    rows before s; crmark, crall and esc end every row in CRLF, and esc's first record
    holds an escaped LF and ends in an escaped backslash."""
    out = bytearray()
    for k in range(1, n + 1):
        if k == s and kind in ("mark", "crmark"):
            out += b"\\.\r\n"
        if k == s and kind == "midmark":
            out += b"\\.\n"
        crlf = (kind == "lfcr" and k >= s) or (kind == "crlf" and k < s) or kind in ("crmark", "crall", "esc")
        if kind == "esc" and k == 1:
            out += b"0001\ta\\\nb\\\\\r\n"
        else:
            out += b"%04d\tx" % k + (b"\r\n" if crlf else b"\n")
    return bytes(out)


def _nl_target(db, kind, cols="id int, txt text"):
    """(Re)creates t_nl, empty, as a single columnar table or 8 range partitions of 500 ids."""
    if kind == "single":
        db.run(f"DROP TABLE IF EXISTS t_nl CASCADE; CREATE TABLE t_nl ({cols}) USING pgcolumnar")
        return
    ddl = f"DROP TABLE IF EXISTS t_nl CASCADE; CREATE TABLE t_nl ({cols}) PARTITION BY RANGE (id);"
    for i in range(8):
        lo = "MINVALUE" if i == 0 else i * 500 + 1
        hi = "MAXVALUE" if i == 7 else (i + 1) * 500 + 1
        ddl += f" CREATE TABLE t_nl_p{i} PARTITION OF t_nl FOR VALUES FROM ({lo}) TO ({hi}) USING pgcolumnar;"
    db.run(ddl)


def _nl_heap(db, path):
    """-> nl_outcome() of heap COPY of `path` into a fresh h_nl."""
    db.run("DROP TABLE IF EXISTS h_nl; CREATE TABLE h_nl (id int, txt text)")
    return db.nl_outcome(f"COPY h_nl FROM '{path}'", "h_nl")


def _nl_at(db, path, workers, byte):
    """-> the index of `byte` among the file's interior split offsets, or "none (...)"."""
    offs = db.offsets(path, workers)
    if not isinstance(offs, list):
        return str(offs)
    return str(offs.index(byte)) if byte in offs[1:workers] else f"none ({offs})"


def _nl_refused(db, path, target, workers, rng):
    """-> "ok" when the load is refused as heap COPY refuses `path`, after "worker RNG
    failed: ", with 0 rows and no prepared transaction; else what it gave."""
    heap = _nl_heap(db, path)
    _nl_target(db, target)
    got = db.nl_outcome(f"SELECT pgcolumnar.parallel_copy('t_nl'::regclass, '{path}', {workers})", "t_nl")
    state, _, rest = str(heap).partition("|")
    want = f"{state}|pgcolumnar.parallel_copy worker {rng} failed: {rest}"
    return "ok" if got == want else f"got [{got}] want [{want}]"


def _nl_loads(db, path, target, workers=(2, 3, 4)):
    """-> "W:ok" per worker count when the load returns heap COPY's outcome and rows."""
    heap = _nl_heap(db, path)
    hh = db.set_hash("SELECT * FROM h_nl")
    res = []
    for w in workers:
        _nl_target(db, target)
        got = db.nl_outcome(f"SELECT pgcolumnar.parallel_copy('t_nl'::regclass, '{path}', {w})", "t_nl")
        gh = db.set_hash("SELECT * FROM t_nl")
        res.append(f"{w}:ok" if (got, gh) == (heap, hh) else f"{w}:[{got} {gh}] want [{heap} {hh}]")
    return " ".join(res)


def _nl_probe_bytes(kind):
    """One #2189 review probe file, 40 rows; keys go 0100, 0200, ... 4000 in p3 and p5b,
    and 0100, then 0600, 0700, ... 4400 in p1, p2 and p4. The shell
    gives the layout: p1/p2 put the first line's CR at byte 65535 and its LF at
    65536, the edge of the first 64 KiB scan read, p4 a backslash at 65535 and a CR
    at 65536, p3 an escaped CR on line 1, p5 an empty first line, and p5b a first
    byte that is a backslash escaping a CR."""
    pad = b"y" * 65530
    if kind == "p5":
        return b"\r\n" + b"a\r\n" * 40
    if kind == "p5b":
        return b"\\\r\t0100\r\n" + b"".join(b"x\t%04d\r\n" % (k * 100) for k in range(2, 41))
    first = {"p1": b"0100\t" + pad + b"\r\n", "p2": b"0100\t" + pad + b"\r\n",
             "p3": b"0100\tx\\\r\n", "p4": b"0100\t" + pad + b"\\\rz\n"}[kind]
    eol = b"\r\n" if kind == "p2" else b"\n"
    step = 0 if kind == "p3" else 4
    return first + b"".join(b"%04d\tx" % ((k + step) * 100) + eol for k in range(2, 41))


def _nl_same(db, path, target, cols):
    """-> "W:ok" per worker count 2, 3, 4 when the load gives heap COPY's outcome,
    message (after "worker N failed: ") and rows; else what it gave against heap COPY."""
    db.run(f"DROP TABLE IF EXISTS h_nl; CREATE TABLE h_nl ({cols})")
    heap = db.nl_outcome(f"COPY h_nl FROM '{path}'", "h_nl")
    hh = db.set_hash("SELECT * FROM h_nl")
    res = []
    for w in (2, 3, 4):
        _nl_target(db, target, cols)
        got = re.sub(r"\|pgcolumnar\.parallel_copy worker \d+ failed: ", "|", str(db.nl_outcome(
            f"SELECT pgcolumnar.parallel_copy('t_nl'::regclass, '{path}', {w})", "t_nl")))
        gh = db.set_hash("SELECT * FROM t_nl")
        res.append(f"{w}:ok" if (got, gh) == (heap, hh) else f"{w}:[{got} {gh}] want [{heap} {hh}]")
    return " ".join(res)


# ---- #2188: the caller's client_encoding, and characters that hold 0x5C ----------
ENC_DB = "pgc_pcopy_enc"
ENC_ASCII = "pgc_pcopy_ascii"
MAL_SORTED = "22000|input file is not sorted ascending by the partition key|0 rows|0 prepared"


def _enc_rows(kind, n):
    """-> the records of the #2188 file `kind`, rows k = 1..n, id k, as bytes. The
    shell gives the layout: sjis's odd rows put 83 5c (one SJIS character) before an
    escaped newline and its even rows a backslash before 83 5c, big5 the same with
    a5 5c, sjisbs a backslash before 83 5c right before every newline, sjiseol a
    first line 83 5c 5c CR LF, chunknl and chunkcr the 83 at byte 65535 with 5c 5c LF
    and 5c 5c CR LF after it, gb18030 a four-byte character (81 30 81 30) and 81 5c
    then z and an escaped newline (odd rows) or b0 a1 then z and an escaped newline
    (even rows), gbk 81 5c then z and an escaped newline, sjistk 83 5c right before the TAB that ends the field
    before the key (a (txt text, id int) table), utf8txt UTF-8 text, and the controls latin1, utf8 and
    ascii a high-bit byte, a two-byte character and 83 before a backslash and LF."""
    pad = b"y" * 65530
    rows = []
    for k in range(1, n + 1):
        if kind in ("sjis", "big5"):
            c = b"\x83\x5c" if kind == "sjis" else b"\xa5\x5c"
            r = b"%d\ta%d" % (k, k) + (c + b"\\\nb\n" if k % 2 else b"\\" + c + b"\n")
        elif kind == "sjisbs":
            r = b"%d\ta%d\\\x83\x5c\n" % (k, k)
        elif kind == "sjiseol":
            r = b"1\ta\x83\x5c\x5c\r\n" if k == 1 else b"%d\tx\n" % k
        elif kind == "chunknl":
            r = b"0001\t" + pad + b"\x83\x5c\x5c\nb\n" if k == 1 else b"%04d\tx\n" % k
        elif kind == "chunkcr":
            r = b"0001\t" + pad + b"\x83\x5c\x5c\r\n" if k == 1 else b"%04d\tx\n" % k
        elif kind == "gb18030":
            r = (b"%d\ta\x81\x30\x81\x30\x81\x5cz\\\nb\n" % k if k % 2
                 else b"%d\ta\xb0\xa1z\\\ny\n" % k)
        elif kind == "gbk":
            r = b"%d\ta\x81\x5cz\\\nb\n" % k
        elif kind == "sjistk":
            r = b"a%d\x83\x5c\t%d\n" % (k, k)
        elif kind == "utf8txt":
            r = b"%d\tcaf\xc3\xa9%d\n" % (k, k)
        elif kind == "latin1":
            r = b"%d\ta\xe9\\\nb\n" % k
        elif kind == "utf8":
            r = b"%d\ta\xc3\xa9\\\nb\n" % k
        else:
            r = b"%d\ta\x83\\\nb\n" % k
        rows.append(r)
    return rows


def _enc_outcome(db, ce, sql, table):
    """-> "SQLSTATE|message|N rows|P prepared" when `sql`, run under client_encoding
    `ce` and a 60 s statement_timeout, failed, without parallel_copy's "worker N
    failed: "; else "loaded|N rows|P prepared"."""
    try:
        with psycopg.connect(db.dsn, autocommit=True, client_encoding=ce,
                             options="-c statement_timeout=60s") as conn:
            conn.execute(sql)
        head = "loaded"
    except psycopg.Error as exc:
        if not exc.sqlstate:
            return query_error(_message(exc))
        msg = re.sub(r"^pgcolumnar\.parallel_copy worker \d+ failed: ", "", exc.diag.message_primary or "")
        head = f"{exc.sqlstate}|{msg}"
    return f"{head}|{db.value(f'SELECT count(*) FROM {table}')} rows|{db.value(LEAK)} prepared"


def _enc_target(db, kind, cols="id int, txt text"):
    """(Re)creates t_enc (`cols`), empty, as a single columnar table or 8 range
    partitions of 500 ids."""
    if kind == "single":
        db.run(f"DROP TABLE IF EXISTS t_enc CASCADE; CREATE TABLE t_enc ({cols}) USING pgcolumnar")
        return
    ddl = f"DROP TABLE IF EXISTS t_enc CASCADE; CREATE TABLE t_enc ({cols}) PARTITION BY RANGE (id);"
    for i in range(8):
        lo = "MINVALUE" if i == 0 else i * 500 + 1
        hi = "MAXVALUE" if i == 7 else (i + 1) * 500 + 1
        ddl += f" CREATE TABLE t_enc_p{i} PARTITION OF t_enc FOR VALUES FROM ({lo}) TO ({hi}) USING pgcolumnar;"
    db.run(ddl)


def _enc_heap(db, ce, path, cols="id int, txt text"):
    """-> _enc_outcome() of heap COPY of `path` into a fresh h_enc (`cols`) under `ce`."""
    db.run(f"DROP TABLE IF EXISTS h_enc; CREATE TABLE h_enc ({cols})")
    return _enc_outcome(db, ce, f"COPY h_enc FROM '{path}'", "h_enc")


def _enc_str(v):
    """A SQL_ASCII database returns text as bytes: -> v as str."""
    return v.decode("ascii", "replace") if isinstance(v, bytes) else str(v)


def _enc_rowhex(db, row_id):
    """-> h_enc's txt for `row_id`, as the hex of its bytes in the database encoding."""
    return _enc_str(db.value("SELECT encode(convert_to(txt, pg_encoding_to_char(encoding)), 'hex') "
                        f"FROM h_enc, pg_database WHERE datname = current_database() AND id = {row_id}"))


def _enc_same(db, ce, path, target, workers=(2, 3, 4), cols="id int, txt text"):
    """-> "W:ok" per worker count when the load under `ce` gives heap COPY's outcome,
    rows and row hash; else what it gave against heap COPY."""
    heap = _enc_heap(db, ce, path, cols)
    hh = db.set_hash("SELECT * FROM h_enc")
    res = []
    for w in workers:
        _enc_target(db, target, cols)
        got = _enc_outcome(db, ce, f"SELECT pgcolumnar.parallel_copy('t_enc'::regclass, '{path}', {w})", "t_enc")
        gh = db.set_hash("SELECT * FROM t_enc")
        res.append(f"{w}:ok" if (got, gh) == (heap, hh) else f"{w}:[{got} {gh}] want [{heap} {hh}]")
    return " ".join(res)


def _enc_cuts(db, ce, path, rows):
    """-> "W:ok" per worker count 2, 3, 4 when file_split_offsets under `ce` cuts
    `path` only at record starts (computed from `rows`, the records it was written
    from) and leaves no range empty; else the offsets."""
    starts, off = set(), 0
    for r in rows[:-1]:
        off += len(r)
        starts.add(off)
    res = []
    for w in (2, 3, 4):
        try:
            with psycopg.connect(db.dsn, autocommit=True, client_encoding=ce) as conn:
                offs = conn.execute(f"SELECT pgcolumnar.file_split_offsets('{path}', {w})").fetchone()[0]
        except psycopg.Error as exc:
            res.append(f"{w}:[{_message(exc)}]")
            continue
        ok = (len(offs) == w + 1 and all(o in starts for o in offs[1:w])
              and all(offs[i] < offs[i + 1] for i in range(w)))
        res.append(f"{w}:ok" if ok else f"{w}:{offs}")
    return " ".join(res)


@pytest.fixture(scope="module")
def pcopy(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    d = server_dir
    db = _Db(pgc_cluster.dsn(dbname=DB))
    try:
        db.run("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}
        before = _crashes(pgc_cluster)
        closes_before = _double_closes(pgc_cluster)

        # ---- the splitter -------------------------------------------------------
        db.run("CREATE TABLE t_heap (id int, txt text) USING heap; "
               "CREATE TABLE t_col (id int, txt text) USING pgcolumnar")
        f = _server_file(db, d, "data_5000.txt", GEN_F.format(n=5000))
        db.run(f"COPY t_heap FROM '{f}' WITH (FORMAT text)")
        db.run(f"COPY t_col FROM '{f}' WITH (FORMAT text)")
        r["single col"] = db.set_hash("SELECT * FROM t_col")
        r["single heap"] = db.set_hash("SELECT * FROM t_heap")
        for w in (1, 2, 3, 8, 16):
            _split_readings(r, db, f"5000/{w}", f, w, GEN_F.format(n=5000), real=w >= 2)
        big = _server_file(db, d, "biglines.txt", GEN_BIG)
        _split_readings(r, db, "big/4", big, 4, GEN_BIG, real=True)
        tiny = _server_file(db, d, "data_5.txt", GEN_F.format(n=5))
        _split_readings(r, db, "tiny/8", tiny, 8, GEN_F.format(n=5))
        one = _server_file(db, d, "data_1.txt", GEN_F.format(n=1))
        _split_readings(r, db, "one/4", one, 4, GEN_F.format(n=1))
        nonl = _server_file(db, d, "nonl.txt", GEN_NONL)
        try:
            os.truncate(nonl, nonl.stat().st_size - 1)
        except OSError as exc:
            print(f"-- truncate failed: {exc}")
        _split_readings(r, db, "nonl/4", nonl, 4, GEN_NONL)

        r["workers 0"] = db.refused(f"SELECT pgcolumnar.file_split_offsets('{f}', 0)", "at least 1")
        r["directory"] = db.refused(f"SELECT pgcolumnar.file_split_offsets('{d}', 1)", "not a regular file")

        # ---- the coordinator: partitioned target --------------------------------
        for w in (1, 2, 4):
            _mkpart(db, "t_pcp", 4)
            r[f"rows partitioned/{w}"] = db.value(f"SELECT pgcolumnar.parallel_copy('t_pcp'::regclass, '{f}', {w})")
            r[f"oracle partitioned/{w}"] = db.set_hash("SELECT * FROM t_pcp")
            r[f"oracle want partitioned/{w}"] = db.set_hash("SELECT * FROM t_heap")
            r[f"leak partitioned/{w}"] = db.value(LEAK)

        signed = _server_file(db, d, "signed.txt",
                              "SELECT g AS id, 'h'||g AS txt FROM generate_series(-100, 399) g")
        db.run("CREATE TABLE t_heap_s (id int, txt text)")
        db.run(f"COPY t_heap_s FROM '{signed}' WITH (FORMAT text)")
        db.run("CREATE TABLE t_signed (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_signed_a PARTITION OF t_signed FOR VALUES FROM (MINVALUE) TO (100) USING pgcolumnar; "
               "CREATE TABLE t_signed_b PARTITION OF t_signed FOR VALUES FROM (100) TO (300) USING pgcolumnar; "
               "CREATE TABLE t_signed_c PARTITION OF t_signed FOR VALUES FROM (300) TO (MAXVALUE) USING pgcolumnar")
        r["signed rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('t_signed'::regclass, '{signed}', 3)")
        r["signed"] = db.set_hash("SELECT * FROM t_signed")
        r["signed want"] = db.set_hash("SELECT * FROM t_heap_s")
        r["signed leak"] = db.value(LEAK)

        db.run("CREATE TABLE t_txtkey (k text, v int) PARTITION BY RANGE (k); "
               "CREATE TABLE t_txtkey_a PARTITION OF t_txtkey FOR VALUES FROM (MINVALUE) TO ('m') USING pgcolumnar; "
               "CREATE TABLE t_txtkey_b PARTITION OF t_txtkey FOR VALUES FROM ('m') TO (MAXVALUE) USING pgcolumnar")
        r["text key"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_txtkey'::regclass, '{f}', 2)",
                                   "numeric or date/time")
        r["text key up"] = _survived(db, pgc_cluster, before)

        gen = _server_file(db, d, "genkey.txt", "SELECT 'lbl'||g AS label, g AS id FROM generate_series(1,3000) g")
        schema = "label text, gcol int GENERATED ALWAYS AS (id*2) STORED, id int"
        db.run(f"CREATE TABLE t_heap_g ({schema})")
        db.run(f"COPY t_heap_g (label, id) FROM '{gen}' WITH (FORMAT text)")
        db.run(f"CREATE TABLE t_gen ({schema}) PARTITION BY RANGE (id); "
               "CREATE TABLE t_gen_a PARTITION OF t_gen FOR VALUES FROM (MINVALUE) TO (1000) USING pgcolumnar; "
               "CREATE TABLE t_gen_b PARTITION OF t_gen FOR VALUES FROM (1000) TO (2000) USING pgcolumnar; "
               "CREATE TABLE t_gen_c PARTITION OF t_gen FOR VALUES FROM (2000) TO (MAXVALUE) USING pgcolumnar")
        r["gen rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('t_gen'::regclass, '{gen}', 3)")
        r["gen"] = db.set_hash("SELECT * FROM t_gen")
        r["gen want"] = db.set_hash("SELECT * FROM t_heap_g")

        badkey = d / "badkey.txt"
        badkey.write_text("".join(f"{i}\thost_{i}\n" for i in range(1, 401)) + "notanint\tboom\n"
                          + "".join(f"{i}\thost_{i}\n" for i in range(401, 801)))
        badkey.chmod(0o644)
        _mkpart(db, "t_pcp", 4)
        r["bad key"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_pcp'::regclass, '{badkey}', 4)",
                                  "invalid input syntax")
        r["bad key empty"] = db.value("SELECT count(*) FROM t_pcp")
        r["bad key leak"] = db.value(LEAK)

        db.run("CREATE TABLE t_gap (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_gap_a PARTITION OF t_gap FOR VALUES FROM (MINVALUE) TO (2000) USING pgcolumnar; "
               "CREATE TABLE t_gap_b PARTITION OF t_gap FOR VALUES FROM (3000) TO (MAXVALUE) USING pgcolumnar")
        r["gap"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_gap'::regclass, '{f}', 4)",
                              "failed: no partition of relation")
        r["gap empty"] = db.value("SELECT count(*) FROM t_gap")
        r["gap leak"] = db.value(LEAK)
        r["gap up"] = _survived(db, pgc_cluster, before)

        lines = f.read_bytes().splitlines(keepends=True)
        random.Random(1341).shuffle(lines)
        shuf = d / "shuf.txt"
        shuf.write_bytes(b"".join(lines))
        shuf.chmod(0o644)
        _mkpart(db, "t_pcp", 4)
        r["unsorted"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_pcp'::regclass, '{shuf}', 4)", "not sorted")
        r["unsorted empty"] = db.value("SELECT count(*) FROM t_pcp")

        db.run("CREATE TABLE t_def (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_def_a PARTITION OF t_def FOR VALUES FROM (MINVALUE) TO (2500) USING pgcolumnar; "
               "CREATE TABLE t_def_d PARTITION OF t_def DEFAULT USING pgcolumnar")
        r["default"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_def'::regclass, '{f}', 4)", "DEFAULT partition")

        _mkpart(db, "t_pcp10", 10)
        r["guard"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_pcp10'::regclass, '{f}', 10)",
                                "max_prepared_transactions")
        r["guard empty"] = db.value("SELECT count(*) FROM t_pcp10")

        _mkpart(db, "t_pcp", 4)
        r["missing"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_pcp'::regclass, '{d / 'nope.txt'}', 2)",
                                  "could not open", "could not stat", "no such file", "not a regular file")
        r["missing up"] = _survived(db, pgc_cluster, before)
        r["missing empty"] = db.value("SELECT count(*) FROM t_pcp")

        # t_heaptgt has a primary key, so the #2080 section below can check that
        # a heap target gets 42809 before the unique-index refusal (#2209).
        db.run("CREATE TABLE t_heaptgt (id int PRIMARY KEY, txt text)")
        r["heap target"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_heaptgt'::regclass, '{f}', 2)",
                                      "not a pgcolumnar table")

        # ---- the coordinator: one columnar table ---------------------------------
        r["guc"] = db.value("SHOW pgcolumnar.bulk_parallel_writer")
        for w in (1, 2, 4):
            db.run("DROP TABLE IF EXISTS t_single; CREATE TABLE t_single (id int, txt text) USING pgcolumnar")
            r[f"rows single/{w}"] = db.value(f"SELECT pgcolumnar.parallel_copy('t_single'::regclass, '{f}', {w})")
            r[f"oracle single/{w}"] = db.set_hash("SELECT * FROM t_single")
            r[f"oracle want single/{w}"] = db.set_hash("SELECT * FROM t_heap")
            r[f"leak single/{w}"] = db.value(LEAK)

        fw = _server_file(db, d, "data_40000.txt", GEN_F.format(n=40000))
        db.run("CREATE TABLE t_wit_heap (id int, txt text)")
        db.run(f"COPY t_wit_heap FROM '{fw}' WITH (FORMAT text)")
        db.run("CREATE TABLE t_wit (id int, txt text) USING pgcolumnar; "
               "SELECT pgcolumnar.set_options('t_wit'::regclass, chunk_group_row_limit => 1000, "
               "stripe_row_limit => 2000)")
        r["wit rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('t_wit'::regclass, '{fw}', 4)")
        r["wit"] = db.set_hash("SELECT * FROM t_wit")
        r["wit want"] = db.set_hash("SELECT * FROM t_wit_heap")
        r["wit stripes"] = db.value("SELECT (count(DISTINCT stripeid) > 4)::text FROM pgcolumnar.stats('t_wit'::regclass)")
        r["wit overlaps"] = db.value(
            "WITH s AS (SELECT stripeid, fileoffset AS lo, fileoffset+datalength AS hi "
            "FROM pgcolumnar.stats('t_wit'::regclass)) "
            "SELECT count(*) FROM s a JOIN s b ON a.stripeid <> b.stripeid AND a.lo < b.hi AND b.lo < a.hi")
        r["wit coverage"] = db.value("SELECT sum(rowcount)::bigint FROM pgcolumnar.stats('t_wit'::regclass)")
        r["wit leak"] = db.value(LEAK)

        db.run("DROP TABLE IF EXISTS t_single; CREATE TABLE t_single (id int, txt text) USING pgcolumnar")
        r["single bad"] = db.refused(f"SELECT pgcolumnar.parallel_copy('t_single'::regclass, '{badkey}', 4)",
                                     "failed: invalid input syntax")
        r["single bad empty"] = db.value("SELECT count(*) FROM t_single")
        r["single bad leak"] = db.value(LEAK)
        closes_now = _double_closes(pgc_cluster)
        r["double close"] = (closes_now - closes_before
                             if isinstance(closes_before, int) and isinstance(closes_now, int)
                             else query_error(f"server log unreadable: {closes_before} / {closes_now}"))

        # ---- #686: a FIFO is refused, not a hang --------------------------------
        db.run("CREATE TABLE t_fifo (id int, txt text) USING pgcolumnar")
        fifo = d / "pc.fifo"
        os.mkfifo(fifo, 0o666)
        r["fifo"] = db.sqlstate_or_hang(f"SELECT pgcolumnar.parallel_copy('t_fifo'::regclass, '{fifo}', 2)", fifo)
        r["fifo up"] = _survived(db, pgc_cluster, before)
        _mkpart(db, "t_fifo_part", 3)
        fifo2 = d / "pc2.fifo"
        os.mkfifo(fifo2, 0o666)
        r["fifo part"] = db.sqlstate_or_hang(
            f"SELECT pgcolumnar.parallel_copy('t_fifo_part'::regclass, '{fifo2}', 3)", fifo2)
        r["fifo part up"] = _survived(db, pgc_cluster, before)

        # ---- #1886: a remote URL is refused up front ------------------------------
        r["split s3"] = db.remote_refusal(f"SELECT pgcolumnar.file_split_offsets('{REMOTE_S3}', 2)")
        r["split http"] = db.remote_refusal(f"SELECT pgcolumnar.file_split_offsets('{REMOTE_HTTP}', 2)")
        r["split other"] = " ; ".join(
            db.remote_refusal(f"SELECT pgcolumnar.file_split_offsets('{u}', 2)") for u in REMOTE_OTHER)
        db.run("CREATE TABLE t_rem (id int, txt text) USING pgcolumnar")
        _mkpart(db, "t_rem_part", 4)
        r["pcopy s3"] = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_rem'::regclass, '{REMOTE_S3}', 2)")
        r["pcopy http"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_rem'::regclass, '{REMOTE_HTTP}', 2)")
        r["pcopy other"] = " ; ".join(
            db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_rem_part'::regclass, '{u}', 2)")
            for u in REMOTE_OTHER)
        r["pcopy heap"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_heaptgt'::regclass, '{REMOTE_S3}', 2)")
        # d/"s3:" is a directory, so d/"s3://ctl.txt" is a local file whose path holds
        # "s3://" past its start.
        sub = d / "s3:"
        sub.mkdir()
        os.chmod(sub, 0o777)
        local = f"{d}/s3://ctl.txt"
        db.run(f"COPY ({GEN_F.format(n=5000)}) TO '{local}' WITH (FORMAT text)")
        offs = db.offsets(local, 2)
        r["split local"] = offs[2] if isinstance(offs, list) and len(offs) == 3 else offs
        try:
            r["split local size"] = (sub / "ctl.txt").stat().st_size
        except OSError as exc:
            r["split local size"] = query_error(f"cannot stat the control file: {exc}")
        r["pcopy local"] = db.value(f"SELECT pgcolumnar.parallel_copy('t_rem'::regclass, '{local}', 2)")

        # ---- #1918: s3a:// and s3n:// are refused too, in any case ---------------
        for key, urls in (("hadoop", HADOOP), ("hadoop case", HADOOP_CASE)):
            r[f"split {key}"] = " ; ".join(
                db.remote_refusal(f"SELECT pgcolumnar.file_split_offsets('{u}', 2)") for u in urls)
            r[f"pcopy {key}"] = " ; ".join(
                db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_rem'::regclass, '{u}', 2)") for u in urls)
        # d/"s3a:" is a directory, so d/"s3a://ctl.txt" is a local file whose path
        # holds "s3a://" past its start.
        sub_a = d / "s3a:"
        sub_a.mkdir()
        os.chmod(sub_a, 0o777)
        local_a = f"{d}/s3a://ctl.txt"
        db.run(f"COPY ({GEN_F.format(n=5000)}) TO '{local_a}' WITH (FORMAT text)")
        offs = db.offsets(local_a, 2)
        r["split local s3a"] = offs[2] if isinstance(offs, list) and len(offs) == 3 else offs
        try:
            r["split local s3a size"] = (sub_a / "ctl.txt").stat().st_size
        except OSError as exc:
            r["split local s3a size"] = query_error(f"cannot stat the control file: {exc}")
        r["pcopy local s3a"] = db.value(f"SELECT pgcolumnar.parallel_copy('t_rem'::regclass, '{local_a}', 2)")

        # ---- #2084: ranges follow COPY text syntax, not every newline byte ----------
        bsnl = d / "bsnl.txt"
        bsnl.write_bytes(b"".join(b"first%d\\\nsecond%d\n" % (i, i) for i in range(2000)))
        bsnl2 = d / "bsnl2.txt"
        # odd rows end line1 in a run of 3, even rows in a run of 1: both escape the newline
        bsnl2.write_bytes(b"".join(b"%d\tline1_%d%s\nline2_%d\n" % (i, i, _odd_run(i), i) for i in range(1, 2001)))
        eod = d / "eod.txt"
        eod.write_bytes(b"".join(b"%d\tx\n" % i for i in range(1, 1001)) + b"\\.\n"
                        + b"".join(b"%d\ty\n" % i for i in range(1001, 2001)))
        for f_ in (bsnl, bsnl2, eod):
            os.chmod(f_, 0o644)
        db.run(f"CREATE TABLE h_bsnl (t text); COPY h_bsnl FROM '{bsnl}'; "
               f"CREATE TABLE h_bsnl2 (id int, txt text); COPY h_bsnl2 FROM '{bsnl2}'; "
               f"CREATE TABLE h_eod (id int, txt text); COPY h_eod FROM '{eod}'; "
               "CREATE TABLE c_bsnl (t text) USING pgcolumnar; "
               "CREATE TABLE c_eod (id int, txt text) USING pgcolumnar")
        _mkpart(db, "t_bsnlp", 4)
        db.run("CREATE TABLE t_eodp (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_eodp_a PARTITION OF t_eodp FOR VALUES FROM (MINVALUE) TO (500) USING pgcolumnar; "
               "CREATE TABLE t_eodp_b PARTITION OF t_eodp FOR VALUES FROM (500) TO (1000) USING pgcolumnar; "
               "CREATE TABLE t_eodp_c PARTITION OF t_eodp FOR VALUES FROM (1000) TO (1500) USING pgcolumnar; "
               "CREATE TABLE t_eodp_d PARTITION OF t_eodp FOR VALUES FROM (1500) TO (MAXVALUE) USING pgcolumnar")
        data = _read(bsnl)
        offs = db.offsets(bsnl, 4)
        if isinstance(data, bytes) and isinstance(offs, list) and len(offs) == 5:
            # a backslash two bytes before a cut: the cut follows an escaped newline
            r["2084 escaped cuts"] = sum(1 for o in offs[1:4] if o >= 2 and data[o - 2] == 0x5c)
        else:
            r["2084 escaped cuts"] = data if not isinstance(data, bytes) else query_error(f"offsets: {offs}")
        for key, tgt, src, heap in (("bsnl single", "c_bsnl", bsnl, "h_bsnl"),
                                    ("bsnl part", "t_bsnlp", bsnl2, "h_bsnl2"),
                                    ("eod single", "c_eod", eod, "h_eod"),
                                    ("eod part", "t_eodp", eod, "h_eod")):
            r[f"2084 {key} rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('{tgt}'::regclass, '{src}', 4)")
            r[f"2084 {key} rows want"] = db.value(f"SELECT count(*) FROM {heap}")
            r[f"2084 {key} hash"] = db.set_hash(f"SELECT * FROM {tgt}")
            r[f"2084 {key} hash want"] = db.set_hash(f"SELECT * FROM {heap}")
            if key == "eod single":
                r["2084 eod single leak"] = db.value(LEAK)

        # Only an odd backslash run escapes the newline after it (review of #2148,
        # mutants c1 and c2). even.txt and evenp.txt alternate runs of 2 and 4 (a6).
        # evenp.txt puts an unsorted row (id 5) right after row 1500, which ends in a
        # run of 4 and sits in a later partition: the partitioned splitter must refuse it.
        #
        # eodjunk.txt holds rows after \. that COPY would reject: COPY never
        # reads them, so they must not fail the load (mutant c4, the stop at \.).
        even = d / "even.txt"
        even.write_bytes(b"".join((b"v%d\\\\\n" if i % 2 else b"v%d\\\\\\\\\n") % i for i in range(1, 2001)))
        evenp = d / "evenp.txt"
        evenp.write_bytes(b"".join(b"%d\tv%d%s\n" % (i, i, b"\\\\" if i % 2 else b"\\\\\\\\")
                                   + (b"5\tback\n" if i == 1500 else b"")
                                   for i in range(1, 2001)))
        eodj = d / "eodjunk.txt"
        eodj.write_bytes(b"".join(b"%d\tx\n" % i for i in range(1, 1001)) + b"\\.\n" + b"notanint\tz\n" * 1000)
        for f_ in (even, evenp, eodj):
            os.chmod(f_, 0o644)
        db.run(f"CREATE TABLE h_even (t text); COPY h_even FROM '{even}'; "
               f"CREATE TABLE h_eodj (id int, txt text); COPY h_eodj FROM '{eodj}'; "
               "CREATE TABLE c_even (t text) USING pgcolumnar; "
               "CREATE TABLE c_eodj (id int, txt text) USING pgcolumnar")
        _mkpart(db, "t_evenp", 4)
        _mkpart(db, "t_eodjp", 4)
        data = _read(even)
        offs = db.offsets(even, 4)
        if isinstance(data, bytes) and isinstance(offs, list) and len(offs) == 5:
            r["2084 even cuts"] = _even_run_cuts(data, offs)
        else:
            r["2084 even cuts"] = data if not isinstance(data, bytes) else query_error(f"offsets: {offs}")
        r["2084 evenp unsorted"] = db.sqlstate(f"SELECT pgcolumnar.parallel_copy('t_evenp'::regclass, '{evenp}', 4)")
        for key, tgt, src, heap in (("even single", "c_even", even, "h_even"),
                                    ("eodjunk single", "c_eodj", eodj, "h_eodj"),
                                    ("eodjunk part", "t_eodjp", eodj, "h_eodj")):
            r[f"2084 {key} rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('{tgt}'::regclass, '{src}', 4)")
            r[f"2084 {key} rows want"] = db.value(f"SELECT count(*) FROM {heap}")
            r[f"2084 {key} hash"] = db.set_hash(f"SELECT * FROM {tgt}")
            r[f"2084 {key} hash want"] = db.set_hash(f"SELECT * FROM {heap}")
            if key == "eodjunk single":
                r["2084 eodjunk single leak"] = db.value(LEAK)

        # Three fixture gaps the review of #2148 at 7a40d479 found; each let a mutant
        # of the new splitter code pass. bsnl64k.txt (single table) mixes runs of 1
        # and 3 and spans two 64 KiB reads: its middle record's run of 3 ends at byte
        # 65535 and the newline it escapes is byte 65536 (e1, e2, n35). multi.txt has
        # records of 3 and 4 lines with the key after them (n27, n45, n08). contp.txt
        # has an unsorted row after continued records (n44). eofrec.txt ends inside a
        # continued record with an unsorted key (n31). eodcrlf.txt is eodjunk.txt with
        # CRLF line ends (n36). twobad.txt has bad rows in two ranges; the load must
        # name the first, as heap COPY does (n04). The shell gives the byte layout.
        long_ = d / "bsnl64k.txt"
        long_.write_bytes(b"".join(_long_rec(i) for i in range(1, 3751)) + b"x" * 5533 + b"\\\\\\\ntail\n"
                          + b"".join(_long_rec(i) for i in range(3751, 7501)))
        multi = d / "multi.txt"
        # Odd records start with a line that is only \ and even records have a middle
        # line that is only \\\, so a run starts at byte 0 of a line (a2).
        multi.write_bytes(b"".join((b"\\\nm%d_b\\\\\\\nm%d_c\t%d\n" % (i, i, i)) if i % 2 else
                                   (b"m%d_a\\\n\\\\\\\nm%d_c\\\\\\\nm%d_d\t%d\n" % (i, i, i, i))
                                   for i in range(1, 2001)))
        contp = d / "contp.txt"
        contp.write_bytes(b"".join(b"%d\tline1_%d%s\nline2_%d\n" % (i, i, _odd_run(i), i)
                                   + (b"5\tback\n" if i == 1500 else b"") for i in range(1, 2001)))
        eofrec = d / "eofrec.txt"
        eofrec.write_bytes(b"".join(b"%d\tx%d\n" % (i, i) for i in range(1, 2001)) + b"5\tlast\\\\\\\n")
        eodcrlf = d / "eodcrlf.txt"
        eodcrlf.write_bytes(b"".join(b"%d\tx\r\n" % i for i in range(1, 1001)) + b"\\.\r\n"
                            + b"notanint\tz\r\n" * 1000)
        twobad = d / "twobad.txt"
        twobad.write_bytes(b"".join(b"bad_early\tz\n" if i == 1501 else b"bad_late\tz\n" if i == 3501
                                    else b"%d\tx%d\n" % (i, i) for i in range(1, 5001)))
        for f_ in (long_, multi, contp, eofrec, eodcrlf, twobad):
            os.chmod(f_, 0o644)
        db.run(f"CREATE TABLE h_long (t text); COPY h_long FROM '{long_}'; "
               f"CREATE TABLE h_multi (txt text, id int); COPY h_multi FROM '{multi}'; "
               f"CREATE TABLE h_eodcrlf (id int, txt text); COPY h_eodcrlf FROM '{eodcrlf}'; "
               "CREATE TABLE c_long (t text) USING pgcolumnar; "
               "CREATE TABLE c_eodcrlf (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE c_twobad (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_multip (txt text, id int) PARTITION BY RANGE (id); "
               "CREATE TABLE t_multip_a PARTITION OF t_multip FOR VALUES FROM (MINVALUE) TO (500) USING pgcolumnar; "
               "CREATE TABLE t_multip_b PARTITION OF t_multip FOR VALUES FROM (500) TO (1000) USING pgcolumnar; "
               "CREATE TABLE t_multip_c PARTITION OF t_multip FOR VALUES FROM (1000) TO (1500) USING pgcolumnar; "
               "CREATE TABLE t_multip_d PARTITION OF t_multip FOR VALUES FROM (1500) TO (MAXVALUE) USING pgcolumnar")
        _mkpart(db, "t_contp", 4)
        _mkpart(db, "t_eofrecp", 4)
        _mkpart(db, "t_eodcrlfp", 4)
        data = _read(long_)
        counts = db.value("SELECT concat_ws(' ', (SELECT count(*) FROM h_bsnl), (SELECT count(*) FROM h_bsnl2), "
                          "(SELECT count(*) FROM h_eod), (SELECT count(*) FROM h_even), (SELECT count(*) FROM h_eodj), "
                          "(SELECT count(*) FROM h_long), (SELECT count(*) FROM h_multi), "
                          "(SELECT count(*) FROM h_eodcrlf))")
        r["2084 premise"] = (f"{counts} {len(data)} {data[65535:65537].hex()}" if isinstance(data, bytes)
                             else data)
        for w in (2, 4):
            offs = db.offsets(long_, w)
            r[f"2084 long offsets {w}"] = " ".join(map(str, offs)) if isinstance(offs, list) else offs
        r["2084 contp unsorted"] = db.sqlstate(f"SELECT pgcolumnar.parallel_copy('t_contp'::regclass, '{contp}', 4)")
        r["2084 eofrec unsorted"] = db.sqlstate(
            f"SELECT pgcolumnar.parallel_copy('t_eofrecp'::regclass, '{eofrec}', 4)")
        for key, tgt, src, heap in (("long single", "c_long", long_, "h_long"),
                                    ("multi part", "t_multip", multi, "h_multi"),
                                    ("eodcrlf part", "t_eodcrlfp", eodcrlf, "h_eodcrlf"),
                                    ("eodcrlf single", "c_eodcrlf", eodcrlf, "h_eodcrlf")):
            r[f"2084 {key} rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('{tgt}'::regclass, '{src}', 4)")
            r[f"2084 {key} rows want"] = db.value(f"SELECT count(*) FROM {heap}")
            r[f"2084 {key} hash"] = db.set_hash(f"SELECT * FROM {tgt}")
            r[f"2084 {key} hash want"] = db.set_hash(f"SELECT * FROM {heap}")
        r["2084 twobad"] = db.bad_names(f"SELECT pgcolumnar.parallel_copy('c_twobad'::regclass, '{twobad}', 4)")

        # Three more gaps, from the review of #2148 at 29b71633. esc.txt has an escape
        # of a byte that is not a newline (\t) before an escaped newline (a1). In
        # eodstart.txt the \. line sits exactly on the first interior split offset for
        # 4 workers, with valid rows after it (a8). The shell gives the byte layout.
        esc = d / "esc.txt"
        esc.write_bytes(b"".join(b"x%d\\tq\\\ny%d\n" % (i, i) for i in range(1, 2001)))
        eodstart = d / "eodstart.txt"
        eodstart.write_bytes(b"".join(b"%04d\tx\n" % i for i in range(1, 501)) + b"\\.\n" + b"9999\ty\n" * 1499)
        for f_ in (esc, eodstart):
            os.chmod(f_, 0o644)
        db.run(f"CREATE TABLE h_esc (t text); COPY h_esc FROM '{esc}'; "
               f"CREATE TABLE h_eodstart (id int, txt text); COPY h_eodstart FROM '{eodstart}'; "
               "CREATE TABLE c_esc (t text) USING pgcolumnar; "
               "CREATE TABLE c_eodstart (id int, txt text) USING pgcolumnar")
        data = _read(eodstart)
        counts = db.value("SELECT concat_ws(' ', (SELECT count(*) FROM h_esc), (SELECT count(*) FROM h_eodstart))")
        r["2084 premise 2"] = f"{counts} {len(data)} {data[3500:3503].hex()}" if isinstance(data, bytes) else data
        for key, path in (("esc", esc), ("eodstart", eodstart)):
            offs = db.offsets(path, 4)
            r[f"2084 {key} offsets 4"] = " ".join(map(str, offs)) if isinstance(offs, list) else offs
        for key, tgt, src, heap in (("esc single", "c_esc", esc, "h_esc"),
                                    ("eodstart single", "c_eodstart", eodstart, "h_eodstart")):
            r[f"2084 {key} rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('{tgt}'::regclass, '{src}', 4)")
            r[f"2084 {key} rows want"] = db.value(f"SELECT count(*) FROM {heap}")
            r[f"2084 {key} hash"] = db.set_hash(f"SELECT * FROM {tgt}")
            r[f"2084 {key} hash want"] = db.set_hash(f"SELECT * FROM {heap}")

        # Two more gaps, from the review of #2148 at 7e71ab06. eod.txt loaded twice with
        # dedup on: nothing but the rollback after the marker resolves the ranges after
        # it (m1). contdot.txt (partitioned) puts a line that is only \. inside a
        # continued record: PG 17's COPY loads every row, PG 18's refuses with 22P04
        # (m5, which only PG 17 shows). The shell gives the byte layout.
        db.run("CREATE TABLE c_eodd (id int, txt text) USING pgcolumnar")
        for n in (1, 2):
            r[f"2084 eodd load {n}"] = db.value(f"SELECT pgcolumnar.parallel_copy('c_eodd'::regclass, '{eod}', 4, true)")
            r[f"2084 eodd leak {n}"] = db.value(LEAK)
        r["2084 eodd table"] = db.value("SELECT count(*) FROM c_eodd")
        r["2084 eodd want"] = db.value("SELECT count(*) FROM h_eod")
        # A leaked range holds locks for the rest of the run, so resolve any here.
        gids = db.value("SELECT coalesce(string_agg(gid, ' '), '') FROM pg_prepared_xacts"
                        " WHERE database = current_database()")
        for gid in (gids.split() if isinstance(gids, str) else ()):
            db.run(f"ROLLBACK PREPARED '{gid}'")
        contdot = d / "contdot.txt"
        contdot.write_bytes(b"".join(b"%d\tx\n" % i for i in range(1, 1000)) + b"999\tcont\\\n\\.\n"
                            + b"".join(b"%d\ty\n" % i for i in range(1000, 2000)))
        os.chmod(contdot, 0o644)
        db.run("CREATE TABLE h_contdot (id int, txt text); "
               "CREATE TABLE t_contdotp (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_contdotp_a PARTITION OF t_contdotp FOR VALUES FROM (MINVALUE) TO (500) USING pgcolumnar; "
               "CREATE TABLE t_contdotp_b PARTITION OF t_contdotp FOR VALUES FROM (500) TO (1000) USING pgcolumnar; "
               "CREATE TABLE t_contdotp_c PARTITION OF t_contdotp FOR VALUES FROM (1000) TO (1500) USING pgcolumnar; "
               "CREATE TABLE t_contdotp_d PARTITION OF t_contdotp FOR VALUES FROM (1500) TO (MAXVALUE) USING pgcolumnar")
        srv = db.value("SHOW server_version_num")
        r["2084 contdot want"] = "22P04" if str(srv).isdigit() and int(srv) >= 180000 else "2000 rows"
        r["2084 contdot heap"] = db.outcome(f"COPY h_contdot FROM '{contdot}'", "h_contdot")
        r["2084 contdot part"] = db.outcome(
            f"SELECT pgcolumnar.parallel_copy('t_contdotp'::regclass, '{contdot}', 4)", "t_contdotp")
        r["2084 contdot hash"] = db.set_hash("SELECT * FROM t_contdotp")
        r["2084 contdot hash want"] = db.set_hash("SELECT * FROM h_contdot")

        # Two more gaps, from the review of #2148 at 33724a76. eodcr.txt (\.\r\n in an
        # LF file) and eodnonl.txt (\. at the end with no newline) are partitioned loads
        # heap COPY refuses with 22P04; the last range must keep the marker line so its
        # loader refuses too (n22, n55). eodearly.txt has the \. line in the first range
        # (n57). The shell gives the byte layout.
        eodcr = d / "eodcr.txt"
        eodcr.write_bytes(b"".join(b"%d\tx\n" % i for i in range(1, 1001)) + b"\\.\r\n"
                          + b"".join(b"%d\ty\n" % i for i in range(1001, 2001)))
        eodnonl = d / "eodnonl.txt"
        eodnonl.write_bytes(b"".join(b"%d\tx\n" % i for i in range(1, 1001)) + b"\\.")
        eodearly = d / "eodearly.txt"
        eodearly.write_bytes(b"".join(b"%d\tx\n" % i for i in range(1, 101)) + b"\\.\n"
                             + b"".join(b"%d\tx\n" % i for i in range(101, 2001)))
        for f_ in (eodcr, eodnonl, eodearly):
            os.chmod(f_, 0o644)
        db.run("CREATE TABLE h_eodcr (id int, txt text); CREATE TABLE h_eodnonl (id int, txt text); "
               f"CREATE TABLE h_eodearly (id int, txt text); COPY h_eodearly FROM '{eodearly}'; "
               "CREATE TABLE c_eodearly (id int, txt text) USING pgcolumnar")
        for t in ("t_eodcrp", "t_eodnonlp"):
            db.run(f"CREATE TABLE {t} (id int, txt text) PARTITION BY RANGE (id); "
                   f"CREATE TABLE {t}_a PARTITION OF {t} FOR VALUES FROM (MINVALUE) TO (500) USING pgcolumnar; "
                   f"CREATE TABLE {t}_b PARTITION OF {t} FOR VALUES FROM (500) TO (1000) USING pgcolumnar; "
                   f"CREATE TABLE {t}_c PARTITION OF {t} FOR VALUES FROM (1000) TO (1500) USING pgcolumnar; "
                   f"CREATE TABLE {t}_d PARTITION OF {t} FOR VALUES FROM (1500) TO (MAXVALUE) USING pgcolumnar")
        for key, path in (("eodcr", eodcr), ("eodnonl", eodnonl)):
            r[f"2084 {key} heap"] = db.outcome(f"COPY h_{key} FROM '{path}'", f"h_{key}")
            r[f"2084 {key} part"] = db.outcome(
                f"SELECT pgcolumnar.parallel_copy('t_{key}p'::regclass, '{path}', 4)", f"t_{key}p")
            r[f"2084 {key} left"] = f"{db.value(f'SELECT count(*) FROM t_{key}p')} {db.value(LEAK)}"
        data = _read(eodearly)
        offs = db.offsets(eodearly, 4)
        r["2084 eodearly premise"] = (
            f"{db.value('SELECT count(*) FROM h_eodearly')} {len(data)} {data[492:495].hex()} "
            f"{' '.join(map(str, offs)) if isinstance(offs, list) else offs}" if isinstance(data, bytes) else data)
        r["2084 eodearly rows"] = db.value(f"SELECT pgcolumnar.parallel_copy('c_eodearly'::regclass, '{eodearly}', 4)")
        r["2084 eodearly rows want"] = db.value("SELECT count(*) FROM h_eodearly")
        r["2084 eodearly hash"] = db.set_hash("SELECT * FROM c_eodearly")
        r["2084 eodearly hash want"] = db.set_hash("SELECT * FROM h_eodearly")
        r["2084 eodearly leak"] = db.value(LEAK)

        # ---- #2202: the key parser reads COPY escapes as COPY does ---------------
        # The partitioned splitter reads the fields up to the key itself, so it must
        # split and decode them as core COPY's text format does: a backslash and a raw
        # TAB are a TAB in the value, \NNN, \xHH and \b \f \n \r \t \v decode, two
        # backslashes are one, any other escaped byte is itself, and a field that is
        # exactly \N is NULL. Each file is loaded by heap COPY into a heap table
        # partitioned the same way and by parallel_copy with 2 and 4 workers, and the
        # outcome, the rows per partition bound and the rows with their bound must
        # agree. The shell lists the files.
        named = (b"\\t%d", b"%d\\n", b"\\v%d\\f", b"\\r%d", b"\\ %d", b"\\+%d")
        esc_files = {
            "esctab": ("tk", b"".join(b"a\\\tb%d\t%d\n" % (i, i) for i in range(1, 2001))),
            "octkey": ("kt", b"".join(b"".join(b"\\%03o" % c for c in b"%d" % i) + b"\tx%d\n" % i
                                      for i in range(1, 2001))),
            "hexkey": ("kt", b"".join(b"".join(b"\\x%02x" % c for c in b"%d" % i) + b"\tx%d\n" % i
                                      for i in range(1, 2001))),
            "namedkey": ("kt", b"".join(named[i % 6] % i + b"\tx%d\n" % i for i in range(1, 2001))),
            "escfield": ("tk", b"".join(b"\\N\t%d\n" % i if i % 7 == 0 else
                                        b"o\\101h\\x41n\\b\\f\\n\\r\\t\\v\\\\s\\\tq\\N%d\t%d\n" % (i, i)
                                        for i in range(1, 2001))),
            "bsbs": ("tk", b"".join(b"a%d\\\\\t%d\n" % (i, i) if i % 2 else b"a%d\\\\\\\tb\t%d\n" % (i, i)
                                    for i in range(1, 2001))),
            "nullkey": ("kt", b"".join(b"\\N\tnull\n" if i == 1200 else b"%d\tx%d\n" % (i, i)
                                       for i in range(1, 2001))),
            "plainkt": ("kt", b"".join(b"%d\tx%d\n" % (i, i) for i in range(1, 2001))),
            "plaintk": ("tk", b"".join(b"a%d\t%d\n" % (i, i) for i in range(1, 2001))),
        }
        esc_paths = {}
        for key, (shape, body) in esc_files.items():
            esc_paths[key] = d / f"{key}.txt"
            esc_paths[key].write_bytes(body)
            os.chmod(esc_paths[key], 0o644)
            cols = "id int, t text" if shape == "kt" else "t text, id int"
            for tbl, am in ((f"h_{key}", "heap"), (f"t_{key}", "pgcolumnar")):
                db.run(f"DROP TABLE IF EXISTS {tbl} CASCADE; CREATE TABLE {tbl} ({cols}) PARTITION BY RANGE (id); "
                       f"CREATE TABLE {tbl}_a PARTITION OF {tbl} FOR VALUES FROM (MINVALUE) TO (500) USING {am}; "
                       f"CREATE TABLE {tbl}_b PARTITION OF {tbl} FOR VALUES FROM (500) TO (1000) USING {am}; "
                       f"CREATE TABLE {tbl}_c PARTITION OF {tbl} FOR VALUES FROM (1000) TO (1500) USING {am}; "
                       f"CREATE TABLE {tbl}_d PARTITION OF {tbl} FOR VALUES FROM (1500) TO (MAXVALUE) USING {am}")
        for key, path in esc_paths.items():
            r[f"2202 {key} heap"] = _esc_reading(db, f"COPY h_{key} FROM '{path}'", f"h_{key}")
        for key, path in esc_paths.items():
            for w in (2, 4):
                db.run(f"TRUNCATE t_{key}")
                r[f"2202 {key} {w}"] = _esc_reading(
                    db, f"SELECT pgcolumnar.parallel_copy('t_{key}'::regclass, '{path}', {w})", f"t_{key}")
        r["2202 premise"] = " ".join(
            [str(r[f"2202 {k} heap"]).split(" | ")[0] for k in
             ("esctab", "octkey", "hexkey", "namedkey", "escfield", "bsbs", "plainkt", "plaintk", "nullkey")]
            + [str(db.value("SELECT count(*) FROM h_esctab WHERE t = 'a' || chr(9) || 'b' || id")),
               esc_files["esctab"][1][:4].hex(), esc_files["octkey"][1][:4].hex()])

        # Over-applied rules (review of the first version): each of these files loads,
        # or fails, the way heap COPY does only if the decoder applies its rules no wider
        # than COPY. nulkey and highbit load in a database created with ENCODING 'UTF8',
        # so the encoding check does not depend on the cluster's locale. The shell lists
        # what each file holds. For nprefkey and bsnkey the outcome also carries the
        # error's message: a key read as NULL by mistake reaches core COPY in a loader,
        # which refuses it with the same SQLSTATE behind "worker N failed:".

        def row1200(key):
            return b"".join(key + b"\tx1200\n" if i == 1200 else b"%d\tx%d\n" % (i, i) for i in range(1, 2001))

        over_files = {
            "nprefkey": ("kt", row1200(b"\\N5")),
            "bsnkey": ("kt", row1200(b"\\\\N")),
            "escother": ("kt", b"".join(b"".join(b"\\" + bytes([c]) if c in b"89" else bytes([c]) for c in b"%d" % i)
                                        + b"\tx%d\n" % i for i in range(1, 2001))),
            "hexlit": ("tk", b"".join(b"a%d\\x\t%d\n" % (i, i) if i % 2 else b"a%d\\xg\t%d\n" % (i, i)
                                      for i in range(1, 2001))),
            "hexlitkey": ("kt", row1200(b"1200\\x")),
            "nulkey": ("kt", row1200(b"\\x00")),
            "highbit": ("kt", row1200(b"1200\\351")),
        }
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB_UTF8} WITH (FORCE)")
            a.execute(f"CREATE DATABASE {DB_UTF8} ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")
        udb = _Db(pgc_cluster.dsn(dbname=DB_UTF8))
        udb.run("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        over_db = {k: (udb if k in ("nulkey", "highbit") else db) for k in over_files}
        for key, (shape, body) in over_files.items():
            esc_paths[key] = d / f"{key}.txt"
            esc_paths[key].write_bytes(body)
            os.chmod(esc_paths[key], 0o644)
            cols = "id int, t text" if shape == "kt" else "t text, id int"
            for tbl, am in ((f"h_{key}", "heap"), (f"t_{key}", "pgcolumnar")):
                over_db[key].run(
                    f"DROP TABLE IF EXISTS {tbl} CASCADE; CREATE TABLE {tbl} ({cols}) PARTITION BY RANGE (id); "
                    f"CREATE TABLE {tbl}_a PARTITION OF {tbl} FOR VALUES FROM (MINVALUE) TO (500) USING {am}; "
                    f"CREATE TABLE {tbl}_b PARTITION OF {tbl} FOR VALUES FROM (500) TO (1000) USING {am}; "
                    f"CREATE TABLE {tbl}_c PARTITION OF {tbl} FOR VALUES FROM (1000) TO (1500) USING {am}; "
                    f"CREATE TABLE {tbl}_d PARTITION OF {tbl} FOR VALUES FROM (1500) TO (MAXVALUE) USING {am}")
        for key in over_files:
            r[f"2202 {key} heap"] = _esc_reading(over_db[key], f"COPY h_{key} FROM '{esc_paths[key]}'", f"h_{key}",
                                                 msg=key in ("nprefkey", "bsnkey"))
        for key in over_files:
            for w in (2, 4):
                over_db[key].run(f"TRUNCATE t_{key}")
                r[f"2202 {key} {w}"] = _esc_reading(
                    over_db[key], f"SELECT pgcolumnar.parallel_copy('t_{key}'::regclass, '{esc_paths[key]}', {w})",
                    f"t_{key}", msg=key in ("nprefkey", "bsnkey"))
        r["2202 premise 2"] = " ".join(
            [str(r[f"2202 {k} heap"]).split(" | ")[0] for k in
             ("escother", "hexlit", "nprefkey", "bsnkey", "hexlitkey", "nulkey", "highbit")]
            + [str(db.value("SELECT count(*) FROM h_hexlit "
                            "WHERE t = 'a' || id || CASE WHEN id % 2 = 1 THEN 'x' ELSE 'xg' END")),
               str(udb.value("SELECT pg_encoding_to_char(encoding) FROM pg_database "
                             "WHERE datname = current_database()"))])

        # Six more decoder rules, from jdatcmd's review of 19bb9309 (M04-M07, M10 and
        # M13 there). oct400 loads in the UTF8 database. The shell lists the files.

        def tk_row1200(row):
            return b"".join(row if i == 1200 else b"a%d\t%d\n" % (i, i) for i in range(1, 2001))

        more_files = {
            "crtk": ("tk", b"".join(b"a%d\t%d\r" % (i, i) for i in range(1, 2001))),
            "barecr": ("tk", tk_row1200(b"a\t1200\rjunk\n")),
            "bseof": ("tk", b"".join(b"a%d\t%d\n" % (i, i) for i in range(1, 2000)) + b"a2000\t2000\\"),
            "hex3": ("kt", row1200(b"\\x31200")),
            "hexspc": ("kt", row1200(b"\\x201200\\x20")),
            "oct400": ("kt", row1200(b"12\\400")),
            "hexupper": ("kt", row1200(b"\\x2B1200")),
            "toofew": ("tk", tk_row1200(b"a\n")),
        }
        for key in more_files:
            over_db[key] = udb if key == "oct400" else db
        for key, (shape, body) in more_files.items():
            esc_paths[key] = d / f"{key}.txt"
            esc_paths[key].write_bytes(body)
            os.chmod(esc_paths[key], 0o644)
            cols = "id int, t text" if shape == "kt" else "t text, id int"
            for tbl, am in ((f"h_{key}", "heap"), (f"t_{key}", "pgcolumnar")):
                over_db[key].run(
                    f"DROP TABLE IF EXISTS {tbl} CASCADE; CREATE TABLE {tbl} ({cols}) PARTITION BY RANGE (id); "
                    f"CREATE TABLE {tbl}_a PARTITION OF {tbl} FOR VALUES FROM (MINVALUE) TO (500) USING {am}; "
                    f"CREATE TABLE {tbl}_b PARTITION OF {tbl} FOR VALUES FROM (500) TO (1000) USING {am}; "
                    f"CREATE TABLE {tbl}_c PARTITION OF {tbl} FOR VALUES FROM (1000) TO (1500) USING {am}; "
                    f"CREATE TABLE {tbl}_d PARTITION OF {tbl} FOR VALUES FROM (1500) TO (MAXVALUE) USING {am}")
        for key in more_files:
            r[f"2202 {key} heap"] = _esc_reading(over_db[key], f"COPY h_{key} FROM '{esc_paths[key]}'", f"h_{key}")
        for key in more_files:
            for w in (2, 4):
                over_db[key].run(f"TRUNCATE t_{key}")
                r[f"2202 {key} {w}"] = _esc_reading(
                    over_db[key], f"SELECT pgcolumnar.parallel_copy('t_{key}'::regclass, '{esc_paths[key]}', {w})",
                    f"t_{key}")
        r["2202 premise 3"] = " ".join(
            [str(r[f"2202 {k} heap"]).split(" | ")[0] for k in
             ("crtk", "bseof", "hex3", "hexspc", "hexupper", "barecr", "toofew", "oct400")]
            + [str(more_files["crtk"][1].count(b"\n")), more_files["bseof"][1][-2:].hex()])

        # Two more, from jdatcmd's re-review at 960286e1 (M15 and M16 there): a \N key in
        # the last column, a lowercase hex digit, and a date key whose row 1200 writes its
        # dashes as \055 and \x2d, partitioned at 500, 1000 and 1500 days after 2020-01-01.
        day0 = datetime.date(2020, 1, 1)

        def date_key(i):
            k = (day0 + datetime.timedelta(days=i)).isoformat().encode()
            return k[:4] + b"\\055" + k[5:7] + b"\\x2d" + k[8:] if i == 1200 else k

        last_files = {
            "nullkeylast": ("t text, id int", tk_row1200(b"a\t\\N\n")),
            "hexlower": ("id int, t text", row1200(b"\\x2b1200")),
            "dateesc": ("id date, t text", b"".join(date_key(i) + b"\tx%d\n" % i for i in range(1, 2001))),
        }
        for key, (cols, body) in last_files.items():
            esc_paths[key] = d / f"{key}.txt"
            esc_paths[key].write_bytes(body)
            os.chmod(esc_paths[key], 0o644)
            b = ("'2021-05-15'", "'2022-09-27'", "'2024-02-09'") if key == "dateesc" else ("500", "1000", "1500")
            for tbl, am in ((f"h_{key}", "heap"), (f"t_{key}", "pgcolumnar")):
                db.run(f"DROP TABLE IF EXISTS {tbl} CASCADE; CREATE TABLE {tbl} ({cols}) PARTITION BY RANGE (id); "
                       f"CREATE TABLE {tbl}_a PARTITION OF {tbl} FOR VALUES FROM (MINVALUE) TO ({b[0]}) USING {am}; "
                       f"CREATE TABLE {tbl}_b PARTITION OF {tbl} FOR VALUES FROM ({b[0]}) TO ({b[1]}) USING {am}; "
                       f"CREATE TABLE {tbl}_c PARTITION OF {tbl} FOR VALUES FROM ({b[1]}) TO ({b[2]}) USING {am}; "
                       f"CREATE TABLE {tbl}_d PARTITION OF {tbl} FOR VALUES FROM ({b[2]}) TO (MAXVALUE) USING {am}")
        for key in last_files:
            r[f"2202 {key} heap"] = _esc_reading(db, f"COPY h_{key} FROM '{esc_paths[key]}'", f"h_{key}")
        for key in last_files:
            for w in (2, 4):
                db.run(f"TRUNCATE t_{key}")
                r[f"2202 {key} {w}"] = _esc_reading(
                    db, f"SELECT pgcolumnar.parallel_copy('t_{key}'::regclass, '{esc_paths[key]}', {w})", f"t_{key}")
        r["2202 premise 4"] = " ".join(
            [str(r[f"2202 {k} heap"]).split(" | ")[0] for k in ("hexlower", "dateesc", "nullkeylast")]
            + [last_files["dateesc"][1].split(b"\n")[1199].split(b"\t")[0].hex(),
               str(db.value("SELECT count(*) FROM h_dateesc WHERE id = date '2023-04-15'")),
               " ".join(str((datetime.date.fromisoformat(x) - day0).days)
                        for x in ("2021-05-15", "2022-09-27", "2024-02-09"))])

        # ---- #2080: a single table with a unique index needs one worker ---------
        # statement_timeout turns the old hang into 57014, a red the test can read.
        # t_uk's second, non-unique index comes after its primary key, so the
        # refusal must find the unique index when it is not the last one. t_ui's
        # non-unique index comes before its unique one, so the refusal must also
        # find the unique index when it is not the first one. t_ui's unique index
        # has two key columns, so the refusal must not count only one-column ones.
        db.run("CREATE TABLE t_uk (id int PRIMARY KEY, txt text) USING pgcolumnar; "
               "CREATE INDEX t_uk_txt ON t_uk (txt); "
               "CREATE TABLE t_ui (id int, txt text) USING pgcolumnar; "
               "CREATE INDEX t_ui_txt ON t_ui (txt); "
               "CREATE UNIQUE INDEX t_ui_id ON t_ui (id, txt); "
               "CREATE TABLE t_uk1 (id int PRIMARY KEY, txt text) USING pgcolumnar; "
               "CREATE TABLE t_nu (id int, txt text) USING pgcolumnar; "
               "CREATE INDEX t_nu_id ON t_nu (id)")
        r["unique pk"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uk'::regclass, '{f}', 2)", timeout="10s")
        r["unique index"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_ui'::regclass, '{f}', 4)", timeout="10s")
        # An exclusion constraint: indisunique false, indisexclusion true. Its keys
        # are distinct, so a load that is not refused would succeed.
        db.run("CREATE TABLE t_ux (id int, txt text, EXCLUDE USING btree (id WITH =)) USING pgcolumnar")
        r["exclusion"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_ux'::regclass, '{f}', 2)", timeout="10s")
        # A deferrable unique index and a partial unique index whose predicate
        # every row matches are refused too. The keys are distinct, so a
        # deferrable load that is not refused would succeed.
        db.run("CREATE TABLE t_ud (id int UNIQUE DEFERRABLE INITIALLY DEFERRED, txt text) USING pgcolumnar; "
               "CREATE TABLE t_up (id int, txt text) USING pgcolumnar; "
               "CREATE UNIQUE INDEX t_up_id ON t_up (id) WHERE id >= 0")
        r["deferrable"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_ud'::regclass, '{f}', 2)", timeout="10s")
        r["partial"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_up'::regclass, '{f}', 2)", timeout="10s")
        # A deferrable exclusion constraint: indisunique and indimmediate are
        # false, so only indisexclusion catches it. An expression unique index:
        # the loaders hash its key into their unique locks, so two loaders wait
        # on each other even with distinct keys. The keys are distinct, so a load
        # that is not refused would succeed or hang, and either is red.
        db.run("CREATE TABLE t_uxd (id int, txt text, "
               "EXCLUDE USING btree (id WITH =) DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar; "
               "CREATE TABLE t_ue (id int, txt text) USING pgcolumnar; "
               "CREATE UNIQUE INDEX t_ue_id ON t_ue ((id + 0))")
        r["deferrable exclusion"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uxd'::regclass, '{f}', 2)", timeout="10s")
        r["expression"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_ue'::regclass, '{f}', 2)", timeout="10s")
        # A gist exclusion constraint, whose ranges do not overlap: the refusal
        # must not look at the access method. A NULLS NOT DISTINCT unique index
        # with an INCLUDE column: the refusal must not compare indnatts with
        # indnkeyatts or read indnullsnotdistinct.
        db.run("CREATE TABLE t_gx (id int, txt text, "
               "EXCLUDE USING gist (int4range(id, id, '[]') WITH &&)) USING pgcolumnar; "
               "CREATE TABLE t_inc (id int, txt text, "
               "UNIQUE NULLS NOT DISTINCT (id) INCLUDE (txt)) USING pgcolumnar")
        r["gist exclusion"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_gx'::regclass, '{f}', 2)", timeout="10s")
        r["include"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_inc'::regclass, '{f}', 2)", timeout="10s")
        # The refusal keeps its place in the order of checks: 42501 for a caller
        # without INSERT first (#563), the #1886 refusal for a URL first, and
        # dedup => true does not skip the calling backend's refusal.
        db.run("DO $$ BEGIN "
               "IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pcopy_noins') THEN "
               "CREATE ROLE pcopy_noins; END IF; END $$; "
               "GRANT pg_read_server_files TO pcopy_noins; "
               "GRANT USAGE ON SCHEMA pgcolumnar TO pcopy_noins; "
               "GRANT SELECT ON t_uk TO pcopy_noins")
        r["no insert"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uk'::regclass, '{f}', 2)",
            timeout="10s", options="-c role=pcopy_noins")
        r["unique url"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uk'::regclass, '{REMOTE_S3}', 2)", timeout="10s")
        r["unique dedup"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uk'::regclass, '{f}', 2, dedup => true)", timeout="10s")
        # A heap target with a primary key gets 42809 first (#2209), and the
        # refusal comes before the file is opened, so a missing file on a table
        # with a primary key gets 0A000. With 1 worker the same call gets 58P01.
        r["heap pk premise"] = db.value(
            "SELECT count(*) FROM pg_index WHERE indrelid = 't_heaptgt'::regclass AND indisprimary")
        r["heap pk"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_heaptgt'::regclass, '{f}', 2)", timeout="10s")
        r["missing path"] = str(d / "nope.txt")
        r["unique missing"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uk'::regclass, '{d / 'nope.txt'}', 2)", timeout="10s")
        r["unique missing 1"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uk'::regclass, '{d / 'nope.txt'}', 1)", timeout="10s")
        # An invalid unique index counts too. A CREATE UNIQUE INDEX CONCURRENTLY
        # that fails after its index became ready leaves it invalid but ready,
        # and a ready unique index still checks every insert. The build is
        # cancelled by statement_timeout while pgcolumnar.validate_hold_ms holds
        # its validate pass, which runs once the index is ready (before #2099
        # every CONCURRENTLY build on a columnar table failed there on its own).
        # The table is empty and the file's keys are distinct, so a load that is
        # not refused would succeed.
        db.run("CREATE TABLE t_uv (id int, txt text) USING pgcolumnar")
        db.remote_refusal("CREATE UNIQUE INDEX CONCURRENTLY t_uv_id ON t_uv (id)", timeout="1s",
                          options="-c pgcolumnar.validate_hold_ms=10000")
        r["invalid premise"] = db.value(
            "SELECT concat_ws('|', indisunique, indisvalid, indisready) FROM pg_index "
            "WHERE indrelid = 't_uv'::regclass")
        r["invalid"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_uv'::regclass, '{f}', 2)", timeout="10s")
        # The default worker count is more than one here: max_parallel_workers=4
        # gives 2. The calling backend must refuse it with its hint.
        db.run("CREATE TABLE t_ukd (id int PRIMARY KEY, txt text) USING pgcolumnar")
        r["default workers"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_ukd'::regclass, '{f}')",
            timeout="10s", options="-c max_parallel_workers=4")
        r["unique empty"] = db.value(
            "SELECT (SELECT count(*) FROM t_uk) + (SELECT count(*) FROM t_ui) + (SELECT count(*) FROM t_ud) "
            "+ (SELECT count(*) FROM t_up) + (SELECT count(*) FROM t_uv) + (SELECT count(*) FROM t_ukd) "
            "+ (SELECT count(*) FROM t_ue) + (SELECT count(*) FROM t_inc)")
        r["exclusion empty"] = db.value("SELECT (SELECT count(*) FROM t_ux) + (SELECT count(*) FROM t_uxd) "
                                        "+ (SELECT count(*) FROM t_gx)")
        r["unique one worker"] = db.value(
            f"SELECT pgcolumnar.parallel_copy('t_uk1'::regclass, '{f}', 1)", timeout="30s")
        r["non-unique index"] = db.value(
            f"SELECT pgcolumnar.parallel_copy('t_nu'::regclass, '{f}', 2)", timeout="30s")
        # A partitioned target with a primary key keeps more than one worker: each
        # worker loads distinct partitions. Its parent's index is unique, so a
        # refusal that also covered partitioned targets would refuse this.
        db.run("CREATE TABLE t_ppk (id int PRIMARY KEY, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_ppk_1 PARTITION OF t_ppk FOR VALUES FROM (MINVALUE) TO (1251) USING pgcolumnar; "
               "CREATE TABLE t_ppk_2 PARTITION OF t_ppk FOR VALUES FROM (1251) TO (2501) USING pgcolumnar; "
               "CREATE TABLE t_ppk_3 PARTITION OF t_ppk FOR VALUES FROM (2501) TO (3751) USING pgcolumnar; "
               "CREATE TABLE t_ppk_4 PARTITION OF t_ppk FOR VALUES FROM (3751) TO (MAXVALUE) USING pgcolumnar")
        loaded = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_ppk'::regclass, '{f}', 4)", timeout="30s")
        r["partitioned pk"] = f"{loaded} | {db.value('SELECT count(*) FROM t_ppk')}"

        # A unique index created after the calling backend's check, before the
        # loaders open the table. A second session holds SHARE on t_ur: the check
        # passes, and the coordinator stops at ROW EXCLUSIVE before any loader
        # starts. Once it waits, the session creates the unique index and commits.
        db.run("CREATE TABLE t_ur (id int, txt text) USING pgcolumnar")
        r["unique late"] = db.unique_index_after_check(f)
        r["unique late empty"] = db.value("SELECT count(*) FROM t_ur")
        # The same with 4 workers, where every loader must refuse. A row trigger
        # that calls nextval records any insert, because a sequence does not roll
        # back: no loader may insert a row. The trigger arrives with the index,
        # after the calling backend's check, which would refuse the trigger
        # itself (#2187). Each loader checks the index first.
        db.run("CREATE TABLE t_ur4 (id int, txt text) USING pgcolumnar; "
               "CREATE SEQUENCE t_ur4_rows; "
               "CREATE FUNCTION t_ur4_row() RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN PERFORM nextval('t_ur4_rows'); RETURN NEW; END $$")
        late4 = db.unique_index_after_check(f, "t_ur4", 4, ddl=[
            "CREATE UNIQUE INDEX t_ur4_id ON t_ur4 (id)",
            "CREATE TRIGGER t_ur4_row BEFORE INSERT ON t_ur4 FOR EACH ROW EXECUTE FUNCTION t_ur4_row()"])
        inserted = db.value("SELECT CASE WHEN is_called THEN 'a loader inserted a row' "
                            "ELSE 'no row inserted' END FROM t_ur4_rows")
        r["unique late 4"] = f"{late4} | {inserted}"
        # ---- #2200: a temporal primary key is a unique AND an exclusion index ----
        # PostgreSQL 18's PRIMARY KEY (id, during WITHOUT OVERLAPS) builds one index
        # with indisunique and indisexclusion both true. With the refusal testing
        # `indisunique != indisexclusion`, every other test here passed and this load
        # of distinct keys hung until its statement_timeout (57014). The file has a
        # third column, so the rows fit: a load that is not refused would run. The int
        # key part needs btree_gist; without it the table is never made and the test
        # reads that failure. WITHOUT OVERLAPS does not exist before 18.
        r["major"] = db.value("SELECT current_setting('server_version_num')::int / 10000")
        if isinstance(r["major"], int) and r["major"] >= 18:
            tpk = _server_file(db, d, "temporal_pk.txt",
                               "SELECT g, 'host_'||g, daterange(date '2020-01-01' + g, date '2020-01-01' + g + 1) "
                               "FROM generate_series(1, 5000) g")
            try:
                with psycopg.connect(db.dsn, autocommit=True) as conn:
                    conn.execute("CREATE EXTENSION IF NOT EXISTS btree_gist; "
                                 "CREATE TABLE t_utp (id int, txt text, during daterange, "
                                 "PRIMARY KEY (id, during WITHOUT OVERLAPS)) USING pgcolumnar")
            except psycopg.Error as exc:
                r["temporal pk"] = f"setup failed: {exc.sqlstate} {_message(exc)}"
            else:
                refusal = db.remote_refusal(
                    f"SELECT pgcolumnar.parallel_copy('t_utp'::regclass, '{tpk}', 2)", timeout="10s")
                r["temporal pk"] = f"{refusal} | {db.value('SELECT count(*) FROM t_utp')} rows"

        # ---- #2187: a lock queued between the loaders, a trigger, a cancel ---------
        # 1. CREATE INDEX queued after the first loader's lock and before the others'.
        db.run("CREATE TABLE t_mo (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_mo4 (id int, txt text) USING pgcolumnar")
        r["mid open seen"], r["mid open"] = db.index_mid_open(f, "t_mo", 2, "CREATE UNIQUE INDEX t_mo_id ON t_mo (id)")
        r["mid open 4 seen"], r["mid open 4"] = db.index_mid_open(f, "t_mo4", 4, "CREATE INDEX t_mo4_id ON t_mo4 (id)")
        # A loader that exits before it opens the table.
        db.run("CREATE TABLE t_gone (id int, txt text) USING pgcolumnar")
        r["gone"] = db.gone_load(f, "t_gone")
        # 2. A cancelled load, with one loader prepared and one waiting on a row.
        db.run("CREATE TABLE t_cx_ref (id int PRIMARY KEY); "
               "INSERT INTO t_cx_ref SELECT generate_series(1, 5000); "
               "CREATE TABLE t_cx (id int REFERENCES t_cx_ref, txt text) USING pgcolumnar; "
               "CREATE FUNCTION t_cx_load(f text) RETURNS text LANGUAGE plpgsql AS $$ "
               "BEGIN PERFORM pgcolumnar.parallel_copy('t_cx'::regclass, f, 2); RETURN 'no error'; "
               "EXCEPTION WHEN query_canceled THEN RETURN SQLSTATE || ' ' || SQLERRM || ' | same session ' || "
               "(SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()); END $$")
        r["cancel seen"], cancelled = db.cancelled_load(f, "t_cx", "t_cx_ref")
        r["cancel"] = f"{cancelled} | after {db.value(LEAK)}"
        # 3. Triggers on INSERT.
        db.run("CREATE TABLE t_tgk (id int PRIMARY KEY) USING pgcolumnar; "
               "CREATE FUNCTION t_tg_row() RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN INSERT INTO t_tgk VALUES (NEW.id); RETURN NEW; END $$; "
               "CREATE FUNCTION t_tg_stmt() RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN INSERT INTO t_tgk SELECT -pg_backend_pid(); RETURN NULL; END $$; "
               "CREATE TABLE t_tga (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tga_k AFTER INSERT ON t_tga FOR EACH ROW EXECUTE FUNCTION t_tg_row(); "
               "CREATE TABLE t_tgb (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgb_k BEFORE INSERT ON t_tgb FOR EACH ROW EXECUTE FUNCTION t_tg_row(); "
               "CREATE TABLE t_tgs (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgs_k AFTER INSERT ON t_tgs FOR EACH STATEMENT EXECUTE FUNCTION t_tg_stmt()")
        r["trigger after"] = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_tga'::regclass, '{f}', 2)", timeout="10s")
        r["trigger before"] = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_tgb'::regclass, '{f}', 2)", timeout="10s")
        r["trigger stmt"] = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_tgs'::regclass, '{f}', 4)", timeout="10s")
        # The trigger refusal comes before the file is opened, like the
        # unique-index one (#2252, #2209), so a missing file on a table with an
        # INSERT trigger gets 0A000. With 1 worker the same call gets 58P01.
        r["trigger missing"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_tga'::regclass, '{d / 'nope.txt'}', 2)", timeout="10s")
        r["trigger missing 1"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_tga'::regclass, '{d / 'nope.txt'}', 1)", timeout="10s")
        # A trigger that writes a columnar table with no index and no storage row yet.
        db.run("CREATE TABLE t_tgn_log (id int) USING pgcolumnar; "
               "CREATE FUNCTION t_tg_fresh() RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN INSERT INTO t_tgn_log VALUES (NEW.id); RETURN NEW; END $$; "
               "CREATE TABLE t_tgn (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgn_k AFTER INSERT ON t_tgn FOR EACH ROW EXECUTE FUNCTION t_tg_fresh()")
        fresh = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_tgn'::regclass, '{f}', 2)", timeout="10s")
        r["trigger fresh"] = (f"{fresh} | {db.value('SELECT count(*) FROM t_tgn')} "
                              f"{db.value('SELECT count(*) FROM t_tgn_log')} | leak {db.value(LEAK)}")
        r["trigger empty"] = (f"{db.value('SELECT count(*) FROM t_tga')} {db.value('SELECT count(*) FROM t_tgb')} "
                              f"{db.value('SELECT count(*) FROM t_tgs')} | {db.value('SELECT count(*) FROM t_tgk')} | "
                              f"leak {db.value(LEAK)}")
        db.run("CREATE TABLE t_tgl (id int, txt text) USING pgcolumnar")
        late_tg = db.unique_index_after_check(f, "t_tgl", 2, ddl=[
            "CREATE TRIGGER t_tgl_k AFTER INSERT ON t_tgl FOR EACH ROW EXECUTE FUNCTION t_tg_row()"])
        r["trigger late"] = (f"{late_tg} | {db.value('SELECT count(*) FROM t_tgl')} "
                             f"{db.value('SELECT count(*) FROM t_tgk')}")
        db.run("CREATE TABLE t_tg1 (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tg1_k AFTER INSERT ON t_tg1 FOR EACH ROW EXECUTE FUNCTION t_tg_row(); "
               "CREATE TABLE t_tgd (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgd_k AFTER INSERT ON t_tgd FOR EACH ROW EXECUTE FUNCTION t_tg_row(); "
               "ALTER TABLE t_tgd DISABLE TRIGGER t_tgd_k; "
               "CREATE TABLE t_tgf_ref (id int PRIMARY KEY); "
               "INSERT INTO t_tgf_ref SELECT generate_series(1, 5000); "
               "CREATE TABLE t_tgf (id int REFERENCES t_tgf_ref, txt text) USING pgcolumnar; "
               "CREATE TABLE t_tgu (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgu_k AFTER UPDATE ON t_tgu FOR EACH ROW EXECUTE FUNCTION t_tg_row()")
        one = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_tg1'::regclass, '{f}', 1)", timeout="30s")
        r["trigger one"] = f"{one} | {db.value('SELECT count(*) FROM t_tgk')}"
        for key, t in (("trigger disabled", "t_tgd"), ("trigger fk", "t_tgf"), ("trigger update", "t_tgu")):
            got = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('{t}'::regclass, '{f}', 2)", timeout="30s")
            r[key] = f"{got} | {db.value(f'SELECT count(*) FROM {t}')}"

        # ---- #2092: a load into a table with a projection fills the projection ----
        r["projection"] = " ".join(_projection_load(db, f, w, pre) for w, pre in ((1, 0), (2, 1000)))
        r["projection leak"] = db.value(LEAK)
        r["projection up"] = _survived(db, pgc_cluster, before)

        # ---- #2183: a lock the caller holds is refused, not waited on -------------
        db.run("CREATE TABLE t_lkc (id int, txt text) USING pgcolumnar; CREATE TABLE t_lkc_other (a int)")
        _mkpart(db, "t_lkp", 4)
        for key, setup, table in (
                ("lk ael", "LOCK TABLE t_lkc IN ACCESS EXCLUSIVE MODE", "t_lkc"),
                ("lk trunc", "TRUNCATE t_lkc", "t_lkc"),
                ("lk share", "LOCK TABLE t_lkc IN SHARE MODE", "t_lkc"),
                ("lk rowex", "LOCK TABLE t_lkc IN ROW EXCLUSIVE MODE", "t_lkc"),
                ("lk other", "LOCK TABLE t_lkc_other IN ACCESS EXCLUSIVE MODE", "t_lkc"),
                ("lk part", "LOCK TABLE t_lkp_p2 IN ACCESS EXCLUSIVE MODE", "t_lkp")):
            r[key] = _self_lock_copy(db.dsn, setup, table, f)
        r["lk after"] = (f"{db.value('SELECT count(*) FROM t_lkc')} rows, "
                         f"{db.value('SELECT count(*) FROM t_lkp')} partitioned rows, {db.value(LEAK)} prepared")
        # the order of the refusals (#2183 with #2080): the lock refusal before the
        # unique-index one, and a caller without INSERT gets 42501 before both
        db.run("CREATE TABLE t_lko (id int PRIMARY KEY, txt text) USING pgcolumnar; "
               "GRANT SELECT, UPDATE ON t_lko TO pcopy_noins")
        r["lk order unique"] = _self_lock_copy(db.dsn, "LOCK TABLE t_lko IN SHARE MODE", "t_lko", f)
        r["lk order acl"] = _self_lock_copy(db.dsn, "SET ROLE pcopy_noins; LOCK TABLE t_lko IN SHARE MODE", "t_lko", f)
        # the trigger refusal (#2187) after the lock refusal and after the unique-index one
        db.run("CREATE TABLE t_lkt (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_lkt_k AFTER INSERT ON t_lkt FOR EACH ROW EXECUTE FUNCTION t_tg_row(); "
               "CREATE TABLE t_tgpk (id int PRIMARY KEY, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgpk_k AFTER INSERT ON t_tgpk FOR EACH ROW EXECUTE FUNCTION t_tg_row()")
        r["lk order trigger"] = _self_lock_copy(db.dsn, "LOCK TABLE t_lkt IN SHARE MODE", "t_lkt", f)
        r["order trigger unique"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_tgpk'::regclass, '{f}', 2)", timeout="10s")
        # the rest of the conflict table, and the partition tree in depth (#2212 review)
        db.run("CREATE TABLE t_lk2 (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_lk2_a PARTITION OF t_lk2 FOR VALUES FROM (MINVALUE) TO (2501) PARTITION BY RANGE (id); "
               "CREATE TABLE t_lk2_a1 PARTITION OF t_lk2_a FOR VALUES FROM (MINVALUE) TO (1251) USING pgcolumnar; "
               "CREATE TABLE t_lk2_a2 PARTITION OF t_lk2_a FOR VALUES FROM (1251) TO (2501) USING pgcolumnar; "
               "CREATE TABLE t_lk2_b PARTITION OF t_lk2 FOR VALUES FROM (2501) TO (MAXVALUE) USING pgcolumnar")
        for key, setup, table in (
                ("lk sue", "LOCK TABLE t_lkc IN SHARE UPDATE EXCLUSIVE MODE", "t_lkc"),
                ("lk excl", "LOCK TABLE t_lkc IN EXCLUSIVE MODE", "t_lkc"),
                ("lk sre", "LOCK TABLE t_lkc IN SHARE ROW EXCLUSIVE MODE", "t_lkc"),
                ("lk only parent", "LOCK TABLE ONLY t_lkp IN SHARE MODE", "t_lkp"),
                ("lk only mid", "LOCK TABLE ONLY t_lk2_a IN ACCESS EXCLUSIVE MODE", "t_lk2"),
                ("lk deep leaf", "LOCK TABLE t_lk2_a1 IN SHARE MODE", "t_lk2")):
            r[key] = _self_lock_copy(db.dsn, setup, table, f)

        # ---- #2211: the caller's own write to the target is refused, not waited on --
        db.run("CREATE TABLE t_ownw (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_ownw1 (id int, txt text) USING pgcolumnar; "
               "INSERT INTO t_ownw1 VALUES (-1, 'committed'); "
               "CREATE TABLE t_ownw_other (id int, txt text) USING pgcolumnar")
        _mkpart(db, "t_ownp", 4)
        r["ownw premise"] = db.value(
            "SELECT count(*) FILTER (WHERE relation_oid = 't_ownw'::regclass) || '/' || "
            "count(*) FILTER (WHERE relation_oid = 't_ownw1'::regclass) FROM pgcolumnar.storage")
        for key, setup, table, workers in (
                ("ownw single", "INSERT INTO t_ownw VALUES (0, 'pre')", "t_ownw", 2),
                ("ownw one worker", "INSERT INTO t_ownw VALUES (0, 'pre')", "t_ownw", 1),
                ("ownw committed row", "INSERT INTO t_ownw1 VALUES (0, 'pre')", "t_ownw1", 2),
                ("ownw partition", "INSERT INTO t_ownp VALUES (0, 'pre')", "t_ownp", 2)):
            r[key] = _self_lock_copy(db.dsn, setup, table, f, workers)
        r["ownw after"] = db.value(
            "SELECT (SELECT count(*) FROM t_ownw) || ' rows, ' || (SELECT count(*) FROM t_ownw1) || ' rows, ' || "
            "(SELECT count(*) FROM t_ownp) || ' partitioned rows, ' || "
            "(SELECT count(*) FROM pgcolumnar.storage WHERE relation_oid = 't_ownw'::regclass) || ' storage rows, ' || "
            "(SELECT count(*) FROM pg_prepared_xacts) || ' prepared'")
        for key, setup, table in (
                ("ownw other", "INSERT INTO t_ownw_other VALUES (0, 'pre')", "t_ownw"),
                ("ownw none", "SELECT 1", "t_ownw1"),
                ("ownw none partitioned", "SELECT 1", "t_ownp")):
            r[key] = _self_lock_copy(db.dsn, setup, table, f)
        # which partition, and in what order (#2214 review)
        db.run("CREATE TABLE t_ownu (id int PRIMARY KEY, txt text) USING pgcolumnar")
        r["ownw last partition"] = _own_write_copy(db.dsn, "INSERT INTO t_ownp VALUES (4000, 'x')", "t_ownp", f)
        for key, setup, table in (
                ("ownw later partition", "INSERT INTO t_ownp_p2 VALUES (3000, 'x')", "t_ownp"),
                ("ownw deep leaf", "INSERT INTO t_lk2 VALUES (2000, 'x')", "t_lk2"),
                ("ownw order unique", "INSERT INTO t_ownu VALUES (0, 'pre')", "t_ownu"),
                ("ownw order lock",
                 "LOCK TABLE t_ownw IN ACCESS EXCLUSIVE MODE; INSERT INTO t_ownw VALUES (0, 'pre')", "t_ownw")):
            r[key] = _self_lock_copy(db.dsn, setup, table, f)
        # ---- #2161: 2 or more workers into a projection that holds no rows yet -----
        for key, table, workers, preload, projection in (
                ("ep w1", "t_ep1", 1, 0, True), ("ep w2", "t_ep2", 2, 0, True),
                ("ep w4", "t_ep4", 4, 0, True), ("ep w2 rows", "t_ep2p", 2, 1000, True),
                ("ep w2 none", "t_ep2n", 2, 0, False)):
            r[key] = _empty_projection_load(db, table, f, workers, preload, projection)
        r["ep storage"] = (f"{_projection_storage(db, 't_ep2', 't_ep1')} ; "
                           f"{_projection_storage(db, 't_ep4', 't_ep1')}")
        r["ep three"] = _three_projection_load(db, f)
        r["ep truncate premise"], r["ep truncate"] = _truncated_projections_load(db, f)
        r["ep gone premise"], r["ep gone"] = _storage_row_gone_during_load(db, f)
        r["ep trigger"] = _trigger_side_load(db, f)
        r["ep after"] = f"leak {db.value(LEAK)} | survived {_survived(db, pgc_cluster, before)}"
        # the trigger refusal (#2187) after the own-write refusal too
        db.run("CREATE TABLE t_owntg (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_owntg_k AFTER INSERT ON t_owntg FOR EACH ROW EXECUTE FUNCTION t_tg_row()")
        r["ownw order trigger"] = _self_lock_copy(db.dsn, "INSERT INTO t_owntg VALUES (-7, 'pre')", "t_owntg", f)
        # ---- #2187, the review of #2219 ----
        db.run("CREATE TABLE t_ddl (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_shw (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_tgl2 (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_tgalw (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgalw_k AFTER INSERT ON t_tgalw FOR EACH ROW EXECUTE FUNCTION t_tg_row(); "
               "ALTER TABLE t_tgalw ENABLE ALWAYS TRIGGER t_tgalw_k; "
               "CREATE TABLE t_tgrep (id int, txt text) USING pgcolumnar; "
               "CREATE TRIGGER t_tgrep_k AFTER INSERT ON t_tgrep FOR EACH ROW EXECUTE FUNCTION t_tg_row(); "
               "ALTER TABLE t_tgrep ENABLE REPLICA TRIGGER t_tgrep_k; "
               "CREATE TABLE t_lost3 (id int, txt text) USING pgcolumnar")
        r["dedup lock"] = db.dedup_lock_probe(f, "t_ddl")
        r["share wait"] = db.share_wait_probe(f, "t_shw")
        r["late trigger detail"] = db.unique_index_after_check(f, "t_tgl2", 2, ddl=[
            "CREATE TRIGGER t_tgl2_k AFTER INSERT ON t_tgl2 FOR EACH ROW EXECUTE FUNCTION t_tg_row()"],
            reader=db.remote_detail)
        r["trigger always"] = db.remote_refusal(
            f"SELECT pgcolumnar.parallel_copy('t_tgalw'::regclass, '{f}', 2)", timeout="10s")
        tgk_before = db.value("SELECT count(*) FROM t_tgk")
        rep2 = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_tgrep'::regclass, '{f}', 2)", timeout="30s")
        tgk_after = db.value("SELECT count(*) FROM t_tgk")
        added = tgk_after - tgk_before if isinstance(tgk_before, int) and isinstance(tgk_after, int) else "?"
        r["trigger replica"] = f"{rep2} | {db.value('SELECT count(*) FROM t_tgrep')} | trigger rows added {added}"
        r["hold guc"] = db.ddl_outcome("SET pgcolumnar.parallel_copy_open_hold_ms = 1",
                                       options="-c role=pcopy_noins")
        r["lost one of three"] = db.lost_one_of_three(f, "t_lost3")
        db.run("CREATE TABLE t_rec (id int, txt text) USING pgcolumnar")
        r["dedup retry"] = db.dedup_retry_probe(f, "t_rec")
        db.run("CREATE TABLE t_rb (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_ra (id int, txt text) USING pgcolumnar")
        r["record caller lock"] = db.caller_lock_record_probe(f, "t_rb")
        r["record other lock"] = db.other_lock_record_probe(f, "t_ra")

        # ---- #2229: the caller takes the workers' lock, and waits in the lock manager ----
        r["2229 cycle share"] = db.dk_cycle(f, "LOCK TABLE t_dk IN SHARE MODE", False)
        r["2229 cycle index"] = db.dk_cycle(f, "CREATE INDEX t_dk_id ON t_dk (id)", True)
        db.run("DROP TABLE IF EXISTS t_dl, t_dlp; CREATE TABLE t_dl (id int, txt text) USING pgcolumnar; "
               "CREATE TABLE t_dlp (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_dlp_1 PARTITION OF t_dlp FOR VALUES FROM (MINVALUE) TO (2501) USING pgcolumnar; "
               "CREATE TABLE t_dlp_2 PARTITION OF t_dlp FOR VALUES FROM (2501) TO (MAXVALUE) USING pgcolumnar")
        r["2229 lock_timeout"] = db.dk_lock_timeout(f, "t_dl", "t_dl")
        r["2229 lock_timeout partition"] = db.dk_lock_timeout(f, "t_dlp", "t_dlp_2")
        r["2229 early"] = db.dk_early(f, "t_dl", "t_dl")
        r["2229 early partition"] = db.dk_early(f, "t_dlp", "t_dlp_2")
        r["2229 refusal lock"] = db.dk_refusal(f, "LOCK TABLE t_dl IN SHARE MODE", "t_dl", "t_dl")
        r["2229 refusal write"] = db.dk_refusal(f, "INSERT INTO t_dlp VALUES (1, 'pre')", "t_dlp", "t_dlp_2")
        r["2229 queue"] = db.dk_queue(f)
        db.run("DROP TABLE IF EXISTS t_dpi; CREATE TABLE t_dpi (id int, txt text) PARTITION BY RANGE (id); "
               "CREATE TABLE t_dpi_1 PARTITION OF t_dpi FOR VALUES FROM (MINVALUE) TO (2501) USING pgcolumnar; "
               "CREATE TABLE t_dpi_2 PARTITION OF t_dpi FOR VALUES FROM (2501) TO (MAXVALUE) USING pgcolumnar")
        r["2229 partition index"] = db.dk_part_index(f)
        db.run("DROP TABLE IF EXISTS t_dlt; CREATE TABLE t_dlt (id int, txt text) USING pgcolumnar")
        lw_before = _lock_waits_logged(pgc_cluster)
        dlt = db.remote_refusal(f"SELECT pgcolumnar.parallel_copy('t_dlt'::regclass, '{f}', 2)", timeout="30s",
                                options="-c lock_timeout=1ms -c deadlock_timeout=1ms -c log_lock_waits=on")
        lw_after = _lock_waits_logged(pgc_cluster)
        logged = lw_after - lw_before if isinstance(lw_before, int) and isinstance(lw_after, int) else "?"
        r["2229 run lock waits"] = f"{dlt} | {db.value('SELECT count(*) FROM t_dlt')} rows | {logged} lock waits logged"
        db.run("DROP TABLE IF EXISTS t_dfk, t_dfk_ref, t_dtg, t_dtg_log, t_dsq, t_dcw, t_dcw_log CASCADE; "
               "DROP SEQUENCE IF EXISTS t_dsq_seq; "
               "CREATE TABLE t_dfk_ref (id int PRIMARY KEY); INSERT INTO t_dfk_ref SELECT generate_series(0, 5000); "
               "CREATE TABLE t_dfk (id int REFERENCES t_dfk_ref, txt text) USING pgcolumnar; "
               "CREATE TABLE t_dtg_log (id int); CREATE TABLE t_dtg (id int, txt text) USING pgcolumnar; "
               "CREATE FUNCTION t_dtg_row() RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN INSERT INTO t_dtg_log VALUES (NEW.id); RETURN NEW; END $$; "
               "CREATE TRIGGER t_dtg_k AFTER INSERT ON t_dtg FOR EACH ROW EXECUTE FUNCTION t_dtg_row(); "
               "CREATE SEQUENCE t_dsq_seq; CREATE TABLE t_dsq (id int, txt text) USING pgcolumnar; "
               "CREATE FUNCTION t_dsq_row() RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN NEW.txt := NEW.txt || ':' || nextval('t_dsq_seq'); RETURN NEW; END $$; "
               "CREATE TRIGGER t_dsq_k BEFORE INSERT ON t_dsq FOR EACH ROW EXECUTE FUNCTION t_dsq_row(); "
               "CREATE TABLE t_dcw_log (id int) USING pgcolumnar; CREATE TABLE t_dcw (id int, txt text) USING pgcolumnar; "
               "CREATE FUNCTION t_dcw_row() RETURNS trigger LANGUAGE plpgsql "
               "AS $$ BEGIN INSERT INTO t_dcw_log VALUES (NEW.id); RETURN NEW; END $$; "
               "CREATE TRIGGER t_dcw_k AFTER INSERT ON t_dcw FOR EACH ROW EXECUTE FUNCTION t_dcw_row()")
        r["2216 fk"] = db.dk_own(f, "LOCK TABLE t_dfk_ref IN EXCLUSIVE MODE", "t_dfk", 2)
        r["2216 trigger"] = db.dk_own(f, "LOCK TABLE t_dtg_log IN ACCESS EXCLUSIVE MODE", "t_dtg", 1)
        r["2216 sequence"] = db.dk_own(f, "ALTER SEQUENCE t_dsq_seq RESTART", "t_dsq", 1)
        r["2216 fresh columnar"] = db.dk_own(f, "INSERT INTO t_dcw_log VALUES (0)", "t_dcw", 1)
        r["2216 loader 1 row"] = db.dk_own(f, "SELECT 1 FROM t_dfk_ref WHERE id = 4000 FOR UPDATE", "t_dfk", 2)
        r["2216 names fk2"], r["2216 msg fk2"], r["2216 retry fk2"] = db.dk_retry(
            f, "LOCK TABLE t_dfk_ref IN EXCLUSIVE MODE", "t_dfk", 2, "t_dfk_ref", "1s")
        db.run("TRUNCATE t_dfk")
        r["2216 names fk1"], r["2216 msg fk1"], r["2216 retry fk1"] = db.dk_retry(
            f, "LOCK TABLE t_dfk_ref IN EXCLUSIVE MODE", "t_dfk", 1, "t_dfk_ref", "3s")
        r["2216 names tg"], r["2216 msg tg"], r["2216 retry tg"] = db.dk_retry(
            f, "LOCK TABLE t_dtg_log IN ACCESS EXCLUSIVE MODE", "t_dtg", 1, "t_dtg_log", "3s")
        r["2216 names sq"], r["2216 msg sq"], r["2216 retry sq"] = db.dk_retry(f, "ALTER SEQUENCE t_dsq_seq RESTART", "t_dsq", 1, "t_dsq_seq", "3s")
        r["2216 names cw"], r["2216 msg cw"], r["2216 retry cw"] = db.dk_retry(f, "INSERT INTO t_dcw_log VALUES (0)", "t_dcw", 1, "t_dcw_log", "3s")
        r["2229 fresh runs"] = db.dk_fresh_runs(f)
        r["2229 fresh coordinator"] = db.dk_fresh(f, "5s")
        db.run("DROP TABLE IF EXISTS t_dsto; CREATE TABLE t_dsto (id int, txt text) USING pgcolumnar")
        r["2229 storage lock"] = db.dk_own(f, "LOCK pgcolumnar.storage IN ACCESS EXCLUSIVE MODE", "t_dsto", 2)

        # ---- #2189: every range keeps the file's newline style ---------------------
        # The shell gives the layout: each file puts its event on a range start of the
        # single-table split and of the partitioned one, at the range the check names.
        nl = {}
        for name, kind, n, s_ in (("mark2", "mark", 3998, 2001), ("mark3", "mark", 3748, 2501),
                                  ("mark4", "mark", 3332, 2501), ("lfcr2", "lfcr", 3749, 2001),
                                  ("lfcr3", "lfcr", 3593, 2501), ("lfcr4", "lfcr", 3228, 2501),
                                  ("crlf2", "crlf", 3212, 1501), ("crlf3", "crlf", 3142, 2001),
                                  ("crlf4", "crlf", 3451, 2501), ("crmark2", "crmark", 3998, 2001),
                                  ("crmark3", "crmark", 3748, 2501), ("crmark4", "crmark", 3332, 2501),
                                  ("lf", "lf", 4000, 0), ("crall", "crall", 4000, 0),
                                  ("midmark", "midmark", 4000, 1234), ("esc", "esc", 4000, 0)):
            nl[name] = d / f"nl_{name}.txt"
            nl[name].write_bytes(_nl_bytes(kind, n, s_))
            os.chmod(nl[name], 0o644)
        for case, byte in (("mark", (14000, 17500, 17500)), ("lfcr", (14000, 17500, 17500)),
                           ("crlf", (12000, 16000, 20000))):
            r[f"2189 premise {case}"] = " ; ".join(
                f"{_nl_heap(db, nl[f'{case}{w}'])} @{_nl_at(db, nl[f'{case}{w}'], w, b)}"
                for w, b in zip((2, 3, 4), byte))
        r["2189 premise crmark midmark"] = " ".join(
            [_nl_at(db, nl[f"crmark{w}"], w, b) for w, b in ((2, 16000), (3, 20000), (4, 20000))]
            + [_nl_at(db, nl["midmark"], w, 8631)[:4] for w in (2, 3, 4)])
        for name, target, w, rng in (
                ("mark2", "single", 2, 1), ("mark3", "single", 3, 2), ("mark4", "single", 4, 3),
                ("mark2", "part", 2, 1), ("mark3", "part", 3, 2), ("mark4", "part", 4, 3),
                ("lfcr2", "single", 2, 1), ("lfcr3", "single", 3, 2), ("lfcr4", "single", 4, 3),
                ("lfcr2", "part", 2, 1), ("lfcr3", "part", 3, 2), ("lfcr4", "part", 4, 3),
                ("crlf2", "single", 2, 1), ("crlf3", "single", 3, 2), ("crlf4", "single", 4, 3),
                ("crlf2", "part", 2, 1), ("crlf3", "part", 3, 2), ("crlf4", "part", 4, 3)):
            r[f"2189 {name} {target}"] = _nl_refused(db, nl[name], target, w, rng)
        for name in ("lf", "crall", "midmark", "esc"):
            for target in ("single", "part"):
                r[f"2189 control {name} {target}"] = _nl_loads(db, nl[name], target)
        r["2189 control crmark single"] = " ".join(
            _nl_loads(db, nl[f"crmark{w}"], "single", (w,)) for w in (2, 3, 4))
        r["2189 premise heap rows"] = " ".join(
            str(_nl_heap(db, nl[name])).split("|")[1] for name in
            ("lf", "crall", "esc", "midmark", "crmark2", "crmark3", "crmark4"))

        # ---- #2189, review of #2221: the first-line scan, probe by probe --------------
        pr = {}
        for kind in ("p1", "p2", "p3", "p4", "p5", "p5b"):
            pr[kind] = d / f"nl_{kind}.txt"
            pr[kind].write_bytes(_nl_probe_bytes(kind))
            os.chmod(pr[kind], 0o644)

        def probe_heap(path, cols):
            db.run(f"DROP TABLE IF EXISTS h_nl; CREATE TABLE h_nl ({cols})")
            return str(db.nl_outcome(f"COPY h_nl FROM '{path}'", "h_nl"))
        src = (pathlib.Path(__file__).resolve().parents[2] / "src" / "columnar_parallel_copy.c").read_text()
        raw = {k: _read(pr[k]) for k in ("p1", "p2", "p4")}
        r["2189 probe premise"] = (
            f"{sum(1 for ln in src.splitlines() if ln == '#define COLUMNAR_SPLIT_SCAN_CHUNK 65536')} "
            + " ".join(raw[k][65535:65537].hex() if isinstance(raw[k], bytes) else str(raw[k]) for k in raw)
            + f" ; {probe_heap(pr['p1'], 'id int, txt text')} ; "
            + " ".join([probe_heap(pr[k], "id int, txt text").split("|")[1] for k in ("p2", "p3", "p4")]
                       + [probe_heap(pr["p5b"], "txt text, id int").split("|")[1],
                          probe_heap(pr["p5"], "t text").split("|")[1]]))
        for kind, target, cols in (("p1", "single", "id int, txt text"), ("p1", "part", "id int, txt text"),
                                   ("p2", "single", "id int, txt text"), ("p2", "part", "id int, txt text"),
                                   ("p3", "single", "id int, txt text"), ("p3", "part", "id int, txt text"),
                                   ("p4", "single", "id int, txt text"), ("p4", "part", "id int, txt text"),
                                   ("p5", "single", "t text"),
                                   ("p5b", "single", "txt text, id int"), ("p5b", "part", "txt text, id int")):
            r[f"2189 probe {kind} {target}"] = _nl_same(db, pr[kind], target, cols)
        # ---- #2215: projection DDL in the caller's transaction ----------------------
        for t in ("t_apx2", "t_apx1", "t_apxh", "t_rbx", "t_apc", "t_apk"):
            _apx_table(db, t)
        _apx_table(db, "t_dpx", 1000)
        db.run(_apx_add("t_dpx"))
        db.run("INSERT INTO pgcolumnar.projection_declaration VALUES ('t_rbx'::regclass, 'p', ARRAY['id'], ARRAY['id'])")
        rp_dpx = "SELECT count(*) FROM pgcolumnar.read_projection('t_dpx', 'p')"
        rbx_decl = "SELECT count(*) FROM pgcolumnar.projection_declaration WHERE rel = 't_rbx'::regclass"
        rbx_proj = ("SELECT count(*) FROM pgcolumnar.projection "
                    "WHERE storage_id = pgcolumnar.get_storage_id('t_rbx') AND projection_id > 0")
        r["2215 premise"] = f"{db.value(rp_dpx)} {db.value(rbx_decl)}/{db.value(rbx_proj)}"
        r["2215 hint"] = _apx_hint(db.dsn, _apx_add("t_apxh"), "t_apxh", f)
        r["2215 add"] = _self_lock_copy(db.dsn, _apx_add("t_apx2"), "t_apx2", f)
        r["2215 add one"] = _self_lock_copy(db.dsn, _apx_add("t_apx1"), "t_apx1", f, 1)
        r["2215 drop"] = _self_lock_copy(db.dsn, "SELECT pgcolumnar.drop_projection('t_dpx', 'p')", "t_dpx", f)
        r["2215 rebuild"] = _self_lock_copy(db.dsn, "SELECT pgcolumnar.rebuild_projections('t_rbx')", "t_rbx", f)
        r["2215 after"] = (
            f"{db.value('SELECT (SELECT count(*) FROM t_apx2) + (SELECT count(*) FROM t_apx1) + (SELECT count(*) FROM t_apxh) + (SELECT count(*) FROM t_rbx)')} rows, "
            f"t_dpx {db.value('SELECT count(*) FROM t_dpx')}/{db.value(rp_dpx)}, "
            f"{db.value(LEAK)} prepared")
        r["2215 sequence"] = f"{_apx_sequence(db.dsn, 't_apc', f)}|{_apx_answers(db, 't_apc')}"
        db.run(_apx_add("t_apk"))
        r["2215 control"] = f"{_self_lock_copy(db.dsn, 'SELECT 1', 't_apk', f, 1)}|{_apx_answers(db, 't_apk')}"

        # ---- #2188: the caller's client_encoding, and characters that hold 0x5C ------
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            for name, enc in ((ENC_DB, "UTF8"), (ENC_ASCII, "SQL_ASCII")):
                a.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
                a.execute(f"CREATE DATABASE {name} ENCODING '{enc}' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0")
        edb = _Db(pgc_cluster.dsn(dbname=ENC_DB))
        adb = _Db(pgc_cluster.dsn(dbname=ENC_ASCII))
        edb.run("CREATE EXTENSION pgcolumnar")
        adb.run("CREATE EXTENSION pgcolumnar")
        ef, erows = {}, {}
        for kind, n in (("sjis", 2000), ("big5", 2000), ("sjisbs", 2000), ("sjiseol", 2000), ("chunknl", 9363),
                        ("chunkcr", 4000), ("gb18030", 2000), ("gbk", 2000), ("sjistk", 2000), ("utf8txt", 2000), ("latin1", 2000), ("utf8", 2000), ("ascii", 2000)):
            erows[kind] = _enc_rows(kind, n)
            ef[kind] = d / f"enc_{kind}.txt"
            ef[kind].write_bytes(b"".join(erows[kind]))
            os.chmod(ef[kind], 0o644)

        def rows_of(dbx, ce, kind):
            return str(_enc_heap(dbx, ce, ef[kind])).split("|")[1]

        def dbenc(dbx):
            return _enc_str(dbx.value("SELECT pg_encoding_to_char(encoding) FROM pg_database "
                                     "WHERE datname = current_database()"))
        r["2188 premise sjis big5"] = " ".join([
            dbenc(edb), dbenc(adb), rows_of(edb, "SJIS", "sjisbs"), rows_of(edb, "SJIS", "sjis"),
            _enc_rowhex(edb, 1), _enc_rowhex(edb, 2), rows_of(edb, "BIG5", "big5"), _enc_rowhex(edb, 1),
            str(_enc_heap(edb, "SJIS", ef["sjistk"], "txt text, id int")).split("|")[1], _enc_rowhex(edb, 1)])
        raw = {k: _read(ef[k]) for k in ("chunknl", "chunkcr")}
        r["2188 premise eol chunk"] = " ".join([
            rows_of(edb, "SJIS", "sjiseol"), _enc_rowhex(edb, 1),
            rows_of(edb, "SJIS", "chunknl"),
            raw["chunknl"][65535:65539].hex() if isinstance(raw["chunknl"], bytes) else str(raw["chunknl"]),
            rows_of(edb, "SJIS", "chunkcr"),
            raw["chunkcr"][65535:65540].hex() if isinstance(raw["chunkcr"], bytes) else str(raw["chunkcr"])])
        for key, ce, kind, target, workers in (
                ("sjis single", "SJIS", "sjis", "single", (2, 3, 4)), ("sjis part", "SJIS", "sjis", "part", (2, 3, 4)),
                ("big5 single", "BIG5", "big5", "single", (2, 3, 4)), ("big5 part", "BIG5", "big5", "part", (2, 3, 4)),
                ("sjisbs single", "SJIS", "sjisbs", "single", (2, 3, 4)),
                ("sjiseol single", "SJIS", "sjiseol", "single", (2, 3, 4)),
                ("sjiseol part", "SJIS", "sjiseol", "part", (2, 3, 4)),
                ("chunknl single", "SJIS", "chunknl", "single", (2,)),
                ("chunkcr single", "SJIS", "chunkcr", "single", (2, 3, 4))):
            r[f"2188 {key}"] = _enc_same(edb, ce, ef[kind], target, workers)
        r["2188 premise gb18030 gbk"] = " ".join([
            rows_of(edb, "GB18030", "gb18030"), _enc_rowhex(edb, 1), _enc_rowhex(edb, 2),
            rows_of(edb, "GBK", "gbk"), _enc_rowhex(edb, 1)])
        for kind, ce in (("gb18030", "GB18030"), ("gbk", "GBK")):
            for target in ("single", "part"):
                r[f"2188 {kind} {target}"] = _enc_same(edb, ce, ef[kind], target)
        r["2188 sjistk part"] = _enc_same(edb, "SJIS", ef["sjistk"], "part", cols="txt text, id int")
        r["2188 cuts"] = " ; ".join([_enc_cuts(edb, "SJIS", ef["sjis"], erows["sjis"]),
                                     _enc_cuts(edb, "SJIS", ef["sjisbs"], erows["sjisbs"]),
                                     _enc_cuts(edb, "BIG5", ef["big5"], erows["big5"])])
        edb.run(f"ALTER DATABASE {ENC_DB} SET client_encoding = 'SJIS'")
        r["2188 premise default sjis"] = " ".join([
            str(edb.value("SHOW client_encoding")), rows_of(edb, "UTF8", "utf8txt"), _enc_rowhex(edb, 1)])
        for target in ("single", "part"):
            r[f"2188 default sjis {target}"] = _enc_same(edb, "UTF8", ef["utf8txt"], target)
        edb.run(f"ALTER DATABASE {ENC_DB} RESET client_encoding")
        r["2188 premise controls"] = " ".join([
            rows_of(edb, "LATIN1", "latin1"), _enc_rowhex(edb, 1), rows_of(edb, "UTF8", "utf8"), _enc_rowhex(edb, 1),
            rows_of(adb, "SJIS", "ascii"), _enc_rowhex(adb, 1)])
        for target in ("single", "part"):
            r[f"2188 control latin1 {target}"] = _enc_same(edb, "LATIN1", ef["latin1"], target)
            r[f"2188 control utf8 {target}"] = _enc_same(edb, "UTF8", ef["utf8"], target)
            r[f"2188 control ascii {target}"] = _enc_same(adb, "SJIS", ef["ascii"], target)

        # ---- #2222: a row core COPY refuses before it reads a value -------------
        # Core COPY checks the raw bytes' encoding, the end-of-data marker \. and the
        # field count before it reads any value. A row that breaks one of them must
        # get core's SQLSTATE and message, so the splitter leaves it in the current
        # range for that range's loader. Each file is 2000 rows, kt or tk, with row
        # 1200 replaced, compared with heap COPY in the UTF8 database with 1, 2 and 4
        # workers. Then controls: files COPY loads whole, sorted but for one row, key
        # 0, in place of row 1200; the splitter must read that row's key and refuse the
        # order (22000), 1 worker. The shell lists what each file holds.
        srv = db.value("SHOW server_version_num")
        pg18 = str(srv).isdigit() and int(srv) >= 180000

        def mal_file(name, shape, row):
            fmt = {"kt": b"%d\tx%d\n", "ktcrlf": b"%d\tx%d\r\n", "tk": b"a%d\t%d\n",
                   "tkcrlf": b"a%d\t%d\r\n"}[shape]
            path = d / f"mal_{name}.txt"
            path.write_bytes(b"".join(row if i == 1200 else fmt % (i, i) for i in range(1, 2001)))
            os.chmod(path, 0o644)
            return path

        mal = {
            "bseol": ("tk", b"a\t1200\\\n"),
            "extragk": ("kt", b"1200x\tx\textra\n"),
            "eodkey": ("kt", b"1200\\.\tx\n"),
            "mbraw": ("kt", b"12\xc300\tx\n"),
            "mbsplit": ("kt", b"1200\\xc3\xa9\tx\n"),
            "nulpre": ("tk", b"a\x00b\t1200\n"),
            "nulkey": ("kt", b"12\x0000\tx\n"),
            "toofew": ("tk", b"a\n"),
            "eodgk": ("kt", b"12x\tfoo\\.\n"),
        }
        mf = {k: mal_file(k, shape, row) for k, (shape, row) in mal.items()}
        mcols = {"kt": "id int, txt text", "tk": "txt text, id int"}
        r["2222 premise"] = " ".join(
            [str(_enc_heap(edb, "UTF8", mf[k], mcols[mal[k][0]])).split("|")[0] for k in mal]
            + [_enc_str(edb.value("SELECT pg_encoding_to_char(encoding) FROM pg_database "
                                  "WHERE datname = current_database()")),
               _read(mf["nulkey"]).split(b"\n")[1199][:5].hex()])
        r["2222 eodgk want"] = "22P04" if pg18 else "22P02"
        for k in mal:
            r[f"2222 {k}"] = _enc_same(edb, "UTF8", mf[k], "part", (1, 2, 4), mcols[mal[k][0]])

        ctl = {
            "cesctab": b"0\ta\\\tb\n",
            "cbsdot": b"0\ta\\\\.b\n",
            "ccont": b"0\ta\\\nb\n",
            "clatin1": b"0\tcaf\xe9\n",
            "cplain": b"0\tx\n",
            "ceodlf": b"0\tx\\.\n",
        }
        cf = {k: mal_file(k, "kt", row) for k, row in ctl.items()}
        cf["ceodcrlf"] = mal_file("ceodcrlf", "ktcrlf", b"0\tx\\.\r\n")
        prem = []
        for k, ce in (("cesctab", "UTF8"), ("cbsdot", "UTF8"), ("ccont", "UTF8"), ("clatin1", "LATIN1"),
                      ("cplain", "UTF8")):
            prem.append("|".join(str(_enc_heap(edb, ce, cf[k])).split("|")[:2]))
            prem.append(_enc_rowhex(edb, 0))
        prem.append(str(_enc_heap(edb, "UTF8", cf["ceodlf"])).split("|")[0])
        prem.append(str(_enc_heap(edb, "UTF8", cf["ceodcrlf"])).split("|")[0])
        r["2222 premise controls"] = " ".join(prem)
        r["2222 premise controls want"] = ("loaded|2000 rows 610962 loaded|2000 rows 615c2e62 loaded|2000 rows 610a62"
                                           " loaded|2000 rows 636166c3a9 loaded|2000 rows 78 "
                                           + ("22P04 22P04" if pg18 else "loaded loaded"))

        def mal_order(ce, path, cols="id int, txt text", sql=None):
            _enc_target(edb, "part", cols)
            if sql:
                edb.run(sql)
            return _enc_outcome(edb, ce, f"SELECT pgcolumnar.parallel_copy('t_enc'::regclass, '{path}', 1)", "t_enc")

        r["2222 cesctab"] = mal_order("UTF8", cf["cesctab"])
        r["2222 cbsdot"] = mal_order("UTF8", cf["cbsdot"])
        r["2222 ccont"] = mal_order("UTF8", cf["ccont"])
        r["2222 clatin1"] = mal_order("LATIN1", cf["clatin1"])
        r["2222 cgen"] = mal_order("UTF8", cf["cplain"], "id int, txt text, g int GENERATED ALWAYS AS (id * 2) STORED")
        r["2222 cdrop"] = mal_order("UTF8", cf["cplain"], "id int, gone int, txt text",
                                    "ALTER TABLE t_enc DROP COLUMN gone")
        r["2222 ceodlf"] = mal_order("UTF8", cf["ceodlf"])
        r["2222 ceodcrlf"] = mal_order("UTF8", cf["ceodcrlf"])
        # A row COPY refuses, then a row out of order (review of #2259, N4 there): the
        # splitter must still refuse the order. 4 partitions at 500, 1000 and 1500, 1, 2
        # and 4 workers; _enc_outcome's 60 s statement_timeout bounds a hang.
        bu = d / "mal_badunsorted.txt"
        bu.write_bytes(b"".join(b"1200\n" if i == 1200 else b"0\tx\n" if i == 1600 else b"%d\tx%d\n" % (i, i)
                                for i in range(1, 2001)))
        os.chmod(bu, 0o644)
        r["2222 badunsorted premise"] = " ".join([
            "|".join(str(_enc_heap(edb, "UTF8", bu)).split("|")[:2]),
            bu.read_bytes().split(b"\n")[1599][:3].hex()])
        res = []
        for w in (1, 2, 4):
            edb.run("DROP TABLE IF EXISTS t_bu CASCADE; CREATE TABLE t_bu (id int, txt text) PARTITION BY RANGE (id); "
                    "CREATE TABLE t_bu_a PARTITION OF t_bu FOR VALUES FROM (MINVALUE) TO (500) USING pgcolumnar; "
                    "CREATE TABLE t_bu_b PARTITION OF t_bu FOR VALUES FROM (500) TO (1000) USING pgcolumnar; "
                    "CREATE TABLE t_bu_c PARTITION OF t_bu FOR VALUES FROM (1000) TO (1500) USING pgcolumnar; "
                    "CREATE TABLE t_bu_d PARTITION OF t_bu FOR VALUES FROM (1500) TO (MAXVALUE) USING pgcolumnar")
            res.append(f"{w}:" + str(_enc_outcome(
                edb, "UTF8", f"SELECT pgcolumnar.parallel_copy('t_bu'::regclass, '{bu}', {w})", "t_bu")))
        r["2222 badunsorted"] = " ".join(res)
        r["2222 ceodlf want"] = ("22P04|end-of-copy marker is not alone on its line|0 rows|0 prepared" if pg18
                                 else MAL_SORTED)

        # ---- #2260: a key followed by \. and a line end, on PG 15 to 17 ---------
        # PG 15 to 17 end a line at an unescaped \. that a CR or LF follows and keep
        # what came before it, so a TAB 1200\. LF loads with key 1200; the splitter
        # read the key as "1200." and refused the load with 22P02. With the wrong line
        # end for the file core refuses the \. (22P04). Files are tk, 2000 rows, row
        # 1200 replaced, compared with heap COPY with 1, 2 and 4 workers; the shell
        # lists them. PG 18 refuses \. anywhere but alone on its line, so the tests
        # decline there and nothing is loaded.
        if isinstance(r["major"], int) and r["major"] < 18:
            e2260 = {
                "eodlfk": ("tk", b"a\t1200\\.\n"),
                "eodcrlfk": ("tkcrlf", b"a\t1200\\.\r\n"),
                "eodcrk": ("tk", b"a\t1200\\.\r\n"),
                "eodlfcrlf": ("tkcrlf", b"a\t1200\\.\n"),
                "eodnullk": ("tk", b"a\t\\N\\.\n"),
            }
            ef2260 = {k: mal_file(k, shape, row) for k, (shape, row) in e2260.items()}
            tk = mcols["tk"]
            prem = []
            for k in ("eodlfk", "eodcrlfk"):
                prem.append("|".join(str(_enc_heap(edb, "UTF8", ef2260[k], tk)).split("|")[:2]))
                prem.append(str(edb.value("SELECT id FROM h_enc WHERE txt = 'a'")))
            for k in ("eodcrk", "eodlfcrlf"):
                prem.append("|".join(str(_enc_heap(edb, "UTF8", ef2260[k], tk)).split("|")[:2]))
            prem.append("|".join(str(_enc_heap(edb, "UTF8", ef2260["eodnullk"], tk)).split("|")[:2]))
            prem.append(str(edb.value("SELECT count(*) FROM h_enc WHERE txt = 'a' AND id IS NULL")))
            for k in e2260:
                data = _read(ef2260[k])
                prem.append(data.split(b"\n")[1199].hex() + "0a" if isinstance(data, bytes) else str(data))
            r["2260 premise"] = " ".join(prem)
            for k in ("eodlfk", "eodcrlfk", "eodcrk", "eodlfcrlf"):
                r[f"2260 {k}"] = _enc_same(edb, "UTF8", ef2260[k], "part", (1, 2, 4), tk)
            res = []
            for w in (1, 2, 4):
                _enc_target(edb, "part", tk)
                res.append(f"{w}:" + str(_enc_outcome(
                    edb, "UTF8", f"SELECT pgcolumnar.parallel_copy('t_enc'::regclass, '{ef2260['eodnullk']}', {w})",
                    "t_enc")))
            r["2260 eodnullk"] = " ".join(res)
            # A control: a TAB 0\. LF in place of row 1200. The splitter must read the
            # key and refuse the order (22000), 1 worker; leaving every such row for
            # the loader would pass the tests above.
            r["2260 ceodk"] = mal_order("UTF8", mal_file("ceodk", "tk", b"a\t0\\.\n"), tk)
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            a.execute(f"DROP DATABASE IF EXISTS {DB_UTF8} WITH (FORCE)")
            a.execute(f"DROP DATABASE IF EXISTS {ENC_DB} WITH (FORCE)")
            a.execute(f"DROP DATABASE IF EXISTS {ENC_ASCII} WITH (FORCE)")


# ---- the splitter ---------------------------------------------------------------

def test_parallel_copy_single_copy_heap_and_columnar_agree(pcopy, expect):
    expect.hash(pcopy["single col"], pcopy["single heap"], "single-COPY heap and columnar agree")


@pytest.mark.parametrize("key,name", STRUCTURE, ids=[k for k, _ in STRUCTURE])
def test_parallel_copy_split_offsets_are_newline_aligned(pcopy, expect, key, name):
    expect.num(pcopy["structure " + key], 1, name)


@pytest.mark.parametrize("key,name", RECONSTRUCT, ids=[k for k, _ in RECONSTRUCT])
def test_parallel_copy_range_loads_give_back_the_generated_rows(pcopy, expect, key, name):
    expect.hash(pcopy["reconstruct " + key], pcopy["reconstruct want " + key], name)


@pytest.mark.parametrize("key,name", SPLIT_REAL, ids=[k for k, _ in SPLIT_REAL])
def test_parallel_copy_every_range_of_a_large_file_is_non_empty(pcopy, expect, key, name):
    expect.num(pcopy["split real " + key], 1, name)


def test_parallel_copy_zero_workers_is_rejected(pcopy, expect):
    expect.text(pcopy["workers 0"], "refused: at least 1", "workers < 1 is rejected")


def test_parallel_copy_split_of_a_directory_is_rejected(pcopy, expect):
    expect.text(pcopy["directory"], "refused: not a regular file",
                "file_split_offsets: a directory is rejected (not an 8-exabyte file)")


# ---- the coordinator --------------------------------------------------------------

@pytest.mark.parametrize("key,name", LOAD_ROWS, ids=[k for k, _ in LOAD_ROWS])
def test_parallel_copy_returns_every_row_loaded(pcopy, expect, key, name):
    expect.num(pcopy["rows " + key], 5000, name)


@pytest.mark.parametrize("key,name", LOAD_ORACLE, ids=[k for k, _ in LOAD_ORACLE])
def test_parallel_copy_load_equals_the_single_copy(pcopy, expect, key, name):
    expect.hash(pcopy["oracle " + key], pcopy["oracle want " + key], name)


@pytest.mark.parametrize("key,name", LOAD_LEAK, ids=[k for k, _ in LOAD_LEAK])
def test_parallel_copy_load_leaves_no_prepared_transaction(pcopy, expect, key, name):
    expect.num(pcopy["leak " + key], 0, name)


def test_parallel_copy_signed_keys_return_every_row(pcopy, expect):
    expect.num(pcopy["signed rows"], 500, "signed keys straddling 0: rows returned = 500")


def test_parallel_copy_signed_keys_equal_the_oracle(pcopy, expect):
    expect.hash(pcopy["signed"], pcopy["signed want"],
                "signed keys straddling 0: result == oracle (no misbucketing/deadlock)")


def test_parallel_copy_signed_keys_leave_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["signed leak"], 0, "signed keys straddling 0: no prepared-transaction leak")


def test_parallel_copy_text_partition_key_is_rejected(pcopy, expect):
    expect.text(pcopy["text key"], "refused: numeric or date/time", "text partition key is rejected (not a crash)")


def test_parallel_copy_text_partition_key_leaves_the_server_up(pcopy, expect):
    expect.text(pcopy["text key up"], "1", "text partition key: server still up (no crash)")


def test_parallel_copy_key_after_a_generated_column_returns_every_row(pcopy, expect):
    expect.num(pcopy["gen rows"], 3000, "key not in column 1 (generated col before it): rows = 3000")


def test_parallel_copy_key_after_a_generated_column_equals_the_oracle(pcopy, expect):
    expect.hash(pcopy["gen"], pcopy["gen want"], "key not in column 1: result == oracle")


def test_parallel_copy_bad_partition_key_value_is_rejected(pcopy, expect):
    expect.text(pcopy["bad key"], "refused: invalid input syntax", "atomic: a bad partition-key value is rejected")


def test_parallel_copy_bad_partition_key_loads_nothing(pcopy, expect):
    expect.num(pcopy["bad key empty"], 0, "atomic: bad-key load leaves the target empty")


def test_parallel_copy_bad_partition_key_leaves_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["bad key leak"], 0, "atomic: no prepared-transaction leak after bad-key")


def test_parallel_copy_loader_failure_fails_the_load_with_its_cause(pcopy, expect):
    expect.text(pcopy["gap"], "refused: failed: no partition of relation",
                "atomic: a loader failure fails the whole load")


def test_parallel_copy_loader_failure_rolls_back_the_siblings(pcopy, expect):
    expect.num(pcopy["gap empty"], 0, "atomic: loader-failure leaves the target empty (siblings rolled back)")


def test_parallel_copy_loader_failure_leaves_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["gap leak"], 0, "atomic: no prepared-transaction leak after loader failure")


def test_parallel_copy_loader_failure_leaves_the_server_up(pcopy, expect):
    expect.text(pcopy["gap up"], "1", "atomic: server still up after a failed load")


def test_parallel_copy_unsorted_input_is_rejected(pcopy, expect):
    expect.text(pcopy["unsorted"], "refused: not sorted", "unsorted input is rejected")


def test_parallel_copy_unsorted_input_loads_nothing(pcopy, expect):
    expect.num(pcopy["unsorted empty"], 0, "unsorted rejection loads nothing")


def test_parallel_copy_default_partition_is_rejected(pcopy, expect):
    expect.text(pcopy["default"], "refused: DEFAULT partition", "DEFAULT partition target is rejected")


def test_parallel_copy_prepared_transaction_guard_fires(pcopy, expect):
    expect.text(pcopy["guard"], "refused: max_prepared_transactions", "max_prepared_transactions guard fires")


def test_parallel_copy_prepared_transaction_guard_loads_nothing(pcopy, expect):
    expect.num(pcopy["guard empty"], 0, "guard rejects before loading anything")


def test_parallel_copy_missing_file_errors(pcopy, expect):
    expect.text(pcopy["missing"], "refused: could not open", "missing file: errors, not crashes")


def test_parallel_copy_missing_file_leaves_the_server_up(pcopy, expect):
    expect.text(pcopy["missing up"], "1", "missing file: server still up (no worker crash)")


def test_parallel_copy_missing_file_loads_nothing(pcopy, expect):
    expect.num(pcopy["missing empty"], 0, "missing file: nothing loaded")


def test_parallel_copy_heap_target_is_rejected(pcopy, expect):
    expect.text(pcopy["heap target"], "refused: not a pgcolumnar table", "non-columnar target is rejected")


def test_parallel_copy_bulk_parallel_writer_is_off_by_default(pcopy, expect):
    expect.text(pcopy["guc"], "off", "bulk_parallel_writer GUC defaults off (core write path unchanged)")


# ---- the concurrency witness -------------------------------------------------------

def test_parallel_copy_witness_loads_every_row(pcopy, expect):
    expect.num(pcopy["wit rows"], 40000, "witness: parallel_copy(single table, 4 workers, 40000 rows) loads every row")


def test_parallel_copy_witness_equals_the_oracle(pcopy, expect):
    expect.hash(pcopy["wit"], pcopy["wit want"], "witness: result == single-COPY oracle")


def test_parallel_copy_witness_has_more_stripes_than_workers(pcopy, expect):
    expect.text(pcopy["wit stripes"], "true", "witness: >4 distinct stripe ids (each worker reserved several stripes)")


def test_parallel_copy_witness_stripes_do_not_overlap(pcopy, expect):
    expect.num(pcopy["wit overlaps"], 0, "witness: no stripe byte-range overlaps another (no on-disk collision)")


def test_parallel_copy_witness_stripes_cover_every_row(pcopy, expect):
    expect.num(pcopy["wit coverage"], 40000, "witness: stripe rowcounts sum to every input row (complete coverage)")


def test_parallel_copy_witness_leaves_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["wit leak"], 0, "witness: no prepared-transaction leak")


def test_parallel_copy_single_table_bad_row_fails_with_its_cause(pcopy, expect):
    expect.text(pcopy["single bad"], "refused: failed: invalid input syntax",
                "single table: a bad row fails the whole load")


def test_parallel_copy_single_table_failure_loads_nothing(pcopy, expect):
    expect.num(pcopy["single bad empty"], 0, "single table: failed load leaves the target empty")


def test_parallel_copy_single_table_failure_leaves_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["single bad leak"], 0, "single table: no prepared-transaction leak after failure")


def test_parallel_copy_failed_loaders_close_their_file_once(pcopy, expect):
    """#2083: the loads that failed in their loaders (the gapped target and the bad
    row) must not log "fd passed to CloseTransientFile was not obtained from
    OpenTransientFile", the sign of a file closed twice."""
    expect.num(pcopy["double close"], 0,
               "failed loaders close their file once: no CloseTransientFile WARNING in the server log (#2083)")


# ---- #686: a FIFO is refused, not a hang --------------------------------------------

def test_parallel_copy_fifo_is_refused_not_a_hang(pcopy, expect):
    expect.text(pcopy["fifo"], "42809", "parallel_copy on a FIFO is refused, not a hang (42809)")


def test_parallel_copy_fifo_refusal_leaves_the_backend_up(pcopy, expect):
    expect.text(pcopy["fifo up"], "1", "backend still up after the parallel_copy FIFO refusal")


def test_parallel_copy_fifo_on_a_partitioned_target_is_refused_not_a_hang(pcopy, expect):
    expect.text(pcopy["fifo part"], "42809",
                "parallel_copy on a FIFO via the partitioned coordinator is refused, not a hang (42809)")


def test_parallel_copy_partitioned_fifo_refusal_leaves_the_backend_up(pcopy, expect):
    expect.text(pcopy["fifo part up"], "1", "backend still up after the partitioned-coordinator FIFO refusal")


# ---- #1886: a remote URL is refused up front, not opened as a local file -------------

def test_parallel_copy_split_refuses_an_s3_url(pcopy, expect):
    expect.text(pcopy["split s3"], _want_refusal("file_split_offsets", REMOTE_S3),
                "file_split_offsets refuses an s3:// URL with 0A000, naming itself and the URL (#1886)")


def test_parallel_copy_split_refuses_an_http_url(pcopy, expect):
    expect.text(pcopy["split http"], _want_refusal("file_split_offsets", REMOTE_HTTP),
                "file_split_offsets refuses an http:// URL with 0A000, naming itself and the URL (#1886)")


def test_parallel_copy_split_refuses_the_other_remote_schemes(pcopy, expect):
    expect.text(pcopy["split other"], " ; ".join(_want_refusal("file_split_offsets", u) for u in REMOTE_OTHER),
                "file_split_offsets refuses https://, gs://, az:// and S3:// URLs with 0A000 too (#1886)")


def test_parallel_copy_refuses_an_s3_url(pcopy, expect):
    expect.text(pcopy["pcopy s3"], _want_refusal("parallel_copy", REMOTE_S3),
                "parallel_copy refuses an s3:// URL with 0A000, naming itself and the URL (#1886)")


def test_parallel_copy_refuses_an_http_url(pcopy, expect):
    expect.text(pcopy["pcopy http"], _want_refusal("parallel_copy", REMOTE_HTTP),
                "parallel_copy refuses an http:// URL with 0A000, naming itself and the URL (#1886)")


def test_parallel_copy_refuses_the_other_remote_schemes_for_a_partitioned_target(pcopy, expect):
    expect.text(pcopy["pcopy other"], " ; ".join(_want_refusal("parallel_copy", u) for u in REMOTE_OTHER),
                "parallel_copy refuses https://, gs://, az:// and S3:// URLs for a partitioned target with 0A000 too (#1886)")


def test_parallel_copy_refuses_a_remote_url_before_the_target(pcopy, expect):
    expect.text(pcopy["pcopy heap"], _want_refusal("parallel_copy", REMOTE_S3),
                "parallel_copy refuses a remote URL before it looks at the target: a heap target gets 0A000 (#1886)")


def test_parallel_copy_split_still_reads_a_local_path_holding_a_scheme(pcopy, expect):
    expect.num(pcopy["split local"], pcopy["split local size"],
               "control: file_split_offsets still splits a local path that holds s3:// past its start (#1886)")


def test_parallel_copy_still_loads_a_local_path_holding_a_scheme(pcopy, expect):
    expect.num(pcopy["pcopy local"], 5000,
               "control: parallel_copy still loads a local path that holds s3:// past its start (#1886)")


# ---- #1918: s3a:// and s3n:// are refused too ----------------------------------------

def test_parallel_copy_split_refuses_s3a_and_s3n_urls(pcopy, expect):
    expect.text(pcopy["split hadoop"], " ; ".join(_want_refusal("file_split_offsets", u) for u in HADOOP),
                "file_split_offsets refuses s3a:// and s3n:// URLs with 0A000, naming itself and the URL (#1918)")


def test_parallel_copy_split_refuses_s3a_and_s3n_in_any_case(pcopy, expect):
    expect.text(pcopy["split hadoop case"],
                " ; ".join(_want_refusal("file_split_offsets", u) for u in HADOOP_CASE),
                "file_split_offsets refuses S3A:// and S3n:// URLs too: the scheme match ignores case (#1918)")


def test_parallel_copy_refuses_s3a_and_s3n_urls(pcopy, expect):
    expect.text(pcopy["pcopy hadoop"], " ; ".join(_want_refusal("parallel_copy", u) for u in HADOOP),
                "parallel_copy refuses s3a:// and s3n:// URLs with 0A000, naming itself and the URL (#1918)")


def test_parallel_copy_refuses_s3a_and_s3n_in_any_case(pcopy, expect):
    expect.text(pcopy["pcopy hadoop case"], " ; ".join(_want_refusal("parallel_copy", u) for u in HADOOP_CASE),
                "parallel_copy refuses S3A:// and S3n:// URLs too: the scheme match ignores case (#1918)")


def test_parallel_copy_split_still_reads_a_local_path_holding_s3a(pcopy, expect):
    expect.num(pcopy["split local s3a"], pcopy["split local s3a size"],
               "control: file_split_offsets still splits a local path that holds s3a:// past its start (#1918)")


def test_parallel_copy_still_loads_a_local_path_holding_s3a(pcopy, expect):
    expect.num(pcopy["pcopy local s3a"], 5000,
               "control: parallel_copy still loads a local path that holds s3a:// past its start (#1918)")


# ---- #2084: ranges follow COPY text syntax, not every newline byte ----------------
# In COPY text format a backslash before a raw newline makes the newline part of the
# value, and a line holding only \. ends the data. Heap COPY of the same file is the
# oracle.

def test_parallel_copy_split_never_cuts_at_an_escaped_newline(pcopy, expect):
    expect.num(pcopy["2084 escaped cuts"], 0,
               "#2084 escaped newline / 4 workers: no split offset follows an escaped newline")


SYNTAX_ROWS = (
    ("bsnl single", "#2084 escaped newline / single table, 4 workers: rows returned = heap COPY's 2000"),
    ("bsnl part", "#2084 escaped newline / partitioned, 4 workers: rows returned = heap COPY's 2000"),
    ("eod single", "#2084 end-of-data marker / single table, 4 workers: rows returned = heap COPY's 1000"),
    ("eod part", "#2084 end-of-data marker / partitioned, 4 workers: rows returned = heap COPY's 1000"),
    ("even single", "#2084 even backslash run / single table, 4 workers: rows returned = heap COPY's 2000"),
    ("eodjunk single",
     "#2084 bad rows after the end-of-data marker / single table, 4 workers: rows returned = heap COPY's 1000"),
    ("eodjunk part",
     "#2084 bad rows after the end-of-data marker / partitioned, 4 workers: rows returned = heap COPY's 1000"),
    ("long single",
     "#2084 odd backslash run across a 64 KiB read / single table, 4 workers: rows returned = heap COPY's 7501"),
    ("multi part",
     "#2084 records of 3 and 4 lines, key after them / partitioned, 4 workers: rows returned = heap COPY's 2000"),
    ("eodcrlf part",
     "#2084 CRLF end-of-data marker, bad rows after it / partitioned, 4 workers: rows returned = heap COPY's 1000"),
    ("eodcrlf single",
     "#2084 CRLF end-of-data marker, bad rows after it / single table, 4 workers: rows returned = heap COPY's 1000"),
    ("esc single",
     "#2084 escape of a byte that is not a newline / single table, 4 workers: rows returned = heap COPY's 2000"),
    ("eodstart single",
     "#2084 end-of-data marker on a range start / single table, 4 workers: rows returned = heap COPY's 500"),
)
SYNTAX_VALUES = (
    ("bsnl single", "#2084 escaped newline / single table, 4 workers: result == heap COPY"),
    ("bsnl part", "#2084 escaped newline / partitioned, 4 workers: result == heap COPY"),
    ("eod single", "#2084 end-of-data marker / single table, 4 workers: result == heap COPY"),
    ("eod part", "#2084 end-of-data marker / partitioned, 4 workers: result == heap COPY"),
    ("even single", "#2084 even backslash run / single table, 4 workers: result == heap COPY"),
    ("eodjunk single", "#2084 bad rows after the end-of-data marker / single table, 4 workers: result == heap COPY"),
    ("eodjunk part", "#2084 bad rows after the end-of-data marker / partitioned, 4 workers: result == heap COPY"),
    ("long single", "#2084 odd backslash run across a 64 KiB read / single table, 4 workers: result == heap COPY"),
    ("multi part", "#2084 records of 3 and 4 lines, key after them / partitioned, 4 workers: result == heap COPY"),
    ("eodcrlf part", "#2084 CRLF end-of-data marker, bad rows after it / partitioned, 4 workers: result == heap COPY"),
    ("eodcrlf single",
     "#2084 CRLF end-of-data marker, bad rows after it / single table, 4 workers: result == heap COPY"),
    ("esc single", "#2084 escape of a byte that is not a newline / single table, 4 workers: result == heap COPY"),
    ("eodstart single", "#2084 end-of-data marker on a range start / single table, 4 workers: result == heap COPY"),
)


@pytest.mark.parametrize("key,name", SYNTAX_ROWS, ids=[k for k, _ in SYNTAX_ROWS])
def test_parallel_copy_loads_the_rows_heap_copy_loads(pcopy, expect, key, name):
    expect.num(pcopy[f"2084 {key} rows"], pcopy[f"2084 {key} rows want"], name)


@pytest.mark.parametrize("key,name", SYNTAX_VALUES, ids=[k for k, _ in SYNTAX_VALUES])
def test_parallel_copy_loads_the_values_heap_copy_loads(pcopy, expect, key, name):
    expect.hash(pcopy[f"2084 {key} hash"], pcopy[f"2084 {key} hash want"], name)


def test_parallel_copy_end_of_data_marker_leaves_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["2084 eod single leak"], 0, "#2084 end-of-data marker / single table: no prepared-transaction leak")


def test_parallel_copy_split_cuts_after_an_even_backslash_run(pcopy, expect):
    """An even backslash run does not escape the newline after it, so a cut may follow
    it (review of #2148, mutant c1)."""
    expect.num(pcopy["2084 even cuts"], 3,
               "#2084 even backslash run / 4 workers: every split offset is distinct and follows an even backslash run")


def test_parallel_copy_unsorted_row_after_an_even_backslash_run_is_refused(pcopy, expect):
    """The partitioned splitter reads the line after an even run as its own row, so the
    sort guard sees it (review of #2148, mutant c2)."""
    expect.text(pcopy["2084 evenp unsorted"], "22000",
                "#2084 even backslash run / partitioned: an unsorted row after an even run is refused (22000)")


def test_parallel_copy_bad_rows_after_the_end_of_data_marker_leave_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["2084 eodjunk single leak"], 0,
               "#2084 bad rows after the end-of-data marker / single table: no prepared-transaction leak")


def test_parallel_copy_fixture_premise(pcopy, expect):
    """The "rows returned = heap COPY's N" checks compare with the heap table, so this
    pins N, and the bsnl64k.txt byte layout the pinned offsets rely on."""
    expect.text(pcopy["2084 premise"], "2000 2000 1000 2000 1000 7501 2000 1000 125542 5c0a",
                "#2084 premise: heap COPY loads bsnl 2000, bsnl2 2000, eod 1000, even 2000, eodjunk 1000, bsnl64k 7501,"
                " multi 2000, eodcrlf 1000 rows; bsnl64k.txt is 125542 bytes with 5c 0a at bytes 65535-65536")


def test_parallel_copy_split_keeps_backslash_parity_across_a_read_two_workers(pcopy, expect):
    """The run of 3 that ends at byte 65535 escapes the newline at byte 65536, the first
    byte of the next read (mutants e2 and n35)."""
    expect.text(pcopy["2084 long offsets 2"], "0 65542 125542",
                "#2084 odd backslash run across a 64 KiB read / 2 workers: offsets are 0 65542 125542"
                " (the newline at byte 65536 is escaped)")


def test_parallel_copy_split_keeps_backslash_parity_across_a_read_four_workers(pcopy, expect):
    expect.text(pcopy["2084 long offsets 4"], "0 31392 65542 94167 125542",
                "#2084 odd backslash run across a 64 KiB read / 4 workers: offsets are 0 31392 65542 94167 125542")


def test_parallel_copy_unsorted_row_after_continued_records_is_refused(pcopy, expect):
    """The splitter starts a new record after each continued one, so the sort guard sees
    the unsorted row (mutant n44)."""
    expect.text(pcopy["2084 contp unsorted"], "22000",
                "#2084 unsorted row after continued records / partitioned: refused (22000)")


def test_parallel_copy_record_the_file_ends_inside_is_keyed(pcopy, expect):
    """A file that ends inside a continued record: that record is the last row, and
    its unsorted key is refused (mutant n31)."""
    expect.text(pcopy["2084 eofrec unsorted"], "22000",
                "#2084 file ends inside a continued record with an unsorted key / partitioned: refused (22000)")


def test_parallel_copy_names_the_first_bad_row(pcopy, expect):
    """Two ranges fail; the load reports the first in file order, as heap COPY does
    (mutant n04)."""
    expect.text(pcopy["2084 twobad"], "bad_early",
                "#2084 two bad rows in different ranges / single table, 4 workers: the error names the first one,"
                " bad_early, as heap COPY's does")


def test_parallel_copy_fixture_premise_esc_and_eodstart(pcopy, expect):
    """Pins N for the two fixtures below, and the eodstart.txt byte layout its pinned
    offsets rely on: the \\. line at byte 3500."""
    expect.text(pcopy["2084 premise 2"], "2000 500 13996 5c2e0a",
                "#2084 premise: heap COPY loads esc 2000 and eodstart 500 rows; eodstart.txt is 13996 bytes"
                " with 5c 2e 0a at bytes 3500-3502")


def test_parallel_copy_split_clears_the_escape_after_a_non_newline_byte(pcopy, expect):
    """In x1 \\ t q \\ LF the \\t escape ends at the t, so the next \\ escapes the newline
    and no cut follows it (mutant a1)."""
    expect.text(pcopy["2084 esc offsets 4"], "0 7456 14906 22346 29786",
                "#2084 escape of a byte that is not a newline / 4 workers: offsets are 0 7456 14906 22346 29786")


def test_parallel_copy_split_puts_the_end_of_data_marker_on_a_range_start(pcopy, expect):
    """The fixture premise for mutant a8: the second range starts at the \\. line."""
    expect.text(pcopy["2084 eodstart offsets 4"], "0 3500 7003 10503 13996",
                "#2084 premise: eodstart.txt with 4 workers: offsets are 0 3500 7003 10503 13996,"
                " so the second range starts at the end-of-data marker")


def test_parallel_copy_end_of_data_marker_with_dedup_leaves_no_prepared_transaction(pcopy, expect):
    """With dedup on, only the rollback after the marker resolves the ranges after it,
    on the first load and on the refused repeat (mutant m1)."""
    expect.text(f"{pcopy['2084 eodd leak 1']} {pcopy['2084 eodd leak 2']}", "0 0",
                "#2084 end-of-data marker, dedup on / single table, 4 workers: no prepared-transaction leak"
                " after the load or after its repeat")


def test_parallel_copy_end_of_data_marker_with_dedup_loads_once(pcopy, expect):
    want = pcopy["2084 eodd want"]
    expect.text(f"{pcopy['2084 eodd load 1']} {pcopy['2084 eodd load 2']} {pcopy['2084 eodd table']}",
                f"{want} 0 {want}",
                "#2084 end-of-data marker, dedup on / single table, 4 workers: the load returns heap COPY's 1000,"
                " the repeat returns 0, the table holds 1000")


def test_parallel_copy_fixture_premise_contdot(pcopy, expect):
    """Pins heap COPY's outcome on contdot.txt for this major: PG 17 reads on past a
    \\. line inside a record, PG 18 refuses the file."""
    expect.text(pcopy["2084 contdot heap"], pcopy["2084 contdot want"],
                "#2084 premise: heap COPY of contdot.txt loads 2000 rows on PG 17 and older, and refuses it"
                " with 22P04 on PG 18 and newer")


def test_parallel_copy_marker_line_inside_a_continued_record_gives_heap_copys_outcome(pcopy, expect):
    """A line that is only \\. inside a continued record does not end the data for the
    partitioned splitter (mutant m5, red on PG 17)."""
    expect.text(pcopy["2084 contdot part"], pcopy["2084 contdot heap"],
                "#2084 end-of-data marker line inside a continued record / partitioned, 4 workers:"
                " the outcome is heap COPY's")


def test_parallel_copy_marker_line_inside_a_continued_record_loads_heap_copys_values(pcopy, expect):
    expect.hash(pcopy["2084 contdot hash"], pcopy["2084 contdot hash want"],
                "#2084 end-of-data marker line inside a continued record / partitioned, 4 workers:"
                " result == heap COPY")


def test_parallel_copy_fixture_premise_malformed_markers(pcopy, expect):
    """Pins heap COPY's outcome on the two malformed-marker files: both refused."""
    expect.text(f"{pcopy['2084 eodcr heap']} {pcopy['2084 eodnonl heap']}", "22P04 22P04",
                "#2084 premise: heap COPY refuses eodcr.txt (\\.\\r\\n in an LF file) and eodnonl.txt"
                " (\\. at the end with no newline) with 22P04")


def test_parallel_copy_malformed_marker_in_an_lf_file_gives_heap_copys_outcome(pcopy, expect):
    """The last range keeps the \\.\\r\\n line, so its loader refuses it as heap COPY
    does (mutant n22)."""
    expect.text(pcopy["2084 eodcr part"], pcopy["2084 eodcr heap"],
                "#2084 malformed end-of-data marker \\.\\r\\n in an LF file / partitioned, 4 workers:"
                " the outcome is heap COPY's")


def test_parallel_copy_malformed_marker_in_an_lf_file_leaves_nothing(pcopy, expect):
    expect.text(pcopy["2084 eodcr left"], "0 0",
                "#2084 malformed end-of-data marker \\.\\r\\n in an LF file / partitioned, 4 workers:"
                " the partitions hold 0 rows and no prepared transaction is left")


def test_parallel_copy_marker_at_eof_without_newline_gives_heap_copys_outcome(pcopy, expect):
    """A \\. with no newline at the end is the marker too, and the last range keeps it
    (mutants n22 and n55)."""
    expect.text(pcopy["2084 eodnonl part"], pcopy["2084 eodnonl heap"],
                "#2084 end-of-data marker \\. at the end with no newline / partitioned, 4 workers:"
                " the outcome is heap COPY's")


def test_parallel_copy_marker_at_eof_without_newline_leaves_nothing(pcopy, expect):
    expect.text(pcopy["2084 eodnonl left"], "0 0",
                "#2084 end-of-data marker \\. at the end with no newline / partitioned, 4 workers:"
                " the partitions hold 0 rows and no prepared transaction is left")


def test_parallel_copy_fixture_premise_eodearly(pcopy, expect):
    """Pins N and the layout mutant n57 needs: the \\. line at byte 492, before the
    first interior offset 3225."""
    expect.text(pcopy["2084 eodearly premise"], "100 12896 5c2e0a 0 3225 6449 9676 12896",
                "#2084 premise: heap COPY loads eodearly 100 rows; eodearly.txt is 12896 bytes with 5c 2e 0a"
                " at bytes 492-494; offsets with 4 workers are 0 3225 6449 9676 12896, so the marker is in"
                " the first range")


def test_parallel_copy_marker_in_the_first_range_stops_the_load(pcopy, expect):
    """A marker in range 0 ends the load there (mutant n57)."""
    expect.num(pcopy["2084 eodearly rows"], pcopy["2084 eodearly rows want"],
               "#2084 end-of-data marker in the first range / single table, 4 workers: rows returned = heap COPY's 100")


def test_parallel_copy_marker_in_the_first_range_loads_heap_copys_values(pcopy, expect):
    expect.hash(pcopy["2084 eodearly hash"], pcopy["2084 eodearly hash want"],
                "#2084 end-of-data marker in the first range / single table, 4 workers: result == heap COPY")


def test_parallel_copy_marker_in_the_first_range_leaves_no_prepared_transaction(pcopy, expect):
    expect.num(pcopy["2084 eodearly leak"], 0,
               "#2084 end-of-data marker in the first range / single table, 4 workers: no prepared-transaction leak")

# ---- #2202: the key parser reads COPY escapes as COPY does ------------------------
# Each file is loaded by heap COPY into a heap table partitioned the same way and by
# parallel_copy with 2 and 4 workers; the outcome, the rows per partition bound and the
# rows with their bound must be heap COPY's. The fixture and the shell list the files.

def test_parallel_copy_key_escape_files_load_with_heap_copy(pcopy, expect):
    expect.text(pcopy["2202 premise"],
                "2000 rows 2000 rows 2000 rows 2000 rows 2000 rows 2000 rows 2000 rows 2000 rows 23514 2000 "
                "615c0962 5c303631",
                "premise: heap COPY loads esctab, octkey, hexkey, namedkey, escfield, bsbs, plainkt and plaintk"
                " 2000 rows each and refuses nullkey with 23514; esctab's t is a, TAB, b<id> on every row; the files"
                " start 61 5c 09 62 (esctab) and 5c 30 36 31 (octkey) (#2202)")


KEY_ESCAPES = (
    ("esctab 2", "#2202 a backslash before a raw TAB in the field before the key / partitioned, 2 workers:"
                 " outcome, rows per partition and rows == heap COPY's"),
    ("esctab 4", "#2202 a backslash before a raw TAB in the field before the key / partitioned, 4 workers:"
                 " outcome, rows per partition and rows == heap COPY's"),
    ("octkey 2", "#2202 a key written in octal escapes / partitioned, 2 workers:"
                 " outcome, rows per partition and rows == heap COPY's"),
    ("octkey 4", "#2202 a key written in octal escapes / partitioned, 4 workers:"
                 " outcome, rows per partition and rows == heap COPY's"),
    ("hexkey 2", "#2202 a key written in hex escapes / partitioned, 2 workers:"
                 " outcome, rows per partition and rows == heap COPY's"),
    ("hexkey 4", "#2202 a key written in hex escapes / partitioned, 4 workers:"
                 " outcome, rows per partition and rows == heap COPY's"),
    ("namedkey 2", "#2202 a key with named escapes and escaped plain bytes around it / partitioned, 2 workers:"
                   " outcome, rows per partition and rows == heap COPY's"),
    ("namedkey 4", "#2202 a key with named escapes and escaped plain bytes around it / partitioned, 4 workers:"
                   " outcome, rows per partition and rows == heap COPY's"),
    ("escfield 2", "#2202 octal, hex and named escapes, an escaped TAB and NULL markers in the field before the key"
                   " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("escfield 4", "#2202 octal, hex and named escapes, an escaped TAB and NULL markers in the field before the key"
                   " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("bsbs 2", "#2202 an escaped backslash right before the delimiter in the field before the key / partitioned,"
               " 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("bsbs 4", "#2202 an escaped backslash right before the delimiter in the field before the key / partitioned,"
               " 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("nullkey 2", "#2202 a NULL marker key / partitioned, 2 workers: outcome (23514), rows per partition and rows"
                  " == heap COPY's"),
    ("nullkey 4", "#2202 a NULL marker key / partitioned, 4 workers: outcome (23514), rows per partition and rows"
                  " == heap COPY's"),
    ("plainkt 2", "#2202 control, plain keys, key first / partitioned, 2 workers:"
                  " outcome, rows per partition and rows == heap COPY's"),
    ("plainkt 4", "#2202 control, plain keys, key first / partitioned, 4 workers:"
                  " outcome, rows per partition and rows == heap COPY's"),
    ("plaintk 2", "#2202 control, plain keys, key last / partitioned, 2 workers:"
                  " outcome, rows per partition and rows == heap COPY's"),
    ("plaintk 4", "#2202 control, plain keys, key last / partitioned, 4 workers:"
                  " outcome, rows per partition and rows == heap COPY's"),
    ("nprefkey 2", "#2202 a key that starts with the NULL marker but is longer (\\N5)"
     " / partitioned, 2 workers: outcome (22P02 and its message), rows per partition and rows == heap COPY's"),
    ("nprefkey 4", "#2202 a key that starts with the NULL marker but is longer (\\N5)"
     " / partitioned, 4 workers: outcome (22P02 and its message), rows per partition and rows == heap COPY's"),
    ("bsnkey 2", "#2202 a key whose decoded value is backslash N, not the NULL marker"
     " / partitioned, 2 workers: outcome (22P02 and its message), rows per partition and rows == heap COPY's"),
    ("bsnkey 4", "#2202 a key whose decoded value is backslash N, not the NULL marker"
     " / partitioned, 4 workers: outcome (22P02 and its message), rows per partition and rows == heap COPY's"),
    ("escother 2", "#2202 a key with escaped digits 8 and 9, which are not escapes"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("escother 4", "#2202 a key with escaped digits 8 and 9, which are not escapes"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hexlit 2", "#2202 a hex escape with no hex digit, before the delimiter, in the field before the key"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hexlit 4", "#2202 a hex escape with no hex digit, before the delimiter, in the field before the key"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hexlitkey 2", "#2202 a key that ends in a hex escape with no hex digit"
     " / partitioned, 2 workers: outcome (22P02), rows per partition and rows == heap COPY's"),
    ("hexlitkey 4", "#2202 a key that ends in a hex escape with no hex digit"
     " / partitioned, 4 workers: outcome (22P02), rows per partition and rows == heap COPY's"),
    ("nulkey 2", "#2202 a key that decodes to a NUL byte, in a UTF8 database"
     " / partitioned, 2 workers: outcome (22021), rows per partition and rows == heap COPY's"),
    ("nulkey 4", "#2202 a key that decodes to a NUL byte, in a UTF8 database"
     " / partitioned, 4 workers: outcome (22021), rows per partition and rows == heap COPY's"),
    ("highbit 2", "#2202 a key that decodes to a byte that is not UTF-8, in a UTF8 database"
     " / partitioned, 2 workers: outcome (22021), rows per partition and rows == heap COPY's"),
    ("highbit 4", "#2202 a key that decodes to a byte that is not UTF-8, in a UTF8 database"
     " / partitioned, 4 workers: outcome (22021), rows per partition and rows == heap COPY's"),
    ("crtk 2", "#2202 CR-only line ends"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("crtk 4", "#2202 CR-only line ends"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("barecr 2", "#2202 a raw CR in the middle of the key's line"
     " / partitioned, 2 workers: outcome (22P04), rows per partition and rows == heap COPY's"),
    ("barecr 4", "#2202 a raw CR in the middle of the key's line"
     " / partitioned, 4 workers: outcome (22P04), rows per partition and rows == heap COPY's"),
    ("bseof 2", "#2202 a lone backslash at the end of the file, after the key"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("bseof 4", "#2202 a lone backslash at the end of the file, after the key"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hex3 2", "#2202 a hex escape followed by a third hex digit in the key"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hex3 4", "#2202 a hex escape followed by a third hex digit in the key"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hexspc 2", "#2202 a key between two hex-escaped spaces"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hexspc 4", "#2202 a key between two hex-escaped spaces"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("oct400 2", "#2202 a key with an octal escape that decodes to a NUL byte, in a UTF8 database"
     " / partitioned, 2 workers: outcome (22021), rows per partition and rows == heap COPY's"),
    ("oct400 4", "#2202 a key with an octal escape that decodes to a NUL byte, in a UTF8 database"
     " / partitioned, 4 workers: outcome (22021), rows per partition and rows == heap COPY's"),
    ("hexupper 2", "#2202 a key with an uppercase hex escape"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hexupper 4", "#2202 a key with an uppercase hex escape"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("toofew 2", "#2202 a row with too few fields for the key"
     " / partitioned, 2 workers: outcome (22P04), rows per partition and rows == heap COPY's"),
    ("toofew 4", "#2202 a row with too few fields for the key"
     " / partitioned, 4 workers: outcome (22P04), rows per partition and rows == heap COPY's"),
    ("nullkeylast 2", "#2202 a NULL marker key in the last column"
     " / partitioned, 2 workers: outcome (23514), rows per partition and rows == heap COPY's"),
    ("nullkeylast 4", "#2202 a NULL marker key in the last column"
     " / partitioned, 4 workers: outcome (23514), rows per partition and rows == heap COPY's"),
    ("hexlower 2", "#2202 a key with a lowercase hex escape"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("hexlower 4", "#2202 a key with a lowercase hex escape"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
    ("dateesc 2", "#2202 a date key written with octal and lowercase hex escapes"
     " / partitioned, 2 workers: outcome, rows per partition and rows == heap COPY's"),
    ("dateesc 4", "#2202 a date key written with octal and lowercase hex escapes"
     " / partitioned, 4 workers: outcome, rows per partition and rows == heap COPY's"),
)


def test_parallel_copy_over_applied_escape_files_load_with_heap_copy(pcopy, expect):
    expect.text(pcopy["2202 premise 2"],
                '2000 rows 2000 rows 22P02: invalid input syntax for type integer: "N5" '
                '22P02: invalid input syntax for type integer: "\\N" 22P02 22021 22021 2000 UTF8',
                "premise: heap COPY loads escother and hexlit 2000 rows each, refuses nprefkey with 22P02 on N5,"
                " bsnkey with 22P02 on backslash N, hexlitkey with 22P02 and nulkey and highbit with 22021; hexlit's"
                " t is a<id>x or a<id>xg; the database nulkey and highbit load in is UTF8 (#2202)")


def test_parallel_copy_review_escape_files_load_with_heap_copy(pcopy, expect):
    expect.text(pcopy["2202 premise 3"],
                "2000 rows 2000 rows 2000 rows 2000 rows 2000 rows 22P04 22P04 22021 0 305c",
                "premise: heap COPY loads crtk, bseof, hex3, hexspc and hexupper 2000 rows each and refuses barecr"
                " and toofew with 22P04 and oct400 with 22021; crtk.txt holds no LF byte and bseof.txt ends in"
                " 30 5c (#2202)")


def test_parallel_copy_rereview_escape_files_load_with_heap_copy(pcopy, expect):
    expect.text(pcopy["2202 premise 4"], "2000 rows 2000 rows 23514 323032335c30353530345c7832643135 1 500 1000 1500",
                "premise: heap COPY loads hexlower and dateesc 2000 rows each and refuses nullkeylast with 23514;"
                " dateesc.txt's line 1200 is 2023, 5c 30 35 35, 04, 5c 78 32 64, 15, and heap COPY reads it as"
                " 2023-04-15; the date bounds are 500, 1000 and 1500 days after 2020-01-01 (#2202)")


@pytest.mark.parametrize("key,name", KEY_ESCAPES, ids=[k for k, _ in KEY_ESCAPES])
def test_parallel_copy_reads_key_escapes_as_heap_copy_does(pcopy, expect, key, name):
    expect.text(pcopy[f"2202 {key}"], pcopy[f"2202 {key.split()[0]} heap"], name)

# ---- #2093: the documented worker counts fit a default server ---------------------
DOCS = pathlib.Path(__file__).resolve().parents[2] / "docs"
_COUNT = re.compile(r"parallel_copy\('[^']*',\s*'[^']*',\s*(\d+)")


@pytest.fixture(scope="module")
def doc_loads(pgc_cluster, server_dir):
    db = "pgc_parallel_copy_docs"
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {db}")
    r = {}
    try:
        with psycopg.connect(pgc_cluster.dsn(dbname=db), autocommit=True) as c:
            c.execute("CREATE EXTENSION pgcolumnar")
            r["default"] = c.execute("SELECT setting = boot_val FROM pg_settings "
                                     "WHERE name = 'max_worker_processes'").fetchone()[0]
            path = str(server_dir / "doc_counts.txt")
            with open(path, "w") as fh:
                fh.writelines(f"{g}\tdoc_{g}\n" for g in range(1, 5001))
            os.chmod(path, 0o644)
            c.execute("CREATE TABLE t_doc (id int, txt text) USING pgcolumnar")
            for page in ("how-to.md", "user-guide.md", "sql-reference.md"):
                got, want = [], []
                for n in _COUNT.findall((DOCS / page).read_text()):
                    c.execute("TRUNCATE t_doc")
                    try:
                        rows = c.execute("SELECT pgcolumnar.parallel_copy('t_doc'::regclass, %s, %s)",
                                         (path, int(n))).fetchone()[0]
                        got.append(f"{n}={rows}")
                    except psycopg.Error as e:
                        got.append(f"{n}=ERROR:  " + (str(e).splitlines() or ["?"])[0])
                    want.append(f"{n}=5000")
                r[page] = (" ".join(got) or "no worker count found",
                           " ".join(want) or "at least one worker count")
            r["leak"] = c.execute("SELECT count(*) FROM pg_prepared_xacts").fetchone()[0]
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {db} WITH (FORCE)")


def test_the_cluster_runs_at_the_default_worker_slots(doc_loads, expect):
    expect.text(str(doc_loads["default"]), "True",
                "premise: the cluster runs at the default max_worker_processes")


def test_the_how_to_worker_counts_fit_a_default_server(doc_loads, expect):
    got, want = doc_loads["how-to.md"]
    expect.text(got, want, "the how-to's parallel_copy worker counts load at the default max_worker_processes")


def test_the_user_guide_worker_counts_fit_a_default_server(doc_loads, expect):
    got, want = doc_loads["user-guide.md"]
    expect.text(got, want, "the user guide's parallel_copy worker counts load at the default max_worker_processes")


def test_the_sql_reference_worker_counts_fit_a_default_server(doc_loads, expect):
    got, want = doc_loads["sql-reference.md"]
    expect.text(got, want,
                "the SQL reference's parallel_copy worker counts load at the default max_worker_processes")


def test_the_documented_loads_leave_no_prepared_transaction(doc_loads, expect):
    expect.num(doc_loads["leak"], 0, "no prepared transaction is left after the documented loads")

# ---- #2080: a single table with a unique index needs one worker --------------------

def test_parallel_copy_refuses_a_primary_key_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["unique pk"], _want_unique("t_uk"),
                "parallel_copy refuses a single table with a primary key and 2 workers with 0A000, not a hang (#2080)")


def test_parallel_copy_refuses_a_unique_index_table_with_four_workers(pcopy, expect):
    expect.text(pcopy["unique index"], _want_unique("t_ui"),
                "parallel_copy refuses a single table with a unique index and 4 workers with 0A000, not a hang (#2080)")


def test_parallel_copy_refuses_an_exclusion_constraint_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["exclusion"], _want_unique("t_ux"),
                "parallel_copy refuses a single table with an exclusion constraint and 2 workers with 0A000 (#2080)")


def test_parallel_copy_refuses_a_deferrable_unique_index_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["deferrable"], _want_unique("t_ud"),
                "parallel_copy refuses a single table with a deferrable unique index and 2 workers with 0A000 (#2080)")


def test_parallel_copy_refuses_a_partial_unique_index_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["partial"], _want_unique("t_up"),
                "parallel_copy refuses a single table with a partial unique index and 2 workers with 0A000, not a hang (#2080)")


def test_parallel_copy_refuses_a_deferrable_exclusion_constraint_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["deferrable exclusion"], _want_unique("t_uxd"),
                "parallel_copy refuses a single table with a deferrable exclusion constraint and 2 workers with 0A000 (#2080)")


def test_parallel_copy_refuses_an_expression_unique_index_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["expression"], _want_unique("t_ue"),
                "parallel_copy refuses a single table with an expression unique index and 2 workers with 0A000, not a hang (#2080)")


def test_parallel_copy_refuses_a_gist_exclusion_constraint_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["gist exclusion"], _want_unique("t_gx"),
                "parallel_copy refuses a single table with a gist exclusion constraint and 2 workers with 0A000, not a hang (#2080)")


def test_parallel_copy_refuses_a_nulls_not_distinct_include_unique_index_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["include"], _want_unique("t_inc"),
                "parallel_copy refuses a single table with a NULLS NOT DISTINCT unique index with an INCLUDE column and 2 workers with 0A000, not a hang (#2080)")


def test_parallel_copy_gives_a_caller_without_insert_42501_before_the_unique_refusal(pcopy, expect):
    expect.text(pcopy["no insert"], "42501 permission denied for table t_uk | no hint",
                "parallel_copy gives a caller without INSERT 42501 before the unique-index refusal (#2080)")


def test_parallel_copy_refuses_a_url_before_the_unique_refusal(pcopy, expect):
    expect.text(pcopy["unique url"], _want_refusal("parallel_copy", REMOTE_S3),
                "parallel_copy refuses an s3:// URL with the #1886 refusal before the unique-index refusal (#2080)")


def test_parallel_copy_refuses_a_primary_key_table_with_dedup(pcopy, expect):
    expect.text(pcopy["unique dedup"], _want_unique("t_uk"),
                "parallel_copy refuses a single table with a primary key, 2 workers and dedup => true with 0A000 and the hint (#2080)")


def test_parallel_copy_heap_target_has_a_primary_key(pcopy, expect):
    expect.num(pcopy["heap pk premise"], 1, "premise: t_heaptgt, the heap target, has a primary key (#2209)")


def test_parallel_copy_gives_a_heap_target_with_a_primary_key_42809_before_the_unique_refusal(pcopy, expect):
    expect.text(pcopy["heap pk"], '42809 "t_heaptgt" is not a pgcolumnar table or a partitioned table | no hint',
                "parallel_copy gives a heap target with a primary key and 2 workers 42809 before the unique-index refusal (#2209)")


def test_parallel_copy_refuses_a_missing_file_for_a_primary_key_table_before_opening_it(pcopy, expect):
    expect.text(pcopy["unique missing"], _want_unique("t_uk"),
                "parallel_copy refuses a missing file for a single table with a primary key and 2 workers with 0A000, before it opens the file (#2209)")


def test_parallel_copy_gives_a_missing_file_for_a_primary_key_table_with_one_worker_58P01(pcopy, expect):
    expect.text(pcopy["unique missing 1"],
                f'58P01 could not open file "{pcopy["missing path"]}" for reading: No such file or directory | no hint',
                "control: parallel_copy gives a missing file for a single table with a primary key and 1 worker 58P01 (#2209)")


def test_parallel_copy_concurrently_leaves_an_invalid_ready_unique_index(pcopy, expect):
    expect.text(pcopy["invalid premise"], "t|f|t",
                "premise: CREATE UNIQUE INDEX CONCURRENTLY leaves a columnar table an invalid, ready unique index (#2080)")


def test_parallel_copy_refuses_an_invalid_unique_index_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["invalid"], _want_unique("t_uv"),
                "parallel_copy refuses a single table with an invalid unique index and 2 workers with 0A000 (#2080)")


def test_parallel_copy_refuses_a_primary_key_table_with_the_default_worker_count(pcopy, expect):
    expect.text(pcopy["default workers"], _want_unique("t_ukd"),
                "parallel_copy refuses a single table with a primary key and the default worker count with 0A000 (#2080)")


def test_parallel_copy_unique_refusal_loads_nothing(pcopy, expect):
    expect.num(pcopy["unique empty"], 0, "the unique-index refusal loads nothing (#2080)")


def test_parallel_copy_exclusion_refusal_loads_nothing(pcopy, expect):
    expect.num(pcopy["exclusion empty"], 0, "the exclusion-constraint refusal loads nothing (#2080)")


def test_parallel_copy_still_loads_a_primary_key_table_with_one_worker(pcopy, expect):
    expect.num(pcopy["unique one worker"], 5000,
               "control: parallel_copy with 1 worker still loads a single table with a primary key (#2080)")


def test_parallel_copy_still_loads_a_non_unique_index_table_with_two_workers(pcopy, expect):
    expect.num(pcopy["non-unique index"], 5000,
               "control: parallel_copy with 2 workers still loads a single table with a non-unique index (#2080)")


def test_parallel_copy_still_loads_a_partitioned_primary_key_table_with_four_workers(pcopy, expect):
    expect.text(pcopy["partitioned pk"], "no error (5000) | 5000",
                "control: parallel_copy with 4 workers still loads a partitioned table with a primary key (#2080)")


def test_parallel_copy_refuses_a_unique_index_created_after_its_check(pcopy, expect):
    expect.text(pcopy["unique late"],
                '0A000 pgcolumnar.parallel_copy worker N failed: pgcolumnar.parallel_copy cannot load "t_ur" '
                'with more than one worker, because it has a unique or exclusion index '
                '| Load it with workers => 1, or with COPY.',
                "parallel_copy refuses 2 workers when a unique index appears after its check, not a hang (#2080)")


def test_parallel_copy_late_unique_refusal_loads_nothing(pcopy, expect):
    expect.num(pcopy["unique late empty"], 0, "the late unique-index refusal loads nothing (#2080)")


def test_parallel_copy_refuses_a_late_unique_index_in_every_loader(pcopy, expect):
    expect.text(pcopy["unique late 4"],
                '0A000 pgcolumnar.parallel_copy worker N failed: pgcolumnar.parallel_copy cannot load "t_ur4" '
                'with more than one worker, because it has a unique or exclusion index '
                '| Load it with workers => 1, or with COPY. | no row inserted',
                "parallel_copy refuses 4 workers when a unique index appears after its check, "
                "before any loader inserts a row (#2080)")


# ---- #2187: a lock queued between the loaders, a trigger, a cancel ------------------

def test_parallel_copy_premise_unique_index_queued_between_two_loaders(pcopy, expect):
    expect.text(pcopy["mid open seen"], "loaders 1 held, 0 waiting, index 1 waiting",
                "premise: CREATE UNIQUE INDEX queued while 1 of 2 loaders held the table and the other had not asked (#2187)")


def test_parallel_copy_finishes_when_a_unique_index_queues_between_two_loaders(pcopy, expect):
    expect.text(pcopy["mid open"], "no error (5000) | no error (CREATE INDEX) | 5000 | valid t | leak 0",
                "parallel_copy with 2 workers finishes when CREATE UNIQUE INDEX queues between its loaders' locks, "
                "and the index builds after it (#2187)")


def test_parallel_copy_premise_index_queued_between_four_loaders(pcopy, expect):
    expect.text(pcopy["mid open 4 seen"], "loaders 1 held, 0 waiting, index 1 waiting",
                "premise: CREATE INDEX queued while 1 of 4 loaders held the table and the others had not asked (#2187)")


def test_parallel_copy_finishes_when_an_index_queues_between_four_loaders(pcopy, expect):
    expect.text(pcopy["mid open 4"], "no error (5000) | no error (CREATE INDEX) | 5000 | valid t | leak 0",
                "parallel_copy with 4 workers finishes when CREATE INDEX queues between its loaders' locks, "
                "and the index builds after it (#2187)")


def test_parallel_copy_fails_when_a_loader_exits_before_it_opens_the_table(pcopy, expect):
    expect.text(pcopy["gone"],
                "XX000 pgcolumnar.parallel_copy worker 1 failed: loader exited without reporting a result | no hint "
                "| 0 | leak 0",
                "a loader terminated before it opens the table fails the load instead of hanging its sibling (#2187)")


def test_parallel_copy_a_loader_prepared_before_the_cancel(pcopy, expect):
    expect.text(pcopy["cancel seen"], "prepared 1, loaders waiting on a row 1",
                "before the cancel, one loader had prepared and the other waited on a locked row (#2187)")


def test_parallel_copy_cancelled_load_leaves_no_prepared_transaction(pcopy, expect):
    expect.text(pcopy["cancel"], "57014 canceling statement due to statement timeout | same session 0 | after 0",
                "a cancelled parallel_copy leaves no prepared transaction for the caller's next statement (#2187)")


def test_parallel_copy_refuses_an_after_row_trigger_with_two_workers(pcopy, expect):
    expect.text(pcopy["trigger after"], _want_trigger("t_tga", "t_tga_k"),
                "parallel_copy refuses a single table with an AFTER INSERT row trigger and 2 workers with 0A000, "
                "not a deadlock (#2187)")


def test_parallel_copy_refuses_a_before_row_trigger_with_two_workers(pcopy, expect):
    expect.text(pcopy["trigger before"], _want_trigger("t_tgb", "t_tgb_k"),
                "parallel_copy refuses a single table with a BEFORE INSERT row trigger and 2 workers with 0A000, "
                "not a deadlock (#2187)")


def test_parallel_copy_refuses_a_statement_trigger_with_four_workers(pcopy, expect):
    expect.text(pcopy["trigger stmt"], _want_trigger("t_tgs", "t_tgs_k"),
                "parallel_copy refuses a single table with an AFTER INSERT statement trigger and 4 workers with 0A000, "
                "not a hang (#2187)")


def test_parallel_copy_refuses_a_missing_file_for_a_trigger_table_before_opening_it(pcopy, expect):
    expect.text(pcopy["trigger missing"], _want_trigger("t_tga", "t_tga_k"),
                "parallel_copy refuses a missing file for a single table with an INSERT row trigger and 2 workers "
                "with 0A000, before it opens the file (#2252)")


def test_parallel_copy_gives_a_missing_file_for_a_trigger_table_with_one_worker_58P01(pcopy, expect):
    expect.text(pcopy["trigger missing 1"],
                f'58P01 could not open file "{pcopy["missing path"]}" for reading: No such file or directory | no hint',
                "control: parallel_copy gives a missing file for a single table with an INSERT row trigger and 1 worker "
                "58P01 (#2252)")


def test_parallel_copy_refuses_a_trigger_that_writes_a_fresh_columnar_table(pcopy, expect):
    expect.text(pcopy["trigger fresh"], f"{_want_trigger('t_tgn', 't_tgn_k')} | 0 0 | leak 0",
                "parallel_copy refuses a single table whose AFTER INSERT row trigger writes a fresh columnar table "
                "with no index, 2 workers, with 0A000, not a hang (#2187)")

def test_parallel_copy_trigger_refusals_load_and_write_nothing(pcopy, expect):
    expect.text(pcopy["trigger empty"], "0 0 0 | 0 | leak 0",
                "the trigger refusals load nothing, write nothing through the trigger and leave no prepared "
                "transaction (#2187)")


def test_parallel_copy_refuses_a_trigger_created_after_its_check(pcopy, expect):
    expect.text(pcopy["trigger late"],
                '0A000 pgcolumnar.parallel_copy worker N failed: pgcolumnar.parallel_copy cannot load "t_tgl" '
                'with more than one worker, because it has trigger "t_tgl_k" on INSERT '
                '| Load it with workers => 1, or with COPY. | 0 0',
                "parallel_copy refuses 2 workers when an INSERT trigger appears after its check, with the hint (#2187)")


def test_parallel_copy_still_loads_a_trigger_table_with_one_worker(pcopy, expect):
    expect.text(pcopy["trigger one"], "no error (5000) | 5000",
                "control: parallel_copy with 1 worker still loads a single table with an INSERT trigger, "
                "and the trigger runs (#2187)")


def test_parallel_copy_still_loads_a_disabled_trigger_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["trigger disabled"], "no error (5000) | 5000",
                "control: parallel_copy with 2 workers still loads a single table whose INSERT trigger is disabled (#2187)")


def test_parallel_copy_still_loads_a_foreign_key_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["trigger fk"], "no error (5000) | 5000",
                "control: parallel_copy with 2 workers still loads a single table with a foreign key (#2187)")


def test_parallel_copy_still_loads_an_update_trigger_table_with_two_workers(pcopy, expect):
    expect.text(pcopy["trigger update"], "no error (5000) | 5000",
                "control: parallel_copy with 2 workers still loads a single table with an UPDATE-only trigger (#2187)")


def test_parallel_copy_refuses_a_temporal_primary_key_table_with_two_workers(pcopy, expect):
    """A temporal primary key's index is both unique and exclusion (#2200). WITHOUT
    OVERLAPS arrived in PostgreSQL 18, so the test declines before it, as the shell
    records a SKIP under the same name."""
    major = pcopy["major"]
    if not isinstance(major, int):
        # An unreadable major fails the test rather than being taken for an old one.
        expect.text(f"unreadable server major [{major}]", "a server major to gate on",
                    "parallel_copy refuses a single table with a temporal primary key (unique and exclusion) "
                    "and 2 workers with 0A000 and the hint, and loads nothing (#2200)")
        return
    if major < 18:
        expect.cannot_run(
            "UNSUPPORTED_MAJOR",
            f"WITHOUT OVERLAPS arrived in PostgreSQL 18; this server is {major}",
            name="parallel_copy refuses a single table with a temporal primary key (unique and exclusion) "
                 "and 2 workers with 0A000 and the hint, and loads nothing (#2200)")
        return
    expect.text(pcopy["temporal pk"], f"{_want_unique('t_utp')} | 0 rows",
                "parallel_copy refuses a single table with a temporal primary key (unique and exclusion) "
                "and 2 workers with 0A000 and the hint, and loads nothing (#2200)")


# ---- #2092: a load into a table with a projection --------------------------------

def test_parallel_copy_into_a_table_with_a_projection_fills_the_projection(pcopy, expect):
    """#2092 asked whether parallel_copy shares the import functions' crash: they wrote
    a projection at statement end with no active snapshot. It does not: on main's code,
    too, both loads fill the projection and no backend dies. The test keeps that true.

    The 2-worker case fills its projection first. A projection that holds no rows yet
    is #2161's case, tested below."""
    expect.text(f"{pcopy['projection']} | leak {pcopy['projection leak']} | survived {pcopy['projection up']}",
                "w1:5000/5000/5000 w2:5000/6000/6000 | leak 0 | survived 1",
                "parallel_copy into a table with a projection fills the projection, leaves no prepared transaction"
                " and keeps the server up (#2092)")


# ---- #2183: a lock the caller holds ------------------------------------------------

@pytest.mark.parametrize("key,want,name", [
    ("lk ael", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds AccessExclusiveLock on "t_lkc"',
     "parallel_copy after LOCK TABLE IN ACCESS EXCLUSIVE MODE in the same transaction is refused with 55000,"
     " not waited on (#2183)"),
    ("lk trunc", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds AccessExclusiveLock on "t_lkc"',
     "parallel_copy after TRUNCATE in the same transaction is refused with 55000, not waited on (#2183)"),
    ("lk share", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_lkc"',
     "parallel_copy after LOCK TABLE IN SHARE MODE in the same transaction is refused with 55000, not waited on"
     " (#2183)"),
    ("lk rowex", "none|5000",
     "parallel_copy after LOCK TABLE IN ROW EXCLUSIVE MODE in the same transaction still loads (#2183)"),
    ("lk other", "none|5000",
     "parallel_copy while the transaction holds ACCESS EXCLUSIVE on another table still loads (#2183)"),
    ("lk part", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds AccessExclusiveLock on "t_lkp_p2"',
     "parallel_copy into a partitioned table after LOCK TABLE on one partition IN ACCESS EXCLUSIVE MODE is"
     " refused with 55000 (#2183)")])
def test_parallel_copy_a_lock_the_caller_holds_is_refused_not_waited_on(pcopy, expect, key, want, name):
    """#2183: the coordinator and the loaders take ROW EXCLUSIVE on the target, and the
    loaders on the partitions they route to, in their own transactions, outside the
    caller's lock group; the caller waits for them on a latch. A caller holding a lock
    that conflicts with ROW EXCLUSIVE (LOCK TABLE, TRUNCATE, SHARE) waited until
    statement_timeout; it is now refused with 55000, by SQLSTATE and message. A lock
    ROW EXCLUSIVE does not conflict with still loads."""
    expect.text(pcopy[key], want, name)


@pytest.mark.parametrize("key,want,name", [
    ("lk order unique", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_lko"',
     "parallel_copy into a primary-key table under the caller's SHARE lock gets the lock refusal (55000) before the"
     " unique-index refusal (#2183)"),
    ("lk order acl", "42501|permission denied for table t_lko",
     "parallel_copy gives a caller without INSERT that holds SHARE on the table 42501 before the lock refusal"
     " (#2183)")])
def test_parallel_copy_refusal_order_with_a_lock_the_caller_holds(pcopy, expect, key, want, name):
    """#2183 with #2080: parallel_copy refuses a caller without INSERT (42501) first, then
    a lock the caller holds (55000), then a unique index with more than one worker
    (0A000). The unique-index hint says "workers => 1", which would only lead a caller
    holding SHARE to the lock refusal, so that refusal comes first."""
    expect.text(pcopy[key], want, name)


def test_parallel_copy_lock_refusal_before_the_trigger_refusal(pcopy, expect):
    """#2187 with #2183: a caller holding SHARE on a table with an INSERT trigger gets the
    lock refusal (55000), whose cause holds for every worker count, not the trigger's."""
    expect.text(pcopy["lk order trigger"],
                '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_lkt"',
                "parallel_copy into a table with an INSERT trigger under the caller's SHARE lock gets the lock refusal"
                " (55000) before the trigger refusal (#2187)")


def test_parallel_copy_unique_refusal_before_the_trigger_refusal(pcopy, expect):
    """#2187 with #2080: a primary-key table with an INSERT trigger gets the unique-index
    refusal; the trigger refusal comes after it."""
    expect.text(pcopy["order trigger unique"], _want_unique("t_tgpk"),
                "parallel_copy into a primary-key table with an INSERT trigger gets the unique-index refusal before"
                " the trigger refusal (#2187)")


@pytest.mark.parametrize("key,want,name", [
    ("lk sue", "none|5000",
     "parallel_copy after LOCK TABLE IN SHARE UPDATE EXCLUSIVE MODE in the same transaction still loads (#2183)"),
    ("lk excl", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ExclusiveLock on "t_lkc"',
     "parallel_copy after LOCK TABLE IN EXCLUSIVE MODE in the same transaction is refused with 55000, naming"
     " ExclusiveLock (#2183)"),
    ("lk sre", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareRowExclusiveLock on "t_lkc"',
     "parallel_copy after LOCK TABLE IN SHARE ROW EXCLUSIVE MODE in the same transaction is refused with 55000,"
     " naming ShareRowExclusiveLock (#2183)"),
    ("lk only parent", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_lkp"',
     "parallel_copy into a partitioned table after LOCK TABLE ONLY the parent IN SHARE MODE is refused with 55000,"
     " naming the parent (#2183)"),
    ("lk only mid", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds AccessExclusiveLock on "t_lk2_a"',
     "parallel_copy into a two-level partitioned table after LOCK TABLE ONLY the mid level IN ACCESS EXCLUSIVE MODE is"
     " refused with 55000, naming it (#2183)"),
    ("lk deep leaf", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_lk2_a1"',
     "parallel_copy into a two-level partitioned table after LOCK TABLE on a second-level leaf IN SHARE MODE is"
     " refused with 55000, naming it (#2183)")])
def test_parallel_copy_lock_modes_and_partition_depth(pcopy, expect, key, want, name):
    """#2183, #2212 review: the rest of PostgreSQL's conflict table for ROW EXCLUSIVE
    (SHARE UPDATE EXCLUSIVE still loads; EXCLUSIVE and SHARE ROW EXCLUSIVE are refused,
    each naming its mode), and the partition tree in depth (ONLY the parent, ONLY a
    partitioned mid level, a second-level leaf)."""
    expect.text(pcopy[key], want, name)


def test_parallel_copy_a_refused_load_loads_nothing(pcopy, expect):
    expect.text(pcopy["lk after"], "10000 rows, 0 partitioned rows, 0 prepared",
                "parallel_copy refused for a lock the caller holds loads nothing and leaves no prepared transaction"
                " (#2183)")


# ---- #2211: the caller's own write to the target -----------------------------------

def test_parallel_copy_own_write_premise(pcopy, expect):
    expect.text(pcopy["ownw premise"], "0/1",
                "premise: the table written in the #2211 checks has no storage row before them, and the table with"
                " one committed row has one")


@pytest.mark.parametrize("key,want,name", [
    ("ownw single", '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_ownw"',
     "parallel_copy after an INSERT into the same table in the same transaction is refused with 55000, not waited"
     " on (#2211)"),
    ("ownw one worker", '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_ownw"',
     "parallel_copy with workers => 1 after an INSERT into the same table in the same transaction is refused with"
     " 55000 (#2211)"),
    ("ownw committed row",
     '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_ownw1"',
     "parallel_copy after an INSERT into a table that already has a committed row is refused with 55000 (#2211)"),
    ("ownw partition",
     '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_ownp_p0"',
     "parallel_copy into a partitioned table after an INSERT that reached one partition is refused with 55000,"
     " naming the partition (#2211)")])
def test_parallel_copy_the_callers_own_write_is_refused_not_waited_on(pcopy, expect, key, want, name):
    """#2211: the first writer of a columnar storage holds a transaction-scoped advisory
    lock on it (PGCOLUMNAR_LOCKCLASS_STORAGE_ROW) to transaction end, taken on every
    flush. After an INSERT into the target, or into one of its partitions, in the
    caller's transaction, the coordinator or a loader waited on that lock in its own
    transaction while the caller waited on them on a latch, until statement_timeout.
    It is now refused with 55000, by SQLSTATE and message naming the written relation."""
    expect.text(pcopy[key], want, name)


def test_parallel_copy_refused_after_its_own_write_loads_nothing(pcopy, expect):
    """#2211: the refused loads were rolled back with the caller's INSERT, and leave no
    committed storage row for the table that had none: the coordinator used to create
    and commit one once the caller's rollback released the lock."""
    expect.text(pcopy["ownw after"], "0 rows, 1 rows, 0 partitioned rows, 0 storage rows, 0 prepared",
                "parallel_copy refused after the transaction's own INSERT loads nothing and leaves no prepared"
                " transaction and no storage row (#2211)")


@pytest.mark.parametrize("key,name", [
    ("ownw other", "parallel_copy after an INSERT into another columnar table in the same transaction still loads"
     " (#2211)"),
    ("ownw none", "parallel_copy in a transaction that wrote nothing still loads (#2211)"),
    ("ownw none partitioned",
     "parallel_copy into a partitioned table in a transaction that wrote nothing still loads (#2211)")])
def test_parallel_copy_without_a_write_to_the_target_still_loads(pcopy, expect, key, name):
    """#2211: only the target's own storage lock is refused. A write to another table, or
    none, still loads all 5000 rows inside a transaction block."""
    expect.text(pcopy[key], "none|5000", name)


def test_parallel_copy_own_write_refusal_names_the_last_partition_and_its_detail(pcopy, expect):
    """#2211, #2214 review: S4 writes the first partition, so a check of only the first
    columnar member passed it. A write that reaches the last partition is refused naming
    it, and the DETAIL names the same partition, not the target."""
    expect.text(pcopy["ownw last partition"],
                '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_ownp_p3"|The write'
                ' holds the lock that serializes the first writers of "t_ownp_p3" until this transaction ends, and the'
                ' background workers take that lock in their own transactions, so they would wait for this transaction'
                ' to end.',
                "parallel_copy into a partitioned table after an INSERT that reached its last partition is refused"
                " with 55000, naming that partition in the message and the DETAIL (#2211)")


@pytest.mark.parametrize("key,want,name", [
    ("ownw later partition",
     '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_ownp_p2"',
     "parallel_copy into a partitioned table after a direct INSERT into a later partition is refused with 55000,"
     " naming it (#2211)"),
    ("ownw deep leaf", '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_lk2_a2"',
     "parallel_copy into a two-level partitioned table after an INSERT that reached a second-level leaf is refused"
     " with 55000, naming the leaf (#2211)"),
    ("ownw order unique", '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_ownu"',
     "parallel_copy into a primary-key table after the caller's own INSERT with 2 workers gets the #2211 refusal"
     " (55000) before the unique-index refusal (#2211)"),
    ("ownw order lock",
     '55000|pgcolumnar.parallel_copy cannot run while this transaction holds AccessExclusiveLock on "t_ownw"',
     "parallel_copy after LOCK TABLE IN ACCESS EXCLUSIVE MODE and an INSERT into the same table gets the #2183 lock"
     " refusal first (#2211)")])
def test_parallel_copy_own_write_refusal_covers_the_tree_and_keeps_its_order(pcopy, expect, key, want, name):
    """#2211, #2214 review: a direct write to a later partition and a write reaching a
    second-level leaf are refused naming that relation. The #2211 refusal comes after
    #2183's lock refusal and before #2080's unique-index refusal."""
    expect.text(pcopy[key], want, name)


# ---- #2161: 2 or more workers into a projection that holds no rows yet --------------

@pytest.mark.parametrize("key,want,name", [
    ("ep w1", "5000|5000|5000|projection = table",
     "parallel_copy with 1 worker into a table whose projection holds no rows yet loads every row and fills the"
     " projection (#2161)"),
    ("ep w2", "5000|5000|5000|projection = table",
     "parallel_copy with 2 workers into a table whose projection holds no rows yet loads every row and fills the"
     " projection, not 57014 (#2161)"),
    ("ep w4", "5000|5000|5000|projection = table",
     "parallel_copy with 4 workers into a table whose projection holds no rows yet loads every row and fills the"
     " projection, not 57014 (#2161)"),
    ("ep w2 rows", "5000|6000|6000|projection = table",
     "parallel_copy with 2 workers into a table whose projection already holds rows loads every row and fills the"
     " projection (#2161)"),
    ("ep w2 none", "5000|5000|no projection",
     "parallel_copy with 2 workers into a table with no projection loads every row (#2161)")])
def test_parallel_copy_into_an_empty_projection_loads_every_row(pcopy, expect, key, want, name):
    """#2161: a projection's flush records the projection's own storage row, and a
    projection that holds no rows yet has none. The first loader to flush it created
    the row under the storage-row lock, and its PREPARE TRANSACTION kept the lock; the
    next loader waited for it while the coordinator waited for that loader, so 2 or
    more workers ran until statement_timeout. The coordinator now pre-creates each
    projection's row. The table, the projection's row count and its content must all
    match the file. 1 worker, a projection that already holds rows, and no projection
    are the controls."""
    expect.text(pcopy[key], want, name)


def test_parallel_copy_records_the_empty_projections_storage_row_as_one_worker_does(pcopy, expect):
    """#2161: the row the coordinator pre-creates for a projection must be the one a
    1-worker load records: the table's own, with the table's stripe_row_limit (1000
    here, not the default), and the same format version and vector length."""
    expect.text(pcopy["ep storage"], "own table|rgl 1000|format as 1 worker ; own table|rgl 1000|format as 1 worker",
                "parallel_copy with 2 and 4 workers records the empty projection's storage row as a 1-worker load"
                " does (#2161)")


def test_parallel_copy_into_an_empty_projection_leaves_nothing_behind(pcopy, expect):
    expect.text(pcopy["ep after"], "leak 0 | survived 1",
                "parallel_copy into an empty projection leaves no prepared transaction and keeps the server up"
                " (#2161)")


def test_parallel_copy_into_three_empty_projections_fills_each_one(pcopy, expect):
    """#2161, #2213 review: the coordinator creates EVERY projection's storage row. A
    mutant that stopped after the first passed every one-projection check; with three
    empty projections it waits until statement_timeout and its other two have no row."""
    expect.text(pcopy["ep three"], "5000|5000|pa 5000/own pb 5000/own pc 5000/own",
                "parallel_copy with 2 workers into a table with three empty projections fills every projection and"
                " records each one's storage row (#2161)")


def test_parallel_copy_truncated_projections_premise(pcopy, expect):
    expect.text(pcopy["ep truncate premise"], "before pa 100/own pb 100/own | after pa 0/none pb 0/none",
                "premise: TRUNCATE of a table whose two projections held rows leaves both projections without a"
                " storage row")


def test_parallel_copy_after_truncate_fills_both_projections(pcopy, expect):
    """#2161: TRUNCATE records each projection again under a new storage id with no
    storage row, a second way into the empty-projection state from an earlier, committed
    transaction. The coordinator must create both rows again, or 2 workers wait until
    statement_timeout (or, with the loader's refusal, fail with 55000)."""
    expect.text(pcopy["ep truncate"], "5000|5000|pa 5000/own pb 5000/own",
                "parallel_copy with 2 workers after TRUNCATE of a table whose two projections held rows fills both"
                " projections and records each one's storage row (#2161)")


def test_parallel_copy_storage_row_gone_during_the_load_premise(pcopy, expect):
    expect.text(pcopy["ep gone premise"], "held yes",
                "premise: both loaders waited at the gate while the projection's storage row was deleted")


def test_parallel_copy_storage_row_gone_during_the_load_fails_cleanly(pcopy, expect):
    """#2161, #2213 review: a loader that finds a storage row of its target absent would
    create it under the storage-row lock that PREPARE TRANSACTION keeps, and the load
    would wait until statement_timeout (57014). A loader now fails with 55000 and the
    coordinator rolls every range back. Since #2215 and #2229 no DDL can commit such a
    row during the load, so the test deletes it from the catalog."""
    expect.text(pcopy["ep gone"],
                'deleted 1 | 55000|pgcolumnar.parallel_copy worker N failed: storage N of "t_epr" has no storage row that was'
                " committed before the load started; a projection added during the load cannot be loaded in parallel,"
                " so run the load again | rows 0 | prepared 0",
                "parallel_copy fails with 55000, not 57014, when a storage row of the target is gone by the time the"
                " loaders reach it, and loads nothing (#2161)")


def test_parallel_copy_trigger_into_another_empty_columnar_table_still_loads(pcopy, expect):
    """#2161: the loader refuses an absent storage row of its target only. A trigger that
    writes another, empty, columnar table needs that table's row created, and with one
    worker the load must go through. (Two or more workers into such a trigger are refused
    before the load starts, by #2187's trigger refusal.)"""
    expect.text(pcopy["ep trigger"], "5000|5000|5000",
                "parallel_copy with 1 worker into a table whose trigger writes another empty columnar table still"
                " loads (#2161)")


def test_parallel_copy_own_write_refusal_before_the_trigger_refusal(pcopy, expect):
    """#2187 with #2211: the caller's own INSERT into a table with an INSERT trigger, then
    2 workers, gets the own-write refusal (55000), not the trigger refusal."""
    expect.text(pcopy["ownw order trigger"],
                '55000|pgcolumnar.parallel_copy cannot run after this transaction has written to "t_owntg"',
                "parallel_copy into a table with an INSERT trigger after the caller's own INSERT with 2 workers gets"
                " the #2211 refusal (55000) before the trigger refusal (#2187)")


# ---- #2187, the review of #2219 ---------------------------------------------------

def test_parallel_copy_dedup_under_a_fingerprint_lock_returns_its_timeout(pcopy, expect):
    """The caller waits for the coordinator after a cancel; with dedup the coordinator
    waited on the caller's lock on pgcolumnar.load_fingerprint with no end. Its SIGTERM
    now raises a cancel, so the wait ends and the load rolls back."""
    expect.text(pcopy["dedup lock"], "57014 canceling statement due to statement timeout | under 10 s | 0 rows | 0 prepared",
                "parallel_copy with dedup under the caller's ACCESS EXCLUSIVE lock on pgcolumnar.load_fingerprint returns"
                " its statement_timeout within 10 s, loads nothing and leaves no prepared transaction (#2187)")


def test_parallel_copy_coordinator_waiting_on_share_returns_its_timeout(pcopy, expect):
    expect.text(pcopy["share wait"], "57014 canceling statement due to statement timeout | under 5 s | 0 prepared",
                "parallel_copy whose coordinator waits on another session's SHARE lock returns its 2 s"
                " statement_timeout within 5 s, not when the lock is released (#2187)")


def test_parallel_copy_late_trigger_refusal_carries_its_detail(pcopy, expect):
    expect.text(pcopy["late trigger detail"],
                "0A000 | Each worker runs the trigger in its own prepared transaction, so writes the trigger makes can"
                " wait on another worker until the load is cancelled.",
                "the loaders' refusal of an INSERT trigger created after the caller's check carries its DETAIL to the"
                " caller (#2187)")


def test_parallel_copy_refuses_an_enable_always_trigger(pcopy, expect):
    expect.text(pcopy["trigger always"], _want_trigger("t_tgalw", "t_tgalw_k"),
                "parallel_copy refuses a single table with an ENABLE ALWAYS INSERT trigger and 2 workers with 0A000"
                " (#2187)")


def test_parallel_copy_still_loads_an_enable_replica_trigger_table(pcopy, expect):
    expect.text(pcopy["trigger replica"], "no error (5000) | 5000 | trigger rows added 0",
                "control: parallel_copy with 2 workers still loads a single table whose INSERT trigger is ENABLE"
                " REPLICA, and the trigger does not fire (#2187)")


def test_parallel_copy_hold_setting_is_superuser_only(pcopy, expect):
    expect.text(pcopy["hold guc"],
                '42501 permission denied to set parameter "pgcolumnar.parallel_copy_open_hold_ms" | no hint',
                "a role without superuser cannot set pgcolumnar.parallel_copy_open_hold_ms (#2187)")


def test_parallel_copy_one_lost_loader_keeps_the_wait_for_the_others(pcopy, expect):
    expect.text(pcopy["lost one of three"],
                "XX000 pgcolumnar.parallel_copy worker N failed: loader exited without reporting a result | no hint"
                " | no error (CREATE INDEX) | 0 | leak 0",
                "with 3 workers, one loader lost before it opens the table and a CREATE INDEX queued after the first,"
                " the load fails promptly instead of hanging (#2187)")


def test_parallel_copy_dedup_record_survives_a_cancel_after_commit(pcopy, expect):
    """The second review of #2219: a cancel that arrives after the rows commit must not
    stop the fingerprint record, or a dedup retry loads the file twice."""
    expect.text(pcopy["dedup retry"], "first 57014 | retry 0 with the skip NOTICE | 5000 rows | 0 prepared",
                "a dedup load cancelled after its rows commit still records the fingerprint: a retry of the same file"
                " returns 0 with the skip NOTICE and the table holds the file once (#2187)")


def test_parallel_copy_dedup_record_waits_for_the_callers_own_lock(pcopy, expect):
    """The third review of #2219: the caller holds SHARE on pgcolumnar.load_fingerprint.
    It must return near its timeout, and the fingerprint is recorded after its
    ROLLBACK frees the lock."""
    expect.text(pcopy["record caller lock"],
                "57014 canceling statement due to statement timeout | under 8 s | 5000 rows | 1 fingerprint | 0 prepared",
                "a dedup load whose caller holds SHARE on pgcolumnar.load_fingerprint returns its statement_timeout"
                " within 8 s and records the fingerprint once the caller's ROLLBACK frees the lock (#2187)")


def test_parallel_copy_dedup_record_waits_out_a_long_lock(pcopy, expect):
    expect.text(pcopy["record other lock"],
                "57014 canceling statement due to statement timeout | under 6 s | 1 fingerprint | retry skipped | 5000 rows",
                "a dedup load cancelled while another session holds load_fingerprint for 16 s returns within 6 s,"
                " records the fingerprint when the lock frees, and its retry is skipped (#2187)")
# ---- #2229: the caller takes the workers' lock, and waits in the lock manager -------

def test_parallel_copy_share_holder_cycle_gets_40p01(pcopy, expect):
    """Another session holds SHARE on the target, then waits for a lock the caller
    holds. The coordinator waited for it in the lock manager and the caller for the
    coordinator on a latch, which the deadlock detector cannot see; both waited until
    statement_timeout. The caller now waits for the session itself."""
    expect.text(pcopy["2229 cycle share"], "one side 40P01, the other committed | under 5 s | consistent | 0 prepared",
                "a session holding SHARE on the target (LOCK TABLE) that then waits for a lock the parallel_copy"
                " caller holds gets 40P01 on one side within 5 s, not a wait until statement_timeout, and both"
                " tables stay consistent (#2229)")


def test_parallel_copy_create_index_cycle_gets_40p01(pcopy, expect):
    expect.text(pcopy["2229 cycle index"], "one side 40P01, the other committed | under 5 s | consistent | 0 prepared",
                "a session in CREATE INDEX on the target that then waits for a lock the parallel_copy caller holds"
                " gets 40P01 on one side within 5 s, not a wait until statement_timeout, and both tables stay"
                " consistent (#2229)")


@pytest.mark.parametrize("key,name", [
    ("2229 lock_timeout",
     "the caller's lock_timeout of 1 s ends a parallel_copy that waits for another session's SHARE on the target"
     " with 55P03 within 4 s (#2229)"),
    ("2229 lock_timeout partition",
     "the caller's lock_timeout of 1 s ends a parallel_copy that waits for another session's SHARE on a partition"
     " with 55P03 within 4 s (#2229)"),
], ids=["target", "partition"])
def test_parallel_copy_lock_timeout_bounds_the_wait(pcopy, expect, key, name):
    expect.text(pcopy[key], "55P03 canceling statement due to lock timeout | under 4 s | 0 rows | 0 prepared", name)


@pytest.mark.parametrize("key,name", [
    ("2229 early",
     "a parallel_copy waiting for another session's SHARE on the target waits in the lock manager, with no worker"
     " started, for a second (#2229)"),
    ("2229 early partition",
     "a parallel_copy waiting for another session's SHARE on a partition waits in the lock manager, with no"
     " worker started, for a second (#2229)"),
], ids=["target", "partition"])
def test_parallel_copy_waits_in_the_lock_manager_before_any_worker(pcopy, expect, key, name):
    expect.text(pcopy[key][0], "caller Lock:relation, workers 0", name)


@pytest.mark.parametrize("key,name", [
    ("2229 early",
     "control: a parallel_copy that only waits for another session's SHARE on the target, with no cycle, loads"
     " once the lock is released (#2229)"),
    ("2229 early partition",
     "control: a parallel_copy that only waits for another session's SHARE on a partition, with no cycle, loads"
     " once the lock is released (#2229)"),
], ids=["target", "partition"])
def test_parallel_copy_waits_for_a_share_holder_then_loads(pcopy, expect, key, name):
    expect.text(pcopy[key][1], "no error (5000) | 5000 rows | 0 prepared", name)


def test_parallel_copy_own_lock_refusal_before_the_wait(pcopy, expect):
    expect.text(pcopy["2229 refusal lock"],
                '55000 pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_dl" | under 3 s',
                "control: the caller's own SHARE on the target is refused (55000, #2183) at once while another session"
                " holds SHARE on it, not after waiting for that session (#2229)")


def test_parallel_copy_own_write_refusal_before_the_wait(pcopy, expect):
    expect.text(pcopy["2229 refusal write"],
                '55000 pgcolumnar.parallel_copy cannot run after this transaction has written to "t_dlp_1" | under 3 s',
                "control: the caller's own write to a partition is refused (55000, #2211) at once while another"
                " session holds SHARE on another partition, not after waiting for that session (#2229)")


def test_parallel_copy_index_queued_behind_the_callers_lock_does_not_hang_it(pcopy, expect):
    """The caller holds ROW EXCLUSIVE and CREATE INDEX queues behind it. On main the
    coordinator queued behind the index and the load waited until statement_timeout;
    the caller's wait on the workers' run locks closes the cycle the detector resolves."""
    expect.text(pcopy["2229 queue"],
                "no error (5000) | no error (CREATE INDEX) | 5000 | valid t | 0 prepared | under 8 s",
                "a parallel_copy whose caller holds ROW EXCLUSIVE on the target, with CREATE INDEX queued behind it,"
                " loads within 8 s instead of hanging behind the index, and the index builds after it (#2229)")


def test_parallel_copy_index_on_an_unreached_partition_does_not_hang_it(pcopy, expect):
    expect.text(pcopy["2229 partition index"], "no error (5000) | no error (CREATE INDEX) | 5000 | valid t | 0 prepared",
                "control: CREATE INDEX on a partition the loaders have not reached yet does not hang a parallel_copy"
                " that holds ROW EXCLUSIVE on it, and builds after the load (#2229)")


def test_parallel_copy_run_lock_waits_are_not_lock_contention(pcopy, expect):
    expect.text(pcopy["2229 run lock waits"], "no error (5000) | 5000 rows | 0 lock waits logged",
                "a parallel_copy under lock_timeout 1 ms, deadlock_timeout 1 ms and log_lock_waits on still loads,"
                " and logs no wait for its workers (#2229)")


@pytest.mark.parametrize("key,name", [
    ("2216 fk",
     "parallel_copy whose caller holds EXCLUSIVE on a table the target references gets 40P01 within 5 s, not a"
     " wait until statement_timeout (#2216, #2229)"),
    ("2216 trigger",
     "parallel_copy whose caller holds ACCESS EXCLUSIVE on a table its INSERT trigger writes gets 40P01 within"
     " 5 s, not a wait until statement_timeout (#2216, #2229)"),
    ("2216 sequence",
     "parallel_copy whose caller restarted the sequence its INSERT trigger calls gets 40P01 within 5 s, not a"
     " wait until statement_timeout (#2216, #2229)"),
    ("2216 fresh columnar",
     "parallel_copy whose caller wrote a fresh columnar table its INSERT trigger writes gets 40P01 within 5 s,"
     " not a wait until statement_timeout (#2216, #2229)"),
    ("2216 loader 1 row",
     "parallel_copy whose caller holds FOR UPDATE a referenced row only the second loader's rows reach gets 40P01"
     " within 5 s, not a wait until statement_timeout (#2216, #2229)"),
], ids=["foreign-key", "trigger", "sequence", "fresh-columnar", "second-loader-row"])
def test_parallel_copy_own_lock_on_a_reached_table_gets_40p01(pcopy, expect, key, name):
    """#2216: the loader waits for the caller in the lock manager, the caller for the
    loader's run lock: a cycle of lock waits, so one side gets 40P01."""
    expect.text(pcopy[key], "40P01 | under 5 s | 0 rows | 0 prepared", name)


def test_parallel_copy_reached_lock_40p01_fk2_names_the_lock(pcopy, expect):
    """#2216 is answered by 40P01, not by a refusal: its DETAIL is the deadlock
    report, which names the lock the loader waits for. With 2 workers either side
    can be the victim; both DETAILs name the loader's wait."""
    expect.text(pcopy["2216 names fk2"], "names RowShareLock on t_dfk_ref | 40P01",
                "the 40P01 of a 2-worker parallel_copy whose caller holds EXCLUSIVE on the table the target references"
                " names a loader's RowShareLock on that table in its DETAIL, whichever side is the victim (#2216)")


def test_parallel_copy_reached_lock_40p01_fk2_retry(pcopy, expect):
    """The caller keeps its lock to transaction end: a retry after ROLLBACK TO
    SAVEPOINT fails the same way, and a load after ROLLBACK loads (#2216)."""
    expect.text(pcopy["2216 retry fk2"], DK_RETRY_WANT,
                "a 2-worker parallel_copy whose caller holds EXCLUSIVE on the table the target references gets 40P01"
                " again after ROLLBACK TO SAVEPOINT, and loads after ROLLBACK (#2216)")


def test_parallel_copy_reached_lock_40p01_fk1_names_the_lock(pcopy, expect):
    """The loader is made the victim (the caller's deadlock_timeout is 3 s), so the
    DETAIL read is the one the caller relays."""
    expect.text(f"{pcopy['2216 names fk1']} | {pcopy['2216 msg fk1']}", "names RowShareLock on t_dfk_ref | 40P01 | pgcolumnar.parallel_copy worker N failed: deadlock detected",
                "the 40P01 of a 1-worker parallel_copy whose caller holds EXCLUSIVE on the table the target references"
                " names the loader's RowShareLock on that table in the DETAIL it relays from the loader (#2216)")


def test_parallel_copy_reached_lock_40p01_fk1_retry(pcopy, expect):
    expect.text(pcopy["2216 retry fk1"], DK_RETRY_WANT,
                "a 1-worker parallel_copy whose caller holds EXCLUSIVE on the table the target references gets 40P01"
                " again after ROLLBACK TO SAVEPOINT, and loads after ROLLBACK (#2216)")


def test_parallel_copy_reached_lock_40p01_trigger_names_the_lock(pcopy, expect):
    expect.text(f"{pcopy['2216 names tg']} | {pcopy['2216 msg tg']}", "names RowExclusiveLock on t_dtg_log | 40P01 | pgcolumnar.parallel_copy worker N failed: deadlock detected",
                "the 40P01 of a parallel_copy whose caller holds ACCESS EXCLUSIVE on the table its INSERT trigger writes"
                " names the loader's RowExclusiveLock on that table in the DETAIL it relays from the loader (#2216)")


def test_parallel_copy_reached_lock_40p01_trigger_retry(pcopy, expect):
    expect.text(pcopy["2216 retry tg"], DK_RETRY_WANT,
                "a parallel_copy whose caller holds ACCESS EXCLUSIVE on the table its INSERT trigger writes gets 40P01"
                " again after ROLLBACK TO SAVEPOINT, and loads after ROLLBACK (#2216)")


def test_parallel_copy_reached_lock_40p01_sequence_names_the_lock(pcopy, expect):
    expect.text(f"{pcopy['2216 names sq']} | {pcopy['2216 msg sq']}", "names RowExclusiveLock on t_dsq_seq | 40P01 | pgcolumnar.parallel_copy worker N failed: deadlock detected",
                "the 40P01 of a parallel_copy whose caller restarted the sequence its INSERT trigger calls names the"
                " loader's RowExclusiveLock on that sequence in the DETAIL it relays from the loader (#2216)")


def test_parallel_copy_reached_lock_40p01_sequence_retry(pcopy, expect):
    expect.text(pcopy["2216 retry sq"], DK_RETRY_WANT,
                "a parallel_copy whose caller restarted the sequence its INSERT trigger calls gets 40P01 again after"
                " ROLLBACK TO SAVEPOINT, and loads after ROLLBACK (#2216)")


def test_parallel_copy_reached_lock_40p01_fresh_columnar_names_the_lock(pcopy, expect):
    expect.text(f"{pcopy['2216 names cw']} | {pcopy['2216 msg cw']}", "names ExclusiveLock on the storage of t_dcw_log | 40P01 | pgcolumnar.parallel_copy worker N failed: deadlock detected",
                "the 40P01 of a parallel_copy whose caller wrote the fresh columnar table its INSERT trigger writes"
                " names the loader's wait for that table's storage-row lock in the DETAIL it relays from the loader (#2216)")


def test_parallel_copy_reached_lock_40p01_fresh_columnar_retry(pcopy, expect):
    expect.text(pcopy["2216 retry cw"], DK_RETRY_WANT,
                "a parallel_copy whose caller wrote the fresh columnar table its INSERT trigger writes gets 40P01 again"
                " after ROLLBACK TO SAVEPOINT, and loads after ROLLBACK (#2216)")


def test_parallel_copy_fresh_target_cycle_never_gives_xx000(pcopy, expect):
    """The review of #2244: a cycle through the coordinator's storage-row step picks
    the caller or the coordinator; the coordinator's error used to reach the caller as
    XX000 "coordinator exited without reporting a result"."""
    expect.text(pcopy["2229 fresh runs"], "ok ok ok",
                "a cycle through the coordinator's storage-row step on a fresh target gives 40P01 on one side in each"
                " of 3 runs, never XX000, and both tables stay consistent (#2229)")


def test_parallel_copy_a_coordinator_victim_reports_40p01(pcopy, expect):
    expect.text(pcopy["2229 fresh coordinator"],
                "B 40P01 pgcolumnar.parallel_copy failed: deadlock detected | A committed | under 5 s | consistent"
                " | 0 prepared",
                "when the coordinator is the victim of that cycle (deadlock_timeout 5 s in both sessions), the caller"
                " reports its 40P01, not XX000 (#2229)")


def test_parallel_copy_callers_storage_lock_gives_40p01(pcopy, expect):
    expect.text(pcopy["2229 storage lock"], "40P01 | under 5 s | 0 rows | 0 prepared",
                "parallel_copy into a fresh target whose caller holds ACCESS EXCLUSIVE on pgcolumnar.storage gets"
                " 40P01 within 5 s, not XX000 (#2229)")


# ---- #2189: every range keeps the file's newline style -----------------------------

def test_parallel_copy_newline_premise_marker_files(pcopy, expect):
    """Heap COPY refuses each mark file, and its \\.\\r\\n line is the split offset the
    single-table refusal checks name."""
    m = "22P04|end-of-copy marker does not match previous newline style|0 rows|0 prepared"
    expect.text(pcopy["2189 premise mark"], f"{m} @1 ; {m} @2 ; {m} @3",
                "#2189 premise: heap COPY refuses mark2, mark3 and mark4 with 22P04 'end-of-copy marker does not"
                " match previous newline style', and the marker line is split offset 1 of 2, 2 of 3 and 3 of 4")


def test_parallel_copy_newline_premise_lf_to_crlf_files(pcopy, expect):
    m = "22P04|literal carriage return found in data|0 rows|0 prepared"
    expect.text(pcopy["2189 premise lfcr"], f"{m} @1 ; {m} @2 ; {m} @3",
                "#2189 premise: heap COPY refuses lfcr2, lfcr3 and lfcr4 with 22P04 'literal carriage return found"
                " in data', and the first CRLF line is split offset 1 of 2, 2 of 3 and 3 of 4")


def test_parallel_copy_newline_premise_crlf_to_lf_files(pcopy, expect):
    m = "22P04|literal newline found in data|0 rows|0 prepared"
    expect.text(pcopy["2189 premise crlf"], f"{m} @1 ; {m} @2 ; {m} @3",
                "#2189 premise: heap COPY refuses crlf2, crlf3 and crlf4 with 22P04 'literal newline found in data',"
                " and the first LF line is split offset 1 of 2, 2 of 3 and 3 of 4")


def test_parallel_copy_newline_premise_control_markers(pcopy, expect):
    expect.text(pcopy["2189 premise crmark midmark"], "1 2 3 none none none",
                "#2189 premise: the \\.\\r\\n line of crmark2, crmark3 and crmark4 is split offset 1 of 2, 2 of 3"
                " and 3 of 4, and midmark's \\.\\n line is no split offset for 2, 3 or 4 workers")


def test_parallel_copy_newline_premise_control_rows(pcopy, expect):
    expect.text(pcopy["2189 premise heap rows"],
                "4000 rows 4000 rows 4000 rows 1233 rows 2000 rows 2500 rows 2500 rows",
                "#2189 premise: heap COPY loads 4000 rows from lf, crall, esc, 1233 from midmark, and 2000, 2500 and"
                " 2500 from crmark2, crmark3 and crmark4")


NL_REFUSED = (
    ("2189 mark2 single", "#2189 \\.\\r\\n at the start of range 1 of 2 in an LF file / single table: refused with"
     " heap COPY's SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 mark3 single", "#2189 \\.\\r\\n at the start of range 2 of 3 in an LF file / single table: refused with"
     " heap COPY's SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 mark4 single", "#2189 \\.\\r\\n at the start of range 3 of 4 in an LF file / single table: refused with"
     " heap COPY's SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 mark2 part", "#2189 \\.\\r\\n in an LF file, 2 workers / partitioned: refused with heap COPY's SQLSTATE"
     " and message, 0 rows, no prepared transaction"),
    ("2189 mark3 part", "#2189 \\.\\r\\n in an LF file, 3 workers / partitioned: refused with heap COPY's SQLSTATE"
     " and message, 0 rows, no prepared transaction"),
    ("2189 mark4 part", "#2189 \\.\\r\\n in an LF file, 4 workers / partitioned: refused with heap COPY's SQLSTATE"
     " and message, 0 rows, no prepared transaction"),
    ("2189 lfcr2 single", "#2189 LF to CRLF at the start of range 1 of 2 / single table: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 lfcr3 single", "#2189 LF to CRLF at the start of range 2 of 3 / single table: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 lfcr4 single", "#2189 LF to CRLF at the start of range 3 of 4 / single table: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 lfcr2 part", "#2189 LF to CRLF at the start of range 1 of 2 / partitioned: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 lfcr3 part", "#2189 LF to CRLF at the start of range 2 of 3 / partitioned: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 lfcr4 part", "#2189 LF to CRLF at the start of range 3 of 4 / partitioned: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 crlf2 single", "#2189 CRLF to LF at the start of range 1 of 2 / single table: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 crlf3 single", "#2189 CRLF to LF at the start of range 2 of 3 / single table: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 crlf4 single", "#2189 CRLF to LF at the start of range 3 of 4 / single table: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 crlf2 part", "#2189 CRLF to LF at the start of range 1 of 2 / partitioned: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 crlf3 part", "#2189 CRLF to LF at the start of range 2 of 3 / partitioned: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
    ("2189 crlf4 part", "#2189 CRLF to LF at the start of range 3 of 4 / partitioned: refused with heap COPY's"
     " SQLSTATE and message, 0 rows, no prepared transaction"),
)


@pytest.mark.parametrize("key,name", NL_REFUSED, ids=[k[5:].replace(" ", "-") for k, _ in NL_REFUSED])
def test_parallel_copy_a_newline_style_change_at_a_range_start_is_refused_as_copy_from_refuses_it(
        pcopy, expect, key, name):
    """#2189: a range that starts where the file's newline style changes, or with a
    \\.\\r\\n line in an LF file, is refused with heap COPY's SQLSTATE and message after
    "worker N failed: ", N being that range, and loads nothing. Before the fix each
    single-table and LF/CRLF load went through. The partitioned \\.\\r\\n loads were
    refused already: that splitter keeps the marker line at the end of a range."""
    expect.text(pcopy[key], "ok", name)


NL_CONTROLS = (
    ("2189 control lf single", "#2189 control: a consistent LF file / single table, 2, 3 and 4 workers: loads heap"
     " COPY's rows"),
    ("2189 control lf part", "#2189 control: a consistent LF file / partitioned, 2, 3 and 4 workers: loads heap"
     " COPY's rows"),
    ("2189 control crall single", "#2189 control: a consistent CRLF file / single table, 2, 3 and 4 workers: loads"
     " heap COPY's rows"),
    ("2189 control crall part", "#2189 control: a consistent CRLF file / partitioned, 2, 3 and 4 workers: loads heap"
     " COPY's rows"),
    ("2189 control crmark single", "#2189 control: \\.\\r\\n at a range start in a CRLF file / single table, 2, 3"
     " and 4 workers: loads heap COPY's rows"),
    ("2189 control midmark single", "#2189 control: \\.\\n in the middle of a range in an LF file / single table,"
     " 2, 3 and 4 workers: loads heap COPY's rows"),
    ("2189 control midmark part", "#2189 control: \\.\\n in the middle of a range in an LF file / partitioned, 2,"
     " 3 and 4 workers: loads heap COPY's rows"),
    ("2189 control esc single", "#2189 control: a CRLF file whose first record holds an escaped LF and ends in an escaped backslash / single table, 2,"
     " 3 and 4 workers: loads heap COPY's rows"),
    ("2189 control esc part", "#2189 control: a CRLF file whose first record holds an escaped LF and ends in an escaped backslash / partitioned, 2, 3"
     " and 4 workers: loads heap COPY's rows"),
)


@pytest.mark.parametrize("key,name", NL_CONTROLS, ids=[k[13:].replace(" ", "-") for k, _ in NL_CONTROLS])
def test_parallel_copy_a_consistent_newline_style_still_loads(pcopy, expect, key, name):
    """#2189 controls: a file that keeps one style loads with 2, 3 and 4 workers as heap
    COPY loads it, rows and values. That includes a CRLF file with \\.\\r\\n at a range
    start, \\.\\n in the middle of a range, and a CRLF file whose first record holds an
    escaped LF, which does not end the first line, and ends in an escaped backslash, an
    even run, so the CR after it does."""
    expect.text(pcopy[key], "2:ok 3:ok 4:ok", name)


# ---- #2189, review of #2221: the first-line scan, probe by probe -------------------

def test_parallel_copy_newline_probe_premise(pcopy, expect):
    """The probes depend on the 64 KiB scan read: the source defines it as 65536, and
    the bytes either side of offset 65536 are the CR and LF (p1, p2) or the backslash
    and CR (p4). Heap COPY refuses p1 and loads the others."""
    expect.text(pcopy["2189 probe premise"],
                "1 0d0a 0d0a 5c0d ; 22P04|literal newline found in data|0 rows|0 prepared ; "
                "40 rows 40 rows 40 rows 40 rows 41 rows",
                "#2189 premise: COLUMNAR_SPLIT_SCAN_CHUNK is 65536; p1 and p2 hold 0d 0a at bytes 65535-65536 and"
                " p4 5c 0d; heap COPY refuses p1 with 22P04 'literal newline found in data' and loads 40 rows from"
                " p2, p3, p4, p5b and 41 from p5")


NL_PROBES = (
    ("2189 probe p1 single", "#2189 probe P1, a CRLF first line longer than one 64 KiB scan read, then LF lines /"
     " single table, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p1 part", "#2189 probe P1, a CRLF first line longer than one 64 KiB scan read, then LF lines /"
     " partitioned, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p2 single", "#2189 probe P2, the first line's CR ends one 64 KiB scan read and its LF starts the"
     " next, a CRLF file / single table, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p2 part", "#2189 probe P2, the first line's CR ends one 64 KiB scan read and its LF starts the"
     " next, a CRLF file / partitioned, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p3 single", "#2189 probe P3, an escaped CR on the first line of an LF file / single table, 2, 3"
     " and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p3 part", "#2189 probe P3, an escaped CR on the first line of an LF file / partitioned, 2, 3 and"
     " 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p4 single", "#2189 probe P4, a backslash ending one 64 KiB scan read escapes a CR starting the"
     " next, an LF file / single table, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p4 part", "#2189 probe P4, a backslash ending one 64 KiB scan read escapes a CR starting the"
     " next, an LF file / partitioned, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p5 single", "#2189 probe P5, a CRLF file whose first line is empty / single table of one text"
     " column, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p5b single", "#2189 probe P5b, a CRLF file whose first byte is a backslash escaping a CR / single"
     " table, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
    ("2189 probe p5b part", "#2189 probe P5b, a CRLF file whose first byte is a backslash escaping a CR /"
     " partitioned, 2, 3 and 4 workers: heap COPY's outcome, message and rows"),
)


@pytest.mark.parametrize("key,name", NL_PROBES, ids=[k[11:].replace(" ", "-") for k, _ in NL_PROBES])
def test_parallel_copy_newline_probe_matches_heap_copy(pcopy, expect, key, name):
    """#2189, review of #2221: five mutants of the first-line scan passed every other
    check (one 64 KiB read only, the CR flag or the escape flag reset per read, a
    backslash that does not escape a CR, a scan that starts at byte 1). Each probe
    file tells one apart: the load must give heap COPY's outcome, its message after
    "worker N failed: ", and its rows, with 2, 3 and 4 workers."""
    expect.text(pcopy[key], "2:ok 3:ok 4:ok", name)


# ---- #2215: projection DDL in the caller's transaction ---------------------------

def test_parallel_copy_projection_ddl_premise(pcopy, expect):
    expect.text(pcopy["2215 premise"], "1000 1/0",
                "#2215 premise: t_dpx has a committed projection holding its 1000 rows, and t_rbx a declared"
                " projection with no storage, which rebuild_projections materializes")


@pytest.mark.parametrize("key,want,name", [
    ("2215 add", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_apx2"',
     "parallel_copy after add_projection in the same transaction is refused with 55000, not loaded past the"
     " uncommitted projection (#2215)"),
    ("2215 add one", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_apx1"',
     "parallel_copy with workers => 1 after add_projection in the same transaction is refused with 55000 (#2215)"),
    ("2215 drop",
     '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareRowExclusiveLock on "t_dpx"',
     "parallel_copy after drop_projection in the same transaction is refused with 55000, not loaded into the"
     " storage being dropped (#2215)"),
    ("2215 rebuild", '55000|pgcolumnar.parallel_copy cannot run while this transaction holds ShareLock on "t_rbx"',
     "parallel_copy after rebuild_projections materialized a projection in the same transaction is refused with"
     " 55000 (#2215)")], ids=["add", "add-one-worker", "drop", "rebuild"])
def test_parallel_copy_after_projection_ddl_in_the_same_transaction_is_refused(pcopy, expect, key, want, name):
    """#2215: add_projection and drop_projection now hold SHARE and SHARE ROW EXCLUSIVE
    to transaction end, so #2183's own-lock refusal stops a parallel_copy after either,
    at any worker count. Before, the load went through, and its loaders, in their own
    transactions, wrote past the uncommitted projection or into the storage being
    dropped. rebuild_projections calls add_projection, so it is refused the same way."""
    expect.text(pcopy[key], want, name)


def test_parallel_copy_refused_after_projection_ddl_names_it_in_the_hint(pcopy, expect):
    expect.text(pcopy["2215 hint"],
                "Run it in a transaction that does not hold that lock, for example before the LOCK TABLE, TRUNCATE,"
                " pgcolumnar.add_projection or pgcolumnar.drop_projection, or after COMMIT.",
                "parallel_copy refused after add_projection gives a HINT that names add_projection and"
                " drop_projection (#2215)")


def test_parallel_copy_refused_after_projection_ddl_loads_nothing(pcopy, expect):
    expect.text(pcopy["2215 after"], "0 rows, t_dpx 1000/1000, 0 prepared",
                "parallel_copy refused after projection DDL loads nothing, leaves t_dpx's projection whole and no"
                " prepared transaction (#2215)")


def test_parallel_copy_issue_sequence_answers_the_same_with_projection_scans_on_and_off(pcopy, expect):
    """#2215's own sequence with the refusal's way out. Before the fix the load went
    through in the loaders' own transactions, ROLLBACK TO did not undo it, the COPY
    added a second copy of the file, and the projection held only the COPY's rows, so
    the projection scan answered 500 where the table holds 1000."""
    expect.text(pcopy["2215 sequence"], "55000|plan 1|table 5000|projection 5000|on 500|off 500",
                "add_projection then parallel_copy then COPY in one transaction: the load is refused, and the"
                " projection holds every row and answers as the table does with projection scans on and off"
                " (#2215)")


def test_parallel_copy_into_a_committed_projection_answers_the_same_with_projection_scans_on_and_off(pcopy, expect):
    expect.text(pcopy["2215 control"], "none|5000|plan 1|table 5000|projection 5000|on 500|off 500",
                "parallel_copy into a table whose projection was committed before the load fills the projection,"
                " and answers as the table does with projection scans on and off (#2215)")
# ---- #2188: the caller's client_encoding, and characters that hold 0x5C ------------

def test_parallel_copy_encoding_premise_sjis_and_big5(pcopy, expect):
    """#2188 premise: the scratch databases have the encodings the checks need, and heap
    COPY under SJIS and BIG5 reads 83 5c and a5 5c as one character each, so the
    newline after the next backslash is data."""
    expect.text(pcopy["2188 premise sjis big5"],
                "UTF8 SQL_ASCII 2000 rows 2000 rows 6131e382bd0a62 6132e382bd 2000 rows 6131e58a9f0a62"
                " 2000 rows 6131e382bd",
                "#2188 premise: the scratch databases are UTF8 and SQL_ASCII; under client_encoding SJIS heap COPY"
                " loads 2000 rows from sjis and from sjisbs and stores sjis row 1 as 61 31 e3 82 bd 0a 62 and row 2"
                " as 61 32 e3 82 bd; under BIG5 2000 rows from big5, row 1 61 31 e5 8a 9f 0a 62; under SJIS 2000"
                " rows from sjistk, row 1 61 31 e3 82 bd")


def test_parallel_copy_encoding_premise_first_line_and_chunk_files(pcopy, expect):
    expect.text(pcopy["2188 premise eol chunk"], "2000 rows 61e382bd0d 9363 rows 835c5c0a 4000 rows 835c5c0d0a",
                "#2188 premise: under client_encoding SJIS heap COPY loads 2000 rows from sjiseol and stores row 1"
                " as 61 e3 82 bd 0d; 9363 rows from chunknl, whose bytes 65535-65538 are 83 5c 5c 0a, and 4000 from"
                " chunkcr, whose bytes 65535-65539 are 83 5c 5c 0d 0a")


def test_parallel_copy_encoding_premise_gb18030_and_gbk(pcopy, expect):
    expect.text(pcopy["2188 premise gb18030 gbk"], "2000 rows 61c280e4b9977a0a62 61e5958a7a0a79 2000 rows 61e4b9977a0a62",
                "#2188 premise: under client_encoding GB18030 heap COPY loads 2000 rows from gb18030 and stores row 1"
                " as 61 c2 80 e4 b9 97 7a 0a 62 and row 2 as 61 e5 95 8a 7a 0a 79; under GBK 2000 rows from gbk, row 1"
                " 61 e4 b9 97 7a 0a 62")


ENC_LOADS = (
    ("2188 gb18030 single", "2:ok 3:ok 4:ok", "#2188 GB18030, a four-byte character next to a two-byte character"
     " whose second byte is 0x5C, then a byte and an escaped newline / single table, 2, 3 and 4 workers: heap"
     " COPY's outcome, rows and content"),
    ("2188 gb18030 part", "2:ok 3:ok 4:ok", "#2188 GB18030, a four-byte character next to a two-byte character"
     " whose second byte is 0x5C, then a byte and an escaped newline / partitioned, 2, 3 and 4 workers: heap"
     " COPY's outcome, rows and content"),
    ("2188 gbk single", "2:ok 3:ok 4:ok", "#2188 GBK, a two-byte character whose second byte is 0x5C, then a byte"
     " and an escaped newline / single table, 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
    ("2188 gbk part", "2:ok 3:ok 4:ok", "#2188 GBK, a two-byte character whose second byte is 0x5C, then a byte"
     " and an escaped newline / partitioned, 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
    ("2188 sjis single", "2:ok 3:ok 4:ok", "#2188 SJIS, a two-byte character whose second byte is 0x5C before an"
     " escaped newline, and a backslash before such a character / single table, 2, 3 and 4 workers: heap COPY's"
     " outcome, rows and content"),
    ("2188 sjis part", "2:ok 3:ok 4:ok", "#2188 SJIS, a two-byte character whose second byte is 0x5C before an"
     " escaped newline, and a backslash before such a character / partitioned, 2, 3 and 4 workers: heap COPY's"
     " outcome, rows and content"),
    ("2188 big5 single", "2:ok 3:ok 4:ok", "#2188 BIG5, a two-byte character whose second byte is 0x5C before an"
     " escaped newline, and a backslash before such a character / single table, 2, 3 and 4 workers: heap COPY's"
     " outcome, rows and content"),
    ("2188 big5 part", "2:ok 3:ok 4:ok", "#2188 BIG5, a two-byte character whose second byte is 0x5C before an"
     " escaped newline, and a backslash before such a character / partitioned, 2, 3 and 4 workers: heap COPY's"
     " outcome, rows and content"),
    ("2188 sjistk part", "2:ok 3:ok 4:ok", "#2188 SJIS, a two-byte character whose second byte is 0x5C right"
     " before the TAB that ends the field before the key / partitioned, 2, 3 and 4 workers: heap COPY's outcome,"
     " rows and content"),
    ("2188 sjisbs single", "2:ok 3:ok 4:ok", "#2188 SJIS, a backslash before a two-byte character whose second"
     " byte is 0x5C, right before every newline / single table, 2, 3 and 4 workers: heap COPY's outcome, rows and"
     " content"),
    ("2188 sjiseol single", "2:ok 3:ok 4:ok", "#2188 SJIS, the first line's two-byte character whose second byte"
     " is 0x5C before an escaped CR, in an LF file / single table, 2, 3 and 4 workers: heap COPY's outcome, rows"
     " and content"),
    ("2188 sjiseol part", "2:ok 3:ok 4:ok", "#2188 SJIS, the first line's two-byte character whose second byte"
     " is 0x5C before an escaped CR, in an LF file / partitioned, 2, 3 and 4 workers: heap COPY's outcome, rows"
     " and content"),
    ("2188 chunknl single", "2:ok", "#2188 SJIS, a two-byte character split across two 64 KiB scan reads, before"
     " an escaped newline / single table, 2 workers: heap COPY's outcome, rows and content"),
    ("2188 chunkcr single", "2:ok 3:ok 4:ok", "#2188 SJIS, the first line's two-byte character split across two"
     " 64 KiB scan reads, before an escaped CR, in an LF file / single table, 2, 3 and 4 workers: heap COPY's"
     " outcome, rows and content"),
)


@pytest.mark.parametrize("key,want,name", ENC_LOADS, ids=[k[5:].replace(" ", "-") for k, _, _ in ENC_LOADS])
def test_parallel_copy_a_character_that_holds_0x5c_is_not_a_backslash(pcopy, expect, key, want, name):
    """#2188: under SJIS and BIG5 the second byte of a character can be 0x5c. The
    splitters, the first-line scan and the loaders must read it as COPY FROM does,
    part of a character and not a backslash, so the load gives heap COPY's outcome,
    rows and row hash. chunknl and chunkcr put the character across the edge of the
    first 64 KiB scan read."""
    expect.text(pcopy[key], want, name)


def test_parallel_copy_split_offsets_step_over_characters_that_hold_0x5c(pcopy, expect):
    """#2188: file_split_offsets reads the file in the session's client_encoding, so it
    cuts only where a record starts, and a backslash before a character that ends in
    0x5c does not hide every newline (no empty range)."""
    expect.text(pcopy["2188 cuts"], "2:ok 3:ok 4:ok ; 2:ok 3:ok 4:ok ; 2:ok 3:ok 4:ok",
                "#2188 SJIS and BIG5: file_split_offsets cuts sjis, sjisbs and big5 only at record starts, with no"
                " range empty, for 2, 3 and 4 workers")


def test_parallel_copy_encoding_premise_database_default(pcopy, expect):
    expect.text(pcopy["2188 premise default sjis"], "SJIS 2000 rows 636166c3a931",
                "#2188 premise: with the database's default client_encoding set to SJIS a new session's is SJIS,"
                " and heap COPY under the caller's UTF8 loads 2000 rows from utf8txt and stores row 1 as 63 61 66"
                " c3 a9 31")


ENC_DEFAULT = (
    ("2188 default sjis single", "#2188 the database's default client_encoding SJIS and the caller's UTF8, UTF8"
     " text / single table, 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
    ("2188 default sjis part", "#2188 the database's default client_encoding SJIS and the caller's UTF8, UTF8"
     " text / partitioned, 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
)


@pytest.mark.parametrize("key,name", ENC_DEFAULT, ids=[k[18:] for k, _ in ENC_DEFAULT])
def test_parallel_copy_loaders_read_the_callers_client_encoding(pcopy, expect, key, name):
    """#2188: the loaders read the file in the caller's client_encoding, not in their
    own, which is the database's default (SJIS here), so they store the text the
    caller's COPY FROM stores."""
    expect.text(pcopy[key], "2:ok 3:ok 4:ok", name)


def test_parallel_copy_encoding_premise_controls(pcopy, expect):
    expect.text(pcopy["2188 premise controls"], "2000 rows 61c3a90a62 2000 rows 61c3a90a62 2000 rows 61830a62",
                "#2188 premise: heap COPY loads 2000 rows each from latin1 under LATIN1, utf8 under UTF8 and, in the"
                " SQL_ASCII database, ascii under SJIS, storing row 1 as 61 c3 a9 0a 62, 61 c3 a9 0a 62 and 61 83"
                " 0a 62")


ENC_CONTROLS = (
    ("2188 control latin1 single", "#2188 control: LATIN1, a high-bit byte before an escaped newline / single"
     " table, 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
    ("2188 control latin1 part", "#2188 control: LATIN1, a high-bit byte before an escaped newline / partitioned,"
     " 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
    ("2188 control utf8 single", "#2188 control: UTF8, a two-byte character before an escaped newline / single"
     " table, 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
    ("2188 control utf8 part", "#2188 control: UTF8, a two-byte character before an escaped newline /"
     " partitioned, 2, 3 and 4 workers: heap COPY's outcome, rows and content"),
    ("2188 control ascii single", "#2188 control: a SQL_ASCII database under client_encoding SJIS, 83 5c before a"
     " newline, which COPY reads as an escaped newline / single table, 2, 3 and 4 workers: heap COPY's outcome,"
     " rows and content"),
    ("2188 control ascii part", "#2188 control: a SQL_ASCII database under client_encoding SJIS, 83 5c before a"
     " newline, which COPY reads as an escaped newline / partitioned, 2, 3 and 4 workers: heap COPY's outcome,"
     " rows and content"),
)


@pytest.mark.parametrize("key,name", ENC_CONTROLS, ids=[k[13:].replace(" ", "-") for k, _ in ENC_CONTROLS])
def test_parallel_copy_a_backslash_after_a_high_bit_byte_still_escapes_where_copy_says_so(pcopy, expect, key, name):
    """#2188 controls: where 0x5c after a high-bit byte IS a backslash -- LATIN1, UTF8,
    and SJIS in a SQL_ASCII database, which core does not convert -- the load still
    gives heap COPY's outcome, rows and row hash."""
    expect.text(pcopy[key], "2:ok 3:ok 4:ok", name)


# ---- #2222: a row core COPY refuses before it reads a value ----------------------
# The fixture and the shell list the files. Each refusal is compared with heap COPY in
# the UTF8 database with 1, 2 and 4 workers: outcome, message (without "worker N
# failed: "), rows, prepared transactions and row hash.

def test_parallel_copy_malformed_row_premise(pcopy, expect):
    """#2222 premise: heap COPY refuses each file, with the SQLSTATE the check names."""
    expect.text(pcopy["2222 premise"],
                f"22P04 22P04 22P04 22021 22021 22021 22021 22P04 {pcopy['2222 eodgk want']} UTF8 3132003030",
                "#2222 premise: heap COPY in a UTF8 database refuses bseol, extragk and eodkey with 22P04, mbraw,"
                " mbsplit, nulpre and nulkey with 22021, toofew with 22P04, and eodgk with 22P02 on PG 17 and older"
                " and 22P04 on PG 18 and newer; the database is UTF8 and nulkey's row 1200 is 31 32 00 30 30")


MALFORMED = (
    ("2222 bseol", "#2222 a record that runs on into the next line and so has an extra field, its key unreadable"
     " / partitioned, 1, 2 and 4 workers: heap COPY's outcome, message, rows and content"),
    ("2222 extragk", "#2222 an extra field and a key that is not a number / partitioned, 1, 2 and 4 workers:"
     " heap COPY's outcome, message, rows and content"),
    ("2222 eodkey", "#2222 an end-of-data marker inside the key / partitioned, 1, 2 and 4 workers: heap COPY's"
     " outcome, message, rows and content"),
    ("2222 mbraw", "#2222 a raw byte that is not UTF-8 inside the key / partitioned, 1, 2 and 4 workers: heap"
     " COPY's outcome, message, rows and content"),
    ("2222 mbsplit", "#2222 a hex escape then a raw byte that is not UTF-8 in the key / partitioned, 1, 2 and 4"
     " workers: heap COPY's outcome, message, rows and content"),
    ("2222 nulpre", "#2222 a raw NUL in the field before the key / partitioned, 1, 2 and 4 workers: heap COPY's"
     " outcome, message, rows and content"),
    ("2222 nulkey", "#2222 a raw NUL inside the key, before which the key is out of order / partitioned, 1, 2 and"
     " 4 workers: heap COPY's outcome, message, rows and content"),
    ("2222 toofew", "#2222 a row with too few fields to reach the key / partitioned, 1, 2 and 4 workers: heap"
     " COPY's outcome, message, rows and content"),
    ("2222 eodgk", "#2222 an end-of-data marker then LF after the last field, the key not a number / partitioned,"
     " 1, 2 and 4 workers: heap COPY's outcome, message, rows and content"),
)


@pytest.mark.parametrize("key,name", MALFORMED, ids=[k[5:] for k, _ in MALFORMED])
def test_parallel_copy_malformed_row_gets_copys_error(pcopy, expect, key, name):
    """#2222: a row core COPY refuses before it reads a value is refused with core's
    SQLSTATE and message, as heap COPY refuses the file."""
    expect.text(pcopy[key], "1:ok 2:ok 4:ok", name)


def test_parallel_copy_malformed_row_controls_premise(pcopy, expect):
    """#2222 premise: heap COPY loads each control file, storing row 0 as the shape says."""
    expect.text(pcopy["2222 premise controls"], pcopy["2222 premise controls want"],
                "#2222 premise: heap COPY loads cesctab, cbsdot, ccont, clatin1 (under LATIN1) and cplain 2000 rows"
                " each, storing row 0's txt as 61 09 62, 61 5c 2e 62, 61 0a 62, 63 61 66 c3 a9 and 78; on ceodlf and"
                " ceodcrlf it loads on PG 17 and older and refuses with 22P04 on PG 18 and newer")


MALFORMED_CONTROLS = (
    ("2222 cesctab", "#2222 control: an escaped TAB in the field after the key, on a row out of order /"
     " partitioned, 1 worker: the splitter reads the key and refuses the order (22000)"),
    ("2222 cbsdot", "#2222 control: an escaped backslash before a dot, on a row out of order / partitioned, 1"
     " worker: the splitter reads the key and refuses the order (22000)"),
    ("2222 ccont", "#2222 control: a record over two lines, out of order / partitioned, 1 worker: the splitter"
     " reads the key and refuses the order (22000)"),
    ("2222 clatin1", "#2222 control: a byte valid in the caller's LATIN1 but not in the UTF8 database, on a row"
     " out of order / partitioned, 1 worker: the splitter reads the key and refuses the order (22000)"),
    ("2222 cgen", "#2222 control: a stored generated column, which COPY skips, and a row out of order /"
     " partitioned, 1 worker: the splitter reads the key and refuses the order (22000)"),
    ("2222 cdrop", "#2222 control: a dropped column, which COPY skips, and a row out of order / partitioned, 1"
     " worker: the splitter reads the key and refuses the order (22000)"),
)


@pytest.mark.parametrize("key,name", MALFORMED_CONTROLS, ids=[k[5:] for k, _ in MALFORMED_CONTROLS])
def test_parallel_copy_row_copy_loads_is_not_left_for_core(pcopy, expect, key, name):
    """#2222 controls: a row COPY loads keeps going through the splitter, which reads
    its key and refuses the out-of-order row (22000). A row left for core by mistake
    would load instead."""
    expect.text(pcopy[key], MAL_SORTED, name)


def test_parallel_copy_eod_marker_after_last_field_follows_the_major(pcopy, expect):
    """#2222 control: \\. then LF after the last field. PG 17 and older end the line
    there and load the row, so the splitter must read its key; PG 18 refuses it."""
    expect.text(pcopy["2222 ceodlf"], pcopy["2222 ceodlf want"],
                "#2222 control: an end-of-data marker then LF after the last field, on a row out of order /"
                " partitioned, 1 worker: on PG 17 and older, where COPY loads the row, the splitter reads the key"
                " and refuses the order (22000); on PG 18, COPY's 22P04")


def test_parallel_copy_eod_marker_crlf_after_last_field_follows_the_major(pcopy, expect):
    """#2222 control: \\. then CR LF after the last field, in a file with CRLF line ends.
    PG 17 and older end the line there and load the row; PG 18 refuses it."""
    expect.text(pcopy["2222 ceodcrlf"], pcopy["2222 ceodlf want"],
                "#2222 control: an end-of-data marker then CR LF after the last field, in a file with CRLF line"
                " ends, on a row out of order / partitioned, 1 worker: on PG 17 and older, where COPY loads the"
                " row, the splitter reads the key and refuses the order (22000); on PG 18, COPY's 22P04")


def test_parallel_copy_malformed_then_unsorted_premise(pcopy, expect):
    """#2222 premise: heap COPY refuses badunsorted.txt on row 1200, and row 1600 is 0 TAB x."""
    expect.text(pcopy["2222 badunsorted premise"], '22P04|missing data for column "txt" 300978',
                "#2222 premise: heap COPY refuses badunsorted.txt with 22P04 missing data for column txt (row 1200"
                " has no TAB); its row 1600 is 30 09 78")


def test_parallel_copy_sort_check_goes_on_after_a_row_left_for_core(pcopy, expect):
    """#2222 (review of #2259, mutant N4): a row left for its loader must not stop the
    sort check, so a later out-of-order row is still refused (22000) before any loader
    runs. With 4 workers a missing check made two loaders write one partition."""
    expect.text(pcopy["2222 badunsorted"], f"1:{MAL_SORTED} 2:{MAL_SORTED} 4:{MAL_SORTED}",
                "#2222 a row COPY refuses, then a row out of order / partitioned at 500, 1000 and 1500, 1, 2 and 4"
                " workers: the splitter still refuses the order (22000), 0 rows, no prepared transaction")


# ---- #2260: a key followed by \. and a line end, on PG 15 to 17 ------------------
# The fixture and the shell list the files. PG 15 to 17 end a line at an unescaped
# \. that a CR or LF follows; PG 18 refuses it anywhere but alone on its line, so
# these tests decline on 18 and later, as the shell records SKIPs under the same
# names. An unreadable major fails the test rather than being taken for a new one.

def _e2260_gate(pcopy, expect, name):
    """-> True when the test may run here; otherwise it has declined or failed."""
    major = pcopy["major"]
    if not isinstance(major, int):
        expect.text(f"unreadable server major [{major}]", "a server major to gate on", name)
        return False
    if major >= 18:
        expect.cannot_run(
            "UNSUPPORTED_MAJOR",
            f"PostgreSQL {major} refuses \\. anywhere but alone on its line; 15 to 17 end the line there",
            name=name)
        return False
    return True


def test_parallel_copy_eod_marker_after_key_premise(pcopy, expect):
    """#2260 premise: heap COPY loads the files whose line end matches and refuses the
    others, and reads \\N\\. as a NULL key; row 1200 of each file is as named."""
    name = ("#2260 premise: heap COPY loads eodlfk and eodcrlfk 2000 rows each, row a with id 1200, refuses"
            " eodcrk and eodlfcrlf with 22P04 end-of-copy marker does not match previous newline style, and"
            " loads eodnullk 2000 rows, row a with a NULL id; row 1200 of each file is the bytes named")
    if not _e2260_gate(pcopy, expect, name):
        return
    m = "22P04|end-of-copy marker does not match previous newline style"
    expect.text(pcopy["2260 premise"],
                f"loaded|2000 rows 1200 loaded|2000 rows 1200 {m} {m} loaded|2000 rows 1 6109313230305c2e0a"
                " 6109313230305c2e0d0a 6109313230305c2e0d0a 6109313230305c2e0a 61095c4e5c2e0a",
                "#2260 premise: heap COPY loads eodlfk and eodcrlfk 2000 rows each, row a with id 1200, refuses"
                " eodcrk and eodlfcrlf with 22P04 end-of-copy marker does not match previous newline style, and"
                " loads eodnullk 2000 rows, row a with a NULL id; row 1200 of each file is the bytes named")


EOD_AFTER_KEY = (
    ("2260 eodlfk", "#2260 an end-of-data marker then LF after the key, the last field / partitioned, 1, 2 and 4"
     " workers: heap COPY's outcome, message, rows and content"),
    ("2260 eodcrlfk", "#2260 an end-of-data marker then CR LF after the key, the last field, in a file with CRLF"
     " line ends / partitioned, 1, 2 and 4 workers: heap COPY's outcome, message, rows and content"),
    ("2260 eodcrk", "#2260 an end-of-data marker then CR LF after the key, in a file with LF line ends /"
     " partitioned, 1, 2 and 4 workers: heap COPY's outcome, message, rows and content"),
    ("2260 eodlfcrlf", "#2260 an end-of-data marker then LF after the key, in a file with CRLF line ends /"
     " partitioned, 1, 2 and 4 workers: heap COPY's outcome, message, rows and content"),
)


@pytest.mark.parametrize("key,name", EOD_AFTER_KEY, ids=[k[5:] for k, _ in EOD_AFTER_KEY])
def test_parallel_copy_eod_marker_after_key_reads_the_key_as_copy_does(pcopy, expect, key, name):
    """#2260: on PG 15 to 17 a key followed by \\. and a line end gives heap COPY's
    outcome, rows and row hash: the load where COPY loads, 22P04 where COPY refuses
    the line end. Before the fix the splitter read the key as 1200. (22P02)."""
    if not _e2260_gate(pcopy, expect, name):
        return
    expect.text(pcopy[key], "1:ok 2:ok 4:ok", name)


def test_parallel_copy_eod_marker_after_null_key_is_a_null_key(pcopy, expect):
    """#2260: \\N\\. then LF as the key is the NULL marker, as COPY reads it, so the
    loader refuses the row (23514). A key reader that ends the value at the \\. but
    steps over it reads \\N\\. as a value and refuses it with 22P02."""
    name = ("#2260 a NULL marker then an end-of-data marker and LF as the key / partitioned, 1, 2 and 4 workers:"
            " the key is NULL, as COPY reads it, and the loader refuses the row (23514), 0 rows, no prepared"
            " transaction")
    if not _e2260_gate(pcopy, expect, name):
        return
    w = '23514|no partition of relation "t_enc" found for row|0 rows|0 prepared'
    expect.text(pcopy["2260 eodnullk"], f"1:{w} 2:{w} 4:{w}",
                "#2260 a NULL marker then an end-of-data marker and LF as the key / partitioned, 1, 2 and 4"
                " workers: the key is NULL, as COPY reads it, and the loader refuses the row (23514), 0 rows, no"
                " prepared transaction")


def test_parallel_copy_eod_marker_after_key_out_of_order_is_refused(pcopy, expect):
    """#2260 control: a TAB 0\\. LF in place of row 1200. The splitter reads the key,
    0, and refuses the order (22000); a splitter that left every row with \\. then a
    line end for its loader would load the file instead."""
    name = ("#2260 control: an end-of-data marker then LF after the key, on a row out of order / partitioned, 1"
            " worker: the splitter reads the key, 0, and refuses the order (22000)")
    if not _e2260_gate(pcopy, expect, name):
        return
    expect.text(pcopy["2260 ceodk"], MAL_SORTED,
                "#2260 control: an end-of-data marker then LF after the key, on a row out of order / partitioned, 1"
                " worker: the splitter reads the key, 0, and refuses the order (22000)")

# ---- #2093: the documented slot figure is the smallest that loads -------------------
# Each page that covers parallel_copy gives the slot rule and a figure, "four workers
# need 7". The figure is read from every page. A private cluster then runs one slot
# short of it, where a four-worker load must fail to register a loader, and at the
# figure, where it must load. Measured by hand on PG15 to PG19: 6 fails, 7 loads
# (OffgridwithJD's review of #2159, mutant M10). The shared cluster is not restarted.
SLOT_PAGES = ("how-to.md", "user-guide.md", "sql-reference.md", "limitations.md", "best-practices.md")
_SLOT_RULE = "the worker count plus one, plus the slots"
_SLOT_FIG = re.compile(r"four workers need (\d+)")


def _slot_figure(page):
    """-> the page's four-worker figure, "no-rule" or "no-figure"."""
    t = " ".join((DOCS / page).read_text().split())
    if _SLOT_RULE not in t:
        return "no-rule"
    return ",".join(sorted(set(_SLOT_FIG.findall(t)))) or "no-figure"


# The caller reports the coordinator's error as "pgcolumnar.parallel_copy failed: ...".
_LOADER_REFUSAL = re.compile(r"pgcolumnar\.parallel_copy failed: could not register pgcolumnar parallel_copy loader [1-4] of 4")
_COORD_REFUSAL = "could not register pgcolumnar parallel_copy coordinator"


def _slots_load(cluster, path, slots):
    """-> rows a four-worker load returns at max_worker_processes = slots; "refused" for
    SQLSTATE 53000 with the loader message, "coordinator refused" for 53000 with the
    coordinator message, or "SQLSTATE nnnnn: message" for any other error. The text
    alone is pgcolumnar's own, so the SQLSTATE is matched too (#2204)."""
    if not str(slots).isdigit():
        return "no documented figure"
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute(f"ALTER SYSTEM SET max_worker_processes = {int(slots)}")
    cluster.stop()
    cluster.start()
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        now = c.execute("SHOW max_worker_processes").fetchone()[0]
        if now != str(slots):
            return f"max_worker_processes is [{now}], not {slots}"
        c.execute("TRUNCATE t_doc")
        try:
            return str(c.execute("SELECT pgcolumnar.parallel_copy('t_doc'::regclass, %s, 4)",
                                 (path,)).fetchone()[0])
        except psycopg.Error as e:
            msg = e.diag.message_primary or (str(e).splitlines() or ["?"])[0]
            if e.sqlstate == "53000" and _LOADER_REFUSAL.fullmatch(msg):
                return "refused"
            if e.sqlstate == "53000" and msg == _COORD_REFUSAL:
                return "coordinator refused"
            if e.sqlstate:
                return f"SQLSTATE {e.sqlstate}: {msg}"
            return query_error(msg)


def _conf_load(cluster, path, name, value, auto=False):
    """-> rows a four-worker load returns after a restart with name = value, or "SQLSTATE nnnnn".

    With auto, the load omits the worker count, so the function picks it."""
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        c.execute(f"ALTER SYSTEM SET {name} = {int(value)}")
        # cluster.stop() is an immediate shutdown. Without a checkpoint, recovery
        # replays the last load's four PREPAREs, and at max_prepared_transactions = 3
        # the server refuses to start ("maximum number of prepared transactions reached").
        c.execute("CHECKPOINT")
    cluster.stop()
    cluster.start()
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        now = c.execute(f"SHOW {name}").fetchone()[0]
        if now != str(value):
            return f"{name} is [{now}], not {value}"
        c.execute("TRUNCATE t_doc")
        try:
            sql = ("SELECT pgcolumnar.parallel_copy('t_doc'::regclass, %s)" if auto
                   else "SELECT pgcolumnar.parallel_copy('t_doc'::regclass, %s, 4)")
            return str(c.execute(sql, (path,)).fetchone()[0])
        except psycopg.Error as e:
            if e.sqlstate:
                return f"SQLSTATE {e.sqlstate}"
            return query_error((str(e).splitlines() or ["?"])[0])


_HOLD = re.compile(r"workers hold (\w+) slots?")
_WORDS = {"one": 1, "two": 2, "three": 3, "four": 4}


def _slot_sum(page):
    """-> "ok" when the page's figure is 4 + 1 + the slots it says the server holds."""
    t = " ".join((DOCS / page).read_text().split())
    m = _HOLD.search(t)
    if not m or m.group(1) not in _WORDS:
        return "no-hold"
    n, f = _WORDS[m.group(1)], _slot_figure(page)
    return "ok" if str(4 + 1 + n) == f else f"4+1+{n}!={f}"


_MPW_SENTENCE = "`max_parallel_workers` does not limit the load"
_AUTO_SENTENCE = "With `workers` omitted, the worker count is half of `max_parallel_workers`"
AUTO_PAGES = ("how-to.md", "sql-reference.md", "best-practices.md")
_PREP_RULE = re.compile(r"`max_prepared_transactions` (to )?at least the worker count")


def _prep_rule(page):
    """-> "at-least", "no-rule", or "not-named" for the page's max_prepared_transactions rule."""
    t = " ".join((DOCS / page).read_text().split())
    if "`max_prepared_transactions`" not in t:
        return "not-named"
    return "at-least" if _PREP_RULE.search(t) else "no-rule"


@pytest.fixture(scope="module")
def slot_loads(pgc_cluster):
    figs = {p: _slot_figure(p) for p in SLOT_PAGES}
    fig = figs["how-to.md"]
    r = {"figures": (" ".join(f"{p}:{v}" for p, v in figs.items()),
                     " ".join(f"{p}:{fig if fig.isdigit() else 'a-figure'}" for p in SLOT_PAGES))}
    if not fig.isdigit():
        r["coord"] = r["short"] = r["at"] = r["mpw"] = r["mpt4"] = r["mpt3"] = r["auto"] = "no documented figure"
        yield r
        return
    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-pcslots-"))
    work.chmod(0o777)
    datadir = work / "data"
    datadir.mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "pcslots", datadir, pick_port(44))
    try:
        cluster.initdb()
        cluster.start()
        path = str(work / "rows.txt")
        with open(path, "w") as fh:
            fh.writelines(f"{g}\tdoc_{g}\n" for g in range(1, 5001))
        os.chmod(path, 0o644)
        with psycopg.connect(cluster.dsn(), autocommit=True) as c:
            c.execute("ALTER SYSTEM SET max_prepared_transactions = 8")
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute("CREATE TABLE t_doc (id int, txt text) USING pgcolumnar")
        # No slot free at all: the server's own workers hold two (#2204).
        r["coord"] = _slots_load(cluster, path, 2)
        r["short"] = _slots_load(cluster, path, int(fig) - 1)
        r["at"] = _slots_load(cluster, path, int(fig))
        # max_worker_processes stays at the figure for the arms below.
        r["mpw"] = _conf_load(cluster, path, "max_parallel_workers", 0)
        # An auto load uses half of max_parallel_workers: four workers at 8 fit the
        # figure, five at 10 and eight at 16 do not.
        r["auto"] = " ".join(_conf_load(cluster, path, "max_parallel_workers", v, auto=True)
                             for v in (8, 10, 16))
        with psycopg.connect(cluster.dsn(), autocommit=True) as c:
            c.execute("ALTER SYSTEM RESET max_parallel_workers")
        r["mpt4"] = _conf_load(cluster, path, "max_prepared_transactions", 4)
        r["mpt3"] = _conf_load(cluster, path, "max_prepared_transactions", 3)
        yield r
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_every_parallel_copy_page_gives_the_same_slot_figure(slot_loads, expect):
    got, want = slot_loads["figures"]
    expect.text(got, want, "every page that covers parallel_copy gives the slot rule and the same four-worker figure")


# With no slot free at all, the coordinator is the worker that fails to register, and
# its message names the coordinator, not a loader. The server's own workers hold two
# slots (the pages' figure: 4 + 1 + 2 = 7), so at max_worker_processes = 2 none is left
# (#2204). The pages quote both messages.
REFUSAL_PAGES = ("best-practices.md", "limitations.md")


def _refusal_quotes(page):
    """-> "both", or which of the two messages and the SQLSTATE the page lacks."""
    t = " ".join((DOCS / page).read_text().split())
    lacks = [f"no-{m}" for m in ("coordinator", "loader")
             if f'"could not register pgcolumnar parallel_copy {m}' not in t]
    if "SQLSTATE 53000" not in t:
        lacks.append("no-53000")
    return ",".join(lacks) or "both"


def test_the_slot_refusal_pages_quote_both_messages(expect):
    expect.text(" ".join(f"{p}:{_refusal_quotes(p)}" for p in REFUSAL_PAGES),
                " ".join(f"{p}:both" for p in REFUSAL_PAGES),
                "the pages that quote the slot refusal quote the coordinator and the loader message"
                " with SQLSTATE 53000")


def test_four_workers_are_refused_for_the_coordinator_with_no_slot_free(slot_loads, expect):
    expect.text(slot_loads["coord"], "coordinator refused",
                "four workers are refused with SQLSTATE 53000 and the coordinator message at"
                " max_worker_processes = 2")


def test_four_workers_fail_one_slot_short_of_the_documented_figure(slot_loads, expect):
    expect.text(slot_loads["short"], "refused",
                "four workers fail to register a loader one slot short of the documented figure")


def test_four_workers_load_at_the_documented_figure(slot_loads, expect):
    expect.text(slot_loads["at"], "5000", "four workers load at the documented figure")


# best-practices.md says max_parallel_workers does not limit the load. Main said a load
# needs a slot in it, and a revert of the sentence stayed green (OffgridwithJD's mutant
# D2 on #2159). So read the sentence, and load at max_parallel_workers = 0.
def test_four_workers_load_at_max_parallel_workers_zero(slot_loads, expect):
    t = " ".join((DOCS / "best-practices.md").read_text().split())
    says = "says-so" if _MPW_SENTENCE in t else "no-sentence"
    expect.text(f"{says} {slot_loads['mpw']}", "says-so 5000",
                "best-practices.md says max_parallel_workers does not limit the load,"
                " and four workers load at max_parallel_workers = 0")


# The figure is the sum the pages give: four loaders, one coordinator, and the slots
# the server's own workers "hold". "hold one slot" with "need 7" adds up to 6, which is
# refused (OffgridwithJD's note on #2159).
def test_every_slot_figure_is_the_sum_the_page_gives(expect):
    expect.text(" ".join(f"{p}:{_slot_sum(p)}" for p in SLOT_PAGES),
                " ".join(f"{p}:ok" for p in SLOT_PAGES),
                "every page's four-worker figure is four loaders plus a coordinator plus the"
                " slots it says the server's workers hold")


# The pages say max_prepared_transactions must be at least the worker count. The guard
# is "max_prepared < workers" (src/columnar_parallel_copy.c). Every other check runs at
# 8, so "<=" stayed green (OffgridwithJD's note S1 on #2159).
def test_four_workers_load_at_max_prepared_transactions_four(slot_loads, expect):
    expect.text(slot_loads["mpt4"], "5000",
                "four workers load at max_prepared_transactions = 4, the worker count")


def test_four_workers_are_refused_at_max_prepared_transactions_three(slot_loads, expect):
    expect.text(slot_loads["mpt3"], "SQLSTATE 55000",
                "four workers are refused with SQLSTATE 55000 at max_prepared_transactions = 3")


# With workers omitted, the count is half of max_parallel_workers, so that setting does
# limit an auto load (OffgridwithJD's B1 on #2159 at 06fd1c10). The pages say so, and
# at the figure an auto load loads at 8 (four workers) and is refused at 10 and 16.
def test_an_auto_load_uses_half_of_max_parallel_workers(slot_loads, expect):
    says = " ".join(f"{p}:{'says-so' if _AUTO_SENTENCE in ' '.join((DOCS / p).read_text().split()) else 'no-sentence'}"
                    for p in AUTO_PAGES)
    expect.text(f"{says} | {slot_loads['auto']}",
                "how-to.md:says-so sql-reference.md:says-so best-practices.md:says-so"
                " | 5000 SQLSTATE 53000 SQLSTATE 53000",
                "the pages say an auto load uses half of max_parallel_workers, and it loads at 8"
                " and is refused at 10 and 16")


# Four pages say max_prepared_transactions must be "at least the worker count". Main said
# "above", and putting that back stayed green (OffgridwithJD's B2 on #2159 at 06fd1c10).
def test_every_page_says_at_least_the_worker_count_for_max_prepared_transactions(expect):
    expect.text(" ".join(f"{p}:{_prep_rule(p)}" for p in SLOT_PAGES),
                "how-to.md:at-least user-guide.md:at-least sql-reference.md:at-least"
                " limitations.md:at-least best-practices.md:not-named",
                "every page that states the max_prepared_transactions rule says at least the worker count")
