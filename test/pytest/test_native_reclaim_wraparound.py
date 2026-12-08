"""Physical reclaim (Phase F) across 2^31 transactions (#2445). The pytest twin of
`test/native_reclaim_wraparound.sh`, every check by the shell's name.

A freed byte range keeps the xid of the transaction that freed it, in
pgcolumnar.free_space.freed_xid. Reuse (PgColumnarAllocateFreeSpace) and end truncation
(PgColumnarTrailingFreeSpaceSafe) both require it to be behind the horizon. Before #2445 it
was the 32-bit xid, compared in circular order, and nothing froze it: after 2^31
transactions it read as being in the future, the range was never reused and a tail range
stopped end truncation for good. It is now the full 64-bit xid.

A PRIVATE CLUSTER, moved forward with pg_resetwal in two jumps. The ranges are freed at xid
~760. The first jump goes to 0x7D000000 (2^31 - 50M: less than 2^31 after the free, so the
rows written then stay visible), where every HEAP relation of every database is frozen,
template0 included, so no datfrozenxid is old enough to stop the server at the second jump.
The second goes to 0x80010000 (2^31 + 65536), more than 2^31 past the free. Both land on the
first xid of a commit-log page, which the server zeroes itself.

The columnar tables are not vacuumed: core's anti-wraparound autovacuum never picks them, as
their relfrozenxid is 0, which a premise asserts. The arms assert the healthy outcome and were
red before #2445. Truncating a tail freed on both sides of the jumps must log the newer free as
the standby conflict horizon, which a 32-bit circular maximum gets wrong. The controls free
ranges after the jumps, in the same cluster.

Then pg_resetwal -e 1 moves the cluster into epoch 1. A range freed there must record a value
of at least 2^32, and a 32-bit value written there by a build from before the 1.0-alpha5 tag
must be widened when read, or its range is reused while a snapshot older than its free is open.
"""
import pathlib
import re
import shutil
import tempfile
import time

import psycopg
import pytest

from pgc_vacuity import query_error

JUMP1 = "0x7D000000"
JUMP2 = "0x80010000"


def _one(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, *sqls):
    with psycopg.connect(dsn, autocommit=True) as conn:
        for sql in sqls:
            try:
                conn.execute(sql)
            except psycopg.Error as exc:
                print(f"-- step failed: {str(exc).splitlines()[0]}")


def _size(dsn, t):
    return int(_one(dsn, f"SELECT pg_relation_size('{t}')"))


def _ranges(dsn, t):
    return _one(dsn, "SELECT coalesce(string_agg(file_offset || '+' || byte_length || '@' || freed_xid, ' '"
                     " ORDER BY file_offset), 'none') FROM pgcolumnar.free_space"
                     f" WHERE storage_id = pgcolumnar.get_storage_id('{t}')")


def _table(dsn, t):
    _run(dsn, f"CREATE TABLE {t} (id int, v int, p text) USING pgcolumnar WITH (autovacuum_enabled = false)",
         f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000, chunk_group_row_limit => 1000)",
         f"INSERT INTO {t} SELECT g, -g, md5(g::text) FROM generate_series(1, 6000) g")


def _quiet(dsn):
    """Up to 60 s, until no other backend holds a snapshot (an autovacuum a jump forced)."""
    for _ in range(240):
        if _one(dsn, "SELECT count(*) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND "
                     "(backend_xmin IS NOT NULL OR backend_xid IS NOT NULL OR "
                     "backend_type = 'autovacuum worker')") == "0":
            return
        time.sleep(0.25)


def _reused(dsn, t, before_ranges, before_size, groups):
    now, size = _ranges(dsn, t), _size(dsn, t)
    if size == before_size and before_ranges not in now:
        return f"{groups}|yes"
    return f"{groups}|no (size {before_size} -> {size}, free ranges before: {before_ranges}, after: {now})"


def _truncated(dsn, t):
    before = _size(dsn, t)
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("SET pgcolumnar.enable_end_truncation = on")
        ret = conn.execute(f"SELECT pgcolumnar.truncate('{t}')").fetchone()[0]
    after = _size(dsn, t)
    return "yes" if ret > 0 and after < before else f"no (returned {ret}, size {before} -> {after})"


def _scenario(pgc_cluster, r):
    from pgc_cluster import Cluster, pick_port, _asroot

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-reclaim-wrap-"))
    work.chmod(0o777)
    c = None
    try:
        try:
            port = pick_port(28)
        except RuntimeError as exc:
            r["skip"] = f"no free port for the private cluster ({exc})"
            return
        (work / "d").mkdir()
        c = Cluster(pgc_cluster.pg_config, "reclaimwrap", work / "d", port)
        c.initdb()
        with open(work / "d" / "postgresql.conf", "a") as fh:
            fh.write("\nautovacuum=off\n")

        def restart_at(xid):
            _asroot(["pg_ctl", "-D", str(c.datadir), "-m", "fast", "-w", "stop"], c.bindir, c.datadir)
            c._started = False
            _asroot(["pg_resetwal", "-x", xid, "-D", str(c.datadir)], c.bindir, c.datadir)
            c.start()

        c.start()
        dsn = c.dsn()
        _run(dsn, "UPDATE pg_database SET datallowconn = true WHERE datname = 'template0'",
             "CREATE EXTENSION pgcolumnar")
        _table(dsn, "n")
        _run(dsn, "SELECT pgcolumnar.recluster('n', 'v')")
        _table(dsn, "t")
        _run(dsn, "DELETE FROM t WHERE id > 3000", "SELECT pgcolumnar.compact('t')")
        _table(dsn, "g")
        _run(dsn, "DELETE FROM g WHERE id > 3000", "SELECT pgcolumnar.compact('g')")
        _run(dsn, "CREATE TABLE hh (id int, v int, p text) WITH (autovacuum_enabled = false)",
             "INSERT INTO hh SELECT g, -g, md5(g::text) FROM generate_series(1, 6000) g",
             "DELETE FROM hh WHERE id % 2 = 0", "VACUUM hh")
        n_ranges, t_ranges = _ranges(dsn, "n"), _ranges(dsn, "t")
        r["freed"] = _one(dsn, "SELECT count(*) FILTER (WHERE storage_id = pgcolumnar.get_storage_id('n'))"
                               " || '|' || count(*) FILTER (WHERE storage_id = pgcolumnar.get_storage_id('t'))"
                               " FROM pgcolumnar.free_space")

        restart_at(JUMP1)
        for db in ("template0", "template1", "postgres"):
            ddsn = c.dsn(dbname=db)
            rels = _one(ddsn, "SELECT string_agg(c.oid::regclass::text, ', ') FROM pg_class c"
                              " JOIN pg_am a ON a.oid = c.relam"
                              " WHERE c.relkind IN ('r', 'm') AND a.amname = 'heap'")
            _run(ddsn, f"VACUUM (FREEZE) {rels}")
        restart_at(JUMP2)
        _quiet(dsn)

        r["relfrozenxid"] = _one(dsn, "SELECT string_agg(relfrozenxid::text, '|' ORDER BY relname)"
                                      " FROM pg_class WHERE relname IN ('n', 't')")
        r["past"] = _one(dsn, "SELECT (txid_current() - (SELECT max(freed_xid) FROM pgcolumnar.free_space)"
                              " > 2147483648)::text || '|' || (SELECT count(*) FROM n) || '|' ||"
                              " (SELECT count(*) FROM t)")
        r["kept"] = (f"{_ranges(dsn, 'n')}|{_ranges(dsn, 't')}", f"{n_ranges}|{t_ranges}")

        n_size = _size(dsn, "n")
        groups = _one(dsn, "SELECT pgcolumnar.recluster('n', 'id')")
        r["reuse"] = _reused(dsn, "n", n_ranges, n_size, groups)
        r["n rows"] = _one(dsn, "SELECT count(*) || '|' || sum(id) || '|' || sum(length(p)) FROM n")
        r["truncate"] = _truncated(dsn, "t")
        r["t rows"] = _one(dsn, "SELECT count(*) || '|' || sum(id) FROM t")

        _table(dsn, "c")
        _run(dsn, "SELECT pgcolumnar.recluster('c', 'v')")
        c_ranges = _ranges(dsn, "c")
        _quiet(dsn)
        c_size = _size(dsn, "c")
        groups = _one(dsn, "SELECT pgcolumnar.recluster('c', 'id')")
        r["control reuse"] = _reused(dsn, "c", c_ranges, c_size, groups)

        _table(dsn, "u")
        _run(dsn, "DELETE FROM u WHERE id > 3000", "SELECT pgcolumnar.compact('u')")
        _quiet(dsn)
        r["control truncate"] = _truncated(dsn, "u")

        hh_size = _size(dsn, "hh")
        _run(dsn, "INSERT INTO hh SELECT g, -g, md5(g::text) FROM generate_series(2, 6000, 2) g")
        hh_now = _size(dsn, "hh")
        r["heap"] = "yes" if hh_now == hh_size else f"no (size {hh_size} -> {hh_now})"

        # g's tail: the range freed before the jumps, and a second one freed above it now
        _run(dsn, "INSERT INTO g SELECT g, -g, md5(g::text) FROM generate_series(6001, 8000) g",
             "DELETE FROM g WHERE id > 6000", "SELECT pgcolumnar.compact('g')")
        _quiet(dsn)
        newest = _one(dsn, "SELECT (max(freed_xid) >> 32) || ':' || (max(freed_xid) & 4294967295) || '|' ||"
                           " count(*) FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('g')")
        node = _one(dsn, "SELECT pg_relation_filenode('g')")
        lsn0 = _one(dsn, "SELECT pg_current_wal_lsn()")
        g_trunc = _truncated(dsn, "g")
        lsn1 = _one(dsn, "SELECT pg_current_wal_lsn()")
        try:
            dump = _asroot(["pg_waldump", "-r", "Btree", "-s", lsn0, "-e", lsn1, "-p", str(c.datadir / "pg_wal")],
                           c.bindir, c.datadir, check=False)
        except OSError as exc:
            dump = f"pg_waldump failed: {exc}"
        horizons = [m.group(2) for line in dump.splitlines()
                    if "REUSE_PAGE" in line and re.search(rf"/{node}[;,]", line)
                    for m in [re.search(r"(latestRemovedXid|snapshotConflictHorizon:) (\d+:\d+)", line)] if m]
        want, _, nranges = newest.partition("|")
        r["g horizon"] = ("yes" if g_trunc == "yes" and nranges == "2" and horizons == [want] else
                          f"no (truncated: {g_trunc}, newest free|ranges: {newest}, logged horizons: {horizons or 'none'})")

        # ---- epoch 1 ----
        _asroot(["pg_ctl", "-D", str(c.datadir), "-m", "fast", "-w", "stop"], c.bindir, c.datadir)
        c._started = False
        _asroot(["pg_resetwal", "-e", "1", "-D", str(c.datadir)], c.bindir, c.datadir)
        c.start()
        _quiet(dsn)
        r["epoch"] = _one(dsn, "SELECT pg_current_xact_id()::text::bigint >> 32")

        _table(dsn, "e")
        _run(dsn, "SELECT pgcolumnar.recluster('e', 'v')")
        r["epoch free"] = _one(dsn, "SELECT count(*) || '|' || coalesce(bool_and(freed_xid >= 4294967296)::text, 'none')"
                                    " FROM pgcolumnar.free_space WHERE storage_id = pgcolumnar.get_storage_id('e')")

        def narrow(t):
            _run(dsn, "UPDATE pgcolumnar.free_space SET freed_xid = freed_xid % 4294967296"
                      f" WHERE storage_id = pgcolumnar.get_storage_id('{t}')")

        _table(dsn, "b2")
        _run(dsn, "SELECT pgcolumnar.recluster('b2', 'v')")
        narrow("b2")
        b2_ranges = _ranges(dsn, "b2")
        _quiet(dsn)
        b2_size = _size(dsn, "b2")
        groups = _one(dsn, "SELECT pgcolumnar.recluster('b2', 'id')")
        r["belt control"] = _reused(dsn, "b2", b2_ranges, b2_size, groups)

        # a snapshot older than b's free stays open across the narrowing and the recluster
        _table(dsn, "b")
        holder = psycopg.connect(dsn, application_name="wrap_holder")
        try:
            holder.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
            holder.execute("SELECT count(*) FROM pg_class").fetchone()
            _run(dsn, "SELECT pgcolumnar.recluster('b', 'v')")
            b_free = _one(dsn, "SELECT max(freed_xid) FROM pgcolumnar.free_space"
                               " WHERE storage_id = pgcolumnar.get_storage_id('b')")
            narrow("b")
            b_ranges = _ranges(dsn, "b")
            r["belt premise"] = _one(dsn, f"SELECT (SELECT bool_and(freed_xid = {b_free} % 4294967296 AND"
                                          " freed_xid < 4294967296)::text FROM pgcolumnar.free_space"
                                          " WHERE storage_id = pgcolumnar.get_storage_id('b')) || '|' ||"
                                          " (SELECT count(*) FROM pg_stat_activity WHERE application_name = 'wrap_holder'"
                                          f" AND backend_xmin::text::bigint <= {b_free} % 4294967296)")
            b_size = _size(dsn, "b")
            groups = _one(dsn, "SELECT pgcolumnar.recluster('b', 'id')")
            now, size = _ranges(dsn, "b"), _size(dsn, "b")
            r["belt"] = (f"{groups}|kept" if size > b_size and b_ranges in now else
                         f"{groups}|reused (size {b_size} -> {size}, free ranges before: {b_ranges}, after: {now})")
        finally:
            holder.close()
        r["b rows"] = _one(dsn, "SELECT count(*) || '|' || sum(id) || '|' || sum(length(p)) FROM b")

        log = (work / "d" / "server.log").read_text(errors="replace")
        r["signals"] = log.count("terminated by signal")
    finally:
        if c is not None:
            c.stop()
        shutil.rmtree(work, ignore_errors=True)


@pytest.fixture(scope="module")
def rw(pgc_cluster):
    r = {}
    _scenario(pgc_cluster, r)
    return r


def _runnable(rw, expect):
    if "skip" in rw:
        expect.cannot_run("UNAVAILABLE_ENDPOINT", rw["skip"], name="across 2^31 transactions")
        return False
    return True


def test_frees_before_the_jumps(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["freed"], "1|1",
                    "premise: before the jumps, recluster freed one range of n and compact freed one tail range of t")


def test_anti_wraparound_vacuum_never_picks_columnar(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["relfrozenxid"], "0|0",
                    "premise: core's anti-wraparound VACUUM never picks n or t: their relfrozenxid is 0")


def test_cluster_is_past_both_frees(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["past"], "true|6000|3000",
                    "premise: the cluster is more than 2^31 transactions past both frees and still reads n and t")


def test_ranges_still_recorded(rw, expect):
    if _runnable(rw, expect):
        got, want = rw["kept"]
        expect.text(got, want, "premise: the ranges freed before the jumps are still recorded as they were")


def test_recluster_reuses_a_range_freed_before_the_jumps(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["reuse"], "6|yes",
                    "after 2^31 transactions, a recluster reuses the range freed before them, so the file does not grow")


def test_n_rows_after_the_recluster(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["n rows"], "6000|18003000|192000", "n reads all its rows after that recluster")


def test_truncate_drops_a_tail_range_freed_before_the_jumps(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["truncate"], "yes", "after 2^31 transactions, truncate drops the tail range freed before them")


def test_t_rows_after_the_truncate(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["t rows"], "3000|4501500", "t reads all its rows after that truncate")


def test_control_reuse_after_the_jumps(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["control reuse"], "6|yes",
                    "control: a recluster reuses a range freed after the jumps, so the file does not grow")


def test_control_truncate_after_the_jumps(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["control truncate"], "yes", "control: truncate drops a tail range freed after the jumps")


def test_heap_control_reuses_space_freed_before_the_jumps(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["heap"], "yes",
                    "heap control: an insert after 2^31 transactions reuses the space heap freed before them")


def test_truncate_logs_the_newer_free_of_a_tail_freed_on_both_sides(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["g horizon"], "yes",
                    "after 2^31 transactions, truncating a tail freed on both sides of them logs the newer free as"
                    " the standby conflict horizon")


def test_the_cluster_is_in_epoch_1(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["epoch"], "1", "premise: after pg_resetwal -e 1 the cluster is in epoch 1")


def test_a_range_freed_in_epoch_1_records_its_full_xid(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["epoch free"], "1|true", "in epoch 1, a newly freed range records its full xid, at least 2^32")


def test_belt_control_reuses_a_32_bit_range_with_no_older_snapshot(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["belt control"], "6|yes",
                    "control: in epoch 1, with no older snapshot open, a recluster reuses a range whose freed_xid is"
                    " 32 bits")


def test_belt_premise_a_32_bit_range_and_an_older_snapshot(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["belt premise"], "true|1",
                    "premise: the range of b now records 32 bits, and a snapshot older than its free is open")


def test_belt_keeps_a_32_bit_range_while_an_older_snapshot_is_open(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["belt"], "6|kept",
                    "in epoch 1, a recluster does not reuse a range whose freed_xid is 32 bits while a snapshot"
                    " older than its free is open")


def test_b_rows_after_the_reclusters(rw, expect):
    if _runnable(rw, expect):
        expect.text(rw["b rows"], "6000|18003000|192000", "b reads all its rows after those reclusters")


def test_no_backend_terminated_by_a_signal(rw, expect):
    if _runnable(rw, expect):
        expect.num(rw["signals"], 0, "no backend of the private cluster was terminated by a signal")
