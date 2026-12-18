"""Logical replication applies UPDATE and DELETE to a columnar table (#2095 batch 3).
The pytest twin of `test/row_locking_apply.sh`, every check by the shell's name.

The apply worker locks the row it updates or deletes, and on main pgcolumnar refuses
every row lock, so a subscription that carries UPDATE or DELETE wedges. With row locks it
must apply them as it does to a heap table.

A publisher holds heap tables in pairs, NAME_h and NAME_c, and runs the same DML on both
in one transaction. The subscriber has NAME_h as heap, the control, and NAME_c as
pgcolumnar in row groups of 1000. Two subscriptions carry them, one per access method, so
a columnar apply that wedges cannot stall the heap controls. A check reads the
subscriber's table as the same rows as the publisher's (an md5 of every row), or as the
arm says. PRIVATE CLUSTERS, two of them.
"""
import pathlib
import re
import shutil
import subprocess
import tempfile
import threading
import time

import psycopg
import pytest

from test_logical_subscriber import _conf, _q, _run

ARMS = ["upd", "del", "key", "two", "full", "lock", "cache", "miss"]
HASH = "SELECT coalesce(md5(string_agg(id || ':' || v, ',' ORDER BY id, v)), 'empty') FROM {t}"
PAIRS = [
    ("upd", "an applied non-key UPDATE of rows in two row groups reaches the subscriber"),
    ("del", "an applied DELETE of rows in two row groups reaches the subscriber"),
    ("key", "an applied key UPDATE reaches the subscriber"),
    ("two", "two UPDATEs of one row in one transaction reach the subscriber"),
    ("full", "with REPLICA IDENTITY FULL and no index, an applied UPDATE and DELETE reach the subscriber"),
    ("cache", "after TRUNCATE and a reload, an applied key UPDATE changes the right row"),
]
DML = {
    "upd": ["UPDATE {t} SET v = 5 WHERE id = 1; UPDATE {t} SET v = 6 WHERE id BETWEEN 1500 AND 1600;"],
    "del": ["DELETE FROM {t} WHERE id = 2; DELETE FROM {t} WHERE id BETWEEN 2500 AND 2550;"],
    "key": ["UPDATE {t} SET id = 9001 WHERE id = 3;"],
    "two": ["UPDATE {t} SET v = 1 WHERE id = 4; UPDATE {t} SET v = 2 WHERE id = 4;"],
    "full": ["UPDATE {t} SET v = 7 WHERE id = 5; DELETE FROM {t} WHERE id = 6;"],
}


PUBFAIL = [0]


def _pub(pub, arm, sql):
    """sql on both tables of the pair, in one transaction, as the shell's pub(). A
    failure is counted, so it cannot pass as "both sides agree"."""
    _pub_one(pub, f"BEGIN; {sql.format(t=arm + '_h')} {sql.format(t=arm + '_c')} COMMIT;")


def _pub_one(pub, sql):
    try:
        with psycopg.connect(pub.dsn(), autocommit=True, connect_timeout=5) as c:
            c.execute(sql)
    except psycopg.Error:
        PUBFAIL[0] += 1


def _same(pub, sub, t):
    p = _q(pub, HASH.format(t=t))
    for _ in range(40):
        if _q(sub, HASH.format(t=t)) == p:
            return "yes"
        time.sleep(0.5)
    return (f"no: publisher {_q(pub, f'SELECT count(*) FROM {t}')} rows, "
            f"subscriber {_q(sub, f'SELECT count(*) FROM {t}')} rows")


def _lock(pub, sub, t, subname):
    out = {}

    def hold():
        try:
            with psycopg.connect(sub.dsn(), autocommit=True) as c:
                c.execute("BEGIN")
                c.execute(f"SELECT v FROM {t} WHERE id = 5 FOR UPDATE")
                c.execute("SELECT pg_sleep(4)")
                c.execute("ROLLBACK")
        except psycopg.Error as exc:
            out["err"] = exc.diag.message_primary or str(exc)
    th = threading.Thread(target=hold, daemon=True)
    th.start()
    time.sleep(0.5)
    _pub_one(pub, f"UPDATE {t} SET v = 8 WHERE id = 5")
    time.sleep(2)
    held = _q(sub, f"SELECT v FROM {t} WHERE id = 5")
    waited = _q(sub, "SELECT count(*) FROM pg_locks l WHERE NOT l.granted AND l.pid IN "
                     f"(SELECT pid FROM pg_stat_subscription WHERE subname = '{subname}' AND pid IS NOT NULL)")
    th.join(30)
    if "err" in out:
        held = f"the local lock failed: {out['err']}"
    held = "held" if held == "0" else held
    waited = "waited" if waited.isdigit() and int(waited) > 0 else "did not wait"
    return f"{held}|{waited}|{_same(pub, sub, t)}"


def _miss(pub, sub, t):
    """-> "<rows with id 7>:<rows with id 9999>|the rest match or differ", as the shell's
    missarm(): the whole table must equal the publisher's without row 7."""
    r = ""
    for _ in range(40):
        r = _q(sub, f"SELECT count(*) FILTER (WHERE id = 7) || ':' || count(*) FILTER (WHERE id = 9999) FROM {t}")
        if r == "0:1":
            break
        time.sleep(0.5)
    same = _q(sub, HASH.format(t=t)) == _q(pub, HASH.format(t=f"{t} WHERE id <> 7"))
    return f"{r}|{'the rest match' if same else 'the rest differ'}"


def _log_count(log, *needles):
    try:
        text = log.read_text(errors="replace")
    except OSError as exc:
        return f"subscriber log unreadable: {exc}"
    return str(sum(1 for line in text.splitlines() if any(n in line for n in needles)))


@pytest.fixture(scope="module")
def la(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-rlapply-"))
    work.chmod(0o777)
    pub = sub = None
    r = {}
    try:
        try:
            pub_port, sub_port = pick_port(28), pick_port(29)
        except RuntimeError as exc:
            yield {"no port": f"no free port for the subscriber cluster ({exc})"}
            return
        (work / "pub").mkdir()
        (work / "sub").mkdir()
        pub = Cluster(pgc_cluster.pg_config, "rla-pub", work / "pub", pub_port)
        pub.initdb()
        _conf(work / "pub", "wal_level=logical", "max_wal_senders=30", "max_replication_slots=30",
              "max_locks_per_transaction=256")
        pub.start()
        sub = Cluster(pgc_cluster.pg_config, "rla-sub", work / "sub", sub_port)
        sub.initdb()
        # each subscription and each tablesync worker takes a replication origin: the
        # limit is max_replication_slots up to PG 17, max_active_replication_origins
        # from PG 18, 10 by default against 9 subscriptions (#2095 review N2)
        ver = subprocess.run([str(pgc_cluster.pg_config), "--version"], capture_output=True, text=True).stdout
        m = re.search(r"(\d+)", ver)
        major = int(m.group(1)) if m else 0
        origin_guc = "max_active_replication_origins" if major >= 18 else "max_replication_slots"
        _conf(work / "sub", "wal_level=logical", "max_locks_per_transaction=256",
              "max_logical_replication_workers=20", "max_worker_processes=32", "wal_retrieve_retry_interval=1s",
              "max_replication_slots=30", "track_commit_timestamp=on", *([f"{origin_guc}=30"] if origin_guc != "max_replication_slots" else []))
        sub.start()
        log = work / "sub" / "server.log"
        conninfo = f"host=127.0.0.1 port={pub.port} user=postgres dbname=postgres"
        r["wal_level"] = _q(pub, "SHOW wal_level")
        r["sub loaded"] = _q(sub, "CREATE EXTENSION IF NOT EXISTS pgcolumnar; "
                                  "SELECT count(*) FROM pg_extension WHERE extname='pgcolumnar'")
        r["origins"] = _q(sub, f"SHOW {origin_guc}")
        _run(pub, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        for a in ARMS:
            for s, am in (("h", "heap"), ("c", "pgcolumnar")):
                t = f"{a}_{s}"
                if a == "full":
                    _run(pub, f"CREATE TABLE {t} (id int NOT NULL, v int)", f"ALTER TABLE {t} REPLICA IDENTITY FULL")
                    _run(sub, f"CREATE TABLE {t} (id int NOT NULL, v int) USING {am}")
                else:
                    _run(pub, f"CREATE TABLE {t} (id int PRIMARY KEY, v int)")
                    _run(sub, f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
                if s == "c":
                    _run(sub, f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => 1000)")
                _run(pub, f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 3000) g")
        # one subscription per columnar arm, so each arm is red for its own reason (C7)
        _run(pub, f"CREATE PUBLICATION p_h FOR TABLE {', '.join(a + '_h' for a in ARMS)}",
             *[f"CREATE PUBLICATION p_c_{a} FOR TABLE {a}_c" for a in ARMS])
        _run(sub, f"CREATE SUBSCRIPTION s_h CONNECTION '{conninfo}' PUBLICATION p_h")
        for a in ARMS:
            _run(sub, f"CREATE SUBSCRIPTION s_c_{a} CONNECTION '{conninfo}' PUBLICATION p_c_{a}")
        synced = "SELECT " + " + ".join(f"(SELECT (count(*) = 3000)::int FROM {a}_{s})"
                                        for a in ARMS for s in "hc")
        for _ in range(60):
            if _q(sub, synced) == "16":
                break
            time.sleep(1)
        r["synced"] = _q(sub, synced)
        names = ", ".join(f"'{a}_c'" for a in ARMS)
        r["groups"] = _q(sub, "SELECT count(*) FILTER (WHERE n = 3) || ' of ' || count(*) FROM (SELECT (SELECT count(*) "
                              "FROM pgcolumnar.row_group g WHERE g.storage_id = pgcolumnar.get_storage_id(t)) AS n "
                              f"FROM unnest(ARRAY[{names}]::regclass[]) t) s")
        for a in ("upd", "del", "key", "two", "full"):
            for sql in DML[a]:
                _pub(pub, a, sql)
            r[(a, "h")], r[(a, "c")] = _same(pub, sub, f"{a}_h"), _same(pub, sub, f"{a}_c")
        r[("lock", "h")], r[("lock", "c")] = _lock(pub, sub, "lock_h", "s_h"), _lock(pub, sub, "lock_c", "s_c_lock")
        _pub(pub, "cache", "UPDATE {t} SET v = 9 WHERE id = 1;")
        _same(pub, sub, "cache_c")
        _pub(pub, "cache", "TRUNCATE {t}; INSERT INTO {t} SELECT g, 0 FROM generate_series(2, 3001) g;")
        _pub(pub, "cache", "UPDATE {t} SET id = 1 WHERE id = 2;")
        r[("cache", "h")], r[("cache", "c")] = _same(pub, sub, "cache_h"), _same(pub, sub, "cache_c")
        _run(sub, "DELETE FROM miss_h WHERE id = 7; DELETE FROM miss_c WHERE id = 7;")
        _pub(pub, "miss", "UPDATE {t} SET v = 3 WHERE id = 7;")
        _pub(pub, "miss", "INSERT INTO {t} VALUES (9999, 1);")
        r[("miss", "h")], r[("miss", "c")] = _miss(pub, sub, "miss_h"), _miss(pub, sub, "miss_c")
        # G4: conflict detection (PG 18): the local row's xmin, then its origin
        r["major"] = major
        if major >= 18:
            for s, am in (("h", "heap"), ("c", "pgcolumnar")):
                _run(pub, f"CREATE TABLE orig_{s} (id int PRIMARY KEY, v int)",
                     f"INSERT INTO orig_{s} SELECT g, 0 FROM generate_series(1, 10) g",
                     f"CREATE PUBLICATION p_o_{s} FOR TABLE orig_{s}")
                _run(sub, f"CREATE TABLE orig_{s} (id int PRIMARY KEY, v int) USING {am}")
            _run(sub, f"CREATE SUBSCRIPTION s_o_h CONNECTION '{conninfo}' PUBLICATION p_o_h",
                 f"CREATE SUBSCRIPTION s_c_orig CONNECTION '{conninfo}' PUBLICATION p_o_c")
            for _ in range(60):
                if _q(sub, "SELECT (SELECT count(*) FROM orig_h) + (SELECT count(*) FROM orig_c)") == "20":
                    break
                time.sleep(1)
            _run(sub, "UPDATE orig_h SET v = 100 WHERE id = 5; UPDATE orig_c SET v = 100 WHERE id = 5;")
            _pub_one(pub, "UPDATE orig_h SET v = 7 WHERE id = 5; UPDATE orig_c SET v = 7 WHERE id = 5;")
            for s in "hc":
                v = ""
                for _ in range(40):
                    v = _q(sub, f"SELECT v FROM orig_{s} WHERE id = 5")
                    if v == "7":
                        break
                    time.sleep(0.5)
                r[("orig", s)] = v + "|" + _log_count(
                    log, f'conflict detected on relation "public.orig_{s}": conflict=update_origin_differs')
            _run(sub, "DROP SUBSCRIPTION s_o_h")
            _run(sub, "ALTER SUBSCRIPTION s_c_orig DISABLE", "ALTER SUBSCRIPTION s_c_orig SET (slot_name = NONE)",
                 "DROP SUBSCRIPTION s_c_orig")
        # apply_error_count counts every apply error, whatever its text (C6)
        applyerr = "SELECT coalesce(sum(apply_error_count), 0) FROM pg_stat_subscription_stats WHERE subname"
        r["pubfail"] = f"{PUBFAIL[0]} failed"
        r["apply errors h"] = _q(sub, f"{applyerr} = 's_h'")
        r["apply errors"] = _q(sub, f"{applyerr} LIKE 's\\_c\\_%'")
        r["crashes"] = _log_count(log, "terminated by signal")
        _run(sub, "DROP SUBSCRIPTION s_h")
        for a in ARMS:
            _run(sub, f"ALTER SUBSCRIPTION s_c_{a} DISABLE", f"ALTER SUBSCRIPTION s_c_{a} SET (slot_name = NONE)",
                 f"DROP SUBSCRIPTION s_c_{a}")
        yield r
    finally:
        for c in (sub, pub):
            if c is not None:
                c.stop()
        shutil.rmtree(work, ignore_errors=True)


def _runnable(la, expect):
    if "no port" in la:
        expect.cannot_run("UNAVAILABLE_ENDPOINT", la["no port"], name="the logical apply arms")
        return False
    return True


def test_apply_premise_logical(la, expect):
    if _runnable(la, expect):
        expect.text(la["wal_level"], "logical", "premise: the publisher has logical decoding on")


def test_apply_premise_subscriber(la, expect):
    if _runnable(la, expect):
        expect.text(la["sub loaded"], "1", "premise: the subscriber cluster answers, with pgcolumnar loaded")


def test_apply_premise_origins(la, expect):
    if _runnable(la, expect):
        expect.text(la["origins"], "30", "premise: the subscriber allows 30 replication origins, "
                                         "for every subscription and its tablesync workers")


def test_apply_premise_synced(la, expect):
    if _runnable(la, expect):
        expect.text(la["synced"], "16", "premise: the initial sync copied 3000 rows into every table, heap and columnar")


def test_apply_premise_groups(la, expect):
    if _runnable(la, expect):
        expect.text(la["groups"], "8 of 8", "premise: each of the 8 columnar tables on the subscriber holds three row groups")


@pytest.mark.parametrize("arm", PAIRS, ids=[p[0] for p in PAIRS])
def test_apply_heap_control(la, expect, arm):
    if _runnable(la, expect):
        expect.text(la[(arm[0], "h")], "yes", f"heap control: {arm[1]}")


@pytest.mark.parametrize("arm", PAIRS, ids=[p[0] for p in PAIRS])
def test_apply_pgcolumnar(la, expect, arm):
    if _runnable(la, expect):
        expect.text(la[(arm[0], "c")], "yes", arm[1])


def test_apply_lock_heap_control(la, expect):
    if _runnable(la, expect):
        expect.text(la[("lock", "h")], "held|waited|yes",
                    "heap control: the apply worker waits for a subscriber session's FOR UPDATE, then applies the UPDATE")


def test_apply_lock(la, expect):
    if _runnable(la, expect):
        expect.text(la[("lock", "c")], "held|waited|yes",
                    "the apply worker waits for a subscriber session's FOR UPDATE, then applies the UPDATE")


def test_apply_miss_heap_control(la, expect):
    if _runnable(la, expect):
        expect.text(la[("miss", "h")], "0:1|the rest match",
                    "heap control: an applied UPDATE of a row the subscriber deleted is skipped, and the next INSERT arrives")


def test_apply_miss(la, expect):
    if _runnable(la, expect):
        expect.text(la[("miss", "c")], "0:1|the rest match",
                    "an applied UPDATE of a row the subscriber deleted is skipped, and the next INSERT arrives")


PRE18_CONFLICT = "conflict logging needs PostgreSQL 18; this server is {}"


def test_apply_conflict_origin_heap_control(la, expect):
    if not _runnable(la, expect):
        return
    if la["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", PRE18_CONFLICT.format(la["major"]),
                          name="heap control: G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies")
        return
    expect.text(la[("orig", "h")], "7|1",
                "heap control: G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies")


def test_apply_conflict_origin(la, expect):
    if not _runnable(la, expect):
        return
    if la["major"] < 18:
        expect.cannot_run("UNSUPPORTED_MAJOR", PRE18_CONFLICT.format(la["major"]),
                          name="G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies, as on heap")
        return
    expect.text(la[("orig", "c")], "7|1",
                "G4: a remote UPDATE of a row the subscriber changed locally logs update_origin_differs and applies, as on heap")


def test_apply_premise_published(la, expect):
    if _runnable(la, expect):
        expect.text(la["pubfail"], "0 failed", "premise: every change the publisher made committed")


def test_apply_no_error_heap_control(la, expect):
    if _runnable(la, expect):
        expect.text(la["apply errors h"], "0", "heap control: the heap subscription had no apply error")


def test_apply_no_error(la, expect):
    if _runnable(la, expect):
        expect.text(la["apply errors"], "0", "the columnar subscriptions had no apply error")


def test_apply_no_crash(la, expect):
    if _runnable(la, expect):
        expect.text(la["crashes"], "0", "no backend was terminated by a signal on the subscriber")
