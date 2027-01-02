"""CREATE INDEX CONCURRENTLY and REINDEX CONCURRENTLY on a columnar table (#2099). The
pytest twin of `test/index_concurrently.sh`, every check by the shell's name.

Core runs a concurrent build in three phases and keeps every lock and wait itself: the
build under a snapshot, then "ready" and a wait for older writers, then validate_index,
which calls the table AM's index_validate_scan to insert every row visible to the
reference snapshot that the index lacks. pgcolumnar refused that callback, so every
concurrent build failed and left an invalid index behind.

THE GATE. The indexes are on (k, cic_gate(k)). cic_gate blocks on advisory lock 2099 only
in a session that set cic.gate = on, which only the DDL connection does. A gate connection
holds 2099, so the DDL stops inside the build (phase 1) or inside validate (phase 3), and
writes land there. Phase 2 is held by a writer whose transaction is open. The DDL and every
statement that blocks run in a thread; each hold is polled in pg_locks. Every scenario
runs on heap too, through the same code, and the heap control must give the same answer.
The #2379 arms hold a REPEATABLE READ snapshot older than a delete in another connection
while the concurrent build runs: the build must index what its own snapshot sees, as heap's
does, and reclaim the deleted rows' entries; a plain REINDEX must keep them.
ON A PRIVATE DATABASE.
"""
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_index_concurrently"

IOS = ["SET enable_seqscan = off", "SET enable_bitmapscan = off", "SET pgcolumnar.enable_custom_scan = off"]
IXS = ["SET enable_seqscan = off", "SET enable_bitmapscan = off", "SET enable_indexonlyscan = off",
       "SET pgcolumnar.enable_custom_scan = off"]
SEQ = ["SET enable_indexscan = off", "SET enable_bitmapscan = off", "SET enable_indexonlyscan = off",
       "SET pgcolumnar.enable_custom_scan = off"]
PLAN_WORDS = ("Index Only Scan using ", "Index Scan using ", "Seq Scan", "Custom Scan")

FUNCTIONS = [
    """CREATE FUNCTION cic_gate(x int) RETURNS int LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
    IF current_setting('cic.gate', true) = 'on' THEN
        PERFORM pg_advisory_lock_shared(2099);
        PERFORM pg_advisory_unlock_shared(2099);
    END IF;
    RETURN x;
END $$""",
    """CREATE FUNCTION cic_hold(x int) RETURNS int LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM pg_advisory_lock_shared(2100);
    PERFORM pg_advisory_unlock_shared(2100);
    RETURN x;
END $$""",
]


class Sess:
    """One connection, named cic_<name>. `run` waits; `start` runs in a thread. The first
    error's SQLSTATE is kept, as the shell keeps the first ERROR line."""

    def __init__(self, dsn, name):
        self.conn = psycopg.connect(dsn, autocommit=True, application_name=f"cic_{name}")
        self.err = None
        self.rows = []
        self.thread = None

    def run(self, sql):
        try:
            cur = self.conn.execute(sql)
            if cur.description:
                self.rows.extend(cur.fetchall())
        except psycopg.Error as exc:
            if self.err is None:
                self.err = exc.sqlstate or query_error(str(exc))

    def start(self, sql):
        self.thread = threading.Thread(target=self.run, args=(sql,), daemon=True)
        self.thread.start()

    def join(self, timeout=120):
        if self.thread is not None:
            self.thread.join(timeout)
            if self.thread.is_alive():
                print(f"-- a statement did not finish within {timeout}s")

    def outcome(self):
        return self.err or "ok"

    def close(self):
        self.join(5)
        try:
            self.conn.close()
        except psycopg.Error:
            pass


def _one(dsn, sql, settings=()):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for s in settings:
                conn.execute(s)
            row = conn.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _block(dsn, sql):
    """psql_block: "ok", or why the script stopped."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
        return "ok"
    except psycopg.Error as exc:
        return f"error {exc.sqlstate}"


def _waiting(dsn, kind, name, tenths=300):
    cond = {"gate": "l.locktype = 'advisory' AND l.objid = 2099",
            "hold": "l.locktype = 'advisory' AND l.objid = 2100",
            "vxid": "l.locktype = 'virtualxid'",
            "other": "NOT (l.locktype = 'advisory' AND l.objid IN (2099, 2100))"}[kind]
    sql = (f"SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid) "
           f"WHERE a.application_name = 'cic_{name}' AND NOT l.granted AND {cond}")
    with psycopg.connect(dsn, autocommit=True) as conn:
        for _ in range(tenths):
            if conn.execute(sql).fetchone()[0] == 1:
                return "waiting"
            time.sleep(0.1)
    return f"not waiting on {kind}"


def _plan(dsn, settings, query):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for s in settings:
                conn.execute(s)
            lines = [r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF) {query}").fetchall()]
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    for line in lines:
        for word in PLAN_WORDS:
            at = line.find(word)
            if at >= 0:
                rest = line[at:]
                if word.endswith("using "):
                    return " ".join(rest.split()[:len(word.split()) + 1])
                return word
    return ""


def _answer(dsn, settings, query):
    """plan|count:md5 of the very query digested."""
    return f"{_plan(dsn, settings, query)}|{_one(dsn, query, settings)}"


def _digest(dsn, settings, t, col):
    return _answer(dsn, settings, f"SELECT count(*) || ':' || md5(string_agg({col}::text, ',' ORDER BY {col})) "
                                  f"FROM {t} WHERE {col} > 0")


def _rows_digest(dsn, settings, t):
    return _answer(dsn, settings, f"SELECT count(*) || ':' || md5(string_agg(k || '/' || v, ',' ORDER BY k, v)) "
                                  f"FROM {t} WHERE k > 0")


def _value(answer):
    return answer.split("|", 1)[1]


def _seq_as(dsn, t, kidx, ridx):
    return (f"Index Only Scan using {kidx}|{_value(_digest(dsn, SEQ, t, 'k'))}|"
            f"Index Scan using {ridx}|{_value(_rows_digest(dsn, SEQ, t))}")


def _rows_of(seq_as):
    parts = seq_as.split("|")
    return f"{parts[1]}|{parts[3]}"


def _indexes_of(dsn, t):
    return _one(dsn, "SELECT string_agg(c.relname || ':' || i.indisvalid, ',' ORDER BY c.relname) "
                     f"FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = '{t}'::regclass")


def _connect_after_recovery(dsn, seconds=60):
    """A connection, waiting out crash recovery: a backend that died in one arm must not
    take the later arms down with it, as the shell's later arms go on."""
    deadline = time.time() + seconds
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True)
        except psycopg.OperationalError:
            if time.time() > deadline:
                raise
            time.sleep(0.5)


def _fresh(dsn, t, am, rows=20000):
    with _connect_after_recovery(dsn) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {t}")
        conn.execute(f"CREATE TABLE {t} (k int, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, {rows}) g")
        conn.execute(f"DELETE FROM {t} WHERE k % 7 = 0")


def _gate(dsn):
    g = Sess(dsn, "gate")
    g.run("SELECT pg_advisory_lock(2099)")
    return g


def _conc(dsn, t, ddl):
    """The shell's conc(): writes landed in phase 1, phase 2 and phase 3, a REPEATABLE READ
    reader newer than the reference snapshot, and 50 phase-1 rows deleted in phase 3.
    -> dict of holds, writes, ddl, reader."""
    gate = _gate(dsn)
    cic, w, r = Sess(dsn, "cic"), Sess(dsn, "w"), Sess(dsn, "r")
    try:
        cic.run("SET cic.gate = 'on'")
        cic.start(ddl)
        h1 = _waiting(dsn, "gate", "cic")
        w1 = _block(dsn, f"INSERT INTO {t} SELECT g, g FROM generate_series(100001, 100200) g; "
                         f"UPDATE {t} SET k = k + 200000 WHERE k BETWEEN 1 AND 100; "
                         f"DELETE FROM {t} WHERE k BETWEEN 101 AND 200")
        w.run(f"BEGIN; INSERT INTO {t} SELECT g, g FROM generate_series(100201, 100300) g")
        gate.run("SELECT pg_advisory_unlock(2099)")
        h2 = _waiting(dsn, "vxid", "cic")
        gate.run("SELECT pg_advisory_lock(2099)")
        w.run(f"INSERT INTO {t} SELECT g, g FROM generate_series(100301, 100400) g; "
              f"UPDATE {t} SET k = k + 200000 WHERE k BETWEEN 201 AND 300; DELETE FROM {t} WHERE k BETWEEN 301 AND 400; "
              f"UPDATE {t} SET k = k + 200000 WHERE k BETWEEN 401 AND 500; DELETE FROM {t} WHERE k BETWEEN 501 AND 600; COMMIT")
        h3 = _waiting(dsn, "gate", "cic")
        w3 = _block(dsn, f"INSERT INTO {t} SELECT g, g FROM generate_series(100401, 100500) g; "
                         f"UPDATE {t} SET k = k + 200000 WHERE k BETWEEN 601 AND 700; "
                         f"DELETE FROM {t} WHERE k BETWEEN 701 AND 800")
        r.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        r.run("SELECT 1")
        w3d = _block(dsn, f"DELETE FROM {t} WHERE k BETWEEN 100001 AND 100050")
        gate.run("SELECT pg_advisory_unlock(2099)")
        cic.join()
        rng = f"FROM {t} WHERE k BETWEEN 100001 AND 100050"
        reader = []
        try:
            for s in IXS:
                r.conn.execute(s)
            reader.append(str(r.conn.execute(f"SELECT count(*) {rng}").fetchone()[0]))
            plan = [x[0] for x in r.conn.execute(f"EXPLAIN (COSTS OFF) SELECT count(*) {rng}").fetchall()]
            for s in ["SET enable_seqscan = on"] + SEQ:
                r.conn.execute(s)
            reader.append(str(r.conn.execute(f"SELECT count(*) {rng}").fetchone()[0]))
            r.conn.execute("COMMIT")
            used = [ln[ln.find("Index Scan using "):] for ln in plan if "Index Scan using " in ln]
            reader.append(" ".join(used[0].split()[:4]) if used else "")
        except psycopg.Error as exc:
            reader = [exc.sqlstate or query_error(str(exc)), "", ""]
        return {"holds": f"{h1}|{h2}|{h3}", "writes": f"{w1}|{w3}|{w3d}|{w.outcome()}",
                "ddl": cic.outcome(), "reader": "|".join(reader)}
    finally:
        for s in (gate, cic, w, r):
            s.close()


def _uniq(dsn, t, window):
    gate = _gate(dsn)
    cic = Sess(dsn, "cic")
    try:
        cic.run("SET cic.gate = 'on'")
        cic.start(f"CREATE UNIQUE INDEX CONCURRENTLY {t}_u ON {t} (k, (cic_gate(k)))")
        win = f"{_waiting(dsn, 'gate', 'cic')}|{_block(dsn, window)}"
        gate.run("SELECT pg_advisory_unlock(2099)")
        cic.join()
        return f"{cic.outcome()}|{_indexes_of(dsn, t)}|{win}"
    finally:
        gate.close()
        cic.close()


def _ready(dsn, t):
    h, cic, hd, t1, t2 = (Sess(dsn, n) for n in ("h", "cic", "hd", "t1", "t2"))
    try:
        h.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        h.run("SELECT 1")
        cic.start(f"CREATE UNIQUE INDEX CONCURRENTLY {t}_u ON {t} (k, (cic_gate(k)))")
        h1 = _waiting(dsn, "vxid", "cic")
        hd.run("SELECT pg_advisory_lock(2100)")
        t1.start(f"INSERT INTO {t} VALUES (9001, 1), (9002, cic_hold(2))")
        h2 = _waiting(dsn, "hold", "t1")
        t2.run("SET lock_timeout = '2s'")
        t2.run(f"INSERT INTO {t} VALUES (9001, 3)")
        hd.run("SELECT pg_advisory_unlock(2100)")
        t1.join()
        h.run("COMMIT")
        cic.join()
        return (f"{t2.outcome()}|{cic.outcome()}|{_indexes_of(dsn, t)}|"
                f"{_one(dsn, f'SELECT count(*) FROM {t} WHERE k = 9001')}|{h1}|{h2}|{t1.outcome()}")
    finally:
        for s in (h, cic, hd, t1, t2):
            s.close()


def _race(dsn, t):
    gate = _gate(dsn)
    cic, w, hd, t1 = (Sess(dsn, n) for n in ("cic", "w", "hd", "t1"))
    try:
        cic.run("SET cic.gate = 'on'")
        cic.start(f"CREATE UNIQUE INDEX CONCURRENTLY {t}_u ON {t} (k, (cic_gate(k)))")
        h1 = _waiting(dsn, "gate", "cic")
        w.run(f"BEGIN; INSERT INTO {t} VALUES (9500, 0)")
        _block(dsn, f"INSERT INTO {t} VALUES (9001, 0)")
        gate.run("SELECT pg_advisory_unlock(2099)")
        h2 = _waiting(dsn, "vxid", "cic")
        gate.run("SELECT pg_advisory_lock(2099)")
        w.run("COMMIT")
        h3 = _waiting(dsn, "gate", "cic")
        hd.run("SELECT pg_advisory_lock(2100)")
        t1.start(f"INSERT INTO {t} VALUES (9001, 1), (9002, cic_hold(2))")
        h4 = _waiting(dsn, "hold", "t1")
        gate.run("SELECT pg_advisory_unlock(2099)")
        wt = _waiting(dsn, "other", "cic", 100)
        hd.run("SELECT pg_advisory_unlock(2100)")
        t1.join()
        cic.join()
        return (f"{wt}|{cic.outcome()}|{_indexes_of(dsn, t)}|"
                f"{_one(dsn, f'SELECT count(*) FROM {t} WHERE k = 9001')}|{h1}|{h2}|{h3}|{h4}|{t1.outcome()}")
    finally:
        for s in (gate, cic, w, hd, t1):
            s.close()


def _poll(dsn, sql, tenths=300):
    """The first value sql returns that is not null or empty, within tenths, else None."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        for _ in range(tenths):
            row = conn.execute(sql).fetchone()
            if row is not None and row[0]:
                return row[0]
            time.sleep(0.1)
    return None


def _kept_key(dsn, t):
    """An UPDATE that keeps the key, racing validate (#2760): the shell's keptkey(). w1
    commits two rows of key 9001 after the build's snapshot. t1 updates the second and is
    held before its statement ends. Validate inserts the first: on columnar only t1's key
    lock says that the new version, still in t1's memory, is there. h stops validate
    between the two rows. Each row t1 updates is in a row group of its own, because a
    columnar scan computes the new values of a group before it writes one. On heap the new version is in the old one's HOT chain, so
    validate stops at h and finds the chain live afterwards."""
    o, cic, w1, w2, hd, t1, h = (Sess(dsn, n) for n in ("o", "cic", "w1", "w2", "hd", "t1", "h"))
    try:
        o.run(f"BEGIN; INSERT INTO {t} VALUES (8001, 0)")
        cic.start(f"CREATE UNIQUE INDEX CONCURRENTLY {t}_u ON {t} (k)")
        h1 = _waiting(dsn, "vxid", "cic")
        w1.run(f"BEGIN; INSERT INTO {t} VALUES (9001, -10), (9500, -11)")
        w1.run(f"INSERT INTO {t} VALUES (9001, -12)")
        w1.run(f"INSERT INTO {t} VALUES (9600, -14)")
        w2.run(f"BEGIN; INSERT INTO {t} VALUES (8002, 0)")
        o.run("COMMIT")
        h2 = _poll(dsn, f"SELECT 'ready' FROM pg_index WHERE indexrelid = to_regclass('{t}_u') "
                        "AND indisready") or "not ready"
        w1.run("COMMIT")
        hd.run("SELECT pg_advisory_lock(2100)")
        t1.start(f"UPDATE {t} SET v = CASE WHEN k = 9001 THEN -13 ELSE cic_hold(-15) END WHERE v = -12 OR k = 9600")
        h3 = _waiting(dsn, "hold", "t1")
        h.run(f"BEGIN; INSERT INTO {t} VALUES (9500, -50)")
        w2.run("COMMIT")
        by = _poll(dsn, "SELECT substr(b.application_name, 5) FROM pg_stat_activity a "
                        "JOIN pg_stat_activity b ON b.pid = ANY (pg_blocking_pids(a.pid)) "
                        "WHERE a.application_name = 'cic_cic' "
                        "AND b.application_name IN ('cic_t1', 'cic_h')") or "nobody"
        hd.run("SELECT pg_advisory_unlock(2100)")
        t1.join()
        h.run("ROLLBACK")
        cic.join()
        return (f"{by}|{cic.outcome()}|{_indexes_of(dsn, t)}|"
                f"{_one(dsn, f'SELECT count(*) FROM {t} WHERE k + 0 = 9001')}|{h1}|{h2}|{h3}|{t1.outcome()}")
    finally:
        for s in (o, cic, w1, w2, hd, t1, h):
            s.close()


def _held(dsn, name, tenths=300):
    """"held" once connection cic_<name> waits on wait event Extension: the validate
    pass's developer pause (pgcolumnar.validate_hold_ms), the only such wait on its path."""
    sql = (f"SELECT count(*) FROM pg_stat_activity WHERE application_name = 'cic_{name}' "
           f"AND wait_event_type = 'Extension' AND wait_event = 'Extension'")
    with psycopg.connect(dsn, autocommit=True) as conn:
        for _ in range(tenths):
            if conn.execute(sql).fetchone()[0] == 1:
                return "held"
            time.sleep(0.1)
    return "not held"


def _state(dsn, sql):
    """-> "ok", or the SQLSTATE the statement raised."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
        return "ok"
    except psycopg.Error as exc:
        return exc.sqlstate or query_error(str(exc))


def _reader(r, t):
    """The REPEATABLE READ reader's index and seq-scan counts of rows 100001..100050, and
    the plan it used, then COMMIT."""
    rng = f"FROM {t} WHERE k BETWEEN 100001 AND 100050"
    reader = []
    try:
        for s in IXS:
            r.conn.execute(s)
        reader.append(str(r.conn.execute(f"SELECT count(*) {rng}").fetchone()[0]))
        plan = [x[0] for x in r.conn.execute(f"EXPLAIN (COSTS OFF) SELECT count(*) {rng}").fetchall()]
        for s in ["SET enable_seqscan = on"] + SEQ:
            r.conn.execute(s)
        reader.append(str(r.conn.execute(f"SELECT count(*) {rng}").fetchone()[0]))
        r.conn.execute("COMMIT")
        used = [ln[ln.find("Index Scan using "):] for ln in plan if "Index Scan using " in ln]
        reader.append(" ".join(used[0].split()[:4]) if used else "")
    except psycopg.Error as exc:
        reader = [exc.sqlstate or query_error(str(exc)), "", ""]
    return "|".join(reader)


def _delvis(dsn, t):
    """The shell's delvis(): a delete committed after the reference snapshot, while
    validate is held before its first row group. -> holds|writes|CIC|validity|reader"""
    gate = _gate(dsn)
    cic, r = Sess(dsn, "cic"), Sess(dsn, "r")
    try:
        cic.run("SET cic.gate = 'on'")
        cic.run("SET pgcolumnar.validate_hold_ms = 8000")
        cic.err = None  # the shell's session keeps going past a refused SET, as here
        cic.start(f"CREATE INDEX CONCURRENTLY {t}_i ON {t} (k, (cic_gate(k)))")
        h1 = _waiting(dsn, "gate", "cic")
        w1 = _block(dsn, f"INSERT INTO {t} SELECT g, g FROM generate_series(100001, 100200) g")
        gate.run("SELECT pg_advisory_unlock(2099)")
        h2 = _held(dsn, "cic")
        # an xid after the reference snapshot, so the reader's xmin follows it
        _one(dsn, "SELECT txid_current()")
        r.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        r.run("SELECT 1")
        w2 = _block(dsn, f"DELETE FROM {t} WHERE k BETWEEN 100001 AND 100050")
        h3 = _held(dsn, "cic", 1)
        cic.join()
        return f"{h1}|{h2}|{h3}|{w1}|{w2}|{cic.outcome()}|{_indexes_of(dsn, t)}|{_reader(r, t)}"
    finally:
        for s in (gate, cic, r):
            s.close()


def _rwcic(dsn, t, verb_sql):
    """The shell's rwcic(): a rewrite verb run by hand while the build is held in
    validate. -> held|verb waiting|still held|verb's deadlock_timeout|build|validity|verb|live rows before|after
    The verb's session sets deadlock_timeout past the hold, and reads it back, so the build is the side that
    detects the cycle, and the build must be still held once the verb waits (#2392). The verb runs in a
    transaction whose cursor took its snapshot before the build began, so the build's wait for older
    snapshots always includes it, whatever xids the cluster assigns meanwhile (#2392, #2421)."""
    before = _one(dsn, f"SELECT count(*) FROM {t}")
    cic, rw = Sess(dsn, "cic"), Sess(dsn, "rw")
    try:
        rw.run("BEGIN")
        rw.run("DECLARE pin CURSOR FOR SELECT 1")
        cic.run("SET pgcolumnar.validate_hold_ms = 4000")
        cic.err = None  # the shell's session keeps going past a refused SET, as here
        cic.start(f"CREATE INDEX CONCURRENTLY {t}_i ON {t} (k)")
        h1 = _held(dsn, "cic")
        rw.run("SET deadlock_timeout = '60s'")
        rw.run("SELECT current_setting('deadlock_timeout')")
        dt = rw.rows[-1][0] if rw.err is None and rw.rows else rw.outcome()
        rw.start(verb_sql)
        w1 = _waiting(dsn, "other", "rw")
        h2 = _held(dsn, "cic", tenths=1)
        # the verb's transaction ends first: a verb that did not wait would otherwise hold the build's wait
        rw.join()
        rw.run("COMMIT")
        cic.join()
        return (f"{h1}|{w1}|{h2}|{dt}|{cic.outcome()}|{_indexes_of(dsn, t)}|{rw.outcome()}|"
                f"{before}|{_one(dsn, f'SELECT count(*) FROM {t}')}")
    finally:
        cic.close()
        rw.close()


def _gated(dsn, t, ddl, window):
    """The shell's gated(): DDL held in phase 1 while WINDOW commits."""
    gate = _gate(dsn)
    cic = Sess(dsn, "cic")
    try:
        cic.run("SET cic.gate = 'on'")
        cic.start(ddl)
        win = f"{_waiting(dsn, 'gate', 'cic')}|{_block(dsn, window)}"
        gate.run("SELECT pg_advisory_unlock(2099)")
        cic.join()
        return f"{cic.outcome()}|{_indexes_of(dsn, t)}|{win}"
    finally:
        gate.close()
        cic.close()


def _leftover(dsn, t):
    """The shell's leftover(): what the invalid index a failed CIC UNIQUE leaves does."""
    a = _state(dsn, f"INSERT INTO {t} VALUES (7001, 1)")
    b = _state(dsn, f"INSERT INTO {t} VALUES (7001, 2)")
    c = _state(dsn, f"INSERT INTO {t} VALUES (2501, 0)")
    h, s = Sess(dsn, "h"), Sess(dsn, "s")
    try:
        h.run(f"BEGIN; INSERT INTO {t} VALUES (7002, 0)")
        s.run("SET lock_timeout = '2s'")
        s.run(f"INSERT INTO {t} VALUES (7003, 0)")
        d = s.outcome()
        s.run(f"INSERT INTO {t} VALUES (7002, 1)")
        e = s.outcome()
        h.run("COMMIT")
        return f"{a}|{b}|{c}|{d}|{e}|{_one(dsn, f'SELECT count(*) FROM {t} WHERE k = 7001')}|{h.outcome()}"
    finally:
        h.close()
        s.close()


def _lockorder(dsn, t):
    """The shell's lockorder(): two inserters of one row's keys in two unique indexes,
    the second built concurrently meanwhile."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE UNIQUE INDEX {t}_a ON {t} (k)")
    gate = _gate(dsn)
    cic, w, h, s1, s2 = (Sess(dsn, n) for n in ("cic", "w", "h", "s1", "s2"))
    try:
        cic.run("SET cic.gate = 'on'")
        cic.start(f"CREATE UNIQUE INDEX CONCURRENTLY {t}_b ON {t} (v, (cic_gate(v)))")
        h1 = _waiting(dsn, "gate", "cic")
        w.run(f"BEGIN; INSERT INTO {t} VALUES (9600, 9600)")
        _block(dsn, f"INSERT INTO {t} VALUES (9500, 9500)")
        gate.run("SELECT pg_advisory_unlock(2099)")
        h2 = _waiting(dsn, "vxid", "cic")
        gate.run("SELECT pg_advisory_lock(2099)")
        w.run("COMMIT")
        h3 = _waiting(dsn, "gate", "cic")
        # an xid after the reference snapshot, so s1's xmin follows it
        _one(dsn, "SELECT txid_current()")
        h.run(f"BEGIN; INSERT INTO {t} VALUES (9001, 9001)")
        s1.start(f"INSERT INTO {t} VALUES (9001, 9001)")
        h4 = _waiting(dsn, "other", "s1")
        gate.run("SELECT pg_advisory_unlock(2099)")
        cic.join()
        s2.start(f"INSERT INTO {t} VALUES (9001, 9001)")
        h5 = _waiting(dsn, "other", "s2")
        h.run("ROLLBACK")
        s1.join()
        s2.join()
        both = ",".join(sorted([s1.outcome(), s2.outcome()]))
        return (f"{both}|{cic.outcome()}|{_indexes_of(dsn, t)}|"
                f"{_one(dsn, f'SELECT count(*) FROM {t} WHERE k = 9001')}|{h1}|{h2}|{h3}|{h4}|{h5}|{h.outcome()}")
    finally:
        for x in (gate, cic, w, h, s1, s2):
            x.close()


def _cacheinval(dsn, t):
    """The shell's cacheinval(): an inserter waits for one unique index's key lock across
    an ANALYZE of the table, then computes the next index's plpgsql key. Three rounds."""
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE UNIQUE INDEX {t}_a ON {t} (k)")
        conn.execute(f"CREATE UNIQUE INDEX {t}_b ON {t} (v, (cic_gate(v)))")
    outs, waits = [], []
    for _ in range(3):
        _connect_after_recovery(dsn).close()  # a round that crashed the server must not end the module
        h, s1 = Sess(dsn, "h"), Sess(dsn, "s1")
        try:
            h.run(f"BEGIN; INSERT INTO {t} VALUES (9001, 9001)")
            s1.start(f"INSERT INTO {t} VALUES (9001, 9001)")
            waits.append(_waiting(dsn, "other", "s1"))
            _block(dsn, f"ANALYZE {t}")
            h.run("ROLLBACK")
            s1.join()
            outs.append(s1.outcome())
        finally:
            h.close()
            s1.close()
        _connect_after_recovery(dsn).close()
        _block(dsn, f"DELETE FROM {t} WHERE k = 9001")
    return f"{','.join(outs)}|{','.join(waits)}|{_one(dsn, f'SELECT count(*) FROM {t} WHERE k = 9001')}"


def _pt_answer(dsn, settings, query):
    """index nodes in the plan|count:md5"""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for st in settings:
                conn.execute(st)
            plan = [x[0] for x in conn.execute(f"EXPLAIN (COSTS OFF) {query}").fetchall()]
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    nodes = sum(1 for ln in plan if "Index Scan using " in ln or "Index Only Scan using " in ln)
    return f"{nodes}|{_one(dsn, query, settings)}"


def _crashes(cluster):
    return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")


BMS = ["SET enable_seqscan = off", "SET enable_indexscan = off", "SET enable_indexonlyscan = off",
       "SET pgcolumnar.enable_custom_scan = off"]
PAR_HZ = ["SET max_parallel_maintenance_workers = 4", "SET min_parallel_table_scan_size = '0'",
          "SET maintenance_work_mem = '256MB'", "SET client_min_messages = debug1"]


def _bitmap_plan(dsn, query):
    """The index a bitmap scan of QUERY reads, as "Bitmap Index Scan on <index>"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            for s in BMS:
                conn.execute(s)
            lines = [r[0] for r in conn.execute(f"EXPLAIN (COSTS OFF) {query}").fetchall()]
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    for line in lines:
        at = line.find("Bitmap Index Scan on ")
        if at >= 0:
            return " ".join(line[at:].split()[:5])
    return ""


def _size_verdict(before, after):
    """reclaimed, when AFTER is under half BEFORE"""
    if before and after and int(after) < int(before) // 2:
        return "reclaimed"
    return f"kept:{before}->{after}"


def _size(dsn, index):
    return _one(dsn, f"SELECT pg_relation_size('{index}')")


def _hz_count(sess, sql):
    """Under SESS's open snapshot, SQL's one value with the seq-scan settings."""
    try:
        for s in SEQ:
            sess.conn.execute(s)
        return str(sess.conn.execute(sql).fetchone()[0])
    except psycopg.Error as exc:
        return exc.sqlstate or query_error(str(exc))


def _hz_table(dsn, t, am):
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {t}")
        conn.execute(f"CREATE TABLE {t} (a int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g FROM generate_series(1, 100000) g")
        conn.execute(f"CREATE INDEX {t}_a ON {t} (a)")


def _hz_build(dsn, t, kind, settings=()):
    """The shell's hz_build(): hz takes a REPEATABLE READ snapshot, a > 10000 is deleted, and
    REINDEX INDEX CONCURRENTLY (or CREATE INDEX CONCURRENTLY, after a drop) runs while hz is
    open. -> (hz's count|DDL waited for hz|DDL outcome|validity|size verdict, DEBUG lines)"""
    hz, hzd = Sess(dsn, "hz"), Sess(dsn, "hzd")
    notices = []
    hzd.conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
    try:
        hz.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        hz.run("SELECT 1")
        _block(dsn, f"DELETE FROM {t} WHERE a > 10000")
        before = _size(dsn, f"{t}_a")
        if kind == "reindex":
            ddl = f"REINDEX INDEX CONCURRENTLY {t}_a"
        else:
            _block(dsn, f"DROP INDEX {t}_a")
            ddl = f"CREATE INDEX CONCURRENTLY {t}_a ON {t} (a)"
        for s in settings:
            hzd.run(s)
        hzd.start(ddl)
        wt = _waiting(dsn, "vxid", "hzd")
        hc = _hz_count(hz, f"SELECT count(*) FROM {t}")
        hz.run("COMMIT")
        hzd.join()
        out = (f"{hc}|{wt}|{hzd.outcome()}|{_indexes_of(dsn, t)}|"
               f"{_size_verdict(before, _size(dsn, f'{t}_a'))}")
        return out, notices
    finally:
        hz.close()
        hzd.close()


def _a_query(t):
    return f"SELECT count(*) || ':' || md5(string_agg(a::text, ',' ORDER BY a)) FROM {t} WHERE a > 0"


def _a_answers(dsn, t):
    """IOS plan|answer|bitmap plan|answer|index scan plan|answer, over a"""
    qa = _a_query(t)
    return (f"{_plan(dsn, IOS, qa)}|{_one(dsn, qa, IOS)}|{_bitmap_plan(dsn, qa)}|{_one(dsn, qa, BMS)}|"
            f"{_plan(dsn, IXS, qa)}|{_one(dsn, qa, IXS)}")


def _a_seq_as(dsn, t):
    s = _one(dsn, _a_query(t), SEQ)
    return f"Index Only Scan using {t}_a|{s}|Bitmap Index Scan on {t}_a|{s}|Index Scan using {t}_a|{s}"


def _hz_part(dsn, am):
    """The shell's hz_part(): REINDEX TABLE CONCURRENTLY of a two-partition table while hz
    is open. -> hz's count|waited|DDL|first partition's verdict|second's"""
    p = f"hq_{am}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {p}")
        conn.execute(f"CREATE TABLE {p} (a int) PARTITION BY RANGE (a)")
        conn.execute(f"CREATE TABLE {p}_1 PARTITION OF {p} FOR VALUES FROM (1) TO (50001) USING {am}")
        conn.execute(f"CREATE TABLE {p}_2 PARTITION OF {p} FOR VALUES FROM (50001) TO (100001) USING {am}")
        conn.execute(f"INSERT INTO {p} SELECT g FROM generate_series(1, 100000) g")
        conn.execute(f"CREATE INDEX {p}_a ON {p} (a)")
    hz, hzd = Sess(dsn, "hz"), Sess(dsn, "hzd")
    try:
        hz.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        hz.run("SELECT 1")
        _block(dsn, f"DELETE FROM {p} WHERE a % 10 <> 0")
        b1, b2 = _size(dsn, f"{p}_1_a_idx"), _size(dsn, f"{p}_2_a_idx")
        hzd.start(f"REINDEX TABLE CONCURRENTLY {p}")
        wt = _waiting(dsn, "vxid", "hzd")
        hc = _hz_count(hz, f"SELECT count(*) FROM {p}")
        hz.run("COMMIT")
        hzd.join()
        return (f"{hc}|{wt}|{hzd.outcome()}|{_size_verdict(b1, _size(dsn, f'{p}_1_a_idx'))}|"
                f"{_size_verdict(b2, _size(dsn, f'{p}_2_a_idx'))}")
    finally:
        hz.close()
        hzd.close()


def _xi_build(dsn, am):
    """The shell's xi_build() (#2380 review, B1): an idle READ COMMITTED transaction that
    holds an xid but no snapshot is open while the delete commits and REINDEX INDEX
    CONCURRENTLY runs. -> X held an xid|DDL outcome|validity|size verdict|rows through the index"""
    t = f"xi_{am}"
    _hz_table(dsn, t, am)
    _block(dsn, "CREATE TABLE IF NOT EXISTS xi_side (x int)")
    xi = Sess(dsn, "xi")
    try:
        xi.run("BEGIN")
        xi.run("INSERT INTO xi_side VALUES (1)")
        held = str(xi.conn.execute("SELECT txid_current() > 0").fetchone()[0]).lower()
        _block(dsn, f"DELETE FROM {t} WHERE a > 10000")
        before = _size(dsn, f"{t}_a")
        r = _block(dsn, f"REINDEX INDEX CONCURRENTLY {t}_a")
        out = (f"{held}|{r}|{_indexes_of(dsn, t)}|{_size_verdict(before, _size(dsn, f'{t}_a'))}|"
               f"{_one(dsn, f'SELECT count(*) FROM {t} WHERE a > 0', IOS)}")
        xi.run("COMMIT")
        return out
    finally:
        xi.close()


def _hz_writes(dsn, t, ddl):
    """The shell's hz_writes(): hz holds a snapshot older than a delete; the build is held at
    the gate while reader hr takes a snapshot and a writer deletes, inserts and updates.
    -> holds|writes|hr's and hz's counts|DDL|validity"""
    gate_ = None
    hz, hzd, hr = Sess(dsn, "hz"), Sess(dsn, "hzd"), Sess(dsn, "hr")
    try:
        hz.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        hz.run("SELECT 1")
        _block(dsn, f"DELETE FROM {t} WHERE k > 15000")
        gate_ = _gate(dsn)
        hzd.run("SET cic.gate = 'on'")
        hzd.start(ddl)
        h1 = _waiting(dsn, "gate", "hzd")
        hr.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        hr.run("SELECT 1")
        w1 = _block(dsn, f"DELETE FROM {t} WHERE k BETWEEN 1001 AND 1050; "
                         f"INSERT INTO {t} SELECT g, g FROM generate_series(100001, 100200) g; "
                         f"UPDATE {t} SET k = k + 200000 WHERE k BETWEEN 2001 AND 2100")
        gate_.run("SELECT pg_advisory_unlock(2099)")
        h2 = _waiting(dsn, "vxid", "hzd")
        rc = _hz_count(hr, f"SELECT count(*) FROM {t} WHERE k BETWEEN 1001 AND 1050")
        hr.run("COMMIT")
        h3 = _waiting(dsn, "vxid", "hzd")
        zc = _hz_count(hz, f"SELECT count(*) FROM {t} WHERE k > 15000")
        hz.run("COMMIT")
        hzd.join()
        return f"{h1}|{h2}|{h3}|{w1}|{rc}|{zc}|{hzd.outcome()}|{_indexes_of(dsn, t)}"
    finally:
        for s in (gate_, hz, hzd, hr):
            if s is not None:
                s.close()


WINDOW = "SELECT count(*) FROM {t} WHERE k BETWEEN 100001 AND 202100"


def _k_query(t):
    return f"SELECT count(*) || ':' || md5(string_agg(k::text, ',' ORDER BY k)) FROM {t} WHERE k > 0"


def _k_answers(dsn, t):
    """IOS|bitmap over k, by fetch over (k, v), and the window's rows by fetch"""
    qk, qw = _k_query(t), WINDOW.format(t=t)
    return (f"{_digest(dsn, IOS, t, 'k')}|{_bitmap_plan(dsn, qk)}|{_one(dsn, qk, BMS)}|{_rows_digest(dsn, IXS, t)}|"
            f"{_plan(dsn, IXS, qw)}|{_one(dsn, qw, IXS)}")


def _k_seq_as(dsn, t, idx):
    k = _value(_digest(dsn, SEQ, t, "k"))
    return (f"Index Only Scan using {idx}|{k}|Bitmap Index Scan on {idx}|{k}|Index Scan using {idx}|"
            f"{_value(_rows_digest(dsn, SEQ, t))}|Index Scan using {idx}|{_one(dsn, WINDOW.format(t=t), SEQ)}")


def _hz_unique(dsn, t, write):
    """The shell's hz_unique(): CIC UNIQUE while hz is open, after WRITE.
    -> waited for hz or finished first|DDL|validity"""
    hz, hzd = Sess(dsn, "hz"), Sess(dsn, "hzd")
    try:
        hz.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        hz.run("SELECT 1")
        _block(dsn, write)
        hzd.start(f"CREATE UNIQUE INDEX CONCURRENTLY {t}_u ON {t} (k)")
        st = "finished"
        for _ in range(300):
            if not hzd.thread.is_alive():
                break
            if _waiting(dsn, "vxid", "hzd", 1) == "waiting":
                st = "waiting"
                break
        hz.run("COMMIT")
        hzd.join()
        return f"{st}|{hzd.outcome()}|{_indexes_of(dsn, t)}"
    finally:
        hz.close()
        hzd.close()


def _hz_plain(dsn, t):
    """The shell's hz_plain(): hz's answers over k after a plain REINDEX, under its snapshot.
    -> IOS|bitmap|by fetch|seq"""
    qk = _k_query(t)
    hz = Sess(dsn, "hz")
    try:
        hz.run("BEGIN ISOLATION LEVEL REPEATABLE READ")
        hz.run("SELECT 1")
        _block(dsn, f"DELETE FROM {t} WHERE k > 15000; REINDEX INDEX {t}_k")
        out = []
        try:
            for settings in (IOS, BMS, IXS, SEQ):
                hz.conn.execute("RESET ALL")
                for s in settings:
                    hz.conn.execute(s)
                out.append(str(hz.conn.execute(qk).fetchone()[0]))
            hz.conn.execute("COMMIT")
        except psycopg.Error as exc:
            out.append(exc.sqlstate or query_error(str(exc)))
        return "|".join(out)
    finally:
        hz.close()


PART_WHERE = "v % 2 = 0 AND k > 0"
PT_K = "SELECT count(*) || ':' || md5(string_agg(k::text, ',' ORDER BY k)) FROM pt WHERE k > 0"
PT_V = "SELECT count(*) || ':' || md5(string_agg(v::text, ',' ORDER BY v)) FROM pt WHERE v > 0"
PT_R = "SELECT count(*) || ':' || md5(string_agg(k || '/' || v, ',' ORDER BY k, v)) FROM pt WHERE k > 0"


def _part_digest(dsn, settings, t):
    return _answer(dsn, settings, f"SELECT count(*) || ':' || md5(string_agg(k || '/' || v, ',' ORDER BY k, v)) "
                                  f"FROM {t} WHERE {PART_WHERE}")


NODUP = ("INSERT INTO {t} SELECT g, g FROM generate_series(9001, 9100) g; "
         "UPDATE {t} SET k = k + 20000 WHERE k BETWEEN 1 AND 100; "
         "INSERT INTO {t} VALUES (9101, 1); UPDATE {t} SET v = v + 1 WHERE k = 9101; "
         "DELETE FROM {t} WHERE k BETWEEN 200 AND 300; INSERT INTO {t} VALUES (250, -250)")


@pytest.fixture(scope="module")
def ic(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
        # no wait here may hang the module: a lock wait gives up after two minutes
        a.execute(f"ALTER DATABASE {DB} SET lock_timeout = '120s'")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        crashes_before = _crashes(pgc_cluster)
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for f in FUNCTIONS:
                conn.execute(f)
        r = {}
        for am in ("heap", "pgcolumnar"):
            t = f"id_{am}"
            _fresh(dsn, t, am)
            cic = Sess(dsn, "cic")
            cic.run(f"CREATE INDEX CONCURRENTLY {t}_k ON {t} (k)")
            cic.close()
            r[("idle", am)] = f"{cic.outcome()}|{_indexes_of(dsn, t)}"
            r[("idle ans", am)] = f"{_digest(dsn, IOS, t, 'k')}|{_rows_digest(dsn, IXS, t)}"
            r[("idle seq", am)] = _seq_as(dsn, t, f"{t}_k", f"{t}_k")
        for am in ("heap", "pgcolumnar"):
            t = f"ph_{am}"
            _fresh(dsn, t, am)
            c = _conc(dsn, t, f"CREATE INDEX CONCURRENTLY {t}_i ON {t} (k, (cic_gate(k)))")
            r[("ph holds", am)] = c["holds"]
            r[("ph writes", am)] = c["writes"]
            r[("ph", am)] = f"{c['ddl']}|{_indexes_of(dsn, t)}"
            r[("ph reader", am)] = c["reader"]
            r[("ph ans", am)] = f"{_digest(dsn, IOS, t, 'k')}|{_rows_digest(dsn, IXS, t)}"
            r[("ph seq", am)] = _seq_as(dsn, t, f"{t}_i", f"{t}_i")
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(f"DROP INDEX {t}_i")
                conn.execute(f"CREATE INDEX {t}_f ON {t} (k, (cic_gate(k)))")
            r[("ph fresh", am)] = f"{_digest(dsn, IOS, t, 'k')}|{_rows_digest(dsn, IXS, t)}"
        _fresh(dsn, "dv_pgcolumnar", "pgcolumnar")
        r["dv"] = _delvis(dsn, "dv_pgcolumnar").split("|")
        r["dv ans"] = f"{_digest(dsn, IOS, 'dv_pgcolumnar', 'k')}|{_rows_digest(dsn, IXS, 'dv_pgcolumnar')}"
        r["dv seq"] = _seq_as(dsn, "dv_pgcolumnar", "dv_pgcolumnar_i", "dv_pgcolumnar_i")
        for am in ("heap", "pgcolumnar"):
            t = f"pi_{am}"
            _fresh(dsn, t, am)
            r[("pi", am)] = _gated(dsn, t, f"CREATE INDEX CONCURRENTLY {t}_i ON {t} (k, (cic_gate(k))) WHERE v % 2 = 0",
                                   f"INSERT INTO {t} SELECT g, g / 3 FROM generate_series(100001, 100300) g; "
                                   f"UPDATE {t} SET v = v + 1 WHERE k BETWEEN 1 AND 200; "
                                   f"DELETE FROM {t} WHERE k BETWEEN 100001 AND 100010")
            r[("pi ans", am)] = _part_digest(dsn, IXS, t)
            r[("pi seq", am)] = f"Index Scan using {t}_i|{_value(_part_digest(dsn, SEQ, t))}"
            r[("pi rows", am)] = _value(_rows_digest(dsn, SEQ, t))
        for am in ("heap", "pgcolumnar"):
            _fresh(dsn, f"ud_{am}", am, 5000)
            r[("ud", am)] = _uniq(dsn, f"ud_{am}", f"INSERT INTO ud_{am} VALUES (2500, -1)")
            t = f"un_{am}"
            _fresh(dsn, t, am, 5000)
            r[("un", am)] = _uniq(dsn, t, NODUP.format(t=t))
            r[("un ans", am)] = f"{_digest(dsn, IOS, t, 'k')}|{_rows_digest(dsn, IXS, t)}"
            r[("un seq", am)] = _seq_as(dsn, t, f"{t}_u", f"{t}_u")
        for am in ("heap", "pgcolumnar"):
            ud = "|".join(r[("ud", am)].split("|")[:2])
            r[("lf", am)] = f"{ud}|{_leftover(dsn, f'ud_{am}')}"
        for am in ("heap", "pgcolumnar"):
            _fresh(dsn, f"ur_{am}", am, 5000)
            r[("ur", am)] = _ready(dsn, f"ur_{am}")
        for am in ("heap", "pgcolumnar"):
            _fresh(dsn, f"uv_{am}", am, 5000)
            r[("uv", am)] = _race(dsn, f"uv_{am}")
            _fresh(dsn, f"kk_{am}", am, 100)
            r[("kk", am)] = _kept_key(dsn, f"kk_{am}")
        for am in ("heap", "pgcolumnar"):
            _fresh(dsn, f"lo_{am}", am, 5000)
            r[("lo", am)] = _lockorder(dsn, f"lo_{am}")
        for am in ("heap", "pgcolumnar"):
            _fresh(dsn, f"ci_{am}", am, 5000)
            r[("ci", am)] = _cacheinval(dsn, f"ci_{am}")
        for am in ("heap", "pgcolumnar"):
            t = f"ri_{am}"
            _fresh(dsn, t, am)
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(f"CREATE INDEX {t}_i ON {t} (k, (cic_gate(k)))")
            c = _conc(dsn, t, f"REINDEX INDEX CONCURRENTLY {t}_i")
            r[("ri", am)] = f"{c['ddl']}|{_indexes_of(dsn, t)}|{c['holds']}|{c['writes']}|{c['reader']}"
            r[("ri ans", am)] = f"{_digest(dsn, IOS, t, 'k')}|{_rows_digest(dsn, IXS, t)}"
            r[("ri seq", am)] = _seq_as(dsn, t, f"{t}_i", f"{t}_i")
            t = f"rt_{am}"
            _fresh(dsn, t, am)
            with psycopg.connect(dsn, autocommit=True) as conn:
                # the gated index last, so core validates it last (see the shell)
                conn.execute(f"CREATE INDEX {t}_v ON {t} (v)")
                conn.execute(f"CREATE INDEX {t}_i ON {t} (k, (cic_gate(k)))")
            c = _conc(dsn, t, f"REINDEX TABLE CONCURRENTLY {t}")
            r[("rt", am)] = f"{c['ddl']}|{_indexes_of(dsn, t)}|{c['holds']}|{c['writes']}|{c['reader']}"
            r[("rt ans", am)] = (f"{_digest(dsn, IOS, t, 'k')}|{_rows_digest(dsn, IXS, t)}|"
                                 f"{_digest(dsn, IOS, t, 'v')}")
            r[("rt seq", am)] = (f"{_seq_as(dsn, t, f'{t}_i', f'{t}_i')}|Index Only Scan using {t}_v|"
                                 f"{_value(_digest(dsn, SEQ, t, 'v'))}")
        r["reindexed rows"] = {am: f"{_value(_rows_digest(dsn, SEQ, f'ri_{am}'))}|"
                                   f"{_value(_rows_digest(dsn, SEQ, f'rt_{am}'))}"
                               for am in ("heap", "pgcolumnar")}
        # the reclaim arms hold a snapshot older than the delete (#2379); see the shell
        for am in ("heap", "pgcolumnar"):
            _hz_table(dsn, f"rc_{am}", am)
            r[("reclaim", am)] = _hz_build(dsn, f"rc_{am}", "reindex")[0].split("|")
            _hz_table(dsn, f"hc_{am}", am)
            r[("hc", am)] = _hz_build(dsn, f"hc_{am}", "cic")[0].split("|")
        r["reclaim rows"] = _one(dsn, "SELECT count(*) FROM rc_pgcolumnar WHERE a > 0", IOS)
        r["hz ans"] = f"{_a_answers(dsn, 'rc_pgcolumnar')}|{_a_answers(dsn, 'hc_pgcolumnar')}"
        r["hz seq"] = f"{_a_seq_as(dsn, 'rc_pgcolumnar')}|{_a_seq_as(dsn, 'hc_pgcolumnar')}"
        for am in ("heap", "pgcolumnar"):
            _hz_table(dsn, f"hp_{am}", am)
            out, notices = _hz_build(dsn, f"hp_{am}", "reindex", PAR_HZ)
            r[("hp", am)] = out.split("|")
            r[("hp branch", am)] = next((m[len("columnar: "):m.find(" projecting")] for m in notices
                                         if m.startswith(f'columnar: parallel index build on "hp_{am}_a_ccnew"')), "")
        r["hp ans"] = _a_answers(dsn, "hp_pgcolumnar")
        r["hp seq"] = _a_seq_as(dsn, "hp_pgcolumnar")
        for am in ("heap", "pgcolumnar"):
            r[("hq", am)] = _hz_part(dsn, am)
        for am in ("heap", "pgcolumnar"):
            r[("xi", am)] = _xi_build(dsn, am)
        hq = _a_query("hq_pgcolumnar")
        r["hq ans"] = f"{_pt_answer(dsn, IOS, hq)}|{_pt_answer(dsn, IXS, hq)}"
        r["hq seq"] = f"2|{_one(dsn, hq, SEQ)}|2|{_one(dsn, hq, SEQ)}"
        for am in ("heap", "pgcolumnar"):
            t = f"hw_{am}"
            _fresh(dsn, t, am)
            r[("hw", am)] = _hz_writes(dsn, t, f"CREATE INDEX CONCURRENTLY {t}_i ON {t} (k, (cic_gate(k)))").split("|")
            r[("hw ans", am)] = _k_answers(dsn, t)
            r[("hw seq", am)] = _k_seq_as(dsn, t, f"{t}_i")
            t = f"hx_{am}"
            _fresh(dsn, t, am)
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(f"CREATE INDEX {t}_i ON {t} (k, (cic_gate(k)))")
            r[("hx", am)] = _hz_writes(dsn, t, f"REINDEX INDEX CONCURRENTLY {t}_i").split("|")
            r[("hx ans", am)] = _k_answers(dsn, t)
            r[("hx seq", am)] = _k_seq_as(dsn, t, f"{t}_i")
            r[("hwx rows", am)] = f"{_value(_rows_digest(dsn, SEQ, f'hw_{am}'))}|{_value(_rows_digest(dsn, SEQ, f'hx_{am}'))}"
        for am in ("heap", "pgcolumnar"):
            _fresh(dsn, f"hu_{am}", am, 5000)
            r[("hu", am)] = _hz_unique(dsn, f"hu_{am}", f"DELETE FROM hu_{am} WHERE k BETWEEN 2401 AND 2500; "
                                                        f"INSERT INTO hu_{am} SELECT g, -g FROM generate_series(2401, 2500) g")
            _fresh(dsn, f"hd_{am}", am, 5000)
            r[("hd", am)] = _hz_unique(dsn, f"hd_{am}", f"INSERT INTO hd_{am} VALUES (2500, -1)")
        r["hu ans"] = f"{_digest(dsn, IOS, 'hu_pgcolumnar', 'k')}|{_rows_digest(dsn, IXS, 'hu_pgcolumnar')}"
        r["hu seq"] = _seq_as(dsn, "hu_pgcolumnar", "hu_pgcolumnar_u", "hu_pgcolumnar_u")
        for am in ("heap", "pgcolumnar"):
            t = f"hn_{am}"
            _fresh(dsn, t, am)
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute(f"CREATE INDEX {t}_k ON {t} (k)")
            r[("hn", am)] = _hz_plain(dsn, t).split("|")
            r[("hn plans", am)] = (f"{_plan(dsn, IOS, f'SELECT count(*) FROM {t} WHERE k > 0')}|"
                                   f"{_bitmap_plan(dsn, f'SELECT count(*) FROM {t} WHERE k > 0')}|"
                                   f"{_plan(dsn, IXS, f'SELECT k FROM {t} WHERE k > 0')}")
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("CREATE TABLE pt (k int, v int) PARTITION BY RANGE (k)")
            conn.execute("CREATE TABLE pt_c1 PARTITION OF pt FOR VALUES FROM (1) TO (10001) USING pgcolumnar")
            conn.execute("CREATE TABLE pt_c2 PARTITION OF pt FOR VALUES FROM (10001) TO (20001) USING pgcolumnar")
            conn.execute("CREATE TABLE pt_h PARTITION OF pt FOR VALUES FROM (20001) TO (30001) USING heap")
            conn.execute("INSERT INTO pt SELECT g, g FROM generate_series(1, 30000) g")
            conn.execute("DELETE FROM pt WHERE k % 7 = 0")
            conn.execute("CREATE INDEX pt_v ON pt (v)")
            conn.execute("CREATE UNIQUE INDEX pt_k ON pt (k)")
        parts = "('pt_c1'::regclass, 'pt_c2'::regclass, 'pt_h'::regclass)"
        last = _one(dsn, f"SELECT max(indexrelid::int8) FROM pg_index WHERE indrelid IN {parts}") or "0"
        ddl = _state(dsn, "REINDEX TABLE CONCURRENTLY pt")
        # a rebuilt index is a new one: core swaps the _ccnew index in under the old name
        new = _one(dsn, f"SELECT count(*) FROM pg_index WHERE indrelid IN {parts} AND indexrelid::int8 > {last}")
        idx = _one(dsn, "SELECT string_agg(c.relname || ':' || i.indisvalid, ',' ORDER BY c.relname) "
                        "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid IN "
                        "('pt'::regclass, 'pt_c1'::regclass, 'pt_c2'::regclass, 'pt_h'::regclass)")
        # only the partitioned table's own: an earlier arm's failure may have left one elsewhere
        cc = _one(dsn, "SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid IN "
                       "('pt'::regclass, 'pt_c1'::regclass, 'pt_c2'::regclass, 'pt_h'::regclass) "
                       "AND c.relname LIKE '%ccnew%'")
        r["pt"] = f"{ddl}|{idx}|{cc}"
        r["pt ans"] = (f"rebuilt {new}|{_pt_answer(dsn, IOS, PT_K)}|{_pt_answer(dsn, IOS, PT_V)}|{_pt_answer(dsn, IXS, PT_R)}")
        r["pt seq"] = f"rebuilt 6|3|{_one(dsn, PT_K, SEQ)}|3|{_one(dsn, PT_V, SEQ)}|3|{_one(dsn, PT_R, SEQ)}"
        for verb, sql in (("compact_rewrite", "SELECT pgcolumnar.compact_rewrite('rw_compact_rewrite', 0.0)"),
                          ("recluster", "SELECT pgcolumnar.recluster('rw_recluster', 'v')")):
            _fresh(dsn, f"rw_{verb}", "pgcolumnar")
            r[("rw", verb)] = _rwcic(dsn, f"rw_{verb}", sql).split("|")
        r["crashes"] = _crashes(pgc_cluster) - crashes_before
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- an idle table -----------------------------------------------------------------------

def test_idle_heap_control(ic, expect):
    expect.text(ic[("idle", "heap")], "ok|id_heap_k:true",
                "heap control: CREATE INDEX CONCURRENTLY on an idle table leaves a valid index")


def test_idle_heap_control_answers(ic, expect):
    expect.text(ic[("idle ans", "heap")], ic[("idle seq", "heap")],
                "heap control: on the idle table, an Index Only Scan and an Index Scan through it answer as a seq scan does (md5)")


def test_idle_columnar_valid(ic, expect):
    expect.text(ic[("idle", "pgcolumnar")], "ok|id_pgcolumnar_k:true",
                "CREATE INDEX CONCURRENTLY on an idle columnar table leaves a valid index")


def test_idle_same_rows_as_heap(ic, expect):
    expect.text(_rows_of(ic[("idle seq", "pgcolumnar")]), _rows_of(ic[("idle seq", "heap")]),
                "premise: the idle columnar table holds the same rows as its heap control")


def test_idle_columnar_answers(ic, expect):
    expect.text(ic[("idle ans", "pgcolumnar")], ic[("idle seq", "pgcolumnar")],
                "on the idle columnar table, an Index Only Scan and an Index Scan through it answer as a seq scan does (md5)")


# ---- writes landed in each phase -----------------------------------------------------------

def test_phases_held(ic, expect):
    expect.text(ic[("ph holds", "pgcolumnar")], "waiting|waiting|waiting",
                "the build is held in phase 1, core waits for the open writer in phase 2, and validate is held in phase 3")


def test_phase_writes_landed(ic, expect):
    expect.text(ic[("ph writes", "pgcolumnar")], "ok|ok|ok|ok",
                "premise: every write landed (phase 1, phase 3, the phase-3 delete, and the open writer's)")


def test_phases_heap_control_valid(ic, expect):
    expect.text(ic[("ph", "heap")], "ok|ph_heap_i:true",
                "heap control: CREATE INDEX CONCURRENTLY with writes in each phase leaves a valid index")


def test_phases_columnar_valid(ic, expect):
    expect.text(ic[("ph", "pgcolumnar")], "ok|ph_pgcolumnar_i:true",
                "CREATE INDEX CONCURRENTLY with writes in each phase leaves a valid columnar index")


def test_phases_same_rows_as_heap(ic, expect):
    expect.text(_rows_of(ic[("ph seq", "pgcolumnar")]), _rows_of(ic[("ph seq", "heap")]),
                "premise: the columnar table and its heap control hold the same rows after the writes")


def test_phases_heap_control_answers(ic, expect):
    expect.text(ic[("ph ans", "heap")], ic[("ph seq", "heap")],
                "heap control: the index built with writes in each phase answers as a seq scan does, index-only and by fetch (md5)")


def test_phases_columnar_answers(ic, expect):
    expect.text(ic[("ph ans", "pgcolumnar")], ic[("ph seq", "pgcolumnar")],
                "the columnar index built with writes in each phase answers as a seq scan does, index-only and by fetch (md5)")


def test_phases_fresh_index_agrees(ic, expect):
    expect.text(ic[("ph fresh", "pgcolumnar")], ic[("ph ans", "pgcolumnar")].replace("ph_pgcolumnar_i", "ph_pgcolumnar_f"),
                "a fresh non-concurrent index over the same rows gives the same answers as the concurrent one")


def test_phases_heap_control_reader(ic, expect):
    expect.text(ic[("ph reader", "heap")], "50|50|Index Scan using ph_heap_i",
                "heap control: a snapshot newer than the reference snapshot finds through the index the rows deleted after it")


def test_phases_columnar_reader(ic, expect):
    expect.text(ic[("ph reader", "pgcolumnar")], "50|50|Index Scan using ph_pgcolumnar_i",
                "a snapshot newer than the reference snapshot finds through the columnar index the rows deleted after it")


# ---- a delete the reference snapshot does not see ---------------------------------------

def test_delete_after_reference_held(ic, expect):
    expect.text("|".join(ic["dv"][0:3]), "waiting|held|held",
                "the build is held in phase 1, and validate is held before its first row group until after the delete has committed")


def test_delete_after_reference_writes(ic, expect):
    expect.text("|".join(ic["dv"][3:5]), "ok|ok",
                "premise: the build-time insert and the delete during the validate hold both committed")


def test_delete_after_reference_valid(ic, expect):
    expect.text("|".join(ic["dv"][5:7]), "ok|dv_pgcolumnar_i:true",
                "a delete committed after the reference snapshot, before validate reads the row group, leaves a valid columnar index")


def test_delete_after_reference_reader(ic, expect):
    expect.text("|".join(ic["dv"][7:10]), "50|50|Index Scan using dv_pgcolumnar_i",
                "a snapshot older than that delete finds through the columnar index the rows it deleted")


def test_delete_after_reference_answers(ic, expect):
    expect.text(ic["dv ans"], ic["dv seq"],
                "the index built across that delete answers as a seq scan does, index-only and by fetch (md5)")


# ---- a partial index whose predicate column is not an index column ------------------------

def test_partial_heap_control_valid(ic, expect):
    expect.text(ic[("pi", "heap")], "ok|pi_heap_i:true|waiting|ok",
                "heap control: CIC of a partial index whose predicate column is not an index column, with writes during the build, leaves a valid index")


def test_partial_columnar_valid(ic, expect):
    expect.text(ic[("pi", "pgcolumnar")], "ok|pi_pgcolumnar_i:true|waiting|ok",
                "CIC of a partial columnar index whose predicate column is not an index column, with writes during the build, leaves a valid index")


def test_partial_heap_control_answers(ic, expect):
    expect.text(ic[("pi ans", "heap")], ic[("pi seq", "heap")],
                "heap control: that partial index answers as a seq scan does (md5)")


def test_partial_columnar_answers(ic, expect):
    expect.text(ic[("pi ans", "pgcolumnar")], ic[("pi seq", "pgcolumnar")],
                "that partial columnar index holds exactly the rows its predicate admits: it answers as a seq scan does (md5)")


def test_partial_same_rows_as_heap(ic, expect):
    expect.text(ic[("pi rows", "pgcolumnar")], ic[("pi rows", "heap")],
                "premise: the partial-index columnar table holds the same rows as its heap control")


# ---- CREATE UNIQUE INDEX CONCURRENTLY ------------------------------------------------------

def test_unique_duplicate_heap_control(ic, expect):
    expect.text(ic[("ud", "heap")], "23505|ud_heap_u:false|waiting|ok",
                "heap control: CIC UNIQUE with a duplicate committed during the build fails (23505) and leaves an invalid index")


def test_unique_duplicate_columnar(ic, expect):
    expect.text(ic[("ud", "pgcolumnar")], "23505|ud_pgcolumnar_u:false|waiting|ok",
                "CIC UNIQUE on columnar with a duplicate committed during the build fails (23505) and leaves an invalid index, as heap does")


def test_unique_no_duplicate_heap_control(ic, expect):
    expect.text(ic[("un", "heap")], "ok|un_heap_u:true|waiting|ok",
                "heap control: CIC UNIQUE with inserts, updates, an insert then update of one key, and a deleted key reused during the build succeeds")


def test_unique_no_duplicate_columnar(ic, expect):
    expect.text(ic[("un", "pgcolumnar")], "ok|un_pgcolumnar_u:true|waiting|ok",
                "CIC UNIQUE on columnar with inserts, updates, an insert then update of one key, and a deleted key reused during the build succeeds")


def test_unique_answers(ic, expect):
    expect.text(ic[("un ans", "pgcolumnar")], ic[("un seq", "pgcolumnar")],
                "the unique index built during those writes answers as a seq scan does (md5)")


def test_unique_same_rows_as_heap(ic, expect):
    expect.text(_rows_of(ic[("un seq", "pgcolumnar")]), _rows_of(ic[("un seq", "heap")]),
                "premise: the columnar table and its heap control hold the same rows after the unique-build writes")


def test_leftover_heap_control(ic, expect):
    expect.text(ic[("lf", "heap")], "23505|ud_heap_u:false|ok|23505|23505|ok|55P03|1|ok",
                "heap control: after a failed CIC UNIQUE, the invalid index left behind refuses duplicates (23505) and blocks only an inserter of the same key")


def test_leftover_columnar(ic, expect):
    expect.text(ic[("lf", "pgcolumnar")], "23505|ud_pgcolumnar_u:false|ok|23505|23505|ok|55P03|1|ok",
                "after a failed CIC UNIQUE on columnar, the invalid index left behind refuses duplicates (23505) and blocks only an inserter of the same key, as on heap")


def test_ready_inserters_heap_control(ic, expect):
    expect.text(ic[("ur", "heap")], "55P03|ok|ur_heap_u:true|1|waiting|waiting|ok",
                "heap control: while CIC UNIQUE waits for an older snapshot, a second inserter of a key another inserter holds mid-statement waits (55P03)")


def test_ready_inserters_columnar(ic, expect):
    expect.text(ic[("ur", "pgcolumnar")], "55P03|ok|ur_pgcolumnar_u:true|1|waiting|waiting|ok",
                "while CIC UNIQUE waits for an older snapshot, a second inserter of a key another inserter holds mid-statement waits (55P03), as on heap")


def test_validate_race_heap_control(ic, expect):
    expect.text(ic[("uv", "heap")], "waiting|23505|uv_heap_u:false|2|waiting|waiting|waiting|waiting|ok",
                "heap control: validate inserting a key that a mid-statement inserter holds waits for it, then fails (23505)")


def test_validate_race_columnar(ic, expect):
    expect.text(ic[("uv", "pgcolumnar")], "waiting|23505|uv_pgcolumnar_u:false|2|waiting|waiting|waiting|waiting|ok",
                "validate inserting a key that a mid-statement inserter holds waits for it, then fails (23505), as heap does")


def test_kept_key_heap_control(ic, expect):
    expect.text(ic[("kk", "heap")], "h|23505|kk_heap_u:false|2|waiting|ready|waiting|ok",
                "heap control: CIC UNIQUE over two rows of one key, one of which an UPDATE that keeps the key replaces while validate runs, fails (23505)")


def test_kept_key_columnar(ic, expect):
    expect.text(ic[("kk", "pgcolumnar")], "t1|23505|kk_pgcolumnar_u:false|2|waiting|ready|waiting|ok",
                "CIC UNIQUE over two rows of one key, one of which an UPDATE that keeps the key replaces while validate runs, waits for the UPDATE and fails (23505), and never leaves a valid index over both")


def test_lock_order_heap_control(ic, expect):
    expect.text(ic[("lo", "heap")], "23505,ok|ok|lo_heap_a:true,lo_heap_b:true|1|waiting|waiting|waiting|waiting|waiting|ok",
                "heap control: two inserters of one row's keys in two unique indexes, one of them built concurrently meanwhile, serialize: one inserts, one fails (23505), no deadlock")


def test_lock_order_columnar(ic, expect):
    expect.text(ic[("lo", "pgcolumnar")],
                "23505,ok|ok|lo_pgcolumnar_a:true,lo_pgcolumnar_b:true|1|waiting|waiting|waiting|waiting|waiting|ok",
                "two inserters of one row's keys in two unique columnar indexes, one of them built concurrently meanwhile, serialize: one inserts, one fails (23505), no deadlock")


def test_cache_invalidation_heap_control(ic, expect):
    expect.text(ic[("ci", "heap")], "ok,ok,ok|waiting,waiting,waiting|0",
                "heap control: an inserter that waited out a conflict across an ANALYZE of the table inserts, in each of three rounds")


def test_cache_invalidation_columnar(ic, expect):
    expect.text(ic[("ci", "pgcolumnar")], "ok,ok,ok|waiting,waiting,waiting|0",
                "an inserter that waited for one unique index's key lock across an ANALYZE of the table computes the next index's plpgsql key and inserts, in each of three rounds")


# ---- REINDEX CONCURRENTLY ------------------------------------------------------------------

def test_reindex_index_heap_control(ic, expect):
    expect.text(ic[("ri", "heap")], "ok|ri_heap_i:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using ri_heap_i",
                "heap control: REINDEX INDEX CONCURRENTLY with writes in each phase leaves one valid index and no _ccnew")


def test_reindex_index_columnar(ic, expect):
    expect.text(ic[("ri", "pgcolumnar")],
                "ok|ri_pgcolumnar_i:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using ri_pgcolumnar_i",
                "REINDEX INDEX CONCURRENTLY with writes in each phase leaves one valid columnar index and no _ccnew")


def test_reindex_index_answers(ic, expect):
    expect.text(ic[("ri ans", "pgcolumnar")], ic[("ri seq", "pgcolumnar")],
                "the index REINDEX INDEX CONCURRENTLY rebuilt answers as a seq scan does (md5)")


def test_reindex_table_heap_control(ic, expect):
    expect.text(ic[("rt", "heap")],
                "ok|rt_heap_i:true,rt_heap_v:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using rt_heap_i",
                "heap control: REINDEX TABLE CONCURRENTLY with writes in each phase leaves both indexes valid and no _ccnew")


def test_reindex_table_columnar(ic, expect):
    expect.text(ic[("rt", "pgcolumnar")],
                "ok|rt_pgcolumnar_i:true,rt_pgcolumnar_v:true|waiting|waiting|waiting|ok|ok|ok|ok|50|50|Index Scan using rt_pgcolumnar_i",
                "REINDEX TABLE CONCURRENTLY with writes in each phase leaves both columnar indexes valid and no _ccnew")


def test_reindex_table_answers(ic, expect):
    expect.text(ic[("rt ans", "pgcolumnar")], ic[("rt seq", "pgcolumnar")],
                "both indexes REINDEX TABLE CONCURRENTLY rebuilt answer as a seq scan does (md5)")


def test_reindexed_same_rows_as_heap(ic, expect):
    expect.text(ic["reindexed rows"]["pgcolumnar"], ic["reindexed rows"]["heap"],
                "premise: the reindexed columnar tables hold the same rows as their heap controls")


def test_reindex_concurrently_reclaims(ic, expect):
    expect.text(f"{ic[('reclaim', 'pgcolumnar')][4]}|{ic[('reclaim', 'heap')][4]}|{ic['reclaim rows']}", "reclaimed|reclaimed|10000",
                "REINDEX INDEX CONCURRENTLY after a committed delete of most rows reclaims their entries, as heap's does")


# ---- a snapshot held elsewhere during a concurrent build (#2379) ------------------------

def test_held_snapshot_premise(ic, expect):
    got = "|".join("|".join(ic[(arm, am)][0:2]) for am in ("pgcolumnar", "heap") for arm in ("reclaim", "hc"))
    expect.text(got, "100000|waiting|100000|waiting|100000|waiting|100000|waiting",
                "premise: the held snapshot is older than the delete, and REINDEX INDEX and CREATE INDEX CONCURRENTLY wait for it after their build, on columnar and heap")


def test_held_snapshot_reindex_heap_control_valid(ic, expect):
    expect.text("|".join(ic[("reclaim", "heap")][2:4]), "ok|rc_heap_a:true",
                "heap control: with a snapshot older than the delete held elsewhere, REINDEX INDEX CONCURRENTLY leaves a valid index")


def test_held_snapshot_reindex_valid(ic, expect):
    expect.text("|".join(ic[("reclaim", "pgcolumnar")][2:4]), "ok|rc_pgcolumnar_a:true",
                "with a snapshot older than the delete held elsewhere, REINDEX INDEX CONCURRENTLY leaves a valid columnar index")


def test_held_snapshot_cic_heap_control(ic, expect):
    expect.text("|".join(ic[("hc", "heap")][2:5]), "ok|hc_heap_a:true|reclaimed",
                "heap control: with a snapshot older than the delete held elsewhere, CREATE INDEX CONCURRENTLY leaves a valid index without the deleted rows' entries")


def test_held_snapshot_cic_reclaims(ic, expect):
    expect.text("|".join(ic[("hc", "pgcolumnar")][2:5]), "ok|hc_pgcolumnar_a:true|reclaimed",
                "with a snapshot older than the delete held elsewhere, CREATE INDEX CONCURRENTLY leaves a valid columnar index without the deleted rows' entries, as heap's")


def test_held_snapshot_answers(ic, expect):
    expect.text(ic["hz ans"], ic["hz seq"],
                "the columnar indexes REINDEX INDEX and CREATE INDEX CONCURRENTLY built with that snapshot held answer as a seq scan does: index-only, bitmap and by fetch (md5)")


def test_held_snapshot_parallel_premise(ic, expect):
    expect.text(f"{ic[('hp branch', 'pgcolumnar')]}|{'|'.join(ic[('hp', 'pgcolumnar')][0:2])}",
                'parallel index build on "hp_pgcolumnar_a_ccnew"|100000|waiting',
                "premise: with parallel maintenance workers, REINDEX INDEX CONCURRENTLY of the columnar index takes the parallel branch, and waits for the held snapshot")


def test_held_snapshot_parallel_heap_control(ic, expect):
    expect.text("|".join(ic[("hp", "heap")][1:5]), "waiting|ok|hp_heap_a:true|reclaimed",
                "heap control: a parallel REINDEX INDEX CONCURRENTLY with a snapshot older than the delete held elsewhere reclaims the deleted rows' entries")


def test_held_snapshot_parallel_reclaims(ic, expect):
    expect.text("|".join(ic[("hp", "pgcolumnar")][2:5]), "ok|hp_pgcolumnar_a:true|reclaimed",
                "a parallel REINDEX INDEX CONCURRENTLY of a columnar index with a snapshot older than the delete held elsewhere reclaims the deleted rows' entries, as heap's does")


def test_held_snapshot_parallel_answers(ic, expect):
    expect.text(ic["hp ans"], ic["hp seq"],
                "the columnar index the parallel REINDEX INDEX CONCURRENTLY built answers as a seq scan does: index-only, bitmap and by fetch (md5)")


def test_held_snapshot_partitioned_heap_control(ic, expect):
    expect.text(ic[("hq", "heap")], "100000|waiting|ok|reclaimed|reclaimed",
                "heap control: REINDEX TABLE CONCURRENTLY on a partitioned table, with a snapshot older than the delete held elsewhere, reclaims the deleted rows' entries in each partition")


def test_held_snapshot_partitioned_reclaims(ic, expect):
    expect.text(ic[("hq", "pgcolumnar")], "100000|waiting|ok|reclaimed|reclaimed",
                "REINDEX TABLE CONCURRENTLY on a partitioned columnar table, with a snapshot older than the delete held elsewhere, reclaims the deleted rows' entries in each partition, as heap's does")


def test_xid_holder_reindex_heap_control(ic, expect):
    expect.text(ic[("xi", "heap")], "true|ok|xi_heap_a:true|reclaimed|10000",
                "heap control: REINDEX INDEX CONCURRENTLY while an idle transaction that holds an xid is open reclaims the deleted rows' entries")


def test_xid_holder_reindex_reclaims(ic, expect):
    expect.text(ic[("xi", "pgcolumnar")], "true|ok|xi_pgcolumnar_a:true|reclaimed|10000",
                "REINDEX INDEX CONCURRENTLY of a columnar index while an idle transaction that holds an xid is open reclaims the deleted rows' entries, as heap's does")


def test_held_snapshot_partitioned_answers(ic, expect):
    expect.text(ic["hq ans"], ic["hq seq"],
                "the partition indexes it rebuilt answer as a seq scan does, index-only and by fetch (md5)")


def test_held_snapshot_writes_premise(ic, expect):
    expect.text(f"{'|'.join(ic[('hw', 'pgcolumnar')][0:6])}|{'|'.join(ic[('hx', 'pgcolumnar')][0:6])}",
                "waiting|waiting|waiting|ok|42|4285|waiting|waiting|waiting|ok|42|4285",
                "premise: the build is held at the gate, then waits for the reader that sees the deleted rows and for the held snapshot; the writes landed; both snapshots saw their rows")


def test_held_snapshot_writes_heap_control(ic, expect):
    expect.text(f"{'|'.join(ic[('hw', 'heap')][0:8])}|{'|'.join(ic[('hx', 'heap')][6:8])}",
                "waiting|waiting|waiting|ok|42|4285|ok|hw_heap_i:true|ok|hx_heap_i:true",
                "heap control: CREATE INDEX and REINDEX INDEX CONCURRENTLY with writes during the build and a snapshot older than a delete held elsewhere leave valid indexes")


def test_held_snapshot_writes_valid(ic, expect):
    expect.text(f"{'|'.join(ic[('hw', 'pgcolumnar')][6:8])}|{'|'.join(ic[('hx', 'pgcolumnar')][6:8])}",
                "ok|hw_pgcolumnar_i:true|ok|hx_pgcolumnar_i:true",
                "CREATE INDEX and REINDEX INDEX CONCURRENTLY with writes during the build and a snapshot older than a delete held elsewhere leave valid columnar indexes")


def test_held_snapshot_writes_heap_control_answers(ic, expect):
    expect.text(f"{ic[('hw ans', 'heap')]}|{ic[('hx ans', 'heap')]}", f"{ic[('hw seq', 'heap')]}|{ic[('hx seq', 'heap')]}",
                "heap control: those indexes answer as a seq scan does, and find the rows inserted and updated during the build (md5)")


def test_held_snapshot_writes_answers(ic, expect):
    expect.text(f"{ic[('hw ans', 'pgcolumnar')]}|{ic[('hx ans', 'pgcolumnar')]}",
                f"{ic[('hw seq', 'pgcolumnar')]}|{ic[('hx seq', 'pgcolumnar')]}",
                "the columnar indexes built with writes during the build and that snapshot held answer as a seq scan does: index-only, bitmap and by fetch, and find the rows inserted and updated during the build (md5)")


def test_held_snapshot_writes_same_rows_as_heap(ic, expect):
    expect.text(ic[("hwx rows", "pgcolumnar")], ic[("hwx rows", "heap")],
                "premise: the columnar tables and their heap controls hold the same rows after those writes")


def test_held_snapshot_unique_reused_heap_control(ic, expect):
    expect.text(ic[("hu", "heap")], "waiting|ok|hu_heap_u:true",
                "heap control: with a snapshot older than a delete held elsewhere, CIC UNIQUE over keys deleted and inserted again succeeds")


def test_held_snapshot_unique_reused(ic, expect):
    expect.text(ic[("hu", "pgcolumnar")], "waiting|ok|hu_pgcolumnar_u:true",
                "with a snapshot older than a delete held elsewhere, CIC UNIQUE on columnar over keys deleted and inserted again succeeds (no false 23505), as on heap")


def test_held_snapshot_unique_duplicate_heap_control(ic, expect):
    expect.text(ic[("hd", "heap")], "finished|23505|hd_heap_u:false",
                "heap control: with a snapshot held elsewhere, CIC UNIQUE over a duplicate committed before the build fails in the build (23505)")


def test_held_snapshot_unique_duplicate(ic, expect):
    expect.text(ic[("hd", "pgcolumnar")], "finished|23505|hd_pgcolumnar_u:false",
                "with a snapshot held elsewhere, CIC UNIQUE on columnar over a duplicate committed before the build fails in the build (23505), as on heap")


def test_held_snapshot_unique_answers(ic, expect):
    expect.text(ic["hu ans"], ic["hu seq"],
                "the columnar unique index built over the reused keys answers as a seq scan does (md5)")


def test_held_snapshot_plain_reindex_premise(ic, expect):
    expect.text(f"{ic[('hn plans', 'pgcolumnar')]}|{ic[('hn', 'pgcolumnar')][3].split(':')[0]}",
                "Index Only Scan using hn_pgcolumnar_k|Bitmap Index Scan on hn_pgcolumnar_k|Index Scan using hn_pgcolumnar_k|17143",
                "premise: the plain REINDEX's index is the one an index-only, a bitmap and an index scan read, and the held snapshot still sees the deleted rows")


def test_held_snapshot_plain_reindex_heap_control(ic, expect):
    hn = ic[("hn", "heap")]
    expect.text("|".join(hn[0:3]), f"{hn[3]}|{hn[3]}|{hn[3]}",
                "heap control: after a plain REINDEX, a snapshot older than the delete finds every row it sees through the index, three ways (md5)")


def test_held_snapshot_plain_reindex(ic, expect):
    hn = ic[("hn", "pgcolumnar")]
    expect.text("|".join(hn[0:3]), f"{hn[3]}|{hn[3]}|{hn[3]}",
                "after a plain REINDEX of a columnar index, a snapshot older than the delete finds every row it sees through the index: index-only, bitmap and by fetch (md5)")


def test_reindex_partitioned(ic, expect):
    expect.text(ic["pt"],
                "ok|pt_c1_k_idx:true,pt_c1_v_idx:true,pt_c2_k_idx:true,pt_c2_v_idx:true,pt_h_k_idx:true,pt_h_v_idx:true,pt_k:true,pt_v:true|0",
                "REINDEX TABLE CONCURRENTLY on a partitioned table with columnar and heap partitions leaves every index valid and no _ccnew")


def test_reindex_partitioned_answers(ic, expect):
    expect.text(ic["pt ans"], ic["pt seq"],
                "the partition indexes REINDEX TABLE CONCURRENTLY rebuilt answer as a seq scan does, index-only and by fetch (md5)")


# ---- a rewrite verb run by hand during a concurrent build ----------------------------------

VERBS = ["compact_rewrite", "recluster"]


@pytest.mark.parametrize("verb", VERBS)
def test_rewrite_during_build_waits(ic, expect, verb):
    expect.text("|".join(ic[("rw", verb)][0:4]), "held|waiting|held|1min",
                f"a {verb} run by hand waits for the table's lock while the build is still held in validate, "
                f"with the verb's deadlock_timeout read back as 1min")


@pytest.mark.parametrize("verb", VERBS)
def test_rewrite_during_build_deadlocks(ic, expect, verb):
    expect.text("|".join(ic[("rw", verb)][4:7]), f"40P01|rw_{verb}_i:false|ok",
                f"a {verb} run by hand during a concurrent build deadlocks with it: the build fails (40P01) "
                f"and leaves its index invalid, and the {verb} succeeds")


@pytest.mark.parametrize("verb", VERBS)
def test_rewrite_during_build_keeps_rows(ic, expect, verb):
    expect.text("|".join(ic[("rw", verb)][7:9]), "17143|17143",
                f"the table keeps its live rows across a {verb} that deadlocked with a concurrent build")


def test_no_crash_during_the_concurrent_builds(ic, expect):
    expect.num(ic["crashes"], 0, "no backend terminated by signal during the scenarios")
