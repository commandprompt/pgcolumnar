"""SERIALIZABLE refuses a write skew on a columnar table, as on heap (#1341). The
pytest twin of `test/serializable.sh`, every check by the shell's name.

Two transactions each read what the other is about to change, then each writes
something the other's read depended on. At SERIALIZABLE one must fail with 40001.
Four shapes, each on a columnar table and on heap: two doctors taken off call (in one
row group, then in two), and two sessions putting someone on call in an empty ward
(read by a scan of the whole table, then through an index). The first transaction
commits; SSI refuses the second with 40001 ("read/write dependencies"); the
invariant holds. Which statement raises differs: heap's second COMMIT, columnar's
second write, which waits for the first commit. The checks hold the guarantee, not
the step; each error is tagged with its step, and a failure prints them. At
REPEATABLE READ the same interleavings must commit both and break the invariant,
the control that makes a 40001 from anything but SSI fail the checks.

WHERE THE PROTECTION COMES FROM: a predicate lock on the whole columnar table,
which every serializable read takes and every write checks (#2498, #2733), and the
report of each writer that the read meets in columnar's catalog and does not see. The
read leaves no lock on the catalog, which every columnar table shares (#2724).

The DELETE arms (#2498) repeat the doctors with deletes: in one row group, with the
first committing before the second deletes, with a delete vector already present,
with an UPDATE against a DELETE, in two row groups, and through an index.

The arms of #2733 have a read and a delete that only the catalog connected, beside another
transaction's delete in the same row group (see `_between`).

The two sessions are two connections. The second write runs in a thread, because
on columnar it can wait for the first session to commit (see `_skew`).
"""
import psycopg

AMS = ("pgcolumnar", "heap")
# off, for a read by a bitmap heap scan
BITMAP = ("enable_seqscan", "enable_indexscan", "enable_indexonlyscan", "pgcolumnar.enable_custom_scan")


def _error(conn, sql, tag):
    """'' when sql runs, else '<tag>:<sqlstate>:<ssi or message>'."""
    try:
        conn.execute(sql)
        return ""
    except psycopg.Error as exc:
        msg = str(exc).splitlines()[0]
        return f"{tag}:{exc.sqlstate or '?'}:{'ssi' if 'read/write dependencies' in msg else msg}"


def _skew(dsn, schema, read, write1, write2, level="SERIALIZABLE", order=""):
    """-> '<s1>|<s2>' for the interleaving in the module docstring, at `level`.
    With order "seq" the first session commits before the second writes (#2498).

    The second write runs in a thread. On heap it returns at once; on columnar a
    write to a row group the first session is changing waits for that session to
    commit, as limitations.md says, so the first COMMIT is sent once the second write
    has returned or is seen waiting on a lock. Driving the two in strict turn would
    wait on itself.
    """
    import threading
    import time

    s1 = psycopg.connect(dsn, autocommit=True)
    s2 = psycopg.connect(dsn, autocommit=True)
    try:
        errs = {1: [], 2: []}
        for c in (s1, s2):
            c.execute(f'SET search_path TO "{schema}", public')
        pid2 = s2.execute("SELECT pg_backend_pid()").fetchone()[0]
        for n, c, sql, tag in ((1, s1, f"BEGIN ISOLATION LEVEL {level}", "r1"), (2, s2, f"BEGIN ISOLATION LEVEL {level}", "r2"),
                               (1, s1, read, "r1"), (2, s2, read, "r2"), (1, s1, write1, "w1")):
            st = _error(c, sql, tag)
            if st:
                errs[n].append(st)
        if order == "seq":
            for n, c, sql, tag in ((1, s1, "COMMIT", "c1"), (2, s2, write2, "w2"), (2, s2, "COMMIT", "c2")):
                st = _error(c, sql, tag)
                if st:
                    errs[n].append(st)
            e2 = " ".join(errs[2])
            if len(errs[2]) == 1 and errs[2][0] in ("w2:40001:ssi", "c2:40001:ssi"):
                e2 = "40001/ssi"
            return f"{' '.join(errs[1])}|{e2}"
        t = threading.Thread(target=lambda: (lambda st: st and errs[2].append(st))(_error(s2, write2, "w2")))
        t.start()
        with psycopg.connect(dsn, autocommit=True) as watch:
            for _ in range(300):
                if not t.is_alive() or watch.execute(
                        "SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = %s", (pid2,)).fetchone()[0]:
                    break
                time.sleep(0.1)
        st = _error(s1, "COMMIT", "c1")
        if st:
            errs[1].append(st)
        t.join(60)
        st = _error(s2, "COMMIT", "c2")
        if st:
            errs[2].append(st)
        e2 = " ".join(errs[2])
        # s2 refused once by SSI, at its write or its COMMIT, reads as 40001/ssi
        if len(errs[2]) == 1 and errs[2][0] in ("w2:40001:ssi", "c2:40001:ssi"):
            e2 = "40001/ssi"
        return f"{' '.join(errs[1])}|{e2}"
    finally:
        s1.close()
        s2.close()


def _one(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def test_serializable_refuses_a_write_skew(pgc_cluster, pgc_conn, expect):
    schema = _one(pgc_conn, "SELECT current_schema()")
    with pgc_conn.cursor() as cur:
        for am in AMS:
            cur.execute(f"CREATE TABLE doc1_{am} (id int, on_call bool) USING {am}")
            cur.execute(f"INSERT INTO doc1_{am} VALUES (1, true), (2, true)")
            cur.execute(f"CREATE TABLE doc2_{am} (id int, on_call bool) USING {am}")
            cur.execute(f"INSERT INTO doc2_{am} VALUES (1, true)")
            cur.execute(f"INSERT INTO doc2_{am} VALUES (2, true)")
            cur.execute(f"CREATE TABLE ward_{am} (id int, ward int, on_call bool) USING {am}")
            cur.execute(f"INSERT INTO ward_{am} SELECT g, g % 50, false FROM generate_series(1, 5000) g")
            cur.execute(f"CREATE TABLE wardi_{am} (id int, ward int, on_call bool) USING {am}")
            cur.execute(f"INSERT INTO wardi_{am} SELECT g, g % 50, false FROM generate_series(1, 5000) g")
            cur.execute(f"CREATE INDEX wardi_{am}_w ON wardi_{am} (ward)")
            cur.execute(f"ANALYZE wardi_{am}")
    groups = "/".join(str(_one(pgc_conn, f"SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = "
                                         f"pgcolumnar.get_storage_id('{t}_pgcolumnar')")) for t in ("doc1", "doc2"))
    expect.text(groups, "1/2", "premise: the second doctors table holds its two rows in two row groups, the first in one")

    # The catalog is shared by every columnar table, so a lock there made transactions
    # on two tables conflict (#2724). The table's own lock does the work.
    reader = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    try:
        reader.execute(f'SET search_path TO "{schema}", public')
        reader.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        for sql in ("SELECT count(*) FROM doc1_pgcolumnar WHERE on_call", "SELECT count(*) FROM wardi_pgcolumnar",
                    "UPDATE doc1_pgcolumnar SET on_call = on_call WHERE id = 1"):
            reader.execute(sql)
        cat, tab = reader.execute(
            "SELECT count(*) FILTER (WHERE c.relnamespace = 'pgcolumnar'::regnamespace), "
            "count(*) FILTER (WHERE c.oid = 'doc1_pgcolumnar'::regclass) "
            "FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
            "WHERE l.mode = 'SIReadLock' AND l.pid = pg_backend_pid()").fetchone()
        reader.execute("ROLLBACK")
    finally:
        reader.close()
    expect.text(f"{cat}/{tab}", "0/1",
                "serializable reads and writes of a columnar table leave no SIRead lock on columnar's catalog, and one "
                "on the table (#2724)")

    def both(stem, read, w1, w2, invariant, level="SERIALIZABLE", order=""):
        out = []
        for am in AMS:
            t = f"{stem}_{am}"
            got = _skew(pgc_cluster.dsn(), schema, read.replace("%t", t), w1.replace("%t", t), w2.replace("%t", t),
                        level, order)
            out.append(f"{got}|{_one(pgc_conn, invariant.replace('%t', t))}")
        return "  ".join(out)

    off = ("SELECT count(*) FROM %t WHERE on_call", "UPDATE %t SET on_call = false WHERE id = 1",
           "UPDATE %t SET on_call = false WHERE id = 2", "SELECT count(*) FROM %t WHERE on_call")
    expect.text(both("doc1", *off), "|40001/ssi|1  |40001/ssi|1",
                "two doctors in one row group each taken off call: SSI refuses one of the two with 40001, and one stays on call, as on heap")
    expect.text(both("doc2", *off), "|40001/ssi|1  |40001/ssi|1", "the same with the two doctors in two row groups")
    on = ("INSERT INTO %t VALUES (101, 7, true)", "INSERT INTO %t VALUES (102, 7, true)",
          "SELECT count(*) FROM %t WHERE ward = 7 AND on_call")
    expect.text(both("ward", "SELECT count(*) FROM %t WHERE ward = 7 AND on_call", *on), "|40001/ssi|1  |40001/ssi|1",
                "two sessions that each see an empty ward by a scan of the whole table and each put someone on call: "
                "SSI refuses one of the two with 40001, as on heap")
    plans = []
    for am in AMS:
        with pgc_conn.cursor() as cur:
            for s in ("SET enable_seqscan = off", "SET enable_bitmapscan = off", "SET pgcolumnar.enable_custom_scan = off"):
                cur.execute(s)
            cur.execute(f"EXPLAIN (COSTS OFF) SELECT count(*) FROM wardi_{am} WHERE ward = 7 AND on_call")
            plan = "\n".join(r[0] for r in cur.fetchall())
            for s in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
                cur.execute(f"RESET {s}")
        plans.append(str(int(f"Scan using wardi_{am}_w" in plan and "Index" in plan)))
    expect.text("|".join(plans), "1|1", "premise: the ward lookup is an index scan on both tables")
    idx = ("SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; "
           "SET LOCAL pgcolumnar.enable_custom_scan = off; SELECT count(*) FROM %t WHERE ward = 7 AND on_call")
    expect.text(both("wardi", idx, *on), "|40001/ssi|1  |40001/ssi|1", "the same when both read the ward through an index")

    # ---- the same skew made of DELETEs (#2498) ----
    # A columnar DELETE writes no row of the table: it records the row in its group's
    # delete_vector row, which a second DELETE in the same group updates in place. Each
    # arm has its own pair of tables.
    with pgc_conn.cursor() as cur:
        for am in AMS:
            for stem in ("dd1", "dds", "ddu", "ddr", "ddw", "ddn"):
                cur.execute(f"CREATE TABLE {stem}_{am} (id int, on_call bool) USING {am}")
                cur.execute(f"INSERT INTO {stem}_{am} VALUES (1, true), (2, true)")
            cur.execute(f"CREATE TABLE ddv_{am} (id int, on_call bool) USING {am}")
            cur.execute(f"INSERT INTO ddv_{am} VALUES (1, true), (2, true), (3, false)")
            cur.execute(f"DELETE FROM ddv_{am} WHERE id = 3")
            cur.execute(f"CREATE TABLE dd2_{am} (id int, on_call bool) USING {am}")
            cur.execute(f"INSERT INTO dd2_{am} VALUES (1, true)")
            cur.execute(f"INSERT INTO dd2_{am} VALUES (2, true)")
            cur.execute(f"CREATE TABLE ddi_{am} (id int, on_call bool) USING {am}")
            cur.execute(f"INSERT INTO ddi_{am} SELECT g, g <= 2 FROM generate_series(1, 2000) g")
            cur.execute(f"CREATE INDEX ddi_{am}_id ON ddi_{am} (id)")
            cur.execute(f"ANALYZE ddi_{am}")
    shape = ",".join(f"{s}=" + str(_one(pgc_conn, f"SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = "
                                                    f"pgcolumnar.get_storage_id('{s}_pgcolumnar')"))
                     for s in ("dd1", "dd2", "ddi", "ddn", "ddr", "dds", "ddu", "ddv", "ddw"))
    shape += "/" + str(_one(pgc_conn, "SELECT count(*) FROM pgcolumnar.delete_vector WHERE storage_id = "
                                      "pgcolumnar.get_storage_id('ddv_pgcolumnar')"))
    expect.text(shape, "dd1=1,dd2=2,ddi=1,ddn=1,ddr=1,dds=1,ddu=1,ddv=1,ddw=1/1",
                "premise: the delete-skew tables hold their rows in one row group, except dd2's two, and ddv's group "
                "already has a delete vector")
    def siread_rel(table, *read):
        c = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        try:
            c.execute(f'SET search_path TO "{schema}", public')
            c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            for sql in read:
                c.execute(sql)
            n = c.execute("SELECT count(*) FILTER (WHERE locktype = 'relation') || ':' || "
                          "count(*) FILTER (WHERE locktype = 'tuple') FROM pg_locks WHERE mode = 'SIReadLock' "
                          "AND relation = %s::regclass AND pid = pg_backend_pid()", (table,)).fetchone()[0]
            c.execute("COMMIT")
            return str(n)
        finally:
            c.close()
    noidx = ("SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off",
             "SET LOCAL pgcolumnar.enable_custom_scan = off")
    # A TID scan reads by the row-version fetch, which takes the lock too. The custom
    # scan or a sequential scan would answer a ctid qual itself, so both are off for this read.
    tid = _one(pgc_conn, "SELECT ctid::text FROM dd1_pgcolumnar WHERE id = 2")
    with pgc_conn.cursor() as cur:
        cur.execute("SET pgcolumnar.enable_custom_scan = off")
        cur.execute("SET enable_seqscan = off")
        cur.execute(f"EXPLAIN (COSTS OFF) SELECT count(*) FROM dd1_pgcolumnar WHERE ctid = '{tid}'")
        tidplan = "\n".join(r[0] for r in cur.fetchall())
        cur.execute(f"SELECT count(*) FROM dd1_pgcolumnar WHERE ctid = '{tid}'")
        tidrows = cur.fetchone()[0]
        cur.execute("RESET pgcolumnar.enable_custom_scan")
        cur.execute("RESET enable_seqscan")
    expect.text(f"{int('Tid Scan' in tidplan)}/{tidrows}",
                "1/1", "premise: a read by ctid of the doctors table is a TID scan that finds one row")
    expect.text(siread_rel("dd1_pgcolumnar", "SELECT count(*) FROM dd1_pgcolumnar WHERE on_call AND id > 0") + "/"
                + siread_rel("ddi_pgcolumnar", *noidx, "SELECT count(*) FROM ddi_pgcolumnar WHERE on_call AND id <= 2")
                + "/" + siread_rel("dd1_pgcolumnar", "SET LOCAL pgcolumnar.enable_custom_scan = off", "SET LOCAL enable_seqscan = off",
                                   f"SELECT count(*) FROM dd1_pgcolumnar WHERE ctid = '{tid}'"),
                "1:0/0:2/0:1", "a serializable read of a columnar table holds a SIRead lock on the table by a scan, and "
                "on the rows alone through an index and by ctid (#2498, #2724)")
    # A fetch-free index-only read takes no relation lock: core locks the page of each
    # TID it returns, and a delete's check names the row's page to see it.
    with pgc_conn.cursor() as cur:
        cur.execute("CREATE TABLE dio_pgcolumnar (id int) USING pgcolumnar")
        cur.execute("INSERT INTO dio_pgcolumnar SELECT g FROM generate_series(1, 8000) g")
        cur.execute("CREATE INDEX dio_pgcolumnar_id ON dio_pgcolumnar (id)")
        cur.execute("VACUUM ANALYZE dio_pgcolumnar")
        for s in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            cur.execute(f"SET {s} = off")
        cur.execute("EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) "
                    "SELECT count(*) FROM dio_pgcolumnar WHERE id BETWEEN 4000 AND 4002")
        ios = "\n".join(r[0] for r in cur.fetchall())
        for s in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            cur.execute(f"RESET {s}")
    expect.text(str(int("Index Only Scan using dio_pgcolumnar_id" in ios) + int("Heap Fetches: 0" in ios)), "2",
                "premise: a read of a few ids is an index-only scan with no heap fetch")
    c = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    try:
        c.execute(f'SET search_path TO "{schema}", public')
        c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        for s in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            c.execute(f"SET LOCAL {s} = off")
        c.execute("SELECT count(*) FROM dio_pgcolumnar WHERE id BETWEEN 4000 AND 4002")
        pages = c.execute("SELECT count(*) FROM pg_locks WHERE mode = 'SIReadLock' AND locktype = 'page' "
                          "AND relation = 'dio_pgcolumnar'::regclass AND pid = pg_backend_pid()").fetchone()[0]
        c.execute("COMMIT")
    finally:
        c.close()
    expect.text("held" if pages >= 1 else str(pages), "held",
                "a serializable fetch-free index-only read of a columnar table holds a page-level SIRead lock on the "
                "table (#2498)")
    dread, dinv = "SELECT count(*) FROM %t WHERE on_call AND id > 0", "SELECT count(*) FROM %t WHERE on_call"
    d1, d2 = "DELETE FROM %t WHERE id = 1", "DELETE FROM %t WHERE id = 2"
    skewed = "|40001/ssi|1  |40001/ssi|1"
    expect.text(both("dd1", dread, d1, d2, dinv), skewed,
                "two doctors in one row group each deleted: SSI refuses one of the two with 40001, and one stays on "
                "call, as on heap (#2498)")
    expect.text(both("dds", dread, d1, d2, dinv, "SERIALIZABLE", "seq"), skewed,
                "the same when the first deleter commits before the second deletes")
    expect.text(both("ddv", dread, d1, d2, dinv), skewed, "the same when the row group already has a delete vector")
    expect.text(both("ddu", dread, "UPDATE %t SET on_call = false WHERE id = 1", d2, dinv), skewed,
                "the same when the first takes its doctor off call by an UPDATE and the second deletes")
    expect.text(both("ddw", dread, d1, "UPDATE %t SET on_call = false WHERE id = 2", dinv), skewed,
                "the same when the first deletes and the second takes its doctor off call by an UPDATE")
    expect.text(both("ddn", dread, d1, "INSERT INTO %t VALUES (3, false)", "SELECT count(*) FROM %t"), skewed,
                "a DELETE against an INSERT: the first deletes a doctor the second read, the second inserts a row the "
                "first's read would have seen; SSI refuses one, as on heap")
    expect.text(both("dd2", dread, d1, d2, dinv), skewed, "the same with the deleted doctors in two row groups")
    plans = []
    for am in AMS:
        with pgc_conn.cursor() as cur:
            for s in ("SET enable_seqscan = off", "SET enable_bitmapscan = off", "SET pgcolumnar.enable_custom_scan = off"):
                cur.execute(s)
            cur.execute(f"EXPLAIN (COSTS OFF) SELECT count(*) FROM ddi_{am} WHERE on_call AND id <= 2")
            plan = "\n".join(r[0] for r in cur.fetchall())
            for s in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
                cur.execute(f"RESET {s}")
        plans.append(str(int(f"Scan using ddi_{am}_id" in plan and "Index" in plan)))
    expect.text("|".join(plans), "1|1", "premise: the doctors lookup by id is an index scan on both tables")
    didx = ("SET LOCAL enable_seqscan = off; SET LOCAL enable_bitmapscan = off; "
            "SET LOCAL pgcolumnar.enable_custom_scan = off; SELECT count(*) FROM %t WHERE on_call AND id <= 2")
    expect.text(both("ddi", didx, d1, d2, dinv), skewed, "the same when both read the doctors through an index")
    expect.text(both("ddr", dread, d1, d2, dinv, "REPEATABLE READ"), "||0  ||0",
                "at REPEATABLE READ both deleting transactions commit and no one stays on call, as on heap")

    # ---- the control: REPEATABLE READ lets both commit ----
    for am in AMS:
        for sql in (f"UPDATE doc1_{am} SET on_call = true", f"UPDATE doc2_{am} SET on_call = true",
                    f"DELETE FROM ward_{am} WHERE on_call", f"DELETE FROM wardi_{am} WHERE on_call"):
            pgc_conn.execute(sql)
    rr = "REPEATABLE READ"
    expect.text(f"{both('doc1', *off, rr)} / {both('doc2', *off, rr)}", "||0  ||0 / ||0  ||0",
                "at REPEATABLE READ both doctors' transactions commit and no one stays on call, in one row group and "
                "in two, as on heap")
    expect.text(f"{both('ward', 'SELECT count(*) FROM %t WHERE ward = 7 AND on_call', *on, rr)} / "
                f"{both('wardi', idx, *on, rr)}", "||2  ||2 / ||2  ||2",
                "at REPEATABLE READ both ward transactions commit and two are on call, by a scan and by an index, "
                "as on heap")


def _between(pgc_cluster, conn, schema, stem, read, late, marks, bitmap=False):
    """Three transactions (#2733), on columnar and then on heap -> '<errors>  <errors>'.

    A reads `read` from the table and puts a row in `{stem}o_{am}`. B reads that
    second table and deletes id 2 from the first. Neither sees the other's write, so no
    serial order gives this, and one must fail. In between, D, an ordinary READ
    COMMITTED transaction, deletes id 3: B's delete then replaces D's version of the
    group's marks, not the one A read. With `late` A reads after B's commit, under
    the snapshot it took before. With `marks` the group has marks before A starts.
    With `bitmap` the table has an index on id, and A reads by a bitmap heap scan.
    """
    out = []
    for am in AMS:
        t, o = f"{stem}_{am}", f"{stem}o_{am}"
        conn.execute(f"CREATE TABLE {t} (id int, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 1000) g")
        conn.execute(f"CREATE TABLE {o} (x int)")
        if marks:
            conn.execute(f"DELETE FROM {t} WHERE id = 500")
        if bitmap:
            conn.execute(f"CREATE INDEX {t}_id ON {t} (id)")
        a = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        b = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        try:
            errs = []
            for c in (a, b):
                c.execute(f'SET search_path TO "{schema}", public')
                c.execute("SET lock_timeout = '20s'")
            for name in BITMAP if bitmap else ():
                a.execute(f"SET {name} = off")
            if bitmap:
                plan = "\n".join(r[0] for r in a.execute("EXPLAIN (COSTS OFF) " + read.replace("%t", t)).fetchall())
                if "Bitmap Heap Scan" not in plan:
                    errs.append("A does not read by a bitmap heap scan")
            for c in (a, b):
                c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            first = f"SELECT count(*) FROM {o}" if late else read.replace("%t", t)
            steps = [(a, first, "a"), (b, f"SELECT count(*) FROM {o}", "b"), (conn, f"DELETE FROM {t} WHERE id = 3", "d"),
                     (b, f"DELETE FROM {t} WHERE id = 2", "b"), (b, "COMMIT", "b")]
            if late:
                steps.append((a, read.replace("%t", t), "a"))
            steps += [(a, f"INSERT INTO {o} VALUES (1)", "a"), (a, "COMMIT", "a")]
            for c, sql, tag in steps:
                if not any(e.startswith(tag) for e in errs):
                    st = _error(c, sql, tag)
                    if st:
                        errs.append(st)
            out.append(" ".join(errs) or "all commit")
        finally:
            a.close()
            b.close()
    return "  ".join(out)



NOT_BY_KEY = ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan")


def _during(pgc_cluster, conn, schema, stem, write, key=None):
    """As `_between`, but A reads while B's `write` still runs (#2733, #2724).

    The write has taken its row and waits in its RETURNING list for an advisory lock,
    so nothing of it is in the catalog yet. D commits before the write starts, and
    A's snapshot is older than D's. With `key`, A reads that id alone, by an index scan.
    """
    import threading
    import time

    out = []
    for am in AMS:
        t, o = f"{stem}_{am}", f"{stem}o_{am}"
        conn.execute(f"CREATE TABLE {t} (id int, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 1000) g")
        conn.execute(f"CREATE TABLE {o} (x int)")
        if key:
            conn.execute(f"CREATE INDEX {t}_id ON {t} (id)")
        a, b, h = (psycopg.connect(pgc_cluster.dsn(), autocommit=True) for _ in range(3))
        try:
            errs = []

            def go(c, sql, tag):
                if not any(e.startswith(tag) for e in errs):
                    st = _error(c, sql, tag)
                    if st:
                        errs.append(st)

            h.execute("SELECT pg_advisory_lock(2733)")
            for c in (a, b):
                c.execute(f'SET search_path TO "{schema}", public')
                c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            for c in (a, b):
                c.execute(f"SELECT count(*) FROM {o}")
            conn.execute(f"DELETE FROM {t} WHERE id = 3")
            w = threading.Thread(target=go, args=(
                b, write.replace("%t", t) + ("" if "RETURNING" in write else " RETURNING pg_advisory_xact_lock(2733)"), "b"))
            w.start()
            waits = 0
            for _ in range(300):
                waits = conn.execute("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 2733 "
                                     "AND NOT granted").fetchone()[0]
                if waits or not w.is_alive():
                    break
                time.sleep(0.1)
            if not waits:
                errs.append("the write did not wait")
            read = f"SELECT sum(v) FROM {t} WHERE " + (f"id = {key}" if key else "v > 0")
            if key:
                for name in NOT_BY_KEY:
                    a.execute(f"SET LOCAL {name} = off")
                plan = "\n".join(r[0] for r in a.execute(f"EXPLAIN (COSTS OFF) {read}").fetchall())
                if f"Index Scan using {t}_id" not in plan:
                    errs.append("A does not read by an index scan")
            go(a, read, "a")
            h.execute("SELECT pg_advisory_unlock(2733)")
            w.join(60)
            go(b, "COMMIT", "b")
            go(a, f"INSERT INTO {o} VALUES (1)", "a")
            go(a, "COMMIT", "a")
            out.append(" ".join(errs) or "all commit")
        finally:
            for c in (h, a, b):
                c.close()
    return "  ".join(out)



def _fetches(pgc_cluster, conn, schema, stem, write, pre=False, groups=False):
    """One statement of A fetches rows by key, the last one row 1508. B writes row 1508
    and commits before the last fetch (#2724). Columnar keeps the group's marks from the
    first fetch, and A had no lock on row 1508 then. With `pre` the group has marks before,
    and the second of three fetches keeps their newest version to compare. With `groups`
    two rows of a second group come first, so that version is another group's. -> per table '<errors> <rows A read>'
    """
    out = []
    for am in AMS:
        t, o, k = f"{stem}_{am}", f"{stem}o_{am}", f"{stem}k_{am}"
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 2000) g")
        conn.execute(f"CREATE TABLE {o} (x int)")
        conn.execute(f"CREATE TABLE {k} (i int)")
        conn.execute(f"INSERT INTO {k} VALUES " + ("(2007), (2008), " if groups else "")
                     + ("(7), (8), (1508)" if pre else "(7), (1508)"))
        conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(2001, 4000) g")
        if pre:
            conn.execute(f"DELETE FROM {t} WHERE id IN (3, 2003)")
        conn.execute(f"ANALYZE {t}, {k}")
        a, b = (psycopg.connect(pgc_cluster.dsn(), autocommit=True) for _ in range(2))
        errs, got = [], []

        def go(c, sql, tag):
            if any(e.startswith(tag) for e in errs):
                return
            st = _error(c, sql, tag)
            if st:
                errs.append(st)

        try:
            for c in (a, b):
                c.execute(f'SET search_path TO "{schema}", public')
            for name in NOT_BY_KEY + ("enable_hashjoin", "enable_mergejoin", "enable_material"):
                a.execute(f"SET {name} = off")
            a.execute("RESET enable_seqscan")
            for c in (a, b):
                c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            b.execute(f"SELECT count(*) FROM {o}")
            a.execute(f"DECLARE c CURSOR FOR SELECT m.v FROM {k} k JOIN {t} m ON m.id = k.i")
            got += [str(r[0]) for r in a.execute(f"FETCH {4 if groups else 2 if pre else 1} FROM c").fetchall()]
            go(b, write.replace("%t", t), "b")
            go(b, "COMMIT", "b")
            try:
                got += [str(r[0]) for r in a.execute("FETCH 1 FROM c").fetchall()]
                a.execute("CLOSE c")
            except psycopg.Error as e:
                errs.append(f"a:{e.sqlstate}:" + ("ssi" if "read/write dependencies" in str(e) else "other"))
                a.execute("ROLLBACK")
            go(a, f"INSERT INTO {o} VALUES (1)", "a")
            go(a, "COMMIT", "a")
            out.append(f"{' '.join(errs) or 'all commit'} {','.join(got)}")
        finally:
            a.close()
            b.close()
    return "  ".join(out)


def _moved(pgc_cluster, conn, schema, stem, move=True):
    """A reads id 1500 by a fetch-free index-only scan, which locks only the page of the
    row. `recluster` then moves the row, and B deletes it at its new place (#2733).
    Without `move`, B deletes it where it was (#2724).

    A runs a plan it made before, because planning reads the catalog and leaves locks
    there. Heap has no online rewrite that a reader does not block, so columnar only.
    -> '<Heap Fetches: 0 seen> <row moved> <errors>'
    """
    t, o = f"{stem}_pgcolumnar", f"{stem}o"
    conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING pgcolumnar")
    conn.execute(f"INSERT INTO {t} SELECT g, -g FROM generate_series(1, 3000) g")
    conn.execute(f"INSERT INTO {t} SELECT g, -g FROM generate_series(3001, 6000) g")
    conn.execute(f"CREATE TABLE {o} (x int)")
    conn.execute(f"VACUUM ANALYZE {t}")
    where = f"SELECT ctid::text FROM {t} WHERE id = 1500"
    a, b = (psycopg.connect(pgc_cluster.dsn(), autocommit=True, prepare_threshold=None) for _ in range(2))
    try:
        for c in (a, b):
            c.execute(f'SET search_path TO "{schema}", public')
        for name in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            a.execute(f"SET {name} = off")
        a.execute("SET plan_cache_mode = force_generic_plan")
        a.execute(f"PREPARE q AS SELECT id FROM {t} WHERE id = 1500")
        plan = "\n".join(r[0] for r in a.execute(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE q").fetchall())
        before = _one(conn, where)
        errs = []
        for c in (a, b):
            c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        for c, sql, tag in ((a, "EXECUTE q", "a"),
                            (conn, f"SELECT pgcolumnar.recluster('{t}', 'v')" if move else "SELECT 1", "d"),
                            (b, f"SELECT count(*) FROM {o}", "b"), (b, f"DELETE FROM {t} WHERE id = 1500", "b"),
                            (b, "COMMIT", "b"), (a, f"INSERT INTO {o} VALUES (1)", "a"), (a, "COMMIT", "a")):
            if tag == "b" and sql.startswith("SELECT"):
                moved = _one(conn, where) != before
            if not any(e.startswith(tag) for e in errs):
                st = _error(c, sql, tag)
                if st:
                    errs.append(st)
        return f"{int('Heap Fetches: 0' in plan)} {int(moved)} {' '.join(errs) or 'all commit'}"
    finally:
        a.close()
        b.close()



def _moved_then(pgc_cluster, conn, schema, stem, settings, read, write, compact=False):
    """`recluster` moves id 1500, B writes it at its new place and commits, and then A,
    whose snapshot is older, runs `read` with a plan made before (#2742). With `compact` the
    group has marks before, and compact_rewrite moves it.
    -> '<row moved> <errors>'
    """
    t, o = f"{stem}_pgcolumnar", f"{stem}o"
    conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar")
    conn.execute(f"INSERT INTO {t} SELECT g, -g, now() - interval '30 days' FROM generate_series(1, 3000) g")
    conn.execute(f"CREATE TABLE {o} (x int)")
    conn.execute(f"SELECT pgcolumnar.set_options('{t}', ttl_column => 'ts', ttl_interval => '1 day')")
    conn.execute(f"ANALYZE {t}")
    if compact:
        conn.execute(f"DELETE FROM {t} WHERE id = 3")
    where = f"SELECT ctid::text FROM {t} WHERE id = 1500"
    a, b = (psycopg.connect(pgc_cluster.dsn(), autocommit=True) for _ in range(2))
    try:
        for c in (a, b):
            c.execute(f'SET search_path TO "{schema}", public')
        for name in settings:
            a.execute(f"SET {name} = off")
        a.execute("SET plan_cache_mode = force_generic_plan")
        a.execute(f"PREPARE q AS {read}")
        a.execute("EXECUTE q")
        before = _one(conn, where)
        a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        a.execute("SELECT count(*) FROM pg_am")
        move = f"compact_rewrite('{t}', 0.0, 0)" if compact else f"recluster('{t}', 'v')"
        conn.execute(f"SELECT pgcolumnar.{move}")
        moved = _one(conn, where) != before
        b.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        errs = []
        for c, sql, tag in ((b, f"SELECT count(*) FROM {o}", "b"), (b, write.replace("%t", t), "b"), (b, "COMMIT", "b"),
                            (a, "EXECUTE q", "a"),
                            (a, f"INSERT INTO {o} VALUES (1)", "a"), (a, "COMMIT", "a")):
            if not any(e.startswith(tag) for e in errs):
                st = _error(c, sql, tag)
                if st:
                    errs.append(st)
        return f"{int(moved)} {' '.join(errs) or 'all commit'}"
    finally:
        a.close()
        b.close()


def _read_at_old_place(pgc_cluster, conn, schema, stem):
    """`recluster` moves id 1500, and then A, whose snapshot is older, reads it by key at
    its old place and stops there. B deletes the row at its new place (#2724).
    -> '<A read the old place> <row moved> <errors>'
    """
    t, o = f"{stem}_pgcolumnar", f"{stem}o"
    conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING pgcolumnar")
    conn.execute(f"INSERT INTO {t} SELECT g, -g FROM generate_series(1, 3000) g")
    conn.execute(f"CREATE TABLE {o} (x int)")
    conn.execute(f"ANALYZE {t}")
    where = f"SELECT ctid::text FROM {t} WHERE id = 1500"
    a, b = (psycopg.connect(pgc_cluster.dsn(), autocommit=True) for _ in range(2))
    try:
        for c in (a, b):
            c.execute(f'SET search_path TO "{schema}", public')
        for name in NOT_BY_KEY:
            a.execute(f"SET {name} = off")
        before = _one(conn, where)
        for c in (a, b):
            c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        a.execute("SELECT count(*) FROM pg_am")
        conn.execute(f"SELECT pgcolumnar.recluster('{t}', 'v')")
        moved = _one(conn, where) != before
        b.execute(f"SELECT count(*) FROM {o}")
        old = a.execute(f"SELECT ctid::text, v FROM {t} WHERE id = 1500 LIMIT 1").fetchone() == (before, -1500)
        errs = []
        for c, sql, tag in ((b, f"DELETE FROM {t} WHERE id = 1500", "b"), (b, "COMMIT", "b"),
                            (a, f"INSERT INTO {o} VALUES (1)", "a"), (a, "COMMIT", "a")):
            if not any(e.startswith(tag) for e in errs):
                st = _error(c, sql, tag)
                if st:
                    errs.append(st)
        return f"{int(old)} {int(moved)} {' '.join(errs) or 'all commit'}"
    finally:
        a.close()
        b.close()


def _expired(pgc_cluster, conn, schema, stem):
    """A reads id 1500 as in `_moved`, and B then drops its row group with
    `pgcolumnar.expire`, which writes no mark (#2733).
    -> '<Heap Fetches: 0 seen> <groups expired> <errors>'
    """
    t, o = f"{stem}_pgcolumnar", f"{stem}o"
    conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, ts timestamptz) USING pgcolumnar")
    conn.execute(f"INSERT INTO {t} SELECT g, now() - interval '30 days' FROM generate_series(1, 3000) g")
    conn.execute(f"INSERT INTO {t} SELECT g, now() FROM generate_series(3001, 6000) g")
    conn.execute(f"CREATE TABLE {o} (x int)")
    conn.execute(f"SELECT pgcolumnar.set_options('{t}', ttl_column => 'ts', ttl_interval => '1 day')")
    conn.execute(f"VACUUM ANALYZE {t}")
    a, b = (psycopg.connect(pgc_cluster.dsn(), autocommit=True, prepare_threshold=None) for _ in range(2))
    try:
        for c in (a, b):
            c.execute(f'SET search_path TO "{schema}", public')
        for name in ("enable_seqscan", "enable_bitmapscan", "pgcolumnar.enable_custom_scan"):
            a.execute(f"SET {name} = off")
        a.execute("SET plan_cache_mode = force_generic_plan")
        a.execute(f"PREPARE q AS SELECT id FROM {t} WHERE id = 1500")
        plan = "\n".join(r[0] for r in a.execute(
            "EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, SUMMARY OFF) EXECUTE q").fetchall())
        errs = []
        for c in (a, b):
            c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        a.execute("EXECUTE q")
        b.execute(f"SELECT count(*) FROM {o}")
        groups = b.execute(f"SELECT pgcolumnar.expire('{t}')").fetchone()[0]
        for c, sql, tag in ((b, "COMMIT", "b"), (a, f"INSERT INTO {o} VALUES (1)", "a"), (a, "COMMIT", "a")):
            if not any(e.startswith(tag) for e in errs):
                st = _error(c, sql, tag)
                if st:
                    errs.append(st)
        return f"{int('Heap Fetches: 0' in plan)} {groups} {' '.join(errs) or 'all commit'}"
    finally:
        a.close()
        b.close()


def test_serializable_sees_a_delete_behind_another(pgc_cluster, pgc_conn, expect):
    schema = _one(pgc_conn, "SELECT current_schema()")
    refused = "a:40001:ssi  a:40001:ssi"
    expect.text(_between(pgc_cluster, pgc_conn, schema, "bc", "SELECT count(*) FROM %t", False, False), refused,
                "a count(*) answered from the metadata, and a delete of a row it counted, with another transaction's "
                "delete in the row group in between: SSI refuses one with 40001, as on heap (#2733)")
    expect.text(_between(pgc_cluster, pgc_conn, schema, "ac", "SELECT count(*) FROM %t WHERE v > 0", True, True), refused,
                "the same when a scan reads after the delete committed, under an older snapshot, and the row group had "
                "a delete vector before (#2733)")
    expect.text(_during(pgc_cluster, pgc_conn, schema, "wc", "DELETE FROM %t WHERE id = 2"), refused,
                "the same when the scan reads while the DELETE still runs, after it marked the row and before it wrote "
                "the mark to the catalog (#2733)")
    expect.text(_between(pgc_cluster, pgc_conn, schema, "bm", "SELECT v FROM %t WHERE id = 2", False, True, True), refused,
                "the same when a bitmap heap scan reads the row before it is deleted (#2733)")
    expect.text(_moved(pgc_cluster, pgc_conn, schema, "mv"), "1 1 a:40001:ssi",
                "a fetch-free index-only read of a row, which an online recluster then moves, and a delete of the row at "
                "its new place: SSI refuses one with 40001 (#2733)")
    expect.text(_moved(pgc_cluster, pgc_conn, schema, "io", move=False), "1 0 a:40001:ssi",
                "a fetch-free index-only read of a row, and a delete of the row: SSI refuses one with 40001 (#2724)")
    expect.text(_expired(pgc_cluster, pgc_conn, schema, "ex"), "1 1 a:40001:ssi",
                "a fetch-free index-only read of a row, and pgcolumnar.expire of its row group: SSI refuses one with "
                "40001 (#2733)")
    expect.text(_during(pgc_cluster, pgc_conn, schema, "wi", "INSERT INTO %t VALUES (2001, 1)"), refused,
                "the same when the scan reads while an INSERT still runs, before its row is in the catalog (#2724)")


def test_serializable_transactions_on_two_tables_do_not_conflict(pgc_cluster, pgc_conn, expect):
    """Two overlapping transactions, each on a columnar table of its own (#2724). Each
    reads a row by key and then writes; A commits before B writes. Nothing conflicts."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    for t in ("tta", "ttb"):
        pgc_conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING pgcolumnar")
        pgc_conn.execute(f"INSERT INTO {t} SELECT g, 1 FROM generate_series(1, 2000) g")
        pgc_conn.execute(f"ANALYZE {t}")
    out = []
    for n, write in enumerate(("UPDATE %t SET v = v + 1 WHERE id = 7", "DELETE FROM %t WHERE id = 7",
                               "INSERT INTO %t VALUES (9001, 1)")):
        a = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        b = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        try:
            for c in (a, b):
                c.execute(f'SET search_path TO "{schema}", public')
                c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            errs = []
            for c, sql, tag in ((a, "SELECT v FROM tta WHERE id = 7", "a"), (b, "SELECT v FROM ttb WHERE id = 7", "b"),
                                (a, write.replace("%t", "tta"), "a"), (a, "COMMIT", "a"),
                                (b, write.replace("%t", "ttb"), "b"), (b, "COMMIT", "b")):
                if not any(e.startswith(tag) for e in errs):
                    st = _error(c, sql, tag)
                    if st:
                        errs.append(st)
            out.append(" ".join(errs) or "both commit")
        finally:
            a.close()
            b.close()
    expect.text(", ".join(out), "both commit, both commit, both commit",
                "two overlapping serializable transactions that each read and write a columnar table of their own both "
                "commit, for an UPDATE, a DELETE and an INSERT (#2724)")


def test_serializable_transactions_on_two_rows_do_not_conflict(pgc_cluster, pgc_conn, expect):
    """A read by key locks the row alone (#2724): what that lets through, and what it
    must still refuse."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    pgc_conn.execute("CREATE TABLE ttr (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO ttr SELECT g, 1 FROM generate_series(1, 2000) g")
    pgc_conn.execute("ANALYZE ttr")
    out = []
    for write in ("UPDATE ttr SET v = v + 1 WHERE id = %i", "DELETE FROM ttr WHERE id = %i",
                  "INSERT INTO ttr VALUES (%i + 20000, 1)"):
        a, b = (psycopg.connect(pgc_cluster.dsn(), autocommit=True) for _ in range(2))
        try:
            for c in (a, b):
                c.execute(f'SET search_path TO "{schema}", public')
                for name in NOT_BY_KEY:
                    c.execute(f"SET {name} = off")
                c.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
            errs = []
            for c, sql, tag in ((a, "SELECT v FROM ttr WHERE id = 8", "a"), (b, "SELECT v FROM ttr WHERE id = 1508", "b"),
                                (a, write.replace("%i", "8"), "a"), (a, "COMMIT", "a"),
                                (b, write.replace("%i", "1508"), "b"), (b, "COMMIT", "b")):
                if not any(e.startswith(tag) for e in errs):
                    st = _error(c, sql, tag)
                    if st:
                        errs.append(st)
            out.append(" ".join(errs) or "both commit")
        finally:
            a.close()
            b.close()
    expect.text(", ".join(out), "both commit, both commit, both commit",
                "two overlapping serializable transactions that each read and write a row of their own in one row group "
                "both commit, for an UPDATE, a DELETE and an INSERT (#2724)")
    expect.text(_during(pgc_cluster, pgc_conn, schema, "wk", "DELETE FROM %t WHERE id = 2", key=2),
                "a:40001:ssi  a:40001:ssi",
                "the same when a read of the row by its key comes while the DELETE of the row still runs (#2724)")
    # The index entry of a new row is there before the row is in the catalog.
    expect.text(_during(pgc_cluster, pgc_conn, schema, "wn", "INSERT INTO %t VALUES (2001, 1)", key=2001),
                "a:40001:ssi  a:40001:ssi",
                "the same when a read by key finds the index entry of a row whose INSERT still runs (#2724)")
    expect.text(_during(pgc_cluster, pgc_conn, schema, "wu", "UPDATE %t SET id = 2001 WHERE id = 2", key=2001),
                "a:40001:ssi  a:40001:ssi",
                "the same when a read by key finds the index entry of the new key that an UPDATE still writes (#2724)")
    # No later index entry meets the lock on the index page here.
    expect.text(_during(pgc_cluster, pgc_conn, schema, "w2",
                        "INSERT INTO %t VALUES (2001, 1), (2002, 1) "
                        "RETURNING CASE WHEN id = 2002 THEN pg_advisory_xact_lock(2733) END", key=2002),
                "a:40001:ssi  a:40001:ssi",
                "the same when the read finds the second new row of an INSERT that waits after both (#2724)")
    expect.text(_fetches(pgc_cluster, pgc_conn, schema, "fd", "DELETE FROM %t WHERE id = 1508"),
                "a:40001:ssi 7,1508  a:40001:ssi 7,1508",
                "one statement fetches two rows by key, and a DELETE of the second commits between the fetches: SSI "
                "refuses one with 40001, as on heap (#2724)")
    expect.text(_fetches(pgc_cluster, pgc_conn, schema, "fu", "UPDATE %t SET v = -1 WHERE id = 1508", pre=True),
                "a:40001:ssi 7,8,1508  a:40001:ssi 7,8,1508",
                "the same with three rows and a row group that had marks before, when an UPDATE of the last row commits "
                "before its fetch (#2724)")
    expect.text(_fetches(pgc_cluster, pgc_conn, schema, "fg", "DELETE FROM %t WHERE id = 1508", pre=True, groups=True),
                "a:40001:ssi 2007,2008,7,8,1508  a:40001:ssi 2007,2008,7,8,1508",
                "the same when the statement fetched two rows of another row group first, and both groups had marks "
                "before (#2724)")
    expect.text(_read_at_old_place(pgc_cluster, pgc_conn, schema, "ol"), "1 1 a:40001:ssi",
                "a read by key of a row at its old place, after an online recluster moved it, and a delete of the row at "
                "its new place: SSI refuses one with 40001 (#2724)")
    # The write is on the new address, and planning would report its writer by chance.
    delete = "DELETE FROM %t WHERE id = 1500"
    expect.text(_moved_then(pgc_cluster, pgc_conn, schema, "ma", NOT_BY_KEY,
                            "SELECT v FROM ma_pgcolumnar WHERE id = 1500 LIMIT 1",
                            delete), "1 a:40001:ssi",
                "a read by key that stops at the old place of a row that an online recluster moved, with a "
                "plan from before, after a DELETE of the row at its new place committed: SSI refuses one with "
                "40001 (#2742)")
    expect.text(_moved_then(pgc_cluster, pgc_conn, schema, "mb", ("enable_indexscan", "enable_bitmapscan"),
                            "SELECT sum(v) FROM mb_pgcolumnar WHERE v < 0",
                            delete), "1 a:40001:ssi",
                "the same when the read is a sequential scan (#2742)")
    expect.text(_moved_then(pgc_cluster, pgc_conn, schema, "mc", NOT_BY_KEY,
                            "SELECT v FROM mc_pgcolumnar WHERE id = 1500",
                            "SELECT pgcolumnar.expire('%t')"), "1 a:40001:ssi",
                "the same when pgcolumnar.expire dropped the row's new row group (#2742)")
    expect.text(_moved_then(pgc_cluster, pgc_conn, schema, "mg", NOT_BY_KEY,
                            "SELECT v FROM mg_pgcolumnar WHERE id = 1500",
                            "SAVEPOINT s; SELECT pgcolumnar.expire('%t'); RELEASE s"), "1 a:40001:ssi",
                "the same when pgcolumnar.expire ran in a savepoint (#2742)")
    expect.text(_moved_then(pgc_cluster, pgc_conn, schema, "me", (),
                            "SELECT count(*) FROM me_pgcolumnar",
                            delete, compact=True), "1 a:40001:ssi",
                "the same for a count(*) after compact_rewrite, in a row group that had marks before (#2742)")
    expect.text(_moved_then(pgc_cluster, pgc_conn, schema, "mf", NOT_BY_KEY,
                            "SELECT v FROM mf_pgcolumnar WHERE id = 1500 LIMIT 1",
                            "UPDATE %t SET v = 5 WHERE id = 1500", compact=True), "1 a:40001:ssi",
                "the same for an UPDATE of the row after compact_rewrite, and a read that stops at its old "
                "place (#2742)")
    # A new library on an older installed SQL has no row_forward, so there is no map.
    pgc_conn.execute("ALTER TABLE pgcolumnar.row_forward RENAME TO row_forward_hidden")
    try:
        on = _read_at_old_place(pgc_cluster, pgc_conn, schema, "on")
    finally:
        pgc_conn.execute("ALTER TABLE pgcolumnar.row_forward_hidden RENAME TO row_forward")
    expect.text(on, "1 1 a:40001:ssi",
                "the same with an older installed SQL, where the recluster leaves no map of the move (#2724)")


def _two(pgc_cluster, schema, settings, steps):
    """Run steps (who, sql) in two SERIALIZABLE sessions, a and b. -> the errors.

    "d" is a connection of its own. "B" is b, in a statement that has to wait for a lock."""
    import threading
    import time

    c = {k: psycopg.connect(pgc_cluster.dsn(), autocommit=True) for k in "ab"}
    errs = []
    waiting = None

    def run(who, sql):
        st = _error(c[who], sql, who)
        if st:
            errs.append(st)

    try:
        for x in c.values():
            x.execute(f'SET search_path TO "{schema}", public')
            x.execute("SET plan_cache_mode = force_generic_plan")
        for name in settings:
            for x in c.values():
                x.execute(f"SET {name} = off")
        for who, sql in steps:
            if who == "d":
                with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as d:
                    d.execute(f'SET search_path TO "{schema}", public')
                    d.execute(sql)
            elif who == "B":
                pid = c["b"].info.backend_pid
                waiting = threading.Thread(target=run, args=("b", sql))
                waiting.start()
                with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as d:
                    until = time.monotonic() + 30
                    while not d.execute("SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = %s",
                                        (pid,)).fetchone()[0]:
                        if time.monotonic() > until or not waiting.is_alive():
                            errs.append("b did not wait")
                            break
                        time.sleep(0.02)
            else:
                if who == "b" and waiting is not None:
                    waiting.join()
                if not any(e.startswith(who) for e in errs):
                    run(who, sql)
        return " ".join(errs) or "all commit"
    finally:
        for x in c.values():
            x.close()


def _cross(pgc_cluster, conn, schema, stem, write, plan=False):
    """A and B each write a row of their own, in two row groups. Then each reads a row of
    the other's group that nobody wrote (#2724). -> '<columnar>  <heap>'"""
    out = []
    for am in AMS:
        t = f"{stem}_{am}"
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        for lo in (1, 2001):
            conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series({lo}, {lo + 1999}) g")
        conn.execute(f"DELETE FROM {t} WHERE id IN (3, 2003)")
        conn.execute(f"ANALYZE {t}")
        steps = []
        for who in "ab":
            steps += [(who, f"PREPARE r(int) AS SELECT v FROM {t} WHERE id = $1"), (who, "EXECUTE r(1)")]
        steps += [(who, sql) for sql in ("BEGIN ISOLATION LEVEL SERIALIZABLE", "SELECT count(*) FROM pg_am") for who in "ab"]
        steps += [(who, write.replace("%t", t) + f" WHERE id = {i}") for who, i in (("a", 1000), ("b", 3500))]
        steps += [(who, f"SELECT v FROM {t} WHERE id = {i}" if plan else f"EXECUTE r({i})")
                  for who, i in (("a", 2600), ("b", 100))]
        out.append(_two(pgc_cluster, schema, NOT_BY_KEY, steps + [("a", "COMMIT"), ("b", "COMMIT")]))
    return "  ".join(out)


def _own_row(pgc_cluster, conn, schema, stem, read, settings, write="DELETE FROM %t WHERE id = 1508"):
    """B deletes row 1508 and commits. A deletes row 20 of the group, so A's own version
    of the marks holds B's too, and then reads row 1508 (#2724). -> '<columnar>  <heap>'"""
    out = []
    for am in AMS:
        t, o = f"{stem}_{am}", f"{stem}o_{am}"
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 2000) g")
        conn.execute(f"CREATE TABLE {o} (x int)")
        conn.execute(f"DELETE FROM {t} WHERE id = 3")
        conn.execute(f"ANALYZE {t}")
        begin = "BEGIN ISOLATION LEVEL SERIALIZABLE"
        out.append(_two(pgc_cluster, schema, settings, (
            ("a", f"PREPARE q AS {read.replace('%t', t)}"), ("a", "EXECUTE q"), ("a", begin), ("b", begin),
            ("a", "SELECT count(*) FROM pg_am"), ("b", f"SELECT count(*) FROM {o}"),
            ("b", write.replace("%t", t)), ("b", "COMMIT"), ("a", f"DELETE FROM {t} WHERE id = 20"),
            ("a", "EXECUTE q"), ("a", f"INSERT INTO {o} VALUES (1)"), ("a", "COMMIT"))))
    return "  ".join(out)


def test_serializable_fetch_reports_the_writer_of_its_row(pgc_cluster, pgc_conn, expect):
    """A fetch by key reports who wrote that row, and nobody who wrote another row of the
    row group (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    expect.text(_cross(pgc_cluster, pgc_conn, schema, "ca", "DELETE FROM %t"), "all commit  all commit",
                "two overlapping serializable transactions that each delete a row by key and then read "
                "another row of the other one's row group both commit, as on heap (#2724)")
    expect.text(_cross(pgc_cluster, pgc_conn, schema, "cb", "DELETE FROM %t", plan=True), "all commit  all commit",
                "the same when each plans its read after the deletes (#2724)")
    expect.text(_cross(pgc_cluster, pgc_conn, schema, "cc", "UPDATE %t SET v = v + 1"), "all commit  all commit",
                "the same when each updates its row (#2724)")
    expect.text(_own_row(pgc_cluster, pgc_conn, schema, "oa", "SELECT v FROM %t WHERE id = 1508", NOT_BY_KEY),
                "a:40001:ssi  a:40001:ssi",
                "a row by key that another transaction deleted and committed, read after this transaction "
                "deleted another row of the row group: SSI refuses one with 40001, as on heap (#2724)")
    expect.text(_own_row(pgc_cluster, pgc_conn, schema, "os", "SELECT v FROM %t WHERE id = 1508", NOT_BY_KEY,
                         "SAVEPOINT s; DELETE FROM %t WHERE id = 1508; RELEASE s"),
                "a:40001:ssi  a:40001:ssi",
                "the same when the other transaction deleted the row in a savepoint (#2724)")
    expect.text(_own_row(pgc_cluster, pgc_conn, schema, "oc", "SELECT sum(v) FROM %t WHERE id BETWEEN 1400 AND 1600",
                         ("enable_seqscan", "enable_indexscan", "pgcolumnar.enable_custom_scan")),
                "a:40001:ssi  a:40001:ssi",
                "the same when a bitmap scan reads the row after many others (#2724)")
    begin = "BEGIN ISOLATION LEVEL SERIALIZABLE"
    pgc_conn.execute("CREATE TABLE wl (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO wl SELECT g, g FROM generate_series(1, 6000) g")
    pgc_conn.execute("DELETE FROM wl WHERE id = 3")
    pgc_conn.execute("ANALYZE wl")
    expect.text(_two(pgc_cluster, schema, NOT_BY_KEY, (
                    ("a", begin), ("a", "DELETE FROM wl WHERE id = 5500; SAVEPOINT f"), ("b", begin), ("b", "SELECT count(*) FROM pg_am"),
                    ("B", "DELETE FROM wl WHERE id = 1500; SAVEPOINT f"), ("a", "COMMIT"), ("a", begin),
                    ("a", "SELECT v FROM wl WHERE id = 1500"), ("b", "COMMIT"), ("a", "COMMIT"))), "all commit",
                "a DELETE that waited for another writer of its row group, and a later read of its row: all "
                "commit, for the DELETE read nothing that the other writer changed (#2724)")

    pgc_conn.execute("CREATE TABLE wf (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO wf SELECT g, g FROM generate_series(1, 6000) g")
    pgc_conn.execute("DELETE FROM wf WHERE id = 3")
    pgc_conn.execute("ANALYZE wf")
    snap = "SELECT count(*) FROM pg_am"
    expect.text(_two(pgc_cluster, schema, NOT_BY_KEY, (
                    ("b", begin), ("b", snap), ("a", begin), ("a", "DELETE FROM wf WHERE id = 2500"), ("a", "COMMIT"),
                    ("d", "DELETE FROM wf WHERE id = 2600"), ("a", begin), ("a", snap),
                    ("b", "DELETE FROM wf WHERE id = 1500"), ("a", "SELECT v FROM wf WHERE id = 1500"), ("b", "COMMIT"),
                    ("a", "DELETE FROM wf WHERE id = 4000"), ("a", "COMMIT"))), "all commit",
                "the same after two transactions deleted other rows of the row group, one after the other (#2724)")


def test_serializable_one_report_serves_later_reads(pgc_cluster, pgc_conn, expect):
    """One report of every writer serves the whole transaction. So A locks the table at the
    first one: its second read does not look again, and B finds the lock (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin = "BEGIN ISOLATION LEVEL SERIALIZABLE"
    pgc_conn.execute("CREATE TABLE mh (id int PRIMARY KEY, v int, ts timestamptz) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO mh SELECT g, -g, now() - interval '30 days' FROM generate_series(1, 3000) g")
    pgc_conn.execute("INSERT INTO mh SELECT g, -g, now() FROM generate_series(3001, 6000) g")
    pgc_conn.execute("CREATE TABLE mho (x int)")
    pgc_conn.execute("SELECT pgcolumnar.set_options('mh', ttl_column => 'ts', ttl_interval => '1 day')")
    pgc_conn.execute("ANALYZE mh")
    got = _two(pgc_cluster, schema, NOT_BY_KEY, (
        ("a", "PREPARE q(int) AS SELECT v FROM mh WHERE id = $1 LIMIT 1"), ("a", "EXECUTE q(1)"), ("a", begin),
        ("a", "SELECT count(*) FROM pg_am"), ("d", "CREATE TABLE mhe AS SELECT pgcolumnar.expire('mh') AS n"),
        ("d", "SELECT pgcolumnar.recluster('mh', 'v')"), ("b", begin), ("b", "SELECT count(*) FROM mho"),
        ("a", "EXECUTE q(1500)"), ("b", "DELETE FROM mh WHERE id = 4500"), ("b", "COMMIT"), ("a", "EXECUTE q(4500)"),
        ("a", "INSERT INTO mho VALUES (1)"), ("a", "COMMIT")))
    expect.text(f"{got} {_one(pgc_conn, 'SELECT n FROM mhe')}", "a:40001:ssi 1",
                "a read by key of a row that pgcolumnar.expire dropped, and a later one of a row that an "
                "online recluster moved, when a DELETE of the second row commits in between: SSI refuses one "
                "with 40001 (#2724)")


def test_serializable_one_report_is_for_one_table_and_transaction(pgc_cluster, pgc_conn, expect):
    """The report of one table says nothing of another one, and nothing in the next
    transaction (jdatcmd, review of #2755)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin, look = "BEGIN ISOLATION LEVEL SERIALIZABLE", "SELECT count(*) FROM pg_am"
    for t in ("mi", "mj"):
        pgc_conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING pgcolumnar")
        pgc_conn.execute(f"INSERT INTO {t} SELECT g, -g FROM generate_series(1, 6000) g")
    pgc_conn.execute("CREATE TABLE mjo (x int)")
    pgc_conn.execute("ANALYZE mi, mj")
    prepare = [("a", f"PREPARE {q}(int) AS SELECT v FROM {t} WHERE id = $1 LIMIT 1") for q, t in (("p", "mi"), ("q", "mj"))]
    prepare += [("a", "EXECUTE p(1)"), ("a", "EXECUTE q(1)")]

    def removed(key):
        return [("b", begin), ("b", "SELECT count(*) FROM mjo"), ("b", f"DELETE FROM mj WHERE id = {key}"), ("b", "COMMIT")]

    end = [("a", "INSERT INTO mjo VALUES (1)"), ("a", "COMMIT")]
    got = _two(pgc_cluster, schema, NOT_BY_KEY, prepare + [
        ("a", begin), ("a", look), ("d", "SELECT pgcolumnar.recluster('mi', 'v')"),
        ("d", "SELECT pgcolumnar.recluster('mj', 'v')")] + removed(4500)
        + [("a", "EXECUTE p(1500)"), ("a", "EXECUTE q(4500)")] + end)
    expect.text(got, "a:40001:ssi",
                "a read by key of a row that an online recluster moved and a DELETE then removed, after a read of "
                "another table that a recluster moved: SSI refuses one with 40001 (#2724)")
    got = _two(pgc_cluster, schema, NOT_BY_KEY, prepare + [
        ("a", begin), ("a", look), ("d", "SELECT pgcolumnar.recluster('mj', 'id')"), ("a", "EXECUTE q(1500)"),
        ("a", "COMMIT"), ("a", begin), ("a", look), ("d", "SELECT pgcolumnar.recluster('mj', 'v')")] + removed(4000)
        + [("a", "EXECUTE q(4000)")] + end)
    expect.text(got, "a:40001:ssi",
                "the same when the session's transaction before read the table after a recluster too (#2724)")


def test_serializable_writers_of_separate_rows_all_commit(pgc_cluster, pgc_conn, expect):
    """Each writer adds its bounds to column_extent at commit, and reads the others' to keep
    them few. A row that another writer has merged away since is reported to SSI. So A depended
    on D, and B on A, and B had to fail. D writes often, for a merge before each of them (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin = "BEGIN ISOLATION LEVEL SERIALIZABLE"
    pgc_conn.execute("CREATE TABLE sx (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO sx SELECT g, 0 FROM generate_series(1, 6000) g")
    pgc_conn.execute("ANALYZE sx")
    many = ("DO $$ BEGIN FOR i IN 1..40 LOOP COMMIT; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; "
            "UPDATE sx SET v = v + 1 WHERE id = 5900; END LOOP; END $$")
    got = _two(pgc_cluster, schema, NOT_BY_KEY, (
        ("a", begin), ("a", "SELECT v FROM sx WHERE id = 10"), ("b", begin), ("b", "SELECT v FROM sx WHERE id = 3000"),
        ("d", many), ("a", "UPDATE sx SET v = v + 1 WHERE id = 10"), ("a", "COMMIT"), ("d", many),
        ("b", "UPDATE sx SET v = v + 1 WHERE id = 3000"), ("b", "COMMIT")))
    expect.text(f"{got}, {_one(pgc_conn, 'SELECT sum(v) FROM sx')} updates", "all commit, 82 updates",
                "three SERIALIZABLE transactions that each read and update a row of their own by key, far apart, "
                "all commit: the upkeep of the column bounds at commit is no read of theirs (#2724)")


def test_serializable_range_readers_of_separate_rows_all_commit(pgc_cluster, pgc_conn, expect):
    """A range of five rows is one lock on their page. Two rows that were deleted long ago are
    on those pages too, one on each. A writer's flush merges their marks into its own, and has
    to check for readers of the rows it marked alone (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin = "BEGIN ISOLATION LEVEL SERIALIZABLE"
    pgc_conn.execute("CREATE TABLE sr (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO sr SELECT g, 0 FROM generate_series(1, 6000) g")
    pgc_conn.execute("ANALYZE sr")
    pgc_conn.execute("DELETE FROM sr WHERE id IN (20, 3020)")
    got = _two(pgc_cluster, schema, NOT_BY_KEY, (
        ("a", begin), ("a", "SELECT sum(v) FROM sr WHERE id BETWEEN 10 AND 14"),
        ("b", begin), ("b", "SELECT sum(v) FROM sr WHERE id BETWEEN 3010 AND 3014"),
        ("a", "UPDATE sr SET v = v + 1 WHERE id = 10"), ("a", "COMMIT"),
        ("b", "UPDATE sr SET v = v + 1 WHERE id = 3010"), ("b", "COMMIT")))
    expect.text(f"{got}, {_one(pgc_conn, 'SELECT sum(v) FROM sr')} updates", "all commit, 2 updates",
                "two SERIALIZABLE transactions that each read five rows by key and update one of them, far apart "
                "in one row group, both commit: a writer conflicts with no reader of a row that others deleted "
                "before (#2724)")


def test_serializable_reports_after_a_commit_that_failed(pgc_cluster, pgc_conn, expect):
    """A's commit fails in the upkeep of the column bounds. A report that stayed off would lose
    the next conflict of the session. A reads with a scan what B wrote, and B what A writes (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    pgc_conn.execute("CREATE TABLE er (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO er SELECT g, 1 FROM generate_series(1, 6000) g")
    got = []
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a, psycopg.connect(pgc_cluster.dsn(), autocommit=True) as b:
        begin = ("BEGIN ISOLATION LEVEL SERIALIZABLE", "SELECT pg_current_xact_id()")
        for who, steps in (
                ("a", (f'SET search_path TO "{schema}", public', "SET lock_timeout = '300ms'", "BEGIN",
                       "INSERT INTO er VALUES (7000, 1)")),
                ("b", (f'SET search_path TO "{schema}", public', "BEGIN",
                       "LOCK TABLE pgcolumnar.column_extent IN ACCESS EXCLUSIVE MODE")),
                ("a", ("COMMIT",)), ("b", ("ROLLBACK",)), ("a", ("RESET lock_timeout",) + begin), ("b", begin),
                ("b", ("SELECT sum(v) FROM er WHERE v = 2", "INSERT INTO er VALUES (8000, 3)", "COMMIT")),
                ("a", ("SELECT sum(v) FROM er WHERE v = 3", "INSERT INTO er VALUES (8001, 2)", "COMMIT"))):
            for sql in steps:
                err = _error({"a": a, "b": b}[who], sql, who)
                if err:
                    got.append(err)
                    break
    expect.text(" ".join(got), "a:55P03:canceling statement due to lock timeout a:40001:ssi",
                "after a commit that failed in the upkeep of the column bounds, the session still reports its reads: "
                "of two SERIALIZABLE transactions in a write skew one fails (#2724)")


def test_serializable_read_of_a_row_with_many_old_versions(pgc_cluster, pgc_conn, expect):
    """An UPDATE of a row leaves an index entry for the old version. A SERIALIZABLE read by key
    locks the row of each entry it meets, and core turns more than 32 locks into one on the
    table. So such a read has to mark the entries that nobody needs, as it does on heap (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin, out = "BEGIN ISOLATION LEVEL SERIALIZABLE", []
    for am in ("pgcolumnar", "heap"):
        t = f"hr_{am}"
        pgc_conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        pgc_conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 6000) g")
        pgc_conn.execute(f"ANALYZE {t}")
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as d:
            d.execute(f'SET search_path TO "{schema}", public')
            for name in NOT_BY_KEY:
                d.execute(f"SET {name} = off")
            for i in (10, 3000):
                d.execute("DO $$ BEGIN FOR i IN 1..40 LOOP COMMIT; SET TRANSACTION ISOLATION LEVEL SERIALIZABLE; "
                          f"UPDATE {t} SET v = v + 1 WHERE id = {i}; END LOOP; END $$")
        got = _two(pgc_cluster, schema, NOT_BY_KEY, (
            ("a", begin), ("b", begin), ("a", f"SELECT v FROM {t} WHERE id = 10"), ("b", f"SELECT v FROM {t} WHERE id = 3000"),
            ("a", f"UPDATE {t} SET v = v + 1 WHERE id = 10"), ("a", "COMMIT"),
            ("b", f"UPDATE {t} SET v = v + 1 WHERE id = 3000"), ("b", "COMMIT")))
        out.append(f"{got} {_one(pgc_conn, f'SELECT sum(v) FROM {t}')}")
    expect.text("|".join(out), "all commit 82|all commit 82",
                "two overlapping SERIALIZABLE transactions that each read and update a row of their own by key both commit, "
                "when 40 SERIALIZABLE transactions updated each row before, as on heap (#2724)")


def test_serializable_reads_after_an_old_index_entry_are_reported(pgc_cluster, pgc_conn, expect):
    """The look at an index entry of an old version reports nothing to SSI. The reads of the
    transaction after it have to report again (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin, out = "BEGIN ISOLATION LEVEL SERIALIZABLE", []
    for am in AMS:
        t = f"hq_{am}"
        pgc_conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        pgc_conn.execute(f"INSERT INTO {t} SELECT g, 1 FROM generate_series(1, 2000) g")
        pgc_conn.execute(f"ANALYZE {t}")
        pgc_conn.execute(f"UPDATE {t} SET v = 5 WHERE id = 10")
        out.append(_two(pgc_cluster, schema, NOT_BY_KEY, (
            ("a", begin), ("b", begin), ("a", f"SELECT v FROM {t} WHERE id = 10"),
            ("b", f"SELECT count(*) FROM {t} WHERE v = 2"), ("b", f"INSERT INTO {t} VALUES (3000, 3)"), ("b", "COMMIT"),
            ("a", f"SELECT count(*) FROM {t} WHERE v = 3"), ("a", f"INSERT INTO {t} VALUES (3001, 2)"), ("a", "COMMIT"))))
    expect.text("  ".join(out), "a:40001:ssi  a:40001:ssi",
                "a SERIALIZABLE transaction that met an index entry of an old version still reports its later reads: SSI refuses one of two with 40001, as on heap (#2724)")


def test_serializable_fetch_with_marks_out_of_order(pgc_cluster, pgc_conn, expect):
    """Six writers mark a row each. Their versions of the marks fill a page, and the later
    ones go to an earlier page that VACUUM freed, so the catalog gives them in another order
    than they were written. The report names the one that deleted the row, the first (#2724)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    page = "SELECT (ctid::text::point)[0]::int FROM pgcolumnar.delete_vector ORDER BY storage_id DESC LIMIT 1"
    begin = "BEGIN ISOLATION LEVEL SERIALIZABLE"
    out, pages = [], []
    for am in AMS:
        t, o = f"vo_{am}", f"voo_{am}"
        pgc_conn.execute(f"CREATE TABLE vop (id int) USING {am}")
        for _ in range(12):
            pgc_conn.execute("INSERT INTO vop SELECT g FROM generate_series(1, 14000) g")
        pgc_conn.execute("DELETE FROM vop WHERE hashint4(id) % 2 = 0")
        pgc_conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        pgc_conn.execute(f"CREATE TABLE {o} (x int)")
        pgc_conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 14000) g")
        pgc_conn.execute(f"ANALYZE {t}")
        pgc_conn.execute(f"DELETE FROM {t} WHERE id > 4000 AND hashint4(id) % 2 = 0")
        pgc_conn.execute("DROP TABLE vop")
        pgc_conn.execute("VACUUM pgcolumnar.delete_vector")
        if am == "pgcolumnar":
            pages.append(_one(pgc_conn, page))
        out.append(_two(pgc_cluster, schema, NOT_BY_KEY, [
            ("a", f"PREPARE q AS SELECT v FROM {t} WHERE id = 1000"), ("a", "EXECUTE q"), ("a", begin), ("b", begin),
            ("a", "SELECT count(*) FROM pg_am"), ("b", f"SELECT count(*) FROM {o}"),
            ("b", f"DELETE FROM {t} WHERE id = 1000"), ("b", "COMMIT")]
            + [("d", f"DELETE FROM {t} WHERE id = {i}") for i in range(1001, 1006)]
            + [("a", "EXECUTE q"), ("a", f"INSERT INTO {o} VALUES (1)"), ("a", "COMMIT")]))
        if am == "pgcolumnar":
            pages.append(_one(pgc_conn, page))
    expect.text("earlier" if pages[1] < pages[0] else f"{pages[0]} then {pages[1]}", "earlier",
                "premise: later marks of the row group are on an earlier page of the catalog than its first "
                "marks (#2724)")
    expect.text("  ".join(out), "a:40001:ssi  a:40001:ssi",
                "a row by key that the first of six transactions deleted after the reader's snapshot, when "
                "later marks are on an earlier page: SSI refuses one with 40001, as on heap (#2724)")


LATERAL = "(SELECT v FROM %t t WHERE t.id = k.id OFFSET 0) s"


def test_serializable_later_fetch_with_unchanged_marks(pgc_cluster, pgc_conn, expect):
    """The marks do not change while one statement fetches two rows. The second fetch has to
    report its own writer, and not only the first (jdatcmd, review of #2748)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin, out = "BEGIN ISOLATION LEVEL SERIALIZABLE", []
    for am in AMS:
        t, o = f"lf_{am}", f"lfo_{am}"
        pgc_conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        pgc_conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 2000) g")
        pgc_conn.execute(f"CREATE TABLE {o} (x int)")
        pgc_conn.execute(f"ANALYZE {t}")
        out.append(_two(pgc_cluster, schema, NOT_BY_KEY, (
            ("a", begin), ("b", begin), ("a", "SELECT count(*) FROM pg_am"), ("b", f"SELECT count(*) FROM {o}"),
            ("b", f"DELETE FROM {t} WHERE id = 2"), ("b", "COMMIT"),
            ("a", "SELECT s.v FROM (VALUES (9), (2)) k(id) CROSS JOIN LATERAL " + LATERAL.replace("%t", t)),
            ("a", f"INSERT INTO {o} VALUES (1)"), ("a", "COMMIT"))))
    expect.text("  ".join(out), "a:40001:ssi  a:40001:ssi",
                "one statement fetches two rows of a row group by key, and the second was deleted after its "
                "snapshot: SSI refuses one with 40001, as on heap (#2724)")


def test_serializable_fetch_of_a_row_the_later_writer_deleted(pgc_cluster, pgc_conn, expect):
    """Two transactions mark a row each, and the second one's row is fetched. The report has to
    name the second, and not the first whose version it finds (jdatcmd, review of #2748)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    begin, out = "BEGIN ISOLATION LEVEL SERIALIZABLE", []
    for am in AMS:
        t, o = f"lw_{am}", f"lwo_{am}"
        pgc_conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        pgc_conn.execute(f"INSERT INTO {t} SELECT g, g FROM generate_series(1, 2000) g")
        pgc_conn.execute(f"CREATE TABLE {o} (x int)")
        pgc_conn.execute(f"ANALYZE {t}")
        out.append(_two(pgc_cluster, schema, NOT_BY_KEY, (
            ("a", begin), ("b", begin), ("a", "SELECT count(*) FROM pg_am"), ("b", f"SELECT count(*) FROM {o}"),
            ("d", f"DELETE FROM {t} WHERE id = 5"), ("b", f"DELETE FROM {t} WHERE id = 1"), ("b", "COMMIT"),
            ("a", f"SELECT v FROM {t} WHERE id = 1"), ("a", f"INSERT INTO {o} VALUES (1)"), ("a", "COMMIT"))))
    expect.text("  ".join(out), "a:40001:ssi  a:40001:ssi",
                "a row by key that the second of two transactions deleted after the reader's snapshot, when the "
                "first deleted another row of the row group: SSI refuses one with 40001, as on heap (#2724)")


def test_serializable_fetches_that_change_the_row_group(pgc_cluster, pgc_conn, expect):
    """40 fetches by key go from one row group to another and back, and 40 transactions marked
    other rows after the snapshot. Each version of the marks is in TOAST here, in three chunks.
    A fetch that reads every version reads 5,160 (jdatcmd, review of #2748)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    pgc_conn.execute("CREATE TABLE sw (id int PRIMARY KEY, v int) USING pgcolumnar")
    for lo in (1, 40001):
        pgc_conn.execute(f"INSERT INTO sw SELECT g, g FROM generate_series({lo}, {lo + 39999}) g")
    pgc_conn.execute("DELETE FROM sw WHERE id % 40000 > 4000 AND hashint4(id) % 2 = 0")
    pgc_conn.execute("CREATE TABLE swk AS SELECT n, (n % 2) * 40000 + n AS id FROM generate_series(1, 40) n")
    pgc_conn.execute("ANALYZE sw, swk")
    chunks = ("SELECT pg_stat_get_xact_tuples_returned(i.indexrelid) FROM pg_class c JOIN pg_index i "
              "ON i.indrelid = c.reltoastrelid WHERE c.oid = 'pgcolumnar.delete_vector'::regclass")
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f'SET search_path TO "{schema}", public')
        for name in NOT_BY_KEY:
            a.execute(f"SET {name} = off")
        a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        a.execute("SELECT count(*) FROM pg_am")
        for i in range(1, 41):
            pgc_conn.execute(f"DELETE FROM sw WHERE id = {(i % 2) * 40000 + 1000 + i}")
        before = _one(a, chunks)
        rows = _one(a, "SELECT count(s.v) FROM (SELECT * FROM swk ORDER BY n) k CROSS JOIN LATERAL "
                    + LATERAL.replace("%t", "sw"))
        read = _one(a, chunks) - before
        a.execute("ROLLBACK")
    expect.text(f"{rows} rows, {'few' if 0 < read < 1600 else read} chunks", "40 rows, few chunks",
                "fetches by key that go from one row group to another and back, after 40 transactions that the "
                "snapshot does not see marked other rows, do not read every version of the marks (#2724)")


def test_serializable_analyze(pgc_cluster, pgc_conn, expect):
    """ANALYZE reads without a snapshot, and its read took the predicate lock with that. The
    server crashed. Heap's ANALYZE takes no such lock, so this must not either (#2769)."""
    import time

    schema, out = _one(pgc_conn, "SELECT current_schema()"), []
    for am in AMS:
        pgc_conn.execute(f"CREATE TABLE an_{am} (id int PRIMARY KEY, v int) USING {am}")
        pgc_conn.execute(f"INSERT INTO an_{am} SELECT g, 0 FROM generate_series(1, 3000) g")
    for am in AMS:
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
                a.execute(f'SET search_path TO "{schema}", public')
                a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
                a.execute(f"ANALYZE an_{am}")
                locks = _one(a, "SELECT count(*) FROM pg_locks WHERE mode = 'SIReadLock' "
                                f"AND relation = 'an_{am}'::regclass")
                a.execute("COMMIT")
                rows = _one(a, f"SELECT reltuples::int FROM pg_class WHERE oid = 'an_{am}'::regclass")
            out.append(f"{locks} locks, {rows} rows")
        except psycopg.Error as exc:
            out.append(str(exc).splitlines()[0])
            time.sleep(5)  # the server restarts after a crash
    expect.text("  ".join(out), "0 locks, 3000 rows  0 locks, 3000 rows",
                "ANALYZE in a SERIALIZABLE transaction counts the rows and takes no predicate lock on the "
                "table, as on heap (#2769)")


def _ranges(pgc_cluster, conn, stem, when, first, last, row, write=False):
    """A reads first..last by key, or with `write` updates them, and B updates `row`,
    or inserts it when that is 7000. -> the errors and the sum, columnar and heap.

    Rows 11 to 30 were updated one by one, so each is in a row group of its own. B read the row
    that A writes. `when` says whether A knows the row groups: with "cold" it never read the
    table, and with "before" or "after" it read it before or after those updates. A prepares
    its read, because planning a query reads the list too (#2766)."""
    schema = _one(conn, "SELECT current_schema()")
    begin, out = "BEGIN ISOLATION LEVEL SERIALIZABLE", []
    for am in AMS:
        t = f"{stem}_{am}"
        conn.execute(f"CREATE TABLE {t} (id int PRIMARY KEY, v int) USING {am}")
        conn.execute(f"INSERT INTO {t} SELECT g, 0 FROM generate_series(1, 6000) g")
        conn.execute(f"ANALYZE {t}")
        know = [("a", "EXECUTE r(5000, 5000)")]
        verb = f"UPDATE {t} SET v = v + 1" if write else f"SELECT sum(v) FROM {t}"
        prepare = [("a", f"PREPARE r AS {verb} WHERE id BETWEEN $1 AND $2")]
        steps = [("d", f"UPDATE {t} SET v = v + 1 WHERE id = {i}") for i in range(11, 31)]
        steps = {"before": know + steps, "after": steps + know, "cold": steps}[when]
        errs = _two(pgc_cluster, schema, NOT_BY_KEY, prepare + steps + [
            ("a", begin), ("a", "SELECT count(*) FROM pg_am"), ("b", begin), ("b", f"SELECT v FROM {t} WHERE id = 3000"),
            ("b", f"INSERT INTO {t} VALUES (7000, 1)" if row == 7000 else f"UPDATE {t} SET v = v + 1 WHERE id = {row}"),
            ("b", "COMMIT"),
            ("a", f"EXECUTE r({first}, {last})"),
            ("a", f"UPDATE {t} SET v = v + 1 WHERE id = 3000"), ("a", "COMMIT")])
        out.append(f"{errs or 'all commit'} {_one(conn, f'SELECT sum(v) FROM {t}')}")
    return "  ".join(out)


def test_serializable_range_over_many_row_groups(pgc_cluster, pgc_conn, expect):
    expect.text(_ranges(pgc_cluster, pgc_conn, "ra", "after", 11, 30, 4000), "all commit 22  all commit 22",
                "a SERIALIZABLE read by key of 20 rows in 20 row groups does not conflict with a writer of "
                "another row, as on heap (#2766)")


def test_serializable_range_over_many_row_groups_cold(pgc_cluster, pgc_conn, expect):
    expect.text(_ranges(pgc_cluster, pgc_conn, "rb", "cold", 11, 30, 4000), "all commit 22  all commit 22",
                "the same in a session that never read the table (#2766)")


def test_serializable_row_group_of_another_session(pgc_cluster, pgc_conn, expect):
    expect.text(_ranges(pgc_cluster, pgc_conn, "rc", "before", 15, 15, 4000), "all commit 22  all commit 22",
                "the same for one row, in a row group that another session wrote after this one read the "
                "table (#2766)")


def test_serializable_update_over_many_row_groups(pgc_cluster, pgc_conn, expect):
    expect.text(_ranges(pgc_cluster, pgc_conn, "re", "cold", 11, 30, 4000, write=True), "all commit 42  all commit 42",
                "the same when it updates the 20 rows by key (#2766)")


def test_serializable_range_over_many_row_groups_real_conflict(pgc_cluster, pgc_conn, expect):
    got = [_ranges(pgc_cluster, pgc_conn, f"rd{when}", when, 11, 30, 30) for when in ("after", "cold", "before")]
    expect.text("/".join(got), "/".join(["a:40001:ssi 21  a:40001:ssi 21"] * 3),
                "and when the writer updated the last of the 20 rows, SSI refuses the reader with 40001, as on "
                "heap (#2766)")


def test_serializable_lookup_of_a_row_the_snapshot_does_not_see(pgc_cluster, pgc_conn, expect):
    got = [_ranges(pgc_cluster, pgc_conn, f"rf{when}", when, 7000, 7000, 7000) for when in ("after", "cold", "before")]
    expect.text("/".join(got), "/".join(["a:40001:ssi 21  a:40001:ssi 21"] * 3),
                "and when the writer inserted the row that the reader looks up by key and does not see, SSI "
                "refuses the reader with 40001, as on heap (#2766)")


def test_serializable_read_does_not_walk_the_update_pointers(pgc_cluster, pgc_conn, expect):
    """A SERIALIZABLE read by key asks for each row whether a rewrite moved it. The answer is in
    row_forward, where each UPDATE leaves a pointer too, and it read all those of the row
    group (#2768)."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    pgc_conn.execute("CREATE TABLE mv (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO mv SELECT g, 0 FROM generate_series(1, 2000) g")
    pgc_conn.execute("ANALYZE mv")
    for i in range(1, 201):
        pgc_conn.execute(f"UPDATE mv SET v = 1 WHERE id = {i}")
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f'SET search_path TO "{schema}", public')
        for name in NOT_BY_KEY:
            a.execute(f"SET {name} = off")
        a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        total, rows = a.execute("SELECT sum(v), count(*) FROM mv WHERE id BETWEEN 101 AND 600").fetchone()
        read = _one(a, "SELECT pg_stat_get_xact_tuples_returned('pgcolumnar.row_forward_idx'::regclass)")
        a.execute("COMMIT")
    there = _one(pgc_conn, "SELECT count(*) FROM pgcolumnar.row_forward "
                           "WHERE storage_id = pgcolumnar.get_storage_id('mv'::regclass)")
    expect.text(f"sum {total} of {rows} rows, {'few' if read <= 1000 else read} pointers read, {there} there",
                "sum 100 of 500 rows, few pointers read, 200 there",
                "a SERIALIZABLE read by key of 500 rows does not read the 200 update pointers of their row "
                "group for each row (#2768)")


def test_serializable_read_by_ctid_during_an_open_rewrite(pgc_cluster, pgc_conn, expect):
    """An open online rewrite has turned the row locks into one on the table before this read
    takes its own. The read finds the row group retired, and locks the table (#2768). It reads
    by ctid, as an index has the row's new entry by then."""
    schema = _one(pgc_conn, "SELECT current_schema()")
    pgc_conn.execute("CREATE TABLE om (id int PRIMARY KEY, v int) USING pgcolumnar")
    pgc_conn.execute("INSERT INTO om SELECT g, -g FROM generate_series(1, 3000) g")
    pgc_conn.execute("CREATE TABLE omo (x int)")
    pgc_conn.execute("ANALYZE om")
    pgc_conn.execute("DELETE FROM om WHERE id = 3")
    at = _one(pgc_conn, "SELECT ctid::text FROM om WHERE id = 1500")
    a, b, d = (psycopg.connect(pgc_cluster.dsn(), autocommit=True) for _ in range(3))
    try:
        for c in (a, b, d):
            c.execute(f'SET search_path TO "{schema}", public')
        d.execute("BEGIN")
        d.execute("SELECT pgcolumnar.compact_rewrite('om', 0.0, 0)")
        a.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        read = a.execute(f"SELECT v FROM om WHERE ctid = '{at}'").fetchall()
        d.execute("COMMIT")
        moved = _one(pgc_conn, "SELECT ctid::text FROM om WHERE id = 1500") != at
        b.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        errs = []
        for c, sql, tag in ((b, "SELECT count(*) FROM omo", "b"), (b, "DELETE FROM om WHERE id = 1500", "b"),
                            (b, "COMMIT", "b"), (a, "INSERT INTO omo VALUES (1)", "a"), (a, "COMMIT", "a")):
            if not any(e.startswith(tag) for e in errs):
                st = _error(c, sql, tag)
                if st:
                    errs.append(st)
    finally:
        for c in (a, b, d):
            c.close()
    expect.text(f"{read} moved={moved} {' '.join(errs) or 'both commit'}", "[(-1500,)] moved=True a:40001:ssi",
                "a read by ctid of a row that an open online rewrite has moved, and a delete of the row at its new place "
                "after the rewrite commits: SSI refuses one with 40001 (#2768)")
