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
which every serializable read takes and every write checks (#2498), and heap SSI on
columnar's catalog tables, which the read reads and a write later changes. The
catalog alone missed a skew of two DELETEs in one row group. One arm pins each, so
a change that dropped either would turn it red rather than lose it silently.

The DELETE arms (#2498) repeat the doctors with deletes: in one row group, with the
first committing before the second deletes, with a delete vector already present,
with an UPDATE against a DELETE, in two row groups, and through an index.

The two sessions are two connections. The second write runs in a thread, because
on columnar it can wait for the first session to commit (see `_skew`).
"""
import psycopg

AMS = ("pgcolumnar", "heap")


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

    reader = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    try:
        reader.execute(f'SET search_path TO "{schema}", public')
        reader.execute("BEGIN ISOLATION LEVEL SERIALIZABLE")
        reader.execute("SELECT count(*) FROM doc1_pgcolumnar WHERE on_call")
        rg, dv = reader.execute(
            "SELECT count(*) FILTER (WHERE c.relname IN ('row_group', 'row_group_pkey')), "
            "count(*) FILTER (WHERE c.relname IN ('delete_vector', 'delete_vector_pkey')) "
            "FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
            "WHERE l.mode = 'SIReadLock' AND l.pid = pg_backend_pid()").fetchone()
        reader.execute("COMMIT")
    finally:
        reader.close()
    expect.text("held" if rg >= 1 and dv >= 1 else f"{rg}/{dv}", "held",
                "a serializable read of a columnar table holds SIRead locks on columnar's row_group and delete_vector catalog")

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
            n = c.execute("SELECT count(*) FROM pg_locks WHERE mode = 'SIReadLock' AND locktype = 'relation' "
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
                "1/1/1", "a serializable read of a columnar table holds a relation-level SIRead lock on the table, by a "
                "scan, through an index and by ctid (#2498)")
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
