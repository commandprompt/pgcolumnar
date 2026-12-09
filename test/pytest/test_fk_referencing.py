"""A foreign key may refer to a columnar table (#2095). The pytest twin of
`test/fk_referencing.sh`, every check by the shell's name.

Referential integrity reads the referenced row with FOR KEY SHARE. Until row locks
(#2095) a columnar table could not take that lock, so such a constraint was refused at
DDL (#1341), by both routes: creating the constraint, and converting a referenced table
to columnar. Now each route is accepted and the constraint is enforced: a child row with
a parent row is accepted, an orphan fails with 23503, and a DELETE of a referenced parent
row fails with 23503. The controls kept from the refusal hold everything else steady:
other constraints, heap-to-heap keys, a columnar table referring to a heap table, and
conversions of an unreferenced table, of the referencing side and back to heap.

The tests from `test_an_update_of_a_committed_columnar_referencing_row` on hold an
UPDATE of a columnar row that references a heap parent (#2450): from PG 17 every one
failed with 0A000, because core asks the slot whether this transaction inserted the old
row. Each arm runs against a heap child too, and names both answers.
"""
import psycopg


def _err(conn, sql):
    """-> '' when sql succeeds, else the error's message, detail and hint, joined."""
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        return ""
    except psycopg.Error as exc:
        d = exc.diag
        return " ".join(x for x in (d.message_primary, d.message_detail, d.message_hint) if x) or str(exc)


def _has(text, needle):
    return "yes" if needle in text else f"no ({text})"


def _ok(text):
    return "yes" if not text else f"no ({text})"


def _one(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()[0]


def _run(conn, *sqls):
    with conn.cursor() as cur:
        for sql in sqls:
            cur.execute(sql)


def test_a_foreign_key_may_refer_to_a_columnar_table(pgc_conn, expect):
    conn = pgc_conn
    _run(conn, "CREATE TABLE fk_parent (id int PRIMARY KEY) USING pgcolumnar",
         "INSERT INTO fk_parent VALUES (1), (2)")
    expect.text(_ok(_err(conn, "CREATE TABLE fk_child (id int REFERENCES fk_parent(id))")), "yes",
                "a foreign key can refer to a columnar table")
    expect.text(_ok(_err(conn, "INSERT INTO fk_child VALUES (1)")), "yes",
                "a child row whose parent row exists is accepted")
    expect.text(_has(_err(conn, "INSERT INTO fk_child VALUES (9)"), "violates foreign key constraint"), "yes",
                "a child row with no parent row fails with 23503")
    expect.text(_has(_err(conn, "DELETE FROM fk_parent WHERE id = 1"), "violates foreign key constraint"), "yes",
                "a DELETE of a parent row a child refers to fails with 23503")

    _run(conn, "CREATE TABLE fk_child2 (id int)", "INSERT INTO fk_child2 VALUES (2), (7)")
    add = "ALTER TABLE fk_child2 ADD CONSTRAINT fk_c2 FOREIGN KEY (id) REFERENCES fk_parent(id)"
    expect.text(_has(_err(conn, add), "violates foreign key constraint"), "yes",
                "ALTER TABLE ADD CONSTRAINT referring to a columnar table refuses an existing orphan row")
    _run(conn, "DELETE FROM fk_child2 WHERE id = 7")
    expect.text(_ok(_err(conn, add)), "yes", "and once the orphan is gone the constraint is added")


def test_the_referencing_side_still_works(pgc_conn, expect):
    conn = pgc_conn
    _run(conn, "CREATE TABLE fk_h_parent (id int PRIMARY KEY)", "INSERT INTO fk_h_parent VALUES (1), (2), (3)")
    expect.text(_ok(_err(conn, "CREATE TABLE fk_c_child (id int REFERENCES fk_h_parent(id), v text) "
                               "USING pgcolumnar")), "yes",
                "a columnar table may reference a heap table")
    _err(conn, "INSERT INTO fk_c_child VALUES (1, 'a'), (2, 'b')")
    expect.num(_one(conn, "SELECT count(*) FROM fk_c_child"), 2, "and rows that satisfy it are accepted")
    expect.text(_has(_err(conn, "INSERT INTO fk_c_child VALUES (99, 'nope')"), "violates foreign key constraint"),
                "yes", "a row that violates it is still rejected")
    # A deferred key asks under SnapshotSelf whether the row is still live before it
    # checks it (RI_FKey_check). Heap skips a row deleted before commit; pgcolumnar
    # answered "live" until #2060 and failed with 23503. The check above is the control.
    _run(conn, "CREATE TABLE fk_dc_child (id int, pid int REFERENCES fk_h_parent(id) "
               "DEFERRABLE INITIALLY DEFERRED) USING pgcolumnar")
    dc = _err(conn, "BEGIN; INSERT INTO fk_dc_child VALUES (3, 99999); "
                    "DELETE FROM fk_dc_child WHERE id = 3; COMMIT")
    if dc:
        _err(conn, "ROLLBACK")
    expect.text(f"{'ok' if not dc else f'no ({dc})'}|{_one(conn, 'SELECT count(*) FROM fk_dc_child')}", "ok|0",
                "a deferred foreign key does not check a referencing row deleted before commit, as heap")


def test_constraints_that_need_no_row_lock_are_unaffected(pgc_conn, expect):
    conn = pgc_conn
    expect.text(_ok(_err(conn, "CREATE TABLE fk_other (id int PRIMARY KEY, k int UNIQUE, v int CHECK (v > 0), "
                               "w int NOT NULL) USING pgcolumnar")), "yes",
                "primary key, unique, check and not-null on a columnar table are unaffected")
    _err(conn, "INSERT INTO fk_other VALUES (1, 10, 5, 7)")
    expect.num(_one(conn, "SELECT count(*) FROM fk_other"), 1, "and they still work")
    expect.text(_has(_err(conn, "INSERT INTO fk_other VALUES (1, 11, 5, 7)"), "duplicate key"), "yes",
                "the primary key is still enforced")
    _run(conn, "CREATE TABLE fk_hh_parent (id int PRIMARY KEY)")
    expect.text(_ok(_err(conn, "CREATE TABLE fk_hh_child (id int REFERENCES fk_hh_parent(id))")), "yes",
                "a foreign key between two heap tables is unaffected")


def test_converting_a_referenced_table(pgc_conn, expect):
    conn = pgc_conn
    _run(conn, "CREATE TABLE fk_conv_parent (id int PRIMARY KEY)",
         "CREATE TABLE fk_conv_child (id int REFERENCES fk_conv_parent(id))",
         "INSERT INTO fk_conv_parent VALUES (1)", "INSERT INTO fk_conv_child VALUES (1)")
    expect.text(_ok(_err(conn, "ALTER TABLE fk_conv_parent SET ACCESS METHOD pgcolumnar")), "yes",
                "an FK-referenced table converts to columnar")
    expect.text(_one(conn, "SELECT am.amname::text FROM pg_class c JOIN pg_am am ON am.oid = c.relam "
                           "WHERE c.oid = 'fk_conv_parent'::regclass"), "pgcolumnar", "and the parent is columnar")
    _err(conn, "INSERT INTO fk_conv_parent VALUES (2)")
    expect.text(_ok(_err(conn, "INSERT INTO fk_conv_child VALUES (2)")), "yes",
                "the child is still writable afterwards")
    expect.text(_has(_err(conn, "INSERT INTO fk_conv_child VALUES (9)"), "violates foreign key constraint"), "yes",
                "and a child row with no parent row still fails with 23503 after the conversion")
    _run(conn, "CREATE TABLE fk_hconv_parent (id int PRIMARY KEY)",
         "CREATE TABLE fk_hconv_child (id int REFERENCES fk_hconv_parent(id))")
    helper = _ok(_err(conn, "SELECT pgcolumnar.alter_table_set_access_method('fk_hconv_parent', 'pgcolumnar')"))
    am = _one(conn, "SELECT am.amname::text FROM pg_class c JOIN pg_am am ON am.oid = c.relam "
                    "WHERE c.oid = 'fk_hconv_parent'::regclass")
    expect.text(f"{helper}/{am}", "yes/pgcolumnar", "the conversion helper converts an FK-referenced table too")

    # Controls kept from the refusal (#1341).
    _run(conn, "CREATE TABLE fk_conv_plain (id int PRIMARY KEY)", "INSERT INTO fk_conv_plain VALUES (1)")
    expect.text(_ok(_err(conn, "ALTER TABLE fk_conv_plain SET ACCESS METHOD pgcolumnar")), "yes",
                "a table with no foreign key still converts")
    expect.text(_ok(_err(conn, "ALTER TABLE fk_conv_child SET ACCESS METHOD pgcolumnar")), "yes",
                "converting the referencing side is still allowed")
    expect.text(_ok(_err(conn, "ALTER TABLE fk_conv_parent ADD COLUMN note text")), "yes",
                "an unrelated ALTER TABLE on a referenced table is unaffected")
    expect.text(_ok(_err(conn, "ALTER TABLE fk_conv_plain SET ACCESS METHOD heap")), "yes",
                "converting back to heap is unaffected")
    # And the referenced table itself, back to a row store.
    expect.text(_ok(_err(conn, "ALTER TABLE fk_conv_parent SET ACCESS METHOD heap")), "yes",
                "an FK-referenced table may still be set to a row store")


def test_a_partitioned_referenced_parent(pgc_conn, expect):
    """Core clones the foreign key to each new partition. A columnar partition of a
    referenced parent, and setting the parent's access method, were refused until row
    locks (#201). Now both go through, and the constraint holds."""
    conn = pgc_conn
    _run(conn, "CREATE TABLE fk_pp (id int PRIMARY KEY) PARTITION BY RANGE (id)",
         "CREATE TABLE fk_pp1 PARTITION OF fk_pp FOR VALUES FROM (1) TO (100)",
         "CREATE TABLE fk_pc (id int REFERENCES fk_pp(id))")
    expect.text(_ok(_err(conn, "CREATE TABLE fk_pp2 PARTITION OF fk_pp FOR VALUES FROM (100) TO (200) "
                               "USING pgcolumnar")), "yes",
                "a columnar partition of an FK-referenced parent can be created")
    _err(conn, "INSERT INTO fk_pp VALUES (150)")
    pok = "ok" if not _err(conn, "INSERT INTO fk_pc VALUES (150)") else "no"
    bad = _err(conn, "INSERT INTO fk_pc VALUES (160)")
    pbad = "23503" if "violates foreign key constraint" in bad else f"no ({bad})"
    expect.text(f"{pok}|{pbad}", "ok|23503",
                "a child row referring to a row in the columnar partition is accepted, "
                "and one with no parent row fails with 23503")
    major = int(_one(conn, "SHOW server_version_num")) // 10000
    if major >= 17:
        aok = _ok(_err(conn, "ALTER TABLE fk_pp SET ACCESS METHOD pgcolumnar"))
        n = _one(conn, "SELECT count(*) FROM pg_class c JOIN pg_am a ON a.oid = c.relam "
                       "WHERE c.oid = 'fk_pp'::regclass AND a.amname = 'pgcolumnar'")
        expect.text(f"{aok}/{n}", "yes/1",
                    "setting the access method of an FK-referenced partitioned parent to columnar is accepted")
    expect.num(0 if not _err(conn, "CREATE TABLE fk_pp3 PARTITION OF fk_pp FOR VALUES FROM (200) TO (300)") else 1,
               0, "and a partition can still be created the ordinary way")

    _run(conn, "CREATE TABLE fk_free (id int) PARTITION BY RANGE (id)")
    if major >= 17:
        expect.num(0 if not _err(conn, "ALTER TABLE fk_free SET ACCESS METHOD pgcolumnar") else 1, 0,
                   "a partitioned table with no foreign key still converts")
        _err(conn, "CREATE TABLE fk_free1 PARTITION OF fk_free FOR VALUES FROM (1) TO (100)")
        expect.text(_one(conn, "SELECT amname::text FROM pg_class c JOIN pg_am a ON a.oid = c.relam "
                               "WHERE c.oid = 'fk_free1'::regclass"), "pgcolumnar",
                    "and its partitions inherit the columnar access method")
    else:
        # Before 17 core refuses SET ACCESS METHOD on every partitioned table, so the
        # refusal must be core's, by core's message.
        expect.text(_has(_err(conn, "ALTER TABLE fk_free SET ACCESS METHOD pgcolumnar"),
                         "cannot change access method of a partitioned table"), "yes",
                    "before 17, core refuses this for every partitioned table")


# --- updating a columnar row that references a heap parent (#2450) ---------------
#
# On an UPDATE of a referencing row, core queues the foreign-key check when the key
# changed, or when this transaction (or a subtransaction of it) inserted the OLD row
# (RI_FKey_fk_upd_check_required): the UPDATE makes the INSERT's own check skip the
# row. From 17 core asks the slot, slot_is_current_xact_tuple, and the columnar
# slot inherited the virtual slot's error, so every UPDATE of a columnar table with
# a foreign key failed with 0A000. 15 and 16 read xmin through getsysattr.
#
# Every arm runs against a heap child and a columnar child, each with a heap parent
# of its own, in one session, and the expected value names both: the heap half is
# the premise that the observable distinguishes something on this major. Whether
# the check was queued is read as the scans of the parent this transaction made
# during the UPDATE, from pg_stat_xact_user_tables: the check is a query against
# the parent and nothing else in these transactions reads it.

_RI_SCANS = ("SELECT seq_scan + coalesce(idx_scan, 0) FROM pg_stat_xact_user_tables "
             "WHERE relid = '@P@'::regclass")
_RI_ROW = "SELECT id || ':' || coalesce(pid::text, 'null')"
_RI_NOSEQ = ["SET LOCAL enable_seqscan = off", "SET LOCAL enable_bitmapscan = off"]


def _ri_named(am, sql):
    """sql with @P@ the parent, @C@ the child, @D@ the deferred, @K@ the cascading,
    @N@ the set-null and @T@ the partitioned child, and @G@ the deferred child whose
    AFTER INSERT trigger updates the new row, all named for am."""
    for k in "PCDKNTG":
        sql = sql.replace(f"@{k}@", f"ri_{k.lower()}_{am}")
    return sql


def _ri_script(conn, am, stmts):
    """Run stmts in order; -> the last result's first value as text, or the SQLSTATE
    of the first statement that fails. The marker "before" reads the parent's scans,
    and the marker "scans" yields ok:N, N the parent's scans since "before"."""
    before = None
    last = None
    try:
        with conn.cursor() as cur:
            for st in stmts:
                if st == "before":
                    cur.execute(_ri_named(am, _RI_SCANS))
                    before = cur.fetchone()[0]
                elif st == "scans":
                    cur.execute(_ri_named(am, _RI_SCANS))
                    last = f"ok:{cur.fetchone()[0] - before}"
                else:
                    cur.execute(_ri_named(am, st))
                    if cur.description:
                        last = str(cur.fetchone()[0])
        return last
    except psycopg.Error as exc:
        if conn.closed or conn.broken:
            return f"connection lost: {exc}"
        state = exc.sqlstate or f"no sqlstate ({exc})"
        with conn.cursor() as cur:
            cur.execute("ROLLBACK")
        return state


def _ri_both(conn, stmts):
    return f"heap={_ri_script(conn, 'heap', stmts)} columnar={_ri_script(conn, 'pgcolumnar', stmts)}"


def _ri_scans(conn, setup, update):
    """In one transaction setup, then update -> 'heap=ok:N columnar=ok:N', N the parent
    scans the update caused, or the SQLSTATE in place of ok:N."""
    return _ri_both(conn, ["BEGIN", *setup, "before", update, "scans", "COMMIT"])


def _ri_tables(conn):
    for am in ("heap", "pgcolumnar"):
        _run(conn,
             f"CREATE TABLE ri_p_{am} (pid int PRIMARY KEY)",
             f"INSERT INTO ri_p_{am} VALUES (1), (2), (5), (6), (7), (8)",
             f"CREATE TABLE ri_c_{am} (id int, pid int REFERENCES ri_p_{am}, v int) USING {am}",
             f"CREATE INDEX ON ri_c_{am} (id)",
             f"INSERT INTO ri_c_{am} VALUES (1, 1, 0), (2, 1, 0), (3, 1, 0)",
             f"CREATE TABLE ri_d_{am} (id int, pid int REFERENCES ri_p_{am} "
             f"DEFERRABLE INITIALLY DEFERRED, v int) USING {am}",
             f"CREATE TABLE ri_k_{am} (id int, pid int REFERENCES ri_p_{am} "
             f"ON UPDATE CASCADE ON DELETE CASCADE, v int) USING {am}",
             f"CREATE TABLE ri_n_{am} (id int, pid int REFERENCES ri_p_{am} "
             f"ON UPDATE SET NULL ON DELETE SET NULL, v int) USING {am}",
             f"INSERT INTO ri_k_{am} VALUES (1, 5, 0), (2, 6, 0)",
             f"INSERT INTO ri_n_{am} VALUES (1, 7, 0), (2, 8, 0)",
             f"CREATE TABLE ri_t_{am} (id int, pid int REFERENCES ri_p_{am}, v int) PARTITION BY RANGE (id)",
             f"CREATE TABLE ri_t_{am}_1 PARTITION OF ri_t_{am} FOR VALUES FROM (0) TO (100) USING {am}",
             f"INSERT INTO ri_t_{am} VALUES (1, 1, 0), (2, 1, 0)",
             f"CREATE TABLE ri_g_{am} (id int, pid int REFERENCES ri_p_{am} "
             f"DEFERRABLE INITIALLY DEFERRED, v int) USING {am}",
             f"CREATE INDEX ON ri_g_{am} (id)",
             f"CREATE FUNCTION ri_g_bump_{am}() RETURNS trigger LANGUAGE plpgsql "
             f"SET enable_seqscan = off SET enable_bitmapscan = off "
             f"AS $$ BEGIN UPDATE ri_g_{am} SET v = 1 WHERE id = NEW.id; RETURN NULL; END $$",
             f"CREATE TRIGGER ri_g_bump AFTER INSERT ON ri_g_{am} "
             f"FOR EACH ROW EXECUTE FUNCTION ri_g_bump_{am}()")


def test_an_update_of_a_committed_columnar_referencing_row(pgc_conn, expect):
    """A committed row: the check is queued only when the key changes (#2450)."""
    conn = pgc_conn
    _ri_tables(conn)
    expect.text(_ri_scans(conn, [], "UPDATE @C@ SET v = v + 1 WHERE id = 1"), "heap=ok:0 columnar=ok:0",
                "an UPDATE of a non-key column of a committed columnar row runs no foreign-key check, as heap")
    expect.text(_ri_scans(conn, [], "UPDATE @C@ SET pid = 2 WHERE id = 2"), "heap=ok:1 columnar=ok:1",
                "an UPDATE of the key column to a present parent runs the check and succeeds, as heap")
    expect.text(_ri_scans(conn, [], "UPDATE @C@ SET pid = 99 WHERE id = 3"), "heap=23503 columnar=23503",
                "an UPDATE of the key column to a missing parent fails with 23503, as heap")
    expect.text(_ri_scans(conn, _RI_NOSEQ, "UPDATE @C@ SET v = v + 1 WHERE id = 1"), "heap=ok:0 columnar=ok:0",
                "a committed row updated through an index scan with its key unchanged is not checked, as heap")


def test_an_update_of_a_columnar_row_this_transaction_inserted(pgc_conn, expect):
    """The arms the answer decides: the key is unchanged in each, so only "did this
    transaction, or a subtransaction of it, insert the old row" queues the check."""
    conn = pgc_conn
    _ri_tables(conn)
    expect.text(_ri_scans(conn, ["INSERT INTO @C@ VALUES (10, 1, 0)"], "UPDATE @C@ SET v = v + 1 WHERE id = 10"),
                "heap=ok:1 columnar=ok:1",
                "a row this transaction inserted is checked again when updated with its key unchanged, as heap")
    expect.text(_ri_scans(conn, ["SAVEPOINT s", "INSERT INTO @C@ VALUES (11, 1, 0)"],
                          "UPDATE @C@ SET v = v + 1 WHERE id = 11"),
                "heap=ok:1 columnar=ok:1",
                "a row an open subtransaction inserted is checked again when updated with its key unchanged, "
                "as heap")
    expect.text(_ri_scans(conn, ["SAVEPOINT s", "INSERT INTO @C@ VALUES (12, 1, 0)", "RELEASE s", "SAVEPOINT t"],
                          "UPDATE @C@ SET v = v + 1 WHERE id = 12"),
                "heap=ok:1 columnar=ok:1",
                "a row a released subtransaction inserted is checked again when updated in a later one, as heap")
    # Through an index scan the UPDATE finds the old row by a fetch by row number,
    # which can read it from this transaction's write buffer: the scan does not flush
    # the buffer before it reads.
    expect.text(_ri_scans(conn, [*_RI_NOSEQ, "INSERT INTO @C@ VALUES (13, 1, 0)"],
                          "UPDATE @C@ SET v = v + 1 WHERE id = 13"),
                "heap=ok:1 columnar=ok:1",
                "a row this transaction inserted, updated through an index scan, is checked again, as heap")


def test_a_deferred_key_rejects_an_updated_orphan(pgc_conn, expect):
    """What a wrong "no" costs, without a counter: a deferred key's INSERT check skips a
    row the transaction has since updated, so without the UPDATE's check the orphan
    commits (#2450)."""
    conn = pgc_conn
    _ri_tables(conn)

    def orphans(stmts):
        return (f"{_ri_both(conn, stmts)}|{_one(conn, 'SELECT count(*) FROM ri_d_heap')}"
                f"|{_one(conn, 'SELECT count(*) FROM ri_d_pgcolumnar')}")
    expect.text(orphans(["BEGIN", "INSERT INTO @D@ VALUES (1, 99, 0)", "UPDATE @D@ SET v = 1", "COMMIT"]),
                "heap=23503 columnar=23503|0|0",
                "a deferred key rejects at commit an orphan this transaction inserted then updated, as heap")
    expect.text(orphans(["BEGIN", "SAVEPOINT s", "INSERT INTO @D@ VALUES (2, 99, 0)", "UPDATE @D@ SET v = 1",
                         "RELEASE s", "COMMIT"]),
                "heap=23503 columnar=23503|0|0",
                "a deferred key rejects at commit an orphan a subtransaction inserted then updated, as heap")


def test_a_deferred_key_rejects_an_orphan_its_own_trigger_updated(pgc_conn, expect):
    """The row an AFTER INSERT trigger updates is still in its statement's write buffer
    when the trigger's index scan fetches it (#2451 review): the statement flushes at
    its end, after its row triggers. The UPDATE flushes it before core fetches the old
    row for the foreign-key question, so the answer comes from the row's group."""
    conn = pgc_conn
    _ri_tables(conn)
    expect.text(f"{_ri_both(conn, ['BEGIN', 'INSERT INTO @G@ VALUES (1, 99, 0)', 'COMMIT'])}"
                f"|{_one(conn, 'SELECT count(*) FROM ri_g_heap')}"
                f"|{_one(conn, 'SELECT count(*) FROM ri_g_pgcolumnar')}",
                "heap=23503 columnar=23503|0|0",
                "a deferred key rejects at commit an orphan its own AFTER INSERT trigger updated through an "
                "index scan, as heap")


def test_referential_actions_from_a_heap_parent_into_a_columnar_child(pgc_conn, expect):
    """A cascaded UPDATE is an UPDATE of the child and asks the same question; SET NULL
    and DELETE do not reach it (a null key needs no check), so they are the controls.
    Each reads only the row its own action touched (#2450)."""
    conn = pgc_conn
    _ri_tables(conn)
    expect.text(_ri_both(conn, ["UPDATE @P@ SET pid = 50 WHERE pid = 5", f"{_RI_ROW} FROM @K@ WHERE id = 1"]),
                "heap=1:50 columnar=1:50",
                "ON UPDATE CASCADE from a heap parent rewrites the columnar child's key, as heap")
    expect.text(_ri_both(conn, ["DELETE FROM @P@ WHERE pid = 6", "SELECT count(*) FROM @K@ WHERE id = 2"]),
                "heap=0 columnar=0",
                "ON DELETE CASCADE from a heap parent deletes the columnar child's row, as heap")
    expect.text(_ri_both(conn, ["UPDATE @P@ SET pid = 70 WHERE pid = 7", f"{_RI_ROW} FROM @N@ WHERE id = 1"]),
                "heap=1:null columnar=1:null",
                "ON UPDATE SET NULL from a heap parent nulls the columnar child's key, as heap")
    expect.text(_ri_both(conn, ["DELETE FROM @P@ WHERE pid = 8", f"{_RI_ROW} FROM @N@ WHERE id = 2"]),
                "heap=2:null columnar=2:null",
                "ON DELETE SET NULL from a heap parent nulls the columnar child's key, as heap")
    # NO ACTION: the parent's check locks the child's rows FOR KEY SHARE (ri_restrict)
    expect.text(_ri_both(conn, ["DELETE FROM @P@ WHERE pid = 1"]), "heap=23503 columnar=23503",
                "a DELETE of a heap parent row a columnar child references fails with 23503 (NO ACTION), as heap")
    expect.text(_ri_both(conn, ["UPDATE @P@ SET pid = 10 WHERE pid = 1"]), "heap=23503 columnar=23503",
                "an UPDATE of the key of a heap parent row a columnar child references fails with 23503 (NO ACTION), as heap")
    expect.text(_ri_both(conn, ["INSERT INTO @P@ VALUES (30)", "DELETE FROM @P@ WHERE pid = 30",
                                "SELECT count(*) FROM @P@ WHERE pid = 30"]), "heap=0 columnar=0",
                "a DELETE of a heap parent row no columnar child references succeeds, as heap")


def test_a_columnar_partition_of_a_partitioned_referencing_table(pgc_conn, expect):
    """The check is the partition's, and the partition is columnar (#2450)."""
    conn = pgc_conn
    _ri_tables(conn)
    expect.text(_ri_scans(conn, [], "UPDATE @T@ SET v = v + 1 WHERE id = 1"), "heap=ok:0 columnar=ok:0",
                "a non-key UPDATE of a committed row in a columnar partition runs no check, as heap")
    expect.text(_ri_scans(conn, ["INSERT INTO @T@ VALUES (10, 1, 0)"], "UPDATE @T@ SET v = v + 1 WHERE id = 10"),
                "heap=ok:1 columnar=ok:1",
                "a row this transaction inserted into a columnar partition is checked again, as heap")
    expect.text(_ri_scans(conn, [], "UPDATE @T@ SET pid = 99 WHERE id = 2"), "heap=23503 columnar=23503",
                "an UPDATE of a columnar partition's key to a missing parent fails with 23503, as heap")
