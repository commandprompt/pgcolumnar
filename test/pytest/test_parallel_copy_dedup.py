"""pgcolumnar.parallel_copy can refuse a load it has already done (#403 item 7). The
pytest twin of `test/parallel_copy_dedup.sh`, every check by the shell's name (#1341).

Asserted: without dedup a repeated load doubles the table; with dedup the second load
of the same file stores nothing, returns 0 and says so in a NOTICE; a file changed at
the same path loads; the record is per table; dedup off loads again; the table's
records are exactly the SHA-256 digests of the two files it loaded; and no prepared
transaction is left behind.

THREE FIXES THE SHELL SHARES. The changed file now differs from the first ONLY in its
last row, and that row lies past the coordinator's first 256 KiB read, so a fingerprint
of the first read alone refuses it; the records are compared with the server's own
sha256() of each file. The skip's NOTICE is read, not only the 0. And the two control
checks lose their "premise:" prefix under #1339: dedup is pgcolumnar's own default, and
forcing it on reddens them.

ON A PRIVATE DATABASE, built in the shell's order by a module fixture. The files live
in `server_dir`, because the backend writes and reads them.
"""
import shutil

import psycopg
import pytest

from pgc_vacuity import QUERY_ERROR, query_error

DB = "pgc_parallel_copy_dedup"
ROWS = 25000
FIRST_READ = 262144  # PCOPY_FINGERPRINT_BUFSZ, the coordinator's read size
SKIP_NOTICE = 'pgcolumnar.parallel_copy skipped a load already applied to "pcd"'


def _failed(v):
    return str(v).startswith(QUERY_ERROR)


def _err(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _int(v):
    return int(v) if isinstance(v, str) and v.lstrip("-").isdigit() else v


class _Db:
    def __init__(self, dsn):
        self.dsn = dsn

    def run(self, sql):
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.execute(sql)
        except psycopg.Error as exc:
            print(f"-- step failed: {str(exc).splitlines()[0]}")

    def q(self, sql):
        """-> the first column as text, "" for NULL, or a query_error()."""
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                row = conn.execute(sql).fetchone()
        except psycopg.Error as exc:
            return _err(exc)
        return "" if row is None or row[0] is None else str(row[0])

    def copy_noticed(self, sql):
        """-> (the first column as text, the number of skip NOTICEs), or two query_error()s."""
        notes = []
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                conn.add_notice_handler(lambda d: notes.append((d.severity_nonlocalized or d.severity,
                                                                d.message_primary or "")))
                row = conn.execute(sql).fetchone()
        except psycopg.Error as exc:
            return _err(exc), _err(exc)
        got = "" if row is None or row[0] is None else str(row[0])
        return got, str(sum(1 for sev, msg in notes if sev == "NOTICE" and msg == SKIP_NOTICE))

    def mk(self, table):
        self.run(f"DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id int, txt text) USING pgcolumnar")


@pytest.fixture(scope="module")
def pcd(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        d = _Db(pgc_cluster.dsn(dbname=DB))
        d.run("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        f = server_dir / "pcd_load.txt"
        g = server_dir / "pcd_other.txt"
        d.run(f"COPY (SELECT g AS id, 'v'||g AS txt FROM generate_series(1,{ROWS}) g) "
              f"TO '{f}' WITH (FORMAT text)")
        # differs from f ONLY in its last row, past the first read
        d.run(f"COPY (SELECT g AS id, CASE WHEN g = {ROWS} THEN 'changed' ELSE 'v'||g END AS txt "
              f"FROM generate_series(1,{ROWS}) g) TO '{g}' WITH (FORMAT text)")
        sha = "SELECT encode(sha256(pg_read_binary_file('{p}')), 'hex')"
        r = {"sha f": d.q(sha.format(p=f)), "sha g": d.q(sha.format(p=g))}
        r["past first read"] = d.q(f"SELECT ((SELECT size FROM pg_stat_file('{g}')) "
                                   f"- octet_length('{ROWS}'||E'\\tchanged\\n') >= {FIRST_READ})::int")

        load = "SELECT pgcolumnar.parallel_copy('{t}', '{p}', 4{dd})"
        d.mk("pcd_plain")
        r["r1"] = d.q(load.format(t="pcd_plain", p=f, dd=""))
        r["r2"] = d.q(load.format(t="pcd_plain", p=f, dd=""))
        r["plain count"] = d.q("SELECT count(*) FROM pcd_plain")

        d.mk("pcd")
        r["d1"] = d.q(load.format(t="pcd", p=f, dd=", true"))
        r["c1"] = d.q("SELECT count(*) FROM pcd")
        r["d2"], r["skip notices"] = d.copy_noticed(load.format(t="pcd", p=f, dd=", true"))
        r["c2"] = d.q("SELECT count(*) FROM pcd")

        shutil.copyfile(g, f)
        r["d3"] = d.q(load.format(t="pcd", p=f, dd=", true"))
        r["c3"] = d.q("SELECT count(*) FROM pcd")

        d.mk("pcd_other")
        r["d4"] = d.q(load.format(t="pcd_other", p=f, dd=", true"))
        r["other count 1"] = d.q("SELECT count(*) FROM pcd_other")
        r["d5"] = d.q(load.format(t="pcd_other", p=f, dd=", false"))
        r["other count 2"] = d.q("SELECT count(*) FROM pcd_other")

        r["records"] = d.q("SELECT count(*) FROM pgcolumnar.load_fingerprint "
                           "WHERE relation_oid = 'pcd'::regclass")
        r["digests"] = d.q("SELECT string_agg(encode(fingerprint, 'hex'), ',' ORDER BY loaded_at) "
                           "FROM pgcolumnar.load_fingerprint WHERE relation_oid = 'pcd'::regclass")
        # this database's own: other suites in the session prepare transactions too
        r["prepared"] = d.q("SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()")
        print(f"-- dedup on: load 1 returned {r['d1']} (table {r['c1']}), "
              f"load 2 returned {r['d2']} (table {r['c2']}); changed file: {r['d3']} (table {r['c3']})")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def test_pcdedup_the_changed_row_lies_past_the_first_read(pcd, expect):
    expect.num(_int(pcd["past first read"]), 1, "premise: the changed row lies past the first 256 KiB of the file")


# Not premises (#1339): dedup is pgcolumnar's own default, and forcing it on reddens both.
def test_pcdedup_without_dedup_a_repeated_load_doubles_the_table(pcd, expect):
    expect.num(_int(pcd["plain count"]), ROWS * 2,
               "without dedup a repeated load doubles the table, which is the defect")


def test_pcdedup_each_plain_load_reported_its_rows(pcd, expect):
    r1, r2 = pcd["r1"], pcd["r2"]
    got = r1 if _failed(r1) else r2 if _failed(r2) else f"{r1}/{r2}"
    expect.text(got, f"{ROWS}/{ROWS}", "and each of those loads reported its rows")


def test_pcdedup_the_first_load_stores_its_rows(pcd, expect):
    expect.num(_int(pcd["c1"]), ROWS, "the first load stores its rows normally (#403 item 7)")


def test_pcdedup_the_first_load_reports_them(pcd, expect):
    expect.num(_int(pcd["d1"]), ROWS, "and reports them")


def test_pcdedup_the_second_load_of_the_same_file_stores_nothing(pcd, expect):
    expect.num(_int(pcd["c2"]), ROWS, "the second load of the same file stores nothing (#403 item 7)")


def test_pcdedup_the_second_load_reports_0(pcd, expect):
    expect.num(_int(pcd["d2"]), 0, "and reports 0 rather than claiming it loaded them")


def test_pcdedup_the_skip_says_so_in_a_notice(pcd, expect):
    expect.num(_int(pcd["skip notices"]), 1,
               "and says in a NOTICE that it skipped the load, rather than returning a silent 0")


def test_pcdedup_a_changed_file_at_the_same_path_is_loaded(pcd, expect):
    expect.num(_int(pcd["c3"]), ROWS * 2, "a changed file at the same path is loaded, not skipped (#403 item 7)")


def test_pcdedup_the_changed_file_reports_its_rows(pcd, expect):
    expect.num(_int(pcd["d3"]), ROWS, "and reports the rows it loaded")


def test_pcdedup_the_same_file_loads_into_a_different_table(pcd, expect):
    expect.num(_int(pcd["other count 1"]), ROWS,
               "the same file loads into a DIFFERENT table (the record is per table)")


def test_pcdedup_the_other_table_load_reports_its_rows(pcd, expect):
    expect.num(_int(pcd["d4"]), ROWS, "and reports its rows")


def test_pcdedup_dedup_off_loads_again(pcd, expect):
    expect.num(_int(pcd["other count 2"]), ROWS * 2,
               "asking for no dedup loads again even though the file is on record")


def test_pcdedup_dedup_off_reports_those_rows(pcd, expect):
    expect.num(_int(pcd["d5"]), ROWS, "and reports those rows too")


def test_pcdedup_the_skipped_load_left_no_record(pcd, expect):
    expect.num(_int(pcd["records"]), 2, "the skipped load left exactly one record for that table and file")


def test_pcdedup_the_records_hold_each_files_sha256(pcd, expect):
    sf, sg = pcd["sha f"], pcd["sha g"]
    want = sf if _failed(sf) else sg if _failed(sg) else f"{sf},{sg}"
    expect.text(pcd["digests"], want, "the records hold the SHA-256 of each loaded file's bytes")


def test_pcdedup_no_prepared_transaction_leaked(pcd, expect):
    expect.num(_int(pcd["prepared"]), 0, "no prepared transaction leaked through any of it")


# ---- the fingerprints follow the rows (#2318) ------------------------------
#
# A fingerprint says "this file's rows are in this table". Before #2318 nothing
# deleted it: after TRUNCATE a dedup load of the same file loaded 0 rows into an
# empty table, and after DROP the dead oid's rows stayed. TRUNCATE and DROP now
# delete them as catalog deletes, so a rolled-back TRUNCATE or DROP keeps them;
# rewrites that keep the rows keep them; a partition's TRUNCATE also deletes its
# ancestors' and not its siblings'. Its own database, so the arms above keep theirs.

DB2 = "pgc_parallel_copy_dedup_2318"
HALF = ROWS // 2


@pytest.fixture(scope="module")
def fp(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB2} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB2}")
    try:
        d = _Db(pgc_cluster.dsn(dbname=DB2))
        d.run("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        f = server_dir / "fp2318.txt"
        lo = server_dir / "fp2318_lo.txt"
        hi = server_dir / "fp2318_hi.txt"
        for path, a, b in ((f, "1", str(ROWS)), (lo, "1", str(HALF)), (hi, f"{HALF} + 1", str(ROWS))):
            d.run(f"COPY (SELECT g AS id, 'v'||g AS txt FROM generate_series({a},{b}) g) "
                  f"TO '{path}' WITH (FORMAT text)")

        def ld(t, p):
            return d.q(f"SELECT pgcolumnar.parallel_copy('{t}', '{p}', 2, true)")

        def fpn(oid_sql):
            return d.q(f"SELECT count(*) FROM pgcolumnar.load_fingerprint WHERE relation_oid = {oid_sql}")

        def reg(t):
            return f"'{t}'::regclass"

        def cnt(t):
            return d.q(f"SELECT count(*) FROM {t}")

        def moved(t, before):
            return d.q(f"SELECT (pg_relation_filenode('{t}') <> {before})::int")

        def mkpart(t):
            d.run(f"DROP TABLE IF EXISTS {t}; "
                  f"CREATE TABLE {t} (id int, txt text) PARTITION BY RANGE (id); "
                  f"CREATE TABLE {t}_1 PARTITION OF {t} FOR VALUES FROM (1) TO ({HALF} + 1) USING pgcolumnar; "
                  f"CREATE TABLE {t}_2 PARTITION OF {t} FOR VALUES FROM ({HALF} + 1) TO (MAXVALUE) USING pgcolumnar")

        r = {}
        d.mk("fp_tr")
        r["tr load"] = ld("fp_tr", f)
        r["tr count"], r["tr fp"] = cnt("fp_tr"), fpn("'fp_tr'::regclass")
        d.run("TRUNCATE fp_tr")
        r["tr fp after"] = fpn("'fp_tr'::regclass")
        r["tr reload"] = ld("fp_tr", f)
        r["tr count after"] = cnt("fp_tr")

        d.mk("fp_rb")
        r["rb load"] = ld("fp_rb", f)
        d.run("BEGIN; TRUNCATE fp_rb; ROLLBACK")
        r["rb fp"] = fpn("'fp_rb'::regclass")
        r["rb reload"] = ld("fp_rb", f)
        r["rb count"] = cnt("fp_rb")

        d.mk("fp_nt")
        d.run("BEGIN; TRUNCATE fp_nt; "
              "INSERT INTO pgcolumnar.load_fingerprint (relation_oid, fingerprint, rows) "
              "VALUES ('fp_nt'::regclass, sha256('x'), 1); TRUNCATE fp_nt; COMMIT")
        r["nt fp"] = fpn("'fp_nt'::regclass")

        d.mk("fp_dr")
        ld("fp_dr", f)
        dr_oid = d.q("SELECT 'fp_dr'::regclass::oid")
        r["dr fp"] = fpn(dr_oid)
        d.run("BEGIN; DROP TABLE fp_dr; ROLLBACK")
        r["dr fp rolled back"] = fpn(dr_oid)
        d.run("DROP TABLE fp_dr")
        r["dr fp after"] = fpn(dr_oid)

        for t, verb in (("fp_vac", "SELECT pgcolumnar.vacuum('fp_vac')"),
                        ("fp_cl", "SELECT pgcolumnar.cluster('fp_cl', 'id')"),
                        ("fp_at", "ALTER TABLE fp_at ALTER COLUMN id TYPE bigint")):
            d.mk(t)
            ld(t, f)
            before = d.q(f"SELECT pg_relation_filenode('{t}')")
            d.run(verb)
            r[f"{t} moved"] = moved(t, before)
            reload = ld(t, f)
            r[f"{t} after"] = f"{fpn(reg(t))}/{cnt(t)}/{reload}"

        d.mk("fp_cr")
        ld("fp_cr", f)
        d.run("DELETE FROM fp_cr WHERE id % 3 = 0")
        live = cnt("fp_cr")
        r["cr live"] = live
        r["fp_cr rewrote"] = d.q("SELECT (pgcolumnar.compact_rewrite('fp_cr', 0.2) > 0)::int")
        reload = ld("fp_cr", f)
        r["fp_cr after"] = f"{fpn(reg('fp_cr'))}/{cnt('fp_cr')}/{reload}"

        mkpart("fp_pt")
        ld("fp_pt_1", lo)
        ld("fp_pt_2", hi)
        r["pt before"] = f"{fpn(reg('fp_pt_1'))}/" \
                         f"{fpn(reg('fp_pt_2'))}/{cnt('fp_pt')}"
        d.run("TRUNCATE fp_pt_1")
        r["pt1 fp"] = fpn("'fp_pt_1'::regclass")
        r["pt2 fp"] = fpn("'fp_pt_2'::regclass")
        r1, r2 = ld("fp_pt_1", lo), ld("fp_pt_2", hi)
        r["pt1 reload"] = f"{r1}/{cnt('fp_pt_1')}"
        r["pt2 reload"] = f"{r2}/{cnt('fp_pt_2')}"

        mkpart("fp_pp")
        ld("fp_pp", f)
        r["pp before"] = f"{fpn(reg('fp_pp'))}/{cnt('fp_pp')}"
        d.run("TRUNCATE fp_pp")
        r["pp fp"] = fpn("'fp_pp'::regclass")
        rl = ld("fp_pp", f)
        r["pp reload"] = f"{rl}/{cnt('fp_pp')}"
        d.run("TRUNCATE fp_pp_1")
        r["pp fp after partition"] = fpn("'fp_pp'::regclass")
        ld("fp_pp", f)
        pp_oid = d.q("SELECT 'fp_pp'::regclass::oid")
        r["pp fp before drop"] = fpn(pp_oid)
        d.run("DROP TABLE fp_pp")
        r["pp fp after drop"] = fpn(pp_oid)

        # a parent with no partitions left reaches its own DROP
        mkpart("fp_pd")
        ld("fp_pd", f)
        d.run("ALTER TABLE fp_pd DETACH PARTITION fp_pd_1; ALTER TABLE fp_pd DETACH PARTITION fp_pd_2")
        pd_oid = d.q("SELECT 'fp_pd'::regclass::oid")
        r["pd before drop"] = f"{fpn(pd_oid)}/{d.q(f'SELECT count(*) FROM pg_inherits WHERE inhparent = {pd_oid}')}"
        d.run("DROP TABLE fp_pd")
        r["pd after drop"] = fpn(pd_oid)

        r["prepared"] = d.q("SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()")
        print(f"-- after TRUNCATE: dedup reload returned {r['tr reload']}, table {r['tr count after']}")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB2} WITH (FORCE)")


def test_fp2318_premise_first_load(fp, expect):
    expect.text(f"{fp['tr load']}/{fp['tr count']}/{fp['tr fp']}", f"{ROWS}/{ROWS}/1",
                "premise: the first dedup load stored its rows and one fingerprint")


def test_fp2318_truncate_deletes_fingerprints(fp, expect):
    expect.num(_int(fp["tr fp after"]), 0, "TRUNCATE deletes the table's load fingerprints (#2318)")


def test_fp2318_reload_after_truncate_loads(fp, expect):
    expect.num(_int(fp["tr count after"]), ROWS, "a dedup load after TRUNCATE loads the file again (#2318)")


def test_fp2318_reload_after_truncate_reports_rows(fp, expect):
    expect.num(_int(fp["tr reload"]), ROWS, "and reports its rows, not 0")


def test_fp2318_rolled_back_truncate_keeps(fp, expect):
    expect.num(_int(fp["rb fp"]), 1, "a TRUNCATE that rolls back keeps the fingerprint (#2318)")


def test_fp2318_rolled_back_truncate_reload_stores_nothing(fp, expect):
    expect.text(f"{fp['rb load']}/{fp['rb count']}", f"{ROWS}/{ROWS}",
                "so a dedup reload after it stores nothing, since the rows are still there")


def test_fp2318_rolled_back_truncate_reload_reports_0(fp, expect):
    expect.num(_int(fp["rb reload"]), 0, "and that reload reports 0")


def test_fp2318_nontransactional_truncate(fp, expect):
    expect.num(_int(fp["nt fp"]), 0,
               "a second TRUNCATE in one transaction deletes a fingerprint recorded after the first (#2318)")


def test_fp2318_premise_drop(fp, expect):
    expect.num(_int(fp["dr fp"]), 1, "premise: the table to drop has a fingerprint")


def test_fp2318_rolled_back_drop_keeps(fp, expect):
    expect.num(_int(fp["dr fp rolled back"]), 1, "a DROP that rolls back keeps it (#2318)")


def test_fp2318_drop_deletes(fp, expect):
    expect.num(_int(fp["dr fp after"]), 0, "DROP TABLE deletes the dropped table's load fingerprints (#2318)")


def test_fp2318_premise_vacuum_moved(fp, expect):
    expect.num(_int(fp["fp_vac moved"]), 1, "premise: pgcolumnar.vacuum gave the table new storage")


def test_fp2318_vacuum_keeps(fp, expect):
    expect.text(fp["fp_vac after"], f"1/{ROWS}/0",
                "after pgcolumnar.vacuum the fingerprint stays and a dedup reload stores nothing (#2318)")


def test_fp2318_premise_cluster_moved(fp, expect):
    expect.num(_int(fp["fp_cl moved"]), 1, "premise: pgcolumnar.cluster gave the table new storage")


def test_fp2318_cluster_keeps(fp, expect):
    expect.text(fp["fp_cl after"], f"1/{ROWS}/0",
                "after pgcolumnar.cluster the fingerprint stays and a dedup reload stores nothing (#2318)")


def test_fp2318_premise_compact_rewrite(fp, expect):
    expect.num(_int(fp["fp_cr rewrote"]), 1, "premise: compact_rewrite rewrote at least one row group")


def test_fp2318_compact_rewrite_keeps(fp, expect):
    expect.text(fp["fp_cr after"], f"1/{fp['cr live']}/0",
                "after compact_rewrite the fingerprint stays and a dedup reload stores nothing (#2318)")


def test_fp2318_premise_alter_type_moved(fp, expect):
    expect.num(_int(fp["fp_at moved"]), 1, "premise: ALTER COLUMN TYPE rewrote the table into new storage")


def test_fp2318_alter_type_keeps(fp, expect):
    expect.text(fp["fp_at after"], f"1/{ROWS}/0",
                "after an ALTER COLUMN TYPE rewrite the fingerprint stays and a dedup reload stores nothing (#2318)")


def test_fp2318_premise_partitions(fp, expect):
    expect.text(fp["pt before"], f"1/1/{ROWS}", "premise: each partition has a fingerprint and its half of the rows")


def test_fp2318_partition_truncate_deletes_its_own(fp, expect):
    expect.num(_int(fp["pt1 fp"]), 0, "TRUNCATE of one partition deletes that partition's fingerprints (#2318)")


def test_fp2318_partition_truncate_keeps_sibling(fp, expect):
    expect.num(_int(fp["pt2 fp"]), 1, "and keeps its sibling's")


def test_fp2318_partition_reload_loads(fp, expect):
    expect.text(fp["pt1 reload"], f"{HALF}/{HALF}", "a dedup reload into the truncated partition loads its rows again")


def test_fp2318_sibling_reload_stores_nothing(fp, expect):
    expect.text(fp["pt2 reload"], f"0/{ROWS - HALF}", "and one into its sibling still stores nothing")


def test_fp2318_premise_parent_load(fp, expect):
    expect.text(fp["pp before"], f"1/{ROWS}", "premise: a load into the partitioned table recorded a fingerprint on it")


def test_fp2318_parent_truncate_deletes(fp, expect):
    expect.num(_int(fp["pp fp"]), 0,
               "TRUNCATE of a partitioned table deletes the fingerprints of loads into it (#2318)")


def test_fp2318_parent_reload_loads(fp, expect):
    expect.text(fp["pp reload"], f"{ROWS}/{ROWS}", "and a dedup reload into it loads every row again")


def test_fp2318_partition_truncate_deletes_parents(fp, expect):
    expect.num(_int(fp["pp fp after partition"]), 0,
               "TRUNCATE of one partition also deletes its parent's fingerprints, whose rows it removed")


def test_fp2318_premise_parent_drop(fp, expect):
    expect.num(_int(fp["pp fp before drop"]), 1, "premise: the partitioned table to drop has a fingerprint")


def test_fp2318_parent_drop_deletes(fp, expect):
    expect.num(_int(fp["pp fp after drop"]), 0, "DROP of a partitioned table deletes its load fingerprints (#2318)")


def test_fp2318_premise_detached_parent(fp, expect):
    expect.text(fp["pd before drop"], "1/0",
                "premise: a partitioned table with every partition detached keeps the fingerprint of a load into it")


def test_fp2318_detached_parent_drop_deletes(fp, expect):
    expect.num(_int(fp["pd after drop"]), 0,
               "DROP of a partitioned table with no partitions deletes its load fingerprints (#2318)")


def test_fp2318_no_prepared_transaction_leaked(fp, expect):
    expect.num(_int(fp["prepared"]), 0, "no prepared transaction leaked through the #2318 arms")
