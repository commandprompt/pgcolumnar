"""A publication that names a pgcolumnar table is refused, and one that covers a pgcolumnar
table by schema or as FOR ALL TABLES warns (#2106). The pytest twin of
`test/publication_guard.sh`, every check by the shell's name.

Logical decoding emits no change for a pgcolumnar table (#754). Before #2106 PostgreSQL let
one into a publication with no word from pgcolumnar: the subscription's initial COPY looked
right, and every later INSERT, UPDATE and DELETE was missing on the subscriber, silently.

A table NAMED in FOR TABLE, ADD TABLE or SET TABLE (directly, as a partition of a named
partitioned table, or as an inheritance child of a parent named without ONLY) is refused
with 0A000. A table COVERED by FOR ALL TABLES or TABLES IN SCHEMA gets a WARNING, so FOR ALL
TABLES stays usable in a database holding a pgcolumnar table; FOR ALL TABLES also warns that
it covers the pgcolumnar catalog tables.

The premise is the gap itself, measured with test_decoding and a heap control through the
same slot. Two known gaps are pinned as assertions: a pgcolumnar table created after FOR ALL
TABLES, and a published heap table converted with SET ACCESS METHOD, both join the
publication with no notice.

Every message is read from the server's own diagnostics (severity, SQLSTATE, primary,
DETAIL, HINT) and laid out as psql prints it at VERBOSITY verbose, so the expected strings
are the shell's. A PRIVATE CLUSTER at wal_level=logical: the level needs a restart, and the
shared cluster runs at the default.
"""
import pathlib
import shutil
import tempfile

import psycopg
import pytest

from pgc_vacuity import query_error

HINT = ("HINT:  Use physical replication for pgcolumnar tables, or capture their changes into a "
        "heap table with a row trigger and publish that table.")
ERR_DETAIL_TAIL = ("is a pgcolumnar table. Logical decoding emits no change for a pgcolumnar table, "
                   "so a subscriber would receive its initial copy and no later change.")


def refusal(named, columnar):
    return (f'ERROR:  0A000: cannot add relation "{named}" to publication|'
            f'DETAIL:  Relation "{columnar}" {ERR_DETAIL_TAIL}|{HINT}')


def covers(pub, names):
    return (f'WARNING:  01000: publication "{pub}" covers pgcolumnar tables, whose changes logical '
            f'decoding does not emit|DETAIL:  Covered: {names}. A subscriber receives their initial '
            f'copy and no later change.|{HINT}')


def _q(dsn, sql):
    """-> the first column of the first row as text, or query_error() carrying the failure."""
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            row = c.execute(sql).fetchone()
            return "" if row is None or row[0] is None else str(row[0])
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _run(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute(sql)
        return None
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _lines(diag):
    out = [f"{diag.severity_nonlocalized or diag.severity}:  {diag.sqlstate}: {diag.message_primary}"]
    if diag.message_detail:
        out.append(f"DETAIL:  {diag.message_detail}")
    if diag.message_hint:
        out.append(f"HINT:  {diag.message_hint}")
    return "|".join(out)


def _notices(dsn, sql):
    """-> (rc, [message, ...]): rc 0 or 1 as psql's, each message its lines joined by "|"."""
    msgs = []
    try:
        with psycopg.connect(dsn, autocommit=True) as c:
            c.add_notice_handler(lambda d: msgs.append(_lines(d)))
            try:
                c.execute(sql)
                rc = 0
            except psycopg.Error as exc:
                rc = 1
                msgs.append(_lines(exc.diag))
    except psycopg.OperationalError as exc:
        return query_error(f"connect: {exc}"), []
    return rc, msgs


def shape(r):
    return f"rc={r[0]} {len(r[1])}"


def msg(r, n):
    return r[1][n - 1] if len(r[1]) >= n else ""


def members(dsn, pub):
    return _q(dsn, f"SELECT coalesce(string_agg(schemaname || '.' || tablename, ',' ORDER BY schemaname, tablename), '') "
                   f"FROM pg_publication_tables WHERE pubname = '{pub}' AND schemaname <> 'pgcolumnar'")


@pytest.fixture(scope="module")
def pg(pgc_cluster):
    from pgc_cluster import Cluster, pick_port

    if not (pathlib.Path(pgc_cluster.libdir) / "test_decoding.so").is_file():
        yield {"missing": f"test_decoding.so is not in {pgc_cluster.libdir}"}
        return
    work = pathlib.Path(tempfile.mkdtemp(prefix="pgc-pubg-"))
    work.chmod(0o777)
    datadir = work / "data"
    datadir.mkdir()
    cluster = Cluster(pgc_cluster.pg_config, "pubg", datadir, pick_port(43))
    try:
        cluster.initdb()
        with open(datadir / "postgresql.conf", "a") as fh:
            fh.write("\nwal_level=logical\nmax_replication_slots=8\nmax_wal_senders=8\n")
        cluster.start()
        dsn = cluster.dsn()
        r = {}
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        # the fixture
        _run(dsn, "CREATE TABLE heap_t (id int PRIMARY KEY, v text) USING heap")
        _run(dsn, "CREATE TABLE col_t (id int PRIMARY KEY, v text) USING pgcolumnar")
        _run(dsn, "CREATE SCHEMA s_mix; "
                  "CREATE TABLE s_mix.col_s (id int PRIMARY KEY, v text) USING pgcolumnar; "
                  "CREATE TABLE s_mix.heap_s (id int PRIMARY KEY, v text) USING heap")
        _run(dsn, "CREATE SCHEMA s_heap; CREATE TABLE s_heap.h1 (id int PRIMARY KEY, v text) USING heap")
        _run(dsn, "CREATE TABLE pp (id int, v text) PARTITION BY RANGE (id); "
                  "CREATE TABLE pp_heap PARTITION OF pp FOR VALUES FROM (0) TO (100) USING heap; "
                  "CREATE TABLE pp_col PARTITION OF pp FOR VALUES FROM (100) TO (200) USING pgcolumnar")
        _run(dsn, "CREATE TABLE ih (id int, v text) USING heap; "
                  "CREATE TABLE ih_col () INHERITS (ih) USING pgcolumnar")
        _run(dsn, "INSERT INTO heap_t VALUES (1, 'h1'); INSERT INTO col_t VALUES (1, 'c1'), (2, 'c2')")
        r["wal_level"] = _q(dsn, "SHOW wal_level")
        r["ams"] = _q(dsn, "SELECT string_agg(c.oid::regclass::text || '=' || a.amname, ',' ORDER BY c.oid::regclass::text) "
                           "FROM pg_class c JOIN pg_am a ON a.oid = c.relam "
                           "WHERE c.oid IN ('col_t'::regclass, 's_mix.col_s'::regclass, 'pp_col'::regclass, "
                           "'ih_col'::regclass, 'heap_t'::regclass, 'pp_heap'::regclass)")
        # the premise: the slot exists before the writes, so it can only miss them by not decoding them
        _run(dsn, "SELECT pg_create_logical_replication_slot('pgc_2106', 'test_decoding')")
        _run(dsn, "INSERT INTO heap_t VALUES (2, 'h2'); INSERT INTO col_t VALUES (3, 'c3'); "
                  "UPDATE col_t SET v = 'cu' WHERE id = 1; DELETE FROM col_t WHERE id = 2")
        _run(dsn, "CREATE TABLE decoded AS SELECT data FROM pg_logical_slot_get_changes('pgc_2106', NULL, NULL)")
        _run(dsn, "SELECT pg_drop_replication_slot('pgc_2106')")
        r["heap decoded"] = _q(dsn, "SELECT count(*) FROM decoded WHERE data LIKE 'table public.heap_t: INSERT:%'")
        r["col decoded"] = (_q(dsn, "SELECT count(*) FROM decoded WHERE data LIKE 'table public.col_t:%'") + "|"
                            + _q(dsn, "SELECT string_agg(id || v, ',' ORDER BY id) FROM col_t"))
        # named tables
        r["p_col"] = _notices(dsn, "CREATE PUBLICATION p_col FOR TABLE col_t")
        r["p_col left"] = _q(dsn, "SELECT count(*) FROM pg_publication WHERE pubname = 'p_col'")
        r["p_mixed"] = _notices(dsn, "CREATE PUBLICATION p_mixed FOR TABLE heap_t, col_t")
        r["p_mixed left"] = _q(dsn, "SELECT count(*) FROM pg_publication WHERE pubname = 'p_mixed'")
        _run(dsn, "CREATE PUBLICATION p_heap FOR TABLE heap_t")
        r["add"] = _notices(dsn, "ALTER PUBLICATION p_heap ADD TABLE col_t")
        r["add members"] = members(dsn, "p_heap")
        r["set"] = _notices(dsn, "ALTER PUBLICATION p_heap SET TABLE heap_t, col_t")
        r["set members"] = members(dsn, "p_heap")
        r["p_pp"] = _notices(dsn, "CREATE PUBLICATION p_pp FOR TABLE pp")
        r["p_ih"] = _notices(dsn, "CREATE PUBLICATION p_ih FOR TABLE ih")
        r["p_ih_only"] = _notices(dsn, "CREATE PUBLICATION p_ih_only FOR TABLE ONLY ih")
        r["p_ih_only members"] = members(dsn, "p_ih_only")
        # heap tables
        r["p_heap2"] = _notices(dsn, "CREATE PUBLICATION p_heap2 FOR TABLE heap_t, s_mix.heap_s")
        r["p_heap2 members"] = members(dsn, "p_heap2")
        r["p_sheap"] = _notices(dsn, "CREATE PUBLICATION p_sheap FOR TABLES IN SCHEMA s_heap")
        r["p_sheap members"] = members(dsn, "p_sheap")
        # covered by schema or ALL TABLES
        r["p_schema"] = _notices(dsn, "CREATE PUBLICATION p_schema FOR TABLES IN SCHEMA s_mix")
        r["p_schema members"] = members(dsn, "p_schema")
        r["add schema"] = _notices(dsn, "ALTER PUBLICATION p_sheap ADD TABLES IN SCHEMA s_mix")
        r["set schema"] = _notices(dsn, "ALTER PUBLICATION p_schema SET TABLES IN SCHEMA s_mix")
        r["set schema members"] = members(dsn, "p_schema")
        r["ncat"] = _q(dsn, "SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                            "WHERE n.nspname = 'pgcolumnar' AND c.relkind = 'r'")
        r["p_all"] = _notices(dsn, "CREATE PUBLICATION p_all FOR ALL TABLES")
        r["p_all flag"] = _q(dsn, "SELECT puballtables::text FROM pg_publication WHERE pubname = 'p_all'")
        r["p_all catalog"] = _q(dsn, "SELECT count(*) FROM pg_publication_tables "
                                     "WHERE pubname = 'p_all' AND schemaname = 'pgcolumnar'")
        r["p_all heap"] = _q(dsn, "SELECT string_agg(schemaname || '.' || tablename, ',' ORDER BY schemaname, tablename) "
                                  "FROM pg_publication_tables WHERE pubname = 'p_all' "
                                  "AND tablename IN ('heap_t', 'heap_s', 'h1', 'pp_heap')")
        _run(dsn, "CREATE SCHEMA s_many; DO $$ BEGIN FOR i IN 1..21 LOOP "
                  "EXECUTE format('CREATE TABLE s_many.m%s (id int) USING pgcolumnar', lpad(i::text, 2, '0')); "
                  "END LOOP; END $$")
        r["p_many"] = _notices(dsn, "CREATE PUBLICATION p_many FOR TABLES IN SCHEMA s_many")
        # what stays allowed, and the gaps
        r["late"] = _notices(dsn, "CREATE TABLE late_col (id int PRIMARY KEY) USING pgcolumnar")
        r["late member"] = _q(dsn, "SELECT count(*) FROM pg_publication_tables "
                                   "WHERE pubname = 'p_all' AND tablename = 'late_col'")
        _run(dsn, "CREATE TABLE am_t (id int PRIMARY KEY, v text) USING heap; CREATE PUBLICATION p_am FOR TABLE am_t")
        r["set am"] = _notices(dsn, "ALTER TABLE am_t SET ACCESS METHOD pgcolumnar")
        r["set am am"] = _q(dsn, "SELECT a.amname FROM pg_class c JOIN pg_am a ON a.oid = c.relam "
                                 "WHERE c.oid = 'am_t'::regclass")
        r["set am members"] = members(dsn, "p_am")
        r["add heap"] = _notices(dsn, "ALTER PUBLICATION p_am ADD TABLE heap_t")
        r["add heap members"] = members(dsn, "p_am")
        r["drop"] = _notices(dsn, "ALTER PUBLICATION p_am DROP TABLE am_t")
        r["drop members"] = members(dsn, "p_am")
        yield r
    finally:
        cluster.stop()
        shutil.rmtree(work, ignore_errors=True)


def test_pubg_test_decoding_is_installed(pg, expect):
    # The shell's pgc_skip records a FAIL under this name when the plugin is missing, and
    # nothing when it is there. Here the same name passes when it is there.
    expect.text("missing" if "missing" in pg else "installed", "installed",
                "test_decoding.so is not installed; build contrib/test_decoding")


def _declined(pg, expect):
    if "missing" in pg:
        expect.cannot_run("MISSING_DEPENDENCY", pg["missing"])
        return True
    return False


def test_pubg_server_runs_at_wal_level_logical(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["wal_level"], "logical", "premise: the server is running at wal_level=logical")


def test_pubg_fixture_access_methods(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["ams"], "col_t=pgcolumnar,heap_t=heap,ih_col=pgcolumnar,pp_col=pgcolumnar,pp_heap=heap,"
                    "s_mix.col_s=pgcolumnar",
                    "premise: col_t, s_mix.col_s, pp_col and ih_col are pgcolumnar, heap_t and pp_heap are heap")


def test_pubg_heap_control_decodes(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["heap decoded"], "1", "premise: decoding carries the heap control's insert")


def test_pubg_columnar_changes_do_not_decode(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["col decoded"], "0|1cu,3c3",
                    "premise: decoding carries no INSERT, UPDATE or DELETE of the pgcolumnar table")


def test_pubg_create_for_table_refused(pg, expect):
    if not _declined(pg, expect):
        r = pg["p_col"]
        expect.text(f"{shape(r)}|{msg(r, 1).split('|')[0]}",
                    'rc=1 1|ERROR:  0A000: cannot add relation "col_t" to publication',
                    "CREATE PUBLICATION FOR TABLE a pgcolumnar table is refused with 0A000, naming the table")


def test_pubg_refusal_detail(pg, expect):
    if not _declined(pg, expect):
        parts = msg(pg["p_col"], 1).split("|")
        expect.text(parts[1] if len(parts) > 1 else "", f'DETAIL:  Relation "col_t" {ERR_DETAIL_TAIL}',
                    "the refusal says a subscriber would get the initial copy and no later change")


def test_pubg_refusal_hint(pg, expect):
    if not _declined(pg, expect):
        parts = msg(pg["p_col"], 1).split("|")
        expect.text(parts[2] if len(parts) > 2 else "", HINT, "the refusal's hint names the documented alternatives")


def test_pubg_refused_create_leaves_nothing(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["p_col left"], "0", "the refused CREATE PUBLICATION leaves no publication behind")


def test_pubg_heap_beside_columnar_still_refused(pg, expect):
    if not _declined(pg, expect):
        r = pg["p_mixed"]
        expect.text(f"{shape(r)}|{msg(r, 1)}|{pg['p_mixed left']}", f"rc=1 1|{refusal('col_t', 'col_t')}|0",
                    "a heap table listed beside the pgcolumnar table does not carry it past the refusal")


def test_pubg_add_table_refused(pg, expect):
    if not _declined(pg, expect):
        r = pg["add"]
        expect.text(f"{shape(r)}|{msg(r, 1)}", f"rc=1 1|{refusal('col_t', 'col_t')}",
                    "ALTER PUBLICATION ADD TABLE a pgcolumnar table is refused with 0A000, naming the table")


def test_pubg_add_table_leaves_members(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["add members"], "public.heap_t", "and the publication keeps only its heap table")


def test_pubg_set_table_refused(pg, expect):
    if not _declined(pg, expect):
        r = pg["set"]
        expect.text(f"{shape(r)}|{msg(r, 1)}|{pg['set members']}", f"rc=1 1|{refusal('col_t', 'col_t')}|public.heap_t",
                    "ALTER PUBLICATION SET TABLE a pgcolumnar table is refused with 0A000, naming the table")


def test_pubg_partitioned_parent_refused(pg, expect):
    if not _declined(pg, expect):
        r = pg["p_pp"]
        expect.text(f"{shape(r)}|{msg(r, 1)}", f"rc=1 1|{refusal('pp', 'pp_col')}",
                    "FOR TABLE a partitioned table with a pgcolumnar partition is refused, naming the partition")


def test_pubg_inheritance_parent_refused(pg, expect):
    if not _declined(pg, expect):
        r = pg["p_ih"]
        expect.text(f"{shape(r)}|{msg(r, 1)}", f"rc=1 1|{refusal('ih', 'ih_col')}",
                    "FOR TABLE an inheritance parent with a pgcolumnar child is refused, naming the child")


def test_pubg_inheritance_parent_only_accepted(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['p_ih_only'])}|{pg['p_ih_only members']}", "rc=0 0|public.ih",
                    "FOR TABLE ONLY that inheritance parent is accepted with no notice, and publishes the parent alone")


def test_pubg_heap_tables_accepted(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['p_heap2'])}|{pg['p_heap2 members']}", "rc=0 0|public.heap_t,s_mix.heap_s",
                    "FOR TABLE heap tables alone is accepted with no notice")


def test_pubg_heap_schema_accepted(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['p_sheap'])}|{pg['p_sheap members']}", "rc=0 0|s_heap.h1",
                    "FOR TABLES IN SCHEMA a schema of heap tables is accepted with no notice")


def test_pubg_schema_accepted_with_warning(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['p_schema'])}|{pg['p_schema members']}", "rc=0 1|s_mix.col_s,s_mix.heap_s",
                    "FOR TABLES IN SCHEMA a schema holding a pgcolumnar table is accepted with one warning")


def test_pubg_schema_warning_text(pg, expect):
    if not _declined(pg, expect):
        expect.text(msg(pg["p_schema"], 1), covers("p_schema", "s_mix.col_s"),
                    "the schema warning names the pgcolumnar table and the documented alternatives")


def test_pubg_add_schema_warns(pg, expect):
    if not _declined(pg, expect):
        r = pg["add schema"]
        expect.text(f"{shape(r)}|{msg(r, 1)}", f"rc=0 1|{covers('p_sheap', 's_mix.col_s')}",
                    "ALTER PUBLICATION ADD TABLES IN SCHEMA warns, naming the pgcolumnar table it brings in")


def test_pubg_set_same_schema_is_quiet(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['set schema'])}|{pg['set schema members']}", "rc=0 0|s_mix.col_s,s_mix.heap_s",
                    "setting the schema a publication already covers brings nothing in, and gives no notice")


def test_pubg_warning_caps_the_names(pg, expect):
    if not _declined(pg, expect):
        r = pg["p_many"]
        names = "".join(f"s_many.m{i:02d}, " for i in range(1, 21)) + "and 1 more"
        expect.text(f"{shape(r)}|{msg(r, 1)}", f"rc=0 1|{covers('p_many', names)}",
                    "a schema of 21 pgcolumnar tables warns naming the first 20 and counting the rest")


def test_pubg_catalog_has_tables(pg, expect):
    if not _declined(pg, expect):
        n = pg["ncat"]
        expect.text("yes" if n.isdigit() and int(n) > 0 else f"no ({n})", "yes",
                    "premise: the pgcolumnar catalog has tables")


def test_pubg_all_tables_accepted_with_two_warnings(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['p_all'])}|{pg['p_all flag']}", "rc=0 2|true",
                    "FOR ALL TABLES is accepted with two warnings")


def test_pubg_all_tables_names_columnar_tables(pg, expect):
    if not _declined(pg, expect):
        expect.text(msg(pg["p_all"], 1), covers("p_all", "public.col_t, public.ih_col, public.pp_col, s_mix.col_s"),
                    "the FOR ALL TABLES warning names every pgcolumnar table it covers")


def test_pubg_all_tables_catalog_warning(pg, expect):
    if not _declined(pg, expect):
        expect.text(msg(pg["p_all"], 2),
                    f'WARNING:  01000: publication "p_all" covers the {pg["ncat"]} tables of the pgcolumnar catalog|'
                    "DETAIL:  They hold pgcolumnar's internal metadata, so a subscriber receives internal records "
                    "rather than rows of any table.|"
                    "HINT:  To leave them out, list the published tables explicitly or with FOR TABLES IN SCHEMA.",
                    "the second warning says FOR ALL TABLES covers the pgcolumnar catalog tables")


def test_pubg_catalog_count_is_real(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["p_all catalog"], pg["ncat"], "the catalog count is what the publication really carries")


def test_pubg_all_tables_keeps_heap(pg, expect):
    if not _declined(pg, expect):
        expect.text(pg["p_all heap"], "public.heap_t,public.pp_heap,s_heap.h1,s_mix.heap_s",
                    "the heap tables are still in the FOR ALL TABLES publication")


def test_pubg_gap_late_table(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['late'])}|{pg['late member']}", "rc=0 0|1",
                    "known gap: a pgcolumnar table created after FOR ALL TABLES joins it with no notice")


def test_pubg_gap_set_access_method(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['set am'])}|{pg['set am am']}|{pg['set am members']}", "rc=0 0|pgcolumnar|public.am_t",
                    "known gap: SET ACCESS METHOD pgcolumnar on a published heap table gives no notice")


def test_pubg_add_heap_beside_columnar_member(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['add heap'])}|{pg['add heap members']}", "rc=0 0|public.am_t,public.heap_t",
                    "adding a heap table to a publication that already holds a pgcolumnar table is accepted "
                    "with no notice")


def test_pubg_drop_table_allowed(pg, expect):
    if not _declined(pg, expect):
        expect.text(f"{shape(pg['drop'])}|{pg['drop members']}", "rc=0 0|public.heap_t",
                    "ALTER PUBLICATION DROP TABLE takes a pgcolumnar table out with no notice")
