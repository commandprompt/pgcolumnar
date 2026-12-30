"""The index access methods `docs/features.md` claims must actually work.

The page said "builds btree and hash indexes over a columnar table" for as long
as it existed. GiST and SP-GiST build and answer queries too, and a reader of
that sentence concluded the opposite, which is why this pair was written. A range
column's overlap and containment queries have no other fast path: those operators
never prune chunk groups on a scan (`docs/limitations.md`, "Which predicates
prune"), so the index is the whole story.

IT READS THE DOCUMENT RATHER THAN CARRYING A LIST, for the reason
`doc_parallel_premise` gives about the published query: a suite holding its own
copy cannot see the page drift away from it. Adding a method to the page without
a probe here turns this red rather than publishing an untested claim.

Independent of `test/index_am_support.sh` per CONTEXT.md: the same public seams
-- the document, `CREATE INDEX`, and the two plans -- but its own cluster, its
own table name, its own row count, and the access methods extracted here with a
Python regex rather than with awk. The two agree on the property, not on the
implementation.

WHAT IS NOT CLAIMED. GIN and BRIN also build on a columnar table. They are
absent from the page and from this file on purpose: building is not the same as
being usable, and nobody has measured a plan that chooses them.
"""
import pathlib
import re

import psycopg

ROWS = 15_000            # own corpus size; the shell twin uses another

FEATURES = pathlib.Path(__file__).resolve().parents[2] / "docs" / "features.md"

# THE CLAIM IS WHITELISTED, NOT SCREENED FOR NEGATIONS. The first version of this
# pair refused a window containing `not|never|except|...`, which @OffgridwithJD
# broke twice: once with the edit it was written for, and then with
#
#     ...and `gist` but NOT `spgist` indexes        refused, correctly
#     ...though `spgist` cannot be chosen           PASSED
#
# because `\bnot\b` has no word boundary before the `not` inside `cannot`. Their
# own correction is the reason the fix is not another token: a denylist of
# negations is the losing game they had told me to avoid, one round at a time --
# `isn't`, `no longer`, `save for`, and finally a sentence that inverts the claim
# with no negation token in it at all.
#
# So the bullet has exactly ONE legitimate form and anything else is refused,
# including prose that is perfectly true. The refusal asks for its own sentence.
_CLAIM = re.compile(
    r"^- `CREATE INDEX` builds "
    r"(?P<names>`[a-z_]+`(?:, `[a-z_]+`)*(?: and `[a-z_]+`)?) "
    r"indexes over a columnar table\.$"
)

# The bullet, as one normalised line. The shell twin walks it with awk; this
# takes it with a regex, so neither inherits the other's blind spots while both
# read the same unit -- which the first version did NOT do, and a denial written
# past one side's stop phrase gave four names here and three there.
_BULLET = re.compile(r"^- `CREATE INDEX` builds.*?(?=^- |^\s*$)", re.S | re.M)


def _claim_line():
    m = _BULLET.search(FEATURES.read_text(encoding="utf-8"))
    return " ".join(m.group(0).split()) if m else ""


def _claim_is_readable():
    return _CLAIM.match(_claim_line()) is not None


def _claimed_ams():
    m = _CLAIM.match(_claim_line())
    return sorted(re.findall(r"`([a-z_]+)`", m.group("names"))) if m else []


# Each method's column, its operator and the probe value. A method the page names
# and this table does not cover falls through to the failing premise below.
PROBES = {
    "btree": ("id", "id = 4242"),
    "hash": ("id", "id = 4242"),
    "gist": ("span", "span && tstzrange('2020-01-01 02:00','2020-01-01 03:00')"),
    "spgist": ("span", "span @> timestamptz '2020-01-01 02:30'"),
}


def _count(cur, sql):
    cur.execute(sql)
    return int(cur.fetchone()[0])


def _load(cur):
    cur.execute("CREATE TABLE ias (id int, txt text, span tstzrange) USING pgcolumnar")
    cur.execute(
        f"""
        INSERT INTO ias
        SELECT g, 'v' || g,
               tstzrange(timestamptz '2020-01-01' + (g || ' minutes')::interval,
                         timestamptz '2020-01-01' + ((g + 60) || ' minutes')::interval)
          FROM generate_series(1, {ROWS}) g
        """
    )


def test_every_access_method_the_page_claims_builds_and_answers(pgc_conn, expect):
    """One probe per method named on the page, and the page is the list.

    THE EXTRACTOR IS A CLAIM TOO. A regex that matches nothing returns an empty
    list, and a loop over nothing passes every arm under it, so the premise below
    asserts the page named something before any result is believed.
    """
    ams = _claimed_ams()
    print(f"-- docs/features.md claims: {' '.join(ams) or '<nothing>'}")

    # THE BULLET MUST HOLD THE CLAIM AND NOTHING ELSE, asserted FIRST because
    # it explains the other: a bullet this file cannot read yields no names, so
    # the names premise fails as a consequence. pytest stops at its first failing
    # assertion, so the cause has to come first or only the consequence is seen. Everything below reads
    # names and nothing reads prose, so a qualification in the same bullet
    # inverts the page's meaning while every arm passes on the names it found.
    readable = _claim_is_readable()
    if not readable:
        print(f"-- refusing the claim bullet; it is not the one form this file reads:")
        print(f"--   {_claim_line()}")
        print("-- expected: - `CREATE INDEX` builds `a`, `b` and `c` indexes over "
              "a columnar table.")
        print("-- put anything else in its own bullet; this file reads NAMES and "
              "cannot read prose")
    expect.text(
        "the claim and nothing else" if readable else "unreadable",
        "the claim and nothing else",
        "the claim bullet holds the claim and nothing else",
    )

    # COUNTED, not a flag. The loop below is derived from `ams`, and a premise
    # that reports only "named" bounds nothing a reader or a guard can see. The
    # shell twin counts with `wc -l`; this counts with `len`, and
    # `test_loop_coverage_premise` recognises only the counted form.
    expect.at_least(
        len(ams), 1,
        "the features page names at least one index access method",
    )


    with pgc_conn.cursor() as c:
        _load(c)
        expect.num(_count(c, "SELECT count(*) FROM ias"), ROWS,
                   "premise: the fixture holds every row")

        for am in ams:
            col, pred = PROBES.get(am, (None, None))
            expect.text(
                "probed" if col else "no probe", "probed",
                f"premise: {am}, which the page claims, has a probe in this suite",
            )
            if not col:
                continue

            c.execute("DROP INDEX IF EXISTS ias_probe")
            c.execute(f"CREATE INDEX ias_probe ON ias USING {am} ({col})")
            # MEASURED, NOT A LITERAL COMPARED WITH ITSELF (#1339): the index exists,
            # is valid, and belongs to the access method under test.
            c.execute(
                "SELECT a.amname || ':' || i.indisvalid FROM pg_index i"
                " JOIN pg_class x ON x.oid = i.indexrelid JOIN pg_am a ON a.oid = x.relam"
                " WHERE x.relname = 'ias_probe'"
            )
            row = c.fetchone()
            expect.text(
                row[0] if row else "no index", f"{am}:true",
                f"{am} builds an index over a columnar table",
            )

            # The scan path's answer is the oracle. Comparing against a literal
            # would pin this fixture rather than the property, and the property is
            # that the two paths agree.
            # THE ROWS, NOT THEIR NUMBER (#1339): an index returning the wrong rows in
            # the right number agreed on count(*). Each side is md5(ids):count.
            ids = (f"SELECT md5(string_agg(id::text, ',' ORDER BY id)) || ':' || count(*) "
                   f"FROM ias WHERE {pred}")
            c.execute("SET enable_indexscan = off")
            c.execute("SET enable_indexonlyscan = off")
            c.execute("SET enable_bitmapscan = off")
            want = c.execute(ids).fetchone()[0]
            c.execute("RESET enable_indexscan")
            c.execute("RESET enable_indexonlyscan")
            c.execute("RESET enable_bitmapscan")

            c.execute("SET pgcolumnar.enable_custom_scan = off")
            c.execute("SET enable_seqscan = off")
            got = c.execute(ids).fetchone()[0]
            plan = "\n".join(r[0] for r in c.execute(
                f"EXPLAIN (COSTS OFF) SELECT id FROM ias WHERE {pred}").fetchall())
            c.execute("RESET pgcolumnar.enable_custom_scan")
            c.execute("RESET enable_seqscan")

            # NON-EMPTY AS WELL AS EQUAL. Two paths that both return nothing
            # agree, and a predicate matching no row satisfies the arm below
            # while exercising neither path.
            n = int(want.rsplit(":", 1)[1]) if want else 0
            expect.text(
                "matches" if n > 0 else "matches-nothing", "matches",
                f"premise: the {am} predicate matches rows at all",
            )
            expect.text(
                got or "", want or "",
                f"{am} answers its operator with the same rows the scan returns",
            )
            # AND THE ANSWER CAME THROUGH THE INDEX (#1339): enable_seqscan = off is a
            # price, not a ban, so a method the planner cannot use left both sides scans.
            expect.text("yes" if "ias_probe" in plan else "no", "yes",
                        f"{am} answers through the index it built")

        c.execute("DROP INDEX IF EXISTS ias_probe")

        # THE OTHER HALF OF THE PAGE'S CLAIM, and why the range methods are on
        # it. An overlap query has no scan-side pruning, so the index is not an
        # optimisation here, it is the only fast path. The plan is asserted, not
        # the timing. Since #2108 the planner may reach it through a bitmap scan of
        # the same index.
        c.execute("CREATE INDEX ias_probe ON ias USING gist (span)")
        c.execute("SET pgcolumnar.enable_custom_scan = off")
        c.execute("SET enable_seqscan = off")
        c.execute(
            "EXPLAIN (COSTS OFF) SELECT count(*) FROM ias "
            "WHERE span && tstzrange('2020-01-01 02:00','2020-01-01 03:00')"
        )
        plan = [row[0] for row in c.fetchall()]
        expect.num(
            sum(1 for line in plan
                if re.search(r"Index (Only )?Scan using ias_probe|Bitmap Index Scan on ias_probe", line)), 1,
            "an overlap query reaches the row through a GiST index",
        )


# ---- a row that the index asks to check again (#2648) ---------------------------------
#
# A hash index makes the executor test the key once more on the row itself. The key was
# decoded in memory that is freed right after that test, and the next expression of the
# same row wrote over it. Each query here builds a string first and reads the key second.
# None reads a column behind the key, because that decodes the row again.

KEYS = 3_000             # the check's name says so
FILL = "Q" * 11          # as long as the start of a key, so it lands on the freed one


def _keyed(c):
    c.execute("CREATE TABLE rcp (id int, k text) USING pgcolumnar")
    c.execute(f"INSERT INTO rcp SELECT g, 'text-value-' || g FROM generate_series(1, {KEYS}) g")
    c.execute("CREATE INDEX rcp_k ON rcp USING hash (k)")
    c.execute("ANALYZE rcp")
    c.execute("SET pgcolumnar.enable_custom_scan = off")
    c.execute("SET enable_seqscan = off")


def _answer(c, sql):
    """The first row as text, or the error: an error is one of the wrong answers."""
    try:
        return "|".join(str(v) for v in c.execute(sql).fetchone())
    except psycopg.errors.DataCorrupted as e:
        return str(e).splitlines()[0]


LOOK = f"SELECT '{FILL}' || id, k FROM rcp WHERE k = 'text-value-77'"
STORED = f"{FILL}77|text-value-77"


def _plan(c, sql):
    return "\n".join(r[0] for r in c.execute("EXPLAIN (COSTS OFF) " + sql).fetchall())


def test_a_key_read_through_a_hash_index(pgc_conn, expect):
    with pgc_conn.cursor() as c:
        _keyed(c)
        c.execute("SET enable_bitmapscan = off")
        by_index = "Index Scan using rcp_k" in _plan(c, LOOK)
        got = _answer(c, LOOK)
        c.execute("RESET enable_bitmapscan")
        c.execute("SET enable_indexscan = off")
        by_bitmap = "Bitmap Index Scan on rcp_k" in _plan(c, LOOK)
        expect.text(f"{by_index},{by_bitmap}", "True,True",
                    "premise: the lookup of a text key uses the hash index, "
                    "by an index scan and by a bitmap scan")
        expect.text(got, STORED, "a text key read through a hash index is the stored text")


def test_a_key_read_through_a_bitmap_recheck(pgc_conn, expect):
    with pgc_conn.cursor() as c:
        _keyed(c)
        c.execute("SET enable_indexscan = off")
        expect.text(_answer(c, LOOK), STORED,
                    "a text key read through a bitmap scan that checks each row again is the stored text")


def test_a_key_that_insert_select_copies(pgc_conn, expect):
    with pgc_conn.cursor() as c:
        _keyed(c)
        c.execute("SET enable_bitmapscan = off")
        c.execute("CREATE TABLE rcp_copy (x text, k text)")
        expect.text(_answer(c, f"INSERT INTO rcp_copy {LOOK} RETURNING x, k"), STORED,
                    "a text key that INSERT ... SELECT reads through a hash index is stored unchanged")


def test_many_keys_in_turn(pgc_conn, expect):
    with pgc_conn.cursor() as c:
        _keyed(c)
        for off in ("bitmapscan", "hashjoin", "mergejoin"):
            c.execute(f"SET enable_{off} = off")
        rows = c.execute(
            f"SELECT g, s.x, s.k FROM generate_series(1, {KEYS}) g, LATERAL "
            f"(SELECT '{FILL}' || id AS x, k FROM rcp WHERE k = 'text-value-' || g OFFSET 0) s").fetchall()
        right = sum(1 for g, x, k in rows if x == f"{FILL}{g}" and k == f"text-value-{g}")
        expect.text(f"{len(rows)}:{right}", f"{KEYS}:{KEYS}",
                    "3000 text keys looked up in turn through a hash index all come back as stored")


def test_a_scan_keeps_one_row_of_values(pgc_conn, expect):
    with pgc_conn.cursor() as c:
        c.execute("CREATE TABLE rcq (id int, w text) USING pgcolumnar")
        c.execute("INSERT INTO rcq SELECT g, repeat(md5(g::text), 32) FROM generate_series(1, 3000) g")
        c.execute("CREATE INDEX rcq_id ON rcq (id)")
        for off in ("pgcolumnar.enable_custom_scan", "enable_seqscan", "enable_bitmapscan"):
            c.execute(f"SET {off} = off")
        with pgc_conn.transaction():
            c.execute("DECLARE rcq_c NO SCROLL CURSOR FOR SELECT length(w) FROM rcq WHERE id > 0")
            c.execute("MOVE 2999 IN rcq_c")
            n, held = c.execute("SELECT count(*), coalesce(sum(total_bytes), 0)::bigint "
                                "FROM pg_backend_memory_contexts "
                                "WHERE name = 'columnar slot values'").fetchone()
        expect.text("no such memory" if n == 0 else "less than 64 kB" if held < 65536 else str(held),
                    "less than 64 kB",
                    "an index scan that has read 3000 rows holds the decoded values of one row")


def test_a_dropped_slot_takes_its_values_with_it(pgc_conn, expect):
    """An exclusion constraint makes and drops a slot for each conflicting row, inside one
    statement. A trigger that runs before the statement ends counts what is left."""
    fill = "INSERT INTO rce SELECT g, 'text-value-' || g FROM generate_series(1, 2000) g"
    with pgc_conn.cursor() as c:
        c.execute("CREATE TABLE rce (id int, k text, EXCLUDE USING hash (k WITH =)) USING pgcolumnar")
        c.execute(fill)
        c.execute("CREATE TABLE rce_seen (n int)")
        c.execute("CREATE FUNCTION rce_count() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                  "INSERT INTO rce_seen SELECT count(*) FROM pg_backend_memory_contexts "
                  "WHERE name = 'columnar slot values'; RETURN NULL; END $$")
        c.execute("CREATE TRIGGER rce_after AFTER INSERT ON rce FOR EACH STATEMENT EXECUTE FUNCTION rce_count()")
        c.execute(fill + " ON CONFLICT DO NOTHING")
        expect.wrote(c, 0,
                     "premise: every one of the 2000 rows conflicted, so the insert wrote none")
        left = c.execute("SELECT n FROM rce_seen").fetchall()
        rows = c.execute("SELECT count(*) FROM rce").fetchone()[0]
    got = "fewer than 10 left" if len(left) == 1 and left[0][0] < 10 else f"{left} left"
    expect.text(f"{rows} rows, {got}", "2000 rows, fewer than 10 left",
                "after 2000 rows conflicted with an exclusion constraint, their slots hold no decoded values")
