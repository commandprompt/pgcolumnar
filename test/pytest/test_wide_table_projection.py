"""A scan must cost what the PROJECTION is, not what the RELATION is (#2478). The pytest
twin of `test/wide_table_projection.sh`, every check by the shell's name (#1341).

Three tables holding IDENTICAL data in the only columns any query here reads: a narrow
columnar table, a wide one, and a heap of the same width as the oracle. The wide and the
narrow differ only in how many columns sit BEHIND the one being read, which is the one
variable this file is about; the heap is the control for what PostgreSQL itself charges
for width, and it is flat because it deforms only as far as the highest attribute the
plan asks for.

THE HEAP IS BUILT FROM THE GENERATOR AND THE COLUMNAR TABLES FROM THE HEAP, never the
other way round: a columnar table copied into the heap makes every columnar==heap check
compare the reader with itself, which is the trap #1581 found in column_projection.sh and
which test_column_projection.py carries a note about for the same reason.

THE RATIOS RUN UNDER PGC_SKIP_TIMING, deliberately, and that is the shell's decision
rather than a new one. `check_ratio` has no skip branch -- `check_ratio_needs_quiet_machine`
is the helper that does -- because both arms are measured in turn in the same run and
compared by MINIMUM over repeated rounds, so they move together under load (#2678). The bound
is 4x, and it is nowhere near either side: these arms exist to catch the per-row walk
coming back, not to police a few percent. A twin that declined here would leave the
property asserted in one harness only, which is what the parity goal forbids.

SMALLER THAN THE SHELL'S FIXTURE, and the difference is rows rather than width: the shell
loads 500,000 and this loads 200,000, because the pytest-cluster job runs serially and
already carries the whole ported corpus. Width is what the subject is, so WIDE and NARROW
are the shell's. Measured here on PG 18.7, narrow 8.6ms / wide 10.8ms / heap 8.5ms: both
ratios 1.26x against the 4x bound. With main's reader in the tree the same two tests go
red, the heap ratio at 12.27x, and the other fifteen stay green.

A COMPARISON NEEDS TWO VALUES. A side that errored or came back empty is a failed query,
so two runs failing the same way, or two empty results, cannot agree.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_wide_table_projection"
GUC = "pgcolumnar.enable_column_projection"
SERIAL = "-c max_parallel_workers_per_gather=0"

ROWS = 200000
WIDE = 400
NARROW = 4

# Minimum wall time in ms over `runs` executions, timed SERVER-SIDE so neither the client
# round trip nor this harness's own connection handling is in the number. The shell suite
# defines the same function for the same reason, and a minimum rather than a mean or a
# median because it is the reading least disturbed by anything else on the machine --
# which is what makes a same-run ratio safe on a shared runner.
BEST_MS = """
CREATE OR REPLACE FUNCTION wtp_best_ms(qs text[], runs int DEFAULT 10)
RETURNS double precision[] LANGUAGE plpgsql AS $f$
DECLARE t0 timestamptz; best double precision[];
BEGIN
  FOR i IN 1..runs LOOP
    FOR k IN 1..cardinality(qs) LOOP
      t0 := clock_timestamp();
      EXECUTE qs[k];
      best[k] := least(best[k], round(extract(epoch FROM clock_timestamp() - t0)::numeric * 1000, 3));
    END LOOP;
  END LOOP;
  RETURN best;
END $f$;
"""

PROBE = "SELECT sum(length(c0002)) FROM @T@"


def _defs(n):
    """`c0002 text, c0003 text, ...` for columns 2..n, as the shell's defs() builds it."""
    return ", ".join(f"c{i:04d} text" for i in range(2, n + 1))


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _run(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode())
    except psycopg.Error as exc:
        return _message(exc)
    return ""


# THE TABLE NAME GOES IN BY SUBSTITUTION AND NOT THROUGH A FORMAT, which is the shell's
# `for_table` and the same trap one language over: the SQL below carries `%` in a LIKE
# pattern and in a modulus, and `sql % table` raises on exactly those characters -- or,
# worse, silently produces a query that parses to something else.
def _for_table(table, sql):
    return sql.replace("@T@", table)


def _rows(dsn, table, sql, setting="on"):
    """-> every row of `sql` against `table` as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True, options=SERIAL) as conn:
            conn.execute(f"SET {GUC} = {setting}")
            rows = conn.execute(_for_table(table, sql)).fetchall()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    text = "\n".join("|".join("" if v is None else str(v) for v in r) for r in rows)
    return text if text else query_error(f"no rows from {sql}")


def _agree(a, b):
    """-> "same" when both readings are values and equal, else what was wrong."""
    if a.startswith("QUERY_ERROR") or b.startswith("QUERY_ERROR"):
        return query_error(f"no reading: [{a}] and [{b}]")
    return "same" if a == b else f"differ: [{a}] and [{b}]"


def _best_ms(dsn, tables, sql):
    """-> for each table the minimum of ten server-side runs, in ms, or None if nothing was
    measured. Each round runs every table once: when one table had all its runs before the
    next one, a burst of load over them went straight into the ratio (#2678)."""
    try:
        with psycopg.connect(dsn, autocommit=True, options=SERIAL) as conn:
            return conn.execute("SELECT wtp_best_ms(%s)",
                                ([_for_table(t, sql) for t in tables],)).fetchone()[0]
    except psycopg.Error:
        return [None] * len(tables)


def _measured(ms):
    return "yes" if isinstance(ms, float) and ms > 0 else f"no ([{ms}])"


def _ratio(a, b, bound):
    """The shell's check_ratio: a zero on EITHER side is refused, not only the denominator.

    A zero numerator is "the thing we measured cost nothing", which is nearly always "the
    thing we measured did not happen" -- #418, which moved rather than closed the first
    time it was fixed.
    """
    if not isinstance(a, float) or not isinstance(b, float) or a == 0 or b == 0:
        return query_error(f"no ratio: [{a}] and [{b}]")
    return "yes" if a / b <= bound else f"no ({a / b:.2f}x against {bound}x)"


@pytest.fixture(scope="module")
def wtp(pgc_cluster):
    """Every reading this file asserts, taken once, in the shell suite's order.

    The order is the fixture: the deletes happen after the undeleted arms and before the
    ADD COLUMN, because two of the checks are ABOUT that order.
    """
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        _run(dsn, f"CREATE TABLE h (id int, {_defs(WIDE)})")
        _run(dsn, "INSERT INTO h (id, c0002, c0003, c0004) "
                  "SELECT g, 'a' || (g % 97), 'b' || (g % 89), 'c' || (g % 83) "
                  f"FROM generate_series(1, {ROWS}) g")
        _run(dsn, f"CREATE TABLE n (id int, {_defs(NARROW)}) USING pgcolumnar")
        _run(dsn, "INSERT INTO n SELECT id, c0002, c0003, c0004 FROM h")
        _run(dsn, f"CREATE TABLE w (id int, {_defs(WIDE)}) USING pgcolumnar")
        _run(dsn, "INSERT INTO w (id, c0002, c0003, c0004) "
                  "SELECT id, c0002, c0003, c0004 FROM h")
        _run(dsn, "ANALYZE h; ANALYZE n; ANALYZE w")
        _run(dsn, BEST_MS)

        r = {}
        r["n ms"], r["w ms"], r["h ms"] = _best_ms(dsn, ["n", "w", "h"], PROBE)
        print(f"-- one projected column: narrow({NARROW}) {r['n ms']}ms  "
              f"wide({WIDE}) {r['w ms']}ms  heap({WIDE}) {r['h ms']}ms")

        def case(label, sql):
            r[f"{label} :: on==off"] = _agree(_rows(dsn, "w", sql, "on"),
                                              _rows(dsn, "w", sql, "off"))
            r[f"{label} :: columnar==heap"] = _agree(_rows(dsn, "w", sql, "on"),
                                                     _rows(dsn, "h", sql, "on"))

        case("one column, aggregated",
             "SELECT sum(length(c0002)) FROM @T@")
        case("one column, hashed in order",
             "SELECT md5(string_agg(c0002, ',' ORDER BY id)) FROM @T@")
        case("two of the three populated columns",
             "SELECT sum(length(c0002)) + sum(length(c0003)) FROM @T@")
        case("qual on a column the target list never selects",
             "SELECT count(*), sum(id) FROM @T@ WHERE c0003 = 'b7'")
        case("qual on one column, a different one selected",
             "SELECT md5(string_agg(c0002, ',' ORDER BY id)) FROM @T@ WHERE c0004 = 'c11'")
        case("an unprunable qual, so the filter runs per row",
             "SELECT count(*) FROM @T@ WHERE c0002 LIKE '%a1%'")
        case("a column past the populated ones, entirely NULL",
             "SELECT count(c0200), count(*) FROM @T@")
        case("ordered by a projected column",
             "SELECT md5(string_agg(id::text, ',' ORDER BY c0002, id)) FROM @T@ WHERE id <= 5000")
        case("every populated column at once",
             "SELECT md5(string_agg(c0002 || c0003 || c0004, ',' ORDER BY id)) "
             "FROM @T@ WHERE id <= 20000")

        # A whole-row reference reports NO projection, which routes the producer down the
        # all-columns loop #2478 leaves verbatim. Asserted so the untouched branch is
        # covered by something rather than merely believed to be untouched. There is no
        # on==off arm: the shell has none either, because with no projection to disable
        # the setting changes nothing.
        whole = "SELECT count(*) FROM @T@ t WHERE t IS NOT NULL"
        r["whole-row reference, which forces the all-columns path :: columnar==heap"] = \
            _agree(_rows(dsn, "w", whole), _rows(dsn, "h", whole))

        _run(dsn, "DELETE FROM w WHERE id % 7 = 0")
        _run(dsn, "DELETE FROM h WHERE id % 7 = 0")
        case("after deleting every seventh row, the survivors still decode",
             "SELECT md5(string_agg(c0002, ',' ORDER BY id)), count(*) FROM @T@")
        case("after the delete, a qual on a column the target list never selects",
             "SELECT md5(string_agg(c0002, ',' ORDER BY id)), count(*) "
             "FROM @T@ WHERE c0003 = 'b7'")

        _run(dsn, "ALTER TABLE w ADD COLUMN added text DEFAULT 'dflt'")
        _run(dsn, "ALTER TABLE h ADD COLUMN added text DEFAULT 'dflt'")
        case("an ADD COLUMN default survives the bulk fill",
             "SELECT added, count(*) FROM @T@ GROUP BY added ORDER BY added")
        case("the added column alone, projected by itself",
             "SELECT count(added), min(added) FROM @T@")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---------------------------------------------------------------------------
# 1. The cost arm: the thing no other suite can see.
#
# The premises come first, so a ratio is never formed out of a reading nobody took.
# ---------------------------------------------------------------------------
def test_the_three_scans_were_measured(wtp, expect):
    expect.text(_measured(wtp["n ms"]), "yes", "premise: the narrow scan was measured")
    expect.text(_measured(wtp["w ms"]), "yes", "premise: the wide scan was measured")
    expect.text(_measured(wtp["h ms"]), "yes", "premise: the heap scan was measured")


def test_a_wide_relation_costs_what_a_narrow_one_does_to_read_one_column(wtp, expect):
    expect.text(_ratio(wtp["w ms"], wtp["n ms"], 4), "yes",
                f"reading one column of a {WIDE}-column table costs about what it "
                f"costs in a {NARROW}-column one")


def test_and_what_the_heap_of_the_same_width_costs(wtp, expect):
    expect.text(_ratio(wtp["w ms"], wtp["h ms"], 4), "yes",
                "and about what the heap of the same width costs for the same data")


# ---------------------------------------------------------------------------
# 2. Faithfulness on a wide relation.
#
# Every one of these passes before #2478 as well as after -- that is the point. They are
# here so the next change to the producer's bound cannot buy speed by dropping a column's
# value, and they cover each path the bound appears on: the single-pass producer, the
# deleted-row skip, and the two late-materialization passes.
# ---------------------------------------------------------------------------
# ONE ARM PER CASE, PARAMETRISED, BECAUSE THE SHELL BUILDS THE NAME (#1045 class 3).
# `run_case` states `"$1 :: on==off"` and `"$1 :: columnar==heap"`, so the bash suite
# holds TWO named properties over thirteen subjects rather than twenty-six literals.
# Writing them out here as literals makes the grader read twenty-six extras against two
# missing, which is `compare_to_bash`'s documented failure for exactly this shape: where
# both sides build the name, the TEMPLATE is the match.
#
# The order is the shell's, and the last four are the cases whose POSITION is the point:
# two after the delete, two after the ADD COLUMN. The fixture takes every reading in that
# order; these arms only read them back.
CASES = (
    "one column, aggregated",
    "one column, hashed in order",
    "two of the three populated columns",
    # The two late-materialization passes: a qual on a column the target list never
    # selects, and a qual on one column with a different one selected.
    "qual on a column the target list never selects",
    "qual on one column, a different one selected",
    "an unprunable qual, so the filter runs per row",
    "a column past the populated ones, entirely NULL",
    "ordered by a projected column",
    "every populated column at once",
    # A deleted row still has to advance the value cursors of the columns that ARE being
    # read, or every row after it decodes from the wrong offset. Checked on the hash of
    # every surviving value rather than on a count, because a count survives a decode
    # that has slipped by one row.
    "after deleting every seventh row, the survivors still decode",
    # AND THE SAME THING ON THE FILTERED PATH, which is a different cursor walk from the
    # one above (@jdatcmd, reviewing #2479). The arm above runs without a qual, so it
    # takes the single-pass producer; here the qual is on a column the target list never
    # selects, so the row is decoded in two passes with the delete between them.
    "after the delete, a qual on a column the target list never selects",
    # ADD COLUMN with a constant default is served from the attribute's missing value
    # rather than from the group, because the groups already on disk have no chunk for
    # it. A bulk NULL fill written over the top would turn the default into a NULL,
    # silently, for exactly the rows written before the ALTER.
    "an ADD COLUMN default survives the bulk fill",
    # And it must still be there when the projection is JUST that column, so the fill is
    # the only thing that could have written it.
    "the added column alone, projected by itself",
)


@pytest.mark.parametrize("case", CASES)
def test_the_wide_relation_answers_what_the_narrow_one_and_the_heap_do(wtp, case, expect):
    expect.text(wtp[f"{case} :: on==off"], "same", f"{case} :: on==off")
    expect.text(wtp[f"{case} :: columnar==heap"], "same", f"{case} :: columnar==heap")


def test_a_whole_row_reference_forces_the_all_columns_path(wtp, expect):
    expect.text(
        wtp["whole-row reference, which forces the all-columns path :: columnar==heap"],
        "same",
        "whole-row reference, which forces the all-columns path :: columnar==heap")


