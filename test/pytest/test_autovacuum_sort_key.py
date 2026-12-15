"""The maintenance daemon reclusters on exactly the declared key (#2487).
The pytest twin of `test/autovacuum_sort_key.sh`, every check by the shell's name.

The daemon read a table's key as `array_to_string(sort_key, ',')` and handed it to
recluster as `VARIADIC string_to_array(<that>, ',')::name[]`, so a column whose name
holds a comma was split in two: a table keyed on the one column "c,d" was
reclustered on the plain columns c and d, and recorded as sorted on `{c,d}`. The
daemon now passes the array's own text form, quoted and cast back to `name[]`.

Four arms, each a pair of twins built and decayed identically: `comma` (key "c,d",
the issue's case), `quote` (key q"x, which the split never broke and an unquoted
array text form would), `multi` ("c,d" with the plain column a) and `hilbert` (the
same key on the Hilbert curve, so the recluster_hilbert dispatch is covered).
`av_<arm>` is left decayed for the daemon. `ref_<arm>` is the CONTROL: reclustered
by an explicit call with the same key while the daemon is still off. The daemon
must fold av's tail, keep its key and curve, and lay it out row for row as the
explicit call laid out ref, which it must leave alone.

THE SETTINGS ARRIVE BY ALTER SYSTEM AND A RELOAD, as in `test_autovacuum.py`, and
are reset at teardown: this corpus shares one cluster per worker, and the daemon
visits every database.
"""
import time

import psycopg
import pytest

from pgc_vacuity import query_error

SCHEMA = "pgc_autovacuum_sort_key"
SR = 1000
CG = 500
NAP = 2
POLL_S = 40
TOUCHED = ("pgcolumnar.autovacuum", "pgcolumnar.autovacuum_naptime",
           "pgcolumnar.autovacuum_compact_threshold", "pgcolumnar.autovacuum_recluster_threshold")
ROWS = ("SELECT g, g % 13, (g * 2654435761)::bigint % 1000, g % 97, (g * 7) % 101, "
        "(g * 40503)::bigint % 1000 FROM generate_series({lo}, {hi}) g")

# arm -> (the key as call arguments, the key as sort_status prints it, the curve)
ARMS = {
    "comma": ("'c,d'", '{"c,d"}', "zorder"),
    "quote": ("'q\"x'", '{"q\\"x"}', "zorder"),
    "multi": ("'c,d', 'a'", '{"c,d",a}', "zorder"),
    "hilbert": ("'c,d', 'a'", '{"c,d",a}', "hilbert"),
}
ARM_NAMES = list(ARMS)

SEQ_HASH_SQL = """
SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY n)), 'QUERY_ERROR.empty-relation')
FROM (SELECT r::text AS t, row_number() OVER () AS n FROM {table} r) s
"""
SET_HASH_SQL = """
SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'QUERY_ERROR.empty-relation')
FROM (SELECT r::text AS t FROM {table} r) s
"""


def _one(conn, sql):
    try:
        row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(str(exc).splitlines()[0])
    return query_error(f"no row from {sql}") if row is None else row[0]


def _fresh(cluster, sql):
    """One value from a NEW session: a reload is absorbed at session start."""
    with psycopg.connect(cluster.dsn(), autocommit=True) as c:
        return _one(c, sql)


def _reload(conn, **gucs):
    for k, v in gucs.items():
        conn.execute(f"ALTER SYSTEM SET {k.replace('__', '.')} = {v}")
    conn.execute("SELECT pg_reload_conf()")


def _verb(arm, stem):
    return f"pgcolumnar.{stem}_hilbert" if ARMS[arm][2] == "hilbert" else f"pgcolumnar.{stem}"


def _sqlstate(conn, sql):
    try:
        conn.execute(sql)
    except psycopg.Error as exc:
        return exc.sqlstate or query_error(str(exc).splitlines()[0])
    return "noerror"


def _keykind(conn, t):
    return _one(conn, "SELECT coalesce(sort_key::text, '<NULL>') || ' ' || coalesce(sorted_kind, '<NULL>') "
                      f"FROM pgcolumnar.sort_status('{t}')")


def _appended(conn, t):
    return _one(conn, f"SELECT appended_groups FROM pgcolumnar.sort_status('{t}')")


def _scanorder(conn, t):
    return _one(conn, SEQ_HASH_SQL.format(table=t))


def _measured(v):
    return isinstance(v, str) and v != "" and not v.startswith("QUERY_ERROR")


def _same(a, b):
    """-> same | DIFFERENT | UNMEASURED[...], as the shell's same()."""
    if not _measured(a):
        return f"UNMEASURED[a={a}]"
    if not _measured(b):
        return f"UNMEASURED[b={b}]"
    return "same" if a == b else "DIFFERENT"


def _mk(conn, t):
    conn.execute(f'CREATE TABLE {t} (id int, a int, "c,d" int, c int, d int, "q""x" int) USING pgcolumnar')
    conn.execute(f"SELECT pgcolumnar.set_options('{t}', stripe_row_limit => {SR}, chunk_group_row_limit => {CG})")
    conn.execute(f"INSERT INTO {t} " + ROWS.format(lo=1, hi=20000))


def _decay(conn, t):
    conn.execute(f"INSERT INTO {t} " + ROWS.format(lo=20001, hi=25000))


@pytest.fixture(scope="module")
def sk(pgc_cluster):
    conn = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
    conn.execute(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')
    conn.execute(f'CREATE SCHEMA "{SCHEMA}"')
    conn.execute(f'SET search_path TO "{SCHEMA}", public')
    # the scan-order digest is a claim about the physical layout, and a parallel
    # plan interleaves workers' output
    conn.execute("SET max_parallel_workers_per_gather = 0")
    r = {"arm": {a: {} for a in ARMS}}
    try:
        _reload(conn, pgcolumnar__autovacuum="off", pgcolumnar__autovacuum_naptime=NAP,
                pgcolumnar__autovacuum_compact_threshold=0.2, pgcolumnar__autovacuum_recluster_threshold=0.05)
        r["launcher"] = _fresh(pgc_cluster, "SELECT count(*) FROM pg_stat_activity "
                                            "WHERE backend_type = 'pgcolumnar autovacuum launcher'")
        r["off"] = _fresh(pgc_cluster, "SHOW pgcolumnar.autovacuum")

        for arm, (args, _key, _curve) in ARMS.items():
            a = r["arm"][arm]
            av, ref = f"av_{arm}", f"ref_{arm}"
            _mk(conn, av)
            _mk(conn, ref)
            conn.execute(f"SELECT {_verb(arm, 'cluster')}('{av}', {args})")
            conn.execute(f"SELECT {_verb(arm, 'cluster')}('{ref}', {args})")
            _decay(conn, av)
            _decay(conn, ref)
            a["av before"] = _keykind(conn, av)
            a["due"] = _one(conn, "SELECT recluster_due::text || '/' || compact_rewrite_due::text "
                                  f"FROM pgcolumnar.maintenance_due('{av}', 0.2, 0.05)")
            # THE CONTROL: an explicit call with the same key, before the daemon runs.
            a["ref ran"] = _sqlstate(conn, f"SELECT {_verb(arm, 'recluster')}('{ref}', {args})")
            a["ref appended"] = _appended(conn, ref)
            a["ref key"] = _keykind(conn, ref)
            a["ref seq"] = _scanorder(conn, ref)
            a["pre"] = _same(_scanorder(conn, av), a["ref seq"])

        _reload(conn, pgcolumnar__autovacuum="on")
        r["on"] = _fresh(pgc_cluster, "SHOW pgcolumnar.autovacuum")
        names = ", ".join(f"'av_{a}'" for a in ARMS)
        left_sql = (f"SELECT sum(appended_groups) FROM unnest(ARRAY[{names}]) t, "
                    "pgcolumnar.sort_status(t::regclass)")
        deadline = time.monotonic() + POLL_S
        while _one(conn, left_sql) != 0 and time.monotonic() < deadline:
            time.sleep(1)
        _reload(conn, pgcolumnar__autovacuum="off")
        time.sleep(3)  # a pass already under way finishes

        for arm in ARMS:
            a = r["arm"][arm]
            av, ref = f"av_{arm}", f"ref_{arm}"
            a["av appended"] = _appended(conn, av)
            a["av key"] = _keykind(conn, av)
            a["av seq"] = _scanorder(conn, av)
            a["ref seq after"] = _scanorder(conn, ref)
        yield r
    finally:
        for g in TOUCHED:
            try:
                conn.execute(f"ALTER SYSTEM RESET {g}")
            except psycopg.Error:
                pass
        conn.execute("SELECT pg_reload_conf()")
        conn.execute(f'DROP SCHEMA IF EXISTS "{SCHEMA}" CASCADE')
        conn.close()


def _want(arm):
    return f"{ARMS[arm][1]} {ARMS[arm][2]}"


def test_the_scan_order_digest_is_order_sensitive(pgc_cluster, expect):
    """The port of the shell's `pgc_check_ordered_oracle`, on this module's digest.

    Every layout arm compares scan-order digests, so the digest must notice a
    reordering, agree with itself, and differ from the order-blind set digest in
    exactly that. Those three names live in `lib.sh`, so `compare_to_bash.py` does
    not see them; they are ported because the layout arms stand on them.
    """
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
        asc = "(SELECT g FROM generate_series(1, 5) g ORDER BY g)"
        desc = "(SELECT g FROM generate_series(1, 5) g ORDER BY g DESC)"
        fwd, rev, again = (_one(c, SEQ_HASH_SQL.format(table=asc)), _one(c, SEQ_HASH_SQL.format(table=desc)),
                           _one(c, SEQ_HASH_SQL.format(table=asc)))
        sfwd, srev = _one(c, SET_HASH_SQL.format(table=asc)), _one(c, SET_HASH_SQL.format(table=desc))
    expect.text(_same(fwd, rev), "DIFFERENT", "premise: the ordered oracle is order-sensitive")
    expect.text(_same(fwd, again), "same", "premise: the ordered oracle agrees with itself")
    expect.text(_same(sfwd, srev), "same", "control: the set oracle is order-blind by design")


def test_the_maintenance_launcher_is_running_for_the_sort_key_daemon(sk, expect):
    expect.text(str(sk["launcher"]), "1", "premise: the maintenance launcher is running")


def test_the_daemon_is_off_while_the_fixtures_are_built(sk, expect):
    expect.text(str(sk["off"]), "off", "premise: the daemon is off while the fixtures are built")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_av_records_its_declared_key_and_curve(sk, expect, arm):
    expect.text(sk["arm"][arm]["av before"], _want(arm),
                f"premise: {arm}: av_{arm} records its declared key and curve")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_the_daemon_will_find_av_due_a_recluster(sk, expect, arm):
    expect.text(sk["arm"][arm]["due"], "true/false",
                f"premise: {arm}: the daemon will find av_{arm} due a recluster and not a compaction")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_an_explicit_recluster_on_the_same_key_runs(sk, expect, arm):
    expect.text(sk["arm"][arm]["ref ran"], "noerror",
                f"control: {arm}: an explicit recluster on the same key runs")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_the_explicit_recluster_folded_the_tail(sk, expect, arm):
    expect.num(sk["arm"][arm]["ref appended"], 0,
               f"control: {arm}: the explicit recluster folded ref_{arm}'s tail")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_the_explicit_recluster_kept_the_declared_key(sk, expect, arm):
    expect.text(sk["arm"][arm]["ref key"], _want(arm),
                f"control: {arm}: the explicit recluster kept the declared key and curve")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_av_is_not_laid_out_as_ref_before_the_daemon_runs(sk, expect, arm):
    expect.text(sk["arm"][arm]["pre"], "DIFFERENT",
                f"premise: {arm}: av_{arm} is not laid out as ref_{arm} before the daemon runs")


def test_the_daemon_is_now_on_for_the_sort_key_arms(sk, expect):
    expect.text(str(sk["on"]), "on", "the daemon is now on")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_the_daemon_reclustered_av(sk, expect, arm):
    expect.num(sk["arm"][arm]["av appended"], 0,
               f"{arm}: the daemon reclustered av_{arm} (its appended tail folded to 0)")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_the_daemon_kept_the_declared_key(sk, expect, arm):
    expect.text(sk["arm"][arm]["av key"], _want(arm),
                f"{arm}: the daemon kept av_{arm}'s declared key and curve")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_the_daemon_laid_av_out_as_the_explicit_recluster(sk, expect, arm):
    a = sk["arm"][arm]
    if a["pre"] != "DIFFERENT":
        expect.cannot_run(
            "UNMET_PRECONDITION",
            f"av_{arm} already compared [{a['pre']}] with ref_{arm} before the daemon ran",
            name=f"{arm}: the daemon laid av_{arm} out row for row as the explicit recluster laid out ref_{arm}")
        return
    expect.text(_same(a["av seq"], a["ref seq"]), "same",
                f"{arm}: the daemon laid av_{arm} out row for row as the explicit recluster laid out ref_{arm}")


@pytest.mark.parametrize("arm", ARM_NAMES)
def test_the_daemon_left_ref_alone(sk, expect, arm):
    a = sk["arm"][arm]
    expect.text(_same(a["ref seq after"], a["ref seq"]), "same",
                f"control: {arm}: the daemon left ref_{arm} alone")
