"""TTL retention must refuse PG 18+ VIRTUAL generated columns (#2531).

The pytest twin of `test/ttl_virtual_generated.sh`, every check by the shell's
name.

STORED generated columns (all majors) write chunks and zone maps and remain
valid `ttl_column` targets for `set_options`, `CREATE TABLE ... WITH`,
`ALTER TABLE ... SET` and `pgcolumnar.expire()`. VIRTUAL generated columns
(PG 18+) write no chunk and no zone map, so accepting them caused `expire()` to
silently return 0 groups retired forever. Both `set_options` (covering all
declaration paths including partitioned parents) and `pgcolumnar_expire` (for
any pre-existing options row, checked before its 42804 time-type check) must
refuse a VIRTUAL generated `ttl_column` with SQLSTATE 22023. Non-virtual
timestamp columns on the same table must still expire normally.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_ttl_virtual_generated"
SR = 1000


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _run(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode())
    except psycopg.Error as exc:
        return _message(exc)
    return ""


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    if row is None or row[0] is None:
        return ""
    return str(row[0])


def _ttl_opt(dsn, tbl):
    return _value(
        dsn,
        "SELECT coalesce(ttl_column::text, '<NULL>') || '|' || "
        "coalesce(ttl_interval::text, '<NULL>') "
        f"FROM pgcolumnar.options WHERE regclass = '{tbl}'::regclass",
    )


def _probe_err(dsn, sql, col):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode())
    except psycopg.Error as exc:
        st = exc.sqlstate or "NOSTATE"
        msg = _message(exc)
        has_col = "yes" if f'"{col}"' in msg else "no"
        has_virt = "yes" if "virtual" in msg.lower() else "no"
        return f"{st}|{has_col}|{has_virt}"
    return "noerror"


def _make_tv(dsn, tbl):
    _run(
        dsn,
        f"CREATE TABLE {tbl} ("
        "id int, "
        "base_ts timestamptz, "
        "vts timestamptz GENERATED ALWAYS AS (base_ts) VIRTUAL, "
        "vdt date GENERATED ALWAYS AS ((base_ts AT TIME ZONE 'UTC')::date) VIRTUAL, "
        "vint int GENERATED ALWAYS AS (id * 2) VIRTUAL"
        f") USING pgcolumnar WITH (stripe_row_limit = {SR}); "
        f"INSERT INTO {tbl} (id, base_ts) "
        "SELECT g, now() - interval '10 days' FROM generate_series(1, 2000) g;",
    )


def _seed_stale_ttl(dsn, tbl, col):
    _make_tv(dsn, tbl)
    _run(
        dsn,
        f"UPDATE pgcolumnar.options SET ttl_column = '{col}', ttl_interval = '1 day' "
        f"WHERE regclass = '{tbl}'::regclass;",
    )


@pytest.fixture(scope="module")
def tvg(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        r = {}

        # STORED generated column controls (all majors)
        _run(
            dsn,
            "CREATE TABLE ts_stored ("
            "id int, "
            "base_ts timestamptz, "
            "sts timestamptz GENERATED ALWAYS AS (base_ts) STORED"
            f") USING pgcolumnar WITH (stripe_row_limit = {SR}); "
            "INSERT INTO ts_stored (id, base_ts) "
            "SELECT g, now() - interval '10 days' FROM generate_series(1, 2000) g; "
            "INSERT INTO ts_stored (id, base_ts) "
            "SELECT g, now() FROM generate_series(2001, 3000) g;",
        )
        st_set = _probe_err(
            dsn,
            "SELECT pgcolumnar.set_options('ts_stored', ttl_column => 'sts', ttl_interval => '1 day')",
            "sts",
        )
        ret_s = _value(dsn, "SELECT pgcolumnar.expire('ts_stored')")
        rem_s = _value(dsn, "SELECT count(*) FROM ts_stored")
        r["s_set"] = f"{st_set}|{ret_s}|{rem_s}"

        st_with = _probe_err(
            dsn,
            "CREATE TABLE ts_with ("
            "id int, "
            "base_ts timestamptz, "
            "sts timestamptz GENERATED ALWAYS AS (base_ts) STORED"
            f") USING pgcolumnar WITH (stripe_row_limit = {SR}, ttl_column = 'sts', ttl_interval = '1 day')",
            "sts",
        )
        _run(
            dsn,
            "INSERT INTO ts_with (id, base_ts) "
            "SELECT g, now() - interval '10 days' FROM generate_series(1, 2000) g;",
        )
        ret_w = _value(dsn, "SELECT pgcolumnar.expire('ts_with')")
        rem_w = _value(dsn, "SELECT count(*) FROM ts_with")
        r["s_with"] = f"{st_with}|{ret_w}|{rem_w}"

        _run(
            dsn,
            "CREATE TABLE ts_alt ("
            "id int, "
            "base_ts timestamptz, "
            "sts timestamptz GENERATED ALWAYS AS (base_ts) STORED"
            f") USING pgcolumnar WITH (stripe_row_limit = {SR});",
        )
        st_alt = _probe_err(
            dsn,
            "ALTER TABLE ts_alt SET (ttl_column = 'sts', ttl_interval = '1 day')",
            "sts",
        )
        r["s_alt"] = f"{st_alt}|{_ttl_opt(dsn, 'ts_alt')}"

        raw = _value(dsn, "SHOW server_version_num")
        r["major"] = int(raw) // 10000 if str(raw).isdigit() else query_error(f"got [{raw}]")

        if isinstance(r["major"], int) and r["major"] >= 18:
            _make_tv(dsn, "tv")
            r["v_meta"] = _value(
                dsn,
                "SELECT (SELECT count(*) FILTER (WHERE column_index IN (2, 3, 4)) || '/' || "
                "(count(*) FILTER (WHERE column_index = 1) > 0) "
                "FROM pgcolumnar.column_chunk "
                "WHERE storage_id = pgcolumnar.get_storage_id('tv')) "
                "|| '|' || "
                "(SELECT count(*) "
                "FROM pgcolumnar.zone_map "
                "WHERE storage_id = pgcolumnar.get_storage_id('tv') "
                "AND column_index IN (2, 3, 4))",
            )

            r_vts = _probe_err(
                dsn,
                "SELECT pgcolumnar.set_options('tv', ttl_column => 'vts', ttl_interval => '1 day')",
                "vts",
            )
            r["v_set_vts"] = f"{r_vts}|{_ttl_opt(dsn, 'tv')}"

            r_vdt = _probe_err(
                dsn,
                "SELECT pgcolumnar.set_options('tv', ttl_column => 'vdt', ttl_interval => '1 day')",
                "vdt",
            )
            r["v_set_vdt"] = f"{r_vdt}|{_ttl_opt(dsn, 'tv')}"

            r_vint = _probe_err(
                dsn,
                "SELECT pgcolumnar.set_options('tv', ttl_column => 'vint', ttl_interval => '1 day')",
                "vint",
            )
            r["v_set_vint"] = f"{r_vint}|{_ttl_opt(dsn, 'tv')}"

            r_with = _probe_err(
                dsn,
                "CREATE TABLE tv_with ("
                "id int, "
                "base_ts timestamptz, "
                "vts timestamptz GENERATED ALWAYS AS (base_ts) VIRTUAL"
                ") USING pgcolumnar WITH (ttl_column = 'vts', ttl_interval = '1 day')",
                "vts",
            )
            w_gone = _value(
                dsn,
                "SELECT CASE WHEN to_regclass('tv_with') IS NULL THEN 'absent' ELSE 'exists' END",
            )
            r["v_with"] = f"{r_with}|{w_gone}"

            r_alt = _probe_err(
                dsn,
                "ALTER TABLE tv SET (ttl_column = 'vts', ttl_interval = '1 day')",
                "vts",
            )
            r["v_alt"] = f"{r_alt}|{_ttl_opt(dsn, 'tv')}"

            r_part = _probe_err(
                dsn,
                "CREATE TABLE tv_part ("
                "id int, "
                "base_ts timestamptz, "
                "vts timestamptz GENERATED ALWAYS AS (base_ts) VIRTUAL"
                ") PARTITION BY RANGE (id) USING pgcolumnar WITH (ttl_column = 'vts', ttl_interval = '1 day')",
                "vts",
            )
            p_gone = _value(
                dsn,
                "SELECT CASE WHEN to_regclass('tv_part') IS NULL THEN 'absent' ELSE 'exists' END",
            )
            r["v_part"] = f"{r_part}|{p_gone}"

            _seed_stale_ttl(dsn, "tv_stale", "vts")
            r_ex_vts = _probe_err(dsn, "SELECT pgcolumnar.expire('tv_stale')", "vts")
            r["v_ex_vts"] = f"{r_ex_vts}|{_value(dsn, 'SELECT count(*) FROM tv_stale')}"

            _seed_stale_ttl(dsn, "tv_stale_dt", "vdt")
            r_ex_vdt = _probe_err(dsn, "SELECT pgcolumnar.expire('tv_stale_dt')", "vdt")
            r["v_ex_vdt"] = f"{r_ex_vdt}|{_value(dsn, 'SELECT count(*) FROM tv_stale_dt')}"

            _seed_stale_ttl(dsn, "tv_stale_int", "vint")
            r_ex_vint = _probe_err(dsn, "SELECT pgcolumnar.expire('tv_stale_int')", "vint")
            r["v_ex_vint"] = f"{r_ex_vint}|{_value(dsn, 'SELECT count(*) FROM tv_stale_int')}"

            st_ok = _probe_err(
                dsn,
                "SELECT pgcolumnar.set_options('tv', ttl_column => 'base_ts', ttl_interval => '1 day')",
                "base_ts",
            )
            ret_ok = _value(dsn, "SELECT pgcolumnar.expire('tv')")
            rem_ok = _value(dsn, "SELECT count(*) FROM tv")
            r["v_base_ok"] = f"{st_ok}|{ret_ok}|{rem_ok}"

        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _virtual_declined(tvg, expect, name):
    m = tvg["major"]
    if not isinstance(m, int):
        expect.text(m, "readable", "could not read the server major, so the virtual arm cannot be gated")
        return True
    if m < 18:
        expect.cannot_run(
            "UNSUPPORTED_MAJOR",
            f"VIRTUAL generated columns arrived in PostgreSQL 18; this server is {m}",
            name=name,
        )
        return True
    return False


def test_stored_set_options_and_expire(tvg, expect):
    expect.text(
        tvg["s_set"],
        "noerror|2|1000",
        "stored generated: set_options accepts stored ttl_column and expire retires expired groups",
    )


def test_stored_create_table_with_and_expire(tvg, expect):
    expect.text(
        tvg["s_with"],
        "noerror|2|0",
        "stored generated: CREATE TABLE WITH accepts stored ttl_column and expire retires expired groups",
    )


def test_stored_alter_table_set(tvg, expect):
    expect.text(
        tvg["s_alt"],
        "noerror|sts|1 day",
        "stored generated: ALTER TABLE SET accepts stored ttl_column",
    )


def test_virtual_premise_no_chunk_or_zonemap(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: premise no chunk or zone_map stored for virtual ttl columns"):
        return
    expect.text(
        tvg["v_meta"],
        "0/true|0",
        "virtual generated: premise no chunk or zone_map stored for virtual ttl columns",
    )


def test_virtual_set_options_refuses_timestamptz(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: set_options refuses virtual timestamptz ttl_column with 22023"):
        return
    expect.text(
        tvg["v_set_vts"],
        "22023|yes|yes|<NULL>|<NULL>",
        "virtual generated: set_options refuses virtual timestamptz ttl_column with 22023",
    )


def test_virtual_set_options_refuses_date(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: set_options refuses virtual date ttl_column with 22023"):
        return
    expect.text(
        tvg["v_set_vdt"],
        "22023|yes|yes|<NULL>|<NULL>",
        "virtual generated: set_options refuses virtual date ttl_column with 22023",
    )


def test_virtual_set_options_refuses_non_time_virtual(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: set_options refuses non-time virtual ttl_column with 22023"):
        return
    expect.text(
        tvg["v_set_vint"],
        "22023|yes|yes|<NULL>|<NULL>",
        "virtual generated: set_options refuses non-time virtual ttl_column with 22023",
    )


def test_virtual_create_table_with_refuses(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: CREATE TABLE WITH refuses virtual ttl_column with 22023"):
        return
    expect.text(
        tvg["v_with"],
        "22023|yes|yes|absent",
        "virtual generated: CREATE TABLE WITH refuses virtual ttl_column with 22023",
    )


def test_virtual_alter_table_set_refuses(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: ALTER TABLE SET refuses virtual ttl_column with 22023"):
        return
    expect.text(
        tvg["v_alt"],
        "22023|yes|yes|<NULL>|<NULL>",
        "virtual generated: ALTER TABLE SET refuses virtual ttl_column with 22023",
    )


def test_virtual_partitioned_parent_with_refuses(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: partitioned parent WITH refuses virtual ttl_column with 22023"):
        return
    expect.text(
        tvg["v_part"],
        "22023|yes|yes|absent",
        "virtual generated: partitioned parent WITH refuses virtual ttl_column with 22023",
    )


def test_virtual_expire_refuses_stale_timestamptz(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: expire refuses pre-existing virtual timestamptz ttl_column with 22023"):
        return
    expect.text(
        tvg["v_ex_vts"],
        "22023|yes|yes|2000",
        "virtual generated: expire refuses pre-existing virtual timestamptz ttl_column with 22023",
    )


def test_virtual_expire_refuses_stale_date(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: expire refuses pre-existing virtual date ttl_column with 22023"):
        return
    expect.text(
        tvg["v_ex_vdt"],
        "22023|yes|yes|2000",
        "virtual generated: expire refuses pre-existing virtual date ttl_column with 22023",
    )


def test_virtual_expire_refuses_non_time_before_42804(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: expire refuses non-time virtual ttl_column with 22023 before 42804"):
        return
    expect.text(
        tvg["v_ex_vint"],
        "22023|yes|yes|2000",
        "virtual generated: expire refuses non-time virtual ttl_column with 22023 before 42804",
    )


def test_virtual_non_virtual_column_still_expires(tvg, expect):
    if _virtual_declined(tvg, expect, "virtual generated: non-virtual timestamp column on same table still expires"):
        return
    expect.text(
        tvg["v_base_ok"],
        "noerror|2|0",
        "virtual generated: non-virtual timestamp column on same table still expires",
    )
