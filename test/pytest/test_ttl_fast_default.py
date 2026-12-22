"""Retention on row groups older than the retention column (#2538).

The pytest twin of `test/ttl_fast_default.sh`, every check by the shell's name.

`ALTER TABLE ... ADD COLUMN ts ... DEFAULT <const>` changes only the catalog. A
row group written before it has no column chunk and no zone map for ts, and every
one of its rows reads as the attribute's missing value. `expire()` took the absent
zone map for "nothing is known" and kept such a group forever. It now compares the
missing value to the cutoff. The arms that KEEP a group matter as much as the ones
that retire one: expire deletes rows.

Each test builds its own table, on a private database.
"""
import psycopg
import pytest

DB = "pgc_ttl_fast_default"
SR = 1000
OLD = "'2020-01-01 00:00:00+00'"


@pytest.fixture(scope="module")
def fd(pgc_cluster):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        with psycopg.connect(pgc_cluster.dsn(dbname=DB), autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            yield conn
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _value(conn, sql):
    return str(conn.execute(sql).fetchone()[0])


def _make_old(conn, tbl, coldef):
    """One group of 1000 rows, then the ADD COLUMN, then a one-day retention."""
    conn.execute(f"DROP TABLE IF EXISTS {tbl}")
    conn.execute(f"CREATE TABLE {tbl} (id int) USING pgcolumnar WITH (stripe_row_limit = {SR})")
    conn.execute(f"INSERT INTO {tbl} SELECT g FROM generate_series(1, 1000) g")
    conn.execute(f"ALTER TABLE {tbl} ADD COLUMN ts {coldef}")
    conn.execute(f"SELECT pgcolumnar.set_options('{tbl}', ttl_column => 'ts', ttl_interval => '1 day')")


def _expire_and_count(conn, tbl):
    """"<groups retired>|<rows left>"."""
    n = _value(conn, f"SELECT pgcolumnar.expire('{tbl}')")
    return f"{n}|{_value(conn, f'SELECT count(*) FROM {tbl}')}"


def _stored_for_ts(conn, tbl):
    """"<groups>|<groups with a chunk for ts>|<groups with a zone map for ts>"."""
    sid = f"pgcolumnar.get_storage_id('{tbl}')"
    return _value(
        conn,
        f"SELECT (SELECT count(*) FROM pgcolumnar.row_group WHERE storage_id = {sid}) || '|' || "
        "(SELECT count(DISTINCT group_number) FROM pgcolumnar.column_chunk "
        f"WHERE storage_id = {sid} AND column_index = 1) || '|' || "
        "(SELECT count(DISTINCT group_number) FROM pgcolumnar.zone_map "
        f"WHERE storage_id = {sid} AND column_index = 1)",
    )


def test_timestamptz_expired(fd, expect):
    _make_old(fd, "fd_tz", f"timestamptz NOT NULL DEFAULT {OLD}")
    expect.text(
        _stored_for_ts(fd, "fd_tz"),
        "1|0|0",
        "premise: the old group stores no chunk and no zone map for the added column",
    )
    expect.text(
        _value(fd, "SELECT count(*) FROM fd_tz WHERE ts < now() - interval '1 day'"),
        "1000",
        "premise: every row of the old group reads as past the retention",
    )
    expect.text(
        _expire_and_count(fd, "fd_tz"),
        "1|0",
        "expire retires a group whose timestamptz missing value has expired",
    )


def test_timestamp_expired(fd, expect):
    _make_old(fd, "fd_ts", "timestamp NOT NULL DEFAULT '2020-01-01 00:00:00'")
    expect.text(
        _expire_and_count(fd, "fd_ts"),
        "1|0",
        "expire retires a group whose timestamp missing value has expired",
    )


def test_date_expired(fd, expect):
    _make_old(fd, "fd_date", "date NOT NULL DEFAULT '2020-01-01'")
    expect.text(
        _expire_and_count(fd, "fd_date"),
        "1|0",
        "expire retires a group whose date missing value has expired",
    )


def test_inside_retention_kept(fd, expect):
    _make_old(fd, "fd_now", "timestamptz NOT NULL DEFAULT now()")
    expect.text(
        _expire_and_count(fd, "fd_now"),
        "0|1000",
        "expire keeps a group whose missing value is inside the retention",
    )


def test_null_missing_value_kept(fd, expect):
    _make_old(fd, "fd_null", "timestamptz")
    expect.text(
        _expire_and_count(fd, "fd_null"),
        "0|1000",
        "expire keeps a group whose missing value is NULL",
    )


def test_stored_column_without_zone_map_kept(fd, expect):
    _make_old(fd, "fd_nozm", f"timestamptz NOT NULL DEFAULT {OLD}")
    fd.execute("INSERT INTO fd_nozm SELECT g, now() FROM generate_series(1001, 2000) g")
    fd.execute(
        "DELETE FROM pgcolumnar.zone_map "
        "WHERE storage_id = pgcolumnar.get_storage_id('fd_nozm') AND column_index = 1"
    )
    expect.text(
        _stored_for_ts(fd, "fd_nozm"),
        "2|1|0",
        "premise: the newer group has a chunk and no zone map",
    )
    expect.text(
        _expire_and_count(fd, "fd_nozm"),
        "1|1000",
        "expire keeps a group that stores the column but has no zone map for it",
    )


def test_mixed_old_group_expired(fd, expect):
    _make_old(fd, "fd_mix", f"timestamptz NOT NULL DEFAULT {OLD}")
    fd.execute("INSERT INTO fd_mix SELECT g, now() FROM generate_series(1001, 2000) g")
    got = _expire_and_count(fd, "fd_mix")
    expect.text(
        f"{got}|{_value(fd, 'SELECT min(id) FROM fd_mix')}",
        "1|1000|1001",
        "expire retires the old group when every stored value is inside the retention",
    )


def test_mixed_new_group_expired(fd, expect):
    _make_old(fd, "fd_mix2", "timestamptz NOT NULL DEFAULT now()")
    fd.execute("INSERT INTO fd_mix2 SELECT g, now() - interval '10 days' FROM generate_series(1001, 2000) g")
    got = _expire_and_count(fd, "fd_mix2")
    expect.text(
        f"{got}|{_value(fd, 'SELECT max(id) FROM fd_mix2')}",
        "1|1000|1000",
        "expire retires an aged newer group and keeps an old group inside the retention",
    )


def test_updated_row_survives(fd, expect):
    _make_old(fd, "fd_upd", f"timestamptz NOT NULL DEFAULT {OLD}")
    fd.execute("UPDATE fd_upd SET ts = now() WHERE id = 7")
    got = _expire_and_count(fd, "fd_upd")
    expect.text(
        f"{got}|{_value(fd, 'SELECT min(id) FROM fd_upd')}",
        "1|1|7",
        "a row updated to a value inside the retention survives its old group",
    )


def test_set_default_later_to_now(fd, expect):
    _make_old(fd, "fd_set", f"timestamptz NOT NULL DEFAULT {OLD}")
    fd.execute("ALTER TABLE fd_set ALTER COLUMN ts SET DEFAULT now()")
    expect.text(
        _expire_and_count(fd, "fd_set"),
        "1|0",
        "a later SET DEFAULT inside the retention does not keep the expired old group",
    )


def test_set_default_later_to_old(fd, expect):
    _make_old(fd, "fd_set2", "timestamptz NOT NULL DEFAULT now()")
    fd.execute(f"ALTER TABLE fd_set2 ALTER COLUMN ts SET DEFAULT {OLD}")
    expect.text(
        _expire_and_count(fd, "fd_set2"),
        "0|1000",
        "a later SET DEFAULT past the retention does not retire the old group",
    )


def test_drop_default_later(fd, expect):
    _make_old(fd, "fd_drop", f"timestamptz NOT NULL DEFAULT {OLD}")
    fd.execute("ALTER TABLE fd_drop ALTER COLUMN ts DROP DEFAULT")
    expect.text(
        _expire_and_count(fd, "fd_drop"),
        "1|0",
        "a later DROP DEFAULT does not keep the expired old group",
    )
