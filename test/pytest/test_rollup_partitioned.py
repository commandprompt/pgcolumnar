"""Incremental rollups over a partitioned table whose leaves are columnar (#2112).
The pytest twin of `test/rollup_partitioned.sh`, every check by the shell's name.

A recorded row group belongs to a (storage id, group number) pair, so each
columnar leaf's groups are tracked apart; a source the rollup cannot track is
refused before anything is created, with SQLSTATE 0A000 and a hint.

THE ORACLE, as in the shell twin, is a full recompute of the same GROUP BY over
the source, every time.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each
test asserts one reading, so one red cannot stop the next. Every statement runs
on a fresh connection, as the shell's psql calls do. The Parquet files live in
`server_dir`, which the server can write.
"""
import re
import threading
import time

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_rollup_partitioned"
CR = ("'2026-01-01 00:00:00+00', group_by => '{dev}', agg_functions => '{count,sum}',"
      " agg_columns => '{*,v}'")
PORIGIN = "2026-02-01 00:00:00+00"
MRECOMPUTE = (f"SELECT date_bin('1 hour', ts, '{PORIGIN}') AS bucket, dev, count(*) AS count,"
              " sum(v)::numeric AS sum_v, min(v) AS min_v, max(v) AS max_v FROM m GROUP BY 1, 2")
ARMS = re.compile(r"refresh_rollup [^:]*: (\d+) leaves with new row groups")


def _message(exc):
    return str(exc).splitlines()[0] if str(exc) else type(exc).__name__


def _run(dsn, sql):
    """Run SQL as `psql -c` does: the simple protocol, several statements at once."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql.encode())
    except psycopg.Error as exc:
        return _message(exc)
    return ""


def _value(dsn, sql):
    """-> the first column of the first row, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    if row is None or row[0] is None:
        return query_error(f"no value from {sql}")
    return row[0]


def _text(dsn, sql):
    v = _value(dsn, sql)
    return v if isinstance(v, str) else str(v)


def _errparts(dsn, sql):
    """-> SQLSTATE|hint:yes/no|inner-insert:yes/no, or ok. The shell's errparts.

    "inner-insert" asks whether any part of the error psql prints at verbose
    verbosity names the catalog insert, which would mean the refusal came from
    the row going into pgcolumnar.rollup rather than from the up-front check. A
    notice is output too in the shell, so a statement that succeeds with one is
    not "ok" here either.
    """
    notices = []
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.add_notice_handler(notices.append)
            conn.execute(sql)
    except psycopg.Error as exc:
        d = exc.diag
        told = "\n".join(x or "" for x in (d.message_primary, d.message_detail, d.message_hint,
                                           d.context, d.internal_query))
        return (f"{exc.sqlstate or ''}|hint:{'yes' if d.message_hint else 'no'}"
                f"|inner-insert:{'yes' if 'INSERT INTO pgcolumnar.rollup' in told else 'no'}")
    if not notices:
        return "ok"
    told = "\n".join(x or "" for n in notices
                     for x in (n.message_primary, n.message_detail, n.message_hint, n.context))
    return (f"|hint:{'yes' if any(n.message_hint for n in notices) else 'no'}"
            f"|inner-insert:{'yes' if 'INSERT INTO pgcolumnar.rollup' in told else 'no'}")


def _errline(dsn, sql):
    """-> the error's message and hint, joined: the shell's ERROR and HINT lines."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return f"{exc.diag.message_primary or ''} {exc.diag.message_hint or ''}"
    return ""


def _named(text, word):
    """grep -o WORD | head -1: the word when the text holds it, else empty."""
    return word if word in text else ""


def _at_least_1(n):
    return 1 if isinstance(n, int) and n >= 1 else n


def _mload(dsn, lo, hi):
    """Rows g in [lo, hi], 20 s apart from the origin, across the days of m."""
    _run(dsn, f"INSERT INTO m SELECT '{PORIGIN}'::timestamptz + g * interval '20 s', g % 5,"
              f" (g * 7919) % 100003 FROM generate_series({lo}::bigint, {hi}) g")


def _mexact(dsn, rel_sql):
    return _text(dsn, "SELECT count(*) || '|' || md5(string_agg(concat_ws(',', bucket,"
                      " coalesce(dev::text, '~'), count, sum_v, min_v, max_v), ';'"
                      f" ORDER BY bucket, dev NULLS FIRST)) FROM ({rel_sql}) x")


def _mmatch(dsn):
    return _mexact(dsn, "SELECT bucket, dev, count, sum_v, min_v, max_v FROM m_hourly")


def _moracle(dsn):
    return _mexact(dsn, MRECOMPUTE)


def _dayhash(dsn, day):
    """A day's buckets in the rollup, hashed, so a kept day can be compared with itself."""
    return _text(dsn, "SELECT count(*) || '|' || md5(string_agg(concat_ws(',', bucket, dev, count,"
                      " sum_v, min_v, max_v), ';' ORDER BY bucket, dev)) FROM m_hourly"
                      f" WHERE bucket >= '{day}'::timestamptz"
                      f" AND bucket < '{day}'::timestamptz + interval '1 day'")


def _from_day(dsn, rel_sql, day):
    """The rows of rel_sql from a day on, hashed as _mexact does."""
    return _mexact(dsn, f"SELECT bucket, dev, count, sum_v, min_v, max_v FROM ({rel_sql}) x"
                        f" WHERE bucket >= '{day}'::timestamptz")


def _refresh(dsn, rollup="m_hourly"):
    return _value(dsn, f"SELECT pgcolumnar.refresh_rollup('{rollup}')")


def _refused(dsn, word, rollup="m_hourly"):
    """The shell's errparts of a refresh, then its errline grepped for WORD."""
    sql = f"SELECT pgcolumnar.refresh_rollup('{rollup}')"
    return f"{_errparts(dsn, sql)}|{_named(_errline(dsn, sql), word)}"


def _paused_refresh_beside(dsn, rollup, ddl):
    """-> refresh result|DDL result|DDL waited. The shell's paused_refresh_beside.

    pgcolumnar.rollup_pause holds the refresh's statement open 2 s after it has
    listed the leaves; the DDL starts 0.7 s in and must wait for the refresh to
    commit. "waited" means the DDL took at least 900 ms.
    """
    out = {}

    def paused():
        try:
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.execute("SET pgcolumnar.rollup_pause = on")
                conn.execute(f"SELECT pgcolumnar.refresh_rollup('{rollup}')")
            out["refresh"] = "ok"
        except psycopg.Error as exc:
            out["refresh"] = exc.sqlstate or "?"

    th = threading.Thread(target=paused)
    th.start()
    time.sleep(0.7)
    t0 = time.monotonic()
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(ddl)
        got_ddl = "ok"
    except psycopg.Error as exc:
        got_ddl = exc.sqlstate or "?"
    t1 = time.monotonic()
    th.join(120)
    if th.is_alive():
        out["refresh"] = "still running after 120 s"
    ms = int((t1 - t0) * 1000)
    waited = "waited" if ms >= 900 else f"did not wait ({ms} ms)"
    return f"{out.get('refresh', '?')}|{got_ddl}|{waited}"


def _vacuum_beside_paused(dsn):
    """-> (members the paused refresh holds, VACUUM m_d2 result, refresh result).

    The shell's arm: a paused refresh named rp_paused, read from pg_locks by
    another session 0.7 s in, then VACUUM of a leaf under lock_timeout = 300 ms, well inside the 2 s pause.
    """
    out = {}

    def paused():
        try:
            with psycopg.connect(dsn, autocommit=True, application_name="rp_paused") as conn:
                conn.execute("SET pgcolumnar.rollup_pause = on")
                conn.execute("SELECT pgcolumnar.refresh_rollup('m_hourly')")
            out["refresh"] = "0"
        except psycopg.Error as exc:
            out["refresh"] = exc.sqlstate or "?"

    th = threading.Thread(target=paused)
    th.start()
    time.sleep(0.7)
    held = _text(dsn, "SELECT coalesce(string_agg(l.relation::regclass::text, ',' ORDER BY l.relation::regclass::text), '')"
                      " FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid"
                      " WHERE a.application_name = 'rp_paused' AND l.locktype = 'relation' AND l.granted"
                      " AND l.mode = 'ShareUpdateExclusiveLock'"
                      " AND l.relation IN (SELECT relid FROM pg_partition_tree('m'))")
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute("SET lock_timeout = 300")
            conn.execute("VACUUM m_d2")
        vac = "ok"
    except psycopg.Error as exc:
        vac = exc.sqlstate or "?"
    th.join(120)
    return held, vac, out.get("refresh", "still running after 120 s")


def _tree_order(dsn, root, sub, call):
    """-> (seen:<yes|no>, session:<granted|SQLSTATE>|call:<ok|SQLSTATE>). The shell's tree_order.

    A session holds root; call (refresh_rollup, rebase_rollup or create_rollup, each
    of which locks the tree root first) starts and waits for root; once the session
    sees it waiting (seen), it asks for sub. deadlock_timeout is 200 ms on both sides.
    """
    out = {"seen": "no"}

    def session():
        try:
            with psycopg.connect(dsn, options="-c deadlock_timeout=200ms") as conn:	# one transaction
                conn.execute(f"LOCK TABLE ONLY {root} IN SHARE UPDATE EXCLUSIVE MODE")
                for _ in range(200):
                    if conn.execute(f"SELECT 1 FROM pg_locks WHERE locktype = 'relation' AND relation = '{root}'::regclass"
                                    " AND NOT granted AND pid <> pg_backend_pid()").fetchone():
                        out["seen"] = "yes"
                        break
                    time.sleep(0.05)
                conn.execute(f"LOCK TABLE ONLY {sub} IN SHARE UPDATE EXCLUSIVE MODE")
                out["session"] = "granted"
                time.sleep(0.5)
                conn.commit()
        except psycopg.Error as exc:
            out["session"] = exc.sqlstate or "?"

    th = threading.Thread(target=session)
    th.start()
    time.sleep(0.3)
    try:
        with psycopg.connect(dsn, autocommit=True, options="-c deadlock_timeout=200ms") as conn:
            conn.execute(call)
        ref = "ok"
    except psycopg.Error as exc:
        ref = exc.sqlstate or "?"
    th.join(120)
    return f"seen:{out['seen']}", f"session:{out.get('session', 'still running after 120 s')}|call:{ref}"


def _crashes(cluster):
    """Backends terminated by a signal so far, from the server log."""
    return (cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")


def _held_by(dsn, sql):
    """-> the partitioned members of m this session holds SHARE UPDATE EXCLUSIVE on after SQL.

    The shell's held_by: SQL and the pg_locks read run in one transaction, which
    is then rolled back, so the reading is the function's own locks, untimed.
    """
    try:
        with psycopg.connect(dsn) as conn:	# not autocommit: one transaction
            conn.execute(sql)
            row = conn.execute(
                "SELECT coalesce(string_agg(l.relation::regclass::text, ','"
                " ORDER BY l.relation::regclass::text), '')"
                " FROM pg_locks l WHERE l.pid = pg_backend_pid() AND l.locktype = 'relation'"
                " AND l.mode = 'ShareUpdateExclusiveLock'"
                " AND l.relation IN (SELECT relid FROM pg_partition_tree('m') WHERE NOT isleaf)").fetchone()
            conn.rollback()
    except psycopg.Error as exc:
        return query_error(_message(exc))
    return row[0]


def _rolerr(dsn, role, sql):
    """-> SQLSTATE|hint:yes/no, or ok|<the value>. The shell's rolerr."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"SET ROLE {role}")
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return f"{exc.sqlstate or ''}|hint:{'yes' if exc.diag.message_hint else 'no'}"
    return f"ok|{'' if row is None or row[0] is None else row[0]}"


def _rolerrp(dsn, role, sql):
    """-> SQLSTATE|hint:yes/no|the partition the message names, or ok|<the value>. The shell's rolerrp."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(f"SET ROLE {role}")
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        m = re.match(r"permission denied for partition (\S+) of ", exc.diag.message_primary or "")
        return (f"{exc.sqlstate or ''}|hint:{'yes' if exc.diag.message_hint else 'no'}"
                f"|{m.group(1) if m else ''}")
    return f"ok|{'' if row is None or row[0] is None else row[0]}"


def _arms_line(dsn):
    """-> N from the refresh's DEBUG line 'refresh_rollup ...: N leaves with new row groups'."""
    lines = []
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.add_notice_handler(lambda d: lines.append(d.message_primary or ""))
            conn.execute("SET client_min_messages = debug1")
            conn.execute("SELECT pgcolumnar.refresh_rollup('big_daily')")
    except psycopg.Error as exc:
        return query_error(_message(exc))
    for line in lines:
        m = ARMS.search(line)
        if m:
            return int(m.group(1))
    return query_error(f"no 'leaves with new row groups' line among {lines!r}")


@pytest.fixture(scope="module")
def rp(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        r = {}
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")

        # ---- sources the rollup cannot track are refused up front ----------
        _run(dsn, "CREATE TABLE h (ts timestamptz, dev int, v bigint);"
                  " INSERT INTO h SELECT '2026-01-01'::timestamptz + g * interval '1 min', g % 3, g"
                  " FROM generate_series(1, 100) g;"
                  " CREATE TABLE ph (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);"
                  " CREATE TABLE ph_col PARTITION OF ph FOR VALUES FROM ('2026-01-01') TO ('2026-01-02')"
                  " USING pgcolumnar;"
                  " CREATE TABLE ph_heap PARTITION OF ph FOR VALUES FROM ('2026-01-02') TO ('2026-01-03')"
                  " USING heap;"
                  " INSERT INTO ph SELECT '2026-01-01'::timestamptz + g * interval '30 min', g % 3, g"
                  " FROM generate_series(0, 95) g;")
        r["ph leaves"] = (_value(dsn, "SELECT count(*) FROM (SELECT tableoid FROM ph GROUP BY 1"
                                      " HAVING count(*) > 0) s"), 2)
        r["heap refused"] = (_errparts(dsn, f"SELECT pgcolumnar.create_rollup('h_r', 'h', 'ts', '1 hour', {CR})"),
                             "0A000|hint:yes|inner-insert:no")
        r["ph refused"] = (_errparts(dsn, f"SELECT pgcolumnar.create_rollup('ph_r', 'ph', 'ts', '1 hour', {CR})"),
                           "0A000|hint:yes|inner-insert:no")
        r["ph names leaf"] = (_named(_errline(dsn, "SELECT pgcolumnar.create_rollup('ph_r', 'ph', 'ts',"
                                                   f" '1 hour', {CR})"), "ph_heap"), "ph_heap")
        r["nothing behind"] = (_value(dsn, "SELECT (SELECT count(*) FROM pgcolumnar.rollup)"
                                           " + (SELECT count(*) FROM pg_class WHERE relname IN"
                                           " ('h_r', 'h_r__partials', 'ph_r', 'ph_r__partials'))"), 0)

        # ---- a partitioned source with columnar leaves (#2112 points 1 and 2) ----
        _run(dsn, "CREATE TABLE m (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);"
                  " CREATE TABLE m_d1 PARTITION OF m FOR VALUES FROM ('2026-02-01') TO ('2026-02-02') USING pgcolumnar;"
                  " CREATE TABLE m_d2 PARTITION OF m FOR VALUES FROM ('2026-02-02') TO ('2026-02-03') USING pgcolumnar;"
                  " CREATE TABLE m_d3 PARTITION OF m FOR VALUES FROM ('2026-02-03') TO ('2026-02-04') USING pgcolumnar;")
        for leaf in ("m_d1", "m_d2", "m_d3"):
            _run(dsn, f"SELECT pgcolumnar.set_options('{leaf}', stripe_row_limit => 1000)")
        _mload(dsn, 0, 9999)
        r["multi group"] = (_value(dsn, "SELECT count(*) FROM (SELECT tableoid FROM m GROUP BY 1"
                                        " HAVING count(*) > 1000) s"), 3)
        r["collide"] = (_at_least_1(_value(
            dsn, "SELECT count(*) FROM (SELECT g.group_number FROM pgcolumnar.row_group g"
                 " WHERE g.storage_id IN (SELECT pgcolumnar.get_storage_id(l)"
                 " FROM unnest('{m_d1,m_d2,m_d3}'::regclass[]) l)"
                 " GROUP BY 1 HAVING count(*) = 3) s")), 1)

        r["create m"] = (_errparts(dsn, f"SELECT pgcolumnar.create_rollup('m_hourly', 'm', 'ts', '1 hour',"
                                        f" '{PORIGIN}', '{{dev}}', '{{count,sum,min,max}}', '{{*,v,v,v}}')"),
                         "ok")
        r["first refresh"] = (_refresh(dsn), 10000)
        r["first match"] = (_mmatch(dsn), _moracle(dsn))
        r["second refresh"] = (_refresh(dsn), 0)
        _mload(dsn, 10000, 12000)
        r["append refresh"] = (_refresh(dsn), 2001)
        r["append match"] = (_mmatch(dsn), _moracle(dsn))
        _run(dsn, "CREATE TABLE m_d4 PARTITION OF m FOR VALUES FROM ('2026-02-04') TO ('2026-02-05') USING pgcolumnar")
        _mload(dsn, 12960, 13680)
        r["d4 rows"] = (_value(dsn, "SELECT count(*) FROM m_d4"), 721)
        r["d4 refresh"] = (_refresh(dsn), 721)
        r["d4 match"] = (_mmatch(dsn), _moracle(dsn))
        _run(dsn, "DELETE FROM m_d2 WHERE dev = 3")
        # Every group of m_d2 holds dev = 3 rows, so every one changed, and its
        # hourly buckets lie inside m_d2's day: the refresh recomputes exactly
        # m_d2's live rows. The refresh runs first, then the count, as in the shell.
        got = _refresh(dsn)
        r["delete refresh"] = (got, _value(dsn, "SELECT count(*) FROM m_d2"))
        r["delete match"] = (_mmatch(dsn), _moracle(dsn))

        # ---- the partition tree changes (#2112 point 3) ----------------------
        _run(dsn, "CREATE TABLE m_d5 PARTITION OF m FOR VALUES FROM ('2026-02-05') TO ('2026-02-07')"
                  " PARTITION BY RANGE (ts);"
                  " CREATE TABLE m_d5a PARTITION OF m_d5 FOR VALUES FROM ('2026-02-05') TO ('2026-02-06') USING pgcolumnar;"
                  " CREATE TABLE m_d5b PARTITION OF m_d5 FOR VALUES FROM ('2026-02-06') TO ('2026-02-07') USING pgcolumnar;"
                  " CREATE TABLE m_def PARTITION OF m DEFAULT USING pgcolumnar;")
        _mload(dsn, 17280, 25919)
        _mload(dsn, 40000, 40100)
        r["sub rows"] = (_value(dsn, "SELECT (SELECT count(*) FROM m_d5a) + (SELECT count(*) FROM m_d5b)"
                                     " + (SELECT count(*) FROM m_def)"), 8741)
        r["sub refresh"] = (_refresh(dsn), 8741)
        r["sub match"] = (_mmatch(dsn), _moracle(dsn))

        d1 = _dayhash(dsn, "2026-02-01")
        _run(dsn, "ALTER TABLE m DETACH PARTITION m_d1")
        r["detach refresh"] = (_refresh(dsn), 0)
        r["detach history"] = (_dayhash(dsn, "2026-02-01"), d1)
        r["detach attached match"] = (_from_day(dsn, "SELECT * FROM m_hourly", "2026-02-02"),
                                      _from_day(dsn, MRECOMPUTE, "2026-02-02"))
        _run(dsn, "ALTER TABLE m ATTACH PARTITION m_d1 FOR VALUES FROM ('2026-02-01') TO ('2026-02-02')")
        r["reattach refused"] = (_refused(dsn, "rebase_rollup"), "55000|hint:yes|inner-insert:no|rebase_rollup")
        _run(dsn, "ALTER TABLE m DETACH PARTITION m_d1")

        d3 = _dayhash(dsn, "2026-02-03")
        _run(dsn, "DROP TABLE m_d3")
        r["drop refresh"] = (_refresh(dsn), 0)
        r["drop history"] = (_dayhash(dsn, "2026-02-03"), d3)

        s2 = _value(dsn, "SELECT pgcolumnar.get_storage_id('m_d2')")
        _run(dsn, "VACUUM FULL m_d2")
        r["new storage"] = ("new" if _value(dsn, "SELECT pgcolumnar.get_storage_id('m_d2')") != s2 else "same",
                            "new")
        r["rewrite refused"] = (_refused(dsn, "m_d2"), "55000|hint:yes|inner-insert:no|m_d2")
        _run(dsn, "SELECT pgcolumnar.rebase_rollup('m_hourly')")
        r["rebase refresh"] = (_refresh(dsn), 0)
        # m_d1 was retired above, and the rebase ran while it was out of the
        # tree: its buckets are still history (review of #2339, B3)
        _run(dsn, "ALTER TABLE m ATTACH PARTITION m_d1 FOR VALUES FROM ('2026-02-01') TO ('2026-02-02')")
        r["rebase reattach refused"] = (_refused(dsn, "m_d1"), "55000|hint:yes|inner-insert:no|m_d1")
        _run(dsn, "ALTER TABLE m DETACH PARTITION m_d1")

        _run(dsn, "CREATE TABLE m_heap (ts timestamptz NOT NULL, dev int, v bigint) USING heap;"
                  " ALTER TABLE m ATTACH PARTITION m_heap FOR VALUES FROM ('2026-02-20') TO ('2026-02-21');")
        r["heap attach refused"] = (_refused(dsn, "m_heap"), "0A000|hint:yes|inner-insert:no|m_heap")
        _run(dsn, "ALTER TABLE m DETACH PARTITION m_heap")

        pq = server_dir / "rp_direct.parquet"
        _run(dsn, "CREATE TABLE m_src (ts timestamptz NOT NULL, dev int, v bigint) USING pgcolumnar;"
                  " INSERT INTO m_src SELECT '2026-02-21'::timestamptz + g * interval '1 min', 1, g"
                  " FROM generate_series(1, 50) g;"
                  f" SELECT pgcolumnar.export_parquet('m_src', '{pq}');"
                  " CREATE SERVER rp_srv FOREIGN DATA WRAPPER pgcolumnar_parquet;"
                  " CREATE FOREIGN TABLE m_pq (ts timestamptz NOT NULL, dev int, v bigint) SERVER rp_srv"
                  f" OPTIONS (path '{pq}');"
                  " ALTER TABLE m ATTACH PARTITION m_pq FOR VALUES FROM ('2026-02-21') TO ('2026-02-22');")
        r["pq rows"] = (_value(dsn, "SELECT count(*) FROM m_pq"), 50)
        r["pq refused"] = (_refused(dsn, "m_pq"), "0A000|hint:yes|inner-insert:no|m_pq")
        _run(dsn, "ALTER TABLE m DETACH PARTITION m_pq")

        d4 = _dayhash(dsn, "2026-02-04")
        r["tier"] = (_value(dsn, f"SELECT pgcolumnar.tier_partition('m_d4', 'rp_srv',"
                                 f" '{server_dir / 'rp_d4.parquet'}')"), 721)
        r["tier refresh"] = (_refresh(dsn), 0)
        r["tier kept"] = (_dayhash(dsn, "2026-02-04"), d4)
        _mload(dsn, 30000, 30010)
        r["tier later"] = (_refresh(dsn), 11)

        # ---- partition DDL beside a refresh (#2112 point 1) ------------------
        _mload(dsn, 41000, 41100)
        r["paused drop"] = (_paused_refresh_beside(dsn, "m_hourly", "DROP TABLE m_d5b"), "ok|ok|waited")
        got = _refresh(dsn)
        kept = _value(dsn, "SELECT count(*) FROM m_hourly WHERE bucket >= '2026-02-06' AND bucket < '2026-02-07'")
        r["after paused drop"] = (f"{got}|{kept}", "0|120")

        # ---- a sub-partitioned partition beside a refresh (review of #2339, B2)
        r["m_d5 partitioned"] = (_text(dsn, "SELECT (NOT isleaf)::text FROM pg_partition_tree('m')"
                                            " WHERE relid = 'm_d5'::regclass"), "true")
        r["refresh holds"] = (_held_by(dsn, "SELECT pgcolumnar.refresh_rollup('m_hourly')"), "m,m_d5")
        r["rebase holds"] = (_held_by(dsn, "SELECT pgcolumnar.rebase_rollup('m_hourly')"), "m,m_d5")
        # the paused refresh sleeps only with rows to fold: append to the default
        # partition, outside m_d5, before each arm
        _run(dsn, "CREATE TABLE m_d5c (ts timestamptz NOT NULL, dev int, v bigint) USING pgcolumnar;"
                  " INSERT INTO m_d5c SELECT '2026-02-06'::timestamptz + g * interval '1 min', g % 5, g"
                  " FROM generate_series(0, 59) g;")
        _mload(dsn, 41200, 41210)
        r["paused sub attach"] = (_paused_refresh_beside(
            dsn, "m_hourly",
            "ALTER TABLE m_d5 ATTACH PARTITION m_d5c FOR VALUES FROM ('2026-02-06') TO ('2026-02-07')"),
            "ok|ok|waited")
        r["after paused sub attach"] = (_refresh(dsn), 60)
        d6 = _dayhash(dsn, "2026-02-06")
        _mload(dsn, 41300, 41310)
        r["paused sub detach"] = (_paused_refresh_beside(
            dsn, "m_hourly", "ALTER TABLE m_d5 DETACH PARTITION m_d5c CONCURRENTLY"), "ok|ok|waited")
        got = _refresh(dsn)
        r["after paused sub detach"] = (f"{got}|{_dayhash(dsn, '2026-02-06')}", f"0|{d6}")
        # a member attached under m_d5 while the refresh waits for m_d5's lock is
        # not in the list the refresh started from: it must list the tree again
        _run(dsn, "CREATE TABLE m_d5x (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts)")

        def attach_and_hold():
            with psycopg.connect(dsn) as conn:	# one transaction, held open 2 s
                conn.execute("ALTER TABLE m_d5 ATTACH PARTITION m_d5x"
                             " FOR VALUES FROM ('2026-02-06') TO ('2026-02-07')")
                conn.execute("SELECT pg_sleep(2)")
                conn.commit()

        th = threading.Thread(target=attach_and_hold)
        th.start()
        time.sleep(0.7)
        t0 = time.monotonic()
        relisted = _held_by(dsn, "SELECT pgcolumnar.refresh_rollup('m_hourly')")
        ms = int((time.monotonic() - t0) * 1000)
        th.join(120)
        r["relist waited"] = ("waited" if ms >= 900 else f"did not wait ({ms} ms)", "waited")
        r["relist locked"] = (relisted, "m,m_d5,m_d5x")
        _run(dsn, "ALTER TABLE m_d5 DETACH PARTITION m_d5x")
        # rebase_rollup lists the tree again the same way (review of #2339, B8)
        th = threading.Thread(target=attach_and_hold)
        th.start()
        time.sleep(0.7)
        t0 = time.monotonic()
        relisted = _held_by(dsn, "SELECT pgcolumnar.rebase_rollup('m_hourly')")
        ms = int((time.monotonic() - t0) * 1000)
        th.join(120)
        r["rebase relist waited"] = ("waited" if ms >= 900 else f"did not wait ({ms} ms)", "waited")
        r["rebase relist locked"] = (relisted, "m,m_d5,m_d5x")
        _run(dsn, "ALTER TABLE m_d5 DETACH PARTITION m_d5x")

        # two refreshes over overlapping trees: m_hourly over m, and a second
        # rollup over the sub-tree m_d5; whichever comes second waits
        _run(dsn, f"SELECT pgcolumnar.create_rollup('m5_hourly', 'm_d5', 'ts', '1 hour', '{PORIGIN}', '{{dev}}',"
                  " '{count}', '{*}')")
        r["m5 premise"] = (_at_least_1(_refresh(dsn, "m5_hourly")), 1)
        c0 = _crashes(pgc_cluster)
        _mload(dsn, 17300, 17305)
        r["overlap m first"] = (_paused_refresh_beside(dsn, "m_hourly", "SELECT pgcolumnar.refresh_rollup('m5_hourly')"),
                                "ok|ok|waited")
        _mload(dsn, 17306, 17310)
        r["overlap m5 first"] = (_paused_refresh_beside(dsn, "m5_hourly", "SELECT pgcolumnar.refresh_rollup('m_hourly')"),
                                 "ok|ok|waited")
        r["overlap crashes"] = (_crashes(pgc_cluster) - c0, 0)

        # ---- what the tree lock leaves open, and the order it takes (B4) -------
        r["m_d2 leaf"] = (_text(dsn, "SELECT CASE WHEN isleaf THEN 't' ELSE 'f' END FROM pg_partition_tree('m') WHERE relid = 'm_d2'::regclass"), "t")
        _mload(dsn, 17311, 17315)
        held, vac, ref = _vacuum_beside_paused(dsn)
        r["paused holds"] = (held, "m,m_d5")
        r["leaf vacuum"] = (vac, "ok")
        r["paused beside vacuum"] = (ref, "0")
        seen, order = _tree_order(dsn, "m", "m_d5", "SELECT pgcolumnar.refresh_rollup('m_hourly')")
        r["tree order seen"] = (seen, "seen:yes")
        r["tree order"] = (order, "session:granted|call:ok")
        # B5: a partitioned member older than its parent, as staging then ATTACH makes it;
        # B7: and named to sort before it, so neither OIDs nor names give root first
        _run(dsn, "CREATE TABLE n_old (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);"
                  " CREATE TABLE n_old1 PARTITION OF n_old FOR VALUES FROM ('2026-02-01') TO ('2026-02-03') USING pgcolumnar;"
                  " CREATE TABLE o (ts timestamptz NOT NULL, dev int, v bigint) PARTITION BY RANGE (ts);"
                  " ALTER TABLE o ATTACH PARTITION n_old FOR VALUES FROM ('2026-02-01') TO ('2026-02-03');"
                  f" INSERT INTO o SELECT '{PORIGIN}'::timestamptz + g * interval '20 s', g % 5, g FROM generate_series(0, 999) g;")
        _run(dsn, f"SELECT pgcolumnar.create_rollup('o_hourly', 'o', 'ts', '1 hour', '{PORIGIN}', '{{dev}}', '{{count}}', '{{*}}');")
        _run(dsn, f"INSERT INTO o SELECT '{PORIGIN}'::timestamptz + g * interval '20 s', g % 5, g FROM generate_series(1000, 1099) g;")
        r["old member"] = (_text(dsn, "SELECT CASE WHEN 'n_old'::regclass::oid < 'o'::regclass::oid"
                                      " AND 'n_old'::regclass::text < 'o'::regclass::text AND (SELECT parentrelid"
                                      " FROM pg_partition_tree('o') WHERE relid = 'n_old'::regclass) = 'o'::regclass"
                                      " THEN 't' ELSE 'f' END"), "t")
        seen, order = _tree_order(dsn, "o", "n_old", "SELECT pgcolumnar.refresh_rollup('o_hourly')")
        r["old tree order seen"] = (seen, "seen:yes")
        r["old tree order"] = (order, "session:granted|call:ok")
        # B6: rebase_rollup and create_rollup each carry their own copy of the lock loop
        seen, order = _tree_order(dsn, "o", "n_old", "SELECT pgcolumnar.rebase_rollup('o_hourly')")
        r["rebase tree order seen"] = (seen, "seen:yes")
        r["rebase tree order"] = (order, "session:granted|call:ok")
        seen, order = _tree_order(dsn, "o", "n_old", "SELECT pgcolumnar.create_rollup('o2_hourly', 'o', 'ts', '1 hour', "
                                                     f"'{PORIGIN}', '{{dev}}', '{{count}}', '{{*}}')")
        r["create tree order seen"] = (seen, "seen:yes")
        r["create tree order"] = (order, "session:granted|call:ok")

        # ---- a source of 500 partitions (#2112 point 2) ----------------------
        _run(dsn, "CREATE TABLE big (ts timestamptz NOT NULL, v bigint) PARTITION BY RANGE (ts);"
                  " DO $$ BEGIN FOR i IN 0 .. 499 LOOP"
                  "   EXECUTE format('CREATE TABLE big_%s PARTITION OF big FOR VALUES FROM (%L) TO (%L)"
                  " USING pgcolumnar', i,"
                  "                  '2025-01-01'::timestamptz + i * interval '1 day',"
                  " '2025-01-01'::timestamptz + (i + 1) * interval '1 day');"
                  " END LOOP; END $$;"
                  " INSERT INTO big SELECT '2025-01-01'::timestamptz + i * interval '1 day' + interval '1 hour', i"
                  " FROM generate_series(0, 499) i;")
        # apart from the tables, as the shell does: the premise holds without the feature
        _run(dsn, "SELECT pgcolumnar.create_rollup('big_daily', 'big', 'ts', '1 day', '2025-01-01 00:00:00+00',"
                  " '{}', '{count,sum}', '{*,v}');")
        r["big leaves"] = (_value(dsn, "SELECT count(*) FROM pg_partition_tree('big') WHERE isleaf"), 500)
        r["big first"] = (_refresh(dsn, "big_daily"), 500)
        _run(dsn, "INSERT INTO big VALUES ('2025-03-01 05:00+00', 1), ('2025-09-01 05:00+00', 2)")
        r["big arms"] = (_arms_line(dsn), 2)
        r["big match"] = (
            _text(dsn, "SELECT md5(string_agg(bucket || ':' || count || ':' || sum_v, ',' ORDER BY bucket))"
                       " FROM big_daily"),
            _text(dsn, "SELECT md5(string_agg(b || ':' || c || ':' || s, ',' ORDER BY b)) FROM"
                       " (SELECT date_bin('1 day', ts, '2025-01-01 00:00:00+00') b, count(*) c,"
                       " sum(v)::numeric s FROM big GROUP BY 1) x"))

        # An ATTACH to a source with no default partition touches no leaf the
        # refresh reads, so only the refresh's own lock on the parent makes it wait.
        _run(dsn, "CREATE TABLE big_new (ts timestamptz NOT NULL, v bigint) USING pgcolumnar;"
                  " INSERT INTO big_new SELECT '2026-06-01'::timestamptz + g * interval '1 hour', g"
                  " FROM generate_series(0, 9) g;"
                  " INSERT INTO big VALUES ('2025-04-01 05:00+00', 3);")
        r["paused attach"] = (_paused_refresh_beside(
            dsn, "big_daily",
            "ALTER TABLE big ATTACH PARTITION big_new FOR VALUES FROM ('2026-06-01') TO ('2026-06-02')"),
            "ok|ok|waited")
        r["after paused attach"] = (_refresh(dsn, "big_daily"), 10)

        # who may list a source's leaves: the bar rollup_source_groups carries
        for role in ("rpl_a", "rpl_b"):	# cluster-wide: a rerun finds them
            _run(dsn, f"DO $$ BEGIN CREATE ROLE {role}; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        _run(dsn, "GRANT USAGE, CREATE ON SCHEMA public TO rpl_a, rpl_b;"
                  " GRANT USAGE ON SCHEMA pgcolumnar TO rpl_a, rpl_b;")

        def lrole(role, sql):
            with psycopg.connect(dsn, autocommit=True) as c:
                c.execute(f"SET ROLE {role}")
                try:
                    row = c.execute(sql.encode()).fetchone() if sql.lstrip().upper().startswith("SELECT") \
                        else (c.execute(sql.encode()), None)[1]
                    return "" if row is None else row[0]
                except psycopg.Error as e:
                    return e.sqlstate or "?"
        lrole("rpl_a", "CREATE TABLE lp (ts timestamptz NOT NULL, v int) PARTITION BY RANGE (ts);"
                       " CREATE TABLE lp_1 PARTITION OF lp FOR VALUES FROM ('2026-01-01') TO ('2026-01-02')"
                       " USING pgcolumnar;")
        r["leaves owner"] = (lrole("rpl_a", "SELECT count(*) FROM pgcolumnar.rollup_source_leaves('lp')"), 1)
        r["leaves other"] = (str(lrole("rpl_b", "SELECT count(*) FROM pgcolumnar.rollup_source_leaves('public.lp')")),
                             "42501")

        # who may create a partitioned rollup (review of #2339, point 1): a
        # refresh locks the partition set, which SELECT alone does not allow
        lrole("rpl_a", "INSERT INTO lp SELECT '2026-01-01'::timestamptz + g * interval '1 min', g"
                       " FROM generate_series(0, 59) g;"
                       " CREATE TABLE ls (ts timestamptz NOT NULL, v int) USING pgcolumnar;"
                       " INSERT INTO ls SELECT '2026-01-01'::timestamptz + g * interval '1 min', g"
                       " FROM generate_series(0, 59) g;"
                       " GRANT SELECT ON lp, lp_1, ls TO rpl_b;")
        _rolerr(dsn, "rpl_b", "SELECT pgcolumnar.create_rollup('ls_r', 'public.ls', 'ts', '1 hour',"
                              " '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')")
        r["select single"] = (_rolerr(dsn, "rpl_b", "SELECT pgcolumnar.refresh_rollup('ls_r')"), "ok|60")
        r["select partitioned refused"] = (
            _rolerr(dsn, "rpl_b", "SELECT pgcolumnar.create_rollup('lp_r', 'public.lp', 'ts', '1 hour',"
                                  " '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')"), "42501|hint:yes")
        r["refused partitioned nothing"] = (
            _value(dsn, "SELECT (SELECT count(*) FROM pgcolumnar.rollup WHERE rollup::text LIKE '%lp_r%')"
                        " + (SELECT count(*) FROM pg_class WHERE relname IN ('lp_r', 'lp_r__partials'))"), 0)
        lrole("rpl_a", "SELECT pgcolumnar.create_rollup('lp_r', 'public.lp', 'ts', '1 hour',"
                       " '2026-01-01 00:00:00+00', '{}', '{count}', '{*}')")
        r["owner partitioned"] = (lrole("rpl_a", "SELECT pgcolumnar.refresh_rollup('lp_r')"), 60)
        # a refresh also reads each partition's row groups, which takes SELECT on
        # the partition itself; a column grant is not enough (review of #2339, B9)
        for role in ("rpl_c", "rpl_d"):
            _run(dsn, f"DO $$ BEGIN CREATE ROLE {role}; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        _run(dsn, "GRANT USAGE, CREATE ON SCHEMA public TO rpl_c, rpl_d;"
                  " GRANT USAGE ON SCHEMA pgcolumnar TO rpl_c, rpl_d;")
        lrole("rpl_a", "GRANT SELECT, UPDATE ON lp TO rpl_c, rpl_d; GRANT SELECT (ts) ON lp_1 TO rpl_d;")
        mk = ("SELECT pgcolumnar.create_rollup('{0}', 'public.lp', 'ts', '1 hour',"
              " '2026-01-01 00:00:00+00', '{{}}', '{{count}}', '{{*}}')")
        r["no leaf select refused"] = (_rolerr(dsn, "rpl_c", mk.format("lc_r")), "42501|hint:yes")
        lrole("rpl_a", "GRANT SELECT ON lp_1 TO rpl_c;")
        _rolerr(dsn, "rpl_c", mk.format("lc_r"))
        r["leaf select refreshes"] = (_rolerr(dsn, "rpl_c", "SELECT pgcolumnar.refresh_rollup('lc_r')"), "ok|60")
        r["leaf column select refused"] = (_rolerr(dsn, "rpl_d", mk.format("ld_r")), "42501|hint:yes")
        # every partition, at every level (review of #2339, B10): lq has two, the
        # second a partitioned table holding lq_2a, the one partition without SELECT
        for role in ("rpl_e", "rpl_f"):
            _run(dsn, f"DO $$ BEGIN CREATE ROLE {role}; EXCEPTION WHEN duplicate_object THEN NULL; END $$")
        _run(dsn, "GRANT USAGE, CREATE ON SCHEMA public TO rpl_e; GRANT USAGE ON SCHEMA pgcolumnar TO rpl_e;")
        lrole("rpl_a", "CREATE TABLE lq (ts timestamptz NOT NULL, v int) PARTITION BY RANGE (ts);"
                       " CREATE TABLE lq_1 PARTITION OF lq FOR VALUES FROM ('2026-01-01') TO ('2026-01-02')"
                       " USING pgcolumnar;"
                       " CREATE TABLE lq_2 PARTITION OF lq FOR VALUES FROM ('2026-01-02') TO ('2026-01-03')"
                       " PARTITION BY RANGE (ts);"
                       " CREATE TABLE lq_2a PARTITION OF lq_2 FOR VALUES FROM ('2026-01-02') TO ('2026-01-03')"
                       " USING pgcolumnar;"
                       " INSERT INTO lq SELECT '2026-01-01'::timestamptz + g * interval '1 min', g"
                       " FROM generate_series(0, 29) g;"
                       " INSERT INTO lq SELECT '2026-01-02'::timestamptz + g * interval '1 min', g"
                       " FROM generate_series(0, 29) g;"
                       " GRANT SELECT, UPDATE ON lq, lq_2 TO rpl_e; GRANT SELECT ON lq_1 TO rpl_e;")
        lq = ("SELECT pgcolumnar.create_rollup('{0}', 'public.lq', 'ts', '1 hour',"
              " '2026-01-01 00:00:00+00', '{{}}', '{{count}}', '{{*}}')")
        shape = _value(dsn, "SELECT string_agg(t.relid::regclass || ':' || t.level || ':' ||"
                            " (SELECT count(*) FROM pgcolumnar.rollup_source_leaves('lq') l WHERE l.leaf = t.relid),"
                            " ',' ORDER BY t.relid::regclass::text) FROM pg_partition_tree('lq') t WHERE t.isleaf")
        rows = _value(dsn, "SELECT (SELECT count(*) FROM lq_1) || ',' || (SELECT count(*) FROM lq_2a)")
        r["lq shape"] = (f"{shape}|{rows}", "lq_1:1:1,lq_2a:2:1|30,30")
        r["deep leaf refused"] = (_rolerrp(dsn, "rpl_e", lq.format("le_r")), "42501|hint:yes|public.lq_2a")
        lrole("rpl_a", "GRANT SELECT ON lq_2a TO rpl_e;")
        _rolerrp(dsn, "rpl_e", lq.format("le_r"))
        r["deep leaf granted"] = (_rolerrp(dsn, "rpl_e", "SELECT pgcolumnar.refresh_rollup('le_r')"), "ok|60")
        _run(dsn, "ALTER TABLE lq_2a OWNER TO rpl_f;")
        r["owner deep leaf refused"] = (_rolerrp(dsn, "rpl_a", lq.format("lo_r")), "42501|hint:yes|public.lq_2a")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


# ---- sources the rollup cannot track are refused up front ----------------
def test_the_heap_leaf_source_has_two_leaves_holding_rows(rp, expect):
    expect.num(*rp["ph leaves"], "premise: the heap-leaf source has a columnar leaf and a heap leaf, each holding rows")


def test_a_heap_source_is_refused_up_front(rp, expect):
    expect.text(*rp["heap refused"], "a heap source is refused up front: 0A000, a hint, and not from the catalog insert")


def test_a_partitioned_source_with_a_heap_leaf_is_refused_up_front(rp, expect):
    expect.text(*rp["ph refused"],
                "a partitioned source with a heap leaf is refused up front: 0A000, a hint, and not from the catalog insert")


def test_the_refusal_names_the_heap_leaf(rp, expect):
    expect.text(*rp["ph names leaf"], "and the refusal names the heap leaf")


def test_a_refused_source_leaves_no_rollup_behind(rp, expect):
    expect.num(*rp["nothing behind"], "a refused source leaves no rollup behind: no catalog row, no view, no partials table")


# ---- a partitioned source with columnar leaves ---------------------------
def test_every_leaf_holds_more_than_one_row_group(rp, expect):
    expect.num(*rp["multi group"], "premise: every leaf holds rows in more than one row group")


def test_the_leaves_row_group_numbers_collide(rp, expect):
    expect.num(*rp["collide"], "premise: the leaves' row group numbers collide")


def test_create_rollup_accepts_a_partitioned_table(rp, expect):
    expect.text(*rp["create m"], "create_rollup accepts a partitioned table whose partitions are columnar")


def test_the_first_refresh_folds_every_row_of_every_leaf(rp, expect):
    expect.num(*rp["first refresh"], "the first refresh of the partitioned rollup folds every row of every leaf")


def test_the_partitioned_rollup_equals_a_recompute(rp, expect):
    expect.text(*rp["first match"], "and the partitioned rollup equals a full recompute over the parent")


def test_a_second_refresh_folds_nothing(rp, expect):
    expect.num(*rp["second refresh"], "a second refresh with nothing new folds nothing")


def test_a_refresh_after_appends_folds_the_appended_rows(rp, expect):
    expect.num(*rp["append refresh"], "a refresh after appends to the old leaves folds exactly the appended rows")


def test_after_appends_the_rollup_equals_a_recompute(rp, expect):
    expect.text(*rp["append match"], "and the partitioned rollup still equals a full recompute")


def test_the_new_partition_holds_its_rows(rp, expect):
    expect.num(*rp["d4 rows"], "premise: the partition created after the rollup holds the 721 new rows")


def test_a_refresh_folds_a_new_partition(rp, expect):
    expect.num(*rp["d4 refresh"], "a refresh folds the rows of a partition created after the rollup")


def test_with_the_new_partition_the_rollup_equals_a_recompute(rp, expect):
    expect.text(*rp["d4 match"], "and the rollup with the new partition equals a full recompute")


def test_deletes_in_one_leaf_recompute_only_that_leaf(rp, expect):
    expect.num(*rp["delete refresh"],
               "after deletes in one leaf, a refresh recomputes that leaf's rows and no other leaf's")


def test_after_deletes_the_rollup_equals_a_recompute(rp, expect):
    expect.text(*rp["delete match"], "after deletes in one leaf, a refresh brings the rollup back to a full recompute")


# ---- the partition tree changes ------------------------------------------
def test_sub_partitions_and_the_default_hold_rows(rp, expect):
    expect.num(*rp["sub rows"], "premise: both sub-partitions and the default partition hold rows")


def test_a_refresh_folds_sub_partitions_and_the_default(rp, expect):
    expect.num(*rp["sub refresh"],
               "a refresh folds the rows of a sub-partitioned partition's leaves and of the default partition")


def test_with_sub_partitions_the_rollup_equals_a_recompute(rp, expect):
    expect.text(*rp["sub match"], "and with sub-partitions and a default partition the rollup equals a full recompute")


def test_after_a_detach_a_refresh_recomputes_nothing(rp, expect):
    expect.num(*rp["detach refresh"], "after a partition is detached, a refresh recomputes nothing")


def test_the_detached_days_buckets_are_kept(rp, expect):
    expect.text(*rp["detach history"], "and the detached day's buckets are kept as history")


def test_the_days_still_attached_equal_a_recompute(rp, expect):
    expect.text(*rp["detach attached match"], "and the days still attached equal a recompute")


def test_reattaching_a_history_partition_is_refused(rp, expect):
    expect.text(*rp["reattach refused"],
                "re-attaching a partition whose buckets are history is refused, with the rebase hint")


def test_after_a_drop_a_refresh_recomputes_nothing(rp, expect):
    expect.num(*rp["drop refresh"], "after a partition is dropped, a refresh recomputes nothing")


def test_the_dropped_days_buckets_are_kept(rp, expect):
    expect.text(*rp["drop history"], "and the dropped day's buckets are kept as history")


def test_vacuum_full_gives_a_new_storage_id(rp, expect):
    expect.text(*rp["new storage"], "premise: VACUUM FULL gives the partition a new storage id")


def test_a_refresh_after_a_rewrite_is_refused(rp, expect):
    expect.text(*rp["rewrite refused"], "a refresh after a partition was rewritten is refused, naming the partition")


def test_after_rebase_a_refresh_folds_nothing(rp, expect):
    expect.num(*rp["rebase refresh"], "and after rebase_rollup a refresh folds nothing")


def test_after_rebase_a_history_partition_reattached_is_still_refused(rp, expect):
    expect.text(*rp["rebase reattach refused"],
                "after rebase_rollup, re-attaching a partition whose buckets are history is still refused, naming it")


def test_a_refresh_after_a_heap_attach_is_refused(rp, expect):
    expect.text(*rp["heap attach refused"], "a refresh after a heap partition is attached is refused, naming it")


def test_the_direct_parquet_partition_holds_rows(rp, expect):
    expect.num(*rp["pq rows"], "premise: the Parquet partition attached directly holds rows")


def test_a_refresh_after_an_untracked_parquet_attach_is_refused(rp, expect):
    expect.text(*rp["pq refused"],
                "a refresh after a Parquet partition the rollup never tracked is attached is refused, naming it")


def test_tier_partition_moves_a_tracked_partition(rp, expect):
    expect.num(*rp["tier"], "premise: tier_partition moves a tracked partition to Parquet")


def test_after_tiering_a_refresh_recomputes_nothing(rp, expect):
    expect.num(*rp["tier refresh"], "after a tracked partition is tiered to Parquet, a refresh recomputes nothing")


def test_the_tiered_days_buckets_are_kept(rp, expect):
    expect.text(*rp["tier kept"], "and the tiered day's buckets are kept")


def test_a_later_append_still_folds(rp, expect):
    expect.num(*rp["tier later"], "and a later append to another partition still folds")


# ---- partition DDL beside a refresh --------------------------------------
def test_a_drop_during_a_paused_refresh_waits(rp, expect):
    expect.text(*rp["paused drop"],
                "a DROP of a tracked partition during a paused refresh waits for it, and neither deadlocks")


def test_the_next_refresh_keeps_the_dropped_partitions_buckets(rp, expect):
    expect.text(*rp["after paused drop"],
                "and the next refresh keeps the dropped partition's buckets, recomputing nothing")


# ---- a sub-partitioned partition beside a refresh -------------------------
def test_m_d5_is_a_partitioned_member(rp, expect):
    expect.text(*rp["m_d5 partitioned"], "premise: m_d5 is a partitioned member of the source, not a leaf")


def test_a_refresh_holds_every_partitioned_member(rp, expect):
    expect.text(*rp["refresh holds"],
                "a refresh holds every partitioned member of its source until commit, the sub-partitioned one too")


def test_rebase_holds_every_partitioned_member(rp, expect):
    expect.text(*rp["rebase holds"], "and so does rebase_rollup")


def test_an_attach_into_a_sub_partition_during_a_paused_refresh_waits(rp, expect):
    expect.text(*rp["paused sub attach"],
                "an ATTACH into a sub-partitioned partition during a paused refresh waits for it, "
                "and neither deadlocks")


def test_the_next_refresh_folds_the_partition_attached_one_level_down(rp, expect):
    expect.num(*rp["after paused sub attach"],
               "and the next refresh folds the rows of the partition attached one level down")


def test_a_detach_concurrently_out_of_a_sub_partition_during_a_paused_refresh_waits(rp, expect):
    expect.text(*rp["paused sub detach"],
                "a DETACH CONCURRENTLY out of a sub-partitioned partition during a paused refresh waits for it, "
                "and neither deadlocks")


def test_the_next_refresh_keeps_the_sub_detached_buckets(rp, expect):
    expect.text(*rp["after paused sub detach"],
                "and the next refresh keeps its buckets as history, recomputing nothing")


def test_a_refresh_waits_for_an_attach_under_m_d5(rp, expect):
    expect.text(*rp["relist waited"], "a refresh waits for an ATTACH under m_d5 that took m_d5's lock first")


def test_a_member_attached_while_the_refresh_waits_is_locked_too(rp, expect):
    expect.text(*rp["relist locked"],
                "a partitioned partition attached under a parent while the refresh waits for that parent "
                "is locked too")


def test_rebase_waits_for_an_attach_under_m_d5(rp, expect):
    expect.text(*rp["rebase relist waited"], "rebase_rollup waits for an ATTACH under m_d5 that took m_d5's lock first")


def test_a_member_attached_while_rebase_waits_is_locked_too(rp, expect):
    expect.text(*rp["rebase relist locked"],
                "a partitioned partition attached under a parent while rebase_rollup waits for that parent "
                "is locked too")


def test_a_second_rollup_over_the_sub_tree_folds(rp, expect):
    expect.num(*rp["m5 premise"], "premise: a second rollup, over the sub-tree m_d5, folds its leaf's rows")


def test_overlapping_refreshes_m_first(rp, expect):
    expect.text(*rp["overlap m first"],
                "a paused refresh over m and a refresh over its sub-tree m_d5 beside it: the second waits, "
                "and neither deadlocks")


def test_overlapping_refreshes_m5_first(rp, expect):
    expect.text(*rp["overlap m5 first"],
                "and the other way round: a paused refresh over m_d5 and a refresh over m beside it")


def test_no_backend_crashed_in_the_overlapping_refreshes(rp, expect):
    expect.num(*rp["overlap crashes"],
               "and no backend was terminated by a signal during the overlapping refreshes")


# ---- what the tree lock leaves open, and the order it takes (review of #2339, B4)
def test_m_d2_is_a_leaf(rp, expect):
    expect.text(*rp["m_d2 leaf"], "premise: m_d2 is a leaf of m")


def test_the_paused_refresh_holds_the_partitioned_members(rp, expect):
    expect.text(*rp["paused holds"], "the paused refresh holds the partitioned members of m and no leaf")


def test_a_leaf_vacuum_runs_beside_a_paused_refresh(rp, expect):
    expect.text(*rp["leaf vacuum"], "a VACUUM of a leaf during a paused refresh runs at once (no lock_timeout, 55P03)")


def test_the_paused_refresh_beside_the_vacuum_succeeds(rp, expect):
    expect.text(*rp["paused beside vacuum"], "and the paused refresh beside it succeeds")


def test_root_first_order_does_not_deadlock(rp, expect):
    expect.text(*rp["tree order"],
                "a session holding m, then asking for m_d5 while a refresh waits for m, gets it, "
                "and neither deadlocks (40P01)")


def test_the_session_saw_the_refresh_waiting_for_m(rp, expect):
    expect.text(*rp["tree order seen"],
                "premise: the session holding m saw the refresh waiting for m before it asked for m_d5")


def test_n_old_is_older_than_its_parent_and_sorts_first(rp, expect):
    expect.text(*rp["old member"],
                "premise: n_old, a partitioned member of o, is older than o (a lower OID) and its name sorts before o's, "
                "as a table staged and then attached may")


def test_the_session_saw_the_refresh_waiting_for_o(rp, expect):
    expect.text(*rp["old tree order seen"],
                "premise: the session holding o saw the refresh waiting for o before it asked for n_old")


def test_root_first_order_holds_for_a_member_older_than_its_parent(rp, expect):
    expect.text(*rp["old tree order"],
                "a session holding o, then asking for n_old, a member older than o whose name sorts first, while a refresh "
                "waits for o, gets it, and neither deadlocks (40P01)")


def test_the_session_saw_rebase_rollup_waiting_for_o(rp, expect):
    expect.text(*rp["rebase tree order seen"],
                "premise: the session holding o saw rebase_rollup waiting for o before it asked for n_old")


def test_root_first_order_holds_for_rebase_rollup(rp, expect):
    expect.text(*rp["rebase tree order"],
                "a session holding o, then asking for n_old while rebase_rollup waits for o, gets it, and neither deadlocks (40P01)")


def test_the_session_saw_create_rollup_waiting_for_o(rp, expect):
    expect.text(*rp["create tree order seen"],
                "premise: the session holding o saw create_rollup waiting for o before it asked for n_old")


def test_root_first_order_holds_for_create_rollup(rp, expect):
    expect.text(*rp["create tree order"],
                "a session holding o, then asking for n_old while create_rollup of a second rollup over o waits for o, gets it, "
                "and neither deadlocks (40P01)")


# ---- a source of 500 partitions ------------------------------------------
def test_the_big_source_has_500_leaves(rp, expect):
    expect.num(*rp["big leaves"], "premise: the 500-partition source has 500 columnar leaves")


def test_the_first_big_refresh_folds_a_row_from_every_leaf(rp, expect):
    expect.num(*rp["big first"], "the first refresh of the 500-partition rollup folds a row from every leaf")


def test_a_refresh_reads_only_the_leaves_with_new_rows(rp, expect):
    expect.num(*rp["big arms"], "with new rows in 2 of 500 partitions, a refresh reads 2 leaves, not 500")


def test_the_big_rollup_equals_a_recompute(rp, expect):
    expect.text(*rp["big match"], "and the 500-partition rollup equals a full recompute")


def test_an_attach_during_a_paused_refresh_waits(rp, expect):
    expect.text(*rp["paused attach"],
                "an ATTACH to a source with no default partition, during a paused refresh, waits for it, "
                "and neither deadlocks")


def test_the_next_refresh_folds_the_attached_partition(rp, expect):
    expect.num(*rp["after paused attach"], "and the next refresh folds the attached partition's rows")


def test_the_owner_can_list_the_leaves(rp, expect):
    expect.num(*rp["leaves owner"], "the source's owner, not a superuser, can list its leaves")


def test_another_role_cannot_list_the_leaves(rp, expect):
    expect.text(*rp["leaves other"], "another role cannot list them through rollup_source_leaves (42501)")


# ---- who may create a partitioned rollup ----------------------------------
def test_a_select_only_role_rolls_up_a_single_table(rp, expect):
    expect.text(*rp["select single"],
                "a role that may only SELECT a columnar table creates and refreshes a rollup over it")


def test_a_select_only_role_is_refused_a_partitioned_rollup(rp, expect):
    expect.text(*rp["select partitioned refused"],
                "a role that may only SELECT a partitioned source is refused by create_rollup up front "
                "(42501, with a hint)")


def test_the_refused_partitioned_rollup_leaves_nothing(rp, expect):
    expect.num(*rp["refused partitioned nothing"], "and the refused partitioned rollup leaves nothing behind")


def test_the_owner_rolls_up_the_partitioned_source(rp, expect):
    expect.num(*rp["owner partitioned"], "and the source's owner creates and refreshes it")


def test_a_role_without_select_on_the_partition_is_refused(rp, expect):
    expect.text(*rp["no leaf select refused"],
                "a role with SELECT and UPDATE on a partitioned source but no SELECT on its partition is refused "
                "by create_rollup up front (42501, with a hint)")


def test_select_on_the_partition_lets_it_refresh(rp, expect):
    expect.text(*rp["leaf select refreshes"],
                "and once granted SELECT on the partition it creates and refreshes the rollup")


def test_select_on_the_columns_read_alone_is_refused(rp, expect):
    expect.text(*rp["leaf column select refused"],
                "a role granted SELECT only on the partition's column the rollup reads is refused up front too: "
                "a refresh reads the partition's row groups, which takes SELECT on the table (42501, with a hint)")


def test_lq_has_two_partitions_one_level_down(rp, expect):
    expect.text(*rp["lq shape"], "premise: lq has two partitions, the second one level down, each holding rows")


def test_a_role_without_select_on_a_deeper_partition_is_refused_up_front(rp, expect):
    expect.text(*rp["deep leaf refused"],
                "a role with every grant but SELECT on the source's later partition one level down is refused by "
                "create_rollup up front, naming that partition (42501, with a hint)")


def test_once_granted_select_on_the_deeper_partition_it_refreshes(rp, expect):
    expect.text(*rp["deep leaf granted"],
                "and once granted SELECT on that partition too it creates and refreshes the rollup")


def test_the_owner_is_refused_when_another_owns_the_deeper_partition(rp, expect):
    expect.text(*rp["owner deep leaf refused"],
                "the source's owner is refused up front too when another role owns that partition and grants it "
                "no SELECT (42501, with a hint)")
