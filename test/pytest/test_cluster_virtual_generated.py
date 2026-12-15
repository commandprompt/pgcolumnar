"""Clustering verbs must refuse PG 18+ VIRTUAL generated columns (#2505).

The pytest twin of `test/cluster_virtual_generated.sh`, every check by the
shell's name.

STORED generated columns (all majors) remain valid keys for cluster(),
cluster_hilbert(), recluster() and recluster_hilbert(). VIRTUAL generated
columns (PG 18+) store no column chunk, so clustering on them would sort on
constant NULLs and stamp a false sorted_by label into pgcolumnar.storage. Every
clustering verb must refuse a VIRTUAL column (in first or later position, and
even for an unsupported clustering type) with SQLSTATE 22023, matching
vacuum_sorted(), leaving storage_id, physical layout and sort_status untouched.
Non-virtual columns on the same table must still cluster cleanly.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order;
each refusal arm uses its own isolated table so red runs never cascade.
"""
import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_cluster_virtual_generated"
SR = 1000
CG = 500
WANT_REFUSED = "22023|yes|yes|same_sid|same_layout|<NULL>|<NULL>|0/2"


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


def _sort_sig(dsn, tbl):
    return _value(
        dsn,
        "SELECT coalesce(sort_key::text, '<NULL>') || '|' || "
        "coalesce(sorted_kind::text, '<NULL>') || '|' || "
        f"sorted_groups || '/' || total_groups FROM pgcolumnar.sort_status('{tbl}')",
    )


def _physlayout(dsn, tbl):
    v = _value(
        dsn,
        "SELECT md5(string_agg(stripeid::text || ':' || fileoffset::text || ':' || "
        f"rowcount::text, ',' ORDER BY stripeid)) FROM pgcolumnar.stats('{tbl}')",
    )
    return v if v else "NO_LAYOUT"


def _storage_id(dsn, tbl):
    return _value(dsn, f"SELECT pgcolumnar.get_storage_id('{tbl}')")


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


def _make_gv(dsn, tbl):
    _run(
        dsn,
        f"CREATE TABLE {tbl} ("
        "a int, "
        "v bigint GENERATED ALWAYS AS (a * 2) VIRTUAL, "
        "u bytea GENERATED ALWAYS AS (decode(lpad(to_hex(a), 8, '0'), 'hex')) VIRTUAL"
        f") USING pgcolumnar WITH (stripe_row_limit = {SR}, chunk_group_row_limit = {CG}); "
        f"INSERT INTO {tbl} (a) SELECT (g * 73) % 2000 FROM generate_series(1, 2000) g;",
    )


def _probe_virtual_refused(dsn, tbl, sql, col):
    _make_gv(dsn, tbl)
    sid_before = _storage_id(dsn, tbl)
    lay_before = _physlayout(dsn, tbl)
    res = _probe_err(dsn, sql, col)
    sid_after = _storage_id(dsn, tbl)
    lay_after = _physlayout(dsn, tbl)
    sig_after = _sort_sig(dsn, tbl)
    same_sid = "same_sid" if sid_before and sid_before == sid_after else "sid_changed"
    same_lay = (
        "same_layout"
        if lay_before != "NO_LAYOUT" and lay_before == lay_after
        else "layout_changed"
    )
    return f"{res}|{same_sid}|{same_lay}|{sig_after}"


@pytest.fixture(scope="module")
def cvg(pgc_cluster):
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
            "CREATE TABLE gs ("
            "a int, "
            "s bigint GENERATED ALWAYS AS (a * 2) STORED"
            f") USING pgcolumnar WITH (stripe_row_limit = {SR}, chunk_group_row_limit = {CG}); "
            "INSERT INTO gs (a) SELECT (g * 73) % 2000 FROM generate_series(1, 2000) g;",
        )
        st_c = _probe_err(dsn, "SELECT pgcolumnar.cluster('gs', 's')", "s")
        r["s_cluster"] = f"{st_c}|{_sort_sig(dsn, 'gs')}"

        st_ch = _probe_err(dsn, "SELECT pgcolumnar.cluster_hilbert('gs', 'a', 's')", "s")
        r["s_cluster_hilbert"] = f"{st_ch}|{_sort_sig(dsn, 'gs')}"

        rc_z = _value(dsn, "SELECT pgcolumnar.recluster('gs', 's')")
        r["s_recluster"] = f"{rc_z}|{_sort_sig(dsn, 'gs')}"

        rc_h = _value(dsn, "SELECT pgcolumnar.recluster_hilbert('gs', 'a', 's')")
        r["s_recluster_hilbert"] = f"{rc_h}|{_sort_sig(dsn, 'gs')}"

        raw = _value(dsn, "SHOW server_version_num")
        r["major"] = int(raw) // 10000 if str(raw).isdigit() else query_error(f"got [{raw}]")

        if isinstance(r["major"], int) and r["major"] >= 18:
            _make_gv(dsn, "gv_base")
            r["v_chunks"] = _value(
                dsn,
                "SELECT count(*) FILTER (WHERE column_index IN (1, 2)) || '/' || "
                "(count(*) FILTER (WHERE column_index = 0) > 0) "
                "FROM pgcolumnar.column_chunk "
                "WHERE storage_id = pgcolumnar.get_storage_id('gv_base')",
            )
            r["v_vs"] = _probe_virtual_refused(
                dsn, "gv_vs", "SELECT pgcolumnar.vacuum_sorted('gv_vs', 'v')", "v"
            )
            r["v_c1"] = _probe_virtual_refused(
                dsn, "gv_c1", "SELECT pgcolumnar.cluster('gv_c1', 'v')", "v"
            )
            r["v_c2"] = _probe_virtual_refused(
                dsn, "gv_c2", "SELECT pgcolumnar.cluster('gv_c2', 'a', 'v')", "v"
            )
            r["v_ch1"] = _probe_virtual_refused(
                dsn, "gv_ch1", "SELECT pgcolumnar.cluster_hilbert('gv_ch1', 'v')", "v"
            )
            r["v_ch2"] = _probe_virtual_refused(
                dsn, "gv_ch2", "SELECT pgcolumnar.cluster_hilbert('gv_ch2', 'a', 'v')", "v"
            )
            r["v_r1"] = _probe_virtual_refused(
                dsn, "gv_r1", "SELECT pgcolumnar.recluster('gv_r1', 'v')", "v"
            )
            r["v_r2"] = _probe_virtual_refused(
                dsn, "gv_r2", "SELECT pgcolumnar.recluster('gv_r2', 'a', 'v')", "v"
            )
            r["v_rh1"] = _probe_virtual_refused(
                dsn, "gv_rh1", "SELECT pgcolumnar.recluster_hilbert('gv_rh1', 'v')", "v"
            )
            r["v_rh2"] = _probe_virtual_refused(
                dsn, "gv_rh2", "SELECT pgcolumnar.recluster_hilbert('gv_rh2', 'a', 'v')", "v"
            )
            r["v_u"] = _probe_virtual_refused(
                dsn, "gv_u", "SELECT pgcolumnar.cluster('gv_u', 'u')", "u"
            )
            st_ok = _probe_err(dsn, "SELECT pgcolumnar.cluster('gv_base', 'a')", "a")
            mism = _value(
                dsn,
                "SELECT count(*) FILTER (WHERE v IS DISTINCT FROM a * 2) || '/' || "
                "count(*) FROM gv_base",
            )
            r["v_base_ok"] = f"{st_ok}|{_sort_sig(dsn, 'gv_base')}|{mism}"

        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _virtual_declined(cvg, expect, name):
    m = cvg["major"]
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


def test_stored_cluster_records_zorder(cvg, expect):
    expect.text(
        cvg["s_cluster"],
        "noerror|{s}|zorder|2/2",
        "stored generated: cluster accepts stored column and records zorder",
    )


def test_stored_cluster_hilbert_records_hilbert(cvg, expect):
    expect.text(
        cvg["s_cluster_hilbert"],
        "noerror|{a,s}|hilbert|2/2",
        "stored generated: cluster_hilbert accepts stored column and records hilbert",
    )


def test_stored_recluster_rewrites_groups(cvg, expect):
    expect.text(
        cvg["s_recluster"],
        "2|{s}|zorder|2/2",
        "stored generated: recluster accepts stored column and rewrites groups",
    )


def test_stored_recluster_hilbert_rewrites_groups(cvg, expect):
    expect.text(
        cvg["s_recluster_hilbert"],
        "2|{a,s}|hilbert|2/2",
        "stored generated: recluster_hilbert accepts stored column and rewrites groups",
    )


def test_virtual_premise_no_chunk_stored(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: premise no chunk stored for virtual columns"):
        return
    expect.text(
        cvg["v_chunks"],
        "0/true",
        "virtual generated: premise no chunk stored for virtual columns",
    )


def test_virtual_vacuum_sorted_control_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: vacuum_sorted control refuses virtual column with 22023"):
        return
    expect.text(
        cvg["v_vs"],
        WANT_REFUSED,
        "virtual generated: vacuum_sorted control refuses virtual column with 22023",
    )


def test_virtual_cluster_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: cluster refuses virtual column with 22023"):
        return
    expect.text(
        cvg["v_c1"],
        WANT_REFUSED,
        "virtual generated: cluster refuses virtual column with 22023",
    )


def test_virtual_cluster_second_col_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: cluster refuses virtual column in second position with 22023"):
        return
    expect.text(
        cvg["v_c2"],
        WANT_REFUSED,
        "virtual generated: cluster refuses virtual column in second position with 22023",
    )


def test_virtual_cluster_hilbert_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: cluster_hilbert refuses virtual column with 22023"):
        return
    expect.text(
        cvg["v_ch1"],
        WANT_REFUSED,
        "virtual generated: cluster_hilbert refuses virtual column with 22023",
    )


def test_virtual_cluster_hilbert_second_col_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: cluster_hilbert refuses virtual column in second position with 22023"):
        return
    expect.text(
        cvg["v_ch2"],
        WANT_REFUSED,
        "virtual generated: cluster_hilbert refuses virtual column in second position with 22023",
    )


def test_virtual_recluster_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: recluster refuses virtual column with 22023"):
        return
    expect.text(
        cvg["v_r1"],
        WANT_REFUSED,
        "virtual generated: recluster refuses virtual column with 22023",
    )


def test_virtual_recluster_second_col_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: recluster refuses virtual column in second position with 22023"):
        return
    expect.text(
        cvg["v_r2"],
        WANT_REFUSED,
        "virtual generated: recluster refuses virtual column in second position with 22023",
    )


def test_virtual_recluster_hilbert_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: recluster_hilbert refuses virtual column with 22023"):
        return
    expect.text(
        cvg["v_rh1"],
        WANT_REFUSED,
        "virtual generated: recluster_hilbert refuses virtual column with 22023",
    )


def test_virtual_recluster_hilbert_second_col_refuses_22023(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: recluster_hilbert refuses virtual column in second position with 22023"):
        return
    expect.text(
        cvg["v_rh2"],
        WANT_REFUSED,
        "virtual generated: recluster_hilbert refuses virtual column in second position with 22023",
    )


def test_virtual_unsupported_type_reports_22023_before_0A000(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: unsupported-type virtual column reports 22023 before 0A000"):
        return
    expect.text(
        cvg["v_u"],
        WANT_REFUSED,
        "virtual generated: unsupported-type virtual column reports 22023 before 0A000",
    )


def test_virtual_base_column_still_clusters(cvg, expect):
    if _virtual_declined(cvg, expect, "virtual generated: non-virtual base column on same table still clusters"):
        return
    expect.text(
        cvg["v_base_ok"],
        "noerror|{a}|zorder|2/2|0/2000",
        "virtual generated: non-virtual base column on same table still clusters",
    )
