"""pgcolumnar.read_arrow reads an Arrow IPC stream or file in place (#2121). The pytest
twin of `test/arrow_read.sh`, every check by the shell's name, one test per check.

There was no way to query an Arrow file without loading it with import_arrow first.
read_arrow(path) returns the file's rows under a column definition list, as
read_parquet does, through import_arrow's decoder and type rules. The declared columns
bind to the file's columns BY POSITION and the counts must be equal (42804). It is
gated by pg_read_server_files as read_parquet is.

The oracles: a columnar table exported by export_arrow, compared row set by row set
with the table; and the pyarrow-written files of `test/arrow_codec_fixtures.py`,
whose expected md5 this file computes from pyarrow's own reading, every row rendered
as text in rid order. A malformed file is XX001, and the crash test counts
"terminated by signal" in the server log over the module's reads.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order. The files
live in `server_dir`, because the backend writes them. The shell skips whole without
pyarrow, so every test declines by the shell's skip name first.
"""
import datetime
import hashlib
import pathlib
import subprocess
import sys

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_arrow_read"
SKIP = "pyarrow not available; the read_arrow suite builds its files with it"
GENERATOR = pathlib.Path(__file__).resolve().parents[1] / "arrow_codec_fixtures.py"
RA_COLS = "id int, s text, a int[], c ra_pair, ts timestamptz, n numeric(10,2), b bytea, f float8"
NULLS_SQL = ("count(*) FILTER (WHERE id IS NULL) || ' ' || count(*) FILTER (WHERE s IS NULL) || ' ' || "
             "count(*) FILTER (WHERE a IS NULL) || ' ' || count(*) FILTER (WHERE c IS NULL) || ' ' || "
             "count(*) FILTER (WHERE b IS NULL)")
GATE = "42501 must be superuser or a member of the pg_read_server_files role to read a server file"
SETUP = [
    "CREATE TYPE ra_pair AS (x int, y text)",
    "CREATE TABLE ra_src (id int, s text, a int[], c ra_pair, ts timestamptz, n numeric(10,2), "
    "b bytea, f float8) USING pgcolumnar",
    "INSERT INTO ra_src SELECT g, CASE WHEN g % 7 = 0 THEN NULL ELSE 's' || g END, "
    "CASE WHEN g % 11 = 0 THEN NULL ELSE ARRAY[g, NULL, g + 1] END, "
    "CASE WHEN g % 13 = 0 THEN NULL ELSE ROW(g, 'y' || g)::ra_pair END, "
    "timestamptz '2020-01-01 00:00:00+00' + g * interval '1 second', "
    "g / 3.0, decode(lpad(to_hex(g), 6, '0'), 'hex'), g / 8.0 FROM generate_series(1, 5000) g",
    "INSERT INTO ra_src (id) VALUES (NULL)",
    "CREATE TABLE ra_big (id int8, s text) USING pgcolumnar",
    "INSERT INTO ra_big SELECT g, repeat('x', g % 50) FROM generate_series(1, 300000) g",
]
ROLES = ["DROP ROLE IF EXISTS ra_nopriv", "DROP ROLE IF EXISTS ra_priv",
         "CREATE ROLE ra_nopriv LOGIN", "CREATE ROLE ra_priv LOGIN",
         "GRANT pg_read_server_files TO ra_priv"]


def _failed(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _outcome(dsn, sql, options=None):
    """-> the value `sql` returned, or "SQLSTATE message" of its error."""
    try:
        with psycopg.connect(dsn, autocommit=True, **({"options": options} if options else {})) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return _failed(exc)
        return f"{exc.sqlstate} {exc.diag.message_primary}"
    return "" if row is None or row[0] is None else str(row[0])


def _set_hash(dsn, sql):
    """An order-independent md5 of the result's rows, each rendered as its row text."""
    return _outcome(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                         f"FROM (SELECT _row::text AS t FROM ({sql}) _row) _s")


def _crashes(pgc_cluster):
    try:
        return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError:
        return None


def _render(v):
    if v is None:
        return "\\N"
    if isinstance(v, bool):
        return "t" if v else "f"
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, list):
        return "{" + ",".join("NULL" if e is None else str(e) for e in v) + "}"
    return str(v)


def _oracle(pa, path):
    """-> "<rows>|<md5>" of pyarrow's own reading of the file, in rid order."""
    with open(path, "rb") as f:
        head = f.read(6)
    table = (pa.ipc.open_file(path) if head == b"ARROW1" else pa.ipc.open_stream(path)).read_all()
    cols = [c.to_pylist() for c in table.columns]
    rid = table.column_names.index("rid")
    lines = sorted((cols[rid][r], "|".join(_render(c[r]) for c in cols)) for r in range(table.num_rows))
    return f"{table.num_rows}|{hashlib.md5(chr(10).join(l for _, l in lines).encode()).hexdigest()}"


def _md5_sql(path, cols):
    names = [c.strip().split()[0] for c in cols.split(",")]
    expr = ", ".join(f"coalesce({c}::text, '\\N')" for c in names)
    return (f"SELECT count(*) || '|' || md5(string_agg(concat_ws('|', {expr}), E'\\n' ORDER BY rid)) "
            f"FROM pgcolumnar.read_arrow('{path}') AS t({cols})")


@pytest.fixture(scope="module")
def ra(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
        for st in ROLES:
            a.execute(st)
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        r = {"crash0": _crashes(pgc_cluster), "dsn": dsn}
        fx = server_dir / "codec"
        fx.mkdir(exist_ok=True)
        fx.chmod(0o755)
        res = subprocess.run([sys.executable, str(GENERATOR), str(fx)], capture_output=True, text=True,
                             timeout=300)
        r["fixtures"] = {p[0]: (p[1], p[2]) for p in (l.split("\t") for l in res.stdout.splitlines())
                         if len(p) == 6}
        r["facts"] = {p[0]: dict(kv.split("=", 1) for kv in p[5].split()) for p in
                      (l.split("\t") for l in res.stdout.splitlines()) if len(p) == 6}
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            c.execute(f"ALTER DATABASE {DB} SET datestyle TO ISO")
            for st in SETUP:
                c.execute(st)
            c.execute("GRANT USAGE ON SCHEMA public, pgcolumnar TO ra_nopriv, ra_priv")
        d = server_dir / "ra"
        d.mkdir(exist_ok=True)
        d.chmod(0o777)
        r["dir"] = d
        _outcome(dsn, f"SELECT pgcolumnar.export_arrow('ra_src', '{d / 'src.arrows'}')")
        _outcome(dsn, f"SELECT pgcolumnar.export_arrow('ra_src', '{d / 'src.arrow'}', 'file')")
        _outcome(dsn, f"SELECT pgcolumnar.export_arrow('ra_big', '{d / 'big.arrows'}')")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
            a.execute("DROP ROLE IF EXISTS ra_nopriv")
            a.execute("DROP ROLE IF EXISTS ra_priv")


def _pa(expect):
    return expect.require_module("pyarrow", name="pyarrow not available; the read_arrow suite builds its files with it")


def _fixture_arm(ra, expect, name):
    """-> (read_arrow's "<rows>|<md5>", pyarrow's), or None after declining."""
    pa = _pa(expect)
    if pa is None:
        return None
    if name not in ra["fixtures"]:
        return f"(no fixture {name})", "(a fixture)"
    path, cols = ra["fixtures"][name]
    return _outcome(ra["dsn"], _md5_sql(path, cols)), _oracle(pa, path)


def test_premise_generator(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(str(len(ra["fixtures"])), "48", "premise: the fixture generator wrote all 48 files")


def test_premise_stream_export(ra, expect):
    pa = _pa(expect)
    if pa is None:
        return
    try:
        got = str(pa.ipc.open_stream(str(ra["dir"] / "src.arrows")).read_all().num_rows)
    except (pa.ArrowException, OSError) as e:
        got = f"{type(e).__name__}: {e}"
    expect.text(got, "5001", "premise: the stream export holds the 5001 rows of the source")


def test_stream_export(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_set_hash(ra["dsn"], f"SELECT * FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') AS t({RA_COLS})"),
                _set_hash(ra["dsn"], "SELECT * FROM ra_src"),
                "read_arrow reads a stream export with the source table's rows (#2121)")


def test_file_export(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_set_hash(ra["dsn"], f"SELECT * FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrow'}') AS t({RA_COLS})"),
                _set_hash(ra["dsn"], "SELECT * FROM ra_src"),
                "read_arrow reads an IPC file export with the source table's rows (#2121)")


def test_nulls(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], f"SELECT {NULLS_SQL} FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') AS t({RA_COLS})"),
                _outcome(ra["dsn"], f"SELECT {NULLS_SQL} FROM ra_src"),
                "read_arrow returns NULL where the file holds one, column by column (#2121)")


def test_nested(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], "SELECT a::text || ' ' || c::text || ' ' || (c).y FROM "
                                    f"pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') AS t({RA_COLS}) WHERE id = 12"),
                "{12,NULL,13} (12,y12) y12",
                "read_arrow reads a list with a NULL element and a composite (#2121)")


def test_read_lz4_file(ra, expect):
    r = _fixture_arm(ra, expect, "lz4_file")
    if r:
        expect.text(r[0], r[1], "read_arrow reads pyarrow's LZ4_FRAME-compressed IPC file with pyarrow's md5 (#2121)")


def test_read_zstd_stream(ra, expect):
    r = _fixture_arm(ra, expect, "zstd_stream")
    if r:
        expect.text(r[0], r[1], "read_arrow reads pyarrow's ZSTD-compressed IPC stream with pyarrow's md5 (#2121)")


def test_read_feather_default(ra, expect):
    r = _fixture_arm(ra, expect, "feather_default")
    if r:
        expect.text(r[0], r[1], "read_arrow reads pyarrow's default Feather v2 output with pyarrow's md5 (#2121)")


def test_read_dict_file(ra, expect):
    r = _fixture_arm(ra, expect, "dict_file")
    if r:
        expect.text(r[0], r[1],
                    "read_arrow reads dictionary-encoded columns from an IPC file with pyarrow's md5 (#2121)")


def test_read_delta_stream(ra, expect):
    r = _fixture_arm(ra, expect, "delta_stream")
    if r:
        expect.text(r[0], r[1],
                    "read_arrow reads a stream with a delta and a replacement dictionary with pyarrow's md5 (#2121)")


def test_read_dict_nested(ra, expect):
    r = _fixture_arm(ra, expect, "dict_nested")
    if r:
        expect.text(r[0], r[1], "read_arrow reads lists of dictionary-encoded strings with pyarrow's md5 (#2121)")


def test_by_position(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], f"SELECT q || ' ' || p FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') "
                                    "AS t(p int, q text, r int[], s ra_pair, t timestamptz, u numeric(10,2), v bytea, "
                                    "w float8) WHERE p = 3"),
                "s3 3", "read_arrow binds the column definition list by position, not by name (#2121)")


def test_type_mismatch(ra, expect):
    if _pa(expect) is None:
        return
    got = _outcome(ra["dsn"], f"SELECT count(*) FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') "
                              "AS t(s text, id int, a int[], c ra_pair, ts timestamptz, n numeric(10,2), b bytea, f float8)")
    expect.text(got.split(", which ")[0], '42804 Arrow column "s" holds an integer',
                "a column definition list whose types do not match the file's by position is refused with 42804 (#2121)")


def test_fewer_columns(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], f"SELECT count(*) FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') "
                                    "AS t(id int, s text)"),
                "42804 Arrow file has 8 columns, the column definition list has 2",
                "a column definition list with fewer columns than the file is refused with 42804 (#2121)")


def test_more_columns(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], f"SELECT count(*) FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') "
                                    f"AS t({RA_COLS}, extra int)"),
                "42804 Arrow file has 8 columns, the column definition list has 9",
                "a column definition list with more columns than the file is refused with 42804 (#2121)")


def test_no_column_list(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], f"SELECT * FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}')")[:5], "42601",
                "read_arrow without a column definition list is refused with 42601 (#2121)")


def test_unsupported_type(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], f"SELECT count(*) FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') "
                                    "AS t(id int, s text, a int[], c ra_pair, ts timestamptz, n numeric(10,2), b bytea, "
                                    "f point)"),
                '0A000 column "f" has type point, which pgcolumnar.read_arrow does not support',
                "a declared type import_arrow has no mapping for is refused with 0A000 (#2121)")


def _as(ra, role):
    return ra["dsn"] + f" user={role}"


def test_privilege_refused(ra, expect):
    if _pa(expect) is None:
        return
    d = ra["dir"]
    expect.text(_outcome(_as(ra, "ra_nopriv"), f"SELECT count(*) FROM pgcolumnar.read_arrow('{d / 'src.arrows'}') AS t(id int)"),
                _outcome(_as(ra, "ra_nopriv"), f"SELECT count(*) FROM pgcolumnar.read_parquet('{d / 'src.parquet'}') AS t(id int)"),
                "a role without pg_read_server_files is refused by read_arrow as read_parquet refuses it (#2121)")


def test_premise_read_parquet_gate(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(_as(ra, "ra_nopriv"),
                         f"SELECT count(*) FROM pgcolumnar.read_parquet('{ra['dir'] / 'src.parquet'}') AS t(id int)"),
                GATE, "premise: read_parquet refuses that role by the pg_read_server_files gate")


def test_privilege_member(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(_as(ra, "ra_priv"),
                         f"SELECT count(*) FROM pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') AS t({RA_COLS})"),
                "5001", "a member of pg_read_server_files reads the file with read_arrow (#2121)")


def test_join(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], "SELECT count(*) || ' ' || sum(r.id) FROM ra_src s JOIN "
                                    f"pgcolumnar.read_arrow('{ra['dir'] / 'src.arrows'}') AS r({RA_COLS}) "
                                    "ON r.id = s.id AND r.s IS NOT DISTINCT FROM s.s"),
                "5000 12502500", "read_arrow's rows join a columnar table (#2121)")


def test_large_file(ra, expect):
    if _pa(expect) is None:
        return
    agg = "count(*) || ' ' || sum(id) || ' ' || sum(length(s))"
    expect.text(_outcome(ra["dsn"], f"SELECT {agg} FROM pgcolumnar.read_arrow('{ra['dir'] / 'big.arrows'}') "
                                    "AS t(id int8, s text)", options="-c work_mem=64kB"),
                _outcome(ra["dsn"], f"SELECT {agg} FROM ra_big"),
                "read_arrow reads a large file: 300000 rows in 19 record batches, past work_mem (#2121)")


def test_premise_large_batches(ra, expect):
    pa = _pa(expect)
    if pa is None:
        return
    try:
        got = str(sum(1 for _ in pa.ipc.open_stream(str(ra["dir"] / "big.arrows"))))
    except (pa.ArrowException, OSError) as e:
        got = f"{type(e).__name__}: {e}"
    expect.text(got, "19", "premise: the large export holds 19 record batches")


def test_missing_file(ra, expect):
    if _pa(expect) is None:
        return
    got = _outcome(ra["dsn"], f"SELECT count(*) FROM pgcolumnar.read_arrow('{ra['dir'] / 'nope.arrows'}') AS t(id int)")
    expect.text(" ".join(got.split(" ")[:5]), "58P01 could not open file",
                "read_arrow reports a missing file as 58P01 (#2121)")


def test_malformed(ra, expect):
    if _pa(expect) is None:
        return
    path, cols = ra["fixtures"].get("bad_index_past", ("(none)", "x int"))
    expect.text(_outcome(ra["dsn"], f"SELECT count(*) FROM pgcolumnar.read_arrow('{path}') AS t({cols})"),
                "XX001 columnar: malformed Arrow IPC file: dictionary index 5 is out of range for dictionary id 0 "
                "of 5 values",
                "read_arrow refuses a malformed file with XX001 (#2121)")


OVERF = "columnar: malformed Arrow IPC file: compressed buffer 3 claims an uncompressed length of"
OVER_FILES = [("zstd", "ZSTD", "2^28", 268435456), ("lz4", "LZ4_FRAME", "2^20", 1048576)]


def test_over_file_premise(ra, expect):
    """#2340's bound through #2121's file format: the fixtures are IPC files pyarrow opens."""
    pa = _pa(expect)
    if pa is None:
        return
    f = ra["facts"]
    paths = [ra["fixtures"].get(k, ("/nonexistent",))[0] for k in ("over_file_zstd", "over_file_lz4")]
    try:
        n = str(sum(pa.ipc.open_file(p).num_record_batches for p in paths))
    except (pa.ArrowInvalid, OSError) as exc:  # the premise names what failed
        n = type(exc).__name__
    got = (f"{f.get('over_file_zstd', {}).get('format')} {f.get('over_file_zstd', {}).get('codec')} "
           f"{f.get('over_file_lz4', {}).get('format')} {f.get('over_file_lz4', {}).get('codec')} {n}")
    expect.text(got, "file ZSTD file LZ4_FRAME 2",
                "premise: the over_file_* fixtures are IPC files, one ZSTD and one LZ4_FRAME, that pyarrow opens")


@pytest.mark.parametrize("c,cn,e,n", OVER_FILES, ids=[f[0] for f in OVER_FILES])
def test_read_over_file(ra, expect, c, cn, e, n):
    if _pa(expect) is None:
        return
    path = ra["fixtures"].get(f"over_file_{c}", ("(none)",))[0]
    expect.text(_outcome(ra["dsn"], f"SELECT count(*) FROM pgcolumnar.read_arrow('{path}') AS t(rid bigint, x bigint)"),
                f"XX001 {OVERF} {n} bytes, more than its field can use",
                f"read_arrow refuses an IPC file whose {cn} buffer claims {e} bytes for a 4-row int64 column with XX001 "
                "(#2340)")


@pytest.mark.parametrize("c,cn,e,n", OVER_FILES, ids=[f[0] for f in OVER_FILES])
def test_import_over_file(ra, expect, c, cn, e, n):
    if _pa(expect) is None:
        return
    path = ra["fixtures"].get(f"over_file_{c}", ("(none)",))[0]
    with psycopg.connect(ra["dsn"], autocommit=True) as conn:
        conn.execute(f"DROP TABLE IF EXISTS ra_over_{c}")
        conn.execute(f"CREATE TABLE ra_over_{c} (rid bigint, x bigint) USING pgcolumnar")
    got = (_outcome(ra["dsn"], f"SELECT pgcolumnar.import_arrow('ra_over_{c}', '{path}')") + "|"
           + _outcome(ra["dsn"], f"SELECT count(*) FROM ra_over_{c}"))
    expect.text(got, f"XX001 {OVERF} {n} bytes, more than its field can use|0",
                f"import_arrow refuses an IPC file whose {cn} buffer claims {e} bytes for a 4-row int64 column with "
                "XX001, and loads no row (#2340)")


def test_descriptor(ra, expect):
    if _pa(expect) is None:
        return
    expect.text(_outcome(ra["dsn"], "SELECT pg_get_function_arguments(p.oid) || ' ' || p.prorettype::regtype || ' ' "
                                    "|| p.proretset || ' ' || p.proisstrict FROM pg_proc p JOIN pg_namespace n "
                                    "ON n.oid = p.pronamespace WHERE n.nspname = 'pgcolumnar' AND p.proname = 'read_arrow'"),
                "path text record true true",
                "read_arrow is a STRICT function returning setof record from path text (#2121)")


def test_read_no_crash(pgc_cluster, ra, expect):
    """Last in the module: the reads above all ran, so the count covers them."""
    if _pa(expect) is None:
        return
    before, after = ra["crash0"], _crashes(pgc_cluster)
    alive = _outcome(pgc_cluster.dsn(), "SELECT 1")
    got = f"{after - before} crashes, {alive}" if before is not None and after is not None else f"{before} / {after}"
    expect.text(got, "0 crashes, 1", "no read_arrow call crashed the server (#2121)")
