"""Compression and dictionary encoding in the Parquet files pgcolumnar exports (#2116).
The pytest twin of `test/parquet_export_codecs.sh`, every check by the shell's name.

export_parquet and parallel_export_parquet take `compression` (none, snappy, gzip, zstd,
lz4_raw), `compression_level` and `dictionary`; the default is snappy with dictionary
encoding. Each codec's file must read back equal to the source through read_parquet,
import_parquet and pyarrow, across two row groups, NULLs, every exported type and the
nested leaves of an array and a composite; every column chunk must name the codec in the
footer; zstd must shrink a compressible table to at most a third, and a higher level
must write fewer bytes than a lower one; exactly the low-cardinality leaves carry a
dictionary page, and none with dictionary => false; parallel_export_parquet applies the
same options in its workers; and a bad codec, level or null option is refused with
22023 or 22004 before a file is written, while a positional third argument still names a
server.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each test
asserts one reading. The shell skips whole without pyarrow, so every test declines by
the shell's skip name first, and only then builds the fixture, which reads the files
with pyarrow in process. The files live in `server_dir`, because the backend writes
them. A failed query is a `query_error()`.
"""
import hashlib

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_parquet_export_codecs"
CODECS = ("none", "snappy", "gzip", "zstd", "lz4_raw")
SMALLER = ("snappy", "gzip", "zstd", "lz4_raw")
# pyarrow names the LZ4_RAW codec "LZ4"
PYNAME = {"none": "UNCOMPRESSED", "snappy": "SNAPPY", "gzip": "GZIP", "zstd": "ZSTD", "lz4_raw": "LZ4"}
ROWS = 70000
COLS = ("id int, i2 int2, i8 int8, f4 float4, f8 float8, b bool, lc text, tx text, by bytea, "
        "d date, tm time, ts timestamp, tz timestamptz, u uuid, n numeric(12,3), a int4[], c ec_pt, "
        "l8 int8, lf8 float8, lu uuid, ldec numeric(12,3), z int")
DICTS = "a.list.element,c.x,c.y,d,i2,l8,lc,ldec,lf8,lu"
FILL = f"""INSERT INTO ec_h
  SELECT g,
         CASE WHEN g % 9 = 0 THEN NULL ELSE g % 100 END,
         CASE WHEN g % 9 = 1 THEN NULL ELSE g::int8 * 1000 END,
         CASE WHEN g % 9 = 2 THEN NULL ELSE g / 3.0 END,
         CASE WHEN g % 9 = 3 THEN NULL ELSE g / 7.0 END,
         CASE WHEN g % 9 = 4 THEN NULL ELSE g % 2 = 0 END,
         CASE WHEN g % 9 = 5 THEN NULL ELSE 'category-' || (g % 5) END,
         CASE WHEN g % 9 = 6 THEN NULL ELSE 'row-' || g END,
         CASE WHEN g % 9 = 7 THEN NULL ELSE decode(lpad(to_hex(g), 6, '0'), 'hex') END,
         CASE WHEN g % 9 = 8 THEN NULL ELSE DATE '2000-01-01' + g % 1000 END,
         CASE WHEN g % 9 = 0 THEN NULL ELSE TIME '00:00' + (g % 86400 || ' s')::interval END,
         CASE WHEN g % 9 = 1 THEN NULL ELSE TIMESTAMP '2000-01-01' + (g || ' s')::interval END,
         CASE WHEN g % 9 = 2 THEN NULL ELSE TIMESTAMPTZ '2000-01-01 00:00+00' + (g || ' s')::interval END,
         CASE WHEN g % 9 = 3 THEN NULL ELSE md5(g::text)::uuid END,
         CASE WHEN g % 9 = 4 THEN NULL ELSE g / 7.0 END,
         CASE WHEN g % 9 = 5 THEN NULL ELSE ARRAY[g % 4, CASE WHEN g % 5 = 0 THEN NULL ELSE g % 3 END] END,
         CASE WHEN g % 9 = 6 THEN NULL ELSE ROW(g % 3, CASE WHEN g % 7 = 0 THEN NULL ELSE 'y' || g % 4 END)::ec_pt END,
         CASE WHEN g % 9 = 7 THEN NULL ELSE (g % 5)::int8 * 1000000000000 END,
         CASE WHEN g % 9 = 8 THEN NULL ELSE (g % 3) * 0.5 END,
         CASE WHEN g % 9 = 0 THEN NULL ELSE md5((g % 4)::text)::uuid END,
         CASE WHEN g % 9 = 1 THEN NULL ELSE (g % 6) / 4.0 END,
         NULL
  FROM generate_series(1, {ROWS}) g"""
# the source rendered as _rows_digest renders a file, NULL as ~
SRCROWS = """SELECT md5(string_agg(l, E'\\n' ORDER BY l COLLATE "C")) FROM (
  SELECT concat_ws('|', id, coalesce(i2::text, '~'), coalesce(i8::text, '~'), coalesce(b::text, '~'),
         coalesce(lc, '~'), coalesce(tx, '~'), coalesce(encode(by, 'hex'), '~'), coalesce(d::text, '~'),
         coalesce(ts::text, '~'), coalesce(replace(u::text, '-', ''), '~'), coalesce(n::text, '~'),
         coalesce(array_to_string(a, ',', '~'), '~'), coalesce((c).x::text, '~'), coalesce((c).y, '~'),
         coalesce(l8::text, '~'), coalesce(replace(lu::text, '-', ''), '~'), coalesce(ldec::text, '~'),
         coalesce(z::text, '~')) AS l
  FROM ec_h) s"""
TEXT_ROWS = ("SELECT md5(string_agg(l, E'\\n' ORDER BY l COLLATE \"C\")) FROM (SELECT concat_ws('|', id, "
             "coalesce(nu::text, '~'), coalesce(j::text, '~'), coalesce(jb::text, '~')) AS l FROM ec_t) s")


def _failed(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _value(dsn, sql):
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return _failed(exc)
    return "" if row is None or row[0] is None else str(row[0])


def _run(dsn, sql):
    """Run one statement and swallow its failure, as the shell's psql_run does."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error:
        pass


def _sqlstate(dsn, sql):
    """-> the SQLSTATE of the failure, or "ok"."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            conn.execute(sql)
    except psycopg.Error as exc:
        return exc.sqlstate or _failed(exc)
    return "ok"


def _set_hash(dsn, sql):
    return _value(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                       f"FROM (SELECT _row::text AS t FROM ({sql}) _row) _s")


def _size(p):
    return p.stat().st_size if p.exists() else query_error(f"missing {p.name}")


def _parts_size(d):
    parts = sorted(d.glob("*.parquet"))
    return sum(p.stat().st_size for p in parts) if parts else query_error(f"no parts in {d.name}")


def _smaller(a, b):
    """-> "yes" when a < b, else both sizes."""
    if isinstance(a, int) and isinstance(b, int) and a < b:
        return "yes"
    return f"no ({a} vs {b})"


def _reading(fn, files=None):
    """-> fn(), or the reader's failure as a query_error(): a file pyarrow refuses is
    a reading, not a crash of the fixture. An empty file list is a failed reading
    too: "none" read over no file at all would pass the dictionary-off arms."""
    if files is not None and not files:
        return query_error("no file to read")
    try:
        return fn()
    # pyarrow's errors subclass these: ArrowInvalid is a ValueError, ArrowIOError an
    # OSError, ArrowKeyError a KeyError, ArrowTypeError a TypeError
    except (OSError, ValueError, KeyError, TypeError, NotImplementedError) as exc:
        return query_error(f"pyarrow: {type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}")


def _codecs(pq, files):
    """-> "<codec set> in <n> row groups", read from the footers."""
    def go():
        seen, rgs = set(), 0
        for f in files:
            m = pq.ParquetFile(str(f)).metadata
            rgs += m.num_row_groups
            for i in range(m.num_row_groups):
                for j in range(m.num_columns):
                    seen.add(m.row_group(i).column(j).compression)
        return f"{','.join(sorted(seen)) or 'no chunks'} in {rgs} row groups"
    return _reading(go, files)


def _dicts(pq, files):
    """-> the leaf paths with a dictionary page and RLE_DICTIONARY data in every row
    group, or "none"."""
    def go():
        per = {}
        for f in files:
            m = pq.ParquetFile(str(f)).metadata
            for i in range(m.num_row_groups):
                for j in range(m.num_columns):
                    c = m.row_group(i).column(j)
                    per.setdefault(c.path_in_schema, []).append(
                        c.has_dictionary_page and "RLE_DICTIONARY" in c.encodings)
        return ",".join(sorted(p for p, v in per.items() if all(v))) or "none"
    return _reading(go, files)


def _render(v):
    if v is None:
        return "~"
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, bytes):
        return v.hex()
    return str(v)


def _rows_digest(pq, f, ref):
    """-> md5 of the file's rows rendered as SRCROWS renders the source, then "|" and
    whether the file reads equal to `ref` whole."""
    def go():
        lines = []
        for row in pq.read_table(str(f)).to_pylist():
            a = row["a"]
            c = row["c"] or {"x": None, "y": None}
            lines.append("|".join([_render(row[k]) for k in
                                   ("id", "i2", "i8", "b", "lc", "tx", "by", "d", "ts", "u", "n")]
                                  + ["~" if a is None else ",".join(_render(e) for e in a),
                                     _render(c["x"]), _render(c["y"])]
                                  + [_render(row[k]) for k in ("l8", "lu", "ldec", "z")]))
        same = pq.read_table(str(f)).equals(pq.read_table(str(ref)))
        return hashlib.md5("\n".join(sorted(lines)).encode()).hexdigest() + "|" + str(same)
    return _reading(go)


def _text_digest(pq, f):
    def go():
        rows = pq.read_table(str(f)).to_pylist()
        return hashlib.md5("\n".join(sorted(
            "|".join("~" if r[k] is None else str(r[k]) for k in ("id", "nu", "j", "jb"))
            for r in rows)).encode()).hexdigest()
    return _reading(go)


# pyarrow.parquet as require_module returned it: the fixture runs only after a test
# has asked for the module, so it never imports pyarrow itself
_PQ = {}


@pytest.fixture(scope="module")
def ec(pgc_cluster, server_dir):
    pq = _PQ["pq"]
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        w = server_dir
        r = {}
        _run(dsn, "CREATE EXTENSION IF NOT EXISTS pgcolumnar")
        _run(dsn, "CREATE SERVER ec_srv FOREIGN DATA WRAPPER pgcolumnar_parquet")
        _run(dsn, "CREATE TYPE ec_pt AS (x int, y text)")
        _run(dsn, f"CREATE TABLE ec_h ({COLS})")
        _run(dsn, FILL)
        _run(dsn, "INSERT INTO ec_h (id) VALUES (0), (-1), (-2)")
        _run(dsn, f"CREATE TABLE ec_c ({COLS}) USING pgcolumnar")
        _run(dsn, "INSERT INTO ec_c SELECT * FROM ec_h")
        r["src"] = _set_hash(dsn, "SELECT * FROM ec_h")
        r["srcrows"] = _value(dsn, SRCROWS)
        r["count"] = _value(dsn, "SELECT count(*) FROM ec_h")

        def rp(f):
            return _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{f}') AS r({COLS})")

        ref = w / "ref.parquet"
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{ref}', compression => 'none', dictionary => false)")
        r["ref rows"] = _rows_digest(pq, ref, ref)
        r["ref dict"] = _dicts(pq, [ref])

        for c in CODECS:
            f = w / f"e_{c}.parquet"
            _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{f}', compression => '{c}')")
            r[f"{c} codecs"] = _codecs(pq, [f])
            r[f"{c} read_parquet"] = rp(f)
            _run(dsn, f"CREATE TABLE ec_b_{c} ({COLS}) USING pgcolumnar")
            _run(dsn, f"SELECT pgcolumnar.import_parquet('ec_b_{c}', '{f}')")
            r[f"{c} import"] = _set_hash(dsn, f"SELECT * FROM ec_b_{c}")
            r[f"{c} pyarrow"] = _rows_digest(pq, f, ref)

        f = w / "e_default.parquet"
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{f}')")
        r["default codecs"] = _codecs(pq, [f])
        r["default read_parquet"] = rp(f)
        r["none dict"] = _dicts(pq, [w / "e_none.parquet"])
        r["default dict"] = _dicts(pq, [f])
        f = w / "e_zstd_nodict.parquet"
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{f}', compression => 'zstd', dictionary => false)")
        r["nodict dict"] = _dicts(pq, [f])
        r["nodict pyarrow"] = _rows_digest(pq, f, ref)

        _run(dsn, "CREATE TABLE ec_s (id int, k text, v int8) USING pgcolumnar")
        _run(dsn, "INSERT INTO ec_s SELECT g, 'category-' || (g % 7), g % 1000 FROM generate_series(1, 100000) g")
        for c in CODECS:
            _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_s', '{w / f's_{c}.parquet'}', "
                      f"compression => '{c}', dictionary => false)")
            r[f"s {c}"] = _size(w / f"s_{c}.parquet")
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_s', '{w / 's_dict.parquet'}', compression => 'none')")
        r["s dict"] = _size(w / "s_dict.parquet")
        for codec, lv in (("zstd", 1), ("zstd", 19), ("gzip", 1), ("gzip", 9)):
            p = w / f"s_{codec[0]}{lv}.parquet"
            _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_s', '{p}', compression => '{codec}', "
                      f"compression_level => {lv}, dictionary => false)")
            r[f"s {codec} {lv}"] = _size(p)
        r["s z19 rows"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w / 's_z19.parquet'}') "
                                         "AS r(id int, k text, v int8)")
        r["s rows"] = _set_hash(dsn, "SELECT * FROM ec_s")

        _run(dsn, "CREATE TABLE ec_t (id int, nu numeric, j json, jb jsonb) USING pgcolumnar")
        _run(dsn, "INSERT INTO ec_t SELECT g, CASE WHEN g % 4 = 0 THEN NULL ELSE g / 3.0 END, "
                  "('{\"a\": ' || g % 3 || '}')::json, ('{\"b\": ' || g || '}')::jsonb "
                  "FROM generate_series(1, 5000) g")
        f = w / "t_zstd.parquet"
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_t', '{f}', compression => 'zstd')")
        r["text pyarrow"] = _text_digest(pq, f)
        r["text sql"] = _value(dsn, TEXT_ROWS)

        f = w / "e_upper.parquet"
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{f}', compression => 'ZSTD')")
        r["upper codecs"] = _codecs(pq, [f])
        f = w / "e_srv.parquet"
        _run(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{f}', 'ec_srv', compression => 'gzip')")
        r["srv codecs"] = _codecs(pq, [f])
        r["srv read_parquet"] = rp(f)

        for key, sql in (
                ("brotli", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad1.parquet', compression => 'brotli')"),
                ("lz4", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad2.parquet', compression => 'lz4')"),
                ("zstd 0", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad3.parquet', compression => 'zstd', compression_level => 0)"),
                ("zstd 23", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad4.parquet', compression => 'zstd', compression_level => 23)"),
                ("gzip 10", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad5.parquet', compression => 'gzip', compression_level => 10)"),
                ("snappy 3", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad6.parquet', compression => 'snappy', compression_level => 3)"),
                ("null codec", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad7.parquet', compression => NULL)"),
                ("null dict", f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad8.parquet', dictionary => NULL)"),
                ("p brotli", f"SELECT pgcolumnar.parallel_export_parquet('ec_c', '{w}/pbad1', 2, compression => 'brotli')"),
                ("p zstd 23", f"SELECT pgcolumnar.parallel_export_parquet('ec_c', '{w}/pbad2', 2, compression => 'zstd', compression_level => 23)")):
            r[f"refuse {key}"] = _sqlstate(dsn, sql)
        left = [p for p in w.glob("bad*.parquet*")] + [p for d in w.glob("pbad*") for p in d.glob("*.parquet")]
        r["left behind"] = f"{len(left)} files"
        r["positional server"] = _sqlstate(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad9.parquet', "
                                                "'ec_no_such_server')")
        r["null server"] = _sqlstate(dsn, f"SELECT pgcolumnar.export_parquet('ec_c', '{w}/bad10.parquet', NULL)")

        _run(dsn, f"SELECT pgcolumnar.parallel_export_parquet('ec_c', '{w}/p_zstd', 2, compression => 'zstd')")
        parts = sorted((w / "p_zstd").glob("*.parquet"))
        r["p zstd codecs"] = _codecs(pq, parts)
        r["p zstd read_parquet"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/p_zstd/*.parquet') AS r({COLS})")
        _run(dsn, f"SELECT pgcolumnar.parallel_export_parquet('ec_c', '{w}/p_default', 2)")
        parts = sorted((w / "p_default").glob("*.parquet"))
        r["p default codecs"] = _codecs(pq, parts)
        r["p default dict"] = _dicts(pq, parts)
        _run(dsn, f"SELECT pgcolumnar.parallel_export_parquet('ec_c', '{w}/p_nodict', 2, "
                  "compression => 'lz4_raw', dictionary => false)")
        r["p nodict dict"] = _dicts(pq, sorted((w / "p_nodict").glob("*.parquet")))
        r["p nodict read_parquet"] = _set_hash(dsn, f"SELECT * FROM pgcolumnar.read_parquet('{w}/p_nodict/*.parquet') AS r({COLS})")
        for lv in (1, 19):
            _run(dsn, f"SELECT pgcolumnar.parallel_export_parquet('ec_s', '{w}/p_z{lv}', 2, compression => 'zstd', "
                      f"compression_level => {lv}, dictionary => false)")
            r[f"p z{lv}"] = _parts_size(w / f"p_z{lv}")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _readings(request, expect):
    """Decline by the shell's skip name first; only then build the fixture."""
    pq = expect.require_module("pyarrow.parquet",
                               name="pyarrow not available; Parquet export codec suite needs it")
    if pq is None:
        return None
    _PQ["pq"] = pq
    return request.getfixturevalue("ec")


def _strip_rgs(v):
    return v if not isinstance(v, str) or " in " not in v else v.split(" in ")[0]


def test_ec_premise_source_rows(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.num(int(r["count"]) if r["count"].isdigit() else -1, ROWS + 3,
                   "premise: the source holds the generator's rows")


def test_ec_premise_reference_reads_equal(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["ref rows"], f"{r['srcrows']}|True",
                    "premise: the reference file reads equal to the source through pyarrow")


def test_ec_premise_reference_has_no_dictionary(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["ref dict"], "none", "premise: the reference file holds no dictionary page")


@pytest.mark.parametrize("c", CODECS)
def test_ec_codec_named_in_every_chunk(request, expect, c):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r[f"{c} codecs"], f"{PYNAME[c]} in 2 row groups",
                    f"compression {c}: every column chunk of both row groups names the codec")


@pytest.mark.parametrize("c", CODECS)
def test_ec_codec_read_parquet(request, expect, c):
    r = _readings(request, expect)
    if r is not None:
        expect.hash(r[f"{c} read_parquet"], r["src"], f"compression {c}: read_parquet returns the source rows")


@pytest.mark.parametrize("c", CODECS)
def test_ec_codec_import_parquet(request, expect, c):
    r = _readings(request, expect)
    if r is not None:
        expect.hash(r[f"{c} import"], r["src"], f"compression {c}: import_parquet loads the source rows")


@pytest.mark.parametrize("c", CODECS)
def test_ec_codec_pyarrow(request, expect, c):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r[f"{c} pyarrow"], f"{r['srcrows']}|True", f"compression {c}: pyarrow reads the source rows")


def test_ec_default_is_snappy(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["default codecs"], "SNAPPY in 2 row groups",
                    "with no compression argument every column chunk is SNAPPY")


def test_ec_default_reads_back(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.hash(r["default read_parquet"], r["src"],
                    "with no compression argument read_parquet returns the source rows")


def test_ec_dictionary_on_low_cardinality_leaves(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["none dict"], DICTS,
                    "dictionary on: exactly the low-cardinality leaves carry a dictionary page and RLE_DICTIONARY data")


def test_ec_dictionary_default_on(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["default dict"], DICTS, "with no dictionary argument the same leaves are dictionary-encoded")


def test_ec_dictionary_off(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["nodict dict"], "none", "dictionary off: no column chunk carries a dictionary page")


def test_ec_dictionary_off_zstd_reads_back(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["nodict pyarrow"], f"{r['srcrows']}|True",
                    "dictionary off with zstd: pyarrow reads the source rows")


@pytest.mark.parametrize("c", SMALLER)
def test_ec_codec_smaller_than_none(request, expect, c):
    r = _readings(request, expect)
    if r is not None:
        expect.text(_smaller(r[f"s {c}"], r["s none"]), "yes", f"compression {c} writes a smaller file than none")


def test_ec_zstd_ratio(request, expect):
    r = _readings(request, expect)
    if r is not None:
        z, n = r["s zstd"], r["s none"]
        got = "yes" if isinstance(z, int) and isinstance(n, int) and z * 3 <= n else f"no ({z} vs {n})"
        expect.text(got, "yes", "zstd writes at most a third of the uncompressed bytes of a compressible table")


def test_ec_dictionary_alone_smaller(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(_smaller(r["s dict"], r["s none"]), "yes", "dictionary encoding alone writes a smaller file than PLAIN")


def test_ec_zstd_level(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(_smaller(r["s zstd 19"], r["s zstd 1"]), "yes", "zstd level 19 writes a smaller file than level 1")


def test_ec_gzip_level(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(_smaller(r["s gzip 9"], r["s gzip 1"]), "yes", "gzip level 9 writes a smaller file than level 1")


def test_ec_zstd_level_reads_back(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.hash(r["s z19 rows"], r["s rows"], "zstd level 19 reads back the compressible table")


def test_ec_text_types(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["text pyarrow"], r["text sql"],
                    "numeric, json and jsonb written as text with zstd read back through pyarrow as their text")


def test_ec_codec_case_insensitive(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["upper codecs"], "ZSTD in 2 row groups", "a codec name is read in any case: ZSTD writes ZSTD chunks")


def test_ec_server_form_codec(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["srv codecs"], "GZIP in 2 row groups", "through a server, compression gzip: every column chunk is GZIP")


def test_ec_server_form_reads_back(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.hash(r["srv read_parquet"], r["src"], "through a server, compression gzip: read_parquet returns the source rows")


@pytest.mark.parametrize("key,want,name", (
    ("brotli", "22023", "an unknown codec is refused (22023)"),
    ("lz4", "22023", "lz4 without _raw is refused (22023)"),
    ("zstd 0", "22023", "zstd level 0 is refused (22023)"),
    ("zstd 23", "22023", "zstd level 23 is refused (22023)"),
    ("gzip 10", "22023", "gzip level 10 is refused (22023)"),
    ("snappy 3", "22023", "a level for snappy, which has none, is refused (22023)"),
    ("null codec", "22004", "a null compression is refused (22004)"),
    ("null dict", "22004", "a null dictionary is refused (22004)"),
    ("p brotli", "22023", "parallel_export_parquet refuses an unknown codec (22023)"),
    ("p zstd 23", "22023", "parallel_export_parquet refuses zstd level 23 (22023)"),
))
def test_ec_refusals(request, expect, key, want, name):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r[f"refuse {key}"], want, name)


def test_ec_refusals_leave_no_file(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["left behind"], "0 files", "no refused export left a file behind")


def test_ec_positional_server(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["positional server"], "42704", "a positional third argument still names a server (42704)")


def test_ec_null_server(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["null server"], "22004", "a null server is still refused (22004)")


def test_ec_parallel_zstd_codec(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(_strip_rgs(r["p zstd codecs"]), "ZSTD",
                    "parallel_export_parquet with zstd: every column chunk of every part is ZSTD")


def test_ec_parallel_zstd_reads_back(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.hash(r["p zstd read_parquet"], r["src"],
                    "parallel_export_parquet with zstd: read_parquet over the parts returns the source rows")


def test_ec_parallel_default_snappy(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(_strip_rgs(r["p default codecs"]), "SNAPPY",
                    "parallel_export_parquet with no compression argument writes SNAPPY parts")


def test_ec_parallel_default_dictionary(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["p default dict"], DICTS,
                    "parallel_export_parquet with no dictionary argument dictionary-encodes the low-cardinality leaves")


def test_ec_parallel_dictionary_off(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(r["p nodict dict"], "none", "parallel_export_parquet with dictionary off writes no dictionary page")


def test_ec_parallel_lz4_reads_back(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.hash(r["p nodict read_parquet"], r["src"],
                    "parallel_export_parquet with lz4_raw: read_parquet over the parts returns the source rows")


def test_ec_parallel_level(request, expect):
    r = _readings(request, expect)
    if r is not None:
        expect.text(_smaller(r["p z19"], r["p z1"]), "yes",
                    "parallel_export_parquet applies the level: zstd level 19 parts are smaller than level 1")
