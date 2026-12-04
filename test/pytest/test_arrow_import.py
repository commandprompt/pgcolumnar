"""pgcolumnar.import_arrow: the pytest twin of `test/arrow_import.sh` (#1341). Every
check carries the shell's name.

The reverse of export_arrow: a round trip through our own writer against a
differential oracle, files a foreign producer (pyarrow) wrote, the documented lossy
mapping, and the refusals. Non-finite dates and timestamps and a decimal NaN used to
export as null; export_arrow refuses them since #2294. The four tests that need a pyarrow-written file decline
by name when pyarrow is absent, as their first outcome, and fail where PGC_REQUIRE
names it; the four that need no pyarrow always run, which is the shell's #1159
lesson (a suite that runs fewer checks reads exactly like one that has fewer).

Refusals are asserted by SQLSTATE, and where the shell does, by message too. Every
file lives in `server_dir`, because the backend opens it.
"""
import decimal
import os
import pathlib
import re
import struct
import threading

import pytest


def _one(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        row = cur.fetchone()
    return row[0] if row else None


def _run(conn, *sqls):
    with conn.cursor() as cur:
        for s in sqls:
            cur.execute(s)


def _state(conn, sql):
    """-> the SQLSTATE `sql` raised, or '00000'."""
    import psycopg
    try:
        _run(conn, sql)
        return "00000"
    except psycopg.Error as e:
        return e.sqlstate or "?"


def _refusal(conn, sql):
    """-> 'SQLSTATE message' of the error `sql` raised, or 'ok'."""
    import psycopg
    try:
        _run(conn, sql)
        return "ok"
    except psycopg.Error as e:
        return f"{e.sqlstate} {e.diag.message_primary}"


def _outcome(conn, sql):
    """-> the value `sql` returned, as text, or 'SQLSTATE message' of its error.

    The shell's ai_outcome: the check shows what the server did either way."""
    import psycopg
    try:
        return str(_one(conn, sql))
    except psycopg.Error as e:
        return f"{e.sqlstate} {e.diag.message_primary}"


def _notices(conn, sql):
    """-> the messages the server sent while running `sql`, errors included."""
    import psycopg
    got = []

    def keep(diag):
        got.append(diag.message_primary or "")

    conn.add_notice_handler(keep)
    try:
        _run(conn, sql)
    except psycopg.Error as e:
        got.append(e.diag.message_primary or "")
    finally:
        conn.remove_notice_handler(keep)
    return got


def _set_hash(conn, query):
    return _one(conn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY')"
                      f" FROM (SELECT _row::text AS t FROM ({query}) _row) _s")


def _write_stream(pa, path, table, options=None):
    with pa.ipc.new_stream(pa.OSFile(str(path), "wb"), table.schema, options=options) as w:
        w.write_table(table)


def test_a_round_trip_and_the_documented_lossy_mapping(pgc_conn, server_dir, expect):
    conn = pgc_conn
    arrow = server_dir / "rt.arrows"
    # 16 columns: the maximum export_arrow supports.
    _run(conn,
         "CREATE TABLE ri_src (id int, c int8, d float4, e float8, f bool, g text, h bytea, dt date,"
         " tm time, ts timestamp, tz timestamptz, u uuid, num numeric(20,4), numun numeric, j json,"
         " jb jsonb) USING pgcolumnar",
         "INSERT INTO ri_src SELECT s, s::int8*7, (s::float4/3), (s::float8/9), (s%2=0), 'row'||s,"
         " decode(lpad(to_hex(s),4,'0'),'hex'), DATE '2000-01-01' + s,"
         " TIME '00:00:00' + (s || ' seconds')::interval,"
         " TIMESTAMP '2001-01-01' + (s||' minutes')::interval,"
         " TIMESTAMPTZ '2001-01-01 00:00:00+00' + (s||' minutes')::interval,"
         " ('00000000-0000-0000-0000-' || lpad(to_hex(s),12,'0'))::uuid,"
         " (s::numeric/100)::numeric(20,4), (s::numeric/7), json_build_object('n', s),"
         " jsonb_build_object('n', s) FROM generate_series(1, 3000) s",
         # explicit NULLs and float NaN/Inf, which round trip exactly
         "INSERT INTO ri_src (id, d, e) VALUES (900001, NULL, NULL),"
         " (900002, 'NaN'::float4, 'Infinity'::float8), (900003, '-Infinity'::float4, 'NaN'::float8)")
    src_rows = _one(conn, "SELECT count(*) FROM ri_src")
    expect.num(_one(conn, f"SELECT pgcolumnar.export_arrow('ri_src', '{arrow}')"), src_rows, "export rows")
    _run(conn, "CREATE TABLE ri_dst (LIKE ri_src) USING pgcolumnar")
    expect.num(_one(conn, f"SELECT pgcolumnar.import_arrow('ri_dst', '{arrow}')"), src_rows, "import rows")
    expect.text(_set_hash(conn, "SELECT * FROM ri_dst"), _set_hash(conn, "SELECT * FROM ri_src"),
                "round trip identical")

    # non-finite date/timestamp and NaN numeric: these used to export as null, and the
    # import read them back as null. export_arrow now refuses them (#2294), so no export
    # holds them; test_arrow_export.py checks the refusals and the round trip.

    # argument validation, by SQLSTATE: 42809 wrong_object_type, 42804 datatype_mismatch
    _run(conn, "CREATE TABLE ri_heap (a bigint, b float8, c text) USING heap",
         "CREATE TABLE ri_wrong (a int) USING pgcolumnar")
    expect.text(_state(conn, f"SELECT pgcolumnar.import_arrow('ri_heap', '{arrow}')"), "42809",
                "reject non-columnar target")
    expect.text(_state(conn, f"SELECT pgcolumnar.import_arrow('ri_wrong', '{arrow}')"), "42804",
                "reject column-count mismatch")

    # What export_arrow writes (#1806): the IPC stream format, whose first word is
    # the 0xFFFFFFFF continuation marker, not the "ARROW1" of the IPC file format.
    expect.text(arrow.read_bytes()[:4].hex(), "ffffffff",
                "export_arrow writes the IPC stream format, not the ARROW1 file format (#1806)")

    # Lengths larger than the file are refused before they are allocated (#1806).
    bigmeta = server_dir / "bigmeta.arrows"
    bigmeta.write_bytes(struct.pack("<Ii", 0xFFFFFFFF, 1048576) + bytes(8))
    bigmeta.chmod(0o644)
    _run(conn, "CREATE TABLE ri_len (a int) USING pgcolumnar")
    expect.text(_refusal(conn, f"SELECT pgcolumnar.import_arrow('ri_len', '{bigmeta}')"),
                "XX001 columnar: malformed Arrow IPC file: metadata length 1048576 is larger than"
                " the 8 bytes left in the file",
                "a metadata length larger than the file is refused before it is allocated (#1806)")
    # a one-row export cut halfway through its only record-batch body
    one = server_dir / "one.arrows"
    _run(conn, "CREATE TABLE ri_one (a int) USING pgcolumnar", "INSERT INTO ri_one VALUES (7)",
         f"SELECT pgcolumnar.export_arrow('ri_one', '{one}')")
    d = one.read_bytes()
    p = 0
    for _ in range(2):  # the Schema message, then the RecordBatch metadata
        cont, mlen = struct.unpack_from("<Ii", d, p)
        assert cont == 0xFFFFFFFF, cont
        p += 8 + mlen
    body = len(d) - 8 - p
    bigbody = server_dir / "bigbody.arrows"
    bigbody.write_bytes(d[:p + body // 2])
    bigbody.chmod(0o644)
    _run(conn, "CREATE TABLE ri_body (a int) USING pgcolumnar")
    expect.text(_refusal(conn, f"SELECT pgcolumnar.import_arrow('ri_body', '{bigbody}')")
                + f"|{_one(conn, 'SELECT count(*) FROM ri_body')}",
                f"XX001 columnar: malformed Arrow IPC file: body length {body} is larger than"
                f" the {body // 2} bytes left in the file|0",
                "a body length larger than the rest of the file is refused before it is allocated (#1806)")
    # an IPC file whose footer length is larger than the file, or negative: the
    # one-row export wrapped in "ARROW1", 2 padding bytes, a 4-byte footer, the
    # footer length and "ARROW1"
    wrapped = b"ARROW1\0\0" + d + bytes(4)
    size = len(wrapped) + 10
    feet = []
    for name, flen in (("footlong.arrow", size), ("footneg.arrow", -1)):
        f = server_dir / name
        f.write_bytes(wrapped + struct.pack("<i", flen) + b"ARROW1")
        f.chmod(0o644)
        feet.append(f)
    _run(conn, "CREATE TABLE ri_foot (a int) USING pgcolumnar")
    expect.text(" / ".join(_outcome(conn, f"SELECT pgcolumnar.import_arrow('ri_foot', '{f}')") for f in feet)
                + f"|{_one(conn, 'SELECT count(*) FROM ri_foot')}",
                f"XX001 columnar: malformed Arrow IPC file: footer length {size} is out of range"
                " / XX001 columnar: malformed Arrow IPC file: footer length -1 is out of range|0",
                "an Arrow IPC file whose footer length is negative or larger than the file is refused as malformed"
                " (#1806)")


def test_a_file_pyarrow_wrote(pgc_conn, server_dir, expect):
    pa = expect.require_module("pyarrow", name="pyarrow import rows")
    if pa is None:
        return
    conn = pgc_conn
    pyf = server_dir / "foreign.arrows"
    _write_stream(pa, pyf, pa.table({
        "a": pa.array([1, 2, None, 4], pa.int64()),
        "b": pa.array([1.5, None, 3.5, 4.5], pa.float64()),
        "c": pa.array(["x", "y", "z", None], pa.string())}))
    _run(conn, "CREATE TABLE ri_for (a bigint, b float8, c text) USING pgcolumnar")
    expect.num(_one(conn, f"SELECT pgcolumnar.import_arrow('ri_for', '{pyf}')"), 4, "pyarrow import rows")
    expect.text(_one(conn, "SELECT string_agg(coalesce(a::text,'-')||'/'||coalesce(b::text,'-')||'/'||"
                           "coalesce(c,'-'), ',' ORDER BY a NULLS LAST) FROM ri_for"),
                "1/1.5/x,2/-/y,4/4.5/-,-/3.5/z", "pyarrow values")

    # The Arrow IPC FILE format (#1806), and Feather v2, which is the same format.
    tab = pa.table({
        "a": pa.array([1, 2, None, 4], pa.int64()),
        "b": pa.array([1.5, None, 3.5, 4.5], pa.float64()),
        "c": pa.array(["x", "y", "z", None], pa.string())})
    ipcfile = server_dir / "foreign.arrow"
    with pa.ipc.new_file(pa.OSFile(str(ipcfile), "wb"), tab.schema) as w:
        w.write_table(tab)

    def file_rows(table, path):
        """-> "<what import_arrow returned, or its error>|<values>", as the shell's ai_file_rows."""
        _run(conn, f"CREATE TABLE {table} (a bigint, b float8, c text) USING pgcolumnar")
        got = _outcome(conn, f"SELECT pgcolumnar.import_arrow('{table}', '{path}')")
        vals = _one(conn, "SELECT string_agg(coalesce(a::text,'-')||'/'||coalesce(b::text,'-')||'/'||"
                          f"coalesce(c,'-'), ',' ORDER BY a NULLS LAST) FROM {table}")
        return f"{got}|{vals or ''}"

    expect.text(file_rows("ri_ipcfile", ipcfile), "4|1/1.5/x,2/-/y,4/4.5/-,-/3.5/z",
                "an Arrow IPC file (ARROW1 magic) imports its rows (#1806)")
    nofooter = server_dir / "nofooter.arrow"
    nofooter.write_bytes(ipcfile.read_bytes()[:-10])
    nofooter.chmod(0o644)
    _run(conn, "CREATE TABLE ri_nofooter (a bigint, b float8, c text) USING pgcolumnar")
    expect.text(_refusal(conn, f"SELECT pgcolumnar.import_arrow('ri_nofooter', '{nofooter}')")
                + f"|{_one(conn, 'SELECT count(*) FROM ri_nofooter')}",
                "XX001 columnar: malformed Arrow IPC file: the file starts with ARROW1 but does not end with it|0",
                "an Arrow IPC file without its trailing magic is refused as malformed (#1806)")
    # the same file without the 8-byte end-of-stream marker before its footer; the
    # removed bytes lead the reading, so a builder that cut the wrong ones fails it
    raw = ipcfile.read_bytes()
    fstart = len(raw) - 10 - struct.unpack_from("<i", raw, len(raw) - 10)[0]
    noeos = server_dir / "noeos.arrow"
    noeos.write_bytes(raw[:fstart - 8] + raw[fstart:])
    noeos.chmod(0o644)
    expect.text(f"{raw[fstart - 8:fstart].hex()}|{file_rows('ri_noeos', noeos)}",
                "ffffffff00000000|4|1/1.5/x,2/-/y,4/4.5/-,-/3.5/z",
                "an Arrow IPC file without an end-of-stream marker before its footer imports its rows (#1806)")

    # Feather v2 last, so no check above depends on pyarrow.feather. It ships inside
    # pyarrow, which this test required first. A decline here would follow recorded
    # checks, which the harness refuses, so a missing feather fails the test.
    pafeather = expect.require_module("pyarrow.feather", name="a Feather v2 file imports its rows too (#1806)")
    if pafeather is None:
        return
    feather = server_dir / "foreign.feather"
    pafeather.write_feather(tab, str(feather), compression="uncompressed")
    expect.text(file_rows("ri_feather", feather), "4|1/1.5/x,2/-/y,4/4.5/-,-/3.5/z",
                "a Feather v2 file imports its rows too (#1806)")


def test_nanosecond_narrowing_is_reported_never_refused(pgc_conn, server_dir, expect):
    pa = expect.require_module("pyarrow", name="a lossy nanosecond file imports every row")
    if pa is None:
        return
    conn = pgc_conn
    s2000, noon = 946684800, 12 * 3600

    def ns(off):
        return pa.array([(s2000 + i) * 10**9 + off for i in range(4)], pa.timestamp("ns"))

    def us():
        return pa.array([(s2000 + i) * 10**6 for i in range(4)], pa.timestamp("us"))

    # TWO temporal columns over four rows, so VALUES that lose digits (8) differ from ROWS (4).
    _write_stream(pa, server_dir / "ns_lossy.arrows", pa.table({"ts": ns(123), "ts2": ns(123)}))
    _write_stream(pa, server_dir / "ns_exact.arrows", pa.table({"ts": ns(0), "ts2": ns(0)}))
    _write_stream(pa, server_dir / "us_plain.arrows", pa.table({"ts": us(), "ts2": us()}))
    # the time call site and the list recursion: 4 + 8 = 12 values, all 123ns past a boundary
    tm = pa.array([(noon + i) * 10**9 + 123 for i in range(4)], pa.time64("ns"))
    lst = pa.array([[(s2000 + i) * 10**9 + 123, (s2000 + i + 1) * 10**9 + 123] for i in range(4)],
                   pa.list_(pa.timestamp("ns")))
    _write_stream(pa, server_dir / "ns_deep.arrows", pa.table({"tm": tm, "lst": lst}))
    for t in ("ri_nsl", "ri_nse", "ri_usp"):
        _run(conn, f"CREATE TABLE {t} (ts timestamp, ts2 timestamp) USING pgcolumnar")
    nsl = _notices(conn, f"SELECT pgcolumnar.import_arrow('ri_nsl', '{server_dir / 'ns_lossy.arrows'}')")
    nse = _notices(conn, f"SELECT pgcolumnar.import_arrow('ri_nse', '{server_dir / 'ns_exact.arrows'}')")
    usp = _notices(conn, f"SELECT pgcolumnar.import_arrow('ri_usp', '{server_dir / 'us_plain.arrows'}')")

    expect.num(_one(conn, "SELECT count(*) FROM ri_nsl"), 4, "a lossy nanosecond file imports every row")
    expect.num(_one(conn, "SELECT count(*) FROM ri_nse"), 4, "so does a microsecond-exact nanosecond file")
    expect.num(_one(conn, "SELECT count(*) FROM ri_usp"), 4, "and a microsecond file")
    expect.num(sum("columnar.import_arrow: 8 values lost sub-microsecond precision" in m for m in nsl), 1,
               "the narrowing reports the number of VALUES that lost digits, not rows")
    expect.num(sum("import_arrow: 4 values lost" in m for m in nsl), 0, "and does not report the row count instead")

    _run(conn, "CREATE TABLE ri_nsd (tm time, lst timestamp[]) USING pgcolumnar")
    nsd = _notices(conn, f"SELECT pgcolumnar.import_arrow('ri_nsd', '{server_dir / 'ns_deep.arrows'}')")
    expect.num(sum("columnar.import_arrow: 12 values lost sub-microsecond precision" in m for m in nsd), 1,
               "a time64 column and a nested list are counted too, not just a top-level timestamp")
    expect.num(_one(conn, "SELECT count(*) FROM ri_nsd"), 4, "and that file imports every row as well")

    expect.num(sum("sub-microsecond" in m.lower() for m in nse), 0,
               "control: an ns file on microsecond boundaries reports nothing")
    expect.num(sum("sub-microsecond" in m.lower() for m in usp), 0, "control: a microsecond file reports nothing")
    expect.text(_one(conn, "SELECT string_agg(ts::text, ',' ORDER BY ts) FROM ri_nsl"),
                "2000-01-01 00:00:00,2000-01-01 00:00:01,2000-01-01 00:00:02,2000-01-01 00:00:03",
                "the narrowed values are floored to the microsecond")


def _matrix_fixtures(pa):
    """#2082: one file per Arrow type, two rows each, as the shell writes them.
    Every kept pairing must import, so the values suit each kept target: '10'
    parses as numeric, and the int64 rows are valid instants."""
    s2000us = 946684800 * 10**6
    return {
        "mx_i16": pa.array([7, -3], pa.int16()), "mx_i32": pa.array([7, -3], pa.int32()),
        "mx_i64": pa.array([s2000us, 1], pa.int64()), "mx_u64": pa.array([7, 3], pa.uint64()),
        "mx_f32": pa.array([1.5, -3], pa.float32()), "mx_f64": pa.array([1.5, -3], pa.float64()),
        "mx_bool": pa.array([True, False], pa.bool_()),
        "mx_utf8": pa.array(["10", "-3"], pa.string()), "mx_bin": pa.array([b"10", b"-3"], pa.binary()),
        "mx_lutf8": pa.array(["10", "-3"], pa.large_string()),
        "mx_lbin": pa.array([b"10", b"-3"], pa.large_binary()),
        "mx_d32": pa.array([10957, 10958], pa.date32()),
        "mx_t64": pa.array([43200 * 10**6, 1], pa.time64("us")),
        "mx_ts": pa.array([s2000us, 1], pa.timestamp("us")), "mx_dur": pa.array([5, 6], pa.duration("us")),
        "mx_dec": pa.array([decimal.Decimal(7), decimal.Decimal(-3)], pa.decimal128(10, 0)),
        "mx_fsb16": pa.array([b"0123456789abcdef", b"fedcba9876543210"], pa.binary(16)),
        "mx_null": pa.array([None, None], pa.null()),
        # No kept target. Main read it into bigint as raw bytes: 8589934593.
        "mx_iv": pa.array([(1, 2, 3000), (0, 5, 7000)], pa.month_day_nano_interval()),
    }


# The documented pairings (docs/limitations.md, docs/sql-reference.md): each must
# import, and every other file-by-target pair must be refused with 42804.
_MX_FILES = ("mx_i16", "mx_i32", "mx_i64", "mx_u64", "mx_f32", "mx_f64", "mx_bool", "mx_utf8", "mx_bin",
             "mx_lutf8", "mx_lbin", "mx_d32", "mx_t64", "mx_ts", "mx_dur", "mx_dec", "mx_fsb16", "mx_null",
             "mx_iv")
_MX_TARGETS = ("smallint", "int", "bigint", "float4", "float8", "bool", "text", "bytea", "date", "time",
               "timestamp", "timestamptz", "uuid", "numeric(10,0)", "numeric", "numeric(50,2)", "varchar",
               "json", "jsonb")
_MX_KEPT = {
    ("mx_i16", "smallint"), ("mx_i32", "int"), ("mx_i64", "bigint"), ("mx_i64", "timestamp"),
    ("mx_i64", "timestamptz"), ("mx_f32", "float4"), ("mx_f64", "float8"), ("mx_bool", "bool"),
    ("mx_utf8", "text"), ("mx_utf8", "bytea"), ("mx_utf8", "numeric"), ("mx_utf8", "numeric(50,2)"),
    ("mx_utf8", "varchar"), ("mx_utf8", "json"), ("mx_utf8", "jsonb"),
    ("mx_bin", "text"), ("mx_bin", "bytea"), ("mx_bin", "numeric"), ("mx_bin", "numeric(50,2)"),
    ("mx_bin", "varchar"), ("mx_bin", "json"), ("mx_bin", "jsonb"),
    ("mx_lutf8", "text"), ("mx_lutf8", "bytea"), ("mx_lutf8", "numeric"), ("mx_lutf8", "numeric(50,2)"),
    ("mx_lutf8", "varchar"), ("mx_lutf8", "json"), ("mx_lutf8", "jsonb"),
    ("mx_lbin", "text"), ("mx_lbin", "bytea"), ("mx_lbin", "numeric"), ("mx_lbin", "numeric(50,2)"),
    ("mx_lbin", "varchar"), ("mx_lbin", "json"), ("mx_lbin", "jsonb"),
    ("mx_d32", "date"), ("mx_t64", "time"), ("mx_ts", "timestamp"), ("mx_ts", "timestamptz"),
    ("mx_dur", "bigint"), ("mx_dec", "numeric(10,0)"), ("mx_fsb16", "uuid"),
}


def _temporal_fixtures(pa, out):
    """The shell's fixture files, written the same ways: raw-byte packing for the
    temporal carriers and pa.array for the #881 parameter cases."""
    s2000, noon = 946684800, 12 * 3600
    cases = {
        "tu_date32": (pa.date32(), s2000 // 86400), "tu_date64": (pa.date64(), s2000 * 1000),
        "tu_ts_s": (pa.timestamp("s"), s2000), "tu_ts_ms": (pa.timestamp("ms"), s2000 * 1000),
        "tu_ts_us": (pa.timestamp("us"), s2000 * 1000000), "tu_ts_ns": (pa.timestamp("ns"), s2000 * 1000000000),
        "tu_t64_us": (pa.time64("us"), noon * 1000000), "tu_t64_ns": (pa.time64("ns"), noon * 1000000000),
        "tu_t32_s": (pa.time32("s"), noon), "tu_t32_ms": (pa.time32("ms"), noon * 1000),
        "tu_ts_s_ovf": (pa.timestamp("s"), 2**63 - 1), "tu_ts_ms_far": (pa.timestamp("ms"), -300000000000000),
        "tu_d64_frac": (pa.date64(), 86400001), "tu_d64_neg": (pa.date64(), -1),
        "tu_t64_ns_ovf": (pa.time64("ns"), 25 * 3600 * 10**9),
        "tu_ts_ns_trunc": (pa.timestamp("ns"), s2000 * 10**9 + 1500),
        "tu_t64_ns_neg": (pa.time64("ns"), -500), "tu_ts_ns_neg": (pa.timestamp("ns"), -1500),
        "tu_d32_far": (pa.date32(), 2**31 - 1), "tu_d32_past": (pa.date32(), -2**31),
        "tu_d64_far": (pa.date64(), 2**62), "tu_t64_plain": (pa.time64("us"), noon * 10**6),
    }
    for name, (typ, v) in cases.items():
        raw = struct.pack("<i" if typ.bit_width == 32 else "<q", v)
        arr = pa.Array.from_buffers(typ, 1, [None, pa.py_buffer(raw)])
        _write_stream(pa, out / f"{name}.arrows", pa.table({"v": arr}))
    extra = {
        "tu_u64": pa.array([2**63 + 5], pa.uint64()), "tu_i32": pa.array([7], pa.int32()),
        "tu_i64": pa.array([7], pa.int64()), "tu_f32": pa.array([1.5], pa.float32()),
        "tu_f64": pa.array([1.5], pa.float64()),
        "tu_d102": pa.array([decimal.Decimal("1.25")], pa.decimal128(10, 2)),
        "tu_d204": pa.array([decimal.Decimal("1.25")], pa.decimal128(20, 4)),
        "tu_fsb32": pa.array([b"0123456789abcdef0123456789abcdef"], pa.binary(32)),
        "tu_fsb16": pa.array([b"0123456789abcdef"], pa.binary(16)),
        # #2081: the same three values in every Decimal bit width
        **{f"tu_dw{bits}": pa.array([decimal.Decimal(x) for x in ("1.25", "2.50", "-3.75")], ty)
           for bits, ty in ((128, pa.decimal128(10, 2)), (256, pa.decimal256(10, 2)),
                            (64, pa.decimal64(10, 2)), (32, pa.decimal32(9, 2)))},
        "tu_int64_ts": pa.array([946684800 * 10**6], pa.int64()),
        # three date32 rows: a 12-byte buffer a stride-8 decoder runs off the end of
        "tu_d32_3": pa.array([10957, 10958, 10959], pa.date32()),
        # #2082: a file whose type family differs from the column's
        "tu_utf8": pa.array(["10"]), "tu_bin": pa.array([b"ab"], pa.binary()),
        "tu_bool": pa.array([True], pa.bool_()),
        "tu_lf64": pa.array([[1.5]], pa.list_(pa.float64())),
        # a struct whose one field is float64, and one whose field is a decimal
        "tu_sf64": pa.array([{"a": 1.5}, {"a": -2.0}], pa.struct([("a", pa.float64())])),
        "tu_sdec": pa.array([{"a": decimal.Decimal(7)}, {"a": decimal.Decimal(-3)}],
                            pa.struct([("a", pa.decimal128(10, 0))])),
        # two rows each, so 64-bit offsets read as 32-bit store a wrong value
        "tu_lstr": pa.array(["a", "b"], pa.large_string()),
        "tu_lbin": pa.array([b"a", b"b"], pa.large_binary()),
        "tu_dur": pa.array([5, 6], pa.duration("s")), "tu_null": pa.array([None, None], pa.null()),
    }
    extra.update(_matrix_fixtures(pa))
    for name, arr in extra.items():
        _write_stream(pa, out / f"{name}.arrows", pa.table({"v": arr}))
    ns = s2000 * 10**9
    _write_stream(pa, out / "tu_list_ns.arrows", pa.table({"v": pa.array([[ns]], pa.list_(pa.timestamp("ns")))}))
    st = pa.array([{"a": 7, "b": ns}], pa.struct([("a", pa.int32()), ("b", pa.timestamp("ns"))]))
    _write_stream(pa, out / "tu_struct_ns.arrows", pa.table({"v": st}))


def test_a_dictionary_encoded_file_imports(pgc_conn, server_dir, expect):
    """The reader refused a DictionaryBatch with 0A000 until #2117; it decodes it now.
    A test of its own, so a red here does not hide the compressed arm's."""
    pa = expect.require_module(
        "pyarrow", name="a dictionary-encoded file imports its values, where it was refused with 0A000 (#2117)")
    if pa is None:
        return
    conn = pgc_conn
    _write_stream(pa, server_dir / "dict.arrows", pa.table({"c": pa.array(["a", "b", "a", "b"]).dictionary_encode()}))
    _run(conn, "CREATE TABLE ri_d (c text) USING pgcolumnar")
    expect.text(_refusal(conn, f"SELECT pgcolumnar.import_arrow('ri_d', '{server_dir / 'dict.arrows'}')")
                + f"|{_one(conn, 'SELECT string_agg(c, chr(44) ORDER BY c) FROM ri_d')}",
                "ok|a,a,b,b",
                "a dictionary-encoded file imports its values, where it was refused with 0A000 (#2117)")


def test_a_compressed_body_imports(pgc_conn, server_dir, expect):
    """Refused with 0A000 until #2117; decompressed now."""
    pa = expect.require_module(
        "pyarrow", name="a compressed record-batch body imports its values, where it was refused with 0A000 (#2117)")
    if pa is None:
        return
    conn = pgc_conn
    codec = next((c for c in ("zstd", "lz4") if pa.Codec.is_available(c)), None)
    zipf = server_dir / "compressed.arrows"
    if codec:
        _write_stream(pa, zipf, pa.table({"a": pa.array(range(1000), pa.int64())}),
                      options=pa.ipc.IpcWriteOptions(compression=codec))
    _run(conn, "CREATE TABLE ri_z (a bigint) USING pgcolumnar")
    expect.text("codec" if codec in ("zstd", "lz4") else f"none ({codec})", "codec",
                "premise: this pyarrow writes a compressed body (zstd or lz4)")
    expect.text(_refusal(conn, f"SELECT pgcolumnar.import_arrow('ri_z', '{zipf}')")
                + f"|{_one(conn, 'SELECT count(*) || chr(47) || sum(a) FROM ri_z')}",
                "ok|1000/499500",
                "a compressed record-batch body imports its values, where it was refused with 0A000 (#2117)")


def test_the_refusals_and_every_temporal_carrier(pgc_conn, server_dir, expect):
    pa = expect.require_module("pyarrow", name="premise: the exporter's own timestamp unit still imports correctly")
    if pa is None:
        return
    conn = pgc_conn

    _temporal_fixtures(pa, server_dir)

    def tu_value(fixture, pgtype):
        import psycopg
        _run(conn, "DROP TABLE IF EXISTS tu_t", f"CREATE TABLE tu_t (v {pgtype}) USING pgcolumnar")
        try:
            _run(conn, f"SELECT pgcolumnar.import_arrow('tu_t', '{server_dir / (fixture + '.arrows')}')")
        except psycopg.Error:
            return "IMPORT-FAILED"
        return _one(conn, "SELECT v::text FROM tu_t LIMIT 1") or ""

    def tu_state(fixture, pgtype):
        _run(conn, "DROP TABLE IF EXISTS tu_t", f"CREATE TABLE tu_t (v {pgtype}) USING pgcolumnar")
        return _state(conn, f"SELECT pgcolumnar.import_arrow('tu_t', '{server_dir / (fixture + '.arrows')}')")

    # PREMISES: our own exporter's units round-trip, or every value arm could pass
    # on a reader that rejects everything.
    expect.text(tu_value("tu_ts_us", "timestamp"), "2000-01-01 00:00:00",
                "premise: the exporter's own timestamp unit still imports correctly")
    expect.text(tu_value("tu_t64_us", "time"), "12:00:00", "premise: and its own time unit does too")
    expect.text(tu_value("tu_date32", "date"), "2000-01-01",
                "premise: and a date32 carrier, which shares Arrow's tag 8 with date64")
    expect.text(tu_value("tu_date64", "date"), "2000-01-01", "a date64 carrier decodes to the date it holds (#864)")
    expect.text(tu_value("tu_ts_s", "timestamp"), "2000-01-01 00:00:00",
                "a timestamp in seconds decodes to the instant it holds (#865)")
    expect.text(tu_value("tu_ts_ms", "timestamp"), "2000-01-01 00:00:00",
                "a timestamp in milliseconds decodes to the instant it holds (#865)")
    expect.text(tu_value("tu_ts_ns", "timestamp"), "2000-01-01 00:00:00",
                "a timestamp in nanoseconds decodes to the instant it holds (#865)")
    expect.text(tu_value("tu_t64_ns", "time"), "12:00:00", "a time64 in nanoseconds decodes to the time it holds (#865)")
    expect.text(tu_value("tu_t32_s", "time"), "12:00:00", "a time32 in seconds decodes to the time it holds (#865)")
    expect.text(tu_value("tu_t32_ms", "time"), "12:00:00",
                "a time32 in milliseconds decodes to the time it holds (#865)")

    # the guards the unit fix introduced; 22008 is datetime_field_overflow
    expect.text(tu_state("tu_ts_us", "timestamp"), "00000",
                "premise: a well-formed import reports 00000, so the probe reads success")
    expect.text(tu_state("tu_ts_s_ovf", "timestamp"), "22008", "a second count that overflows on scaling is refused, not wrapped")
    expect.text(tu_state("tu_ts_ms_far", "timestamp"), "22008", "a timestamp before PostgreSQL's range is refused")
    expect.text(tu_state("tu_t64_ns_ovf", "time"), "22008", "a time past midnight is refused")
    expect.text(tu_value("tu_d64_frac", "date"), "1970-01-02", "a date64 instant mid-day reports the day it falls in")
    expect.text(tu_value("tu_d64_neg", "date"), "1969-12-31", "a date64 instant before the epoch floors rather than truncating")
    expect.text(tu_value("tu_ts_ns_trunc", "timestamp"), "2000-01-01 00:00:00.000001",
                "a nanosecond timestamp truncates to microseconds")
    expect.text(tu_value("tu_ts_ns_neg", "timestamp"), "1969-12-31 23:59:59.999998",
                "a nanosecond timestamp before the epoch floors rather than truncating")
    expect.text(tu_state("tu_t64_ns_neg", "time"), "22008", "a negative nanosecond time is refused, not narrowed into midnight")
    expect.text(tu_state("tu_d32_far", "date"), "22008", "a date32 past PostgreSQL's last date is refused")
    expect.text(tu_state("tu_d32_past", "date"), "22008", "a date32 before PostgreSQL's first date is refused")
    expect.text(tu_state("tu_d64_far", "date"), "22008", "a date64 past PostgreSQL's last date is refused")

    # the file's declared type must match the target's
    targets = ("bigint", "uuid", "time", "numeric(20,4)", "timestamp")
    expect.num(len(targets), 5, "premise: the date32 sweep covers five target types")
    for target in targets:
        expect.text(tu_state("tu_d32_3", target), "42804",
                    f"a date32 file is refused for a {target} column, not read past its buffer")
    expect.text(tu_state("tu_t64_plain", "date"), "42804", "a time64 file is refused for a date column, not stored as year 687342")
    expect.text(tu_state("tu_ts_us", "date"), "42804", "a timestamp file is refused for a date column")
    expect.text(tu_state("tu_date64", "timestamp"), "42804", "a date64 file is refused for a timestamp column")

    # the file's own Int/Float/Decimal parameters (#881)
    expect.text(tu_state("tu_u64", "bigint"), "42804", "a uint64 file is refused for bigint (#881)")
    expect.text(tu_state("tu_i64", "int"), "42804", "an int64 file is refused for a 4-byte int (#881)")
    expect.text(tu_state("tu_i32", "bigint"), "42804", "an int32 file is refused for bigint (#881)")
    expect.text(tu_state("tu_f32", "float8"), "42804", "a float32 file is refused for float8 (#881)")
    expect.text(tu_state("tu_i64", "bigint"), "00000", "control: a matching int64 file imports into bigint")
    expect.text(tu_state("tu_i32", "int"), "00000", "control: a matching int32 file imports into int")
    expect.text(tu_state("tu_f64", "float8"), "00000", "control: a matching float64 file imports into float8")
    expect.text(tu_state("tu_f32", "float4"), "00000", "control: a matching float32 file imports into float4")
    expect.text(tu_state("tu_fsb32", "uuid"), "42804", "a wider fixed-size binary is refused for uuid (#881)")
    expect.text(tu_state("tu_fsb16", "uuid"), "00000", "control: a 16-byte fixed-size binary imports into uuid")
    expect.text(tu_state("tu_d102", "numeric(20,4)"), "42804", "a decimal at another scale is refused (#881)")
    expect.text(tu_state("tu_d204", "numeric(20,4)"), "00000", "control: a matching decimal imports")
    # the Decimal bit width (#2081): the reader decodes 16-byte decimal128 only, and a
    # 32-byte decimal256 buffer is long enough to be read at the wrong offsets
    st = tu_state("tu_dw128", "numeric(10,2)")
    vals = _one(conn, "SELECT string_agg(v::text, ',') FROM tu_t")
    expect.text(f"{st}|{vals}", "00000|1.25,2.50,-3.75",
                "control: a 3-row decimal128 file imports every value (#2081)")
    st = tu_state("tu_dw256", "numeric(10,2)")
    expect.text(f"{st}|{_one(conn, 'SELECT count(*) FROM tu_t')}", "42804|0",
                "a decimal256 file is refused, not read at a 16-byte stride (#2081)")
    expect.text(tu_state("tu_dw64", "numeric(10,2)"), "42804", "a decimal64 file is refused as a width mismatch (#2081)")
    expect.text(tu_state("tu_dw32", "numeric(10,2)"), "42804", "a decimal32 file is refused as a width mismatch (#2081)")
    tu_state("tu_u64", "bigint")
    expect.num(_one(conn, "SELECT count(*) FROM tu_t"), 0, "and a refused import leaves the target empty")
    expect.text(tu_state("tu_int64_ts", "timestamp"), "00000",
                "control: a non-temporal tag is not caught by the temporal refusal")

    # the unit on a nested field
    expect.text(tu_value("tu_list_ns", "timestamp[]"), '{"2000-01-01 00:00:00"}',
                "a list element's nanosecond unit is honoured, not just the top level")
    _run(conn, "DROP TYPE IF EXISTS tu_st CASCADE", "CREATE TYPE tu_st AS (a int, b timestamp)")
    expect.text(tu_value("tu_struct_ns", "tu_st"), '(7,"2000-01-01 00:00:00")',
                "a struct field's nanosecond unit is honoured at child index 1")


def test_a_file_of_another_type_family_is_refused_by_type(pgc_conn, server_dir, expect):
    """#2082: the #881 parameter checks ran only within a type family. Across
    families the reader copied the file's bytes as the column's type, so float64
    1.5 into bigint stored 4609434218613702656, and three strings into bigint failed
    with XX001, calling a valid file malformed. Each pairing is refused by type."""
    pa = expect.require_module("pyarrow", name="a float64 file is refused for bigint (#2082)")
    if pa is None:
        return
    conn = pgc_conn
    _temporal_fixtures(pa, server_dir)

    def state(fixture, pgtype):
        _run(conn, "DROP TABLE IF EXISTS cf_t", f"CREATE TABLE cf_t (v {pgtype}) USING pgcolumnar")
        return _state(conn, f"SELECT pgcolumnar.import_arrow('cf_t', '{server_dir / (fixture + '.arrows')}')")

    expect.text(state("tu_f64", "bigint"), "42804", "a float64 file is refused for bigint (#2082)")
    expect.text(state("tu_i64", "float8"), "42804", "an int64 file is refused for float8 (#2082)")
    expect.text(state("tu_f32", "int"), "42804", "a float32 file is refused for a 4-byte int (#2082)")
    expect.text(state("tu_d102", "uuid"), "42804", "a decimal file is refused for uuid (#2082)")
    expect.text(state("tu_f64", "timestamp"), "42804", "a float64 file is refused for timestamp (#2082)")
    expect.text(state("tu_i32", "timestamp"), "42804", "an int32 file is refused for timestamp (#2082)")
    expect.text(state("tu_i32", "bool"), "42804", "an int32 file is refused for bool (#2082)")
    expect.text(state("tu_utf8", "bigint"), "42804",
                "a string file is refused for bigint, not called malformed (#2082)")
    expect.text(state("tu_bool", "int"), "42804", "a boolean file is refused for a 4-byte int (#2082)")
    expect.text(state("tu_lf64", "bigint[]"), "42804",
                "a list of float64 is refused for a bigint[] column (#2082)")
    state("tu_f64", "bigint")
    expect.num(_one(conn, "SELECT count(*) FROM cf_t"), 0,
               "and a cross-family refusal leaves the target empty (#2082)")

    def value(fixture, pgtype):
        st = state(fixture, pgtype)
        return _one(conn, "SELECT v::text FROM cf_t LIMIT 1") if st == "00000" else st

    expect.text(value("tu_int64_ts", "timestamp"), "2000-01-01 00:00:00",
                "control: an int64 file still imports into timestamp as microseconds (#2082)")
    expect.text(value("tu_utf8", "bytea"), "\\x3130",
                "control: a string file still imports into bytea (#2082)")
    expect.text(value("tu_bin", "text"), "ab", "control: a binary file still imports into text (#2082)")

    def values(fixture, pgtype):
        st = state(fixture, pgtype)
        return _one(conn, "SELECT string_agg(v::text, ',' ORDER BY v) FROM cf_t") if st == "00000" else st

    # Tags outside those families: on main a duration into int stored 5 and 0,
    # and a null-type column and a binary into numeric(5,2) failed with XX001.
    expect.text(state("tu_dur", "int"), "42804",
                "a duration file is refused for a 4-byte int, not read at half width (#2082)")
    expect.text(state("tu_null", "text"), "42804",
                "a null-type file is refused for text, not called malformed (#2082)")
    expect.text(state("tu_bin", "numeric(5,2)"), "42804",
                "a binary file is refused for a numeric(5,2) column, not called malformed (#2082)")
    # The message names the declared type with its typmod; format_type_be said
    # "type numeric", which hid why a binary that reads into numeric is refused.
    expect.text(_refusal(conn, f"SELECT pgcolumnar.import_arrow('cf_t', '{server_dir / 'tu_bin.arrows'}')"),
                '42804 Arrow column "v" holds a binary, which pgcolumnar.import_arrow cannot read into type '
                'numeric(5,2)',
                "the refusal names the target as numeric(5,2), with its typmod (#2082)")
    expect.text(values("tu_dur", "bigint"), "5,6",
                "control: a duration file still imports into bigint as its count (#2082)")


def _large_values(pgc_conn, server_dir, expect, name, fixture, pgtype):
    """-> every value `fixture` stores in a `pgtype` column, sorted, comma-joined, or
    the import's SQLSTATE; None after declining by `name` without pyarrow."""
    pa = expect.require_module("pyarrow", name=name)
    if pa is None:
        return None
    _temporal_fixtures(pa, server_dir)
    _run(pgc_conn, "DROP TABLE IF EXISTS lg_t", f"CREATE TABLE lg_t (v {pgtype}) USING pgcolumnar")
    st = _state(pgc_conn, f"SELECT pgcolumnar.import_arrow('lg_t', '{server_dir / (fixture + '.arrows')}')")
    return _one(pgc_conn, "SELECT string_agg(v::text, ',' ORDER BY v) FROM lg_t") if st == "00000" else st


# On main a large string ['a','b'] into text stored '' and 'a', and a large binary
# into bytea '\x' and '\x61': the 64-bit offsets were read as 32-bit ones. #2082
# refused both, and #2119 reads their offsets. One test each, so one red cannot hide
# the other.
def test_a_large_string_file_imports_into_text(pgc_conn, server_dir, expect):
    name = "a large string file imports into text with its values, not read with short offsets (#2119)"
    got = _large_values(pgc_conn, server_dir, expect, name, "tu_lstr", "text")
    if got is not None:
        expect.text(got, "a,b",
                    "a large string file imports into text with its values, not read with short offsets (#2119)")


def test_a_large_binary_file_imports_into_bytea(pgc_conn, server_dir, expect):
    name = "a large binary file imports into bytea with its values, not read with short offsets (#2119)"
    got = _large_values(pgc_conn, server_dir, expect, name, "tu_lbin", "bytea")
    if got is not None:
        expect.text(got, "\\x61,\\x62",
                    "a large binary file imports into bytea with its values, not read with short offsets (#2119)")


def test_a_struct_field_of_another_type_family_is_refused_by_type(pgc_conn, server_dir, expect):
    """#2082: a struct field is checked by its own type, as a top-level column
    is. No check pinned that: with a two-token change that skips the type check
    for struct fields only, every other check stayed green, and struct<a: float64>
    1.5, -2.0 into a composite (a bigint) stored (4609434218613702656) and
    (-4611686018427387904), and struct<a: decimal128(10,0)> 7, -3 stored (7), (0)."""
    pa = expect.require_module(
        "pyarrow", name="a struct field of float64 is refused for a composite (a bigint) field (#2082)")
    if pa is None:
        return
    conn = pgc_conn
    _temporal_fixtures(pa, server_dir)
    _run(conn, "DROP TYPE IF EXISTS tu_sb CASCADE", "CREATE TYPE tu_sb AS (a bigint)")

    def state(fixture):
        _run(conn, "DROP TABLE IF EXISTS sf_t", "CREATE TABLE sf_t (v tu_sb) USING pgcolumnar")
        return _state(conn, f"SELECT pgcolumnar.import_arrow('sf_t', '{server_dir / (fixture + '.arrows')}')")

    expect.text(state("tu_sf64"), "42804",
                "a struct field of float64 is refused for a composite (a bigint) field (#2082)")
    expect.text(state("tu_sdec"), "42804",
                "a struct field of decimal128(10,0) is refused for a composite (a bigint) field (#2082)")


def test_every_arrow_type_meets_its_documented_targets(pgc_conn, server_dir, expect):
    """#2082: the checks above sample arrow_tag_fits_kind. These pin each of its
    rows. Each of the first four is a row a one-line mutant could change with
    every sampled check green: the decimal and fixed-size binary rows could
    accept bigint and store raw bytes, and the int16 and int64 rows could drop
    smallint or timestamptz and refuse a documented pairing."""
    pa = expect.require_module("pyarrow", name="a decimal128(10,0) file is refused for bigint (#2082)")
    if pa is None:
        return
    conn = pgc_conn
    _temporal_fixtures(pa, server_dir)

    def state(fixture, pgtype):
        _run(conn, "DROP TABLE IF EXISTS mx_t", f"CREATE TABLE mx_t (v {pgtype}) USING pgcolumnar")
        return _state(conn, f"SELECT pgcolumnar.import_arrow('mx_t', '{server_dir / (fixture + '.arrows')}')")

    def values(fixture, pgtype):
        st = state(fixture, pgtype)
        return _one(conn, "SELECT string_agg(v::text, ',' ORDER BY v) FROM mx_t") if st == "00000" else st

    expect.text(state("mx_dec", "bigint"), "42804", "a decimal128(10,0) file is refused for bigint (#2082)")
    expect.text(state("mx_fsb16", "bigint"), "42804", "a 16-byte fixed-size binary is refused for bigint (#2082)")
    expect.text(values("mx_i16", "smallint"), "-3,7", "control: an int16 file still imports into smallint (#2082)")
    _run(conn, "SET timezone = 'UTC'")
    expect.text(values("mx_i64", "timestamptz"), "1970-01-01 00:00:00.000001+00,2000-01-01 00:00:00+00",
                "control: an int64 file still imports into timestamptz as microseconds (#2082)")

    bad = []
    for f in _MX_FILES:
        for t in _MX_TARGETS:
            want = "00000" if (f, t) in _MX_KEPT else "42804"
            got = state(f, t)
            if got != want:
                bad.append(f"{f}:{t}={got}")
    expect.text(" ".join(bad) or "none", "none",
                "every Arrow type imports into its documented targets and no other (#2082)")


def test_an_import_maintains_the_tables_indexes(pgc_conn, server_dir, expect):
    """#153: table_tuple_insert writes the row and nothing else, so an importer must
    maintain indexes itself. The two access paths are compared on one predicate."""
    conn = pgc_conn
    ixfile = server_dir / "ix_roundtrip.arrows"
    _run(conn, "CREATE TABLE ix_src (id int, v text) USING pgcolumnar",
         "INSERT INTO ix_src SELECT g, 'v' || g FROM generate_series(1, 3000) g",
         f"SELECT pgcolumnar.export_arrow('ix_src', '{ixfile}')",
         "CREATE TABLE ix_tgt (id int, v text) USING pgcolumnar",
         "CREATE INDEX ix_tgt_id ON ix_tgt (id)",
         f"SELECT pgcolumnar.import_arrow('ix_tgt', '{ixfile}')")
    # enable_seqscan alone leaves the columnar custom scan cheapest, so the index
    # was never consulted; enable_custom_scan takes that path out, and the plan is asserted.
    idx_on = ("SET enable_seqscan = off", "SET pgcolumnar.enable_custom_scan = off")
    idx_off = ("RESET enable_seqscan", "RESET pgcolumnar.enable_custom_scan")
    seq_on = ("SET enable_indexscan = off", "SET enable_bitmapscan = off", "SET enable_indexonlyscan = off")
    seq_off = ("RESET enable_indexscan", "RESET enable_bitmapscan", "RESET enable_indexonlyscan")

    def under(on, off, sql):
        _run(conn, *on)
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
                return cur.fetchall()
        finally:
            _run(conn, *off)

    q100 = "SELECT count(*) FROM ix_tgt WHERE id BETWEEN 100 AND 199"
    plan = "\n".join(r[0] for r in under(idx_on, idx_off, f"EXPLAIN (COSTS OFF) {q100}"))
    expect.text("yes" if re.search(r"index.*scan", plan, re.I) else "no", "yes",
                "the index-scan check really uses the index")
    idx_n = under(idx_on, idx_off, q100)[0][0]
    seq_n = under(seq_on, seq_off, q100)[0][0]
    expect.num(idx_n, seq_n, "import into an indexed table: both scans agree")
    expect.num(seq_n, 100, "import into an indexed table: the rows are there")
    expect.num(under(idx_on, idx_off, "SELECT count(*) FROM ix_tgt WHERE id = 2222")[0][0], 1,
               "import into an indexed table: a point lookup finds its row")

    _run(conn, "CREATE TABLE ix_uq (id int, v text) USING pgcolumnar",
         "CREATE UNIQUE INDEX ix_uq_id ON ix_uq (id)",
         f"SELECT pgcolumnar.import_arrow('ix_uq', '{ixfile}')")
    expect.text(_state(conn, f"SELECT pgcolumnar.import_arrow('ix_uq', '{ixfile}')"), "23505",
                "importing the same keys twice raises unique_violation")
    expect.num(_one(conn, "SELECT count(*) FROM ix_uq"), 3000, "the failed second import left the row count alone")

    _run(conn, "CREATE TABLE ix_part (id int, v text) USING pgcolumnar",
         "CREATE INDEX ix_part_id ON ix_part (id) WHERE id <= 500",
         f"SELECT pgcolumnar.import_arrow('ix_part', '{ixfile}')")
    expect.num(under(idx_on, idx_off, "SELECT count(*) FROM ix_part WHERE id BETWEEN 100 AND 199")[0][0], 100,
               "partial index covers its rows after import")


def test_a_fifo_is_refused_not_a_hang(pgc_conn, pgc_cluster, server_dir, expect):
    """#686/#644: fopen("rb") on a FIFO blocks in open(2), and SA_RESTART carries the
    block through a cancel, so only a wall clock can tell a hang. The call runs on a
    connection of its own in a thread; past 5 s it is a HANG, and the FIFO is then
    opened here so the backend can return."""
    import psycopg
    conn = pgc_conn
    schema = _one(conn, "SELECT current_schema()")
    _run(conn, "CREATE TABLE ia_fifo (a int) USING pgcolumnar")
    fifo = server_dir / "ia.fifo"
    os.mkfifo(fifo)
    os.chmod(fifo, 0o666)
    got = {}

    def call():
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
            c.execute(f'SET search_path TO "{schema}", pgcolumnar, public')
            got["state"] = _state(c, f"SELECT pgcolumnar.import_arrow('ia_fifo', '{fifo}')")

    t = threading.Thread(target=call)
    t.start()
    t.join(5)
    if t.is_alive():
        fd = os.open(fifo, os.O_RDWR | os.O_NONBLOCK)
        os.close(fd)
        t.join(30)
        got["state"] = "HANG"
    expect.text(got.get("state", "no result"), "XX001", "import_arrow on a FIFO is refused, not a hang (XX001)")
    expect.num(_one(conn, "SELECT 1"), 1, "backend still up after the import_arrow FIFO refusal")


REMOTE_S3 = "s3://pgc-test/f1886/m.arrow"
REMOTE_HTTP = "http://127.0.0.1:9/f1886/m.arrow"
REMOTE_OTHER = ("https://127.0.0.1:9/f1886/m.arrow", "gs://pgc-test/f1886/m.arrow",
                "az://pgc-test/f1886/m.arrow", "S3://pgc-test/f1886/m.arrow")
ENDPOINT_9 = '42501 columnar: endpoint "127.0.0.1:9" is not in pgcolumnar.objstore_allowed_endpoints'


def _remote_error(conn, sql):
    """-> 'SQLSTATE message' of the error `sql` raised, or 'no error (...)'."""
    import psycopg
    try:
        return f"no error ({_one(conn, sql)})"
    except psycopg.Error as e:
        return f"{e.sqlstate} {e.diag.message_primary}"


def _no_endpoint(url):
    return f'28000 columnar: reading "{url}" requires AWS_ENDPOINT_URL in the server environment'


def _remote_tables(conn):
    _run(conn, "CREATE TABLE IF NOT EXISTS ia_rem (a int) USING pgcolumnar",
         "CREATE TABLE IF NOT EXISTS ia_rem_heap (a int) USING heap")


# #2121: import_arrow refused every URL with 0A000 (#1886, #1918). It now reads an
# object-store URL through the module, as the Parquet readers do. The cluster has no
# AWS_* in its environment and the default allow-list, so each URL meets the module's
# own refusal, which names what is missing: that is the evidence the URL reached the
# module. Each arm is a test of its own, so one red cannot hide another.

def test_an_s3_url_goes_to_the_object_store_module(pgc_conn, expect):
    _remote_tables(pgc_conn)
    expect.text(_remote_error(pgc_conn, f"SELECT pgcolumnar.import_arrow('ia_rem', '{REMOTE_S3}')"),
                _no_endpoint(REMOTE_S3),
                "import_arrow takes an s3:// URL to the object-store module, which asks for AWS_ENDPOINT_URL (#2121)")


def test_an_http_url_meets_the_allow_list(pgc_conn, expect):
    _remote_tables(pgc_conn)
    expect.text(_remote_error(pgc_conn, f"SELECT pgcolumnar.import_arrow('ia_rem', '{REMOTE_HTTP}')"), ENDPOINT_9,
                "import_arrow takes an http:// URL to the object-store module, whose allow-list refuses the"
                " endpoint (#2121)")


def test_other_schemes_go_to_the_module(pgc_conn, expect):
    _remote_tables(pgc_conn)
    expect.text(" ; ".join(_remote_error(pgc_conn, f"SELECT pgcolumnar.import_arrow('ia_rem', '{u}')")
                           for u in REMOTE_OTHER),
                f"{ENDPOINT_9} ; "
                '28000 columnar: reading "gs://pgc-test/f1886/m.arrow" requires AWS_ACCESS_KEY_ID in the server '
                'environment ; 0A000 columnar: reading "az://pgc-test/f1886/m.arrow" is not supported ; '
                f"{_no_endpoint('S3://pgc-test/f1886/m.arrow')}",
                "import_arrow takes https://, gs:// and S3:// URLs to the module, which refuses az:// as unhandled"
                " (#2121)")


def test_a_heap_target_is_refused_before_a_remote_read(pgc_conn, expect):
    """The target's kind is checked before the object is fetched."""
    _remote_tables(pgc_conn)
    expect.text(_remote_error(pgc_conn, f"SELECT pgcolumnar.import_arrow('ia_rem_heap', '{REMOTE_S3}')"),
                '42809 relation "ia_rem_heap" is not a columnar table',
                "import_arrow checks the target's kind before it reads a remote URL: a heap target gets 42809 (#2121)")


def test_a_local_path_holding_s3_is_still_read(pgc_conn, server_dir, expect):
    """#1886's control: server_dir/"s3:" is a directory, so server_dir/"s3://ctl.arrows"
    is a local file whose path holds "s3://" past its start."""
    conn = pgc_conn
    _remote_tables(conn)
    sub = server_dir / "s3:"
    sub.mkdir()
    os.chmod(sub, 0o777)
    local = f"{server_dir}/s3://ctl.arrows"
    _run(conn, "CREATE TABLE ia_ctl_src (a int) USING pgcolumnar",
         "INSERT INTO ia_ctl_src SELECT g FROM generate_series(1, 300) g",
         f"SELECT pgcolumnar.export_arrow('ia_ctl_src', '{local}')")
    expect.num(_one(conn, f"SELECT pgcolumnar.import_arrow('ia_rem', '{local}')"), 300,
               "control: import_arrow still reads a local path that holds s3:// past its start (#1886)")


HADOOP = ("s3a://pgc-test/f1918/m.arrow", "s3n://pgc-test/f1918/m.arrow")
HADOOP_CASE = ("S3A://pgc-test/f1918/m.arrow", "S3n://pgc-test/f1918/m.arrow")
HADOOP_S3 = "s3://pgc-test/f1918/m.arrow"


def test_s3a_and_s3n_urls_are_read_as_s3(pgc_conn, expect):
    """#2121: s3a:// and s3n:// are the Hadoop names for S3, which the Parquet and
    Iceberg readers read as s3:// (#1825, #1930). import_arrow refused them (#1918); it
    now rewrites them too, so the module's refusal names the s3:// URL."""
    conn = pgc_conn
    _run(conn, "CREATE TABLE ia_had (a int) USING pgcolumnar")
    expect.text(" ; ".join(_remote_error(conn, f"SELECT pgcolumnar.import_arrow('ia_had', '{u}')")
                           for u in HADOOP),
                " ; ".join(_no_endpoint(HADOOP_S3) for _ in HADOOP),
                "import_arrow reads s3a:// and s3n:// URLs as s3:// (#2121)")


def test_s3a_and_s3n_are_read_as_s3_in_any_case(pgc_conn, expect):
    """#2121: the s3a:// and s3n:// match ignores case."""
    conn = pgc_conn
    _run(conn, "CREATE TABLE ia_had_case (a int) USING pgcolumnar")
    expect.text(" ; ".join(_remote_error(conn, f"SELECT pgcolumnar.import_arrow('ia_had_case', '{u}')")
                           for u in HADOOP_CASE),
                " ; ".join(_no_endpoint(HADOOP_S3) for _ in HADOOP_CASE),
                "import_arrow reads S3A:// and S3n:// URLs as s3:// too: the scheme match ignores case (#2121)")


def test_a_local_path_holding_s3a_is_still_read(pgc_conn, server_dir, expect):
    """#1918's control: a LOCAL path holding "s3a://" past its start is still read.
    server_dir/"s3a:" is a directory, so server_dir/"s3a://ctl.arrows" is such a path."""
    conn = pgc_conn
    sub = server_dir / "s3a:"
    sub.mkdir()
    os.chmod(sub, 0o777)
    local = f"{server_dir}/s3a://ctl.arrows"
    _run(conn, "CREATE TABLE ia_had_ctl (a int) USING pgcolumnar",
         "CREATE TABLE ia_had_src (a int) USING pgcolumnar",
         "INSERT INTO ia_had_src SELECT g FROM generate_series(1, 300) g",
         f"SELECT pgcolumnar.export_arrow('ia_had_src', '{local}')")
    # A refusal here is a reading, not an error, so a mutant reddens the named check.
    import psycopg
    from pgc_vacuity import query_error
    try:
        got = _one(conn, f"SELECT pgcolumnar.import_arrow('ia_had_ctl', '{local}')")
    except psycopg.Error as e:
        got = query_error(f"{e.sqlstate} {e.diag.message_primary}")
    expect.num(got, 300,
               "control: import_arrow still reads a local path that holds s3a:// past its start (#1918)")


def _nested_fixtures(pa, out):
    """#1932's files, as the shell writes them: a column `l` of each nested shape
    beside an int32 `n`, plus nl_list with its last list offset raised from 3 to
    1000. -> how many times the offsets [0, 2, 3] occur in nl_list, which leads the
    truncation check's reading, so a builder that patched the wrong bytes fails it."""
    def write(name, arr):
        t = pa.table({"l": arr, "n": pa.array([1, 2], pa.int32())})
        _write_stream(pa, out / f"{name}.arrows", t)

    write("nl_lol", pa.array([[[1], [2, 3]], [[4]]], pa.list_(pa.list_(pa.int64()))))
    write("nl_lstruct", pa.array([[{"a": 1}, {"a": 2}], [{"a": 3}]], pa.list_(pa.struct([("a", pa.int64())]))))
    write("nl_lmap", pa.array([[[("k", 1)]], [[("j", 2), ("i", 3)]]], pa.list_(pa.map_(pa.string(), pa.int64()))))
    write("nl_large", pa.array([[1, 2], [3]], pa.large_list(pa.int64())))
    write("nl_int", pa.array([5, 6], pa.int64()))
    write("nl_list", pa.array([[1, 2], [3]], pa.list_(pa.int64())))
    write("nl_map", pa.array([[("k", 1)], [("j", 2), ("i", 3)]], pa.map_(pa.string(), pa.int64())))
    d = (out / "nl_list.arrows").read_bytes()
    pat = struct.pack("<3i", 0, 2, 3)
    i = d.find(pat)
    (out / "nl_trunc.arrows").write_bytes(d[:i] + struct.pack("<3i", 0, 2, 1000) + d[i + 12:])
    for f in out.glob("nl_*.arrows"):
        f.chmod(0o644)
    return d.count(pat)


def _nl_import(conn, out, fixture, pgtype, table=None):
    """-> "<what import_arrow returned, or 'SQLSTATE message'>|<rows stored>", as the
    shell's nl_import."""
    t = table or f"nl_t_{fixture}"
    _run(conn, f"CREATE TABLE {t} (l {pgtype}, n int) USING pgcolumnar")
    got = _outcome(conn, f"SELECT pgcolumnar.import_arrow('{t}', '{out / (fixture + '.arrows')}')")
    return f"{got}|{_one(conn, f'SELECT count(*) FROM {t}')}"


def _nested_pa(expect, name, out):
    """-> pyarrow, with #1932's fixtures written to `out`, or None after declining by
    `name` because pyarrow is absent."""
    pa = expect.require_module("pyarrow", name=name)
    if pa is not None:
        _nested_fixtures(pa, out)
    return pa


# #1932: a list of lists into bigint[] was refused with XX001 ("value buffer too
# small for the row count"), as though the file were damaged. The schema walk never
# compared a List or Struct tag with the node the target gave it, so the batch was
# read with the wrong buffer layout. A large list was worse: it imported, as {} and
# {1,2} for [[1,2],[3]]; #1932 refused it, and #2119 reads it with its own offsets.
# Each wrong shape is refused with 42804, naming the column, as import_parquet
# refuses a list of lists (#1917). One test per check, so each one's red shows on
# its own.

def test_a_list_of_lists_is_refused_by_type_naming_the_column(pgc_conn, server_dir, expect):
    name = "import_arrow refuses a list of lists for a bigint[] column with 42804, naming the column (#1932)"
    if _nested_pa(expect, name, server_dir) is None:
        return
    expect.text(_nl_import(pgc_conn, server_dir, "nl_lol", "bigint[]"),
                '42804 Arrow column for array "l" is nested 2 lists deep, but pgcolumnar.import_arrow reads'
                " one list level into an array|0",
                "import_arrow refuses a list of lists for a bigint[] column with 42804, naming the column (#1932)")


def test_a_list_of_structs_or_of_maps_is_refused_by_type(pgc_conn, server_dir, expect):
    name = "import_arrow refuses a list of structs and a list of maps for a bigint[] column with 42804 (#1932)"
    if _nested_pa(expect, name, server_dir) is None:
        return
    expect.text(_nl_import(pgc_conn, server_dir, "nl_lstruct", "bigint[]") + " / "
                + _nl_import(pgc_conn, server_dir, "nl_lmap", "bigint[]"),
                '42804 Arrow column "l" holds a struct, which pgcolumnar.import_arrow cannot read into type bigint|0'
                ' / 42804 Arrow column "l" holds a map, which pgcolumnar.import_arrow cannot read into type bigint|0',
                "import_arrow refuses a list of structs and a list of maps for a bigint[] column with 42804 (#1932)")


def test_a_large_list_is_read_with_its_values(pgc_conn, server_dir, expect):
    name = ("import_arrow reads a large list into a bigint[] column with its values, and refuses it for a bigint"
            " column with 42804 (#2119)")
    if _nested_pa(expect, name, server_dir) is None:
        return
    got = _nl_import(pgc_conn, server_dir, "nl_large", "bigint[]")
    vals = _one(pgc_conn, "SELECT string_agg(l::text, ';' ORDER BY n) FROM nl_t_nl_large")
    expect.text(f"{got}|{vals} / "
                + _nl_import(pgc_conn, server_dir, "nl_large", "bigint", "nl_t_nl_large_scalar"),
                '2|2|{1,2};{3} / 42804 Arrow column "l" holds a large list, which pgcolumnar.import_arrow cannot'
                " read into type bigint|0",
                "import_arrow reads a large list into a bigint[] column with its values, and refuses it for a bigint"
                " column with 42804 (#2119)")


def test_a_plain_int64_is_refused_by_type_for_an_array_column(pgc_conn, server_dir, expect):
    name = "import_arrow refuses a plain int64 column for a bigint[] column with 42804 (#1932)"
    if _nested_pa(expect, name, server_dir) is None:
        return
    expect.text(_nl_import(pgc_conn, server_dir, "nl_int", "bigint[]"),
                '42804 Arrow column "l" holds an integer, which pgcolumnar.import_arrow cannot read into type'
                " bigint[]|0",
                "import_arrow refuses a plain int64 column for a bigint[] column with 42804 (#1932)")


def test_a_list_or_map_the_target_can_hold_still_imports(pgc_conn, server_dir, expect):
    """#1932's controls: the refusal is by shape, so a list<int64> into bigint[] and a
    map into an array of a (text, bigint) composite, whose buffers a list of structs
    shares, must still import."""
    pa = expect.require_module(
        "pyarrow",
        name="control: a list<int64> file still imports into a bigint[] column, with its count and sum (#1932)")
    if pa is None:
        return
    conn = pgc_conn
    _nested_fixtures(pa, server_dir)
    expect.text(_nl_import(conn, server_dir, "nl_list", "bigint[]")
                + f"|{_one(conn, 'SELECT sum(e) FROM nl_t_nl_list, unnest(l) e')}",
                "2|2|6",
                "control: a list<int64> file still imports into a bigint[] column, with its count and sum (#1932)")
    _run(conn, "CREATE TYPE nl_kv AS (k text, v bigint)")
    expect.text(_nl_import(conn, server_dir, "nl_map", "nl_kv[]")
                + f"|{_one(conn, 'SELECT string_agg(l::text, chr(59) ORDER BY n) FROM nl_t_nl_map')}",
                '2|2|{"(k,1)"};{"(j,2)","(i,3)"}',
                "control: a map file still imports into an array of a composite (#1932)")


def test_a_list_whose_offset_runs_past_its_values_is_still_malformed(pgc_conn, server_dir, expect):
    """#1932's bounds control: the type refusal must not stand in for the bounds check.
    A list<int64> file whose last offset (1000) runs past its 24-byte value buffer is
    damaged, and must still be refused with XX001."""
    pa = expect.require_module(
        "pyarrow",
        name="a list<int64> file whose last offset runs past its value buffer is still refused as malformed"
             " with XX001 (#1932)")
    if pa is None:
        return
    conn = pgc_conn
    hits = _nested_fixtures(pa, server_dir)
    expect.text(f"{hits}|{_nl_import(conn, server_dir, 'nl_trunc', 'bigint[]')}",
                "1|XX001 columnar: malformed Arrow IPC file: value buffer too small for the row count|0",
                "a list<int64> file whose last offset runs past its value buffer is still refused as malformed"
                " with XX001 (#1932)")


def _server_crashes(pgc_cluster):
    """-> how many backends the server log says died, or None when the log can't be
    read: a blind count must not read as "no crashes"."""
    try:
        return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError:
        return None

def _projection_import_case(pgc_cluster, server_dir, schema, opt, proj):
    """-> 'oOPTpPROJ:imported/rows/projection rows' for one case of #2092's matrix.

    Every statement runs on a fresh connection, because a crash ends every backend,
    the fixture's own included. Each case has its own table."""
    import time
    import psycopg

    def connect():
        c = psycopg.connect(pgc_cluster.dsn(), autocommit=True)
        c.execute(f'SET search_path TO "{schema}", public')
        return c

    t = f"aip_o{opt}p{proj}"
    path = server_dir / f"{t}.arrows"
    with connect() as c:
        c.execute(f"CREATE TABLE {t} (id bigint, c int) USING pgcolumnar")
        c.execute(f"INSERT INTO {t} SELECT g, g % 10 FROM generate_series(1, 1000) g")
        if opt:
            c.execute(f"SELECT pgcolumnar.set_options('{t}', compression => 'zstd')")
        if proj:
            c.execute(f"SELECT pgcolumnar.add_projection('{t}', 'p', columns => ARRAY['c','id'],"
                      " sort_key => ARRAY['c'])")
        c.execute(f"SELECT pgcolumnar.export_arrow('{t}', '{path}')")
    try:
        with connect() as c:
            got = str(c.execute(f"SELECT pgcolumnar.import_arrow('{t}', '{path}')").fetchone()[0])
    except psycopg.Error as e:
        got = e.sqlstate or "lost connection"
    # after a crash the server needs a moment of recovery before it answers
    for _ in range(60):
        try:
            with connect() as c:
                rows = c.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                prows = (c.execute(f"SELECT count(*) FROM pgcolumnar.read_projection('{t}', 'p')").fetchone()[0]
                         if proj else "-")
            break
        except psycopg.OperationalError:
            time.sleep(1)
    else:
        rows = prows = "server down"
    return f"o{opt}p{proj}:{got}/{rows}/{prows}"


def test_an_arrow_import_into_a_table_with_a_projection_keeps_the_server_up(pgc_conn, pgc_cluster, server_dir,
                                                                      expect):
    """#2092: the import writes the projection's rows when the statement ends. The
    import is a SELECT, so its statement ends in portal cleanup, where no snapshot is
    active. The flush then read the options catalog with a snapshot nobody had
    registered. An assert build aborted on the first catalog row the read examined, and
    the postmaster restarted every backend.

    Any table's options row is enough, so the test gives one to a neighbour table first.
    Without it, the case without set_options passed or failed on main's code depending
    on what earlier tests had left in the catalog. The matrix crosses projection with
    set_options; the crash count comes from the server log, not from timing."""
    import psycopg

    schema = _one(pgc_conn, "SELECT current_schema()")
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as c:
        c.execute(f'SET search_path TO "{schema}", public')
        c.execute("CREATE TABLE aip_neighbour (id int) USING pgcolumnar")
        c.execute("SELECT pgcolumnar.set_options('aip_neighbour', compression => 'zstd')")
    before = _server_crashes(pgc_cluster)
    got = " ".join(_projection_import_case(pgc_cluster, server_dir, schema, opt, proj)
                   for opt in (0, 1) for proj in (0, 1))
    now = _server_crashes(pgc_cluster)
    got += (f" | {now - before} backend crashes" if isinstance(before, int) and isinstance(now, int)
            else " | crash count unreadable")
    expect.text(got, "o0p0:1000/2000/- o0p1:1000/2000/2000 o1p0:1000/2000/- o1p1:1000/2000/2000"
                     " | 0 backend crashes",
                "import_arrow into a table with a projection, with or without set_options, keeps the server up"
                " and fills the projection (#2092)")


def _layout_fixtures(pa, out):
    """#2097's files, as the shell writes them: a column `v` of each binary or string
    layout beside an int32 `n` counting from 0."""
    def write(name, arr):
        t = pa.table({"v": arr, "n": pa.array(range(len(arr)), pa.int32())})
        _write_stream(pa, out / f"{name}.arrows", t)

    write("lv_lb1", pa.array([b"x"], pa.large_binary()))
    write("lv_lb3", pa.array([b"hello", b"world!", None], pa.large_binary()))
    write("lv_ls", pa.array(["hi", "there"], pa.large_string()))
    write("lv_lls", pa.array([["hi"], ["there"]], pa.list_(pa.large_string())))
    write("lv_sv", pa.array(["hi", "there"], pa.string_view()))
    write("lv_bv", pa.array([b"hi"], pa.binary_view()))
    write("lv_bin", pa.array([b"x"], pa.binary()))
    write("lv_str", pa.array(["hi", "there"], pa.string()))
    for f in out.glob("lv_*.arrows"):
        f.chmod(0o644)


def _lv_import(conn, out, fixture, pgtype):
    """-> "<what import_arrow returned, or 'SQLSTATE message'>|<rows stored>", as the
    shell's lv_import."""
    t = f"lv_t_{fixture}"
    _run(conn, f"CREATE TABLE {t} (v {pgtype}, n int) USING pgcolumnar")
    got = _outcome(conn, f"SELECT pgcolumnar.import_arrow('{t}', '{out / (fixture + '.arrows')}')")
    return f"{got}|{_one(conn, f'SELECT count(*) FROM {t}')}"


def _layout_pa(expect, name, out):
    """-> pyarrow, with #2097's fixtures written to `out`, or None after declining by
    `name` because pyarrow is absent."""
    pa = expect.require_module("pyarrow", name=name)
    if pa is not None:
        _layout_fixtures(pa, out)
    return pa


# #2097: a large_binary column holding b'x' imported into bytea as an empty value,
# with no error, and a three-row one failed as malformed. A large_string file
# ['hi','there'] imported into text as '' and 'hi'. The reader takes every Binary
# and Utf8 offset buffer as 32-bit, so the 64-bit offsets [0, 1] read as 0 and 0.
# The views have no offset buffer and were called malformed (XX001). #2097 refused
# each with 42804, and #2119 reads each in its own layout. One test per check.

def _lv_read(conn, out, fixture, pgtype):
    """-> _lv_import's "<result>|<rows stored>", then "|" and the stored values in n
    order, NULL as NULL, comma-joined, as the shell's lv_import and lv_values."""
    got = _lv_import(conn, out, fixture, pgtype)
    vals = _one(conn, f"SELECT string_agg(coalesce(v::text, 'NULL'), ',' ORDER BY n) FROM lv_t_{fixture}")
    return f"{got}|{vals}"


def test_a_large_binary_is_read_with_its_values(pgc_conn, server_dir, expect):
    name = "import_arrow reads a large binary into a bytea column with its values, not an empty bytea (#2119)"
    if _layout_pa(expect, name, server_dir) is None:
        return
    expect.text(_lv_read(pgc_conn, server_dir, "lv_lb1", "bytea") + " / "
                + _lv_read(pgc_conn, server_dir, "lv_lb3", "bytea"),
                "1|1|\\x78 / 3|3|\\x68656c6c6f,\\x776f726c6421,NULL",
                "import_arrow reads a large binary into a bytea column with its values, not an empty bytea (#2119)")


def test_a_large_string_is_read_at_any_depth(pgc_conn, server_dir, expect):
    name = "import_arrow reads a large string into a text or a text[] column with its values (#2119)"
    if _layout_pa(expect, name, server_dir) is None:
        return
    expect.text(_lv_read(pgc_conn, server_dir, "lv_ls", "text") + " / "
                + _lv_read(pgc_conn, server_dir, "lv_lls", "text[]"),
                "2|2|hi,there / 2|2|{hi},{there}",
                "import_arrow reads a large string into a text or a text[] column with its values (#2119)")


def test_a_string_or_binary_view_is_read_not_called_malformed(pgc_conn, server_dir, expect):
    name = ("import_arrow reads a string view and a binary view into text and bytea with their values, not as a"
            " malformed file (#2119)")
    if _layout_pa(expect, name, server_dir) is None:
        return
    expect.text(_lv_read(pgc_conn, server_dir, "lv_sv", "text") + " / "
                + _lv_read(pgc_conn, server_dir, "lv_bv", "bytea"),
                "2|2|hi,there / 1|1|\\x6869",
                "import_arrow reads a string view and a binary view into text and bytea with their values, not as a"
                " malformed file (#2119)")


def test_a_binary_or_string_file_still_imports_with_its_values(pgc_conn, server_dir, expect):
    """#2097's control: the refusal is by type, so a plain binary and a plain string
    file must still import, with their values."""
    name = "control: a binary and a string file still import into bytea and text, with their values (#2097)"
    if _layout_pa(expect, name, server_dir) is None:
        return
    conn = pgc_conn
    got_bin = _lv_import(conn, server_dir, "lv_bin", "bytea")
    hex_bin = _one(conn, "SELECT encode(v, 'hex') FROM lv_t_lv_bin")
    got_str = _lv_import(conn, server_dir, "lv_str", "text")
    joined = _one(conn, "SELECT string_agg(v, ',' ORDER BY n) FROM lv_t_lv_str")
    expect.text(f"{got_bin}|{hex_bin} / {got_str}|{joined}",
                "1|1|78 / 2|2|hi,there",
                "control: a binary and a string file still import into bytea and text, with their values"
                " (#2097)")


# #2186: the schema walk ran its type checks only when a field had a `type` table.
# A field whose tag said FloatingPoint but whose table was absent passed no check,
# so float64 1.5 and -2.25 imported into bigint as 4609434218613702656 and
# -4611123068473966592, at the top level and as a list element. pyarrow never
# writes such a file, so test/arrow_strip_type.py builds each fixture from a
# pyarrow file, keeping the tag, and reports tag and table so a patch that missed
# fails the check. A tag the column cannot hold is now refused with 42804, table or
# not; a tag whose table carries parameters the reader needs is refused as
# malformed with XX001. One test per check, with the shell's names.

def _strip_module():
    import importlib.util
    path = pathlib.Path(__file__).resolve().parents[1] / "arrow_strip_type.py"
    spec = importlib.util.spec_from_file_location("arrow_strip_type", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _strip_fixtures(pa, out):
    """#2186's files, as the shell writes them: a column `v` beside an int32 `n`
    counting from 0, with `v`'s type table (or, for st_lf64 and st_li64, its list
    element's) removed. -> {fixture: "tag=<type_type> type=<present|absent>"}."""
    import datetime
    st = _strip_module()
    report = {}

    def write(name, arr, path=(0,), slots=(3,)):
        t = pa.table({"v": arr, "n": pa.array(range(len(arr)), pa.int32())})
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, t.schema) as w:
            w.write_table(t)
        data = st.strip(sink.getvalue().to_pybytes(), list(path), slots)
        f = out / f"{name}.arrows"
        f.write_bytes(data)
        f.chmod(0o644)
        report[name] = st.describe(data, list(path), 5 in slots)

    write("st_f64", pa.array([1.5, -2.25], pa.float64()))
    write("st_i64", pa.array([5, 6], pa.int64()))
    write("st_ts", pa.array([0, 1000000], pa.timestamp("us")))
    write("st_dec", pa.array([decimal.Decimal("1.25"), decimal.Decimal("-3.75")], pa.decimal128(10, 2)))
    write("st_d32", pa.array([datetime.date(2000, 1, 1)], pa.date32()))
    write("st_t64", pa.array([datetime.time(1, 2, 3)], pa.time64("us")))
    write("st_fsb", pa.array([b"0123456789abcdef"], pa.binary(16)))
    write("st_dur", pa.array([5, 6], pa.duration("us")))
    write("st_map", pa.array([[("k", 1)]], pa.map_(pa.string(), pa.int64())))
    write("st_lf64", pa.array([[1.5], [2.5]], pa.list_(pa.float64())), (0, 0))
    write("st_li64", pa.array([[1, 2], [3]], pa.list_(pa.int64())), (0, 0))
    write("st_utf8", pa.array(["hi", "there"], pa.string()))
    write("st_bin", pa.array([b"x", b"yz"], pa.binary()))
    write("st_bool", pa.array([True, False], pa.bool_()))
    write("st_list", pa.array([[1, 2], [3]], pa.list_(pa.int64())))
    write("st_struct", pa.array([{"a": 1}, {"a": 2}], pa.struct([("a", pa.int64())])))
    write("st_null", pa.array([None, None], pa.null()))
    # the review of #2224: a field with no tag either, a struct child, a map
    # value, a column other than the first, and a list with no children vector
    write("st_notag", pa.array([1.5, -2.25], pa.float64()), (0,), (2, 3))
    write("st_skid", pa.array([{"a": 1.5}, {"a": -2.25}], pa.struct([("a", pa.float64())])), (0, 0))
    write("st_mval", pa.array([[("k", 1.5)]], pa.map_(pa.string(), pa.float64())), (0, 0, 1))
    write("st_ncol", pa.array([5, 6], pa.int64()), (1,))
    write("st_nokids", pa.array([[1.5], [2.5]], pa.list_(pa.float64())), (0,), (5,))
    write("st_nokids_nt", pa.array([[1.5], [2.5]], pa.list_(pa.float64())), (0,), (3, 5))
    write("st_snokids", pa.array([{"a": 1.5}, {"a": -2.25}], pa.struct([("a", pa.float64())])), (0,), (5,))
    write("st_mnokids", pa.array([[("k", 1.5)], [("j", 2.5)]], pa.map_(pa.string(), pa.float64())), (0,), (5,))
    return report


def _strip_pa(expect, name, out):
    """-> #2186's patch report, with its fixtures written to `out`, or None after
    declining by `name` because pyarrow is absent."""
    pa = expect.require_module("pyarrow", name=name)
    if pa is None:
        return None
    return _strip_fixtures(pa, out)


def _st_import(conn, out, report, fixture, pgtype, table=None):
    """-> "<patch report>|<import result or 'SQLSTATE message'>|<rows stored>", as
    the shell's st_import."""
    t = table or f"st_t_{fixture}"
    _run(conn, f"CREATE TABLE {t} (v {pgtype}, n int) USING pgcolumnar")
    got = _outcome(conn, f"SELECT pgcolumnar.import_arrow('{t}', '{out / (fixture + '.arrows')}')")
    return f"{report[fixture]}|{got}|{_one(conn, f'SELECT count(*) FROM {t}')}"


def _st_corrupt(tag, desc):
    return (f'tag={tag} type=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds {desc}'
            " with no type table|0")


def test_a_float64_field_with_no_type_table_is_refused_for_bigint(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a float64 field with no type table for a bigint column with 42804, not stored"
            " as bit patterns (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_f64", "bigint"),
                'tag=3 type=absent|42804 Arrow column "v" holds a float, which pgcolumnar.import_arrow cannot read'
                " into type bigint|0",
                "import_arrow refuses a float64 field with no type table for a bigint column with 42804, not stored"
                " as bit patterns (#2186)")


def test_a_float64_field_with_no_type_table_is_malformed_for_float8(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a float64 field with no type table for a float8 column as malformed with XX001"
            " (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_f64", "float8", "st_t_st_f64_f8"),
                _st_corrupt(3, "a float"),
                "import_arrow refuses a float64 field with no type table for a float8 column as malformed with XX001"
                " (#2186)")

def test_an_int64_field_with_no_type_table_is_malformed(pgc_conn, server_dir, expect):
    name = "import_arrow refuses an int64 field with no type table as malformed with XX001 (#2186)"
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_i64", "bigint"), _st_corrupt(2, "an integer"),
                "import_arrow refuses an int64 field with no type table as malformed with XX001 (#2186)")

def test_a_timestamp_field_with_no_type_table_is_malformed(pgc_conn, server_dir, expect):
    name = "import_arrow refuses a timestamp field with no type table as malformed with XX001 (#2186)"
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_ts", "timestamp"), _st_corrupt(10, "a timestamp"),
                "import_arrow refuses a timestamp field with no type table as malformed with XX001 (#2186)")

def test_a_decimal_field_with_no_type_table_is_malformed(pgc_conn, server_dir, expect):
    name = "import_arrow refuses a decimal field with no type table as malformed with XX001 (#2186)"
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_dec", "numeric(10,2)"), _st_corrupt(7, "a decimal"),
                "import_arrow refuses a decimal field with no type table as malformed with XX001 (#2186)")


def test_every_other_parameterised_field_with_no_type_table_is_malformed(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a date, time, fixed-size binary, duration or map field with no type table as"
            " malformed with XX001 (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    conn = pgc_conn
    _run(conn, "DROP TYPE IF EXISTS st_kv CASCADE", "CREATE TYPE st_kv AS (k text, v bigint)")
    got = " / ".join(_st_import(conn, server_dir, rep, f, t) for f, t in
                     (("st_d32", "date"), ("st_t64", "time"), ("st_fsb", "uuid"), ("st_dur", "bigint"),
                      ("st_map", "st_kv[]")))
    want = " / ".join(_st_corrupt(tag, desc) for tag, desc in
                      ((8, "a date"), (9, "a time"), (15, "a fixed-size binary"), (18, "a duration"),
                       (17, "a map")))
    expect.text(got, want,
                "import_arrow refuses a date, time, fixed-size binary, duration or map field with no type table as"
                " malformed with XX001 (#2186)")

def test_a_list_element_with_no_type_table_is_refused(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a list element with no type table: a float64 one with 42804 and an int64 one"
            " with XX001 (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_lf64", "bigint[]") + " / "
                + _st_import(pgc_conn, server_dir, rep, "st_li64", "bigint[]"),
                'tag=3 type=absent|42804 Arrow column "v" holds a float, which pgcolumnar.import_arrow cannot read'
                " into type bigint|0 / " + _st_corrupt(2, "an integer"),
                "import_arrow refuses a list element with no type table: a float64 one with 42804 and an int64 one"
                " with XX001 (#2186)")


def test_a_parameterless_field_with_no_type_table_still_imports(pgc_conn, server_dir, expect):
    """#2186's control: a tag whose Schema.fbs table is empty gives the reader
    nothing it needs, so a string, binary, boolean, list or struct field with no
    type table still imports, with its values. (pyarrow 23's own reader refuses
    all of them; see the PR.)"""
    name = ("control: a string, binary, boolean, list or struct field with no type table still imports, with its"
            " values (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    conn = pgc_conn
    _run(conn, "DROP TYPE IF EXISTS st_s CASCADE", "CREATE TYPE st_s AS (a bigint)")

    def vals(fixture, pgtype):
        got = _st_import(conn, server_dir, rep, fixture, pgtype)
        return f"{got}|{_one(conn, f'SELECT string_agg(v::text, chr(59) ORDER BY n) FROM st_t_{fixture}')}"

    expect.text(" / ".join(vals(f, t) for f, t in
                           (("st_utf8", "text"), ("st_bin", "bytea"), ("st_bool", "bool"),
                            ("st_list", "bigint[]"), ("st_struct", "st_s"))),
                "tag=5 type=absent|2|2|hi;there / tag=4 type=absent|2|2|\\x78;\\x797a / "
                "tag=6 type=absent|2|2|true;false / tag=12 type=absent|2|2|{1,2};{3} / "
                "tag=13 type=absent|2|2|(1);(2)",
                "control: a string, binary, boolean, list or struct field with no type table still imports, with its"
                " values (#2186)")


def test_a_null_field_with_no_type_table_is_refused_by_type(pgc_conn, server_dir, expect):
    name = "import_arrow refuses a null field with no type table with 42804, as it does with one (#2186)"
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_null", "text"),
                'tag=1 type=absent|42804 Arrow column "v" holds a null, which pgcolumnar.import_arrow cannot read'
                " into type text|0",
                "import_arrow refuses a null field with no type table with 42804, as it does with one (#2186)")


# The review of #2224 found three rewrites of the fix that every check above
# passes, each storing the bit patterns again: tag NONE read as nothing to check,
# the checks skipped under a struct (which holds a map's value too), and only the
# first column checked. And a list field with no children vector never had its
# element checked: list<float64> imported into bigint[] as bit patterns.

def test_a_field_with_neither_tag_nor_type_table_is_refused_by_type(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a float64 field with neither a type tag nor a type table for a bigint column"
            " with 42804 (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_notag", "bigint"),
                'tag=0 type=absent|42804 Arrow column "v" holds an unknown Arrow type, which pgcolumnar.import_arrow'
                " cannot read into type bigint|0",
                "import_arrow refuses a float64 field with neither a type tag nor a type table for a bigint column"
                " with 42804 (#2186)")


def test_a_struct_child_or_map_value_with_no_type_table_is_refused(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a struct child and a map value with no type table with 42804, not stored as bit"
            " patterns (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    conn = pgc_conn
    _run(conn, "DROP TYPE IF EXISTS st_s CASCADE", "CREATE TYPE st_s AS (a bigint)",
         "DROP TYPE IF EXISTS st_kv CASCADE", "CREATE TYPE st_kv AS (k text, v bigint)")
    refused = ('tag=3 type=absent|42804 Arrow column "v" holds a float, which pgcolumnar.import_arrow cannot read'
               " into type bigint|0")
    expect.text(_st_import(conn, server_dir, rep, "st_skid", "st_s") + " / "
                + _st_import(conn, server_dir, rep, "st_mval", "st_kv[]"),
                refused + " / " + refused,
                "import_arrow refuses a struct child and a map value with no type table with 42804, not stored as bit"
                " patterns (#2186)")


def test_a_second_column_with_no_type_table_is_malformed(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a second column with no type table as malformed with XX001, naming that column"
            " (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_ncol", "bigint"),
                'tag=2 type=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "n" holds an integer with no'
                " type table|0",
                "import_arrow refuses a second column with no type table as malformed with XX001, naming that column"
                " (#2186)")


def test_a_list_field_with_no_children_vector_is_malformed(pgc_conn, server_dir, expect):
    name = ("import_arrow refuses a list field with no children vector as malformed with XX001, with or without a"
            " type table (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    nokids = 'XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds a list with no child fields|0'
    expect.text(_st_import(pgc_conn, server_dir, rep, "st_nokids", "bigint[]") + " / "
                + _st_import(pgc_conn, server_dir, rep, "st_nokids_nt", "bigint[]"),
                f"tag=12 type=present children=absent|{nokids} / tag=12 type=absent children=absent|{nokids}",
                "import_arrow refuses a list field with no children vector as malformed with XX001, with or without a"
                " type table (#2186)")


def test_a_struct_or_map_field_with_no_children_vector_is_malformed(pgc_conn, server_dir, expect):
    """The review of #2224 at b9747c41: the children-vector refusal was checked for
    lists only, so a rewrite that returned for a struct or a map passed every check,
    and struct<a float64> imported into (a bigint) as bit patterns again."""
    name = ("import_arrow refuses a struct or map field with no children vector as malformed with XX001, not stored"
            " as bit patterns (#2186)")
    rep = _strip_pa(expect, name, server_dir)
    if rep is None:
        return
    conn = pgc_conn
    _run(conn, "DROP TYPE IF EXISTS st_s CASCADE", "CREATE TYPE st_s AS (a bigint)",
         "DROP TYPE IF EXISTS st_kv CASCADE", "CREATE TYPE st_kv AS (k text, v bigint)")
    expect.text(_st_import(conn, server_dir, rep, "st_snokids", "st_s") + " / "
                + _st_import(conn, server_dir, rep, "st_mnokids", "st_kv[]"),
                'tag=13 type=present children=absent|XX001 columnar: malformed Arrow IPC file: Arrow column "v" holds a'
                ' struct with no child fields|0 / tag=17 type=present children=absent|XX001 columnar: malformed Arrow'
                ' IPC file: Arrow column "v" holds a map with no child fields|0',
                "import_arrow refuses a struct or map field with no children vector as malformed with XX001, not stored"
                " as bit patterns (#2186)")
