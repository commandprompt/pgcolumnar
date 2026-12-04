"""pgcolumnar.export_arrow writes the Arrow IPC file format (#2121). The pytest twin of
`test/arrow_file_format.sh`, every check by the shell's name, one test per check.

export_arrow wrote the IPC stream format only, which pyarrow.ipc.open_file,
pyarrow.feather.read_table and the memory-mapping readers refuse ("Not an Arrow file").
It now takes a third argument, format, 'stream' (the default) or 'file'. The file
format is "ARROW1" padded to 8 bytes, the stream, a footer flatbuffer (the schema and
one Block {offset, metaDataLength, bodyLength} per record batch), its int32 length and
"ARROW1".

The oracle is pyarrow and this file's own reading of the bytes. pyarrow reads the file
export through open_file and feather.read_table, and the rows must have the md5 of what
open_stream reads from the stream export of the same table, over every type
export_arrow writes. The footer is parsed here by hand, and each Block must name a
RecordBatch message found by walking the stream from byte 8; the bytes between the
header and the footer must be the stream export, byte for byte. The stream references
come from the two-argument call, which exists on every version, so the premise reads
them whatever export_arrow does with a format.

ON A PRIVATE DATABASE, built once by a module fixture in the shell's order; each test
asserts one reading. The files live in `server_dir`, because the backend writes them.
The shell skips whole without pyarrow, so every test declines by the shell's skip name
first.
"""
import hashlib
import struct

import psycopg
import pytest

from pgc_vacuity import query_error

DB = "pgc_arrow_file_format"
SKIP = "pyarrow not available; the Arrow file format suite reads every export with it"
SETUP = [
    "CREATE TYPE ff_pair AS (x int, y text)",
    "CREATE TABLE ff_all (id int4, a int2, c int8, d float4, e float8, f bool, g text, "
    "h bytea, dt date, tm time, ts timestamp, tz timestamptz, u uuid, n numeric(12,3), "
    "arr int[], comp ff_pair) USING pgcolumnar",
    "INSERT INTO ff_all "
    "SELECT g, (g % 30000 - 15000)::int2, g::int8 * 1000003, g / 3.0, g / 7.0, g % 2 = 0, "
    "'r' || g, decode(lpad(to_hex(g), 8, '0'), 'hex'), date '2000-01-01' + g % 5000, "
    "time '00:00' + g * interval '1 second', timestamp '2001-02-03 04:05:06' + g * interval '1 minute', "
    "timestamptz '2001-02-03 04:05:06+00' + g * interval '1 hour', "
    "md5(g::text)::uuid, g * 1.125, ARRAY[g, NULL, g + 1], ROW(g, 'y' || g)::ff_pair "
    "FROM generate_series(1, 40000) g",
    "INSERT INTO ff_all (id) VALUES (40001)",
    "CREATE TABLE ff_more (id int, v varchar(20), j jsonb, js json, ta text[]) USING pgcolumnar",
    "INSERT INTO ff_more SELECT g, 'v' || g, jsonb_build_object('k', g), json_build_object('n', g), "
    "ARRAY['a' || g, NULL] FROM generate_series(1, 3000) g",
    "INSERT INTO ff_more (id) VALUES (3001)",
    "CREATE TABLE ff_empty (a int, b text) USING pgcolumnar",
]


def _failed(exc):
    return query_error(str(exc).splitlines()[0] if str(exc) else type(exc).__name__)


def _value(dsn, sql):
    """-> the first column of the first row as text, or the failure as a query_error()."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        return _failed(exc)
    return "" if row is None or row[0] is None else str(row[0])


def _outcome(dsn, sql):
    """-> the value `sql` returned, or "SQLSTATE message" of its error."""
    try:
        with psycopg.connect(dsn, autocommit=True) as conn:
            row = conn.execute(sql).fetchone()
    except psycopg.Error as exc:
        if exc.sqlstate is None:
            return _failed(exc)
        return f"{exc.sqlstate} {exc.diag.message_primary}"
    return "" if row is None or row[0] is None else str(row[0])


def _set_hash(dsn, sql):
    """An order-independent md5 of the result's rows, each rendered as its row text."""
    return _value(dsn, "SELECT coalesce(md5(string_agg(t, chr(10) ORDER BY t)), 'EMPTY') "
                       f"FROM (SELECT _row::text AS t FROM ({sql}) _row) _s")


def _crashes(pgc_cluster):
    """-> how many backends the server log says died, or None when it can't be read."""
    try:
        return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError:
        return None


def _flat(b, tab, slot):
    """-> the position of a flatbuffer table's field, or None when it is absent."""
    vt = tab - struct.unpack_from("<i", b, tab)[0]
    if 4 + 2 * slot >= struct.unpack_from("<H", b, vt)[0]:
        return None
    off = struct.unpack_from("<H", b, vt + 4 + 2 * slot)[0]
    return tab + off if off else None


def _footer(path):
    """-> what the footer of the IPC file at `path` holds, and a walk of its messages."""
    data = path.read_bytes() if path.is_file() else b""
    r = {"head": "ok" if data[:8] == b"ARROW1\0\0" else repr(data[:8]),
         "tail": "ok" if data[-6:] == b"ARROW1" else repr(data[-6:])}
    try:
        flen = struct.unpack_from("<i", data, len(data) - 10)[0]
        fstart = len(data) - 10 - flen
        fb = data[fstart:len(data) - 10]
        root = struct.unpack_from("<I", fb, 0)[0]
        p = _flat(fb, root, 0)
        r["version"] = struct.unpack_from("<h", fb, p)[0] if p else 0
        r["schema"] = "yes" if _flat(fb, root, 1) else "no"

        def blocks(slot):
            q = _flat(fb, root, slot)
            if q is None:
                return None
            v = q + struct.unpack_from("<I", fb, q)[0]
            return [struct.unpack_from("<qi4xq", fb, v + 4 + 24 * k)
                    for k in range(struct.unpack_from("<I", fb, v)[0])]
        dicts, batches = blocks(2), blocks(3)
        r["dicts"] = "absent" if dicts is None else len(dicts)
        r["blocks"] = "absent" if batches is None else len(batches)
        walked, pos = [], 8
        while pos < fstart:
            cont = struct.unpack_from("<I", data, pos)[0]
            hdr, ml = (8, struct.unpack_from("<I", data, pos + 4)[0]) if cont == 0xFFFFFFFF else (4, cont)
            if ml == 0:
                pos += hdr
                break
            meta = data[pos + hdr:pos + hdr + ml]
            mroot = struct.unpack_from("<I", meta, 0)[0]
            ht, bl = _flat(meta, mroot, 1), _flat(meta, mroot, 3)
            body = struct.unpack_from("<q", meta, bl)[0] if bl else 0
            if ht and meta[ht] == 3:
                walked.append((pos, hdr + ml, body))
            pos += hdr + ml + body
        r["walked"] = len(walked)
        r["eos at footer"] = "yes" if pos == fstart else f"no ({pos}, footer at {fstart})"
        r["match"] = "yes" if batches == walked else f"no: footer {batches}, messages {walked}"
        r["inner md5"] = hashlib.md5(data[8:fstart]).hexdigest()
    except (struct.error, IndexError) as e:
        r["footer error"] = f"{type(e).__name__}: {e}"
    return r


def _digest(t):
    return f"{t.num_rows}|{hashlib.md5(repr(t.to_pylist()).encode()).hexdigest()}"


def _schema(s):
    return ", ".join(f"{f.name}: {f.type}" for f in s)


def _read(pa, path, how, feather=None):
    """-> (digest, batches, schema) of pyarrow's reading, or a failure for each."""
    try:
        if how == "file":
            r = pa.ipc.open_file(str(path))
            return _digest(r.read_all()), str(r.num_record_batches), _schema(r.schema)
        if how == "feather":
            return _digest(feather.read_table(str(path))), "", ""
        t = pa.ipc.open_stream(str(path)).read_all()
        return _digest(t), "", _schema(t.schema)
    except (pa.ArrowException, OSError) as e:
        msg = f"{type(e).__name__}: {str(e).splitlines()[0] if str(e) else ''}"
        return msg, msg, msg


@pytest.fixture(scope="module")
def ff(pgc_cluster, server_dir):
    with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
        a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")
        a.execute(f"CREATE DATABASE {DB}")
    try:
        dsn = pgc_cluster.dsn(dbname=DB)
        r = {"crash0": _crashes(pgc_cluster), "dsn": dsn}
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE EXTENSION IF NOT EXISTS pgcolumnar")
            for st in SETUP:
                c.execute(st)
        d = server_dir / "ff"
        d.mkdir(exist_ok=True)
        d.chmod(0o777)
        f = {k: d / k for k in ("all.arrow", "all.arrows", "all3.arrows", "more.arrow", "more.arrows",
                                "empty.arrow", "upper.arrow", "bad.arrow", "null.arrow")}
        r["files"] = f
        r["premise"] = _value(dsn, "SELECT count(*) || ' rows, ' || (SELECT count(*) FROM pg_attribute "
                                   "WHERE attrelid = 'ff_all'::regclass AND attnum > 0 AND NOT attisdropped)"
                                   " || ' columns' FROM ff_all")
        r["file rows"] = _outcome(dsn, f"SELECT pgcolumnar.export_arrow('ff_all', '{f['all.arrow']}', 'file')")
        for sql in (f"SELECT pgcolumnar.export_arrow('ff_all', '{f['all.arrows']}')",
                    f"SELECT pgcolumnar.export_arrow('ff_all', '{f['all3.arrows']}', 'stream')",
                    f"SELECT pgcolumnar.export_arrow('ff_more', '{f['more.arrow']}', 'file')",
                    f"SELECT pgcolumnar.export_arrow('ff_more', '{f['more.arrows']}')",
                    f"SELECT pgcolumnar.export_arrow('ff_empty', '{f['empty.arrow']}', 'file')",
                    f"SELECT pgcolumnar.export_arrow('ff_all', '{f['upper.arrow']}', 'FILE')"):
            _value(dsn, sql)
        with psycopg.connect(dsn, autocommit=True) as c:
            c.execute("CREATE TABLE ff_back (LIKE ff_all) USING pgcolumnar")
        _value(dsn, f"SELECT pgcolumnar.import_arrow('ff_back', '{f['all.arrow']}')")
        r["back"] = (_set_hash(dsn, "SELECT * FROM ff_back"), _set_hash(dsn, "SELECT * FROM ff_all"))
        r["bad"] = _outcome(dsn, f"SELECT pgcolumnar.export_arrow('ff_all', '{f['bad.arrow']}', 'parquet')")
        r["bad file"] = "written" if f["bad.arrow"].exists() else "none"
        r["null"] = _outcome(dsn, f"SELECT pgcolumnar.export_arrow('ff_all', '{f['null.arrow']}', NULL)")
        r["signature"] = _value(dsn, "SELECT string_agg(pg_get_function_arguments(p.oid), ' ; ') FROM pg_proc p "
                                     "JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = 'pgcolumnar' "
                                     "AND p.proname = 'export_arrow'")
        r["crash1"] = _crashes(pgc_cluster)
        r["alive"] = _value(pgc_cluster.dsn(), "SELECT 1")
        yield r
    finally:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {DB} WITH (FORCE)")


def _pa(expect):
    return expect.require_module("pyarrow", name="pyarrow not available; the Arrow file format suite reads every export with it")


def test_premise_the_type_table(ff, expect):
    if _pa(expect) is None:
        return
    expect.text(ff["premise"], "40001 rows, 16 columns", "premise: the type table holds 40001 rows in 16 columns")


def test_file_export_returns_its_rows(ff, expect):
    if _pa(expect) is None:
        return
    expect.text(ff["file rows"], "40001", "export_arrow with format 'file' returns the rows it wrote (#2121)")


def test_premise_the_stream_reference(ff, expect):
    pa = _pa(expect)
    if pa is None:
        return
    expect.text(_read(pa, ff["files"]["all.arrows"], "stream")[0].split("|")[0], "40001",
                "premise: pyarrow reads the stream export of the type table, 40001 rows")


def test_magic(ff, expect):
    if _pa(expect) is None:
        return
    r = _footer(ff["files"]["all.arrow"])
    expect.text(f"{r['head']} {r['tail']}", "ok ok",
                "an IPC file starts with ARROW1 padded to 8 bytes and ends with ARROW1 (#2121)")


def test_open_file(ff, expect):
    pa = _pa(expect)
    if pa is None:
        return
    expect.text(_read(pa, ff["files"]["all.arrow"], "file")[0], _read(pa, ff["files"]["all.arrows"], "stream")[0],
                "pyarrow.ipc.open_file reads the file export with the stream export's md5, every type (#2121)")


def test_feather(ff, expect):
    pa = _pa(expect)
    if pa is None:
        return
    feather = expect.require_module("pyarrow.feather", name=SKIP)
    if feather is None:
        return
    expect.text(_read(pa, ff["files"]["all.arrow"], "feather", feather)[0],
                _read(pa, ff["files"]["all.arrows"], "stream")[0],
                "pyarrow.feather.read_table reads the file export with the stream export's md5 (#2121)")


def test_more_types(ff, expect):
    pa = _pa(expect)
    if pa is None:
        return
    expect.text(_read(pa, ff["files"]["more.arrow"], "file")[0], _read(pa, ff["files"]["more.arrows"], "stream")[0],
                "json, jsonb, varchar and text[] columns read back through open_file with the stream's md5 (#2121)")


def test_schema(ff, expect):
    pa = _pa(expect)
    if pa is None:
        return
    expect.text(_read(pa, ff["files"]["all.arrow"], "file")[2], _read(pa, ff["files"]["all.arrows"], "stream")[2],
                "the file's schema, read from its footer, equals the stream's schema (#2121)")


def test_block_count(ff, expect):
    pa = _pa(expect)
    if pa is None:
        return
    r = _footer(ff["files"]["all.arrow"])
    expect.text(f"blocks={r.get('blocks', r.get('footer error'))} walked={r.get('walked')} "
                f"pyarrow={_read(pa, ff['files']['all.arrow'], 'file')[1]}",
                "blocks=3 walked=3 pyarrow=3",
                "the footer has one Block per record batch, 3 for 40001 rows (#2121)")


def test_blocks_match_messages(ff, expect):
    if _pa(expect) is None:
        return
    r = _footer(ff["files"]["all.arrow"])
    expect.text(str(r.get("match", r.get("footer error"))), "yes",
                "each footer Block's offset, metadata length and body length match its RecordBatch message (#2121)")


def test_footer_version_schema_dicts(ff, expect):
    if _pa(expect) is None:
        return
    r = _footer(ff["files"]["all.arrow"])
    expect.text(f"version={r.get('version', r.get('footer error'))} schema={r.get('schema')} dicts={r.get('dicts')}",
                "version=4 schema=yes dicts=0",
                "the footer is MetadataVersion V5 with a schema and an empty dictionaries vector (#2121)")


def test_inner_stream(ff, expect):
    if _pa(expect) is None:
        return
    r = _footer(ff["files"]["all.arrow"])
    s = ff["files"]["all.arrows"]
    want = hashlib.md5(s.read_bytes()).hexdigest() if s.is_file() else "(no stream export)"
    expect.text(f"{r.get('inner md5', r.get('footer error'))} {r.get('eos at footer')}", f"{want} yes",
                "the bytes between the header and the footer are the stream export, byte for byte (#2121)")


def test_empty_table(ff, expect):
    pa = _pa(expect)
    if pa is None:
        return
    digest, batches, schema = _read(pa, ff["files"]["empty.arrow"], "file")
    expect.text(f"{digest} batches={batches} {schema}",
                "0|d751713988987e9331980363e24189ce batches=0 a: int32, b: string",
                "an empty table exports in the file format with its schema and no record batch (#2121)")


def test_two_argument_call(ff, expect):
    if _pa(expect) is None:
        return
    f = ff["files"]
    two, three = (p.read_bytes() if p.is_file() else None for p in (f["all.arrows"], f["all3.arrows"]))
    same = "identical" if two is not None and two == three else "differs"
    expect.text(f"{same} {two[:4].hex() if two else '(none)'}", "identical ffffffff",
                "the two-argument call still writes the stream format, byte-identical to format 'stream' (#2121)")


def test_format_case(ff, expect):
    if _pa(expect) is None:
        return
    f = ff["files"]
    up, ref = (p.read_bytes() if p.is_file() else None for p in (f["upper.arrow"], f["all.arrow"]))
    expect.text("identical" if up is not None and up == ref else f"differs ({(up or b'')[:6]!r})", "identical",
                "format is matched without regard to case: 'FILE' writes the file format (#2121)")


def test_import_round_trip(ff, expect):
    if _pa(expect) is None:
        return
    expect.text(ff["back"][0], ff["back"][1], "import_arrow round-trips the file export (#2121)")


def test_bad_format(ff, expect):
    if _pa(expect) is None:
        return
    expect.text(f"{ff['bad']}|{ff['bad file']}", '22023 invalid export_arrow format "parquet"|none',
                "a format other than 'stream' or 'file' is refused with 22023 and writes no file (#2121)")


def test_null_format(ff, expect):
    if _pa(expect) is None:
        return
    expect.text(ff["null"], "22004 format must not be null", "a NULL format is refused with 22004 (#2121)")


def test_signature(ff, expect):
    if _pa(expect) is None:
        return
    expect.text(ff["signature"], "rel regclass, path text, format text DEFAULT 'stream'::text",
                "export_arrow takes format text DEFAULT 'stream' as its third argument (#2121)")


def test_file_format_no_crash(ff, expect):
    if _pa(expect) is None:
        return
    b, a = ff["crash0"], ff["crash1"]
    got = f"{a - b} crashes, {ff['alive']}" if b is not None and a is not None else f"{b} / {a}"
    expect.text(got, "0 crashes, 1", "no export in the file format crashed the server (#2121)")
