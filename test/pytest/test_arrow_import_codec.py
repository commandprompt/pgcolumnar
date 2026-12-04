"""pgcolumnar.import_arrow reads compressed and dictionary-encoded Arrow IPC files
(#2117). The pytest twin of `test/arrow_import_codec.sh`, every check by the shell's
name, one test per check.

import_arrow refused a record batch whose body was compressed with LZ4_FRAME or ZSTD,
and any DictionaryBatch, with 0A000. pyarrow.feather.write_feather compresses with
LZ4_FRAME by default, and pandas, polars and R write a categorical column as a
dictionary, so the default output of each could not be imported.

The files come from `test/arrow_codec_fixtures.py`, which pyarrow writes and, for the
shapes pyarrow does not write, patches. The oracle here is this file's own: pyarrow
reads each fixture back, every row is rendered as text in file order, and the md5 of
that is compared with the md5 of the imported table rendered the same way. The facts a
premise asserts (codec, raw buffers, dictionary batches, deltas) are the generator's,
read from the written file. A malformed file must be refused with XX001, store no row,
and leave the server up: the crash test imports every one of them and counts
"terminated by signal" in the server log over those imports.

Every test needs pyarrow and declines by name without it.
"""
import datetime
import hashlib
import pathlib
import subprocess
import sys
import time

import psycopg
import pytest

GENERATOR = pathlib.Path(__file__).resolve().parents[1] / "arrow_codec_fixtures.py"
M = "columnar: malformed Arrow IPC file:"


@pytest.fixture(scope="module")
def fixtures(server_dir):
    """-> {name: (path, coldef, facts)} written by the generator, or {} when it
    cannot run (pyarrow absent: each test declines first)."""
    out = server_dir / "codec"
    out.mkdir(exist_ok=True)
    out.chmod(0o755)
    res = subprocess.run([sys.executable, str(GENERATOR), str(out)],
                         capture_output=True, text=True, timeout=300)
    got = {}
    for line in res.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) == 6:
            got[parts[0]] = (parts[1], parts[2], parts[5])
    return got


@pytest.fixture(autouse=True)
def _server_up(pgc_cluster):
    """Wait out a crash recovery an earlier test caused, at most 60 s, before this
    test connects: autouse runs before pgc_conn, so each refusal reports on its own
    file and not on the restart."""
    for _ in range(60):
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True, connect_timeout=5) as c:
                c.execute("SELECT 1")
            return
        except psycopg.Error:
            time.sleep(1)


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
    """-> "<rows>|<md5>" of pyarrow's own reading of the file."""
    with open(path, "rb") as f:
        head = f.read(6)
    reader = pa.ipc.open_file(path) if head == b"ARROW1" else pa.ipc.open_stream(path)
    table = reader.read_all()
    cols = [c.to_pylist() for c in table.columns]
    lines = ["|".join(_render(c[r]) for c in cols) for r in range(table.num_rows)]
    return f"{table.num_rows}|{hashlib.md5(chr(10).join(lines).encode()).hexdigest()}"


def _fact(fixtures, name, key):
    for kv in fixtures.get(name, ("", "", ""))[2].split():
        if kv.startswith(key + "="):
            return kv.split("=", 1)[1]
    return f"(no {key} for {name})"


def _one(conn, sql):
    row = conn.execute(sql).fetchone()
    return None if row is None else row[0]


def _import(conn, fixtures, name):
    """-> "<rows imported>|<md5 of the table>", or "<SQLSTATE message>|<rows stored>"."""
    if name not in fixtures:
        return f"(no fixture {name})"
    path, cols, _ = fixtures[name]
    t = f"ci_{name}"
    conn.execute(f"DROP TABLE IF EXISTS {t}")
    conn.execute(f"CREATE TABLE {t} ({cols}) USING pgcolumnar")
    try:
        n = _one(conn, f"SELECT pgcolumnar.import_arrow('{t}', '{path}')")
    except psycopg.Error as e:
        if e.sqlstate is None:		# no server error: the connection was lost
            return f"{str(e).splitlines()[0] if str(e) else type(e).__name__}|?"
        return f"{e.sqlstate} {e.diag.message_primary}|{_one(conn, f'SELECT count(*) FROM {t}')}"
    names = [c.strip().split()[0] for c in cols.split(",")]
    expr = ", ".join(f"coalesce({c}::text, '\\N')" for c in names)
    conn.execute("SET datestyle TO ISO")
    md5 = _one(conn, f"SELECT md5(string_agg(concat_ws('|', {expr}), E'\\n' ORDER BY rid)) FROM {t}")
    return f"{n}|{md5}"


def _arm(pgc_conn, fixtures, expect, fixture):
    """The import reads every row, with the md5 of pyarrow's reading of the file."""
    pa = expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it")
    if pa is None:
        return
    want = _oracle(pa, fixtures[fixture][0]) if fixture in fixtures else f"(no fixture {fixture})"
    return _import(pgc_conn, fixtures, fixture), want


# ---- premises -----------------------------------------------------------------
def test_generator_wrote_every_file(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    expect.text(str(len(fixtures)), "48", "premise: the fixture generator wrote all 48 files")


def test_premise_lz4(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'lz4_stream', 'codec')} {_fact(f, 'lz4_stream', 'raw')} / "
                f"{_fact(f, 'lz4_file', 'format')} {_fact(f, 'lz4_file', 'codec')} {_fact(f, 'lz4_file', 'raw')}",
                "LZ4_FRAME 0 / file LZ4_FRAME 0",
                "premise: the LZ4 stream and file are LZ4_FRAME-compressed in every buffer")


def test_premise_zstd(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'zstd_stream', 'codec')} {_fact(f, 'zstd_stream', 'raw')} / "
                f"{_fact(f, 'zstd_file', 'format')} {_fact(f, 'zstd_file', 'codec')} {_fact(f, 'zstd_file', 'raw')}",
                "ZSTD 0 / file ZSTD 0",
                "premise: the ZSTD stream and file are ZSTD-compressed in every buffer")


def test_premise_mixed(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'lz4_mixed', 'codec')} {_fact(f, 'lz4_mixed', 'raw')}/{_fact(f, 'lz4_mixed', 'compressed')} "
                f"{_fact(f, 'zstd_mixed', 'codec')} {_fact(f, 'zstd_mixed', 'raw')}/{_fact(f, 'zstd_mixed', 'compressed')}",
                "LZ4_FRAME 12/12 ZSTD 12/12",
                "premise: the mixed bodies store 12 buffers behind a length of -1 and 12 compressed")


def test_premise_feather(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'feather_default', 'format')} {_fact(f, 'feather_default', 'codec')} "
                f"{_fact(f, 'feather_default', 'dicts')}",
                "file LZ4_FRAME 1",
                "premise: pyarrow's default Feather output is an LZ4_FRAME IPC file with a dictionary batch")


def test_premise_dict(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'dict_stream', 'dicts')} {_fact(f, 'dict_stream', 'batches')} "
                f"{_fact(f, 'dict_zstd', 'codec')}",
                "3 2 ZSTD",
                "premise: the dictionary stream carries 3 dictionary batches and 2 record batches")


def test_premise_delta(fixtures, expect):
    pa = expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it")
    if pa is None:
        return
    f = fixtures
    # pyarrow's own count of the delta stream's dictionary messages agrees
    stats = "(no delta_stream)"
    if "delta_stream" in f:
        r = pa.ipc.open_stream(f["delta_stream"][0])
        r.read_all()
        stats = f"{r.stats.num_dictionary_deltas}+{r.stats.num_replaced_dictionaries}"
    expect.text(f"{_fact(f, 'delta_stream', 'dicts')}/{_fact(f, 'delta_stream', 'deltas')} "
                f"{_fact(f, 'delta_file', 'dicts')}/{_fact(f, 'delta_file', 'deltas')} "
                f"{_fact(f, 'delta_lz4', 'codec')} {stats}",
                "3/1 2/1 LZ4_FRAME 1+1",
                "premise: the delta stream carries one delta and one replacement dictionary,"
                " the delta file one delta")


def test_premise_nested_nofcs(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    f = fixtures
    expect.text(f"{_fact(f, 'dict_nested', 'dicts')} {_fact(f, 'zstd_nofcs', 'codec')} "
                f"{_fact(f, 'zstd_nofcs', 'nofcs')} {_fact(f, 'bad_ratio_zstd', 'nofcs')}",
                "3 ZSTD 1 1",
                "premise: the nested file carries 3 dictionary batches,"
                " the no-content-size file 1 ZSTD frame without one")


# ---- compressed bodies ------------------------------------------------------------
def test_lz4_stream(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "lz4_stream")
    if r:
        expect.text(r[0], r[1], "an LZ4_FRAME-compressed IPC stream imports every row with pyarrow's md5 (#2117)")


def test_zstd_stream(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "zstd_stream")
    if r:
        expect.text(r[0], r[1], "a ZSTD-compressed IPC stream imports every row with pyarrow's md5 (#2117)")


def test_lz4_file(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "lz4_file")
    if r:
        expect.text(r[0], r[1], "an LZ4_FRAME-compressed IPC file imports every row with pyarrow's md5 (#2117)")


def test_zstd_file(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "zstd_file")
    if r:
        expect.text(r[0], r[1], "a ZSTD-compressed IPC file imports every row with pyarrow's md5 (#2117)")


def test_lz4_mixed(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "lz4_mixed")
    if r:
        expect.text(r[0], r[1],
                    "an LZ4_FRAME body with buffers stored uncompressed behind a length of -1 imports every row (#2117)")


def test_zstd_mixed(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "zstd_mixed")
    if r:
        expect.text(r[0], r[1],
                    "a ZSTD body with buffers stored uncompressed behind a length of -1 imports every row (#2117)")


def test_feather_default(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "feather_default")
    if r:
        expect.text(r[0], r[1], "pyarrow's default Feather v2 output imports every row with pyarrow's md5 (#2117)")


def test_zstd_nofcs(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "zstd_nofcs")
    if r:
        expect.text(r[0], r[1], "a ZSTD frame that states no content size imports every row (#2117)")


# ---- dictionaries ---------------------------------------------------------------------
def test_dict_stream(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "dict_stream")
    if r:
        expect.text(r[0], r[1], "dictionary-encoded strings, int64s and dates with NULLs import from a stream (#2117)")


def test_dict_file(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "dict_file")
    if r:
        expect.text(r[0], r[1],
                    "dictionary-encoded strings, int64s and dates with NULLs import from an IPC file (#2117)")


def test_dict_zstd(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "dict_zstd")
    if r:
        expect.text(r[0], r[1], "a ZSTD-compressed stream with dictionary batches imports every row (#2117)")


def test_index_int8(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_int8")
    if r:
        expect.text(r[0], r[1], "a dictionary with int8 indices imports every row (#2117)")


def test_index_int16(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_int16")
    if r:
        expect.text(r[0], r[1], "a dictionary with int16 indices imports every row (#2117)")


def test_index_int32(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_int32")
    if r:
        expect.text(r[0], r[1], "a dictionary with int32 indices imports every row (#2117)")


def test_index_int64(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_int64")
    if r:
        expect.text(r[0], r[1], "a dictionary with int64 indices imports every row (#2117)")


def test_index_uint8(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_uint8")
    if r:
        expect.text(r[0], r[1], "a dictionary with uint8 indices up to 255 imports every row (#2117)")


def test_index_uint16(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_uint16")
    if r:
        expect.text(r[0], r[1], "a dictionary with uint16 indices up to 39999 imports every row (#2117)")


def test_index_uint32(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_uint32")
    if r:
        expect.text(r[0], r[1], "a dictionary with uint32 indices imports every row (#2117)")


def test_index_uint64(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "index_uint64")
    if r:
        expect.text(r[0], r[1], "a dictionary with uint64 indices imports every row (#2117)")


def test_delta_stream(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "delta_stream")
    if r:
        expect.text(r[0], r[1],
                    "a stream with a delta dictionary and then a replacement dictionary imports every row (#2117)")


def test_delta_file(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "delta_file")
    if r:
        expect.text(r[0], r[1], "an IPC file with a delta dictionary imports every row (#2117)")


def test_delta_lz4(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "delta_lz4")
    if r:
        expect.text(r[0], r[1],
                    "an LZ4_FRAME stream with a delta and a replacement dictionary imports every row (#2117)")


def test_dict_nested(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "dict_nested")
    if r:
        expect.text(r[0], r[1],
                    "a list of dictionary-encoded strings, and a dictionary of such lists, import every row (#2117)")


# ---- padding ---------------------------------------------------------------------------
def test_padded64(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "padded64")
    if r:
        expect.text(r[0], r[1], "a ZSTD body whose every buffer is padded to a multiple of 64 bytes imports every row")


# ---- a buffer no field reads ---------------------------------------------------------------
HWM = r"SELECT substring(pg_read_file('/proc/self/status') from 'VmHWM:\s*(\d+)')"


def _peak(pgc_cluster, fixtures, name):
    """-> "<rows> rows, peak under 64 MB" when the import's backend grew its peak
    resident memory (VmHWM) by less than 64 MB over the import, or the rows and the
    growth in kB, or the error. One session reads the peak, imports, and reads it again."""
    if name not in fixtures:
        return f"(no fixture {name})"
    path, cols, _ = fixtures[name]
    t = f"cp_{name}"
    try:
        with psycopg.connect(pgc_cluster.dsn(), autocommit=True) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {t}")
            conn.execute(f"CREATE TABLE {t} ({cols}) USING pgcolumnar")
            base = int(_one(conn, HWM))
            rows = _one(conn, f"SELECT pgcolumnar.import_arrow('{t}', '{path}')")
            peak = int(_one(conn, HWM))
    except (psycopg.Error, TypeError, ValueError) as e:
        return f"(no reading: {e})"
    if peak - base < 65536:
        return f"{rows} rows, peak under 64 MB"
    return f"{rows} rows, peak rose {peak - base} kB"


def test_extra_buffer_premise(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    got = (f"{_fact(fixtures, 'extra_buffer', 'buffers')} {_fact(fixtures, 'extra_buffer', 'codec')} "
           f"{_fact(fixtures, 'extra_buffer', 'nofcs')}")
    expect.text(got, "5 ZSTD 1",
                "premise: extra_buffer's batch holds 5 buffers, the fifth a ZSTD frame that states no content size")


def test_extra_buffer(pgc_conn, fixtures, expect):
    r = _arm(pgc_conn, fixtures, expect, "extra_buffer")
    if r:
        expect.text(r[0], r[1],
                    "a batch with a fifth buffer that no field reads, claiming 2^28 bytes, imports its 4 rows")


def test_extra_buffer_peak(pgc_cluster, fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    expect.text(_peak(pgc_cluster, fixtures, "extra_buffer"), "4 rows, peak under 64 MB",
                "importing that batch raises the backend's peak memory by less than 64 MB:"
                " the unread buffer is not decompressed")


# ---- malformed files ---------------------------------------------------------------------
# Each over_* buffer claims 2^28 bytes behind a ZSTD frame of RLE blocks: under the 1 GB
# limit and within what the frame can expand to, so only what its field can read bounds
# it. The batch declares 4 rows.
OVER = "claims an uncompressed length of 268435456 bytes, more than its field can use"
OVER20 = "claims an uncompressed length of 1048576 bytes, more than its field can use"

# fixture -> the refusal it must get, "SQLSTATE message|rows stored"
BAD = {
    "bad_claim_long": f"XX001 {M} compressed buffer 2 does not decompress to the 128 bytes it claims|0",
    "bad_claim_short": f"XX001 {M} compressed buffer 1 does not decompress to the 7999 bytes it claims|0",
    "bad_claim_huge": f"XX001 {M} compressed buffer 1 claims an uncompressed length of 1099511627776 bytes|0",
    "bad_claim_neg": f"XX001 {M} compressed buffer 1 claims an uncompressed length of -2 bytes|0",
    "bad_ratio_lz4": f"XX001 {M} compressed buffer 1 is too short to decompress to the 536870912 bytes it claims|0",
    "bad_ratio_zstd": f"XX001 {M} compressed buffer 3 is too short to decompress to the 536870912 bytes it claims|0",
    "bad_trunc_lz4": f"XX001 {M} compressed buffer 1 does not decompress to the 8000 bytes it claims|0",
    "bad_trunc_zstd": f"XX001 {M} compressed buffer 1 does not decompress to the 8000 bytes it claims|0",
    "bad_short": f"XX001 {M} compressed buffer 1 is 5 bytes, too short for its 8-byte length prefix|0",
    "bad_codec": f"XX001 {M} unknown body compression codec 9|0",
    "bad_dict_id": f"XX001 {M} DictionaryBatch for dictionary id 77, which no field of the schema uses|0",
    "bad_dict_claim": f"XX001 {M} compressed buffer 0 does not decompress to the 4 bytes it claims|0",
    "bad_index_past": f"XX001 {M} dictionary index 5 is out of range for dictionary id 0 of 5 values|0",
    "bad_index_neg": f"XX001 {M} dictionary index -1 is out of range for dictionary id 0 of 256 values|0",
    "over_int64": f"XX001 {M} compressed buffer 3 {OVER}|0",
    "over_wide": f"XX001 {M} compressed buffer 0 {OVER}|0",
    "over_utf8": f"XX001 {M} compressed buffer 4 {OVER}|0",
    "over_list": f"XX001 {M} compressed buffer 5 {OVER}|0",
    "over_dict": f"XX001 {M} compressed buffer 2 {OVER}|0",
    "over_lz4_int64": f"XX001 {M} compressed buffer 3 {OVER20}|0",
    "over_lz4_wide": f"XX001 {M} compressed buffer 0 {OVER20}|0",
}


def _bad(pgc_conn, fixtures, expect, fixture):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return None
    return _import(pgc_conn, fixtures, fixture), BAD[fixture]


def test_bad_claim_long(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_claim_long")
    if r:
        expect.text(r[0], r[1],
                    "a compressed buffer that claims 3 bytes more than it holds is refused with XX001 (#2117)")


def test_bad_claim_short(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_claim_short")
    if r:
        expect.text(r[0], r[1],
                    "a compressed buffer that claims one byte less than it holds is refused with XX001 (#2117)")


def test_bad_claim_huge(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_claim_huge")
    if r:
        expect.text(r[0], r[1], "a compressed buffer that claims 2^40 uncompressed bytes is refused with XX001 (#2117)")


def test_bad_claim_neg(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_claim_neg")
    if r:
        expect.text(r[0], r[1],
                    "a compressed buffer that claims an uncompressed length of -2 is refused with XX001 (#2117)")


def test_bad_ratio_lz4(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_ratio_lz4")
    if r:
        expect.text(r[0], r[1], "an LZ4_FRAME buffer that claims 2^29 bytes, beyond what its bytes can expand to,"
                    " is refused with XX001 (#2117)")


def test_bad_ratio_zstd(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_ratio_zstd")
    if r:
        expect.text(r[0], r[1], "a ZSTD buffer without a content size that claims 2^29 bytes is refused with XX001 (#2117)")


def test_bad_trunc_lz4(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_trunc_lz4")
    if r:
        expect.text(r[0], r[1], "an LZ4_FRAME buffer cut to half its length is refused with XX001 (#2117)")


def test_bad_trunc_zstd(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_trunc_zstd")
    if r:
        expect.text(r[0], r[1], "a ZSTD buffer cut to half its length is refused with XX001 (#2117)")


def test_bad_short(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_short")
    if r:
        expect.text(r[0], r[1],
                    "a compressed buffer shorter than its 8-byte length prefix is refused with XX001 (#2117)")


def test_bad_codec(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_codec")
    if r:
        expect.text(r[0], r[1], "an unknown body compression codec is refused with XX001 (#2117)")


def test_bad_dict_id(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_dict_id")
    if r:
        expect.text(r[0], r[1], "a DictionaryBatch for an id that no field uses is refused with XX001 (#2117)")


def test_bad_dict_claim(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_dict_claim")
    if r:
        expect.text(r[0], r[1],
                    "a compressed DictionaryBatch buffer that claims a wrong length is refused with XX001 (#2117)")


def test_bad_index_past(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_index_past")
    if r:
        expect.text(r[0], r[1], "a dictionary index one past the end of its dictionary is refused with XX001 (#2117)")


def test_bad_index_neg(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "bad_index_neg")
    if r:
        expect.text(r[0], r[1],
                    "a negative int8 dictionary index is refused with XX001, not read as unsigned (#2117)")


def test_over_premise(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    got = (f"{_fact(fixtures, 'over_int64', 'codec')} {_fact(fixtures, 'over_int64', 'nofcs')} "
           f"{_fact(fixtures, 'over_wide', 'nofcs')} {_fact(fixtures, 'over_utf8', 'nofcs')} "
           f"{_fact(fixtures, 'over_list', 'nofcs')} {_fact(fixtures, 'over_dict', 'nofcs')}/"
           f"{_fact(fixtures, 'over_dict', 'dicts')}")
    expect.text(got, "ZSTD 1 16 1 1 1/1",
                "premise: the over_* files are ZSTD frames that state no content size, 16 of them in the 8-column one")


def test_over_int64(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "over_int64")
    if r:
        expect.text(r[0], r[1], "a 4-row int64 column whose data buffer claims 2^28 bytes is refused with XX001"
                    " before it is decompressed")


def test_over_wide(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "over_wide")
    if r:
        expect.text(r[0], r[1], "a 4-row batch of 8 int64 columns whose 16 buffers each claim 2^28 bytes is refused"
                    " with XX001 at its first buffer")


def test_over_utf8(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "over_utf8")
    if r:
        expect.text(r[0], r[1], "a 4-row string column whose data buffer claims 2^28 bytes, past its last offset,"
                    " is refused with XX001")


def test_over_list(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "over_list")
    if r:
        expect.text(r[0], r[1], "a list column of 4 elements whose element buffer claims 2^28 bytes is refused with XX001")


def test_over_dict(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "over_dict")
    if r:
        expect.text(r[0], r[1], "a DictionaryBatch whose string data buffer claims 2^28 bytes for 2 values"
                    " is refused with XX001")



def test_over_lz4_premise(fixtures, expect):
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    got = (f"{_fact(fixtures, 'over_lz4_int64', 'codec')} {_fact(fixtures, 'over_lz4_wide', 'codec')} "
           f"{_fact(fixtures, 'over_lz4_wide', 'compressed')}")
    expect.text(got, "LZ4_FRAME LZ4_FRAME 16",
                "premise: the over_lz4_* files are LZ4_FRAME, with 16 compressed buffers in the 8-column one")


def test_over_lz4_int64(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "over_lz4_int64")
    if r:
        expect.text(r[0], r[1], "an LZ4_FRAME 4-row int64 column whose data buffer claims 2^20 bytes, within the ratio"
                    " bound, is refused with XX001")


def test_over_lz4_wide(pgc_conn, fixtures, expect):
    r = _bad(pgc_conn, fixtures, expect, "over_lz4_wide")
    if r:
        expect.text(r[0], r[1], "a 4-row LZ4_FRAME batch of 8 int64 columns whose 16 buffers each claim 2^20 bytes is"
                    " refused with XX001 at its first buffer")

def _crashes(pgc_cluster):
    """-> how many backends the server log says died, or None when it can't be read:
    a blind count must not read as "no crashes"."""
    try:
        return (pgc_cluster.datadir / "server.log").read_text(errors="replace").count("terminated by signal")
    except OSError:
        return None


def test_no_malformed_file_crashed_the_server(pgc_cluster, fixtures, expect):
    """Imports every malformed file on a fresh connection each, because a crash ends
    every backend, then counts the crashes the server log reports over them."""
    if expect.require_module(
        "pyarrow", name="pyarrow not available; the Arrow codec and dictionary suite builds its files with it") is None:
        return
    before = _crashes(pgc_cluster)
    for fixture in BAD:
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True, connect_timeout=10) as conn:
                _import(conn, fixtures, fixture)
        except psycopg.Error:
            pass
    after = _crashes(pgc_cluster)
    alive = "?"
    for _ in range(60):		# after a crash, the server answers once recovery ends
        try:
            with psycopg.connect(pgc_cluster.dsn(), autocommit=True, connect_timeout=5) as conn:
                alive = str(_one(conn, "SELECT 1"))
            break
        except psycopg.Error as e:
            alive = f"no connection: {e}"
            time.sleep(1)
    got = f"{after - before} crashes, {alive}" if before is not None and after is not None \
        else f"{before} / {after}"
    expect.text(got, "0 crashes, 1", "no malformed compressed or dictionary file crashed the server (#2117)")
