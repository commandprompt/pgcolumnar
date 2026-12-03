#!/usr/bin/env python3
"""Write the parquet_encodings fixtures into DIR (argv[1]), for both twins (#2125).

Usage:  python3 test/craft_parquet_encodings.py DIR

THE VALUE ENCODINGS. Every file in the first group stores one column `c` (plus an
`id` column, PLAIN) with one of the encodings the reader used to refuse as
corrupt: DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY and
BYTE_STREAM_SPLIT, across the physical types each one applies to, once with
DATA_PAGE (v1) pages and once with DATA_PAGE_V2 pages. Each is written with small
pages, so a column chunk holds several, and with NULLs, negative numbers, the
INT32 and INT64 extremes side by side (deltas that wrap), empty strings and long
shared prefixes.

    <case>_v1.parquet / <case>_v2.parquet   the file
    <case>_v1.tsv / <case>_v2.tsv           what PYARROW reads from that file, as
                                            COPY text for the column list in
                                            cases.txt, so the oracle never goes
                                            through the reader under test
    cases.txt                               "<case> <column list>" per case
    manifest.txt                            one line per file, read from the
                                            file itself: "<file> <encoding>
                                            <has-it yes|no> <page version wanted>
                                            <page versions found> <data pages>"

wide_v2.parquet holds one column of each kind side by side (DATA_PAGE_V2), with
wide_v2.tsv beside it, for import_parquet and the foreign table.

duck_v2.parquet is DuckDB's own `parquet_version 'v2'` output, written only when
the duckdb module imports (duck.txt says "duckdb yes" or "duckdb no"), with
duck_v2.tsv as pyarrow reads it and duck.txt carrying DuckDB's own count and sum.

MALFORMED PAGES. Each m_*.parquet is an uncompressed v1 file whose single data
page was damaged in place, so the footer, offsets and sizes outside the page stay
valid and only the encoded values are wrong. A crafted stream is spliced into the
page's value bytes and padded with zeros to the page's length. m_dba_ok.parquet is
the control: a hand-built, VALID DELTA_BYTE_ARRAY stream spliced the same way,
whose values are in m_dba_ok.tsv, so a refusal of the others is the stream's
fault and not the splice's. m_unsupported.parquet declares BIT_PACKED, an
encoding the reader does not decode for values.

Written fresh for pgColumnar.
"""
import decimal
import os
import random
import struct
import sys
import uuid

import pyarrow as pa
import pyarrow.parquet as pq

W = sys.argv[1]
N = 3000
PAGE = 1024                     # bytes: several data pages per column chunk

I32_MIN, I32_MAX = -2**31, 2**31 - 1
I64_MIN, I64_MAX = -2**63, 2**63 - 1


# ---------------------------------------------------------------------------
# A Thrift compact-protocol walker, just enough to find the page headers.
# ---------------------------------------------------------------------------
def _uvar(b, pos):
    v = shift = 0
    while True:
        x = b[pos]
        pos += 1
        v |= (x & 0x7F) << shift
        if not x & 0x80:
            return v, pos
        shift += 7


def _zz(v):
    return (v >> 1) ^ -(v & 1)


def _skip(b, pos, t):
    if t in (1, 2):
        return pos
    if t == 3:
        return pos + 1
    if t in (4, 5, 6):
        return _uvar(b, pos)[1]
    if t == 7:
        return pos + 8
    if t == 8:
        n, pos = _uvar(b, pos)
        return pos + n
    if t in (9, 10):
        h = b[pos]
        pos += 1
        n, et = h >> 4, h & 0x0F
        if n == 15:
            n, pos = _uvar(b, pos)
        for _ in range(n):
            pos = _skip(b, pos, et)
        return pos
    if t == 11:
        n, pos = _uvar(b, pos)
        if n:
            kv = b[pos]
            pos += 1
            for _ in range(n):
                pos = _skip(b, pos, kv >> 4)
                pos = _skip(b, pos, kv & 0x0F)
        return pos
    if t == 12:
        return _struct(b, pos, (), {})
    raise ValueError(f"thrift type {t}")


def _struct(b, pos, path, out):
    """Walk one struct; record every i32/i64 field as out[path + (id,)] = (value, start, end)."""
    last = 0
    while True:
        h = b[pos]
        pos += 1
        t, d = h & 0x0F, h >> 4
        if t == 0:
            return pos
        if d:
            fid = last + d
        else:
            z, pos = _uvar(b, pos)
            fid = _zz(z)
        last = fid
        if t in (5, 6):
            start = pos
            v, pos = _uvar(b, pos)
            out[path + (fid,)] = (_zz(v), start, pos)
        elif t == 12:
            pos = _struct(b, pos, path + (fid,), out)
        else:
            pos = _skip(b, pos, t)


def pages(path, col=0):
    """-> [(page dict)] for the first row group's column `col`, walked from its page headers."""
    md = pq.ParquetFile(path).metadata.row_group(0).column(col)
    start = md.dictionary_page_offset if md.has_dictionary_page else md.data_page_offset
    end = start + md.total_compressed_size
    b = open(path, "rb").read()
    out = []
    pos = start
    while pos < end:
        f = {}
        body = _struct(b, pos, (), f)
        csize = f[(3,)][0]
        out.append({"type": f[(1,)][0], "hdr": pos, "body": body, "csize": csize, "f": f})
        pos = body + csize
    return out


# ---------------------------------------------------------------------------
# A DELTA_BINARY_PACKED encoder, for the hand-built streams below.
# ---------------------------------------------------------------------------
def _uleb(v):
    out = bytearray()
    while True:
        x = v & 0x7F
        v >>= 7
        if v:
            out.append(x | 0x80)
        else:
            out.append(x)
            return bytes(out)


def _zzenc(v):
    return _uleb((v << 1) ^ (v >> 63) if v >= 0 else ((-v) << 1) - 1)


def dbp_encode(values, block=128, mbs=4):
    """DELTA_BINARY_PACKED for small int32 streams (lengths), per the Parquet spec."""
    vpm = block // mbs
    out = bytearray(_uleb(block) + _uleb(mbs) + _uleb(len(values)) +
                    _zzenc(values[0] if values else 0))
    rest = values[1:]
    prev = values[0] if values else 0
    i = 0
    while i < len(rest):
        blk = rest[i:i + block]
        deltas = []
        for v in blk:
            deltas.append(v - prev)
            prev = v
        mn = min(deltas)
        adj = [d - mn for d in deltas]
        widths = []
        bodies = bytearray()
        for m in range(mbs):
            mb = adj[m * vpm:(m + 1) * vpm]
            if not mb:
                widths.append(0)
                continue
            bw = max(mb).bit_length()
            widths.append(bw)
            mb = mb + [0] * (vpm - len(mb))
            acc = nbits = 0
            for x in mb:
                acc |= x << nbits
                nbits += bw
            bodies += acc.to_bytes(vpm * bw // 8, "little") if bw else b""
        out += _zzenc(mn) + bytes(widths) + bodies
        i += block
    return bytes(out)


# ---------------------------------------------------------------------------
# COPY text for what pyarrow read.
# ---------------------------------------------------------------------------
def _esc(s):
    return s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")


def _float(v):
    if v != v:
        return "NaN"
    if v in (float("inf"), float("-inf")):
        return "Infinity" if v > 0 else "-Infinity"
    return repr(v)


def _cell(v, kind):
    if v is None:
        return "\\N"
    if kind in ("int", "bigint"):
        return str(v)
    if kind in ("real", "float8"):
        return _float(v)
    if kind == "text":
        return _esc(v)
    if kind == "date":
        return v.isoformat()
    if kind.startswith("numeric"):
        return str(v)
    if kind == "uuid":
        return str(v if isinstance(v, uuid.UUID) else uuid.UUID(bytes=v))
    if kind == "bigint[]":
        return "{" + ",".join("NULL" if x is None else str(x) for x in v) + "}"
    raise ValueError(kind)


def write_tsv(path, tsv, kinds):
    t = pq.read_table(path)                       # pyarrow's own decode of the file
    cols = [t.column(i).to_pylist() for i in range(t.num_columns)]
    with open(tsv, "w", encoding="utf-8") as f:
        for r in range(t.num_rows):
            f.write("\t".join(_cell(cols[c][r], kinds[c]) for c in range(len(kinds))) + "\n")


# ---------------------------------------------------------------------------
# The values.
# ---------------------------------------------------------------------------
rnd = random.Random(2125)


def ints(lo, hi):
    out = []
    for i in range(N):
        k = i % 10
        if i % 13 == 0:
            out.append(None)
        elif k == 0:
            out.append(lo)
        elif k == 1:
            out.append(hi)
        elif k == 2:
            out.append(-i)
        elif k == 3:
            out.append((i * 7919) % hi)
        elif k == 4:
            out.append(rnd.randint(lo, hi))
        elif k == 5:
            out.append(0)
        else:
            out.append(i)
    return out


def floats(big, tiny):
    special = [float("nan"), float("inf"), float("-inf"), -0.0, tiny, big, -big]
    out = []
    for i in range(N):
        if i % 11 == 0:
            out.append(None)
        elif i % 50 < len(special):
            out.append(special[i % 50])
        elif i % 3 == 0:
            out.append(-i * 1.5)
        else:
            out.append(i * 0.1)
    return out


def strs_dlba():
    out = []
    for i in range(N):
        if i % 11 == 0:
            out.append(None)
        elif i % 5 == 0:
            out.append("")
        elif i % 97 == 0:
            out.append("tab\there\\back\nline")
        else:
            out.append("v" * (i % 37) + "\u00e9\u2713" + str(i))
    return out


def strs_dba():
    base = "https://example.org/" + "segment/" * 20
    out = []
    for i in range(N):
        if i % 13 == 0:
            out.append(None)
        elif i % 9 == 0:
            out.append("")
        elif i % 17 == 0:
            out.append("z%d" % i)            # shares no prefix with its neighbours
        else:
            out.append(base + "%06d/" % (i // 10) + "x" * (i % 7))
    return out


def uuids():
    out = []
    for i in range(N):
        if i % 13 == 0:
            out.append(None)
        elif i % 7 == 0:
            out.append(rnd.getrandbits(128).to_bytes(16, "big"))
        else:
            out.append(b"\x12\x34" + b"\x00" * 10 + i.to_bytes(4, "big"))
    return out


def decimals():
    ext = decimal.Decimal("999999999999999999.99")
    out = []
    for i in range(N):
        if i % 13 == 0:
            out.append(None)
        elif i % 10 == 0:
            out.append(ext)
        elif i % 10 == 1:
            out.append(-ext)
        else:
            out.append(decimal.Decimal(i * 12345 - 10**7) / 100)
    return out


def lists():
    out = []
    for i in range(N):
        if i % 7 == 0:
            out.append(None)
        else:
            v = (i * 1000003) * (-1 if i % 2 else 1)
            out.append([v + k if (i + k) % 5 else None for k in range(i % 5)])
    return out


I32 = ints(I32_MIN, I32_MAX)
I64 = ints(I64_MIN, I64_MAX)
DATES = [None if v is None else (v % 200000) - 100000 for v in I32]

# case -> (pyarrow type, values, pg kind, encoding, column path)
CASES = {
    "dbp_int32":      (pa.int32(), I32, "int", "DELTA_BINARY_PACKED"),
    "dbp_int64":      (pa.int64(), I64, "bigint", "DELTA_BINARY_PACKED"),
    "dbp_date":       (pa.date32(), DATES, "date", "DELTA_BINARY_PACKED"),
    "dbp_list":       (pa.list_(pa.int64()), lists(), "bigint[]", "DELTA_BINARY_PACKED"),
    "dlba_text":      (pa.string(), strs_dlba(), "text", "DELTA_LENGTH_BYTE_ARRAY"),
    "dba_text":       (pa.string(), strs_dba(), "text", "DELTA_BYTE_ARRAY"),
    "dba_uuid":       (pa.uuid(), uuids(), "uuid", "DELTA_BYTE_ARRAY"),
    "dba_decimal":    (pa.decimal128(20, 2), decimals(), "numeric(20,2)", "DELTA_BYTE_ARRAY"),
    "bss_float":      (pa.float32(), floats(3.4e38, 1e-40), "real", "BYTE_STREAM_SPLIT"),
    "bss_double":     (pa.float64(), floats(1.7e308, 5e-324), "float8", "BYTE_STREAM_SPLIT"),
    "bss_int32":      (pa.int32(), I32, "int", "BYTE_STREAM_SPLIT"),
    "bss_int64":      (pa.int64(), I64, "bigint", "BYTE_STREAM_SPLIT"),
    "bss_decimal":    (pa.decimal128(20, 2), decimals(), "numeric(20,2)", "BYTE_STREAM_SPLIT"),
}


def _write(path, table, encodings, version, compression="snappy"):
    bss = [c for c, e in encodings.items() if e == "BYTE_STREAM_SPLIT"]
    other = {c: e for c, e in encodings.items() if e != "BYTE_STREAM_SPLIT"}
    pq.write_table(table, path, use_dictionary=False, compression=compression,
                   column_encoding=other or None, use_byte_stream_split=bss or False,
                   data_page_version=version, data_page_size=PAGE)


def _leaf(name, typ):
    return name + ".list.element" if pa.types.is_list(typ) else name


def _manifest_line(path, col, enc, version):
    md = pq.ParquetFile(path).metadata.row_group(0).column(col)
    pts = sorted({p["type"] for p in pages(path, col) if p["type"] in (0, 3)})
    ndata = sum(1 for p in pages(path, col) if p["type"] in (0, 3))
    found = ",".join({0: "v1", 3: "v2"}[t] for t in pts) or "none"
    return (f"{os.path.basename(path)} {enc} {'yes' if enc in md.encodings else 'no'} "
            f"v{version[0]} {found} {ndata}\n")


os.makedirs(W, exist_ok=True)
with open(f"{W}/cases.txt", "w") as cases, open(f"{W}/manifest.txt", "w") as man:
    for case, (typ, vals, kind, enc) in CASES.items():
        cases.write(f"{case} id bigint, c {kind}\n")
        t = pa.table({"id": pa.array(range(N), pa.int64()), "c": pa.array(vals, typ)})
        for version in ("1.0", "2.0"):
            p = f"{W}/{case}_v{version[0]}.parquet"
            _write(p, t, {_leaf("c", typ): enc}, version)
            write_tsv(p, f"{W}/{case}_v{version[0]}.tsv", ["bigint", kind])
            man.write(_manifest_line(p, 1, enc, version))

    # one file holding every kind side by side, for import_parquet and the FDW
    wide = pa.table({
        "id": pa.array(range(N), pa.int64()),
        "i": pa.array(I32, pa.int32()),
        "s": pa.array(strs_dlba(), pa.string()),
        "p": pa.array(strs_dba(), pa.string()),
        "f": pa.array(floats(1.7e308, 5e-324), pa.float64()),
        "r": pa.array(floats(3.4e38, 1e-40), pa.float32()),
        "u": pa.array(uuids(), pa.uuid()),
        "d": pa.array(decimals(), pa.decimal128(20, 2)),
    })
    wenc = {"id": "DELTA_BINARY_PACKED", "i": "DELTA_BINARY_PACKED",
            "s": "DELTA_LENGTH_BYTE_ARRAY", "p": "DELTA_BYTE_ARRAY",
            "f": "BYTE_STREAM_SPLIT", "r": "BYTE_STREAM_SPLIT",
            "u": "DELTA_BYTE_ARRAY", "d": "BYTE_STREAM_SPLIT"}
    _write(f"{W}/wide_v2.parquet", wide, wenc, "2.0", compression="zstd")
    write_tsv(f"{W}/wide_v2.parquet", f"{W}/wide_v2.tsv",
              ["bigint", "int", "text", "text", "float8", "real", "uuid", "numeric(20,2)"])
    for ci, (c, enc) in enumerate(wenc.items()):
        man.write(_manifest_line(f"{W}/wide_v2.parquet", ci, enc, "2.0").replace(
            "wide_v2.parquet", f"wide_v2.parquet:{c}", 1))

# DuckDB's own v2 output, as the issue reproduced it
try:
    import duckdb
except ImportError:
    duckdb = None
with open(f"{W}/duck.txt", "w") as f:
    if duckdb is None:
        f.write("duckdb no\n")
    else:
        con = duckdb.connect()
        con.execute("COPY (SELECT i::BIGINT AS id, (i / 3.0)::DOUBLE AS f, 's' || i AS s "
                    "FROM range(1000) t(i)) TO '%s/duck_v2.parquet' "
                    "(FORMAT parquet, PARQUET_VERSION 'v2')" % W)
        cnt, sm = con.execute("SELECT count(*), sum(id) FROM read_parquet('%s/duck_v2.parquet')"
                              % W).fetchone()
        md = pq.ParquetFile(f"{W}/duck_v2.parquet").metadata.row_group(0)
        encs = []
        for ci in range(md.num_columns):
            e = [x for x in md.column(ci).encodings if x not in ("RLE", "PLAIN")]
            encs.append(md.column(ci).path_in_schema + "=" + "/".join(e or ["PLAIN"]))
        write_tsv(f"{W}/duck_v2.parquet", f"{W}/duck_v2.tsv", ["bigint", "float8", "text"])
        f.write("duckdb yes\n")
        f.write(f"answer {cnt}|{sm}\n")
        f.write("encodings " + " ".join(encs) + "\n")


# ---------------------------------------------------------------------------
# Malformed pages.
# ---------------------------------------------------------------------------
M = 300
mrnd = random.Random(21250)


def _base(name, arr, enc):
    p = f"{W}/{name}.parquet"
    t = pa.table({"c": arr}, schema=pa.schema([pa.field("c", arr.type, nullable=False)]))
    _write(p, t, {"c": enc}, "1.0", compression="none")
    pg = [x for x in pages(p) if x["type"] == 0]
    assert len(pg) == 1, (name, len(pg))
    return bytearray(open(p, "rb").read()), pg[0]


def _save(name, b):
    with open(f"{W}/{name}.parquet", "wb") as f:
        f.write(bytes(b))


def _splice(b, pg, stream):
    assert len(stream) <= pg["csize"], (len(stream), pg["csize"])
    out = bytearray(b)
    out[pg["body"]:pg["body"] + pg["csize"]] = stream + b"\x00" * (pg["csize"] - len(stream))
    return out


def _halve(b, pg):
    """Shrink the page's declared sizes to half, keeping each varint's byte length."""
    out = bytearray(b)
    for fid in (2, 3):
        v, s, e = pg["f"][(fid,)]
        nv = v // 2
        enc = _zzenc(nv)
        assert len(enc) == e - s, (v, nv)
        out[s:e] = enc
    return out


dbp_b, dbp_pg = _base("m_dbp_base", pa.array([mrnd.randint(I64_MIN, I64_MAX) for _ in range(M)],
                                              pa.int64()), "DELTA_BINARY_PACKED")
dlba_b, dlba_pg = _base("m_dlba_base", pa.array(["s%07d-%s" % (i, "q" * (i % 9)) for i in range(M)]),
                        "DELTA_LENGTH_BYTE_ARRAY")
dba_b, dba_pg = _base("m_dba_base", pa.array(["p%05d-%032x" % (i, mrnd.getrandbits(128)) for i in range(M)]),
                      "DELTA_BYTE_ARRAY")
bss_b, bss_pg = _base("m_bss_base", pa.array([i * 0.5 for i in range(M)], pa.float64()),
                      "BYTE_STREAM_SPLIT")
uu_b, uu_pg = _base("m_uuid_base", pa.array([mrnd.getrandbits(128).to_bytes(16, "big") for i in range(M)], pa.uuid()),
                    "DELTA_BYTE_ARRAY")

# the first miniblock's bit width, 65, wider than any INT64
body = dbp_pg["body"]
pos = body
for _ in range(4):                      # block size, miniblocks, total, first value
    pos = _uvar(dbp_b, pos)[1]
pos = _uvar(dbp_b, pos)[1]              # the first block's min delta
bad = bytearray(dbp_b)
bad[pos] = 65
_save("m_dbp_bitwidth", bad)

# 2^26 miniblocks per block, in a block of 2^31 values: 32 values per miniblock,
# a valid shape, and 2^26 bit-width bytes that the page cannot hold
_save("m_dbp_mbcount", _splice(dbp_b, dbp_pg, _uleb(128 << 24) + _uleb(1 << 26) +
                               _uleb(M) + _zzenc(0)))
# a total value count of 2^40, far past the page's 300 values
_save("m_dbp_total", _splice(dbp_b, dbp_pg, _uleb(128) + _uleb(4) + _uleb(1 << 40) + _zzenc(0)))
# a block size that is not a multiple of 128
_save("m_dbp_blocksize", _splice(dbp_b, dbp_pg, _uleb(100) + _uleb(4) + _uleb(M) + _zzenc(0)))
# a header varint that never ends
_save("m_dbp_varint", _splice(dbp_b, dbp_pg, b"\xff" * dbp_pg["csize"]))
_save("m_dbp_truncated", _halve(dbp_b, dbp_pg))
_save("m_dlba_truncated", _halve(dlba_b, dlba_pg))
_save("m_bss_truncated", _halve(bss_b, bss_pg))
# every string claims 10^6 bytes
_save("m_dlba_length", _splice(dlba_b, dlba_pg, dbp_encode([10**6] * M)))
# the second value keeps a 1000-byte prefix of a 3-byte first value
_save("m_dba_prefix", _splice(dba_b, dba_pg, dbp_encode([0, 1000] + [0] * (M - 2)) +
                              dbp_encode([3] * M) + b"abc" * M))
# a 16-byte FIXED_LEN_BYTE_ARRAY column whose values decode to 15 bytes
_save("m_dba_width", _splice(uu_b, uu_pg, dbp_encode([0] * M) + dbp_encode([15] * M) +
                             b"\x01" * 15 * M))

# the control: a valid hand-built stream, values "ab", "abc", "abcd", ... sharing prefixes
vals = []
prefixes, suffixes = [], []
prev = ""
for i in range(M):
    v = "ab" + "c" * (i % 5) + "%d" % (i // 5)
    k = 0
    while k < min(len(prev), len(v)) and prev[k] == v[k]:
        k += 1
    prefixes.append(k)
    suffixes.append(v[k:])
    vals.append(v)
    prev = v
stream = (dbp_encode(prefixes) + dbp_encode([len(s) for s in suffixes]) +
          "".join(suffixes).encode())
_save("m_dba_ok", _splice(dba_b, dba_pg, stream))
with open(f"{W}/m_dba_ok.tsv", "w") as f:
    for v in vals:
        f.write(v + "\n")

# the page declares BIT_PACKED (4), which the reader does not decode for values
bad = bytearray(dbp_b)
v, s, e = dbp_pg["f"][(5, 2)]
assert v == 5 and e - s == 1
bad[s] = 8                               # zigzag(4)
_save("m_unsupported", bad)
