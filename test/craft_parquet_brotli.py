#!/usr/bin/env python3
"""Write the parquet_brotli fixtures into DIR (argv[1]), for both twins (#2124, part 3).

  rows.parquet      20000 rows of (id int, grp int, val float8, s text), uncompressed
  brotli.parquet    the same rows, every column BROTLI, as pyarrow writes it
  allnull.parquet   3 rows of (id bigint, s text), BROTLI, with s NULL in every row:
                    pyarrow writes s's dictionary page with no values, so its declared
                    uncompressed size is 0 (as #1786 found for the other codecs)

  hb_ok.parquet     a file this script builds byte by byte: one required INT32 column
                    `a` holding 1, 2, 3 in one PLAIN data page, compressed with BROTLI.
                    Its page header states uncompressed_page_size 12, the true size.
  hb_long.parquet   the same page, with the header stating 13
  hb_short.parquet  the same page, with the header stating 11
  hb_bomb.parquet   a page whose BROTLI stream expands to 256 MiB of zeros, with the
                    header stating 12
  hb_trunc.parquet  3 incompressible ints, whose stream ends with brotli's empty last
                    meta-block byte (03), with that byte cut off. The decoder has then
                    written all 12 bytes, so only its result says the stream ended
                    early (#2383 review, N1).
  v2.parquet        5000 rows of (id int, s text), s NULL in every third row, BROTLI,
                    in data page v2, where only the values are compressed and the
                    levels are not; v2_plain.parquet is the same rows uncompressed in v1

facts.txt has one "<name> <value>" line per fact, each read with pyarrow, never with
the reader under test:
  brotli_codecs   the codec pyarrow reports for each column of brotli.parquet
  rows_codecs     the same for rows.parquet
  rows_count      the rows in rows.parquet
  allnull         s's codec in allnull.parquet, and "dict" when it has a dictionary page
  hb_ok_values    hb_ok.parquet's values, as pyarrow reads them
  bomb            "<bytes the bomb stream expands to> <size its header states>"
  trunc           "<the cut byte, hex> <what pyarrow says of the cut page>"
  v2              "<page type of id's first data page>,<of s's> <NULLs in s>", 3 being
                  DATA_PAGE_V2 in parquet.thrift's PageType

Written fresh for pgColumnar from the public Apache Parquet specification.
"""
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

W = sys.argv[1]
N = 20000
ROWS = pa.table({
    "id": pa.array(range(N), pa.int32()),
    "grp": pa.array([i % 50 for i in range(N)], pa.int32()),
    "val": pa.array([i * 1.5 for i in range(N)], pa.float64()),
    "s": pa.array([f"row-{i % 100}" for i in range(N)]),
})
pq.write_table(ROWS, f"{W}/rows.parquet", compression="none")
pq.write_table(ROWS, f"{W}/brotli.parquet", compression="brotli")
pq.write_table(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "s": pa.array([None] * 3, pa.string())}),
               f"{W}/allnull.parquet", compression="brotli")


# ---- a Thrift-compact writer, just enough for one page and its footer -------------
def varint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def zz(n):
    return varint((n << 1) ^ (n >> 63))


I32, I64, BINARY, LIST, STRUCT = 5, 6, 8, 9, 12


def struct_(*fields):
    """fields: (id, type, value) in ascending id order; value is already encoded for
    I32/I64 (ints), bytes for BINARY, an encoded struct for STRUCT, (elemtype, [items])
    for LIST."""
    out, last = bytearray(), 0
    for fid, t, v in fields:
        assert 0 < fid - last <= 15
        out.append(((fid - last) << 4) | t)
        last = fid
        if t in (I32, I64):
            out += zz(v)
        elif t == BINARY:
            out += varint(len(v)) + v
        elif t == STRUCT:
            out += v
        elif t == LIST:
            et, items = v
            assert len(items) < 15
            out.append((len(items) << 4) | et)
            for it in items:
                out += zz(it) if et in (I32, I64) else (varint(len(it)) + it if et == BINARY else it)
    out.append(0)
    return bytes(out)


BROTLI = 4


def handbuilt(name, body, usize, nvalues=3):
    """One required INT32 column `a`, one row group, one PLAIN data page of `body`
    (already compressed) whose header states `usize`."""
    hdr = struct_((1, I32, 0),                       # DATA_PAGE
                  (2, I32, usize),
                  (3, I32, len(body)),
                  (5, STRUCT, struct_((1, I32, nvalues), (2, I32, 0), (3, I32, 3), (4, I32, 3))))
    off = 4
    meta = struct_((1, I32, 1),                      # INT32
                   (2, LIST, (I32, [0, 3])),         # PLAIN, RLE
                   (3, LIST, (BINARY, [b"a"])),
                   (4, I32, BROTLI),
                   (5, I64, nvalues),
                   (6, I64, len(hdr) + usize),
                   (7, I64, len(hdr) + len(body)),
                   (9, I64, off))
    chunk = struct_((2, I64, off), (3, STRUCT, meta))
    group = struct_((1, LIST, (STRUCT, [chunk])), (2, I64, len(hdr) + usize), (3, I64, nvalues))
    schema = [struct_((4, BINARY, b"schema"), (5, I32, 1)),
              struct_((1, I32, 1), (3, I32, 0), (4, BINARY, b"a"))]
    footer = struct_((1, I32, 1), (2, LIST, (STRUCT, schema)), (3, I64, nvalues),
                     (4, LIST, (STRUCT, [group])))
    with open(f"{W}/{name}.parquet", "wb") as f:
        f.write(b"PAR1" + hdr + body + footer + struct.pack("<I", len(footer)) + b"PAR1")


def brotli(raw):
    return pa.compress(raw, codec="brotli", asbytes=True)


plain = struct.pack("<3i", 1, 2, 3)
handbuilt("hb_ok", brotli(plain), 12)
handbuilt("hb_long", brotli(plain), 13)
handbuilt("hb_short", brotli(plain), 11)
BOMB = 256 << 20
bomb = pa.compress(b"\0" * BOMB, codec="brotli", asbytes=True)
handbuilt("hb_bomb", bomb, 12)
whole = brotli(struct.pack("<3i", 0x5bd1e995, -0x2f3c4b5a, 0x1b873593))
handbuilt("hb_trunc", whole[:-1], 12)

V2 = pa.table({"id": pa.array(range(5000), pa.int32()),
               "s": pa.array([None if i % 3 == 0 else f"v{i % 37}" for i in range(5000)])})
pq.write_table(V2, f"{W}/v2.parquet", compression="brotli", data_page_version="2.0")
pq.write_table(V2, f"{W}/v2_plain.parquet", compression="none")


def first_data_page_type(path, col):
    """The PageHeader.type (field 1, the first field) of `col`'s first data page."""
    m = pq.ParquetFile(path).metadata.row_group(0).column(col)
    raw = open(path, "rb").read()
    pos = m.data_page_offset
    assert raw[pos] == 0x15, raw[pos]                 # field 1, i32
    return raw[pos + 1] >> 1                          # one zigzag byte

with open(f"{W}/facts.txt", "w") as out:
    def codecs(name):
        m = pq.ParquetFile(f"{W}/{name}.parquet").metadata
        return ",".join(m.row_group(r).column(c).compression
                        for r in range(m.num_row_groups) for c in range(m.num_columns))
    out.write(f"brotli_codecs {codecs('brotli')}\n")
    out.write(f"rows_codecs {codecs('rows')}\n")
    out.write(f"rows_count {pq.ParquetFile(f'{W}/rows.parquet').metadata.num_rows}\n")
    m = pq.ParquetFile(f"{W}/allnull.parquet").metadata.row_group(0).column(1)
    out.write(f"allnull {m.compression}{' dict' if m.has_dictionary_page else ''}\n")
    try:
        vals = pq.read_table(f"{W}/hb_ok.parquet").column("a").to_pylist()
        out.write(f"hb_ok_values {','.join(map(str, vals))}\n")
    except Exception as exc:                          # the fact is then visibly wrong
        out.write(f"hb_ok_values unread: {type(exc).__name__}\n")
    out.write(f"bomb {len(pa.decompress(bomb, BOMB, codec='brotli', asbytes=True))} 12\n")
    try:
        pq.read_table(f"{W}/hb_trunc.parquet")
        verdict = "reads"
    except Exception:                                 # what pyarrow says: it refuses
        verdict = "refused"
    out.write(f"trunc {whole[-1]:02x} {verdict}\n")
    nulls = pq.read_table(f"{W}/v2.parquet").column("s").null_count
    out.write(f"v2 {first_data_page_type(f'{W}/v2.parquet', 0)},"
              f"{first_data_page_type(f'{W}/v2.parquet', 1)} {nulls}\n")
