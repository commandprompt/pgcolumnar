#!/usr/bin/env python3
"""Write the parquet_codec_refusal fixtures into DIR (argv[1]), for both twins (#2124).

Every file holds the same 3 rows of (id int, s text): (1, 'a'), (2, 'b'), (3, 'c').

  col_lzo.parquet     written uncompressed, then only s's codec set to 3 (LZO)
  snappy.parquet      every column SNAPPY: a codec every build decodes, the control
  lzo.parquet         written uncompressed, then every column chunk's codec in the
  lz4h.parquet        footer rewritten to 3 (LZO), 5 (Hadoop-framed LZ4) or 8 (a
  codec8.parquet      value parquet.thrift does not define). pyarrow cannot write
                      the first two and nothing writes the third, so the footer is
                      edited: each value is one zigzag byte, as 0 (UNCOMPRESSED) is,
                      so the footer keeps its length and every offset stays valid.
  codecneg.parquet    the same with codec -1, a value only a corrupt footer holds.
  rg2.parquet         written uncompressed in two row groups (rows 1-2, then 3),
                      then only row group 1's `s` chunk set to 3 (LZO). The
                      codec is per column chunk, so the check must be too.

LZO stands for a codec no build decodes, so the suite holds whichever optional
libraries the build links. (#2124 part 3 makes BROTLI decodable.)

codecs.txt has one line per file, "<file> <codec>,<codec>...", one codec per column
chunk in footer order (row group 0's id and s, then row group 1's), each codec the
NUMBER this script reads back out of the file's own footer with the walker below. It
does not ask pyarrow or the reader under test, so a premise built on it is a fact
about the bytes.

Written fresh for pgColumnar.
"""
import sys

import pyarrow as pa
import pyarrow.parquet as pq

W = sys.argv[1]
ROWS = pa.table({"id": pa.array([1, 2, 3], pa.int32()),
                 "s": pa.array(["a", "b", "c"], pa.string())})


class R:
    """A cursor over `raw` with Thrift-compact primitives."""

    def __init__(self, raw, pos):
        self.raw, self.pos = raw, pos

    def u8(self):
        b = self.raw[self.pos]
        self.pos += 1
        return b

    def varint(self):
        sh = out = 0
        while True:
            b = self.u8()
            out |= (b & 0x7F) << sh
            if not b & 0x80:
                return out
            sh += 7

    def zigzag(self):
        u = self.varint()
        return (u >> 1) ^ -(u & 1)

    def list_hdr(self):
        b = self.u8()
        sz, et = (b >> 4) & 0x0F, b & 0x0F
        if sz == 0x0F:
            sz = self.varint()
        return sz, et

    def field(self, last):
        b = self.u8()
        if b == 0:
            return 0, 0, last
        t, d = b & 0x0F, b >> 4
        fid = last + d if d else self.zigzag()
        return t, fid, fid

    def skip(self, t):
        if t in (1, 2):
            return
        if t == 3:
            self.pos += 1
        elif t in (4, 5, 6):
            self.zigzag()
        elif t == 7:
            self.pos += 8
        elif t == 8:
            n = self.varint()
            self.pos += n
        elif t in (9, 10):
            n, et = self.list_hdr()
            for _ in range(n):
                self.skip(et)
        elif t == 12:
            last = 0
            while True:
                ft, _fid, last = self.field(last)
                if ft == 0:
                    return
                self.skip(ft)
        else:
            raise SystemExit(f"unexpected thrift type {t} at {self.pos}")


def codec_slots(raw):
    """-> [(byte offset, codec)] of every ColumnMetaData.codec, in chunk order.

    FileMetaData 4 row_groups -> RowGroup 1 columns -> ColumnChunk 3 meta_data ->
    ColumnMetaData 4 codec (i32)."""
    r = R(raw, len(raw) - 8 - int.from_bytes(raw[-8:-4], "little"))
    out = []

    def walk(fields):
        """Walk one struct; `fields` maps a field id to what to do with it."""
        last = 0
        while True:
            t, fid, last = r.field(last)
            if t == 0:
                return
            what = fields.get(fid)
            if what is None:
                r.skip(t)
            elif what == "codec":
                assert t == 5, f"codec field has thrift type {t}"
                start = r.pos
                out.append((start, r.zigzag()))
                assert r.pos == start + 1, "codec is not one byte"
            elif isinstance(what, tuple):        # a list<struct>
                n, et = r.list_hdr()
                assert et == 12, f"expected list<struct>, got {et}"
                for _ in range(n):
                    walk(what[0])
            else:                                # a struct
                walk(what)

    meta = {4: "codec"}
    chunk = {3: meta}
    group = {1: (chunk,)}
    walk({4: (group,)})
    return out


def write(name, **kw):
    pq.write_table(ROWS, f"{W}/{name}.parquet", **kw)


def patch(name, codec, only=None, **kw):
    """Write NAME uncompressed, then set the codec of every column chunk, or only of
    the chunk at index `only` in footer order, to CODEC."""
    write(name, compression="none", **kw)
    path = f"{W}/{name}.parquet"
    raw = bytearray(open(path, "rb").read())
    slots = codec_slots(raw)
    assert slots and all(c == 0 for _, c in slots), slots
    zz = (codec << 1) ^ (codec >> 31)             # zigzag; one byte for -64..63
    assert 0 <= zz < 0x80, codec
    for k, (off, _) in enumerate(slots):
        if only is None or k == only:
            raw[off] = zz
    open(path, "wb").write(bytes(raw))


write("snappy", compression="snappy")
patch("col_lzo", 3, only=1)
patch("lzo", 3)
patch("lz4h", 5)
patch("codec8", 8)
patch("codecneg", -1)
patch("rg2", 3, only=3, row_group_size=2)

with open(f"{W}/codecs.txt", "w") as out:
    for name in ("col_lzo", "snappy", "lzo", "lz4h", "codec8", "codecneg", "rg2"):
        raw = open(f"{W}/{name}.parquet", "rb").read()
        out.write(f"{name} {','.join(str(c) for _, c in codec_slots(raw))}\n")
