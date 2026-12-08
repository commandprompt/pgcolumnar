#!/usr/bin/env python3
#
# Parquet pages and Avro containers whose sizes come from the file and lie, for
# test/codec_untrusted_sizes.sh and its twin test/pytest/test_codec_untrusted_sizes.py
# (#2433). Both harnesses call this script the same way, so each fixture is byte
# for byte the same in both.
#
#   gen_codec_untrusted_sizes.py DIR
#
# PARQUET. Every file is built by hand, so no library decides its shape: one
# REQUIRED INT32 column "c", one row group, one v1 data page of four PLAIN
# values 0, 7, 14, 21 (16 bytes), compressed with the codec in the file's name.
# The page header's uncompressed_size (usize) is the field under test.
#   ok_CODEC           the honest page, CODEC one of none snappy gzip zstd
#                      lz4_raw brotli; pyarrow reads each one back
#   snappy_claim_HEX   a SNAPPY page of usize 16 whose stream's length varint
#                      claims 0xHEX bytes ahead of its honest 16-byte literal;
#                      HEX is 3ffffff0, 7fffffff or ffffffff
#   snappy_bound       usize and the varint both claim 0x3FFFFFF0, ahead of the
#                      same 16-byte literal: they agree, and 17 bytes of stream
#                      decode to at most 363 by the format's 64/3 bound
#   snappy_mismatch    usize 16; the varint claims 128 MiB, ahead of the literal
#                      and 6 MiB of copies with offset 0, which no decoder takes:
#                      inside the 64/3 bound, so only a varint that must equal
#                      usize refuses it before the 128 MiB buffer
#   max_CODEC          the honest page with usize 0x3FFFFFFF, PostgreSQL's
#                      MaxAllocSize, for gzip zstd lz4_raw brotli
#   maxm1_CODEC        the same with usize 0x3FFFFFFE
#   bomb_CODEC         usize 0x3FFFFFFE: the four values, then zeros to usize,
#                      for gzip zstd brotli, by Python's zlib and pyarrow's
#                      streaming compressors
#   zstd_size          a ZSTD page of usize 16 whose frame, written here, states
#                      its content size and holds the 16 bytes in one raw block
#   zstd_win10         the same frame stating no content size and a window of
#                      2^10 bytes
#   zstd_win27         the same stating no content size and a window of 2^27:
#                      a streaming decoder that keeps its own window allocates
#                      the 128 MiB the frame names (#2433's review, B1); pyarrow
#                      reads all three
# AVRO. Each is an object container, codec null, sync 0x5a * 16.
#   avro_empty_6m      empty record schema; one block claiming 6,000,000 entries
#                      in 0 bytes
#   avro_int_6m        schema {status: int}; one block claiming 6,000,000 entries
#                      in 1 byte (the issue's 144-byte manifest)
#   avro_int_6m5       the same claiming 6,500,000 entries
#   avro_int_6m5_full  6,500,000 entries in 6,500,000 bytes: each entry a real
#                      int, more than fit in a 1 GiB array of 168-byte entries
#   avro_int_6m_bad    6,000,000 entries in 6,000,000 bytes, where the first
#                      entry is the int 1 and the rest is one varint that never
#                      ends, so the second entry is corrupt
#   avro_blocks_4096   4096 blocks of one entry each (the int 1)
#
# DIR/facts.txt has one line per file, from this script alone:
#   NAME bytes=FILE_BYTES [usize=N] [claim=N] [pyarrow=...] [zlib=...]
#
# Prints "wrote N files" last.
#
# Written fresh for pgColumnar from the public Apache Parquet, Snappy and
# Apache Avro specifications.
import os
import struct
import sys
import zlib

W = sys.argv[1]
MAXA = 0x3FFFFFFF                           # PostgreSQL's MaxAllocSize
PLAIN = b"".join(struct.pack("<i", i * 7) for i in range(4))
CODEC = {"none": 0, "snappy": 1, "gzip": 2, "brotli": 4, "zstd": 6, "lz4_raw": 7}
FACTS = []
CHUNK = 64 << 20


# ---- Thrift compact protocol ------------------------------------------------
def uvarint(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | 0x80 if n else b)
        if not n:
            return bytes(out)


def zz32(n):
    return (n << 1) ^ (n >> 31)


def zz64(n):
    return (n << 1) ^ (n >> 63)


class S:
    """a Thrift compact struct"""

    def __init__(self):
        self.b = bytearray()
        self.last = 0

    def _hdr(self, fid, t):
        self.b.append(((fid - self.last) << 4) | t)
        self.last = fid

    def i32(self, fid, v):
        self._hdr(fid, 5)
        self.b += uvarint(zz32(v) & 0xFFFFFFFF)
        return self

    def i64(self, fid, v):
        self._hdr(fid, 6)
        self.b += uvarint(zz64(v) & 0xFFFFFFFFFFFFFFFF)
        return self

    def bin(self, fid, v):
        self._hdr(fid, 8)
        self.b += uvarint(len(v)) + v
        return self

    def st(self, fid, sub):
        self._hdr(fid, 12)
        self.b += sub.end()
        return self

    def lst(self, fid, et, items):
        self._hdr(fid, 9)
        self.b.append((len(items) << 4) | et)
        for it in items:
            if et == 5:
                self.b += uvarint(zz32(it) & 0xFFFFFFFF)
            elif et == 8:
                self.b += uvarint(len(it)) + it
            else:
                self.b += it.end()
        return self

    def end(self):
        return bytes(self.b) + b"\x00"


def parquet(name, codec, usize, body, **facts):
    """one REQUIRED INT32 column of 4 values in one v1 PLAIN page"""
    n = 4
    page = (S().i32(1, 0).i32(2, usize).i32(3, len(body))
            .st(5, S().i32(1, n).i32(2, 0).i32(3, 3).i32(4, 3))).end() + body
    cmd = (S().i32(1, 1).lst(2, 5, [0]).lst(3, 8, [b"c"]).i32(4, CODEC[codec])
           .i64(5, n).i64(6, len(page)).i64(7, len(page)).i64(9, 4))
    group = S().lst(1, 12, [S().i64(2, 4).st(3, cmd)]).i64(2, len(page)).i64(3, n)
    schema = [S().bin(4, b"schema").i32(5, 1), S().i32(1, 1).i32(3, 0).bin(4, b"c")]
    foot = S().i32(1, 1).lst(2, 12, schema).i64(3, n).lst(4, 12, [group]).end()
    path = f"{W}/{name}.parquet"
    with open(path, "wb") as f:
        f.write(b"PAR1" + page + foot + struct.pack("<I", len(foot)) + b"PAR1")
    FACTS.append((name, dict(bytes=os.path.getsize(path), usize=usize, **facts)))


def pa():
    import pyarrow
    return pyarrow


def compress(codec, data):
    if codec == "none":
        return data
    if codec == "snappy":
        return uvarint(len(data)) + bytes([(len(data) - 1) << 2]) + data
    if codec == "gzip":
        co = zlib.compressobj(9, zlib.DEFLATED, 31)
        return co.compress(data) + co.flush()
    return pa().compress(data, codec, asbytes=True)


def gzip_bomb(usize):
    """a gzip member of PLAIN then zeros to usize. Each 64 MiB of zeros after a
    full flush compresses to the same bytes, so they are compressed once and
    repeated; the trailer's CRC and size are computed here, and Python's zlib
    inflates the whole member back below."""
    co = zlib.compressobj(9, zlib.DEFLATED, -15)
    zero = bytes(CHUNK)
    head = co.compress(PLAIN + zero[:CHUNK - len(PLAIN)]) + co.flush(zlib.Z_FULL_FLUSH)
    mid = co.compress(zero) + co.flush(zlib.Z_FULL_FLUSH)
    again = co.compress(zero) + co.flush(zlib.Z_FULL_FLUSH)
    assert mid == again, "a full flush does not repeat"
    full, rest = divmod(usize - CHUNK * 2, CHUNK)
    tail = co.compress(zero[:rest]) + co.flush()
    crc = zlib.crc32(PLAIN + zero[:CHUNK - len(PLAIN)])
    for _ in range(full + 1):
        crc = zlib.crc32(zero, crc)
    crc = zlib.crc32(zero[:rest], crc)
    return (b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\xff" + head + mid * (full + 1) + tail
            + struct.pack("<II", crc & 0xFFFFFFFF, usize & 0xFFFFFFFF))


def stream_bomb(codec, usize):
    buf = pa().BufferOutputStream()
    zero = bytes(CHUNK)
    with pa().CompressedOutputStream(buf, codec) as s:
        s.write(PLAIN)
        left = usize - len(PLAIN)
        while left > 0:
            s.write(zero if left >= CHUNK else zero[:left])
            left -= CHUNK
    return buf.getvalue().to_pybytes()


def inflated(body, wbits=31):
    """what Python's zlib makes of a gzip body, in steps: "ok:N" or the error"""
    d = zlib.decompressobj(wbits)
    n = 0
    try:
        data = body
        while data:
            n += len(d.decompress(data, CHUNK))
            data = d.unconsumed_tail
        n += len(d.flush())
        return f"ok:{n}" if d.eof else f"truncated:{n}"
    except zlib.error as e:
        return "error:" + str(e).replace(" ", "_")


# ---- Parquet ---------------------------------------------------------------
for codec in ("none", "snappy", "gzip", "zstd", "lz4_raw", "brotli"):
    parquet(f"ok_{codec}", codec, len(PLAIN), compress(codec, PLAIN))
lit = bytes([(len(PLAIN) - 1) << 2]) + PLAIN
for claim in (0x3FFFFFF0, 0x7FFFFFFF, 0xFFFFFFFF):
    parquet(f"snappy_claim_{claim:x}", "snappy", len(PLAIN), uvarint(claim) + lit, claim=claim)
# 17 bytes after the varint: at most ceil(17 * 64 / 3) = 363 decoded
parquet("snappy_bound", "snappy", 0x3FFFFFF0, uvarint(0x3FFFFFF0) + lit, claim=0x3FFFFFF0)
# 6 MiB of one-byte-offset copies whose offset is 0: tag 0x01, offset byte 0x00
mid_claim = 128 << 20
filler = b"\x01\x00" * (3 << 20)
assert mid_claim <= ((len(lit) + len(filler)) * 64 + 2) // 3
parquet("snappy_mismatch", "snappy", len(PLAIN), uvarint(mid_claim) + lit + filler, claim=mid_claim)
for codec in ("gzip", "zstd", "lz4_raw", "brotli"):
    parquet(f"max_{codec}", codec, MAXA, compress(codec, PLAIN))
    parquet(f"maxm1_{codec}", codec, MAXA - 1, compress(codec, PLAIN))
g = gzip_bomb(MAXA - 1)
parquet("bomb_gzip", "gzip", MAXA - 1, g, zlib=inflated(g))
for codec in ("zstd", "brotli"):
    parquet(f"bomb_{codec}", codec, MAXA - 1, stream_bomb(codec, MAXA - 1))



def zstd_frame(window_log=None):
    """one ZSTD frame of PLAIN in one raw block, no checksum: with window_log
    None it is a single segment stating its 1-byte content size; otherwise it
    states no content size and a window of 2^window_log"""
    if window_log is None:
        head = bytes([0x20, len(PLAIN)])
    else:
        head = bytes([0x00, (window_log - 10) << 3])
    block = (len(PLAIN) << 3 | 1).to_bytes(3, "little")
    return struct.pack("<I", 0xFD2FB528) + head + block + PLAIN


parquet("zstd_size", "zstd", len(PLAIN), zstd_frame())
parquet("zstd_win10", "zstd", len(PLAIN), zstd_frame(10))
parquet("zstd_win27", "zstd", len(PLAIN), zstd_frame(27))

for name in ["ok_" + c for c in ("snappy", "gzip", "zstd", "lz4_raw", "brotli", "none")] + \
        ["zstd_size", "zstd_win10", "zstd_win27"]:
    try:
        import pyarrow.parquet as pq
        got = ",".join(str(v) for v in pq.read_table(f"{W}/{name}.parquet").column(0).to_pylist())
    except Exception as e:  # noqa: BLE001 - the fact records any refusal
        got = "error:" + type(e).__name__
    dict(FACTS)[name]["pyarrow"] = got


# ---- Avro ------------------------------------------------------------------
def zz(n):
    return uvarint(zz64(n) & 0xFFFFFFFFFFFFFFFF)


def avro(name, fields, blocks):
    sync = b"\x5a" * 16
    meta = [(b"avro.schema", b'{"type":"record","name":"x","fields":[' + fields + b"]}"),
            (b"avro.codec", b"null")]
    out = bytearray(b"Obj\x01") + zz(len(meta))
    for k, v in meta:
        out += zz(len(k)) + k + zz(len(v)) + v
    out += zz(0) + sync
    for count, data in blocks:
        out += zz(count) + zz(len(data)) + data + sync
    path = f"{W}/{name}.avro"
    with open(path, "wb") as f:
        f.write(out)
    FACTS.append((name, dict(bytes=len(out), blocks=len(blocks),
                             claim=sum(c for c, _ in blocks))))


INT = b'{"name":"status","type":"int"}'
avro("avro_empty_6m", b"", [(6_000_000, b"")])
avro("avro_int_6m", INT, [(6_000_000, b"\x02")])
avro("avro_int_6m5", INT, [(6_500_000, b"\x02")])
avro("avro_int_6m5_full", INT, [(6_500_000, b"\x02" * 6_500_000)])
avro("avro_int_6m_bad", INT, [(6_000_000, b"\x02" + b"\x80" * (6_000_000 - 1))])
avro("avro_blocks_4096", INT, [(1, b"\x02")] * 4096)

for f in os.listdir(W):
    if f.endswith((".parquet", ".avro")):
        os.chmod(f"{W}/{f}", 0o644)
with open(f"{W}/facts.txt", "w") as f:
    for name, kv in FACTS:
        f.write(name + "".join(f" {k}={v}" for k, v in kv.items()) + "\n")
print(f"wrote {len(FACTS)} files")
