#!/usr/bin/env python3
#
# Raw snappy streams built element by element, for test/snappy_copies.sh and its
# twin test/pytest/test_snappy_copies.py (#2386). Both harnesses call this script
# the same way, so each fixture is byte for byte the same in both.
#
#   gen_snappy_copies.py DIR
#
# Each stream is written twice: as the one SNAPPY data page of a Parquet file
# (DIR/NAME.parquet: one required BYTE_ARRAY column `v`, one row, PLAIN), and as
# the one snappy block of an Avro container (DIR/NAME.avro: an empty record
# schema, a block holding no object, followed by the big-endian CRC32 of the
# decoded bytes). The Parquet page decodes to a 4-byte length and the value, so
# read_parquet hands every decoded byte back as `v`; the Avro reader checks every
# decoded byte against the CRC.
#
# The streams follow google/snappy's format_description.txt: a varint length,
# then literal and copy elements. A copy repeats `length` bytes from `offset`
# bytes back in the output, and when offset < length it overlaps its own output,
# so the bytes it writes are periodic in offset. Each stream's output is built
# here by applying the elements one byte at a time, and then checked against
# pyarrow's snappy decoder, an independent implementation. A stream whose two
# decodes differ stops the script.
#
# The streams:
#   run1       copies from offset 1: runs of one byte, in every copy encoding
#   lenm1      copies whose offset is length - 1, every length 2..64
#   mixed      offsets below, at and just past the length, a copy ending the output
#   span       12 MiB + 7, a copy straddling every MiB boundary, half of them
#              overlapping, and a 3 MiB literal straddling three
#   exact      exactly 8 MiB, ending with a copy at the last byte
#   far        4-byte-offset copies, from 64 KiB to 3 MiB back, and one from offset 3
#   random     4 MiB of seeded random elements: every type, offsets 1 to 70000
#   fastcopy   256 MiB: a 4 KiB literal, then copies of 64 bytes from 4 KiB back,
#              none overlapping
#   fastlit    the same 256 MiB as one literal
#   slowrun    256 MiB of copies of 64 bytes from offset 1, every one overlapping
#
# DIR/facts.txt has one line per stream, from this script alone:
#   NAME bytes=OUTPUT md5=MD5_OF_V crc=CRC copies=C overlapping=O literals=L
# where MD5_OF_V is the md5 of the Parquet value (the output after its 4-byte
# length) and CRC the Avro block's CRC.
#
# Prints "wrote N streams, each decoded the same by pyarrow" last.
#
# Written fresh for pgColumnar from the public Snappy format description, the
# Apache Parquet specification and the Avro specification.
import hashlib
import random
import struct
import sys
import zlib

import pyarrow as pa

MIB = 1 << 20
W = sys.argv[1]


# ---- snappy elements ---------------------------------------------------------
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


def lit_el(data):
    n = len(data) - 1
    if n < 60:
        return bytes([n << 2]) + data
    for nb in (1, 2, 3, 4):
        if n < 1 << (8 * nb):
            return bytes([(59 + nb) << 2]) + n.to_bytes(nb, "little") + data
    raise ValueError("literal too long")


def copy_el(offset, length, kind=None):
    """One copy element. kind 1: 1-byte offset (length 4..11, offset < 2048);
    2: 2-byte offset (length 1..64); 4: 4-byte offset (length 1..64)."""
    if kind is None:
        kind = 1 if 4 <= length <= 11 and offset < 2048 else 2 if offset < 65536 else 4
    if kind == 1:
        assert 4 <= length <= 11 and offset < 2048
        return bytes([((offset >> 8) << 5) | ((length - 4) << 2) | 1, offset & 0xFF])
    assert 1 <= length <= 64
    if kind == 2:
        assert offset < 65536
        return bytes([((length - 1) << 2) | 2]) + struct.pack("<H", offset)
    return bytes([((length - 1) << 2) | 3]) + struct.pack("<I", offset)


class Stream:
    """Elements and the output they decode to, applied one byte at a time."""

    def __init__(self):
        self.els = []
        self.out = bytearray()
        self.copies = self.overlapping = self.literals = 0

    def lit(self, data):
        self.els.append(lit_el(data))
        self.out += data
        self.literals += 1

    def copy(self, offset, length, kind=None):
        assert 1 <= offset <= len(self.out)
        self.els.append(copy_el(offset, length, kind))
        src = len(self.out) - offset
        for i in range(length):
            self.out.append(self.out[src + i])
        self.copies += 1
        self.overlapping += offset < length

    def fill_copies(self, upto, offset, length=64):
        """Copies of `length` from `offset` until the output is `upto` bytes."""
        while len(self.out) < upto:
            self.copy(offset, min(length, upto - len(self.out)))


def finish(name, s, out=None, copies=None, overlapping=None, literals=None):
    """Write the stream's Parquet and Avro files and its facts line. `out` and the
    counts are given for the 256 MiB streams, whose elements are built in bulk."""
    els = b"".join(s.els) if isinstance(s, Stream) else s
    if out is None:
        out, copies, overlapping, literals = bytes(s.out), s.copies, s.overlapping, s.literals
    stream = varint(len(out)) + els
    ref = pa.decompress(stream, len(out), codec="snappy", asbytes=True)
    if ref != out:
        i = next(i for i in range(len(out)) if ref[i] != out[i])
        raise SystemExit(f"{name}: pyarrow differs first at byte {i} of {len(out)}")
    assert struct.unpack("<I", out[:4])[0] == len(out) - 4, name
    parquet(name, stream, len(out))
    crc = zlib.crc32(out) & 0xFFFFFFFF
    avro(name, stream + struct.pack(">I", crc))
    FACTS.append(f"{name} bytes={len(out)} md5={hashlib.md5(out[4:]).hexdigest()} crc={crc:08x} "
                 f"copies={copies} overlapping={overlapping} literals={literals}")


def start(total):
    """A stream whose output starts with the 4-byte length of the value after it."""
    s = Stream()
    s.lit(struct.pack("<I", total - 4))
    return s


# ---- Parquet: a Thrift-compact writer, one page and its footer ---------------
def zz(n):
    return varint((n << 1) ^ (n >> 63))


I32, I64, BINARY, LIST, STRUCT = 5, 6, 8, 9, 12
SNAPPY, BYTE_ARRAY = 1, 6


def struct_(*fields):
    out, last = bytearray(), 0
    for fid, t, v in fields:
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
            out.append((len(items) << 4) | et)
            for it in items:
                out += zz(it) if et in (I32, I64) else (varint(len(it)) + it if et == BINARY else it)
    out.append(0)
    return bytes(out)


def parquet(name, body, usize):
    hdr = struct_((1, I32, 0),                       # DATA_PAGE
                  (2, I32, usize),
                  (3, I32, len(body)),
                  (5, STRUCT, struct_((1, I32, 1), (2, I32, 0), (3, I32, 3), (4, I32, 3))))
    meta = struct_((1, I32, BYTE_ARRAY),
                   (2, LIST, (I32, [0, 3])),         # PLAIN, RLE
                   (3, LIST, (BINARY, [b"v"])),
                   (4, I32, SNAPPY),
                   (5, I64, 1),
                   (6, I64, len(hdr) + usize),
                   (7, I64, len(hdr) + len(body)),
                   (9, I64, 4))
    chunk = struct_((2, I64, 4), (3, STRUCT, meta))
    group = struct_((1, LIST, (STRUCT, [chunk])), (2, I64, len(hdr) + usize), (3, I64, 1))
    schema = [struct_((4, BINARY, b"schema"), (5, I32, 1)),
              struct_((1, I32, BYTE_ARRAY), (3, I32, 0), (4, BINARY, b"v"))]
    footer = struct_((1, I32, 1), (2, LIST, (STRUCT, schema)), (3, I64, 1),
                     (4, LIST, (STRUCT, [group])))
    with open(f"{W}/{name}.parquet", "wb") as f:
        f.write(b"PAR1" + hdr + body + footer + struct.pack("<I", len(footer)) + b"PAR1")


# ---- Avro: an object container with one block --------------------------------
def avro(name, block, codec=b"snappy"):
    meta = [(b"avro.schema", b'{"type":"record","name":"x","fields":[]}'), (b"avro.codec", codec)]
    sync = b"\x5a" * 16
    out = bytearray(b"Obj\x01") + zz(len(meta))
    for k, v in meta:
        out += zz(len(k)) + k + zz(len(v)) + v
    out += zz(0) + sync + zz(0) + zz(len(block)) + block + sync
    with open(f"{W}/{name}.avro", "wb") as f:
        f.write(out)


FACTS = []
rnd = random.Random(2386)

def restated(build):
    """A stream built by `build`, whose first literal states the real length. Built
    twice from the same random state: once to learn the length, once with it, since
    a copy may reach back into the length's own bytes."""
    state = rnd.getstate()
    s = start(4)
    build(s)
    rnd.setstate(state)
    s2 = start(len(s.out))
    build(s2)
    assert len(s2.out) == len(s.out)
    return s2


def run1(s):
    """one byte repeated, in each copy encoding, and runs of every length"""
    s.lit(b"\x7e")
    for kind in (1, 2, 4):
        for n in range(4, 12) if kind == 1 else range(1, 65):
            s.lit(bytes([rnd.randrange(256)]))
            s.copy(1, n, kind)
    s.fill_copies(MIB + 3, 1)


finish("run1", restated(run1))


def lenm1(s):
    """each copy repeats fresh random bytes, so its last byte is one it wrote itself"""
    for kind, lengths in ((2, range(2, 65)), (1, range(5, 12)), (4, range(2, 65))):
        for n in lengths:
            s.lit(bytes(rnd.randrange(256) for _ in range(n - 1)))
            s.copy(n - 1, n, kind)
    s.lit(bytes(rnd.randrange(256) for _ in range(63)))
    s.copy(63, 64)                                   # and the output ends on one


finish("lenm1", restated(lenm1))


def mixed(s):
    s.lit(bytes(rnd.randrange(256) for _ in range(300)))
    for n in (4, 5, 11, 12, 33, 63, 64):
        for off in (2, 3, n // 2 or 1, n - 2, n - 1, n, n + 1, n + 7, 257):
            if 1 <= off <= len(s.out):
                s.copy(off, n)
        s.lit(bytes(rnd.randrange(256) for _ in range(n)))
    for _ in range(2000):
        n = rnd.randint(1, 64)
        s.copy(rnd.randint(1, min(len(s.out), 200)), n)
    s.copy(64, 64)                                   # ends on a non-overlapping copy


finish("mixed", restated(mixed))


def span(s):
    s.lit(bytes(rnd.randrange(256) for _ in range(4096)))
    for b in range(1, 13):
        boundary = b * MIB
        if b in (5, 6, 7):
            continue                                 # the literal below straddles these
        s.fill_copies(boundary - 17, 4096 if b % 2 else 1000)
        s.copy(23 if b % 2 else 4096, 40)            # overlapping on odd MiB, not on even
        if b == 4:
            s.fill_copies(boundary + 100, 777)
            s.lit(bytes(rnd.randrange(256) for _ in range(3 * MIB)))
    s.fill_copies(12 * MIB + 7, 5, 64)


finish("span", restated(span))


def exact(s):
    s.lit(bytes(rnd.randrange(256) for _ in range(2048)))
    s.fill_copies(4 * MIB, 2048)
    s.fill_copies(8 * MIB - 64, 7)
    s.copy(2048, 64)                                 # its last byte is the output's last


finish("exact", restated(exact))


def far(s):
    s.lit(bytes(rnd.randrange(256) for _ in range(70000)))
    s.fill_copies(3 * MIB + 1, 65536 + 999)
    for off in (65536, 70000, 1 << 20, 3 * MIB):
        for n in (1, 17, 64):
            s.copy(off, n, 4)
    s.copy(3, 64, 4)


finish("far", restated(far))


def randomized(s):
    s.lit(bytes(rnd.randrange(256) for _ in range(16)))
    while len(s.out) < 4 * MIB:
        r = rnd.random()
        if r < 0.05:
            s.lit(bytes(rnd.randrange(256) for _ in range(rnd.choice((1, 7, 60, 61, 300, 70000)))))
            continue
        n = rnd.randint(1, 64)
        off = rnd.choice((rnd.randint(1, 8), rnd.randint(1, 80), rnd.randint(1, min(len(s.out), 70000))))
        off = min(off, len(s.out))
        kind = 4 if rnd.random() < 0.1 else None
        if kind is None and off >= 65536:
            kind = 4
        s.copy(off, n, kind)


finish("random", restated(randomized))

# ---- 256 MiB, built in bulk ---------------------------------------------------
BIG = 256 * MIB
head = struct.pack("<I", BIG - 4) + bytes(rnd.randrange(256) for _ in range(4092))
assert len(head) == 4096
body = head * (BIG // 4096)
n = (BIG - 4096) // 64
finish("fastcopy", lit_el(head) + copy_el(4096, 64) * n, body, n, 0, 1)
finish("fastlit", lit_el(body), body, 0, 0, 1)
# and as one Avro deflate block (raw deflate, as the Avro spec says): a 256 MiB
# literal is past the reader's 256 MiB file limit, so the Avro comparison is this
z = zlib.compressobj(6, zlib.DEFLATED, -15)
deflated = z.compress(body) + z.flush()
assert zlib.decompress(deflated, -15) == body
avro("fastdeflate", deflated, b"deflate")
# offset 1 from one byte: the 4-byte length, then one byte repeated
one = b"\x5c"
runs = struct.pack("<I", BIG - 4) + one * (BIG - 4)
n = (BIG - 5) // 64
assert 5 + 64 * n == BIG - 59
finish("slowrun", lit_el(runs[:5]) + copy_el(1, 64) * n + copy_el(1, 59), runs, n + 1, n + 1, 1)


# ---- streams the decoder must refuse ----------------------------------------------
def refused(name, claim, els):
    """A stream claiming `claim` bytes that a decoder must refuse; pyarrow is asked
    too, and the facts line says what it did."""
    stream = varint(claim) + els
    try:
        pa.decompress(stream, claim, codec="snappy", asbytes=True)
        verdict = "decodes"
    except Exception:                                # pyarrow refuses it: the oracle
        verdict = "refuses"
    parquet(name, stream, claim)
    avro(name, stream + b"\x00" * 4)
    FACTS.append(f"{name} pyarrow={verdict}")


# 64 bytes, then one copy of 64 that would complete the claimed 128: so only the
# offset check refuses each, not the final length comparison
pre = struct.pack("<I", 128 - 4) + bytes(range(60))
refused("offset0", 128, lit_el(pre) + copy_el(0, 64, 2))
refused("before1", 128, lit_el(pre) + copy_el(65, 64, 2))
refused("beforefar", 128, lit_el(pre) + copy_el(0x7FFFFFFF, 64, 4))
pre = struct.pack("<I", 4096 - 4) + bytes(range(60))
# 64 + 62 * 64 + 63 = 4095 of the 4096 claimed; the last copy writes 2, one past
refused("pastclaim", 4096, lit_el(pre) + copy_el(64, 64) * 62 + copy_el(64, 63) + copy_el(64, 2))
refused("pastclaimov", 4096, lit_el(pre) + copy_el(64, 64) * 62 + copy_el(64, 63) + copy_el(1, 2))
# claiming 1 MiB, then fastcopy's 256 MiB of copies: the decoder must stop at the claim
refused("pastclaimbig", MIB, lit_el(head) + copy_el(4096, 64) * ((BIG - 4096) // 64))

with open(f"{W}/facts.txt", "w") as f:
    f.write("\n".join(FACTS) + "\n")
print(f"wrote {len(FACTS) - 6} streams, each decoded the same by pyarrow, and 6 to refuse")
