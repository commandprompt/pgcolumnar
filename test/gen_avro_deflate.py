#!/usr/bin/env python3
#
# Avro "deflate" containers for test/avro_deflate.sh and its twin
# test/pytest/test_avro_deflate.py (#2400). Both harnesses call this script the
# same way, so each fixture is byte for byte the same in both.
#
#   gen_avro_deflate.py DIR
#
# Every file is an Avro object container with an empty record schema and the
# codec "deflate" (raw RFC 1951, no zlib header), whose blocks hold no object, so
# the reader inflates every block and decodes nothing from it. Each file:
#   corrupt     one block whose deflate stream starts with the reserved block
#               type 3, which zlib refuses as a data error
#   truncated   one block holding the first half of a deflate stream of 1 MiB of
#               text: zlib runs out of input before the stream ends
#   over        one block of 257 MiB of zeros: one MiB past AV_MAX_BLOCK
#   big         one block of 200 MiB of zeros: the block a cancel lands in, and
#               the one an address-space limit makes fail mid-stream
#   malformed   big's header and block, with the block's stated size one byte
#               past the end of the file, so the reader refuses it before it
#               starts zlib: the leak arm's control
#   many        4000 blocks of 64 KiB of zeros each: every one opens and closes
#               a zlib stream, and writes all of zlib's 32 KiB window
#
# DIR/facts.txt has one line per file, from this script alone:
#   NAME blocks=B inflated=BYTES zlib=VERDICT
# where VERDICT is what Python's own zlib (an independent decoder of the same
# bytes) says of the first block: "ok" with the inflated size, or the exception.
#
# Prints "wrote 6 files" last.
#
# Written fresh for pgColumnar from the public Apache Avro specification and
# RFC 1951.
import sys
import zlib

MIB = 1 << 20
W = sys.argv[1]
SYNC = bytes(range(16))


def varint(u):
    out = bytearray()
    while True:
        b = u & 0x7F
        u >>= 7
        out.append(b | 0x80 if u else b)
        if not u:
            return bytes(out)


def zz(n):
    return varint(((n << 1) ^ (n >> 63)) & 0xFFFFFFFFFFFFFFFF)


def header():
    meta = zz(2)
    for k, v in ((b"avro.schema", b'{"type":"record","name":"x","fields":[]}'),
                 (b"avro.codec", b"deflate")):
        meta += zz(len(k)) + k + zz(len(v)) + v
    return b"Obj\x01" + meta + zz(0) + SYNC


def block(raw, size=None):
    return zz(0) + zz(len(raw) if size is None else size) + raw + SYNC


def deflate(data):
    co = zlib.compressobj(9, zlib.DEFLATED, -15)
    return co.compress(data) + co.flush()


def verdict(raw):
    try:
        d = zlib.decompressobj(-15)
        out = d.decompress(raw)
        return f"ok:{len(out)}" if d.eof else f"truncated:{len(out)}"
    except zlib.error as e:
        return "error:" + str(e).split(":")[0].replace(" ", "_")


FACTS = []


def write(name, raws, body, inflated):
    with open(f"{W}/{name}.avro", "wb") as f:
        f.write(body)
    FACTS.append(f"{name} blocks={len(raws)} inflated={inflated} zlib={verdict(raws[0])}")


bad = b"\xff\xff\xff\xff\xff\xff\xff\xff"
write("corrupt", [bad], header() + block(bad), 0)

text = b"".join(b"line %07d of the truncated block\n" % i for i in range(MIB // 32))[:MIB]
half = deflate(text)
half = half[:len(half) // 2]
write("truncated", [half], header() + block(half), 0)

over = deflate(b"\0" * (257 * MIB))
write("over", [over], header() + block(over), 257 * MIB)

big = deflate(b"\0" * (200 * MIB))
write("big", [big], header() + block(big), 200 * MIB)
write("malformed", [big], header() + block(big, len(big) + len(SYNC) + 1), 0)

small = deflate(b"\0" * 65536)
write("many", [small] * 4000, header() + block(small) * 4000, 65536 * 4000)

with open(f"{W}/facts.txt", "w") as f:
    f.write("\n".join(FACTS) + "\n")
print(f"wrote {len(FACTS)} files")
