#!/usr/bin/env python3
#
# Avro object-container files in every codec, for test/avro_codecs.sh and its
# twin test/pytest/test_avro_codecs.py (#2124). Both harnesses call this script
# the same way, as fuzz_avro.sh and its twin call avro_corpus.py, so each
# fixture is byte-for-byte the same in both.
#
#   gen_avro_codec.py transcode SRC CODEC OUT [VARIANT]
#       Rewrite SRC (a real Iceberg manifest or manifest list) with every data
#       block re-encoded in CODEC. The schema, the other metadata, the sync
#       marker and each block's object count are kept. CODEC is null, deflate,
#       snappy, zstandard or bzip2. VARIANT changes one thing:
#         snappy:    badcrc  (the CRC's last byte flipped)
#                    crcle   (the right CRC, written little-endian)
#                    crccomp (a CRC of the COMPRESSED bytes)
#         zstandard: frames  (each block is two concatenated frames)
#                    nosize  (a frame that states no content size, raw blocks)
#                    window27 (nosize, naming a 2^27-byte window, as libzstd
#                             streaming at level 22 names)
#                    window28 (nosize, naming a 2^28-byte window)
#       Prints "roundtrip ok N" after decoding every block it wrote back to the
#       source block with an independent decoder (pyarrow, zlib, bz2, or the
#       format rules below for the hand-built frames).
#
#   gen_avro_codec.py bomb KIND OUT
#       A minimal container (an empty record schema) whose data blocks each hold
#       no object, built by hand so that no library decides their shape:
#         snappy-claim   one snappy block whose length header claims 193 bytes
#                        from 9, one past the format's 64/3 expansion bound
#         snappy-total   9 snappy blocks of 128 MiB each, 1152 MiB in all,
#                        past AV_MAX_TOTAL (1 GiB)
#         zstd-fcs-huge  one zstd frame stating a content size of 1 TiB, with 8
#                        bytes of content
#         zstd-fcs-short one zstd frame stating 100 bytes, with 50
#         zstd-over      one zstd frame stating no size whose RLE blocks expand
#                        to AV_MAX_BLOCK + 128 KiB
#         zstd-total     9 zstd blocks of 128 MiB each (RLE, no stated size)
#         zstd-fcs-window one zstd frame stating 512 MiB, with 50 bytes: past
#                        AV_MAX_BLOCK and below palloc's MaxAllocSize (1 GiB), so
#                        only our bound refuses it (#2124 review)
#         snappy-window  one snappy block claiming 512 MiB from a 25 MiB
#                        literal: inside the 64/3 bound, so only AV_MAX_BLOCK
#                        refuses it
#         snappy-long    one snappy block claiming 1 MiB whose copies write
#                        200 MiB of zeros: output past its own claim
#         zstd-over-w27  zstd-over with a 2^27-byte window descriptor
#         zstd-max       one zstd frame stating, and holding, exactly
#                        AV_MAX_BLOCK
#         snappy-max     one snappy block of exactly AV_MAX_BLOCK zero bytes
#         snappy-longlit one snappy block claiming 1 MiB holding one 100 MiB
#                        literal
#         zstd-trunc     one zstd frame stating no size, cut after its first
#                        raw block of two, so no block carries Last_Block
#       Prints "bomb KIND BYTES".
#
#   gen_avro_codec.py facts FILE
#       What the file's blocks are, read by the format rules alone: for
#       zstandard "zstandard blocks=N frames=F fcs=none|stated", F the most
#       frames in one block; for snappy "snappy blocks=N crc=be|le|bad
#       length=decoded|other". Used on Java Iceberg's manifests.
#
#   gen_avro_codec.py plain-parquet DIR
#       Rewrite every .parquet file under DIR uncompressed, keeping its rows,
#       schema and field ids, so a build without libzstd can read a table whose
#       data files were ZSTD (#2384 review, B1). Prints "plain N rows=R codecs=C"
#       after reading every rewritten file back.
import bz2
import os
import struct
import sys
import zlib

AV_MAX_BLOCK = 256 * 1024 * 1024
MAX_ALLOC = 0x3FFFFFFF                      # PostgreSQL's MaxAllocSize
MIB = 1024 * 1024
ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"


# ---- Avro primitives --------------------------------------------------------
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


def read_long(buf, pos):
    shift = 0
    acc = 0
    while True:
        b = buf[pos]
        pos += 1
        acc |= (b & 0x7F) << shift
        shift += 7
        if not b & 0x80:
            break
    return (acc >> 1) ^ -(acc & 1), pos


def read_bytes(buf, pos):
    n, pos = read_long(buf, pos)
    return bytes(buf[pos:pos + n]), pos + n


def read_ocf(path, raw=False):
    """-> (metadata [(key, value)], codec, sync, [(count, decoded block)]), or each
    block as stored when `raw`"""
    buf = open(path, "rb").read()
    assert buf[:4] == b"Obj\x01", "not an Avro container: " + path
    pos = 4
    meta = []
    while True:
        n, pos = read_long(buf, pos)
        if n == 0:
            break
        if n < 0:
            n = -n
            _, pos = read_long(buf, pos)
        for _ in range(n):
            k, pos = read_bytes(buf, pos)
            v, pos = read_bytes(buf, pos)
            meta.append((k, v))
    sync = buf[pos:pos + 16]
    pos += 16
    codec = dict(meta).get(b"avro.codec", b"null").decode()
    blocks = []
    while pos < len(buf):
        count, pos = read_long(buf, pos)
        size, pos = read_long(buf, pos)
        data = buf[pos:pos + size]
        pos += size
        assert buf[pos:pos + 16] == sync, "bad sync marker in " + path
        pos += 16
        blocks.append((count, data if raw else decode(codec, data)))
    return meta, codec, sync, blocks


def write_ocf(path, meta, codec, sync, blocks):
    """blocks: [(count, encoded bytes)]"""
    meta = [(k, v) for k, v in meta if k != b"avro.codec"]
    meta.append((b"avro.codec", codec.encode()))
    out = bytearray(b"Obj\x01")
    out += zz(len(meta))
    for k, v in meta:
        out += zz(len(k)) + k + zz(len(v)) + v
    out += zz(0) + sync
    for count, data in blocks:
        out += zz(count) + zz(len(data)) + data + sync
    with open(path, "wb") as f:
        f.write(out)
    return len(out)


# ---- codecs -----------------------------------------------------------------
def crc_be(data):
    return struct.pack(">I", zlib.crc32(data) & 0xFFFFFFFF)


def pa():
    import pyarrow
    return pyarrow


def raw_deflate(data):
    co = zlib.compressobj(9, zlib.DEFLATED, -15)
    return co.compress(data) + co.flush()


def zstd_frame_nosize(data, window=0x38):
    """A zstd frame stating no content size, holding data in raw blocks.
    RFC 8878: Frame_Header_Descriptor 0x00 (no content size, not single
    segment, no checksum, no dictionary), Window_Descriptor `window` (0x38 is
    2^17 bytes, so each block may hold 128 KiB; windowLog = 10 + its upper five
    bits), then 3-byte block headers: bit 0 Last_Block, bits 1-2 Block_Type
    (0 raw), bits 3-23 Block_Size."""
    out = bytearray(ZSTD_MAGIC + b"\x00" + bytes([window]))
    step = 128 * 1024
    chunks = [data[i:i + step] for i in range(0, len(data), step)] or [b""]
    for i, c in enumerate(chunks):
        last = 1 if i == len(chunks) - 1 else 0
        out += (last | (0 << 1) | (len(c) << 3)).to_bytes(3, "little") + c
    return bytes(out)


def zstd_frame_rle_nosize(total, window=0x38, state=False):
    """A zstd frame stating no content size whose RLE blocks (Block_Type 1)
    each regenerate 128 KiB of zero bytes from one byte, `total` bytes in all.
    `window` is the Window_Descriptor: 0x38 is 2^17 bytes, 0x88 is 2^27 (RFC
    8878: windowLog = 10 + the upper five bits). With `state`, the frame states
    `total` as its content size instead (Frame_Header_Descriptor 0xC0: an 8-byte
    Frame_Content_Size, not single segment, so the window stays `window`)."""
    step = 128 * 1024
    assert total % step == 0
    n = total // step
    if state:
        out = bytearray(ZSTD_MAGIC + b"\xc0" + bytes([window]) + struct.pack("<Q", total))
    else:
        out = bytearray(ZSTD_MAGIC + b"\x00" + bytes([window]))
    for i in range(n):
        last = 1 if i == n - 1 else 0
        out += (last | (1 << 1) | (step << 3)).to_bytes(3, "little") + b"\x00"
    return bytes(out)


def zstd_frame_stated(stated, content):
    """A single-segment zstd frame (Frame_Header_Descriptor 0xE0: an 8-byte
    Frame_Content_Size, Single_Segment set) stating `stated` bytes and holding
    `content` in one raw block."""
    return (ZSTD_MAGIC + b"\xe0" + struct.pack("<Q", stated)
            + (1 | (0 << 1) | (len(content) << 3)).to_bytes(3, "little") + content)


def snappy_zeros(total):
    """A raw snappy stream of `total` zero bytes, built from the format's own
    elements (google/snappy format_description.txt): the varint length, one
    1-byte literal (tag 0x00), then copies with a 2-byte offset (tag type 10,
    length-1 in the upper six bits) of 64 bytes from offset 1."""
    out = bytearray(varint(total))
    out += b"\x00\x00"                      # literal of length 1: one zero byte
    left = total - 1
    while left:
        n = min(64, left)
        out += bytes([((n - 1) << 2) | 2]) + struct.pack("<H", 1)
        left -= n
    return bytes(out)


def crc_zeros(total):
    crc = 0
    chunk = bytes(MIB)
    left = total
    while left:
        n = min(left, MIB)
        crc = zlib.crc32(chunk[:n], crc)
        left -= n
    return struct.pack(">I", crc & 0xFFFFFFFF)


def encode(codec, data, variant=None):
    if codec == "null":
        return data
    if codec == "deflate":
        return raw_deflate(data)
    if codec == "bzip2":
        return bz2.compress(data)
    if codec == "snappy":
        comp = pa().compress(data, codec="snappy", asbytes=True)
        if variant == "badcrc":
            # The HIGH bit of the first byte: a comparison of the low 16 bits
            # alone would miss it (#2384 review, N5).
            c = bytearray(crc_be(data))
            c[0] ^= 0x80
            return comp + bytes(c)
        if variant == "crcle":
            le = struct.pack("<I", zlib.crc32(data) & 0xFFFFFFFF)
            assert le != crc_be(data), "this block's CRC reads the same both ways"
            return comp + le
        if variant == "crccomp":
            assert crc_be(comp) != crc_be(data)
            return comp + crc_be(comp)
        assert variant is None, variant
        return comp + crc_be(data)
    if codec == "zstandard":
        if variant == "nosize":
            return zstd_frame_nosize(data)
        if variant == "window27":
            return zstd_frame_nosize(data, 0x88)
        if variant == "window28":
            return zstd_frame_nosize(data, 0x90)
        if variant == "frames":
            half = len(data) // 2
            return (pa().compress(data[:half], codec="zstd", asbytes=True)
                    + pa().compress(data[half:], codec="zstd", asbytes=True))
        assert variant is None, variant
        return pa().compress(data, codec="zstd", asbytes=True)
    raise SystemExit("unknown codec " + codec)


def decode(codec, data):
    """The independent decoder each round trip checks against."""
    if codec == "null":
        return data
    if codec == "deflate":
        return zlib.decompress(data, -15)
    if codec == "bzip2":
        return bz2.decompress(data)
    if codec == "snappy":
        body, crc = data[:-4], data[-4:]
        n, _ = read_uvarint(body, 0)
        out = pa().decompress(body, decompressed_size=n, codec="snappy", asbytes=True)
        assert crc == crc_be(out), "snappy CRC mismatch"
        return out
    if codec == "zstandard":
        return zstd_decode(data)
    raise SystemExit("unknown codec " + codec)


def read_uvarint(buf, pos):
    shift = acc = 0
    while True:
        b = buf[pos]
        pos += 1
        acc |= (b & 0x7F) << shift
        shift += 7
        if not b & 0x80:
            return acc, pos


def zstd_decode(data):
    """Decode concatenated zstd frames. pyarrow's one-shot decoder needs the
    output size and reads one frame, so each frame is split out first: a frame
    this script built (raw blocks) is walked by the format rules, and a frame
    pyarrow wrote states its size, which pyarrow then decodes."""
    out = bytearray()
    pos = 0
    while pos < len(data):
        assert data[pos:pos + 4] == ZSTD_MAGIC, "not a zstd frame at %d" % pos
        start = pos
        fhd = data[pos + 4]
        fcs_flag, single = fhd >> 6, (fhd >> 5) & 1
        did = [0, 1, 2, 4][fhd & 3]
        checksum = (fhd >> 2) & 1
        pos += 5
        if not single:
            pos += 1                         # Window_Descriptor
        pos += did
        fcs_len = [1 if single else 0, 2, 4, 8][fcs_flag]
        fcs = int.from_bytes(data[pos:pos + fcs_len], "little") if fcs_len else None
        if fcs_len == 2:
            fcs += 256
        pos += fcs_len
        raw_only = True
        body = bytearray()
        while True:
            h = int.from_bytes(data[pos:pos + 3], "little")
            last, btype, bsize = h & 1, (h >> 1) & 3, h >> 3
            pos += 3
            if btype == 0:
                body += data[pos:pos + bsize]
                pos += bsize
            elif btype == 1:
                body += data[pos:pos + 1] * bsize
                pos += 1
            else:
                raw_only = False
                pos += bsize
            if last:
                break
        if checksum:
            pos += 4
        if raw_only:
            out += body
        else:
            # A frame stating no size (Java Iceberg writes only these) goes
            # through pyarrow's streaming reader, which needs no size.
            out += zstd_stream(data[start:pos]) if fcs is None else pa().decompress(
                data[start:pos], decompressed_size=fcs, codec="zstd", asbytes=True)
    return bytes(out)


def zstd_stream(frame):
    p = pa()
    return p.CompressedInputStream(p.BufferReader(frame), "zstd").read()


def zstd_frames(data):
    """-> [(fhd, fcs or None)] for each frame of a block, by the format rules."""
    frames, pos = [], 0
    while pos < len(data):
        assert data[pos:pos + 4] == ZSTD_MAGIC, "not a zstd frame at %d" % pos
        fhd = data[pos + 4]
        fcs_flag, single = fhd >> 6, (fhd >> 5) & 1
        pos += 5 + (0 if single else 1) + [0, 1, 2, 4][fhd & 3]
        fcs_len = [1 if single else 0, 2, 4, 8][fcs_flag]
        fcs = int.from_bytes(data[pos:pos + fcs_len], "little") if fcs_len else None
        pos += fcs_len
        while True:
            h = int.from_bytes(data[pos:pos + 3], "little")
            pos += 3 + (1 if (h >> 1) & 3 == 1 else h >> 3)
            if h & 1:
                break
        pos += 4 if (fhd >> 2) & 1 else 0
        frames.append((fhd, fcs))
    return frames


def facts(path):
    _, codec, _, blocks = read_ocf(path, raw=True)
    if codec == "zstandard":
        fr = [zstd_frames(d) for _, d in blocks]
        stated = {f[1] is not None for b in fr for f in b}
        print("zstandard blocks=%d frames=%d fcs=%s" % (
            len(blocks), max(len(b) for b in fr),
            "none" if stated == {False} else "stated"))
    elif codec == "snappy":
        crcs, lengths = set(), set()
        for _, d in blocks:
            body, crc = d[:-4], d[-4:]
            n, _ = read_uvarint(body, 0)
            out = pa().decompress(body, decompressed_size=n, codec="snappy", asbytes=True)
            v = zlib.crc32(out) & 0xFFFFFFFF
            crcs.add("be" if crc == struct.pack(">I", v) else
                     "le" if crc == struct.pack("<I", v) else "bad")
            lengths.add("decoded" if n == len(out) else "other")
        print("snappy blocks=%d crc=%s length=%s" % (
            len(blocks), ",".join(sorted(crcs)), ",".join(sorted(lengths))))
    else:
        print("%s blocks=%d" % (codec, len(blocks)))


# ---- commands ---------------------------------------------------------------
def transcode(src, codec, out, variant=None):
    meta, _, sync, blocks = read_ocf(src)
    enc = [(count, encode(codec, data, variant)) for count, data in blocks]
    write_ocf(out, meta, codec, sync, enc)
    # Round trip: read what was written with the independent decoder. A broken
    # CRC variant is meant not to decode, so its compressed body is checked.
    if variant in ("badcrc", "crcle", "crccomp"):
        for (_, data), (_, e) in zip(blocks, enc):
            body = e[:-4]
            n, _ = read_uvarint(body, 0)
            assert pa().decompress(body, decompressed_size=n, codec="snappy",
                                   asbytes=True) == data
    else:
        _, wcodec, wsync, back = read_ocf(out)
        assert wcodec == codec and wsync == sync
        assert [(c, d) for c, d in back] == blocks, "round trip differs"
    print("roundtrip ok %d" % len(blocks))


def bomb(kind, out):
    sync = b"\x5a" * 16
    meta = [(b"avro.schema", b'{"type":"record","name":"x","fields":[]}')]
    if kind == "snappy-claim":
        # ONE BYTE past the bound, so a loosened bound passes it (#2384 review,
        # N2): 9 bytes after the varint (a literal of 8) back at most 192.
        stream = b"\x1c" + b"\x00" * 8
        claim = -(-(len(stream) * 64) // 3) + 1
        assert claim == 193
        blocks, codec = [(0, varint(claim) + stream + b"\x00" * 4)], "snappy"
    elif kind == "snappy-total":
        body = snappy_zeros(128 * MIB)
        blk = body + crc_zeros(128 * MIB)
        blocks, codec = [(0, blk)] * 9, "snappy"
    elif kind == "zstd-fcs-huge":
        blocks, codec = [(0, zstd_frame_stated(1 << 40, b"\x00" * 8))], "zstandard"
    elif kind == "zstd-fcs-short":
        blocks, codec = [(0, zstd_frame_stated(100, b"\x00" * 50))], "zstandard"
    elif kind == "zstd-over":
        blocks, codec = [(0, zstd_frame_rle_nosize(AV_MAX_BLOCK + 128 * 1024))], "zstandard"
    elif kind == "zstd-total":
        blocks, codec = [(0, zstd_frame_rle_nosize(128 * MIB))] * 9, "zstandard"
    elif kind == "zstd-over-w27":
        # As zstd-over, with a 2^27-byte window: libzstd's buffered decoder
        # allocates the window the frame names, outside palloc (#2384 review, B2).
        blocks, codec = [(0, zstd_frame_rle_nosize(AV_MAX_BLOCK + 128 * 1024, 0x88))], "zstandard"
    elif kind == "zstd-max":
        blocks, codec = [(0, zstd_frame_rle_nosize(AV_MAX_BLOCK, state=True))], "zstandard"
    elif kind == "snappy-max":
        blocks, codec = [(0, snappy_zeros(AV_MAX_BLOCK) + crc_zeros(AV_MAX_BLOCK))], "snappy"
    elif kind == "snappy-longlit":
        # One literal of 100 MiB under a claim of 1 MiB: a literal past the
        # claim (#2384 review, B3).
        lit = 100 * MIB
        body = varint(MIB) + b"\xfc" + struct.pack("<I", lit - 1) + b"\x00" * lit
        blocks, codec = [(0, body + crc_zeros(MIB))], "snappy"
    elif kind == "zstd-trunc":
        whole = zstd_frame_nosize(b"\x07" * (256 * 1024))     # two raw blocks of 128 KiB
        cut = len(ZSTD_MAGIC) + 2 + 3 + 128 * 1024
        assert whole[cut] & 1 == 1 and whole[len(ZSTD_MAGIC) + 2] & 1 == 0
        blocks, codec = [(0, whole[:cut])], "zstandard"
    elif kind == "zstd-fcs-window":
        stated = 512 * MIB
        assert AV_MAX_BLOCK < stated < MAX_ALLOC
        blocks, codec = [(0, zstd_frame_stated(stated, b"\x00" * 50))], "zstandard"
    elif kind == "snappy-window":
        claim, lit = 512 * MIB, 25 * MIB
        # A literal of `lit` bytes: tag 0xfc (length in the next 4 bytes, minus 1).
        body = varint(claim) + b"\xfc" + struct.pack("<I", lit - 1) + b"\x00" * lit
        assert AV_MAX_BLOCK < claim < MAX_ALLOC
        assert claim <= -(-((len(body) - len(varint(claim))) * 64) // 3)
        blocks, codec = [(0, body + b"\x00" * 4)], "snappy"
    elif kind == "snappy-long":
        body = snappy_zeros(200 * MIB)
        body = varint(MIB) + body[len(varint(200 * MIB)):]   # claims 1 MiB
        blocks, codec = [(0, body + crc_zeros(MIB))], "snappy"
    else:
        raise SystemExit("unknown bomb " + kind)
    n = write_ocf(out, meta, codec, sync, blocks)
    print("bomb %s %d" % (kind, n))


def plain_parquet(top):
    import glob
    import pyarrow.parquet as pq
    files = sorted(glob.glob(top + "/**/*.parquet", recursive=True))
    rows = 0
    codecs = set()
    for f in files:
        before = pq.ParquetFile(f).read()
        pq.write_table(before, f + ".new", compression="none")
        os.replace(f + ".new", f)
        after = pq.ParquetFile(f)
        assert after.read().equals(before), f
        assert after.schema_arrow.equals(before.schema, check_metadata=True), f
        md = after.metadata
        for g in range(md.num_row_groups):
            for c in range(md.num_columns):
                codecs.add(md.row_group(g).column(c).compression)
        rows += md.num_rows
    print("plain %d rows=%d codecs=%s" % (len(files), rows, ",".join(sorted(codecs))))


def main():
    if len(sys.argv) >= 5 and sys.argv[1] == "transcode":
        transcode(sys.argv[2], sys.argv[3], sys.argv[4],
                  sys.argv[5] if len(sys.argv) > 5 else None)
    elif len(sys.argv) == 4 and sys.argv[1] == "bomb":
        bomb(sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 3 and sys.argv[1] == "plain-parquet":
        plain_parquet(sys.argv[2])
    elif len(sys.argv) == 3 and sys.argv[1] == "facts":
        facts(sys.argv[2])
    else:
        raise SystemExit(__doc__ if __doc__ else "usage: see the header")


main()
