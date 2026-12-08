#!/usr/bin/env python3
#
# Fixtures for pgcolumnar.import_arrow's compressed and dictionary-encoded
# Arrow IPC reads (#2117), shared by test/arrow_import_codec.sh and its pytest
# twin, as test/arrow_corpus.py is shared by the two Arrow fuzzers.
#
# pyarrow writes every well-formed file. The shapes pyarrow cannot write are
# made by patching what it wrote, in place, with the small FlatBuffers reader
# below:
#   - a compressed body in which some buffers are stored uncompressed, behind
#     an uncompressed length of -1, as the IPC spec allows;
#   - a ZSTD frame that does not state its content size, as a streaming ZSTD
#     encoder writes it;
#   - the malformed variants: a claimed uncompressed length that is wrong,
#     negative or huge, or more than the compressed bytes could produce, a
#     compressed buffer cut short, a buffer too short for its length prefix, an
#     unknown codec, a DictionaryBatch for an id that no field uses, and
#     buffers that claim far more than their field can use, the over_* files;
#   - a buffer that no field reads, appended to the batch, extra_buffer;
#   - every buffer padded to a multiple of 64 bytes, padded64.
#
# The oracle for a well-formed file is pyarrow reading that same file back:
# every row rendered as text, in file order, joined, and hashed with md5. A
# column renders as PostgreSQL's text output would: NULL as \N, a date in ISO
# form, a bool as t or f, a list as an array literal of unquoted elements. Each harness hashes the imported table the same way
# and compares.
#
# Usage:  python3 test/arrow_codec_fixtures.py OUTDIR
# Prints one tab-separated line per fixture:
#   name  path  coldef  rows  md5  facts
# rows and md5 are "-" for a malformed file. facts is a space-separated list of
# key=value pairs read from the written file itself (codec, how many buffers
# are stored raw, dictionary batches, deltas, replacements, index type), which
# the harnesses assert as premises.
#
import datetime
import hashlib
import os
import struct
import sys

import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.ipc as ipc

CODEC_NAME = {0: "LZ4_FRAME", 1: "ZSTD"}
PA_CODEC = {0: "lz4", 1: "zstd"}


# ---- a minimal FlatBuffers reader over one metadata block -------------------
def _u8(b, p):
    return b[p]


def _u16(b, p):
    return struct.unpack_from("<H", b, p)[0]


def _i32(b, p):
    return struct.unpack_from("<i", b, p)[0]


def _u32(b, p):
    return struct.unpack_from("<I", b, p)[0]


def _i64(b, p):
    return struct.unpack_from("<q", b, p)[0]


def _field(b, tab, i):
    """Absolute position of field i of the table at tab, or 0 when absent."""
    vt = tab - _i32(b, tab)
    slot = 4 + 2 * i
    if slot >= _u16(b, vt):
        return 0
    off = _u16(b, vt + slot)
    return tab + off if off else 0


def _ind(b, p):
    return p + _u32(b, p)


class Msg:
    """One IPC message: its metadata and body, and where the fields the
    fixtures patch live inside the metadata."""

    def __init__(self, meta, body):
        self.meta = bytearray(meta)
        self.body = bytearray(body)
        m = self.meta
        msg = _ind(m, 0)
        p = _field(m, msg, 1)
        self.htype = _u8(m, p) if p else 0
        p = _field(m, msg, 2)
        hdr = _ind(m, p) if p else 0
        self.body_len_pos = _field(m, msg, 3)
        self.rb = 0
        self.dict_id_pos = 0
        self.dict_id = None
        self.is_delta = False
        if self.htype == 3:
            self.rb = hdr
        elif self.htype == 2:
            self.dict_id_pos = _field(m, hdr, 0)
            self.dict_id = _i64(m, self.dict_id_pos) if self.dict_id_pos else 0
            p = _field(m, hdr, 1)
            self.rb = _ind(m, p) if p else 0
            p = _field(m, hdr, 2)
            self.is_delta = bool(_u8(m, p)) if p else False
        self.codec = None
        self.codec_pos = 0
        if self.rb:
            p = _field(m, self.rb, 3)
            if p:
                comp = _ind(m, p)
                self.codec_pos = _field(m, comp, 0)
                self.codec = _u8(m, self.codec_pos) if self.codec_pos else 0

    def buffers(self):
        """-> [(position of the Buffer struct in the metadata, offset, length)]"""
        p = _field(self.meta, self.rb, 2)
        vec = _ind(self.meta, p)
        n = _u32(self.meta, vec)
        out = []
        for k in range(n):
            base = vec + 4 + 16 * k
            out.append((base, _i64(self.meta, base), _i64(self.meta, base + 8)))
        return out

    def set_body(self, body):
        self.body = bytearray(body)
        struct.pack_into("<q", self.meta, self.body_len_pos, len(body))


def read_messages(data):
    """Split an IPC stream, or the stream inside an IPC file, into messages."""
    pos = 8 if data[:6] == b"ARROW1" else 0
    out = []
    while pos + 8 <= len(data):
        cont, mlen = struct.unpack_from("<Ii", data, pos)
        if cont != 0xFFFFFFFF or mlen <= 0:
            break
        pos += 8
        meta = data[pos:pos + mlen]
        pos += mlen
        m = Msg(meta, b"")
        blen = _i64(m.meta, m.body_len_pos) if m.body_len_pos else 0
        m.body = bytearray(data[pos:pos + blen])
        pos += blen
        out.append(m)
    return out


def write_messages(path, msgs):
    with open(path, "wb") as f:
        for m in msgs:
            f.write(struct.pack("<Ii", 0xFFFFFFFF, len(m.meta)))
            f.write(bytes(m.meta))
            f.write(bytes(m.body))
        f.write(struct.pack("<Ii", 0xFFFFFFFF, 0))
    os.chmod(path, 0o644)


def write_file_messages(path, msgs, original):
    """Write `msgs` as an IPC file: the 8-byte header, the messages, and the
    footer of `original` (a pyarrow-written file of the same messages) with
    each Block's offset, metadata length and body length moved to the new
    layout, so pyarrow.ipc.open_file still reads its index."""
    old = []
    pos = 8
    while pos + 8 <= len(original):
        cont, mlen = struct.unpack_from("<Ii", original, pos)
        if cont != 0xFFFFFFFF or mlen <= 0:
            break
        m = Msg(original[pos + 8:pos + 8 + mlen], b"")
        blen = _i64(m.meta, m.body_len_pos) if m.body_len_pos else 0
        old.append((pos, 8 + mlen, blen))
        pos += 8 + mlen + blen
    flen = struct.unpack_from("<i", original, len(original) - 10)[0]
    footer = bytearray(original[len(original) - 10 - flen:len(original) - 10])
    out = bytearray(b"ARROW1\0\0")
    new = []
    for m in msgs:
        new.append((len(out), 8 + len(m.meta), len(m.body)))
        out += struct.pack("<Ii", 0xFFFFFFFF, len(m.meta)) + bytes(m.meta) + bytes(m.body)
    out += struct.pack("<Ii", 0xFFFFFFFF, 0)
    for (o, ml, bl), (no, nml, nbl) in zip(old, new):
        was = struct.pack("<qi4xq", o, ml, bl)
        if footer.count(was) == 1:
            at = footer.index(was)
            footer[at:at + 24] = struct.pack("<qi4xq", no, nml, nbl)
    out += footer + struct.pack("<i", len(footer)) + b"ARROW1"
    with open(path, "wb") as f:
        f.write(out)
    os.chmod(path, 0o644)


def facts_of(path):
    data = open(path, "rb").read()
    msgs = read_messages(data)
    codecs = sorted({CODEC_NAME.get(m.codec, str(m.codec)) for m in msgs if m.codec is not None})
    raw = compressed = nofcs = 0
    for m in msgs:
        if m.codec is None:
            continue
        for _, off, ln in m.buffers():
            if ln >= 8:
                if _i64(m.body, off) == -1:
                    raw += 1
                else:
                    compressed += 1
                    # a ZSTD frame header whose descriptor sets neither a
                    # content size field nor single-segment mode
                    if m.codec == 1 and ln >= 13 and (m.body[off + 12] & 0xE0) == 0:
                        nofcs += 1
    dicts = [m for m in msgs if m.htype == 2]
    f = ["format=%s" % ("file" if data[:6] == b"ARROW1" else "stream"),
         "codec=%s" % ("+".join(codecs) if codecs else "none"),
         "raw=%d" % raw, "compressed=%d" % compressed, "nofcs=%d" % nofcs,
         "batches=%d" % sum(1 for m in msgs if m.htype == 3),
         "dicts=%d" % len(dicts),
         "deltas=%d" % sum(1 for m in dicts if m.is_delta)]
    return " ".join(f)


# ---- rendering, the oracle ----------------------------------------------------
def render(v):
    if v is None:
        return "\\N"
    if isinstance(v, bool):
        return "t" if v else "f"
    if isinstance(v, datetime.date):
        return v.isoformat()
    if isinstance(v, list):
        return "{" + ",".join("NULL" if e is None else str(e) for e in v) + "}"
    return str(v)


def table_md5(table):
    cols = [c.to_pylist() for c in table.columns]
    lines = ["|".join(render(c[r]) for c in cols) for r in range(table.num_rows)]
    return hashlib.md5("\n".join(lines).encode("utf-8")).hexdigest()


def read_back(path):
    with open(path, "rb") as f:
        head = f.read(6)
    if head == b"ARROW1":
        return ipc.open_file(path).read_all()
    return ipc.open_stream(path).read_all()


# ---- writers ----------------------------------------------------------------
def write_stream(path, schema, batches, **opts):
    with ipc.new_stream(pa.OSFile(path, "wb"), schema,
                        options=ipc.IpcWriteOptions(**opts)) as w:
        for b in batches:
            w.write_batch(b)
    os.chmod(path, 0o644)


def write_file(path, schema, batches, **opts):
    with ipc.new_file(pa.OSFile(path, "wb"), schema,
                      options=ipc.IpcWriteOptions(**opts)) as w:
        for b in batches:
            w.write_batch(b)
    os.chmod(path, 0o644)


D2000 = datetime.date(2000, 1, 1)


def plain_batches(nbatch=3, n=1000):
    """rid, a nullable int32, a repetitive nullable string, a nullable date."""
    out = []
    for k in range(nbatch):
        rid = list(range(k * n, (k + 1) * n))
        out.append(pa.record_batch({
            "rid": pa.array(rid, pa.int64()),
            "a": pa.array([None if i % 11 == 0 else (i * 7) % 1000 for i in rid], pa.int32()),
            "s": pa.array([None if i % 13 == 0 else "v%d" % (i % 50) for i in rid]),
            "d": pa.array([None if i % 17 == 0 else D2000 + datetime.timedelta(days=i % 400)
                           for i in rid], pa.date32()),
        }))
    return out


PLAIN_COLS = "rid bigint, a int, s text, d date"


def dict_batches():
    """rid and three dictionary columns -- strings, int64s and dates -- with a
    NULL index and a NULL dictionary value in each, over two record batches that
    share one dictionary per column."""
    sdict = pa.array(["x", None, "yy", "zzz", "wide value"])
    idict = pa.array([10, -20, None, 2**40, -2**62], pa.int64())
    ddict = pa.array([D2000, None, datetime.date(1969, 12, 31), datetime.date(2100, 2, 28)],
                     pa.date32())
    out = []
    for k in range(2):
        rid = list(range(k * 500, (k + 1) * 500))
        out.append(pa.record_batch({
            "rid": pa.array(rid, pa.int64()),
            "s": pa.DictionaryArray.from_arrays(
                pa.array([None if i % 9 == 0 else i % 5 for i in rid], pa.int32()), sdict),
            "i": pa.DictionaryArray.from_arrays(
                pa.array([None if i % 7 == 0 else (i * 3) % 5 for i in rid], pa.int16()), idict),
            "d": pa.DictionaryArray.from_arrays(
                pa.array([None if i % 8 == 0 else (i * 5) % 4 for i in rid], pa.int8()), ddict),
        }))
    return out


DICT_COLS = "rid bigint, s text, i bigint, d date"

# index type -> (dictionary size, the indices to use). Each dictionary is large
# enough for the widest index its type holds where that is cheap: an uint8
# index of 255 and an uint16 index of 39999 read as negative when taken as
# signed, so a reader that confuses the two refuses a valid file.
INDEX_TYPES = {
    "int8": (pa.int8(), 128, [0, 127, 64, None, 1]),
    "int16": (pa.int16(), 300, [0, 299, 150, None, 1]),
    "int32": (pa.int32(), 300, [0, 299, 150, None, 1]),
    "int64": (pa.int64(), 300, [0, 299, 150, None, 1]),
    "uint8": (pa.uint8(), 256, [0, 255, 200, None, 1]),
    "uint16": (pa.uint16(), 40000, [0, 39999, 33000, None, 1]),
    "uint32": (pa.uint32(), 300, [0, 299, 150, None, 1]),
    "uint64": (pa.uint64(), 300, [0, 299, 150, None, 1]),
}


def index_batch(itype, size, idx, safe=True):
    d = pa.array(["e%d" % k for k in range(size)])
    return pa.record_batch({
        "rid": pa.array(range(len(idx)), pa.int64()),
        "s": pa.DictionaryArray.from_arrays(pa.array(idx, itype), d, safe=safe),
    })


def delta_batches():
    """Three batches of one dictionary column: the second's dictionary extends
    the first's, so it travels as a delta, and the third's replaces it."""
    t = pa.dictionary(pa.int32(), pa.string())
    spec = [(["a", "b"], [0, 1, None, 1]),
            (["a", "b", "c", "d"], [2, 0, 3, None, 1]),
            (["p", "q"], [1, 0, None])]
    out = []
    rid = 0
    for d, idx in spec:
        arr = pa.DictionaryArray.from_arrays(pa.array(idx, pa.int32()), pa.array(d))
        out.append(pa.record_batch({"rid": pa.array(range(rid, rid + len(idx)), pa.int64()),
                                    "s": arr}))
        rid += len(idx)
    return pa.schema([("rid", pa.int64()), ("s", t)]), out


def nested_batches():
    """Two nested dictionary shapes over 6 rows, each with a NULL list, an empty
    list and a NULL element: a list of dictionary-encoded strings, and a
    dictionary whose values are lists of dictionary-encoded strings, so one
    dictionary's values index another dictionary."""
    rid = pa.array(range(6), pa.int64())
    words = pa.array(["x", "yy", None, "zzz"])
    inner = pa.DictionaryArray.from_arrays(pa.array([0, 1, 2, 3, 1, 0, 3], pa.int32()), words)
    lod = pa.ListArray.from_arrays(pa.array([0, 2, 2, 2, 5, 6, 7], pa.int32()), inner,
                                   mask=pa.array([False, False, True, False, False, False]))
    pq = pa.DictionaryArray.from_arrays(pa.array([0, 1, 1, 0, 1], pa.int32()),
                                        pa.array(["p", "q"]))
    vals = pa.ListArray.from_arrays(pa.array([0, 2, 4, 4, 5], pa.int32()), pq,
                                    mask=pa.array([False, False, True, False]))
    dol = pa.DictionaryArray.from_arrays(pa.array([1, 0, None, 3, 2, 0], pa.int32()), vals)
    return pa.record_batch({"rid": rid, "l": lod, "m": dol})


def zstd_rle_frame(byte, n):
    """-> a ZSTD frame of one RLE block, n copies of byte, whose header states no
    content size: no single-segment flag, a 128 KiB window instead."""
    return (b"\x28\xb5\x2f\xfd" + bytes([0x00, 0x38])
            + struct.pack("<I", (n << 3) | (1 << 1) | 1)[:3] + bytes([byte]))


def add_buffer(m, chunk):
    """Append one buffer to the message's buffer list and its chunk to the
    body. The list is copied to the end of the metadata, one entry longer, and
    the RecordBatch's offset to it is moved there: a FlatBuffers offset points
    forward, so a vector appended after it is always reachable."""
    meta = m.meta
    p = _field(meta, m.rb, 2)
    entries = [(off, ln) for _, off, ln in m.buffers()]
    body = bytearray(m.body)
    body += bytes((-len(body)) % 8)
    entries.append((len(body), len(chunk)))
    body += chunk
    body += bytes((-len(body)) % 8)
    meta += bytes((4 - len(meta)) % 8)     # the length sits 4 bytes before 8-aligned entries
    vec = len(meta)
    meta += struct.pack("<I", len(entries))
    for off, ln in entries:
        meta += struct.pack("<qq", off, ln)
    meta += bytes((-len(meta)) % 8)
    struct.pack_into("<I", meta, p, vec - p)
    m.set_body(body)


def zstd_rle_frames(byte, n):
    """-> a ZSTD frame of RLE blocks of at most 128 KiB each, n copies of byte
    in all, whose header states no content size."""
    out = bytearray(b"\x28\xb5\x2f\xfd" + bytes([0x00, 0x38]))
    while True:
        k = min(n, 1 << 17)
        n -= k
        out += struct.pack("<I", (k << 3) | (1 << 1) | (1 if n == 0 else 0))[:3] + bytes([byte])
        if n == 0:
            return bytes(out)


def relay(m, chunks):
    """Lay the message body out again from one chunk per buffer, 8-aligned."""
    body = bytearray()
    for (base, _, _), chunk in zip(m.buffers(), chunks):
        newoff = len(body)
        body += chunk
        body += bytes((-len(body)) % 8)
        struct.pack_into("<qq", m.meta, base, newoff, len(chunk))
    m.set_body(body)


def emit(name, path, cols, malformed=False):
    if malformed:
        rows, md5 = "-", "-"
    else:
        t = read_back(path)
        rows, md5 = str(t.num_rows), table_md5(t)
    print("\t".join([name, path, cols, rows, md5, facts_of(path)]))


# ---- patches for the shapes pyarrow does not write ----------------------------
def store_raw(msgs, every=2):
    """Store every `every`-th non-empty buffer of each compressed message
    uncompressed, behind a length of -1, and re-lay the body out."""
    n = 0
    for m in msgs:
        if m.codec is None:
            continue
        body = bytearray()
        for base, off, ln in m.buffers():
            chunk = bytes(m.body[off:off + ln])
            if ln >= 8 and _i64(chunk, 0) != -1:
                if n % every == 0:
                    ulen = _i64(chunk, 0)
                    raw = pa.decompress(chunk[8:], decompressed_size=ulen,
                                        codec=PA_CODEC[m.codec], asbytes=True)
                    chunk = struct.pack("<q", -1) + raw
                n += 1
            newoff = len(body)
            body += chunk
            body += bytes((-len(body)) % 8)
            struct.pack_into("<qq", m.meta, base, newoff, len(chunk))
        m.set_body(body)
    return msgs


def first_compressed(msgs, htype=3):
    """-> (message, buffer struct position, offset, length) of the first buffer
    of a message of type htype that is actually compressed."""
    for m in msgs:
        if m.htype != htype or m.codec is None:
            continue
        for base, off, ln in m.buffers():
            if ln > 8 and _i64(m.body, off) > 0:
                return m, base, off, ln
    raise SystemExit("no compressed buffer to patch")


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)

    def p(name, ext=".arrows"):
        return os.path.join(out, name + ext)

    plain = plain_batches()
    schema = plain[0].schema

    # -- compressed bodies, both codecs, both formats
    for codec in ("lz4", "zstd"):
        write_stream(p("%s_stream" % codec), schema, plain, compression=codec)
        emit("%s_stream" % codec, p("%s_stream" % codec), PLAIN_COLS)
        write_file(p("%s_file" % codec, ".arrow"), schema, plain, compression=codec)
        emit("%s_file" % codec, p("%s_file" % codec, ".arrow"), PLAIN_COLS)

    # -- uncompressed buffers inside a compressed body (length -1)
    for codec in ("lz4", "zstd"):
        src = p("%s_stream" % codec)
        msgs = store_raw(read_messages(open(src, "rb").read()))
        write_messages(p("%s_mixed" % codec), msgs)
        emit("%s_mixed" % codec, p("%s_mixed" % codec), PLAIN_COLS)

    # -- pyarrow's default Feather v2 output, with a dictionary column, as a
    # pandas categorical becomes
    ft = pa.Table.from_batches(plain).append_column(
        "cat", pa.array(["red" if i % 3 == 0 else ("green" if i % 3 == 1 else None)
                         for i in range(3000)]).dictionary_encode())
    feather.write_feather(ft, p("feather_default", ".feather"))
    os.chmod(p("feather_default", ".feather"), 0o644)
    emit("feather_default", p("feather_default", ".feather"), PLAIN_COLS + ", cat text")

    # -- dictionaries: strings, ints and dates, with NULLs; every index type
    db = dict_batches()
    write_stream(p("dict_stream"), db[0].schema, db)
    emit("dict_stream", p("dict_stream"), DICT_COLS)
    write_file(p("dict_file", ".arrow"), db[0].schema, db)
    emit("dict_file", p("dict_file", ".arrow"), DICT_COLS)
    write_stream(p("dict_zstd"), db[0].schema, db, compression="zstd")
    emit("dict_zstd", p("dict_zstd"), DICT_COLS)
    for name, (itype, size, idx) in INDEX_TYPES.items():
        b = index_batch(itype, size, idx)
        write_stream(p("index_" + name), b.schema, [b])
        emit("index_" + name, p("index_" + name), "rid bigint, s text")

    # -- a delta and a replacement in a stream; a delta in a file
    dschema, dbs = delta_batches()
    write_stream(p("delta_stream"), dschema, dbs, emit_dictionary_deltas=True)
    emit("delta_stream", p("delta_stream"), "rid bigint, s text")
    write_file(p("delta_file", ".arrow"), dschema, dbs[:2], emit_dictionary_deltas=True)
    emit("delta_file", p("delta_file", ".arrow"), "rid bigint, s text")
    write_stream(p("delta_lz4"), dschema, dbs, emit_dictionary_deltas=True, compression="lz4")
    emit("delta_lz4", p("delta_lz4"), "rid bigint, s text")

    # ---- malformed ----
    def patched(name, src, fn):
        msgs = read_messages(open(src, "rb").read())
        fn(msgs)
        write_messages(p(name), msgs)
        emit(name, p(name), PLAIN_COLS if "dict" not in name else DICT_COLS, malformed=True)

    def claim(delta=None, value=None, codec_src="lz4", buf=None):
        def fn(msgs):
            if buf is None:
                m, _, off, _ = first_compressed(msgs)
            else:
                m = [m for m in msgs if m.htype == 3][0]
                off = m.buffers()[buf][1]
            v = _i64(m.body, off) + delta if delta is not None else value
            struct.pack_into("<q", m.body, off, v)
        return fn

    # -- nested dictionaries: a list of them, and one whose values hold another
    nb = nested_batches()
    write_stream(p("dict_nested"), nb.schema, [nb])
    emit("dict_nested", p("dict_nested"), "rid bigint, l text[], m text[]")

    # -- a ZSTD frame without a content size: the constant column's data buffer
    # is replaced by an RLE frame of the same 8000 bytes
    ones = 0x0101010101010101
    zb = pa.record_batch({"rid": pa.array(range(1000), pa.int64()),
                          "z": pa.array([ones] * 1000, pa.int64())})
    write_stream(p("zstd_nofcs"), zb.schema, [zb], compression="zstd")
    msgs = read_messages(open(p("zstd_nofcs"), "rb").read())
    for m in msgs:
        if m.htype != 3:
            continue
        chunks = [bytes(m.body[off:off + ln]) for _, off, ln in m.buffers()]
        chunks[-1] = struct.pack("<q", 8000) + zstd_rle_frame(1, 8000)
        relay(m, chunks)
    write_messages(p("zstd_nofcs"), msgs)
    emit("zstd_nofcs", p("zstd_nofcs"), "rid bigint, z bigint")

    # buffer 2 is a's validity bitmap, 125 bytes for 1000 rows: 3 bytes more
    # stays within the 128 its field may hold, so the decompression refuses it
    patched("bad_claim_long", p("lz4_stream"), claim(delta=3, buf=2))
    patched("bad_claim_short", p("zstd_stream"), claim(delta=-1))
    patched("bad_claim_huge", p("lz4_stream"), claim(value=2**40))
    patched("bad_claim_neg", p("zstd_stream"), claim(value=-2))
    # 2^29 bytes: below the 1 GB allocation limit, far above what the
    # compressed bytes could produce, and in the ZSTD case behind a frame that
    # states no content size to compare with
    patched("bad_ratio_lz4", p("lz4_stream"), claim(value=2**29))

    def ratio_nofcs(msgs):
        for m in msgs:
            if m.htype == 3:
                _, off, _ = m.buffers()[-1]
                struct.pack_into("<q", m.body, off, 2**29)
                return
        raise SystemExit("no record batch to patch")

    msgs = read_messages(open(p("zstd_nofcs"), "rb").read())
    ratio_nofcs(msgs)
    write_messages(p("bad_ratio_zstd"), msgs)
    emit("bad_ratio_zstd", p("bad_ratio_zstd"), "rid bigint, z bigint", malformed=True)

    def trunc(msgs):
        m, base, off, ln = first_compressed(msgs)
        struct.pack_into("<q", m.meta, base + 8, 8 + (ln - 8) // 2)

    patched("bad_trunc_lz4", p("lz4_stream"), trunc)
    patched("bad_trunc_zstd", p("zstd_stream"), trunc)

    def short(msgs):
        m, base, off, ln = first_compressed(msgs)
        struct.pack_into("<q", m.meta, base + 8, 5)

    patched("bad_short", p("lz4_stream"), short)

    def codec9(msgs):
        for m in msgs:
            if m.codec_pos:
                m.meta[m.codec_pos] = 9
                return
        raise SystemExit("no codec byte to patch")

    patched("bad_codec", p("zstd_stream"), codec9)

    def dict_unknown(msgs):
        for m in msgs:
            if m.htype == 2 and m.dict_id_pos and m.dict_id > 0:
                struct.pack_into("<q", m.meta, m.dict_id_pos, 77)
                return
        raise SystemExit("no dictionary id to patch")

    patched("bad_dict_id", p("dict_stream"), dict_unknown)

    # a dictionary-compressed DictionaryBatch whose claimed length is wrong
    def dict_claim(msgs):
        m, _, off, _ = first_compressed(msgs, htype=2)
        struct.pack_into("<q", m.body, off, _i64(m.body, off) + 3)

    patched("bad_dict_claim", p("dict_zstd"), dict_claim)

    # -- a buffer that claims more than its field can use (#2340 review): each
    # claim is within the 1 GB limit and within what its ZSTD frame of RLE
    # blocks can expand to, so only the field's own need bounds it
    def overclaim(name, batch, cols, which, size, htype=3, codec="zstd", ext=".arrows"):
        path = p(name, ext)
        (write_file if ext == ".arrow" else write_stream)(path, batch.schema, [batch], compression=codec)
        original = open(path, "rb").read()
        msgs = read_messages(original)
        hit = False
        for m in msgs:
            if m.htype != htype:
                continue
            chunks = [bytes(m.body[off:off + ln]) for _, off, ln in m.buffers()]
            for k in (range(len(chunks)) if which is None else [which]):
                frame = (zstd_rle_frames(1, size) if codec == "zstd"
                         else pa.compress(b"\x01" * size, codec="lz4", asbytes=True))
                chunks[k] = struct.pack("<q", size) + frame
            relay(m, chunks)
            hit = True
            break
        if not hit:
            raise SystemExit("no message to patch for " + name)
        if ext == ".arrow":
            write_file_messages(path, msgs, original)
        else:
            write_messages(path, msgs)
        emit(name, path, cols, malformed=True)

    four = pa.array(range(4), pa.int64())
    overclaim("over_int64", pa.record_batch({"rid": four, "x": four}),
              "rid bigint, x bigint", 3, 2**28)
    overclaim("over_wide", pa.record_batch({("c%d" % i if i else "rid"): four for i in range(8)}),
              "rid bigint, " + ", ".join("c%d bigint" % i for i in range(1, 8)), None, 2**28)
    overclaim("over_utf8", pa.record_batch({"rid": four, "s": pa.array(["a", "bb", "ccc", "dddd"])}),
              "rid bigint, s text", 4, 2**28)
    overclaim("over_list", pa.record_batch({"rid": four, "l": pa.array([[1], [2], [3], [4]], pa.list_(pa.int64()))}),
              "rid bigint, l bigint[]", 5, 2**28)
    overclaim("over_dict", pa.record_batch({"rid": four, "s": pa.DictionaryArray.from_arrays(
        pa.array([0, 1, 0, 1], pa.int32()), pa.array(["a", "bb"]))}),
              "rid bigint, s text", 2, 2**28, htype=2)
    # The bound is the codec's business no more than the field's: LZ4_FRAME, the
    # codec pyarrow.feather writes by default, gets the same over-claims. A 1 MiB
    # run of one byte is a frame of about 4 KB, inside the 256x LZ4 ratio bound,
    # so only the field's need refuses it.
    overclaim("over_lz4_int64", pa.record_batch({"rid": four, "x": four}),
              "rid bigint, x bigint", 3, 2**20, codec="lz4")
    overclaim("over_lz4_wide", pa.record_batch({("c%d" % i if i else "rid"): four for i in range(8)}),
              "rid bigint, " + ", ".join("c%d bigint" % i for i in range(1, 8)), None, 2**20, codec="lz4")
    # The same over-claim in the IPC file format (#2121), whose footer only
    # indexes the stream it wraps: ZSTD and LZ4_FRAME, a 4-row int64 column.
    overclaim("over_file_zstd", pa.record_batch({"rid": four, "x": four}),
              "rid bigint, x bigint", 3, 2**28, ext=".arrow")
    overclaim("over_file_lz4", pa.record_batch({"rid": four, "x": four}),
              "rid bigint, x bigint", 3, 2**20, codec="lz4", ext=".arrow")

    # -- a writer that pads every buffer to a multiple of 64 bytes, as Arrow's
    # own allocators round, and states the padded length as the uncompressed one
    pb = pa.record_batch({"rid": pa.array(range(5), pa.int64()),
                          "v": pa.array([1, None, 3, 4, None], pa.int32()),
                          "s": pa.array(["a", None, "ccc", "", "eeeee"]),
                          "l": pa.array([[1], None, [2, 3], [], [4]], pa.list_(pa.int64()))})
    # The second batch has no rows, and every buffer of it, absent ones too,
    # becomes 64 bytes.
    write_stream(p("padded64"), pb.schema, [pb, pb.slice(0, 0)], compression="zstd")
    msgs = read_messages(open(p("padded64"), "rb").read())
    nb = 0
    for m in msgs:
        if m.htype != 3:
            continue
        chunks = []
        for _, off, ln in m.buffers():
            chunk = bytes(m.body[off:off + ln])
            if ln >= 8 and _i64(chunk, 0) > 0:
                raw = pa.decompress(chunk[8:], decompressed_size=_i64(chunk, 0),
                                    codec="zstd", asbytes=True)
            elif nb == 1:
                raw = b""
            else:
                chunks.append(chunk)
                continue
            raw += bytes((-len(raw)) % 64 if raw else 64)
            chunks.append(struct.pack("<q", len(raw)) + pa.compress(raw, codec="zstd", asbytes=True))
        relay(m, chunks)
        nb += 1
    write_messages(p("padded64"), msgs)
    emit("padded64", p("padded64"), "rid bigint, v int, s text, l bigint[]")

    # -- a buffer that no field reads, appended to a batch's buffer list and
    # claiming 2^28 bytes: the import must not decompress it. pyarrow writes no
    # such file, so the oracle is the batch as pyarrow wrote it, before the patch
    xb = pa.record_batch({"rid": four, "x": four})
    write_stream(p("extra_buffer"), xb.schema, [xb], compression="zstd")
    msgs = read_messages(open(p("extra_buffer"), "rb").read())
    for m in msgs:
        if m.htype == 3:
            add_buffer(m, struct.pack("<q", 2**28) + zstd_rle_frames(1, 2**28))
            break
    write_messages(p("extra_buffer"), msgs)
    print("\t".join(["extra_buffer", p("extra_buffer"), "rid bigint, x bigint", "4",
                     table_md5(pa.Table.from_batches([xb])),
                     facts_of(p("extra_buffer")) + " buffers=%d" % len(
                         [m for m in msgs if m.htype == 3][0].buffers())]))

    # index out of range: one past the dictionary, and a negative int8
    b = index_batch(pa.int32(), 5, [0, 1, 5, 2], safe=False)
    write_stream(p("bad_index_past"), b.schema, [b])
    emit("bad_index_past", p("bad_index_past"), "rid bigint, s text", malformed=True)
    b = index_batch(pa.int8(), 256, [0, -1, 2], safe=False)
    write_stream(p("bad_index_neg"), b.schema, [b])
    emit("bad_index_neg", p("bad_index_neg"), "rid bigint, s text", malformed=True)


if __name__ == "__main__":
    main()
