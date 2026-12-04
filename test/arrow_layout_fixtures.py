#!/usr/bin/env python3
#
# Fixtures for pgcolumnar.import_arrow's reads of the large, view and run-end
# encoded Arrow layouts (#2119), shared by test/arrow_import_layouts.sh and its
# pytest twin.
#
# Every layout file comes with a baseline: the same values in the matching
# 32-bit layout (string for large_string and string_view, binary for
# large_binary and binary_view, list for large_list, the plain value array for
# a run-end encoded one). The harnesses import both and compare the md5 of the
# two tables, so a layout is read right exactly when it stores what its
# baseline stores. Each baseline is also hashed here, from pyarrow's own
# reading, so a premise can show the baselines themselves import right.
#
# pyarrow writes every well-formed file, the string_view buffers of one of them
# laid out by hand (views out of order, several buffers, an offset inside a
# buffer). The malformed files are pyarrow's output patched in place with the
# FlatBuffers reader of test/arrow_codec_fixtures.py: a 64-bit offset past its
# buffer or decreasing, a view that names a buffer out of range, reads past a
# buffer, has a negative length or a wrong prefix, an inline view whose length
# is raised past 12, a negative variadic buffer count, and run ends that are
# not strictly increasing, start at 0 or below, end below the array's length,
# outnumber their buffer, or belong to an array longer than its batch.
#
# Usage:  python3 test/arrow_layout_fixtures.py OUTDIR
# Prints one tab-separated line per fixture:
#   name  path  coldef  rows  md5  facts
# rows and md5 are pyarrow's reading of the file ("-" for a malformed one).
# facts is a space-separated list of key=value pairs read from the written
# file: its format, its record batches, the variadic buffer counts of its
# first batch, the Arrow type of each column, and for a layout file the
# baseline it is compared with (base=NAME).
#
import hashlib
import os
import struct
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc

from arrow_codec_fixtures import (_field, _i64, _ind, _u32, read_messages,
                                  relay, write_messages, zstd_rle_frames)
import struct

# the composite type the struct fixtures load into; each harness creates it
PAIR_TYPE = "ail_pair"
PAIR_DDL = "CREATE TYPE ail_pair AS (x int, y text)"


# ---- rendering, the oracle: PostgreSQL's text output of each value -----------
def _quote_array_elem(s):
    if s == "" or s.upper() == "NULL" or any(c in s for c in '{},"\\ \t\n\r\v\f'):
        return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return s


def _quote_record_field(s):
    if s == "" or any(c in s for c in '(),"\\ \t\n\r\v\f'):
        return '"' + s.replace("\\", "\\\\").replace('"', '""') + '"'
    return s


def render(v):
    if v is None:
        return "\\N"
    if isinstance(v, bytes):
        return "\\x" + v.hex()
    if isinstance(v, list):
        return "{" + ",".join("NULL" if e is None else _quote_array_elem(render(e))
                              for e in v) + "}"
    if isinstance(v, dict):
        return "(" + ",".join("" if e is None else _quote_record_field(render(e))
                              for e in v.values()) + ")"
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
def write(path, batches, fmt="stream", compression=None):
    opener = ipc.new_file if fmt == "file" else ipc.new_stream
    opts = ipc.IpcWriteOptions(compression=compression)
    with opener(pa.OSFile(path, "wb"), batches[0].schema, options=opts) as w:
        for b in batches:
            w.write_batch(b)
    os.chmod(path, 0o644)


def variadic_counts(m):
    """-> the variadicBufferCounts of a RecordBatch message, or []"""
    p = _field(m.meta, m.rb, 4)
    if not p:
        return []
    vec = _ind(m.meta, p)
    return [_i64(m.meta, vec + 4 + 8 * k) for k in range(_u32(m.meta, vec))]


def facts_of(path, base=None):
    data = open(path, "rb").read()
    msgs = read_messages(data)
    rbs = [m for m in msgs if m.htype == 3]
    var = variadic_counts(rbs[0]) if rbs else []
    t = read_back(path)
    f = ["format=%s" % ("file" if data[:6] == b"ARROW1" else "stream"),
         "batches=%d" % len(rbs),
         "variadic=%s" % (",".join(str(v) for v in var) if var else "none"),
         "codec=%s" % ({0: "LZ4_FRAME", 1: "ZSTD"}.get(rbs[0].codec, "none") if rbs and getattr(rbs[0], "codec", None) is not None else "none")]
    for fld in t.schema:
        f.append("type.%s=%s" % (fld.name, str(fld.type).replace(" ", "")))
    if base is not None:
        f.append("base=%s" % base)
    return " ".join(f)


def emit(name, path, cols, base=None, malformed=False):
    if malformed:
        rows, md5 = "-", "-"
        facts = "format=stream malformed=1"
    else:
        t = read_back(path)
        rows, md5 = str(t.num_rows), table_md5(t)
        facts = facts_of(path, base)
    print("\t".join([name, path, cols, rows, md5, facts]))


# ---- the values ---------------------------------------------------------------
NB = 3          # record batches per well-formed file
N = 500         # rows per batch


def long_value(i):
    """an out-of-line value of about 660 bytes, so one batch's long values fill
    more than one 32 KiB view buffer"""
    return ("value %05d " % i) * 60


def text_at(i):
    """NULL, empty, short, exactly 12 bytes, 13 bytes, multibyte, quoting
    characters and long values, in a cycle of 9"""
    k = i % 9
    return [None, "", "hi", "exactly12chr", "thirteen-chr!", "ünïcödé",
            'a,b {c} "d" \\e', long_value(i), "there %d" % i][k]


def bin_at(i):
    k = i % 7
    return [b"\x00\xff\x10", None, b"", b"hi", b"exactly12chr",
            b"thirteen-byte", long_value(i).encode() + b"\x00"][k]


def strings_batches(stype, btype):
    out = []
    for k in range(NB):
        rid = list(range(k * N, (k + 1) * N))
        out.append(pa.record_batch({
            "rid": pa.array(rid, pa.int64()),
            "s": pa.array([text_at(i) for i in rid], stype),
            "b": pa.array([bin_at(i) for i in rid], btype),
        }))
    return out


STRINGS_COLS = "rid bigint, s text, b bytea"


def list_at(i):
    k = i % 5
    return [None, [], [i, None, i + 1], [i], list(range(i % 13))][k]


def tlist_at(i):
    k = i % 6
    return [[text_at(i), text_at(i + 1)], None, [], [None, "x"],
            [long_value(i), "", text_at(i + 3)], [text_at(i + 7)]][k]


def lists_batches(atype, ttype, utype):
    out = []
    for k in range(NB):
        rid = list(range(k * N, (k + 1) * N))
        out.append(pa.record_batch({
            "rid": pa.array(rid, pa.int64()),
            "a": pa.array([list_at(i) for i in rid], atype),
            "t": pa.array([tlist_at(i) for i in rid], ttype),
            "u": pa.array([tlist_at(i + 2) for i in rid], utype),
        }))
    return out


LISTS_COLS = "rid bigint, a int[], t text[], u text[]"

RUNS = [1, 2, 5, 17, 3, 40, 1, 1, 9]


def runs_of(values, base):
    """-> the values expanded into runs of the lengths in RUNS, N in all"""
    out = []
    k = 0
    while len(out) < N:
        out.extend([values[(base + k) % len(values)]] * RUNS[(base + k) % len(RUNS)])
        k += 1
    return out[:N]


I32 = [7, None, -3, 2**31 - 1, 0, 42]
TXT = ["run", None, "", "a longer run value", "ünï"]
I64 = [2**40, -2**62, None, 5, 6]


def ree_batches(encoded):
    out = []
    for k in range(NB):
        rid = list(range(k * N, (k + 1) * N))
        r16 = pa.array(runs_of(I32, k), pa.int32())
        r32 = pa.array(runs_of(TXT, k + 1), pa.string())
        r64 = pa.array(runs_of(I64, k + 2), pa.int64())
        if encoded:
            r16 = pc.run_end_encode(r16, run_end_type=pa.int16())
            r32 = pc.run_end_encode(r32, run_end_type=pa.int32())
            r64 = pc.run_end_encode(r64, run_end_type=pa.int64())
        out.append(pa.record_batch({"rid": pa.array(rid, pa.int64()),
                                    "r16": r16, "r32": r32, "r64": r64}))
    return out


REE_COLS = "rid bigint, r16 int, r32 text, r64 bigint"


def ree_struct_batches(encoded):
    out = []
    for k in range(NB):
        rid = list(range(k * N, (k + 1) * N))
        x = pa.array(runs_of(I32, k + 3), pa.int32())
        y = pa.array(runs_of(TXT, k + 4), pa.string())
        if encoded:
            x = pc.run_end_encode(x, run_end_type=pa.int32())
            y = pc.run_end_encode(y, run_end_type=pa.int16())
        mask = pa.array([i % 10 == 4 for i in rid])
        p = pa.StructArray.from_arrays([x, y], ["x", "y"], mask=mask)
        out.append(pa.record_batch({"rid": pa.array(rid, pa.int64()), "p": p}))
    return out


PAIR_COLS = "rid bigint, p " + PAIR_TYPE


# ---- views laid out by hand ---------------------------------------------------
HAND = ["inline", "out-of-line value one", None, "", "exactly12chr",
        "thirteen-chr!", "a value in the third buffer", "out-of-line value one",
        "second buffer, offset 0 here", "inline2"]


def hand_views():
    """A string_view array over three data buffers that pyarrow did not lay
    out: the views point into them out of order, at offsets inside a buffer,
    and two rows share bytes."""
    bufs = [bytearray(b"PAD-"), bytearray(), bytearray(b"0123456789")]
    views = bytearray()
    where = {"out-of-line value one": 0, "second buffer, offset 0 here": 1,
             "a value in the third buffer": 2, "thirteen-chr!": 1}
    placed = {}
    for s in HAND:
        if s is None:
            views += bytes(16)
            continue
        b = s.encode()
        if len(b) <= 12:
            views += struct.pack("<i", len(b)) + b + bytes(12 - len(b))
            continue
        if s not in placed:
            k = where[s]
            placed[s] = (k, len(bufs[k]))
            bufs[k] += b
        k, off = placed[s]
        views += struct.pack("<i", len(b)) + b[:4] + struct.pack("<ii", k, off)
    valid = 0
    for r, s in enumerate(HAND):
        if s is not None:
            valid |= 1 << r
    vbuf = pa.py_buffer(struct.pack("<H", valid))
    arr = pa.Array.from_buffers(pa.string_view(), len(HAND),
                                [vbuf, pa.py_buffer(bytes(views))] +
                                [pa.py_buffer(bytes(b)) for b in bufs],
                                null_count=HAND.count(None))
    arr.validate(full=True)
    return arr


# ---- patching -----------------------------------------------------------------
def nodes(m):
    """-> [(position of the FieldNode struct in the metadata, length, nulls)]"""
    p = _field(m.meta, m.rb, 1)
    vec = _ind(m.meta, p)
    return [(vec + 4 + 16 * k, _i64(m.meta, vec + 4 + 16 * k), _i64(m.meta, vec + 12 + 16 * k))
            for k in range(_u32(m.meta, vec))]


def first_batch(msgs):
    for m in msgs:
        if m.htype == 3:
            return m
    raise SystemExit("no record batch to patch")


def put(m, buf, at, fmt, value):
    """write value (struct format fmt) at byte `at` of buffer `buf` of the body"""
    _, off, _ = m.buffers()[buf]
    struct.pack_into(fmt, m.body, off + at, value)


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)

    def p(name, ext=".arrows"):
        return os.path.join(out, name + ext)

    # -- strings and binaries: the 32-bit baseline, large, views; stream and file
    write(p("strings"), strings_batches(pa.string(), pa.binary()))
    emit("strings", p("strings"), STRINGS_COLS)
    write(p("large_strings"), strings_batches(pa.large_string(), pa.large_binary()))
    emit("large_strings", p("large_strings"), STRINGS_COLS, base="strings")
    write(p("large_strings_file", ".arrow"),
          strings_batches(pa.large_string(), pa.large_binary()), "file")
    emit("large_strings_file", p("large_strings_file", ".arrow"), STRINGS_COLS, base="strings")
    write(p("views"), strings_batches(pa.string_view(), pa.binary_view()))
    emit("views", p("views"), STRINGS_COLS, base="strings")
    write(p("views_file", ".arrow"),
          strings_batches(pa.string_view(), pa.binary_view()), "file")
    emit("views_file", p("views_file", ".arrow"), STRINGS_COLS, base="strings")

    # -- string_view buffers laid out by hand, and their baseline
    rid = pa.array(range(len(HAND)), pa.int64())
    write(p("hand_strings"), [pa.record_batch({"rid": rid, "s": pa.array(HAND, pa.string())})])
    emit("hand_strings", p("hand_strings"), "rid bigint, s text")
    write(p("hand_views"), [pa.record_batch({"rid": rid, "s": hand_views()})])
    emit("hand_views", p("hand_views"), "rid bigint, s text", base="hand_strings")

    # -- lists: list<int32>, list<string> baseline; large_list<int32>,
    # list<large_string>, large_list<string_view>
    write(p("lists"), lists_batches(pa.list_(pa.int32()), pa.list_(pa.string()),
                                    pa.list_(pa.string())))
    emit("lists", p("lists"), LISTS_COLS)
    ll = lists_batches(pa.large_list(pa.int32()), pa.list_(pa.large_string()),
                       pa.large_list(pa.string_view()))
    write(p("large_lists"), ll)
    emit("large_lists", p("large_lists"), LISTS_COLS, base="lists")
    write(p("large_lists_file", ".arrow"), ll, "file")
    emit("large_lists_file", p("large_lists_file", ".arrow"), LISTS_COLS, base="lists")

    # -- run-end encoded: int16, int32 and int64 run ends; values with NULLs
    write(p("ree_plain"), ree_batches(False))
    emit("ree_plain", p("ree_plain"), REE_COLS)
    write(p("ree"), ree_batches(True))
    emit("ree", p("ree"), REE_COLS, base="ree_plain")
    write(p("ree_file", ".arrow"), ree_batches(True), "file")
    emit("ree_file", p("ree_file", ".arrow"), REE_COLS, base="ree_plain")
    write(p("pair_plain"), ree_struct_batches(False))
    emit("pair_plain", p("pair_plain"), PAIR_COLS)
    write(p("ree_struct"), ree_struct_batches(True))
    emit("ree_struct", p("ree_struct"), PAIR_COLS, base="pair_plain")

    # -- the same layouts with a compressed body (#2342 after #2340's field
    # bound): ZSTD and LZ4_FRAME, each against its 32-bit baseline
    for codec, tag in (("zstd", "zstd"), ("lz4", "lz4")):
        write(p("large_strings_" + tag), strings_batches(pa.large_string(), pa.large_binary()),
              compression=codec)
        emit("large_strings_" + tag, p("large_strings_" + tag), STRINGS_COLS, base="strings")
        write(p("views_" + tag), strings_batches(pa.string_view(), pa.binary_view()), compression=codec)
        emit("views_" + tag, p("views_" + tag), STRINGS_COLS, base="strings")
        write(p("large_lists_" + tag), ll, compression=codec)
        emit("large_lists_" + tag, p("large_lists_" + tag), LISTS_COLS, base="lists")
        write(p("ree_" + tag), ree_batches(True), compression=codec)
        emit("ree_" + tag, p("ree_" + tag), REE_COLS, base="ree_plain")

    # -- the issue's two examples
    write(p("spec_large_string"), [pa.record_batch({
        "rid": pa.array([0, 1], pa.int64()),
        "s": pa.array(["hi", "there"], pa.large_string())})])
    emit("spec_large_string", p("spec_large_string"), "rid bigint, s text")
    write(p("spec_ree"), [pa.record_batch({
        "rid": pa.array([0, 1, 2], pa.int64()),
        "r": pc.run_end_encode(pa.array([1, 1, 2], pa.int32()))})])
    emit("spec_ree", p("spec_ree"), "rid bigint, r int")

    # -- a compressed buffer that claims more than its field reads (#2342, after
    # #2340's field bound): one 4-row batch per layout, one buffer replaced by a
    # frame of one repeated byte. Under ZSTD it claims 2^28 bytes, under
    # LZ4_FRAME 2^20, each within its codec's ratio bound, so only what the
    # field reads can refuse it. Buffers: rid validity 0, rid data 1, then:
    #   large_string     validity 2, int64 offsets 3, data 4         (data, 4)
    #   string_view      validity 2, views 3, variadic data 4        (variadic, 4)
    #   large_list<int>  validity 2, int64 offsets 3, child 4, 5     (elements, 5)
    #   ree<int32,int32> run ends 2, 3; values validity 4, data 5    (values, 5)
    rid4c = pa.array(range(4), pa.int64())
    over_src = {
        "large": (pa.record_batch({"rid": rid4c, "s": pa.array(
            ["hi", "exactly12chr", "an out-of-line value", "there"], pa.large_string())}),
            "rid bigint, s text", 4),
        "view": (pa.record_batch({"rid": rid4c, "s": pa.array(
            ["hi", "exactly12chr", "an out-of-line value", "there"], pa.string_view())}),
            "rid bigint, s text", 4),
        "large_list": (pa.record_batch({"rid": rid4c, "a": pa.array(
            [[1], [2, 3], [], [4]], pa.large_list(pa.int32()))}), "rid bigint, a int[]", 5),
        "ree": (pa.record_batch({"rid": rid4c, "r": pc.run_end_encode(
            pa.array([1, 1, 2, 2], pa.int32()))}), "rid bigint, r int", 5),
    }
    for layout, (batch, cols, which) in over_src.items():
        for codec, size in (("zstd", 2**28), ("lz4", 2**20)):
            name = "over_%s_%s" % (layout, codec)
            write(p(name), [batch], compression=codec)
            msgs = read_messages(open(p(name), "rb").read())
            m = first_batch(msgs)
            chunks = [bytes(m.body[off:off + ln]) for _, off, ln in m.buffers()]
            frame = (zstd_rle_frames(1, size) if codec == "zstd"
                     else pa.compress(b"\x01" * size, codec="lz4", asbytes=True))
            chunks[which] = struct.pack("<q", size) + frame
            relay(m, chunks)
            write_messages(p(name), msgs)
            emit(name, p(name), cols, malformed=True)

    # -- layouts still not read
    for name, t in (("list_view", pa.list_view(pa.int32())),
                    ("large_list_view", pa.large_list_view(pa.int32()))):
        write(p(name), [pa.record_batch({
            "rid": pa.array([0, 1], pa.int64()),
            "a": pa.array([[1, 2], [3]], t)})])
        emit(name, p(name), "rid bigint, a int[]")

    # ---- malformed ----
    def patched(name, src, cols, fn):
        msgs = read_messages(open(src, "rb").read())
        fn(first_batch(msgs))
        write_messages(p(name), msgs)
        emit(name, p(name), cols, malformed=True)

    # one small batch of each layout to patch: rid, then the column. Buffers:
    # rid validity 0, rid data 1, then the column's own.
    small = ["hi", "exactly12chr", "an out-of-line value", "there"]
    rid4 = pa.array(range(4), pa.int64())
    write(p("src_large"), [pa.record_batch({"rid": rid4, "s": pa.array(small, pa.large_string())})])
    write(p("src_large_list"), [pa.record_batch({
        "rid": rid4, "a": pa.array([[1], [2, 3], [], [4]], pa.large_list(pa.int32()))})])
    write(p("src_view"), [pa.record_batch({"rid": rid4, "s": pa.array(small, pa.string_view())})])
    write(p("src_ree"), [pa.record_batch({
        "rid": pa.array(range(6), pa.int64()),
        "r": pc.run_end_encode(pa.array([1, 1, 2, 3, 3, 3], pa.int32()),
                               run_end_type=pa.int16())})])

    # large_string: buffers 2 validity, 3 int64 offsets, 4 data
    patched("bad_large_past", p("src_large"), "rid bigint, s text",
            lambda m: put(m, 3, 4 * 8, "<q", 2**40))
    patched("bad_large_decreasing", p("src_large"), "rid bigint, s text",
            lambda m: put(m, 3, 2 * 8, "<q", 1))
    # large_list<int32>: 2 validity, 3 int64 offsets, 4 child validity, 5 child data
    patched("bad_large_list_past", p("src_large_list"), "rid bigint, a int[]",
            lambda m: put(m, 3, 4 * 8, "<q", 2**62))
    # string_view: 2 validity, 3 views, 4 the one variadic buffer. Row 2 is
    # the out-of-line value; row 1 is inline at exactly 12 bytes.
    patched("bad_view_index", p("src_view"), "rid bigint, s text",
            lambda m: put(m, 3, 2 * 16 + 8, "<i", 5))
    patched("bad_view_past", p("src_view"), "rid bigint, s text",
            lambda m: put(m, 3, 2 * 16 + 12, "<i", 0x7ff00000))
    patched("bad_view_inline13", p("src_view"), "rid bigint, s text",
            lambda m: put(m, 3, 1 * 16, "<i", 13))
    patched("bad_view_negative", p("src_view"), "rid bigint, s text",
            lambda m: put(m, 3, 2 * 16, "<i", -1))
    patched("bad_view_prefix", p("src_view"), "rid bigint, s text",
            lambda m: put(m, 3, 2 * 16 + 4, "<4s", b"AN o"))

    def neg_variadic(m):
        pv = _field(m.meta, m.rb, 4)
        struct.pack_into("<q", m.meta, _ind(m.meta, pv) + 4, -1)

    patched("bad_view_count", p("src_view"), "rid bigint, s text", neg_variadic)
    # REE<int16, int32> over 6 rows, runs end at 2, 3, 6. Nodes: 0 rid, 1 the
    # REE, 2 run ends, 3 values; buffers 2/3 run ends, 4/5 values.
    patched("bad_ree_repeat", p("src_ree"), "rid bigint, r int",
            lambda m: put(m, 3, 1 * 2, "<h", 2))
    patched("bad_ree_short", p("src_ree"), "rid bigint, r int",
            lambda m: put(m, 3, 2 * 2, "<h", 5))
    patched("bad_ree_zero", p("src_ree"), "rid bigint, r int",
            lambda m: put(m, 3, 0, "<h", 0))
    patched("bad_ree_negative", p("src_ree"), "rid bigint, r int",
            lambda m: put(m, 3, 0, "<h", -5))

    def node_len(k, v):
        def fn(m):
            struct.pack_into("<q", m.meta, nodes(m)[k][0], v)
        return fn

    patched("bad_ree_runs", p("src_ree"), "rid bigint, r int", node_len(2, 2**40))
    patched("bad_ree_length", p("src_ree"), "rid bigint, r int", node_len(1, 2**40))
    for n in ("src_large", "src_large_list", "src_view", "src_ree"):
        os.unlink(p(n))


if __name__ == "__main__":
    main()
