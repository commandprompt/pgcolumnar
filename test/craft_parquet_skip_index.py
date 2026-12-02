#!/usr/bin/env python3
#
# Fixtures for the Parquet reader's skipping by string statistics, split-block
# bloom filters and the page index (#2120). Used by test/parquet_skip_index.sh
# and by its pytest twin, test/pytest/test_parquet_skip_index.py.
#
# pyarrow 23.0.1 writes the page index (write_page_index=True) but cannot write
# a bloom filter: write_table and ParquetWriter take no such option. This script
# adds the filters itself, to the Parquet specification (BloomFilter.md): one
# split-block filter per column chunk, the xxHash64 (seed 0) of each value's
# PLAIN encoding, 256-bit blocks of eight 32-bit words, block index
# ((hash >> 32) * nblocks) >> 32, and in each word the bit (key * SALT[i]) >> 27
# of the hash's low 32 bits. The filter and its BloomFilterHeader go between the
# last row group and the footer, and the footer's ColumnMetaData gets
# bloom_filter_offset (14) and bloom_filter_length (15).
#
# A hand-written writer and a hand-written reader can agree on a wrong hash or a
# wrong block layout. So the suites cross-check these filters with DuckDB's own
# reader (parquet_bloom_probe) wherever DuckDB is installed, and read a file
# DuckDB itself wrote with bloom filters. The xxHash64 below is also checked
# against the published test vectors before any filter is built.
#
# The malformed files below each break one index structurally: an offset past
# the end of the file or before its start, a filter size that is not a whole
# number of blocks, a header of the wrong algorithm, page offsets that are
# shifted, nonsense row indexes, a truncated column index. A reader must either
# read them as if they had no index or refuse the file with XX001.
#
# Usage:  python3 test/craft_parquet_skip_index.py OUTDIR
# Prints one line "key=value ..." of facts the suites assert as premises.
import datetime as dt
import random
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

# ---- xxHash64 ---------------------------------------------------------------
M64 = (1 << 64) - 1
P1 = 11400714785074694791
P2 = 14029467366897019727
P3 = 1609587929392839161
P4 = 9650029242287828579
P5 = 2870177450012600261


def _rotl(x, r):
    return ((x << r) | (x >> (64 - r))) & M64


def _round(acc, lane):
    acc = (acc + lane * P2) & M64
    acc = _rotl(acc, 31)
    return (acc * P1) & M64


def _merge(acc, val):
    acc ^= _round(0, val)
    return (acc * P1 + P4) & M64


def xxh64(data, seed=0):
    n = len(data)
    i = 0
    if n >= 32:
        v1 = (seed + P1 + P2) & M64
        v2 = (seed + P2) & M64
        v3 = seed & M64
        v4 = (seed - P1) & M64
        while i + 32 <= n:
            a, b, c, d = struct.unpack_from("<QQQQ", data, i)
            v1, v2, v3, v4 = _round(v1, a), _round(v2, b), _round(v3, c), _round(v4, d)
            i += 32
        h = (_rotl(v1, 1) + _rotl(v2, 7) + _rotl(v3, 12) + _rotl(v4, 18)) & M64
        for v in (v1, v2, v3, v4):
            h = _merge(h, v)
    else:
        h = (seed + P5) & M64
    h = (h + n) & M64
    while i + 8 <= n:
        (k,) = struct.unpack_from("<Q", data, i)
        h ^= _round(0, k)
        h = (_rotl(h, 27) * P1 + P4) & M64
        i += 8
    if i + 4 <= n:
        (k,) = struct.unpack_from("<I", data, i)
        h ^= (k * P1) & M64
        h = (_rotl(h, 23) * P2 + P3) & M64
        i += 4
    while i < n:
        h ^= (data[i] * P5) & M64
        h = (_rotl(h, 11) * P1) & M64
        i += 1
    h ^= h >> 33
    h = (h * P2) & M64
    h ^= h >> 29
    h = (h * P3) & M64
    h ^= h >> 32
    return h


# the published vectors (xxHash's own sanity test, seed 0)
assert xxh64(b"") == 0xEF46DB3751D8E999
assert xxh64(b"a") == 0xD24EC4F1A98C6E5B
assert xxh64(b"abc") == 0x44BC2CF5AD770999
assert xxh64(b"Nobody inspects the spammish repetition") == 0xFBCEA83C8A378BF1

# ---- split-block bloom filter -------------------------------------------------
SALT = (0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d,
        0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31)


def sbbf_build(hashes, nbytes):
    nblocks = nbytes // 32
    words = [0] * (nblocks * 8)
    for h in hashes:
        b = ((h >> 32) * nblocks) >> 32
        key = h & 0xFFFFFFFF
        for i in range(8):
            words[b * 8 + i] |= 1 << (((key * SALT[i]) & 0xFFFFFFFF) >> 27)
    return struct.pack("<%dI" % len(words), *words)


def sbbf_has(bits, h):
    nblocks = len(bits) // 32
    b = ((h >> 32) * nblocks) >> 32
    key = h & 0xFFFFFFFF
    for i in range(8):
        (w,) = struct.unpack_from("<I", bits, (b * 8 + i) * 4)
        if not w & (1 << (((key * SALT[i]) & 0xFFFFFFFF) >> 27)):
            return False
    return True


EPOCH = dt.date(1970, 1, 1)


def plain(v, t):
    """The PLAIN encoding of one value, as the bloom filter hashes it."""
    if pa.types.is_int32(t):
        return struct.pack("<i", v)
    if pa.types.is_int64(t):
        return struct.pack("<q", v)
    if pa.types.is_date32(t):
        return struct.pack("<i", (v - EPOCH).days)
    if pa.types.is_timestamp(t):
        return struct.pack("<q", v)       # raw integer, read with .value below
    if pa.types.is_string(t):
        return v.encode("utf-8")
    if pa.types.is_binary(t):
        return bytes(v)
    raise ValueError(t)


def plain_hash_of(v, t):
    return xxh64(plain(v, t))


# ---- Thrift compact protocol: a lossless decode and re-encode ---------------
# A struct is a list of [field id, compact type, value]; a list is (elem type,
# [values]). Bool fields keep their value in the type nibble (1 true, 2 false).
class Dec:
    def __init__(self, buf, pos=0):
        self.b = buf
        self.p = pos

    def varint(self):
        out = shift = 0
        while True:
            c = self.b[self.p]
            self.p += 1
            out |= (c & 0x7F) << shift
            if not c & 0x80:
                return out
            shift += 7

    def zz(self):
        u = self.varint()
        return (u >> 1) ^ -(u & 1)

    def value(self, t, in_list=False):
        if t in (1, 2):
            if in_list:
                c = self.b[self.p]
                self.p += 1
                return c == 1
            return t == 1
        if t == 3:
            c = self.b[self.p]
            self.p += 1
            return c
        if t in (4, 5, 6):
            return self.zz()
        if t == 7:
            v = self.b[self.p:self.p + 8]
            self.p += 8
            return v
        if t == 8:
            n = self.varint()
            v = bytes(self.b[self.p:self.p + n])
            self.p += n
            return v
        if t in (9, 10):
            c = self.b[self.p]
            self.p += 1
            n, et = c >> 4, c & 0x0F
            if n == 15:
                n = self.varint()
            return (et, [self.value(et, True) for _ in range(n)])
        if t == 12:
            return self.struct()
        raise ValueError("type %d" % t)

    def struct(self):
        out, last = [], 0
        while True:
            c = self.b[self.p]
            self.p += 1
            if c == 0:
                return out
            t, d = c & 0x0F, c >> 4
            fid = last + d if d else self.zz()
            last = fid
            out.append([fid, t, self.value(t)])


def e_varint(n):
    out = bytearray()
    while True:
        if n < 0x80:
            out.append(n)
            return bytes(out)
        out.append((n & 0x7F) | 0x80)
        n >>= 7


def e_zz(n):
    return e_varint(((n << 1) ^ (n >> 63)) & M64)


def e_value(t, v, in_list=False):
    if t in (1, 2):
        return bytes([1 if v else 2]) if in_list else b""
    if t == 3:
        return bytes([v])
    if t in (4, 5, 6):
        return e_zz(v)
    if t == 7:
        return bytes(v)
    if t == 8:
        return e_varint(len(v)) + bytes(v)
    if t in (9, 10):
        et, items = v
        hdr = bytes([(len(items) << 4) | et]) if len(items) < 15 \
            else bytes([0xF0 | et]) + e_varint(len(items))
        return hdr + b"".join(e_value(et, x, True) for x in items)
    if t == 12:
        return e_struct(v)
    raise ValueError("type %d" % t)


def e_struct(fields):
    out, last = bytearray(), 0
    for fid, t, v in sorted(fields, key=lambda f: f[0]):
        if t in (1, 2):
            t = 1 if v else 2
        if 0 < fid - last <= 15:
            out.append(((fid - last) << 4) | t)
        else:
            out.append(t)
            out += e_zz(fid)
        last = fid
        out += e_value(t, v)
    out.append(0)
    return bytes(out)


def get(fields, fid):
    for f in fields:
        if f[0] == fid:
            return f
    return None


def put(fields, fid, t, v):
    f = get(fields, fid)
    if f is None:
        fields.append([fid, t, v])
    else:
        f[1], f[2] = t, v


def drop(fields, fid):
    fields[:] = [f for f in fields if f[0] != fid]


class PFile:
    """A Parquet file split into its body and its decoded footer."""

    def __init__(self, path):
        self.raw = open(path, "rb").read()
        flen = struct.unpack("<I", self.raw[-8:-4])[0]
        self.body = bytearray(self.raw[:len(self.raw) - 8 - flen])
        self.meta = Dec(self.raw, len(self.body)).struct()

    def rowgroups(self):
        return get(self.meta, 4)[2][1]

    def chunks(self, rg):
        return get(rg, 1)[2][1]

    @staticmethod
    def colmeta(chunk):
        return get(chunk, 3)[2]

    @staticmethod
    def name(chunk):
        return b".".join(get(PFile.colmeta(chunk), 3)[2][1]).decode()

    def append(self, blob):
        off = len(self.body)
        self.body += blob
        return off

    def write(self, path):
        foot = e_struct(self.meta)
        open(path, "wb").write(bytes(self.body) + foot + struct.pack("<I", len(foot)) + b"PAR1")


def bloom_header(nbytes, algo=1):
    # BloomFilterHeader: numBytes, algorithm{BLOCK}, hash{XXHASH}, compression{UNCOMPRESSED}
    return e_struct([[1, 5, nbytes], [2, 12, [[algo, 12, []]]],
                     [3, 12, [[1, 12, []]]], [4, 12, [[1, 12, []]]]])


def add_blooms(src, dst, nbytes=4096, header=None):
    """Add a bloom filter to every bloom-able column chunk of src, written to dst.
    Returns {(row group, column): bitset}."""
    tab = pq.ParquetFile(src)
    pf = PFile(src)
    sets = {}
    for g, rg in enumerate(pf.rowgroups()):
        t = tab.read_row_group(g)
        for chunk in pf.chunks(rg):
            col = PFile.name(chunk)
            arr = t.column(col)
            typ = arr.type
            if pa.types.is_floating(typ) or pa.types.is_boolean(typ):
                continue
            if pa.types.is_timestamp(typ):
                vals = [x.as_py() for x in arr.cast(pa.int64()) if x.is_valid]
                hashes = {xxh64(struct.pack("<q", v)) for v in vals}
            else:
                hashes = {plain_hash_of(x.as_py(), typ) for x in arr if x.is_valid}
            bits = sbbf_build(hashes, nbytes)
            blob = (header or bloom_header)(nbytes) + bits
            off = pf.append(blob)
            cm = PFile.colmeta(chunk)
            put(cm, 14, 6, off)
            put(cm, 15, 5, len(blob))
            sets[(g, col)] = bits
    pf.write(dst)
    return sets


def mutate_bloom(src, dst, col, edit):
    """Rewrite the bloom fields of every chunk of `col` with edit(colmeta, pf)."""
    pf = PFile(src)
    for rg in pf.rowgroups():
        for chunk in pf.chunks(rg):
            if PFile.name(chunk) == col:
                edit(PFile.colmeta(chunk), pf)
    pf.write(dst)


def mutate_index(src, dst, col, edit_oi=None, edit_ci=None, edit_chunk=None):
    """Re-encode the OffsetIndex / ColumnIndex of every chunk of `col` after an edit.
    The new index is appended and the chunk's offset and length point at it."""
    pf = PFile(src)
    raw = pf.raw
    for rg in pf.rowgroups():
        for chunk in pf.chunks(rg):
            if PFile.name(chunk) != col:
                continue
            if edit_oi is not None:
                oi = Dec(raw, get(chunk, 4)[2]).struct()
                edit_oi(oi)
                blob = e_struct(oi)
                put(chunk, 4, 6, pf.append(blob))
                put(chunk, 5, 5, len(blob))
            if edit_ci is not None:
                ci = Dec(raw, get(chunk, 6)[2]).struct()
                edit_ci(ci)
                blob = e_struct(ci)
                put(chunk, 6, 6, pf.append(blob))
                put(chunk, 7, 5, len(blob))
            if edit_chunk is not None:
                edit_chunk(chunk)
    pf.write(dst)


def main():
    w = sys.argv[1]
    facts = {}

    # ---- the bloom file of the issue: 10 row groups of 1000 rows, odd keys only
    n = 10000
    odd = [2 * i + 1 for i in range(n)]
    d0 = dt.date(2000, 1, 1)
    t0 = dt.datetime(2020, 1, 1)
    bl = pa.table({"s": pa.array(["k%05d" % v for v in odd], pa.string()),
                   "id": pa.array(odd, pa.int64()),
                   "i4": pa.array(odd, pa.int32()),
                   "d": pa.array([d0 + dt.timedelta(days=v) for v in odd], pa.date32()),
                   "ts": pa.array([t0 + dt.timedelta(seconds=v) for v in odd], pa.timestamp("us")),
                   "b": pa.array([b"k%05d" % v for v in odd], pa.binary())})
    pq.write_table(bl, f"{w}/bl_plain.parquet", row_group_size=1000, use_dictionary=False)
    sets = add_blooms(f"{w}/bl_plain.parquet", f"{w}/bl.parquet")
    facts["bl_groups"] = pq.ParquetFile(f"{w}/bl.parquet").metadata.num_row_groups
    facts["bl_filters"] = len(sets)
    # this script's own probe: in how many groups is each key absent?
    facts["bl_absent_k05000"] = sum(1 for g in range(10)
                                    if not sbbf_has(sets[(g, "s")], xxh64(b"k05000")))
    facts["bl_absent_k05001"] = sum(1 for g in range(10)
                                    if not sbbf_has(sets[(g, "s")], xxh64(b"k05001")))

    # ---- unsorted: every group's min/max spans almost every key, so only the bloom
    # filter can skip. A fixed seed, so every count below is arithmetic.
    rnd = random.Random(2120)
    perm = odd[:]
    rnd.shuffle(perm)
    blu = pa.table({"s": pa.array(["k%05d" % v for v in perm], pa.string()),
                    "id": pa.array(perm, pa.int64())})
    pq.write_table(blu, f"{w}/blu_plain.parquet", row_group_size=1000, use_dictionary=False)
    usets = add_blooms(f"{w}/blu_plain.parquet", f"{w}/blu.parquet")
    st = pq.ParquetFile(f"{w}/blu.parquet").metadata
    facts["blu_minmax_spans_k05000"] = sum(
        1 for g in range(st.num_row_groups)
        if st.row_group(g).column(0).statistics.min <= "k05000" <= st.row_group(g).column(0).statistics.max)
    facts["blu_absent_k05000"] = sum(1 for g in range(10)
                                     if not sbbf_has(usets[(g, "s")], xxh64(b"k05000")))
    facts["blu_absent_id5000"] = sum(1 for g in range(10)
                                     if not sbbf_has(usets[(g, "id")], xxh64(struct.pack("<q", 5000))))
    facts["blu_absent_id5001"] = sum(1 for g in range(10)
                                     if not sbbf_has(usets[(g, "id")], xxh64(struct.pack("<q", 5001))))

    # ---- the page index: 2 row groups of 50000 rows, pages of about 1 KB
    m = 100000
    ids = list(range(m))
    perm2 = ids[:]
    random.Random(17).shuffle(perm2)
    nn = [None if (10000 <= i < 12000 or i % 7 == 0) else i for i in ids]
    ff = [float("nan") if i % 5000 == 17 else float(i) for i in ids]
    pi = pa.table({"id": pa.array(ids, pa.int64()),
                   "s": pa.array(["k%06d" % i for i in ids], pa.string()),
                   "n": pa.array(nn, pa.int64()),
                   "f": pa.array(ff, pa.float64()),
                   "d": pa.array([d0 + dt.timedelta(days=i // 10) for i in ids], pa.date32()),
                   "ts": pa.array([t0 + dt.timedelta(seconds=i) for i in ids], pa.timestamp("us")),
                   "u": pa.array(perm2, pa.int32()),
                   "pad": pa.array(["p%d" % (i % 97) for i in ids], pa.string())})
    pq.write_table(pi, f"{w}/pi.parquet", row_group_size=50000, data_page_size=1024,
                   write_page_index=True, use_dictionary=["s", "pad"])
    pq.write_table(pi, f"{w}/pi2.parquet", row_group_size=50000, data_page_size=1024,
                   write_page_index=True, use_dictionary=["s", "pad"],
                   data_page_version="2.0", compression="zstd")
    md = pq.ParquetFile(f"{w}/pi.parquet").metadata
    facts["pi_groups"] = md.num_row_groups
    facts["pi_has_index"] = int(all(md.row_group(g).column(c).has_column_index and
                                    md.row_group(g).column(c).has_offset_index
                                    for g in range(md.num_row_groups) for c in range(md.num_columns)))
    pfp = PFile(f"{w}/pi.parquet")
    oi = Dec(pfp.raw, get(pfp.chunks(pfp.rowgroups()[0])[0], 4)[2]).struct()
    facts["pi_id_pages_g0"] = len(get(oi, 1)[2][1])
    # the first row of the id column's sixth page in row group 0: m_oi_fr below
    # claims that page starts one row later
    facts["pi_fr5"] = get(get(oi, 1)[2][1][5], 3)[2]

    # a list column beside a flat one, with the page index
    pq.write_table(pa.table({"id": pa.array(ids[:20000], pa.int64()),
                             "tags": pa.array([[i, i + 1] if i % 3 else [] for i in ids[:20000]],
                                              pa.list_(pa.int32()))}),
                   f"{w}/pil.parquet", row_group_size=20000, data_page_size=1024,
                   write_page_index=True, use_dictionary=False)

    # one page index file whose text column is NOT dictionary encoded, with bloom filters
    pq.write_table(pi.select(["id", "s", "pad"]), f"{w}/pib_plain.parquet", row_group_size=50000,
                   data_page_size=1024, write_page_index=True, use_dictionary=False)
    add_blooms(f"{w}/pib_plain.parquet", f"{w}/pib.parquet", nbytes=65536)

    # ---- collation: group 0 lowercase, group 1 uppercase. In bytes 'B' < 'a'; under
    # an ICU collation 'a1' < 'C'. With page index and bloom filters.
    lo = ["a%03d" % i for i in range(500)]
    up = ["B%03d" % i for i in range(500)]
    col = pa.table({"s": pa.array(lo + up, pa.string()), "id": pa.array(range(1000), pa.int64())})
    pq.write_table(col, f"{w}/col_plain.parquet", row_group_size=500, data_page_size=512,
                   write_page_index=True, use_dictionary=False)
    add_blooms(f"{w}/col_plain.parquet", f"{w}/col.parquet")

    # ---- text bounds on both sides of 0x80 (jdatcmd's review of #2334). Parquet
    # orders BYTE_ARRAY bounds as unsigned bytes; signed bytes would put the
    # middle group's 0xC3 bounds below every ASCII key. Groups: a000..a299,
    # then e-acute and o-umlaut keys (UTF-8 C3 A9 and C3 B6), then m000..m299.
    # With the page index and bloom filters.
    na = (["a%03d" % i for i in range(300)]
          + ["\u00e9%03d" % i for i in range(150)] + ["\u00f6%03d" % i for i in range(150)]
          + ["m%03d" % i for i in range(300)])
    pq.write_table(pa.table({"s": pa.array(na, pa.string()), "id": pa.array(range(900), pa.int64())}),
                   f"{w}/na_plain.parquet", row_group_size=300, data_page_size=512,
                   write_page_index=True, use_dictionary=False)
    add_blooms(f"{w}/na_plain.parquet", f"{w}/na.parquet")
    nmd = pq.ParquetFile(f"{w}/na.parquet").metadata
    facts["na_groups"] = nmd.num_row_groups
    # 1 when exactly the middle group's min and max both start at or above 0x80
    hi = [nmd.row_group(g).column(0).statistics.min.encode()[0] >= 0x80 and
          nmd.row_group(g).column(0).statistics.max.encode()[0] >= 0x80 for g in range(nmd.num_row_groups)]
    facts["na_middle_high"] = int(hi == [False, True, False])

    # ---- statistics traps on a text column: 2 groups, k00000..k00099 and k00100..k00199
    tr = pa.table({"s": pa.array(["k%05d" % i for i in range(200)], pa.string())})
    pq.write_table(tr, f"{w}/tr_base.parquet", row_group_size=100, use_dictionary=False)

    def trunc_max(path, out):
        # group 1 (k00100..k00199) has its max_value cut to "k0015" and flagged
        # inexact (is_max_value_exact false). A prefix is below every value that
        # extends it, so k00150..k00199 lie above it; and it is still above the
        # min, so the interval is not inverted and only the flag says not to use it
        pf = PFile(path)
        stats = get(PFile.colmeta(pf.chunks(pf.rowgroups()[1])[0]), 12)[2]
        put(stats, 5, 8, b"k0015")
        put(stats, 7, 2, False)
        pf.write(out)
    trunc_max(f"{w}/tr_base.parquet", f"{w}/trunc.parquet")

    def deprecated_only(path, out):
        # only the deprecated min/max, holding the bytes a signed comparison would
        # have chosen: group 1 claims max "k00100", far below its real max
        pf = PFile(path)
        for g, rg in enumerate(pf.rowgroups()):
            stats = get(PFile.colmeta(pf.chunks(rg)[0]), 12)[2]
            mn, mx = get(stats, 6)[2], get(stats, 5)[2]
            drop(stats, 5)
            drop(stats, 6)
            put(stats, 1, 8, mn if g == 1 else mx)
            put(stats, 2, 8, mn)
        pf.write(out)
    deprecated_only(f"{w}/tr_base.parquet", f"{w}/depr.parquet")

    def no_orders(path, out):
        pf = PFile(path)
        drop(pf.meta, 7)
        pf.write(out)
    no_orders(f"{w}/tr_base.parquet", f"{w}/noorder.parquet")

    # ---- unsigned 32-bit: values straddling 2^31, read as bigint
    uu = [i * 50000000 for i in range(80)]
    pq.write_table(pa.table({"u": pa.array(uu, pa.uint32())}), f"{w}/u32.parquet",
                   row_group_size=20, data_page_size=64, write_page_index=True)

    # ---- malformed bloom filters, on bl.parquet's text column
    src = f"{w}/bl.parquet"
    flen = len(open(src, "rb").read())
    mutate_bloom(src, f"{w}/m_bloom_eof.parquet", "s",
                 lambda cm, pf: (put(cm, 14, 6, flen + 1000), drop(cm, 15)))
    mutate_bloom(src, f"{w}/m_bloom_neg.parquet", "s",
                 lambda cm, pf: (put(cm, 14, 6, -5), drop(cm, 15)))
    mutate_bloom(src, f"{w}/m_bloom_magic.parquet", "s",
                 lambda cm, pf: (put(cm, 14, 6, 0), drop(cm, 15)))
    mutate_bloom(src, f"{w}/m_bloom_len.parquet", "s",
                 lambda cm, pf: put(cm, 15, 5, 0x7FFFFFFF))
    add_blooms(f"{w}/bl_plain.parquet", f"{w}/m_bloom_nbytes.parquet",
               header=lambda nb: bloom_header(nb + 1))
    add_blooms(f"{w}/bl_plain.parquet", f"{w}/m_bloom_huge.parquet",
               header=lambda nb: bloom_header(0x7FFFFFF0))
    add_blooms(f"{w}/bl_plain.parquet", f"{w}/m_bloom_algo.parquet",
               header=lambda nb: bloom_header(nb, algo=2))

    # ---- malformed page indexes, on pi.parquet's id column
    src = f"{w}/pi.parquet"
    flen = len(open(src, "rb").read())

    def oi_locs(oi):
        return get(oi, 1)[2][1]

    def shift(oi):
        for loc in oi_locs(oi):
            put(loc, 1, 6, get(loc, 1)[2] + 7)
    mutate_index(src, f"{w}/m_oi_shift.parquet", "id", edit_oi=shift)

    def rows(oi):
        locs = oi_locs(oi)
        put(locs[1], 3, 6, 10 ** 12)
    mutate_index(src, f"{w}/m_oi_rows.parquet", "id", edit_oi=rows)

    def rows_swap(oi):
        # two pages' first rows exchanged: still in range, no longer ascending
        locs = oi_locs(oi)
        a, b = get(locs[2], 3)[2], get(locs[3], 3)[2]
        put(locs[2], 3, 6, b)
        put(locs[3], 3, 6, a)
    mutate_index(src, f"{w}/m_oi_swap.parquet", "id", edit_oi=rows_swap)

    def fr_plus_one(oi):
        # page 5 claims to start one row later: still ascending, still in range,
        # so only the page walk can tell
        loc = oi_locs(oi)[5]
        put(loc, 3, 6, get(loc, 3)[2] + 1)
    mutate_index(src, f"{w}/m_oi_fr.parquet", "id", edit_oi=fr_plus_one)

    def off_plus_one(oi):
        loc = oi_locs(oi)[5]
        put(loc, 1, 6, get(loc, 1)[2] + 1)
    mutate_index(src, f"{w}/m_oi_off.parquet", "id", edit_oi=off_plus_one)

    def oi_neg(oi):
        put(oi_locs(oi)[0], 1, 6, -64)
    mutate_index(src, f"{w}/m_oi_neg.parquet", "id", edit_oi=oi_neg)
    mutate_index(src, f"{w}/m_oi_eof.parquet", "id",
                 edit_chunk=lambda c: put(c, 4, 6, flen + 4096))
    mutate_index(src, f"{w}/m_ci_trunc.parquet", "id",
                 edit_chunk=lambda c: put(c, 7, 5, get(c, 7)[2] - 3))

    def ci_short(ci):
        et, items = get(ci, 1)[2]
        put(ci, 1, 9, (et, items[:-1]))
    mutate_index(src, f"{w}/m_ci_short.parquet", "id", edit_ci=ci_short)

    def ci_nonsense_len(c):
        put(c, 7, 5, 0x7FFFFFFF)
    mutate_index(src, f"{w}/m_ci_len.parquet", "id", edit_chunk=ci_nonsense_len)

    print(" ".join("%s=%s" % kv for kv in sorted(facts.items())))


if __name__ == "__main__":
    main()
