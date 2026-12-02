#!/usr/bin/env python3
"""Write the Parquet files test/parquet_level_bounds.sh reads (#2332).

    craft_parquet_level_bounds.py OUTDIR [ICEBERG_WAREHOUSE]

Each malformed file is a valid pyarrow file with ONE run of its definition or
repetition levels rewritten in place, so its length, every page size and every
footer offset stay as pyarrow wrote them. The files are written uncompressed and
without a dictionary, so the levels sit in the page as plain bytes, in DATA_PAGE
(v1) pages behind a 4-byte length and in DATA_PAGE_V2 pages at the lengths the
header gives.

Every rewrite keeps the count of entries at the column's maximum definition level,
so the page's values still match the levels in number: the only fault in each file
is a level above the column's maximum. A reader that does not check the bound reads
such a file without error.

The level streams are decoded here, run by run, by a decoder of this file's own,
and the manifest records what each file holds, so the suite can assert that every
file is the case it claims (the run kind rewritten, the level written, the page
version) before it reads anything.

Files (each with _v1 and _v2):
  flat      optional INT64 `a`, 200 rows, rows 0-99 null: max_def 1
  list      optional list of required INT64 `l`, 200 rows, rows 0-15 null, a
            20-element list every 17th row: max_def 2, max_rep 1
  bad_flat_rle     flat, the RLE run of 100 nulls rewritten to level 2
  bad_list_def_rle list, the RLE run of 16 null lists rewritten to level 3
  bad_list_def_bp  list, one empty list's level in a bit-packed run rewritten to 3
  bad_list_rep_rle  list, the RLE run of 16 repetition levels of 0 rewritten to 2
  bad_list_rep_cont list, an RLE run of repetition levels of 1 (inside a 20-element
                    list) rewritten to 2
  req_v2      REQUIRED INT64 `a`, 0-199 in one DATA_PAGE_V2 page, built by hand:
              max_def 0, so no level bytes
  bad_req_v2  req_v2 with a 3-byte level section, an RLE run of 200 at level 1
With ICEBERG_WAREHOUSE (test/fixtures/iceberg/warehouse), it is copied to
OUTDIR/ice and OUTDIR/ice_bad. The region=us data file of each is rewritten
uncompressed with pyarrow, keeping its field ids; in ice_bad the `id` column's RLE
run of definition levels is then rewritten to 2.

Writes OUTDIR/manifest.txt:
  <file> <page versions> <max_def> <max_rep> <rewritten stream> <run kind> <old> <new>
and OUTDIR/<intact>.tsv, what pyarrow reads from each intact file, as COPY text.
Written fresh for pgColumnar.
"""
import os
import shutil
import struct
import sys

import pyarrow as pa
import pyarrow.parquet as pq

OUT = sys.argv[1]
ICE = sys.argv[2] if len(sys.argv) > 2 else None
N = 200


# ---- Thrift compact protocol: just enough to walk a PageHeader and a footer ----
class Compact:
    """A walk over a Thrift compact struct. ints[(path)] = (pos, len, value) for every
    integer field, keyed by the field-id path (list elements by index)."""

    def __init__(self, b, pos):
        self.b, self.pos, self.ints, self.bins = b, pos, {}, {}

    def uvar(self):
        shift = out = 0
        while True:
            v = self.b[self.pos]
            self.pos += 1
            out |= (v & 0x7F) << shift
            if not v & 0x80:
                return out
            shift += 7

    def value(self, t, path):
        if t in (1, 2):         # a bool inside a struct: the type is the value
            self.ints[path] = (self.pos - 1, 0, 1 if t == 1 else 0)
        elif t == 3:
            self.pos += 1
        elif t in (4, 5, 6):
            start = self.pos
            u = self.uvar()
            self.ints[path] = (start, self.pos - start, (u >> 1) ^ -(u & 1))
        elif t == 7:
            self.pos += 8
        elif t == 8:
            n = self.uvar()
            self.bins[path] = bytes(self.b[self.pos:self.pos + n])
            self.pos += n
        elif t in (9, 10):
            h = self.b[self.pos]
            self.pos += 1
            n, et = h >> 4, h & 0x0F
            if n == 15:
                n = self.uvar()
            for i in range(n):
                if et in (1, 2):
                    self.pos += 1
                else:
                    self.value(et, path + (i,))
        elif t == 11:
            n = self.uvar()
            if n:
                kv = self.b[self.pos]
                self.pos += 1
                for i in range(n):
                    self.value(kv >> 4, path + ("k", i))
                    self.value(kv & 0x0F, path + ("v", i))
        elif t == 12:
            self.struct(path)
        else:
            raise ValueError(f"thrift type {t} at {self.pos}")

    def struct(self, path=()):
        last = 0
        while True:
            v = self.b[self.pos]
            self.pos += 1
            if v == 0:
                return
            t, d = v & 0x0F, v >> 4
            if d:
                fid = last + d
            else:
                u = self.uvar()
                fid = (u >> 1) ^ -(u & 1)
            last = fid
            self.value(t, path + (fid,))


def pages(b, offset, total):
    """-> [(page dict)] for the data pages of a column chunk from `offset`."""
    out = []
    pos = offset
    while pos < offset + total:
        c = Compact(b, pos)
        c.struct()
        g = lambda *k: c.ints.get(k, (0, 0, None))[2]     # noqa: E731
        ptype, csize = g(1), g(3)
        body = c.pos
        if ptype == 0:
            out.append({"v": 1, "n": g(5, 1), "body": body, "size": csize})
        elif ptype == 3:
            out.append({"v": 2, "n": g(8, 1), "body": body, "size": csize,
                        "def_len": g(8, 5), "rep_len": g(8, 6)})
        pos = body + csize
    return out


def level_regions(b, page, max_def, max_rep):
    """-> {"rep": (start, len), "def": (start, len)} for one uncompressed data page."""
    r = {}
    if page["v"] == 2:
        if max_rep > 0:
            r["rep"] = (page["body"], page["rep_len"])
        if max_def > 0:
            r["def"] = (page["body"] + page["rep_len"], page["def_len"])
        return r
    off = page["body"]
    for name, mx in (("rep", max_rep), ("def", max_def)):
        if mx > 0:
            ln = struct.unpack("<I", bytes(b[off:off + 4]))[0]
            r[name] = (off + 4, ln)
            off += 4 + ln
    return r


def bits_for(m):
    b = 0
    while (1 << b) <= m:
        b += 1
    return b


def runs(b, start, ln, width, count):
    """Decode an RLE/bit-packed hybrid stream -> [(kind, payload pos, first index,
    values)], kind "rle" or "bp"."""
    out, pos, end, made = [], start, start + ln, 0
    while made < count and pos < end:
        shift = h = 0
        while True:
            v = b[pos]
            pos += 1
            h |= (v & 0x7F) << shift
            if not v & 0x80:
                break
            shift += 7
        if h & 1:
            groups = h >> 1
            vals = []
            for i in range(groups * 8):
                x = 0
                for k in range(width):
                    a = i * width + k
                    if b[pos + (a >> 3)] >> (a & 7) & 1:
                        x |= 1 << k
                vals.append(x)
            vals = vals[:count - made]
            out.append(("bp", pos, made, vals))
            pos += groups * width
        else:
            nb = (width + 7) // 8
            x = int.from_bytes(bytes(b[pos:pos + nb]), "little")
            n = min(h >> 1, count - made)
            out.append(("rle", pos, made, [x] * n))
            pos += nb
        made += len(out[-1][3])
    return out


def write(table, path, version, **kw):
    pq.write_table(table, path, use_dictionary=False, compression="none",
                   data_page_version=version, write_statistics=False,
                   write_page_index=False, **kw)


def chunk_of(path, col):
    m = pq.ParquetFile(path).metadata.row_group(0).column(col)
    return m.data_page_offset, m.total_compressed_size


def rewrite(src, dst, max_def, max_rep, stream, kind, new, pick=None):
    """Copy src to dst with the first `kind` run of `stream` ("def"/"rep") in the
    first page holding one rewritten to level `new`. With `pick`, the run is the
    first holding that level, and in a bit-packed run only the first value equal to
    it is rewritten. -> (old, new)."""
    b = bytearray(open(src, "rb").read())
    off, total = chunk_of(src, 0)
    width = bits_for(max_def if stream == "def" else max_rep)
    for p in pages(b, off, total):
        start, ln = level_regions(b, p, max_def, max_rep)[stream]
        for k, pos, _first, vals in runs(b, start, ln, width, p["n"]):
            if k != kind:
                continue
            if k == "rle":
                if pick is not None and vals[0] != pick:
                    continue
                old = vals[0]
                nb = (width + 7) // 8
                b[pos:pos + nb] = new.to_bytes(nb, "little")
            else:
                if pick not in vals:
                    continue
                i = vals.index(pick)
                old = pick
                for bit in range(width):
                    a = i * width + bit
                    if new >> bit & 1:
                        b[pos + (a >> 3)] |= 1 << (a & 7)
                    else:
                        b[pos + (a >> 3)] &= ~(1 << (a & 7)) & 0xFF
            open(dst, "wb").write(bytes(b))
            return old, new
    raise SystemExit(f"{src}: no {kind} run in the {stream} levels")


def first_kind(path, max_def, max_rep, stream):
    """-> the run kinds of `stream` in the first data page, e.g. "rle+bp"."""
    b = open(path, "rb").read()
    off, total = chunk_of(path, 0)
    p = pages(b, off, total)[0]
    start, ln = level_regions(b, p, max_def, max_rep)[stream]
    w = bits_for(max_def if stream == "def" else max_rep)
    return "+".join(dict.fromkeys(k for k, *_ in runs(b, start, ln, w, p["n"])))


def versions(path):
    b = open(path, "rb").read()
    off, total = chunk_of(path, 0)
    return ",".join(sorted({f"v{p['v']}" for p in pages(b, off, total)}))


def levels_of(path, max_def, max_rep, stream):
    """-> every decoded level of `stream` over the chunk's data pages."""
    b = open(path, "rb").read()
    off, total = chunk_of(path, 0)
    w = bits_for(max_def if stream == "def" else max_rep)
    out = []
    for p in pages(b, off, total):
        start, ln = level_regions(b, p, max_def, max_rep)[stream]
        for _k, _pos, _f, vals in runs(b, start, ln, w, p["n"]):
            out += vals
    return out


def tsv(table, path):
    """What pyarrow read, as COPY text: NULL as \\N, a list as {a,b}."""
    with open(path, "w") as f:
        for row in table.to_pylist():
            cells = []
            for v in row.values():
                if v is None:
                    cells.append("\\N")
                elif isinstance(v, list):
                    cells.append("{" + ",".join(str(x) for x in v) + "}")
                else:
                    cells.append(str(v))
            f.write("\t".join(cells) + "\n")


def flip_required(src, dst, name):
    """Copy src to dst with the footer's schema element `name` marked REQUIRED."""
    b = bytearray(open(src, "rb").read())
    flen = struct.unpack("<I", bytes(b[-8:-4]))[0]
    c = Compact(b, len(b) - 8 - flen)
    c.struct()
    for path, raw in c.bins.items():
        if len(path) == 3 and path[0] == 2 and path[2] == 4 and raw == name.encode():
            pos, ln, val = c.ints[(2, path[1], 3)]
            assert val == 1 and ln == 1, (val, ln)       # OPTIONAL, one byte
            b[pos] = 0                                  # zigzag(0): REQUIRED
            open(dst, "wb").write(bytes(b))
            return
    raise SystemExit(f"{src}: no schema element {name}")


# ---- a REQUIRED column's DATA_PAGE_V2 page, built by hand ---------------------
# An RLE run of 200 at level 1, as a writer that took the column for OPTIONAL
# would write it: 200 << 1 = 400 = 0x90 0x03, then the level in one byte.
REQ_LEVELS = bytes([0x90, 0x03, 0x01])


def _uvar(n):
    out = bytearray()
    while True:
        if n < 0x80:
            out.append(n)
            return bytes(out)
        out.append((n & 0x7F) | 0x80)
        n >>= 7


def _zz(n):
    return _uvar((n << 1) ^ (n >> 63))


def _struct(fields):
    """fields: [(id, type, payload bytes)] in id order -> compact struct bytes."""
    out, last = bytearray(), 0
    for fid, t, payload in fields:
        out.append(((fid - last) << 4) | t)
        out += payload
        last = fid
    out.append(0)
    return bytes(out)


def _i32(v):
    return 5, _zz(v)


def _i64(v):
    return 6, _zz(v)


def _bin(v):
    return 8, _uvar(len(v)) + v


def _list(et, items):
    return 9, bytes([(len(items) << 4) | et]) + b"".join(items)


def required_v2(def_levels):
    """-> a whole file: one REQUIRED INT64 column `a` holding 0..199 in one PLAIN
    DATA_PAGE_V2 page, uncompressed, whose level section is `def_levels`."""
    values = b"".join(struct.pack("<q", i) for i in range(N))
    body = def_levels + values
    v2 = _struct([(1, *_i32(N)), (2, *_i32(0)), (3, *_i32(N)), (4, *_i32(0)),
                  (5, *_i32(len(def_levels))), (6, *_i32(0)), (7, 2, b"")])
    hdr = _struct([(1, *_i32(3)), (2, *_i32(len(body))), (3, *_i32(len(body))),
                   (8, 12, v2)])
    page = hdr + body
    start = 4
    cmd = _struct([(1, *_i32(2)), (2, *_list(5, [_zz(0)])), (3, *_list(8, [_uvar(1) + b"a"])),
                   (4, *_i32(0)), (5, *_i64(N)), (6, *_i64(len(page))), (7, *_i64(len(page))),
                   (9, *_i64(start))])
    cc = _struct([(2, *_i64(start)), (3, 12, cmd)])
    rg = _struct([(1, *_list(12, [cc])), (2, *_i64(len(page))), (3, *_i64(N))])
    root = _struct([(4, *_bin(b"schema")), (5, *_i32(1))])
    leaf = _struct([(1, *_i32(2)), (3, *_i32(0)), (4, *_bin(b"a"))])
    fmd = _struct([(1, *_i32(1)), (2, *_list(12, [root, leaf])), (3, *_i64(N)),
                   (4, *_list(12, [rg]))])
    return b"PAR1" + page + fmd + struct.pack("<I", len(fmd)) + b"PAR1"


def main():
    os.makedirs(OUT, exist_ok=True)
    man = []

    def note(f, mdef, mrep, stream, kind, old, new):
        man.append(f"{f} {versions(os.path.join(OUT, f + '.parquet'))} {mdef} {mrep} "
                   f"{stream} {kind} {old} {new}")

    flat = pa.table({"a": pa.array([None if i < 100 else i for i in range(N)], pa.int64())})
    lst = pa.table({"l": pa.array(
        [None if i < 16 else list(range(i, i + 20)) if i % 17 == 0 else [] if i % 3 == 0
         else [i] if i % 3 == 1 else [i, -i] for i in range(N)],
        pa.list_(pa.field("element", pa.int64(), nullable=False)))})

    for v in ("1", "2"):
        fp = os.path.join(OUT, f"flat_v{v}.parquet")
        lp = os.path.join(OUT, f"list_v{v}.parquet")
        write(flat, fp, v + ".0")
        write(lst, lp, v + ".0")
        tsv(pq.read_table(fp), os.path.join(OUT, f"flat_v{v}.tsv"))
        tsv(pq.read_table(lp), os.path.join(OUT, f"list_v{v}.tsv"))
        # the intact files: what their level streams hold
        d = levels_of(fp, 1, 0, "def")
        man.append(f"flat_v{v} {versions(fp)} 1 0 def {first_kind(fp, 1, 0, 'def')} "
                   f"max_seen={max(d)} at_max={d.count(1)}")
        d = levels_of(lp, 2, 1, "def")
        r = levels_of(lp, 2, 1, "rep")
        man.append(f"list_v{v} {versions(lp)} 2 1 def {first_kind(lp, 2, 1, 'def')} "
                   f"max_seen={max(d)} at_max={d.count(2)}")
        man.append(f"list_v{v} {versions(lp)} 2 1 rep {first_kind(lp, 2, 1, 'rep')} "
                   f"max_seen={max(r)} at_max={r.count(1)}")

        f = f"bad_flat_rle_v{v}"
        note(f, 1, 0, "def", "rle", *rewrite(fp, os.path.join(OUT, f + ".parquet"), 1, 0, "def", "rle", 2))
        f = f"bad_list_def_rle_v{v}"
        note(f, 2, 1, "def", "rle", *rewrite(lp, os.path.join(OUT, f + ".parquet"), 2, 1, "def", "rle", 3))
        f = f"bad_list_def_bp_v{v}"
        note(f, 2, 1, "def", "bp", *rewrite(lp, os.path.join(OUT, f + ".parquet"), 2, 1, "def", "bp", 3,
                                            pick=1))
        f = f"bad_list_rep_rle_v{v}"
        note(f, 2, 1, "rep", "rle", *rewrite(lp, os.path.join(OUT, f + ".parquet"), 2, 1, "rep", "rle", 2,
                                             pick=0))
        f = f"bad_list_rep_cont_v{v}"
        note(f, 2, 1, "rep", "rle", *rewrite(lp, os.path.join(OUT, f + ".parquet"), 2, 1, "rep", "rle", 2,
                                             pick=1))

    # REQUIRED: hand-built, since no writer puts levels in a REQUIRED column's page
    for f, dl in (("req_v2", b""), ("bad_req_v2", REQ_LEVELS)):
        with open(os.path.join(OUT, f + ".parquet"), "wb") as out:
            out.write(required_v2(dl))
        b = open(os.path.join(OUT, f + ".parquet"), "rb").read()
        off, total = chunk_of(os.path.join(OUT, f + ".parquet"), 0)
        pg = pages(b, off, total)
        req = pq.ParquetFile(os.path.join(OUT, f + ".parquet")).schema_arrow.field("a").nullable is False
        man.append(f"{f} {versions(os.path.join(OUT, f + '.parquet'))} 0 0 def_bytes "
                   f"{sum(p['def_len'] for p in pg)} required={int(req)}")
    tsv(pq.read_table(os.path.join(OUT, "req_v2.parquet")), os.path.join(OUT, "req_v2.tsv"))

    if ICE:
        for name, bad in (("ice", False), ("ice_bad", True)):
            dst = os.path.join(OUT, name)
            shutil.rmtree(dst, ignore_errors=True)
            shutil.copytree(os.path.join(ICE, "db"), os.path.join(dst, "db"))
            for root, _dirs, files in os.walk(dst):
                os.chmod(root, 0o755)
                for fn in files:
                    os.chmod(os.path.join(root, fn), 0o644)
            data = os.path.join(dst, "db", "events", "data", "region=us")
            df = os.path.join(data, sorted(os.listdir(data))[0])
            t = pq.ParquetFile(df).read()
            write(t, df + ".tmp", "1.0")
            os.replace(df + ".tmp", df)
            if bad:
                old, new = rewrite(df, df, 1, 0, "def", "rle", 2)
                man.append(f"ice_bad {versions(df)} 1 0 def rle {old} {new}")
            else:
                d = levels_of(df, 1, 0, "def")
                man.append(f"ice {versions(df)} 1 0 def {first_kind(df, 1, 0, 'def')} "
                           f"max_seen={max(d)} at_max={d.count(1)}")

    with open(os.path.join(OUT, "manifest.txt"), "w") as f:
        f.write("\n".join(man) + "\n")


if __name__ == "__main__":
    main()
