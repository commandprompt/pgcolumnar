#!/usr/bin/env python3
"""Hand-written nested Parquet files for test/iceberg_nested.sh and its pytest twin
(#2118), and a reader of their levels. Standard library only.

    craft_parquet_nested_levels.py craft OUTDIR       write the crafted files and
                                                      OUTDIR/manifest.json
    craft_parquet_nested_levels.py describe FILE      print FILE's schema, row
                                                      groups, pages and levels (JSON)
    craft_parquet_nested_levels.py verify DIR         check every file in
                                                      DIR/manifest.json holds the
                                                      fault it claims: NAME=ok lines
    craft_parquet_nested_levels.py variant NAME FILE  write a test-time variant (below)

The fixture generator (test/fixtures/iceberg/gen_iceberg_nested.py) runs `craft`
once and wraps each file in an Iceberg table; the files are committed. The suites
run `describe`, `verify` and `variant` only, so neither needs pyarrow or pyiceberg.

The test-time variants, written by the suites into a copy of a crafted table with
the same schema, so the committed warehouse does not change:

  sibling_null  the schema of sibling. Row 0: p holds one present element (def 4)
                while q says the list is NULL (def 0): the two leaves disagree on
                whether the group is NULL, with equal counts, so only the
                presence check can see it. Row 1: p and q one element each.

THE WRITER. Every file is written here byte by byte: one PAR1 file, DATA_PAGE (v1)
pages, PLAIN values, RLE levels, no compression, no dictionary and no statistics
(so no size statistics or level histograms either: the reader's histogram check
cannot refuse a file before the fault under test is reached). Each column chunk is
written from explicit (rep, def, value) entries, so a fault is exactly the entries
the file claims, and a page boundary is wherever the file says it is.

THE READER. `describe` walks the footer and every page header with a Thrift
compact decoder of its own and decodes each page's repetition and definition
levels. It reads uncompressed DATA_PAGE and DATA_PAGE_V2 pages and skips
dictionary pages, which is what the pyiceberg-written fixture files hold
(write.parquet.compression-codec=uncompressed).

The crafted files (the Iceberg field ids are fixed here, and gen_iceberg_nested.py
gives each table the same ids):

  span_v1      id (1) required int64; li (2) optional list, element (3) optional
               int32. Rows: 0..2999, [7,NULL], NULL, [], [42]. li's one chunk is
               two DATA_PAGE pages split at entry 1500 of row 0: the second page
               starts with rep 1, inside the row.
  rgstart      id, li as above. Rows [1,2], [3,4]. li's first entry has rep 1
               (a continuation at the start of the row group). The rep==0 count
               still equals num_rows, so this is the only fault.
  absent_el    id, li. Row 0 is a NULL list (def 0) followed by a continuation
               entry (rep 1, def 3): an element of an absent list. Row 1 [6].
  absent_key   id; m (2) optional map, key (3) required string, value (4)
               optional int64. Row 0 is a NULL map (def 0 on both leaves) followed
               by a continuation entry with key 'k', value 5. Row 1 {a:1}.
  sibling      id; ls (2) optional list, element (3) optional struct, p (4)
               optional int32, q (5) optional string. Row 0: p has 2 elements and
               q has 3. Row 1: p and q one element each.
  optkey       id; m (2) optional map whose key (3) is OPTIONAL in the file, value
               (4) optional int64. Rows {a:1}, NULL. No key is NULL.
  leftover     id, li. num_rows 2, id has 2 entries, li has 3 rows' entries (rep 0
               three times): one row of entries no row reads.
  corrupt_b    id; st (2) optional struct, a (3) optional int32, b (4) optional
               string. Rows (5,x), NULL, (,), (1,y). The page header of b's chunk is
               overwritten with 0xFF bytes, so decoding b fails; a is intact.
  twolevel     id; li (2) as a top-level `repeated int32 li`, the legacy two-level
               list. Rows [1,2], [3].
  amp1         id; ls (2) optional list, element (3) optional struct, p (4)
               optional int32, q (5) optional int32. ONE row whose list holds
               1,000,000 elements, every element present and both fields NULL.
  amp50        the same leaves, 50 rows of 20,000 elements each: the same
               1,000,000 entries per leaf in one row group, as amp1.
  nm_noids     id, st struct<a int32, b string>, li list<int32>, written with NO
               field ids: the name-mapping file.
Written fresh for pgColumnar.
"""
import json
import os
import struct
import sys

# ---- Thrift compact protocol: writer ---------------------------------------------
I32, I64, BIN, LIST, STRUCT, BTRUE, BFALSE = 5, 6, 8, 9, 12, 1, 2


def _uvar(n):
    out = bytearray()
    while True:
        b = n & 0x7F
        n >>= 7
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def _zz(n):
    return _uvar((n << 1) ^ (n >> 63))


def _val(t, v):
    if t in (I32, I64):
        return _zz(v)
    if t == BIN:
        v = v.encode() if isinstance(v, str) else v
        return _uvar(len(v)) + v
    if t == LIST:
        et, items = v
        h = bytes([(len(items) << 4) | et]) if len(items) < 15 else bytes([0xF0 | et]) + _uvar(len(items))
        return h + b"".join(_val(et, x) for x in items)
    if t == STRUCT:
        return enc_struct(v)
    raise ValueError(t)


def enc_struct(fields):
    """fields: [(field id, type, value)], in field-id order. A bool is (fid, BTRUE or
    BFALSE, None)."""
    out, last = bytearray(), 0
    for fid, t, v in fields:
        d = fid - last
        out += bytes([(d << 4) | t]) if 0 < d < 16 else bytes([t]) + _zz(fid)
        if t not in (BTRUE, BFALSE):
            out += _val(t, v)
        last = fid
    out.append(0)
    return bytes(out)


# ---- Thrift compact protocol: reader -> {field id: value} ------------------------
class Reader:
    def __init__(self, b, pos):
        self.b, self.pos = b, pos

    def uvar(self):
        shift = out = 0
        while True:
            v = self.b[self.pos]
            self.pos += 1
            out |= (v & 0x7F) << shift
            if not v & 0x80:
                return out
            shift += 7

    def value(self, t):
        if t == BTRUE:
            return True
        if t == BFALSE:
            return False
        if t == 3:
            self.pos += 1
            return self.b[self.pos - 1]
        if t in (4, I32, I64):
            u = self.uvar()
            return (u >> 1) ^ -(u & 1)
        if t == 7:
            self.pos += 8
            return None
        if t == BIN:
            n = self.uvar()
            self.pos += n
            return bytes(self.b[self.pos - n:self.pos])
        if t in (LIST, 10):
            h = self.b[self.pos]
            self.pos += 1
            n, et = h >> 4, h & 0x0F
            if n == 15:
                n = self.uvar()
            out = []
            for _ in range(n):
                if et in (BTRUE, BFALSE):
                    out.append(self.b[self.pos] == 1)
                    self.pos += 1
                else:
                    out.append(self.value(et))
            return out
        if t == 11:
            n = self.uvar()
            out = {}
            if n:
                kv = self.b[self.pos]
                self.pos += 1
                for _ in range(n):
                    k = self.value(kv >> 4)
                    out[k] = self.value(kv & 0x0F)
            return out
        if t == STRUCT:
            return self.struct()
        raise ValueError(f"thrift type {t} at {self.pos}")

    def struct(self):
        out, last = {}, 0
        while True:
            v = self.b[self.pos]
            self.pos += 1
            if v == 0:
                return out
            t, d = v & 0x0F, v >> 4
            if d:
                fid = last + d
            else:
                u = self.uvar()
                fid = (u >> 1) ^ -(u & 1)
            last = fid
            out[fid] = self.value(t)


# ---- levels ----------------------------------------------------------------------
def bits_for(m):
    b = 0
    while (1 << b) <= m:
        b += 1
    return b


def enc_levels(levels, width):
    """RLE runs only: each run of equal values is one RLE run."""
    out, i, nb = bytearray(), 0, (width + 7) // 8
    while i < len(levels):
        j = i
        while j < len(levels) and levels[j] == levels[i]:
            j += 1
        out += _uvar((j - i) << 1) + levels[i].to_bytes(nb, "little")
        i = j
    return bytes(out)


def dec_levels(b, pos, ln, width, count):
    out, end = [], pos + ln
    while len(out) < count and pos < end:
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
            for i in range(groups * 8):
                x = 0
                for k in range(width):
                    a = i * width + k
                    if b[pos + (a >> 3)] >> (a & 7) & 1:
                        x |= 1 << k
                out.append(x)
            pos += groups * width
        else:
            nb = (width + 7) // 8
            x = int.from_bytes(bytes(b[pos:pos + nb]), "little") if nb else 0
            out.extend([x] * (h >> 1))
            pos += nb
    return out[:count]


# ---- the writer ------------------------------------------------------------------
# A schema node: (name, repetition, kind, field_id, children). kind is "int32",
# "int64", "string", "list", "map", "struct" or "kv" (the repeated map entry) or
# "group" (a plain repeated list group). repetition 0 REQUIRED, 1 OPTIONAL, 2 REPEATED.
REQ, OPT, REP = 0, 1, 2
PHYS = {"int32": 1, "int64": 2, "string": 6}


def node(name, rep, kind, fid=None, *children):
    return (name, rep, kind, fid, list(children))


def _elements(n, out):
    name, rep, kind, fid, ch = n
    f = []
    if kind in PHYS:
        f.append((1, I32, PHYS[kind]))
    f.append((3, I32, rep))
    f.append((4, BIN, name))
    if ch:
        f.append((5, I32, len(ch)))
    conv = {"string": 0, "map": 1, "list": 3}.get(kind)
    if conv is not None:
        f.append((6, I32, conv))
    if fid is not None:
        f.append((9, I32, fid))
    logical = {"string": 1, "map": 2, "list": 3}.get(kind)
    if logical is not None:
        f.append((10, STRUCT, [(logical, STRUCT, [])]))
    out.append(enc_struct(f))
    for c in ch:
        _elements(c, out)


def _leaves(n, path, d, r, out):
    name, rep, kind, fid, ch = n
    d += rep != REQ
    r += rep == REP
    if not ch:
        out.append((path + [name], kind, d, r))
    for c in ch:
        _leaves(c, path + [name], d, r, out)


def _plain(kind, vals):
    if kind == "int32":
        return b"".join(struct.pack("<i", v) for v in vals)
    if kind == "int64":
        return b"".join(struct.pack("<q", v) for v in vals)
    return b"".join(struct.pack("<I", len(v.encode())) + v.encode() for v in vals)


def write_parquet(path, schema, num_rows, columns, splits=None):
    """schema: the top-level nodes. columns: {leaf dotted path: [(rep, def, value)]},
    a value only where def == max_def. splits: {leaf path: [entry index, ...]}, the
    page boundaries. One row group. -> {leaf path: (chunk offset, chunk length)}."""
    leaves = []
    for n in schema:
        _leaves(n, [], 0, 0, leaves)
    out = bytearray(b"PAR1")
    where, cols = {}, []
    for lpath, kind, md, mr in leaves:
        key = ".".join(lpath)
        ents = columns[key]
        cuts = [0] + list((splits or {}).get(key, [])) + [len(ents)]
        start = len(out)
        for a, b in zip(cuts, cuts[1:]):
            page = ents[a:b]
            body = bytearray()
            if mr:
                lv = enc_levels([e[0] for e in page], bits_for(mr))
                body += struct.pack("<I", len(lv)) + lv
            if md:
                lv = enc_levels([e[1] for e in page], bits_for(md))
                body += struct.pack("<I", len(lv)) + lv
            body += _plain(kind, [e[2] for e in page if e[1] == md])
            hdr = enc_struct([(1, I32, 0), (2, I32, len(body)), (3, I32, len(body)),
                              (5, STRUCT, [(1, I32, len(page)), (2, I32, 0), (3, I32, 3), (4, I32, 3)])])
            out += hdr + body
        where[key] = (start, len(out) - start)
        meta = [(1, I32, PHYS[kind]), (2, LIST, (I32, [0, 3])), (3, LIST, (BIN, lpath)),
                (4, I32, 0), (5, I64, len(ents)), (6, I64, len(out) - start),
                (7, I64, len(out) - start), (9, I64, start)]
        cols.append(enc_struct([(2, I64, start), (3, STRUCT, meta)]))
    els = [enc_struct([(4, BIN, "schema"), (5, I32, len(schema))])]
    for n in schema:
        _elements(n, els)
    size = len(out) - 4
    rg = bytes([0x19]) + _list_hdr(len(cols), STRUCT) + b"".join(cols) + \
        bytes([0x16]) + _zz(size) + bytes([0x16]) + _zz(num_rows) + b"\x00"
    who = b"pgcolumnar craft_parquet_nested_levels"
    fm = bytes([0x15]) + _zz(1) + \
        bytes([0x19]) + _list_hdr(len(els), STRUCT) + b"".join(els) + \
        bytes([0x16]) + _zz(num_rows) + \
        bytes([0x19]) + _list_hdr(1, STRUCT) + rg + \
        bytes([0x28]) + _uvar(len(who)) + who + b"\x00"
    out += fm + struct.pack("<I", len(fm)) + b"PAR1"
    with open(path, "wb") as f:
        f.write(out)
    return where


def _list_hdr(n, et):
    return bytes([(n << 4) | et]) if n < 15 else bytes([0xF0 | et]) + _uvar(n)


# ---- the reader ------------------------------------------------------------------
def describe(path, with_levels=True):
    b = open(path, "rb").read()
    if b[:4] != b"PAR1" or b[-4:] != b"PAR1":
        raise ValueError(f"{path}: not a Parquet file")
    flen = struct.unpack("<I", b[-8:-4])[0]
    fm = Reader(b, len(b) - 8 - flen).struct()
    els = fm.get(2, [])
    nodes, idx = [], [1]

    def walk(path, d, r):
        e = els[idx[0]]
        idx[0] += 1
        name = e[4].decode()
        rep = e.get(3, 0)
        d2, r2 = d + (rep != REQ), r + (rep == REP)
        me = {"path": ".".join(path + [name]), "repetition": ["REQUIRED", "OPTIONAL", "REPEATED"][rep],
              "field_id": e.get(9), "converted": e.get(6), "children": e.get(5, 0),
              "max_def": d2, "max_rep": r2}
        nodes.append(me)
        for _ in range(e.get(5, 0)):
            walk(path + [name], d2, r2)

    for _ in range(els[0].get(5, 0)):
        walk([], 0, 0)
    leaves = {n["path"]: n for n in nodes if not n["children"]}
    groups = []
    for rg in fm.get(4, []):
        g = {"num_rows": rg.get(3), "columns": {}}
        for cc in rg.get(1, []):
            m = cc.get(3, {})
            key = ".".join(x.decode() for x in m.get(3, []))
            lf = leaves.get(key, {"max_def": 0, "max_rep": 0})
            start = m.get(11) or m.get(9)
            end = start + m.get(7, 0)
            pages, reps, defs, pos = [], [], [], start
            while pos < end:
                rd = Reader(b, pos)
                try:
                    h = rd.struct()
                except (IndexError, ValueError) as exc:
                    pages.append({"type": "unreadable", "error": str(exc)})
                    break
                body, size = rd.pos, h.get(3, 0)
                t = h.get(1)
                if t == 0:
                    n = h[5][1]
                    pr, pd, o = [], [], body
                    for mx, sink in ((lf["max_rep"], pr), (lf["max_def"], pd)):
                        if mx:
                            ln = struct.unpack("<I", b[o:o + 4])[0]
                            sink.extend(dec_levels(b, o + 4, ln, bits_for(mx), n))
                            o += 4 + ln
                    pages.append({"type": "DATA_PAGE", "num_values": n, "first_rep": pr[0] if pr else 0})
                elif t == 3:
                    v2 = h[8]
                    n, rl, dl = v2[1], v2.get(6, 0), v2.get(5, 0)
                    pr = dec_levels(b, body, rl, bits_for(lf["max_rep"]), n) if lf["max_rep"] else []
                    pd = dec_levels(b, body + rl, dl, bits_for(lf["max_def"]), n) if lf["max_def"] else []
                    pages.append({"type": "DATA_PAGE_V2", "num_values": n, "first_rep": pr[0] if pr else 0})
                elif t == 2:
                    pages.append({"type": "DICTIONARY_PAGE"})
                    pos = body + size
                    continue
                else:
                    pages.append({"type": f"page type {t}"})
                    pos = body + size
                    continue
                reps.extend(pr or [0] * n)
                defs.extend(pd or [lf["max_def"]] * n)
                pos = body + size
            col = {"num_values": m.get(5), "pages": pages, "has_statistics": 12 in m or 16 in m}
            if with_levels:
                col["levels"] = [[r, d] for r, d in zip(reps, defs)]
            g["columns"][key] = col
        groups.append(g)
    return {"num_rows": fm.get(3), "schema": nodes, "row_groups": groups}


# ---- the crafted files -----------------------------------------------------------
def _id_col(n):
    return [(0, 0, i + 1) for i in range(n)]


def _list_entries(rows, md=3):
    """rows: lists of int-or-None, or None for a NULL list -> entries of an
    optional list of optional elements (max_def 3)."""
    out = []
    for r in rows:
        if r is None:
            out.append((0, 0, None))
        elif not r:
            out.append((0, 1, None))
        else:
            for i, v in enumerate(r):
                out.append((0 if i == 0 else 1, 2 if v is None else 3, v))
    return out


ID = node("id", REQ, "int64", 1)


def LI(fid=2, efid=3):
    return node("li", OPT, "list", fid, node("list", REP, "group", None, node("element", OPT, "int32", efid)))


def craft(out):
    os.makedirs(out, exist_ok=True)
    man = {}

    def put(name, schema, rows, cols, claim, **kw):
        p = os.path.join(out, name + ".parquet")
        where = write_parquet(p, schema, rows, cols, **kw)
        man[name] = dict(claim, file=name + ".parquet", rows=rows)
        return where

    # span_v1
    big = list(range(3000))
    ents = _list_entries([big, [7, None], None, [], [42]])
    put("span_v1", [ID, LI()], 5, {"id": _id_col(5), "li.list.element": ents},
        {"fault": "none", "leaf": "li.list.element", "pages": 2, "second_page_first_rep": 1},
        splits={"li.list.element": [1500]})
    # rgstart: continuation at the row group's first entry
    put("rgstart", [ID, LI()], 2,
        {"id": _id_col(2), "li.list.element": [(1, 3, 1), (0, 3, 2), (1, 3, 3), (0, 3, 4)]},
        {"fault": "first entry of the row group has rep 1", "leaf": "li.list.element", "first_rep": 1,
         "rep0_count": 2})
    # absent_el: an element of a NULL list
    put("absent_el", [ID, LI()], 2,
        {"id": _id_col(2), "li.list.element": [(0, 0, None), (1, 3, 5), (0, 3, 6)]},
        {"fault": "continuation below rep_def", "leaf": "li.list.element", "rep_def": 2,
         "entry": [1, 3], "after": [0, 0], "rep0_count": 2})
    # absent_key: an entry of a NULL map
    mp = node("m", OPT, "map", 2, node("key_value", REP, "kv", None,
                                         node("key", REQ, "string", 3), node("value", OPT, "int64", 4)))
    put("absent_key", [ID, mp], 2,
        {"id": _id_col(2),
         "m.key_value.key": [(0, 0, None), (1, 2, "k"), (0, 2, "a")],
         "m.key_value.value": [(0, 0, None), (1, 3, 5), (0, 3, 1)]},
        {"fault": "continuation below rep_def", "leaf": "m.key_value.key", "rep_def": 2,
         "entry": [1, 2], "after": [0, 0], "rep0_count": 2})
    # sibling: p 2 elements, q 3, in row 0
    ls = node("ls", OPT, "list", 2, node("list", REP, "group", None, node(
        "element", OPT, "struct", 3, node("p", OPT, "int32", 4), node("q", OPT, "string", 5))))
    put("sibling", [ID, ls], 2,
        {"id": _id_col(2),
         "ls.list.element.p": [(0, 4, 1), (1, 4, 2), (0, 4, 3)],
         "ls.list.element.q": [(0, 4, "a"), (1, 4, "b"), (1, 4, "c"), (0, 4, "d")]},
        {"fault": "sibling leaves disagree", "leaf": "ls.list.element.p", "sibling": "ls.list.element.q",
         "row0_counts": [2, 3], "rep0_count": 2})
    # optkey: an OPTIONAL key
    mpo = node("m", OPT, "map", 2, node("key_value", REP, "kv", None,
                                          node("key", OPT, "string", 3), node("value", OPT, "int64", 4)))
    put("optkey", [ID, mpo], 2,
        {"id": _id_col(2),
         "m.key_value.key": [(0, 3, "a"), (0, 0, None)],
         "m.key_value.value": [(0, 3, 1), (0, 0, None)]},
        {"fault": "map key is OPTIONAL", "leaf": "m.key_value.key", "key_repetition": "OPTIONAL",
         "statistics": False})
    # leftover: three rows of li entries in a two-row group
    put("leftover", [ID, LI()], 2,
        {"id": _id_col(2), "li.list.element": [(0, 3, 1), (0, 3, 2), (0, 3, 3)]},
        {"fault": "leftover entries", "leaf": "li.list.element", "rep0_count": 3, "num_rows": 2})
    # corrupt_b: b's page header overwritten
    st = node("st", OPT, "struct", 2, node("a", OPT, "int32", 3), node("b", OPT, "string", 4))
    where = put("corrupt_b", [ID, st], 4,
                {"id": _id_col(4),
                 "st.a": [(0, 2, 5), (0, 0, None), (0, 1, None), (0, 2, 1)],
                 "st.b": [(0, 2, "x"), (0, 0, None), (0, 1, None), (0, 2, "y")]},
                {"fault": "b's page header is garbage", "leaf": "st.b", "intact": "st.a"})
    p = os.path.join(out, "corrupt_b.parquet")
    raw = bytearray(open(p, "rb").read())
    off = where["st.b"][0]
    raw[off:off + 6] = b"\xff" * 6
    open(p, "wb").write(bytes(raw))
    # twolevel: repeated int32 li
    put("twolevel", [ID, node("li", REP, "int32", 2)], 2,
        {"id": _id_col(2), "li": [(0, 1, 1), (1, 1, 2), (0, 1, 3)]},
        {"fault": "legacy two-level list", "leaf": "li", "repetition": "REPEATED"})
    # amp1 / amp50: the same 1,000,000 entries per leaf, in 1 row or in 50 rows
    lsa = node("ls", OPT, "list", 2, node("list", REP, "group", None, node(
        "element", OPT, "struct", 3, node("p", OPT, "int32", 4), node("q", OPT, "int32", 5))))
    for name, rows, per in (("amp1", 1, 1_000_000), ("amp50", 50, 20_000)):
        e = []
        for _ in range(rows):
            e.append((0, 3, None))
            e.extend([(1, 3, None)] * (per - 1))
        put(name, [ID, lsa], rows, {"id": _id_col(rows), "ls.list.element.p": e, "ls.list.element.q": e},
            {"fault": "none", "leaf": "ls.list.element.p", "rows": rows, "elements_per_row": per,
             "entries": rows * per})
    # nm_noids: no field ids anywhere
    st0 = node("st", OPT, "struct", None, node("a", OPT, "int32"), node("b", OPT, "string"))
    li0 = node("li", OPT, "list", None, node("list", REP, "group", None, node("element", OPT, "int32")))
    put("nm_noids", [node("id", REQ, "int64"), st0, li0], 2,
        {"id": _id_col(2), "st.a": [(0, 2, 5), (0, 0, None)], "st.b": [(0, 2, "x"), (0, 0, None)],
         "li.list.element": _list_entries([[1], None])},
        {"fault": "no field ids", "field_ids": 0})
    with open(os.path.join(out, "manifest.json"), "w") as f:
        json.dump(man, f, indent=1, sort_keys=True)
    return man


# ---- verify: each file holds the fault it claims ----------------------------------
def verify(d):
    man = json.load(open(os.path.join(d, "manifest.json")))
    res = {}
    for name in sorted(man):
        c = man[name]
        try:
            ds = describe(os.path.join(d, c["file"]))
            res[name] = _check(name, c, ds)
        except Exception as exc:                       # noqa: BLE001 -- reported, not raised
            res[name] = f"unreadable ({exc})"
    return res


def _check(name, c, ds):
    rg = ds["row_groups"][0]
    col = rg["columns"].get(c.get("leaf"), {})
    lv = col.get("levels", [])
    rep0 = sum(1 for r, _ in lv if r == 0)
    sch = {n["path"]: n for n in ds["schema"]}
    if name == "span_v1":
        pg = [p for p in col["pages"] if p["type"] == "DATA_PAGE"]
        ok = len(pg) == c["pages"] and pg[1]["first_rep"] == c["second_page_first_rep"] and rep0 == c["rows"]
    elif name == "rgstart":
        ok = lv[0][0] == c["first_rep"] and rep0 == c["rep0_count"] == rg["num_rows"]
    elif name in ("absent_el", "absent_key"):
        i = next((k for k in range(1, len(lv)) if lv[k][0] == 1 and lv[k - 1][1] < c["rep_def"] - 1), None)
        ok = i is not None and lv[i] == c["entry"] and lv[i - 1] == c["after"] and rep0 == rg["num_rows"]
    elif name == "sibling":
        q = rg["columns"][c["sibling"]]["levels"]

        def row0(levels):
            n = 0
            for k, (r, _) in enumerate(levels):
                if r == 0 and k > 0:
                    break
                n += 1
            return n
        ok = [row0(lv), row0(q)] == c["row0_counts"] and rep0 == sum(1 for r, _ in q if r == 0) == rg["num_rows"]
    elif name == "optkey":
        ok = sch[c["leaf"]]["repetition"] == c["key_repetition"] and not col["has_statistics"]
    elif name == "leftover":
        ok = rep0 == c["rep0_count"] and rg["num_rows"] == c["num_rows"]
    elif name == "corrupt_b":
        ok = col["pages"] and col["pages"][0]["type"] == "unreadable" and \
            rg["columns"][c["intact"]]["pages"][0]["type"] == "DATA_PAGE"
    elif name == "twolevel":
        ok = sch[c["leaf"]]["repetition"] == c["repetition"] and sch[c["leaf"]]["children"] == 0
    elif name in ("amp1", "amp50"):
        ok = rep0 == c["rows"] == rg["num_rows"] and len(lv) == c["entries"]
    elif name == "nm_noids":
        ok = all(n["field_id"] is None for n in ds["schema"])
    else:
        ok = False
    return "ok" if ok else "mismatch"


def variant(name, path):
    if name != "sibling_null":
        sys.exit(f"unknown variant {name}")
    ls = node("ls", OPT, "list", 2, node("list", REP, "group", None, node(
        "element", OPT, "struct", 3, node("p", OPT, "int32", 4), node("q", OPT, "string", 5))))
    write_parquet(path, [ID, ls], 2,
                  {"id": _id_col(2),
                   "ls.list.element.p": [(0, 4, 1), (0, 4, 3)],
                   "ls.list.element.q": [(0, 0, None), (0, 4, "d")]})


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    cmd, arg = sys.argv[1], sys.argv[2]
    if cmd == "craft":
        craft(arg)
    elif cmd == "describe":
        print(json.dumps(describe(arg, with_levels="--no-levels" not in sys.argv)))
    elif cmd == "verify":
        for k, v in verify(arg).items():
            print(f"{k}={v}")
    elif cmd == "variant" and len(sys.argv) == 4:
        variant(arg, sys.argv[3])
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
