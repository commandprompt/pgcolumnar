#!/usr/bin/env python3
"""Independent oracle for the nested-column suite pair (#2118): test/iceberg_nested.sh
and test/pytest/test_iceberg_nested.py.

Each suite hands this script the LITERAL strings its value arms expect, keyed by arm,
in a JSON file. The script reads the same committed tables (warehouse_nested) without
pgcolumnar, renders every value the way PostgreSQL's record_out and array_out would
print it, and reports each literal that disagrees. So a suite's oracle is held to an
engine that is not ours, and a literal written from the fixture's INTENT rather than
from its bytes goes red here (that is how #2118's B1 was found: row 2's `ls` is a
present, empty list in the file, not NULL).

    crosscheck_nested.py WANTS.json [WAREHOUSE]

WAREHOUSE defaults to warehouse_nested beside this script. Prints one line,
`mismatches: none` or `mismatches: <key> want [..] got [..]; ...`, and the engines
used on stderr. Exit 0 when it compared, 66 (skip) when pyarrow is not importable,
2 on a usage error or an unknown key.

TWO ENGINES. The reference reader below needs only pyarrow (which both CI jobs carry):
it follows metadata -> manifest list -> manifests with a small standard-library Avro
decoder, reads each data file with pyarrow, binds every node by Iceberg field id
against the CURRENT schema, and applies position deletes, deletion vectors and
equality deletes by sequence number. When pyiceberg is importable as well, every
table pyiceberg can open is ALSO read through pyiceberg's own scan, and any
difference between the two engines is reported as a mismatch, so the reference reader
is itself cross-checked wherever pyiceberg runs. pyiceberg cannot open the
hand-encoded delete snapshots (their manifests carry no field-id annotations, which
it requires), so those arms are the reference reader's alone.
"""
import hashlib
import io
import json
import os
import struct
import sys
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))

# ---- the PostgreSQL declarations the suites use (CREATE TYPE ... AS) -------------------
TYPES = {
    "sin": [("x", "bigint")],
    "sfull": [("a", "int"), ("b", "text"), ("inner", "sin")],
    "sba": [("b", "text"), ("a", "int")],
    "sab": [("a", "int"), ("b", "text")],
    "sc": [("c", "int")],
    "salpha": [("alpha", "int")],
    "sbonly": [("b", "text")],
    "salin": [("alpha", "int"), ("inner", "sin")],
    "pq": [("p", "int"), ("q", "text")],
    "kv": [("key", "text"), ("value", "bigint")],
    "vk": [("value", "text"), ("key", "text")],
    "stags": [("tags", "text[]")],
    "srs": [("a", "int"), ("b", "int")],
    "sos": [("rs", "srs")],
    "sx": [("x", "int")],
    "sk": [("k1", "int"), ("k2", "text")],
    "kvsk": [("key", "sk"), ("value", "bigint")],
}
SCALARS = {"int", "bigint", "text", "varchar(1)"}

# ---- the value arms: key -> (kind, metadata, spec) -------------------------------------
# metadata is "<table>/<metadata name>" under WAREHOUSE/db.
V1, EV = "nested/nested_v1", "nested/nested"
ALL5 = [("st", "sfull"), ("li", "int[]"), ("mp", "kv[]"), ("ls", "pq[]"), ("sl", "stags")]
THREE = [("st", "sfull"), ("li", "int[]"), ("mp", "kv[]")]
NCOLS = [("li", "int[]"), ("ls", "pq[]"), ("mp", "kv[]")]
BIGCOLS = [("li", "int[]"), ("st", "sab")]
ARMS = {
    "A1": ("col", V1, (["st"], "sfull")),
    "A2": ("col", V1, (["st", "inner"], "sin")),
    "A3": ("col", V1, (["st"], "sba")),
    "A4": ("col", V1, (["li"], "int[]")),
    "A5": ("col", V1, (["ls"], "pq[]")),
    "A6": ("col", V1, (["sl"], "stags")),
    "A7_MP": ("col", V1, (["mp"], "kv[]")),
    "A7_MS": ("col", V1, (["ms"], "vk[]")),
    "A42": ("col", "nested_skey/nested_skey", (["m"], "kvsk[]")),
    "A36": ("col", "nested_req/nested_req", (["os"], "sos")),
    "A37_RL": ("col", "nested_req/nested_req", (["rl"], "int[]")),
    "A37_RM": ("col", "nested_req/nested_req", (["rm"], "kv[]")),
    "A38": ("col", "nested_req/nested_req", (["rq"], "sx")),
    "A43": ("col", "reqflag/reqflag_req", (["li"], "int[]")),
    "A17B": ("col", "nested_wit/nested_wit", (["sl"], "sc")),
    "A11": ("multi", V1, ALL5),
    "THREE": ("multi", V1, THREE),
    "A16": ("col", EV, (["st"], "salpha")),
    "A17": ("col", EV, (["st"], "sc")),
    "A18": ("col", EV, (["st"], "sbonly")),
    "A19_LI": ("col", EV, (["li"], "bigint[]")),
    "A19_MI": ("col", EV, (["mi"], "kv[]")),
    "A20": ("col", EV, (["st"], "salin")),
    "NWANT_POS": ("multi", "nested/nested_pos", NCOLS),
    "NWANT_EQ": ("multi", "nested/nested_eq", NCOLS),
    "NWANT_DV": ("multi", "nested/nested_dv", NCOLS),
    "A24_DELETED": ("col", "nested/nested_pos", (["lv"], "varchar(1)[]")),
    "SPAN": ("span", "c_span_v1/c_span_v1", None),
    "BIG_MD5_ALL": ("md5", "nested_big/nested_big", BIGCOLS),
    "BIG_MD5_POS": ("md5", "nested_big/nested_big_pos", BIGCOLS),
    "BIG_MD5_EQ": ("md5", "nested_big/nested_big_eq", BIGCOLS),
    "BIG_MD5_DV": ("md5", "nested_big/nested_big_dv", BIGCOLS),
    "BIG_ROW_98": ("cell", "nested_big/nested_big", (98, "li", "int[]")),
    "BIG_ROW_101": ("cell", "nested_big/nested_big", (101, "li", "int[]")),
    "BIG_ST_98": ("cell", "nested_big/nested_big", (98, "st", "sab")),
    "BIG_ST_101": ("cell", "nested_big/nested_big", (101, "st", "sab")),
}


# ---- PostgreSQL output quoting ---------------------------------------------------------
def _record_quote(s):
    # record_out: quote an empty value or one holding " \ ( ) , or whitespace; double " and \
    if s == "" or any(c in '"\\(),' or c.isspace() for c in s):
        return '"' + s.replace("\\", "\\\\").replace('"', '""') + '"'
    return s


def _array_quote(s):
    # array_out: quote an empty value, NULL in any case, or one holding " \ { } , or
    # whitespace; backslash-escape " and \
    if s == "" or s.upper() == "NULL" or any(c in '"\\{},' or c.isspace() for c in s):
        return '"' + s.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return s


def render(v, t):
    """v as PostgreSQL prints a non-NULL value of declared type t."""
    if t.endswith("[]"):
        el = t[:-2]
        return "{" + ",".join("NULL" if e is None else _array_quote(render(e, el)) for e in v) + "}"
    if t in SCALARS:
        return str(v)
    attrs = TYPES[t]
    if isinstance(v, tuple):            # a map entry
        v = {"key": v[0], "value": v[1]}
    out = []
    for name, at in attrs:
        if name not in v:
            raise KeyError(f"attribute {name} of {t} names no field (fields: {sorted(v)})")
        out.append("" if v[name] is None else _record_quote(render(v[name], at)))
    return "(" + ",".join(out) + ")"


# ---- a standard-library Avro object-container reader (null and deflate codecs) ---------
class _Avro:
    def __init__(self, data):
        self.b = io.BytesIO(data)
        self.named = {}

    def long(self):
        n = shift = 0
        while True:
            c = self.b.read(1)[0]
            n |= (c & 0x7F) << shift
            shift += 7
            if not c & 0x80:
                return (n >> 1) ^ -(n & 1)

    def bytes_(self):
        return self.b.read(self.long())

    def read(self, s):
        if isinstance(s, list):
            return self.read(s[self.long()])
        if isinstance(s, str):
            if s in self.named:
                return self.read(self.named[s])
            return {"null": lambda: None, "boolean": lambda: self.b.read(1) != b"\0",
                    "int": self.long, "long": self.long, "string": lambda: self.bytes_().decode(),
                    "bytes": self.bytes_, "float": lambda: struct.unpack("<f", self.b.read(4))[0],
                    "double": lambda: struct.unpack("<d", self.b.read(8))[0]}[s]()
        t = s["type"]
        if t == "record":
            self.named[s["name"]] = s
            return {f["name"]: self.read(f["type"]) for f in s["fields"]}
        if t in ("array", "map"):
            out = [] if t == "array" else {}
            while True:
                n = self.long()
                if n == 0:
                    return out
                if n < 0:
                    n = -n
                    self.long()
                for _ in range(n):
                    if t == "array":
                        out.append(self.read(s["items"]))
                    else:
                        k = self.bytes_().decode()
                        out[k] = self.read(s["values"])
        if t == "fixed":
            self.named[s["name"]] = s
            return self.b.read(s["size"])
        if t == "enum":
            return s["symbols"][self.long()]
        return self.read(t)


def read_avro(path):
    a = _Avro(open(path, "rb").read())
    if a.b.read(4) != b"Obj\x01":
        raise ValueError(f"{path}: not an Avro object container")
    meta = a.read({"type": "map", "values": "bytes"})
    schema, codec = json.loads(meta["avro.schema"]), meta.get("avro.codec", b"null").decode()
    sync = a.b.read(16)
    rows = []
    while True:
        head = a.b.read(1)
        if not head:
            return rows
        a.b.seek(-1, 1)
        n, size = a.long(), a.long()
        block = a.b.read(size)
        if codec == "deflate":
            block = zlib.decompress(block, -15)
        elif codec != "null":
            raise ValueError(f"{path}: codec {codec} not supported here")
        r = _Avro(block)
        for _ in range(n):
            rows.append(r.read(schema))
        if a.b.read(16) != sync:
            raise ValueError(f"{path}: bad sync marker")


# ---- the reference reader --------------------------------------------------------------
def _dv_positions(path, offset, length):
    """Positions in an Iceberg deletion-vector-v1 blob (64-bit portable roaring)."""
    with open(path, "rb") as f:
        f.seek(offset)
        blob = f.read(length)
    if blob[4:8] != b"\xd1\xd3\x39\x64":
        raise ValueError(f"{path}: not a deletion-vector-v1 blob")
    b, pos = blob[8:-4], set()
    nmaps, p = struct.unpack_from("<Q", b, 0)[0], 8
    for _ in range(nmaps):
        hi = struct.unpack_from("<I", b, p)[0]
        p += 4
        cookie = struct.unpack_from("<I", b, p)[0]
        if cookie != 12346:
            raise ValueError(f"{path}: roaring run containers are not decoded here")
        n = struct.unpack_from("<I", b, p + 4)[0]
        hdr = [struct.unpack_from("<HH", b, p + 8 + 4 * i) for i in range(n)]
        offs = [struct.unpack_from("<I", b, p + 8 + 4 * n + 4 * i)[0] for i in range(n)]
        base = p
        end = p
        for (key, card1), off in zip(hdr, offs):
            card = card1 + 1
            q = base + off
            if card <= 4096:
                for i in range(card):
                    pos.add((hi << 32) | (key << 16) | struct.unpack_from("<H", b, q + 2 * i)[0])
                end = max(end, q + 2 * card)
            else:
                for w in range(1024):
                    word = struct.unpack_from("<Q", b, q + 8 * w)[0]
                    for bit in range(64):
                        if word >> bit & 1:
                            pos.add((hi << 32) | (key << 16) | (w * 64 + bit))
                end = max(end, q + 8192)
        p = end
    return pos


def _fid(field):
    md = field.metadata or {}
    v = md.get(b"PARQUET:field_id")
    return None if v is None else int(v)


def _project(it, at, v):
    """Value v of Arrow type at, bound by field id to Iceberg type it."""
    import pyarrow as pa
    if v is None:
        return None
    if isinstance(it, dict) and it["type"] == "struct":
        kids = {_fid(at.field(i)): at.field(i) for i in range(at.num_fields)}
        out = {}
        for f in it["fields"]:
            k = kids.get(f["id"])
            out[f["name"]] = None if k is None else _project(f["type"], k.type, v[k.name])
        return out
    if isinstance(it, dict) and it["type"] == "list":
        return [_project(it["element"], at.value_type, e) for e in v]
    if isinstance(it, dict) and it["type"] == "map":
        assert pa.types.is_map(at)
        return [(_project(it["key"], at.key_type, k), _project(it["value"], at.item_type, x)) for k, x in v]
    return v


class Reader:
    def __init__(self, warehouse):
        self.db = os.path.join(warehouse, "db")
        self.root = json.load(open(os.path.join(warehouse, "expected_nested.json")))["recorded_root"]
        self.cache = {}

    def path(self, p):
        for pre in ("file://" + self.root, self.root):
            if p.startswith(pre):
                return os.path.join(os.path.dirname(self.db), p[len(pre):].lstrip("/"))
        raise ValueError(f"{p} is not under the recorded root {self.root}")

    def metadata(self, name):
        t, m = name.split("/")
        return os.path.join(self.db, t, "metadata", m + ".metadata.json")

    def rows(self, name):
        if name in self.cache:
            return self.cache[name]
        import pyarrow.parquet as pq
        m = json.load(open(self.metadata(name)))
        schema = next(s for s in m["schemas"] if s["schema-id"] == m["current-schema-id"])
        snap = next(s for s in m["snapshots"] if s["snapshot-id"] == m["current-snapshot-id"])
        data, pdel, edel = [], [], []
        for mf in read_avro(self.path(snap["manifest-list"])):
            for e in read_avro(self.path(mf["manifest_path"])):
                if e["status"] == 2:
                    continue
                seq = e.get("sequence_number")
                seq = mf["sequence_number"] if seq is None else seq
                df = e["data_file"]
                (data, pdel, edel)[df["content"]].append((seq, df))
        out = []
        for dseq, df in data:
            path = self.path(df["file_path"])
            t = pq.read_table(path)
            byid = {_fid(f): f for f in t.schema}
            cols = {f.name: t.column(f.name).to_pylist() for f in t.schema}
            gone = set()
            for xseq, x in pdel:
                if xseq < dseq:
                    continue
                if x["file_format"].upper() == "PUFFIN":
                    if self.path(x["referenced_data_file"]) == path:
                        gone |= _dv_positions(self.path(x["file_path"]), x["content_offset"],
                                              x["content_size_in_bytes"])
                else:
                    d = pq.read_table(self.path(x["file_path"])).to_pylist()
                    gone |= {r["pos"] for r in d if self.path(r["file_path"]) == path}
            for i in range(t.num_rows):
                row = {}
                for f in schema["fields"]:
                    af = byid.get(f["id"])
                    row[f["name"]] = None if af is None else _project(f["type"], af.type, cols[af.name][i])
                if i in gone:
                    continue
                dead = False
                for xseq, x in edel:
                    if xseq <= dseq:
                        continue
                    eq = pq.read_table(self.path(x["file_path"]))
                    eids = x["equality_ids"]
                    names = {f["id"]: f["name"] for f in schema["fields"]}
                    efid = {_fid(f): f.name for f in eq.schema}
                    for r in eq.to_pylist():
                        if all(row[names[k]] == r[efid[k]] for k in eids):
                            dead = True
                if not dead:
                    out.append(row)
        out.sort(key=lambda r: r["id"])
        self.cache[name] = out
        return out


def pyiceberg_rows(reader, name):
    """The same table through pyiceberg's own scan, or None when pyiceberg cannot open it."""
    from pyiceberg.io.pyarrow import PyArrowFileIO
    from pyiceberg.serializers import FromInputFile
    from pyiceberg.table import StaticTable

    class IO(PyArrowFileIO):
        def new_input(self, location):
            under = location.startswith(("file://" + reader.root, reader.root))
            return super().new_input(reader.path(location) if under else location)

    fio = IO()
    md = reader.metadata(name)
    try:
        meta = FromInputFile.table_metadata(fio.new_input(md))
        t = StaticTable(identifier=("static",), metadata=meta, metadata_location=md, io=fio, catalog=None)
        rows = t.scan().to_arrow().to_pylist()
    except ValueError as exc:
        if "missing field-id" in str(exc):
            return None
        raise
    return sorted(rows, key=lambda r: r["id"])


# ---- an arm's text, from rows ----------------------------------------------------------
def _get(row, path):
    v = row
    for p in path:
        if v is None:
            return None
        v = v[p]
    return v


def arm_text(kind, spec, rows):
    if kind == "col":
        path, t = spec
        return " | ".join("NULL" if _get(r, path) is None else render(_get(r, path), t) for r in rows)
    if kind == "multi":
        return " | ".join(";".join("N" if r[c] is None else render(r[c], t) for c, t in spec) for r in rows)
    if kind == "md5":
        s = ";".join(f"{r['id']}:" + ":".join("N" if r[c] is None else render(r[c], t) for c, t in spec)
                     for r in rows)
        return hashlib.md5(s.encode()).hexdigest()
    if kind == "cell":
        rid, c, t = spec
        r = next(r for r in rows if r["id"] == rid)
        return "N" if r[c] is None else render(r[c], t)
    if kind == "span":
        out = []
        for r in rows:
            li = r["li"]
            if li is None:
                out.append(f"{r['id']}:N:N:N")
            else:
                out.append(f"{r['id']}:{len(li)}:{render(li[:2], 'int[]')}:{render(li[-2:] if li else [], 'int[]')}")
        return " ".join(out)
    raise ValueError(kind)


def main(argv):
    if len(argv) not in (2, 3):
        print(__doc__.split("\n\n")[2], file=sys.stderr)
        return 2
    try:
        import pyarrow  # noqa: F401
        import pyarrow.parquet  # noqa: F401
    except ImportError:
        print("SKIP: pyarrow is not importable (the reference reader needs it)")
        return 66
    try:
        import pyiceberg  # noqa: F401
        have_pyiceberg = True
    except ImportError:
        have_pyiceberg = False
    wants = json.load(open(argv[1]))
    unknown = sorted(set(wants) - set(ARMS))
    if unknown:
        print(f"unknown arm key(s): {', '.join(unknown)}", file=sys.stderr)
        return 2
    reader = Reader(argv[2] if len(argv) == 3 else os.path.join(HERE, "warehouse_nested"))
    bad, pyice_used = [], set()
    for key in sorted(wants):
        kind, md, spec = ARMS[key]
        got = arm_text(kind, spec, reader.rows(md))
        if got != wants[key]:
            bad.append(f"{key} want [{wants[key]}] got [{got}]")
        if have_pyiceberg:
            prow = pyiceberg_rows(reader, md)
            if prow is not None:
                pyice_used.add(md)
                pgot = arm_text(kind, spec, prow)
                if pgot != got:
                    bad.append(f"{key} engines disagree: reference [{got}] pyiceberg [{pgot}]")
    print("mismatches: " + ("; ".join(bad) if bad else "none"))
    print(f"compared {len(wants)} arm(s) with the reference reader (pyarrow); "
          + (f"pyiceberg also read {len(pyice_used)} table(s)" if have_pyiceberg else "pyiceberg not importable"),
          file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
