#!/usr/bin/env python3
# Generate the Apache Iceberg warehouse for the nested-column suite (#2118):
# test/iceberg_nested.sh and its pytest twin test/pytest/test_iceberg_nested.py.
#
#     gen_iceberg_nested.py OUT [ROOT]      OUT = test/fixtures/iceberg/warehouse_nested
#
# Written once with pyiceberg 0.12.0 and pyarrow 26.0.1 at a STABLE root (ROOT,
# default /tmp/pgc_ice_nested), so every absolute path in the metadata shares one
# recorded root that the reader rebases at read time. The data files are committed
# with the metadata: neither suite needs pyiceberg or pyarrow. Every table is format
# version 2 and uncompressed (write.parquet.compression-codec=uncompressed), so the
# suites' level reader (test/craft_parquet_nested_levels.py describe) can decode the
# levels of every data file without a codec.
#
# Tables (pyiceberg assigns the field ids; the suites read them from the metadata):
#
#   db.nested  id required long; st struct<a int, b string, inner struct<x long>>;
#              li list<int>; mp map<string,long>; ls list<struct<p int, q string>>;
#              ll list<list<int>>; sl struct<tags list<string>>; ms map<string,string>;
#              mi map<string,int>; lv list<string>; lm list<map<string,int>>;
#              ml map<string,list<int>>; lsl list<struct<v list<int>>>.
#              Every node optional but id. File 1, four rows:
#                1  values at every level (sl.tags = [t1,t2], lv = [long])
#                2  NULL at every top level
#                3  st with every field NULL, inner NULL; every list and map empty
#                4  NULLs at the leaves: inner.x NULL, li [NULL,3], mp {z:NULL},
#                   ls [NULL,(NULL,NULL)], ll [[],NULL,[4]], sl.tags NULL
#              nested_v1.metadata.json is the table after file 1.
#              Then the evolution, all by pyiceberg: st.a renamed alpha; st.c and a
#              top-level `added` added; li's element int -> long and mi's value
#              int -> long; st.b dropped, then a NEW st.b added (a new id); st.inner
#              moved first. File 2 (ids 5, 6) is written under that schema:
#              nested.metadata.json.
#              Hand-encoded delete snapshots over file 1 (pyiceberg 0.12 writes no
#              merge-on-read deletes and no v3), each deleting id 1 (position 0),
#              whose lists hold several entries: nested_pos (position delete),
#              nested_eq (equality delete on id), nested_dv (v3 deletion vector).
#   db.nested_req   REQUIRED nodes (#2118 point 1): os optional struct<rs REQUIRED
#              struct<a REQUIRED int, b optional int>>; rl optional list<int>,
#              element REQUIRED; rm optional map<string,long>, value REQUIRED; rq
#              REQUIRED struct<x optional int>. Three rows.
#   db.nested_big   300 rows, ids 0..299, in ONE data file of three 100-row row
#              groups (write.parquet.row-group-limit 100, page-row-limit 64,
#              page-size-bytes 1024). li list<int> and st struct<a int, b string>;
#              row 150's li holds 3,000 elements. nested_big_pos / _eq / _dv delete
#              ids 99 and 100, the last row of row group 0 and the first of row
#              group 1. The md5 oracles come from pyarrow's own read (expected_nested.json).
#   db.nested_wit   sl struct<tags list<string>>: [t1,t2], NULL, [], tags NULL; then
#              sl.c is added (no new file).
#   db.nested_skey  m map<struct<k1 int, k2 string>, long>: {(1,a):10, (NULL,b):NULL}, NULL.
#   db.nested_neg   st struct<a int>, li list<int>, mi map<string,int>, one row with
#              -5 everywhere (the domain arm).
#   db.reqflag      id, n int, li list<int>: (1, NULL, [NULL,3]), (2, 2, [1]).
#              reqflag_req.metadata.json is the same table with n marked required
#              and li's element marked element-required, edited by hand.
#   db.c_<name>     one table per file of craft_parquet_nested_levels.py, the file
#              registered through pyiceberg's own fast append with no statistics
#              (pyiceberg's add_files would read the file, and pyarrow refuses some of
#              them). Their field ids are the crafter's, which equal pyiceberg's own
#              assignment for these schemas (asserted below). c_nm holds the id-less
#              file under a name mapping that maps id and st but not li.
import hashlib
import json
import os
import shutil
import struct
import sys
import zlib

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat
from pyiceberg.schema import Schema, index_by_id
from pyiceberg.typedef import Record
from pyiceberg.types import (IntegerType, ListType, LongType, MapType, NestedField,
                             StringType, StructType)
from pyroaring import BitMap64

OUT = os.path.abspath(sys.argv[1])
ROOT = sys.argv[2] if len(sys.argv) > 2 else "/tmp/pgc_ice_nested"
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", ".."))
import craft_parquet_nested_levels as craft  # noqa: E402

shutil.rmtree(ROOT, ignore_errors=True)
os.makedirs(ROOT)
cat = SqlCatalog("c", uri=f"sqlite:///{ROOT}/cat.db", warehouse=f"file://{ROOT}")
cat.create_namespace("db")
PROPS = {"format-version": "2", "write.parquet.compression-codec": "uncompressed"}
stable = {}                 # stable name -> (table, metadata file written by pyiceberg)
oracle = {"recorded_root": ROOT}


def F(i, n, t, req=False):
    return NestedField(i, n, t, required=req)


def L(i, t, req=False):
    return ListType(i, t, element_required=req)


def M(k, kt, v, vt, req=False):
    return MapType(k, kt, v, vt, value_required=req)


def keep(t, name):
    stable[name] = (t.name()[-1], t.metadata_location.replace("file://", ""))


def append(t, rows):
    t.append(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(t.schema())))


def data_files(t):
    return [(task.file.file_path, task.file.record_count, task.file.file_size_in_bytes)
            for task in t.scan().plan_files()]


S, I, G = StringType(), IntegerType(), LongType()

# ---- db.nested ------------------------------------------------------------------
nested = cat.create_table("db.nested", properties=PROPS, schema=Schema(
    F(1, "id", G, True),
    F(2, "st", StructType(F(20, "a", I), F(21, "b", S), F(22, "inner", StructType(F(23, "x", G))))),
    F(3, "li", L(30, I)),
    F(4, "mp", M(40, S, 41, G)),
    F(5, "ls", L(50, StructType(F(51, "p", I), F(52, "q", S)))),
    F(6, "ll", L(60, L(61, I))),
    F(7, "sl", StructType(F(70, "tags", L(71, S)))),
    F(8, "ms", M(80, S, 81, S)),
    F(9, "mi", M(90, S, 91, I)),
    F(10, "lv", L(100, S)),
    F(11, "lm", L(110, M(111, S, 112, I))),
    F(12, "ml", M(120, S, 121, L(122, I))),
    F(13, "lsl", L(130, StructType(F(131, "v", L(132, I)))))))
append(nested, [
    {"id": 1, "st": {"a": 5, "b": "x", "inner": {"x": 7}}, "li": [1, 2], "mp": [("a", 1), ("b", None)],
     "ls": [{"p": 1, "q": "p"}], "ll": [[1], [2, 3]], "sl": {"tags": ["t1", "t2"]}, "ms": [("k", "v")],
     "mi": [("a", 1)], "lv": ["long"], "lm": [[("a", 1)]], "ml": [("a", [1])], "lsl": [{"v": [1]}]},
    {"id": 2},
    {"id": 3, "st": {"a": None, "b": None, "inner": None}, "li": [], "mp": [], "ls": [], "ll": [],
     "sl": {"tags": []}, "ms": [], "mi": [], "lv": [], "lm": [], "ml": [], "lsl": []},
    {"id": 4, "st": {"a": 1, "b": "y", "inner": {"x": None}}, "li": [None, 3], "mp": [("z", None)],
     "ls": [None, {"p": None, "q": None}], "ll": [[], None, [4]], "sl": {"tags": None},
     "ms": [("k2", None)], "mi": [("b", None)], "lv": ["b", None], "lm": [None], "ml": [("b", None)],
     "lsl": [None]},
])
keep(nested, "nested_v1")
NESTED_FILE1 = data_files(nested)
assert len(NESTED_FILE1) == 1
with nested.update_schema() as u:
    u.rename_column("st.a", "alpha")
    u.add_column(("st", "c"), I)
    u.add_column("added", I)
    u.update_column("li.element", G)
    u.update_column("mi.value", G)
    u.delete_column("st.b")
with nested.update_schema() as u:
    u.add_column(("st", "b"), S)
with nested.update_schema() as u:
    u.move_first("st.inner")
append(nested, [
    {"id": 5, "st": {"inner": {"x": 70}, "alpha": 50, "c": 8, "b": "nb"}, "li": [5000000000],
     "mi": [("c", 5000000000)], "added": 1},
    {"id": 6},
])
keep(nested, "nested")

# ---- db.nested_req --------------------------------------------------------------
req = cat.create_table("db.nested_req", properties=PROPS, schema=Schema(
    F(1, "id", G, True),
    F(2, "os", StructType(F(20, "rs", StructType(F(21, "a", I, True), F(22, "b", I)), True))),
    F(3, "rl", L(30, I, True)),
    F(4, "rm", M(40, S, 41, G, True)),
    F(5, "rq", StructType(F(50, "x", I)), True)))
append(req, [
    {"id": 1, "os": {"rs": {"a": 1, "b": 2}}, "rl": [1, 2], "rm": [("a", 1), ("b", 2)], "rq": {"x": 1}},
    {"id": 2, "os": None, "rl": None, "rm": None, "rq": {"x": None}},
    {"id": 3, "os": {"rs": {"a": 3, "b": None}}, "rl": [], "rm": [], "rq": {"x": 3}},
])
keep(req, "nested_req")

# ---- db.nested_big --------------------------------------------------------------
big = cat.create_table("db.nested_big", properties=dict(PROPS, **{
    "write.parquet.row-group-limit": "100", "write.parquet.page-row-limit": "64",
    "write.parquet.page-size-bytes": "1024"}), schema=Schema(
    F(1, "id", G, True), F(2, "li", L(20, I)), F(3, "st", StructType(F(30, "a", I), F(31, "b", S)))))


def big_row(i):
    if i == 150:
        li = list(range(3000))
    elif i in (98, 99, 100, 101):           # the rows either side of the RG0/RG1 boundary
        li = [i * 10, None, i * 10 + 2]
    elif i % 7 == 0:
        li = None
    else:
        li = [None if (i + k) % 5 == 0 else i * 10 + k for k in range(i % 4)]
    st = None if i % 5 == 0 else {"a": None if i % 3 == 0 else i, "b": f"s{i}"}
    return {"id": i, "li": li, "st": st}


append(big, [big_row(i) for i in range(300)])
keep(big, "nested_big")
BIG_FILE = data_files(big)
assert len(BIG_FILE) == 1


def pg_array(v):
    return "{" + ",".join("NULL" if x is None else str(x) for x in v) + "}"


def pg_st(v):
    return "(" + ("" if v["a"] is None else str(v["a"])) + "," + ("" if v["b"] is None else v["b"]) + ")"


def big_md5(rows, skip=()):
    # md5(string_agg(id || ':' || coalesce(li::text, 'N') || ':' || coalesce(st::text, 'N'), ';' ORDER BY id))
    parts = []
    for r in sorted(rows, key=lambda r: r["id"]):
        if r["id"] in skip:
            continue
        parts.append(f"{r['id']}:{'N' if r['li'] is None else pg_array(r['li'])}:"
                     f"{'N' if r['st'] is None else pg_st(r['st'])}")
    return hashlib.md5(";".join(parts).encode()).hexdigest()


got = pq.read_table(os.path.join(ROOT, BIG_FILE[0][0].replace(f"file://{ROOT}/", ""))).to_pylist()
md = pq.ParquetFile(os.path.join(ROOT, BIG_FILE[0][0].replace(f"file://{ROOT}/", ""))).metadata
oracle["nested_big"] = {"rows": len(got), "row_groups": md.num_row_groups,
                        "md5_all": big_md5(got), "md5_without_99_100": big_md5(got, (99, 100)),
                        "row_98": pg_array(got[98]["li"]) if got[98]["li"] is not None else None,
                        "row_101": pg_array(got[101]["li"]) if got[101]["li"] is not None else None,
                        "st_98": pg_st(got[98]["st"]) if got[98]["st"] else None,
                        "st_101": pg_st(got[101]["st"]) if got[101]["st"] else None}
assert [r["id"] for r in got] == list(range(300))

# ---- db.nested_wit, db.nested_skey, db.nested_neg, db.reqflag -----------------------
wit = cat.create_table("db.nested_wit", properties=PROPS, schema=Schema(
    F(1, "id", G, True), F(2, "sl", StructType(F(20, "tags", L(21, S))))))
append(wit, [{"id": 1, "sl": {"tags": ["t1", "t2"]}}, {"id": 2, "sl": None},
             {"id": 3, "sl": {"tags": []}}, {"id": 4, "sl": {"tags": None}}])
with wit.update_schema() as u:
    u.add_column(("sl", "c"), I)
keep(wit, "nested_wit")

skey = cat.create_table("db.nested_skey", properties=PROPS, schema=Schema(
    F(1, "id", G, True), F(2, "m", M(20, StructType(F(22, "k1", I), F(23, "k2", S)), 21, G))))
append(skey, [{"id": 1, "m": [({"k1": 1, "k2": "a"}, 10), ({"k1": None, "k2": "b"}, None)]},
              {"id": 2, "m": None}])
keep(skey, "nested_skey")

neg = cat.create_table("db.nested_neg", properties=PROPS, schema=Schema(
    F(1, "id", G, True), F(2, "st", StructType(F(20, "a", I))), F(3, "li", L(30, I)), F(4, "mi", M(40, S, 41, I))))
append(neg, [{"id": 1, "st": {"a": -5}, "li": [-5], "mi": [("k", -5)]}])
keep(neg, "nested_neg")

rf = cat.create_table("db.reqflag", properties=PROPS, schema=Schema(
    F(1, "id", G, True), F(2, "n", I), F(3, "li", L(30, I))))
append(rf, [{"id": 1, "n": None, "li": [None, 3]}, {"id": 2, "n": 2, "li": [1]}])
keep(rf, "reqflag")

# ---- the crafted files, each in a table of its own ------------------------------------
CR = os.path.join(ROOT, "crafted")
man = craft.craft(CR)
ID = F(1, "id", G, True)
LI = F(2, "li", L(3, I))
CRAFT_SCHEMAS = {
    "span_v1": [ID, LI], "rgstart": [ID, LI], "absent_el": [ID, LI], "leftover": [ID, LI],
    "twolevel": [ID, LI],
    "absent_key": [ID, F(2, "m", M(3, S, 4, G))], "optkey": [ID, F(2, "m", M(3, S, 4, G))],
    "sibling": [ID, F(2, "ls", L(3, StructType(F(4, "p", I), F(5, "q", S))))],
    "corrupt_b": [ID, F(2, "st", StructType(F(3, "a", I), F(4, "b", S)))],
    "amp1": [ID, F(2, "ls", L(3, StructType(F(4, "p", I), F(5, "q", I))))],
    "amp50": [ID, F(2, "ls", L(3, StructType(F(4, "p", I), F(5, "q", I))))],
    "nm_noids": [ID, F(2, "st", StructType(F(4, "a", I), F(5, "b", S))), F(3, "li", L(6, I))],
}
NAME_MAPPING = json.dumps([{"field-id": 1, "names": ["id"]},
                           {"field-id": 2, "names": ["st"], "fields": [{"field-id": 4, "names": ["a"]},
                                                                      {"field-id": 5, "names": ["b"]}]}])
for name, fields in CRAFT_SCHEMAS.items():
    tname = "c_nm" if name == "nm_noids" else f"c_{name}"
    props = dict(PROPS)
    if name == "nm_noids":
        props["schema.name-mapping.default"] = NAME_MAPPING
    t = cat.create_table(f"db.{tname}", schema=Schema(*fields), properties=props)
    assert index_by_id(t.schema()) == index_by_id(Schema(*fields)), name   # pyiceberg kept the crafter's ids
    dst_dir = os.path.join(ROOT, "db", tname, "data")
    os.makedirs(dst_dir, exist_ok=True)
    dst = os.path.join(dst_dir, man[name]["file"])
    shutil.copy(os.path.join(CR, man[name]["file"]), dst)
    df = DataFile.from_args(content=DataFileContent.DATA, file_path=f"file://{dst}", file_format=FileFormat.PARQUET,
                            partition=Record(), record_count=man[name]["rows"],
                            file_size_in_bytes=os.path.getsize(dst))
    df.spec_id = 0
    with t.transaction() as tx:
        with tx.update_snapshot().fast_append() as fa:
            fa.append_data_file(df)
    t = cat.load_table(f"db.{tname}")
    keep(t, tname)

# ---- copy out the tables, under their stable metadata names only ---------------------
shutil.rmtree(OUT, ignore_errors=True)
tables = sorted({t for t, _ in stable.values()})
for t in tables:
    shutil.copytree(os.path.join(ROOT, "db", t), os.path.join(OUT, "db", t))
    mdir = os.path.join(OUT, "db", t, "metadata")
    for f in os.listdir(mdir):
        if f.endswith(".metadata.json"):
            os.remove(os.path.join(mdir, f))
for name, (t, src) in stable.items():
    shutil.copy(src, os.path.join(OUT, "db", t, "metadata", f"{name}.metadata.json"))
shutil.copy(os.path.join(CR, "manifest.json"), os.path.join(OUT, "crafted_manifest.json"))

# ---- reqflag_req: required flags over an OPTIONAL file (#2118 point 7) -----------------
rmd = json.load(open(stable["reqflag"][1]))
for sc in rmd["schemas"]:
    for f in sc["fields"]:
        if f["name"] == "n":
            f["required"] = True
        if f["name"] == "li":
            f["type"]["element-required"] = True
json.dump(rmd, open(os.path.join(OUT, "db", "reqflag", "metadata", "reqflag_req.metadata.json"), "w"), indent=1)


# ---- hand-encoded delete snapshots (as gen_delete_fixture.py encodes them) -----------
def zz(n):
    u = (n << 1) ^ (n >> 63)
    out = bytearray()
    while True:
        b = u & 0x7f
        u >>= 7
        out.append(b | 0x80 if u else b)
        if not u:
            return bytes(out)


def s(bs):
    return zz(len(bs)) + bs


def ocf(schema_json, records):
    sync = b"\x00" * 16
    meta = zz(2) + s(b"avro.schema") + s(schema_json) + s(b"avro.codec") + s(b"null") + zz(0)
    body = b"".join(records)
    return b"Obj\x01" + meta + sync + zz(len(records)) + zz(len(body)) + body + sync


ENTRY = json.dumps({"type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int"},
    {"name": "sequence_number", "type": ["null", "long"]},
    {"name": "data_file", "type": {"type": "record", "name": "df", "fields": [
        {"name": "content", "type": "int"},
        {"name": "file_path", "type": "string"},
        {"name": "file_format", "type": "string"},
        {"name": "record_count", "type": "long"},
        {"name": "file_size_in_bytes", "type": "long"},
        {"name": "equality_ids", "type": ["null", {"type": "array", "items": "int"}]},
        {"name": "referenced_data_file", "type": ["null", "string"]},
        {"name": "content_offset", "type": ["null", "long"]},
        {"name": "content_size_in_bytes", "type": ["null", "long"]}]}}]}).encode()
MFILE = json.dumps({"type": "record", "name": "manifest_file", "fields": [
    {"name": n, "type": t} for n, t in (
        ("manifest_path", "string"), ("manifest_length", "long"), ("partition_spec_id", "int"),
        ("content", "int"), ("sequence_number", "long"), ("min_sequence_number", "long"),
        ("added_snapshot_id", "long"), ("added_files_count", "int"), ("existing_files_count", "int"),
        ("deleted_files_count", "int"), ("added_rows_count", "long"), ("existing_rows_count", "long"),
        ("deleted_rows_count", "long"))]}).encode()


def entry(seq, content, path, fmt, rows, size, eq_ids=None, ref=None, coff=None, csize=None):
    def opt(v, enc):
        return zz(0) if v is None else zz(1) + enc(v)
    eqb = zz(0) if eq_ids is None else zz(1) + zz(len(eq_ids)) + b"".join(zz(i) for i in eq_ids) + zz(0)
    return zz(1) + zz(1) + zz(seq) + zz(content) + s(path.encode()) + s(fmt.encode()) + zz(rows) + zz(size) + \
        eqb + opt(ref, lambda v: s(v.encode())) + opt(coff, zz) + opt(csize, zz)


def mfile(path, length, content, seq, snap, files, rows):
    return s(path.encode()) + zz(length) + zz(0) + zz(content) + zz(seq) + zz(seq) + zz(snap) + \
        zz(files) + zz(0) + zz(0) + zz(rows) + zz(0) + zz(0)


def delete_variant(table, base, tag, kind, positions):
    """A one-snapshot metadata over the base metadata's data file: the data at
    sequence number 1 and one delete at 2. kind pos | eq | dv."""
    meta = json.load(open(stable[base][1]))
    loc = meta["location"]
    tdir = os.path.join(OUT, "db", table)
    (dpath, drows, dsize), = data_files(cat.load_table(f"db.{table}")) if base != "nested_v1" else NESTED_FILE1
    snap = 4242000000000000 + len(tag)
    if kind == "pos":
        name = f"posdel-{tag}.parquet"
        pq.write_table(pa.table({"file_path": pa.array([dpath] * len(positions)), "pos": pa.array(positions, pa.int64())},
                                schema=pa.schema([pa.field("file_path", pa.string(), False,
                                                           {b"PARQUET:field_id": b"2147483546"}),
                                                  pa.field("pos", pa.int64(), False,
                                                           {b"PARQUET:field_id": b"2147483545"})])),
                       os.path.join(tdir, "data", name))
        dfile = f"{loc}/data/{name}"
        rec = entry(2, 1, dfile, "PARQUET", len(positions), os.path.getsize(os.path.join(tdir, "data", name)))
    elif kind == "eq":
        name = f"eqdel-{tag}.parquet"
        ids = positions if table == "nested_big" else [p + 1 for p in positions]
        pq.write_table(pa.table({"id": pa.array(ids, pa.int64())},
                                schema=pa.schema([pa.field("id", pa.int64(), False, {b"PARQUET:field_id": b"1"})])),
                       os.path.join(tdir, "data", name))
        dfile = f"{loc}/data/{name}"
        rec = entry(2, 2, dfile, "PARQUET", len(ids), os.path.getsize(os.path.join(tdir, "data", name)), eq_ids=[1])
    else:
        name = f"dv-{tag}.puffin"
        vec = BitMap64(positions).serialize()
        body = b"\xD1\xD3\x39\x64" + vec
        blob = struct.pack(">I", len(body)) + body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)
        payload = json.dumps({"blobs": [{"type": "deletion-vector-v1", "fields": [], "snapshot-id": -1,
                                         "sequence-number": -1, "offset": 4, "length": len(blob),
                                         "properties": {"referenced-data-file": dpath,
                                                        "cardinality": str(len(positions))}}]}).encode()
        pf = b"PFA1" + blob + b"PFA1" + payload + struct.pack("<i", len(payload)) + b"\x00\x00\x00\x00" + b"PFA1"
        open(os.path.join(tdir, "data", name), "wb").write(pf)
        dfile = f"{loc}/data/{name}"
        rec = entry(2, 1, dfile, "PUFFIN", len(positions), len(pf), ref=dpath, coff=4, csize=len(blob))
    mdir = os.path.join(tdir, "metadata")
    dm = ocf(ENTRY, [entry(1, 0, dpath, "PARQUET", drows, dsize)])
    xm = ocf(ENTRY, [rec])
    open(os.path.join(mdir, f"data-manifest-{tag}.avro"), "wb").write(dm)
    open(os.path.join(mdir, f"delete-manifest-{tag}.avro"), "wb").write(xm)
    sync = b"\x00" * 16
    ml = b"Obj\x01" + zz(2) + s(b"avro.schema") + s(MFILE) + s(b"avro.codec") + s(b"null") + zz(0) + sync
    for r in (mfile(f"{loc}/metadata/data-manifest-{tag}.avro", len(dm), 0, 1, snap, 1, drows),
              mfile(f"{loc}/metadata/delete-manifest-{tag}.avro", len(xm), 1, 2, snap, 1, 0)):
        ml += zz(1) + zz(len(r)) + r + sync
    open(os.path.join(mdir, f"manifest-list-{tag}.avro"), "wb").write(ml)
    meta["format-version"] = 3 if kind == "dv" else 2
    if kind == "dv":
        meta["next-row-id"] = 0
    meta["current-snapshot-id"] = snap
    meta["last-sequence-number"] = 2
    meta["snapshots"] = [{"snapshot-id": snap, "sequence-number": 2, "timestamp-ms": 1700000000000,
                          "manifest-list": f"{loc}/metadata/manifest-list-{tag}.avro",
                          "summary": {"operation": "overwrite"}, "schema-id": meta["current-schema-id"]}]
    meta["snapshot-log"] = [{"snapshot-id": snap, "timestamp-ms": 1700000000000}]
    meta["refs"] = {"main": {"snapshot-id": snap, "type": "branch"}}
    meta["metadata-log"] = []
    json.dump(meta, open(os.path.join(mdir, f"{tag}.metadata.json"), "w"), indent=1)


for kind in ("pos", "eq", "dv"):
    delete_variant("nested", "nested_v1", f"nested_{kind}", kind, [0])
    delete_variant("nested_big", "nested_big", f"nested_big_{kind}", kind, [99, 100])

with open(os.path.join(OUT, "expected_nested.json"), "w") as f:
    json.dump(oracle, f, indent=1, sort_keys=True)
print(json.dumps(oracle, indent=1))
print("tables:", tables)
