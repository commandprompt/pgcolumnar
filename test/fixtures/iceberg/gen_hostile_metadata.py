#!/usr/bin/env python3
# Generate, AT TEST TIME, the Apache Iceberg tables of the hostile-metadata suite
# (#2434): what a table's metadata can make one backend hold or do, from KB of
# input, must be bounded by what the scan reads.
#
# Both harnesses run this file (test/iceberg_hostile_metadata.sh and
# test/pytest/test_iceberg_hostile_metadata.py), the way both run
# gen_posdel_memory.py. It is fixture data, not either harness. The Parquet files
# are real pyarrow files with real field ids; the manifests, manifest lists,
# Puffin files and metadata.json files are hand-encoded, so every sequence number
# and every byte a reader trusts is exact. The deletion vectors are hand-encoded
# portable roaring bitmaps, because pyroaring is not a test dependency.
#
#   gen_hostile_metadata.py OUT
#
# writes the warehouse under OUT/db/t, recorded at its real location (nothing to
# rebase), and prints one "key<TAB>value" line per fact the suites assert.
#
# Every table reads data file d.parquet, ids 1..5 at positions 0..4, at sequence
# number 1 unless stated:
#   base       the data file alone: ids 1..5 (the control of the memory arms)
#   datatwice  the data file listed twice: ids 1..5, each twice
# MANIFESTS (item 1):
#   rep1       plus one listing of big.avro, REP_ENTRIES removed (status 2)
#              entries that name no file: ids 1..5
#   rep8       plus eight listings of big.avro: ids 1..5
# DELETION VECTORS (items 2 and 3), format-version 3, all at sequence number 2:
#   dvctl      one vector on d.parquet naming positions 1 and 4: ids 1,3,4
#   dvall      one vector naming all five positions: no rows
#   dvfake     dvctl plus FAKE_DVS vectors, in the same Puffin file, each naming
#              FAKE_POSITIONS positions of a data file the snapshot does not
#              have: ids 1,3,4
#   dvpast     one vector naming positions 1 and 4 and PAST_POSITIONS more, all
#              at or past the data file's 5 rows: ids 1,3,4
#   dvrepeat   one vector naming position 1 six times, more than the file's 5
#              rows: refused
#   dvmany     plus MANY_FILES one-row data files, m000..m299 (ids 1000..1299),
#              each with a vector naming its one row, all in one Puffin file:
#              ids 1..5
# DELETE FILES (item 5):
#   pd1        position-delete file pd.parquet, PD_ROWS rows naming d.parquet:
#              position 1, then positions 5.. past its rows; listed once, seq 2:
#              ids 1,3,4,5
#   pd4        the same file listed four times, at seqs 2, 3, 4 and 2
#   pdseq      the data file at seq 3, pdsmall.parquet (position 1) listed at
#              seq 2 and then at seq 4: the seq-4 listing applies, ids 1,3,4,5
#   eq4        equality-delete file eq.parquet (id = 3) listed four times at
#              seq 2: ids 1,2,4,5
# JSON (item 4), each the base table's metadata with one extra key:
#   jsonmany   JSON_MANY empty arrays, over the 1,000,000-container budget
#   jsonnear   JSON_NEAR empty arrays, under it: ids 1..5
#   jsonzeros  JSON_ZEROS zeros, about 60 MB, over the 8,000,000-value budget
#   jsonvalues JSON_VALUES nulls, about 40 MB, just over the 8,000,000-value
#              budget and under the 1,000,000-container one: refused at the
#              default, ids 1..5 with pgcolumnar.iceberg_json_max_values raised
import json
import os
import shutil
import struct
import sys
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

OUT = sys.argv[1]
T = os.path.join(os.path.abspath(OUT), "db", "t")
LOC = "file://" + T
DATA = T + "/data"
MD = T + "/metadata"
shutil.rmtree(os.path.join(OUT, "db"), ignore_errors=True)
os.makedirs(DATA)
os.makedirs(MD)

REP_ENTRIES = 150000
FAKE_DVS = 16
FAKE_CONTAINERS = 16            # 65536 positions each: 1,048,576 a vector
PAST_CONTAINERS = 64            # 4,194,304 positions past the file's rows
MANY_FILES = 300
PD_ROWS = 2000000
JSON_MANY = 1000100
JSON_NEAR = 990000
JSON_ZEROS = 30000000
JSON_VALUES = 8000100
SNAP = 7766554433221100


def zz(n):
    u = (n << 1) ^ (n >> 63) if n < 0 else (n << 1)
    out = bytearray()
    while True:
        b = u & 0x7f
        u >>= 7
        out.append(b | 0x80 if u else b)
        if not u:
            break
    return bytes(out)


def s(bs):
    if isinstance(bs, str):
        bs = bs.encode()
    return zz(len(bs)) + bs


def ocf(schema_json, records):
    sync = b"\x00" * 16
    meta = zz(2) + s(b"avro.schema") + s(schema_json) + s(b"avro.codec") + s(b"null") + zz(0)
    body = b"".join(records)
    return b"Obj\x01" + meta + sync + zz(len(records)) + zz(len(body)) + body + sync


ENTRY_SCHEMA = json.dumps({"type": "record", "name": "manifest_entry", "fields": [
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

# a manifest of removed entries only: status, nothing else
STATUS_SCHEMA = json.dumps({"type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int"}]}).encode()

MFILE_SCHEMA = json.dumps({"type": "record", "name": "manifest_file", "fields": [
    {"name": "manifest_path", "type": "string"},
    {"name": "manifest_length", "type": "long"},
    {"name": "partition_spec_id", "type": "int"},
    {"name": "content", "type": "int"},
    {"name": "sequence_number", "type": "long"},
    {"name": "min_sequence_number", "type": "long"},
    {"name": "added_snapshot_id", "type": "long"},
    {"name": "added_files_count", "type": "int"},
    {"name": "existing_files_count", "type": "int"},
    {"name": "deleted_files_count", "type": "int"},
    {"name": "added_rows_count", "type": "long"},
    {"name": "existing_rows_count", "type": "long"},
    {"name": "deleted_rows_count", "type": "long"}]}).encode()


def opt(b):
    return zz(0) if b is None else zz(1) + b


def entry(seq, content, path, rows, fmt="PARQUET", size=1000, eq=None,
          ref=None, coff=None, csize=None):
    eqb = zz(0) if eq is None else zz(1) + zz(len(eq)) + b"".join(zz(i) for i in eq) + zz(0)
    return zz(1) + zz(1) + zz(seq) + zz(content) + s(path) + s(fmt) + zz(rows) + zz(size) + \
        eqb + opt(None if ref is None else s(ref)) + \
        opt(None if coff is None else zz(coff)) + opt(None if csize is None else zz(csize))


def mfile(path, content, seq, files):
    return s(path) + zz(1000) + zz(0) + zz(content) + zz(seq) + zz(seq) + \
        zz(SNAP) + zz(files) + zz(0) + zz(0) + zz(0) + zz(0) + zz(0)


def manifest(name, entries, schema=ENTRY_SCHEMA):
    open(f"{MD}/{name}.avro", "wb").write(ocf(schema, entries))
    return f"{LOC}/metadata/{name}.avro"


def metadata(name, version=2, seq=4, extra=None):
    schema = {"schema-id": 0, "type": "struct",
              "fields": [{"id": 1, "name": "id", "required": False, "type": "long"}]}
    md = {"format-version": version, "location": LOC, "current-schema-id": 0,
          "schemas": [schema], "default-spec-id": 0,
          "partition-specs": [{"spec-id": 0, "fields": []}],
          "current-snapshot-id": SNAP, "last-sequence-number": seq,
          "snapshots": [{"snapshot-id": SNAP, "sequence-number": seq, "timestamp-ms": 0,
                         "manifest-list": f"{LOC}/metadata/{name}-list.avro",
                         "summary": {"operation": "overwrite"}, "schema-id": 0}]}
    if version >= 3:
        md["next-row-id"] = 0
    text = json.dumps(md, separators=(",", ":"))
    if extra is not None:
        text = text[:-1] + "," + extra + "}"
    open(f"{MD}/{name}.metadata.json", "w").write(text)


def table(name, lists, version=2, extra=None):
    """lists: (manifest location, content, seq, files) in manifest-list order"""
    open(f"{MD}/{name}-list.avro", "wb").write(
        ocf(MFILE_SCHEMA, [mfile(p, c, q, f) for p, c, q, f in lists]))
    metadata(name, version=version, extra=extra)


DSCHEMA = pa.schema([pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"1"})])
PSCHEMA = pa.schema([
    pa.field("file_path", pa.string(), nullable=False,
             metadata={b"PARQUET:field_id": b"2147483546"}),
    pa.field("pos", pa.int64(), nullable=False,
             metadata={b"PARQUET:field_id": b"2147483545"})])


def write_ids(name, ids):
    pq.write_table(pa.table({"id": pa.array(ids, pa.int64())}, schema=DSCHEMA),
                   os.path.join(DATA, name))


def write_posdel(name, paths, poss):
    pq.write_table(pa.table({"file_path": pa.array(paths, pa.string()),
                             "pos": pa.array(poss, pa.int64())}, schema=PSCHEMA),
                   os.path.join(DATA, name), row_group_size=262144)


facts = []
D = DATA + "/d.parquet"
write_ids("d.parquet", [1, 2, 3, 4, 5])
data_m = manifest("data", [entry(1, 0, "file://" + D, 5)])
DATA_LIST = (data_m, 0, 1, 1)

table("base", [DATA_LIST])
table("datatwice", [DATA_LIST, DATA_LIST])

# ---- item 1: one manifest listed many times ----------------------------------
big = manifest("big", [zz(2)] * REP_ENTRIES, schema=STATUS_SCHEMA)
table("rep1", [DATA_LIST, (big, 0, 1, 0)])
table("rep8", [DATA_LIST] + [(big, 0, 1, 0)] * 8)
facts += [("rep_entries", REP_ENTRIES)]


# ---- items 2 and 3: deletion vectors -----------------------------------------
def roaring_array(values):
    """one 32-bit bucket (key 0), one array container holding values as given"""
    v = struct.pack("<Q", 1) + struct.pack("<I", 0)
    v += struct.pack("<II", 12346, 1)               # no-run cookie, one container
    v += struct.pack("<HH", 0, len(values) - 1)     # key 0, cardinality - 1
    v += struct.pack("<I", 16)                      # offset header
    v += b"".join(struct.pack("<H", x) for x in values)
    return v


def roaring_runs(first, keys):
    """an array container at key 0 holding `first`, then a full run container
    (65536 positions) at each of keys 1..keys: positions 65536 and up"""
    n = 1 + keys
    v = struct.pack("<Q", 1) + struct.pack("<I", 0)
    v += struct.pack("<I", 12347 | ((n - 1) << 16))
    runbits = bytearray((n + 7) // 8)
    for i in range(1, n):
        runbits[i // 8] |= 1 << (i % 8)
    v += bytes(runbits)
    v += struct.pack("<HH", 0, len(first) - 1)
    for k in range(1, n):
        v += struct.pack("<HH", k, 65535)
    if n >= 4:
        v += b"\x00" * (4 * n)                      # offset header, skipped
    v += b"".join(struct.pack("<H", x) for x in first)
    for k in range(1, n):
        v += struct.pack("<HHH", 1, 0, 65535)       # one run: 0 .. 65535
    return v, len(first) + keys * 65536


def blob(vec):
    body = b"\xD1\xD3\x39\x64" + vec
    return struct.pack(">I", len(body)) + body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)


def puffin(name, vectors):
    """vectors: (referenced data file, roaring bytes, cardinality) -> one entry
    per vector, all in Puffin file NAME"""
    pf = b"PFA1"
    metas, ents = [], []
    for ref, vec, card in vectors:
        b = blob(vec)
        off = len(pf)
        pf += b
        metas.append({"type": "deletion-vector-v1", "fields": [], "snapshot-id": -1,
                      "sequence-number": -1, "offset": off, "length": len(b),
                      "properties": {"referenced-data-file": ref, "cardinality": str(card)}})
        ents.append((ref, card, off, len(b)))
    payload = json.dumps({"blobs": metas}).encode()
    pf += b"PFA1" + payload + struct.pack("<i", len(payload)) + b"\x00\x00\x00\x00" + b"PFA1"
    open(f"{DATA}/{name}", "wb").write(pf)
    return [entry(2, 1, f"{LOC}/data/{name}", card, fmt="PUFFIN", size=len(pf),
                  ref=ref, coff=off, csize=ln) for ref, card, off, ln in ents]


def dv_table(name, data_lists, vectors):
    dm = manifest(name + "-dv", puffin(name + ".puffin", vectors))
    table(name, data_lists + [(dm, 1, 2, len(vectors))], version=3)


REF = "file://" + D
dv_table("dvctl", [DATA_LIST], [(REF, roaring_array([1, 4]), 2)])
dv_table("dvall", [DATA_LIST], [(REF, roaring_array([0, 1, 2, 3, 4]), 5)])
fake_vec, fake_card = roaring_runs([0], FAKE_CONTAINERS)
dv_table("dvfake", [DATA_LIST], [(REF, roaring_array([1, 4]), 2)] +
         [(f"{LOC}/data/fake{k:02d}.parquet", fake_vec, fake_card) for k in range(FAKE_DVS)])
past_vec, past_card = roaring_runs([1, 4], PAST_CONTAINERS)
dv_table("dvpast", [DATA_LIST], [(REF, past_vec, past_card)])
dv_table("dvrepeat", [DATA_LIST], [(REF, roaring_array([1] * 6), 6)])
many = []
for i in range(MANY_FILES):
    write_ids(f"m{i:03d}.parquet", [1000 + i])
many_m = manifest("many", [entry(1, 0, f"{LOC}/data/m{i:03d}.parquet", 1) for i in range(MANY_FILES)])
dv_table("dvmany", [DATA_LIST, (many_m, 0, 1, MANY_FILES)],
         [(f"{LOC}/data/m{i:03d}.parquet", roaring_array([0]), 1) for i in range(MANY_FILES)])
facts += [("fake_dvs", FAKE_DVS), ("fake_positions", fake_card), ("past_positions", past_card),
          ("many_files", MANY_FILES)]

# ---- item 5: delete files listed more than once --------------------------------
write_posdel("pd.parquet", [D] * PD_ROWS, [1] + list(range(5, 5 + PD_ROWS - 1)))
pd_entry = lambda q: entry(q, 1, f"{LOC}/data/pd.parquet", PD_ROWS)  # noqa: E731
table("pd1", [DATA_LIST, (manifest("pd1-del", [pd_entry(2)]), 1, 2, 1)])
table("pd4", [DATA_LIST, (manifest("pd4-del", [pd_entry(q) for q in (2, 3, 4, 2)]), 1, 4, 4)])
write_posdel("pdsmall.parquet", [D], [1])
data3 = manifest("data3", [entry(3, 0, "file://" + D, 5)])
table("pdseq", [(data3, 0, 3, 1),
                (manifest("pdseq-del", [entry(q, 1, f"{LOC}/data/pdsmall.parquet", 1)
                                        for q in (2, 4)]), 1, 4, 2)])
write_ids("eq.parquet", [3])
table("eq4", [DATA_LIST, (manifest("eq4-del", [entry(2, 2, f"{LOC}/data/eq.parquet", 1, eq=[1])] * 4),
                          1, 2, 4)])
facts += [("pd_rows", PD_ROWS)]

# ---- item 4: JSON documents that inflate -----------------------------------------
metadata_list = open(f"{MD}/base-list.avro", "rb").read()
for name, extra in (("jsonmany", '"pgc-pad":[' + ",".join(["[]"] * JSON_MANY) + "]"),
                    ("jsonnear", '"pgc-pad":[' + ",".join(["[]"] * JSON_NEAR) + "]"),
                    ("jsonzeros", '"pgc-pad":[' + "0," * (JSON_ZEROS - 1) + "0]"),
                    ("jsonvalues", '"pgc-pad":[' + "null," * (JSON_VALUES - 1) + "null]")):
    open(f"{MD}/{name}-list.avro", "wb").write(metadata_list)
    metadata(name, extra=extra)
facts += [("json_many", JSON_MANY), ("json_near", JSON_NEAR), ("json_zeros", JSON_ZEROS),
          ("json_values", JSON_VALUES),
          ("jsonzeros_bytes", os.path.getsize(f"{MD}/jsonzeros.metadata.json"))]

for k, v in facts:
    print(f"{k}\t{v}")
