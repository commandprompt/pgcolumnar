#!/usr/bin/env python3
# Generate, AT TEST TIME, the Apache Iceberg tables of the position-delete memory
# suite (#2126): iceberg_scan must hold position deletes in memory near the size
# of the positions themselves, not one allocation and one path copy per row.
#
# Both harnesses run this file (test/iceberg_pos_delete_memory.sh and
# test/pytest/test_iceberg_pos_delete_memory.py), the way both run
# test/arrow_codec_fixtures.py. It is fixture data, not either harness. The
# Parquet files are real pyarrow files with real field ids; the manifests, the
# manifest lists and the metadata.json files are hand-encoded Avro and JSON, as
# in gen_posdel_many.py, so every sequence number is exact. The deletion vectors
# are hand-encoded portable roaring bitmaps (array containers) in hand-built
# Puffin files, because pyroaring is not a test dependency.
#
#   gen_posdel_memory.py OUT N
#
# writes the warehouse under OUT/db/t, recorded at its real location (nothing to
# rebase), and prints one "key<TAB>value" line per fact the suites assert.
#
# THE MEMORY TABLES share one data file, big.parquet, of N + 5 rows (ids 0..N+4):
#   nodel.metadata.json   no delete manifest: the control, N + 5 rows
#   big.metadata.json     posdel-big.parquet, N rows naming big.parquet at
#                         positions N-1 down to 0 (descending, so unsorted):
#                         ids N..N+4 survive
#   other.metadata.json   posdel-other.parquet, N rows naming elsewhere.parquet,
#                         which is not in the snapshot: all N + 5 rows survive
#
# THE CORRECTNESS TABLES share three 10-row data files whose paths differ only
# in their last character: rowsA (seq 1, ids 0..9, recorded file://), rowsB
# (seq 3, ids 100..109, bare) and rowsC (seq 5, ids 200..209, file://), and
# these position-delete files, in this manifest order:
#   pd1 seq 2  A7 B1 C1 A2 B3 A7 (again) rows0 rowsAA0 rowsD0, interleaved and
#              unsorted; rows, rowsAA and rowsD are no data file
#   pd2 seq 3  B5 A4 C2 B2 A8 (B at its own seq: the <= boundary)
#   pd3 seq 5  C9 A1 C0 B9 C3
#   pd4 seq 4  C3 C4 (older than C: neither applies, though C3 is pd3's too)
#   pdempty    seq 5, no rows
#   pdmany     seq 5, 3000 distinct paths naming no data file, then C5
# Paths in the delete rows are spelled the other way from the data entry
# (file:// vs bare) for B's rows and as recorded for the others.
#   corr.metadata.json    v2: A 0,3,5,6,9  B 100,101,103,104,106,107,108
#                         C 201,202,204,206,207,208
#   dvmix.metadata.json   v3: corr plus a DV on B at seq 4 dropping {0, 6},
#                         which supersedes B's position deletes, and a DV on C
#                         at seq 4, older than C, so C's position deletes apply
#   twice.metadata.json   v2: rowsA listed twice, at seq 1 (file://) and seq 4
#                         (bare), with pd1 and pd3 only: seq 1 reads A minus
#                         {1, 2, 7}, seq 4 reads A minus {1}
#   pruned.metadata.json  v2: corr with id bounds on every data entry, for the
#                         FDW to prune by; the seq-4 duplicate of rowsA is
#                         listed AFTER the seq-1 entry with false bounds
#                         [1000, 1009], so "id < 100" prunes it and keeps seq 1
#                         (A 0,3,5,6,9), and "id >= 200" keeps it and C only
import json
import os
import shutil
import struct
import sys
import zlib

import pyarrow as pa
import pyarrow.parquet as pq

OUT, N = sys.argv[1], int(sys.argv[2])
T = os.path.join(os.path.abspath(OUT), "db", "t")
LOC = "file://" + T
DATA = T + "/data"
MD = T + "/metadata"
shutil.rmtree(os.path.join(OUT, "db"), ignore_errors=True)
os.makedirs(DATA)
os.makedirs(MD)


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
    return zz(len(bs)) + bs


def ocf(schema_json, records):
    sync = b"\x00" * 16
    meta = zz(2) + s(b"avro.schema") + s(schema_json) + s(b"avro.codec") + s(b"null") + zz(0)
    body = b"".join(records)
    return b"Obj\x01" + meta + sync + zz(len(records)) + zz(len(body)) + body + sync


def BOUND(name):
    return {"type": "array", "items": {"type": "record", "name": name, "fields": [
        {"name": "key", "type": "int"}, {"name": "value", "type": "bytes"}]}}
ENTRY_SCHEMA = json.dumps({"type": "record", "name": "manifest_entry", "fields": [
    {"name": "status", "type": "int"},
    {"name": "sequence_number", "type": ["null", "long"]},
    {"name": "data_file", "type": {"type": "record", "name": "df", "fields": [
        {"name": "content", "type": "int"},
        {"name": "file_path", "type": "string"},
        {"name": "file_format", "type": "string"},
        {"name": "record_count", "type": "long"},
        {"name": "file_size_in_bytes", "type": "long"},
        {"name": "lower_bounds", "type": ["null", BOUND("k125")]},
        {"name": "upper_bounds", "type": ["null", BOUND("k128")]},
        {"name": "referenced_data_file", "type": ["null", "string"]},
        {"name": "content_offset", "type": ["null", "long"]},
        {"name": "content_size_in_bytes", "type": ["null", "long"]}]}}]}).encode()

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


def bounds(lo_hi):
    """lo_hi None -> (null, null); else the id column's (field 1) 8-byte bounds"""
    if lo_hi is None:
        return zz(0), zz(0)
    lo, hi = lo_hi
    return tuple(zz(1) + zz(1) + zz(1) + s(struct.pack("<q", v)) + zz(0) for v in (lo, hi))


def entry(seq, content, path, rows, fmt="PARQUET", size=1000, lohi=None,
          ref=None, coff=None, csize=None):
    lo, hi = bounds(lohi)
    return zz(1) + zz(1) + zz(seq) + zz(content) + s(path.encode()) + s(fmt.encode()) + \
        zz(rows) + zz(size) + lo + hi + opt(None if ref is None else s(ref.encode())) + \
        opt(None if coff is None else zz(coff)) + opt(None if csize is None else zz(csize))


def mfile(path, content, seq, files, rows):
    return s(path.encode()) + zz(1000) + zz(0) + zz(content) + zz(seq) + zz(seq) + \
        zz(SNAP) + zz(files) + zz(0) + zz(0) + zz(rows) + zz(0) + zz(0)


DSCHEMA = pa.schema([pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"1"})])
PSCHEMA = pa.schema([
    pa.field("file_path", pa.string(), nullable=False,
             metadata={b"PARQUET:field_id": b"2147483546"}),
    pa.field("pos", pa.int64(), nullable=False,
             metadata={b"PARQUET:field_id": b"2147483545"})])
SNAP = 7766554433221100


def write_data(name, ids):
    pq.write_table(pa.table({"id": pa.array(ids, pa.int64())}, schema=DSCHEMA),
                   os.path.join(DATA, name), row_group_size=131072)


def write_posdel(name, paths, poss):
    pq.write_table(pa.table({"file_path": pa.array(paths, pa.string()),
                             "pos": pa.array(poss, pa.int64())}, schema=PSCHEMA),
                   os.path.join(DATA, name), row_group_size=131072)


def table(name, data_entries, delete_entries, version=2, seq=6):
    """write NAME.metadata.json over a data manifest and an optional delete one"""
    lists = [mfile(f"{LOC}/metadata/{name}-data.avro", 0, seq, len(data_entries), 0)]
    open(f"{MD}/{name}-data.avro", "wb").write(ocf(ENTRY_SCHEMA, data_entries))
    if delete_entries:
        open(f"{MD}/{name}-delete.avro", "wb").write(ocf(ENTRY_SCHEMA, delete_entries))
        lists.append(mfile(f"{LOC}/metadata/{name}-delete.avro", 1, seq, len(delete_entries), 0))
    open(f"{MD}/{name}-list.avro", "wb").write(ocf(MFILE_SCHEMA, lists))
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
    open(f"{MD}/{name}.metadata.json", "w").write(json.dumps(md))


facts = []

# ---- the memory tables ------------------------------------------------------
BIG = DATA + "/big.parquet"
write_data("big.parquet", range(N + 5))
write_posdel("posdel-big.parquet", [BIG] * N, range(N - 1, -1, -1))
write_posdel("posdel-other.parquet", [DATA + "/elsewhere.parquet"] * N, range(N))
big_entry = entry(1, 0, "file://" + BIG, N + 5)
table("nodel", [big_entry], [])
table("big", [big_entry], [entry(2, 1, f"{LOC}/data/posdel-big.parquet", N)])
table("other", [big_entry], [entry(2, 1, f"{LOC}/data/posdel-other.parquet", N)])
facts += [("deletes", N), ("data_rows", N + 5), ("big_survivors", 5),
          ("big_survivor_sum", sum(range(N, N + 5))), ("path_bytes", len(BIG))]

# ---- the correctness tables -------------------------------------------------
A, B, C = DATA + "/rowsA", DATA + "/rowsB", DATA + "/rowsC"
write_data("rowsA", range(0, 10))
write_data("rowsB", range(100, 110))
write_data("rowsC", range(200, 210))
fileB = "file://" + B
PD = {
    "pd1": (2, [(A, 7), (fileB, 1), (C, 1), (A, 2), (fileB, 3), (A, 7),
                (DATA + "/rows", 0), (DATA + "/rowsAA", 0), (DATA + "/rowsD", 0)]),
    "pd2": (3, [(fileB, 5), (A, 4), (C, 2), (fileB, 2), (A, 8)]),
    "pd3": (5, [(C, 9), (A, 1), (C, 0), (fileB, 9), (C, 3)]),
    "pd4": (4, [(C, 3), (C, 4)]),
    "pdempty": (5, []),
    "pdmany": (5, [(DATA + "/rowsZ%04d" % i, i % 10) for i in range(3000)] + [(C, 5)]),
}
for name, (_, rows) in PD.items():
    write_posdel(name + ".parquet", [p for p, _ in rows], [q for _, q in rows])


def pd_entries(names):
    return [entry(PD[n][0], 1, f"{LOC}/data/{n}.parquet", len(PD[n][1])) for n in names]


ALL = ["pd1", "pd2", "pd3", "pd4", "pdempty", "pdmany"]
eA = entry(1, 0, "file://" + A, 10, lohi=(0, 9))
eB = entry(3, 0, B, 10, lohi=(100, 109))
eC = entry(5, 0, "file://" + C, 10, lohi=(200, 209))
plain = [entry(1, 0, "file://" + A, 10), entry(3, 0, B, 10), entry(5, 0, "file://" + C, 10)]
table("corr", plain, pd_entries(ALL))

# deletion vectors: a portable 64-bit roaring bitmap with one 32-bit bucket (key
# 0) holding one array container, in a Puffin blob framed as the spec says
def roaring(positions):
    p = sorted(positions)
    v = struct.pack("<Q", 1) + struct.pack("<I", 0)
    v += struct.pack("<II", 12346, 1)            # no-run cookie, one container
    v += struct.pack("<HH", 0, len(p) - 1)       # key 0, cardinality - 1
    v += struct.pack("<I", 4 + 4 + 4 + 4)        # offset of the container body
    v += b"".join(struct.pack("<H", x) for x in p)
    return v


def dv_blob(positions):
    body = b"\xD1\xD3\x39\x64" + roaring(positions)
    return struct.pack(">I", len(body)) + body + struct.pack(">I", zlib.crc32(body) & 0xFFFFFFFF)


blobs = [(B, [0, 6]), (DATA + "/rowsC", [7, 8])]
pf = b"PFA1"
metas, locs = [], []
for ref, poss in blobs:
    data = dv_blob(poss)
    locs.append((len(pf), len(data)))
    metas.append({"type": "deletion-vector-v1", "fields": [], "snapshot-id": -1,
                  "sequence-number": -1, "offset": len(pf), "length": len(data),
                  "properties": {"referenced-data-file": ref, "cardinality": str(len(poss))}})
    pf += data
payload = json.dumps({"blobs": metas}).encode()
pf += b"PFA1" + payload + struct.pack("<i", len(payload)) + b"\x00\x00\x00\x00" + b"PFA1"
open(DATA + "/dvmix.puffin", "wb").write(pf)
dv_entries = [entry(4, 1, f"{LOC}/data/dvmix.puffin", len(poss), fmt="PUFFIN", size=len(pf),
                    ref=ref, coff=off, csize=ln)
              for (ref, poss), (off, ln) in zip(blobs, locs)]
table("dvmix", plain, pd_entries(ALL) + dv_entries, version=3)

table("twice", [entry(1, 0, "file://" + A, 10), entry(4, 0, A, 10), entry(3, 0, B, 10),
                entry(5, 0, "file://" + C, 10)], pd_entries(["pd1", "pd3"]))
table("pruned", [eA, eB, eC, entry(4, 0, A, 10, lohi=(1000, 1009))], pd_entries(ALL))


def survivors(ids, dropped):
    return [i for i in ids if i - ids[0] not in dropped]


SA = survivors(list(range(0, 10)), {7, 2, 4, 8, 1})
SB = survivors(list(range(100, 110)), {5, 2, 9})
SC = survivors(list(range(200, 210)), {9, 0, 3, 5})
SB_DV = survivors(list(range(100, 110)), {0, 6})
TW = sorted(survivors(list(range(0, 10)), {1, 2, 7}) + survivors(list(range(0, 10)), {1}) +
            survivors(list(range(100, 110)), {9}) + survivors(list(range(200, 210)), {9, 0, 3}))
csv = lambda xs: ",".join(str(x) for x in xs)  # noqa: E731
pd_rows = sum(len(r) for _, r in PD.values())
naming_ac = sum(1 for _, r in PD.values() for p, _ in r if p in (A, C))
naming_abc = sum(1 for _, r in PD.values() for p, _ in r if p in (A, B, C, fileB))
facts += [("corr", csv(SA + SB + SC)), ("dvmix", csv(SA + SB_DV + SC)), ("twice", csv(TW)),
          ("pruned_c", csv(SC)), ("pruned_a", csv(SA)),
          ("pd_rows", pd_rows), ("kept_corr", naming_abc), ("kept_ge200", naming_ac),
          ("pdmany_paths", len({p for p, _ in PD["pdmany"][1]}))]
for k, v in facts:
    print(f"{k}\t{v}")
