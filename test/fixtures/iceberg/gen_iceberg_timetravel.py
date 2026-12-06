#!/usr/bin/env python3
# Generate the Apache Iceberg warehouse for the time-travel suite (#2113), and the
# two-snapshot position-delete metadata ttdel.metadata.json beside warehouse_del.
#
# Written with pyiceberg 0.12.0 and pyarrow 26.0.1 at a STABLE root (argv[2],
# default /tmp/pgc_ice_tt), so every absolute path inside the metadata shares one
# recorded root that the reader rebases at read time. Unlike warehouse_cow, the
# data files are committed too: the suite scans them.
#
# Three tables, all format version 2.
#
#   db.tt  the main table.
#     S1      appends ids 1-3 under schema 0:
#               id long (1), name string (2), k long (3), gone string (4)
#     S2      appends ids 4-5
#     Sb      branch `audit` is created at S2 and ids 90-91 are appended to it,
#             so Sb is in `snapshots` but not in `snapshot-log`. Schema 0.
#     schema  renames name -> label and k -> k_old, adds a NEW name (5) and a
#             NEW k (6), drops gone, adds p long (7). A column bound through the
#             wrong schema reads other values instead of failing.
#     spec    spec 1 = identity(p), identity(new k), the default. Both source
#             ids are absent from schema 0, which has its own field named k.
#     S3      appends ids 6-7 under spec 1
#     S4      copy-on-write delete of id 2
#     tag `v1` is on S1.
#   db.ttroll  S1 appends id 1, S2 appends id 2, then set_current_snapshot(S1):
#              the snapshot-log reads S1, S2, S1 (a rollback).
#   db.ttpart  spec 0 = identity(k) from the start, column metrics off for k, so
#              only the partition map can prune by k. S1 appends ids 1-3 with
#              k = 10, 20, 30 (three files); then k is renamed to k_old and a new
#              k (3) is added; S2 appends id 4.
#   db.ttnest  nested columns as of an older schema (#2404). Schema 0:
#                id long; s struct<a long, b string>;
#                l list<struct<x long, y string>>
#              S1 appends ids 1-2 and S2 appends id 3. Then s.b is renamed b_old,
#              a NEW s.b and s.c are added (struct s gains children), y is dropped
#              from l's element struct, and a top-level `added` long is added. S3
#              appends id 4 under that schema. A nested column bound through the
#              current schema instead of S2's reads the new b (NULL for S2's rows),
#              accepts the later child c, and refuses y.
#
# The metadata files a step leaves behind are kept only under stable names in the
# table's metadata/ directory (pyiceberg's numbered files are not committed):
#   tt_s1, tt_s2, tt_stale (after the schema and spec change, before S3: its
#   current snapshot is S2 under schema 0 while its current schema is the new
#   one), tt (final); ttroll (final); ttpart (final); ttnest (final).
#
# The oracle expected_tt.json records each snapshot's id, timestamp and schema-id
# and pyiceberg's own scan(snapshot_id=...) rows for it, keyed by field id so the
# oracle does not depend on which schema a reader picks names from.
import json
import os
import shutil
import sys
import time

import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import ListType, LongType, NestedField, StringType, StructType

OUT = sys.argv[1]                                   # fixtures/iceberg/warehouse_tt
ROOT = sys.argv[2] if len(sys.argv) > 2 else "/tmp/pgc_ice_tt"
DEL = os.path.join(os.path.dirname(os.path.abspath(OUT)), "warehouse_del")

shutil.rmtree(ROOT, ignore_errors=True)
os.makedirs(ROOT, exist_ok=True)
cat = SqlCatalog("c", uri=f"sqlite:///{ROOT}/cat.db", warehouse=f"file://{ROOT}")
cat.create_namespace("db")
stable = {}


def tick():
    time.sleep(0.05)       # distinct timestamp-ms per commit, with room between


def keep(t, name):
    stable[name] = t.metadata_location.replace("file://", "")


def arrow(cols):
    return pa.table({k: pa.array(v, pa.int64() if isinstance(next(x for x in v if x is not None), int)
                                 else pa.string()) for k, v in cols.items()})


# ---- db.tt -----------------------------------------------------------------------
schema0 = Schema(NestedField(1, "id", LongType(), required=False),
                 NestedField(2, "name", StringType(), required=False),
                 NestedField(3, "k", LongType(), required=False),
                 NestedField(4, "gone", StringType(), required=False))
tt = cat.create_table("db.tt", schema=schema0,
                      properties={"format-version": "2", "write.delete.mode": "copy-on-write"})
tick()
tt.append(arrow({"id": [1, 2, 3], "name": ["a", "b", "c"], "k": [10, 20, 30],
                 "gone": ["g1", "g2", "g3"]}))
keep(tt, "tt_s1")
s1 = tt.current_snapshot().snapshot_id
tick()
tt.append(arrow({"id": [4, 5], "name": ["d", "e"], "k": [40, 50], "gone": ["g4", "g5"]}))
keep(tt, "tt_s2")
s2 = tt.current_snapshot().snapshot_id
tick()
tt.manage_snapshots().create_branch(s2, "audit").commit()
tt.manage_snapshots().create_tag(s1, "v1").commit()
tick()
tt.append(arrow({"id": [90, 91], "name": ["x", "y"], "k": [900, 910], "gone": ["gx", "gy"]}),
          branch="audit")
tt = cat.load_table("db.tt")
sb = tt.metadata.refs["audit"].snapshot_id
tick()
with tt.update_schema() as u:
    u.rename_column("name", "label")
    u.rename_column("k", "k_old")
with tt.update_schema() as u:
    u.add_column("name", StringType())
    u.add_column("k", LongType())
    u.delete_column("gone")
    u.add_column("p", LongType())
with tt.update_spec() as u:
    u.add_identity("p")
    u.add_identity("k")
keep(tt, "tt_stale")
tick()
tt.append(pa.table({"id": pa.array([6, 7], pa.int64()), "label": pa.array(["f", "g"]),
                    "k_old": pa.array([60, 70], pa.int64()), "name": pa.array(["n6", "n7"]),
                    "k": pa.array([600, 700], pa.int64()), "p": pa.array([1, 2], pa.int64())}))
s3 = tt.current_snapshot().snapshot_id
tick()
tt.delete(EqualTo("id", 2))
tt = cat.load_table("db.tt")
s4 = tt.current_snapshot().snapshot_id
keep(tt, "tt")

# ---- db.ttroll ---------------------------------------------------------------------
roll = cat.create_table("db.ttroll", schema=Schema(NestedField(1, "id", LongType(), required=False)),
                        properties={"format-version": "2"})
tick()
roll.append(pa.table({"id": pa.array([1], pa.int64())}))
r1 = roll.current_snapshot().snapshot_id
tick()
roll.append(pa.table({"id": pa.array([2], pa.int64())}))
r2 = roll.current_snapshot().snapshot_id
tick()
roll.manage_snapshots().set_current_snapshot(r1).commit()
roll = cat.load_table("db.ttroll")
keep(roll, "ttroll")

# ---- db.ttpart ---------------------------------------------------------------------
part = cat.create_table(
    "db.ttpart",
    schema=Schema(NestedField(1, "id", LongType(), required=False),
                  NestedField(2, "k", LongType(), required=False)),
    partition_spec=PartitionSpec(PartitionField(source_id=2, field_id=1000,
                                                transform=IdentityTransform(), name="kp")),
    properties={"format-version": "2", "write.metadata.metrics.column.k": "none"})
tick()
part.append(pa.table({"id": pa.array([1, 2, 3], pa.int64()), "k": pa.array([10, 20, 30], pa.int64())}))
p1 = part.current_snapshot().snapshot_id
tick()
with part.update_schema() as u:
    u.rename_column("k", "k_old")
with part.update_schema() as u:
    u.add_column("k", LongType())
tick()
part.append(pa.table({"id": pa.array([4], pa.int64()), "k_old": pa.array([40], pa.int64()),
                      "k": pa.array([400], pa.int64())}))
part = cat.load_table("db.ttpart")
keep(part, "ttpart")

# ---- db.ttnest ---------------------------------------------------------------------
nest = cat.create_table(
    "db.ttnest",
    schema=Schema(NestedField(1, "id", LongType(), required=False),
                  NestedField(2, "s", StructType(NestedField(3, "a", LongType(), required=False),
                                                 NestedField(4, "b", StringType(), required=False)),
                              required=False),
                  NestedField(5, "l", ListType(6, StructType(NestedField(7, "x", LongType(), required=False),
                                                             NestedField(8, "y", StringType(), required=False)),
                                               element_required=False), required=False)),
    properties={"format-version": "2"})


def nest_append(rows):
    nest.append(pa.Table.from_pylist(rows, schema=nest.schema().as_arrow()))


tick()
nest_append([{"id": 1, "s": {"a": 10, "b": "b1"}, "l": [{"x": 1, "y": "y1a"}, {"x": 2, "y": "y1b"}]},
             {"id": 2, "s": {"a": 20, "b": "b2"}, "l": [{"x": 3, "y": "y2"}]}])
n1 = nest.current_snapshot().snapshot_id
tick()
nest_append([{"id": 3, "s": {"a": 30, "b": "b3"}, "l": [{"x": 4, "y": "y3"}]}])
n2 = nest.current_snapshot().snapshot_id
tick()
with nest.update_schema() as u:
    u.rename_column(("s", "b"), "b_old")
with nest.update_schema() as u:
    u.add_column(("s", "b"), StringType())
    u.add_column(("s", "c"), LongType())
    u.delete_column(("l", "element", "y"))
    u.add_column("added", LongType())
tick()
nest_append([{"id": 4, "s": {"a": 40, "b_old": "o4", "b": "n4", "c": 400}, "l": [{"x": 5}], "added": 4000}])
nest = cat.load_table("db.ttnest")
n3 = nest.current_snapshot().snapshot_id
keep(nest, "ttnest")

# ---- copy out ----------------------------------------------------------------------
TABLES = ("tt", "ttroll", "ttpart", "ttnest")
shutil.rmtree(OUT, ignore_errors=True)
for name in TABLES:
    shutil.copytree(os.path.join(ROOT, "db", name), os.path.join(OUT, "db", name))
for name, src in stable.items():
    table = name if name in TABLES else "tt"
    shutil.copy(src, os.path.join(OUT, "db", table, "metadata", f"{name}.metadata.json"))
for name in TABLES:                                  # only the stable names are kept
    mdir = os.path.join(OUT, "db", name, "metadata")
    for f in os.listdir(mdir):
        if f[:5].isdigit() and f.endswith(".metadata.json"):
            os.remove(os.path.join(mdir, f))


# ---- oracle --------------------------------------------------------------------------
def rows_by_id(t, sid):
    """pyiceberg's rows for snapshot sid, each {field id: value}, sorted by id."""
    snap = t.metadata.snapshot_by_id(sid)
    sch = next(s for s in t.metadata.schemas if s.schema_id == snap.schema_id)
    got = t.scan(snapshot_id=sid).to_arrow().to_pylist()
    out = []
    for r in got:
        out.append({str(sch.find_field(n).field_id): v for n, v in r.items()})
    return sorted(out, key=lambda r: r["1"])


def files_of(t, sid):
    snap = t.metadata.snapshot_by_id(sid)
    out = []
    for m in snap.manifests(t.io):
        for e in m.fetch_manifest_entry(t.io, discard_deleted=True):
            df = e.data_file
            out.append({"file_basename": os.path.basename(df.file_path), "record_count": df.record_count,
                        "spec_id": m.partition_spec_id,
                        "bounds_field_ids": sorted((df.lower_bounds or {}).keys())})
    return sorted(out, key=lambda r: r["file_basename"])


tt = cat.load_table("db.tt")
oracle = {"recorded_root": ROOT, "tt": {}, "ttroll": {}, "ttpart": {}, "ttnest": {}}
for label, sid in (("S1", s1), ("S2", s2), ("Sb", sb), ("S3", s3), ("S4", s4)):
    snap = tt.metadata.snapshot_by_id(sid)
    oracle["tt"][label] = {"snapshot_id": sid, "timestamp_ms": snap.timestamp_ms,
                           "schema_id": snap.schema_id, "rows": rows_by_id(tt, sid),
                           "files": files_of(tt, sid)}
for label, sid in (("S1", r1), ("S2", r2)):
    oracle["ttroll"][label] = {"snapshot_id": sid,
                               "timestamp_ms": roll.metadata.snapshot_by_id(sid).timestamp_ms}
oracle["ttroll"]["log"] = [[e.snapshot_id, e.timestamp_ms] for e in roll.metadata.snapshot_log]
oracle["ttpart"]["S1"] = {"snapshot_id": p1, "files": files_of(part, p1)}
# ttnest: pyiceberg's own rows per snapshot, read through the snapshot's schema
# (pyiceberg 0.12 binds a time-travel scan to it), each as {name: value} with the
# nested values as pyiceberg returns them, sorted by id
for label, sid in (("S1", n1), ("S2", n2), ("S3", n3)):
    snap = nest.metadata.snapshot_by_id(sid)
    oracle["ttnest"][label] = {"snapshot_id": sid, "timestamp_ms": snap.timestamp_ms,
                               "schema_id": snap.schema_id,
                               "rows": sorted(nest.scan(snapshot_id=sid).to_arrow().to_pylist(),
                                              key=lambda r: r["id"])}
with open(os.path.join(OUT, "expected_tt.json"), "w") as f:
    json.dump(oracle, f, indent=1, sort_keys=True)

# ---- warehouse_del: ttdel.metadata.json -------------------------------------------
# Sa is apply's snapshot with its delete manifest left out (data only, a manifest
# list of its own); Sd is the apply snapshot itself, whose position delete drops
# rows 1 and 3. Sa is one sequence number older, so Sd's delete is newer than it.
dmeta = os.path.join(DEL, "db", "t", "metadata")
apply = json.load(open(os.path.join(dmeta, "apply.metadata.json")))
sa_id, sd = 7766554433221000, apply["snapshots"][0]


def zz_read(buf, i):
    """-> (value, next index) of the Avro zig-zag varint at buf[i]."""
    shift = n = 0
    while True:
        b = buf[i]
        i += 1
        n |= (b & 0x7F) << shift
        shift += 7
        if not b & 0x80:
            return (n >> 1) ^ -(n & 1), i


# manifest-list-apply.avro is an uncompressed Avro container written by
# gen_delete_fixture.py with one record per block: the data manifest first, then
# the delete manifest. Sa's list is the same header and the first block only.
raw = open(os.path.join(dmeta, "manifest-list-apply.avro"), "rb").read()
j = 4                                   # after "Obj\x01": the metadata map
while True:
    n, j = zz_read(raw, j)
    if n == 0:
        break
    for _ in range(2 * abs(n)):
        ln, j = zz_read(raw, j)
        j += ln
sync = raw[j:j + 16]
hdr_end = j + 16
cnt, i = zz_read(raw, hdr_end)
ln, i = zz_read(raw, i)
assert cnt == 1 and raw[i + ln:i + ln + 16] == sync
open(os.path.join(dmeta, "manifest-list-ttsa.avro"), "wb").write(raw[:i + ln + 16])
ttdel = json.loads(json.dumps(apply))
sa = dict(sd, **{"snapshot-id": sa_id, "sequence-number": sd["sequence-number"] - 1,
                 "timestamp-ms": 1000, "manifest-list": f"{apply['location']}/metadata/manifest-list-ttsa.avro",
                 "summary": {"operation": "append"}})
sd2 = dict(sd, **{"parent-snapshot-id": sa_id, "timestamp-ms": 2000})
ttdel["snapshots"] = [sa, sd2]
ttdel["snapshot-log"] = [{"snapshot-id": sa_id, "timestamp-ms": 1000},
                         {"snapshot-id": sd["snapshot-id"], "timestamp-ms": 2000}]
ttdel["refs"] = {"main": {"snapshot-id": sd["snapshot-id"], "type": "branch"}}
with open(os.path.join(dmeta, "ttdel.metadata.json"), "w") as f:
    json.dump(ttdel, f, indent=1)

print(json.dumps({k: v for k, v in oracle["tt"].items()}, default=str)[:2000])
print("roll log", oracle["ttroll"]["log"])
print("part S1 files", oracle["ttpart"]["S1"]["files"])
