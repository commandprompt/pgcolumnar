#!/usr/bin/env python3
# Hand-edited metadata variants for the time-travel suite (#2113), written at test
# time beside a RELOCATED copy of warehouse_tt (and of warehouse_del), standard
# library only, as gen_iceberg_variants.py does for iceberg_scan. Every variant is
# a copy of a pyiceberg-written metadata file with one property changed; the
# manifests and data files are the committed ones.
#
# Usage: gen_iceberg_timetravel_variants.py TT_METADATA_DIR DEL_METADATA_DIR
# Prints one "name=path" line per variant written.
#
#   dangling    tt with S1 removed from `snapshots` but kept in `snapshot-log`
#               (and the tag v1, which pointed at it, removed)
#   nolog       tt with no `snapshot-log`
#   norefs      tt with no `refs`, and S1 carrying no `schema-id` (v1 shape)
#   skew        tt whose log is non-monotonic and holds a tie, from S1's time B:
#               S1 at B, S3 at B+3000, S2 at B+2000, S4 at B+2000
#   nomlist     tt with S1's manifest list pointing at a file that does not exist
#   pre2000     tt_s2 (S1, S2) with S1 at 946684798000 and S2 at 946684799000,
#               in `snapshots` and in the log: both instants before 2000-01-01
#   sa_current  ttdel with Sa as the current snapshot (a control)
#   c_logts     corrupt: a non-integer timestamp-ms in the log
#   c_logid     corrupt: a non-integer snapshot-id in the log
#   c_refid     corrupt: a non-integer snapshot-id in ref v1
#   c_reftype   corrupt: ref v1 of type "bookmark"
#   c_refmissing  corrupt: ref v1 pointing at a snapshot that does not exist
#   c_dupsnap   corrupt: S1 appearing twice in `snapshots`
#   c_schema    corrupt: S1's schema-id names no schema
#   c_main      corrupt: refs.main names S1 while current-snapshot-id is S4
import copy
import json
import os
import sys

TT, DEL = sys.argv[1], sys.argv[2]


def load(path):
    with open(path) as f:
        return json.load(f)


def emit(name, m, where=TT):
    path = os.path.join(where, f"{name}.metadata.json")
    with open(path, "w") as f:
        json.dump(m, f)
    os.chmod(path, 0o666)
    print(f"{name}={path}")


base = load(os.path.join(TT, "tt.metadata.json"))
log = base["snapshot-log"]
s1, s2, s3, s4 = (e["snapshot-id"] for e in log)


def tt():
    return copy.deepcopy(base)


m = tt()
m["snapshots"] = [s for s in m["snapshots"] if s["snapshot-id"] != s1]
del m["refs"]["v1"]
emit("dangling", m)

m = tt()
del m["snapshot-log"]
emit("nolog", m)

m = tt()
del m["refs"]
for s in m["snapshots"]:
    if s["snapshot-id"] == s1:
        del s["schema-id"]
emit("norefs", m)

m = tt()
b = log[0]["timestamp-ms"]
m["snapshot-log"] = [{"snapshot-id": s1, "timestamp-ms": b}, {"snapshot-id": s3, "timestamp-ms": b + 3000},
                     {"snapshot-id": s2, "timestamp-ms": b + 2000}, {"snapshot-id": s4, "timestamp-ms": b + 2000}]
emit("skew", m)

m = tt()
for s in m["snapshots"]:
    if s["snapshot-id"] == s1:
        s["manifest-list"] = m["location"] + "/metadata/snap-collected-by-gc.avro"
emit("nomlist", m)

m = load(os.path.join(TT, "tt_s2.metadata.json"))
when = {s1: 946684798000, s2: 946684799000}
for s in m["snapshots"]:
    s["timestamp-ms"] = when[s["snapshot-id"]]
m["snapshot-log"] = [{"snapshot-id": s1, "timestamp-ms": when[s1]}, {"snapshot-id": s2, "timestamp-ms": when[s2]}]
m["last-updated-ms"] = when[s2]
emit("pre2000", m)

m = load(os.path.join(DEL, "ttdel.metadata.json"))
m["current-snapshot-id"] = m["snapshots"][0]["snapshot-id"]
m["refs"]["main"]["snapshot-id"] = m["current-snapshot-id"]
emit("sa_current", m, DEL)

m = tt()
m["snapshot-log"][1]["timestamp-ms"] = 1.5
emit("c_logts", m)

m = tt()
m["snapshot-log"][1]["snapshot-id"] = 1.5
emit("c_logid", m)

m = tt()
m["refs"]["v1"]["snapshot-id"] = 1.5
emit("c_refid", m)

m = tt()
m["refs"]["v1"]["type"] = "bookmark"
emit("c_reftype", m)

m = tt()
m["refs"]["v1"]["snapshot-id"] = 12345
emit("c_refmissing", m)

m = tt()
m["snapshots"].append(copy.deepcopy(next(s for s in m["snapshots"] if s["snapshot-id"] == s1)))
emit("c_dupsnap", m)

m = tt()
for s in m["snapshots"]:
    if s["snapshot-id"] == s1:
        s["schema-id"] = 99
emit("c_schema", m)

m = tt()
m["refs"]["main"]["snapshot-id"] = s1
emit("c_main", m)
