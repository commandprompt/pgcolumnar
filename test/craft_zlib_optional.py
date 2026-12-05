#!/usr/bin/env python3
#
# Fixtures for test/zlib_optional.sh and its twin test/pytest/test_zlib_optional.py
# (#2389). Both harnesses call this script the same way, so every file is
# byte-for-byte the same in both.
#
#   craft_zlib_optional.py OUT
#
# Writes into OUT, and records what it wrote in OUT/facts.txt:
#   rows.parquet, gzip.parquet   the same rows, uncompressed and GZIP
#   day-null, day-deflate, day-snappy, day-badcrc
#       copies of fixtures/iceberg/warehouse_day whose manifests and manifest
#       lists are re-encoded in that Avro codec (badcrc: snappy with each
#       block's CRC flipped, which must be refused in every build)
#   day-null/.../*.gz.metadata.json
#       the latest metadata.json of day-null, gzip-compressed
#   del-null
#       a copy of fixtures/iceberg/warehouse_del with every manifest re-encoded
#       "null", so a build without zlib still reaches the Puffin deletion
#       vectors and their CRCs
# Every tree's data files are rewritten uncompressed (gen_avro_codec.py
# plain-parquet), so no arm depends on zstd or snappy in the data.
# Each re-encoding is decoded back by gen_avro_codec.py with an independent
# decoder before it is kept.
import glob
import gzip
import os
import shutil
import subprocess
import sys

import pyarrow as pa
import pyarrow.parquet as pq

out = sys.argv[1]
here = os.path.dirname(os.path.abspath(__file__))
fx = os.path.join(here, "fixtures", "iceberg")
gen = os.path.join(here, "gen_avro_codec.py")
os.makedirs(out, exist_ok=True)
facts = []

ids = list(range(1, 20001))
tab = pa.table({"id": pa.array(ids, pa.int32()),
                "s": pa.array(["row-%d-%d" % (i % 100, i % 7) for i in ids], pa.string())})
pq.write_table(tab, os.path.join(out, "rows.parquet"), compression="none")
pq.write_table(tab, os.path.join(out, "gzip.parquet"), compression="gzip")
md = pq.ParquetFile(os.path.join(out, "gzip.parquet")).metadata
facts.append(("pq_codecs", " ".join(sorted({md.row_group(g).column(c).compression
                                            for g in range(md.num_row_groups)
                                            for c in range(md.num_columns)}))))


def transcode_tree(src, dst, codec, variant=None):
    shutil.copytree(src, dst)
    for root, _, files in os.walk(dst):
        os.chmod(root, 0o755)
        for f in files:
            os.chmod(os.path.join(root, f), 0o644)
    n = 0
    for f in sorted(glob.glob(os.path.join(dst, "**", "metadata", "*.avro"), recursive=True)):
        argv = [sys.executable, gen, "transcode", f, codec, f + ".new"] + ([variant] if variant else [])
        r = subprocess.run(argv, capture_output=True, text=True)
        if r.returncode != 0 or "roundtrip ok" not in r.stdout:
            sys.exit("transcode %s %s failed: %s %s" % (f, codec, r.stdout, r.stderr))
        os.replace(f + ".new", f)
        n += 1
    r = subprocess.run([sys.executable, gen, "plain-parquet", dst], capture_output=True, text=True)
    if r.returncode != 0 or not r.stdout.startswith("plain "):
        sys.exit("plain-parquet %s failed: %s %s" % (dst, r.stdout, r.stderr))
    return n


def data_codecs(tree):
    seen = set()
    for f in glob.glob(os.path.join(tree, "**", "data", "**", "*.parquet"), recursive=True):
        m = pq.ParquetFile(f).metadata
        seen |= {m.row_group(g).column(c).compression for g in range(m.num_row_groups) for c in range(m.num_columns)}
    return " ".join(sorted(seen))


counts = []
for codec, variant, name in (("null", None, "day-null"), ("deflate", None, "day-deflate"),
                             ("snappy", None, "day-snappy"), ("snappy", "badcrc", "day-badcrc")):
    counts.append("%s:%d" % (name, transcode_tree(os.path.join(fx, "warehouse_day"), os.path.join(out, name), codec, variant)))
facts.append(("day_avro", " ".join(counts)))
facts.append(("day_data_codecs", data_codecs(os.path.join(out, "day-null"))))

mdir = os.path.join(out, "day-null", "db", "byday", "metadata")
latest = sorted(glob.glob(os.path.join(mdir, "*.metadata.json")))[-1]
gz = latest[:-len(".metadata.json")] + ".gz.metadata.json"
with open(latest, "rb") as fin, gzip.open(gz, "wb") as fout:
    fout.write(fin.read())
facts.append(("gz_magic", open(gz, "rb").read(2).hex()))

facts.append(("del_avro", "del-null:%d" % transcode_tree(os.path.join(fx, "warehouse_del"), os.path.join(out, "del-null"), "null")))
facts.append(("del_data_codecs", data_codecs(os.path.join(out, "del-null"))))

with open(os.path.join(out, "facts.txt"), "w") as f:
    for k, v in facts:
        f.write("%s %s\n" % (k, v))
