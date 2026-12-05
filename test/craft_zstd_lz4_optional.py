#!/usr/bin/env python3
"""Write the zstd_lz4_optional fixtures into DIR (argv[1]), for both twins (#2385).

  rows.parquet     20000 rows of (id int, s text), uncompressed
  zstd.parquet     the same rows, every column ZSTD, as pyarrow writes it
  lz4.parquet      the same rows, every column LZ4_RAW: pyarrow writes LZ4_RAW for
                   compression="lz4" and reports it as "LZ4" in its metadata
  rows.arrows      the same rows as an uncompressed Arrow IPC stream
  zstd.arrows      the same stream with a ZSTD-compressed body
  lz4.arrows       the same stream with an LZ4_FRAME-compressed body

facts.txt has one "<name> <value>" line per fact, each read with pyarrow or from the
file's own bytes, never with the reader under test:
  pq_codecs        "<zstd.parquet's codecs> <lz4.parquet's codecs>", as pyarrow reports
                   each column chunk's codec
  arrow_codecs     "<zstd.arrows' body codec> <lz4.arrows'>", read from the messages'
                   BodyCompression by arrow_codec_fixtures' own flatbuffer walker

Written fresh for pgColumnar.
"""
import os
import pathlib
import sys

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

sys.dont_write_bytecode = True  # leave no __pycache__ beside the suites
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from arrow_codec_fixtures import facts_of  # noqa: E402

W = sys.argv[1]
N = 20000
ROWS = pa.table({
    "id": pa.array(range(N), pa.int32()),
    "s": pa.array([f"row-{i % 100}-{i % 7}" for i in range(N)]),
})


def chunk_codecs(path):
    md = pq.ParquetFile(path).metadata
    return ",".join(sorted({md.row_group(g).column(c).compression
                            for g in range(md.num_row_groups) for c in range(md.num_columns)}))


def stream(path, compression):
    with ipc.new_stream(pa.OSFile(path, "wb"), ROWS.schema,
                        options=ipc.IpcWriteOptions(compression=compression)) as w:
        w.write_table(ROWS)


def codec_fact(path):
    for kv in facts_of(path).split():
        if kv.startswith("codec="):
            return kv[len("codec="):]
    return "unread"


pq.write_table(ROWS, f"{W}/rows.parquet", compression="none")
pq.write_table(ROWS, f"{W}/zstd.parquet", compression="zstd")
pq.write_table(ROWS, f"{W}/lz4.parquet", compression="lz4")
stream(f"{W}/rows.arrows", None)
stream(f"{W}/zstd.arrows", "zstd")
stream(f"{W}/lz4.arrows", "lz4")
for f in os.listdir(W):
    if f.endswith((".parquet", ".arrows")):
        os.chmod(os.path.join(W, f), 0o644)

with open(f"{W}/facts.txt", "w") as out:
    out.write(f"pq_codecs {chunk_codecs(f'{W}/zstd.parquet')} {chunk_codecs(f'{W}/lz4.parquet')}\n")
    out.write(f"arrow_codecs {codec_fact(f'{W}/zstd.arrows')} {codec_fact(f'{W}/lz4.arrows')}\n")
os.chmod(f"{W}/facts.txt", 0o644)
