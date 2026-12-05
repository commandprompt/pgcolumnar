# Java-written Iceberg manifests with zstandard and snappy Avro codecs (#2124 B2)

These were written by Apache Iceberg 1.12.0 (Java) through the REST catalog, using `newFastAppend()` over pyarrow-written data files, with `write.manifest.compression-codec` set to `zstd` or `snappy`. `JavaManifests.java` is the exact source; it runs single-file with the Iceberg 1.12 jars plus zstd-jni 1.5.7-12.

| file | codec | Avro blocks (objects / stored / decompressed bytes) |
|---|---|---|
| java-zstd-manifest-700entries-3blocks.avro | zstandard | 332/4363/64076, 332/4684/64076, 36/673/6948 |
| java-zstd-manifest-1entry-1block.avro | zstandard | 1/176/194 |
| java-snappy-manifest-700entries-3blocks.avro | snappy (+ big-endian CRC32) | 327/10228/64092, 327/10155/64092, 46/1685/9016 |
| java-snappy-manifest-1entry-1block.avro | snappy (+ big-endian CRC32) | 1/196/197 |

Frame facts, from an independent decoder over all 602 blocks of each table:

- **zstd:** one frame per block, FHD 0x00, so no content size is stated (the streamed path). Window 512 KiB, no checksum, no dictionary.
- **snappy:** the CRC32 trailer validates big-endian on every block and little-endian on none, and the length preamble equals the decompressed size.

Data-file paths inside the manifests are `s3://pgc-int/warehouse/jman/...`. These are manifest-level fixtures for `read_avro_manifest`. A table-level arm needs its paths rewritten.

`test/avro_codecs.sh` and its pytest twin read all four (#2124 Part 1). Each must read like its own `null` re-encoding, which `test/gen_avro_codec.py` writes with an independent decoder.
