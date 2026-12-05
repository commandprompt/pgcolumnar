/*-------------------------------------------------------------------------
 *
 * pgcolumnar_parquet_codec.h
 *		Parquet data-page decompression.
 *
 * One entry point that turns a compressed page into bytes, dispatching on the
 * file's CompressionCodec. Snappy is decoded here from the format itself; gzip,
 * zstd and lz4_raw go to the system libraries when the build has them and are
 * refused cleanly when it does not.
 *
 * Separated from the import module because it is a property of the file format
 * and not of how rows are assembled: it can be read against the codec
 * specifications alone.
 *
 * Written fresh for pgColumnar from the public Apache Parquet specification and
 * the public Snappy format description.
 *
 *-------------------------------------------------------------------------
 */
#ifndef PGCOLUMNAR_PARQUET_CODEC_H
#define PGCOLUMNAR_PARQUET_CODEC_H

#include "postgres.h"

#include "lib/stringinfo.h"

/*
 * Decompress one page. On success *out points at usize bytes, either into src
 * (uncompressed) or into scratch, and the caller must not free either. Returns
 * false on malformed input, on a codec this build cannot decode, and on any
 * length that disagrees with the page header.
 */
extern bool PgColumnarParquetDecompress(int codec, const uint8 *src, size_t srclen,
									  size_t usize, StringInfo scratch,
									  const uint8 **out, size_t *outlen);

/*
 * Compress one page body for the writer (#2116), appending the result to out.
 * level is the codec's own level, already validated by the caller, or 0 for
 * the codec's default. Ereports when the build does not carry the codec's
 * library, which PgColumnarParquetCodecBuilt answers in advance.
 */
extern void PgColumnarParquetCompress(int codec, int level, const char *src,
									  size_t srclen, StringInfo out);

/*
 * Decode one raw snappy stream (its varint length, then its elements) into out,
 * which it enlarges to that length first: the caller bounds the length before
 * calling. True only when the output is exactly that length. Shared with the
 * Avro reader's "snappy" codec (#2124).
 */
extern bool PgColumnarSnappyRawUncompress(const uint8 *in, size_t inlen, StringInfo out);

/* true when this build can write (and read) the codec */
extern bool PgColumnarParquetCodecBuilt(int codec);

/*
 * The codec's name in parquet.thrift's CompressionCodec (BROTLI, LZO, ...), or NULL
 * for a number that enum does not define. For messages (#2124).
 */
extern const char *PgColumnarParquetCodecName(int codec);

#endif							/* PGCOLUMNAR_PARQUET_CODEC_H */
