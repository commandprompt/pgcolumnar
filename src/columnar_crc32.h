/*-------------------------------------------------------------------------
 *
 * columnar_crc32.h
 *	  The standard CRC-32 (ISO-HDLC, as zlib's crc32() and Ethernet use), for
 *	  the Avro snappy block CRC and the Puffin deletion-vector CRC (#2389).
 *
 *	  With zlib, zlib's crc32(), which is several times faster than a table
 *	  loop (measured 2.7 GB/s against 0.3 GB/s). Without it, PostgreSQL's
 *	  TRADITIONAL_CRC32, which gives the same values, so both readers work in
 *	  either build. The same fixtures pass in both kinds of build, which is
 *	  what proves the two agree.
 *
 * Written fresh for pgColumnar.
 *
 *-------------------------------------------------------------------------
 */
#ifndef COLUMNAR_CRC32_H
#define COLUMNAR_CRC32_H

#ifdef PGC_HAVE_ZLIB
#include <zlib.h>
#else
#include "utils/pg_crc.h"
#endif

static inline uint32
PgColumnarCrc32(const void *data, uint32 len)
{
#ifdef PGC_HAVE_ZLIB
	return (uint32) crc32(crc32(0L, Z_NULL, 0), (const Bytef *) data, (uInt) len);
#else
	pg_crc32	crc;

	INIT_TRADITIONAL_CRC32(crc);
	COMP_TRADITIONAL_CRC32(crc, data, len);
	FIN_TRADITIONAL_CRC32(crc);
	return (uint32) crc;
#endif
}

#endif							/* COLUMNAR_CRC32_H */
