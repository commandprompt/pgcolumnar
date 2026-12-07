/*-------------------------------------------------------------------------
 *
 * pgcolumnar_parquet_codec.c
 *		Parquet data-page decompression. See pgcolumnar_parquet_codec.h.
 *
 * Written fresh for pgColumnar from the public Apache Parquet specification and
 * the public Snappy format description.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/memutils.h"

#include "columnar_parquet_codec.h"
#include "columnar_parquet_format.h"

#ifdef PGC_HAVE_ZLIB
#include <zlib.h>
#endif
#ifdef PGC_HAVE_ZSTD
/* for ZSTD_d_stableOutBuffer, still in zstd's experimental section */
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#endif
#ifdef PGC_HAVE_LZ4
#include <lz4.h>
#endif
#ifdef PGC_HAVE_BROTLI
#include <brotli/decode.h>
#endif

/* -------------------------------------------------------------------------
 * Snappy raw decompression (format spec: preamble varint uncompressed length,
 * then a stream of literal and copy elements). Clean-room from the format.
 *
 * A COPY IS ONE memcpy WHEN IT DOES NOT OVERLAP ITS OWN OUTPUT (#2386). Every
 * byte used to go through its own appendBinaryStringInfo, which took 2.9 s for
 * a 256 MiB page of 64-byte copies. A copy whose offset is below its length
 * repeats the last `offset` bytes, so it is copied in chunks of at most
 * `offset` bytes, each of which reads only output already written.
 *
 * AND IT CAN BE CANCELLED: CHECK_FOR_INTERRUPTS every SNAPPY_INTERRUPT_BYTES of
 * output. The loop used to run to the end of the block, up to 256 MiB of Avro
 * or a whole Parquet page, before a cancel took effect.
 *
 * NO BUFFER IS SIZED FROM A LENGTH THE BYTES CANNOT BACK (#2433). The stream's
 * own length varint sizes the output, so it is checked before the buffer grows:
 *  - against `expect`, the length the caller knows from elsewhere (a Parquet
 *    page header's usize), when it is not negative. A varint that disagrees is
 *    corrupt, and it used to size the buffer first: 110 bytes claiming
 *    0x3FFFFFF0 bought a 1 GB address-space peak, 0xFFFFFFFF an XX000;
 *  - against the format's expansion bound: a copy with a 2-byte offset is the
 *    densest element, 64 bytes from 3, so n bytes after the varint decode to at
 *    most ceil(n * 64 / 3). That holds even where the header agrees.
 * Avro's caller checks both itself before it allocates (av_snappy), and passes
 * -1.
 * ------------------------------------------------------------------------- */
#define SNAPPY_INTERRUPT_BYTES	(4 * 1024 * 1024)

static bool
snappy_raw_uncompress(const uint8 *in, size_t inlen, StringInfo out, int64 expect)
{
	size_t		pos = 0;
	uint32		ulen = 0;
	int			shift = 0;
	uint64		next_check = SNAPPY_INTERRUPT_BYTES;

	/* preamble: uncompressed length as a varint */
	while (pos < inlen)
	{
		uint8		b = in[pos++];

		ulen |= (uint32) (b & 0x7f) << shift;
		if ((b & 0x80) == 0)
			break;
		shift += 7;
		if (shift > 32)
			return false;
	}

	if (expect >= 0 && (int64) ulen != expect)
		return false;
	if ((uint64) ulen > ((uint64) (inlen - pos) * 64 + 2) / 3)
		return false;
	enlargeStringInfo(out, ulen);
	while (pos < inlen)
	{
		uint8		tag = in[pos++];
		int			type = tag & 0x03;

		if (type == 0)			/* literal */
		{
			uint32		len = (tag >> 2) + 1;

			if (len > 60)
			{
				int			nb = (tag >> 2) - 59;	/* 1..4 bytes of length */
				uint32		l = 0;
				int			i;

				if (pos + nb > inlen)
					return false;
				for (i = 0; i < nb; i++)
					l |= (uint32) in[pos++] << (8 * i);
				len = l + 1;
			}
			if (pos + len > inlen)
				return false;
			/* never past the stream's own length (#2124): see the copy below */
			if ((uint64) out->len + len > ulen)
				return false;
			appendBinaryStringInfo(out, (const char *) in + pos, len);
			pos += len;
		}
		else					/* copy */
		{
			uint32		len;
			uint32		offset;

			if (type == 1)
			{
				len = ((tag >> 2) & 0x07) + 4;
				if (pos >= inlen)
					return false;
				offset = ((uint32) (tag >> 5) << 8) | in[pos++];
			}
			else if (type == 2)
			{
				len = (tag >> 2) + 1;
				if (pos + 2 > inlen)
					return false;
				offset = (uint32) in[pos] | ((uint32) in[pos + 1] << 8);
				pos += 2;
			}
			else				/* type == 3 */
			{
				len = (tag >> 2) + 1;
				if (pos + 4 > inlen)
					return false;
				offset = (uint32) in[pos] | ((uint32) in[pos + 1] << 8) |
					((uint32) in[pos + 2] << 16) | ((uint32) in[pos + 3] << 24);
				pos += 4;
			}
			if (offset == 0 || offset > (uint32) out->len)
				return false;
			/*
			 * NEVER PAST THE STREAM'S OWN LENGTH (#2124). Copies expand up to 64
			 * bytes from 3, so a stream that lies about its length could write
			 * about 21 times its size before the final comparison refused it.
			 * The caller sized the buffer from that length, so stop there.
			 */
			if ((uint64) out->len + len > ulen)
				return false;
			/*
			 * At most `offset` bytes at a time, so a chunk never reads bytes it
			 * is writing: a copy with offset >= len is one chunk, and one with
			 * offset < len repeats its last `offset` bytes chunk by chunk.
			 * enlargeStringInfo first: the source points into out->data.
			 */
			enlargeStringInfo(out, (int) len);
			while (len > 0)
			{
				uint32		n = Min(len, offset);

				memcpy(out->data + out->len, out->data + out->len - offset, n);
				out->len += n;
				len -= n;
			}
			out->data[out->len] = '\0';
		}
		if ((uint64) out->len >= next_check)
		{
			CHECK_FOR_INTERRUPTS();
			next_check = (uint64) out->len + SNAPPY_INTERRUPT_BYTES;
		}
	}
	return (uint32) out->len == ulen;
}

bool
PgColumnarSnappyRawUncompress(const uint8 *in, size_t inlen, StringInfo out)
{
	return snappy_raw_uncompress(in, inlen, out, -1);
}

/*
 * THE MOST OUTPUT ONE DECODER CALL MAY WRITE BETWEEN INTERRUPT CHECKS (#2433).
 * GZIP, ZSTD and BROTLI pages used to decode in one call each: 1.6 KB of BROTLI
 * decodes to 1 GiB in 2.5 s, none of which a cancel could stop. Each now
 * decodes in steps of at most this much output, with CHECK_FOR_INTERRUPTS
 * before each, as av_inflate does for Avro's deflate.
 *
 * LZ4_RAW STILL DECODES IN ONE CALL. A raw LZ4 block has no point to stop and
 * resume at short of decoding it again from its start, and its format expands
 * at most 255 to 1, so a page of 1 GiB needs 4 MiB of file and decodes in about
 * half a second. The reader checks for interrupts before every page, which
 * bounds the wait at one such page.
 */
#define PQC_DECODE_STEP		((size_t) 4 * 1024 * 1024)

/*
 * ZSTD steps by its INPUT instead (#2433's review, B1), because its output
 * buffer must stay the same for the whole page: see the ZSTD case. zstd
 * decodes a block only once all of it is in, and a block takes at least 4 bytes
 * (an RLE block: a 3-byte header and the byte) and yields at most 128 KiB. So
 * one call fed 128 more bytes completes at most 33 blocks, the one already
 * begun and 32 more, which is at most 4.125 MiB of output: the same step as
 * PQC_DECODE_STEP.
 */
#define PQC_ZSTD_IN_STEP	((size_t) 128)

#ifdef PGC_HAVE_ZLIB
/*
 * zlib's allocator on palloc (#2433), as av_inflate's is (#2400): an ERROR
 * while the stream is open, an output buffer that cannot be allocated or a
 * cancel between steps, frees zlib's state with the memory context. With
 * zlib's own malloc, 20,000 pages whose buffer could not be allocated grew one
 * backend by 82 MB.
 */
static voidpf
pqc_zalloc(voidpf opaque, uInt items, uInt size)
{
	return palloc((Size) items * size);
}

static void
pqc_zfree(voidpf opaque, voidpf address)
{
	pfree(address);
}
#endif

#ifdef PGC_HAVE_BROTLI
/* brotli's allocator on palloc (#2433), for the reason zlib's is */
static void *
pqc_balloc(void *opaque, size_t size)
{
	return palloc(size);
}

static void
pqc_bfree(void *opaque, void *address)
{
	if (address != NULL)
		pfree(address);
}
#endif

#if defined(PGC_HAVE_ZLIB) || defined(PGC_HAVE_ZSTD) || defined(PGC_HAVE_LZ4)
/*
 * The empty result for a page whose declared uncompressed size is 0.
 */
static bool
empty_output(StringInfo scratch, const uint8 **out, size_t *outlen)
{
	resetStringInfo(scratch);
	*out = (const uint8 *) scratch->data;
	*outlen = 0;
	return true;
}
#endif

/*
 * Decompress one Parquet page body according to its column-chunk codec.
 *
 * On success *out / *outlen point at the decompressed bytes: either straight into
 * `src` (uncompressed), or into `scratch` (any real codec). `usize` is the
 * uncompressed size from the page header, which zstd, lz4_raw and gzip require up
 * front (only Snappy self-describes its output length, via a leading varint); pass
 * the value portion's uncompressed size for a v2 data page, where the levels are
 * stored uncompressed ahead of the compressed values.
 *
 * A codec whose library was not built in, or an unknown codec id, returns false
 * so the caller raises a clean decode error rather than reading garbage.
 *
 * srclen and usize are file-declared and otherwise unvalidated (parse_page_header
 * casts a zigzag int, so a crafted header can present them as negative -- which
 * arrive here as an enormous size_t -- or absurdly large). Both are bounded to
 * MaxAllocSize up front so a crafted page yields a clean "return false" rather
 * than a generic allocation error deep in enlargeStringInfo or a decompressor.
 * usize must be BELOW MaxAllocSize (#2433): enlargeStringInfo needs one byte
 * more for its terminating NUL, so a usize of exactly MaxAllocSize passed this
 * test and was refused 54000 by the allocator instead.
 * Every codec that consumes usize also caps its output at it, so none can be
 * driven to allocate or inflate more than the header declares. When usize is
 * above 0, every real codec also refuses an output whose length is not usize
 * (#1910). When usize is 0, GZIP, ZSTD and LZ4_RAW return an empty output
 * without decompressing (see below), so they do not compare the stream with
 * usize; SNAPPY does, and refuses a stream that is not empty. UNCOMPRESSED
 * copies nothing and returns the srclen bytes the page holds, so its usize
 * changes nothing that is read; pyarrow reads such a page too, v1 or v2.
 *
 * A declared size of 0 gives an empty output for GZIP, ZSTD and LZ4_RAW (#1786),
 * as it already did for UNCOMPRESSED and SNAPPY. pyarrow writes the dictionary
 * page of a column that is NULL in every row with no values, so its declared size
 * is 0; refusing that page made the whole column unreadable. An empty output
 * cannot inflate into a large allocation, so the size bound loses nothing.
 */
bool
PgColumnarParquetDecompress(int codec, const uint8 *src, size_t srclen, size_t usize,
			  StringInfo scratch, const uint8 **out, size_t *outlen)
{
	if (srclen > MaxAllocSize || usize >= MaxAllocSize)
		return false;

	switch (codec)
	{
		case PQC_UNCOMPRESSED:
			*out = src;
			*outlen = srclen;
			return true;

		case PQC_SNAPPY:
			/* Snappy self-describes its output length (a leading varint), which
			 * snappy_raw_uncompress bounds. The page header's size must agree
			 * too, as it must for every other codec (#1910): a corrupt stream
			 * whose own length still matched read without an error and gave a
			 * wrong answer, where pyarrow refuses the page. The decoder checks
			 * the two agree before it sizes its buffer (#2433), and returns
			 * true only for an output of exactly that length. */
			if (!snappy_raw_uncompress(src, srclen, scratch, (int64) usize))
				return false;
			*out = (const uint8 *) scratch->data;
			*outlen = scratch->len;
			return true;

#ifdef PGC_HAVE_ZLIB
		case PQC_GZIP:
			{
				z_stream	zs;
				int			rc;

				if (usize == 0)
					return empty_output(scratch, out, outlen);
				/* Bound the output at the declared size, like zstd and lz4, so a
				 * small crafted page cannot inflate into a huge allocation. */
				memset(&zs, 0, sizeof(zs));
				zs.zalloc = pqc_zalloc;
				zs.zfree = pqc_zfree;
				/* 15 + 32: accept a gzip or zlib header (Parquet writes gzip) */
				if (inflateInit2(&zs, 15 + 32) != Z_OK)
					return false;
				enlargeStringInfo(scratch, (int) usize);
				zs.next_in = (Bytef *) src;
				zs.avail_in = (uInt) srclen;
				zs.next_out = (Bytef *) scratch->data;
				/*
				 * In steps of PQC_DECODE_STEP (#2433). Once the output is full,
				 * one more call with no room must still find the stream's end,
				 * or the stream wants more than usize; a call that can make no
				 * progress returns Z_BUF_ERROR, which is refused, as is a
				 * stream cut short.
				 */
				for (;;)
				{
					CHECK_FOR_INTERRUPTS();
					zs.avail_out = (uInt) Min(usize - zs.total_out, PQC_DECODE_STEP);
					rc = inflate(&zs, Z_NO_FLUSH);
					if (rc != Z_OK)
						break;
				}
				inflateEnd(&zs);
				if (rc != Z_STREAM_END || zs.total_out != usize)
					return false;
				scratch->len = (int) usize;
				scratch->data[scratch->len] = '\0';
				*out = (const uint8 *) scratch->data;
				*outlen = scratch->len;
				return true;
			}
#endif

#ifdef PGC_HAVE_ZSTD
		case PQC_ZSTD:
			{
				ZSTD_DCtx  *dctx;
				ZSTD_inBuffer ib;
				ZSTD_outBuffer ob;
				volatile bool ok = false;

				if (usize == 0)
					return empty_output(scratch, out, outlen);

				/*
				 * Streamed in steps (#2433), where ZSTD_decompress decoded the
				 * page in one call. Every frame of the page is decoded, as
				 * ZSTD_decompress decodes them.
				 *
				 * INTO THE PAGE'S OWN BUFFER. With ZSTD_d_stableOutBuffer, zstd
				 * decodes straight into scratch and allocates no window of its
				 * own; the buffer, dst and size both, must then stay the same
				 * from the first call to the last. Without it, zstd allocates the
				 * window the frame states: a 113-byte page stating a 2^27 window
				 * and no content size cost 128 MiB of VmPeak per read (#2433's
				 * review, B1). So the steps are of input, PQC_ZSTD_IN_STEP bytes
				 * more per call, with CHECK_FOR_INTERRUPTS before each.
				 *
				 * The window is allowed up to ZSTD_WINDOWLOG_MAX, as
				 * ZSTD_decompress allowed it: it costs no memory here, and a
				 * writer in zstd's long mode states up to 2^31. A libzstd
				 * that refuses the stable buffer (before 1.4.4) decodes the page
				 * in one ZSTD_decompressDCtx call, as before #2433, which also
				 * allocates no window but cannot be cancelled mid-page.
				 *
				 * The context is libzstd's own malloc, so PG_FINALLY frees it on
				 * an ERROR: an output buffer that cannot be allocated, or a
				 * cancel.
				 */
				dctx = ZSTD_createDCtx();
				if (dctx == NULL)
					return false;
				PG_TRY();
				{
					enlargeStringInfo(scratch, (int) usize);
					(void) ZSTD_DCtx_setParameter(dctx, ZSTD_d_windowLogMax, ZSTD_WINDOWLOG_MAX);
#ifdef ZSTD_d_stableOutBuffer
					if (!ZSTD_isError(ZSTD_DCtx_setParameter(dctx, ZSTD_d_stableOutBuffer, 1)))
					{
						ib.src = src;
						ib.size = 0;
						ib.pos = 0;
						ob.dst = scratch->data;
						ob.size = usize;
						ob.pos = 0;
						for (;;)
						{
							size_t		ret;
							size_t		inpos = ib.pos;
							size_t		outpos = ob.pos;
							size_t		insize = ib.size;

							CHECK_FOR_INTERRUPTS();
							ib.size = Min(srclen, ib.size + PQC_ZSTD_IN_STEP);
							ret = ZSTD_decompressStream(dctx, &ob, &ib);
							if (ZSTD_isError(ret))
								break;
							if (ret == 0 && ib.pos == srclen)
							{
								/* the last frame ended with the input */
								ok = (ob.pos == usize);
								break;
							}
							/* no progress: input cut short, or output past usize */
							if (ib.pos == inpos && ob.pos == outpos && ib.size == insize)
								break;
						}
					}
					else
#endif
					{
						size_t		got;

						got = ZSTD_decompressDCtx(dctx, scratch->data, usize, src, srclen);
						ok = (!ZSTD_isError(got) && got == usize);
					}
				}
				PG_FINALLY();
				{
					ZSTD_freeDCtx(dctx);
				}
				PG_END_TRY();
				if (!ok)
					return false;
				scratch->len = (int) usize;
				scratch->data[scratch->len] = '\0';
				*out = (const uint8 *) scratch->data;
				*outlen = scratch->len;
				return true;
			}
#endif

#ifdef PGC_HAVE_LZ4
		case PQC_LZ4_RAW:
			{
				int			got;

				if (usize == 0)
					return empty_output(scratch, out, outlen);
				enlargeStringInfo(scratch, (int) usize);
				got = LZ4_decompress_safe((const char *) src, scratch->data,
										  (int) srclen, (int) usize);
				if (got < 0 || (size_t) got != usize)
					return false;
				scratch->len = got;
				*out = (const uint8 *) scratch->data;
				*outlen = scratch->len;
				return true;
			}
#endif

#ifdef PGC_HAVE_BROTLI
		case PQC_BROTLI:
			{
				BrotliDecoderState *st;
				BrotliDecoderResult r;
				const uint8_t *next_in = src;
				size_t		avail_in = srclen;
				uint8_t    *next_out;
				size_t		got = 0;

				/*
				 * BROTLI (#2124): a brotli stream states no total size, so the
				 * page header's is the only bound. Decompress in one shot into
				 * exactly usize bytes, which the MaxAllocSize test above bounds.
				 * Refused, as pyarrow refuses them:
				 *  - a stream that needs more room: the decoder fails;
				 *  - one whose output is shorter: got < usize;
				 *  - one cut off before its end: the result is not SUCCESS, even
				 *    when every byte was written, as for a stream whose final
				 *    empty meta-block byte is missing. The one-shot API reports a
				 *    stream that wants more input as an error; a streaming
				 *    rewrite must refuse NEEDS_MORE_INPUT the same way.
				 * Bytes after a complete stream are ignored, as pyarrow ignores
				 * them. A declared size of 0 has no shortcut, unlike GZIP, ZSTD
				 * and LZ4_RAW (#1786): the decoder reads pyarrow's empty
				 * dictionary page into 0 bytes by itself. It refuses a page that
				 * states 0 but holds a stream with output, which pyarrow and the
				 * other codecs here accept as empty: stricter, and deliberate.
				 *
				 * STREAMED IN STEPS of PQC_DECODE_STEP (#2433), where it was one
				 * BrotliDecoderDecompress call, with brotli's state on palloc so
				 * an ERROR frees it. A stream that wants more output once usize
				 * is written is refused, as one that wants more input is.
				 */
				st = BrotliDecoderCreateInstance(pqc_balloc, pqc_bfree, NULL);
				if (st == NULL)
					return false;
				enlargeStringInfo(scratch, (int) usize);
				next_out = (uint8_t *) scratch->data;
				for (;;)
				{
					size_t		room = Min(usize - got, PQC_DECODE_STEP);
					size_t		avail_out = room;

					CHECK_FOR_INTERRUPTS();
					r = BrotliDecoderDecompressStream(st, &avail_in, &next_in,
													  &avail_out, &next_out, NULL);
					got += room - avail_out;
					if (r != BROTLI_DECODER_RESULT_NEEDS_MORE_OUTPUT || got == usize)
						break;
				}
				BrotliDecoderDestroyInstance(st);
				if (r != BROTLI_DECODER_RESULT_SUCCESS || got != usize)
					return false;
				scratch->len = (int) got;
				*out = (const uint8 *) scratch->data;
				*outlen = scratch->len;
				return true;
			}
#endif

		default:
			return false;		/* unknown codec, or its library not built in */
	}
}

/* -------------------------------------------------------------------------
 * Compression, for the writer (#2116).
 * ------------------------------------------------------------------------- */

/*
 * Snappy raw compression, from the same public format description as the
 * decoder above. The input is cut into blocks of 64 KiB, as the format's
 * reference compressor does, so every copy offset fits the two-byte form and a
 * decoder never sees the four-byte one. Within a block a hash of the next four
 * bytes finds the last position that started with them; a match of four or
 * more bytes becomes a copy, everything else a literal.
 */
#define SNAPPY_BLOCK		65536
#define SNAPPY_HASH_BITS	14

static void
snappy_put_varint(StringInfo out, uint32 v)
{
	while (v >= 0x80)
	{
		appendStringInfoChar(out, (char) ((v & 0x7f) | 0x80));
		v >>= 7;
	}
	appendStringInfoChar(out, (char) v);
}

static void
snappy_put_literal(StringInfo out, const uint8 *p, uint32 len)
{
	uint32		n = len - 1;

	if (len == 0)
		return;
	if (n < 60)
		appendStringInfoChar(out, (char) (n << 2));
	else
	{
		int			nb = (n < (1u << 8)) ? 1 : (n < (1u << 16)) ? 2 : (n < (1u << 24)) ? 3 : 4;
		int			i;

		appendStringInfoChar(out, (char) ((59 + nb) << 2));
		for (i = 0; i < nb; i++)
			appendStringInfoChar(out, (char) ((n >> (8 * i)) & 0xff));
	}
	appendBinaryStringInfo(out, (const char *) p, len);
}

/* one copy of len bytes from offset back, offset < 65536 */
static void
snappy_put_copy(StringInfo out, uint32 offset, uint32 len)
{
	while (len > 0)
	{
		uint32		n = Min(len, 64);

		/* keep a tail of at least 4 for the one-byte-offset form's minimum */
		if (len > 64 && len - 64 < 4)
			n = len - 4;
		if (n >= 4 && n <= 11 && offset < 2048)
		{
			appendStringInfoChar(out, (char) (1 | ((n - 4) << 2) | ((offset >> 8) << 5)));
			appendStringInfoChar(out, (char) (offset & 0xff));
		}
		else
		{
			appendStringInfoChar(out, (char) (2 | ((n - 1) << 2)));
			appendStringInfoChar(out, (char) (offset & 0xff));
			appendStringInfoChar(out, (char) ((offset >> 8) & 0xff));
		}
		len -= n;
	}
}

static inline uint32
snappy_load32(const uint8 *p)
{
	uint32		v;

	memcpy(&v, p, 4);
	return v;
}

static void
snappy_raw_compress(const uint8 *in, size_t inlen, StringInfo out)
{
	int32	   *table = palloc(sizeof(int32) * (1 << SNAPPY_HASH_BITS));
	size_t		base;

	snappy_put_varint(out, (uint32) inlen);
	for (base = 0; base < inlen; base += SNAPPY_BLOCK)
	{
		size_t		end = Min(inlen, base + SNAPPY_BLOCK);
		size_t		i = base;
		size_t		lit = base;
		int			k;

		for (k = 0; k < (1 << SNAPPY_HASH_BITS); k++)
			table[k] = -1;
		while (i + 4 <= end)
		{
			uint32		cur = snappy_load32(in + i);
			uint32		h = (cur * 0x1e35a7bdu) >> (32 - SNAPPY_HASH_BITS);
			int32		cand = table[h];

			table[h] = (int32) (i - base);
			if (cand >= 0 && snappy_load32(in + base + cand) == cur)
			{
				size_t		from = base + cand;
				size_t		len = 4;

				while (i + len < end && in[from + len] == in[i + len])
					len++;
				snappy_put_literal(out, in + lit, (uint32) (i - lit));
				snappy_put_copy(out, (uint32) (i - from), (uint32) len);
				i += len;
				lit = i;
			}
			else
				i++;
		}
		snappy_put_literal(out, in + lit, (uint32) (end - lit));
	}
	pfree(table);
}

const char *
PgColumnarParquetCodecName(int codec)
{
	/* parquet.thrift CompressionCodec; 5 is the Hadoop-framed LZ4, not LZ4_RAW */
	static const char *const names[] = {
		"UNCOMPRESSED", "SNAPPY", "GZIP", "LZO", "BROTLI", "LZ4", "ZSTD", "LZ4_RAW"
	};

	if (codec < 0 || codec >= (int) lengthof(names))
		return NULL;
	return names[codec];
}

bool
PgColumnarParquetCodecBuilt(int codec)
{
	switch (codec)
	{
		case PQC_UNCOMPRESSED:
		case PQC_SNAPPY:
			return true;
#ifdef PGC_HAVE_ZLIB
		case PQC_GZIP:
			return true;
#endif
#ifdef PGC_HAVE_ZSTD
		case PQC_ZSTD:
			return true;
#endif
#ifdef PGC_HAVE_LZ4
		case PQC_LZ4_RAW:
			return true;
#endif
#ifdef PGC_HAVE_BROTLI
		case PQC_BROTLI:
			return true;
#endif
		default:
			return false;
	}
}

void
PgColumnarParquetCompress(int codec, int level, const char *src, size_t srclen,
						  StringInfo out)
{
	if (srclen > MaxAllocSize / 2)
		elog(ERROR, "columnar: a %zu-byte Parquet page is too large to compress", srclen);

	switch (codec)
	{
		case PQC_UNCOMPRESSED:
			appendBinaryStringInfo(out, src, (int) srclen);
			return;

		case PQC_SNAPPY:
			snappy_raw_compress((const uint8 *) src, srclen, out);
			return;

#ifdef PGC_HAVE_ZLIB
		case PQC_GZIP:
			{
				z_stream	zs;
				uLong		bound;
				int			rc;

				memset(&zs, 0, sizeof(zs));
				/* 15 + 16: a gzip header and trailer, which Parquet's GZIP means */
				if (deflateInit2(&zs, level > 0 ? level : Z_DEFAULT_COMPRESSION,
								 Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK)
					elog(ERROR, "columnar: deflateInit2 failed");
				bound = deflateBound(&zs, (uLong) srclen);
				enlargeStringInfo(out, (int) bound);
				zs.next_in = (Bytef *) src;
				zs.avail_in = (uInt) srclen;
				zs.next_out = (Bytef *) (out->data + out->len);
				zs.avail_out = (uInt) bound;
				rc = deflate(&zs, Z_FINISH);
				if (rc != Z_STREAM_END)
				{
					deflateEnd(&zs);
					elog(ERROR, "columnar: deflate failed (%d)", rc);
				}
				out->len += (int) zs.total_out;
				out->data[out->len] = '\0';
				deflateEnd(&zs);
				return;
			}
#endif

#ifdef PGC_HAVE_ZSTD
		case PQC_ZSTD:
			{
				size_t		bound = ZSTD_compressBound(srclen);
				size_t		got;

				enlargeStringInfo(out, (int) bound);
				got = ZSTD_compress(out->data + out->len, bound, src, srclen,
									level > 0 ? level : ZSTD_CLEVEL_DEFAULT);
				if (ZSTD_isError(got))
					elog(ERROR, "columnar: ZSTD_compress failed: %s", ZSTD_getErrorName(got));
				out->len += (int) got;
				out->data[out->len] = '\0';
				return;
			}
#endif

#ifdef PGC_HAVE_LZ4
		case PQC_LZ4_RAW:
			{
				int			bound = LZ4_compressBound((int) srclen);
				int			got;

				enlargeStringInfo(out, bound);
				got = LZ4_compress_default(src, out->data + out->len, (int) srclen, bound);
				if (got <= 0 && srclen > 0)
					elog(ERROR, "columnar: LZ4_compress_default failed");
				out->len += got;
				out->data[out->len] = '\0';
				return;
			}
#endif

		default:
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("columnar: this build cannot write Parquet compression codec %d", codec)));
	}
}
