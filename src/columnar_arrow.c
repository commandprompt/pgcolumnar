/*-------------------------------------------------------------------------
 *
 * pgcolumnar_arrow.c
 *		Arrow IPC stream export for pgColumnar (gap 27, piece 1).
 *
 *		pgcolumnar.export_arrow(rel regclass, path text, format text) writes a
 *		columnar table to an Apache Arrow IPC *stream* file: a Schema message, one
 *		RecordBatch message per ARROW_BATCH_ROWS rows, and an end-of-stream
 *		marker. With format 'file' it writes the IPC *file* format (Feather v2)
 *		instead: the same stream between a leading "ARROW1" and a footer that
 *		indexes its record batches (#2121). The
 *		writer is self-contained -- it hand-builds the FlatBuffers metadata and
 *		the record-batch body buffers, so there is no libarrow/libparquet build
 *		or run-time dependency. Rows are read in physical order via the scalar
 *		reader; deleted rows are skipped by the reader.
 *
 *		Type mapping: int2/4/8, float4/8, bool, text/varchar (Utf8), bytea
 *		(Binary), date/time/timestamp/timestamptz, uuid, numeric, and json/jsonb;
 *		1-D arrays (List) and composites (Struct) are also exported. A scalar type
 *		with no mapping is rejected. Little-endian hosts only (the Arrow body
 *		mirrors native scalar bytes).
 *
 * Independent MIT implementation built from the Apache Arrow columnar format
 * and IPC specifications (Schema.fbs, Message.fbs, encapsulated message format)
 * and the public PostgreSQL API only.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_flatbuffers.h"
#include "columnar_objstore.h"
#include "columnar_sink.h"

#include <unistd.h>

#ifdef PGC_HAVE_LZ4
#include <lz4frame.h>
#endif
#ifdef PGC_HAVE_ZSTD
#include <zstd.h>
#endif

#include "fmgr.h"
#include "funcapi.h"
#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/relation.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/pg_type.h"
#include "common/int.h"
#include "executor/tuptable.h"
#include "lib/stringinfo.h"
#include "mb/pg_wchar.h"
#include "catalog/pg_authid_d.h"
#include "miscadmin.h"
#include "utils/acl.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/array.h"
#include "utils/timestamp.h"
#include "utils/typcache.h"
#include "utils/tuplestore.h"
#include "utils/uuid.h"
#include "storage/lmgr.h"

PG_FUNCTION_INFO_V1(pgcolumnar_export_arrow);
PG_FUNCTION_INFO_V1(pgcolumnar_import_arrow);
PG_FUNCTION_INFO_V1(pgcolumnar_read_arrow);

/* one RecordBatch per this many rows */
#define ARROW_BATCH_ROWS 16384

/* PostgreSQL epoch (2000-01-01) to Unix epoch (1970-01-01) offsets */
#define PG_TO_UNIX_DAYS		((int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE))
#define PG_TO_UNIX_USECS	(PG_TO_UNIX_DAYS * USECS_PER_DAY)

/* Arrow Type union tags (Schema.fbs) */
#define ARROW_TYPE_Int			2
#define ARROW_TYPE_FloatingPoint 3
#define ARROW_TYPE_Binary		4
#define ARROW_TYPE_Utf8			5
#define ARROW_TYPE_Bool			6
#define ARROW_TYPE_Decimal		7
#define ARROW_TYPE_Date			8
#define ARROW_TYPE_Time			9
#define ARROW_TYPE_Timestamp	10

/*
 * Arrow DateUnit and TimeUnit (Schema.fbs).
 *
 * A FlatBuffers writer omits any field equal to its schema default, and two of
 * these defaults are not zero: Date.unit defaults to MILLISECOND, and Time.unit
 * to MILLISECOND with bitWidth 32. pyarrow therefore writes date64 and time32[ms]
 * with no unit field at all. Reading an absent field as 0 is what made a date64
 * file decode as a day count (#864).
 */
#define ARROW_DU_DAY		0
#define ARROW_DU_MILLI		1		/* Date.unit default */
#define ARROW_TU_SECOND		0		/* Timestamp.unit default */
#define ARROW_TU_MILLI		1		/* Time.unit default */
#define ARROW_TU_MICRO		2
#define ARROW_TU_NANO		3

/* milliseconds in a day, for the date64 carrier */
#define ARROW_MSECS_PER_DAY	INT64CONST(86400000)
#define ARROW_TYPE_List			12
#define ARROW_TYPE_Struct		13
#define ARROW_TYPE_FixedSizeBinary 15
/* Arrow MessageHeader union tags (Message.fbs) */
#define ARROW_MSG_Schema		1
#define ARROW_MSG_DictionaryBatch 2
#define ARROW_MSG_RecordBatch	3
/* MetadataVersion V5 */
#define ARROW_METADATA_V5		4

/* Column kind -> how we lay out its Arrow buffers */
typedef enum ArrowKind
{
	A_INT16,
	A_INT32,
	A_INT64,
	A_FLOAT32,
	A_FLOAT64,
	A_BOOL,
	A_UTF8,
	A_BINARY,
	A_DATE32,					/* date -> Date32 (days from Unix epoch) */
	A_TIME64,					/* time -> Time64[us] */
	A_TIMESTAMP,				/* timestamp -> Timestamp[us], no zone */
	A_TIMESTAMPTZ,				/* timestamptz -> Timestamp[us], zone "UTC" */
	A_UUID,						/* uuid -> FixedSizeBinary(16) */
	A_DECIMAL128,				/* numeric(p,s) -> Decimal128(p,s) */
	A_LIST,						/* 1-D array -> List<element> (gap 27) */
	A_STRUCT					/* composite -> Struct<fields> (gap 27) */
}			ArrowKind;

/* Parse a numeric value (via its text form) into a 128-bit unscaled integer at
 * the given scale. Returns false for NaN/Infinity, which a decimal cannot hold.
 * The stored value already carries scale s, so padding suffices; the defensive
 * truncation branch never fires for a validly scaled numeric. */
static bool
numeric_to_int128(Datum numd, int scale, __int128 *out)
{
	char	   *s = DatumGetCString(DirectFunctionCall1(numeric_out, numd));
	char	   *p = s;
	bool		neg = false;
	bool		seenDot = false;
	int			fracDigits = 0;
	__int128	acc = 0;

	if (*p == '-')
	{
		neg = true;
		p++;
	}
	else if (*p == '+')
		p++;

	for (; *p; p++)
	{
		if (*p == '.')
		{
			seenDot = true;
			continue;
		}
		if (*p < '0' || *p > '9')	/* NaN, Infinity: not representable */
		{
			pfree(s);
			return false;
		}
		acc = acc * 10 + (*p - '0');
		if (seenDot)
			fracDigits++;
	}
	while (fracDigits < scale)
	{
		acc *= 10;
		fracDigits++;
	}
	while (fracDigits > scale)
	{
		acc /= 10;
		fracDigits--;
	}
	*out = neg ? -acc : acc;
	pfree(s);
	return true;
}

/* ---- Arrow Type table for one column; returns tag via *typetag ---- */
static uint32
pgc_fb_arrow_type(FBB *b, ArrowKind kind, int precision, int scale, uint8 *typetag)
{
	switch (kind)
	{
		case A_INT16:
		case A_INT32:
		case A_INT64:
			{
				int32		bits = (kind == A_INT16) ? 16 : (kind == A_INT32) ? 32 : 64;

				pgc_fb_start(b, 2);
				pgc_fb_add_i32(b, 0, bits, 0);	/* bitWidth */
				pgc_fb_add_bool(b, 1, true, false); /* is_signed */
				*typetag = ARROW_TYPE_Int;
				return pgc_fb_end(b);
			}
		case A_FLOAT32:
		case A_FLOAT64:
			pgc_fb_start(b, 1);
			pgc_fb_add_i16(b, 0, (kind == A_FLOAT32) ? 1 : 2, 0);	/* SINGLE/DOUBLE */
			*typetag = ARROW_TYPE_FloatingPoint;
			return pgc_fb_end(b);
		case A_BOOL:
			pgc_fb_start(b, 0);
			*typetag = ARROW_TYPE_Bool;
			return pgc_fb_end(b);
		case A_UTF8:
			pgc_fb_start(b, 0);
			*typetag = ARROW_TYPE_Utf8;
			return pgc_fb_end(b);
		case A_BINARY:
			pgc_fb_start(b, 0);
			*typetag = ARROW_TYPE_Binary;
			return pgc_fb_end(b);
		case A_DATE32:
			/* Date { unit: DateUnit = MILLISECOND (1) }; want DAY (0) */
			pgc_fb_start(b, 1);
			pgc_fb_add_i16(b, 0, 0, 1);
			*typetag = ARROW_TYPE_Date;
			return pgc_fb_end(b);
		case A_TIME64:
			/* Time { unit: TimeUnit = MILLISECOND (1); bitWidth: int = 32 } */
			pgc_fb_start(b, 2);
			pgc_fb_add_i16(b, 0, 2, 1);		/* MICROSECOND */
			pgc_fb_add_i32(b, 1, 64, 32);
			*typetag = ARROW_TYPE_Time;
			return pgc_fb_end(b);
		case A_TIMESTAMP:
		case A_TIMESTAMPTZ:
			{
				uint32		tzOff = 0;

				if (kind == A_TIMESTAMPTZ)
					tzOff = pgc_fb_create_string(b, "UTC");
				/* Timestamp { unit: TimeUnit = SECOND (0); timezone: string } */
				pgc_fb_start(b, 2);
				pgc_fb_add_i16(b, 0, 2, 0);		/* MICROSECOND */
				pgc_fb_add_offset(b, 1, tzOff);
				*typetag = ARROW_TYPE_Timestamp;
				return pgc_fb_end(b);
			}
		case A_UUID:
			/* FixedSizeBinary { byteWidth: int } */
			pgc_fb_start(b, 1);
			pgc_fb_add_i32(b, 0, 16, 0);
			*typetag = ARROW_TYPE_FixedSizeBinary;
			return pgc_fb_end(b);
		case A_DECIMAL128:
			/* Decimal { precision: int; scale: int; bitWidth: int = 128 } */
			pgc_fb_start(b, 3);
			pgc_fb_add_i32(b, 0, precision, 0);
			pgc_fb_add_i32(b, 1, scale, 0);
			*typetag = ARROW_TYPE_Decimal;
			return pgc_fb_end(b);
		case A_LIST:
			/* List {} -- the element type is carried in the Field's children */
			pgc_fb_start(b, 0);
			*typetag = ARROW_TYPE_List;
			return pgc_fb_end(b);
		case A_STRUCT:
			/* Struct_ {} -- the field types are the Field's children */
			pgc_fb_start(b, 0);
			*typetag = ARROW_TYPE_Struct;
			return pgc_fb_end(b);
	}
	*typetag = 0;
	return 0;					/* unreachable */
}

/* -------------------------------------------------------------------------
 * Per-column accumulator for one RecordBatch. Values for null slots are still
 * written (zeros / no advance) as Arrow requires; validity records nullness.
 * ------------------------------------------------------------------------- */
typedef struct ArrowCol
{
	char	   *name;			/* Arrow field name: "item" for a list element */
	char	   *column;			/* the table column this value belongs to, for
								 * errors; the same as name at the top level */
	ArrowKind	kind;
	int			width;			/* fixed-width byte size, 0 otherwise */
	int			precision;		/* decimal precision (A_DECIMAL128) */
	int			scale;			/* decimal scale (A_DECIMAL128) */
	bool		convertText;	/* A_UTF8 fallback needs the type output fn */
	FmgrInfo	outFinfo;		/* output function (when convertText) */
	StringInfoData valid;		/* 1 byte per row: 1 valid, 0 null */
	int64		nullCount;
	StringInfoData fixed;		/* fixed-width raw values */
	StringInfoData boolvals;	/* 1 byte per row (A_BOOL) */
	StringInfoData vardata;		/* concatenated var-length bytes */
	StringInfoData offs;		/* int32 running offsets, n+1 entries; A_LIST reuses
								 * this as the list offsets into the child */
	int32		running;

	/*
	 * Nested types (gap 27). A_LIST has one child (the element accumulator) and
	 * uses offs/running as its list offsets; A_STRUCT has nchildren field
	 * children and only a validity buffer of its own. Scalars have nchildren 0.
	 */
	struct ArrowCol *children;
	int			nchildren;
	Oid			elemtype;		/* A_LIST element type oid (for deconstruct) */
	int16		elemlen;
	bool		elembyval;
	char		elemalign;
	PgcTextQueue pending;		/* this row's texts, made by arrowcol_value_bytes */
}			ArrowCol;

static void
arrowcol_reset(ArrowCol *c)
{
	resetStringInfo(&c->valid);
	resetStringInfo(&c->fixed);
	resetStringInfo(&c->boolvals);
	resetStringInfo(&c->vardata);
	resetStringInfo(&c->offs);
	c->nullCount = 0;
	c->running = 0;
	if (c->kind == A_UTF8 || c->kind == A_BINARY || c->kind == A_LIST)
	{
		int32		z = 0;

		appendBinaryStringInfo(&c->offs, (char *) &z, 4);	/* offsets[0] = 0 */
	}
	{
		int			i;

		for (i = 0; i < c->nchildren; i++)
			arrowcol_reset(&c->children[i]);
	}
}

static ArrowKind
arrow_kind_for_type(Oid typid, int32 typmod, int *width, int *precision, int *scale)
{
	*precision = 0;
	*scale = 0;
	switch (typid)
	{
		case INT2OID:
			*width = 2;
			return A_INT16;
		case INT4OID:
			*width = 4;
			return A_INT32;
		case INT8OID:
			*width = 8;
			return A_INT64;
		case FLOAT4OID:
			*width = 4;
			return A_FLOAT32;
		case FLOAT8OID:
			*width = 8;
			return A_FLOAT64;
		case BOOLOID:
			*width = 0;
			return A_BOOL;
		case TEXTOID:
		case VARCHAROID:
		case JSONOID:
		case JSONBOID:
			*width = 0;
			return A_UTF8;
		case BYTEAOID:
			*width = 0;
			return A_BINARY;
		case DATEOID:
			*width = 4;
			return A_DATE32;
		case TIMEOID:
			*width = 8;
			return A_TIME64;
		case TIMESTAMPOID:
			*width = 8;
			return A_TIMESTAMP;
		case TIMESTAMPTZOID:
			*width = 8;
			return A_TIMESTAMPTZ;
		case UUIDOID:
			*width = 16;
			return A_UUID;
		case NUMERICOID:
			/* numeric(p,s) with p<=38 and 0<=s<=p -> Decimal128; otherwise
			 * (unconstrained, over-precision) fall back to text. */
			if (typmod >= (int32) VARHDRSZ)
			{
				int32		tmp = typmod - VARHDRSZ;
				int			p = (tmp >> 16) & 0xffff;
				int			s = tmp & 0xffff;

				if (p >= 1 && p <= 38 && s >= 0 && s <= p)
				{
					*width = 16;
					*precision = p;
					*scale = s;
					return A_DECIMAL128;
				}
			}
			*width = 0;
			return A_UTF8;		/* text fallback */
		default:
			*width = -1;
			return A_INT32;		/* caller checks width == -1 */
	}
}

/*
 * arrowcol_init
 *		Build an ArrowCol (recursively for nested types) for a column of type
 *		(typid, typmod). A 1-D array becomes A_LIST with one element child; a
 *		named composite becomes A_STRUCT with one child per live field; anything
 *		else is a scalar. Sets *ok = false if any (leaf) type is unsupported.
 *		`column` is the table column's name for a child, so an error about a
 *		nested value names the column; pass NULL for the column itself.
 */
static void
arrowcol_init(ArrowCol *c, const char *name, char *column, Oid typid,
			  int32 typmod, bool *ok)
{
	Oid			elemtype;

	memset(c, 0, sizeof(*c));
	c->name = name ? pstrdup(name) : NULL;
	c->column = column ? column : c->name;
	initStringInfo(&c->valid);
	initStringInfo(&c->fixed);
	initStringInfo(&c->boolvals);
	initStringInfo(&c->vardata);
	initStringInfo(&c->offs);

	elemtype = get_element_type(typid);
	if (OidIsValid(elemtype))
	{
		c->kind = A_LIST;
		c->elemtype = elemtype;
		get_typlenbyvalalign(elemtype, &c->elemlen, &c->elembyval, &c->elemalign);
		c->nchildren = 1;
		c->children = (ArrowCol *) palloc0(sizeof(ArrowCol));
		/* arrays do not carry the element typmod, so pass -1 */
		arrowcol_init(&c->children[0], "item", c->column, elemtype, -1, ok);
		return;
	}

	if (get_typtype(typid) == TYPTYPE_COMPOSITE)
	{
		TupleDesc	td = lookup_rowtype_tupdesc(typid, typmod);
		int			a;
		int			live = 0;
		int			fi = 0;

		for (a = 0; a < td->natts; a++)
			if (!TupleDescAttr(td, a)->attisdropped)
				live++;

		c->kind = A_STRUCT;
		c->nchildren = live;
		c->children = (ArrowCol *) palloc0(sizeof(ArrowCol) * Max(live, 1));
		for (a = 0; a < td->natts; a++)
		{
			Form_pg_attribute fa = TupleDescAttr(td, a);

			if (fa->attisdropped)
				continue;
			arrowcol_init(&c->children[fi++], NameStr(fa->attname), c->column,
						  fa->atttypid, fa->atttypmod, ok);
		}
		ReleaseTupleDesc(td);
		return;
	}

	/* scalar leaf */
	{
		int			width;

		c->kind = arrow_kind_for_type(typid, typmod, &width,
									  &c->precision, &c->scale);
		c->width = width;
		if (width < 0)
		{
			*ok = false;
			return;
		}
		c->convertText = (c->kind == A_UTF8 &&
						  (typid == NUMERICOID || typid == JSONBOID));
		if (c->convertText)
		{
			Oid			outfunc;
			bool		isvarlena;

			getTypeOutputInfo(typid, &outfunc, &isvarlena);
			fmgr_info(outfunc, &c->outFinfo);
		}
	}
}

/* append one row's value for a column */
static void
arrowcol_append(ArrowCol *c, Datum d, bool isnull)
{
	char		one = 1,
				zero = 0;
	__int128	dec = 0;
	int64		unixUsecs = 0;

	/*
	 * Refuse a value that has no Arrow representation, before validity is
	 * written (#2294). Arrow's date32 and timestamp are plain day and
	 * microsecond counts with no infinity, and decimal128 is a scaled integer
	 * with no NaN. Writing such a value as a null lost it in silence, and
	 * writing PostgreSQL's own sentinel would give other readers a real,
	 * far-off date, so the export fails instead. It names the table column
	 * (also for an array element or a composite field) and the value, in the
	 * words export_parquet uses for the same values (#2078). The decimal is
	 * computed here, so it is ready for the value buffer below.
	 *
	 * A finite timestamp after 294247-01-10 04:00:54.775807 does not fit in
	 * Arrow's int64 microseconds since 1970-01-01. Refuse it rather than
	 * write a wrapped value or lose it as a null (#2085).
	 */
	if (!isnull)
	{
		switch (c->kind)
		{
			case A_DATE32:
				if (DATE_NOT_FINITE(DatumGetDateADT(d)))
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
							 errmsg("columnar: a value in column \"%s\" is %s, which an Arrow date cannot represent",
									c->column ? c->column : "?",
									DATE_IS_NOBEGIN(DatumGetDateADT(d)) ? "-infinity" : "infinity"),
							 errdetail("Arrow stores a date as a count of days since 1970-01-01, with no infinity."),
							 errhint("Replace the value before the export, for example with NULL or a far-off date.")));
				break;
			case A_TIMESTAMP:
			case A_TIMESTAMPTZ:
				if (TIMESTAMP_NOT_FINITE(DatumGetTimestamp(d)))
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
							 errmsg("columnar: a value in column \"%s\" is %s, which an Arrow timestamp cannot represent",
									c->column ? c->column : "?",
									TIMESTAMP_IS_NOBEGIN(DatumGetTimestamp(d)) ? "-infinity" : "infinity"),
							 errdetail("Arrow stores a timestamp as a count of microseconds since 1970-01-01, with no infinity."),
							 errhint("Replace the value before the export, for example with NULL or a far-off timestamp.")));
				else if (pg_add_s64_overflow((int64) DatumGetTimestamp(d),
											 PG_TO_UNIX_USECS, &unixUsecs))
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
							 errmsg("columnar: a value in column \"%s\" is out of range for an Arrow timestamp",
									c->column ? c->column : "?"),
							 errdetail("Arrow stores a timestamp as 64-bit microseconds since 1970-01-01, so its last value is 294247-01-10 04:00:54.775807.")));
				break;
			case A_DECIMAL128:
				if (!numeric_to_int128(d, c->scale, &dec))
					ereport(ERROR,
							(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
							 errmsg("columnar: a value in column \"%s\" is %s, which an Arrow decimal cannot represent",
									c->column ? c->column : "?",
									DatumGetCString(DirectFunctionCall1(numeric_out, d))),
							 errdetail("A numeric(%d,%d) column is written as an Arrow decimal128, which has no NaN or infinity.",
									   c->precision, c->scale),
							 errhint("Replace the value before the export, or declare the column as unconstrained numeric, which is written as text.")));
				break;
			default:
				break;
		}
	}

	appendStringInfoChar(&c->valid, isnull ? zero : one);
	if (isnull)
		c->nullCount++;

	switch (c->kind)
	{
		case A_INT16:
			{
				int16		v = isnull ? 0 : DatumGetInt16(d);

				appendBinaryStringInfo(&c->fixed, (char *) &v, 2);
				break;
			}
		case A_INT32:
			{
				int32		v = isnull ? 0 : DatumGetInt32(d);

				appendBinaryStringInfo(&c->fixed, (char *) &v, 4);
				break;
			}
		case A_INT64:
			{
				int64		v = isnull ? 0 : DatumGetInt64(d);

				appendBinaryStringInfo(&c->fixed, (char *) &v, 8);
				break;
			}
		case A_FLOAT32:
			{
				float4		v = isnull ? 0 : DatumGetFloat4(d);

				appendBinaryStringInfo(&c->fixed, (char *) &v, 4);
				break;
			}
		case A_FLOAT64:
			{
				float8		v = isnull ? 0 : DatumGetFloat8(d);

				appendBinaryStringInfo(&c->fixed, (char *) &v, 8);
				break;
			}
		case A_DATE32:
			{
				int32		v = isnull ? 0 :
					(int32) (DatumGetDateADT(d) + PG_TO_UNIX_DAYS);

				appendBinaryStringInfo(&c->fixed, (char *) &v, 4);
				break;
			}
		case A_TIME64:
			{
				int64		v = isnull ? 0 : (int64) DatumGetTimeADT(d);

				appendBinaryStringInfo(&c->fixed, (char *) &v, 8);
				break;
			}
		case A_TIMESTAMP:
		case A_TIMESTAMPTZ:
			{
				int64		v = isnull ? 0 : unixUsecs;

				appendBinaryStringInfo(&c->fixed, (char *) &v, 8);
				break;
			}
		case A_UUID:
			{
				static const char zeros[UUID_LEN] = {0};

				if (isnull)
					appendBinaryStringInfo(&c->fixed, zeros, UUID_LEN);
				else
					appendBinaryStringInfo(&c->fixed,
										   (char *) DatumGetUUIDP(d)->data, UUID_LEN);
				break;
			}
		case A_DECIMAL128:
			{
				char		buf[16];

				if (isnull)
					memset(buf, 0, 16);
				else
					memcpy(buf, &dec, 16);	/* little-endian two's complement */
				appendBinaryStringInfo(&c->fixed, buf, 16);
				break;
			}
		case A_BOOL:
			appendStringInfoChar(&c->boolvals,
								 (!isnull && DatumGetBool(d)) ? 1 : 0);
			break;
		case A_UTF8:
		case A_BINARY:
			{
				if (!isnull)
				{
					if (c->convertText)
					{
						/* the text arrowcol_value_bytes made, or a new one */
						int			len = 0;
						char	   *str = PgcTextQueuePop(&c->pending, d, &len);

						if (str == NULL)
						{
							str = OutputFunctionCall(&c->outFinfo, d);
							len = (int) strlen(str);
						}

						if (len > 0)
							appendBinaryStringInfo(&c->vardata, str, len);
						c->running += len;
						pfree(str);
					}
					else
					{
						struct varlena *v = PG_DETOAST_DATUM_PACKED(d);
						int			len = VARSIZE_ANY_EXHDR(v);

						appendBinaryStringInfo(&c->vardata, VARDATA_ANY(v), len);
						c->running += len;
					}
				}
				appendBinaryStringInfo(&c->offs, (char *) &c->running, 4);
				break;
			}
		case A_LIST:
			{
				/* flatten the array's elements into the child; the list offset is
				 * the running element count (a NULL or empty list adds none) */
				if (!isnull)
				{
					ArrayType  *arr = DatumGetArrayTypeP(d);
					Datum	   *elems;
					bool	   *enulls;
					int			nelems;
					int			k;

					if (ARR_NDIM(arr) > 1)
						ereport(ERROR,
								(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								 errmsg("columnar.export_arrow does not support multi-dimensional arrays")));

					deconstruct_array(arr, c->elemtype, c->elemlen,
									  c->elembyval, c->elemalign,
									  &elems, &enulls, &nelems);
					for (k = 0; k < nelems; k++)
						arrowcol_append(&c->children[0], elems[k], enulls[k]);
					c->running += nelems;
				}
				appendBinaryStringInfo(&c->offs, (char *) &c->running, 4);
				break;
			}
		case A_STRUCT:
			{
				int			k;

				if (isnull)
				{
					/* a null struct still contributes one (null) value per child */
					for (k = 0; k < c->nchildren; k++)
						arrowcol_append(&c->children[k], (Datum) 0, true);
				}
				else
				{
					HeapTupleHeader th = DatumGetHeapTupleHeader(d);
					Oid			tupType = HeapTupleHeaderGetTypeId(th);
					int32		tupTypmod = HeapTupleHeaderGetTypMod(th);
					TupleDesc	td = lookup_rowtype_tupdesc(tupType, tupTypmod);
					HeapTupleData tmptup;
					Datum	   *av = palloc(sizeof(Datum) * td->natts);
					bool	   *an = palloc(sizeof(bool) * td->natts);
					int			a;
					int			fi = 0;

					tmptup.t_len = HeapTupleHeaderGetDatumLength(th);
					ItemPointerSetInvalid(&tmptup.t_self);
					tmptup.t_tableOid = InvalidOid;
					tmptup.t_data = th;
					heap_deform_tuple(&tmptup, td, av, an);
					for (a = 0; a < td->natts; a++)
					{
						if (TupleDescAttr(td, a)->attisdropped)
							continue;
						arrowcol_append(&c->children[fi], av[a], an[a]);
						fi++;
					}
					ReleaseTupleDesc(td);
				}
				break;
			}
	}
}

/*
 * Where the export writes, and what the IPC file format's footer needs (#2121):
 * the byte offset of each RecordBatch message, its metadata length (prefix and
 * padding included) and its body length. The block index lives in `cxt`, which
 * outlives the per-batch context the messages are built in.
 */
typedef struct ArrowOut
{
	PqSink	   *snk;
	int64		pos;			/* bytes written so far */
	bool		file;			/* the IPC file format: index the batches */
	int			nblocks;
	int			maxblocks;
	int64	   *blkOff;
	int32	   *blkMeta;
	int64	   *blkBody;
	MemoryContext cxt;
}			ArrowOut;

/* the magic that opens and closes an Arrow IPC file (not a stream) */
#define ARROW_FILE_MAGIC "ARROW1"

static void
arrow_out_write(ArrowOut *out, const void *buf, size_t n)
{
	PgColumnarSinkWrite(out->snk, buf, n);
	out->pos += (int64) n;
}

/* record one RecordBatch message for the footer, when writing the file format */
static void
arrow_out_block(ArrowOut *out, int64 off, int32 metaLen, int64 bodyLen)
{
	if (!out->file)
		return;
	if (out->nblocks == out->maxblocks)
	{
		int			newmax = Max(16, out->maxblocks * 2);

		if (out->blkOff == NULL)
		{
			out->blkOff = MemoryContextAlloc(out->cxt, sizeof(int64) * newmax);
			out->blkMeta = MemoryContextAlloc(out->cxt, sizeof(int32) * newmax);
			out->blkBody = MemoryContextAlloc(out->cxt, sizeof(int64) * newmax);
		}
		else
		{
			out->blkOff = repalloc(out->blkOff, sizeof(int64) * newmax);
			out->blkMeta = repalloc(out->blkMeta, sizeof(int32) * newmax);
			out->blkBody = repalloc(out->blkBody, sizeof(int64) * newmax);
		}
		out->maxblocks = newmax;
	}
	out->blkOff[out->nblocks] = off;
	out->blkMeta[out->nblocks] = metaLen;
	out->blkBody[out->nblocks] = bodyLen;
	out->nblocks++;
}

/* append `body` with one buffer of `bytes`/`len`, 8-padded; record Buffer meta */
static void
body_add_buffer(StringInfo body, int64 *offsets, int64 *lengths, int *nbuf,
				const char *bytes, int64 len)
{
	static const char zeros[8] = {0};
	int64		pad;

	offsets[*nbuf] = body->len;
	lengths[*nbuf] = len;
	(*nbuf)++;
	if (len > 0)
		appendBinaryStringInfo(body, bytes, len);
	pad = (8 - (body->len % 8)) % 8;
	if (pad > 0)
		appendBinaryStringInfo(body, zeros, pad);
}

/* number of Arrow FieldNodes an ArrowCol contributes (itself plus descendants) */
static int
arrow_count_nodes(ArrowCol *c)
{
	int			n = 1;
	int			i;

	for (i = 0; i < c->nchildren; i++)
		n += arrow_count_nodes(&c->children[i]);
	return n;
}

/* number of Arrow buffers an ArrowCol contributes (itself plus descendants) */
static int
arrow_count_buffers(ArrowCol *c)
{
	int			n;
	int			i;

	switch (c->kind)
	{
		case A_UTF8:
		case A_BINARY:
			n = 3;				/* validity, offsets, data */
			break;
		case A_LIST:
			n = 2;				/* validity, offsets */
			break;
		case A_STRUCT:
			n = 1;				/* validity only */
			break;
		default:
			n = 2;				/* validity, values (fixed or bool bits) */
			break;
	}
	for (i = 0; i < c->nchildren; i++)
		n += arrow_count_buffers(&c->children[i]);
	return n;
}

/* append this node's FieldNode {length, null_count}, pre-order over children */
static void
arrow_emit_nodes(ArrowCol *c, int64 *nodeLen, int64 *nodeNull, int *nn)
{
	int			i;

	nodeLen[*nn] = c->valid.len;	/* one validity byte was appended per value */
	nodeNull[*nn] = c->nullCount;
	(*nn)++;
	for (i = 0; i < c->nchildren; i++)
		arrow_emit_nodes(&c->children[i], nodeLen, nodeNull, nn);
}

/* append this node's buffers to body (pre-order), packing validity into a bitmap */
static void
arrow_emit_buffers(StringInfo body, ArrowCol *c,
				   int64 *bufOff, int64 *bufLen, int *nb)
{
	int			nvals = c->valid.len;
	int			vlen = (nvals + 7) / 8;
	char	   *validbits = palloc0(Max(vlen, 1));
	int			r;
	int			i;

	for (r = 0; r < nvals; r++)
		if (c->valid.data[r])
			validbits[r >> 3] |= (1 << (r & 7));
	body_add_buffer(body, bufOff, bufLen, nb, validbits, vlen);

	switch (c->kind)
	{
		case A_BOOL:
			{
				char	   *bits = palloc0(Max(vlen, 1));

				for (r = 0; r < nvals; r++)
					if (c->boolvals.data[r])
						bits[r >> 3] |= (1 << (r & 7));
				body_add_buffer(body, bufOff, bufLen, nb, bits, vlen);
				break;
			}
		case A_UTF8:
		case A_BINARY:
			body_add_buffer(body, bufOff, bufLen, nb, c->offs.data, c->offs.len);
			body_add_buffer(body, bufOff, bufLen, nb, c->vardata.data, c->vardata.len);
			break;
		case A_LIST:
			body_add_buffer(body, bufOff, bufLen, nb, c->offs.data, c->offs.len);
			break;
		case A_STRUCT:
			break;				/* validity only; children carry the data */
		default:
			body_add_buffer(body, bufOff, bufLen, nb, c->fixed.data, c->fixed.len);
			break;
	}

	for (i = 0; i < c->nchildren; i++)
		arrow_emit_buffers(body, &c->children[i], bufOff, bufLen, nb);
}

/* build a schema Field (recursively for nested types) and return its offset */
static uint32
arrow_build_field(FBB *b, ArrowCol *c)
{
	uint32		nameOff = pgc_fb_create_string(b, c->name ? c->name : "");
	uint8		typetag;
	uint32		typeOff;
	uint32		childrenVec = 0;
	uint32	   *childOff = NULL;
	int			i;

	if (c->nchildren > 0)
	{
		childOff = palloc(sizeof(uint32) * c->nchildren);
		for (i = 0; i < c->nchildren; i++)
			childOff[i] = arrow_build_field(b, &c->children[i]);
		pgc_fb_start_vector(b, 4, c->nchildren, 4);
		for (i = c->nchildren - 1; i >= 0; i--)
			pgc_fb_push_uoffset(b, childOff[i]);
		childrenVec = pgc_fb_end_vector(b, c->nchildren);
	}

	typeOff = pgc_fb_arrow_type(b, c->kind, c->precision, c->scale, &typetag);

	pgc_fb_start(b, 7);
	pgc_fb_add_offset(b, 0, nameOff);	/* name */
	pgc_fb_add_bool(b, 1, true, false); /* nullable */
	pgc_fb_add_u8(b, 2, typetag, 0);	/* type_type */
	pgc_fb_add_offset(b, 3, typeOff);	/* type */
	if (c->nchildren > 0)
		pgc_fb_add_offset(b, 5, childrenVec);	/* children (Field slot 5) */
	return pgc_fb_end(b);
}

/* build one RecordBatch (metadata + body) and write it */
static void
write_record_batch(ArrowOut *out, ArrowCol *cols, int ncols, int64 nrows)
{
	StringInfoData body;
	FBB			b;
	int64	   *nodeLen;
	int64	   *nodeNull;
	int64	   *bufOff;
	int64	   *bufLen;
	int			totalNodes = 0;
	int			totalBufs = 0;
	int			nnodes = 0,
				nbuf = 0;
	int			i;
	uint32		nodesVec,
				bufsVec,
				rbOff,
				msgOff;
	uint32		cont = 0xFFFFFFFF;
	uint32		metaLen;
	uint32		metaPad;

	/* size the node/buffer arrays for the whole (possibly nested) field tree */
	for (i = 0; i < ncols; i++)
	{
		totalNodes += arrow_count_nodes(&cols[i]);
		totalBufs += arrow_count_buffers(&cols[i]);
	}
	nodeLen = palloc(sizeof(int64) * Max(totalNodes, 1));
	nodeNull = palloc(sizeof(int64) * Max(totalNodes, 1));
	bufOff = palloc(sizeof(int64) * Max(totalBufs, 1));
	bufLen = palloc(sizeof(int64) * Max(totalBufs, 1));

	initStringInfo(&body);

	/* nodes and buffers are each laid out pre-order across all fields */
	for (i = 0; i < ncols; i++)
	{
		arrow_emit_nodes(&cols[i], nodeLen, nodeNull, &nnodes);
		arrow_emit_buffers(&body, &cols[i], bufOff, bufLen, &nbuf);
	}

	/* ---- RecordBatch metadata flatbuffer ---- */
	pgc_fb_init(&b);

	/* nodes vector: [FieldNode{length,null_count}] structs, 16B/8-align */
	pgc_fb_start_vector(&b, 16, nnodes, 8);
	for (i = nnodes - 1; i >= 0; i--)
	{
		pgc_fb_prep(&b, 8, 0);
		pgc_fb_place(&b, &nodeNull[i], 8);	/* null_count (higher) */
		pgc_fb_place(&b, &nodeLen[i], 8);	/* length (lower) */
	}
	nodesVec = pgc_fb_end_vector(&b, nnodes);

	/* buffers vector: [Buffer{offset,length}] structs */
	pgc_fb_start_vector(&b, 16, nbuf, 8);
	for (i = nbuf - 1; i >= 0; i--)
	{
		pgc_fb_prep(&b, 8, 0);
		pgc_fb_place(&b, &bufLen[i], 8); /* length (higher) */
		pgc_fb_place(&b, &bufOff[i], 8); /* offset (lower) */
	}
	bufsVec = pgc_fb_end_vector(&b, nbuf);

	pgc_fb_start(&b, 4);
	pgc_fb_add_i64(&b, 0, nrows, 0);
	pgc_fb_add_offset(&b, 1, nodesVec);
	pgc_fb_add_offset(&b, 2, bufsVec);
	rbOff = pgc_fb_end(&b);

	pgc_fb_start(&b, 5);
	pgc_fb_add_i16(&b, 0, ARROW_METADATA_V5, 0);
	pgc_fb_add_u8(&b, 1, ARROW_MSG_RecordBatch, 0);
	pgc_fb_add_offset(&b, 2, rbOff);
	pgc_fb_add_i64(&b, 3, body.len, 0); /* bodyLength */
	msgOff = pgc_fb_end(&b);
	pgc_fb_finish(&b, msgOff);

	/* ---- write encapsulated message ---- */
	metaLen = b.tail;
	metaPad = (8 - (metaLen % 8)) % 8;
	{
		uint32		metaLenField = metaLen + metaPad;
		static const char zeros[8] = {0};
		int64		start = out->pos;

		arrow_out_write(out, &cont, 4);
		arrow_out_write(out, &metaLenField, 4);
		arrow_out_write(out, b.buf + b.cap - b.tail, metaLen);
		if (metaPad)
			arrow_out_write(out, zeros, metaPad);
		if (body.len > 0)
			arrow_out_write(out, body.data, body.len);

		/* the footer's Block counts the 8-byte prefix as metadata (#2121) */
		arrow_out_block(out, start, (int32) (8 + metaLenField), (int64) body.len);
	}

	pfree(b.buf);
	pfree(body.data);
}

/*
 * arrowcol_bytes
 *		The bytes one column has buffered for the current batch, its children
 *		included (#1811).
 */
static int64
arrowcol_bytes(const ArrowCol *c)
{
	int64		bytes = (int64) c->valid.len + c->fixed.len + c->boolvals.len +
		c->vardata.len + c->offs.len;
	int			k;

	for (k = 0; k < c->nchildren; k++)
		bytes += arrowcol_bytes(&c->children[k]);
	return bytes;
}

/*
 * arrowcol_value_bytes
 *		An upper bound on the bytes arrowcol_append adds for one value, counted
 *		in the column's written form (#1811, #1843 review): the validity byte,
 *		the fixed width or the offset, and the bytes of a variable-length value.
 *		A numeric or jsonb written as text is measured by its text, which can be
 *		far longer than the stored value. The column keeps that text for
 *		arrowcol_append, which takes the texts in the same order, so each value
 *		converts once.
 */
static int64
arrowcol_value_bytes(ArrowCol *c, Datum d, bool isnull)
{
	int64		bytes = 1;		/* validity */
	int			k;

	switch (c->kind)
	{
		case A_BOOL:
			return bytes + 1;
		case A_UTF8:
		case A_BINARY:
			bytes += 4;			/* offset */
			if (isnull)
				return bytes;
			if (c->convertText)
			{
				char	   *str = OutputFunctionCall(&c->outFinfo, d);
				int			len = (int) strlen(str);

				bytes += (int64) len;
				PgcTextQueuePush(&c->pending, d, str, len);
			}
			else
				bytes += (int64) toast_raw_datum_size(d) - VARHDRSZ;
			return bytes;
		case A_LIST:
			bytes += 4;			/* list offset */
			if (!isnull)
			{
				ArrowCol   *e = &c->children[0];
				ArrayType  *arr = DatumGetArrayTypeP(d);
				int			n = ArrayGetNItems(ARR_NDIM(arr), ARR_DIMS(arr));

				if (e->nchildren == 0 && !e->convertText &&
					e->kind != A_UTF8 && e->kind != A_BINARY)
					bytes += (int64) n * (1 + Max(e->width, 1));
				else if (e->nchildren == 0 && !e->convertText)
					bytes += (int64) n * (1 + 4) + ARR_SIZE(arr);
				else
				{
					Datum	   *elems;
					bool	   *enulls;
					int			nelems;

					deconstruct_array(arr, c->elemtype, c->elemlen,
									  c->elembyval, c->elemalign,
									  &elems, &enulls, &nelems);
					for (k = 0; k < nelems; k++)
						bytes += arrowcol_value_bytes(e, elems[k], enulls[k]);
					pfree(elems);
					pfree(enulls);
				}
				if ((Pointer) arr != DatumGetPointer(d))
					pfree(arr);
			}
			return bytes;
		case A_STRUCT:
			if (isnull)
			{
				for (k = 0; k < c->nchildren; k++)
					bytes += arrowcol_value_bytes(&c->children[k], (Datum) 0, true);
			}
			else
			{
				HeapTupleHeader th = DatumGetHeapTupleHeader(d);
				TupleDesc	td = lookup_rowtype_tupdesc(HeapTupleHeaderGetTypeId(th),
														HeapTupleHeaderGetTypMod(th));
				HeapTupleData tmptup;
				Datum	   *av = palloc(sizeof(Datum) * td->natts);
				bool	   *an = palloc(sizeof(bool) * td->natts);
				int			a;
				int			fi = 0;

				tmptup.t_len = HeapTupleHeaderGetDatumLength(th);
				ItemPointerSetInvalid(&tmptup.t_self);
				tmptup.t_tableOid = InvalidOid;
				tmptup.t_data = th;
				heap_deform_tuple(&tmptup, td, av, an);
				for (a = 0; a < td->natts; a++)
				{
					if (TupleDescAttr(td, a)->attisdropped)
						continue;
					bytes += arrowcol_value_bytes(&c->children[fi], av[a], an[a]);
					fi++;
				}
				ReleaseTupleDesc(td);
				pfree(av);
				pfree(an);
			}
			return bytes;
		default:
			return bytes + c->width;
	}
}

/* write the buffered rows as one RecordBatch, then reset the columns */
static void
arrow_flush_batch(ArrowOut *out, ArrowCol *cols, int ncols, int64 nrows,
				  MemoryContext batchCtx)
{
	MemoryContext oldCtx = MemoryContextSwitchTo(batchCtx);
	int			i;

	write_record_batch(out, cols, ncols, nrows);
	MemoryContextSwitchTo(oldCtx);
	MemoryContextReset(batchCtx);
	for (i = 0; i < ncols; i++)
		arrowcol_reset(&cols[i]);
}

/*
 * arrow_build_schema
 *		Build the Schema table for `cols` into `b` and return its offset. The
 *		Schema message and the IPC file footer each carry one (#2121).
 */
static uint32
arrow_build_schema(FBB *b, ArrowCol *cols, int ncols)
{
	uint32	   *fieldOff = palloc(sizeof(uint32) * Max(ncols, 1));
	uint32		vec;
	int			i;

	for (i = 0; i < ncols; i++)
		fieldOff[i] = arrow_build_field(b, &cols[i]);
	pgc_fb_start_vector(b, 4, ncols, 4);
	for (i = ncols - 1; i >= 0; i--)
		pgc_fb_push_uoffset(b, fieldOff[i]);
	vec = pgc_fb_end_vector(b, ncols);
	pfree(fieldOff);

	pgc_fb_start(b, 4);
	/* endianness Little=0 is the default, so omit slot 0 */
	pgc_fb_add_offset(b, 1, vec);	/* fields */
	return pgc_fb_end(b);
}

/*
 * arrow_write_footer
 *		End an IPC file (#2121): the Footer flatbuffer, its int32 length, and
 *		"ARROW1". The Footer (File.fbs) holds the schema again and one Block per
 *		RecordBatch message, {offset, metaDataLength, bodyLength}, so a reader
 *		can find any batch without reading the stream from its start. This
 *		writer emits no dictionaries, so that vector is empty.
 */
static void
arrow_write_footer(ArrowOut *out, ArrowCol *cols, int ncols)
{
	FBB			b;
	uint32		schemaOff,
				dictVec,
				batchVec,
				footerOff;
	int32		footerLen;
	int			i;

	pgc_fb_init(&b);
	schemaOff = arrow_build_schema(&b, cols, ncols);

	/* Block is a 24-byte struct: offset i64, metaDataLength i32, 4 pad, bodyLength i64 */
	pgc_fb_start_vector(&b, 24, 0, 8);
	dictVec = pgc_fb_end_vector(&b, 0);

	pgc_fb_start_vector(&b, 24, out->nblocks, 8);
	for (i = out->nblocks - 1; i >= 0; i--)
	{
		pgc_fb_prep(&b, 8, 0);
		pgc_fb_place(&b, &out->blkBody[i], 8);	/* bodyLength (highest) */
		pgc_fb_pad(&b, 4);
		pgc_fb_place(&b, &out->blkMeta[i], 4);	/* metaDataLength */
		pgc_fb_place(&b, &out->blkOff[i], 8);	/* offset (lowest) */
	}
	batchVec = pgc_fb_end_vector(&b, out->nblocks);

	pgc_fb_start(&b, 4);
	pgc_fb_add_i16(&b, 0, ARROW_METADATA_V5, 0);	/* version */
	pgc_fb_add_offset(&b, 1, schemaOff);	/* schema */
	pgc_fb_add_offset(&b, 2, dictVec);	/* dictionaries */
	pgc_fb_add_offset(&b, 3, batchVec); /* recordBatches */
	footerOff = pgc_fb_end(&b);
	pgc_fb_finish(&b, footerOff);

	footerLen = (int32) b.tail;
	arrow_out_write(out, b.buf + b.cap - b.tail, b.tail);
	arrow_out_write(out, &footerLen, 4);
	arrow_out_write(out, ARROW_FILE_MAGIC, 6);
	pfree(b.buf);
}

/*
 * pgcolumnar_export_arrow
 *		SQL: pgcolumnar.export_arrow(rel regclass, path text,
 *		format text DEFAULT 'stream') -> bigint.
 *		Write a columnar table to an Arrow IPC stream file, or with format
 *		'file' to an Arrow IPC file (#2121); returns the number of rows
 *		written.
 */
Datum
pgcolumnar_export_arrow(PG_FUNCTION_ARGS)
{
	Oid			relid;
	text	   *pathText;
	char	   *path;
	Relation	rel;
	TupleDesc	tupdesc;
	int			ncols;
	ArrowCol   *cols;
	Snapshot	snapshot;
	PgColumnarReadState *readState;
	Datum	   *values;
	bool	   *nulls;
	uint64		rowNumber;
	int64		total = 0;
	int64		batchRows = 0;
	PqSink	   *snk;
	ArrowOut	out;
	bool		fileFormat = false;
	FBB			b;
	int			i;
	uint32		schemaOff,
				msgOff;
	MemoryContext batchCtx,
				oldCtx;
	int		   *live;
	Datum	   *liveValues;
	bool	   *liveNulls;
	PgColumnarVirtualGen * volatile vgen = NULL;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("relation and path must not be null")));

	if (!has_privs_of_role(GetUserId(), ROLE_PG_WRITE_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_write_server_files role to write a server file")));

	relid = PG_GETARG_OID(0);
	pathText = PG_GETARG_TEXT_PP(1);
	path = text_to_cstring(pathText);
	PgColumnarRefuseS3AliasWrite("export_arrow", path);

	/*
	 * The format (#2121): 'stream', the default, or 'file'. Checked before
	 * the source or the target is touched. The two-argument call is the
	 * default's, so it writes what it always wrote.
	 */
	if (PG_NARGS() >= 3)
	{
		char	   *format;

		if (PG_ARGISNULL(2))
			ereport(ERROR,
					(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
					 errmsg("format must not be null"),
					 errhint("Use 'stream' or 'file'.")));
		format = text_to_cstring(PG_GETARG_TEXT_PP(2));
		if (pg_strcasecmp(format, "file") == 0)
			fileFormat = true;
		else if (pg_strcasecmp(format, "stream") != 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("invalid export_arrow format \"%s\"", format),
					 errhint("Use 'stream' or 'file'.")));
	}

	/*
	 * The lock before the checks (#2476). Taking it accepts what committed while
	 * it waited, so a REVOKE or a policy that commits during the wait is seen.
	 * table_open below takes it again.
	 */
	LockRelationOid(relid, AccessShareLock);

	/*
	 * SELECT on the source, before the file is opened (#559). The server-file
	 * role above governs writing a file; it says nothing about reading this
	 * relation, so without this a pg_write_server_files member could dump any
	 * columnar table it cannot SELECT. The parallel twin already checks this
	 * (columnar_parallel_export.c:471).
	 */
	{
		AclResult	ac = pg_class_aclcheck(relid, GetUserId(), ACL_SELECT);

		if (ac != ACLCHECK_OK)
			aclcheck_error(ac, OBJECT_TABLE, get_rel_name(relid));
	}

	/* RLS after the ACL check, matching core's ordering (#563). */
	PgColumnarRequireNoRowSecurity(relid);

	rel = table_open(relid, AccessShareLock);
	PgColumnarRefusePartitioned(relid);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, AccessShareLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	tupdesc = RelationGetDescr(rel);

	/*
	 * The live columns only: output column i is attribute live[i]. A dropped
	 * column stays in the tuple descriptor, so a table that ever lost one
	 * still has it there (#2076).
	 */
	live = palloc(sizeof(int) * Max(tupdesc->natts, 1));
	ncols = 0;
	for (i = 0; i < tupdesc->natts; i++)
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			live[ncols++] = i;
	if (ncols > 16)
	{
		table_close(rel, AccessShareLock);
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar.export_arrow supports at most 16 columns")));
	}

	cols = palloc0(sizeof(ArrowCol) * Max(ncols, 1));
	for (i = 0; i < ncols; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, live[i]);
		bool		ok = true;

		/* build the (possibly nested) accumulator tree for this column */
		arrowcol_init(&cols[i], NameStr(att->attname), NULL,
					  att->atttypid, att->atttypmod, &ok);
		if (!ok)
		{
			table_close(rel, AccessShareLock);
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" has type %s, which columnar.export_arrow does not support",
							NameStr(att->attname),
							format_type_be(att->atttypid))));
		}
		arrowcol_reset(&cols[i]);
	}

	snk = PgColumnarSinkOpen(path);
	memset(&out, 0, sizeof(out));
	out.snk = snk;
	out.file = fileFormat;
	out.cxt = CurrentMemoryContext;
	PG_TRY();
	{

	/*
	 * The IPC file format opens with "ARROW1" padded to 8 bytes; the stream
	 * follows (#2121).
	 */
	if (out.file)
	{
		static const char head[8] = {'A', 'R', 'R', 'O', 'W', '1', 0, 0};

		arrow_out_write(&out, head, 8);
	}

	/* ---- Schema message ---- */
	pgc_fb_init(&b);
	schemaOff = arrow_build_schema(&b, cols, ncols);

	pgc_fb_start(&b, 5);
	pgc_fb_add_i16(&b, 0, ARROW_METADATA_V5, 0);
	pgc_fb_add_u8(&b, 1, ARROW_MSG_Schema, 0);
	pgc_fb_add_offset(&b, 2, schemaOff);
	msgOff = pgc_fb_end(&b);
	pgc_fb_finish(&b, msgOff);

	{
		uint32		cont = 0xFFFFFFFF;
		uint32		metaLen = b.tail;
		uint32		metaPad = (8 - (metaLen % 8)) % 8;
		uint32		metaLenField = metaLen + metaPad;
		static const char zeros[8] = {0};

		arrow_out_write(&out, &cont, 4);
		arrow_out_write(&out, &metaLenField, 4);
		arrow_out_write(&out, b.buf + b.cap - b.tail, metaLen);
		if (metaPad)
			arrow_out_write(&out, zeros, metaPad);
	}
	pfree(b.buf);

	/* ---- RecordBatch messages ---- */
	batchCtx = AllocSetContextCreate(CurrentMemoryContext,
									 "columnar arrow batch",
									 ALLOCSET_DEFAULT_SIZES);

	/* the reader fills one slot per attribute, dropped ones included */
	values = palloc(sizeof(Datum) * Max(tupdesc->natts, 1));
	nulls = palloc(sizeof(bool) * Max(tupdesc->natts, 1));
	liveValues = palloc(sizeof(Datum) * Max(ncols, 1));
	liveNulls = palloc(sizeof(bool) * Max(ncols, 1));

	PgColumnarFlushForRead(rel);
	snapshot = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
	readState = PgColumnarBeginRead(rel, snapshot, NULL, NULL, 0, NULL);
	vgen = PgColumnarVirtualGenBegin(rel);

	while (PgColumnarReadNextRow(readState, values, nulls, &rowNumber))
	{
		int64		batchBytes = 0;
		int64		rowBytes = 0;

		CHECK_FOR_INTERRUPTS();

		PgColumnarVirtualGenEval(vgen, values, nulls);

		for (i = 0; i < ncols; i++)
		{
			liveValues[i] = values[live[i]];
			liveNulls[i] = nulls[live[i]];
		}

		/*
		 * Cut by bytes too (#1811): write the batch before a row that would
		 * take its buffered bytes past the cap. The batch body is built in
		 * one allocation, capped at 1 GiB. The row is counted as written,
		 * not as stored (#1843 review).
		 */
		for (i = 0; i < ncols; i++)
		{
			batchBytes += arrowcol_bytes(&cols[i]);
			rowBytes += arrowcol_value_bytes(&cols[i], liveValues[i], liveNulls[i]);
		}
		if (batchRows > 0 &&
			batchBytes + rowBytes > (int64) pgcolumnar_export_group_bytes)
		{
			arrow_flush_batch(&out, cols, ncols, batchRows, batchCtx);
			batchRows = 0;
		}

		for (i = 0; i < ncols; i++)
			arrowcol_append(&cols[i], liveValues[i], liveNulls[i]);
		batchRows++;
		total++;

		if (batchRows == ARROW_BATCH_ROWS)
		{
			arrow_flush_batch(&out, cols, ncols, batchRows, batchCtx);
			batchRows = 0;
		}
	}
	PgColumnarVirtualGenEnd(vgen);
	vgen = NULL;
	PgColumnarEndRead(readState);

	if (batchRows > 0)
	{
		oldCtx = MemoryContextSwitchTo(batchCtx);
		write_record_batch(&out, cols, ncols, batchRows);
		MemoryContextSwitchTo(oldCtx);
	}

	/* ---- end-of-stream marker ---- */
	{
		uint32		cont = 0xFFFFFFFF;
		uint32		zero = 0;

		arrow_out_write(&out, &cont, 4);
		arrow_out_write(&out, &zero, 4);
	}

	/* ---- the IPC file format's footer (#2121) ---- */
	if (out.file)
		arrow_write_footer(&out, cols, ncols);

	/*
	 * Commit: the final name appears only here, whole (#394). Any failure
	 * above unwinds through the CATCH, which removes the temp file; the
	 * final path is never touched on error.
	 */
	PgColumnarSinkFinish(snk);
	}
	PG_CATCH();
	{
		PgColumnarVirtualGenEnd(vgen);
		PgColumnarSinkAbortAndRethrow(snk);	/* never returns (#1741) */
	}
	PG_END_TRY();

	table_close(rel, AccessShareLock);
	PG_RETURN_INT64(total);
}

/* =========================================================================
 * Arrow IPC import: pgcolumnar.import_arrow(rel regclass, path text), and
 * pgcolumnar.read_arrow(path text), which returns the rows in place (#2121).
 *
 * Reads an Arrow IPC stream or file (as pgcolumnar.export_arrow writes, and as
 * pyarrow writes), from a local path or an object-store URL (#2121), and
 * inserts its rows into an existing columnar table whose column types match
 * the file's schema, or returns them under the caller's column definition
 * list, using the reverse of the export type mapping. A body compressed with LZ4_FRAME or
 * ZSTD is decompressed, and a dictionary-encoded field is decoded through its
 * DictionaryBatch messages, deltas and replacements included (#2117).
 * Because it parses an external file, every metadata and body read is
 * bounds-checked, as is every decompressed length and dictionary index, and a
 * malformed file raises ERRCODE_DATA_CORRUPTED rather than reading out of
 * bounds.
 * ========================================================================= */

#define IMPORT_CORRUPT(msg) \
	ereport(ERROR, \
			(errcode(ERRCODE_DATA_CORRUPTED), \
			 errmsg("columnar: malformed Arrow IPC file: %s", (msg))))


/* ---- bounds-checked little-endian FlatBuffers reader ---- */
static uint8
fbr_u8(const uint8 *b, uint32 len, uint32 pos)
{
	if ((uint64) pos + 1 > len)
		IMPORT_CORRUPT("truncated u8");
	return b[pos];
}
static uint16
fbr_u16(const uint8 *b, uint32 len, uint32 pos)
{
	uint16		v;

	if ((uint64) pos + 2 > len)
		IMPORT_CORRUPT("truncated u16");
	memcpy(&v, b + pos, 2);
	return v;
}
static uint32
fbr_u32(const uint8 *b, uint32 len, uint32 pos)
{
	uint32		v;

	if ((uint64) pos + 4 > len)
		IMPORT_CORRUPT("truncated u32");
	memcpy(&v, b + pos, 4);
	return v;
}
static int16
fbr_i16(const uint8 *b, uint32 len, uint32 pos)
{
	return (int16) fbr_u16(b, len, pos);
}
static int32
fbr_i32(const uint8 *b, uint32 len, uint32 pos)
{
	return (int32) fbr_u32(b, len, pos);
}
static int64
fbr_i64(const uint8 *b, uint32 len, uint32 pos)
{
	int64		v;

	if ((uint64) pos + 8 > len)
		IMPORT_CORRUPT("truncated i64");
	memcpy(&v, b + pos, 8);
	return v;
}

/* absolute position of field `i` of the table at `tab`, or 0 if absent */
static uint32
pgc_fb_field(const uint8 *b, uint32 len, uint32 tab, int i)
{
	int32		soff = fbr_i32(b, len, tab);
	int64		vt = (int64) tab - soff;
	uint16		vtsize;
	uint32		slot = 4 + (uint32) i * 2;
	uint16		voff;

	if (vt < 0 || (uint64) vt + 4 > len)
		IMPORT_CORRUPT("vtable out of bounds");
	vtsize = fbr_u16(b, len, (uint32) vt);
	if (slot >= vtsize)
		return 0;
	voff = fbr_u16(b, len, (uint32) vt + slot);
	if (voff == 0)
		return 0;
	return tab + voff;
}

/* follow the uoffset stored at `pos` to the object it points at */
static uint32
pgc_fb_indirect(const uint8 *b, uint32 len, uint32 pos)
{
	return pos + fbr_u32(b, len, pos);
}

/* Build a numeric input string for a 128-bit unscaled value at the given scale
 * (reverse of numeric_to_int128). */
static char *
int128_to_numeric_cstring(__int128 v, int scale)
{
	char		digs[48];
	int			n = 0;
	int			L,
				j;
	bool		neg = v < 0;
	unsigned __int128 u = neg ? -(unsigned __int128) v : (unsigned __int128) v;
	StringInfoData s;

	if (u == 0)
		digs[n++] = '0';
	while (u > 0 && n < (int) sizeof(digs))
	{
		digs[n++] = (char) ('0' + (int) (u % 10));
		u /= 10;
	}
	/* digs[] holds least-significant digit first; emit most-significant first */
	initStringInfo(&s);
	if (neg)
		appendStringInfoChar(&s, '-');
	L = n - scale;				/* number of integer digits */
	if (L <= 0)
	{
		appendStringInfoString(&s, "0.");
		for (j = 0; j < -L; j++)
			appendStringInfoChar(&s, '0');
		for (j = 0; j < n; j++)
			appendStringInfoChar(&s, digs[n - 1 - j]);
	}
	else
	{
		for (j = 0; j < L; j++)
			appendStringInfoChar(&s, digs[n - 1 - j]);
		if (scale > 0)
		{
			appendStringInfoChar(&s, '.');
			for (j = L; j < n; j++)
				appendStringInfoChar(&s, digs[n - 1 - j]);
		}
	}
	return s.data;
}

/* Read a validity bit for row r from a bitmap buffer (empty bitmap = all valid). */
static inline bool
imp_is_null(const uint8 *body, int64 bufOff, int64 bufLen, int64 r)
{
	if (bufLen == 0)
		return false;			/* Arrow omits the bitmap when null_count == 0 */
	return ((body[bufOff + (r >> 3)] >> (r & 7)) & 1) == 0;
}

/*
 * Import field-tree node (gap 27 nested import). Mirrors the export tree: a 1-D
 * array target is A_LIST with one element child; a composite is A_STRUCT with a
 * child per live field; everything else is a scalar leaf. Buffer indices into the
 * RecordBatch's flat buffer vector are assigned once, pre-order, matching the
 * layout the exporters (and Arrow) emit: [validity] then [data] / [offsets,data]
 * for a leaf, [validity,offsets] then the child for a list, [validity] then the
 * children for a struct.
 */
typedef struct ImpNode
{
	ArrowKind	kind;
	Oid			typid;
	int			width;			/* carrier bytes IN THE FILE, not in PostgreSQL */
	int			scale;			/* decimal scale; not a temporal unit */
	int			precision;		/* decimal precision; 0 when not a decimal */
	int			srcUnit;		/* Arrow DateUnit/TimeUnit, -1 if the file said nothing */
	int32		atttypmod;
	bool		needsInput;
	const char *colname;		/* the target column, for errors; see imp_set_colname */
	FmgrInfo	inFinfo;
	Oid			inTypioparam;
	/* list element */
	Oid			elemtype;
	int16		elemlen;
	bool		elembyval;
	char		elemalign;
	/* struct */
	TupleDesc	structDesc;
	struct ImpNode *children;
	int			nchildren;
	/* per-batch buffer and field node assignment */
	int			validBuf;
	int			offBuf;			/* list/utf8 offsets, else -1 */
	int			dataBuf;		/* scalar/utf8 data, views, or dictionary indices, else -1 */
	int			nodeIdx;		/* the node's FieldNode in the batch */

	/*
	 * The file's layout of a string, binary or list node (#2119). offWidth is
	 * 4 for the 32-bit offsets, 8 for large_string, large_binary and
	 * large_list. A string or binary view has no offsets: dataBuf holds one
	 * 16-byte view per value, and a value longer than 12 bytes lives in one
	 * of the viewNBufs variadic buffers that follow it, starting at
	 * viewFirstBuf. The count is the batch's, from variadicBufferCounts.
	 */
	int			offWidth;
	bool		isView;
	int			viewFirstBuf;
	int			viewNBufs;

	/*
	 * A run-end encoded field (#2119). It has no buffer of its own: a child of
	 * signed run ends, reeWidth bytes each, and a child of values, one per
	 * run. reeValues is the node as its value type, and value i is the value
	 * of the first run whose end exceeds i. The lengths come from the batch's
	 * field nodes; reeHint is the run the last lookup found.
	 */
	bool		isRee;
	int			reeWidth;
	int			reeEndsBuf;
	struct ImpNode *reeValues;
	int64		reeLen;
	int64		reeRuns;
	int64		reeEndsNulls;
	int64		reeValuesLen;
	int64		reeHint;

	/*
	 * A dictionary-encoded field (#2117). In a RecordBatch the node holds a
	 * validity bitmap and an index buffer (dataBuf) only. dictValues is the
	 * node as its value type, with buffers numbered for a DictionaryBatch,
	 * and the dictionary itself is decoded into dictVals/dictNulls.
	 */
	bool		isDict;
	int64		dictId;
	int			idxWidth;		/* index bytes: 1, 2, 4 or 8 */
	bool		idxSigned;
	struct ImpNode *dictValues;
	MemoryContext dictCtx;
	Datum	   *dictVals;
	bool	   *dictNulls;
	int64		dictN;
}			ImpNode;

/* build an import node for a target column type; *ok=false if unsupported */
static void
imp_build_node(ImpNode *n, Oid typid, int32 typmod, bool *ok)
{
	Oid			elemtype;

	memset(n, 0, sizeof(*n));
	n->typid = typid;
	n->atttypmod = typmod;
	n->validBuf = n->offBuf = n->dataBuf = -1;
	n->srcUnit = -1;
	n->offWidth = 4;

	elemtype = get_element_type(typid);
	if (OidIsValid(elemtype))
	{
		n->kind = A_LIST;
		n->elemtype = elemtype;
		get_typlenbyvalalign(elemtype, &n->elemlen, &n->elembyval, &n->elemalign);
		n->nchildren = 1;
		n->children = palloc0(sizeof(ImpNode));
		imp_build_node(&n->children[0], elemtype, -1, ok);
		return;
	}
	if (get_typtype(typid) == TYPTYPE_COMPOSITE)
	{
		TupleDesc	td = lookup_rowtype_tupdesc(typid, typmod);
		int			a,
					live = 0,
					fi = 0;

		for (a = 0; a < td->natts; a++)
			if (!TupleDescAttr(td, a)->attisdropped)
				live++;
		n->kind = A_STRUCT;
		n->structDesc = CreateTupleDescCopy(td);
		n->nchildren = live;
		n->children = palloc0(sizeof(ImpNode) * Max(live, 1));
		for (a = 0; a < td->natts; a++)
		{
			Form_pg_attribute fa = TupleDescAttr(td, a);

			if (fa->attisdropped)
				continue;
			imp_build_node(&n->children[fi++], fa->atttypid, fa->atttypmod, ok);
		}
		ReleaseTupleDesc(td);
		return;
	}

	/* scalar leaf */
	{
		int			width,
					precision,
					scale;

		n->kind = arrow_kind_for_type(typid, typmod, &width, &precision, &scale);
		if (width < 0)
		{
			*ok = false;
			return;
		}
		n->width = width;
		n->scale = scale;
		n->precision = precision;
		n->needsInput = (n->kind == A_UTF8);
		if (n->needsInput)
		{
			Oid			infunc;

			getTypeInputInfo(typid, &infunc, &n->inTypioparam);
			fmgr_info(infunc, &n->inFinfo);
		}
	}
}

/*
 * Name a node subtree after the target column it decodes, so an error raised
 * while decoding a value, at any depth, can name the column.
 */
static void
imp_set_colname(ImpNode *n, const char *colname)
{
	int			c;

	n->colname = colname;
	for (c = 0; c < n->nchildren; c++)
		imp_set_colname(&n->children[c], colname);
}

/*
 * Refuse a UTF8 value that is not valid in the database encoding, before any
 * input function sees it.
 *
 * Core converts and verifies text from a client before an input function runs,
 * and textin, varcharin, json_in and jsonb_in rely on that. A file read by the
 * backend skips that step, so without this check import_arrow stored bytes such
 * as ff fe into a text column, and upper() and ORDER BY on it then failed. This
 * mirrors pq_text_cell_ok in columnar_parquet_reader.c, which refuses the same
 * bytes from a Parquet file: an all-ASCII value is accepted without calling the
 * verifier, and a bad one raises 22021, naming the column and the first bad
 * bytes in core's format. A NUL byte is refused too, because an input function
 * would silently cut the value there.
 */
static void
imp_text_check(const ImpNode *n, const char *s, int len)
{
	int			i;
	int			enc;
	int			valid;
	int			bad;
	char		buf[8 * 5 + 1];
	char	   *b = buf;

	for (i = 0; i < len; i++)
		if (s[i] == '\0' || IS_HIGHBIT_SET(s[i]))
			break;
	if (i == len)
		return;

	enc = GetDatabaseEncoding();
	valid = pg_encoding_verifymbstr(enc, s, len);
	if (valid == len)
		return;

	/* the bytes of the first bad character, at most 8, as report_invalid_encoding */
	bad = Min(pg_encoding_mblen(enc, s + valid), len - valid);
	bad = Min(bad, 8);
	for (i = 0; i < bad; i++)
		b += sprintf(b, i == 0 ? "0x%02x" : " 0x%02x", (unsigned char) s[valid + i]);

	ereport(ERROR,
			(errcode(ERRCODE_CHARACTER_NOT_IN_REPERTOIRE),
			 errmsg("invalid byte sequence for encoding \"%s\" in Arrow column \"%s\": %s",
					GetDatabaseEncodingName(),
					n->colname != NULL ? n->colname : "?", buf)));
}

/*
 * Numbering a node tree's buffers and field nodes for one RecordBatch or
 * DictionaryBatch. The number of buffers a view column holds is the batch's
 * own (variadicBufferCounts, one per view column in pre-order), and a
 * run-end encoded column's lengths are in its field nodes, so the numbering
 * is redone for every batch (#2119). With meta NULL it numbers from the
 * schema alone: no variadic buffers, no field node lengths.
 */
typedef struct ImpAssign
{
	int			buf;			/* the next buffer */
	int			node;			/* the next field node */
	const uint8 *meta;
	uint32		metaLen;
	uint32		nbuffers;
	uint32		nodesVec;
	uint32		nnodes;
	uint32		varVec;
	uint32		nvar;
	uint32		varNext;
} ImpAssign;

/* set st up for the RecordBatch table at rb, or for the schema when meta is NULL */
static void
imp_assign_init(ImpAssign *st, const uint8 *meta, uint32 metaLen, uint32 rb,
				uint32 nbuffers)
{
	uint32		pos;

	memset(st, 0, sizeof(*st));
	if (meta == NULL)
		return;
	st->meta = meta;
	st->metaLen = metaLen;
	st->nbuffers = nbuffers;
	pos = pgc_fb_field(meta, metaLen, rb, 1);	/* nodes: [FieldNode] */
	st->nodesVec = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;
	st->nnodes = st->nodesVec ? fbr_u32(meta, metaLen, st->nodesVec) : 0;
	if ((uint64) st->nnodes * 16 > metaLen)
		IMPORT_CORRUPT("field node count larger than the metadata");
	pos = pgc_fb_field(meta, metaLen, rb, 4);	/* variadicBufferCounts: [long] */
	st->varVec = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;
	st->nvar = st->varVec ? fbr_u32(meta, metaLen, st->varVec) : 0;
	if ((uint64) st->nvar * 8 > metaLen)
		IMPORT_CORRUPT("variadic buffer count larger than the metadata");
}

/* the length and null count of field node idx; zero when numbering from the schema */
static void
imp_field_node(ImpAssign *st, int idx, int64 *len, int64 *nulls)
{
	*len = 0;
	if (nulls)
		*nulls = 0;
	if (st->meta == NULL)
		return;
	if (idx < 0 || (uint32) idx >= st->nnodes)
		IMPORT_CORRUPT("too few field nodes for the schema");
	*len = fbr_i64(st->meta, st->metaLen, st->nodesVec + 4 + (uint32) idx * 16);
	if (nulls)
		*nulls = fbr_i64(st->meta, st->metaLen, st->nodesVec + 12 + (uint32) idx * 16);
}

/* the next view column's variadic buffer count, checked against the buffers left */
static int
imp_next_variadic(ImpAssign *st)
{
	int64		c;

	if (st->meta == NULL)
		return 0;
	if (st->varNext >= st->nvar)
		IMPORT_CORRUPT("a view column has no variadic buffer count");
	c = fbr_i64(st->meta, st->metaLen, st->varVec + 4 + st->varNext * 8);
	st->varNext++;
	if (c < 0 || c > (int64) st->nbuffers - st->buf)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: variadic buffer count " INT64_FORMAT " is out of range",
						c)));
	return (int) c;
}

/* every variadic buffer count must belong to a view column */
static void
imp_assign_finish(ImpAssign *st)
{
	if (st->meta != NULL && st->varNext != st->nvar)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: the batch has %u variadic buffer counts for %u view columns",
						st->nvar, st->varNext)));
}

/* assign batch buffer and field node indices to a node subtree, pre-order */
static void
imp_assign_buffers(ImpNode *n, ImpAssign *st)
{
	n->nodeIdx = st->node++;
	if (n->isDict)
	{
		/* a dictionary-encoded field: validity, then the indices (#2117) */
		n->validBuf = st->buf++;
		n->offBuf = -1;
		n->dataBuf = st->buf++;
		return;
	}
	if (n->isRee)
	{
		/*
		 * No buffer of its own (#2119). The run ends are a child array, its
		 * validity bitmap unread (run ends hold no nulls, which its field node
		 * must say), then the values child.
		 */
		n->validBuf = n->offBuf = n->dataBuf = -1;
		imp_field_node(st, n->nodeIdx, &n->reeLen, NULL);
		imp_field_node(st, st->node++, &n->reeRuns, &n->reeEndsNulls);
		st->buf++;
		n->reeEndsBuf = st->buf++;
		imp_assign_buffers(n->reeValues, st);
		imp_field_node(st, n->reeValues->nodeIdx, &n->reeValuesLen, NULL);
		n->reeHint = 0;
		return;
	}
	n->validBuf = st->buf++;
	switch (n->kind)
	{
		case A_LIST:
			n->offBuf = st->buf++;
			imp_assign_buffers(&n->children[0], st);
			break;
		case A_STRUCT:
			{
				int			c;

				for (c = 0; c < n->nchildren; c++)
					imp_assign_buffers(&n->children[c], st);
				break;
			}
		case A_UTF8:
		case A_BINARY:
			if (n->isView)
			{
				n->offBuf = -1;
				n->dataBuf = st->buf++;
				n->viewNBufs = imp_next_variadic(st);
				n->viewFirstBuf = st->buf;
				st->buf += n->viewNBufs;
				break;
			}
			n->offBuf = st->buf++;
			n->dataBuf = st->buf++;
			break;
		case A_BOOL:
			n->dataBuf = st->buf++;
			break;
		default:				/* fixed width */
			n->dataBuf = st->buf++;
			break;
	}
}

/* offset k of an offsets buffer of 4- or 8-byte offsets (#2119) */
static inline int64
imp_offset_at(const uint8 *body, int64 oOff, int width, int64 k)
{
	if (width == 8)
	{
		int64		v;

		memcpy(&v, body + oOff + k * 8, 8);
		return v;
	}
	else
	{
		int32		v;

		memcpy(&v, body + oOff + k * 4, 4);
		return v;
	}
}

/* run end k of a run-end encoded node, sign-extended (#2119) */
static inline int64
imp_run_end(const ImpNode *n, const uint8 *body, const int64 *bufOff, int64 k)
{
	const uint8 *p = body + bufOff[n->reeEndsBuf] + k * n->reeWidth;

	switch (n->reeWidth)
	{
		case 2:
			{
				int16		v;

				memcpy(&v, p, 2);
				return v;
			}
		case 4:
			{
				int32		v;

				memcpy(&v, p, 4);
				return v;
			}
		default:
			{
				int64		v;

				memcpy(&v, p, 8);
				return v;
			}
	}
}

/*
 * The run that holds logical value i: the first whose end exceeds i.
 * imp_check_bounds has checked the ends strictly increasing and the last one
 * past every i read. A sequential read finds its run at the hint or the one
 * after it, and anything else is a binary search.
 */
static int64
imp_ree_run(ImpNode *n, const uint8 *body, const int64 *bufOff, int64 i)
{
	int64		lo = 0;
	int64		hi = n->reeRuns - 1;
	int64		h;

	for (h = n->reeHint; h <= n->reeHint + 1 && h < n->reeRuns; h++)
		if (imp_run_end(n, body, bufOff, h) > i &&
			(h == 0 || imp_run_end(n, body, bufOff, h - 1) <= i))
		{
			n->reeHint = h;
			return h;
		}
	while (lo < hi)
	{
		int64		mid = lo + (hi - lo) / 2;

		if (imp_run_end(n, body, bufOff, mid) > i)
			hi = mid;
		else
			lo = mid + 1;
	}
	n->reeHint = lo;
	return lo;
}

/* where value i of a string or binary node lies, in any of its layouts */
static void
imp_varlen_at(const ImpNode *n, const uint8 *body, const int64 *bufOff, int64 i,
			  const uint8 **src, int64 *vlen)
{
	if (n->isView)
	{
		const uint8 *v = body + bufOff[n->dataBuf] + i * 16;
		int32		len;
		int32		bi;
		int32		off;

		memcpy(&len, v, 4);
		*vlen = len;
		if (len <= 12)
		{
			*src = v + 4;		/* inline, after the length */
			return;
		}
		memcpy(&bi, v + 8, 4);
		memcpy(&off, v + 12, 4);
		*src = body + bufOff[n->viewFirstBuf + bi] + off;
		return;
	}
	else
	{
		int64		start = imp_offset_at(body, bufOff[n->offBuf], n->offWidth, i);
		int64		end = imp_offset_at(body, bufOff[n->offBuf], n->offWidth, i + 1);

		*src = body + bufOff[n->dataBuf] + start;
		*vlen = end - start;
	}
}

/* decode a scalar leaf value at index i (caller checked non-null) */
/*
 * Convert a stored TIME/TIMESTAMP value to the microseconds PostgreSQL stores,
 * per the unit the FILE declares. Returns false if the conversion overflows.
 *
 * This mirrors pq_scale_to_usecs in columnar_parquet_reader.c, and deliberately
 * makes the same two calls: NANOS is divided rather than refused, because
 * PostgreSQL has no nanosecond timestamp and truncating yields the right instant
 * whereas reading nanoseconds as microseconds is wrong by a factor of 1000; and
 * a unit the file did not declare is read as microseconds, which is what our own
 * exporter writes. Arrow adds a SECOND unit that Parquet does not have.
 *
 * If one reader's policy changes the other must change with it.
 */
/*
 * Floor division. C division truncates toward zero, which for a negative value
 * names the unit AFTER the one it falls in: -1500 nanoseconds is 1.5us before
 * the epoch, and -1500/1000 == -1 places it 1us before instead. Every narrowing
 * here floors, so the date arm and the timestamp arm cannot disagree about which
 * day or microsecond an instant belongs to.
 */
static int64
arrow_floordiv(int64 num, int64 den)
{
	int64		q = num / den;

	if (num % den != 0 && (num < 0) != (den < 0))
		q--;
	return q;
}

/*
 * Scale an Arrow temporal value onto PostgreSQL's microseconds.
 *
 * Of the four Arrow units, second, millisecond and microsecond all widen or
 * match, so only nanosecond can lose anything -- and only for a value that is
 * not already on a microsecond boundary. A pandas datetime64[ns] column built
 * from second- or millisecond-resolution data is nanosecond-TYPED and entirely
 * lossless to convert, which is why the loss is counted per VALUE and not
 * refused per TYPE.
 *
 * nsTrunc, when not NULL, is incremented once per value that actually lost
 * digits. The remainder is not extra work: arrow_floordiv already computes it
 * to decide the rounding direction.
 */
static bool
arrow_scale_to_usecs(int unit, int64 v, int64 *out, int64 *nsTrunc)
{
	switch (unit)
	{
		case ARROW_TU_SECOND:
			return !pg_mul_s64_overflow(v, INT64CONST(1000000), out);
		case ARROW_TU_MILLI:
			return !pg_mul_s64_overflow(v, INT64CONST(1000), out);
		case ARROW_TU_NANO:
			if (nsTrunc != NULL && v % INT64CONST(1000) != 0)
				(*nsTrunc)++;
			*out = arrow_floordiv(v, INT64CONST(1000));
			return true;
		case ARROW_TU_MICRO:
		default:
			*out = v;
			return true;
	}
}

/*
 * Apply what the file's Field table declares onto an import node.
 *
 * imp_build_node knows only what PostgreSQL wants. The carrier width and the
 * temporal unit live in the file and the target type does not imply either:
 * Arrow gives date32 and date64 the same type tag (8) and time32 and time64 the
 * same tag (9), so the tag alone never settles the width.
 *
 * An absent field means its FlatBuffers default, which is not zero for Date or
 * Time -- see the ARROW_DU_/ARROW_TU_ comment above.
 *
 * Recursion is driven by the node tree, which comes from the target type, so a
 * file cannot drive it deeper than the column's own nesting.
 */
static void
imp_field_mismatch(const char *arrowtype, Oid typid)
{
	ereport(ERROR,
			(errcode(ERRCODE_DATATYPE_MISMATCH),
			 errmsg("Arrow field is %s, which columnar.import_arrow cannot read into type %s",
					arrowtype, format_type_be(typid))));
}

/* Arrow Type union tags this reader names but never reads (Schema.fbs) */
#define ARROW_TYPE_Null			1
#define ARROW_TYPE_Interval		11
#define ARROW_TYPE_Union		14
#define ARROW_TYPE_FixedSizeList 16
#define ARROW_TYPE_Map			17
#define ARROW_TYPE_Duration		18
#define ARROW_TYPE_LargeBinary	19
#define ARROW_TYPE_LargeUtf8	20
#define ARROW_TYPE_LargeList	21
#define ARROW_TYPE_RunEndEncoded 22
#define ARROW_TYPE_BinaryView	23
#define ARROW_TYPE_Utf8View		24
#define ARROW_TYPE_ListView		25
#define ARROW_TYPE_LargeListView 26

/* "a struct", "a large list", ... for an Arrow Type union tag */
static const char *
arrow_type_tag_desc(uint8 typetag)
{
	switch (typetag)
	{
		case ARROW_TYPE_Null:
			return "a null";
		case ARROW_TYPE_Int:
			return "an integer";
		case ARROW_TYPE_FloatingPoint:
			return "a float";
		case ARROW_TYPE_Binary:
			return "a binary";
		case ARROW_TYPE_Utf8:
			return "a string";
		case ARROW_TYPE_Bool:
			return "a boolean";
		case ARROW_TYPE_Decimal:
			return "a decimal";
		case ARROW_TYPE_Date:
			return "a date";
		case ARROW_TYPE_Time:
			return "a time";
		case ARROW_TYPE_Timestamp:
			return "a timestamp";
		case ARROW_TYPE_Interval:
			return "an interval";
		case ARROW_TYPE_List:
			return "a list";
		case ARROW_TYPE_Struct:
			return "a struct";
		case ARROW_TYPE_Union:
			return "a union";
		case ARROW_TYPE_FixedSizeBinary:
			return "a fixed-size binary";
		case ARROW_TYPE_FixedSizeList:
			return "a fixed-size list";
		case ARROW_TYPE_Map:
			return "a map";
		case ARROW_TYPE_Duration:
			return "a duration";
		case ARROW_TYPE_LargeBinary:
			return "a large binary";
		case ARROW_TYPE_LargeUtf8:
			return "a large string";
		case ARROW_TYPE_LargeList:
			return "a large list";
		case ARROW_TYPE_RunEndEncoded:
			return "a run-end encoded array";
		case ARROW_TYPE_BinaryView:
			return "a binary view";
		case ARROW_TYPE_Utf8View:
			return "a string view";
		case ARROW_TYPE_ListView:
			return "a list view";
		case ARROW_TYPE_LargeListView:
			return "a large list view";
		default:
			return "an unknown Arrow type";
	}
}

/* how many List or LargeList levels start at `field`: 1 for list<int64>, 2 for list<list<..>> */
static int
arrow_field_list_depth(const uint8 *meta, uint32 metaLen, uint32 field)
{
	int			depth = 0;

	/* bounded: a crafted file's offsets can wrap, so do not trust them to end */
	while (field != 0 && depth < 1000)
	{
		uint32		pos = pgc_fb_field(meta, metaLen, field, 2);
		uint32		vec;

		if (pos == 0 || (fbr_u8(meta, metaLen, pos) != ARROW_TYPE_List &&
						 fbr_u8(meta, metaLen, pos) != ARROW_TYPE_LargeList))
			break;
		depth++;
		pos = pgc_fb_field(meta, metaLen, field, 5);	/* children */
		if (pos == 0)
			break;
		vec = pgc_fb_indirect(meta, metaLen, pos);
		if (fbr_u32(meta, metaLen, vec) < 1)
			break;
		field = pgc_fb_indirect(meta, metaLen, vec + 4);
	}
	return depth;
}

/*
 * Whether a scalar Arrow type tag can be read into a scalar node of `kind`
 * (#2082). The decode arms read the bytes in the layout of the TARGET's kind,
 * so a file of another type family was copied bit for bit: float64 1.5 into
 * bigint stored 4609434218613702656, and int64 7 into float8 stored 3.5e-323.
 * When the layouts differed, the buffer-length check raised XX001 and called a
 * valid file malformed. Four pairings across families are kept on purpose,
 * the same four that docs/limitations.md lists:
 *  - Int under timestamp or timestamptz reads raw microseconds. This is
 *    long-standing behaviour with its own control in test/arrow_import.sh, and
 *    #881 kept it. imp_apply_field still requires a signed 64-bit carrier.
 *  - Utf8 under bytea.
 *  - Binary under text, varchar, json, jsonb or a numeric with no precision
 *    (or one above 38), whose node is A_UTF8. Utf8 and Binary have the same
 *    three-buffer layout, so the bytes arrive intact in both directions, and a
 *    Binary value read as text still passes imp_text_check and the type's
 *    input function.
 *  - Duration under bigint reads the signed 64-bit count, as main did. Arrow
 *    always writes a duration as 64 bits, so no other integer width can hold
 *    one: under int it was read at half width, storing 5,0 for 5,6.
 * Every other tag is refused, including Interval (raw bytes into bigint
 * before) and Null (XX001 before). LargeUtf8 and LargeBinary, whose 64-bit
 * offsets were once read as 32-bit ones (a large string ['a','b'] into text
 * stored '' and 'a' with no error, #2097), and the string and binary views,
 * are read in their own layouts since #2119, so they pair as Utf8 and Binary
 * do.
 */
static bool
arrow_tag_fits_kind(uint8 typetag, ArrowKind kind)
{
	switch (typetag)
	{
		case ARROW_TYPE_Int:
			return kind == A_INT16 || kind == A_INT32 || kind == A_INT64 ||
				kind == A_TIMESTAMP || kind == A_TIMESTAMPTZ;
		case ARROW_TYPE_FloatingPoint:
			return kind == A_FLOAT32 || kind == A_FLOAT64;
		case ARROW_TYPE_Bool:
			return kind == A_BOOL;
		case ARROW_TYPE_Utf8:
		case ARROW_TYPE_Binary:
		case ARROW_TYPE_LargeUtf8:
		case ARROW_TYPE_LargeBinary:
		case ARROW_TYPE_Utf8View:
		case ARROW_TYPE_BinaryView:
			return kind == A_UTF8 || kind == A_BINARY;
		case ARROW_TYPE_Date:
			return kind == A_DATE32;
		case ARROW_TYPE_Time:
			return kind == A_TIME64;
		case ARROW_TYPE_Timestamp:
			return kind == A_TIMESTAMP || kind == A_TIMESTAMPTZ;
		case ARROW_TYPE_FixedSizeBinary:
			return kind == A_UUID;
		case ARROW_TYPE_Decimal:
			return kind == A_DECIMAL128;
		case ARROW_TYPE_Duration:
			return kind == A_INT64;
		default:
			return false;
	}
}

/*
 * A nested Arrow type must have the shape of the node the target type gave it
 * (#1932). Buffer indices are assigned from the TARGET's tree, so a List, Map or
 * Struct where the target has a scalar -- or a scalar where it has an array or a
 * composite -- is read with the wrong buffer layout. That ended in XX001 "value
 * buffer too small for the row count", calling a valid list<list<int64>> file
 * damaged, and a large list's 64-bit offsets read as 32-bit ones imported wrong
 * arrays with no error at all. A Map is a list of key/value structs with the
 * List layout, so it reads into an array of a two-field composite, and so
 * does a LargeList, whose offsets are 64-bit (#2119). Tags no target has the
 * layout of (fixed-size lists, list views, unions) are refused under every
 * node. The wording follows import_parquet's for the same shape (#1917).
 *
 * Large binary and large string carry 64-bit offsets, and the binary and string
 * views carry no offset buffer at all. They were refused while the bytea and
 * text decoders read 32-bit offsets only (#2097): a large_binary b'x' had
 * imported as an empty bytea, a large_string ['hi','there'] as '' and 'hi',
 * and the views were called malformed. Each is now read in its own layout
 * (#2119). A run-end encoded field never reaches this check: imp_apply_ree
 * checks its values child against the node instead.
 * A scalar tag under a scalar node must also be of a family that node can
 * hold; see arrow_tag_fits_kind (#2082).
 */
static void
imp_check_shape(ImpNode *n, uint8 typetag, const uint8 *meta, uint32 metaLen,
				uint32 field, const char *colname, const char *path,
				int listDepth)
{
	bool		fileList = (typetag == ARROW_TYPE_List || typetag == ARROW_TYPE_Map ||
							typetag == ARROW_TYPE_LargeList);
	bool		fileStruct = (typetag == ARROW_TYPE_Struct);
	bool		fileOther = (typetag == ARROW_TYPE_Union ||
							 typetag == ARROW_TYPE_FixedSizeList ||
							 typetag == ARROW_TYPE_ListView ||
							 typetag == ARROW_TYPE_LargeListView);

	if (fileList == (n->kind == A_LIST) && fileStruct == (n->kind == A_STRUCT) &&
		!fileOther &&
		(n->kind == A_LIST || n->kind == A_STRUCT ||
		 arrow_tag_fits_kind(typetag, n->kind)))
		return;

	if ((typetag == ARROW_TYPE_List || typetag == ARROW_TYPE_LargeList) &&
		listDepth > 0 && n->kind != A_LIST)
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("Arrow column for array \"%s\" is nested %d lists deep, but pgcolumnar.import_arrow reads one list level into an array",
						colname,
						listDepth + arrow_field_list_depth(meta, metaLen, field)),
				 errdetail("The mismatched file is \"%s\".", path)));
	ereport(ERROR,
			(errcode(ERRCODE_DATATYPE_MISMATCH),
			 errmsg("Arrow column \"%s\" holds %s, which pgcolumnar.import_arrow cannot read into type %s",
					colname, arrow_type_tag_desc(typetag),
					format_type_with_typemod(n->typid, n->atttypmod)),
			 errdetail("The mismatched file is \"%s\".", path)));
}

/*
 * Whether a type tag's Schema.fbs table has parameters (#2186): a bit width, a
 * unit, a scale, a byte width or a sort flag. A field with such a tag but no
 * `type` table is malformed. The reader needs the parameters of Int,
 * FloatingPoint, Decimal, Date, Time, Timestamp and FixedSizeBinary, and it
 * once took them from the target column instead. It never reads a Duration's
 * unit or a Map's keysSorted, but Schema.fbs gives both a table with fields,
 * and pyarrow refuses either without one. The other tags the reader accepts
 * (Utf8, Binary, Bool, List, Struct) have empty tables, so a field without one
 * still gives the reader all it needs. Interval, Union and FixedSizeList have
 * parameters too, but imp_check_shape refuses them under every node first.
 */
static bool
arrow_tag_has_params(uint8 typetag)
{
	switch (typetag)
	{
		case ARROW_TYPE_Int:
		case ARROW_TYPE_FloatingPoint:
		case ARROW_TYPE_Decimal:
		case ARROW_TYPE_Date:
		case ARROW_TYPE_Time:
		case ARROW_TYPE_Timestamp:
		case ARROW_TYPE_FixedSizeBinary:
		case ARROW_TYPE_Duration:
		case ARROW_TYPE_Map:
			return true;
		default:
			return false;
	}
}

/*
 * Make a node dictionary-encoded, from the DictionaryEncoding table at `enc`
 * (Schema.fbs): an id, and an Int index type that defaults to signed 32 bits.
 * The node has already been checked as the field's VALUE type, which is what
 * the dictionary holds, so a copy of it becomes the value node a
 * DictionaryBatch is decoded with (#2117).
 */
static void
imp_set_dict(ImpNode *n, const uint8 *meta, uint32 metaLen, uint32 enc,
			 const char *colname)
{
	uint32		pos;
	int32		bitWidth = 32;
	bool		isSigned = true;

	if (n->isDict)
		IMPORT_CORRUPT("a field is dictionary-encoded twice");
	pos = pgc_fb_field(meta, metaLen, enc, 0);	/* id (i64) */
	n->dictId = pos ? fbr_i64(meta, metaLen, pos) : 0;
	pos = pgc_fb_field(meta, metaLen, enc, 1);	/* indexType (Int) */
	if (pos != 0)
	{
		uint32		it = pgc_fb_indirect(meta, metaLen, pos);

		pos = pgc_fb_field(meta, metaLen, it, 0);	/* bitWidth (i32) */
		bitWidth = pos ? fbr_i32(meta, metaLen, pos) : 0;
		pos = pgc_fb_field(meta, metaLen, it, 1);	/* is_signed (bool) */
		isSigned = pos ? fbr_u8(meta, metaLen, pos) != 0 : false;
	}
	if (bitWidth != 8 && bitWidth != 16 && bitWidth != 32 && bitWidth != 64)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: Arrow column \"%s\" has a dictionary index of %d bits",
						colname, bitWidth)));

	n->dictValues = palloc(sizeof(ImpNode));
	memcpy(n->dictValues, n, sizeof(ImpNode));
	n->isDict = true;
	n->isRee = false;			/* a dictionary of run-end encoded values */
	n->reeValues = NULL;
	n->idxWidth = bitWidth / 8;
	n->idxSigned = isSigned;
	n->dictCtx = AllocSetContextCreate(CurrentMemoryContext,
									   "columnar import dictionary",
									   ALLOCSET_DEFAULT_SIZES);
	n->dictVals = NULL;
	n->dictNulls = NULL;
	n->dictN = 0;
}

static void imp_apply_field(ImpNode *n, const uint8 *meta, uint32 metaLen,
							uint32 field, const char *colname, const char *path,
							int listDepth);

/*
 * A run-end encoded field (#2119): two children, the run ends (a signed 16,
 * 32 or 64-bit Int) and the values. The node keeps a copy of itself as the
 * value node, which the values child is applied to with every check a plain
 * field gets, so a run-end encoded column reads into whatever its values
 * would read into.
 */
static void
imp_apply_ree(ImpNode *n, const uint8 *meta, uint32 metaLen, uint32 field,
			  const char *colname, const char *path, int listDepth)
{
	uint32		pos;
	uint32		vec;
	uint32		ends;
	uint32		tt;
	uint8		etag;
	int32		bits = 0;
	bool		isSigned = false;

	pos = pgc_fb_field(meta, metaLen, field, 5);	/* children */
	vec = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;
	if (vec == 0 || fbr_u32(meta, metaLen, vec) != 2)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: Arrow column \"%s\" holds a run-end encoded array without its two child fields",
						colname)));
	ends = pgc_fb_indirect(meta, metaLen, vec + 4);
	pos = pgc_fb_field(meta, metaLen, ends, 2);	/* type_type */
	etag = pos ? fbr_u8(meta, metaLen, pos) : 0;
	pos = pgc_fb_field(meta, metaLen, ends, 3);	/* type */
	tt = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;
	if (etag == ARROW_TYPE_Int && tt != 0)
	{
		pos = pgc_fb_field(meta, metaLen, tt, 0);	/* bitWidth */
		bits = pos ? fbr_i32(meta, metaLen, pos) : 0;
		pos = pgc_fb_field(meta, metaLen, tt, 1);	/* is_signed */
		isSigned = pos ? (fbr_u8(meta, metaLen, pos) != 0) : false;
	}
	if (etag != ARROW_TYPE_Int || !isSigned ||
		(bits != 16 && bits != 32 && bits != 64))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: Arrow column \"%s\" has run ends that are not signed 16, 32 or 64-bit integers",
						colname)));

	n->reeValues = palloc(sizeof(ImpNode));
	memcpy(n->reeValues, n, sizeof(ImpNode));
	n->isRee = true;
	n->reeWidth = bits / 8;
	imp_apply_field(n->reeValues, meta, metaLen,
					pgc_fb_indirect(meta, metaLen, vec + 8),
					colname, path, listDepth);

	/* Field slot 4: the run-end encoded field itself may be dictionary-encoded */
	pos = pgc_fb_field(meta, metaLen, field, 4);
	if (pos != 0)
		imp_set_dict(n, meta, metaLen, pgc_fb_indirect(meta, metaLen, pos), colname);
}

static void
imp_apply_field(ImpNode *n, const uint8 *meta, uint32 metaLen, uint32 field,
				const char *colname, const char *path, int listDepth)
{
	uint32		pos;
	uint32		tt;
	uint8		typetag;

	if (field == 0)
		return;

	/* a crafted file can nest run-end encoded values or lists without end */
	check_stack_depth();

	pos = pgc_fb_field(meta, metaLen, field, 2);	/* type_type (u8) */
	typetag = pos ? fbr_u8(meta, metaLen, pos) : 0;
	pos = pgc_fb_field(meta, metaLen, field, 3);	/* type (offset) */
	tt = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;

	if (typetag == ARROW_TYPE_RunEndEncoded)
	{
		imp_apply_ree(n, meta, metaLen, field, colname, path, listDepth);
		return;
	}

	/*
	 * The tag decides whether the column can hold the field, with or without a
	 * type table. This check once ran only when the table was present, so a
	 * float64 field with no table imported into bigint as bit patterns (#2186).
	 */
	imp_check_shape(n, typetag, meta, metaLen, field, colname, path, listDepth);
	if (tt == 0 && arrow_tag_has_params(typetag))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: Arrow column \"%s\" holds %s with no type table",
						colname, arrow_type_tag_desc(typetag))));

	/* the file's layout of a string, binary or list (#2119) */
	if (typetag == ARROW_TYPE_LargeUtf8 || typetag == ARROW_TYPE_LargeBinary ||
		typetag == ARROW_TYPE_LargeList)
		n->offWidth = 8;
	else if (typetag == ARROW_TYPE_Utf8View || typetag == ARROW_TYPE_BinaryView)
		n->isView = true;

	if (tt != 0)
	{
		/*
		 * imp_check_shape has refused every tag the node's kind cannot hold, so
		 * each arm below reaches only a node of its own family (or, for Int, a
		 * timestamp read as raw microseconds). That matters for the width: it
		 * is both the stride and the divisor in imp_check_bounds, while every
		 * non-temporal decode arm memcpy's a size fixed by its kind. Taking a
		 * width from a tag the target does not share severs those two, and a
		 * Date-tagged field would set width 4 under an A_INT64 node that still
		 * reads 8 bytes -- passing the bounds check and reading off the end of
		 * the body. Measured on main before that refusal: a time64 file into a
		 * date column stored 687342-02-27, from the low 4 bytes of an 8-byte
		 * carrier.
		 */
		switch (typetag)
		{
			case ARROW_TYPE_Date:
				pos = pgc_fb_field(meta, metaLen, tt, 0);	/* unit (i16) */
				n->srcUnit = pos ? fbr_i16(meta, metaLen, pos) : ARROW_DU_MILLI;
				if (n->srcUnit != ARROW_DU_DAY && n->srcUnit != ARROW_DU_MILLI)
					IMPORT_CORRUPT("unknown Arrow DateUnit");
				n->width = (n->srcUnit == ARROW_DU_DAY) ? 4 : 8;
				break;
			case ARROW_TYPE_Time:
				{
					int32		bits;

					pos = pgc_fb_field(meta, metaLen, tt, 0);	/* unit (i16) */
					n->srcUnit = pos ? fbr_i16(meta, metaLen, pos) : ARROW_TU_MILLI;
					pos = pgc_fb_field(meta, metaLen, tt, 1);	/* bitWidth (i32) */
					bits = pos ? fbr_i32(meta, metaLen, pos) : 32;
					if (bits != 32 && bits != 64)
						IMPORT_CORRUPT("Arrow Time bitWidth is neither 32 nor 64");

					/*
					 * The spec pairs the two: Time32 is s or ms, Time64 is us or
					 * ns. Refuse a mismatched pair rather than scale a carrier by
					 * a unit that cannot belong to it.
					 */
					if (bits == 32 && n->srcUnit != ARROW_TU_SECOND &&
						n->srcUnit != ARROW_TU_MILLI)
						IMPORT_CORRUPT("Arrow Time32 unit is neither second nor millisecond");
					if (bits == 64 && n->srcUnit != ARROW_TU_MICRO &&
						n->srcUnit != ARROW_TU_NANO)
						IMPORT_CORRUPT("Arrow Time64 unit is neither microsecond nor nanosecond");
					n->width = bits / 8;
					break;
				}
			case ARROW_TYPE_Int:
				{
					int32		bits;
					bool		isSigned;

					pos = pgc_fb_field(meta, metaLen, tt, 0);	/* bitWidth */
					bits = pos ? fbr_i32(meta, metaLen, pos) : 0;
					pos = pgc_fb_field(meta, metaLen, tt, 1);	/* is_signed */
					isSigned = pos ? (fbr_u8(meta, metaLen, pos) != 0) : false;

					/*
					 * The stride comes from the TARGET column, so a file whose
					 * carrier is a different width is read at the wrong offsets:
					 * int64 into int returned 0,0,1,2 for 1,2,3,4. And every
					 * PostgreSQL integer is signed, so a uint64 carrying a value
					 * above 2^63 reads as negative. Both were silent. A timestamp
					 * node has width 8, so it takes only a signed int64 (#2082).
					 */
					if (bits != n->width * 8)
						imp_field_mismatch("an integer of a different width",
										   n->typid);
					if (!isSigned)
						imp_field_mismatch("an unsigned integer", n->typid);
					break;
				}
			case ARROW_TYPE_FloatingPoint:
				{
					int16		prec;

					pos = pgc_fb_field(meta, metaLen, tt, 0);	/* precision */
					prec = pos ? fbr_i16(meta, metaLen, pos) : 0;
					/* 0 HALF, 1 SINGLE, 2 DOUBLE; HALF has no PostgreSQL type */
					if (prec != ((n->kind == A_FLOAT32) ? 1 : 2))
						imp_field_mismatch("a float of a different width",
										   n->typid);
					break;
				}
			case ARROW_TYPE_FixedSizeBinary:
				{
					int32		bw;

					pos = pgc_fb_field(meta, metaLen, tt, 0);	/* byteWidth */
					bw = pos ? fbr_i32(meta, metaLen, pos) : 0;
					if (bw != 16)
						imp_field_mismatch("a fixed-size binary of another width",
										   n->typid);
					break;
				}
			case ARROW_TYPE_Decimal:
				{
					int32		fprec;
					int32		fscale;
					int32		fbits;

					pos = pgc_fb_field(meta, metaLen, tt, 0);	/* precision */
					fprec = pos ? fbr_i32(meta, metaLen, pos) : 0;
					pos = pgc_fb_field(meta, metaLen, tt, 1);	/* scale */
					fscale = pos ? fbr_i32(meta, metaLen, pos) : 0;
					pos = pgc_fb_field(meta, metaLen, tt, 2);	/* bitWidth */
					fbits = pos ? fbr_i32(meta, metaLen, pos) : 128;

					/*
					 * The reader decodes 16-byte values only (#2081). A
					 * decimal256 buffer is twice as long as that, so it passed
					 * the length check and was read at the wrong offsets: 1.25,
					 * 2.50, -3.75 stored 1.25, 0.00, 2.50. A decimal32 or
					 * decimal64 buffer was refused, but as "malformed".
					 */
					if (fbits != 128)
						imp_field_mismatch("a decimal of another width", n->typid);

					/*
					 * The unscaled integer is read as-is and the TARGET's scale
					 * is then applied, so a file at another scale is wrong by a
					 * power of ten: decimal128(10,2) into numeric(20,4) stored
					 * 0.0125 for 1.25. Precision is checked too, because a file
					 * that can hold more digits than the column can is not
					 * representable even when the scales agree.
					 */
					if (fscale != n->scale)
						imp_field_mismatch("a decimal at another scale", n->typid);
					if (n->precision > 0 && fprec > n->precision)
						imp_field_mismatch("a decimal of greater precision",
										   n->typid);
					break;
				}
			case ARROW_TYPE_Timestamp:
				pos = pgc_fb_field(meta, metaLen, tt, 0);	/* unit (i16) */
				n->srcUnit = pos ? fbr_i16(meta, metaLen, pos) : ARROW_TU_SECOND;
				if (n->srcUnit < ARROW_TU_SECOND || n->srcUnit > ARROW_TU_NANO)
					IMPORT_CORRUPT("unknown Arrow TimeUnit");
				n->width = 8;
				break;
			default:
				break;
		}
	}

	/* a list or struct carries its element types as children (Field slot 5) */
	if (n->nchildren > 0)
	{
		uint32		vec;
		uint32		cnt;
		int			i;

		/*
		 * A list, map or struct field with no children vector is malformed:
		 * it once returned here, so a list<float64> element was never checked
		 * and imported into bigint[] as bit patterns (#2186, review of #2224).
		 */
		pos = pgc_fb_field(meta, metaLen, field, 5);
		if (pos == 0)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: Arrow column \"%s\" holds %s with no child fields",
							colname, arrow_type_tag_desc(typetag))));
		vec = pgc_fb_indirect(meta, metaLen, pos);
		cnt = fbr_u32(meta, metaLen, vec);
		if (cnt != (uint32) n->nchildren)
			IMPORT_CORRUPT("Arrow field child count does not match the target type");
		for (i = 0; i < n->nchildren; i++)
			imp_apply_field(&n->children[i], meta, metaLen,
							pgc_fb_indirect(meta, metaLen,
											vec + 4 + (uint32) i * 4),
							colname, path,
							listDepth + (n->kind == A_LIST ? 1 : 0));
	}

	/* Field slot 4: a DictionaryEncoding, after the value type is applied */
	pos = pgc_fb_field(meta, metaLen, field, 4);
	if (pos != 0)
		imp_set_dict(n, meta, metaLen, pgc_fb_indirect(meta, metaLen, pos), colname);
}

static Datum
imp_scalar_at(ImpNode *n, const uint8 *body, const int64 *bufOff,
			  const int64 *bufLen, int64 i, int64 *nsTrunc)
{
	if (n->kind == A_BOOL)
	{
		int64		dOff = bufOff[n->dataBuf];

		return BoolGetDatum(((body[dOff + (i >> 3)] >> (i & 7)) & 1) != 0);
	}
	if (n->kind == A_UTF8 || n->kind == A_BINARY)
	{
		const uint8 *src;
		int64		len64;
		int			vlen;

		/*
		 * imp_check_bounds has kept the value inside one buffer of the body,
		 * and no buffer is longer than MaxAllocSize, so the length fits.
		 */
		imp_varlen_at(n, body, bufOff, i, &src, &len64);
		vlen = (int) len64;
		if (n->kind == A_UTF8)
			imp_text_check(n, (const char *) src, vlen);
		if (n->kind == A_BINARY)
		{
			bytea	   *out = (bytea *) palloc(vlen + VARHDRSZ);

			SET_VARSIZE(out, vlen + VARHDRSZ);
			memcpy(VARDATA(out), src, vlen);
			return PointerGetDatum(out);
		}
		else if (n->needsInput)
		{
			char	   *str = palloc(vlen + 1);
			Datum		d;

			memcpy(str, src, vlen);
			str[vlen] = '\0';
			d = InputFunctionCall(&n->inFinfo, str, n->inTypioparam, n->atttypmod);
			pfree(str);
			return d;
		}
		else
		{
			text	   *out = (text *) palloc(vlen + VARHDRSZ);

			SET_VARSIZE(out, vlen + VARHDRSZ);
			memcpy(VARDATA(out), src, vlen);
			return PointerGetDatum(out);
		}
	}
	else
	{
		const uint8 *vp = body + bufOff[n->dataBuf] + i * n->width;

		switch (n->kind)
		{
			case A_INT16:
				{
					int16		v;

					memcpy(&v, vp, 2);
					return Int16GetDatum(v);
				}
			case A_INT32:
				{
					int32		v;

					memcpy(&v, vp, 4);
					return Int32GetDatum(v);
				}
			case A_INT64:
				{
					int64		v;

					memcpy(&v, vp, 8);
					return Int64GetDatum(v);
				}
			case A_FLOAT32:
				{
					float4		v;

					memcpy(&v, vp, 4);
					return Float4GetDatum(v);
				}
			case A_FLOAT64:
				{
					float8		v;

					memcpy(&v, vp, 8);
					return Float8GetDatum(v);
				}
			case A_DATE32:
				{
					int64		days;

					if (n->width == 8)
					{
						int64		ms;

						/* date64: milliseconds from the Unix epoch */
						memcpy(&ms, vp, 8);
						days = ms / ARROW_MSECS_PER_DAY;

						/*
						 * C division truncates toward zero, which names the day
						 * AFTER the one an instant before the epoch falls on.
						 * Floor instead, so every instant reports the date it is in.
						 */
						if (ms % ARROW_MSECS_PER_DAY != 0 && ms < 0)
							days--;
					}
					else
					{
						int32		v;

						memcpy(&v, vp, 4);
						days = v;
					}
					days -= PG_TO_UNIX_DAYS;
					if (!IS_VALID_DATE(days))
						ereport(ERROR,
								(errcode(ERRCODE_DATETIME_FIELD_OVERFLOW),
								 errmsg("columnar: Arrow date value out of range for type date")));
					return DateADTGetDatum((DateADT) days);
				}
			case A_TIME64:
				{
					int64		raw;
					int64		us;

					if (n->width == 4)
					{
						int32		v;

						memcpy(&v, vp, 4);
						raw = v;
					}
					else
						memcpy(&raw, vp, 8);

					/*
					 * TimeADT is microseconds since midnight; nothing else is a
					 * time.
					 *
					 * The sign is tested on the STORED value. Flooring already
					 * carries a negative count to a negative microsecond count, so
					 * this guard is redundant today and reddens no test on its own
					 * -- measured. It is kept because it does not depend on the
					 * narrowing rule: truncation toward zero would take -500ns to
					 * exactly 0, and a check on the scaled result would then store
					 * midnight for a malformed input.
					 */
					if (raw < INT64CONST(0) ||
						!arrow_scale_to_usecs(n->srcUnit, raw, &us, nsTrunc) ||
						us > USECS_PER_DAY)
						ereport(ERROR,
								(errcode(ERRCODE_DATETIME_FIELD_OVERFLOW),
								 errmsg("columnar: Arrow time value out of range for type time")));
					return TimeADTGetDatum((TimeADT) us);
				}
			case A_TIMESTAMP:
			case A_TIMESTAMPTZ:
				{
					int64		raw;
					int64		us;
					int64		t;

					memcpy(&raw, vp, 8);
					if (!arrow_scale_to_usecs(n->srcUnit, raw, &us, nsTrunc) ||
						pg_sub_s64_overflow(us, PG_TO_UNIX_USECS, &t) ||
						!IS_VALID_TIMESTAMP((Timestamp) t))
						ereport(ERROR,
								(errcode(ERRCODE_DATETIME_FIELD_OVERFLOW),
								 errmsg("columnar: Arrow timestamp value out of range for type %s",
										n->kind == A_TIMESTAMP ? "timestamp"
										: "timestamp with time zone")));
					return TimestampGetDatum((Timestamp) t);
				}
			case A_UUID:
				{
					pg_uuid_t  *uu = palloc(sizeof(pg_uuid_t));

					memcpy(uu->data, vp, UUID_LEN);
					return UUIDPGetDatum(uu);
				}
			case A_DECIMAL128:
				{
					__int128	v;
					char	   *str;

					memcpy(&v, vp, 16);
					str = int128_to_numeric_cstring(v, n->scale);
					return DirectFunctionCall3(numeric_in, CStringGetDatum(str),
											   ObjectIdGetDatum(InvalidOid),
											   Int32GetDatum(n->atttypmod));
				}
			default:
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar.import_arrow: unexpected value kind")));
				return (Datum) 0;
		}
	}
}

/* reconstruct a node's value at index i (recursively for list/struct) */
static Datum
imp_value_at(ImpNode *n, const uint8 *body, const int64 *bufOff,
			 const int64 *bufLen, int64 i, bool *isnull, int64 *nsTrunc)
{
	/* a run-end encoded value is its run's value, nulls included (#2119) */
	if (n->isRee && !n->isDict)
		return imp_value_at(n->reeValues, body, bufOff, bufLen,
							imp_ree_run(n, body, bufOff, i), isnull, nsTrunc);

	*isnull = imp_is_null(body, bufOff[n->validBuf], bufLen[n->validBuf], i);
	if (*isnull)
		return (Datum) 0;

	if (n->isDict)
	{
		/*
		 * The value is the dictionary's entry at the index. An index outside
		 * the dictionary decoded so far is refused, never read: a reader that
		 * trusts it reads past dictVals (#2117).
		 */
		const uint8 *ip = body + bufOff[n->dataBuf] + i * n->idxWidth;
		int64		idx;

		switch (n->idxWidth)
		{
			case 1:
				idx = n->idxSigned ? (int64) *(const int8 *) ip : (int64) *ip;
				break;
			case 2:
				{
					uint16		v;

					memcpy(&v, ip, 2);
					idx = n->idxSigned ? (int64) (int16) v : (int64) v;
					break;
				}
			case 4:
				{
					uint32		v;

					memcpy(&v, ip, 4);
					idx = n->idxSigned ? (int64) (int32) v : (int64) v;
					break;
				}
			default:
				{
					uint64		v;

					memcpy(&v, ip, 8);
					/* an unsigned index past INT64_MAX is out of range either way */
					idx = (!n->idxSigned && v > (uint64) PG_INT64_MAX) ? -1 : (int64) v;
					break;
				}
		}
		if (idx < 0 || idx >= n->dictN)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: dictionary index " INT64_FORMAT " is out of range for dictionary id " INT64_FORMAT " of " INT64_FORMAT " values",
							idx, n->dictId, n->dictN)));
		*isnull = n->dictNulls[idx];
		return n->dictVals[idx];
	}

	if (n->kind == A_LIST)
	{
		int64		oOff = bufOff[n->offBuf];
		int64		start,
					end,
					k,
					nelem;
		Datum	   *elems;
		bool	   *enulls;
		ArrayType  *arr;
		int			dims[1],
					lbs[1] = {1};

		start = imp_offset_at(body, oOff, n->offWidth, i);
		end = imp_offset_at(body, oOff, n->offWidth, i + 1);
		nelem = end - start;

		/*
		 * A large list's offsets, or a run-end encoded element array, can
		 * claim more elements than the body holds bytes (#2119).
		 */
		if (nelem > (int64) MaxArraySize)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("Arrow column \"%s\" holds a list of " INT64_FORMAT " elements, more than an array can hold",
							n->colname != NULL ? n->colname : "?", nelem)));
		elems = (nelem > 0) ? palloc(sizeof(Datum) * nelem) : NULL;
		enulls = (nelem > 0) ? palloc(sizeof(bool) * nelem) : NULL;
		for (k = 0; k < nelem; k++)
			elems[k] = imp_value_at(&n->children[0], body, bufOff, bufLen,
									start + k, &enulls[k], nsTrunc);
		dims[0] = (int) nelem;
		arr = construct_md_array(elems, enulls, 1, dims, lbs, n->elemtype,
								 n->elemlen, n->elembyval, n->elemalign);
		return PointerGetDatum(arr);
	}
	if (n->kind == A_STRUCT)
	{
		Datum	   *fv = palloc(sizeof(Datum) * n->structDesc->natts);
		bool	   *fn = palloc(sizeof(bool) * n->structDesc->natts);
		int			a,
					ci = 0;
		HeapTuple	tup;

		for (a = 0; a < n->structDesc->natts; a++)
		{
			if (TupleDescAttr(n->structDesc, a)->attisdropped)
			{
				fv[a] = (Datum) 0;
				fn[a] = true;
				continue;
			}
			fv[a] = imp_value_at(&n->children[ci++], body, bufOff, bufLen, i,
								 &fn[a], nsTrunc);
		}
		tup = heap_form_tuple(n->structDesc, fv, fn);
		return HeapTupleGetDatum(tup);
	}
	return imp_scalar_at(n, body, bufOff, bufLen, i, nsTrunc);
}

/*
 * imp_check_bounds
 *		Reject a record batch whose declared row count or offsets do not fit its
 *		buffers, before any value is read. The buffer (offset, length) pairs are
 *		already checked against the body length by the caller; this checks the
 *		other half, that reading `count` elements -- and, for varlena and list,
 *		the offsets that index the data -- stays inside each buffer.
 *
 *		Without it a crafted RecordBatch `length`, or a crafted offset, drives
 *		imp_scalar_at()/imp_value_at() to memcpy past a buffer and take the
 *		backend down rather than raising an ERROR (issue #214, found by
 *		test/fuzz_arrow.sh: a mutated int64 length made the row loop read row
 *		450,000 of a 200-row buffer). Every read site below reads element i for
 *		i < count, so bounding count against the buffers here bounds all of them.
 *		count is non-negative (checked below) and each size comparison is written
 *		so neither side overflows int64: the buffer-side factor is bounded well
 *		below INT64_MAX/8, and count+1 is taken in uint64. A huge declared count
 *		is rejected, never wrapped past the check (a naive "(count + 7) / 8" or
 *		"count + 1" overflowed for count near INT64_MAX and skipped the check).
 */
static void
imp_check_bounds(ImpNode *n, const uint8 *body, const int64 *bufOff,
				 const int64 *bufLen, int nbuffers, int64 count)
{
	if (count < 0)
		IMPORT_CORRUPT("negative element count");

	/*
	 * A run-end encoded node (#2119): its field node must give the length its
	 * parent implies, so a batch's declared length bounds the rows it expands
	 * to. The run ends must fit their buffer, be positive and strictly
	 * increasing, and the last must reach the length; the values child then
	 * holds one value per run.
	 */
	if (n->isRee && !n->isDict)
	{
		int64		k;
		int64		prev = 0;

		if (n->reeLen != count)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: a run-end encoded array of " INT64_FORMAT " values where its parent holds " INT64_FORMAT,
							n->reeLen, count)));
		if (n->reeRuns < 0)
			IMPORT_CORRUPT("negative run count");
		if (n->reeEndsNulls != 0)
			IMPORT_CORRUPT("run ends hold nulls");
		if (n->reeEndsBuf < 0 || n->reeEndsBuf >= nbuffers)
			IMPORT_CORRUPT("run end buffer index out of range");
		if (n->reeRuns > bufLen[n->reeEndsBuf] / n->reeWidth)
			IMPORT_CORRUPT("run end buffer too small for the run count");
		if (n->reeValuesLen != n->reeRuns)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: a run-end encoded array has " INT64_FORMAT " run ends but " INT64_FORMAT " values",
							n->reeRuns, n->reeValuesLen)));
		for (k = 0; k < n->reeRuns; k++)
		{
			int64		e = imp_run_end(n, body, bufOff, k);

			if (e <= prev)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: malformed Arrow IPC file: run " INT64_FORMAT " ends at " INT64_FORMAT ", not after " INT64_FORMAT ": run ends must be positive and strictly increasing",
								k, e, prev)));
			prev = e;
		}
		if (prev < count)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: the last run end " INT64_FORMAT " is below the array length " INT64_FORMAT,
							prev, count)));
		imp_check_bounds(n->reeValues, body, bufOff, bufLen, nbuffers, n->reeRuns);
		return;
	}

	/* validity bitmap: count bits, omitted (length 0) when null_count is 0 */
	if (n->validBuf >= 0)
	{
		if (n->validBuf >= nbuffers)
			IMPORT_CORRUPT("validity buffer index out of range");
		if (bufLen[n->validBuf] > 0 && count > (int64) bufLen[n->validBuf] * 8)
			IMPORT_CORRUPT("validity buffer too small for the row count");
	}

	/* a dictionary-encoded field: count indices of idxWidth bytes (#2117) */
	if (n->isDict)
	{
		if (n->dataBuf < 0 || n->dataBuf >= nbuffers)
			IMPORT_CORRUPT("index buffer index out of range");
		if (count > bufLen[n->dataBuf] / n->idxWidth)
			IMPORT_CORRUPT("index buffer too small for the row count");
		return;
	}

	if (n->kind == A_STRUCT)
	{
		int			a,
					ci = 0;

		for (a = 0; a < n->structDesc->natts; a++)
		{
			if (TupleDescAttr(n->structDesc, a)->attisdropped)
				continue;
			imp_check_bounds(&n->children[ci++], body, bufOff, bufLen,
							 nbuffers, count);
		}
		return;
	}

	/*
	 * A string or binary view (#2119): count 16-byte views. Each non-null
	 * view of more than 12 bytes names a variadic buffer of its column and an
	 * offset in it; the bytes must lie inside that buffer, and its 4-byte
	 * prefix must be their first 4 bytes. A null view is never read.
	 */
	if ((n->kind == A_UTF8 || n->kind == A_BINARY) && n->isView)
	{
		int64		vOff;
		int64		k;

		if (n->dataBuf < 0 || n->dataBuf >= nbuffers ||
			n->viewFirstBuf + n->viewNBufs > nbuffers)
			IMPORT_CORRUPT("view buffer index out of range");
		if (count > bufLen[n->dataBuf] / 16)
			IMPORT_CORRUPT("view buffer too small for the row count");
		vOff = bufOff[n->dataBuf];
		for (k = 0; k < count; k++)
		{
			const uint8 *v = body + vOff + k * 16;
			int32		len;
			int32		bi;
			int32		off;

			if (imp_is_null(body, bufOff[n->validBuf], bufLen[n->validBuf], k))
				continue;
			memcpy(&len, v, 4);
			if (len < 0)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: malformed Arrow IPC file: view " INT64_FORMAT " has a negative length %d",
								k, len)));
			if (len <= 12)
				continue;
			memcpy(&bi, v + 8, 4);
			memcpy(&off, v + 12, 4);
			if (bi < 0 || bi >= n->viewNBufs)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: malformed Arrow IPC file: view " INT64_FORMAT " names data buffer %d, but its column has %d",
								k, bi, n->viewNBufs)));
			if (off < 0 || (int64) off + len > bufLen[n->viewFirstBuf + bi])
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: malformed Arrow IPC file: view " INT64_FORMAT " reads %d bytes at offset %d, past the end of its " INT64_FORMAT "-byte data buffer",
								k, len, off, bufLen[n->viewFirstBuf + bi])));
			if (memcmp(v + 4, body + bufOff[n->viewFirstBuf + bi] + off, 4) != 0)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: malformed Arrow IPC file: view " INT64_FORMAT " has a prefix that does not match its data",
								k)));
		}
		return;
	}

	/* offsets, 4 or 8 bytes each (#2119), then the data or the child they index */
	if (n->kind == A_LIST || n->kind == A_UTF8 || n->kind == A_BINARY)
	{
		int64		oOff;
		int64		k;
		int64		prev = 0;

		if (n->offBuf < 0 || n->offBuf >= nbuffers)
			IMPORT_CORRUPT("offset buffer index out of range");
		if ((uint64) count + 1 > (uint64) (bufLen[n->offBuf] / n->offWidth))	/* count+1 offsets */
			IMPORT_CORRUPT("offset buffer too small for the row count");
		oOff = bufOff[n->offBuf];
		for (k = 0; k <= count; k++)
		{
			int64		off = imp_offset_at(body, oOff, n->offWidth, k);

			if (off < 0 || off < prev)
				IMPORT_CORRUPT("offsets are not non-negative and non-decreasing");
			prev = off;
		}
		/* prev is now the last offset: the child element count, or the data extent */
		if (n->kind == A_LIST)
			imp_check_bounds(&n->children[0], body, bufOff, bufLen, nbuffers, prev);
		else
		{
			if (n->dataBuf < 0 || n->dataBuf >= nbuffers)
				IMPORT_CORRUPT("data buffer index out of range");
			if (prev > bufLen[n->dataBuf])
				IMPORT_CORRUPT("string/binary data runs past its buffer");
		}
		return;
	}

	/* fixed-width scalar, including A_BOOL which is one bit per value */
	if (n->dataBuf < 0 || n->dataBuf >= nbuffers)
		IMPORT_CORRUPT("data buffer index out of range");
	if (n->kind == A_BOOL)
	{
		if (count > (int64) bufLen[n->dataBuf] * 8)
			IMPORT_CORRUPT("bool buffer too small for the row count");
		return;
	}
	if (n->width <= 0)
		IMPORT_CORRUPT("non-positive scalar width");
	if (count > bufLen[n->dataBuf] / n->width)
		IMPORT_CORRUPT("value buffer too small for the row count");
}

/*
 * Arrow BodyCompression codecs (Message.fbs CompressionType). Each buffer of a
 * compressed body is an int64 uncompressed length followed by the codec's
 * frame, or by the bytes themselves when the length is -1 (#2117).
 */
#define ARROW_CODEC_LZ4_FRAME	0
#define ARROW_CODEC_ZSTD		1

/*
 * Bounds on an uncompressed length that the compressed bytes could produce,
 * checked before the output is allocated, so a 30-byte buffer cannot claim a
 * gigabyte. An LZ4 sequence spends at least one byte per 255 bytes of match
 * length, so an LZ4 frame expands at most 255 times, plus its headers. The
 * densest ZSTD block is an RLE block, a 3-byte header and one byte standing
 * for at most 128 KiB, so a ZSTD frame expands at most 32768 times. That bound
 * applies whether or not the frame states its content size: a frame header is
 * as file-declared as the claim, and a streaming encoder omits the size. A
 * stated size must also equal the claim.
 */
#define ARROW_LZ4_MAX_RATIO		256
#define ARROW_LZ4_SLACK			1024
#define ARROW_ZSTD_MAX_RATIO	32768

#ifdef PGC_HAVE_LZ4
/* -> whether src decompresses to exactly dstLen bytes, written to dst */
static bool
imp_lz4_frame_decompress(const uint8 *src, size_t srcLen, uint8 *dst, size_t dstLen)
{
	LZ4F_dctx  *dctx;
	size_t		srcPos = 0;
	size_t		dstPos = 0;
	size_t		ret = 1;

	if (LZ4F_isError(LZ4F_createDecompressionContext(&dctx, LZ4F_VERSION)))
		return false;
	while (srcPos < srcLen)
	{
		size_t		dsz = dstLen - dstPos;
		size_t		ssz = srcLen - srcPos;

		ret = LZ4F_decompress(dctx, dst + dstPos, &dsz, src + srcPos, &ssz, NULL);
		if (LZ4F_isError(ret))
			break;
		dstPos += dsz;
		srcPos += ssz;
		if (dsz == 0 && ssz == 0)
			break;				/* no progress: the output is full */
	}
	LZ4F_freeDecompressionContext(dctx);
	return !LZ4F_isError(ret) && ret == 0 && srcPos == srcLen && dstPos == dstLen;
}
#endif

/*
 * What a compressed body's buffers may hold (#2340 review). The schema fixes
 * how many buffers a batch has, so a bound on each buffer alone does not bound
 * the batch: a 132 KB file whose 16 buffers each claimed 256 MiB, within what
 * their ZSTD frames could expand to, made the backend allocate 4 GB for 4
 * rows. So before anything is allocated, each buffer's claim is also compared
 * with what its field can read of it, given the batch's declared length:
 *
 *	- a validity bitmap or a bool column: ceil(n / 8) bytes;
 *	- fixed-width values, or dictionary indices: n times the width;
 *	- offsets: n + 1 int32s;
 *	- string or binary data: the last offset, and a list's elements: as many
 *	  as its last offset, so the offsets buffer is decompressed first.
 *
 * A claim may exceed that by the padding a writer adds: up to the next
 * multiple of 64 bytes, and 64 bytes for a field that reads none, as Arrow's
 * allocators round. A buffer no field reads is not decompressed at all. A
 * claim behind a length of -1 (stored uncompressed) is not bounded here: it
 * copies bytes the file holds, so it cannot amplify.
 */
typedef struct ImpNeed
{
	const uint8 *body;
	const int64 *bufOff;		/* in the file's body */
	const int64 *bufLen;
	int			nbuffers;
	int			codec;
	int64	   *need;			/* bytes its field reads, -1 if none reads it */
	bool	   *checked;		/* newLen[b] holds the checked length */
	int64	   *newLen;			/* the uncompressed length */
	uint8	  **early;			/* an offsets buffer decompressed early */
} ImpNeed;

/* -> the bytes a claim may hold when its field reads `need` of them */
static int64
imp_need_allowed(int64 need)
{
	return Max((need + 63) & ~(int64) 63, 64);
}

/* record that a field reads `n` values of `width` bytes, or `n` bits when
 * width is 0, from buffer b */
static void
imp_need_add(ImpNeed *c, int b, int64 n, int width)
{
	int64		bytes;

	if (b < 0 || b >= c->nbuffers || n < 0)
		return;					/* the bounds checks that follow refuse it */
	if (width == 0)
		bytes = n / 8 + (n % 8 != 0);
	else if (n > (int64) MaxAllocSize / width)
		bytes = (int64) MaxAllocSize;	/* every claim is at most that */
	else
		bytes = n * width;
	if (bytes > c->need[b])
		c->need[b] = bytes;
}

/* -> buffer b's uncompressed length, checked against its bytes and its need */
static int64
imp_claim(ImpNeed *c, int b)
{
	int64		claim;
	int64		clen = c->bufLen[b] - 8;

	if (c->checked[b])
		return c->newLen[b];
	c->checked[b] = true;
	c->newLen[b] = 0;
	if (c->bufLen[b] == 0)
		return 0;				/* an absent buffer, such as an omitted bitmap */
	if (c->bufLen[b] < 8)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: compressed buffer %d is " INT64_FORMAT " bytes, too short for its 8-byte length prefix",
						b, c->bufLen[b])));
	memcpy(&claim, c->body + c->bufOff[b], 8);
	if (claim == -1)
	{
		c->newLen[b] = clen;	/* stored uncompressed */
		return clen;
	}
	if (claim < 0 || claim > (int64) MaxAllocSize)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: compressed buffer %d claims an uncompressed length of " INT64_FORMAT " bytes",
						b, claim)));
	if (claim > (c->codec == ARROW_CODEC_LZ4_FRAME
				 ? clen * ARROW_LZ4_MAX_RATIO + ARROW_LZ4_SLACK
				 : clen * ARROW_ZSTD_MAX_RATIO))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: compressed buffer %d is too short to decompress to the " INT64_FORMAT " bytes it claims",
						b, claim)));
#ifdef PGC_HAVE_ZSTD
	if (c->codec == ARROW_CODEC_ZSTD)
	{
		unsigned long long fcs =
			ZSTD_getFrameContentSize(c->body + c->bufOff[b] + 8, (size_t) clen);

		if (fcs == ZSTD_CONTENTSIZE_ERROR ||
			(fcs != ZSTD_CONTENTSIZE_UNKNOWN && fcs != (unsigned long long) claim))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: compressed buffer %d does not decompress to the " INT64_FORMAT " bytes it claims",
							b, claim)));
	}
#endif
	if (claim > imp_need_allowed(Max(c->need[b], 0)))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: compressed buffer %d claims an uncompressed length of " INT64_FORMAT " bytes, more than its field can use",
						b, claim),
				 errdetail_plural("Its field reads " INT64_FORMAT " byte of it.",
								  "Its field reads " INT64_FORMAT " bytes of it.",
								  (unsigned long) Max(c->need[b], 0),
								  Max(c->need[b], 0))));
	c->newLen[b] = claim;
	return claim;
}

/* decompress, or copy, buffer b into dst, which holds its checked length */
static void
imp_decompress(ImpNeed *c, int b, uint8 *dst)
{
	const uint8 *src = c->body + c->bufOff[b] + 8;
	size_t		srcLen = (size_t) (c->bufLen[b] - 8);
	int64		len = c->newLen[b];
	int64		claim;
	bool		ok = true;

	memcpy(&claim, c->body + c->bufOff[b], 8);
	if (claim == -1)
		memcpy(dst, src, srcLen);
	else if (c->codec == ARROW_CODEC_LZ4_FRAME)
	{
#ifdef PGC_HAVE_LZ4
		ok = imp_lz4_frame_decompress(src, srcLen, dst, (size_t) len);
#else
		/* refused with 0A000 before this; never hand back undecoded bytes */
		ok = false;
#endif
	}
	else
	{
#ifdef PGC_HAVE_ZSTD
		size_t		got = ZSTD_decompress(dst, (size_t) len, src, srcLen);

		ok = !ZSTD_isError(got) && got == (size_t) len;
#else
		ok = false;
#endif
	}
	if (!ok)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: compressed buffer %d does not decompress to the " INT64_FORMAT " bytes it claims",
						b, len)));
}

/* -> buffer b decompressed early, after its claim is checked, or NULL when
 * it is absent or empty */
static const uint8 *
imp_early(ImpNeed *c, int b, int64 *len)
{
	*len = 0;
	if (b < 0 || b >= c->nbuffers)
		return NULL;
	*len = imp_claim(c, b);
	if (*len == 0)
		return NULL;
	if (c->early[b] == NULL)
	{
		c->early[b] = MemoryContextAllocHuge(CurrentMemoryContext, (Size) *len);
		imp_decompress(c, b, c->early[b]);
	}
	return c->early[b];
}

/* -> the last of the count + 1 offsets, `width` bytes each (4, or 8 for the
 * large layouts, #2119), in buffer b, decompressing it early; or 0 when it
 * is too short or negative: imp_check_bounds refuses those */
static int64
imp_offsets_last(ImpNeed *c, int b, int64 count, int width)
{
	int64		len;
	int64		last;
	const uint8 *p = imp_early(c, b, &len);

	if (p == NULL || (uint64) count + 1 > (uint64) (len / width))
		return 0;
	if (width == 8)
		memcpy(&last, p + count * 8, 8);
	else
	{
		int32		v;

		memcpy(&v, p + count * 4, 4);
		last = v;
	}
	return Max(last, 0);
}

/*
 * A view column's variadic data buffers (#2119): each is read up to the end
 * of the furthest value any of the count views places in it. The views
 * buffer is decompressed early, after its own bound (count x 16). A view
 * that is inline (12 bytes or fewer), negative, or names a buffer out of
 * range adds nothing: imp_check_bounds refuses the last two.
 */
static void
imp_need_views(ImpNeed *c, ImpNode *n, int64 count)
{
	int64		len;
	const uint8 *p = imp_early(c, n->dataBuf, &len);
	int64		i;

	for (i = 0; i < n->viewNBufs; i++)
		imp_need_add(c, n->viewFirstBuf + (int) i, 0, 1);	/* each is read */
	if (p == NULL)
		return;
	if ((uint64) count > (uint64) (len / 16))
		count = len / 16;		/* imp_check_bounds refuses the short buffer */
	for (i = 0; i < count; i++)
	{
		int32		vlen;
		int32		vbuf;
		int32		voff;

		memcpy(&vlen, p + i * 16, 4);
		if (vlen <= 12)
			continue;
		memcpy(&vbuf, p + i * 16 + 8, 4);
		memcpy(&voff, p + i * 16 + 12, 4);
		if (vbuf < 0 || vbuf >= n->viewNBufs || voff < 0)
			continue;
		imp_need_add(c, n->viewFirstBuf + vbuf, (int64) voff + vlen, 1);
	}
}

/* record what node n reads, count values, from each of its buffers */
static void
imp_need_node(ImpNeed *c, ImpNode *n, int64 count)
{
	int			k;
	int64		last;

	if (count < 0)
		return;					/* imp_check_bounds refuses it */
	if (n->isRee)
	{
		/* run ends, then one value per run, as the batch's field nodes say
		 * (#2119); its own length is checked against them later */
		imp_need_add(c, n->reeEndsBuf, n->reeRuns, n->reeWidth);
		imp_need_node(c, n->reeValues, n->reeValuesLen);
		return;
	}
	imp_need_add(c, n->validBuf, count, 0);
	if (n->isDict)
	{
		imp_need_add(c, n->dataBuf, count, n->idxWidth);
		return;
	}
	switch (n->kind)
	{
		case A_STRUCT:
			for (k = 0; k < n->nchildren; k++)
				imp_need_node(c, &n->children[k], count);
			break;
		case A_LIST:
			imp_need_add(c, n->offBuf, count < PG_INT64_MAX ? count + 1 : count, n->offWidth);
			last = imp_offsets_last(c, n->offBuf, count, n->offWidth);
			imp_need_node(c, &n->children[0], last);
			break;
		case A_UTF8:
		case A_BINARY:
			if (n->isView)
			{
				imp_need_add(c, n->dataBuf, count, 16);
				imp_need_views(c, n, count);
				break;
			}
			imp_need_add(c, n->offBuf, count < PG_INT64_MAX ? count + 1 : count, n->offWidth);
			last = imp_offsets_last(c, n->offBuf, count, n->offWidth);
			imp_need_add(c, n->dataBuf, last, 1);
			break;
		case A_BOOL:
			imp_need_add(c, n->dataBuf, count, 0);
			break;
		default:				/* fixed width */
			if (n->width > 0)
				imp_need_add(c, n->dataBuf, count, n->width);
			break;
	}
}

/*
 * The number of buffers the RecordBatch or DictionaryBatch table at `rb`
 * lists. The batch's buffers are numbered (imp_assign_buffers) before
 * imp_read_buffers runs, because its bound on each compressed buffer reads
 * those numbers, and since #2119 they depend on the batch: a view column's
 * variadic buffer count moves every buffer after it.
 */
static uint32
imp_batch_nbuffers(const uint8 *meta, uint32 metaLen, uint32 rb)
{
	uint32		pos = pgc_fb_field(meta, metaLen, rb, 2);	/* buffers */
	uint32		vec = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;
	uint32		n = vec ? fbr_u32(meta, metaLen, vec) : 0;

	if ((uint64) n * 16 > metaLen)
		IMPORT_CORRUPT("buffer count larger than the metadata");
	return n;
}

/*
 * imp_read_buffers
 *		Read the buffer (offset, length) pairs of the RecordBatch table at `rb`
 *		and check each against the body. When the batch says its body is
 *		compressed, decompress the buffers that the `nroots` field trees in
 *		`roots` read, `count` values each, into a new body and point the pairs
 *		at it. Returns the body the pairs index: `body` itself, or the new one,
 *		which the caller frees.
 *
 *		The uncompressed length is file-declared. It is refused when it is
 *		below -1 or above MaxAllocSize, when the compressed bytes could not
 *		produce it, or when it is more than its field can read of it (see
 *		imp_need_node), before anything is allocated; and the output must be
 *		exactly that long. A codec this build has no library for is refused
 *		with 0A000, naming it (#2117).
 */
static uint8 *
imp_read_buffers(const uint8 *meta, uint32 metaLen, uint32 rb, uint8 *body,
				 int64 bodyLength, ImpNode **roots, int nroots, int64 count,
				 int64 **bufOffOut, int64 **bufLenOut, uint32 *nbuffersOut)
{
	uint32		pos;
	uint32		buffersVec;
	uint32		nbuffers;
	int64	   *bufOff;
	int64	   *bufLen;
	int			b;
	uint32		comp;
	int			codec;
	int			method;
	ImpNeed		c;
	uint64		total = 0;
	uint8	   *out;
	int64		cur;

	pos = pgc_fb_field(meta, metaLen, rb, 2);	/* buffers */
	buffersVec = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;
	nbuffers = buffersVec ? fbr_u32(meta, metaLen, buffersVec) : 0;
	if ((uint64) nbuffers * 16 > metaLen)
		IMPORT_CORRUPT("buffer count larger than the metadata");
	bufOff = palloc(sizeof(int64) * Max(nbuffers, 1));
	bufLen = palloc(sizeof(int64) * Max(nbuffers, 1));
	for (b = 0; b < (int) nbuffers; b++)
	{
		uint32		base = buffersVec + 4 + (uint32) b * 16;

		bufOff[b] = fbr_i64(meta, metaLen, base);
		bufLen[b] = fbr_i64(meta, metaLen, base + 8);
		if (bufOff[b] < 0 || bufLen[b] < 0 ||
			(uint64) bufOff[b] + bufLen[b] > (uint64) bodyLength)
			IMPORT_CORRUPT("buffer out of range");
	}
	*bufOffOut = bufOff;
	*bufLenOut = bufLen;
	*nbuffersOut = nbuffers;

	pos = pgc_fb_field(meta, metaLen, rb, 3);	/* compression (BodyCompression) */
	if (pos == 0)
		return body;
	comp = pgc_fb_indirect(meta, metaLen, pos);
	pos = pgc_fb_field(meta, metaLen, comp, 0);	/* codec (i8), LZ4_FRAME by default */
	codec = pos ? (int) (int8) fbr_u8(meta, metaLen, pos) : ARROW_CODEC_LZ4_FRAME;
	pos = pgc_fb_field(meta, metaLen, comp, 1);	/* method (i8), BUFFER by default */
	method = pos ? (int) (int8) fbr_u8(meta, metaLen, pos) : 0;
	if (codec != ARROW_CODEC_LZ4_FRAME && codec != ARROW_CODEC_ZSTD)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: unknown body compression codec %d",
						codec)));
	if (method != 0)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: unknown body compression method %d",
						method)));
#ifndef PGC_HAVE_LZ4
	if (codec == ARROW_CODEC_LZ4_FRAME)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: this build of pgcolumnar cannot read an Arrow body compressed with LZ4_FRAME: it was built without lz4")));
#endif
#ifndef PGC_HAVE_ZSTD
	if (codec == ARROW_CODEC_ZSTD)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: this build of pgcolumnar cannot read an Arrow body compressed with ZSTD: it was built without zstd")));
#endif

	/*
	 * First pass: what each field reads of each buffer, then every read
	 * buffer's uncompressed length, checked against that, before the new body
	 * is allocated. Offsets buffers are decompressed here already, because a
	 * string's data and a list's elements are bounded by the last offset.
	 */
	c.body = body;
	c.bufOff = bufOff;
	c.bufLen = bufLen;
	c.nbuffers = (int) nbuffers;
	c.codec = codec;
	c.need = palloc(sizeof(int64) * Max(nbuffers, 1));
	c.checked = palloc0(sizeof(bool) * Max(nbuffers, 1));
	c.newLen = palloc0(sizeof(int64) * Max(nbuffers, 1));
	c.early = palloc0(sizeof(uint8 *) * Max(nbuffers, 1));
	for (b = 0; b < (int) nbuffers; b++)
		c.need[b] = -1;
	for (b = 0; b < nroots; b++)
		imp_need_node(&c, roots[b], count);
	for (b = 0; b < (int) nbuffers; b++)
	{
		if (c.need[b] < 0)
		{
			c.checked[b] = true;	/* no field reads it: not decompressed */
			c.newLen[b] = 0;
			continue;
		}
		total += ((uint64) imp_claim(&c, b) + 7) & ~(uint64) 7;
		if (total > (uint64) MaxAllocHugeSize)
			IMPORT_CORRUPT("the decompressed body is too large");
	}

	/* second pass: decompress, or copy, each read buffer into the new body */
	out = MemoryContextAllocHuge(CurrentMemoryContext, (Size) Max(total, 8));
	cur = 0;
	for (b = 0; b < (int) nbuffers; b++)
	{
		int64		len = c.newLen[b];

		if (len == 0)
			;					/* nothing to read */
		else if (c.early[b] != NULL)
		{
			memcpy(out + cur, c.early[b], (size_t) len);
			pfree(c.early[b]);
		}
		else
			imp_decompress(&c, b, out + cur);
		bufOff[b] = cur;
		bufLen[b] = len;
		cur += (len + 7) & ~(int64) 7;
	}
	pfree(c.need);
	pfree(c.checked);
	pfree(c.newLen);
	pfree(c.early);
	return out;
}

/* -> `found` with every dictionary-encoded node of id `id` in the tree appended,
 * value trees included: Arrow lets several fields share one dictionary */
static List *
imp_dict_nodes(ImpNode *n, int64 id, List *found)
{
	int			c;

	if (n->isDict)
	{
		if (n->dictId == id)
			found = lappend(found, n);
		return imp_dict_nodes(n->dictValues, id, found);
	}
	if (n->isRee)
		return imp_dict_nodes(n->reeValues, id, found);
	for (c = 0; c < n->nchildren; c++)
		found = imp_dict_nodes(&n->children[c], id, found);
	return found;
}

/*
 * imp_load_dictionary
 *		Decode the values of one DictionaryBatch into every field that uses
 *		its id. A delta appends to the dictionary, and anything else replaces
 *		it, as the IPC stream format allows (#2117). The values are decoded
 *		once, here, so each row's index is a lookup.
 */
static void
imp_load_dictionary(ImpNode *tops, int ncols, const uint8 *meta, uint32 metaLen,
					uint32 hdr, uint8 *body, int64 bodyLength, int64 *nsTrunc)
{
	uint32		pos;
	int64		id;
	bool		isDelta;
	uint32		rb;
	int64		length;
	int64	   *bufOff;
	int64	   *bufLen;
	uint32		nbuffers;
	uint8	   *dbody;
	List	   *found = NIL;
	ListCell   *lc;
	int			i;

	pos = pgc_fb_field(meta, metaLen, hdr, 0);	/* id (i64) */
	id = pos ? fbr_i64(meta, metaLen, pos) : 0;
	pos = pgc_fb_field(meta, metaLen, hdr, 2);	/* isDelta (bool) */
	isDelta = pos ? fbr_u8(meta, metaLen, pos) != 0 : false;
	pos = pgc_fb_field(meta, metaLen, hdr, 1);	/* data (RecordBatch) */
	if (pos == 0)
		IMPORT_CORRUPT("DictionaryBatch without data");
	rb = pgc_fb_indirect(meta, metaLen, pos);

	for (i = 0; i < ncols; i++)
		found = imp_dict_nodes(&tops[i], id, found);
	if (found == NIL)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("columnar: malformed Arrow IPC file: DictionaryBatch for dictionary id " INT64_FORMAT ", which no field of the schema uses",
						id)));

	pos = pgc_fb_field(meta, metaLen, rb, 0);	/* length */
	length = pos ? fbr_i64(meta, metaLen, pos) : 0;
	{
		ImpNode   **roots = palloc(sizeof(ImpNode *) * list_length(found));
		int			nr = 0;

		foreach(lc, found)
		{
			ImpNode    *vn = ((ImpNode *) lfirst(lc))->dictValues;
			ImpAssign	st;

			/* number the value tree's buffers for this batch (#2119), before
			 * imp_read_buffers bounds each buffer by what its field reads */
			imp_assign_init(&st, meta, metaLen, rb, imp_batch_nbuffers(meta, metaLen, rb));
			imp_assign_buffers(vn, &st);
			imp_assign_finish(&st);
			if ((int) imp_batch_nbuffers(meta, metaLen, rb) < st.buf)
				IMPORT_CORRUPT("too few buffers for the dictionary's type");
			roots[nr++] = vn;
		}
		dbody = imp_read_buffers(meta, metaLen, rb, body, bodyLength,
								 roots, nr, length, &bufOff, &bufLen, &nbuffers);
		pfree(roots);
	}

	foreach(lc, found)
	{
		ImpNode    *n = (ImpNode *) lfirst(lc);
		ImpNode    *vn = n->dictValues;
		int64		base;
		int64		k;
		MemoryContext old;

		/* its buffers were numbered before imp_read_buffers, above */
		imp_check_bounds(vn, dbody, bufOff, bufLen, (int) nbuffers, length);
		if (!isDelta)
		{
			MemoryContextReset(n->dictCtx);
			n->dictVals = NULL;
			n->dictNulls = NULL;
			n->dictN = 0;
		}
		if (length > (int64) (MaxAllocHugeSize / sizeof(Datum)) - n->dictN)
			IMPORT_CORRUPT("dictionary too large");
		base = n->dictN;
		old = MemoryContextSwitchTo(n->dictCtx);
		if (n->dictVals == NULL)
		{
			n->dictVals = MemoryContextAllocHuge(n->dictCtx, sizeof(Datum) * Max(length, 1));
			n->dictNulls = MemoryContextAllocHuge(n->dictCtx, sizeof(bool) * Max(length, 1));
		}
		else if (length > 0)
		{
			n->dictVals = repalloc_huge(n->dictVals, sizeof(Datum) * (base + length));
			n->dictNulls = repalloc_huge(n->dictNulls, sizeof(bool) * (base + length));
		}
		for (k = 0; k < length; k++)
		{
			CHECK_FOR_INTERRUPTS();
			n->dictVals[base + k] = imp_value_at(vn, dbody, bufOff, bufLen, k,
												 &n->dictNulls[base + k], nsTrunc);
		}
		MemoryContextSwitchTo(old);
		n->dictN = base + length;
	}
	if (dbody != body)
		pfree(dbody);
	pfree(bufOff);
	pfree(bufLen);
	list_free(found);
}

/*
 * Where import_arrow and read_arrow read an Arrow IPC file from (#2121): a
 * local file through its descriptor, or an object-store object read whole into
 * memory. `pos` is the offset of the next byte read.
 */
typedef struct ArrowSrc
{
	const char *path;
	int			fd;				/* a local file, or -1 */
	uint8	   *mem;			/* an object read into memory, or NULL */
	int64		len;			/* the size of the file or the object */
	int64		pos;
}			ArrowSrc;

/*
 * Read an object whole into memory (#2121). The stream format has no index to
 * read a range from, so the object is fetched in one piece. It is bounded
 * before anything is allocated: a palloc holds at most MaxAllocSize bytes,
 * which is also the most the local reader takes for one message or body. The
 * module raises on a failed open (no endpoint or credentials, an endpoint the
 * allow-list does not name, a 403 or a 404) and on a short read. Its handle is
 * not released at abort, so it is closed on every way out. A function-API
 * read passes no catalog config, as read_parquet does: the endpoint and the
 * credentials come from the server's environment.
 */
static uint8 *
arrow_slurp_remote(const char *url, int64 *outlen)
{
	const PgColumnarObjStoreApi *api = PgColumnarObjStoreGet();
	PgColumnarObjHandle *h;
	int64		len = 0;
	uint8	   *volatile buf = NULL;

	if (api == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: reading \"%s\" requires the object-store module",
						url),
				 errdetail("Object storage support is a separate library, "
						   "pgcolumnar_objstore, which is not installed."),
				 errhint("Install the pgcolumnar object-store package, or "
						 "use a local filesystem path.")));
	if (!api->handles_url(url))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: reading \"%s\" is not supported", url),
				 errdetail("The installed object-store module handles no "
						   "such URL scheme."),
				 errhint("Use a local filesystem path.")));

	h = api->open(url, PgColumnarObjStoreConfigFor(NULL, url), &len);
	PG_TRY();
	{
		if (len < 0 || len > (int64) MaxAllocSize)
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("columnar: Arrow object \"%s\" is " INT64_FORMAT " bytes, more than the %zu bytes an Arrow read from object storage takes",
							url, len, (size_t) MaxAllocSize),
					 errdetail("An Arrow file in object storage is read whole into memory."),
					 errhint("Copy the file to the server and read it from a local path.")));
		buf = (uint8 *) palloc(Max(len, 1));
		if (len > 0)
			api->read(h, 0, buf, (size_t) len);	/* a short read raises */
	}
	PG_CATCH();
	{
		api->close(h);
		PG_RE_THROW();
	}
	PG_END_TRY();
	api->close(h);
	*outlen = len;
	return (uint8 *) buf;
}

/*
 * Open `path` for reading: an object-store URL through the module, anything
 * else as a local regular file. The local open is race-free and refuses a FIFO
 * without a stat-before-open window (#644, #686). Both raise on failure.
 */
static void
arrow_src_open(ArrowSrc *src, const char *path)
{
	memset(src, 0, sizeof(*src));
	src->path = path;
	src->fd = -1;
	if (PgColumnarPathIsRemote(path))
		src->mem = arrow_slurp_remote(path, &src->len);
	else
	{
		off_t		sz = 0;

		src->fd = PgColumnarOpenLocalRegularFile(path, &sz);
		src->len = (int64) sz;
	}
}

static void
arrow_src_close(ArrowSrc *src)
{
	if (src->fd >= 0)
		CloseTransientFile(src->fd);
	if (src->mem != NULL)
		pfree(src->mem);
	src->fd = -1;
	src->mem = NULL;
}

/* read exactly n bytes; false at the end of the source */
static bool
arrow_src_read(ArrowSrc *src, void *buf, size_t n)
{
	if (src->fd >= 0)
	{
		if (!PgColumnarReadExact(src->fd, buf, n))
			return false;
	}
	else
	{
		if ((int64) n > src->len - src->pos)
			return false;
		memcpy(buf, src->mem + src->pos, n);
	}
	src->pos += (int64) n;
	return true;
}

static void
arrow_src_seek(ArrowSrc *src, int64 pos)
{
	if (src->fd >= 0 && lseek(src->fd, (off_t) pos, SEEK_SET) < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not seek in file \"%s\": %m", src->path)));
	src->pos = pos;
}

/* what each decoded row is handed to: an insert, or a tuplestore */
typedef void (*ArrowRowFn) (void *arg, Datum *values, bool *isnull);

/*
 * arrow_read_rows
 *		Decode every row of the Arrow IPC stream or file in `src` into the
 *		`ncols` columns `tops` describes, bound by position, and hand each row
 *		to `rowfn` in a per-row memory context. Returns the number of rows.
 *		import_arrow and read_arrow share it (#2121). `forTable` picks the
 *		wording of the column-count error.
 */
static int64
arrow_read_rows(ArrowSrc *src, ImpNode *tops, int ncols, char **colnames,
				bool forTable, ArrowRowFn rowfn, void *arg, int64 *nsTrunc)
{
	int			totalBuffers = 0;
	int64		streamPos;		/* bytes of the file read so far */
	int64		streamEnd;		/* where the stream ends: EOF, or an IPC file's footer */
	int64		fileSize = src->len;
	MemoryContext rowCtx;
	int64		total = 0;
	bool		sawSchema = false;
	Datum	   *values = palloc(sizeof(Datum) * Max(ncols, 1));
	bool	   *isnull = palloc(sizeof(bool) * Max(ncols, 1));
	int			i;

	/*
	 * The Arrow IPC file format (#1806) is the stream format wrapped in an
	 * 8-byte header ("ARROW1" and two padding bytes) and a trailer (the
	 * footer, its int32 length, and "ARROW1" again). Feather v2 is the same
	 * format. The footer only indexes the messages that the stream already
	 * holds, so read the stream between the header and the footer, and
	 * ignore the footer. A file without the magic is read as a bare stream.
	 */
	{
		char		head[8];

		if (fileSize >= 8 && arrow_src_read(src, head, 8) &&
			memcmp(head, ARROW_FILE_MAGIC, 6) == 0)
		{
			char		tail[10];
			int32		footerLen;

			if (fileSize < 8 + 10)
				IMPORT_CORRUPT("the file starts with ARROW1 but does not end with it");
			arrow_src_seek(src, fileSize - 10);
			if (!arrow_src_read(src, tail, 10) ||
				memcmp(tail + 4, ARROW_FILE_MAGIC, 6) != 0)
				IMPORT_CORRUPT("the file starts with ARROW1 but does not end with it");
			memcpy(&footerLen, tail, 4);
			if (footerLen < 0 || (int64) footerLen > (int64) fileSize - 8 - 10)
				ereport(ERROR,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("columnar: malformed Arrow IPC file: footer length %d is out of range",
								footerLen)));
			streamEnd = (int64) fileSize - 10 - footerLen;
			streamPos = 8;
		}
		else
		{
			streamEnd = (int64) fileSize;
			streamPos = 0;
		}
		arrow_src_seek(src, streamPos);
	}

	/*
	 * Per-row scratch context. Reconstructing a nested value (array/composite)
	 * allocates several objects per row; without resetting, a large file would
	 * accumulate O(rows) transient memory. Both consumers copy the row out
	 * (table_tuple_insert into the write state's own context, a tuplestore
	 * into its own), so the row context is safe to reset after each row.
	 */
	rowCtx = AllocSetContextCreate(CurrentMemoryContext,
								   "columnar import row",
								   ALLOCSET_DEFAULT_SIZES);

	for (;;)
	{
		uint32		first;
		uint32		metaLen;
		uint8	   *meta;
		int64		bodyLength;
		uint8	   *body = NULL;
		uint32		msg,
					hdr,
					pos;
		uint8		headerType;

		/* message framing: [0xFFFFFFFF] [metaLen] or [metaLen] (legacy) */
		if (streamPos >= streamEnd || !arrow_src_read(src, &first, 4))
			break;				/* clean EOF, or the start of an IPC file's footer */
		streamPos += 4;
		if (first == 0xFFFFFFFF)
		{
			if (!arrow_src_read(src, &metaLen, 4))
				IMPORT_CORRUPT("truncated continuation");
			streamPos += 4;
		}
		else
			metaLen = first;
		if (metaLen == 0)
			break;				/* end-of-stream marker */

		/*
		 * Check each length against the bytes left before allocating it
		 * (#1806): a length the file cannot hold would otherwise allocate up
		 * to 1 GB, or fail in palloc with an error that names no file.
		 */
		if ((int64) metaLen > streamEnd - streamPos)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: metadata length %u is larger than the " INT64_FORMAT " bytes left in the file",
							metaLen, Max(streamEnd - streamPos, 0))));
		meta = palloc(metaLen);
		if (!arrow_src_read(src, meta, metaLen))
			IMPORT_CORRUPT("truncated metadata");
		streamPos += metaLen;

		msg = pgc_fb_indirect(meta, metaLen, 0);
		pos = pgc_fb_field(meta, metaLen, msg, 1);	/* header_type (u8) */
		headerType = pos ? fbr_u8(meta, metaLen, pos) : 0;
		pos = pgc_fb_field(meta, metaLen, msg, 2);	/* header (offset) */
		hdr = pos ? pgc_fb_indirect(meta, metaLen, pos) : 0;
		pos = pgc_fb_field(meta, metaLen, msg, 3);	/* bodyLength (i64) */
		bodyLength = pos ? fbr_i64(meta, metaLen, pos) : 0;
		if (bodyLength < 0)
			IMPORT_CORRUPT("negative body length");
		if (bodyLength > streamEnd - streamPos)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("columnar: malformed Arrow IPC file: body length " INT64_FORMAT " is larger than the " INT64_FORMAT " bytes left in the file",
							bodyLength, Max(streamEnd - streamPos, 0))));

		if (bodyLength > 0)
		{
			body = palloc((Size) bodyLength);
			if (!arrow_src_read(src, body, (size_t) bodyLength))
				IMPORT_CORRUPT("truncated body");
			streamPos += bodyLength;
		}

		if (headerType == ARROW_MSG_Schema)
		{
			uint32		fieldsVecPos = hdr ? pgc_fb_field(meta, metaLen, hdr, 1) : 0;
			uint32		fieldsVec = fieldsVecPos ?
				pgc_fb_indirect(meta, metaLen, fieldsVecPos) : 0;
			uint32		nfields = fieldsVec ? fbr_u32(meta, metaLen, fieldsVec) : 0;

			if (sawSchema)
				IMPORT_CORRUPT("a second Schema message");

			/*
			 * Columns bind by position, so the counts must be equal: a file
			 * with more columns than the caller declared is refused, not cut
			 * short (#2121).
			 */
			if ((int) nfields != ncols)
				ereport(ERROR,
						(errcode(ERRCODE_DATATYPE_MISMATCH),
						 forTable ?
						 errmsg("Arrow file has %u columns, target table has %d",
								nfields, ncols) :
						 errmsg("Arrow file has %u columns, the column definition list has %d",
								nfields, ncols)));

			/*
			 * Take the carrier width and temporal unit from the file. Before this
			 * the Schema was only counted, so every temporal column was decoded as
			 * whatever the target type happened to be (#864, #865).
			 */
			for (i = 0; i < ncols; i++)
				imp_apply_field(&tops[i], meta, metaLen,
								pgc_fb_indirect(meta, metaLen,
												fieldsVec + 4 + (uint32) i * 4),
								colnames[i], src->path, 0);

			/*
			 * The buffers are numbered for each batch, from the file's schema:
			 * a dictionary-encoded field holds two buffers in a RecordBatch,
			 * whatever its value type holds (#2117), and a view column as
			 * many as the batch says (#2119).
			 */
			sawSchema = true;
		}
		else if (headerType == ARROW_MSG_RecordBatch)
		{
			int64		nrows;
			uint32		nbuffers;

			if (!sawSchema)
				IMPORT_CORRUPT("RecordBatch before Schema");
			if (!hdr)
				IMPORT_CORRUPT("missing RecordBatch header");

			pos = pgc_fb_field(meta, metaLen, hdr, 0);	/* length */
			nrows = pos ? fbr_i64(meta, metaLen, pos) : 0;

			/* read every buffer's (offset,length) once, decompressing a
			 * compressed body (#2117), then reconstruct each row's columns
			 * from the field tree (handles nested list/struct) */
			{
				int64	   *bufOff;
				int64	   *bufLen;
				int64		r;
				uint8	   *rbody;

				ImpNode   **roots = palloc(sizeof(ImpNode *) * Max(ncols, 1));

				for (i = 0; i < ncols; i++)
					roots[i] = &tops[i];
				/* number the buffers and field nodes for this batch (#2119),
				 * before imp_read_buffers bounds each buffer by what its
				 * field reads */
				{
					ImpAssign	st;

					imp_assign_init(&st, meta, metaLen, hdr, imp_batch_nbuffers(meta, metaLen, hdr));
					for (i = 0; i < ncols; i++)
						imp_assign_buffers(&tops[i], &st);
					imp_assign_finish(&st);
					totalBuffers = st.buf;
				}
				rbody = imp_read_buffers(meta, metaLen, hdr, body, bodyLength,
										 roots, ncols, nrows,
										 &bufOff, &bufLen, &nbuffers);
				pfree(roots);
				if (rbody != body)
				{
					if (body)
						pfree(body);
					body = rbody;
				}
				if ((int) nbuffers < totalBuffers)
					IMPORT_CORRUPT("too few buffers for the schema");

				/*
				 * Reject a batch whose row count or offsets overrun its buffers
				 * before reading any value from them (issue #214).
				 */
				for (i = 0; i < ncols; i++)
					imp_check_bounds(&tops[i], body, bufOff, bufLen,
									 (int) nbuffers, nrows);

				for (r = 0; r < nrows; r++)
				{
					MemoryContext oldCtx;

					CHECK_FOR_INTERRUPTS();
					oldCtx = MemoryContextSwitchTo(rowCtx);
					for (i = 0; i < ncols; i++)
						values[i] = imp_value_at(&tops[i], body, bufOff, bufLen,
												 r, &isnull[i], nsTrunc);
					rowfn(arg, values, isnull);
					MemoryContextSwitchTo(oldCtx);
					MemoryContextReset(rowCtx);
					total++;
				}
				pfree(bufOff);
				pfree(bufLen);
			}
		}
		else if (headerType == ARROW_MSG_DictionaryBatch)
		{
			if (!sawSchema)
				IMPORT_CORRUPT("DictionaryBatch before Schema");
			if (!hdr)
				IMPORT_CORRUPT("missing DictionaryBatch header");
			imp_load_dictionary(tops, ncols, meta, metaLen, hdr, body, bodyLength,
								nsTrunc);
		}
		/* any other message type is ignored */

		if (body)
			pfree(body);
		pfree(meta);
	}

	MemoryContextDelete(rowCtx);
	pfree(values);
	pfree(isnull);
	return total;
}

/* import_arrow's row consumer: one row of a COPY FROM into the target */
typedef struct ArrowInsertArg
{
	Relation	rel;
	TupleTableSlot *slot;
	PgColumnarImportState *ins; /* COPY FROM's INSERT path (#2364, #2367) */
	CommandId	cid;
	int		   *live;
	int			ncols;
	int64		stored;			/* rows written: a BEFORE trigger may skip one */
}			ArrowInsertArg;

static void
arrow_insert_row(void *arg, Datum *values, bool *isnull)
{
	ArrowInsertArg *ia = (ArrowInsertArg *) arg;
	TupleTableSlot *slot = ia->slot;
	int			natts = slot->tts_tupleDescriptor->natts;
	int			i;

	ExecClearTuple(slot);
	for (i = 0; i < natts; i++)
	{
		slot->tts_values[i] = (Datum) 0;
		slot->tts_isnull[i] = true;
	}
	for (i = 0; i < ia->ncols; i++)
	{
		slot->tts_values[ia->live[i]] = values[i];
		slot->tts_isnull[ia->live[i]] = isnull[i];
	}
	ExecStoreVirtualTuple(slot);

	/*
	 * What COPY FROM does with the row (#2364, #2367): the BEFORE ROW triggers,
	 * the stored generated columns and the constraints, then the write, the
	 * index entries (#153) and the AFTER ROW triggers and foreign key checks.
	 * table_tuple_insert alone does only the write.
	 */
	if (PgColumnarImportRow(ia->ins, ia->rel, slot, ia->cid))
		ia->stored++;
}

/*
 * Report the narrowing rather than refuse it. An import that changed the
 * data must not be indistinguishable from one that did not: truncation to
 * the microsecond can make rows that were distinct in the file EQUAL here,
 * so a later UNIQUE violation or a lost ORDER BY tie-break has its cause
 * stated where it was introduced instead of surfacing as a mystery.
 *
 * NOTICE, not WARNING or ERROR: nothing is malformed and nothing is
 * refused, and a bulk load must not die on the last row of a large file for
 * a conversion the caller may well have intended. Counted per VALUE, so a
 * nanosecond-TYPED file whose values all sit on microsecond boundaries --
 * which is what pandas produces from second- or millisecond-resolution data
 * -- says nothing at all.
 *
 * No denominator. nsTrunc counts VALUES and total counts ROWS, so "N of M"
 * divides one population by another: three nanosecond columns over four rows
 * printed "12 of 4 values", both numbers true and the sentence joining them
 * false. A correct denominator would need a second counter for temporal
 * values converted, and the count alone is what the reader acts on.
 */
static void
arrow_report_truncation(const char *funcname, int64 nsTrunc)
{
	if (nsTrunc > 0)
		ereport(NOTICE,
				(errmsg("%s: " INT64_FORMAT
						" values lost sub-microsecond precision", funcname, nsTrunc),
				 errdetail("PostgreSQL timestamps and times hold microseconds; this Arrow file declares nanoseconds."),
				 errhint("Import the raw nanoseconds into a bigint column if the extra digits are significant.")));
}

/*
 * pgcolumnar_import_arrow
 *		SQL: pgcolumnar.import_arrow(rel regclass, path text) -> bigint.
 *		Insert the rows of an Arrow IPC stream or file into a columnar table;
 *		returns the number of rows inserted. The path is a local file or an
 *		object-store URL (#2121).
 */
Datum
pgcolumnar_import_arrow(PG_FUNCTION_ARGS)
{
	Oid			relid;
	char	   *path;
	Relation	rel;
	TupleDesc	tupdesc;
	int			ncols;
	ImpNode    *tops;
	char	  **colnames;
	ArrowSrc	src;
	ArrowInsertArg ia;
	int64		total;
	int64		nsTrunc = 0;	/* values that lost sub-microsecond digits */
	int			i;
	int		   *live;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("relation and path must not be null")));
	if (!has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_read_server_files role to read a server file")));

	relid = PG_GETARG_OID(0);
	path = text_to_cstring(PG_GETARG_TEXT_PP(1));

	/*
	 * The lock before the checks (#2476). Taking it accepts what committed while
	 * it waited, so a REVOKE or a policy that commits during the wait is seen.
	 * table_open below takes it again.
	 */
	LockRelationOid(relid, RowExclusiveLock);

	/*
	 * INSERT on the target, before the file is opened (#559). The server-file
	 * role above governs reading a file; it says nothing about writing this
	 * relation, so without this a pg_read_server_files member could insert into
	 * any columnar table it cannot INSERT into.
	 */
	{
		AclResult	ac = pg_class_aclcheck(relid, GetUserId(), ACL_INSERT);

		if (ac != ACLCHECK_OK)
			aclcheck_error(ac, OBJECT_TABLE, get_rel_name(relid));
	}

	/* RLS after the ACL check, matching core's ordering (#563). */
	PgColumnarRequireNoRowSecurity(relid);

	/*
	 * An object-store URL is read through the object-store module (#2121),
	 * as the Parquet readers read one, and s3a:// and s3n:// as s3:// (#1930).
	 * import_arrow refused every URL before (#1886, #1918).
	 */
	path = (char *) PgColumnarS3Alias(path);

	/*
	 * A partitioned table has no storage of its own: refused as import_parquet
	 * refuses it, with a hint that names its partitions (#2352). It was called
	 * "not a columnar table".
	 */
	PgColumnarRefusePartitionedImport(relid);

	rel = table_open(relid, RowExclusiveLock);
	if (!PgColumnarIsColumnarRelation(relid))
	{
		table_close(rel, RowExclusiveLock);
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" is not a columnar table",
						RelationGetRelationName(rel))));
	}

	tupdesc = RelationGetDescr(rel);

	/*
	 * The live columns only: Arrow field i loads into attribute live[i], and a
	 * dropped attribute is stored as null, as import_parquet does (#2076).
	 */
	live = palloc(sizeof(int) * Max(tupdesc->natts, 1));
	ncols = 0;
	for (i = 0; i < tupdesc->natts; i++)
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			live[ncols++] = i;

	tops = palloc0(sizeof(ImpNode) * Max(ncols, 1));
	colnames = palloc(sizeof(char *) * Max(ncols, 1));
	for (i = 0; i < ncols; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, live[i]);
		bool		ok = true;

		imp_build_node(&tops[i], att->atttypid, att->atttypmod, &ok);
		if (!ok)
		{
			table_close(rel, RowExclusiveLock);
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" has type %s, which columnar.import_arrow does not support",
							NameStr(att->attname),
							format_type_be(att->atttypid))));
		}
		imp_set_colname(&tops[i], NameStr(att->attname));
		colnames[i] = NameStr(att->attname);
	}

	/* A local open raises on failure, and the RowExclusiveLock releases at abort. */
	arrow_src_open(&src, path);

	ia.rel = rel;
	ia.slot = table_slot_create(rel, NULL);
	ia.cid = GetCurrentCommandId(true);
	ia.live = live;
	ia.ncols = ncols;
	ia.stored = 0;
	ia.ins = PgColumnarImportBegin(rel);

	(void) arrow_read_rows(&src, tops, ncols, colnames, true,
						   arrow_insert_row, &ia, &nsTrunc);

	arrow_src_close(&src);
	PgColumnarImportEnd(ia.ins);

	/* the rows written, as COPY counts them: not those a BEFORE trigger skipped */
	total = ia.stored;

	ExecDropSingleTupleTableSlot(ia.slot);
	/*
	 * NoLock, not RowExclusiveLock: the lock has to outlive this function. A
	 * deferred constraint queued by the load is fired at commit, and the
	 * trigger machinery reopens the relation with NoLock on the assumption that
	 * whoever queued the event still holds one (#168). Dropping it here aborts
	 * an assert build in relation_open and is undefined on a non-assert one.
	 * The lock is released with the transaction, as it is for an ordinary
	 * INSERT.
	 */
	table_close(rel, NoLock);

	arrow_report_truncation("columnar.import_arrow", nsTrunc);

	PG_RETURN_INT64(total);
}

/* read_arrow's row consumer: the materialized result set */
typedef struct ArrowStoreArg
{
	Tuplestorestate *tupstore;
	TupleDesc	desc;
}			ArrowStoreArg;

static void
arrow_store_row(void *arg, Datum *values, bool *isnull)
{
	ArrowStoreArg *sa = (ArrowStoreArg *) arg;

	tuplestore_putvalues(sa->tupstore, sa->desc, values, isnull);
}

/*
 * pgcolumnar_read_arrow
 *		SQL: pgcolumnar.read_arrow(path text) -> setof record (#2121).
 *
 *		Read an Arrow IPC stream or file in place, without importing it. The
 *		caller supplies a column definition list, as for read_parquet:
 *
 *		  SELECT * FROM pgcolumnar.read_arrow('/data/f.arrow') AS t(id int, s text);
 *
 *		The declared columns bind to the file's columns by position, with the
 *		types import_arrow accepts, and their counts must be equal (42804),
 *		as for import_arrow. The path is a local file or an object-store URL.
 *		Gated by pg_read_server_files as read_parquet is; materialize-mode SRF.
 */
Datum
pgcolumnar_read_arrow(PG_FUNCTION_ARGS)
{
	char	   *path = text_to_cstring(PG_GETARG_TEXT_PP(0));
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	retdesc;
	MemoryContext oldContext;
	ImpNode    *tops;
	char	  **colnames;
	ArrowSrc	src;
	ArrowStoreArg sa;
	int64		nsTrunc = 0;
	int			ncols;
	int			i;

	if (!has_privs_of_role(GetUserId(), ROLE_PG_READ_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_read_server_files role to read a server file")));

	if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo) ||
		!(rsinfo->allowedModes & SFRM_Materialize))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("set-valued function called in context that cannot accept a set")));

	/* the caller's column definition list defines the output columns and types */
	if (get_call_result_type(fcinfo, NULL, &retdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("pgcolumnar.read_arrow requires a column definition list"),
				 errhint("Call it as SELECT * FROM pgcolumnar.read_arrow(path) AS t(col1 type1, ...).")));

	path = (char *) PgColumnarS3Alias(path);

	ncols = retdesc->natts;
	tops = palloc0(sizeof(ImpNode) * Max(ncols, 1));
	colnames = palloc(sizeof(char *) * Max(ncols, 1));
	for (i = 0; i < ncols; i++)
	{
		Form_pg_attribute att = TupleDescAttr(retdesc, i);
		bool		ok = true;

		imp_build_node(&tops[i], att->atttypid, att->atttypmod, &ok);
		if (!ok)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" has type %s, which pgcolumnar.read_arrow does not support",
							NameStr(att->attname),
							format_type_be(att->atttypid))));
		imp_set_colname(&tops[i], NameStr(att->attname));
		colnames[i] = NameStr(att->attname);
	}

	oldContext = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
	retdesc = CreateTupleDescCopy(retdesc);
	sa.tupstore = tuplestore_begin_heap(true, false, work_mem);
	sa.desc = retdesc;
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = sa.tupstore;
	rsinfo->setDesc = retdesc;
	MemoryContextSwitchTo(oldContext);

	arrow_src_open(&src, path);
	(void) arrow_read_rows(&src, tops, ncols, colnames, false,
						   arrow_store_row, &sa, &nsTrunc);
	arrow_src_close(&src);

	arrow_report_truncation("pgcolumnar.read_arrow", nsTrunc);

	PG_RETURN_NULL();
}
