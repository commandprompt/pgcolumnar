/*-------------------------------------------------------------------------
 *
 * pgcolumnar_parquet.c
 *		Parquet file export for pgColumnar (gap 27, piece 2).
 *
 *		pgcolumnar.export_parquet(rel regclass, path text, ...) writes a columnar
 *		table to a Parquet file. The writer is self-contained -- it emits the
 *		Thrift compact-protocol metadata and the data pages directly -- so there
 *		is no libparquet build or run-time dependency. Rows are read in physical
 *		order via the scalar reader; one row group is emitted per
 *		PARQUET_ROWGROUP_ROWS rows, with one DATA_PAGE per column chunk, after a
 *		DICTIONARY_PAGE when the chunk is dictionary-encoded.
 *
 *		Pages are compressed with the codec the caller names (#2116): none,
 *		snappy (in-tree, so every build has it, and the default), or gzip, zstd
 *		and lz4_raw where the build links the library. A chunk is
 *		dictionary-encoded (RLE_DICTIONARY) when that is smaller than PLAIN.
 *
 *		First-slice type mapping (matches pgcolumnar.export_arrow): int2/int4 ->
 *		INT32 (int2 tagged INT_16), int8 -> INT64, float4 -> FLOAT, float8 ->
 *		DOUBLE, bool -> BOOLEAN, text/varchar -> BYTE_ARRAY (UTF8), bytea ->
 *		BYTE_ARRAY. All columns are OPTIONAL; nulls are carried in definition
 *		levels. Little-endian hosts only.
 *
 * Independent MIT implementation built from the Apache Parquet format and
 * Thrift compact-protocol specifications and the public PostgreSQL API only.
 *
 *-------------------------------------------------------------------------
 */
#include "columnar.h"
#include "columnar_objstore.h"
#include "columnar_parquet_codec.h"
#include "columnar_parquet_format.h"
#include "columnar_sink.h"
#include "columnar_thrift.h"

/* isnan(), for the float statistics rules. PostgreSQL's own headers happen to
 * reach it on 15 through 18 and do not on 19, where the build fails outright. */
#include <math.h>

#include "fmgr.h"
#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/relation.h"
#include "access/table.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "common/int.h"
#include "lib/stringinfo.h"
#include "catalog/pg_authid_d.h"
#include "catalog/pg_foreign_server.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/value.h"
#include "parser/parse_func.h"
#include "utils/acl.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/array.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/typcache.h"
#include "utils/uuid.h"
#include "storage/lmgr.h"

PG_FUNCTION_INFO_V1(pgcolumnar_export_parquet);

#define PARQUET_ROWGROUP_ROWS 65536

/* PostgreSQL epoch (2000-01-01) to Unix epoch (1970-01-01) offsets */
#define PG_TO_UNIX_DAYS		((int64) (POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE))
#define PG_TO_UNIX_USECS	(PG_TO_UNIX_DAYS * USECS_PER_DAY)

typedef enum ParquetKind
{
	P_INT16,
	P_INT32,
	P_INT64,
	P_FLOAT,
	P_DOUBLE,
	P_BOOL,
	P_UTF8,
	P_BINARY,
	P_DATE,						/* date -> INT32 (days from Unix epoch) */
	P_TIME,						/* time -> INT64 TIME_MICROS */
	P_TIMESTAMP,				/* timestamp/tz -> INT64 TIMESTAMP(MICROS) */
	P_UUID,						/* uuid -> FIXED_LEN_BYTE_ARRAY(16) */
	P_DECIMAL					/* numeric(p,s) -> FIXED_LEN_BYTE_ARRAY(16) */
}			ParquetKind;

/* Parse a numeric value (via its text form) into a 128-bit unscaled integer at
 * the given scale. Returns false for NaN/Infinity, which a decimal cannot hold. */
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


/*
 * Per-row-group statistics for one leaf, i.e. what goes in ColumnMetaData's
 * Statistics (field 12). A reader skips a row group by proving its predicate
 * cannot hold anywhere in [min_value, max_value], so a wrong bound loses rows
 * silently -- the executor's recheck never sees a group that emitted nothing.
 * Everything here is therefore conservative:
 *
 *   * Bounds are written only for the fixed-width physical types whose defined
 *     sort order is the signed one we compare in: INT32, INT64, FLOAT and
 *     DOUBLE. BOOLEAN, BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY get null_count and
 *     nothing else. UTF8 sorts by unsigned bytes, which is not any PostgreSQL
 *     collation, and a bound in the wrong order is worse than no bound.
 *   * Values are accumulated in PHYSICAL space, inside write_leaf_value, from
 *     the same expression that writes the data page. Deriving them a second
 *     time is how a bound comes to disagree with the column by an epoch.
 *   * A value with no Parquet representation (date and timestamp infinity, a
 *     NaN in a DECIMAL column) never gets here: leaf_entry refuses the export
 *     (#2078), so it can neither reach a bound nor be counted as a null.
 *   * parquet.thrift's TYPE_ORDER rules for floats: NaN is never a bound,
 *     nan_count is always written, a column whose non-null values are all NaN
 *     gets no bounds at all, and a computed zero is written -0.0 as a minimum
 *     and +0.0 as a maximum.
 */
typedef struct PqStats
{
	bool		hasBounds;		/* a non-NaN value has been seen */
	int64		nulls;			/* nulls */
	int64		nans;			/* NaN values (float and double only) */
	int64		iMin;			/* INT32/INT64 bounds, held widened */
	int64		iMax;
	float8		fMin;			/* FLOAT/DOUBLE bounds, held widened */
	float8		fMax;
}			PqStats;

/*
 * A leaf column is one Parquet column chunk: a scalar column, an array's element,
 * or one field of a composite. Nesting is expressed through repetition and
 * definition levels (the Dremel model). For a plain scalar, max_rep is 0 and
 * max_def is 1, so the encoding is byte-identical to the flat writer.
 */
typedef struct PqLeaf
{
	const char *path[3];		/* schema path from the top column to the leaf */
	int			pathlen;
	ParquetKind kind;
	int			ptype;			/* Parquet physical type */
	int			convType;		/* ConvertedType, or -1 */
	int			tsAdjusted;		/* TIMESTAMP's isAdjustedToUTC (1 or 0), or -1 */
	int			typeLength;		/* FIXED_LEN_BYTE_ARRAY length, else 0 */
	int			precision;
	int			scale;
	bool		convertText;
	FmgrInfo	outFinfo;
	int			max_def;
	int			max_rep;
	StringInfoData defs;		/* one byte per level entry (definition level) */
	StringInfoData reps;		/* one byte per level entry (repetition level) */
	StringInfoData values;		/* PLAIN values, non-null only */
	StringInfoData boolbits;	/* 1 byte per non-null bool value */
	int64		nEntries;		/* level entries in the current row group */
	PqStats		st;				/* statistics for the current row group */
	PgcTextQueue pending;		/* this row's texts, made by pq_row_bytes */
}			PqLeaf;

/* how a top-level column shreds into leaves */
typedef enum
{
	TOP_SCALAR,
	TOP_LIST,					/* 1-D array -> LIST of one scalar element */
	TOP_STRUCT					/* composite -> group of scalar fields */
}			TopKind;

typedef struct TopColumn
{
	char	   *name;
	TopKind		tkind;
	int			firstLeaf;		/* index of the first leaf in leaves[] */
	int			nleaves;		/* 1 for scalar/list, #fields for struct */
	/* list element decode */
	Oid			elemtype;
	int16		elemlen;
	bool		elembyval;
	char		elemalign;
	/* struct */
	TupleDesc	structDesc;
	int		   *fieldLeaf;		/* [structDesc->natts] leaf index, -1 if dropped */
}			TopColumn;

typedef struct PqColMeta
{
	int64		dictPageOffset; /* the dictionary page, or 0 when there is none */
	int64		dataPageOffset;
	int64		totalSize;		/* page headers + bodies, as written */
	int64		uncompressedSize;	/* page headers + bodies before compression */
	int64		numValues;		/* rows */
	PqStats		st;				/* this group's statistics, taken at flush */
}			PqColMeta;

typedef struct PqRowGroup
{
	PqColMeta  *cols;
	int64		totalByteSize;
	int64		numRows;
}			PqRowGroup;

/*
 * Reset one leaf for the next row group. The statistics reset here rather than
 * per file: a bound left over from the previous group would describe rows that
 * are not in this one, and a file-wide bound on every chunk is a file that can
 * never be skipped.
 */
static void
pqstats_reset(PqStats *st)
{
	st->hasBounds = false;
	st->nulls = 0;
	st->nans = 0;
	st->iMin = st->iMax = 0;
	st->fMin = st->fMax = 0;
}

/* One non-null INT32/INT64 physical value, in physical space. */
static inline void
pqstats_int(PqStats *st, int64 v)
{
	if (!st->hasBounds)
	{
		st->iMin = st->iMax = v;
		st->hasBounds = true;
	}
	else
	{
		if (v < st->iMin)
			st->iMin = v;
		if (v > st->iMax)
			st->iMax = v;
	}
}

/*
 * One non-null FLOAT/DOUBLE value. A NaN is counted and discarded: parquet.thrift
 * requires that a bound, when present, be computed from non-NaN values only, so
 * that a reader may trust it for the non-NaN rows.
 */
static inline void
pqstats_float(PqStats *st, float8 v)
{
	if (isnan(v))
	{
		st->nans++;
		return;
	}
	if (!st->hasBounds)
	{
		st->fMin = st->fMax = v;
		st->hasBounds = true;
	}
	else
	{
		if (v < st->fMin)
			st->fMin = v;
		if (v > st->fMax)
			st->fMax = v;
	}
}

static void
pqleaf_reset(PqLeaf *c)
{
	resetStringInfo(&c->defs);
	resetStringInfo(&c->reps);
	resetStringInfo(&c->values);
	resetStringInfo(&c->boolbits);
	pqstats_reset(&c->st);
	c->nEntries = 0;
}

static ParquetKind
parquet_kind_for_type(Oid typid, int32 typmod, int *ptype, int *convType,
					  int *typeLength, int *precision, int *scale)
{
	*convType = -1;
	*typeLength = 0;
	*precision = 0;
	*scale = 0;
	switch (typid)
	{
		case INT2OID:
			*ptype = PQ_INT32;
			*convType = PQ_CT_INT_16;
			return P_INT16;
		case INT4OID:
			*ptype = PQ_INT32;
			return P_INT32;
		case INT8OID:
			*ptype = PQ_INT64;
			return P_INT64;
		case FLOAT4OID:
			*ptype = PQ_FLOAT;
			return P_FLOAT;
		case FLOAT8OID:
			*ptype = PQ_DOUBLE;
			return P_DOUBLE;
		case BOOLOID:
			*ptype = PQ_BOOLEAN;
			return P_BOOL;
		case TEXTOID:
		case VARCHAROID:
		case JSONOID:
		case JSONBOID:
			*ptype = PQ_BYTE_ARRAY;
			*convType = PQ_CT_UTF8;
			return P_UTF8;
		case BYTEAOID:
			*ptype = PQ_BYTE_ARRAY;
			return P_BINARY;
		case DATEOID:
			*ptype = PQ_INT32;
			*convType = PQ_CT_DATE;
			return P_DATE;
		case TIMEOID:
			*ptype = PQ_INT64;
			*convType = PQ_CT_TIME_MICROS;
			return P_TIME;
		case TIMESTAMPOID:
			/*
			 * A wall time with no zone: the TIMESTAMP logical type with
			 * isAdjustedToUTC=false, written in write_schema_leaf. NO converted
			 * type, because TIMESTAMP_MICROS means adjusted-to-UTC, and every
			 * other reader took this column for a UTC instant (#1706).
			 */
			*ptype = PQ_INT64;
			return P_TIMESTAMP;
		case TIMESTAMPTZOID:
			/* an instant: isAdjustedToUTC=true, and the legacy converted type
			 * that means the same, for readers older than logical types */
			*ptype = PQ_INT64;
			*convType = PQ_CT_TIMESTAMP_MICROS;
			return P_TIMESTAMP;
		case UUIDOID:
			*ptype = PQ_FIXED_LEN_BYTE_ARRAY;
			*typeLength = 16;
			return P_UUID;
		case NUMERICOID:
			/* numeric(p,s) with p<=38 and 0<=s<=p -> DECIMAL in a 16-byte
			 * FIXED_LEN_BYTE_ARRAY; otherwise fall back to text. */
			if (typmod >= (int32) VARHDRSZ)
			{
				int32		tmp = typmod - VARHDRSZ;
				int			p = (tmp >> 16) & 0xffff;
				int			s = tmp & 0xffff;

				if (p >= 1 && p <= 38 && s >= 0 && s <= p)
				{
					*ptype = PQ_FIXED_LEN_BYTE_ARRAY;
					*typeLength = 16;
					*convType = PQ_CT_DECIMAL;
					*precision = p;
					*scale = s;
					return P_DECIMAL;
				}
			}
			*ptype = PQ_BYTE_ARRAY;
			*convType = PQ_CT_UTF8;
			return P_UTF8;			/* text fallback */
		default:
			*ptype = -1;
			return P_INT32;
	}
}

/*
 * Refuse a value that has no Parquet representation (#2078). Parquet's DATE and
 * TIMESTAMP are plain day and microsecond counts with no infinity, and DECIMAL is
 * a scaled integer with no NaN. Writing such a value as a null lost it in silence,
 * and tier_partition then committed the move with the value gone from both the
 * database and the file. Writing PostgreSQL's own sentinel (INT32/INT64 extremes)
 * would give other readers a real, far-off date, so the export fails instead and
 * names the table column (path[0], also for an array element or a composite
 * field) and the value. On success *dec holds a DECIMAL value's unscaled integer.
 */
static void
leaf_check_representable(PqLeaf *c, Datum d, __int128 *dec)
{
	switch (c->kind)
	{
		case P_DATE:
			if (DATE_NOT_FINITE(DatumGetDateADT(d)))
				ereport(ERROR,
						(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
						 errmsg("columnar: a value in column \"%s\" is %s, which a Parquet date cannot represent",
								c->path[0],
								DATE_IS_NOBEGIN(DatumGetDateADT(d)) ? "-infinity" : "infinity"),
						 errdetail("Parquet stores a date as a count of days since 1970-01-01, with no infinity."),
						 errhint("Replace the value before the export, for example with NULL or a far-off date.")));
			break;
		case P_TIMESTAMP:
			if (TIMESTAMP_NOT_FINITE(DatumGetTimestamp(d)))
				ereport(ERROR,
						(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
						 errmsg("columnar: a value in column \"%s\" is %s, which a Parquet timestamp cannot represent",
								c->path[0],
								TIMESTAMP_IS_NOBEGIN(DatumGetTimestamp(d)) ? "-infinity" : "infinity"),
						 errdetail("Parquet stores a timestamp as a count of microseconds since 1970-01-01, with no infinity."),
						 errhint("Replace the value before the export, for example with NULL or a far-off timestamp.")));
			break;
		case P_DECIMAL:
			if (!numeric_to_int128(d, c->scale, dec))
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("columnar: a value in column \"%s\" is %s, which a Parquet decimal cannot represent",
								c->path[0],
								DatumGetCString(DirectFunctionCall1(numeric_out, d))),
						 errdetail("A numeric(%d,%d) column is written as a Parquet DECIMAL, which has no NaN or infinity.",
								   c->precision, c->scale),
						 errhint("Replace the value before the export, or declare the column as unconstrained numeric, which is written as text.")));
			break;
		default:
			break;
	}
}

/* append one PLAIN value to a leaf's value buffer */
static void
write_leaf_value(PqLeaf *c, Datum d, __int128 dec)
{
	switch (c->kind)
	{
		case P_INT16:
			{
				int32		v = (int32) DatumGetInt16(d);

				appendBinaryStringInfo(&c->values, (char *) &v, 4);
				pqstats_int(&c->st, v);
				break;
			}
		case P_INT32:
			{
				int32		v = DatumGetInt32(d);

				appendBinaryStringInfo(&c->values, (char *) &v, 4);
				pqstats_int(&c->st, v);
				break;
			}
		case P_INT64:
			{
				int64		v = DatumGetInt64(d);

				appendBinaryStringInfo(&c->values, (char *) &v, 8);
				pqstats_int(&c->st, v);
				break;
			}
		case P_FLOAT:
			{
				float4		v = DatumGetFloat4(d);

				appendBinaryStringInfo(&c->values, (char *) &v, 4);
				pqstats_float(&c->st, (float8) v);
				break;
			}
		case P_DOUBLE:
			{
				float8		v = DatumGetFloat8(d);

				appendBinaryStringInfo(&c->values, (char *) &v, 8);
				pqstats_float(&c->st, v);
				break;
			}
		case P_DATE:
			{
				int32		v = (int32) (DatumGetDateADT(d) + PG_TO_UNIX_DAYS);

				appendBinaryStringInfo(&c->values, (char *) &v, 4);
				pqstats_int(&c->st, v);
				break;
			}
		case P_TIME:
			{
				int64		v = (int64) DatumGetTimeADT(d);

				appendBinaryStringInfo(&c->values, (char *) &v, 8);
				pqstats_int(&c->st, v);
				break;
			}
		case P_TIMESTAMP:
			{
				int64		v;

				/*
				 * A finite timestamp after 294247-01-10 04:00:54.775807 does not
				 * fit in int64 microseconds since 1970-01-01. Refuse it rather
				 * than write a wrapped value (#2160). path[0] is the table
				 * column, also for an array element or a composite field.
				 */
				if (pg_add_s64_overflow((int64) DatumGetTimestamp(d),
										PG_TO_UNIX_USECS, &v))
					ereport(ERROR,
							(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
							 errmsg("columnar: a value in column \"%s\" is out of range for a Parquet timestamp",
									c->path[0]),
							 errdetail("Parquet stores a timestamp as 64-bit microseconds since 1970-01-01, so its last value is 294247-01-10 04:00:54.775807.")));

				appendBinaryStringInfo(&c->values, (char *) &v, 8);
				pqstats_int(&c->st, v);
				break;
			}
		case P_UUID:
			appendBinaryStringInfo(&c->values,
								   (char *) DatumGetUUIDP(d)->data, UUID_LEN);
			break;
		case P_DECIMAL:
			{
				/* big-endian two's complement, 16 bytes */
				char		be[16];
				char	   *le = (char *) &dec;
				int			j;

				for (j = 0; j < 16; j++)
					be[j] = le[15 - j];
				appendBinaryStringInfo(&c->values, be, 16);
				break;
			}
		case P_BOOL:
			appendStringInfoChar(&c->boolbits, DatumGetBool(d) ? 1 : 0);
			break;
		case P_UTF8:
		case P_BINARY:
			if (c->convertText)
			{
				/*
				 * numeric/jsonb fallback: canonical text via output function,
				 * or the text pq_row_bytes already made for this row
				 */
				int			plen = 0;
				char	   *str = PgcTextQueuePop(&c->pending, d, &plen);
				int32		len = plen;

				if (str == NULL)
				{
					str = OutputFunctionCall(&c->outFinfo, d);
					len = (int32) strlen(str);
				}

				appendBinaryStringInfo(&c->values, (char *) &len, 4);
				if (len > 0)
					appendBinaryStringInfo(&c->values, str, len);
				pfree(str);
			}
			else
			{
				struct varlena *v = PG_DETOAST_DATUM_PACKED(d);
				int32		len = VARSIZE_ANY_EXHDR(v);

				appendBinaryStringInfo(&c->values, (char *) &len, 4);
				if (len > 0)
					appendBinaryStringInfo(&c->values, VARDATA_ANY(v), len);
			}
			break;
	}
}

/*
 * Append one Dremel entry to a leaf: its definition and repetition levels, and
 * the PLAIN value when present. A present value with no Parquet representation
 * fails the export before anything is appended (#2078).
 */
static void
leaf_entry(PqLeaf *c, int def, int rep, bool hasValue, Datum d)
{
	__int128	dec = 0;

	if (hasValue)
		leaf_check_representable(c, d, &dec);
	appendStringInfoChar(&c->defs, (char) def);
	if (c->max_rep > 0)
		appendStringInfoChar(&c->reps, (char) rep);
	c->nEntries++;
	if (hasValue)
		write_leaf_value(c, d, dec);
	else
		c->st.nulls++;
}

/* shred one top-level column value for a row into its leaf/leaves */
static void
shred_top(TopColumn *tc, PqLeaf *leaves, Datum d, bool isnull)
{
	switch (tc->tkind)
	{
		case TOP_SCALAR:
			leaf_entry(&leaves[tc->firstLeaf], isnull ? 0 : 1, 0, !isnull, d);
			break;
		case TOP_LIST:
			{
				PqLeaf	   *leaf = &leaves[tc->firstLeaf];

				if (isnull)
					leaf_entry(leaf, 0, 0, false, (Datum) 0);
				else
				{
					ArrayType  *arr = DatumGetArrayTypeP(d);
					Datum	   *elems;
					bool	   *enulls;
					int			n;
					int			k;

					if (ARR_NDIM(arr) > 1)
						ereport(ERROR,
								(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
								 errmsg("columnar.export_parquet does not support multi-dimensional arrays")));
					deconstruct_array(arr, tc->elemtype, tc->elemlen,
									  tc->elembyval, tc->elemalign, &elems, &enulls, &n);
					if (n == 0)
						leaf_entry(leaf, 1, 0, false, (Datum) 0);	/* empty list */
					else
						for (k = 0; k < n; k++)
							leaf_entry(leaf, enulls[k] ? 2 : 3, k == 0 ? 0 : 1,
									   !enulls[k], elems[k]);
				}
				break;
			}
		case TOP_STRUCT:
			{
				Datum	   *fv = NULL;
				bool	   *fn = NULL;
				int			a;

				if (!isnull)
				{
					HeapTupleHeader th = DatumGetHeapTupleHeader(d);
					HeapTupleData tmp;

					fv = palloc(sizeof(Datum) * tc->structDesc->natts);
					fn = palloc(sizeof(bool) * tc->structDesc->natts);
					tmp.t_len = HeapTupleHeaderGetDatumLength(th);
					ItemPointerSetInvalid(&tmp.t_self);
					tmp.t_tableOid = InvalidOid;
					tmp.t_data = th;
					heap_deform_tuple(&tmp, tc->structDesc, fv, fn);
				}
				for (a = 0; a < tc->structDesc->natts; a++)
				{
					int			li = tc->fieldLeaf[a];

					if (li < 0)
						continue;	/* dropped field */
					if (isnull)
						leaf_entry(&leaves[li], 0, 0, false, (Datum) 0);
					else if (fn[a])
						leaf_entry(&leaves[li], 1, 0, false, (Datum) 0);
					else
						leaf_entry(&leaves[li], 2, 0, true, fv[a]);
				}
				break;
			}
	}
}


/*
 * Build an RLE/bit-packed hybrid level section (one bit-packed run at the given
 * bit width), prefixed with its int32 LE byte length (DataPage v1 convention).
 * With bit width 1 this is byte-identical to the flat writer's def levels.
 */
static void
build_rle_levels(StringInfo out, const uint8 *levels, int64 n, int bit_width)
{
	StringInfoData h;
	int64		ngroups = (n + 7) / 8;
	int64		nbytes = ngroups * bit_width;
	uint8	   *packed = palloc0(Max(nbytes, 1));
	int64		i;
	int32		len;

	initStringInfo(&h);
	PgColumnarThriftPutVarint(&h, (uint64) ((ngroups << 1) | 1));	/* one bit-packed run */
	for (i = 0; i < n; i++)
	{
		uint32		v = levels[i];
		int			b;

		for (b = 0; b < bit_width; b++)
			if (v & (1u << b))
			{
				int64		abs = i * bit_width + b;

				packed[abs >> 3] |= (1 << (abs & 7));
			}
	}
	appendBinaryStringInfo(&h, (char *) packed, nbytes);
	len = h.len;
	appendBinaryStringInfo(out, (char *) &len, 4);
	appendBinaryStringInfo(out, h.data, h.len);
	pfree(packed);
	pfree(h.data);
}

/* assemble the PLAIN values buffer for a leaf (from its accumulators) */
static void
build_values(StringInfo out, PqLeaf *c)
{
	if (c->kind == P_BOOL)
	{
		int64		n = c->boolbits.len;
		int64		nbytes = (n + 7) / 8;
		char	   *bits = palloc0(nbytes);
		int64		i;

		for (i = 0; i < n; i++)
			if (c->boolbits.data[i])
				bits[i >> 3] |= (1 << (i & 7));
		appendBinaryStringInfo(out, bits, nbytes);
		pfree(bits);
	}
	else
		appendBinaryStringInfo(out, c->values.data, c->values.len);
}

/*
 * Build a data page body for a leaf: [rep levels][def levels][values], the
 * values PLAIN, or the dictionary indices when d is not NULL.
 */
struct PqDict;
static void build_dict_indices(StringInfo out, const struct PqDict *d);

static void
build_leaf_body(StringInfo body, PqLeaf *c, const struct PqDict *d)
{
	if (c->max_rep > 0)
		build_rle_levels(body, (const uint8 *) c->reps.data, c->nEntries,
						 pq_bits_for(c->max_rep));
	build_rle_levels(body, (const uint8 *) c->defs.data, c->nEntries,
					 pq_bits_for(c->max_def));
	if (d != NULL)
		build_dict_indices(body, d);
	else
		build_values(body, c);
}

/*
 * Write a DATA_PAGE PageHeader (Thrift) for a page whose body is usize bytes
 * before compression and csize as written, its values in `encoding`.
 */
static void
write_page_header(StringInfo out, int64 nrows, int32 usize, int32 csize, int encoding)
{
	int16		last = 0;
	int16		dlast = 0;

	/* PageHeader */
	PgColumnarThriftPutI32Field(out, &last, 1, PQ_PAGE_DATA);	/* type */
	PgColumnarThriftPutI32Field(out, &last, 2, usize);	/* uncompressed_page_size */
	PgColumnarThriftPutI32Field(out, &last, 3, csize);	/* compressed_page_size */
	/* field 5: data_page_header (struct) */
	PgColumnarThriftPutField(out, &last, 5, TC_STRUCT);
	PgColumnarThriftPutI32Field(out, &dlast, 1, (int32) nrows); /* num_values */
	PgColumnarThriftPutI32Field(out, &dlast, 2, encoding);		/* encoding */
	PgColumnarThriftPutI32Field(out, &dlast, 3, PQ_ENC_RLE);	/* def level encoding */
	PgColumnarThriftPutI32Field(out, &dlast, 4, PQ_ENC_RLE);	/* rep level encoding */
	PgColumnarThriftPutStop(out);								/* end data_page_header */
	PgColumnarThriftPutStop(out);								/* end PageHeader */
}

/*
 * Write a DICTIONARY_PAGE PageHeader for ndict PLAIN values, usize bytes before
 * compression and csize as written.
 */
static void
write_dict_page_header(StringInfo out, int32 ndict, int32 usize, int32 csize)
{
	int16		last = 0;
	int16		dlast = 0;

	PgColumnarThriftPutI32Field(out, &last, 1, PQ_PAGE_DICTIONARY);	/* type */
	PgColumnarThriftPutI32Field(out, &last, 2, usize);	/* uncompressed_page_size */
	PgColumnarThriftPutI32Field(out, &last, 3, csize);	/* compressed_page_size */
	/* field 7: dictionary_page_header (struct) */
	PgColumnarThriftPutField(out, &last, 7, TC_STRUCT);
	PgColumnarThriftPutI32Field(out, &dlast, 1, ndict);			/* num_values */
	PgColumnarThriftPutI32Field(out, &dlast, 2, PQ_ENC_PLAIN);	/* encoding */
	PgColumnarThriftPutStop(out);								/* end dictionary_page_header */
	PgColumnarThriftPutStop(out);								/* end PageHeader */
}

/* ---- FileMetaData footer ---- */
static void
write_schema_element_root(StringInfo b, int ncols)
{
	int16		last = 0;

	PgColumnarThriftPutStringField(b, &last, 4, "schema", 6);	/* name */
	PgColumnarThriftPutI32Field(b, &last, 5, ncols);			/* num_children */
	PgColumnarThriftPutStop(b);
}

/* one leaf SchemaElement (a primitive) */
static void
write_schema_leaf(StringInfo b, const char *name, PqLeaf *leaf, int repetition)
{
	int16		last = 0;

	PgColumnarThriftPutI32Field(b, &last, 1, leaf->ptype);	/* type */
	if (leaf->ptype == PQ_FIXED_LEN_BYTE_ARRAY)
		PgColumnarThriftPutI32Field(b, &last, 2, leaf->typeLength);
	PgColumnarThriftPutI32Field(b, &last, 3, repetition);
	PgColumnarThriftPutStringField(b, &last, 4, name, (int) strlen(name));
	if (leaf->convType >= 0)
		PgColumnarThriftPutI32Field(b, &last, 6, leaf->convType);
	if (leaf->convType == PQ_CT_DECIMAL)
	{
		PgColumnarThriftPutI32Field(b, &last, 7, leaf->scale);
		PgColumnarThriftPutI32Field(b, &last, 8, leaf->precision);
	}
	if (leaf->tsAdjusted >= 0)
	{
		/*
		 * logicalType (10): LogicalType union, member TIMESTAMP (8):
		 * TimestampType { 1: isAdjustedToUTC, 2: unit TimeUnit { 2: MICROS {} } }.
		 * A bool's value is its compact-protocol field type, so it has no body.
		 */
		int16		lt = 0,
					ts = 0,
					unit = 0;

		PgColumnarThriftPutField(b, &last, 10, TC_STRUCT);
		PgColumnarThriftPutField(b, &lt, PQ_LT_TIMESTAMP, TC_STRUCT);
		PgColumnarThriftPutField(b, &ts, 1, leaf->tsAdjusted ? TC_BOOL_TRUE : TC_BOOL_FALSE);
		PgColumnarThriftPutField(b, &ts, 2, TC_STRUCT);
		PgColumnarThriftPutField(b, &unit, PQ_TUNIT_MICROS, TC_STRUCT);
		PgColumnarThriftPutStop(b);		/* MicroSeconds {} */
		PgColumnarThriftPutStop(b);		/* TimeUnit */
		PgColumnarThriftPutStop(b);		/* TimestampType */
		PgColumnarThriftPutStop(b);		/* LogicalType */
	}
	PgColumnarThriftPutStop(b);
}

/* one group SchemaElement (no physical type; has num_children) */
static void
write_schema_group(StringInfo b, const char *name, int repetition,
				   int num_children, int convType)
{
	int16		last = 0;

	PgColumnarThriftPutI32Field(b, &last, 3, repetition);
	PgColumnarThriftPutStringField(b, &last, 4, name, (int) strlen(name));
	PgColumnarThriftPutI32Field(b, &last, 5, num_children);
	if (convType >= 0)
		PgColumnarThriftPutI32Field(b, &last, 6, convType);
	PgColumnarThriftPutStop(b);
}

/* number of SchemaElements a top column contributes (excluding the root) */
static int
schema_count_for_top(TopColumn *tc)
{
	switch (tc->tkind)
	{
		case TOP_LIST:
			return 3;			/* group(LIST), group(list), element */
		case TOP_STRUCT:
			return 1 + tc->nleaves;
		default:
			return 1;
	}
}

/* emit a top column's schema subtree (pre-order) */
static void
write_top_schema(StringInfo b, TopColumn *tc, PqLeaf *leaves)
{
	switch (tc->tkind)
	{
		case TOP_SCALAR:
			write_schema_leaf(b, tc->name, &leaves[tc->firstLeaf], 1);
			break;
		case TOP_LIST:
			write_schema_group(b, tc->name, 1, 1, 3 /* LIST */);
			write_schema_group(b, "list", 2 /* REPEATED */, 1, -1);
			write_schema_leaf(b, "element", &leaves[tc->firstLeaf], 1);
			break;
		case TOP_STRUCT:
			{
				int			a;

				write_schema_group(b, tc->name, 1, tc->nleaves, -1);
				for (a = 0; a < tc->structDesc->natts; a++)
				{
					int			li = tc->fieldLeaf[a];

					if (li < 0)
						continue;
					write_schema_leaf(b,
									  NameStr(TupleDescAttr(tc->structDesc, a)->attname),
									  &leaves[li], 1);
				}
				break;
			}
	}
}

/*
 * Write ColumnMetaData's Statistics (field 12) for one column chunk.
 *
 * null_count is written for every chunk, including where it is zero:
 * parquet.thrift says a reader MUST NOT assume null_count == 0 when the field is
 * absent, so omitting it on a column with no nulls tells the reader less than
 * writing a zero does.
 *
 * Bounds go in min_value (6) and max_value (5), PLAIN-encoded at the physical
 * width. The deprecated min (2) and max (1) are not written: they are defined by
 * signed comparison alone, and a current reader that has column_orders prefers
 * the new pair anyway.
 */
static void
write_statistics(StringInfo b, PqLeaf *c, PqColMeta *m)
{
	int16		slast = 0;
	bool		isFloat = (c->ptype == PQ_FLOAT || c->ptype == PQ_DOUBLE);
	bool		ordered = (c->ptype == PQ_INT32 || c->ptype == PQ_INT64 || isFloat);
	bool		wide = (c->ptype == PQ_INT64 || c->ptype == PQ_DOUBLE);

	PgColumnarThriftPutI64Field(b, &slast, 3, m->st.nulls);		/* null_count */

	if (ordered && m->st.hasBounds)
	{
		char		lo[8];
		char		hi[8];
		int			n = wide ? 8 : 4;

		if (isFloat)
		{
			/*
			 * parquet.thrift, TYPE_ORDER: a computed maximum of either zero is
			 * written +0.0, and a computed minimum of either zero is written
			 * -0.0. C's comparison treats -0.0 == 0.0, so which zero the
			 * accumulator kept is not decided by the data; normalising here
			 * makes it not matter.
			 */
			float8		fmin = (m->st.fMin == 0.0) ? -0.0 : m->st.fMin;
			float8		fmax = (m->st.fMax == 0.0) ? 0.0 : m->st.fMax;

			if (wide)
			{
				memcpy(lo, &fmin, 8);
				memcpy(hi, &fmax, 8);
			}
			else
			{
				float4		f4lo = (float4) fmin;
				float4		f4hi = (float4) fmax;

				memcpy(lo, &f4lo, 4);
				memcpy(hi, &f4hi, 4);
			}
		}
		else if (wide)
		{
			int64		i64lo = m->st.iMin;
			int64		i64hi = m->st.iMax;

			memcpy(lo, &i64lo, 8);
			memcpy(hi, &i64hi, 8);
		}
		else
		{
			int32		i32lo = (int32) m->st.iMin;
			int32		i32hi = (int32) m->st.iMax;

			memcpy(lo, &i32lo, 4);
			memcpy(hi, &i32hi, 4);
		}

		PgColumnarThriftPutStringField(b, &slast, 5, hi, n);	/* max_value */
		PgColumnarThriftPutStringField(b, &slast, 6, lo, n);	/* min_value */
	}

	/*
	 * nan_count must be set for the floating point types even when it is zero:
	 * absent, a reader must assume NaNs may be present, which is the assumption
	 * the bounds above are written to remove.
	 */
	if (isFloat)
		PgColumnarThriftPutI64Field(b, &slast, 9, m->st.nans);

	PgColumnarThriftPutStop(b);									/* end Statistics */
}

/*
 * One column chunk for a leaf (path_in_schema is the full leaf path). codec is
 * the chunk's CompressionCodec, which every page of the chunk was written with.
 */
static void
write_column_chunk(StringInfo b, PqLeaf *c, PqColMeta *m, int codec)
{
	int16		last = 0;
	int16		mlast = 0;
	int			p;
	bool		dict = (m->dictPageOffset > 0);

	/* file_offset: where the chunk starts, its dictionary page when it has one */
	PgColumnarThriftPutI64Field(b, &last, 2, dict ? m->dictPageOffset : m->dataPageOffset);
	PgColumnarThriftPutField(b, &last, 3, TC_STRUCT);				/* meta_data */
	PgColumnarThriftPutI32Field(b, &mlast, 1, c->ptype);			/* type */
	/* encodings: PLAIN (the values, or the dictionary), RLE (the levels), and
	 * RLE_DICTIONARY (the data page's indices) when dictionary-encoded */
	PgColumnarThriftPutField(b, &mlast, 2, TC_LIST);
	PgColumnarThriftPutListHeader(b, dict ? 3 : 2, TC_I32);
	PgColumnarThriftPutZigzag32(b, PQ_ENC_PLAIN);
	PgColumnarThriftPutZigzag32(b, PQ_ENC_RLE);
	if (dict)
		PgColumnarThriftPutZigzag32(b, PQ_ENC_RLE_DICTIONARY);
	PgColumnarThriftPutField(b, &mlast, 3, TC_LIST);				/* path_in_schema */
	PgColumnarThriftPutListHeader(b, c->pathlen, TC_BINARY);
	for (p = 0; p < c->pathlen; p++)
	{
		PgColumnarThriftPutVarint(b, (uint64) strlen(c->path[p]));
		appendBinaryStringInfo(b, c->path[p], strlen(c->path[p]));
	}
	PgColumnarThriftPutI32Field(b, &mlast, 4, codec);				/* codec */
	PgColumnarThriftPutI64Field(b, &mlast, 5, m->numValues);		/* num_values */
	PgColumnarThriftPutI64Field(b, &mlast, 6, m->uncompressedSize); /* total_uncompressed_size */
	PgColumnarThriftPutI64Field(b, &mlast, 7, m->totalSize);		/* total_compressed_size */
	PgColumnarThriftPutI64Field(b, &mlast, 9, m->dataPageOffset);	/* data_page_offset */
	if (dict)
		PgColumnarThriftPutI64Field(b, &mlast, 11, m->dictPageOffset);	/* dictionary_page_offset */
	PgColumnarThriftPutField(b, &mlast, 12, TC_STRUCT);				/* statistics */
	write_statistics(b, c, m);
	PgColumnarThriftPutStop(b);										/* end ColumnMetaData */
	PgColumnarThriftPutStop(b);										/* end ColumnChunk */
}

static void
write_row_group(StringInfo b, PqLeaf *leaves, int nleaves, PqRowGroup *rg, int codec)
{
	int16		last = 0;
	int			i;

	PgColumnarThriftPutField(b, &last, 1, TC_LIST);					/* columns */
	PgColumnarThriftPutListHeader(b, nleaves, TC_STRUCT);
	for (i = 0; i < nleaves; i++)
		write_column_chunk(b, &leaves[i], &rg->cols[i], codec);
	PgColumnarThriftPutI64Field(b, &last, 2, rg->totalByteSize);
	PgColumnarThriftPutI64Field(b, &last, 3, rg->numRows);
	PgColumnarThriftPutStop(b);
}

/* initialize a scalar leaf for a given type; *ok=false if unsupported */
static void
build_leaf_scalar(PqLeaf *leaf, Oid typid, int32 typmod,
				  int max_def, int max_rep, bool *ok)
{
	int			ptype,
				convType,
				typeLength,
				precision,
				scale;
	ParquetKind kind = parquet_kind_for_type(typid, typmod, &ptype, &convType,
											 &typeLength, &precision, &scale);

	if (ptype < 0)
	{
		*ok = false;
		return;
	}
	leaf->kind = kind;
	leaf->ptype = ptype;
	leaf->convType = convType;
	leaf->tsAdjusted = (kind == P_TIMESTAMP) ? (typid == TIMESTAMPTZOID) : -1;
	leaf->typeLength = typeLength;
	leaf->precision = precision;
	leaf->scale = scale;
	leaf->max_def = max_def;
	leaf->max_rep = max_rep;
	leaf->convertText = (kind == P_UTF8 &&
						 (typid == NUMERICOID || typid == JSONBOID));
	if (leaf->convertText)
	{
		Oid			outfunc;
		bool		isvarlena;

		getTypeOutputInfo(typid, &outfunc, &isvarlena);
		fmgr_info(outfunc, &leaf->outFinfo);
	}
	initStringInfo(&leaf->defs);
	initStringInfo(&leaf->reps);
	initStringInfo(&leaf->values);
	initStringInfo(&leaf->boolbits);
}

/* number of leaves a top column of this type contributes */
static int
count_leaves_for(Oid typid, int32 typmod)
{
	if (OidIsValid(get_element_type(typid)))
		return 1;
	if (get_typtype(typid) == TYPTYPE_COMPOSITE)
	{
		TupleDesc	td = lookup_rowtype_tupdesc(typid, typmod);
		int			a,
					live = 0;

		for (a = 0; a < td->natts; a++)
			if (!TupleDescAttr(td, a)->attisdropped)
				live++;
		ReleaseTupleDesc(td);
		return live;
	}
	return 1;
}

/* build one top column and its leaves; *ok=false if any leaf type is unsupported */
static void
build_top_column(TopColumn *tc, const char *name, Oid typid, int32 typmod,
				 PqLeaf *leaves, int *nleaves, bool *ok)
{
	Oid			elemtype = get_element_type(typid);

	tc->name = pstrdup(name);
	tc->structDesc = NULL;
	tc->fieldLeaf = NULL;

	if (OidIsValid(elemtype))
	{
		PqLeaf	   *leaf;

		tc->tkind = TOP_LIST;
		tc->firstLeaf = *nleaves;
		tc->nleaves = 1;
		tc->elemtype = elemtype;
		get_typlenbyvalalign(elemtype, &tc->elemlen, &tc->elembyval, &tc->elemalign);
		leaf = &leaves[(*nleaves)++];
		build_leaf_scalar(leaf, elemtype, -1, 3, 1, ok);
		leaf->path[0] = tc->name;
		leaf->path[1] = "list";
		leaf->path[2] = "element";
		leaf->pathlen = 3;
		return;
	}
	if (get_typtype(typid) == TYPTYPE_COMPOSITE)
	{
		TupleDesc	td = lookup_rowtype_tupdesc(typid, typmod);
		int			a;
		int			live = 0;

		tc->tkind = TOP_STRUCT;
		tc->firstLeaf = *nleaves;
		tc->structDesc = CreateTupleDescCopy(td);
		tc->fieldLeaf = palloc(sizeof(int) * td->natts);
		for (a = 0; a < td->natts; a++)
		{
			Form_pg_attribute fa = TupleDescAttr(td, a);
			PqLeaf	   *leaf;

			if (fa->attisdropped)
			{
				tc->fieldLeaf[a] = -1;
				continue;
			}
			leaf = &leaves[*nleaves];
			build_leaf_scalar(leaf, fa->atttypid, fa->atttypmod, 2, 0, ok);
			leaf->path[0] = tc->name;
			leaf->path[1] = pstrdup(NameStr(fa->attname));
			leaf->pathlen = 2;
			tc->fieldLeaf[a] = (*nleaves)++;
			live++;
		}
		tc->nleaves = live;
		ReleaseTupleDesc(td);
		return;
	}

	tc->tkind = TOP_SCALAR;
	tc->firstLeaf = *nleaves;
	tc->nleaves = 1;
	{
		PqLeaf	   *leaf = &leaves[(*nleaves)++];

		build_leaf_scalar(leaf, typid, typmod, 1, 0, ok);
		leaf->path[0] = tc->name;
		leaf->pathlen = 1;
	}
}

/*
 * pq_live_attrs
 *		Fill live[] with the index of each attribute that is not dropped, in
 *		order, and return how many there are. A dropped column stays in the
 *		tuple descriptor, so a table that ever lost one still has it there
 *		(#2076). The writer exports the live columns only: output column j is
 *		attribute live[j]. live must hold tupdesc->natts entries.
 */
static int
pq_live_attrs(TupleDesc tupdesc, int *live)
{
	int			nlive = 0;
	int			i;

	for (i = 0; i < tupdesc->natts; i++)
		if (!TupleDescAttr(tupdesc, i)->attisdropped)
			live[nlive++] = i;
	return nlive;
}

/*
 * PgColumnarParquetCheckExportable
 *		Ereport if rel cannot be exported to Parquet (a column type the writer
 *		does not support). Lets the parallel exporter fail fast in the
 *		dispatcher, before it opens files or spawns workers. Dropped columns
 *		are skipped, as the writer skips them.
 */
void
PgColumnarParquetCheckExportable(Relation rel)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	int		   *live = palloc(sizeof(int) * Max(tupdesc->natts, 1));
	int			ntop = pq_live_attrs(tupdesc, live);
	int			totalLeaves = 0;
	int			nleaves = 0;
	TopColumn  *tops;
	PqLeaf	   *leaves;
	int			i;

	for (i = 0; i < ntop; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, live[i]);

		totalLeaves += count_leaves_for(att->atttypid, att->atttypmod);
	}
	tops = palloc0(sizeof(TopColumn) * Max(ntop, 1));
	leaves = palloc0(sizeof(PqLeaf) * Max(totalLeaves, 1));
	for (i = 0; i < ntop; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, live[i]);
		bool		ok = true;

		build_top_column(&tops[i], NameStr(att->attname), att->atttypid,
						 att->atttypmod, leaves, &nleaves, &ok);
		if (!ok)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" has type %s, which columnar parquet export does not support",
							NameStr(att->attname),
							format_type_be(att->atttypid))));
	}
	pfree(tops);
	pfree(leaves);
	pfree(live);
}

/*
 * pq_value_width
 *		The PLAIN bytes one non-null value of a fixed-width leaf adds: the
 *		physical width, which can be wider than the stored one (int2 is written
 *		as INT32). 0 for a variable-length leaf.
 */
static int
pq_value_width(const PqLeaf *c)
{
	switch (c->kind)
	{
		case P_BOOL:
			return 1;
		case P_INT16:
		case P_INT32:
		case P_FLOAT:
		case P_DATE:
			return 4;
		case P_INT64:
		case P_DOUBLE:
		case P_TIME:
		case P_TIMESTAMP:
			return 8;
		case P_UUID:
			return UUID_LEN;
		case P_DECIMAL:
			return 16;
		case P_UTF8:
		case P_BINARY:
			return 0;
	}
	return 0;
}

/*
 * pq_entry_bytes
 *		An upper bound on the bytes leaf_entry adds for one entry, counted in
 *		the written form (#1811, #1843 review): the level bytes, then the PLAIN
 *		value. A numeric or jsonb written as text is measured by its text, which
 *		can be far longer than the stored value. The leaf keeps that text for
 *		write_leaf_value, which takes the texts in the same order, so each value
 *		converts once.
 */
static int64
pq_entry_bytes(PqLeaf *c, bool hasValue, Datum d)
{
	int64		bytes = (c->max_rep > 0) ? 2 : 1;

	if (!hasValue)
		return bytes;
	if (pq_value_width(c) > 0)
		return bytes + pq_value_width(c);
	if (c->convertText)
	{
		char	   *str = OutputFunctionCall(&c->outFinfo, d);
		int32		len = (int32) strlen(str);

		bytes += 4 + (int64) len;
		PgcTextQueuePush(&c->pending, d, str, len);
	}
	else
		bytes += 4 + (int64) toast_raw_datum_size(d) - VARHDRSZ;
	return bytes;
}

/*
 * pq_row_bytes
 *		An upper bound on the bytes shred_top adds for one row, over all its
 *		columns (#1811, #1843 review). The writers cut a group before a row that
 *		would take the group past the byte cap, so this must not undercount.
 */
static int64
pq_row_bytes(TopColumn *tops, int ntop, PqLeaf *leaves,
			 const Datum *values, const bool *nulls)
{
	int64		bytes = 0;
	int			i;

	for (i = 0; i < ntop; i++)
	{
		TopColumn  *tc = &tops[i];

		switch (tc->tkind)
		{
			case TOP_SCALAR:
				bytes += pq_entry_bytes(&leaves[tc->firstLeaf], !nulls[i], values[i]);
				break;
			case TOP_LIST:
				{
					PqLeaf	   *leaf = &leaves[tc->firstLeaf];
					ArrayType  *arr;
					int			n;

					if (nulls[i])
					{
						bytes += 2;
						break;
					}
					arr = DatumGetArrayTypeP(values[i]);
					n = ArrayGetNItems(ARR_NDIM(arr), ARR_DIMS(arr));
					if (n == 0)
						bytes += 2;
					else if (pq_value_width(leaf) > 0)
						bytes += (int64) n * (2 + pq_value_width(leaf));
					else if (!leaf->convertText)
						bytes += (int64) n * (2 + 4) + ARR_SIZE(arr);
					else
					{
						Datum	   *elems;
						bool	   *enulls;
						int			k;

						deconstruct_array(arr, tc->elemtype, tc->elemlen,
										  tc->elembyval, tc->elemalign,
										  &elems, &enulls, &n);
						for (k = 0; k < n; k++)
							bytes += pq_entry_bytes(leaf, !enulls[k], elems[k]);
						pfree(elems);
						pfree(enulls);
					}
					if ((Pointer) arr != DatumGetPointer(values[i]))
						pfree(arr);
					break;
				}
			case TOP_STRUCT:
				{
					TupleDesc	sd = tc->structDesc;
					Datum	   *fv = NULL;
					bool	   *fn = NULL;
					int			a;

					if (!nulls[i])
					{
						HeapTupleHeader th = DatumGetHeapTupleHeader(values[i]);
						HeapTupleData tmp;

						fv = palloc(sizeof(Datum) * sd->natts);
						fn = palloc(sizeof(bool) * sd->natts);
						tmp.t_len = HeapTupleHeaderGetDatumLength(th);
						ItemPointerSetInvalid(&tmp.t_self);
						tmp.t_tableOid = InvalidOid;
						tmp.t_data = th;
						heap_deform_tuple(&tmp, sd, fv, fn);
					}
					for (a = 0; a < sd->natts; a++)
					{
						int			li = tc->fieldLeaf[a];

						if (li < 0)
							continue;
						bytes += pq_entry_bytes(&leaves[li], !nulls[i] && !fn[a],
												nulls[i] ? (Datum) 0 : fv[a]);
					}
					if (fv)
					{
						pfree(fv);
						pfree(fn);
					}
					break;
				}
		}
	}
	return bytes;
}

/*
 * pq_group_bytes
 *		The bytes the current row group has buffered, over all leaves (#1811).
 */
static int64
pq_group_bytes(const PqLeaf *leaves, int nleaves)
{
	int64		bytes = 0;
	int			i;

	for (i = 0; i < nleaves; i++)
		bytes += (int64) leaves[i].defs.len + leaves[i].reps.len +
			leaves[i].values.len + leaves[i].boolbits.len;
	return bytes;
}

/*
 * A chunk's dictionary (#2116): its distinct values, PLAIN-encoded in the order
 * they first appear, and for each non-null value its index among them.
 */
typedef struct PqDict
{
	StringInfoData plain;		/* the distinct values, PLAIN-encoded */
	uint32	   *index;			/* per non-null value, its dictionary index */
	int64		nvalues;		/* non-null values */
	int32		ndict;			/* distinct values */
	int			bitWidth;		/* bits per index in the data page */
} PqDict;

/* one distinct value: where its PLAIN form sits in PqDict.plain */
typedef struct PqDictEntry
{
	int32		off;
	int32		len;			/* the value's bytes, without a BYTE_ARRAY's length */
	uint32		hash;
} PqDictEntry;

/* bits to hold the indices 0 .. n-1; at least 1, which every reader takes */
static int
pq_index_bits(uint32 n)
{
	int			b = 1;

	while (b < 32 && ((n - 1) >> b) != 0)
		b++;
	return b;
}

/*
 * Dictionary-encode a leaf's buffered values when that is smaller than PLAIN.
 * Returns false, with nothing left allocated, for BOOLEAN (Parquet writes it
 * bit-packed already), a chunk with no non-null value, a chunk whose
 * dictionary would take more than half the PLAIN bytes, and one whose
 * dictionary and indices together would take at least the PLAIN bytes: a
 * column of unique values stays PLAIN. The decision is a function of the bytes only, so
 * an export is deterministic.
 */
static bool
pq_build_dict(PqLeaf *c, PqDict *d)
{
	int			width = pq_value_width(c);
	const char *buf = c->values.data;
	int64		len = c->values.len;
	int64		nvalues = c->nEntries - c->st.nulls;
	int64		pos = 0;
	int64		k = 0;
	int32		cap = 1024;
	int32	   *slots;
	PqDictEntry *ents;
	int32		entcap = 256;
	int64		est;

	if (c->kind == P_BOOL || len == 0 || nvalues <= 0)
		return false;

	initStringInfo(&d->plain);
	d->index = MemoryContextAllocHuge(CurrentMemoryContext, sizeof(uint32) * nvalues);
	d->ndict = 0;
	d->nvalues = nvalues;
	slots = palloc(sizeof(int32) * cap);
	memset(slots, -1, sizeof(int32) * cap);
	ents = palloc(sizeof(PqDictEntry) * entcap);

	while (pos < len)
	{
		const char *vp;
		int32		vlen;
		int32		plainLen;
		uint32		h;
		int32		slot;
		int32		id = -1;

		if (width > 0)
		{
			vp = buf + pos;
			vlen = width;
			plainLen = width;
		}
		else
		{
			memcpy(&vlen, buf + pos, 4);
			vp = buf + pos + 4;
			plainLen = 4 + vlen;
		}
		h = hash_bytes((const unsigned char *) vp, vlen);
		for (slot = h & (cap - 1); slots[slot] >= 0; slot = (slot + 1) & (cap - 1))
		{
			PqDictEntry *e = &ents[slots[slot]];

			if (e->hash == h && e->len == vlen &&
				memcmp(d->plain.data + e->off + (width > 0 ? 0 : 4), vp, vlen) == 0)
			{
				id = slots[slot];
				break;
			}
		}
		if (id < 0)
		{
			/*
			 * A dictionary past half the PLAIN bytes is given up: it cannot
			 * win by much, and a column of unique values then stops after
			 * copying half its bytes, not all of them.
			 */
			if ((int64) d->plain.len + plainLen > len / 2)
			{
				pfree(slots);
				pfree(ents);
				pfree(d->plain.data);
				pfree(d->index);
				return false;
			}
			if (d->ndict == entcap)
			{
				entcap *= 2;
				ents = repalloc(ents, sizeof(PqDictEntry) * entcap);
			}
			id = d->ndict++;
			ents[id].off = d->plain.len;
			ents[id].len = vlen;
			ents[id].hash = h;
			appendBinaryStringInfo(&d->plain, buf + pos, plainLen);
			slots[slot] = id;
			/* keep the table at most half full */
			if (d->ndict * 2 > cap)
			{
				int32		i;

				cap *= 2;
				slots = repalloc(slots, sizeof(int32) * cap);
				memset(slots, -1, sizeof(int32) * cap);
				for (i = 0; i < d->ndict; i++)
				{
					int32		s2 = ents[i].hash & (cap - 1);

					while (slots[s2] >= 0)
						s2 = (s2 + 1) & (cap - 1);
					slots[s2] = i;
				}
			}
		}
		d->index[k++] = (uint32) id;
		pos += plainLen;
	}
	pfree(slots);
	pfree(ents);
	Assert(k == nvalues);

	d->bitWidth = pq_index_bits((uint32) d->ndict);
	/* the dictionary, the bit-width byte, a run header, and the packed indices */
	est = (int64) d->plain.len + 1 + 10 + (nvalues * d->bitWidth + 7) / 8;
	if (est >= len)
	{
		pfree(d->plain.data);
		pfree(d->index);
		return false;
	}
	return true;
}

/*
 * The RLE_DICTIONARY values of a data page: one byte of bit width, then the
 * indices as one bit-packed run of the RLE/bit-packed hybrid, with no length
 * prefix (the values run to the end of the page).
 */
static void
build_dict_indices(StringInfo out, const PqDict *d)
{
	int64		ngroups = (d->nvalues + 7) / 8;
	int64		nbytes = ngroups * d->bitWidth;
	uint8	   *packed = MemoryContextAllocHuge(CurrentMemoryContext, Max(nbytes, 1));
	int64		i;

	memset(packed, 0, Max(nbytes, 1));
	appendStringInfoChar(out, (char) d->bitWidth);
	PgColumnarThriftPutVarint(out, (uint64) ((ngroups << 1) | 1));
	for (i = 0; i < d->nvalues; i++)
	{
		uint32		v = d->index[i];
		int			b;

		for (b = 0; b < d->bitWidth; b++)
			if (v & (1u << b))
			{
				int64		abs = i * d->bitWidth + b;

				packed[abs >> 3] |= (1 << (abs & 7));
			}
	}
	appendBinaryStringInfo(out, (char *) packed, nbytes);
	pfree(packed);
}

/*
 * pq_flush_row_group
 *		Write the buffered rows as one row group: a data page per leaf, then
 *		record the group for the footer and reset the leaves.
 */
static void
pq_flush_row_group(PqSink *snk, PqLeaf *leaves, int nleaves, int64 groupRows,
				   int64 *offset, PqRowGroup **rgs, int *nrgs, int *rgCap,
				   MemoryContext rgCtx, const PgColumnarParquetWriteOptions *opts)
{
	PqRowGroup *rg;
	int			i;

	if (*nrgs == *rgCap)
	{
		*rgCap = *rgCap ? *rgCap * 2 : 8;
		*rgs = *rgs ? repalloc(*rgs, sizeof(PqRowGroup) * *rgCap)
			: palloc(sizeof(PqRowGroup) * *rgCap);
	}
	rg = &(*rgs)[(*nrgs)++];
	rg->cols = MemoryContextAlloc(rgCtx, sizeof(PqColMeta) * Max(nleaves, 1));
	rg->numRows = groupRows;
	rg->totalByteSize = 0;

	for (i = 0; i < nleaves; i++)
	{
		StringInfoData body;
		StringInfoData cbody;
		StringInfoData ph;
		StringInfo	out;
		PqDict		dict;
		bool		useDict = opts->dictionary && pq_build_dict(&leaves[i], &dict);
		PqColMeta  *m = &rg->cols[i];

		m->dictPageOffset = 0;
		m->totalSize = 0;
		m->uncompressedSize = 0;
		initStringInfo(&ph);
		initStringInfo(&cbody);

		/*
		 * The dictionary page comes first in the chunk and is compressed with
		 * the chunk's codec, as every page of the chunk is.
		 */
		if (useDict)
		{
			PgColumnarParquetCompress(opts->codec, opts->level, dict.plain.data,
									  dict.plain.len, &cbody);
			write_dict_page_header(&ph, dict.ndict, dict.plain.len, cbody.len);
			m->dictPageOffset = *offset;
			PgColumnarSinkWrite(snk, ph.data, ph.len);
			PgColumnarSinkWrite(snk, cbody.data, cbody.len);
			*offset += ph.len + cbody.len;
			m->totalSize += ph.len + cbody.len;
			m->uncompressedSize += ph.len + dict.plain.len;
			pfree(dict.plain.data);
			resetStringInfo(&ph);
			resetStringInfo(&cbody);
		}

		initStringInfo(&body);
		build_leaf_body(&body, &leaves[i], useDict ? &dict : NULL);
		if (useDict)
			pfree(dict.index);
		/* an uncompressed page is written from the body itself, not a copy */
		out = &body;
		if (opts->codec != PQC_UNCOMPRESSED)
		{
			PgColumnarParquetCompress(opts->codec, opts->level, body.data, body.len, &cbody);
			out = &cbody;
		}
		write_page_header(&ph, leaves[i].nEntries, (int32) body.len, (int32) out->len,
						  useDict ? PQ_ENC_RLE_DICTIONARY : PQ_ENC_PLAIN);

		m->dataPageOffset = *offset;
		PgColumnarSinkWrite(snk, ph.data, ph.len);
		PgColumnarSinkWrite(snk, out->data, out->len);
		*offset += ph.len + out->len;
		m->totalSize += ph.len + out->len;
		m->uncompressedSize += ph.len + body.len;
		m->numValues = leaves[i].nEntries;
		/*
		 * Take the statistics before pqleaf_reset() below clears them. The
		 * footer is written after every row group has been flushed, so by
		 * then the leaf holds only the last group's accumulator.
		 */
		rg->cols[i].st = leaves[i].st;
		/* parquet.thrift: the uncompressed size of the group's column data */
		rg->totalByteSize += m->uncompressedSize;

		pfree(body.data);
		pfree(cbody.data);
		pfree(ph.data);
		pqleaf_reset(&leaves[i]);
	}
}

/*
 * PgColumnarWriteParquetFile
 *		Write rel's live rows to a Parquet file at filepath, under snapshot.
 *		When restrictGroups is non-NULL, only those row groups are written (the
 *		parallel exporter gives each worker a disjoint group slice). Returns rows
 *		written. The caller owns rel (kept open) and the snapshot; on error this
 *		ereports and the resource owner releases the lock. Shared by the serial
 *		pgcolumnar_export_parquet and the parallel exporter.
 */
int64
PgColumnarWriteParquetFile(Relation rel, Snapshot snapshot, const char *filepath,
						   const uint64 *restrictGroups, int nRestrictGroups,
						   const PgColumnarParquetWriteOptions *opts)
{
	return PgColumnarWriteParquetFileWith(rel, snapshot, filepath, restrictGroups,
										  nRestrictGroups, NULL, opts);
}

int64
PgColumnarWriteParquetFileWith(Relation rel, Snapshot snapshot, const char *filepath,
							   const uint64 *restrictGroups, int nRestrictGroups,
							   const PgColumnarObjStoreConfig *cfg,
							   const PgColumnarParquetWriteOptions *opts)
{
	TupleDesc	tupdesc;
	int			ntop;
	TopColumn  *tops;
	PqLeaf	   *leaves;
	int			nleaves = 0;
	int			totalLeaves = 0;
	PgColumnarReadState *readState;
	Datum	   *values;
	bool	   *nulls;
	uint64		rowNumber;
	int64		total = 0;
	int64		groupRows = 0;
	int64		offset = 0;
	PqSink	   *snk;
	int			i;
	PqRowGroup *rgs = NULL;
	int			nrgs = 0;
	int			rgCap = 0;
	MemoryContext rgCtx = CurrentMemoryContext;
	int		   *live;
	Datum	   *liveValues;
	bool	   *liveNulls;
	PgColumnarParquetWriteOptions defaults;
	PgColumnarVirtualGen * volatile vgen = NULL;

	if (opts == NULL)
	{
		PgColumnarParquetWriteOptionsInit(&defaults);
		opts = &defaults;
	}

	tupdesc = RelationGetDescr(rel);

	/* the live columns only: output column i is attribute live[i] (#2076) */
	live = palloc(sizeof(int) * Max(tupdesc->natts, 1));
	ntop = pq_live_attrs(tupdesc, live);

	/* count the leaf columns (arrays and composites expand to more than one
	 * leaf) */
	for (i = 0; i < ntop; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, live[i]);

		totalLeaves += count_leaves_for(att->atttypid, att->atttypmod);
	}

	tops = palloc0(sizeof(TopColumn) * Max(ntop, 1));
	leaves = palloc0(sizeof(PqLeaf) * Max(totalLeaves, 1));
	for (i = 0; i < ntop; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, live[i]);
		bool		ok = true;

		build_top_column(&tops[i], NameStr(att->attname), att->atttypid,
						 att->atttypmod, leaves, &nleaves, &ok);
		if (!ok)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("column \"%s\" has type %s, which columnar parquet export does not support",
							NameStr(att->attname),
							format_type_be(att->atttypid))));
	}

	snk = PgColumnarSinkOpenWith(filepath, cfg);
	PG_TRY();
	{
	PgColumnarSinkWrite(snk, "PAR1", 4);	/* magic header */
	offset = 4;

	/* the reader fills one slot per attribute, dropped ones included */
	values = palloc(sizeof(Datum) * Max(tupdesc->natts, 1));
	nulls = palloc(sizeof(bool) * Max(tupdesc->natts, 1));
	liveValues = palloc(sizeof(Datum) * Max(ntop, 1));
	liveNulls = palloc(sizeof(bool) * Max(ntop, 1));

	readState = PgColumnarBeginRead(rel, snapshot, NULL, NULL, 0, NULL);
	vgen = PgColumnarVirtualGenBegin(rel);
	/*
	 * NULL restrictGroups means no restriction (the whole table). A non-NULL
	 * list restricts to exactly those groups, so an empty list (nRestrictGroups
	 * == 0) exports nothing. The parallel exporter always passes a non-NULL list,
	 * so a worker whose slice is empty writes zero rows rather than -- as an
	 * earlier version did -- the entire table.
	 */
	if (restrictGroups != NULL)
		PgColumnarReadRestrictToGroups(readState, restrictGroups, nRestrictGroups);

	for (;;)
	{
		bool		got = PgColumnarReadNextRow(readState, values, nulls, &rowNumber);

		if (got)
		{
			CHECK_FOR_INTERRUPTS();

			PgColumnarVirtualGenEval(vgen, values, nulls);

			for (i = 0; i < ntop; i++)
			{
				liveValues[i] = values[live[i]];
				liveNulls[i] = nulls[live[i]];
			}

			/*
			 * Cut by bytes too (#1811): start a new row group before a row
			 * that would take the buffered bytes past the cap. Each leaf
			 * buffers its values in one allocation, capped at 1 GiB. The row
			 * is counted as written, not as stored (#1843 review).
			 */
			if (groupRows > 0 &&
				pq_group_bytes(leaves, nleaves) +
				pq_row_bytes(tops, ntop, leaves, liveValues, liveNulls) >
				(int64) pgcolumnar_export_group_bytes)
			{
				pq_flush_row_group(snk, leaves, nleaves, groupRows, &offset,
								   &rgs, &nrgs, &rgCap, rgCtx, opts);
				groupRows = 0;
			}
			for (i = 0; i < ntop; i++)
				shred_top(&tops[i], leaves, liveValues[i], liveNulls[i]);
			groupRows++;
			total++;
		}

		/* flush a row group when full, or at end if it holds rows */
		if ((groupRows == PARQUET_ROWGROUP_ROWS) || (!got && groupRows > 0))
		{
			pq_flush_row_group(snk, leaves, nleaves, groupRows, &offset,
							   &rgs, &nrgs, &rgCap, rgCtx, opts);
			groupRows = 0;
		}

		if (!got)
			break;
	}
	PgColumnarVirtualGenEnd(vgen);
	vgen = NULL;
	PgColumnarEndRead(readState);

	/* ---- FileMetaData footer ---- */
	{
		StringInfoData fmd;
		int16		last = 0;
		int32		footerLen;
		int			nschema = 1;

		for (i = 0; i < ntop; i++)
			nschema += schema_count_for_top(&tops[i]);

		initStringInfo(&fmd);
		PgColumnarThriftPutI32Field(&fmd, &last, 1, 1);	/* version */
		/* schema list (2): root + the (possibly nested) elements per column */
		PgColumnarThriftPutField(&fmd, &last, 2, TC_LIST);
		PgColumnarThriftPutListHeader(&fmd, nschema, TC_STRUCT);
		write_schema_element_root(&fmd, ntop);
		for (i = 0; i < ntop; i++)
			write_top_schema(&fmd, &tops[i], leaves);
		PgColumnarThriftPutI64Field(&fmd, &last, 3, total);	/* num_rows */
		/* row_groups list (4) */
		PgColumnarThriftPutField(&fmd, &last, 4, TC_LIST);
		PgColumnarThriftPutListHeader(&fmd, nrgs, TC_STRUCT);
		for (i = 0; i < nrgs; i++)
			write_row_group(&fmd, leaves, nleaves, &rgs[i], opts->codec);
		PgColumnarThriftPutStringField(&fmd, &last, 6, "pgColumnar", 10);	/* created_by */

		/*
		 * column_orders (7), one ColumnOrder per LEAF column in leaf order.
		 * Not optional in practice: parquet.thrift states that without it the
		 * meaning of min_value and max_value is undefined, and Arrow acts on
		 * that by discarding them, so a file with statistics and no
		 * column_orders skips nothing under pyarrow. The list length must equal
		 * the leaf count exactly -- Arrow raises on a mismatch, which would make
		 * the file unreadable rather than merely unskippable.
		 *
		 * TYPE_ORDER is the union's field 1, holding an empty TypeDefinedOrder:
		 * one field header, then the inner struct's stop, then the union's.
		 */
		PgColumnarThriftPutField(&fmd, &last, 7, TC_LIST);
		PgColumnarThriftPutListHeader(&fmd, nleaves, TC_STRUCT);
		for (i = 0; i < nleaves; i++)
		{
			int16		olast = 0;

			PgColumnarThriftPutField(&fmd, &olast, 1, TC_STRUCT);
			PgColumnarThriftPutStop(&fmd);	/* end TypeDefinedOrder (empty) */
			PgColumnarThriftPutStop(&fmd);	/* end ColumnOrder */
		}
		PgColumnarThriftPutStop(&fmd);

		PgColumnarSinkWrite(snk, fmd.data, fmd.len);
		footerLen = fmd.len;
		PgColumnarSinkWrite(snk, &footerLen, 4);	/* footer length, LE */
		PgColumnarSinkWrite(snk, "PAR1", 4);	/* magic footer */
		pfree(fmd.data);
	}

	/*
	 * Commit: the final name appears only here, whole (#394). Any failure
	 * above, including inside a write, unwinds through the CATCH, which
	 * removes the temp file; the final path is never touched on error.
	 */
	PgColumnarSinkFinish(snk);
	}
	PG_CATCH();
	{
		PgColumnarVirtualGenEnd(vgen);
		PgColumnarSinkAbortAndRethrow(snk);	/* never returns (#1741) */
	}
	PG_END_TRY();

	return total;
}

/*
 * PgColumnarParquetWriteOptionsInit
 *		The writer's defaults (#2116): snappy, compiled into every build so
 *		that every build's reader reads the default file, at its only level,
 *		with dictionary encoding where it is smaller.
 */
void
PgColumnarParquetWriteOptionsInit(PgColumnarParquetWriteOptions *opts)
{
	opts->codec = PQC_SNAPPY;
	opts->level = 0;
	opts->dictionary = true;
}

/* the SQL names of the codecs the writer takes, with their CompressionCodec */
static const struct
{
	const char *name;
	int			codec;
	int			minLevel;		/* 0 when the codec takes no level */
	int			maxLevel;
}			pq_codec_names[] =
{
	{"none", PQC_UNCOMPRESSED, 0, 0},
	{"snappy", PQC_SNAPPY, 0, 0},
	{"gzip", PQC_GZIP, 1, 9},
	{"zstd", PQC_ZSTD, 1, 22},	/* ZSTD_maxCLevel() of every libzstd since 1.0 */
	{"lz4_raw", PQC_LZ4_RAW, 0, 0},
};

void
PgColumnarParquetParseWriteOptions(const char *codec, bool levelIsNull, int32 level,
								   bool dictionary, PgColumnarParquetWriteOptions *opts)
{
	int			i;

	for (i = 0; i < (int) lengthof(pq_codec_names); i++)
		if (pg_strcasecmp(codec, pq_codec_names[i].name) == 0)
			break;
	if (i == (int) lengthof(pq_codec_names))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("columnar: unrecognized Parquet compression \"%s\"", codec),
				 errhint("Valid values are none, snappy, gzip, zstd and lz4_raw.")));
	if (!PgColumnarParquetCodecBuilt(pq_codec_names[i].codec))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("columnar: this build of pgcolumnar cannot write Parquet compression \"%s\"",
						pq_codec_names[i].name),
				 errhint("Rebuild pgcolumnar with the codec's development library installed, or use compression => 'snappy'.")));
	if (!levelIsNull)
	{
		if (pq_codec_names[i].minLevel == 0)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: Parquet compression \"%s\" takes no compression_level",
							pq_codec_names[i].name),
					 errhint("Only gzip and zstd take a compression_level.")));
		if (level < pq_codec_names[i].minLevel || level > pq_codec_names[i].maxLevel)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("columnar: compression_level %d is out of range for Parquet compression \"%s\"",
							level, pq_codec_names[i].name),
					 errdetail("Valid levels are %d to %d.",
							   pq_codec_names[i].minLevel, pq_codec_names[i].maxLevel)));
	}
	opts->codec = pq_codec_names[i].codec;
	opts->level = levelIsNull ? 0 : level;
	opts->dictionary = dictionary;
}

/*
 * pq_options_from_args
 *		The write options from a call's (compression, compression_level,
 *		dictionary) arguments at argument `first` onward. A call through an SQL
 *		definition older than #2116 has none of them, and gets the defaults.
 */
static void
pq_options_from_args(FunctionCallInfo fcinfo, int first,
					 PgColumnarParquetWriteOptions *opts)
{
	char	   *codec;

	PgColumnarParquetWriteOptionsInit(opts);
	if (PG_NARGS() < first + 3)
		return;
	if (PG_ARGISNULL(first))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("compression must not be null")));
	if (PG_ARGISNULL(first + 2))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("dictionary must not be null")));
	codec = text_to_cstring(PG_GETARG_TEXT_PP(first));
	PgColumnarParquetParseWriteOptions(codec, PG_ARGISNULL(first + 1),
									   PG_ARGISNULL(first + 1) ? 0 : PG_GETARG_INT32(first + 1),
									   PG_GETARG_BOOL(first + 2), opts);
	pfree(codec);
}

/*
 * PgColumnarParquetOptionsFromArgs
 *		pq_options_from_args for the parallel exporter.
 */
void
PgColumnarParquetOptionsFromArgs(FunctionCallInfo fcinfo, int first,
								 PgColumnarParquetWriteOptions *opts)
{
	pq_options_from_args(fcinfo, first, opts);
}

/*
 * pgcolumnar_export_parquet
 *		SQL: pgcolumnar.export_parquet(rel regclass, path text,
 *			server name DEFAULT '', compression text DEFAULT 'snappy',
 *			compression_level integer DEFAULT NULL, dictionary boolean DEFAULT true)
 *			-> bigint.
 *		Thin wrapper over PgColumnarWriteParquetFile for the whole table.
 *
 *		A server writes a remote path with that Parquet server's endpoint and
 *		region and the caller's user mapping, the configuration a foreign table
 *		of that server reads with (#1795). With no server ('', the default) it
 *		writes with the server process environment. The default is an empty
 *		name and not NULL so that an explicit NULL server is still refused, and
 *		so that a positional third argument still names a server: a text
 *		parameter there would take an unknown literal first (#2116).
 *		The definitions before #2116, (rel, path) and (rel, path, server), reach
 *		this function too, and write with the default options.
 */
Datum
pgcolumnar_export_parquet(PG_FUNCTION_ARGS)
{
	Oid			relid;
	char	   *path;
	Relation	rel;
	Snapshot	snapshot;
	int64		total;
	PgColumnarObjStoreConfig cfg;
	PgColumnarObjStoreConfig *cfgp = NULL;
	PgColumnarParquetWriteOptions opts;

	if (PG_ARGISNULL(0) || PG_ARGISNULL(1))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("relation and path must not be null")));
	if (!has_privs_of_role(GetUserId(), ROLE_PG_WRITE_SERVER_FILES))
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("must be superuser or a member of the pg_write_server_files role to write a server file")));

	relid = PG_GETARG_OID(0);
	path = text_to_cstring(PG_GETARG_TEXT_PP(1));
	PgColumnarRefuseS3AliasWrite("export_parquet", path);

	/* the codec and the level, refused before anything is opened (#2116) */
	pq_options_from_args(fcinfo, 3, &opts);

	/*
	 * The server is resolved before the file is opened, so a missing server,
	 * a missing USAGE grant or half a credential stops the call with nothing
	 * written.
	 */
	if (PG_NARGS() > 2 && PG_ARGISNULL(2))
		ereport(ERROR,
				(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
				 errmsg("server must not be null")));

	/*
	 * The lock before the checks (#2476), the server's USAGE among them. Taking
	 * it accepts what committed while it waited, so a REVOKE on the table or on
	 * the server, or a policy, that commits during the wait is seen. table_open
	 * below takes it again.
	 */
	LockRelationOid(relid, AccessShareLock);

	if (PG_NARGS() > 2 && NameStr(*PG_GETARG_NAME(2))[0] != '\0')
	{
		ForeignServer *server;
		ForeignDataWrapper *fdw;
		Oid			handler;
		AclResult	ac;

		server = GetForeignServerByName(NameStr(*PG_GETARG_NAME(2)), false);
		fdw = GetForeignDataWrapper(server->fdwid);

		/*
		 * The wrapper is known by its handler, the SQL function
		 * pgcolumnar.parquet_fdw_handler, not by its name: tier_partition
		 * finds the Parquet reader the same way (#1955, #1963).
		 */
		handler = LookupFuncName(list_make2(makeString("pgcolumnar"),
											makeString("parquet_fdw_handler")),
								 0, NULL, true);
		if (!OidIsValid(handler) || fdw->fdwhandler != handler)
			ereport(ERROR,
					(errcode(ERRCODE_WRONG_OBJECT_TYPE),
					 errmsg("server \"%s\" uses the %s wrapper, whose handler is not pgcolumnar.parquet_fdw_handler",
							server->servername, fdw->fdwname)));
#if PG_VERSION_NUM >= 160000
		ac = object_aclcheck(ForeignServerRelationId, server->serverid,
							 GetUserId(), ACL_USAGE);
#else
		ac = pg_foreign_server_aclcheck(server->serverid, GetUserId(), ACL_USAGE);
#endif
		if (ac != ACLCHECK_OK)
			aclcheck_error(ac, OBJECT_FOREIGN_SERVER, server->servername);
		cfgp = &cfg;
		PgColumnarObjStoreConfigForServer(server->serverid, cfgp);
	}

	/*
	 * SELECT on the source, before the file is opened (#559). The server-file
	 * role above governs writing a file; it does not govern reading this
	 * relation. The parallel twin already checks this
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

	PgColumnarFlushForRead(rel);
	snapshot = ActiveSnapshotSet() ? GetActiveSnapshot() : GetTransactionSnapshot();
	total = PgColumnarWriteParquetFileWith(rel, snapshot, path, NULL, 0, cfgp, &opts);

	table_close(rel, AccessShareLock);
	PG_RETURN_INT64(total);
}
